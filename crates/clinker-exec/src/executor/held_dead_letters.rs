//! Dead letters a hop's thread observed and only the walk may write.
//!
//! A step running on its own thread cannot reach the run's dead-letter output,
//! and the rows it would write belong after every dead letter its producer
//! writes. It keeps them here until the walk joins it. Their number follows
//! the input, so the store keeps a bounded part of them in memory, charged to
//! the hop, and the rest in spill files.

use std::path::Path;
use std::sync::Arc;

use clinker_plan::error::PipelineError;
use clinker_record::Record;
use clinker_record::owned_storage::{AllocationResources, SharedStorage};

use super::batch_handoff::StreamingReservation;
use super::stream_event::SourceRowId;
use super::{DlqEntry, DlqFailureStamp, dispatch};
use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator};
use crate::pipeline::spill::{SpillFile, SpillWriter};

/// Most bytes of dead letters one store keeps in memory.
const HELD_IN_MEMORY_BYTES: u64 = 16 * 1024 * 1024;

/// Fewest bytes worth a spill file. Memory pressure is judged on the run's
/// peak, so once seen it lasts to the end of the run; without this floor every
/// later dead letter would get a file of its own.
const LEAST_SPILLED_BYTES: u64 = 1024 * 1024;

/// What a dead letter carries beside its record.
#[derive(serde::Serialize, serde::Deserialize)]
struct SpilledDeadLetter {
    source_row: SourceRowId,
    error_message: String,
    triggering_field: Option<String>,
    triggering_value: Option<clinker_record::Value>,
    id: [u8; 16],
    at: chrono::DateTime<chrono::Utc>,
}

/// Trigger dead letters of one step, all of one category and stage, in the
/// order they were observed.
pub(crate) struct HeldDeadLetters {
    /// Earlier than everything in `held`.
    spilled: Vec<SpillFile<SpilledDeadLetter>>,
    held: Vec<DlqEntry>,
    charge: StreamingReservation,
    charged: u64,
    category: clinker_core_types::dlq::DlqErrorCategory,
    stage: String,
    node_name: String,
    arbitrator: Arc<MemoryArbitrator>,
    resources: AllocationResources,
    spill_root_path: Arc<Path>,
    spill_compress: clinker_plan::config::CompressMode,
    batch_size: usize,
}

impl HeldDeadLetters {
    /// An empty store for the step `node_name`, charging what it keeps in
    /// memory to `charge`. Every entry pushed must be a trigger of `category`
    /// at `stage`, with no route.
    pub(crate) fn new(
        node_name: &str,
        category: clinker_core_types::dlq::DlqErrorCategory,
        stage: String,
        charge: Arc<ConsumerHandle>,
        run: HeldDeadLetterRun,
    ) -> Self {
        Self {
            spilled: Vec::new(),
            held: Vec::new(),
            charge: StreamingReservation::retain(charge, 0),
            charged: 0,
            category,
            stage,
            node_name: node_name.to_string(),
            arbitrator: run.arbitrator,
            resources: run.resources,
            spill_root_path: run.spill_root_path,
            spill_compress: run.spill_compress,
            batch_size: run.batch_size,
        }
    }

    /// Keep `entry` until the walk writes it. Moves what is in memory to a
    /// spill file once it passes the store's bound, or sooner when the run is
    /// short of memory.
    pub(crate) fn push(&mut self, entry: DlqEntry) -> Result<(), PipelineError> {
        if !entry.trigger
            || entry.route.is_some()
            || entry.category != self.category
            || entry.stage.as_deref() != Some(self.stage.as_str())
        {
            return Err(self.defect("an entry the store cannot rebuild from disk was held"));
        }
        self.charged = self
            .charged
            .saturating_add(entry_bytes(&entry, &self.resources));
        self.charge.resize(self.charged);
        self.held.push(entry);
        if self.charged >= HELD_IN_MEMORY_BYTES
            || (self.charged >= LEAST_SPILLED_BYTES && self.arbitrator.should_spill_self())
        {
            self.spill()?;
        }
        Ok(())
    }

    /// Write every held dead letter through [`dispatch::push_dlq`], in the
    /// order they were pushed, which applies the dead-letter rate limits.
    pub(crate) fn write(
        mut self,
        ctx: &mut dispatch::ExecutorContext<'_>,
    ) -> Result<(), PipelineError> {
        for file in std::mem::take(&mut self.spilled) {
            for item in file.reader()? {
                let (record, letter) = item?;
                dispatch::push_dlq(ctx, self.rebuild(record, letter))?;
            }
            self.arbitrator
                .release_spill_bytes(&self.node_name, file.bytes());
        }
        for entry in std::mem::take(&mut self.held) {
            dispatch::push_dlq(ctx, entry)?;
        }
        Ok(())
    }

    /// Move the dead letters in memory to disk, one file per run of records
    /// sharing a schema.
    fn spill(&mut self) -> Result<(), PipelineError> {
        let mut open: Option<(SharedStorage<_>, SpillWriter<SpilledDeadLetter>)> = None;
        for entry in std::mem::take(&mut self.held) {
            let schema = entry.original_record.schema();
            let writer = match &mut open {
                Some((current, writer)) if SharedStorage::ptr_eq(current, schema) => writer,
                _ => {
                    if let Some((_, finished)) = open.take() {
                        self.close(finished)?;
                    }
                    let compress = self
                        .spill_compress
                        .resolve_for_schema(schema.column_count(), self.batch_size as u64);
                    let writer = SpillWriter::new(
                        schema.clone(),
                        Some(self.spill_root_path.as_ref()),
                        compress,
                    )?;
                    &mut open.insert((schema.clone(), writer)).1
                }
            };
            let letter = SpilledDeadLetter {
                source_row: entry.source_row,
                error_message: entry.error_message,
                triggering_field: entry.triggering_field.map(|field| field.to_string()),
                triggering_value: entry.triggering_value,
                id: entry.failed_at.id().into_bytes(),
                at: entry.failed_at.at(),
            };
            writer.write_pair(&entry.original_record, &letter)?;
        }
        if let Some((_, finished)) = open {
            self.close(finished)?;
        }
        self.charged = 0;
        self.charge.resize(0);
        Ok(())
    }

    fn close(&mut self, writer: SpillWriter<SpilledDeadLetter>) -> Result<(), PipelineError> {
        let file = writer.finish()?;
        let bytes = file.bytes();
        self.spilled.push(file);
        if self.arbitrator.record_spill_bytes(&self.node_name, bytes) {
            return Err(PipelineError::spill_cap_exceeded(
                self.node_name.clone(),
                self.arbitrator.max_spill_bytes(),
                bytes,
                self.arbitrator.cumulative_spill_bytes(),
            ));
        }
        Ok(())
    }

    fn rebuild(&self, record: Record, letter: SpilledDeadLetter) -> DlqEntry {
        DlqEntry {
            source_row: letter.source_row,
            category: self.category,
            error_message: letter.error_message,
            source_name: dispatch::source_name_arc_of(&record),
            original_record: record,
            stage: Some(self.stage.clone()),
            route: None,
            trigger: true,
            triggering_field: letter.triggering_field.map(Arc::from),
            triggering_value: letter.triggering_value,
            failed_at: DlqFailureStamp::from_parts(uuid::Uuid::from_bytes(letter.id), letter.at),
        }
    }

    fn defect(&self, detail: &str) -> PipelineError {
        PipelineError::Internal {
            op: "held-dead-letters",
            node: self.node_name.clone(),
            detail: detail.to_string(),
        }
    }
}

/// The run's shared parts a [`HeldDeadLetters`] spills and accounts with.
#[derive(Clone)]
pub(crate) struct HeldDeadLetterRun {
    pub(crate) arbitrator: Arc<MemoryArbitrator>,
    pub(crate) resources: AllocationResources,
    pub(crate) spill_root_path: Arc<Path>,
    pub(crate) spill_compress: clinker_plan::config::CompressMode,
    pub(crate) batch_size: usize,
}

/// Resident bytes `entry` keeps while it waits to be written.
fn entry_bytes(entry: &DlqEntry, resources: &AllocationResources) -> u64 {
    let strings = entry.error_message.capacity()
        + entry.stage.as_ref().map_or(0, String::capacity)
        + entry
            .triggering_field
            .as_ref()
            .map_or(0, |field| field.len())
        + entry
            .triggering_value
            .as_ref()
            .map_or(0, clinker_record::Value::heap_size);
    crate::pipeline::combine::held_record_bytes(&entry.original_record, resources)
        .saturating_add((std::mem::size_of::<DlqEntry>() + strings) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_format::preparation::MemoryOnlyResources;
    use clinker_record::{Schema, Value};

    /// A run over its memory limit from the start still writes files of a
    /// useful size, not one for each dead letter.
    #[test]
    fn a_run_short_of_memory_spills_dead_letters_in_batches() {
        const PUSHED: u64 = 30_000;
        let spill_dir = tempfile::tempdir().unwrap();
        let memory = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1 << 30).unwrap());
        let arbitrator = Arc::new(MemoryArbitrator::with_policy(
            1024 * 1024,
            0.80,
            0.70,
            Box::new(crate::pipeline::memory::NoOpPolicy),
        ));
        assert!(arbitrator.should_spill_self());

        let category = clinker_core_types::dlq::DlqErrorCategory::TypeCoercionFailure;
        let mut store = HeldDeadLetters::new(
            "out",
            category,
            "sink:out".to_string(),
            ConsumerHandle::new(),
            HeldDeadLetterRun {
                arbitrator,
                resources: memory.resources().allocation().clone(),
                spill_root_path: Arc::from(spill_dir.path()),
                spill_compress: clinker_plan::config::CompressMode::Off,
                batch_size: 2048,
            },
        );
        let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["id".into()])));
        let mut bytes = 0;
        for id in 0..PUSHED {
            let entry = DlqEntry {
                source_row: SourceRowId::from(id),
                category,
                error_message: "collision".to_string(),
                source_name: Arc::from("src"),
                original_record: Record::new(schema.clone(), vec![Value::Integer(id as i64)]),
                stage: Some("sink:out".to_string()),
                route: None,
                trigger: true,
                triggering_field: None,
                triggering_value: None,
                failed_at: DlqFailureStamp::now(),
            };
            bytes += entry_bytes(&entry, &store.resources);
            store.push(entry).unwrap();
        }

        let files = store.spilled.len() as u64;
        assert!(files > 0, "the run is short of memory");
        assert!(files <= bytes / LEAST_SPILLED_BYTES, "{files} files");
        assert!(store.charged < LEAST_SPILLED_BYTES);
    }
}
