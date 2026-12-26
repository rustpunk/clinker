//! Failed rows a hop's thread observed and only the walk may write.
//!
//! A step running on its own thread cannot reach the run's dead-letter output,
//! and the rows it would write belong after every dead letter its producer
//! writes. It keeps them here until the walk joins it. Their number follows
//! the input, so the store keeps a bounded part of them in memory, charged to
//! the step, and the rest in spill files.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;

use clinker_plan::error::PipelineError;
use clinker_record::Record;
use clinker_record::owned_storage::{AllocationResources, SharedStorage};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::batch_handoff::StreamingReservation;
use super::stream_event::SourceRowId;
use super::{DlqEntry, DlqFailureStamp, dispatch};
use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator};
use crate::pipeline::spill::{SpillFile, SpillReader, SpillWriter};

/// Most bytes one store keeps in memory.
const HELD_IN_MEMORY_BYTES: u64 = 16 * 1024 * 1024;

/// Fewest bytes worth a spill file. Memory pressure is judged on the run's
/// peak, so once seen it lasts to the end of the run; without this floor every
/// later row would get a file of its own.
const LEAST_SPILLED_BYTES: u64 = 1024 * 1024;

/// The run's shared parts a [`HeldRows`] spills and accounts with.
#[derive(Clone)]
pub(crate) struct HeldRowsRun {
    pub(crate) arbitrator: Arc<MemoryArbitrator>,
    pub(crate) resources: AllocationResources,
    pub(crate) spill_root_path: Arc<Path>,
    pub(crate) spill_compress: clinker_plan::config::CompressMode,
    pub(crate) batch_size: usize,
}

impl HeldRowsRun {
    pub(crate) fn from_ctx(ctx: &dispatch::ExecutorContext<'_>) -> Self {
        Self {
            arbitrator: Arc::clone(&ctx.memory_budget),
            resources: ctx.allocation_resources.clone(),
            spill_root_path: Arc::clone(&ctx.spill_root_path),
            spill_compress: ctx.spill_compress,
            batch_size: ctx.batch_size,
        }
    }
}

/// The spill files of one store, oldest first. Whatever is still here when it
/// drops leaves the run's spill total with it, so a store abandoned by a
/// failing run keeps nothing recorded.
struct SpilledRows<P> {
    files: VecDeque<SpillFile<P>>,
    arbitrator: Arc<MemoryArbitrator>,
    node_name: String,
}

impl<P> SpilledRows<P> {
    fn drop_oldest(&mut self) {
        if let Some(file) = self.files.pop_front() {
            self.arbitrator
                .release_spill_bytes(&self.node_name, file.bytes());
        }
    }
}

impl<P> Drop for SpilledRows<P> {
    fn drop(&mut self) {
        while !self.files.is_empty() {
            self.drop_oldest();
        }
    }
}

/// Records with a payload each, in the order they were pushed.
pub(crate) struct HeldRows<P> {
    /// Earlier than everything in `held`.
    spilled: SpilledRows<P>,
    held: Vec<(Record, P)>,
    charge: StreamingReservation,
    charged: u64,
    run: HeldRowsRun,
}

impl<P: Serialize + DeserializeOwned> HeldRows<P> {
    /// An empty store for the step `node_name`, charging what it keeps in
    /// memory to `charge`.
    pub(crate) fn new(node_name: &str, charge: Arc<ConsumerHandle>, run: HeldRowsRun) -> Self {
        Self {
            spilled: SpilledRows {
                files: VecDeque::new(),
                arbitrator: Arc::clone(&run.arbitrator),
                node_name: node_name.to_string(),
            },
            held: Vec::new(),
            charge: StreamingReservation::retain(charge, 0),
            charged: 0,
            run,
        }
    }

    /// Keep one row, whose payload owns `payload_heap` bytes. Moves what is in
    /// memory to a spill file once it passes the store's bound, or sooner when
    /// the run is short of memory.
    pub(crate) fn push(
        &mut self,
        record: Record,
        payload: P,
        payload_heap: usize,
    ) -> Result<(), PipelineError> {
        let bytes = crate::pipeline::combine::held_record_bytes(&record, &self.run.resources)
            .saturating_add((std::mem::size_of::<P>() + payload_heap) as u64);
        self.charged = self.charged.saturating_add(bytes);
        self.charge.resize(self.charged);
        self.held.push((record, payload));
        if self.charged >= HELD_IN_MEMORY_BYTES
            || (self.charged >= LEAST_SPILLED_BYTES && self.run.arbitrator.should_spill_self())
        {
            self.spill()?;
        }
        Ok(())
    }

    /// The rows in the order they were pushed. Each spill file goes as soon as
    /// its last row is read.
    pub(crate) fn drain(self) -> HeldRowsDrain<P> {
        HeldRowsDrain {
            reader: None,
            spilled: self.spilled,
            held: self.held.into_iter(),
            _charge: self.charge,
        }
    }

    /// Move the rows in memory to disk, one file per run of records sharing a
    /// schema.
    fn spill(&mut self) -> Result<(), PipelineError> {
        let mut open: Option<(SharedStorage<_>, SpillWriter<P>)> = None;
        for (record, payload) in std::mem::take(&mut self.held) {
            let schema = record.schema();
            let writer = match &mut open {
                Some((current, writer)) if SharedStorage::ptr_eq(current, schema) => writer,
                _ => {
                    if let Some((_, finished)) = open.take() {
                        self.close(finished)?;
                    }
                    let compress = self
                        .run
                        .spill_compress
                        .resolve_for_schema(schema.column_count(), self.run.batch_size as u64);
                    let writer = SpillWriter::new(
                        schema.clone(),
                        Some(self.run.spill_root_path.as_ref()),
                        compress,
                    )?;
                    &mut open.insert((schema.clone(), writer)).1
                }
            };
            writer.write_pair(&record, &payload)?;
        }
        if let Some((_, finished)) = open {
            self.close(finished)?;
        }
        self.charged = 0;
        self.charge.resize(0);
        Ok(())
    }

    fn close(&mut self, writer: SpillWriter<P>) -> Result<(), PipelineError> {
        let file = writer.finish()?;
        let bytes = file.bytes();
        self.spilled.files.push_back(file);
        let arbitrator = &self.run.arbitrator;
        if arbitrator.record_spill_bytes(&self.spilled.node_name, bytes) {
            return Err(PipelineError::spill_cap_exceeded(
                self.spilled.node_name.clone(),
                arbitrator.max_spill_bytes(),
                bytes,
                arbitrator.cumulative_spill_bytes(),
            ));
        }
        Ok(())
    }
}

/// See [`HeldRows::drain`]. The rows still in memory stay charged until this
/// drops.
pub(crate) struct HeldRowsDrain<P> {
    /// Over the oldest file of `spilled`, and closed before that file goes.
    reader: Option<SpillReader<P>>,
    spilled: SpilledRows<P>,
    held: std::vec::IntoIter<(Record, P)>,
    _charge: StreamingReservation,
}

impl<P: DeserializeOwned> Iterator for HeldRowsDrain<P> {
    type Item = Result<(Record, P), PipelineError>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(file) = self.spilled.files.front() {
            let reader = match &mut self.reader {
                Some(reader) => reader,
                closed => match file.reader() {
                    Ok(reader) => closed.insert(reader),
                    Err(error) => return Some(Err(error.into())),
                },
            };
            if let Some(row) = reader.next() {
                return Some(row.map_err(PipelineError::from));
            }
            self.reader = None;
            self.spilled.drop_oldest();
        }
        self.held.next().map(Ok)
    }
}

/// What a dead letter carries beside its record.
#[derive(serde::Serialize, serde::Deserialize)]
struct HeldLetter {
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
    rows: HeldRows<HeldLetter>,
    category: clinker_core_types::dlq::DlqErrorCategory,
    stage: String,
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
        run: HeldRowsRun,
    ) -> Self {
        Self {
            rows: HeldRows::new(node_name, charge, run),
            category,
            stage,
        }
    }

    /// Keep `entry` until the walk writes it.
    pub(crate) fn push(&mut self, entry: DlqEntry) -> Result<(), PipelineError> {
        if !entry.trigger
            || entry.route.is_some()
            || entry.category != self.category
            || entry.stage.as_deref() != Some(self.stage.as_str())
        {
            return Err(PipelineError::Internal {
                op: "held-dead-letters",
                node: self.rows.spilled.node_name.clone(),
                detail: "an entry the store cannot rebuild was held".to_string(),
            });
        }
        let letter = HeldLetter {
            source_row: entry.source_row,
            error_message: entry.error_message,
            triggering_field: entry.triggering_field.map(|field| field.to_string()),
            triggering_value: entry.triggering_value,
            id: entry.failed_at.id().into_bytes(),
            at: entry.failed_at.at(),
        };
        let heap = letter.error_message.capacity()
            + letter.triggering_field.as_ref().map_or(0, String::capacity)
            + letter
                .triggering_value
                .as_ref()
                .map_or(0, clinker_record::Value::heap_size);
        self.rows.push(entry.original_record, letter, heap)
    }

    /// Write every held dead letter through [`dispatch::push_dlq`], in the
    /// order they were pushed, which applies the dead-letter rate limits.
    pub(crate) fn write(
        self,
        ctx: &mut dispatch::ExecutorContext<'_>,
    ) -> Result<(), PipelineError> {
        for row in self.rows.drain() {
            let (record, letter) = row?;
            let entry = DlqEntry {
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
                failed_at: DlqFailureStamp::from_parts(
                    uuid::Uuid::from_bytes(letter.id),
                    letter.at,
                ),
            };
            dispatch::push_dlq(ctx, entry)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_format::preparation::MemoryOnlyResources;
    use clinker_record::{Schema, Value};

    /// A store over a run whose memory limit is `limit`. A limit below the
    /// test process's own size is a run short of memory from the start.
    fn store(limit: u64, spill_dir: &Path) -> (HeldRows<u64>, Arc<ConsumerHandle>) {
        let memory = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1 << 30).unwrap());
        let charge = ConsumerHandle::new();
        let run = HeldRowsRun {
            arbitrator: Arc::new(MemoryArbitrator::with_policy(
                limit,
                0.80,
                0.70,
                Box::new(crate::pipeline::memory::NoOpPolicy),
            )),
            resources: memory.resources().allocation().clone(),
            spill_root_path: Arc::from(spill_dir),
            spill_compress: clinker_plan::config::CompressMode::Off,
            batch_size: 2048,
        };
        (HeldRows::new("step", Arc::clone(&charge), run), charge)
    }

    /// Push `count` rows alternating between two schemas every 1,000 rows.
    fn fill(store: &mut HeldRows<u64>, count: u64) {
        let schemas = ["a", "b"]
            .map(|name| SharedStorage::from_arc(Arc::new(Schema::new(vec![name.into()]))));
        for id in 0..count {
            let schema = &schemas[(id / 1_000 % 2) as usize];
            let record = Record::new(schema.clone(), vec![Value::Integer(id as i64)]);
            store.push(record, id, 0).unwrap();
        }
    }

    /// A run over its memory limit from the start still writes files of a
    /// useful size, not one for each row.
    #[test]
    fn a_run_short_of_memory_spills_rows_in_batches() {
        let spill_dir = tempfile::tempdir().unwrap();
        let (mut store, _) = store(1024 * 1024, spill_dir.path());
        assert!(store.run.arbitrator.should_spill_self());
        let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["id".into()])));
        let mut bytes = 0;
        for id in 0..60_000_u64 {
            let record = Record::new(schema.clone(), vec![Value::Integer(id as i64)]);
            bytes += crate::pipeline::combine::held_record_bytes(&record, &store.run.resources) + 8;
            store.push(record, id, 0).unwrap();
        }
        let files = store.spilled.files.len() as u64;
        assert!(files > 0, "the run is short of memory");
        assert!(files <= bytes / LEAST_SPILLED_BYTES, "{files} files");
        assert!(store.charged < LEAST_SPILLED_BYTES);
    }

    /// Rows come back in order across files, schemas and memory, and nothing
    /// stays charged or recorded.
    #[test]
    fn a_drained_store_returns_every_row_in_order_and_releases_everything() {
        let spill_dir = tempfile::tempdir().unwrap();
        let (mut store, charge) = store(1024 * 1024, spill_dir.path());
        fill(&mut store, 60_000);
        let arbitrator = Arc::clone(&store.run.arbitrator);
        assert!(arbitrator.cumulative_spill_bytes() > 0);
        assert!(!store.held.is_empty(), "the newest rows are in memory");

        let rows = store
            .drain()
            .map(|row| row.map(|(record, id)| (record.values()[0].clone(), id)))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 60_000);
        for (at, (value, id)) in rows.into_iter().enumerate() {
            assert_eq!((value, id), (Value::Integer(at as i64), at as u64));
        }
        assert_eq!(arbitrator.cumulative_spill_bytes(), 0);
        assert_eq!(charge.bytes(), 0);
        assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);
    }

    /// A run that fails while the rows are being written, or before, leaves
    /// no spilled bytes on record.
    #[test]
    fn an_abandoned_store_releases_its_spilled_bytes() {
        let spill_dir = tempfile::tempdir().unwrap();
        for read in [None, Some(0), Some(1), Some(20_000)] {
            let (mut store, charge) = store(1024 * 1024, spill_dir.path());
            fill(&mut store, 60_000);
            let arbitrator = Arc::clone(&store.run.arbitrator);
            assert!(arbitrator.cumulative_spill_bytes() > 0);
            match read {
                None => drop(store),
                Some(read) => assert_eq!(store.drain().take(read).count(), read),
            }
            assert_eq!(arbitrator.cumulative_spill_bytes(), 0, "{read:?} rows read");
            assert_eq!(charge.bytes(), 0, "{read:?} rows read");
        }
        assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);
    }
}
