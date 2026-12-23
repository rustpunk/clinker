//! The same inline equijoin kernel as live dispatch, with no DLQ or writer.
use super::*;
use crate::executor::SourceRowId;
use crate::pipeline::{
    combine::CombineHashTable,
    memory::{MemoryArbitrator, ledger::Requester},
};
use crate::preview::Error;
use cxl::eval::EvalContext;

type Row = (Record, SourceRowId);

type Emission = (Row, u64, Option<(SourceRowId, u64)>);

pub(crate) struct Build {
    pub items: Vec<Row>,
    pub sequences: Vec<u64>,
    pub sequence_charge: crate::pipeline::memory::ledger::Grant,
    pub charge: crate::pipeline::memory::ledger::Grant,
}

pub(crate) struct Watch {
    pub driver: SourceRowId,
    pub stops: crate::preview::JoinStops,
}

/// Independent of input volume. Each cell identifies a pair of immediate
/// events, even when earlier joins repeated one or both source ordinals.
pub(crate) type Decisions = [ProbeDecision; 100];

/// A miss excludes all matched pairs. Keep the three outcomes outside
/// the low 100 lookup positions without growing the retained map.
#[derive(Default, Clone, Copy)]
pub(crate) struct ProbeDecision(u128);

impl ProbeDecision {
    const SKIPPED: u128 = 1 << 100;
    const FILTERED: u128 = 1 << 101;
    const EMITTED: u128 = 1 << 102;

    pub(crate) fn filtered_pairs(self) -> u128 {
        self.0 & (Self::SKIPPED - 1)
    }

    pub(crate) fn miss(self) -> Option<crate::preview::JoinMiss> {
        use crate::preview::JoinMiss;
        match self.0 {
            Self::SKIPPED => Some(JoinMiss::Skipped),
            Self::FILTERED => Some(JoinMiss::Filtered),
            Self::EMITTED => Some(JoinMiss::Emitted),
            _ => None,
        }
    }
}

pub(crate) enum Observation<'a> {
    Driver(&'a mut Watch),
    Retained(&'a mut Decisions),
}

pub(crate) fn probe(
    node: &PlanNode,
    driver: impl FnOnce(
        &mut dyn FnMut(Record, SourceRowId, u64) -> Result<(), Error>,
    ) -> Result<(), Error>,
    build: Build,
    ctx: &EvalContext<'_>,
    budget: &MemoryArbitrator,
    observation: Option<Observation<'_>>,
    mut emit: impl FnMut(Option<Emission>) -> Result<(), Error>,
) -> Result<(), Error> {
    use crate::executor::combine::CombineResolverMapping;
    clinker_plan::plan::debugger::check_combine(node).map_err(Error::Requirement)?;
    let PlanNode::Combine {
        name,
        build_inputs,
        combine_inputs: Some(inputs),
        decomposed_predicate: Some(predicate),
        typed,
        output_schema,
        propagate_ck,
        on_miss,
        match_mode,
        max_output_rows,
        resolved_column_map,
        ..
    } = node
    else {
        return Err(Error::Unsupported);
    };
    let [qualifier] = build_inputs.as_slice() else {
        return Err(Error::Unsupported);
    };
    let (keys, probe_keys) =
        key_extractors(predicate, qualifier, name).map_err(|_| Error::Unsupported)?;
    let mapping = CombineResolverMapping::from_pre_resolved(resolved_column_map, inputs);
    emit(None)?;
    let Build {
        items: build,
        sequences,
        sequence_charge: mut held,
        mut charge,
    } = build;
    let ids_bytes = std::mem::size_of::<SourceRowId>()
        .checked_mul(build.len())
        .ok_or(Error::Budget)?;
    held.try_grow(ids_bytes as u64).map_err(|_| Error::Budget)?;
    // The live probe can retain a complete key group while evaluating
    // residuals. Cover its cloned rows and vector growth, even if a
    // subsequent body filter suppresses every output.
    let candidates = probe_bytes(&build, *match_mode)?;
    let ids = build.iter().map(|(_, id)| *id).collect::<Vec<_>>();
    // Move the build records into the live hash table. Reuse the input
    // grant for the finished table instead of charging a second full copy.
    let count = build.len();
    let table = CombineHashTable::build_from_reserved(
        build.into_iter().map(|(row, _)| row),
        &keys,
        ctx,
        budget,
        name,
        Requester::governed(),
        Some(count),
        charge.bytes(),
    )
    .map_err(|e| match e {
        crate::pipeline::combine::CombineError::MemoryRefused(_) => Error::Budget,
        _ => Error::Execution,
    })?;
    let table_bytes = table.memory_bytes() as u64;
    if table_bytes > charge.bytes() {
        charge
            .try_grow(table_bytes - charge.bytes())
            .map_err(|_| Error::Budget)?;
    } else {
        charge.shrink(charge.bytes() - table_bytes);
    }
    held.try_grow(candidates as u64)
        .map_err(|_| Error::Budget)?;
    let kernel = CombineProbeKernel {
        name,
        hash_table: &table,
        build_row_ids: &ids,
        resolver_mapping: &mapping,
        probe_extractor: &probe_keys,
        decomposed: predicate,
        body_program: typed.clone(),
        combine_output_schema: Some(output_schema.clone()),
        build_qualifier: qualifier,
        match_mode: *match_mode,
        on_miss: *on_miss,
        max_output_rows: *max_output_rows,
        propagate_ck,
        fail_fast: true,
    };
    let mut keys = Vec::new();
    let mut count = 0;
    let (mut watch, mut decisions) = match observation {
        Some(Observation::Driver(w)) => (Some(w), None),
        Some(Observation::Retained(rows)) => (None, Some(rows.iter_mut())),
        None => (None, None),
    };
    driver(&mut |record, id, parent| {
        emit(None)?;
        let mut rows = Charged {
            send: &mut emit,
            sequences: &sequences,
            count,
            missed: false,
            decision: match &mut decisions {
                Some(rows) => Some(rows.next().ok_or(Error::Incompatible)?),
                None => None,
            },
            parent,
            stop: None,
        };
        let mut failures = Vec::new();
        let mut counters = ProbeCounters::default();
        let status = kernel.probe_row(
            ctx,
            &record,
            id,
            &mut keys,
            ProbeSink {
                rows: &mut rows,
                failures: &mut failures,
                counters: &mut counters,
            },
        );
        count = rows.count;
        if let Some(e) = rows.stop.take() {
            return Err(e);
        }
        status.map_err(|_| Error::Execution)?;
        if !failures.is_empty() {
            return Err(Error::Execution);
        }
        use clinker_plan::config::pipeline_node::OnMiss;
        if rows.missed
            && let Some(decision) = rows.decision
        {
            // Only a successful miss path reaches here. Do not infer a
            // skip simply because no output or matched pair was observed.
            decision.0 = match (*on_miss, counters.filtered) {
                (OnMiss::Skip, 0) => ProbeDecision::SKIPPED,
                (OnMiss::NullFields, 1) => ProbeDecision::FILTERED,
                (OnMiss::NullFields, 0) => ProbeDecision::EMITTED,
                _ => return Err(Error::Incompatible),
            };
        }
        if let Some(w) = watch.as_deref_mut().filter(|w| w.driver == id) {
            let (total, add) = if !rows.missed {
                (&mut w.stops.filtered_matches, counters.filtered)
            } else if *on_miss == OnMiss::Skip {
                (&mut w.stops.unmatched, 1)
            } else {
                (&mut w.stops.filtered_misses, counters.filtered)
            };
            *total = total.checked_add(add).ok_or(Error::Budget)?;
        }
        Ok(())
    })
}

fn probe_bytes(
    build: &[Row],
    mode: clinker_plan::config::pipeline_node::MatchMode,
) -> Result<usize, Error> {
    use clinker_plan::config::pipeline_node::MatchMode;
    if build.is_empty() {
        return Ok(0);
    }
    let mut heaps = build.iter().map(|(row, _)| row.estimated_heap_size());
    let (slots, heap) = match mode {
        MatchMode::First => (1, heaps.max().unwrap_or_default()),
        MatchMode::All => {
            // A Vec of small entries can start at four slots even for
            // one match. Cover the entire key group, including spare slots.
            let slots = build
                .len()
                .checked_next_power_of_two()
                .ok_or(Error::Budget)?
                .max(4);
            let bytes = heaps
                .try_fold(0usize, usize::checked_add)
                .ok_or(Error::Budget)?;
            (slots, bytes)
        }
        _ => return Err(Error::Unsupported),
    };
    slots
        .checked_mul(std::mem::size_of::<(MatchedBuildFailure, usize)>())
        .and_then(|n| n.checked_add(heap))
        .ok_or(Error::Budget)
}

struct Charged<'a, F> {
    send: &'a mut F,
    sequences: &'a [u64],
    count: usize,
    missed: bool,
    decision: Option<&'a mut ProbeDecision>,
    parent: u64,
    stop: Option<Error>,
}
impl<F: FnMut(Option<Emission>) -> Result<(), Error>> ProbeRows for Charged<'_, F> {
    type BuildIndex = usize;
    fn missed(&mut self) {
        self.missed = true;
    }
    fn filtered_match(&mut self, index: usize) {
        if let Some(decision) = &mut self.decision {
            // Retained pair observations require both inputs to fit a
            // complete page. The index is the original hash build slot.
            if index >= self.sequences.len() || index >= 100 {
                self.stop = Some(Error::Incompatible);
            } else {
                decision.0 |= 1u128 << index;
            }
        }
    }
    fn build_index(&self, index: usize) -> usize {
        index
    }
    fn len(&self) -> usize {
        self.count
    }
    fn emit(&mut self, row: Row) -> Result<(), PipelineError> {
        self.deliver(row, None)
    }
    fn matched(
        &mut self,
        row: Row,
        lookup: SourceRowId,
        index: usize,
    ) -> Result<(), PipelineError> {
        let Some(&sequence) = self.sequences.get(index) else {
            self.stop = Some(Error::Incompatible);
            return Err(PipelineError::Interrupted);
        };
        self.deliver(row, Some((lookup, sequence)))
    }
}
impl<F: FnMut(Option<Emission>) -> Result<(), Error>> Charged<'_, F> {
    fn deliver(
        &mut self,
        row: Row,
        lookup: Option<(SourceRowId, u64)>,
    ) -> Result<(), PipelineError> {
        (self.send)(Some((row, self.parent, lookup))).map_err(|e| {
            self.stop = Some(e);
            PipelineError::Interrupted
        })?;
        self.count += 1;
        Ok(())
    }
}
