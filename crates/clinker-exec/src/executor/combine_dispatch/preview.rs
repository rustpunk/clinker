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

type Emission = (Row, u64, Option<SourceRowId>);

pub(crate) struct Build {
    pub items: Vec<Row>,
    pub charge: crate::pipeline::memory::ledger::Grant,
}

pub(crate) fn probe(
    node: &PlanNode,
    driver: impl FnOnce(
        &mut dyn FnMut(Record, SourceRowId, u64) -> Result<(), Error>,
    ) -> Result<(), Error>,
    build: Build,
    ctx: &EvalContext<'_>,
    budget: &MemoryArbitrator,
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
        mut charge,
    } = build;
    let ids_bytes = std::mem::size_of::<SourceRowId>().saturating_mul(build.len());
    let mut held = budget
        .reserve(ids_bytes as u64, Requester::governed())
        .map_err(|_| Error::Budget)?;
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
    driver(&mut |record, id, parent| {
        emit(None)?;
        let mut rows = Charged {
            send: &mut emit,
            count,
            parent,
            stop: None,
        };
        let mut failures = Vec::new();
        let status = kernel.probe_row(
            ctx,
            &record,
            id,
            &mut keys,
            ProbeSink {
                rows: &mut rows,
                failures: &mut failures,
                counters: &mut ProbeCounters::default(),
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
        .checked_mul(std::mem::size_of::<MatchedBuildFailure>())
        .and_then(|n| n.checked_add(heap))
        .ok_or(Error::Budget)
}

struct Charged<'a, F> {
    send: &'a mut F,
    count: usize,
    parent: u64,
    stop: Option<Error>,
}
impl<F: FnMut(Option<Emission>) -> Result<(), Error>> ProbeRows for Charged<'_, F> {
    fn len(&self) -> usize {
        self.count
    }
    fn emit(&mut self, row: Row) -> Result<(), PipelineError> {
        self.deliver(row, None)
    }
    fn matched(&mut self, row: Row, lookup: SourceRowId) -> Result<(), PipelineError> {
        self.deliver(row, Some(lookup))
    }
}
impl<F: FnMut(Option<Emission>) -> Result<(), Error>> Charged<'_, F> {
    fn deliver(&mut self, row: Row, lookup: Option<SourceRowId>) -> Result<(), PipelineError> {
        (self.send)(Some((row, self.parent, lookup))).map_err(|e| {
            self.stop = Some(e);
            PipelineError::Interrupted
        })?;
        self.count += 1;
        Ok(())
    }
}
