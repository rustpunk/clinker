//! Cross-cutting executor utilities: dispatch-order scheduling,
//! record-schema reshaping, correlation-key copy, group-key diagnostic
//! rendering, the shared grouped-node budget diagnostic, and small
//! config/plan lookups shared across the dispatch arms.

use clinker_record::owned_storage::SharedStorage;
use std::collections::HashSet;

use clinker_record::{GroupByKey, Record, Schema, SchemaBuilder};
use indexmap::IndexMap;

use clinker_plan::config::PipelineConfig;
use clinker_plan::error::PipelineError;

/// Resolve a CSV `delimiter` / `quote_char` string to the single ASCII byte
/// the byte-oriented CSV reader and writer accept.
///
/// Plan validation already rejects any other shape, so on the run path this
/// only ever sees a one-byte value; it exists as the lowering-side guard that
/// turns a would-be first-byte truncation of an empty, multi-character, or
/// non-ASCII value into a startup config error rather than silently applying
/// the wrong byte. `field` names the option (`"delimiter"` / `"quote_char"`)
/// for the diagnostic. Pure and non-blocking: no I/O, no allocation on the
/// success path.
pub(crate) fn csv_single_byte(
    field: &str,
    value: &str,
) -> Result<u8, clinker_plan::error::PipelineError> {
    let mut chars = value.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) if c.is_ascii() => Ok(c as u8),
        _ => Err(clinker_plan::error::PipelineError::Config(
            clinker_plan::config::ConfigError::Validation(format!(
                "CSV {field} {value:?} must be exactly one ASCII byte"
            )),
        )),
    }
}

/// Resolve the dispatch order for a topological pass via the memory
/// arbitrator's [`next_runnable`](crate::pipeline::memory::MemoryArbitrator::next_runnable)
/// instead of walking `topo_order` blindly.
///
/// `candidates` is the subset of nodes this pass dispatches — the
/// init-phase ancestor closure on Pass 1, its complement on Pass 2, or
/// the whole DAG when there is no init phase. The returned vector lists
/// those same nodes in the order the executor should dispatch them.
///
/// At each step the runnable frontier is every not-yet-emitted candidate
/// whose graph predecessors *within `candidates`* are all emitted. The
/// arbitrator picks one frontier node by predicted memory impact (headroom
/// fit, then largest immediate freed-on-complete, then largest downstream
/// subtree reclaim, then stable topo index); finishing the chosen node may
/// open new frontier members for the next step.
///
/// Restricting the predecessor check to `candidates` is what lets Pass 1
/// run before Pass 2: an init-phase node is gated only by its init-phase
/// ancestors, never by runtime-DAG nodes that have not been dispatched
/// yet. The init-phase closure is exactly the set of init Transforms plus
/// their transitive upstream ancestors, so every init node's
/// non-init predecessors are themselves impossible — the restriction is
/// total within the closure, not a relaxation of any real dependency.
///
/// Determinism: with no volume estimates every candidate's
/// `predicted_peak_bytes` is `0`, so the arbitrator's headroom, freed-bytes,
/// and subtree-reclaim tiers are all-equal and selection collapses to the
/// lowest stable topo index. Greedily taking the lowest-topo-index frontier node
/// reproduces a plain front-to-back walk of `topo_order` byte-for-byte —
/// scheduling reorders the dispatch sequence only when real estimates
/// distinguish the candidates, and never changes record output, which is
/// independent of dispatch order.
///
/// `sinks_after_operators` is set when document dead-lettering is active
/// (`dlq_granularity: document`). A Sink candidate is then runnable only
/// once every non-Sink candidate of the pass has been emitted. This is a
/// hard constraint applied to the frontier before `next_runnable` ranks
/// it, so no estimate can move a Sink ahead of an operator: every place
/// that condemns a document is an operator, and a document's verdict must
/// be final before any Sink writes one of its records. The plan already
/// orders Sinks last in `topo_order`; the gate keeps that order when the
/// freed-bytes rule would otherwise pick a Sink early.
pub(super) fn scheduled_pass_order(
    plan: &clinker_plan::plan::execution::ExecutionPlanDag,
    arbitrator: &crate::pipeline::memory::MemoryArbitrator,
    candidates: &HashSet<petgraph::graph::NodeIndex>,
    combine_probe_edges: &std::collections::HashMap<
        petgraph::graph::NodeIndex,
        petgraph::graph::NodeIndex,
    >,
    sinks_after_operators: bool,
) -> Vec<petgraph::graph::NodeIndex> {
    use clinker_plan::plan::execution::PlanNode;
    use clinker_plan::plan::scheduling_hint::SchedulingHint;

    let is_sink =
        |idx: petgraph::graph::NodeIndex| matches!(plan.graph[idx], PlanNode::Sink { .. });
    // Non-Sink candidates not yet emitted. While any remain, the gate holds
    // every Sink back.
    let mut operators_left = if sinks_after_operators {
        candidates.iter().filter(|&&idx| !is_sink(idx)).count()
    } else {
        0
    };

    let mut emitted: HashSet<petgraph::graph::NodeIndex> = HashSet::with_capacity(candidates.len());
    let mut order: Vec<petgraph::graph::NodeIndex> = Vec::with_capacity(candidates.len());
    let hint: &dyn SchedulingHint = plan;

    // Build-before-probe ordering (issue #300). A streaming-probe driver
    // producer must not be selected until the consuming Combine's build-side
    // predecessor cone has materialized — the Combine arm builds the hash
    // table on the main thread before redispatching the driver, and pinning
    // that order here keeps `--explain`'s dispatch sequence and the runtime
    // coherent. The build side is every incoming neighbor of the Combine
    // except the driver itself; a driver is gated until all such build
    // predecessors that are in this pass's candidate set are emitted. This
    // is acyclic because a certified driver is single-outgoing into the
    // Combine and never feeds the build cone, so the build predecessors
    // become runnable independently and eventually unblock the driver.
    let build_ready = |driver: petgraph::graph::NodeIndex,
                       emitted: &HashSet<petgraph::graph::NodeIndex>|
     -> bool {
        let Some(&combine_idx) = combine_probe_edges.get(&driver) else {
            return true;
        };
        plan.graph
            .neighbors_directed(combine_idx, petgraph::Direction::Incoming)
            .filter(|&pred| pred != driver)
            .all(|build_pred| !candidates.contains(&build_pred) || emitted.contains(&build_pred))
    };

    // A node is runnable once every in-`candidates` predecessor is
    // already emitted. Recomputed each step from `emitted` so that
    // finishing a node exposes its now-unblocked successors.
    while order.len() < candidates.len() {
        let runnable: Vec<petgraph::graph::NodeIndex> = candidates
            .iter()
            .copied()
            .filter(|idx| !emitted.contains(idx))
            .filter(|&idx| {
                plan.graph
                    .neighbors_directed(idx, petgraph::Direction::Incoming)
                    .all(|pred| !candidates.contains(&pred) || emitted.contains(&pred))
            })
            .filter(|&idx| build_ready(idx, &emitted))
            .filter(|&idx| operators_left == 0 || !is_sink(idx))
            .collect();

        // The candidate set is the node set of an acyclic graph, so as
        // long as work remains at least one node has all in-set
        // predecessors satisfied. An empty frontier with work left would
        // mean a cycle, which the planner forbids.
        debug_assert!(
            !runnable.is_empty(),
            "scheduled_pass_order: empty runnable frontier with {} candidates left to emit",
            candidates.len() - order.len()
        );

        let chosen = arbitrator.next_runnable(&runnable, hint);
        if operators_left > 0 && !is_sink(chosen) {
            operators_left -= 1;
        }
        emitted.insert(chosen);
        order.push(chosen);
    }

    order
}

/// Re-project `input` onto `target`: allocate a fresh `Record` whose
/// schema is `target`, copying over any upstream field that `target`
/// still declares. Used at operator boundaries to canonicalize the
/// `SharedStorage<Schema>` on the Record so downstream `SharedStorage::ptr_eq` checks hit
/// the fast path.
pub(crate) fn widen_record_to_schema(input: &Record, target: &SharedStorage<Schema>) -> Record {
    if SharedStorage::ptr_eq(input.schema(), target) {
        return input.clone();
    }
    let mut values: Vec<clinker_record::Value> = Vec::with_capacity(target.column_count());
    for (i, col) in target.columns().iter().enumerate() {
        let v = match input.get(col.as_ref()) {
            Some(v) => v.clone(),
            None => recover_engine_stamped_value(input, target, i, col.as_ref()),
        };
        values.push(v);
    }
    let mut out = Record::new(target.clone(), values);
    // Widening reshapes the schema for the same document's row; carry
    // the envelope context forward so a downstream node reading
    // `$doc.<section>.<field>` resolves against the originating
    // document rather than the empty synthetic context.
    out.set_doc_ctx(input.doc_ctx().clone());
    out
}

/// Recover an engine-stamped column's value when the input does not
/// expose it under the target column name. The N-ary combine
/// decomposition encodes intermediate-step columns as
/// `__<qualifier>__<name>`, so a `$ck.<field>` snapshot column
/// arrives at the final step's body construction under
/// `__<driver>__$ck.<field>` rather than `$ck.<field>` directly.
/// Walk the input schema for any column ending in `__<col>` and
/// recover the value; otherwise default to `Value::Null` (the column
/// remains an unstamped slot, matching the behavior for build sources
/// that never declared the correlation-key field).
fn recover_engine_stamped_value(
    input: &Record,
    target: &SharedStorage<Schema>,
    target_idx: usize,
    target_col: &str,
) -> clinker_record::Value {
    let is_engine_stamped = target
        .field_metadata(target_idx)
        .is_some_and(|m| m.is_engine_stamped());
    if !is_engine_stamped {
        return clinker_record::Value::Null;
    }
    let suffix = format!("__{target_col}");
    if let Some(j) = input
        .schema()
        .columns()
        .iter()
        .position(|n| n.as_ref().ends_with(&suffix))
    {
        return input.values()[j].clone();
    }
    clinker_record::Value::Null
}

/// Copy build-side `$ck.<field>` columns from `build` into `out` per
/// the combine's `propagate_ck` spec. Driver wins on collision: if
/// `out` already carries a non-null value for the column (because
/// `widen_record_to_schema(driver, …)` filled it), the build value is
/// not written. This is the single runtime CK-copy path used by every
/// combine strategy (HashBuildProbe, IEJoin, GraceHash, SortMerge);
/// keeping the policy here means a strategy never has to encode the
/// `$ck` semantics itself.
///
/// `Driver` copies only the engine-managed synthetic CK
/// (`$ck.aggregate.<name>`, stamped
/// [`clinker_record::FieldMetadata::AggregateGroupIndex`]) — the user-
/// declared source CK is suppressed. `All` copies every `$ck.*` column
/// the build record carries. `Named(set)` copies only the listed
/// source-CK fields plus every synthetic-CK column unconditionally.
///
/// Synthetic CK is engine-managed lineage from a relaxed aggregate to
/// its source rows; the user did not declare it, so `propagate_ck`
/// (a knob over user-declared source CK) has no semantic meaning over
/// it. Without this exemption, the detect-phase fan-out from a
/// downstream failure to the aggregator's per-group source-row table
/// would lose its bridge whenever a Combine sat between the relaxed
/// aggregate and the failing node.
pub(crate) fn copy_build_ck_columns(
    out: &mut Record,
    build: &Record,
    spec: &clinker_plan::config::pipeline_node::PropagateCkSpec,
) {
    use clinker_plan::config::pipeline_node::PropagateCkSpec;
    let build_schema = build.schema().clone();
    for (idx, col) in build_schema.columns().iter().enumerate() {
        let Some(field_name) = col.strip_prefix("$ck.") else {
            continue;
        };
        let is_synthetic = matches!(
            build_schema.field_metadata(idx),
            Some(clinker_record::FieldMetadata::AggregateGroupIndex { .. }),
        );
        let allowed = is_synthetic
            || match spec {
                PropagateCkSpec::Driver => false,
                PropagateCkSpec::All => true,
                PropagateCkSpec::Named(names) => names.contains(field_name),
            };
        if !allowed {
            continue;
        }
        if out.schema().index(col.as_ref()).is_none() {
            // Output schema didn't widen for this column — the
            // plan-time `combine_output_row` filtered it out
            // already. Skip rather than silently lose data.
            continue;
        }
        // Driver wins on collision: a non-null value at this slot
        // came from the driver via `widen_record_to_schema`. Only
        // fill when the slot is still null. Synthetic-CK names are
        // unique per aggregate (`$ck.aggregate.<name>`), so a driver
        // and build pairing can collide only when both descend from
        // the same relaxed aggregate, in which case the slot is
        // already populated with the correct lineage.
        match out.get(col.as_ref()) {
            Some(clinker_record::Value::Null) | None => {
                let v = &build.values()[idx];
                out.set(col.as_ref(), v.clone());
            }
            Some(_) => {}
        }
    }
}

/// The output layout one Transform last resolved, reused while its input
/// schema and the set of emitted names stay the same.
///
/// The names a Transform emits can differ per record, so the layout is
/// resolved from the record rather than taken from the plan. Consecutive rows
/// almost always agree, and then every output row shares one schema and its
/// values land by position. Holds one layout whatever the input size.
#[derive(Default)]
pub(crate) struct EmittedLayout {
    last: Option<ResolvedLayout>,
}

struct ResolvedLayout {
    /// Keeps the input schema's address from being reused while pointer
    /// identity is the cache key.
    input: SharedStorage<Schema>,
    /// Emitted names in evaluation order, with the output slot of each.
    emitted: Vec<(String, usize)>,
    output: SharedStorage<Schema>,
}

impl EmittedLayout {
    /// `input` with every emitted field applied: an emitted name that the
    /// input already declares replaces that column in place, and a new name is
    /// appended after every input column.
    ///
    /// Engine-stamp metadata of the input columns is kept, so readers of the
    /// `$ck.<field>` shadow columns still see them as engine columns.
    pub(crate) fn apply(
        &mut self,
        input: &Record,
        emitted: IndexMap<String, clinker_record::Value>,
    ) -> Record {
        let reusable = self.last.as_ref().is_some_and(|layout| {
            SharedStorage::ptr_eq(&layout.input, input.schema())
                && layout
                    .emitted
                    .iter()
                    .map(|(name, _)| name)
                    .eq(emitted.keys())
        });
        if !reusable {
            self.last = None;
        }
        let layout = self
            .last
            .get_or_insert_with(|| ResolvedLayout::resolve(input.schema(), emitted.keys()));

        if SharedStorage::ptr_eq(&layout.output, input.schema()) {
            let mut out = input.clone();
            for ((_, slot), value) in layout.emitted.iter().zip(emitted.into_values()) {
                out.set_value_at(*slot, value);
            }
            return out;
        }
        let mut values = Vec::with_capacity(layout.output.column_count());
        values.extend_from_slice(input.values());
        values.resize(layout.output.column_count(), clinker_record::Value::Null);
        for ((_, slot), value) in layout.emitted.iter().zip(emitted.into_values()) {
            values[*slot] = value;
        }
        let mut out = Record::new(layout.output.clone(), values);
        // The same document's row: a downstream node reading
        // `$doc.<section>.<field>` resolves against the originating document.
        out.set_doc_ctx(input.doc_ctx().clone());
        out
    }
}

impl ResolvedLayout {
    fn resolve<'a>(
        input: &SharedStorage<Schema>,
        names: impl ExactSizeIterator<Item = &'a String>,
    ) -> Self {
        let width = input.column_count();
        let mut missing: Vec<&str> = Vec::new();
        let mut emitted = Vec::with_capacity(names.len());
        for name in names {
            let slot = input.index(name).unwrap_or_else(|| {
                missing.push(name);
                width + missing.len() - 1
            });
            emitted.push((name.clone(), slot));
        }
        let output = if missing.is_empty() {
            input.clone()
        } else {
            let mut builder = SchemaBuilder::with_capacity(width + missing.len());
            for (index, name) in input.columns().iter().enumerate() {
                builder = match input.field_metadata(index) {
                    Some(meta) => builder.with_field_meta(name.as_ref(), meta.clone()),
                    None => builder.with_field(name.as_ref()),
                };
            }
            builder.extend(missing).build()
        };
        Self {
            input: input.clone(),
            emitted,
            output,
        }
    }
}

/// Build the run's `MemoryArbitrator` from the pipeline-level `memory:`
/// block. Resolves `memory.limit` through `parse_memory_limit_bytes`
/// (defaults to 512 MiB when omitted) and chooses the active policy by
/// mapping the `memory.backpressure` knob through `build_policy`.
///
/// A test ledger capacity in `overrides` holds the runtime limit to the
/// smaller of it and `memory.limit`; the arbitrator keeps `memory.limit` as
/// its configured limit. The arbitrator is the run's one limit reader:
/// operator budgets and spill thresholds take the runtime limit from it, so
/// a capacity reaches every runtime decision.
pub(crate) fn build_arbitrator_from_config(
    config: &PipelineConfig,
    overrides: &super::MemoryTestOverrides,
) -> Result<crate::pipeline::memory::MemoryArbitrator, PipelineError> {
    let mem = &config.pipeline.memory;
    // Called only after the run boundary validated `memory.limit`, so the
    // default-on-error fallback never fires here on the run path; it keeps the
    // builder total rather than re-surfacing an already-rejected error.
    let limit = clinker_plan::config::utils::parse_memory_limit_bytes(mem.limit.as_deref())
        .unwrap_or(clinker_plan::config::utils::DEFAULT_MEMORY_LIMIT_BYTES);
    // `resume_threshold` is validated at plan time (E324) to sit inside
    // `(0, DEFAULT_SPILL_THRESHOLD)`; omitted → the 0.70 default. The soft
    // fraction is the shared `DEFAULT_SPILL_THRESHOLD` constant rather than
    // a bare literal so plan-side validation and this builder agree.
    let resume_threshold = mem
        .resume_threshold
        .unwrap_or(clinker_plan::config::utils::DEFAULT_RESUME_THRESHOLD);
    let arbitrator = crate::pipeline::memory::MemoryArbitrator::with_policy(
        limit,
        clinker_plan::config::utils::DEFAULT_SPILL_THRESHOLD,
        resume_threshold,
        crate::pipeline::memory::build_policy(mem.backpressure),
    );
    if let Some(capacity) = overrides.ledger_capacity() {
        // Nothing is charged to a fresh arbitrator, so no capacity is below
        // its charged total; a refusal here is a broken invariant.
        arbitrator
            .cap_runtime_limit(capacity)
            .map_err(|error| PipelineError::Internal {
                op: "memory-arbitrator",
                node: "pipeline".to_string(),
                detail: format!("a fresh ledger refused capacity {capacity}: {error}"),
            })?;
    }
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(shortfall) = overrides.forced_shortfall() {
        arbitrator.arm_forced_shortfall(shortfall.clone());
    }
    #[cfg(any(test, feature = "test-utils"))]
    if overrides.reads_no_process_memory() {
        arbitrator.read_no_process_memory();
    }
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(record) = overrides.hard_limit_reclaims() {
        arbitrator.record_hard_limit_reclaims(record.clone());
    }
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(record) = overrides.source_drain_charges() {
        arbitrator.record_source_drain_charges(record.clone());
    }
    Ok(arbitrator)
}

/// The runtime memory limit as an operator budget in bytes: the run
/// arbitrator's limit, so a test capacity reaches the operators too.
/// Narrowed from `u64` to `usize`; on a 32-bit host a limit above
/// `usize::MAX` saturates rather than wrapping.
pub(crate) fn operator_memory_limit(
    arbitrator: &crate::pipeline::memory::MemoryArbitrator,
) -> usize {
    usize::try_from(arbitrator.limit()).unwrap_or(usize::MAX)
}

/// Render a group key as a bare bracketed value list: `["A-1", 3]`.
///
/// **This form carries an output-ordering contract.** Correlation commit and
/// cascading-retract detection sort their group keys by this string to fix the
/// order groups flush to writers, so its rendering decides emitted record
/// order. See [`format_group_key_part`] for what that constrains.
///
/// Pure and non-blocking; allocates per key part. The sort callers deliberately
/// use `sort_by_key` rather than caching every rendered key: repeated rendering
/// costs CPU, but retaining one string per group would add uncharged
/// cardinality-shaped memory to an already memory-sensitive path.
pub(crate) fn format_group_key(key: &[GroupByKey]) -> String {
    let parts: Vec<String> = key.iter().map(format_group_key_part).collect();
    format!("[{}]", parts.join(", "))
}

/// Render one group-key component of [`format_group_key`].
///
/// **The escaping and formatting decisions here are load-bearing for output
/// order, not only for diagnostics.** [`format_group_key`] feeds the
/// correlation-commit and retract-detection sorts, so unquoting a string for
/// readability, changing numeric formatting, or adding truncation reorders
/// committed records and diverges the byte-stable goldens. Such a change needs
/// those fixtures re-read, not just a diagnostic eyeballed.
///
/// Rendering fidelity, by variant: `Str` is quoted (so an empty or
/// space-padded key stays visible), `Int` is exact at any magnitude, and
/// `Decimal` round-trips through [`GroupByKey::to_value`] at its normalized
/// scale. `Float` renders through `f64`'s shortest round-trip form, so an
/// integral float prints without a fraction.
fn format_group_key_part(k: &GroupByKey) -> String {
    match k {
        GroupByKey::Null => "null".to_string(),
        GroupByKey::Bool(b) => b.to_string(),
        GroupByKey::Int(i) => i.to_string(),
        GroupByKey::Float(bits) => f64::from_bits(*bits).to_string(),
        GroupByKey::Decimal(_) => k.to_value().to_string(),
        GroupByKey::Str(s) => format!("{s:?}"),
        GroupByKey::Date(d) => d.to_string(),
        GroupByKey::DateTime(ts) => ts.to_string(),
    }
}

/// Hard error (E310) for one Reshape or Cull group that is too large to hold
/// whole at finalize.
///
/// Both nodes evaluate a group as a whole, so a group whose reloaded
/// footprint exceeds the limit has no representation within it; spilling
/// bounds the cross-group and ingest peaks but cannot help here. This is a
/// memory condition, not an invariant violation: the author's data outgrew
/// the configured limit. The report names `node`, `surface` and the group's
/// footprint as the request, and identifies the group by where its first row
/// came from (`first_row`), never by its key, which is a record value.
/// `first_row` is `None` when no Source is known for that row; the report
/// then names no group.
pub(crate) fn giant_group_error(
    arbitrator: &crate::pipeline::memory::MemoryArbitrator,
    node_name: &str,
    surface: clinker_plan::runtime_error::MemorySurface,
    group_bytes: u64,
    first_row: Option<clinker_plan::runtime_error::RowPosition>,
) -> PipelineError {
    let mut report = arbitrator.refusal_report(node_name, surface, group_bytes);
    report.group_first_row = first_row;
    PipelineError::MemoryBudgetExceeded { report }
}

/// The section of `clinker explain --code E310` that starts at the level-4
/// `heading`, up to the next heading of that level: the remedy a report
/// routes an author to. Runs of whitespace (the page's line wrapping) read
/// as one space.
#[cfg(test)]
pub(crate) fn e310_section(heading: &str) -> String {
    let page = clinker_plan::plan::explain_provenance::explain_code("E310")
        .expect("the E310 page is registered");
    let start = page
        .find(&format!("#### {heading}\n"))
        .unwrap_or_else(|| panic!("the E310 page has a {heading:?} section"));
    let body = &page[start..];
    let end = body[5..].find("\n#### ").map_or(body.len(), |at| at + 5);
    body[..end].split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::operator_memory_limit;
    use crate::executor::MemoryTestOverrides;

    const MINIMAL_PIPELINE: &str = r#"
pipeline:
  name: budget_parse
  memory: { limit: "__LIMIT__" }
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - { name: a, type: string }
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: out.csv
"#;

    /// The operator budget a run of the minimal pipeline at `limit` sizes
    /// from: the limit of the arbitrator production builds for it.
    fn budget_for(limit: &str) -> usize {
        let yaml = MINIMAL_PIPELINE.replace("__LIMIT__", limit);
        let config = clinker_plan::config::parse_config(&yaml).expect("minimal pipeline parses");
        let arbitrator =
            super::build_arbitrator_from_config(&config, &MemoryTestOverrides::process())
                .expect("a fresh arbitrator");
        operator_memory_limit(&arbitrator)
    }

    /// Build a pipeline-scoped arbitrator from a `memory:` inline block,
    /// exercising the same `build_arbitrator_from_config` path production uses.
    fn arbitrator_for_memory(memory_inline: &str) -> crate::pipeline::memory::MemoryArbitrator {
        let yaml = MINIMAL_PIPELINE.replace(r#"memory: { limit: "__LIMIT__" }"#, memory_inline);
        let config = clinker_plan::config::parse_config(&yaml).expect("pipeline parses");
        super::build_arbitrator_from_config(&config, &MemoryTestOverrides::process())
            .expect("a fresh arbitrator")
    }

    /// The layout is resolved from each row's emitted names, so a row that
    /// emits other names, or arrives on another schema, gets its own.
    #[test]
    fn an_emitted_layout_follows_the_names_and_schema_of_each_row() {
        use super::EmittedLayout;
        use clinker_record::owned_storage::SharedStorage;
        use clinker_record::{FieldMetadata, Record, SchemaBuilder, Value};
        use indexmap::IndexMap;
        let meta = FieldMetadata::source_correlation("id");
        let input_schema = SchemaBuilder::new()
            .with_field("id")
            .with_field_meta("$ck.id", meta.clone())
            .build();
        let input = Record::new(
            input_schema.clone(),
            vec![Value::Integer(1), Value::Integer(1)],
        );
        let emit = |fields: &[(&str, i64)]| -> IndexMap<String, Value> {
            fields
                .iter()
                .map(|(name, value)| (name.to_string(), Value::Integer(*value)))
                .collect()
        };
        let shape = |record: &Record| -> Vec<(String, Value)> {
            record
                .iter_all_fields()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect()
        };
        let expect =
            |fields: &[(&str, i64)]| -> Vec<(String, Value)> { emit(fields).into_iter().collect() };

        let mut layout = EmittedLayout::default();
        let first = layout.apply(&input, emit(&[("x", 2), ("id", 9)]));
        assert_eq!(shape(&first), expect(&[("id", 9), ("$ck.id", 1), ("x", 2)]));
        assert_eq!(first.schema().field_metadata(1), Some(&meta));
        let second = layout.apply(&input, emit(&[("x", 3), ("id", 8)]));
        assert_eq!(
            shape(&second),
            expect(&[("id", 8), ("$ck.id", 1), ("x", 3)])
        );
        assert!(SharedStorage::ptr_eq(first.schema(), second.schema()));

        let fewer = layout.apply(&input, emit(&[("x", 4)]));
        assert_eq!(shape(&fewer), expect(&[("id", 1), ("$ck.id", 1), ("x", 4)]));
        let other_order = layout.apply(&input, emit(&[("y", 5), ("x", 6)]));
        assert_eq!(
            shape(&other_order),
            expect(&[("id", 1), ("$ck.id", 1), ("y", 5), ("x", 6)])
        );
        let overwrite_only = layout.apply(&input, emit(&[("id", 7)]));
        assert_eq!(shape(&overwrite_only), expect(&[("id", 7), ("$ck.id", 1)]));
        assert!(SharedStorage::ptr_eq(
            overwrite_only.schema(),
            &input_schema
        ));

        let other = Record::new(
            SchemaBuilder::new().with_field("x").build(),
            vec![Value::Integer(0)],
        );
        let moved = layout.apply(&other, emit(&[("id", 7)]));
        assert_eq!(shape(&moved), expect(&[("x", 0), ("id", 7)]));
    }

    #[test]
    fn build_arbitrator_applies_default_resume_threshold_when_omitted() {
        // An omitted `resume_threshold` resolves to the 0.70 default, so
        // resume_limit = 0.70 * hard; the soft threshold stays 0.80 * hard.
        let arb = arbitrator_for_memory(r#"memory: { limit: "512M" }"#);
        let hard = 512 * 1024 * 1024u64;
        assert_eq!(arb.hard_limit(), hard);
        assert_eq!(arb.resume_limit(), (hard as f64 * 0.70) as u64);
        assert_eq!(arb.spill_threshold_bytes(), (hard as f64 * 0.80) as u64);
    }

    #[test]
    fn build_arbitrator_honors_custom_resume_threshold() {
        // A set `resume_threshold` threads through to resume_limit unchanged.
        let arb = arbitrator_for_memory(r#"memory: { limit: "512M", resume_threshold: 0.5 }"#);
        let hard = 512 * 1024 * 1024u64;
        assert_eq!(arb.resume_limit(), (hard as f64 * 0.5) as u64);
    }

    #[test]
    fn aggregate_spill_budget_honors_binary_suffixes() {
        // The aggregate / sort spill budget must resolve the same binary
        // suffixes as the arbitrator ceiling. A `K` suffix that the budget
        // parser silently dropped used to size a 256 KiB arbitrator but a
        // 512 MiB spill budget; this pins the single-parser equivalence.
        assert_eq!(budget_for("256K"), 256 * 1024);
        assert_eq!(budget_for("256k"), 256 * 1024);
        assert_eq!(budget_for("4M"), 4 * 1024 * 1024);
        assert_eq!(budget_for("2G"), 2 * 1024 * 1024 * 1024);
        assert_eq!(budget_for("1024"), 1024);
    }

    #[test]
    fn aggregate_spill_budget_matches_arbitrator_parser() {
        // The budget the aggregate arm sizes from is the arbitrator's own
        // limit, which the one `memory.limit` parser sets, so a suffixed
        // limit yields the same byte count on both paths — no divergence
        // between the arbitrator limit and the aggregate spill budget.
        for limit in ["256K", "4M", "2G", "1024"] {
            let yaml = MINIMAL_PIPELINE.replace("__LIMIT__", limit);
            let config = clinker_plan::config::parse_config(&yaml).expect("parses");
            let arbitrator_ceiling = clinker_plan::config::utils::parse_memory_limit_bytes(
                config.pipeline.memory.limit.as_deref(),
            )
            .unwrap_or(clinker_plan::config::utils::DEFAULT_MEMORY_LIMIT_BYTES);
            assert_eq!(
                budget_for(limit) as u64,
                arbitrator_ceiling,
                "aggregate spill budget for {limit:?} must equal the arbitrator ceiling"
            );
        }
    }
}
