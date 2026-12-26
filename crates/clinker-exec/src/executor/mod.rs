pub mod capabilities;
#[cfg(feature = "debugger")]
pub mod debugger;
pub mod preparation;
pub mod stage_metrics;

pub(crate) mod aggregate_dispatch;
pub(crate) mod batch_handoff;
pub mod combine;
pub(crate) mod combine_dispatch;
pub(crate) mod commit;
pub(crate) mod composition_dispatch;
mod context;
pub(crate) mod correlation_dispatch;
pub(crate) mod cull_dispatch;
pub(crate) mod diagnostic_preview;
pub(crate) mod dispatch;
mod dlq;
pub(crate) mod document_dlq;
pub(crate) mod envelope;
pub(crate) mod envelope_dispatch;
pub(crate) mod extent_log;
pub(crate) mod held_dead_letters;
pub(crate) mod held_failure;
mod ingest;
pub(crate) mod invariant;
pub(crate) mod merge_dispatch;
pub mod node_buffer;
pub(crate) mod node_buffer_spill;
mod params;
pub(crate) mod parked_generations;
mod registry;
pub(crate) mod reshape_dispatch;
mod route;
pub(crate) mod route_dispatch;
mod schema_check;
pub(crate) mod sink_dispatch;
pub(crate) mod sort_dispatch;
pub(crate) mod source_activation;
pub(crate) mod source_dispatch;
mod source_rows;
pub mod source_stream;
pub mod spill_purge;
pub(crate) mod step_observer;
pub mod storage_validate;
pub(crate) mod stream_event;
pub(crate) mod stream_hop;
mod streaming;
pub(crate) mod structured_output_guard;
pub(crate) mod time_window;
pub(crate) mod transform;
pub(crate) mod transform_dispatch;
pub(crate) mod truncation_report;
mod undelivered_rows;
mod util;
pub(crate) mod watermark;
pub(crate) mod window_runtime;

pub use batch_handoff::DEFAULT_BATCH_SIZE;
use clinker_core_types::QuoteName;
use context::{SourceRuntimePolicy, build_stable_eval_context};
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use dispatch::DispatchFaultGuard;
pub use dlq::{DlqEntry, DlqFailureStamp};
pub(crate) use dlq::{SourceRejectionEvent, SourceRejectionKind};
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use document_dlq::take_document_dlq_peak_charged_bytes_for_testing;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use document_dlq::{DocumentDlqTeardown, take_document_dlq_teardown_for_testing};
pub use ingest::build_source_format_reader;
use ingest::ingest_source_body;
use params::sum_cpu_io_totals;
pub use params::{
    ExecutionReport, MemoryTestOverrides, PipelineRunParams, PreviewPolicy, RunPolicy,
};
#[cfg(any(test, feature = "test-utils"))]
pub use params::{
    ForcedShortfall, HardLimitReclaim, HardLimitReclaims, IN_PROCESS_BASELINE_BYTES,
    SourceDrainCharge, SourceDrainCharges, StreamingEnd, StreamingEnds, StreamingInputEnd,
};
pub use registry::WriterRegistry;
pub(crate) use registry::build_format_writer;
pub(crate) use route::CompiledRoute;
pub use step_observer::{Step, StepEmit, StepObserver, StepState};
pub use storage_validate::{
    CapHeadroomWarning, FreeSpaceWarning, ResolvedStorage, StorageValidationError,
    validate_storage_config,
};
pub use stream_event::{OutputDeliveryId, SourceRowId};
pub(crate) use streaming::StreamingSinkThread;
use streaming::{compute_streaming_sink_specs, streaming_sink};
pub(crate) use transform::{
    WindowedEvalCtx, evaluate_single_transform, evaluate_single_transform_windowed,
};
use util::scheduled_pass_order;
pub(crate) use util::{
    EmittedLayout, build_arbitrator_from_config, copy_build_ck_columns, format_group_key,
    giant_group_error, operator_memory_limit, widen_record_to_schema,
};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::sync::Arc;

use chrono::Utc;
use clinker_record::{PipelineCounters, RecordStorage, Value};
use indexmap::IndexMap;

use crate::pipeline::memory::rss_bytes;
use clinker_plan::config::PipelineConfig;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::ExecutionPlanDag;

#[cfg(test)]
type RunAllocationObserver = Box<
    dyn FnMut(
        &Arc<crate::pipeline::memory::MemoryArbitrator>,
        &clinker_record::owned_storage::AllocationResources,
    ),
>;

#[cfg(test)]
thread_local! {
    static RUN_ALLOCATION_OBSERVER: std::cell::RefCell<Option<RunAllocationObserver>> = const { std::cell::RefCell::new(None) };
}

/// Scoped observation of the public entrypoint's actual run resources. This
/// test-only seam neither supplies the run's arbitrator nor changes admission.
#[cfg(test)]
struct RunAllocationObserverGuard(Option<RunAllocationObserver>);

#[cfg(test)]
impl RunAllocationObserverGuard {
    fn install(observer: RunAllocationObserver) -> Self {
        Self(RUN_ALLOCATION_OBSERVER.with_borrow_mut(|slot| slot.replace(observer)))
    }
}

#[cfg(test)]
impl Drop for RunAllocationObserverGuard {
    fn drop(&mut self) {
        RUN_ALLOCATION_OBSERVER.with_borrow_mut(|slot| *slot = self.0.take());
    }
}

/// Map from source-node name to the input feeding that source.
///
/// The value is a [`crate::source::SourceInput`], generalized off the
/// file-slot model so a non-file transport registers without being
/// forced through the file abstractions. The `Files` arm carries the
/// ordered file slots (one per matched file; the executor concatenates
/// them via [`crate::source::multi_file::MultiFileFormatReader`] and
/// stamps each record with its originating file); the `Records` arm
/// carries a ready-to-drive [`crate::source::RecordSource`]. Both arms
/// feed the identical `SourceIngestChannel` — the dispatcher never
/// branches on transport.
pub type SourceReaders = HashMap<String, crate::source::SourceInput>;

/// Re-export so callers building a [`SourceReaders`] reach the transport
/// variants and the row-yielding contract through the same module that
/// owns the registry alias and [`single_file_reader`].
pub use crate::source::{RecordSource, SourceInput};

/// Dispatch result threaded out of `execute_dag` and
/// `execute_dag_branching` and folded into the [`ExecutionReport`].
/// Per-run summary fed up from `execute_dag_branching` into
/// [`ExecutionReport`] construction. Each field is the final, post-walk
/// state of an executor counter or bookkeeping table; the consumer
/// (`run_with_readers_writers`) folds them into the user-facing report
/// and may layer derived stages on top.
pub(crate) struct DispatchOutcome {
    /// Aggregate pipeline counters: total / ok / dlq / records-written.
    pub(crate) counters: PipelineCounters,
    /// Dead-letter counters by stage and category, and rows written per
    /// bucket. Bounded by the plan.
    pub(crate) dead_letters: crate::dlq::DlqReport,
    /// Peak process RSS observed across chunk boundaries. `None` on
    /// platforms where RSS measurement is unavailable.
    pub(crate) peak_rss_bytes: Option<u64>,
    /// Per-source / per-file event-time watermarks accumulated by the
    /// ingest tasks. Carried through so the report can roll them up to
    /// source-level and effective-watermark granularities.
    pub(crate) watermarks: crate::executor::watermark::PerSourceWatermarks,
    /// Per-source forward-progress rollback cursors at run completion,
    /// keyed by Source-node name. Sources that never emitted a clean
    /// record are absent.
    pub(crate) per_source_rollback_cursors: BTreeMap<String, u64>,
    /// Finalized per-source ingest record counts, keyed by Source-node
    /// name. Built from the executor's per-source count map at run
    /// close; sources whose finalize slot is still unstamped (`None`)
    /// are omitted rather than fabricated as zero. The synthetic
    /// pipeline-wide rollup slot stamped under
    /// `dispatch::MERGED_SOURCE_NAME` is excluded — this map exposes
    /// declared sources only.
    pub(crate) per_source_record_counts: BTreeMap<String, u64>,
    /// Per-source DLQ entry counts, keyed by Source-node name. Sources
    /// with zero DLQ entries are absent (matching the
    /// `per_source_rollback_cursors` precedent of "absent = none
    /// landed"). The synthetic `MERGED_SOURCE_NAME` slot is filtered
    /// out on the way through.
    pub(crate) per_source_dlq_counts: BTreeMap<String, u64>,
    /// `true` when a chunk-boundary shutdown poll tripped and the topo
    /// walk unwound early. Carried up so the report surfaces the
    /// interrupted state to the CLI.
    pub(crate) interrupted: bool,
    /// Advisory end-of-run findings, already rendered. Today: the per-Sink
    /// `mapping:` report (W365 / W366). Never fatal — by the time a stream
    /// ends its sibling Outputs have written.
    pub(crate) advisories: Vec<String>,
}

/// Source outcomes and resource totals established at the same join boundary.
/// The join operation must finish every worker, including on error; no final
/// resource snapshot is available while a worker can still retain or release it.
#[derive(Debug)]
struct SourceCompletion {
    outcomes: Vec<ingest::IngestTaskOutcome>,
    cumulative_spill_bytes: u64,
    per_stage_spill_bytes: BTreeMap<String, u64>,
    per_stage_spill_bytes_written: BTreeMap<String, u64>,
    peak_consumer_usage_bytes: u64,
    per_node_peak_charged_bytes: BTreeMap<String, u64>,
    memory_limit_bytes: u64,
}

impl SourceCompletion {
    fn join(
        memory: &crate::pipeline::memory::MemoryArbitrator,
        join_workers: impl FnOnce() -> Result<Vec<ingest::IngestTaskOutcome>, PipelineError>,
    ) -> Result<Self, PipelineError> {
        let outcomes = join_workers()?;
        Ok(Self {
            outcomes,
            cumulative_spill_bytes: memory.cumulative_spill_bytes(),
            per_stage_spill_bytes: memory.per_stage_spill_bytes(),
            per_stage_spill_bytes_written: memory.per_stage_spill_bytes_written(),
            peak_consumer_usage_bytes: memory.peak_consumer_usage(),
            per_node_peak_charged_bytes: memory.per_node_peak_charged_bytes(),
            memory_limit_bytes: memory.ledger_capacity(),
        })
    }
}

/// Borrowed, read-only inputs threaded through `execute_dag` and
/// `execute_dag_branching`: the compiled program, the bound plan, and
/// the per-run parameters. Grouped so both entry points share one
/// `&` argument instead of six positional borrows, and so the owned
/// run-scoped resources in [`DagExecResources`] stay visually distinct
/// from the inputs that outlive the call.
struct DagExecInputs<'a> {
    /// Pipeline configuration: node list, error-handling policy,
    /// concurrency knobs, output configs.
    config: &'a PipelineConfig,
    /// Declared Source configs in declaration order. Borrowed for
    /// per-source seeding (watermark idle-timeouts, count slots).
    source_configs: &'a [clinker_plan::config::SourceConfig],
    /// Topologically-sorted execution DAG walked by the dispatcher.
    plan: &'a ExecutionPlanDag,
    /// Bound composition bodies the dispatcher re-enters while walking
    /// the plan — the runtime-retained slice of the compile artifacts.
    composition_bodies: &'a clinker_plan::plan::composition_body::CompositionBodies,
    /// Planner column-statistics catalog, seeded into the runtime
    /// accumulator at context construction.
    statistics: &'a clinker_plan::plan::statistics::StatisticsCatalog,
    /// Per-run parameters: execution / batch ids, channel variable
    /// overrides, shutdown token.
    params: &'a PipelineRunParams,
    /// Resolved scheduler/preview policy for this run.
    run_policy: RunPolicy,
    /// The compiled dead-letter layout: each bucket, its header, and the rule
    /// routing a source's rows to one. `None` without a dead-letter block.
    dlq_layout: Option<&'a clinker_plan::plan::dlq_layout::DlqLayout>,
}

/// Owned, run-scoped resources moved through `execute_dag` into
/// `execute_dag_branching`, where they are consumed when the dispatch
/// [`dispatch::ExecutorContext`] is built. Distinct from
/// [`DagExecInputs`] because every field here transfers ownership into
/// the walk rather than being borrowed for its duration.
struct DagExecResources {
    writer_resources: clinker_format::preparation::WriterResources,
    allocation_resources: clinker_record::owned_storage::AllocationResources,
    /// Builds the allocation view each activated body Source reads through,
    /// charged in that Source's name.
    allocation_attribution: preparation::AllocationAttribution,
    /// Executor-owned sealed Source capabilities for body activation.
    source_activation: Option<source_activation::SourceActivationController>,
    /// One live crossbeam `Receiver` per declared Source, drained by
    /// the Source dispatch arm.
    source_records: HashMap<String, crate::executor::source_stream::SourceReceiver>,
    /// Arbitrator registration for each declared Source's ingest-channel
    /// consumer, keyed by Source node name in lockstep with
    /// `source_records`. The dispatch arm that takes a source's receiver
    /// out of `source_records` also owns this entry and releases it once it
    /// has taken the Source's `Ended`, so a drained source's per-attempt
    /// queued charge leaves the ledger total `sum_consumer_usage` reads
    /// instead of freezing until arbitrator drop.
    source_consumers: HashMap<
        String,
        (
            crate::pipeline::memory::ConsumerId,
            Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// Single + fan-out output writers, split into the dispatcher's
    /// `writers` / `fan_out_writers` maps at context construction.
    writers: WriterRegistry,
    /// Pipeline-scoped spill directory bundled with its held `.lock`, kept until
    /// the walk drains so operator-side spill files survive the topo loop. The
    /// held lock marks the spill dir as live; the next run's startup crash-purge
    /// reaps only dirs whose lock it can acquire. The guard's `Drop` releases the
    /// lock before removing the directory on every teardown path. The cached
    /// `Arc<Path>` operators spill into is derived from this guard's `path()`
    /// inside the walk, so the path handle and the liveness guard never diverge.
    spill_root: Arc<crate::executor::spill_purge::SpillDir>,
    /// Run-scoped stop flag tripped on downstream step failure.
    failure_stop: crate::pipeline::shutdown::FailureStop,
    /// Per-source / per-file event-time watermarks, carried through and
    /// returned in the [`DispatchOutcome`] for report roll-up.
    watermarks: crate::executor::watermark::PerSourceWatermarks,
    /// Pipeline-scoped memory arbitrator that envelopes every spill /
    /// back-pressure decision across the run.
    memory_budget: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,
    /// The run's kernel pool, built before the Source threads so an order
    /// barrier and the walk's kernels share one worker set.
    kernel_pool: std::sync::Arc<rayon::ThreadPool>,
}

/// Helper for callers (mostly tests and benchmarks) that have a single
/// in-memory reader per source: wraps it in the one-element file-slot
/// [`crate::source::SourceInput::Files`] shape the reader registry
/// expects, hiding the transport variant so the common single-file case
/// registers in one call.
pub fn single_file_reader(
    path: impl Into<std::path::PathBuf>,
    reader: Box<dyn Read + Send>,
) -> crate::source::SourceInput {
    crate::source::SourceInput::Files(vec![crate::source::multi_file::FileSlot::new(path, reader)])
}

/// Dummy storage type for streaming (no-window) evaluation.
/// Used to satisfy the `S: RecordStorage` type parameter when `window` is `None`.
pub(crate) struct NullStorage;
impl RecordStorage for NullStorage {
    fn resolve_field(&self, _: u64, _: &str) -> Option<&Value> {
        None
    }
    fn resolve_qualified(&self, _: u64, _: &str, _: &str) -> Option<&Value> {
        None
    }
    fn available_fields(&self, _: u64) -> Vec<&str> {
        vec![]
    }
    fn record_count(&self) -> u64 {
        0
    }
}

/// Unified pipeline executor. Plan-driven branching:
/// - Streaming (single-pass) when no window functions
/// - TwoPass (arena + indices) when windows are present
pub struct PipelineExecutor;

fn run_capability_error(error: capabilities::RunCapabilityError) -> PipelineError {
    PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
        "activation admission failed: {error}"
    )))
}

fn build_kernel_pool(
    run_policy: RunPolicy,
) -> Result<std::sync::Arc<rayon::ThreadPool>, PipelineError> {
    let builder = rayon::ThreadPoolBuilder::new().num_threads(run_policy.thread_capacity().get());
    Ok(std::sync::Arc::new(builder.build().map_err(|error| {
        PipelineError::ThreadPool(error.to_string())
    })?))
}

impl PipelineExecutor {
    fn configured_run_policy(config: &PipelineConfig) -> RunPolicy {
        let configured = config
            .pipeline
            .concurrency
            .as_ref()
            .and_then(|concurrency| concurrency.threads)
            .and_then(std::num::NonZeroUsize::new);
        let capacity = configured.unwrap_or_else(|| {
            std::thread::available_parallelism().unwrap_or(std::num::NonZeroUsize::MIN)
        });
        RunPolicy::new(capacity, PreviewPolicy::Disabled)
    }

    /// `&CompiledPlan`-consuming public entry point.
    ///
    /// Accepts the typed `CompiledPlan` handle returned by
    /// [`clinker_plan::config::PipelineConfig::compile`] and executes its
    /// stored DAG, composition bodies, statistics, and DLQ layout directly via
    /// [`Self::run_admitted_plan_with_readers_writers`] without recompiling the
    /// embedded [`PipelineConfig`]. Every declared Source is ingested through
    /// the same code path; there is no "primary" driving source. DAG
    /// dispatch order is determined by topological walk of the plan,
    /// not by source declaration order.
    ///
    /// Compile-fail guarantee — `&PipelineConfig` is NOT accepted:
    ///
    /// ```compile_fail
    /// use clinker_exec::executor::PipelineExecutor;
    /// use clinker_plan::config::PipelineConfig;
    /// use std::collections::HashMap;
    /// fn _demo(cfg: &PipelineConfig, params: &clinker_exec::executor::PipelineRunParams) {
    ///     let _ = PipelineExecutor::run_plan_with_readers_writers(
    ///         cfg, // ← should be &CompiledPlan, not &PipelineConfig
    ///         HashMap::new(),
    ///         HashMap::new(),
    ///         params,
    ///     );
    /// }
    /// ```
    ///
    /// The executor is fully synchronous: it drives source ingest on
    /// `std::thread` workers, runs the parallel sections of CPU-bound
    /// operator kernels (sort, grace-hash, IEJoin, sort-merge) on a
    /// run-scoped Rayon pool, and
    /// blocks the calling thread on bounded crossbeam channels for
    /// back-pressure. No async runtime is required.
    pub fn run_plan_with_readers_writers<W: Into<WriterRegistry>>(
        plan: &clinker_plan::plan::CompiledPlan,
        readers: SourceReaders,
        writers: W,
        params: &PipelineRunParams,
    ) -> Result<ExecutionReport, PipelineError> {
        let capabilities =
            capabilities::AdmittedRunCapabilities::uncredentialed(plan.dag().source_activation())
                .map_err(run_capability_error)?;
        Self::run_admitted_plan_with_readers_writers(plan, capabilities, readers, writers, params)
    }

    /// Run a compiled plan while retaining its sealed activation contract.
    ///
    /// The bundle is validated against this exact compiled activation inventory
    /// before ingest and dispatch begin. The supplied `CompiledPlan` is
    /// executed directly without recompiling its embedded config (D-01, D-02,
    /// D-05, D-06). Composition-body Sources consume their opaque openers and
    /// complete group leases; top-level Sources continue to use caller-supplied
    /// readers. The controller retains every opened session until its
    /// composition scope finishes, and unwinding releases every remaining lease
    /// and session.
    pub fn run_admitted_plan_with_readers_writers<W: Into<WriterRegistry>>(
        plan: &clinker_plan::plan::CompiledPlan,
        capabilities: capabilities::AdmittedRunCapabilities,
        readers: SourceReaders,
        writers: W,
        params: &PipelineRunParams,
    ) -> Result<ExecutionReport, PipelineError> {
        Self::run_admitted_plan_with_readers_writers_in_context(
            plan,
            capabilities,
            readers,
            writers,
            params,
            clinker_plan::config::CompileContext::default(),
        )
    }

    /// Run a compiled plan directly without recompiling.
    ///
    /// `_compile_ctx` is retained for signature compatibility; all semantic
    /// planning results, schemas, CXL modules, composition bodies, and
    /// statistics are consumed straight from `plan` (D-01, D-02, D-05, D-06).
    ///
    /// # Errors
    ///
    /// Surfaces every failure of the underlying run: capability validation,
    /// memory budget admission, reader/writer setup errors, and runtime
    /// operator failures.
    pub fn run_plan_with_readers_writers_in_context<W: Into<WriterRegistry>>(
        plan: &clinker_plan::plan::CompiledPlan,
        readers: SourceReaders,
        writers: W,
        params: &PipelineRunParams,
        _compile_ctx: clinker_plan::config::CompileContext,
    ) -> Result<ExecutionReport, PipelineError> {
        let capabilities =
            capabilities::AdmittedRunCapabilities::uncredentialed(plan.dag().source_activation())
                .map_err(run_capability_error)?;
        Self::run_admitted_plan_with_readers_writers_in_context(
            plan,
            capabilities,
            readers,
            writers,
            params,
            _compile_ctx,
        )
    }

    /// Run a compiled plan directly with a retained activation contract.
    ///
    /// Capability ownership and cleanup match
    /// [`Self::run_admitted_plan_with_readers_writers`]. `_compile_ctx` is
    /// retained for signature compatibility and is not used to recompile `plan`.
    pub fn run_admitted_plan_with_readers_writers_in_context<W: Into<WriterRegistry>>(
        plan: &clinker_plan::plan::CompiledPlan,
        capabilities: capabilities::AdmittedRunCapabilities,
        readers: SourceReaders,
        writers: W,
        params: &PipelineRunParams,
        _compile_ctx: clinker_plan::config::CompileContext,
    ) -> Result<ExecutionReport, PipelineError> {
        let run_policy = Self::configured_run_policy(plan.config());
        Self::run_admitted_plan_with_readers_writers_in_context_with_policy(
            plan,
            capabilities,
            readers,
            writers,
            params,
            run_policy,
            _compile_ctx,
        )
    }

    /// Run a compiled plan directly with one already-resolved scheduler and
    /// preview policy.
    ///
    /// CLI callers use this entry so the capacity reported after execution is
    /// the same nonzero value that sizes real kernel and Source-read work.
    /// `_compile_ctx` is retained for signature compatibility and is not used
    /// to recompile `plan`.
    pub fn run_admitted_plan_with_readers_writers_in_context_with_policy<
        W: Into<WriterRegistry>,
    >(
        plan: &clinker_plan::plan::CompiledPlan,
        capabilities: capabilities::AdmittedRunCapabilities,
        readers: SourceReaders,
        writers: W,
        params: &PipelineRunParams,
        run_policy: RunPolicy,
        _compile_ctx: clinker_plan::config::CompileContext,
    ) -> Result<ExecutionReport, PipelineError> {
        if matches!(run_policy.preview(), PreviewPolicy::ConfigOnly) {
            return Err(PipelineError::Internal {
                op: "run-policy",
                node: "pipeline".to_string(),
                detail: "config-only policy must stop before executor entry".to_string(),
            });
        }
        capabilities
            .ensure_matches(plan.dag().source_activation())
            .map_err(run_capability_error)?;
        let source_runtime = SourceRuntimePolicy::new(run_policy);
        let source_activation = source_activation::SourceActivationController::new(
            plan.dag().source_activation().clone(),
            capabilities,
            source_runtime,
        );
        Self::execute_compiled_plan_with_policy(
            plan,
            readers,
            writers.into(),
            params,
            run_policy,
            Some(source_activation),
        )
    }

    #[cfg(test)]
    fn run_admitted_plan_with_readers_writers_and_arbitrator(
        plan: &clinker_plan::plan::CompiledPlan,
        capabilities: capabilities::AdmittedRunCapabilities,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        _compile_ctx: clinker_plan::config::CompileContext,
        memory_budget: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,
    ) -> Result<ExecutionReport, PipelineError> {
        capabilities
            .ensure_matches(plan.dag().source_activation())
            .map_err(run_capability_error)?;
        let run_policy = Self::configured_run_policy(plan.config());
        let source_runtime = SourceRuntimePolicy::new(run_policy);
        let source_activation = source_activation::SourceActivationController::new(
            plan.dag().source_activation().clone(),
            capabilities,
            source_runtime,
        );
        Self::execute_compiled_plan_with_arbitrator(
            plan,
            readers,
            writers,
            params,
            run_policy,
            memory_budget,
            Some(source_activation),
            None,
        )
    }

    /// `&CompiledPlan`-consuming `--explain` text entry (does not recompile).
    pub fn explain_plan(plan: &clinker_plan::plan::CompiledPlan) -> Result<String, PipelineError> {
        Ok(plan.dag().explain_full(plan.config()))
    }

    /// `&CompiledPlan`-consuming `--explain` DAG entry (does not recompile).
    pub fn explain_plan_dag(
        plan: &clinker_plan::plan::CompiledPlan,
    ) -> Result<(ExecutionPlanDag, ()), PipelineError> {
        Ok((plan.dag().clone(), ()))
    }

    /// Compile and run with explicit reader/writer registries (test helper).
    ///
    /// `readers` and `writers` are keyed by the input/output `name` fields from
    /// the pipeline config. For single-input/output pipelines, pass single-entry
    /// HashMaps. Every declared Source must have a reader entry; missing
    /// readers and empty file lists are hard errors.
    ///
    /// Returns an [`ExecutionReport`] containing record counts, DLQ entries,
    /// execution mode, peak RSS, and wall-clock start/finish timestamps.
    #[cfg(test)]
    pub(crate) fn run_with_readers_writers(
        config: &PipelineConfig,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
    ) -> Result<ExecutionReport, PipelineError> {
        Self::run_with_readers_writers_in_context(
            config,
            readers,
            writers,
            params,
            clinker_plan::config::CompileContext::default(),
        )
    }

    /// Variant of [`Self::run_with_readers_writers`] that accepts an
    /// explicit [`clinker_plan::config::CompileContext`]. Tests use this to
    /// supply a temp-dir workspace root without mutating CWD —
    /// `CompileContext::default()` reads CWD at call time, which is
    /// not thread-safe across parallel test runs that need different
    /// workspace roots.
    ///
    /// Compiles `config` explicitly (D-05), then delegates to
    /// [`Self::execute_compiled_plan_with_policy`].
    #[cfg(test)]
    pub(crate) fn run_with_readers_writers_in_context(
        config: &PipelineConfig,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        compile_ctx: clinker_plan::config::CompileContext,
    ) -> Result<ExecutionReport, PipelineError> {
        let run_policy = Self::configured_run_policy(config);
        let compile_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::Compile);
        let compiled_plan = config
            .compile(&compile_ctx)
            .map_err(PipelineError::plan_diagnostics_unanchored)?;
        let compile_stage = compile_timer.finish(0, 0);
        Self::execute_compiled_plan_with_policy_and_stage(
            &compiled_plan,
            readers,
            writers,
            params,
            run_policy,
            None,
            Some(compile_stage),
        )
    }

    #[cfg(test)]
    pub(crate) fn run_with_readers_writers_in_context_and_activation(
        config: &PipelineConfig,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        run_policy: RunPolicy,
        compile_ctx: clinker_plan::config::CompileContext,
        source_activation: Option<source_activation::SourceActivationController>,
    ) -> Result<ExecutionReport, PipelineError> {
        let compile_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::Compile);
        let compiled_plan = config
            .compile(&compile_ctx)
            .map_err(PipelineError::plan_diagnostics_unanchored)?;
        let compile_stage = compile_timer.finish(0, 0);
        Self::execute_compiled_plan_with_policy_and_stage(
            &compiled_plan,
            readers,
            writers,
            params,
            run_policy,
            source_activation,
            Some(compile_stage),
        )
    }

    fn execute_compiled_plan_with_policy(
        compiled_plan: &clinker_plan::plan::CompiledPlan,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        run_policy: RunPolicy,
        source_activation: Option<source_activation::SourceActivationController>,
    ) -> Result<ExecutionReport, PipelineError> {
        Self::execute_compiled_plan_with_policy_and_stage(
            compiled_plan,
            readers,
            writers,
            params,
            run_policy,
            source_activation,
            None,
        )
    }

    fn execute_compiled_plan_with_policy_and_stage(
        compiled_plan: &clinker_plan::plan::CompiledPlan,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        run_policy: RunPolicy,
        source_activation: Option<source_activation::SourceActivationController>,
        compile_stage: Option<stage_metrics::StageMetrics>,
    ) -> Result<ExecutionReport, PipelineError> {
        let config = compiled_plan.config();
        // Reject an unsatisfiable memory budget before building the run.
        // A `memory.limit` below the process's live baseline RSS can never
        // be met (the empty pipeline already exceeds it), and under a
        // producer-pausing policy the run only churns against the impossible
        // ceiling rather than failing fast — so surface a clear E312 startup
        // error here, alongside the storage-config validation the CLI run
        // path performs, instead of letting the run thrash. Scoped to the
        // pausing policies; `spill`
        // makes forward progress under a tiny budget and is left alone.
        // The run boundary is where a bad `memory.limit` becomes a user-facing
        // error: an unparseable value falls back to the default budget, but a
        // value whose binary-suffix scaling overflows `u64` fails the run here
        // with a config diagnostic instead of panicking or wrapping. The
        // arbitrator re-reads the same validated string, and every runtime
        // budget reads the arbitrator, so this gate keeps them overflow-free.
        //
        // The check judges the configured `memory.limit`, never a test ledger
        // capacity: a test holds the run to a small capacity precisely so its
        // limit stays satisfiable. The baseline is an injected figure when a
        // test supplies one, else a fresh measurement.
        let configured_limit = clinker_plan::config::utils::parse_memory_limit_bytes(
            config.pipeline.memory.limit.as_deref(),
        )
        .map_err(PipelineError::Config)?;
        crate::pipeline::memory::reject_unsatisfiable_budget(
            configured_limit,
            config.pipeline.memory.backpressure,
            params.memory_test.baseline_rss().or_else(rss_bytes),
        )?;

        let arbitrator = build_arbitrator_from_config(config, &params.memory_test)?;
        // Fold the workspace `storage.spill.disk_cap_bytes` quota into the
        // arbitrator's disk-spill ceiling. Absent config leaves the cap at
        // its `u64::MAX` (unlimited) default, so behavior is unchanged when
        // no `clinker.toml` opts in. Set here — not inside
        // `build_arbitrator_from_config` — because the cap lives in the
        // workspace `clinker.toml` (a runtime parameter), not the per-pipeline
        // `memory:` block the arbitrator builder reads.
        if let Some(cap) = params.spill_disk_cap_bytes {
            arbitrator.set_max_spill_bytes(cap).map_err(|error| {
                PipelineError::spill_cap_exceeded(
                    "writer resources",
                    cap,
                    error.requested as u64,
                    arbitrator.writer_resource_usage().disk,
                )
            })?;
        }
        let memory_budget = std::sync::Arc::new(arbitrator);
        Self::execute_compiled_plan_with_arbitrator(
            compiled_plan,
            readers,
            writers,
            params,
            run_policy,
            memory_budget,
            source_activation,
            compile_stage,
        )
    }

    /// Compile and run with an explicit [`MemoryArbitrator`] (test helper).
    ///
    /// Allows tests to seed `peak_rss` (via the test hook) before the run
    /// drives the RSS-based abort and disk-spill-quota gates. Compiles
    /// `config` explicitly (D-05), then delegates to
    /// [`Self::execute_compiled_plan_with_arbitrator`].
    ///
    /// [`MemoryArbitrator`]: crate::pipeline::memory::MemoryArbitrator
    #[cfg(test)]
    pub(crate) fn run_with_readers_writers_with_arbitrator(
        config: &PipelineConfig,
        readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        compile_ctx: clinker_plan::config::CompileContext,
        memory_budget: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,
    ) -> Result<ExecutionReport, PipelineError> {
        let run_policy = Self::configured_run_policy(config);
        let compile_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::Compile);
        let compiled_plan = config
            .compile(&compile_ctx)
            .map_err(PipelineError::plan_diagnostics_unanchored)?;
        let compile_stage = compile_timer.finish(0, 0);
        Self::execute_compiled_plan_with_arbitrator(
            &compiled_plan,
            readers,
            writers,
            params,
            run_policy,
            memory_budget,
            None,
            Some(compile_stage),
        )
    }

    /// Owns the entire direct-execution run body over a pre-compiled
    /// [`clinker_plan::plan::CompiledPlan`]: source ingest, DAG dispatch,
    /// and report assembly. Never calls `config.compile(...)` (D-01, D-02,
    /// D-05, D-06).
    #[allow(clippy::too_many_arguments)]
    fn execute_compiled_plan_with_arbitrator(
        validated_plan: &clinker_plan::plan::CompiledPlan,
        mut readers: SourceReaders,
        writers: WriterRegistry,
        params: &PipelineRunParams,
        run_policy: RunPolicy,
        memory_budget: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,
        source_activation: Option<source_activation::SourceActivationController>,
        compile_stage: Option<stage_metrics::StageMetrics>,
    ) -> Result<ExecutionReport, PipelineError> {
        let config = validated_plan.config();
        let started_at = Utc::now();
        let output_staging = writers.output_staging.clone();
        let auto_commit_staged = writers.auto_commit_staged;
        let dlq_sink = writers.dlq_sink.clone();

        let source_configs: Vec<_> = config.source_configs().cloned().collect();
        let mut sink_configs: Vec<_> = config.sink_configs().cloned().collect();
        // One stage per live Sink thread, plus the synchronous walk. Slots are
        // admitted at startup and also bound unresolved cleanup ownership.
        let descriptor_slots = std::num::NonZeroUsize::new(sink_configs.len().saturating_add(1))
            .ok_or_else(|| PipelineError::Internal {
                op: "writer-resources",
                node: "pipeline".into(),
                detail: "writer concurrency overflow".into(),
            })?;
        let writer_provider = preparation::ExecutorResources::with_spill_root(
            memory_budget.clone(),
            params
                .shutdown_token
                .clone()
                .unwrap_or_else(crate::pipeline::shutdown::ShutdownToken::detached),
            params.spill_root_dir.as_deref(),
            descriptor_slots,
            params.telemetry_producer.clone(),
        )
        .map_err(|error| PipelineError::Format(error.into()))?;
        let writer_resources = writer_provider.resources();
        let allocation_resources = writer_provider.allocation();
        #[cfg(test)]
        RUN_ALLOCATION_OBSERVER.with_borrow_mut(|slot| {
            if let Some(observer) = slot {
                observer(&memory_budget, &allocation_resources);
            }
        });
        if !run_policy.preview().publishes_configured_outputs() {
            if auto_commit_staged || output_staging.has_run_attempt() {
                return Err(PipelineError::Internal {
                    op: "run-policy",
                    node: "pipeline".to_string(),
                    detail: "preview received a publication-capable writer registry".to_string(),
                });
            }
            // Preview uses the authored format but one explicit preview
            // destination. Split policy names configured Sink paths, so it is
            // disabled on this run-local clone before writer construction.
            for output in &mut sink_configs {
                output.split = None;
            }
        }
        if source_configs.is_empty() {
            return Err(PipelineError::Config(
                clinker_plan::config::ConfigError::Validation(
                    "pipeline declares no source nodes; nothing to execute".to_string(),
                ),
            ));
        }
        let mut collector = stage_metrics::StageCollector::default();
        if let Some(stage) = compile_stage {
            collector.record(stage);
        }
        let plan = validated_plan.dag();

        let execution_summary = plan.execution_summary();
        let required_arena = plan.required_arena();

        // Validate that all configured outputs have registered writers.
        // Either the single-writer slot or the fan-out slot must contain
        // the output's name; the dispatcher consults whichever applies.
        for output in &sink_configs {
            let registered = writers.single.contains_key(&output.name)
                || writers.fan_out.contains_key(&output.name);
            if !registered {
                return Err(PipelineError::Config(
                    clinker_plan::config::ConfigError::Validation(format!(
                        "no writer registered for output {}",
                        output.name.quoted_name()
                    )),
                ));
            }
        }

        // Pipeline-scoped TempDir. Allocated here (not inside
        // `execute_dag_branching`) so every source-ingest spill file
        // lands under the same panic-recovery sweep as later operator
        // spills. Primary cleanup is per-file `tempfile::TempPath`
        // Drop; secondary sweep is this TempDir's recursive remove on
        // panic unwind.
        //
        // The root lands under `params.spill_root_dir` when the workspace
        // `clinker.toml` set `[storage.spill] dir`, and under the OS temp dir
        // otherwise. Operators on a `/tmp`-on-tmpfs host can thus redirect
        // spill to a real disk so spilling does not defeat the memory budget
        // by paging back into RAM. The directory is pre-validated by the
        // caller, so a creation failure here is an internal fault, not a
        // misconfiguration the user can fix.
        //
        // On Unix the root is created 0o700: spill files hold verbatim record
        // bytes (potentially PII / credentials), and even their names + sizes
        // leak query shape via `stat`/`readdir`. An owner-only root keeps every
        // spilled file unlistable to other users on a shared spill volume,
        // mirroring the 0o700 posture of the source-staging per-run dir.
        //
        // Idempotent crash-purge of orphaned spill directories from prior runs,
        // run once before this run creates its own — but ONLY when a spill
        // directory was explicitly configured (`[storage.spill] dir`). A crashed
        // run (SIGKILL, OOM-killer, power loss) skips the TempDir Drop that
        // removes its spill dir, leaking a `clinker-spill-*` directory under the
        // spill root; this reaps every such orphan, identified by an OS advisory
        // lock no live process still holds, gated by a creation grace window so a
        // concurrent sibling's just-created, not-yet-locked dir is never reaped
        // (concurrent runs may share one configured spill root).
        //
        // When no spill dir is configured the spill root is the OS temp dir,
        // shared with every other process on the host. clinker must not police
        // that directory: a per-run `tempfile::TempDir` already cleans itself up
        // on every normal exit (clean or panic-unwind), and a directory leaked by
        // a SIGKILL is the OS tmp-reaper's responsibility, not ours. Purging the
        // shared temp dir would race not only concurrent clinker peers (the
        // grace window narrows but cannot eliminate that race) but unrelated
        // processes that happen to use a colliding prefix. Skipping the purge on
        // the default root is therefore both safer and correct by construction.
        // Best-effort and non-fatal in either case.
        if let Some(spill_dir) = &params.spill_root_dir {
            spill_purge::spill_crash_purge(spill_dir);
        }

        let mut builder = tempfile::Builder::new();
        builder.prefix("clinker-spill-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let spill_tempdir = match &params.spill_root_dir {
            Some(dir) => builder.tempdir_in(dir),
            None => builder.tempdir(),
        }
        .map_err(|e| PipelineError::Internal {
            op: "executor",
            node: String::new(),
            detail: format!("failed to allocate pipeline spill root: {e}"),
        })?;

        // Wrap the directory in a `SpillDir` guard: it takes the per-run
        // `.lock` and holds it for the whole run, and its `Drop` releases that
        // lock before removing the directory on every teardown path (clean exit,
        // error-return, panic unwind). A crashed run (SIGKILL / OOM-killer /
        // power loss) skips the guard's Drop, but the OS releases the lock on
        // process death regardless — so the next run's `spill_crash_purge` can
        // tell this dir's owner is gone and reap it. The directory was
        // pre-validated writable, so a failure to create the lock file is an
        // internal fault, not a config error.
        let spill_root = Arc::new(spill_purge::SpillDir::new(spill_tempdir).map_err(|e| {
            PipelineError::Internal {
                op: "executor",
                node: String::new(),
                detail: format!("failed to lock pipeline spill root: {e}"),
            }
        })?);

        // Shared Rayon pool for the parallel sections of the CPU-bound kernels
        // (the comparator sort of every sort buffer, grace-hash partition key
        // extraction, IEJoin and sort-merge key evaluation). Sized off the
        // run's resolved nonzero thread capacity. Built once per run, before
        // the Source threads, because an order barrier sorts on it from the
        // first staged row; the walk shares the same `Arc`.
        let kernel_pool = build_kernel_pool(run_policy)?;
        let failure_stop = crate::pipeline::shutdown::FailureStop::new();

        // Pipeline-scoped MemoryArbitrator. One declared `memory.limit`
        // envelopes every node-rooted arena finalize — including the
        // arenas built at Source dispatch-arm exits. Arrives as a
        // parameter (built by the caller before the source loop) so each
        // Source can register a `SourceConsumer` with it at its
        // construction site instead of after-the-fact discovery. The
        // active policy is the one `pipeline.memory.backpressure`
        // selects; default `pause` installs `BackPressurePreferred ->
        // Priority`.

        // ── Unified source ingest pass ───────────────────────────────
        // Every declared Source spawns one `std::thread` that drives its
        // format reader and pushes records through a
        // `SourceIngestChannel`. The paired crossbeam `Receiver` lands in
        // `source_records[name]`; the dispatch loop's Source arm drains
        // it via `recv`. No primary asymmetry; missing reader or empty
        // file list is a hard error. Per-source totals + per-(source,
        // file) watermark observations are returned through each thread's
        // `JoinHandle` and folded into the run's accounting once the
        // receivers have drained.
        let reader_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::ReaderInit);
        let counters = PipelineCounters::default();
        let mut source_records: HashMap<String, crate::executor::source_stream::SourceReceiver> =
            HashMap::new();
        let mut watermarks = crate::executor::watermark::PerSourceWatermarks::new();
        let mut ingest_handles: Vec<ingest::SourceWorker> =
            Vec::with_capacity(source_configs.len());
        let mut source_consumers: HashMap<
            String,
            (
                crate::pipeline::memory::ConsumerId,
                Arc<crate::pipeline::memory::ConsumerHandle>,
            ),
        > = HashMap::with_capacity(source_configs.len());
        // Both denominators are established from every source's already-
        // enumerated input, and sealed, before the loop below spawns the first
        // ingest thread. Accumulating them inside that loop would let an early
        // source deliver bytes while a later source's contribution was still
        // outstanding, so a progress record could report bytes read against a
        // total not yet published — a reader would see the count move before
        // it had anything to measure it against.
        //
        // `files_total` is `None` once any source is not an enumerated file
        // set. `bytes_total` is `None` additionally when a size cannot be read,
        // and when a format re-reads its input: those bytes cross the counter
        // twice, so the count would overrun the total.
        let mut files_total: Option<u64> = Some(0);
        let mut bytes_total: Option<u64> = Some(0);
        let source_runtime = source_activation.as_ref().map_or_else(
            || SourceRuntimePolicy::new(run_policy),
            source_activation::SourceActivationController::source_runtime,
        );
        for src_cfg in &source_configs {
            let Some(source_input) = readers.get(&src_cfg.name) else {
                continue; // The loop below reports the missing reader.
            };
            files_total = match (source_input, files_total) {
                (crate::source::SourceInput::Files(files), Some(seen)) => {
                    Some(seen.saturating_add(files.len() as u64))
                }
                _ => None,
            };
            bytes_total = match (source_input, bytes_total) {
                (crate::source::SourceInput::Files(_), _)
                    if ingest::format_rereads_input(&src_cfg.format) =>
                {
                    None
                }
                (crate::source::SourceInput::Files(files), Some(seen)) => files
                    .iter()
                    // Each source reports its own length, so a staged input is
                    // sized by the staged copy a reader will actually read
                    // rather than the original path it was matched from. One
                    // unknowable length withdraws the whole denominator, for
                    // the same reason one non-file source does: a total
                    // covering part of the input describes nothing a reader
                    // can act on, and nothing on the wire would say which part.
                    .try_fold(seen, |acc, slot| {
                        slot.source.known_len().map(|len| acc.saturating_add(len))
                    }),
                _ => None,
            };
        }
        if let Some(progress) = &params.progress {
            progress.seal_files_total(files_total);
            // A zero total is stored as an absence by `seal_bytes_total`; see
            // there for why zero is not a denominator.
            progress.seal_bytes_total(bytes_total);
        }
        let spawn_result: Result<(), PipelineError> = (|| {
            for src_cfg in &source_configs {
                let source_id =
                    plan.graph
                        .node_weights()
                        .find_map(|node| match node {
                            clinker_plan::plan::execution::PlanNode::Source {
                                name, id, ..
                            } if name == &src_cfg.name => Some(*id),
                            _ => None,
                        })
                        .ok_or_else(|| PipelineError::PlanMismatch {
                            op: "source-ingest-identity",
                            node: src_cfg.name.clone(),
                            detail: String::from(
                                "compiled source has no stable PlanNodeId in the execution DAG",
                            ),
                        })?;
                // Pre-declare so the report's `iter_declared_sources` view
                // emits a per-source rollup entry even when ingest produces
                // zero observable records (e.g. empty input file).
                if src_cfg.watermark.is_some() {
                    watermarks.declare(&src_cfg.name);
                }
                let source_input = readers.remove(&src_cfg.name).ok_or_else(|| {
                    PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
                        "no reader registered for source {}",
                        src_cfg.name.quoted_name()
                    )))
                })?;
                // Single ConsumerHandle shared between the SourceConsumer
                // wrapper (BackPressurePreferred / Priority pause target)
                // and the SourceIngestChannel, whose queued attempts each
                // carry their unadmitted heap as a charge on it until they
                // leave the channel. The registration travels with the
                // receiver: whichever dispatch arm drains this source's
                // channel releases the wrapper once it takes the stream's
                // `Ended`, so a drained source leaves the registry the
                // policies poll.
                let source_consumer_handle = crate::pipeline::memory::ConsumerHandle::new();
                let source_body = validated_plan
                    .config()
                    .source_bodies()
                    .find(|body| body.source.name == src_cfg.name)
                    .ok_or_else(|| PipelineError::PlanMismatch {
                        op: "source-order-contract",
                        node: src_cfg.name.clone(),
                        detail: "compiled Source has no matching bound source body".to_string(),
                    })?;
                let compiled_order = plan.order_contract().source_order_by_id(source_id);
                let order_config = match compiled_order {
                    Some(order) => Some(
                        crate::source::order_barrier::SourceOrderConfig::from_compiled(
                            order,
                            source_id,
                            &src_cfg.name,
                            &source_body.schema,
                        )?,
                    ),
                    None if src_cfg.sort_order.is_some() => {
                        return Err(PipelineError::PlanMismatch {
                        op: "source-order-contract",
                        node: src_cfg.name.clone(),
                        detail: "source declares `sort_order`, but the finalized DAG retained no compiled source-order proof".to_string(),
                    });
                    }
                    None => None,
                };
                let source_column_count = source_body
                    .schema
                    .bound_columns()
                    .map_or(1, |columns| columns.len());
                let source_batch_size = config
                    .pipeline
                    .batch_size
                    .unwrap_or(crate::executor::batch_handoff::DEFAULT_BATCH_SIZE);
                // Registered before its stream exists so every record the
                // stream allocates is charged in this Source's name.
                let source_consumer_id = memory_budget.register_node_consumer(
                    Arc::new(crate::executor::source_stream::SourceConsumer::new(
                        Arc::clone(&source_consumer_handle),
                    )),
                    Arc::clone(&source_consumer_handle),
                    clinker_plan::runtime_error::ConsumerLabel {
                        node: src_cfg.name.clone(),
                        surface: clinker_plan::runtime_error::MemorySurface::RowsRead,
                    },
                )?;
                let source_allocation = writer_provider.attributed_allocation(
                    crate::pipeline::memory::ledger::Requester::for_consumer(source_consumer_id),
                );
                let (stream, rx) = match order_config {
                    Some(order_config) => {
                        let (mut stream, rx) =
                            crate::executor::source_stream::SourceIngestChannel::new_ordered(
                                crate::executor::source_stream::SourceIngestChannel::DEFAULT_CAPACITY,
                                source_consumer_handle.clone(),
                                source_id,
                                order_config,
                                Arc::clone(&memory_budget),
                                spill_root.path().to_path_buf(),
                                params.spill_compress.resolve_for_schema(
                                    source_column_count,
                                    source_batch_size as u64,
                                ),
                                source_allocation,
                            );
                        stream.set_kernel_pool(Arc::clone(&kernel_pool));
                        (stream, rx)
                    }
                    None => crate::executor::source_stream::SourceIngestChannel::for_source(
                        src_cfg,
                        &source_input,
                        crate::executor::source_stream::SourceIngestChannel::DEFAULT_CAPACITY,
                        source_consumer_handle.clone(),
                        source_id,
                        source_allocation,
                    ),
                };
                #[cfg(test)]
                stream.assert_allocation_domain(&allocation_resources);
                source_records.insert(src_cfg.name.clone(), rx);
                source_consumers.insert(
                    src_cfg.name.clone(),
                    (source_consumer_id, source_consumer_handle),
                );
                let source_body_owned = source_body.clone();
                // Per-thread clone of the run's cancellation handle. A network
                // ingest reader polls it at page/row-batch boundaries to stop
                // within the documented shutdown bound; the file arm ignores
                // it (dropped-receiver stop suffices).
                let ingest_shutdown = params.shutdown_token.clone();
                let ingest_failure_stop = failure_stop.clone();
                let lifecycle_telemetry = params.telemetry_producer.clone();
                let ingest_progress = params.progress.clone();
                let ingest_source_runtime = source_runtime.clone();
                let ingest_node = src_cfg.name.clone();
                let stream_end = stream.end(&src_cfg.name);
                // One OS thread per Source. Spawned before the DAG dispatch
                // drains so the producers fill the bounded channels while the
                // consumer dispatch loop runs concurrently. Joined after
                // dispatch returns (receivers already drained).
                let handle = std::thread::Builder::new()
                    .name(format!("clinker-ingest-{}", src_cfg.name))
                    .spawn(move || {
                        source_activation::run_source_reader(
                            &ingest_node,
                            lifecycle_telemetry.as_ref(),
                            stream_end,
                            || {
                                // A governed allocation this Source was
                                // refused ends its ingest here, on the thread
                                // that recorded the refusal's report.
                                crate::pipeline::memory::ledger::convert_governed_refusal(
                                    ingest_source_body(
                                        source_body_owned,
                                        source_input,
                                        stream,
                                        ingest_shutdown,
                                        ingest_failure_stop,
                                        ingest_progress,
                                        ingest_source_runtime,
                                    ),
                                    &ingest_node,
                                    clinker_plan::runtime_error::MemorySurface::RowsRead,
                                )
                            },
                        )
                    })
                    .map_err(|e| PipelineError::Internal {
                        op: "source-ingest-spawn",
                        node: src_cfg.name.clone(),
                        detail: format!("failed to spawn source ingest thread: {e}"),
                    })?;
                ingest_handles.push(ingest::SourceWorker::new(&src_cfg.name, handle));
            }
            Ok(())
        })();
        if let Err(error) = spawn_result {
            drop(source_records);
            for (_, (id, handle)) in source_consumers {
                handle.resume();
                handle.set_bytes(0);
                memory_budget.unregister_consumer(id);
            }
            ingest::join_source_workers_after_failure(ingest_handles);
            return Err(error);
        }

        let dispatch_outcome = match Self::execute_dag(
            &DagExecInputs {
                config,
                source_configs: &source_configs,
                plan,
                composition_bodies: validated_plan.composition_bodies(),
                statistics: validated_plan.statistics(),
                params,
                run_policy,
                dlq_layout: validated_plan.dlq_layout(),
            },
            DagExecResources {
                writer_resources,
                allocation_resources,
                allocation_attribution: writer_provider.attribution(),
                source_activation,
                source_records,
                source_consumers,
                writers,
                spill_root,
                failure_stop,
                watermarks,
                memory_budget: memory_budget.clone(),
                kernel_pool,
            },
            &mut collector,
            counters,
        ) {
            Ok(outcome) => outcome,
            Err(dispatch_error) => {
                // A governed allocation the walk itself was refused names its
                // requester through the walk's own attribution, so nothing is
                // stamped here.
                let dispatch_error =
                    crate::pipeline::memory::ledger::governed_refusal_error(dispatch_error, None);
                // `execute_dag` has already dropped or drained every receiver,
                // so each finite source worker can now finish. Join all of
                // them before returning the original dispatcher failure: a
                // detached ingest thread would keep reader and spill handles
                // alive beyond the failed run's lifecycle boundary. The
                // walk's error is the first failure in data order, a
                // reader's it reached included; a reader failure it never
                // reached is logged, not dropped.
                ingest::join_source_workers_after_failure(ingest_handles);
                return Err(dispatch_error);
            }
        };

        let DispatchOutcome {
            counters,
            dead_letters,
            peak_rss_bytes,
            mut watermarks,
            per_source_rollback_cursors,
            per_source_record_counts,
            per_source_dlq_counts,
            mut interrupted,
            advisories,
        } = dispatch_outcome;

        // Collect ingest-task outcomes: per-source row counts and the
        // per-(source, file) watermark observations each task captured
        // locally. A clean join confirms the reader and its spill writers
        // closed without error. A reader failure the walk reached already
        // failed dispatch above, so a failure here is one the walk never
        // reached. After a completed walk it is the run's error, and so is
        // a read whose receiver the walk dropped before the reader's end:
        // a completed walk reads every Source to its end.
        let mut total_ingested: u64 = 0;
        let mut counters = counters;
        // Join every worker before selecting the terminal result. An earlier
        // failure must never detach later workers holding readers or grants.
        // A walk the run's cancellation stopped keeps the cancellation as the
        // run's outcome: a reader failure it never reached is logged, while
        // one it reached already failed the walk above.
        let walk_end = if interrupted {
            ingest::WalkEnd::Interrupted
        } else {
            ingest::WalkEnd::Completed
        };
        let SourceCompletion {
            outcomes,
            cumulative_spill_bytes,
            per_stage_spill_bytes,
            per_stage_spill_bytes_written,
            peak_consumer_usage_bytes,
            per_node_peak_charged_bytes,
            memory_limit_bytes,
        } = SourceCompletion::join(&memory_budget, || {
            walk_end.join_source_workers(ingest_handles, "source-ingest-thread")
        })?;
        for outcome in outcomes {
            interrupted |= outcome.interrupted;
            counters.total_count += outcome.total_count;
            total_ingested += outcome.total_count;
            for (file_arc, ts) in outcome.watermark_observations {
                watermarks.observe(&outcome.source_name, &file_arc, ts);
            }
        }
        if auto_commit_staged {
            if !interrupted
                && params
                    .shutdown_token
                    .as_ref()
                    .is_some_and(|token| !token.try_begin_publication())
            {
                interrupted = true;
            }
            // The walk closed its dead-letter writer before dispatch
            // returned. With no outer publication owner, the executor
            // finishes the sink itself, releasing each staged bucket file
            // complete, before those files commit with the outputs. An
            // interrupted run commits nothing, so it skips this too.
            if !interrupted && let Some(sink) = dlq_sink.as_deref() {
                sink.finish()?;
            }
            if let Some(outcome) = output_staging.commit_all_if_complete(interrupted)? {
                use crate::output::staging::PublicationOutcome;
                match outcome {
                    PublicationOutcome::Complete { cleanup_debt, .. }
                        if cleanup_debt.is_empty() => {}
                    PublicationOutcome::Complete { cleanup_debt, .. } => {
                        return Err(PipelineError::Io(std::io::Error::other(format!(
                            "output publication completed with cleanup debt: {cleanup_debt:?}"
                        ))));
                    }
                    incomplete @ PublicationOutcome::Incomplete { .. } => {
                        return Err(PipelineError::Io(std::io::Error::other(format!(
                            "output publication was incomplete: {incomplete:?}"
                        ))));
                    }
                }
            }
        }
        collector.record(reader_timer.finish(total_ingested, total_ingested));

        let mut stages = collector.into_stages();
        // Attribute the arbitrator's per-stage spill breakdown (keyed by node
        // name) onto each node-scoped StageMetrics entry, so a combine's
        // build/probe stage carries the bytes that combine actually spilled.
        // The full map still rides on the report unchanged — this only mirrors
        // the per-node share onto the timed stages an operator reads inline.
        for stage in &mut stages {
            if let Some(name) = stage.name.node_name()
                && let Some(&bytes) = per_stage_spill_bytes.get(name)
            {
                stage.spill_bytes = bytes;
            }
        }
        let (total_cpu_user_ns, total_cpu_sys_ns, total_io_read_bytes, total_io_write_bytes) =
            sum_cpu_io_totals(&stages);

        // Roll the per-(source, file) watermark map into the report's
        // three granularities. BTreeMap keys are owned `String`s so the
        // report is `'static`-clonable for snapshot testing.
        let per_source_file_watermarks: BTreeMap<(String, String), Option<i64>> = watermarks
            .iter_partitions()
            .map(|(src, file, w)| {
                let ts = match w.status {
                    crate::executor::watermark::WatermarkStatus::Active(ts) => Some(ts),
                    crate::executor::watermark::WatermarkStatus::NoObservation
                    | crate::executor::watermark::WatermarkStatus::Idle => None,
                };
                ((src.to_string(), file.as_ref().to_string()), ts)
            })
            .collect();
        let per_source_watermarks: BTreeMap<String, Option<i64>> = watermarks
            .iter_declared_sources()
            .map(|name| (name.to_string(), watermarks.source_min(name)))
            .collect();
        let declared_source_names: Vec<&str> = watermarks.iter_declared_sources().collect();
        let effective_watermark = watermarks.min_across_sources(&declared_source_names);

        Ok(ExecutionReport {
            counters,
            dead_letters,
            execution_summary,
            required_arena,
            peak_rss_bytes,
            total_cpu_user_ns,
            total_cpu_sys_ns,
            total_io_read_bytes,
            total_io_write_bytes,
            started_at,
            finished_at: Utc::now(),
            stages,
            per_source_file_watermarks,
            per_source_watermarks,
            effective_watermark,
            per_source_rollback_cursors,
            per_source_record_counts,
            per_source_dlq_counts,
            cumulative_spill_bytes,
            per_stage_spill_bytes,
            per_stage_spill_bytes_written,
            peak_consumer_usage_bytes,
            per_node_peak_charged_bytes,
            memory_limit_bytes,
            interrupted,
            advisories,
        })
    }

    /// Single DAG-driven execution entry point — replaces execute_streaming,
    /// execute_two_pass, and execute_correlated_streaming.
    ///
    /// Walks the DAG in topological order and dispatches per-node based on
    /// `NodeExecutionReqs`. Handles all three execution modes internally:
    /// 1. RequiresArena → build Arena + indices first, then walk DAG with window context
    /// 2. RequiresSortedInput → read all, sort, then walk DAG with group-boundary logic
    /// 3. Streaming → read all, walk DAG with per-record evaluation
    ///
    /// `source_records` holds one live crossbeam `Receiver` per declared
    /// Source. Each `(Record, row_num)` carries the source-file
    /// `Arc<str>` engine-stamped on the `$source.file` column. The
    /// caller's ingest pass spawns one `std::thread` per Source to push
    /// through a paired `SourceIngestChannel`; this function consumes
    /// the receivers via `recv` and never touches a `FormatReader`
    /// directly.
    ///
    /// Returns the run's [`DispatchOutcome`]: counters, dead-letter report,
    /// peak RSS and the per-source bookkeeping the report folds in.
    fn execute_dag(
        inputs: &DagExecInputs<'_>,
        resources: DagExecResources,
        collector: &mut stage_metrics::StageCollector,
        mut counters: PipelineCounters,
    ) -> Result<DispatchOutcome, PipelineError> {
        // No prologue drain or arena build. The dispatch Source arm
        // is the first consumer of every crossbeam `Receiver`:
        // - canonicalize per record onto the source's plan-time schema,
        // - seed `$record.<key>` defaults per record,
        // - seed `$source.<key>` defaults per `(source, file)` Arc on
        //   first observation,
        // - on the reader's `Ended` (the whole input was read), stamp the
        //   finalized per-source count and call
        //   `finalize_node_rooted_windows` to populate every spec rooted
        //   at this source's NodeIndex.
        //
        // The D12 global-fold-over-empty-input case fires from the
        // Aggregate arm's own empty-input emit — the topo walk
        // dispatches the Aggregate node even when its upstream Source
        // produced zero records, so the special case still emits the
        // single global-fold row.
        let window_runtime = crate::executor::window_runtime::WindowRuntimeRegistry::new(
            &inputs.plan.indices_to_build,
        );

        Self::execute_dag_branching(inputs, resources, &mut counters, collector, window_runtime)
    }

    /// Execute a branching DAG by walking nodes in topological order.
    ///
    /// Records flow through inter-node buffers. Route nodes partition records
    /// into branch-specific buffers. Merge nodes concatenate predecessor
    /// buffers in declaration order. Transform nodes evaluate a single CXL
    /// program per record.
    ///
    /// Branch dispatch is sequential: each branch runs its transform chain
    /// in topo order. Industry consensus (DataFusion, Polars, DuckDB, Flink)
    /// is partition-level parallelism (par_iter_mut on chunks), not
    /// branch-level fork-join — scheduling overhead exceeds benefit at
    /// typical ETL branch sizes (2-4 branches, millisecond chains).
    fn execute_dag_branching(
        inputs: &DagExecInputs<'_>,
        resources: DagExecResources,
        counters: &mut PipelineCounters,
        collector: &mut stage_metrics::StageCollector,
        window_runtime: crate::executor::window_runtime::WindowRuntimeRegistry,
    ) -> Result<DispatchOutcome, PipelineError> {
        let &DagExecInputs {
            config,
            source_configs,
            plan,
            composition_bodies,
            statistics,
            params,
            run_policy,
            dlq_layout,
        } = inputs;
        let DagExecResources {
            writer_resources,
            allocation_resources,
            allocation_attribution,
            source_activation,
            source_records,
            source_consumers,
            mut writers,
            spill_root,
            failure_stop,
            watermarks,
            memory_budget,
            kernel_pool,
        } = resources;

        // Cache the spill-dir path as an `Arc<Path>` derived from the guard, so
        // each operator-side spill site clones the path without re-traversing
        // `SpillDir::path()` on hot paths. Reading `spill_root.path()` here also
        // ties this handle to the same guard that keeps the directory alive and
        // removes it on drop — the path and the liveness guard cannot diverge.
        let spill_root_path: Arc<std::path::Path> = Arc::from(spill_root.path());

        let mut sink_configs: Vec<_> = config.sink_configs().cloned().collect();
        if !run_policy.preview().publishes_configured_outputs() {
            for output in &mut sink_configs {
                output.split = None;
            }
        }
        let pipeline_start_time = chrono::Local::now().naive_local();

        // Pipeline-stable evaluation context. Built once here, reused
        // (via borrow) at every per-record dispatch site below.
        let stable = build_stable_eval_context(
            config,
            pipeline_start_time,
            &params.execution_id,
            &params.batch_id,
            &params.pipeline_vars,
            &params.static_vars,
        );

        // Per-record `$record.<key>` defaults. The Source dispatch
        // arm applies these per record at canonicalize time via
        // `Record::seed_record_vars`; no upfront walk of materialized
        // records. Channel-supplied record_vars layer atop Transform-
        // `declares: scope: record` defaults; existing per-record
        // entries (if any) are preserved by `seed_record_vars`.
        let record_var_seed: IndexMap<String, Value> = {
            let mut seed = clinker_plan::config::collect_record_var_defaults(&config.nodes);
            for (k, v) in &params.record_vars {
                seed.insert(k.clone(), v.clone());
            }
            seed
        };

        // Source-scope variable defaults from
        // `declares: scope: source`. The Source dispatch arm seeds
        // `stable.source_vars` per `(source, file)` Arc on first
        // observation; channel overrides from `params.source_vars`
        // layer atop the declared defaults.
        let declared_source_defaults =
            clinker_plan::config::collect_source_var_defaults(&config.nodes);

        // Per-source idle-timeout durations derived from each
        // `SourceConfig.watermark.idle_timeout`. Borrowed by the
        // Source dispatch arm, which uses `rx.recv_timeout` when a
        // source has a configured timeout. Sources without one fall
        // through to blocking `rx.recv`.
        let idle_timeouts: HashMap<String, std::time::Duration> = source_configs
            .iter()
            .filter_map(|s| {
                s.watermark
                    .as_ref()
                    .and_then(|w| w.idle_timeout.map(|d| (s.name.clone(), d)))
            })
            .collect();

        // `$source.batch` is per-pipeline-run scalar today (sub-issue
        // #54 introduces per-source attribution as a separate stamp).
        let source_batch_arc: Arc<str> = Arc::from(uuid::Uuid::now_v7().to_string());
        let source_ingestion_timestamp = pipeline_start_time;

        let strategy = config.error_handling.strategy;

        // Correlation grouping context. `Some(...)` iff at least one
        // source declares a `correlation_key:`; the planner's
        // `inject_correlation_commit` pass guarantees a terminal
        // `PlanNode::CorrelationCommit` is also present so the
        // dispatcher walks the buffers at end-of-DAG. Group identity
        // travels through the schema as `$ck.<field>` shadow columns
        // stamped at Source ingest; the dispatcher reads them via the
        // engine-stamp annotation on each shadow column's
        // `FieldMetadata`, so the executor context only needs to know
        // whether buffering is active and the per-group cap.
        let (correlation_buffers, correlation_max_group_buffer) =
            if config.any_source_has_correlation_key() {
                let cap = config.error_handling.max_group_buffer.unwrap_or(100_000);
                (Some(HashMap::new()), cap)
            } else {
                (None, 0)
            };

        // Document-level DLQ state. `Some(..)` iff at least one source
        // declares `dlq_granularity: document`; the set carries those
        // sources' names so a record's policy is resolved from its
        // engine-stamped `$source.name` at the Output / error site. Like
        // correlation buffering, it disables the streaming fast-paths
        // pipeline-wide (the per-document Output buffer needs the
        // materialized `DocumentClose` punctuation the streaming
        // short-circuits would consume out of band).
        let any_document_dlq = config.any_source_has_document_dlq();
        let document_dlq = if any_document_dlq {
            let doc_sources: HashSet<Arc<str>> = source_configs
                .iter()
                .filter(|s| s.dlq_granularity == clinker_plan::config::DlqGranularity::Document)
                .map(|s| Arc::from(s.name.as_str()))
                .collect();
            Some(std::rc::Rc::new(std::cell::RefCell::new(
                crate::executor::document_dlq::DocumentDlqState::new(
                    doc_sources,
                    Arc::clone(&memory_budget),
                    crate::executor::document_dlq::HeldLogConfig {
                        spill_root: Arc::clone(&spill_root_path),
                        compress: params.spill_compress,
                        batch_size: config
                            .pipeline
                            .batch_size
                            .unwrap_or(crate::executor::batch_handoff::DEFAULT_BATCH_SIZE),
                    },
                )?,
            )))
        } else {
            None
        };

        // Pre-seed each declared source's slot at `None` so the Source
        // dispatch arm can flip to `Some(n)` at receiver close.
        // [`MERGED_SOURCE_NAME`] gets its own slot; populated when
        // every per-source slot is `Some` (see
        // `ExecutorContext::finalize_source_count`).
        let mut source_count_per_source: HashMap<Arc<str>, Option<u64>> = source_configs
            .iter()
            .map(|s| (Arc::from(s.name.as_str()), None))
            .collect();
        source_count_per_source.insert(Arc::clone(&dispatch::MERGED_SOURCE_NAME), None);

        // Per-source running record count, advanced by the Source
        // dispatch arm as it canonicalizes each record. Used as the
        // denominator by the DLQ rate-threshold check
        // (`check_dlq_rate`); the existing `min_records` floor
        // prevents false positives on the first few records.
        let total_per_source: HashMap<Arc<str>, u64> = source_configs
            .iter()
            .map(|s| (Arc::from(s.name.as_str()), 0u64))
            .collect();

        // Identify Merge.interleave nodes whose predecessors are all
        // exclusively owned Sources. Those Source receivers move out of
        // `ctx.source_records` and into the fused Merge arm's
        // `crossbeam_channel::Select` so a slow upstream Source no longer
        // blocks peer Sources' channels from filling — back-pressure
        // flows end-to-end. Per-Source arms detect membership in
        // `fused_sources` and return cleanly.
        let init_phase_set = clinker_plan::plan::execution::compute_init_phase_node_set(plan);
        let mut fused_sources: HashSet<String> =
            clinker_plan::plan::execution::compute_merge_interleave_fused_sources(plan, config);
        // Extend `fused_sources` with Source names whose receivers are
        // claimed by a downstream `PlanNode::Transform` running in
        // streaming mode (issue #74). `fused_transforms` carries the
        // matching Transform `NodeIndex`es so the Transform arm can
        // dispatch into the streaming branch instead of consuming a
        // pre-drained Vec from `node_buffers`.
        let (extra_fused_sources, mut fused_transforms) =
            clinker_plan::plan::execution::compute_transform_fused_sources(
                plan,
                &fused_sources,
                &init_phase_set,
            );
        fused_sources.extend(extra_fused_sources);
        let preview_streaming_contracts = run_policy
            .preview()
            .records_per_source()
            .map(|_| fused_transforms.clone());
        if run_policy.preview().records_per_source().is_some() {
            // Preview drains Sources in deterministic DAG/declaration order.
            // Interleave/fused receivers deliberately race ready inputs, which
            // is correct for a real run but not for a reproducible preview.
            fused_sources.clear();
            fused_transforms.clear();
        }

        // Streaming Aggregate-ingest edges (issue #299). Each entry is a
        // `producer → Aggregate` edge whose ingest streams: the producer
        // runs inside the Aggregate's dispatch turn, streaming each batch
        // into a bounded channel a scoped thread drains via `add_record`.
        // Correlation buffering routes every record through the
        // `CorrelationCommit` terminal, so it disables streaming
        // pipeline-wide — mirror the same short-circuit the streaming-Output
        // spec computation uses so the explain annotation and the runtime
        // ingest path agree.
        let streaming_aggregate_ingest_edges: HashMap<
            petgraph::graph::NodeIndex,
            petgraph::graph::NodeIndex,
        > = if config.any_source_has_correlation_key()
            || any_document_dlq
            || run_policy.preview().records_per_source().is_some()
        {
            HashMap::new()
        } else {
            clinker_plan::plan::execution::compute_streaming_aggregate_ingest_edges(
                plan,
                &fused_transforms,
                &init_phase_set,
            )
        };

        // Streaming Combine probe-side ingest edges (issue #300). Each
        // entry is a `driver-producer → Combine` edge whose probe ingest
        // streams: the driver producer runs inside the Combine's dispatch
        // turn, streaming each batch into a bounded channel the probe
        // consumer drains on its own thread — after the build side is
        // materialized into the hash table. Correlation buffering disables
        // streaming pipeline-wide, mirroring the Aggregate-ingest and
        // streaming-Output short-circuits so the explain annotation and the
        // runtime probe path agree.
        let streaming_combine_probe_edges: HashMap<
            petgraph::graph::NodeIndex,
            petgraph::graph::NodeIndex,
        > = if config.any_source_has_correlation_key()
            || any_document_dlq
            || run_policy.preview().records_per_source().is_some()
        {
            HashMap::new()
        } else {
            clinker_plan::plan::execution::compute_streaming_combine_probe_edges(
                plan,
                &fused_transforms,
                &init_phase_set,
            )
        };

        // The walk's dead-letter writer, opened before any thread is spawned
        // so a refusal leaves nothing to join. Rows stream through it from the
        // first dead letter; it is closed once the walk's last dead letter is
        // pushed, and dropped unclosed on every error return.
        let dlq = dispatch::DlqWalkState::open(dlq_layout, writers.dlq_sink.as_deref())?;

        // Streaming-Output setup (issue #72). For every fused
        // `Merge.interleave → single Output` chain that satisfies the
        // eligibility predicate, take the writer out of `writers.single`
        // and spawn one `std::thread` that drains a bounded crossbeam
        // channel. The Merge arm streams records into the channel as it
        // produces them; the Output arm's topo turn becomes a no-op
        // because its writer has already moved into the streaming thread.
        // `JoinHandle`s are stored on the context so the dispatcher can
        // join them at end-of-DAG and fold the per-thread counter /
        // timer / error accounting back into the context.
        // Preview preserves the plan's compiled writer boundary even though it
        // disables race-driven producer fusion above. A certified streaming
        // writer then drains the producer's deterministic materialized order;
        // treating that boundary as records-only would violate the compiled
        // plan instead of making the preview deterministic.
        let streaming_contracts = preview_streaming_contracts
            .as_ref()
            .unwrap_or(&fused_transforms);
        let streaming_specs = compute_streaming_sink_specs(
            plan,
            config,
            streaming_contracts,
            &init_phase_set,
            &sink_configs,
            &writers,
        );
        // One run-scoped truncation account, shared by the streaming writer
        // threads spawned below and every writer the dispatch arms build.
        let truncation_ledger = truncation_report::TruncationLedger::default();
        let mut streaming_output_senders: HashMap<
            petgraph::graph::NodeIndex,
            crate::executor::stream_hop::HopSender,
        > = HashMap::new();
        // The walk ends each streaming Sink's hop once its producer's
        // top-level turn returns `Ok`; until then it holds the hop's end.
        let mut streaming_sink_ends: HashMap<
            petgraph::graph::NodeIndex,
            crate::executor::stream_hop::SinkHopEnd,
        > = HashMap::new();
        let hop_ends = stream_hop::HopEndLog::for_run(&params.memory_test);
        let mut streaming_sink_nodes: HashSet<petgraph::graph::NodeIndex> = HashSet::new();
        let mut streaming_output_tasks: Vec<StreamingSinkThread> = Vec::new();
        let mut streaming_charge_consumers: HashMap<
            petgraph::graph::NodeIndex,
            (
                crate::pipeline::memory::ConsumerId,
                Arc<crate::pipeline::memory::ConsumerHandle>,
            ),
        > = HashMap::new();
        let batch_size = config
            .pipeline
            .batch_size
            .unwrap_or(crate::executor::batch_handoff::DEFAULT_BATCH_SIZE);
        let dead_letter_run = held_dead_letters::HeldRowsRun {
            arbitrator: Arc::clone(&memory_budget),
            resources: allocation_resources.clone(),
            spill_root_path: Arc::clone(&spill_root_path),
            spill_compress: params.spill_compress,
            batch_size,
        };
        for spec in streaming_specs {
            let raw_writer = writers
                .single
                .remove(&spec.output_name)
                .expect("compute_streaming_sink_specs verified writers.single contains output");
            // 256 is the bounded channel capacity. The writer thread
            // typically clears each record in microseconds; capacity
            // above ~256 buys no measured throughput but burns memory
            // on the slow-writer / fast-merge end of the back-pressure
            // curve. Mirrors the Source ingest channel sizing (issue
            // #67) — the same bound paces both ends of the pipeline.
            let (tx, rx) = crate::executor::stream_hop::hop_channel();
            let producer_idx = spec.producer_idx;
            let output_idx = spec.output_idx;
            let output_name = spec.output_name.clone();
            // Register exactly one charge consumer per streaming slot. The
            // producer arm `add_bytes` each flushed batch into this
            // handle; the writer thread holds a clone and `sub_bytes` each
            // consumed record, so the live count is "batches in flight,"
            // never the whole stage. `can_back_pressure` is false here
            // because the bounded channel already paces the producer at
            // the transport layer, so an arbitrator pause of this slot
            // would be redundant; relief is spilling the in-flight batches
            // one at a time. Any pause-based inter-stage back-pressure
            // would arrive with the streaming generalization tracked in
            // #301. Matches `admit_node_buffer`'s posture.
            let charge_handle = crate::pipeline::memory::ConsumerHandle::new();
            let charge_consumer_id = memory_budget.register_node_consumer(
                Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
                    charge_handle.clone(),
                )),
                charge_handle.clone(),
                clinker_plan::runtime_error::ConsumerLabel {
                    node: spec.producer_name.clone(),
                    surface: clinker_plan::runtime_error::MemorySurface::BufferedRows {
                        from: spec.producer_name.clone(),
                        to: clinker_plan::runtime_error::NonEmptyReaders::one(
                            spec.output_name.clone(),
                        ),
                    },
                },
            )?;
            let writer_charge_handle = charge_handle.clone();
            let telemetry_producer = params.telemetry_producer.clone();
            let sink_shutdown_token = params.shutdown_token.clone();
            let sink_resources = streaming::StreamingSinkResources {
                writer_resources: writer_resources.clone(),
                allocation_resources: allocation_resources.clone(),
                truncation_ledger: truncation_ledger.clone(),
                failure_stop: failure_stop.clone(),
                dead_letters: held_dead_letters::HeldDeadLetters::new(
                    &output_name,
                    clinker_core_types::dlq::DlqErrorCategory::MultiValueJoinCollision,
                    DlqEntry::stage_output(&output_name),
                    Arc::clone(&charge_handle),
                    dead_letter_run.clone(),
                ),
            };
            let writer_node = output_name.clone();
            let writer_end_name = output_name.clone();
            let handle = std::thread::Builder::new()
                .name(format!("clinker-output-{output_name}"))
                .spawn(move || {
                    let mut output = streaming_sink(
                        rx,
                        raw_writer,
                        spec,
                        writer_charge_handle,
                        telemetry_producer,
                        sink_shutdown_token,
                        sink_resources,
                    );
                    // A governed allocation this writer was refused ends its
                    // work here, on the thread that recorded the refusal's
                    // report.
                    output.errors = std::mem::take(&mut output.errors)
                        .into_iter()
                        .map(|error| {
                            crate::pipeline::memory::ledger::governed_refusal_error(
                                error,
                                Some((
                                    &writer_node,
                                    clinker_plan::runtime_error::MemorySurface::OutputStaging,
                                )),
                            )
                        })
                        .collect();
                    output
                })
                .map_err(|e| PipelineError::Internal {
                    op: "streaming-output-spawn",
                    node: output_name,
                    detail: format!("failed to spawn streaming output thread: {e}"),
                })?;
            streaming_sink_ends.insert(
                producer_idx,
                crate::executor::stream_hop::SinkHopEnd {
                    sink: writer_end_name.clone(),
                    end: crate::executor::stream_hop::HopEnd::new(tx.clone()),
                },
            );
            streaming_output_senders.insert(producer_idx, tx);
            streaming_sink_nodes.insert(output_idx);
            streaming_output_tasks.push(StreamingSinkThread {
                producer: producer_idx,
                sink: writer_end_name,
                handle,
            });
            streaming_charge_consumers.insert(producer_idx, (charge_consumer_id, charge_handle));
        }

        let parked_generations = std::rc::Rc::new(std::cell::RefCell::new(
            parked_generations::ParkedGenerations::new(
                Arc::clone(&memory_budget),
                allocation_resources.clone(),
                Arc::clone(&spill_root_path),
                params.spill_compress,
                batch_size,
            ),
        ));
        let mut ctx = dispatch::ExecutorContext {
            writer_resources,
            allocation_resources,
            allocation_attribution,
            config,
            composition_bodies,
            sink_configs: &sink_configs,
            primary_output: &sink_configs[0],
            stable: &stable,
            telemetry_producer: params.telemetry_producer.clone(),
            sink_byte_counter: None,
            source_batch_arc: &source_batch_arc,
            source_count_per_source,
            source_ingestion_timestamp,
            strategy,
            run_policy,

            walk_reclaim: std::rc::Rc::new(std::cell::RefCell::new(
                crate::pipeline::memory::walk::WalkReclaimSet::new(
                    crate::pipeline::memory::walk::WalkSpillSettings {
                        spill_root: Arc::clone(&spill_root_path),
                        spill_compress: params.spill_compress,
                        batch_size,
                    },
                ),
            )),
            planned_node_buffer_readers: dispatch::planned_materialized_reader_counts(plan),
            window_arena_consumer_ids: HashMap::new(),
            source_records,
            source_consumers,
            source_activation,
            fused_sources,
            fused_transforms,
            record_var_seed: &record_var_seed,
            declared_source_defaults: &declared_source_defaults,
            channel_source_vars: &params.source_vars,
            idle_timeouts: &idle_timeouts,
            source_vars_seeded_files: HashMap::new(),
            writers: writers.single,
            fan_out_writers: writers.fan_out,
            fan_out_paths: writers.fan_out_paths,
            output_staging: writers.output_staging,
            counters: std::mem::take(counters),
            dlq,
            dlq_per_source: HashMap::new(),
            total_per_source,
            records_pending_publish: 0,
            progress: params.progress.clone(),
            steps: step_observer::StepReports::new(params.step_observer.clone()),
            type_error_population: dispatch::TypeErrorPopulation::default(),
            applied_attempt_populations: HashSet::new(),
            rollback_cursors: HashMap::new(),
            combine_input_snapshots: HashMap::new(),
            output_errors: Vec::new(),
            mapping_probes: BTreeMap::new(),
            truncation_ledger: truncation_ledger.clone(),
            ok_source_rows: source_rows::SourceRowSet::default(),
            ok_deliveries: source_rows::OutputDeliverySet::default(),
            records_emitted: 0,
            transform_timer: stage_metrics::CumulativeTimer::new(),
            route_timer: stage_metrics::CumulativeTimer::new(),
            projection_timer: stage_metrics::CumulativeTimer::new(),
            write_timer: stage_metrics::CumulativeTimer::new(),
            collector,
            recursion_depth: 0,
            current_body_node_input_refs: None,
            composition_call_sites: Vec::new(),
            spill_root,
            spill_root_path,
            window_runtime,
            watermarks,
            memory_budget,
            correlation_buffers,
            correlation_max_group_buffer,
            document_dlq,
            relaxed_aggregator_states: HashMap::new(),
            relaxed_aggregator_degrade: Vec::new(),
            commit_step_path: dispatch::CommitStepPath::NotSelected,
            parked_generations,
            in_deferred_dispatch: false,
            transform_signal_carry: crate::log_dispatch::ParkedTransformSignals::new(
                params.telemetry_producer.clone(),
            ),
            operator_signal_carry: crate::telemetry::ParkedOperatorSignals::new(
                params.telemetry_producer.clone(),
            ),
            streaming_output_senders,
            hop_ends,
            streaming_sink_ends,
            streaming_sink_nodes,
            streaming_aggregate_ingest_edges,
            streaming_combine_probe_edges,
            streaming_output_tasks,
            streaming_charge_consumers,
            kernel_pool,
            shutdown_token: params.shutdown_token.clone(),
            failure_stop,
            interrupted: false,
            batch_size,
            spill_compress: params.spill_compress,
            // Seed the exec-time accumulator with the plan-time catalog's
            // Plane A row counts so a downstream node reading it sees the
            // metadata-derived estimates until an operator finalize
            // supersedes one with an exec-measured figure.
            runtime_statistics: Arc::new(std::sync::Mutex::new(statistics.clone())),
        };
        // This thread is the run's walk from here until the function returns,
        // by any path; the guard drops before `ctx`.
        let _walk_frame = crate::pipeline::memory::walk::WalkContextGuard::install(
            &ctx.memory_budget,
            std::rc::Rc::clone(&ctx.walk_reclaim),
        );
        // The document dead-letter state's held rows are a victim any
        // reclaim pass on the walk can flush. Registered once the walk frame
        // is installed, and declared after the guard so the registration
        // drops first. Rows parked for a deferred consumer register edge by
        // edge, at each edge's first park.
        let _document_dlq_reclaim = ctx
            .document_dlq
            .as_ref()
            .map(crate::executor::document_dlq::DocumentDlqState::register_for_reclaim)
            .transpose()?;

        // Resolve dispatch order through the memory arbitrator rather
        // than walking `topo_order` blindly. `scheduled_pass_order` runs
        // a frontier scheduler over each pass's candidate set: at every
        // step it asks `MemoryArbitrator::next_runnable` which runnable
        // node to dispatch by predicted memory impact (headroom fit, then
        // largest immediate freed-on-complete, then largest downstream
        // subtree reclaim, then stable topo index). With no
        // volume estimates the selection collapses to lowest topo index,
        // reproducing the prior front-to-back walk byte-for-byte; record
        // output is independent of dispatch order, so only peak resident
        // memory — never results — moves when estimates distinguish nodes.
        //
        // Two-pass orchestration for the init phase.
        // Pass 1 dispatches every node in the init-phase ancestor closure
        // (Source/Aggregate/etc. feeding `phase: init` Transforms, plus
        // the init-phase Transforms themselves). Pass 2 dispatches every
        // other node — the runtime DAG. Init-phase Transforms are
        // E164-validated as terminal, so Pass 2 never references their
        // output edge. Producer publication uses the DAG scope's precomputed,
        // pass-independent reader counts, so a Source feeding both an init
        // branch and a runtime branch gives Pass 1 a reserved shared scan and
        // transfers the authoritative generation to Pass 2's final reader.
        //
        // The dispatch sequences are resolved up front (before the loop)
        // so each `scheduled_pass_order` call borrows `plan` only for its
        // own duration — `&mut ctx` already borrows `ctx.current_dag`
        // (which aliases `plan`) at the field granularity through every
        // dispatcher call, so the resolved `Vec<NodeIndex>` is what the
        // loop iterates instead of re-borrowing `plan` per step.
        //
        // A turn's failure stops the loop without returning, so the teardown
        // below still joins every streaming Sink thread: those threads own
        // writers that must be closed or abandoned before the function
        // returns. A Sink closes its output only on its hop's End, which a
        // turn sends once its producer returned `Ok`; a failed turn drops the
        // end instead, so the Sink's channel closes without End and the Sink
        // abandons its output. A tripped shutdown token surfaces as
        // `PipelineError::Interrupted` from a per-node poll, which stops the
        // loop the same way.
        // Under document dead-lettering every Sink waits for every operator
        // of its pass, so each document's verdict is final before any Sink
        // writes; the plan orders Sinks last on the same predicate.
        let sinks_after_operators = ctx.document_dlq.is_some();
        let dispatch_sequence: Vec<petgraph::graph::NodeIndex> = if !init_phase_set.is_empty() {
            let runtime_set: HashSet<petgraph::graph::NodeIndex> = plan
                .topo_order
                .iter()
                .copied()
                .filter(|idx| !init_phase_set.contains(idx))
                .collect();
            let mut seq = scheduled_pass_order(
                plan,
                &ctx.memory_budget,
                &init_phase_set,
                &ctx.streaming_combine_probe_edges,
                sinks_after_operators,
            );
            seq.extend(scheduled_pass_order(
                plan,
                &ctx.memory_budget,
                &runtime_set,
                &ctx.streaming_combine_probe_edges,
                sinks_after_operators,
            ));
            seq
        } else {
            let all: HashSet<petgraph::graph::NodeIndex> =
                plan.topo_order.iter().copied().collect();
            scheduled_pass_order(
                plan,
                &ctx.memory_budget,
                &all,
                &ctx.streaming_combine_probe_edges,
                sinks_after_operators,
            )
        };

        let pipeline_name = ctx.config.pipeline.name.clone();
        let mut failures = WalkFailures::default();
        let mut walk_end = WalkEnd::Completed;
        let mut turns = 0;
        for (turn, node_idx) in dispatch_sequence.into_iter().enumerate() {
            turns = turn + 1;
            let node = plan.graph[node_idx].name().to_string();
            let result = ctx
                .check_shutdown()
                .and_then(|()| dispatch::dispatch_plan_node(&mut ctx, plan, node_idx));
            // The output errors this turn collected (so sibling Sinks still
            // ran) belong to this turn, ahead of how the turn itself ended.
            failures.extend(turn, &node, std::mem::take(&mut ctx.output_errors));
            if let Some(end) = settle_turn(&mut ctx, &mut failures, turn, node_idx, &node, result) {
                if end == WalkEnd::Failed {
                    ctx.failure_stop.trip();
                }
                walk_end = end;
                break;
            }
        }
        // The walk has stopped, however it stopped: publish the rows it read
        // and has not yet published. This is the one place that establishes
        // the observer's final count, so a walk that failed or was cancelled
        // between publishing boundaries still reports every row it took.
        dispatch::publish_record_progress(&mut ctx);
        // A spill a reclaim pass met between dispatches (none is expected:
        // every allocation of the walk runs inside a dispatch) still fails
        // the run rather than being lost.
        if walk_end == WalkEnd::Completed
            && let Some(failure) = ctx.memory_budget.take_reclaim_failure()
        {
            failures.push(turns, &pipeline_name, failure);
            walk_end = WalkEnd::Failed;
        }

        // Streaming-output drain for the Sinks the walk did not settle: their
        // producers never finished a turn. Let go of every Sink hop end the
        // walk still holds, then of every remaining sender, BEFORE joining: a
        // writer thread waits on its channel until End or until the channel
        // closes, so joining first would deadlock. An end still held after a
        // completed walk names a Sink no producer turn finished, an engine
        // defect; after a failed or interrupted walk the held ends are the
        // Sinks whose producers never ran, which close nothing. What those
        // Sinks report enters the record after the walk's own failure.
        if let Err(error) = stream_hop::release_sink_hop_ends(
            std::mem::take(&mut ctx.streaming_sink_ends),
            walk_end == WalkEnd::Completed,
        ) {
            failures.push(turns, &pipeline_name, error);
            walk_end = WalkEnd::Failed;
        }
        ctx.streaming_output_senders.clear();
        for sink in std::mem::take(&mut ctx.streaming_output_tasks) {
            let outcome = sink.join_into(&mut ctx);
            failures.extend(turns, &outcome.sink, outcome.errors);
        }
        step_observer::end_walk(&mut ctx);

        // Every streaming writer has joined, so its discharge is
        // complete and no more batches will charge these slots.
        // Unregister each per-slot charge consumer so the arbitrator's
        // registry does not outlive the run with a stale wrapper reading
        // zero forever. The peak charged usage was already sampled at the
        // producer-side charges, so the report read survives this.
        for (_, (id, _)) in std::mem::take(&mut ctx.streaming_charge_consumers) {
            ctx.memory_budget.unregister_consumer(id);
        }

        // Sources the walk never drained — an error unwind or an interrupt
        // before their dispatch turn — still hold their ingest-channel
        // registration. Release them here so the registry does not outlive
        // the walk with a frozen queued charge on the ledger. On a completed
        // walk this map is empty: each drain arm released its entry when it
        // took the Source's `Ended`. `resume` before unregister is load-bearing:
        // an arbitration round may have paused an undrained source's ingest
        // thread, and once the wrapper leaves the registry nothing else can
        // unpark it — the thread would sit parked forever and the caller's
        // ingest-thread join would hang. `set_bytes(0)` keeps the shared
        // handle's ledger charge truthful; the unregister is what drops
        // the consumer out of `sum_consumer_usage`.
        for (_, (id, handle)) in std::mem::take(&mut ctx.source_consumers) {
            handle.resume();
            handle.set_bytes(0);
            ctx.memory_budget.unregister_consumer(id);
        }

        if walk_end == WalkEnd::Completed
            && let Err(error) =
                dispatch::validate_completed_node_buffer_scope(&ctx, &ctx.config.pipeline.name)
        {
            failures.push(turns, &pipeline_name, error);
            walk_end = WalkEnd::Failed;
        }

        // The walk is finished (success, interruption, or error), so no
        // top-scope node buffer can be consumed again. Drop every residual
        // allocation while its pull-mode wrapper is still registered, then
        // unregister the matching ids before the run's error is decided.
        // Successful reads consume every declared reader and leave no slot;
        // this sweep is the early-error/interruption backstop for partially
        // consumed fan-out and composition inputs.
        let residue = ctx.walk_reclaim.borrow_mut().take_slots();
        residue.release_residue(&ctx.memory_budget);
        // Rows parked for a deferred consumer are released when the commit
        // returns; a walk that never reached the commit releases them here.
        ctx.parked_generations.borrow_mut().release_all();

        // Output errors collected outside every turn (the teardown above).
        failures.extend(
            turns,
            &pipeline_name,
            std::mem::take(&mut ctx.output_errors),
        );
        // A tripped shutdown token stops the walk with
        // `PipelineError::Interrupted`; that is a graceful early stop, not a
        // failure, so the run finishes draining and reports the interruption
        // (unless a step failed first, which the record decides below). A
        // Sink stopped by the cancellation is the same stop.
        let walk_completed = walk_end == WalkEnd::Completed && !failures.any_cancellation();

        // Document-level DLQ terminal sweep. The walk's Output arms already
        // flushed-or-rejected every document whose close arrived or whose
        // records reached an Output; this rejects the residue — documents
        // marked failed upstream whose close was lost AND whose records were
        // all suppressed before any Output — emitting their trigger entry
        // once each. Skipped on an interrupted run, which is a graceful stop
        // rather than a completed drain.
        // What the sweep collects and any failure it returns come after the
        // last turn.
        if walk_completed {
            let swept = crate::executor::document_dlq::reject_unclosed_failed_documents(&mut ctx);
            failures.extend(
                turns,
                &pipeline_name,
                std::mem::take(&mut ctx.output_errors),
            );
            if let Err(error) = swept {
                failures.push(turns, &pipeline_name, error);
                walk_end = WalkEnd::Failed;
            }
        }

        // Top-scope teardown: the run has drained, so unregister every
        // window-runtime arena consumer that survived to the top scope.
        // Body-scope arenas already unregistered at body exit; this
        // sweeps the top-level (source-rooted and parent-scope node-
        // rooted) arenas so the arbitrator's registry does not outlive
        // the run with stale wrappers reading zero forever.
        for (_, (id, _)) in std::mem::take(&mut ctx.window_arena_consumer_ids) {
            ctx.memory_budget.unregister_consumer(id);
        }

        // A relaxed-CK aggregate that finalized successfully keeps its
        // aggregator parked across the commit phase's retract +
        // re-finalize iterations, so its consumer stays registered for
        // that whole window. Any state still present once the walk has
        // drained never degraded; drop it and unregister its consumer
        // here so the arbitrator's registry does not outlive the run
        // with the retained aggregator's bytes still summed in.
        for (_, retained) in std::mem::take(&mut ctx.relaxed_aggregator_states) {
            ctx.memory_budget.unregister_consumer(retained.consumer_id);
        }

        // The pipeline-scoped spill directory is held on `ctx.spill_root` until
        // `ctx` drops at this function's scope end — after every operator-side
        // spill path has been drained and the metrics flushed below. The
        // `SpillDir` guard's `Drop` releases the held `.lock` *before* the
        // directory's recursive remove runs, so cleanup is correct on Windows
        // and ordered uniformly across platforms on EVERY return path —
        // including the early-error returns and the `?` propagations above —
        // without any manual `drop` call at the return site that a future
        // early-return could silently bypass.

        // Drain mutable per-walk state out of the context for the
        // post-walk reporting + caller-facing return tuple. Sources are
        // drained lazily by the dispatch loop rather than in a pre-pass,
        // so the pipeline-wide ingest total is reconstructed here at exit
        // from the per-source running counters the Source dispatch arm
        // advanced.
        let transform_timer = ctx.transform_timer;
        let route_timer = ctx.route_timer;
        let projection_timer = ctx.projection_timer;
        let write_timer = ctx.write_timer;
        let records_emitted = ctx.records_emitted;
        let collector = ctx.collector;
        let total_records: u64 = ctx.total_per_source.values().sum();
        *counters = ctx.counters;

        collector.record(transform_timer.finish(
            stage_metrics::StageName::TransformEval,
            total_records,
            records_emitted,
        ));
        collector.record(projection_timer.finish(
            stage_metrics::StageName::Projection,
            records_emitted,
            records_emitted,
        ));
        collector.record(route_timer.finish(
            stage_metrics::StageName::RouteEval,
            total_records,
            records_emitted,
        ));
        collector.record(write_timer.finish(
            stage_metrics::StageName::Write,
            records_emitted,
            records_emitted,
        ));

        // Every dead letter of the walk has been pushed: the streaming Sink
        // threads were joined and folded above, and the document terminal
        // sweep has run. Close the walk's writer so its rows are flushed into
        // the staged files before the caller can publish them; a run that
        // already failed publishes nothing, so its writer is left unflushed.
        // A failed close is the run's failure, after the last turn.
        if !failures.has_failure(walk_end)
            && let Err(error) = ctx.dlq.close(counters.dlq_count)
        {
            failures.push(turns, &pipeline_name, error);
            walk_end = WalkEnd::Failed;
        }

        // The one place the run's error is decided, from every failure the
        // walk met in the order it met them. An early return here drops
        // `ctx` (and with it the sole `SpillDir` guard), whose `Drop` releases
        // the lock before removing the directory — the error path is cleaned
        // up identically to the clean path.
        failures.resolve(walk_end, &mut ctx.interrupted)?;

        // Clean-exit teardown of the spill directory. Dropping the guard here —
        // after every operator-side spill path has been drained and the metrics
        // flushed — releases the held `.lock` and then removes the directory, in
        // that order, before this function returns `Ok`. The early-error returns
        // above (and any `?` propagation) instead drop the guard implicitly as
        // part of dropping `ctx`, which runs the same lock-before-removal `Drop`,
        // so the directory is cleaned up on EVERY path, not just this one.
        // The document dead-letter state drops first: its held log's file is
        // inside the directory, and an open file can block its removal.
        drop(ctx.document_dlq.take());
        drop(ctx.spill_root);

        let rollback_cursors: BTreeMap<String, u64> = ctx
            .rollback_cursors
            .iter()
            .map(|(k, &v)| (k.as_ref().to_string(), v))
            .collect();
        let merged_key: &Arc<str> = &crate::executor::dispatch::MERGED_SOURCE_NAME;
        let per_source_record_counts =
            project_declared_source_record_counts(&ctx.source_count_per_source, merged_key);
        let per_source_dlq_counts =
            project_declared_source_dlq_counts(&ctx.dlq_per_source, merged_key);

        let interrupted = ctx.interrupted;
        // Per-Output `mapping:` findings, over the WHOLE stream. Drained here
        // rather than at each arm's close because an Output's records can reach
        // the projection from several arms and several chunks, and only the
        // union distinguishes a column no record carried from one some record
        // did.
        let mut advisories = collect_mapping_advisories(ctx.sink_configs, &ctx.mapping_probes);
        // Every Sink writer has dropped by now (the streaming threads were
        // joined above), so each one's truncations are settled in the ledger.
        advisories.extend(ctx.truncation_ledger.advisories(ctx.sink_configs));
        Ok(DispatchOutcome {
            counters: std::mem::take(counters),
            dead_letters: ctx.dlq.report,
            peak_rss_bytes: rss_bytes(),
            watermarks: ctx.watermarks,
            per_source_rollback_cursors: rollback_cursors,
            per_source_record_counts,
            per_source_dlq_counts,
            interrupted,
            advisories,
        })
    }

    /// Compile execution plan and return the DAG for test assertions.
    ///
    /// `PipelineConfig::compile(&ctx)` is the single canonical compile
    /// entry point. It produces a fully-enriched `ExecutionPlanDag` via
    /// `bind_schema` (stage 4.5) and stage 5 lowering + enrichment.
    /// Aggregate lowering reads `group_by_indices` from
    /// `typed.field_types`, which is keyed by the upstream node's bound
    /// `Row` — the same path the runtime executor uses, so `--explain`
    /// matches runtime layout without needing live reader columns.
    #[cfg(test)]
    pub(crate) fn explain_dag(
        config: &PipelineConfig,
    ) -> Result<(ExecutionPlanDag, ()), PipelineError> {
        let validated_plan = config
            .compile(&clinker_plan::config::CompileContext::default())
            .map_err(PipelineError::plan_diagnostics_unanchored)?;
        Ok((validated_plan.dag().clone(), ()))
    }
}

/// How the walk stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WalkEnd {
    /// Every turn ran and every post-walk check passed.
    Completed,
    /// The run's cancellation stopped a turn.
    Cancelled,
    /// A failure stopped the walk; the record holds it.
    Failed,
}

/// One failure the walk met: the turn it belongs to, the step it names, and
/// the error. Failures met after the last turn carry the turn count.
struct WalkFailure {
    turn: usize,
    node: String,
    error: PipelineError,
}

/// Every failure a run's walk met, in the order the walk met them: turn by
/// turn, and within a turn in the order the turn settled them.
///
/// Kept on the walk's thread only: each verdict, a streaming Sink's
/// included, is settled on the walk before it is recorded, so the order is
/// the walk's own and needs no synchronization. It holds the errors the run
/// already collected for its report, plus at most one walk failure and the
/// post-walk checks, so it is bounded by the plan, not by the input.
#[derive(Default)]
struct WalkFailures {
    entries: Vec<WalkFailure>,
}

impl WalkFailures {
    fn push(&mut self, turn: usize, node: &str, error: PipelineError) {
        self.entries.push(WalkFailure {
            turn,
            node: node.to_string(),
            error,
        });
    }

    fn extend(&mut self, turn: usize, node: &str, errors: impl IntoIterator<Item = PipelineError>) {
        for error in errors {
            self.push(turn, node, error);
        }
    }

    /// Record how turn `turn` of `node` ended: `None` to go on to the next
    /// turn, or how the walk stopped.
    fn stop(
        &mut self,
        turn: usize,
        node: &str,
        result: Result<(), PipelineError>,
    ) -> Option<WalkEnd> {
        match result {
            Ok(()) => None,
            Err(error) if preparation::is_explicit_cancellation(&error) => Some(WalkEnd::Cancelled),
            Err(error) => {
                self.push(turn, node, error);
                Some(WalkEnd::Failed)
            }
        }
    }

    /// Whether the run fails: the walk failed, or the record holds a
    /// failure that is not the run's cancellation.
    fn has_failure(&self, end: WalkEnd) -> bool {
        end == WalkEnd::Failed
            || self
                .entries
                .iter()
                .any(|entry| !preparation::is_explicit_cancellation(&entry.error))
    }

    /// Whether any recorded failure is the run's cancellation.
    fn any_cancellation(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| preparation::is_explicit_cancellation(&entry.error))
    }

    /// Decide the run's error from the walk's end and every failure it met.
    ///
    /// - A failed walk reports the first failure in the record, and every
    ///   later one is logged on the walk's thread with the step it names.
    /// - A cancelled walk, or a Sink stopped by the cancellation, marks the
    ///   run interrupted; any other failure the walk collected is still the
    ///   run's error.
    /// - Otherwise the Sinks' failures are the run's error: one as itself,
    ///   several as [`PipelineError::Multiple`] in the order they were met.
    ///
    /// A cancellation in the record is never a failure to report or log.
    fn resolve(self, end: WalkEnd, interrupted: &mut bool) -> Result<(), PipelineError> {
        let mut cancelled = end == WalkEnd::Cancelled;
        let mut failed = Vec::with_capacity(self.entries.len());
        for entry in self.entries {
            if preparation::is_explicit_cancellation(&entry.error) {
                cancelled = true;
            } else {
                failed.push(entry);
            }
        }
        if end == WalkEnd::Failed {
            let mut failed = failed.into_iter();
            let Some(first) = failed.next() else {
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: String::new(),
                    detail: "the walk failed without recording its failure".to_string(),
                });
            };
            for later in failed {
                tracing::warn!(
                    node = later.node.as_str(),
                    turn = later.turn,
                    error = %later.error,
                    "this step also failed, after the run's first failure; the run reports \
                     its first failure"
                );
            }
            return Err(first.error);
        }
        if cancelled {
            *interrupted = true;
        }
        let mut errors: Vec<PipelineError> = failed.into_iter().map(|entry| entry.error).collect();
        match errors.len() {
            0 => Ok(()),
            1 => Err(errors.remove(0)),
            _ => Err(PipelineError::Multiple(errors)),
        }
    }
}

/// Settle turn `turn` of `node` on the walk's thread: end or release its
/// streaming Sink's hop, settle that Sink in this turn, and record how the
/// turn ended. `None` lets the walk go on to its next turn.
fn settle_turn(
    ctx: &mut dispatch::ExecutorContext<'_>,
    failures: &mut WalkFailures,
    turn: usize,
    node_idx: petgraph::graph::NodeIndex,
    node: &str,
    result: Result<(), PipelineError>,
) -> Option<WalkEnd> {
    // The producer's turn returned `Ok`, so its whole output is on its
    // streaming Sink's channel: end the Sink's input. A failed or interrupted
    // turn drops the end unsent, and the Sink finishes nothing.
    if let Some(held) = ctx.streaming_sink_ends.remove(&node_idx) {
        if result.is_ok() && !ctx.failure_stop.is_stopped() {
            held.end.end();
        } else {
            drop(held);
        }
    }
    let sink = ctx
        .streaming_output_tasks
        .iter()
        .position(|sink| sink.producer == node_idx)
        .map(|at| ctx.streaming_output_tasks.remove(at));
    match sink {
        Some(sink) => settle_streaming_sink(ctx, failures, turn, node, sink, result),
        None => failures.stop(turn, node, result),
    }
}

/// Join the streaming Sink `node` feeds at the end of `node`'s turn and
/// settle the turn with [`stream_hop::settle_hop`] over the Sink's verdict
/// and the producer's `result`.
///
/// The Sink's own failure was met on a row `node` emitted before any failure
/// `node` reports, so it enters the record first and `settle_hop` logs the
/// producer's later failure. A Sink failure stops the walk when its
/// producer's turn stopped it too, or when the Sink tripped `failure_stop`
/// (aborting its producer early on a fatal `on_record`): a Sink that failed
/// only at close beside a producer that finished leaves the walk running, as
/// a Sink's failure always has, so the other Sinks still report theirs. A Sink
/// stopped only by the cancellation takes its producer's result, and a Sink
/// whose input closed without End beside a producer that finished is an
/// engine defect.
fn settle_streaming_sink(
    ctx: &mut dispatch::ExecutorContext<'_>,
    failures: &mut WalkFailures,
    turn: usize,
    node: &str,
    sink: StreamingSinkThread,
    result: Result<(), PipelineError>,
) -> Option<WalkEnd> {
    // A producer that failed before it took its sender would otherwise keep
    // the Sink's channel open, and the join below would never return.
    ctx.streaming_output_senders.remove(&sink.producer);
    let streaming::StreamingSinkOutcome {
        sink,
        mut errors,
        input_end,
    } = sink.join_into(ctx);
    if errors.is_empty() && input_end.is_none() {
        errors.push(PipelineError::Internal {
            op: "streaming_sink",
            node: sink.clone(),
            detail: "the Sink stopped before the end of its input without reporting why"
                .to_string(),
        });
    }
    let own_failure = errors
        .iter()
        .position(|error| !preparation::is_explicit_cancellation(error));
    let finished =
        errors.is_empty() && result.is_ok() && input_end == Some(stream_hop::HopVerdict::Ended);
    let state = match own_failure {
        Some(_) => StepState::Failed,
        None if finished => StepState::Finished,
        None => StepState::Stopped,
    };
    step_observer::end(ctx, &sink, state);
    match (own_failure, input_end) {
        (Some(at), _) => {
            let stops_walk = match &result {
                Ok(()) if ctx.failure_stop.is_stopped() => Some(WalkEnd::Failed),
                Ok(()) => None,
                Err(error) if preparation::is_explicit_cancellation(error) => {
                    Some(WalkEnd::Cancelled)
                }
                Err(_) => Some(WalkEnd::Failed),
            };
            let own = errors.remove(at);
            let own = match stream_hop::settle_hop(&sink, node, Err(own), result) {
                Err(own) => own,
                Ok(()) => PipelineError::Internal {
                    op: "streaming-hop",
                    node: sink.clone(),
                    detail: "the hop settled as finished over the Sink's own failure".to_string(),
                },
            };
            errors.insert(at, own);
            failures.extend(turn, &sink, errors);
            stops_walk
        }
        // Stopped only by the cancellation: the producer's result stands.
        (None, _) if !errors.is_empty() => {
            failures.extend(turn, &sink, errors);
            failures.stop(turn, node, result)
        }
        (None, Some(verdict)) => {
            let settled = stream_hop::settle_hop(&sink, node, Ok(verdict), result);
            failures.stop(turn, node, settled)
        }
        (None, None) => failures.stop(turn, node, result),
    }
}

/// Render mapping findings in the same order the Outputs appear in the
/// pipeline. The probe registry is keyed for lookup, not presentation; walking
/// it directly would sort advisories by output name.
fn collect_mapping_advisories(
    sink_configs: &[clinker_plan::config::SinkConfig],
    mapping_probes: &BTreeMap<String, crate::projection::MappingProbe>,
) -> Vec<String> {
    sink_configs
        .iter()
        .filter_map(|output| {
            mapping_probes
                .get(&output.name)
                .map(|probe| (output.name.as_str(), probe))
        })
        .flat_map(|(output_name, probe)| probe.findings(output_name))
        .collect()
}

/// Project the per-source finalized ingest counts into the report-facing map:
/// drop the synthetic `<merged>` rollup slot (matched by pointer identity, so
/// a user source literally named `<merged>` is not confused with it) and any
/// source whose finalize slot is still `None` (never finalized), keying the
/// survivors by declared source name. A source that finalized with zero
/// records is kept as `Some(0)` — "stream closed empty" is distinct from
/// "never finished".
fn project_declared_source_record_counts(
    source_count_per_source: &HashMap<Arc<str>, Option<u64>>,
    merged_key: &Arc<str>,
) -> BTreeMap<String, u64> {
    source_count_per_source
        .iter()
        .filter(|(k, _)| !Arc::ptr_eq(k, merged_key))
        .filter_map(|(k, v)| v.map(|n| (k.as_ref().to_string(), n)))
        .collect()
}

/// Project the per-source DLQ counters into the report-facing map: drop the
/// synthetic `<merged>` rollup slot (by pointer identity) and any source with
/// zero entries, keying survivors by declared source name. The sum of the
/// surfaced values is therefore `<= counters.dlq_count`; the remainder is the
/// DLQ entries the executor attributed to `<merged>` — Combine emits and
/// post-aggregate synthetic rows that carry no originating source stamp.
fn project_declared_source_dlq_counts(
    dlq_per_source: &HashMap<Arc<str>, u64>,
    merged_key: &Arc<str>,
) -> BTreeMap<String, u64> {
    dlq_per_source
        .iter()
        .filter(|(k, v)| !Arc::ptr_eq(k, merged_key) && **v > 0)
        .map(|(k, v)| (k.as_ref().to_string(), *v))
        .collect()
}

#[cfg(test)]
mod tests {
    //! Executor white-box tests — submodules below each read a crate-private
    //! executor seam the public API does not surface (the pre-seeded
    //! `MemoryArbitrator` run entry, `scheduled_pass_order`,
    //! `single_predecessor`, `CompiledRoute::from_node` / `CompiledRoute::evaluate`,
    //! `commit::with_test_loop_cap`, `ExecutionPlanDag::deferred_region_at`),
    //! so they cannot live in the `tests/` integration directory.
    //!
    //! The pure-integration executor tests — those that drive a pipeline
    //! end-to-end through the public `&CompiledPlan` entry point — live in
    //! `crates/clinker-exec/tests/` and share the `run_config` helper in
    //! `tests/common/mod.rs`.
    //!
    //! Each submodule starts with `use super::*;` for the executor's
    //! in-crate symbols.

    use super::*;

    /// Runs `run` with a subscriber on this thread that keeps every warning
    /// and error logged, each as its message followed by its fields, and
    /// returns them with `run`'s result.
    ///
    /// Only the calling thread is seen. An error the engine logs instead of
    /// returning must therefore be logged on the walk thread, the thread a
    /// run's caller is on, for a test to observe it; one logged on a reader
    /// or writer thread is invisible here.
    pub(super) fn capture_warnings<T>(run: impl FnOnce() -> T) -> (T, Vec<String>) {
        struct Capture(Arc<std::sync::Mutex<Vec<String>>>);
        struct Line(String);
        impl tracing::field::Visit for Line {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if !self.0.is_empty() {
                    self.0.push(' ');
                }
                if field.name() == "message" {
                    self.0.push_str(&format!("{value:?}"));
                } else {
                    self.0.push_str(&format!("{}={value:?}", field.name()));
                }
            }
        }
        impl tracing::Subscriber for Capture {
            fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
                *metadata.level() <= tracing::Level::WARN
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut line = Line(String::new());
                event.record(&mut line);
                self.0.lock().expect("capture lock").push(line.0);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }
        let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let result = tracing::subscriber::with_default(Capture(Arc::clone(&lines)), run);
        let lines = std::mem::take(&mut *lines.lock().expect("capture lock"));
        (result, lines)
    }

    #[test]
    fn run_policy_capacity_sizes_the_kernel_pool() {
        for capacity in [1, 2] {
            let policy = RunPolicy::new(
                std::num::NonZeroUsize::new(capacity).unwrap(),
                PreviewPolicy::Disabled,
            );
            let pool = build_kernel_pool(policy).expect("build kernel pool");
            assert_eq!(pool.current_num_threads(), policy.thread_capacity().get());
        }
    }

    #[test]
    fn route_dispatch_mismatch_returns_typed_error() {
        let config = clinker_plan::config::parse_config(
            r#"
pipeline:
  name: dispatch_mismatch
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      glob: ./*.csv
      files:
        on_no_match: skip
      schema:
        - { name: id, type: string }
  - type: transform
    name: normalize_orders
    input: orders
    config:
      cxl: "emit id = id"
  - type: sink
    name: out
    input: normalize_orders
    config:
      name: out
      type: csv
      path: out.csv
"#,
        )
        .expect("pipeline parses");
        let (dag, ()) = PipelineExecutor::explain_dag(&config).expect("pipeline compiles");
        let (node_idx, node) = dag
            .graph
            .node_indices()
            .map(|idx| (idx, &dag.graph[idx]))
            .find(|(_, node)| node.name() == "normalize_orders")
            .expect("compiled transform exists");

        let error = crate::executor::route_dispatch::dispatch_route(
            crate::executor::route_dispatch::InertRouteDispatchContext,
            &dag,
            node_idx,
            node,
        )
        .expect_err("a transform cannot be dispatched as a route");

        let PipelineError::DispatchMismatch {
            dispatcher,
            expected_kind,
            actual_kind,
            node,
        } = &error
        else {
            panic!("expected DispatchMismatch, got {error}");
        };
        assert_eq!(*dispatcher, "dispatch_route");
        assert_eq!(*expected_kind, "route");
        assert_eq!(*actual_kind, "transform");
        assert_eq!(node, "normalize_orders");

        let classification = error
            .failure_classification()
            .expect("dispatch mismatches have a registered classification");
        assert_eq!(classification.code(), "runtime.invariant.dispatch_mismatch");
        assert_eq!(classification.category().as_str(), "internal_invariant");
        assert_eq!(classification.retry_advice().as_str(), "policy_required");
    }

    #[test]
    fn mapping_advisories_follow_output_declaration_order() {
        let config = clinker_plan::config::parse_config(
            r#"
pipeline:
  name: advisory_order
nodes:
  - type: source
    name: source
    config:
      name: source
      type: json
      path: input.json
      schema:
        - { name: id, type: string }
  - type: sink
    name: z_out
    input: source
    config:
      name: z_out
      type: csv
      path: z.csv
      mapping:
        - z_missing
  - type: sink
    name: a_out
    input: source
    config:
      name: a_out
      type: csv
      path: a.csv
      mapping:
        - a_missing
"#,
        )
        .expect("pipeline parses");
        let outputs: Vec<_> = config.sink_configs().cloned().collect();
        let record = clinker_record::Record::new(
            clinker_record::SchemaBuilder::new()
                .with_field("id")
                .build(),
            vec![clinker_record::Value::String("1".into())],
        );
        let mut probes = BTreeMap::new();
        for output in &outputs {
            let mut probe = crate::projection::MappingProbe::for_config(output);
            probe.observe_committed_record(&record, output);
            probes.insert(output.name.clone(), probe);
        }

        let advisories = collect_mapping_advisories(&outputs, &probes);
        assert_eq!(advisories.len(), 2, "{advisories:?}");
        assert!(advisories[0].contains("z_out"), "{}", advisories[0]);
        assert!(advisories[1].contains("a_out"), "{}", advisories[1]);
    }

    /// A staging registry attached to a fresh run attempt whose only
    /// destination root is `root`, the shape the CLI hands a real run.
    fn dead_letter_attempt_staging(
        root: &std::path::Path,
    ) -> crate::output::staging::OutputStagingRegistry {
        let policy = clinker_plan::config::ClinkerToml::parse(
            "[storage.publication]\nfailed_retention_seconds = 300\nmax_attempt_bytes = \"1MB\"\n",
        )
        .expect("parse publication policy")
        .storage
        .publication
        .resolve(root, 1_024, 8_000_000_000)
        .expect("resolve publication policy");
        let now: u64 = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_millis()
            .try_into()
            .expect("milliseconds fit u64");
        let attempt = crate::output::attempt::RunAttemptPublication::create(
            policy,
            &uuid::Uuid::now_v7().to_string(),
            now,
            now + 300_000,
            vec![
                clinker_plan::security::validate_path(std::path::Path::new("."), root, false)
                    .expect("destination root"),
            ],
        )
        .expect("create run attempt");
        crate::output::staging::OutputStagingRegistry::for_run_attempt(attempt)
    }

    /// `[src_a, src_b] → merge → tfm → out`, where `tfm` divides by zero on
    /// every row, under the dead-letter block `dlq`.
    fn every_row_fails_config(dlq: &str) -> PipelineConfig {
        clinker_plan::config::parse_config(&format!(
            r#"
pipeline:
  name: walk_dead_letters
error_handling:
  strategy: continue
  dlq:
{dlq}
nodes:
  - type: source
    name: src_a
    config:
      name: src_a
      type: csv
      path: a.csv
      schema:
        - {{ name: id, type: int }}
        - {{ name: amt, type: int }}
  - type: source
    name: src_b
    config:
      name: src_b
      type: csv
      path: b.csv
      schema:
        - {{ name: id, type: int }}
        - {{ name: amt, type: int }}
  - type: merge
    name: m
    inputs: [src_a, src_b]
  - type: transform
    name: tfm
    input: m
    config:
      cxl: |
        emit id = id
        emit ratio = amt / (amt - amt)
  - type: sink
    name: out
    input: tfm
    config:
      name: out
      type: csv
      path: out.csv
"#
        ))
        .expect("pipeline parses")
    }

    /// Run `config` over three `src_a` rows and four `src_b` rows, writing
    /// dead letters through `sink` and outputs through `staging`.
    fn run_every_row_fails(
        config: &PipelineConfig,
        staging: &crate::output::staging::OutputStagingRegistry,
        sink: Arc<dyn crate::dlq::DlqSink>,
    ) -> ExecutionReport {
        let slot = |name: &str, csv: &str| {
            crate::source::multi_file::FileSlot::new(
                std::path::PathBuf::from(format!("{name}.csv")),
                Box::new(std::io::Cursor::new(csv.as_bytes().to_vec())),
            )
        };
        let readers: SourceReaders = HashMap::from([
            (
                "src_a".to_string(),
                SourceInput::Files(vec![slot("a", "id,amt\n1,10\n2,20\n3,30\n")]),
            ),
            (
                "src_b".to_string(),
                SourceInput::Files(vec![slot("b", "id,amt\n10,1\n11,2\n12,3\n13,4\n")]),
            ),
        ]);
        let writers = WriterRegistry {
            single: HashMap::from([(
                "out".to_string(),
                Box::new(std::io::sink()) as Box<dyn std::io::Write + Send>,
            )]),
            output_staging: staging.clone(),
            auto_commit_staged: false,
            dlq_sink: Some(sink),
            ..WriterRegistry::default()
        };
        PipelineExecutor::run_with_readers_writers(
            config,
            readers,
            writers,
            &PipelineRunParams::default(),
        )
        .expect("a continue-strategy run dead-letters and completes")
    }

    /// The staged bytes of the artifact whose final path is `final_path`.
    fn staged_dead_letters(
        staging: &crate::output::staging::OutputStagingRegistry,
        final_path: &std::path::Path,
    ) -> String {
        let partial = staging
            .partials()
            .into_iter()
            .find(|partial| partial.final_path == final_path)
            .expect("the dead-letter bucket was staged");
        std::fs::read_to_string(&partial.partial_path).expect("read the staged bucket")
    }

    #[test]
    fn walk_dead_letters_stream_into_the_staged_sink() {
        use crate::dlq::DlqSink as _;

        let root = tempfile::tempdir().expect("destination root");
        let dlq_path = root.path().join("dlq.csv");
        let config = every_row_fails_config(&format!("    path: {}", dlq_path.display()));
        let compiled = config
            .compile(&clinker_plan::config::CompileContext::default())
            .expect("pipeline compiles");
        let layout = compiled.dlq_layout().expect("a DLQ block yields a layout");
        assert_eq!(layout.buckets().len(), 1, "one pipeline-wide bucket");
        let header = layout.buckets()[0].header().join(",");

        let staging = dead_letter_attempt_staging(root.path());
        let sink = Arc::new(crate::output::dlq_sink::StagedDlqSink::new(
            staging.clone(),
            None,
        ));
        let report = run_every_row_fails(&config, &staging, sink.clone());

        assert_eq!(report.counters.dlq_count, 7, "every row dead-letters");
        // The executor has returned and nobody has called `finish`: the rows
        // are already in the staged file, under the compiled header.
        let staged = staged_dead_letters(&staging, &dlq_path);
        let lines: Vec<&str> = staged.lines().collect();
        assert_eq!(lines.first().copied(), Some(header.as_str()), "{staged}");
        assert_eq!(
            lines.len(),
            8,
            "the header plus one row per failure: {staged}"
        );
        assert_eq!(
            report.dead_letters.bucket_rows(),
            &[(dlq_path.clone(), 7)],
            "the report counts the rows written to the bucket"
        );

        let artifacts = sink.finish().expect("the walk writer closed before return");
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].final_path, dlq_path);
        assert_eq!(artifacts[0].rows, report.counters.dlq_count);
        assert!(!dlq_path.exists(), "the executor never publishes");
    }

    #[test]
    fn no_destination_dead_letters_count_without_rows() {
        use crate::dlq::DlqSink as _;

        let root = tempfile::tempdir().expect("destination root");
        let a_path = root.path().join("a_rejects.csv");
        // No pipeline-wide path, and only `src_a` has its own: `src_b`'s
        // dead letters have no destination.
        let config = every_row_fails_config(&format!(
            "    per_source:\n      src_a:\n        path: {}",
            a_path.display()
        ));

        let staging = dead_letter_attempt_staging(root.path());
        let sink = Arc::new(crate::output::dlq_sink::StagedDlqSink::new(
            staging.clone(),
            None,
        ));
        let report = run_every_row_fails(&config, &staging, sink.clone());

        assert_eq!(report.counters.dlq_count, 7, "every failure counts");
        assert_eq!(
            report.per_source_dlq_counts,
            BTreeMap::from([("src_a".to_string(), 3), ("src_b".to_string(), 4)])
        );
        let at_tfm: Vec<(clinker_core_types::dlq::DlqErrorCategory, u64)> =
            report.dead_letters.for_stage("transform:tfm").collect();
        assert_eq!(at_tfm.len(), 1, "{at_tfm:?}");
        assert_eq!(at_tfm[0].1, 7, "stage and category counts include src_b");
        assert_eq!(
            report.dead_letters.bucket_rows(),
            &[(a_path.clone(), 3)],
            "only src_a's rows are written"
        );

        let staged = staged_dead_letters(&staging, &a_path);
        assert_eq!(
            staged.lines().count(),
            4,
            "header plus src_a's rows: {staged}"
        );
        assert!(!staged.contains("src_b"), "{staged}");
        let artifacts = sink.finish().expect("the walk writer closed before return");
        assert_eq!(artifacts.len(), 1, "src_b has no file");
        assert_eq!(artifacts[0].rows, 3);
    }

    /// `src → tfm → out` under a pipeline-wide dead-letter `path`, where
    /// `tfm` divides by `d`: a row with `d = 0` dead-letters into the bucket.
    /// Runs `csv` with no dead-letter sink supplied.
    fn run_without_dlq_sink(
        dlq_path: &std::path::Path,
        csv: &str,
    ) -> Result<ExecutionReport, PipelineError> {
        let config = clinker_plan::config::parse_config(&format!(
            r#"
pipeline:
  name: missing_dead_letter_sink
error_handling:
  strategy: continue
  dlq:
    path: {}
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: src.csv
      schema:
        - {{ name: id, type: int }}
        - {{ name: amt, type: int }}
        - {{ name: d, type: int }}
  - type: transform
    name: tfm
    input: src
    config:
      cxl: |
        emit id = id
        emit ratio = amt / d
  - type: sink
    name: out
    input: tfm
    config:
      name: out
      type: csv
      path: out.csv
"#,
            dlq_path.display()
        ))
        .expect("pipeline parses");
        let readers: SourceReaders = HashMap::from([(
            "src".to_string(),
            SourceInput::Files(vec![crate::source::multi_file::FileSlot::new(
                std::path::PathBuf::from("src.csv"),
                Box::new(std::io::Cursor::new(csv.as_bytes().to_vec())),
            )]),
        )]);
        let writers = WriterRegistry {
            single: HashMap::from([(
                "out".to_string(),
                Box::new(std::io::sink()) as Box<dyn std::io::Write + Send>,
            )]),
            auto_commit_staged: false,
            ..WriterRegistry::default()
        };
        assert!(writers.dlq_sink.is_none(), "the caller supplies no sink");
        PipelineExecutor::run_with_readers_writers(
            &config,
            readers,
            writers,
            &PipelineRunParams::default(),
        )
    }

    #[test]
    fn missing_sink_with_a_bucketed_row_is_internal() {
        let root = tempfile::tempdir().expect("destination root");
        let dlq_path = root.path().join("rejects.csv");
        let error = run_without_dlq_sink(&dlq_path, "id,amt,d\n1,10,2\n2,20,0\n3,30,3\n")
            .expect_err("a dead letter with a destination and no sink fails the run");
        let PipelineError::Internal { op, node, detail } = &error else {
            panic!("expected PipelineError::Internal, got {error:?}");
        };
        assert_eq!(*op, "dead-letter", "{error}");
        assert_eq!(node, &dlq_path.display().to_string(), "names the bucket");
        assert!(detail.contains("no dead-letter sink"), "{detail}");
        assert!(
            error.to_string().contains(&dlq_path.display().to_string()),
            "the rendered error names the bucket path: {error}"
        );
        assert!(!dlq_path.exists(), "nothing is written or published");
    }

    #[test]
    fn missing_sink_without_dead_letters_runs_clean() {
        let root = tempfile::tempdir().expect("destination root");
        let dlq_path = root.path().join("rejects.csv");
        let report = run_without_dlq_sink(&dlq_path, "id,amt,d\n1,10,2\n2,20,4\n3,30,3\n")
            .expect("a run with no dead letters needs no sink");
        assert_eq!(report.counters.total_count, 3);
        assert_eq!(report.counters.ok_count, 3);
        assert_eq!(report.counters.dlq_count, 0);
        assert!(report.dead_letters.bucket_rows().is_empty());
        assert!(!dlq_path.exists());
    }

    /// A JSON source feeding a CSV Sink directly, which dispatches on the
    /// buffered Sink arm. Every row's `tags` value contains the join
    /// delimiter, so every row is a `join_values` collision at the Sink.
    fn every_row_collides_plan(dlq_path: &std::path::Path) -> clinker_plan::plan::CompiledPlan {
        clinker_plan::config::parse_config(&format!(
            r#"
pipeline:
  name: buffered_sink_collisions
error_handling:
  strategy: continue
  dlq:
    path: {}
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: ./in.json
      schema:
        - {{ name: order_id, type: string }}
        - {{ name: tags, type: string, multiple: true }}
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: ./out.csv
      mapping:
        - order_id
        - tags
"#,
            dlq_path.display()
        ))
        .expect("pipeline parses")
        .compile(&clinker_plan::config::CompileContext::default())
        .expect("pipeline compiles")
    }

    /// `rows` JSON orders, each with a tag holding the CSV join delimiter.
    fn colliding_orders(rows: usize) -> SourceReaders {
        let mut json = String::from("[");
        for id in 0..rows {
            if id > 0 {
                json.push(',');
            }
            json.push_str(&format!(r#"{{"order_id":"{id}","tags":["a;b","c"]}}"#));
        }
        json.push(']');
        HashMap::from([(
            "orders".to_string(),
            single_file_reader("in.json", Box::new(std::io::Cursor::new(json.into_bytes()))),
        )])
    }

    #[test]
    fn buffered_sink_collisions_stream_without_pending_entries() {
        use crate::dlq::DlqSink as _;

        const COLLISIONS: usize = 10_000;
        let root = tempfile::tempdir().expect("destination root");
        let dlq_path = root.path().join("dlq.csv");
        let plan = every_row_collides_plan(&dlq_path);
        let staging = dead_letter_attempt_staging(root.path());
        let sink = Arc::new(crate::output::dlq_sink::StagedDlqSink::new(
            staging.clone(),
            None,
        ));
        let writers = WriterRegistry {
            single: HashMap::from([(
                "out".to_string(),
                Box::new(std::io::sink()) as Box<dyn std::io::Write + Send>,
            )]),
            output_staging: staging.clone(),
            auto_commit_staged: false,
            dlq_sink: Some(sink.clone()),
            ..WriterRegistry::default()
        };
        let report = PipelineExecutor::run_plan_with_readers_writers(
            &plan,
            colliding_orders(COLLISIONS),
            writers,
            &PipelineRunParams::default(),
        )
        .expect("collisions dead-letter under continue");

        assert_eq!(report.counters.dlq_count, COLLISIONS as u64);
        assert_eq!(report.counters.records_written, 0, "no row was written");
        let at_sink: Vec<_> = report.dead_letters.for_stage("output:out").collect();
        assert_eq!(
            at_sink,
            vec![(
                clinker_core_types::dlq::DlqErrorCategory::MultiValueJoinCollision,
                COLLISIONS as u64
            )]
        );
        let staged = staged_dead_letters(&staging, &dlq_path);
        assert_eq!(
            staged.lines().count(),
            COLLISIONS + 1,
            "the header plus one row per collision"
        );
        let artifacts = sink.finish().expect("the walk writer closed before return");
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].rows, COLLISIONS as u64);
    }

    #[test]
    fn auto_commit_publishes_dlq_with_outputs() {
        use crate::dlq::DlqSink as _;

        let root = tempfile::tempdir().expect("destination root");
        let dlq_path = root.path().join("dlq.csv");
        let out_path = root.path().join("out.csv");
        let plan = every_row_collides_plan(&dlq_path);
        let staging = dead_letter_attempt_staging(root.path());
        let staged_out = out_path.clone();
        let (_, out_file) = staging
            .stage_attempt_output(
                crate::output::attempt::ArtifactKind::Primary,
                "out",
                clinker_plan::config::IfExistsPolicy::Overwrite,
                false,
                move |_| Ok(staged_out.clone()),
            )
            .expect("stage the primary output");
        let sink = Arc::new(crate::output::dlq_sink::StagedDlqSink::new(
            staging.clone(),
            None,
        ));
        let writers = WriterRegistry {
            single: HashMap::from([(
                "out".to_string(),
                Box::new(out_file) as Box<dyn std::io::Write + Send>,
            )]),
            output_staging: staging.clone(),
            auto_commit_staged: true,
            dlq_sink: Some(sink.clone()),
            ..WriterRegistry::default()
        };
        let report = PipelineExecutor::run_plan_with_readers_writers(
            &plan,
            colliding_orders(3),
            writers,
            &PipelineRunParams::default(),
        )
        .expect("an auto-commit run publishes");

        assert_eq!(report.counters.dlq_count, 3);
        let published = std::fs::read_to_string(&dlq_path).expect("the DLQ file is published");
        assert_eq!(published.lines().count(), 4, "header plus three rows");
        assert!(out_path.exists(), "the primary output is published with it");
        assert!(
            staging.partials().is_empty(),
            "nothing is left staged after an auto-commit"
        );
        assert!(
            sink.finish().is_err(),
            "the executor finished the sink before it committed, so the caller must not"
        );
    }

    mod aggregate_spill_failure;
    mod aggregation;
    mod combine_consumer_lifecycle;
    mod combine_kernel_dead_letters;
    mod composition_port_admission_overshoot;
    mod deferred_dispatch;
    mod diamond_node_buffer_overshoot;
    mod downstream_failure_cancel;
    mod foreign_allocation_source;
    mod iejoin_pre_output_budget;
    mod multi_output;
    mod nested_composition_overshoot;
    mod per_source_projection;
    mod resident_node_buffer_spill;
    mod scheduling;
    mod shared_slot_read_reservation;
    mod sort_fast_path;
    mod source_completion;
    mod source_consumer_release;
    mod source_end_of_input;
    mod source_pause_liveness;
    mod spill_backed_drain_overshoot;
    mod spill_dir_unavailable_midrun;
    mod stream_hop_end;
    mod transient_node_buffer_reservations;
    mod walk_failure_order;
}
