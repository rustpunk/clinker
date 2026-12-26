//! Walk-scoped [`ExecutorContext`], node-buffer slot keys, and correlation buffers.

use super::dlq::DlqWalkState;
use super::dlq::MERGED_SOURCE_FILE;
use super::dlq::MERGED_SOURCE_NAME;
use super::dlq::TypeErrorPopulation;
#[cfg(doc)]
use super::dlq::advance_cursor;
#[cfg(doc)]
use super::dlq::advance_source_population;
#[cfg(doc)]
use super::dlq::publish_record_progress;
#[cfg(doc)]
use super::dlq::push_dlq;
#[cfg(doc)]
use super::dlq::source_file_path_of;
use super::node_buffer::PlannedNodeBufferReaders;
use super::node_buffer::node_buffer_reader_mismatch_error;
use super::node_buffer::node_buffer_spill_allowed;
use super::node_buffer::pair_streaming_hop;
use crate::executor::DlqFailureStamp;
use crate::executor::stage_metrics;
use clinker_plan::config::ErrorStrategy;
use clinker_plan::config::PipelineConfig;
use clinker_plan::config::SinkConfig;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::composition_body::CompositionBodies;
use clinker_plan::plan::execution::ExecutionPlanDag;
use clinker_record::GroupByKey;
use clinker_record::PipelineCounters;
use clinker_record::Record;
use clinker_record::Value;
use clinker_record::owned_storage::SharedStorage;
use cxl::eval::EvalContext;
use cxl::eval::StableEvalContext;
use petgraph::graph::NodeIndex;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Write;
use std::sync::Arc;

/// Key for a `node_buffers` slot.
///
/// A single-output producer keys its slot by node index alone; the
/// `From<NodeIndex>` conversion yields `producer_port: None`, so every
/// single-output insert/get/drain stays byte-identical to the pre-port model.
/// A multi-output producer (a [`PlanNode::Route`] branch or a
/// [`PlanNode::Cull`] `main` / `removed_to` port) writes each port to its own
/// `(node, Some(port))` slot, and a predecessor-slot consumer (Merge / Combine)
/// drains the slot named by its incoming edge's
/// [`producer_port`](clinker_plan::plan::execution::PlanEdge::producer_port).
/// Keying a scope's buffers and their consumer registrations by the same type
/// keeps the arbitrator's consumer registry aligned with the live slot map.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct NodeBufferKey {
    pub(crate) node: NodeIndex,
    pub(crate) producer_port: Option<Box<str>>,
}

impl NodeBufferKey {
    /// Slot for `node` on producer output `port`; `None` is the single unnamed
    /// output (identical to `NodeBufferKey::from(node)`).
    pub(crate) fn with_port(node: NodeIndex, port: Option<&str>) -> Self {
        Self {
            node,
            producer_port: port.map(Box::from),
        }
    }
}

impl From<NodeIndex> for NodeBufferKey {
    fn from(node: NodeIndex) -> Self {
        Self {
            node,
            producer_port: None,
        }
    }
}

/// Remaining materialized readers for each published node-buffer slot.
///
/// Counts are declared when the producer publishes the slot, rather than
/// inferred when a consumer happens to run. That makes the last-reader choice
/// independent of the memory-arbitrated dispatch order and keeps each output
/// port's ownership separate.
#[derive(Default)]
pub(crate) struct NodeBufferReaderLedger {
    pub(super) remaining: HashMap<NodeBufferKey, usize>,
}

impl NodeBufferReaderLedger {
    pub(crate) fn publish(
        &mut self,
        key: NodeBufferKey,
        readers: usize,
        producer_name: &str,
    ) -> Result<(), PipelineError> {
        if readers == 0 {
            return Err(PipelineError::Internal {
                op: "executor",
                node: producer_name.to_string(),
                detail: format!("node-buffer slot {key:?} was published with zero readers"),
            });
        }
        match self.remaining.entry(key.clone()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(readers);
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: producer_name.to_string(),
                    detail: format!(
                        "node-buffer slot {key:?} was published while an earlier reader count was still live"
                    ),
                });
            }
        }
        Ok(())
    }

    /// How many readers the slot at `key` still expects.
    #[cfg(test)]
    pub(crate) fn remaining(&self, key: &NodeBufferKey) -> Option<usize> {
        self.remaining.get(key).copied()
    }

    pub(super) fn remaining_for_slot(
        &self,
        key: &NodeBufferKey,
        slot_exists: bool,
        registration_exists: bool,
        consumer_name: &str,
    ) -> Result<Option<usize>, PipelineError> {
        let remaining = self.remaining.get(key).copied();
        match (remaining, slot_exists, registration_exists) {
            (None, false, false) => Ok(None),
            (None, _, _) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "slot or memory registration exists without a remaining-reader count",
            )),
            (Some(0), _, _) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "zero remaining readers were retained",
            )),
            (Some(_), false, _) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "positive remaining-reader count exists without its slot",
            )),
            (Some(_), true, false) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "published slot exists without its memory registration",
            )),
            (Some(remaining), true, true) => Ok(Some(remaining)),
        }
    }

    pub(super) fn complete_clone(
        &mut self,
        key: &NodeBufferKey,
        consumer_name: &str,
    ) -> Result<(), PipelineError> {
        let Some(remaining) = self.remaining.get_mut(key) else {
            return Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "reader count disappeared before clone completion",
            ));
        };
        if *remaining <= 1 {
            return Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "clone completion did not have more than one remaining reader",
            ));
        }
        *remaining -= 1;
        Ok(())
    }

    pub(super) fn complete_last(
        &mut self,
        key: &NodeBufferKey,
        consumer_name: &str,
    ) -> Result<(), PipelineError> {
        match self.remaining.get(key).copied() {
            Some(1) => {
                self.remaining.remove(key);
                Ok(())
            }
            Some(remaining) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                &format!("last-reader completion still had {remaining} readers"),
            )),
            None => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "reader count disappeared before last-reader completion",
            )),
        }
    }

    pub(super) fn discard(&mut self, key: &NodeBufferKey) {
        self.remaining.remove(key);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }
}

/// Mutable per-walk and borrowed plan-time state passed to
/// [`dispatch_plan_node`].
///
/// Borrowed (immutable for the entire walk):
/// * `config`      — the YAML pipeline config (e.g. error strategy).
/// * `composition_bodies` — the bound composition bodies the dispatcher
///   re-enters; the only compile-artifact slice the runtime walk needs.
/// * `current_dag` — the DAG being walked. Composition body recursion will
///   later swap this in place to re-enter the dispatcher on a body's
///   mini-DAG without duplicating arm logic.
/// * `sink_configs` / `primary_output` — output sinks and the
///   declaration-order primary used as the fallback projection target.
/// * `stable` / `source_batch_arc` / `strategy` — pipeline-stable scalars
///   reused at every per-record dispatch site.
///
/// Owned (mutated across the walk):
/// * `walk_reclaim` — the walk reclaim set, owning the node-buffer slots:
///   `(Record, row_num)` queues threaded between arms.
/// * `source_records` — per-source live crossbeam `Receiver`s keyed by
///   Source node name. The Source dispatch arm drains its receiver
///   via `recv`; the paired sender lives on a `std::thread` ingest
///   worker that drives the format reader and pushes through a
///   `SourceIngestChannel`. The `$source.file` per-record stamp travels
///   on each record's engine-stamped column.
/// * `writers` — output writer registry consumed lazily as Output arms fire.
/// * `counters` / `dlq` — pipeline-wide accounting and the walk's
///   dead-letter output.
/// * `output_errors` — collected sink failures so siblings still attempt
///   their writes (DataFusion collection-pattern PR #14439).
/// * `ok_source_rows` — distinct source rows that have reached at least
///   one Output, backing the dual-counter `counters.ok_count` semantic.
/// * `records_emitted` — drives stage-metric reporting at end of walk.
/// * Cumulative timers (`transform_timer`, `route_timer`,
///   `projection_timer`, `write_timer`) — accumulated under match-arm
///   guards.
/// * `collector` — stage-metrics collector receiving per-arm timing.
pub(crate) struct ExecutorContext<'a> {
    /// Shared run authority; cloning it never starts another memory budget.
    pub(crate) writer_resources: clinker_format::preparation::WriterResources,
    /// Allocation admission borrows the run weakly, independently of writer staging.
    pub(crate) allocation_resources: clinker_record::owned_storage::AllocationResources,
    /// Builds the allocation view each activated body Source reads through,
    /// charged in that Source's name.
    pub(crate) allocation_attribution: crate::executor::preparation::AllocationAttribution,
    // Borrowed plan-time state.
    pub(crate) config: &'a PipelineConfig,
    /// Bound composition bodies the dispatcher re-enters at runtime. The
    /// runtime-retained slice of the former compile artifacts; resolved
    /// by `CompositionBodyId` via `composition_bodies.get(&id)`.
    pub(crate) composition_bodies: &'a CompositionBodies,
    pub(crate) sink_configs: &'a [SinkConfig],
    pub(crate) primary_output: &'a SinkConfig,
    pub(crate) stable: &'a StableEvalContext,
    /// Run-scoped non-blocking telemetry handle. Cloned only when enabled;
    /// `None` keeps dispatch on the zero-work signal path.
    pub(crate) telemetry_producer: Option<crate::telemetry::TelemetryProducer>,
    /// Counter shared by every physical writer opened for the Sink currently
    /// executing on the dispatcher thread. It is installed only for that
    /// Sink's work-unit scope and cleared before the next node dispatch.
    pub(crate) sink_byte_counter: Option<clinker_format::SharedByteCounter>,
    /// Backing storage for `$source.batch` — per-pipeline-run UUID v7
    /// (per-source attribution is sub-issue #54). Distinct from
    /// `pipeline.batch_id`.
    pub(crate) source_batch_arc: &'a Arc<str>,
    /// Per-source finalized record count, keyed by Source node name.
    /// `Some(n)` once the Source's reader has ended its stream — i.e. it
    /// read its whole input and we know the total. `None` while the source
    /// is still streaming.
    ///
    /// The `$source.count` evaluator reads this through
    /// [`Self::source_count_for`], which resolves the right per-source
    /// slot from a record's engine-stamped `$source.name`. Mid-stream
    /// reads resolve to `Value::Null` (defer-emit semantics — see
    /// `EvalContext.source_count` docs); finalized reads (terminal
    /// aggregate emits, commit-time deferred dispatch, post-recompute
    /// paths) resolve to the per-source total.
    pub(crate) source_count_per_source: HashMap<Arc<str>, Option<u64>>,
    /// Backing storage for `$source.ingestion_timestamp` — wall-clock
    /// time when the pipeline run began.
    pub(crate) source_ingestion_timestamp: chrono::NaiveDateTime,
    pub(crate) strategy: ErrorStrategy,
    /// One resolved policy shared with Source readers and the final report.
    pub(crate) run_policy: crate::executor::RunPolicy,

    // Owned mutable per-walk state.
    /// The walk's reclaimable state, shared with the walk frame the run
    /// installs on this thread, so a reclaim started from any governed
    /// allocation on the walk reaches it without `&mut` access to this
    /// context. It owns each open scope's node-buffer slots: the
    /// `(Record, row_num)` queues threaded between arms, each slot's
    /// `NodeBufferConsumer` registration (the id unregistered after the
    /// slot's final reader, and the handle partial discharges drive), and the
    /// producer-declared remaining readers. A composition body pushes its
    /// own slots as a frame above its caller's so equal local `NodeIndex`
    /// values never collide across scopes; arms see only the top frame.
    /// Borrowed in short scopes only, never across a governed
    /// allocation, a `reserve`, a channel wait or a call into another
    /// dispatch arm.
    pub(crate) walk_reclaim:
        std::rc::Rc<std::cell::RefCell<crate::pipeline::memory::walk::WalkReclaimSet>>,
    /// Immutable reader cardinality for each producer-owned slot in the
    /// current DAG scope. Built once in one edge pass, then consulted in O(1)
    /// at publication so wide multi-port fan-out does not rescan the graph per
    /// port. Body scopes replace it alongside the mutable slot ledger.
    pub(crate) planned_node_buffer_readers: PlannedNodeBufferReaders,
    /// Per-slot consumer registration for window-runtime arenas.
    /// `finalize_node_rooted_windows` registers an `ArenaConsumer` with
    /// the pipeline-scoped arbitrator after each arena builds and stores
    /// the returned `ConsumerId` plus a clone of the seeded
    /// `Arc<ConsumerHandle>`. Keyed by the window-runtime slot index —
    /// the same `idx` `WindowRuntimeRegistry::install` uses — so a re-
    /// build at the same slot replaces exactly one entry. Body-scope
    /// swaps replace this map alongside `window_runtime` body overlays
    /// so a body walk's slot-0 arena does not clobber the parent's
    /// slot-0 registration. Without this, window arenas contribute zero
    /// to `sum_consumer_usage`, so `Priority` / `LargestFirst` cannot
    /// see them and the RSS-vs-charged disagreement warning false-trips
    /// when a large arena is the only sizable in-memory state.
    pub(crate) window_arena_consumer_ids: HashMap<
        usize,
        (
            crate::pipeline::memory::ConsumerId,
            std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// Per-source live ingest channels keyed by Source node name. Each
    /// declared Source has one `std::thread` pushing records through a
    /// `SourceIngestChannel`; this map holds the paired `Receiver` the
    /// dispatch loop's Source arm drains via `recv`. Replaces the
    /// pre-drained `Vec<(Record, crate::executor::stream_event::SourceRowId)>` carrier: producers run
    /// concurrently with consumption, bounded by channel capacity so
    /// back-pressure flows end-to-end. A missing entry at the Source arm
    /// surfaces as a defense-in-depth Internal error.
    pub(crate) source_records: HashMap<String, crate::executor::source_stream::SourceReceiver>,
    /// Arbitrator registration for each declared Source's ingest-channel
    /// consumer, keyed by Source node name in lockstep with
    /// [`Self::source_records`]. Ownership follows the receiver: the arm
    /// that removes a source's receiver (the Source arm, a fused
    /// `Merge.interleave`, or a fused Transform) also releases this entry
    /// via [`Self::release_source_consumer`] when the stream ends,
    /// zeroing the mirrored queue charge and unregistering the wrapper so
    /// the drained channel stops counting toward `sum_consumer_usage`.
    /// Body-scope walks save/restore this map with `source_records`, install
    /// registrations for activated body Sources, and sweep every residual
    /// entry before joining that scope's ingest workers. Entries still present
    /// after the top-level walk (error unwind, interrupt before dispatch) are
    /// swept at top-scope teardown.
    pub(crate) source_consumers: HashMap<
        String,
        (
            crate::pipeline::memory::ConsumerId,
            std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// Sealed run-local capability owner for composition-body Sources.
    ///
    /// `None` is retained only by crate-internal legacy test seams that do not
    /// execute external body Sources. Production compiled-plan entry points
    /// install the matching controller before any source work begins.
    pub(crate) source_activation:
        Option<crate::executor::source_activation::SourceActivationController>,
    /// Top-level Source-node names whose receivers have been moved out of
    /// `source_records` by a downstream Merge.interleave or Transform fusion.
    /// The Source dispatch arm returns cleanly without consuming when its name
    /// is present and no seeded own slot exists — a composition body may use
    /// the same bare name for an input-port Source, and that body-local seed
    /// takes precedence without touching the top-level fused receiver. Empty
    /// for pipelines whose Merge predecessors are not all exclusively owned
    /// Sources, or whose Merge mode is concat (concat keeps today's
    /// declaration-order drain through the Source arms).
    pub(crate) fused_sources: HashSet<String>,

    /// Transforms whose sole upstream is a `PlanNode::Source` and that
    /// have taken ownership of the Source's crossbeam `Receiver` out of
    /// [`Self::source_records`].
    /// The Transform arm drives `recv` per record and runs CXL
    /// evaluation inline; the upstream Source's dispatch arm short-
    /// circuits via [`Self::fused_sources`] (the same set membership
    /// the Merge.interleave fusion relies on). Populated at executor
    /// entry by the same pre-pass that fills `fused_sources`. See
    /// https://github.com/rustpunk/clinker/issues/74 for the
    /// eligibility predicate and the windowed-Transform fallback.
    pub(crate) fused_transforms: HashSet<NodeIndex>,
    /// Pipeline-wide `$record.<key>` default seed: declared
    /// `declares: scope: record` defaults plus channel
    /// `record_vars:` overrides. Borrowed by the Source dispatch
    /// arm and applied per record via
    /// [`clinker_record::Record::seed_record_vars`] at canonicalize
    /// time. Empty when no record-scope variables are declared.
    pub(crate) record_var_seed: &'a indexmap::IndexMap<String, Value>,
    /// Source-scope variable defaults from
    /// `declares: scope: source` Transforms. Seeded into
    /// [`StableEvalContext::source_vars`] at first observation of
    /// each `(source, file)` Arc by the Source dispatch arm.
    pub(crate) declared_source_defaults: &'a indexmap::IndexMap<String, Value>,
    /// Per-channel source-scope variable overrides. Layered atop
    /// [`Self::declared_source_defaults`] when the Source arm seeds
    /// the per-`(source, file)` slot. Outer key is the source-node
    /// name; inner map is the channel's `$source.<key>` overrides
    /// for that source.
    pub(crate) channel_source_vars:
        &'a indexmap::IndexMap<String, indexmap::IndexMap<String, Value>>,
    /// Per-source idle-timeout durations derived from
    /// `SourceConfig.watermark.idle_timeout`. The Source dispatch
    /// arm uses `rx.recv_timeout` when its source name is present;
    /// absent entries fall back to blocking `rx.recv`.
    pub(crate) idle_timeouts: &'a HashMap<String, std::time::Duration>,
    /// Per-source set of `(file_arc)` slots whose source-scope vars
    /// have already been seeded into `stable.source_vars`. The
    /// Source dispatch arm consults this map per record; the first
    /// observation of a new file Arc grabs the stable context's
    /// write lock and seeds; subsequent records skip the lock. Outer
    /// key is the source-node name.
    pub(crate) source_vars_seeded_files: HashMap<String, HashSet<Arc<str>>>,
    pub(crate) writers: HashMap<String, Box<dyn Write + Send>>,
    /// Per-source-file writers for outputs marked `fan_out_per_source_file`
    /// in the plan. Outer key is the output name; inner key is the
    /// per-file `Arc<str>` (matching the path returned by
    /// [`source_file_path_of`] for records flowing through). The CLI
    /// populates this for outputs whose path templates reference
    /// `{source_file}` / `{source_path}` AND whose input is
    /// `FilePartitioned`. Empty map means no fan-out outputs in this run.
    pub(crate) fan_out_writers: HashMap<String, HashMap<Arc<str>, Box<dyn Write + Send>>>,
    /// Resolved base paths for fan-out writers. Required when the output also
    /// splits, because each per-source writer lazily opens its own segments.
    pub(crate) fan_out_paths: HashMap<String, HashMap<Arc<str>, String>>,
    /// Destination-local pending publication ledger shared by lazy split
    /// writers and the run owner.
    pub(crate) output_staging: crate::output::staging::OutputStagingRegistry,
    /// Body-scope `input:` reference table installed by the body
    /// executor before each body walk and cleared afterward. The
    /// Route dispatcher arm consults this map (when present) to
    /// resolve branch successors instead of walking `ctx.config.nodes`,
    /// which is top-level only and would not see body siblings.
    /// `None` at the top level — the existing config-walk path
    /// covers every top-level node.
    pub(crate) current_body_node_input_refs: Option<HashMap<String, Vec<String>>>,
    /// Call-site node names of the composition bodies the walk is currently
    /// inside, outermost first. Empty at the top level. Pushed and popped in
    /// lockstep with `window_runtime.active_stack` by both body-entry paths —
    /// the forward-pass body executor and the commit pass's re-entry.
    ///
    /// A body node's name is body-local and may legally repeat a name used at
    /// the top level or in a sibling body, so it does not identify a node on
    /// its own. This is the prefix that makes it identify one; see
    /// [`ExecutorContext::qualified_node_name`].
    pub(crate) composition_call_sites: Vec<String>,
    pub(crate) counters: PipelineCounters,
    /// Dead-letter output and counters of the walk; see [`DlqWalkState`].
    pub(crate) dlq: DlqWalkState<'a>,
    /// Per-source DLQ counters keyed by Source-node name. Incremented
    /// alongside `counters.dlq_count` at the [`push_dlq`] funnel so
    /// per-source `max_rate` thresholds can fire with attribution.
    pub(crate) dlq_per_source: HashMap<Arc<str>, u64>,
    /// Rows ingested so far per Source-node name — a running count seeded to
    /// zero at executor entry and advanced through
    /// [`advance_source_population`] as each row is accounted. It is the DLQ
    /// rate denominator, so it is read for decisions and must stay exact;
    /// nothing samples it from another thread.
    pub(crate) total_per_source: HashMap<Arc<str>, u64>,
    /// Rows accounted but not yet published to [`Self::progress`], flushed at
    /// chunk boundaries by [`publish_record_progress`]. Staging keeps one
    /// atomic per chunk off a per-record path that would otherwise pay one
    /// per row.
    pub(crate) records_pending_publish: u64,
    /// Live counters an out-of-thread observer samples, when the caller asked
    /// for one. Write-only from here: the executor publishes and never reads
    /// back, so a sampled value can never reach a decision.
    pub(crate) progress: Option<crate::progress::RunProgress>,
    /// What the run tells its observer about each step.
    pub(crate) steps: crate::executor::step_observer::StepReports,
    /// Decoded source attempts and their declared-type-error subset.
    pub(crate) type_error_population: TypeErrorPopulation,
    /// Ordered physical-file populations already applied. A covered attempt
    /// must name an entry in this set; reinserting a population is an invariant
    /// failure rather than double-counting its numerator and denominator.
    pub(crate) applied_attempt_populations:
        HashSet<crate::executor::source_stream::AttemptPopulationId>,
    /// Per-source forward-progress rollback cursor keyed by Source-node
    /// name. Advances at each clean exit from a forward operator via
    /// [`advance_cursor`]; consulted at every collateral-DLQ and
    /// aggregate-retract decision point to bound rewind to records from
    /// the failing source. Seeded empty — sources land in the map on
    /// their first cleanly-emitted record. Sibling of `dlq_per_source`
    /// and `total_per_source`; same source-keyed
    /// `HashMap<Arc<str>, u64>` shape.
    pub(crate) rollback_cursors: HashMap<Arc<str>, u64>,
    /// Per-Combine input-cursor snapshots captured at Combine fold
    /// entry. The outer key is the Combine node's `NodeIndex`; the
    /// inner map captures the `(source_name -> cursor)` pair for every
    /// source whose record participates in the fold. The snapshot is
    /// captured at fold start, cleared at every Combine exit (inline,
    /// IEJoin, Grace, SortMerge), and restored from at the
    /// recoverable-DLQ rewind path — driver and build sides are
    /// treated symmetrically. Setup-time
    /// `PipelineError::Internal { op: "combine" }` invariant violations
    /// still fail-fast and bypass the rewind path.
    pub(crate) combine_input_snapshots: HashMap<NodeIndex, HashMap<Arc<str>, u64>>,
    pub(crate) output_errors: Vec<PipelineError>,
    /// Per-Output `mapping:` resolution evidence, keyed by Sink node name and
    /// accumulated across every arm and every chunk. Drained once at the end of
    /// the run into the report's advisory findings.
    ///
    /// Run-scoped rather than arm-scoped because an Output's records can reach
    /// the projection from several arms and several chunks; only the union over
    /// the whole stream can distinguish a column no record carried (a typo) from
    /// one that some record carried (a sparse column in a heterogeneous stream).
    pub(crate) mapping_probes: BTreeMap<String, crate::projection::MappingProbe>,
    /// Per-Sink `truncation: warn` account, settled by every Sink writer as it
    /// drops and rendered once at the end of the run as W367 advisories. Shared
    /// with the streaming writer threads.
    pub(crate) truncation_ledger: crate::executor::truncation_report::TruncationLedger,
    pub(crate) ok_source_rows: crate::executor::source_rows::SourceRowSet,
    /// Successful writes keyed by both the source row and the stable terminal
    /// Sink node. This preserves fan-out evidence without changing
    /// `ok_count`, which remains deduplicated by `ok_source_rows`.
    pub(crate) ok_deliveries: crate::executor::source_rows::OutputDeliverySet,
    pub(crate) records_emitted: u64,
    pub(crate) transform_timer: stage_metrics::CumulativeTimer,
    pub(crate) route_timer: stage_metrics::CumulativeTimer,
    pub(crate) projection_timer: stage_metrics::CumulativeTimer,
    pub(crate) write_timer: stage_metrics::CumulativeTimer,
    pub(crate) collector: &'a mut stage_metrics::StageCollector,

    /// Composition-body recursion depth. Incremented inside
    /// `execute_composition_body` before recursing on the body's
    /// mini-DAG and decremented at every exit path. Initialized to
    /// 0 at top-level `execute_dag_branching`; never read by
    /// non-Composition arms. The Composition arm in
    /// `dispatch_plan_node` checks this against
    /// `MAX_COMPOSITION_DEPTH` before recursing and emits E112 on
    /// overflow.
    pub(crate) recursion_depth: u32,

    /// Run-scoped document-level DLQ state. `Some` iff at least one source
    /// declares `dlq_granularity: document` — the Output arm then drives a
    /// per-document buffer (flush clean / reject dirty at each
    /// `DocumentClose`, peak = concurrently-open documents, spillable under
    /// budget), and upstream Transform / Route failures mark the failing
    /// record's document here instead of pushing a per-record DLQ entry.
    /// `None` otherwise; every record streams through per-record DLQ
    /// semantics with zero overhead.
    ///
    /// The state lives in a cell of its own that the walk reclaim set also
    /// holds, so a reclaim pass can flush its held rows. Every borrow of it
    /// is one step of the state's own work, never held across a call into
    /// another dispatch arm or the dead-letter writer.
    ///
    /// Declared before [`Self::spill_root`]: its held log keeps a file open
    /// inside the spill directory, which must close before the directory is
    /// removed.
    pub(crate) document_dlq:
        Option<std::rc::Rc<std::cell::RefCell<crate::executor::document_dlq::DocumentDlqState>>>,

    /// Pipeline-scoped spill directory bundled with the OS advisory lock held on
    /// its `.lock` file. Allocated once at `execute_dag_branching` start; every
    /// spilling operator (grace hash, sort-merge join, sort buffer, hash
    /// aggregation) writes spill files inside it. Shared across composition body
    /// recursion — body executors do not allocate a fresh subdir.
    ///
    /// Primary cleanup is per-file `tempfile::TempPath` Drop; secondary sweep is
    /// this guard's Drop on panic unwinding or error-return, which closes the
    /// operator-level panic-leak hole observed in Spark (SPARK-3563, SPARK-24340)
    /// and DuckDB (issues 6420, 5878). The held lock marks the directory as owned
    /// by a live process so the next run's startup crash-purge reaps only spill
    /// dirs whose lock it can acquire.
    ///
    /// The `Arc` keeps the directory alive while any outstanding spill file path
    /// borrows it; this matters in error paths where the executor returns before
    /// every reader has been drained. [`SpillDir`]'s `Drop` releases the lock
    /// *before* the directory is removed — on Windows an open handle blocks the
    /// directory deletion, so the lock must close first. The clean-exit path drops
    /// this guard explicitly for deterministic teardown timing; the early-error
    /// returns and panic unwinds drop it implicitly with the rest of `ctx`. Both
    /// run the same lock-before-removal `Drop`, so the ordering holds on every
    /// path by construction rather than by a manual `drop` no error-return could
    /// be trusted to reach.
    ///
    /// A field that holds a file inside the directory is declared before this
    /// one. Fields drop in declaration order, so an early return or an unwind
    /// closes those files before the directory's removal, which an open file
    /// can block on Windows; the clean path drops them explicitly first.
    ///
    /// [`SpillDir`]: crate::executor::spill_purge::SpillDir
    pub(crate) spill_root: Arc<crate::executor::spill_purge::SpillDir>,
    /// Cached path into [`Self::spill_root`]. Sharing an
    /// `Arc<Path>` keeps every operator-side `to_path_buf()` call
    /// off the `SpillDir::path()` chain in hot paths and bypasses a
    /// lifetime acrobatic that would otherwise force every operator
    /// to thread the same lifetime as the borrowed plan-time refs.
    pub(crate) spill_root_path: Arc<std::path::Path>,

    /// Per-window arena+index registry. Slot `i` corresponds to
    /// `plan.indices_to_build[i]`; source-rooted slots populate at
    /// Phase-0 setup, node-rooted slots populate at their upstream
    /// operator's dispatch-arm exit through
    /// `finalize_node_rooted_windows`. Body executors push a fresh
    /// per-body vec onto `bodies` at recursion entry and pop it at
    /// exit; body runtimes are addressed by exact scope/window/root keys.
    /// Replaces the singleton `(arena, indices)` pair the
    /// source-only geometry shipped: the singleton silently broke
    /// when a window sat downstream of an aggregate because the
    /// aggregate emitted columns the source arena could not project.
    pub(crate) window_runtime: crate::executor::window_runtime::WindowRuntimeRegistry,

    /// Per-(source, file) event-time watermark bookkeeping. Populated
    /// at ingest from each `SourceConfig.watermark.column` declaration;
    /// keyed by `(source_name, $source.file Arc)` so glob/regex/paths
    /// sources keep per-file isolation matching the
    /// `fan_out_per_source_file` 1:1 source-file → sink invariant.
    /// Today's only consumer is the [`ExecutionReport`]; future time-
    /// windowed aggregates will read
    /// [`PerSourceWatermarks::min_across_sources`] at the
    /// window-close decision.
    ///
    /// [`ExecutionReport`]: crate::executor::ExecutionReport
    /// [`PerSourceWatermarks::min_across_sources`]:
    ///   crate::executor::watermark::PerSourceWatermarks::min_across_sources
    pub(crate) watermarks: crate::executor::watermark::PerSourceWatermarks,

    /// Pipeline-scoped memory budget shared across the source-rooted
    /// Phase-0 arena and every node-rooted arena materialized at an
    /// upstream operator's dispatch-arm exit. One declared
    /// `mem_limit` envelopes the whole pipeline; per-arena charges
    /// accumulate against this budget so a relaxed pipeline cannot
    /// multiply its declared limit across N upstream operators by
    /// accident.
    /// Held as `Arc<MemoryArbitrator>` so the same instance is the
    /// single seat for every Combine dispatch arm, every per-operator
    /// `MemoryConsumer`, and any Rayon worker the kernel hands off to.
    /// One declared `mem_limit` cannot be multiplied across arms when
    /// every arm clones a handle to the same arbitrator instead of
    /// constructing its own.
    pub(crate) memory_budget: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,

    /// Per-correlation-group buffer holding deferred output writes
    /// and per-record error events. `Some` iff the plan carries a
    /// [`PlanNode::CorrelationCommit`] terminal — that node walks the
    /// map at end-of-DAG to flush clean groups to writers and DLQ
    /// dirty groups uniformly across all output sinks. `None`
    /// otherwise; Output writes go straight to the FormatWriter.
    pub(crate) correlation_buffers: Option<HashMap<Vec<GroupByKey>, CorrelationGroupBuffer>>,

    /// Cap on per-group record count; mirrors
    /// `error_handling.max_group_buffer`. Zero when correlation
    /// buffering is disabled. Read by the Output arm before admitting
    /// a record into the buffer to detect overflow at admission time.
    pub(crate) correlation_max_group_buffer: u64,

    /// Per-aggregate retained state for nodes whose `group_by` omits a
    /// correlation-key field. Populated by the Aggregate dispatch arm
    /// BEFORE finalize on those aggregates; drained by the
    /// orchestrator's recompute-aggregates phase. Empty for pipelines
    /// whose every aggregate has `group_by ⊇ correlation_key`, so the
    /// strict commit path observes zero overhead.
    pub(crate) relaxed_aggregator_states: HashMap<NodeIndex, RetainedAggregatorState>,

    /// Per-aggregate-node degraded set: aggregates whose retract path
    /// failed (e.g. spilled state) and that the flush phase must roll
    /// back wholesale via strict-collateral DLQ. Empty for strict
    /// pipelines.
    pub(crate) relaxed_aggregator_degrade: Vec<NodeIndex>,

    /// Tracks which commit-step path the orchestrator selected. Read by
    /// the zero-overhead-on-strict-pipeline test so the assertion
    /// proves the short-circuit is taken on every strict workload.
    pub(crate) commit_step_path: CommitStepPath,

    /// Rows parked on every edge that crosses into a deferred-region member
    /// (typically a Combine's build-side input), from the producer's emit
    /// until the commit, keyed by `(active body, EdgeIndex)` because
    /// top-level and body graphs keep disjoint EdgeIndex namespaces.
    ///
    /// Bounded by its charge: each edge's resident rows are charged to the
    /// run's ledger through a consumer registered under the producer, and
    /// spill when a reclaim elects the edge or its own park falls short.
    /// Every retraction iteration of the commit reads them again; they are
    /// released when the commit returns, or at the end of a walk that never
    /// reached it. In its own cell, so a park growing its charge can let a
    /// reclaim spill the store's other edges.
    pub(crate) parked_generations:
        std::rc::Rc<std::cell::RefCell<crate::executor::parked_generations::ParkedGenerations>>,

    /// Inverts the meaning of the per-operator deferred-region guard at
    /// the top of `dispatch_plan_node`. `false` (forward pass) makes
    /// every deferred-region member short-circuit so the producer's
    /// emit can be parked for commit-time replay. `true` (commit-time
    /// deferred dispatch) lifts the short-circuit so the same operator
    /// arms run on the post-recompute aggregate emits the deferred
    /// dispatcher seeds into the producer's `node_buffers` slot. The
    /// flag is owned by the deferred dispatcher (set on entry, cleared
    /// on exit) and never touched anywhere else; the single dispatcher
    /// design — one set of operator arms, two pass modes — is the whole
    /// architectural value of the deferred-region landing.
    pub(crate) in_deferred_dispatch: bool,

    /// Signal state for transforms the cascading-retraction loop dispatches
    /// more than once, keyed by the exported logical node identity
    /// [`Self::qualified_node_name`] builds — the same identity the span
    /// carries, so two call sites of one composition body keep their state
    /// apart.
    ///
    /// A converge re-runs each deferred-region member once per iteration and
    /// keeps only the converged result, so those passes are one execution of
    /// the transform and have to report as one. An entry is taken out at the
    /// start of a pass and put back at its end; the orchestrator closes
    /// whatever remains once the loop stops, and whatever a loop that left by
    /// an error, a signal, or a panic did not close is reported as an
    /// interrupted execution rather than discarded.
    pub(crate) transform_signal_carry: crate::log_dispatch::ParkedTransformSignals,
    /// Parked lifecycle observations for intermediate operators dispatched
    /// inside a deferred region, keyed by `(OperatorKind, qualified_node_name)`.
    /// Mirrors [`Self::transform_signal_carry`]: closed once when the
    /// cascading-retraction loop converges, or reported as interrupted on drop.
    pub(crate) operator_signal_carry: crate::telemetry::ParkedOperatorSignals,

    /// Streaming-hop senders keyed by the producer's `NodeIndex`: one per
    /// edge the compiled plan certified as streaming, installed at executor
    /// entry for a streaming Sink's writer thread, or by a streaming
    /// Aggregate or Combine arm for its consumer thread. The producer's arm
    /// takes its sender and streams each event through the bounded channel
    /// instead of admitting a node buffer. Dropping a sender does not end the
    /// consumer's input: only the hop's End does, sent by the hop's driver
    /// once the producer's dispatch returned `Ok`. Empty for pipelines with
    /// no streaming edge. See
    /// https://github.com/rustpunk/clinker/issues/72.
    pub(crate) streaming_output_senders: HashMap<NodeIndex, crate::executor::stream_hop::HopSender>,
    /// How each streaming consumer stopped, recorded only for an in-process
    /// test that asks for it; production records nothing.
    pub(crate) hop_ends: crate::executor::stream_hop::HopEndLog,
    /// The end of each streaming Sink's hop, keyed by the Sink's producer,
    /// held until that producer's top-level turn returns `Ok`; the walk loop
    /// then sends End. Ends left here when the walk stops are released before
    /// the writer threads are joined.
    pub(crate) streaming_sink_ends: HashMap<NodeIndex, crate::executor::stream_hop::SinkHopEnd>,
    /// Per-streaming-producer-slot arbitrator registration. One
    /// `NodeBufferConsumer` is registered per logical streaming slot at
    /// executor entry (keyed by the producer's `NodeIndex`); its shared
    /// [`crate::pipeline::memory::ConsumerHandle`] is the per-batch charge
    /// counter the producer arm `add_bytes` into on flush and the writer
    /// thread `sub_bytes` out of on drain. Exactly one wrapper per slot so
    /// `sum_consumer_usage` never double-counts a streaming stage. The
    /// `ConsumerId` is unregistered at the end-of-DAG writer join, after
    /// the writer's discharge has completed. Empty for pipelines with no
    /// streaming chain.
    pub(crate) streaming_charge_consumers: HashMap<
        NodeIndex,
        (
            crate::pipeline::memory::ConsumerId,
            std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// `Output` `NodeIndex`es whose writes are streamed by a task
    /// spawned at executor entry. The `Output` dispatch arm short-
    /// circuits at the top when its index is in this set — the writer
    /// has already been moved into the streaming task and there is no
    /// buffered batch to drain. Empty when no streaming chain
    /// qualified.
    pub(crate) streaming_sink_nodes: HashSet<NodeIndex>,

    /// `producer → Aggregate` edges whose ingest streams. Keyed by the
    /// producer's `NodeIndex`, valued by the consuming `Aggregate`'s
    /// `NodeIndex`. Computed once at executor entry from the plan's fusion
    /// analysis ([`certify_streaming_edge`] with an `Aggregation`
    /// consumer).
    ///
    /// The producer's own topo turn is short-circuited (the dispatcher
    /// skips a node whose index is a key here): the producer instead runs
    /// inside the consuming Aggregate's dispatch turn, on the main thread,
    /// streaming each batch into a bounded channel while a scoped thread
    /// drives `add_record` off the receiver. Running the producer inside
    /// the consumer's turn is what keeps the bounded `send` from
    /// dead-locking — the drain side is live before the producer's first
    /// flush, and back-pressure flows Aggregate-ingest → producer →
    /// Source. Empty for pipelines with no streaming-ingest Aggregate.
    pub(crate) streaming_aggregate_ingest_edges: HashMap<NodeIndex, NodeIndex>,

    /// `driver-producer → Combine` edges whose probe-side ingest streams.
    /// Keyed by the driver (probe-side) producer's `NodeIndex`, valued by
    /// the consuming `Combine`'s `NodeIndex`. Computed once at executor
    /// entry from the plan's fusion analysis
    /// ([`certify_streaming_edge`] with a `Combine` consumer, resolving
    /// the driver via the plan-stamped `driving_upstream` index).
    ///
    /// The driver producer's own topo turn is short-circuited (the
    /// dispatcher skips a node whose index is a key here): it instead runs
    /// inside the consuming Combine's dispatch turn, on the main thread,
    /// streaming each batch into a bounded channel while the probe consumer
    /// drains it on its own thread. The build side is fully materialized
    /// into the hash table on the main thread *before* the driver producer
    /// is redispatched, so the probe never reads an incomplete table and
    /// the bounded `send` cannot deadlock — the probe consumer is live
    /// before the driver's first flush, and back-pressure flows probe →
    /// driver → Source. Empty for pipelines with no streaming-probe
    /// Combine.
    pub(crate) streaming_combine_probe_edges: HashMap<NodeIndex, NodeIndex>,
    /// The streaming Sinks' writer threads not yet joined, in the order
    /// their specs were built. The walk joins a Sink's thread at the end of
    /// its producer's top-level turn and folds its counters, timers and
    /// errors back into this context; a Sink whose producer never had that
    /// turn (the walk failed or was cancelled first) is joined at teardown.
    pub(crate) streaming_output_tasks: Vec<crate::executor::StreamingSinkThread>,

    /// The run's Rayon pool for the parallel sections of the CPU-bound
    /// kernels (sort, grace-hash, IEJoin, sort-merge). Sized off the run's
    /// thread budget. A kernel runs on the walk and wraps only its pure
    /// parallel blocks (per-record key extraction, the comparator sort) in
    /// `pool.install(...)`, so its budget checks and spills never run on a
    /// pool worker; its output order does not depend on pool scheduling.
    pub(crate) kernel_pool: Arc<rayon::ThreadPool>,

    /// Per-run shutdown handle, cloned from `PipelineRunParams`. The
    /// operator loops poll it at chunk boundaries via
    /// [`Self::check_shutdown`]; `None` disables shutdown signaling.
    pub(crate) shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,

    /// Per-run stop flag tripped on downstream step failure so upstream
    /// readers and producers stop reading promptly without mutating
    /// [`Self::shutdown_token`].
    pub(crate) failure_stop: crate::pipeline::shutdown::FailureStop,

    /// Set when a chunk-boundary shutdown poll tripped and the run
    /// unwound early. Surfaced through the report so the CLI can return
    /// the interrupted exit code.
    pub(crate) interrupted: bool,

    /// Resolved per-batch event count for the streaming inter-stage
    /// handoff, from `pipeline.batch_size` (or
    /// [`crate::executor::batch_handoff::DEFAULT_BATCH_SIZE`] when
    /// omitted). A per-Transform `batch_size` override takes precedence
    /// for that one stage via [`Self::batch_size_for`]. Read by the fused
    /// streaming arms to size their [`crate::executor::batch_handoff::EventBatcher`].
    pub(crate) batch_size: usize,

    /// Spill-file compression policy from the workspace `[storage.spill]
    /// compress` knob. Resolved per blocking operator against the slot's
    /// schema width and [`Self::batch_size`] at each spill site, so `auto`
    /// can skip LZ4 on narrow/short batches where the per-frame fixed cost
    /// outweighs the savings. See [`clinker_plan::config::CompressMode`].
    pub(crate) spill_compress: clinker_plan::config::CompressMode,

    /// Exec-time statistics accumulator (Plane B of the statistics
    /// catalog). Operators fold finalized sketch results in at drain — the
    /// grace-hash join routes its merged per-partition distinct-count
    /// estimate here at completion, and a Source records its exact row
    /// count when its stream ends. Seeded from the plan-time
    /// catalog's Plane A row counts at executor entry so a downstream node
    /// reading this map sees both the metadata-derived estimates and any
    /// exec-measured figures that have superseded them. Behind a `Mutex`
    /// so Rayon-parallel kernel work can record into one shared seat.
    pub(crate) runtime_statistics:
        Arc<std::sync::Mutex<clinker_plan::plan::statistics::StatisticsCatalog>>,
}

/// Which commit-step body the orchestrator selected for the current
/// pipeline. `FastPath` short-circuits to the strict body and is the
/// only path strict pipelines ever touch; `ThreePhase` runs the
/// detect → recompute → deferred-dispatch loop followed by a single
/// flush. Surfaced on `ExecutorContext` so the
/// zero-overhead-invariant test can assert the FastPath branch fires
/// on every strict workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitStepPath {
    /// Default at executor start. Indicates the commit step has not
    /// yet selected its path (a no-correlation-buffer pipeline never
    /// fires the orchestrator and stays in this state).
    NotSelected,
    /// Strict pipeline (no relaxed-CK aggregate); orchestrator routed
    /// straight to the existing two-phase commit body.
    FastPath,
    /// Relaxed pipeline (at least one aggregate whose `group_by`
    /// omits a correlation-key field); orchestrator ran the
    /// cascading-retraction loop.
    ThreePhase,
}

/// Per-aggregate state retained from the Aggregate dispatch arm so the
/// orchestrator's recompute-aggregates phase can call `retract_row` +
/// `finalize_in_place`. Populated only on relaxed-CK aggregates;
/// strict pipelines never instantiate this struct.
///
/// The aggregator was built kept for retraction
/// ([`crate::aggregation::HashAggregator::keep_for_retraction`]): it ranks by
/// 0 and is not in the walk reclaim set, so no reclaim pass or
/// soft-threshold poll spills it while it is held here. A spilled table
/// would fail the next `retract_row` and send the Aggregate to the degrade
/// path, which loses its groups (#1288).
pub(crate) struct RetainedAggregatorState {
    pub(crate) aggregator: Box<crate::aggregation::HashAggregator>,
    /// Arbitrator registration for this aggregator's memory consumer.
    /// The aggregator survives past forward-pass finalize so the commit
    /// phase can retract and re-finalize against it, so its bytes stay
    /// live in `sum_consumer_usage` for that whole window. Held here so
    /// the consumer is unregistered exactly when the aggregator is
    /// dropped — at degrade, where the state is discarded mid-run —
    /// keeping the registry aligned with what is actually live.
    pub(crate) consumer_id: crate::pipeline::memory::ConsumerId,
}

/// The `mapping:` probe for one Output, created on first use and sized from
/// that Output's block.
///
/// Takes the map rather than the whole [`ExecutorContext`] so a per-record
/// projection can hold the probe alongside a disjoint borrow of another
/// context field — the correlation buffers, the writer registry, the
/// projection timer. Looks up before inserting so the steady-state path
/// allocates nothing: `entry()` would build the owned key on every record.
pub(crate) fn mapping_probe<'p>(
    probes: &'p mut BTreeMap<String, crate::projection::MappingProbe>,
    output_name: &str,
    out_cfg: &clinker_plan::config::SinkConfig,
) -> &'p mut crate::projection::MappingProbe {
    if !probes.contains_key(output_name) {
        probes.insert(
            output_name.to_string(),
            crate::projection::MappingProbe::for_config(out_cfg),
        );
    }
    probes
        .get_mut(output_name)
        .expect("inserted above when absent")
}

impl<'a> ExecutorContext<'a> {
    /// Fold a probe accumulated off the dispatcher's thread into the run's.
    pub(crate) fn merge_mapping_probe(
        &mut self,
        output_name: &str,
        out_cfg: &clinker_plan::config::SinkConfig,
        probe: &crate::projection::MappingProbe,
    ) {
        if out_cfg.mapping.is_some() {
            mapping_probe(&mut self.mapping_probes, output_name, out_cfg).merge(probe);
        }
    }

    /// Poll the run's shutdown flag at an operator chunk boundary. When
    /// the token has tripped (SIGINT/SIGTERM, or a programmatic
    /// request), record the interruption and return
    /// [`PipelineError::Interrupted`] so the dispatch unwinds back to
    /// the join surface, which drops senders and joins worker threads
    /// before the run exits — a graceful run → drain → exit, never an
    /// abort mid-write. Cheap (one relaxed atomic load) when no token is
    /// installed or the flag is clear.
    pub(crate) fn check_shutdown(&mut self) -> Result<(), PipelineError> {
        if self
            .shutdown_token
            .as_ref()
            .is_some_and(|t| t.is_requested())
        {
            self.interrupted = true;
            return Err(PipelineError::Interrupted);
        }
        Ok(())
    }

    /// Resolve `$source.count` by explicit source name. Used by
    /// finalize sites that don't have a per-record source attribution
    /// — they pass [`MERGED_SOURCE_NAME`], whose slot is stamped with
    /// the pipeline-wide total once every per-source slot is `Some`.
    pub(crate) fn source_count_by_name(&self, name: &Arc<str>) -> Option<u64> {
        self.source_count_per_source.get(name).copied().flatten()
    }

    /// Name `name` the way an operator reading telemetry has to see it: bare at
    /// the top level, and prefixed with the composition call sites it sits
    /// under — `enrich_eu.normalize` — inside a body.
    ///
    /// One pipeline can invoke the same composition at several call sites, and
    /// every one of them runs the same body node names through the same
    /// producer. Exported bare, the span closed for `normalize` under
    /// `enrich_eu` and the one closed under `enrich_us` are one indistinguishable
    /// name, and a body name may also collide with an unrelated top-level node's.
    /// `<call site>.<node>` is the spelling the lineage events already use for
    /// the same reason, so the two subsystems name a body node alike.
    pub(crate) fn qualified_node_name<'name>(&self, name: &'name str) -> Cow<'name, str> {
        if self.composition_call_sites.is_empty() {
            Cow::Borrowed(name)
        } else {
            let mut qualified = String::new();
            for call_site in &self.composition_call_sites {
                qualified.push_str(call_site);
                qualified.push('.');
            }
            qualified.push_str(name);
            Cow::Owned(qualified)
        }
    }

    /// Begin an operator lifecycle observation using [`Self::qualified_node_name`].
    /// Inside a deferred-dispatch pass, resumes any parked carry so retraction
    /// iterations emit one `*Started` metric and one closed span.
    pub(crate) fn start_operator_signal(
        &mut self,
        kind: crate::telemetry::OperatorKind,
        name: &str,
    ) -> Option<crate::telemetry::OperatorSignal> {
        let producer = self.telemetry_producer.clone()?;
        let logical_node = self.qualified_node_name(name).into_owned();
        let signal = if self.in_deferred_dispatch {
            let carry = self.operator_signal_carry.take(kind, &logical_node);
            crate::telemetry::OperatorSignal::deferred(producer, kind, logical_node, carry)
        } else {
            crate::telemetry::OperatorSignal::new(producer, kind, logical_node)
        };
        Some(signal)
    }

    /// Close an operator lifecycle observation, or park it for convergence
    /// when `self.in_deferred_dispatch` is active and the pass succeeded.
    pub(crate) fn finish_operator_signal(
        &mut self,
        signal: Option<crate::telemetry::OperatorSignal>,
        result: &Result<u64, PipelineError>,
    ) {
        let Some(signal) = signal else {
            return;
        };
        match result {
            Ok(records_out) if self.in_deferred_dispatch => {
                self.operator_signal_carry
                    .park(signal.into_carry(*records_out));
            }
            Ok(records_out) => signal.complete(*records_out),
            Err(error) if crate::executor::preparation::is_explicit_cancellation(error) => {
                signal.interrupt();
            }
            Err(_) => signal.fail(),
        }
    }

    /// True when the Transform at `node_idx` should run via the
    /// fused streaming arm. Composition bodies share `NodeIndex`
    /// numeric space with the top-level plan, so the membership check
    /// is gated by `current_body_node_input_refs.is_none()` —
    /// `fused_transforms` was populated against the top-level plan
    /// only.
    pub(crate) fn should_fuse_transform(&self, node_idx: NodeIndex) -> bool {
        self.current_body_node_input_refs.is_none() && self.fused_transforms.contains(&node_idx)
    }

    /// True when the Source `name` is read inside the turn of the one step
    /// that reads it, so its own turn does nothing.
    pub(crate) fn source_is_read_by_its_reader(&self, name: &str) -> bool {
        self.fused_sources.contains(name)
    }

    /// True when the turn of `node_idx` does nothing now: the commit pass runs
    /// the step, or the step it streams into runs it inside its own turn. The
    /// streaming edges are keyed by top-level index, which a body's can equal.
    pub(crate) fn runs_outside_its_turn(
        &self,
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
    ) -> bool {
        (!self.in_deferred_dispatch && current_dag.is_deferred_consumer(node_idx))
            || (self.current_body_node_input_refs.is_none()
                && (self
                    .streaming_aggregate_ingest_edges
                    .contains_key(&node_idx)
                    || self.streaming_combine_probe_edges.contains_key(&node_idx)))
    }

    /// Take the streaming-Output sender installed under `node_idx`, but
    /// only for a top-level producer. Returns `None` inside a composition
    /// body even when the index happens to match.
    ///
    /// A composition body has no streaming arm by construction: its
    /// terminal is an output *port* harvested back into the parent's
    /// `node_buffers[composition_idx]` (and, for a body whose terminal
    /// aliases a relaxed-CK aggregate, re-emitted by the commit pass), not
    /// a sink `Output` with its own writer thread. The streaming substrate
    /// only ever targets a terminal `Output` writer thread, so there is no
    /// body sender to install — `streaming_output_senders` is computed
    /// over the top-level plan's `Output` nodes alone. Bodies nonetheless
    /// share the `NodeIndex` numeric space with the top-level plan and run
    /// on the same `ExecutorContext`, so a body operator whose index
    /// collides with a top-level Output's producer could otherwise steal
    /// that top-level sender; gating on
    /// `current_body_node_input_refs.is_none()` forecloses that collision.
    pub(crate) fn take_streaming_sender(
        &mut self,
        node_idx: NodeIndex,
    ) -> Option<crate::executor::stream_hop::HopSender> {
        if self.current_body_node_input_refs.is_some() {
            return None;
        }
        self.streaming_output_senders.remove(&node_idx)
    }

    /// Install a bounded streaming-ingest channel for the producer at
    /// `producer_idx`: register a per-edge `NodeBufferConsumer` charge
    /// consumer, key the sender by the producer index so its dispatch arm
    /// streams into the channel via the shared `take_streaming_sender`
    /// path, and return the receiver, the charge handle, and the charge
    /// consumer's id for later unregistration. A charge consumer that cannot
    /// be registered is an internal error and installs nothing.
    ///
    /// Shared by the streaming-ingest consumers (Aggregate ingest, Combine
    /// probe): both move a producer's emit onto a back-pressured channel a
    /// consumer thread drains. The 256-event bound mirrors the Source
    /// ingest channel so back-pressure paces both ends, and the per-batch
    /// `add_bytes` the producer charges on flush is netted to zero by the
    /// consumer's per-record `sub_bytes` discharge. The charge consumer is
    /// registered under `producer_name`, the name the producer's streaming
    /// spill is recorded under, as the rows buffered for `reader_name`.
    pub(crate) fn install_streaming_ingest_channel(
        &mut self,
        producer_idx: NodeIndex,
        producer_name: &str,
        reader_name: &str,
    ) -> Result<crate::executor::stream_hop::StreamingIngestHop, PipelineError> {
        let (tx, rx) = crate::executor::stream_hop::hop_channel();
        let charge_handle = crate::pipeline::memory::ConsumerHandle::new();
        let charge_consumer_id = self.memory_budget.register_node_consumer(
            Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
                charge_handle.clone(),
            )),
            charge_handle.clone(),
            clinker_plan::runtime_error::ConsumerLabel {
                node: producer_name.to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::BufferedRows {
                    from: producer_name.to_string(),
                    to: clinker_plan::runtime_error::NonEmptyReaders::one(reader_name.to_string()),
                },
            },
        )?;
        let end = crate::executor::stream_hop::HopEnd::new(tx.clone());
        self.streaming_output_senders.insert(producer_idx, tx);
        self.streaming_charge_consumers
            .insert(producer_idx, (charge_consumer_id, charge_handle.clone()));
        Ok(crate::executor::stream_hop::StreamingIngestHop {
            rx,
            end,
            charge_handle,
            charge_consumer_id,
        })
    }

    /// Build the [`crate::executor::batch_handoff::StreamingChargeHandle`]
    /// for the streaming producer slot at `node_idx`, if one was
    /// registered at executor entry.
    ///
    /// The slot's `NodeBufferConsumer` wrapper and its shared
    /// `ConsumerHandle` are installed once per streaming spec; this clones
    /// the handle into a charge handle the producer arm drives per flushed
    /// batch. `spill_allowed` is computed by the caller via
    /// [`node_buffer_spill_allowed`], keeping the streaming and materialized
    /// spill classifications on the same compiled-plan boundary.
    pub(crate) fn streaming_charge_handle(
        &self,
        node_idx: NodeIndex,
        node_name: &str,
        spill_allowed: bool,
    ) -> Option<crate::executor::batch_handoff::StreamingChargeHandle> {
        let (_id, handle) = self.streaming_charge_consumers.get(&node_idx)?;
        Some(crate::executor::batch_handoff::StreamingChargeHandle::new(
            std::sync::Arc::clone(handle),
            std::sync::Arc::clone(&self.memory_budget),
            std::sync::Arc::clone(&self.spill_root_path),
            node_name.to_string(),
            spill_allowed,
            self.spill_compress,
            self.batch_size,
            self.allocation_resources.clone(),
            self.failure_stop.clone(),
        ))
    }

    /// Take the streaming hop installed for the producer at `node_idx`, with
    /// the charge handle its batches cross, if the compiled plan certified
    /// one and the producer runs at the top level. Its spill classification
    /// is the slot's [`node_buffer_spill_allowed`].
    ///
    /// A sender with no streaming charge consumer registered for it is
    /// [`PipelineError::Internal`] naming `node_name`: both are installed
    /// together, so the pair cannot be split outside an engine defect.
    pub(crate) fn take_streaming_hop(
        &mut self,
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node_name: &str,
    ) -> Result<
        Option<(
            crate::executor::stream_hop::HopSender,
            crate::executor::batch_handoff::StreamingChargeHandle,
        )>,
        PipelineError,
    > {
        let sender = self.take_streaming_sender(node_idx);
        let charge = sender.as_ref().and_then(|_| {
            let spill_allowed = node_buffer_spill_allowed(current_dag, node_idx);
            self.streaming_charge_handle(node_idx, node_name, spill_allowed)
        });
        pair_streaming_hop(sender, charge, node_name)
    }

    /// Resolve the streaming-handoff batch size for the Transform named
    /// `transform_name`: its per-Transform `batch_size` override when
    /// present, otherwise the pipeline-resolved [`Self::batch_size`].
    /// Both have been validated `>= 1` at config time, so the returned
    /// value is always a usable flush threshold.
    pub(crate) fn batch_size_for(&self, transform_name: &str) -> usize {
        self.config
            .nodes
            .iter()
            .find_map(|spanned| match &spanned.value {
                clinker_plan::config::PipelineNode::Transform { header, config }
                    if header.name == transform_name =>
                {
                    config.batch_size
                }
                _ => None,
            })
            .unwrap_or(self.batch_size)
    }

    /// Stamp the per-source finalized count for `source_name` and, if
    /// every per-source slot is now populated, derive and stamp the
    /// pipeline-wide total under [`MERGED_SOURCE_NAME`]. Called by the
    /// Source dispatch arm (and the Merge.interleave fusion arm) when
    /// a source's reader ends its stream.
    pub(crate) fn finalize_source_count(&mut self, source_name: &Arc<str>, count: u64) {
        // Flush the drain's last partial chunk. Without this the tail of every
        // source — up to 1023 rows — would reach the observer only if some
        // later source happened to cross a boundary, and the final published
        // count of a short run would sit at zero.
        let staged = std::mem::take(&mut self.records_pending_publish);
        if let Some(progress) = &self.progress {
            progress.advance_records(staged);
        }
        self.source_count_per_source
            .insert(Arc::clone(source_name), Some(count));
        crate::executor::step_observer::source_ended(self, source_name);
        // Plane B: the exact post-read row count supersedes the Plane A
        // byte-derived estimate for this source in the statistics catalog,
        // so a downstream node sizing against it works off the measured
        // figure once the source has drained.
        if let Ok(mut catalog) = self.runtime_statistics.lock() {
            catalog.record_row_count(Arc::clone(source_name), count);
        }
        // Pre-seeded slots track every declared source. When none
        // remain `None` (excluding the MERGED slot itself, which we
        // are about to write), compute the cross-source total.
        let merged_key: &Arc<str> = &MERGED_SOURCE_NAME;
        let all_closed = self
            .source_count_per_source
            .iter()
            .filter(|(k, _)| !Arc::ptr_eq(k, merged_key))
            .all(|(_, v)| v.is_some());
        if all_closed {
            let total: u64 = self
                .source_count_per_source
                .iter()
                .filter(|(k, _)| !Arc::ptr_eq(k, merged_key))
                .map(|(_, v)| v.unwrap_or(0))
                .sum();
            self.source_count_per_source
                .insert(Arc::clone(merged_key), Some(total));
        }
    }

    /// Release the arbitrator registration for `source_name`'s ingest
    /// channel once its reader has ended its stream. Every queued attempt
    /// released its own charge when it left the channel, but an ordered
    /// Source's barrier never zeroes the figure it last charged to the shared
    /// handle, so without this release that figure stays in the run's
    /// charged total — memory that has already moved downstream keeps
    /// influencing spill victim selection and abort checks. Call only after
    /// the walk took the stream's `Ended`: the reader sends it after it has
    /// dropped its channel and released everything else it held in the
    /// Source's name, so zeroing cannot race a concurrent charge. The `remove`
    /// makes the release single-shot; a repeat call for the same source is a
    /// no-op.
    pub(crate) fn release_source_consumer(&mut self, source_name: &str) {
        if let Some((id, handle)) = self.source_consumers.remove(source_name) {
            #[cfg(any(test, feature = "test-utils"))]
            self.memory_budget.note_source_drain(source_name, id);
            // Resume before unregister: a prior arbitration round may have
            // paused this source's ingest thread, and once the wrapper leaves
            // the registry nothing else can unpark it — the thread would sit
            // parked forever and the ingest-thread join would hang. Clearing
            // the active flag keeps the handle tidy for any late reader.
            handle.resume();
            handle.clear_active();
            handle.set_bytes(0);
            self.memory_budget.unregister_consumer(id);
        }
    }

    /// Resume-on-entry + active-exemption for a source the walk is about to
    /// drain. Marks the source's ingest handle active — the resume
    /// controller's pause step skips an active consumer — and resumes it in
    /// case a prior arbitration round paused it before its drain turn.
    ///
    /// Together these make a paused source unable to stall the single-threaded
    /// walk: when the walk reaches a source's drain arm it unparks the ingest
    /// thread here and keeps it exempt for the whole drain, so the `recv()` /
    /// `select()` it then blocks on is always fed. No-op for a source with no
    /// registered handle (already released, or a body-port seed source).
    pub(crate) fn activate_source_for_drain(&self, source_name: &str) {
        if let Some((_, handle)) = self.source_consumers.get(source_name) {
            // If a prior round paused this source under genuine pressure,
            // shed reclaimable downstream state before resuming it, so the
            // resumed producer does not immediately re-trip the soft limit.
            // The shedding is one reclaim round (the walk spills its own
            // state, ranked by what each spill frees), aimed at how far the
            // larger of process memory and the charged total sits above the
            // soft limit: until a Source can wait for memory, this eager
            // spill is what leaves it room to resume into. Overshoot
            // reduction only — liveness does not depend on it, so an
            // over-target of 0 (no current pressure) is a no-op.
            if handle.is_paused() {
                let over = self
                    .memory_budget
                    .current_pressure()
                    .saturating_sub(self.memory_budget.soft_limit());
                self.memory_budget.spill_reclaimable(over);
            }
            handle.set_active();
            handle.resume();
        }
    }

    /// Build the per-record [`EvalContext`] view from a record's
    /// engine-stamped `source_file` / `source_name` and its envelope
    /// `doc_ctx`, at `row_num`. The single construction point for every
    /// record-driven dispatch arm (Transform, Route, hash probe,
    /// per-record aggregate add). The returned view borrows only the
    /// caller's argument references plus the context's `'a`-lifetime
    /// stable / batch handles — it does NOT hold a `&self` borrow, so the
    /// caller may mutate other `ExecutorContext` fields (timers, counters,
    /// cursors) while the view is live.
    pub(crate) fn eval_ctx_for_record<'r>(
        &self,
        source_file: &'r Arc<str>,
        source_name: &'r Arc<str>,
        row_num: crate::executor::stream_event::SourceRowId,
        doc_ctx: &'r SharedStorage<clinker_record::DocumentContext>,
    ) -> EvalContext<'r>
    where
        'a: 'r,
    {
        EvalContext {
            stable: self.stable,
            source_file,
            source_row: row_num.ordinal(),
            source_path: source_file,
            source_count: self.source_count_by_name(source_name),
            source_batch: self.source_batch_arc,
            ingestion_timestamp: self.source_ingestion_timestamp,
            source_name,
            doc_ctx,
        }
    }

    /// Build the synthetic-provenance [`EvalContext`] for a finalize /
    /// post-blocking emit that has no per-record source attribution. Uses
    /// the [`MERGED_SOURCE_FILE`] / [`MERGED_SOURCE_NAME`] sentinels,
    /// row 0, the finalized `$source.count` total, and the synthetic
    /// (empty-section) envelope so `$doc.*` resolves to `Null`. The single
    /// construction point for every blocking-operator finalize arm
    /// (aggregate / windowed-aggregate finalize, Combine kernel contexts).
    /// The returned view borrows only `'a`-lifetime and `'static` data, so
    /// it does not hold a `&self` borrow.
    pub(crate) fn merged_eval_ctx<'r>(&self) -> EvalContext<'r>
    where
        'a: 'r,
    {
        EvalContext {
            stable: self.stable,
            source_file: &MERGED_SOURCE_FILE,
            source_row: 0,
            source_path: &MERGED_SOURCE_FILE,
            source_count: self.source_count_by_name(&MERGED_SOURCE_NAME),
            source_batch: self.source_batch_arc,
            ingestion_timestamp: self.source_ingestion_timestamp,
            source_name: &MERGED_SOURCE_NAME,
            doc_ctx: clinker_record::synthetic_document_context_ref(),
        }
    }
}

/// Correlation-group buffer entry.
///
/// One per correlation-key group cell in
/// [`ExecutorContext::correlation_buffers`]. `records` holds projected
/// output rows captured by the Sink arm before any writer commit, one per
/// Sink a row reaches; `error_rows` carries the source-row IDs of records
/// that failed somewhere in the pipeline, and `error_messages` holds each
/// held failure ([`crate::executor::held_failure::HeldFailure`]) in parking order.
///
/// `held_entries` counts held entries, not distinct source rows: every
/// Sink slot and every parked failure is one entry, so a row an inclusive
/// Route sends to two Sinks counts twice. [`Self::admit_entry`] bumps it
/// and, the first time it passes `max_group_buffer`, stamps `overflowed_at`
/// with the failure stamp of the group's `group_size_exceeded` row. Crossing
/// the cap changes nothing at admission: later rows are still projected and
/// buffered, and later failures still parked, until the group commits. The
/// stamp only decides the commit's disposition.
///
/// `Clone` is derived so the relaxed-CK orchestrator can snapshot the
/// forward-pass baseline state and restore it at the top of each
/// cascading-retraction iteration. Records are `Arc`-shared, so cloning
/// is cheap; per-iteration restore costs one `Arc::clone` per buffered
/// slot plus one `HashMap` rebuild.
#[derive(Debug, Default, Clone)]
pub(crate) struct CorrelationGroupBuffer {
    pub(crate) records: Vec<CorrelationRecordSlot>,
    pub(crate) error_rows: HashSet<crate::executor::stream_event::SourceRowId>,
    pub(crate) error_messages: Vec<crate::executor::held_failure::HeldFailure>,
    pub(crate) held_entries: u64,
    /// Taken when `held_entries` first passed `max_group_buffer`; `Some`
    /// exactly when the group has overflowed.
    pub(crate) overflowed_at: Option<DlqFailureStamp>,
}

impl CorrelationGroupBuffer {
    /// Count one more held entry against `max_group_buffer` (`0` is
    /// unbounded), stamping the overflow the first time the count passes it.
    /// The caller pushes the entry itself.
    pub(crate) fn admit_entry(&mut self, max_group_buffer: u64) {
        self.held_entries += 1;
        if max_group_buffer > 0
            && self.held_entries > max_group_buffer
            && self.overflowed_at.is_none()
        {
            self.overflowed_at = Some(DlqFailureStamp::now());
        }
    }

    /// Fold another view of this group's overflow into this one, keeping
    /// the earlier crossing. Ids come from one process-wide UUIDv7
    /// generator, so the smaller id is the stamp taken first.
    ///
    /// An overflowing view also carries its held-entry count, and the larger
    /// count is kept, so a group whose overflow came from another view (an
    /// earlier retraction iteration) never reports a count at or under the
    /// cap it crossed.
    pub(crate) fn note_overflow(&mut self, other: Option<DlqFailureStamp>, other_held: u64) {
        if other.is_some() {
            self.held_entries = self.held_entries.max(other_held);
        }
        self.overflowed_at = match (self.overflowed_at, other) {
            (Some(ours), Some(theirs)) if theirs.id() < ours.id() => Some(theirs),
            (None, theirs) => theirs,
            (ours, _) => ours,
        };
    }
}

/// One buffered output record awaiting commit.
///
/// Captured at the Output arm. `output_name` identifies which writer
/// the record will land in once the group is flushed clean. The
/// `original_record` is held alongside the projected row because a
/// dirty group's DLQ entry uses the original (pre-projection) record
/// to preserve source-side context.
#[derive(Debug, Clone)]
pub(crate) struct CorrelationRecordSlot {
    pub(crate) row_num: crate::executor::stream_event::SourceRowId,
    pub(crate) consumer: clinker_plan::plan::PlanNodeId,
    pub(crate) original_record: Record,
    pub(crate) projected: Record,
    pub(crate) output_name: String,
}
