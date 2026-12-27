//! The aggregation error taxonomy.
//!
//! Holds the lowest layer of the aggregation engine: the finalize-time
//! [`AggregateEvalError`], the hot-loop [`HashAggError`], and the
//! `HashAggError → PipelineError` mapping consumed by the executor
//! dispatch arm. Every other aggregation submodule depends on these
//! types, so they live below the hash, spill, and streaming machinery.

use clinker_record::accumulator::AccumulatorError;
use cxl::eval::EvalError;

use clinker_core_types::QuoteName;
use clinker_plan::SpillError;
use clinker_plan::error::PipelineError;

/// Errors that can arise while evaluating a residual in aggregate
/// scope.
#[derive(Debug, Clone, thiserror::Error)]
pub enum AggregateEvalError {
    /// `Expr::AggSlot { slot }` referenced a slot index outside the
    /// finalized slot vector. Indicates an extractor / executor
    /// mismatch — should be unreachable in a correctly compiled plan.
    #[error("AggSlot {{ slot: {slot} }} out of range (slot_count: {slot_count})")]
    SlotOutOfRange { slot: u32, slot_count: usize },
    /// `Expr::GroupKey { slot }` referenced a group-key column outside
    /// the key tuple.
    #[error("GroupKey {{ slot: {slot} }} out of range (key_count: {key_count})")]
    GroupKeyOutOfRange { slot: u32, key_count: usize },
    /// A residual contained a construct that the finalize-time
    /// evaluator does not yet support. Unsupported expressions are
    /// reported via this variant rather than panicking.
    #[error("unsupported aggregate residual construct: {what}")]
    UnsupportedResidual { what: &'static str },
    #[error("aggregate residual type mismatch: expected {expected}, got {got}")]
    TypeMismatch {
        expected: &'static str,
        got: &'static str,
    },
    #[error("duplicate map key '{key}' in aggregate residual")]
    DuplicateMapKey { key: String },
    #[error("invalid nested map key '{key}' in aggregate residual: {message}")]
    InvalidNestedKey { key: String, message: String },
    #[error("aggregate residual nested-value construction exceeds {limit} bytes")]
    ConstructionLimitExceeded { limit: usize },
    #[error("aggregate residual nested-value construction exceeds depth {limit}")]
    ConstructionDepthExceeded { limit: usize },
}

/// Errors raised by the hash aggregator hot loop. The 16.3.13 dispatch
/// arm wraps these into `PipelineError` for DLQ routing; until then the
/// engine surfaces them via this dedicated enum so the runtime stays
/// decoupled from the executor's error taxonomy.
#[derive(Debug, thiserror::Error)]
pub enum HashAggError {
    /// A `BindingArg::Expr` failed to evaluate against the input record.
    #[error("binding expression eval failed: {0:?}")]
    EvalFailed(#[from] EvalError),
    /// `value_to_group_key` rejected an input value: an array or a map,
    /// which cannot be a group key. Carries the field name and row number
    /// for routing in the executor dispatch path.
    #[error("group-key extraction failed for `{field}` at row {row}: {message}")]
    GroupKey {
        field: String,
        row: u64,
        message: String,
    },
    /// An aggregate spill encoding, decoding, or state invariant failed.
    /// Classified write I/O failures use [`HashAggError::SpillDir`], preserving
    /// disk-full and unavailable-directory diagnostics.
    #[error("spill failed: {0}")]
    Spill(String),
    /// A retraction lookup targeted a source row that does not appear in this
    /// aggregator's retained in-memory groups (expected on the wide-net
    /// commit walk when an aggregate never ingested the failing row).
    #[error("retract row {0} not found in aggregator state")]
    RowNotFound(crate::executor::stream_event::SourceRowId),
    /// A spill I/O failure, classified against its directory. This includes
    /// disk-full writes and finalization failures, and a spill root that
    /// became unusable after startup validation. Carries the same classified
    /// [`SpillError`] as node-buffer and sort spills, instead of folding a
    /// storage failure into a generic internal error.
    #[error("{0}")]
    SpillDir(SpillError),
    /// An accumulator's `finalize()` failed (e.g. `SumOverflow`). `binding`
    /// is the author's `emit` that reads the accumulator. Routed to
    /// `PipelineError::Accumulator` by the executor's dispatch arms; the
    /// message renders the error's readable form, which carries its fix.
    #[error("aggregate {transform}.{binding}: accumulator finalize failed: {source}")]
    Accumulator {
        transform: String,
        binding: String,
        source: AccumulatorError,
    },
    /// A post-extraction emit residual failed to evaluate in
    /// `AggregateEvalScope`. Indicates an extractor/executor mismatch or
    /// an unsupported residual construct.
    #[error("aggregate residual eval failed: {0}")]
    Residual(AggregateEvalError),
    /// Streaming aggregation observed an input record whose group-by key
    /// sorts strictly before the currently-open group, violating the
    /// pre-sorted-input invariant of `StreamingAggregator<AddRaw>`. This
    /// is always a hard abort regardless of error strategy — it means
    /// either the upstream ordering contract was wrong or the plan
    /// property pass qualified streaming aggregation on a node whose
    /// output was not actually sorted (DataFusion #12086-class bug).
    /// `GroupBoundary` hands the executor both pre/next encoded keys for
    /// diagnostics. The user-input vs spill-merge distinction is
    /// captured in two separate variants because the two cases route
    /// differently through `From<HashAggError> for PipelineError`.
    #[error(
        "streaming aggregate sort-order violation: {next_key} after {prev_key} in the order {order}"
    )]
    SortOrderViolation {
        /// The declared order that groups the input, as the author reads it.
        order: String,
        /// The open group's fields and values.
        prev_key: String,
        /// The fields and values of the row that should have come before it.
        next_key: String,
    },
    /// Spill-merge produced an out-of-order key — Clinker bug, not a
    /// user data error. Always hard-aborts.
    #[error(
        "spill-merge sort-order violation (Clinker bug): prev={prev_key_debug} next={next_key_debug}"
    )]
    MergeSortOrderViolation {
        prev_key_debug: String,
        next_key_debug: String,
    },
    /// A single input record's buffered contributions alone exceed the entire
    /// memory budget. Buffer-mode aggregation must hold every raw
    /// contribution resident to recompute `BufferRequired` bindings (`min`
    /// and `max`) after a retraction, so a row larger than the whole
    /// budget has no in-budget representation and spilling cannot rescue it —
    /// the next add of the same shape repeats the overflow. Routed by the
    /// executor dispatch arm by error strategy: `FailFast` surfaces `E310
    /// MemoryBudgetExceeded`; `Continue` sends the offending record to the
    /// DLQ. `row_charge` is the record's estimated buffered footprint in
    /// bytes; `budget` is the configured memory limit in bytes.
    #[error(
        "buffered aggregate row footprint ({row_charge} bytes) exceeds the entire memory budget ({budget} bytes)"
    )]
    OversizedRow { row_charge: usize, budget: usize },
    /// The cumulative on-disk size of the run's aggregate spill files crossed
    /// the configured `storage.spill.disk_cap_bytes` quota. Distinct from a
    /// memory-budget overflow (E310): a run can sit well inside its RSS
    /// envelope yet exhaust local disk through an unbounded stream of spill
    /// files. This is resource exhaustion, so it always hard-aborts the run
    /// regardless of error strategy — never routed to the DLQ, matching the
    /// reshape and cull spill-cap paths. `node` names the aggregate; `cap` is
    /// the configured quota; `attempted` is the byte count of the flush that
    /// crossed it; `current` is the cumulative total after that flush.
    #[error(
        "aggregate `{node}` spill exceeded the {cap}-byte disk cap (this flush {attempted} bytes, cumulative {current} bytes)"
    )]
    SpillCapExceeded {
        node: String,
        cap: u64,
        attempted: u64,
        current: u64,
    },
}

impl HashAggError {
    /// Only errors attributable to the current input record may continue.
    /// Storage failures and invalid engine/order state abort both ingest paths.
    pub(crate) fn is_record_error(&self) -> bool {
        match self {
            Self::EvalFailed(_) | Self::GroupKey { .. } | Self::OversizedRow { .. } => true,
            Self::Spill(_)
            | Self::SpillDir(_)
            | Self::RowNotFound(_)
            | Self::Accumulator { .. }
            | Self::Residual(_)
            | Self::SortOrderViolation { .. }
            | Self::MergeSortOrderViolation { .. }
            | Self::SpillCapExceeded { .. } => false,
        }
    }

    /// This error of the Aggregate `node` as the run's error. An oversized
    /// buffered row is the E310 refusal of the bytes that one row needed for
    /// the Aggregate's group state, reported from `budget`'s ledger: no spill
    /// can hold a row larger than the limit. Internal errors with an unset
    /// node name inherit `node`; every other error converts as
    /// `From<HashAggError>` does.
    pub(crate) fn into_pipeline_error(
        self,
        node: &str,
        budget: &crate::pipeline::memory::MemoryArbitrator,
    ) -> PipelineError {
        match self {
            HashAggError::OversizedRow { row_charge, .. } => budget.refusal(
                node,
                clinker_plan::runtime_error::MemorySurface::GroupState,
                row_charge as u64,
            ),
            other => match other.into() {
                PipelineError::Internal {
                    op,
                    node: existing,
                    detail,
                } if existing.is_empty() => PipelineError::Internal {
                    op,
                    node: node.to_owned(),
                    detail,
                },
                PipelineError::SortOrderViolation { message } => {
                    PipelineError::SortOrderViolation {
                        message: format!("aggregate {}: {message}", node.quoted_name()),
                    }
                }
                mapped => mapped,
            },
        }
    }
}

/// Map a `HashAggError` to a `PipelineError` for the executor dispatch
/// arm. Accumulator-finalize errors get a dedicated typed variant; a
/// mid-run spill-directory fault maps to `PipelineError::Spill` so it
/// renders with the same `DirUnavailable` diagnostic the node-buffer and
/// sort paths use; an oversized single buffered row is converted by
/// [`HashAggError::into_pipeline_error`] instead; a spill-cap breach maps to
/// `PipelineError::SpillCapExceeded` (E320); the remaining cases are wrapped
/// in `PipelineError::Eval` (data errors) or `PipelineError::Internal`
/// (engine bugs / unsupported residuals).
impl From<HashAggError> for PipelineError {
    fn from(e: HashAggError) -> Self {
        match e {
            HashAggError::EvalFailed(eval) => PipelineError::Eval(eval),
            HashAggError::SpillDir(spill) => PipelineError::Spill(spill),
            HashAggError::GroupKey {
                field,
                row,
                message,
            } => PipelineError::Internal {
                op: "aggregation",
                node: String::new(),
                detail: format!("group-key field `{field}` at row {row}: {message}"),
            },
            HashAggError::Spill(msg) => PipelineError::Internal {
                op: "aggregation",
                node: String::new(),
                detail: format!("spill failed: {msg}"),
            },
            HashAggError::RowNotFound(row_id) => PipelineError::Internal {
                op: "aggregation",
                node: String::new(),
                detail: format!("retract row {row_id} not found in aggregator state"),
            },
            HashAggError::Accumulator {
                transform,
                binding,
                source,
            } => PipelineError::Accumulator {
                transform,
                binding,
                source,
            },
            HashAggError::Residual(r) => PipelineError::Internal {
                op: "aggregation",
                node: String::new(),
                detail: format!("aggregate residual eval failed: {r}"),
            },
            HashAggError::SortOrderViolation {
                order,
                prev_key,
                next_key,
            } => PipelineError::SortOrderViolation {
                message: format!(
                    "streaming aggregation requires input sorted by {order}, but a row with \
                     {next_key} came after a row with {prev_key}; set `strategy: hash` on the \
                     Aggregate, which reads its input in any order"
                ),
            },
            HashAggError::MergeSortOrderViolation {
                prev_key_debug,
                next_key_debug,
            } => PipelineError::MergeSortOrderViolation {
                message: format!(
                    "internal Clinker bug — LoserTree produced out-of-order keys: prev={prev_key_debug} next={next_key_debug}"
                ),
            },
            // An oversized row is an E310, whose report needs the node's
            // name and the run's ledger: the dispatch arm converts it through
            // `HashAggError::into_pipeline_error`. Reaching this generic
            // conversion means a path skipped that arm.
            oversized @ HashAggError::OversizedRow { .. } => PipelineError::Internal {
                op: "aggregation",
                node: String::new(),
                detail: format!("{oversized} reached a conversion with no memory report"),
            },
            HashAggError::SpillCapExceeded {
                node,
                cap,
                attempted,
                current,
            } => PipelineError::spill_cap_exceeded(node, cap, attempted, current),
        }
    }
}
