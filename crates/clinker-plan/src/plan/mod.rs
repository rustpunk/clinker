pub mod bind_schema;
pub mod combine;
pub mod compiled;
pub mod composition_body;
#[cfg(feature = "debugger")]
pub mod debugger;
pub mod deferred_region;
pub mod dlq_layout;
pub mod entity;
pub mod envelope_synthesis;
pub mod execution;
pub mod explain_provenance;
pub mod extraction;
pub(crate) mod fix_offer;
pub mod index;
pub mod predicate_support;
pub mod properties;
pub mod row_type;
pub mod scheduling_hint;
pub mod semantic_identity;
pub mod statistics;
pub mod streaming_eligibility;
pub mod types;

pub use compiled::{ChannelIdentity, CompiledPlan};
pub use composition_body::{
    BodyScopeId, BodyWindowBinding, BoundBody, CompositionBodyId, WindowRuntimeKey,
};
pub use dlq_layout::{DlqBucket, DlqBucketId, DlqLayout};
pub use entity::{EntityRef, PlanNodeId, SecondaryMap};
pub use predicate_support::{PredicateSupport, predicate_support};
pub use row_type::{ColumnLookup, QualifiedField, Row, RowTail, TailVarId};
pub use semantic_identity::{
    EffectiveRuntimeVariables, SemanticFingerprint, SemanticFingerprintError,
};
pub use streaming_eligibility::{StreamingEligibility, qualifies_for_streaming};
pub use types::{AggregateStrategy, JoinSide};

pub use properties::{
    NodeProperties, Ordering, OrderingProvenance, Partitioning, PartitioningKind,
    PartitioningProvenance,
};

#[cfg(test)]
mod tests;
