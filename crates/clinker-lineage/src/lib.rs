//! OpenLineage lineage emission for Clinker.
//!
//! This crate serializes Clinker pipeline lineage as [OpenLineage] events — the
//! vendor-neutral open standard for dataset and column-level lineage. The
//! [`openlineage`] module owns the wire data model and an NDJSON writer; the
//! [`dataset`] module maps each Source/Sink node to its OpenLineage dataset
//! identity; and the [`builder`] module walks a compiled plan to compute
//! column-level lineage from those identities.
//!
//! [`builder::column_lineage_external`] and the explicitly local-only
//! [`builder::column_lineage_local_diagnostic_paths`] populate both DIRECT
//! (value-derivation) per-column lineage and whole-dataset INDIRECT influence
//! (filter / join / group-by / sort / conditional), tracing through composition
//! bodies to true source columns.
//! Envelope (`$doc`) reads are traced too — as DIRECT lineage on the originating
//! source for value-carrying reads, and as INDIRECT influence for reads in a
//! route / cull / combine predicate; see that module's documented limitations for
//! the cases still out of scope. The [`emit`] module assembles a built lineage into
//! run events ready for [`openlineage::write_ndjson`] from one caller-owned,
//! immutable lifecycle snapshot.
//!
//! Editors can query [variable_lineage] separately. It reports typed pipeline
//! declarations, lexical reads, and possible downstream impacts. Configuration
//! values and variable identities never become synthetic dataset fields.
//!
//! The model is pinned to OpenLineage core spec `2-0-2` and the
//! `ColumnLineageDatasetFacet` `1-2-0`. No general-purpose Rust OpenLineage client
//! exists, so the structs are hand-rolled against the published JSON Schema.
//!
//! [OpenLineage]: https://openlineage.io

pub mod builder;
pub mod dataset;
pub mod delivery;
pub mod emit;
pub mod logical_identity;
pub mod openlineage;

pub use builder::variables::{
    VariableImpact, VariableLineage, VariableRead, VariableRole, VariableUse, variable_lineage,
};
pub use builder::{
    OutputColumnLineage, PlanColumnLineage, column_lineage_external,
    column_lineage_local_diagnostic_paths,
};
pub use dataset::{
    DatasetId, FALLBACK_NAMESPACE, FILE_NAMESPACE, RECORD_TYPE_SEPARATOR, dataset_identity,
};
pub use delivery::{
    LineageAdmission, LineageDelivery, LineageDeliveryConfig, LineageDeliveryConfigError,
    LineageDeliveryOutcome, LineageDeliveryTerminal,
};
pub use emit::{
    RunLifecycleFacts, RunLifecycleStartFacts, RunLifecycleTerminalFacts, RunStats, Terminal,
    run_events, start_event, terminal_event,
};
pub use logical_identity::{LineageIdentityContext, LineageIdentityError};
pub use openlineage::{
    BatchRunFacet, CLINKER_BATCH_FACET_SCHEMA_URL, CLINKER_FAILURE_FACET_SCHEMA_URL,
    CLINKER_PIPELINE_FACET_SCHEMA_URL, CLINKER_RUN_STATS_FACET_SCHEMA_URL,
    CLINKER_SEMANTIC_PLAN_FACET_SCHEMA_URL, COLUMN_LINEAGE_FACET_SCHEMA_URL,
    ClinkerFailureRunFacet, ColumnLineageDatasetFacet, Dataset, DatasetFacets, DatasetSubsetFacet,
    ERROR_MESSAGE_FACET_SCHEMA_URL, ErrorMessageRunFacet, EventType, FieldLineage,
    INPUT_DATASET_SUBSET_FACET_SCHEMA_URL, InputDatasetFacets, InputField, JOB_NAMESPACE, Job,
    JobFacets, OPENLINEAGE_SCHEMA_URL, OUTPUT_DATASET_SUBSET_FACET_SCHEMA_URL, OutputDatasetFacets,
    PRODUCER, PipelineJobFacet, Run, RunEvent, RunFacets, RunStatsFacet,
    SYMLINKS_DATASET_FACET_SCHEMA_URL, SemanticPlanJobFacet, SymlinksDatasetFacet, Transformation,
    TransformationSubtype, TransformationType, write_ndjson,
};
