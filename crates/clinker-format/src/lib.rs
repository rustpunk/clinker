pub mod bom;
pub mod charset;
pub mod counting;
pub mod csv;
pub mod doc_index;
pub mod edifact;
pub mod envelope;
pub mod envelope_writer;
pub mod error;
pub mod fixed_width;
pub mod hl7;
pub mod json;
pub mod multi_record;
pub mod multi_value;
pub mod numeric_observation;
pub mod preparation;
pub mod record_path;
pub mod reserved;
pub mod schema;
pub(crate) mod segment_tokenizer;
pub mod source;
pub mod splitting;
pub mod swift;
pub mod traits;
pub mod truncation;
pub mod x12;
pub mod xml;

pub use charset::Charset;
pub use counting::{CountedFormatWriter, CountingWriter, DeliveryProgress, SharedByteCounter};
pub use doc_index::DocArenaIndex;
pub use envelope::{
    EnvelopeConfig, EnvelopeEvent, EnvelopeExtract, EnvelopeFieldType, EnvelopeSection, FrameRole,
    NestedEnvelopeSection,
};
pub use envelope_writer::{EnvelopeFramer, OutputEnvelopeSpec};
pub use error::FormatError;
pub use multi_value::{
    JoinValues, OnConflict, SplitToRows, SplitToRowsMode, SplitValues, under_field_path,
};
pub use numeric_observation::{
    NumericAcceptance, NumericBoundary, NumericIssue, NumericLexeme, NumericObservation,
    NumericObservationScope, NumericObserver, NumericParserOutcome, NumericVote,
    observe_json_number, observe_json_value, observe_positional_numeric, observe_schema_numeric,
    observe_xml_scalar,
};
pub use record_path::{RecordPath, RecordPathError, RecordPathSyntax};
pub use schema::{
    Column, DEFAULT_VALUE_DELIMITER, Discriminator, FieldRole, FixedWidthCountField,
    FixedWidthFill, FixedWidthOccurs, FixedWidthOverflow, FixedWidthTruncateKeep, GeneratedSchema,
    RECORD_TYPE_COLUMN, RecordType, SourceSchema, StructureConstraint, multi_record_superset,
};
pub use source::{ByteTally, ReopenableSource, RetainedFileGuard};
pub use traits::{FormatReader, FormatWriter, FormatWriterHandle, SourceLifecycleEvent};
pub use truncation::{ColumnTruncation, TRUNCATION_EXAMPLE_LIMIT, TruncationSummary};

// Default positional-element/field ceilings each reader enforces on a
// body segment, re-exported under format-disambiguated names so the
// planner's `$doc` positional bound references the reader's own constant
// instead of a duplicated literal that could silently drift.
pub use edifact::reader::DEFAULT_MAX_ELEMENTS as EDIFACT_DEFAULT_MAX_ELEMENTS;
pub use hl7::reader::DEFAULT_MAX_FIELDS as HL7_DEFAULT_MAX_FIELDS;
pub use x12::reader::DEFAULT_MAX_ELEMENTS as X12_DEFAULT_MAX_ELEMENTS;

// Positional-column synthesis for `SourceSchema::Generated` EDI/HL7/SWIFT
// sources. Each function is the single source of truth for its format's
// column layout: the runtime reader's schema derives its names from the same
// list the planner seeds a Generated source's compile-time bind from, so the
// typechecked row and the runtime record schema never disagree.
pub use edifact::reader::generated_columns as edifact_generated_columns;
pub use hl7::Hl7FieldSplit;
pub use hl7::reader::generated_columns as hl7_generated_columns;
pub use swift::reader::generated_columns as swift_generated_columns;
pub use x12::reader::generated_columns as x12_generated_columns;
