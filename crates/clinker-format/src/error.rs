use std::fmt;

use clinker_record::{Record, Value};

/// Closed, allocation-free reasons for rejecting a prepared output field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutputEncodingKind {
    Charset,
    CharsetName,
    Array,
    Map,
    JoinCollision,
    SchemaDrift,
    Json,
    JsonPath,
    JsonDocumentClosed,
    JsonDocumentOpen,
    XmlName,
    XmlValue,
    XmlPath,
    FixedWidthLayout,
    FixedWidthScalar,
    FixedWidthTruncation,
    FixedWidthCardinality,
    FixedWidthOccurrence,
    FixedWidthBlankOccurrence,
    FixedWidthEnvelope,
    SwiftBlock,
    SwiftTag,
    SwiftContinuation,
    SwiftScalar,
    SwiftService,
    SwiftDocument,
}

/// Inline diagnostic excerpt; the numeric field identity remains authoritative.
#[derive(Clone, Copy, Debug)]
pub struct OutputFieldName {
    bytes: [u8; 48],
    len: u8,
}
impl OutputFieldName {
    pub fn new(name: &str) -> Self {
        let mut len = name.len().min(48);
        while !name.is_char_boundary(len) {
            len -= 1;
        }
        let mut bytes = [0; 48];
        bytes[..len].copy_from_slice(&name.as_bytes()[..len]);
        Self {
            bytes,
            len: len as u8,
        }
    }
}
impl fmt::Display for OutputFieldName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            std::str::from_utf8(&self.bytes[..usize::from(self.len)]).map_err(|_| fmt::Error)?,
        )
    }
}

/// Complete evidence for one decoded source value that could not satisfy its
/// declared type. The executor owns disposition; the format layer only carries
/// the already-decoded record across the `FormatReader` boundary without
/// flattening it into a string or losing the offending value.
#[derive(Debug)]
pub struct DeclaredTypeFailure {
    pub source: String,
    /// One-based declared-column position.
    pub column: usize,
    pub field: String,
    pub declared_type: String,
    pub original_value: Value,
    pub original_record: Record,
    pub message: String,
}

/// Complete evidence for one physical multi-record row whose discriminator
/// matched no declared record type. The reader has consumed exactly this row
/// and can continue with the next one; the executor owns whether the failure
/// aborts, rejects the row, or condemns its containing document.
#[derive(Debug)]
pub struct UnknownRecordTypeFailure {
    /// One-based physical line number, including skipped headers and blanks.
    pub row: u64,
    /// Trimmed discriminator value that failed the declared tag lookup.
    pub discriminator: String,
    /// Exact decoded physical-row shape. Fixed-width rows carry the line text;
    /// CSV rows carry a JSON array of decoded cells, preserving empty cells.
    pub raw_record: Value,
    /// Complete E345 diagnostic with the paste-ready declaration remedy.
    pub message: String,
}

/// One source record whose declared fan-out would emit beyond its authored
/// per-input ceiling. The original decoded value remains available so the
/// executor can route the exact input to the DLQ rather than fabricating an
/// expanded or truncated representative.
#[derive(Debug)]
pub struct FanOutLimitFailure {
    pub field: String,
    pub limit: u64,
    /// First output count that exceeds `limit` (`limit + 1`).
    pub actual: u128,
    pub original_record: Value,
}

/// Errors produced by format readers and writers.
///
/// Streaming: errors are returned per-record, not buffered. The executor
/// decides whether to abort or skip based on the error strategy.
#[derive(Debug)]
#[non_exhaustive]
pub enum FormatError {
    /// Field positions and offsets identify invalid input without retaining it.
    OutputEncoding {
        format: &'static str,
        field: usize,
        offset: usize,
        kind: OutputEncodingKind,
        field_name: OutputFieldName,
        element: Option<std::num::NonZeroUsize>,
    },
    /// Bounded, allocation-free admission or prepared-delivery failure.
    Resource(crate::preparation::ResourceError),
    /// A failure already assigned an exact registered machine code by the
    /// subsystem that detected it. The code remains structured across this
    /// transport boundary; callers must not recover it from `Display` text.
    Classified {
        code: &'static str,
        message: String,
    },
    /// The owning run requested cancellation while a blocking reader was
    /// between bounded operations. This is control flow, not a source or
    /// transport failure; the executor converts it to
    /// `PipelineError::Interrupted` at the reader boundary.
    Interrupted,
    Io(std::io::Error),
    Csv(csv::Error),
    Json(String),
    Xml(String),
    FixedWidth(String),
    /// A character-set failure shared across formats that decode declared
    /// non-UTF-8 text (CSV, X12): an unsupported `encoding` name, bytes that
    /// are not valid in the configured repertoire, or text a single-byte
    /// repertoire cannot encode. Carries a precise message naming the
    /// offending value and the supported set.
    Charset(String),
    /// An EDIFACT parse, envelope-count, or malformed-segment failure.
    /// Carries a precise message naming the offending control segment or
    /// constraint (bad UNA, UNT/UNZ count mismatch, control-ref echo
    /// mismatch, truncation, unsupported UNG/UNE grouping).
    Edifact(String),
    /// An X12 parse, envelope-count, or malformed-segment failure. Carries
    /// a precise message naming the offending control segment or
    /// constraint (truncated ISA header, SE/GE/IEA count mismatch,
    /// control-number echo mismatch, truncation, a delimiter byte in data
    /// that X12 cannot escape).
    X12(String),
    /// An HL7 v2 parse, batch/file-count, or malformed-segment failure.
    /// Carries a precise message naming the offending segment or
    /// constraint (missing/truncated MSH header, BTS/FTS count mismatch,
    /// unbalanced batch/file envelope, truncation, non-UTF-8 charset).
    Hl7(String),
    /// A SWIFT MT parse or malformed-block failure. Carries a precise
    /// message naming the offending block or constraint (unbalanced brace,
    /// missing/non-numeric block id, missing `-}` block-4 trailer,
    /// malformed `:tag:value` line, truncation, non-UTF-8 message).
    Swift(String),
    /// An envelope trailer's declared structural COUNT did not match the
    /// body the reader streamed: X12 `SE`/`GE`/`IEA`, EDIFACT `UNT`/`UNZ`,
    /// HL7 `BTS`/`FTS`, or a multi-record flat-file trailer. Distinct from
    /// the format-specific variants above (which also cover truncation, bad
    /// delimiters, and control-number echo mismatches) so a trailer count
    /// claim never reads as genuine corruption, and distinct from
    /// [`FormatError::StructuralValidation`] so a count mismatch stays
    /// distinguishable from a document that broke a non-count structural
    /// rule. Both structural classes route to the document-level DLQ under
    /// `dlq_granularity: document` (see
    /// [`FormatError::is_document_structural`]); genuine corruption keeps
    /// aborting the run. `format` names the spec for the DLQ stage label;
    /// `message` is the precise count-mismatch description the reader built
    /// at the trailer.
    StructuralCount {
        format: &'static str,
        message: String,
    },
    /// One physical multi-record row had an undeclared discriminator value.
    /// Carries the decoded row so record-grained recovery never fabricates a
    /// declared record shape or loses the rejected input.
    UnknownRecordType(Box<UnknownRecordTypeFailure>),
    /// A JSON/XML `split_to_rows` cursor reached the first output beyond the
    /// source's `max_output_rows_per_input` ceiling.
    FanOutLimit(Box<FanOutLimitFailure>),
    /// A multi-record flat file broke a non-count structural rule that cannot
    /// be recovered as one independent row: a body record appeared after the
    /// trailer that closes the document. Kept apart from
    /// [`FormatError::StructuralCount`] so callers can tell a malformed tag
    /// from a count mismatch, and apart from [`FormatError::UnknownRecordType`]
    /// because only the latter carries one recoverable physical row. All three
    /// classes share the document-level DLQ disposition under
    /// `dlq_granularity: document` (see
    /// [`FormatError::is_document_structural`]). `format` names the spec
    /// for the DLQ stage label; `message` is the precise description the
    /// reader built at the offending line.
    StructuralValidation {
        format: &'static str,
        message: String,
    },
    InvalidRecord {
        row: u64,
        message: String,
    },
    SchemaInference(String),
    /// A decoded value failed the authored source-schema type contract.
    ///
    /// Unlike ordinary format corruption, this is a per-record error: the
    /// executor may fail fast or route the complete original record to the
    /// configured DLQ. Boxed to keep the common error enum compact.
    DeclaredType(Box<DeclaredTypeFailure>),
    /// A source with `on_unmapped: reject` encountered an input record
    /// carrying a key the user did not declare in the source's
    /// `schema:` block.
    UndeclaredField {
        source: String,
        field: String,
    },
    /// A declared column aliases a physical source field (its `source_name`
    /// differs from its exposed name), but the input ALSO carries a real field
    /// named the same as the exposed name. Reading the alias would expose the
    /// physical field's value under the exposed name while the real field of
    /// that name is silently relocated (widened or dropped) — a data
    /// mislocation. Raised so the collision fails loudly instead. Resolve it by
    /// choosing an exposed name that does not clash with a real input field.
    AliasNameCollision {
        source: String,
        exposed: String,
        physical: String,
    },
    /// A non-JSON writer (CSV / XML / fixed-width) was handed a record
    /// carrying a `Value::Map` payload at a regular column slot.
    /// JSON writers serialize maps natively; the other formats have
    /// no canonical scalar serialization for a map and would silently
    /// either JSON-encode the map into a single cell (CSV/XML) or
    /// emit an empty field (fixed-width) — neither is the user's
    /// intent. Raise explicitly so the user sees the misroute.
    ///
    /// Routes to fix this at the user level:
    ///
    /// - If the column is the `$widened` `auto_widen` sidecar
    ///   absorber, set `include_unmapped: true` on the Sink node;
    ///   the projection layer expands the map to top-level columns
    ///   before the record reaches the writer.
    /// - If the user explicitly emitted a map (rare), call a CXL
    ///   coercion that produces a scalar (`to_string` / equivalent)
    ///   before the emit.
    UnserializableMapValue {
        format: &'static str,
        column: String,
    },
    /// A writer was handed a `Value::Array` payload at a column whose compiled
    /// schema contract does not authorize repetition. JSON / NDJSON writers
    /// serialize arrays natively; CSV and XML encode arrays only for fields
    /// derived from a `multiple: true` declaration; fixed-width has no array
    /// encoding. A stray array is far more often a routing bug (for example, a
    /// `match: collect` result sent to an ordinary CSV column) than a deliberate
    /// choice, so raise it explicitly rather than hide the misroute.
    ///
    /// Routes to fix this at the user level:
    ///
    /// - If this is an intentional repeated CSV/XML field, declare the source
    ///   or Sink schema column with `multiple: true`.
    /// - Coerce the array to a scalar in CXL (`to_string`, or an
    ///   equivalent join / aggregate) before the emit.
    /// - Or route to a self-describing format (JSON / NDJSON) that
    ///   serializes arrays natively.
    UnserializableArrayValue {
        format: &'static str,
        column: String,
    },
    /// A tabular / positional writer (CSV under envelope framing, or
    /// fixed-width) was handed a record carrying a user column its output
    /// column set does not declare. Such a writer emits a FIXED column set —
    /// a fixed-width layout's declared byte ranges, or an envelope-framed
    /// CSV's first-document header — so a column that `auto_widen` surfaces
    /// only on a later record has nowhere to land and would otherwise be
    /// silently dropped (the narrower-row data loss #692 forbids). Raised so
    /// the drift fails loudly instead.
    ///
    /// Distinct from [`FormatError::UnserializableMapValue`], which is about a
    /// map PAYLOAD in a declared column; this is about a whole column the
    /// output shape has no slot for. Not document-structural (see
    /// [`FormatError::is_document_structural`]) — it disposes through the
    /// per-record write-error path under the configured error strategy.
    ///
    /// Routes to fix this at the user level:
    ///
    /// - Declare the column in the output (or source) `schema:` so every
    ///   record carries it and the shared column set covers it.
    /// - Or route to a self-describing format (JSON / NDJSON / XML) that
    ///   needs no shared column set. The plain (non-envelope) CSV writer also
    ///   avoids this: it pre-scans the batch and widens its header to the
    ///   union of every record's columns.
    SchemaDrift {
        format: &'static str,
        column: String,
    },
    /// A CSV writer joining a `multiple:` field into one delimited cell under
    /// `join_values` `on_conflict: error` found a value that itself contains the
    /// delimiter. Joining it would emit a cell that splits back into the wrong
    /// number of values downstream, so the record is refused rather than
    /// silently corrupted. This is a per-record write failure that disposes
    /// through the DLQ under the configured error strategy (see
    /// [`FormatError::is_join_collision`]) — not document-structural — so a
    /// single offending record is dead-lettered while the rest of the stream
    /// continues.
    ///
    /// Routes to fix this at the user level:
    ///
    /// - Switch the field's `on_conflict` to `escape` (escapes the delimiter,
    ///   recovered by a matching `split_values` `escape:`) or `encode_json`
    ///   (a lossless JSON array, recovered by a matching `split_values`
    ///   `json: true`).
    /// - Or choose a `delimiter` the values never contain.
    MultiValueDelimiterCollision {
        format: &'static str,
        column: String,
        /// The offending value — the one that contains the delimiter.
        value: String,
    },
    /// A self-describing reader (XML, JSON) found more than one value landing on
    /// one flattened field of a single record while that field's schema column is
    /// NOT declared `multiple: true`. In XML this is a child element that repeats
    /// (`<Tag>a</Tag><Tag>b</Tag>`); in JSON it is two keys that flatten to the
    /// same dotted name (`{"a": {"b": 1}, "a.b": 2}`). Only a `multiple:` column
    /// collects every occurrence into an array — for any other column the reader
    /// would keep one value and silently discard the rest, the exact data loss
    /// this variant refuses.
    ///
    /// Routed to the document-level DLQ under `dlq_granularity: document` (see
    /// [`FormatError::is_document_structural`]) so one malformed document does not
    /// abort the run when the author opted into continuing past bad data;
    /// otherwise it aborts loudly rather than dropping values. `field` names the
    /// offending flattened field.
    ///
    /// Routes to fix this at the user level:
    ///
    /// - Declare the column `multiple: true` so every occurrence collects into an
    ///   array, in document order.
    /// - Or add a `split_to_rows` entry so each occurrence fans out to its own
    ///   record.
    /// - In JSON, a genuine flattened-name clash between two distinct keys is
    ///   resolved by renaming one so they no longer collide.
    UndeclaredRepeatedField {
        format: &'static str,
        field: String,
    },
    /// A writer that expands dotted column names into nested output (JSON
    /// objects, XML elements) was handed a column set it cannot expand: a
    /// malformed escape in one name, a name nesting past the depth cap, or
    /// two names that would occupy the same place in the tree.
    ///
    /// Raised when the writer builds its plan for a schema, before any byte of
    /// the first record is written, so a rejected column set leaves no partial
    /// output. The grammar and the remedies live in
    /// [`clinker_record::field_path`]; the inner error carries the offending
    /// names and the escaped spelling that resolves a clash.
    FieldPath {
        format: &'static str,
        source: clinker_record::field_path::FieldPathError,
    },
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutputEncoding {
                format,
                field,
                offset,
                kind,
                field_name,
                ..
            } => write!(
                f,
                "{format} output field {field} ({field_name}) at byte {offset}: {}",
                match kind {
                    OutputEncodingKind::Charset =>
                        "character cannot be represented in ISO-8859-1 (Latin-1); use encoding: utf-8",
                    OutputEncodingKind::CharsetName =>
                        "unsupported character set; use encoding: utf-8 or encoding: iso-8859-1",
                    OutputEncodingKind::Array =>
                        "array requires a declared multiple: true column; declare the source or Sink \
                         column multiple: true, coerce the array to a scalar in CXL (to_string), \
                         or route to JSON / NDJSON output",
                    OutputEncodingKind::Map =>
                        "map cannot be written as a scalar CSV cell; project scalar fields",
                    OutputEncodingKind::JoinCollision =>
                        "value contains the join delimiter; set on_conflict: escape or encode_json",
                    OutputEncodingKind::SchemaDrift =>
                        "output schema does not declare this column; declare the column",
                    OutputEncodingKind::JsonDocumentClosed =>
                        "no open document; call begin_document before writing an enveloped record",
                    OutputEncodingKind::JsonDocumentOpen =>
                        "document is still open; call end_document before beginning another document or finalizing output",
                    OutputEncodingKind::JsonPath =>
                        r"invalid or colliding JSON field path; use distinct leaf paths such as item.id and item.name; escape a literal dot as \. or a backslash as \\",
                    OutputEncodingKind::XmlName =>
                        "invalid XML name; use an element or attribute name such as item or item_id",
                    OutputEncodingKind::XmlValue =>
                        "invalid XML value; use valid XML characters, scalar attributes/text and nesting within 64 containers",
                    OutputEncodingKind::XmlPath =>
                        r"invalid or colliding XML field path; use distinct leaf paths such as item.id and item.name; escape a literal dot as \. or a backslash as \\",
                    OutputEncodingKind::Json =>
                        "value has no valid JSON representation; check finite numbers, nested keys and depth",
                    OutputEncodingKind::FixedWidthLayout =>
                        "invalid fixed-width layout; declare positive disjoint byte ranges, single-byte padding and finite valid repetition bounds",
                    OutputEncodingKind::FixedWidthScalar =>
                        "fixed-width cell requires a scalar; project scalar fields, coerce with CXL to_string, \
                         or route to JSON output; arrays of records require multiple: true with bounded fields and occurs",
                    OutputEncodingKind::FixedWidthTruncation =>
                        "value exceeds its declared byte width with truncation: error; shorten the value, widen the field or select truncation: warn|silent",
                    OutputEncodingKind::FixedWidthCardinality =>
                        "group occurrence count violates its declared min/max; adjust the array or select on_overflow: truncate with keep: first|last",
                    OutputEncodingKind::FixedWidthOccurrence =>
                        "group requires an array of records; provide [] for zero occurrences or maps with the declared scalar child fields",
                    OutputEncodingKind::FixedWidthBlankOccurrence =>
                        "occurrence renders exactly like an unused padded slot; add count_field or provide a non-padding child value",
                    OutputEncodingKind::FixedWidthEnvelope =>
                        "fixed-width document sections require scalar fields and do not support a computed footer count; project scalar section values and omit footer_record_count_field",
                    OutputEncodingKind::SwiftBlock =>
                        "SWIFT body records require block 4; set block to \"4\" or omit it and configure service blocks separately",
                    OutputEncodingKind::SwiftTag =>
                        "SWIFT requires a nonempty tag without colons or line breaks; set tag to a field name such as \"20\"",
                    OutputEncodingKind::SwiftContinuation =>
                        "SWIFT continuation lines cannot begin with ':' or '-}'; rewrite the continuation so it cannot be read as a tag or block terminator",
                    OutputEncodingKind::SwiftScalar =>
                        "SWIFT requires scalar fields; project scalar values or use CXL to_string",
                    OutputEncodingKind::SwiftService =>
                        "SWIFT service bodies require balanced braces; provide a body such as \"{CHK:AB}\" without the outer service block",
                    OutputEncodingKind::SwiftDocument =>
                        "SWIFT service source has no body field; declare the named document section with a scalar body field or provide a literal service body",
                }
            ),
            Self::Resource(error) => error.fmt(f),
            Self::Classified { code, message } => write!(f, "[{code}] {message}"),
            Self::Interrupted => f.write_str("source read interrupted"),
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Csv(e) => write!(f, "CSV error: {e}"),
            Self::Json(msg) => write!(f, "JSON error: {msg}"),
            Self::Xml(msg) => write!(f, "XML error: {msg}"),
            Self::FixedWidth(msg) => write!(f, "fixed-width error: {msg}"),
            Self::Charset(msg) => write!(f, "charset error: {msg}"),
            Self::Edifact(msg) => write!(f, "EDIFACT error: {msg}"),
            Self::X12(msg) => write!(f, "X12 error: {msg}"),
            Self::Hl7(msg) => write!(f, "HL7 error: {msg}"),
            Self::Swift(msg) => write!(f, "SWIFT error: {msg}"),
            Self::StructuralCount { format, message } => {
                write!(f, "{format} structural count error: {message}")
            }
            Self::UnknownRecordType(failure) => {
                write!(
                    f,
                    "multi-record structural validation error: {}",
                    failure.message
                )
            }
            Self::FanOutLimit(failure) => write!(
                f,
                "source fan-out field {:?} would emit output row {} beyond the declared \
                 `max_output_rows_per_input: {}` ceiling; the original input record is \
                 rejected instead of silently reporting a truncated expansion as successful",
                failure.field, failure.actual, failure.limit
            ),
            Self::StructuralValidation { format, message } => {
                write!(f, "{format} structural validation error: {message}")
            }
            Self::InvalidRecord { row, message } => {
                write!(f, "invalid record at row {row}: {message}")
            }
            Self::SchemaInference(msg) => write!(f, "schema inference failed: {msg}"),
            Self::DeclaredType(failure) => write!(
                f,
                "source {:?} column {} ({:?}) could not satisfy declared type {}: {}",
                failure.source,
                failure.column,
                failure.field,
                failure.declared_type,
                failure.message
            ),
            Self::UndeclaredField { source, field } => write!(
                f,
                "source {source:?}: input record carries undeclared field {field:?} \
                 (set `on_unmapped: drop` to silently strip, or declare the field)"
            ),
            Self::AliasNameCollision {
                source,
                exposed,
                physical,
            } => write!(
                f,
                "[E236] source {source:?}: column exposed as {exposed:?} aliases physical field \
                 {physical:?}, but the input also carries a real field named {exposed:?} — \
                 reading the alias would mislocate that field. Rename the exposed column to a \
                 name that does not clash with an input field."
            ),
            Self::UnserializableMapValue { format, column } => write!(
                f,
                "{format} writer cannot serialize a `Value::Map` payload at column {column:?}. \
                 If this is the `$widened` auto_widen sidecar, set `include_unmapped: true` on \
                 the Sink node to expand the map to top-level columns before write. If the \
                 user emitted a map explicitly, coerce to a scalar in CXL before the emit."
            ),
            Self::UnserializableArrayValue { format, column } => write!(
                f,
                "{format} writer cannot serialize a `Value::Array` payload at column {column:?}. \
                 The compiled schema does not declare that output field as `multiple: true`. \
                 If this is an intentional repeated CSV/XML field, add `multiple: true` to its \
                 source or Sink schema declaration. Otherwise coerce the array to a scalar in \
                 CXL (`to_string`, or an equivalent join) before the emit, or route to a \
                 self-describing format (JSON / NDJSON) that serializes arrays natively."
            ),
            Self::SchemaDrift { format, column } => write!(
                f,
                "{format} writer received a record carrying column {column:?}, which the \
                 writer's output column set does not declare. A tabular / positional writer \
                 emits a fixed column set (a fixed-width layout's declared byte ranges, or an \
                 envelope-framed CSV's first-document header), so a column that `auto_widen` \
                 surfaced only on a later record cannot be placed and would otherwise be \
                 dropped. Declare {column:?} in the output (or source) `schema:` so every \
                 record carries it, or route to a self-describing format (JSON / NDJSON / XML) \
                 that needs no shared column set."
            ),
            Self::MultiValueDelimiterCollision {
                format,
                column,
                value,
            } => write!(
                f,
                "{format} writer joining column {column:?} into one delimited cell found a value \
                 {value:?} that contains the join delimiter — under `on_conflict: error` the \
                 record is refused rather than emit a cell that would split back wrongly. Set the \
                 field's `on_conflict` to `escape` or `encode_json` for a lossless join, or pick \
                 a `delimiter` the values never contain."
            ),
            Self::UndeclaredRepeatedField { format, field } => write!(
                f,
                "{format} source: field {field:?} occurs more than once in a single record, but \
                 its schema column is not declared `multiple: true`, so all but one value would \
                 be silently dropped. Declare the column `multiple: true` to keep every \
                 occurrence as an array (in document order), or add a `split_to_rows` entry to \
                 fan each occurrence out to its own record. (In JSON this also fires when two \
                 distinct keys flatten to the same dotted name — rename one to disambiguate.)"
            ),
            Self::FieldPath { format, source } => write!(
                f,
                "{format} writer cannot expand this output's column names into nested output: \
                 {source}"
            ),
        }
    }
}

impl FormatError {
    /// Carry an exact registered failure code without coupling this format
    /// crate to the registry owner.
    pub fn classified(code: &'static str, message: impl Into<String>) -> Self {
        Self::Classified {
            code,
            message: message.into(),
        }
    }

    /// Return the exact structured failure code, if the producer assigned one.
    pub const fn classification_code(&self) -> Option<&'static str> {
        match self {
            Self::Classified { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Build a [`FormatError::StructuralCount`] for an X12 envelope
    /// count mismatch (`SE`/`GE`/`IEA`).
    pub fn x12_structural_count(message: impl Into<String>) -> Self {
        Self::StructuralCount {
            format: "X12",
            message: message.into(),
        }
    }

    /// Build a [`FormatError::StructuralCount`] for an EDIFACT envelope
    /// count mismatch (`UNT`/`UNZ`).
    pub fn edifact_structural_count(message: impl Into<String>) -> Self {
        Self::StructuralCount {
            format: "EDIFACT",
            message: message.into(),
        }
    }

    /// Build a [`FormatError::FieldPath`] for a writer that could not expand
    /// its output's column names into nested output. `format` names the writer
    /// for the diagnostic; the grammar failure itself is format-independent.
    pub fn field_path(
        format: &'static str,
        source: clinker_record::field_path::FieldPathError,
    ) -> Self {
        Self::FieldPath { format, source }
    }

    /// Build a [`FormatError::StructuralCount`] for an HL7 batch/file
    /// envelope count mismatch (`BTS`/`FTS`).
    pub fn hl7_structural_count(message: impl Into<String>) -> Self {
        Self::StructuralCount {
            format: "HL7",
            message: message.into(),
        }
    }

    /// Build a [`FormatError::StructuralCount`] for a multi-record flat-file
    /// trailer count mismatch (a trailer record type's declared count against
    /// the streamed body count).
    pub fn multi_record_structural_count(message: impl Into<String>) -> Self {
        Self::StructuralCount {
            format: "multi-record",
            message: message.into(),
        }
    }

    /// Build a [`FormatError::StructuralValidation`] for a multi-record
    /// flat-file structural failure that is not a trailer count claim and is
    /// not one independently recoverable unknown-tag row (currently a body
    /// record after the trailer that closes the document).
    pub fn multi_record_structural_validation(message: impl Into<String>) -> Self {
        Self::StructuralValidation {
            format: "multi-record",
            message: message.into(),
        }
    }

    /// `true` only for a [`FormatError::StructuralCount`] — an envelope
    /// trailer's declared count disagreeing with the body the reader
    /// streamed. For the document-DLQ routing decision use
    /// [`FormatError::is_document_structural`], which also admits
    /// [`FormatError::StructuralValidation`].
    pub fn is_structural_count(&self) -> bool {
        matches!(self, Self::StructuralCount { .. })
    }

    /// `true` for the error classes the executor reclassifies from
    /// run-aborting to document-DLQ under `dlq_granularity: document`: a
    /// trailer count mismatch ([`FormatError::StructuralCount`]), a
    /// typed unknown multi-record row ([`FormatError::UnknownRecordType`]), a
    /// non-count structural failure of a multi-record document
    /// ([`FormatError::StructuralValidation`]), or an undeclared repeated field
    /// a self-describing reader detected
    /// ([`FormatError::UndeclaredRepeatedField`]). Every other variant keeps
    /// aborting the run.
    pub fn is_document_structural(&self) -> bool {
        matches!(
            self,
            Self::StructuralCount { .. }
                | Self::UnknownRecordType(_)
                | Self::StructuralValidation { .. }
                | Self::UndeclaredRepeatedField { .. }
        )
    }

    /// `true` only for a [`FormatError::MultiValueDelimiterCollision`] — a CSV
    /// `join_values` `on_conflict: error` collision, which the record-granularity
    /// sink arms route to the DLQ (naming the field and the offending value)
    /// under `Continue` rather than aborting the run the way an `Io`/`Csv` write
    /// failure does. A boolean classifier for that variant; the executor's own
    /// `sink_collision_dlq_entry` destructures the variant directly to build the
    /// DLQ entry, so this predicate is used by tests and by any caller that only
    /// needs the yes/no.
    pub fn is_join_collision(&self) -> bool {
        matches!(
            self,
            Self::MultiValueDelimiterCollision { .. }
                | Self::OutputEncoding {
                    kind: OutputEncodingKind::JoinCollision,
                    ..
                }
        )
    }
}

impl std::error::Error for FormatError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Csv(e) => Some(e),
            Self::FieldPath { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<std::io::Error> for FormatError {
    /// A cancellation carried through an I/O adapter stays a cancellation; any
    /// other error is an I/O failure.
    fn from(e: std::io::Error) -> Self {
        use crate::preparation::{ResourceError, ResourceErrorKind};
        match e.get_ref().and_then(|e| e.downcast_ref::<ResourceError>()) {
            Some(error) if error.kind == ResourceErrorKind::Cancelled => Self::Resource(*error),
            _ => Self::Io(e),
        }
    }
}

impl From<csv::Error> for FormatError {
    fn from(e: csv::Error) -> Self {
        Self::Csv(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_array_display_preserves_remedies_and_bounded_field_context() {
        let excerpt = "x".repeat(47);
        let long_name = format!("{excerpt}🦀{}", "private_suffix".repeat(1_000));
        for (name, displayed_name, field, offset) in [
            ("items", "items", 3, 17),
            (long_name.as_str(), excerpt.as_str(), usize::MAX, usize::MAX),
        ] {
            let error = FormatError::OutputEncoding {
                format: "CSV",
                field,
                offset,
                kind: OutputEncodingKind::Array,
                field_name: OutputFieldName::new(name),
                element: None,
            };
            let message = error.to_string();
            assert!(
                message.starts_with(&format!(
                    "CSV output field {field} ({displayed_name}) at byte {offset}: "
                )),
                "preserves bounded field identity and byte offset: {message}"
            );
            assert!(message.len() <= 384, "bounded diagnostic: {message}");
            assert!(
                message.contains("multiple: true"),
                "preserves the repeated-column remedy: {message}"
            );
            assert!(
                message.contains("CXL") && message.contains("to_string"),
                "preserves the scalar-conversion remedy: {message}"
            );
            assert!(
                message.contains("JSON"),
                "preserves the self-describing output remedy: {message}"
            );
        }
    }

    #[test]
    fn schema_drift_display_names_format_column_and_remedies() {
        let e = FormatError::SchemaDrift {
            format: "fixed-width",
            column: "region".to_string(),
        };
        let msg = e.to_string();
        assert!(msg.contains("fixed-width"), "names the format: {msg}");
        assert!(msg.contains("\"region\""), "names the column: {msg}");
        assert!(
            msg.contains("schema:"),
            "points to the declare-the-column remedy: {msg}"
        );
        assert!(
            msg.contains("JSON"),
            "suggests a self-describing format: {msg}"
        );
    }

    #[test]
    fn schema_drift_disposes_through_the_write_error_path_not_the_document_dlq() {
        // SchemaDrift must NOT be reclassified to the document-level DLQ: it
        // is a per-record write failure that disposes through
        // `push_write_error` under the configured error strategy.
        let e = FormatError::SchemaDrift {
            format: "CSV",
            column: "x".to_string(),
        };
        assert!(!e.is_document_structural());
        assert!(!e.is_structural_count());
    }

    #[test]
    fn undeclared_repeated_field_display_names_field_and_remedies() {
        let e = FormatError::UndeclaredRepeatedField {
            format: "XML",
            field: "Tag".to_string(),
        };
        let msg = e.to_string();
        assert!(msg.contains("XML"), "names the format: {msg}");
        assert!(msg.contains("\"Tag\""), "names the field: {msg}");
        assert!(
            msg.contains("multiple: true"),
            "points to the collect remedy: {msg}"
        );
        assert!(
            msg.contains("split_to_rows"),
            "points to the fan-out remedy: {msg}"
        );
    }

    #[test]
    fn undeclared_repeated_field_is_document_structural() {
        // Routed to the document-level DLQ under `dlq_granularity: document`
        // (dead-lettered, not fatal), mirroring the other reader-detected
        // structural failures; it aborts loudly otherwise rather than dropping
        // values silently. It is not a trailer count claim.
        let e = FormatError::UndeclaredRepeatedField {
            format: "JSON",
            field: "a.b".to_string(),
        };
        assert!(e.is_document_structural());
        assert!(!e.is_structural_count());
    }
}
