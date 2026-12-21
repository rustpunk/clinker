//! Source schema resolution, `use:` path resolution, and CXL typechecking helpers.

use super::composition::{
    BodyReads, ResolveSite, conversion_method, nameable_columns, port_column_type,
    refuse_undeclared, resolve_against_row,
};
use super::reshape_cull::CULL_RULE_PARSE_PREFIX;
use super::validation::fold_body_config;
use crate::config::composition::CompositionSymbolTable;
use crate::config::pipeline_node::OnUnmapped;
use crate::config::transform::LogDirective;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan};
use clinker_format::{Column, SourceSchema};
use clinker_record::owned_storage::SharedStorage;
use cxl::ast::Statement;
use cxl::typecheck::{
    AggregateMode, CarriedColumn, ColumnLookup, PortAccess, PortOrigin, QualifiedField, Row, Type,
    TypedProgram,
};
use indexmap::IndexMap;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Resolve a `use:` path to a symbol table key.
///
/// Tries two strategies:
/// 1. Resolve relative to `origin_dir` (workspace-relative directory
///    of the file containing the `use:` reference).
/// 2. Try the normalized path directly against the symbol table.
///
/// Falls back to the normalized path for the E103 diagnostic.
pub(crate) fn resolve_use_path(
    use_path: &Path,
    origin_dir: &Path,
    workspace_root: &Path,
    symbol_table: &CompositionSymbolTable,
) -> PathBuf {
    if use_path.is_absolute() {
        let rel = use_path
            .strip_prefix(workspace_root)
            .unwrap_or(use_path)
            .to_path_buf();
        if symbol_table.contains_key(&rel) {
            return rel;
        }
        return rel;
    }

    // Strategy 1: resolve relative to origin_dir.
    let joined = origin_dir.join(use_path);
    let normalized = normalize_path(&joined);
    if symbol_table.contains_key(&normalized) {
        return normalized;
    }

    // Strategy 2: try just normalizing the use_path itself.
    let direct = normalize_path(use_path);
    if symbol_table.contains_key(&direct) {
        return direct;
    }

    // Strategy 3: try matching by filename across all symbol table keys.
    if let Some(filename) = use_path.file_name() {
        for key in symbol_table.keys() {
            if key.file_name() == Some(filename) {
                return key.clone();
            }
        }
    }

    // Fallback: return the normalized resolved path for error messages.
    normalized
}

/// Normalize a path by resolving `.` and `..` without filesystem access.
fn normalize_path(path: &Path) -> PathBuf {
    let mut components = Vec::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                components.pop();
            }
            c => components.push(c),
        }
    }
    components.iter().collect()
}

// ─── Upstream schema helpers ────────────────────────────────────────

/// Build a runtime `SharedStorage<Schema>` from an iterator of column names,
/// stamping engine-stamp metadata on every column whose name begins
/// with a recognized engine prefix:
///
/// - `$ck.aggregate.<aggregate_name>` — synthetic group-index column
///   emitted by a relaxed aggregate. Stamped
///   [`FieldMetadata::AggregateGroupIndex`].
/// - `$ck.<source_field>` — source-CK shadow column. Stamped
///   [`FieldMetadata::SourceCorrelation`].
/// - `$widened` — `auto_widen` sidecar absorber. Stamped
///   [`FieldMetadata::WidenedSidecar`].
/// - `$source.file` — per-record source-file lineage stamp. Stamped
///   [`FieldMetadata::SourceFile`].
/// - `$source.name` — per-record Source-node identity stamp. Stamped
///   [`FieldMetadata::SourceName`].
///
/// The aggregate prefix is checked first because `$ck.aggregate.x`
/// also matches the generic `$ck.` prefix; misordering would mis-
/// classify aggregate columns as source-CK shadows.
///
/// Mirrors the deduction in `lower_node_to_plan_node`'s
/// `schema_from_bound` closure so a composition body's port-synthetic
/// Source carries the same marker.
pub(crate) fn schema_from_field_names<'a, I>(names: I) -> SharedStorage<clinker_record::Schema>
where
    I: IntoIterator<Item = &'a str>,
{
    use clinker_record::{FieldMetadata, SchemaBuilder};
    let mut builder = SchemaBuilder::new();
    for name in names {
        builder = if let Some(aggregate_name) = name.strip_prefix("$ck.aggregate.") {
            builder.with_field_meta(name, FieldMetadata::aggregate_group_index(aggregate_name))
        } else if let Some(field) = name.strip_prefix("$ck.") {
            builder.with_field_meta(name, FieldMetadata::source_correlation(field))
        } else if name == crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN {
            builder.with_field_meta(name, FieldMetadata::widened_sidecar())
        } else if name == crate::config::pipeline_node::SOURCE_FILE_COLUMN {
            builder.with_field_meta(name, FieldMetadata::source_file())
        } else if name == crate::config::pipeline_node::SOURCE_NAME_COLUMN {
            builder.with_field_meta(name, FieldMetadata::source_name())
        } else if name == crate::config::pipeline_node::SOURCE_EVENT_TIME_COLUMN {
            builder.with_field_meta(name, FieldMetadata::source_event_time())
        } else {
            builder.with_field(name)
        };
    }
    builder.build()
}

/// Resolve a source's unified [`SourceSchema`] to the effective ordered column
/// list its runtime row is seeded from:
///
/// - `Columns` — the declared single-record columns directly.
/// - `MultiRecord` — the discriminator-led superset over every record type
///   (matching the multi-record reader's static superset schema).
/// - `File` — the external `.schema.yaml`, loaded and resolved at compile time
///   (an I/O or parse failure emits E157 and seeds no columns).
/// - `Generated` — engine-synthesized positional columns (EDI/HL7/SWIFT),
///   synthesized here at compile time from the source's declared format and its
///   count options via [`generated_source_columns`], so a Generated source's
///   typechecked row carries exactly the columns the runtime reader emits.
pub(super) fn resolve_source_columns(
    schema: &SourceSchema,
    format: &crate::config::InputFormat,
    name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> Vec<Column> {
    match schema {
        SourceSchema::Columns(cols) => cols.clone(),
        SourceSchema::MultiRecord { record_types, .. } => {
            clinker_format::multi_record_superset(record_types)
        }
        SourceSchema::Generated(_) => generated_source_columns(format),
        SourceSchema::File(path) => {
            match crate::schema::load_source_schema(std::path::Path::new(path)) {
                Ok(inner) => resolve_source_columns(&inner, format, name, span, diags),
                Err(e) => {
                    diags.push(Diagnostic::error(
                        "E157",
                        format!(
                            "source {name:?} declares an external schema file {path:?} that \
                             failed to load: {e}"
                        ),
                        LabeledSpan::primary(span, String::new()),
                    ));
                    Vec::new()
                }
            }
        }
    }
}

/// Synthesize the engine-generated positional columns for a
/// [`SourceSchema::Generated`] source from its declared EDI-family format and
/// count options. This is the compile-time twin of the runtime reader's own
/// schema synthesis — both draw the layout from the same
/// `clinker_format::*_generated_columns` functions — so a Generated source's
/// typechecked row carries exactly the columns the reader emits at runtime
/// (`seg_id`/`e01…` for EDIFACT/X12, `f01…`/split leaves for HL7,
/// `block,tag,value` for SWIFT). A non-EDI format cannot carry a `generated`
/// schema (config validation rejects that with E159 before this runs), so its
/// arm synthesizes nothing.
fn generated_source_columns(format: &crate::config::InputFormat) -> Vec<Column> {
    use crate::config::InputFormat;
    match format {
        InputFormat::Edifact(opts) => {
            let max = opts
                .as_ref()
                .and_then(|o| o.max_elements)
                .unwrap_or(clinker_format::EDIFACT_DEFAULT_MAX_ELEMENTS);
            clinker_format::edifact_generated_columns(max)
        }
        InputFormat::X12(opts) => {
            let max = opts
                .as_ref()
                .and_then(|o| o.max_elements)
                .unwrap_or(clinker_format::X12_DEFAULT_MAX_ELEMENTS);
            clinker_format::x12_generated_columns(max)
        }
        InputFormat::Hl7(opts) => {
            let max = opts
                .as_ref()
                .and_then(|o| o.max_fields)
                .unwrap_or(clinker_format::HL7_DEFAULT_MAX_FIELDS);
            let splits = opts
                .as_ref()
                .map(|o| o.resolved_splits())
                .unwrap_or_default();
            clinker_format::hl7_generated_columns(max, &splits)
        }
        InputFormat::Swift(_) => clinker_format::swift_generated_columns(),
        InputFormat::Csv(_)
        | InputFormat::Json(_)
        | InputFormat::Xml(_)
        | InputFormat::FixedWidth(_) => Vec::new(),
    }
}

/// Build the `Row.declared` map for a Source from its author-declared
/// `schema:` block, tail-appending engine-stamped columns:
///
/// - One `$ck.<field>` shadow column per field listed in the source's
///   own `correlation_key:`. Each shadow column is typed identically
///   to the user-declared field of the same name.
/// - One `$widened` sidecar absorber (typed `Any`, carries
///   `Value::Map`) when `on_unmapped: auto_widen` is the source's
///   policy. Tail-append preserves user-declared positional indices
///   while keeping the planner's view aligned with the runtime
///   reader's emitted schema — the dispatch canonicalize invariant
///   holds because `$widened` is engine-stamped.
///
/// Returns the column map paired with a list of `correlation_key`
/// field names that did NOT appear in `decl.columns`. The caller emits
/// E153 for each such name — every CK field a source declares MUST be
/// in that source's own schema.
pub(super) fn columns_from_decl(
    columns: &[Column],
    correlation_key: Option<&crate::config::CorrelationKey>,
    on_unmapped: &OnUnmapped,
) -> (IndexMap<QualifiedField, Type>, Vec<String>) {
    let mut cols: IndexMap<QualifiedField, Type> = columns
        .iter()
        .map(|c| (QualifiedField::bare(c.name.as_str()), c.bound_type()))
        .collect();
    // Engine-stamped tail order: `$ck.<field>` shadow columns first,
    // then the `$widened` sidecar, then `$source.file`, then
    // `$source.name`, then `$source.event_time`. The order is load-
    // bearing — CK-aligned aggregate / combine propagation walks the
    // schema expecting `$ck.*` immediately after declared columns;
    // pushing `$widened` between them would break that propagation.
    // Sources with `auto_widen` get `$widened` after every `$ck.<field>`
    // slot; the `$source.*` lineage columns live outside the CK
    // lattice and tail-append after `$widened`. The same order is
    // replayed by `executor::mod::ingest_source_into_stream` when it
    // widens the runtime reader schema, so the planner's view stays
    // positionally aligned with the actual records flowing through
    // dispatch.
    let mut missing: Vec<String> = Vec::new();
    if let Some(ck) = correlation_key {
        for field in ck.fields() {
            match columns
                .iter()
                .find(|c| c.name.as_str() == field)
                .map(|c| c.bound_type())
            {
                Some(ty) => {
                    let shadow_name = format!("$ck.{field}");
                    cols.insert(QualifiedField::bare(shadow_name), ty);
                }
                None => missing.push(field.to_string()),
            }
        }
    }
    if on_unmapped.reserves_widened_sidecar() {
        cols.insert(
            QualifiedField::bare(crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN),
            Type::Any,
        );
    }
    cols.insert(
        QualifiedField::bare(crate::config::pipeline_node::SOURCE_FILE_COLUMN),
        Type::String,
    );
    cols.insert(
        QualifiedField::bare(crate::config::pipeline_node::SOURCE_NAME_COLUMN),
        Type::String,
    );
    cols.insert(
        QualifiedField::bare(crate::config::pipeline_node::SOURCE_EVENT_TIME_COLUMN),
        Type::Int,
    );
    (cols, missing)
}

pub(super) fn upstream_schema<'a>(
    input: &crate::config::node_header::NodeInput,
    schemas: &'a HashMap<String, Row>,
) -> Option<&'a Row> {
    schemas.get(input_target(input))
}

pub(super) fn input_target(input: &crate::config::node_header::NodeInput) -> &str {
    match input {
        crate::config::node_header::NodeInput::Single(s) => s.as_str(),
        crate::config::node_header::NodeInput::Port { node, .. } => node.as_str(),
    }
}

/// Extract the target node name from a `NodeInput` (for E108 checks).
pub(super) fn upstream_target_name(input: &crate::config::node_header::NodeInput) -> Option<&str> {
    Some(input_target(input))
}

/// The invariant context a CXL program is typechecked against: node label
/// (diagnostic attribution), upstream `schema`, aggregate `mode`, diagnostic
/// `span`, and the `scoped_vars` registry. Bundled so the synthesizing entry
/// points ([`typecheck_parsed_program`], [`typecheck_cull_rule`]) stay below
/// clippy's argument threshold and share one context value across a node's
/// several rule-level checks; the program-specific inputs (AST, node count,
/// display source) stay direct arguments.
pub(super) struct CxlTypecheckCtx<'a> {
    /// The node the program belongs to, as the author named it.
    pub(super) node: &'a str,
    /// The node and the part of it the program compiles, for diagnostics
    /// (`"t1"`, `"r (branch high)"`, `"t1:log[0]:condition"`).
    pub(super) node_name: &'a str,
    pub(super) schema: &'a Row,
    pub(super) mode: &'a AggregateMode,
    pub(super) span: Span,
    pub(super) scoped_vars: &'a cxl::resolve::ScopedVarsRegistry,
    /// How the author wrote the program, so a help that rewrites one of
    /// its lines prints the author's YAML.
    pub(super) authored: Authored<'a>,
    /// How the program is built from the text it was parsed from.
    pub(super) text: ProgramText,
    /// Workspace-relative author path of the composition body being bound.
    pub(super) body_file: Option<&'a str>,
}

/// A CXL program to typecheck: its text, and how the author wrote it.
#[derive(Clone, Copy)]
pub(super) struct CxlSource<'a> {
    pub(super) text: &'a str,
    pub(super) authored: Authored<'a>,
    pub(super) body_file: Option<&'a str>,
}

/// How the author wrote the program a [`CxlTypecheckCtx`] typechecks. A
/// help that prints one of its lines rewritten (the E200 for a column that
/// may be empty) prints what the author wrote, under the key they wrote it
/// under, and never the program the planner synthesized around it.
#[derive(Clone, Copy)]
pub(super) enum Authored<'a> {
    /// The program is the author's `cxl:` block as written.
    Program,
    /// The program wraps one authored expression, `text`, written under the
    /// YAML key `key` (a Route branch, a Reshape `when:`, a log
    /// `condition:`, a Cull rule, a Reshape `set` or `overrides` entry);
    /// `text` starts at byte `at` of the program's source.
    Expression {
        key: &'a str,
        text: &'a str,
        at: usize,
    },
    /// The program is the planner's own; no line of it is the author's.
    Synthesized,
}

/// The engine-supplied opening of a gate's program: the transform's `use`
/// declarations, plus how many statements they contribute.
pub(super) struct GatePrelude {
    /// CXL source prepended to the authored predicate.
    pub(super) source: String,
    /// Statements the prelude itself contributes, counted by parsing the
    /// rendered prelude so the count cannot drift from what is prepended.
    pub(super) statements: usize,
}

/// The `use` declarations of a program, rendered back as CXL source.
///
/// Reconstructed from the parsed statements rather than sliced out of the
/// authored text, so an alias reaches a gate in the one canonical spelling
/// regardless of how it was written.
pub(super) fn module_use_prelude(source: &str) -> GatePrelude {
    let parsed = cxl::parser::Parser::parse(source);
    let mut prelude = String::new();
    for statement in &parsed.ast.statements {
        if let Statement::UseStmt { path, alias, .. } = statement {
            prelude.push_str("use ");
            let segments: Vec<&str> = path.iter().map(AsRef::as_ref).collect();
            prelude.push_str(&segments.join("."));
            if let Some(alias) = alias {
                prelude.push_str(" as ");
                prelude.push_str(alias);
            }
            prelude.push('\n');
        }
    }
    let statements = cxl::parser::Parser::parse(&prelude).ast.statements.len();
    GatePrelude {
        source: prelude,
        statements,
    }
}

/// The statements a gate's author actually wrote.
///
/// The compiled program opens with the transform's `use` declarations, and
/// those are the engine's doing, not the author's — counting them would reject
/// every gate in a transform that imports a module. Only that leading prelude
/// is discounted, by length: a `use` written into the gate itself lands past
/// the predicate, is a statement the gate's evaluator was never allocated to
/// run, and counting it is what lets the guard refuse it.
pub(super) fn authored_gate_statements(statements: &[Statement], prelude: &GatePrelude) -> usize {
    statements.len().saturating_sub(prelude.statements)
}

/// Columns named in the E374 message before it stops listing them.
///
/// A wide row would otherwise put hundreds of names between the author and the
/// correction at the end of the sentence.
const LOG_FIELD_ROW_LISTING_LIMIT: usize = 12;

/// Refuse a requested log field the transform's input record cannot carry.
///
/// `fields` is the only channel by which record data reaches an event, so a
/// selector matching no column publishes an event with the attribute missing
/// rather than the value the author asked for — which reads exactly like a run
/// where nothing had that value. Dispatch fires before the transform's own
/// program runs, for `per_record` and `on_error` alike, so the row a selector
/// must name is the input row, not the projected output.
///
/// Only a closed row decides this. Every row the bind walk produces is closed
/// (a composition body binds against its caller's row), so an open row reaches
/// here only from a caller that builds one; a selector against it is not
/// decidable and stays with the runtime miss counter this check backs up.
pub(super) fn log_field_diagnostics(
    node_name: &str,
    directives: &[LogDirective],
    upstream: &Row,
    span: Span,
    body_file: Option<&str>,
) -> Vec<Diagnostic> {
    let mut diags = Vec::new();
    for (index, directive) in directives.iter().enumerate() {
        let Some(fields) = &directive.fields else {
            continue;
        };
        for field in fields {
            if let Some(refused) = refuse_undeclared(upstream, node_name, field, span, body_file) {
                diags.push(refused);
                continue;
            }
            if !matches!(upstream.lookup(field), ColumnLookup::Unknown) {
                continue;
            }
            // Only columns this node may name: a caller column a composition
            // port carries undeclared would lead to E169 if requested.
            let mut names = nameable_columns(upstream)
                .into_iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            let elided = names.len().saturating_sub(LOG_FIELD_ROW_LISTING_LIMIT);
            names.truncate(LOG_FIELD_ROW_LISTING_LIMIT);
            let mut listing = names
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ");
            if listing.is_empty() {
                listing = "no columns at all".to_string();
            } else if elided > 0 {
                listing.push_str(&format!(" and {elided} more"));
            }
            let correction = match nearest_column(field, upstream) {
                Some(suggestion) => format!("write `fields: [{suggestion}]`"),
                None => "request a column the input row declares".to_string(),
            };
            diags.push(Diagnostic::error(
                "E374",
                format!(
                    "transform `{node_name}` log[{index}].fields requests `{field}`, which the \
                     input record does not carry; the upstream row has {listing} — {correction}"
                ),
                LabeledSpan::primary(span, "log fields".to_string()),
            ));
        }
    }
    diags
}

/// The declared column an unmatched selector most likely meant, if any,
/// among the columns the node may name.
///
/// Folding case and separators out before measuring is what lets `orderId`
/// reach `order_id`: the two differ by an underscore and a capital, which is
/// two edits on the raw spelling and none on the folded one.
fn nearest_column(field: &str, upstream: &Row) -> Option<String> {
    fn fold(value: &str) -> String {
        value
            .to_lowercase()
            .chars()
            .filter(|c| *c != '_' && *c != '-')
            .collect()
    }
    let folded = fold(field);
    let threshold = 1 + folded.len() / 8;
    nameable_columns(upstream)
        .into_iter()
        .filter_map(|column| {
            let name = column.to_string();
            let distance =
                cxl::resolve::levenshtein::levenshtein_bounded(&folded, &fold(&name), threshold)?;
            Some((distance, name))
        })
        .min_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)))
        .map(|(_, name)| name)
}

/// Parse, resolve and typecheck one CXL program of node `node` against
/// `schema`. `node_name` labels the program in diagnostics. A failure is one
/// or more diagnostics: E169 once per column a composition port carries
/// undeclared, otherwise the one parse, resolve or type error.
pub(super) fn typecheck_cxl(
    node: &str,
    node_name: &str,
    source: CxlSource<'_>,
    schema: &Row,
    mode: AggregateMode,
    span: Span,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
) -> Result<TypedProgram, Vec<Diagnostic>> {
    let CxlSource {
        text: source,
        authored,
        body_file,
    } = source;
    let parse_result = cxl::parser::Parser::parse(source);
    if !parse_result.errors.is_empty() {
        let messages: Vec<String> = parse_result
            .errors
            .iter()
            .map(|e| e.message.clone())
            .collect();
        return Err(vec![Diagnostic::error(
            "E202",
            format!("CXL parse error in {node_name:?}: {}", messages.join("; ")),
            LabeledSpan::primary(span, String::new()),
        )]);
    }
    let ctx = CxlTypecheckCtx {
        node,
        node_name,
        schema,
        mode: &mode,
        span,
        scoped_vars,
        authored,
        text: ProgramText::AsParsed,
        body_file,
    };
    typecheck_parsed_program(
        &ctx,
        parse_result.ast,
        parse_result.node_count,
        std::sync::Arc::from(source),
    )
}

/// Turn CXL name-resolution failures into one plan diagnostic, keeping the
/// resolver's own code and help when it carries them.
///
/// A resolver diagnostic may name its own code as a `[CODE]` message prefix —
/// E173 does, for a composition body reading a parent-scope var its
/// `_compose.scoped_vars` schema does not opt into. Wrapping every failure as
/// E203 published two contradicting codes in one report (an E203 header over
/// an `[E173]` message, with a pointer to the E203 page) and dropped the
/// resolver's `help`, which for E173 is the line naming the exact field to add.
///
/// A code heads the report only when every failure names it. A mixed batch
/// stays E203, and each sub-failure that named a code has it restated after
/// the message rather than bracketed in front of it: the bracketed form is how
/// a code announces itself as *the* code of a report, so leaving one there
/// under an E203 header reproduced the same contradiction one layer down.
///
/// `context` names the failing node and is kept on both paths — a pipeline
/// with more than one composition body is otherwise unactionable, since a
/// lifted diagnostic carries no span that would identify which body to edit.
pub(super) fn resolve_failure_diagnostic(
    context: &str,
    diags: Vec<cxl::resolve::ResolveDiagnostic>,
    span: Span,
) -> Diagnostic {
    /// Split a resolver message into the registered `[CODE]` it names for
    /// itself, if any, and the message body without that prefix.
    fn split_own_code(message: &str) -> (Option<&str>, &str) {
        let Some((code, body)) = message
            .strip_prefix('[')
            .and_then(|rest| rest.split_once(']'))
        else {
            return (None, message);
        };
        if clinker_core_types::diagnostic::is_registered(code) {
            (Some(code), body.trim_start())
        } else {
            (None, message)
        }
    }

    let split: Vec<(Option<&str>, &str)> =
        diags.iter().map(|d| split_own_code(&d.message)).collect();
    let shared_code = split
        .first()
        .and_then(|(code, _)| *code)
        .filter(|code| split.iter().all(|(c, _)| *c == Some(*code)));

    let joined = split
        .iter()
        .map(|(code, body)| match code {
            // Restated only where it is not already the report's own code,
            // which would say it twice.
            Some(c) if shared_code.is_none() => format!("{body} ({c})"),
            _ => (*body).to_owned(),
        })
        .collect::<Vec<_>>()
        .join("; ");

    let helps: Vec<String> = diags.iter().filter_map(|d| d.help.clone()).collect();
    let diag = Diagnostic::error(
        shared_code.unwrap_or("E203"),
        format!("{context}: {joined}"),
        LabeledSpan::primary(span, String::new()),
    );
    if helps.is_empty() {
        diag
    } else {
        diag.with_help(helps.join("; "))
    }
}

/// Resolve + typecheck an already-parsed CXL `program` against `schema`,
/// attaching `source` as the typed program's display text.
///
/// Split out from [`typecheck_cxl`] so callers that synthesize a program
/// directly (rather than from one source string) can enter after parse —
/// notably `bind_cull`, which OR-combines each rule's independently parsed
/// predicate at the AST level. `node_count` must exceed every `NodeId` in
/// `program` (the resolver/typechecker size their per-node side-tables by
/// it); a synthesizing caller is responsible for keeping ids dense and
/// below it.
///
/// Inside a composition body, `source` is also the text the program was
/// parsed from (see [`ProgramText`]): a help that rewrites one of its lines
/// is checked by compiling the text with the line rewritten.
/// `program` (the resolver/typechecker size their per-node side-tables by
/// it); a synthesizing caller is responsible for keeping ids dense and
/// below it.
///
/// Inside a composition body, `source` is also the text the program was
/// parsed from (see [`ProgramText`]): a help that rewrites one of its lines
/// is checked by compiling the text with the line rewritten.
pub(super) fn typecheck_parsed_program(
    ctx: &CxlTypecheckCtx<'_>,
    program: cxl::ast::Program,
    node_count: u32,
    source: Arc<str>,
) -> Result<TypedProgram, Vec<Diagnostic>> {
    let CxlTypecheckCtx {
        node,
        node_name,
        schema,
        mode,
        span,
        scoped_vars,
        authored,
        text,
        body_file,
    } = *ctx;
    // Field names for CXL resolve. In the non-combine case all fields are
    // bare; in the combine case qualified fields collapse to their `.name` —
    // the resolver only needs to know which identifiers are "field-like",
    // and combine bodies address qualified fields via
    // `Expr::QualifiedFieldRef` (handled in typecheck/pass.rs, not resolve).
    let context = format!("CXL name resolution failed in {node_name:?}");
    let site = ResolveSite {
        node,
        context: &context,
        span,
        body_file,
    };
    let resolved = resolve_against_row(
        site,
        program,
        node_count,
        schema,
        &scoped_vars.module_exports,
        scoped_vars,
    )?;
    // The composition-body checks walk the program once, and only inside a
    // body: outside one no column carries a mark.
    let reads = if schema.in_body_scope() {
        BodyReads::collect(&resolved)
    } else {
        BodyReads::default()
    };
    let refused = reads.refused(schema, node, span, body_file);
    if !refused.is_empty() {
        return Err(refused);
    }
    let plain = |errors: &[&cxl::typecheck::TypeDiagnostic]| -> Vec<Diagnostic> {
        let joined = errors
            .iter()
            .map(|d| d.message.as_str())
            .collect::<Vec<_>>()
            .join("; ");
        let helps: Vec<&str> = errors.iter().filter_map(|d| d.help.as_deref()).collect();
        let diag = Diagnostic::error(
            "E200",
            format!("CXL type error in {node_name:?}: {joined}"),
            LabeledSpan::primary(span, String::new()),
        );
        vec![if helps.is_empty() {
            diag
        } else {
            diag.with_help(helps.join("; "))
        }]
    };
    match cxl::typecheck::pass::type_check_returning_program(
        resolved,
        schema,
        mode.clone(),
        scoped_vars,
    ) {
        Ok(mut typed) => {
            fold_body_config(&mut typed, scoped_vars);
            Ok(typed.with_source(source))
        }
        Err((diags, resolved)) => Err(body_type_errors(
            &FailedProgram {
                recheck: Recheck {
                    site,
                    program: &resolved.program,
                    node_count,
                    row: schema,
                    mode,
                    module_exports: &scoped_vars.module_exports,
                    scoped_vars,
                },
                reads: &reads,
                authored,
                parsed: &source,
                text,
            },
            &diags,
            plain,
        )),
    }
}

/// How the program a [`CxlTypecheckCtx`] typechecks is built from the text
/// it was parsed from, so a fix pasted into that text compiles as the
/// program would.
#[derive(Clone, Copy)]
pub(super) enum ProgramText {
    /// The program is the text as parsed.
    AsParsed,
    /// The text is [`CULL_RULE_PARSE_PREFIX`] and one Cull rule; the
    /// program reads the rule's predicate `or false` (see
    /// [`typecheck_cull_rule`]).
    CullRule,
}

/// A body program that failed to typecheck, with what its errors are
/// worded and their fixes checked against.
pub(super) struct FailedProgram<'a> {
    /// The program as it failed, to typecheck again with columns retyped.
    pub(super) recheck: Recheck<'a>,
    pub(super) reads: &'a BodyReads,
    pub(super) authored: Authored<'a>,
    /// The text the program was parsed from; the reads' spans address it.
    pub(super) parsed: &'a str,
    pub(super) text: ProgramText,
}

impl FailedProgram<'_> {
    /// Whether `parsed`, the program's text with a fix pasted in, compiles
    /// against the row the program failed against, under the same name and
    /// type rules.
    fn compiles(&self, parsed: &str) -> bool {
        let built;
        let program_text = match self.text {
            ProgramText::AsParsed => parsed,
            ProgramText::CullRule => {
                let Some(rule) = parsed.strip_prefix(CULL_RULE_PARSE_PREFIX) else {
                    return false;
                };
                built = format!("{CULL_RULE_PARSE_PREFIX}({rule}) or false");
                &built
            }
        };
        let parsed = cxl::parser::Parser::parse(program_text);
        if !parsed.errors.is_empty() {
            return false;
        }
        let recheck = &self.recheck;
        let Ok(resolved) = resolve_against_row(
            recheck.site,
            parsed.ast,
            parsed.node_count,
            recheck.row,
            recheck.module_exports,
            recheck.scoped_vars,
        ) else {
            return false;
        };
        if recheck.row.in_body_scope()
            && !BodyReads::collect(&resolved)
                .refused(
                    recheck.row,
                    recheck.site.node,
                    recheck.site.span,
                    recheck.site.body_file,
                )
                .is_empty()
        {
            return false;
        }
        cxl::typecheck::pass::type_check_with_mode_and_vars(
            resolved,
            recheck.row,
            recheck.mode.clone(),
            recheck.scoped_vars,
        )
        .is_ok()
    }

    /// Where a help finds the author's line to rewrite, for errors spanning
    /// `within`.
    fn line<'w>(&'w self, within: &'w [cxl::lexer::Span]) -> AuthoredLine<'w> {
        AuthoredLine {
            authored: self.authored,
            source: self.parsed,
            within,
            row: self.recheck.row,
        }
    }
}

/// The diagnostics for the type errors `diags` of a program, `failed`.
///
/// Inside a composition body an error that reads a column its port
/// declares `any` is the call's (see [`caller_typed_type_error`]), and one
/// that only fails because a `{ nullable: T }` column may be empty is the
/// composition's (see [`possibly_empty_errors`]); `plain` words every other
/// error as the node's own. Every program a body typechecks reaches its
/// errors through here, so no site can word them another way.
pub(super) fn body_type_errors(
    failed: &FailedProgram<'_>,
    diags: &[cxl::typecheck::TypeDiagnostic],
    plain: impl FnOnce(&[&cxl::typecheck::TypeDiagnostic]) -> Vec<Diagnostic>,
) -> Vec<Diagnostic> {
    let errors: Vec<&cxl::typecheck::TypeDiagnostic> =
        diags.iter().filter(|d| !d.is_warning).collect();
    let errors = if errors.is_empty() {
        diags.iter().collect()
    } else {
        errors
    };
    let schema = failed.recheck.row;
    if !schema.in_body_scope() {
        return plain(&errors);
    }
    // An error inside an expression that reads a column the port declares
    // `any` is this call's: the node sees the type the call provides, so the
    // author has to learn that first. Every other error is the node's own.
    let mut out: Vec<Diagnostic> = Vec::new();
    let mut by_column: Vec<CallerTypedErrors<'_>> = Vec::new();
    let mut rest: Vec<&cxl::typecheck::TypeDiagnostic> = Vec::new();
    for error in errors {
        match failed.reads.caller_typed_in(schema, error.span) {
            Some((field, provided, column)) => {
                match by_column.iter_mut().find(|seen| seen.field == field) {
                    Some(seen) => {
                        seen.details.push(&error.message);
                        seen.within.push(error.span);
                    }
                    None => by_column.push(CallerTypedErrors {
                        field,
                        provided,
                        column,
                        details: vec![&error.message],
                        within: vec![error.span],
                    }),
                }
            }
            None => rest.push(error),
        }
    }
    for errors in &by_column {
        out.push(caller_typed_type_error(failed, errors));
    }
    if let Some(blamed) = possibly_empty_errors(failed, &rest) {
        out.extend(blamed);
        return out;
    }
    if !rest.is_empty() {
        out.extend(plain(&rest));
    }
    out
}

/// A body row column whose input port declares it `{ nullable: T }` with a
/// concrete `T`.
pub(super) struct MayBeEmpty {
    pub(super) field: QualifiedField,
    /// The port's declaration, `{ nullable: T }`: the column's type in the
    /// row the body is checked against.
    declared: Type,
    column: CarriedColumn,
}

/// The columns of a body row that a port declares `{ nullable: T }` with a
/// concrete `T`: a body is checked as if each could be empty.
fn may_be_empty_by_port(row: &Row) -> Vec<MayBeEmpty> {
    if !row.in_body_scope() {
        return Vec::new();
    }
    row.carried_columns()
        .filter(|(_, ty, column)| {
            column.access == PortAccess::Declared
                && matches!(ty, Type::Nullable(inner) if !matches!(inner.as_ref(), Type::Any))
        })
        .map(|(field, ty, column)| MayBeEmpty {
            field: field.clone(),
            declared: ty.clone(),
            column: column.clone(),
        })
        .collect()
}

/// A body program that failed to typecheck against `row`, kept to
/// typecheck again with some of `row`'s columns retyped: whether it then
/// passes tells which column's type failed it.
pub(super) struct Recheck<'a> {
    pub(super) site: ResolveSite<'a>,
    /// The program's syntax tree, handed back by the type check that
    /// failed: a program that compiles is never kept for a recheck.
    pub(super) program: &'a cxl::ast::Program,
    pub(super) node_count: u32,
    pub(super) row: &'a Row,
    pub(super) mode: &'a AggregateMode,
    pub(super) module_exports: &'a HashMap<String, cxl::resolve::ModuleExports>,
    pub(super) scoped_vars: &'a cxl::resolve::ScopedVarsRegistry,
}

impl Recheck<'_> {
    /// Whether the program typechecks once each column of `retyped` has the
    /// type given with it, every other column keeping its type.
    fn passes_with(&self, retyped: &[(&QualifiedField, Type)]) -> bool {
        let columns: IndexMap<QualifiedField, Type> = self
            .row
            .fields()
            .map(|(field, ty)| {
                let ty = retyped
                    .iter()
                    .find(|(column, _)| *column == field)
                    .map_or_else(|| ty.clone(), |(_, retyped)| retyped.clone());
                (field.clone(), ty)
            })
            .collect();
        // Built outside a body scope: the program's names were already
        // checked against `row`, and this check is about types only.
        let row = Row::from_parts(columns, self.row.declared_span, self.row.tail.clone());
        let Ok(resolved) = resolve_against_row(
            self.site,
            self.program.clone(),
            self.node_count,
            &row,
            self.module_exports,
            self.scoped_vars,
        ) else {
            return false;
        };
        cxl::typecheck::pass::type_check_with_mode_and_vars(
            resolved,
            &row,
            self.mode.clone(),
            self.scoped_vars,
        )
        .is_ok()
    }

    /// Whether the program typechecks once every column in `never_empty` is
    /// known never to be empty: then the column's possible emptiness is
    /// what the node does not handle.
    fn passes_when_never_empty(&self, never_empty: &[&MayBeEmpty]) -> bool {
        let retyped: Vec<(&QualifiedField, Type)> = never_empty
            .iter()
            .map(|empty| (&empty.field, empty.declared.unwrap_nullable().clone()))
            .collect();
        self.passes_with(&retyped)
    }
}

/// The E200s for a body program whose type errors `plain` come from a
/// column its input port declares `{ nullable: T }` that it does not handle
/// being empty: one per column whose possible emptiness fails it. `None`
/// when the errors are not about an empty value, or when no column the
/// program reads can be blamed; the caller then reports the errors as they
/// are.
fn possibly_empty_errors(
    failed: &FailedProgram<'_>,
    plain: &[&cxl::typecheck::TypeDiagnostic],
) -> Option<Vec<Diagnostic>> {
    let recheck = &failed.recheck;
    let empty_by_port = may_be_empty_by_port(recheck.row);
    if plain.is_empty()
        || empty_by_port.is_empty()
        || !recheck.passes_when_never_empty(&empty_by_port.iter().collect::<Vec<_>>())
    {
        return None;
    }
    let detail = plain
        .iter()
        .map(|d| d.message.as_str())
        .collect::<Vec<_>>()
        .join("; ");
    let within: Vec<cxl::lexer::Span> = plain.iter().map(|d| d.span).collect();
    // Blame a column only when its possible emptiness is what fails the
    // node: one that, never empty on its own, lets the node compile. When
    // no single column does, the columns the failing expressions read are
    // needed together.
    let candidates = failed
        .reads
        .possibly_empty_in(recheck.row, &empty_by_port, &within);
    let on_their_own: Vec<&MayBeEmpty> = candidates
        .iter()
        .copied()
        .filter(|empty| candidates.len() == 1 || recheck.passes_when_never_empty(&[empty]))
        .collect();
    let blamed = if on_their_own.is_empty() {
        candidates
    } else {
        on_their_own
    };
    if blamed.is_empty() {
        return None;
    }
    let ResolveSite { node, span, .. } = recheck.site;
    Some(
        blamed
            .into_iter()
            .map(|empty| {
                possibly_empty_type_error(
                    &PossiblyEmpty {
                        node,
                        field: &empty.field,
                        column: &empty.column,
                        declared: &empty.declared,
                        span,
                    },
                    failed,
                    &within,
                    &detail,
                )
            })
            .collect(),
    )
}

/// Where a help finds the author's line to rewrite: how the program was
/// written, the text it was parsed from, the spans of the failing
/// expressions, and the row it was checked against.
pub(super) struct AuthoredLine<'a> {
    pub(super) authored: Authored<'a>,
    pub(super) source: &'a str,
    pub(super) within: &'a [cxl::lexer::Span],
    pub(super) row: &'a Row,
}

/// One of the author's lines rewritten by a fix: as the help shows it, and
/// the program's text with it, to compile.
pub(super) struct Rewrite {
    pub(super) shown: String,
    pub(super) program: String,
}

/// `key: '<expr>'` as a YAML entry the author can paste: single-quoted
/// unless the expression holds a single quote, then double-quoted unless
/// that needs escaping too.
pub(super) fn yaml_entry(key: &str, expr: &str) -> Option<String> {
    if !expr.contains('\'') {
        Some(format!("{key}: '{expr}'"))
    } else if !expr.contains('"') && !expr.contains('\\') {
        Some(format!("{key}: \"{expr}\""))
    } else {
        None
    }
}

/// `detail`, a CXL type checker message, with each type spelled as a port
/// schema spells it: `Nullable(Int)` as `{ nullable: int }`, `Bool` as
/// `bool`. Every other word is kept.
pub(super) fn author_spelling(detail: &str) -> String {
    fn spelled(word: &str) -> Option<&'static str> {
        Some(match word {
            "Bool" => "bool",
            "Int" => "int",
            "Float" => "float",
            "Decimal" => "decimal",
            "String" => "string",
            "Date" => "date",
            "DateTime" => "date_time",
            _ => return None,
        })
    }
    let mut out = String::with_capacity(detail.len());
    let mut rest = detail;
    while !rest.is_empty() {
        let word_end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if word_end == 0 {
            let mut chars = rest.chars();
            out.push(chars.next().expect("non-empty"));
            rest = chars.as_str();
            continue;
        }
        let word = &rest[..word_end];
        rest = &rest[word_end..];
        if word == "Nullable"
            && let Some(inner) = rest.strip_prefix('(')
            && let Some(close) = inner.find(')')
            && let Some(inner_spelling) = spelled(&inner[..close])
        {
            out.push_str(&format!("{{ nullable: {inner_spelling} }}"));
            rest = &inner[close + 1..];
            continue;
        }
        out.push_str(spelled(word).unwrap_or(word));
    }
    out
}

/// A body node that cannot use a column while it may be empty.
struct PossiblyEmpty<'a> {
    node: &'a str,
    field: &'a QualifiedField,
    column: &'a CarriedColumn,
    /// The port's declaration, `{ nullable: T }`.
    declared: &'a Type,
    span: Span,
}

/// A value of `ty` a `??` can stand in for an empty one with, where CXL has
/// a literal for it.
fn empty_stand_in(ty: &Type) -> Option<&'static str> {
    Some(match ty {
        Type::Int => "0",
        Type::Float => "0.0",
        Type::String => "\"\"",
        Type::Bool => "false",
        _ => return None,
    })
}

/// E200 for a body node that fails because a column its input port declares
/// `{ nullable: T }` may be empty. Every call checks the body as if the
/// column could be empty, so this fails at every call, whoever the caller
/// is; the fix is in the composition: the node's line with the empty case
/// handled, shown only once the node compiles with it.
fn possibly_empty_type_error(
    at: &PossiblyEmpty<'_>,
    failed: &FailedProgram<'_>,
    within: &[cxl::lexer::Span],
    detail: &str,
) -> Diagnostic {
    let PossiblyEmpty {
        node,
        field,
        column,
        span,
        ..
    } = at;
    let PortOrigin {
        call,
        port,
        body_file,
        ..
    } = column.port.as_ref();
    let name = field.name.as_ref();
    let declared = port_column_type(at.declared);
    let inner = at.declared.unwrap_nullable();
    let rewrite = empty_stand_in(inner).and_then(|stand_in| {
        failed
            .reads
            .line_with_stand_in(&failed.line(within), field, stand_in)
    });
    let fix = crate::plan::fix_offer::offer_fix(
        format!("give node {node:?} in `{body_file}` a value to use when `{name}` is empty"),
        "",
        rewrite.map(|rewrite| {
            (
                crate::plan::fix_offer::PasteFix::new(
                    format!(
                        "handle an empty `{name}` in node {node:?} in `{body_file}`, so the \
                         composition works for callers whose `{name}` can be empty"
                    ),
                    rewrite.shown,
                ),
                rewrite.program,
            )
        }),
        |program| failed.compiles(program),
    );
    Diagnostic::error(
        "E200",
        format!(
            "node {node:?} in composition {call:?} cannot use `{name}` while it may be empty: \
             input port `{port}` declares `{name}` as `{declared}`, so the composition is \
             checked at every call as if `{name}` could be empty"
        ),
        LabeledSpan::primary(*span, String::new()),
    )
    .with_help(format!(
        "{fix}. Technical detail: {}",
        author_spelling(detail)
    ))
}

/// The type errors of one body node inside expressions that read one
/// column its input port declares `any`.
struct CallerTypedErrors<'a> {
    field: &'a QualifiedField,
    /// The type this call provides for the column.
    provided: &'a Type,
    column: &'a CarriedColumn,
    details: Vec<&'a str>,
    /// The failing expressions' spans.
    within: Vec<cxl::lexer::Span>,
}

/// The types a node can need a caller-typed column to have, in the order
/// a fix tries them: each has a CXL conversion method.
const CONVERTIBLE_TYPES: [Type; 7] = [
    Type::String,
    Type::Int,
    Type::Float,
    Type::Decimal,
    Type::Bool,
    Type::Date,
    Type::DateTime,
];

/// Whether a value of type `provided` can be converted to `needed` via the
/// strict CXL conversion methods (`crates/cxl/src/eval/builtins_impl.rs`).
/// Every value converts to a string; strings (and untyped `any`) may convert
/// to every target type; numeric types convert to one another; `bool` converts
/// to `int` or `bool`; and `int` converts to `bool`. `Date` and `DateTime`
/// have no strict conversion from themselves or each other.
pub(super) fn may_convert(provided: &Type, needed: &Type) -> bool {
    let numeric = |ty: &Type| matches!(ty, Type::Int | Type::Float | Type::Decimal);
    match (provided.unwrap_nullable(), needed) {
        (_, Type::String) | (Type::String | Type::Any, _) => true,
        (from, to) if numeric(from) && numeric(to) => true,
        (Type::Bool, Type::Int | Type::Bool) | (Type::Int, Type::Bool) => true,
        _ => false,
    }
}

/// E200 for a type error in a composition body node that reads a column
/// its input port declares `any`. The body sees the type this call
/// provides, so the composition and the port are what the author has to
/// read first. The fix is the node's failing line with the column converted
/// to the type the node needs (`v.to_string()`), for the first type the
/// provided values can convert to with which the node compiles; it is shown
/// only once the node compiles with the line. The type checker's detail
/// follows the fix.
fn caller_typed_type_error(
    failed: &FailedProgram<'_>,
    errors: &CallerTypedErrors<'_>,
) -> Diagnostic {
    let PortOrigin {
        call,
        port,
        body_file,
        ..
    } = errors.column.port.as_ref();
    let node = failed.recheck.site.node;
    let span = failed.recheck.site.span;
    let name = errors.field.name.as_ref();
    let detail = errors.details.join("; ");
    let line = failed.line(&errors.within);
    let candidates = CONVERTIBLE_TYPES.iter().filter_map(|needed| {
        if !may_convert(errors.provided, needed)
            || !failed
                .recheck
                .passes_with(&[(errors.field, needed.clone())])
        {
            return None;
        }
        let method = conversion_method(needed)?;
        let rewrite = failed
            .reads
            .line_rewriting(&line, errors.field, &|written| {
                format!("{written}.{method}()")
            })?;
        Some((
            crate::plan::fix_offer::PasteFix::new(
                format!(
                    "convert `{name}` where node {node:?} in `{body_file}` uses it, so the node \
                     gets the `{}` it needs whatever type a call provides, as long as its \
                     values convert",
                    port_column_type(needed)
                ),
                rewrite.shown,
            ),
            rewrite.program,
        ))
    });
    let fix = crate::plan::fix_offer::offer_fix(
        format!(
            "declare on input port `{port}` in `{body_file}` the type node {node:?} needs for \
             `{name}`, in place of `any`, so every call has to provide that type"
        ),
        "",
        candidates,
        |program| failed.compiles(program),
    );
    Diagnostic::error(
        "E200",
        format!(
            "composition {call:?} passes column `{name}` to node {node:?} as `{}`, the type \
             this call provides, because its input port `{port}` declares `{name}` as `any`, \
             and node {node:?} cannot use it that way",
            port_column_type(errors.provided)
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help(format!(
        "{fix}. Technical detail: {}",
        author_spelling(&detail)
    ))
}
