//! Source schema resolution, `use:` path resolution, and CXL typechecking helpers.

use super::validation::fold_body_config;
use crate::config::composition::CompositionSymbolTable;
use crate::config::pipeline_node::OnUnmapped;
use crate::config::transform::LogDirective;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan};
use clinker_format::{Column, SourceSchema};
use clinker_record::owned_storage::SharedStorage;
use cxl::ast::Statement;
use cxl::typecheck::{AggregateMode, ColumnLookup, QualifiedField, Row, Type, TypedProgram};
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
    pub(super) node_name: &'a str,
    pub(super) schema: &'a Row,
    pub(super) mode: &'a AggregateMode,
    pub(super) span: Span,
    pub(super) scoped_vars: &'a cxl::resolve::ScopedVarsRegistry,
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
/// Only a closed row decides this. A row left open at a composition port
/// carries columns the planner never sees, and a selector naming one of those
/// is not decidable here — those stay with the runtime miss counter this check
/// backs up.
pub(super) fn log_field_diagnostics(
    node_name: &str,
    directives: &[LogDirective],
    upstream: &Row,
    span: Span,
) -> Vec<Diagnostic> {
    let mut diags = Vec::new();
    for (index, directive) in directives.iter().enumerate() {
        let Some(fields) = &directive.fields else {
            continue;
        };
        for field in fields {
            if !matches!(upstream.lookup(field), ColumnLookup::Unknown) {
                continue;
            }
            let mut names = upstream
                .field_names()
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

/// The declared column an unmatched selector most likely meant, if any.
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
    upstream
        .field_names()
        .filter_map(|column| {
            let name = column.to_string();
            let distance =
                cxl::resolve::levenshtein::levenshtein_bounded(&folded, &fold(&name), threshold)?;
            Some((distance, name))
        })
        .min_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)))
        .map(|(_, name)| name)
}

#[allow(clippy::result_large_err)]
pub(super) fn typecheck_cxl(
    node_name: &str,
    source: &str,
    schema: &Row,
    mode: AggregateMode,
    span: Span,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
) -> Result<TypedProgram, Diagnostic> {
    let parse_result = cxl::parser::Parser::parse(source);
    if !parse_result.errors.is_empty() {
        let messages: Vec<String> = parse_result
            .errors
            .iter()
            .map(|e| e.message.clone())
            .collect();
        return Err(Diagnostic::error(
            "E202",
            format!("CXL parse error in {node_name:?}: {}", messages.join("; ")),
            LabeledSpan::primary(span, String::new()),
        ));
    }
    let ctx = CxlTypecheckCtx {
        node_name,
        schema,
        mode: &mode,
        span,
        scoped_vars,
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
#[allow(clippy::result_large_err)]
pub(super) fn typecheck_parsed_program(
    ctx: &CxlTypecheckCtx<'_>,
    program: cxl::ast::Program,
    node_count: u32,
    source: Arc<str>,
) -> Result<TypedProgram, Diagnostic> {
    let CxlTypecheckCtx {
        node_name,
        schema,
        mode,
        span,
        scoped_vars,
    } = *ctx;
    // Collect unqualified field names for CXL resolve. In the non-combine
    // case all fields are bare; in the combine case (C.1.1+) qualified
    // fields collapse to their `.name` — the resolver only needs to know
    // which identifiers are "field-like," and combine bodies address
    // qualified fields via `Expr::QualifiedFieldRef` (handled in
    // typecheck/pass.rs, not resolve).
    let field_refs: Vec<&str> = schema.field_names().map(|qf| qf.name.as_ref()).collect();
    let resolved = cxl::resolve::resolve_program_with_modules_and_vars(
        program,
        &field_refs,
        node_count,
        &scoped_vars.module_exports,
        scoped_vars,
    )
    .map_err(|diags| {
        resolve_failure_diagnostic(
            &format!("CXL name resolution failed in {node_name:?}"),
            diags,
            span,
        )
    })?;
    cxl::typecheck::pass::type_check_with_mode_and_vars(resolved, schema, mode.clone(), scoped_vars)
        .map(|mut typed| {
            fold_body_config(&mut typed, scoped_vars);
            typed.with_source(source)
        })
        .map_err(|diags| {
            let errors: Vec<String> = diags
                .iter()
                .filter(|d| !d.is_warning)
                .map(|d| d.message.clone())
                .collect();
            let joined = if errors.is_empty() {
                diags
                    .into_iter()
                    .map(|d| d.message)
                    .collect::<Vec<_>>()
                    .join("; ")
            } else {
                errors.join("; ")
            };
            Diagnostic::error(
                "E200",
                format!("CXL type error in {node_name:?}: {joined}"),
                LabeledSpan::primary(span, String::new()),
            )
        })
}
