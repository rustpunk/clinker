//! Producer-port resolution, output lineage/cardinality tracing, and `$doc` path diagnostics.

use super::super::*;
use super::PipelineConfig;
use crate::yaml::Spanned;
use clinker_core_types::QuoteName;
use clinker_format::HL7_DEFAULT_MAX_FIELDS;
use indexmap::IndexMap;
use std::collections::HashMap;

/// The name of the first column in `schema` whose declared type is (or wraps)
/// the inference-only `Numeric` union, if any.
///
/// `numeric` is the `Int | Float` union resolved during unification; a bound
/// source schema must carry a concrete type, so the compile rejects a surviving
/// `numeric` (E158) rather than letting it reach the executor.
pub(super) fn first_non_concrete_column(schema: &clinker_format::SourceSchema) -> Option<String> {
    use clinker_format::SourceSchema;
    fn contains_numeric(t: &cxl::typecheck::Type) -> bool {
        match t {
            cxl::typecheck::Type::Numeric => true,
            cxl::typecheck::Type::Nullable(inner) => contains_numeric(inner),
            _ => false,
        }
    }
    match schema {
        SourceSchema::Columns(cols) => cols
            .iter()
            .find(|c| contains_numeric(&c.ty))
            .map(|c| c.name.clone()),
        SourceSchema::MultiRecord { record_types, .. } => record_types
            .iter()
            .flat_map(|rt| rt.columns.iter())
            .find(|c| contains_numeric(&c.ty))
            .map(|c| c.name.clone()),
        SourceSchema::Generated(_) | SourceSchema::File(_) => None,
    }
}

/// Render a [`NodeInput`] back into a human-readable reference string.
/// `Single("foo")` → `"foo"`; `Port { node: "route", port: "high" }` →
/// `"route.high"`. Used in diagnostic messages so the user sees the
/// reference exactly as they wrote it.
pub(super) fn input_full_reference(input: &node_header::NodeInput) -> String {
    match input {
        node_header::NodeInput::Single(s) => s.clone(),
        node_header::NodeInput::Port { node, port } => format!("{node}.{port}"),
    }
}

/// Resolve the producer output port a consumer's edge draws from, given
/// the producer node, the consumer's full input reference, the bare
/// producer name, and the consumer's own name.
///
/// Two reference shapes select a port on a multi-output producer (today
/// only `PlanNode::Route`, whose ports are its branches plus the default):
///
/// - Port form: `input: <route>.<branch>` — the suffix names the port.
/// - Bare form: `input: <route>` on a consumer whose own *name* equals a
///   branch (or the default). This shorthand reads as "this node IS the
///   `<name>` branch": each branch has one consumer named for it.
///
/// Returns `None` for single-output producers, and for references that
/// match neither shape (a suffix or consumer name that is not a declared
/// port). Shared by the top-level and composition-body edge wiring so
/// both scopes route Route branches off the live edge graph identically.
pub(crate) fn resolve_producer_port(
    producer: &crate::plan::execution::PlanNode,
    producer_full: &str,
    producer_key: &str,
    consumer_name: &str,
) -> Option<String> {
    let ports = producer.output_ports()?;
    if let Some(suffix) = producer_full
        .strip_prefix(producer_key)
        .and_then(|rest| rest.strip_prefix('.'))
    {
        return ports.contains(&suffix).then(|| suffix.to_string());
    }
    // Bare reference: the consumer's name selects the port.
    ports
        .contains(&consumer_name)
        .then(|| consumer_name.to_string())
}

/// Unified input-reference resolution pass. Walks every node's
/// declared input(s) and emits [`Diagnostic`] code `E004` with a
/// structured [`clinker_core_types::DiagnosticPayload::InputRefUndeclared`]
/// payload for each reference that doesn't resolve to a declared node
/// name — covering both standalone-node `input:` references and
/// combine-arm per-port references with a single code.
///
/// Runs BEFORE `bind_schema` so undeclared-input diagnostics surface
/// independently of CXL errors. Per-input spans
/// (`Spanned<NodeInput>::referenced.line()`) are preserved on the
/// emitted diagnostic so span-level assertions can verify placement.
pub(super) fn resolve_all_input_references(
    nodes: &[Spanned<PipelineNode>],
    diags: &mut Vec<clinker_core_types::Diagnostic>,
) {
    use clinker_core_types::span::Span;
    use clinker_core_types::{Diagnostic, DiagnosticPayload, LabeledSpan};

    let declared_names: std::collections::HashSet<String> =
        nodes.iter().map(|s| s.value.name().to_string()).collect();

    fn strip_port(r: &str) -> &str {
        r.split('.').next().unwrap_or(r)
    }

    let mut emit = |consumer_name: &str,
                    qualifier: Option<&str>,
                    input_node: &Spanned<node_header::NodeInput>| {
        let reference_full = input_full_reference(&input_node.value);
        let producer_key = strip_port(&reference_full);
        if declared_names.contains(producer_key) {
            return;
        }
        let line = input_node.referenced.line() as u32;
        let span = if line > 0 {
            Span::line_only(line)
        } else {
            Span::SYNTHETIC
        };
        let message = match qualifier {
            Some(q) => format!(
                "at line {line}: combine {consumer_name} input '{q}' references undeclared upstream {reference_full}",
                consumer_name = consumer_name.quoted_name(),
                reference_full = reference_full.quoted_name()
            ),
            None => format!(
                "node {consumer_name:?} input {reference_full:?} references an undeclared node"
            ),
        };
        diags.push(
            Diagnostic::error("E004", message, LabeledSpan::primary(span, String::new()))
                .with_payload(DiagnosticPayload::InputRefUndeclared {
                    consumer: consumer_name.to_string(),
                    qualifier: qualifier.map(str::to_string),
                    reference: reference_full,
                }),
        );
    };

    for spanned in nodes {
        let node = &spanned.value;
        let consumer_name = node.name();
        match node {
            PipelineNode::Source { .. } | PipelineNode::Composition { .. } => {}
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. }
            | PipelineNode::Sink { header, .. } => {
                emit(consumer_name, None, &header.input);
            }
            PipelineNode::Merge { header, .. } => {
                for inp in &header.inputs {
                    emit(consumer_name, None, inp);
                }
            }
            PipelineNode::Combine { header, .. } => {
                for (qualifier, node_input) in &header.input {
                    emit(consumer_name, Some(qualifier.as_str()), node_input);
                }
            }
            PipelineNode::Envelope { header, .. } => {
                emit(consumer_name, None, &header.body);
                for inp in [&header.header, &header.trailer].into_iter().flatten() {
                    emit(consumer_name, None, inp);
                }
            }
        }
    }
}

/// How a source's `$doc.<section>.<field>` references are validated at
/// compile time, derived from the source's transport and format.
///
/// A `$doc` access carries no envelope context the cxl typechecker can see,
/// so the planner cross-checks each referenced path against the schema the
/// feeding source's reader will actually serve. That schema differs by
/// format family:
///
/// - **Closed** (XML, JSON): the reader serves exactly the sections and
///   fields the `envelope:` block declares — the declaration is the
///   complete schema, so a path naming anything it omits is a genuine typo
///   (`E341`).
/// - **Segment/positional** (X12, EDIFACT, HL7): the file-level header
///   (`ISA`/`UNB`/`FHS`) is declared through `envelope:` and is closed, but
///   the reader *also* synthesizes nested envelope levels the config never
///   names — X12's `functional_group`/`transaction_set`, HL7's
///   `batch`/`transaction_set` — keyed by positional `eNN`/`fNN` elements
///   bounded by the format's `max_elements`/`max_fields`. A `$doc` path is
///   validated against that known synthesized vocabulary plus any
///   user-declared section/field, so a typo (`$doc.functonal_group.e06`)
///   or an out-of-range positional element (`$doc.transaction_set.e99`) is
///   caught (`E348`) without false-positiving on a legitimate wire path.
/// - **Multi-record flat file** (CSV / fixed-width with a `discriminator:` +
///   `records:` schema): each `record_type` envelope section is served as a
///   **closed** schema — the reader coerces the matched header record's
///   columns through the section's declared `fields:`, serving exactly those
///   fields, so a `$doc.<section>.<field>` naming an undeclared section or
///   field resolves null at run time. Validated by the closed arm (`E341`),
///   the same one XML/JSON use.
/// - **Unvalidated** (plain single-record CSV / fixed-width, SWIFT): not
///   statically checked. A plain flat file synthesizes no `$doc` sections
///   (declaring an `envelope:` on one is rejected by `E356`), and SWIFT
///   serves declared sections under user-chosen *or* stable default block
///   labels — neither fits the closed or positional model cleanly, so each
///   is left unchecked rather than risk a false positive.
///
/// REST sources are handled before this classification: a `rest` transport
/// buffers no document, so any `$doc` access against one can never resolve
/// and is rejected outright (`E349`), regardless of the declared format.
pub(super) enum DocSchema {
    /// Validate against the declared `envelope:` block alone.
    Closed,
    /// Validate against the format's synthesized section/positional-element
    /// vocabulary plus any user-declared section/field.
    SegmentPositional(SegmentPositionalSchema),
    /// Not statically validated (plain single-record CSV, fixed-width, SWIFT).
    Unvalidated,
}

/// The output-envelope config of a generic-format Output (CSV / JSON / XML /
/// fixed-width) paired with whether that format can carry a computed footer
/// field, or `None` when the format declares no envelope config (or is an EDI
/// format, which has its own per-format reconstruction vocabulary, not this
/// generic one).
///
/// Used by the E346 check: a non-`None` result means the Output reconstructs a
/// generic output envelope whose section names and computed footer must be
/// validated. Fixed-width returns `false` for the computed-footer flag — its
/// positional lines have no field to inject a count into.
pub(super) fn generic_output_envelope(
    format: &OutputFormat,
) -> Option<(&crate::config::OutputEnvelopeConfig, bool)> {
    match format {
        OutputFormat::Csv(opts) => opts.as_ref()?.envelope.as_ref().map(|e| (e, true)),
        OutputFormat::Json(opts) => opts.as_ref()?.envelope.as_ref().map(|e| (e, true)),
        OutputFormat::Xml(opts) => opts.as_ref()?.envelope.as_ref().map(|e| (e, true)),
        OutputFormat::FixedWidth(opts) => opts.as_ref()?.envelope.as_ref().map(|e| (e, false)),
        OutputFormat::Edifact(_)
        | OutputFormat::X12(_)
        | OutputFormat::Hl7(_)
        | OutputFormat::Swift(_) => None,
    }
}

/// The upstream lineage of an Output, as it bears on envelope reconstruction:
/// the set of Source node names that feed it, and the name of the first
/// document-lineage-stripping node found on any path to it (if any).
///
/// A node strips document lineage when it emits records with a synthetic /
/// merged [`clinker_record::DocumentContext`] rather than carrying their
/// originating document's context forward:
///
/// - `Aggregate` finalizes group rows through the merged eval context (even
///   per-document aggregation finalizes through it), so every emitted row is
///   synthetic-grained.
/// - `Combine` fans several inputs into merged-lineage rows.
/// - `Composition` is opaque at config-validation time (its body lives in a
///   separate artifact, not in `config.nodes`), so its lineage cannot be
///   proven preserved — treated conservatively as a stripper.
///
/// Such records reach an enveloped Output with a non-concrete `source_file`,
/// which the envelope arm streams UNFRAMED. The plan-time guard (E347) uses
/// `lineage_stripper` to reject the combination before it can emit malformed /
/// misattributed framing; `feeding_sources` scopes the E346 section-name check
/// to the sources whose documents this Output actually frames.
pub(super) struct OutputLineage {
    pub(super) feeding_sources: std::collections::BTreeSet<String>,
    pub(super) lineage_stripper: Option<String>,
    /// Whether the body feeding this Output can statically carry >= 2 document
    /// grains with no consolidating node on the path — the signal the E355
    /// cardinality gate keys off. MULTI is the conservative default: a false
    /// MULTI is a fixable compile error, a false SINGLE would let a
    /// multi-document body silently merge into one single-document envelope.
    pub(super) body_cardinality: Cardinality,
}

/// Walk upstream from `output_name` over the config node graph, collecting the
/// feeding sources and the first lineage-stripping node on any path. Cycle-safe
/// via a visited set (cycles are rejected separately by the DAG-edge pass, so
/// this only guards against re-traversal, never relies on acyclicity).
pub(super) fn trace_output_lineage(config: &PipelineConfig, output_name: &str) -> OutputLineage {
    let by_name: HashMap<&str, &PipelineNode> = config
        .nodes
        .iter()
        .map(|n| (n.value.name(), &n.value))
        .collect();
    let mut feeding_sources = std::collections::BTreeSet::new();
    let mut lineage_stripper: Option<String> = None;
    let mut visited: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut stack: Vec<&str> = vec![output_name];
    while let Some(node_name) = stack.pop() {
        if !visited.insert(node_name) {
            continue;
        }
        let Some(node) = by_name.get(node_name) else {
            continue;
        };
        match node {
            PipelineNode::Source { .. } => {
                feeding_sources.insert(node_name.to_string());
            }
            PipelineNode::Aggregate { .. } | PipelineNode::Combine { .. } => {
                // Record the first stripper found (deterministic by the
                // declaration-order traversal seed), but keep walking so the
                // feeding-source set stays complete for the E346 scoping.
                if lineage_stripper.is_none() {
                    lineage_stripper = Some(node_name.to_string());
                }
                for up in node.direct_input_names() {
                    stack.push(up);
                }
            }
            PipelineNode::Composition { inputs, .. } => {
                // A Composition is a lineage stripper, but its feeding sources
                // reach through EVERY bound `inputs:` port, not just the single
                // primary port `direct_input_names` reports (`header.input`). A
                // header/footer section declared on a source bound to a
                // non-primary port is genuinely reachable, so the E346 scoping
                // must union all ports — matching the all-ports resolution
                // `build_node_source_sets` uses for the register / E348 passes.
                if lineage_stripper.is_none() {
                    lineage_stripper = Some(node_name.to_string());
                }
                for upstream in inputs.values() {
                    stack.push(upstream.split('.').next().unwrap_or(upstream));
                }
            }
            _ => {
                for up in node.direct_input_names() {
                    stack.push(up);
                }
            }
        }
    }
    // Document cardinality is a separate, path-sensitive fold (a consolidating
    // node collapses only its own upstream subtree), so compute it with a fresh
    // recursion over the same node map rather than contorting the flat walk above.
    let body_cardinality =
        stream_cardinality(&by_name, output_name, &mut std::collections::HashSet::new());
    OutputLineage {
        feeding_sources,
        lineage_stripper,
        body_cardinality,
    }
}

/// Whether a node's output stream can statically carry more than one document.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Cardinality {
    /// Provably collapses to at most one document grain at this point.
    Single,
    /// Can statically carry two or more document grains.
    Multi,
}

impl Cardinality {
    fn join(self, other: Cardinality) -> Cardinality {
        if self == Cardinality::Multi || other == Cardinality::Multi {
            Cardinality::Multi
        } else {
            Cardinality::Single
        }
    }
}

/// Conservatively decide whether the stream produced by `node_name` can carry
/// two or more document grains. Consolidating nodes (`Combine` / `Aggregate` /
/// `Composition`, or an `Envelope` with `strategy: concat`) collapse everything
/// upstream of them to a single grain; an `Envelope` `preserve` and the
/// per-record operators pass cardinality through; a `Merge` of >= 2 inputs is
/// itself a multiplier; a `Source` is MULTI when it discovers multiple files or
/// its reader yields multiple documents per file. Unknowns bias to MULTI (a
/// false MULTI is a loud, fixable compile error; a false SINGLE would let silent
/// document-merging through). Cycle-safe via the shared `visited` set.
fn stream_cardinality<'a>(
    by_name: &HashMap<&'a str, &'a PipelineNode>,
    node_name: &'a str,
    visited: &mut std::collections::HashSet<&'a str>,
) -> Cardinality {
    if !visited.insert(node_name) {
        // Already folded on another path; the first visit returned its true
        // value and `join` is monotonic toward MULTI, so re-counting it as
        // SINGLE here cannot lower an already-MULTI result.
        return Cardinality::Single;
    }
    let Some(node) = by_name.get(node_name) else {
        return Cardinality::Single;
    };
    match node {
        PipelineNode::Source { config, .. } => source_cardinality(&config.source),
        // Consolidators: collapse the whole upstream subtree to one document.
        PipelineNode::Combine { .. }
        | PipelineNode::Aggregate { .. }
        | PipelineNode::Composition { .. } => Cardinality::Single,
        PipelineNode::Envelope { config, .. } => {
            use crate::config::pipeline_node::EnvelopeStrategy;
            match config.strategy {
                EnvelopeStrategy::Concat => Cardinality::Single,
                // `preserve` keeps per-document grains, so the output document
                // cardinality follows the BODY only — `direct_input_names`
                // returns the body first, then the optional header/trailer
                // framing ports, which carry framing records, not body
                // documents, and must not inflate the body's cardinality.
                EnvelopeStrategy::Preserve => node
                    .direct_input_names()
                    .first()
                    .map(|body| stream_cardinality(by_name, body, visited))
                    .unwrap_or(Cardinality::Single),
            }
        }
        // A merge of >= 2 document-carrying inputs is itself multi-document:
        // each predecessor contributes its own grains.
        PipelineNode::Merge { .. } => {
            if node.direct_input_names().len() >= 2 {
                Cardinality::Multi
            } else {
                join_input_cardinality(by_name, node, visited)
            }
        }
        // Per-record / pass-through operators: cardinality of their inputs.
        PipelineNode::Transform { .. }
        | PipelineNode::Route { .. }
        | PipelineNode::Cull { .. }
        | PipelineNode::Reshape { .. }
        | PipelineNode::Sink { .. } => join_input_cardinality(by_name, node, visited),
    }
}

fn join_input_cardinality<'a>(
    by_name: &HashMap<&'a str, &'a PipelineNode>,
    node: &'a PipelineNode,
    visited: &mut std::collections::HashSet<&'a str>,
) -> Cardinality {
    node.direct_input_names()
        .into_iter()
        .map(|up| stream_cardinality(by_name, up, visited))
        .fold(Cardinality::Single, Cardinality::join)
}

/// A `Source` is statically MULTI only when its multiplicity is provable from
/// the pipeline shape alone: an explicit `paths:` list of length >= 2 is
/// definitely >= 2 documents. A `glob:`/`regex:` may match a single file, and a
/// structured single file (X12/EDIFACT/HL7/SWIFT) may hold a single
/// interchange/message — both are content-dependent, not shape-provable, so
/// they are left to the runtime guard (which rejects precisely when a second
/// concrete document grain materializes). This keeps single-document
/// round-trips such as `x12 -> x12` legal at plan time.
fn source_cardinality(source: &SourceConfig) -> Cardinality {
    if source.paths.as_ref().is_some_and(|p| p.len() >= 2) {
        Cardinality::Multi
    } else {
        Cardinality::Single
    }
}

/// A node that strips document lineage — `Combine` / `Aggregate` / `Composition`
/// emit records with a synthetic (`<merged>`) document context (see
/// [`trace_output_lineage`]).
fn is_lineage_stripper(node: &PipelineNode) -> bool {
    matches!(
        node,
        PipelineNode::Combine { .. }
            | PipelineNode::Aggregate { .. }
            | PipelineNode::Composition { .. }
    )
}

/// Find a lineage stripper whose synthetic `<merged>` records can reach
/// `output_name` WITHOUT being re-consolidated by a `concat` `Envelope`, or
/// `None` if every stripper on the way is shielded. A `concat` Envelope
/// re-stamps its whole body onto one document grain, so it shields a
/// `reconstruct_envelope` Output from synthetic grains; a `preserve` Envelope
/// passes the synthetic grain through unchanged and so does NOT shield. This is
/// the E347 relaxation predicate: re-enveloping downstream of a stripper is
/// legal only through a *consolidating* Envelope, and only for the strippers it
/// actually covers (a `concat` Envelope on a sibling merge branch does not
/// shield a stripper on another branch).
pub(super) fn unconsolidated_stripper(
    config: &PipelineConfig,
    output_name: &str,
) -> Option<String> {
    use crate::config::pipeline_node::EnvelopeStrategy;
    let by_name: HashMap<&str, &PipelineNode> = config
        .nodes
        .iter()
        .map(|n| (n.value.name(), &n.value))
        .collect();
    let mut visited: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut stack: Vec<&str> = vec![output_name];
    while let Some(name) = stack.pop() {
        if !visited.insert(name) {
            continue;
        }
        let Some(node) = by_name.get(name) else {
            continue;
        };
        // A `concat` Envelope consolidates everything on its body path into one
        // grain — stop descending, the strippers above it are shielded.
        if let PipelineNode::Envelope { config, .. } = node
            && config.strategy == EnvelopeStrategy::Concat
        {
            continue;
        }
        if is_lineage_stripper(node) {
            return Some(name.to_string());
        }
        for up in node.direct_input_names() {
            stack.push(up);
        }
    }
    None
}

/// The synthesized `$doc` vocabulary of a segment/positional format: the
/// nested sections its reader produces beyond the declared `envelope:`
/// block, the positional-element prefix, and the per-element bound.
pub(super) struct SegmentPositionalSchema {
    /// Nested sections the reader synthesizes for this source, in addition
    /// to any the user declares under `envelope.sections`. For X12 these are
    /// the (possibly user-renamed) functional-group / transaction-set
    /// levels; for HL7 the fixed `batch` / `transaction_set`; EDIFACT
    /// synthesizes none beyond the declared `UNB` interchange. Each carries
    /// how its fields are keyed (positional `eNN`/`fNN`, or a user-declared
    /// typed nested schema).
    synthesized_sections: Vec<SynthesizedSection>,
    /// Positional field-name prefix: `e` for X12/EDIFACT element columns
    /// (`e01`…), `f` for HL7 field columns (`f01`…).
    positional_prefix: char,
    /// 1-based upper bound on a positional element/field, set to the
    /// reader's body-segment ceiling (`max_elements` / `max_fields`).
    ///
    /// This is a LOOSE bound, not a tight per-segment guarantee. The
    /// synthesized nested levels are keyed by the *header* segment's actual
    /// arity (an X12 `ST` carries ~3 elements, a `GS` ~8; an HL7 `MSH`/`BHS`
    /// likewise has a fixed-ish field count), but that precise per-segment
    /// arity is not known at plan time — and the readers themselves do not
    /// enforce it (they cap only the body-segment element/field count). So
    /// positional validation catches an unknown section name and a
    /// grossly-out-of-range element (past the body max), but a mid-range
    /// positional typo on a short header segment — e.g. `$doc.transaction_set.e20`
    /// on a 3-element `ST` — passes here and still resolves null at run
    /// time. Tightening to per-segment arity is tracked as a follow-up
    /// (see `doc_schema_for`).
    max_positional: usize,
}

/// One synthesized nested section and the set of fields its reader serves.
struct SynthesizedSection {
    /// Section name `$doc.<name>.<field>` resolves under.
    name: String,
    /// How the section's fields are keyed. A default-keyed level exposes
    /// every positional element up to the bound; a level given a typed
    /// nested schema (X12 `group_section` / `set_section`) exposes ONLY its
    /// declared fields, exactly as a declared file-level section does.
    fields: SynthesizedFields,
}

/// How a synthesized nested section's fields are keyed.
enum SynthesizedFields {
    /// Default positional keying: every `<prefix>NN`, `1 <= N <= bound`.
    Positional,
    /// A user-declared typed schema (X12 `group_section.fields` /
    /// `set_section.fields`). The reader coerces and serves ONLY these
    /// fields, so the section is closed to them — an undeclared name (even
    /// an in-range positional one) resolves null.
    ///
    /// Owned `Vec<String>` rather than a borrow of the source's `IndexMap`:
    /// the `DocSchema` is cached once per source and a borrow would thread a
    /// lifetime through the cache and every helper signature, for a linear
    /// scan over a handful of declared field names. Membership is checked
    /// with `.iter().any(..)` — O(declared fields), trivially small.
    Declared(Vec<String>),
}

/// Build a synthesized nested section from an optional user-declared nested
/// schema: a declared schema closes the section to its declared field
/// names, an absent one keeps the default positional keying.
fn synthesized_section(
    default_name: &str,
    declared: Option<&clinker_format::NestedEnvelopeSection>,
) -> SynthesizedSection {
    match declared {
        Some(s) => SynthesizedSection {
            name: s.name.clone(),
            fields: SynthesizedFields::Declared(s.fields.keys().cloned().collect()),
        },
        None => SynthesizedSection {
            name: default_name.to_string(),
            fields: SynthesizedFields::Positional,
        },
    }
}

/// Classify how a source's `$doc` references are validated, from its format
/// and resolved schema shape. The REST transport is checked by the caller
/// before this is consulted, so this maps on `InputFormat` plus — for the
/// flat-file formats — the resolved [`SourceSchema`](clinker_format::SourceSchema)
/// cardinality: a multi-record CSV/fixed-width schema (`discriminator:` +
/// `records:`) is closed over its declared `record_type` section fields,
/// while a plain single-record one is unvalidated.
///
/// The positional bound is the reader's body-segment ceiling, not the
/// header segment's precise arity (see [`SegmentPositionalSchema`]). A
/// tighter per-segment-arity bound — to catch a mid-range positional typo
/// on a short header segment — is tracked at
/// <https://github.com/rustpunk/clinker/issues/558>.
pub(super) fn doc_schema_for(
    source: &crate::config::SourceConfig,
    schema: &clinker_format::SourceSchema,
) -> DocSchema {
    match &source.format {
        InputFormat::Xml(_) | InputFormat::Json(_) => DocSchema::Closed,
        InputFormat::X12(opts) => {
            let opts = opts.as_ref();
            DocSchema::SegmentPositional(SegmentPositionalSchema {
                synthesized_sections: vec![
                    synthesized_section(
                        "functional_group",
                        opts.and_then(|o| o.group_section.as_ref()),
                    ),
                    synthesized_section(
                        "transaction_set",
                        opts.and_then(|o| o.set_section.as_ref()),
                    ),
                ],
                positional_prefix: 'e',
                max_positional: opts
                    .and_then(|o| o.max_elements)
                    .unwrap_or(clinker_format::X12_DEFAULT_MAX_ELEMENTS),
            })
        }
        InputFormat::Edifact(opts) => DocSchema::SegmentPositional(SegmentPositionalSchema {
            // A single UNB..UNZ interchange synthesizes no nested level; the
            // declared `UNB` section is the only one, so the synthesized set
            // is empty and a non-`UNB`-declared section name is a typo.
            synthesized_sections: Vec::new(),
            positional_prefix: 'e',
            max_positional: opts
                .as_ref()
                .and_then(|o| o.max_elements)
                .unwrap_or(clinker_format::EDIFACT_DEFAULT_MAX_ELEMENTS),
        }),
        InputFormat::Hl7(opts) => DocSchema::SegmentPositional(SegmentPositionalSchema {
            // HL7's `batch` (BHS) and `transaction_set` (MSH) levels always
            // surface their whole header verbatim as positional `fNN`
            // columns — they carry no user-declared typed schema.
            synthesized_sections: vec![
                SynthesizedSection {
                    name: "batch".to_string(),
                    fields: SynthesizedFields::Positional,
                },
                SynthesizedSection {
                    name: "transaction_set".to_string(),
                    fields: SynthesizedFields::Positional,
                },
            ],
            positional_prefix: 'f',
            max_positional: opts
                .as_ref()
                .and_then(|o| o.max_fields)
                .unwrap_or(HL7_DEFAULT_MAX_FIELDS),
        }),
        // A multi-record flat file (`discriminator:` + `records:`) exposes
        // each declared `record_type` envelope section as a CLOSED schema:
        // the reader coerces the matched header record's columns through the
        // section's declared `fields:` and serves exactly those fields (a
        // field the section does not declare is never served), so a
        // `$doc.<section>.<field>` naming an undeclared section or field is a
        // genuine typo that resolves null at run time — validated by the same
        // closed-schema arm XML/JSON use (`E341`).
        InputFormat::Csv(_) | InputFormat::FixedWidth(_)
            if matches!(schema, clinker_format::SourceSchema::MultiRecord { .. }) =>
        {
            DocSchema::Closed
        }
        // Plain single-record CSV / fixed-width synthesize no `$doc` sections
        // (declaring an `envelope:` on one is rejected by `E356`), and an
        // as-yet-unresolved external `File` schema (which may itself be
        // multi-record) is left unvalidated rather than risk a false positive
        // — the same resolved-shape gate the `E356` guard applies. SWIFT
        // serves sections under user-chosen or default block labels and is
        // likewise unvalidated.
        InputFormat::Csv(_) | InputFormat::FixedWidth(_) | InputFormat::Swift(_) => {
            DocSchema::Unvalidated
        }
    }
}

/// The single file-level header segment tag a segment/positional EDI format
/// exposes as a declared `envelope.sections` entry, or `None` for a format
/// with no such restriction.
///
/// Mirrors the readers' `prepare_document` check: X12 serves only `ISA`,
/// EDIFACT only `UNB`, HL7 only `FHS` — the one segment each resolves from its
/// bounded header pre-scan. Every other segment (and every non-`segment`
/// extract) is rejected at read time; [`validate_config`] uses this to reject
/// it at plan time instead (`E357`). SWIFT is deliberately absent: its reader
/// serves declared sections under user-chosen or default block labels, so it
/// has no single file-level tag to enforce.
pub(super) fn edi_file_level_segment(format: &InputFormat) -> Option<&'static str> {
    match format {
        InputFormat::X12(_) => Some("ISA"),
        InputFormat::Edifact(_) => Some("UNB"),
        InputFormat::Hl7(_) => Some("FHS"),
        InputFormat::Csv(_)
        | InputFormat::Json(_)
        | InputFormat::Xml(_)
        | InputFormat::FixedWidth(_)
        | InputFormat::Swift(_) => None,
    }
}

/// A rejected `$doc` path: the diagnostic code, formatted message, and
/// fix-it help text. The code distinguishes a closed-schema rejection
/// (`E341`) from a segment/positional one (`E348`).
pub(super) struct DocPathProblem {
    pub(super) code: &'static str,
    pub(super) message: String,
    pub(super) help: String,
}

/// Check one `$doc.<section>.<field>` path against a source's declared
/// closed envelope, returning the diagnostic content when the path names an
/// undeclared section or an undeclared field within a declared section.
///
/// Returns `None` when the path is fully declared. The caller has already
/// confirmed the source's format carries a closed envelope schema, so an
/// absent `envelope:` block means every `$doc` path is undeclared.
pub(super) fn closed_doc_path_problem(
    source: &crate::config::SourceConfig,
    doc_path: &cxl::analyzer::doc_paths::DocPath,
) -> Option<DocPathProblem> {
    let section_name = &*doc_path.section;
    let field_name = &*doc_path.field;
    let source_name = &source.name;
    let section = source
        .envelope
        .as_ref()
        .and_then(|env| env.sections.get(section_name));
    match section {
        None => Some(DocPathProblem {
            code: "E341",
            message: format!(
                "`$doc.{section_name}.{field_name}` references envelope section \
                 '{section_name}', but source {source_name} declares no such section",
                source_name = source_name.quoted_name()
            ),
            help: format!(
                "declare the section under the source's `envelope.sections`, or correct \
                 the name to a declared section. Section names are user-chosen and \
                 case-sensitive — '{section_name}' must match a key under \
                 `envelope.sections` exactly"
            ),
        }),
        Some(section) if !section.fields.contains_key(field_name) => Some(DocPathProblem {
            code: "E341",
            message: format!(
                "`$doc.{section_name}.{field_name}` references field '{field_name}' in \
                 envelope section '{section_name}', but source {source_name} declares no \
                 such field in that section",
                source_name = source_name.quoted_name()
            ),
            help: format!(
                "add '{field_name}' to `envelope.sections.{section_name}.fields`, or correct \
                 the name to a declared field. Field names are case-sensitive"
            ),
        }),
        Some(_) => None,
    }
}

/// Check one `$doc.<section>.<field>` path against a segment/positional
/// format's synthesized vocabulary plus any user-declared section/field.
///
/// A path's section must be either a user-declared `envelope.sections` key
/// (the closed file-level header — `ISA`/`UNB`/`FHS`) or one the reader
/// synthesizes for this format (X12/HL7 nested levels). The field check
/// then depends on the section kind:
///
/// - a **declared file-level section** is closed to its declared fields
///   (the reader serves only those);
/// - a **synthesized positional level** serves every `<prefix>NN`,
///   `1 <= N <= bound`;
/// - a **synthesized level given a typed nested schema** (X12
///   `group_section` / `set_section`) is closed to its declared fields.
///
/// When a declared `envelope.sections` name collides with a synthesized
/// level (the engine reserves no names, so this is legal), the reader exposes
/// BOTH views, so the field check is their UNION: a field valid under the
/// declared closed view OR the synthesized level view resolves. The declared
/// view is not allowed to shadow the synthesized positional access.
///
/// Returns the `E348` diagnostic content for a section outside the known
/// set, or a field neither view's reader will serve.
pub(super) fn segment_positional_doc_path_problem(
    source: &crate::config::SourceConfig,
    schema: &SegmentPositionalSchema,
    doc_path: &cxl::analyzer::doc_paths::DocPath,
) -> Option<DocPathProblem> {
    let section_name = &*doc_path.section;
    let field_name = &*doc_path.field;
    let source_name = &source.name;
    let format = source.format.format_name();

    let declared_section = source
        .envelope
        .as_ref()
        .and_then(|env| env.sections.get(section_name));
    let synthesized = schema
        .synthesized_sections
        .iter()
        .find(|s| s.name == section_name);

    // Unknown section — neither a declared file-level section nor one the
    // reader synthesizes.
    if declared_section.is_none() && synthesized.is_none() {
        let mut known: Vec<String> = source
            .envelope
            .as_ref()
            .map(|env| env.sections.keys().cloned().collect())
            .unwrap_or_default();
        known.extend(schema.synthesized_sections.iter().map(|s| s.name.clone()));
        let known_list = if known.is_empty() {
            String::from("(none)")
        } else {
            known.join(", ")
        };
        return Some(DocPathProblem {
            code: "E348",
            message: format!(
                "`$doc.{section_name}.{field_name}` references envelope section \
                 '{section_name}', but the {format} source {source_name} synthesizes no \
                 such section",
                source_name = source_name.quoted_name()
            ),
            help: format!(
                "name a section this {format} source exposes ({known_list}), declare \
                 '{section_name}' under the source's `envelope.sections`, or correct the \
                 spelling. Section names are case-sensitive"
            ),
        });
    }

    // A field resolves at run time if EITHER the declared closed view OR the
    // synthesized level view serves it. When a declared `envelope.sections`
    // name collides with a synthesized level (e.g. a user names a declared
    // section `transaction_set`), the reader exposes BOTH — the declared
    // file-level section and the synthesized positional level — so a field
    // valid under either must be accepted. Resolving declared-first would let
    // the closed declared view shadow the synthesized positional access and
    // reject a legitimate `eNN`/`fNN` element the reader would serve.

    // Declared closed view: a declared file-level section serves only its
    // declared fields.
    if declared_section.is_some_and(|s| s.fields.contains_key(field_name)) {
        return None;
    }

    // Not served by the declared view (no declared section for this name, or
    // the field is not one it declares). Fall through to the synthesized level,
    // which may serve the field even when a same-named declared section does
    // not: closed to its declared schema if it has one, else keyed by
    // positional elements up to the bound.
    match synthesized.map(|s| &s.fields) {
        Some(SynthesizedFields::Declared(fields)) => {
            if fields.iter().any(|f| f == field_name) {
                return None;
            }
            Some(undeclared_field_in_closed_section(
                source_name,
                format,
                section_name,
                field_name,
                "the level's `fields` schema",
            ))
        }
        Some(SynthesizedFields::Positional) => positional_field_problem(
            source_name,
            format,
            section_name,
            field_name,
            schema.positional_prefix,
            schema.max_positional,
        ),
        // No synthesized level for this name — the section is a declared
        // file-level section only (the both-`None` case returned earlier), and
        // the declared view above already rejected the field, so it is a typo.
        None => Some(undeclared_field_in_closed_section(
            source_name,
            format,
            section_name,
            field_name,
            "`envelope.sections`",
        )),
    }
}

/// `E348` for a field a closed section (a declared file-level section, or a
/// synthesized level given a typed schema) does not declare.
fn undeclared_field_in_closed_section(
    source_name: &str,
    format: &str,
    section_name: &str,
    field_name: &str,
    declared_under: &str,
) -> DocPathProblem {
    DocPathProblem {
        code: "E348",
        message: format!(
            "`$doc.{section_name}.{field_name}` references field '{field_name}' in section \
             '{section_name}', but the {format} source {source_name} declares no such field \
             in that section",
            source_name = source_name.quoted_name()
        ),
        help: format!(
            "add '{field_name}' to that section's field schema ({declared_under}), or correct \
             the name to a declared field. Field names are case-sensitive"
        ),
    }
}

/// Validate a field against a positionally-keyed synthesized level: it must
/// be `<prefix>NN` with `1 <= N <= max_positional`. Returns `None` when in
/// range, else the `E348` content for an out-of-range or non-positional
/// field.
fn positional_field_problem(
    source_name: &str,
    format: &str,
    section_name: &str,
    field_name: &str,
    prefix: char,
    max_positional: usize,
) -> Option<DocPathProblem> {
    match positional_element_index(field_name, prefix) {
        Some(n) if n >= 1 && n <= max_positional => None,
        Some(_) => Some(DocPathProblem {
            code: "E348",
            message: format!(
                "`$doc.{section_name}.{field_name}` references positional element \
                 '{field_name}', but the {format} source {source_name} exposes only \
                 '{prefix}01'..'{prefix}{max:02}' on section '{section_name}' (its \
                 configured {bound_opt} is {max})",
                max = max_positional,
                bound_opt = positional_bound_option(prefix),
                source_name = source_name.quoted_name(),
            ),
            help: format!(
                "reference a positional element within range, or raise the source's \
                 `{bound_opt}` if the wire segment genuinely carries that many",
                bound_opt = positional_bound_option(prefix),
            ),
        }),
        None => Some(DocPathProblem {
            code: "E348",
            message: format!(
                "`$doc.{section_name}.{field_name}` references field '{field_name}' on section \
                 '{section_name}', but the {format} source {source_name} exposes that \
                 section's wire data only as positional elements \
                 ('{prefix}01'..'{prefix}{max:02}')",
                max = max_positional,
                source_name = source_name.quoted_name(),
            ),
            help: format!(
                "reference a positional element ('{prefix}NN'), or declare '{field_name}' under \
                 a typed nested-section schema for this level. Field names are case-sensitive"
            ),
        }),
    }
}

/// Parse a positional element/field name into its 1-based index, or `None`
/// when it does not match the EXACT column name the reader emits.
///
/// The readers key positional columns as `format!("{prefix}{:02}", i + 1)`
/// — zero-padded to a minimum of two digits (`e01`, `f09`, `e32`, `e100`).
/// A `$doc` access resolves by the literal field identifier, so only that
/// canonical spelling resolves at run time: `$doc.s.e7` looks up a `e7`
/// column that does not exist (the reader emits `e07`) and would silently
/// yield null. We therefore accept a name only when it round-trips to the
/// canonical key — rejecting `e7` (→ `e07`) and `e007` (→ `e07`) so the
/// near-miss is caught rather than passing compile and resolving null.
fn positional_element_index(field: &str, prefix: char) -> Option<usize> {
    let rest = field.strip_prefix(prefix)?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: usize = rest.parse().ok()?;
    (field == format!("{prefix}{n:02}")).then_some(n)
}

/// The source-option name that bounds the positional element/field count
/// for a given prefix, used in `E348` help text.
fn positional_bound_option(prefix: char) -> &'static str {
    match prefix {
        'f' => "max_fields",
        _ => "max_elements",
    }
}

/// Build the `E349` diagnostic for a `$doc` access attributed to a REST
/// source. A `rest` transport pulls records page by page over HTTP and
/// buffers no single document, so it carries no envelope context — the
/// access would resolve to `Value::Null` at run time with no signal.
pub(super) fn rest_doc_access_diagnostic(
    source_name: &str,
    doc_path: &cxl::analyzer::doc_paths::DocPath,
    primary: clinker_core_types::span::Span,
) -> clinker_core_types::Diagnostic {
    use clinker_core_types::{Diagnostic, LabeledSpan};
    let section = &*doc_path.section;
    let field = &*doc_path.field;
    Diagnostic::error(
        "E349",
        format!(
            "`$doc.{section}.{field}` reads document-envelope context from the rest source \
             {source_name}, but a rest source pulls records page by page over HTTP and \
             buffers no document — the access can never resolve and would silently yield null",
            source_name = source_name.quoted_name()
        ),
        LabeledSpan::primary(primary, String::new()),
    )
    .with_help(
        "remove the `$doc` access; a rest source has no document envelope. Pull \
         document-level metadata into record fields through the API's response shape \
         (`record_path`, `split_to_rows`) instead"
            .to_string(),
    )
}

/// Map every CXL-bearing node name — top-level and composition-body — to
/// the set of upstream `Source` names that feed it. The `$doc` path
/// attributor unions these source sets across a path's referencing nodes
/// to stamp each source with only the paths it actually delivers.
///
/// A third mirror of these same three rules (Source-seeds-self,
/// Combine-narrows-to-driver, every-other-node-unions-upstreams) lives in
/// `clinker_lineage::builder::node_doc_sources`, which attributes a `$doc`
/// read to its originating source dataset for column lineage. Keep that copy
/// in sync when the driver / composition rules here change.
///
/// This is a parallel walk to `bind_schema`'s `upstream_sources` map
/// (which feeds the E156 time-window watermark guard). The two
/// intentionally diverge: that walk unions every input unconditionally,
/// whereas this one narrows a `Combine` to its driving input and resolves
/// a `Composition` through its full `inputs:` port set. The semantics here
/// model where a record's document context actually flows; the watermark
/// walk models which sources can deliver records at all. Keep them in sync
/// on the shared shape (Source-seeds-self, declaration-order topo walk,
/// composition-body recursion) when either changes.
///
/// The top-level walk runs in declaration order, which Stage-3 validation
/// proved topologically sound, so each node's source set is the union of
/// its direct inputs' sets (Sources seed themselves).
///
/// A `Combine` is the one node whose source set is NOT the union of its
/// inputs: a joined record carries the DRIVING input's document context
/// forward (the same per-driver-document rule a downstream Aggregate
/// follows), and the predicate's `$doc` accesses likewise bind to the
/// driving record's envelope. So a Combine's source set is the driving
/// input's source set alone — using the union would tell the probe-side
/// source to extract envelope sections only the driver's document
/// declares. Both the Combine's `cxl:` body and its `where:` predicate
/// program are keyed by the combine node's `PlanNodeId`, so they share this
/// driving-input source set with no extra handling.
///
/// A `Composition` forwards the union of EVERY bound `inputs:` port's
/// source set, not just its primary port. `direct_input_names` reports
/// only `header.input` (the single primary port) for a composition, so a
/// multi-port call (`inputs: { primary: a, reference: b }`) would drop the
/// non-primary ports' sources — a downstream `$doc` read off the
/// composition output must still see them. Composition bodies are isolated
/// mini-DAGs whose nodes draw their records from the same call-site port
/// bindings; every body node (recursively, through nested compositions)
/// inherits the same port-union set. A body `$doc` access carries no port
/// qualifier, so it could read any incoming port's source envelope — the
/// union is the correct attribution.
pub(super) fn build_node_source_sets(
    nodes: &[Spanned<PipelineNode>],
    top_level_ids: &HashMap<&str, crate::plan::PlanNodeId>,
    artifacts: &crate::plan::bind_schema::CompileArtifacts,
) -> HashMap<crate::plan::PlanNodeId, std::collections::BTreeSet<String>> {
    use crate::plan::PlanNodeId;
    use crate::plan::composition_body::CompositionBodyId;

    let mut node_sources: HashMap<PlanNodeId, std::collections::BTreeSet<String>> = HashMap::new();

    // The id of a top-level node by name. The main loop walks only
    // `self.nodes` (top-level) and the cross-node lookups resolve top-level
    // upstreams, so every key built here is a top-level id; body nodes are
    // keyed by their own id in `attribute_body`. Returns `None` for an
    // unknown name (an undeclared upstream already diagnosed elsewhere).
    let top_id = |name: &str| -> Option<PlanNodeId> { top_level_ids.get(name).copied() };

    // Attribute every node in a composition body (recursively through
    // nested bodies) to the call-site's source set, keyed by each body
    // node's own `PlanNodeId` (read off the body's mini-DAG) so a body node
    // named the same as a top-level node stays distinct.
    fn attribute_body(
        body_id: CompositionBodyId,
        call_site_sources: &std::collections::BTreeSet<String>,
        artifacts: &crate::plan::bind_schema::CompileArtifacts,
        node_sources: &mut HashMap<PlanNodeId, std::collections::BTreeSet<String>>,
    ) {
        let Some(body) = artifacts.body_of(body_id) else {
            return;
        };
        for &idx in body.name_to_idx.values() {
            node_sources
                .entry(body.graph[idx].id())
                .or_default()
                .extend(call_site_sources.iter().cloned());
        }
        for nested in &body.nested_body_ids {
            attribute_body(*nested, call_site_sources, artifacts, node_sources);
        }
    }

    // The driving input's upstream node name for a combine (resolved by the
    // combine's id), if the planner picked one (combines that fail driver
    // selection are absent).
    let combine_driver_upstream = |combine_id: PlanNodeId| -> Option<String> {
        let qualifier = artifacts.combine_driving.get(&combine_id)?;
        let inputs = artifacts.combine_inputs.get(&combine_id)?;
        inputs
            .get(qualifier)
            .map(|ci| ci.upstream_name.as_ref().to_string())
    };

    // Union of the source sets feeding the named (top-level) producers,
    // resolved against the sets recorded for already-walked nodes.
    let union_of = |producers: &[&str],
                    sources: &HashMap<PlanNodeId, std::collections::BTreeSet<String>>|
     -> std::collections::BTreeSet<String> {
        producers
            .iter()
            .filter_map(|inp| top_id(inp).and_then(|id| sources.get(&id)))
            .flat_map(|s| s.iter().cloned())
            .collect()
    };

    // Union of the source sets feeding a composition's `inputs:` port
    // bindings — the authoritative call-site connectivity. `header.input`
    // (what `direct_input_names` reports for a Composition) names only the
    // single primary port, so it must NOT be used for a multi-port
    // composition: a downstream `$doc` read off the composition output, or
    // a body `$doc` access, can resolve against any bound port's source.
    let composition_call_site_sources =
        |inputs: &IndexMap<String, String>,
         sources: &HashMap<PlanNodeId, std::collections::BTreeSet<String>>|
         -> std::collections::BTreeSet<String> {
            let producers: Vec<&str> = inputs
                .values()
                .map(|upstream| upstream.split('.').next().unwrap_or(upstream))
                .collect();
            union_of(&producers, sources)
        };

    for spanned in nodes {
        let name = spanned.value.name().to_string();
        let sources: std::collections::BTreeSet<String> = match &spanned.value {
            PipelineNode::Source { .. } => std::iter::once(name.clone()).collect(),
            // A joined record carries only the driving input's document
            // context, so a Combine takes the driving input's source set —
            // not the union of every input. Falls back to the input union
            // when the planner could not pick a driver (the combine is then
            // omitted from the DAG, so the set is unused either way).
            PipelineNode::Combine { .. } => top_id(&name)
                .and_then(combine_driver_upstream)
                .and_then(|driver| {
                    top_id(&driver)
                        .and_then(|id| node_sources.get(&id))
                        .cloned()
                })
                .unwrap_or_else(|| union_of(&spanned.value.direct_input_names(), &node_sources)),
            // A composition forwards the union of EVERY bound input port's
            // source set, not just its primary port — a downstream node
            // reading `$doc` off the composition output can see any port's
            // document context. This matches the body-node attribution
            // below, which unions the same port sources.
            PipelineNode::Composition { inputs, .. } => {
                composition_call_site_sources(inputs, &node_sources)
            }
            // Every other non-Source variant inherits the union of its
            // direct inputs' source sets.
            other => union_of(&other.direct_input_names(), &node_sources),
        };

        // A composition's body nodes feed from the call-site `inputs:`
        // port bindings — union every bound port's source set so a body
        // `$doc` access is attributed to whichever input could supply its
        // envelope. That union is exactly the source set the Composition
        // arm above computed into `sources`, so reuse it.
        if let PipelineNode::Composition { .. } = &spanned.value
            && let Some(comp_id) = top_id(&name)
            && let Some(&body_id) = artifacts.composition_body_assignments.get(&comp_id)
        {
            attribute_body(body_id, &sources, artifacts, &mut node_sources);
        }

        if let Some(id) = top_id(&name) {
            node_sources.insert(id, sources);
        }
    }

    node_sources
}
