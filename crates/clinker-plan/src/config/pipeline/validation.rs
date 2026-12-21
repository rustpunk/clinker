//! Config-level validation passes (dotted node names, `validate_config`, inert metadata,
//! node encodings, HL7 split fields, and CSV single-byte options).

use super::super::*;
use super::error_handling::ErrorStrategy;
use super::lineage_and_doc::{
    Cardinality, edi_file_level_segment, generic_output_envelope, trace_output_lineage,
    unconsolidated_stripper,
};
use super::{PipelineConfig, reserved_names_for};
use crate::yaml::Spanned;
use clinker_core_types::QuoteName;
// Default `fNN`/`eNN` ceilings each reader enforces, referenced by the HL7
// split-field reachability check and the `$doc` positional-bound validation
// so the planner's bounds cannot drift from the reader's own constants.
use clinker_format::HL7_DEFAULT_MAX_FIELDS;
use std::collections::HashMap;

/// The E010 diagnostic for a node name carrying the reserved `.`, or
/// `None` when the name is clean.
///
/// `.` addresses something other than a node: a branch of a route
/// (`split.high`) and a node inside a composition call site
/// (`enrich.ref`). A node whose own name carries one renders identically
/// to one of those paths, so the key derived from it names two different
/// things — a top-level output `enrich.ref` and the body node `ref` under
/// call site `enrich` are indistinguishable downstream. The rule holds for
/// every node kind, so callers pass a name and a span and never a variant.
pub(crate) fn dotted_node_name_diagnostic(
    name: &str,
    span: clinker_core_types::LabeledSpan,
) -> Option<clinker_core_types::Diagnostic> {
    if !name.contains('.') {
        return None;
    }
    let corrected = name.replace('.', "_");
    Some(clinker_core_types::Diagnostic::error(
        "E010",
        format!(
            "node name {name:?} is invalid: '.' is reserved for branch \
             references and composition call-site paths; rename the node to \
             {corrected:?} (use underscores or hyphens) and update every \
             reference to it"
        ),
        span,
    ))
}

/// Post-deserialization validation.
pub(crate) fn validate_config(config: &PipelineConfig) -> Result<(), ConfigError> {
    if let Some(threshold) = config.error_handling.type_error_threshold
        && !(threshold.is_finite() && (0.0..=1.0).contains(&threshold))
    {
        return Err(ConfigError::Validation(format!(
            "[E368] error_handling.type_error_threshold = {threshold}: must be a finite \
             fraction in [0.0, 1.0]"
        )));
    }

    // Pipeline-level memory knobs. `resume_threshold` is the low watermark
    // of the pause/resume hysteresis band; it must sit strictly inside
    // `(0, spill_threshold)` so the resume point is below the pause point
    // and a dead zone separates the two (anti-thrash). Rejecting a
    // set-but-out-of-range value here — before any executor construction —
    // surfaces a bad fraction on `--explain` and to in-process callers as a
    // typed plan-time error rather than a runtime surprise. `None` skips the
    // check and takes the 0.70 default at arbitrator-build time.
    if let Some(resume) = config.pipeline.memory.resume_threshold {
        let spill = crate::config::utils::DEFAULT_SPILL_THRESHOLD;
        if !(resume > 0.0 && resume < spill) {
            return Err(ConfigError::Validation(format!(
                "[E324] pipeline.memory.resume_threshold = {resume}: must be greater than 0 \
                 and less than the soft/spill threshold ({spill}); the resume watermark has to \
                 sit below the pause threshold to form a hysteresis band. \
                 See: clinker explain --code E324"
            )));
        }
    }

    for body in config.source_bodies() {
        let input = &body.source;
        // `resource:` replaces file discovery only for a Source authored in a
        // composition body. Pipeline parsing cannot know that enclosing scope,
        // so defer every resource-bearing Source to the contextual bind walk:
        // it rejects the top-level form and validates the body slot/binding.
        // In particular, do not let E211 mask the resource-specific diagnostic
        // merely because the direct matcher is intentionally absent.
        if body.resource.is_some() {
            continue;
        }
        // Matcher-exclusivity, gated on transport. A file transport
        // resolves its file set through the discovery layer's
        // `path`/`glob`/`regex`/`paths` matchers, so exactly one must be
        // set — surfaced here at config time (E210/E211) rather than only
        // when `discover` runs at CLI time, so a misconfigured file source
        // fails on `--explain` and in-process executor callers too. The
        // discovery layer keeps its own `pick_matcher` guard for the
        // direct-`discover` path; this is the parse/validate-time mirror.
        if input.transport.is_file() {
            let matcher_count = [
                input.path.is_some(),
                input.glob.is_some(),
                input.regex.is_some(),
                input.paths.is_some(),
            ]
            .into_iter()
            .filter(|&set| set)
            .count();
            match matcher_count {
                1 => {}
                0 => {
                    return Err(ConfigError::Validation(format!(
                        "[E211] source {}: file transport declares no matcher; set exactly \
                         one of `path`, `glob`, `regex`, `paths`",
                        input.name.quoted_name()
                    )));
                }
                _ => {
                    let which: Vec<&str> = [
                        ("path", input.path.is_some()),
                        ("glob", input.glob.is_some()),
                        ("regex", input.regex.is_some()),
                        ("paths", input.paths.is_some()),
                    ]
                    .into_iter()
                    .filter_map(|(name, set)| set.then_some(name))
                    .collect();
                    return Err(ConfigError::Validation(format!(
                        "[E210] source {}: file transport declares more than one matcher \
                         ({}); set exactly one of `path`, `glob`, `regex`, `paths`",
                        input.name.quoted_name(),
                        which.join(", ")
                    )));
                }
            }
        } else {
            // The rest transport never goes through fs discovery, so a
            // file matcher on it is dead config that would mislead a
            // reader into thinking the source reads from disk. Reject it
            // so the transport's intent is unambiguous.
            let matchers: Vec<&str> = [
                ("path", input.path.is_some()),
                ("glob", input.glob.is_some()),
                ("regex", input.regex.is_some()),
                ("paths", input.paths.is_some()),
            ]
            .into_iter()
            .filter_map(|(name, set)| set.then_some(name))
            .collect();
            if !matchers.is_empty() {
                return Err(ConfigError::Validation(format!(
                    "[E219] source {}: {} transport declares file matcher(s) ({}); the rest \
                     transport reads from its endpoint, not the filesystem — remove the \
                     matcher key(s)",
                    input.name.quoted_name(),
                    input.transport.transport_name(),
                    matchers.join(", ")
                )));
            }

            // REST decodes each response body through the declared on-disk
            // format, so only the byte-stream formats with multi-record
            // bodies (`json`/`xml`) are meaningful.
            if !matches!(input.format, InputFormat::Json(_) | InputFormat::Xml(_)) {
                return Err(ConfigError::Validation(format!(
                    "[E220] source {}: rest transport decodes response bodies through the \
                     declared format, which must be `json` or `xml` (got `{}`)",
                    input.name.quoted_name(),
                    input.format.format_name()
                )));
            }
        }

        if let InputFormat::Hl7(Some(opts)) = &input.format {
            validate_hl7_split_fields(&input.name, opts)?;
        }

        // A CSV `delimiter` / `quote_char` lowers to a single byte on the
        // reader; reject any value that would truncate lossily so the failure
        // is a plan diagnostic rather than a wrong byte silently applied at
        // runtime.
        if let InputFormat::Csv(Some(opts)) = &input.format {
            if let Some(delimiter) = &opts.delimiter {
                validate_csv_byte_option("source", &input.name, "delimiter", delimiter)?;
            }
            if let Some(quote_char) = &opts.quote_char {
                validate_csv_byte_option("source", &input.name, "quote_char", quote_char)?;
            }
        }

        // A `json_pointer` extract must be a valid RFC 6901 pointer: either
        // empty (the whole document) or a `/`-introduced path. A slashless
        // value like `Head` decodes to zero segments — indistinguishable from
        // the empty pointer — and would silently match the root document
        // instead of the intended section. Reject it at authoring time so a
        // typo fails on `--explain` rather than materializing the wrong
        // metadata at runtime.
        if let Some(envelope) = &input.envelope {
            for (section_name, section) in &envelope.sections {
                if let clinker_format::EnvelopeExtract::JsonPointer(pointer) = &section.extract
                    && !pointer.is_empty()
                    && !pointer.starts_with('/')
                {
                    return Err(ConfigError::Validation(format!(
                        "[E222] source {source}: envelope section '{section_name}' declares \
                         `json_pointer: {pointer:?}`, which is not a valid RFC 6901 pointer — a \
                         pointer must be empty (the whole document) or start with `/` (e.g. \
                         `/{pointer}`)",
                        source = input.name.quoted_name(),
                    )));
                }
            }

            // For X12 / EDIFACT / HL7, only the file-level header segment is
            // extractable as a declared envelope section: X12 `ISA`, EDIFACT
            // `UNB`, HL7 `FHS`. The readers reject any other `extract.segment:`
            // tag — and any non-`segment` extract — at read time in
            // `prepare_document`; the nested tiers (X12 GS/ST, EDIFACT UNH, HL7
            // BHS/MSH) surface as nested `$doc` levels rather than declared
            // sections, and trailer segments are validated as they stream, not
            // exposed as sections. Mirror that check here so the mistake fails
            // on `--explain` rather than only when the reader opens the source.
            if let Some(file_level_tag) = edi_file_level_segment(&input.format) {
                for (section_name, section) in &envelope.sections {
                    let extractable = matches!(
                        &section.extract,
                        clinker_format::EnvelopeExtract::Segment(tag) if tag == file_level_tag
                    );
                    if !extractable {
                        let declared = match &section.extract {
                            clinker_format::EnvelopeExtract::Segment(tag) => {
                                format!("segment `{tag}`")
                            }
                            clinker_format::EnvelopeExtract::XmlPath(_) => {
                                "an `xml_path` extract".to_string()
                            }
                            clinker_format::EnvelopeExtract::JsonPointer(_) => {
                                "a `json_pointer` extract".to_string()
                            }
                            clinker_format::EnvelopeExtract::RecordType(_) => {
                                "a `record_type` extract".to_string()
                            }
                        };
                        return Err(ConfigError::Validation(format!(
                            "[E357] source {source}: envelope section '{section_name}' declares \
                             {declared} on a {fmt} source, but only the file-level header segment \
                             `{file_level_tag}` is extractable as a declared section — it is the \
                             one segment the reader resolves from its bounded header pre-scan. \
                             Nested tiers surface as nested `$doc` levels, not declared sections, \
                             and trailer segments are validated by the reader, not exposed as \
                             sections. Use `extract: {{ segment: {file_level_tag} }}`, or drop the \
                             section",
                            source = input.name.quoted_name(),
                            fmt = input.format.format_name()
                        )));
                    }
                }
            }
        }
    }

    // Single-envelope output formats wrap every record in one frame whose
    // trailer counts are recomputed and written only at end of stream:
    // EDIFACT's UNB..UNZ interchange, X12's ISA..IEA interchange, and HL7
    // v2's FHS..FTS batch/file structure. Byte-limit file splitting flushes
    // (and therefore finalizes) the writer mid-stream, which seals the
    // envelope after the first split and emits later records — with their
    // fresh headers — after the trailer. There is no meaningful way to
    // split one envelope across files, so reject the combination up front
    // rather than emit a structurally corrupt envelope that still reports
    // run success. One pass over the outputs keeps these per-format
    // rejections in lockstep; a fourth single-envelope format is one match
    // arm, not a fourth copied loop.
    for output in config.sink_configs() {
        if let Some(split) = &output.split {
            SplitNaming::parse(&split.naming).map_err(|error| {
                ConfigError::Validation(format!(
                    "[E367] output {:?}: invalid split naming {:?}: {error}; use a pattern such as `{{stem}}_{{seq:04}}.{{ext}}`",
                    output.name, split.naming,
                ))
            })?;
        }
        // The CSV writer lowers `delimiter` to a single byte; reject a lossy
        // value here for the same reason the source side does.
        if let OutputFormat::Csv(Some(opts)) = &output.format
            && let Some(delimiter) = &opts.delimiter
        {
            validate_csv_byte_option("output", &output.name, "delimiter", delimiter)?;
        }

        // Each indivisible-envelope format maps to its diagnostic code, the
        // `format:` token a user wrote, and the structural-envelope phrase
        // naming why it can't be split; splittable formats yield `None`.
        let envelope = match output.format {
            OutputFormat::Edifact(_) => Some((
                "E323",
                "edifact",
                "an EDIFACT interchange is a single UNB..UNZ envelope",
            )),
            OutputFormat::X12(_) => Some((
                "E338",
                "x12",
                "an X12 interchange is a single ISA..IEA envelope",
            )),
            OutputFormat::Hl7(_) => Some((
                "E339",
                "hl7",
                "an HL7 v2 batch/file envelope is a single FHS..FTS structure",
            )),
            OutputFormat::Swift(_) => Some((
                "E342",
                "swift",
                "a SWIFT MT message is a single brace-balanced {1:..}..{5:..} envelope",
            )),
            OutputFormat::Csv(_)
            | OutputFormat::Json(_)
            | OutputFormat::Xml(_)
            | OutputFormat::FixedWidth(_) => None,
        };
        if let Some((code, format_token, envelope_phrase)) = envelope
            && output.split.is_some()
        {
            return Err(ConfigError::Validation(format!(
                "[{code}] output {name}: `{format_token}` output cannot be combined \
                 with `split` — {envelope_phrase} and cannot be divided across files; \
                 remove the `split` block or choose a splittable format",
                name = output.name.quoted_name(),
            )));
        }
    }

    // [E355] A single-document output format frames ONE top-level envelope for
    // its entire record stream. If the body feeding it is SHAPE-PROVABLY
    // multi-document — a >=2-input Merge, or an explicit `paths:` list of >= 2
    // files — with no consolidating node on the path (a
    // Combine/Aggregate/Composition, or an Envelope with `strategy: concat`),
    // every input document's records collapse into that one envelope, silently
    // merging distinct interchanges/messages. This plan-time gate rejects the
    // shape-provable case at `compile()` so the failure is a `clinker explain`
    // diagnostic, not a mid-run abort. Content-dependent multiplicity (a
    // `glob:`/`regex:` source that may match one file, a structured single file
    // that may hold one interchange) is left to the runtime guard (#584), which
    // rejects precisely when a second concrete grain materializes — so a
    // single-document round-trip like `x12 -> x12` stays legal here.
    // Multi-document formats (CSV/JSON/XML/fixed-width) frame a valid document
    // sequence and are unaffected. Independent of `reconstruct_envelope` so it
    // survives the later removal of that flag.
    for output in config.sink_configs() {
        if !output.format.is_single_document() {
            continue;
        }
        // Per-file fan-out (`split:`, or a `{source_file}` / `{source_path}`
        // path template) routes each document to its own output file, so every
        // document lands in its own valid single-document envelope rather than
        // being merged into one — exactly the remedy this gate's message names.
        let per_file_fanout = output.split.is_some() || output.has_per_record_path_tokens();
        if per_file_fanout {
            continue;
        }
        if trace_output_lineage(config, &output.name).body_cardinality == Cardinality::Multi {
            return Err(ConfigError::Validation(format!(
                "[E355] output {name}: `{format}` output frames a single top-level \
                 document envelope, but its body can carry more than one document with no \
                 consolidating node on the path — every input document's records would \
                 collapse into one envelope, silently merging distinct messages/interchanges. \
                 Insert an `envelope` node with `strategy: concat` to consolidate the body \
                 into one document, route each document to its own output via a per-document \
                 `split:` / `{{source_file}}` path template, or choose a document-sequence \
                 format (csv / json / xml / fixed_width)",
                name = output.name.quoted_name(),
                format = output.format.format_name()
            )));
        }
    }

    // Document-level DLQ cannot coexist with per-source-file fan-out output.
    // Under `dlq_granularity: document` the engine buffers each document and
    // decides flush-vs-reject at its boundary, opening ONE writer for the
    // Output; a per-source-file fan-out (`{source_file}` / `{source_path}`
    // in the path template over a multi-file source) instead routes each
    // record to a writer keyed by its own file. The two writer models are
    // mutually exclusive — a buffered-then-flushed document cannot also be
    // streamed per-record to a file-keyed writer — so reject the
    // combination up front rather than silently dropping every clean
    // document (the fan-out writer registry is keyed differently than the
    // single writer the document buffer flushes to).
    if config.any_source_has_document_dlq() {
        for output in config.sink_configs() {
            if output.has_per_record_path_tokens() {
                return Err(ConfigError::Validation(format!(
                    "[E343] output {name}: a per-source-file output template \
                     (`{{source_file}}` / `{{source_path}}`) cannot be combined with a \
                     source declaring `dlq_granularity: document` — document-level \
                     dead-lettering buffers each document and flushes it to a single \
                     writer, which is incompatible with per-record file fan-out; use a \
                     single output path, or set `dlq_granularity: record`",
                    name = output.name.quoted_name(),
                )));
            }
        }
    }

    // Document-level dead-lettering is in direct tension with `fail_fast`:
    // `dlq_granularity: document` says "do not abort the run on a bad
    // document — dead-letter it and keep processing", while `fail_fast` says
    // "abort on the first error". Under `fail_fast` a per-record failure
    // aborts before any document-DLQ disposition, AND a malformed-envelope
    // structural-count failure would dead-letter-and-continue, so the two
    // settings give contradictory dispositions for the same run. Reject the
    // combination up front rather than silently no-op'ing a user-set field.
    if config.any_source_has_document_dlq()
        && config.error_handling.strategy == ErrorStrategy::FailFast
    {
        let source = config
            .source_configs()
            .find(|s| s.dlq_granularity == DlqGranularity::Document)
            .map(|s| s.name.as_str())
            .unwrap_or("");
        return Err(ConfigError::Validation(format!(
            "[E344] source {source}: `dlq_granularity: document` cannot be combined \
             with `error_handling.strategy: fail_fast` — document-level dead-lettering \
             keeps the run going past a bad document, which contradicts fail-fast's \
             abort-on-first-error. Use `strategy: continue` with \
             `dlq_granularity: document`, or set `dlq_granularity: record` to keep \
             fail-fast",
            source = source.quoted_name()
        )));
    }

    // Document-level and correlation-key rejection both defer terminal writes
    // until a population has a final clean/failed disposition, but they key
    // and commit different populations (source file versus correlation key).
    // No combined writer boundary exists, so accepting both would let planner
    // and runtime precedence select different physical-writer modes. Reject
    // the ambiguous pairing before an executable plan can be produced.
    if config.any_source_has_document_dlq() && config.any_source_has_correlation_key() {
        let document_source = config
            .source_configs()
            .find(|source| source.dlq_granularity == DlqGranularity::Document)
            .map(|source| source.name.as_str())
            .unwrap_or("");
        let correlated_source = config
            .source_bodies()
            .find(|source| source.correlation_key.is_some())
            .map(|source| source.source.name.as_str())
            .unwrap_or("");
        return Err(ConfigError::Validation(format!(
            "[E370] source {document_source} declares `dlq_granularity: document`, but \
             source {correlated_source} declares `correlation_key` — document and \
             correlation rejection use different atomic populations and cannot share one \
             output writer boundary. Keep document rejection by removing every \
             `correlation_key`, or keep correlation rejection by setting \
             `dlq_granularity: record`",
            document_source = document_source.quoted_name(),
            correlated_source = correlated_source.quoted_name()
        )));
    }

    // `reconstruct_envelope` drives a single per-document writer through the
    // punctuation-unaware Output arm, which streams each record straight
    // through one writer with per-document header/footer framing. Three
    // pipeline shapes silently misbehave when combined with it, so each is
    // rejected up front rather than producing wrong output that reports
    // success:
    //
    //  * per-file `split` / fan-out: the envelope arm consults only the
    //    single-writer registry, never the per-file fan-out registry, so a
    //    file-keyed Output finds no writer and silently drops EVERY record
    //    while the run counters still report them written — total silent data
    //    loss.
    //  * `dlq_granularity: document`: the document-DLQ Output arm takes
    //    precedence over the envelope arm, so the framing hooks never fire and
    //    envelope reconstruction silently does nothing.
    //  * `correlation_key`: correlation buffering owns the writes through its
    //    own commit terminal, which the envelope arm bypasses — dirty groups
    //    would leak into the framed output and inflate `ok_count`.
    if config.any_sink_reconstructs_envelope() {
        // Source-level conflicts are pipeline-wide (any envelope Output is
        // incompatible with them), so resolve them once. The per-output loop
        // below names the offending output directly — no re-derivation.
        let has_document_dlq = config.any_source_has_document_dlq();
        let has_correlation_key = config.any_source_has_correlation_key();
        // E346 scopes its section-name check to the sources that actually FEED
        // each Output (not the pipeline-wide union), so a header/footer naming
        // a section declared only on a non-feeding source is rejected — that
        // would otherwise emit a silently-empty header/footer.
        let source_envelope_by_name: HashMap<&str, &crate::config::SourceConfig> = config
            .source_configs()
            .map(|s| (s.name.as_str(), s))
            .collect();
        for output in config.sink_configs() {
            if !output.reconstruct_envelope {
                continue;
            }
            let out = &output.name;
            let per_file_fanout = output.split.is_some() || output.has_per_record_path_tokens();
            if per_file_fanout {
                return Err(ConfigError::Validation(format!(
                    "[E347] output {out}: `reconstruct_envelope` cannot be combined \
                     with per-file output splitting (`split:`) or a per-source-file path \
                     template (`{{source_file}}` / `{{source_path}}`) — envelope \
                     reconstruction frames one document stream into a single writer, \
                     which is incompatible with routing each record to a file-keyed \
                     writer. Use a single output path without `split:`, or drop \
                     `reconstruct_envelope`",
                    out = out.quoted_name(),
                )));
            }
            if has_document_dlq {
                return Err(ConfigError::Validation(format!(
                    "[E347] output {out}: `reconstruct_envelope` cannot be combined with a \
                     source declaring `dlq_granularity: document` — document-level \
                     dead-lettering routes the Output through its own per-document buffer, \
                     which takes precedence over envelope framing and silently leaves the \
                     header/footer unwritten. Use `dlq_granularity: record`, or drop \
                     `reconstruct_envelope`",
                    out = out.quoted_name()
                )));
            }
            if has_correlation_key {
                return Err(ConfigError::Validation(format!(
                    "[E347] output {out}: `reconstruct_envelope` cannot be combined with a \
                     source declaring `correlation_key` — correlation buffering owns the \
                     writes through its own commit stage, which envelope framing bypasses, so \
                     dirty correlation groups would leak into the framed output and inflate \
                     the success counts. Drop `correlation_key`, or drop `reconstruct_envelope`",
                    out = out.quoted_name()
                )));
            }

            // Trace this Sink's upstream lineage once: the sources feeding it
            // (for the E346 section-name scoping) and any document-lineage
            // stripper on the path (for the guard just below).
            let lineage = trace_output_lineage(config, out);

            // A cross-document `Combine` / global-or-per-document `Aggregate` /
            // opaque `Composition` upstream emits records with a synthetic
            // (`<merged>`) document context, which the envelope arm streams
            // UNFRAMED. For JSON that means body bytes outside any open
            // document object — malformed JSON — and for every format it means
            // silently dropped framing / a miscounted footer. This is legal,
            // though, when an `Envelope` node sits between the stripper and the
            // Output: it re-frames the merged stream into a consolidated
            // document, so the per-document framing has a grain to attach to.
            // Reject only when no such consolidation is present; the E355
            // cardinality gate above then enforces that a single-document output
            // actually gets a consolidating (`concat`) Envelope.
            if lineage.lineage_stripper.is_some()
                && let Some(stripper) = unconsolidated_stripper(config, out)
            {
                return Err(ConfigError::Validation(format!(
                    "[E347] output {out}: `reconstruct_envelope` cannot be combined with an \
                     upstream node ({stripper}) that strips document lineage unless an \
                     `envelope` node with `strategy: concat` consolidates the merged stream \
                     first — a Combine, Aggregate, or Composition emits records with no \
                     originating document, so the per-document envelope cannot be framed around \
                     them (the framing arm would stream them unframed, e.g. producing malformed \
                     JSON). Insert an `envelope` node with `strategy: concat` between {stripper} \
                     and this output to consolidate the merged stream into one document, or drop \
                     `reconstruct_envelope`",
                    out = out.quoted_name(),
                    stripper = stripper.quoted_name()
                )));
            }

            // E346: the output-envelope config (header/footer sections + a
            // possible computed footer) must reference sections the FEEDING
            // sources actually declare, and a computed footer count is
            // unsupported on a format whose lines are positional (fixed-width).
            // Only checked for an Output that reconstructs the envelope AND
            // carries an envelope config; a flag-on Output with no envelope
            // config frames nothing and is fine.
            let Some((envelope_cfg, supports_computed_footer)) =
                generic_output_envelope(&output.format)
            else {
                continue;
            };
            // Sections declared by THIS output's feeding sources only — a
            // header/footer naming a section that exists solely on a
            // non-feeding source would emit an empty header/footer silently,
            // the exact failure E346 exists to catch.
            let feeding_sections: std::collections::BTreeSet<&str> = lineage
                .feeding_sources
                .iter()
                .filter_map(|s| source_envelope_by_name.get(s.as_str()))
                .filter_map(|s| s.envelope.as_ref())
                .flat_map(|e| e.sections.keys().map(|k| k.as_str()))
                .collect();
            for (role, section) in [
                ("header_from_doc", envelope_cfg.header_from_doc.as_deref()),
                ("footer_from_doc", envelope_cfg.footer_from_doc.as_deref()),
            ] {
                let Some(section) = section else { continue };
                if !feeding_sections.contains(section) {
                    let declared: Vec<&str> = feeding_sections.iter().copied().collect();
                    return Err(ConfigError::Validation(format!(
                        "[E346] output {out}: envelope {role} references section \
                         '{section}' which no source feeding this output declares an \
                         `envelope:` section for. Sections declared by the feeding \
                         source(s): {declared:?}. Name a declared section, or add the \
                         section to a feeding source's `envelope:` config",
                        out = out.quoted_name()
                    )));
                }
            }
            if envelope_cfg.footer_record_count_field.is_some() {
                // A computed count is injected INTO the footer section, so it
                // requires a `footer_from_doc` to attach to — a count-only
                // footer has no section to ride and would otherwise be silently
                // dropped (the writer emits a footer only when its section is
                // present on the document).
                if envelope_cfg.footer_from_doc.is_none() {
                    return Err(ConfigError::Validation(format!(
                        "[E346] output {out}: envelope `footer_record_count_field` requires \
                         `footer_from_doc` — the computed record count is injected into the \
                         footer section, so a footer section must be named for it to attach to. \
                         Add `footer_from_doc`, or drop `footer_record_count_field`",
                        out = out.quoted_name()
                    )));
                }
                if !supports_computed_footer {
                    return Err(ConfigError::Validation(format!(
                        "[E346] output {out}: envelope `footer_record_count_field` is not \
                         supported for {} output — a fixed-width line has no field to inject a \
                         computed count into without a width declaration. Drop \
                         `footer_record_count_field`, or use a CSV / JSON / XML output",
                        output.format.format_name(),
                        out = out.quoted_name()
                    )));
                }
            }
        }
    }

    // Validate the flat `vars:` block (`$vars.<key>` static config)
    if let Some(ref vars) = config.pipeline.vars {
        for (name, decl) in vars {
            if let Some(default) = &decl.default {
                check_scoped_var_default("vars", name, decl.var_type, default)?;
            }
        }
    }

    // Node-scoped checks (wired Envelope trailer, Transform `declares:`,
    // log directives, per-Transform `batch_size`) live in
    // `validate_node_configs`, which composition-body binding also runs
    // over `.comp.yaml` body nodes — a body node is held to exactly the
    // same checks as a top-level node. Surface the first violation as
    // the validation error, matching the fail-fast shape of the checks
    // above.
    if let Some(violation) = validate_node_configs(&config.nodes).into_iter().next() {
        return Err(ConfigError::Validation(violation.message));
    }

    validate_unique_scoped_declarations(config)?;

    // Reject a zero pipeline-level `batch_size`: a zero-event batch
    // never flushes, so it would accumulate a whole stage in memory —
    // the inverse of the streaming handoff's purpose. Omitting the knob
    // (`None`) inherits the built-in default and is the common case.
    // The per-Transform override is checked in `validate_node_configs`.
    if config.pipeline.batch_size == Some(0) {
        return Err(ConfigError::Validation(
            "pipeline.batch_size must be >= 1 (omit it to use the default)".to_string(),
        ));
    }

    Ok(())
}

/// Reject reserved pipeline metadata that has no supported runtime effect.
///
/// Fields stay typed and spanned through YAML admission so every explicit
/// occurrence, including empty strings/maps and `false`, produces its own
/// diagnostic. Sorting by the authored location keeps output stable even
/// though `PipelineMeta`'s Rust field order differs from the YAML order.
pub(crate) fn validate_inert_metadata(
    config: &PipelineConfig,
) -> Vec<clinker_core_types::Diagnostic> {
    use clinker_core_types::span::Span;
    use clinker_core_types::{Diagnostic, LabeledSpan};

    fn authored_span<T>(value: &Spanned<T>) -> Span {
        let line = value.referenced.line() as u32;
        if line > 0 {
            Span::line_only(line)
        } else {
            Span::SYNTHETIC
        }
    }

    let mut diagnostics = Vec::new();
    if let Some(value) = &config.pipeline.date_locale {
        diagnostics.push(
            Diagnostic::error(
                "E119",
                "pipeline.date_locale is unsupported: date parsing has no locale-aware runtime behavior",
                LabeledSpan::primary(authored_span(value), "unsupported date_locale value"),
            )
            .with_help(
                "remove `date_locale:`; use explicit `date_formats:` entries for supported date parsing",
            ),
        );
    }
    if let Some(value) = &config.pipeline.log_rules {
        diagnostics.push(
            Diagnostic::error(
                "E124",
                "pipeline.log_rules is unsupported: pipeline-authored telemetry routing is not consumed",
                LabeledSpan::primary(authored_span(value), "unsupported log_rules value"),
            )
            .with_help(
                "remove the entire `log_rules:` entry; configure runtime logging outside pipeline YAML",
            ),
        );
    }
    if let Some(value) = &config.pipeline.include_provenance {
        diagnostics.push(
            Diagnostic::error(
                "E125",
                "pipeline.include_provenance is unsupported: it does not attach output provenance",
                LabeledSpan::primary(
                    authored_span(value),
                    "unsupported include_provenance value",
                ),
            )
            .with_help(
                "remove `include_provenance:` and set `write_meta: true` in each intended Sink config",
            ),
        );
    }
    diagnostics.sort_by_key(|diagnostic| diagnostic.primary.span.start);
    diagnostics
}

/// A node-scoped config violation found by [`validate_node_configs`]:
/// the offending node's index in the validated slice plus the same
/// human-readable message top-level validation reports.
pub(crate) struct NodeConfigViolation {
    /// Index into the node slice passed to [`validate_node_configs`],
    /// so callers can anchor a diagnostic span to the offending node.
    pub(crate) node_index: usize,
    pub(crate) message: String,
}

/// Node-scoped config checks that need only the node list — no
/// source/output/pipeline context. Shared by top-level
/// [`validate_config`] (which surfaces the first violation as
/// [`ConfigError::Validation`]) and composition-body binding (which
/// surfaces every violation as an `E115` diagnostic), so a node inside
/// a `.comp.yaml` body cannot bypass a check a top-level node would
/// fail.
pub(crate) fn validate_node_configs(nodes: &[Spanned<PipelineNode>]) -> Vec<NodeConfigViolation> {
    let mut violations = Vec::new();

    // Reject a wired `trailer:` port on an Envelope node. A wired `header:` is
    // a real port (it replaces each body grain's ambient envelope with a
    // grain-matched header record), but `trailer:` has no draining path yet, so
    // a wired value would silently do nothing. The undeclared-producer case for
    // a wired `header:` is caught by the unified input-reference pass
    // (E004), exactly as for any other consumer input.
    for (node_index, spanned) in nodes.iter().enumerate() {
        if let Err(message) = validate_node_encoding(&spanned.value) {
            violations.push(NodeConfigViolation {
                node_index,
                message,
            });
        }
        if let PipelineNode::Envelope { header, .. } = &spanned.value
            && header.trailer.is_some()
        {
            violations.push(NodeConfigViolation {
                node_index,
                message: format!(
                    "envelope node {}: explicit `trailer` input wiring is not yet supported — \
                     omit it to frame with the body's own envelope",
                    header.name.quoted_name()
                ),
            });
        }
    }

    // Validate per-Transform `declares:` entries: reserved-name
    // collisions per-scope, and default-type matches.
    for (node_index, spanned) in nodes.iter().enumerate() {
        let PipelineNode::Transform {
            header,
            config: body,
        } = &spanned.value
        else {
            continue;
        };
        for entry in &body.declares {
            let scope_label = match entry.scope {
                pipeline_node::VarScope::Pipeline => "pipeline",
                pipeline_node::VarScope::Source => "source",
                pipeline_node::VarScope::Record => "record",
            };
            if reserved_names_for(entry.scope).contains(&entry.name.as_str()) {
                violations.push(NodeConfigViolation {
                    node_index,
                    message: format!(
                        "transform {}: declares: '{}' is a reserved ${} member name and cannot be used as a variable",
                        header.name.quoted_name(), entry.name, scope_label,
                    ),
                });
            }
            if let Some(default) = &entry.default
                && let Err(err) = check_scoped_var_default(
                    &format!("transform {} declares", header.name.quoted_name()),
                    &entry.name,
                    entry.var_type,
                    default,
                )
            {
                violations.push(NodeConfigViolation {
                    node_index,
                    // `check_scoped_var_default` only ever constructs the
                    // `Validation` variant; unwrap it so the message is not
                    // double-prefixed when the caller re-wraps it.
                    message: match err {
                        ConfigError::Validation(msg) => msg,
                        other => other.to_string(),
                    },
                });
            }
        }
    }

    // Validate the log-directive set on each Transform node in isolation.
    //
    // What one directive says about itself, and what one node's directives say
    // about each other, is answerable from this slice alone. Whether two
    // transforms agree on what an event *name* means is not: they may sit in
    // different scopes and only meet after composition expansion, so that rule
    // lives in the plan-wide `validate_log_event_shapes` pass instead.
    for (node_index, spanned) in nodes.iter().enumerate() {
        if let PipelineNode::Transform {
            header,
            config: body,
        } = &spanned.value
            && let Some(directives) = &body.log
        {
            for error in transform::log_directive_set_validation_errors(directives) {
                violations.push(NodeConfigViolation {
                    node_index,
                    message: format!("transform {}: {error}", header.name.quoted_name()),
                });
            }
        }
    }

    // Reject a zero per-Transform `batch_size` override — same
    // never-flushes hazard as the pipeline-level knob, checked in
    // `validate_config`.
    for (node_index, spanned) in nodes.iter().enumerate() {
        if let PipelineNode::Transform {
            header,
            config: body,
        } = &spanned.value
            && body.batch_size == Some(0)
        {
            violations.push(NodeConfigViolation {
                node_index,
                message: format!(
                    "transform {}: batch_size must be >= 1 (omit it to inherit pipeline.batch_size)",
                    header.name.quoted_name(),
                ),
            });
        }
    }

    violations
}

pub(super) fn validate_node_encoding(node: &PipelineNode) -> Result<(), String> {
    let result = match node {
        PipelineNode::Source { config, .. } => config.source.format.resolved_charset(),
        PipelineNode::Sink { config, .. } => config.sink.format.resolved_charset(),
        _ => Ok(None),
    };
    result
        .map(|_| ())
        .map_err(|error| format!("node {:?}: {error}", node.name()))
}

/// Validate an HL7 source's `split_fields` declarations: each names a
/// reachable positional field (`fNN`, `1 <= N <= max_fields`) with at least
/// one column on every structural axis, and no two splits target the same
/// field.
///
/// # Errors
///
/// Returns [`ConfigError::Validation`] naming the offending split when a
/// `field` is not a `fNN` name, names position 0 or a position past
/// `max_fields`, declares a zero axis width, or duplicates another split's
/// target field.
fn validate_hl7_split_fields(source_name: &str, opts: &Hl7InputOptions) -> Result<(), ConfigError> {
    let Some(splits) = &opts.split_fields else {
        return Ok(());
    };
    let max_fields = opts.max_fields.unwrap_or(HL7_DEFAULT_MAX_FIELDS);
    let mut seen: Vec<usize> = Vec::with_capacity(splits.len());
    for split in splits {
        let position = split.field_position().ok_or_else(|| {
            ConfigError::Validation(format!(
                "source {source_name}: split field {:?} is not a positional `fNN` column name \
                 (e.g. `f08`)",
                split.field,
                source_name = source_name.quoted_name()
            ))
        })?;
        if position > max_fields {
            return Err(ConfigError::Validation(format!(
                "source {source_name}: split field {:?} names position {position}, past the \
                 configured max_fields of {max_fields}; raise `max_fields` or remove the split",
                split.field,
                source_name = source_name.quoted_name()
            )));
        }
        for (axis, count) in [
            ("components", split.components),
            ("subcomponents", split.subcomponents),
            ("repetitions", split.repetitions),
        ] {
            if count == 0 {
                return Err(ConfigError::Validation(format!(
                    "source {source_name}: split field {:?} declares `{axis}: 0`; every axis \
                     width must be at least 1",
                    split.field,
                    source_name = source_name.quoted_name()
                )));
            }
        }
        if seen.contains(&position) {
            return Err(ConfigError::Validation(format!(
                "source {source_name}: field {:?} is split more than once; declare each split \
                 field at most once",
                split.field,
                source_name = source_name.quoted_name()
            )));
        }
        seen.push(position);
    }
    Ok(())
}

/// Reject a CSV `delimiter` / `quote_char` that is not exactly one ASCII byte.
///
/// The byte-oriented CSV reader and writer each take a single byte, so an
/// empty, multi-character, or non-ASCII value would otherwise be silently
/// truncated to its first byte at runtime (`"||"` acting as `|`, a `"→"`
/// applying one byte of its UTF-8 encoding). Catching it here at plan time —
/// before any reader or writer is constructed — turns that lossy surprise into
/// a diagnostic naming the node, the option, and the offending value.
/// `node_kind` is `"source"` or `"output"`; `field` is `"delimiter"` or
/// `"quote_char"`.
///
/// `pub(crate)` so composition-body binding can apply the same check to body
/// Source/Sink nodes, which never flow through top-level `validate_config`.
pub(crate) fn validate_csv_byte_option(
    node_kind: &str,
    node_name: &str,
    field: &str,
    value: &str,
) -> Result<(), ConfigError> {
    let mut chars = value.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) if c.is_ascii() => Ok(()),
        _ => Err(ConfigError::Validation(format!(
            "{node_kind} {node_name}: `{field}: {value:?}` must be exactly one ASCII byte \
             (for example `,`, `|`, or `\\t`); the CSV reader and writer take a single-byte \
             {field}, so an empty, multi-character, or non-ASCII value cannot be applied",
            node_name = node_name.quoted_name()
        ))),
    }
}
