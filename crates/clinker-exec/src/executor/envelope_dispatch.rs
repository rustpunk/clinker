//! `PlanNode::Envelope` dispatch arm.
//!
//! Frames a body stream into per-document documents.
//!
//! With the [`EnvelopeStrategy::Preserve`] strategy this is a transparent
//! framing stage: it drains the body predecessor's full output and re-parks
//! every record into its successors' slots **with the record's document context
//! and grain unchanged**, forwarding the document-boundary punctuations
//! verbatim. A downstream Output therefore frames on the same grains it would
//! have seen without the node — the `preserve` Envelope is byte-identical to
//! today's per-document framing, now declarable as an explicit composable stage.
//!
//! With the [`EnvelopeStrategy::Concat`] strategy the node consolidates: it
//! mints ONE fresh document context for the whole body and re-stamps every
//! drained record onto it, then re-frames the body with a single
//! `DocumentOpen`/`DocumentClose` pair. A multi-document body therefore frames
//! as one document (one open, one close). The consolidated header is the body
//! grains' common envelope — one grain is one output document, so the distinct
//! non-empty headers are folded from the body RECORDS grouped by grain (each
//! record carries the innermost fully-merged envelope, exactly what a
//! reconstruct-envelope writer attaches per output document). An empty set
//! yields a headerless document and a single member yields that common header.
//! Per-level `DocumentOpen` punctuations and ancestor-frame / empty-body
//! documents emit no body records, so they are framing artifacts that do NOT
//! contribute a header — a nested X12 interchange (ISA/GS/ST) whose three levels
//! each open a cumulative envelope is one body grain with one header, not three.
//! Re-stamping touches only the grain (framing) and the ambient `$doc.*` view —
//! each record's `$source.*` is a real tail column stamped at ingest, so it is
//! untouched and concat is lossless on per-record provenance. Two or more
//! distinct non-empty headers across the body grains is rejected
//! ([`PipelineError::EnvelopeMultiHeaderConflict`], E350) rather than silently
//! shadowed.
//!
//! # Inputs
//!
//! The node always wires a `body` input. When a `header:` port is also wired,
//! the node consumes a second predecessor — a 1-row-per-grain header stream —
//! and **replaces** each body grain's ambient envelope with the matching header
//! record (transform-in-place header replacement, attach-by-grain). The plan's
//! `header_upstream` index identifies which predecessor is the header; the body
//! is the other one. A wired `trailer:` port stays rejected at plan validation.
//!
//! # Memory model
//!
//! The node drains the body predecessor's full `NodeBuffer` and materializes
//! it into its own `NodeBuffer` slot — the same re-park model as Cull and
//! Merge. A wired header stream is drained into a per-grain map (one entry per
//! header document, bounded by the document count, not the record count). The
//! slot's arbitrator wrapper provides the memory bound (it spills the slot when
//! the budget trips), so the resident set is the slot's records, not an
//! incrementally-streamed subset. The node registers no spillable stage
//! consumer of its own.

use clinker_record::owned_storage::{OwnedKey, OwnedMap, SharedStorage};
use std::collections::HashMap;
use std::sync::Arc;

use petgraph::Direction;
use petgraph::graph::NodeIndex;

use crate::aggregation::{AggregateEvalScope, eval_expr_in_agg_scope};
use crate::executor::dispatch::{
    ExecutorContext, NodeBufferKey, admit_node_buffer, finalize_node_rooted_windows,
    node_buffer_spill_allowed, require_node_buffer_input, single_input_node_buffer_key,
};
use crate::executor::envelope::{distinct_body_headers, first_body_representative};
use crate::executor::node_buffer::DrainedEvents;
use crate::executor::stream_event::{Punctuation, PunctuationKind};
use clinker_plan::config::pipeline_node::EnvelopeStrategy;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::envelope_synthesis::EnvelopeSynthesis;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode, single_predecessor};
use clinker_record::accumulator::AccumulatorEnum;
use clinker_record::{DocumentContext, DocumentGrain, DocumentId, EnvelopeRecord, Record, Value};
use cxl::plan::BindingArg;
use indexmap::IndexMap;

/// Context carrier kept lazy until the node-kind guard has succeeded. Normal
/// dispatch passes the live executor context directly; the feature-gated
/// mismatch matrix uses the inert carrier to prove rejection precedes body,
/// framing, and buffer access.
pub(crate) enum EnvelopeDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(feature = "test-utils")]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for EnvelopeDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real envelope boundary with an inert context so tests can
    /// prove a wrong node returns before framing state is touched.
    #[doc(hidden)]
    pub fn dispatch_envelope_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_envelope(EnvelopeDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// Execute the `Envelope` arm for `node_idx`. Drains the body predecessor and
/// re-parks the framed body into this node's own `node_buffers` slot.
///
/// `Preserve` re-parks every record with its document context and grain
/// unchanged, forwarding the body's punctuations. `Concat` re-stamps every
/// record onto one consolidated document context and re-frames with a single
/// open/close pair. When a `header:` port is wired, both strategies first
/// replace each body grain's ambient envelope with the grain-matched wired
/// header record, so `preserve` frames each document with its replacement
/// header and `concat` folds the now-replaced headers.
///
/// # Errors
///
/// Returns [`PipelineError::EnvelopeMultiHeaderConflict`] (E350) under `Concat`
/// when the body grains carry two or more distinct non-empty envelope headers —
/// one consolidated document cannot frame two headers without dropping one.
///
/// Returns [`PipelineError::EnvelopeHeaderGrainUnmatched`] (E351) when a wired
/// header record carries a grain that grounds to no in-flight body grain (or is
/// the synthetic / ungrounded grain), so the node cannot place it by grain.
///
/// Returns [`PipelineError::EnvelopeHeaderMultipleForGrain`] (E352) when the
/// wired header stream carries two or more records for one body grain — exactly
/// one header record per document grain is required.
pub(crate) fn dispatch_envelope<'borrow, 'plan>(
    ctx: impl Into<EnvelopeDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let PlanNode::Envelope {
        ref name,
        strategy,
        ref header_input,
        header_upstream,
        ref synthesis,
        ..
    } = *node
    else {
        return Err(crate::executor::invariant::dispatch_mismatch(
            "dispatch_envelope",
            "envelope",
            node.kind_name(),
            node.name(),
        ));
    };
    #[cfg(feature = "test-utils")]
    let EnvelopeDispatchContext::Live(ctx) = ctx.into() else {
        panic!("envelope dispatcher accessed inert context after accepting an envelope node")
    };
    #[cfg(not(feature = "test-utils"))]
    let EnvelopeDispatchContext::Live(ctx) = ctx.into();
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Envelope, name);
    let result: Result<u64, PipelineError> = (|| {
        // Resolve the body predecessor. With no wired header the Envelope has a
        // single incoming neighbor (the body). With a wired header it has two — the
        // body and the header — distinguished by `header_upstream`; the body is the
        // other one. Draining the body slot returns its records and punctuations.
        let header_pred = if header_input.is_empty() {
            None
        } else {
            Some(resolved_header_predecessor(
                name,
                header_input,
                header_upstream,
            )?)
        };
        let body_pred = match header_pred {
            Some(header_pred) => {
                body_predecessor_excluding(current_dag, node_idx, name, header_pred)?
            }
            None => single_predecessor(current_dag, node_idx, "envelope", name)?,
        };
        let body_port = current_dag
            .graph
            .edges_connecting(body_pred, node_idx)
            .next()
            .and_then(|edge| edge.weight().producer_port.as_deref());
        let body_key = single_input_node_buffer_key(
            ctx.walk_reclaim.borrow().slots().buffers(),
            node_idx,
            body_pred,
            body_port,
        );
        let body_input = require_node_buffer_input(
            ctx,
            body_key,
            name,
            current_dag.graph[body_pred].name(),
            body_port,
        )?;
        let (body_input, _body_reservation) =
            body_input.into_materialized_parts(&ctx.memory_budget, name)?;
        let (mut records, puncts) = body_input.drain_split()?;

        // Drain the wired header stream and replace each body grain's ambient
        // envelope with its grain-matched header record. This runs BEFORE the
        // per-strategy step, so `preserve` forwards the replaced headers verbatim
        // and `concat` folds them — the replacement is strategy-independent.
        if let Some(header_pred) = header_pred {
            // The header stream's own punctuations are intentionally dropped: the
            // body's punctuations drive output framing, and the header is a
            // 1-row-per-grain metadata stream whose document boundaries are not part
            // of the framed body.
            let header_port = current_dag
                .graph
                .edges_connecting(header_pred, node_idx)
                .next()
                .and_then(|edge| edge.weight().producer_port.as_deref());
            let header_input = require_node_buffer_input(
                ctx,
                NodeBufferKey::with_port(header_pred, header_port),
                name,
                current_dag.graph[header_pred].name(),
                header_port,
            )?;
            let (header_input, _header_reservation) =
                header_input.into_materialized_parts(&ctx.memory_budget, name)?;
            let (header_records, _header_puncts) = header_input.drain_split()?;
            replace_headers_by_grain(name, &mut records, &header_records)?;
        }

        // Exhaustive over `EnvelopeStrategy`. `preserve` forwards the body
        // (with any replaced headers) unchanged; `concat` consolidates the whole
        // body onto one document; the synthesizing strategies are additive variants
        // that will add their own arms. Both arms re-park into THIS node's own slot
        // — every downstream consumer resolves its input from its predecessor's
        // slot, so writing to `node_idx` is exactly where each successor looks (the
        // Transform/Sort linear-producer convention, not the Route/Cull
        // per-successor fork).
        let (mut records, mut puncts) = match strategy {
            EnvelopeStrategy::Preserve => {
                // Leave each record's grain untouched (header replacement, when
                // wired, preserved the grain) and forward the body's punctuations
                // verbatim.
                (records, puncts)
            }
            EnvelopeStrategy::Concat => consolidate(name, records, puncts)?,
        };

        // Declarative header/footer synthesis layers on top of either strategy: it
        // groups the framed body by document grain (one grain per output document —
        // exactly one after concat, one per body document after preserve) and per
        // grain stamps the synthesized header/footer sections into the document's
        // envelope, then re-stamps the grain's records and punctuations onto the
        // rebuilt context. Skipped when the node declares no synthesis.
        if let Some(synthesis) = synthesis {
            synthesize_sections(ctx, name, synthesis, &mut records, &mut puncts)?;
        }

        let records_out = records.len() as u64;
        crate::executor::step_observer::report(ctx, &current_dag.graph[node_idx], None, &records);
        finalize_node_rooted_windows(ctx, current_dag, node_idx, &records)?;
        admit_node_buffer(
            ctx,
            current_dag,
            name,
            node_idx,
            records,
            puncts,
            node_buffer_spill_allowed(current_dag, node_idx),
        )?;
        Ok(records_out)
    })();
    ctx.finish_operator_signal(op_signal, &result);
    result.map(|_| ())
}

/// Unwrap the resolved header predecessor index for a node whose `header:` port
/// is wired (non-empty `header_input`).
///
/// # Errors
///
/// Returns [`PipelineError::Internal`] when `header_upstream` is `None` despite
/// a wired header — the resolution post-pass guarantees a wired header that
/// passed E004 validation resolves to a predecessor, so a `None` here is an
/// engine bug, not user error.
fn resolved_header_predecessor(
    name: &str,
    header_input: &str,
    header_upstream: Option<NodeIndex>,
) -> Result<NodeIndex, PipelineError> {
    header_upstream.ok_or_else(|| PipelineError::PlanMismatch {
        op: "envelope",
        node: name.to_string(),
        detail: format!(
            "wired header input {header_input:?} did not resolve to a predecessor NodeIndex"
        ),
    })
}

/// Resolve the body predecessor as the node's single incoming neighbor that is
/// NOT the header predecessor. The node has two incoming neighbors when a
/// header is wired — the body and the header.
///
/// # Errors
///
/// Returns [`PipelineError::Internal`] when the node does not have exactly two
/// incoming neighbors, or when neither is the header predecessor — both
/// planner-shape invariants the resolution post-pass guarantees.
fn body_predecessor_excluding(
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
    header_pred: NodeIndex,
) -> Result<NodeIndex, PipelineError> {
    let preds: Vec<NodeIndex> = current_dag
        .graph
        .neighbors_directed(node_idx, Direction::Incoming)
        .collect();
    match preds.as_slice() {
        [a, b] if *a == header_pred => Ok(*b),
        [a, b] if *b == header_pred => Ok(*a),
        [_, _] => Err(PipelineError::PlanMismatch {
            op: "envelope",
            node: name.to_string(),
            detail: "resolved header predecessor is not an incoming neighbor".to_string(),
        }),
        _ => Err(PipelineError::PlanMismatch {
            op: "envelope",
            node: name.to_string(),
            detail: format!(
                "envelope with a wired header expects exactly 2 predecessors, got {}",
                preds.len()
            ),
        }),
    }
}

/// Replace each body record's ambient envelope with the wired header record
/// carried on the SAME document grain — transform-in-place header replacement.
///
/// The grain is the join key: a header record's
/// [`grain`](clinker_record::DocumentContext::grain) names the body document it
/// frames, and its
/// [`envelope_record`](clinker_record::DocumentContext::envelope_record) is the
/// replacement header. Each matched body record's document context is rebuilt
/// via [`with_replaced_envelope`](clinker_record::DocumentContext::with_replaced_envelope),
/// which keeps the grain (and the rest of the framing identity) while swapping
/// the header — so framing boundaries, which key on grain, are unchanged and
/// only the rendered header differs. A body grain with no wired header keeps its
/// ambient envelope.
///
/// Records re-stamped onto the same grain share one `SharedStorage<DocumentContext>`, so
/// the replacement allocates one context per replaced grain, not per record. The
/// header `EnvelopeRecord` is cloned exactly once per grain — when that single
/// shared context is built — never copied into an intermediate map.
///
/// # Errors
///
/// Returns [`PipelineError::EnvelopeHeaderGrainUnmatched`] (E351) when a header
/// record carries the synthetic grain (an ungrounded, in-pipeline-synthesized
/// record) or a grain that matches no in-flight body document — the node cannot
/// place a header that grounds to no body.
///
/// Returns [`PipelineError::EnvelopeHeaderMultipleForGrain`] (E352) when two or
/// more header records carry the SAME body grain — exactly one header record per
/// document grain is required, so a second is silent data loss, not a fold.
fn replace_headers_by_grain(
    name: &str,
    body: &mut [(Record, crate::executor::stream_event::SourceRowId)],
    header_records: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    if header_records.is_empty() {
        return Ok(());
    }

    // The set of grains the body actually carries. A header must ground to one
    // of these; the synthetic grain (an ungrounded record) is never among them.
    let body_grains: std::collections::HashSet<DocumentGrain> =
        body.iter().map(|(r, _)| r.doc_ctx().grain()).collect();

    // Index each body grain to its replacement header record (by position in
    // `header_records`, so the envelope is not cloned here — it is cloned once,
    // later, into the single shared context per grain). Reject a header whose
    // grain grounds to no body document (E351); the synthetic grain fails the
    // same membership test, as it names no source document. Reject a SECOND
    // header on a grain already mapped (E352): one header per grain is the
    // node's locked invariant, and last-write-wins would silently drop the
    // first header.
    let mut header_idx_by_grain: HashMap<DocumentGrain, usize> = HashMap::new();
    for (pos, (header, _)) in header_records.iter().enumerate() {
        let grain = header.doc_ctx().grain();
        if !body_grains.contains(&grain) {
            return Err(PipelineError::EnvelopeHeaderGrainUnmatched {
                envelope: name.to_string(),
                grain: format!("{:?}", grain.document_id()),
            });
        }
        if header_idx_by_grain.insert(grain, pos).is_some() {
            return Err(PipelineError::EnvelopeHeaderMultipleForGrain {
                envelope: name.to_string(),
                grain: format!("{:?}", grain.document_id()),
            });
        }
    }

    // Re-stamp each matched body record with a context carrying the replacement
    // header on the same grain. Cache one rebuilt `SharedStorage<DocumentContext>` per
    // grain so records of a grain share it (a refcount bump, not a re-build);
    // the header envelope is cloned exactly once, into that shared context.
    let mut rebuilt: HashMap<DocumentGrain, SharedStorage<DocumentContext>> = HashMap::new();
    for (record, _) in body.iter_mut() {
        let grain = record.doc_ctx().grain();
        let Some(&header_pos) = header_idx_by_grain.get(&grain) else {
            continue;
        };
        let ctx = rebuilt.entry(grain).or_insert_with(|| {
            let replacement = header_records[header_pos].0.doc_ctx().envelope_record();
            SharedStorage::from_arc(Arc::new(
                record.doc_ctx().with_replaced_envelope(replacement.clone()),
            ))
        });
        record.set_doc_ctx(ctx.clone());
    }
    Ok(())
}

/// Collapse a multi-document body onto ONE consolidated document context.
///
/// Re-stamps every record's document context to the consolidated one (its grain
/// — the framing key — and its ambient `$doc.*` view become the consolidated
/// document's; each record's `$source.*` is a real tail column from ingest and
/// is untouched), and replaces the incoming punctuations with exactly one
/// `DocumentOpen`/`DocumentClose` pair so the body frames as a single document.
///
/// The consolidated header is the body grains' common envelope: the body
/// records grouped by [`DocumentGrain`] are the output documents (one grain is
/// one document), and each record carries the innermost fully-merged envelope a
/// reconstruct-envelope writer would attach. Folding the distinct non-empty
/// envelopes across grains yields zero (a headerless document), one (that common
/// header, with a colliding empty document coexisting), or — rejected — two or
/// more. Headers are derived from records and NOT from the incoming
/// `DocumentOpen` punctuations: ingest mints one open per envelope *level*, so a
/// nested format (X12 ISA/GS/ST) opens several cumulative envelopes for one
/// document, and ancestor-frame / empty-body documents open with no body records
/// at all — neither is an output document, so neither contributes a header.
///
/// An empty body (no records and no punctuations) emits nothing.
///
/// # Errors
///
/// Returns [`PipelineError::EnvelopeMultiHeaderConflict`] (E350) when two or
/// more distinct non-empty headers would land under the one document.
fn consolidate(
    name: &str,
    mut records: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<Punctuation>,
) -> Result<DrainedEvents, PipelineError> {
    // An empty body frames nothing — no document to open or close.
    if records.is_empty() && puncts.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    // Fold the body grains' headers down to the distinct non-empty set. Headers
    // are deduped by `same_header`, so two documents that agree on every
    // user-visible field fold to one even when their engine-preserved `$raw`
    // bytes differ (e.g. an X12 `ISA` control number) — a structural compare
    // would split them and wrongly raise E350.
    let distinct_headers = distinct_body_headers(&records);

    if distinct_headers.len() >= 2 {
        return Err(PipelineError::EnvelopeMultiHeaderConflict {
            envelope: name.to_string(),
            header_count: distinct_headers.len(),
        });
    }

    // The consolidated document keeps the FIRST header's full `EnvelopeRecord`
    // (engine keys included), so a reconstruct-envelope writer rebuilds from the
    // first document's raw bytes.
    let consolidated_header = distinct_headers
        .into_iter()
        .next()
        .unwrap_or_else(EnvelopeRecord::empty);

    // Select one structural representative before replacing the incoming
    // boundaries. Its record and typed SourceRowId remain paired through the
    // reframe; multiple condemned input grains collapse to the first
    // representative under concat's ordinary first-document policy.
    let structural_reject = puncts
        .iter()
        .find_map(Punctuation::structural_reject)
        .cloned();

    // The consolidated document inherits its source file from the same first
    // body representative whose identity survives the collapse. A recordless
    // structural reject supplies its synthetic representative; only an
    // entirely empty framed document falls back to its first open boundary.
    let source_file = first_body_representative(&records)
        .map(|(record, _)| Arc::clone(record.doc_ctx().source_file()))
        .or_else(|| {
            structural_reject
                .as_ref()
                .map(|reject| Arc::clone(reject.record.doc_ctx().source_file()))
        })
        .or_else(|| {
            puncts
                .iter()
                .find(|punct| punct.kind() == PunctuationKind::DocumentOpen)
                .map(|punct| Arc::clone(punct.source_file()))
        })
        .unwrap_or_else(|| Arc::from(""));

    let ctx = SharedStorage::from_arc(Arc::new(DocumentContext::new(
        DocumentId::next(),
        source_file,
        consolidated_header,
    )));

    // Re-stamp every record's document context to the consolidated one in place
    // — only the grain/`$doc.*` view changes; the `$source.*` tail column is
    // untouched, so concat stays lossless on per-record provenance.
    for (record, _) in records.iter_mut() {
        record.set_doc_ctx(ctx.clone());
    }

    // Re-frame: replace the incoming per-document boundaries with exactly one
    // open and one close on the consolidated context. When an input close
    // carries structural evidence, re-stamp its representative record onto
    // that same context and retain its exact typed identity on the new close.
    let close = match structural_reject {
        Some(mut reject) => {
            reject.record.set_doc_ctx(ctx.clone());
            Punctuation::structural_reject_close(ctx.clone(), reject)
        }
        None => Punctuation::document_close(ctx.clone()),
    };
    let framing = vec![Punctuation::document_open(ctx), close];

    Ok((records, framing))
}

/// Stamp the node's synthesized header/footer sections into each output
/// document's envelope, then re-stamp the document's records and boundary
/// punctuations onto the rebuilt context.
///
/// Groups the framed `records` by [`DocumentGrain`] in first-seen order — one
/// grain is one output document (exactly one after `concat`, one per body
/// document after `preserve`). Per grain it folds the footer aggregates over
/// the grain's records, evaluates the header scalars against the grain's first
/// record (so `$source.*` / `$doc.*` ground), merges the synthesized sections
/// into the grain's current envelope (a synthesized section overrides an
/// existing same-named section; untouched sections ride through), and rebuilds
/// ONE shared `SharedStorage<DocumentContext>` per grain on the SAME grain via
/// [`DocumentContext::with_replaced_envelope`]. Every record of the grain is
/// re-stamped to that shared context (a refcount bump, not a rebuild), and each
/// boundary punctuation is re-stamped to the rebuilt context for its grain.
///
/// # Memory model
///
/// Bounded by the already-materialized body plus `O(grains × footer-fields)`
/// accumulators held only for the duration of one grain's fold — every footer
/// aggregate in the allow-list is an O(1) accumulator, so the footer state per
/// document is independent of its body-row count. No new unbounded state.
///
/// # Errors
///
/// Returns [`PipelineError::Accumulator`] when a footer accumulator's finalize
/// fails (a data error such as an overflow, naming the node and the footer's
/// `<section>.<field>`), under every error strategy: a footer section has no
/// dead-letter route. Returns an Internal engine error naming the node when a
/// header / footer residual fails to evaluate, since the expressions were
/// typechecked and allow-list-validated at compile time.
fn synthesize_sections(
    ctx: &ExecutorContext<'_>,
    name: &str,
    synthesis: &EnvelopeSynthesis,
    records: &mut [(Record, crate::executor::stream_event::SourceRowId)],
    puncts: &mut [Punctuation],
) -> Result<(), PipelineError> {
    // Group record indices by grain, preserving first-seen order so the rebuilt
    // contexts (and any downstream observation order) follow body order.
    let mut grain_order: Vec<DocumentGrain> = Vec::new();
    let mut indices_by_grain: HashMap<DocumentGrain, Vec<usize>> = HashMap::new();
    for (i, (record, _)) in records.iter().enumerate() {
        let grain = record.doc_ctx().grain();
        indices_by_grain
            .entry(grain)
            .or_insert_with(|| {
                grain_order.push(grain);
                Vec::new()
            })
            .push(i);
    }

    // One rebuilt context per grain, shared by every record/punct of the grain.
    let mut rebuilt: HashMap<DocumentGrain, SharedStorage<DocumentContext>> = HashMap::new();
    for grain in &grain_order {
        let indices = &indices_by_grain[grain];
        // The grain's first record grounds the header eval context and seeds the
        // base envelope the synthesized sections merge onto.
        let first_idx = indices[0];
        let base_envelope = records[first_idx].0.doc_ctx().envelope_record().clone();

        let mut synthesized: IndexMap<OwnedKey, Value> = IndexMap::new();
        // Footer first, header second — declaration order within each is
        // preserved by the spec's section vectors; a header section and a footer
        // section never share a name in practice, and if they did the header
        // (evaluated second) would win, matching the "header overrides" read.
        for section in &synthesis.footer {
            let payload = fold_footer_section(name, section, records, indices)?;
            synthesized.insert(OwnedKey::from(section.section.as_str()), payload);
        }
        for section in &synthesis.header {
            let payload = eval_header_section(
                ctx,
                name,
                section,
                &records[first_idx].0,
                records[first_idx].1,
            )?;
            synthesized.insert(OwnedKey::from(section.section.as_str()), payload);
        }

        let merged = merge_envelope_sections(&base_envelope, synthesized);
        let new_ctx = SharedStorage::from_arc(Arc::new(
            records[first_idx]
                .0
                .doc_ctx()
                .with_replaced_envelope(merged),
        ));
        rebuilt.insert(*grain, new_ctx.clone());

        for &idx in indices {
            records[idx].0.set_doc_ctx(new_ctx.clone());
        }
    }

    // Re-stamp boundary punctuations onto the rebuilt context for their grain.
    // The Output writer frames off RECORD context, not punctuations, but a
    // non-Output downstream consumer reads boundaries, so keep them consistent.
    for punct in puncts.iter_mut() {
        let grain = punct.doc_ctx().grain();
        if let Some(new_ctx) = rebuilt.get(&grain) {
            *punct = punct.clone().with_doc_ctx(new_ctx.clone());
        }
    }

    Ok(())
}

/// Fold one footer section's streaming aggregates over a grain's records and
/// emit the section payload (`Value::Map` of `field -> value`) in field order.
///
/// Builds one [`AccumulatorEnum`] per binding, adds each grain record's binding
/// value (a bare field value, or `Null` for `count(*)`), finalizes the slots,
/// and evaluates each compiled emit residual in an empty-key aggregate scope.
fn fold_footer_section(
    name: &str,
    section: &clinker_plan::plan::envelope_synthesis::SynthesizedFooterSection,
    records: &[(Record, crate::executor::stream_event::SourceRowId)],
    indices: &[usize],
) -> Result<Value, PipelineError> {
    let compiled = &section.compiled;
    let mut accs: Vec<AccumulatorEnum> = compiled
        .bindings
        .iter()
        .map(|b| AccumulatorEnum::for_type(&b.acc_type))
        .collect();

    for &idx in indices {
        let record = &records[idx].0;
        for (binding, acc) in compiled.bindings.iter().zip(accs.iter_mut()) {
            // Footer args are bare-field or `*` only (enforced at compile via
            // E354), so the value is a direct column read or `Null` for the
            // wildcard count.
            let value = match &binding.arg {
                BindingArg::Field(field_idx) => record
                    .values()
                    .get(*field_idx as usize)
                    .cloned()
                    .unwrap_or(Value::Null),
                BindingArg::Wildcard => Value::Null,
                // Unreachable: the compile-time allow-list rejects composed args.
                BindingArg::Expr(_) | BindingArg::Pair(_, _) => {
                    return Err(PipelineError::PlanMismatch {
                        op: "envelope",
                        node: name.to_string(),
                        detail: format!(
                            "footer section {:?} carries a composed aggregate argument that the \
                             allow-list should have rejected at compile",
                            section.section
                        ),
                    });
                }
            };
            acc.add(&value);
        }
    }

    // A finalize failure is a data error in one footer aggregate (an overflow,
    // a decimal mixed with a float), so it is the typed accumulator error
    // naming the footer field the author wrote, not an internal one.
    let slots: Vec<Value> = accs
        .iter()
        .enumerate()
        .map(|(i, acc)| {
            acc.finalize().map_err(|source| PipelineError::Accumulator {
                transform: name.to_string(),
                binding: format!("{}.{}", section.section, compiled.author_name_of_binding(i)),
                source,
            })
        })
        .collect::<Result<_, _>>()?;

    let scope = AggregateEvalScope {
        key: &[],
        slots: &slots,
    };
    let mut fields: IndexMap<OwnedKey, Value> = IndexMap::with_capacity(compiled.emits.len());
    for emit in &compiled.emits {
        let value = eval_expr_in_agg_scope(&emit.residual, &scope).map_err(|e| {
            PipelineError::Internal {
                op: "envelope",
                node: name.to_string(),
                detail: format!(
                    "footer section {:?} field {} residual eval failed: {e}",
                    section.section, emit.output_name
                ),
            }
        })?;
        fields.insert(OwnedKey::from(emit.output_name.as_ref()), value);
    }
    Ok(Value::Map(OwnedMap::from_map(fields)))
}

/// Evaluate one header section's scalar fields against the grain's first record
/// and emit the section payload (`Value::Map` of `field -> value`) in field
/// order.
///
/// The header evaluates against the first record only to ground `$source.*` /
/// `$doc.*`; body-column references are rejected at compile (E353), so the
/// record's columns are never read.
fn eval_header_section(
    ctx: &ExecutorContext<'_>,
    name: &str,
    section: &clinker_plan::plan::envelope_synthesis::SynthesizedHeaderSection,
    record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
) -> Result<Value, PipelineError> {
    let source_file = crate::executor::dispatch::source_file_arc_of(record);
    let source_name = crate::executor::dispatch::source_name_arc_of(record);
    let eval_ctx = ctx.eval_ctx_for_record(&source_file, &source_name, row_num, record.doc_ctx());

    let mut fields: IndexMap<OwnedKey, Value> = IndexMap::with_capacity(section.fields.len());
    for (field, expr) in &section.fields {
        let scalar = cxl::eval::compile_scalar(&section.typed, expr);
        let value = scalar
            .eval(&eval_ctx, record)
            .map_err(|e| PipelineError::Internal {
                op: "envelope",
                node: name.to_string(),
                detail: format!(
                    "header section {:?} field {field:?} eval failed: {e}",
                    section.section
                ),
            })?;
        fields.insert(OwnedKey::from_box(field.clone()), value);
    }
    Ok(Value::Map(OwnedMap::from_map(fields)))
}

/// Merge synthesized sections onto a base envelope by name: every base section
/// rides through in declared order, then each synthesized section overrides an
/// existing same-named section in place (keeping the base position) or appends
/// after the base sections — the regenerate semantics for header/footer
/// synthesis.
fn merge_envelope_sections(
    base: &EnvelopeRecord,
    synthesized: IndexMap<OwnedKey, Value>,
) -> EnvelopeRecord {
    let mut merged: IndexMap<OwnedKey, Value> = IndexMap::new();
    for (section_name, payload) in base.sections() {
        merged.insert(OwnedKey::from(section_name), payload.clone());
    }
    for (section_name, payload) in synthesized {
        merged.insert(section_name, payload);
    }
    EnvelopeRecord::from_sections(merged)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::stream_event::{SourceRowId, StructuralReject};
    use clinker_plan::plan::{EntityRef, PlanNodeId};
    use clinker_record::{Schema, SchemaBuilder, Value};
    use indexmap::IndexMap;

    fn body_schema() -> SharedStorage<Schema> {
        SchemaBuilder::with_capacity(1).with_field("id").build()
    }

    /// An `EnvelopeRecord` with one `interchange` section carrying `batch_id`.
    fn header_envelope(batch_id: &str) -> EnvelopeRecord {
        let mut field = IndexMap::new();
        field.insert(OwnedKey::from("batch_id"), Value::String(batch_id.into()));
        let mut sections = IndexMap::new();
        sections.insert(
            OwnedKey::from("interchange"),
            Value::Map(OwnedMap::from_map(field)),
        );
        EnvelopeRecord::from_sections(sections)
    }

    /// A document context for one file, carrying `header_batch_id` as its
    /// ambient `interchange.batch_id`. Its grain is minted from a fresh id.
    fn doc_ctx(file: &str, header_batch_id: &str) -> SharedStorage<DocumentContext> {
        SharedStorage::from_arc(Arc::new(DocumentContext::new(
            DocumentId::next(),
            Arc::from(file),
            header_envelope(header_batch_id),
        )))
    }

    fn body_record(ctx: &SharedStorage<DocumentContext>, id: i64) -> Record {
        let mut r = Record::new(body_schema(), vec![Value::Integer(id)]);
        r.set_doc_ctx(ctx.clone());
        r
    }

    fn row_id(source: usize, ordinal: u64) -> SourceRowId {
        SourceRowId::new(PlanNodeId::new(source), ordinal)
    }

    /// A header record carrying `ctx`'s grain but a REPLACEMENT envelope
    /// (`with_replaced_envelope` preserves the grain, swaps the header). This is
    /// the shape a grain-preserving header rewrite produces: same body grain,
    /// different header values.
    fn header_record(ctx: &SharedStorage<DocumentContext>, replacement: EnvelopeRecord) -> Record {
        let mut r = Record::new(body_schema(), vec![Value::Integer(0)]);
        r.set_doc_ctx(SharedStorage::from_arc(Arc::new(
            ctx.with_replaced_envelope(replacement),
        )));
        r
    }

    fn batch_id_of(record: &Record) -> Option<Value> {
        record
            .doc_ctx()
            .get_section_field("interchange", "batch_id")
    }

    #[test]
    fn concat_reframes_structural_close_without_splitting_representative_identity() {
        let input_ctx = doc_ctx("a.x12", "BATCH-A");
        let representative = body_record(&input_ctx, 41);
        let identity = row_id(7, 19);
        let reject = StructuralReject {
            record: representative.clone(),
            row_num: identity,
            message: "bad trailer count".to_string(),
            failed_at: crate::executor::DlqFailureStamp::now(),
        };
        let records = vec![(representative, identity)];
        let puncts = vec![
            Punctuation::document_open(input_ctx.clone()),
            Punctuation::structural_reject_close(input_ctx, reject),
        ];

        let (records, puncts) =
            consolidate("one_document", records, puncts).expect("concat succeeds");
        let close = puncts
            .iter()
            .find(|punct| punct.kind() == PunctuationKind::DocumentClose)
            .expect("concat emits one close");
        let reject = close
            .structural_reject()
            .expect("concat retains structural evidence");

        assert_eq!(records[0].1, identity);
        assert_eq!(reject.row_num, identity);
        assert_eq!(reject.record.get("id"), Some(&Value::Integer(41)));
        assert_eq!(
            reject.record.doc_ctx().grain(),
            records[0].0.doc_ctx().grain(),
            "the representative record and reframed body share the consolidated context"
        );
        assert_eq!(close.source_file().as_ref(), "a.x12");
    }

    #[test]
    fn replace_attaches_rewritten_header_to_the_matching_grain() {
        // Two body documents (grain A carries two records, grain B one). The
        // wired header stream carries one rewritten header per grain, on the
        // body's grain. After replacement, each body record's ambient header is
        // the REWRITTEN value, not the body's original ambient header — the
        // headline transform-in-place replacement.
        let ctx_a = doc_ctx("a.x12", "ORIG-A");
        let ctx_b = doc_ctx("b.x12", "ORIG-B");
        let mut body = vec![
            (body_record(&ctx_a, 1), row_id(0, 0)),
            (body_record(&ctx_a, 2), row_id(0, 1)),
            (body_record(&ctx_b, 3), row_id(0, 2)),
        ];
        let headers = vec![
            (
                header_record(&ctx_a, header_envelope("REWRITTEN-A")),
                row_id(0, 0),
            ),
            (
                header_record(&ctx_b, header_envelope("REWRITTEN-B")),
                row_id(0, 1),
            ),
        ];

        replace_headers_by_grain("framed", &mut body, &headers)
            .expect("matched headers attach without error");

        // The two grain-A records carry REWRITTEN-A; the grain-B record carries
        // REWRITTEN-B. A no-op (failing to replace) would leave ORIG-* here.
        assert_eq!(
            batch_id_of(&body[0].0),
            Some(Value::String("REWRITTEN-A".into())),
            "grain-A record 1 frames with the rewritten header"
        );
        assert_eq!(
            batch_id_of(&body[1].0),
            Some(Value::String("REWRITTEN-A".into())),
            "grain-A record 2 frames with the rewritten header"
        );
        assert_eq!(
            batch_id_of(&body[2].0),
            Some(Value::String("REWRITTEN-B".into())),
            "grain-B record frames with its own rewritten header, not grain-A's"
        );

        // The grain (the framing key) is preserved exactly — replacement swaps
        // only the header, so a downstream Output frames on the same grains.
        assert_eq!(
            body[0].0.doc_ctx().grain(),
            ctx_a.grain(),
            "replacement preserves the body grain (framing key) for grain A"
        );
        assert_eq!(
            body[2].0.doc_ctx().grain(),
            ctx_b.grain(),
            "replacement preserves the body grain (framing key) for grain B"
        );

        // Records of one grain share a single rebuilt context (one allocation
        // per replaced grain, not per record).
        assert!(
            SharedStorage::ptr_eq(body[0].0.doc_ctx(), body[1].0.doc_ctx()),
            "the two grain-A records share one rebuilt document context"
        );
    }

    #[test]
    fn body_grain_without_a_wired_header_keeps_its_ambient_envelope() {
        // Grain A has a wired replacement header; grain B has none. Grain B must
        // keep its ambient header untouched — replacement is per-matched-grain,
        // not all-or-nothing.
        let ctx_a = doc_ctx("a.x12", "ORIG-A");
        let ctx_b = doc_ctx("b.x12", "ORIG-B");
        let mut body = vec![
            (body_record(&ctx_a, 1), row_id(0, 0)),
            (body_record(&ctx_b, 2), row_id(0, 1)),
        ];
        let headers = vec![(
            header_record(&ctx_a, header_envelope("REWRITTEN-A")),
            row_id(0, 0),
        )];

        replace_headers_by_grain("framed", &mut body, &headers)
            .expect("a partial header stream is valid");

        assert_eq!(
            batch_id_of(&body[0].0),
            Some(Value::String("REWRITTEN-A".into())),
            "grain A frames with its replacement header"
        );
        assert_eq!(
            batch_id_of(&body[1].0),
            Some(Value::String("ORIG-B".into())),
            "grain B, having no wired header, keeps its ambient header"
        );
        assert!(
            SharedStorage::ptr_eq(body[1].0.doc_ctx(), &ctx_b),
            "an unreplaced grain keeps its original context Arc untouched"
        );
    }

    #[test]
    fn header_grain_matching_no_body_grain_is_e351() {
        // The wired header carries a grain (file c.x12) absent from the body
        // (files a/b). The node cannot place a header that grounds to no body
        // document, so it aborts with E351 — pin the code AND the variant.
        let ctx_a = doc_ctx("a.x12", "ORIG-A");
        let ctx_orphan = doc_ctx("c.x12", "ORPHAN");
        let mut body = vec![(body_record(&ctx_a, 1), row_id(0, 0))];
        let headers = vec![(
            header_record(&ctx_orphan, header_envelope("REWRITTEN-C")),
            row_id(0, 0),
        )];

        let err = replace_headers_by_grain("framed", &mut body, &headers)
            .expect_err("an unmatched header grain must abort");
        let msg = err.to_string();
        assert!(
            msg.contains("E351"),
            "the unmatched-grain abort pins diagnostic code E351, got: {msg}"
        );
        match err {
            PipelineError::EnvelopeHeaderGrainUnmatched { envelope, grain } => {
                assert_eq!(envelope, "framed", "the diagnostic names the node");
                let expected = format!("{:?}", ctx_orphan.grain().document_id());
                assert_eq!(
                    grain, expected,
                    "the payload carries the offending header's grain"
                );
            }
            other => panic!("expected EnvelopeHeaderGrainUnmatched, got: {other:?}"),
        }

        // The body is left untouched on the error path (no partial replacement).
        assert_eq!(
            batch_id_of(&body[0].0),
            Some(Value::String("ORIG-A".into())),
            "a rejected header stream leaves the body's ambient headers intact"
        );
    }

    #[test]
    fn header_with_synthetic_grain_is_e351() {
        // A header record carrying the synthetic (ungrounded) grain — the grain
        // a Transform stamps onto an in-pipeline-synthesized record — grounds to
        // no body document and is rejected, even though the body is non-empty.
        let ctx_a = doc_ctx("a.x12", "ORIG-A");
        let mut body = vec![(body_record(&ctx_a, 1), row_id(0, 0))];
        // A record left on the synthetic context (Record::new default).
        let synthetic_header = Record::new(body_schema(), vec![Value::Integer(0)]);
        assert_eq!(
            synthetic_header.doc_ctx().grain(),
            DocumentGrain::SYNTHETIC,
            "the default-constructed record carries the synthetic grain"
        );
        let headers = vec![(synthetic_header, row_id(0, 0))];

        let err = replace_headers_by_grain("framed", &mut body, &headers)
            .expect_err("a synthetic-grain header must abort");
        assert!(
            matches!(err, PipelineError::EnvelopeHeaderGrainUnmatched { .. }),
            "a synthetic grain is rejected as ungrounded: {err}"
        );
    }

    #[test]
    fn two_headers_on_one_grain_is_e352() {
        // The wired header stream carries TWO records on grain A — a duplicate
        // header for one body document. The node attaches exactly one header per
        // grain and has no fold rule for a second, so it aborts with E352 rather
        // than silently last-write-wins (which would drop the first header). Pin
        // the code AND the variant payload.
        let ctx_a = doc_ctx("a.x12", "ORIG-A");
        let mut body = vec![(body_record(&ctx_a, 1), row_id(0, 0))];
        let headers = vec![
            (
                header_record(&ctx_a, header_envelope("REWRITE-1")),
                row_id(0, 0),
            ),
            (
                header_record(&ctx_a, header_envelope("REWRITE-2")),
                row_id(0, 1),
            ),
        ];

        let err = replace_headers_by_grain("framed", &mut body, &headers)
            .expect_err("two headers on one grain must abort");
        let msg = err.to_string();
        assert!(
            msg.contains("E352"),
            "the duplicate-header abort pins diagnostic code E352, got: {msg}"
        );
        match err {
            PipelineError::EnvelopeHeaderMultipleForGrain { envelope, grain } => {
                assert_eq!(envelope, "framed", "the diagnostic names the node");
                let expected = format!("{:?}", ctx_a.grain().document_id());
                assert_eq!(grain, expected, "the payload carries the duplicated grain");
            }
            other => panic!("expected EnvelopeHeaderMultipleForGrain, got: {other:?}"),
        }

        // The body is left untouched on the error path (no partial replacement).
        assert_eq!(
            batch_id_of(&body[0].0),
            Some(Value::String("ORIG-A".into())),
            "a rejected header stream leaves the body's ambient header intact"
        );
    }

    #[test]
    fn an_empty_header_stream_is_a_no_op() {
        // No wired header records → the body passes through unchanged (the
        // strategy then frames with each grain's ambient header).
        let ctx_a = doc_ctx("a.x12", "ORIG-A");
        let mut body = vec![(body_record(&ctx_a, 1), row_id(0, 0))];
        replace_headers_by_grain("framed", &mut body, &[]).expect("empty header stream is valid");
        assert_eq!(
            batch_id_of(&body[0].0),
            Some(Value::String("ORIG-A".into())),
            "an empty header stream leaves the ambient header in place"
        );
        assert!(
            SharedStorage::ptr_eq(body[0].0.doc_ctx(), &ctx_a),
            "an empty header stream leaves the context Arc untouched"
        );
    }
}
