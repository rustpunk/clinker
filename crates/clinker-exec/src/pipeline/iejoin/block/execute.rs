//! Execution loop for block-band IEJoin and equi+range combines.

use std::io;
use std::sync::Arc;

use clinker_plan::config::pipeline_node::{MatchMode, OnMiss};
use clinker_plan::error::PipelineError;
use clinker_record::owned_storage::SharedStorage;
use clinker_record::{Record, Schema};

use crate::pipeline::sort_buffer::SortBuffer;

use super::super::{
    BlockBandOutput, DriverRef, EmitBatch, EmitConfig, EmitSink, Evaluators, MatchState,
    PairBudget, RecordOrder, emit_pairs, iejoin_numeric_capped, iejoin_numeric_state_bytes,
    pwmj_numeric_capped, pwmj_numeric_state_bytes,
};
#[cfg(test)]
use super::BNL_FALLBACK_PAIRS;
use super::drain::{
    InblockPile, dispatch_deferred_misses, drain_build_side, drain_driver_side, driver_slot_bytes,
    emit_scan_unmatched_collect, finalize_driver_block, finish_unmatched_stream,
};
use super::{
    BNL_TILE_PAIRS, BlockBandExec, DrainCtx, RangeMode, ResidentBudget, ScanUnmatchedPayload,
    abort_over_budget, apply_range, block_pair_possible, block_target_bytes, charge_working_set,
    eq_match, range_key_width, resident_budget_total, resident_bytes_of,
    resident_unaccounted_bytes_of, sort_spill_threshold_bytes, spilled_scratch_bytes,
};

/// Execute a pure-range combine via the block-band path. Blocking on both
/// sides (each is drained and sliced before the range walk); bounded on the
/// input axis AND, now, the output axis: emitted rows accumulate in a
/// payload-ordered, spillable sort buffer rather than an in-RAM vec. Returns a
/// bounded [`BlockBandOutput`] — a sorted output handle the dispatcher drains
/// incrementally — plus any deferred output-eval failures for the DLQ.
///
/// Runs on the calling thread, so its budget checks and spills run there;
/// only the sort buffers' comparator sorts run on `pool`.
pub(in crate::pipeline::iejoin) fn execute_block_band(
    exec: BlockBandExec<'_>,
    pool: &Arc<rayon::ThreadPool>,
) -> Result<BlockBandOutput, PipelineError> {
    // The private kernel consumer has one byte writer; spill callbacks only
    // request work. Restore the pre-kernel contribution after failed work drops.
    let consumer = exec.consumer.clone();
    let baseline = consumer.bytes();
    let result = execute_block_band_inner(exec, pool);
    if result.is_err() {
        consumer.set_bytes(baseline);
    }
    result
}

fn execute_block_band_inner(
    exec: BlockBandExec<'_>,
    pool: &Arc<rayon::ThreadPool>,
) -> Result<BlockBandOutput, PipelineError> {
    let BlockBandExec {
        allocation_resources,
        name,
        build_qualifier,
        driver_records,
        driver_scans,
        build_records,
        build_scans,
        op1,
        op2,
        residual_eval,
        body_eval,
        resolver_mapping,
        output_schema,
        match_mode,
        on_miss,
        max_output_rows,
        propagate_ck,
        ctx,
        budget,
        consumer,
        spill_dir,
        spill_compress,
        strategy,
        options,
        driver_input_charge,
        build_input_charge,
    } = exec;

    let block_target = options
        .block_target_override
        .unwrap_or_else(|| block_target_bytes(budget));
    let sort_threshold = options
        .sort_spill_override
        .unwrap_or_else(|| sort_spill_threshold_bytes(budget));
    // Constant per-buffer spill cap: each deferred sort buffer self-bounds by
    // spilling once its resident bytes reach this. Derived from the budget, NOT
    // `sort_threshold`, which honors the test-only `sort_spill_override`.
    let deferred_cap = sort_spill_threshold_bytes(budget) as u64;
    // The in-block zero-match pile can hold live bytes only under a First / All
    // run with a non-skip on_miss; Collect and Skip never route to it. The
    // driver-load gate below folds a bounded finalize term for it (computed per
    // driver block); the per-pair gates fold its constant live bytes.
    let inblock_can_fill =
        matches!(match_mode, MatchMode::First | MatchMode::All) && !matches!(on_miss, OnMiss::Skip);
    let drain_ctx = DrainCtx {
        allocation_resources,
        name,
        budget,
        consumer,
        spill_dir,
        spill_compress,
        block_target,
        sort_threshold,
    };
    // Shared across both sides so their resident blocks compete for one budget:
    // a side, or both together, whose sliced blocks fit `soft / 2` stays entirely
    // in RAM. `Some(0)` forces every block to spill for the test path.
    let resident_total = options
        .resident_budget_override
        .unwrap_or_else(|| resident_budget_total(budget));
    let mut resident = ResidentBudget::new(resident_total);

    // Driver record schema, captured before the drain consumes `driver_records`
    // and shared with it: the scan-phase and in-block zero-match buffers both hold
    // driver records and must decode them on reload exactly as the matched driver
    // buffer does. An empty driver side yields an empty schema — it holds nothing,
    // so no reload occurs.
    let driver_row_schema: SharedStorage<Schema> = match driver_records.first() {
        Some((record, _)) => record.schema().clone(),
        None => SharedStorage::from_arc(Arc::new(Schema::new(Vec::new()))),
    };

    // Schema the emitted output records carry, resolved before the drains
    // consume `driver_records`: the combine's output schema when present, else
    // the driver schema (the shape the body-less / no-output-schema synthetic
    // step re-emits). The empty / first-driver fallback reuses `driver_row_schema`
    // so the derivation lives in one place and the two cannot silently diverge.
    // Spilling output rows only happens on high-fan-out combines, which always
    // carry an output schema, so the fallback backs only the never-spilling small
    // cases and the header always matches the rows written.
    let output_row_schema: SharedStorage<Schema> = output_schema
        .cloned()
        .unwrap_or_else(|| driver_row_schema.clone());

    // Scan-phase unmatched drivers (NULL / non-orderable range key) are retained
    // — spilled to their own buffer during the drain — only when the run will
    // consume them: Collect emits an empty-array row for each, and any non-Skip
    // on_miss dispatches them. Under First / All + Skip they produce no output,
    // so the drain drops them outright rather than spilling and re-reading a pile
    // nothing observes.
    let retain_unmatched =
        matches!(match_mode, MatchMode::Collect) || !matches!(on_miss, OnMiss::Skip);

    // Drain + slice: pull each matched side into a payload-ordered sort buffer
    // and slice the sorted stream into min/max-tagged blocks. Scan-phase
    // unmatched drivers drain into their own spillable, driver-index-ordered
    // buffer for the deferred on_miss dispatch; unmatched builds are dropped
    // (they can never match). The drain/slice mirror each resident block's bytes
    // into the consumer handle and leave that baseline in place — it stays
    // charged through the other side's drain and all of the pruning and range
    // walk, so the arbitrator's pull-mode view never under-reads this operator's
    // live footprint.
    //
    // Drain the build side first so it claims the shared resident budget: each
    // build block is reloaded once per driver block (the inner loop), while a
    // driver block loads once, so keeping the build side in RAM saves the most
    // reloads for a fixed budget.
    //
    // Each drain consumes its side's input vector: every row ends in a buffer
    // the drain charges, on disk, or dropped. The side's input charge stands
    // for nothing once its drain returns, so it ends there rather than at the
    // join's return.
    let build_blocks =
        drain_build_side(build_records, build_scans, &drain_ctx, &mut resident, pool)?;
    drop(build_input_charge);
    let (driver_blocks, scan_unmatched_buf) = drain_driver_side(
        driver_records,
        driver_scans,
        retain_unmatched,
        &driver_row_schema,
        &drain_ctx,
        &mut resident,
        pool,
    )?;
    drop(driver_input_charge);

    // Baseline resident footprint the consumer holds through the schedule/emit
    // stage: both sides' kept-in-RAM blocks plus the scan-phase unmatched
    // buffer's resident tail. That tail is static across the block loop (the
    // buffer takes no further pushes after the drain and spills its overflow to
    // disk), so folding it into the baseline lets the per-pair gate account for
    // it exactly — like a resident block — rather than leave it an uncharged
    // residency. Spilled blocks hold no RAM until their per-pair load, charged
    // transiently below.
    let baseline_resident = resident_bytes_of(&driver_blocks)
        + resident_bytes_of(&build_blocks)
        + scan_unmatched_buf.bytes_used() as u64;
    let baseline_unaccounted = resident_unaccounted_bytes_of(&driver_blocks)
        + resident_unaccounted_bytes_of(&build_blocks)
        + scan_unmatched_buf.unaccounted_bytes_used() as u64;

    // Schedule + emit: prune block pairs, run the kernel per surviving pair, and
    // emit through the shared loop. Each emitted row folds its
    // `(driver order, driver input index, build input index)` sort key in as the
    // payload of a payload-ordered sort buffer — `(order, driver_idx, u64::MAX)`
    // for collect / on_miss rows — so the deterministic output order is realized
    // by the (possibly external) sort, a pure function of the data and
    // independent of the memory-derived block layout even when a chained upstream
    // repeats orders. The buffer spills on its own byte threshold, so the output
    // axis is bounded rather than holding every matched row in RAM.
    let mut output_buf: SortBuffer<(RecordOrder, u64, u64)> = SortBuffer::new_payload_ordered(
        sort_threshold,
        Some(spill_dir.to_path_buf()),
        spill_compress,
        output_row_schema,
        allocation_resources.clone(),
    )
    .with_kernel_pool(Arc::clone(pool));
    let mut output_eval_failures = Vec::new();
    // Parallel `(order, driver_idx, build_idx)` sort key per deferred output-eval
    // failure, so the dead-letter rows re-order into the same layout-independent
    // order as the emitted rows.
    let mut failure_tags: Vec<(RecordOrder, u64, u64)> = Vec::new();
    // In-block zero-match drivers (a driver that entered a block but matched no
    // build) drain into their own payload-ordered, spillable buffer keyed on
    // `(driver_idx, order)`, on the same spill substrate and disk-quota accounting
    // (E320) as the scan-phase pile — so an input dominated by
    // orderable-but-out-of-range drivers stays bounded on the driver side too,
    // streamed back through the deferred on-miss merge rather than held resident
    // until dispatch. At finalize this pile merges with the streamed scan-phase
    // pile in driver-index order, so on_miss:error names the globally
    // lowest-input-index unmatched driver (not whichever range-key-ordered block
    // finalized first). Empty under on_miss:skip and Collect (nothing routes
    // here).
    let mut inblock_buf: SortBuffer<ScanUnmatchedPayload> = SortBuffer::new_payload_ordered(
        sort_threshold,
        Some(spill_dir.to_path_buf()),
        spill_compress,
        driver_row_schema,
        allocation_resources.clone(),
    )
    .with_kernel_pool(Arc::clone(pool));
    let emit_cfg = EmitConfig {
        allocation_resources,
        name,
        build_qualifier,
        ctx,
        resolver_mapping,
        output_schema,
        match_mode,
        propagate_ck,
        budget,
        strategy,
    };
    let mut evals = Evaluators {
        residual: residual_eval,
        body: body_eval,
    };
    // One sink threads the whole emit phase (driver loop, driver-block finalize,
    // scan-unmatched sweep, on_miss dispatch); its borrows of the output buffer
    // and failure-tag vec end at its last use, before the output buffer is
    // finished and the failures re-sorted. The opt-in `max_output_rows` cap
    // counts the whole output — every match mode, the materialized and
    // nested-loop paths, and the deferred on-miss dispatch alike — via the output
    // buffer's own cumulative `total_rows()`, since all of them push through
    // `EmitSink::push_row`.
    let mut sink = EmitSink {
        buf: &mut output_buf,
        budget,
        name,
        consumer,
        max_output_rows,
        output_eval_failures: &mut output_eval_failures,
        failure_tags: Some(&mut failure_tags),
    };

    for driver_block in &driver_blocks {
        // Bytes this driver block holds for its whole inner loop: the scratch
        // copy of a spilled block (a resident block is already in the baseline
        // and only borrowed), the hoisted range-key column — `(k1, k2)` for a
        // two-conjunct band, the bare `k1` for the single-inequality PWMJ, with
        // no dead second axis — the `DriverRef` slice the emit consumes, and
        // each driver's match-state scan slot.
        let driver_key_bytes = range_key_width(op2);
        let driver_vecs_bytes = (driver_block.len * driver_slot_bytes(driver_key_bytes)) as u64;
        let driver_scratch = spilled_scratch_bytes(driver_block);
        let driver_held = driver_scratch.saturating_add(driver_vecs_bytes);
        // Gate the driver block's own load from metadata, symmetric with the
        // per-pair build gate below: a spilled driver block whose scratch plus
        // the resident baseline and the reserved deferred terms cannot fit the
        // hard limit aborts before it is materialized rather than after. A
        // resident (borrowed) block adds zero scratch, so it trips only if the
        // resident baseline plus those terms already exceeds `hard`.
        //
        // The output sort grows across the whole emit phase, so its constant cap
        // is always reserved. The in-block miss pile is phase-distinct: it takes
        // no pushes during the inner build loop (the per-pair gates below fold its
        // constant live bytes), and grows only in THIS block's finalize, where it
        // clones this block's own zero-match drivers. So its finalize residency is
        // bounded by its current live bytes plus at most this block's record
        // footprint (`resident_bytes`, the most those clones can add), and it
        // never exceeds its spill cap (it spills at that cap regardless). Reserving
        // that bounded term rather than a second full cap is the tightening: a
        // fully-matching block routes nothing to the pile, so its live bytes are
        // zero and the term collapses to the block footprint (≤ `block_target`)
        // instead of a whole cap — so a run whose true finalize peak is one cap
        // plus a block completes instead of aborting for a cap it never uses. A
        // miss-heavy run whose pile has already accumulated toward its cap folds
        // that live figure in, so the bound stays sound: it degrades to the full
        // cap exactly when the pile is genuinely near it.
        let inblock_finalize_term = if inblock_can_fill {
            deferred_cap
                .min((inblock_buf.bytes_used() as u64).saturating_add(driver_block.resident_bytes))
        } else {
            0
        };
        let driver_peak = baseline_resident
            .saturating_add(driver_held)
            .saturating_add(deferred_cap)
            .saturating_add(inblock_finalize_term);
        if driver_peak > budget.hard_limit() {
            return Err(abort_over_budget(consumer, budget, name, driver_peak));
        }

        let driver_loaded = driver_block.load("iejoin block-band driver block")?;
        if driver_loaded.is_empty() {
            continue;
        }
        // Per-driver-block match state, keyed by the driver's local index in
        // this block. Each driver lands in exactly one driver block, so the
        // `First`-mode selection and the collect / on_miss finalization below
        // are globally correct even though the state is block-local.
        let mut state = MatchState::new(
            driver_loaded.len(),
            emit_cfg.match_mode,
            emit_cfg.allocation_resources,
        );
        let driver_slice: Vec<DriverRef<'_>> = driver_loaded
            .iter()
            .enumerate()
            .map(|(di, (record, payload))| DriverRef {
                record,
                order: payload.order,
                key: di,
                driver_idx: payload.driver_idx,
            })
            .collect();
        // Fix the kernel dispatch for this driver block, hoisting the driver key
        // column (which depends only on this block) out of the build loop. The
        // single-inequality (PWMJ) mode carries the bare `k1` column directly —
        // no `(k1, k2)` tuple with a dead second axis — so it allocates and the
        // gate charges only what PWMJ reads.
        let range_mode = match op2 {
            Some(op2v) => RangeMode::Dual {
                op2: op2v,
                driver_keys: driver_loaded.iter().map(|(_, p)| (p.k1, p.k2)).collect(),
            },
            None => RangeMode::Single {
                driver_keys: driver_loaded.iter().map(|(_, p)| p.k1).collect(),
            },
        };
        // Each absolute set includes the output sort's and the in-block pile's
        // current resident bytes, so the per-row `add_bytes` charges the emit and
        // finalize paths apply are not clobbered back to an input-only figure —
        // the handle reflects the input, output, and deferred in-block footprints
        // throughout.
        consumer.set_bytes(
            baseline_unaccounted
                .saturating_add(driver_held)
                .saturating_add(sink.output_buffer_unaccounted_bytes())
                .saturating_add(inblock_buf.unaccounted_bytes_used() as u64),
        );

        // Equality prune: pair this driver block only with build blocks that
        // share its equality hash. `build_blocks` is sorted by `eq_hash`
        // (ascending), so the same-hash run is a contiguous slice found by
        // binary search — O(log B) per driver block, and O(D + B) block pairs
        // overall for a high-cardinality equi join rather than the O(D·B) a full
        // nested loop would cost. A pure-range combine hashes every record to
        // one constant value, so this slice is the whole build side and the
        // schedule is exactly the prior pure-range nested loop.
        let h = driver_block.eq_hash;
        let lo = build_blocks.partition_point(|b| b.eq_hash < h);
        let hi = build_blocks.partition_point(|b| b.eq_hash <= h);
        for build_block in &build_blocks[lo..hi] {
            debug_assert_eq!(
                build_block.eq_hash, h,
                "the same-hash slice must hold only equality-hash-matched build blocks"
            );
            // Within the same hash, prune on the range bounds; a surviving pair
            // still re-verifies canonical equality per candidate row below,
            // because distinct equality values can share a hash.
            if !block_pair_possible(op1, op2, driver_block, build_block) {
                continue;
            }

            // Pre-output charge, from block metadata BEFORE the build side is
            // loaded: the exact live footprint this pair charges the consumer —
            // the resident baseline (kept-in-RAM blocks, counted once), this
            // pair's scratch for any spilled block loaded here (zero for a
            // borrowed resident block, already in the baseline), the build-side
            // vectors held across the kernel and emit (its range-key column
            // sized per mode, the `build_idx`, `build_row` and `build_slice`
            // vecs), the
            // kernel's O(n) sort state (the two-conjunct IEJoin arrays or the
            // leaner PWMJ index vecs), the First / collect candidates held so far
            // in this driver block, and the in-block miss pile's CURRENT resident
            // bytes. The pile is folded in at its live size rather than its cap
            // because it takes no pushes during this inner loop — its misses are
            // drained only in the driver-block finalize below, after the loop — so
            // its residency is exactly constant across every pair this gate
            // guards; the driver-load gate reserves its full cap to cover that
            // later growth. The output sort buffer's LIVE bytes are bounded
            // independently by its own spill threshold, so they are deliberately
            // not summed here — folding the live output bytes in would abort a pair
            // whose input and output both legitimately spill. What the gate DOES
            // reserve is the output sort's CONSTANT spill cap (`deferred_cap`):
            // reserving that fixed cap up front bounds the working set to
            // `hard - reservation`, so once the output buffer reaches the same cap
            // the simultaneous peak still fits `hard`. The abort is a strictly
            // LOCAL last resort: it compares the working set plus that reserved cap
            // directly to the hard limit and never consults the arbitrator's global
            // pressure, because both the input and output axes answer memory
            // pressure by spilling.
            let build_vecs_bytes = (build_block.len
                * (range_key_width(op2)
                    + std::mem::size_of::<u64>()
                    + std::mem::size_of::<RecordOrder>()
                    + std::mem::size_of::<&Record>())) as u64;
            let aux_kernel = match op2 {
                Some(_) => iejoin_numeric_state_bytes(driver_block.len, build_block.len),
                None => pwmj_numeric_state_bytes(driver_block.len, build_block.len),
            } as u64;
            // The nested-loop fallback (below) runs no kernel, so it allocates none
            // of the O(n) sort state `aux_kernel` covers. Keep the two apart: the
            // pre-load gate and the materialized kernel attempt reserve `build_held`
            // (with aux); the fallback bounds its tile against `build_held_no_aux`,
            // so a razor-thin-budget pair the fallback could complete is not
            // spuriously aborted for state it never allocates.
            let build_held_no_aux =
                spilled_scratch_bytes(build_block).saturating_add(build_vecs_bytes);
            let build_held = build_held_no_aux.saturating_add(aux_kernel);
            let pair_peak = baseline_resident
                .saturating_add(driver_held)
                .saturating_add(build_held)
                .saturating_add(state.held_bytes())
                .saturating_add(inblock_buf.bytes_used() as u64);
            // Genuinely-impossible guard: if this pair's resident blocks, the
            // kernel's O(n) sort state, the held candidates, and the reserved output
            // cap together cannot fit `hard`, no path can complete it — abort typed.
            let pair_peak_reserved = pair_peak.saturating_add(deferred_cap);
            if pair_peak_reserved > budget.hard_limit() {
                return Err(abort_over_budget(
                    consumer,
                    budget,
                    name,
                    pair_peak_reserved,
                ));
            }

            let build_loaded = build_block.load("iejoin block-band build block")?;
            if build_loaded.is_empty() {
                continue;
            }
            let build_idx: Vec<u64> = build_loaded.iter().map(|(_, p)| p.build_idx).collect();
            let build_row: Vec<RecordOrder> = build_loaded.iter().map(|(_, p)| p.row).collect();
            charge_working_set(
                consumer,
                baseline_unaccounted,
                driver_held
                    .saturating_add(build_held)
                    .saturating_add(state.unaccounted_held_bytes()),
                sink.output_buffer_unaccounted_bytes(),
                inblock_buf.unaccounted_bytes_used() as u64,
            );

            let build_slice: Vec<&Record> = build_loaded.iter().map(|(r, _)| r).collect();
            let pair_size = std::mem::size_of::<(usize, usize)>() as u64;

            // Materialize-vs-fallback decision keyed on the kernel's ACTUAL output,
            // not the theoretical worst case. Ask the kernel for at most `max_pairs`
            // — and it stops, signaling overflow, the moment the real match count
            // would exceed that, WITHOUT materializing an over-budget vector. A
            // selective band / as-of join (matches ≪ driver×build) produces its
            // small vector and takes the fast plane-sweep materialized path with no
            // regression; only a genuinely dense pair overflows to the fallback.
            //
            // The kernel grows `out` from empty, so its backing allocation follows
            // Vec's doubling — up to ~2× the logical length, and ~3× transiently
            // while the final realloc holds both the old and new buffers. That
            // transient is invisible to the arbitrator (the consumer charge is set
            // before the call, un-polled mid-kernel), so bound the LOGICAL cap so
            // even the ~3× peak stays within the free headroom: divide by
            // `3 * pair_size`. Selective pairs emit far fewer than `max_pairs`, so a
            // lower cap does not push them off the fast path; only denser pairs fall
            // back a little earlier.
            let max_pairs =
                (budget.hard_limit().saturating_sub(pair_peak_reserved) / (3 * pair_size)) as usize;
            let materialized = match &range_mode {
                RangeMode::Dual { op2, driver_keys } => {
                    let bkeys: Vec<(i128, i128)> =
                        build_loaded.iter().map(|(_, p)| (p.k1, p.k2)).collect();
                    iejoin_numeric_capped(driver_keys, &bkeys, op1, *op2, max_pairs)
                }
                RangeMode::Single { driver_keys } => {
                    let bl: Vec<i128> = build_loaded.iter().map(|(_, p)| p.k1).collect();
                    pwmj_numeric_capped(driver_keys, &bl, op1, max_pairs)
                }
            };
            match materialized {
                Some(mut pairs) => {
                    // Fast materialized path: the kernel's output provably fits the
                    // budget. Canonical equality re-verify (same-hash blocks can pair
                    // distinct equality values) before the emit.
                    pairs.retain(|&(di, bi)| {
                        eq_match(&driver_loaded[di].1.eq, &build_loaded[bi].1.eq)
                    });
                    // The kernel has returned, so its O(n) `aux_kernel` sort state is
                    // freed; the emit's live build-side footprint is
                    // `build_held_no_aux` plus the materialized pair vector — exactly
                    // as the fallback arm accounts. Charging or gating against
                    // `build_held` (with aux) here would over-count the freed state
                    // and could spuriously abort a completable `match: collect`.
                    let pairs_bytes = (pairs.len() as u64).saturating_mul(pair_size);
                    charge_working_set(
                        consumer,
                        baseline_unaccounted,
                        driver_held
                            .saturating_add(build_held_no_aux)
                            .saturating_add(state.unaccounted_held_bytes())
                            .saturating_add(pairs_bytes),
                        sink.output_buffer_unaccounted_bytes(),
                        inblock_buf.unaccounted_bytes_used() as u64,
                    );
                    let batch = EmitBatch {
                        pairs: &pairs,
                        driver_slice: &driver_slice,
                        build_slice: &build_slice,
                        build_idx: &build_idx,
                        build_row: &build_row,
                    };
                    // Fixed working-set floor (everything but the live held bytes the
                    // collect poll adds), so a hot `match: collect` pair bounds its
                    // per-driver accumulators against `hard` instead of OOMing.
                    let pair_budget = PairBudget {
                        floor: baseline_resident
                            .saturating_add(driver_held)
                            .saturating_add(build_held_no_aux)
                            .saturating_add(pairs_bytes)
                            .saturating_add(inblock_buf.bytes_used() as u64)
                            .saturating_add(deferred_cap),
                        budget,
                        name,
                        consumer,
                    };
                    emit_pairs(
                        &emit_cfg,
                        &mut evals,
                        &batch,
                        &mut state,
                        &mut sink,
                        &pair_budget,
                    )?;
                }
                None => {
                    #[cfg(test)]
                    BNL_FALLBACK_PAIRS.with(|c| c.set(c.get() + 1));
                    // Bounded block-nested-loop fallback for an irreducible dense
                    // pair — the case a hot single equality value produces, whose
                    // near-full range cross product finer slicing cannot reduce, so
                    // the kernel overflowed the budget. It walks the driver×build
                    // cross product, tests the SAME range predicate (`apply_range`)
                    // and canonical equality re-verify the kernel would, and buffers
                    // only a fixed-size tile of matching local index pairs before
                    // flushing them through the shared `emit_pairs`. Extra residency
                    // is O(tile) — 16 bytes per buffered pair, capped at
                    // `BNL_TILE_PAIRS` and clamped to the proven-free headroom — so
                    // the pair completes instead of aborting. Determinism: it emits
                    // exactly the kernel's `(driver, build)` match set, and every
                    // match rides the same `(order, driver_idx, build_idx)`-tagged,
                    // re-sorting output sink, so the completed output is
                    // byte-identical to the materialized path across every budget.
                    // `First`, `All`, `Collect`, the residual filter, and `on_miss`
                    // are all realized by `emit_pairs` unchanged, since none depends
                    // on the order the candidates arrive in.
                    //
                    // The kernel returned, so its O(n) `aux_kernel` state is freed;
                    // the fallback's live footprint and tile headroom exclude it
                    // (`build_held_no_aux`).
                    let bnl_reserved = baseline_resident
                        .saturating_add(driver_held)
                        .saturating_add(build_held_no_aux)
                        .saturating_add(state.held_bytes())
                        .saturating_add(inblock_buf.bytes_used() as u64)
                        .saturating_add(deferred_cap);
                    let headroom = budget.hard_limit().saturating_sub(bnl_reserved);
                    let tile_cap = (headroom / pair_size).min(BNL_TILE_PAIRS as u64) as usize;
                    if tile_cap == 0 {
                        // Not even one output-index pair fits beside this pair's own
                        // resident state — the one genuinely-impossible case the
                        // fallback cannot rescue.
                        return Err(abort_over_budget(
                            consumer,
                            budget,
                            name,
                            bnl_reserved.saturating_add(pair_size),
                        ));
                    }
                    let tile_reserve = (tile_cap as u64).saturating_mul(pair_size);
                    charge_working_set(
                        consumer,
                        baseline_unaccounted,
                        driver_held
                            .saturating_add(build_held_no_aux)
                            .saturating_add(state.unaccounted_held_bytes())
                            .saturating_add(tile_reserve),
                        sink.output_buffer_unaccounted_bytes(),
                        inblock_buf.unaccounted_bytes_used() as u64,
                    );
                    let pair_budget = PairBudget {
                        floor: baseline_resident
                            .saturating_add(driver_held)
                            .saturating_add(build_held_no_aux)
                            .saturating_add(tile_reserve)
                            .saturating_add(inblock_buf.bytes_used() as u64)
                            .saturating_add(deferred_cap),
                        budget,
                        name,
                        consumer,
                    };
                    // One flush routine for both the tile-full and end-of-loop
                    // drains, so the two paths cannot diverge. It takes the mutable
                    // state / sink as arguments rather than capturing them, so it
                    // stays a plain `Fn` over the immutable slices.
                    let flush = |tile: &[(usize, usize)],
                                 evals: &mut Evaluators,
                                 state: &mut MatchState,
                                 sink: &mut EmitSink<'_>|
                     -> Result<(), PipelineError> {
                        let batch = EmitBatch {
                            pairs: tile,
                            driver_slice: &driver_slice,
                            build_slice: &build_slice,
                            build_idx: &build_idx,
                            build_row: &build_row,
                        };
                        emit_pairs(&emit_cfg, evals, &batch, state, sink, &pair_budget)
                    };
                    let mut tile: Vec<(usize, usize)> = Vec::with_capacity(tile_cap);
                    for (di, (_, dp)) in driver_loaded.iter().enumerate() {
                        for (bi, (_, bp)) in build_loaded.iter().enumerate() {
                            let range_ok = match &range_mode {
                                RangeMode::Dual { op2, driver_keys } => {
                                    let (dk1, dk2) = driver_keys[di];
                                    apply_range(op1, dk1, bp.k1) && apply_range(*op2, dk2, bp.k2)
                                }
                                RangeMode::Single { driver_keys } => {
                                    apply_range(op1, driver_keys[di], bp.k1)
                                }
                            };
                            if range_ok && eq_match(&dp.eq, &bp.eq) {
                                tile.push((di, bi));
                                if tile.len() == tile_cap {
                                    flush(&tile, &mut evals, &mut state, &mut sink)?;
                                    tile.clear();
                                }
                            }
                        }
                    }
                    if !tile.is_empty() {
                        flush(&tile, &mut evals, &mut state, &mut sink)?;
                    }
                }
            }

            // The build scratch and key/pair arrays for this pair are dropped;
            // fall back to the driver block's held state plus the First / collect
            // candidates accumulated so far, still carrying the output sort's and
            // the in-block pile's resident bytes so those charges persist.
            charge_working_set(
                consumer,
                baseline_unaccounted,
                driver_held.saturating_add(state.unaccounted_held_bytes()),
                sink.output_buffer_unaccounted_bytes(),
                inblock_buf.unaccounted_bytes_used() as u64,
            );
        }

        // This driver block's inner loop is complete: flush collect
        // accumulators / emit deferred First candidates, and drain its zero-match
        // drivers into the spillable in-block pile for the end-of-join on_miss
        // dispatch. The temporary pile borrows `inblock_buf` only for this call,
        // so the set_bytes below can read its resident bytes.
        finalize_driver_block(
            &emit_cfg,
            &mut evals,
            &driver_loaded,
            &mut state,
            &mut InblockPile {
                buf: &mut inblock_buf,
                ctx: &drain_ctx,
                on_miss,
            },
            &mut sink,
        )?;

        // The driver block's scratch, key array, and now-drained held state are
        // released; leave the resident baseline plus the output sort's and the
        // in-block pile's resident bytes charged.
        consumer.set_bytes(
            baseline_unaccounted
                .saturating_add(sink.output_buffer_unaccounted_bytes())
                .saturating_add(inblock_buf.unaccounted_bytes_used() as u64),
        );
    }

    // Deferred zero-match handling. Both on-miss piles finish to their own
    // driver-input-index-ordered streams — the scan-phase pile (NULL /
    // non-orderable range key, never entered a block) and the in-block pile
    // (entered a block, matched nothing) — each streamed one record resident at a
    // time, never the whole pile. Under Collect each scan-phase driver emits one
    // empty-array row (the output buffer re-sorts, so the stream order is
    // immaterial to the result). Under First / All the two streams two-way merge
    // by ascending driver-input-index and dispatch through on_miss in that order
    // — the same total order the prior single sorted vec produced — so
    // on_miss:error names the globally lowest-input-index miss and
    // on_miss:null_fields visits misses in input order (its rows re-sort through
    // the output buffer, so that order only fixes the FailFast eval-error
    // identity). The residue run each finish spills is charged against the disk
    // quota (E320).
    //
    // Finalize is its own memory phase, distinct from the emit loop the per-pair
    // gates bound, and it is bounded here by construction rather than by a gate.
    // The per-pair input working set is released, and each pile converts from a
    // resident buffer (≤ one spill cap) to a k-way merger over its spilled runs.
    // That merger is the same accepted external-merge primitive the drain phase
    // and the downstream output drain already open un-gated — one resident record
    // per open run — so the two deferred mergers stack the same order of residency
    // finish_and_slice's single drain merger does, on top of the still-resident
    // sides and the output sort (≤ its cap). With the resident sides bounded by
    // the shared block budget and each cap derived at `soft / 4` (16 KiB floored),
    // that stack fits under `soft < hard`. It is not gated by a reservation because
    // the bounded-k cascade (#868) already caps each merger's open-run residency at
    // a fixed fan-in, folding a pathologically fragmented pile's runs down to that
    // many before streaming: a static cap reservation would over-state a merger
    // holding at most that many open runs and false-abort a tight-budget run whose
    // actual finalize residency is a fraction of a cap. The deferred-miss dispatch
    // still polls a global backstop (see `poll_finalize_backstop`) as
    // defense-in-depth against pressure this operator does not itself own.
    let scan_stream = finish_unmatched_stream(scan_unmatched_buf, &drain_ctx)?;
    match match_mode {
        MatchMode::Collect => {
            debug_assert_eq!(
                inblock_buf.total_rows(),
                0,
                "Collect emits a row for every driver, so none routes to the in-block on_miss pile"
            );
            emit_scan_unmatched_collect(&emit_cfg, scan_stream, &mut sink)?;
        }
        MatchMode::First | MatchMode::All => {
            // Each buffer is payload-ordered on `(driver_idx, order)`, so both
            // streams arrive in ascending driver-input-index order and the merge
            // is a total order. `driver_idx` is unique per driver, so the key is
            // total even when a chained upstream repeats `order`.
            let inblock_stream = finish_unmatched_stream(inblock_buf, &drain_ctx)?;
            dispatch_deferred_misses(
                &emit_cfg,
                &mut evals,
                scan_stream,
                inblock_stream,
                on_miss,
                &mut sink,
            )?;
        }
    }

    // Final deterministic order: the payload-ordered output buffer sorts by
    // `(driver order, driver input index, build input index)` — resident when it
    // fit its byte threshold, spilled to sorted runs otherwise. `driver_idx` is
    // unique per driver, so the key is total even when a chained upstream stamps
    // duplicate orders; collect / on_miss rows carry `build_idx == u64::MAX`, so
    // they sort after that driver's match rows (a collect / miss driver has
    // none). The `sink` borrow of the buffer ends at its last use above, so it
    // can be finished here. A final spill of the residue run is charged against
    // the disk quota (E320).
    // Exact emitted-row count, captured before `finish` consumes the buffer.
    // Equals the total rows the output sort will emit across every run, so a
    // downstream that adopts the spilled runs whole can report `len_hint` in
    // O(1) without scanning them off disk.
    let row_count = output_buf.total_rows() as u64;
    let (sorted, residue) = output_buf.finish().map_err(|e| {
        PipelineError::Io(io::Error::other(format!(
            "iejoin block-band output finish failed: {e}"
        )))
    })?;
    if residue > 0 && budget.record_spill_bytes(name, residue) {
        return Err(PipelineError::spill_cap_exceeded(
            name,
            budget.max_spill_bytes(),
            residue,
            budget.cumulative_spill_bytes(),
        ));
    }

    // Re-order the deferred output-eval failures into the same
    // layout-independent order, so the dead-letter output is a pure function of
    // the data too. FailFast surfaces the first-encountered eval error and
    // returns before reaching here; that identity stays visitation-ordered by
    // design — determinizing an error path would defeat fail-fast.
    debug_assert_eq!(output_eval_failures.len(), failure_tags.len());
    let mut failures: Vec<_> = output_eval_failures.into_iter().zip(failure_tags).collect();
    failures.sort_by_key(|(_, key)| *key);
    let output_eval_failures = failures.into_iter().map(|(f, _)| f).collect();

    // The resident blocks are freed as this function returns and the finished
    // output sort is handed to the dispatcher, so discharge the whole handle now
    // — releasing the output sort's mirrored bytes along with the input baseline
    // — and the node-buffer admission that follows never sums a stale footprint.
    // Charging the output sort through this handle during emit never aborted a
    // completing run: the buffer self-bounds by spilling on its own threshold and
    // the emit path polls no global-pressure gate, so a handle transiently above
    // the hard limit is only ever an attribution reading, never an abort trigger.
    consumer.set_bytes(0);

    Ok(BlockBandOutput {
        sorted,
        row_count,
        output_eval_failures,
    })
}
