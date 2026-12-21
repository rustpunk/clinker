//! Side draining, block slicing, spilling, and deferred miss dispatch.

use super::SortedStream;
use std::io;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use clinker_plan::config::pipeline_node::OnMiss;
use clinker_plan::error::PipelineError;
use clinker_record::owned_storage::SharedStorage;
use clinker_record::{Record, Schema};

use crate::pipeline::combine_verdict::{DriverVerdict, MissToken};
use crate::pipeline::memory::ConsumerHandle;
use crate::pipeline::sort_buffer::{HeapBytes, SortBuffer, SortedOutput};
use crate::pipeline::spill::SpillWriter;
use crate::pipeline::spill_merge::MergeBudget;

use super::super::{
    CollectFlush, DriverRef, EmitConfig, EmitSink, Evaluators, MatchState, RecordOrder, RecordScan,
    dispatch_on_miss, emit_match_row, flush_collect_row,
};
use super::{
    Block, BlockStorage, Bounds, BuildBlocks, BuildPayload, DrainCtx, DriverPayload, DriverSide,
    ResidentBudget, ScanUnmatchedPayload, pair_bytes, pair_unaccounted_bytes, sorted_output_stream,
};

/// Drain the driver side: matched records go into a payload-ordered sort
/// buffer keyed on `(eq_hash, k1, k2, driver_idx, order)` — the equality hash
/// leads so equal-keyed drivers cluster into contiguous single-hash blocks, and
/// `driver_idx` (the driver's unique global input index) breaks key ties ahead
/// of the possibly-repeated `order`. Scan-phase unmatched drivers (NULL equality
/// or non-orderable range key) drain into a second payload-ordered buffer keyed
/// on `(driver_idx, order)` — spilled on the same substrate and quota (E320) as
/// the matched sides, so an input dominated by unmatched drivers stays bounded
/// rather than resident — unless `retain_unmatched` is false (First / All +
/// Skip), where they produce no output and are dropped outright. Returns the
/// sliced blocks and the scan-phase buffer.
pub(super) fn drain_driver_side(
    driver_records: Vec<(Record, RecordOrder)>,
    driver_scans: Vec<RecordScan>,
    retain_unmatched: bool,
    schema: &SharedStorage<Schema>,
    ctx: &DrainCtx<'_>,
    resident: &mut ResidentBudget,
    pool: &Arc<rayon::ThreadPool>,
) -> Result<DriverSide, PipelineError> {
    // The matched, scan-phase, and in-block buffers all carry the driver schema
    // (`schema`, derived once by the caller), so every reload decodes identically.
    let mut scan_buf: SortBuffer<ScanUnmatchedPayload> = SortBuffer::new_payload_ordered(
        ctx.sort_threshold,
        Some(ctx.spill_dir.to_path_buf()),
        ctx.spill_compress,
        schema.clone(),
        ctx.allocation_resources.clone(),
    )
    .with_kernel_pool(Arc::clone(pool));
    if driver_records.is_empty() {
        return Ok((Vec::new(), scan_buf));
    }
    let mut buf: SortBuffer<DriverPayload> = SortBuffer::new_payload_ordered(
        ctx.sort_threshold,
        Some(ctx.spill_dir.to_path_buf()),
        ctx.spill_compress,
        schema.clone(),
        ctx.allocation_resources.clone(),
    )
    .with_kernel_pool(Arc::clone(pool));
    for (driver_idx, ((record, order), scan)) in
        driver_records.into_iter().zip(driver_scans).enumerate()
    {
        let driver_idx = driver_idx as u64;
        match scan {
            RecordScan::Unmatched => {
                if retain_unmatched {
                    push_charge_spill(&mut scan_buf, record, (driver_idx, order), ctx)?;
                }
            }
            RecordScan::Matched {
                eq_hash,
                eq,
                range_key: (k1, k2),
            } => push_charge_spill(
                &mut buf,
                record,
                DriverPayload {
                    eq_hash,
                    k1,
                    k2,
                    driver_idx,
                    order,
                    eq,
                },
                ctx,
            )?,
        }
    }
    let blocks = finish_and_slice(buf, schema, ctx, resident, &|p: &DriverPayload| {
        (p.eq_hash, p.k1, p.k2)
    })?;
    Ok((blocks, scan_buf))
}

/// Drain the build side: matched records go into a payload-ordered sort buffer
/// keyed on `(eq_hash, k1, k2, build_idx)` — the equality hash leads (single-
/// hash blocks) and `build_idx`, the build's original input index, keeps the
/// downstream First / Collect selection and the output ordering a pure function
/// of the data. Unmatched builds are dropped (no build-side on_miss).
pub(super) fn drain_build_side(
    build_records: Vec<(Record, RecordOrder)>,
    build_scans: Vec<RecordScan>,
    ctx: &DrainCtx<'_>,
    resident: &mut ResidentBudget,
    pool: &Arc<rayon::ThreadPool>,
) -> Result<BuildBlocks, PipelineError> {
    let Some((first, _)) = build_records.first() else {
        return Ok(Vec::new());
    };
    let schema = first.schema().clone();
    let mut buf: SortBuffer<BuildPayload> = SortBuffer::new_payload_ordered(
        ctx.sort_threshold,
        Some(ctx.spill_dir.to_path_buf()),
        ctx.spill_compress,
        schema.clone(),
        ctx.allocation_resources.clone(),
    )
    .with_kernel_pool(Arc::clone(pool));
    for (build_idx, ((record, row), scan)) in build_records.into_iter().zip(build_scans).enumerate()
    {
        if let RecordScan::Matched {
            eq_hash,
            eq,
            range_key: (k1, k2),
        } = scan
        {
            push_charge_spill(
                &mut buf,
                record,
                BuildPayload {
                    eq_hash,
                    k1,
                    k2,
                    build_idx: build_idx as u64,
                    row,
                    eq,
                },
                ctx,
            )?;
        }
    }
    finish_and_slice(buf, &schema, ctx, resident, &|p: &BuildPayload| {
        (p.eq_hash, p.k1, p.k2)
    })
}

/// Charge `written` on-disk bytes against the run's spill quota, returning the
/// typed E320 error if this write pushed cumulative spill past the cap. Shared
/// by the drain-spill, finish-residue, and per-block spill sites.
fn charge_block_spill(ctx: &DrainCtx<'_>, written: u64) -> Result<(), PipelineError> {
    if written > 0 && ctx.budget.record_spill_bytes(ctx.name, written) {
        return Err(PipelineError::spill_cap_exceeded(
            ctx.name,
            ctx.budget.max_spill_bytes(),
            written,
            ctx.budget.cumulative_spill_bytes(),
        ));
    }
    Ok(())
}

/// Push one matched pair into the sort buffer, mirror the byte delta into the
/// consumer handle, and spill (charging the run against the disk quota, E320)
/// when the buffer crosses its threshold.
fn push_charge_spill<P: Serialize + DeserializeOwned + Send + Ord + HeapBytes>(
    buf: &mut SortBuffer<P>,
    record: Record,
    payload: P,
    ctx: &DrainCtx<'_>,
) -> Result<(), PipelineError> {
    let pre = buf.unaccounted_bytes_used();
    buf.push(record, payload);
    ctx.consumer
        .add_bytes(buf.unaccounted_bytes_used().saturating_sub(pre) as u64);
    if buf.should_spill() {
        let pre_spill = buf.unaccounted_bytes_used() as u64;
        let spill_result = buf.sort_and_spill();
        ctx.consumer
            .sub_bytes(pre_spill.saturating_sub(buf.unaccounted_bytes_used() as u64));
        let written = spill_result.map_err(|e| {
            PipelineError::Io(io::Error::other(format!(
                "iejoin block-band drain spill failed: {e}"
            )))
        })?;

        charge_block_spill(ctx, written)?;
    }
    Ok(())
}

/// Finish the sort buffer and slice its sorted output into blocks. Every block
/// is admitted resident while the shared budget allows and spilled to its own
/// file otherwise, so a side (or both sides together) that fits the resident
/// budget stays entirely in RAM. The buffer's charge is released so the
/// consumer reflects the resident blocks that replace it — but for the
/// in-memory case that release is deferred until the sorted vec is actually
/// consumed into blocks, so the still-resident vec is never charged out from
/// under the consumer mid-slice.
pub(super) fn finish_and_slice<P: Serialize + DeserializeOwned + Send + Ord + HeapBytes>(
    buf: SortBuffer<P>,
    schema: &SharedStorage<Schema>,
    ctx: &DrainCtx<'_>,
    resident: &mut ResidentBudget,
    key_of: &impl Fn(&P) -> (u64, i128, i128),
) -> Result<Vec<Block<P>>, PipelineError> {
    let baseline = ctx
        .consumer
        .bytes()
        .saturating_sub(buf.unaccounted_bytes_used() as u64);
    let resident_baseline = resident.used;
    let result = finish_and_slice_inner(buf, schema, ctx, resident, key_of);
    if result.is_err() {
        ctx.consumer.set_bytes(baseline);
        resident.used = resident_baseline;
    }
    result
}

fn finish_and_slice_inner<P: Serialize + DeserializeOwned + Send + Ord + HeapBytes>(
    buf: SortBuffer<P>,
    schema: &SharedStorage<Schema>,
    ctx: &DrainCtx<'_>,
    resident: &mut ResidentBudget,
    key_of: &impl Fn(&P) -> (u64, i128, i128),
) -> Result<Vec<Block<P>>, PipelineError> {
    let pre_finish = buf.unaccounted_bytes_used() as u64;
    let (sorted, residue) = buf.finish().map_err(|e| {
        ctx.consumer.sub_bytes(pre_finish);
        PipelineError::Io(io::Error::other(format!(
            "iejoin block-band drain finish failed: {e}"
        )))
    })?;
    charge_block_spill(ctx, residue)?;

    // `defer_release` keeps the buffer charge live across slicing for the
    // in-memory case, where the sorted vec is still resident and each admitted
    // block re-charges its own bytes (a transient over-count that never
    // under-reports). The spilled case has already written its runs to disk, so
    // its charge is dropped now — the k-way merge holds only one record per run.
    // An empty in-memory buffer forms no blocks, so release and return early.
    let defer_release = match &sorted {
        SortedOutput::InMemory(pairs) => {
            if pairs.is_empty() {
                ctx.consumer.sub_bytes(pre_finish);
                return Ok(Vec::new());
            }
            true
        }
        SortedOutput::Spilled(_) => {
            ctx.consumer.sub_bytes(pre_finish);
            false
        }
    };
    let stream = sorted_output_stream(
        sorted,
        "iejoin block-band merge",
        MergeBudget {
            budget: ctx.budget,
            node: ctx.name,
            compress: ctx.spill_compress,
            charge_owner: None,
        },
    )?;
    let blocks = slice_side(stream, schema, ctx, resident, key_of)?;
    if defer_release {
        // The in-memory sorted vec is now fully consumed into blocks; release
        // its buffer charge, leaving only the admitted resident blocks charged.
        ctx.consumer.sub_bytes(pre_finish);
    }
    Ok(blocks)
}

/// Slice a sorted stream into contiguous `block_target`-sized blocks, cutting a
/// new block at every equality-hash boundary so no block straddles two hashes
/// (the scheduler's equality prune then keys on a block's single hash). Each
/// completed block is admitted into RAM under the shared resident budget or
/// spilled otherwise. Streaming over the input: at most one forming block is
/// resident beyond the admitted set, so the spilled-run merge is never
/// collected. The stream is sorted `(eq_hash, k1, k2, …)`, so records of one
/// hash are contiguous and a hot equality value spreads across several
/// budget-sized blocks the scheduler pairs one at a time.
fn slice_side<P: Serialize + DeserializeOwned + Send + Ord + HeapBytes>(
    stream: SortedStream<P>,
    schema: &SharedStorage<Schema>,
    ctx: &DrainCtx<'_>,
    resident: &mut ResidentBudget,
    key_of: &impl Fn(&P) -> (u64, i128, i128),
) -> Result<Vec<Block<P>>, PipelineError> {
    let mut blocks: Vec<Block<P>> = Vec::new();
    let mut cur: Vec<(Record, P)> = Vec::new();
    let mut cur_bytes: usize = 0;
    let mut bounds = Bounds::empty();
    // The equality hash of the block currently filling; meaningful only while
    // `cur` is non-empty. Set when the first record of a block lands.
    let mut cur_hash: u64 = 0;
    for item in stream {
        let (record, payload) = item?;
        let (eq_hash, k1, k2) = key_of(&payload);
        // Flush at an equality-hash boundary before adding this record, so the
        // just-finished block carries a single hash. The stream is hash-sorted,
        // so this fires exactly at each transition.
        if !cur.is_empty() && eq_hash != cur_hash {
            blocks.push(make_block(
                std::mem::take(&mut cur),
                cur_hash,
                bounds,
                cur_bytes as u64,
                schema,
                ctx,
                resident,
            )?);
            cur_bytes = 0;
            bounds = Bounds::empty();
        }
        cur_hash = eq_hash;
        bounds.update(k1, k2);
        cur_bytes += pair_bytes::<P>(&record, &payload);
        cur.push((record, payload));
        // A single record larger than the target still forms a block of one —
        // the target is soft. A hot equality value is thus spread across
        // multiple same-hash blocks rather than one oversized resident block.
        if cur_bytes >= ctx.block_target {
            blocks.push(make_block(
                std::mem::take(&mut cur),
                cur_hash,
                bounds,
                cur_bytes as u64,
                schema,
                ctx,
                resident,
            )?);
            cur_bytes = 0;
            bounds = Bounds::empty();
        }
    }
    if !cur.is_empty() {
        blocks.push(make_block(
            cur,
            cur_hash,
            bounds,
            cur_bytes as u64,
            schema,
            ctx,
            resident,
        )?);
    }
    Ok(blocks)
}

/// Build one completed block (all records sharing `eq_hash`), keeping it
/// resident if the shared budget still admits its bytes (charged into the
/// consumer, since it holds that RAM through the rest of the join) or spilling
/// it to its own file otherwise. `resident_bytes` is the block's estimated
/// footprint, already accumulated by the slicer as it filled the block, so it
/// is not re-summed here.
pub(super) fn make_block<P: Serialize + DeserializeOwned + Send + Ord + HeapBytes>(
    pairs: Vec<(Record, P)>,
    eq_hash: u64,
    bounds: Bounds,
    resident_bytes: u64,
    schema: &SharedStorage<Schema>,
    ctx: &DrainCtx<'_>,
    resident: &mut ResidentBudget,
) -> Result<Block<P>, PipelineError> {
    let len = pairs.len();
    if resident.admit(resident_bytes) {
        let unaccounted_resident_bytes = pairs
            .iter()
            .map(|(record, payload)| {
                pair_unaccounted_bytes(record, payload, ctx.allocation_resources) as u64
            })
            .sum();
        ctx.consumer.add_bytes(unaccounted_resident_bytes);
        Ok(Block {
            storage: BlockStorage::Resident(pairs),
            eq_hash,
            bounds,
            resident_bytes,
            unaccounted_resident_bytes,
            len,
        })
    } else {
        spill_block(pairs, eq_hash, bounds, len, resident_bytes, schema, ctx)
    }
}

/// Write one block's pairs to a fresh spill file and return the on-disk
/// [`Block`], charging the exact bytes written against the disk quota (E320 on
/// cap). The writer reports its own on-disk byte total, so a block that reaches
/// disk is always charged — no post-hoc `stat` that could transiently fail and
/// silently under-charge the cap.
fn spill_block<P: Serialize>(
    pairs: Vec<(Record, P)>,
    eq_hash: u64,
    bounds: Bounds,
    len: usize,
    resident_bytes: u64,
    schema: &SharedStorage<Schema>,
    ctx: &DrainCtx<'_>,
) -> Result<Block<P>, PipelineError> {
    let mut writer: SpillWriter<P> =
        SpillWriter::new(schema.clone(), Some(ctx.spill_dir), ctx.spill_compress).map_err(|e| {
            PipelineError::Io(io::Error::other(format!(
                "iejoin block-band block spill open failed: {e}"
            )))
        })?;
    for (record, payload) in &pairs {
        writer.write_pair(record, payload).map_err(|e| {
            PipelineError::Io(io::Error::other(format!(
                "iejoin block-band block spill write failed: {e}"
            )))
        })?;
    }
    let (file, written) = writer.finish_with_bytes().map_err(|e| {
        PipelineError::Io(io::Error::other(format!(
            "iejoin block-band block spill finish failed: {e}"
        )))
    })?;
    charge_block_spill(ctx, written)?;
    Ok(Block {
        storage: BlockStorage::Spilled(file),
        eq_hash,
        bounds,
        resident_bytes,
        unaccounted_resident_bytes: 0,
        len,
    })
}

/// The fixed bytes a loaded driver block holds per driver beside its record:
/// its range key column entry (`driver_key_bytes`), its [`DriverRef`], and
/// its [`MatchState`] scan slot.
pub(super) fn driver_slot_bytes(driver_key_bytes: usize) -> usize {
    driver_key_bytes + std::mem::size_of::<DriverRef<'_>>() + MatchState::SCAN_SLOT_BYTES
}

/// The deferred in-block-miss drain target handed to the driver-block finalizer:
/// the spillable pile, the spill/charge context it drains through, and the
/// `on_miss` policy that decides whether a miss is recorded at all. Bundled so
/// the finalizer stays within the argument budget.
pub(super) struct InblockPile<'a, 'ctx> {
    pub(super) buf: &'a mut SortBuffer<ScanUnmatchedPayload>,
    pub(super) ctx: &'a DrainCtx<'ctx>,
    pub(super) on_miss: OnMiss,
}

/// Finalize one driver block after its inner loop over build blocks: each
/// driver's [`DriverScan`] verdict decides what it writes. A `collect` driver
/// with no failed candidate flushes one row (with an empty array when nothing
/// matched); one with a failed candidate writes nothing more, its failures
/// already written. A `first` driver runs the body on its held earliest true
/// candidate — the selection is a pure function of the data, not of the block
/// layout — or writes its held earliest failure. A driver with no true and no
/// failed candidate is a miss and drains into the spillable in-block pile
/// (keyed on `(driver_idx, order)`, charged against the disk quota, E320) for
/// the deferred end-of-join on_miss dispatch, so on_miss:error names the
/// lowest-input-index unmatched driver rather than whichever block finalized
/// first and the pile stays bounded rather than resident. Each driver's global
/// input index (`payload.driver_idx`) is carried through so its rows tag
/// deterministically.
pub(super) fn finalize_driver_block(
    cfg: &EmitConfig<'_>,
    evals: &mut Evaluators,
    driver_loaded: &[(Record, DriverPayload)],
    state: &mut MatchState,
    pile: &mut InblockPile<'_, '_>,
    sink: &mut EmitSink<'_>,
) -> Result<(), PipelineError> {
    for (di, (record, payload)) in driver_loaded.iter().enumerate() {
        match state.finish(di, cfg.match_mode, cfg.name)? {
            DriverVerdict::Collected => {
                let flush = state.take_collect(di);
                flush_collect_row(cfg, record, payload.order, payload.driver_idx, flush, sink)?;
            }
            DriverVerdict::CollectFailed => drop(state.take_collect(di)),
            // The earliest true candidate is the selection and the body is a
            // post-match projection. Run it once and discard the emit/skip
            // result: a body skip drops only this output row, it does not turn
            // a matched driver into a miss.
            DriverVerdict::Selected((bidx, build, build_row)) => {
                let dref = DriverRef {
                    record,
                    order: payload.order,
                    key: di,
                    driver_idx: payload.driver_idx,
                };
                emit_match_row(cfg, evals, &dref, &build, bidx, build_row, sink)?;
            }
            DriverVerdict::FailedFirst(tagged) => {
                if cfg.strategy == clinker_plan::config::ErrorStrategy::FailFast {
                    return Err(PipelineError::from(tagged.failure.error));
                }
                tagged.push_to(sink);
            }
            DriverVerdict::Pairs => {}
            DriverVerdict::Miss(miss) => {
                note_unmatched(pile, record, payload.order, payload.driver_idx, miss)?;
            }
        }
    }
    Ok(())
}

/// Finish an unmatched-driver buffer (scan-phase or in-block) into a
/// driver-input-index-ordered stream, charging any residue run this call spills
/// against the disk quota (E320). Mirrors the matched-side finish: an in-memory
/// buffer yields its sorted vec; a spilled one folds its runs through the k-way
/// merger, one resident record per open run — so the stream is bounded
/// regardless of how many drivers were unmatched.
pub(super) fn finish_unmatched_stream(
    buf: SortBuffer<ScanUnmatchedPayload>,
    ctx: &DrainCtx<'_>,
) -> Result<SortedStream<ScanUnmatchedPayload>, PipelineError> {
    let (sorted, residue) = buf.finish().map_err(|e| {
        PipelineError::Io(io::Error::other(format!(
            "iejoin block-band unmatched finish failed: {e}"
        )))
    })?;
    charge_block_spill(ctx, residue)?;
    sorted_output_stream(
        sorted,
        "iejoin block-band unmatched merge",
        MergeBudget {
            budget: ctx.budget,
            node: ctx.name,
            compress: ctx.spill_compress,
            charge_owner: None,
        },
    )
}

/// Stream the scan-phase unmatched drivers back and emit one empty-array
/// `Collect` row each, in driver-input-index order. Bounded: one record resident
/// at a time (the merger holds one record per open run), never the whole pile.
/// The output buffer re-sorts, so this stream order is immaterial to the result.
pub(super) fn emit_scan_unmatched_collect(
    cfg: &EmitConfig<'_>,
    scan_stream: SortedStream<ScanUnmatchedPayload>,
    sink: &mut EmitSink<'_>,
) -> Result<(), PipelineError> {
    for item in scan_stream {
        let (record, (driver_idx, order)) = item?;
        flush_collect_row(
            cfg,
            &record,
            order,
            driver_idx,
            CollectFlush {
                arr: Vec::new(),
                truncated: false,
                first_build: None,
            },
            sink,
        )?;
    }
    Ok(())
}

/// Dispatch every zero-match driver through its `on_miss` policy in ascending
/// driver-input-index order, two-way merging the streamed scan-phase pile (NULL /
/// non-orderable range key) with the streamed in-block zero-match pile (entered a
/// block, matched nothing). Both streams are payload-ordered on
/// `(driver_idx, order)`. A driver is in exactly one pile, so their driver
/// indices are disjoint and the merge is a total order: on_miss:error names the
/// globally lowest-input-index miss regardless of which pile it came from, and
/// on_miss:null_fields visits misses in that same order (its emitted / dead-letter
/// rows re-sort through the output buffer, so the order only fixes the FailFast
/// eval-error identity). Bounded on both sides — one streamed record resident per
/// open run.
pub(super) fn dispatch_deferred_misses(
    cfg: &EmitConfig<'_>,
    evals: &mut Evaluators,
    mut scan_stream: SortedStream<ScanUnmatchedPayload>,
    mut inblock_stream: SortedStream<ScanUnmatchedPayload>,
    on_miss: OnMiss,
    sink: &mut EmitSink<'_>,
) -> Result<(), PipelineError> {
    let mut scan_cur = scan_stream.next().transpose()?;
    let mut inblock_cur = inblock_stream.next().transpose()?;
    let mut emitted_since_check = 0usize;
    loop {
        // Advance the front with the smaller driver index. Disjoint indices, so
        // the `<=` tie branch never actually ties an in-block index; consuming
        // the chosen front by move keeps the merge panic-free.
        let take_scan = match (&scan_cur, &inblock_cur) {
            (Some((_, (scan_idx, _))), Some((_, (inblock_idx, _)))) => scan_idx <= inblock_idx,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_scan {
            if let Some((record, (driver_idx, order))) = scan_cur {
                // Every pile entry was recorded with its miss proof: a
                // scan-phase driver whose keys admit no candidate, or an
                // in-block driver whose scan found none.
                dispatch_on_miss(
                    cfg,
                    evals,
                    &record,
                    order,
                    driver_idx,
                    on_miss,
                    MissToken::no_candidates(),
                    sink,
                )?;
            }
            scan_cur = scan_stream.next().transpose()?;
        } else {
            if let Some((record, (driver_idx, order))) = inblock_cur {
                // Every pile entry was recorded with its miss proof: a
                // scan-phase driver whose keys admit no candidate, or an
                // in-block driver whose scan found none.
                dispatch_on_miss(
                    cfg,
                    evals,
                    &record,
                    order,
                    driver_idx,
                    on_miss,
                    MissToken::no_candidates(),
                    sink,
                )?;
            }
            inblock_cur = inblock_stream.next().transpose()?;
        }
        poll_finalize_backstop(cfg, sink.consumer, &mut emitted_since_check)?;
    }
    Ok(())
}

/// Backstop the deferred-miss finalize against a global-pressure overshoot.
///
/// This finalize opens per-pile k-way mergers — two at once under First / All. The
/// bounded-k cascade (#868) folds each pile's spilled runs down to a fixed fan-in
/// before streaming, so a merger's own open-run residency (its loser-tree records
/// and open readers) is capped by construction regardless of how fragmented the
/// pile is; the local per-pair gates plus that fold-down already bound the
/// operator's finalize footprint. This poll is not that bound — it is
/// defense-in-depth. The rest of the block-band path answers pressure by spilling on
/// its own byte thresholds and runs no global poll, but finalize dispatch can still
/// meet memory pressure the operator does not itself own — a co-resident consumer's
/// residency, or host RSS the byte-counted view does not fully capture — so poll the
/// global ceiling here every [`MEMORY_CHECK_INTERVAL`](super::super::MEMORY_CHECK_INTERVAL)
/// dispatched rows, matching the cadence the engine's other spill operators poll at.
/// The check is the run's one hard-limit backstop, made after the fact in the
/// kernel's own consumer's name (`consumer`): on the walk it runs a reclaim round,
/// that consumer last, before it refuses, so an overshoot another node's spill can
/// relieve does not stop the run, and one it cannot aborts cleanly with the typed
/// diagnostic instead of allocating past the hard limit in silence. It trips on the
/// charged total OR the process's peak resident reading, so the guard still fires
/// on a host where RSS cannot be measured.
pub(super) fn poll_finalize_backstop(
    cfg: &EmitConfig<'_>,
    consumer: &ConsumerHandle,
    emitted_since_check: &mut usize,
) -> Result<(), PipelineError> {
    *emitted_since_check += 1;
    if *emitted_since_check >= super::super::MEMORY_CHECK_INTERVAL {
        cfg.budget
            .check_hard_limit(
                cfg.name,
                clinker_plan::runtime_error::MemorySurface::JoinState,
                consumer.requester(),
                0,
            )
            .map_err(|report| PipelineError::MemoryBudgetExceeded { report })?;
        *emitted_since_check = 0;
    }
    Ok(())
}

/// Drain one zero-match driver into the spillable in-block pile for the deferred
/// end-of-join on_miss dispatch. `Skip` needs nothing (the driver emits no row);
/// `Error` and `NullFields` need the driver held until the full pass completes,
/// so the error names the lowest input index and the null-field rows emit in
/// input order. The buffer spills on its own byte threshold (charging each run
/// against the disk quota, E320), so the pile stays bounded even when most
/// drivers miss. The payload `(driver_idx, order)` keys the buffer on the unique
/// global input index, so the finished stream is already in dispatch order.
fn note_unmatched(
    pile: &mut InblockPile<'_, '_>,
    record: &Record,
    order: RecordOrder,
    driver_idx: u64,
    _miss: MissToken,
) -> Result<(), PipelineError> {
    if !matches!(pile.on_miss, OnMiss::Skip) {
        push_charge_spill(pile.buf, record.clone(), (driver_idx, order), pile.ctx)?;
    }
    Ok(())
}
