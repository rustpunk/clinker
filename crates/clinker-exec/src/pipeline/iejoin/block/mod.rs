//! Block-band execution for every IEJoin combine — pure-range
//! (`CombineStrategy::IEJoin`) and equi+range (`CombineStrategy::
//! HashPartitionIEJoin`) alike.
//!
//! The whole-input IEJoin kernel materializes both sides plus its L1/L2 sort
//! arrays, so a band join over inputs larger than the memory budget has nowhere
//! to spill. This module bounds the INPUT axis by partitioning each side into
//! contiguous, key-sorted, min/max-tagged blocks that live on disk, then running
//! the unchanged kernel per surviving block-pair:
//!
//!   1. **Drain** each side into a payload-ordered
//!      [`SortBuffer`](crate::pipeline::sort_buffer::SortBuffer) keyed on
//!      `(equality-hash, k1, k2, …)` — the equality hash LEADS so equal-keyed
//!      records cluster (payload `(eq_hash, k1, k2, driver_idx, order, eq)` for
//!      the driver, `(eq_hash, k1, k2, build_idx, eq)` for the build; a
//!      pure-range combine hashes every record to one constant value, so the
//!      lead key is inert and this is exactly the prior range-only sort). The
//!      buffer spills its overflow to disk.
//!   2. **Slice** the sorted stream (in-memory vec or the k-way merge over the
//!      spilled runs — never collected) into contiguous blocks of at most
//!      `block_target_bytes`, cutting a new block at every equality-hash boundary
//!      so a block never straddles two hashes, and tagging each with its single
//!      equality hash plus its per-axis range bounds. Blocks stay resident under
//!      a shared `soft / 2` budget across both sides, so a side (or both sides
//!      together) that fits it never touches disk; remaining blocks are written
//!      to their own spill files.
//!   3. **Schedule** driver blocks as the outer loop and, for each, only the
//!      build blocks that share its equality hash (a contiguous slice found by
//!      binary search, since blocks are hash-sorted) as the inner loop —
//!      equality is a prune axis on TOP of the range-bounds prune (see
//!      [`possible`]). A pure-range combine's single hash makes the inner loop
//!      the whole build side, i.e. the prior nested loop. Each surviving pair
//!      loads its two blocks (a resident block is borrowed, a spilled block read
//!      into scratch), runs the numeric kernel, RE-VERIFIES canonical equality
//!      per candidate pair (the payloads carry the actual equality-key bytes;
//!      the hash is only a prune filter and hashes collide, so this recheck is
//!      what a hash join does after a bucket hit), and emits the survivors
//!      through the shared [`emit_pairs`](super::emit_pairs) loop.
//!
//! A single hot equality value produces many same-hash, range-ordered blocks
//! the scheduler pairs and scans one bounded pair at a time, so it degrades to a
//! pure-range band join over its own blocks with no separate skew path — the
//! irreducible single-value block-nested-loop fallback is tracked separately
//! (see #863).
//!
//! Determinism: the emitted rows — and the deferred output-eval (dead-letter)
//! rows — are a pure function of the input data and the pipeline config, never
//! of `pipeline.memory.limit`. Build payloads carry the build record's original
//! input index, so `match: first` selects the minimum such index and `collect`
//! orders and truncates by it. Driver payloads carry the driver's unique global
//! input index, so the whole output is sorted by
//! `(driver order, driver_idx, build_idx)` before return — a total key even when
//! a chained upstream stamps duplicate driver orders — and the dead-letter rows
//! are sorted the same way, both independent of the memory-derived block layout.
//! `on_miss: error` is dispatched after the full pass and names the
//! lowest-input-index unmatched driver. The one documented exception is the
//! FailFast eval-error identity: FailFast surfaces the first eval error in
//! visitation order and returns immediately, since determinizing an error path
//! would defeat fail-fast.
//!
//! Memory model: bounded on the input axis — the resident-block budget plus at
//! most one loaded spilled block per side, the kernel's O(n) sort arrays, and
//! the held `First` / `collect` candidates for the current driver block. Both
//! deferred on-miss piles are bounded the same way: the scan-phase pile (drivers
//! with a NULL / non-orderable range key, routed out before any block) AND the
//! in-block zero-match pile (drivers that entered a block but matched nothing)
//! each drain into their own spillable, driver-index-ordered sort buffer rather
//! than a resident vec, and stream back through a two-way merge at finalize — so
//! an input dominated by unmatched drivers, whether NULL-keyed or
//! orderable-but-out-of-range, stays bounded on the driver side too.
//! The scan/sort and slice phases respond to memory pressure by SPILLING (own
//! byte threshold + disk-quota E320), never by consulting global process
//! pressure.
//! A block-pair's match vector is materialized only when its worst case — the
//! full driver×build cross product — provably fits the hard limit beside the
//! reserved output cap. An irreducible over-budget pair (a hot single equality
//! value whose near-full cross product cannot be reduced by finer slicing)
//! instead streams its candidates through a bounded block-nested-loop that holds
//! only one small tile of pair indices at a time, testing the same range
//! predicate and equality re-verify the kernel would and emitting each match
//! immediately through the shared, spillable, re-sorting output sink. That
//! fallback is byte-identical to the materialized path across every memory
//! budget — the output re-sorts by `(order, driver_idx, build_idx)`, so the
//! order candidates arrive in never shows.
//! The per-pair pre-output abort
//! ([`pre_output_budget_error`](super::pre_output_budget_error)) is a strictly
//! LOCAL last resort: it measures this pair's exact live footprint — the
//! resident baseline, the scratch for any spilled block loaded here, the
//! per-mode range-key columns, the emit-side driver/build slice and build-index
//! vectors, the per-mode kernel-aux arrays (two-conjunct IEJoin or the leaner
//! single-inequality PWMJ), and the held candidates accumulated so far — directly
//! against the hard limit, never against the arbitrator's global process
//! pressure. Since the pair vector is materialized only when it provably fits and
//! streamed otherwise, this abort now fires only for a pair whose own block plus
//! kernel-aux footprint cannot fit `hard` (leaving no room for even one streamed
//! index pair) — not because the process floor sits above a tight budget. The
//! OUTPUT axis is spill-bounded on the same strictly-local terms: emitted rows
//! accumulate in a payload-ordered
//! [`SortBuffer`](crate::pipeline::sort_buffer::SortBuffer) keyed on
//! `(driver order, driver_idx, build_idx)` that spills on its own byte threshold
//! (disk-quota E320) instead of holding the O(N·M) result in RAM, and the
//! dispatcher drains that sorted handle incrementally. The buffer's resident
//! bytes ARE charged through the consumer handle — mirrored per row exactly as
//! the input drains charge, so the arbitrator's pull-mode view reflects every
//! axis — while spilling on the buffer's own threshold, not global pressure, is
//! what bounds it. The gates additionally reserve the deferred sort buffers'
//! spill caps, but PER PHASE, since the buffers are not all co-resident at their
//! caps at once. The output sort grows across the whole emit phase, so every gate
//! reserves its constant cap. The in-block pile is phase-distinct: it takes no
//! pushes during a driver block's inner loop (its misses drain only in that
//! block's finalize, after the loop), so the per-pair gates fold in its CURRENT
//! live bytes — zero for a fully-matching run, which therefore reserves one cap,
//! not two — while the driver-load gate covers that later finalize growth with a
//! bounded term: the pile's current live bytes plus at most the driver block's own
//! record footprint (the misses it can clone), capped at the pile's spill cap. A
//! fully-matching block routes nothing to the pile, so that term collapses to the
//! block footprint (≤ `block_target`) rather than a full second cap, which is what
//! lets a run whose true finalize peak is one cap plus a block complete instead of
//! aborting for a cap it never uses. At end-of-join the piles convert to k-way
//! mergers and stack with the output sort and the still-resident blocks; that
//! finalize footprint is bounded by construction. Each pile's merger first folds
//! its spilled runs down to a fixed merge fan-in before streaming (the bounded-k
//! cascaded multi-pass merge, #868), so its open-run residency — loser-tree
//! records and open readers — is capped by that fan-in no matter how many runs a
//! pathologically fragmented pile produced, rather than scaling with the run
//! count. The two finalize mergers plus the output sort (≤ its cap) and the
//! resident sides (≤ the shared block budget) thus sum to a bounded stack under the
//! derived caps. Each per-pair gate proves `phase_working_set + reservation ≤
//! hard`; because every reserved buffer spills at its cap, the true phase-peak
//! stays within `hard`, a provable bound rather than the earlier ~1.4×hard worst
//! case. The per-pair EMIT loop keeps no global-pressure abort: it makes no
//! hard-limit check, so a handle transiently summing the input footprint plus the
//! output sort's resident bytes is only ever an attribution reading, never an abort
//! trigger. The deferred-miss dispatch does run the run's one hard-limit backstop
//! ([`poll_finalize_backstop`]) every
//! [`MEMORY_CHECK_INTERVAL`](super::MEMORY_CHECK_INTERVAL) dispatched rows, but as
//! defense-in-depth against a cross-consumer or host-RSS overrun surfacing during
//! finalize — consistent with the global-pressure polls the engine's other spill
//! operators run — NOT as the guard for the mergers' open-run residency, which the
//! bounded-k fold-down already caps.

use std::io;
use std::path::Path;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use clinker_record::owned_storage::SharedStorage;
use clinker_record::{Record, Schema};

use cxl::eval::{EvalContext, ProgramEvaluator};

use clinker_plan::config::ErrorStrategy;
use clinker_plan::config::pipeline_node::{MatchMode, OnMiss, PropagateCkSpec};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::combine::RangeOp;

use crate::executor::combine::CombineResolverMapping;
use crate::executor::node_buffer::TransientNodeBufferReservation;
use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator};
use crate::pipeline::sort_buffer::{HeapBytes, SortBuffer, SortedOutput};
use crate::pipeline::spill::SpillFile;
use crate::pipeline::spill_merge::{MergeBudget, SortedRunMerger};

use super::{RecordOrder, RecordScan, pre_output_budget_error};

/// Soft-limit divisor for the per-block byte target. Targeting `soft / 8` per
/// block, against a `soft / 4` resident-block budget shared by both sides
/// ([`RESIDENT_BUDGET_DIVISOR`]), lets up to ~two blocks stay resident before
/// spill kicks in, and keeps one surviving pair's working set (two blocks plus
/// the kernel's O(n) L1/L2 sort arrays) comfortably under the hard limit the
/// strictly-local pre-output gate measures against.
const BLOCK_TARGET_DIVISOR: u64 = 8;

/// Floor for the per-block byte target, so a tiny configured budget still
/// exercises the multi-block path rather than collapsing every side to one
/// resident block. Mirrors the sort-merge matching-run floor. A single record
/// larger than the target still forms a block of one — the target is soft.
const BLOCK_TARGET_FLOOR: usize = 16 * 1024;

/// Per-side external-sort spill threshold: a quarter of the soft RSS limit,
/// floored at 16 KiB so tests with tiny budgets still exercise the drain spill
/// path. Mirrors the sort-merge Phase-A threshold.
const SORT_SPILL_FLOOR: usize = 16 * 1024;

/// Soft-limit divisor for the output/drain external-sort spill threshold: a
/// quarter of the soft RSS limit, floored at 16 KiB. Sized so the per-pair
/// gate can statically reserve this cap and still admit a worst-case pair
/// (see the memory-model note above).
const SORT_SPILL_DIVISOR: u64 = 4;

/// Soft-limit divisor for the resident-block budget shared across both sides.
/// A completed block stays in RAM until the two sides' resident blocks together
/// would exceed `soft / 4`; further blocks spill to their own files. A side (or
/// both sides) whose sliced blocks fit `soft / 4` never touches disk, restoring
/// the in-RAM path for small and mid-size inputs. Worst case a draining side's
/// sort buffer (≤ `soft / 4` before it spills) coexists with the other side's
/// resident blocks (≤ `soft / 4`), summing to `soft / 2`, which is below the hard
/// limit (`soft` is a fraction of `hard`).
const RESIDENT_BUDGET_DIVISOR: u64 = 4;

/// Candidate pairs the bounded block-nested-loop fallback buffers before
/// flushing them through the shared emit path. A fixed tile keeps the
/// fallback's extra residency at O(tile) — 16 bytes per buffered pair,
/// independent of the block cross-product size — which is the whole point of
/// streaming an irreducible over-budget block-pair instead of materializing it.
/// The tile is further clamped down to the headroom the per-pair gate proved
/// free, so under a genuinely tiny budget it shrinks rather than overshooting.
const BNL_TILE_PAIRS: usize = 4096;

#[cfg(test)]
thread_local! {
    /// Test-only tally of block-pairs that took the bounded nested-loop fallback
    /// (the kernel overflowed the budget), so a test can prove a SELECTIVE pair
    /// stayed on the fast plane-sweep kernel path while a dense hot-value pair
    /// fell back. Incremented in the fallback arm; reset and read by the harness.
    /// Thread-local because the block-band runs synchronously on the caller's
    /// thread, so parallel tests never share this counter.
    static BNL_FALLBACK_PAIRS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Per-block byte target derived from the arbitrator soft limit, or the
/// test-only override.
fn block_target_bytes(budget: &MemoryArbitrator) -> usize {
    std::cmp::max(
        BLOCK_TARGET_FLOOR,
        (budget.soft_limit() / BLOCK_TARGET_DIVISOR) as usize,
    )
}

/// Drain-side external-sort spill threshold.
fn sort_spill_threshold_bytes(budget: &MemoryArbitrator) -> usize {
    std::cmp::max(
        SORT_SPILL_FLOOR,
        (budget.soft_limit() / SORT_SPILL_DIVISOR) as usize,
    )
}

/// Resident-block budget shared across both sides, or the test-only override.
fn resident_budget_total(budget: &MemoryArbitrator) -> u64 {
    (budget.soft_limit() / RESIDENT_BUDGET_DIVISOR).max(BLOCK_TARGET_FLOOR as u64)
}

/// Tracks the resident bytes both sides' kept-in-RAM blocks hold against the
/// shared [`resident_budget_total`]. Admission is per-block and fit-based: a
/// completed block stays resident whenever it still fits the remaining budget
/// and spills otherwise, so a later, smaller block can still be admitted after
/// an earlier, larger one spilled — it is not a strict resident prefix. The
/// build side (reloaded once per driver block) drains first, so the budget
/// favors the side whose residency saves the most reloads.
struct ResidentBudget {
    total: u64,
    used: u64,
}

impl ResidentBudget {
    fn new(total: u64) -> Self {
        Self { total, used: 0 }
    }

    /// Admit a just-completed block of `bytes` as resident if it still fits the
    /// shared budget, charging it; return whether it was admitted.
    fn admit(&mut self, bytes: u64) -> bool {
        if self.used.saturating_add(bytes) <= self.total {
            self.used = self.used.saturating_add(bytes);
            true
        } else {
            false
        }
    }
}

/// Estimated resident byte cost of one `(record, payload)` pair — the same
/// formula the [`SortBuffer`](crate::pipeline::sort_buffer::SortBuffer)
/// charges, so block sizing, resident admission, and the pre-output abort gate
/// track its accounting. `size_of::<P>()` covers the payload's inline fields;
/// [`HeapBytes::heap_bytes`] adds the bytes its keys point at on the heap — the
/// block-band payload's canonical equality bytes — so a wide or data-expanding
/// equality key is counted, not undercounted. Empty for a pure-range combine, so
/// its block layout and spill decisions stay byte-for-byte unchanged.
fn pair_bytes<P: HeapBytes>(record: &Record, payload: &P) -> usize {
    std::mem::size_of::<Record>()
        + record.estimated_heap_size()
        + std::mem::size_of::<P>()
        + payload.heap_bytes()
}

fn pair_unaccounted_bytes<P: HeapBytes>(
    record: &Record,
    payload: &P,
    resources: &clinker_record::owned_storage::AllocationResources,
) -> usize {
    std::mem::size_of::<Record>()
        + record.unaccounted_heap_size(resources)
        + std::mem::size_of::<P>()
        + payload.unaccounted_heap_bytes(resources)
}

/// Per-record byte width of a hoisted range-key column: the `(k1, k2)` tuple a
/// two-conjunct band feeds to `iejoin_numeric`, or the bare `k1` a
/// single-inequality PWMJ reads. The pre-output gate charges both sides' key
/// columns at this width, so `Single`'s dead second axis is never counted.
fn range_key_width(op2: Option<RangeOp>) -> usize {
    match op2 {
        Some(_) => std::mem::size_of::<(i128, i128)>(),
        None => std::mem::size_of::<i128>(),
    }
}

/// Zero the consumer handle and build the typed strictly-local pre-output
/// abort for a gate whose measured `peak` exceeds `hard`. Every block-path
/// gate (driver load, pre-load pair, post-kernel pairs) returns through here,
/// so "no stale charge survives an abort" is a property of one function rather
/// than of copy discipline repeated at each gate.
fn abort_over_budget(
    consumer: &Arc<ConsumerHandle>,
    budget: &MemoryArbitrator,
    name: &str,
    peak: u64,
) -> PipelineError {
    consumer.set_bytes(0);
    pre_output_budget_error(budget, name, peak)
}

/// Mirror this block-pair's live working set onto the consumer handle, so the
/// arbitrator's pull-mode view never drops a term. `middle` is the pair's
/// variable footprint (held blocks, kernel state, the materialized pair vector
/// or nested-loop tile, and the current held First/collect candidates); the
/// resident baseline, the output sort's resident bytes, and the in-block pile's
/// resident bytes are always folded in around it. Centralized so no charge site
/// can silently undercharge by forgetting the output or in-block terms.
fn charge_working_set(
    consumer: &Arc<ConsumerHandle>,
    baseline_unaccounted: u64,
    middle: u64,
    output_bytes: u64,
    inblock_bytes: u64,
) {
    consumer.set_bytes(
        baseline_unaccounted
            .saturating_add(middle)
            .saturating_add(output_bytes)
            .saturating_add(inblock_bytes),
    );
}

/// Canonical equality re-verify for one candidate `(driver, build)` pair. The
/// block-pair prune keys on the equality HASH and hashes collide, so a same-hash
/// pair can still hold distinct equality values; both the materialized `retain`
/// and the nested-loop fallback drop those through this one check — the way a
/// hash join rechecks the key after a bucket hit. A pure-range combine carries
/// empty `eq` on every record, so it always returns `true` (a no-op).
fn eq_match(driver_eq: &[u8], build_eq: &[u8]) -> bool {
    driver_eq == build_eq
}

/// The kernel dispatch for one driver block, carrying the driver-side key
/// column hoisted out of the build loop (it depends only on the driver block).
/// `Dual` runs the two-conjunct IEJoin over both key axes and holds the
/// `(k1, k2)` column; `Single` runs the single-inequality PWMJ over the primary
/// axis and holds the bare `k1` column — no dead `k2` slot. Bundling the mode
/// with its column lets one value stand for "op2 present" vs "single-axis keys
/// hoisted", which the two are never both.
enum RangeMode {
    Dual {
        op2: RangeOp,
        driver_keys: Vec<(i128, i128)>,
    },
    Single {
        driver_keys: Vec<i128>,
    },
}

/// Per-axis key bounds accumulated while a block fills.
#[derive(Clone, Copy)]
struct Bounds {
    k1_min: i128,
    k1_max: i128,
    k2_min: i128,
    k2_max: i128,
}

impl Bounds {
    /// Empty bounds: `min`/`max` inverted so the first `update` seeds both and
    /// an unfilled block (never updated) prunes against every operator.
    fn empty() -> Self {
        Self {
            k1_min: i128::MAX,
            k1_max: i128::MIN,
            k2_min: i128::MAX,
            k2_max: i128::MIN,
        }
    }

    fn update(&mut self, k1: i128, k2: i128) {
        self.k1_min = self.k1_min.min(k1);
        self.k1_max = self.k1_max.max(k1);
        self.k2_min = self.k2_min.min(k2);
        self.k2_max = self.k2_max.max(k2);
    }
}

/// One contiguous, key-sorted run of `(record, payload)` pairs with its
/// per-axis key bounds, ready for the block-band prune. Either resident (kept
/// in RAM under the shared resident-block budget) or on disk in its own spill
/// file.
struct Block<P> {
    storage: BlockStorage<P>,
    /// The single equality hash every record in this block shares. The slicer
    /// cuts a block at every equality-hash boundary, so a block never straddles
    /// two hashes; the scheduler pairs only same-hash driver/build blocks (the
    /// equality prune on top of the range-bounds prune). A pure-range combine
    /// hashes every record to one constant value, so this collapses to a single
    /// group and the block-band behaves exactly as the prior pure-range path.
    eq_hash: u64,
    bounds: Bounds,
    /// Estimated resident byte cost when loaded: the figure charged against the
    /// budget and, for a resident block, the RAM it actually holds. Known at
    /// slice time so the per-pair pre-output gate can evaluate before any load.
    resident_bytes: u64,
    unaccounted_resident_bytes: u64,
    /// Record count, also known at slice time, so the kernel-aux estimate feeds
    /// the pre-output gate before the block's pairs are materialized.
    len: usize,
}

enum BlockStorage<P> {
    Resident(Vec<(Record, P)>),
    /// The spill file is held for the block's lifetime so its backing temp
    /// file (deleted on `SpillFile` drop) survives every reload in the
    /// scheduler's inner loop.
    Spilled(SpillFile<P>),
}

/// A loaded block's pairs: a borrow of the resident vec (no copy — a resident
/// build block is revisited once per driver-block pass) or an owned scratch vec
/// read fresh from disk for a spilled block. Both deref to `&[(Record, P)]`, so
/// the scheduler reads either uniformly. Borrowing the resident case is what
/// keeps a resident block's footprint at one copy, not two — the gate charges
/// `resident_bytes` exactly once.
enum Loaded<'a, P> {
    Borrowed(&'a [(Record, P)]),
    Owned(Vec<(Record, P)>),
}

impl<P> std::ops::Deref for Loaded<'_, P> {
    type Target = [(Record, P)];
    fn deref(&self) -> &Self::Target {
        match self {
            Loaded::Borrowed(pairs) => pairs,
            Loaded::Owned(pairs) => pairs,
        }
    }
}

impl<P: DeserializeOwned> Block<P> {
    /// Materialize the block's pairs. A resident block borrows its held vec (no
    /// copy — a build block is revisited once per driver-block pass); a spilled
    /// block reads its file into a fresh scratch vec (`resident_bytes`, already
    /// charged). `context` localizes a decode failure.
    fn load(&self, context: &'static str) -> Result<Loaded<'_, P>, PipelineError> {
        match &self.storage {
            BlockStorage::Resident(pairs) => Ok(Loaded::Borrowed(pairs)),
            BlockStorage::Spilled(file) => {
                let reader = file.reader().map_err(|e| {
                    PipelineError::Io(io::Error::other(format!(
                        "{context}: block reload open failed: {e}"
                    )))
                })?;
                let pairs = reader
                    .map(|r| {
                        r.map_err(|e| {
                            PipelineError::Io(io::Error::other(format!(
                                "{context}: block reload decode failed: {e}"
                            )))
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Loaded::Owned(pairs))
            }
        }
    }
}

/// Whether a range predicate `d OP b` can hold for *some* `d` in a driver
/// block's `[dmin, dmax]` and *some* `b` in a build block's `[bmin, bmax]`.
/// Sound and conservative: it drops a block-pair only when the predicate is
/// provably empty on that axis, so no qualifying pair is ever pruned.
///
/// `op` is already driver-vs-build oriented (the executor flips the raw
/// predicate before the kernel), matching `iejoin_numeric`'s `left OP right`
/// convention.
fn possible(op: RangeOp, dmin: i128, dmax: i128, bmin: i128, bmax: i128) -> bool {
    match op {
        // ∃ d,b: d < b  ⇔  min d < max b
        RangeOp::Lt => dmin < bmax,
        RangeOp::Le => dmin <= bmax,
        // ∃ d,b: d > b  ⇔  max d > min b
        RangeOp::Gt => dmax > bmin,
        RangeOp::Ge => dmax >= bmin,
    }
}

/// Apply a driver-vs-build range operator to one key pair, matching the kernels'
/// `left OP right` convention. The bounded nested-loop fallback tests candidates
/// with this directly, reproducing exactly the pair set `iejoin_numeric` /
/// `pwmj_numeric` would return for the same keys — so the two paths emit the
/// identical match set for a block-pair.
#[inline]
fn apply_range(op: RangeOp, a: i128, b: i128) -> bool {
    match op {
        RangeOp::Lt => a < b,
        RangeOp::Le => a <= b,
        RangeOp::Gt => a > b,
        RangeOp::Ge => a >= b,
    }
}

/// A block-pair survives the prune iff the primary axis is possible and — for
/// a two-conjunct band — the secondary axis is possible too. Each axis is an
/// independent existence check, so a conjunction needs both.
fn block_pair_possible<PA, PB>(
    op1: RangeOp,
    op2: Option<RangeOp>,
    driver: &Block<PA>,
    build: &Block<PB>,
) -> bool {
    if !possible(
        op1,
        driver.bounds.k1_min,
        driver.bounds.k1_max,
        build.bounds.k1_min,
        build.bounds.k1_max,
    ) {
        return false;
    }
    if let Some(op2) = op2
        && !possible(
            op2,
            driver.bounds.k2_min,
            driver.bounds.k2_max,
            build.bounds.k2_min,
            build.bounds.k2_max,
        )
    {
        return false;
    }
    true
}

/// A payload-sorted stream over one drained side, unifying the in-memory and
/// spilled cases so the slicer never materializes the merged run. `InMemory`
/// yields an already-sorted vec; `Spilled` folds the sorted runs through the
/// k-way [`SortedRunMerger`], one resident record per open run.
enum SortedStream<P: Ord + DeserializeOwned> {
    InMemory(std::vec::IntoIter<(Record, P)>),
    Spilled(SortedRunMerger<P>),
}

impl<P: Ord + DeserializeOwned> Iterator for SortedStream<P> {
    type Item = Result<(Record, P), PipelineError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SortedStream::InMemory(it) => it.next().map(Ok),
            SortedStream::Spilled(merger) => merger.next(),
        }
    }
}

/// Wrap a finished sort buffer's [`SortedOutput`] in a [`SortedStream`]: an
/// in-memory buffer yields its already-sorted vec, a spilled one folds its runs
/// through the k-way [`SortedRunMerger`] (one resident record per open run).
/// `context` localizes a merge-open failure. `budget` charges any intermediate
/// runs the bounded-k cascade spills when a pile fragments past the merge fan-in;
/// callers pass the same node / arbitrator / compression they charge their own
/// spills under, so the cascade's re-writes attribute to this stage and balance
/// against the input runs' charges. The matched-side slice, the deferred-pile
/// finish, and the test drain all stream a `SortedOutput` the same way, so the
/// `InMemory` / `Spilled` dispatch lives here once. Residue charging is the
/// caller's concern — it happens on the `finish` that produced `sorted`.
fn sorted_output_stream<P: Serialize + Ord + DeserializeOwned>(
    sorted: SortedOutput<P>,
    context: &'static str,
    budget: MergeBudget<'_>,
) -> Result<SortedStream<P>, PipelineError> {
    Ok(match sorted {
        SortedOutput::InMemory(pairs) => SortedStream::InMemory(pairs.into_iter()),
        SortedOutput::Spilled(files) => SortedStream::Spilled(
            SortedRunMerger::new_payload_ordered(files, context, budget)?,
        ),
    })
}

/// Shared spill / charge context for the drain and slice helpers. Bundled so
/// each helper stays under clippy's argument cap.
struct DrainCtx<'a> {
    allocation_resources: &'a clinker_record::owned_storage::AllocationResources,
    name: &'a str,
    budget: &'a MemoryArbitrator,
    consumer: &'a Arc<ConsumerHandle>,
    spill_dir: &'a Path,
    spill_compress: bool,
    block_target: usize,
    /// Sort-buffer spill threshold. A tiny value forces the drain-spill →
    /// k-way-merge path even under a budget above process RSS, so a test can
    /// exercise it while the run still completes.
    sort_threshold: usize,
}

/// Test-only overrides for the block-band path. Not user-facing config: the
/// production dispatch always constructs the default and derives every
/// threshold from the arbitrator soft limit.
#[derive(Default)]
pub(super) struct BlockBandOptions {
    /// Forces the per-block byte target, so a proptest can drive the
    /// multi-block path on tiny inputs. `None` derives it from the soft limit.
    pub(super) block_target_override: Option<usize>,
    /// Forces the sort-buffer spill threshold, so a test can drive the
    /// drain-spill → k-way-merge → block-reload path under a budget above RSS.
    /// `None` derives it from the soft limit.
    pub(super) sort_spill_override: Option<usize>,
    /// Forces the shared resident-block budget. `Some(0)` spills every
    /// completed block so a test can exercise the per-block spill → reload path
    /// under a roomy budget; `None` derives it from the soft limit.
    pub(super) resident_budget_override: Option<u64>,
}

/// Inputs to [`execute_block_band`]. Grouped into a struct so the entry point
/// takes one argument and the parent can update one field without rewriting
/// the call site.
pub(super) struct BlockBandExec<'a> {
    pub(super) allocation_resources: &'a clinker_record::owned_storage::AllocationResources,
    pub(super) name: &'a str,
    pub(super) build_qualifier: &'a str,
    pub(super) driver_records: Vec<(Record, RecordOrder)>,
    pub(super) driver_scans: Vec<RecordScan>,
    /// Each build record with the row id its Source minted.
    pub(super) build_records: Vec<(Record, RecordOrder)>,
    pub(super) build_scans: Vec<RecordScan>,
    pub(super) op1: RangeOp,
    pub(super) op2: Option<RangeOp>,
    pub(super) residual_eval: Option<ProgramEvaluator>,
    pub(super) body_eval: Option<ProgramEvaluator>,
    pub(super) resolver_mapping: &'a CombineResolverMapping,
    pub(super) output_schema: Option<&'a SharedStorage<Schema>>,
    pub(super) match_mode: MatchMode,
    pub(super) on_miss: OnMiss,
    /// Opt-in runtime cap on the combine's emitted-row count (E325 on breach);
    /// `None` is unlimited. Enforced at the output-emit chokepoint.
    pub(super) max_output_rows: Option<u64>,
    pub(super) propagate_ck: &'a PropagateCkSpec,
    pub(super) ctx: &'a EvalContext<'a>,
    pub(super) budget: &'a MemoryArbitrator,
    pub(super) consumer: &'a Arc<ConsumerHandle>,
    pub(super) spill_dir: &'a Path,
    pub(super) spill_compress: bool,
    pub(super) strategy: ErrorStrategy,
    pub(super) options: BlockBandOptions,
    /// The driver input's charge, ended once the driver drain has moved every
    /// driver row into a charged buffer, onto disk, or out; `None` when the
    /// rows arrived uncharged.
    pub(super) driver_input_charge: Option<TransientNodeBufferReservation>,
    /// The build input's charge, ended once the build drain has done the same
    /// for every build row.
    pub(super) build_input_charge: Option<TransientNodeBufferReservation>,
}

/// Sum the resident (kept-in-RAM) blocks' byte footprints; spilled blocks hold
/// no RAM until their per-pair load.
fn resident_unaccounted_bytes_of<P>(blocks: &[Block<P>]) -> u64 {
    blocks
        .iter()
        .map(|block| block.unaccounted_resident_bytes)
        .sum()
}

fn resident_bytes_of<P>(blocks: &[Block<P>]) -> u64 {
    blocks
        .iter()
        .filter_map(|b| match &b.storage {
            BlockStorage::Resident(_) => Some(b.resident_bytes),
            BlockStorage::Spilled(_) => None,
        })
        .sum()
}

/// The transient scratch bytes loading `block` allocates: `resident_bytes` for
/// a spilled block read fresh into a vec, zero for a resident block (already in
/// the baseline and only borrowed).
fn spilled_scratch_bytes<P>(block: &Block<P>) -> u64 {
    match &block.storage {
        BlockStorage::Resident(_) => 0,
        BlockStorage::Spilled(_) => block.resident_bytes,
    }
}

/// Build-side sort payload. The derived `Ord` compares fields in declaration
/// order — `(eq_hash, k1, k2, build_idx, eq)` — so the equality hash LEADS:
/// equal-keyed builds cluster and the slicer can cut a block at every hash
/// boundary. The range keys order within a hash, then `build_idx` (the build's
/// unique original input index) fully breaks ties, so the trailing `eq`
/// (canonical equality bytes, carried only for the per-pair re-verify) never
/// participates in the order — keeping the `Ord`/`Eq` contract intact even
/// though two distinct keys can share `eq_hash`.
///
/// `row` is the row id the build record's Source minted, which a build-side
/// dead letter reports. It sits after the unique `build_idx`, so the derived
/// order never reaches it either. It is inline, so the payload's
/// `size_of`, and with it the sort, block and resident charge, includes it.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct BuildPayload {
    eq_hash: u64,
    k1: i128,
    k2: i128,
    build_idx: u64,
    row: RecordOrder,
    eq: Vec<u8>,
}

/// Driver-side sort payload. The derived `Ord` compares
/// `(eq_hash, k1, k2, driver_idx, order, eq)`: equality hash leads (block
/// clustering + prune), then the range keys, then `driver_idx` (the driver's
/// unique global input index — the tiebreak ahead of the possibly-repeated
/// `order` a chained upstream can stamp), then `order`, then the canonical
/// equality bytes for re-verify. `driver_idx` is unique, so `eq` never breaks a
/// tie.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct DriverPayload {
    eq_hash: u64,
    k1: i128,
    k2: i128,
    driver_idx: u64,
    order: RecordOrder,
    eq: Vec<u8>,
}

// Charge the canonical equality-key bytes each payload carries, so a wide or
// data-expanding equality key is counted in the sort buffer's byte estimate,
// block sizing, resident admission, and the pre-output abort gate. Empty for a
// pure-range combine (no equality keys), so its accounting is unchanged.
impl HeapBytes for BuildPayload {
    fn unaccounted_heap_bytes(
        &self,
        _resources: &clinker_record::owned_storage::AllocationResources,
    ) -> usize {
        self.eq.len()
    }
    fn heap_bytes(&self) -> usize {
        self.eq.len()
    }
}

impl HeapBytes for DriverPayload {
    fn unaccounted_heap_bytes(
        &self,
        _resources: &clinker_record::owned_storage::AllocationResources,
    ) -> usize {
        self.eq.len()
    }
    fn heap_bytes(&self) -> usize {
        self.eq.len()
    }
}

/// Build-side blocks, each single-equality-hash (the slicer never straddles a
/// hash boundary), sorted `(eq_hash, k1, k2, build_idx)` within.
type BuildBlocks = Vec<Block<BuildPayload>>;

/// Scan-phase unmatched-driver payload: the driver's unique global input index
/// and its `RecordOrder` tag. Sorting by `driver_idx` (unique) yields the
/// deterministic driver-input-index order the deferred on_miss dispatch walks;
/// `order` rides along for the dispatch tag.
type ScanUnmatchedPayload = (u64, RecordOrder);

/// Driver-side drain result: the sliced driver blocks and the scan-phase
/// unmatched drivers held in their own spillable, driver-index-ordered sort
/// buffer for the deferred on_miss dispatch.
type DriverSide = (Vec<Block<DriverPayload>>, SortBuffer<ScanUnmatchedPayload>);

mod drain;
mod execute;
#[cfg(test)]
mod tests;

pub(super) use execute::execute_block_band;
// Kept in scope here for intra-doc links in the module doc comment.
#[cfg(doc)]
use drain::poll_finalize_backstop;
