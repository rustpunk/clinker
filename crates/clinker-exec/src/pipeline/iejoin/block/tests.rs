use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use clinker_plan::config::ErrorStrategy;
use clinker_plan::config::pipeline_node::{MatchMode, OnMiss, PropagateCkSpec};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::combine::{CombineInput, RangeOp};
use clinker_plan::plan::execution::ResolvedColumnMap;
use clinker_plan::plan::{EntityRef, PlanNodeId};
use clinker_record::owned_storage::SharedStorage;
use clinker_record::{Record, Schema, Value};
use cxl::eval::{EvalContext, StableEvalContext};
use indexmap::IndexMap;
use proptest::prelude::*;

use crate::executor::combine::CombineResolverMapping;
use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator, NoOpPolicy};
use crate::pipeline::sort_buffer::SortedOutput;
use crate::pipeline::spill_merge::MergeBudget;

use super::super::{RecordOrder, RecordScan};
use super::{
    BNL_FALLBACK_PAIRS, BlockBandExec, BlockBandOptions, BuildPayload, DriverPayload,
    execute_block_band, possible, sorted_output_stream,
};
use deferred_and_equi::constant_body;

fn test_allocation_resources() -> clinker_record::owned_storage::AllocationResources {
    clinker_format::preparation::MemoryOnlyResources::new(
        std::num::NonZeroUsize::new(1024 * 1024 * 1024).unwrap(),
    )
    .resources()
    .allocation()
    .clone()
}

/// A test operator, mirroring `RangeOp` with a direct `apply` for oracles.
#[derive(Clone, Copy, Debug)]
enum TOp {
    Lt,
    Le,
    Gt,
    Ge,
}

impl TOp {
    fn apply(self, a: i64, b: i64) -> bool {
        match self {
            TOp::Lt => a < b,
            TOp::Le => a <= b,
            TOp::Gt => a > b,
            TOp::Ge => a >= b,
        }
    }

    fn to_range(self) -> RangeOp {
        match self {
            TOp::Lt => RangeOp::Lt,
            TOp::Le => RangeOp::Le,
            TOp::Gt => RangeOp::Gt,
            TOp::Ge => RangeOp::Ge,
        }
    }
}

const OPS: [TOp; 4] = [TOp::Lt, TOp::Le, TOp::Gt, TOp::Ge];

/// One test-side record: `Some((k1, k2))` is a matched record with those
/// range keys; `None` models a NULL / non-orderable range key that the
/// scan routes to `Unmatched`. `id` tags the row for readback.
type Side = Vec<(Option<(i64, i64)>, i64)>;

fn driver_schema() -> SharedStorage<Schema> {
    SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "k1".into(),
        "k2".into(),
        "id".into(),
    ])))
}

fn build_schema() -> SharedStorage<Schema> {
    SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "k1".into(),
        "k2".into(),
        "id".into(),
    ])))
}

fn make_rec(schema: &SharedStorage<Schema>, k1: i64, k2: i64, id: i64) -> Record {
    Record::new(
        schema.clone(),
        vec![Value::Integer(k1), Value::Integer(k2), Value::Integer(id)],
    )
}

/// Empty-equality-key payload probes for the byte-accounting fixtures: the
/// exact payload types the drains build for a pure-range side, so
/// `pair_bytes` returns the real per-pair estimate (empty `eq` → zero heap).
fn driver_payload_probe() -> DriverPayload {
    DriverPayload {
        eq_hash: 0,
        k1: 0,
        k2: 0,
        driver_idx: 0,
        order: 0.into(),
        eq: Vec::new(),
    }
}

fn build_payload_probe() -> BuildPayload {
    BuildPayload {
        eq_hash: 0,
        k1: 0,
        k2: 0,
        build_idx: 0,
        row: RecordOrder::from(0),
        eq: Vec::new(),
    }
}

/// Empty resolver mapping. The body-less synthetic emit path never
/// consults it (no residual, no body), so an empty map suffices.
fn empty_resolver() -> CombineResolverMapping {
    let map: ResolvedColumnMap = Arc::new(HashMap::new());
    let inputs: IndexMap<String, CombineInput> = IndexMap::new();
    CombineResolverMapping::from_pre_resolved(&map, &inputs)
}

fn arbitrator(hard_limit: u64) -> MemoryArbitrator {
    MemoryArbitrator::with_policy(hard_limit, 0.80, 0.70, Box::new(NoOpPolicy))
}

/// Reset the per-thread block-nested-loop fallback tally to zero before a run.
fn reset_bnl_fallbacks() {
    BNL_FALLBACK_PAIRS.with(|c| c.set(0));
}

/// Block-pairs that took the nested-loop fallback since the last reset.
fn bnl_fallbacks() -> u64 {
    BNL_FALLBACK_PAIRS.with(|c| c.get())
}

/// Build a range operator from `(strict, gt)` flags: `Lt`/`Gt` when strict,
/// `Le`/`Ge` otherwise. Lets the strict-op determinism tests cover all four.
fn pick_op(strict: bool, gt: bool) -> RangeOp {
    match (gt, strict) {
        (false, true) => RangeOp::Lt,
        (false, false) => RangeOp::Le,
        (true, true) => RangeOp::Gt,
        (true, false) => RangeOp::Ge,
    }
}

fn to_records_scans(side: &Side, schema: &SharedStorage<Schema>) -> (Vec<Record>, Vec<RecordScan>) {
    let records = side
        .iter()
        .map(|(key, id)| {
            let (k1, k2) = key.unwrap_or((0, 0));
            make_rec(schema, k1, k2, *id)
        })
        .collect();
    let scans = side
        .iter()
        .map(|(key, _)| match key {
            Some((k1, k2)) => RecordScan::Matched {
                eq_hash: 0,
                range_key: (*k1 as i128, *k2 as i128),
                eq: Vec::new(),
            },
            None => RecordScan::Unmatched,
        })
        .collect();
    (records, scans)
}

/// Materialize a `BlockBandOutput`'s payload-ordered sorted handle back into
/// the flat `(record, order)` sequence the pre-spill kernel returned, so the
/// assertions can read emitted rows in their final deterministic order. In
/// memory the buffer's sorted vec is already ordered; a spilled buffer folds
/// its runs through the k-way merger.
fn drain_sorted(
    sorted: SortedOutput<(RecordOrder, u64, u64)>,
) -> Result<Vec<(Record, RecordOrder)>, PipelineError> {
    // The cascade only charges intermediate runs, which this small fixture
    // never produces; a roomy unlimited-quota arbitrator keeps the test's
    // focus on emitted order.
    let arb = arbitrator(u64::MAX);
    let mut rows = Vec::new();
    for item in sorted_output_stream(
        sorted,
        "block-band test drain",
        MergeBudget {
            budget: &arb,
            node: "block-band test drain",
            compress: true,
            charge_owner: None,
        },
    )? {
        let (record, (order, _, _)) = item?;
        rows.push((record, order));
    }
    Ok(rows)
}

struct RunCfg {
    op1: RangeOp,
    op2: Option<RangeOp>,
    match_mode: MatchMode,
    on_miss: OnMiss,
    block_target: usize,
    hard_limit: u64,
    max_spill_bytes: Option<u64>,
    /// Test-only sort-buffer spill threshold override. `None` derives it
    /// from the budget (16 KiB floor); a tiny value forces the drain-spill
    /// → merge path under a roomy budget.
    sort_spill: Option<usize>,
    /// Test-only resident-block budget override. `None` derives it from the
    /// budget (`soft / 2`); `Some(0)` spills every block so a test exercises
    /// the per-block spill → reload path under a roomy budget.
    resident_budget: Option<u64>,
}

/// Drive the block-band path over synthetic inputs, returning the emitted
/// records. Constructs the arbitrator from `cfg` and delegates.
fn run_block(driver: &Side, build: &Side, cfg: &RunCfg) -> Result<Vec<Record>, PipelineError> {
    let budget = arbitrator(cfg.hard_limit);
    if let Some(cap) = cfg.max_spill_bytes {
        budget.set_max_spill_bytes(cap).unwrap();
    }
    run_block_on(driver, build, cfg, &budget)
}

/// Drive the block-band path over synthetic inputs against a caller-owned
/// arbitrator (so a test can inspect its spill accounting afterwards). Uses
/// the body-less concat emit path, so `All`/`First` rows are
/// `driver_values ++ build_values` and `Collect` rows are the driver
/// widened with a `b` array column.
fn run_block_on(
    driver: &Side,
    build: &Side,
    cfg: &RunCfg,
    budget: &MemoryArbitrator,
) -> Result<Vec<Record>, PipelineError> {
    let orders = (0..driver.len())
        .map(|i| RecordOrder::from(i as u64))
        .collect::<Vec<_>>();
    Ok(
        run_block_on_with_orders(driver, build, cfg, budget, &orders)?
            .into_iter()
            .map(|(record, _)| record)
            .collect(),
    )
}

fn run_block_on_with_orders(
    driver: &Side,
    build: &Side,
    cfg: &RunCfg,
    budget: &MemoryArbitrator,
    orders: &[RecordOrder],
) -> Result<Vec<(Record, RecordOrder)>, PipelineError> {
    run_block_with_storage(
        driver,
        build,
        cfg,
        budget,
        orders,
        &test_allocation_resources(),
        None,
    )
}

fn run_block_with_storage(
    driver: &Side,
    build: &Side,
    cfg: &RunCfg,
    budget: &MemoryArbitrator,
    orders: &[RecordOrder],
    resources: &clinker_record::owned_storage::AllocationResources,
    scope: Option<&clinker_record::owned_storage::AllocationScope>,
) -> Result<Vec<(Record, RecordOrder)>, PipelineError> {
    let adapt = |record: Record| {
        let Some(scope) = scope else {
            return record;
        };
        let mut values = clinker_record::owned_storage::OwnedValues::try_with_capacity(
            record.values().len() + 8,
            scope,
        )
        .unwrap();
        for value in record.values() {
            values.try_push(value.clone(), scope).unwrap();
        }
        Record::from_owned_values(record.schema().clone(), values).unwrap()
    };
    let d_schema = driver_schema();
    let b_schema = build_schema();
    let out_schema = match cfg.match_mode {
        MatchMode::Collect => SharedStorage::from_arc(Arc::new(Schema::new(vec![
            "k1".into(),
            "k2".into(),
            "id".into(),
            "b".into(),
        ]))),
        MatchMode::First | MatchMode::All => SharedStorage::from_arc(Arc::new(Schema::new(vec![
            "d_k1".into(),
            "d_k2".into(),
            "d_id".into(),
            "b_k1".into(),
            "b_k2".into(),
            "b_id".into(),
        ]))),
    };

    let (driver_records_bare, driver_scans) = to_records_scans(driver, &d_schema);
    assert_eq!(driver_records_bare.len(), orders.len());
    let driver_records: Vec<(Record, RecordOrder)> = driver_records_bare
        .into_iter()
        .map(adapt)
        .zip(orders.iter().copied())
        .collect();
    let (build_records, build_scans) = to_records_scans(build, &b_schema);
    let build_records = build_records.into_iter().map(adapt).collect();

    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    let consumer = ConsumerHandle::new();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-block-test-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;

    let out = execute_block_band(
        BlockBandExec {
            allocation_resources: resources,
            name: "block_test",
            build_qualifier: "b",
            driver_records,
            driver_scans,
            build_records: crate::test_support::with_build_row_ids(build_records),
            build_scans,
            op1: cfg.op1,
            op2: cfg.op2,
            residual_eval: None,
            body_eval: matches!(cfg.on_miss, OnMiss::NullFields).then(constant_body),
            resolver_mapping: &resolver,
            output_schema: Some(&out_schema),
            match_mode: cfg.match_mode,
            on_miss: cfg.on_miss,
            max_output_rows: None,
            propagate_ck: &propagate,
            ctx: &ctx,
            budget,
            consumer: &consumer,
            spill_dir: tmp.path(),
            spill_compress: false,
            strategy: ErrorStrategy::FailFast,
            driver_input_charge: None,
            build_input_charge: None,
            options: BlockBandOptions {
                block_target_override: Some(cfg.block_target),
                sort_spill_override: cfg.sort_spill,
                resident_budget_override: cfg.resident_budget,
            },
        },
        crate::test_support::test_kernel_pool(),
    )?;
    assert!(
        out.output_eval_failures.is_empty(),
        "the synthetic emit path never defers an eval failure"
    );
    drain_sorted(out.sorted)
}

#[test]
fn combine_driver_identity_survives_iejoin_fanout_and_collect() {
    let driver = vec![(Some((1, 1)), 10), (Some((1, 1)), 11)];
    let build = vec![(Some((2, 2)), 20), (Some((3, 3)), 21)];
    let first = RecordOrder::new(PlanNodeId::new(41), 7);
    let second = RecordOrder::new(PlanNodeId::new(42), 7);
    let orders = [first, second];
    let budget = arbitrator(u64::MAX);
    let cfg = |match_mode| RunCfg {
        op1: RangeOp::Lt,
        op2: None,
        match_mode,
        on_miss: OnMiss::Skip,
        block_target: 2,
        hard_limit: u64::MAX,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };

    let fanout = run_block_on_with_orders(&driver, &build, &cfg(MatchMode::All), &budget, &orders)
        .expect("IEJoin fanout");
    assert_eq!(
        fanout
            .iter()
            .map(|(_, identity)| *identity)
            .collect::<Vec<_>>(),
        vec![first, first, second, second]
    );

    let collected =
        run_block_on_with_orders(&driver, &build, &cfg(MatchMode::Collect), &budget, &orders)
            .expect("IEJoin collect");
    assert_eq!(
        collected
            .iter()
            .map(|(_, identity)| *identity)
            .collect::<Vec<_>>(),
        vec![first, second]
    );
}

fn int(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::Integer(n)) => *n,
        other => panic!("expected Integer, got {other:?}"),
    }
}

/// Reconstruct the emitted `(driver_id, build_id)` pair set from `All`-mode
/// concat rows (`d_id` at column 2, `b_id` at column 5).
fn all_pairs(records: &[Record]) -> HashSet<(i64, i64)> {
    records
        .iter()
        .map(|r| (int(r.get("d_id")), int(r.get("b_id"))))
        .collect()
}

/// Nested-loop oracle over the matched (`Some`-keyed) rows.
fn oracle_pairs(driver: &Side, build: &Side, op1: TOp, op2: Option<TOp>) -> HashSet<(i64, i64)> {
    let mut out = HashSet::new();
    for (dk, did) in driver {
        let Some((dk1, dk2)) = dk else { continue };
        for (bk, bid) in build {
            let Some((bk1, bk2)) = bk else { continue };
            let m1 = op1.apply(*dk1, *bk1);
            let m2 = op2.is_none_or(|o2| o2.apply(*dk2, *bk2));
            if m1 && m2 {
                out.insert((*did, *bid));
            }
        }
    }
    out
}

// ── possible() prune truth table ─────────────────────────────────────

#[test]
fn possible_truth_table_over_four_range_configs() {
    // Driver bounds fixed at [10, 20]; build bounds chosen so each axis
    // configuration is disjoint-below, touching-equal, overlapping, or
    // disjoint-above relative to the driver.
    let (dmin, dmax) = (10i128, 20i128);
    // (bmin, bmax, label) fixtures.
    let disjoint_below = (0i128, 5i128); // build strictly below driver
    let touching_equal = (20i128, 30i128); // build min == driver max
    let overlapping = (15i128, 25i128); // ranges overlap
    let disjoint_above = (25i128, 40i128); // build strictly above driver

    // Lt: possible ⇔ dmin < bmax.
    assert!(!possible(
        RangeOp::Lt,
        dmin,
        dmax,
        disjoint_below.0,
        disjoint_below.1
    ));
    assert!(possible(
        RangeOp::Lt,
        dmin,
        dmax,
        touching_equal.0,
        touching_equal.1
    ));
    assert!(possible(
        RangeOp::Lt,
        dmin,
        dmax,
        overlapping.0,
        overlapping.1
    ));
    assert!(possible(
        RangeOp::Lt,
        dmin,
        dmax,
        disjoint_above.0,
        disjoint_above.1
    ));

    // Le: possible ⇔ dmin <= bmax.
    assert!(!possible(
        RangeOp::Le,
        dmin,
        dmax,
        disjoint_below.0,
        disjoint_below.1
    ));
    assert!(possible(
        RangeOp::Le,
        dmin,
        dmax,
        touching_equal.0,
        touching_equal.1
    ));
    assert!(possible(
        RangeOp::Le,
        dmin,
        dmax,
        overlapping.0,
        overlapping.1
    ));
    assert!(possible(
        RangeOp::Le,
        dmin,
        dmax,
        disjoint_above.0,
        disjoint_above.1
    ));
    // A build max exactly at the driver min: Lt cannot match (10 < 10
    // false), Le can (10 <= 10 true).
    assert!(!possible(RangeOp::Lt, dmin, dmax, 0, 10));
    assert!(possible(RangeOp::Le, dmin, dmax, 0, 10));

    // Gt: possible ⇔ dmax > bmin.
    assert!(possible(
        RangeOp::Gt,
        dmin,
        dmax,
        disjoint_below.0,
        disjoint_below.1
    ));
    assert!(possible(
        RangeOp::Gt,
        dmin,
        dmax,
        overlapping.0,
        overlapping.1
    ));
    assert!(!possible(
        RangeOp::Gt,
        dmin,
        dmax,
        disjoint_above.0,
        disjoint_above.1
    ));
    // Build min exactly at driver max: Gt cannot match (20 > 20 false),
    // Ge can (20 >= 20 true).
    assert!(!possible(RangeOp::Gt, dmin, dmax, 20, 30));
    assert!(possible(RangeOp::Ge, dmin, dmax, 20, 30));

    // Ge: possible ⇔ dmax >= bmin.
    assert!(possible(
        RangeOp::Ge,
        dmin,
        dmax,
        disjoint_below.0,
        disjoint_below.1
    ));
    assert!(possible(
        RangeOp::Ge,
        dmin,
        dmax,
        touching_equal.0,
        touching_equal.1
    ));
    assert!(possible(
        RangeOp::Ge,
        dmin,
        dmax,
        overlapping.0,
        overlapping.1
    ));
    assert!(!possible(
        RangeOp::Ge,
        dmin,
        dmax,
        disjoint_above.0,
        disjoint_above.1
    ));
}

// ── two-conjunct equivalence to the nested-loop oracle ───────────────

/// Every prunable/keeper block-pair decision plus the kernel must
/// reproduce the nested-loop oracle, under a block target of 1 byte that
/// forces one record per block (maximal pruning + scheduling coverage).
fn assert_all_equivalent(driver: &Side, build: &Side, op1: TOp, op2: Option<TOp>) {
    let cfg = RunCfg {
        op1: op1.to_range(),
        op2: op2.map(TOp::to_range),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 1,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    let records = run_block(driver, build, &cfg).expect("block-band run");
    let actual = all_pairs(&records);
    let expected = oracle_pairs(driver, build, op1, op2);
    assert_eq!(
        actual, expected,
        "block-band pair set diverged for ({op1:?}, {op2:?})"
    );
}

fn arb_side(len: std::ops::Range<usize>) -> impl Strategy<Value = Side> {
    prop::collection::vec(
        (
            prop_oneof![
                9 => (-15i64..15, -15i64..15).prop_map(Some),
                1 => Just(None),
            ],
            0i64..1_000,
        ),
        len,
    )
    .prop_map(|mut rows| {
        // Assign unique ids so the reconstructed pair set is unambiguous.
        for (i, (_, id)) in rows.iter_mut().enumerate() {
            *id = i as i64;
        }
        rows
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]
    #[test]
    fn proptest_block_band_two_conjunct_matches_oracle(
        driver in arb_side(0..14),
        build in arb_side(0..14),
        op1_idx in 0usize..4,
        op2_idx in 0usize..4,
    ) {
        assert_all_equivalent(&driver, &build, OPS[op1_idx], Some(OPS[op2_idx]));
    }
}

#[test]
fn two_conjunct_unit_cases() {
    // Duplicates on both axes.
    let dups: Side = (0..8).map(|i| (Some((5, 5)), i)).collect();
    assert_all_equivalent(&dups, &dups.clone(), TOp::Le, Some(TOp::Ge));
    assert_all_equivalent(&dups, &dups.clone(), TOp::Lt, Some(TOp::Ge));

    // NULL keys on each side (Unmatched) alongside valid rows.
    let driver: Side = vec![(Some((3, 3)), 0), (None, 1), (Some((7, 1)), 2)];
    let build: Side = vec![(Some((5, 5)), 0), (None, 1), (Some((9, 0)), 2)];
    assert_all_equivalent(&driver, &build, TOp::Lt, Some(TOp::Le));
    assert_all_equivalent(&driver, &build, TOp::Ge, Some(TOp::Gt));

    // Empty side(s).
    let empty: Side = Vec::new();
    let one: Side = vec![(Some((1, 2)), 0)];
    assert_all_equivalent(&empty, &one, TOp::Lt, Some(TOp::Lt));
    assert_all_equivalent(&one, &empty, TOp::Lt, Some(TOp::Lt));
    assert_all_equivalent(&empty, &empty, TOp::Ge, Some(TOp::Ge));

    // Single row per side.
    let d1: Side = vec![(Some((5, 10)), 0)];
    let b1: Side = vec![(Some((3, 8)), 0)];
    assert_all_equivalent(&d1, &b1, TOp::Gt, Some(TOp::Gt));
    assert_all_equivalent(&d1, &b1, TOp::Lt, Some(TOp::Gt));
}

#[test]
fn degenerate_single_block_matches_multi_block() {
    // A large block target keeps each side resident in one block (the
    // degenerate path); the pair set must match the 1-byte-target run.
    let driver: Side = (0..10).map(|i| (Some((i % 4, i % 3)), i)).collect();
    let build: Side = (0..10).map(|i| (Some((i % 5, i % 2)), i)).collect();
    for op1 in OPS {
        for op2 in OPS {
            let mut resident = RunCfg {
                op1: op1.to_range(),
                op2: Some(op2.to_range()),
                match_mode: MatchMode::All,
                on_miss: OnMiss::Skip,
                block_target: 1 << 20,
                hard_limit: 1 << 30,
                max_spill_bytes: None,
                sort_spill: None,
                resident_budget: None,
            };
            let single = all_pairs(&run_block(&driver, &build, &resident).unwrap());
            resident.block_target = 1;
            let multi = all_pairs(&run_block(&driver, &build, &resident).unwrap());
            let oracle = oracle_pairs(&driver, &build, op1, Some(op2));
            assert_eq!(single, oracle, "degenerate diverged for ({op1:?},{op2:?})");
            assert_eq!(multi, oracle, "multi-block diverged for ({op1:?},{op2:?})");
        }
    }
}

/// Force the drain-spill → k-way-merge → block-spill path on both sides,
/// then prune every block-pair so no pair reaches the pre-output charge.
/// Verifies the merge + slice + prune machinery runs end-to-end against real
/// spilled runs and that pruning is correct (empty output), and that spill
/// actually occurred. `resident_budget: Some(0)` spills every block, so the
/// merged stream round-trips through per-block files.
#[test]
fn drain_spill_merge_and_slice_path_runs_and_prunes() {
    // Driver keys strictly below build keys; op1 = Gt (driver > build) is
    // impossible for every block-pair, so the schedule prunes all of them.
    let driver: Side = (0..400i64).map(|i| (Some((i % 500, 0)), i)).collect();
    let build: Side = (0..400i64)
        .map(|i| (Some((10_000 + (i % 500), 0)), i + 1_000))
        .collect();
    // Small hard limit makes the 16 KiB sort floor bind so the 400-row
    // sides spill their runs; a tiny block target plus a zero resident
    // budget forces per-block spill of the merged stream too.
    let cfg = RunCfg {
        op1: RangeOp::Gt,
        op2: None,
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 256,
        hard_limit: 32 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: Some(0),
    };
    let budget = arbitrator(cfg.hard_limit);
    let records = run_block_on(&driver, &build, &cfg, &budget).expect("drain-spill run");
    assert!(
        records.is_empty(),
        "every block-pair is disjoint under Gt, so nothing survives the prune"
    );
    assert!(
        budget.cumulative_spill_bytes() > 0,
        "the 400-row sides and per-block writes must have spilled to disk"
    );
}

/// Force the sort buffer itself to spill (tiny `sort_spill` override) and
/// spill every block (`resident_budget: Some(0)`) under a roomy budget, so
/// the full `SortBuffer spill → k-way merge → slice → per-block spill →
/// reload → kernel → emit` path runs with SURVIVING pairs and the emitted
/// result matches the oracle. The overrides decouple spilling from the
/// budget, so the strictly-local pre-output gate never fires under the
/// roomy 1 GiB limit.
#[test]
fn sort_buffer_spill_merge_reload_and_emit_matches_oracle() {
    // 300 drivers over 30 overlapping bands: each driver falls in one band,
    // so the output (~300 rows) stays under the 10K poll while the sides are
    // large enough that a 256-byte sort threshold forces multiple runs.
    let span = 30_000i64;
    let n_bands = 30i64;
    let step = span / n_bands;
    let build: Side = (0..n_bands)
        .map(|b| (Some((b * step, b * step + step)), b))
        .collect();
    let driver: Side = (0..300i64)
        .map(|i| {
            let income = (i.wrapping_mul(101)).rem_euclid(span);
            (Some((income, income)), i)
        })
        .collect();
    // driver.income >= band.lo AND driver.income < band.hi → axis-1 Ge (lo),
    // axis-2 Lt (hi); build tuple is (lo, hi).
    let cfg = RunCfg {
        op1: RangeOp::Ge,
        op2: Some(RangeOp::Lt),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 256,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: Some(256),
        resident_budget: Some(0),
    };
    let budget = arbitrator(cfg.hard_limit);
    let records = run_block_on(&driver, &build, &cfg, &budget).expect("sort-spill run");
    let actual = all_pairs(&records);
    let expected = oracle_pairs(&driver, &build, TOp::Ge, Some(TOp::Lt));
    assert_eq!(
        actual, expected,
        "sort-buffer spill → merge → reload → emit diverged from the oracle"
    );
    assert!(!expected.is_empty(), "the fixture must produce matches");
    assert!(
        budget.cumulative_spill_bytes() > 0,
        "the tiny sort threshold must have spilled sort runs and blocks"
    );
}

// ── single-conjunct (PWMJ) equivalence ───────────────────────────────

#[test]
fn pwmj_single_conjunct_matches_oracle() {
    let driver: Side = vec![
        (Some((1, 0)), 0),
        (Some((3, 0)), 1),
        (Some((5, 0)), 2),
        (Some((3, 0)), 3),
        (None, 4),
    ];
    let build: Side = vec![
        (Some((2, 0)), 0),
        (Some((4, 0)), 1),
        (Some((3, 0)), 2),
        (None, 3),
    ];
    for op in OPS {
        let cfg = RunCfg {
            op1: op.to_range(),
            op2: None,
            match_mode: MatchMode::All,
            on_miss: OnMiss::Skip,
            block_target: 1,
            hard_limit: 1 << 30,
            max_spill_bytes: None,
            sort_spill: None,
            resident_budget: None,
        };
        let actual = all_pairs(&run_block(&driver, &build, &cfg).unwrap());
        let expected = oracle_pairs(&driver, &build, op, None);
        assert_eq!(actual, expected, "PWMJ diverged for {op:?}");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn proptest_pwmj_matches_oracle(
        driver in arb_side(0..12),
        build in arb_side(0..12),
        op_idx in 0usize..4,
    ) {
        // Zero the secondary axis so the single-conjunct filler is honored.
        let z = |s: &Side| -> Side {
            s.iter().map(|(k, id)| (k.map(|(a, _)| (a, 0)), *id)).collect()
        };
        assert_all_equivalent_pwmj(&z(&driver), &z(&build), OPS[op_idx]);
    }
}

fn assert_all_equivalent_pwmj(driver: &Side, build: &Side, op: TOp) {
    let cfg = RunCfg {
        op1: op.to_range(),
        op2: None,
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 1,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    let actual = all_pairs(&run_block(driver, build, &cfg).unwrap());
    let expected = oracle_pairs(driver, build, op, None);
    assert_eq!(actual, expected, "PWMJ diverged for {op:?}");
}

// ── match-mode × on_miss, multi-block vs single-block ────────────────

/// Set of driver ids that emitted at least one row (`First`-mode readback:
/// the driver id is column 2 of the concat row).
fn emitted_driver_ids(records: &[Record]) -> Vec<i64> {
    let mut ids: Vec<i64> = records.iter().map(|r| int(r.get("d_id"))).collect();
    ids.sort_unstable();
    ids
}

/// Per-driver set of collected build ids (`Collect`-mode readback: the `b`
/// column holds an array of build user-field maps).
fn collect_map(records: &[Record]) -> HashMap<i64, HashSet<i64>> {
    let mut out: HashMap<i64, HashSet<i64>> = HashMap::new();
    for r in records {
        let did = int(r.get("id"));
        let entry = out.entry(did).or_default();
        match r.get("b") {
            Some(Value::Array(items)) => {
                for item in items {
                    match item {
                        Value::Map(m) => {
                            entry.insert(int(m.get("id")));
                        }
                        other => panic!("expected build map, got {other:?}"),
                    }
                }
            }
            other => panic!("expected build array, got {other:?}"),
        }
    }
    out
}

fn run_modes(
    driver: &Side,
    build: &Side,
    mode: MatchMode,
    on_miss: OnMiss,
    target: usize,
) -> Vec<Record> {
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: mode,
        on_miss,
        block_target: target,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    run_block(driver, build, &cfg).expect("mode run")
}

#[test]
fn match_modes_agree_across_block_layouts() {
    // Every driver matches at least one build so on_miss never fires here.
    let driver: Side = vec![
        (Some((1, 9)), 0),
        (Some((2, 8)), 1),
        (Some((3, 7)), 2),
        (Some((1, 9)), 3),
    ];
    let build: Side = vec![
        (Some((5, 5)), 100),
        (Some((4, 6)), 101),
        (Some((9, 9)), 102),
    ];

    // All: full pair set identical.
    let all_single = all_pairs(&run_modes(
        &driver,
        &build,
        MatchMode::All,
        OnMiss::Skip,
        1 << 20,
    ));
    let all_multi = all_pairs(&run_modes(&driver, &build, MatchMode::All, OnMiss::Skip, 1));
    assert_eq!(all_single, all_multi, "All diverged across layouts");

    // First: exactly one row per matched driver; the emitted driver-id set
    // is layout-independent (the chosen build may differ).
    let first_single = emitted_driver_ids(&run_modes(
        &driver,
        &build,
        MatchMode::First,
        OnMiss::Skip,
        1 << 20,
    ));
    let first_multi = emitted_driver_ids(&run_modes(
        &driver,
        &build,
        MatchMode::First,
        OnMiss::Skip,
        1,
    ));
    assert_eq!(first_single, first_multi, "First driver set diverged");
    assert_eq!(
        first_single.len(),
        4,
        "every driver matched exactly one row"
    );

    // Collect: per-driver build-id set is layout-independent.
    let collect_single = collect_map(&run_modes(
        &driver,
        &build,
        MatchMode::Collect,
        OnMiss::Skip,
        1 << 20,
    ));
    let collect_multi = collect_map(&run_modes(
        &driver,
        &build,
        MatchMode::Collect,
        OnMiss::Skip,
        1,
    ));
    assert_eq!(collect_single, collect_multi, "Collect sets diverged");
}

#[test]
fn on_miss_skip_and_collect_handle_zero_match_drivers() {
    // Driver id 2 matches nothing; a NULL-key driver (id 3) is also a miss.
    let driver: Side = vec![
        (Some((1, 9)), 0),
        (Some((2, 8)), 1),
        (Some((100, 0)), 2),
        (None, 3),
    ];
    let build: Side = vec![(Some((5, 5)), 100), (Some((4, 6)), 101)];

    // Skip: only matched drivers emit; layout-independent.
    let skip_single = emitted_driver_ids(&run_modes(
        &driver,
        &build,
        MatchMode::First,
        OnMiss::Skip,
        1 << 20,
    ));
    let skip_multi = emitted_driver_ids(&run_modes(
        &driver,
        &build,
        MatchMode::First,
        OnMiss::Skip,
        1,
    ));
    assert_eq!(skip_single, skip_multi);
    assert_eq!(
        skip_single,
        vec![0, 1],
        "only matched drivers emit under Skip"
    );

    // Collect: every driver emits exactly one row, even zero-match ones
    // (with an empty array), across layouts.
    let collect_single = collect_map(&run_modes(
        &driver,
        &build,
        MatchMode::Collect,
        OnMiss::Skip,
        1 << 20,
    ));
    let collect_multi = collect_map(&run_modes(
        &driver,
        &build,
        MatchMode::Collect,
        OnMiss::Skip,
        1,
    ));
    assert_eq!(
        collect_single, collect_multi,
        "Collect across layouts diverged"
    );
    assert_eq!(
        collect_single.len(),
        4,
        "every driver emits one collect row"
    );
    assert!(
        collect_single[&2].is_empty(),
        "zero-match driver has empty array"
    );
    assert!(
        collect_single[&3].is_empty(),
        "NULL-key driver has empty array"
    );
}

#[test]
fn on_miss_error_fires_consistently_across_layouts() {
    let build: Side = vec![(Some((5, 5)), 100)];

    // A zero-match driver present → Error under every layout.
    let miss_driver: Side = vec![(Some((1, 9)), 0), (Some((100, 0)), 1)];
    for target in [1usize, 1 << 20] {
        let cfg = RunCfg {
            op1: RangeOp::Le,
            op2: Some(RangeOp::Ge),
            match_mode: MatchMode::All,
            on_miss: OnMiss::Error,
            block_target: target,
            hard_limit: 1 << 30,
            max_spill_bytes: None,
            sort_spill: None,
            resident_budget: None,
        };
        let err = run_block(&miss_driver, &build, &cfg).unwrap_err();
        assert!(
            matches!(err, PipelineError::CombineMissingMatch { .. }),
            "expected missing-match error at target {target}, got {err:?}"
        );
    }

    // All drivers match → no error under every layout, identical output.
    let ok_driver: Side = vec![(Some((1, 9)), 0), (Some((2, 8)), 1)];
    let single = all_pairs(
        &run_block(
            &ok_driver,
            &build,
            &RunCfg {
                op1: RangeOp::Le,
                op2: Some(RangeOp::Ge),
                match_mode: MatchMode::All,
                on_miss: OnMiss::Error,
                block_target: 1 << 20,
                hard_limit: 1 << 30,
                max_spill_bytes: None,
                sort_spill: None,
                resident_budget: None,
            },
        )
        .unwrap(),
    );
    let multi = all_pairs(
        &run_block(
            &ok_driver,
            &build,
            &RunCfg {
                op1: RangeOp::Le,
                op2: Some(RangeOp::Ge),
                match_mode: MatchMode::All,
                on_miss: OnMiss::Error,
                block_target: 1,
                hard_limit: 1 << 30,
                max_spill_bytes: None,
                sort_spill: None,
                resident_budget: None,
            },
        )
        .unwrap(),
    );
    assert_eq!(single, multi);
}

// ── E320 spill-cap enforcement ─────────────────────────────────────────

#[test]
fn block_spill_over_tiny_cap_raises_e320() {
    // Enough rows and a tiny block target that every block is written to
    // disk; a 1-byte spill cap trips E320 at the first block (or sort-run)
    // write.
    let driver: Side = (0..200i64).map(|i| (Some((i, i)), i)).collect();
    let build: Side = (0..200i64).map(|i| (Some((i, i)), i + 1_000)).collect();
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 128,
        // Small enough that the 16 KiB sort floor binds; a zero resident
        // budget spills every block, and the 1-byte cap forbids any spilled
        // byte, so the first sort-run or block write trips E320.
        hard_limit: 32 * 1024,
        max_spill_bytes: Some(1),
        sort_spill: None,
        resident_budget: Some(0),
    };
    let err = run_block(&driver, &build, &cfg).expect_err("tiny spill cap must abort");
    assert!(
        matches!(err, PipelineError::SpillCapExceeded { .. }),
        "expected E320 spill-cap error, got {err:?}"
    );
}

// ── mid-size sides stay resident (no spill) ──────────────────────────

#[test]
fn mid_size_multi_block_sides_stay_resident_without_spill() {
    // Each side is multi-block (many records past a tiny block target) yet
    // both together fit a generous resident budget, so nothing
    // spills — the in-RAM path the previous spill-everything-when-multi-block
    // policy lost for mid-size inputs. A roomy hard limit keeps the sort
    // threshold high so no sort run spills either; the only possible spill is
    // a block, which the budget forbids.
    let driver: Side = (0..60).map(|i| (Some((i % 7, i % 5)), i)).collect();
    let build: Side = (0..60).map(|i| (Some((i % 6, i % 4)), i + 1_000)).collect();
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        // Tiny target → each 60-row side slices into many blocks.
        block_target: 512,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: None,
        // Far above both sides combined → every block is admitted resident.
        resident_budget: Some(1 << 20),
    };
    let budget = arbitrator(cfg.hard_limit);
    let records = run_block_on(&driver, &build, &cfg, &budget).expect("mid-size run");
    let actual = all_pairs(&records);
    let expected = oracle_pairs(&driver, &build, TOp::Le, Some(TOp::Ge));
    assert_eq!(
        actual, expected,
        "mid-size resident run diverged from the oracle"
    );
    assert!(!expected.is_empty(), "the fixture must produce matches");
    assert_eq!(
        budget.cumulative_spill_bytes(),
        0,
        "multi-block sides fitting the resident budget must not spill; spilled {} bytes",
        budget.cumulative_spill_bytes()
    );
}

// ── dense block-pair completes via the bounded nested-loop fallback ──

#[test]
fn dense_block_pair_completes_via_nested_loop_not_abort() {
    // Every driver matches every build (all keys equal, `<= AND >=`), so a
    // single block-pair's candidate set is the full N*M cross product — the
    // irreducible hot-value shape that cannot be reduced by finer slicing. A
    // budget that admits both blocks and the kernel aux but NOT the ~640 KiB
    // pair-index vector used to abort with a typed pre-output error; the
    // bounded block-nested-loop fallback must now COMPLETE that pair within
    // the budget instead, streaming candidates in bounded tiles.
    //
    // Fail-before / pass-after: before the fallback this run aborted with
    // the pre-output gate's `MemoryBudgetExceeded`; it must now
    // return the full pair set and be byte-identical to a roomy run.
    let n = 200i64;
    let driver: Side = (0..n).map(|i| (Some((5, 5)), i)).collect();
    let build: Side = (0..n).map(|i| (Some((5, 5)), i + 10_000)).collect();
    let tight = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        // One block per side (all rows resident together), so the surviving
        // pair is a single near-cross-product.
        block_target: 1 << 20,
        // Both ~small blocks plus the kernel aux fit, but the 200×200 pair
        // vector (~640 KiB) does not — so the pair takes the fallback.
        hard_limit: 256 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    reset_bnl_fallbacks();
    let tight_rows = run_block(&driver, &build, &tight)
        .expect("the dense hot-value pair must COMPLETE via the nested-loop fallback");
    assert!(
        bnl_fallbacks() > 0,
        "the dense pair's kernel output overflows the tight budget, so it must take the fallback"
    );
    // A roomy budget materializes the whole pair vector (the ordinary path).
    let roomy = RunCfg {
        hard_limit: 1 << 30,
        ..tight
    };
    reset_bnl_fallbacks();
    let roomy_rows =
        run_block(&driver, &build, &roomy).expect("the roomy run materializes the pair vector");
    assert_eq!(
        bnl_fallbacks(),
        0,
        "a roomy budget admits the full pair vector, so the kernel path is taken"
    );

    // The whole 200×200 cross product is emitted — matching the nested-loop
    // oracle — and the tight (fallback) and roomy (materialized) runs are
    // byte-identical in final order: the determinism-across-budgets contract.
    let expected = oracle_pairs(&driver, &build, TOp::Le, Some(TOp::Ge));
    assert_eq!(expected.len(), (n * n) as usize, "every pair matches");
    assert_eq!(
        all_pairs(&tight_rows),
        expected,
        "the fallback must reproduce the full nested-loop match set"
    );
    assert_eq!(
        ordered_pairs(&tight_rows),
        ordered_pairs(&roomy_rows),
        "the fallback output must be byte-identical to the materialized run"
    );
}

#[test]
fn hot_value_fallback_preserves_match_first_selection() {
    // The fallback must preserve `match: first` exactly — the minimum build
    // input index per driver, deferred to the driver-block finalize. Every
    // driver matches every build (hot value), so the winning build is index 0
    // for all of them. Under a tight budget the ~640 KiB pair vector does not
    // fit, so the pair streams through the bounded nested loop; the emitted
    // selection must be byte-identical to the roomy materialized run — the
    // held-candidate min-selection is order-independent, so tiling cannot
    // change it.
    let n = 200i64;
    let driver: Side = (0..n).map(|i| (Some((5, 5)), i)).collect();
    let build: Side = (0..n).map(|i| (Some((5, 5)), i + 10_000)).collect();
    let tight = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::First,
        on_miss: OnMiss::Skip,
        block_target: 1 << 20,
        hard_limit: 256 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    let tight_rows = run_block(&driver, &build, &tight)
        .expect("match:first over the hot pair must complete via the fallback");
    let roomy = RunCfg {
        hard_limit: 1 << 30,
        ..tight
    };
    let roomy_rows = run_block(&driver, &build, &roomy).expect("roomy match:first run");

    assert_eq!(
        ordered_pairs(&tight_rows),
        ordered_pairs(&roomy_rows),
        "the fallback must not change match:first selection or order"
    );
    // Exactly one row per driver, each selecting build input index 0 (id
    // 10_000), the minimum among the matches.
    assert_eq!(tight_rows.len(), n as usize, "one row per matched driver");
    assert!(
        tight_rows.iter().all(|r| int(r.get("b_id")) == 10_000),
        "match:first must select the minimum build input index"
    );
}

#[test]
fn selective_pair_takes_kernel_not_fallback() {
    // The no-regression check for the actual-output gate: a big block-pair
    // whose ACTUAL match set is small (a selective single-inequality / as-of
    // shape) must run the plane-sweep kernel and materialize its small vector,
    // NOT fall back to the O(n·m) nested loop — even under a budget too tight
    // to hold the theoretical driver×build cross product. Driver keys 0..300;
    // build keys 0, 1000, 2000, … so under `Ge` every driver matches only
    // build 0 (300 matches total), while the worst-case cross product is
    // 90_000 pairs (~1.4 MiB). The old worst-case gate took the fallback for
    // this pair; the actual-output gate keeps it on the kernel.
    let n = 300i64;
    let driver: Side = (0..n).map(|i| (Some((i, 0)), i)).collect();
    let build: Side = (0..n).map(|j| (Some((j * 1000, 0)), j + 10_000)).collect();
    let cfg = RunCfg {
        op1: RangeOp::Ge,
        op2: None,
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        // One block per side, so a single selective pair survives the prune.
        block_target: 1 << 20,
        // Admits the 300-pair actual vector, the kernel aux, and both blocks,
        // but NOT the 90_000-pair (~1.4 MiB) worst-case cross product.
        hard_limit: 512 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    reset_bnl_fallbacks();
    let rows = run_block(&driver, &build, &cfg).expect("a selective pair completes on the kernel");
    assert_eq!(
        bnl_fallbacks(),
        0,
        "a selective pair's small kernel output fits the budget, so no fallback"
    );
    // Correctness: every driver matches build 0 (id 10_000) and only that.
    let expected = oracle_pairs(&driver, &build, TOp::Ge, None);
    assert_eq!(
        all_pairs(&rows),
        expected,
        "kernel result must match the oracle"
    );
    assert_eq!(
        rows.len(),
        n as usize,
        "each driver matches exactly build 0"
    );
    assert!(
        rows.iter().all(|r| int(r.get("b_id")) == 10_000),
        "the only in-range build is index 0"
    );
}

// ── match:collect stays bounded under the fallback ───────────────────

#[test]
fn hot_value_collect_stays_bounded_not_oom() {
    // A hot equality value under match:collect: every driver collects every
    // build. The nested-loop fallback bounds only the pair-index tile, NOT the
    // collect accumulators — up to COLLECT_PER_GROUP_CAP cloned build records
    // per driver, never spilled. Without the in-emit collect poll a tight
    // budget would grow them to multi-MiB and OOM; the poll must instead abort
    // with the typed strictly-local budget error, the same clean bound the
    // pre-fallback pairs-vector gate gave this shape. It must NOT silently
    // complete with an unbounded resident accumulator, and must NOT OOM.
    let n = 200i64;
    let driver: Side = (0..n).map(|i| (Some((5, 5)), i)).collect();
    let build: Side = (0..n).map(|i| (Some((5, 5)), i + 10_000)).collect();
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::Collect,
        on_miss: OnMiss::Skip,
        block_target: 1 << 20,
        hard_limit: 256 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    let budget = arbitrator(cfg.hard_limit);
    let err = run_block_on(&driver, &build, &cfg, &budget)
        .expect_err("a hot-value collect must stay bounded, aborting rather than OOMing");
    match err {
        PipelineError::MemoryBudgetExceeded { report } => {
            assert_eq!(
                report.requester.as_ref().map(|label| &label.surface),
                Some(&clinker_plan::runtime_error::MemorySurface::JoinState),
                "the collect bound must abort via the strictly-local pre-output gate; got {report:?}"
            );
            assert!(
                report.oversized && report.requested_bytes > report.limit.bytes(),
                "the collect bound must abort via the strictly-local pre-output gate; got {report:?}"
            );
        }
        other => {
            panic!("expected a typed MemoryBudgetExceeded from the collect bound; got {other:?}")
        }
    }
    // The abort discharged the handle (no stale charge survives).
    assert_eq!(
        budget.sum_consumer_usage(),
        0,
        "a strictly-local abort must zero the operator's charge"
    );
}

// ── fallback vs kernel agree byte-for-byte under strict ops ──────────

#[test]
fn bnl_strict_ops_byte_identical_to_kernel_all_and_first() {
    // Discriminating determinism check the symmetric all-equal Le∧Ge fixture
    // cannot make: asymmetric, partly-colliding keys under the STRICT operators
    // (Lt/Gt), where the kernel's left/right interleaving and strict-vs-
    // inclusive tiebreaks are load-bearing. Drive the SAME input through a
    // TIGHT budget (which forces the dense pair to the nested loop) and a ROOMY
    // budget (plane-sweep kernel), for match:all and match:first, and assert
    // the final ordered output is byte-identical — so a fallback orientation or
    // strict-tiebreak divergence from the kernel would fail here.
    let n = 120i64;
    // k1 collides in bands of 20, k2 in bands of 13 → many equal-key pairs the
    // strict operators must EXCLUDE, and the two axes are asymmetric.
    let driver: Side = (0..n).map(|i| (Some((i % 20, i % 13)), i)).collect();
    let build: Side = (0..n)
        .map(|j| (Some((j % 17, j % 11)), j + 10_000))
        .collect();
    for mode in [MatchMode::All, MatchMode::First] {
        let tight = RunCfg {
            op1: RangeOp::Lt,
            op2: Some(RangeOp::Gt),
            match_mode: mode,
            on_miss: OnMiss::Skip,
            // One block per side, so the surviving pair is a single dense
            // cross-product the tight budget cannot materialize whole. The
            // limit leaves room for the block's per-driver state and no more.
            block_target: 1 << 20,
            hard_limit: 134 * 1024,
            max_spill_bytes: None,
            sort_spill: None,
            resident_budget: None,
        };
        reset_bnl_fallbacks();
        let tight_rows = run_block(&driver, &build, &tight).expect("tight strict-op run completes");
        assert!(
            bnl_fallbacks() > 0,
            "the tight budget must force the dense strict-op pair to the fallback ({mode:?})"
        );
        let roomy = RunCfg {
            hard_limit: 1 << 30,
            ..tight
        };
        reset_bnl_fallbacks();
        let roomy_rows = run_block(&driver, &build, &roomy).expect("roomy strict-op run completes");
        assert_eq!(
            bnl_fallbacks(),
            0,
            "the roomy budget must keep the pair on the kernel ({mode:?})"
        );
        assert_eq!(
            ordered_pairs(&tight_rows),
            ordered_pairs(&roomy_rows),
            "fallback and kernel output diverged under strict ops for {mode:?}"
        );
        assert!(
            !tight_rows.is_empty(),
            "the strict-op fixture must produce matches for {mode:?}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    /// Broaden the strict-op agreement check over random asymmetric inputs and
    /// all four operators on each axis: the SAME input through a tight
    /// (fallback-forcing) and a roomy (kernel) budget must yield byte-identical
    /// ordered output for match:all and match:first. Byte-identity must hold
    /// whether or not a given case actually forces the fallback, so a
    /// divergence surfaces regardless.
    #[test]
    fn proptest_bnl_matches_kernel_byte_for_byte(
        driver in arb_side(20..55),
        build in arb_side(20..55),
        strict1 in prop::bool::ANY,
        gt1 in prop::bool::ANY,
        strict2 in prop::bool::ANY,
        gt2 in prop::bool::ANY,
    ) {
        let op1 = pick_op(strict1, gt1);
        let op2 = pick_op(strict2, gt2);
        for mode in [MatchMode::All, MatchMode::First] {
            let tight = RunCfg {
                op1,
                op2: Some(op2),
                match_mode: mode,
                on_miss: OnMiss::Skip,
                block_target: 1 << 20,
                hard_limit: 96 * 1024,
                max_spill_bytes: None,
                sort_spill: None,
                resident_budget: None,
            };
            let roomy = RunCfg {
                hard_limit: 1 << 30,
                ..tight
            };
            let tight_rows = run_block(&driver, &build, &tight).expect("tight run");
            let roomy_rows = run_block(&driver, &build, &roomy).expect("roomy run");
            prop_assert_eq!(ordered_pairs(&tight_rows), ordered_pairs(&roomy_rows));
        }
    }
}

// ── max_output_rows runaway cap (opt-in, fail-loud) ──────────────────

/// Drive the block-band with an explicit `max_output_rows`, so the cap tests
/// can exercise the runaway guard `run_block` (which always passes `None`)
/// cannot. Mirrors `run_block_on`'s body-less concat emit.
fn run_block_capped(
    driver: &Side,
    build: &Side,
    cfg: &RunCfg,
    max_output_rows: Option<u64>,
) -> Result<Vec<Record>, PipelineError> {
    let d_schema = driver_schema();
    let b_schema = build_schema();
    let out_schema = SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "d_k1".into(),
        "d_k2".into(),
        "d_id".into(),
        "b_k1".into(),
        "b_k2".into(),
        "b_id".into(),
    ])));
    let (driver_records_bare, driver_scans) = to_records_scans(driver, &d_schema);
    let driver_records: Vec<(Record, RecordOrder)> = driver_records_bare
        .into_iter()
        .enumerate()
        .map(|(i, r)| (r, RecordOrder::from(i as u64)))
        .collect();
    let (build_records, build_scans) = to_records_scans(build, &b_schema);
    let budget = arbitrator(cfg.hard_limit);
    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    let consumer = ConsumerHandle::new();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-cap-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;
    let out = execute_block_band(
        BlockBandExec {
            allocation_resources: &test_allocation_resources(),
            name: "cap_test",
            build_qualifier: "b",
            driver_records,
            driver_scans,
            build_records: crate::test_support::with_build_row_ids(build_records),
            build_scans,
            op1: cfg.op1,
            op2: cfg.op2,
            residual_eval: None,
            body_eval: None,
            resolver_mapping: &resolver,
            output_schema: Some(&out_schema),
            match_mode: cfg.match_mode,
            on_miss: cfg.on_miss,
            max_output_rows,
            propagate_ck: &propagate,
            ctx: &ctx,
            budget: &budget,
            consumer: &consumer,
            spill_dir: tmp.path(),
            spill_compress: false,
            strategy: ErrorStrategy::FailFast,
            driver_input_charge: None,
            build_input_charge: None,
            options: BlockBandOptions {
                block_target_override: Some(cfg.block_target),
                sort_spill_override: cfg.sort_spill,
                resident_budget_override: cfg.resident_budget,
            },
        },
        crate::test_support::test_kernel_pool(),
    )?;
    Ok(drain_sorted(out.sorted)?
        .into_iter()
        .map(|(r, _)| r)
        .collect())
}

#[test]
fn max_output_rows_cap_fails_loud_and_never_truncates() {
    // 5 drivers × 4 builds, all key (5,5) under `Le AND Ge` → 20 output rows.
    let driver: Side = (0..5).map(|i| (Some((5, 5)), i)).collect();
    let build: Side = (0..4).map(|i| (Some((5, 5)), i + 100)).collect();
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 1 << 20,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };

    // A cap below the true output size fails loud with the typed E325 error
    // naming the cap — never a truncated / partial result.
    let err = run_block_capped(&driver, &build, &cfg, Some(10))
        .expect_err("output over the cap must fail loud, not truncate");
    match err {
        PipelineError::CombineOutputCapExceeded { cap, .. } => {
            assert_eq!(cap, 10, "the error must name the configured cap");
        }
        other => panic!("expected CombineOutputCapExceeded; got {other:?}"),
    }

    // A cap exactly at the output size completes, emitting every row.
    let at_cap =
        run_block_capped(&driver, &build, &cfg, Some(20)).expect("a run at the cap must complete");
    assert_eq!(at_cap.len(), 20, "a run at the cap emits every row");
    let roomy_cap =
        run_block_capped(&driver, &build, &cfg, Some(1_000)).expect("a generous cap must complete");
    assert_eq!(roomy_cap.len(), 20);

    // The default (None) is unlimited and matches the capped-OK run.
    let uncapped =
        run_block_capped(&driver, &build, &cfg, None).expect("unlimited default completes");
    assert_eq!(uncapped.len(), 20, "None is unlimited");
}

// ── output determinism across block layouts ──────────────────────────

/// Ordered `(driver_id, build_id)` sequence from `All`/`First` concat rows.
fn ordered_pairs(records: &[Record]) -> Vec<(i64, i64)> {
    records
        .iter()
        .map(|r| (int(r.get("d_id")), int(r.get("b_id"))))
        .collect()
}

/// Ordered `(driver_id, [build_ids in array order])` sequence from `Collect`
/// rows, preserving both the row order and the within-row array order.
fn ordered_collect(records: &[Record]) -> Vec<(i64, Vec<i64>)> {
    records
        .iter()
        .map(|r| {
            let did = int(r.get("id"));
            let arr = match r.get("b") {
                Some(Value::Array(items)) => items
                    .iter()
                    .map(|item| match item {
                        Value::Map(m) => int(m.get("id")),
                        other => panic!("expected build map, got {other:?}"),
                    })
                    .collect(),
                other => panic!("expected build array, got {other:?}"),
            };
            (did, arr)
        })
        .collect()
}

/// Overlapping-band fixture: driver `i` has key `(10i, 10i)`; build `j` is
/// `(0, 50(j+1))` = lo 0, hi 50(j+1). Under `Ge` (amount ≥ lo) `AND` `Lt`
/// (amount < hi), driver `i` matches every build `j` with `50(j+1) > 10i`,
/// so most drivers match several builds — the case where First selection and
/// array order actually depend on which build is seen first.
fn overlapping_fixture() -> (Side, Side) {
    let driver: Side = (0..40i64).map(|i| (Some((10 * i, 10 * i)), i)).collect();
    let build: Side = (0..20i64).map(|j| (Some((0, 50 * (j + 1))), j)).collect();
    (driver, build)
}

fn det_cfg(mode: MatchMode, on_miss: OnMiss, block_target: usize, resident: Option<u64>) -> RunCfg {
    RunCfg {
        op1: RangeOp::Ge,
        op2: Some(RangeOp::Lt),
        match_mode: mode,
        on_miss,
        block_target,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: resident,
    }
}

#[test]
fn output_is_byte_identical_across_block_layouts() {
    // Two layouts of the same data: one resident single block per side, one
    // one-record-per-block forced fully to spill. Under the determinism
    // invariant the ordered output must be identical between them (a proxy
    // for "identical across pipeline.memory.limit").
    let (driver, build) = overlapping_fixture();
    let resident_layout = |mode, on_miss| det_cfg(mode, on_miss, 1 << 20, None);
    let spilled_layout = |mode, on_miss| det_cfg(mode, on_miss, 1, Some(0));

    // All: full ordered pair sequence identical.
    let all_resident = ordered_pairs(
        &run_block(
            &driver,
            &build,
            &resident_layout(MatchMode::All, OnMiss::Skip),
        )
        .unwrap(),
    );
    let all_spilled = ordered_pairs(
        &run_block(
            &driver,
            &build,
            &spilled_layout(MatchMode::All, OnMiss::Skip),
        )
        .unwrap(),
    );
    assert_eq!(
        all_resident, all_spilled,
        "All output order changed with block layout"
    );
    assert!(!all_resident.is_empty(), "the fixture must produce matches");

    // First: the selected build per driver is identical.
    let first_resident = ordered_pairs(
        &run_block(
            &driver,
            &build,
            &resident_layout(MatchMode::First, OnMiss::Skip),
        )
        .unwrap(),
    );
    let first_spilled = ordered_pairs(
        &run_block(
            &driver,
            &build,
            &spilled_layout(MatchMode::First, OnMiss::Skip),
        )
        .unwrap(),
    );
    assert_eq!(
        first_resident, first_spilled,
        "First selection changed with block layout"
    );
    // Every First driver picks the minimum build index among its matches.
    for (did, bid) in &first_resident {
        let min_match = build
            .iter()
            .filter(|(k, _)| k.map(|(_, hi)| 10 * did < hi).unwrap_or(false))
            .map(|(_, j)| *j)
            .min()
            .expect("a First-emitting driver has at least one match");
        assert_eq!(*bid, min_match, "driver {did} must pick min build index");
    }

    // Collect: row order and within-row array order identical.
    let collect_resident = ordered_collect(
        &run_block(
            &driver,
            &build,
            &resident_layout(MatchMode::Collect, OnMiss::Skip),
        )
        .unwrap(),
    );
    let collect_spilled = ordered_collect(
        &run_block(
            &driver,
            &build,
            &spilled_layout(MatchMode::Collect, OnMiss::Skip),
        )
        .unwrap(),
    );
    assert_eq!(
        collect_resident, collect_spilled,
        "Collect order changed with block layout"
    );
}

#[test]
fn on_miss_error_names_same_lowest_index_driver_across_layouts() {
    // Two drivers match nothing: id 3 (higher range key) and id 7 (lower
    // range key). on_miss:error must name the lowest INPUT index (3) at both
    // block layouts, not whichever range-key-ordered block finalizes first.
    let mut driver: Side = (0..10i64).map(|i| (Some((10 * i, 10 * i)), i)).collect();
    // Push ids 3 and 7 above every band's hi so they never match.
    driver[3] = (Some((100_000, 100_000)), 3);
    driver[7] = (Some((90_000, 90_000)), 7);
    let (_, build) = overlapping_fixture();

    let resident = run_block(
        &driver,
        &build,
        &det_cfg(MatchMode::All, OnMiss::Error, 1 << 20, None),
    )
    .expect_err("a zero-match driver must error");
    let spilled = run_block(
        &driver,
        &build,
        &det_cfg(MatchMode::All, OnMiss::Error, 1, Some(0)),
    )
    .expect_err("a zero-match driver must error");
    for err in [&resident, &spilled] {
        match err {
            PipelineError::CombineMissingMatch { driver_row, .. } => {
                assert_eq!(
                    *driver_row, 3,
                    "on_miss:error must name the lowest input index"
                );
            }
            other => panic!("expected CombineMissingMatch; got {other:?}"),
        }
    }
}

#[test]
fn on_miss_error_names_lowest_input_index_when_order_differs_from_index() {
    // A chained upstream can stamp RecordOrder out of step with input
    // position. Two zero-match drivers: input index 1 carries order 30,
    // input index 2 carries the SMALLER order 10. on_miss:error must name
    // the lowest INPUT INDEX miss (index 1, whose order is 30) — the identity
    // the equi+range arm enforces by sorting unmatched drivers on index
    // alone — not the lowest-order miss (index 2, order 10) that an
    // (order, driver_idx) sort would surface. `run_block` stamps order ==
    // index, so it cannot tell the two apart; this fixture sets them apart.
    let d_schema = driver_schema();
    let b_schema = build_schema();
    let out_schema = SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "d_k1".into(),
        "d_k2".into(),
        "d_id".into(),
        "b_k1".into(),
        "b_k2".into(),
        "b_id".into(),
    ])));
    // (k1, k2, id, order). The two matches (key 5,5) keep the miss set from
    // being the whole input; the two misses use an unreachable key.
    let driver_keyed: [(i64, i64, i64, RecordOrder); 4] = [
        (5, 5, 0, 50.into()),
        (100_000, 100_000, 1, 30.into()),
        (100_000, 100_000, 2, 10.into()),
        (5, 5, 3, 40.into()),
    ];
    let build: Side = (0..3).map(|i| (Some((5, 5)), 100 + i)).collect();

    let run = |block_target: usize, resident: Option<u64>| -> PipelineError {
        let driver_records: Vec<(Record, RecordOrder)> = driver_keyed
            .iter()
            .map(|(k1, k2, id, order)| (make_rec(&d_schema, *k1, *k2, *id), *order))
            .collect();
        let driver_scans: Vec<RecordScan> = driver_keyed
            .iter()
            .map(|(k1, k2, _, _)| RecordScan::Matched {
                eq_hash: 0,
                range_key: (*k1 as i128, *k2 as i128),
                eq: Vec::new(),
            })
            .collect();
        let (build_records, build_scans) = to_records_scans(&build, &b_schema);
        let budget = arbitrator(1 << 30);
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        let resolver = empty_resolver();
        let consumer = ConsumerHandle::new();
        let tmp = tempfile::Builder::new()
            .prefix("iejoin-miss-order-")
            .tempdir()
            .expect("temp dir");
        let propagate = PropagateCkSpec::Driver;
        execute_block_band(
            BlockBandExec {
                allocation_resources: &test_allocation_resources(),
                name: "miss_order",
                build_qualifier: "b",
                driver_records,
                driver_scans,
                build_records: crate::test_support::with_build_row_ids(build_records),
                build_scans,
                op1: RangeOp::Le,
                op2: Some(RangeOp::Ge),
                residual_eval: None,
                body_eval: None,
                resolver_mapping: &resolver,
                output_schema: Some(&out_schema),
                match_mode: MatchMode::All,
                on_miss: OnMiss::Error,
                max_output_rows: None,
                propagate_ck: &propagate,
                ctx: &ctx,
                budget: &budget,
                consumer: &consumer,
                spill_dir: tmp.path(),
                spill_compress: false,
                strategy: ErrorStrategy::FailFast,
                driver_input_charge: None,
                build_input_charge: None,
                options: BlockBandOptions {
                    block_target_override: Some(block_target),
                    sort_spill_override: None,
                    resident_budget_override: resident,
                },
            },
            crate::test_support::test_kernel_pool(),
        )
        .expect_err("a zero-match driver must error under on_miss: error")
    };

    for err in [run(1 << 20, None), run(1, Some(0))] {
        match err {
            PipelineError::CombineMissingMatch { driver_row, .. } => {
                assert_eq!(
                    driver_row, 30,
                    "on_miss:error must name the lowest INPUT INDEX miss \
                     (index 1, order 30), not the lowest-order miss (index 2, order 10)"
                );
            }
            other => panic!("expected CombineMissingMatch; got {other:?}"),
        }
    }
}

// ── duplicate driver RecordOrder stays deterministic ──────────────────

#[test]
fn duplicate_record_order_output_is_deterministic_across_layouts() {
    // A chained upstream can stamp several driver rows with the same
    // RecordOrder (one input row fanned into many). When two such rows match
    // the same builds, the (order, build_idx) key collides; the driver's
    // unique global input index breaks the tie, so the emitted order is a
    // pure function of the data — identical across block layouts.
    let d_schema = driver_schema();
    let b_schema = build_schema();
    let out_schema = SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "d_k1".into(),
        "d_k2".into(),
        "d_id".into(),
        "b_k1".into(),
        "b_k2".into(),
        "b_id".into(),
    ])));
    // Four drivers, all key (5, 5); ids 1 and 2 share the duplicate order 7.
    let driver_keyed: [(i64, i64, i64, RecordOrder); 4] = [
        (5, 5, 0, 0.into()),
        (5, 5, 1, 7.into()),
        (5, 5, 2, 7.into()),
        (5, 5, 3, 9.into()),
    ];
    let build: Side = (0..4).map(|i| (Some((5, 5)), 100 + i)).collect();

    let run = |block_target: usize, resident: Option<u64>| -> Vec<(i64, i64)> {
        let driver_records: Vec<(Record, RecordOrder)> = driver_keyed
            .iter()
            .map(|(k1, k2, id, order)| (make_rec(&d_schema, *k1, *k2, *id), *order))
            .collect();
        let driver_scans: Vec<RecordScan> = driver_keyed
            .iter()
            .map(|(k1, k2, _, _)| RecordScan::Matched {
                eq_hash: 0,
                range_key: (*k1 as i128, *k2 as i128),
                eq: Vec::new(),
            })
            .collect();
        let (build_records, build_scans) = to_records_scans(&build, &b_schema);
        let budget = arbitrator(1 << 30);
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        let resolver = empty_resolver();
        let consumer = ConsumerHandle::new();
        let tmp = tempfile::Builder::new()
            .prefix("iejoin-dup-order-")
            .tempdir()
            .expect("temp dir");
        let propagate = PropagateCkSpec::Driver;
        let out = execute_block_band(
            BlockBandExec {
                allocation_resources: &test_allocation_resources(),
                name: "dup_order",
                build_qualifier: "b",
                driver_records,
                driver_scans,
                build_records: crate::test_support::with_build_row_ids(build_records),
                build_scans,
                op1: RangeOp::Le,
                op2: Some(RangeOp::Ge),
                residual_eval: None,
                body_eval: None,
                resolver_mapping: &resolver,
                output_schema: Some(&out_schema),
                match_mode: MatchMode::All,
                on_miss: OnMiss::Skip,
                max_output_rows: None,
                propagate_ck: &propagate,
                ctx: &ctx,
                budget: &budget,
                consumer: &consumer,
                spill_dir: tmp.path(),
                spill_compress: false,
                strategy: ErrorStrategy::FailFast,
                driver_input_charge: None,
                build_input_charge: None,
                options: BlockBandOptions {
                    block_target_override: Some(block_target),
                    sort_spill_override: None,
                    resident_budget_override: resident,
                },
            },
            crate::test_support::test_kernel_pool(),
        )
        .expect("dup-order run");
        drain_sorted(out.sorted)
            .expect("drain dup-order output")
            .iter()
            .map(|(r, _)| (int(r.get("d_id")), int(r.get("b_id"))))
            .collect()
    };

    let resident_layout = run(1 << 20, None);
    let spilled_layout = run(1, Some(0));
    assert_eq!(
        resident_layout, spilled_layout,
        "output order changed with block layout despite duplicate RecordOrder"
    );
    // Every one of the four drivers matches every one of the four builds.
    assert_eq!(
        resident_layout.len(),
        16,
        "the 4x4 match set must be complete"
    );
}

// ── held First candidates over budget abort with the typed error ─────

#[test]
fn held_first_candidates_over_budget_abort_typed() {
    // match:first holds one build record per matched driver until the driver
    // block finalizes. With wide build records and many small drivers in a
    // single driver block, that held residency grows across build blocks; the
    // per-pair pre-output gate must fold it in and abort with the typed
    // budget error rather than let it grow unbounded.
    let d_schema = driver_schema();
    let b_schema = SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "k1".into(),
        "k2".into(),
        "id".into(),
        "pad".into(),
    ])));
    let out_schema = SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "d_k1".into(),
        "d_k2".into(),
        "d_id".into(),
        "b_k1".into(),
        "b_k2".into(),
        "b_id".into(),
        "b_pad".into(),
    ])));
    let n = 300i64;
    let pad = "w".repeat(2048);
    // Driver i has key (i, i); build i has key (i, i) plus a wide pad. Under
    // `Le AND Ge` driver i matches only build i, so match:first holds build
    // i's wide record — one held candidate per driver across the block.
    let driver_records: Vec<(Record, RecordOrder)> = (0..n)
        .map(|i| (make_rec(&d_schema, i, i, i), RecordOrder::from(i as u64)))
        .collect();
    let driver_scans: Vec<RecordScan> = (0..n)
        .map(|i| RecordScan::Matched {
            eq_hash: 0,
            range_key: (i as i128, i as i128),
            eq: Vec::new(),
        })
        .collect();
    let build_records: Vec<Record> = (0..n)
        .map(|i| {
            Record::new(
                b_schema.clone(),
                vec![
                    Value::Integer(i),
                    Value::Integer(i),
                    Value::Integer(i + 10_000),
                    Value::string_unique(&pad),
                ],
            )
        })
        .collect();
    let build_scans: Vec<RecordScan> = (0..n)
        .map(|i| RecordScan::Matched {
            eq_hash: 0,
            range_key: (i as i128, i as i128),
            eq: Vec::new(),
        })
        .collect();

    let budget = arbitrator(256 * 1024);
    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    let consumer = ConsumerHandle::new();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-held-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;
    let err = execute_block_band(
        BlockBandExec {
            allocation_resources: &test_allocation_resources(),
            name: "held_test",
            build_qualifier: "b",
            driver_records,
            driver_scans,
            build_records: crate::test_support::with_build_row_ids(build_records),
            build_scans,
            op1: RangeOp::Le,
            op2: Some(RangeOp::Ge),
            residual_eval: None,
            body_eval: None,
            resolver_mapping: &resolver,
            output_schema: Some(&out_schema),
            match_mode: MatchMode::First,
            on_miss: OnMiss::Skip,
            max_output_rows: None,
            propagate_ck: &propagate,
            ctx: &ctx,
            budget: &budget,
            consumer: &consumer,
            spill_dir: tmp.path(),
            spill_compress: false,
            strategy: ErrorStrategy::FailFast,
            driver_input_charge: None,
            build_input_charge: None,
            options: BlockBandOptions {
                // All 300 narrow drivers fit one block; each build block holds
                // only a few wide builds, so the driver block iterates many build
                // blocks and the held candidates accumulate across them.
                block_target_override: Some(64 * 1024),
                sort_spill_override: Some(1 << 30),
                // Spill every block so the resident baseline stays ~zero and the
                // growing held candidates are the term that crosses the budget.
                resident_budget_override: Some(0),
            },
        },
        crate::test_support::test_kernel_pool(),
    )
    .expect_err("accumulated held candidates over the budget must abort");
    match err {
        PipelineError::MemoryBudgetExceeded { report } => {
            assert_eq!(
                report.requester.as_ref().map(|label| &label.surface),
                Some(&clinker_plan::runtime_error::MemorySurface::JoinState),
                "abort must come from the pre-output gate; got {report:?}"
            );
            assert!(
                report.oversized && report.requested_bytes > report.limit.bytes(),
                "abort must come from the pre-output gate; got {report:?}"
            );
        }
        other => {
            panic!("expected MemoryBudgetExceeded from the held-state gate; got {other:?}")
        }
    }
}

// ── spilled driver block gated before its load ────────────────────────

#[test]
fn spilled_driver_block_over_hard_limit_aborts_before_load() {
    // Driver keys strictly below build keys under Gt → every block-pair is
    // pruned, so no per-pair build gate ever runs. The driver side is one
    // spilled block whose scratch alone exceeds the hard limit; without a
    // driver-load gate the run would materialize it over budget and then
    // complete (everything pruned). The metadata gate must abort at the
    // driver load instead.
    let driver: Side = (0..500i64).map(|i| (Some((i % 100, 0)), i)).collect();
    let build: Side = (0..10i64)
        .map(|i| (Some((10_000 + i, 0)), i + 1_000))
        .collect();
    let cfg = RunCfg {
        op1: RangeOp::Gt,
        op2: None,
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        // One block holds all 500 drivers (~80 KB); a zero resident budget
        // spills it, so its load would allocate over-hard scratch.
        block_target: 1 << 30,
        hard_limit: 16 * 1024,
        max_spill_bytes: None,
        // Keep the sort buffer in memory so the whole side forms one block.
        sort_spill: Some(1 << 30),
        resident_budget: Some(0),
    };
    let err = run_block(&driver, &build, &cfg)
        .expect_err("an over-hard spilled driver block must abort at its load");
    match err {
        PipelineError::MemoryBudgetExceeded { report } => {
            assert_eq!(
                report.requester.as_ref().map(|label| &label.surface),
                Some(&clinker_plan::runtime_error::MemorySurface::JoinState),
                "abort must come from the driver-load gate; got {report:?}"
            );
            assert!(
                report.oversized && report.requested_bytes > report.limit.bytes(),
                "abort must come from the driver-load gate; got {report:?}"
            );
        }
        other => {
            panic!("expected MemoryBudgetExceeded from the driver-load gate; got {other:?}")
        }
    }
}

#[cfg(test)]
mod deferred_and_equi;

/// Fixed-usage consumer: reports `bytes` every arbitration round and never
/// spills, so a test can pin `sum_consumer_usage` above the hard limit
/// deterministically — the byte-counted abort arm, independent of host RSS.
struct PinnedConsumer {
    bytes: u64,
}

impl crate::pipeline::memory::MemoryConsumer for PinnedConsumer {
    fn current_usage(&self) -> u64 {
        self.bytes
    }
    fn spill_priority(&self) -> i32 {
        0
    }
    fn try_spill(&self, _target: u64) -> Result<u64, crate::pipeline::memory::ConsumerSpillError> {
        Ok(0)
    }
    fn can_back_pressure(&self) -> bool {
        false
    }
}
