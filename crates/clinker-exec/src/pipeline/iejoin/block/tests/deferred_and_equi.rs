use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use clinker_plan::config::ErrorStrategy;
use clinker_plan::config::pipeline_node::{MatchMode, OnMiss, PropagateCkSpec};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::combine::RangeOp;
use clinker_record::owned_storage::SharedStorage;
use clinker_record::{Record, Schema, Value};
use cxl::eval::{EvalContext, ProgramEvaluator, StableEvalContext};
use indexmap::IndexMap;

use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator};
use crate::pipeline::sort_buffer::SortBuffer;

use super::super::super::{RecordOrder, RecordScan, iejoin_numeric_state_bytes};
use super::super::drain::{driver_slot_bytes, finish_and_slice, make_block};
use super::super::{
    BlockBandExec, BlockBandOptions, Bounds, BuildPayload, DrainCtx, Loaded, ResidentBudget,
    execute_block_band, pair_bytes, pair_unaccounted_bytes, range_key_width,
    sort_spill_threshold_bytes, spilled_scratch_bytes,
};
use super::{
    OPS, PinnedConsumer, RunCfg, Side, TOp, all_pairs, arbitrator, build_payload_probe,
    build_schema, drain_sorted, driver_payload_probe, driver_schema, empty_resolver, int, make_rec,
    oracle_pairs, ordered_collect, ordered_pairs, run_block, run_block_on, run_block_with_storage,
    test_allocation_resources, to_records_scans,
};

// ── scan-phase unmatched-driver residency is bounded ─────────────────────

#[test]
fn all_unmatched_driver_heavy_scan_phase_spills_under_tight_budget() {
    // The pathological all-unmatched shape: every driver has a NULL /
    // non-orderable range key, so none enters a block and all route to the scan-phase
    // pile. Under on_miss:error the run drains and spills that whole pile,
    // then streams it back and errors on the lowest-input-index miss. With no
    // driver blocks and no emitted rows, the only structure that can reach
    // disk is the scan-phase buffer — so a non-zero cumulative spill proves
    // that pile was bounded to disk rather than held resident (the old code
    // held a resident Vec and spilled nothing here).
    let driver: Side = (0..800i64).map(|i| (None, i)).collect();
    let build: Side = vec![(Some((5, 5)), 100), (Some((6, 4)), 101)];
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Error,
        block_target: 256,
        // Small enough that the 16 KiB sort floor binds, so the 800-driver
        // scan-phase buffer overflows and spills its runs.
        hard_limit: 32 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    let budget = arbitrator(cfg.hard_limit);
    let err = run_block_on(&driver, &build, &cfg, &budget)
        .expect_err("an all-unmatched input under on_miss:error must error");
    match err {
        PipelineError::CombineMissingMatch { driver_row, .. } => assert_eq!(
            driver_row, 0,
            "on_miss:error must name the lowest-input-index miss"
        ),
        other => panic!("expected CombineMissingMatch; got {other:?}"),
    }
    assert!(
        budget.cumulative_spill_bytes() > 0,
        "the 800-driver scan-phase pile must have spilled to disk, not stayed resident"
    );
}

/// Compile a constant-emit combine body into a `ProgramEvaluator`, so an
/// on_miss:null_fields dispatch emits a row (advancing the finalize poll
/// counter) without consulting the resolver.
pub(super) fn constant_body() -> ProgramEvaluator {
    use cxl::lexer::Span;
    use cxl::parser::Parser;
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::pass::type_check;
    use cxl::typecheck::row::Row;
    let parsed = Parser::parse("emit d_id = 0");
    assert!(
        parsed.errors.is_empty(),
        "parse errors: {:?}",
        parsed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
    );
    let resolved = resolve_program(parsed.ast, &["k1", "k2", "id"], parsed.node_count)
        .unwrap_or_else(|d| panic!("resolve errors: {d:?}"));
    let row = Row::closed(IndexMap::new(), Span::new(0, 0));
    let typed = type_check(resolved, &row).unwrap_or_else(|d| panic!("type errors: {d:?}"));
    ProgramEvaluator::new(Arc::new(typed), false)
}

#[test]
fn deferred_miss_finalize_backstop_aborts_cleanly_on_budget_breach() {
    // The deferred-miss finalize opens a k-way merger per on-miss pile — two
    // at once under First/All — whose open-run residency the strictly-local
    // per-pair gates never reserve, so a fragmented pile can lift it toward the
    // hard limit. This drives the exact driver-heavy-unmatched shape (every
    // driver unmatched, so all route through the finalize dispatch) with the
    // byte-counted abort arm already breached by a co-resident pinned consumer,
    // and asserts the finalize backstop surfaces a clean typed
    // MemoryBudgetExceeded rather than allocating past the ceiling in silence.
    // The pinned charge drives `sum_consumer_usage` past `hard` with no real
    // allocation, so the trigger is host-independent: it does not rely on the
    // process RSS the other arm reads.

    // 1 GiB hard limit sits above any host's test RSS, so the process-memory
    // arm of `check_hard_limit` cannot trip; the registered pinned consumer
    // alone pushes the charged total past the ceiling.
    let hard = 1u64 << 30;
    let budget = arbitrator(hard);
    let pinned = crate::pipeline::memory::ConsumerHandle::new();
    pinned.set_bytes(hard + 1);
    budget
        .register_consumer(
            Arc::new(PinnedConsumer { bytes: hard + 1 }),
            pinned,
            clinker_plan::runtime_error::ConsumerLabel {
                node: "pinned".to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::JoinState,
            },
        )
        .expect("a fresh handle registers");
    assert!(
        budget.sum_consumer_usage() > budget.hard_limit(),
        "test invariant: the pinned consumer must arm the byte-counted abort arm"
    );
    assert!(
        budget.peak_rss().is_none_or(|rss| rss < hard),
        "test invariant: host RSS must stay under the 1 GiB ceiling so only the \
         byte-counted arm can trip the finalize backstop"
    );

    // Every driver is scan-phase unmatched (NULL range key); one more than a
    // full MEMORY_CHECK_INTERVAL of them, so the finalize dispatch reaches its
    // first poll. The build is immaterial — no driver enters a block.
    let interval = crate::pipeline::iejoin::MEMORY_CHECK_INTERVAL;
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
    let driver: Side = (0..(interval as i64 + 1)).map(|i| (None, i)).collect();
    let build: Side = vec![(Some((5, 5)), 100)];
    let (driver_bare, driver_scans) = to_records_scans(&driver, &d_schema);
    let driver_records: Vec<(Record, RecordOrder)> = driver_bare
        .into_iter()
        .enumerate()
        .map(|(i, r)| (r, RecordOrder::from(i as u64)))
        .collect();
    let (build_records, build_scans) = to_records_scans(&build, &b_schema);

    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    // The operator's own handle is unregistered, so only the pinned consumer
    // feeds `sum_consumer_usage`; the trigger stays deterministic.
    let consumer = ConsumerHandle::new();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-finalize-backstop-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;

    let err = execute_block_band(
        BlockBandExec {
            allocation_resources: &test_allocation_resources(),
            name: "finalize_backstop",
            build_qualifier: "b",
            driver_records,
            driver_scans,
            build_records: crate::test_support::with_build_row_ids(build_records),
            build_scans,
            op1: RangeOp::Le,
            op2: Some(RangeOp::Ge),
            residual_eval: None,
            body_eval: Some(constant_body()),
            resolver_mapping: &resolver,
            output_schema: Some(&out_schema),
            match_mode: MatchMode::All,
            on_miss: OnMiss::NullFields,
            max_output_rows: None,
            propagate_ck: &propagate,
            ctx: &ctx,
            budget: &budget,
            consumer: &consumer,
            spill_dir: tmp.path(),
            spill_compress: false,
            strategy: ErrorStrategy::FailFast,
            options: BlockBandOptions::default(),
            driver_input_charge: None,
            build_input_charge: None,
        },
        crate::test_support::test_kernel_pool(),
    )
    .expect_err("the finalize backstop must abort when the ceiling is already breached");

    match err {
        PipelineError::MemoryBudgetExceeded { report } => {
            assert_eq!(
                report.requester,
                Some(clinker_plan::runtime_error::ConsumerLabel {
                    node: "finalize_backstop".to_string(),
                    surface: clinker_plan::runtime_error::MemorySurface::JoinState,
                }),
                "abort must come from the join's deferred-miss finalize backstop"
            );
            assert_eq!(report.limit.bytes(), hard);
        }
        other => {
            panic!("expected MemoryBudgetExceeded from the finalize backstop; got {other:?}")
        }
    }
}

/// Each drain consumes its side's input: every row ends in a buffer the
/// drain charges, on disk, or dropped. So each side's input charge ends
/// when its drain returns, and the deferred-miss finalize's hard-limit
/// check counts the rows once, in the join's own buffers. The two input
/// charges nearly fill the limit and the join's own charge does not fit
/// beside them, so a check that still counted them would refuse with E310.
#[test]
fn each_drain_ends_its_sides_input_charge() {
    let hard = 1u64 << 30;
    let budget = Arc::new(arbitrator(hard));
    budget.read_no_process_memory();
    let consumer = ConsumerHandle::new();
    budget
        .register_node_consumer(
            Arc::new(crate::pipeline::sort_buffer::SortConsumer::new(
                consumer.clone(),
            )),
            consumer.clone(),
            clinker_plan::runtime_error::ConsumerLabel {
                node: "drain_release".to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::JoinState,
            },
        )
        .expect("a fresh handle registers");
    let spare = 64 * 1024;
    let driver_charge = 600 * 1024 * 1024;
    let reserve = |bytes, node| {
        crate::executor::node_buffer::reserve_node_buffer_materialization(bytes, &budget, node)
            .expect("the input charge fits the ledger")
    };
    let driver_input_charge = reserve(driver_charge, "drivers");
    let build_input_charge = reserve(hard - driver_charge - spare, "builds");
    assert_eq!(budget.charged_bytes(), hard - spare);
    assert_eq!(budget.consumer_count(), 3);

    // Every driver is scan-phase unmatched (NULL range key) and dispatched
    // through the finalize, one more than a full check interval of them,
    // so the finalize polls the hard limit; the pile they wait in is
    // charged to the join and is larger than the spare room.
    let interval = crate::pipeline::iejoin::MEMORY_CHECK_INTERVAL;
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
    let driver: Side = (0..(interval as i64 + 1)).map(|i| (None, i)).collect();
    let build: Side = vec![(Some((5, 5)), 100)];
    let (driver_bare, driver_scans) = to_records_scans(&driver, &d_schema);
    let driver_records: Vec<(Record, RecordOrder)> = driver_bare
        .into_iter()
        .enumerate()
        .map(|(i, r)| (r, RecordOrder::from(i as u64)))
        .collect();
    let (build_records, build_scans) = to_records_scans(&build, &b_schema);
    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-drain-release-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;

    let out = execute_block_band(
        BlockBandExec {
            allocation_resources: &test_allocation_resources(),
            name: "drain_release",
            build_qualifier: "b",
            driver_records,
            driver_scans,
            build_records: crate::test_support::with_build_row_ids(build_records),
            build_scans,
            op1: RangeOp::Le,
            op2: Some(RangeOp::Ge),
            residual_eval: None,
            body_eval: Some(constant_body()),
            resolver_mapping: &resolver,
            output_schema: Some(&out_schema),
            match_mode: MatchMode::All,
            on_miss: OnMiss::NullFields,
            max_output_rows: None,
            propagate_ck: &propagate,
            ctx: &ctx,
            budget: &budget,
            consumer: &consumer,
            spill_dir: tmp.path(),
            spill_compress: false,
            strategy: ErrorStrategy::FailFast,
            options: BlockBandOptions::default(),
            driver_input_charge: Some(driver_input_charge),
            build_input_charge: Some(build_input_charge),
        },
        crate::test_support::test_kernel_pool(),
    )
    .expect("the finalize's check counts each row once and finds room");
    assert_eq!(
        out.row_count,
        interval as u64 + 1,
        "one row per missed driver"
    );
    assert!(
        consumer.peak_bytes() > spare,
        "the join's own charge ({}) must not fit beside both input charges",
        consumer.peak_bytes()
    );
    assert_eq!(
        budget.consumer_count(),
        1,
        "both input charges' consumers are unregistered; only the join's remains"
    );
    assert_eq!(budget.charged_bytes(), consumer.bytes());
    drop(out);
}

/// Each side's input charge ends when that side's drain returns, checked
/// side by side: in each run one side's charge nearly fills the limit
/// and the other's is tiny, so a charge that outlived its drain would
/// leave no room for the join's own charge at the deferred-miss
/// finalize's check, which would refuse with E310. Both runs complete.
#[test]
fn a_side_whose_charge_outlives_its_drain_is_refused_at_the_finalize() {
    let hard = 1u64 << 30;
    let spare = 64 * 1024;
    let tiny = 64 * 1024;
    for (driver_charge, build_charge) in [(hard - spare - tiny, tiny), (tiny, hard - spare - tiny)]
    {
        let budget = Arc::new(arbitrator(hard));
        budget.read_no_process_memory();
        let consumer = ConsumerHandle::new();
        budget
            .register_node_consumer(
                Arc::new(crate::pipeline::sort_buffer::SortConsumer::new(
                    consumer.clone(),
                )),
                consumer.clone(),
                clinker_plan::runtime_error::ConsumerLabel {
                    node: "drain_release".to_string(),
                    surface: clinker_plan::runtime_error::MemorySurface::JoinState,
                },
            )
            .expect("a fresh handle registers");
        let reserve = |bytes, node| {
            crate::executor::node_buffer::reserve_node_buffer_materialization(bytes, &budget, node)
                .expect("the input charge fits the ledger")
        };
        let driver_input_charge = reserve(driver_charge, "drivers");
        let build_input_charge = reserve(build_charge, "builds");
        assert_eq!(budget.charged_bytes(), hard - spare);

        // Every driver is scan-phase unmatched (NULL range key) and
        // dispatched through the finalize, one more than a full check
        // interval of them, so the finalize polls the hard limit; the pile
        // they wait in is charged to the join and is larger than the spare
        // room beside either input's charge.
        let interval = crate::pipeline::iejoin::MEMORY_CHECK_INTERVAL;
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
        let driver: Side = (0..(interval as i64 + 1)).map(|i| (None, i)).collect();
        let build: Side = vec![(Some((5, 5)), 100)];
        let (driver_bare, driver_scans) = to_records_scans(&driver, &d_schema);
        let driver_records: Vec<(Record, RecordOrder)> = driver_bare
            .into_iter()
            .enumerate()
            .map(|(i, r)| (r, RecordOrder::from(i as u64)))
            .collect();
        let (build_records, build_scans) = to_records_scans(&build, &b_schema);
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        let resolver = empty_resolver();
        let tmp = tempfile::Builder::new()
            .prefix("iejoin-drain-release-per-side-")
            .tempdir()
            .expect("temp dir");
        let propagate = PropagateCkSpec::Driver;

        let out = execute_block_band(
            BlockBandExec {
                allocation_resources: &test_allocation_resources(),
                name: "drain_release",
                build_qualifier: "b",
                driver_records,
                driver_scans,
                build_records: crate::test_support::with_build_row_ids(build_records),
                build_scans,
                op1: RangeOp::Le,
                op2: Some(RangeOp::Ge),
                residual_eval: None,
                body_eval: Some(constant_body()),
                resolver_mapping: &resolver,
                output_schema: Some(&out_schema),
                match_mode: MatchMode::All,
                on_miss: OnMiss::NullFields,
                max_output_rows: None,
                propagate_ck: &propagate,
                ctx: &ctx,
                budget: &budget,
                consumer: &consumer,
                spill_dir: tmp.path(),
                spill_compress: false,
                strategy: ErrorStrategy::FailFast,
                options: BlockBandOptions::default(),
                driver_input_charge: Some(driver_input_charge),
                build_input_charge: Some(build_input_charge),
            },
            crate::test_support::test_kernel_pool(),
        )
        .unwrap_or_else(|err| {
            panic!(
                "with the driver's input charged {driver_charge} and the build's \
                 {build_charge}, the finalize's check must count each row once and \
                 find room: {err:?}"
            )
        });
        assert_eq!(
            out.row_count,
            interval as u64 + 1,
            "one row per missed driver"
        );
        assert!(
            consumer.peak_bytes() > spare,
            "the join's own charge ({}) must not fit beside the larger input charge",
            consumer.peak_bytes()
        );
        assert_eq!(
            budget.consumer_count(),
            1,
            "both input charges' consumers are unregistered; only the join's remains"
        );
        assert_eq!(budget.charged_bytes(), consumer.bytes());
        drop(out);
    }
}

#[test]
fn all_unmatched_collect_streams_scan_phase_identically_across_budgets() {
    // Every driver is scan-phase unmatched; under Collect each emits one
    // empty-array row streamed back from the scan-phase buffer. The emitted
    // rows must be identical whether that pile stayed resident (roomy budget)
    // or spilled and round-tripped through the k-way merge (tight budget) —
    // the determinism-across-budgets contract, now covering the bounded
    // scan-phase path.
    let driver: Side = (0..600i64).map(|i| (None, i)).collect();
    let build: Side = vec![(Some((5, 5)), 100)];
    let make_cfg = |hard: u64| RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::Collect,
        on_miss: OnMiss::Skip,
        block_target: 256,
        hard_limit: hard,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: None,
    };
    let tight_budget = arbitrator(32 * 1024);
    let tight = ordered_collect(
        &run_block_on(&driver, &build, &make_cfg(32 * 1024), &tight_budget)
            .expect("tight collect run"),
    );
    let roomy =
        ordered_collect(&run_block(&driver, &build, &make_cfg(1 << 30)).expect("roomy run"));
    assert_eq!(
        tight, roomy,
        "Collect scan-phase output changed between spilled and resident budgets"
    );
    assert_eq!(
        tight.len(),
        600,
        "every unmatched driver emits exactly one collect row"
    );
    assert!(
        tight.iter().all(|(_, arr)| arr.is_empty()),
        "an unmatched driver collects an empty build array"
    );
    assert!(
        tight_budget.cumulative_spill_bytes() > 0,
        "the tight budget must spill the scan-phase pile"
    );
}

#[test]
fn mixed_scan_and_inblock_misses_dispatch_in_global_index_order() {
    // Interleave scan-phase misses (NULL keys) with in-block misses
    // (orderable keys that match nothing) so the deferred dispatch must merge
    // the two piles. on_miss:error must name the globally lowest-input-index
    // miss regardless of which pile holds it, identically across block
    // layouts. Index 0 is a scan-phase (NULL) miss, so it wins the merge.
    let mut driver: Side = (0..12i64).map(|i| (Some((10 * i, 10 * i)), i)).collect();
    driver[0] = (None, 0); // scan-phase miss at the lowest index
    driver[5] = (Some((100_000, 100_000)), 5); // in-block miss
    driver[9] = (None, 9); // scan-phase miss at a higher index
    let build: Side = vec![(Some((0, 500)), 100), (Some((0, 300)), 101)];
    for (target, resident) in [(1usize << 20, None), (1usize, Some(0u64))] {
        let cfg = RunCfg {
            op1: RangeOp::Ge,
            op2: Some(RangeOp::Lt),
            match_mode: MatchMode::All,
            on_miss: OnMiss::Error,
            block_target: target,
            hard_limit: 1 << 30,
            max_spill_bytes: None,
            sort_spill: None,
            resident_budget: resident,
        };
        let err = run_block(&driver, &build, &cfg)
            .expect_err("a zero-match driver must error under on_miss:error");
        match err {
            PipelineError::CombineMissingMatch { driver_row, .. } => assert_eq!(
                driver_row, 0,
                "the merged dispatch must name the globally lowest-input-index miss \
                 (the scan-phase miss at index 0), not the lowest in-block miss"
            ),
            other => panic!("expected CombineMissingMatch; got {other:?}"),
        }
    }
}

#[test]
fn all_inblock_miss_driver_heavy_spills_under_tight_budget() {
    // The pathological all-in-block-miss shape: every driver carries an
    // orderable range key that falls outside every build range, so each enters
    // a block (it is not scan-phase unmatched) but matches nothing and routes
    // to the DEFERRED in-block on-miss pile. Under on_miss:error that whole
    // pile drains into its spillable buffer, spills its runs, then streams back
    // through the two-way merge and errors on the lowest input index. The old
    // code held this pile in a resident O(N) Vec until dispatch; the buffer
    // bounds it to disk instead. Here the scan-phase pile and the output buffer
    // are both empty, so the in-block pile IS the entire deferred-miss
    // residency — the structure that must not stay resident. (The valid-key
    // drivers also form spilled driver blocks under this budget, so the
    // cumulative spill is not attributed to the in-block buffer alone; the
    // isolating facts are that the run reaches the merge and errors on index 0,
    // and that a 900-driver deferred pile completes under a sub-100 KiB working
    // budget without a resident Vec.)
    let driver: Side = (0..900i64)
        .map(|i| (Some((1_000 + i, 1_000 + i)), i))
        .collect();
    let build: Side = vec![(Some((5, 5)), 100), (Some((6, 4)), 101)];
    let cfg = RunCfg {
        op1: RangeOp::Le,
        op2: Some(RangeOp::Ge),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Error,
        // Small blocks, all spilled, so the driver-load gate stays well under
        // the hard limit while the in-block buffer overflows its 16 KiB-floored
        // threshold and spills its runs.
        block_target: 256,
        hard_limit: 128 * 1024,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: Some(0),
    };
    let budget = arbitrator(cfg.hard_limit);
    let err = run_block_on(&driver, &build, &cfg, &budget)
        .expect_err("an all-in-block-miss input under on_miss:error must error");
    match err {
        PipelineError::CombineMissingMatch { driver_row, .. } => assert_eq!(
            driver_row, 0,
            "on_miss:error must name the lowest-input-index in-block miss"
        ),
        other => panic!("expected CombineMissingMatch; got {other:?}"),
    }
    assert!(
        budget.cumulative_spill_bytes() > 0,
        "the 900-driver deferred pile must have reached disk, not stayed resident"
    );
}

/// Compile a constant-marker combine body (`emit m = 1`) so an
/// on_miss:null_fields dispatch emits one row per unmatched driver while the
/// driver's own columns pass through `widen_record_to_schema` — letting a
/// test read each miss row's driver `id` back in emitted order.
fn marker_body() -> ProgramEvaluator {
    use cxl::lexer::Span;
    use cxl::parser::Parser;
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::pass::type_check;
    use cxl::typecheck::row::Row;
    let parsed = Parser::parse("emit m = 1");
    assert!(
        parsed.errors.is_empty(),
        "parse errors: {:?}",
        parsed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
    );
    let resolved = resolve_program(parsed.ast, &["k1", "k2", "id"], parsed.node_count)
        .unwrap_or_else(|d| panic!("resolve errors: {d:?}"));
    let row = Row::closed(IndexMap::new(), Span::new(0, 0));
    let typed = type_check(resolved, &row).unwrap_or_else(|d| panic!("type errors: {d:?}"));
    ProgramEvaluator::new(Arc::new(typed), false)
}

/// Drive an all-unmatched null_fields shape and return the emitted rows plus
/// the arbitrator's cumulative spill. `sort_spill` fragments every sort buffer
/// (both on-miss piles and the output) into runs; a tiny value fans each pile
/// past the merge fan-in so the finalize mergers must fold down.
fn run_null_fields_frag(
    driver: &Side,
    build: &Side,
    out_schema: &SharedStorage<Schema>,
    sort_spill: Option<usize>,
    hard_limit: u64,
) -> (Vec<Record>, u64) {
    let d_schema = driver_schema();
    let b_schema = build_schema();
    let (driver_bare, driver_scans) = to_records_scans(driver, &d_schema);
    let driver_records: Vec<(Record, RecordOrder)> = driver_bare
        .into_iter()
        .enumerate()
        .map(|(i, r)| (r, RecordOrder::from(i as u64)))
        .collect();
    let (build_records, build_scans) = to_records_scans(build, &b_schema);

    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    let consumer = ConsumerHandle::new();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-cascade-frag-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;
    let budget = arbitrator(hard_limit);

    let out = execute_block_band(
        BlockBandExec {
            allocation_resources: &test_allocation_resources(),
            name: "cascade_frag",
            build_qualifier: "b",
            driver_records,
            driver_scans,
            build_records: crate::test_support::with_build_row_ids(build_records),
            build_scans,
            op1: RangeOp::Le,
            op2: Some(RangeOp::Ge),
            residual_eval: None,
            body_eval: Some(marker_body()),
            resolver_mapping: &resolver,
            output_schema: Some(out_schema),
            match_mode: MatchMode::All,
            on_miss: OnMiss::NullFields,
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
                block_target_override: Some(256),
                sort_spill_override: sort_spill,
                resident_budget_override: None,
            },
        },
        crate::test_support::test_kernel_pool(),
    )
    .expect("an all-unmatched null_fields shape must complete within budget");
    assert!(
        out.output_eval_failures.is_empty(),
        "the constant-marker body never defers an eval failure"
    );
    let rows: Vec<Record> = drain_sorted(out.sorted)
        .expect("drain the completed output")
        .into_iter()
        .map(|(r, _)| r)
        .collect();
    (rows, budget.cumulative_spill_bytes())
}

#[test]
fn driver_heavy_both_piles_fragment_and_complete_via_cascade() {
    // The driver-heavy-unmatched payoff for the bounded-k finalize merge
    // (#868). Even-index drivers carry a NULL range key (the scan-phase pile);
    // odd-index drivers carry an orderable key outside every build range (the
    // in-block pile). Under match:all + on_miss:null_fields BOTH piles fill,
    // and at finalize the two convert to k-way mergers streamed in one
    // interleaved driver-index order. A 64-byte sort threshold fans each pile
    // into hundreds of spilled runs — far past the merge fan-in
    // (`MERGE_FAN_IN` = 64) — so opening every run at once (the pre-cascade
    // behavior) would exhaust file descriptors or overshoot memory. The cascade
    // folds each pile down to the fan-in before streaming, so the run
    // COMPLETES; its output must be byte-identical to the same run under a
    // roomy, non-spilling budget — the determinism-across-budgets contract,
    // here across the fold-down.
    const N: i64 = 600;
    let driver: Side = (0..N)
        .map(|i| {
            if i % 2 == 0 {
                (None, i) // scan-phase pile: NULL range key, never enters a block
            } else {
                // in-block pile: orderable, but out of every build range
                (Some((1_000_000 + i, 1_000_000 + i)), i)
            }
        })
        .collect();
    // Build ranges every orderable driver misses on the primary axis (Le:
    // driver k1 ≤ 5 is false for the million-scale keys). No driver matches, so
    // all N route through the deferred on-miss finalize.
    let build: Side = vec![(Some((5, 5)), 100), (Some((6, 4)), 101)];
    assert!(
        oracle_pairs(&driver, &build, TOp::Le, Some(TOp::Ge)).is_empty(),
        "the fixture must be all-unmatched so every driver reaches the finalize dispatch"
    );
    // Driver columns pass through `widen_record_to_schema`, so keep `id` in the
    // output schema to read each miss row's driver identity back; `m` carries
    // the constant marker the null_fields body stamps.
    let out_schema = SharedStorage::from_arc(Arc::new(Schema::new(vec![
        "k1".into(),
        "k2".into(),
        "id".into(),
        "m".into(),
    ])));

    // Reference: a roomy budget with no spill override keeps every pile
    // resident.
    let (resident_rows, resident_spill) =
        run_null_fields_frag(&driver, &build, &out_schema, None, 1 << 30);
    // Fragmented: the tiny threshold spills each pile into hundreds of runs
    // under the same roomy hard limit, so completion is the cascade fold-down's
    // doing, not a looser budget.
    let (frag_rows, frag_spill) =
        run_null_fields_frag(&driver, &build, &out_schema, Some(64), 1 << 30);

    assert_eq!(resident_spill, 0, "the roomy reference must not spill");
    assert!(
        frag_spill > 0,
        "the fragmented run must spill both piles and the output to disk"
    );

    let ids = |rows: &[Record]| -> Vec<i64> {
        rows.iter()
            .map(|r| {
                assert_eq!(
                    int(r.get("m")),
                    1,
                    "every emitted row must be a null_fields miss row"
                );
                int(r.get("id"))
            })
            .collect()
    };
    let resident_ids = ids(&resident_rows);
    let frag_ids = ids(&frag_rows);
    assert_eq!(
        resident_ids.len(),
        N as usize,
        "match:all null_fields emits exactly one row per unmatched driver"
    );
    assert_eq!(
        resident_ids,
        (0..N).collect::<Vec<_>>(),
        "misses must emit in ascending driver-input-index order"
    );
    assert_eq!(
        resident_ids, frag_ids,
        "the fold-down through the bounded-k cascade must not change the emitted \
         order or drop / duplicate any miss row"
    );
}

// ── deferred reservation is phase-split, not a naive per-buffer sum ───────

#[test]
fn fully_matching_run_reserves_one_cap_not_two_for_the_empty_inblock_pile() {
    // Every driver matches, so the in-block zero-match pile stays empty for the
    // whole run. Under a First / All run with a non-skip on_miss the pile COULD
    // fill, but this workload never routes to it, so the per-pair gate must
    // reserve only the output sort's cap — the pile's live bytes are zero — not
    // a second cap for a pile that never grows. The budget is sized into the
    // band where one reserved cap fits and two do not, so the earlier
    // unconditional two-cap reservation would abort a run that genuinely fits:
    // the regression this guards.
    let d_schema = driver_schema();
    let b_schema = build_schema();
    // A small build side every driver clears on both axes: build k1 = 0 (Ge
    // passes for any non-negative driver k1) and k2 huge (Lt passes for any
    // in-range driver k2). A large driver side makes the resident block and the
    // two-conjunct kernel aux the dominant working-set terms.
    let driver: Side = (0..600i64).map(|i| (Some((i + 1, i + 1)), i)).collect();
    let build: Side = (0..3i64)
        .map(|j| (Some((0, 1_000_000_000)), 100 + j))
        .collect();
    let op2 = Some(RangeOp::Lt);

    // The exact per-pair working set the single-block layout presents at its
    // binding (post-kernel) gate: both sides in one resident block, the
    // hoisted driver key column and `DriverRef` slice, the build-side vectors,
    // the two-conjunct kernel aux, and the materialized pair-index vector for
    // the one surviving pair (every driver-build combination matches). A
    // resident block is borrowed (no scratch) and All holds no candidates, so
    // these are the whole measured working set the gate sees.
    let (driver_records, _) = to_records_scans(&driver, &d_schema);
    let (build_records, _) = to_records_scans(&build, &b_schema);
    let baseline_blocks: u64 = driver_records
        .iter()
        .map(|r| pair_bytes(r, &driver_payload_probe()) as u64)
        .sum::<u64>()
        + build_records
            .iter()
            .map(|r| pair_bytes(r, &build_payload_probe()) as u64)
            .sum::<u64>();
    let driver_vecs = (driver.len() * driver_slot_bytes(range_key_width(op2))) as u64;
    let build_vecs = (build.len()
        * (range_key_width(op2)
            + std::mem::size_of::<u64>()
            + std::mem::size_of::<RecordOrder>()
            + std::mem::size_of::<&Record>())) as u64;
    let aux = iejoin_numeric_state_bytes(driver.len(), build.len()) as u64;
    let pairs_bytes = (driver.len() * build.len() * std::mem::size_of::<(usize, usize)>()) as u64;
    let peak = baseline_blocks + driver_vecs + build_vecs + aux + pairs_bytes;

    // Land the budget in the (hard - 2cap, hard - cap] band: hard = 1.4 * peak
    // puts peak at ~0.71 * hard, and cap = soft / 4 = 0.2 * hard, so peak fits
    // with one reserved cap but not two.
    let hard = peak * 14 / 10;
    let budget = arbitrator(hard);
    let cap = sort_spill_threshold_bytes(&budget) as u64;
    assert!(
        peak + cap <= budget.hard_limit() && budget.hard_limit() < peak + 2 * cap,
        "test must sit in the one-cap-fits / two-caps-abort band: \
         peak={peak} cap={cap} hard={}",
        budget.hard_limit()
    );

    let cfg = |on_miss| RunCfg {
        op1: RangeOp::Ge,
        op2,
        match_mode: MatchMode::All,
        on_miss,
        // One block per side (the layout the peak was computed for); the sort
        // buffers spill on the real threshold, so the output axis stays bounded
        // while the resident blocks anchor the working set.
        block_target: 1 << 30,
        hard_limit: hard,
        max_spill_bytes: None,
        sort_spill: None,
        resident_budget: Some(1 << 30),
    };

    // Skip reserves one cap before and after the phase split, so it completes
    // and fixes the expected matched output.
    let skip = all_pairs(&run_block(&driver, &build, &cfg(OnMiss::Skip)).expect("skip run"));
    // Error over a fully-matching input dispatches no miss, so it must also
    // complete — but only when the per-pair gate reserves one cap, not two.
    let error = all_pairs(
        &run_block(&driver, &build, &cfg(OnMiss::Error))
            .expect("a fully-matching Error run must not be aborted by the in-block reservation"),
    );
    assert_eq!(error, oracle_pairs(&driver, &build, TOp::Ge, Some(TOp::Lt)));
    assert_eq!(
        skip, error,
        "a fully-matching run's output must not depend on on_miss"
    );
    assert!(!error.is_empty(), "the fixture must produce matches");
}

#[test]
fn fully_matching_spilled_driver_block_reserves_bounded_finalize_term_not_two_caps() {
    // The DRIVER-LOAD gate's over-reservation: it reserved the output cap PLUS
    // the in-block pile's FULL cap for every First / All + non-skip on_miss
    // run, even one that never routes a driver to that pile. This fixture is
    // exactly that shape — every driver matches, so the pile stays empty the
    // whole run — AND the driver blocks SPILL (a large resident build claims
    // the entire resident budget), so `driver_held` carries each block's
    // scratch and the gate's driver-side term is substantial. The budget sits
    // in the band where the resident baseline plus a spilled driver block plus
    // ONE output cap fits under hard, but a SECOND full cap for the empty pile
    // does not. The pile takes no pushes during the inner loop and, at
    // finalize, clones only this block's own drivers, so the correct finalize
    // term is bounded by the block footprint — not a whole cap — and a
    // fully-matching block's term collapses toward zero. The old two-cap
    // reservation aborted this run at the driver-load gate; the bounded term
    // admits it.
    let d_schema = driver_schema();
    let b_schema = build_schema();
    // Every driver clears the single matching build on the primary axis
    // (`Ge`, single-conjunct PWMJ): driver k1 = 0 ≥ build k1 = 0. The build is
    // dominated by high-key fillers whose block-pairs prune away (0 ≥ 1e9 is
    // false), so they inflate the resident baseline without adding surviving
    // pairs — which keeps the per-pair working set small so the DRIVER-LOAD
    // gate, not a per-pair gate, is the binding reservation.
    let driver: Side = (0..200i64).map(|i| (Some((0, 0)), i)).collect();
    let mut build: Side = vec![(Some((0, 0)), 900_000)];
    build.extend((0..800i64).map(|j| (Some((1_000_000_000, 0)), j)));
    let op2: Option<RangeOp> = None;

    let (driver_records, _) = to_records_scans(&driver, &d_schema);
    let (build_records, _) = to_records_scans(&build, &b_schema);

    // The whole resident build side is the baseline: the resident budget is
    // set to exactly its bytes, so every build block stays resident and every
    // driver block spills (the build drains first and claims the budget).
    let baseline: u64 = build_records
        .iter()
        .map(|r| pair_bytes(r, &build_payload_probe()) as u64)
        .sum();

    // One full spilled driver block's footprint at the gate: its record
    // scratch (`resident_bytes`, charged into `driver_held` on load) plus its
    // hoisted key column and `DriverRef` slice. `block_target` is set so a full
    // block holds exactly `RECORDS_PER_BLOCK` records, matching the slicer's
    // fill rule (emit once cumulative bytes reach the target).
    const RECORDS_PER_BLOCK: u64 = 12;
    let r_d = pair_bytes(&driver_records[0], &driver_payload_probe()) as u64;
    let block_target = (RECORDS_PER_BLOCK * r_d) as usize;
    let block_bytes = RECORDS_PER_BLOCK * r_d;
    let driver_vecs = RECORDS_PER_BLOCK * driver_slot_bytes(range_key_width(op2)) as u64;
    let driver_held = block_bytes + driver_vecs;
    // `s` is the co-resident input footprint the gate measures for a full,
    // spilled driver block: the resident baseline plus that block's held bytes.
    let s = baseline + driver_held;

    // Land hard in the band where `s + one output cap + the bounded finalize
    // term (≈ one block)` fits but `s + two caps` does not. hard = s·10/7
    // (~1.43·s) puts s at ~0.70·hard and cap = soft/4 = 0.2·hard, so the second
    // cap overshoots while one cap plus a block-sized term fits.
    let hard = s * 10 / 7;
    let budget = arbitrator(hard);
    let cap = sort_spill_threshold_bytes(&budget) as u64;
    // The tightened finalize term for a fully-matching (empty-pile) block: its
    // pile is empty, so it collapses to the block footprint, capped at the
    // pile's spill cap.
    let inblock_term = cap.min(block_bytes);
    assert!(
        block_bytes < cap,
        "the block footprint must sit below the pile cap so the finalize term \
         is a fraction of a cap: block_bytes={block_bytes} cap={cap}"
    );
    assert!(
        s + cap + inblock_term <= budget.hard_limit(),
        "the tightened driver-load reservation (one output cap + bounded \
         finalize term) must fit: s={s} cap={cap} term={inblock_term} hard={}",
        budget.hard_limit()
    );
    assert!(
        budget.hard_limit() < s + 2 * cap,
        "the old two-cap driver-load reservation must NOT fit — this is the \
         over-reservation the fix removes: s={s} cap={cap} hard={}",
        budget.hard_limit()
    );

    let cfg = |on_miss| RunCfg {
        op1: RangeOp::Ge,
        op2,
        match_mode: MatchMode::All,
        on_miss,
        block_target,
        hard_limit: hard,
        max_spill_bytes: None,
        // Keep the drain buffers in memory so each side slices cleanly into
        // blocks; the driver blocks then spill because the resident budget is
        // fully claimed by the build side.
        sort_spill: Some(1 << 30),
        resident_budget: Some(baseline),
    };

    // Skip never routes a driver to the in-block pile, so it reserves no pile
    // term at the driver-load gate under either the old or the new code — it
    // completes and fixes the expected fully-matching output.
    let skip = all_pairs(&run_block(&driver, &build, &cfg(OnMiss::Skip)).expect("skip run"));
    // Error CAN route to the in-block pile, so the old gate reserved a second
    // full cap for it up front and aborted this run at the driver-load gate.
    // With the bounded finalize term it completes — the pile stays empty
    // because every driver matches.
    let error = all_pairs(&run_block(&driver, &build, &cfg(OnMiss::Error)).expect(
        "a fully-matching Error run over a spilled driver block must not be \
             aborted by an over-reserved in-block pile cap",
    ));
    assert_eq!(error, oracle_pairs(&driver, &build, TOp::Ge, None));
    assert_eq!(
        skip, error,
        "a fully-matching run's output must not depend on on_miss"
    );
    assert!(!error.is_empty(), "the fixture must produce matches");
}

// ── Equi+range block-band coverage ──────────────────────────────────────
//
// Equality is an additional prune axis on the same block-band path. These
// tests construct scans with an explicit equality group per record: matched
// records carry `eq = group.to_le_bytes()` (the canonical re-verify token)
// and `eq_hash = hash_of(group)` (the block-pair prune key), so a test can
// force two distinct groups into one hash to exercise the collision recheck.

/// One equi-side record: the range key (`None` models a NULL / non-orderable
/// key routed to on_miss), the readback id, and the equality group.
#[derive(Clone)]
struct EqRec {
    key: Option<(i64, i64)>,
    id: i64,
    group: i64,
}

fn eqrec(k1: i64, k2: i64, id: i64, group: i64) -> EqRec {
    EqRec {
        key: Some((k1, k2)),
        id,
        group,
    }
}

/// Canonical equality bytes for a group: distinct groups map to distinct
/// bytes, so equal groups re-verify equal. The production-faithful default.
fn group_eq_bytes(group: i64) -> Vec<u8> {
    group.to_le_bytes().to_vec()
}

/// Build `(records, scans)` for one equi side. Matched records carry
/// `eq_hash = hash_of(group)` (the block-pair prune key) and `eq =
/// eq_of(group)` (the canonical re-verify bytes) — separate closures so a
/// test can force distinct groups into one hash (collision) or make the
/// re-verify bytes wide (accounting) independently.
fn to_records_scans_equi(
    side: &[EqRec],
    schema: &SharedStorage<Schema>,
    hash_of: &impl Fn(i64) -> u64,
    eq_of: &impl Fn(i64) -> Vec<u8>,
) -> (Vec<Record>, Vec<RecordScan>) {
    let records = side
        .iter()
        .map(|r| {
            let (k1, k2) = r.key.unwrap_or((0, 0));
            make_rec(schema, k1, k2, r.id)
        })
        .collect();
    let scans = side
        .iter()
        .map(|r| match r.key {
            Some((k1, k2)) => RecordScan::Matched {
                eq_hash: hash_of(r.group),
                eq: eq_of(r.group),
                range_key: (k1 as i128, k2 as i128),
            },
            None => RecordScan::Unmatched,
        })
        .collect();
    (records, scans)
}

/// Drive the block-band path over equi-keyed inputs against a caller-owned
/// arbitrator, so a test can inspect its spill accounting. Mirrors
/// [`run_block_on`] but constructs equality-carrying scans.
fn run_block_equi_on(
    driver: &[EqRec],
    build: &[EqRec],
    cfg: &RunCfg,
    hash_of: &impl Fn(i64) -> u64,
    eq_of: &impl Fn(i64) -> Vec<u8>,
    budget: &MemoryArbitrator,
) -> Result<Vec<Record>, PipelineError> {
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
    let (driver_records_bare, driver_scans) =
        to_records_scans_equi(driver, &d_schema, hash_of, eq_of);
    let driver_records: Vec<(Record, RecordOrder)> = driver_records_bare
        .into_iter()
        .enumerate()
        .map(|(i, r)| (r, RecordOrder::from(i as u64)))
        .collect();
    let (build_records, build_scans) = to_records_scans_equi(build, &b_schema, hash_of, eq_of);

    let stable = StableEvalContext::test_default();
    let ctx = EvalContext::test_default_borrowed(&stable);
    let resolver = empty_resolver();
    let consumer = ConsumerHandle::new();
    let tmp = tempfile::Builder::new()
        .prefix("iejoin-equi-test-")
        .tempdir()
        .expect("temp dir");
    let propagate = PropagateCkSpec::Driver;

    let out = execute_block_band(
        BlockBandExec {
            allocation_resources: &test_allocation_resources(),
            name: "equi_test",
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
    Ok(drain_sorted(out.sorted)?
        .into_iter()
        .map(|(r, _)| r)
        .collect())
}

/// Drive the block-band path over equi-keyed inputs, building the arbitrator
/// from `cfg`.
fn run_block_equi(
    driver: &[EqRec],
    build: &[EqRec],
    cfg: &RunCfg,
    hash_of: &impl Fn(i64) -> u64,
    eq_of: &impl Fn(i64) -> Vec<u8>,
) -> Result<Vec<Record>, PipelineError> {
    let budget = arbitrator(cfg.hard_limit);
    if let Some(cap) = cfg.max_spill_bytes {
        budget.set_max_spill_bytes(cap).unwrap();
    }
    run_block_equi_on(driver, build, cfg, hash_of, eq_of, &budget)
}

/// Nested-loop oracle over equi-keyed sides: `(driver_id, build_id)` for
/// every pair with the SAME group AND the range predicate holding. Same-group
/// is the canonical equality the block-band re-verifies after the hash prune.
fn equi_oracle_pairs(
    driver: &[EqRec],
    build: &[EqRec],
    op1: TOp,
    op2: Option<TOp>,
) -> HashSet<(i64, i64)> {
    let mut out = HashSet::new();
    for d in driver {
        let Some((dk1, dk2)) = d.key else { continue };
        for b in build {
            let Some((bk1, bk2)) = b.key else { continue };
            let m1 = op1.apply(dk1, bk1);
            let m2 = op2.is_none_or(|o2| o2.apply(dk2, bk2));
            if d.group == b.group && m1 && m2 {
                out.insert((d.id, b.id));
            }
        }
    }
    out
}

fn equi_cfg(op1: TOp, op2: Option<TOp>, block_target: usize, spilling: bool) -> RunCfg {
    RunCfg {
        op1: op1.to_range(),
        op2: op2.map(TOp::to_range),
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        // A tiny sort threshold forces the drain-spill → k-way-merge path and
        // `Some(0)` spills every completed block, so the spilling variant
        // exercises disk round-trips under a roomy hard limit.
        sort_spill: if spilling { Some(64) } else { None },
        resident_budget: if spilling { Some(0) } else { None },
    }
}

#[test]
fn equi_range_multigroup_matches_oracle_across_operators_and_budgets() {
    // Multi-group inputs whose ranges overlap ACROSS groups, so a join that
    // ignored equality would over-match. The block-band must emit only
    // within-group pairs that also satisfy the range, for every op1/op2
    // combination and with NULL and duplicate rows present. Each op-pair runs
    // resident (roomy) and spilling (tiny blocks + forced spill); both must
    // equal the nested-loop oracle, and the ordered output must be identical
    // across the two budgets (determinism independent of block layout).
    let driver: Vec<EqRec> = vec![
        eqrec(1, 5, 10, 0),
        eqrec(3, 2, 11, 1),
        eqrec(3, 8, 12, 0),
        eqrec(7, 1, 13, 1),
        eqrec(4, 4, 14, 2),
        EqRec {
            key: None,
            id: 15,
            group: 0,
        },
        eqrec(3, 2, 16, 1),
        eqrec(6, 6, 17, 2),
    ];
    let build: Vec<EqRec> = vec![
        eqrec(2, 6, 20, 0),
        eqrec(3, 2, 21, 1),
        eqrec(5, 9, 22, 0),
        eqrec(3, 8, 23, 2),
        eqrec(4, 4, 24, 2),
        eqrec(1, 1, 25, 1),
        EqRec {
            key: None,
            id: 26,
            group: 2,
        },
        eqrec(3, 8, 27, 1),
    ];
    // Distinct groups get distinct hashes: the production no-collision case.
    let identity = |g: i64| g as u64;
    for &op1 in &OPS {
        for op2 in [
            None,
            Some(TOp::Lt),
            Some(TOp::Le),
            Some(TOp::Gt),
            Some(TOp::Ge),
        ] {
            let oracle = equi_oracle_pairs(&driver, &build, op1, op2);
            let roomy = run_block_equi(
                &driver,
                &build,
                &equi_cfg(op1, op2, 1 << 20, false),
                &identity,
                &group_eq_bytes,
            )
            .expect("roomy equi run");
            assert_eq!(
                all_pairs(&roomy),
                oracle,
                "op1={op1:?} op2={op2:?}: roomy result must equal the within-group oracle"
            );
            let tight = run_block_equi(
                &driver,
                &build,
                &equi_cfg(op1, op2, 48, true),
                &identity,
                &group_eq_bytes,
            )
            .expect("spilling equi run");
            assert_eq!(
                all_pairs(&tight),
                oracle,
                "op1={op1:?} op2={op2:?}: spilling result must equal the within-group oracle"
            );
            assert_eq!(
                ordered_pairs(&tight),
                ordered_pairs(&roomy),
                "op1={op1:?} op2={op2:?}: output must be byte-identical across budgets"
            );
        }
    }
}

#[test]
fn equi_range_hot_key_completes_spilling_within_budget() {
    // A single hot equality value whose group far exceeds a tight budget must
    // COMPLETE by spilling through the block-band — the headline skew
    // guarantee — instead of aborting the way the old resident hash-partition
    // path would. The hot group is sliced into many same-hash blocks the
    // scheduler pairs one bounded pair at a time (degrading to a pure-range
    // band join over its own blocks), plus a couple of cold groups to prove
    // grouping still holds.
    let mut driver: Vec<EqRec> = Vec::new();
    let mut build: Vec<EqRec> = Vec::new();
    // Hot group 0: 80 records per side, a band on the primary axis.
    for i in 0..80i64 {
        driver.push(eqrec(i, 0, 1000 + i, 0));
        build.push(eqrec(i, 0, 2000 + i, 0));
    }
    // Cold groups 1 and 2: a few records each, ranges overlapping the hot
    // group's so equality (not range) is what keeps them apart.
    for i in 0..3i64 {
        driver.push(eqrec(i, 0, 3000 + i, 1));
        build.push(eqrec(i, 0, 4000 + i, 1));
        driver.push(eqrec(i, 0, 5000 + i, 2));
        build.push(eqrec(i, 0, 6000 + i, 2));
    }
    let identity = |g: i64| g as u64;
    let oracle = equi_oracle_pairs(&driver, &build, TOp::Ge, None);

    // A hard limit far below the hot group's resident footprint (80 records
    // per side), with tiny blocks and forced spill, so holding the group
    // resident would abort. The bound holds: the run completes and spills.
    let budget = arbitrator(96 * 1024);
    let cfg = RunCfg {
        op1: RangeOp::Ge,
        op2: None,
        match_mode: MatchMode::All,
        on_miss: OnMiss::Skip,
        block_target: 512,
        hard_limit: 96 * 1024,
        max_spill_bytes: None,
        sort_spill: Some(2 * 1024),
        resident_budget: Some(0),
    };
    let out = run_block_equi_on(&driver, &build, &cfg, &identity, &group_eq_bytes, &budget)
        .expect("the hot-key equi join must complete (spilling) within the tight budget");
    assert_eq!(
        all_pairs(&out),
        oracle,
        "the hot-key result must equal the within-group nested-loop oracle"
    );
    assert!(
        budget.cumulative_spill_bytes() > 0,
        "the hot group must spill through the block-band rather than stay resident"
    );
}

#[test]
fn equi_range_hash_collision_reverify_prevents_false_matches() {
    // Two DISTINCT equality values forced into the SAME hash bucket. The
    // block-pair prune keys on the hash, so the range kernel pairs records
    // across the two values (their ranges overlap); only the per-pair
    // canonical re-verify (comparing the actual equality bytes) keeps the
    // cross-value pairs out. Without it, this fixture would emit phantom
    // matches — the exact hash-join collision hazard.
    let driver: Vec<EqRec> = vec![
        eqrec(5, 0, 10, 1),
        eqrec(5, 0, 11, 2),
        eqrec(9, 0, 12, 1),
        eqrec(9, 0, 13, 2),
    ];
    let build: Vec<EqRec> = vec![
        eqrec(1, 0, 20, 1),
        eqrec(1, 0, 21, 2),
        eqrec(4, 0, 22, 1),
        eqrec(4, 0, 23, 2),
    ];
    // Collapse every group to ONE hash: all records land in a single
    // hash-group, so the range kernel considers every cross-group pair and
    // the re-verify is the only thing separating the two values.
    let collide = |_g: i64| 42u64;
    // The identity mapping (distinct hashes, no collision) is the reference:
    // the result must be the same either way, proving the hash is only a
    // prune filter and equality is decided by the canonical recheck.
    let identity = |g: i64| g as u64;
    let oracle = equi_oracle_pairs(&driver, &build, TOp::Ge, None);
    assert!(
        !oracle.is_empty(),
        "the fixture must produce within-group matches (driver k1 >= build k1)"
    );
    // Prove the fixture is a real collision hazard: if equality were ignored
    // (every same-hash pair kept), far more pairs would match.
    assert!(
        oracle.len() < driver.len() * build.len(),
        "the fixture must have cross-group pairs that only re-verify excludes"
    );

    let collided = run_block_equi(
        &driver,
        &build,
        &equi_cfg(TOp::Ge, None, 1 << 20, false),
        &collide,
        &group_eq_bytes,
    )
    .expect("collided equi run");
    assert_eq!(
        all_pairs(&collided),
        oracle,
        "forced hash collisions must not produce cross-value matches — the re-verify \
         rejects every pair whose canonical equality bytes differ"
    );
    let distinct = run_block_equi(
        &driver,
        &build,
        &equi_cfg(TOp::Ge, None, 1 << 20, false),
        &identity,
        &group_eq_bytes,
    )
    .expect("distinct-hash equi run");
    assert_eq!(
        all_pairs(&distinct),
        oracle,
        "distinct hashes must give the same result: the hash is a prune filter, \
         equality is decided by the recheck"
    );
}

#[test]
fn equi_range_wide_key_residency_is_accounted_and_bounded() {
    // A WIDE equality key (2 KiB per record) whose canonical re-verify bytes
    // dominate residency: the records carry only tiny int columns, so those
    // bytes are residency the record heap does not already cover — the
    // data-expanding-key hazard. Before the payload-heap accounting fix the
    // drain byte counter omitted them, so the input-sort buffer never reached
    // its spill threshold and held the whole side resident (nothing spilled);
    // after the fix the same input crosses the threshold and spills. The run
    // must COMPLETE and SPILL (proving the bytes are charged), and be
    // byte-identical resident-vs-spilling.
    //
    // `match: first` keeps the OUTPUT tiny (one row per driver) so the ONLY
    // buffer that can cross the spill threshold is an eq-carrying input drain,
    // and a large resident-block budget keeps block spill (which is
    // eq-independent) out of the signal — so the spill is caused by the eq
    // accounting alone, the fail-before / pass-after signal.
    const WIDE: usize = 2 * 1024;
    let wide_eq = |group: i64| {
        let mut v = group.to_le_bytes().to_vec();
        v.resize(WIDE, (group & 0xff) as u8);
        v
    };
    // 30 driver / 30 build records across 3 groups; every driver matches at
    // least the lowest-key build in its group, so `first` emits 30 rows.
    let mut driver: Vec<EqRec> = Vec::new();
    let mut build: Vec<EqRec> = Vec::new();
    for i in 0..30i64 {
        driver.push(eqrec(i, 0, 1000 + i, i % 3));
        build.push(eqrec(i, 0, 2000 + i, i % 3));
    }
    let identity = |g: i64| g as u64;

    // sort_spill = 24 KiB: 30 records * ~2 KiB of eq crosses it once the eq
    // bytes are charged, but the tiny records alone (~a few KiB) do not.
    // resident_budget is large so completed blocks stay resident (no
    // eq-independent block spill).
    let spilling_cfg = RunCfg {
        op1: RangeOp::Ge,
        op2: None,
        match_mode: MatchMode::First,
        on_miss: OnMiss::Skip,
        block_target: 4 * 1024,
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: Some(24 * 1024),
        resident_budget: Some(1 << 30),
    };
    let tight_budget = arbitrator(1 << 30);
    let spilling = run_block_equi_on(
        &driver,
        &build,
        &spilling_cfg,
        &identity,
        &wide_eq,
        &tight_budget,
    )
    .expect("the wide-key equi join must complete");
    assert_eq!(
        spilling.len(),
        driver.len(),
        "match:first must emit one row per (matched) driver"
    );
    assert!(
        tight_budget.cumulative_spill_bytes() > 0,
        "the wide equality key's bytes must be charged into the input drain so it spills; \
         an undercount would hold the side resident and spill nothing"
    );

    // Determinism: a fully-resident run (no forced input-sort spill) emits the
    // same rows in the same order as the spilling run.
    let resident = run_block_equi(
        &driver,
        &build,
        &RunCfg {
            sort_spill: None,
            ..spilling_cfg
        },
        &identity,
        &wide_eq,
    )
    .expect("the wide-key resident run must complete");
    assert_eq!(
        ordered_pairs(&resident),
        ordered_pairs(&spilling),
        "wide-key output must be byte-identical across the resident and spilling layouts"
    );
}

#[test]
fn equi_range_first_selects_min_build_index_across_budgets() {
    // match:first over equi groups selects the minimum build-input-index
    // match within the driver's group (deterministic, layout-independent), not
    // whichever block the winning build landed in. Assert the emitted build id
    // per driver equals the oracle's minimum, byte-identical resident vs
    // spilling.
    let driver: Vec<EqRec> = vec![eqrec(9, 0, 10, 0), eqrec(9, 0, 11, 1), eqrec(3, 0, 12, 0)];
    // Group 0 builds with k1 <= 9 in ascending input index; the minimum-index
    // qualifying build must win regardless of block layout. Build id encodes
    // input index order (20, 21, 22, ...).
    let build: Vec<EqRec> = vec![
        eqrec(1, 0, 20, 0),
        eqrec(2, 0, 21, 0),
        eqrec(5, 0, 22, 1),
        eqrec(8, 0, 23, 0),
        eqrec(2, 0, 24, 1),
    ];
    let identity = |g: i64| g as u64;
    // Oracle: per driver, the minimum build_idx (input order) whose group
    // matches and k1 <= driver.k1. Build input index == position in `build`.
    let expect_first = |dk1: i64, dgroup: i64| -> i64 {
        build
            .iter()
            .find(|b| b.group == dgroup && b.key.unwrap().0 <= dk1)
            .map(|b| b.id)
            .expect("each driver has at least one match")
    };
    let cfg = |spilling| RunCfg {
        op1: RangeOp::Ge,
        op2: None,
        match_mode: MatchMode::First,
        on_miss: OnMiss::Skip,
        block_target: if spilling { 40 } else { 1 << 20 },
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: if spilling { Some(40) } else { None },
        resident_budget: if spilling { Some(0) } else { None },
    };
    let roomy = run_block_equi(&driver, &build, &cfg(false), &identity, &group_eq_bytes)
        .expect("roomy first run");
    let tight = run_block_equi(&driver, &build, &cfg(true), &identity, &group_eq_bytes)
        .expect("spilling first run");
    // Each driver emits exactly one row (First), carrying the min-index build.
    let first_map: HashMap<i64, i64> = roomy
        .iter()
        .map(|r| (int(r.get("d_id")), int(r.get("b_id"))))
        .collect();
    for d in &driver {
        let (dk1, _) = d.key.unwrap();
        assert_eq!(
            first_map.get(&d.id).copied(),
            Some(expect_first(dk1, d.group)),
            "driver {} must select its minimum-build-index within-group match",
            d.id
        );
    }
    assert_eq!(
        ordered_pairs(&tight),
        ordered_pairs(&roomy),
        "match:first equi output must be byte-identical across budgets"
    );
}

#[test]
fn equi_range_collect_orders_by_build_index_across_budgets() {
    // match:collect over equi groups: each driver's collected build set equals
    // the within-group oracle, ordered by build input index, and the whole
    // output is byte-identical resident vs spilling.
    let driver: Vec<EqRec> = vec![eqrec(9, 0, 10, 0), eqrec(4, 0, 11, 1), eqrec(9, 0, 12, 1)];
    let build: Vec<EqRec> = vec![
        eqrec(1, 0, 20, 0),
        eqrec(8, 0, 21, 0),
        eqrec(3, 0, 22, 1),
        eqrec(5, 0, 23, 1),
        eqrec(2, 0, 24, 0),
    ];
    let identity = |g: i64| g as u64;
    // Oracle per driver: build ids (in input-index order) whose group matches
    // and k1 <= driver.k1.
    let expect_collect = |dk1: i64, dgroup: i64| -> Vec<i64> {
        build
            .iter()
            .filter(|b| b.group == dgroup && b.key.unwrap().0 <= dk1)
            .map(|b| b.id)
            .collect()
    };
    let cfg = |spilling| RunCfg {
        op1: RangeOp::Ge,
        op2: None,
        match_mode: MatchMode::Collect,
        on_miss: OnMiss::Skip,
        block_target: if spilling { 40 } else { 1 << 20 },
        hard_limit: 1 << 30,
        max_spill_bytes: None,
        sort_spill: if spilling { Some(40) } else { None },
        resident_budget: if spilling { Some(0) } else { None },
    };
    let roomy = run_block_equi(&driver, &build, &cfg(false), &identity, &group_eq_bytes)
        .expect("roomy collect run");
    let tight = run_block_equi(&driver, &build, &cfg(true), &identity, &group_eq_bytes)
        .expect("spilling collect run");
    let collected = ordered_collect(&roomy);
    for d in &driver {
        let (dk1, _) = d.key.unwrap();
        let got = collected
            .iter()
            .find(|(id, _)| *id == d.id)
            .map(|(_, arr)| arr.clone())
            .unwrap_or_default();
        assert_eq!(
            got,
            expect_collect(dk1, d.group),
            "driver {} collect array must equal its within-group matches in build-index order",
            d.id
        );
    }
    assert_eq!(
        ordered_collect(&tight),
        ordered_collect(&roomy),
        "match:collect equi output must be byte-identical across budgets"
    );
}
#[test]
fn resident_block_attribution_differs_from_full_reload_forecast() {
    use clinker_format::preparation::MemoryOnlyResources;
    use clinker_record::{FieldStr, owned_storage::OwnedValues};
    let provider = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
    let resources = provider.resources().allocation().clone();
    let scope = resources.scope().unwrap();
    let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["value".into()])));
    let make_record = || {
        let mut values = OwnedValues::try_with_capacity(8, &scope).unwrap();
        values
            .try_push(
                Value::String(FieldStr::try_new(&"x".repeat(1024), &scope).unwrap()),
                &scope,
            )
            .unwrap();
        Record::from_owned_values(schema.clone(), values).unwrap()
    };
    let payload = || BuildPayload {
        eq_hash: 0,
        k1: 1,
        k2: 2,
        build_idx: 0,
        row: RecordOrder::from(0),
        eq: vec![1, 2, 3],
    };
    let budget = MemoryArbitrator::with_policy(
        1024 * 1024,
        0.8,
        0.7,
        Box::new(crate::pipeline::memory::NoOpPolicy),
    );
    let handle = ConsumerHandle::new();
    let dir = tempfile::tempdir().unwrap();
    let ctx = DrainCtx {
        allocation_resources: &resources,
        name: "ownership",
        budget: &budget,
        consumer: &handle,
        spill_dir: dir.path(),
        spill_compress: false,
        block_target: 4096,
        sort_threshold: 4096,
    };
    let record = make_record();
    let physical = pair_bytes(&record, &payload()) as u64;
    let relative = pair_unaccounted_bytes(&record, &payload(), &resources) as u64;
    assert!(relative < physical);
    let resident = make_block(
        vec![(record, payload())],
        0,
        Bounds::empty(),
        physical,
        &schema,
        &ctx,
        &mut ResidentBudget::new(physical),
    )
    .unwrap();
    assert_eq!(resident.resident_bytes, physical);
    assert_eq!(resident.unaccounted_resident_bytes, relative);
    assert_eq!(handle.bytes(), relative);
    let borrowed = resident.load("borrow resident").unwrap();
    assert!(matches!(borrowed, Loaded::Borrowed(_)));
    assert!(borrowed[0].0.values_are_accounted_by(&resources));
    assert_eq!(spilled_scratch_bytes(&resident), 0);
    let spilled = make_block(
        vec![(make_record(), payload())],
        0,
        Bounds::empty(),
        physical,
        &schema,
        &ctx,
        &mut ResidentBudget::new(0),
    )
    .unwrap();
    assert_eq!(spilled.unaccounted_resident_bytes, 0);
    assert_eq!(spilled_scratch_bytes(&spilled), physical);
    assert_eq!(
        handle.bytes(),
        relative,
        "disk-only block adds no resident charge"
    );
    let decoded = spilled.load("decode block").unwrap();
    assert!(matches!(decoded, Loaded::Owned(_)));
    assert!(!decoded[0].0.values_are_accounted_by(&resources));
    assert_eq!(decoded[0].0.values(), borrowed[0].0.values());
    assert_eq!(
        pair_unaccounted_bytes(&decoded[0].0, &decoded[0].1, &resources),
        pair_bytes(&decoded[0].0, &decoded[0].1)
    );
    drop(borrowed);
    drop(resident);
    assert_eq!(provider.used(), 0);
    handle.sub_bytes(relative);
    assert_eq!(handle.bytes(), 0);
}
#[test]
fn governed_blocks_preserve_all_first_collect_and_both_unmatched_piles() {
    let driver = vec![(Some((1, 1)), 10), (None, 11), (Some((9, 9)), 12)];
    let build = vec![(Some((2, 2)), 20), (Some((3, 3)), 21)];
    let orders = [0.into(), 1.into(), 2.into()];
    let provider = clinker_format::preparation::MemoryOnlyResources::new(
        std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
    );
    let resources = provider.resources().allocation().clone();
    let scope = resources.scope().unwrap();
    for match_mode in [MatchMode::All, MatchMode::First, MatchMode::Collect] {
        for spilled in [false, true] {
            let cfg = RunCfg {
                op1: RangeOp::Lt,
                op2: None,
                match_mode,
                on_miss: OnMiss::NullFields,
                block_target: 2,
                hard_limit: u64::MAX,
                max_spill_bytes: None,
                sort_spill: spilled.then_some(1),
                resident_budget: spilled.then_some(0),
            };
            let budget = arbitrator(u64::MAX);
            let expected =
                run_block_with_storage(&driver, &build, &cfg, &budget, &orders, &resources, None)
                    .unwrap();
            let actual = run_block_with_storage(
                &driver,
                &build,
                &cfg,
                &budget,
                &orders,
                &resources,
                Some(&scope),
            )
            .unwrap();
            assert_eq!(
                actual
                    .iter()
                    .map(|(record, order)| (record.values(), order))
                    .collect::<Vec<_>>(),
                expected
                    .iter()
                    .map(|(record, order)| (record.values(), order))
                    .collect::<Vec<_>>(),
                "ownership must not affect output or ordering"
            );
            assert_eq!(
                provider.used(),
                0,
                "input vector leases retire after block output handoff"
            );
            let expected_orders = if matches!(match_mode, MatchMode::All) {
                vec![0, 0, 1, 2]
            } else {
                vec![0, 1, 2]
            };
            assert_eq!(
                actual
                    .iter()
                    .map(|(_, order)| order.ordinal())
                    .collect::<Vec<_>>(),
                expected_orders,
                "both unmatched paths emit their original driver identity"
            );
        }
    }
}
#[test]
fn slice_failure_releases_new_blocks_and_preserves_prior_consumer_and_resident_budget() {
    let resources = test_allocation_resources();
    let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["k".into()])));
    let budget = arbitrator(u64::MAX);
    let consumer = ConsumerHandle::new();
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    let ctx = DrainCtx {
        allocation_resources: &resources,
        name: "slice-failure",
        budget: &budget,
        consumer: &consumer,
        spill_dir: &missing,
        spill_compress: false,
        block_target: 1,
        sort_threshold: usize::MAX,
    };
    let mut buffer = SortBuffer::new_payload_ordered(
        usize::MAX,
        Some(missing.clone()),
        false,
        schema.clone(),
        resources.clone(),
    );
    let mut one_block = 0;
    for k in 0..3 {
        let record = Record::new(schema.clone(), vec![Value::Integer(k)]);
        let payload = BuildPayload {
            eq_hash: 0,
            k1: k as i128,
            k2: 0,
            build_idx: k as u64,
            row: RecordOrder::from(k as u64),
            eq: vec![],
        };
        one_block = pair_bytes(&record, &payload) as u64;
        buffer.push(record, payload);
    }
    consumer.set_bytes(777 + buffer.unaccounted_bytes_used() as u64);
    let mut resident = ResidentBudget {
        total: 999 + one_block,
        used: 999,
    };
    let error = finish_and_slice(buffer, &schema, &ctx, &mut resident, &|p: &BuildPayload| {
        (p.eq_hash, p.k1, p.k2)
    })
    .err()
    .expect("second block must fail to open its spill");
    assert!(matches!(error, PipelineError::Io(_)));
    assert!(error.to_string().contains("block spill open failed"));
    assert_eq!(consumer.bytes(), 777);
    assert_eq!(resident.used, 999);
}
