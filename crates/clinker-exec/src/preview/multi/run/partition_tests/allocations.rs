//! Isolated measurements of the private grouped evaluator. The counting
//! allocator is process-wide, so run the probes serially in isolation.
//! Count positive allocation and reallocation deltas without subtracting
//! frees during each phase. This includes stable sort scratch and short-lived
//! mutation values. The cache must still fit after dropping all row storage.
use super::*;
use crate::executor::{SourceRowId, reshape_dispatch::preview::Evaluator};
use crate::executor::{
    cull_dispatch::preview::Evaluator as Cull, debugger::batch::TEST_HEAP as HEAP,
};
use crate::pipeline::memory::ledger::Requester;
use clinker_bench_support::alloc::Region;
use cxl::eval::{EvalContext, StableEvalContext};

#[test]
#[ignore = "requires an isolated process with bench-alloc and debugger"]
fn retained_and_temporary_allocations_fit_the_group_grant() {
    let root = tempfile::tempdir().unwrap();
    let host = Preview::negotiate(
        VERSIONS,
        fixture_budget(1024, 128 << 20, 1 << 20),
        root.path(),
        Cancel::default(),
    )
    .unwrap();
    let cancel = Cancel::default();
    let arb = host.resources(&access(&cancel)).unwrap().budget;
    let stable = StableEvalContext::test_default();
    let base = EvalContext::test_default_borrowed(&stable);
    let source = AuthoredNodeAddress::new(&[], "orders");
    let review = AuthoredNodeAddress::new(&[], "review");
    for width in [5, 4096] {
        let yaml = format!(
            "{}{}",
            PLAN.split_once("  - type: sink")
                .unwrap()
                .0
                .replace("child", &"x".repeat(width)),
            cull::CULL
        );
        let program = host
            .compile(
                &parse_config(&yaml).unwrap(),
                &CompileContext::new(root.path()),
                Default::default(),
            )
            .unwrap();
        let selected = host.partition_inputs(&program, &review).unwrap();
        let node = program
            .plan
            .dag()
            .graph
            .node_weights()
            .find(|n| n.name() == "review")
            .unwrap();
        let route = program
            .plan
            .dag()
            .graph
            .node_weights()
            .find(|n| n.name() == "route_groups")
            .unwrap();
        for count in [1, 2, 64, 1024] {
            let mut template = selected.empty_row(&source).unwrap();
            template.set("id", Value::Integer(1));
            template.set("state", Value::from("pending"));
            template.set("total", Value::Integer(500));
            let binding = Region::new(&HEAP);
            let mut evaluator = Evaluator::bind(node, &arb).unwrap();
            let cache = arb.charged_bytes();
            let bytes = evaluator
                .workspace_bytes(count, count * template.estimated_heap_size())
                .unwrap() as u64;
            let grant = arb.reserve(bytes, Requester::governed()).unwrap();
            let bound = binding.change().net_bytes();
            assert!(bound > 0 && bound <= cache as isize);
            for pass in 0..2 {
                let live = binding.change().net_bytes();
                let evaluation = Region::new(&HEAP);
                let rows = (1..=count)
                    .map(|i| {
                        let mut record = template.clone();
                        record.set("total", Value::Integer(500 + (i * 31 % 13) as i64));
                        (
                            record,
                            (SourceRowId::new(node.id(), i as u64), Some(i as u64)),
                        )
                    })
                    .collect();
                let mut result = evaluator.evaluate(&base, rows).unwrap();
                let requested = evaluation.change().bytes_alloc;
                assert_eq!(result.len(), 2 * count);
                let total = |row: &Record| match row.get("total") {
                    Some(Value::Integer(value)) => *value,
                    _ => panic!("expected the original integer total"),
                };
                assert!(result[..count].is_sorted_by_key(|(row, _)| total(row)));
                assert!(result[count..].is_sorted_by_key(|(row, _)| total(row)));
                assert!(live as i128 + requested as i128 <= (cache + bytes) as i128);
                let heap = result
                    .iter()
                    .map(|(row, _)| row.estimated_heap_size())
                    .sum();
                let before = arb.charged_bytes();
                let decision = Region::new(&HEAP);
                let mut cull = Cull::bind(route, &arb).unwrap();
                let workspace = cull.workspace_bytes(result.len(), heap).unwrap();
                let reserved = arb
                    .reserve(workspace as u64, Requester::governed())
                    .unwrap();
                let key = cull.key(&result[0].0).unwrap();
                let removed = cull
                    .decide(&mut result, &key, &arb, &base, &|| Ok(()))
                    .unwrap();
                let cumulative = decision.change().bytes_alloc;
                let cull_grant = arb.charged_bytes() - before;
                assert_eq!(removed, count * 2 > 5);
                assert!(result.is_sorted_by_key(|(row, _)| std::cmp::Reverse(total(row))));
                assert!(cumulative as u64 <= cull_grant);
                assert_eq!(before, cache + bytes);
                drop(key);
                drop(reserved);
                drop(cull);
                drop(result);
                let retained = binding.change().net_bytes();
                eprintln!(
                    "width={width} rows={count} pass={pass} bound={bound} retained={retained} cache={cache} requested={requested} group={bytes} cull_alloc={cumulative} cull_grant={cull_grant}"
                );
                assert!(retained > 0 && retained <= cache as isize);
            }
            drop(grant);
            drop(evaluator);
            assert_eq!(arb.charged_bytes(), 0);
        }
    }
}
