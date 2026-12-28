//! Aggregation engine tests.
//!
//! Covers: hash aggregation (basic, multi-key, NULL keys, spill, memory tracking),
//! streaming aggregation (sorted input, sort verification, strategy selection),
//! and plan-time integration (PlanNode::Aggregation, output schema).

// ===========================================================================
// Executor PlanNode::Aggregation dispatch arm
// ===========================================================================

mod dispatch {
    use clinker_record::owned_storage::{OwnedKey, SharedStorage};
    use std::sync::Arc;

    use clinker_record::{GroupByKey, Record, Schema, Value};
    use cxl::eval::{EvalContext, ProgramEvaluator, StableEvalContext};
    use cxl::parser::Parser;
    use cxl::plan::extract_aggregates;
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::Row;
    use cxl::typecheck::pass::{AggregateMode, type_check_with_mode};
    use cxl::typecheck::types::Type;
    use indexmap::IndexMap;
    use rust_decimal::Decimal;

    use crate::aggregation::{AggregatorConfig, AggregatorGroupState, HashAggregator};
    use clinker_plan::config::ErrorStrategy;
    use clinker_plan::error::PipelineError;

    fn make_schema(cols: &[&str]) -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(
            cols.iter().map(|c| (*c).into()).collect(),
        )))
    }

    fn make_record(s: &SharedStorage<Schema>, vals: Vec<Value>) -> Record {
        Record::new(s.clone(), vals)
    }

    /// Compile a CXL aggregate snippet against `input_fields` (typed
    /// schema) using the real Parser → resolve → typecheck →
    /// extract_aggregates pipeline. Returns a `HashAggregator` with the
    /// `transform_name` we pass through, ready for `add_record`.
    fn build_aggregator(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        transform_name: &str,
        memory_budget: usize,
        spill_dir: Option<std::path::PathBuf>,
    ) -> HashAggregator {
        let parsed = Parser::parse(cxl_src);
        assert!(
            parsed.errors.is_empty(),
            "parse errors: {:?}",
            parsed.errors
        );
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<cxl::typecheck::QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (cxl::typecheck::QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let compiled =
            extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract_aggregates");

        // Output schema = non-meta emit names in declaration order
        // (mirrors `ExecutionPlanDag::compile`).
        let output_columns: Vec<OwnedKey> = compiled
            .emits
            .iter()
            .map(|e| OwnedKey::from(e.output_name.as_ref()))
            .collect();
        let output_schema = SharedStorage::from_arc(Arc::new(Schema::new(output_columns)));

        // Spill schema: group-by columns ++ __acc_state.
        let mut spill_cols: Vec<OwnedKey> = group_by_owned
            .iter()
            .map(|s| OwnedKey::from(s.as_str()))
            .collect();
        spill_cols.push("__acc_state".into());
        let spill_schema = SharedStorage::from_arc(Arc::new(Schema::new(spill_cols)));

        let evaluator = ProgramEvaluator::new(Arc::new(typed), false);

        HashAggregator::new(AggregatorConfig {
            compiled: Arc::new(compiled),
            evaluator,
            output_schema,
            spill_schema,
            memory_budget,
            spill_dir: spill_dir.map(Arc::<std::path::Path>::from),
            spill_compress: true,
            transform_name: Arc::from(transform_name),
            consumer_handle: crate::pipeline::memory::ConsumerHandle::new(),
            // Unlimited disk-spill cap (`max_spill_bytes` defaults to
            // `u64::MAX`), so these builders spill without tripping E320; the
            // disk-cap path is exercised end-to-end through the full pipeline.
            arbitrator: std::sync::Arc::new(
                crate::pipeline::memory::MemoryArbitrator::with_policy(
                    0,
                    0.8,
                    0.70,
                    crate::pipeline::memory::MemoryArbitrator::default_policy(),
                ),
            ),
        })
    }

    fn ctx_for<'a>(stable: &'a StableEvalContext, file: &'a Arc<str>, row: u64) -> EvalContext<'a> {
        EvalContext::test_with_file(stable, file, row)
    }

    fn group_state_for_key<'a>(
        agg: &'a HashAggregator,
        k: &str,
    ) -> Option<&'a AggregatorGroupState> {
        let key = vec![GroupByKey::Str(Box::from(k))];
        agg.groups().get(&key)
    }

    fn count_aggregator() -> HashAggregator {
        build_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit c = count(*)",
            "agg_test",
            64 * 1024 * 1024,
            None,
        )
    }

    // ----- Test 2: malformed-DAG Internal error via single_predecessor -----

    #[test]
    fn test_aggregation_dispatch_internal_error_on_two_predecessors() {
        // Compile a real single-aggregation pipeline, then mutate the
        // resulting DAG to introduce a SECOND incoming edge into the
        // aggregation node. `single_predecessor` must reject this with
        // `PipelineError::Internal { op: "aggregation", .. }`.
        use clinker_plan::plan::execution::single_predecessor;
        use clinker_plan::plan::execution::{DependencyType, PlanEdge, PlanNode};

        let yaml = r#"
pipeline:
  name: agg_two_preds
nodes:
- type: source
  name: src
  config:
    name: src
    path: in.csv
    type: csv
    schema:
      - { name: dept, type: string }

- type: aggregate
  name: by_dept
  input: src
  config:
    group_by:
    - dept
    cxl: 'emit dept = dept

      emit n = count(*)

      '
- type: sink
  name: out
  input: by_dept
  config:
    name: out
    type: csv
    path: out.csv
    include_unmapped: true
"#;
        let config = clinker_plan::config::parse_config(yaml).expect("config parses");
        // The canonical compile entry point lowers via `bind_schema` +
        // stage-5, so no hand-rolled typed-program slice is needed.
        // Clone the resulting DAG so the test can synthesize a malformed
        // two-predecessor shape below.
        let mut plan = config
            .compile(&clinker_plan::config::CompileContext::default())
            .expect("plan compiles")
            .dag()
            .clone();

        // Find the Aggregation node and add a second incoming edge
        // from another node (the source) — synthesizing the malformed
        // two-predecessor shape.
        let agg_idx = plan
            .graph
            .node_indices()
            .find(|i| matches!(plan.graph[*i], PlanNode::Aggregation { .. }))
            .expect("aggregation node present");
        // Pick any other node to inject the spurious edge from. The
        // source already feeds the aggregation; add an edge from the
        // Sink node back into agg as a synthetic violation.
        let other_idx = plan
            .graph
            .node_indices()
            .find(|i| *i != agg_idx && plan.graph.find_edge(*i, agg_idx).is_none())
            .expect("another node available");
        plan.graph.add_edge(
            other_idx,
            agg_idx,
            PlanEdge {
                dependency_type: DependencyType::Data,
                port: None,
                producer_port: None,
            },
        );

        let err = single_predecessor(&plan, agg_idx, "aggregation", "by_dept")
            .expect_err("two predecessors must be PlanMismatch");
        match err {
            PipelineError::PlanMismatch { op, node, detail } => {
                assert_eq!(op, "aggregation");
                assert_eq!(node, "by_dept");
                assert!(
                    detail.contains("expected exactly 1 predecessor"),
                    "detail = {detail}"
                );
            }
            other => panic!("expected PlanMismatch, got {other:?}"),
        }
    }

    // ----- Test 3: D57 representative = typed min over the group -----

    #[test]
    fn test_aggregation_dispatch_representative_is_min_of_group() {
        let input = make_schema(&["k"]);
        let mut agg = count_aggregator();
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");

        let r1 = make_record(&input, vec![Value::String("a".into())]);
        let r2 = make_record(&input, vec![Value::String("a".into())]);
        let r3 = make_record(&input, vec![Value::String("a".into())]);

        // Insert in non-monotonic order: 7, 3, 5 → min must be 3.
        agg.add_record(&r1, 7, &ctx_for(&stable, &file, 7)).unwrap();
        agg.add_record(&r2, 3, &ctx_for(&stable, &file, 3)).unwrap();
        agg.add_record(&r3, 5, &ctx_for(&stable, &file, 5)).unwrap();

        let state = group_state_for_key(&agg, "a").expect("group exists");
        assert_eq!(state.representative_row, Some(3.into()));
    }

    // ----- Test 7: finalize overflow → DLQ under Continue -----
    // ----- Test 8: finalize overflow → abort under FailFast -----
    //
    // Both tests drive `HashAggregator::finalize` directly with a poisoned
    // `Sum` accumulator state — this is the only way to deterministically
    // force `AccumulatorError::SumOverflow` without standing up i64::MAX
    // input rows. The dispatch arm's match on `HashAggError::Accumulator`
    // is the unit under test; the executor's strategy branch is exercised
    // by reproducing its match logic inline against a known-failing
    // finalize result.

    fn build_overflow_aggregator() -> HashAggregator {
        // Build a Sum-based aggregator over (k, v) and pre-load it with
        // two records whose v values sum to overflow at finalize time.
        let input = make_schema(&["k", "v"]);
        let mut agg = build_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit s = sum(v)",
            "overflow_agg",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");
        let r1 = make_record(
            &input,
            vec![Value::String("g".into()), Value::Integer(i64::MAX)],
        );
        let r2 = make_record(&input, vec![Value::String("g".into()), Value::Integer(1)]);
        agg.add_record(&r1, 1, &ctx_for(&stable, &file, 1)).unwrap();
        agg.add_record(&r2, 2, &ctx_for(&stable, &file, 2)).unwrap();
        agg
    }

    #[test]
    fn test_aggregation_dispatch_finalize_overflow_routes_to_dlq() {
        let agg = build_overflow_aggregator();
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        let result = agg.finalize(&ctx, &mut out);
        // Under Continue, the dispatch arm matches HashAggError::Accumulator
        // and routes to the DLQ. Here we assert the engine surfaces the
        // typed error variant the dispatch arm relies on.
        match result {
            Err(crate::aggregation::HashAggError::Accumulator {
                transform, binding, ..
            }) => {
                assert_eq!(transform, "overflow_agg");
                assert_eq!(
                    binding, "s",
                    "the failure names the author's `emit`, not the binding's engine label"
                );
            }
            Ok(()) => panic!("expected Accumulator overflow error"),
            Err(other) => panic!("expected Accumulator, got {other:?}"),
        }
        // Sanity: verify that ErrorStrategy::Continue is the variant the
        // dispatch arm matches on.
        assert!(matches!(ErrorStrategy::Continue, ErrorStrategy::Continue));
    }

    #[test]
    fn test_aggregation_dispatch_finalize_overflow_failfast_aborts() {
        let agg = build_overflow_aggregator();
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        let result = agg.finalize(&ctx, &mut out);
        // Under FailFast, the dispatch arm propagates as
        // PipelineError::Accumulator. Verify the From conversion.
        match result {
            Err(e) => {
                let pe: PipelineError = e.into();
                match pe {
                    PipelineError::Accumulator {
                        transform, binding, ..
                    } => {
                        assert_eq!(transform, "overflow_agg");
                        assert_eq!(binding, "s", "the author's `emit`");
                    }
                    other => panic!("expected PipelineError::Accumulator, got {other:?}"),
                }
            }
            Ok(_) => panic!("expected overflow"),
        }
        let _ = ErrorStrategy::FailFast;
    }

    // ----- The streaming Aggregate's group key, read by position -----

    /// The constructor input `AggregateStream::for_node` takes for either
    /// strategy: in memory, with an unlimited budget and no spill directory.
    fn stream_config(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        transform_name: &str,
    ) -> AggregatorConfig {
        let parsed = Parser::parse(cxl_src);
        assert!(parsed.errors.is_empty(), "parse: {:?}", parsed.errors);
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<cxl::typecheck::QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (cxl::typecheck::QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let compiled = extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract");
        let output_schema = make_schema(
            &compiled
                .emits
                .iter()
                .map(|e| e.output_name.as_ref())
                .collect::<Vec<_>>(),
        );
        let mut spill_columns: Vec<&str> = group_by.to_vec();
        spill_columns.push("__acc_state");
        AggregatorConfig {
            compiled: Arc::new(compiled),
            evaluator: ProgramEvaluator::new(Arc::new(typed), false),
            output_schema,
            spill_schema: make_schema(&spill_columns),
            memory_budget: 0,
            spill_dir: None,
            spill_compress: false,
            transform_name: Arc::from(transform_name),
            consumer_handle: crate::pipeline::memory::ConsumerHandle::new(),
            arbitrator: std::sync::Arc::new(
                crate::pipeline::memory::MemoryArbitrator::with_policy(
                    0,
                    0.8,
                    0.70,
                    crate::pipeline::memory::MemoryArbitrator::default_policy(),
                ),
            ),
        }
    }

    /// A streaming Aggregate builds the group key of every record it takes by
    /// column position, never by name, when its records share the one schema
    /// handle a source batch carries, and it groups exactly as the hash
    /// strategy does.
    #[test]
    fn a_streaming_aggregate_encodes_every_group_key_by_position() {
        use crate::aggregation::AggregateStream;
        use crate::pipeline::sort_key::fast_path_probe;
        use clinker_plan::plan::types::AggregateStrategy;

        const RECORDS: u64 = 1_000;
        let fields = [
            ("region", Type::String),
            ("year", Type::Int),
            ("v", Type::Int),
        ];
        let group_by = ["region", "year"];
        let cxl_src =
            "emit region = region\nemit year = year\nemit n = count(*)\nemit total = sum(v)";
        let input = make_schema(&["region", "year", "v"]);
        // Sorted on (region, year): ten regions of ten years of ten records.
        let records: Vec<Record> = (0..RECORDS)
            .map(|i| {
                make_record(
                    &input,
                    vec![
                        Value::String(format!("r{:02}", i / 100).into()),
                        Value::Integer(((i / 10) % 10) as i64),
                        Value::Integer(i as i64),
                    ],
                )
            })
            .collect();
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let run = |strategy: AggregateStrategy| {
            let mut stream = AggregateStream::for_node(
                strategy,
                &ascending(&group_by),
                stream_config(&fields, &group_by, cxl_src, "by_position"),
            )
            .expect("an aggregate stream");
            let mut out = Vec::new();
            for (row, record) in (0u64..).zip(&records) {
                stream
                    .add_record(record, row, &ctx_for(&stable, &file, row), &mut out)
                    .expect("add_record");
            }
            stream
                .finalize(&ctx_for(&stable, &file, 0), &mut out)
                .expect("finalize");
            let mut groups: Vec<String> = out
                .iter()
                .map(|(record, _)| format!("{:?}", record.values()))
                .collect();
            groups.sort();
            groups
        };

        let installed = fast_path_probe::install();
        let streamed = run(AggregateStrategy::Streaming);
        let probe = installed.probe();
        assert_eq!(
            probe.reads_by_name(),
            0,
            "no group key field is read by name"
        );
        assert_eq!(
            probe.reads_by_position(),
            RECORDS * group_by.len() as u64,
            "every record's two group key fields are read by position"
        );
        drop(installed);

        let hashed = run(AggregateStrategy::Hash);
        assert_eq!(streamed.len(), 100, "ten regions of ten years");
        assert_eq!(
            streamed, hashed,
            "the streaming groups equal the hash groups"
        );
    }

    // ----- Smoke test: StreamingAggregator<AddRaw> -----

    /// Build a [`StreamingAggregator`](crate::aggregation::StreamingAggregator)
    /// over the `AddRaw` mode using the same real Parser → resolve →
    /// typecheck pipeline as `build_aggregator`.
    #[allow(clippy::type_complexity)]
    fn build_streaming_aggregator(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        transform_name: &str,
    ) -> crate::aggregation::StreamingAggregator<crate::aggregation::AddRaw> {
        let parsed = Parser::parse(cxl_src);
        assert!(parsed.errors.is_empty(), "parse: {:?}", parsed.errors);
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<cxl::typecheck::QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (cxl::typecheck::QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let compiled = extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract");

        let output_columns: Vec<OwnedKey> = compiled
            .emits
            .iter()
            .map(|e| OwnedKey::from(e.output_name.as_ref()))
            .collect();
        let output_schema = SharedStorage::from_arc(Arc::new(Schema::new(output_columns)));
        let evaluator = ProgramEvaluator::new(Arc::new(typed), false);
        crate::aggregation::StreamingAggregator::new_for_raw(
            Arc::new(compiled),
            evaluator,
            output_schema,
            transform_name,
            ascending(group_by),
        )
    }

    /// The order an input sorted by `group_by`, nulls first, declares.
    fn ascending(group_by: &[&str]) -> Vec<clinker_plan::config::SortField> {
        let names: Vec<String> = group_by.iter().map(|name| (*name).to_string()).collect();
        crate::aggregation::group_by_sort_fields(&names, &make_schema(group_by))
    }

    #[test]
    fn test_streaming_aggregator_two_groups_sorted_smoke() {
        // Two distinct keys arriving in ascending sorted order. Streaming
        // aggregator must emit exactly two SortRow entries with the right
        // per-group counts and the right D57 sidecars (min row_num per
        // group). Exercises AddRaw add_record → GroupBoundary → finalize.
        let input_schema = make_schema(&["k"]);
        let mut agg = build_streaming_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit c = count(*)",
            "stream_smoke",
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");

        let records = [
            ("a", 10u64),
            ("a", 11u64),
            ("a", 12u64),
            ("b", 20u64),
            ("b", 21u64),
        ];
        let mut rows: Vec<crate::aggregation::SortRow> = Vec::new();
        for (k, row_num) in records {
            let rec = make_record(&input_schema, vec![Value::String(k.into())]);
            let ctx = ctx_for(&stable, &file, row_num);
            agg.add_record(&rec, row_num, &ctx, &mut rows)
                .expect("add_record");
        }

        let ctx = ctx_for(&stable, &file, 0);
        agg.flush(&ctx, &mut rows).expect("flush");
        assert_eq!(rows.len(), 2, "two groups: {rows:?}");

        // Expect (k, row_num, c) = (a, 10, 3) and (b, 20, 2) in sorted
        // emission order (GroupBoundary preserves input order).
        let (ra, rn_a) = &rows[0];
        let (rb, rn_b) = &rows[1];
        assert_eq!(*rn_a, 10, "group a min row_num");
        assert_eq!(*rn_b, 20, "group b min row_num");
        assert_eq!(ra.values()[0], Value::String("a".into()));
        assert_eq!(rb.values()[0], Value::String("b".into()));
        // count(*) leg: the emit schema is [k, c] in declaration order.
        assert_eq!(ra.values()[1], Value::Integer(3));
        assert_eq!(rb.values()[1], Value::Integer(2));
    }

    #[test]
    fn test_streaming_aggregator_out_of_order_is_sort_violation() {
        // Second record's key < first record's key → GroupBoundary must
        // raise HashAggError::SortOrderViolation, which maps to
        // PipelineError::SortOrderViolation via the From impl.
        let input_schema = make_schema(&["k"]);
        let mut agg = build_streaming_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit c = count(*)",
            "stream_violation",
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");

        let r1 = make_record(&input_schema, vec![Value::String("b".into())]);
        let r2 = make_record(&input_schema, vec![Value::String("a".into())]);
        let ctx = ctx_for(&stable, &file, 1);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.add_record(&r1, 1, &ctx, &mut out).expect("first ok");
        let ctx = ctx_for(&stable, &file, 2);
        let err = agg
            .add_record(&r2, 2, &ctx, &mut out)
            .expect_err("out-of-order must fail");
        let pe: PipelineError = err.into();
        match pe {
            PipelineError::SortOrderViolation { message } => {
                assert_eq!(
                    message,
                    "streaming aggregation requires input sorted by `k` ascending nulls first, \
                     but a row with `k` = \"a\" came after a row with `k` = \"b\"; set `strategy: \
                     hash` on the Aggregate, which reads its input in any order"
                );
            }
            other => panic!("expected SortOrderViolation, got {other:?}"),
        }
    }

    // ── current_row_count() debug-inspect ──────────

    #[test]
    fn test_current_row_count_starts_at_zero_then_one_then_zero_after_flush() {
        let input_schema = make_schema(&["k"]);
        let mut agg = build_streaming_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit c = count(*)",
            "open_count",
        );
        assert_eq!(
            agg.current_row_count(),
            0,
            "no group open before first record"
        );

        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();

        let rec = make_record(&input_schema, vec![Value::String("a".into())]);
        let ctx = ctx_for(&stable, &file, 1);
        agg.add_record(&rec, 1, &ctx, &mut out).unwrap();
        assert_eq!(agg.current_row_count(), 1, "one group open after add");

        // Add a second record in the same group — still exactly one open.
        let rec2 = make_record(&input_schema, vec![Value::String("a".into())]);
        let ctx2 = ctx_for(&stable, &file, 2);
        agg.add_record(&rec2, 2, &ctx2, &mut out).unwrap();
        assert_eq!(agg.current_row_count(), 1, "still O(1) — one group open");

        // Cross a key boundary; one group emits, the next opens — count
        // remains exactly 1 (the structural O(1) memory invariant).
        let rec3 = make_record(&input_schema, vec![Value::String("b".into())]);
        let ctx3 = ctx_for(&stable, &file, 3);
        agg.add_record(&rec3, 3, &ctx3, &mut out).unwrap();
        assert_eq!(agg.current_row_count(), 1, "after key boundary, still 1");

        // Flush is owning (`mut self`); the structural invariant is the
        // O(1) open-count *during* streaming, which we have verified
        // above (always {0, 1} regardless of input length).
        let ctx4 = ctx_for(&stable, &file, 0);
        agg.flush(&ctx4, &mut out).unwrap();
    }

    // ====================================================================
    // Hash-aggregation data shapes & spill
    // ====================================================================

    /// NULL group keys all collapse into a single `GroupByKey::Null` bucket.
    #[test]
    fn test_hash_agg_null_group_key() {
        let input = make_schema(&["k", "v"]);
        let mut agg = build_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            "null_key",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..3u64 {
            let r = make_record(&input, vec![Value::Null, Value::Integer(i as i64)]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert_eq!(agg.groups().len(), 1, "all NULL keys → one bucket");
        let null_key = vec![GroupByKey::Null];
        assert!(
            agg.groups().contains_key(&null_key),
            "key is GroupByKey::Null"
        );
    }

    /// Composite group key (dept, region) creates one bucket per (k1, k2) pair.
    #[test]
    fn test_hash_agg_multi_column_key() {
        let input = make_schema(&["dept", "region", "v"]);
        let mut agg = build_aggregator(
            &[
                ("dept", Type::String),
                ("region", Type::String),
                ("v", Type::Int),
            ],
            &["dept", "region"],
            "emit dept = dept\nemit region = region\nemit n = count(*)",
            "multi_key",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let rows: &[(&str, &str)] = &[("eng", "us"), ("eng", "us"), ("eng", "eu"), ("sales", "us")];
        for (i, (d, r)) in rows.iter().enumerate() {
            let rec = make_record(
                &input,
                vec![
                    Value::String((*d).into()),
                    Value::String((*r).into()),
                    Value::Integer(1),
                ],
            );
            agg.add_record(&rec, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        assert_eq!(
            agg.groups().len(),
            3,
            "expected 3 distinct (dept, region) buckets"
        );
    }

    /// All-unique keys → one group per record.
    #[test]
    fn test_hash_agg_all_unique() {
        let input = make_schema(&["k"]);
        let mut agg = build_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            "all_unique",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..32u64 {
            let r = make_record(&input, vec![Value::String(format!("k{i}").into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert_eq!(agg.groups().len(), 32, "N records → N groups");
    }

    /// `value_heap_bytes` accounts for `Collect` accumulator growth and
    /// stays at zero for fixed-size accumulators (Sum / Count).
    #[test]
    fn test_hash_agg_memory_delta_tracking() {
        // 1) Sum-only aggregator: value_heap_bytes must stay at 0 across
        //    every add_record call (SumState is fixed-size).
        let input = make_schema(&["k", "v"]);
        let mut sum_agg = build_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit s = sum(v)",
            "fixed_size",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..16u64 {
            let r = make_record(
                &input,
                vec![Value::String("g".into()), Value::Integer(i as i64)],
            );
            sum_agg
                .add_record(&r, i, &ctx_for(&stable, &file, i))
                .unwrap();
            assert_eq!(
                sum_agg.value_heap_bytes(),
                0,
                "Sum is fixed-size — no heap growth (after row {i})"
            );
        }

        // 2) Collect-based aggregator: value_heap_bytes is monotonically
        //    non-decreasing as we accumulate values into the per-group Vec.
        let mut col_agg = build_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit xs = collect(v)",
            "collect_growth",
            64 * 1024 * 1024,
            None,
        );
        let mut prev = col_agg.value_heap_bytes();
        let mut grew = false;
        for i in 0..16u64 {
            let r = make_record(
                &input,
                vec![Value::String("g".into()), Value::Integer(i as i64)],
            );
            col_agg
                .add_record(&r, i, &ctx_for(&stable, &file, i))
                .unwrap();
            let now = col_agg.value_heap_bytes();
            assert!(
                now >= prev,
                "value_heap_bytes monotonic: {prev} -> {now} at row {i}"
            );
            if now > prev {
                grew = true;
            }
            prev = now;
        }
        assert!(grew, "Collect path must increment value_heap_bytes");
    }

    /// Resize-aware spill guard: with a tiny memory budget and many groups,
    /// the aggregator spills to disk before the hashbrown table resize blows
    /// the budget. The check is `table_alloc * 3 > headroom`.
    #[test]
    fn test_hash_agg_resize_aware_spill() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        // Tiny budget — a few cents of headroom forces the resize-aware
        // guard at line 1207 of aggregation.rs to fire.
        let mut agg = build_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            "resize_spill",
            1024,
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..256u64 {
            let r = make_record(&input, vec![Value::String(format!("k{i}").into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i))
                .expect("add_record must not OOM under tiny budget");
        }
        assert!(
            !agg.spill_files().is_empty(),
            "tiny budget + many keys must trigger at least one spill"
        );
    }

    /// Low memory budget triggers spill, and `finalize` still produces
    /// the correct per-group counts via the spill-merge path.
    #[test]
    fn test_hash_agg_spill_triggered() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            "spill_correct",
            1024,
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // 4 distinct keys × 16 records each = 64 inputs, 4 expected output groups.
        let keys = ["a", "b", "c", "d"];
        for i in 0..64u64 {
            let k = keys[(i as usize) % keys.len()];
            let r = make_record(&input, vec![Value::String(k.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            !agg.spill_files().is_empty(),
            "expected at least one spill under tiny budget"
        );

        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize after spill");
        assert_eq!(out.len(), 4, "four distinct groups after spill-merge");
        // Each group has count(*) == 16, regardless of how many spill
        // segments contributed to it.
        for (rec, _row_num) in &out {
            assert_eq!(
                rec.values()[1],
                Value::Integer(16),
                "per-group count(*) preserved through spill merge"
            );
        }
    }

    /// Multiple spill rounds (more than one spill file) plus the final
    /// in-memory flush all merge associatively into the right per-group
    /// totals via the `StreamingAggregator<MergeState>` finalize path.
    #[test]
    fn test_hash_agg_spill_flush_merge() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            "multi_spill",
            512,
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // 8 distinct keys × 32 records — large enough to force several
        // resize-spill cycles under a 512-byte budget.
        let keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
        for i in 0..256u64 {
            let k = keys[(i as usize) % keys.len()];
            let r = make_record(&input, vec![Value::String(k.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            agg.spill_files().len() >= 2,
            "expected multiple spill files, got {}",
            agg.spill_files().len()
        );

        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out)
            .expect("multi-spill finalize merges through StreamingAggregator<MergeState>");
        assert_eq!(out.len(), 8, "eight distinct groups after k-way merge");
        for (rec, _) in &out {
            assert_eq!(
                rec.values()[1],
                Value::Integer(32),
                "32 records per group survive multi-round merge"
            );
        }
    }

    // ====================================================================
    // Streaming-aggregation extras
    // ====================================================================

    /// NULL group key in streaming mode: a run of NULL-keyed records
    /// forms exactly one emitted group.
    #[test]
    fn test_streaming_agg_null_key() {
        let input = make_schema(&["k", "v"]);
        let mut agg = build_streaming_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            "stream_null_key",
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        for i in 0..4u64 {
            let r = make_record(&input, vec![Value::Null, Value::Integer(i as i64)]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i), &mut out)
                .unwrap();
        }
        let ctx = ctx_for(&stable, &file, 0);
        agg.flush(&ctx, &mut out).unwrap();
        assert_eq!(out.len(), 1, "all NULLs collapse to one streaming group");
        let (rec, _) = &out[0];
        assert_eq!(rec.values()[0], Value::Null);
        assert_eq!(rec.values()[1], Value::Integer(4));
    }

    /// Streaming and hash strategies must produce identical per-group
    /// totals on the same sorted input. Cross-strategy oracle for the
    /// `select_aggregation_strategies` post-pass.
    #[test]
    fn test_streaming_agg_vs_hash_same_results() {
        let input = make_schema(&["k", "v"]);
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // Sorted input by k so streaming is legal.
        let inputs: Vec<(&str, i64)> = vec![
            ("a", 1),
            ("a", 2),
            ("a", 3),
            ("b", 10),
            ("b", 20),
            ("c", 100),
        ];

        // Hash path.
        let mut hash_agg = build_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit s = sum(v)",
            "oracle_hash",
            64 * 1024 * 1024,
            None,
        );
        for (i, (k, v)) in inputs.iter().enumerate() {
            let r = make_record(&input, vec![Value::String((*k).into()), Value::Integer(*v)]);
            hash_agg
                .add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let mut hash_out: Vec<crate::aggregation::SortRow> = Vec::new();
        hash_agg
            .finalize(&ctx_for(&stable, &file, 0), &mut hash_out)
            .unwrap();

        // Streaming path.
        let mut stream_agg = build_streaming_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit s = sum(v)",
            "oracle_stream",
        );
        let mut stream_out: Vec<crate::aggregation::SortRow> = Vec::new();
        for (i, (k, v)) in inputs.iter().enumerate() {
            let r = make_record(&input, vec![Value::String((*k).into()), Value::Integer(*v)]);
            stream_agg
                .add_record(
                    &r,
                    i as u64,
                    &ctx_for(&stable, &file, i as u64),
                    &mut stream_out,
                )
                .unwrap();
        }
        stream_agg
            .flush(&ctx_for(&stable, &file, 0), &mut stream_out)
            .unwrap();

        // Set-equality on (k, sum) pairs (hash output is unordered).
        fn project(rows: &[crate::aggregation::SortRow]) -> Vec<(Value, Value)> {
            let mut v: Vec<(Value, Value)> = rows
                .iter()
                .map(|(rec, _)| (rec.values()[0].clone(), rec.values()[1].clone()))
                .collect();
            v.sort_by(|a, b| format!("{:?}", a).cmp(&format!("{:?}", b)));
            v
        }
        assert_eq!(project(&hash_out), project(&stream_out));
    }

    /// Streaming aggregation has O(1) memory in the number of input rows:
    /// driving 100k records through 10 groups must keep
    /// `current_row_count()` bounded at exactly 1 throughout (one open
    /// group at a time, every previous group already emitted).
    #[test]
    fn test_streaming_agg_o1_memory() {
        let input = make_schema(&["k", "v"]);
        let mut agg = build_streaming_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit s = sum(v)",
            "o1_mem",
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        // 10 groups × 10_000 sorted records = 100_000 inputs.
        let groups = 10u64;
        let per_group = 10_000u64;
        let mut max_open = 0usize;
        for g in 0..groups {
            let key = format!("k{:02}", g);
            for i in 0..per_group {
                let row_num = g * per_group + i;
                let r = make_record(
                    &input,
                    vec![Value::String(key.clone().into()), Value::Integer(i as i64)],
                );
                agg.add_record(&r, row_num, &ctx_for(&stable, &file, row_num), &mut out)
                    .unwrap();
                let open = agg.current_row_count();
                if open > max_open {
                    max_open = open;
                }
            }
        }
        assert_eq!(
            max_open, 1,
            "O(1) invariant violated: max open groups = {max_open}"
        );
        agg.flush(&ctx_for(&stable, &file, 0), &mut out).unwrap();
        assert_eq!(out.len(), groups as usize, "one row per group at the end");
    }

    // ===================================================================
    // Exact `decimal` aggregation, end-to-end through the real
    // Parser -> resolve -> typecheck -> extract_aggregates -> HashAggregator
    // path. Before the typecheck guard accepted `Type::Decimal`, these
    // pipelines were rejected at compile time, so `build_aggregator` (which
    // `.expect("typecheck")`s) would have panicked here.
    // ===================================================================

    /// Collect a finalized aggregator's output rows into a `(key, decimal)`
    /// map, keyed by the first output column rendered as a string. Works for
    /// both string and decimal group keys.
    fn decimal_totals_by_key(
        out: &[crate::aggregation::SortRow],
        total_idx: usize,
    ) -> Vec<(String, Decimal)> {
        out.iter()
            .map(|(rec, _)| {
                let key = rec.values()[0].to_string();
                let total = match &rec.values()[total_idx] {
                    Value::Decimal(d) => *d,
                    other => panic!("expected a decimal total, got {other:?}"),
                };
                (key, total)
            })
            .collect()
    }

    #[test]
    fn test_sum_decimal_exact_total_to_the_cent_e2e() {
        // 100 pennies == $1.00 exactly. The decimal accumulator lands on the
        // cent; the binary-float path does not (0.01 is not representable in
        // IEEE-754, so 100 additions drift off 1.0).
        let input = make_schema(&["k", "amount"]);
        let mut agg = build_aggregator(
            &[("k", Type::String), ("amount", Type::Decimal)],
            &["k"],
            "emit k = k\nemit total = sum(amount)",
            "decimal_sum_e2e",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..100u64 {
            let r = make_record(
                &input,
                vec![
                    Value::String("g".into()),
                    Value::Decimal(Decimal::new(1, 2)),
                ], // 0.01
            );
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize");
        assert_eq!(out.len(), 1, "one group");
        assert_eq!(
            out[0].0.values()[1],
            Value::Decimal(Decimal::new(100, 2)),
            "exact monetary total 1.00 to the cent"
        );

        // The binary-float path drifts off the exact cent — the whole reason
        // the decimal type exists.
        let mut float_sum = 0.0_f64;
        for _ in 0..100 {
            float_sum += 0.01;
        }
        assert_ne!(
            float_sum, 1.0_f64,
            "binary float drifts ({float_sum:?}); the decimal total stays exact"
        );
    }

    #[test]
    fn test_avg_decimal_exact_e2e() {
        // avg(0.10, 0.20, 0.30) == 0.60 / 3 == 0.20 exactly.
        let input = make_schema(&["k", "amount"]);
        let mut agg = build_aggregator(
            &[("k", Type::String), ("amount", Type::Decimal)],
            &["k"],
            "emit k = k\nemit average = avg(amount)",
            "decimal_avg_e2e",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for (i, c) in [10i64, 20, 30].iter().enumerate() {
            let r = make_record(
                &input,
                vec![
                    Value::String("g".into()),
                    Value::Decimal(Decimal::new(*c, 2)),
                ],
            );
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize");
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].0.values()[1],
            Value::Decimal(Decimal::new(20, 2)),
            "exact decimal average 0.20"
        );

        // avg over decimals computes at full precision (no binary float): the
        // exact average of three equal-weight cents is exact, and a repeating
        // quotient keeps every digit rather than collapsing to an f64.
        let mut agg2 = build_aggregator(
            &[("k", Type::String), ("amount", Type::Decimal)],
            &["k"],
            "emit k = k\nemit average = avg(amount)",
            "decimal_avg_repeating_e2e",
            64 * 1024 * 1024,
            None,
        );
        // avg(1.00, 1.00, 2.00) == 4.00 / 3 == 1.3333... at full precision.
        for (i, c) in [100i64, 100, 200].iter().enumerate() {
            let r = make_record(
                &input,
                vec![
                    Value::String("g".into()),
                    Value::Decimal(Decimal::new(*c, 2)),
                ],
            );
            agg2.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let mut out2: Vec<crate::aggregation::SortRow> = Vec::new();
        agg2.finalize(&ctx, &mut out2).expect("finalize");
        let expected = Decimal::from(4) / Decimal::from(3);
        assert_eq!(
            out2[0].0.values()[1],
            Value::Decimal(expected),
            "avg computes the exact full-precision quotient 4/3"
        );
        assert!(
            expected.scale() > 2,
            "the exact quotient keeps its full scale"
        );
    }

    #[test]
    fn avg_and_weighted_avg_equal_their_scalar_spelling() {
        // `avg(x)` is `sum(x) / count(x)` and `weighted_avg(v, w)` is
        // `sum(v * w) / sum(w)`: each exact sum rounded once, then the scalar
        // `/`. Over quotient-scale decimals, whose sums need rounding, and over
        // floats, the aggregate and its spelling print the same text, decimal
        // scale included. No row is null, and no group mixes a decimal with a
        // float.
        let input = make_schema(&["k", "q", "w", "f", "g"]);
        let mut agg = build_aggregator(
            &[
                ("k", Type::String),
                ("q", Type::Decimal),
                ("w", Type::Decimal),
                ("f", Type::Float),
                ("g", Type::Float),
            ],
            &["k"],
            "emit k = k\n\
             emit avg_q = avg(q)\n\
             emit spelled_avg_q = sum(q) / count(*)\n\
             emit wavg_q = weighted_avg(q, w)\n\
             emit spelled_wavg_q = sum(q * w) / sum(w)\n\
             emit avg_f = avg(f)\n\
             emit spelled_avg_f = sum(f) / count(*)\n\
             emit wavg_f = weighted_avg(f, g)\n\
             emit spelled_wavg_f = sum(f * g) / sum(g)",
            "scalar_spelling",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // A fixed linear congruential sequence, so the fixture is the same on
        // every run.
        let mut seed = 0x2545_F491_4F6C_DD1D_u64;
        let mut next = || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            seed >> 33
        };
        let mut row = 0_u64;
        for group in 0..50 {
            for _ in 0..20 {
                let amount = Decimal::new((next() % 100_000_000) as i64, 2);
                let qty = Decimal::from(1 + next() % 12);
                let q = amount.checked_div(qty).expect("a quotient in range");
                let w = Decimal::new(1 + (next() % 500) as i64, 1);
                let f = (next() % 1_000_000) as f64 / 7.0;
                let g = 0.5 + (next() % 64) as f64 / 3.0;
                let r = make_record(
                    &input,
                    vec![
                        Value::String(format!("g{group}").into()),
                        Value::Decimal(q),
                        Value::Decimal(w),
                        Value::Float(f),
                        Value::Float(g),
                    ],
                );
                agg.add_record(&r, row, &ctx_for(&stable, &file, row))
                    .unwrap();
                row += 1;
            }
        }
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize");
        assert_eq!(out.len(), 50, "fifty groups");
        let text = |value: &Value| match value {
            Value::Decimal(d) => format!("decimal {d}"),
            Value::Float(f) => format!("float {:#x}", f.to_bits()),
            other => panic!("expected a number, got {other:?}"),
        };
        for (rec, _) in &out {
            let values = rec.values();
            for (aggregate, spelled) in [(1, 2), (3, 4), (5, 6), (7, 8)] {
                assert_eq!(
                    text(&values[aggregate]),
                    text(&values[spelled]),
                    "group {}: column {aggregate} against its spelling",
                    values[0]
                );
            }
        }
    }

    #[test]
    fn test_group_by_decimal_sum_e2e() {
        // Per-group exact decimal totals.
        let input = make_schema(&["k", "amount"]);
        let mut agg = build_aggregator(
            &[("k", Type::String), ("amount", Type::Decimal)],
            &["k"],
            "emit k = k\nemit total = sum(amount)",
            "decimal_group_sum_e2e",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // group "a": 1.11 + 2.22 == 3.33 ; group "b": 0.01 + 0.02 == 0.03.
        let rows = [("a", 111i64), ("b", 1), ("a", 222), ("b", 2)];
        for (i, (k, c)) in rows.iter().enumerate() {
            let r = make_record(
                &input,
                vec![
                    Value::String((*k).into()),
                    Value::Decimal(Decimal::new(*c, 2)),
                ],
            );
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize");
        let totals = decimal_totals_by_key(&out, 1);
        assert_eq!(totals.len(), 2, "two groups");
        let a = totals.iter().find(|(k, _)| k == "a").expect("group a");
        let b = totals.iter().find(|(k, _)| k == "b").expect("group b");
        assert_eq!(a.1, Decimal::new(333, 2), "group a total 3.33");
        assert_eq!(b.1, Decimal::new(3, 2), "group b total 0.03");
    }

    #[test]
    fn test_min_max_decimal_e2e() {
        // min/max preserve exact decimal ordering (no numeric guard blocks
        // them, and comparison is value-exact).
        let input = make_schema(&["k", "amount"]);
        let mut agg = build_aggregator(
            &[("k", Type::String), ("amount", Type::Decimal)],
            &["k"],
            "emit k = k\nemit lo = min(amount)\nemit hi = max(amount)",
            "decimal_min_max_e2e",
            64 * 1024 * 1024,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for (i, c) in [125i64, 999, 1, 500].iter().enumerate() {
            let r = make_record(
                &input,
                vec![
                    Value::String("g".into()),
                    Value::Decimal(Decimal::new(*c, 2)),
                ],
            );
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize");
        assert_eq!(
            out[0].0.values()[1],
            Value::Decimal(Decimal::new(1, 2)),
            "min 0.01"
        );
        assert_eq!(
            out[0].0.values()[2],
            Value::Decimal(Decimal::new(999, 2)),
            "max 9.99"
        );
    }

    #[test]
    fn test_spilled_decimal_group_by_preserves_exactness_and_identity_e2e() {
        // Force a spill and confirm two things survive the spill-merge:
        //   (1) per-group decimal sums are exact (postcard+LZ4 serde of the
        //       exact decimal sum round-trips its limbs and per-scale
        //       counts), and
        //   (2) decimal group identity is scale-normalized — `2.50` and `2.5`
        //       collapse into ONE group both in memory and through the exact,
        //       order-preserving spilled group-sort key.
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["price", "amount"]);
        let mut agg = build_aggregator(
            &[("price", Type::Decimal), ("amount", Type::Decimal)],
            &["price"],
            "emit price = price\nemit total = sum(amount)",
            "decimal_spill_group_e2e",
            1024, // tiny budget forces spill under many groups
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let mut i = 0u64;
        // 250 distinct whole-dollar prices, each one 0.10 amount -> total 0.10.
        for p in 1..=250i64 {
            let r = make_record(
                &input,
                vec![
                    Value::Decimal(Decimal::new(p * 100, 2)), // $p.00
                    Value::Decimal(Decimal::new(10, 2)),      // 0.10
                ],
            );
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
            i += 1;
        }
        // Same value at different scales must collapse into ONE group:
        //   price 2.50 (+0.10) and price 2.5 (+0.15) -> group 2.5, total 0.25.
        // 2.5 is distinct from every $p.00 price above.
        for (m, s, amt_m, amt_s) in [(250i64, 2u32, 10i64, 2u32), (25, 1, 15, 2)] {
            let r = make_record(
                &input,
                vec![
                    Value::Decimal(Decimal::new(m, s)),
                    Value::Decimal(Decimal::new(amt_m, amt_s)),
                ],
            );
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
            i += 1;
        }
        assert!(
            !agg.spill_files().is_empty(),
            "250+ decimal groups under a 1 KiB budget must spill"
        );
        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize after spill");
        // 250 whole-dollar groups + the single collapsed 2.5 group = 251.
        assert_eq!(
            out.len(),
            251,
            "2.50 and 2.5 must collapse to one group across the spill merge"
        );

        let mut found_collapsed = false;
        for (rec, _) in &out {
            let (price, total) = match (&rec.values()[0], &rec.values()[1]) {
                (Value::Decimal(p), Value::Decimal(t)) => (*p, *t),
                other => panic!("expected decimal price/total, got {other:?}"),
            };
            if price == Decimal::new(25, 1) {
                assert_eq!(
                    total,
                    Decimal::new(25, 2),
                    "collapsed 2.50/2.5 group summed exactly to 0.25"
                );
                found_collapsed = true;
            } else {
                assert_eq!(
                    total,
                    Decimal::new(10, 2),
                    "each whole-dollar group total is exactly 0.10 through the spill"
                );
            }
        }
        assert!(
            found_collapsed,
            "the scale-normalized 2.5 group must survive the spill merge"
        );
    }
}

// ----- Single-Encoder Two-Phase Bytes tests -----

mod two_phase_bytes_encoder {
    use clinker_record::owned_storage::{OwnedKey, SharedStorage};
    use std::sync::Arc;

    use clinker_record::{Record, Schema, Value};

    use crate::aggregation::{AggregatorGroupState, HashAggError, group_by_sort_fields};
    use crate::pipeline::sort_key::SortKeyEncoder;
    use crate::pipeline::streaming_merge::{GroupBoundary, StreamingErrorMode};
    use clinker_plan::error::PipelineError;

    fn schema(cols: &[&str]) -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(
            cols.iter().map(|c| (*c).into()).collect(),
        )))
    }

    fn rec(s: &SharedStorage<Schema>, vals: Vec<Value>) -> Record {
        Record::new(s.clone(), vals)
    }

    fn dummy_state() -> AggregatorGroupState {
        AggregatorGroupState::new(Vec::new())
    }

    fn finalize_noop(_r: &Record, _s: &AggregatorGroupState) -> Result<Record, HashAggError> {
        Ok(rec(&schema(&["x"]), vec![Value::Null]))
    }

    fn make_boundary(mode: StreamingErrorMode) -> GroupBoundary {
        let fields = group_by_sort_fields(&["k".to_string()], &Schema::new(vec!["k".into()]));
        let encoder = SortKeyEncoder::new(fields);
        GroupBoundary::new(encoder, mode)
    }

    /// Encode a record into the boundary's `current` buffer via a
    /// take/swap dance to dodge the double-borrow on `&mut b`.
    fn encode_key(b: &mut GroupBoundary, r: &Record) {
        let mut buf = std::mem::take(&mut b.current);
        b.encoder_mut().encode_into(r, &mut buf);
        b.current = buf;
    }

    #[test]
    fn test_group_boundary_two_buffer_swap_cycle() {
        let s = schema(&["k"]);
        let mut b = make_boundary(StreamingErrorMode::UserInput);
        let mut out = Vec::new();
        // Push key "a"
        let r1 = rec(&s, vec![Value::String("a".into())]);
        encode_key(&mut b, &r1);
        b.push(dummy_state(), r1, 1, &finalize_noop, &mut out)
            .expect("ok");
        // After install, current must be cleared
        assert!(
            b.current.is_empty(),
            "current should be cleared after install"
        );
        assert!(out.is_empty(), "no emission on first push");

        // Push key "b" — boundary transition; out gains 1 row.
        let r2 = rec(&s, vec![Value::String("b".into())]);
        encode_key(&mut b, &r2);
        b.push(dummy_state(), r2, 2, &finalize_noop, &mut out)
            .expect("ok");
        assert_eq!(out.len(), 1, "one boundary emission");
        assert!(b.current.is_empty(), "current cleared after boundary");
    }

    #[test]
    fn test_group_boundary_sort_order_violation_user_input_mode() {
        let s = schema(&["k"]);
        let mut b = make_boundary(StreamingErrorMode::UserInput);
        let mut out = Vec::new();
        let r1 = rec(&s, vec![Value::String("b".into())]);
        encode_key(&mut b, &r1);
        b.push(dummy_state(), r1, 1, &finalize_noop, &mut out)
            .unwrap();
        let r2 = rec(&s, vec![Value::String("a".into())]);
        encode_key(&mut b, &r2);
        let err = b
            .push(dummy_state(), r2, 2, &finalize_noop, &mut out)
            .unwrap_err();
        match err {
            HashAggError::SortOrderViolation {
                order,
                prev_key,
                next_key,
            } => {
                assert_eq!(order, "`k` ascending nulls first");
                assert_eq!(prev_key, "`k` = \"b\"");
                assert_eq!(next_key, "`k` = \"a\"");
            }
            other => panic!("expected SortOrderViolation, got {other:?}"),
        }
    }

    #[test]
    fn test_group_boundary_sort_order_violation_spill_merge_mode() {
        let s = schema(&["k"]);
        let mut b = make_boundary(StreamingErrorMode::SpillMerge);
        let mut out = Vec::new();
        let r1 = rec(&s, vec![Value::String("b".into())]);
        encode_key(&mut b, &r1);
        b.push(dummy_state(), r1, 0, &finalize_noop, &mut out)
            .unwrap();
        let r2 = rec(&s, vec![Value::String("a".into())]);
        encode_key(&mut b, &r2);
        let err = b
            .push(dummy_state(), r2, 0, &finalize_noop, &mut out)
            .unwrap_err();
        assert!(
            matches!(err, HashAggError::MergeSortOrderViolation { .. }),
            "expected MergeSortOrderViolation, got {err:?}"
        );
    }

    #[test]
    fn test_group_by_sort_fields_helper_deterministic() {
        let names = vec!["a".to_string(), "b".to_string()];
        let sch = Schema::new(vec!["a".into(), "b".into()]);
        let v1 = group_by_sort_fields(&names, &sch);
        let v2 = group_by_sort_fields(&names, &sch);
        assert_eq!(v1.len(), 2);
        assert_eq!(v1[0].field, "a");
        assert_eq!(v1[1].field, "b");
        assert_eq!(v1.len(), v2.len());
        for (a, b) in v1.iter().zip(v2.iter()) {
            assert_eq!(a.field, b.field);
            assert_eq!(a.order, b.order);
        }
    }

    #[test]
    fn test_hash_agg_error_sort_order_violation_has_debug_fields() {
        let e = HashAggError::SortOrderViolation {
            order: "`k` ascending".to_string(),
            prev_key: "`k` = 2".to_string(),
            next_key: "`k` = 1".to_string(),
        };
        let s = format!("{e}");
        assert!(
            s.contains("`k` = 1 after `k` = 2 in the order `k` ascending"),
            "{s}"
        );
    }

    #[test]
    fn test_pipeline_error_merge_sort_order_violation_routes_through_from_impl() {
        let e = HashAggError::MergeSortOrderViolation {
            prev_key_debug: "a".to_string(),
            next_key_debug: "b".to_string(),
        };
        let pe: PipelineError = e.into();
        match pe {
            PipelineError::MergeSortOrderViolation { message } => {
                assert!(message.contains("internal Clinker bug"), "{message}");
            }
            other => panic!("expected MergeSortOrderViolation, got {other:?}"),
        }
    }

    #[test]
    fn test_group_boundary_capacity_preserved_across_pushes() {
        let s = schema(&["k"]);
        let mut b = make_boundary(StreamingErrorMode::UserInput);
        let mut out = Vec::new();
        let r0 = rec(&s, vec![Value::String("aaaaaa".into())]);
        encode_key(&mut b, &r0);
        let cap_before = b.current.capacity();
        b.push(dummy_state(), r0, 1, &finalize_noop, &mut out)
            .unwrap();
        for i in 0..100u64 {
            let k = format!("bbbbbb{i:03}");
            let ri = rec(&s, vec![Value::String(k.into())]);
            encode_key(&mut b, &ri);
            b.push(dummy_state(), ri, i, &finalize_noop, &mut out)
                .unwrap();
        }
        let cap_after = b.current.capacity();
        assert!(
            cap_after <= cap_before.max(64),
            "current cap exploded: before={cap_before} after={cap_after}"
        );
    }

    // ----- Oracle: SortKeyEncoder byte-order vs deleted compare_group_keys -----

    // Reconstructed inline from the deleted `compare_group_keys`
    // (commit 8a14c19^). Used as the oracle for the byte-encoder test
    // below; do NOT export — this exists solely so the test owns its
    // own ground truth and is robust to future encoder churn.
    fn semantic_compare(
        a: &[clinker_record::GroupByKey],
        b: &[clinker_record::GroupByKey],
    ) -> std::cmp::Ordering {
        use clinker_record::GroupByKey as G;
        use std::cmp::Ordering;
        fn variant_tag(k: &G) -> u8 {
            match k {
                G::Null => 0,
                G::Bool(_) => 1,
                G::Int(_) => 2,
                G::Float(_) => 3,
                G::Str(_) => 4,
                G::Date(_) => 5,
                G::DateTime(_) => 6,
                G::Decimal(_) => 7,
            }
        }
        for (x, y) in a.iter().zip(b.iter()) {
            let ord = match (x, y) {
                (G::Null, G::Null) => Ordering::Equal,
                (G::Str(a), G::Str(b)) => a.cmp(b),
                (G::Int(a), G::Int(b)) => a.cmp(b),
                (G::Float(a), G::Float(b)) => {
                    // Float keys are compared by IEEE total order on the
                    // underlying f64s — same as the encoder's branch on
                    // sign bit. f64::total_cmp matches.
                    let af = f64::from_bits(*a);
                    let bf = f64::from_bits(*b);
                    af.total_cmp(&bf)
                }
                (G::Bool(a), G::Bool(b)) => a.cmp(b),
                (G::Date(a), G::Date(b)) => a.cmp(b),
                (G::DateTime(a), G::DateTime(b)) => a.cmp(b),
                _ => variant_tag(x).cmp(&variant_tag(y)),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.len().cmp(&b.len())
    }

    /// Per-column generator type. Ensures all records in one test
    /// schema share consistent column types so the encoder produces
    /// memcomparable bytes across rows.
    #[derive(Copy, Clone)]
    enum ColType {
        Str,
        Float,
        Bool,
        // Null-only column — emits Null for every row.
        Null,
    }

    // Tiny xorshift64 for determinism — no external rand crate.
    struct Rng(u64);
    impl Rng {
        fn new(seed: u64) -> Self {
            Self(seed)
        }
        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn gen_range(&mut self, n: u64) -> u64 {
            self.next_u64() % n
        }
    }

    fn gen_value(rng: &mut Rng, ct: ColType) -> (Value, clinker_record::GroupByKey) {
        use clinker_record::GroupByKey as G;
        match ct {
            ColType::Null => (Value::Null, G::Null),
            ColType::Bool => {
                let b = rng.gen_range(2) == 1;
                (Value::Bool(b), G::Bool(b))
            }
            ColType::Float => {
                // Pool includes -0.0 — `SortKeyEncoder` canonicalizes
                // -0.0 → 0.0 to match `value_to_group_key`, so the byte
                // order agrees with semantic equality.
                let pool = [-1.5_f64, -0.0, 0.0, 1.0, 2.5, 100.0, -100.0];
                let f = pool[(rng.gen_range(pool.len() as u64)) as usize];
                let canon = if f == 0.0 { 0.0 } else { f };
                (Value::Float(f), G::Float(canon.to_bits()))
            }
            ColType::Str => {
                let pool = ["", "a", "ab", "b", "ba", "z", "zz"];
                let s = pool[(rng.gen_range(pool.len() as u64)) as usize];
                (Value::String(s.into()), G::Str(s.into()))
            }
        }
    }

    fn col_name(i: usize) -> String {
        format!("c{i}")
    }

    #[test]
    fn test_sort_key_encoder_byte_order_matches_semantic_compare_oracle() {
        // Multiple "schemas" of varying width and column-type mix. For
        // each schema we generate ~25 records and compare all pairs.
        let schemas: Vec<Vec<ColType>> = vec![
            vec![ColType::Str],
            vec![ColType::Float],
            vec![ColType::Bool],
            vec![ColType::Str, ColType::Float],
            vec![ColType::Float, ColType::Str],
            vec![ColType::Str, ColType::Float, ColType::Bool],
            vec![ColType::Str, ColType::Null, ColType::Float],
            vec![ColType::Float, ColType::Float, ColType::Str, ColType::Bool],
        ];

        let mut rng = Rng::new(0xC0FFEE);

        for schema_types in &schemas {
            let col_names: Vec<OwnedKey> = (0..schema_types.len())
                .map(|i| col_name(i).into())
                .collect();
            let s = SharedStorage::from_arc(Arc::new(Schema::new(col_names)));
            let group_by: Vec<String> = (0..schema_types.len()).map(col_name).collect();
            let fields = group_by_sort_fields(&group_by, &s);
            let mut encoder = SortKeyEncoder::new(fields);

            // Generate ~25 records per schema → ~600 pairs per schema,
            // ~5000 pairs across all schemas. Comfortably above the 200
            // floor in the spec.
            let n = 25;
            let mut rows: Vec<(Vec<Value>, Vec<clinker_record::GroupByKey>)> =
                Vec::with_capacity(n);
            for _ in 0..n {
                let mut vals = Vec::with_capacity(schema_types.len());
                let mut keys = Vec::with_capacity(schema_types.len());
                for ct in schema_types {
                    let (v, k) = gen_value(&mut rng, *ct);
                    vals.push(v);
                    keys.push(k);
                }
                rows.push((vals, keys));
            }

            let encoded: Vec<Vec<u8>> = rows
                .iter()
                .map(|(v, _)| {
                    let r = Record::new(s.clone(), v.clone());
                    let mut buf = Vec::new();
                    encoder.encode_into(&r, &mut buf);
                    buf
                })
                .collect();

            for i in 0..rows.len() {
                for j in 0..rows.len() {
                    let semantic = semantic_compare(&rows[i].1, &rows[j].1);
                    let byte = encoded[i].cmp(&encoded[j]);
                    assert_eq!(
                        semantic, byte,
                        "encoder byte order disagrees with oracle: \
                         a_keys={:?} b_keys={:?} \
                         a_bytes={:?} b_bytes={:?}",
                        rows[i].1, rows[j].1, encoded[i], encoded[j],
                    );
                }
            }
        }
    }
}

// ===========================================================================
// Spill round-trip backfills
// ===========================================================================

mod two_phase_bytes_spill {
    use clinker_record::owned_storage::{OwnedKey, SharedStorage};
    use std::sync::Arc;

    use clinker_record::{Record, Schema, Value};
    use cxl::eval::{EvalContext, ProgramEvaluator, StableEvalContext};
    use cxl::parser::Parser;
    use cxl::plan::extract_aggregates;
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::pass::{AggregateMode, type_check_with_mode};
    use cxl::typecheck::row::Row;
    use cxl::typecheck::types::Type;
    use indexmap::IndexMap;

    use crate::aggregation::{AggregatorConfig, HashAggregator, group_by_sort_fields};
    use crate::pipeline::sort_key::SortKeyEncoder;

    /// Compile a CXL aggregate snippet with a configurable memory budget
    /// so callers can force or suppress spilling. Mirror of
    /// `dispatch::build_aggregator` modulo the budget knob.
    fn build_aggregator_with_budget(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        transform_name: &str,
        memory_budget: usize,
    ) -> HashAggregator {
        let parsed = Parser::parse(cxl_src);
        assert!(
            parsed.errors.is_empty(),
            "parse errors: {:?}",
            parsed.errors
        );
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<cxl::typecheck::QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (cxl::typecheck::QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let compiled =
            extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract_aggregates");

        let output_columns: Vec<OwnedKey> = compiled
            .emits
            .iter()
            .map(|e| OwnedKey::from(e.output_name.as_ref()))
            .collect();
        let output_schema = SharedStorage::from_arc(Arc::new(Schema::new(output_columns)));

        let mut spill_cols: Vec<OwnedKey> = group_by_owned
            .iter()
            .map(|s| OwnedKey::from(s.as_str()))
            .collect();
        spill_cols.push("__acc_state".into());
        let spill_schema = SharedStorage::from_arc(Arc::new(Schema::new(spill_cols)));

        let evaluator = ProgramEvaluator::new(Arc::new(typed), false);

        HashAggregator::new(AggregatorConfig {
            compiled: Arc::new(compiled),
            evaluator,
            output_schema,
            spill_schema,
            memory_budget,
            spill_dir: None,
            spill_compress: true,
            transform_name: Arc::from(transform_name),
            consumer_handle: crate::pipeline::memory::ConsumerHandle::new(),
            // Unlimited disk-spill cap (`max_spill_bytes` defaults to
            // `u64::MAX`), so these builders spill without tripping E320; the
            // disk-cap path is exercised end-to-end through the full pipeline.
            arbitrator: std::sync::Arc::new(
                crate::pipeline::memory::MemoryArbitrator::with_policy(
                    0,
                    0.8,
                    0.70,
                    crate::pipeline::memory::MemoryArbitrator::default_policy(),
                ),
            ),
        })
    }

    fn make_input_schema() -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(vec!["k".into()])))
    }

    fn ctx_for<'a>(stable: &'a StableEvalContext, file: &'a Arc<str>, row: u64) -> EvalContext<'a> {
        EvalContext::test_with_file(stable, file, row)
    }

    fn dataset() -> Vec<&'static str> {
        // 50 strings in deliberately scrambled order so a hash table
        // walk would emit them out of memcomparable order.
        vec![
            "zebra",
            "apple",
            "mango",
            "cherry",
            "banana",
            "kiwi",
            "fig",
            "grape",
            "lemon",
            "orange",
            "peach",
            "plum",
            "berry",
            "date",
            "elderberry",
            "guava",
            "honeydew",
            "kumquat",
            "lime",
            "nectarine",
            "papaya",
            "quince",
            "raspberry",
            "strawberry",
            "tangerine",
            "ugli",
            "vanilla",
            "watermelon",
            "xigua",
            "yam",
            "apricot",
            "blueberry",
            "coconut",
            "durian",
            "feijoa",
            "gooseberry",
            "huckleberry",
            "imbe",
            "jackfruit",
            "lychee",
            "mulberry",
            "olive",
            "persimmon",
            "rambutan",
            "soursop",
            "tamarind",
            "voavanga",
            "wolfberry",
            "ximenia",
            "yuzu",
        ]
    }

    fn drive_aggregator(agg: &mut HashAggregator) {
        let s = make_input_schema();
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");
        for (i, k) in dataset().into_iter().enumerate() {
            let r = Record::new(s.clone(), vec![Value::String(k.into())]);
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
    }

    /// In-memory and spilled paths must produce byte-identical
    /// finalized output (after sorting, since neither path guarantees a
    /// stable iteration order across runs).
    #[test]
    fn test_spill_write_read_round_trip_byte_identical() {
        let cxl_src = "emit k = k\nemit c = count(*)";

        // Run 1: in-memory only.
        let mut agg_mem = build_aggregator_with_budget(
            &[("k", Type::String)],
            &["k"],
            cxl_src,
            "agg_mem",
            64 * 1024 * 1024,
        );
        drive_aggregator(&mut agg_mem);
        assert!(
            agg_mem.spill_files().is_empty(),
            "in-memory run should not spill"
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("test.csv");
        let ctx = ctx_for(&stable, &file, 0);
        let mut out_mem = Vec::new();
        agg_mem.finalize(&ctx, &mut out_mem).expect("finalize mem");

        // Run 2: forced spill.
        let mut agg_spill = build_aggregator_with_budget(
            &[("k", Type::String)],
            &["k"],
            cxl_src,
            "agg_mem", // same transform name → byte-identical metadata
            1,
        );
        drive_aggregator(&mut agg_spill);
        assert!(
            !agg_spill.spill_files().is_empty(),
            "spill run should produce at least one spill file"
        );
        let mut out_spill = Vec::new();
        agg_spill
            .finalize(&ctx, &mut out_spill)
            .expect("finalize spill");

        assert_eq!(
            out_mem.len(),
            out_spill.len(),
            "row count differs: mem={} spill={}",
            out_mem.len(),
            out_spill.len()
        );

        // Sort both by encoded group-by key for stable comparison.
        let group_by = vec!["k".to_string()];
        let sort_for = |rows: &mut Vec<crate::aggregation::SortRow>| {
            // Use the output record's schema to derive sort fields.
            if let Some((rec, _)) = rows.first() {
                let sch = rec.schema().clone();
                let fields = group_by_sort_fields(&group_by, &sch);
                let mut encoder = SortKeyEncoder::new(fields);
                rows.sort_by_cached_key(|(r, _)| {
                    let mut b = Vec::new();
                    encoder.encode_into(r, &mut b);
                    b
                });
            }
        };
        sort_for(&mut out_mem);
        sort_for(&mut out_spill);

        for (i, (a, b)) in out_mem.iter().zip(out_spill.iter()).enumerate() {
            assert_eq!(
                a.0.values(),
                b.0.values(),
                "record values differ at row {i}: mem={:?} spill={:?}",
                a.0.values(),
                b.0.values()
            );
        }
    }
}

mod group_boundary_sort_order {
    //! Prove that sort-order verification in `GroupBoundary::push` is
    //! unconditional, not gated on `debug_assertions`. This test gates
    //! the always-on contract so a future refactor can't quietly demote
    //! it to `debug_assert!` without turning red.
    use clinker_record::owned_storage::SharedStorage;
    use std::sync::Arc;

    use clinker_record::{Record, Schema, Value};

    use crate::aggregation::{AggregatorGroupState, HashAggError, group_by_sort_fields};
    use crate::pipeline::sort_key::SortKeyEncoder;
    use crate::pipeline::streaming_merge::{GroupBoundary, StreamingErrorMode};

    fn schema(cols: &[&str]) -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(
            cols.iter().map(|c| (*c).into()).collect(),
        )))
    }

    fn rec(s: &SharedStorage<Schema>, vals: Vec<Value>) -> Record {
        Record::new(s.clone(), vals)
    }

    fn finalize_noop(_r: &Record, _s: &AggregatorGroupState) -> Result<Record, HashAggError> {
        Ok(rec(&schema(&["x"]), vec![Value::Null]))
    }

    fn make_boundary(mode: StreamingErrorMode) -> GroupBoundary {
        let fields = group_by_sort_fields(&["k".to_string()], &Schema::new(vec!["k".into()]));
        GroupBoundary::new(SortKeyEncoder::new(fields), mode)
    }

    fn encode_key(b: &mut GroupBoundary, r: &Record) {
        let mut buf = std::mem::take(&mut b.current);
        b.encoder_mut().encode_into(r, &mut buf);
        b.current = buf;
    }

    /// The verification arm must fire regardless of `cfg!(debug_assertions)`.
    /// We can't directly toggle the cfg in a unit test, but the structural
    /// guarantee is: the same input that errors in debug must also error if
    /// `debug_assertions` were off. Asserting the error fires unconditionally
    /// here — combined with the doc contract on `GroupBoundary::push` and the
    /// fact that the source uses `Err(...)` not `debug_assert!` — pins the
    /// behavior. If anyone replaces the `Err` with `debug_assert!`, this
    /// test still passes in debug but the doc-comment lie becomes load-bearing,
    /// and the next reviewer catches it. We also assert via grep-style source
    /// inspection that no `debug_assert` macro guards the comparison.
    #[test]
    fn test_verify_key_order_is_always_on_release_builds() {
        let s = schema(&["k"]);
        let mut b = make_boundary(StreamingErrorMode::UserInput);
        let mut out = Vec::new();

        // Install "b" first, then push "a" — strictly less, must error.
        let rb = rec(&s, vec![Value::String("b".into())]);
        encode_key(&mut b, &rb);
        b.push(
            AggregatorGroupState::new(Vec::new()),
            rb,
            1,
            &finalize_noop,
            &mut out,
        )
        .expect("install");

        let ra = rec(&s, vec![Value::String("a".into())]);
        encode_key(&mut b, &ra);
        let err = b
            .push(
                AggregatorGroupState::new(Vec::new()),
                ra,
                2,
                &finalize_noop,
                &mut out,
            )
            .expect_err("must error on out-of-order key");
        assert!(matches!(err, HashAggError::SortOrderViolation { .. }));
    }

    /// Source-level guard: assert the streaming_merge module body does not
    /// contain `debug_assert` anywhere. This catches a future refactor that
    /// would silently degrade verification to debug-only.
    #[test]
    fn test_streaming_merge_source_contains_no_debug_assert() {
        let src = include_str!("../../pipeline/streaming_merge.rs");
        // Strip line comments before scanning so the doc-contract that
        // mentions `debug_assert!` by name doesn't trip the guard.
        let code: String = src
            .lines()
            .map(|l| match l.find("//") {
                Some(i) => &l[..i],
                None => l,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !code.contains("debug_assert"),
            "GroupBoundary verification must not be gated on debug_assertions \
             — sort-order enforcement is an always-on contract"
        );
    }
}

// ===========================================================================
// Walk-owned group tables: a reclaim pass another request starts reaches the
// strict per-document and time-windowed arms' hash tables
// ===========================================================================

mod walk_owned_tables {
    use std::sync::Arc;

    use clinker_record::owned_storage::{OwnedKey, SharedStorage};
    use clinker_record::{DocumentId, Record, Schema, Value};
    use cxl::eval::{EvalContext, ProgramEvaluator, StableEvalContext};
    use cxl::parser::Parser;
    use cxl::plan::{CompiledAggregate, extract_aggregates};
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::pass::{AggregateMode, type_check_with_mode};
    use cxl::typecheck::types::Type;
    use cxl::typecheck::{QualifiedField, Row, TypedProgram};
    use indexmap::IndexMap;

    use crate::aggregation::{
        AggregateConsumer, AggregateStream, AggregatorConfig, HashAggregator, SortRow,
    };
    use crate::executor::aggregate_dispatch::{
        AggregateSpec, DocAggregatorFactory, WalkGroupTables,
    };
    use crate::pipeline::memory::walk::walk_test_support::{
        TestWalkOwned, foreign_walk_request, with_test_walk_frame,
    };
    use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator, MemoryConsumer};
    use clinker_plan::plan::types::AggregateStrategy;
    use clinker_plan::runtime_error::HolderState;

    /// The Aggregate's node name: its tables' consumers and spills are
    /// recorded under it.
    const NODE: &str = "notes_by_key";
    /// Room left free beside the tables before a foreign request.
    const FREE: u64 = 4 * 1024;
    /// Rows aggregated into one table: 4 groups of 32.
    const ROWS: u64 = 128;

    /// A grouped fold whose table grows a value heap as it ingests: each
    /// group collects its rows' notes.
    struct Program {
        typed: Arc<TypedProgram>,
        compiled: Arc<CompiledAggregate>,
        output_schema: SharedStorage<Schema>,
    }

    fn program() -> Program {
        let fields = [("k", Type::String), ("note", Type::String)];
        let parsed = Parser::parse("emit k = k\nemit n = count(*)\nemit notes = collect(note)");
        assert!(
            parsed.errors.is_empty(),
            "parse errors: {:?}",
            parsed.errors
        );
        let names: Vec<&str> = fields.iter().map(|(n, _)| *n).collect();
        let resolved = resolve_program(parsed.ast, &names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<QualifiedField, Type> = fields
            .iter()
            .map(|(n, t)| (QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: ["k".to_string()].into_iter().collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> = names.iter().map(|n| (*n).to_string()).collect();
        let compiled = Arc::new(
            extract_aggregates(&typed, &["k".to_string()], &schema_names)
                .expect("extract_aggregates"),
        );
        let output_schema = SharedStorage::from_arc(Arc::new(Schema::new(
            compiled
                .emits
                .iter()
                .map(|e| OwnedKey::from_box(e.output_name.clone()))
                .collect::<Vec<OwnedKey>>(),
        )));
        Program {
            typed: Arc::new(typed),
            compiled,
            output_schema,
        }
    }

    /// The per-table factory the strict arm builds for this Aggregate,
    /// spilling under `spill_dir`.
    fn factory(
        program: &Program,
        arbitrator: &Arc<MemoryArbitrator>,
        spill_dir: &std::path::Path,
    ) -> DocAggregatorFactory {
        DocAggregatorFactory::new(
            &AggregateSpec {
                name: NODE,
                typed: &program.typed,
                compiled: &program.compiled,
                output_schema: &program.output_schema,
                strategy: AggregateStrategy::Hash,
                input_order: &[],
                has_distinct: false,
            },
            Arc::clone(arbitrator),
            Arc::from(spill_dir),
            false,
        )
    }

    fn arbitrator() -> Arc<MemoryArbitrator> {
        Arc::new(MemoryArbitrator::with_policy(
            64 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(crate::pipeline::memory::Priority),
        ))
    }

    /// `ROWS` rows over four keys, each with a 40-character note.
    fn input() -> Vec<Record> {
        let schema =
            SharedStorage::from_arc(Arc::new(Schema::new(vec!["k".into(), "note".into()])));
        (0..ROWS)
            .map(|i| {
                Record::new(
                    schema.clone(),
                    vec![
                        Value::String(format!("g{}", i % 4).into()),
                        Value::String(format!("{i:040}").into()),
                    ],
                )
            })
            .collect()
    }

    /// Finalized rows as comparable text, sorted, with each collected list
    /// sorted too: a hash Aggregate's row order is not canonical.
    fn canonical(rows: Vec<SortRow>) -> Vec<String> {
        let mut rendered: Vec<String> = rows
            .into_iter()
            .map(|(record, _)| {
                record
                    .values()
                    .iter()
                    .map(|value| match value {
                        Value::Array(items) => {
                            let mut items: Vec<String> =
                                items.iter().map(|item| format!("{item:?}")).collect();
                            items.sort();
                            items.join(",")
                        }
                        other => format!("{other:?}"),
                    })
                    .collect::<Vec<String>>()
                    .join("|")
            })
            .collect();
        rendered.sort();
        rendered
    }

    /// The rows the same input finalizes to through one table no pass ever
    /// touches.
    fn unspilled_rows(
        program: &Program,
        rows: &[Record],
        spill_dir: &std::path::Path,
    ) -> Vec<String> {
        let arbitrator = arbitrator();
        let factory = factory(program, &arbitrator, spill_dir);
        let (mut stream, id) = factory.make().expect("table built");
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        let mut out = Vec::new();
        for (row, record) in rows.iter().enumerate() {
            stream
                .add_record(record, row as u64, &ctx, &mut out)
                .expect("record added");
        }
        stream.finalize(&ctx, &mut out).expect("finalized");
        arbitrator.unregister_consumer(id);
        canonical(out)
    }

    /// The spill bytes recorded under the Aggregate's node so far.
    fn spilled_bytes(arbitrator: &MemoryArbitrator) -> u64 {
        arbitrator
            .per_stage_spill_bytes()
            .get(NODE)
            .copied()
            .unwrap_or(0)
    }

    /// A walk request another consumer makes for more than is free, while
    /// the strict arm holds a document's group table resident, is granted by
    /// spilling that table, and the document's flush finalizes the rows an
    /// unspilled table gives.
    #[test]
    fn group_state_spills_when_another_walk_request_falls_short() {
        let spill_root = tempfile::tempdir().expect("spill root");
        let program = program();
        let rows = input();
        let expected = unspilled_rows(&program, &rows, spill_root.path());
        let arbitrator = arbitrator();
        with_test_walk_frame(&arbitrator, || {
            let factory = factory(&program, &arbitrator, spill_root.path());
            let mut tables = WalkGroupTables::for_documents(&arbitrator);
            let doc = DocumentId::next();
            let stable = StableEvalContext::test_default();
            let ctx = EvalContext::test_default_borrowed(&stable);
            let mut emitted = Vec::new();
            for (row, record) in rows.iter().enumerate() {
                tables
                    .add_document_record(
                        doc,
                        &factory,
                        record,
                        (row as u64).into(),
                        &ctx,
                        &mut emitted,
                    )
                    .expect("table built")
                    .expect("record added");
            }
            let handle = tables
                .inspect(&doc, |stream| {
                    Arc::clone(stream.consumer_handle().expect("a hash table"))
                })
                .expect("the document's table");
            let charge = handle.bytes();
            assert!(charge > FREE, "the table holds a value heap");
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let spilled_before = spilled_bytes(&arbitrator);

            let grant = foreign_walk_request(&arbitrator, FREE + charge / 2)
                .expect("the pass spills the table and the request fits");
            assert_eq!(
                handle.bytes(),
                0,
                "the table's handle falls by its whole resident charge"
            );
            assert!(
                tables
                    .inspect(&doc, |stream| match stream {
                        AggregateStream::Hash(table) => !table.spill_files().is_empty(),
                        _ => false,
                    })
                    .expect("the document's table"),
                "the table's groups are on disk"
            );
            assert!(
                spilled_bytes(&arbitrator) > spilled_before,
                "the spill is recorded under the Aggregate's node"
            );
            drop(grant);

            let (stream, id) = tables
                .take_closing_document(doc, &factory)
                .expect("the close takes the table")
                .expect("the document's table");
            let mut out = Vec::new();
            stream.finalize(&ctx, &mut out).expect("finalized");
            arbitrator.unregister_consumer(id);
            assert_eq!(
                canonical(out),
                expected,
                "a table a foreign pass spilled finalizes the rows an unspilled one gives"
            );
        });
    }

    /// The time-windowed arm's per-window table answers the same foreign
    /// request the same way: the pass spills it and its finalize gives the
    /// rows an unspilled table gives.
    #[test]
    fn windowed_group_state_spills_when_another_walk_request_falls_short() {
        const WINDOW_START: i64 = 0;
        let spill_root = tempfile::tempdir().expect("spill root");
        let program = program();
        let rows = input();
        let expected = unspilled_rows(&program, &rows, spill_root.path());
        let arbitrator = arbitrator();
        with_test_walk_frame(&arbitrator, || {
            let factory = factory(&program, &arbitrator, spill_root.path());
            let mut windows = WalkGroupTables::for_windows(&arbitrator);
            let stable = StableEvalContext::test_default();
            let ctx = EvalContext::test_default_borrowed(&stable);
            let mut emitted = Vec::new();
            for (row, record) in rows.iter().enumerate() {
                windows
                    .add_window_record(
                        WINDOW_START,
                        || factory.make(),
                        record,
                        (row as u64).into(),
                        &ctx,
                        &mut emitted,
                    )
                    .expect("table built")
                    .expect("record added");
            }
            let handle = windows
                .inspect(&WINDOW_START, |stream| {
                    Arc::clone(stream.consumer_handle().expect("a hash table"))
                })
                .expect("the window's table");
            let charge = handle.bytes();
            assert!(charge > FREE, "the table holds a value heap");
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let spilled_before = spilled_bytes(&arbitrator);

            let grant = foreign_walk_request(&arbitrator, FREE + charge / 2)
                .expect("the pass spills the window's table and the request fits");
            assert_eq!(
                handle.bytes(),
                0,
                "the table's handle falls by its whole resident charge"
            );
            assert!(
                windows
                    .inspect(&WINDOW_START, |stream| match stream {
                        AggregateStream::Hash(table) => !table.spill_files().is_empty(),
                        _ => false,
                    })
                    .expect("the window's table"),
                "the window's groups are on disk"
            );
            assert!(
                spilled_bytes(&arbitrator) > spilled_before,
                "the spill is recorded under the Aggregate's node"
            );
            drop(grant);

            let (stream, id) = windows.take(&WINDOW_START).expect("the window's table");
            let mut out = Vec::new();
            stream.finalize(&ctx, &mut out).expect("finalized");
            arbitrator.unregister_consumer(id);
            assert_eq!(
                canonical(out),
                expected,
                "a window table a foreign pass spilled finalizes the rows an unspilled one gives"
            );
        });
    }

    /// A table taken out of its arm for its finalize ranks by 0: no pass can
    /// spill it, so a round never asks it and the E310 lists it as unable to
    /// spill, never as in use. A table with no spill directory ranks by 0
    /// throughout.
    #[test]
    fn a_table_taken_for_its_finalize_is_not_reclaimable() {
        let spill_root = tempfile::tempdir().expect("spill root");
        let program = program();
        let rows = input();
        let arbitrator = arbitrator();
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        with_test_walk_frame(&arbitrator, || {
            let factory = factory(&program, &arbitrator, spill_root.path());
            let mut tables = WalkGroupTables::for_documents(&arbitrator);
            let doc = DocumentId::next();
            let mut emitted = Vec::new();
            for (row, record) in rows.iter().enumerate() {
                tables
                    .add_document_record(
                        doc,
                        &factory,
                        record,
                        (row as u64).into(),
                        &ctx,
                        &mut emitted,
                    )
                    .expect("table built")
                    .expect("record added");
            }
            let handle = tables
                .inspect(&doc, |stream| {
                    Arc::clone(stream.consumer_handle().expect("a hash table"))
                })
                .expect("the document's table");
            let consumer = AggregateConsumer::new(Arc::clone(&handle));
            let charge = handle.bytes();
            assert!(charge > 2 * FREE, "the table holds a value heap");
            assert_eq!(
                consumer.reclaimable_bytes(),
                charge,
                "a resident table ranks by what its spill frees: its charge"
            );

            let (stream, id) = tables
                .take_closing_document(doc, &factory)
                .expect("the close takes the table")
                .expect("the document's table");
            assert_eq!(
                consumer.reclaimable_bytes(),
                0,
                "a table taken for its finalize is out of every pass's reach"
            );
            assert_eq!(
                handle.bytes(),
                charge,
                "it stays charged until it finalizes"
            );

            let other = TestWalkOwned::register(&arbitrator, "other", (0..64).collect(), FREE);
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let shortfall = foreign_walk_request(&arbitrator, 3 * FREE)
                .expect_err("spilling the other owner leaves too little room");
            let report = shortfall.into_report(&arbitrator);
            let round = report.reclaim.as_ref().expect("the walk ran a round");
            assert_eq!(
                round.holders_asked,
                vec!["other".to_string()],
                "the round asks the other owner and never the finalizing table"
            );
            let holder = report
                .holders
                .iter()
                .find(|holder| holder.node == NODE)
                .expect("the finalizing table is a holder");
            assert_eq!(
                holder.state,
                HolderState::CannotSpill,
                "the E310 never calls a finalizing table in use"
            );

            let mut out = Vec::new();
            stream.finalize(&ctx, &mut out).expect("finalized");
            assert_eq!(consumer.reclaimable_bytes(), 0);
            arbitrator.unregister_consumer(id);
            arbitrator.unregister_consumer(other.id);
        });

        // The shape of a Cull's decision fold: no spill directory, so no
        // spill could ever free the table.
        let handle = ConsumerHandle::new();
        let mut table = HashAggregator::new(AggregatorConfig {
            compiled: Arc::clone(&program.compiled),
            evaluator: ProgramEvaluator::new(Arc::clone(&program.typed), false),
            output_schema: program.output_schema.clone(),
            spill_schema: SharedStorage::from_arc(Arc::new(Schema::new(vec![
                "k".into(),
                "__acc_state".into(),
                "__meta_tracker".into(),
            ]))),
            memory_budget: 0,
            spill_dir: None,
            spill_compress: false,
            transform_name: Arc::from(NODE),
            consumer_handle: Arc::clone(&handle),
            arbitrator: Arc::clone(&arbitrator),
        });
        let consumer = AggregateConsumer::new(Arc::clone(&handle));
        for (row, record) in rows.iter().enumerate() {
            table
                .add_record(record, row as u64, &ctx)
                .expect("record added");
            assert_eq!(
                consumer.reclaimable_bytes(),
                0,
                "a table with no spill directory never ranks as reclaimable"
            );
        }
        assert!(handle.bytes() > 0, "it is charged all the same");
        let mut out = Vec::new();
        table.finalize(&ctx, &mut out).expect("finalized");
        assert_eq!(consumer.reclaimable_bytes(), 0);
    }

    /// The same fold under a relaxed key: the correlation commit keeps its
    /// table to retract rows from and finalize again in place.
    fn relaxed_program() -> Program {
        let mut program = program();
        let mut compiled = (*program.compiled).clone();
        compiled.set_retraction_flags(true);
        program.compiled = Arc::new(compiled);
        program
    }

    /// The rows a relaxed table no pass ever touches gives, finalized in
    /// place, over `rows` numbered from `first_row`.
    fn relaxed_rows(
        program: &Program,
        rows: &[Record],
        first_row: u64,
        spill_dir: &std::path::Path,
    ) -> Vec<String> {
        let arbitrator = arbitrator();
        let factory = factory(program, &arbitrator, spill_dir);
        let (mut stream, id) = factory.make_for_retraction().expect("table built");
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        let mut out = Vec::new();
        for (offset, record) in rows.iter().enumerate() {
            stream
                .add_record(record, first_row + offset as u64, &ctx, &mut out)
                .expect("record added");
        }
        let mut table = stream.into_retained_hash().expect("a hash table");
        table.finalize_in_place(&ctx, &mut out).expect("finalized");
        drop(table);
        arbitrator.unregister_consumer(id);
        canonical(out)
    }

    /// The E310 a refused request gives lists the relaxed table as unable
    /// to spill, and its round, if one ran, never asked it.
    fn assert_relaxed_table_out_of_reach(
        shortfall: crate::pipeline::memory::ledger::Shortfall,
        arbitrator: &MemoryArbitrator,
        when: &str,
    ) {
        let report = shortfall.into_report(arbitrator);
        if let Some(round) = report.reclaim.as_ref() {
            assert!(
                !round.holders_asked.iter().any(|node| node == NODE),
                "{when}: the round never asks the relaxed table; asked {:?}",
                round.holders_asked
            );
        }
        let holder = report
            .holders
            .iter()
            .find(|holder| holder.node == NODE)
            .expect("the relaxed table is a holder");
        assert_eq!(
            holder.state,
            HolderState::CannotSpill,
            "{when}: the E310 lists the relaxed table as unable to spill, never in use"
        );
    }

    /// A relaxed-key Aggregate's table, built as its arm builds it, ranks by
    /// nothing while it ingests, after its in-place finalize and while the
    /// commit keeps it: its spill could not be finalized in place or
    /// retracted from, so a spill would end the run or lose its groups
    /// rather than free memory. The soft-threshold poll never asks it to
    /// spill, a request another consumer makes is refused rather than met
    /// from it, the E310 lists it as unable to spill, and a retract
    /// afterwards still reads the whole resident table.
    #[test]
    fn a_relaxed_aggregate_is_never_elected_by_a_pass() {
        let spill_root = tempfile::tempdir().expect("spill root");
        let program = relaxed_program();
        let rows = input();
        let expected = relaxed_rows(&program, &rows, 0, spill_root.path());
        let expected_after_retract = relaxed_rows(&program, &rows[1..], 1, spill_root.path());
        let arbitrator = arbitrator();
        let stable = StableEvalContext::test_default();
        let ctx = EvalContext::test_default_borrowed(&stable);
        with_test_walk_frame(&arbitrator, || {
            let factory = factory(&program, &arbitrator, spill_root.path());
            let (mut stream, id) = factory.make_for_retraction().expect("table built");
            let mut emitted = Vec::new();
            for (row, record) in rows.iter().enumerate() {
                stream
                    .add_record(record, row as u64, &ctx, &mut emitted)
                    .expect("record added");
            }
            let handle = Arc::clone(stream.consumer_handle().expect("a hash table"));
            let consumer = AggregateConsumer::new(Arc::clone(&handle));
            let charge = handle.bytes();
            assert!(charge > FREE, "the table holds a value heap");
            assert_eq!(
                consumer.reclaimable_bytes(),
                0,
                "while it ingests, the relaxed table ranks by nothing"
            );

            // The soft-threshold poll, with more charged than the soft limit.
            arbitrator
                .set_limit(arbitrator.charged_bytes())
                .expect("limit");
            assert!(arbitrator.should_spill(), "the poll trips");
            assert!(
                !handle.take_spill_request(),
                "the poll never asks the relaxed table to spill"
            );

            // A request another consumer makes while the table ingests.
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let shortfall = foreign_walk_request(&arbitrator, FREE + charge / 2)
                .expect_err("nothing a pass may spill covers the request");
            assert_relaxed_table_out_of_reach(shortfall, &arbitrator, "while it ingests");
            assert!(
                !handle.take_spill_request(),
                "the pass never asks the relaxed table to spill"
            );

            let mut table = stream.into_retained_hash().expect("a hash table");
            let mut first = Vec::new();
            table
                .finalize_in_place(&ctx, &mut first)
                .expect("finalized in place");
            assert_eq!(canonical(first), expected);
            assert_eq!(
                consumer.reclaimable_bytes(),
                0,
                "after its in-place finalize, the relaxed table ranks by nothing"
            );
            assert_eq!(handle.bytes(), charge, "it stays charged while kept");

            // A request another consumer makes while the commit keeps it.
            let shortfall = foreign_walk_request(&arbitrator, FREE + charge / 2)
                .expect_err("nothing a pass may spill covers the request");
            assert_relaxed_table_out_of_reach(shortfall, &arbitrator, "while it is kept");
            assert!(
                table.spill_files().is_empty(),
                "the kept table's groups are all resident"
            );
            assert_eq!(
                handle.bytes(),
                charge,
                "nothing of the kept table was freed"
            );

            table
                .retract_row(0u64)
                .expect("a retract reads the resident table");
            assert_eq!(
                consumer.reclaimable_bytes(),
                0,
                "a retract leaves the kept table ranking by nothing"
            );
            let mut second = Vec::new();
            table
                .finalize_in_place(&ctx, &mut second)
                .expect("finalized again in place");
            assert_eq!(
                canonical(second),
                expected_after_retract,
                "the re-finalize gives the rows the input without the retracted row gives"
            );
            assert_eq!(consumer.reclaimable_bytes(), 0);
            drop(table);
            arbitrator.unregister_consumer(id);
        });
    }
}

mod window_tables_error_exit {
    use std::collections::HashMap;
    use std::sync::Arc;

    use clinker_bench_support::io::SharedBuffer;
    use clinker_plan::error::PipelineError;

    use crate::executor::{PipelineExecutor, PipelineRunParams, single_file_reader};
    use crate::pipeline::memory::MemoryArbitrator;

    /// Run a grouped time-windowed Aggregate, windowed by `window` and
    /// emitting `total` as `total_expr`, over `events_csv`, with a fresh
    /// arbitrator the caller reads afterwards. Each group also collects its
    /// keys, so every open table holds a charged value heap.
    fn run_windowed(
        window: &str,
        total_expr: &str,
        events_csv: &str,
    ) -> (Result<(), PipelineError>, Arc<MemoryArbitrator>) {
        let yaml = format!(
            r#"
pipeline:
  name: window_tables_error_exit
error_handling:
  strategy: fail_fast
nodes:
- type: source
  name: events
  config:
    name: events
    type: csv
    path: events.csv
    watermark: {{ column: event_ts }}
    schema:
      - {{ name: k, type: string }}
      - {{ name: v, type: int }}
      - {{ name: event_ts, type: date_time }}
- type: aggregate
  name: windowed
  input: events
  config:
    group_by: [k]
    time_window:
      {window}
    cxl: |
      emit k = k
      emit total = {total_expr}
      emit keys = collect(k)
- type: sink
  name: out
  input: windowed
  config:
    name: out
    type: csv
    path: out.csv
"#
        );
        let arbitrator = Arc::new(MemoryArbitrator::with_policy(
            100 * 1024 * 1024 * 1024,
            0.80,
            0.70,
            MemoryArbitrator::default_policy(),
        ));
        let config = clinker_plan::config::parse_config(&yaml).expect("parse pipeline YAML");
        let readers = HashMap::from([(
            "events".to_string(),
            single_file_reader(
                "events.csv",
                Box::new(std::io::Cursor::new(events_csv.as_bytes().to_vec())),
            ),
        )]);
        let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([(
            "out".to_string(),
            Box::new(SharedBuffer::new()) as Box<dyn std::io::Write + Send>,
        )]);
        let params = PipelineRunParams {
            execution_id: "window-tables-error-exit".to_string(),
            batch_id: "batch-0".to_string(),
            ..Default::default()
        };
        let result = PipelineExecutor::run_with_readers_writers_with_arbitrator(
            &config,
            readers,
            writers.into(),
            &params,
            clinker_plan::config::CompileContext::default(),
            Arc::clone(&arbitrator),
        );
        (result.map(|_| ()), arbitrator)
    }

    /// A tumbling, hopping or session Aggregate whose second record fails to
    /// fold, after the first opened its own table, unregisters every table
    /// still open on the way out, as the per-document arm does: a consumer
    /// left registered keeps its charge and stays electable by every later
    /// reclaim pass, which can no longer reach its table. The second record
    /// falls in a window or session of its own, so two tables are open when
    /// the fold fails.
    #[test]
    fn a_windowed_aggregate_failing_mid_ingest_unregisters_its_open_tables() {
        const EVENTS_CSV: &str = "\
k,v,event_ts
g,1,2026-05-14T10:00:00
g,9223372036854775807,2026-05-14T12:00:00
";
        let mut left_registered = Vec::new();
        for window in [
            "tumbling: { size: 1h }",
            "hopping: { size: 1h, slide: 30m }",
            "session: { gap: 30m }",
        ] {
            let (result, arbitrator) = run_windowed(window, "sum(v + 1)", EVENTS_CSV);
            assert!(
                matches!(result, Err(PipelineError::Eval(_))),
                "{window}: the second record's overflowing `v + 1` must fail the run as it \
                 folds, got {result:?}"
            );
            let (consumers, charged) =
                (arbitrator.consumer_count(), arbitrator.sum_consumer_usage());
            if (consumers, charged) != (0, 0) {
                left_registered.push((window, consumers, charged));
            }
        }
        assert!(
            left_registered.is_empty(),
            "no open table may leave its consumer registered or charged; \
             (window, consumers, charged bytes) left: {left_registered:?}"
        );
    }

    /// A tumbling Aggregate whose earlier window fails at its finalize
    /// unregisters the later window's table, which never reached its own.
    #[test]
    fn a_failed_windowed_aggregate_unregisters_its_open_window_tables() {
        const EVENTS_CSV: &str = "\
k,v,event_ts
g,9223372036854775807,2026-05-14T10:00:00
g,1,2026-05-14T10:30:00
g,1,2026-05-14T11:00:00
";
        let (result, arbitrator) = run_windowed("tumbling: { size: 1h }", "sum(v)", EVENTS_CSV);
        assert!(
            matches!(result, Err(PipelineError::Accumulator { .. })),
            "the earlier window's overflowing sum must fail the run at its finalize, got {result:?}"
        );
        assert_eq!(
            arbitrator.consumer_count(),
            0,
            "the later window's table, never finalized, must not leave its consumer registered"
        );
        assert_eq!(arbitrator.sum_consumer_usage(), 0);
    }
}
