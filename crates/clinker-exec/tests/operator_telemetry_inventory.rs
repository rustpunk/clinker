//! Exhaustive PlanNode telemetry inventory and end-to-end operator coverage.
//!
//! Matches every [`PlanNode`] variant without catch-all arms so adding a new
//! node fails compilation until its `SpanName` + `MetricKey` contract is either
//! mapped or explicitly exempted. Also runs an end-to-end pipeline exercising
//! all 8 intermediate operators (`Aggregation`, `Combine`, `Reshape`, `Cull`,
//! `Sort`, `Route`, `Merge`, `Envelope`) and verifies closed `Ok` spans and
//! lifecycle/record metrics.

use std::collections::HashMap;
use std::io::{self, Cursor, Write};
use std::sync::{Arc, Mutex};

use clinker_exec::executor::{PipelineExecutor, PipelineRunParams, single_file_reader};
use clinker_exec::telemetry::{MetricKey, OperatorKind, SpanName, SpanStatus, TelemetryArena};
use clinker_plan::config::{
    ClinkerToml, CompileContext, ResolvedObservabilityPolicy, parse_config,
};
use clinker_plan::plan::execution::PlanNode;

#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.lock().unwrap().flush()
    }
}

enum TelemetryExpectation {
    Instrumented {
        span: SpanName,
        metrics: &'static [MetricKey],
    },
    /// Structural container that delegates execution work to its inner nodes
    /// (which each emit their own spans and metrics).
    StructuralContainer { rationale: &'static str },
}

const AGGREGATE_METRICS: &[MetricKey] = &[
    MetricKey::AggregateStarted,
    MetricKey::AggregateCompleted,
    MetricKey::AggregateFailed,
    MetricKey::AggregateInterrupted,
    MetricKey::AggregateRecords,
];
const COMBINE_METRICS: &[MetricKey] = &[
    MetricKey::CombineStarted,
    MetricKey::CombineCompleted,
    MetricKey::CombineFailed,
    MetricKey::CombineInterrupted,
    MetricKey::CombineRecords,
];
const RESHAPE_METRICS: &[MetricKey] = &[
    MetricKey::ReshapeStarted,
    MetricKey::ReshapeCompleted,
    MetricKey::ReshapeFailed,
    MetricKey::ReshapeInterrupted,
    MetricKey::ReshapeRecords,
];
const CULL_METRICS: &[MetricKey] = &[
    MetricKey::CullStarted,
    MetricKey::CullCompleted,
    MetricKey::CullFailed,
    MetricKey::CullInterrupted,
    MetricKey::CullRecords,
];
const SORT_METRICS: &[MetricKey] = &[
    MetricKey::SortStarted,
    MetricKey::SortCompleted,
    MetricKey::SortFailed,
    MetricKey::SortInterrupted,
    MetricKey::SortRecords,
];
const ROUTE_METRICS: &[MetricKey] = &[
    MetricKey::RouteStarted,
    MetricKey::RouteCompleted,
    MetricKey::RouteFailed,
    MetricKey::RouteInterrupted,
    MetricKey::RouteRecords,
];
const MERGE_METRICS: &[MetricKey] = &[
    MetricKey::MergeStarted,
    MetricKey::MergeCompleted,
    MetricKey::MergeFailed,
    MetricKey::MergeInterrupted,
    MetricKey::MergeRecords,
];
const ENVELOPE_METRICS: &[MetricKey] = &[
    MetricKey::EnvelopeStarted,
    MetricKey::EnvelopeCompleted,
    MetricKey::EnvelopeFailed,
    MetricKey::EnvelopeInterrupted,
    MetricKey::EnvelopeRecords,
];
const SOURCE_METRICS: &[MetricKey] = &[
    MetricKey::SourceStarted,
    MetricKey::SourceCompleted,
    MetricKey::SourceFailed,
    MetricKey::SourceInterrupted,
];
const TRANSFORM_METRICS: &[MetricKey] = &[
    MetricKey::TransformStarted,
    MetricKey::TransformCompleted,
    MetricKey::TransformRecords,
    MetricKey::TransformErrors,
];
const SINK_METRICS: &[MetricKey] = &[
    MetricKey::SinkStarted,
    MetricKey::SinkCompleted,
    MetricKey::SinkFailed,
    MetricKey::SinkInterrupted,
    MetricKey::SinkRecords,
    MetricKey::SinkErrors,
    MetricKey::SinkBytes,
    MetricKey::SinkTruncations,
];

fn plan_node_telemetry(node: &PlanNode) -> TelemetryExpectation {
    match node {
        PlanNode::Source { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Source,
            metrics: SOURCE_METRICS,
        },
        PlanNode::Transform { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Transform,
            metrics: TRANSFORM_METRICS,
        },
        PlanNode::Sink { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Sink,
            metrics: SINK_METRICS,
        },
        PlanNode::Aggregation { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Aggregate,
            metrics: AGGREGATE_METRICS,
        },
        PlanNode::Combine { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Combine,
            metrics: COMBINE_METRICS,
        },
        PlanNode::Reshape { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Reshape,
            metrics: RESHAPE_METRICS,
        },
        PlanNode::Cull { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Cull,
            metrics: CULL_METRICS,
        },
        PlanNode::Sort { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Sort,
            metrics: SORT_METRICS,
        },
        PlanNode::Route { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Route,
            metrics: ROUTE_METRICS,
        },
        PlanNode::Merge { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Merge,
            metrics: MERGE_METRICS,
        },
        PlanNode::Envelope { .. } => TelemetryExpectation::Instrumented {
            span: SpanName::Envelope,
            metrics: ENVELOPE_METRICS,
        },
        PlanNode::Composition { .. } => TelemetryExpectation::StructuralContainer {
            rationale: "delegates execution to its body nodes, each emitting call-site-qualified spans and metrics",
        },
        PlanNode::CorrelationCommit { .. } => TelemetryExpectation::StructuralContainer {
            rationale: "commit-phase container dispatching deferred region members and buffered sinks, each owning its own span and metrics",
        },
    }
}

fn telemetry_policy() -> ResolvedObservabilityPolicy {
    ClinkerToml::parse(
        r#"
[observability]
arena_bytes = "2MB"
ordinary_lane_bytes = "1MB"
high_severity_lane_bytes = "1MB"
max_batch_bytes = "512B"
max_attributes_per_event = 8
max_attribute_bytes = "256B"
drop_policy = "drop_newest"
sample_every = 1
rate_limit_per_second = 100000
rate_limit_burst = 100000
flush_timeout_ms = 1000

[observability.otlp]
endpoint = "https://collector.invalid"
connect_timeout_ms = 100
request_timeout_ms = 200
retry_max_attempts = 1
retry_total_timeout_ms = 500
max_response_bytes = "1KB"

[observability.otlp.auth]
mode = "none"

[observability.lineage]
queue_bytes = "1KB"
max_event_bytes = "512B"
drop_policy = "drop_newest"
flush_timeout_ms = 500
identity_mode = "local_diagnostic_paths"
"#,
    )
    .expect("telemetry policy parses")
    .resolve_observability(None)
    .expect("telemetry policy resolves")
}

const SEVEN_OPERATORS_YAML: &str = r#"
pipeline:
  name: seven_operators_telemetry
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: acct, type: string }
        - { name: amount, type: int }
        - { name: status, type: string }
  - type: source
    name: rates
    config:
      name: rates
      type: csv
      path: rates.csv
      schema:
        - { name: acct, type: string }
        - { name: rate, type: int }
  - type: combine
    name: joined
    input:
      orders: orders
      rates: rates
    config:
      drive: orders
      where: "orders.acct == rates.acct"
      match: first
      on_miss: skip
      propagate_ck: driver
      cxl: |
        emit acct = orders.acct
        emit amount = orders.amount
        emit status = orders.status
        emit rate = rates.rate
  - type: reshape
    name: reshaped
    input: joined
    config:
      partition_by: [acct]
      order_by:
        - { field: amount, order: asc }
      rules:
        - name: add_audit_row
          when: "amount > 100"
          mutate:
            set:
              status: "'adjusted'"
          synthesize:
            copy_from: trigger
            overrides:
              status: "'synth'"
              amount: "10"
  - type: cull
    name: culled
    input: reshaped
    config:
      partition_by: [acct]
      removed_to: removed
      rules:
        - name: drop_bad_acct
          drop_group_when: "sum(if status == 'bad' then 1 else 0) > 0"
  - type: route
    name: routed
    input: culled
    config:
      mode: exclusive
      conditions:
        high: "amount >= 100"
      default: rest
  - type: merge
    name: merged
    inputs: [routed.high, routed.rest]
    config:
      mode: concat
  - type: aggregate
    name: aggregated
    input: merged
    config:
      group_by: [acct]
      cxl: |
        emit acct = acct
        emit total = sum(amount)
  - type: envelope
    name: framed
    body: aggregated
    config:
      strategy: preserve
  - type: sink
    name: out
    input: framed
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: removed_out
    input: culled.removed
    config:
      name: removed_out
      type: csv
      path: removed.csv
"#;

const SORT_ENFORCER_YAML: &str = r#"
pipeline:
  name: sort_enforcer_telemetry
nodes:
  - type: source
    name: items
    config:
      name: items
      type: csv
      path: items.csv
      correlation_key: acct
      schema:
        - { name: acct, type: string }
        - { name: amount, type: int }
  - type: transform
    name: pass
    input: items
    config:
      cxl: |
        emit acct = acct
        emit amount = amount
  - type: sink
    name: out
    input: pass
    config:
      name: out
      type: csv
      path: out.csv
"#;

type RecordedSpan = (SpanName, SpanStatus, String, u64, u64);

fn collect_telemetry(
    receiver: &clinker_exec::telemetry::TelemetryReceiver,
) -> (Vec<u64>, Vec<RecordedSpan>) {
    let mut metrics = vec![0u64; MetricKey::COUNT];
    let mut spans = Vec::new();
    while let Some(batch) = receiver.try_recv_batch() {
        for key in MetricKey::ALL {
            metrics[key.index()] = metrics[key.index()].saturating_add(batch.metric(key));
        }
        for span in batch.traces() {
            spans.push((
                span.name,
                span.status,
                span.logical_node.clone(),
                span.started_at_unix_nanos,
                span.ended_at_unix_nanos,
            ));
        }
    }
    (metrics, spans)
}

fn assert_span_status(
    spans: &[RecordedSpan],
    span_name: SpanName,
    logical_node: &str,
    expected_status: SpanStatus,
) {
    let matching: Vec<_> = spans
        .iter()
        .filter(|(name, _, node, _, _)| *name == span_name && node == logical_node)
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "expected exactly one closed span for {span_name:?} ({logical_node}), got {spans:?}"
    );
    let (_, status, _, started, ended) = matching[0];
    assert_eq!(
        *status, expected_status,
        "{span_name:?} ({logical_node}) span status"
    );
    assert!(
        started <= ended,
        "{span_name:?} ({logical_node}) span timestamps inverted"
    );
}

fn assert_operator_ok(
    metrics: &[u64],
    spans: &[RecordedSpan],
    kind: OperatorKind,
    logical_node: &str,
    expected_records: u64,
) {
    assert_eq!(
        metrics[kind.started_key().index()],
        1,
        "{kind:?} started count"
    );
    assert_eq!(
        metrics[kind.completed_key().index()],
        1,
        "{kind:?} completed count"
    );
    assert_eq!(
        metrics[kind.failed_key().index()],
        0,
        "{kind:?} failed count"
    );
    assert_eq!(
        metrics[kind.interrupted_key().index()],
        0,
        "{kind:?} interrupted count"
    );
    assert_eq!(
        metrics[kind.records_key().index()],
        expected_records,
        "{kind:?} records count"
    );
    assert_span_status(spans, kind.span_name(), logical_node, SpanStatus::Ok);
}

#[test]
fn all_plan_nodes_have_explicit_telemetry_mapping_and_emit_end_to_end() {
    let seven_plan = parse_config(SEVEN_OPERATORS_YAML)
        .expect("seven-operator fixture parses")
        .compile(&CompileContext::default())
        .expect("seven-operator fixture compiles");
    let sort_plan = parse_config(SORT_ENFORCER_YAML)
        .expect("sort enforcer fixture parses")
        .compile(&CompileContext::default())
        .expect("sort enforcer fixture compiles");

    // Exhaustively check every PlanNode present across both compiled DAGs.
    let mut seen_operator_spans = Vec::new();
    for node in seven_plan
        .dag()
        .graph
        .node_weights()
        .chain(sort_plan.dag().graph.node_weights())
    {
        match plan_node_telemetry(node) {
            TelemetryExpectation::Instrumented { span, metrics } => {
                assert!(!metrics.is_empty(), "empty metric set for {}", node.name());
                assert!(
                    SpanName::ALL.contains(&span),
                    "span {span:?} missing from SpanName::ALL"
                );
                for key in metrics {
                    assert!(
                        MetricKey::ALL.contains(key),
                        "metric {key:?} missing from MetricKey::ALL"
                    );
                }
                seen_operator_spans.push(span);
            }
            TelemetryExpectation::StructuralContainer { rationale } => {
                assert!(!rationale.is_empty());
            }
        }
    }
    for kind in OperatorKind::ALL {
        assert!(
            seen_operator_spans.contains(&kind.span_name()),
            "compiled plans did not exercise {kind:?}"
        );
    }

    let policy = telemetry_policy();
    let (producer, receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
    let arena_probe = producer.clone();

    let orders_csv = "acct,amount,status\nA,150,ok\nB,20,ok\nC,50,bad\n";
    let rates_csv = "acct,rate\nA,2\nB,3\nC,4\n";
    let readers = HashMap::from([
        (
            "orders".to_string(),
            single_file_reader(
                "orders.csv",
                Box::new(Cursor::new(orders_csv.as_bytes().to_vec())),
            ),
        ),
        (
            "rates".to_string(),
            single_file_reader(
                "rates.csv",
                Box::new(Cursor::new(rates_csv.as_bytes().to_vec())),
            ),
        ),
    ]);
    let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([
        (
            "out".to_string(),
            Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
        ),
        (
            "removed_out".to_string(),
            Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
        ),
    ]);
    let params = PipelineRunParams {
        execution_id: "operator-telemetry-inventory".to_string(),
        batch_id: "batch-001".to_string(),
        telemetry_producer: Some(producer),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(&seven_plan, readers, writers, &params)
        .expect("seven-operator pipeline runs");

    let (metrics, spans) = collect_telemetry(&receiver);
    let snap = arena_probe.snapshot();
    let expected_seven: &[(OperatorKind, &str, u64)] = &[
        (OperatorKind::Combine, "joined", 3),
        (OperatorKind::Reshape, "reshaped", 4),
        (OperatorKind::Cull, "culled", 4),
        (OperatorKind::Route, "routed", 3),
        (OperatorKind::Merge, "merged", 3),
        (OperatorKind::Aggregate, "aggregated", 2),
        (OperatorKind::Envelope, "framed", 2),
    ];
    for &(kind, logical_node, expected_records) in expected_seven {
        assert_operator_ok(&metrics, &spans, kind, logical_node, expected_records);
    }
    assert_eq!(metrics[MetricKey::SourceStarted.index()], 2);
    assert_eq!(metrics[MetricKey::SourceCompleted.index()], 2);
    assert_eq!(metrics[MetricKey::SourceFailed.index()], 0);
    assert_eq!(metrics[MetricKey::SourceInterrupted.index()], 0);
    let source_spans: Vec<_> = spans
        .iter()
        .filter(|(name, status, node, started, ended)| {
            *name == SpanName::Source
                && *status == SpanStatus::Ok
                && node == "source"
                && started <= ended
        })
        .collect();
    assert!(
        source_spans.len() <= 2 && (source_spans.len() == 2 || snap.contention_drops > 0),
        "expected 2 Ok Source spans when contention_drops == 0, got {} (snap={snap:?})",
        source_spans.len()
    );
    assert_eq!(metrics[MetricKey::SinkStarted.index()], 2);
    assert_eq!(metrics[MetricKey::SinkCompleted.index()], 2);
    assert_eq!(metrics[MetricKey::SinkFailed.index()], 0);
    assert_eq!(metrics[MetricKey::SinkInterrupted.index()], 0);
    assert_eq!(metrics[MetricKey::SinkRecords.index()], 3);
    assert_span_status(&spans, SpanName::Sink, "out", SpanStatus::Ok);
    assert_span_status(&spans, SpanName::Sink, "removed_out", SpanStatus::Ok);

    // Exercise the planner-synthesized Sort enforcer node.
    let sort_node_name = sort_plan
        .dag()
        .graph
        .node_weights()
        .find_map(|node| match node {
            PlanNode::Sort { name, .. } => Some(name.clone()),
            _ => None,
        })
        .expect("correlation_key source should synthesize a Sort node");
    let (sort_producer, sort_receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
    let sort_readers = HashMap::from([(
        "items".to_string(),
        single_file_reader(
            "items.csv",
            Box::new(Cursor::new(b"acct,amount\nB,2\nA,1\nA,3\n".to_vec())),
        ),
    )]);
    let sort_writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
    )]);
    let sort_params = PipelineRunParams {
        execution_id: "sort-enforcer-telemetry".to_string(),
        batch_id: "batch-002".to_string(),
        telemetry_producer: Some(sort_producer),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(
        &sort_plan,
        sort_readers,
        sort_writers,
        &sort_params,
    )
    .expect("sort enforcer pipeline runs");

    let (sort_metrics, sort_spans) = collect_telemetry(&sort_receiver);
    assert_operator_ok(
        &sort_metrics,
        &sort_spans,
        OperatorKind::Sort,
        &sort_node_name,
        3,
    );
    assert_eq!(sort_metrics[MetricKey::SourceStarted.index()], 1);
    assert_eq!(sort_metrics[MetricKey::SourceCompleted.index()], 1);
    assert_span_status(&sort_spans, SpanName::Source, "source", SpanStatus::Ok);
    assert_eq!(sort_metrics[MetricKey::TransformStarted.index()], 1);
    assert_eq!(sort_metrics[MetricKey::TransformCompleted.index()], 1);
    assert_eq!(sort_metrics[MetricKey::TransformRecords.index()], 3);
    assert_eq!(sort_metrics[MetricKey::TransformErrors.index()], 0);
    assert_span_status(&sort_spans, SpanName::Transform, "pass", SpanStatus::Ok);
    assert_eq!(sort_metrics[MetricKey::SinkStarted.index()], 1);
    assert_eq!(sort_metrics[MetricKey::SinkCompleted.index()], 1);
    assert_eq!(sort_metrics[MetricKey::SinkRecords.index()], 3);
    assert_span_status(&sort_spans, SpanName::Sink, "out", SpanStatus::Ok);
}

#[test]
fn fused_merge_interleave_emits_merge_records() {
    let yaml = r#"
pipeline:
  name: fused_merge_interleave_telemetry
nodes:
  - type: source
    name: left
    config:
      name: left
      type: csv
      path: left.csv
      schema:
        - { name: id, type: string }
        - { name: val, type: int }
  - type: source
    name: right
    config:
      name: right
      type: csv
      path: right.csv
      schema:
        - { name: id, type: string }
        - { name: val, type: int }
  - type: merge
    name: interleaved
    inputs: [left, right]
    config:
      mode: interleave
  - type: sink
    name: out
    input: interleaved
    config:
      name: out
      type: csv
      path: out.csv
"#;
    let plan = parse_config(yaml)
        .expect("fused merge fixture parses")
        .compile(&CompileContext::default())
        .expect("fused merge fixture compiles");
    let policy = telemetry_policy();
    // The sources and the writer emit from threads of their own. A producer
    // never waits for the arena, so a collision drops a span and counts it.
    // Repeat a run that lost this one that way. No other loss is excused.
    for _ in 0..200 {
        let (producer, receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
        let arena = producer.clone();
        let readers = HashMap::from([
            (
                "left".to_string(),
                single_file_reader(
                    "left.csv",
                    Box::new(Cursor::new(b"id,val\na,1\nb,2\n".to_vec())),
                ),
            ),
            (
                "right".to_string(),
                single_file_reader(
                    "right.csv",
                    Box::new(Cursor::new(b"id,val\nc,3\nd,4\ne,5\n".to_vec())),
                ),
            ),
        ]);
        let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
            "out".to_string(),
            Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
        )]);
        let params = PipelineRunParams {
            execution_id: "fused-merge-telemetry".to_string(),
            batch_id: "batch-003".to_string(),
            telemetry_producer: Some(producer),
            ..Default::default()
        };
        PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
            .expect("fused merge pipeline runs");

        let (metrics, spans) = collect_telemetry(&receiver);
        let closed = spans.iter().any(|(name, ..)| *name == SpanName::Merge);
        if closed || arena.snapshot().contention_drops == 0 {
            assert_operator_ok(&metrics, &spans, OperatorKind::Merge, "interleaved", 5);
            return;
        }
    }
    panic!("no run closed the merge span");
}

#[test]
fn cull_unconnected_removed_port_excludes_unemitted_rows() {
    let yaml = r#"
pipeline:
  name: cull_unconnected_removed_telemetry
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: acct, type: string }
        - { name: status, type: string }
  - type: cull
    name: culled
    input: orders
    config:
      partition_by: [acct]
      removed_to: dropped
      rules:
        - name: drop_bad
          drop_group_when: "sum(if status == 'bad' then 1 else 0) > 0"
  - type: sink
    name: kept_out
    input: culled
    config:
      name: kept_out
      type: csv
      path: kept.csv
"#;
    let plan = parse_config(yaml)
        .expect("cull fixture parses")
        .compile(&CompileContext::default())
        .expect("cull fixture compiles");
    let policy = telemetry_policy();
    let (producer, receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
    let readers = HashMap::from([(
        "orders".to_string(),
        single_file_reader(
            "orders.csv",
            Box::new(Cursor::new(
                b"acct,status\nA,ok\nA,ok\nB,bad\nB,ok\n".to_vec(),
            )),
        ),
    )]);
    let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "kept_out".to_string(),
        Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
    )]);
    let params = PipelineRunParams {
        execution_id: "cull-unconnected-telemetry".to_string(),
        batch_id: "batch-004".to_string(),
        telemetry_producer: Some(producer),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .expect("cull pipeline runs");

    let (metrics, spans) = collect_telemetry(&receiver);
    assert_operator_ok(&metrics, &spans, OperatorKind::Cull, "culled", 2);
}

#[test]
fn relaxed_ck_deferred_region_converges_to_one_span_and_recomputed_count() {
    let yaml = r#"
pipeline:
  name: relaxed_ck_telemetry
error_handling:
  strategy: continue
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: input.csv
      correlation_key: order_id
      schema:
        - { name: order_id, type: string }
        - { name: department, type: string }
        - { name: amount, type: int }
  - type: aggregate
    name: dept_totals
    input: src
    config:
      group_by: [department]
      cxl: |
        emit department = department
        emit total = sum(amount)
  - type: transform
    name: scaled
    input: dept_totals
    config:
      cxl: |
        emit department = department
        emit total = total
        emit ratio = 1 / (total - 60)
  - type: sink
    name: out
    input: scaled
    config:
      name: out
      type: csv
      path: out.csv
      include_unmapped: true
"#;
    let plan = parse_config(yaml)
        .expect("relaxed fixture parses")
        .compile(&CompileContext::default())
        .expect("relaxed fixture compiles");
    let policy = telemetry_policy();
    let (producer, receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
    let csv = "order_id,department,amount\no1,HR,10\no2,HR,20\no3,HR,30\no4,ENG,100\no5,ENG,200\n";
    let readers = HashMap::from([(
        "src".to_string(),
        single_file_reader("input.csv", Box::new(Cursor::new(csv.as_bytes().to_vec()))),
    )]);
    let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
    )]);
    let params = PipelineRunParams {
        execution_id: "relaxed-ck-telemetry".to_string(),
        batch_id: "batch-005".to_string(),
        telemetry_producer: Some(producer),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .expect("relaxed-CK pipeline converges");

    let (metrics, spans) = collect_telemetry(&receiver);
    // Forward pass emitted 2 groups (HR=60, ENG=300); HR triggered div-by-zero
    // and all HR rows were retracted, leaving 1 converged group (ENG=300).
    assert_operator_ok(&metrics, &spans, OperatorKind::Aggregate, "dept_totals", 1);
    assert_eq!(metrics[MetricKey::TransformStarted.index()], 1);
    assert_eq!(metrics[MetricKey::TransformCompleted.index()], 1);
    assert_eq!(metrics[MetricKey::TransformRecords.index()], 1);
    // TransformSignalCarry retains saw_error=true when an earlier iteration hit
    // a per-record error, even after the converged pass completes cleanly.
    assert_span_status(&spans, SpanName::Transform, "scaled", SpanStatus::Error);
}

#[test]
fn operator_failure_emits_failed_metric_and_error_span() {
    let yaml = r#"
pipeline:
  name: operator_failure_telemetry
error_handling:
  strategy: fail_fast
nodes:
  - type: source
    name: items
    config:
      name: items
      type: csv
      path: items.csv
      schema:
        - { name: grp, type: string }
        - { name: val, type: int }
  - type: aggregate
    name: bad_agg
    input: items
    config:
      group_by: [grp]
      cxl: |
        emit grp = grp
        emit boom = sum(1 / val)
  - type: sink
    name: out
    input: bad_agg
    config:
      name: out
      type: csv
      path: out.csv
"#;
    let plan = parse_config(yaml)
        .expect("failure fixture parses")
        .compile(&CompileContext::default())
        .expect("failure fixture compiles");
    let policy = telemetry_policy();
    let (producer, receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
    let readers = HashMap::from([(
        "items".to_string(),
        single_file_reader(
            "items.csv",
            Box::new(Cursor::new(b"grp,val\na,0\n".to_vec())),
        ),
    )]);
    let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(SharedBuffer::default()) as Box<dyn Write + Send>,
    )]);
    let params = PipelineRunParams {
        execution_id: "operator-failure-telemetry".to_string(),
        batch_id: "batch-006".to_string(),
        telemetry_producer: Some(producer),
        ..Default::default()
    };
    let _err = PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .expect_err("division by zero must fail under fail_fast");

    let (metrics, spans) = collect_telemetry(&receiver);
    assert_eq!(metrics[MetricKey::AggregateStarted.index()], 1);
    assert_eq!(metrics[MetricKey::AggregateCompleted.index()], 0);
    assert_eq!(metrics[MetricKey::AggregateFailed.index()], 1);
    assert_eq!(metrics[MetricKey::AggregateInterrupted.index()], 0);
    assert_span_status(&spans, SpanName::Aggregate, "bad_agg", SpanStatus::Error);
}
