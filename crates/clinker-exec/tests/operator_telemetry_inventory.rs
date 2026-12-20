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

fn collect_telemetry(
    receiver: &clinker_exec::telemetry::TelemetryReceiver,
) -> (Vec<u64>, Vec<(SpanName, SpanStatus, String, u64, u64)>) {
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

fn assert_operator_ok(
    metrics: &[u64],
    spans: &[(SpanName, SpanStatus, String, u64, u64)],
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
    let matching: Vec<_> = spans
        .iter()
        .filter(|(name, _, node, _, _)| *name == kind.span_name() && node == logical_node)
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "expected exactly one closed span for {kind:?} ({logical_node}), got {spans:?}"
    );
    let (_, status, _, started, ended) = matching[0];
    assert_eq!(*status, SpanStatus::Ok, "{kind:?} span status");
    assert!(started <= ended, "{kind:?} span timestamps inverted");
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
}
