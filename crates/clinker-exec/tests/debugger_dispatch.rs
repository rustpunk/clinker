#![cfg(feature = "debugger")]

use clinker_exec::{
    executor::{
        PipelineExecutor, PipelineRunParams, PreviewPolicy, RunPolicy,
        debugger::{
            Stop,
            ingress::Resources,
            outcomes::{Error, Observations},
            sample::{ReadFailure, Snapshot},
            session::{Lease, Part, Scope, Session},
            store,
            transcript::{View, decode},
        },
        single_file_reader,
    },
    pipeline::{
        memory::{MemoryArbitrator, NoOpPolicy},
        shutdown::ShutdownToken,
    },
};
use clinker_plan::{
    CompileContext,
    config::{composition::AuthoredNodeAddress, parse_config},
    plan::{
        CompiledPlan,
        debugger::{Port, Selector, cut::*},
    },
};
use clinker_record::{Record, Value};
use std::{
    collections::HashMap,
    io::{Cursor, Write},
    num::{NonZeroU64, NonZeroUsize},
    sync::{Arc, Mutex},
    time::Duration,
};

fn compile(mode: &str, strategy: &str, second: &str) -> CompiledPlan {
    compile_with_ports(mode, strategy, second, &["zeta", "alpha", "remaining"])
}

fn compile_with_ports(mode: &str, strategy: &str, second: &str, ports: &[&str]) -> CompiledPlan {
    compile_in(mode, strategy, second, ports, "")
}

fn compile_in(
    mode: &str,
    strategy: &str,
    second: &str,
    ports: &[&str],
    prefix: &str,
) -> CompiledPlan {
    let mut yaml = format!(
        r#"
pipeline:
  name: check
  vars:
    low: {{ type: int, default: 1 }}
error_handling:
  strategy: {strategy}
nodes:
  - type: source
    name: orders
    config: {{ name: orders, type: csv, path: {prefix}orders.csv, schema: [{{ name: n, type: int }}] }}
  - type: route
    name: pick
    input: orders
    config:
      mode: {mode}
      conditions:
        zeta: 'n >= $vars.low'
        alpha: '{second}'
      default: remaining
"#
    );
    for port in ports {
        yaml.push_str(&format!("  - type: sink\n    name: {port}\n    input: pick.{port}\n    config: {{name: {port}, type: csv, path: {prefix}{port}.csv}}\n"));
    }
    parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext {
            allow_absolute_paths: !prefix.is_empty(),
            ..Default::default()
        })
        .unwrap()
}

fn rows(plan: &CompiledPlan, values: &[i64]) -> Vec<Record> {
    let schema = plan
        .dag()
        .graph
        .node_weights()
        .find(|n| n.name() == "orders")
        .unwrap()
        .stored_output_schema()
        .unwrap();
    values
        .iter()
        .map(|n| {
            let mut r = Record::new(schema.clone(), vec![Value::Null; schema.column_count()]);
            r.set("n", Value::Integer(*n));
            r
        })
        .collect()
}

fn execute(
    plan: &CompiledPlan,
    records: &[Record],
    events: u64,
    cancel: ShutdownToken,
) -> Result<Observations, Error> {
    execute_input(plan, records, events, cancel, Ok(()))
}

fn execute_input(
    plan: &CompiledPlan,
    records: &[Record],
    events: u64,
    cancel: ShutdownToken,
    completion: Result<(), ReadFailure>,
) -> Result<Observations, Error> {
    let vars = Default::default();
    let observed = plan.debug_observation_identity(&vars).unwrap();
    let source = AuthoredNodeAddress::new(&[], "orders");
    let policy = Policy {
        virtual_inputs: vec![source.clone()],
    };
    let scan = NonZeroU64::new(records.len() as u64 + 1).unwrap();
    let cut = plan
        .preview_cut(Request {
            observed: &observed,
            variables: &vars,
            policy: &policy,
            target: Selector {
                address: AuthoredNodeAddress::new(&[], "pick"),
                port: plan
                    .dag()
                    .graph
                    .node_weights()
                    .any(|node| {
                        node.name() == "pick"
                            && matches!(node, clinker_plan::plan::execution::PlanNode::Route { .. })
                    })
                    .then(|| Port::Output("remaining".into())),
            },
            phase: Phase::After,
            capture: Capture::Record,
            limits: Limits {
                sources: NonZeroU64::MIN,
                scan,
                rows: NonZeroU64::new(events).unwrap(),
                bytes: NonZeroU64::new(1 << 20).unwrap(),
            },
        })
        .unwrap();
    let budget = Arc::new(MemoryArbitrator::with_policy(
        16384,
        0.8,
        0.6,
        Box::new(NoOpPolicy),
    ));
    let root = tempfile::tempdir().unwrap();
    let mut scratch = [9; 4096];
    let result = RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::RecordsPerSource(scan))
        .dispatch_virtual_cut(
            cut,
            Snapshot {
                completion,
                source: &source,
                revision: [1; 32],
                rows: records,
            },
            Resources {
                budget: budget.clone(),
                root: root.path(),
                cancel,
            },
            &mut scratch,
        );
    assert!(scratch.iter().all(|b| *b == 0));
    if records.len() >= 500 && result.is_ok() {
        assert!(budget.cumulative_spill_bytes() > 0);
    }
    if result.is_err() {
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(budget.sum_consumer_usage(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert!(root.path().read_dir().unwrap().next().is_none());
    }
    result.map(|v| v.into_observations())
}

#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);
impl Write for Sink {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn full(plan: &CompiledPlan) -> Option<([Vec<i64>; 3], u64)> {
    let readers = HashMap::from([(
        "orders".to_owned(),
        single_file_reader("orders.csv", Box::new(Cursor::new(b"n\n2\n1\n0\n"))),
    )]);
    let sinks: [Sink; 3] = Default::default();
    let writers: HashMap<_, _> = ["zeta", "alpha", "remaining"]
        .into_iter()
        .zip(sinks.clone())
        .map(|(name, sink)| (name.to_owned(), Box::new(sink) as Box<dyn Write + Send>))
        .collect();
    let report = PipelineExecutor::run_plan_with_readers_writers(
        plan,
        readers,
        writers,
        &PipelineRunParams::default(),
    )
    .ok()?;
    let outputs = sinks.map(|s| {
        String::from_utf8(s.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .filter(|line| *line != "n")
            .map(|line| line.parse::<i64>().unwrap())
            .collect()
    });
    Some((outputs, report.counters.dlq_count))
}

#[test]
fn compiled_route_matches_production_for_every_branch_and_default() {
    for (mode, second, expected, rejected) in [
        ("inclusive", "n > 1", [vec![2, 1], vec![2], vec![0]], 0),
        ("exclusive", "n > 1", [vec![2, 1], vec![], vec![0]], 0),
        (
            "inclusive",
            "1 / (n - 1) > 0",
            [vec![2], vec![2], vec![0]],
            1,
        ),
        (
            "exclusive",
            "1 / (n - 1) > 0",
            [vec![2, 1], vec![], vec![0]],
            0,
        ),
    ] {
        let plan = compile(mode, "continue", second);
        let values = [2, 1, 0];
        let evidence =
            execute(&plan, &rows(&plan, &values), 12, ShutdownToken::detached()).unwrap();
        let manifest = evidence.evidence().0;
        assert_eq!(manifest.rejected, rejected);
        assert_eq!(manifest.inputs, 3);
        assert_eq!(
            manifest.ports.iter().map(|p| p.visible).collect::<Vec<_>>(),
            [false, false, true]
        );
        let scope = Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        };
        let root = tempfile::tempdir().unwrap();
        let mut scratch = [0; 4096];
        let mut session = Session::commit_observations(
            scope,
            Lease {
                root: root.path(),
                bytes: NonZeroU64::new(1 << 20).unwrap(),
                lifetime: Duration::from_secs(60),
                revoked: ShutdownToken::detached(),
            },
            evidence,
            &mut scratch,
        )
        .unwrap();
        let mut observed: [Vec<i64>; 3] = Default::default();
        let mut failures = 0;
        session
            .visit(scope, &ShutdownToken::detached(), &mut scratch, |part| {
                if let Part::Frame(frame) = part {
                    let (pos, event) = decode(frame).unwrap();
                    match event {
                        View::Row(origin, mut row) if pos.parent.is_some() => {
                            use clinker_exec::executor::debugger::transcript::Atom;
                            let mut n = row.fields.find(|field| field.name == "n").unwrap();
                            let Some(Atom::Integer(value)) = n.atoms.next() else {
                                panic!("missing route payload")
                            };
                            assert_eq!(value, values[(origin.ordinal - 1) as usize]);
                            observed[pos.port as usize].push(value)
                        }
                        View::Row(_, _) => {}
                        View::Rejected(origin, ..) => {
                            assert_eq!(origin.ordinal, 2);
                            failures += 1
                        }
                        _ => panic!("unexpected terminal"),
                    }
                }
            })
            .unwrap();
        assert_eq!(observed, expected);
        assert_eq!(failures, rejected);
        assert_eq!(full(&plan), Some((observed, failures)));
    }
}

#[test]
fn fail_fast_budget_schema_and_cancellation_never_publish_prefixes() {
    let plan = compile("inclusive", "fail_fast", "1 / (n - 1) > 0");
    let data = rows(&plan, &[2, 1, 0]);
    assert!(matches!(
        execute(&plan, &data, 12, ShutdownToken::detached()),
        Err(Error::FailFast)
    ));
    assert!(full(&plan).is_none());
    assert!(matches!(
        execute(&plan, &data, 2, ShutdownToken::detached()),
        Err(Error::Storage(store::Error::Stopped(Stop::Rows)))
    ));
    let cancel = ShutdownToken::detached();
    cancel.request();
    assert!(matches!(
        execute(&plan, &data, 12, cancel),
        Err(Error::Storage(store::Error::Cancelled))
    ));
    let schema = clinker_record::SchemaBuilder::new().with_field("n").build();
    let bad = [Record::new(schema, vec![Value::Integer(2)])];
    assert!(matches!(
        execute(&plan, &bad, 12, ShutdownToken::detached()),
        Err(Error::Schema)
    ));
}

#[test]
fn spill_and_late_rejection_keep_coverage_atomic() {
    let plan = compile("inclusive", "fail_fast", "1 / (n - 1) > 0");
    let mut data = rows(&plan, &[2; 500]);
    let completed = execute(&plan, &data, 1500, ShutdownToken::detached()).unwrap();
    assert_eq!(completed.evidence().0.events, 1500);
    drop(completed);
    data.last_mut().unwrap().set("n", Value::Integer(1));
    assert!(matches!(
        execute(&plan, &data, 1500, ShutdownToken::detached()),
        Err(Error::FailFast)
    ));
}

#[test]
fn identical_names_without_source_roles_fail_schema_validation() {
    let plan = compile("inclusive", "continue", "n > 1");
    let data = rows(&plan, &[2]);
    let schema = clinker_record::Schema::new(data[0].schema().columns().to_vec());
    let forged = Record::new(
        clinker_record::owned_storage::SharedStorage::from_arc(Arc::new(schema)),
        data[0].values().to_vec(),
    );
    assert!(matches!(
        execute(&plan, &[forged], 3, ShutdownToken::detached()),
        Err(Error::Schema)
    ));
}

#[test]
fn unconnected_matches_survive_without_opening_any_sinks() {
    let plan = compile_with_ports("inclusive", "continue", "n > 1", &["remaining"]);
    let result = execute(
        &plan,
        &rows(&plan, &[2, 1, 0]),
        7,
        ShutdownToken::detached(),
    )
    .unwrap();
    let manifest = result.evidence().0;
    let seal = result.evidence().1;
    let mut decoded: clinker_exec::executor::debugger::outcomes::Manifest =
        serde_json::from_slice(&serde_json::to_vec(manifest).unwrap()).unwrap();
    assert!(decoded.verify(manifest.frames, seal));
    golden::check(
        &mut decoded,
        |m| &mut m.engine,
        b"clinker.observations.eof.v3\0",
        None,
        seal,
        "c5235600a79cc63d1c7d1cb6a6faba2d11916723c23b18008c6e40aa1ea4fc8c",
    );
    decoded.version -= 1;
    assert!(!decoded.verify(manifest.frames, seal));
    assert_eq!(
        manifest.ports.iter().map(|p| p.rows).collect::<Vec<_>>(),
        [2, 1, 1]
    );
}

#[test]
fn run_wide_error_threshold_requires_a_stronger_scope() {
    let plan = compile(
        "inclusive",
        "continue\n  type_error_threshold: 0.25",
        "n > 1",
    );
    assert!(matches!(
        execute(&plan, &rows(&plan, &[2]), 3, ShutdownToken::detached()),
        Err(Error::Unsupported)
    ));
}

#[test]
fn a_synthetic_row_cannot_stand_in_for_a_framed_source() {
    let yaml = r#"
pipeline: {name: framed}
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: xml
      glob: ./*.xml
      options: {record_path: doc/records/record}
      envelope:
        sections:
          BatchInfo:
            extract: {xml_path: "/doc/BatchInfo"}
            fields: {batch_id: string}
      schema: [{name: n, type: int}]
  - type: route
    name: pick
    input: orders
    config:
      conditions: {found: 'n > 1'}
      default: remaining
  - type: sink
    name: out
    input: pick.remaining
    config: {name: out, type: csv, path: out.csv}
"#;
    let plan = parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    assert!(matches!(
        execute(&plan, &rows(&plan, &[2]), 3, ShutdownToken::detached()),
        Err(Error::Unsupported)
    ));
}

fn transform(cxl: &str, strategy: &str, limit: u64) -> CompiledPlan {
    let yaml = format!(
        r#"
pipeline:
  name: transform_check
  vars:
    factor: {{ type: int, default: 3 }}
error_handling:
  strategy: {strategy}
nodes:
  - type: source
    name: orders
    config: {{ name: orders, type: csv, path: orders.csv, schema: [{{name: n, type: int}}] }}
  - type: transform
    name: pick
    input: orders
    config:
      max_expansion: {limit}
      cxl: |
        {}
  - type: sink
    name: out
    input: pick
    config: {{name: out, type: csv, path: out.csv}}
"#,
        cxl.replace('\n', "\n        ")
    );
    parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap()
}

fn full_transform(plan: &CompiledPlan) -> Result<(String, u64, u64), String> {
    let readers = HashMap::from([(
        "orders".to_owned(),
        single_file_reader("orders.csv", Box::new(Cursor::new(b"n\n2\n1\n0\n"))),
    )]);
    let output = Sink::default();
    let writers = HashMap::from([(
        "out".to_owned(),
        Box::new(output.clone()) as Box<dyn Write + Send>,
    )]);
    let report = PipelineExecutor::run_plan_with_readers_writers(
        plan,
        readers,
        writers,
        &PipelineRunParams::default(),
    )
    .map_err(|e| e.to_string())?;
    let csv = String::from_utf8(output.0.lock().unwrap().clone()).unwrap();
    Ok((
        csv,
        report.counters.filtered_count,
        report.counters.dlq_count,
    ))
}

struct TransformTrace {
    output: Vec<(u64, Vec<i64>)>,
    dropped: Vec<u64>,
    rejected: Vec<u64>,
}

fn captured_transform(plan: &CompiledPlan) -> TransformTrace {
    use clinker_exec::executor::debugger::transcript::Atom;
    let evidence = execute(plan, &rows(plan, &[2, 1, 0]), 15, ShutdownToken::detached()).unwrap();
    let scope = Scope {
        user: [1; 32],
        workspace: [2; 32],
        session: [3; 32],
    };
    let root = tempfile::tempdir().unwrap();
    let mut slot = [0; 4096];
    let mut session = Session::commit_observations(
        scope,
        Lease {
            root: root.path(),
            bytes: NonZeroU64::new(1 << 20).unwrap(),
            lifetime: Duration::from_secs(60),
            revoked: ShutdownToken::detached(),
        },
        evidence,
        &mut slot,
    )
    .unwrap();
    let mut output = vec![];
    let mut filtered = vec![];
    let mut rejected = vec![];
    let mut parent = None;
    session
        .visit(scope, &ShutdownToken::detached(), &mut slot, |part| {
            let Part::Frame(data) = part else { return };
            let (pos, event) = decode(data).unwrap();
            if pos.parent.is_none() {
                let View::Row(origin, _) = event else {
                    panic!("expected input")
                };
                parent = Some((pos.sequence, origin.ordinal));
                return;
            }
            let (sequence, ordinal) = parent.unwrap();
            assert_eq!(pos.parent, Some(sequence));
            assert_eq!(pos.port, 0);
            match event {
                View::Row(origin, row) => {
                    assert_eq!(origin.ordinal, ordinal);
                    let fields = row
                        .fields
                        .filter(|field| !field.name.starts_with('$'))
                        .map(|mut field| {
                            let Some(Atom::Integer(n)) = field.atoms.next() else {
                                panic!("expected integer in {}", field.name)
                            };
                            n
                        })
                        .collect();
                    output.push((ordinal, fields))
                }
                View::Dropped(origin) => {
                    assert_eq!(origin.ordinal, ordinal);
                    filtered.push(origin.ordinal)
                }
                View::Rejected(origin, _, message) => {
                    assert_eq!(origin.ordinal, ordinal);
                    assert!(!message.is_empty());
                    rejected.push(origin.ordinal)
                }
                _ => panic!("unexpected framing"),
            }
        })
        .unwrap();
    TransformTrace {
        output,
        dropped: filtered,
        rejected,
    }
}

const EXPAND: &str = "emit each item in [n, n + 10] {\n  emit n = item\n}";

#[test]
fn transform_payload_order_and_filter_match_full_execution() {
    for (expr, expected) in [
        (
            "filter n > 0\nemit scaled = n * $vars.factor".to_owned(),
            vec![(1, vec![2, 6]), (2, vec![1, 3])],
        ),
        (
            format!("filter n > 0\n{EXPAND}"),
            vec![(1, vec![2]), (1, vec![12]), (2, vec![1]), (2, vec![11])],
        ),
    ] {
        let plan = transform(&expr, "continue", 2);
        let TransformTrace {
            output: actual,
            dropped,
            rejected,
        } = captured_transform(&plan);
        assert_eq!(actual, expected);
        assert_eq!(dropped, [3]);
        assert!(rejected.is_empty());
        let (csv, filters, errors) = full_transform(&plan).unwrap();
        let full: Vec<Vec<i64>> = csv
            .lines()
            .skip(1)
            .map(|line| line.split(',').map(|s| s.parse().unwrap()).collect())
            .collect();
        assert_eq!(
            full,
            actual
                .into_iter()
                .map(|(_, fields)| fields)
                .collect::<Vec<_>>()
        );
        assert_eq!((filters, errors), (1, 0));
    }
}

#[test]
fn transform_rejections_and_fail_fast_use_compiled_limits() {
    for (expr, expected) in [
        (EXPAND, vec![1, 2, 3]),
        ("filter 1 / (n - 1) > 0\nemit n = n", vec![2]),
    ] {
        let plan = transform(expr, "continue", 1);
        let TransformTrace {
            output,
            dropped,
            rejected,
        } = captured_transform(&plan);
        assert_eq!(rejected, expected);
        let (_, filters, errors) = full_transform(&plan).unwrap();
        assert_eq!(
            (filters, errors),
            (dropped.len() as u64, rejected.len() as u64)
        );
        assert_eq!(output.len() + dropped.len() + rejected.len(), 3);
        let fail = transform(expr, "fail_fast", 1);
        assert!(matches!(
            execute(
                &fail,
                &rows(&fail, &[2, 1, 0]),
                12,
                ShutdownToken::detached()
            ),
            Err(Error::FailFast)
        ));
        assert!(full_transform(&fail).is_err());
    }
}

#[test]
fn transform_cannot_seal_partial_fanout_or_missing_expansion_columns() {
    let expand = transform(EXPAND, "continue", 2);
    assert!(matches!(
        execute(&expand, &rows(&expand, &[2]), 2, ShutdownToken::detached()),
        Err(Error::Storage(store::Error::Stopped(Stop::Rows)))
    ));
    let missing = transform("emit each it in [] {\n  emit item = it\n}", "continue", 2);
    assert!(matches!(
        execute(
            &missing,
            &rows(&missing, &[2]),
            3,
            ShutdownToken::detached()
        ),
        Err(Error::Schema)
    ));
}

#[test]
fn spilled_transform_fanout_is_atomic_on_a_late_limit() {
    let plan = transform(EXPAND, "continue", 2);
    let records = rows(&plan, &[2; 500]);
    assert!(matches!(
        execute(&plan, &records, 1499, ShutdownToken::detached()),
        Err(Error::Storage(store::Error::Stopped(Stop::Rows)))
    ));
    let completed = execute(&plan, &records, 1500, ShutdownToken::detached()).unwrap();
    let info = completed.evidence().0;
    assert_eq!(
        (info.inputs, info.ports[0].rows, info.events),
        (500, 1000, 1500)
    );
}

#[test]
fn empty_transform_input_has_an_explicit_output_contract() {
    let plan = transform("emit scaled = n * $vars.factor", "continue", 1);
    let evidence = execute(&plan, &[], 1, ShutdownToken::detached()).unwrap();
    let manifest = evidence.evidence().0;
    assert_eq!(
        (manifest.reads, manifest.inputs, manifest.events),
        (1, 0, 0)
    );
    assert!(
        manifest
            .output_schema
            .fields
            .iter()
            .any(|field| field.name == "scaled")
    );
}

#[path = "debugger_dispatch/inspection.rs"]
mod inspection;

#[test]
fn failed_virtual_read_cannot_seal_a_prefix_even_after_spilling() {
    use clinker_exec::executor::debugger::ingress::Failure;
    for plan in [
        transform(EXPAND, "continue", 2),
        compile("inclusive", "continue", "n > 1"),
    ] {
        for count in [0, 500] {
            let data = rows(&plan, &vec![2; count]);
            for failure in [ReadFailure::Source, ReadFailure::Incomplete] {
                let result =
                    execute_input(&plan, &data, 2000, ShutdownToken::detached(), Err(failure));
                assert_eq!(result.err(), Some(Error::Input(Failure::Read(failure))));
            }
            let complete = execute(&plan, &data, 2000, ShutdownToken::detached()).unwrap();
            assert_eq!(complete.evidence().0.reads, count as u64 + 1);
        }
    }
}

#[path = "debugger_support/golden.rs"]
mod golden;

#[test]
fn virtual_route_never_reads_configured_source_or_publishes_sinks() {
    let root = tempfile::tempdir().unwrap();
    let ports = ["zeta", "alpha", "remaining"];
    for port in ports {
        std::fs::write(root.path().join(format!("{port}.csv")), b"untouched").unwrap();
    }
    // The configured source does not exist. Exercise both matched outputs,
    // the default and a continuing error, then abort a second capture.
    let plan = compile_in(
        "inclusive",
        "continue",
        "1 / (n - 1) > 0",
        &ports,
        &format!("{}/", root.path().display()),
    );
    let data = rows(&plan, &[2, 1, 0]);
    let evidence = execute(&plan, &data, 12, ShutdownToken::detached()).unwrap();
    assert_eq!(evidence.evidence().0.rejected, 1);
    assert!(
        evidence
            .evidence()
            .0
            .ports
            .iter()
            .all(|port| port.rows == 1)
    );
    drop(evidence);
    assert!(execute(&plan, &data, 1, ShutdownToken::detached()).is_err());
    assert_eq!(root.path().read_dir().unwrap().count(), ports.len());
    for port in ports {
        assert_eq!(
            std::fs::read(root.path().join(format!("{port}.csv"))).unwrap(),
            b"untouched"
        );
    }
}
