#![cfg(feature = "debugger")]

use clinker_exec::{
    executor::{
        PreviewPolicy, RunPolicy,
        debugger::{
            Stop,
            ingress::Resources,
            outcomes::{Error, Manifest, Outcome, Recorder},
            sample::Snapshot,
            session::{Lease, Part, Scope, Session},
            store,
            transcript::{self, View},
        },
    },
    pipeline::{
        memory::{MemoryArbitrator, NoOpPolicy},
        shutdown::ShutdownToken,
    },
};
use clinker_plan::{
    CompileContext,
    config::{composition::AuthoredNodeAddress, parse_config},
    plan::debugger::{Port, Selector, cut::*},
};
use clinker_record::{Record, SchemaBuilder, Value};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};

const TRANSFORM: &str = r#"  - type: transform
    name: shape
    input: orders
    config: { cxl: 'emit label = label' }"#;
const EXPAND: &str = r#"  - type: transform
    name: shape
    input: orders
    config:
      max_expansion: 2
      cxl: |
        filter label != "skip"
        emit each it in [label, label] {
          emit label = it
        }"#;
const ROUTE: &str = r#"  - type: route
    name: shape
    input: orders
    config:
      mode: inclusive
      conditions:
        zeta: 'label != "other"'
        alpha: 'label != "skip"'
      default: remaining"#;

fn row(index: u64) -> Record {
    Record::new(
        SchemaBuilder::new()
            .with_field("label")
            .with_field("$widened")
            .with_field("$source.file")
            .with_field("$source.name")
            .with_field("$source.event_time")
            .build(),
        vec![
            Value::string_unique(&format!("{index}-{}", "x".repeat(512))),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    )
}

fn pipeline(operator: &str) -> String {
    let route = operator.contains("type: route");
    let suffix = if route { ".remaining" } else { "" };
    format!(
        r#"
pipeline: {{name: sample}}
nodes:
  - type: source
    name: orders
    config: {{name: orders, type: csv, path: orders.csv, schema: [{{name: label, type: string}}]}}
{operator}
  - type: sink
    name: out
    input: shape{suffix}
    config: {{name: out, type: csv, path: out.csv}}
"#
    )
}
fn with_recorder(
    operator: &str,
    count: u64,
    events: u64,
    run: impl FnOnce(Recorder<'_, '_>, &MemoryArbitrator, ShutdownToken),
) {
    let route = operator.contains("type: route");
    let yaml = pipeline(operator);
    let plan = parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    let vars = Default::default();
    let observed = plan.debug_observation_identity(&vars).unwrap();
    let source = AuthoredNodeAddress::new(&[], "orders");
    let policy = Policy {
        virtual_inputs: vec![source.clone()],
    };
    let scan = NonZeroU64::new(count + 1).unwrap();
    let cut = plan
        .preview_cut(Request {
            observed: &observed,
            variables: &vars,
            policy: &policy,
            target: Selector {
                address: AuthoredNodeAddress::new(&[], "shape"),
                port: route.then(|| Port::Output("remaining".into())),
            },
            phase: Phase::After,
            capture: Capture::Record,
            limits: Limits {
                sources: NonZeroU64::MIN,
                rows: NonZeroU64::new(events).unwrap(),
                bytes: NonZeroU64::new(1 << 20).unwrap(),
                scan,
            },
        })
        .unwrap();
    let rows: Vec<_> = (1..=count).map(row).collect();
    let root = tempfile::tempdir().unwrap();
    let budget = Arc::new(MemoryArbitrator::with_policy(
        16384,
        0.8,
        0.6,
        Box::new(NoOpPolicy),
    ));
    let cancel = ShutdownToken::detached();
    let recorder = Recorder::new(
        RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::RecordsPerSource(scan)),
        cut,
        Snapshot {
            completion: Ok(()),
            source: &source,
            revision: [7; 32],
            rows: &rows,
        },
        Resources {
            budget: budget.clone(),
            root: root.path(),
            cancel: cancel.clone(),
        },
    )
    .unwrap();
    run(recorder, &budget, cancel);
    assert_eq!(budget.consumer_count(), 0);
    assert_eq!(budget.sum_consumer_usage(), 0);
    assert_eq!(budget.cumulative_spill_bytes(), 0);
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[test]
fn hidden_fanout_survives_spill_and_empty_default_is_explicit() {
    with_recorder(ROUTE, 100, 300, |mut recorder, budget, _| {
        let mut slot = [0; 4096];
        let names = ["zeta".into(), "alpha".into()];
        while let Some((ordinal, _)) = recorder.next_input(&mut slot).unwrap() {
            recorder
                .finish_input(ordinal, Outcome::Routed(&names), &mut slot)
                .unwrap();
        }
        assert!(budget.cumulative_spill_bytes() > 0);
        let observations = recorder.seal().unwrap();
        let (info, seal) = observations.evidence();
        assert_eq!((info.reads, info.inputs, info.events), (101, 100, 300));
        assert_eq!(
            info.ports
                .iter()
                .map(|p| (p.name.as_deref(), p.rows, p.visible))
                .collect::<Vec<_>>(),
            [
                (Some("zeta"), 100, false),
                (Some("alpha"), 100, false),
                (Some("remaining"), 0, true)
            ]
        );
        let scope = Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        };
        let root = tempfile::tempdir().unwrap();
        let lease = Lease {
            root: root.path(),
            bytes: NonZeroU64::new(1 << 20).unwrap(),
            lifetime: Duration::from_secs(60),
            revoked: ShutdownToken::detached(),
        };
        let mut session =
            Session::commit_observations(scope, lease, observations, &mut slot).unwrap();
        assert_eq!(budget.consumer_count(), 0);
        let mut manifest = None;
        let mut hash = blake3::Hasher::new();
        let mut sequence = 0;
        session
            .visit(
                scope,
                &ShutdownToken::detached(),
                &mut slot,
                |part| match part {
                    Part::Manifest(data) => {
                        manifest = Some(serde_json::from_slice::<Manifest>(data).unwrap())
                    }
                    Part::Frame(data) => {
                        let (pos, event) = transcript::decode(data).unwrap();
                        let View::Row(origin, _) = event else {
                            panic!()
                        };
                        assert_eq!(pos.sequence, sequence);
                        assert_eq!(origin.ordinal, sequence / 3 + 1);
                        assert_eq!(pos.parent, (sequence % 3 != 0).then_some(sequence / 3 * 3));
                        assert_eq!(pos.port, u32::from(sequence % 3 == 2));
                        hash.update(data);
                        sequence += 1;
                    }
                },
            )
            .unwrap();
        assert_eq!(sequence, 300);
        let mut manifest = manifest.unwrap();
        let digest = *hash.finalize().as_bytes();
        assert!(manifest.verify(digest, seal));
        manifest.ports.swap(0, 1);
        assert!(!manifest.verify(digest, seal));
    });
}

#[test]
fn transform_emissions_drops_and_rejections_are_distinct() {
    with_recorder(EXPAND, 3, 7, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        let rows = [row(1), row(2)];
        for outcome in [
            Outcome::Transformed(&rows),
            Outcome::Dropped,
            Outcome::Rejected("invalid input"),
        ] {
            let (ordinal, _) = recorder.next_input(&mut slot).unwrap().unwrap();
            recorder.finish_input(ordinal, outcome, &mut slot).unwrap();
        }
        assert!(recorder.next_input(&mut slot).unwrap().is_none());
        let data = recorder.seal().unwrap();
        let (m, seal) = data.evidence();
        assert_eq!(
            (m.events, m.inputs, m.dropped, m.rejected, m.ports[0].rows),
            (7, 3, 1, 1, 2)
        );
        assert!(m.verify(m.frames, seal));
    });
}

#[test]
fn route_contract_refuses_duplicate_reordered_unknown_and_mixed_default() {
    for branches in [
        vec!["alpha", "alpha"],
        vec!["alpha", "zeta"],
        vec!["missing"],
        vec!["alpha", "remaining"],
        vec![],
    ] {
        with_recorder(ROUTE, 1, 4, |mut recorder, _, _| {
            let mut slot = [0; 2048];
            recorder.next_input(&mut slot).unwrap();
            let names = branches.into_iter().map(str::to_owned).collect::<Vec<_>>();
            assert_eq!(
                recorder.finish_input(1, Outcome::Routed(&names), &mut slot),
                Err(Error::Port)
            );
            assert!(recorder.seal().is_err());
        });
    }
    with_recorder(
        &ROUTE.replace("inclusive", "exclusive"),
        1,
        4,
        |mut recorder, _, _| {
            let mut slot = [0; 2048];
            recorder.next_input(&mut slot).unwrap();
            assert_eq!(
                recorder.finish_input(
                    1,
                    Outcome::Routed(&["zeta".into(), "alpha".into()]),
                    &mut slot
                ),
                Err(Error::Port)
            );
        },
    );
}

#[test]
fn partial_fanout_missing_input_and_cancelled_read_never_seal() {
    with_recorder(ROUTE, 1, 2, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        recorder.next_input(&mut slot).unwrap();
        assert_eq!(
            recorder.finish_input(
                1,
                Outcome::Routed(&["zeta".into(), "alpha".into()]),
                &mut slot
            ),
            Err(Error::Storage(store::Error::Stopped(Stop::Rows)))
        );
        assert!(recorder.seal().is_err());
    });
    with_recorder(TRANSFORM, 1, 2, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        recorder.next_input(&mut slot).unwrap();
        assert!(matches!(
            recorder.next_input(&mut slot),
            Err(Error::Coverage)
        ));
        assert!(recorder.seal().is_err());
    });
    with_recorder(TRANSFORM, 1, 2, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        recorder.next_input(&mut slot).unwrap();
        assert_eq!(
            recorder.finish_input(2, Outcome::Dropped, &mut slot),
            Err(Error::Coverage)
        );
        assert!(recorder.seal().is_err());
    });
    with_recorder(TRANSFORM, 1, 2, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        recorder.next_input(&mut slot).unwrap();
        recorder
            .finish_input(1, Outcome::Transformed(&[row(1)]), &mut slot)
            .unwrap();
        assert!(recorder.seal().is_err());
    });
    with_recorder(TRANSFORM, 0, 1, |mut recorder, _, cancel| {
        assert!(recorder.next_input(&mut [0; 1024]).unwrap().is_none());
        cancel.request();
        assert!(recorder.seal().is_err());
    });
}

#[test]
fn empty_snapshot_still_binds_port_schemas_and_default() {
    with_recorder(ROUTE, 0, 1, |mut recorder, _, _| {
        assert!(recorder.next_input(&mut []).unwrap().is_none());
        let observations = recorder.seal().unwrap();
        let (info, seal) = observations.evidence();
        assert_eq!((info.inputs, info.reads, info.events), (0, 1, 0));
        assert_eq!(info.input_schema.fields[0].name, "label");
        assert_eq!(info.input_schema.fields[0].ty, cxl::typecheck::Type::String);
        assert!(info.ports.iter().all(|port| port.rows == 0));
        let mut restored: Manifest =
            serde_json::from_slice(&serde_json::to_vec(info).unwrap()).unwrap();
        assert!(restored.verify(info.frames, seal));
        restored.output_schema.fields[0].name = "other".into();
        assert!(!restored.verify(info.frames, seal));
    });
}

#[test]
fn exclusive_default_and_rejected_inputs_are_never_double_counted() {
    with_recorder(
        &ROUTE.replace("inclusive", "exclusive"),
        2,
        4,
        |mut recorder, _, _| {
            let mut slot = [0; 4096];
            recorder.next_input(&mut slot).unwrap();
            recorder
                .finish_input(1, Outcome::Routed(&["remaining".into()]), &mut slot)
                .unwrap();
            recorder.next_input(&mut slot).unwrap();
            recorder
                .finish_input(2, Outcome::Rejected("predicate failed"), &mut slot)
                .unwrap();
            assert!(recorder.next_input(&mut slot).unwrap().is_none());
            let data = recorder.seal().unwrap();
            let (m, _) = data.evidence();
            assert_eq!(
                (
                    m.ports[0].rows,
                    m.ports[1].rows,
                    m.ports[2].rows,
                    m.rejected
                ),
                (0, 0, 1, 1)
            );
        },
    );
}

#[test]
fn transform_multiplicity_is_limited_by_the_compiled_program() {
    for (operator, outputs) in [(TRANSFORM, 2), (EXPAND, 3)] {
        with_recorder(operator, 1, 10, |mut recorder, _, _| {
            let mut slot = [0; 2048];
            recorder.next_input(&mut slot).unwrap();
            let rows: Vec<_> = (0..outputs).map(row).collect();
            assert_eq!(
                recorder.finish_input(1, Outcome::Transformed(&rows), &mut slot),
                Err(Error::Port)
            );
            assert!(recorder.seal().is_err());
        });
    }
    with_recorder(TRANSFORM, 1, 2, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        recorder.next_input(&mut slot).unwrap();
        assert_eq!(
            recorder.finish_input(1, Outcome::Dropped, &mut slot),
            Err(Error::Port)
        );
    });
}

#[test]
fn drop_permission_matches_the_compiled_executor_on_empty_expansion() {
    use clinker_exec::executor::{PipelineExecutor, PipelineRunParams, single_file_reader};
    use std::{
        collections::HashMap,
        io::{Cursor, Write},
    };
    for (program, filtered) in [
        ("filter label == \"other\"\nemit label = label", true),
        ("emit each it in [] outer {\n  emit item = it\n}", false),
        ("emit each it in [] {\n  emit label = it\n}", false),
        (
            "emit each it in [label] outer {\n  emit each child in [] {\n    emit label = child\n  }\n}",
            false,
        ),
    ] {
        let transform = format!(
            "  - type: transform\n    name: shape\n    input: orders\n    config:\n      cxl: |\n        {}",
            program.replace('\n', "\n        ")
        );
        let plan = parse_config(&pipeline(&transform))
            .unwrap()
            .compile(&CompileContext::default())
            .unwrap();
        let readers = HashMap::from([(
            "orders".to_owned(),
            single_file_reader("orders.csv", Box::new(Cursor::new(b"label\ninput\n"))),
        )]);
        let writers = HashMap::from([(
            "out".to_owned(),
            Box::new(std::io::sink()) as Box<dyn Write + Send>,
        )]);
        let report = PipelineExecutor::run_plan_with_readers_writers(
            &plan,
            readers,
            writers,
            &PipelineRunParams::default(),
        )
        .unwrap_or_else(|e| panic!("{program}: {e}"));
        assert_eq!(
            report.counters.records_written,
            u64::from(!filtered),
            "{program}"
        );
        assert_eq!(
            report.counters.filtered_count,
            u64::from(filtered),
            "{program}"
        );
        assert_eq!(report.counters.dlq_count, 0);
        with_recorder(&transform, 1, 2, |mut recorder, _, _| {
            let mut slot = [0; 4096];
            recorder.next_input(&mut slot).unwrap();
            let result = recorder.finish_input(1, Outcome::Dropped, &mut slot);
            if filtered {
                result.unwrap();
                assert!(recorder.next_input(&mut slot).unwrap().is_none());
                assert_eq!(recorder.seal().unwrap().evidence().0.dropped, 1);
            } else {
                assert_eq!(result, Err(Error::Port));
                assert!(recorder.seal().is_err());
            }
        });
    }
}

#[test]
fn unmaterialized_expansion_column_is_not_a_completed_output() {
    let transform = r#"  - type: transform
    name: shape
    input: orders
    config:
      cxl: |
        emit each it in [] {
          emit item = it
        }"#;
    with_recorder(transform, 1, 2, |mut recorder, _, _| {
        let mut slot = [0; 2048];
        let (_, input) = recorder.next_input(&mut slot).unwrap().unwrap();
        let result = recorder.finish_input(
            1,
            Outcome::Transformed(std::slice::from_ref(input)),
            &mut slot,
        );
        assert_eq!(result, Err(Error::Schema));
        assert!(recorder.seal().is_err());
    });
}

const OWNER: Scope = Scope {
    user: [1; 32],
    workspace: [2; 32],
    session: [3; 32],
};

fn retained_route(count: u64, swap: bool, revoked: ShutdownToken) -> Session {
    let mut retained = None;
    with_recorder(ROUTE, count, count * 2 + 1, |mut recorder, _, _| {
        let mut slot = [0; 4096];
        while let Some((ordinal, _)) = recorder.next_input(&mut slot).unwrap() {
            // Same counts, same visible output. Change only the hidden
            // branch associated with each input in the first pair.
            let alpha = ordinal == if swap { 1 } else { 2 };
            let port = if alpha { "alpha" } else { "zeta" };
            recorder
                .finish_input(ordinal, Outcome::Routed(&[port.into()]), &mut slot)
                .unwrap();
        }
        let root = tempfile::tempdir().unwrap();
        let lease = Lease {
            root: root.path(),
            bytes: NonZeroU64::new(1 << 20).unwrap(),
            lifetime: Duration::from_secs(60),
            revoked,
        };
        retained = Some(
            Session::commit_observations(OWNER, lease, recorder.seal().unwrap(), &mut slot)
                .unwrap(),
        );
    });
    retained.unwrap()
}

#[test]
fn compare_every_input_even_when_revision_is_reused() {
    use clinker_exec::executor::debugger::session::Error as AccessError;
    let mut session = retained_route(100, false, ShutdownToken::detached());
    let source = AuthoredNodeAddress::new(&[], "orders");
    let nested = AuthoredNodeAddress::new(&["call".into()], "orders");
    let cancel = ShutdownToken::detached();
    let mut compare = |source: &AuthoredNodeAddress, revision, rows: &[Record]| {
        let mut read = [9; 4096];
        let mut encoded = [9; 2048];
        let result = session.matches_snapshot(
            OWNER,
            &cancel,
            Snapshot {
                completion: Ok(()),
                source,
                revision,
                rows,
            },
            &mut read,
            &mut encoded,
        );
        assert!(read.iter().chain(&encoded).all(|b| *b == 0));
        result.unwrap()
    };
    let mut rows: Vec<_> = (1..=100).map(row).collect();
    assert!(compare(&source, [7; 32], &rows));
    assert!(!compare(&source, [8; 32], &rows));
    assert!(!compare(&nested, [7; 32], &rows));
    assert!(!compare(&source, [7; 32], &rows[..99]));
    rows.swap(98, 99);
    assert!(!compare(&source, [7; 32], &rows));
    rows.swap(98, 99);
    rows.push(row(101));
    assert!(!compare(&source, [7; 32], &rows));
    rows.pop();
    rows[99]
        .set_record_var("changed", Value::Float(-0.0))
        .unwrap();
    assert!(!compare(&source, [7; 32], &rows));
    rows[99] = row(100);
    rows[99].set("$source.name", Value::string_unique("stale"));
    assert!(!compare(&source, [7; 32], &rows));
    let mut tiny = [8; 4];
    assert_eq!(
        session.matches_snapshot(
            OWNER,
            &cancel,
            Snapshot {
                completion: Ok(()),
                source: &source,
                revision: [7; 32],
                rows: &rows
            },
            &mut [0; 4096],
            &mut tiny
        ),
        Err(AccessError::Capacity)
    );
    assert_eq!(tiny, [0; 4]);
}

#[test]
fn comparison_requires_authorized_intact_and_identical_hidden_outcomes() {
    use clinker_exec::executor::debugger::session::Error as AccessError;
    let cancel = ShutdownToken::detached();
    let revoke = ShutdownToken::detached();
    let mut base = retained_route(100, false, ShutdownToken::detached());
    let mut other = retained_route(100, false, revoke.clone());
    let foreign = Scope {
        workspace: [9; 32],
        ..OWNER
    };
    assert_eq!(
        base.same_observations(foreign, &cancel, &mut other),
        Err(AccessError::Denied)
    );
    assert_eq!(base.same_observations(OWNER, &cancel, &mut other), Ok(true));
    let mut changed = retained_route(100, true, ShutdownToken::detached());
    assert_eq!(
        base.same_observations(OWNER, &cancel, &mut changed),
        Ok(false)
    );
    revoke.request();
    assert_eq!(
        base.same_observations(OWNER, &cancel, &mut other),
        Err(AccessError::Revoked)
    );
    assert_eq!(other.sweep(), Err(AccessError::Released));
    cancel.request();
    assert_eq!(
        base.same_observations(OWNER, &cancel, &mut changed),
        Err(AccessError::Cancelled)
    );
    assert_eq!(base.sweep(), Err(AccessError::Released));
}

#[test]
fn empty_evidence_still_requires_the_original_producer() {
    let mut empty = retained_route(0, false, ShutdownToken::detached());
    for name in ["orders", "other"] {
        let snapshot = Snapshot {
            completion: Ok(()),
            source: &AuthoredNodeAddress::new(&[], name),
            revision: [7; 32],
            rows: &[],
        };
        assert_eq!(
            empty.matches_snapshot(
                OWNER,
                &ShutdownToken::detached(),
                snapshot,
                &mut [0; 4096],
                &mut []
            ),
            Ok(name == "orders")
        );
    }
}
