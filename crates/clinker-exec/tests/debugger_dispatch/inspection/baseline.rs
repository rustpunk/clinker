use super::*;
use clinker_exec::executor::debugger::session::inspection::baseline::{Baseline, Error as Failure};

fn check(
    handle: &mut RetainedExecution,
    plan: &CompiledPlan,
    port: Option<&str>,
    data: &[Record],
    configure: impl FnOnce(&mut Baseline<'_>),
) -> Result<StorageReport, Failure> {
    with_cut(plan, port, |cut| check_cut(handle, cut, data, configure))
}

fn check_cut(
    handle: &mut RetainedExecution,
    cut: Cut<'_>,
    data: &[Record],
    configure: impl FnOnce(&mut Baseline<'_>),
) -> Result<StorageReport, Failure> {
    let root = tempfile::tempdir().unwrap();
    let budget = Arc::new(MemoryArbitrator::with_policy(
        16384,
        0.8,
        0.6,
        Box::new(NoOpPolicy),
    ));
    let source = AuthoredNodeAddress::new(&[], "orders");
    let result = {
        let mut request = Baseline {
            scope: OWNER,
            policy: RunPolicy::new(
                NonZeroUsize::MIN,
                PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
            ),
            cut,
            snapshot: Snapshot {
                completion: Ok(()),
                source: &source,
                revision: [7; 32],
                rows: data,
            },
            resources: Resources {
                budget: budget.clone(),
                root: root.path(),
                cancel: ShutdownToken::detached(),
            },
            lease: Lease {
                root: root.path(),
                bytes: NonZeroU64::new(1 << 20).unwrap(),
                lifetime: Duration::from_secs(60),
                revoked: ShutdownToken::detached(),
            },
        };
        configure(&mut request);
        let mut read = [8; 4096];
        let mut encode = [9; 4096];
        let result = handle.verify_baseline(request, &mut read, &mut encode);
        assert_eq!(read, [0; 4096]);
        assert_eq!(encode, [0; 4096]);
        result
    };
    assert_eq!(budget.consumer_count(), 0);
    assert_eq!(budget.cumulative_spill_bytes(), 0);
    assert_eq!(budget.sum_consumer_usage(), 0);
    result
}

#[test]
fn reproduces_recompiled_route_including_hidden_branches_and_empty_input() {
    let plan = compile("inclusive", "continue", "n > 1");
    let fresh = compile("inclusive", "continue", "n > 1");
    let port = Some("remaining");
    for values in [&[][..], &[1, 2, 0]] {
        let mut handle = retain(&plan, port, values, ShutdownToken::detached());
        let data = snapshot_rows(&fresh, values);
        check(&mut handle, &fresh, port, &data, |_| {}).unwrap();
    }
}

#[test]
fn verifies_spilled_expansion_and_continuing_rejects_and_drops() {
    for expr in [EXPAND, "filter 1 / (n - 1) > 0\nemit n = n"] {
        let plan = transform(expr, "continue", 2);
        let values: Vec<_> = (0..500).collect();
        let mut handle = retain(&plan, None, &values, ShutdownToken::detached());
        let data = snapshot_rows(&plan, &values);
        assert_eq!(
            check(&mut handle, &plan, None, &data, |r| r.lease.bytes =
                NonZeroU64::MIN),
            Err(Failure::Session(Access::Quota))
        );
        check(&mut handle, &plan, None, &data, |_| {}).unwrap();
    }
}

#[test]
fn refuses_changed_selection_policy_and_input_before_execution() {
    let plan = compile("inclusive", "continue", "n > 1");
    let edit = compile("inclusive", "continue", "n > 2");
    let port = Some("remaining");
    let mut handle = retain(&plan, port, &[1, 2], ShutdownToken::detached());
    let data = snapshot_rows(&plan, &[1, 2]);
    let invalid = Err(Failure::Session(Access::Invalid));
    assert_eq!(check(&mut handle, &edit, port, &data, |_| {}), invalid);
    assert_eq!(
        check(&mut handle, &plan, Some("alpha"), &data, |_| {}),
        invalid
    );
    assert_eq!(
        check(&mut handle, &plan, port, &data, |r| r.snapshot.revision =
            [8; 32]),
        invalid
    );
    assert_eq!(
        check(&mut handle, &plan, port, &data, |r| r.policy =
            RunPolicy::new(
                NonZeroUsize::MIN,
                PreviewPolicy::RecordsPerSource(NonZeroU64::MIN)
            )),
        Err(Failure::Policy)
    );
    for different in [
        snapshot_rows(&plan, &[2, 1]),
        rows(&plan, &[1, 2]),
        snapshot_rows(&plan, &[1]),
    ] {
        assert_eq!(
            check(&mut handle, &plan, port, &different, |r| r.lease.bytes =
                NonZeroU64::MIN),
            Err(Failure::Input)
        );
    }
    check(&mut handle, &plan, port, &data, |_| {}).unwrap();
}

#[test]
fn denied_access_preserves_owner_but_revocation_and_cancel_close_storage() {
    let plan = transform("emit n = n", "continue", 1);
    let data = snapshot_rows(&plan, &[1]);
    for cancel in [true, false] {
        let revoked = ShutdownToken::detached();
        let mut handle = retain(&plan, None, &[1], revoked.clone());
        assert_eq!(
            check(&mut handle, &plan, None, &data, |r| r.scope.user = [9; 32]),
            Err(Failure::Session(Access::Denied))
        );
        check(&mut handle, &plan, None, &data, |_| {}).unwrap();
        let result = check(&mut handle, &plan, None, &data, |r| {
            if cancel {
                r.resources.cancel.request();
            } else {
                revoked.request();
            }
        });
        assert_eq!(
            result,
            Err(Failure::Session(if cancel {
                Access::Cancelled
            } else {
                Access::Revoked
            }))
        );
        assert_eq!(handle.sweep(), Err(Access::Released));
    }
}

fn chain(first: &str, strategy: &str) -> CompiledPlan {
    chain_target(first, strategy, "emit n = n * 3")
}

fn chain_target(first: &str, strategy: &str, target: &str) -> CompiledPlan {
    let yaml = format!(
        r#"
pipeline:
  name: chain
error_handling:
  strategy: {strategy}
nodes:
  - type: source
    name: orders
    config: {{name: orders, type: csv, path: orders.csv, schema: [{{name: n, type: int}}]}}
  - type: transform
    name: expand
    input: orders
    config:
      max_expansion: 2
      cxl: |
        {}
  - type: route
    name: via
    input: expand
    config:
      mode: inclusive
      conditions:
        chosen: 'n > 1'
        other: 'n >= 10'
      default: remaining
  - type: transform
    name: pick
    input: via.chosen
    config:
      cxl: |
        {}
  - type: sink
    name: out
    input: pick
    config: {{name: out, type: csv, path: out.csv}}
"#,
        first.replace('\n', "\n        "),
        target.replace('\n', "\n        ")
    );
    parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap()
}

#[test]
fn multi_stage_preserves_expansion_order_and_hides_intermediate_ports() {
    let plan = chain(EXPAND, "continue");
    let values = [2, 1, 0];
    let data = snapshot_rows(&plan, &values);
    let observations = execute(&plan, &data, 100, ShutdownToken::detached()).unwrap();
    let (m, _) = observations.evidence();
    assert_eq!(m.inputs, 3);
    assert_eq!(m.stages.len(), 2);
    assert_eq!(m.stages[0].ports[0].rows, 6);
    let route = &m.stages[1];
    assert_eq!(route.ports[route.forward].name.as_deref(), Some("chosen"));
    assert_eq!(
        route.ports.iter().map(|p| p.rows).collect::<Vec<_>>(),
        [4, 3, 2]
    );
    assert_eq!(m.ports[0].rows, 4);
    assert_eq!(m.events, 22);
    drop(observations);
    let mut handle = retain(&plan, None, &values, ShutdownToken::detached());
    check(&mut handle, &plan, None, &data, |_| {}).unwrap();
    let (csv, _, _) = full_transform(&plan).unwrap();
    let expected: Vec<_> = csv.lines().skip(1).collect();
    assert_eq!(expected, ["6", "36", "33", "30"]);
    with_cut(&plan, None, |cut| {
        let mut read = [0; 4096];
        let mut out = [0; 4096];
        let grant = [Grant {
            terminal: 0,
            field: "n",
        }];
        let page = handle
            .inspect(
                request(&cut, 0, &grant),
                &ShutdownToken::detached(),
                &mut read,
                &mut out,
            )
            .unwrap();
        let actual: Vec<_> = std::str::from_utf8(page.json)
            .unwrap()
            .lines()
            .map(|line| {
                let event: serde_json::Value = serde_json::from_str(line).unwrap();
                assert!(event.get("input").is_none());
                event["cells"][0]["value"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(actual, expected);
    });
    assert!(matches!(
        execute(&plan, &data, 21, ShutdownToken::detached()),
        Err(Error::Storage(store::Error::Stopped(Stop::Rows)))
    ));
}

#[test]
fn intermediate_rejections_and_drops_never_become_target_results() {
    let expr = "filter 1 / (n - 1) > 0\nemit n = n";
    let plan = chain(expr, "continue");
    let data = rows(&plan, &[2, 1, 0]);
    let evidence = execute(&plan, &data, 100, ShutdownToken::detached()).unwrap();
    let (m, _) = evidence.evidence();
    assert_eq!((m.stages[0].dropped, m.stages[0].rejected), (1, 1));
    assert_eq!((m.dropped, m.rejected, m.ports[0].rows), (0, 0, 1));
    let fail = chain(expr, "fail_fast");
    assert!(matches!(
        execute(&fail, &data, 100, ShutdownToken::detached()),
        Err(Error::FailFast)
    ));
}

#[test]
fn multi_stage_parent_links_survive_spill_and_point_to_selected_copy() {
    let plan = chain(EXPAND, "continue");
    let data = rows(&plan, &[2; 500]);
    let evidence = execute(&plan, &data, 5000, ShutdownToken::detached()).unwrap();
    let (m, _) = evidence.evidence();
    assert_eq!(m.events, 4000);
    let root = tempfile::tempdir().unwrap();
    let mut slot = [0; 4096];
    let mut session = Session::commit_observations(
        OWNER,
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
    let mut count = 0;
    session
        .visit(OWNER, &ShutdownToken::detached(), &mut slot, |part| {
            let Part::Frame(bytes) = part else { return };
            let (pos, event) = decode(bytes).unwrap();
            let View::Row(origin, _) = event else {
                panic!("expected row")
            };
            let base = count / 8 * 8;
            let (port, parent) = [
                (0, None),
                (1, Some(0)),
                (2, Some(1)),
                (0, Some(2)),
                (1, Some(0)),
                (2, Some(4)),
                (3, Some(4)),
                (0, Some(5)),
            ][(count % 8) as usize];
            assert_eq!(pos.sequence, count);
            assert_eq!(pos.port, port);
            assert_eq!(pos.parent, parent.map(|n| base + n));
            assert_eq!(origin.ordinal, count / 8 + 1);
            count += 1;
        })
        .unwrap();
    assert_eq!(count, 4000);
}

#[path = "before.rs"]
mod before;

#[test]
fn matching_bytes_without_eof_never_authorize_a_rerun() {
    let plan = chain(EXPAND, "continue");
    let values = [2, 1, 0];
    let data = snapshot_rows(&plan, &values);
    let mut handle = retain(&plan, None, &values, ShutdownToken::detached());
    for failure in [ReadFailure::Source, ReadFailure::Incomplete] {
        assert_eq!(
            check(&mut handle, &plan, None, &data, |r| {
                r.snapshot.completion = Err(failure);
                r.lease.bytes = NonZeroU64::MIN;
            }),
            Err(Failure::Input)
        );
    }
    check(&mut handle, &plan, None, &data, |_| {}).unwrap();
}

#[test]
fn equivalent_multi_stage_outcomes_reproduce_across_memory_limits() {
    let plan = chain(EXPAND, "continue");
    let values = [2; 500];
    let data = snapshot_rows(&plan, &values);
    let cancel = ShutdownToken::detached();
    for (original, fresh) in [(16384, 4 << 20), (4 << 20, 16384)] {
        let mut handle =
            retain_with_memory(&plan, None, &values, ShutdownToken::detached(), original);
        let report = handle.storage_report(OWNER, &cancel).unwrap();
        assert_eq!(report.events, 4000);
        assert_eq!(report.spill_bytes > 0, original == 16384);
        assert!(report.spill_bytes <= report.frame_bytes);
        assert!(report.peak_page_bytes > 0 && report.peak_page_bytes <= original);
        assert!(report.retained_bytes > report.frame_bytes + 32);
        let budget = Arc::new(MemoryArbitrator::with_policy(
            fresh,
            0.8,
            0.6,
            Box::new(NoOpPolicy),
        ));
        let rerun = check(&mut handle, &plan, None, &data, |request| {
            request.resources.budget = budget.clone()
        })
        .unwrap();
        assert_eq!(rerun.spill_bytes > 0, fresh == 16384);
        assert!(rerun.peak_page_bytes > 0 && rerun.peak_page_bytes <= fresh);
        assert_eq!(rerun.retained_bytes, report.retained_bytes);
        assert_eq!(rerun.frame_bytes, report.frame_bytes);
        assert_eq!(rerun.events, report.events);
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(budget.sum_consumer_usage(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert_eq!(handle.storage_report(OWNER, &cancel), Ok(report));
    }
}

#[test]
fn private_accounting_rechecks_authority_even_for_zero_events() {
    let plan = transform("emit n = n", "continue", 1);
    let revoked = ShutdownToken::detached();
    let mut handle = retain(&plan, None, &[], revoked.clone());
    let cancel = ShutdownToken::detached();
    assert_eq!(
        handle.storage_report(
            Scope {
                user: [9; 32],
                ..OWNER
            },
            &cancel
        ),
        Err(Access::Denied)
    );
    let empty = handle.storage_report(OWNER, &cancel).unwrap();
    assert_eq!(
        (
            empty.events,
            empty.frame_bytes,
            empty.spill_bytes,
            empty.peak_page_bytes
        ),
        (0, 0, 0, 0)
    );
    assert!(empty.retained_bytes > 32);
    revoked.request();
    assert_eq!(handle.storage_report(OWNER, &cancel), Err(Access::Revoked));
    assert_eq!(handle.storage_report(OWNER, &cancel), Err(Access::Released));
}

#[path = "retained.rs"]
mod retained;

#[path = "edit.rs"]
mod edit;
