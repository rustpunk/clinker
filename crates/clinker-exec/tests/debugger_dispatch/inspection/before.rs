use super::*;
use clinker_exec::executor::debugger::outcomes::{Execution, Operator, Recorder};

fn before(plan: &CompiledPlan, target: &str, values: &[i64]) -> Result<Execution, Error> {
    let data = snapshot_rows(plan, values);
    with_selection(plan, target, None, Phase::Before, |cut| {
        let root = tempfile::tempdir().unwrap();
        let mut slot = [9; 4096];
        let result = RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
        )
        .dispatch_virtual_cut(
            cut,
            Snapshot {
                completion: Ok(()),
                source: &AuthoredNodeAddress::new(&[], "orders"),
                revision: [7; 32],
                rows: &data,
            },
            Resources {
                budget: Arc::new(MemoryArbitrator::with_policy(
                    16384,
                    0.8,
                    0.6,
                    Box::new(NoOpPolicy),
                )),
                root: root.path(),
                cancel: ShutdownToken::detached(),
            },
            &mut slot,
        );
        assert_eq!(slot, [0; 4096]);
        result
    })
}

pub(super) fn held(execution: Execution) -> RetainedExecution {
    let root = tempfile::tempdir().unwrap();
    execution
        .retain(
            OWNER,
            Lease {
                root: root.path(),
                bytes: NonZeroU64::new(1 << 20).unwrap(),
                lifetime: Duration::from_secs(60),
                revoked: ShutdownToken::detached(),
            },
            &mut [0; 4096],
        )
        .unwrap()
}

fn visible(handle: &mut RetainedExecution, cut: &Cut<'_>) -> Vec<String> {
    let mut out = [0; 4096];
    let page = handle
        .inspect(
            request(
                cut,
                0,
                &[Grant {
                    terminal: 0,
                    field: "n",
                }],
            ),
            &ShutdownToken::detached(),
            &mut [0; 4096],
            &mut out,
        )
        .unwrap();
    assert_eq!(page.end, End::Complete);
    std::str::from_utf8(page.json)
        .unwrap()
        .lines()
        .map(|line| {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(event["outcome"], "row");
            assert!(event.get("input").is_none());
            event["cells"][0]["value"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[test]
fn direct_input_stops_before_failing_target_even_for_reverification() {
    let plan = transform("filter 1 / (n - 1) > 0\nemit n = n", "fail_fast", 1);
    let data = snapshot_rows(&plan, &[1]);
    assert!(matches!(
        execute(&plan, &data, 10, ShutdownToken::detached()),
        Err(Error::FailFast)
    ));
    let mut handle = held(before(&plan, "pick", &[1]).unwrap());
    with_selection(&plan, "pick", None, Phase::Before, |cut| {
        assert_eq!(visible(&mut handle, &cut), ["1"]);
        check_cut(&mut handle, cut, &data, |_| {}).unwrap();
    });
    with_cut(&plan, None, |cut| {
        assert!(matches!(
            handle.inspect(
                request(&cut, 0, &[]),
                &ShutdownToken::detached(),
                &mut [0; 4096],
                &mut [0; 4096]
            ),
            Err(Access::Invalid)
        ));
        assert_eq!(
            check_cut(&mut handle, cut, &data, |_| {}),
            Err(Failure::Session(Access::Invalid))
        );
    });
}

#[test]
fn captures_transform_and_route_ingress_in_order_with_private_siblings() {
    let plan = chain(EXPAND, "continue");
    let values = [2, 1, 0];
    let data = snapshot_rows(&plan, &values);
    for (target, expected) in [
        ("via", vec!["2", "12", "1", "11", "0", "10"]),
        ("pick", vec!["2", "12", "11", "10"]),
    ] {
        let mut handle = held(before(&plan, target, &values).unwrap());
        with_selection(&plan, target, None, Phase::Before, |cut| {
            retained::verify(&mut handle, cut, |_| {})
        })
        .unwrap();
        with_selection(&plan, target, None, Phase::Before, |cut| {
            assert_eq!(visible(&mut handle, &cut), expected);
            check_cut(&mut handle, cut, &data, |_| {}).unwrap();
        });
    }
    let observations = before(&plan, "pick", &values).unwrap().into_observations();
    let (m, _) = observations.evidence();
    assert!(m.operator == Operator::Input);
    assert_eq!(m.stages.len(), 2);
    assert_eq!(
        m.stages[1].ports.iter().map(|p| p.rows).collect::<Vec<_>>(),
        [4, 3, 2]
    );
    assert_eq!(m.ports[0].rows, 4);
    assert_eq!((m.events, m.inputs, m.reads), (22, 3, 4));
    let empty = before(&plan, "pick", &[]).unwrap().into_observations();
    let (m, _) = empty.evidence();
    assert_eq!((m.events, m.inputs, m.reads), (0, 0, 1));
    assert_eq!(m.output_schema.fields[0].name, "n");
}

#[test]
fn before_cannot_be_forged_or_substituted_for_after() {
    let plan = chain(EXPAND, "continue");
    let mut handle = retain(&plan, None, &[2], ShutdownToken::detached());
    with_selection(&plan, "via", None, Phase::Before, |cut| {
        assert_eq!(cut.steps().len(), 2);
        let root = tempfile::tempdir().unwrap();
        let policy = RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
        );
        assert!(matches!(
            Recorder::new(
                policy,
                cut,
                Snapshot {
                    completion: Ok(()),
                    source: &AuthoredNodeAddress::new(&[], "orders"),
                    revision: [7; 32],
                    rows: &[]
                },
                Resources {
                    budget: Arc::new(MemoryArbitrator::with_policy(
                        16384,
                        0.8,
                        0.6,
                        Box::new(NoOpPolicy)
                    )),
                    root: root.path(),
                    cancel: ShutdownToken::detached()
                }
            ),
            Err(Error::Unsupported)
        ));
    });
    with_selection(&plan, "pick", None, Phase::Before, |cut| {
        assert_eq!(
            check_cut(&mut handle, cut, &snapshot_rows(&plan, &[2]), |_| {}),
            Err(Failure::Session(Access::Invalid))
        );
    });
}

#[test]
fn upstream_failure_and_capture_limits_apply_before_the_target() {
    let failing = chain("filter 1 / (n - 1) > 0\nemit n = n", "fail_fast");
    assert!(matches!(
        before(&failing, "pick", &[2, 1]),
        Err(Error::FailFast)
    ));
    let plan = chain(EXPAND, "continue");
    // One input, two expansions, three matches and two captured copies.
    let values = [2; 500];
    let mut handle = held(before(&plan, "pick", &values).unwrap());
    with_selection(&plan, "pick", None, Phase::Before, |cut| {
        check_cut(&mut handle, cut, &snapshot_rows(&plan, &values), |_| {}).unwrap();
    });
    assert!(matches!(
        before(&plan, "pick", &[2; 501]),
        Err(Error::Storage(store::Error::Stopped(Stop::Rows)))
    ));
}

#[path = "composition.rs"]
mod composition;
