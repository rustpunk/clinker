use super::*;
use clinker_exec::executor::debugger::session::inspection::baseline::{Edit, RetainedBaseline};

fn run(
    handle: &mut RetainedExecution,
    base: &CompiledPlan,
    changed: &CompiledPlan,
    configure: impl FnOnce(&mut RetainedBaseline<'_>, &mut Edit<'_>),
) -> Result<RetainedExecution, Failure> {
    let root = tempfile::tempdir().unwrap();
    let fresh = || Resources {
        budget: Arc::new(MemoryArbitrator::with_policy(
            16384,
            0.8,
            0.6,
            Box::new(NoOpPolicy),
        )),
        root: root.path(),
        cancel: ShutdownToken::detached(),
    };
    let mut read = [8; 4096];
    let mut encode = [9; 4096];
    let result = with_cut(base, None, |cut| {
        with_cut(changed, None, |edited| {
            let bytes = NonZeroU64::new(1 << 20).unwrap();
            let mut original = RetainedBaseline {
                scope: OWNER,
                policy: RunPolicy::new(
                    NonZeroUsize::MIN,
                    PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
                ),
                cut,
                revision: [7; 32],
                max_atoms: NonZeroUsize::new(128).unwrap(),
                resources: fresh(),
                lease: Lease {
                    root: root.path(),
                    bytes,
                    lifetime: Duration::from_secs(60),
                    revoked: ShutdownToken::detached(),
                },
            };
            let mut edit = Edit {
                cut: edited,
                resources: fresh(),
                root: root.path(),
                bytes,
            };
            configure(&mut original, &mut edit);
            let budgets = [
                original.resources.budget.clone(),
                edit.resources.budget.clone(),
            ];
            let result = handle.replay_edit(original, edit, &mut read, &mut encode);
            for budget in budgets {
                assert_eq!(budget.consumer_count(), 0);
                assert_eq!(budget.cumulative_spill_bytes(), 0);
                assert_eq!(budget.sum_consumer_usage(), 0);
            }
            result
        })
    });
    assert_eq!(read, [0; 4096]);
    assert_eq!(encode, [0; 4096]);
    assert!(root.path().read_dir().unwrap().next().is_none());
    result
}

fn page(
    handle: &mut RetainedExecution,
    plan: &CompiledPlan,
    terminal: usize,
) -> Result<String, Access> {
    with_cut(plan, None, |cut| {
        let mut output = [0; 4096];
        let page = handle.inspect(
            request(
                &cut,
                terminal,
                &[Grant {
                    terminal,
                    field: "n",
                }],
            ),
            &ShutdownToken::detached(),
            &mut [0; 4096],
            &mut output,
        )?;
        Ok(String::from_utf8(page.json.to_owned()).unwrap())
    })
}

#[test]
fn transform_edits_reproduce_before_changing_outputs_and_inherit_revocation() {
    let base = transform("emit n = n + 1", "continue", 1);
    let changed = transform("filter n > 0\nemit n = n + 10", "continue", 1);
    let revoked = ShutdownToken::detached();
    let mut original = retain(&base, None, &[2, 0], revoked.clone());
    let before = page(&mut original, &base, 0).unwrap();
    let mut first = run(&mut original, &base, &changed, |_, _| {}).unwrap();
    let mut second = run(&mut original, &base, &changed, |_, _| {}).unwrap();
    let after = page(&mut first, &changed, 0).unwrap();
    assert!(
        after.contains(r#""value":"12""#) && after.contains("dropped"),
        "{after}"
    );
    assert_eq!(after, page(&mut second, &changed, 0).unwrap());
    assert_eq!(before, page(&mut original, &base, 0).unwrap());
    assert_eq!(page(&mut first, &base, 0), Err(Access::Invalid));
    with_cut(&changed, None, |cut| {
        retained::verify(&mut second, cut, |_| {})
    })
    .unwrap();
    revoked.request();
    assert_eq!(page(&mut first, &changed, 0), Err(Access::Revoked));
    assert_eq!(page(&mut second, &changed, 0), Err(Access::Revoked));
}

#[test]
fn route_edit_reindexes_after_changed_fanout_and_matches_fresh_execution() {
    let base = compile("inclusive", "continue", "n > 100");
    let changed = compile("inclusive", "continue", "n > 1");
    for data in [vec![], vec![2, 1, 0], vec![2; 450]] {
        let mut original = retain(&base, None, &data, ShutdownToken::detached());
        let mut expected = retain(&changed, None, &data, ShutdownToken::detached());
        let mut actual = run(&mut original, &base, &changed, |_, _| {}).unwrap();
        for terminal in 0..3 {
            assert_eq!(
                page(&mut actual, &changed, terminal).unwrap(),
                page(&mut expected, &changed, terminal).unwrap()
            );
        }
        with_cut(&changed, None, |cut| {
            retained::verify(&mut actual, cut, |_| {})
        })
        .unwrap();
    }
}

#[test]
fn refused_edits_do_not_publish_or_replace_original() {
    let base = transform("emit n = n + 1", "continue", 1);
    let changed = transform("emit n = n + 2", "continue", 1);
    let new_read = transform("emit n = n + $vars.factor", "continue", 1);
    let mut original = retain(&base, None, &[1], ShutdownToken::detached());
    for plan in [&base, &new_read] {
        assert!(matches!(
            run(&mut original, &base, plan, |_, _| {}),
            Err(Failure::Fragment(ReplayRefusal::Incompatible))
        ));
    }
    assert!(matches!(
        run(&mut original, &base, &changed, |a, b| b.resources.budget =
            a.resources.budget.clone()),
        Err(Failure::SharedBudget)
    ));
    assert!(matches!(
        run(&mut original, &base, &changed, |a, _| a.lease.bytes =
            NonZeroU64::MIN),
        Err(Failure::Session(Access::Quota))
    ));
    assert!(matches!(
        run(&mut original, &base, &changed, |_, b| b.bytes =
            NonZeroU64::MIN),
        Err(Failure::Session(Access::Quota))
    ));
    assert!(matches!(
        run(&mut original, &base, &changed, |a, _| a.revision = [8; 32]),
        Err(Failure::Session(Access::Invalid))
    ));
    assert!(run(&mut original, &base, &changed, |_, _| {}).is_ok());
}

#[test]
fn original_must_finish_before_a_failing_edited_operator_can_run() {
    let base = compile("inclusive", "fail_fast", "n > 1");
    let changed = compile("inclusive", "fail_fast", "1 / (n - 1) > 0");
    let mut original = retain(&base, None, &[1], ShutdownToken::detached());
    assert!(matches!(
        run(&mut original, &base, &changed, |a, _| a.lease.bytes =
            NonZeroU64::MIN),
        Err(Failure::Session(Access::Quota))
    ));
    assert!(matches!(
        run(&mut original, &base, &changed, |_, _| {}),
        Err(Failure::Dispatch(Error::FailFast))
    ));
    assert!(matches!(
        run(&mut original, &base, &changed, |_, b| {
            b.resources.cancel.request();
        }),
        Err(Failure::Session(Access::Cancelled))
    ));
    assert_eq!(page(&mut original, &base, 0), Err(Access::Released));
}

#[test]
fn before_inputs_cannot_substitute_for_after_evidence() {
    let base = transform("emit n = n + 1", "continue", 1);
    let changed = transform("emit n = n + 2", "continue", 1);
    with_selection(&base, "pick", None, Phase::Before, |original| {
        with_cut(&changed, None, |edited| {
            assert!(matches!(
                edited.replay_fragment(&original),
                Err(ReplayRefusal::Unsupported)
            ));
        });
    });
}

#[test]
fn edited_chain_reindexes_siblings_and_preserves_selected_parents() {
    let base = chain(EXPAND, "continue");
    let changed = chain_target(EXPAND, "continue", EXPAND);
    for data in [vec![], vec![1, 2, 12], vec![2; 300]] {
        let mut original = retain(&base, None, &data, ShutdownToken::detached());
        let mut actual = run(&mut original, &base, &changed, |_, _| {}).unwrap();
        let mut expected = retain(&changed, None, &data, ShutdownToken::detached());
        assert_eq!(
            page(&mut actual, &changed, 0).unwrap(),
            page(&mut expected, &changed, 0).unwrap()
        );
        // compare every frame, including hidden siblings and parent positions
        with_cut(&changed, None, |cut| {
            retained::verify(&mut actual, cut, |_| {})
        })
        .unwrap();
    }
}

fn route_chain(extra: &str, upstream: &str) -> CompiledPlan {
    let yaml = format!(
        r#"
pipeline: {{name: route_chain}}
error_handling: {{strategy: continue}}
nodes:
  - type: source
    name: orders
    config: {{name: orders, type: csv, path: orders.csv, schema: [{{name: n, type: int}}]}}
  - type: transform
    name: clean
    input: orders
    config:
      cxl: |
        filter 1 / (n - 1) > 0
        emit n = {upstream}
  - type: route
    name: pick
    input: clean
    config:
      mode: inclusive
      conditions:
        positive: 'n > 2'
        {extra}
      default: remaining
  - type: sink
    name: out
    input: pick.remaining
    config: {{name: out, type: csv, path: out.csv}}
"#
    );
    parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap()
}

#[test]
fn adding_and_removing_route_ports_preserves_ancestor_drops_and_rejections() {
    let narrow = route_chain("", "n");
    let wide = route_chain("additional: 'n >= 2'", "n");
    let incompatible = route_chain("additional: 'n >= 2'", "n + 1");
    for (base, changed) in [(&narrow, &wide), (&wide, &narrow)] {
        for data in [&[0, 1][..], &[3, 0, 1, 2, 3]] {
            let mut original = retain(base, None, data, ShutdownToken::detached());
            assert!(matches!(
                run(&mut original, base, &incompatible, |_, _| {}),
                Err(Failure::Fragment(ReplayRefusal::Incompatible))
            ));
            let mut actual = run(&mut original, base, changed, |_, _| {}).unwrap();
            let mut expected = retain(changed, None, data, ShutdownToken::detached());
            with_cut(changed, None, |cut| {
                for terminal in 0..cut.terminals().len() {
                    assert_eq!(
                        page(&mut actual, changed, terminal).unwrap(),
                        page(&mut expected, changed, terminal).unwrap()
                    );
                }
                retained::verify(&mut actual, cut, |_| {}).unwrap();
            });
        }
    }
}

#[test]
fn multi_stage_edit_over_budget_keeps_original_and_discards_partial_result() {
    // 450 * 8 original events fit. Doubling the final expansion would
    // require 4500 events, beyond the 4000-event reservation.
    let base = chain(EXPAND, "continue");
    let changed = chain_target(EXPAND, "continue", EXPAND);
    let mut original = retain(&base, None, &[2; 450], ShutdownToken::detached());
    assert!(matches!(
        run(&mut original, &base, &changed, |_, _| {}),
        Err(Failure::Dispatch(Error::Storage(store::Error::Stopped(
            Stop::Rows
        ))))
    ));
    with_cut(&base, None, |cut| {
        retained::verify(&mut original, cut, |_| {})
    })
    .unwrap();
}
