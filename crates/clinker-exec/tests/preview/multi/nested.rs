use super::*;

const PIPELINE: &str = r#"
pipeline: {name: pairs}
nodes:
  - type: source
    name: orders
    config: {name: orders, type: csv, path: orders.csv, schema: [{name: n, type: int}]}
  - type: source
    name: returns
    config: {name: returns, type: csv, path: returns.csv, schema: [{name: n, type: int}]}
  - type: composition
    name: first
    input: orders
    use: ./compositions/outer.comp.yaml
    inputs: {a: orders, b: returns}
  - type: composition
    name: second
    input: returns
    use: ./compositions/outer.comp.yaml
    inputs: {b: orders, a: returns}
  - type: sink
    name: out1
    input: first
    config: {name: out1, type: csv, path: first.csv}
  - type: sink
    name: out2
    input: second
    config: {name: out2, type: csv, path: second.csv}
"#;

const OUTER: &str = r#"
_compose:
  name: outer
  inputs:
    a: {schema: [{name: n, type: int}]}
    b: {schema: [{name: n, type: int}]}
  outputs: {out: nested}
  config_schema: {}
nodes:
  - type: composition
    name: nested
    input: a
    use: ./inner.comp.yaml
    inputs: {x: b, y: a}
"#;

const INNER: &str = r#"
_compose:
  name: inner
  inputs:
    x: {schema: [{name: n, type: int}]}
    y: {schema: [{name: n, type: int}]}
  outputs: {out: shape}
  config_schema: {}
nodes:
  - type: combine
    name: shape
    input: {facts: y, lookup: x}
    config:
      where: "facts.n == lookup.n"
      propagate_ck: driver
      match: first
      on_miss: null_fields
      cxl: emit total = facts.n
"#;

fn compile(host: &Preview<'_>, root: &Path, yaml: &str, inner: &str) -> Program {
    let dir = root.join("compositions");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("outer.comp.yaml"), OUTER).unwrap();
    std::fs::write(dir.join("inner.comp.yaml"), inner).unwrap();
    program(host, root, yaml).unwrap()
}

fn target(call: &str, stage: &str) -> AuthoredNodeAddress {
    AuthoredNodeAddress::new(&[call.into(), "nested".into()], stage)
}

fn display() -> Display<'static> {
    Display {
        terminal: 0,
        grants: &[Grant {
            terminal: 0,
            field: "total",
        }],
        limit: n(100),
    }
}

fn with_inputs<T>(
    sel: &MultiSelection<'_>,
    owner: &Access<'_>,
    scratch: &mut [u8],
    run: impl FnOnce(&InputSet<'_>, &mut [u8]) -> T,
) -> T {
    let orders = addr("orders");
    let returns = addr("returns");
    let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
    let files = [
        Snapshot {
            source: &returns,
            rows: &records(sel, &returns, &[3, 1]),
            revision: [2; 32],
            completion: Ok(()),
        },
        Snapshot {
            source: &orders,
            rows: &records(sel, &orders, &[2, 2, 1]),
            revision: [1; 32],
            completion: Ok(()),
        },
    ];
    assert!(matches!(
        sel.bind(&grants[..1], &files, owner.cancel, scratch),
        Err(Error::Denied)
    ));
    let set = sel.bind(&grants, &files, owner.cancel, scratch).unwrap();
    run(&set, scratch)
}

fn live(root: &Path) -> [Vec<i64>; 2] {
    use clinker_bench_support::io::SharedBuffer;
    use clinker_exec::executor::{
        PipelineExecutor, PipelineRunParams, SourceReaders, single_file_reader,
    };
    use std::{
        collections::HashMap,
        io::{Cursor, Write},
    };
    let plan = parse_config(PIPELINE)
        .unwrap()
        .compile(&CompileContext::new(root))
        .unwrap();
    let readers: SourceReaders = [("orders", "n\n2\n2\n1\n"), ("returns", "n\n3\n1\n")]
        .into_iter()
        .map(|(name, data)| {
            (
                name.to_owned(),
                single_file_reader("test.csv", Box::new(Cursor::new(data.as_bytes().to_vec()))),
            )
        })
        .collect();
    let buffers = [SharedBuffer::new(), SharedBuffer::new()];
    let writers = HashMap::from([
        (
            "out1".into(),
            Box::new(buffers[0].clone()) as Box<dyn Write + Send>,
        ),
        (
            "out2".into(),
            Box::new(buffers[1].clone()) as Box<dyn Write + Send>,
        ),
    ]);
    let params = PipelineRunParams {
        execution_id: "test".into(),
        batch_id: "test-batch".into(),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params).unwrap();
    buffers.map(|buf| {
        let mut data = csv::Reader::from_reader(Cursor::new(buf.as_string()));
        let index = data
            .headers()
            .unwrap()
            .iter()
            .position(|h| h == "total")
            .unwrap();
        data.records()
            .map(|r| r.unwrap()[index].parse().unwrap())
            .collect()
    })
}

#[test]
fn nested_join_binds_each_call_and_replays_only_the_selected_invocation() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut b = limits(20);
    b.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let plan = compile(&host, root.path(), PIPELINE, INNER);
    let expected = live(root.path());
    assert_eq!(expected, [vec![2, 2, 1], vec![3, 1]]);
    let first = target("first", "shape");
    let second = target("second", "shape");
    let original = host.multi_inputs(&plan, &first).unwrap();
    let sibling = host.multi_inputs(&plan, &second).unwrap();
    use BatchCapability::*;
    assert!(
        original
            .required_capabilities()
            .eq([VirtualInputs, BinaryHashCombine, ScopedCalls])
    );
    for (sel, address, producers) in [
        (&original, &first, ["orders", "returns"]),
        (&sibling, &second, ["returns", "orders"]),
    ] {
        assert_eq!(
            sel.scoped_arms()
                .map(|(consumer, arm, producer)| {
                    assert_eq!(consumer, address);
                    assert!(producer.call_path().is_empty());
                    (arm.qualifier.unwrap(), producer.node_name())
                })
                .collect::<Vec<_>>(),
            [("facts", producers[0]), ("lookup", producers[1])]
        );
    }
    let swapped = compile(
        &host,
        root.path(),
        &PIPELINE.replace("a: orders, b: returns", "a: returns, b: orders"),
        INNER,
    );
    let edited = compile(
        &host,
        root.path(),
        PIPELINE,
        &INNER.replace("total = facts.n", "total = facts.n + 10"),
    );
    let mut scratch = [0; 8192];
    with_inputs(&original, &owner, &mut scratch, |bound, scratch| {
        let saved = bound.capture_with_ingress(&owner, scratch).unwrap();
        saved.verify(&owner, scratch).unwrap();
        let mut drivers = bound.scoped_driving_arms();
        let (consumer, arm, producer) = drivers.next().unwrap();
        assert_eq!(consumer, &first);
        assert_eq!(arm.qualifier, Some("facts"));
        assert_eq!(producer, &addr("orders"));
        assert!(drivers.next().is_none());
        let links = saved.retained_join_links(&owner).unwrap().unwrap();
        assert_eq!(links.rows(), [[1, 0], [2, 0], [3, 2]]);
        let rows = saved
            .inspect_parents(&owner, None, display(), scratch)
            .unwrap();
        assert_eq!(totals(rows.json), expected[0]);
        for (terminal, expected) in [(0, &[2, 2, 1][..]), (1, &[3, 1][..])] {
            let input = saved
                .inspect_ingress(
                    &owner,
                    Display {
                        terminal,
                        grants: &[Grant {
                            terminal,
                            field: "n",
                        }],
                        limit: n(10),
                    },
                    scratch,
                )
                .unwrap();
            assert_eq!(numbers(input.json, "n"), expected);
        }
        with_inputs(&sibling, &owner, scratch, |other, scratch| {
            assert!(matches!(
                saved.replay(&owner, other, scratch),
                Err(Error::Incompatible)
            ));
            let independent = other.capture(&owner, scratch).unwrap();
            assert_eq!(
                totals(
                    independent
                        .inspect(&owner, display(), scratch)
                        .unwrap()
                        .json
                ),
                expected[1]
            );
        });
        let rebound = host.multi_inputs(&swapped, &first).unwrap();
        with_inputs(&rebound, &owner, scratch, |other, scratch| {
            assert!(matches!(
                saved.replay(&owner, other, scratch),
                Err(Error::Incompatible)
            ));
        });
        let next = host.multi_inputs(&edited, &first).unwrap();
        with_inputs(&next, &owner, scratch, |other, scratch| {
            let replay = saved.replay(&owner, other, scratch).unwrap();
            assert_eq!(
                totals(replay.inspect(&owner, display(), scratch).unwrap().json),
                [12, 12, 11]
            );
        });
        saved.verify(&owner, scratch).unwrap();
    });
}

#[test]
fn same_named_caller_and_join_keep_separate_rows_through_continuation() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut b = limits(20);
    b.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let yaml = PIPELINE
        .replacen(
            "  - type: composition",
            r#"  - type: transform
    name: shape
    input: orders
    config: {cxl: 'emit n = n + 1'}
  - type: composition"#,
            1,
        )
        .replace("a: orders, b: returns", "a: shape, b: returns")
        .replace("input: orders\n    use:", "input: shape\n    use:");
    let inner = INNER.replace("out: shape", "out: finished")
        + r#"  - type: transform
    name: finished
    input: shape
    config: {cxl: 'emit total = total * 10'}
"#;
    let plan = compile(&host, root.path(), &yaml, &inner);
    let selection = host.multi_inputs(&plan, &target("first", "shape")).unwrap();
    let next = host
        .multi_inputs(&plan, &target("first", "finished"))
        .unwrap();
    let other = host
        .multi_inputs(&plan, &target("second", "finished"))
        .unwrap();
    let mut scratch = [0; 8192];
    with_inputs(&selection, &owner, &mut scratch, |set, scratch| {
        assert_eq!(
            set.target_arms()
                .map(|(_, a)| a.clone())
                .collect::<Vec<_>>(),
            [addr("shape"), addr("returns")]
        );
        let saved = set.capture_with_ingress(&owner, scratch).unwrap();
        assert_eq!(
            saved.retained_join_links(&owner).unwrap().unwrap().rows(),
            [[1, 1], [2, 1], [3, 0]]
        );
        assert_eq!(
            totals(saved.inspect(&owner, display(), scratch).unwrap().json),
            [3, 3, 2]
        );
        with_inputs(&next, &owner, scratch, |input, scratch| {
            let continued = saved.capture_downstream(&owner, input, scratch).unwrap();
            assert_eq!(
                totals(continued.inspect(&owner, display(), scratch).unwrap().json),
                [30, 30, 20]
            );
        });
        with_inputs(&other, &owner, scratch, |input, scratch| {
            assert!(matches!(
                saved.capture_downstream(&owner, input, scratch),
                Err(Error::Incompatible)
            ));
        });
    });
}

#[test]
fn shared_source_arms_cross_both_calls_once_and_retain_distinct_ports() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut b = limits(4);
    b.memory = n(128 << 20);
    b.limits.sources = N::MIN;
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let yaml = PIPELINE
        .replacen(
            "  - type: composition",
            r#"  - type: route
    name: split
    input: orders
    config:
      mode: exclusive
      conditions: {positive: 'n > 0'}
      default: other
  - type: transform
    name: kept
    input: split.positive
    config: {cxl: 'filter true'}
  - type: transform
    name: rest
    input: split.other
    config: {cxl: 'filter true'}
  - type: composition"#,
            1,
        )
        .replace("a: orders, b: returns", "a: kept, b: rest")
        .replace("input: orders\n    use:", "input: kept\n    use:");
    let plan = compile(&host, root.path(), &yaml, INNER);
    let selection = host.multi_inputs(&plan, &target("first", "shape")).unwrap();
    let source = addr("orders");
    assert!(selection.sources().eq([&source]));
    for (producer, port) in [("kept", "positive"), ("rest", "other")] {
        assert!(
            selection
                .arms()
                .iter()
                .any(|a| a.consumer == producer && a.producer == "split" && a.port == Some(port))
        );
    }
    let files = [Snapshot {
        source: &source,
        revision: [1; 32],
        rows: &records(&selection, &source, &[-2, 4, 7]),
        completion: Ok(()),
    }];
    let mut scratch = [0; 8192];
    let set = selection
        .bind(&[(&source, [1; 32])], &files, &cancel, &mut scratch)
        .unwrap();
    let saved = set.capture_with_ingress(&owner, &mut scratch).unwrap();
    assert_eq!(
        totals(saved.inspect(&owner, display(), &mut scratch).unwrap().json),
        [4, 7]
    );
    assert_eq!(
        saved.retained_join_links(&owner).unwrap().unwrap().rows(),
        [[1, 0], [2, 0]]
    );
    let input = saved
        .inspect_ingress(
            &owner,
            Display {
                terminal: 1,
                grants: &[Grant {
                    terminal: 1,
                    field: "n",
                }],
                limit: n(10),
            },
            &mut scratch,
        )
        .unwrap();
    assert_eq!(numbers(input.json, "n"), [-2]);
}

#[test]
fn hidden_caller_field_cannot_be_granted_inside_the_nested_join() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut b = limits(20);
    b.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let yaml = PIPELINE.replace(
        "schema: [{name: n, type: int}]",
        "schema: [{name: n, type: int}, {name: secret, type: string}]",
    );
    let plan = compile(&host, root.path(), &yaml, INNER);
    let selection = host.multi_inputs(&plan, &target("first", "shape")).unwrap();
    let mut scratch = [0; 8192];
    with_inputs(&selection, &owner, &mut scratch, |set, scratch| {
        let saved = set.capture_with_ingress(&owner, scratch).unwrap();
        for terminal in 0..2 {
            let input = saved
                .inspect_ingress(
                    &owner,
                    Display {
                        terminal,
                        grants: &[
                            Grant {
                                terminal,
                                field: "n",
                            },
                            Grant {
                                terminal,
                                field: "secret",
                            },
                        ],
                        limit: n(10),
                    },
                    scratch,
                )
                .unwrap();
            assert!(!numbers(input.json, "n").is_empty());
            assert!(!std::str::from_utf8(input.json).unwrap().contains("secret"));
        }
        let expanded = OUTER.replace(
            "schema: [{name: n, type: int}]",
            "schema: [{name: n, type: int}, {name: secret, type: string}]",
        );
        std::fs::write(root.path().join("compositions/outer.comp.yaml"), expanded).unwrap();
        let fresh = program(&host, root.path(), &yaml).unwrap();
        let rebound = host
            .multi_inputs(&fresh, &target("first", "shape"))
            .unwrap();
        with_inputs(&rebound, &owner, scratch, |other, scratch| {
            assert!(matches!(
                saved.replay(&owner, other, scratch),
                Err(Error::Incompatible)
            ));
        });
        saved.verify(&owner, scratch).unwrap();
    });
}

#[test]
fn nested_merge_honors_local_input_order_and_denies_unresolved_targets() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut b = limits(20);
    b.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let inner = INNER.split_once("  - type: combine").unwrap().0.to_owned()
        + r#"  - type: merge
    name: shape
    inputs: [x, y]
    config: {mode: concat}
"#;
    let plan = compile(&host, root.path(), PIPELINE, &inner);
    let first = target("first", "shape");
    let selection = host.multi_inputs(&plan, &first).unwrap();
    assert!(matches!(
        host.multi_inputs(&plan, &target("missing", "shape")),
        Err(Error::Resolve(_))
    ));
    assert!(matches!(
        host.partition_inputs(&plan, &first),
        Err(Error::Requirement(ReplayRequirement::NestedScope))
    ));
    let mut scratch = [0; 8192];
    with_inputs(&selection, &owner, &mut scratch, |set, scratch| {
        let saved = set.capture_with_ingress(&owner, scratch).unwrap();
        let page = saved
            .inspect(
                &owner,
                Display {
                    terminal: 0,
                    grants: &[Grant {
                        terminal: 0,
                        field: "n",
                    }],
                    limit: n(10),
                },
                scratch,
            )
            .unwrap();
        assert_eq!(numbers(page.json, "n"), [3, 1, 2, 2, 1]);
        let mut stale = access(&cancel);
        stale.revision = [0; 32];
        assert!(matches!(
            saved.verify(&stale, scratch),
            Err(Error::Incompatible)
        ));
        assert!(saved.retained_join_links(&owner).unwrap().is_none());
    });
}

#[test]
fn empty_join_pages_distinguish_filtered_matches_from_skipped_misses() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut budget = limits(20);
    budget.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default()).unwrap();
    for (mode, miss, expected) in [
        ("first", "skip", 1),
        ("all", "skip", 2),
        ("all", "null_fields", 2),
    ] {
        let inner = INNER
            .replace("match: first", &format!("match: {mode}"))
            .replace("on_miss: null_fields", &format!("on_miss: {miss}"))
            .replace(
                "cxl: emit total = facts.n",
                "cxl: |\n        filter facts.n > 9\n        emit total = facts.n",
            );
        let plan = compile(&host, root.path(), PIPELINE, &inner);
        for (call, driver, lookup, count) in [
            ("first", "orders", "returns", 1),
            ("second", "returns", "orders", expected),
        ] {
            let selected = host.multi_inputs(&plan, &target(call, "shape")).unwrap();
            let orders = addr("orders");
            let returns = addr("returns");
            let files = [
                Snapshot {
                    source: &orders,
                    rows: &records(&selected, &orders, &[2, 2, 1]),
                    revision: [1; 32],
                    completion: Ok(()),
                },
                Snapshot {
                    source: &returns,
                    rows: &records(&selected, &returns, &[3, 2]),
                    revision: [2; 32],
                    completion: Ok(()),
                },
            ];
            let mut scratch = [0; 8192];
            let set = selected
                .bind(
                    &[(&orders, [1; 32]), (&returns, [2; 32])],
                    &files,
                    &cancel,
                    &mut scratch,
                )
                .unwrap();
            let retained = set.capture_with_ingress(&owner, &mut scratch).unwrap();
            let pairs = retained
                .retained_filtered_matches(&owner)
                .unwrap()
                .unwrap()
                .collect::<Vec<_>>();
            let expected_pairs = match (call, mode) {
                ("first", _) => vec![(1, 2), (2, 2)],
                ("second", "first") => vec![(2, 1)],
                _ => vec![(2, 1), (2, 2)],
            };
            assert_eq!(pairs, expected_pairs);
            let matched = if call == "first" { 1 } else { 2 };
            let absent = if call == "first" { 3 } else { 1 };
            let decision = if miss == "skip" {
                JoinMiss::Skipped
            } else {
                JoinMiss::Filtered
            };
            assert!(
                retained
                    .retained_join_misses(&owner)
                    .unwrap()
                    .unwrap()
                    .eq([(absent as u8, decision)])
            );
            for (name, ordinal, expected) in [
                (driver, matched, (0, count, 0)),
                (
                    driver,
                    absent,
                    if miss == "skip" { (1, 0, 0) } else { (0, 0, 1) },
                ),
                (lookup, 1, (0, 0, 0)),
            ] {
                let (capture, stops) = set
                    .capture_following_join(&owner, &addr(name), n(ordinal), &mut scratch)
                    .unwrap();
                assert_eq!(
                    (
                        stops.unmatched,
                        stops.filtered_matches,
                        stops.filtered_misses
                    ),
                    expected
                );
                assert_eq!(capture.summary(&owner).unwrap().emitted, 0);
                assert_eq!(
                    capture
                        .inspect(&owner, display(), &mut scratch)
                        .unwrap()
                        .events,
                    0
                );
                capture.verify(&owner, &mut scratch).unwrap();
            }
            for (name, ordinal) in [("absent", 1), (driver, 4)] {
                scratch.fill(1);
                assert!(matches!(
                    set.capture_following_join(&owner, &addr(name), n(ordinal), &mut scratch),
                    Err(Error::Denied)
                ));
                assert_eq!(scratch, [0; 8192]);
            }
            let stop = Cancel::default();
            stop.request();
            assert!(matches!(
                set.capture_following_join(&access(&stop), &addr(driver), n(1), &mut scratch),
                Err(Error::Cancelled)
            ));
        }
    }
}

#[test]
fn join_decisions_require_a_complete_successful_capture() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    for (policy, cap) in [("error", 20), ("skip", 5), ("null_fields", 20)] {
        let mut budget = limits(20);
        budget.memory = n(128 << 20);
        budget.limits.rows = n(cap);
        let revoke = Cancel::default();
        let host = Preview::negotiate(VERSIONS, budget, root.path(), revoke.clone()).unwrap();
        let plan = compile(
            &host,
            root.path(),
            PIPELINE,
            &INNER.replace("on_miss: null_fields", &format!("on_miss: {policy}")),
        );
        let sel = host.multi_inputs(&plan, &target("first", "shape")).unwrap();
        with_inputs(&sel, &owner, &mut [0; 8192], |set, scratch| {
            let follow = |scratch: &mut [u8]| {
                set.capture_following_join(&owner, &addr("orders"), n(1), scratch)
            };
            match policy {
                "error" => assert!(matches!(follow(scratch), Err(Error::Execution))),
                "skip" => assert!(matches!(follow(scratch), Err(Error::Budget))),
                _ => {
                    let (capture, stops) = follow(scratch).unwrap();
                    assert_eq!(stops, JoinStops::default());
                    assert_eq!(capture.summary(&owner).unwrap().emitted, 3);
                }
            }
            assert!(scratch.iter().all(|&b| b == 0));
            revoke.request();
            assert!(matches!(follow(scratch), Err(Error::Denied)));
        });
    }
}

#[test]
fn join_stops_accumulate_only_target_decisions_when_siblings_survive() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut budget = limits(80);
    budget.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default()).unwrap();
    // The second return fans out to three probes. Each probe joins to the
    // two orders with n=2 and one with n=1. Only the latter survives.
    let inner = expanded_join();
    let plan = compile(&host, root.path(), PIPELINE, &inner);
    let selected = host
        .multi_inputs(&plan, &target("second", "shape"))
        .unwrap();
    with_inputs(&selected, &owner, &mut [0; 8192], |set, scratch| {
        let mut saved = set.capture_with_ingress(&owner, scratch).unwrap();
        assert!(
            saved
                .retained_filtered_matches(&owner)
                .unwrap()
                .unwrap()
                .eq([(1, 1), (1, 2), (2, 1), (2, 2), (3, 1), (3, 2)])
        );
        let links = saved.retained_join_links(&owner).unwrap().unwrap();
        assert_eq!(links.rows(), &[[1, 3], [2, 3], [3, 3]]);
        let cancelled = Cancel::default();
        cancelled.request();
        assert!(matches!(
            saved.retained_filtered_matches(&Access {
                cancel: &cancelled,
                ..owner
            }),
            Err(Error::Cancelled)
        ));
        assert!(matches!(
            saved.retained_filtered_matches(&Access {
                revision: [99; 32],
                ..owner
            }),
            Err(Error::Incompatible)
        ));
        assert!(matches!(
            saved.retained_filtered_matches(&Access {
                scope: Scope {
                    session: [99; 32],
                    ..owner.scope
                },
                ..owner
            }),
            Err(Error::Denied)
        ));
        saved.release();
        assert!(matches!(
            saved.retained_filtered_matches(&owner),
            Err(Error::Released)
        ));
        for (id, filtered) in [(1, 0), (2, 6)] {
            let (capture, stops) = set
                .capture_following_join(&owner, &addr("returns"), n(id), scratch)
                .unwrap();
            assert_eq!(
                (
                    stops.unmatched,
                    stops.filtered_matches,
                    stops.filtered_misses
                ),
                (0, filtered, 0)
            );
            assert_eq!(
                totals(capture.inspect(&owner, display(), scratch).unwrap().json),
                [1, 1, 1]
            );
            capture.verify(&owner, scratch).unwrap();
        }
    });

    // Reverse the roles. All three immediate lookup events now come from
    // return two, but their contribution from the preceding join differs.
    let (prefix, shape) = inner.split_once("    name: shape").unwrap();
    let reversed = format!(
        "{}    name: shape{}",
        prefix.replace(
            "cxl: emit n = facts.n",
            "cxl: |\n        emit n = facts.n\n        emit prior = lookup.n"
        ),
        shape
            .replace(
                "{facts: expanded, lookup: keyed}",
                "{facts: keyed, lookup: expanded}"
            )
            .replace("facts.n == lookup.k", "facts.k == lookup.n")
            .replace("filter lookup.n == 1", "filter lookup.prior == 1")
    );
    let plan = compile(&host, root.path(), PIPELINE, &reversed);
    let selected = host
        .multi_inputs(&plan, &target("second", "shape"))
        .unwrap();
    with_inputs(&selected, &owner, &mut [0; 8192], |set, scratch| {
        let saved = set.capture_with_ingress(&owner, scratch).unwrap();
        assert!(
            saved
                .retained_filtered_matches(&owner)
                .unwrap()
                .unwrap()
                .eq([(1, 1), (1, 2), (2, 1), (2, 2), (3, 1), (3, 2)])
        );
        assert_eq!(
            saved.retained_join_links(&owner).unwrap().unwrap().rows(),
            &[[1, 3], [2, 3], [3, 3]]
        );
        assert!(matches!(
            set.capture(&owner, scratch)
                .unwrap()
                .retained_filtered_matches(&owner),
            Err(Error::Denied)
        ));
    });
}

fn expanded_join() -> String {
    let body = r#"  - type: transform
    name: keyed
    input: x
    config: {cxl: 'emit k = 1'}
  - type: combine
    name: expanded
    input: {facts: y, lookup: keyed}
    config:
      where: "facts.n == lookup.k"
      propagate_ck: driver
      match: all
      on_miss: skip
      cxl: emit n = facts.n
  - type: combine
    name: shape
    input: {facts: expanded, lookup: keyed}
    config:
      where: "facts.n == lookup.k"
      propagate_ck: driver
      match: all
      on_miss: skip
      cxl: |
        filter lookup.n == 1
        emit total = facts.n
"#;
    format!("{}{body}", INNER.split_once("  - type: combine").unwrap().0)
}

#[test]
fn retained_misses_separate_siblings_and_survive_edits() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut budget = limits(80);
    budget.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default()).unwrap();
    // Return 2 produced three immediate events. Only the third can match.
    let inner = expanded_join()
        .replace(
            "cxl: emit n = facts.n",
            "cxl: |\n        emit n = facts.n\n        emit prior = lookup.n",
        )
        .replace("filter lookup.n == 1", "filter facts.prior == 1")
        .replace("emit total = facts.n", "emit total = facts.prior");
    let (prefix, last) = inner.split_once("    name: shape").unwrap();
    let stage = target("second", "shape");
    for (policy, filter, decision) in [
        ("skip", true, JoinMiss::Skipped),
        ("null_fields", true, JoinMiss::Filtered),
        ("null_fields", false, JoinMiss::Emitted),
    ] {
        let last = last
            .replace("facts.n == lookup.k", "facts.prior == lookup.k")
            .replace("on_miss: skip", &format!("on_miss: {policy}"));
        let config = format!("{prefix}    name: shape{last}");
        let config = if filter {
            config
        } else {
            config.replace("filter facts.prior == 1", "filter facts.prior > 0")
        };
        // A residual predicate can exclude every candidate after a key
        // match. It must not produce a matched pair in the body filter.
        let config = if policy == "skip" {
            config.replace(
                "facts.prior == lookup.k",
                "facts.n == lookup.k and facts.prior == 1",
            )
        } else {
            config
        };
        let config = if !filter {
            config.replace(
                "input: {facts: expanded, lookup: keyed}\n    config:",
                "input: {lookup: keyed, facts: expanded}\n    config:\n      drive: facts",
            )
        } else {
            config
        };
        let plan = compile(&host, root.path(), PIPELINE, &config);
        let sel = host.multi_inputs(&plan, &stage).unwrap();
        let changed = config.replace("emit total = facts.prior", "emit total = facts.prior + 1");
        let edited = compile(&host, root.path(), PIPELINE, &changed);
        let next = host.multi_inputs(&edited, &stage).unwrap();
        with_inputs(&sel, &owner, &mut [0; 8192], |set, scratch| {
            let mut saved = set.capture_with_ingress(&owner, scratch).unwrap();
            let expected = [(1, decision), (2, decision)];
            assert!(
                saved
                    .retained_join_misses(&owner)
                    .unwrap()
                    .unwrap()
                    .eq(expected)
            );
            assert!(
                saved
                    .retained_filtered_matches(&owner)
                    .unwrap()
                    .unwrap()
                    .next()
                    .is_none()
            );
            let links = saved.retained_join_links(&owner).unwrap().unwrap();
            let end = [[3, 1], [3, 2], [3, 3]];
            if decision == JoinMiss::Emitted {
                assert_eq!(links.driver, 1);
                assert_eq!(links.rows(), &[[0, 1], [0, 2], [1, 3], [2, 3], [3, 3]]);
            } else {
                assert_eq!(links.rows(), &end);
            }
            with_inputs(&next, &owner, scratch, |other, scratch| {
                let replay = saved.replay(&owner, other, scratch).unwrap();
                let values = totals(replay.inspect(&owner, display(), scratch).unwrap().json);
                assert_eq!(
                    values,
                    if decision == JoinMiss::Emitted {
                        vec![3, 3, 2, 2, 2]
                    } else {
                        vec![2, 2, 2]
                    }
                );
            });
            saved.verify(&owner, scratch).unwrap();
            assert!(
                saved
                    .retained_join_misses(&owner)
                    .unwrap()
                    .unwrap()
                    .eq(expected)
            );
            assert!(matches!(
                saved.retained_join_misses(&Access {
                    revision: [99; 32],
                    ..owner
                }),
                Err(Error::Incompatible)
            ));
            assert!(matches!(
                saved.retained_join_misses(&Access {
                    scope: Scope {
                        session: [99; 32],
                        ..owner.scope
                    },
                    ..owner
                }),
                Err(Error::Denied)
            ));
            let stop = Cancel::default();
            stop.request();
            assert!(matches!(
                saved.retained_join_misses(&Access {
                    cancel: &stop,
                    ..owner
                }),
                Err(Error::Cancelled)
            ));
            assert!(matches!(
                set.capture(&owner, scratch)
                    .unwrap()
                    .retained_join_misses(&owner),
                Err(Error::Denied)
            ));
            saved.release();
            assert!(matches!(
                saved.retained_join_misses(&owner),
                Err(Error::Released)
            ));
        });
    }
}
