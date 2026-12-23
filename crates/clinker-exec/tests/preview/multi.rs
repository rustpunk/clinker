use super::*;
const MULTI: &str = r#"
pipeline: {name: multi}
nodes:
  - type: source
    name: orders
    config: {name: orders, type: csv, path: missing.csv, schema: [{name: n, type: int}]}
  - type: source
    name: returns
    config: {name: returns, type: csv, path: absent.csv, schema: [{name: n, type: int}]}
  - type: merge
    name: merged
    inputs: [returns, orders]
    config: {mode: concat}
  - type: combine
    name: joined
    input: {facts: merged, lookup: orders}
    config:
      where: "facts.n == lookup.n"
      propagate_ck: driver
      match: first
      on_miss: null_fields
      cxl: emit total = facts.n
  - type: sink
    name: out
    input: joined
    config: {name: out, type: csv, path: out.csv}
"#;

fn limits(scan: u64) -> Budget {
    let mut b = budget();
    b.limits.sources = n(2);
    b.limits.scan = n(scan);
    b
}

#[test]
fn ordered_arms_share_one_bound_source_and_reject_incomplete_sets() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let host = Preview::negotiate(VERSIONS, limits(4), root.path(), Cancel::default()).unwrap();
    let plan = program(&host, root.path(), MULTI).unwrap();
    let selected = host.multi_inputs(&plan, &addr("joined")).unwrap();
    use BatchCapability::*;
    assert!(
        selected
            .required_capabilities()
            .eq([VirtualInputs, ConcatMerge, BinaryHashCombine])
    );
    assert!(
        host.multi_inputs(&plan, &addr("merged"))
            .unwrap()
            .required_capabilities()
            .eq([VirtualInputs, ConcatMerge])
    );
    assert_eq!(selected.sources().count(), 2);
    assert_eq!(
        selected
            .arms()
            .iter()
            .map(|a| (a.consumer, a.producer, a.qualifier))
            .collect::<Vec<_>>(),
        [
            ("merged", "returns", None),
            ("merged", "orders", None),
            ("joined", "merged", Some("facts")),
            ("joined", "orders", Some("lookup"))
        ]
    );
    let orders = addr("orders");
    let returns = addr("returns");
    let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
    let left = [selected.empty_row(&orders).unwrap()];
    let right = [selected.empty_row(&returns).unwrap()];
    let mut files = [
        Snapshot {
            source: &returns,
            revision: [2; 32],
            rows: &right,
            completion: Ok(()),
        },
        Snapshot {
            source: &orders,
            revision: [1; 32],
            rows: &left,
            completion: Ok(()),
        },
    ];
    let mut scratch = [9; 32];
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut scratch),
        Err(Error::Budget)
    ));
    assert_eq!(scratch, [0; 32]);
    assert!(matches!(
        selected.bind(
            &[grants[0], grants[1], grants[0]],
            &files,
            &cancel,
            &mut [0; 4096]
        ),
        Err(Error::Denied)
    ));
    files[0].rows = &left;
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut [0; 4096]),
        Err(Error::Incompatible)
    ));
    files[0].rows = &right;
    let all = selected
        .bind(&grants, &files, &cancel, &mut [0; 4096])
        .unwrap();
    assert!(all.input_bytes() > 0);
    assert_eq!(all.arms(), selected.arms());
    assert!(
        all.revisions().eq(selected
            .sources()
            .map(|s| (s, if s == &orders { [1; 32] } else { [2; 32] })))
    );
    assert!(matches!(
        selected.bind(&grants[..1], &files, &cancel, &mut [0; 4096]),
        Err(Error::Denied)
    ));
    assert!(matches!(
        selected.bind(&[grants[0], grants[0]], &files, &cancel, &mut [0; 4096]),
        Err(Error::Denied)
    ));
    assert!(matches!(
        selected.bind(&grants, &files[..1], &cancel, &mut [0; 4096]),
        Err(Error::Incomplete)
    ));
    files[0].completion = Err(ReadFailure::Incomplete);
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut [0; 4096]),
        Err(Error::Incomplete)
    ));
    files[0].completion = Ok(());
    files[0].revision = [9; 32];
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut [0; 4096]),
        Err(Error::Incompatible)
    ));
    files[0].revision = [2; 32];
    files[0].source = &orders;
    assert!(
        selected
            .bind(&grants, &files, &cancel, &mut [0; 4096])
            .is_err()
    );
    files[0].source = &returns;
    cancel.request();
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut [0; 4096]),
        Err(Error::Cancelled)
    ));
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[test]
fn all_sources_and_each_eof_count_toward_the_same_budget() {
    let root = tempfile::tempdir().unwrap();
    let mut small = limits(4);
    small.limits.bytes = n(1);
    let mut rows = limits(4);
    rows.limits.rows = n(1);
    for b in [budget(), limits(3), small, rows] {
        let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
        let plan = program(&host, root.path(), MULTI).unwrap();
        let selection = host.multi_inputs(&plan, &addr("joined"));
        if b.limits.sources.get() == 1 {
            assert!(matches!(selection, Err(Error::Budget)));
            continue;
        }
        let selection = selection.unwrap();
        let grants = selection
            .sources()
            .map(|s| (s, [1; 32]))
            .collect::<Vec<_>>();
        let rows = selection
            .sources()
            .map(|s| [selection.empty_row(s).unwrap()])
            .collect::<Vec<_>>();
        let files = selection
            .sources()
            .zip(&rows)
            .map(|(source, records)| Snapshot {
                source,
                revision: [1; 32],
                rows: records,
                completion: Ok(()),
            })
            .collect::<Vec<_>>();
        assert!(matches!(
            selection.bind(&grants, &files, &Cancel::default(), &mut [0; 4096]),
            Err(Error::Budget)
        ));
    }
}

#[test]
fn named_route_arms_keep_their_ports_and_visit_only_the_selected_ancestors() {
    let root = tempfile::tempdir().unwrap();
    let revoke = Cancel::default();
    let host = Preview::negotiate(VERSIONS, limits(4), root.path(), revoke.clone()).unwrap();
    let yaml = MULTI
        .replace(
            "  - type: merge",
            r#"  - type: route
    name: split
    input: orders
    config:
      conditions: {positive: "n > 0"}
      default: rest
  - type: merge"#,
        )
        .replace("[returns, orders]", "[returns, split.positive]");
    let plan = program(&host, root.path(), &yaml).unwrap();
    let merged = host.multi_inputs(&plan, &addr("merged")).unwrap();
    assert_eq!(
        merged
            .arms()
            .iter()
            .map(|a| (a.consumer, a.producer, a.port))
            .collect::<Vec<_>>(),
        [
            ("split", "orders", None),
            ("merged", "returns", None),
            ("merged", "split", Some("positive"))
        ]
    );
    assert_eq!(
        host.multi_inputs(&plan, &addr("split"))
            .unwrap()
            .sources()
            .count(),
        1
    );
    assert!(matches!(
        host.multi_inputs(&plan, &addr("out")),
        Err(Error::Unsupported)
    ));
    let foreign = Preview::negotiate(VERSIONS, limits(4), root.path(), Cancel::default()).unwrap();
    assert!(matches!(
        foreign.multi_inputs(&plan, &addr("merged")),
        Err(Error::Denied)
    ));
    revoke.request();
    assert!(matches!(
        host.multi_inputs(&plan, &addr("merged")),
        Err(Error::Denied)
    ));
}

fn records(sel: &MultiSelection<'_>, source: &AuthoredNodeAddress, values: &[i64]) -> Vec<Record> {
    values
        .iter()
        .map(|n| {
            let mut row = sel.empty_row(source).unwrap();
            row.set("n", Value::Integer(*n));
            row
        })
        .collect()
}

#[test]
fn verified_merge_join_replay() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let mut b = limits(20);
    b.memory = n(512 << 20);
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let yaml = MULTI.replace("emit total = facts.n", "emit total = facts.n + 1");
    let plan = program(&host, root.path(), &yaml).unwrap();
    let sel = host.multi_inputs(&plan, &addr("joined")).unwrap();
    let orders = addr("orders");
    let returns = addr("returns");
    let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
    let left = records(&sel, &orders, &[2, 2, 1]);
    let right = records(&sel, &returns, &[3, 1]);
    let files = [
        Snapshot {
            source: &orders,
            rows: &left,
            revision: [1; 32],
            completion: Ok(()),
        },
        Snapshot {
            source: &returns,
            rows: &right,
            revision: [2; 32],
            completion: Ok(()),
        },
    ];
    let mut scratch = [0; 8192];
    let set = sel.bind(&grants, &files, &cancel, &mut scratch).unwrap();
    let owner = access(&cancel);
    assert_eq!(
        set.driving_arms()
            .map(|arm| (arm.consumer, arm.producer))
            .collect::<Vec<_>>(),
        [
            ("merged", "returns"),
            ("merged", "orders"),
            ("joined", "merged")
        ]
    );
    let mut original = set.capture(&owner, &mut scratch).unwrap();
    original.verify(&owner, &mut scratch).unwrap();
    let input = |terminal| Display {
        terminal,
        grants: &[
            Grant {
                terminal: 0,
                field: "n",
            },
            Grant {
                terminal: 1,
                field: "n",
            },
        ],
        limit: n(10),
    };
    assert!(matches!(
        original.inspect_ingress(&owner, input(0), &mut scratch),
        Err(Error::Denied)
    ));
    let mut retained = set.capture_with_ingress(&owner, &mut scratch).unwrap();
    retained.verify(&owner, &mut scratch).unwrap();
    let links = retained.retained_join_links(&owner).unwrap().unwrap();
    assert_eq!(links.driver, 0);
    assert_eq!(links.rows(), &[[1, 0], [2, 3], [3, 1], [4, 1], [5, 3]]);
    for (arm, expected) in [(0, &[3, 1, 2, 2, 1][..]), (1, &[2, 2, 1][..])] {
        let page = retained
            .inspect_ingress(&owner, input(arm), &mut scratch)
            .unwrap();
        assert_eq!(numbers(page.json, "n"), expected);
        assert!(!page.restricted);
    }
    let masked = retained
        .inspect_ingress(
            &owner,
            Display {
                grants: &[Grant {
                    terminal: 0,
                    field: "n",
                }],
                limit: n(1),
                ..input(1)
            },
            &mut scratch,
        )
        .unwrap();
    assert!(masked.restricted);
    assert_eq!(masked.end, End::RowLimit);
    let mut stale = access(&cancel);
    stale.revision = [99; 32];
    assert!(matches!(
        retained.inspect_ingress(&stale, input(0), &mut scratch),
        Err(Error::Incompatible)
    ));
    assert!(matches!(
        retained.inspect_ingress(&owner, input(2), &mut scratch),
        Err(Error::Denied)
    ));
    assert!(matches!(
        retained.retained_join_links(&stale),
        Err(Error::Incompatible)
    ));
    let repeated = yaml.replace("lookup: orders", "lookup: merged");
    let shared_plan = program(&host, root.path(), &repeated).unwrap();
    let shared = host.multi_inputs(&shared_plan, &addr("joined")).unwrap();
    let alias_orders = records(&shared, &orders, &[2, 2, 1]);
    let alias_returns = records(&shared, &returns, &[3, 1]);
    let alias_files = [
        Snapshot {
            source: &orders,
            rows: &alias_orders,
            revision: [1; 32],
            completion: Ok(()),
        },
        Snapshot {
            source: &returns,
            rows: &alias_returns,
            revision: [2; 32],
            completion: Ok(()),
        },
    ];
    let both = shared
        .bind(&grants, &alias_files, &cancel, &mut scratch)
        .unwrap();
    let aliases = both.capture_with_ingress(&owner, &mut scratch).unwrap();
    let links = aliases.retained_join_links(&owner).unwrap().unwrap();
    assert_eq!(links.rows(), &[[1, 1], [2, 2], [3, 3], [4, 3], [5, 2]]);
    for arm in 0..2 {
        let page = aliases
            .inspect_ingress(&owner, input(arm), &mut scratch)
            .unwrap();
        assert_eq!(numbers(page.json, "n"), [3, 1, 2, 2, 1]);
    }
    retained.release();
    assert!(matches!(
        retained.retained_join_links(&owner),
        Err(Error::Released)
    ));
    scratch.fill(8);
    assert!(matches!(
        retained.inspect_ingress(&owner, input(0), &mut scratch),
        Err(Error::Released)
    ));
    assert_eq!(scratch, [0; 8192]);
    let display = || Display {
        terminal: 0,
        grants: &[Grant {
            terminal: 0,
            field: "total",
        }],
        limit: n(100),
    };
    let page = original
        .inspect_with_origins(&owner, display(), &mut scratch)
        .unwrap();
    assert!(!std::str::from_utf8(page.json).unwrap().contains("lookup"));
    let page = original
        .inspect_parents(&owner, None, display(), &mut scratch)
        .unwrap();
    let lines = std::str::from_utf8(page.json)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(page.events, 5);
    assert!(lines[0].get("lookup").is_none());
    assert_eq!(
        lines[1]["lookup"],
        serde_json::json!({"source":"orders","input":"3"})
    );
    assert_eq!(lines[2]["lookup"]["input"], "1");
    assert_eq!(lines[3]["lookup"]["input"], "1");
    assert_eq!(lines[0]["source"], "returns");
    assert_eq!(lines[0]["input"], "1");
    assert_eq!(lines[2]["source"], "orders");
    assert_eq!(lines[2]["input"], "1");
    assert_eq!(totals(page.json), live(&yaml));
    let edited = yaml
        .replace("match: first", "match: all")
        .replace("facts.n + 1", "facts.n + 10")
        .replace("[returns, orders]", "[orders, returns]");
    let next = program(&host, root.path(), &edited).unwrap();
    let selected = host.multi_inputs(&next, &addr("joined")).unwrap();
    let a = records(&selected, &orders, &[2, 2, 1]);
    let b = records(&selected, &returns, &[3, 1]);
    let changed = records(&selected, &returns, &[4, 1]);
    let mut snapshots = [
        Snapshot {
            source: &returns,
            rows: &changed,
            revision: [2; 32],
            completion: Ok(()),
        },
        Snapshot {
            source: &orders,
            rows: &a,
            revision: [1; 32],
            completion: Ok(()),
        },
    ];
    let stale = selected
        .bind(&grants, &snapshots, &cancel, &mut scratch)
        .unwrap();
    assert!(matches!(
        original.replay(&owner, &stale, &mut scratch),
        Err(Error::Incompatible)
    ));
    snapshots[0].rows = &b;
    let new = selected
        .bind(&grants, &snapshots, &cancel, &mut scratch)
        .unwrap();
    let replay = original.replay(&owner, &new, &mut scratch).unwrap();
    assert_eq!(
        replay.summary(&owner).unwrap().operation,
        BatchOperation::Replay
    );
    assert_eq!(
        original.summary(&owner).unwrap().operation,
        BatchOperation::Capture
    );
    replay.verify(&owner, &mut scratch).unwrap();
    let page = replay.inspect(&owner, display(), &mut scratch).unwrap();
    assert_eq!(totals(page.json), [12, 12, 12, 12, 11, 13, 11]);
    assert_eq!(totals(page.json), live(&edited));
    assert!(!std::str::from_utf8(page.json).unwrap().contains("lookup"));
    assert!(!std::str::from_utf8(page.json).unwrap().contains("source"));
    let matches = replay
        .inspect_parents(&owner, Some((&orders, n(1))), display(), &mut scratch)
        .unwrap();
    let parents = std::str::from_utf8(matches.json)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["lookup"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        parents,
        serde_json::json!([{"source":"orders","input":"1"},{"source":"orders","input":"2"}])
            .as_array()
            .unwrap()
            .clone()
    );
    let limited = Display {
        limit: n(1),
        grants: &[],
        ..display()
    };
    // Both sources have a row 1. The later one must survive the page
    // limit and the earlier one must retain both matching descendants.
    let one = || Display {
        limit: n(1),
        ..display()
    };
    let late = replay
        .inspect_origin(&owner, &returns, n(1), one(), &mut scratch)
        .unwrap();
    assert_eq!(late.end, End::Complete);
    assert_eq!(totals(late.json), [13]);
    assert!(std::str::from_utf8(late.json).unwrap().contains("returns"));
    let group = replay
        .inspect_origin(&owner, &orders, n(1), display(), &mut scratch)
        .unwrap();
    assert_eq!(totals(group.json), [12, 12]);
    assert_eq!(group.end, End::Complete);
    assert!(!std::str::from_utf8(group.json).unwrap().contains("lookup"));
    let masked_match = replay
        .inspect_parents(
            &owner,
            Some((&orders, n(1))),
            Display {
                limit: n(1),
                grants: &[],
                ..display()
            },
            &mut scratch,
        )
        .unwrap();
    assert!(masked_match.restricted);
    assert_eq!(masked_match.end, End::RowLimit);
    let visible: serde_json::Value = serde_json::from_slice(masked_match.json).unwrap();
    assert_eq!(visible["lookup"]["input"], "1");
    assert!(
        visible["cells"]
            .as_array()
            .unwrap()
            .iter()
            .all(|cell| cell.get("value").is_none())
    );
    assert!(matches!(
        replay.inspect_parents(&owner, Some((&orders, n(4))), display(), &mut scratch),
        Err(Error::Denied)
    ));
    assert!(scratch.iter().all(|byte| *byte == 0));
    let masked = replay
        .inspect_origin(
            &owner,
            &orders,
            n(1),
            Display {
                grants: &[],
                ..one()
            },
            &mut scratch,
        )
        .unwrap();
    assert_eq!(masked.end, End::RowLimit);
    assert!(masked.restricted);
    for (source, index) in [(&orders, 4), (&returns, 3), (&addr("unknown"), 1)] {
        scratch.fill(8);
        assert!(matches!(
            replay.inspect_origin(&owner, source, n(index), display(), &mut scratch),
            Err(Error::Denied)
        ));
        assert_eq!(scratch, [0; 8192]);
    }
    let hidden = replay.inspect(&owner, limited, &mut scratch).unwrap();
    assert!(hidden.restricted);
    assert_eq!(hidden.end, End::RowLimit);
    assert_eq!(
        replay.inspect(&owner, display(), &mut [0; 8]).unwrap().end,
        End::ByteLimit
    );
    original.release();
    assert!(matches!(original.summary(&owner), Err(Error::Released)));
    assert!(matches!(
        original.verify(&owner, &mut scratch),
        Err(Error::Released)
    ));
    cancel.request();
    assert!(matches!(
        replay.verify(&owner, &mut scratch),
        Err(Error::Cancelled)
    ));
    assert!(root.path().read_dir().unwrap().next().is_none());
}

fn totals(json: &[u8]) -> Vec<i64> {
    numbers(json, "total")
}
fn numbers(json: &[u8], name: &str) -> Vec<i64> {
    std::str::from_utf8(json)
        .unwrap()
        .lines()
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(l).unwrap();
            v["cells"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["name"] == name)
                .unwrap()["value"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

fn live(yaml: &str) -> Vec<i64> {
    use clinker_bench_support::io::SharedBuffer;
    use clinker_exec::executor::{
        PipelineExecutor, PipelineRunParams, SourceReaders, single_file_reader,
    };
    use std::{
        collections::HashMap,
        io::{Cursor, Write},
    };
    let plan = parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::default())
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
    let buf = SharedBuffer::new();
    let writers = HashMap::from([("out".into(), Box::new(buf.clone()) as Box<dyn Write + Send>)]);
    let params = PipelineRunParams {
        execution_id: "test".into(),
        batch_id: "test-batch".into(),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params).unwrap();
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
}

#[test]
fn routed_join_obeys_a_single_event_limit_and_rechecks_authority() {
    let root = tempfile::tempdir().unwrap();
    let yaml = MULTI
        .replace(
            "  - type: merge",
            r#"  - type: transform
    name: normalized
    input: orders
    config: {cxl: 'emit n = n + 0'}
  - type: route
    name: split
    input: normalized
    config:
      conditions: {positive: "n > 1"}
      default: rest
  - type: merge"#,
        )
        .replace("[returns, orders]", "[returns, split.positive]")
        .replace("on_miss: null_fields", "on_miss: skip")
        .replace("match: first", "match: all");
    for limit in [19, 20] {
        // 5 source + 3 transform + 3 route + 4 merged + 5 joined.
        let revoke = Cancel::default();
        let cancel = Cancel::default();
        let mut b = limits(7);
        b.memory = n(512 << 20);
        b.limits.rows = n(limit);
        let host = Preview::negotiate(VERSIONS, b, root.path(), revoke.clone()).unwrap();
        let plan = program(&host, root.path(), &yaml).unwrap();
        let sel = host.multi_inputs(&plan, &addr("joined")).unwrap();
        let orders = addr("orders");
        let returns = addr("returns");
        let left = records(&sel, &orders, &[2, 2, 1]);
        let right = records(&sel, &returns, &[3, 1]);
        let files = [
            Snapshot {
                source: &orders,
                revision: [1; 32],
                rows: &left,
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                revision: [2; 32],
                rows: &right,
                completion: Ok(()),
            },
        ];
        let mut scratch = [0; 8192];
        let set = sel
            .bind(
                &[(&orders, [1; 32]), (&returns, [2; 32])],
                &files,
                &cancel,
                &mut scratch,
            )
            .unwrap();
        let owner = access(&cancel);
        let merge = host.multi_inputs(&plan, &addr("merged")).unwrap();
        let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
        let routed = merge.bind(&grants, &files, &cancel, &mut scratch).unwrap();
        let streams = routed.capture_with_ingress(&owner, &mut scratch).unwrap();
        let positive = streams
            .inspect_ingress(
                &owner,
                Display {
                    terminal: 1,
                    grants: &[Grant {
                        terminal: 1,
                        field: "n",
                    }],
                    limit: n(5),
                },
                &mut scratch,
            )
            .unwrap();
        assert_eq!(numbers(positive.json, "n"), [2, 2]);
        let result = set.capture(&owner, &mut scratch);
        assert_eq!(scratch, [0; 8192]);
        if limit == 19 {
            assert!(matches!(result, Err(Error::Budget)));
            continue;
        }
        let capture = result.unwrap();
        let display = Display {
            terminal: 0,
            grants: &[Grant {
                terminal: 0,
                field: "total",
            }],
            limit: n(10),
        };
        let page = capture.inspect(&owner, display, &mut scratch).unwrap();
        assert_eq!(totals(page.json), [1, 2, 2, 2, 2]);
        assert_eq!(totals(page.json), live(&yaml));
        revoke.request();
        assert!(matches!(capture.summary(&owner), Err(Error::Denied)));
        assert!(matches!(
            capture.verify(&owner, &mut scratch),
            Err(Error::Denied)
        ));
        assert_eq!(scratch, [0; 8192]);
    }
}

#[test]
fn shared_pages_spill_on_pressure_and_survive_repeated_reads() {
    use memory_pressure::{PressureRun, assert_arbitrated};
    let root = tempfile::tempdir().unwrap();
    let wide = format!(
        r#"  - type: transform
    name: expand
    input: merged
    config: {{cxl: 'emit payload = "{}"'}}
  - type: transform
    name: wide
    input: expand
    config: {{cxl: 'emit payload = payload'}}
  - type: sink
    name: out
    input: wide
    config: {{name: out, type: csv, path: unused.csv}}
"#,
        "a".repeat(3072)
    );
    let yaml = format!(
        "{}{}",
        MULTI.split_once("  - type: combine").unwrap().0,
        wide
    );
    let run = |limit: u64, quota: u64| {
        let cancel = Cancel::default();
        let mut b = limits(82);
        b.memory = n(limit);
        b.spill = n(quota);
        let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
        let plan = program(&host, root.path(), &yaml).unwrap();
        let sel = host.multi_inputs(&plan, &addr("wide")).unwrap();
        let orders = addr("orders");
        let returns = addr("returns");
        let left = records(&sel, &orders, &[2; 40]);
        let right = records(&sel, &returns, &[3; 40]);
        let files = [
            Snapshot {
                source: &orders,
                revision: [1; 32],
                rows: &left,
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                revision: [2; 32],
                rows: &right,
                completion: Ok(()),
            },
        ];
        let mut scratch = [0; 8192];
        let set = sel
            .bind(
                &[(&orders, [1; 32]), (&returns, [2; 32])],
                &files,
                &cancel,
                &mut scratch,
            )
            .unwrap();
        let owner = access(&cancel);
        let upstream = host.multi_inputs(&plan, &addr("expand")).unwrap();
        let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
        let inputs = upstream
            .bind(&grants, &files, &cancel, &mut scratch)
            .unwrap();
        let attempt = inputs.capture(&owner, &mut scratch);
        if quota == 1 {
            assert!(matches!(attempt, Err(Error::Budget)));
            assert_eq!(scratch, [0; 8192]);
            return None;
        }
        let paused = attempt.unwrap();
        let inspect = |capture: &MultiCapture<'_>| {
            let mut bytes = vec![0; 512 * 1024];
            let page = capture
                .inspect_with_origins(
                    &owner,
                    Display {
                        terminal: 0,
                        grants: &[Grant {
                            terminal: 0,
                            field: "payload",
                        }],
                        limit: n(100),
                    },
                    &mut bytes,
                )
                .unwrap();
            assert_eq!(page.events, 80);
            assert_eq!(page.end, End::Complete);
            page.json.to_vec()
        };
        let saved = inspect(&paused);
        if quota == 1 << 20 {
            let original = set.capture_with_ingress(&owner, &mut scratch).unwrap();
            let mut buffer = vec![0; 512 * 1024];
            for _ in 0..2 {
                let page = original
                    .inspect_ingress(
                        &owner,
                        Display {
                            terminal: 0,
                            grants: &[Grant {
                                terminal: 0,
                                field: "payload",
                            }],
                            limit: n(100),
                        },
                        &mut buffer,
                    )
                    .unwrap();
                assert_eq!(page.json, saved);
                let report = original.storage_report(&owner).unwrap();
                assert!(report.charged_bytes <= limit);
                if limit == 96 * 1024 {
                    assert!(report.live_spill_bytes > report.spill_bytes);
                }
            }
        }
        assert!(matches!(
            paused.capture_downstream(&owner, &inputs, &mut scratch),
            Err(Error::Incompatible)
        ));
        assert!(matches!(
            paused.replay(&owner, &set, &mut scratch),
            Err(Error::Incompatible)
        ));
        // A caller cannot substitute a new file under the original revision.
        let altered = records(&sel, &orders, &[7; 40]);
        let substituted = [
            Snapshot {
                source: &orders,
                revision: [1; 32],
                rows: &altered,
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                revision: [2; 32],
                rows: &right,
                completion: Ok(()),
            },
        ];
        let changed_set = sel
            .bind(&grants, &substituted, &cancel, &mut scratch)
            .unwrap();
        scratch.fill(7);
        assert!(matches!(
            paused.capture_downstream(&owner, &changed_set, &mut scratch),
            Err(Error::Incompatible)
        ));
        assert_eq!(scratch, [0; 8192]);
        let downstream = paused.capture_downstream(&owner, &set, &mut scratch);
        if quota == 400 * 1024 {
            assert!(matches!(downstream, Err(Error::Budget)));
            assert_eq!(scratch, [0; 8192]);
            assert_eq!(saved, inspect(&paused));
            let retained = paused.storage_report(&owner).unwrap();
            assert_eq!(retained.live_spill_bytes, retained.spill_bytes);
            assert_eq!(retained.charged_bytes, retained.resident_bytes);
            return None;
        }
        let mut capture = downstream.unwrap();
        let summary = capture.summary(&owner).unwrap();
        assert_eq!(summary.operation, BatchOperation::Downstream);
        assert_eq!(capture.summary(&owner).unwrap(), summary);
        assert_eq!(saved, inspect(&capture));
        assert!(matches!(
            capture.capture_downstream(&owner, &inputs, &mut scratch),
            Err(Error::Incompatible)
        ));
        let first = capture.storage_report(&owner).unwrap();
        if limit == 96 * 1024 {
            // The wide intermediate was larger than the entire budget.
            // Its pages were reclaimed and its disk reservation is gone.
            assert!(first.written_bytes - first.live_spill_bytes > limit);
        }
        let output = inspect(&capture);
        let edited_yaml = yaml.replace(&"a".repeat(3072), &"b".repeat(3072));
        let edited_plan = program(&host, root.path(), &edited_yaml).unwrap();
        let edited = host.multi_inputs(&edited_plan, &addr("wide")).unwrap();
        let edited_left = records(&edited, &orders, &[2; 40]);
        let edited_right = records(&edited, &returns, &[3; 40]);
        let changed = [
            Snapshot {
                source: &orders,
                revision: [1; 32],
                rows: &edited_left,
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                revision: [2; 32],
                rows: &edited_right,
                completion: Ok(()),
            },
        ];
        let next = edited
            .bind(
                &[(&orders, [1; 32]), (&returns, [2; 32])],
                &changed,
                &cancel,
                &mut scratch,
            )
            .unwrap();
        assert!(matches!(
            paused.capture_downstream(&owner, &next, &mut scratch),
            Err(Error::Incompatible)
        ));
        // The intermediate fits, even when there is no room for an edited output.
        capture.verify(&owner, &mut scratch).unwrap();
        let edit = capture.replay(&owner, &next, &mut scratch);
        if quota == 768 * 1024 {
            assert!(matches!(edit, Err(Error::Budget)));
            assert_eq!(scratch, [0; 8192]);
            assert_eq!(saved, inspect(&paused));
            assert_eq!(output, inspect(&capture));
            let root = paused.storage_report(&owner).unwrap();
            let step = capture.storage_report(&owner).unwrap();
            assert_eq!(root.live_spill_bytes, root.spill_bytes + step.spill_bytes);
            assert_eq!(
                root.charged_bytes,
                root.resident_bytes + step.resident_bytes
            );
            return None;
        }
        let mut replay = edit.unwrap();
        let updated = inspect(&replay);
        let expected = std::str::from_utf8(&output)
            .unwrap()
            .replace(&"a".repeat(3072), &"b".repeat(3072));
        assert_ne!(output, updated);
        assert_eq!(expected.as_bytes(), updated);
        replay.verify(&owner, &mut scratch).unwrap();
        assert_eq!(output, inspect(&capture));
        let a = capture.storage_report(&owner).unwrap();
        let b = replay.storage_report(&owner).unwrap();
        assert_eq!(a.limit_bytes, limit);
        let root = paused.storage_report(&owner).unwrap();
        assert_eq!(
            a.charged_bytes,
            root.resident_bytes + a.resident_bytes + b.resident_bytes
        );
        assert_eq!(
            a.live_spill_bytes,
            root.spill_bytes + a.spill_bytes + b.spill_bytes
        );
        assert_eq!(root.charged_bytes, b.charged_bytes);
        assert_eq!(root.live_spill_bytes, b.live_spill_bytes);
        assert!(a.charged_bytes <= limit);
        assert!(a.live_spill_bytes <= quota);
        replay.release();
        capture.release();
        assert_eq!(saved, inspect(&paused));
        let remaining = paused.storage_report(&owner).unwrap();
        assert_eq!(remaining.live_spill_bytes, remaining.spill_bytes);
        assert_eq!(remaining.charged_bytes, remaining.resident_bytes);
        Some(PressureRun {
            limit_bytes: a.limit_bytes,
            peak_charged_bytes: Some(a.peak_page_bytes),
            node_spill_bytes: a.spill_bytes,
            total_spill_bytes: a.written_bytes,
            output,
        })
    };
    assert!(run(96 * 1024, 1).is_none());
    assert!(run(96 * 1024, 400 * 1024).is_none());
    assert!(run(96 * 1024, 768 * 1024).is_none());
    let low = run(96 * 1024, 1 << 20).unwrap();
    let ample = run(2 * 1024 * 1024, 1 << 20).unwrap();
    assert_arbitrated("$debugger", &low, &ample);
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[test]
fn terminal_route_separates_grants_and_filters_drivers_before_paging() {
    let root = tempfile::tempdir().unwrap();
    let mut b = limits(6);
    b.memory = n(512 << 20);
    let cancel = Cancel::default();
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let yaml = MULTI.replace(
        "  - type: sink\n    name: out\n    input: joined",
        r#"  - type: route
    name: split
    input: joined
    config:
      conditions: {big: "total > 1"}
      default: rest
  - type: sink
    name: out
    input: split.rest"#,
    );
    let plan = program(&host, root.path(), &yaml).unwrap();
    let sel = host.multi_inputs(&plan, &addr("split")).unwrap();
    let orders = addr("orders");
    let returns = addr("returns");
    let left = records(&sel, &orders, &[1, 2]);
    let right = records(&sel, &returns, &[3, 1]);
    let files = [
        Snapshot {
            source: &orders,
            revision: [1; 32],
            rows: &left,
            completion: Ok(()),
        },
        Snapshot {
            source: &returns,
            revision: [2; 32],
            rows: &right,
            completion: Ok(()),
        },
    ];
    let mut scratch = [0; 8192];
    let set = sel
        .bind(
            &[(&orders, [1; 32]), (&returns, [2; 32])],
            &files,
            &cancel,
            &mut scratch,
        )
        .unwrap();
    let owner = access(&cancel);
    let capture = set.capture(&owner, &mut scratch).unwrap();
    capture.verify(&owner, &mut scratch).unwrap();
    assert_eq!(
        capture.terminals(&owner).unwrap(),
        [Some("big"), Some("rest")]
    );
    let grants = [Grant {
        terminal: 1,
        field: "total",
    }];
    let display = |terminal| Display {
        terminal,
        grants: &grants,
        limit: n(1),
    };
    let hidden = capture
        .inspect_with_origins(&owner, display(0), &mut scratch)
        .unwrap();
    assert!(hidden.restricted);
    assert_eq!(hidden.end, End::RowLimit);
    let summary = capture.summary(&owner).unwrap();
    assert_eq!(summary.operation, BatchOperation::Capture);
    assert_eq!((summary.sources, summary.input_rows), (2, 4));
    // Four source frames, four merged, four joined, four routed.
    assert_eq!(summary.events, 16);
    assert!(summary.frame_bytes > set.input_bytes());
    assert_eq!(
        (summary.emitted, summary.dropped, summary.rejected),
        (4, 0, 0)
    );
    let mut seen = [true; 2];
    capture
        .observed_terminals(&owner, &orders, n(1), &mut seen)
        .unwrap();
    assert_eq!(seen, [false, true]);
    capture
        .observed_terminals(&owner, &returns, n(1), &mut seen)
        .unwrap();
    assert_eq!(seen, [true, false]);
    for (source, ordinal) in [(&orders, n(3)), (&addr("absent"), n(1))] {
        seen.fill(true);
        assert!(matches!(
            capture.observed_terminals(&owner, source, ordinal, &mut seen),
            Err(Error::Denied)
        ));
        assert_eq!(seen, [false; 2]);
    }
    let mut short = [true];
    assert!(matches!(
        capture.observed_terminals(&owner, &orders, n(1), &mut short),
        Err(Error::Denied)
    ));
    assert_eq!(short, [false]);
    let mut wrong = access(&cancel);
    wrong.scope.user = [0; 32];
    assert!(matches!(capture.summary(&wrong), Err(Error::Denied)));
    wrong = access(&cancel);
    wrong.revision = [0; 32];
    assert!(matches!(capture.summary(&wrong), Err(Error::Incompatible)));
    let stop = Cancel::default();
    stop.request();
    let stopped = access(&stop);
    assert!(matches!(capture.summary(&stopped), Err(Error::Cancelled)));
    for blocked in [wrong, stopped] {
        seen.fill(true);
        assert!(
            capture
                .observed_terminals(&blocked, &orders, n(1), &mut seen)
                .is_err()
        );
        assert_eq!(seen, [false; 2]);
    }
    assert_eq!(capture.summary(&owner).unwrap(), summary);
    assert!(
        !std::str::from_utf8(hidden.json)
            .unwrap()
            .contains("\"value\"")
    );
    let empty = capture
        .inspect_origin(&owner, &orders, n(1), display(0), &mut scratch)
        .unwrap();
    assert_eq!((empty.events, empty.end), (0, End::Complete));
    let page = capture
        .inspect_origin(&owner, &orders, n(1), display(1), &mut scratch)
        .unwrap();
    assert_eq!(page.end, End::Complete);
    assert_eq!(totals(page.json), [1]);
    let event = serde_json::from_slice::<serde_json::Value>(page.json).unwrap();
    assert_eq!(event["terminal"], 1);
    assert_eq!(event["source"], "orders");
    assert!(matches!(
        capture.inspect(&owner, display(2), &mut scratch),
        Err(Error::Denied)
    ));
    assert_eq!(scratch, [0; 8192]);
}

#[test]
fn partition_selection_requires_both_complete_inputs_and_preserves_cross_source_membership() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut budget = limits(5);
    budget.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default()).unwrap();
    let text = format!(
        "{}{}",
        MULTI.split_once("  - type: combine").unwrap().0,
        r#"  - type: cull
    name: repeated
    input: merged
    config:
      partition_by: [n]
      removed_to: duplicates
      rules:
        - name: repeated_key
          drop_group_when: "count(*) > 1"
  - type: sink
    name: out
    input: repeated
    config: {name: out, type: csv, path: forbidden.csv}
  - type: sink
    name: removed
    input: repeated.duplicates
    config: {name: removed, type: csv, path: forbidden-duplicates.csv}
"#
    );
    let plan = program(&host, root.path(), &text).unwrap();
    let target = addr("repeated");
    assert!(matches!(
        host.partition_inputs(&plan, &addr("merged")),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        host.partition_inputs(&plan, &addr("removed")),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        host.multi_inputs(&plan, &target),
        Err(Error::Unsupported)
    ));
    let selected = host.partition_inputs(&plan, &target).unwrap();
    assert!(
        selected
            .required_capabilities()
            .any(|c| c == BatchCapability::CompletePartition)
    );
    let orders = addr("orders");
    let returns = addr("returns");
    let row = |source: &AuthoredNodeAddress, value| {
        let mut row = selected.empty_row(source).unwrap();
        row.set("n", Value::Integer(value));
        row
    };
    let left = [row(&orders, 1), row(&orders, 2)];
    let right = [row(&returns, 1)];
    let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
    let mut files = [
        Snapshot {
            source: &orders,
            revision: [1; 32],
            rows: &left,
            completion: Ok(()),
        },
        Snapshot {
            source: &returns,
            revision: [2; 32],
            rows: &right,
            completion: Err(ReadFailure::Incomplete),
        },
    ];
    let mut scratch = [0; 4096];
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut scratch),
        Err(Error::Incomplete)
    ));
    files[1].completion = Ok(());
    let bound = selected
        .bind(&grants, &files, &cancel, &mut scratch)
        .unwrap();
    let capture = bound.capture_with_ingress(&owner, &mut scratch).unwrap();
    let before = capture
        .inspect_ingress(
            &owner,
            Display {
                terminal: 0,
                grants: &[],
                limit: n(10),
            },
            &mut scratch,
        )
        .unwrap();
    assert_eq!(before.events, 3);
    let mut seen = [true; 2];
    capture
        .observed_terminals(&owner, &orders, n(2), &mut seen)
        .unwrap();
    assert_eq!(seen, [true, false]);
    capture
        .observed_terminals(&owner, &orders, n(1), &mut seen)
        .unwrap();
    assert_eq!(seen, [false, true]);
    assert!(before.restricted);
    assert_eq!(
        capture.terminals(&owner).unwrap(),
        [Some("main"), Some("duplicates")]
    );
    for (port, expected) in [
        (0, &[("orders", "2")][..]),
        (1, &[("returns", "1"), ("orders", "1")][..]),
    ] {
        let page = capture
            .inspect_with_origins(
                &owner,
                Display {
                    terminal: port,
                    grants: &[],
                    limit: n(3),
                },
                &mut scratch,
            )
            .unwrap();
        assert_eq!(page.end, End::Complete);
        assert!(page.restricted);
        assert_eq!(page.events as usize, expected.len());
        for (line, (name, ordinal)) in std::str::from_utf8(page.json)
            .unwrap()
            .lines()
            .zip(expected)
        {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(event["source"], *name);
            assert_eq!(event["input"], *ordinal);
            assert!(!line.contains("parent"));
        }
    }
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[test]
fn merged_transform_stops() {
    for (strategy, target, events) in [
        ("continue", "pick", 12),
        ("continue", "finish", 14),
        ("fail_fast", "pick", 12),
        ("continue", "pick", 11),
    ] {
        let root = tempfile::tempdir().unwrap();
        let cancel = Cancel::default();
        let mut b = limits(20);
        b.memory = n(512 << 20);
        b.limits.rows = n(events);
        let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
        let yaml = MULTI.split("  - type: combine").next().unwrap().replace(
            "nodes:",
            &format!("error_handling: {{strategy: {strategy}}}\nnodes:"),
        ) + r#"  - type: transform
    name: pick
    input: merged
    config:
      cxl: |
        filter 6 / (n - 1) > 0
        emit n = n
  - type: transform
    name: finish
    input: pick
    config: {cxl: 'emit n = n'}
  - type: sink
    name: out
    input: finish
    config: {name: out, type: csv, path: out.csv}
"#;
        let plan = program(&host, root.path(), &yaml).unwrap();
        let sel = host.multi_inputs(&plan, &addr(target)).unwrap();
        let orders = addr("orders");
        let returns = addr("returns");
        let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
        let left = records(&sel, &orders, &[0, 3]);
        let right = records(&sel, &returns, &[1, 2]);
        let files = [
            Snapshot {
                source: &orders,
                rows: &left,
                revision: [1; 32],
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                rows: &right,
                revision: [2; 32],
                completion: Ok(()),
            },
        ];
        let mut scratch = [0; 8192];
        let set = sel.bind(&grants, &files, &cancel, &mut scratch).unwrap();
        let owner = access(&cancel);

        let result = set.capture_with_ingress(&owner, &mut scratch);
        if strategy == "fail_fast" {
            assert!(matches!(result, Err(Error::Execution)));
            continue;
        }
        if events == 11 {
            assert!(matches!(result, Err(Error::Budget)));
            continue;
        }
        let captured = result.unwrap();
        let totals = captured.summary(&owner).unwrap();
        assert_eq!(totals.events, events);
        let stops = u64::from(target == "pick");
        assert_eq!(
            (totals.emitted, totals.dropped, totals.rejected),
            (2, stops, stops)
        );
        let mut seen = [true];
        assert!(matches!(
            captured.observed_terminals(&owner, &orders, n(1), &mut seen),
            Err(Error::Unsupported)
        ));
        assert_eq!(seen, [false]);
        assert!(!captured.is_group_target(&owner).unwrap());
        captured.verify(&owner, &mut scratch).unwrap();
        let display = |limit| Display {
            terminal: 0,
            grants: &[Grant {
                terminal: 0,
                field: "n",
            }],
            limit: n(limit),
        };
        let rows = captured
            .inspect_parents(&owner, None, display(10), &mut scratch)
            .unwrap();
        assert_eq!(numbers(rows.json, "n"), [2, 3]);
        let input = captured
            .inspect_ingress(&owner, display(10), &mut scratch)
            .unwrap();
        if target == "finish" {
            assert_eq!(numbers(input.json, "n"), [2, 3]);
            let page = captured
                .inspect_outcomes(&owner, None, display(10), &mut scratch)
                .unwrap();
            assert_eq!(numbers(page.json, "n"), [2, 3]);
            continue;
        }
        assert_eq!(numbers(input.json, "n"), [1, 2, 0, 3]);
        let page = captured
            .inspect_outcomes(&owner, None, display(10), &mut scratch)
            .unwrap();
        assert_eq!(page.events, 4);
        assert!(page.restricted);
        for (source, kind, reason) in [
            (&returns, "rejected", "division_by_zero"),
            (&orders, "dropped", "filtered"),
        ] {
            let page = captured
                .inspect_outcomes(
                    &owner,
                    Some((source, n(1))),
                    Display {
                        grants: &[],
                        ..display(1)
                    },
                    &mut scratch,
                )
                .unwrap();
            assert_eq!(page.events, 1);
            assert_eq!(page.end, End::Complete);
            assert_eq!(page.restricted, kind == "rejected");
            let event: serde_json::Value = serde_json::from_slice(page.json).unwrap();
            assert_eq!(
                event,
                serde_json::json!({"version":1,"terminal":0,"source":source.node_name(),"input":"1","outcome":kind,"reason":reason})
            );
        }
        let page = captured
            .inspect_outcomes(&owner, None, display(1), &mut scratch)
            .unwrap();
        assert_eq!(page.end, End::RowLimit);
        let mut tiny = [1; 10];
        let page = captured
            .inspect_outcomes(&owner, None, display(10), &mut tiny)
            .unwrap();
        assert_eq!(page.end, End::ByteLimit);
        assert_eq!(tiny, [0; 10]);
    }
}

#[test]
fn merged_route_failures_are_not_outputs() {
    for (strategy, target, events) in [
        ("continue", "pick", 12),
        ("continue", "finish", 13),
        ("fail_fast", "pick", 12),
        ("continue", "pick", 11),
    ] {
        let root = tempfile::tempdir().unwrap();
        let cancel = Cancel::default();
        let mut b = limits(20);
        b.memory = n(512 << 20);
        b.limits.rows = n(events);
        let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
        let yaml = MULTI.split("  - type: combine").next().unwrap().replace(
            "nodes:",
            &format!("error_handling: {{strategy: {strategy}}}\nnodes:"),
        ) + r#"  - type: route
    name: pick
    input: merged
    config:
      mode: inclusive
      conditions: {positive: "n > 0", other: "6 / (n - 1) < 0"}
      default: rest
  - type: transform
    name: finish
    input: pick.positive
    config: {cxl: 'emit n = n'}
  - type: sink
    name: out
    input: finish
    config: {name: out, type: csv, path: out.csv}
"#;
        let plan = program(&host, root.path(), &yaml).unwrap();
        let sel = host.multi_inputs(&plan, &addr(target)).unwrap();
        let orders = addr("orders");
        let returns = addr("returns");
        let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
        let left = records(&sel, &orders, &[1, 0]);
        let right = records(&sel, &returns, &[1, 2]);
        let files = [
            Snapshot {
                source: &orders,
                rows: &left,
                revision: [1; 32],
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                rows: &right,
                revision: [2; 32],
                completion: Ok(()),
            },
        ];
        let mut scratch = [0; 8192];
        let set = sel.bind(&grants, &files, &cancel, &mut scratch).unwrap();
        let owner = access(&cancel);

        let result = set.capture_with_ingress(&owner, &mut scratch);
        if strategy == "fail_fast" {
            assert!(matches!(result, Err(Error::Execution)));
            continue;
        }
        if events == 11 {
            assert!(matches!(result, Err(Error::Budget)));
            continue;
        }
        let captured = result.unwrap();
        assert!(!captured.is_group_target(&owner).unwrap());
        captured.verify(&owner, &mut scratch).unwrap();

        if target == "finish" {
            let rows = captured
                .inspect_parents(
                    &owner,
                    None,
                    Display {
                        terminal: 0,
                        grants: &[],
                        limit: n(4),
                    },
                    &mut scratch,
                )
                .unwrap();
            assert_eq!(rows.events, 1);
            assert!(matches!(
                captured.inspect_route_failures(&owner, None, n(2), &mut scratch),
                Err(Error::Denied)
            ));
            continue;
        }
        for (terminal, expected) in [1, 1, 0].into_iter().enumerate() {
            let rows = captured
                .inspect_outcomes(
                    &owner,
                    None,
                    Display {
                        terminal,
                        grants: &[],
                        limit: n(4),
                    },
                    &mut scratch,
                )
                .unwrap();
            assert_eq!(rows.events, expected);
            assert!(!std::str::from_utf8(rows.json).unwrap().contains("rejected"));
        }
        let short = captured
            .inspect_route_failures(&owner, None, n(1), &mut scratch)
            .unwrap();
        assert_eq!(short.end, End::RowLimit);
        assert_eq!(short.events, 1);
        let totals = captured.summary(&owner).unwrap();
        assert_eq!((totals.emitted, totals.dropped, totals.rejected), (2, 0, 2));
        let mut seen = [true; 3];
        captured
            .observed_terminals(&owner, &orders, n(1), &mut seen)
            .unwrap();
        assert_eq!(seen, [false; 3]);
        for source in [&orders, &returns] {
            let page = captured
                .inspect_route_failures(&owner, Some((source, n(1))), n(1), &mut scratch)
                .unwrap();
            assert_eq!(page.end, End::Complete);
            assert!(page.restricted);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(page.json).unwrap(),
                serde_json::json!({"version":1,"outcome":"rejected","source":source.node_name(),"input":"1","reason":"division_by_zero"})
            );
        }
    }
}

#[path = "multi/nested.rs"]
mod nested;

#[test]
fn unsupported_join_expressions_fail_before_virtual_input_binding() {
    let root = tempfile::tempdir().unwrap();
    let host = Preview::negotiate(VERSIONS, limits(4), root.path(), Cancel::default()).unwrap();
    let yaml = MULTI.replace("emit total = facts.n", "emit total = now");
    let plan = program(&host, root.path(), &yaml).unwrap();
    assert!(host.multi_inputs(&plan, &addr("merged")).is_ok());
    assert!(matches!(
        host.multi_inputs(&plan, &addr("joined")),
        Err(Error::Requirement(ReplayRequirement::RunContext))
    ));
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
}

#[test]
fn inclusive_destinations_and_empty_snapshots_keep_exact_totals() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut budget = limits(6);
    budget.memory = n(128 << 20);
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default()).unwrap();
    let yaml = MULTI.split_once("  - type: combine").unwrap().0.to_owned()
        + r#"  - type: route
    name: split
    input: merged
    config:
      mode: inclusive
      conditions: {positive: "n > 0", large: "n > 10"}
      default: rest
  - type: sink
    name: out
    input: split.rest
    config: {name: out, type: csv, path: out.csv}
"#;
    let plan = program(&host, root.path(), &yaml).unwrap();
    let selected = host.multi_inputs(&plan, &addr("split")).unwrap();
    let orders = addr("orders");
    let returns = addr("returns");
    let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
    for data in [&[12][..], &[]] {
        let rows = records(&selected, &orders, data);
        let inputs = [
            Snapshot {
                source: &orders,
                revision: [1; 32],
                rows: &rows,
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                revision: [2; 32],
                rows: &[],
                completion: Ok(()),
            },
        ];
        let mut scratch = [0; 4096];
        let bound = selected
            .bind(&grants, &inputs, &cancel, &mut scratch)
            .unwrap();
        let mut capture = bound.capture(&owner, &mut scratch).unwrap();
        let summary = capture.summary(&owner).unwrap();
        let count = data.len() as u64;
        assert_eq!((summary.sources, summary.input_rows), (2, count));
        assert_eq!((summary.events, summary.emitted), (4 * count, 2 * count));
        assert_eq!(summary.frame_bytes == 0, data.is_empty());
        let mut seen = [true; 3];
        let result = capture.observed_terminals(&owner, &orders, n(1), &mut seen);
        if data.is_empty() {
            assert!(matches!(result, Err(Error::Denied)));
            assert_eq!(seen, [false; 3]);
        } else {
            result.unwrap();
            assert_eq!(seen, [true, true, false]);
        }
        capture.release();
        seen.fill(true);
        assert!(matches!(
            capture.observed_terminals(&owner, &orders, n(1), &mut seen),
            Err(Error::Released)
        ));
        assert_eq!(seen, [false; 3]);
    }
}
