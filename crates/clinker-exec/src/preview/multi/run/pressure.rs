//! Exercise the ledger separately from the test process's unrelated RSS.
use super::*;

fn n(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

pub(super) const PLAN: &str = r#"
pipeline: {name: pressure}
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
      cxl: emit total = facts.n + (lookup.n ?? 0)
  - type: sink
    name: out
    input: joined
    config: {name: out, type: csv, path: out.csv}
"#;

#[test]
fn hash_probe_spills_driver_pages_and_refuses_an_oversized_build() {
    crate::test_support::run_isolated(
        "preview::multi::run::pressure::hash_probe_spills_driver_pages_and_refuses_an_oversized_build",
        hash_probe_spills_driver_pages_and_refuses_an_oversized_build_probe,
    );
}

fn hash_probe_spills_driver_pages_and_refuses_an_oversized_build_probe() {
    let root = tempfile::tempdir().unwrap();
    let run = |build: usize, limit: u64| {
        let b = Budget {
            limits: Limits {
                sources: n(2),
                scan: n(2050),
                rows: n(6144),
                bytes: n(4 << 20),
            },
            memory: n(limit),
            spill: n(8 << 20),
            atoms: NonZeroUsize::new(128).unwrap(),
            lifetime: Duration::from_secs(60),
        };
        let cancel = Cancel::default();
        let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
        // The lookup contributes to the value, so losing the build arm
        // or silently turning every match into a miss changes the result.

        let plan = host
            .compile(
                &parse_config(PLAN).unwrap(),
                &CompileContext::new(root.path()),
                Default::default(),
            )
            .unwrap();
        let addr = |name: &str| AuthoredNodeAddress::new(&[], name);
        let selected = host.multi_inputs(&plan, &addr("joined")).unwrap();
        let orders = addr("orders");
        let returns = addr("returns");
        let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
        let keys = (0..2048).map(|i| i % 256).collect::<Vec<i64>>();
        let records = |source: &AuthoredNodeAddress, values: &[i64]| {
            values
                .iter()
                .map(|&key| {
                    let mut row = selected.empty_row(source).unwrap();
                    row.set("n", Value::Integer(key));
                    row
                })
                .collect::<Vec<_>>()
        };
        let left = records(&orders, &keys[..build]);
        let right = records(&returns, &keys[build..]);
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
        let set = selected
            .bind(&grants, &files, &cancel, &mut scratch)
            .unwrap();
        let owner = Access {
            scope: Scope {
                user: [1; 32],
                workspace: [2; 32],
                session: [3; 32],
            },
            revision: [9; 32],
            cancel: &cancel,
        };
        let budget = host.resources(&owner)?.budget;
        if limit < 512 << 20 {
            budget.read_no_process_memory();
        }
        scratch.fill(7);
        let attempt = set.capture_with_budget(&owner, &mut scratch, Instant::now(), budget.clone());
        if attempt.is_err() {
            assert_eq!(budget.charged_bytes(), 0);
            assert_eq!(budget.cumulative_spill_bytes(), 0);
        }
        assert_eq!(scratch, [0; 8192]);
        let capture = attempt?;
        capture.verify(&owner, &mut scratch).unwrap();
        let usage = capture.storage_report(&owner).unwrap();
        assert!(usage.charged_bytes <= limit);
        // Sources occupy 0..2048, then Merge emits the driving arm in
        // concatenation order. Inspect actual private frames after reload.
        {
            let _walk = capture.pool.enter();
            let mut i = 0u64;
            capture.check(&owner)?.visit(|frame| {
                let (position, transcript::View::Row(_, row)) = transcript::decode(frame).unwrap()
                else {
                    panic!()
                };
                let key = (i + build as u64) % 256;
                let offset = if set.revisions().next().unwrap().0 == &orders {
                    0
                } else {
                    2048 - build as u64
                };
                assert_eq!(
                    row.lookup_parent,
                    (key < build as u64).then_some(offset + key)
                );
                assert_eq!(position.sequence, 4096 + i);
                assert_eq!(position.parent, Some(2048 + i));
                i += 1;
                Ok(())
            })?;
            assert_eq!(i, 2048);
        }
        let mut bytes = vec![0; 1 << 20];
        let page = capture
            .inspect_with_origins(
                &owner,
                Display {
                    terminal: 0,
                    grants: &[Grant {
                        terminal: 0,
                        field: "total",
                    }],
                    limit: n(2048),
                },
                &mut bytes,
            )
            .unwrap();
        assert_eq!(page.end, End::Complete);
        let expected = keys[build..]
            .iter()
            .chain(&keys[..build])
            .map(|&key| if key < build as i64 { key * 2 } else { key })
            .collect::<Vec<_>>();
        assert_eq!(page.events, 2048);
        let totals = std::str::from_utf8(page.json)
            .unwrap()
            .lines()
            .map(|line| {
                let v: serde_json::Value = serde_json::from_str(line).unwrap();
                assert!(v.get("parent").is_none());
                v["cells"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|c| c["name"] == "total")
                    .unwrap()["value"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(totals, expected);
        Ok::<_, Error>((page.json.to_vec(), usage.written_bytes))
    };
    let constrained = 192 << 10;
    let (low, spilled) = run(128, constrained).unwrap();
    let (ample, written) = run(128, 512 << 20).unwrap();
    assert_eq!(low, ample);
    assert!(spilled > 0);
    assert_eq!(written, 0);
    // Keep total source, event and frame counts identical. Only the
    // resident hash workspace is too large for this capture.
    assert!(matches!(run(1920, constrained), Err(Error::Budget)));
    run(1920, 512 << 20).unwrap();
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[test]
fn routed_fan_out_keeps_input_sequences_distinct_from_lookup_ordinals() {
    crate::test_support::run_isolated(
        "preview::multi::run::pressure::routed_fan_out_keeps_input_sequences_distinct_from_lookup_ordinals",
        routed_fan_out_keeps_input_sequences_distinct_from_lookup_ordinals_probe,
    );
}

fn routed_fan_out_keeps_input_sequences_distinct_from_lookup_ordinals_probe() {
    let root = tempfile::tempdir().unwrap();
    let b = Budget {
        limits: Limits {
            sources: n(2),
            scan: n(6),
            rows: n(22),
            bytes: n(1 << 20),
        },
        memory: n(512 << 20),
        spill: n(1 << 20),
        atoms: NonZeroUsize::new(128).unwrap(),
        lifetime: Duration::from_secs(30),
    };
    let cancel = Cancel::default();
    let host = Preview::negotiate(VERSIONS, b, root.path(), Cancel::default()).unwrap();
    let yaml = PLAN
        .replace(
            "  - type: combine",
            r#"  - type: transform
    name: normalized
    input: merged
    config: {cxl: 'emit n = n + 0'}
  - type: route
    name: split
    input: normalized
    config:
      conditions: {selected: "n == 1"}
      default: rest
  - type: combine"#,
        )
        .replace("facts: merged", "facts: split.selected")
        .replace("match: first", "match: all")
        .replace("on_miss: null_fields", "on_miss: skip");
    let plan = host
        .compile(
            &parse_config(&yaml).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap();
    let addr = |name: &str| AuthoredNodeAddress::new(&[], name);
    let orders = addr("orders");
    let returns = addr("returns");
    let grants = [(&orders, [1; 32]), (&returns, [2; 32])];
    let owner = Access {
        scope: Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        },
        revision: [9; 32],
        cancel: &cancel,
    };
    // Merge concatenates returns then orders. Route sends its second row
    // elsewhere. Each remaining driver matches both identical order keys.
    for (target, start, parents) in [
        ("normalized", 8, &[4, 5, 6, 7][..]),
        ("split", 12, &[8, 9, 10, 11][..]),
        ("joined", 16, &[12, 12, 14, 14, 15, 15][..]),
    ] {
        let selected = host.multi_inputs(&plan, &addr(target)).unwrap();
        let input = |source: &AuthoredNodeAddress, keys: [i64; 2]| {
            keys.map(|key| {
                let mut row = selected.empty_row(source).unwrap();
                row.set("n", Value::Integer(key));
                row
            })
        };
        let left = input(&orders, [1, 1]);
        let right = input(&returns, [1, 2]);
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
        let set = selected
            .bind(&grants, &files, &cancel, &mut scratch)
            .unwrap();
        let capture = set.capture(&owner, &mut scratch).unwrap();
        capture.verify(&owner, &mut scratch).unwrap();
        let _walk = capture.pool.enter();
        let mut seen = 0;
        capture
            .check(&owner)
            .unwrap()
            .visit(|frame| {
                let (pos, transcript::View::Row(_, row)) = transcript::decode(frame).unwrap()
                else {
                    panic!()
                };
                assert_eq!(pos.sequence, start + seen as u64);
                assert_eq!(pos.parent, Some(parents[seen]));
                assert_eq!(
                    row.lookup.map(|v| v.ordinal),
                    (target == "joined").then_some(1 + seen as u64 % 2)
                );
                seen += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, parents.len());
    }
}

#[test]
fn repeated_lookup_origin_keeps_each_build_event() {
    crate::test_support::run_isolated(
        "preview::multi::run::pressure::repeated_lookup_origin_keeps_each_build_event",
        repeated_lookup_origin_probe,
    );
}

fn repeated_lookup_origin_probe() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = Access {
        scope: Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        },
        revision: [9; 32],
        cancel: &cancel,
    };
    let host = Preview::negotiate(
        VERSIONS,
        Budget {
            limits: Limits {
                sources: n(2),
                scan: n(5),
                rows: n(20),
                bytes: n(1 << 20),
            },
            memory: n(128 << 20),
            spill: n(1 << 20),
            atoms: NonZeroUsize::new(128).unwrap(),
            lifetime: Duration::from_secs(30),
        },
        root.path(),
        Cancel::default(),
    )
    .unwrap();
    let yaml = PLAN
        .replace("facts.n + (lookup.n ?? 0)", "facts.n")
        .replace("match: first", "match: all")
        .replace(
            "  - type: sink",
            r#"  - type: combine
    name: paired
    input: {driver: returns, detail: joined}
    config:
      where: "driver.n == detail.total"
      propagate_ck: driver
      match: all
      on_miss: skip
      cxl: emit result = detail.total
  - type: sink"#,
        )
        .replace(
            "name: out\n    input: joined",
            "name: out\n    input: paired",
        );
    let plan = host
        .compile(
            &parse_config(&yaml).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap();
    let addr = |name: &str| AuthoredNodeAddress::new(&[], name);
    let sel = host.multi_inputs(&plan, &addr("paired")).unwrap();
    let orders = addr("orders");
    let returns = addr("returns");
    let input = |source| {
        let mut row = sel.empty_row(source).unwrap();
        row.set("n", Value::Integer(1));
        row
    };
    let files = [
        Snapshot {
            source: &orders,
            revision: [1; 32],
            rows: &[input(&orders), input(&orders)],
            completion: Ok(()),
        },
        Snapshot {
            source: &returns,
            revision: [2; 32],
            rows: &[input(&returns)],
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
    let capture = set.capture_with_ingress(&owner, &mut scratch).unwrap();
    capture.verify(&owner, &mut scratch).unwrap();
    let links = capture.retained_join_links(&owner).unwrap().unwrap();
    assert_eq!(links.driver, 0);
    assert_eq!(
        links.rows(),
        &[[1, 1], [1, 2], [1, 3], [1, 4], [1, 5], [1, 6]]
    );
    let cancelled = Cancel::default();
    cancelled.request();
    assert!(matches!(
        capture.retained_join_links(&Access {
            cancel: &cancelled,
            ..owner
        }),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        set.capture(&owner, &mut scratch)
            .unwrap()
            .retained_join_links(&owner),
        Err(Error::Denied)
    ));
    let _walk = capture.pool.enter();
    let output = capture.check(&owner).unwrap();
    let mut arms = [vec![], vec![]];
    for (i, arm) in arms.iter_mut().enumerate() {
        output
            .visit_input(i, |frame| {
                let (pos, transcript::View::Row(origin, _)) = transcript::decode(frame).unwrap()
                else {
                    panic!()
                };
                arm.push((pos.sequence, origin));
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(arms[0].len(), 1);
    assert_eq!(arms[1].len(), 6);
    let mut seen = 0;
    output
        .visit(|frame| {
            let (pos, transcript::View::Row(driver, row)) = transcript::decode(frame).unwrap()
            else {
                panic!()
            };
            assert_eq!(pos.parent, Some(arms[0][0].0));
            assert!(driver == arms[0][0].1);
            let (seq, origin) = arms[1][seen];
            assert!(row.lookup == Some(origin));
            assert_eq!(row.lookup_parent, Some(seq));
            if seen % 2 == 1 {
                assert!(arms[1][seen - 1].1 == origin);
                assert_ne!(arms[1][seen - 1].0, seq);
            }
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 6);
}

#[test]
fn filtered_pairs_at_page_limit() {
    crate::test_support::run_isolated(
        "preview::multi::run::pressure::filtered_pairs_at_page_limit",
        filtered_pairs_at_page_limit_probe,
    );
}

fn filtered_pairs_at_page_limit_probe() {
    for miss in [false, true] {
        verify_join_decisions(miss);
    }
}

fn verify_join_decisions(miss: bool) {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = Access {
        scope: Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        },
        revision: [9; 32],
        cancel: &cancel,
    };
    let host = Preview::negotiate(
        VERSIONS,
        Budget {
            limits: Limits {
                sources: n(2),
                scan: n(204),
                rows: n(405),
                bytes: n(1 << 20),
            },
            memory: n(128 << 20),
            spill: n(1 << 20),
            atoms: NonZeroUsize::new(128).unwrap(),
            lifetime: Duration::from_secs(60),
        },
        root.path(),
        Cancel::default(),
    )
    .unwrap();
    let yaml = PLAN
        .replace("facts: merged", "facts: returns")
        .replace("match: first", "match: all")
        .replace(
            "cxl: emit total = facts.n + (lookup.n ?? 0)",
            "cxl: |\n        filter facts.n != lookup.n\n        emit total = facts.n",
        );
    let yaml = if miss {
        yaml.replace("on_miss: null_fields", "on_miss: skip")
    } else {
        yaml
    };
    let plan = host
        .compile(
            &parse_config(&yaml).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap();
    let addr = |name: &str| AuthoredNodeAddress::new(&[], name);
    let sel = host.multi_inputs(&plan, &addr("joined")).unwrap();
    let orders = addr("orders");
    let returns = addr("returns");
    let inputs = |source| {
        let mut row = sel.empty_row(source).unwrap();
        row.set("n", Value::Integer(1));
        vec![row; 101]
    };
    let lookup = inputs(&orders);
    let mut driver = inputs(&returns);
    if miss {
        driver[99].set("n", Value::Integer(2));
    }
    let mut scratch = [0; 8192];
    for (a, b) in [(100, 100), (100, 101), (101, 100)] {
        let files = [
            Snapshot {
                source: &orders,
                revision: [1; 32],
                rows: &lookup[..b],
                completion: Ok(()),
            },
            Snapshot {
                source: &returns,
                revision: [2; 32],
                rows: &driver[..a],
                completion: Ok(()),
            },
        ];
        let set = sel
            .bind(
                &[(&orders, [1; 32]), (&returns, [2; 32])],
                &files,
                &cancel,
                &mut scratch,
            )
            .unwrap();
        let budget = host.resources(&owner).unwrap().budget;
        let capture = set
            .capture_retained(
                &owner,
                &mut scratch,
                Instant::now(),
                budget.clone(),
                Retention::WithInputs,
            )
            .unwrap();
        assert_eq!(capture.summary(&owner).unwrap().emitted, 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        if a == 100 && b == 100 {
            let matched = if miss { 99 } else { 100 };
            let check_misses = || {
                assert!(
                    capture
                        .retained_join_misses(&owner)
                        .unwrap()
                        .unwrap()
                        .eq(miss.then_some((100, JoinMiss::Skipped)))
                );
            };
            check_misses();
            let expected = || (1..=matched).flat_map(|i| (1..=100).map(move |j| (i, j)));
            assert!(
                capture
                    .retained_filtered_matches(&owner)
                    .unwrap()
                    .unwrap()
                    .eq(expected())
            );
            // A separate reservation forces the retained input pages to
            // spill. Verify the exact pairs against both reloaded streams.
            let _walk = capture.pool.enter();
            use crate::pipeline::memory::ledger::Requester;
            let held = budget
                .reserve(
                    budget.limit() - budget.charged_bytes() + 1,
                    Requester::governed(),
                )
                .unwrap();
            assert!(budget.cumulative_spill_bytes() > 0);
            drop(held);
            assert!(
                capture
                    .retained_join_links(&owner)
                    .unwrap()
                    .unwrap()
                    .rows()
                    .is_empty()
            );
            assert!(
                capture
                    .retained_filtered_matches(&owner)
                    .unwrap()
                    .unwrap()
                    .eq(expected())
            );
            check_misses();
            capture.verify(&owner, &mut scratch).unwrap();
        } else {
            assert!(capture.retained_filtered_matches(&owner).unwrap().is_none());
            assert!(capture.retained_join_misses(&owner).unwrap().is_none());
        }
        drop(capture);
        assert_eq!(budget.charged_bytes(), 0);
    }
    assert!(root.path().read_dir().unwrap().next().is_none());
}
