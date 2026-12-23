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
                let (position, _) = transcript::decode(frame).unwrap();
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
