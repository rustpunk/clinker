//! Complete partitions require explicit selection and confirmed input EOF.
use super::*;

const PLAN: &str = r#"
pipeline: {name: partition}
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: never-open.csv
      schema:
        - {name: id, type: int}
        - {name: total, type: int}
        - {name: state, type: string}
  - type: reshape
    name: review
    input: orders
    config:
      partition_by: [id]
      order_by: [{field: total, order: asc}]
      rules:
        - name: high
          when: "total >= 500"
          mutate:
            set: {state: "'reviewed'"}
          synthesize:
            copy_from: trigger
            overrides: {state: "'child'"}
  - type: sink
    name: out
    input: review
    config: {name: out, type: csv, path: never-write.csv}
"#;
fn n(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

fn fixture_budget(count: usize, limit: u64, quota: u64) -> Budget {
    Budget {
        limits: Limits {
            sources: n(1),
            scan: n(count as u64 + 1),
            rows: n(count as u64 * 4),
            bytes: n((count as u64 * 1024).max(2 << 20)),
        },
        memory: n(limit),
        spill: n(quota),
        atoms: NonZeroUsize::new(128).unwrap(),
        lifetime: Duration::from_secs(30),
    }
}

fn access(cancel: &Cancel) -> Access<'_> {
    Access {
        scope: Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        },
        revision: [9; 32],
        cancel,
    }
}

fn run(limit: u64, groups: usize, quota: u64, yaml: &str) -> Result<(Vec<u64>, u64), Error> {
    exercise(limit, quota, yaml, 256, |i| groups - i % groups)
}

fn exercise(
    limit: u64,
    quota: u64,
    yaml: &str,
    count: usize,
    key: impl Fn(usize) -> usize,
) -> Result<(Vec<u64>, u64), Error> {
    let root = tempfile::tempdir().unwrap();
    let budget = fixture_budget(count, limit, quota);
    let cancel = Cancel::default();
    let revoke = Cancel::default();
    let host = Preview::negotiate(VERSIONS, budget, root.path(), revoke.clone())?;
    let program = host
        .compile(
            &parse_config(yaml).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap();
    let source = AuthoredNodeAddress::new(&[], "orders");
    let review = AuthoredNodeAddress::new(&[], "review");
    assert!(matches!(
        host.multi_inputs(&program, &review),
        Err(Error::Unsupported)
    ));
    let selected = host.partition_inputs(&program, &review)?;
    assert_eq!(
        selected.arms(),
        &[Arm {
            consumer: "review",
            producer: "orders",
            qualifier: None,
            port: None
        }]
    );
    let mut partitions = indexmap::IndexMap::<usize, Vec<u64>>::new();
    let records = (0..count)
        .map(|i| {
            let mut row = selected.empty_row(&source).unwrap();
            let id = key(i);
            partitions.entry(id).or_default().push(i as u64 + 1);
            row.set("id", Value::Integer(id as i64));
            row.set(
                "total",
                Value::Integer(if i < count / 2 { 500 } else { 499 }),
            );
            row.set("state", Value::from("pending"));
            row
        })
        .collect::<Vec<_>>();
    let mut files = [Snapshot {
        source: &source,
        revision: [1; 32],
        rows: &records,
        completion: Ok(()),
    }];
    let owner = access(&cancel);
    let mut scratch = [0; 4096];
    let grants = [(&source, [1; 32])];
    files[0].completion = Err(crate::preview::ReadFailure::Incomplete);
    assert!(matches!(
        selected.bind(&grants, &files, &cancel, &mut scratch),
        Err(Error::Incomplete)
    ));
    files[0].completion = Ok(());
    let bound = selected.bind(&grants, &files, &cancel, &mut scratch)?;
    let arb = host.resources(&owner)?.budget;
    if limit < 512 << 20 {
        arb.read_no_process_memory();
    }
    let result = (|| {
        let start = Instant::now();
        let capture =
            bound.capture_with_budget(&owner, &mut scratch, Instant::now(), arb.clone())?;
        let elapsed = start.elapsed();
        if count > 256 {
            eprintln!(
                "rows={count} groups={} capture_us={} peak_charged={} rows_per_sec={:.0}",
                partitions.len(),
                elapsed.as_micros(),
                arb.peak_charged_bytes(),
                count as f64 / elapsed.as_secs_f64()
            );
        }
        let initial = capture.storage_report(&owner)?;
        // Before verification there is one source stream, the partitions
        // and one retained output. Each source frame can spill only once.
        if limit < 512 << 20 {
            assert!(initial.written_bytes > initial.spill_bytes + bound.input_bytes());
        }
        capture.verify(&owner, &mut scratch)?;
        if count == 256 && partitions.len() == 64 && yaml == PLAN {
            let grants = [Grant {
                terminal: 0,
                field: "$meta.synthetic",
            }];
            let request = |limit, allowed| Display {
                terminal: 0,
                grants: if allowed { &grants } else { &[] },
                limit: n(limit),
            };
            let (page, links) =
                capture.inspect_with_triggers(&owner, None, request(11, true), &mut scratch)?;
            assert_eq!(page.end, End::RowLimit);
            assert_eq!(&links[..12], &[0, 0, 0, 0, 3, 4, 0, 0, 0, 0, 9, 0]);
            let (_, links) = capture.inspect_with_triggers(
                &owner,
                Some((&source, n(1))),
                request(100, true),
                &mut scratch,
            )?;
            assert_eq!(&links[..3], &[0, 1, 0]);
            for (limit, allowed, expected) in [
                (8, true, Some([1, 1, 0, 0, 0, 0, 0, 0])),
                (1, true, None),
                (8, false, None),
            ] {
                let (_, links) = capture.inspect_group_history(
                    &owner,
                    (&source, n(1)),
                    request(limit, allowed),
                    &mut scratch,
                )?;
                assert_eq!(links, expected);
            }
            let (_, hidden) =
                capture.inspect_with_triggers(&owner, None, request(11, false), &mut scratch)?;
            assert_eq!(hidden, [0; 100]);
            assert!(matches!(
                capture.inspect_with_triggers(&owner, None, request(101, true), &mut scratch),
                Err(Error::Budget)
            ));
            assert!(scratch.iter().all(|b| *b == 0));
        }
        let used = capture.storage_report(&owner)?;
        let _walk = capture.pool.enter();
        let mut ids = vec![];
        let mut expected = partitions.values().flat_map(|group| {
            let (high, low) = group.split_at(group.partition_point(|id| *id <= count as u64 / 2));
            low.iter()
                .map(|id| (*id, "pending"))
                .chain(high.iter().map(|id| (*id, "reviewed")))
                .chain(high.iter().map(|id| (*id, "child")))
        });
        capture.check(&owner)?.visit(|frame| {
            let (pos, transcript::View::Row(origin, row)) = transcript::decode(frame).unwrap()
            else {
                panic!()
            };
            assert_eq!(pos.sequence, count as u64 + ids.len() as u64);
            assert_eq!(pos.parent, Some(origin.ordinal - 1));
            let (id, state) = expected.next().unwrap();
            assert_eq!(origin.ordinal, id);
            let mut entry = row.fields.clone().find(|e| e.name == "state").unwrap();
            assert!(entry.atoms.next() == Some(transcript::Atom::String(state)));
            ids.push(origin.ordinal);
            Ok(())
        })?;
        assert!(expected.next().is_none());
        if limit < 512 << 20 {
            // Revoke during the next batch when even a fully spilled source
            // cannot account for the live disk usage. Keep the prior result
            // resident in the same pool, as during baseline verification.
            let mut buffer = [0; 4096];
            let interrupted = Batch {
                strategy: clinker_plan::config::ErrorStrategy::FailFast,
                steps: &selected.steps,
                inputs: &bound.inputs,
                vars: Default::default(),
                budget: &arb,
                root: root.path(),
                revoked: revoke.0.clone(),
                retain: false,
                atoms: host.budget.atoms.get(),
                limits: host.budget.limits,
                poll: &|| {
                    if arb.cumulative_spill_bytes()
                        > bound.input_bytes()
                            + capture.output.as_ref().unwrap().usage()?.spill_bytes
                    {
                        revoke.request();
                    }
                    bound.poll(&owner, capture.until)
                },
            }
            .run(&mut buffer, false, None);
            assert!(matches!(interrupted, Err(Error::Denied)));
        } else {
            revoke.request();
        }
        assert!(matches!(capture.check(&owner), Err(Error::Denied)));
        Ok((ids, used.written_bytes))
    })();
    assert_eq!(scratch, [0; 4096]);
    assert_eq!(arb.charged_bytes(), 0);
    assert_eq!(arb.cumulative_spill_bytes(), 0);
    assert!(root.path().read_dir().unwrap().next().is_none());
    result
}

// The resident cases sample the entire process. Keep other tests outside
// that measurement while preserving the real memory backstop.
#[test]
fn interleaved_groups_keep_ties_and_trigger_identity_under_spill() {
    crate::test_support::run_isolated(
        "preview::multi::run::partition_tests::interleaved_groups_keep_ties_and_trigger_identity_under_spill",
        interleaved_probe,
    );
}

fn interleaved_probe() {
    let (resident, written) = run(512 << 20, 64, 1 << 20, PLAN).unwrap();
    let expected = (1..=64)
        .flat_map(|i| [i + 128, i + 192, i, i + 64, i, i + 64])
        .collect::<Vec<_>>();
    assert_eq!(resident, expected);
    assert_eq!(written, 0);
    let (spilled, written) = run(288 << 10, 64, 1 << 20, PLAN).unwrap();
    assert_eq!(spilled, resident);
    assert!(written > 0);
    assert!(matches!(run(288 << 10, 64, 1, PLAN), Err(Error::Budget)));
    assert!(matches!(
        run(288 << 10, 1, 1 << 20, PLAN),
        Err(Error::Budget)
    ));
}

#[test]
fn unbudgeted_expressions_do_not_enter_group_collection() {
    let dynamic = PLAN.replace("total >= 500", "total + 0 >= 500");
    assert!(matches!(
        run(512 << 20, 64, 1 << 20, &dynamic),
        Err(Error::Unsupported)
    ));
}

#[test]
fn conflict_after_earlier_groups_discards_the_entire_batch() {
    let conflict = PLAN.replace(
        "  - type: sink",
        r#"        - name: again
          when: "id == 1"
          mutate:
            set: {state: "'duplicate'"}
  - type: sink"#,
    );
    assert!(matches!(
        run(288 << 10, 64, 1 << 20, &conflict),
        Err(Error::Execution)
    ));
}

#[test]
#[ignore = "run alone for capture timing and peak ledger measurements"]
fn partition_pressure_profile() {
    let count = 4096;
    for shape in ["single", "balanced", "skewed", "unique"] {
        let (ids, written) = exercise(512 << 20, 32 << 20, PLAN, count, |i| match shape {
            "single" => 0,
            "balanced" => i % 64,
            "skewed" if i % 8 != 0 => 0,
            _ => i + 1,
        })
        .unwrap();
        assert_eq!(ids.len(), count * 3 / 2);
        assert_eq!(written, 0);
    }
}

#[test]
fn evaluator_and_staged_literals_share_the_page_budget() {
    use crate::executor::reshape_dispatch::preview::Evaluator;
    use crate::pipeline::memory::ledger::Requester;

    let root = tempfile::tempdir().unwrap();
    let host = Preview::negotiate(
        VERSIONS,
        fixture_budget(256, 288 << 10, 1 << 20),
        root.path(),
        Cancel::default(),
    )
    .unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let arb = host.resources(&owner).unwrap().budget;
    arb.read_no_process_memory();
    let measure = |yaml: &str| {
        let program = host
            .compile(
                &parse_config(yaml).unwrap(),
                &CompileContext::new(root.path()),
                Default::default(),
            )
            .unwrap();
        let node = program
            .plan
            .dag()
            .graph
            .node_weights()
            .find(|n| n.name() == "review")
            .unwrap();
        let evaluator = Evaluator::bind(node, &arb).unwrap();
        let cache = arb.charged_bytes();
        let group = evaluator.workspace_bytes(4, 512).unwrap() as u64;
        assert!(matches!(
            evaluator.workspace_bytes(usize::MAX, 0),
            Err(Error::Budget)
        ));
        assert!(matches!(
            evaluator.workspace_bytes(1, usize::MAX),
            Err(Error::Budget)
        ));
        let request = Requester::governed;
        let pages = arb
            .reserve(arb.limit() - cache - group + 1, request())
            .unwrap();
        assert!(arb.reserve(group, request()).is_err());
        drop(pages);
        let active = arb.reserve(group, request()).unwrap();
        assert_eq!(arb.charged_bytes(), cache + group);
        drop(active);
        drop(evaluator);
        assert_eq!(arb.charged_bytes(), 0);
        (cache, group)
    };
    let (cache, group) = measure(PLAN);
    let (larger_cache, larger_group) = measure(&PLAN.replace("child", &"x".repeat(1029)));
    assert!(larger_cache >= cache + 1024);
    assert!(larger_group >= group + 4 * 1024);
}
mod cull;

#[test]
fn many_spilled_groups_share_one_file_across_consumer_boundaries() {
    // Eight interleaved rows per key force growth past both compact pages.
    let (ids, written) = exercise(2304 << 10, 8 << 20, PLAN, 4096, |i| i % 512).unwrap();
    assert_eq!(ids.len(), 6144);
    assert!(written > 0);
}

mod profile;

#[cfg(feature = "bench-alloc")]
mod allocations;
