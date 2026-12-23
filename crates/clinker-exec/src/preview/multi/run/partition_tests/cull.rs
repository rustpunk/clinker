//! Reshape emits two triggers for even keys and one for odd keys. Cull
//! observes all resulting originals and children before ordering either port.
use super::*;

pub(super) const CULL: &str = r#"  - type: cull
    name: route_groups
    input: review
    config:
      partition_by: [id]
      order_by: [{field: total, order: desc}]
      removed_to: manual_review
      rules:
        - name: large
          drop_group_when: "count(*) > 5"
  - type: sink
    name: audit
    input: route_groups.manual_review
    config: {name: audit, type: csv, path: never-audit.csv}
  - type: sink
    name: out
    input: route_groups
    config: {name: out, type: csv, path: never-write.csv}
"#;

type Event = (u32, u64, u64, String);

fn capture(limit: u64, predicate: &str) -> Result<(Vec<Event>, u64), Error> {
    run_target(limit, predicate, None)
}

fn run_target(
    limit: u64,
    predicate: &str,
    downstream: Option<&str>,
) -> Result<(Vec<Event>, u64), Error> {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let mut budget = fixture_budget(256, limit, 2 << 20);
    // Source, Reshape, Cull and at most one full port of projections.
    budget.limits.rows = n(256 + 352 * if downstream.is_some() { 3 } else { 2 });
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default())?;
    let yaml = format!(
        "{}{}",
        PLAN.split_once("  - type: sink").unwrap().0,
        CULL.replace("count(*) > 5", predicate)
    );
    let yaml = if let Some(port) = downstream {
        let input = if port == "main" {
            "route_groups"
        } else {
            "route_groups.manual_review"
        };
        let project = format!(
            r#"  - type: transform
    name: projected
    input: {input}
    config: {{cxl: 'emit state = state'}}
  - type: sink"#
        );
        yaml.replace(&format!("    input: {input}\n"), "    input: projected\n")
            .replacen("  - type: sink", &project, 1)
    } else {
        yaml
    };
    let program = host
        .compile(
            &parse_config(&yaml).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap();
    let source = AuthoredNodeAddress::new(&[], "orders");
    let target = AuthoredNodeAddress::new(
        &[],
        if downstream.is_some() {
            "projected"
        } else {
            "route_groups"
        },
    );
    assert!(matches!(
        host.multi_inputs(&program, &target),
        Err(Error::Unsupported)
    ));
    let selected = host.partition_inputs(&program, &target)?;
    if let Some(port) = downstream {
        assert_eq!(selected.terminals, [None]);
        let last = selected.arms().last().unwrap();
        assert_eq!(last.producer, "route_groups");
        assert_eq!(last.port.unwrap_or("main"), port);
    } else {
        assert_eq!(selected.terminals, [Some("main"), Some("manual_review")]);
    }
    let rows = (0..256)
        .map(|i| {
            let mut row = selected.empty_row(&source).unwrap();
            row.set("id", Value::Integer(i % 64));
            row.set(
                "total",
                Value::Integer(if i < 64 || (i < 128 && i % 2 == 0) {
                    500
                } else {
                    499
                }),
            );
            row.set("state", Value::from("pending"));
            row
        })
        .collect::<Vec<_>>();
    let files = [Snapshot {
        source: &source,
        revision: [1; 32],
        rows: &rows,
        completion: Ok(()),
    }];
    let mut scratch = [0; 4096];
    let bound = selected.bind(&[(&source, [1; 32])], &files, &cancel, &mut scratch)?;
    let owner = access(&cancel);
    let arb = host.resources(&owner)?.budget;
    if limit < 512 << 20 {
        arb.read_no_process_memory();
    }
    let result = (|| {
        let capture =
            bound.capture_with_budget(&owner, &mut scratch, Instant::now(), arb.clone())?;
        capture.verify(&owner, &mut scratch)?;
        if downstream.is_none() {
            let grants = [0, 1].map(|terminal| Grant {
                terminal,
                field: "$meta.synthetic",
            });
            let mut total = 0;
            let mut display_bytes = [0; 4096];
            for terminal in 0..2 {
                let display = |nfields| Display {
                    terminal,
                    grants: &grants[..nfields],
                    limit: n(8),
                };
                let (_, denied) = capture.inspect_group_history(
                    &owner,
                    (&source, n(1)),
                    display(1),
                    &mut display_bytes,
                )?;
                assert_eq!(denied, None);
                let (page, links) = capture.inspect_group_history(
                    &owner,
                    (&source, n(1)),
                    display(2),
                    &mut display_bytes,
                )?;
                total += page.events;
                if page.events > 0 {
                    assert_eq!(links, Some([1, 2, 0, 0, 0, 0, 0, 0]));
                }
            }
            assert_eq!(total, 2);
        }
        let written = capture.storage_report(&owner)?.written_bytes;
        let _walk = capture.pool.enter();
        let mut events = vec![];
        capture.check(&owner)?.visit(|frame| {
            let (pos, transcript::View::Row(origin, row)) = transcript::decode(frame).unwrap()
            else {
                panic!()
            };
            assert_eq!(
                pos.sequence,
                256 + 352 + if downstream.is_some() { 352 } else { 0 } + events.len() as u64
            );
            let mut field = row.fields.clone().find(|f| f.name == "state").unwrap();
            let Some(transcript::Atom::String(state)) = field.atoms.next() else {
                panic!()
            };
            events.push((
                pos.port,
                origin.ordinal,
                pos.parent.unwrap(),
                state.to_owned(),
            ));
            Ok(())
        })?;
        Ok((events, written))
    })();
    assert_eq!(scratch, [0; 4096]);
    assert_eq!(arb.charged_bytes(), 0);
    assert_eq!(arb.cumulative_spill_bytes(), 0);
    assert!(root.path().read_dir().unwrap().next().is_none());
    result
}

#[test]
fn complete_groups_keep_trigger_and_original_parents_on_both_ports() {
    crate::test_support::run_isolated(
        "preview::multi::run::partition_tests::cull::complete_groups_keep_trigger_and_original_parents_on_both_ports",
        parents_probe,
    );
}

fn parents_probe() {
    let (events, written) = capture(512 << 20, "count(*) > 5").unwrap();
    assert_eq!(written, 0);
    let mut expected = vec![];
    let mut start = 256;
    for id in 0..64 {
        let removed = id % 2 == 0;
        let high = if removed { 2 } else { 1 };
        let low = 4 - high;
        for (offset, state) in [(low, "reviewed"), (4, "child"), (0, "pending")] {
            let range = if offset == 0 { high..4 } else { 0..high };
            for (index, i) in range.enumerate() {
                expected.push((
                    u32::from(removed),
                    1 + id + i * 64,
                    start + offset + index as u64,
                    state.to_owned(),
                ));
            }
        }
        start += 4 + high;
    }
    assert_eq!(events, expected);
    let (spilled, written) = capture(288 << 10, "count(*) > 5").unwrap();
    assert!(written > 0);
    assert_eq!(spilled, events);
}

#[test]
fn edited_threshold_moves_entire_groups_and_unqualified_accumulators_fail_closed() {
    crate::test_support::run_isolated(
        "preview::multi::run::partition_tests::cull::edited_threshold_moves_entire_groups_and_unqualified_accumulators_fail_closed",
        threshold_probe,
    );
}

fn threshold_probe() {
    let (kept, _) = capture(512 << 20, "count(*) > 6").unwrap();
    let (removed, _) = capture(512 << 20, "count(*) >= 5").unwrap();
    assert_eq!(kept.len(), 352);
    assert_eq!(removed.len(), 352);
    for ((port, id, parent, value), other) in kept.into_iter().zip(removed) {
        assert_eq!(port, 0);
        assert_eq!(other, (1, id, parent, value));
    }
    assert!(matches!(
        capture(512 << 20, "sum(total) > 5"),
        Err(Error::Unsupported)
    ));
}

#[test]
fn downstream_projection_reads_only_its_port_and_keeps_gaps() {
    crate::test_support::run_isolated(
        "preview::multi::run::partition_tests::cull::downstream_projection_reads_only_its_port_and_keeps_gaps",
        projection_probe,
    );
}

fn projection_probe() {
    let (all, _) = capture(512 << 20, "count(*) > 5").unwrap();
    for (port, name) in [(0, "main"), (1, "manual_review")] {
        let (projected, _) = run_target(288 << 10, "count(*) > 5", Some(name)).unwrap();
        let expected = all
            .iter()
            .enumerate()
            .filter(|(_, e)| e.0 == port)
            .map(|(i, e)| (0, e.1, 256 + 352 + i as u64, e.3.clone()))
            .collect::<Vec<_>>();
        assert_eq!(projected, expected);
    }
}
mod retained;
