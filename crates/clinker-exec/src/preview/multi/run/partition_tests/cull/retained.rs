//! Same source revisions across independently compiled, immutable plans.
use super::*;
use serde_json::Value as Json;

fn selection_rows(selection: &MultiSelection<'_>, source: &AuthoredNodeAddress) -> Vec<Record> {
    [(7, 499), (8, 499), (7, 500)]
        .into_iter()
        .map(|(id, total)| {
            let mut row = selection.empty_row(source).unwrap();
            row.set("id", Value::Integer(id));
            row.set("total", Value::Integer(total));
            row.set("state", Value::from("pending"));
            row
        })
        .collect()
}

fn page(
    capture: &MultiCapture<'_>,
    owner: &Access<'_>,
    terminal: usize,
    grants: &[Grant<'_>],
) -> Vec<Json> {
    let mut output = [0; 8192];
    let result = capture
        .inspect(
            owner,
            Display {
                terminal,
                grants,
                limit: n(10),
            },
            &mut output,
        )
        .unwrap();
    assert_eq!(result.end, End::Complete);
    let events = std::str::from_utf8(result.json)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(events.len() as u64, result.events);
    events
}

fn cell<'a>(event: &'a Json, name: &str) -> Option<&'a Json> {
    event["cells"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
}

#[test]
fn retained_edit_moves_the_group_without_changing_the_original_or_leaking_grants() {
    crate::test_support::run_isolated(
        "preview::multi::run::partition_tests::cull::retained::retained_edit_moves_the_group_without_changing_the_original_or_leaking_grants",
        retained_probe,
    );
}

fn retained_probe() {
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let revoke = Cancel::default();
    let host = Preview::negotiate(
        VERSIONS,
        fixture_budget(3, 512 << 20, 1 << 20),
        root.path(),
        revoke.clone(),
    )
    .unwrap();
    let owner = access(&cancel);
    let source = AuthoredNodeAddress::new(&[], "orders");
    let target = AuthoredNodeAddress::new(&[], "route_groups");
    let yaml = format!(
        "{}{}",
        PLAN.split_once("  - type: sink").unwrap().0,
        CULL.replace("count(*) > 5", "count(*) > 2")
    );
    let compile = |text: &str| {
        host.compile(
            &parse_config(text).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap()
    };
    let first = compile(&yaml);
    let second = compile(&yaml.replace("total >= 500", "total > 500"));
    let original = host.partition_inputs(&first, &target).unwrap();
    let edited = host.partition_inputs(&second, &target).unwrap();
    assert_eq!(original.sources().collect::<Vec<_>>(), [&source]);
    let input = selection_rows(&original, &source);
    let draft = selection_rows(&edited, &source);
    let mut scratch = [0; 4096];
    let grants = [(&source, [1; 32])];
    let files = [Snapshot {
        source: &source,
        revision: [1; 32],
        rows: &input,
        completion: Ok(()),
    }];
    let set = original
        .bind(&grants, &files, &cancel, &mut scratch)
        .unwrap();
    let upstream = host
        .partition_inputs(&first, &AuthoredNodeAddress::new(&[], "review"))
        .unwrap();
    let upstream_set = upstream
        .bind(&grants, &files, &cancel, &mut scratch)
        .unwrap();
    let mut paused = upstream_set.capture(&owner, &mut scratch).unwrap();
    let mut baseline = paused
        .capture_downstream(&owner, &set, &mut scratch)
        .unwrap();
    assert_eq!(paused.until, baseline.until);
    let terminals = [Some("main"), Some("manual_review")];
    assert_eq!(baseline.terminals(&owner).unwrap(), terminals);
    let fields = [
        "state",
        "$meta.synthetic",
        "$meta.synthesized_by",
        "$meta.mutated_by",
        "$source.file",
    ]
    .map(|field| Grant { terminal: 1, field });
    let removed = page(&baseline, &owner, 1, &fields);
    assert_eq!(removed.len(), 3);
    for (event, state) in removed.iter().zip(["reviewed", "child", "pending"]) {
        assert_eq!(cell(event, "state").unwrap()["value"], state);
        assert_eq!(
            cell(event, "$meta.synthetic").unwrap()["value"],
            state == "child"
        );
        assert_eq!(
            cell(event, "$meta.synthesized_by").unwrap()["value"],
            if state == "child" { "review:high" } else { "" }
        );
        assert_eq!(
            cell(event, "$meta.mutated_by").unwrap()["value"],
            if state == "reviewed" {
                "review:high"
            } else {
                ""
            }
        );
        assert!(cell(event, "$source.file").is_none());
        assert!(event.get("input").is_none() && event.get("parent").is_none());
    }
    let kept = page(&baseline, &owner, 0, &fields);
    assert_eq!(kept.len(), 1);
    assert_eq!(cell(&kept[0], "state").unwrap()["status"], "redacted");
    assert!(!kept[0].to_string().contains("$meta."));
    let limited = page(&baseline, &owner, 1, &fields[..2]);
    assert!(cell(&limited[1], "$meta.synthetic").is_some());
    assert!(cell(&limited[1], "$meta.synthesized_by").is_none());
    assert!(!limited[1].to_string().contains("review:high"));

    let mut changed = selection_rows(&edited, &source);
    changed[2].set("total", Value::Integer(501));
    let altered = [Snapshot {
        source: &source,
        revision: [1; 32],
        rows: &changed,
        completion: Ok(()),
    }];
    let invalid = edited
        .bind(&grants, &altered, &cancel, &mut scratch)
        .unwrap();
    assert!(matches!(
        baseline.replay(&owner, &invalid, &mut scratch),
        Err(Error::Incompatible)
    ));
    let mut replacement = [Snapshot {
        source: &source,
        revision: [1; 32],
        rows: &draft,
        completion: Err(ReadFailure::Incomplete),
    }];
    assert!(matches!(
        edited.bind(&grants, &replacement, &cancel, &mut scratch),
        Err(Error::Incomplete)
    ));
    assert!(matches!(
        edited.bind(&[], &replacement, &cancel, &mut scratch),
        Err(Error::Denied)
    ));
    replacement[0].completion = Ok(());
    let draft_set = edited
        .bind(&grants, &replacement, &cancel, &mut scratch)
        .unwrap();
    let replay = baseline.replay(&owner, &draft_set, &mut scratch).unwrap();
    assert_eq!(paused.until, replay.until);
    // Advance only the test pause to its deadline without sleeping.
    paused.until = Instant::now();
    assert!(matches!(paused.summary(&owner), Err(Error::Expired)));
    let mut seen = [true; 2];
    assert!(matches!(
        paused.observed_terminals(&owner, &source, NonZeroU64::MIN, &mut seen),
        Err(Error::Expired)
    ));
    assert_eq!(seen, [false; 2]);
    scratch.fill(1);
    assert!(matches!(
        paused.capture_downstream(&owner, &set, &mut scratch),
        Err(Error::Expired)
    ));
    assert_eq!(scratch, [0; 4096]);
    assert_eq!(replay.terminals(&owner).unwrap(), terminals);
    assert!(page(&replay, &owner, 1, &fields).is_empty());
    let after = page(
        &replay,
        &owner,
        0,
        &[Grant {
            terminal: 0,
            field: "state",
        }],
    );
    assert_eq!(after.len(), 3);
    assert!(
        after
            .iter()
            .all(|e| cell(e, "state").unwrap()["value"] == "pending"
                && !e.to_string().contains("$meta."))
    );
    assert_eq!(page(&baseline, &owner, 1, &fields), removed);
    baseline.release();
    assert!(matches!(
        baseline.verify(&owner, &mut scratch),
        Err(Error::Released)
    ));
    replay.verify(&owner, &mut scratch).unwrap();
    // A refusal during verification must abandon only the attempted run.
    let pool = &replay.pool.budget;
    let charged = pool.charged_bytes();
    let disk = pool.cumulative_spill_bytes();
    pool.set_peak_rss_for_test(pool.limit() + 1);
    scratch.fill(1);
    assert!(matches!(
        replay.verify(&owner, &mut scratch),
        Err(Error::Budget)
    ));
    assert_eq!(scratch, [0; 4096]);
    // Try reverting the edit through the public replay path. The same
    // owner can still read the earlier result after both attempts fail.
    scratch.fill(1);
    assert!(matches!(
        replay.replay(&owner, &set, &mut scratch),
        Err(Error::Budget)
    ));
    assert_eq!(scratch, [0; 4096]);
    assert_eq!(pool.charged_bytes(), charged);
    assert_eq!(pool.cumulative_spill_bytes(), disk);
    assert_eq!(
        page(
            &replay,
            &owner,
            0,
            &[Grant {
                terminal: 0,
                field: "state"
            }]
        ),
        after
    );
    revoke.request();
    scratch.fill(1);
    assert!(matches!(
        replay.inspect(
            &owner,
            Display {
                terminal: 0,
                grants: &fields,
                limit: n(1)
            },
            &mut scratch
        ),
        Err(Error::Denied)
    ));
    assert_eq!(scratch, [0; 4096]);
}
