//! Run one shape per fresh process. Keep the process backstop enabled.
//! Only timed execution uses the shared pool. Report process peak as well,
//! including the caller-owned fixtures, plan compilation and validation.
use super::*;

const INPUTS: usize = 16_384;

// A different payload for each input makes a swapped or truncated child visible.
fn payload(i: usize) -> String {
    format!("{i:0512}")
}

fn shape_key(shape: &str, i: usize) -> usize {
    match shape {
        "single" => 0,
        "balanced" | "wide_balanced" => i % 64,
        "pairs" | "wide_pairs" => i % (INPUTS / 2),
        "skewed" if !i.is_multiple_of(8) => 0,
        "skewed" | "unique" => i + 1,
        "combine" => i % 256,
        _ => panic!("unknown shape"),
    }
}

fn records(
    shape: &str,
    selection: &MultiSelection<'_>,
    source: &AuthoredNodeAddress,
    count: usize,
) -> Vec<Record> {
    (0..count)
        .map(|i| {
            let mut row = selection.empty_row(source).unwrap();
            let key = shape_key(shape, i) as i64;
            if shape == "combine" {
                row.set("n", Value::Integer(key));
            } else {
                row.set("id", Value::Integer(key));
                row.set(
                    "total",
                    Value::Integer(if i < count / 2 { 500 } else { 499 }),
                );
                row.set("state", Value::from("pending"));
                if shape.starts_with("wide_") {
                    row.set("payload", Value::from(payload(i)));
                }
            }
            row
        })
        .collect()
}

// Walk the fixture in first-seen group order without allocating another
// copy of the groups in the process whose peak RSS we are measuring.
fn grouped_events(shape: &str, count: usize) -> impl Iterator<Item = (usize, u64, &'static str)> {
    let mut parent = count as u64;
    (0..count)
        .filter(move |&i| match shape {
            "single" => i == 0,
            "balanced" | "wide_balanced" => i < 64,
            "pairs" | "wide_pairs" => i < count / 2,
            "skewed" => i == 1 || i.is_multiple_of(8),
            "unique" => true,
            _ => false,
        })
        .flat_map(move |first| {
            let step = match shape {
                "single" => 1,
                "balanced" | "wide_balanced" => 64,
                "pairs" | "wide_pairs" => count / 2,
                "skewed" if first == 1 => 1,
                _ => count,
            };
            let members = (first..count)
                .step_by(step)
                .filter(move |i| shape != "skewed" || first != 1 || !i.is_multiple_of(8));
            let high = members.clone().take_while(move |&i| i < count / 2);
            let low = members.skip_while(move |&i| i < count / 2);
            // Reshape emits low totals, reviewed originals, then children.
            // Cull sorts descending, preserving ties and immediate parent IDs.
            let pending = parent;
            let reviewed = pending + low.clone().count() as u64;
            let child = reviewed + high.clone().count() as u64;
            parent = child + (child - reviewed);
            let originals = high
                .clone()
                .zip(reviewed..)
                .map(|(i, p)| (i, p, "reviewed"));
            let children = high.zip(child..).map(|(i, p)| (i, p, "child"));
            let unchanged = low.zip(pending..).map(|(i, p)| (i, p, "pending"));
            originals.chain(children).chain(unchanged)
        })
}

// Returns and orders reuse the same ordinals. Check both source slots and
// the exact match before the following transform hides the lookup edge.
fn validate_join(
    capture: &MultiCapture<'_>,
    owner: &Access<'_>,
    count: usize,
) -> Result<(), Error> {
    let _walk = capture.pool.enter();
    let mut seen = 0;
    capture.check(owner)?.visit(|frame| {
        let (pos, transcript::View::Row(driver, row)) = transcript::decode(frame).unwrap() else {
            panic!("expected a joined row");
        };
        let lookup = row.lookup.expect("every fixture key has an order");
        let key = seen % 256;
        let (name, index) = if seen < count - 256 {
            ("returns", seen)
        } else {
            ("orders", seen - (count - 256))
        };
        let source = |slot: u32| capture.bound.inputs[slot as usize].source.node_name();
        assert_eq!(source(driver.source), name);
        assert_eq!(driver.ordinal, index as u64 + 1);
        assert_eq!(source(lookup.source), "orders");
        assert_eq!(lookup.ordinal, key as u64 + 1);
        assert_eq!(pos.sequence, (2 * count + seen) as u64);
        assert_eq!(pos.parent, Some((count + seen) as u64));
        seen += 1;
        Ok(())
    })?;
    assert_eq!(seen, count);
    Ok(())
}

fn validate(
    capture: &MultiCapture<'_>,
    owner: &Access<'_>,
    shape: &str,
    count: usize,
    edit: bool,
) -> Result<blake3::Hash, Error> {
    let _walk = capture.pool.enter();
    let output = capture.check(owner)?;
    let mut expected = grouped_events(shape, count);
    let mut seen = 0;
    let mut widths = (usize::MAX, 0);
    let mut digest = blake3::Hasher::new();
    output.visit(|frame| {
        widths.0 = widths.0.min(frame.len());
        widths.1 = widths.1.max(frame.len());
        digest.update(frame);
        let (pos, transcript::View::Row(origin, row)) = transcript::decode(frame).unwrap() else {
            panic!()
        };
        assert!(pos.parent.is_some());
        let i = origin.ordinal as usize - 1;
        if shape == "combine" {
            assert_eq!(pos.sequence, (3 * count + seen) as u64);
            assert_eq!(pos.parent, Some((2 * count + seen) as u64));
            let name = if seen < count - 256 {
                "returns"
            } else {
                "orders"
            };
            assert_eq!(
                capture.bound.inputs[origin.source as usize]
                    .source
                    .node_name(),
                name
            );
            let mut total = row.fields.clone().find(|f| f.name == "checked").unwrap();
            let expected = 2 * (i % 256) as i64 + if edit { 2 } else { 1 };
            assert!(total.atoms.next() == Some(transcript::Atom::Integer(expected)));
            assert_eq!(
                i,
                if seen < count - 256 {
                    seen
                } else {
                    seen - (count - 256)
                }
            );
        } else {
            let (input, parent, state) = expected.next().expect("unexpected extra Cull output");
            assert_eq!(i, input);
            assert_eq!(pos.sequence, (count + count * 3 / 2 + seen) as u64);
            assert_eq!(pos.parent, Some(parent));
            let mut status = row.fields.clone().find(|f| f.name == "state").unwrap();
            assert!(status.atoms.next() == Some(transcript::Atom::String(state)));
            let mut total = row.fields.clone().find(|f| f.name == "total").unwrap();
            let value = if input < count / 2 { 500 } else { 499 };
            assert!(total.atoms.next() == Some(transcript::Atom::Integer(value)));
            let mut id = row.fields.clone().find(|f| f.name == "id").unwrap();
            assert!(id.atoms.next() == Some(transcript::Atom::Integer(shape_key(shape, i) as i64)));
            if shape.starts_with("wide_") {
                let mut field = row.fields.clone().find(|f| f.name == "payload").unwrap();
                let expected = payload(input);
                assert!(field.atoms.next() == Some(transcript::Atom::String(&expected)));
            }
            assert_eq!(pos.port, u32::from(edit));
        }
        seen += 1;
        Ok(())
    })?;
    assert_eq!(
        seen,
        if shape == "combine" {
            count
        } else {
            count * 3 / 2
        }
    );
    assert!(expected.next().is_none());
    if edit {
        eprintln!("min_frame={} max_frame={}", widths.0, widths.1);
    }
    Ok(digest.finalize())
}

#[test]
#[ignore = "run each shape alone in a fresh process for timing and memory"]
fn retained_replay_profile() {
    let shape = std::env::var("CLINKER_PROFILE_SHAPE").unwrap_or_else(|_| "balanced".into());
    let mib = std::env::var("CLINKER_PROFILE_MIB").map_or(512, |s| s.parse::<u64>().unwrap());
    assert!((1..=512).contains(&mib));
    let held = std::env::var("CLINKER_PROFILE_HELD_MIB").map_or(0, |s| s.parse::<u64>().unwrap());
    let expected = if std::env::var("CLINKER_PROFILE_EXPECT_BUDGET").as_deref() == Ok("1") {
        Outcome::Refusal
    } else {
        Outcome::Complete
    };
    exercise_profile(shape, INPUTS, mib, held, expected);
}

#[test]
fn refused_join_edit_preserves_both_retained_outputs() {
    crate::test_support::run_isolated(
        "preview::multi::run::partition_tests::profile::refused_join_edit_preserves_both_retained_outputs",
        || exercise_profile("combine".into(), 1024, 128, 0, Outcome::Recover),
    );
}

enum Outcome {
    Complete,
    Refusal,
    Recover,
}

fn exercise_profile(shape: String, count: usize, mib: u64, held: u64, expected: Outcome) {
    let grouped = shape != "combine";
    let root = tempfile::tempdir().unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    // In the recovery test one byte cannot hold a spilled frame. Both
    // captures must therefore survive an unsatisfied request in memory.
    let quota = if matches!(expected, Outcome::Recover) {
        1
    } else {
        256 << 20
    };
    let mut budget = fixture_budget(count, mib << 20, quota);
    let wide = shape.starts_with("wide_");
    if wide {
        // The source, Reshape and Cull encode four frames per logical input.
        // Bound the wide transcript separately from the shared memory limit.
        budget.limits.bytes = n(count as u64 * 4096);
    }
    budget.limits.sources = n(2);
    budget.limits.scan = n(count as u64 + 2);
    budget.limits.rows = n(count as u64 * 5);
    budget.lifetime = Duration::from_secs(120);
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default()).unwrap();
    let (yaml, edited, first, last) = if grouped {
        let yaml = format!(
            "{}{}",
            PLAN.split_once("  - type: sink").unwrap().0,
            cull::CULL.replace("count(*) > 5", "count(*) > 100000")
        );
        let yaml = if wide {
            yaml.replace(
                "  - type: reshape",
                "        - {name: payload, type: string}\n  - type: reshape",
            )
        } else {
            yaml
        };
        let edited = yaml.replace("count(*) > 100000", "count(*) > 0");
        (yaml, edited, "review", "route_groups")
    } else {
        let yaml=super::super::pressure::PLAN.replace("  - type: sink", "  - type: transform\n    name: adjusted\n    input: joined\n    config: {cxl: 'emit checked = total + 1'}\n  - type: sink").replace("name: out\n    input: joined","name: out\n    input: adjusted");
        let edited = yaml.replace("total + 1", "total + 2");
        (yaml, edited, "joined", "adjusted")
    };
    let compile = |text: &str| {
        host.compile(
            &parse_config(text).unwrap(),
            &CompileContext::new(root.path()),
            Default::default(),
        )
        .unwrap()
    };
    let initial = compile(&yaml);
    let revised = compile(&edited);
    let select = |program, name: &str| {
        let target = AuthoredNodeAddress::new(&[], name);
        if grouped {
            host.partition_inputs(program, &target)
        } else {
            host.multi_inputs(program, &target)
        }
    };
    let upstream = select(&initial, first).unwrap();
    let saved = select(&initial, last).unwrap();
    let draft = select(&revised, last).unwrap();
    let orders = AuthoredNodeAddress::new(&[], "orders");
    let returns = AuthoredNodeAddress::new(&[], "returns");
    let mut sources = vec![(&orders, count)];
    if !grouped {
        sources = vec![(&orders, 256), (&returns, count - 256)];
    }
    let grants = sources
        .iter()
        .map(|&(s, _)| (s, [1; 32]))
        .collect::<Vec<_>>();
    let fixture = |selection: &MultiSelection<'_>| {
        sources
            .iter()
            .map(|&(s, len)| records(&shape, selection, s, len))
            .collect::<Vec<_>>()
    };
    let original = fixture(&saved);
    let modified = fixture(&draft);
    let snapshot = |s, rows| Snapshot {
        source: s,
        revision: [1; 32],
        rows,
        completion: Ok(()),
    };
    let frozen = sources
        .iter()
        .zip(&original)
        .map(|(&(s, _), rows)| snapshot(s, rows))
        .collect::<Vec<_>>();
    let edited = sources
        .iter()
        .zip(&modified)
        .map(|(&(s, _), rows)| snapshot(s, rows))
        .collect::<Vec<_>>();
    let mut scratch = [0; 8192];
    let start = upstream
        .bind(&grants, &frozen, &cancel, &mut scratch)
        .unwrap();
    let original = saved.bind(&grants, &frozen, &cancel, &mut scratch).unwrap();
    let changed = draft.bind(&grants, &edited, &cancel, &mut scratch).unwrap();
    let pool = host.resources(&owner).unwrap().budget;
    // The two caller-owned snapshots contribute to RSS before any page can
    // spill. Model a competing reservation separately from a smaller process
    // limit, preserving the process backstop and the original spill quota.
    assert!(held < mib);
    let result = (|| {
        use crate::pipeline::memory::ledger::Requester;
        let _held = if held == 0 {
            None
        } else {
            Some(
                pool.reserve(held << 20, Requester::governed())
                    .map_err(|_| Error::Budget)?,
            )
        };
        let t = Instant::now();
        let paused = start.capture_with_budget(&owner, &mut scratch, t, pool.clone())?;
        let capture = t.elapsed();
        let t = Instant::now();
        let baseline = paused.capture_downstream(&owner, &original, &mut scratch)?;
        let downstream = t.elapsed();
        if matches!(expected, Outcome::Recover) {
            let saved = validate(&baseline, &owner, &shape, count, false)?;
            validate_join(&paused, &owner, count)?;
            let live = pool.charged_bytes();
            let competing = pool
                .reserve_if_free(pool.limit() - live, Requester::governed())
                .unwrap();
            scratch.fill(1);
            assert!(matches!(
                baseline.replay(&owner, &changed, &mut scratch),
                Err(Error::Budget)
            ));
            assert_eq!(scratch, [0; 8192]);
            drop(competing);
            assert_eq!(pool.charged_bytes(), live);
            assert_eq!(
                baseline
                    .storage_report(&owner)
                    .expect("retained storage")
                    .live_spill_bytes,
                0
            );
            validate_join(&paused, &owner, count).expect("paused join after refusal");
            assert_eq!(
                validate(&baseline, &owner, &shape, count, false)
                    .expect("saved output after refusal"),
                saved
            );
            // A fresh attempt on these same captures must now succeed.
        }
        let t = Instant::now();
        let replay = baseline.replay(&owner, &changed, &mut scratch);
        if matches!(expected, Outcome::Recover) {
            assert!(
                replay.is_ok(),
                "retry after releasing competing reservation failed"
            );
        }
        let replay = replay?;
        let replay_time = t.elapsed();
        let usage = replay.storage_report(&owner)?;
        if !grouped {
            validate_join(&paused, &owner, count)?;
        }
        let a = validate(&baseline, &owner, &shape, count, false)?;
        let b = validate(&replay, &owner, &shape, count, true)?;
        assert_ne!(a, b);
        assert_eq!(a, validate(&baseline, &owner, &shape, count, false)?);
        eprintln!(
            "shape={shape} rows={count} limit_mib={mib} capture_us={} downstream_us={} replay_us={} retained={} written={} before={a} after={b}",
            capture.as_micros(),
            downstream.as_micros(),
            replay_time.as_micros(),
            usage.charged_bytes,
            usage.written_bytes
        );
        Ok::<(), Error>(())
    })();
    eprintln!(
        "held_mib={held} peak_charged={} peak_rss={:?} result={result:?}",
        pool.peak_charged_bytes(),
        pool.peak_rss()
    );
    assert_eq!(scratch, [0; 8192]);
    assert_eq!(pool.charged_bytes(), 0);
    assert_eq!(pool.cumulative_spill_bytes(), 0);
    assert!(root.path().read_dir().unwrap().next().is_none());
    if matches!(expected, Outcome::Refusal) {
        assert!(matches!(result, Err(Error::Budget)));
    } else {
        result.unwrap();
    }
}
