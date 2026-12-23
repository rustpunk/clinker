//! A host consumer. Only the negotiated integration surface is in scope.
use super::*;

const VALUES: [i64; 3] = [2, 1, 0];

fn dispatch(selection: &Selection<'_>, owner: &Access<'_>) -> Capsule {
    let rows = VALUES.map(|value| {
        let mut row = selection.empty_row().unwrap();
        row.set("n", Value::Integer(value));
        row.set("$source.file", Value::string_unique("private-source.csv"));
        row.set_record_var("private", Value::string_unique("private-payload"))
            .unwrap();
        row
    });
    selection
        .capture(
            owner,
            Snapshot {
                source: &addr("orders"),
                revision: owner.revision,
                rows: &rows,
                completion: Ok(()),
            },
            &mut [0; 4096],
        )
        .unwrap()
}

fn observe(
    selection: &Selection<'_>,
    capsule: &mut Capsule,
    owner: &Access<'_>,
    ports: usize,
) -> Vec<String> {
    let mut read = [0; 4096];
    let mut output = [0; 4096];
    let info = selection.summary(capsule, owner).unwrap();
    let verified = selection
        .verify(capsule, owner, &mut read, &mut output)
        .unwrap();
    assert_eq!(info.storage.events, verified.events);
    assert_eq!(info.storage.frame_bytes, verified.frame_bytes);
    assert!(info.storage.peak_page_bytes <= budget().memory.get());
    (0..ports)
        .map(|terminal| {
            let display = Display {
                terminal,
                grants: &[Grant {
                    terminal,
                    field: "n",
                }],
                limit: n(20),
            };
            let page = selection
                .inspect(capsule, owner, display, &mut read, &mut output)
                .unwrap();
            assert_eq!(page.end, End::Complete);
            let text = std::str::from_utf8(page.json).unwrap();
            assert!(!text.contains("private-"));
            assert_eq!(text.lines().count() as u64, page.events);
            text.to_owned()
        })
        .collect()
}

fn qualify(base: &str, edit: &str, ports: usize) -> (Vec<String>, Vec<String>) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let base = program(&host, root, base).unwrap();
    let edit = program(&host, root, edit).unwrap();
    let before = select(&host, &base, Phase::Before).unwrap();
    let original = select(&host, &base, Phase::After).unwrap();
    let edited = select(&host, &edit, Phase::After).unwrap();
    let mut input = dispatch(&before, &owner);
    let ingress = observe(&before, &mut input, &owner, 1);
    assert_eq!(ingress, [rows(0, &VALUES)]);
    let mut captured = dispatch(&original, &owner);
    let baseline = observe(&original, &mut captured, &owner, ports);
    let mut fresh = dispatch(&edited, &owner);
    let expected = observe(&edited, &mut fresh, &owner, ports);
    assert_ne!(baseline, expected);
    for _ in 0..2 {
        let mut replay = original
            .replay(
                &mut captured,
                &owner,
                &edited,
                &mut [0; 4096],
                &mut [0; 4096],
            )
            .unwrap();
        assert_eq!(observe(&edited, &mut replay, &owner, ports), expected);
        assert_eq!(observe(&original, &mut captured, &owner, ports), baseline);
        replay.release();
        assert!(matches!(replay.sweep(), Err(Error::Released)));
    }
    assert_eq!(root.read_dir().unwrap().count(), 0);
    (baseline, expected)
}

fn rows(port: usize, values: &[i64]) -> String {
    values.iter().map(|n|format!(concat!(r#"{{"version":1,"terminal":{},"outcome":"row","cells":[{{"status":"value","name":"n","kind":"int","value":"{}"}}]}}"#,"\n"),port,n)).collect()
}

fn transform(expr: &str) -> String {
    YAML.replace(
        "pipeline: {name: demo}",
        "pipeline: {name: demo}\nerror_handling: {strategy: continue}",
    )
    .replace(
        "    config: {cxl: 'emit n = n + 1'}",
        &format!(
            "    config:\n      max_expansion: 2\n      cxl: |\n        {}",
            expr.replace('\n', "\n        ")
        ),
    )
}

#[test]
fn transform_preserves_input_identity_across_filters_rejects_and_expansion() {
    let base = transform("filter 1 / (n - 1) > 0\nemit n = n");
    let edit = transform("emit each item in [n, n + 10] {\n  emit n = item\n}");
    let (before, after) = qualify(&base, &edit, 1);
    assert_eq!(
        before,
        [
            r#"{"version":1,"terminal":0,"outcome":"row","input":"1","cells":[{"status":"value","name":"n","kind":"int","value":"2"}]}
{"version":1,"terminal":0,"outcome":"rejected","input":"2"}
{"version":1,"terminal":0,"outcome":"dropped","input":"3"}
"#
        ]
    );
    let expected: String = VALUES
        .iter()
        .enumerate()
        .map(|(i, v)| {
            rows(0, &[*v, *v + 10])
                .replace("\"cells\"", &format!("\"input\":\"{}\",\"cells\"", i + 1))
        })
        .collect();
    assert_eq!(after, [expected]);
}

fn route(mode: &str, condition: &str) -> String {
    YAML.replace("type: transform","type: route").replace("    config: {cxl: 'emit n = n + 1'}",&format!("    config:\n      mode: {mode}\n      conditions:\n        zeta: 'n > 0'\n        alpha: '{condition}'\n      default: remaining")).replace("input: total","input: total.remaining")
}

#[test]
fn ordered_route_ports_include_empty_branches_and_default() {
    for mode in ["exclusive", "inclusive"] {
        let (before, after) = qualify(&route(mode, "n > 1"), &route(mode, "n == 0"), 3);
        assert_eq!(
            before,
            [
                rows(0, &[2, 1]),
                rows(1, if mode == "inclusive" { &[2] } else { &[] }),
                rows(2, &[0])
            ]
        );
        assert_eq!(after, [rows(0, &[2, 1]), rows(1, &[0]), String::new()]);
    }
}

fn refused(yaml: &str, target: &str, reason: ReplayRequirement) {
    let root = tempfile::tempdir().unwrap();
    let host = Preview::negotiate(VERSIONS, budget(), root.path(), Cancel::default()).unwrap();
    let plan = program(&host, root.path(), yaml).unwrap();
    let result = host.select(
        &plan,
        addr("orders"),
        Selector {
            address: addr(target),
            port: None,
        },
        Phase::After,
    );
    match result {
        Err(Error::Requirement(actual)) => assert_eq!(actual, reason),
        Err(other) => panic!("unexpected refusal {other:?}"),
        Ok(_) => panic!("unexpected admission for {reason:?}"),
    }
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
}

#[test]
fn effects_and_unverified_methods_fail_closed_before_dispatch() {
    use ReplayRequirement::*;
    refused(YAML, "out", IsolatedOutput);
    refused(
        &transform("trace \"private-payload\"\nemit n = n"),
        "total",
        Effect,
    );
    refused(&transform("emit n = now"), "total", RunContext);
    refused(
        &transform("emit found = \"value\".starts_with(\"v\")"),
        "total",
        UnverifiedFunction,
    );
    let mutating = transform("emit $source.counter = n").replace(
        "max_expansion: 2",
        "declares: [{ name: counter, scope: source, type: int, default: 0 }]",
    );
    refused(&mutating, "total", Effect);
    let remote=YAML.replace("type: csv, path: missing.csv","type: json, transport: {kind: rest, url: 'https://example.invalid/orders', max_pages: 1}, options: {record_path: records}");
    refused(&remote, "orders", ExternalRead);
}

#[test]
fn state_and_multiple_arms_require_stronger_evidence() {
    refused(
        &transform("distinct by n\nemit n = n"),
        "total",
        ReplayRequirement::FullInput,
    );
    let merge=YAML.replace("  - type: transform\n    name: total\n    input: orders\n    config: {cxl: 'emit n = n + 1'}", r#"  - type: source
    name: second
    config: {name: second, type: csv, path: second.csv, schema: [{name: n, type: int}]}
  - type: merge
    name: total
    inputs: [orders, second]
    config: {}"#);
    refused(&merge, "total", ReplayRequirement::AllArms);
}

#[test]
fn incompatible_schema_variable_revision_and_target_cannot_reuse_capsule() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let yaml = YAML
        .replace(
            "name: demo",
            "name: demo, vars: {fee: {type: int, default: 1}}",
        )
        .replace("n + 1", "n + $vars.fee");
    let base = program(&host, root, &yaml).unwrap();
    let original = select(&host, &base, Phase::After).unwrap();
    let mut capsule = dispatch(&original, &owner);
    for wrong in [
        yaml.replace("default: 1", "default: 2"),
        yaml.replace("type: int}]", "type: float}]"),
        yaml.replace("n + $vars.fee", "n - $vars.fee"),
    ] {
        let other = program(&host, root, &wrong).unwrap();
        let selected = select(&host, &other, Phase::After).unwrap();
        assert!(matches!(
            selected.verify(&mut capsule, &owner, &mut [0; 4096], &mut [0; 4096]),
            Err(Error::Incompatible)
        ));
    }
    let changed = Access {
        revision: [3; 32],
        ..owner
    };
    assert!(matches!(
        original.summary(&mut capsule, &changed),
        Err(Error::Incompatible)
    ));
    original
        .verify(&mut capsule, &owner, &mut [0; 4096], &mut [0; 4096])
        .unwrap();
}

#[test]
fn each_budget_stops_before_publishing_and_eof_requires_an_extra_read() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let (mut scan, mut bytes, mut disk) = (budget(), budget(), budget());
    scan.limits.scan = n(500);
    bytes.limits.bytes = n(128);
    disk.spill = N::MIN;
    for limits in [scan, bytes, disk] {
        let host = Preview::negotiate(VERSIONS, limits, root, Cancel::default()).unwrap();
        let plan = program(&host, root, YAML).unwrap();
        let selection = select(&host, &plan, Phase::After).unwrap();
        assert!(matches!(
            capture(&selection, &owner, 500, Ok(())),
            Err(Error::Budget)
        ));
        assert_eq!(root.read_dir().unwrap().count(), 0);
    }
}

#[test]
fn negotiated_capabilities_are_closed_and_never_include_publication() {
    // A new enum variant requires a deliberate policy decision here.
    for capability in CAPABILITIES {
        match capability {
            Capability::Before
            | Capability::After
            | Capability::SingleVirtualSource
            | Capability::RowTransform
            | Capability::RowRoute
            | Capability::InspectInput
            | Capability::Baseline
            | Capability::Edit => {}
        }
    }
    assert_eq!(CAPABILITIES.len(), 8);
    use BatchCapability::*;
    let supported = [
        VirtualInputs,
        ConcatMerge,
        BinaryHashCombine,
        ScopedCalls,
        CompletePartition,
        Outcomes,
        RetainedIngress,
        Replay,
        Downstream,
        CompletionSummary,
        DriverDestinations,
        JoinStops,
        FilteredJoinPairs,
        RetainedJoinMisses,
    ];
    assert_eq!(BATCH_CAPABILITIES.len(), supported.len());
    assert!(supported.iter().all(|op| BATCH_CAPABILITIES.contains(op)));
    let unknown = YAML.replace("type: transform", "type: unknown_effect");
    assert!(parse_config(&unknown).is_err());
}

#[test]
fn late_operator_failure_never_relabels_a_prefix_as_a_capture() {
    let root = tempfile::tempdir().unwrap();
    let host = Preview::negotiate(VERSIONS, budget(), root.path(), Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let base = program(
        &host,
        root.path(),
        &route("inclusive", "n > 0")
            .replace("nodes:", "error_handling: {strategy: fail_fast}\nnodes:"),
    )
    .unwrap();
    let changed = program(
        &host,
        root.path(),
        &route("inclusive", "1 / (n - 1) > 0")
            .replace("nodes:", "error_handling: {strategy: fail_fast}\nnodes:"),
    )
    .unwrap();
    let first = select(&host, &base, Phase::After).unwrap();
    let edited = select(&host, &changed, Phase::After).unwrap();
    let mut captured = dispatch(&first, &owner);
    let baseline = observe(&first, &mut captured, &owner, 3);
    let mut read = [7; 4096];
    let mut write = [8; 4096];
    assert!(matches!(
        first.replay(&mut captured, &owner, &edited, &mut read, &mut write),
        Err(Error::Execution)
    ));
    assert_eq!(read, [0; 4096]);
    assert_eq!(write, [0; 4096]);
    assert_eq!(observe(&first, &mut captured, &owner, 3), baseline);
}

#[test]
fn formatted_order_identifiers_survive_capture_and_edited_replay() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let yaml = transform(r#"emit n = "ORD-" + n.to_string().pad_left(3, "0")"#);
    let base = program(&host, root, &yaml).unwrap();
    let edit = program(&host, root, &yaml.replace("pad_left(3", "pad_left(4")).unwrap();
    let first = select(&host, &base, Phase::After).unwrap();
    let second = select(&host, &edit, Phase::After).unwrap();
    let mut captured = dispatch(&first, &owner);
    let mut result = first
        .replay(
            &mut captured,
            &owner,
            &second,
            &mut [0; 4096],
            &mut [0; 4096],
        )
        .unwrap();
    let original = observe(&first, &mut captured, &owner, 1);
    let edited = observe(&second, &mut result, &owner, 1);
    assert!(original[0].contains("ORD-002"));
    assert!(edited[0].contains("ORD-0002"));
    assert_eq!(
        edited,
        observe(&second, &mut dispatch(&second, &owner), &owner, 1)
    );
}

#[test]
fn follow_one_input_across_a_transform_and_a_route_without_disclosing_other_origins() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    // All three inputs have identical values once they reach the route.
    let yaml = route("inclusive", "n == 1").replace("    input: orders", "    input: same")
        .replace("  - type: route", "  - type: transform\n    name: same\n    input: orders\n    config: {cxl: 'emit n = n - n + 1'}\n  - type: route");
    let plan = program(&host, root, &yaml).unwrap();
    for phase in [Phase::Before, Phase::After] {
        let selection = select(&host, &plan, phase).unwrap();
        let mut capsule = dispatch(&selection, &owner);
        let mut read = [9; 4096];
        let mut output = [9; 4096];
        let request = |terminal| InputDisplay {
            input: n(3),
            display: Display {
                terminal,
                grants: &[],
                limit: n(1),
            },
        };
        for terminal in 0..if phase == Phase::Before { 1 } else { 3 } {
            let page = selection
                .inspect_input(
                    &mut capsule,
                    &owner,
                    request(terminal),
                    &mut read,
                    &mut output,
                )
                .unwrap();
            assert_eq!(page.end, End::Complete);
            assert_eq!(page.events, u64::from(terminal != 2));
            assert_eq!(page.restricted, terminal != 2);
            let text = std::str::from_utf8(page.json).unwrap();
            assert!(
                !text.contains("input") && !text.contains("private-") && !text.contains("value")
            );
            assert_eq!(text.contains("redacted"), terminal != 2);
        }
        let all = selection
            .inspect_with_origins(
                &mut capsule,
                &owner,
                Display {
                    limit: n(3),
                    ..request(0).display
                },
                &mut read,
                &mut output,
            )
            .unwrap();
        let text = std::str::from_utf8(all.json).unwrap();
        assert_eq!(all.events, 3);
        assert!(all.restricted);
        assert!(!text.contains("private-") && !text.contains("value"));
        for (i, line) in text.lines().enumerate() {
            assert!(line.contains(&format!(r#""input":"{}""#, i + 1)));
        }
        let limited = selection
            .inspect_with_origins(
                &mut capsule,
                &owner,
                request(0).display,
                &mut read,
                &mut output,
            )
            .unwrap();
        assert_eq!(limited.end, End::RowLimit);
        assert_eq!(limited.events, 1);
        for foreign in [
            Access {
                revision: [7; 32],
                ..access(&cancel)
            },
            Access {
                scope: Scope {
                    user: [7; 32],
                    ..owner.scope
                },
                ..access(&cancel)
            },
        ] {
            read.fill(9);
            output.fill(9);
            assert!(
                selection
                    .inspect_input(&mut capsule, &foreign, request(0), &mut read, &mut output)
                    .is_err()
            );
            assert_eq!(read, [0; 4096]);
            assert!(
                selection
                    .inspect_with_origins(
                        &mut capsule,
                        &foreign,
                        request(0).display,
                        &mut read,
                        &mut output
                    )
                    .is_err()
            );
            assert_eq!(output, [0; 4096]);
        }
    }
}

#[test]
fn input_scope_precedes_display_limits_and_preserves_all_descendants() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let yaml = transform("emit each item in [n, n + 10] {\n  emit n = item\n}");
    let plan = program(&host, root, &yaml).unwrap();
    for phase in [Phase::Before, Phase::After] {
        let selection = select(&host, &plan, phase).unwrap();
        let mut capsule = dispatch(&selection, &owner);
        for limit in [1, 2] {
            let mut output = [0; 4096];
            let request = InputDisplay {
                input: n(3),
                display: Display {
                    terminal: 0,
                    grants: &[Grant {
                        terminal: 0,
                        field: "n",
                    }],
                    limit: n(limit),
                },
            };
            let page = selection
                .inspect_input(&mut capsule, &owner, request, &mut [0; 4096], &mut output)
                .unwrap();
            let (expected, end) = if phase == Phase::Before {
                (rows(0, &[0]), End::Complete)
            } else {
                (
                    rows(0, &[0, 10][..limit as usize])
                        .replace("\"cells\"", "\"input\":\"3\",\"cells\""),
                    if limit == 1 {
                        End::RowLimit
                    } else {
                        End::Complete
                    },
                )
            };
            assert_eq!(page.json, expected.as_bytes());
            assert_eq!(page.end, end);
        }
    }
}

fn ingress_rows(
    selection: &Selection<'_>,
    capsule: &mut Capsule,
    owner: &Access<'_>,
) -> Vec<(String, String)> {
    let mut output = [0; 4096];
    let page = selection
        .inspect_ingress(
            capsule,
            owner,
            Display {
                terminal: 0,
                grants: &[Grant {
                    terminal: 0,
                    field: "n",
                }],
                limit: n(20),
            },
            &mut [0; 4096],
            &mut output,
        )
        .unwrap();
    assert_eq!(page.end, End::Complete);
    let text = std::str::from_utf8(page.json).unwrap();
    assert!(!text.contains("private-"));
    text.lines()
        .map(|line| {
            let e: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(e["outcome"], "row");
            assert_eq!(e["cells"][0]["name"], "n");
            (
                e["input"].as_str().unwrap().to_owned(),
                e["cells"][0]["value"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[test]
fn retained_ingress_reads_the_selected_handoff_only() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let upstream = r#"  - type: transform
    name: expand
    input: orders
    config:
      max_expansion: 2
      cxl: |
        emit each item in [n, n + 10] {
          emit n = item
        }
  - type: route
    name: choose
    input: expand
    config:
      mode: inclusive
      conditions:
        other: 'n > 0'
        chosen: 'n > 1'
      default: remaining
  - type: transform
    name: total
    input: choose.chosen"#;
    let yaml = YAML.replace(
        "  - type: transform\n    name: total\n    input: orders",
        upstream,
    );
    let base = program(&host, root, &yaml).unwrap();
    let selection = select(&host, &base, Phase::After).unwrap();
    let mut captured = dispatch(&selection, &owner);
    let expected = [("1", "2"), ("1", "12"), ("2", "11"), ("3", "10")]
        .map(|(id, v)| (id.to_string(), v.to_string()));
    assert_eq!(ingress_rows(&selection, &mut captured, &owner), expected);
    let edit = program(&host, root, &yaml.replace("n + 1'", "n + 3'")).unwrap();
    let edited = select(&host, &edit, Phase::After).unwrap();
    let mut replay = selection
        .replay(
            &mut captured,
            &owner,
            &edited,
            &mut [0; 4096],
            &mut [0; 4096],
        )
        .unwrap();
    assert_eq!(ingress_rows(&selection, &mut captured, &owner), expected);
    let mut output = [1; 4096];
    assert!(matches!(
        edited.inspect_ingress(
            &mut replay,
            &owner,
            Display {
                terminal: 0,
                grants: &[],
                limit: n(1)
            },
            &mut [0; 4096],
            &mut output
        ),
        Err(Error::Denied)
    ));
    assert_eq!(output, [0; 4096]);
}

#[test]
fn retained_ingress_honors_projection_limits_binding_and_release() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let base = program(&host, root, &route("inclusive", "n > 1")).unwrap();
    let selection = select(&host, &base, Phase::After).unwrap();
    let mut captured = dispatch(&selection, &owner);
    assert_eq!(
        ingress_rows(&selection, &mut captured, &owner),
        [("1", "2"), ("2", "1"), ("3", "0")].map(|(i, v)| (i.into(), v.into()))
    );
    let masked = || Display {
        terminal: 0,
        grants: &[],
        limit: n(1),
    };
    let mut output = [1; 4096];
    let mut read = [1; 4096];
    let page = selection
        .inspect_ingress(&mut captured, &owner, masked(), &mut read, &mut output)
        .unwrap();
    assert_eq!(page.end, End::RowLimit);
    assert!(page.restricted);
    assert_eq!(page.events, 1);
    assert!(!std::str::from_utf8(page.json).unwrap().contains("value"));
    let page = selection
        .inspect_ingress(
            &mut captured,
            &owner,
            masked(),
            &mut read,
            &mut output[..16],
        )
        .unwrap();
    assert_eq!(page.end, End::ByteLimit);
    assert!(page.json.is_empty());
    let foreign = Access {
        scope: Scope {
            user: [8; 32],
            ..owner.scope
        },
        ..owner
    };
    assert!(matches!(
        selection.inspect_ingress(&mut captured, &foreign, masked(), &mut read, &mut output),
        Err(Error::Denied)
    ));
    assert_eq!(output, [0; 4096]);
    let stale = Access {
        revision: owner.revision.map(|byte| !byte),
        ..owner
    };
    assert!(matches!(
        selection.inspect_ingress(&mut captured, &stale, masked(), &mut read, &mut output),
        Err(Error::Incompatible)
    ));
    assert!(matches!(
        selection.inspect_ingress(
            &mut captured,
            &owner,
            Display {
                terminal: 1,
                ..masked()
            },
            &mut read,
            &mut output
        ),
        Err(Error::Denied)
    ));
    let before = select(&host, &base, Phase::Before).unwrap();
    let mut prior = dispatch(&before, &owner);
    assert!(matches!(
        before.inspect_ingress(&mut prior, &owner, masked(), &mut read, &mut output),
        Err(Error::Denied)
    ));
    let branch = host
        .select(
            &base,
            addr("orders"),
            Selector {
                address: addr("total"),
                port: Some(Port::Output("zeta".into())),
            },
            Phase::After,
        )
        .unwrap();
    let mut scoped = dispatch(&branch, &owner);
    assert!(matches!(
        branch.inspect_ingress(&mut scoped, &owner, masked(), &mut read, &mut output),
        Err(Error::Denied)
    ));
    captured.release();
    assert!(matches!(
        selection.inspect_ingress(&mut captured, &owner, masked(), &mut read, &mut output),
        Err(Error::Released)
    ));
}

#[test]
fn retained_ingress_excludes_ancestor_rejects_and_drops() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let yaml = transform("filter 1 / (n - 1) > 0\nemit n = n + 40")
        .replace("name: total", "name: prepare")
        .replace(
            "  - type: sink",
            r#"  - type: transform
    name: total
    input: prepare
    config: {cxl: 'emit doubled = n * 2'}
  - type: sink"#,
        );
    let base = program(&host, root, &yaml).unwrap();
    let selection = select(&host, &base, Phase::After).unwrap();
    let mut captured = dispatch(&selection, &owner);
    assert_eq!(
        ingress_rows(&selection, &mut captured, &owner),
        [("1".into(), "42".into())]
    );
}

#[test]
fn outcome_codes_require_explicit_inspection_and_never_include_diagnostics() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let base = program(
        &host,
        root,
        &transform("filter 1 / (n - 1) > 0\nemit n = n"),
    )
    .unwrap();
    let selection = select(&host, &base, Phase::After).unwrap();
    let mut captured = dispatch(&selection, &owner);
    let masked = || Display {
        terminal: 0,
        grants: &[],
        limit: n(20),
    };
    let mut read = [0; 4096];
    let mut output = [0; 4096];
    let page = selection
        .inspect_outcomes(
            &mut captured,
            &owner,
            masked(),
            None,
            &mut read,
            &mut output,
        )
        .unwrap();
    assert_eq!(page.end, End::Complete);
    assert!(page.restricted);
    let text = std::str::from_utf8(page.json).unwrap();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 3);
    assert!(lines[0].contains("redacted") && !lines[0].contains("reason"));
    assert_eq!(
        lines[1],
        r#"{"version":1,"terminal":0,"outcome":"rejected","reason":"division_by_zero","input":"2"}"#
    );
    assert_eq!(
        lines[2],
        r#"{"version":1,"terminal":0,"outcome":"dropped","reason":"filtered","input":"3"}"#
    );
    let expected = format!("{}\n", lines[1]);
    let page = selection
        .inspect_outcomes(
            &mut captured,
            &owner,
            masked(),
            Some(n(2)),
            &mut read,
            &mut output,
        )
        .unwrap();
    assert_eq!(page.json, expected.as_bytes());
    assert!(page.restricted);
    let page = selection
        .inspect_outcomes(
            &mut captured,
            &owner,
            masked(),
            Some(n(2)),
            &mut read,
            &mut output[..expected.len() - 1],
        )
        .unwrap();
    assert_eq!(page.end, End::ByteLimit);
    assert!(page.json.is_empty());
    let page = selection
        .inspect_with_origins(&mut captured, &owner, masked(), &mut read, &mut output)
        .unwrap();
    assert!(!std::str::from_utf8(page.json).unwrap().contains("reason"));
    let mut stale = access(&cancel);
    stale.revision[0] ^= 1;
    assert!(
        selection
            .inspect_outcomes(
                &mut captured,
                &stale,
                masked(),
                None,
                &mut read,
                &mut output
            )
            .is_err()
    );
    assert_eq!(output, [0; 4096]);
    let before = select(&host, &base, Phase::Before).unwrap();
    let mut input = dispatch(&before, &owner);
    assert!(matches!(
        before.inspect_outcomes(&mut input, &owner, masked(), None, &mut read, &mut output),
        Err(Error::Denied)
    ));
}

#[test]
fn route_failures_have_no_destination() {
    let root = tempfile::tempdir().unwrap();
    let host = Preview::negotiate(VERSIONS, budget(), root.path(), Cancel::default()).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let yaml = route("inclusive", "6 / (n - 1) > 0")
        .replace("nodes:", "error_handling: {strategy: continue}\nnodes:");
    let plan = program(&host, root.path(), &yaml).unwrap();
    let sel = select(&host, &plan, Phase::After).unwrap();
    let mut capsule = dispatch(&sel, &owner);
    let mut read = [0; 8192];
    let mut output = [0; 8192];
    sel.verify(&mut capsule, &owner, &mut read, &mut output)
        .unwrap();
    assert_eq!(
        observe(&sel, &mut capsule, &owner, 3),
        [rows(0, &[2]), rows(1, &[2]), rows(2, &[0])]
    );
    let failures = sel
        .inspect_route_failures(&mut capsule, &owner, n(3), None, &mut read, &mut output)
        .unwrap();
    assert!(failures.restricted);
    assert_eq!(failures.end, End::Complete);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(failures.json).unwrap(),
        serde_json::json!({"version":1,"outcome":"rejected","input":"2","reason":"division_by_zero"})
    );
    let other = sel
        .inspect_route_failures(
            &mut capsule,
            &owner,
            n(3),
            Some(n(1)),
            &mut read,
            &mut output,
        )
        .unwrap();
    assert_eq!(other.events, 0);
    let mut tiny = [1; 9];
    assert_eq!(
        sel.inspect_route_failures(&mut capsule, &owner, n(3), None, &mut read, &mut tiny)
            .unwrap()
            .end,
        End::ByteLimit
    );
    assert_eq!(tiny, [0; 9]);
}
