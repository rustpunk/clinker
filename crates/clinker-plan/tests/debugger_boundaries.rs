#![cfg(feature = "debugger")]

use clinker_plan::config::composition::AuthoredNodeAddress;
use clinker_plan::config::{CompileContext, parse_config};
use clinker_plan::plan::CompiledPlan;
use clinker_plan::plan::debugger::{Port, ResolveError, Selector};

const PIPELINE: &str = r#"
pipeline:
  name: debug_calls
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: amount, type: int }
  - type: composition
    name: first
    input: orders
    use: ../compositions/outer.comp.yaml
    inputs: { inp: orders }
  - type: composition
    name: second
    input: first
    use: ../compositions/outer.comp.yaml
    inputs: { inp: first }
  - type: route
    name: split
    input: second
    config:
      mode: exclusive
      conditions:
        big: 'amount > 100'
      default: small
  - type: sink
    name: big_out
    input: split.big
    config: { name: big_out, type: csv, path: big.csv }
  - type: sink
    name: small_out
    input: split.small
    config: { name: small_out, type: csv, path: small.csv }
"#;

const OUTER: &str = r#"
_compose:
  name: outer
  inputs:
    inp:
      schema:
        - { name: amount, type: int }
  outputs: { out: nested }
  config_schema: {}
nodes:
  - type: composition
    name: nested
    input: inp
    use: ./inner.comp.yaml
    inputs: { inp: inp }
"#;

const INNER: &str = r#"
_compose:
  name: inner
  inputs:
    inp:
      schema:
        - { name: amount, type: int }
  outputs: { out: shape }
  config_schema: {}
nodes:
  - type: transform
    name: shape
    input: inp
    config:
      cxl: emit amount = amount
"#;

fn compile(yaml: &str) -> CompiledPlan {
    compile_with_inner(yaml, INNER)
}

fn compile_with_inner(yaml: &str, inner: &str) -> CompiledPlan {
    compile_with_bodies(yaml, OUTER, inner)
}

fn compile_with_bodies(yaml: &str, outer: &str, inner: &str) -> CompiledPlan {
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path();
    let compositions = root.join("compositions");
    std::fs::create_dir(&compositions).unwrap();
    std::fs::create_dir(root.join("pipelines")).unwrap();
    std::fs::write(compositions.join("outer.comp.yaml"), outer).unwrap();
    std::fs::write(compositions.join("inner.comp.yaml"), inner).unwrap();
    parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root, "pipelines"))
        .unwrap()
}

fn shape(call: &str) -> Selector {
    Selector {
        address: AuthoredNodeAddress::new(&[call.into(), "nested".into()], "shape"),
        port: None,
    }
}

#[test]
fn repeated_nested_calls_resolve_by_the_full_invocation_chain() {
    let plan = compile(PIPELINE);
    let boundaries = plan.debug_boundaries();
    let first = shape("first");
    let second = shape("second");
    let left = plan.resolve_debug_boundary(&first).unwrap();
    let right = plan.resolve_debug_boundary(&second).unwrap();
    assert_ne!(left.id, right.id);
    for (selector, resolved) in [(first, left), (second, right)] {
        assert_eq!(resolved.address, selector.address);
        assert_eq!(resolved.kind, "transform");
        let matches: Vec<_> = boundaries
            .iter()
            .filter(|boundary| boundary.address == selector.address)
            .collect();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].id, resolved.id);
    }
    let unscoped = Selector {
        address: AuthoredNodeAddress::new(&[], "shape"),
        port: None,
    };
    assert!(matches!(
        plan.resolve_debug_boundary(&unscoped),
        Err(ResolveError::NotFound)
    ));
}

#[test]
fn renaming_one_invocation_only_invalidates_its_own_selector() {
    let first = shape("first");
    let second = shape("second");
    let original = compile(PIPELINE);
    let edited = compile(&PIPELINE.replace("first", "renamed"));
    assert!(matches!(
        edited.resolve_debug_boundary(&first),
        Err(ResolveError::NotFound)
    ));
    for (plan, selector) in [
        (&edited, &second),
        (&edited, &shape("renamed")),
        (&original, &first),
        (&original, &second),
    ] {
        assert_eq!(
            plan.resolve_debug_boundary(selector).unwrap().address,
            selector.address
        );
    }
}

#[test]
fn route_exposes_typed_branch_and_default_outputs_and_checks_direction() {
    let plan = compile(PIPELINE);
    let mut selector = Selector {
        address: AuthoredNodeAddress::new(&[], "split"),
        port: None,
    };
    let route = plan.resolve_debug_boundary(&selector).unwrap();
    assert_eq!(route.kind, "route");
    assert_eq!(route.inputs.len(), 1);
    assert!(route.inputs[0].row.is_some());
    assert_eq!(route.outputs.len(), 2);
    for name in ["big", "small"] {
        let output = route.outputs.iter().find(|p| p.name == Some(name)).unwrap();
        assert!(output.row.is_some());
        selector.port = Some(Port::Output(name.into()));
        assert_eq!(plan.resolve_debug_boundary(&selector).unwrap().id, route.id);
        selector.port = Some(Port::Input(name.into()));
        assert!(matches!(
            plan.resolve_debug_boundary(&selector),
            Err(ResolveError::UnknownPort)
        ));
    }
    selector.port = Some(Port::Output("absent".into()));
    assert!(matches!(
        plan.resolve_debug_boundary(&selector),
        Err(ResolveError::UnknownPort)
    ));
}

#[test]
fn composition_ports_resolve_at_each_level_without_synthetic_sources() {
    let plan = compile(PIPELINE);
    let boundaries = plan.debug_boundaries();
    assert_eq!(boundaries.len(), 10);
    assert!(
        boundaries
            .iter()
            .all(|node| node.address.node_name() != "inp")
    );
    for address in [
        AuthoredNodeAddress::new(&[], "first"),
        AuthoredNodeAddress::new(&["first".into()], "nested"),
    ] {
        for port in [Port::Input("inp".into()), Port::Output("out".into())] {
            let selector = Selector {
                address: address.clone(),
                port: Some(port),
            };
            let encoded = serde_json::to_string(&selector).unwrap();
            assert_eq!(
                serde_json::from_str::<Selector>(&encoded).unwrap(),
                selector
            );
            let node = plan.resolve_debug_boundary(&selector).unwrap();
            assert_eq!(node.inputs.len(), 1);
            assert_eq!(node.outputs.len(), 1);
            for side in [&node.inputs, &node.outputs] {
                assert!(side[0].row.unwrap().has_field("amount"));
            }
        }
    }
}

#[test]
fn selector_survives_edits_but_an_observation_requires_the_same_effective_plan() {
    use clinker_plan::plan::EffectiveRuntimeVariables;
    let plan = compile(PIPELINE);
    let selector = Selector {
        address: AuthoredNodeAddress::new(&[], "split"),
        port: Some(Port::Output("big".into())),
    };
    let mut variables = EffectiveRuntimeVariables::default();
    let expected = plan.debug_observation_identity(&variables).unwrap();
    plan.recheck_debug_boundary(&selector, &expected, &variables)
        .unwrap();
    // Physical source locations are deliberately outside plan identity.
    // A session must independently bind its immutable input snapshot.
    let moved = compile(&PIPELINE.replace("orders.csv", "different.csv"));
    assert_eq!(
        moved.debug_observation_identity(&variables).unwrap(),
        expected
    );
    for edit in [
        PIPELINE.replace("amount > 100", "amount > 200"),
        PIPELINE.replace(
            "        - { name: amount, type: int }",
            "        - { name: amount, type: int }\n        - { name: extra, type: string }",
        ),
        PIPELINE.replace("small_out", "unrelated_out"),
    ] {
        let fresh = compile(&edit);
        assert_eq!(
            fresh.resolve_debug_boundary(&selector).unwrap().address,
            selector.address
        );
        assert!(matches!(
            fresh.recheck_debug_boundary(&selector, &expected, &variables),
            Err(ResolveError::StalePlan)
        ));
    }
    let renamed = compile(
        &PIPELINE
            .replace("big:", "large:")
            .replace("split.big", "split.large"),
    );
    assert!(matches!(
        renamed.recheck_debug_boundary(&selector, &expected, &variables),
        Err(ResolveError::UnknownPort)
    ));
    variables
        .pipeline_vars
        .insert("threshold".into(), clinker_record::Value::Integer(9));
    assert!(matches!(
        plan.recheck_debug_boundary(&selector, &expected, &variables),
        Err(ResolveError::StalePlan)
    ));
}

#[test]
fn overlapping_first_match_predicates_invalidate_root_and_nested_observations() {
    let variables = Default::default();
    let ordered = "big: 'amount > 100'\n        huge: 'amount > 500'";
    let reversed = "huge: 'amount > 500'\n        big: 'amount > 100'";
    let baseline = PIPELINE.replace("big: 'amount > 100'", ordered);
    let edited = baseline.replace(ordered, reversed);
    let inner = format!(
        "{}{}",
        INNER.replace("out: shape", "out: split.big"),
        baseline
            [baseline.find("  - type: route").unwrap()..baseline.find("  - type: sink").unwrap()]
            .replace("input: second", "input: shape")
    );
    let selector = Selector {
        address: AuthoredNodeAddress::new(&[], "split"),
        port: None,
    };
    for (original, changed) in [
        (compile(&baseline), compile(&edited)),
        (
            compile_with_inner(PIPELINE, &inner),
            compile_with_inner(PIPELINE, &inner.replace(ordered, reversed)),
        ),
    ] {
        let identity = original.debug_observation_identity(&variables).unwrap();
        assert!(matches!(
            changed.recheck_debug_boundary(&selector, &identity, &variables),
            Err(ResolveError::StalePlan)
        ));
    }
}

mod cuts {
    use super::*;
    use clinker_plan::plan::EffectiveRuntimeVariables;
    use clinker_plan::plan::debugger::ReplayRequirement;
    use clinker_plan::plan::debugger::cut::*;
    use std::num::NonZeroU64;

    fn address(name: &str) -> AuthoredNodeAddress {
        AuthoredNodeAddress::new(&[], name)
    }
    fn select(name: &str) -> Selector {
        Selector {
            address: address(name),
            port: None,
        }
    }
    fn route() -> CompiledPlan {
        compile(&route_yaml())
    }
    fn route_yaml() -> String {
        let mut yaml = PIPELINE.to_owned();
        let begin = yaml.find("  - type: composition").unwrap();
        let end = yaml.find("  - type: route").unwrap();
        yaml.replace_range(begin..end,"  - type: transform\n    name: normalize\n    input: orders\n    config: { cxl: 'emit amount = amount + 1' }\n");
        yaml.replace("input: second", "input: normalize")
    }

    fn request<'a>(
        observed: &'a clinker_plan::plan::debugger::ObservationIdentity,
        variables: &'a EffectiveRuntimeVariables,
        policy: &'a Policy,
        target: Selector,
        phase: Phase,
    ) -> Request<'a> {
        Request {
            observed,
            variables,
            policy,
            target,
            phase,
            capture: Capture::Sample,
            limits: Limits {
                sources: NonZeroU64::MIN,
                scan: 100.try_into().unwrap(),
                rows: 20.try_into().unwrap(),
                bytes: 1024.try_into().unwrap(),
            },
        }
    }
    fn inputs() -> Policy {
        Policy {
            virtual_inputs: vec![address("orders")],
        }
    }
    fn names<'a>(cut: &'a Cut<'_>) -> Vec<&'a str> {
        cut.steps()
            .iter()
            .map(|s| s.boundary.address.node_name())
            .collect()
    }

    #[test]
    fn private_bindings_include_ancestors_and_hidden_route_programs_only() {
        use clinker_record::Value;
        let yaml = route_yaml()
            .replace(
                "  name: debug_calls",
                r#"  name: debug_calls
  vars:
    bump: {type: int, default: 2}
    cutoff: {type: int, default: 100}
    unused: {type: string, default: private}"#,
            )
            .replace("amount + 1", "amount + $vars.bump")
            .replace("amount > 100", "amount > $vars.cutoff");
        let plan = compile(&yaml);
        let mut vars = EffectiveRuntimeVariables::default();
        vars.static_vars.insert("cutoff".into(), Value::Integer(22));
        vars.static_vars.insert("other".into(), Value::Integer(90));
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        for phase in [Phase::Before, Phase::After] {
            let mut target = select("split");
            if phase == Phase::After {
                target.port = Some(Port::Output("small".into()));
            }
            let sample = plan
                .preview_cut(request(&observed, &vars, &policy, target.clone(), phase))
                .unwrap();
            assert_eq!(sample.static_inputs().count(), 0);
            let mut req = request(&observed, &vars, &policy, target, phase);
            req.capture = Capture::Record;
            let cut = plan.preview_cut(req).unwrap();
            assert_eq!(
                cut.static_inputs().collect::<Vec<_>>(),
                [
                    ("bump", &Value::Integer(2)),
                    ("cutoff", &Value::Integer(22))
                ]
            );
        }
    }

    #[test]
    fn adding_a_static_read_requires_new_evidence() {
        let yaml = route_yaml().replace(
            "  name: debug_calls",
            "  name: debug_calls\n  vars: { cutoff: { type: int, default: 100 } }",
        );
        let old = compile(&yaml);
        let edited = compile(&yaml.replace("amount > 100", "amount > $vars.cutoff"));
        let vars = EffectiveRuntimeVariables::default();
        let prev = old.debug_observation_identity(&vars).unwrap();
        let next = edited.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        for phase in [Phase::Before, Phase::After] {
            let mut before = request(&prev, &vars, &policy, select("split"), phase);
            before.capture = Capture::Record;
            let mut after = request(&next, &vars, &policy, select("split"), phase);
            after.capture = Capture::Record;
            let original = old.preview_cut(before).unwrap();
            let changed = edited.preview_cut(after).unwrap();
            assert_eq!(original.identity().upstream, changed.identity().upstream);
            assert_eq!(
                changed.compare_record_plan(&original),
                Compatibility::Recapture
            );
            assert_eq!(
                original.compare_record_plan(&changed),
                Compatibility::EditedTarget
            );
        }
    }

    #[test]
    fn before_and_after_borrow_only_required_operators() {
        let plan = route();
        let vars = Default::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        let before = plan
            .preview_cut(request(
                &observed,
                &vars,
                &policy,
                select("split"),
                Phase::Before,
            ))
            .unwrap();
        assert_eq!(names(&before), ["orders", "normalize"]);
        assert_eq!(before.terminals()[0].producer.address, address("normalize"));
        assert!(matches!(before.steps()[0].operation, Operation::Virtual(_)));
        let mut target = select("split");
        target.port = Some(Port::Output("small".into()));
        let mut req = request(&observed, &vars, &policy, target, Phase::After);
        req.capture = Capture::Record;
        let after = plan.preview_cut(req).unwrap();
        assert_eq!(names(&after), ["orders", "normalize", "split"]);
        assert_eq!(after.request().limits.rows.get(), 20);
        assert!(before.outcome_terminals().is_empty());
        assert_eq!(
            after.outcome_terminals(),
            [Outcome::Dropped, Outcome::Rejected]
        );
        let Operation::Dispatch(node, _) = &after.steps()[2].operation else {
            panic!()
        };
        assert!(
            plan.dag()
                .graph
                .node_weights()
                .any(|n| std::ptr::eq(*node, n))
        );
        assert_eq!(
            after
                .terminals()
                .iter()
                .map(|t| (t.producer.port.as_deref(), t.visible))
                .collect::<Vec<_>>(),
            [(Some("big"), false), (Some("small"), true)]
        );
        let input = plan
            .preview_cut(request(
                &observed,
                &vars,
                &policy,
                select("big_out"),
                Phase::Before,
            ))
            .unwrap();
        assert_eq!(names(&input), ["orders", "normalize", "split"]);
        assert_eq!(input.terminals()[0].producer.port.as_deref(), Some("big"));
    }

    #[test]
    fn nested_record_replay_separates_the_selected_operator_from_its_ancestors() {
        use Compatibility::*;
        let body = INNER
            .replace(
                "  - type: transform",
                r#"  - type: transform
    name: adjust
    input: inp
    config: { cxl: 'emit amount = amount + 2' }
  - type: transform"#,
            )
            .replace(
                "    input: inp\n    config:\n",
                "    input: adjust\n    config:\n",
            );
        let plan = compile_with_inner(PIPELINE, &body);
        let vars = EffectiveRuntimeVariables::default();
        let policy = inputs();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let mut base = request(&observed, &vars, &policy, shape("first"), Phase::After);
        base.capture = Capture::Record;
        let original = plan.preview_cut(base).unwrap();
        assert_eq!(names(&original), ["orders", "adjust", "shape"]);
        let edit = body.replace("cxl: emit amount = amount", "cxl: emit amount = amount + 1");
        for (inner, expected) in [
            (edit.clone(), EditedTarget),
            (edit.replace("amount + 2", "amount + 3"), Recapture),
            (edit.replace("name: inner", "name: changed"), Recapture),
            (format!("# formatting only\n{body}"), Unchanged),
        ] {
            let fresh = compile_with_inner(PIPELINE, &inner);
            let identity = fresh.debug_observation_identity(&vars).unwrap();
            let mut req = request(&identity, &vars, &policy, shape("first"), Phase::After);
            req.capture = Capture::Record;
            let cut = fresh.preview_cut(req).unwrap();
            assert_eq!(cut.compare_record_plan(&original), expected);
            assert_eq!(
                cut.replay_fragment(&original).is_ok(),
                expected == EditedTarget
            );
        }
    }

    #[test]
    fn ingress_follows_nested_call_bindings_without_running_siblings() {
        let plan = compile(PIPELINE);
        let vars = Default::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        let cut = plan
            .preview_cut(request(
                &observed,
                &vars,
                &policy,
                shape("first"),
                Phase::After,
            ))
            .unwrap();
        assert_eq!(names(&cut), ["orders", "shape"]);
        assert_eq!(cut.steps()[1].boundary.address, shape("first").address);
        assert!(matches!(
            plan.preview_cut(request(
                &observed,
                &vars,
                &policy,
                shape("second"),
                Phase::After
            )),
            Err(CutError::Unsupported(_, ReplayRequirement::NestedScope))
        ));
    }

    #[test]
    fn nested_join_aliases_follow_the_exact_calls_and_require_both_sources() {
        let pipeline = r#"
pipeline: {name: pairs}
nodes:
  - type: source
    name: orders
    config: {name: orders, type: csv, path: orders.csv, schema: [{name: amount, type: int}]}
  - type: source
    name: returns
    config: {name: returns, type: csv, path: returns.csv, schema: [{name: amount, type: int}]}
  - type: composition
    name: first
    input: orders
    use: ../compositions/outer.comp.yaml
    inputs: {a: orders, b: returns}
  - type: composition
    name: second
    input: returns
    use: ../compositions/outer.comp.yaml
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
        let outer = r#"
_compose:
  name: outer
  inputs:
    a: {schema: [{name: amount, type: int}]}
    b: {schema: [{name: amount, type: int}]}
  outputs: {out: nested}
  config_schema: {}
nodes:
  - type: composition
    name: nested
    input: a
    use: ./inner.comp.yaml
    inputs: {x: b, y: a}
"#;
        let inner = r#"
_compose:
  name: inner
  inputs:
    x: {schema: [{name: amount, type: int}]}
    y: {schema: [{name: amount, type: int}]}
  outputs: {out: shape}
  config_schema: {}
nodes:
  - type: combine
    name: shape
    input: {facts: y, lookup: x}
    config:
      where: "facts.amount == lookup.amount"
      propagate_ck: driver
      match: first
      on_miss: null_fields
      cxl: emit total = facts.amount
"#;
        let plan = compile_with_bodies(pipeline, outer, inner);
        for call in ["first", "second"] {
            let setup = plan.debug_batch_setup(&shape(call).address).unwrap();
            assert!(!setup.requires_partition());
            let mut sources = setup.sources().map(|a| a.node_name()).collect::<Vec<_>>();
            sources.sort_unstable();
            assert_eq!(sources, ["orders", "returns"]);
        }
        let volatile = compile_with_bodies(
            pipeline,
            outer,
            &inner.replace("emit total = facts.amount", "emit total = now"),
        );
        let target = shape("first").address;
        assert!(matches!(
            volatile.debug_batch_setup(&target),
            Err(CutError::Unsupported(site, ReplayRequirement::RunContext)) if site == target
        ));
        let vars = Default::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let mut policy = inputs();
        policy.virtual_inputs.push(address("returns"));
        for (call, expected) in [
            ("first", ["orders", "returns"]),
            ("second", ["returns", "orders"]),
        ] {
            for (selected, alias) in ["facts", "lookup"].into_iter().enumerate() {
                let mut target = shape(call);
                target.port = Some(Port::Input(alias.into()));
                let mut req = request(&observed, &vars, &policy, target, Phase::Before);
                req.limits.sources = 2.try_into().unwrap();
                let cut = plan.preview_cut(req).unwrap();
                assert_eq!(names(&cut), expected);
                assert_eq!(cut.terminals().len(), 2);
                for (idx, point) in cut.terminals().iter().enumerate() {
                    assert_eq!(point.producer.address, address(expected[idx]));
                    assert_eq!(point.input_layouts.len(), 2);
                    assert_eq!(point.visible, idx == selected);
                }
            }
        }
        let reordered = compile_with_bodies(
            pipeline,
            outer,
            &inner.replace("facts: y, lookup: x", "lookup: x, facts: y"),
        );
        assert!(matches!(
            reordered.recheck_debug_boundary(&shape("first"), &observed, &vars),
            Err(ResolveError::StalePlan)
        ));
        let mut target = shape("first");
        target.port = Some(Port::Input("facts".into()));
        let denied = inputs();
        let mut req = request(&observed, &vars, &denied, target, Phase::Before);
        req.limits.sources = 2.try_into().unwrap();
        assert!(matches!(plan.preview_cut(req), Err(CutError::Denied(_))));
    }

    #[test]
    fn join_aliases_distinguish_repeated_sources_and_route_ports() {
        let root = PIPELINE.split_once("  - type: composition").unwrap().0;
        let route = PIPELINE
            .split_once("  - type: route")
            .unwrap()
            .1
            .split_once("  - type: sink")
            .unwrap()
            .0
            .replace("input: second", "input: orders");
        let routed = format!("{root}  - type: route{route}");
        for (prefix, arms, expected) in [
            (root, "one: orders, two: orders", [None, None]),
            (
                routed.as_str(),
                "one: split.small, two: split.big",
                [Some("small"), Some("big")],
            ),
        ] {
            let plan = compile(&format!(
                r#"{prefix}  - type: combine
    name: joined
    input: {{{arms}}}
    config:
      where: "one.amount == two.amount"
      propagate_ck: driver
      match: first
      on_miss: null_fields
      cxl: emit total = one.amount
  - type: sink
    name: output
    input: joined
    config: {{name: output, type: csv, path: result.csv}}
"#
            ));
            let vars = Default::default();
            let observed = plan.debug_observation_identity(&vars).unwrap();
            let policy = inputs();
            let mut target = select("joined");
            target.port = Some(Port::Input("two".into()));
            let cut = plan
                .preview_cut(request(&observed, &vars, &policy, target, Phase::Before))
                .unwrap();
            let [first, second] = cut.terminals() else {
                panic!("expected two join arms")
            };
            assert!(!first.visible && second.visible);
            assert_eq!(first.producer.address, second.producer.address);
            assert_eq!(
                [
                    first.producer.port.as_deref(),
                    second.producer.port.as_deref()
                ],
                expected
            );
        }
    }

    #[test]
    fn every_merge_arm_counts_against_the_same_budget() {
        let mut yaml = PIPELINE.to_owned();
        let begin = yaml.find("  - type: composition").unwrap();
        yaml.truncate(begin);
        yaml.push_str(
            r#"  - type: source
    name: other
    config:
      name: other
      type: csv
      path: other.csv
      schema:
        - { name: amount, type: int }
  - type: merge
    name: both
    inputs: [orders, other]
    config: {}
  - type: sink
    name: output
    input: both
    config: { name: output, type: csv, path: result.csv }
"#,
        );
        let plan = compile(&yaml);
        let vars = Default::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let mut policy = inputs();
        policy.virtual_inputs.push(address("other"));
        let make = || request(&observed, &vars, &policy, select("both"), Phase::Before);
        assert!(matches!(
            plan.preview_cut(make()),
            Err(CutError::SourceLimit)
        ));
        let mut req = make();
        req.limits.sources = 2.try_into().unwrap();
        let cut = plan.preview_cut(req).unwrap();
        assert_eq!(names(&cut), ["orders", "other"]);
        assert_eq!(cut.terminals().len(), 2);
        assert_eq!(cut.terminals()[1].ordinal, 1);
        let mut exact = make();
        exact.capture = Capture::Record;
        assert!(matches!(
            plan.preview_cut(exact),
            Err(CutError::Unsupported(_, ReplayRequirement::AllArms))
        ));
    }

    #[test]
    fn invalid_requests_never_open_a_source() {
        let plan = route();
        let vars = Default::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let policy = Policy::default();
        let make = |name| request(&observed, &vars, &policy, select(name), Phase::Before);
        assert!(matches!(
            plan.preview_cut(make("orders")),
            Err(CutError::Empty)
        ));
        assert!(matches!(
            plan.preview_cut(make("split")),
            Err(CutError::Denied(_))
        ));
        let mut req = make("split");
        req.target.port = Some(Port::Output("small".into()));
        assert!(matches!(plan.preview_cut(req), Err(CutError::WrongPhase)));
        let mut req = make("split");
        req.target.port = Some(Port::Output("missing".into()));
        assert!(matches!(
            plan.preview_cut(req),
            Err(CutError::Resolve(ResolveError::UnknownPort))
        ));
        let other = compile(PIPELINE);
        assert!(matches!(
            other.preview_cut(make("split")),
            Err(CutError::Resolve(ResolveError::StalePlan))
        ));
    }

    #[test]
    fn shared_producers_run_once_and_unrelated_effects_are_excluded() {
        let mut yaml = PIPELINE.to_owned();
        let begin = yaml.find("  - type: composition").unwrap();
        let end = yaml.find("  - type: route").unwrap();
        yaml.replace_range(begin..end, "");
        let mut yaml = yaml.replace("input: second", "input: orders");
        yaml.truncate(yaml.find("  - type: sink").unwrap());
        yaml.push_str(
            r#"  - type: merge
    name: both
    inputs: [split.big, split.small]
    config: {}
  - type: sink
    name: output
    input: both
    config: { name: output, type: csv, path: result.csv }
  - type: transform
    name: stamp
    input: orders
    config: { cxl: 'emit stamp = now' }
  - type: sink
    name: archive
    input: stamp
    config: { name: archive, type: csv, path: archive.csv }
"#,
        );
        let plan = compile(&yaml);
        let vars = Default::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        let make = |name| request(&observed, &vars, &policy, select(name), Phase::Before);
        let cut = plan.preview_cut(make("both")).unwrap();
        assert_eq!(names(&cut), ["orders", "split"]);
        assert_eq!(
            cut.terminals()
                .iter()
                .map(|t| t.producer.port.as_deref())
                .collect::<Vec<_>>(),
            [Some("big"), Some("small")]
        );
        assert!(matches!(
            plan.preview_cut(make("archive")),
            Err(CutError::Unsupported(_, ReplayRequirement::RunContext))
        ));
        assert_eq!(names(&plan.preview_cut(make("stamp")).unwrap()), ["orders"]);
    }

    #[test]
    fn scoped_evidence_distinguishes_target_edits_from_input_changes() {
        use Compatibility::*;
        let yaml = route_yaml();
        let plan = compile(&yaml);
        let vars = EffectiveRuntimeVariables::default();
        let observed = plan.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        let mut base = request(&observed, &vars, &policy, select("split"), Phase::After);
        base.capture = Capture::Record;
        let original = plan.preview_cut(base).unwrap();
        for (edited, expected) in [
            (yaml.replace("big_out", "unrelated_sink"), Unchanged),
            (yaml.replace("amount > 100", "amount > 200"), EditedTarget),
            (yaml.replace("amount + 1", "amount + 2"), Recapture),
            (yaml.replace("type: int", "type: float"), Recapture),
        ] {
            let fresh = compile(&edited);
            let identity = fresh.debug_observation_identity(&vars).unwrap();
            let mut req = request(&identity, &vars, &policy, select("split"), Phase::After);
            req.capture = Capture::Record;
            let cut = fresh.preview_cut(req).unwrap();
            assert_ne!(cut.identity().plan, original.identity().plan);
            assert_eq!(cut.compare_record_plan(&original), expected);
            assert_eq!(
                cut.comparison_fragment(&original).is_ok(),
                expected != Recapture
            );
            let mut limited = request(&identity, &vars, &policy, select("split"), Phase::After);
            limited.capture = Capture::Record;
            limited.limits.rows = limited.limits.rows.checked_add(1).unwrap();
            assert!(
                fresh
                    .preview_cut(limited)
                    .unwrap()
                    .comparison_fragment(&original)
                    .is_err()
            );
        }
        let mut variables = vars.clone();
        variables
            .static_vars
            .insert("limit".into(), clinker_record::Value::Integer(1));
        let changed = plan.debug_observation_identity(&variables).unwrap();
        let mut req = request(&changed, &variables, &policy, select("split"), Phase::After);
        req.capture = Capture::Record;
        assert_eq!(
            plan.preview_cut(req)
                .unwrap()
                .compare_record_plan(&original),
            Recapture
        );
        for (phase, capture, port) in [
            (Phase::Before, Capture::Record, None),
            (Phase::After, Capture::Sample, None),
            (
                Phase::After,
                Capture::Record,
                Some(Port::Output("big".into())),
            ),
        ] {
            let mut req = request(&observed, &vars, &policy, select("split"), phase);
            req.capture = capture;
            req.target.port = port;
            assert_eq!(
                plan.preview_cut(req)
                    .unwrap()
                    .compare_record_plan(&original),
                Recapture
            );
        }
    }

    #[test]
    fn a_branch_edit_preserves_earlier_and_independent_boundaries() {
        use Compatibility::*;
        let yaml = route_yaml()
            .replace(
                "  - type: sink\n    name: big_out\n    input: split.big",
                r#"  - type: transform
    name: price
    input: split.big
    config: { cxl: 'emit amount = amount * 2' }
  - type: transform
    name: receipt
    input: price
    config: { cxl: 'emit amount = amount' }
  - type: sink
    name: big_out
    input: receipt"#,
            )
            .replace(
                "  - type: sink\n    name: small_out\n    input: split.small",
                r#"  - type: transform
    name: sibling
    input: split.small
    config: { cxl: 'emit amount = amount' }
  - type: sink
    name: small_out
    input: sibling"#,
            );
        let original = compile(&yaml);
        let changed = compile(&yaml.replace("amount * 2", "amount * 3"));
        let vars = Default::default();
        let old = original.debug_observation_identity(&vars).unwrap();
        let new = changed.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        for (name, expected) in [
            ("normalize", Unchanged),
            ("split", Unchanged),
            ("price", EditedTarget),
            ("receipt", Recapture),
            ("sibling", Unchanged),
        ] {
            let mut before = request(&old, &vars, &policy, select(name), Phase::After);
            let mut after = request(&new, &vars, &policy, select(name), Phase::After);
            before.capture = Capture::Record;
            after.capture = Capture::Record;
            let a = original.preview_cut(before).unwrap();
            let b = changed.preview_cut(after).unwrap();
            assert_eq!(b.compare_record_plan(&a), expected, "{name}");
        }
    }

    #[test]
    fn first_match_order_is_semantic_in_both_scopes() {
        let yaml=route_yaml().replace("big: 'amount > 100'", "big: 'amount > 100'\n        large: 'amount > 50'").replace("  - type: sink\n    name: big_out","  - type: transform\n    name: chosen\n    input: split.big\n    config: { cxl: 'emit amount = amount' }\n  - type: sink\n    name: big_out").replace("input: split.big\n    config: { name: big_out","input: chosen\n    config: { name: big_out");
        let changed = yaml.replace(
            "big: 'amount > 100'\n        large: 'amount > 50'",
            "large: 'amount > 50'\n        big: 'amount > 100'",
        );
        let first = compile(&yaml);
        let second = compile(&changed);
        let vars = Default::default();
        let left = first.debug_observation_identity(&vars).unwrap();
        let right = second.debug_observation_identity(&vars).unwrap();
        let policy = inputs();
        for (name, expected) in [
            ("split", Compatibility::EditedTarget),
            ("chosen", Compatibility::Recapture),
        ] {
            let mut old = request(&left, &vars, &policy, select(name), Phase::After);
            let mut new = request(&right, &vars, &policy, select(name), Phase::After);
            old.capture = Capture::Record;
            new.capture = Capture::Record;
            let a = first.preview_cut(old).unwrap();
            let b = second.preview_cut(new).unwrap();
            assert_eq!(b.compare_record_plan(&a), expected);
        }
    }

    #[test]
    fn non_finite_runtime_values_cannot_alias_a_previous_observation() {
        let plan = route();
        for value in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let mut vars = EffectiveRuntimeVariables::default();
            vars.source_vars
                .entry("orders".into())
                .or_default()
                .insert("threshold".into(), clinker_record::Value::Float(value));
            assert_eq!(
                plan.debug_observation_identity(&vars),
                Err(ResolveError::IdentityUnavailable)
            );
        }
    }
}

#[test]
fn nested_membership_distinguishes_new_absent_and_hidden_names() {
    let pipeline = PIPELINE.replace(
        "schema:",
        "schema:\n        - { name: private_id, type: int }",
    );
    let plan = compile_with_inner(&pipeline, &INNER.replace("emit amount", "emit doubled"));
    let node = plan.resolve_debug_boundary(&shape("first")).unwrap();
    assert_eq!(node.field_membership(None, "doubled"), Some((false, true)));
    assert_eq!(node.field_membership(None, "amount"), Some((true, true)));
    assert_eq!(node.field_membership(None, "missing"), Some((false, false)));
    for field in ["private_id", "$meta", "$ck.key", "", "orders.amount"] {
        assert_eq!(node.field_membership(None, field), None, "{field}");
    }
    assert_eq!(node.field_membership(Some("out"), "amount"), None);
}

#[test]
fn membership_uses_exact_reshape_cull_and_route_outputs() {
    let plan = compile(
        r#"
pipeline: { name: grouped }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  - type: reshape
    name: repair
    input: orders
    config:
      partition_by: [region]
      rules:
        - name: clamp
          when: "amount < 0"
          mutate:
            set: { amount: "0" }
  - type: cull
    name: limit
    input: repair
    config:
      partition_by: [region]
      removed_to: review
      rules:
        - name: too_many
          drop_group_when: "count(*) > 3"
  - type: route
    name: split
    input: limit
    config:
      mode: exclusive
      conditions: { big: "amount > 100" }
      default: small
  - type: sink
    name: report
    input: split.big
    config: { name: report, type: csv, path: report.csv }
"#,
    );
    let node = |name| {
        plan.resolve_debug_boundary(&Selector {
            address: AuthoredNodeAddress::new(&[], name),
            port: None,
        })
        .unwrap()
    };
    for (name, port) in [
        ("repair", None),
        ("limit", Some("main")),
        ("limit", Some("review")),
        ("split", Some("big")),
        ("split", Some("small")),
    ] {
        assert_eq!(
            node(name).field_membership(port, "amount"),
            Some((true, true)),
            "{name}"
        );
    }
    for name in ["orders", "limit", "split", "report"] {
        assert_eq!(node(name).field_membership(None, "amount"), None);
    }
    assert_eq!(node("limit").field_membership(Some("big"), "amount"), None);
}

#[test]
fn membership_requires_unique_ports_and_closed_unambiguous_rows() {
    use clinker_plan::plan::debugger::BoundaryPort;
    use clinker_plan::plan::{QualifiedField, Row, RowTail, TailVarId};
    let plan = compile(PIPELINE);
    let mut node = plan.resolve_debug_boundary(&shape("first")).unwrap();
    let row = node.inputs[0].row.unwrap();
    let mut open = row.clone();
    open.tail = RowTail::Open(TailVarId(0));
    let mut columns = row.declared_map().clone();
    columns.insert(
        QualifiedField::qualified("other", "amount"),
        cxl::typecheck::Type::Int,
    );
    let ambiguous = Row::closed(columns, row.declared_span);
    for input in [None, Some(&open), Some(&ambiguous)] {
        node.inputs[0].row = input;
        assert_eq!(node.field_membership(None, "amount"), None);
    }
    node.inputs[0].row = Some(row);
    let empty = Row::closed(Default::default(), row.declared_span);
    let original = node.outputs[0].row;
    node.outputs[0].row = Some(&empty);
    assert_eq!(node.field_membership(None, "amount"), Some((true, false)));
    node.outputs[0].row = Some(&open);
    assert_eq!(node.field_membership(None, "amount"), None);
    node.outputs[0].row = original;
    node.inputs.push(BoundaryPort {
        name: None,
        row: Some(row),
    });
    assert_eq!(node.field_membership(None, "amount"), None);
    node.inputs.pop();
    node.outputs.push(BoundaryPort {
        name: None,
        row: Some(row),
    });
    assert_eq!(node.field_membership(None, "amount"), None);
}

#[test]
fn field_roles_resolve_only_in_the_requested_call_path() {
    use clinker_plan::config::FieldRole;
    let plan = compile_with_inner(
        &PIPELINE.replace("amount, type: int", "amount, type: int, role: identifier"),
        &INNER.replace(
            "name: shape",
            "name: shape\n    field_roles: {amount: measure}",
        ),
    );
    let root = AuthoredNodeAddress::new(&[], "orders");
    assert_eq!(
        plan.debug_field_roles(&root)["amount"],
        FieldRole::Identifier
    );
    for call in ["first", "second"] {
        assert_eq!(
            plan.debug_field_roles(&shape(call).address)["amount"],
            FieldRole::Measure
        );
    }
    assert!(plan.debug_field_roles(&shape("absent").address).is_empty());
    assert!(
        plan.debug_field_roles(&AuthoredNodeAddress::new(&[], "shape"))
            .is_empty()
    );
}

#[test]
fn sibling_bodies_with_identical_leaf_names_keep_distinct_roles() {
    use clinker_plan::config::FieldRole;
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path();
    let bodies = root.join("compositions");
    std::fs::create_dir(&bodies).unwrap();
    std::fs::create_dir(root.join("pipelines")).unwrap();
    let mut yaml = PIPELINE.to_owned();
    for (call, role) in [("first", "identifier"), ("second", "category")] {
        yaml = yaml.replacen(
            "../compositions/outer.comp.yaml",
            &format!("../compositions/{call}.comp.yaml"),
            1,
        );
        let wrapper = OUTER
            .replace("name: outer", &format!("name: {call}"))
            .replace("./inner.comp.yaml", &format!("./inner_{call}.comp.yaml"));
        std::fs::write(bodies.join(format!("{call}.comp.yaml")), wrapper).unwrap();
        let child = INNER
            .replace("name: inner", &format!("name: inner_{call}"))
            .replace(
                "name: shape",
                &format!("name: shape\n    field_roles: {{amount: {role}}}"),
            );
        std::fs::write(bodies.join(format!("inner_{call}.comp.yaml")), child).unwrap();
    }
    let plan = parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root, "pipelines"))
        .unwrap();
    assert_eq!(
        plan.debug_field_roles(&shape("second").address)["amount"],
        FieldRole::Category
    );
    assert_eq!(
        plan.debug_field_roles(&shape("first").address)["amount"],
        FieldRole::Identifier
    );
}
