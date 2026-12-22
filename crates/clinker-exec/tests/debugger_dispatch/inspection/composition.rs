use super::*;

fn compile_calls(second_input: &str) -> CompiledPlan {
    calls_with_body(
        second_input,
        "  - type: transform\n    name: shape\n    input: inp\n    config: { cxl: 'emit n = n * 3' }",
    )
}

fn calls_with_body(second_input: &str, body: &str) -> CompiledPlan {
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path();
    std::fs::write(
        root.join("outer.comp.yaml"),
        r#"
_compose:
  name: outer
  inputs:
    inp:
      schema: [{ name: n, type: int }]
  outputs: { out: nested }
  config_schema: {}
nodes:
  - type: composition
    name: nested
    input: inp
    use: ./inner.comp.yaml
    inputs: { inp: inp }
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("inner.comp.yaml"),
        r#"
_compose:
  name: inner
  inputs:
    inp:
      schema: [{ name: n, type: int }]
  outputs: { out: shape }
  config_schema: {}
nodes:
BODY
"#
        .replace("BODY", body),
    )
    .unwrap();
    let yaml = r#"
pipeline:
  name: debug_calls
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{ name: n, type: int }] }
  - type: transform
    name: add
    input: orders
    config: { cxl: 'emit n = n + 10' }
  - type: composition
    name: first
    input: orders
    use: ./outer.comp.yaml
    inputs: { inp: orders }
  - type: composition
    name: second
    input: SECOND_INPUT
    use: ./outer.comp.yaml
    inputs: { inp: SECOND_INPUT }
  - type: sink
    name: left
    input: first
    config: { name: left, type: csv, path: left.csv }
  - type: sink
    name: right
    input: second
    config: { name: right, type: csv, path: right.csv }
"#
    .replace("SECOND_INPUT", second_input);
    parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root, "."))
        .unwrap()
}

fn selected<T>(
    plan: &CompiledPlan,
    call: &str,
    phase: Phase,
    f: impl FnOnce(Cut<'_>) -> T,
) -> Result<T, CutError> {
    select_node(plan, call, phase, "shape", None, f)
}

fn select_node<T>(
    plan: &CompiledPlan,
    call: &str,
    phase: Phase,
    node: &str,
    port: Option<Port>,
    f: impl FnOnce(Cut<'_>) -> T,
) -> Result<T, CutError> {
    let vars = Default::default();
    let observed = plan.debug_observation_identity(&vars).unwrap();
    let policy = Policy {
        virtual_inputs: vec![AuthoredNodeAddress::new(&[], "orders")],
    };
    let cut = plan.preview_cut(Request {
        observed: &observed,
        variables: &vars,
        policy: &policy,
        target: Selector {
            address: AuthoredNodeAddress::new(&[call.into(), "nested".into()], node),
            port,
        },
        phase,
        capture: Capture::Record,
        limits: Limits {
            sources: NonZeroU64::MIN,
            scan: NonZeroU64::new(1000).unwrap(),
            rows: NonZeroU64::new(4000).unwrap(),
            bytes: NonZeroU64::new(1 << 20).unwrap(),
        },
    })?;
    Ok(f(cut))
}

fn capture(cut: Cut<'_>, data: &[Record]) -> RetainedExecution {
    let root = tempfile::tempdir().unwrap();
    let policy = RunPolicy::new(
        NonZeroUsize::MIN,
        PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
    );
    let layouts = match cut.request().phase {
        Phase::Before => &cut.terminals()[0].input_layouts,
        Phase::After => &cut.steps().last().unwrap().input_layouts,
    };
    assert_eq!(layouts.len(), 2);
    let execution = policy
        .dispatch_virtual_cut(
            cut,
            Snapshot {
                completion: Ok(()),
                source: &AuthoredNodeAddress::new(&[], "orders"),
                revision: [7; 32],
                rows: data,
            },
            Resources {
                budget: Arc::new(MemoryArbitrator::with_policy(
                    16384,
                    0.8,
                    0.6,
                    Box::new(NoOpPolicy),
                )),
                root: root.path(),
                cancel: ShutdownToken::detached(),
            },
            &mut [0; 4096],
        )
        .unwrap();
    held(execution)
}

#[test]
fn repeated_nested_calls_follow_their_own_inputs_and_match_production() {
    let plan = compile_calls("add");
    let data = snapshot_rows(&plan, &[2, 1, 0]);
    let readers = HashMap::from([(
        "orders".to_owned(),
        single_file_reader("orders.csv", Box::new(Cursor::new(b"n\n2\n1\n0\n"))),
    )]);
    let sinks: [Sink; 2] = Default::default();
    let writers: HashMap<_, _> = ["left", "right"]
        .into_iter()
        .zip(&sinks)
        .map(|(name, sink)| {
            (
                name.to_owned(),
                Box::new(sink.clone()) as Box<dyn Write + Send>,
            )
        })
        .collect();
    PipelineExecutor::run_plan_with_readers_writers(
        &plan,
        readers,
        writers,
        &PipelineRunParams::default(),
    )
    .unwrap();
    for (i, call) in ["first", "second"].into_iter().enumerate() {
        let csv = String::from_utf8(sinks[i].0.lock().unwrap().clone()).unwrap();
        let production: Vec<_> = csv.lines().skip(1).collect();
        assert_eq!(production, [["6", "3", "0"], ["36", "33", "30"]][i]);
        for phase in [Phase::Before, Phase::After] {
            let mut handle = selected(&plan, call, phase, |cut| capture(cut, &data)).unwrap();
            selected(&plan, call, phase, |cut| {
                retained::verify(&mut handle, cut, |_| {})
            })
            .unwrap()
            .unwrap();
            selected(&plan, ["second", "first"][i], phase, |cut| {
                assert_eq!(
                    check_cut(&mut handle, cut, &data, |_| {}),
                    Err(Failure::Session(Access::Invalid))
                );
            })
            .unwrap();
            selected(&plan, call, phase, |cut| {
                let shown = visible(&mut handle, &cut);
                match phase {
                    Phase::Before => assert_eq!(shown, [["2", "1", "0"], ["12", "11", "10"]][i]),
                    Phase::After => assert_eq!(shown, production),
                }
                check_cut(&mut handle, cut, &data, |_| {}).unwrap();
            })
            .unwrap();
        }
    }
}

#[test]
fn previous_composition_output_still_requires_separate_planner_support() {
    let plan = compile_calls("first");
    for phase in [Phase::Before, Phase::After] {
        assert!(matches!(
            selected(&plan, "second", phase, |_| ()),
            Err(CutError::Unsupported(..))
        ));
    }
}

#[test]
fn equal_sibling_inputs_do_not_make_handles_interchangeable() {
    let plan = compile_calls("orders");
    let data = snapshot_rows(&plan, &[2]);
    for phase in [Phase::Before, Phase::After] {
        let mut handle = selected(&plan, "first", phase, |cut| capture(cut, &data)).unwrap();
        selected(&plan, "second", phase, |cut| {
            let mut display = [8; 4096];
            assert!(matches!(
                handle.inspect(
                    request(
                        &cut,
                        0,
                        &[Grant {
                            terminal: 0,
                            field: "n"
                        }]
                    ),
                    &ShutdownToken::detached(),
                    &mut [0; 4096],
                    &mut display
                ),
                Err(Access::Invalid)
            ));
            assert_eq!(display, [0; 4096]);
            assert_eq!(
                check_cut(&mut handle, cut, &data, |_| {}),
                Err(Failure::Session(Access::Invalid))
            );
        })
        .unwrap();
        selected(&plan, "first", phase, |cut| {
            check_cut(&mut handle, cut, &data, |_| {})
        })
        .unwrap()
        .unwrap();
    }
}

#[test]
fn nested_route_only_exposes_the_selected_port() {
    let plan = calls_with_body(
        "add",
        r#"  - type: route
    name: pick
    input: inp
    config:
      conditions: {found: 'n > 1'}
      default: remaining
  - type: transform
    name: shape
    input: pick.found
    config: { cxl: 'emit n = n * 3' }"#,
    );
    let data = snapshot_rows(&plan, &[2, 1, 0]);
    for phase in [Phase::Before, Phase::After] {
        let port = (phase == Phase::After).then(|| Port::Output("found".into()));
        let mut handle = select_node(&plan, "first", phase, "pick", port.clone(), |cut| {
            capture(cut, &data)
        })
        .unwrap();
        select_node(&plan, "first", phase, "pick", port, |cut| {
            let shown = visible(&mut handle, &cut);
            match phase {
                Phase::Before => assert_eq!(shown, ["2", "1", "0"]),
                Phase::After => {
                    assert_eq!(shown, ["2"]);
                    assert!(matches!(
                        handle.inspect(
                            request(&cut, 1, &[]),
                            &ShutdownToken::detached(),
                            &mut [0; 4096],
                            &mut [0; 4096]
                        ),
                        Err(Access::Denied)
                    ));
                }
            }
            check_cut(&mut handle, cut, &data, |_| {}).unwrap();
        })
        .unwrap();
    }
}
