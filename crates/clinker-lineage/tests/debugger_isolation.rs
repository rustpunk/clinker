#![cfg(feature = "debugger")]

use clinker_lineage::{column_lineage_local_diagnostic_paths, variable_lineage};
use clinker_plan::config::{CompileContext, composition::AuthoredNodeAddress, parse_config};
use clinker_plan::plan::EffectiveRuntimeVariables;
use clinker_plan::plan::debugger::{
    Port, Selector,
    cut::{Capture, Limits, Operation, Phase, Policy, Request},
};
use std::{num::NonZeroU64, path::Path};

const PIPELINE: &str = r#"
pipeline:
  name: orders
  vars:
    fee: { type: int, default: 5 }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: amount, type: int }
  - type: route
    name: split
    input: orders
    config:
      mode: exclusive
      conditions: { big: 'amount > 100' }
      default: small
  - type: transform
    name: charge
    input: split.big
    config: { cxl: 'emit total = amount + $vars.fee' }
  - type: sink
    name: invoice
    input: charge
    config: { name: invoice, type: csv, path: invoice.csv }
  - type: sink
    name: retail
    input: split.small
    config: { name: retail, type: csv, path: retail.csv }
"#;

fn address(name: &str) -> AuthoredNodeAddress {
    AuthoredNodeAddress::new(&[], name)
}

#[test]
fn route_cuts_keep_virtual_inputs_and_capture_terminals_out_of_authored_lineage() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let plan = parse_config(PIPELINE)
        .unwrap()
        .compile(&CompileContext::new(&root))
        .unwrap();
    let columns = column_lineage_local_diagnostic_paths(&plan, &root);
    assert_eq!(columns.inputs.len(), 1);
    assert!(Path::new(&columns.inputs[0].name).ends_with("orders.csv"));
    assert_eq!(columns.outputs.len(), 2);
    for (file, field) in [("invoice.csv", "total"), ("retail.csv", "amount")] {
        let output = columns
            .outputs
            .iter()
            .find(|o| Path::new(&o.dataset.name).ends_with(file))
            .unwrap();
        let inputs = &output.facet.fields[field].input_fields;
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].field, "amount");
        assert_eq!(inputs[0].name, columns.inputs[0].name);
    }
    let reads = variable_lineage(&plan);
    assert_eq!(reads.reads.len(), 1);
    assert_eq!(reads.reads[0].node, "charge");

    let authored = || {
        plan.debug_boundaries()
            .into_iter()
            .map(|b| (b.address, b.id))
            .collect::<Vec<_>>()
    };
    let original = authored();
    assert_eq!(original.len(), 5);
    for name in ["orders", "split", "charge", "invoice", "retail"] {
        assert!(original.iter().any(|(a, _)| a == &address(name)));
    }

    let mut variables = EffectiveRuntimeVariables::default();
    variables
        .static_vars
        .insert("fee".into(), clinker_record::Value::Integer(5));
    let observed = plan.debug_observation_identity(&variables).unwrap();
    let policy = Policy {
        virtual_inputs: vec![address("orders")],
    };
    for (phase, port) in [
        (Phase::Before, None),
        (Phase::After, Some(Port::Output("small".into()))),
    ] {
        let cut = plan
            .preview_cut(Request {
                observed: &observed,
                variables: &variables,
                policy: &policy,
                target: Selector {
                    address: address("split"),
                    port,
                },
                phase,
                capture: Capture::Sample,
                limits: Limits {
                    sources: NonZeroU64::MIN,
                    scan: 100.try_into().unwrap(),
                    rows: 20.try_into().unwrap(),
                    bytes: 1024.try_into().unwrap(),
                },
            })
            .unwrap();
        assert!(matches!(cut.steps()[0].operation, Operation::Virtual(_)));
        for step in cut.steps() {
            assert!(original.contains(&(step.boundary.address.clone(), step.boundary.id)));
        }
        let producers = cut
            .terminals()
            .iter()
            .map(|t| {
                (
                    t.producer.address.clone(),
                    t.producer.port.as_deref(),
                    t.visible,
                )
            })
            .collect::<Vec<_>>();
        match phase {
            Phase::Before => assert_eq!(producers, [(address("orders"), None, true)]),
            Phase::After => assert_eq!(
                producers,
                [
                    (address("split"), Some("big"), false),
                    (address("split"), Some("small"), true)
                ]
            ),
        }
        assert_eq!(authored(), original);
        assert_eq!(column_lineage_local_diagnostic_paths(&plan, &root), columns);
        assert_eq!(variable_lineage(&plan), reads);
    }
}
