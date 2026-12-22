//! Exercise the shared rule evaluator before any display projection.
use super::*;
use crate::executor::debugger::transcript::{self, Atom, Event, Origin, Position, Role};
use clinker_plan::config::{CompileContext, parse_config};
use clinker_plan::plan::{EntityRef, PlanNodeId};
use cxl::eval::StableEvalContext;

const RULES: &str = r#"
pipeline:
  name: orders
nodes:
  - type: source
    name: items
    config:
      name: items
      type: csv
      path: items.csv
      schema:
        - {name: total, type: int}
        - {name: state, type: string}
  - type: reshape
    name: review
    input: items
    config:
      partition_by: []
      order_by: [{field: total, order: asc}]
      rules:
        - name: high
          when: "total >= 500"
          mutate:
            set: {state: "'reviewed'"}
          synthesize:
            copy_from: trigger
            overrides: {state: "'child'"}
        - name: again
          when: "total >= 500"
          synthesize:
            copy_from: trigger
            overrides: {state: "'child'"}
  - type: sink
    name: out
    input: review
    config: {name: out, type: csv, path: out.csv}
"#;

fn evaluate(yaml: &str, conflict: bool) -> Vec<(Record, (SourceRowId, Option<u64>))> {
    let plan = parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    let PlanNode::Reshape {
        name,
        output_schema,
        order_by,
        compiled_rules,
        ..
    } = plan
        .dag()
        .graph
        .node_weights()
        .find(|node| node.name() == "review")
        .unwrap()
    else {
        panic!()
    };
    let schema =
        SharedStorage::from_arc(Arc::new(Schema::new(vec!["total".into(), "state".into()])));
    // Identical values and origins can be produced by upstream fan-out.
    let id = SourceRowId::first(PlanNodeId::new(0));
    let mut input =
        [(500, Some(9)), (499, Some(3)), (500, Some(7)), (500, None)].map(|(v, parent)| {
            (
                Record::new(
                    schema.clone(),
                    vec![Value::Integer(v), Value::from("pending")],
                ),
                (id, parent),
            )
        });
    let fields: Vec<_> = order_by.iter().map(SortField::from).collect();
    order_group(&mut input, &fields, &mut None);
    let stable = StableEvalContext::test_default();
    let mut out = Vec::new();
    let rejection = process_group(
        &EvalContext::test_default_borrowed(&stable),
        name,
        &mut build_rules(compiled_rules),
        output_schema,
        Vec::from(input),
        &mut out,
    )
    .unwrap();
    assert_eq!(rejection.is_some(), conflict);
    out
}

#[test]
fn trigger_and_audit_survive_private_frames() {
    let output = evaluate(RULES, false);
    let expected = [
        Some(3),
        Some(9),
        Some(7),
        None,
        Some(9),
        Some(7),
        None,
        Some(9),
        Some(7),
        None,
    ];
    assert_eq!(output.len(), expected.len());
    let mut frames = Vec::new();
    let mut scratch = [0; 4096];
    for (i, (record, (id, parent))) in output.iter().enumerate() {
        let position = Position {
            sequence: 10 + i as u64,
            port: 1,
            parent: *parent,
        };
        let origin = Origin {
            source: 0,
            ordinal: id.ordinal(),
        };
        let used = transcript::encode(&mut scratch, position, Event::Row(origin, record)).unwrap();
        frames.push(scratch[..used].to_vec());
    }
    crate::executor::debugger::store::check_spilled_rows(
        &frames,
        output[0].0.schema(),
        |i, actual, source, fields, record| {
            assert_eq!(actual.sequence, 10 + i as u64);
            assert_eq!(actual.parent, expected[i]);
            assert_eq!(source.ordinal, 1);
            let audit = |name: &str, expected: Atom<'_>| {
                let mut entry = fields.clone().find(|v| v.name == name).unwrap();
                assert!(entry.role == Role::ReshapeAudit);
                assert!(entry.atoms.next() == Some(expected));
            };
            audit(RESHAPE_SYNTHETIC_COLUMN, Atom::Bool(i >= 4));
            audit(
                RESHAPE_SYNTHESIZED_BY_COLUMN,
                Atom::String(match i {
                    4..=6 => "review:high",
                    7..=9 => "review:again",
                    _ => "",
                }),
            );
            audit(
                RESHAPE_MUTATED_BY_COLUMN,
                Atom::String(if matches!(i, 1..=3) {
                    "review:high"
                } else {
                    ""
                }),
            );
            let state = match i {
                1..=3 => "reviewed",
                0 => "pending",
                _ => "child",
            };
            assert_eq!(record.get("state"), Some(&Value::from(state)));
        },
    );
}

#[test]
fn later_conflict_discards_staged_children_and_links() {
    let conflict = RULES.replace(
        "name: again",
        "name: again\n          mutate:\n            set: {state: \"'duplicate'\"}",
    );
    assert!(evaluate(&conflict, true).is_empty());
}
