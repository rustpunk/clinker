//! Per-record input-schema check for executor arms.
//!
//! Every operator enters the executor arm with an `expected: SharedStorage<Schema>`
//! stamped at plan-compile time on the `PlanNode`. Records arriving from
//! upstream carry their own `SharedStorage<Schema>` — in the steady state (same
//! upstream handing identical handles) the fast path is a `SharedStorage::ptr_eq`
//! pointer compare (sub-nanosecond under branch prediction). On
//! ptr-mismatch we fall back to structural equality over the column
//! lists; any divergence surfaces as `E314` (`PipelineError::SchemaMismatch`).
//!
//! Runs per record, not amortized on an operator-state flag: streaming
//! drift surfaces (IPC boundaries, spill rehydrate, streaming restart)
//! can smuggle an arity shift after the first record, and the branch
//! predictor collapses the happy path cost to effectively zero.

use clinker_record::owned_storage::SharedStorage;
#[cfg(test)]
use std::sync::Arc;

use clinker_record::Schema;

use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode};
use petgraph::Direction;
use petgraph::graph::NodeIndex;

use super::dispatch::ExecutorContext;

/// Column contract for a single-input reader. During replay a producer may
/// publish a narrower layout than its logical output. Derive the exact
/// expected columns from the plan, independently of the records being
/// checked. Only Transforms and single-output calls can pass on a projection:
/// other operators demand the whole row.
pub(super) fn expected_input_schema(
    ctx: &ExecutorContext<'_>,
    dag: &ExecutionPlanDag,
    reader: NodeIndex,
) -> Option<SharedStorage<Schema>> {
    let expected = dag.graph[reader].expected_input_schema_in(dag)?;
    if !ctx.in_deferred_dispatch {
        return Some(expected.clone());
    }

    let mut graph = &dag.graph;
    let mut regions = &dag.deferred_regions;
    let mut node = graph
        .neighbors_directed(reader, Direction::Incoming)
        .next()?;
    let mut transforms = Vec::new();
    loop {
        match &graph[node] {
            PlanNode::Composition { body, .. } => {
                let Some(body) = ctx.composition_bodies.get(body) else {
                    break;
                };
                if body.output_port_to_node_idx.len() != 1 {
                    break;
                }
                graph = &body.graph;
                regions = &body.deferred_regions;
                node = body.output_port_to_node_idx[0];
            }
            PlanNode::Transform {
                resolved: Some(program),
                ..
            } => {
                let Some(input) = graph.neighbors_directed(node, Direction::Incoming).next() else {
                    break;
                };
                transforms.push(&program.typed.program.statements);
                node = input;
            }
            PlanNode::Aggregation { output_schema, .. } => {
                let Some(region) = regions.get(&node) else {
                    break;
                };
                if region.producer != node
                    || region.buffer_schema.len() >= output_schema.column_count()
                {
                    break;
                }
                // Match EmittedLayout: overwrites stay in place and new
                // fields append in program order. Never accept an arbitrary
                // subset of the wide schema.
                let mut fields: indexmap::IndexSet<&str> =
                    region.buffer_schema.iter().map(String::as_str).collect();
                for statements in transforms.into_iter().rev() {
                    cxl::ast::for_each_field_emit(statements, &mut |name, _| {
                        fields.insert(name);
                    });
                }
                return Some(
                    fields
                        .into_iter()
                        .collect::<clinker_record::SchemaBuilder>()
                        .build(),
                );
            }
            _ => break,
        }
    }
    Some(expected.clone())
}

/// Validate that `actual` matches `expected`. Fast-path is `SharedStorage::ptr_eq`;
/// structural fallback compares the column-name lists. Any divergence
/// raises `E314`.
pub fn check_input_schema(
    expected: &SharedStorage<Schema>,
    actual: &SharedStorage<Schema>,
    operator_name: &str,
    operator_kind: &'static str,
    upstream_name: &str,
) -> Result<(), PipelineError> {
    if SharedStorage::ptr_eq(expected, actual) {
        return Ok(());
    }
    // Empty expected acts as "no expected schema" — produced by
    // `output_schema_in` for body-root row-preserving variants whose
    // input is a port-seeded record stream rather than a graph
    // upstream. Skipping the check here avoids false E314 on the
    // single legitimate body-context case; mismatches still surface
    // when the operator carries a real `expected` Arc.
    if expected.column_count() == 0 {
        return Ok(());
    }
    if expected.columns() == actual.columns() {
        return Ok(());
    }
    Err(PipelineError::SchemaMismatch {
        expected: expected.clone(),
        actual: actual.clone(),
        operator_name: operator_name.to_string(),
        operator_kind,
        upstream_name: upstream_name.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_record::Schema;

    fn s(cols: &[&str]) -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(
            cols.iter().map(|c| (*c).into()).collect(),
        )))
    }

    #[test]
    fn ptr_eq_fast_path_passes() {
        let schema = s(&["a", "b"]);
        assert!(check_input_schema(&schema, &schema, "op", "transform", "src").is_ok());
    }

    #[test]
    fn structural_eq_fallback_passes() {
        let a = s(&["a", "b"]);
        let b = s(&["a", "b"]);
        assert!(!SharedStorage::ptr_eq(&a, &b));
        assert!(check_input_schema(&a, &b, "op", "transform", "src").is_ok());
    }

    #[test]
    fn diverging_columns_raise_e314() {
        let expected = s(&["a", "b"]);
        let actual = s(&["a", "c"]);
        let err =
            check_input_schema(&expected, &actual, "my_op", "transform", "upstream").unwrap_err();
        let rendered = err.to_string();
        assert!(rendered.starts_with("E314"));
        assert!(rendered.contains("my_op"));
        assert!(rendered.contains("transform"));
        assert!(rendered.contains("upstream"));
        assert!(rendered.contains("a@0"));
        assert!(rendered.contains("b@1"));
        assert!(rendered.contains("c@1"));
    }

    #[test]
    fn diverging_arity_raises_e314() {
        let expected = s(&["a", "b", "c"]);
        let actual = s(&["a", "b"]);
        let err = check_input_schema(&expected, &actual, "op", "merge", "up").unwrap_err();
        let rendered = err.to_string();
        assert!(rendered.contains("E314"));
        assert!(rendered.contains("expected 3 columns"));
        assert!(rendered.contains("record has 2 columns"));
    }
}
