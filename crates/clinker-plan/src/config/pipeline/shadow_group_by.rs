//! Auto-extending strict `PlanNode::Aggregation.group_by` with `$ck.<field>` shadow columns.

use clinker_record::owned_storage::SharedStorage;
use std::collections::HashMap;

/// Auto-extend every strict `PlanNode::Aggregation.group_by` with the
/// `$ck.<field>` shadow column when the user-declared correlation-key
/// field is already listed AND the parent's lattice carries that CK
/// field. Engine-internal namespace stays out of user YAML; the
/// engine routes frozen identity through the aggregation key by
/// construction.
///
/// Walks the top-level DAG once, mutating each Aggregation in place:
/// - `config.group_by` gains the shadow column at the tail.
/// - `compiled.group_by_fields` and `compiled.group_by_indices`
///   gain the corresponding upstream-schema position.
/// - `output_schema` is rebuilt to carry the shadow column with
///   engine-stamp metadata so writers, projection, and downstream
///   consumers can identify it as engine-stamped.
///
/// Relaxed aggregates (whose `group_by` omits a parent CK field) are left
/// alone, also when they group by some of the fields of a compound key.
/// Their rows hold records of several correlation groups, so no shadow
/// column can identify them; the synthetic `$ck.aggregate.<name>` column
/// does, added by `propagate_aggregate` at bind-schema time and lowered onto
/// the `PlanNode::Aggregation.output_schema` via `schema_from_bound`. A
/// shadow column would also split the author's groups wherever the grouped
/// field was rewritten, and widen the `output_schema` after the deferred
/// region fixed the columns its rows carry.
///
/// Body mini-DAGs go through
/// [`extend_aggregate_group_by_with_shadow_in_body`] which derives
/// each aggregate's parent CK set inline because composition bodies
/// don't carry a `node_properties` side table.
pub(super) fn extend_aggregate_group_by_with_shadow(
    dag: &mut crate::plan::execution::ExecutionPlanDag,
) {
    use petgraph::graph::NodeIndex;

    // Precompute parent ck_set per aggregate so the in-place mutation
    // below does not need to peek into `node_properties` while holding
    // a mutable borrow on `graph`.
    let parent_ck_set: HashMap<NodeIndex, std::collections::BTreeSet<String>> = dag
        .graph
        .node_indices()
        .filter_map(|idx| {
            if !matches!(
                &dag.graph[idx],
                crate::plan::execution::PlanNode::Aggregation { .. }
            ) {
                return None;
            }
            let ck_set = dag
                .graph
                .neighbors_directed(idx, petgraph::Direction::Incoming)
                .next()
                .and_then(|p| dag.node_properties.get(&p))
                .map(|p| p.ck_set.clone())
                .unwrap_or_default();
            Some((idx, ck_set))
        })
        .collect();
    extend_aggregate_group_by_with_shadow_for_graph(&mut dag.graph, &parent_ck_set);
}

fn extend_aggregate_group_by_with_shadow_for_graph(
    graph: &mut petgraph::graph::DiGraph<
        crate::plan::execution::PlanNode,
        crate::plan::execution::PlanEdge,
    >,
    parent_ck_set: &HashMap<petgraph::graph::NodeIndex, std::collections::BTreeSet<String>>,
) {
    use clinker_record::{FieldMetadata, Schema, SchemaBuilder};
    use petgraph::Direction;
    use petgraph::graph::NodeIndex;
    use std::sync::Arc;

    struct ShadowAppend {
        shadow_name: String,
        source_field: String,
        upstream_pos: u32,
    }

    fn upstream_schema(
        graph: &petgraph::graph::DiGraph<
            crate::plan::execution::PlanNode,
            crate::plan::execution::PlanEdge,
        >,
        mut idx: NodeIndex,
    ) -> Option<SharedStorage<Schema>> {
        loop {
            let upstream = graph.neighbors_directed(idx, Direction::Incoming).next()?;
            if let Some(s) = graph[upstream].stored_output_schema() {
                return Some(s.clone());
            }
            idx = upstream;
        }
    }

    // The relaxed aggregate's synthetic `$ck.aggregate.<name>` column
    // is added by `propagate_aggregate` at bind_schema time, then
    // travels into the lowered `output_schema` through
    // `lower_node_to_plan_node`'s `schema_from_bound`. This pass only
    // needs to handle the strict source-CK shadow shape — appending
    // `$ck.<field>` to `output_schema`, `config.group_by`, and the
    // compiled group-key projection so the runtime stamps each row
    // with the upstream source's CK field at the aggregator hot loop.
    let mut work: Vec<(NodeIndex, Vec<ShadowAppend>)> = Vec::new();
    for idx in graph.node_indices() {
        let group_by = match &graph[idx] {
            crate::plan::execution::PlanNode::Aggregation { config, .. } => config.group_by.clone(),
            _ => continue,
        };
        let Some(ck_fields) = parent_ck_set.get(&idx) else {
            continue;
        };
        if crate::plan::execution::group_by_omits_any_ck_field(&group_by, ck_fields) {
            continue;
        }
        let mut to_append: Vec<ShadowAppend> = Vec::new();
        for ck_field in ck_fields {
            let shadow = format!("$ck.{ck_field}");
            let user_present = group_by.iter().any(|f| f == ck_field);
            let shadow_present = group_by.iter().any(|f| f == &shadow);
            if !user_present || shadow_present {
                continue;
            }
            let Some(input_schema) = upstream_schema(graph, idx) else {
                continue;
            };
            let Some(upstream_idx) = input_schema.index(&shadow) else {
                continue;
            };
            to_append.push(ShadowAppend {
                shadow_name: shadow,
                source_field: ck_field.clone(),
                upstream_pos: upstream_idx as u32,
            });
        }
        if !to_append.is_empty() {
            work.push((idx, to_append));
        }
    }

    for (idx, to_append) in work {
        let crate::plan::execution::PlanNode::Aggregation {
            config,
            compiled,
            output_schema,
            ..
        } = &mut graph[idx]
        else {
            continue;
        };

        let compiled_mut = Arc::make_mut(compiled);
        for entry in &to_append {
            config.group_by.push(entry.shadow_name.clone());
            compiled_mut.group_by_fields.push(entry.shadow_name.clone());
            compiled_mut.group_by_indices.push(entry.upstream_pos);
        }

        let mut builder =
            SchemaBuilder::with_capacity(output_schema.column_count() + to_append.len());
        for (i, col) in output_schema.columns().iter().enumerate() {
            match output_schema.field_metadata(i) {
                Some(meta) => builder = builder.with_field_meta(col.clone(), meta.clone()),
                None => builder = builder.with_field(col.clone()),
            }
        }
        for entry in &to_append {
            builder = builder.with_field_meta(
                entry.shadow_name.clone(),
                FieldMetadata::source_correlation(entry.source_field.as_str()),
            );
        }
        *output_schema = builder.build();
    }
}

/// Body-graph variant. Walks the body mini-DAG and derives each
/// aggregate's parent ck_set by inspecting the upstream node's
/// `output_schema` for `$ck.<field>` columns, since body mini-DAGs do
/// not maintain a `node_properties` side table.
pub(super) fn extend_aggregate_group_by_with_shadow_in_body(
    body: &mut crate::plan::composition_body::BoundBody,
) {
    use clinker_record::FieldMetadata;
    use petgraph::Direction;
    use petgraph::graph::NodeIndex;

    let mut parent_ck_set: HashMap<NodeIndex, std::collections::BTreeSet<String>> = HashMap::new();
    for idx in body.graph.node_indices() {
        if !matches!(
            &body.graph[idx],
            crate::plan::execution::PlanNode::Aggregation { .. }
        ) {
            continue;
        }
        let mut ck: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        let mut cursor = idx;
        while let Some(upstream) = body
            .graph
            .neighbors_directed(cursor, Direction::Incoming)
            .next()
        {
            if let Some(schema) = body.graph[upstream].stored_output_schema() {
                for (i, col) in schema.columns().iter().enumerate() {
                    if matches!(
                        schema.field_metadata(i),
                        Some(FieldMetadata::SourceCorrelation { .. }),
                    ) && let Some(field) = col.strip_prefix("$ck.")
                    {
                        ck.insert(field.to_string());
                    }
                }
                break;
            }
            cursor = upstream;
        }
        parent_ck_set.insert(idx, ck);
    }
    extend_aggregate_group_by_with_shadow_for_graph(&mut body.graph, &parent_ck_set);
}
