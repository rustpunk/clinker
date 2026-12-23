//! Inspect authored boundaries on a single immutable compilation.
//!
//! Resolving a selector grants no execution or replay capability. Discard
//! borrowed descriptors on recompile and resolve the authored selector again.

pub mod cut;
mod replay;
pub use replay::{ReplayEligibility, ReplayRequirement, check_combine};

use super::execution::{DependencyType, PlanEdge, PlanNode};
use super::{
    BoundBody, CompiledPlan, EffectiveRuntimeVariables, PlanNodeId, Row, SemanticFingerprint,
};
use crate::config::composition::AuthoredNodeAddress;
use clinker_core_types::span::Span;
use petgraph::graph::{DiGraph, NodeIndex};
use petgraph::visit::EdgeRef;
use serde::{Deserialize, Serialize};

/// A durable authored location. An absent port selects the whole node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selector {
    /// Includes every enclosing call site, outermost first.
    pub address: AuthoredNodeAddress,
    /// Exact port and direction when narrowing a selection.
    pub port: Option<Port>,
}

/// Direction is part of identity even when both sides have the same name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Port {
    /// Named ingress.
    Input(String),
    /// Named egress.
    Output(String),
}

/// A selection must resolve uniquely on the current compilation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveError {
    /// The node or a containing call no longer exists.
    NotFound,
    /// More than one match exists in the selected scope.
    Ambiguous,
    /// The node exists but the requested port or direction does not.
    UnknownPort,
    /// A previously observed plan or its effective variables changed.
    StalePlan,
    /// The compiled plan could not establish a canonical identity.
    IdentityUnavailable,
}

/// A port's schema belongs to the selected compilation.
#[derive(Debug)]
pub struct BoundaryPort<'a> {
    /// Named port or verified Combine input alias. Positional inputs have no selector.
    pub name: Option<&'a str>,
    /// Absent when a compiled row cannot be established.
    pub row: Option<&'a Row>,
}

/// Read-only metadata. The ID and YAML span are compilation-local.
#[derive(Debug)]
pub struct Boundary<'a> {
    /// Durable selector base.
    pub address: AuthoredNodeAddress,
    /// Local handle, never a cross-plan identity.
    pub id: PlanNodeId,
    /// Compiled operator kind.
    pub kind: &'static str,
    /// Original authored location.
    pub span: Span,
    /// Data inputs, excluding ordering-only dependencies.
    pub inputs: Vec<BoundaryPort<'a>>,
    /// Named or ordinary outputs, including unconsumed branches.
    pub outputs: Vec<BoundaryPort<'a>>,
    /// Operator-local requirements, independent of the selected output.
    pub replay: ReplayEligibility,
}

impl Boundary<'_> {
    /// Return (input, output) schema membership for a host-authorized bare name.
    ///
    /// The host must authorize the name before calling. This inspects compiled
    /// schemas only and says nothing about values or whether a record was emitted.
    /// `None` selects only an unnamed output. Unbound, open, hidden or ambiguous
    /// membership and non-unary inputs yield no answer.
    pub fn field_membership(&self, output: Option<&str>, field: &str) -> Option<(bool, bool)> {
        let [input] = self.inputs.as_slice() else {
            return None;
        };
        if field.is_empty() || field.starts_with('$') || field.contains('.') {
            return None;
        }
        let mut outputs = self.outputs.iter().filter(|port| port.name == output);
        let selected = outputs.next()?;
        if outputs.next().is_some() {
            return None;
        }

        // Row::lookup treats hidden carried columns as unknown. They cannot
        // establish absence, so inspect the physical names and marks together.
        let membership = |row: &Row| {
            if !matches!(row.tail, super::RowTail::Closed) {
                return None;
            }
            let mut matches = row.field_names().filter(|key| key.name.as_ref() == field);
            let Some(key) = matches.next() else {
                return Some(false);
            };
            (key.qualifier.is_none() && matches.next().is_none() && row.is_nameable(key))
                .then_some(true)
        };
        Some((membership(input.row?)?, membership(selected.row?)?))
    }
}

struct Scope<'a> {
    plan: &'a CompiledPlan,
    graph: &'a DiGraph<PlanNode, PlanEdge>,
    body: Option<&'a BoundBody>,
}

impl<'a> Scope<'a> {
    fn root(plan: &'a CompiledPlan) -> Self {
        Self {
            plan,
            graph: &plan.dag().graph,
            body: None,
        }
    }

    fn child(&self, node: &PlanNode) -> Option<Self> {
        let PlanNode::Composition { body, .. } = node else {
            return None;
        };
        let body = self.plan.body_of(*body)?;
        Some(Self {
            plan: self.plan,
            graph: &body.graph,
            body: Some(body),
        })
    }

    fn authored(&self) -> impl Iterator<Item = NodeIndex> + '_ {
        self.graph.node_indices().filter(|&idx| {
            let node = &self.graph[idx];
            node.span() != Span::SYNTHETIC
                && !matches!(
                    node,
                    PlanNode::Sort { .. } | PlanNode::CorrelationCommit { .. }
                )
                && self
                    .body
                    .is_none_or(|body| body.port_name_to_node_idx.get(node.name()) != Some(&idx))
        })
    }

    fn find(&self, name: &str) -> Result<NodeIndex, ResolveError> {
        let mut matches = self
            .authored()
            .filter(|&idx| self.graph[idx].name() == name);
        let idx = matches.next().ok_or(ResolveError::NotFound)?;
        if matches.next().is_some() {
            return Err(ResolveError::Ambiguous);
        }
        Ok(idx)
    }

    fn output(&self, idx: NodeIndex, port: Option<&str>) -> Option<&'a Row> {
        let node = &self.graph[idx];
        if let PlanNode::Composition { body, .. } = node {
            let rows = &self.plan.body_of(*body)?.output_port_rows;
            return match port {
                Some(name) => rows.get(name),
                None => rows.first().map(|(_, row)| row),
            };
        }
        match self.body {
            Some(body) => body.body_rows.get(node.name()),
            None => self.plan.output_row(node.name()),
        }
    }

    fn describe(&self, idx: NodeIndex, calls: &[String]) -> Boundary<'a> {
        let node = &self.graph[idx];
        let incoming = || {
            self.graph
                .edges_directed(idx, petgraph::Incoming)
                .filter(|edge| matches!(edge.weight().dependency_type, DependencyType::Data))
        };
        let mut inputs = incoming()
            .map(|edge| BoundaryPort {
                name: edge.weight().port.as_deref(),
                row: self.output(edge.source(), edge.weight().producer_port.as_deref()),
            })
            .collect::<Vec<_>>();
        // petgraph visits incoming edges in reverse insertion order.
        inputs.reverse();
        // Combine edges are positional. Expose their aliases only when every
        // compiled arm still matches its producer and output in graph order.
        // A producer may be used twice under different aliases.
        if let PlanNode::Combine {
            combine_inputs: Some(arms),
            decomposed_from: None,
            ..
        } = node
            && arms.len() == inputs.len()
            && incoming().zip(arms.values().rev()).all(|(edge, arm)| {
                self.graph[edge.source()].name() == arm.upstream_name.as_ref()
                    && edge.weight().producer_port == arm.producer_port
            })
        {
            for (input, alias) in inputs.iter_mut().zip(arms.keys()) {
                input.name = Some(alias);
            }
        }
        let outputs = match node {
            PlanNode::Sink { .. } => Vec::new(),
            PlanNode::Composition { body, .. } => self
                .plan
                .body_of(*body)
                .into_iter()
                .flat_map(|body| &body.output_port_rows)
                .map(|(name, row)| BoundaryPort {
                    name: Some(name),
                    row: Some(row),
                })
                .collect(),
            _ => {
                let row = self.output(idx, None);
                match node.output_ports() {
                    Some(names) => names
                        .into_iter()
                        .map(|name| BoundaryPort {
                            name: Some(name),
                            row,
                        })
                        .collect(),
                    None => vec![BoundaryPort { name: None, row }],
                }
            }
        };
        let extra_dependency = self
            .graph
            .edges_directed(idx, petgraph::Incoming)
            .any(|edge| !matches!(edge.weight().dependency_type, DependencyType::Data));
        let replay = replay::classify(node, &inputs, &outputs, extra_dependency);
        Boundary {
            replay,
            address: AuthoredNodeAddress::new(calls, node.name()),
            id: node.id(),
            kind: node.kind_name(),
            span: node.span(),
            inputs,
            outputs,
        }
    }

    fn collect(&self, calls: &mut Vec<String>, result: &mut Vec<Boundary<'a>>) {
        for idx in self.authored() {
            let node = &self.graph[idx];
            result.push(self.describe(idx, calls));
            if let Some(child) = self.child(node) {
                calls.push(node.name().to_owned());
                child.collect(calls, result);
                calls.pop();
            }
        }
    }
}

/// Plan-local observation guard. The semantic fingerprint canonicalizes
/// object keys. First-match routing, implicit composition outputs and
/// implicit Combine drivers can all depend on declaration order.
#[derive(Debug, PartialEq, Eq)]
pub struct ObservationIdentity {
    fingerprint: SemanticFingerprint,
    port_order: Vec<(AuthoredNodeAddress, Vec<String>)>,
}

impl CompiledPlan {
    /// Bind debugger observations to effective variables and ordered ports.
    pub fn debug_observation_identity(
        &self,
        variables: &EffectiveRuntimeVariables,
    ) -> Result<ObservationIdentity, ResolveError> {
        // JSON represents every non-finite float as null. Such a value
        // cannot distinguish observations even if wrapped in a map or array.
        fn representable(value: &clinker_record::Value) -> bool {
            use clinker_record::Value;
            match value {
                Value::Float(number) => number.is_finite(),
                Value::Map(map) => map.iter().all(|(_, value)| representable(value)),
                Value::Array(items) => items.as_slice().iter().all(representable),
                Value::Null
                | Value::Bool(_)
                | Value::Integer(_)
                | Value::Decimal(_)
                | Value::String(_)
                | Value::Date(_)
                | Value::DateTime(_) => true,
            }
        }
        if !variables
            .static_vars
            .values()
            .chain(variables.pipeline_vars.values())
            .chain(
                variables
                    .source_vars
                    .values()
                    .flat_map(|scope| scope.values()),
            )
            .chain(variables.record_vars.values())
            .all(representable)
        {
            return Err(ResolveError::IdentityUnavailable);
        }
        let fingerprint = self
            .semantic_fingerprint_with_runtime_variables(variables)
            .map_err(|_| ResolveError::IdentityUnavailable)?;
        let port_order = self
            .debug_boundaries()
            .into_iter()
            .filter_map(|boundary| {
                let ordered = if boundary.kind == "combine" {
                    &boundary.inputs
                } else {
                    &boundary.outputs
                };
                if ordered.len() < 2 {
                    return None;
                }
                let names = ordered
                    .iter()
                    .filter_map(|port| port.name.map(str::to_owned))
                    .collect();
                Some((boundary.address, names))
            })
            .collect();
        Ok(ObservationIdentity {
            fingerprint,
            port_order,
        })
    }

    /// List user-selectable nodes in each invocation, excluding planner helpers.
    pub fn debug_boundaries(&self) -> Vec<Boundary<'_>> {
        let mut result = Vec::new();
        Scope::root(self).collect(&mut Vec::new(), &mut result);
        result
    }

    /// Recheck a previously observed boundary against its effective plan.
    ///
    /// This guard checks plan semantics only. Physical locations and file
    /// contents require independent input snapshot validation by the host.
    /// The authored selector itself can still be resolved on a fresh plan.
    /// Replay of an edited target requires a separate compatibility proof.
    pub fn recheck_debug_boundary(
        &self,
        selector: &Selector,
        expected: &ObservationIdentity,
        variables: &EffectiveRuntimeVariables,
    ) -> Result<Boundary<'_>, ResolveError> {
        let boundary = self.resolve_debug_boundary(selector)?;
        if &self.debug_observation_identity(variables)? != expected {
            return Err(ResolveError::StalePlan);
        }
        Ok(boundary)
    }

    /// Explicit profile metadata in this exact invocation. An absent or
    /// ambiguous address never falls back to a sibling with the same name.
    /// Hosts must filter the result to fields authorized for display.
    pub fn debug_field_roles(
        &self,
        address: &AuthoredNodeAddress,
    ) -> std::collections::BTreeMap<String, clinker_format::FieldRole> {
        let mut scope = Scope::root(self);
        for call in address.call_path() {
            let Some(child) = scope
                .find(call)
                .ok()
                .and_then(|idx| scope.child(&scope.graph[idx]))
            else {
                return Default::default();
            };
            scope = child;
        }
        let name = address.node_name();
        if scope.find(name).is_err() {
            return Default::default();
        }
        if let Some(body) = scope.body {
            return body
                .replay_material
                .as_ref()
                .and_then(|material| material.field_roles.get(name))
                .cloned()
                .unwrap_or_default();
        }
        if let Some(schema) = self.bound_schemas().get(name) {
            return schema.field_roles();
        }
        self.config()
            .nodes
            .iter()
            .find(|n| n.value.name() == name)
            .map(|n| n.value.field_roles())
            .unwrap_or_default()
    }

    /// Resolve an authored location and verify any requested port on this plan.
    pub fn resolve_debug_boundary(
        &self,
        selector: &Selector,
    ) -> Result<Boundary<'_>, ResolveError> {
        let mut scope = Scope::root(self);
        let calls = selector.address.call_path();
        for call in calls {
            let idx = scope.find(call)?;
            scope = scope
                .child(&scope.graph[idx])
                .ok_or(ResolveError::NotFound)?;
        }
        let idx = scope.find(selector.address.node_name())?;
        let boundary = scope.describe(idx, calls);
        if let Some(port) = &selector.port {
            let (ports, name) = match port {
                Port::Input(name) => (&boundary.inputs, name),
                Port::Output(name) => (&boundary.outputs, name),
            };
            let mut matches = ports.iter().filter(|p| p.name == Some(name.as_str()));
            matches.next().ok_or(ResolveError::UnknownPort)?;
            if matches.next().is_some() {
                return Err(ResolveError::Ambiguous);
            }
        }
        Ok(boundary)
    }
}
