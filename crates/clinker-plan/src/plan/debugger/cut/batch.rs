//! Resolve the selected invocation's upstream data graph without flattening
//! names or granting execution. Only synthetic inputs can cross a call.
use super::*;

/// A composition may hide columns without changing the physical layout.
pub struct InputCrossing<'a> {
    /// Signature input name.
    pub port: &'a str,
    /// Expected physical column order.
    pub layout: &'a SharedStorage<Schema>,
    /// Visible names and types at this invocation.
    pub row: &'a Row,
}

/// One data edge in the selected batch, including the local spelling used by
/// Merge and Combine and the actual emitting node in an enclosing scope.
pub struct BatchEdge<'a> {
    /// Producer name before following composition inputs.
    pub local: &'a str,
    /// Port before following composition inputs.
    pub local_port: Option<&'a str>,
    /// Consumer-side row type, including the body's field visibility marks.
    pub row: Option<&'a Row>,
    /// Index of the actual emitting step in this ordered selection.
    pub producer_index: usize,
    /// Emitting operator, unique within this compilation.
    pub producer: &'a PlanNode,
    /// Emitting operator's named output, if any.
    pub port: Option<&'a str>,
    /// Input names and physical layouts from outermost to innermost call.
    pub crossings: Vec<InputCrossing<'a>>,
}

/// A dependency in the exact invocation selected by a debugger request.
pub struct BatchStep<'a> {
    /// Full call chain, independent of compilation-local node IDs.
    pub address: AuthoredNodeAddress,
    /// The typed operator in this compilation.
    pub node: &'a PlanNode,
    /// Output type in the node's own scope.
    pub row: Option<&'a Row>,
    /// Incoming data bindings in graph insertion order.
    pub inputs: Vec<BatchEdge<'a>>,
}

/// Static input discovery for a finite batch. The executor must still
/// admit the source layouts, partition operators, grants and limits.
pub struct BatchSetup<'a> {
    steps: Vec<BatchStep<'a>>,
    partition: bool,
}

impl<'a> BatchSetup<'a> {
    /// Each root source once, in compiled order, independent of aliases.
    pub fn sources(&self) -> impl Iterator<Item = &AuthoredNodeAddress> {
        self.steps.iter().filter_map(|step| {
            matches!(step.node, PlanNode::Source { .. }).then_some(&step.address)
        })
    }

    /// A grouped ancestor requires a separate, complete-partition selection.
    pub fn requires_partition(&self) -> bool {
        self.partition
    }

    /// Consume the same checked ancestry for executor binding.
    pub fn into_steps(self) -> Vec<BatchStep<'a>> {
        self.steps
    }
}

impl CompiledPlan {
    /// Resolve the selected ancestry without opening a reader. Check every
    /// join expression, including joins upstream of the target. Success does
    /// not prove complete input or authorize any execution.
    pub fn debug_batch_setup(
        &self,
        target: &AuthoredNodeAddress,
    ) -> Result<BatchSetup<'_>, CutError> {
        let steps = self.debug_batch_steps(target)?;
        let mut partition = false;
        for step in &steps {
            let reject = |reason| CutError::Unsupported(step.address.clone(), reason);
            match step.node {
                PlanNode::Combine { .. } => check_combine(step.node).map_err(reject)?,
                PlanNode::Merge {
                    mode: crate::config::MergeMode::Concat,
                    ..
                } => {}
                node => {
                    let boundary = self
                        .resolve_debug_boundary(&Selector {
                            address: step.address.clone(),
                            port: None,
                        })
                        .map_err(CutError::Resolve)?;
                    match (node, boundary.replay) {
                        (
                            PlanNode::Source { .. },
                            ReplayEligibility::PreviewOnly(ReplayRequirement::VirtualInput),
                        ) => {
                            if !step.address.call_path().is_empty() {
                                return Err(reject(ReplayRequirement::NestedScope));
                            }
                        }
                        (
                            PlanNode::Transform { .. } | PlanNode::Route { .. },
                            ReplayEligibility::ExactRecord,
                        ) => {}
                        (
                            PlanNode::Reshape { .. } | PlanNode::Cull { .. },
                            ReplayEligibility::Unsupported(ReplayRequirement::CompletePartition),
                        ) => partition = true,
                        _ => return Err(unsupported(&boundary)),
                    }
                }
            }
        }
        Ok(BatchSetup { steps, partition })
    }

    /// Describe the ancestors of a selected node, including input bindings
    /// across enclosing calls. Hosts must still recheck the observation and
    /// admit every operator, source and revision before dispatch.
    pub fn debug_batch_steps(
        &self,
        target: &AuthoredNodeAddress,
    ) -> Result<Vec<BatchStep<'_>>, CutError> {
        let calls = target.call_path();
        let (inner, idx) = location(self, target)?;
        let mut needed = HashSet::from([inner.graph[idx].id()]);
        let mut steps = Vec::new();
        let mut scope = inner;
        for depth in (0..=calls.len()).rev() {
            let order = scope
                .body
                .map_or(&self.dag().topo_order, |body| &body.topo_order);
            for &idx in order.iter().rev() {
                let node = &scope.graph[idx];
                if !needed.remove(&node.id()) {
                    continue;
                }
                let address = AuthoredNodeAddress::new(&calls[..depth], node.name());
                let mut inputs = Vec::new();
                for edge in scope.graph.edges_directed(idx, petgraph::Incoming) {
                    if !matches!(edge.weight().dependency_type, DependencyType::Data) {
                        return Err(CutError::Unsupported(address, ReplayRequirement::Effect));
                    }
                    let local_port = edge.weight().producer_port.as_deref();
                    let mut crossings = Vec::new();
                    let (producer, port) = resolve_input(
                        self,
                        &calls[..depth],
                        &scope,
                        edge.source(),
                        local_port,
                        &mut |crossing| crossings.push(crossing),
                    )?;
                    needed.insert(producer.id());
                    inputs.push(BatchEdge {
                        local: scope.graph[edge.source()].name(),
                        local_port,
                        row: scope.output(edge.source(), local_port),
                        producer_index: 0,
                        producer,
                        port,
                        crossings,
                    });
                }
                inputs.reverse();
                steps.push(BatchStep {
                    address,
                    node,
                    row: scope.output(idx, None),
                    inputs,
                });
            }
            if depth > 0 {
                let site = AuthoredNodeAddress::new(&calls[..depth - 1], &calls[depth - 1]);
                let (outer, call) = location(self, &site)?;
                if outer
                    .graph
                    .edges_directed(call, petgraph::Incoming)
                    .any(|edge| !matches!(edge.weight().dependency_type, DependencyType::Data))
                {
                    return Err(CutError::Unsupported(site, ReplayRequirement::Effect));
                }
                scope = outer;
            }
        }
        if !needed.is_empty() {
            return Err(CutError::Incomplete);
        }
        steps.reverse();
        let mut positions = std::collections::HashMap::with_capacity(steps.len());
        for (index, step) in steps.iter_mut().enumerate() {
            for edge in &mut step.inputs {
                edge.producer_index = *positions
                    .get(&edge.producer.id())
                    .ok_or(CutError::Incomplete)?;
            }
            if positions.insert(step.node.id(), index).is_some() {
                return Err(CutError::Incomplete);
            }
        }
        Ok(steps)
    }
}
