//! Finite selection over a borrowed compiled DAG. No execution or I/O.
//! Captures and virtual inputs have their own types outside authored YAML.

mod batch;
pub use batch::{BatchEdge, BatchSetup, BatchStep, InputCrossing};
mod bindings;
mod identity;
pub use identity::{Compatibility, CutIdentity};

use super::*;
use crate::plan::execution::{CompiledSourceInstanceId, CompiledSourceScope};
use clinker_record::{Schema, owned_storage::SharedStorage};
use std::collections::HashSet;
use std::num::NonZeroU64;

/// Position relative to dispatch of the selected operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Observe every ingress without dispatching the target.
    Before,
    /// Dispatch the target and account for all outcomes.
    After,
}

/// Requested evidence. Planning cannot establish transcript completeness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Capture {
    /// Bounded, potentially incomplete display data.
    Sample,
    /// Require a complete independent input and its observed outcomes.
    Record,
}

/// Aggregate ceilings shared across every arm of this cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Maximum number of source instances.
    pub sources: NonZeroU64,
    /// Maximum total records inspected across sources.
    pub scan: NonZeroU64,
    /// Maximum retained outcomes.
    pub rows: NonZeroU64,
    /// Maximum retained bytes including metadata.
    pub bytes: NonZeroU64,
}

/// No production resources can be activated. Only explicit, scoped
/// replacements backed by immutable snapshots can enter the cut.
#[derive(Default)]
pub struct Policy {
    /// Authored sources for which the host will supply virtual records.
    pub virtual_inputs: Vec<AuthoredNodeAddress>,
}

/// A request is always checked against the receiving compiled plan.
pub struct Request<'a> {
    /// Identity observed when the user selected the boundary.
    pub observed: &'a ObservationIdentity,
    /// Effective input variables supplied by the host.
    pub variables: &'a EffectiveRuntimeVariables,
    /// Authored boundary, optionally narrowed to a port.
    pub target: Selector,
    /// Position at which to materialize evidence.
    pub phase: Phase,
    /// Requested evidence type.
    pub capture: Capture,
    /// Shared finite ceilings.
    pub limits: Limits,
    /// Explicit virtual input grants.
    pub policy: &'a Policy,
}

/// Failure before dispatch. No data, expressions or physical locators.
#[derive(Debug, PartialEq, Eq)]
pub enum CutError {
    /// Stale observation or invalid authored selection.
    Resolve(ResolveError),
    /// Port direction is incompatible with the requested phase.
    WrongPhase,
    /// Missing or inconsistent compiled binding.
    Incomplete,
    /// No boundary is reachable at this phase.
    Empty,
    /// The operation requires a stronger capability.
    Unsupported(AuthoredNodeAddress, ReplayRequirement),
    /// The host did not grant a replacement for this source.
    Denied(AuthoredNodeAddress),
    /// The complete cut exceeds the source budget.
    SourceLimit,
}

/// One concrete producer in this compilation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Producer {
    /// Original scoped producer identity.
    pub address: AuthoredNodeAddress,
    /// Selected output, if named.
    pub port: Option<String>,
}

/// One admitted operation. Production source readers are never dispatched.
pub enum Operation<'a> {
    /// Substitute virtual input at this exact sealed inventory entry.
    Virtual(CompiledSourceInstanceId),
    /// Borrow the original typed single-input operator and its input.
    Dispatch(&'a PlanNode, Producer),
}

/// An admitted step in dependency order.
pub struct Step<'a> {
    /// Compiled input port layouts crossed from the producer to this point,
    /// in outermost-to-innermost call order.
    pub input_layouts: Vec<&'a SharedStorage<Schema>>,
    /// Original scoped metadata and schemas.
    pub boundary: Boundary<'a>,
    /// Compiled layout when a virtual source supports direct unframed
    /// dispatch. Group, document and watermark context require more evidence.
    pub direct_record_schema: Option<&'a SharedStorage<Schema>>,
    /// Only this operation is permitted.
    pub operation: Operation<'a>,
}

/// A synthetic observation point. No authored node ID is allocated.
pub struct Terminal<'a> {
    /// Compiled input port layouts crossed from the producer to this point,
    /// in outermost-to-innermost call order.
    pub input_layouts: Vec<&'a SharedStorage<Schema>>,
    /// Index in the target's ordered inputs or outputs, including unnamed arms.
    pub ordinal: usize,
    /// Producer feeding the terminal.
    pub producer: Producer,
    /// Original compiled row type.
    pub row: &'a Row,
    /// Hidden outcomes still count towards coverage and limits.
    pub visible: bool,
}

/// Non-row outcomes associated with the selected dispatch, including
/// when no output port receives a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Filtered or otherwise deliberately suppressed.
    Dropped,
    /// Rejected by the production operator.
    Rejected,
}

/// Immutable selection. The identity binds the entire plan conservatively,
/// including this target and every upstream dependency.
pub struct Cut<'a> {
    strategy: crate::config::ErrorStrategy,
    identity: CutIdentity,
    static_inputs: bindings::Inputs<'a>,
    request: Request<'a>,
    steps: Vec<Step<'a>>,
    terminals: Vec<Terminal<'a>>,
}

impl<'a> Cut<'a> {
    /// Production failure policy from the same compilation as the cut.
    pub fn error_strategy(&self) -> crate::config::ErrorStrategy {
        self.strategy
    }

    /// Scoped semantic evidence. Snapshot checks remain the host's responsibility.
    pub fn identity(&self) -> &CutIdentity {
        &self.identity
    }

    /// Private effective static inputs referenced by this record selection.
    /// Includes the target even before dispatch. Empty for display cuts.
    pub fn static_inputs(&self) -> impl Iterator<Item = (&str, &clinker_record::Value)> {
        self.static_inputs
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_ref()))
    }

    /// Checked identity, authored selector, budgets and evidence requirements.
    pub fn request(&self) -> &Request<'a> {
        &self.request
    }
    /// Only these steps belong to the selection.
    pub fn steps(&self) -> &[Step<'a>] {
        &self.steps
    }
    /// Additional synthetic observation points on the target dispatch.
    pub fn outcome_terminals(&self) -> &[Outcome] {
        if self.request.phase == Phase::After
            && self
                .steps
                .last()
                .is_some_and(|step| matches!(step.operation, Operation::Dispatch(..)))
        {
            &[Outcome::Dropped, Outcome::Rejected]
        } else {
            &[]
        }
    }
    /// Includes unselected branches for coverage accounting.
    pub fn terminals(&self) -> &[Terminal<'a>] {
        &self.terminals
    }
}

impl CompiledPlan {
    /// Derive a finite observation from existing typed artifacts only.
    pub fn preview_cut<'a>(&'a self, request: Request<'a>) -> Result<Cut<'a>, CutError> {
        let selector = &request.target;
        let target = self
            .recheck_debug_boundary(selector, request.observed, request.variables)
            .map_err(CutError::Resolve)?;
        let before = request.phase == Phase::Before;
        let selected = match &selector.port {
            Some(Port::Input(name)) if before => Some(name.as_str()),
            Some(Port::Output(name)) if !before => Some(name.as_str()),
            None => None,
            _ => return Err(CutError::WrongPhase),
        };
        if !before && matches!(target.replay, ReplayEligibility::Unsupported(_)) {
            return Err(unsupported(&target));
        }
        if request.capture == Capture::Record && target.replay != ReplayEligibility::ExactRecord {
            return Err(unsupported(&target));
        }
        let calls = target.address.call_path();
        let (scope, idx) = location(self, &target.address)?;
        let ports = if before {
            &target.inputs
        } else {
            &target.outputs
        };
        if ports.is_empty() {
            return Err(CutError::Empty);
        }
        let mut builder = Builder {
            plan: self,
            policy: request.policy,
            remaining: request.limits.sources.get(),
            seen: HashSet::new(),
            steps: Vec::new(),
        };
        let mut terminals = Vec::new();
        let mut incoming = data_inputs(&scope, idx);
        for (ordinal, port) in ports.iter().enumerate() {
            let mut input_layouts = Vec::new();
            let producer = if before {
                let (source, edge) = incoming.next().ok_or(CutError::Incomplete)?;
                upstream(
                    self,
                    calls,
                    &scope,
                    source,
                    edge.producer_port.as_deref(),
                    &mut input_layouts,
                )?
            } else {
                Producer {
                    address: target.address.clone(),
                    port: port.name.map(str::to_owned),
                }
            };
            builder.include(producer.clone())?;
            terminals.push(Terminal {
                input_layouts,
                ordinal,
                producer,
                row: port.row.ok_or(CutError::Incomplete)?,
                visible: selected.is_none() || selected == port.name,
            });
        }
        let identity = identity::derive(self, &request, &target, &builder.steps, &terminals)?;
        let static_inputs = bindings::resolve(self, &request, &scope.graph[idx], &builder.steps)?;
        Ok(Cut {
            strategy: self.config().error_handling.strategy,
            static_inputs,
            identity,
            request,
            steps: builder.steps,
            terminals,
        })
    }
}

fn unsupported(boundary: &Boundary<'_>) -> CutError {
    let reason = match boundary.replay {
        ReplayEligibility::Unsupported(reason) | ReplayEligibility::PreviewOnly(reason) => reason,
        ReplayEligibility::ExactRecord => ReplayRequirement::IncompletePlan,
    };
    CutError::Unsupported(boundary.address.clone(), reason)
}

fn location<'a>(
    plan: &'a CompiledPlan,
    address: &AuthoredNodeAddress,
) -> Result<(Scope<'a>, NodeIndex), CutError> {
    let mut scope = Scope::root(plan);
    for call in address.call_path() {
        let idx = scope.find(call).map_err(CutError::Resolve)?;
        scope = scope.child(&scope.graph[idx]).ok_or(CutError::Incomplete)?;
    }
    let idx = scope.find(address.node_name()).map_err(CutError::Resolve)?;
    Ok((scope, idx))
}

fn data_inputs<'a>(
    scope: &Scope<'a>,
    idx: NodeIndex,
) -> impl Iterator<Item = (NodeIndex, &'a PlanEdge)> {
    scope
        .graph
        .edges_directed(idx, petgraph::Incoming)
        .filter(|edge| matches!(edge.weight().dependency_type, DependencyType::Data))
        .map(|edge| (edge.source(), edge.weight()))
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
}

fn upstream<'a>(
    plan: &'a CompiledPlan,
    calls: &[String],
    scope: &Scope<'a>,
    idx: NodeIndex,
    port: Option<&'a str>,
    input_layouts: &mut Vec<&'a SharedStorage<Schema>>,
) -> Result<Producer, CutError> {
    let (node, port) = resolve_input(plan, calls, scope, idx, port, &mut |crossing| {
        input_layouts.push(crossing.layout)
    })?;
    let depth = calls
        .len()
        .checked_sub(input_layouts.len())
        .ok_or(CutError::Incomplete)?;
    Ok(Producer {
        address: AuthoredNodeAddress::new(&calls[..depth], node.name()),
        port: port.map(str::to_owned),
    })
}

// Cross a synthetic body input through its exact enclosing call binding.
// Recursion is bounded by the planner's composition depth limit.
fn resolve_input<'a>(
    plan: &'a CompiledPlan,
    calls: &[String],
    scope: &Scope<'a>,
    idx: NodeIndex,
    port: Option<&'a str>,
    cross: &mut impl FnMut(InputCrossing<'a>),
) -> Result<(&'a PlanNode, Option<&'a str>), CutError> {
    let node = &scope.graph[idx];
    if let Some(body) = scope.body
        && body.port_name_to_node_idx.get(node.name()) == Some(&idx)
    {
        let (call, parent) = calls.split_last().ok_or(CutError::Incomplete)?;
        let (outer, site) = location(plan, &AuthoredNodeAddress::new(parent, call))?;
        let mut candidates =
            data_inputs(&outer, site).filter(|(_, edge)| edge.port.as_deref() == Some(node.name()));
        let (source, edge) = candidates.next().ok_or(CutError::Incomplete)?;
        if candidates.next().is_some() {
            return Err(CutError::Incomplete);
        }
        let producer = resolve_input(
            plan,
            parent,
            &outer,
            source,
            edge.producer_port.as_deref(),
            cross,
        )?;
        cross(InputCrossing {
            port: node.name(),
            layout: node.stored_output_schema().ok_or(CutError::Incomplete)?,
            row: scope.output(idx, None).ok_or(CutError::Incomplete)?,
        });
        return Ok(producer);
    }
    Ok((node, port))
}

struct Builder<'a> {
    plan: &'a CompiledPlan,
    policy: &'a Policy,
    remaining: u64,
    seen: HashSet<AuthoredNodeAddress>,
    steps: Vec<Step<'a>>,
}

impl<'a> Builder<'a> {
    // Each admitted dispatch has one ingress. Walk iteratively, then reverse
    // just the new suffix so shared ancestors precede every consumer.
    fn include(&mut self, mut producer: Producer) -> Result<(), CutError> {
        let start = self.steps.len();
        loop {
            let (scope, idx) = location(self.plan, &producer.address)?;
            let node = &scope.graph[idx];
            let calls = producer.address.call_path();
            let boundary = scope.describe(idx, calls);
            // Implicit composition outputs can omit the producer port.
            // Report the unsupported scope before validating its aliases.
            if matches!(boundary.replay, ReplayEligibility::Unsupported(_)) {
                return Err(unsupported(&boundary));
            }
            if !boundary
                .outputs
                .iter()
                .any(|output| output.name == producer.port.as_deref() && output.row.is_some())
            {
                return Err(CutError::Incomplete);
            }
            if !self.seen.insert(producer.address.clone()) {
                break;
            }
            match boundary.replay {
                ReplayEligibility::PreviewOnly(ReplayRequirement::VirtualInput) => {
                    if scope
                        .graph
                        .edges_directed(idx, petgraph::Incoming)
                        .next()
                        .is_some()
                    {
                        return Err(CutError::Unsupported(
                            producer.address,
                            ReplayRequirement::AllArms,
                        ));
                    }
                    if !self.policy.virtual_inputs.contains(&producer.address) {
                        return Err(CutError::Denied(producer.address));
                    }
                    self.remaining = self.remaining.checked_sub(1).ok_or(CutError::SourceLimit)?;
                    let id = CompiledSourceInstanceId {
                        scope: scope.body.map_or(CompiledSourceScope::TopLevel, |body| {
                            CompiledSourceScope::CompositionBody(body.body_scope)
                        }),
                        source_node: node.id(),
                    };
                    let inventory = self.plan.dag().source_activation();
                    if !inventory.is_sealed()
                        || !inventory
                            .instances()
                            .iter()
                            .any(|instance| instance.id() == id && instance.resource().is_none())
                    {
                        return Err(CutError::Incomplete);
                    }
                    self.steps.push(Step {
                        boundary,
                        input_layouts: Vec::new(),
                        direct_record_schema: match node {
                            PlanNode::Source {
                                resolved: Some(payload),
                                output_schema,
                                ..
                            } if payload.body.correlation_key.is_none()
                                && payload.source.envelope.is_none()
                                && payload.source.watermark.is_none()
                                && matches!(
                                    payload.source.dlq_granularity,
                                    crate::config::source::DlqGranularity::Record
                                )
                                && self
                                    .plan
                                    .config()
                                    .error_handling
                                    .type_error_threshold
                                    .is_none() =>
                            {
                                Some(output_schema)
                            }
                            _ => None,
                        },
                        operation: Operation::Virtual(id),
                    });
                    break;
                }
                ReplayEligibility::ExactRecord => {
                    let (source, edge) = data_inputs(&scope, idx)
                        .next()
                        .ok_or(CutError::Incomplete)?;
                    let mut input_layouts = Vec::new();
                    producer = upstream(
                        self.plan,
                        calls,
                        &scope,
                        source,
                        edge.producer_port.as_deref(),
                        &mut input_layouts,
                    )?;
                    self.steps.push(Step {
                        boundary,
                        input_layouts,
                        direct_record_schema: None,
                        operation: Operation::Dispatch(node, producer.clone()),
                    });
                }
                _ => return Err(unsupported(&boundary)),
            }
        }
        self.steps[start..].reverse();
        Ok(())
    }
}

/// A target-only fragment. Preceding steps describe private transcript
/// layouts. Only the selected target runs, with all terminals captured.
/// Neither is a user-configurable operator.
pub struct ReplayFragment<'a> {
    cut: Cut<'a>,
    original_outputs: usize,
}

/// A refusal before any edited operator can run.
#[derive(Debug, PartialEq, Eq)]
pub enum ReplayRefusal {
    /// The plans do not establish an isolated change to the selected target.
    Incompatible,
    /// The selected scope needs a different transcript or ingress binding.
    Unsupported,
}

impl<'a> Cut<'a> {
    /// Bind a new canonical compilation to the original observation. The
    /// executor must still authenticate the original capsule and reproduce it.
    pub fn replay_fragment(self, original: &Cut<'_>) -> Result<ReplayFragment<'a>, ReplayRefusal> {
        self.bind_fragment(original, false)
    }

    /// Compare a fresh target, including an unchanged pause point when only
    /// downstream stages were edited. The executor must still authenticate
    /// the snapshot and reproduce the original target before dispatch.
    pub fn comparison_fragment(
        self,
        original: &Cut<'_>,
    ) -> Result<ReplayFragment<'a>, ReplayRefusal> {
        self.bind_fragment(original, true)
    }

    fn bind_fragment(
        self,
        original: &Cut<'_>,
        allow_unchanged: bool,
    ) -> Result<ReplayFragment<'a>, ReplayRefusal> {
        if self.request.phase != Phase::After || original.request.phase != Phase::After {
            return Err(ReplayRefusal::Unsupported);
        }
        let compatible = match self.compare_record_plan(original) {
            Compatibility::EditedTarget => true,
            Compatibility::Unchanged => allow_unchanged,
            Compatibility::Recapture => false,
        };
        if !compatible || self.request.limits != original.request.limits {
            return Err(ReplayRefusal::Incompatible);
        }
        // Keep the upstream port order stable even when the edited target
        // changes its own port count. The executor remaps the offsets.
        if self.steps.len() != original.steps.len() {
            return Err(ReplayRefusal::Incompatible);
        }
        for cut in [&self, original] {
            let [source, .., target] = cut.steps() else {
                return Err(ReplayRefusal::Unsupported);
            };
            if !matches!(source.operation, Operation::Virtual(_))
                || cut.steps()[1..].iter().any(|step| {
                    !matches!(
                        step.operation,
                        Operation::Dispatch(PlanNode::Transform { .. } | PlanNode::Route { .. }, _)
                    ) || step.boundary.inputs.len() != 1
                })
                || target.boundary.address != cut.request.target.address
            {
                return Err(ReplayRefusal::Unsupported);
            }
        }
        let (Some(current), Some(previous)) = (
            self.steps[0].direct_record_schema,
            original.steps[0].direct_record_schema,
        ) else {
            return Err(ReplayRefusal::Unsupported);
        };
        if current.columns() != previous.columns()
            || (0..current.column_count())
                .any(|i| current.field_metadata(i) != previous.field_metadata(i))
        {
            return Err(ReplayRefusal::Incompatible);
        }
        Ok(ReplayFragment {
            cut: self,
            original_outputs: original.terminals.len(),
        })
    }
}

impl<'a> ReplayFragment<'a> {
    /// Original terminal count preceding the intermediate ports in the transcript.
    pub fn original_outputs(&self) -> usize {
        self.original_outputs
    }

    /// Consume the selection. Only the last operator needs dispatch.
    pub fn into_cut(self) -> Cut<'a> {
        self.cut
    }
}
