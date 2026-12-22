//! Local operator requirements only. Every dependency of a preview cut
//! needs its own admission, and no sample proves exact input completeness.

use super::BoundaryPort;
use crate::config::pipeline_node::Phase;
use crate::plan::execution::{NodeExecutionReqs, ParallelismClass, PlanNode};
use cxl::analyzer::visitor::{Visitor, walk_expr, walk_statement};
use cxl::ast::{EmitTarget, Expr, LiteralValue, Statement};
use cxl::resolve::ResolvedBinding;
use cxl::typecheck::Type;
use cxl::typecheck::pass::TypedProgram;
use serde::Serialize;

/// Minimum reconstruction contract for this compiled operator.
/// This descriptor cannot authorize execution or stand in for a capsule.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "requirement")]
pub enum ReplayEligibility {
    /// One complete input record with its metadata, frozen variables, schema
    /// and all resulting events, including filtered and rejected outcomes.
    ExactRecord,
    /// A virtual boundary can provide display evidence only.
    PreviewOnly(ReplayRequirement),
    /// This behavior needs a stronger scope or an unavailable capability.
    Unsupported(ReplayRequirement),
}

/// The first unmet obligation. A new plan must be evaluated again in full.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayRequirement {
    /// An immutable, host-admitted source.
    VirtualInput,
    /// External input lacks an admitted immutable provider.
    ExternalRead,
    /// A non-publishing destination.
    IsolatedOutput,
    /// Every contributing input event and closure of the group.
    CompleteGroup,
    /// The complete ordered partition, including all trigger relationships.
    CompletePartition,
    /// Complete input and ordering state.
    FullInput,
    /// Every arm and its interleaving.
    AllArms,
    /// All nested data and resource bindings.
    NestedScope,
    /// Complete framing and document context.
    Document,
    /// Run-local context, state or clock.
    RunContext,
    /// Logging, validation side channels or declared writes.
    Effect,
    /// No proof of local, deterministic function evaluation.
    UnverifiedFunction,
    /// An internal execution boundary.
    Internal,
    /// Missing or inconsistent compiled evidence.
    IncompletePlan,
}

impl ReplayRequirement {
    /// Guidance for an inspector. No expression text or values are included.
    pub fn hint(self) -> &'static str {
        match self {
            Self::ExternalRead => "Use a virtual input without external resource access.",
            Self::VirtualInput => "Inspect an authorized immutable source sample.",
            Self::IsolatedOutput => "Inspect the input before publication.",
            Self::CompleteGroup => "Capture all contributors and the group boundary.",
            Self::CompletePartition => "Capture the complete ordered partition.",
            Self::FullInput => "Reconstruct state from the entire ordered input.",
            Self::AllArms => "Capture every input arm and its order.",
            Self::NestedScope => "Select an eligible node inside the composition.",
            Self::Document => "Capture the complete document and its framing.",
            Self::RunContext => "Use only input fields and frozen variables.",
            Self::Effect => "Select a boundary without writes, logs or side channels.",
            Self::UnverifiedFunction => "Use a verified deterministic expression.",
            Self::Internal => "Select an authored node.",
            Self::IncompletePlan => "Recompile and check the bound inputs and programs.",
        }
    }
}

pub(super) fn classify(
    node: &PlanNode,
    inputs: &[BoundaryPort<'_>],
    outputs: &[BoundaryPort<'_>],
    extra_dependency: bool,
) -> ReplayEligibility {
    use ReplayEligibility::{ExactRecord, PreviewOnly, Unsupported};
    use ReplayRequirement::*;
    let proof = match node {
        PlanNode::Source { resolved, .. } => {
            let Some(payload) = resolved else {
                return Unsupported(IncompletePlan);
            };
            return match &payload.source.transport {
                crate::config::SourceTransport::File if payload.resource.is_none() => {
                    PreviewOnly(VirtualInput)
                }
                crate::config::SourceTransport::File | crate::config::SourceTransport::Rest(_) => {
                    Unsupported(ExternalRead)
                }
            };
        }
        PlanNode::Sink { .. } => return Unsupported(IsolatedOutput),
        PlanNode::Composition { .. } => return Unsupported(NestedScope),
        PlanNode::Aggregation { .. } => return Unsupported(CompleteGroup),
        PlanNode::Reshape { .. } | PlanNode::Cull { .. } => return Unsupported(CompletePartition),
        PlanNode::Combine { .. } | PlanNode::Merge { .. } => return Unsupported(AllArms),
        PlanNode::Envelope { .. } => return Unsupported(Document),
        PlanNode::Sort { .. } | PlanNode::CorrelationCommit { .. } => return Unsupported(Internal),
        PlanNode::Transform {
            resolved,
            parallelism_class,
            execution_reqs,
            window_index,
            partition_lookup,
            has_distinct,
            ..
        } => {
            let Some(payload) = resolved else {
                return Unsupported(IncompletePlan);
            };
            if *has_distinct {
                return Unsupported(FullInput);
            }
            if payload.analytic_window.is_some()
                || window_index.is_some()
                || partition_lookup.is_some()
                || !matches!(execution_reqs, NodeExecutionReqs::Streaming)
                || !matches!(parallelism_class, ParallelismClass::Stateless)
            {
                return Unsupported(CompletePartition);
            }
            if payload.phase != Phase::Runtime {
                return Unsupported(RunContext);
            }
            if !payload.declares.is_empty()
                || !payload.log.is_empty()
                || !payload.log_conditions.is_empty()
                || !payload.validations.is_empty()
                || payload.dlq_node.is_some()
            {
                return Unsupported(Effect);
            }
            check_program(&payload.typed)
        }
        PlanNode::Route {
            branches,
            branch_programs,
            default,
            ..
        } => {
            if branches.is_empty() || branches.len() != branch_programs.len() || default.is_empty()
            {
                return Unsupported(IncompletePlan);
            }
            // A hidden branch can still win or produce another copy.
            branch_programs
                .iter()
                .try_for_each(|program| check_program(program))
        }
    };
    if let Err(reason) = proof {
        return Unsupported(reason);
    }
    if extra_dependency {
        return Unsupported(AllArms);
    }
    if inputs.len() != 1
        || outputs.is_empty()
        || inputs.iter().chain(outputs).any(|port| port.row.is_none())
    {
        return Unsupported(IncompletePlan);
    }
    ExactRecord
}

/// Check every expression evaluated by a binary hash Combine. This only
/// establishes locality. It does not admit its inputs or enable record replay.
pub fn check_combine(node: &PlanNode) -> Result<(), ReplayRequirement> {
    use crate::config::pipeline_node::MatchMode;
    use crate::plan::combine::CombineStrategy;
    let PlanNode::Combine {
        strategy: CombineStrategy::HashBuildProbe,
        decomposed_predicate: Some(predicate),
        typed: Some(body),
        match_mode: MatchMode::First | MatchMode::All,
        decomposed_from: None,
        combine_inputs: Some(inputs),
        ..
    } = node
    else {
        return Err(ReplayRequirement::AllArms);
    };
    if inputs.len() != 2 || predicate.equalities.is_empty() || !predicate.ranges.is_empty() {
        return Err(ReplayRequirement::AllArms);
    }
    for eq in &predicate.equalities {
        check_program(&eq.left_program)?;
        check_program(&eq.right_program)?;
    }
    if let Some(program) = &predicate.residual {
        check_program(program)?;
    }
    check_program(body)
}

fn check_program(program: &TypedProgram) -> Result<(), ReplayRequirement> {
    let mut check = Locality {
        program,
        reason: None,
    };
    for statement in &program.program.statements {
        check.visit_statement(statement);
        if let Some(reason) = check.reason {
            return Err(reason);
        }
    }
    Ok(())
}

struct Locality<'a> {
    program: &'a TypedProgram,
    reason: Option<ReplayRequirement>,
}

impl Locality<'_> {
    fn local_method(&self, receiver: &Expr, method: &str, args: &[Expr]) -> bool {
        match (method, args) {
            ("trim" | "upper" | "lower" | "length", []) => true,
            // Container formatting depends on traversal order. Only accept
            // typed scalars with the engine's deterministic value display.
            ("to_string", []) => matches!(
                self.program.types.get(receiver.node_id().0 as usize),
                Some(Some(
                    Type::String
                        | Type::Bool
                        | Type::Int
                        | Type::Float
                        | Type::Decimal
                        | Type::Date
                        | Type::DateTime
                ))
            ),
            // Limit padding to one ASCII byte per requested character. The
            // current CXL lexer decodes non-ASCII literal bytes individually.
            (
                "pad_left",
                [
                    Expr::Literal {
                        value: LiteralValue::Int(width),
                        ..
                    },
                    tail @ ..,
                ],
            ) => {
                let fixed_fill = match tail {
                    [] => true,
                    [
                        Expr::Literal {
                            value: LiteralValue::String(fill),
                            ..
                        },
                    ] => fill.len() == 1 && fill.is_ascii(),
                    _ => false,
                };
                fixed_fill
                    && usize::try_from(*width)
                        .is_ok_and(|w| w <= cxl::eval::context::MAX_STRING_OUTPUT)
            }
            _ => false,
        }
    }
}

impl Visitor for Locality<'_> {
    fn visit_statement(&mut self, stmt: &Statement) {
        use ReplayRequirement::*;
        if self.reason.is_some() {
            return;
        }
        match stmt {
            Statement::Let { .. }
            | Statement::EmitEach { .. }
            | Statement::ExplodeOuter { .. }
            | Statement::Filter { .. }
            | Statement::ExprStmt { .. }
            | Statement::Emit {
                target: EmitTarget::Field,
                ..
            } => walk_statement(self, stmt),
            Statement::Trace { .. } | Statement::Emit { .. } => self.reason = Some(Effect),
            Statement::UseStmt { .. } => self.reason = Some(UnverifiedFunction),
            Statement::Distinct { .. } => self.reason = Some(FullInput),
        }
    }

    fn visit_expr(&mut self, expr: &Expr) {
        use ReplayRequirement::*;
        if self.reason.is_some() {
            return;
        }
        let Some(binding) = self.program.bindings.get(expr.node_id().0 as usize) else {
            self.reason = Some(IncompletePlan);
            return;
        };
        match expr {
            Expr::Literal { .. } | Expr::Wildcard { .. } => {}
            Expr::Binary { .. }
            | Expr::Unary { .. }
            | Expr::ArrayLiteral { .. }
            | Expr::MapLiteral { .. }
            | Expr::ArrayComprehension { .. }
            | Expr::Match { .. }
            | Expr::IfThenElse { .. }
            | Expr::Coalesce { .. }
            | Expr::IndexAccess { .. } => walk_expr(self, expr),
            Expr::FieldRef { .. } | Expr::QualifiedFieldRef { .. } => match binding {
                Some(ResolvedBinding::Field(_) | ResolvedBinding::LetVar(_)) => {}
                Some(ResolvedBinding::ModuleConstant(..)) => self.reason = Some(UnverifiedFunction),
                _ => self.reason = Some(IncompletePlan),
            },
            Expr::VarsAccess { .. } => {
                if !matches!(binding, Some(ResolvedBinding::PipelineMember)) {
                    self.reason = Some(IncompletePlan);
                }
            }
            // Module calls use the same AST shape as builtin methods. Only
            // accept a known pure builtin after checking the resolved binding.
            Expr::MethodCall {
                receiver,
                method,
                args,
                ..
            } => {
                if binding.is_none() && self.local_method(receiver, method, args) {
                    walk_expr(self, expr);
                } else {
                    self.reason = Some(UnverifiedFunction);
                }
            }
            Expr::Closure { .. } => self.reason = Some(UnverifiedFunction),
            Expr::WindowCall { .. } => self.reason = Some(CompletePartition),
            Expr::AggCall { .. } | Expr::AggSlot { .. } | Expr::GroupKey { .. } => {
                self.reason = Some(CompleteGroup)
            }
            Expr::DocAccess { .. } => self.reason = Some(Document),
            Expr::Now { .. }
            | Expr::PipelineAccess { .. }
            | Expr::SourceAccess { .. }
            | Expr::QualifiedSourceAccess { .. }
            | Expr::RecordAccess { .. } => self.reason = Some(RunContext),
            Expr::ConfigAccess { .. } => self.reason = Some(IncompletePlan),
        }
    }
}
