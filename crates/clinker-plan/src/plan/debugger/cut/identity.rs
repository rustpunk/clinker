//! The same canonical encoder and semantic vocabulary as the production plan.
//! Never compare a local graph index or a source file path across compilations.

use super::*;
use crate::plan::RowTail;
use crate::plan::semantic_identity::canonical_fingerprint;
use serde_json::{Value, json};

/// Evidence for comparing two independently admitted cuts. This does not
/// establish snapshot identity or the completeness of any captured data.
#[derive(Debug, PartialEq, Eq)]
pub struct CutIdentity {
    /// Effective plan at selection time, before narrowing the scope.
    pub plan: SemanticFingerprint,
    /// Inputs, ordered arms, producers, variables and required ancestors.
    pub upstream: SemanticFingerprint,
    /// Target semantics and ordered input and output contracts.
    pub target: SemanticFingerprint,
}

/// Comparison of plan semantics only. Even an unchanged target requires a
/// complete matching snapshot, baseline replay and current authorization.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Compatibility {
    /// Both the target and its dependencies agree.
    Unchanged,
    /// Input contracts agree, but the admitted target changed.
    EditedTarget,
    /// Selection, scope or upstream evidence differs.
    Recapture,
}

impl Cut<'_> {
    /// Compare a fresh selection to an earlier request for exact evidence.
    /// Display samples can never be promoted to replay inputs.
    pub fn compare_record_plan(&self, previous: &Cut<'_>) -> Compatibility {
        let current = &self.request;
        let prior = &previous.request;
        if current.capture != Capture::Record
            || prior.capture != Capture::Record
            || current.phase != prior.phase
            || current.target != prior.target
            || self.identity.upstream != previous.identity.upstream
            // An edit can start reading an existing declaration that the
            // previous target did not use. Its value was never captured.
            || self.static_inputs.iter().any(|(name, value)| {
                previous.static_inputs.get(name) != Some(value)
            })
        {
            Compatibility::Recapture
        } else if self.identity.target != previous.identity.target {
            Compatibility::EditedTarget
        } else {
            Compatibility::Unchanged
        }
    }
}

fn ports(ports: &[BoundaryPort<'_>]) -> Vec<Value> {
    ports
        .iter()
        .map(|port| {
            let row = port.row.map(|row| {
                let fields = row
                    .fields()
                    .map(|(field, ty)| {
                        json!([
                            field.qualifier.as_deref(),
                            field.name.as_ref(),
                            ty,
                            row.is_nameable(field)
                        ])
                    })
                    .collect::<Vec<_>>();
                json!([matches!(row.tail, RowTail::Closed), fields])
            });
            json!([port.name, row])
        })
        .collect()
}

fn producer(input: &Producer) -> Value {
    json!([input.address.render(), input.port])
}

pub(super) fn derive(
    plan: &CompiledPlan,
    request: &Request<'_>,
    target: &Boundary<'_>,
    steps: &[Step<'_>],
    terminals: &[Terminal<'_>],
) -> Result<CutIdentity, CutError> {
    let unavailable = |_| CutError::Resolve(ResolveError::IdentityUnavailable);
    let mut names = HashSet::new();
    let mut operators = Vec::new();
    let mut arms = Vec::new();
    for step in steps {
        let boundary = &step.boundary;
        let input = match &step.operation {
            Operation::Virtual(_) => Value::Null,
            Operation::Dispatch(_, input) => producer(input),
        };
        if boundary.address == target.address {
            if !input.is_null() {
                arms.push(input);
            }
        } else {
            names.insert(boundary.address.node_name());
            operators.push(json!([
                boundary.address.render(),
                input,
                ports(&boundary.inputs),
                ports(&boundary.outputs)
            ]));
        }
    }
    if request.phase == Phase::Before {
        arms.extend(
            terminals
                .iter()
                .map(|terminal| producer(&terminal.producer)),
        );
    }
    // A nested body has a single bound semantic digest. Preserve the entire
    // observation until its call-site bindings can be projected independently.
    let nested = !target.address.call_path().is_empty();
    let guard = nested.then(|| {
        json!([
            request.observed.fingerprint.digest_hex(),
            request.observed.output_order
        ])
    });
    let upstream = plan
        .semantic_material(request.variables, |name| nested || names.contains(name))
        .map_err(unavailable)?;
    let upstream = canonical_fingerprint(json!({
        "scope":"debugger.ingress.v1", "semantic":upstream,"nested":guard,
        "operators":operators, "arms":arms, "inputs":ports(&target.inputs)
    }))
    .map_err(unavailable)?;
    let local = plan
        .semantic_material(request.variables, |name| {
            nested || name == target.address.node_name()
        })
        .map_err(unavailable)?;
    let target=canonical_fingerprint(json!({
        "scope":"debugger.target.v1", "semantic":local, "address":target.address.render(),
        "inputs":ports(&target.inputs), "outputs":ports(&target.outputs), "eligibility":target.replay
    })).map_err(unavailable)?;
    Ok(CutIdentity {
        plan: request.observed.fingerprint,
        upstream,
        target,
    })
}
