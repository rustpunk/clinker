//! Resolve only the static values referenced by admitted record programs.
//! Other variable scopes stay ineligible until their execution context can
//! be reconstructed. Never copy unrelated channel or pipeline settings.

use super::*;
use clinker_record::Value;
use cxl::analyzer::visitor::{Visitor, walk_expr};
use cxl::ast::Expr;
use cxl::typecheck::pass::TypedProgram;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

pub(super) type Inputs<'a> = BTreeMap<String, Cow<'a, Value>>;

#[derive(Default)]
struct Reads(BTreeSet<String>);

impl Visitor for Reads {
    fn visit_expr(&mut self, expr: &Expr) {
        if let Expr::VarsAccess { key, .. } = expr {
            self.0.insert(key.to_string());
        }
        walk_expr(self, expr);
    }
}

impl Reads {
    fn program(&mut self, program: &TypedProgram) {
        for statement in &program.program.statements {
            self.visit_statement(statement);
        }
    }
    fn operator(&mut self, node: &PlanNode) -> Result<(), CutError> {
        match node {
            PlanNode::Transform {
                resolved: Some(payload),
                ..
            } => self.program(&payload.typed),
            PlanNode::Route {
                branch_programs, ..
            } => {
                for program in branch_programs {
                    self.program(program);
                }
            }
            _ => return Err(CutError::Incomplete),
        }
        Ok(())
    }
}

pub(super) fn resolve<'a>(
    plan: &CompiledPlan,
    request: &Request<'a>,
    target: &PlanNode,
    steps: &[Step<'_>],
) -> Result<Inputs<'a>, CutError> {
    if request.capture != Capture::Record {
        return Ok(BTreeMap::new());
    }
    let mut keys = Reads::default();
    if request.phase == Phase::Before {
        keys.operator(target)?;
    }
    for step in steps {
        if let Operation::Dispatch(node, _) = &step.operation {
            keys.operator(node)?;
        }
    }
    let defaults = plan.config().pipeline.vars.as_ref();
    Ok(keys
        .0
        .into_iter()
        .map(|name| {
            let value = if let Some(value) = request.variables.static_vars.get(&name) {
                Cow::Borrowed(value)
            } else if let Some(decl) = defaults.and_then(|d| d.get(&name))
                && let Some(default) = &decl.default
            {
                Cow::Owned(crate::config::scoped_var::coerce_scoped_var_default(
                    decl.var_type,
                    default,
                ))
            } else {
                // The compiled VarsAccess evaluator returns Null on an absent key.
                Cow::Owned(Value::Null)
            };
            (name, value)
        })
        .collect())
}
