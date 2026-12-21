use std::collections::HashMap;

use regex::Regex;

use super::super::row::ColumnLookup;
use super::super::types::Type;
use super::aggregate::aggregate_return_type;
use super::calls::method_return_type;
use super::{TypeChecker, scoped_var_type_to_type};
use crate::ast::{Expr, LiteralValue, UnaryOp};
use crate::lexer::Span;
use crate::resolve::pass::ResolvedBinding;

/// A construct whose result is one of several branch expressions, so the
/// branches must share one type.
#[derive(Debug, Clone, Copy)]
enum BranchJoin {
    If,
    Match,
    Coalesce,
}

impl BranchJoin {
    fn keyword(self) -> &'static str {
        match self {
            Self::If => "if",
            Self::Match => "match",
            Self::Coalesce => "??",
        }
    }

    /// What the construct's branches are called, plural and singular.
    fn branch_words(self) -> (&'static str, &'static str) {
        match self {
            Self::If => ("branches", "branch"),
            Self::Match => ("arms", "arm"),
            Self::Coalesce => ("sides", "side"),
        }
    }

    /// The branch at `index`, named by its position.
    fn position(self, index: usize) -> String {
        match (self, index) {
            (Self::If, 0) => "the `then` branch".into(),
            (Self::If, _) => "the `else` branch".into(),
            (Self::Match, n) => format!("arm {}", n + 1),
            (Self::Coalesce, 0) => "the left side".into(),
            (Self::Coalesce, _) => "the right side".into(),
        }
    }
}

impl<'a> TypeChecker<'a> {
    /// Reject a join of branches whose types, nullability stripped, include
    /// both a decimal and a float: a decimal never mixes with a float without
    /// an explicit conversion, whether through an operator or through the
    /// branches of an `if`, `match` or `??`. Returns whether it rejected, so
    /// the caller types the join as `Any` and raises no second diagnostic.
    ///
    /// The message gives one fix. When the float branch is an input column
    /// whose type the Source schema declares, the fix is to declare that
    /// column a decimal: the reader then parses the text exactly, so the
    /// author's values are kept and the join is exact. Otherwise there is no
    /// column to retype, and the fix converts the decimal side with
    /// `.to_float()`. No fix converts a float to a decimal, which would keep
    /// the float's binary digits and change the author's values.
    ///
    /// `Numeric` against a decimal stays permissive, as in binary operators: it
    /// may be an integer at run time, and the aggregates' run-time rule covers
    /// what typecheck cannot see. The fix goes in the message rather than in
    /// `help`, which the pipeline's compile diagnostic does not show.
    fn reject_decimal_float_join(
        &mut self,
        span: Span,
        join: BranchJoin,
        branches: &[(&Expr, &Type)],
    ) -> bool {
        let find = |wanted: &Type| {
            branches
                .iter()
                .position(|(_, ty)| ty.unwrap_nullable() == wanted)
                .map(|index| (index, branches[index].0))
        };
        let (Some(decimal), Some(float)) = (find(&Type::Decimal), find(&Type::Float)) else {
            return false;
        };
        let label = |(index, expr): (usize, &Expr)| match expr {
            Expr::FieldRef { name, .. } => format!("`{name}`"),
            _ => join.position(index),
        };
        let (plural, singular) = join.branch_words();
        let fix = match self.declared_input_column(float.1) {
            Some(column) => {
                let (to, from) = if branches[float.0].1.is_nullable() {
                    ("type: { nullable: decimal }", "type: { nullable: float }")
                } else {
                    ("type: decimal", "type: float")
                };
                format!(
                    "declare `{column}` a decimal in its Source schema, `{to}` in place of \
                     `{from}`"
                )
            }
            None => {
                let decimal_fix = match decimal.1 {
                    Expr::FieldRef { name, .. } => format!("`{name}.to_float()`"),
                    _ => "`.to_float()`".to_string(),
                };
                format!("convert the decimal {singular} with {decimal_fix}")
            }
        };
        self.error(
            span,
            format!(
                "cannot mix decimal and float without an explicit cast: the {plural} of this \
                 `{keyword}` are a decimal ({decimal_label}) and a float ({float_label}); \
                 {fix}, so the {plural} have one numeric type",
                keyword = join.keyword(),
                decimal_label = label(decimal),
                float_label = label(float),
            ),
            None,
        );
        true
    }

    // ── Expression checking (bottom-up annotation) ──────────────

    pub(super) fn check_expr(&mut self, expr: &Expr, in_predicate: bool) -> Type {
        match expr {
            Expr::Literal { node_id, value, .. } => {
                let ty = match value {
                    LiteralValue::Int(_) => Type::Int,
                    LiteralValue::Float(_) => Type::Float,
                    LiteralValue::String(_) => Type::String,
                    LiteralValue::Date(_) => Type::Date,
                    LiteralValue::Bool(_) => Type::Bool,
                    LiteralValue::Null => Type::Null,
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::ArrayLiteral {
                node_id, elements, ..
            } => {
                for element in elements {
                    self.check_expr(element, in_predicate);
                }
                self.set_type(*node_id, Type::Array);
                Type::Array
            }

            Expr::MapLiteral {
                node_id, entries, ..
            } => {
                for entry in entries {
                    if let crate::ast::MapKey::Computed(key) = &entry.key {
                        let key_ty = self.check_expr(key, in_predicate);
                        if !matches!(key_ty.unwrap_nullable(), Type::String | Type::Any) {
                            self.error(
                                key.span(),
                                format!("computed map key must be String, got {key_ty}"),
                                Some("convert the key explicitly with `.to_string()`".into()),
                            );
                        }
                    }
                    self.check_expr(&entry.value, in_predicate);
                }
                self.set_type(*node_id, Type::Map);
                Type::Map
            }

            Expr::ArrayComprehension {
                node_id,
                item,
                binding,
                source,
                predicate,
                ..
            } => {
                let source_ty = self.check_expr(source, in_predicate);
                if !matches!(source_ty.unwrap_nullable(), Type::Array | Type::Any) {
                    self.error(
                        source.span(),
                        format!("array comprehension requires an Array source, got {source_ty}"),
                        Some("handle null explicitly or provide an Array-valued expression".into()),
                    );
                }
                self.lexical_types
                    .push(HashMap::from([(binding.clone(), Type::Any)]));
                self.check_expr(item, in_predicate);
                if let Some(predicate) = predicate {
                    let predicate_ty = self.check_expr(predicate, in_predicate);
                    if !matches!(predicate_ty, Type::Bool | Type::Any) {
                        self.error(
                            predicate.span(),
                            format!(
                                "array-comprehension predicate must be Bool, got {predicate_ty}"
                            ),
                            Some("use an explicit boolean comparison".into()),
                        );
                    }
                }
                self.lexical_types.pop();
                self.set_type(*node_id, Type::Array);
                Type::Array
            }

            Expr::FieldRef {
                node_id,
                name,
                span,
            } => {
                if let Some(ty) = self.lexical_type(name) {
                    self.set_type(*node_id, ty.clone());
                    return ty;
                }
                let binding = self
                    .bindings
                    .get(node_id.0 as usize)
                    .and_then(|b| b.as_ref());
                let ty = match binding {
                    Some(ResolvedBinding::Field(_)) => {
                        // Check schema for declared type via row lookup
                        match self.schema.lookup(name) {
                            ColumnLookup::Declared(declared) => declared.clone(),
                            ColumnLookup::PassThrough(_tail_id) => {
                                // TODO: upgrade to Type::PassThrough(TailVarId)
                                // once composition unification needs tail identity.
                                Type::Any
                            }
                            ColumnLookup::Unknown => Type::Any, // Will be inferred from usage
                            ColumnLookup::Ambiguous(matches) => {
                                // Bare `FieldRef` over a combine merged row
                                // where `name` resolves to multiple declared
                                // fields. Emit a loud error with a precise
                                // "qualify with X or Y" suggestion rather
                                // than silently typing as Any. Reachable only
                                // from combine body typechecks (C.1.3).
                                // Where the row lets only one of the
                                // matches be named (the others came through
                                // a composition port that does not declare
                                // them), nothing is ambiguous: the bare name
                                // still reads no column at run time, so the
                                // author writes the one qualified name.
                                let suggestions: Vec<String> =
                                    matches.iter().map(|qf| qf.to_string()).collect();
                                let (message, help) = match suggestions.as_slice() {
                                    [only] => (
                                        format!(
                                            "field '{name}' is on more than one input, and \
                                             only `{only}` may be named here"
                                        ),
                                        format!("write the qualified name: `{only}`"),
                                    ),
                                    _ => (
                                        format!(
                                            "field '{name}' is ambiguous — matches multiple \
                                             inputs"
                                        ),
                                        format!(
                                            "qualify the reference: `{}`",
                                            suggestions.join("` or `")
                                        ),
                                    ),
                                };
                                self.error(*span, message, Some(help));
                                Type::Any
                            }
                        }
                    }
                    Some(ResolvedBinding::LetVar(i)) => {
                        // Infer the let-var's type from its binding RHS so it
                        // participates in the operand checks below like any
                        // other value. An `Any`-typed let-var would unify with
                        // everything and silently bypass the arithmetic /
                        // comparison / method checks.
                        self.let_binding_nodes
                            .get(*i)
                            .copied()
                            .map(|node| self.get_type(node))
                            .unwrap_or(Type::Any)
                    }
                    Some(ResolvedBinding::IteratorBinding) => Type::Any, // `it` — runtime type
                    _ => Type::Any,
                };
                self.set_type(*node_id, ty.clone());
                let _ = span;
                ty
            }

            Expr::QualifiedFieldRef { node_id, parts, .. } => {
                // Phase Combine C.1.0.4 — resolve 2-part refs against the
                // input row via `lookup_qualified`. Exact match on the
                // `(qualifier, name)` pair means `Ambiguous` is
                // structurally unreachable (defensively flattened to
                // `Any`). 3+ part refs are not decomposable (e.g.
                // multi-record `source.record_type.field`); they stay
                // `Type::Any` and will surface as E304 / E308 in the
                // combine bind_schema arm (C.1.1 / C.1.3).
                let ty = if parts.len() == 2 {
                    match self.schema.lookup_qualified(&parts[0], &parts[1]) {
                        ColumnLookup::Declared(declared) => declared.clone(),
                        ColumnLookup::PassThrough(_)
                        | ColumnLookup::Unknown
                        | ColumnLookup::Ambiguous(_) => Type::Any,
                    }
                } else {
                    Type::Any
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::PipelineAccess { node_id, field, .. } => {
                let ty = match &**field {
                    "start_time" => Type::DateTime,
                    "name" | "execution_id" | "batch_id" => Type::String,
                    "total_count" | "ok_count" | "dlq_count" | "filtered_count"
                    | "distinct_count" => Type::Int,
                    other => self
                        .scoped_vars
                        .pipeline
                        .get(other)
                        .copied()
                        .map(scoped_var_type_to_type)
                        .unwrap_or(Type::Any),
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::VarsAccess { node_id, key, .. } => {
                let ty = self
                    .scoped_vars
                    .static_vars
                    .get(&**key)
                    .copied()
                    .map(scoped_var_type_to_type)
                    .unwrap_or(Type::Any);
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::ConfigAccess { node_id, param, .. } => {
                // Type from the composition's declared config schema. An
                // unknown param was already rejected by the resolver, so the
                // `Any` fallback only shields the typecheck pass from cascading
                // on an already-diagnosed read.
                let ty = self
                    .scoped_vars
                    .config
                    .get(&**param)
                    .copied()
                    .map(scoped_var_type_to_type)
                    .unwrap_or(Type::Any);
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::SourceAccess { node_id, field, .. } => {
                let ty = match &**field {
                    "file" | "path" | "batch" | "name" => Type::String,
                    "row" | "count" => Type::Int,
                    "ingestion_timestamp" => Type::DateTime,
                    other => self
                        .scoped_vars
                        .source
                        .get(other)
                        .copied()
                        .map(scoped_var_type_to_type)
                        .unwrap_or(Type::Any),
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::QualifiedSourceAccess { node_id, field, .. } => {
                // qualified source access only addresses
                // user-declared keys (builtin source members aren't
                // valid through the qualifier). Type comes from the
                // same registry as the unqualified form.
                let ty = self
                    .scoped_vars
                    .source
                    .get(&**field)
                    .copied()
                    .map(scoped_var_type_to_type)
                    .unwrap_or(Type::Any);
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::RecordAccess { node_id, field, .. } => {
                // `$record.<key>` reads against the declared registry —
                // the resolver already rejected undeclared keys, so a miss
                // here implies an internal bug. Fall through to Any rather
                // than re-emitting a diagnostic.
                let ty = self
                    .scoped_vars
                    .record
                    .get(&**field)
                    .copied()
                    .map(scoped_var_type_to_type)
                    .unwrap_or(Type::Any);
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::DocAccess { node_id, .. } => {
                // `$doc.<section>.<field>` types as `Any` until envelope
                // section schemas flow through typecheck context (added
                // alongside the per-source envelope config wiring).
                // `Any` unifies with everything so arithmetic and
                // comparison expressions remain well-typed; runtime
                // evaluation yields the actual envelope value or
                // `Value::Null` for an undeclared section / field.
                self.set_type(*node_id, Type::Any);
                Type::Any
            }

            Expr::Now { node_id, .. } => {
                self.set_type(*node_id, Type::DateTime);
                Type::DateTime
            }

            Expr::Wildcard { node_id, .. } => {
                self.set_type(*node_id, Type::Any);
                Type::Any
            }

            // Extractor-produced leaves: never present during typecheck pass.
            // Types are assigned during aggregate extraction, not here.
            Expr::AggSlot { node_id, .. } | Expr::GroupKey { node_id, .. } => {
                self.set_type(*node_id, Type::Any);
                Type::Any
            }

            Expr::Binary {
                node_id,
                op,
                lhs,
                rhs,
                span,
            } => {
                let lt = self.check_expr(lhs, in_predicate);
                let rt = self.check_expr(rhs, in_predicate);
                let ty = self.check_binary_op(*node_id, *op, &lt, &rt, *span);
                self.infer_field_type_from_binary(*op, lhs, rhs, &lt, &rt);
                ty
            }

            Expr::Unary {
                node_id,
                op,
                operand,
                ..
            } => {
                let inner = self.check_expr(operand, in_predicate);
                let ty = match op {
                    UnaryOp::Neg => {
                        if inner.is_nullable() {
                            Type::nullable(inner.unwrap_nullable().clone())
                        } else {
                            inner
                        }
                    }
                    UnaryOp::Not => {
                        if inner.is_nullable() {
                            Type::nullable(Type::Bool)
                        } else {
                            Type::Bool
                        }
                    }
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::Coalesce {
                node_id,
                lhs,
                rhs,
                span,
            } => {
                let lt = self.check_expr(lhs, in_predicate);
                let rt = self.check_expr(rhs, in_predicate);
                // Coalesce strips nullability from left operand
                let inner = lt.unwrap_nullable();
                let ty = if self.reject_decimal_float_join(
                    *span,
                    BranchJoin::Coalesce,
                    &[(lhs.as_ref(), &lt), (rhs.as_ref(), &rt)],
                ) {
                    Type::Any
                } else {
                    inner.unify(&rt).unwrap_or(rt)
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::IfThenElse {
                node_id,
                condition,
                then_branch,
                else_branch,
                span,
            } => {
                self.check_expr(condition, in_predicate);
                let then_ty = self.check_expr(then_branch, in_predicate);
                let ty = if let Some(eb) = else_branch {
                    let else_ty = self.check_expr(eb, in_predicate);
                    if self.reject_decimal_float_join(
                        *span,
                        BranchJoin::If,
                        &[(then_branch.as_ref(), &then_ty), (eb.as_ref(), &else_ty)],
                    ) {
                        Type::Any
                    } else {
                        then_ty.unify(&else_ty).unwrap_or(Type::Any)
                    }
                } else {
                    // Missing else → result could be Null
                    Type::nullable(then_ty)
                };
                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::Match {
                node_id,
                subject,
                arms,
                span,
            } => {
                if let Some(s) = subject {
                    self.check_expr(s, in_predicate);
                }

                // Check for wildcard arm
                let has_wildcard = arms
                    .iter()
                    .any(|arm| matches!(arm.pattern, Expr::Wildcard { .. }));
                if !has_wildcard {
                    self.error(
                        *span,
                        "match expression must have a '_' (wildcard) catch-all arm".into(),
                        Some("Add '_ => <default_value>' as the last arm".into()),
                    );
                }

                let mut result_ty = Type::Any;
                let mut body_types = Vec::with_capacity(arms.len());
                for arm in arms {
                    // A pattern is compared with the subject, not joined with
                    // the other arms, so only the bodies are branches.
                    self.check_expr(&arm.pattern, in_predicate);
                    let body_ty = self.check_expr(&arm.body, in_predicate);
                    result_ty = result_ty.unify(&body_ty).unwrap_or(Type::Any);
                    body_types.push(body_ty);
                }
                let branches: Vec<(&Expr, &Type)> =
                    arms.iter().map(|arm| &arm.body).zip(&body_types).collect();
                if self.reject_decimal_float_join(*span, BranchJoin::Match, &branches) {
                    result_ty = Type::Any;
                }
                self.set_type(*node_id, result_ty.clone());
                result_ty
            }

            Expr::MethodCall {
                node_id,
                receiver,
                method,
                args,
                span,
            } => {
                let module_binding = self
                    .bindings
                    .get(node_id.0 as usize)
                    .and_then(|binding| binding.as_ref())
                    .and_then(|binding| match binding {
                        ResolvedBinding::ModuleFunction(module, name) => {
                            Some((module.clone(), name.clone()))
                        }
                        _ => None,
                    });
                if let Some((module, name)) = module_binding {
                    let arg_types = args
                        .iter()
                        .map(|arg| self.check_expr(arg, in_predicate))
                        .collect::<Vec<_>>();
                    let ty = self.check_module_function_call(
                        &module,
                        &name,
                        receiver,
                        method,
                        args,
                        &arg_types,
                        *span,
                        in_predicate,
                    );
                    self.set_type(*node_id, ty.clone());
                    return ty;
                }

                // `$window.lag(n).<field>` style postfix-field chain on a
                // positional window builtin. The result type is the
                // upstream row's declared type for `field`; an unknown
                // field name surfaces as a typecheck error here rather
                // than silently producing Null at runtime.
                if args.is_empty()
                    && let Expr::WindowCall { function, .. } = &**receiver
                    && matches!(&**function, "first" | "last" | "lag" | "lead")
                {
                    // Recurse into the WindowCall to typecheck its args
                    // (e.g. the integer offset on `lag(1)`).
                    self.check_expr(receiver, in_predicate);
                    let ty = match self.schema.lookup(method) {
                        // Out-of-bounds positional (lag past partition
                        // start, lead past partition end) returns Null at
                        // runtime, so the chain's result is always
                        // nullable regardless of the upstream column's
                        // declared nullability.
                        ColumnLookup::Declared(declared) => Type::nullable(declared.clone()),
                        // Open row (composition tail / source-without-
                        // declared-schema) — we cannot prove the field
                        // exists upstream at compile time. Type::Any
                        // mirrors how `FieldRef` handles open rows.
                        ColumnLookup::PassThrough(_) => Type::Any,
                        ColumnLookup::Unknown => {
                            // Closed row, field genuinely absent. Treat
                            // identically to a bare `FieldRef` typo.
                            self.error(
                                *span,
                                format!(
                                    "field '{}' is not in the upstream row schema for $window.{}()",
                                    method, function
                                ),
                                Some(
                                    "ensure the upstream node emits this field, or correct the spelling"
                                        .into(),
                                ),
                            );
                            Type::Any
                        }
                        ColumnLookup::Ambiguous(_) => {
                            // Bare field reference on a merged-row receiver
                            // is ambiguous — same shape the FieldRef arm
                            // handles for combine inputs.
                            self.error(
                                *span,
                                format!(
                                    "field '{}' on $window.{}() is ambiguous in the upstream row schema",
                                    method, function
                                ),
                                Some(
                                    "qualify the upstream input or rename the field upstream"
                                        .into(),
                                ),
                            );
                            Type::Any
                        }
                    };
                    self.set_type(*node_id, ty.clone());
                    return ty;
                }

                let recv_ty = self.check_expr(receiver, in_predicate);
                let mut arg_types = Vec::new();
                for arg in args {
                    arg_types.push(self.check_expr(arg, in_predicate));
                }

                // Try to pre-compile regex for .matches(), .find(), .capture()
                if matches!(&**method, "matches" | "find" | "capture")
                    && let Some(first_arg) = args.first()
                    && let Expr::Literal {
                        value: LiteralValue::String(pattern),
                        span: arg_span,
                        ..
                    } = first_arg
                {
                    match Regex::new(pattern) {
                        Ok(re) => {
                            self.regexes[node_id.0 as usize] = Some(re);
                        }
                        Err(e) => {
                            self.error(*arg_span, format!("invalid regex pattern: {}", e), None);
                        }
                    }
                }

                // Look up return type from registry. `self.registry` is a
                // shared `&BuiltinRegistry`, so `def` borrows the registry (not
                // `*self`) and the `&mut self` validation call below is free.
                let registry = self.registry;
                let ty = if let Some(def) = registry.lookup_method(method) {
                    // Validate receiver / arity / argument types against the
                    // registered signature. Mismatches are recorded but we keep
                    // computing the return type so one pass surfaces every
                    // downstream error too.
                    self.check_method_signature(def, method, &recv_ty, &arg_types, args, *span);
                    method_return_type(method, &recv_ty, def)
                } else {
                    Type::Any
                };

                // Null propagation: nullable receiver → nullable result (except is_null, type_of)
                let ty = if recv_ty.is_nullable()
                    && !matches!(&**method, "is_null" | "type_of" | "catch" | "is_empty")
                {
                    Type::nullable(ty)
                } else {
                    ty
                };

                self.set_type(*node_id, ty.clone());
                let _ = span;
                ty
            }

            Expr::WindowCall {
                node_id,
                function,
                args,
                span,
            } => {
                let is_predicate_fn =
                    matches!(&**function, "any" | "every" | "exists" | "not_exists");

                // Check for nested window calls inside predicate_expr
                if in_predicate {
                    self.error(*span,
                        format!("$window.{}() cannot be called inside a $window.any/every/exists/not_exists predicate", function),
                        Some("Move the window call outside the predicate expression".into()));
                }

                // Type check arguments
                for arg in args {
                    self.check_expr(arg, is_predicate_fn);
                }

                // Check numeric requirement for sum/cumulative_sum/avg.
                // `Decimal` is accepted: the window sum/cumulative_sum/avg
                // slices accumulate decimals exactly (see `window_context`), so
                // an exact decimal window total/average stays exact rather than
                // routing through binary float.
                if matches!(&**function, "sum" | "cumulative_sum" | "avg") {
                    for arg in args {
                        let arg_ty = self.get_type(arg.node_id());
                        let inner = arg_ty.unwrap_nullable();
                        if !matches!(
                            inner,
                            Type::Int | Type::Float | Type::Decimal | Type::Numeric | Type::Any
                        ) {
                            self.error(
                                arg.span(),
                                format!(
                                    "window.{}() requires a Numeric argument, got {}",
                                    function, arg_ty
                                ),
                                Some(
                                    "Use a numeric field or convert with .to_int() / .to_float() / .to_decimal()"
                                        .into(),
                                ),
                            );
                        }
                    }
                }

                // Predicate-fold builtins: enforce arity 1 and Bool-typed
                // predicate so the eval-time three-valued fold has a
                // well-typed input.
                if is_predicate_fn {
                    match args.len() {
                        1 => {
                            let arg_ty = self.get_type(args[0].node_id());
                            let inner = arg_ty.unwrap_nullable();
                            if !matches!(inner, Type::Bool | Type::Any) {
                                self.error(
                                    args[0].span(),
                                    format!(
                                        "window.{}() requires a Bool argument, got {}",
                                        function, arg_ty
                                    ),
                                    Some("Use a boolean expression like `amount > 100`".into()),
                                );
                            }
                        }
                        n => self.error(
                            *span,
                            format!("window.{}() takes exactly 1 argument, got {}", function, n),
                            None,
                        ),
                    }
                }

                // Unregistered window names are a typecheck error.
                // Letting them fall through to `Type::Any` lets a
                // misspelled `$window.row_numbr()` reach eval-time and
                // silently return `Value::Null` from the catch-all arm —
                // a class of silent-Null bug this pass exists to catch.
                let ty = match self.registry.lookup_window(function) {
                    Some(def) => Type::from_type_tag(def.return_type),
                    None => {
                        self.error(
                            *span,
                            format!("unknown window function $window.{}()", function),
                            Some(
                                "Use one of the registered window functions: row_number, rank, dense_rank, count, sum, cumulative_sum, avg, min, max, first, last, first_value, last_value, lag, lead, any, every, exists, not_exists, collect, distinct"
                                    .into(),
                            ),
                        );
                        Type::Any
                    }
                };

                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::AggCall {
                node_id,
                name,
                args,
                span,
            } => {
                // Type-check arguments (even in row context — Direction 1
                // enforcement happens in `check_aggregate_context` so that a
                // single pass over the tree produces all diagnostics).
                let mut arg_types = Vec::with_capacity(args.len());
                for arg in args {
                    arg_types.push(self.check_expr(arg, in_predicate));
                }

                let ty = aggregate_return_type(name, &arg_types);

                // Numeric guard for sum/avg (same pattern as window sum/avg).
                // `Decimal` is accepted: the SumState/AvgState decimal paths
                // aggregate exactly, so an exact monetary total/average stays
                // in the decimal domain instead of being pushed through the
                // binary-float rounding decimal exists to avoid. weighted_avg
                // aggregates decimals exactly too, and only rejects a decimal
                // mixed with a binary float (the two cannot combine exactly).
                match &**name {
                    "sum" | "avg" => {
                        if let Some(arg_ty) = arg_types.first() {
                            let inner = arg_ty.unwrap_nullable();
                            if !matches!(
                                inner,
                                Type::Int | Type::Float | Type::Decimal | Type::Numeric | Type::Any
                            ) {
                                self.error(
                                    *span,
                                    format!("{name}() requires a Numeric argument, got {arg_ty}"),
                                    Some(
                                        "Use a numeric field or convert with .to_int() / .to_float() / .to_decimal()"
                                            .into(),
                                    ),
                                );
                            }
                        }
                    }
                    "weighted_avg" => {
                        if arg_types.len() != 2 {
                            self.error(
                                *span,
                                "weighted_avg() requires exactly two arguments (value, weight)"
                                    .into(),
                                None,
                            );
                        } else {
                            // A decimal value or weight now aggregates exactly
                            // (the accumulator has an exact decimal path). But a
                            // decimal in one position mixed with a binary float
                            // in the other cannot combine exactly — reject it
                            // the same way `decimal * float` is rejected in
                            // ordinary arithmetic, rather than silently drop the
                            // total. `Numeric` admits `Float` at runtime and
                            // does not unify with `Decimal` (see `Type::unify`),
                            // so it is rejected against a decimal too; `Any`
                            // stays permissive here, and a group that turns out
                            // to mix the two fails at run time with the
                            // aggregate's decimal-and-float error.
                            let has_decimal = arg_types
                                .iter()
                                .any(|t| matches!(t.unwrap_nullable(), Type::Decimal));
                            let has_float = arg_types.iter().any(|t| {
                                matches!(t.unwrap_nullable(), Type::Float | Type::Numeric)
                            });
                            if has_decimal && has_float {
                                self.error(
                                    *span,
                                    "weighted_avg() cannot mix a decimal argument with a float or numeric argument"
                                        .into(),
                                    Some(
                                        "Convert with .to_decimal() or .to_float() so the value and weight share one numeric domain"
                                            .into(),
                                    ),
                                );
                            }
                        }
                    }
                    _ => {}
                }

                self.set_type(*node_id, ty.clone());
                ty
            }

            Expr::IndexAccess {
                node_id,
                receiver,
                index,
                ..
            } => {
                // Typecheck the children; downstream dispatch decides
                // array-vs-map by receiver value type. The result type
                // is Any because the index target's element type is
                // not statically known here (Array element type is not
                // tracked, and Map values are untyped at this layer).
                self.check_expr(receiver, in_predicate);
                self.check_expr(index, in_predicate);
                self.set_type(*node_id, Type::Any);
                Type::Any
            }

            Expr::Closure {
                node_id,
                param,
                body,
                ..
            } => {
                // Standalone closure typecheck happens here only for
                // diagnostics — `MethodCall` callsites typecheck the
                // body with the closure parameter introduced into
                // scope. The closure as a value has no runtime type.
                self.lexical_types
                    .push(HashMap::from([(param.clone(), Type::Any)]));
                self.check_expr(body, in_predicate);
                self.lexical_types.pop();
                self.set_type(*node_id, Type::Any);
                Type::Any
            }
        }
    }
}
