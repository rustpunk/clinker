use super::super::types::Type;
use super::{AggregateMode, TypeChecker};
use crate::ast::{Expr, Program, Statement};
use crate::resolve::pass::ResolvedBinding;
use std::collections::HashMap;

/// Return type inference for aggregate function calls.
///
/// - `sum(Integer)` → Integer, `sum(Float)` → Float, `sum(Numeric/Any)` → Numeric
/// - `count(...)` → Integer (always)
/// - `avg(...)` → Float
/// - `min(T)` / `max(T)` → T (preserving input type)
/// - `collect(T)` → Array (element type is currently erased)
/// - `weighted_avg(value, weight)` → Decimal if either arg is decimal, else Float
/// - Unknown names → Any (caller emits a diagnostic via the parser lookahead set)
pub(super) fn aggregate_return_type(name: &str, arg_types: &[Type]) -> Type {
    match name {
        "sum" => arg_types
            .first()
            .map(|t| match t.unwrap_nullable() {
                Type::Int => Type::Int,
                Type::Float => Type::Float,
                // Exact aggregation: sum over a decimal stays decimal.
                Type::Decimal => Type::Decimal,
                Type::Numeric => Type::Numeric,
                _ => Type::Numeric,
            })
            .unwrap_or(Type::Numeric),
        "count" => Type::Int,
        // Avg over a decimal is exact (returns decimal); otherwise Float.
        "avg" => match arg_types.first().map(Type::unwrap_nullable) {
            Some(Type::Decimal) => Type::Decimal,
            _ => Type::Float,
        },
        // weighted_avg over a decimal value or weight is exact (returns
        // decimal); otherwise Float.
        "weighted_avg" => {
            if arg_types
                .iter()
                .any(|t| matches!(t.unwrap_nullable(), Type::Decimal))
            {
                Type::Decimal
            } else {
                Type::Float
            }
        }
        "min" | "max" => arg_types.first().cloned().unwrap_or(Type::Any),
        "collect" => Type::Array,
        _ => Type::Any,
    }
}

impl<'a> TypeChecker<'a> {
    /// enforce aggregate-context rules. Walks the program after type
    /// inference so diagnostics can reference inferred types. Runs in both
    /// `Row` and `GroupBy` modes because Direction 1 (AggCall in Row) applies
    /// universally.
    pub(super) fn check_aggregate_context(&mut self, program: &Program) {
        // Expand let-bindings by collecting a map from LetVar index to the
        // underlying expression. This lets us resolve a LetVar FieldRef to
        // its defining expression (PostgreSQL-style alias expansion).
        let let_exprs: Vec<Expr> = program
            .statements
            .iter()
            .filter_map(|s| match s {
                Statement::Let { expr, .. } => Some(expr.clone()),
                _ => None,
            })
            .collect();

        for stmt in &program.statements {
            self.check_aggregate_context_stmt(stmt, &let_exprs);
        }
    }

    /// Enforce aggregate-context rules on one statement, recursing through
    /// `emit each` / `emit each ... outer` bodies — including a fan-out
    /// nested inside another fan-out, so a nested block's emits and the
    /// aggregate calls inside them are never invisible to this check. A
    /// non-recursive walker that handled only the immediate body silently
    /// admitted aggregates buried one fan-out level deeper.
    fn check_aggregate_context_stmt(&mut self, stmt: &Statement, let_exprs: &[Expr]) {
        match stmt {
            Statement::Emit { expr, .. } => {
                self.agg_function_depth = 0;
                self.walk_agg_ctx(expr, let_exprs);
            }
            // Let bindings are checked through their usage sites
            // (PostgreSQL-style alias expansion): a bare non-grouped
            // field in a let body is only an error if the let var is
            // referenced outside an aggregate function.
            Statement::Let { .. } => {}
            Statement::Filter { predicate, .. } => {
                // Filter in an aggregate transform acts as a row-level
                // gate (WHERE semantics). AggCalls here are rejected in
                // both modes — GroupBy also rejects because aggregates
                // belong in HAVING (not supported), matching PostgreSQL.
                self.agg_function_depth = 0;
                self.walk_agg_ctx_row_only(predicate);
            }
            Statement::EmitEach { source, body, .. }
            | Statement::ExplodeOuter { source, body, .. } => {
                // Fan-out (plain or outer) is a row-level operation: the
                // source must not contain aggregates, and body statements
                // — at every nesting level — obey the same context rules
                // as the surrounding block.
                self.agg_function_depth = 0;
                self.walk_agg_ctx_row_only(source);
                for inner in body {
                    self.check_aggregate_context_stmt(inner, let_exprs);
                }
            }
            _ => {}
        }
    }

    /// Walk with full two-direction enforcement. Used for emit/let RHS.
    fn walk_agg_ctx(&mut self, expr: &Expr, let_exprs: &[Expr]) {
        let mut visited_lets = Vec::new();
        self.walk_agg_ctx_inner(expr, let_exprs, &mut visited_lets);
    }

    fn walk_agg_ctx_inner(
        &mut self,
        expr: &Expr,
        let_exprs: &[Expr],
        visited_lets: &mut Vec<usize>,
    ) {
        match expr {
            Expr::AggCall {
                name, args, span, ..
            } => {
                // Direction 1: AggCall is forbidden in Row mode.
                if matches!(self.aggregate_mode, AggregateMode::Row) {
                    self.error(
                        *span,
                        format!(
                            "aggregate function '{name}' is not allowed in a row-level transform"
                        ),
                        Some(
                            "Move this expression into an 'aggregate:' transform block, or remove the aggregate call"
                                .into(),
                        ),
                    );
                    return;
                }
                // Nested aggregates: forbidden in all modes.
                if self.agg_function_depth > 0 {
                    self.error(
                        *span,
                        format!(
                            "aggregate function '{name}' cannot be nested inside another aggregate"
                        ),
                        None,
                    );
                    return;
                }
                self.agg_function_depth += 1;
                for arg in args {
                    self.walk_agg_ctx_inner(arg, let_exprs, visited_lets);
                }
                self.agg_function_depth -= 1;
            }

            Expr::FieldRef {
                node_id,
                name,
                span,
            } => {
                // Lexical bindings (comprehension vars, closure params) shadow
                // outer bindings and row fields — do not follow them into
                // `let_exprs` or treat them as ungrouped columns.
                if self.lexical_type(name).is_some() {
                    return;
                }

                // Let-binding transparency: if this FieldRef resolves to a
                // LetVar, recurse into the binding expression instead of
                // treating it as a bare column reference. Guard against cycles
                // so a colliding or recursive binding cannot overflow the stack.
                if let Some(Some(ResolvedBinding::LetVar(i))) =
                    self.bindings.get(node_id.0 as usize)
                    && let Some(def_expr) = let_exprs.get(*i)
                {
                    if !visited_lets.contains(i) {
                        visited_lets.push(*i);
                        self.walk_agg_ctx_inner(def_expr, let_exprs, visited_lets);
                        visited_lets.pop();
                    }
                    return;
                }

                if let AggregateMode::GroupBy { group_by_fields } = &self.aggregate_mode
                    && self.agg_function_depth == 0
                    && !group_by_fields.contains(name.as_ref())
                {
                    let msg = format!(
                        "field '{name}' must appear in the GROUP BY list or be used inside an aggregate function"
                    );
                    let group_by_fields = group_by_fields.clone();
                    self.error(
                        *span,
                        msg,
                        Some(format!(
                            "Either add '{name}' to group_by, or wrap this usage in an aggregate call (e.g. max({name})). Current group_by: [{}]",
                            group_by_fields
                                .iter()
                                .cloned()
                                .collect::<Vec<_>>()
                                .join(", ")
                        )),
                    );
                }
            }

            // Per-record provenance fields (`source.row` / `source.file`)
            // cannot appear outside an aggregate function inside an
            // aggregate transform — the residual evaluator at finalize()
            // does not have a current record. Universal SQL practice
            // (Postgres SQLSTATE 42803, DuckDB binder, Trino `$row_id`
            // scan-only, Spark functional-dependency rule, DataFusion #20135).
            Expr::SourceAccess { field, span, .. }
                if matches!(self.aggregate_mode, AggregateMode::GroupBy { .. })
                    && self.agg_function_depth == 0 =>
            {
                self.error(
                    *span,
                    format!(
                        "`source.{field}` is per-record provenance and cannot appear in an aggregate residual expression"
                    ),
                    Some(format!(
                        "Wrap in an aggregate function (e.g., `first($source.{field})`, `min($source.{field})`, `max($source.{field})`)"
                    )),
                );
            }

            // Recurse into children. Literals, $pipeline.*, now,
            // qualified field refs, and wildcards are all exempt.
            Expr::Binary { lhs, rhs, .. } => {
                self.walk_agg_ctx_inner(lhs, let_exprs, visited_lets);
                self.walk_agg_ctx_inner(rhs, let_exprs, visited_lets);
            }
            Expr::Unary { operand, .. } => {
                self.walk_agg_ctx_inner(operand, let_exprs, visited_lets);
            }
            Expr::ArrayLiteral { elements, .. } => {
                for element in elements {
                    self.walk_agg_ctx_inner(element, let_exprs, visited_lets);
                }
            }
            Expr::MapLiteral { entries, .. } => {
                for entry in entries {
                    if let crate::ast::MapKey::Computed(key) = &entry.key {
                        self.walk_agg_ctx_inner(key, let_exprs, visited_lets);
                    }
                    self.walk_agg_ctx_inner(&entry.value, let_exprs, visited_lets);
                }
            }
            Expr::ArrayComprehension {
                item,
                binding,
                source,
                predicate,
                ..
            } => {
                self.walk_agg_ctx_inner(source, let_exprs, visited_lets);
                self.lexical_types
                    .push(HashMap::from([(binding.clone(), Type::Any)]));
                self.walk_agg_ctx_inner(item, let_exprs, visited_lets);
                if let Some(predicate) = predicate {
                    self.walk_agg_ctx_inner(predicate, let_exprs, visited_lets);
                }
                self.lexical_types.pop();
            }
            Expr::Coalesce { lhs, rhs, .. } => {
                self.walk_agg_ctx_inner(lhs, let_exprs, visited_lets);
                self.walk_agg_ctx_inner(rhs, let_exprs, visited_lets);
            }
            Expr::IfThenElse {
                condition,
                then_branch,
                else_branch,
                ..
            } => {
                self.walk_agg_ctx_inner(condition, let_exprs, visited_lets);
                self.walk_agg_ctx_inner(then_branch, let_exprs, visited_lets);
                if let Some(eb) = else_branch {
                    self.walk_agg_ctx_inner(eb, let_exprs, visited_lets);
                }
            }
            Expr::Match { subject, arms, .. } => {
                if let Some(s) = subject {
                    self.walk_agg_ctx_inner(s, let_exprs, visited_lets);
                }
                for arm in arms {
                    self.walk_agg_ctx_inner(&arm.pattern, let_exprs, visited_lets);
                    self.walk_agg_ctx_inner(&arm.body, let_exprs, visited_lets);
                }
            }
            Expr::MethodCall { receiver, args, .. } => {
                self.walk_agg_ctx_inner(receiver, let_exprs, visited_lets);
                for arg in args {
                    self.walk_agg_ctx_inner(arg, let_exprs, visited_lets);
                }
            }
            Expr::WindowCall { args, .. } => {
                for arg in args {
                    self.walk_agg_ctx_inner(arg, let_exprs, visited_lets);
                }
            }
            Expr::IndexAccess {
                receiver, index, ..
            } => {
                self.walk_agg_ctx_inner(receiver, let_exprs, visited_lets);
                self.walk_agg_ctx_inner(index, let_exprs, visited_lets);
            }
            Expr::Closure { param, body, .. } => {
                self.lexical_types
                    .push(HashMap::from([(param.clone(), Type::Any)]));
                self.walk_agg_ctx_inner(body, let_exprs, visited_lets);
                self.lexical_types.pop();
            }
            Expr::Literal { .. }
            | Expr::QualifiedFieldRef { .. }
            | Expr::PipelineAccess { .. }
            | Expr::VarsAccess { .. }
            | Expr::ConfigAccess { .. }
            | Expr::SourceAccess { .. }
            | Expr::QualifiedSourceAccess { .. }
            | Expr::RecordAccess { .. }
            | Expr::DocAccess { .. }
            | Expr::Now { .. }
            | Expr::Wildcard { .. }
            | Expr::AggSlot { .. }
            | Expr::GroupKey { .. } => {}
        }
    }

    /// Walk that enforces Direction 1 only (no AggCall allowed anywhere).
    /// Used for `filter` / `distinct` predicates in aggregate transforms,
    /// matching PostgreSQL WHERE-clause semantics.
    fn walk_agg_ctx_row_only(&mut self, expr: &Expr) {
        match expr {
            Expr::AggCall { name, span, .. } => {
                self.error(
                    *span,
                    format!(
                        "aggregate function '{name}' is not allowed in a filter predicate — aggregates apply after grouping"
                    ),
                    None,
                );
            }
            Expr::Binary { lhs, rhs, .. } => {
                self.walk_agg_ctx_row_only(lhs);
                self.walk_agg_ctx_row_only(rhs);
            }
            Expr::Unary { operand, .. } => self.walk_agg_ctx_row_only(operand),
            Expr::Coalesce { lhs, rhs, .. } => {
                self.walk_agg_ctx_row_only(lhs);
                self.walk_agg_ctx_row_only(rhs);
            }
            Expr::IfThenElse {
                condition,
                then_branch,
                else_branch,
                ..
            } => {
                self.walk_agg_ctx_row_only(condition);
                self.walk_agg_ctx_row_only(then_branch);
                if let Some(eb) = else_branch {
                    self.walk_agg_ctx_row_only(eb);
                }
            }
            Expr::Match { subject, arms, .. } => {
                if let Some(s) = subject {
                    self.walk_agg_ctx_row_only(s);
                }
                for arm in arms {
                    self.walk_agg_ctx_row_only(&arm.pattern);
                    self.walk_agg_ctx_row_only(&arm.body);
                }
            }
            Expr::MethodCall { receiver, args, .. } => {
                self.walk_agg_ctx_row_only(receiver);
                for arg in args {
                    self.walk_agg_ctx_row_only(arg);
                }
            }
            Expr::WindowCall { args, .. } => {
                for arg in args {
                    self.walk_agg_ctx_row_only(arg);
                }
            }
            Expr::IndexAccess {
                receiver, index, ..
            } => {
                self.walk_agg_ctx_row_only(receiver);
                self.walk_agg_ctx_row_only(index);
            }
            Expr::Closure { body, .. } => {
                self.walk_agg_ctx_row_only(body);
            }
            _ => {}
        }
    }
}
