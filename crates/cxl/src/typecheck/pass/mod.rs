use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use indexmap::IndexMap;
use regex::Regex;

use super::row::{ColumnLookup, QualifiedField, Row};
use super::types::Type;
use crate::ast::{Expr, NodeId, Program, Statement};
use crate::builtins::BuiltinRegistry;
use crate::lexer::Span;
use crate::resolve::pass::{ResolvedBinding, ResolvedProgram};
use crate::resolve::scoped_vars::{ScopedVarType, ScopedVarsRegistry};

mod aggregate;
mod calls;
mod expr;
mod ops;
#[cfg(test)]
mod tests;

/// Aggregate context mode for typecheck enforcement.
///
/// `Row` is the default for ordinary row-level transforms and rejects any
/// `Expr::AggCall`. `GroupBy` is set for transforms declared via the
/// `aggregate:` YAML block and additionally enforces that bare field
/// references outside an aggregate call appear in the `group_by` field set.
///
/// Mirrors the PostgreSQL `parseCheckAggregates` / Spark `CheckAnalysis`
/// two-mode pattern: aggregate-context typecheck is a separate pass gated by
/// this flag.
#[derive(Debug, Clone)]
pub enum AggregateMode {
    /// Row-level transform. Any `Expr::AggCall` is an error.
    Row,
    /// Aggregate transform. Bare `FieldRef` not in `group_by_fields` and not
    /// inside an `AggCall` is an error.
    GroupBy { group_by_fields: HashSet<String> },
}

/// A diagnostic produced by the type checker.
#[derive(Debug, Clone)]
pub struct TypeDiagnostic {
    pub span: Span,
    pub message: String,
    pub help: Option<String>,
    /// Secondary span for cross-expression conflicts.
    pub related_span: Option<Span>,
    /// Is this a warning (true) or error (false)?
    pub is_warning: bool,
}

/// A constraint from a single usage site of a field.
#[derive(Debug, Clone)]
struct FieldConstraint {
    inferred_type: Type,
    span: Span,
}

/// Output of the type checker. Flat struct — takes ownership of ResolvedProgram fields.
/// Distinct type: compiler enforces Program → ResolvedProgram → TypedProgram ordering.
/// Must be Send + Sync for Arc sharing across rayon workers.
#[derive(Debug)]
pub struct TypedProgram {
    pub program: Program,
    pub bindings: Vec<Option<ResolvedBinding>>,
    /// Planner-admitted module declarations used to lower resolved module
    /// constants and functions without filesystem access.
    pub runtime_modules: Arc<crate::module_eval::RuntimeModuleRegistry>,
    /// Per-node type annotation, indexed by NodeId.
    pub types: Vec<Option<Type>>,
    /// Inferred field types for runtime DLQ validation. Deterministic
    /// iteration order.
    ///
    /// Keyed by `QualifiedField` to match the `Row.declared`
    /// representation — schema-declared fields may carry a qualifier
    /// (combine merged rows, Phase Combine C.1.0). For non-combine
    /// nodes every entry is bare. Callers that need a flat string list
    /// should use `.keys().map(|qf| qf.name.to_string())`.
    pub field_types: IndexMap<QualifiedField, Type>,
    /// Pre-compiled regex literals, indexed by NodeId.
    pub regexes: Vec<Option<Regex>>,
    /// Total node count.
    pub node_count: u32,
    /// Bound output row for the node this program was typechecked for.
    /// Populated by `bind_schema` after running shape-specific row
    /// propagation (Transform widens, Aggregate projects group-by +
    /// aggregates, Combine emits a fresh body row). The input-seeded
    /// value is `Row::closed(IndexMap::new(), Span::default())`;
    /// consumers observe the populated row after `bind_schema` completes.
    pub output_row: Row,
    /// Original CXL source text this program was parsed from. Populated
    /// by production callers (the pipeline compiler) so runtime
    /// [`crate::eval::EvalError`] diagnostics can render the offending
    /// expression with a caret on the failing span. `None` for synthetic
    /// programs and standalone tests that do not exercise the diagnostic
    /// renderer.
    pub source: Option<Arc<str>>,
}

impl TypedProgram {
    /// Attach the original CXL source text. Production pipeline-compile
    /// callers set this so [`crate::eval::EvalError`] miette rendering
    /// can underline the offending subexpression.
    pub fn with_source(mut self, source: Arc<str>) -> Self {
        self.source = Some(source);
        self
    }
}

/// Run Phase C: type-check a resolved program in row-level mode (the
/// historical default). Equivalent to `type_check_with_mode(resolved, schema,
/// AggregateMode::Row)`. Most call sites use this entry point.
pub fn type_check(
    resolved: ResolvedProgram,
    schema: &Row,
) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    type_check_with_mode(resolved, schema, AggregateMode::Row)
}

/// Run Phase C with an explicit aggregate-mode. `AggregateMode::GroupBy`
/// enables the two-direction aggregate context checks documented on
/// `AggregateMode`.
pub fn type_check_with_mode(
    resolved: ResolvedProgram,
    schema: &Row,
    aggregate_mode: AggregateMode,
) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    type_check_with_mode_and_vars(
        resolved,
        schema,
        aggregate_mode,
        &ScopedVarsRegistry::default(),
    )
}

/// Run Phase C with explicit aggregate-mode and scoped-vars registry.
///
/// Reads of declared `$pipeline.<key>` / `$source.<key>` resolve to the
/// declared type (mapped via [`scoped_var_type_to_type`]); undeclared keys
/// would have been rejected at resolve time and never reach the
/// typechecker, so this lookup is total for any resolver-accepted access.
pub fn type_check_with_mode_and_vars(
    resolved: ResolvedProgram,
    schema: &Row,
    aggregate_mode: AggregateMode,
    scoped_vars: &ScopedVarsRegistry,
) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    type_check_returning_program(resolved, schema, aggregate_mode, scoped_vars)
        .map_err(|(diagnostics, _)| diagnostics)
}

/// [`type_check_with_mode_and_vars`], handing the resolved program back
/// with the diagnostics when the check fails, so a caller that needs to
/// typecheck the program again (against a row with other column types, say)
/// has it without keeping a copy on the path where the check passes.
pub fn type_check_returning_program(
    resolved: ResolvedProgram,
    schema: &Row,
    aggregate_mode: AggregateMode,
    scoped_vars: &ScopedVarsRegistry,
) -> Result<TypedProgram, (Vec<TypeDiagnostic>, ResolvedProgram)> {
    let registry = BuiltinRegistry::new();
    let node_count = resolved.node_count;

    // Destructure resolved to avoid borrow conflicts
    let ResolvedProgram {
        program,
        bindings,
        node_count: _,
    } = resolved;

    // Root node of each top-level `let` RHS, in declaration order. Matches the
    // `ResolvedBinding::LetVar(i)` index for top-level lets (nested emit-each /
    // closure bindings sit above these on the resolver's scope stack and are
    // popped before the next top-level statement, so they never shift a
    // top-level let's ordinal).
    let let_binding_nodes: Vec<NodeId> = program
        .statements
        .iter()
        .filter_map(|s| match s {
            Statement::Let { expr, .. } => Some(expr.node_id()),
            _ => None,
        })
        .collect();

    let mut checker = TypeChecker {
        bindings: &bindings,
        schema,
        registry: &registry,
        scoped_vars,
        types: vec![None; node_count as usize],
        regexes: vec![None; node_count as usize],
        field_constraints: HashMap::new(),
        let_binding_nodes,
        lexical_types: Vec::new(),
        diagnostics: Vec::new(),
        aggregate_mode: aggregate_mode.clone(),
        agg_function_depth: 0,
    };

    // Pass 1: Constraint collection + Pass 2: Bottom-up annotation (single walk)
    for stmt in &program.statements {
        checker.check_statement(stmt);
    }

    // Unify per-field constraints
    checker.unify_field_constraints();

    // Phase C semantic checks
    checker.check_emit_count(&program);
    checker.check_aggregate_context(&program);

    // Build field_types map
    let field_types = checker.build_field_type_map();

    let has_errors = checker.diagnostics.iter().any(|d| !d.is_warning);
    if has_errors {
        let diagnostics = checker.diagnostics;
        return Err((
            diagnostics,
            ResolvedProgram {
                program,
                bindings,
                node_count,
            },
        ));
    }

    // Extract from checker (partial moves release the borrow on `bindings`)
    let types = checker.types;
    let regexes = checker.regexes;

    Ok(TypedProgram {
        program,
        bindings,
        runtime_modules: Arc::clone(&scoped_vars.runtime_modules),
        types,
        field_types,
        regexes,
        node_count,
        output_row: Row::closed(IndexMap::new(), Span::default()),
        source: None,
    })
}

struct TypeChecker<'a> {
    bindings: &'a [Option<ResolvedBinding>],
    schema: &'a Row,
    registry: &'a BuiltinRegistry,
    /// User-declared `$pipeline.<key>` / `$source.<key>` / `$record.<key>`
    /// types; consulted on every PipelineAccess / SourceAccess after the
    /// builtin-member shortcut misses.
    scoped_vars: &'a ScopedVarsRegistry,
    types: Vec<Option<Type>>,
    regexes: Vec<Option<Regex>>,
    field_constraints: HashMap<String, Vec<FieldConstraint>>,
    /// Root `NodeId` of each top-level `let` binding's RHS, in declaration
    /// order. `ResolvedBinding::LetVar(i)` indexes this to recover a let-var's
    /// type from its RHS node.
    ///
    /// Soundness: a *genuine* top-level let-var reference has `i` equal to that
    /// let's ordinal here, and — because the resolver forbids forward
    /// references and statements are walked in order — its RHS was annotated
    /// before the reference is visited, so `get_type` returns the real type.
    /// `LetVar(i)` is *also* produced for emit-each iterators and closure
    /// params; their scope-stack index either exceeds this vec (→ `Type::Any`)
    /// or aliases a *later* top-level let whose RHS is not yet annotated at that
    /// point in the walk (→ `Type::Any` via the unset default). Both erase to
    /// `Any`, which is correct: an iterator/closure element type is unknown
    /// here. No index ever aliases an already-annotated unrelated binding.
    let_binding_nodes: Vec<NodeId>,
    /// Lexical types for admitted module parameters and closure binders while
    /// a retained declaration body is checked. Later entries shadow earlier
    /// ones.
    lexical_types: Vec<HashMap<Box<str>, Type>>,
    diagnostics: Vec<TypeDiagnostic>,
    // Note: in_predicate_expr tracking is done via the resolver's context,
    // but we track it here for the nested-window check
    aggregate_mode: AggregateMode,
    /// Depth counter for the `check_aggregate_context` walk. When > 0 we are
    /// inside the arguments of an AggCall; bare FieldRefs are exempted from
    /// the "must appear in group_by" check.
    agg_function_depth: u32,
}

/// Convert a [`ScopedVarType`] (the config-mirroring tag) to the CXL
/// [`Type`]. `Date`/`DateTime` map to their distinct CXL types — strict
/// mode coerces only at the eval boundary, not at typecheck.
fn scoped_var_type_to_type(t: ScopedVarType) -> Type {
    match t {
        ScopedVarType::String => Type::String,
        ScopedVarType::Int => Type::Int,
        ScopedVarType::Float => Type::Float,
        ScopedVarType::Bool => Type::Bool,
        ScopedVarType::Date => Type::Date,
        ScopedVarType::DateTime => Type::DateTime,
    }
}

impl<'a> TypeChecker<'a> {
    fn set_type(&mut self, node_id: NodeId, ty: Type) {
        let idx = node_id.0 as usize;
        if idx < self.types.len() {
            self.types[idx] = Some(ty);
        }
    }

    fn get_type(&self, node_id: NodeId) -> Type {
        let idx = node_id.0 as usize;
        self.types
            .get(idx)
            .and_then(|t| t.clone())
            .unwrap_or(Type::Any)
    }

    fn add_constraint(&mut self, field: &str, ty: Type, span: Span) {
        self.field_constraints
            .entry(field.to_string())
            .or_default()
            .push(FieldConstraint {
                inferred_type: ty,
                span,
            });
    }

    fn lexical_type(&self, name: &str) -> Option<Type> {
        self.lexical_types
            .iter()
            .rev()
            .find_map(|scope| scope.get(name).cloned())
    }

    /// The column `expr` reads when it is a bare reference to an input column
    /// whose type the schema declares, and not a lexical name, a `let`
    /// binding or any other value: the same tests the `FieldRef` typing arm
    /// applies before it reads a column's declared type.
    fn declared_input_column(&self, expr: &Expr) -> Option<String> {
        let Expr::FieldRef { node_id, name, .. } = expr else {
            return None;
        };
        if self.lexical_type(name).is_some() {
            return None;
        }
        let binding = self
            .bindings
            .get(node_id.0 as usize)
            .and_then(|b| b.as_ref());
        let declared = matches!(binding, Some(ResolvedBinding::Field(_)))
            && matches!(self.schema.lookup(name), ColumnLookup::Declared(_));
        declared.then(|| name.to_string())
    }

    fn error(&mut self, span: Span, message: String, help: Option<String>) {
        self.diagnostics.push(TypeDiagnostic {
            span,
            message,
            help,
            related_span: None,
            is_warning: false,
        });
    }

    fn warning(&mut self, span: Span, message: String, help: Option<String>) {
        self.diagnostics.push(TypeDiagnostic {
            span,
            message,
            help,
            related_span: None,
            is_warning: true,
        });
    }

    // ── Statement checking ──────────────────────────────────────

    fn check_statement(&mut self, stmt: &Statement) {
        match stmt {
            Statement::Let { expr, .. } => {
                self.check_expr(expr, false);
            }
            Statement::Emit { expr, .. } => {
                self.check_expr(expr, false);
            }
            Statement::Trace { guard, message, .. } => {
                if let Some(g) = guard {
                    self.check_expr(g, false);
                }
                self.check_expr(message, false);
            }
            Statement::UseStmt { .. } => {}
            Statement::ExprStmt { expr, .. } => {
                self.check_expr(expr, false);
            }
            Statement::Filter {
                predicate, span, ..
            } => {
                let ty = self.check_expr(predicate, false);
                // Only error when type is *known* to be non-Bool.
                // Type::Any means unknown — can't verify, let it pass.
                if ty != Type::Bool && ty != Type::Any {
                    self.error(
                        *span,
                        format!(
                            "filter predicate must be type Bool, got {ty}. \
                             Use an explicit comparison."
                        ),
                        None,
                    );
                }
            }
            Statement::Distinct { .. } => {
                // Distinct field validation deferred — schema pin needed for full check.
            }
            Statement::EmitEach { source, body, .. } => {
                let source_ty = self.check_expr(source, false);
                let inner = source_ty.unwrap_nullable();
                if !matches!(inner, Type::Array | Type::Any) {
                    self.error(
                        source.span(),
                        format!(
                            "emit_each requires an Array source, got {source_ty}"
                        ),
                        Some("Use an Array-valued expression (e.g. `arr.filter(...)`, `str.split(\",\")`, or a Map-derived `.keys` / `.values`)".into()),
                    );
                }
                for stmt in body {
                    self.check_statement(stmt);
                }
            }
            Statement::ExplodeOuter { source, body, .. } => {
                let source_ty = self.check_expr(source, false);
                let inner = source_ty.unwrap_nullable();
                // The outer variant additionally accepts a statically-null
                // source: a null/empty array is the case it exists to
                // handle — it preserves the trigger row with the binding
                // bound to null rather than emitting nothing.
                if !matches!(inner, Type::Array | Type::Any | Type::Null) {
                    self.error(
                        source.span(),
                        format!(
                            "emit_each ... outer requires an Array, Null, or Any source, got {source_ty}"
                        ),
                        Some("Use an Array-valued (or nullable Array) expression; the outer variant preserves the trigger row when that array is null or empty".into()),
                    );
                }
                for stmt in body {
                    self.check_statement(stmt);
                }
            }
        }
    }

    /// Check that the program has at least one emit statement. Recurses
    /// through `Statement::EmitEach.body` and `Statement::ExplodeOuter.body`
    /// so a program whose only emits live inside a fan-out block still
    /// counts as having emits.
    fn check_emit_count(&mut self, program: &Program) {
        let has_emit = crate::ast::contains_emit(&program.statements);
        if !has_emit {
            self.warning(
                program.span,
                "program contains no 'emit' statements — no output fields will be produced".into(),
                Some("Add at least one 'emit name = expr' statement".into()),
            );
        }
    }

    /// Build the FieldTypeMap from collected constraints and schema.
    ///
    /// Keyed by `QualifiedField` — matches `Row.declared` representation
    /// so combine merged rows (Phase Combine C.1) do not collapse
    /// qualified fields to bare names. Inferred constraints from the
    /// body (collected during the walk) are always bare; schema fields
    /// carry whatever qualification the upstream row carried.
    fn build_field_type_map(&self) -> IndexMap<QualifiedField, Type> {
        let mut map = IndexMap::new();

        // Schema-declared types first (authoritative)
        for (field, ty) in self.schema.fields() {
            map.insert(field.clone(), ty.clone());
        }

        // Inferred types from constraints (always bare — `field_constraints`
        // keys are the raw names from `Expr::FieldRef`)
        for (field, constraints) in &self.field_constraints {
            let qf = QualifiedField::bare(field.as_str());
            if map.contains_key(&qf) {
                continue; // Schema takes precedence
            }
            // Use the first constraint's type (they should all be unified by now)
            if let Some(first) = constraints.first() {
                // Try to unify all constraints to get the most specific type
                let mut unified = first.inferred_type.clone();
                for c in &constraints[1..] {
                    if let Some(u) = unified.unify(&c.inferred_type) {
                        unified = u;
                    }
                }
                map.insert(qf, unified);
            }
        }

        map
    }
}
