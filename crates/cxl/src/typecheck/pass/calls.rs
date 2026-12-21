use std::collections::HashMap;

use super::super::types::Type;
use super::{TypeChecker, TypeDiagnostic};
use crate::ast::{Expr, NodeId};
use crate::builtins::{BuiltinDef, TypeTag};
use crate::lexer::Span;

/// Whether `recv` (nullability already stripped) is an acceptable receiver for
/// a builtin whose registered receiver tag is `def_receiver`.
///
/// The name-keyed registry stores one receiver `TypeTag` per method, but eval
/// dispatches several methods on the runtime value, so the single tag
/// under-describes the true receiver set. `Any` on either side is permissive
/// (open rows / composition-tail receivers). Beyond an exact unify, three
/// families are value-dispatched overloads the registry cannot express under
/// one key:
/// - numeric methods (`abs`, `round`, `clamp`, …) also accept `Decimal` —
///   exact decimals run the same evaluation paths, and `Decimal` deliberately
///   does not *unify* with the `int|float` `Numeric` union yet is a valid
///   numeric receiver;
/// - date methods (`year`, `hour`, `format_date`, …) also accept `DateTime`;
/// - `join` / `length` / `find` also accept `Array` (String/Array overloads
///   collapsed onto one name key, dispatched by receiver value at eval).
fn receiver_compatible(def_receiver: TypeTag, method: &str, recv: &Type) -> bool {
    if def_receiver == TypeTag::Any || matches!(recv, Type::Any) {
        return true;
    }
    if recv.unify(&Type::from_type_tag(def_receiver)).is_some() {
        return true;
    }
    match def_receiver {
        TypeTag::Numeric => matches!(recv, Type::Decimal),
        TypeTag::Date => matches!(recv, Type::DateTime),
        TypeTag::String => {
            matches!(recv, Type::Array) && matches!(method, "join" | "length" | "find")
        }
        _ => false,
    }
}

/// Whether an argument of (nullability-stripped) type `got` satisfies a builtin
/// parameter whose declared tag is `want`. `Any` on either side is permissive —
/// this is what keeps closure arguments (which type as `Any`) and open-row
/// values valid. Numeric parameters additionally accept `Decimal`, mirroring
/// [`receiver_compatible`].
fn arg_compatible(want: TypeTag, got: &Type) -> bool {
    if want == TypeTag::Any || matches!(got, Type::Any) {
        return true;
    }
    if got.unify(&Type::from_type_tag(want)).is_some() {
        return true;
    }
    matches!(want, TypeTag::Numeric) && matches!(got, Type::Decimal)
}

/// Return type of a builtin `MethodCall`, applying the receiver-dependent
/// overrides the name-keyed registry cannot express under one `return_type`
/// tag. Each override tracks what the evaluator actually returns for that
/// receiver form; without them the wrong type poisons the operand/method
/// checks on the surrounding expression.
pub(super) fn method_return_type(method: &str, recv_ty: &Type, def: &BuiltinDef) -> Type {
    let recv = recv_ty.unwrap_nullable();
    match method {
        // Exact decimals run these numeric methods closed over the decimal
        // domain, so the result stays `Decimal` even though the registry types
        // them over the general `Numeric` receiver (which never unifies with
        // `Decimal`). `clamp`/`min`/`max` are excluded: they may return an
        // argument value, so the result is not guaranteed to be a decimal.
        "abs" | "ceil" | "floor" | "round" | "round_to" if matches!(recv, Type::Decimal) => {
            Type::Decimal
        }
        // `add_days` preserves the receiver's date kind (`Date`→`Date`,
        // `DateTime`→`DateTime`); the registry stores only the `Date` return.
        "add_days" if matches!(recv, Type::DateTime) => Type::DateTime,
        // `find` is a String/Array overload sharing one registry key: on a
        // String it returns `Bool` (regex match), on an Array it returns the
        // matched element. Erase the non-String form to `Any` rather than
        // propagate the wrong `Bool`.
        "find" if !matches!(recv, Type::String) => Type::Any,
        _ => Type::from_type_tag(def.return_type),
    }
}

impl<'a> TypeChecker<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_module_function_call(
        &mut self,
        module: &str,
        name: &str,
        receiver: &Expr,
        method: &str,
        args: &[Expr],
        arg_types: &[Type],
        call_span: Span,
        in_predicate: bool,
    ) -> Type {
        let call = match receiver {
            Expr::FieldRef { name: alias, .. } => format!("{alias}.{method}"),
            _ => format!("{module}.{name}"),
        };
        let signature = match self
            .scoped_vars
            .runtime_modules
            .function_signature(module, name)
        {
            Ok(signature) => signature,
            Err(error) => {
                self.error(
                    call_span,
                    format!(
                        "module call `{call}` resolved to `{module}.{name}`, but its admitted declaration is unavailable: {error}"
                    ),
                    Some(
                        "recompile the pipeline so resolution and retained declarations agree"
                            .into(),
                    ),
                );
                return Type::Any;
            }
        };
        if signature.parameters.len() != args.len() {
            let expected = signature.parameters.len();
            let actual = args.len();
            let corrected = signature
                .parameters
                .iter()
                .map(|parameter| format!("<{parameter}>"))
                .collect::<Vec<_>>()
                .join(", ");
            self.diagnostics.push(TypeDiagnostic {
                span: call_span,
                message: format!(
                    "module call `{call}` resolves to `{module}.{name}`, which expects {expected} arguments, got {actual}; corrected form: `{call}({corrected})`"
                ),
                help: Some(format!(
                    "pass exactly {expected} arguments declared by `{module}.{name}`"
                )),
                related_span: Some(signature.declaration_span),
                is_warning: false,
            });
            return Type::Any;
        }

        let (_, mut body) = match self
            .scoped_vars
            .runtime_modules
            .expand_function(module, name, call_span)
        {
            Ok(expanded) => expanded,
            Err(error) => {
                self.diagnostics.push(TypeDiagnostic {
                    span: call_span,
                    message: format!(
                        "module call `{call}` could not admit body `{module}.{name}`: {error}"
                    ),
                    help: Some("correct the nested imported call to match its declaration".into()),
                    related_span: Some(signature.declaration_span),
                    is_warning: false,
                });
                return Type::Any;
            }
        };

        let transient_start = self.types.len();
        let mut next_id = u32::try_from(transient_start)
            .expect("type side-table length is bounded by the parser node limit");
        reindex_expr(&mut body, &mut next_id);
        let transient_end = next_id as usize;
        self.types.resize(transient_end, None);
        self.regexes.resize(transient_end, None);

        let lexical = signature
            .parameters
            .iter()
            .cloned()
            .zip(arg_types.iter().cloned())
            .collect::<HashMap<_, _>>();
        self.lexical_types.push(lexical);
        let diagnostic_start = self.diagnostics.len();
        let body_type = self.check_expr(&body, in_predicate);
        self.lexical_types.pop();
        for diagnostic in &mut self.diagnostics[diagnostic_start..] {
            diagnostic.message = format!(
                "module function `{module}.{name}` called as `{call}` has an ill-typed body: {}",
                diagnostic.message
            );
            diagnostic.related_span = Some(signature.declaration_span);
        }
        self.types.truncate(transient_start);
        self.regexes.truncate(transient_start);
        body_type
    }

    /// Validate a `MethodCall` against its registered builtin signature:
    /// receiver type, argument count, and per-argument types. Every mismatch
    /// is recorded as a diagnostic; the caller still computes a recovery
    /// return type so a single pass reports the whole expression's errors.
    pub(super) fn check_method_signature(
        &mut self,
        def: &BuiltinDef,
        method: &str,
        recv_ty: &Type,
        arg_types: &[Type],
        args: &[Expr],
        span: Span,
    ) {
        // (i) Receiver type.
        if !receiver_compatible(def.receiver, method, recv_ty.unwrap_nullable()) {
            self.error(
                span,
                format!(
                    "method '{method}' expects a {} receiver, but got {recv_ty}",
                    Type::from_type_tag(def.receiver)
                ),
                Some(format!("'{method}' is not defined for {recv_ty} values")),
            );
        }

        // (ii) Argument count.
        let n = args.len();
        let within_max = def.max_args.map(|m| n <= m).unwrap_or(true);
        if n < def.min_args || !within_max {
            let want = match def.max_args {
                Some(max) if max == def.min_args => def.min_args.to_string(),
                Some(max) => format!("between {} and {max}", def.min_args),
                None => format!("at least {}", def.min_args),
            };
            self.error(
                span,
                format!("method '{method}' takes {want} argument(s), but got {n}"),
                None,
            );
            // The count is wrong; positional arg-type checks below would
            // produce misaligned, cascading diagnostics, so stop here.
            return;
        }

        // (iii) Per-argument types.
        for (i, arg_ty) in arg_types.iter().enumerate() {
            let want = if i < def.args.len() {
                Some(def.args[i])
            } else if def.max_args.is_none() {
                // Variadic tail repeats the last declared parameter type.
                def.args.last().copied()
            } else {
                None
            };
            let Some(want) = want else { continue };
            if !arg_compatible(want, arg_ty.unwrap_nullable()) {
                self.error(
                    args[i].span(),
                    format!(
                        "argument {} of '{method}' expects {}, but got {arg_ty}",
                        i + 1,
                        Type::from_type_tag(want)
                    ),
                    None,
                );
            }
        }
    }
}

fn reindex_expr(expr: &mut Expr, next_id: &mut u32) {
    let node_id = match expr {
        Expr::Binary { node_id, .. }
        | Expr::Unary { node_id, .. }
        | Expr::Literal { node_id, .. }
        | Expr::ArrayLiteral { node_id, .. }
        | Expr::MapLiteral { node_id, .. }
        | Expr::ArrayComprehension { node_id, .. }
        | Expr::FieldRef { node_id, .. }
        | Expr::QualifiedFieldRef { node_id, .. }
        | Expr::MethodCall { node_id, .. }
        | Expr::Match { node_id, .. }
        | Expr::IfThenElse { node_id, .. }
        | Expr::Coalesce { node_id, .. }
        | Expr::WindowCall { node_id, .. }
        | Expr::PipelineAccess { node_id, .. }
        | Expr::VarsAccess { node_id, .. }
        | Expr::ConfigAccess { node_id, .. }
        | Expr::SourceAccess { node_id, .. }
        | Expr::QualifiedSourceAccess { node_id, .. }
        | Expr::RecordAccess { node_id, .. }
        | Expr::DocAccess { node_id, .. }
        | Expr::Now { node_id, .. }
        | Expr::Wildcard { node_id, .. }
        | Expr::AggCall { node_id, .. }
        | Expr::AggSlot { node_id, .. }
        | Expr::GroupKey { node_id, .. }
        | Expr::IndexAccess { node_id, .. }
        | Expr::Closure { node_id, .. } => node_id,
    };
    *node_id = NodeId(*next_id);
    *next_id = next_id
        .checked_add(1)
        .expect("module body node count fits in u32");

    match expr {
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            reindex_expr(lhs, next_id);
            reindex_expr(rhs, next_id);
        }
        Expr::Unary { operand, .. } => reindex_expr(operand, next_id),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                reindex_expr(element, next_id);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let crate::ast::MapKey::Computed(key) = &mut entry.key {
                    reindex_expr(key, next_id);
                }
                reindex_expr(&mut entry.value, next_id);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            reindex_expr(item, next_id);
            reindex_expr(source, next_id);
            if let Some(predicate) = predicate {
                reindex_expr(predicate, next_id);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            reindex_expr(receiver, next_id);
            for arg in args {
                reindex_expr(arg, next_id);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(subject) = subject {
                reindex_expr(subject, next_id);
            }
            for arm in arms {
                arm.node_id = NodeId(*next_id);
                *next_id = next_id
                    .checked_add(1)
                    .expect("module body node count fits in u32");
                reindex_expr(&mut arm.pattern, next_id);
                reindex_expr(&mut arm.body, next_id);
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            reindex_expr(condition, next_id);
            reindex_expr(then_branch, next_id);
            if let Some(else_branch) = else_branch {
                reindex_expr(else_branch, next_id);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for arg in args {
                reindex_expr(arg, next_id);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            reindex_expr(receiver, next_id);
            reindex_expr(index, next_id);
        }
        Expr::Closure { body, .. } => reindex_expr(body, next_id),
        Expr::Literal { .. }
        | Expr::FieldRef { .. }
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
