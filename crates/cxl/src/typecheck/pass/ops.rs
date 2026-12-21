use super::super::row::ColumnLookup;
use super::super::types::Type;
use super::{TypeChecker, TypeDiagnostic};
use crate::ast::{BinOp, Expr, NodeId};
use crate::lexer::Span;

impl<'a> TypeChecker<'a> {
    pub(super) fn check_binary_op(
        &mut self,
        node_id: NodeId,
        op: BinOp,
        lt: &Type,
        rt: &Type,
        span: Span,
    ) -> Type {
        let lt_inner = lt.unwrap_nullable();
        let rt_inner = rt.unwrap_nullable();
        let either_nullable = lt.is_nullable() || rt.is_nullable();

        // Exactness guard: an exact `decimal` never silently mixes with a
        // binary `float` in arithmetic or comparison. Require an explicit cast
        // (`.to_decimal()` / `.to_float()`) so the loss of precision is a
        // deliberate, visible choice rather than an accidental promotion.
        let is_decimal_float_mix = matches!(
            (lt_inner, rt_inner),
            (Type::Decimal, Type::Float) | (Type::Float, Type::Decimal)
        );
        if is_decimal_float_mix
            && matches!(
                op,
                BinOp::Add
                    | BinOp::Sub
                    | BinOp::Mul
                    | BinOp::Div
                    | BinOp::Mod
                    | BinOp::Gt
                    | BinOp::Lt
                    | BinOp::Gte
                    | BinOp::Lte
                    | BinOp::Eq
                    | BinOp::Neq
            )
        {
            self.diagnostics.push(TypeDiagnostic {
                span,
                message: "cannot mix decimal and float without an explicit cast".into(),
                help: Some(
                    "decimal arithmetic is exact; convert one operand with \
                     `.to_decimal()` (exact→exact) or `.to_float()` (exact→binary) \
                     to make the precision trade-off explicit"
                        .into(),
                ),
                related_span: None,
                is_warning: false,
            });
        }

        // A `decimal` mixed with the `numeric` supertype (`int | float`) is NOT
        // provably incompatible: `numeric` may resolve to `int` at runtime,
        // which widens exactly into the decimal domain. So it is left permissive
        // here rather than flagged as a hard type error — the definitely-invalid
        // decimal/float half is already diagnosed above, and the contexts that
        // require an exact axis (combine range joins → E327, `weighted_avg`)
        // reject the ambiguous pairing with their own targeted checks. A common
        // trigger is `numeric`-returning builtins over a decimal receiver
        // (`decimal.clamp(lo, hi)`, `decimal.min(x)`), whose exact result would
        // otherwise be rejected when composed with another decimal.
        let is_decimal_numeric_mix = matches!(
            (lt_inner, rt_inner),
            (Type::Decimal, Type::Numeric) | (Type::Numeric, Type::Decimal)
        );

        // Unify the (nullability-stripped) operands once. `None` means the two
        // types are provably disjoint: `Any`, `Numeric`, `Null`, and
        // `Nullable` all unify, so a failure here — excluding the two decimal
        // mixings handled above — is a genuine type clash the operator can't
        // bridge. Such expressions used to type-check clean and then evaluate
        // to a silent `Null` / `false`.
        let unified = lt_inner.unify(rt_inner);

        let result = match op {
            // Arithmetic: result is the unified numeric type. A failed unify
            // that is not the already-diagnosed decimal/float mix is a hard
            // error (e.g. `"x" + 1`). Keep the widened `Any` for error recovery
            // so the enclosing expression still type-checks.
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => match &unified {
                Some(t) => t.clone(),
                None => {
                    if !is_decimal_float_mix && !is_decimal_numeric_mix {
                        self.error(
                            span,
                            format!(
                                "arithmetic operator cannot combine operands of type {lt} and {rt}"
                            ),
                            Some(
                                "arithmetic operands must be mutually compatible numeric types; \
                                 convert one side (e.g. `.to_int()`, `.to_float()`) so both share a type"
                                    .into(),
                            ),
                        );
                    }
                    Type::Any
                }
            },

            // Comparison: result is Bool, but the operands must be mutually
            // orderable. Ordering provably-disjoint types (e.g.
            // `len(name) > "5"`) silently evaluated to `false` before.
            BinOp::Gt | BinOp::Lt | BinOp::Gte | BinOp::Lte => {
                if unified.is_none() && !is_decimal_float_mix && !is_decimal_numeric_mix {
                    self.error(
                        span,
                        format!("cannot compare {lt} and {rt} with an ordering operator"),
                        Some(
                            "comparison operands must be mutually compatible \
                             (both numeric, both strings, both dates, …)"
                                .into(),
                        ),
                    );
                }
                Type::Bool
            }

            // Equality: always Bool, never nullable. Provably-disjoint non-`Any`
            // operands can never be equal, so `5 == "5"` is a type error rather
            // than a constant `false`.
            BinOp::Eq | BinOp::Neq => {
                if unified.is_none() && !is_decimal_float_mix && !is_decimal_numeric_mix {
                    self.error(
                        span,
                        format!(
                            "cannot compare {lt} and {rt} for equality — they are different types"
                        ),
                        Some(
                            "equality operands must share a type; convert one side or compare \
                             against a matching literal"
                                .into(),
                        ),
                    );
                }
                self.set_type(node_id, Type::Bool);
                return Type::Bool;
            }

            // Logical: result is Bool
            BinOp::And | BinOp::Or => Type::Bool,
        };

        // Null propagation for non-equality operators
        let result = if either_nullable && !matches!(op, BinOp::Eq | BinOp::Neq) {
            Type::nullable(result)
        } else {
            result
        };

        self.set_type(node_id, result.clone());
        result
    }

    /// Infer field types from binary operator usage.
    /// E.g., `status == "active"` → status is String.
    /// E.g., `amount + 1` → amount is Numeric.
    pub(super) fn infer_field_type_from_binary(
        &mut self,
        op: BinOp,
        lhs: &Expr,
        rhs: &Expr,
        lt: &Type,
        rt: &Type,
    ) {
        let lexical_lhs =
            matches!(lhs, Expr::FieldRef { name, .. } if self.lexical_type(name).is_some());
        let lexical_rhs =
            matches!(rhs, Expr::FieldRef { name, .. } if self.lexical_type(name).is_some());
        // Only infer from operators that imply types
        let implied_type = match op {
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => Some(Type::Numeric),
            BinOp::Eq | BinOp::Neq => None, // Could be any type
            BinOp::Gt | BinOp::Lt | BinOp::Gte | BinOp::Lte => None, // Could be any ordered type
            BinOp::And | BinOp::Or => Some(Type::Bool),
        };

        // For equality/comparison: infer from the other operand's known type
        if matches!(
            op,
            BinOp::Eq | BinOp::Neq | BinOp::Gt | BinOp::Lt | BinOp::Gte | BinOp::Lte
        ) {
            if let Expr::FieldRef { name, span, .. } = lhs
                && !lexical_lhs
                && !matches!(rt, Type::Any)
            {
                self.add_constraint(name, rt.clone(), *span);
            }
            if let Expr::FieldRef { name, span, .. } = rhs
                && !lexical_rhs
                && !matches!(lt, Type::Any)
            {
                self.add_constraint(name, lt.clone(), *span);
            }
        }

        if let Some(ref ty) = implied_type {
            if let Expr::FieldRef { name, span, .. } = lhs
                && !lexical_lhs
            {
                self.add_constraint(name, ty.clone(), *span);
            }
            if let Expr::FieldRef { name, span, .. } = rhs
                && !lexical_rhs
            {
                self.add_constraint(name, ty.clone(), *span);
            }
        }
    }

    /// Unify all constraints per field. Conflicts produce diagnostics citing both spans.
    pub(super) fn unify_field_constraints(&mut self) {
        for (field, constraints) in &self.field_constraints {
            // Check against schema-declared type
            if let ColumnLookup::Declared(declared) = self.schema.lookup(field) {
                for constraint in constraints {
                    // A `Numeric` constraint is the "used in arithmetic" marker
                    // (`amount + 1`), which a `decimal` column satisfies even
                    // though `Decimal` deliberately does not unify with the
                    // `int|float` `Numeric` union (that non-unification is what
                    // forces the explicit cast on `decimal * float`). Treat the
                    // arithmetic-usage marker as satisfied so decimal columns
                    // participate in arithmetic without a spurious conflict.
                    if matches!(constraint.inferred_type, Type::Numeric)
                        && matches!(declared.unwrap_nullable(), Type::Decimal)
                    {
                        continue;
                    }
                    if declared.unify(&constraint.inferred_type).is_none() {
                        self.diagnostics.push(TypeDiagnostic {
                            span: constraint.span,
                            message: format!(
                                "field '{}' is declared as {} in schema but used as {} here",
                                field, declared, constraint.inferred_type
                            ),
                            help: Some(format!(
                                "Change the usage to match the declared type {}",
                                declared
                            )),
                            related_span: None,
                            is_warning: false,
                        });
                    }
                }
                continue;
            }

            // Check constraints against each other
            if constraints.len() >= 2 {
                let first = &constraints[0];
                for other in &constraints[1..] {
                    if first.inferred_type.unify(&other.inferred_type).is_none() {
                        self.diagnostics.push(TypeDiagnostic {
                            span: other.span,
                            message: format!(
                                "field '{}' used as {} here but as {} elsewhere",
                                field, other.inferred_type, first.inferred_type
                            ),
                            help: Some(
                                "Ensure consistent type usage or add explicit conversion".into(),
                            ),
                            related_span: Some(first.span),
                            is_warning: false,
                        });
                    }
                }
            }
        }
    }
}
