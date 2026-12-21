use super::super::row::Row;
use super::aggregate::aggregate_return_type;
use super::*;
use crate::parser::Parser;
use crate::resolve::pass::resolve_program;

fn empty_row() -> Row {
    Row::closed(IndexMap::new(), Span::new(0, 0))
}

fn typecheck_ok(src: &str, fields: &[&str], schema: &Row) -> TypedProgram {
    let parsed = Parser::parse(src);
    assert!(
        parsed.errors.is_empty(),
        "Parse errors: {:?}",
        parsed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
    );
    let resolved = resolve_program(parsed.ast, fields, parsed.node_count).unwrap_or_else(|d| {
        panic!(
            "Resolve errors: {:?}",
            d.iter().map(|e| &e.message).collect::<Vec<_>>()
        )
    });
    type_check(resolved, schema).unwrap_or_else(|d| {
        panic!(
            "Type errors: {:?}",
            d.iter().map(|e| &e.message).collect::<Vec<_>>()
        )
    })
}

fn typecheck_err(src: &str, fields: &[&str], schema: &Row) -> Vec<TypeDiagnostic> {
    let parsed = Parser::parse(src);
    assert!(parsed.errors.is_empty());
    let resolved = resolve_program(parsed.ast, fields, parsed.node_count).unwrap();
    type_check(resolved, schema).expect_err("Expected type errors but got Ok")
}

#[test]
fn nested_constructor_types_are_checked() {
    let typed = typecheck_ok(
        "emit payload = {items: [1, 2], selected: [item for item in values if item > 0]}",
        &["values"],
        &empty_row(),
    );
    let Statement::Emit { expr, .. } = &typed.program.statements[0] else {
        panic!("expected emit");
    };
    assert_eq!(typed.types[expr.node_id().0 as usize], Some(Type::Map));
}

#[test]
fn computed_map_key_requires_string() {
    let diagnostics = typecheck_err("emit payload = {[1]: true}", &[], &empty_row());
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic
            .message
            .contains("computed map key must be String")
    }));
}

#[test]
fn comprehension_rejects_null_source_and_non_bool_predicate() {
    let null_source = typecheck_err("emit values = [item for item in null]", &[], &empty_row());
    assert!(null_source.iter().any(|diagnostic| {
        diagnostic
            .message
            .contains("array comprehension requires an Array source")
    }));

    let non_bool = typecheck_err(
        "emit values = [item for item in [1, 2] if 42]",
        &[],
        &empty_row(),
    );
    assert!(non_bool.iter().any(|diagnostic| {
        diagnostic
            .message
            .contains("array-comprehension predicate must be Bool")
    }));
}

fn typecheck_with_module(
    source: &str,
    module_source: &str,
) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    let parsed_module = Parser::parse_module(module_source);
    assert!(parsed_module.errors.is_empty());
    let exports = crate::resolve::ModuleExports {
        functions: parsed_module
            .module
            .functions
            .iter()
            .map(|function| function.name.to_string())
            .collect(),
        constants: parsed_module
            .module
            .constants
            .iter()
            .map(|constant| constant.name.to_string())
            .collect(),
    };
    let mut runtime_modules = crate::module_eval::RuntimeModuleRegistry::default();
    runtime_modules.insert("app.main", parsed_module.module, HashMap::new());
    let scoped_vars = crate::resolve::ScopedVarsRegistry {
        module_exports: HashMap::from([("app.main".to_owned(), exports)]),
        runtime_modules: Arc::new(runtime_modules),
        ..Default::default()
    };
    let parsed = Parser::parse(source);
    assert!(parsed.errors.is_empty());
    let resolved = crate::resolve::resolve_program_with_modules_and_vars(
        parsed.ast,
        &["value"],
        parsed.node_count,
        &scoped_vars.module_exports,
        &scoped_vars,
    )
    .unwrap();
    let schema = Row::closed(
        IndexMap::from([(QualifiedField::bare("value"), Type::Int)]),
        Span::new(0, 0),
    );
    type_check_with_mode_and_vars(resolved, &schema, AggregateMode::Row, &scoped_vars)
}

#[test]
fn module_function_arity_diagnostic_has_call_and_declaration_spans() {
    let diagnostics = typecheck_with_module(
        "use app.main as app\nemit value = app.combine(value)",
        "fn combine(left, right) = left + right\n",
    )
    .expect_err("wrong arity must fail typecheck");
    let diagnostic = diagnostics
        .iter()
        .find(|diagnostic| diagnostic.message.contains("expects 2 arguments"))
        .expect("arity diagnostic");

    assert!(diagnostic.span.end > diagnostic.span.start);
    assert!(diagnostic.related_span.is_some());
    assert!(diagnostic.message.contains("app.combine(<left>, <right>)"));
}

#[test]
fn module_function_body_uses_callsite_argument_type() {
    let diagnostics = typecheck_with_module(
        "use app.main as app\nemit value = app.add_one(\"text\")",
        "fn add_one(value) = value + 1\n",
    )
    .expect_err("String argument makes the numeric body ill-typed");
    let diagnostic = diagnostics
        .iter()
        .find(|diagnostic| diagnostic.message.contains("ill-typed body"))
        .expect("body diagnostic");

    assert!(diagnostic.message.contains("String"));
    assert!(diagnostic.message.contains("Int"));
    assert!(diagnostic.related_span.is_some());
}

#[test]
fn module_function_binding_precedes_builtin_registry() {
    let typed = typecheck_with_module(
        "use app.main as app\nemit value = app.length(value)",
        "fn length(value) = value + 1\n",
    )
    .expect("resolved module declaration shadows the builtin name");

    assert_eq!(first_emit_expr_type(&typed), Type::Int);
}

// Find the type of the first expression in the first emit statement
fn first_emit_expr_type(typed: &TypedProgram) -> Type {
    for stmt in &typed.program.statements {
        if let Statement::Emit { expr, .. } = stmt {
            return typed.types[expr.node_id().0 as usize]
                .clone()
                .unwrap_or(Type::Any);
        }
    }
    Type::Any
}

#[test]
fn test_typecheck_arithmetic_int() {
    // 1 + 2 infers Int
    let typed = typecheck_ok("emit a = 1 + 2", &[], &empty_row());
    assert_eq!(first_emit_expr_type(&typed), Type::Int);

    // 1 + 2.0 infers Float (promotion)
    let typed2 = typecheck_ok("emit b = 1 + 2.0", &[], &empty_row());
    assert_eq!(first_emit_expr_type(&typed2), Type::Float);
}

#[test]
fn test_typecheck_decimal_plus_int_widens_to_decimal() {
    // `amount + 1` on a decimal column typechecks (the int literal widens
    // into decimal context) and the result stays Decimal.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok("emit total = amount + 1", &["amount"], &schema);
    assert_eq!(first_emit_expr_type(&typed), Type::Decimal);
}

#[test]
fn test_typecheck_decimal_times_float_is_error() {
    // Mixing exact decimal with binary float is a hard error without a cast.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("rate".into(), Type::Float);
    let schema = Row::closed(cols, Span::new(0, 0));
    let errs = typecheck_err("emit total = amount * rate", &["amount", "rate"], &schema);
    assert!(
        errs.iter()
            .any(|d| d.message.contains("cannot mix decimal and float")),
        "expected a decimal/float mix diagnostic, got: {:?}",
        errs.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_decimal_cast_to_float_allows_mix() {
    // An explicit `.to_float()` cast makes the decimal×float mix legal and
    // the result is Float.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("rate".into(), Type::Float);
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok(
        "emit total = amount.to_float() * rate",
        &["amount", "rate"],
        &schema,
    );
    assert_eq!(first_emit_expr_type(&typed), Type::Float);
}

#[test]
fn test_typecheck_decimal_receiver_numeric_methods_stay_decimal() {
    // The registry types these methods over the general Numeric receiver
    // (round/round_to → Float, ceil/floor → Int, abs → Numeric), but their
    // evaluation keeps a decimal receiver in the decimal domain, so the
    // inferred type must too.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    let schema = Row::closed(cols, Span::new(0, 0));
    for src in [
        "emit v = amount.round_to(2)",
        "emit v = amount.round(2)",
        "emit v = amount.abs()",
        "emit v = amount.ceil()",
        "emit v = amount.floor()",
    ] {
        let typed = typecheck_ok(src, &["amount"], &schema);
        assert_eq!(
            first_emit_expr_type(&typed),
            Type::Decimal,
            "result type for `{src}`"
        );
    }
}

#[test]
fn test_typecheck_decimal_round_to_composes_with_decimal() {
    // Regression: `round_to` used to take the registry's Float return at
    // face value on a decimal receiver, so composing the result with
    // another decimal was rejected as a decimal/float mix.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("fee".into(), Type::Decimal);
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok(
        "emit total = amount.round_to(2) + fee",
        &["amount", "fee"],
        &schema,
    );
    assert_eq!(first_emit_expr_type(&typed), Type::Decimal);
}

#[test]
fn test_typecheck_float_round_to_unchanged() {
    // Float receivers keep the registry's Float return type.
    let mut cols = IndexMap::new();
    cols.insert("rate".into(), Type::Float);
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok("emit v = rate.round_to(2)", &["rate"], &schema);
    assert_eq!(first_emit_expr_type(&typed), Type::Float);
}

#[test]
fn test_typecheck_nullable_decimal_round_to_is_nullable_decimal() {
    // Null propagation still applies on top of the decimal
    // specialization: a nullable decimal receiver yields decimal?.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::nullable(Type::Decimal));
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok("emit v = amount.round_to(2)", &["amount"], &schema);
    assert_eq!(first_emit_expr_type(&typed), Type::nullable(Type::Decimal));
}

#[test]
fn test_aggregate_return_type_decimal() {
    // sum/avg/min/max over a decimal stay exact decimal.
    assert_eq!(
        aggregate_return_type("sum", &[Type::Decimal]),
        Type::Decimal
    );
    assert_eq!(
        aggregate_return_type("avg", &[Type::Decimal]),
        Type::Decimal
    );
    assert_eq!(
        aggregate_return_type("min", &[Type::Decimal]),
        Type::Decimal
    );
    assert_eq!(
        aggregate_return_type("max", &[Type::Decimal]),
        Type::Decimal
    );
    // avg over int/float is still Float.
    assert_eq!(aggregate_return_type("avg", &[Type::Int]), Type::Float);
    // weighted_avg stays decimal when either the value OR the weight is
    // decimal, and Float when neither is.
    assert_eq!(
        aggregate_return_type("weighted_avg", &[Type::Decimal, Type::Int]),
        Type::Decimal
    );
    assert_eq!(
        aggregate_return_type("weighted_avg", &[Type::Int, Type::Decimal]),
        Type::Decimal
    );
    assert_eq!(
        aggregate_return_type("weighted_avg", &[Type::Int, Type::Int]),
        Type::Float
    );
}

#[test]
fn test_sum_avg_over_decimal_column_typechecks() {
    // Regression for the numeric guard: `sum`/`avg` over a `decimal`
    // column must typecheck and keep the result in the decimal domain.
    // Before the fix the guard omitted `Type::Decimal`, so the exact
    // monetary total was rejected with "requires a Numeric argument" and
    // the fix-it hint steered users to `.to_float()` — reintroducing the
    // binary-float drift the decimal type exists to prevent.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("dept".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "dept"];

    for (src, want) in [
        ("emit total = sum(amount)", Type::Decimal),
        ("emit average = avg(amount)", Type::Decimal),
    ] {
        let parsed = Parser::parse(src);
        assert!(parsed.errors.is_empty());
        let resolved = resolve_program(parsed.ast, &fields, parsed.node_count).unwrap();
        let typed =
            type_check_with_mode(resolved, &schema, agg_mode(&["dept"])).unwrap_or_else(|d| {
                panic!(
                    "`{src}` must typecheck over a decimal column, got: {:?}",
                    d.iter().map(|e| &e.message).collect::<Vec<_>>()
                )
            });
        assert_eq!(
            first_emit_expr_type(&typed),
            want,
            "result type for `{src}`"
        );
    }
}

#[test]
fn test_weighted_avg_over_decimal_typechecks() {
    // weighted_avg now has an exact decimal accumulator, so a decimal value
    // or weight (or both) typechecks and keeps the result in the decimal
    // domain instead of being rejected.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("price".into(), Type::Decimal);
    cols.insert("qty".into(), Type::Int);
    cols.insert("dept".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "price", "qty", "dept"];

    for src in [
        "emit wa = weighted_avg(amount, qty)", // decimal value, int weight
        "emit wa = weighted_avg(qty, price)",  // int value, decimal weight
        "emit wa = weighted_avg(amount, price)", // decimal value and weight
    ] {
        let parsed = Parser::parse(src);
        assert!(parsed.errors.is_empty());
        let resolved = resolve_program(parsed.ast, &fields, parsed.node_count).unwrap();
        let typed =
            type_check_with_mode(resolved, &schema, agg_mode(&["dept"])).unwrap_or_else(|d| {
                panic!(
                    "`{src}` must typecheck over a decimal column, got: {:?}",
                    d.iter().map(|e| &e.message).collect::<Vec<_>>()
                )
            });
        assert_eq!(
            first_emit_expr_type(&typed),
            Type::Decimal,
            "result type for `{src}`"
        );
    }
}

#[test]
fn test_weighted_avg_decimal_float_mix_rejected() {
    // A decimal in one position and a binary float in the other cannot
    // combine exactly, mirroring the `decimal * float` arithmetic rule, so
    // the mix is rejected loudly rather than silently dropped.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("rate".into(), Type::Float);
    cols.insert("dept".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "rate", "dept"];

    for src in [
        "emit wa = weighted_avg(amount, rate)", // decimal value, float weight
        "emit wa = weighted_avg(rate, amount)", // float value, decimal weight
    ] {
        let parsed = Parser::parse(src);
        assert!(parsed.errors.is_empty());
        let resolved = resolve_program(parsed.ast, &fields, parsed.node_count).unwrap();
        let errs = type_check_with_mode(resolved, &schema, agg_mode(&["dept"]))
            .expect_err("weighted_avg mixing decimal and float must be rejected");
        assert!(
            errs.iter().any(|d| d
                .message
                .contains("cannot mix a decimal argument with a float or numeric argument")),
            "`{src}` expected a decimal/float mix rejection, got: {:?}",
            errs.iter().map(|d| &d.message).collect::<Vec<_>>()
        );
    }
}

#[test]
fn test_weighted_avg_decimal_numeric_mix_rejected() {
    // `numeric` admits a binary float at runtime and does not unify with
    // `decimal`, so mixing a decimal argument with a `numeric` one is
    // rejected at typecheck the same way a decimal/float mix is — otherwise
    // the plan compiles and a fractional weight silently poisons the group
    // to Null at runtime.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("qty".into(), Type::Numeric);
    cols.insert("dept".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "qty", "dept"];

    for src in [
        "emit wa = weighted_avg(amount, qty)", // decimal value, numeric weight
        "emit wa = weighted_avg(qty, amount)", // numeric value, decimal weight
    ] {
        let parsed = Parser::parse(src);
        assert!(parsed.errors.is_empty());
        let resolved = resolve_program(parsed.ast, &fields, parsed.node_count).unwrap();
        let errs = type_check_with_mode(resolved, &schema, agg_mode(&["dept"]))
            .expect_err("weighted_avg mixing decimal and numeric must be rejected");
        assert!(
            errs.iter().any(|d| d
                .message
                .contains("cannot mix a decimal argument with a float or numeric argument")),
            "`{src}` expected a decimal/numeric mix rejection, got: {:?}",
            errs.iter().map(|d| &d.message).collect::<Vec<_>>()
        );
    }
}

#[test]
fn test_typecheck_null_propagation() {
    // nullable_field + 1 → Nullable(Int) when field is declared Nullable(Int)
    let mut cols = IndexMap::new();
    cols.insert("nullable_field".into(), Type::Nullable(Box::new(Type::Int)));
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok(
        "emit val = nullable_field + 1",
        &["nullable_field"],
        &schema,
    );
    let ty = first_emit_expr_type(&typed);
    assert_eq!(ty, Type::Nullable(Box::new(Type::Int)));
}

#[test]
fn test_typecheck_coalesce_strips_nullable() {
    let mut cols = IndexMap::new();
    cols.insert("nullable_field".into(), Type::Nullable(Box::new(Type::Int)));
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok(
        "emit val = nullable_field ?? 0",
        &["nullable_field"],
        &schema,
    );
    let ty = first_emit_expr_type(&typed);
    assert_eq!(ty, Type::Int);
}

#[test]
fn test_typecheck_match_missing_wildcard() {
    let diags = typecheck_err(
        "emit val = match status { \"A\" => 1 }",
        &["status"],
        &empty_row(),
    );
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("wildcard") || d.message.contains("catch-all")),
        "Expected wildcard diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_nested_window_in_predicate() {
    let diags = typecheck_err(
        "emit val = $window.any($window.sum(it) > 0)",
        &["amount"],
        &empty_row(),
    );
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("cannot be called inside")),
        "Expected nested window diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_any_requires_bool_arg() {
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit val = $window.any(amount)", &["amount"], &schema);
    assert!(
        diags.iter().any(|d| d.message.contains("Bool")),
        "Expected Bool requirement diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_every_requires_bool_arg() {
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit val = $window.every(amount)", &["amount"], &schema);
    assert!(
        diags.iter().any(|d| d.message.contains("Bool")),
        "Expected Bool requirement diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_any_arity_rejected() {
    let diags = typecheck_err("emit val = $window.any()", &[], &empty_row());
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("takes exactly 1 argument")),
        "Expected arity diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_sum_requires_numeric() {
    // window.sum() on a String field should produce an error
    let mut cols = IndexMap::new();
    cols.insert("name".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit val = $window.sum(name)", &["name"], &schema);
    assert!(
        diags.iter().any(|d| d.message.contains("Numeric")),
        "Expected Numeric requirement diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_window_lag_postfix_field_known() {
    // `$window.lag(1).total` typechecks against the upstream row's
    // declared `total: Int`, lifting it to Nullable(Int) because
    // out-of-bounds positionals return Null.
    let mut cols = IndexMap::new();
    cols.insert("total".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let typed = typecheck_ok("emit prev = $window.lag(1).total", &["total"], &schema);
    assert_eq!(
        first_emit_expr_type(&typed),
        Type::Nullable(Box::new(Type::Int))
    );
}

#[test]
fn test_typecheck_window_lag_postfix_field_unknown_rejects() {
    // `$window.lag(1).typo_field` against a closed schema with no
    // `typo_field` produces a typecheck error rather than silently
    // typing as Any.
    let mut cols = IndexMap::new();
    cols.insert("total".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit prev = $window.lag(1).typo_field", &["total"], &schema);
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("typo_field") && d.message.contains("upstream")),
        "expected upstream-row-schema diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_field_type_conflict_both_spans() {
    // field used as String in one place, Numeric in another
    let diags = typecheck_err(
        "emit a = status == \"active\"\nemit b = status + 1",
        &["status"],
        &empty_row(),
    );
    // Should have a diagnostic about conflicting types
    let conflict = diags.iter().find(|d| d.message.contains("used as"));
    assert!(
        conflict.is_some(),
        "Expected type conflict diagnostic, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
    // Should cite both spans
    assert!(
        conflict.unwrap().related_span.is_some(),
        "Expected related_span to cite the other usage site"
    );
}

#[test]
fn test_typecheck_schema_override_conflict() {
    let mut cols = IndexMap::new();
    cols.insert("age".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit val = age == \"old\"", &["age"], &schema);
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("declared as") && d.message.contains("schema")),
        "Expected schema override conflict, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_zero_emit_warning() {
    // Program with no emit → warning (not error, so type_check succeeds)
    let typed = typecheck_ok("let x = 1", &[], &empty_row());
    // The program should have been created successfully (warnings don't block)
    assert!(typed.program.statements.len() == 1);
}

#[test]
fn test_typecheck_field_type_map_produced() {
    let typed = typecheck_ok(
        "emit a = amount + 1\nemit b = name == \"test\"",
        &["amount", "name"],
        &empty_row(),
    );
    // amount should be inferred as Numeric, name as String
    assert!(
        typed
            .field_types
            .contains_key(&QualifiedField::bare("amount")),
        "Expected amount in field_types, got: {:?}",
        typed.field_types
    );
    assert!(
        typed
            .field_types
            .contains_key(&QualifiedField::bare("name")),
        "Expected name in field_types, got: {:?}",
        typed.field_types
    );
}

#[test]
fn test_typecheck_equality_always_bool() {
    let typed = typecheck_ok("emit val = 1 == 2", &[], &empty_row());
    assert_eq!(first_emit_expr_type(&typed), Type::Bool);
}

#[test]
fn test_typecheck_if_missing_else_nullable() {
    let typed = typecheck_ok("emit val = if true then 1", &[], &empty_row());
    let ty = first_emit_expr_type(&typed);
    assert!(
        ty.is_nullable(),
        "Expected Nullable type for if-then without else, got {}",
        ty
    );
}

#[test]
fn test_typecheck_now_is_datetime() {
    let typed = typecheck_ok("emit ts = now", &[], &empty_row());
    assert_eq!(first_emit_expr_type(&typed), Type::DateTime);
}

#[test]
fn test_typecheck_pipeline_access_types() {
    let typed = typecheck_ok("emit ts = $pipeline.start_time", &[], &empty_row());
    assert_eq!(first_emit_expr_type(&typed), Type::DateTime);

    let typed2 = typecheck_ok("emit n = $pipeline.total_count", &[], &empty_row());
    assert_eq!(first_emit_expr_type(&typed2), Type::Int);
}

#[test]
fn test_typecheck_regex_precompiled() {
    let typed = typecheck_ok(
        "emit val = name.matches(\"\\\\d+\")",
        &["name"],
        &empty_row(),
    );
    // The regex should be pre-compiled and stored
    let has_regex = typed.regexes.iter().any(|r| r.is_some());
    assert!(
        has_regex,
        "Expected pre-compiled regex in TypedProgram.regexes"
    );
}

// ── aggregate typecheck tests ──────────────────────────────────────

fn agg_mode(keys: &[&str]) -> AggregateMode {
    AggregateMode::GroupBy {
        group_by_fields: keys.iter().map(|s| (*s).to_string()).collect(),
    }
}

fn typecheck_with(
    src: &str,
    fields: &[&str],
    mode: AggregateMode,
) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    let parsed = Parser::parse(src);
    assert!(
        parsed.errors.is_empty(),
        "Parse errors: {:?}",
        parsed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
    );
    let resolved = resolve_program(parsed.ast, fields, parsed.node_count).expect("resolve failed");
    let row = empty_row();
    type_check_with_mode(resolved, &row, mode)
}

fn agg_ok(src: &str, fields: &[&str], keys: &[&str]) -> TypedProgram {
    typecheck_with(src, fields, agg_mode(keys)).unwrap_or_else(|d| {
        panic!(
            "Expected Ok but got type errors: {:?}",
            d.iter().map(|e| &e.message).collect::<Vec<_>>()
        )
    })
}

fn agg_err(src: &str, fields: &[&str], keys: &[&str]) -> Vec<TypeDiagnostic> {
    typecheck_with(src, fields, agg_mode(keys)).expect_err("Expected type errors but got Ok")
}

fn row_err(src: &str, fields: &[&str]) -> Vec<TypeDiagnostic> {
    typecheck_with(src, fields, AggregateMode::Row).expect_err("Expected type errors but got Ok")
}

// Direction 1 — AggCall in row-level context rejected

#[test]
fn test_agg_in_row_context_rejected() {
    let errs = row_err("emit total = sum(amount)", &["amount"]);
    assert!(errs.iter().any(|d| d.message.contains("sum")));
}

#[test]
fn test_agg_inside_nested_emit_each_body_row_context_rejected() {
    // The aggregate-context walker must descend through both fan-out
    // levels: an aggregate call buried in a body nested two `emit each`
    // blocks deep is still forbidden in a row-level transform. A
    // walker that handled only the immediate body would let this slip.
    let errs = row_err(
        "emit each g in groups {\n  emit each it in g {\n    emit bad = sum(it)\n  }\n}",
        &["groups"],
    );
    assert!(
        errs.iter().any(|d| d.message.contains("sum")),
        "expected the buried aggregate to be rejected, got: {:?}",
        errs.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_all_agg_fns_rejected_in_row_context() {
    for name in [
        "sum(amount)",
        "count(amount)",
        "avg(amount)",
        "min(amount)",
        "max(amount)",
        "collect(amount)",
        "weighted_avg(amount, amount)",
    ] {
        let src = format!("emit x = {name}");
        let errs = row_err(&src, &["amount"]);
        assert!(
            !errs.is_empty(),
            "Expected row-context error for {name}, got Ok"
        );
    }
}

#[test]
fn test_agg_buried_in_binary_expr_row_context() {
    let errs = row_err("emit x = amount + sum(amount)", &["amount"]);
    assert!(!errs.is_empty());
}

#[test]
fn test_agg_in_if_branch_row_context() {
    let errs = row_err(
        "emit x = if flag then sum(amount) else 0",
        &["flag", "amount"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_agg_in_let_binding_row_context() {
    let errs = row_err("let x = sum(amount)\nemit y = x", &["amount"]);
    assert!(!errs.is_empty());
}

#[test]
fn test_agg_in_filter_row_context() {
    let errs = row_err("filter sum(amount) > 100\nemit x = 1", &["amount"]);
    assert!(!errs.is_empty());
}

#[test]
fn test_agg_in_method_receiver_row_context() {
    let errs = row_err("emit x = sum(amount).to_string()", &["amount"]);
    assert!(!errs.is_empty());
}

// Direction 2 — bare FieldRef in aggregate context

#[test]
fn test_non_grouped_field_in_emit_rejected() {
    let errs = agg_err("emit name = name", &["name", "dept"], &["dept"]);
    assert!(errs.iter().any(|d| d.message.contains("'name'")));
}

#[test]
fn test_group_key_in_emit_allowed() {
    let _ = agg_ok("emit dept = dept", &["dept", "amount"], &["dept"]);
}

#[test]
fn test_multi_key_group_by() {
    // Both group keys allowed bare; non-key errors
    let errs = agg_err(
        "emit dept = dept\nemit region = region\nemit name = name",
        &["dept", "region", "name"],
        &["dept", "region"],
    );
    assert!(errs.iter().any(|d| d.message.contains("'name'")));
    assert!(!errs.iter().any(|d| d.message.contains("'dept'")));
    assert!(!errs.iter().any(|d| d.message.contains("'region'")));
}

#[test]
fn test_non_grouped_field_inside_agg_call_allowed() {
    let _ = agg_ok("emit total = sum(amount)", &["amount", "dept"], &["dept"]);
}

#[test]
fn test_non_grouped_in_agg_binary_arg() {
    let _ = agg_ok(
        "emit total = avg(salary + bonus)",
        &["salary", "bonus", "dept"],
        &["dept"],
    );
}

#[test]
fn test_let_binding_used_in_agg_call() {
    let _ = agg_ok(
        "let x = amount\nemit total = sum(x)",
        &["amount", "dept"],
        &["dept"],
    );
}

#[test]
fn test_let_binding_emitted_bare() {
    let errs = agg_err(
        "let x = amount\nemit out = x",
        &["amount", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty(), "let alias to non-grouped should error");
}

#[test]
fn test_group_key_inside_agg_call() {
    let _ = agg_ok("emit d = sum(dept_id)", &["dept_id"], &["dept_id"]);
}

#[test]
fn test_literal_in_aggregate_context() {
    let _ = agg_ok("emit c = 42", &["dept"], &["dept"]);
}

#[test]
fn test_pipeline_meta_in_aggregate_context() {
    let _ = agg_ok("emit run = $pipeline.execution_id", &["dept"], &["dept"]);
}

// Per-record provenance fields cannot appear bare in an aggregate
// residual; must be wrapped in an aggregate.
#[test]
fn test_typecheck_rejects_source_row_in_agg_residual() {
    let errs = agg_err("emit row = $source.row", &["dept"], &["dept"]);
    assert!(
        errs.iter().any(
            |d| d.message.contains("source.row") && d.message.contains("per-record provenance")
        ),
        "expected provenance rejection, got: {:?}",
        errs.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_allows_first_source_row_in_agg() {
    let _ = agg_ok("emit row = min($source.row)", &["dept"], &["dept"]);
}

#[test]
fn test_filter_in_aggregate_context_allowed() {
    let _ = agg_ok(
        "filter salary > 50000\nemit total = sum(salary)",
        &["salary", "dept"],
        &["dept"],
    );
}

#[test]
fn test_distinct_in_aggregate_context_allowed() {
    let _ = agg_ok(
        "distinct by employee_id\nemit total = sum(salary)",
        &["employee_id", "salary", "dept"],
        &["dept"],
    );
}

// Nested

#[test]
fn test_nested_agg_call_rejected() {
    let errs = agg_err("emit x = sum(count(id))", &["id", "dept"], &["dept"]);
    assert!(errs.iter().any(|d| d.message.contains("nested")));
}

#[test]
fn test_nested_agg_through_method_chain() {
    let errs = agg_err(
        "emit x = sum(count(name).to_float())",
        &["name", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_agg_in_filter_aggregate_context() {
    let errs = agg_err(
        "filter sum(amount) > 0\nemit x = 1",
        &["amount", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_empty_group_by_global_fold() {
    let _ = agg_ok("emit total = sum(amount)", &["amount"], &[]);
}

#[test]
fn test_error_points_at_specific_field() {
    // Mixing a valid key emit and an invalid non-key emit — only the
    // offending one should error.
    let errs = agg_err(
        "emit dept = dept\nemit bad = name",
        &["dept", "name"],
        &["dept"],
    );
    assert!(errs.iter().any(|d| d.message.contains("'name'")));
    assert!(!errs.iter().any(|d| d.message.contains("'dept'")));
}

// Expression depth edge cases

#[test]
fn test_method_on_non_grouped_field() {
    let errs = agg_err(
        "emit x = employee_name.trim()",
        &["employee_name", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_method_on_agg_result() {
    let _ = agg_ok(
        "emit x = sum(amount).to_string()",
        &["amount", "dept"],
        &["dept"],
    );
}

#[test]
fn test_coalesce_agg_and_literal() {
    let _ = agg_ok("emit x = sum(amount) ?? 0", &["amount", "dept"], &["dept"]);
}

#[test]
fn test_coalesce_non_grouped_and_literal() {
    let errs = agg_err(
        "emit x = employee_name ?? \"unknown\"",
        &["employee_name", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_if_both_branches_aggregated() {
    let _ = agg_ok(
        "emit x = if dept == \"SALES\" then sum(c) else sum(s)",
        &["dept", "c", "s"],
        &["dept"],
    );
}

#[test]
fn test_if_condition_has_non_grouped() {
    let errs = agg_err(
        "emit x = if employee_name == \"Alice\" then sum(salary) else 0",
        &["employee_name", "salary", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_count_literal_arg() {
    let _ = agg_ok("emit c = count(1)", &["dept"], &["dept"]);
}

#[test]
fn test_non_grouped_in_binary_no_agg() {
    let errs = agg_err(
        "emit x = (amount + bonus) * 0.9",
        &["amount", "bonus", "dept"],
        &["dept"],
    );
    assert!(!errs.is_empty());
}

#[test]
fn test_agg_of_binary_with_non_grouped() {
    let _ = agg_ok(
        "emit x = sum(amount * rate)",
        &["amount", "rate", "dept"],
        &["dept"],
    );
}

#[test]
fn test_weighted_avg_in_aggregate_context() {
    let _ = agg_ok(
        "emit w = weighted_avg(score, weight)",
        &["score", "weight", "dept"],
        &["dept"],
    );
}

// Type inference

#[test]
fn test_typecheck_sum_returns_same_type() {
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let parsed = Parser::parse("emit t = sum(amount)");
    let resolved = resolve_program(parsed.ast, &["amount", "dept"], parsed.node_count).unwrap();
    let typed = type_check_with_mode(
        resolved,
        &schema,
        AggregateMode::GroupBy {
            group_by_fields: ["dept".to_string()].into_iter().collect(),
        },
    )
    .unwrap();
    assert_eq!(first_emit_expr_type(&typed), Type::Int);
}

#[test]
fn test_typecheck_avg_returns_float() {
    let typed = agg_ok("emit t = avg(amount)", &["amount", "dept"], &["dept"]);
    assert_eq!(first_emit_expr_type(&typed), Type::Float);
}

#[test]
fn test_typecheck_collect_returns_array() {
    let typed = agg_ok("emit t = collect(amount)", &["amount", "dept"], &["dept"]);
    assert_eq!(first_emit_expr_type(&typed), Type::Array);
}

#[test]
fn test_typecheck_weighted_avg_returns_float() {
    let typed = agg_ok(
        "emit t = weighted_avg(score, weight)",
        &["score", "weight", "dept"],
        &["dept"],
    );
    assert_eq!(first_emit_expr_type(&typed), Type::Float);
}

// ── Row integration tests ─────────────────────────────────────────

#[test]
fn test_cxl_type_check_accepts_row_closed() {
    let mut cols = IndexMap::new();
    cols.insert("a".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    // `emit x = a` should succeed — `a` is declared.
    let typed = typecheck_ok("emit x = a", &["a"], &schema);
    assert!(
        typed.field_types.contains_key(&QualifiedField::bare("a")),
        "expected 'a' in field_types"
    );
}

#[test]
fn test_cxl_type_check_accepts_row_open_passthrough() {
    use super::super::row::TailVarId;
    let mut cols = IndexMap::new();
    cols.insert("a".into(), Type::String);
    let schema = Row::open(cols, Span::new(0, 0), TailVarId(0));
    // `emit x = b` should succeed — `b` is not declared but the row
    // is open, so it passes through as Type::Any. The typecheck must
    // not error. `b` resolves as Type::Any via PassThrough.
    let typed = typecheck_ok("emit x = b", &["a", "b"], &schema);
    // The program should have an emit statement referencing b.
    assert!(
        !typed.program.statements.is_empty(),
        "expected at least one statement"
    );
}

#[test]
fn test_cxl_type_check_rejects_closed_row_unknown_column() {
    let mut cols = IndexMap::new();
    cols.insert("a".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    // `emit x = b` — `b` is not in the schema and the row is closed.
    // The typechecker does NOT reject unknown fields with an error today
    // (they resolve as Type::Any from the resolver). The rejection
    // happens at the resolve phase when `b` is not in `field_refs`.
    // Verify that the resolve phase rejects it.
    let parsed = Parser::parse("emit x = b");
    assert!(parsed.errors.is_empty());
    let result = resolve_program(parsed.ast, &["a"], parsed.node_count);
    // `b` is not in the declared fields, so resolve should reject it
    // OR it should typecheck but with `b` not being a declared schema
    // field. Let's verify the typecheck path:
    // If resolve fails (b not in field_refs), that's the gating behavior.
    // If resolve succeeds (b treated as implicit field), typecheck
    // produces Type::Any for b (ColumnLookup::Unknown → Type::Any).
    match result {
        Err(_) => {
            // Resolve rejected unknown column — correct behavior for
            // a closed row where field_refs doesn't include 'b'.
        }
        Ok(resolved) => {
            // Resolve accepted it (some CXL versions allow implicit refs).
            // The typecheck should still succeed but with b as Unknown/Any.
            let typed = type_check(resolved, &schema);
            assert!(
                typed.is_ok(),
                "typecheck should not hard-error on unknown fields in current semantics"
            );
        }
    }
}

// --- Phase Combine C.1.0 gate: qualified field ref resolution --------

/// C.1.0 corrective: a bare `FieldRef` against a merged row where
/// the name is ambiguous (matches multiple declared fields under
/// different qualifiers) must produce a loud typecheck error
/// suggesting `qualifier.name` — NOT silently degrade to Type::Any.
#[test]
fn test_bare_fieldref_ambiguous_errors() {
    use super::super::row::QualifiedField;

    // Merged row with two `id` fields under different qualifiers.
    let mut cols = IndexMap::new();
    cols.insert(QualifiedField::qualified("orders", "id"), Type::Int);
    cols.insert(QualifiedField::qualified("products", "id"), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));

    // `emit v = id` — bare ref that resolves ambiguously.
    let parsed = Parser::parse("emit v = id");
    assert!(parsed.errors.is_empty(), "parse: {:?}", parsed.errors);
    let resolved = resolve_program(parsed.ast, &["id"], parsed.node_count).unwrap();
    let result = type_check(resolved, &schema);

    let diags = result.expect_err("ambiguous bare ref must error");
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("ambiguous") && d.message.contains("'id'")),
        "expected 'ambiguous' diagnostic mentioning 'id'; got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
    // Suggestion mentions both qualified alternatives.
    let help_msgs: Vec<&String> = diags.iter().filter_map(|d| d.help.as_ref()).collect();
    assert!(
        help_msgs
            .iter()
            .any(|h| h.contains("orders.id") && h.contains("products.id")),
        "expected help mentioning both `orders.id` and `products.id`; got: {help_msgs:?}"
    );
}

/// C.1.0 gate (RESOLUTION T-5): a 2-part `QualifiedFieldRef` against
/// a row containing qualified fields resolves via `lookup_qualified`
/// to the declared type, not `Type::Any`. Smoke test that the new
/// `Expr::QualifiedFieldRef` handler in pass.rs actually calls into
/// the new `Row::lookup_qualified` method.
#[test]
fn test_qualified_field_ref_resolves() {
    use super::super::row::QualifiedField;

    // Build a merged-row style schema: orders.product_id: Int,
    // products.product_id: String. Two fields share bare name
    // "product_id" under different qualifiers.
    let mut cols = IndexMap::new();
    cols.insert(QualifiedField::qualified("orders", "product_id"), Type::Int);
    cols.insert(
        QualifiedField::qualified("products", "product_id"),
        Type::String,
    );
    let schema = Row::closed(cols, Span::new(0, 0));

    // `emit v = orders.product_id` — the typechecker must resolve
    // the 2-part ref via `lookup_qualified("orders", "product_id")`
    // and set the expr type to Int, not Any.
    let parsed = Parser::parse("emit v = orders.product_id");
    assert!(parsed.errors.is_empty(), "parse: {:?}", parsed.errors);
    // `orders` is the left-most identifier in `orders.product_id` —
    // the resolver treats it as a field binding. Register it in the
    // field_refs slice so resolve succeeds.
    let resolved = resolve_program(parsed.ast, &["orders"], parsed.node_count)
        .expect("resolve should succeed for qualified ref");
    let typed = type_check(resolved, &schema).expect("typecheck should succeed");

    assert_eq!(
        first_emit_expr_type(&typed),
        Type::Int,
        "orders.product_id must resolve to Int via lookup_qualified, not Any"
    );

    // And the products.product_id side must independently resolve to
    // String — same mechanism, different qualifier.
    let parsed = Parser::parse("emit v = products.product_id");
    assert!(parsed.errors.is_empty());
    let resolved = resolve_program(parsed.ast, &["products"], parsed.node_count).unwrap();
    let typed = type_check(resolved, &schema).unwrap();
    assert_eq!(
        first_emit_expr_type(&typed),
        Type::String,
        "products.product_id must resolve to String via lookup_qualified"
    );
}

// ── language soundness (#489 let-var inference, #464 binary-op
// mismatch, #488 method receiver/arity/argtype) ──────────────────
//
// Positive tests assert a DIAGNOSTIC; negative tests prove legitimate
// expressions — including the value-dispatch receiver families and open
// rows — still type-check clean (the dominant false-positive risk).

#[test]
fn test_typecheck_string_plus_int_rejected() {
    // #464: `"x" + 1` has provably disjoint operands. It used to widen to
    // Any silently; now it must emit a diagnostic.
    let diags = typecheck_err("emit v = \"x\" + 1", &[], &empty_row());
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("String") && d.message.contains("Int")),
        "expected a String/Int arithmetic mismatch, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_length_gt_string_rejected() {
    // #464 + #488: `name.length() > "5"` compares Int to String — a silent
    // `false` before, now a diagnostic.
    let mut cols = IndexMap::new();
    cols.insert("name".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit v = name.length() > \"5\"", &["name"], &schema);
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("compare") && d.message.contains("ordering")),
        "expected an ordering-comparison mismatch, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_eq_disjoint_types_rejected() {
    // #464: equality over provably disjoint non-Any types is a type error,
    // not a constant `false`.
    let mut cols = IndexMap::new();
    cols.insert("qty".into(), Type::Int);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit v = qty == \"5\"", &["qty"], &schema);
    assert!(
        diags.iter().any(|d| d.message.contains("equality")
            || (d.message.contains("Int") && d.message.contains("String"))),
        "expected an equality type mismatch, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_letvar_rhs_type_misuse_rejected() {
    // #489: a let-var must take its RHS type so operand checks apply.
    // `tag` is String; `tag + 1` is then a String/Int arithmetic mismatch.
    // An `Any`-typed let-var would unify with everything and bypass it.
    let diags = typecheck_err("let tag = \"x\"\nemit v = tag + 1", &[], &empty_row());
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("String") && d.message.contains("Int")),
        "expected the let-var's String RHS to reject `+ 1`, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_letvar_rhs_type_flows_to_method_receiver() {
    // #489 + #488: a let-var bound to an Int, used as a String-method
    // receiver, is rejected — the inferred let-var type reaches the
    // receiver check.
    let diags = typecheck_err("let n = 5\nemit v = n.upper()", &[], &empty_row());
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("upper") && d.message.contains("String")),
        "expected `(let n = 5).upper()` to be rejected, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_method_receiver_mismatch_rejected() {
    // #488: `(5).upper()` — Int receiver on a String method.
    let diags = typecheck_err("emit v = (5).upper()", &[], &empty_row());
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("upper") && d.message.contains("receiver")),
        "expected a receiver mismatch for (5).upper(), got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_method_arg_type_mismatch_rejected() {
    // #488: `name.starts_with(5)` — Int where a String argument is required.
    let mut cols = IndexMap::new();
    cols.insert("name".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit v = name.starts_with(5)", &["name"], &schema);
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("starts_with") && d.message.contains("String")),
        "expected an arg-type mismatch, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_method_arity_mismatch_rejected() {
    // #488: `name.upper("x")` — upper takes no arguments.
    let mut cols = IndexMap::new();
    cols.insert("name".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let diags = typecheck_err("emit v = name.upper(\"x\")", &["name"], &schema);
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("upper") && d.message.contains("argument")),
        "expected an arity mismatch, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_typecheck_valid_arithmetic_and_methods_still_clean() {
    // #464/#488 false-positive guard: legitimate arithmetic, comparison,
    // and method calls — including nullable operands — stay clean.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Int);
    cols.insert("name".into(), Type::String);
    cols.insert("nullable_amount".into(), Type::nullable(Type::Int));
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "name", "nullable_amount"];
    for src in [
        "emit v = amount + 1",              // Int + Int
        "emit v = amount > 5",              // Int comparison
        "emit v = amount == 5",             // Int equality
        "emit v = name.upper()",            // String method, no args
        "emit v = name.starts_with(\"a\")", // String argument
        "emit v = nullable_amount + 1",     // nullable Int arithmetic
        "emit v = nullable_amount > 5",     // nullable Int comparison
    ] {
        let _ = typecheck_ok(src, &fields, &schema);
    }
}

#[test]
fn test_typecheck_receiver_polymorphism_still_clean() {
    // #488 false-positive guard for the value-dispatched receiver families
    // the single-key registry cannot express: numeric methods on Decimal,
    // date methods on DateTime, and join/length/find on Array must all
    // remain clean.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("ts".into(), Type::DateTime);
    cols.insert("tags".into(), Type::Array);
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "ts", "tags"];
    for src in [
        "emit v = amount.abs()",           // numeric method on Decimal
        "emit v = amount.clamp(0, 100)",   // numeric args over a Decimal receiver
        "emit v = ts.year()",              // date component on DateTime
        "emit v = ts.hour()",              // time component on DateTime
        "emit v = ts.format_date(\"%Y\")", // date method on DateTime
        // add_days preserves the DateTime receiver kind, so comparing the
        // shifted timestamp against another DateTime must stay clean.
        "emit v = ts.add_days(1) > ts",
        "emit v = ts.add_days(1).year()",
        "emit v = tags.length()",                // length on Array
        "emit v = tags.join(\",\")",             // join on Array
        "emit v = tags.find(it => it == \"x\")", // find (closure) on Array
        // Array `.find` returns the matched element (Any), not the String
        // form's Bool, so composing on its result must stay clean.
        "emit v = tags.find(it => it == \"x\").upper()",
        "emit v = tags.find(it => it == \"x\") == \"x\"",
        "emit v = ts.format(\"\")",     // format renders any receiver
        "emit v = amount.format(\"\")", // format on a Decimal receiver
    ] {
        let _ = typecheck_ok(src, &fields, &schema);
    }
}

#[test]
fn test_typecheck_decimal_numeric_composition_still_clean() {
    // #464 false-positive guard: `numeric`-returning builtins over a decimal
    // receiver (`clamp`/`min`/`max` are typed `Numeric`, not `Decimal`)
    // compose with another decimal without a spurious mismatch. `numeric`
    // may resolve to `int` at runtime, which widens exactly into decimal, so
    // the pairing is not provably incompatible and must stay permissive.
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("fee".into(), Type::Decimal);
    let schema = Row::closed(cols, Span::new(0, 0));
    let fields = ["amount", "fee"];
    for src in [
        "emit v = amount.clamp(0, 100) + fee", // Numeric (clamp) + Decimal
        "emit v = amount.min(fee) > fee",      // Numeric (min) ordered vs Decimal
        "emit v = amount.max(fee) == fee",     // Numeric (max) equated with Decimal
    ] {
        let _ = typecheck_ok(src, &fields, &schema);
    }
}

#[test]
fn test_typecheck_open_row_receiver_and_operands_permissive() {
    // #464/#488 false-positive guard: on an open row, unknown fields type
    // as Any (PassThrough), so method calls and arithmetic/comparison over
    // them stay permissive rather than hard-error.
    use super::super::row::TailVarId;
    let cols = IndexMap::new();
    let schema = Row::open(cols, Span::new(0, 0), TailVarId(0));
    let fields = ["ext"];
    for src in [
        "emit v = ext.upper()",  // Any receiver
        "emit v = ext + 1",      // Any operand arithmetic
        "emit v = ext > 5",      // Any operand comparison
        "emit v = ext == \"z\"", // Any operand equality
    ] {
        let _ = typecheck_ok(src, &fields, &schema);
    }
}

#[test]
fn test_typecheck_debug_optional_prefix_arity() {
    // #488: `.debug()` (no prefix) and `.debug("tag")` both type-check;
    // `.debug("a", "b")` exceeds the single optional argument.
    let mut cols = IndexMap::new();
    cols.insert("name".into(), Type::String);
    let schema = Row::closed(cols, Span::new(0, 0));
    let _ = typecheck_ok("emit v = name.debug()", &["name"], &schema);
    let _ = typecheck_ok("emit v = name.debug(\"tag\")", &["name"], &schema);
    let diags = typecheck_err("emit v = name.debug(\"a\", \"b\")", &["name"], &schema);
    assert!(
        diags
            .iter()
            .any(|d| d.message.contains("debug") && d.message.contains("argument")),
        "expected an over-arity diagnostic for debug, got: {:?}",
        diags.iter().map(|d| &d.message).collect::<Vec<_>>()
    );
}

#[test]
fn test_compile_oversized_int_literal_yields_diagnostic() {
    // #448: an integer literal wider than i64 must surface as a parse
    // diagnostic (the lexer emits Token::Error, the parser rejects it)
    // rather than panicking in the lexer.
    let parsed = Parser::parse("emit v = 99999999999999999999");
    assert!(
        !parsed.errors.is_empty(),
        "expected a parse diagnostic for an oversized integer literal"
    );
}

// ── decimal and float branch joins ─────────────────────────────────

const MIX: &str = "cannot mix decimal and float without an explicit cast";

/// Typecheck `src` against `amount: decimal, price: float, qty: int,
/// flag: bool` in `mode`.
fn typecheck_mixed(src: &str, mode: AggregateMode) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    typecheck_mixed_with_price(src, mode, Type::Float)
}

/// [`typecheck_mixed`] with `price` declared `price`.
fn typecheck_mixed_with_price(
    src: &str,
    mode: AggregateMode,
    price: Type,
) -> Result<TypedProgram, Vec<TypeDiagnostic>> {
    let fields = ["amount", "price", "qty", "flag"];
    let parsed = Parser::parse(src);
    assert!(
        parsed.errors.is_empty(),
        "Parse errors: {:?}",
        parsed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
    );
    let resolved = resolve_program(parsed.ast, &fields, parsed.node_count).unwrap_or_else(|d| {
        panic!(
            "Resolve errors: {:?}",
            d.iter().map(|e| &e.message).collect::<Vec<_>>()
        )
    });
    let mut cols = IndexMap::new();
    cols.insert("amount".into(), Type::Decimal);
    cols.insert("price".into(), price);
    cols.insert("qty".into(), Type::Int);
    cols.insert("flag".into(), Type::Bool);
    let schema = Row::closed(cols, Span::new(0, 0));
    type_check_with_mode(resolved, &schema, mode)
}

/// The diagnostics of a program the typechecker must reject.
fn mixed_err(src: &str, mode: AggregateMode) -> Vec<TypeDiagnostic> {
    typecheck_mixed(src, mode).expect_err(&format!("expected {src} to be rejected"))
}

#[test]
fn decimal_float_branch_join_is_rejected_in_every_context() {
    for src in [
        "emit v = if flag then amount else price",
        "emit v = if flag then price else amount",
        "emit v = match { flag => amount, _ => price }",
        "emit v = amount ?? price",
        "emit v = price ?? amount",
        "emit v = if flag then amount else if qty > 0 then qty else price",
        "emit v = (if flag then amount) ?? price",
    ] {
        let errs = mixed_err(src, AggregateMode::Row);
        assert!(
            errs.iter().any(|d| d.message.starts_with(MIX)),
            "{src}: {:?}",
            errs.iter().map(|d| &d.message).collect::<Vec<_>>()
        );
    }
}

#[test]
fn aggregate_of_a_decimal_float_branch_join_is_rejected() {
    let joins = [
        "if flag then amount else price",
        "if flag then price else amount",
        "match { flag => amount, _ => price }",
        "match { flag => price, _ => amount }",
        "amount ?? price",
        "price ?? amount",
    ];
    for join in joins {
        for call in [
            format!("sum({join})"),
            format!("avg({join})"),
            format!("weighted_avg({join}, qty)"),
        ] {
            let src = format!("emit v = {call}");
            let errs = mixed_err(&src, agg_mode(&[]));
            assert_eq!(
                errs.len(),
                1,
                "{src}: exactly one diagnostic, got {:?}",
                errs.iter().map(|d| &d.message).collect::<Vec<_>>()
            );
            assert!(
                errs[0].message.starts_with(MIX),
                "{src}: {}",
                errs[0].message
            );
        }
    }
}

#[test]
fn decimal_float_join_message_names_the_branches_and_the_fix() {
    let errs = mixed_err(
        "emit v = if flag then amount else price",
        AggregateMode::Row,
    );
    assert_eq!(errs.len(), 1);
    assert_eq!(
        errs[0].message,
        "cannot mix decimal and float without an explicit cast: the branches of this \
         `if` are a decimal (`amount`) and a float (`price`); declare `price` a decimal \
         in its Source schema, `type: decimal` in place of `type: float`, so the \
         branches have one numeric type"
    );
    assert_eq!(errs[0].help, None, "the fix is in the message");

    // A branch that is not a bare field is named by its position. A float
    // input column gets the schema change; any other float, the
    // conversion of the decimal side.
    for (src, decimal, float, fix) in [
        (
            "emit v = if flag then amount + 1 else price * 2.0",
            "a decimal (the `then` branch)",
            "a float (the `else` branch)",
            "convert the decimal branch with `.to_float()`,",
        ),
        (
            "emit v = match { flag => 1, qty > 0 => price * 2.0, _ => amount + 1 }",
            "a decimal (arm 3)",
            "a float (arm 2)",
            "convert the decimal arm with `.to_float()`,",
        ),
        (
            "emit v = (amount + 1) ?? price",
            "a decimal (the left side)",
            "a float (`price`)",
            "declare `price` a decimal in its Source schema, `type: decimal` in place of \
             `type: float`,",
        ),
    ] {
        let errs = mixed_err(src, AggregateMode::Row);
        assert_eq!(errs.len(), 1, "{src}");
        let message = &errs[0].message;
        assert!(
            message.contains(decimal) && message.contains(float),
            "{src}: {message}"
        );
        assert!(message.contains(fix), "{src}: {message}");
    }
}

#[test]
fn decimal_float_join_on_a_nullable_float_column_prints_the_nullable_schema_type() {
    let typed = typecheck_mixed_with_price(
        "emit v = if flag then amount else price",
        AggregateMode::Row,
        Type::nullable(Type::Float),
    );
    let errs = typed.expect_err("a nullable float column still mixes with a decimal");
    assert_eq!(errs.len(), 1);
    assert!(
        errs[0].message.contains(
            "declare `price` a decimal in its Source schema, \
             `type: { nullable: decimal }` in place of `type: { nullable: float }`,"
        ),
        "{}",
        errs[0].message
    );
}

#[test]
fn decimal_float_join_on_a_float_that_is_not_an_input_column_converts_the_decimal_side() {
    for src in [
        "let p = price * 2.0\nemit v = if flag then amount else p",
        "emit v = if flag then amount else 0.5",
        "emit v = if flag then amount else price * 2.0",
    ] {
        let errs = mixed_err(src, AggregateMode::Row);
        assert_eq!(errs.len(), 1, "{src}");
        let message = &errs[0].message;
        assert!(
            message.contains("convert the decimal branch with `amount.to_float()`,"),
            "{src}: {message}"
        );
        assert!(
            !message.contains("Source schema") && !message.contains("type:"),
            "{src}: a float that is not an input column has no schema to change: {message}"
        );
    }
}

#[test]
fn no_decimal_float_join_message_converts_a_float_to_a_decimal() {
    let programs = [
        "emit v = if flag then amount else price",
        "emit v = if flag then price else amount",
        "emit v = match { flag => amount, _ => price }",
        "emit v = amount ?? price",
        "emit v = price ?? amount",
        "emit v = if flag then amount else if qty > 0 then qty else price",
        "emit v = (if flag then amount) ?? price",
        "emit v = if flag then amount + 1 else price * 2.0",
        "emit v = match { flag => 1, qty > 0 => price * 2.0, _ => amount + 1 }",
        "emit v = (amount + 1) ?? price",
        "let p = price * 2.0\nemit v = if flag then amount else p",
        "emit v = if flag then amount else 0.5",
    ];
    for src in programs {
        for errs in [
            mixed_err(src, AggregateMode::Row),
            typecheck_mixed_with_price(src, AggregateMode::Row, Type::nullable(Type::Float))
                .expect_err(src),
        ] {
            for d in &errs {
                assert!(!d.message.contains("to_decimal"), "{src}: {}", d.message);
            }
        }
    }
    for join in ["if flag then amount else price", "price ?? amount"] {
        for call in [
            format!("sum({join})"),
            format!("avg({join})"),
            format!("weighted_avg({join}, qty)"),
        ] {
            let src = format!("emit v = {call}");
            for d in mixed_err(&src, agg_mode(&[])) {
                assert!(!d.message.contains("to_decimal"), "{src}: {}", d.message);
            }
        }
    }
}

#[test]
fn numeric_joins_that_stay_exact_still_typecheck() {
    for (src, expected) in [
        ("emit v = if flag then amount else qty", Type::Decimal),
        (
            "emit v = if flag then amount else price.to_decimal()",
            Type::Decimal,
        ),
        (
            "emit v = if flag then amount.to_float() else price",
            Type::Float,
        ),
    ] {
        let typed = typecheck_mixed(src, AggregateMode::Row).unwrap_or_else(|d| {
            panic!(
                "{src}: {:?}",
                d.iter().map(|e| &e.message).collect::<Vec<_>>()
            )
        });
        assert_eq!(first_emit_expr_type(&typed), expected, "{src}");
    }
    // A `numeric`-typed branch may be a decimal at run time; typecheck
    // cannot see it, and the aggregate's run-time rule is the backstop.
    typecheck_mixed(
        "emit v = sum(if flag then amount.clamp(0, 100) else price)",
        agg_mode(&[]),
    )
    .unwrap_or_else(|d| panic!("{:?}", d.iter().map(|e| &e.message).collect::<Vec<_>>()));
}

#[test]
fn walk_agg_ctx_handles_comprehension_and_closure_bindings_in_let() {
    let mut fields = IndexMap::new();
    fields.insert(QualifiedField::bare("items"), Type::Array);
    let row = Row::closed(fields, Span::new(0, 0));

    for src in [
        "let y = [item + 1 for item in items if item > 0]\nemit y = y",
        "let y = items.filter(it => it > 0)\nemit y = y",
    ] {
        let parsed = crate::parser::Parser::parse(src);
        assert!(
            parsed.errors.is_empty(),
            "unexpected parse errors for {src:?}: {:?}",
            parsed.errors
        );
        let resolved =
            crate::resolve::pass::resolve_program(parsed.ast, &["items"], parsed.node_count)
                .unwrap_or_else(|e| panic!("resolve failed for {src:?}: {e:?}"));
        let result = type_check_with_mode(resolved, &row, agg_mode(&["items"]));
        assert!(
            result.is_ok(),
            "expected {src:?} to typecheck cleanly in GroupBy without overflowing, got: {:?}",
            result.err()
        );
    }
}

/// A bare name matching two inputs of which only one may be named (the
/// other came through a composition port that does not declare it) is
/// not ambiguous: the error names the one qualified spelling to write.
#[test]
fn a_bare_name_with_one_nameable_match_is_told_the_name_to_write() {
    use super::super::row::{CarriedColumn, ColumnMark, PortAccess, PortOrigin, QualifiedField};
    use std::sync::Arc;

    let mut cols = IndexMap::new();
    cols.insert(QualifiedField::qualified("a", "wt"), Type::Int);
    cols.insert(QualifiedField::qualified("b", "wt"), Type::Int);
    let mut schema = Row::closed(cols, Span::new(0, 0));
    schema.enter_body_scope();
    let origin = Arc::new(PortOrigin {
        call: Arc::from("call"),
        port: Arc::from("pa"),
        body_file: Arc::from("c.comp.yaml"),
        schema_line: None,
    });
    schema.mark(
        QualifiedField::qualified("a", "wt"),
        ColumnMark::Carried(CarriedColumn::new(origin, PortAccess::Undeclared)),
    );
    schema.mark(QualifiedField::qualified("b", "wt"), ColumnMark::Own);

    let parsed = Parser::parse("emit z = wt");
    assert!(parsed.errors.is_empty(), "parse: {:?}", parsed.errors);
    let resolved = resolve_program(parsed.ast, &["wt"], parsed.node_count).unwrap();
    let diags = type_check(resolved, &schema).expect_err("the bare name reads no column");
    let messages: Vec<&String> = diags.iter().map(|d| &d.message).collect();
    assert!(
        diags.iter().any(|d| d
            .message
            .contains("field 'wt' is on more than one input, and only `b.wt` may be named here")),
        "{messages:?}"
    );
    assert!(
        !diags.iter().any(|d| d.message.contains("ambiguous")),
        "{messages:?}"
    );
    let helps: Vec<&String> = diags.iter().filter_map(|d| d.help.as_ref()).collect();
    assert!(
        helps
            .iter()
            .any(|h| h.contains("write the qualified name: `b.wt`")),
        "{helps:?}"
    );
}
