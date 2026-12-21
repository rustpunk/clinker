use super::schema_cxl::{
    authored_gate_statements, log_field_diagnostics, module_use_prelude, schema_from_field_names,
};
use crate::config::transform::LogDirective;
use clinker_core_types::span::Span;
use cxl::typecheck::{QualifiedField, Row, Type};
use indexmap::IndexMap;

use clinker_record::FieldMetadata;

/// Only the engine's own prelude is discounted from a gate's statement
/// count.
///
/// The prelude is made of `use` declarations, so discounting `use`
/// statements by kind discounted an author's too — and a gate carrying a
/// second statement then counted as the one predicate the guard requires.
/// Counting the prelude by length refuses it, and still admits a gate in a
/// transform that imports a module.
#[test]
fn a_gate_discounts_the_prelude_and_nothing_else() {
    let no_modules = module_use_prelude("emit amount = amount");
    assert_eq!(no_modules.source, "");
    assert_eq!(no_modules.statements, 0);

    let one_module = module_use_prelude("use other.module as m\nemit amount = amount");
    assert_eq!(one_module.source, "use other.module as m\n");
    assert_eq!(one_module.statements, 1);

    let statements = |source: &str| cxl::parser::Parser::parse(source).ast.statements;

    // The prelude's own declaration is the engine's doing.
    assert_eq!(
        authored_gate_statements(
            &statements("use other.module as m\nfilter amount > 1"),
            &one_module
        ),
        1
    );
    // A declaration the prelude did not put there is a second statement.
    assert_eq!(
        authored_gate_statements(
            &statements("use other.module as m\nfilter amount > 1"),
            &no_modules
        ),
        2
    );
    assert_eq!(
        authored_gate_statements(&statements("filter amount > 1\ndistinct"), &no_modules),
        2
    );
}

/// The field check decides what a declared schema can decide, and stops
/// there.
///
/// A row left open at a composition port carries columns declared outside
/// this walk's view, so an undeclared selector against one is not a
/// mistake the planner has grounds to refuse. Refusing it anyway would
/// reject working pipelines; this is also the case that keeps the runtime
/// miss counter a backstop rather than dead surface.
#[test]
fn a_field_request_is_refused_against_a_closed_row_and_left_to_run_time_on_an_open_one() {
    let directives = vec![LogDirective {
        name: "transform.seen".to_string(),
        level: crate::config::LogLevel::Info,
        when: crate::config::LogTiming::PerRecord,
        message: "seen".to_string(),
        fields: Some(vec!["customerId".to_string()]),
        every: Some(1),
        condition: None,
    }];
    let columns: IndexMap<QualifiedField, Type> = [
        (QualifiedField::bare("customer_id"), Type::String),
        (QualifiedField::bare("amount"), Type::Int),
    ]
    .into_iter()
    .collect();
    let cxl_span = cxl::lexer::Span::new(0, 0);

    let closed = Row::closed(columns.clone(), cxl_span);
    let refused = log_field_diagnostics("observe", &directives, &closed, Span::line_only(1));
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].code, "E374");
    assert!(
        refused[0].message.contains("write `fields: [customer_id]`"),
        "the near miss must be named: {}",
        refused[0].message
    );

    let open = Row::open(columns, cxl_span, cxl::typecheck::row::TailVarId(0));
    assert!(
        log_field_diagnostics("observe", &directives, &open, Span::line_only(1)).is_empty(),
        "a column arriving through an open port is not the planner's to refuse"
    );
}

/// `$ck.<field>` columns resolve to source-CK metadata; the
/// suffix is the user-declared field name.
#[test]
fn schema_from_field_names_classifies_source_ck() {
    let schema = schema_from_field_names(["id", "$ck.id"]);
    assert!(schema.field_metadata_by_name("id").is_none());
    match schema.field_metadata_by_name("$ck.id") {
        Some(FieldMetadata::SourceCorrelation { source_field }) => {
            assert_eq!(source_field.as_ref(), "id");
        }
        other => panic!("expected SourceCorrelation, got {other:?}"),
    }
}

/// `$ck.aggregate.<aggregate_name>` columns resolve to the
/// aggregate-group-index variant; the suffix is the aggregate node
/// name. The aggregate prefix wins over the bare `$ck.` prefix.
#[test]
fn schema_from_field_names_classifies_aggregate_group_index() {
    let schema = schema_from_field_names(["region", "$ck.aggregate.dept_totals"]);
    match schema.field_metadata_by_name("$ck.aggregate.dept_totals") {
        Some(FieldMetadata::AggregateGroupIndex { aggregate_name }) => {
            assert_eq!(aggregate_name.as_ref(), "dept_totals");
        }
        other => panic!("expected AggregateGroupIndex, got {other:?}"),
    }
}

/// Both shadow shapes coexist in one schema without cross-talk:
/// the `$ck.aggregate.x` column and a sibling `$ck.y` column
/// classify independently.
#[test]
fn schema_from_field_names_distinguishes_both_shapes() {
    let schema = schema_from_field_names(["user_id", "$ck.user_id", "$ck.aggregate.daily_totals"]);
    assert!(matches!(
        schema.field_metadata_by_name("$ck.user_id"),
        Some(FieldMetadata::SourceCorrelation { .. }),
    ));
    assert!(matches!(
        schema.field_metadata_by_name("$ck.aggregate.daily_totals"),
        Some(FieldMetadata::AggregateGroupIndex { .. }),
    ));
}
