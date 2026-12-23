use super::composition::{
    CallerScope, FieldRead, PortAdmission, SeedRow, author_path, build_input_port_rows,
    carry_into_caller_scope, fresh_node_name, unchecked_instantiation_error,
};
use super::schema_cxl::{
    Authored, CxlSource, author_spelling, authored_gate_statements, log_field_diagnostics,
    module_use_prelude, schema_from_field_names, typecheck_cxl, yaml_entry,
};
use crate::config::compile_context::CompileContext;
use crate::config::composition::CompositionFile;
use crate::config::transform::LogDirective;
use clinker_core_types::span::{FileId, Span};
use clinker_core_types::{Diagnostic, LabeledSpan};
use cxl::typecheck::{
    AggregateMode, CarriedColumn, ColumnMark, PortAccess, PortOrigin, QualifiedField, Row, Type,
};
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clinker_record::FieldMetadata;

/// A composition file path joined with the Windows separator is printed
/// with `/`, the way the pipeline YAML spells `use:`, so a fix printed on
/// Windows names the file as the author wrote it.
#[test]
fn a_composition_path_is_printed_with_forward_slashes_on_every_os() {
    let windows = PathBuf::from(format!("compositions{}c.comp.yaml", '\\'));
    assert_eq!(author_path(&windows), "compositions/c.comp.yaml");
    let native = Path::new("compositions").join("c.comp.yaml");
    assert_eq!(author_path(&native), "compositions/c.comp.yaml");
    assert_eq!(
        author_path(Path::new("./inner.comp.yaml")),
        "./inner.comp.yaml"
    );
    assert_eq!(
        author_path(Path::new("../compositions/c.comp.yaml")),
        "../compositions/c.comp.yaml"
    );
}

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
/// An open row carries columns declared outside this walk's view, so an
/// undeclared selector against one is not a mistake the planner has
/// grounds to refuse. Refusing it anyway would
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
    let refused = log_field_diagnostics("observe", &directives, &closed, Span::line_only(1), None);
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].code, "E374");
    assert!(
        refused[0].message.contains("write `fields: [customer_id]`"),
        "the near miss must be named: {}",
        refused[0].message
    );

    let open = Row::open(columns, cxl_span, cxl::typecheck::row::TailVarId(0));
    assert!(
        log_field_diagnostics("observe", &directives, &open, Span::line_only(1), None).is_empty(),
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

/// A call whose body passed the check against its ports' declared types
/// must not compile when binding against the types the call provides
/// fails: that is an internal error, never a silent success.
#[test]
fn a_bind_that_fails_after_its_check_passed_is_an_internal_error() {
    let failed = Diagnostic::error(
        "E200",
        "CXL type error in \"t\": something".to_string(),
        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
    );
    let warned = Diagnostic::warning(
        "W101",
        "a warning".to_string(),
        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
    );
    let internal = unchecked_instantiation_error(
        "call",
        false,
        std::slice::from_ref(&failed),
        Span::SYNTHETIC,
    )
    .expect("the check passed and the bind failed");
    assert_eq!(internal.code, "E000");
    assert!(
        internal.message.contains("composition \"call\"")
            && internal.message.contains("E200: CXL type error in \"t\""),
        "{}",
        internal.message
    );
    // The check already failed, and said why: nothing to add.
    assert!(unchecked_instantiation_error("call", true, &[failed], Span::SYNTHETIC).is_none());
    assert!(unchecked_instantiation_error("call", false, &[warned], Span::SYNTHETIC).is_none());
}

/// A body row's columns are nameable only where marked. Every row the
/// planner binds inside a composition body marks every column, so no
/// pipeline reaches an unmarked one; this takes a real body row from a
/// compiled call, drops its marks, and checks that the planner's own
/// typecheck refuses its columns rather than admitting them.
#[test]
fn a_body_row_without_its_marks_names_no_column() {
    let workspace = tempfile::tempdir().expect("tempdir");
    let files = [
        (
            "pipelines/p.yaml",
            r#"pipeline:
  name: p
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - { name: v, type: int }
        - { name: wt, type: int }
  - type: composition
    name: call
    input: src
    use: ../compositions/c.comp.yaml
    inputs:
      inp: src
  - type: sink
    name: out
    input: call
    config:
      name: out
      type: csv
      path: out.csv
"#,
        ),
        (
            "compositions/c.comp.yaml",
            r#"_compose:
  name: c
  inputs:
    inp:
      schema:
        - { name: v, type: int }
  outputs:
    out: last
  config_schema: {}

nodes:
  - type: transform
    name: last
    input: inp
    config:
      cxl: |
        emit z = v
"#,
        ),
    ];
    for (relative, contents) in files {
        let path = workspace.path().join(relative);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, contents).expect("write");
    }
    let config = crate::config::parse_config(files[0].1).expect("parse");
    let ctx = CompileContext::with_pipeline_dir(workspace.path(), PathBuf::from("pipelines"));
    let plan = config.compile(&ctx).expect("the call compiles");
    let body = plan.composition_bodies().values().next().expect("one body");
    let marked = &body.body_rows["last"];
    let typecheck = |row: &Row| {
        typecheck_cxl(
            "last",
            "last",
            CxlSource {
                text: "emit q = v",

                authored: Authored::Program,
                body_file: None,
            },
            row,
            AggregateMode::Row,
            Span::SYNTHETIC,
            &cxl::resolve::ScopedVarsRegistry::default(),
        )
    };
    assert!(
        typecheck(marked).is_ok(),
        "the port declares `v`: the marked row names it"
    );
    let mut unmarked = Row::from_parts(
        marked.declared_map().clone(),
        marked.declared_span,
        marked.tail.clone(),
    );
    unmarked.enter_body_scope();
    assert!(
        typecheck(&unmarked).is_err(),
        "a body row that lost its marks must not name `v`"
    );
}

/// The key a passed contract check is recorded under tells an open seed
/// row from a closed one with the same columns.
#[test]
fn a_contract_check_key_tells_an_open_seed_row_from_a_closed_one() {
    // An open row resolves a name it does not declare to a pass-through
    // column, a closed one to an unknown column: a check that passed
    // against one does not stand for the other.
    let columns: IndexMap<QualifiedField, Type> = [(QualifiedField::bare("v"), Type::Int)]
        .into_iter()
        .collect();
    let span = cxl::lexer::Span::new(0, 0);
    let closed = Row::from_parts(columns.clone(), span, cxl::typecheck::RowTail::Closed);
    let open = Row::from_parts(
        columns,
        span,
        cxl::typecheck::RowTail::Open(cxl::typecheck::row::TailVarId(0)),
    );
    assert!(matches!(
        closed.lookup("w"),
        cxl::typecheck::ColumnLookup::Unknown
    ));
    assert!(matches!(
        open.lookup("w"),
        cxl::typecheck::ColumnLookup::PassThrough(_)
    ));
    assert_ne!(SeedRow::of_row(&closed), SeedRow::of_row(&open));
    assert_eq!(SeedRow::of_row(&closed), SeedRow::of_row(&closed.clone()));
}

/// A row a nested call returns into its enclosing body whose carried
/// column names a port no row fed is an internal error, not a column
/// silently left without its mark.
#[test]
fn a_carried_column_whose_port_was_not_fed_is_an_internal_error() {
    let origin = Arc::new(PortOrigin {
        call: Arc::from("inner"),
        port: Arc::from("pb"),
        body_file: Arc::from("inner.comp.yaml"),
        schema_line: None,
    });
    let columns: IndexMap<QualifiedField, Type> = [
        (QualifiedField::bare("v"), Type::Int),
        (QualifiedField::bare("w"), Type::Int),
    ]
    .into_iter()
    .collect();
    let mut returned = Row::from_parts(
        columns.clone(),
        cxl::lexer::Span::new(0, 0),
        cxl::typecheck::RowTail::Closed,
    );
    returned.enter_body_scope();
    returned.mark(QualifiedField::bare("v"), ColumnMark::Own);
    returned.mark(
        QualifiedField::bare("w"),
        ColumnMark::Carried(CarriedColumn::new(origin, PortAccess::Declared)),
    );
    // `pa` is fed by a body row; `pb` is bound to a node with no row.
    let mut fed = Row::from_parts(
        columns,
        cxl::lexer::Span::new(0, 0),
        cxl::typecheck::RowTail::Closed,
    );
    fed.enter_body_scope();
    let parent: HashMap<String, Row> = [("up".to_string(), fed)].into_iter().collect();
    let inputs: IndexMap<String, String> = [
        ("pa".to_string(), "up".to_string()),
        ("pb".to_string(), "gone".to_string()),
    ]
    .into_iter()
    .collect();
    let mut diags = Vec::new();
    let out = carry_into_caller_scope(
        returned,
        &CallerScope {
            call: "inner",
            in_body: true,
            call_inputs: &inputs,
            parent_schema_by_name: &parent,
            span: Span::SYNTHETIC,
        },
        &mut diags,
    );
    assert_eq!(diags.len(), 1, "{diags:#?}");
    assert_eq!(diags[0].code, "E000");
    assert!(
        diags[0].message.contains("composition \"inner\"")
            && diags[0].message.contains("`w`")
            && diags[0].message.contains("`pb`"),
        "{}",
        diags[0].message
    );
    assert!(out.is_nameable(&QualifiedField::bare("v")));
    assert!(!out.is_nameable(&QualifiedField::bare("w")));
}

/// A call reading a node with no row is told so unless that node's own
/// bind failed; an error elsewhere in the compile does not stand in
/// for the upstream's failure.
#[test]
fn a_port_reading_a_rowless_node_that_did_not_fail_is_still_refused() {
    let config = crate::config::parse_config(
        "pipeline:\n  name: p\nnodes:\n  - type: transform\n    name: up\n    input: src\n    \
         config:\n      cxl: |\n        emit a = 1\n",
    )
    .expect("parse");
    let body = CompositionFile::parse(
        "_compose:\n  name: c\n  inputs:\n    inp:\n      schema:\n        - { name: a, type: \
         int }\n  outputs:\n    out: last\n  config_schema: {}\nnodes:\n  - type: transform\n    \
         name: last\n    input: inp\n    config:\n      cxl: |\n        emit b = a\n",
        FileId::new(NonZeroU32::new(1).expect("non-zero")),
        PathBuf::from("compositions/c.comp.yaml"),
    )
    .expect("parse body");
    let call_inputs: IndexMap<String, String> = [("inp".to_string(), "up".to_string())]
        .into_iter()
        .collect();
    let parent_schemas: HashMap<String, Row> = HashMap::new();
    let source_nodes: HashSet<String> = HashSet::new();
    let mut diags = vec![Diagnostic::error(
        "E200",
        "an unrelated node failed".to_string(),
        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
    )];
    let mut next_tail_var = 0;
    let mut admission = |failed_nodes: &HashSet<String>, diags: &mut Vec<Diagnostic>| {
        build_input_port_rows(
            &PortAdmission {
                call: "call",
                call_inputs: &call_inputs,
                signature: &body.signature,
                parent_schemas: &parent_schemas,
                source_nodes: &source_nodes,
                scope: &config.nodes,
                failed_nodes,
                body_file: Path::new("compositions/c.comp.yaml"),
                caller_body_file: None,
                first_output_of: &|_| None,
                in_body: false,
                span: Span::SYNTHETIC,
            },
            &mut next_tail_var,
            diags,
            &mut Vec::new(),
        )
    };
    assert!(admission(&HashSet::new(), &mut diags).is_none());
    assert_eq!(diags.len(), 2, "{diags:#?}");
    assert_eq!(diags[1].code, "E102");
    assert_eq!(
        diags[1].message,
        "composition node \"call\": input port \"inp\" binds to \"up\" which has no bound \
         schema"
    );

    let failed: HashSet<String> = ["up".to_string()].into_iter().collect();
    let mut diags_after_failure = vec![diags[0].clone()];
    assert!(admission(&failed, &mut diags_after_failure).is_none());
    assert_eq!(diags_after_failure.len(), 1, "{diags_after_failure:#?}");
}

/// A port column the upstream row holds more than once is refused with
/// one sentence saying what to change.
#[test]
fn a_port_column_the_upstream_holds_twice_is_told_what_to_change() {
    let config = crate::config::parse_config(
        "pipeline:\n  name: p\nnodes:\n  - type: transform\n    name: up\n    input: src\n    \
         config:\n      cxl: |\n        emit a = 1\n",
    )
    .expect("parse");
    let body = CompositionFile::parse(
        "_compose:\n  name: c\n  inputs:\n    inp:\n      schema:\n        - { name: a, type: \
         int }\n  outputs:\n    out: last\n  config_schema: {}\nnodes:\n  - type: transform\n    \
         name: last\n    input: inp\n    config:\n      cxl: |\n        emit b = a\n",
        FileId::new(NonZeroU32::new(1).expect("non-zero")),
        PathBuf::from("compositions/c.comp.yaml"),
    )
    .expect("parse body");
    let call_inputs: IndexMap<String, String> = [("inp".to_string(), "up".to_string())]
        .into_iter()
        .collect();
    let twice = Row::closed(
        IndexMap::from([
            (QualifiedField::qualified("l", "a"), Type::Int),
            (QualifiedField::qualified("r", "a"), Type::Int),
        ]),
        cxl::lexer::Span::new(0, 0),
    );
    let parent_schemas: HashMap<String, Row> = [("up".to_string(), twice)].into_iter().collect();
    let mut diags = Vec::new();
    let admitted = build_input_port_rows(
        &PortAdmission {
            call: "call",
            call_inputs: &call_inputs,
            signature: &body.signature,
            parent_schemas: &parent_schemas,
            source_nodes: &HashSet::new(),
            scope: &config.nodes,
            failed_nodes: &HashSet::new(),
            body_file: Path::new("compositions/c.comp.yaml"),
            caller_body_file: None,
            first_output_of: &|_| None,
            in_body: false,
            span: Span::SYNTHETIC,
        },
        &mut 0,
        &mut diags,
        &mut Vec::new(),
    );
    assert!(admitted.is_none());
    assert_eq!(diags.len(), 1, "{diags:#?}");
    assert_eq!(diags[0].code, "E102");
    assert_eq!(
        diags[0].help.as_deref(),
        Some("make \"up\" provide only one column named `a`, so input port `inp` reads one value")
    );
}

#[test]
fn a_read_names_only_the_column_the_type_checker_reads_it_as() {
    let origin = Arc::new(PortOrigin {
        call: Arc::from("call"),
        port: Arc::from("pa"),
        body_file: Arc::from("c.comp.yaml"),
        schema_line: None,
    });
    let carried = |access| ColumnMark::Carried(CarriedColumn::new(Arc::clone(&origin), access));
    let read = |qualifier: Option<&str>, name: &str| FieldRead {
        at: cxl::lexer::Span::new(0, 0),
        qualifier: qualifier.map(Box::from),
        name: Box::from(name),
    };
    let a_v = QualifiedField::qualified("a", "v");
    let b_v = QualifiedField::qualified("b", "v");
    let bare_v = QualifiedField::bare("v");
    // `a.v` may be named; `b.v` came through a port that does not
    // declare it, so a bare `v` can only be `a.v`.
    let mut merged = Row::closed(
        IndexMap::from([(a_v.clone(), Type::Int), (b_v.clone(), Type::Int)]),
        cxl::lexer::Span::new(0, 0),
    );
    merged.enter_body_scope();
    merged.mark(a_v.clone(), carried(PortAccess::Declared));
    merged.mark(b_v.clone(), carried(PortAccess::Undeclared));
    assert!(read(Some("a"), "v").reads(&a_v, &merged));
    assert!(!read(Some("a"), "v").reads(&b_v, &merged));
    assert!(read(None, "v").reads(&a_v, &merged));
    assert!(!read(None, "v").reads(&b_v, &merged));
    // A qualified read is not a read of a bare column of that name.
    let mut plain = Row::closed(
        IndexMap::from([(bare_v.clone(), Type::Int)]),
        cxl::lexer::Span::new(0, 0),
    );
    plain.enter_body_scope();
    plain.mark(bare_v.clone(), carried(PortAccess::Declared));
    assert!(read(None, "v").reads(&bare_v, &plain));
    assert!(!read(Some("a"), "v").reads(&bare_v, &plain));
    // A bare name both inputs let the body name reads neither.
    merged.mark(b_v.clone(), carried(PortAccess::Declared));
    assert!(!read(None, "v").reads(&a_v, &merged));
    assert!(!read(None, "v").reads(&b_v, &merged));
}

#[test]
fn a_type_checker_detail_is_respelled_as_a_port_schema_spells_types() {
    assert_eq!(
        author_spelling("filter predicate must be type Bool, got Nullable(Bool). Use it."),
        "filter predicate must be type bool, got { nullable: bool }. Use it."
    );
    assert_eq!(
        author_spelling("method 'upper' expects a String receiver, but got Int"),
        "method 'upper' expects a string receiver, but got int"
    );
    assert_eq!(
        author_spelling("Nullable(DateTime) and Nullable(Map)"),
        "{ nullable: date_time } and Nullable(Map)"
    );
    assert_eq!(
        author_spelling("Integer_count Boolean"),
        "Integer_count Boolean"
    );
}

#[test]
fn a_yaml_entry_quotes_the_expression_so_it_pastes() {
    assert_eq!(
        yaml_entry("high", "(v ?? 0) > 6").as_deref(),
        Some("high: '(v ?? 0) > 6'")
    );
    assert_eq!(
        yaml_entry("when", "(s ?? \"\") == 'x'").as_deref(),
        None,
        "both quote styles would need escaping"
    );
    assert_eq!(
        yaml_entry("when", "(s ?? 'a') == x").as_deref(),
        Some("when: \"(s ?? 'a') == x\"")
    );
}

/// C3-01 regression: a Merge inside a nested composition preserves every
/// contributing port origin rather than letting a later input overwrite an
/// earlier `Undeclared` mark, so returning into the enclosing scope keeps
/// the column unnameable (E169) regardless of Merge input order.
#[test]
fn nested_merge_preserves_undeclared_origin_regardless_of_input_order() {
    for merge_inputs in ["[a, b]", "[b, a]"] {
        let workspace = tempfile::tempdir().expect("tempdir");
        let inner = format!(
            r#"_compose:
  name: inner
  inputs:
    a:
      schema:
        - {{ name: id, type: int }}
    b:
      schema:
        - {{ name: id, type: int }}
  outputs:
    out: m
  config_schema: {{}}

nodes:
  - type: merge
    name: m
    inputs: {merge_inputs}
"#
        );
        let files = [
            (
                "pipelines/p.yaml",
                r#"pipeline:
  name: p
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - { name: id, type: int }
        - { name: x, type: int }
  - type: composition
    name: call_outer
    input: src
    use: ../compositions/outer.comp.yaml
    inputs:
      p_outer: src
  - type: sink
    name: out
    input: call_outer
    config:
      name: out
      type: csv
      path: out.csv
"#,
            ),
            (
                "compositions/outer.comp.yaml",
                r#"_compose:
  name: outer
  inputs:
    p_outer:
      schema:
        - { name: id, type: int }
  outputs:
    out: use_x
  config_schema: {}

nodes:
  - type: transform
    name: own
    input: p_outer
    config:
      cxl: |
        emit x = 1
  - type: composition
    name: call_inner
    input: p_outer
    use: ./inner.comp.yaml
    inputs:
      a: p_outer
      b: own
  - type: transform
    name: use_x
    input: call_inner
    config:
      cxl: |
        emit y = x
"#,
            ),
            ("compositions/inner.comp.yaml", inner.as_str()),
        ];
        for (relative, contents) in files {
            let path = workspace.path().join(relative);
            std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
            std::fs::write(path, contents).expect("write");
        }
        let config = crate::config::parse_config(files[0].1).expect("parse");
        let ctx = CompileContext::with_pipeline_dir(workspace.path(), PathBuf::from("pipelines"));
        let diags = config
            .compile(&ctx)
            .expect_err("outer must not name x after inner merges undeclared and own inputs");
        assert!(
            diags
                .iter()
                .any(|d| d.code == "E169" && d.message.contains("`x`")),
            "merge inputs {merge_inputs}: expected E169 for `x`, got {diags:?}"
        );
    }
}

/// C3-02 regression: a deep chain of narrowed `{ nullable: int }` compositions
/// whose leaf fails its contract check must skip the second `bind_schema_inner`
/// pass when `contract_failed` is true instead of blowing up `O(2^depth)`.
#[test]
fn failing_narrowed_nested_chain_skips_second_pass_and_stays_bounded() {
    const DEPTH: usize = 20;
    let workspace = tempfile::tempdir().expect("tempdir");
    let pipeline = r#"pipeline:
  name: p
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - { name: y, type: int }
  - type: composition
    name: call_0
    input: src
    use: ../compositions/c0.comp.yaml
    inputs:
      inp: src
  - type: sink
    name: out
    input: call_0
    config:
      name: out
      type: csv
      path: out.csv
"#;
    let pipeline_path = workspace.path().join("pipelines/p.yaml");
    std::fs::create_dir_all(pipeline_path.parent().expect("parent")).expect("mkdir");
    std::fs::write(&pipeline_path, pipeline).expect("write pipeline");

    for k in 0..DEPTH {
        let body = if k + 1 == DEPTH {
            format!(
                r#"_compose:
  name: c{k}
  inputs:
    inp:
      schema:
        - {{ name: y, type: {{ nullable: int }} }}
  outputs:
    out: t
  config_schema: {{}}

nodes:
  - type: transform
    name: t
    input: inp
    config:
      cxl: |
        filter y > 0
"#
            )
        } else {
            let next = k + 1;
            format!(
                r#"_compose:
  name: c{k}
  inputs:
    inp:
      schema:
        - {{ name: y, type: {{ nullable: int }} }}
  outputs:
    out: call_{next}
  config_schema: {{}}

nodes:
  - type: composition
    name: call_{next}
    input: inp
    use: ./c{next}.comp.yaml
    inputs:
      inp: inp
"#
            )
        };
        let path = workspace
            .path()
            .join(format!("compositions/c{k}.comp.yaml"));
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, body).expect("write comp");
    }

    let config = crate::config::parse_config(pipeline).expect("parse");
    let ctx = CompileContext::with_pipeline_dir(workspace.path(), PathBuf::from("pipelines"));
    let diags = config
        .compile(&ctx)
        .expect_err("leaf composition must fail its nullable contract check");
    assert!(
        diags.iter().any(|d| d.code == "E200"),
        "expected E200 from leaf contract failure, got {diags:?}"
    );
}

/// C3-04 regression: synthesized relay node names disambiguate against
/// existing nodes in `scope` instead of silently overwriting them in
/// `trial_scope`.
#[test]
fn fresh_node_name_disambiguates_collisions_in_scope() {
    let make_scope = |names: &[&str]| {
        names
            .iter()
            .map(|name| {
                crate::yaml::Spanned::new(
                    crate::config::pipeline_node::PipelineNode::Merge {
                        header: crate::config::node_header::MergeHeader {
                            name: (*name).to_string(),
                            inputs: Vec::new(),
                            description: None,
                            notes: None,
                            field_roles: Default::default(),
                        },
                        config: crate::config::pipeline_node::MergeBody {
                            mode: crate::config::MergeMode::default(),
                            interleave_seed: None,
                        },
                    },
                    crate::yaml::Location::UNKNOWN,
                    crate::yaml::Location::UNKNOWN,
                )
            })
            .collect::<Vec<_>>()
    };

    assert_eq!(
        fresh_node_name(&make_scope(&["a"]), "r_ok".to_string()),
        "r_ok"
    );
    assert_eq!(
        fresh_node_name(&make_scope(&["r_ok"]), "r_ok".to_string()),
        "r_ok_2"
    );
    assert_eq!(
        fresh_node_name(&make_scope(&["r_ok", "r_ok_2"]), "r_ok".to_string()),
        "r_ok_3"
    );
}
