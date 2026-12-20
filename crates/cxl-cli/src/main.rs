use std::collections::HashMap;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use clinker_record::owned_storage::{OwnedKey, OwnedMap, OwnedValues};
use clinker_record::{RecordStorage, Value};
use cxl::eval::{EvalContext, WallClock};
use cxl::resolve::HashMapResolver;

/// Dummy storage for no-window evaluation.
struct NullStorage;
impl RecordStorage for NullStorage {
    fn resolve_field(&self, _: u64, _: &str) -> Option<&Value> {
        None
    }
    fn resolve_qualified(&self, _: u64, _: &str, _: &str) -> Option<&Value> {
        None
    }
    fn available_fields(&self, _: u64) -> Vec<&str> {
        vec![]
    }
    fn record_count(&self) -> u64 {
        0
    }
}

#[derive(Parser)]
#[command(
    name = "cxl",
    version,
    about = "CXL language validator, evaluator, and formatter",
    long_about = "\
Standalone tool for the CXL expression language used by Clinker pipelines. \
Validate .cxl files for correctness, evaluate expressions against sample \
data, or canonically reformat source files.",
    after_long_help = "\
QUICK START:
  cxl check transform.cxl
  cxl eval -e 'emit result = 1 + 2'
  cxl eval transform.cxl --field Price=10.5 --field Qty=3
  cxl fmt transform.cxl

EXIT CODES:
  0  Success (or warnings only)
  1  Parse, resolve, type-check, or evaluation errors
  2  I/O error (file not found, invalid JSON, etc.)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Parse, resolve, and type-check a .cxl file. Exit 0 if valid, 1 if errors.
    #[command(long_about = "\
Parse, resolve, and type-check a .cxl file through the full compilation \
pipeline. Reports parse errors, unresolved references, and type mismatches \
with source locations and fix suggestions. Exits 0 if valid, 1 if errors.")]
    Check {
        /// Path to the .cxl file
        file: String,
    },
    /// Evaluate a CXL expression against provided field values.
    #[command(
        long_about = "\
Evaluate a CXL expression against provided field values and print the \
output as JSON. Provide the expression via a .cxl file or inline with -e. \
Supply input data as a JSON object (--record) or as individual key=value \
pairs (--field) with automatic type inference (integer, float, bool, \
null, or string).",
        after_long_help = "\
EXAMPLES:
  # Evaluate an inline expression
  cxl eval -e 'emit greeting = \"hello\"'

  # Evaluate a file with field values
  cxl eval transform.cxl --field name=Alice --field age=30

  # Evaluate with a JSON record
  cxl eval transform.cxl --record '{\"price\": 10.5, \"qty\": 3}'"
    )]
    Eval {
        /// Path to a .cxl file (required unless -e is provided)
        #[arg(required_unless_present = "expr")]
        file: Option<String>,
        /// Inline CXL expression to evaluate
        #[arg(short = 'e', long)]
        expr: Option<String>,
        /// JSON record to evaluate against (mutually exclusive with --field)
        #[arg(long, conflicts_with = "fields")]
        record: Option<String>,
        /// Field values as name=value pairs with auto-type inference
        #[arg(long = "field")]
        fields: Vec<String>,
    },
    /// Parse and pretty-print a .cxl file (canonical formatting).
    #[command(long_about = "\
Parse a .cxl file and print it in canonical format with normalized \
whitespace and consistent styling. Useful for enforcing a uniform code \
style across CXL source files.")]
    Fmt {
        /// Path to the .cxl file
        file: String,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    match cli.command {
        Command::Check { file } => cmd_check(&file),
        Command::Eval {
            file,
            expr,
            record,
            fields,
        } => cmd_eval(file.as_deref(), expr.as_deref(), record.as_deref(), &fields),
        Command::Fmt { file } => cmd_fmt(&file),
    }
}

fn cmd_check(file: &str) -> ExitCode {
    let source = match std::fs::read_to_string(file) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot read '{}': {}", file, e);
            return ExitCode::from(2);
        }
    };

    let parsed = cxl::parser::Parser::parse(&source);
    if !parsed.errors.is_empty() {
        for err in &parsed.errors {
            eprintln!(
                "error[parse]: {} (at {}:{})",
                err.message, file, err.span.start
            );
            if !err.how_to_fix.is_empty() {
                eprintln!("  help: {}", err.how_to_fix);
            }
        }
        return ExitCode::from(1);
    }

    // Extract field names from the AST (rough: collect FieldRef names)
    let fields = extract_field_names(&parsed.ast);
    let field_refs: Vec<&str> = fields.iter().map(|s| s.as_str()).collect();

    let resolved = match cxl::resolve::resolve_program(parsed.ast, &field_refs, parsed.node_count) {
        Ok(r) => r,
        Err(diags) => {
            for d in &diags {
                eprintln!(
                    "error[resolve]: {} (at {}:{})",
                    d.message, file, d.span.start
                );
                if let Some(help) = &d.help {
                    eprintln!("  help: {}", help);
                }
            }
            return ExitCode::from(1);
        }
    };

    let empty_row =
        cxl::typecheck::Row::closed(indexmap::IndexMap::new(), cxl::lexer::Span::new(0, 0));
    match cxl::typecheck::type_check(resolved, &empty_row) {
        Ok(_) => {
            eprintln!("ok: {} is valid", file);
            ExitCode::SUCCESS
        }
        Err(diags) => {
            for d in &diags {
                let level = if d.is_warning { "warning" } else { "error" };
                eprintln!(
                    "{}[typecheck]: {} (at {}:{})",
                    level, d.message, file, d.span.start
                );
                if let Some(help) = &d.help {
                    eprintln!("  help: {}", help);
                }
            }
            let has_errors = diags.iter().any(|d| !d.is_warning);
            ExitCode::from(if has_errors { 1 } else { 0 })
        }
    }
}

fn cmd_eval(
    file: Option<&str>,
    expr: Option<&str>,
    record_json: Option<&str>,
    fields: &[String],
) -> ExitCode {
    // Get CXL source from file or inline expression
    let source = if let Some(expr) = expr {
        expr.to_string()
    } else if let Some(file) = file {
        match std::fs::read_to_string(file) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("error: cannot read '{}': {}", file, e);
                return ExitCode::from(2);
            }
        }
    } else {
        eprintln!("error: provide a file path or use -e for inline expression");
        return ExitCode::from(2);
    };

    let source_name = file.unwrap_or("<inline>");

    // Build field map from --record JSON or --field key=value pairs
    let record_map: HashMap<String, Value> = if let Some(json) = record_json {
        let json_value: serde_json::Value = match serde_json::from_str(json) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("error: invalid JSON record: {}", e);
                return ExitCode::from(2);
            }
        };
        match json_value {
            serde_json::Value::Object(map) => map
                .into_iter()
                .map(|(k, v)| (k, json_to_value(v)))
                .collect(),
            _ => {
                eprintln!("error: --record must be a JSON object");
                return ExitCode::from(2);
            }
        }
    } else if !fields.is_empty() {
        let mut map = HashMap::with_capacity(fields.len());
        for f in fields {
            let Some((name, value)) = f.split_once('=') else {
                eprintln!("error: --field must be name=value, got '{}'", f);
                return ExitCode::from(2);
            };
            map.insert(name.to_string(), parse_field_value(value));
        }
        map
    } else {
        HashMap::new()
    };

    let field_names: Vec<String> = record_map.keys().cloned().collect();
    let field_refs: Vec<&str> = field_names.iter().map(|s| s.as_str()).collect();

    let parsed = cxl::parser::Parser::parse(&source);
    if !parsed.errors.is_empty() {
        for err in &parsed.errors {
            eprintln!(
                "error[parse]: {} (at {}:{})",
                err.message, source_name, err.span.start
            );
            if !err.how_to_fix.is_empty() {
                eprintln!("  help: {}", err.how_to_fix);
            }
        }
        return ExitCode::from(1);
    }

    let resolved = match cxl::resolve::resolve_program(parsed.ast, &field_refs, parsed.node_count) {
        Ok(r) => r,
        Err(diags) => {
            for d in &diags {
                eprintln!(
                    "error[resolve]: {} (at {}:{})",
                    d.message, source_name, d.span.start
                );
                if let Some(help) = &d.help {
                    eprintln!("  help: {}", help);
                }
            }
            return ExitCode::from(1);
        }
    };

    let empty_row =
        cxl::typecheck::Row::closed(indexmap::IndexMap::new(), cxl::lexer::Span::new(0, 0));
    let typed = match cxl::typecheck::type_check(resolved, &empty_row) {
        Ok(t) => t,
        Err(diags) => {
            for d in &diags {
                if !d.is_warning {
                    eprintln!(
                        "error[typecheck]: {} (at {}:{})",
                        d.message, source_name, d.span.start
                    );
                    if let Some(help) = &d.help {
                        eprintln!("  help: {}", help);
                    }
                }
            }
            return ExitCode::from(1);
        }
    };

    let stable = cxl::eval::StableEvalContext {
        clock: Box::new(WallClock),
        pipeline_start_time: chrono::Utc::now().naive_utc(),
        pipeline_name: std::sync::Arc::from("cxl-eval"),
        pipeline_execution_id: std::sync::Arc::from("00000000-0000-0000-0000-000000000000"),
        pipeline_batch_id: std::sync::Arc::from("00000000-0000-0000-0000-000000000000"),
        pipeline_counters: clinker_record::PipelineCounters::default(),
        pipeline_vars: std::sync::Arc::new(std::sync::RwLock::new(indexmap::IndexMap::new())),
        source_vars: std::sync::Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        source_input_arcs: std::sync::Arc::new(std::collections::HashMap::new()),
        static_vars: std::sync::Arc::new(indexmap::IndexMap::new()),
    };
    let source_file_arc: std::sync::Arc<str> = std::sync::Arc::from(source_name);
    // CLI eval has no Source-node context, but `$source.name` is a stable
    // per-record namespace; surface the parameter as the originating
    // name so `emit n = $source.name` echoes back the same string the
    // caller passed in.
    let source_name_arc: std::sync::Arc<str> = std::sync::Arc::from(source_name);
    // CLI eval has no real batch context — use the same placeholder as the
    // stable execution_id so `$source.batch` is at least non-empty.
    let source_batch_arc: std::sync::Arc<str> = std::sync::Arc::clone(&stable.pipeline_batch_id);
    let ctx = EvalContext {
        stable: &stable,
        source_file: &source_file_arc,
        source_row: 1,
        source_path: &source_file_arc,
        source_count: Some(1),
        source_batch: &source_batch_arc,
        ingestion_timestamp: stable.pipeline_start_time,
        source_name: &source_name_arc,
        doc_ctx: clinker_record::synthetic_document_context_ref(),
    };

    let resolver = HashMapResolver::new(record_map);

    // CLI eval drives the same statement-level evaluator the engine uses
    // per record, so `filter`, `distinct`, and `emit each` behave exactly
    // as they would inside a Transform node rather than being silently
    // ignored. `distinct` needs the dedup set allocated up front.
    let has_distinct = typed
        .program
        .statements
        .iter()
        .any(|s| matches!(s, cxl::ast::Statement::Distinct { .. }));
    let mut evaluator = cxl::eval::ProgramEvaluator::new(std::sync::Arc::new(typed), has_distinct);

    match evaluator.eval_record::<NullStorage>(&ctx, &resolver, None) {
        Ok(cxl::eval::EvalResult::Emit { fields, .. }) => {
            print_record_json(fields);
            ExitCode::SUCCESS
        }
        Ok(cxl::eval::EvalResult::EmitMany { records }) => {
            // `emit each` fan-out: one input record produced several output
            // records, so emit a JSON array to keep the output a single
            // valid JSON value.
            let json_array: Vec<serde_json::Value> = records
                .into_iter()
                .map(|r| {
                    serde_json::Value::Object(
                        r.fields
                            .into_iter()
                            .map(|(k, v)| (k, value_to_json(v)))
                            .collect(),
                    )
                })
                .collect();
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::Value::Array(json_array)).unwrap()
            );
            ExitCode::SUCCESS
        }
        Ok(cxl::eval::EvalResult::Skip(reason)) => {
            // A `filter` predicate or `distinct` check excluded the record;
            // stdout stays a valid (empty) JSON object so downstream tooling
            // can still parse it, with the reason noted on stderr.
            let why = match reason {
                cxl::eval::SkipReason::Filtered => "filtered by predicate",
                cxl::eval::SkipReason::Duplicate => "dropped as duplicate (distinct)",
            };
            eprintln!("note: record {}", why);
            println!("{{}}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error[eval]: {}", e);
            ExitCode::from(1)
        }
    }
}

/// Print a CXL field map as a pretty-printed JSON object on stdout.
fn print_record_json(fields: indexmap::IndexMap<String, Value>) {
    let json_out: serde_json::Map<String, serde_json::Value> = fields
        .into_iter()
        .map(|(k, v)| (k, value_to_json(v)))
        .collect();
    println!("{}", serde_json::to_string_pretty(&json_out).unwrap());
}

/// Parse a field value string, inferring type: integer → float → bool → null → string.
fn parse_field_value(s: &str) -> Value {
    // Try integer
    if let Ok(n) = s.parse::<i64>() {
        return Value::Integer(n);
    }
    // Try float
    if let Ok(f) = s.parse::<f64>() {
        return Value::Float(f);
    }
    // Try bool
    match s {
        "true" => return Value::Bool(true),
        "false" => return Value::Bool(false),
        _ => {}
    }
    // Try null
    if s == "null" {
        return Value::Null;
    }
    // Default: string
    Value::String(s.into())
}

fn cmd_fmt(file: &str) -> ExitCode {
    let source = match std::fs::read_to_string(file) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot read '{}': {}", file, e);
            return ExitCode::from(2);
        }
    };

    let parsed = cxl::parser::Parser::parse(&source);
    if !parsed.errors.is_empty() {
        for err in &parsed.errors {
            eprintln!(
                "error[parse]: {} (at {}:{})",
                err.message, file, err.span.start
            );
            if !err.how_to_fix.is_empty() {
                eprintln!("  help: {}", err.how_to_fix);
            }
        }
        return ExitCode::from(1);
    }

    // Simple pretty-print: re-emit each statement
    for stmt in &parsed.ast.statements {
        println!("{}", format_statement(stmt));
    }
    ExitCode::SUCCESS
}

// ── Helpers ──────────────────────────────────────────────────

fn extract_field_names(program: &cxl::ast::Program) -> Vec<String> {
    let mut names = Vec::new();
    for stmt in &program.statements {
        collect_field_refs_stmt(stmt, &mut names);
    }
    names.sort();
    names.dedup();
    names
}

fn collect_field_refs_stmt(stmt: &cxl::ast::Statement, names: &mut Vec<String>) {
    match stmt {
        cxl::ast::Statement::Let { expr, .. }
        | cxl::ast::Statement::Emit { expr, .. }
        | cxl::ast::Statement::ExprStmt { expr, .. } => collect_field_refs_expr(expr, names),
        cxl::ast::Statement::Trace { guard, message, .. } => {
            if let Some(g) = guard {
                collect_field_refs_expr(g, names);
            }
            collect_field_refs_expr(message, names);
        }
        cxl::ast::Statement::EmitEach { source, body, .. }
        | cxl::ast::Statement::ExplodeOuter { source, body, .. } => {
            collect_field_refs_expr(source, names);
            for inner in body {
                collect_field_refs_stmt(inner, names);
            }
        }
        _ => {}
    }
}

fn collect_field_refs_expr(expr: &cxl::ast::Expr, names: &mut Vec<String>) {
    match expr {
        cxl::ast::Expr::FieldRef { name, .. } => {
            if &**name != "it" {
                names.push(name.to_string());
            }
        }
        cxl::ast::Expr::Binary { lhs, rhs, .. } | cxl::ast::Expr::Coalesce { lhs, rhs, .. } => {
            collect_field_refs_expr(lhs, names);
            collect_field_refs_expr(rhs, names);
        }
        cxl::ast::Expr::Unary { operand, .. } => collect_field_refs_expr(operand, names),
        cxl::ast::Expr::MethodCall { receiver, args, .. } => {
            collect_field_refs_expr(receiver, names);
            for a in args {
                collect_field_refs_expr(a, names);
            }
        }
        cxl::ast::Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            collect_field_refs_expr(condition, names);
            collect_field_refs_expr(then_branch, names);
            if let Some(eb) = else_branch {
                collect_field_refs_expr(eb, names);
            }
        }
        cxl::ast::Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject {
                collect_field_refs_expr(s, names);
            }
            for arm in arms {
                collect_field_refs_expr(&arm.pattern, names);
                collect_field_refs_expr(&arm.body, names);
            }
        }
        cxl::ast::Expr::WindowCall { args, .. } => {
            for a in args {
                collect_field_refs_expr(a, names);
            }
        }
        _ => {}
    }
}

fn json_to_value(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::String(s.into()),
        serde_json::Value::Array(arr) => Value::Array(OwnedValues::from_vec(
            arr.into_iter().map(json_to_value).collect(),
        )),
        serde_json::Value::Object(map) => {
            let mut out = indexmap::IndexMap::with_capacity(map.len());
            for (key, value) in map {
                out.insert(OwnedKey::from(key), json_to_value(value));
            }
            Value::Map(OwnedMap::from_map(out))
        }
    }
}

fn value_to_json(v: Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(b),
        Value::Integer(n) => serde_json::json!(n),
        Value::Float(f) => serde_json::json!(f),
        // Scale-preserving string form (JSON has no exact-decimal type).
        Value::Decimal(d) => serde_json::Value::String(d.to_string()),
        Value::String(s) => serde_json::Value::String(s.to_string()),
        Value::Date(d) => serde_json::Value::String(d.format("%Y-%m-%d").to_string()),
        Value::DateTime(dt) => {
            serde_json::Value::String(dt.format("%Y-%m-%dT%H:%M:%S").to_string())
        }
        Value::Array(arr) => serde_json::Value::Array(arr.into_iter().map(value_to_json).collect()),
        Value::Map(m) => {
            let obj = m
                .into_iter()
                .map(|(k, v)| (k.to_string(), value_to_json(v)))
                .collect();
            serde_json::Value::Object(obj)
        }
    }
}

fn format_statement(stmt: &cxl::ast::Statement) -> String {
    match stmt {
        cxl::ast::Statement::Let { name, expr, .. } => {
            format!("let {} = {}", name, format_expr(expr))
        }
        cxl::ast::Statement::Emit { name, expr, .. } => {
            format!("emit {} = {}", name, format_expr(expr))
        }
        cxl::ast::Statement::Trace {
            level,
            guard,
            message,
            ..
        } => {
            let mut s = "trace".to_string();
            if let Some(l) = level {
                s.push_str(&format!(" {:?}", l).to_lowercase());
            }
            if let Some(g) = guard {
                s.push_str(&format!(" if {}", format_expr(g)));
            }
            s.push_str(&format!(" {}", format_expr(message)));
            s
        }
        cxl::ast::Statement::UseStmt { path, alias, .. } => {
            let mut s = format!(
                "use {}",
                path.iter()
                    .map(|p| p.to_string())
                    .collect::<Vec<_>>()
                    .join("::")
            );
            if let Some(a) = alias {
                s.push_str(&format!(" as {}", a));
            }
            s
        }
        cxl::ast::Statement::ExprStmt { expr, .. } => format_expr(expr),
        cxl::ast::Statement::Filter { predicate, .. } => {
            format!("filter {}", format_expr(predicate))
        }
        cxl::ast::Statement::Distinct { field, .. } => match field {
            Some(f) => format!("distinct by {}", f),
            None => "distinct".to_string(),
        },
        cxl::ast::Statement::EmitEach {
            binding,
            source,
            body,
            ..
        } => {
            let body_str = body
                .iter()
                .map(format_statement)
                .collect::<Vec<_>>()
                .join("\n  ");
            format!(
                "emit each {} in {} {{\n  {}\n}}",
                binding,
                format_expr(source),
                body_str,
            )
        }
        cxl::ast::Statement::ExplodeOuter {
            binding,
            source,
            body,
            ..
        } => {
            let body_str = body
                .iter()
                .map(format_statement)
                .collect::<Vec<_>>()
                .join("\n  ");
            // The trailing `outer` modifier distinguishes the variant that
            // preserves the trigger row when the source is null/empty.
            format!(
                "emit each {} in {} outer {{\n  {}\n}}",
                binding,
                format_expr(source),
                body_str,
            )
        }
    }
}

fn format_expr(expr: &cxl::ast::Expr) -> String {
    match expr {
        cxl::ast::Expr::Literal { value, .. } => match value {
            cxl::ast::LiteralValue::Int(n) => n.to_string(),
            cxl::ast::LiteralValue::Float(f) => f.to_string(),
            cxl::ast::LiteralValue::String(s) => format!("{s:?}"),
            cxl::ast::LiteralValue::Date(d) => format!("#{}", d.format("%Y-%m-%d")),
            cxl::ast::LiteralValue::Bool(b) => b.to_string(),
            cxl::ast::LiteralValue::Null => "null".into(),
        },
        cxl::ast::Expr::ArrayLiteral { elements, .. } => format!(
            "[{}]",
            elements
                .iter()
                .map(format_expr)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        cxl::ast::Expr::MapLiteral { entries, .. } => format!(
            "{{{}}}",
            entries
                .iter()
                .map(|entry| {
                    let key = match &entry.key {
                        cxl::ast::MapKey::Static(key) => format!("{key:?}"),
                        cxl::ast::MapKey::Computed(key) => {
                            format!("[{}]", format_expr(key))
                        }
                    };
                    format!("{key}: {}", format_expr(&entry.value))
                })
                .collect::<Vec<_>>()
                .join(", ")
        ),
        cxl::ast::Expr::ArrayComprehension {
            item,
            binding,
            source,
            predicate,
            ..
        } => {
            let mut formatted = format!(
                "[{} for {} in {}",
                format_expr(item),
                binding,
                format_expr(source)
            );
            if let Some(predicate) = predicate {
                formatted.push_str(&format!(" if {}", format_expr(predicate)));
            }
            formatted.push(']');
            formatted
        }
        cxl::ast::Expr::FieldRef { name, .. } => name.to_string(),
        cxl::ast::Expr::QualifiedFieldRef { parts, .. } => {
            parts.iter().map(|p| &**p).collect::<Vec<_>>().join(".")
        }
        cxl::ast::Expr::Now { .. } => "now".into(),
        cxl::ast::Expr::Wildcard { .. } => "_".into(),
        cxl::ast::Expr::PipelineAccess { field, .. } => format!("$pipeline.{}", field),
        cxl::ast::Expr::VarsAccess { key, .. } => format!("$vars.{}", key),
        cxl::ast::Expr::ConfigAccess { param, .. } => format!("$config.{}", param),
        cxl::ast::Expr::SourceAccess { field, .. } => format!("$source.{}", field),
        cxl::ast::Expr::QualifiedSourceAccess {
            input_name, field, ..
        } => format!("$source.{}.{}", input_name, field),
        cxl::ast::Expr::DocAccess { section, field, .. } => format!("$doc.{}.{}", section, field),
        cxl::ast::Expr::RecordAccess { field, .. } => format!("$record.{}", field),
        cxl::ast::Expr::Binary { op, lhs, rhs, .. } => {
            let op_str = match op {
                cxl::ast::BinOp::Add => "+",
                cxl::ast::BinOp::Sub => "-",
                cxl::ast::BinOp::Mul => "*",
                cxl::ast::BinOp::Div => "/",
                cxl::ast::BinOp::Mod => "%",
                cxl::ast::BinOp::Eq => "==",
                cxl::ast::BinOp::Neq => "!=",
                cxl::ast::BinOp::Gt => ">",
                cxl::ast::BinOp::Lt => "<",
                cxl::ast::BinOp::Gte => ">=",
                cxl::ast::BinOp::Lte => "<=",
                cxl::ast::BinOp::And => "and",
                cxl::ast::BinOp::Or => "or",
            };
            format!("{} {} {}", format_expr(lhs), op_str, format_expr(rhs))
        }
        cxl::ast::Expr::Unary { op, operand, .. } => {
            let op_str = match op {
                cxl::ast::UnaryOp::Neg => "-",
                cxl::ast::UnaryOp::Not => "not ",
            };
            format!("{}{}", op_str, format_expr(operand))
        }
        cxl::ast::Expr::Coalesce { lhs, rhs, .. } => {
            format!("{} ?? {}", format_expr(lhs), format_expr(rhs))
        }
        cxl::ast::Expr::MethodCall {
            receiver,
            method,
            args,
            ..
        } => {
            let args_str = args.iter().map(format_expr).collect::<Vec<_>>().join(", ");
            format!("{}.{}({})", format_expr(receiver), method, args_str)
        }
        cxl::ast::Expr::WindowCall { function, args, .. } => {
            let args_str = args.iter().map(format_expr).collect::<Vec<_>>().join(", ");
            format!("$window.{}({})", function, args_str)
        }
        cxl::ast::Expr::AggCall { name, args, .. } => {
            let args_str = args.iter().map(format_expr).collect::<Vec<_>>().join(", ");
            format!("{}({})", name, args_str)
        }
        cxl::ast::Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            let mut s = format!(
                "if {} then {}",
                format_expr(condition),
                format_expr(then_branch)
            );
            if let Some(eb) = else_branch {
                s.push_str(&format!(" else {}", format_expr(eb)));
            }
            s
        }
        cxl::ast::Expr::Match { subject, arms, .. } => {
            let mut s = "match ".to_string();
            if let Some(sub) = subject {
                s.push_str(&format!("{} ", format_expr(sub)));
            }
            s.push_str("{ ");
            for (i, arm) in arms.iter().enumerate() {
                if i > 0 {
                    s.push_str(", ");
                }
                s.push_str(&format!(
                    "{} => {}",
                    format_expr(&arm.pattern),
                    format_expr(&arm.body)
                ));
            }
            s.push_str(" }");
            s
        }
        cxl::ast::Expr::AggSlot { slot, .. } => format!("__agg_slot_{}", slot),
        cxl::ast::Expr::GroupKey { slot, .. } => format!("__group_key_{}", slot),
        cxl::ast::Expr::IndexAccess {
            receiver, index, ..
        } => format!("{}[{}]", format_expr(receiver), format_expr(index)),
        cxl::ast::Expr::Closure { param, body, .. } => {
            format!("{} => {}", param, format_expr(body))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_field_value_integer() {
        assert_eq!(parse_field_value("42"), Value::Integer(42));
        assert_eq!(parse_field_value("-5"), Value::Integer(-5));
        assert_eq!(parse_field_value("0"), Value::Integer(0));
    }

    #[test]
    fn test_parse_field_value_float() {
        assert_eq!(parse_field_value("2.5"), Value::Float(2.5));
        assert_eq!(parse_field_value("-0.5"), Value::Float(-0.5));
    }

    #[test]
    fn test_parse_field_value_bool() {
        assert_eq!(parse_field_value("true"), Value::Bool(true));
        assert_eq!(parse_field_value("false"), Value::Bool(false));
    }

    #[test]
    fn test_parse_field_value_null() {
        assert_eq!(parse_field_value("null"), Value::Null);
    }

    #[test]
    fn test_parse_field_value_string() {
        assert_eq!(parse_field_value("hello"), Value::String("hello".into()));
        assert_eq!(
            parse_field_value("hello world"),
            Value::String("hello world".into())
        );
    }

    #[test]
    fn test_json_to_value_preserves_nested_objects() {
        let value = json_to_value(serde_json::json!({
            "profile": {
                "name": "Alice",
                "active": true,
                "scores": [1, {"kind": "bonus"}]
            }
        }));

        let Value::Map(root) = value else {
            panic!("expected root JSON object to become Value::Map");
        };
        let Some(Value::Map(profile)) = root.get("profile") else {
            panic!("expected nested object to become Value::Map");
        };
        assert_eq!(profile.get("name"), Some(&Value::String("Alice".into())));
        assert_eq!(profile.get("active"), Some(&Value::Bool(true)));
        let Some(Value::Array(scores)) = profile.get("scores") else {
            panic!("expected nested array to stay Value::Array");
        };
        assert_eq!(scores.first(), Some(&Value::Integer(1)));
        let Some(Value::Map(score_obj)) = scores.get(1) else {
            panic!("expected object inside array to become Value::Map");
        };
        assert_eq!(score_obj.get("kind"), Some(&Value::String("bonus".into())));
    }

    #[test]
    fn test_cmd_handlers_return_expected_exit_codes() {
        assert_eq!(
            cmd_check("/nonexistent/clinker_missing.cxl"),
            ExitCode::from(2)
        );
        assert_eq!(
            cmd_fmt("/nonexistent/clinker_missing.cxl"),
            ExitCode::from(2)
        );
        assert_eq!(cmd_eval(None, None, None, &[]), ExitCode::from(2));
        assert_eq!(
            cmd_eval(None, Some("emit x = 1"), Some("not json"), &[]),
            ExitCode::from(2)
        );
        assert_eq!(
            cmd_eval(
                None,
                Some("emit x = 1"),
                None,
                &["missing_equals".to_string()]
            ),
            ExitCode::from(2)
        );
        assert_eq!(
            cmd_eval(None, Some("emit x = 1 +"), None, &[]),
            ExitCode::from(1)
        );
        assert_eq!(
            cmd_eval(
                None,
                Some(
                    "emit m = #2024-03-14#.diff_months(#2024-01-15#)\nemit y = #2024-02-29#.diff_years(#2020-02-29#)"
                ),
                None,
                &[]
            ),
            ExitCode::SUCCESS
        );
    }

    #[test]
    fn test_cxl_eval_simple_expr_via_evaluator() {
        // Test the evaluation path directly without process::exit
        let source = "emit result = 1 + 2";
        let parsed = cxl::parser::Parser::parse(source);
        assert!(parsed.errors.is_empty());

        let resolved = cxl::resolve::resolve_program(parsed.ast, &[], parsed.node_count).unwrap();
        let typed = cxl::typecheck::type_check(
            resolved,
            &cxl::typecheck::Row::closed(indexmap::IndexMap::new(), cxl::lexer::Span::new(0, 0)),
        )
        .unwrap();

        let stable = cxl::eval::StableEvalContext {
            clock: Box::new(WallClock),
            pipeline_start_time: chrono::Utc::now().naive_utc(),
            pipeline_name: std::sync::Arc::from("test"),
            pipeline_execution_id: std::sync::Arc::from("00000000-0000-0000-0000-000000000000"),
            pipeline_batch_id: std::sync::Arc::from("00000000-0000-0000-0000-000000000000"),
            pipeline_counters: clinker_record::PipelineCounters::default(),
            pipeline_vars: std::sync::Arc::new(std::sync::RwLock::new(indexmap::IndexMap::new())),
            source_vars: std::sync::Arc::new(std::sync::RwLock::new(
                std::collections::HashMap::new(),
            )),
            source_input_arcs: std::sync::Arc::new(std::collections::HashMap::new()),
            static_vars: std::sync::Arc::new(indexmap::IndexMap::new()),
        };
        let source_file_arc: std::sync::Arc<str> = std::sync::Arc::from("test");
        let source_name_arc: std::sync::Arc<str> = std::sync::Arc::from("test");
        let source_batch_arc: std::sync::Arc<str> =
            std::sync::Arc::clone(&stable.pipeline_batch_id);
        let ctx = EvalContext {
            stable: &stable,
            source_file: &source_file_arc,
            source_row: 1,
            source_path: &source_file_arc,
            source_count: Some(1),
            source_batch: &source_batch_arc,
            ingestion_timestamp: stable.pipeline_start_time,
            source_name: &source_name_arc,
            doc_ctx: clinker_record::synthetic_document_context_ref(),
        };

        let resolver = HashMapResolver::new(HashMap::new());
        let mut evaluator = cxl::eval::ProgramEvaluator::new(std::sync::Arc::new(typed), false);
        let output = evaluator
            .eval_record::<NullStorage>(&ctx, &resolver, None)
            .unwrap()
            .into_fields();
        assert_eq!(output.get("result"), Some(&Value::Integer(3)));
    }

    #[test]
    fn test_cxl_eval_with_fields_via_evaluator() {
        let source = "emit total = Price * Qty";
        let fields: HashMap<String, Value> = [
            ("Price".to_string(), Value::Float(10.5)),
            ("Qty".to_string(), Value::Integer(3)),
        ]
        .into();
        let field_refs: Vec<&str> = fields.keys().map(|s| s.as_str()).collect();

        let parsed = cxl::parser::Parser::parse(source);
        assert!(parsed.errors.is_empty());

        let resolved =
            cxl::resolve::resolve_program(parsed.ast, &field_refs, parsed.node_count).unwrap();
        let typed = cxl::typecheck::type_check(
            resolved,
            &cxl::typecheck::Row::closed(indexmap::IndexMap::new(), cxl::lexer::Span::new(0, 0)),
        )
        .unwrap();

        let stable = cxl::eval::StableEvalContext {
            clock: Box::new(WallClock),
            pipeline_start_time: chrono::Utc::now().naive_utc(),
            pipeline_name: std::sync::Arc::from("test"),
            pipeline_execution_id: std::sync::Arc::from("00000000-0000-0000-0000-000000000000"),
            pipeline_batch_id: std::sync::Arc::from("00000000-0000-0000-0000-000000000000"),
            pipeline_counters: clinker_record::PipelineCounters::default(),
            pipeline_vars: std::sync::Arc::new(std::sync::RwLock::new(indexmap::IndexMap::new())),
            source_vars: std::sync::Arc::new(std::sync::RwLock::new(
                std::collections::HashMap::new(),
            )),
            source_input_arcs: std::sync::Arc::new(std::collections::HashMap::new()),
            static_vars: std::sync::Arc::new(indexmap::IndexMap::new()),
        };
        let source_file_arc: std::sync::Arc<str> = std::sync::Arc::from("test");
        let source_name_arc: std::sync::Arc<str> = std::sync::Arc::from("test");
        let source_batch_arc: std::sync::Arc<str> =
            std::sync::Arc::clone(&stable.pipeline_batch_id);
        let ctx = EvalContext {
            stable: &stable,
            source_file: &source_file_arc,
            source_row: 1,
            source_path: &source_file_arc,
            source_count: Some(1),
            source_batch: &source_batch_arc,
            ingestion_timestamp: stable.pipeline_start_time,
            source_name: &source_name_arc,
            doc_ctx: clinker_record::synthetic_document_context_ref(),
        };

        let resolver = HashMapResolver::new(fields);
        let mut evaluator = cxl::eval::ProgramEvaluator::new(std::sync::Arc::new(typed), false);
        let output = evaluator
            .eval_record::<NullStorage>(&ctx, &resolver, None)
            .unwrap()
            .into_fields();
        assert_eq!(output.get("total"), Some(&Value::Float(31.5)));
    }

    #[test]
    fn test_cxl_fmt_canonical_via_parser() {
        let source = "emit   x  =   1 +  2";
        let parsed = cxl::parser::Parser::parse(source);
        assert!(parsed.errors.is_empty());
        // format_statement should normalize whitespace
        let formatted = format_statement(&parsed.ast.statements[0]);
        assert!(formatted.contains("emit x = 1 + 2"));
    }

    #[test]
    fn test_cxl_fmt_nested_constructors_are_canonical_and_reparse() {
        let source = r##"emit payload = {
  "@kind": "event",
  items: [item * 2 for item in values if item > 0],
}"##;
        let parsed = cxl::parser::Parser::parse(source);
        assert!(parsed.errors.is_empty());
        let formatted = format_statement(&parsed.ast.statements[0]);
        assert_eq!(
            formatted,
            r#"emit payload = {"@kind": "event", "items": [item * 2 for item in values if item > 0]}"#
        );
        assert!(cxl::parser::Parser::parse(&formatted).errors.is_empty());
    }
}
