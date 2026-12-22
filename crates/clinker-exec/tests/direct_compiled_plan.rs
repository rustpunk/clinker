//! Direct `CompiledPlan` execution contract tests (D-01, D-02, D-05, D-06).
//!
//! Verifies that plan-taking `PipelineExecutor` entry points execute the
//! supplied `&CompiledPlan` directly without recompiling its embedded config,
//! without reopening workspace files (external schemas, compositions, CXL
//! modules), and with deterministic sequential in-process reuse.

use std::collections::HashMap;
use std::fs;
use std::io::{Cursor, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use clinker_exec::executor::stage_metrics::StageName;
use clinker_exec::executor::{
    PipelineExecutor, PipelineRunParams, SourceReaders, single_file_reader,
};
use clinker_plan::config::{CompileContext, load_config};
use clinker_plan::plan::CompiledPlan;

#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    fn as_string(&self) -> String {
        String::from_utf8(self.0.lock().expect("buffer lock").clone()).expect("utf-8 output")
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("buffer lock").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_file(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::write(path, contents).expect("write fixture file");
}

fn build_and_compile_workspace_plan() -> (CompiledPlan, tempfile::TempDir) {
    let workspace = tempfile::tempdir().expect("create workspace tempdir");
    let root = workspace.path();

    write_file(&root.join("rules/math.cxl"), "fn double(x) = x * 2\n");

    let schema_path = root.join("pipelines/orders.schema.yaml");
    write_file(
        &schema_path,
        r#"
- { name: id, type: int }
- { name: amount, type: int }
"#,
    );

    write_file(
        &root.join("pipelines/main.yaml"),
        &format!(
            r#"
pipeline:
  name: direct_compiled_plan_test
  rules_path: rules
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema: {}
  - type: transform
    name: doubled
    input: orders
    config:
      cxl: |
        use math as m
        emit id = id
        emit total = m.double(amount)
  - type: sink
    name: out
    input: doubled
    config:
      name: out
      type: csv
      path: out.csv
"#,
            schema_path.display()
        ),
    );

    let catalog_config =
        clinker_plan::config::ClinkerToml::parse("[catalog]\nrules_root = \"rules\"\n")
            .expect("parse catalog config");
    let catalog = clinker_plan::resources::WorkspaceCatalog::load(root, &catalog_config.catalog)
        .expect("load workspace catalog");
    let rules_root = catalog
        .select_rules_root(None, Some(Path::new("rules")))
        .expect("select rules root");
    let registry = clinker_plan::resources::compile_module_closure(
        &catalog,
        &rules_root,
        &[clinker_plan::resources::LogicalResourceId::parse("math").expect("parse module id")],
        clinker_plan::resources::ModuleLimits::default(),
    )
    .expect("compile module closure");

    let config = load_config(&root.join("pipelines/main.yaml")).expect("load config");
    let mut ctx = CompileContext::with_pipeline_dir(root, "pipelines");
    ctx.cxl_modules = registry;
    let plan = config.compile(&ctx).expect("compile workspace plan");
    (plan, workspace)
}

fn run_once(plan: &CompiledPlan, csv: &str) -> (String, clinker_exec::executor::ExecutionReport) {
    let readers: SourceReaders = HashMap::from([(
        "orders".to_string(),
        single_file_reader("orders.csv", Box::new(Cursor::new(csv.as_bytes().to_vec()))),
    )]);
    let output = SharedBuffer::default();
    let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(output.clone()) as Box<dyn Write + Send>,
    )]);
    let report = PipelineExecutor::run_plan_with_readers_writers(
        plan,
        readers,
        writers,
        &PipelineRunParams::default(),
    )
    .expect("direct plan execution must succeed without workspace files");
    (output.as_string(), report)
}

#[test]
fn compiled_plan_executes_directly_after_source_workspace_is_deleted() {
    let (plan, workspace) = build_and_compile_workspace_plan();
    let workspace_path = workspace.path().to_path_buf();
    drop(workspace);
    assert!(
        !workspace_path.exists(),
        "fixture workspace must be deleted before execution"
    );

    let csv = "id,amount\n1,10\n2,25\n";
    let (out, report) = run_once(&plan, csv);
    assert_eq!(out, "id,amount,total\n1,10,20\n2,25,50\n");
    assert_eq!(report.counters.dlq_count, 0);
    assert_eq!(report.counters.records_written, 2);
    assert!(
        report
            .stages
            .iter()
            .all(|stage| stage.name != StageName::Compile),
        "direct CompiledPlan execution must not run a Compile stage: {:?}",
        report.stages
    );
}

#[test]
fn compiled_plan_supports_sequential_in_process_reuse() {
    let (plan, workspace) = build_and_compile_workspace_plan();
    drop(workspace);

    let csv = "id,amount\n3,7\n4,12\n5,100\n";
    let (out_1, report_1) = run_once(&plan, csv);
    let (out_2, report_2) = run_once(&plan, csv);

    assert_eq!(out_1, "id,amount,total\n3,7,14\n4,12,24\n5,100,200\n");
    assert_eq!(out_1, out_2);
    assert_eq!(
        report_1.counters.records_written,
        report_2.counters.records_written
    );
    assert_eq!(report_1.counters.dlq_count, report_2.counters.dlq_count);
    assert!(
        report_1
            .stages
            .iter()
            .all(|stage| stage.name != StageName::Compile)
    );
    assert!(
        report_2
            .stages
            .iter()
            .all(|stage| stage.name != StageName::Compile)
    );
}

#[test]
fn explain_plan_and_explain_plan_dag_use_stored_plan_without_recompiling() {
    let (plan, workspace) = build_and_compile_workspace_plan();
    drop(workspace);

    let explained =
        PipelineExecutor::explain_plan(&plan).expect("explain_plan must use stored plan");
    assert!(
        explained.contains("=== Execution Plan ==="),
        "expected execution plan header in explain output, got:\n{explained}"
    );
    assert!(
        explained.contains("doubled"),
        "expected transform node in explain output, got:\n{explained}"
    );

    let (dag, ()) =
        PipelineExecutor::explain_plan_dag(&plan).expect("explain_plan_dag must use stored plan");
    assert_eq!(dag.graph.node_count(), plan.dag().graph.node_count());
    assert_eq!(dag.graph.edge_count(), plan.dag().graph.edge_count());
}

#[test]
fn cancellation_during_read_does_not_survive_compiled_plan_reuse() {
    use clinker_exec::{pipeline::shutdown::ShutdownToken, progress::RunProgress};
    use std::io::Read;

    struct StopOnRead(ShutdownToken, Cursor<Vec<u8>>);
    impl Read for StopOnRead {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.1.read(buf)?;
            if n > 0 {
                self.0.request();
            }
            Ok(n)
        }
    }

    let plan = clinker_plan::config::parse_config(
        r#"
pipeline: { name: run_identity }
nodes:
  - type: source
    name: orders
    config: {name: orders, type: csv, path: orders.csv, schema: [{name: id, type: int}]}
  - type: transform
    name: stamp
    input: orders
    config:
      cxl: |
        emit run_id = $pipeline.execution_id
        emit batch = $pipeline.batch_id
  - type: sink
    name: out
    input: stamp
    config: {name: out, type: csv, path: out.csv}
"#,
    )
    .unwrap()
    .compile(&CompileContext::default())
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let run = |name: &str, csv: &str, interrupt: bool| {
        let stop = ShutdownToken::detached();
        let progress = RunProgress::new();
        let input = Cursor::new(csv.as_bytes().to_vec());
        let reader: Box<dyn Read + Send> = if interrupt {
            Box::new(StopOnRead(stop.clone(), input))
        } else {
            Box::new(input)
        };
        let readers = HashMap::from([("orders".into(), single_file_reader("orders.csv", reader))]);
        let output = SharedBuffer::default();
        let writers = HashMap::from([(
            "out".to_owned(),
            Box::new(output.clone()) as Box<dyn Write + Send>,
        )]);
        let params = PipelineRunParams {
            execution_id: name.to_owned(),
            batch_id: format!("batch-{name}"),
            shutdown_token: Some(stop.clone()),
            progress: Some(progress.clone()),
            spill_root_dir: Some(root.path().to_owned()),
            ..Default::default()
        };
        let report =
            PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
                .unwrap();
        assert_eq!(stop.is_requested(), interrupt);
        assert_eq!(report.interrupted, interrupt);
        assert!(
            report
                .stages
                .iter()
                .all(|stage| stage.name != StageName::Compile)
        );
        assert!(root.path().read_dir().unwrap().next().is_none());
        (output.as_string(), report, progress)
    };

    let (out, first, previous) = run("first", "id\n1\n2\n", false);
    assert_eq!(
        out,
        "id,run_id,batch\n1,first,batch-first\n2,first,batch-first\n"
    );
    assert_eq!(first.counters.records_written, 2);
    let snapshot = previous.sample();
    assert_eq!(snapshot.records_read, 2);
    let (aborted, _, stopped) = run("cancelled", "id\n3\n4\n", true);
    assert!(aborted.is_empty());
    let cancelled = stopped.sample();
    let (out, last, current) = run("fresh", "id\n9\n", false);
    assert_eq!(out, "id,run_id,batch\n9,fresh,batch-fresh\n");
    assert_eq!(last.counters.records_written, 1);
    assert_eq!(last.per_source_record_counts["orders"], 1);
    assert_eq!(current.sample().records_read, 1);
    assert_eq!(previous.sample(), snapshot);
    assert_eq!(stopped.sample(), cancelled);
}
