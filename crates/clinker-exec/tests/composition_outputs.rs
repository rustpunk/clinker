//! A composition hands on what its output step made, whatever else reads that
//! step and wherever its rows wait: the same rows, byte for byte, as the steps
//! written in the pipeline, in memory and from disk.

#![cfg(feature = "test-utils")]

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{
    ExecutionReport, MemoryTestOverrides, PipelineExecutor, PipelineRunParams, SourceReaders,
    single_file_reader,
};
use clinker_plan::config::{CompileContext, PipelineConfig};
use clinker_plan::error::PipelineError;
use std::collections::HashMap;
use std::io::{Cursor, Write};
use std::path::PathBuf;

const ROWS: usize = 3_000;

/// A run: what its Sinks wrote, by name.
type Written = Vec<(String, String)>;

/// A pipeline over the Sources `rows` (id, g, x) and `limits` (low, high).
struct Case<'a> {
    /// The steps behind the Sources and the Sinks, by name with their input.
    nodes: &'a str,
    sinks: &'a [(&'a str, &'a str)],
    compositions: &'a [(&'a str, &'a str)],
    error_handling: &'a str,
    row_key: &'a str,
}

impl Case<'_> {
    fn yaml(&self, limit: &str) -> String {
        let mut yaml = format!(
            "pipeline: {{ name: outputs, memory: {{ limit: {limit}, backpressure: spill }} }}\n\
             {}nodes:\n\
             - type: source\n  name: rows\n  config:\n    name: rows\n    type: csv\n    \
             path: rows.csv\n{}    schema:\n      - {{ name: id, type: int }}\n      \
             - {{ name: g, type: string }}\n      - {{ name: x, type: int }}\n",
            self.error_handling, self.row_key
        );
        if self.nodes.contains("limits") {
            yaml += "- type: source\n  name: limits\n  config:\n    name: limits\n    \
                     type: csv\n    path: limits.csv\n    schema:\n      \
                     - { name: low, type: int }\n      - { name: high, type: int }\n";
        }
        yaml += self.nodes;
        for (name, input) in self.sinks {
            yaml += &format!(
                "- {{ type: sink, name: {name}, input: {input}, config: {{ name: {name}, \
                 type: csv, path: {name}.csv }} }}\n"
            );
        }
        yaml
    }

    fn run(&self, limit: &str, capacity: Option<u64>) -> (ExecutionReport, Written) {
        let (ended, written) = self.try_run(limit, capacity);
        let report = ended.unwrap_or_else(|e| panic!("{}\n{e}", self.yaml(limit)));
        (report, written)
    }

    fn try_run(
        &self,
        limit: &str,
        capacity: Option<u64>,
    ) -> (Result<ExecutionReport, PipelineError>, Written) {
        let workspace = tempfile::tempdir().expect("a workspace");
        for (file, body) in self.compositions {
            std::fs::write(workspace.path().join(file), body).expect("write a composition");
        }
        let yaml = self.yaml(limit);
        let config: PipelineConfig =
            clinker_plan::yaml::from_str(&yaml).unwrap_or_else(|e| panic!("{yaml}\n{e}"));
        let plan = config
            .compile(&CompileContext::with_pipeline_dir(
                workspace.path().to_path_buf(),
                PathBuf::new(),
            ))
            .unwrap_or_else(|e| panic!("{yaml}\n{e:?}"));
        let mut rows = String::from("id,g,x\n");
        for row in 0..ROWS {
            rows += &format!("{row},g{},{}\n", row % 50, row % 7);
        }
        let mut limits = String::from("low,high\n");
        for row in 0..ROWS / 3 {
            limits += &format!("{},{}\n", row * 3, row * 3 + 9);
        }
        let mut readers = SourceReaders::new();
        for (name, body) in [("rows", rows), ("limits", limits)] {
            if name == "rows" || self.nodes.contains(name) {
                readers.insert(
                    name.to_string(),
                    single_file_reader(
                        format!("{name}.csv"),
                        Box::new(Cursor::new(body.into_bytes())),
                    ),
                );
            }
        }
        let buffers: Vec<(String, SharedBuffer)> = self
            .sinks
            .iter()
            .map(|(name, _)| (name.to_string(), SharedBuffer::new()))
            .collect();
        let writers: HashMap<String, Box<dyn Write + Send>> = buffers
            .iter()
            .map(|(name, buffer)| (name.clone(), Box::new(buffer.clone()) as _))
            .collect();
        let params = PipelineRunParams {
            execution_id: "composition-outputs".to_string(),
            batch_id: "batch-0".to_string(),
            memory_test: capacity.map_or_else(MemoryTestOverrides::default, |bytes| {
                MemoryTestOverrides::default()
                    .with_ledger_capacity(bytes)
                    .with_no_process_memory()
            }),
            ..Default::default()
        };
        let ended =
            PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params);
        let written = buffers
            .into_iter()
            .map(|(name, buffer)| (name, buffer.as_string()))
            .collect();
        (ended, written)
    }
}

const PLAIN: Case<'static> = Case {
    nodes: "",
    sinks: &[],
    compositions: &[],
    error_handling: "",
    row_key: "",
};

/// The rows of `within`: each row of `rows` with every range it falls into.
const WITHIN: &str = r#"- type: combine
  name: within
  input: { r: rows, l: limits }
  config:
    where: "r.id >= l.low and r.id < l.high"
    match: all
    on_miss: skip
    cxl: "emit id = r.id\nemit low = l.low"
    propagate_ck: driver
"#;

/// An inequality join sorts its rows and leaves them on disk when they do not
/// fit. As the last step of a composition it has no reader in there but the
/// call.
#[test]
fn an_inequality_join_at_the_end_hands_on_the_rows_it_left_on_disk() {
    let ranges = format!(
        "_compose:\n  name: ranges\n  inputs:\n    rows: {{ schema: [{{ name: id, type: int }}] }}\n    \
         limits: {{ schema: [{{ name: low, type: int }}, {{ name: high, type: int }}] }}\n  \
         outputs: {{ out: within }}\n  config_schema: {{}}\nnodes:\n{WITHIN}"
    );
    let inline = Case {
        nodes: WITHIN,
        sinks: &[("out", "within")],
        ..PLAIN
    };
    let call = "- { type: composition, name: ranges, input: rows, use: ./ranges.comp.yaml, \
                inputs: { rows: rows, limits: limits } }\n";
    let composed = Case {
        nodes: call,
        sinks: &[("out", "ranges")],
        compositions: &[("ranges.comp.yaml", &ranges)],
        ..PLAIN
    };
    let (_, wanted) = inline.run("512M", None);
    assert_eq!(
        wanted[0].1.lines().count(),
        8_992,
        "a header and 8,991 rows"
    );
    for limit in ["512M", "3M"] {
        for _ in 0..3 {
            let (report, written) = composed.run(limit, None);
            assert!(written == wanted, "{limit}: the call writes other rows");
            let on_disk = report.per_stage_spill_bytes_written.get("within");
            assert_eq!(on_disk.is_some_and(|&bytes| bytes > 0), limit == "3M");
        }
    }
}

/// The same join in a pipeline that settles whole correlation groups at its
/// end. The second join works on what the Aggregate has by then, so the rows
/// of the first are set aside for it and nothing reads them before.
#[test]
fn rows_of_an_inequality_join_wait_for_the_commit_when_only_it_reads_them() {
    let nodes = format!(
        "{WITHIN}- type: aggregate\n  name: sums\n  input: rows\n  config:\n    \
         group_by: [g]\n    cxl: |\n      emit g = g\n      emit most = max(id)\n\
         - type: combine\n  name: joined\n  input: {{ s: sums, w: within }}\n  config:\n    \
         where: \"s.most == w.id\"\n    match: all\n    on_miss: skip\n    drive: s\n    \
         propagate_ck: driver\n    cxl: |\n      emit g = s.g\n      emit most = s.most\n      emit low = w.low\n"
    );
    let case = Case {
        nodes: &nodes,
        sinks: &[("out", "joined")],
        error_handling: "error_handling: { strategy: continue }\n",
        row_key: "    correlation_key: id\n",
        ..PLAIN
    };
    let (_, wanted) = case.run("512M", None);
    assert_eq!(wanted[0].1.lines().count(), 151, "three ranges a group");
    for _ in 0..3 {
        let (report, written) = case.run("512M", Some(5_000_000));
        assert!(written == wanted, "other rows from disk");
        let on_disk = report.per_stage_spill_bytes_written.get("within");
        assert!(on_disk.is_some_and(|&bytes| bytes > 0));
    }
}
