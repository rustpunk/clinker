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
    /// More of every Sink's `config`.
    sink_config: &'a str,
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
                 type: csv, path: {name}.csv{} }} }}\n",
                self.sink_config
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
    sink_config: "",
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

/// A composition with one input port, `rows`, and one output, `output`.
fn body(output: &str, nodes: &str) -> String {
    format!(
        "_compose:\n  name: part\n  inputs:\n    rows:\n      schema:\n        \
         - {{ name: id, type: int }}\n        - {{ name: g, type: string }}\n        \
         - {{ name: x, type: int }}\n  outputs: {{ out: {output} }}\n  config_schema: {{}}\n\
         nodes:\n{nodes}"
    )
}

const CALL: &str = "- { type: composition, name: call, input: rows, use: ./part.comp.yaml, \
                    inputs: { rows: rows } }\n";
const INNER: &str = "- { type: composition, name: inner, input: rows, use: ./inner.comp.yaml, \
                     inputs: { rows: rows } }\n";

fn sorted(written: &Written) -> Vec<&str> {
    let mut lines: Vec<&str> = written[0].1.lines().collect();
    lines.sort_unstable();
    lines
}

/// Check that a call of the composition of `nodes` with the output `output`
/// writes what `nodes` write in the pipeline, also from inside another
/// composition, in memory and from disk. `settled` pipelines settle whole
/// correlation groups at their end, and then the order of the groups may be
/// another one inside a composition, though it is the same in every run.
fn check(output: &str, nodes: &str, settled: bool) {
    check_behind(output, nodes, "", settled);
}

/// The same with the steps `behind` between the call and the Sink. The first of
/// them reads `OUTPUT` and the last one is named `last`.
fn check_behind(output: &str, nodes: &str, behind: &str, settled: bool) {
    let part = body(output, nodes);
    let outer = body("inner", INNER);
    let made = output.split('.').next().expect("a step");
    let (from, composed_from) = if behind.is_empty() {
        (output, "call")
    } else {
        ("last", "last")
    };
    let steps = format!("{nodes}{}", behind.replace("OUTPUT", output));
    let composed_steps = format!("{CALL}{}", behind.replace("OUTPUT", "call"));
    let strategies: &[&str] = if settled {
        &[
            "error_handling: { strategy: continue }\n",
            "error_handling: { strategy: fail_fast }\n",
        ]
    } else {
        &[""]
    };
    // A join at the commit also stops when the whole test process is over the
    // limit, so these runs get little room for rows rather than a low limit.
    let budgets = if settled {
        [("512M", None), ("512M", Some(2_400_000))]
    } else {
        [("512M", None), ("3M", None)]
    };
    for error_handling in strategies {
        let row_key = if settled {
            "    correlation_key: id\n"
        } else {
            ""
        };
        let sinks = [("out", from)];
        let inline = Case {
            nodes: &steps,
            sinks: &sinks,
            error_handling,
            row_key,
            ..PLAIN
        };
        let (_, wanted) = inline.run("512M", None);
        assert!(wanted[0].1.lines().count() > 20, "{output}: enough rows");
        for compositions in [
            &[("part.comp.yaml", part.as_str())][..],
            &[("part.comp.yaml", &outer), ("inner.comp.yaml", &part)],
        ] {
            let depth = compositions.len();
            let sinks = [("out", composed_from)];
            let composed = Case {
                nodes: &composed_steps,
                sinks: &sinks,
                compositions,
                error_handling,
                row_key,
                ..PLAIN
            };
            let mut first = None;
            for (limit, capacity) in budgets {
                for _ in 0..3 {
                    let (report, written) = composed.run(limit, capacity);
                    let case = format!(
                        "{output}, {error_handling:?}, {limit}, {capacity:?}, depth {depth}"
                    );
                    let spilled = &report.per_stage_spill_bytes_written;
                    let on_disk = if settled {
                        assert!(
                            sorted(&written) == sorted(&wanted),
                            "{case}: other rows\n{}\ninstead of\n{}",
                            written[0].1,
                            wanted[0].1
                        );
                        let first = first.get_or_insert_with(|| written.clone());
                        assert!(&written == first, "{case}: another order");
                        spilled.values().any(|&bytes| bytes > 0)
                    } else {
                        assert!(written == wanted, "{case}");
                        spilled.get(made).is_some_and(|&bytes| bytes > 0)
                    };
                    let small = budgets[1] == (limit, capacity);
                    assert_eq!(on_disk, small, "{case}: {spilled:?}");
                }
            }
        }
    }
}

const KEPT: &str =
    "- { type: transform, name: kept, input: rows, config: { cxl: 'emit y = x + 1' } }\n";
const ALSO: &str =
    "- { type: transform, name: also, input: kept, config: { cxl: 'emit z = y + 1' } }\n";

/// The call reads its output beside the steps that read it inside.
#[test]
fn an_output_may_be_read_inside_the_composition_too() {
    let again =
        "- { type: transform, name: again, input: kept, config: { cxl: 'emit y = y + 1' } }\n";
    let both = "- { type: merge, name: both, inputs: [kept, again] }\n";
    check("kept", &format!("{KEPT}{ALSO}"), false);
    check("kept", &format!("{KEPT}{again}{both}"), false);
}

const SUMS: &str = "- type: aggregate\n  name: sums\n  input: rows\n  config:\n    group_by: [g]\n    \
                    cxl: |\n      emit g = g\n      emit most = max(id)\n";

/// The commit runs the steps behind such an Aggregate again, and collects the
/// output itself.
#[test]
fn an_output_made_at_the_commit_may_be_read_inside_the_composition_too() {
    let kept = "- type: transform\n  name: kept\n  input: sums\n  config:\n    cxl: |\n      \
                emit g = g\n      emit most = most\n      emit y = most + 1\n";
    check("kept", &format!("{SUMS}{kept}{ALSO}"), true);
}

const CULL: &str = "- type: cull\n  name: keep\n  input: rows\n  config:\n    \
                    partition_by: [g]\n    removed_to: gone\n    rules:\n      \
                    - { name: r, drop_group_when: 'min(id) < 25' }\n";

/// Either port of a Cull may be the output, alone and beside a reader of it or
/// of the other one.
#[test]
fn either_port_of_a_cull_may_be_the_output() {
    for output in ["keep", "keep.main", "keep.gone"] {
        check(output, CULL, false);
        for read in ["keep", "keep.gone"] {
            let also = format!(
                "- {{ type: transform, name: also, input: {read}, \
                 config: {{ cxl: 'emit z = x + 1' }} }}\n"
            );
            check(output, &format!("{CULL}{also}"), false);
        }
    }
}

/// The same where correlation groups are settled at the end.
#[test]
fn either_port_of_a_cull_may_be_the_output_of_settled_groups() {
    for output in ["keep", "keep.gone"] {
        check(output, CULL, true);
    }
}

/// The groups of `sums` with an id from 2,975 on.
const LATE: &str = "- type: cull\n  name: keep\n  input: sums\n  config:\n    \
                    partition_by: [g]\n    removed_to: gone\n    rules:\n      \
                    - { name: r, drop_group_when: 'max(most) < 2975' }\n";

const LAST: &str =
    "- { type: transform, name: last, input: keep, config: { cxl: 'emit name = g' } }\n";

/// The commit gives a step only the columns that something reads. A step that
/// chooses its rows by a column nothing else reads must choose the same ones.
#[test]
fn steps_that_choose_rows_at_the_commit_get_the_columns_they_choose_by() {
    let route = "- { type: route, name: keep, input: sums, config: { mode: exclusive, \
                 conditions: { late: 'most >= 2975' }, default: early } }\n";
    let reshape = "- type: reshape\n  name: keep\n  input: sums\n  config:\n    \
                   partition_by: [g]\n    order_by: [{ field: g }]\n    rules:\n      \
                   - { name: r, when: 'most >= 2975', mutate: { set: { least: '0' } } }\n";
    let combine = "- { type: transform, name: ids, input: rows, config: { cxl: 'emit k = id' } }\n\
                   - type: combine\n  name: keep\n  input: { s: sums, w: ids }\n  config:\n    \
                   where: 's.most == w.k'\n    match: first\n    on_miss: skip\n    drive: s\n    \
                   propagate_ck: driver\n    cxl: \"emit g = s.g\"\n";
    let window = "- type: transform\n  name: keep\n  input: sums\n  config:\n    \
                  analytic_window: { group_by: [g], sort_by: [{ field: most }] }\n    \
                  cxl: 'emit sum = $window.sum(most)'\n";
    for step in [LATE, route, window, combine] {
        let last = if step == route {
            LAST.replace("input: keep", "input: keep.late")
        } else {
            LAST.to_string()
        };
        check("last", &format!("{SUMS}{step}{last}"), true);
    }
    let least = format!("{SUMS}      emit least = min(id)\n");
    let last = LAST.replace("name = g", "name = least");
    check("last", &format!("{least}{reshape}{last}"), true);
    let also = "- { type: transform, name: also, input: last, config: { cxl: 'emit z = 1' } }\n";
    check("last", &format!("{SUMS}{LATE}{LAST}{also}"), true);
}

/// The same without a composition, where the Sink leaves out the column the step
/// chooses by: there is no other run to compare with, so the rows are spelled
/// out. Group `gN` has the ids N to 2,950 + N.
#[test]
fn steps_in_the_pipeline_choose_rows_by_a_column_the_sink_leaves_out() {
    let sums = format!("{SUMS}      emit least = min(id)\n");
    let reshape = "- type: reshape\n  name: keep\n  input: sums\n  config:\n    \
                   partition_by: [g]\n    order_by: [{ field: g }]\n    rules:\n      \
                   - { name: r, when: 'most >= 2975', mutate: { set: { least: '0' } } }\n";
    let late: Vec<String> = (25..50).map(|group| format!("g{group}")).collect();
    let least: Vec<String> = (0..50)
        .map(|group| if group < 25 { group } else { 0 }.to_string())
        .collect();
    for (step, read, mut expected) in [(LATE, "g", late), (reshape, "least", least)] {
        expected.push("q".to_string());
        expected.sort();
        let last = format!(
            "- {{ type: transform, name: last, input: keep, config: {{ cxl: 'emit q = {read}' }} }}\n"
        );
        for strategy in ["continue", "fail_fast"] {
            let (_, written) = Case {
                nodes: &format!("{sums}{step}{last}"),
                sinks: &[("out", "last")],
                sink_config: ", include_unmapped: false, mapping: [q]",
                error_handling: &format!("error_handling: {{ strategy: {strategy} }}\n"),
                row_key: "    correlation_key: id\n",
                ..PLAIN
            }
            .run("512M", None);
            assert_eq!(sorted(&written), expected, "{step} under {strategy}");
        }
    }
}

/// The same when such a step comes behind the call.
#[test]
fn steps_behind_a_call_get_the_columns_they_choose_by() {
    let named = "- type: transform\n  name: named\n  input: sums\n  config:\n    cxl: |\n      \
                 emit g = g\n      emit most = most\n";
    let keep = LATE.replace("input: sums", "input: OUTPUT");
    check_behind("sums", SUMS, &format!("{keep}{LAST}"), true);
    check_behind(
        "named",
        &format!("{SUMS}{named}"),
        &format!("{keep}{LAST}"),
        true,
    );
}

/// The output of a call may be the Cull that chooses its rows at the commit.
#[test]
fn either_port_of_a_cull_at_the_commit_may_be_the_output() {
    check("keep", &format!("{SUMS}{LATE}"), true);
    let early = LATE.replace("< 2975", ">= 2975");
    check("keep.gone", &format!("{SUMS}{early}"), true);
}

/// A Cull has two ports. An output that names another one stops the run rather
/// than handing on the rows of one of them.
#[test]
fn a_cull_port_that_does_not_exist_is_no_output() {
    let part = body("keep.other", CULL);
    let composed = Case {
        nodes: CALL,
        sinks: &[("out", "call")],
        compositions: &[("part.comp.yaml", &part)],
        ..PLAIN
    };
    let (ended, _) = composed.try_run("512M", None);
    let error = ended.expect_err("no such port").to_string();
    assert!(
        error.contains("'keep'") && error.contains("other"),
        "{error}"
    );
}
