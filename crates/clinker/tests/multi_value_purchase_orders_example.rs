//! End-to-end execution coverage for `examples/pipelines/multi_value_purchase_orders.yaml`.
//!
//! `PO-1003` omits `<LineItem>`, `<Tag>`, and `<cost_centres>` to demonstrate
//! `keep_empty: true`. Beyond `--explain`, running the example with its fixture
//! verifies both the full run (including `PO-1003` emitted with nulls) and the
//! `--dry-run -n 2` preview path.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

fn clinker_bin() -> &'static str {
    env!("CARGO_BIN_EXE_clinker")
}

fn examples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/pipelines")
        .canonicalize()
        .expect("examples/pipelines directory must exist")
}

fn stage_example() -> tempfile::TempDir {
    let source_dir = examples_dir();
    let temp = tempfile::tempdir().expect("create temp dir for example run");
    std::fs::create_dir_all(temp.path().join("data")).expect("create data dir");
    std::fs::create_dir_all(temp.path().join("output")).expect("create output dir");
    std::fs::copy(
        source_dir.join("multi_value_purchase_orders.yaml"),
        temp.path().join("multi_value_purchase_orders.yaml"),
    )
    .expect("copy pipeline yaml");
    std::fs::copy(
        source_dir.join("data/purchase_orders.xml"),
        temp.path().join("data/purchase_orders.xml"),
    )
    .expect("copy purchase_orders.xml fixture");
    temp
}

#[test]
fn multi_value_purchase_orders_runs_end_to_end_and_keeps_po_1003() {
    let temp = stage_example();
    let output = Command::new(clinker_bin())
        .args(["run", "multi_value_purchase_orders.yaml"])
        .current_dir(temp.path())
        .output()
        .expect("spawn clinker run");

    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let out_path = temp.path().join("output/purchase_order_lines.json");
    let raw = std::fs::read_to_string(&out_path).expect("read output json");
    let records: Vec<Value> = serde_json::from_str(&raw).expect("parse output json array");

    assert_eq!(
        records.len(),
        4,
        "expected 2 lines for PO-1001, 1 for PO-1002, and 1 empty order row for PO-1003: {records:#?}"
    );

    let po_1003 = records
        .iter()
        .find(|row| row["order_id"] == "PO-1003")
        .expect("PO-1003 must reach output when keep_empty defaults to true");
    assert_eq!(po_1003["customer"], "Harborline Ltd");
    for field in [
        "tags",
        "cost_centres",
        "line_no",
        "sku",
        "qty",
        "unit_price",
        "line_total",
    ] {
        assert!(
            po_1003[field].is_null(),
            "expected PO-1003.{field} to be null, got {:?}",
            po_1003[field]
        );
    }
}

#[test]
fn multi_value_purchase_orders_dry_run_n2_emits_first_two_records() {
    let temp = stage_example();
    let output = Command::new(clinker_bin())
        .args([
            "run",
            "multi_value_purchase_orders.yaml",
            "--dry-run",
            "-n",
            "2",
        ])
        .current_dir(temp.path())
        .output()
        .expect("spawn clinker run --dry-run -n 2");

    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    let records: Vec<Value> = serde_json::from_str(&stdout).expect("parse dry-run json array");
    assert_eq!(
        records.len(),
        2,
        "expected first 2 records from --dry-run -n 2: {records:#?}"
    );
    assert_eq!(records[0]["order_id"], "PO-1001");
    assert_eq!(records[0]["line_no"], 1);
    assert_eq!(records[0]["sku"], "WID-100");
    assert_eq!(records[1]["order_id"], "PO-1001");
    assert_eq!(records[1]["line_no"], 2);
    assert_eq!(records[1]["sku"], "GAD-220");
}
