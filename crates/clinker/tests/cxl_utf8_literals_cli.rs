use std::fs;
use std::process::Command;

#[test]
fn cli_emit_non_ascii_cxl_string_literals_writes_exact_utf8_bytes_to_csv() {
    let dir = tempfile::tempdir().expect("temp dir");
    fs::write(dir.path().join("input.csv"), "id\n1\n").expect("write input csv");
    fs::write(
        dir.path().join("pipeline.yaml"),
        r#"pipeline:
  name: cxl_utf8_literals
nodes:
  - type: source
    name: input
    config:
      name: input
      type: csv
      path: input.csv
      schema:
        - { name: id, type: int }
  - type: transform
    name: transform
    input: input
    config:
      cxl: |
        emit city = "Zürich"
        emit country = '日本'
        emit currency = "€"
        emit badge = "🎉"
        emit mixed = "Zürich\t\"日本\" € 🎉\\"
        emit unknown_esc = "\é"
  - type: sink
    name: output
    input: transform
    config:
      name: output
      type: csv
      path: output.csv
"#,
    )
    .expect("write pipeline");

    let output = Command::new(env!("CARGO_BIN_EXE_clinker"))
        .current_dir(dir.path())
        .args(["run", "pipeline.yaml"])
        .output()
        .expect("run clinker");

    assert!(
        output.status.success(),
        "clinker run failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let actual = fs::read(dir.path().join("output.csv")).expect("read output csv");
    let expected = concat!(
        "id,city,country,currency,badge,mixed,unknown_esc\n",
        "1,Zürich,日本,€,🎉,\"Zürich\t\"\"日本\"\" € 🎉\\\",\\é\n",
    )
    .as_bytes();
    assert_eq!(actual, expected);
}
