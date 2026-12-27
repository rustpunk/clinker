//! `distinct` in a Combine's `cxl:` is refused at compile time.
//!
//! No join strategy can apply it: the body runs once per matched pair, and
//! the program would abort at the first match.

use crate::config::{CompileContext, parse_config};

fn compile(body: &str, after: &str, sink_input: &str) -> Result<(), Vec<(String, String, String)>> {
    let yaml = format!(
        r#"
pipeline: {{ name: joined }}
nodes:
- type: source
  name: l
  config: {{ name: l, type: csv, path: l.csv, schema: [{{ name: g, type: string }}, {{ name: x, type: int }}] }}
- type: source
  name: r
  config: {{ name: r, type: csv, path: r.csv, schema: [{{ name: g, type: string }}, {{ name: x, type: int }}] }}
- type: combine
  name: j
  input: {{ l: l, r: r }}
  config:
    where: "l.g == r.g"
    match: all
    propagate_ck: driver
    cxl: |
      emit g = l.g
      {body}
{after}
- {{ type: sink, name: o, input: {sink_input}, config: {{ name: o, type: csv, path: o.csv }} }}
"#
    );
    parse_config(&yaml)
        .expect("parse")
        .compile(&CompileContext::default())
        .map(|_| ())
        .map_err(|errors| {
            errors
                .into_iter()
                .map(|error| (error.code, error.message, error.help.unwrap_or_default()))
                .collect()
        })
}

#[test]
fn distinct_in_a_combine_is_refused_with_the_transform_to_add() {
    for statement in ["distinct", "distinct by g"] {
        let errors = compile(statement, "", "j").expect_err("refused");
        assert_eq!(errors.len(), 1, "{errors:?}");
        let (code, message, help) = &errors[0];
        assert_eq!(code, "E200");
        assert!(
            message.starts_with(&format!("combine \"j\" uses `{statement}` in its `cxl:`")),
            "{message}"
        );
        let fix = format!("config: {{ cxl: \"{statement}\" }}");
        assert!(help.contains(&fix), "{help}");

        // The Transform the message asks for compiles.
        let after = format!("- {{ type: transform, name: once, input: j, {fix} }}");
        compile("", &after, "once").expect("the corrected pipeline compiles");
    }
}
