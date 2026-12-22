```rust
use clinker_exec::preview::*;
use std::{num::{NonZeroU64 as N, NonZeroUsize}, time::Duration};
# fn main() -> Result<(), Error> {
let private = tempfile::tempdir().unwrap();
let count = |n| N::new(n).unwrap();
let budget = Budget {
    limits: Limits { sources: N::MIN, scan: count(10), rows: count(32), bytes: count(65536) },
    memory: count(65536), spill: count(65536), atoms: NonZeroUsize::new(128).unwrap(),
    lifetime: Duration::from_secs(60),
};
let host = Preview::negotiate(VERSIONS, budget, private.path(), Cancel::default())?;
let yaml = r#"
pipeline: { name: demo }
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{name: n, type: int}] }
  - type: transform
    name: total
    input: orders
    config: { cxl: 'emit n = n + 1' }
  - type: sink
    name: out
    input: total
    config: { name: out, type: csv, path: out.csv }
"#;
let context = CompileContext::new(private.path());
let compile = |text: &str| host.compile(&parse_config(text).unwrap(), &context, Default::default());
let original = compile(yaml)?;
let changed = compile(&yaml.replace("n + 1", "n + 2"))?;
let address = |name| AuthoredNodeAddress::new(&[], name);
let target = Selector { address: address("total"), port: None };
let source = address("orders");
let first = host.select(&original, source.clone(), target.clone(), Phase::After)?;
let second = host.select(&changed, source.clone(), target, Phase::After)?;
let mut row = first.empty_row()?;
row.set("n", Value::Integer(2));
// Example identities only. Derive these from current host authorization.
let access = Access {
    scope: Scope { user: [1;32], workspace: [2;32], session: [3;32] },
    revision: [4;32], cancel: &Cancel::default(),
};
let mut read = [0; 4096];
let mut slot = [0; 4096];
let input = Snapshot { source: &source, revision: access.revision, rows: &[row], completion: Ok(()) };
let mut base = first.capture(&access, input, &mut slot)?;
let mut edited = first.replay(&mut base, &access, &second, &mut read, &mut slot)?;
let display = Display {
    terminal: 0, grants: &[Grant { terminal: 0, field: "n" }], limit: N::MIN,
};
let page = second.inspect(&mut edited, &access, display, &mut read, &mut slot)?;
assert_eq!(page.events, 1);
assert!(std::str::from_utf8(page.json).unwrap().contains(r#""value":"4""#));
edited.release();
base.release();
# Ok(())
# }
```
