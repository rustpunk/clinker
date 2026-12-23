use crate::preview::*;
use std::{
    cell::Cell,
    num::{NonZeroU64 as N, NonZeroUsize},
    time::Duration,
};

// Count real evaluator entries on this synchronous walk only.
thread_local! {
    static CALLS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

pub(super) fn record(target: bool) {
    let (prior, selected) = CALLS.get();
    CALLS.set(if target {
        (prior, selected + 1)
    } else {
        (prior + 1, selected)
    });
}

#[test]
fn edits_use_the_retained_boundary_without_dispatching_ancestors() -> Result<(), Error> {
    let root = tempfile::tempdir().unwrap();
    let count = |n| N::new(n).unwrap();
    let budget = Budget {
        limits: Limits {
            sources: N::MIN,
            scan: count(10),
            rows: count(32),
            bytes: count(65536),
        },
        memory: count(65536),
        spill: count(65536),
        atoms: NonZeroUsize::new(128).unwrap(),
        lifetime: Duration::from_secs(60),
    };
    let host = Preview::negotiate(VERSIONS, budget, root.path(), Cancel::default())?;
    let yaml = r#"
pipeline: { name: preview }
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{name: n, type: int}] }
  - type: transform
    name: prepare
    input: orders
    config: { cxl: 'emit n = n + 10' }
  - type: transform
    name: total
    input: prepare
    config: { cxl: 'emit n = n * 2' }
  - type: sink
    name: out
    input: total
    config: { name: out, type: csv, path: out.csv }
"#;
    let context = CompileContext::new(root.path());
    let compile =
        |text: &str| host.compile(&parse_config(text).unwrap(), &context, Default::default());
    let original = compile(yaml)?;
    let changed = compile(&yaml.replace("n * 2", "n * 3"))?;
    let downstream = compile(&yaml.replace("name: out", "name: report"))?;
    let upstream = compile(&yaml.replace("n + 10", "n + 20"))?;
    let address = |name| AuthoredNodeAddress::new(&[], name);
    let select = |name| Selector {
        address: address(name),
        port: None,
    };
    let source = address("orders");
    let first = host.select(&original, source.clone(), select("total"), Phase::After)?;
    let second = host.select(&changed, source.clone(), select("total"), Phase::After)?;
    let unchanged = host.select(&downstream, source.clone(), select("total"), Phase::After)?;
    let child_only = host.select(&changed, source.clone(), select("prepare"), Phase::After)?;
    let stale = host.select(&upstream, source.clone(), select("total"), Phase::After)?;
    let earlier = host.select(&original, source.clone(), select("prepare"), Phase::After)?;
    let revised = host.select(&upstream, source.clone(), select("prepare"), Phase::After)?;
    let mut row = first.empty_row()?;
    row.set("n", Value::Integer(2));
    let access = Access {
        scope: Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        },
        revision: [4; 32],
        cancel: &Cancel::default(),
    };
    let mut read = [0; 4096];
    let mut slot = [0; 4096];
    let rows = [row];
    let input = || Snapshot {
        source: &source,
        revision: access.revision,
        rows: &rows,
        completion: Ok(()),
    };
    let mut prior = earlier.capture(&access, input(), &mut slot)?;
    CALLS.take();
    let mut base = first.capture(&access, input(), &mut slot)?;
    assert_eq!(CALLS.take(), (1, 1));
    // An unchanged target is only admissible on the comparison path.
    assert!(matches!(
        first.replay(&mut base, &access, &unchanged, &mut read, &mut slot),
        Err(Error::Incompatible)
    ));
    assert!(matches!(
        first.compare(&mut base, &access, &stale, &mut read, &mut slot),
        Err(Error::Incompatible)
    ));
    assert_eq!(CALLS.take(), (0, 0));
    let mut comparison = first.compare(&mut base, &access, &unchanged, &mut read, &mut slot)?;
    assert_eq!(CALLS.take(), (0, 2));
    let page = unchanged.inspect(
        &mut comparison,
        &access,
        Display {
            terminal: 0,
            grants: &[Grant {
                terminal: 0,
                field: "n",
            }],
            limit: N::MIN,
        },
        &mut read,
        &mut slot,
    )?;
    assert!(
        std::str::from_utf8(page.json)
            .unwrap()
            .contains(r#""value":"24""#)
    );
    comparison.release();
    let mut result = earlier.compare(&mut prior, &access, &child_only, &mut read, &mut slot)?;
    assert_eq!(CALLS.take(), (0, 2));
    result.release();
    let wrong_revision = Access {
        revision: [9; 32],
        ..access
    };
    assert!(
        first
            .compare(&mut base, &wrong_revision, &unchanged, &mut read, &mut slot)
            .is_err()
    );
    assert_eq!(CALLS.take(), (0, 0));
    assert_eq!(read, [0; 4096]);
    assert_eq!(slot, [0; 4096]);
    for _ in 0..2 {
        let mut edited = first.replay(&mut base, &access, &second, &mut read, &mut slot)?;
        assert_eq!(CALLS.take(), (0, 2));
        let display = Display {
            terminal: 0,
            grants: &[Grant {
                terminal: 0,
                field: "n",
            }],
            limit: N::MIN,
        };
        let page = second.inspect(&mut edited, &access, display, &mut read, &mut slot)?;
        assert!(
            std::str::from_utf8(page.json)
                .unwrap()
                .contains(r#""value":"36""#)
        );
    }
    assert!(matches!(
        first.replay(&mut base, &access, &stale, &mut read, &mut slot),
        Err(Error::Incompatible)
    ));
    assert_eq!(CALLS.take(), (0, 0));
    earlier.replay(&mut prior, &access, &revised, &mut read, &mut slot)?;
    assert_eq!(CALLS.take(), (0, 2));
    first.verify(&mut base, &access, &mut read, &mut slot)?;
    assert_eq!(CALLS.take(), (1, 1));
    Ok(())
}
