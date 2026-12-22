#![cfg(feature = "debugger")]

use clinker_exec::preview::*;
use std::{
    num::{NonZeroU64 as N, NonZeroUsize},
    path::Path,
    time::Duration,
};

const YAML: &str = r#"
pipeline: {name: demo}
nodes:
  - type: source
    name: orders
    config: {name: orders, type: csv, path: missing.csv, schema: [{name: n, type: int}]}
  - type: transform
    name: total
    input: orders
    config: {cxl: 'emit n = n + 1'}
  - type: sink
    name: out
    input: total
    config: {name: out, type: csv, path: out.csv}
"#;

fn n(v: u64) -> N {
    N::new(v).unwrap()
}
fn budget() -> Budget {
    Budget {
        limits: Limits {
            sources: N::MIN,
            scan: n(501),
            rows: n(1000),
            bytes: n(1 << 20),
        },
        memory: n(16384),
        spill: n(1 << 20),
        atoms: NonZeroUsize::new(128).unwrap(),
        lifetime: Duration::from_secs(60),
    }
}
fn addr(name: &str) -> AuthoredNodeAddress {
    AuthoredNodeAddress::new(&[], name)
}
fn program(host: &Preview<'_>, root: &Path, yaml: &str) -> Result<Program, Error> {
    host.compile(
        &parse_config(yaml).unwrap(),
        &CompileContext::new(root),
        Default::default(),
    )
}
fn select<'a>(
    host: &'a Preview<'_>,
    plan: &'a Program,
    phase: Phase,
) -> Result<Selection<'a>, Error> {
    host.select(
        plan,
        addr("orders"),
        Selector {
            address: addr("total"),
            port: None,
        },
        phase,
    )
}
fn access(cancel: &Cancel) -> Access<'_> {
    Access {
        scope: Scope {
            user: [1; 32],
            workspace: [2; 32],
            session: [3; 32],
        },
        revision: [9; 32],
        cancel,
    }
}
fn capture(
    selected: &Selection<'_>,
    owner: &Access<'_>,
    count: usize,
    end: Result<(), ReadFailure>,
) -> Result<Capsule, Error> {
    let mut row = selected.empty_row()?;
    row.set("n", Value::Integer(7));
    let mut slot = [9; 4096];
    let result = selected.capture(
        owner,
        Snapshot {
            source: &addr("orders"),
            revision: owner.revision,
            rows: &vec![row; count],
            completion: end,
        },
        &mut slot,
    );
    assert_eq!(slot, [0; 4096]);
    result
}

#[test]
fn versions_capabilities_diagnostics_and_canonical_discovery() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    assert!(CAPABILITIES.contains(&Capability::Edit));
    for versions in [
        Versions {
            protocol: 0,
            ..VERSIONS
        },
        Versions {
            frame: 0,
            ..VERSIONS
        },
        Versions {
            display: 0,
            ..VERSIONS
        },
        Versions {
            capsule: 0,
            ..VERSIONS
        },
    ] {
        assert!(matches!(
            Preview::negotiate(versions, budget(), root, Cancel::default()),
            Err(Error::Version)
        ));
    }
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let plan = program(&host, root, YAML).unwrap();
    let boundary = plan
        .boundaries()
        .into_iter()
        .find(|b| b.address == addr("total"))
        .unwrap();
    assert_eq!(boundary.replay, ReplayEligibility::ExactRecord);
    assert_eq!((boundary.inputs.len(), boundary.outputs.len()), (1, 1));
    assert!(matches!(
        host.select(
            &plan,
            addr("orders"),
            Selector {
                address: addr("total"),
                port: Some(Port::Output("unknown".into()))
            },
            Phase::After
        ),
        Err(Error::Resolve(_))
    ));
    assert!(
        matches!(program(&host,root,&YAML.replace("n + 1","missing + 1")),Err(Error::Compile(d)) if !d.is_empty())
    );
}

#[test]
fn before_after_replay_visibility_and_isolation() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    let mut previous = None;
    for _ in 0..2 {
        let revoke = Cancel::default();
        let host = Preview::negotiate(VERSIONS, budget(), root, revoke.clone()).unwrap();
        let base = program(&host, root, YAML).unwrap();
        let changed = program(&host, root, &YAML.replace("n + 1", "n + 3")).unwrap();
        let after = select(&host, &base, Phase::After).unwrap();
        let edited = select(&host, &changed, Phase::After).unwrap();
        if let Some(mut old) = previous.take() {
            assert!(matches!(
                after.summary(&mut old, &owner),
                Err(Error::Denied)
            ));
        }
        let mut slot = [0; 4096];
        let mut read = [0; 4096];
        let before = select(&host, &base, Phase::Before).unwrap();
        let mut input = capture(&before, &owner, 2, Ok(())).unwrap();
        let mut first = capture(&after, &owner, 500, Ok(())).unwrap();
        let info = after.summary(&mut first, &owner).unwrap();
        assert_eq!(info.operation, Operation::Capture);
        assert!(info.storage.spill_bytes > 0);
        assert_eq!(info.storage.events, 1000);
        let mut result = after
            .replay(&mut first, &owner, &edited, &mut read, &mut slot)
            .unwrap();
        assert_eq!(
            edited.summary(&mut result, &owner).unwrap().operation,
            Operation::Replay
        );
        assert_eq!(
            edited
                .verify(&mut result, &owner, &mut read, &mut slot)
                .unwrap()
                .events,
            1000
        );
        for (selection, capsule, value) in [
            (&before, &mut input, 7),
            (&after, &mut first, 8),
            (&edited, &mut result, 10),
        ] {
            let display = Display {
                terminal: 0,
                grants: &[],
                limit: N::MIN,
            };
            let page = selection
                .inspect(capsule, &owner, display, &mut read, &mut slot)
                .unwrap();
            assert!(page.restricted);
            assert_eq!(page.end, End::RowLimit);
            assert!(
                !std::str::from_utf8(page.json)
                    .unwrap()
                    .contains("\"value\"")
            );
            let display = Display {
                terminal: 0,
                grants: &[Grant {
                    terminal: 0,
                    field: "n",
                }],
                limit: N::MIN,
            };
            let page = selection
                .inspect(capsule, &owner, display, &mut read, &mut slot)
                .unwrap();
            assert!(
                std::str::from_utf8(page.json)
                    .unwrap()
                    .contains(&format!(r#""value":"{value}""#))
            );
        }
        input.release();
        assert!(matches!(input.sweep(), Err(Error::Released)));
        previous = Some(first);
        revoke.request();
        assert!(matches!(result.sweep(), Err(Error::Denied)));
        assert_eq!(root.read_dir().unwrap().count(), 0);
    }
}

#[test]
fn interrupted_limited_or_expired_work_never_returns_usable_evidence() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let host = Preview::negotiate(VERSIONS, budget(), root, Cancel::default()).unwrap();
    let plan = program(&host, root, YAML).unwrap();
    let selected = select(&host, &plan, Phase::After).unwrap();
    let cancel = Cancel::default();
    let owner = access(&cancel);
    assert!(matches!(
        capture(&selected, &owner, 3, Err(ReadFailure::Incomplete)),
        Err(Error::Incomplete)
    ));
    assert!(matches!(
        capture(&selected, &owner, 3, Err(ReadFailure::Source)),
        Err(Error::Execution)
    ));
    assert!(matches!(
        capture(&selected, &owner, 501, Ok(())),
        Err(Error::Budget)
    ));
    let mut good = capture(&selected, &owner, 2, Ok(())).unwrap();
    let mut foreign = access(&cancel);
    foreign.scope.user = [8; 32];
    assert!(matches!(
        selected.summary(&mut good, &foreign),
        Err(Error::Denied)
    ));
    assert!(selected.summary(&mut good, &owner).is_ok());
    cancel.clone().request();
    assert!(matches!(
        capture(&selected, &owner, 2, Ok(())),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        selected.summary(&mut good, &owner),
        Err(Error::Cancelled)
    ));
    let host = Preview::negotiate(
        VERSIONS,
        Budget {
            lifetime: Duration::from_nanos(1),
            ..budget()
        },
        root,
        Cancel::default(),
    )
    .unwrap();
    assert!(matches!(
        select(&host, &plan, Phase::After),
        Err(Error::Denied)
    ));
    let plan = program(&host, root, YAML).unwrap();
    let selected = select(&host, &plan, Phase::After).unwrap();
    match capture(&selected, &access(&Cancel::default()), 2, Ok(())) {
        Err(Error::Expired) => {}
        Ok(mut capsule) => {
            std::thread::sleep(Duration::from_millis(1));
            assert!(matches!(capsule.sweep(), Err(Error::Expired)));
        }
        _ => panic!("unexpected capture outcome"),
    }
    assert_eq!(root.read_dir().unwrap().count(), 0);
}

#[path = "preview/qualification.rs"]
mod qualification;

#[path = "preview/multi.rs"]
mod multi;

#[path = "common/memory_pressure.rs"]
mod memory_pressure;
