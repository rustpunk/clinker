use super::*;
use clinker_exec::executor::debugger::{
    display::Grant,
    session::{
        Error as Access, StorageReport,
        inspection::{End, Request as Inspect, RetainedExecution},
    },
};
const OWNER: Scope = Scope {
    user: [1; 32],
    workspace: [2; 32],
    session: [3; 32],
};

fn with_cut<T>(plan: &CompiledPlan, port: Option<&str>, f: impl FnOnce(Cut<'_>) -> T) -> T {
    with_selection(plan, "pick", port, Phase::After, f)
}

fn with_selection<T>(
    plan: &CompiledPlan,
    target: &str,
    port: Option<&str>,
    phase: Phase,
    f: impl FnOnce(Cut<'_>) -> T,
) -> T {
    let vars = Default::default();
    let observed = plan.debug_observation_identity(&vars).unwrap();
    let policy = Policy {
        virtual_inputs: vec![AuthoredNodeAddress::new(&[], "orders")],
    };
    let cut = plan
        .preview_cut(Request {
            observed: &observed,
            variables: &vars,
            policy: &policy,
            target: Selector {
                address: AuthoredNodeAddress::new(&[], target),
                port: port.map(|name| Port::Output(name.to_owned())),
            },
            phase,
            capture: Capture::Record,
            limits: Limits {
                sources: NonZeroU64::MIN,
                scan: NonZeroU64::new(1000).unwrap(),
                rows: NonZeroU64::new(4000).unwrap(),
                bytes: NonZeroU64::new(1 << 20).unwrap(),
            },
        })
        .unwrap();
    f(cut)
}

#[path = "inspection/baseline.rs"]
mod baseline;

fn snapshot_rows(plan: &CompiledPlan, values: &[i64]) -> Vec<Record> {
    let mut data = rows(plan, values);
    for row in &mut data {
        row.set("$source.file", Value::string_unique("private.csv"));
        row.set_record_var("private", Value::string_unique("secret"))
            .unwrap();
    }
    data
}

fn retain(
    plan: &CompiledPlan,
    port: Option<&str>,
    values: &[i64],
    revoked: ShutdownToken,
) -> RetainedExecution {
    retain_with_memory(plan, port, values, revoked, 16384)
}

fn retain_with_memory(
    plan: &CompiledPlan,
    port: Option<&str>,
    values: &[i64],
    revoked: ShutdownToken,
    memory: u64,
) -> RetainedExecution {
    with_cut(plan, port, |cut| {
        let data = snapshot_rows(plan, values);
        let root = tempfile::tempdir().unwrap();
        let budget = Arc::new(MemoryArbitrator::with_policy(
            memory,
            0.8,
            0.6,
            Box::new(NoOpPolicy),
        ));
        let mut slot = [9; 4096];
        let execution = RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
        )
        .dispatch_virtual_cut(
            cut,
            Snapshot {
                completion: Ok(()),
                source: &AuthoredNodeAddress::new(&[], "orders"),
                revision: [7; 32],
                rows: &data,
            },
            Resources {
                budget: budget.clone(),
                root: root.path(),
                cancel: ShutdownToken::detached(),
            },
            &mut slot,
        )
        .unwrap();
        if values.len() > 400 && memory == 16384 {
            assert!(budget.cumulative_spill_bytes() > 0);
        }
        let handle = execution
            .retain(
                OWNER,
                Lease {
                    root: root.path(),
                    bytes: NonZeroU64::new(1 << 20).unwrap(),
                    lifetime: Duration::from_secs(60),
                    revoked,
                },
                &mut slot,
            )
            .unwrap();
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert!(slot.iter().all(|b| *b == 0));
        handle
    })
}

fn request<'a>(cut: &'a Cut<'a>, terminal: usize, grants: &'a [Grant<'a>]) -> Inspect<'a> {
    Inspect {
        scope: OWNER,
        cut,
        revision: [7; 32],
        terminal,
        grants,
        limit: NonZeroU64::new(10).unwrap(),
    }
}

#[test]
fn inspection_hides_route_siblings_and_rechecks_scope_port_and_grants() {
    let plan = compile("inclusive", "continue", "n > 1");
    let mut handle = retain(
        &plan,
        Some("remaining"),
        &[123456, 1, 0],
        ShutdownToken::detached(),
    );
    let mut read = [8; 4096];
    let mut out = [9; 2048];
    let cancel = ShutdownToken::detached();
    with_cut(&plan, Some("remaining"), |cut| {
        let grants = [
            Grant {
                terminal: 2,
                field: "n",
            },
            Grant {
                terminal: 2,
                field: "$source.file",
            },
            Grant {
                terminal: 2,
                field: "private",
            },
        ];
        let mut foreign = request(&cut, 2, &grants);
        foreign.scope.user = [9; 32];
        for invalid in [foreign, request(&cut, 0, &grants)] {
            assert!(matches!(
                handle.inspect(invalid, &cancel, &mut read, &mut out),
                Err(Access::Denied)
            ));
            assert!(out.iter().chain(&read).all(|b| *b == 0));
        }
        let page = handle
            .inspect(request(&cut, 2, &grants), &cancel, &mut read, &mut out)
            .unwrap();
        assert_eq!(page.end, End::Complete);
        assert_eq!(page.events, 1);
        assert!(!page.restricted);
        assert_eq!(page.json,br#"{"version":1,"terminal":2,"outcome":"row","cells":[{"status":"value","name":"n","kind":"int","value":"0"}]}
"#);
        let page = handle
            .inspect(
                request(
                    &cut,
                    2,
                    &[Grant {
                        terminal: 0,
                        field: "n",
                    }],
                ),
                &cancel,
                &mut read,
                &mut out,
            )
            .unwrap();
        assert!(page.restricted);
        assert_eq!(page.json,br#"{"version":1,"terminal":2,"outcome":"row","cells":[{"status":"redacted","name":"n"}]}
"#);
        let used = page.json.len();
        assert!(out[used..].iter().all(|b| *b == 0));
    });
    with_cut(&plan, None, |cut| {
        assert!(matches!(
            handle.inspect(request(&cut, 0, &[]), &cancel, &mut read, &mut out),
            Err(Access::Invalid)
        ));
    });
}

#[test]
fn transform_fanout_is_bounded_to_complete_events_even_after_spill() {
    let plan = transform(EXPAND, "continue", 2);
    let mut handle = retain(&plan, None, &[2; 500], ShutdownToken::detached());
    with_cut(&plan, None, |cut| {
        let mut read = [9; 4096];
        let mut out = [9; 2048];
        let grant = [Grant {
            terminal: 0,
            field: "n",
        }];
        let cancel = ShutdownToken::detached();
        let mut req = request(&cut, 0, &grant);
        req.limit = NonZeroU64::new(2).unwrap();
        let page = handle.inspect(req, &cancel, &mut read, &mut out).unwrap();
        assert_eq!((page.events, page.end), (2, End::RowLimit));
        let rows: Vec<_> = std::str::from_utf8(page.json)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect();
        assert_eq!(rows[0]["input"], "1");
        assert_eq!(rows[1]["input"], "1");
        assert_eq!(rows[0]["cells"][0]["value"], "2");
        assert_eq!(rows[1]["cells"][0]["value"], "12");
        let mut short = vec![7; page.json.len() - 1];
        let prefix = handle
            .inspect(request(&cut, 0, &grant), &cancel, &mut read, &mut short)
            .unwrap();
        assert_eq!((prefix.events, prefix.end), (1, End::ByteLimit));
        assert_eq!(prefix.json.last(), Some(&b'\n'));
        let n = prefix.json.len();
        assert!(short[n..].iter().all(|b| *b == 0));
        let tiny = handle
            .inspect(
                request(&cut, 0, &grant),
                &cancel,
                &mut read,
                &mut short[..n - 1],
            )
            .unwrap();
        assert_eq!((tiny.events, tiny.end), (0, End::ByteLimit));
        assert!(read.iter().all(|b| *b == 0));
    });
}

#[test]
fn transform_inspection_suppresses_diagnostics_and_raw_inputs() {
    let plan = transform("filter 1 / (n - 1) > 0\nemit n = n", "continue", 1);
    let mut handle = retain(&plan, None, &[2, 1, 0], ShutdownToken::detached());
    with_cut(&plan, None, |cut| {
        let mut out = [0; 1024];
        let page = handle
            .inspect(
                request(&cut, 0, &[]),
                &ShutdownToken::detached(),
                &mut [0; 4096],
                &mut out,
            )
            .unwrap();
        assert_eq!(page.events, 3);
        assert!(page.restricted);
        assert_eq!(page.json,br#"{"version":1,"terminal":0,"outcome":"row","input":"1","cells":[{"status":"redacted","name":"n"}]}
{"version":1,"terminal":0,"outcome":"rejected","input":"2"}
{"version":1,"terminal":0,"outcome":"dropped","input":"3"}
"#);
    })
}

#[test]
fn stale_revoked_and_cancelled_reads_return_no_bytes() {
    let plan = transform("emit n = n", "continue", 1);
    let revoked = ShutdownToken::detached();
    let mut handle = retain(&plan, None, &[2], revoked.clone());
    let mut read = [9; 4096];
    let mut out = [9; 4096];
    let cancel = ShutdownToken::detached();
    let edit = transform("emit n = n + 1", "continue", 1);
    with_cut(&edit, None, |cut| {
        assert!(matches!(
            handle.inspect(request(&cut, 0, &[]), &cancel, &mut read, &mut out),
            Err(Access::Invalid)
        ));
    });
    with_cut(&plan, None, |cut| {
        let mut stale = request(&cut, 0, &[]);
        stale.revision = [8; 32];
        assert!(matches!(
            handle.inspect(stale, &cancel, &mut read, &mut out),
            Err(Access::Invalid)
        ));
        revoked.request();
        assert!(matches!(
            handle.inspect(request(&cut, 0, &[]), &cancel, &mut read, &mut out),
            Err(Access::Revoked)
        ));
        assert_eq!(handle.sweep(), Err(Access::Released));
        let mut handle = retain(&plan, None, &[1], ShutdownToken::detached());
        cancel.request();
        assert!(matches!(
            handle.inspect(request(&cut, 0, &[]), &cancel, &mut read, &mut out),
            Err(Access::Cancelled)
        ));
        assert!(read.iter().chain(&out).all(|b| *b == 0));
        assert_eq!(handle.sweep(), Err(Access::Released));
    });
}

#[test]
fn explicit_grants_preserve_integer_precision_and_never_expand_containers() {
    let plan = transform("emit bundle = [n, 12345]", "continue", 1);
    let mut handle = retain(&plan, None, &[i64::MAX], ShutdownToken::detached());
    with_cut(&plan, None, |cut| {
        let mut out = [9; 1024];
        let page = handle
            .inspect(
                request(
                    &cut,
                    0,
                    &[
                        Grant {
                            terminal: 0,
                            field: "n",
                        },
                        Grant {
                            terminal: 0,
                            field: "bundle",
                        },
                    ],
                ),
                &ShutdownToken::detached(),
                &mut [0; 4096],
                &mut out,
            )
            .unwrap();
        assert!(page.restricted);
        assert_eq!(page.json,br#"{"version":1,"terminal":0,"outcome":"row","input":"1","cells":[{"status":"value","name":"n","kind":"int","value":"9223372036854775807"},{"status":"omitted","name":"bundle"}]}
"#);
    });
}

#[test]
fn rejection_placeholder_and_hidden_matches_never_appear_on_port_zero() {
    let plan = compile("inclusive", "continue", "1 / (n - 1) > 0");
    let mut handle = retain(&plan, Some("zeta"), &[1, 0], ShutdownToken::detached());
    with_cut(&plan, Some("zeta"), |cut| {
        let mut out = [9; 64];
        let page = handle
            .inspect(
                request(&cut, 0, &[]),
                &ShutdownToken::detached(),
                &mut [0; 4096],
                &mut out,
            )
            .unwrap();
        assert_eq!(
            (page.events, page.end, page.restricted),
            (0, End::Complete, false)
        );
        assert!(page.json.is_empty());
        assert!(out.iter().all(|b| *b == 0));
    });
}
