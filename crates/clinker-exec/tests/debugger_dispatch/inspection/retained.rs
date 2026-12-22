use super::*;
use clinker_exec::executor::debugger::session::inspection::baseline::RetainedBaseline;
use clinker_exec::executor::debugger::transcript;

pub(super) fn verify(
    handle: &mut RetainedExecution,
    cut: Cut<'_>,
    configure: impl FnOnce(&mut RetainedBaseline<'_>),
) -> Result<StorageReport, Failure> {
    let root = tempfile::tempdir().unwrap();
    let budget = Arc::new(MemoryArbitrator::with_policy(
        16384,
        0.8,
        0.6,
        Box::new(NoOpPolicy),
    ));
    let mut request = RetainedBaseline {
        scope: OWNER,
        policy: RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
        ),
        cut,
        revision: [7; 32],
        max_atoms: NonZeroUsize::new(128).unwrap(),
        resources: Resources {
            budget: budget.clone(),
            root: root.path(),
            cancel: ShutdownToken::detached(),
        },
        lease: Lease {
            root: root.path(),
            bytes: NonZeroU64::new(1 << 20).unwrap(),
            lifetime: Duration::from_secs(60),
            revoked: ShutdownToken::detached(),
        },
    };
    configure(&mut request);
    let mut read = [8; 4096];
    let mut encode = [9; 4096];
    let result = handle.verify_retained(request, &mut read, &mut encode);
    assert_eq!(read, [0; 4096]);
    assert_eq!(encode, [0; 4096]);
    assert_eq!(budget.consumer_count(), 0);
    assert_eq!(budget.cumulative_spill_bytes(), 0);
    assert_eq!(budget.sum_consumer_usage(), 0);
    assert!(root.path().read_dir().unwrap().next().is_none());
    result
}

#[test]
fn replays_without_source_rows_after_spill_and_empty_eof() {
    let plan = chain(EXPAND, "continue");
    for count in [0, 500] {
        let mut handle = retain_with_memory(
            &plan,
            None,
            &vec![2; count],
            ShutdownToken::detached(),
            4 << 20,
        );
        let original = handle
            .storage_report(OWNER, &ShutdownToken::detached())
            .unwrap();
        assert_eq!(original.spill_bytes, 0);
        let fresh = with_cut(&plan, None, |cut| verify(&mut handle, cut, |_| {})).unwrap();
        assert_eq!(fresh.events, 8 * count as u64);
        assert_eq!(fresh.spill_bytes > 0, count > 0);
        assert_eq!(fresh.frame_bytes, original.frame_bytes);
    }
}

#[test]
fn private_replay_rechecks_policy_authority_revision_and_resource_bounds() {
    let plan = transform("filter 1 / (n - 1) > 0\nemit n = n", "continue", 1);
    let mut handle = retain(&plan, None, &[2, 1, 0], ShutdownToken::detached());
    let mut run = |configure: fn(&mut RetainedBaseline<'_>)| {
        with_cut(&plan, None, |cut| verify(&mut handle, cut, configure))
    };
    assert_eq!(
        run(|r| r.scope.user = [8; 32]),
        Err(Failure::Session(Access::Denied))
    );
    assert_eq!(
        run(|r| r.revision = [8; 32]),
        Err(Failure::Session(Access::Invalid))
    );
    assert_eq!(
        run(|r| r.policy = RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::Disabled)),
        Err(Failure::Policy)
    );
    assert_eq!(
        run(|r| r.max_atoms = NonZeroUsize::MIN),
        Err(Failure::Dispatch(Error::Encoding(
            transcript::Error::Capacity
        )))
    );
    assert_eq!(
        run(|r| r.lease.bytes = NonZeroU64::MIN),
        Err(Failure::Session(Access::Quota))
    );
    assert_eq!(run(|_| {}).unwrap().events, 6);
    assert_eq!(
        run(|r| {
            r.resources.cancel.request();
        }),
        Err(Failure::Session(Access::Cancelled))
    );
    assert_eq!(run(|_| {}), Err(Failure::Session(Access::Released)));
}

#[test]
fn replay_preserves_nested_private_values_without_numeric_or_timestamp_conversion() {
    use clinker_record::owned_storage::OwnedValues;
    let plan = transform("emit n = n + 1", "continue", 1);
    let mut handle = with_cut(&plan, None, |cut| {
        let mut data = snapshot_rows(&plan, &[2]);
        let leap = chrono::NaiveDate::from_ymd_opt(2016, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 1_123_456_789)
            .unwrap();
        data[0]
            .set_record_var(
                "complex",
                Value::map([
                    (
                        "z",
                        Value::Array(OwnedValues::from_vec(vec![
                            Value::Null,
                            Value::Integer(i64::MIN),
                            Value::Bool(true),
                            Value::Float(-0.0),
                            Value::Float(f64::from_bits(0x7ff8000000001234)),
                            Value::Decimal(rust_decimal::Decimal::new(-120, 2)),
                            Value::Date(leap.date()),
                            Value::DateTime(leap),
                        ])),
                    ),
                    ("a", Value::string_unique("Δ")),
                ]),
            )
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let policy = RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(cut.request().limits.scan),
        );
        let execution = policy
            .dispatch_virtual_cut(
                cut,
                Snapshot {
                    source: &AuthoredNodeAddress::new(&[], "orders"),
                    revision: [7; 32],
                    rows: &data,
                    completion: Ok(()),
                },
                Resources {
                    budget: Arc::new(MemoryArbitrator::with_policy(
                        16384,
                        0.8,
                        0.6,
                        Box::new(NoOpPolicy),
                    )),
                    root: root.path(),
                    cancel: ShutdownToken::detached(),
                },
                &mut [0; 4096],
            )
            .unwrap();
        before::held(execution)
    });
    with_cut(&plan, None, |cut| verify(&mut handle, cut, |_| {})).unwrap();
}
