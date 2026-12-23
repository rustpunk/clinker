#![cfg(feature = "debugger")]

#[path = "common/memory_pressure.rs"]
mod memory_pressure;

use clinker_exec::{
    executor::{
        PreviewPolicy, RunPolicy,
        debugger::{
            store::{Error, Store},
            transcript::{Event, Origin, Position, encode},
        },
    },
    pipeline::{
        memory::{MemoryArbitrator, NoOpPolicy},
        shutdown::ShutdownToken,
    },
};
use clinker_plan::{
    CompileContext,
    config::{composition::AuthoredNodeAddress, parse_config},
    plan::debugger::{Selector, cut::*},
};
use clinker_record::{Record, SchemaBuilder, Value};
use memory_pressure::{PressureRun, assert_arbitrated};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
};

const LOW: u64 = 16_384;
const AMPLE: u64 = 128 << 20;
const PIPELINE: &str = r#"
pipeline: { name: preview }
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{ name: label, type: string }] }
  - type: transform
    name: shape
    input: orders
    config: { cxl: 'emit label = label' }
  - type: sink
    name: out
    input: shape
    config: { name: out, type: csv, path: out.csv }
"#;

fn with_cut<T>(phase: Phase, capture: Capture, bytes: u64, run: impl FnOnce(Cut<'_>) -> T) -> T {
    configured_cut(PIPELINE, &Default::default(), phase, capture, bytes, run)
}

fn configured_cut<T>(
    yaml: &str,
    variables: &clinker_plan::plan::EffectiveRuntimeVariables,
    phase: Phase,
    capture: Capture,
    bytes: u64,
    run: impl FnOnce(Cut<'_>) -> T,
) -> T {
    let plan = parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    let observed = plan.debug_observation_identity(variables).unwrap();
    let policy = Policy {
        virtual_inputs: vec![AuthoredNodeAddress::new(&[], "orders")],
    };
    let rows = NonZeroU64::new(1024).unwrap();
    let cut = plan
        .preview_cut(Request {
            variables,
            observed: &observed,
            policy: &policy,
            target: Selector {
                address: AuthoredNodeAddress::new(&[], "shape"),
                port: None,
            },
            phase,
            capture,
            limits: Limits {
                sources: NonZeroU64::MIN,
                scan: rows,
                rows,
                bytes: NonZeroU64::new(bytes).unwrap(),
            },
        })
        .unwrap();
    run(cut)
}

fn with_store<T>(
    limit: u64,
    run: impl FnOnce(Store<'_>, &MemoryArbitrator, ShutdownToken) -> T,
) -> T {
    with_cut(Phase::After, Capture::Record, 4 << 20, |cut| {
        let rows = NonZeroU64::new(1024).unwrap();
        let admission = RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::RecordsPerSource(rows))
            .admit_debug_cut(cut)
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let budget = Arc::new(MemoryArbitrator::with_policy(
            limit,
            0.8,
            0.6,
            Box::new(NoOpPolicy),
        ));
        let cancel = ShutdownToken::detached();
        let store =
            Store::new(admission, Arc::clone(&budget), root.path(), cancel.clone()).unwrap();
        let result = run(store, &budget, cancel);
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(budget.sum_consumer_usage(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        budget.set_max_spill_bytes(0).unwrap();
        assert!(root.path().read_dir().unwrap().next().is_none());
        result
    })
}

fn frame(sequence: u64) -> Vec<u8> {
    let record = Record::new(
        SchemaBuilder::new().with_field("label").build(),
        vec![Value::string_unique(&format!(
            "Order {sequence} {}",
            "shipping instructions ".repeat(48)
        ))],
    );
    let mut bytes = vec![0; 2048];
    let size = encode(
        &mut bytes,
        Position {
            sequence,
            port: 0,
            parent: None,
        },
        Event::Row(
            Origin {
                source: 0,
                ordinal: sequence + 1,
            },
            &record,
        ),
    )
    .unwrap();
    bytes.truncate(size);
    bytes
}

fn pressure(limit: u64) -> PressureRun {
    with_store(limit, |mut store, budget, _| {
        let frames: Vec<_> = (0..256).map(frame).collect();
        for bytes in &frames {
            store.push(bytes).unwrap();
        }
        let peak = store.peak_bytes();
        assert!(peak > 0 && peak <= budget.ledger_capacity());
        let mut sealed = store.seal().unwrap();
        let mut scratch = [0; 2048];
        let mut output = Vec::new();
        for expected in frames {
            let actual = sealed.read_frame(&mut scratch).unwrap().unwrap();
            assert_eq!(actual, expected);
            output.extend_from_slice(actual);
        }
        assert!(sealed.read_frame(&mut scratch).unwrap().is_none());
        assert_eq!(budget.sum_consumer_usage(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        let written = budget.per_stage_spill_bytes_written();
        PressureRun {
            limit_bytes: budget.ledger_capacity(),
            peak_charged_bytes: Some(peak),
            node_spill_bytes: written.get("$debugger").copied().unwrap_or_default(),
            total_spill_bytes: written.values().sum(),
            output,
        }
    })
}

#[test]
fn spill_preserves_every_frame_and_ample_memory_avoids_disk() {
    assert_arbitrated("$debugger", &pressure(LOW), &pressure(AMPLE));
}

fn with_spill(run: impl FnOnce(Store<'_>, &MemoryArbitrator, ShutdownToken)) {
    with_store(LOW, |mut store, budget, cancel| {
        for sequence in 0..64 {
            store.push(&frame(sequence)).unwrap();
        }
        assert!(budget.cumulative_spill_bytes() > 0);
        run(store, budget, cancel);
    });
}

#[test]
fn cancelled_capture_cannot_seal() {
    with_spill(|mut store, _, cancel| {
        cancel.request();
        assert!(matches!(store.push(&frame(64)), Err(Error::Cancelled)));
        assert!(store.seal().is_err());
    });
}

#[test]
fn quota_refusal_cannot_publish_a_prefix() {
    with_spill(|mut store, budget, _| {
        budget
            .set_max_spill_bytes(budget.cumulative_spill_bytes())
            .unwrap();
        let result = (64..128).try_for_each(|sequence| store.push(&frame(sequence)));
        assert!(matches!(result, Err(Error::Quota)));
        assert!(store.seal().is_err());
    });
}

#[test]
fn sequence_gap_invalidates_the_capture() {
    with_spill(|mut store, _, _| {
        assert!(matches!(store.push(&frame(65)), Err(Error::Invalid)));
        assert!(store.seal().is_err());
    });
}

#[test]
fn abandoning_capture_or_partial_read_releases_live_spills() {
    with_spill(|store, _, _| drop(store));
    with_spill(|store, _, _| {
        let mut sealed = store.seal().unwrap();
        assert!(sealed.read_frame(&mut [0; 2048]).unwrap().is_some());
    });
}

#[test]
fn insufficient_scratch_prevents_further_reads() {
    with_spill(|store, _, _| {
        let mut sealed = store.seal().unwrap();
        assert!(sealed.read_frame(&mut [0; 1]).is_err());
        assert!(sealed.read_frame(&mut [0; 2048]).is_err());
    });
}

#[test]
fn exhausted_event_budget_discards_the_whole_capture() {
    with_spill(|mut store, budget, _| {
        for sequence in 64..1024 {
            store.push(&frame(sequence)).unwrap();
        }
        assert_eq!(
            store.push(&frame(1024)),
            Err(Error::Stopped(clinker_exec::executor::debugger::Stop::Rows))
        );
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert!(store.seal().is_err());
    });
}

#[test]
fn cancellation_after_seal_clears_scratch_and_releases_storage() {
    with_spill(|store, budget, cancel| {
        let mut sealed = store.seal().unwrap();
        let mut scratch = [1; 2048];
        cancel.request();
        assert_eq!(sealed.read_frame(&mut scratch), Err(Error::Cancelled));
        assert!(scratch.iter().all(|byte| *byte == 0));
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert_eq!(budget.sum_consumer_usage(), 0);
    });
}

mod ingress {
    use super::*;
    use clinker_exec::executor::debugger::{
        Stop,
        ingress::{Failure, Ingress, Manifest, Resources},
        sample::{ReadFailure, Snapshot},
    };

    pub(super) fn capture(
        phase: Phase,
        mode: Capture,
        name: &str,
        count: usize,
        cap: u64,
    ) -> Result<Ingress, Failure> {
        capture_with_bytes(phase, mode, name, count, cap, 4 << 20)
    }

    fn capture_with_bytes(
        phase: Phase,
        mode: Capture,
        name: &str,
        count: usize,
        cap: u64,
        bytes: u64,
    ) -> Result<Ingress, Failure> {
        capture_stream(phase, mode, name, count, cap, bytes, Ok(()))
    }

    fn capture_stream(
        phase: Phase,
        mode: Capture,
        name: &str,
        count: usize,
        cap: u64,
        bytes: u64,
        completion: Result<(), ReadFailure>,
    ) -> Result<Ingress, Failure> {
        with_cut(phase, mode, bytes, |cut| {
            let schema = SchemaBuilder::new().with_field("label").build();
            let rows: Vec<_> = (0..count)
                .map(|i| {
                    Record::new(
                        schema.clone(),
                        vec![Value::string_unique(&format!(
                            "item-{i} {}",
                            "x".repeat(500)
                        ))],
                    )
                })
                .collect();
            let input = Snapshot {
                completion,
                source: &AuthoredNodeAddress::new(&[], name),
                revision: [9; 32],
                rows: &rows,
            };
            let mut scratch = [1; 1024];
            let root = tempfile::tempdir().unwrap();
            let budget = Arc::new(MemoryArbitrator::with_policy(
                LOW,
                0.8,
                0.6,
                Box::new(NoOpPolicy),
            ));
            let resources = Resources {
                budget: budget.clone(),
                root: root.path(),
                cancel: ShutdownToken::detached(),
            };
            let result = RunPolicy::new(
                NonZeroUsize::MIN,
                PreviewPolicy::RecordsPerSource(NonZeroU64::new(cap).unwrap()),
            )
            .capture_virtual_input(cut, input, resources, &mut scratch);
            assert!(scratch.iter().all(|b| *b == 0));
            if result.is_err() {
                assert_eq!(budget.cumulative_spill_bytes(), 0);
                assert_eq!(budget.sum_consumer_usage(), 0);
                assert_eq!(budget.consumer_count(), 0);
            }
            result
        })
    }

    #[test]
    fn sealed_manifest_freezes_only_referenced_effective_values() {
        use clinker_exec::executor::debugger::ingress::StaticValue;
        use clinker_plan::plan::EffectiveRuntimeVariables;
        let yaml = PIPELINE
            .replace(
                "pipeline: { name: preview }",
                r#"pipeline:
  name: preview
  vars:
    threshold: { type: float, default: 1.5 }
    suffix: { type: string, default: default_value }
    optional: { type: int }
    unused: { type: string, default: never_export_me }"#,
            )
            .replace(
                "config: { cxl: 'emit label = label' }",
                r#"config:
      cxl: |
        emit a = $vars.threshold
        emit b = $vars.suffix
        emit c = $vars.optional"#,
            );
        let mut vars = EffectiveRuntimeVariables::default();
        vars.static_vars
            .insert("threshold".into(), Value::Float(-0.0));
        configured_cut(&yaml, &vars, Phase::Before, Capture::Record, 4096, |cut| {
            let root = tempfile::tempdir().unwrap();
            let resources = Resources {
                budget: Arc::new(MemoryArbitrator::with_policy(
                    LOW,
                    0.8,
                    0.6,
                    Box::new(NoOpPolicy),
                )),
                root: root.path(),
                cancel: ShutdownToken::detached(),
            };
            let snapshot = Snapshot {
                completion: Ok(()),
                source: &AuthoredNodeAddress::new(&[], "orders"),
                revision: [0; 32],
                rows: &[],
            };
            let ingress = RunPolicy::new(
                NonZeroUsize::MIN,
                PreviewPolicy::RecordsPerSource(NonZeroU64::MIN),
            )
            .capture_virtual_input(cut, snapshot, resources, &mut [0; 4096])
            .unwrap();
            let (manifest, seal) = ingress.evidence();
            let json = serde_json::to_string(manifest).unwrap();
            assert!(!json.contains("never_export_me"));
            let mut decoded: Manifest = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded.static_inputs.len(), 3);
            assert!(decoded.static_inputs["threshold"] == StaticValue::Float((-0.0f64).to_bits()));
            assert!(decoded.static_inputs["suffix"] == StaticValue::String("default_value".into()));
            assert!(decoded.static_inputs["optional"] == StaticValue::Null);
            assert!(decoded.verify(manifest.frames, seal));
            crate::golden::check(
                &mut decoded,
                |m| &mut m.engine,
                b"clinker.ingress.before.eof.v2\0",
                None,
                seal,
                "1cc184a349a22b66deea415efcee13e5d865df3d2f95923d462c9e1c3991129c",
            );
            let mut legacy = serde_json::to_value(&decoded).unwrap();
            legacy["version"] = 1.into();
            legacy.as_object_mut().unwrap().remove("static_inputs");
            assert!(serde_json::from_value::<Manifest>(legacy).is_err());
            decoded.static_inputs.remove("threshold");
            assert!(!decoded.verify(manifest.frames, seal));
        });
    }

    #[test]
    fn empty_snapshot_still_needs_room_for_the_manifest() {
        assert!(matches!(
            capture_with_bytes(Phase::Before, Capture::Record, "orders", 0, 1, 32),
            Err(Failure::Storage(Error::Stopped(Stop::Bytes)))
        ));
    }

    #[test]
    fn terminal_error_is_charged_and_disposes_of_private_storage() {
        for failure in [ReadFailure::Source, ReadFailure::Incomplete] {
            let read = |count, cap| {
                capture_stream(
                    Phase::Before,
                    Capture::Record,
                    "orders",
                    count,
                    cap,
                    4 << 20,
                    Err(failure),
                )
            };
            assert_eq!(read(0, 1).err(), Some(Failure::Read(failure)));
            assert_eq!(read(100, 101).err(), Some(Failure::Read(failure)));
            assert_eq!(
                read(100, 100).err(),
                Some(Failure::Storage(Error::Stopped(Stop::Source)))
            );
        }
    }

    #[test]
    fn final_row_is_not_an_eof_probe() {
        assert!(matches!(
            capture(Phase::Before, Capture::Record, "orders", 100, 100),
            Err(Failure::Storage(Error::Stopped(Stop::Source)))
        ));
        assert!(matches!(
            capture(Phase::Before, Capture::Record, "orders", 1024, 1025),
            Err(Failure::Storage(Error::Stopped(Stop::Scan)))
        ));
    }

    #[test]
    fn empty_and_spilled_inputs_have_verified_order_and_explicit_eof() {
        for count in [0, 100] {
            let input = capture(
                Phase::Before,
                Capture::Record,
                "orders",
                count,
                count as u64 + 1,
            )
            .unwrap();
            let (manifest, seal, mut stream) = input.into_parts();
            assert_eq!(manifest.rows, count as u64);
            assert_eq!(manifest.reads, manifest.rows + 1);
            let mut hash = blake3::Hasher::new();
            let mut bytes = 0;
            let mut scratch = [0; 1024];
            while let Some(frame) = stream.read_frame(&mut scratch).unwrap() {
                hash.update(frame);
                bytes += frame.len() as u64;
            }
            assert_eq!(manifest.bytes, bytes);
            let digest = *hash.finalize().as_bytes();
            let encoded = serde_json::to_vec(&manifest).unwrap();
            let mut decoded: Manifest = serde_json::from_slice(&encoded).unwrap();
            assert!(decoded.verify(digest, seal));
            assert!(!decoded.verify([0; 32], seal));
            decoded.version += 1;
            assert!(!decoded.verify(digest, seal));
            decoded.version -= 1;
            decoded.revision[0] ^= 1;
            assert!(!decoded.verify(digest, seal));
        }
    }

    #[test]
    fn display_dispatch_and_wrong_bindings_are_refused() {
        assert!(matches!(
            capture(Phase::After, Capture::Record, "orders", 1, 2),
            Err(Failure::Unsupported)
        ));
        assert!(matches!(
            capture(Phase::Before, Capture::Sample, "orders", 1, 2),
            Err(Failure::Unsupported)
        ));
        assert!(matches!(
            capture(Phase::Before, Capture::Record, "other", 1, 2),
            Err(Failure::Binding)
        ));
    }
}

mod sessions {
    use super::*;
    use clinker_exec::executor::debugger::{
        ingress::{Ingress, Manifest},
        session::{Error, Lease, Part, Scope, Session},
        transcript,
    };
    use std::{path::Path, time::Duration};

    const OWNER: Scope = Scope {
        user: [1; 32],
        workspace: [2; 32],
        session: [3; 32],
    };
    fn lease(root: &Path) -> Lease<'_> {
        Lease {
            root,
            bytes: NonZeroU64::new(1 << 20).unwrap(),
            lifetime: Duration::from_secs(300),
            revoked: ShutdownToken::detached(),
        }
    }
    fn input() -> Ingress {
        ingress::capture(Phase::Before, Capture::Record, "orders", 100, 101).unwrap()
    }

    #[test]
    fn ingress_has_inputs_but_cannot_establish_outcome_equality() {
        use clinker_exec::executor::debugger::sample::Snapshot;
        let root = tempfile::tempdir().unwrap();
        let mut scratch = [0; 4096];
        let mut retain = || {
            let capture = ingress::capture(Phase::Before, Capture::Record, "orders", 1, 2).unwrap();
            Session::commit(OWNER, lease(root.path()), capture, &mut scratch).unwrap()
        };
        let (mut left, mut right) = (retain(), retain());
        let cancel = ShutdownToken::detached();
        assert_eq!(
            left.same_observations(OWNER, &cancel, &mut right),
            Err(Error::Invalid)
        );
        let rows = [Record::new(
            SchemaBuilder::new().with_field("label").build(),
            vec![Value::string_unique(&format!("item-0 {}", "x".repeat(500)))],
        )];
        let snapshot = Snapshot {
            completion: Ok(()),
            source: &AuthoredNodeAddress::new(&[], "orders"),
            revision: [9; 32],
            rows: &rows,
        };
        assert_eq!(
            left.matches_snapshot(OWNER, &cancel, snapshot, &mut scratch, &mut [0; 1024]),
            Ok(true)
        );
    }

    #[test]
    fn private_session_can_drain_twice_after_spilled_run_ends() {
        let root = tempfile::tempdir().unwrap();
        let mut scratch = [0; 4096];
        let mut session =
            Session::commit(OWNER, lease(root.path()), input(), &mut scratch).unwrap();
        assert!(scratch.iter().all(|b| *b == 0));
        let cancel = ShutdownToken::detached();
        for other in [
            Scope {
                user: [8; 32],
                ..OWNER
            },
            Scope {
                workspace: [8; 32],
                ..OWNER
            },
            Scope {
                session: [8; 32],
                ..OWNER
            },
        ] {
            assert_eq!(
                session.visit(other, &cancel, &mut scratch, |_| panic!()),
                Err(Error::Denied)
            );
        }
        for _ in 0..2 {
            let mut rows = 0;
            let mut manifest = None;
            let mut hash = blake3::Hasher::new();
            session
                .visit(OWNER, &cancel, &mut scratch, |part| match part {
                    Part::Manifest(data) => {
                        manifest = Some(serde_json::from_slice::<Manifest>(data).unwrap());
                    }
                    Part::Frame(data) => {
                        assert!(manifest.is_some());
                        let (pos, view) = transcript::decode(data).unwrap();
                        assert_eq!(pos.sequence, rows);
                        rows += 1;
                        assert!(
                            matches!(view,transcript::View::Row(origin,_) if origin.ordinal==rows)
                        );
                        hash.update(data);
                    }
                })
                .unwrap();
            let info = manifest.unwrap();
            assert_eq!(rows, 100);
            assert_eq!(info.rows, rows);
            let usage = session.storage_report(OWNER, &cancel).unwrap();
            assert_eq!(usage.events, rows);
            assert_eq!(usage.frame_bytes, info.bytes);
            assert!(usage.spill_bytes > 0 && usage.spill_bytes <= info.bytes);
            assert_eq!(
                usage.retained_bytes,
                info.bytes + serde_json::to_vec(&info).unwrap().len() as u64 + 32
            );
            assert_eq!(info.frames, *hash.finalize().as_bytes());
            assert!(scratch.iter().all(|b| *b == 0));
        }
        session.release();
        session.release();
        assert_eq!(
            session.visit(OWNER, &cancel, &mut scratch, |_| panic!()),
            Err(Error::Released)
        );
        assert!(root.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn quota_expiration_and_io_errors_return_no_handle() {
        let root = tempfile::tempdir().unwrap();
        let mut scratch = [1; 4096];
        let mut tiny = lease(root.path());
        tiny.bytes = NonZeroU64::MIN;
        assert!(matches!(
            Session::commit(OWNER, tiny, input(), &mut scratch),
            Err(Error::Quota)
        ));
        assert!(scratch.iter().all(|b| *b == 0));
        let mut expired = lease(root.path());
        expired.lifetime = Duration::ZERO;
        assert!(matches!(
            Session::commit(OWNER, expired, input(), &mut scratch),
            Err(Error::Expired)
        ));
        assert!(matches!(
            Session::commit(
                OWNER,
                lease(&root.path().join("missing")),
                input(),
                &mut scratch
            ),
            Err(Error::Io)
        ));
        assert!(matches!(
            Session::commit(OWNER, lease(root.path()), input(), &mut [0; 4]),
            Err(Error::Capacity)
        ));
        assert!(root.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn withdrawal_mid_visit_invalidates_future_reads() {
        for revoke in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let grant = lease(root.path());
            let revoked = grant.revoked.clone();
            let cancel = ShutdownToken::detached();
            let mut scratch = [1; 4096];
            let mut session = Session::commit(OWNER, grant, input(), &mut scratch).unwrap();
            let mut rows = 0;
            let result = session.visit(OWNER, &cancel, &mut scratch, |part| {
                if matches!(part, Part::Frame(_)) {
                    rows += 1;
                    if revoke {
                        revoked.request()
                    } else {
                        cancel.request()
                    }
                }
            });
            assert_eq!(
                result,
                Err(if revoke {
                    Error::Revoked
                } else {
                    Error::Cancelled
                })
            );
            assert_eq!(rows, 1);
            assert!(scratch.iter().all(|b| *b == 0));
            assert_eq!(session.sweep(), Err(Error::Released));
        }
    }

    #[test]
    fn failed_handoff_releases_original_run() {
        with_cut(Phase::Before, Capture::Record, 4 << 20, |cut| {
            let root = tempfile::tempdir().unwrap();
            let budget = Arc::new(MemoryArbitrator::with_policy(
                LOW,
                0.8,
                0.6,
                Box::new(NoOpPolicy),
            ));
            let cancel = ShutdownToken::detached();
            let schema = SchemaBuilder::new().with_field("label").build();
            let rows: Vec<_> = (0..100)
                .map(|_| Record::new(schema.clone(), vec![Value::string_unique(&"x".repeat(500))]))
                .collect();
            let snapshot = clinker_exec::executor::debugger::sample::Snapshot {
                completion: Ok(()),
                source: &AuthoredNodeAddress::new(&[], "orders"),
                revision: [0; 32],
                rows: &rows,
            };
            let resources = clinker_exec::executor::debugger::ingress::Resources {
                budget: budget.clone(),
                root: root.path(),
                cancel: cancel.clone(),
            };
            let mut scratch = [0; 4096];
            let input = RunPolicy::new(
                NonZeroUsize::MIN,
                PreviewPolicy::RecordsPerSource(NonZeroU64::new(101).unwrap()),
            )
            .capture_virtual_input(cut, snapshot, resources, &mut scratch)
            .unwrap();
            assert!(budget.cumulative_spill_bytes() > 0);
            cancel.request();
            assert!(matches!(
                Session::commit(OWNER, lease(root.path()), input, &mut scratch),
                Err(Error::Cancelled)
            ));
            assert_eq!(budget.consumer_count(), 0);
            assert_eq!(budget.cumulative_spill_bytes(), 0);
            assert_eq!(budget.sum_consumer_usage(), 0);
        })
    }
}

#[path = "debugger_support/golden.rs"]
mod golden;
