#![cfg(feature = "debugger")]

use clinker_exec::executor::{PreviewPolicy, RunPolicy, debugger::Stop};
use clinker_plan::{
    CompileContext,
    config::{composition::AuthoredNodeAddress, parse_config},
    plan::debugger::{Selector, cut::*},
};
use std::num::{NonZeroU64, NonZeroUsize};

const PIPELINE: &str = r#"
pipeline: { name: preview }
nodes:
  - type: source
    name: a
    config: { name: a, type: csv, path: a.csv, schema: [{ name: id, type: int }] }
  - type: source
    name: b
    config: { name: b, type: csv, path: b.csv, schema: [{ name: id, type: int }] }
  - type: merge
    name: both
    inputs: [a,b]
    config: {}
  - type: sink
    name: out
    input: both
    config: { name: out, type: csv, path: out.csv }
"#;

#[test]
fn publishing_and_config_only_are_refused_and_charges_fail_closed() {
    let plan = parse_config(PIPELINE)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    let variables = Default::default();
    let observed = plan.debug_observation_identity(&variables).unwrap();
    let address = |name| AuthoredNodeAddress::new(&[], name);
    let policy = Policy {
        virtual_inputs: vec![address("a"), address("b")],
    };
    let two = NonZeroU64::new(2).unwrap();
    let cut = || {
        plan.preview_cut(Request {
            variables: &variables,
            observed: &observed,
            policy: &policy,
            target: Selector {
                address: address("both"),
                port: None,
            },
            phase: Phase::Before,
            capture: Capture::Sample,
            limits: Limits {
                sources: two,
                scan: two,
                rows: two,
                bytes: two,
            },
        })
        .unwrap()
    };
    let admit = |preview| RunPolicy::new(NonZeroUsize::MIN, preview).admit_debug_cut(cut());
    assert!(matches!(
        admit(PreviewPolicy::Disabled),
        Err(Stop::Publishing)
    ));
    assert!(matches!(
        admit(PreviewPolicy::ConfigOnly),
        Err(Stop::ConfigOnly)
    ));
    let bounded = || admit(PreviewPolicy::RecordsPerSource(NonZeroU64::MIN)).unwrap();
    let mut shared = bounded();
    let [a, b] = shared.cut().steps() else {
        panic!()
    };
    let (Operation::Virtual(a), Operation::Virtual(b)) = (&a.operation, &b.operation) else {
        panic!()
    };
    let (a, b) = (*a, *b);
    shared.charge_read(a).unwrap();
    shared.charge_read(b).unwrap();
    assert_eq!(shared.charge_read(a), Err(Stop::Scan));
    assert_eq!(shared.charge_event(two), Err(Stop::Scan));
    let mut single = bounded();
    single.charge_read(a).unwrap();
    assert_eq!(single.charge_read(a), Err(Stop::Source));
    assert_eq!(single.charge_read(b), Err(Stop::Source));
    let mut bytes = bounded();
    bytes.charge_event(two).unwrap();
    assert_eq!(bytes.charge_event(NonZeroU64::MAX), Err(Stop::Bytes));
    assert_eq!(bytes.stopped(), Some(Stop::Bytes));
    let mut rows = bounded();
    rows.charge_event(NonZeroU64::MIN).unwrap();
    rows.charge_event(NonZeroU64::MIN).unwrap();
    assert_eq!(rows.charge_event(two), Err(Stop::Rows));
}

#[test]
fn display_is_bounded_by_terminal_grants_and_never_includes_engine_metadata() {
    use clinker_exec::executor::debugger::display::{DisplayError, Grant};
    use clinker_record::{FieldMetadata, Record, SchemaBuilder, Value};
    let plan = parse_config(PIPELINE)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    let variables = Default::default();
    let observed = plan.debug_observation_identity(&variables).unwrap();
    let address = |name| AuthoredNodeAddress::new(&[], name);
    let policy = Policy {
        virtual_inputs: vec![address("a"), address("b")],
    };
    let two = NonZeroU64::new(2).unwrap();
    let admit = |bytes| {
        let cut = plan
            .preview_cut(Request {
                variables: &variables,
                observed: &observed,
                policy: &policy,
                target: Selector {
                    address: address("both"),
                    port: None,
                },
                phase: Phase::Before,
                capture: Capture::Sample,
                limits: Limits {
                    sources: two,
                    scan: two,
                    rows: two,
                    bytes,
                },
            })
            .unwrap();
        RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::RecordsPerSource(two))
            .admit_debug_cut(cut)
            .unwrap()
    };
    let mut session = admit(1024.try_into().unwrap());
    let schema = SchemaBuilder::new()
        .with_field("id")
        .with_field("extra")
        .with_field_meta("$source.file", FieldMetadata::SourceFile)
        .build();
    let mut record = Record::new(
        schema,
        vec![
            Value::Integer(i64::MAX),
            Value::string_unique("private"),
            Value::string_unique("path"),
        ],
    );
    record
        .set_record_var("token", Value::string_unique("secret"))
        .unwrap();
    let grants = [
        Grant {
            terminal: 0,
            field: "id",
        },
        Grant {
            terminal: 0,
            field: "extra",
        },
        Grant {
            terminal: 0,
            field: "$source.file",
        },
    ];
    let mut scratch = [0; 512];
    let mut short = [0; 32];
    assert!(matches!(
        session.project_sample(2, &record, &grants, &mut scratch),
        Err(DisplayError::Unavailable)
    ));
    assert!(matches!(
        session.project_sample(0, &record, &grants, &mut short),
        Err(DisplayError::Buffer)
    ));
    assert_eq!(short, [0; 32]);
    assert_eq!(
        session
            .project_sample(1, &record, &grants, &mut scratch)
            .unwrap()
            .json(),
        br#"{"version":1,"terminal":1,"cells":[{"status":"redacted","name":"id"}]}"#
    );
    let shown = session
        .project_sample(0, &record, &grants, &mut scratch)
        .unwrap();
    assert_eq!(shown.json(),br#"{"version":1,"terminal":0,"cells":[{"status":"value","name":"id","kind":"int","value":"9223372036854775807"}]}"#);
    let bytes = shown.json().len() as u64;
    assert!(matches!(
        session.project_sample(0, &record, &grants, &mut scratch),
        Err(DisplayError::Stopped(Stop::Rows))
    ));
    let mut exact = admit(bytes.try_into().unwrap());
    exact
        .project_sample(0, &record, &grants, &mut scratch)
        .unwrap();
    assert!(matches!(
        exact.project_sample(0, &record, &grants, &mut scratch),
        Err(DisplayError::Stopped(Stop::Bytes))
    ));
    let mut small = admit((bytes - 1).try_into().unwrap());
    assert!(matches!(
        small.project_sample(0, &record, &grants, &mut scratch),
        Err(DisplayError::Stopped(Stop::Bytes))
    ));
    assert!(scratch[..bytes as usize - 1].iter().all(|byte| *byte == 0));
    assert_eq!(small.charge_event(two), Err(Stop::Bytes));
    let mut denied = admit(1024.try_into().unwrap());
    assert_eq!(
        denied
            .project_sample(0, &record, &[], &mut scratch)
            .unwrap()
            .json(),
        br#"{"version":1,"terminal":0,"cells":[{"status":"redacted","name":"id"}]}"#
    );
    let shadow = Record::new(
        SchemaBuilder::new()
            .with_field_meta("id", FieldMetadata::SourceName)
            .build(),
        vec![Value::string_unique("secret")],
    );
    assert_eq!(
        denied
            .project_sample(0, &shadow, &grants, &mut scratch)
            .unwrap()
            .json(),
        br#"{"version":1,"terminal":0,"cells":[{"status":"redacted","name":"id"}]}"#
    );
}

#[test]
fn selected_route_port_hides_other_outputs_and_containers_do_not_expand() {
    use clinker_exec::executor::debugger::display::{DisplayError, Grant};
    use clinker_plan::plan::debugger::Port;
    use clinker_record::{Record, SchemaBuilder, Value, owned_storage::OwnedValues};
    let yaml = r#"
pipeline: { name: route_sample }
nodes:
  - type: source
    name: src
    config: { name: src, type: csv, path: src.csv, schema: [{ name: id, type: int }, { name: label, type: string }] }
  - type: route
    name: split
    input: src
    config:
      mode: exclusive
      conditions: { big: 'id > 10' }
      default: small
  - type: sink
    name: out
    input: split.small
    config: { name: out, type: csv, path: out.csv }
"#;
    let plan = parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    let variables = Default::default();
    let observed = plan.debug_observation_identity(&variables).unwrap();
    let policy = Policy {
        virtual_inputs: vec![AuthoredNodeAddress::new(&[], "src")],
    };
    let one = NonZeroU64::MIN;
    let cut = plan
        .preview_cut(Request {
            variables: &variables,
            observed: &observed,
            policy: &policy,
            target: Selector {
                address: AuthoredNodeAddress::new(&[], "split"),
                port: Some(Port::Output("small".into())),
            },
            phase: Phase::After,
            capture: Capture::Sample,
            limits: Limits {
                sources: one,
                scan: one,
                rows: 3.try_into().unwrap(),
                bytes: 1024.try_into().unwrap(),
            },
        })
        .unwrap();
    let mut session = RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::RecordsPerSource(one))
        .admit_debug_cut(cut)
        .unwrap();
    let grants = [
        Grant {
            terminal: 0,
            field: "id",
        },
        Grant {
            terminal: 1,
            field: "id",
        },
        Grant {
            terminal: 1,
            field: "label",
        },
    ];
    let mut scratch = [0; 512];
    let partial = Record::new(
        SchemaBuilder::new().with_field("id").build(),
        vec![Value::Null],
    );
    assert!(matches!(
        session.project_sample(0, &partial, &grants, &mut scratch),
        Err(DisplayError::Unavailable)
    ));
    assert_eq!(session.project_sample(1,&partial,&grants,&mut scratch).unwrap().json(),
        br#"{"version":1,"terminal":1,"cells":[{"status":"value","name":"id","kind":"null","value":null},{"status":"missing","name":"label"}]}"#);
    let mut row = Record::new(
        SchemaBuilder::new()
            .with_field("id")
            .with_field("label")
            .build(),
        vec![
            Value::Integer(1),
            Value::Array(OwnedValues::from_vec(vec![Value::string_unique(
                "nested-secret",
            )])),
        ],
    );
    assert_eq!(session.project_sample(1,&row,&grants,&mut scratch).unwrap().json(),
        br#"{"version":1,"terminal":1,"cells":[{"status":"value","name":"id","kind":"int","value":"1"},{"status":"omitted","name":"label"}]}"#);
    row.set("label", Value::string_unique("Δ\n\""));
    let json = session
        .project_sample(1, &row, &grants, &mut scratch)
        .unwrap();
    let decoded: serde_json::Value = serde_json::from_slice(json.json()).unwrap();
    assert_eq!(decoded["cells"][1]["value"], "Δ\n\"");
}

mod batches {
    use super::*;
    use clinker_exec::executor::debugger::{
        display::Grant,
        sample::{End, Failure, Manifest, ReadFailure, Sample, Snapshot},
    };
    use clinker_exec::pipeline::shutdown::ShutdownToken;
    use clinker_record::{Record, SchemaBuilder, Value};

    fn address(name: &str) -> AuthoredNodeAddress {
        AuthoredNodeAddress::new(&[], name)
    }
    fn row(id: i64) -> Record {
        Record::new(
            SchemaBuilder::new().with_field("id").build(),
            vec![Value::Integer(id)],
        )
    }
    fn nz(n: u64) -> NonZeroU64 {
        n.try_into().unwrap()
    }

    fn capture<'a>(
        rows: u64,
        scan: u64,
        per_source: u64,
        bytes: u64,
        storage: &'a mut [u8],
    ) -> Sample<'a> {
        batch(rows, scan, per_source, bytes, storage, [Ok(()); 2]).unwrap()
    }

    fn batch<'a>(
        rows: u64,
        scan: u64,
        per_source: u64,
        bytes: u64,
        storage: &'a mut [u8],
        completion: [Result<(), ReadFailure>; 2],
    ) -> Result<Sample<'a>, Failure> {
        let plan = parse_config(PIPELINE)
            .unwrap()
            .compile(&CompileContext::default())
            .unwrap();
        let variables = Default::default();
        let observed = plan.debug_observation_identity(&variables).unwrap();
        let policy = Policy {
            virtual_inputs: vec![address("a"), address("b")],
        };
        let cut = plan
            .preview_cut(Request {
                variables: &variables,
                observed: &observed,
                policy: &policy,
                target: Selector {
                    address: address("both"),
                    port: None,
                },
                phase: Phase::Before,
                capture: Capture::Sample,
                limits: Limits {
                    sources: nz(2),
                    scan: nz(scan),
                    rows: nz(rows),
                    bytes: nz(bytes),
                },
            })
            .unwrap();
        let inputs = [
            Snapshot {
                completion: completion[0],
                source: &address("a"),
                revision: [1; 32],
                rows: &[row(17)],
            },
            Snapshot {
                completion: completion[1],
                source: &address("b"),
                revision: [2; 32],
                rows: &[row(999)],
            },
        ];
        RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(nz(per_source)),
        )
        .sample_virtual_inputs(
            cut,
            &inputs,
            &[Grant {
                terminal: 0,
                field: "id",
            }],
            storage,
            &ShutdownToken::detached(),
        )
    }

    #[test]
    fn failed_arm_discards_earlier_rows_and_each_retry_is_deterministic() {
        let mut storage = [0; 512];
        let expected = capture(3, 4, 2, 512, &mut storage).checksum();
        for index in [0, 1] {
            for failure in [ReadFailure::Source, ReadFailure::Incomplete] {
                storage.fill(0);
                let mut completion = [Ok(()); 2];
                completion[index] = Err(failure);
                assert_eq!(
                    batch(3, 4, 2, 512, &mut storage, completion).err(),
                    Some(Failure::Read(failure))
                );
                assert_eq!(storage, [0; 512]);
                let limited = batch(3, 3, 2, 512, &mut storage, [Ok(()), Err(failure)]).unwrap();
                assert_eq!(limited.manifest().end, End::ScanLimit);
                assert_eq!(limited.manifest().exhausted, 1);
                assert_eq!(capture(3, 4, 2, 512, &mut storage).checksum(), expected);
            }
        }
    }

    #[test]
    fn explicit_eof_per_arm_and_versioned_integrity() {
        let mut storage = [0; 512];
        let sample = capture(3, 4, 2, 512, &mut storage);
        let m = sample.manifest();
        assert_eq!(m.end, End::SnapshotsExhausted);
        assert_eq!(
            (m.inputs, m.exhausted, m.reads, m.observed, m.retained),
            (2, 2, 4, 2, 2)
        );
        assert!(m.restricted && m.before);
        assert_eq!(m.selector.address, address("both"));
        assert_eq!(sample.rows(),br#"{"version":1,"terminal":0,"cells":[{"status":"value","name":"id","kind":"int","value":"17"}]}
{"version":1,"terminal":1,"cells":[{"status":"redacted","name":"id"}]}
"#);
        let mut restored: Manifest =
            serde_json::from_slice(&serde_json::to_vec(m).unwrap()).unwrap();
        let checksum = sample.checksum();
        crate::golden::check(
            &mut restored,
            |m| &mut m.engine,
            b"clinker.display.v1\0",
            Some(sample.rows()),
            checksum,
            "ae35cc15e8050cbde5be9d8f5df5c75fd0c3c909344a518d43ead3bf24995f10",
        );
        assert_eq!(m.source_limit, 2);
        assert_eq!(m.buffer_limit, 512);
        assert_eq!(
            (m.per_source_limit, m.scan_limit, m.row_limit, m.byte_limit),
            (2, 4, 3, 512)
        );
        assert_eq!(restored.snapshots, m.snapshots);
        assert!(restored.verify(sample.rows(), checksum));
        assert!(!restored.verify(&sample.rows()[1..], checksum));
        let mut corrupt = sample.rows().to_vec();
        corrupt[0] ^= 1;
        assert!(!restored.verify(&corrupt, checksum));
        restored.exhausted = 1;
        assert!(!restored.verify(sample.rows(), checksum));
        restored.exhausted = 2;
        restored.version += 1;
        assert!(!restored.verify(sample.rows(), checksum));
        restored.version -= 1;
        restored.engine.push('x');
        assert!(!restored.verify(sample.rows(), checksum));
    }

    #[test]
    fn limits_never_prove_end_even_when_all_rows_were_seen() {
        let mut storage = [0; 512];
        let whole = capture(5, 5, 5, 512, &mut storage);
        let size = whole.rows().len();
        let first = whole.rows().iter().position(|byte| *byte == b'\n').unwrap() + 1;
        for (rows, scan, source, bytes, capacity, end, counts) in [
            (2, 5, 5, 512, 512, End::RowLimit, (3, 2, 2, 1)),
            (3, 3, 5, 512, 512, End::ScanLimit, (3, 2, 2, 1)),
            (3, 5, 1, 512, 512, End::SourceLimit, (1, 1, 1, 0)),
            (3, 5, 5, size, 512, End::ByteLimit, (3, 2, 2, 1)),
            (3, 5, 5, size - 1, 512, End::ByteLimit, (3, 2, 1, 1)),
            (3, 5, 5, 512, size - 1, End::BufferLimit, (3, 2, 1, 1)),
            (3, 5, 5, 512, 0, End::BufferLimit, (0, 0, 0, 0)),
        ] {
            let sample = capture(rows, scan, source, bytes as u64, &mut storage[..capacity]);
            let m = sample.manifest();
            assert_eq!(m.end, end);
            assert_eq!((m.reads, m.observed, m.retained, m.exhausted), counts);
            assert_eq!(m.bytes as usize, [0, first, size][m.retained as usize]);
            assert!(m.verify(sample.rows(), sample.checksum()));
            assert_eq!(m.restricted, m.retained == 2);
        }
    }

    #[test]
    fn cancellation_wrong_bindings_and_intervening_dispatch_never_yield_batches() {
        let yaml=PIPELINE.replace("  - type: merge", "  - type: transform\n    name: add\n    input: a\n    config: { cxl: 'emit id = id + 1' }\n  - type: merge").replace("[a,b]","[add,b]");
        let plan = parse_config(&yaml)
            .unwrap()
            .compile(&CompileContext::default())
            .unwrap();
        let variables = Default::default();
        let observed = plan.debug_observation_identity(&variables).unwrap();
        let policy = Policy {
            virtual_inputs: vec![address("a"), address("b")],
        };
        let make = |name, phase, capture| {
            plan.preview_cut(Request {
                variables: &variables,
                observed: &observed,
                policy: &policy,
                target: Selector {
                    address: address(name),
                    port: None,
                },
                phase,
                capture,
                limits: Limits {
                    sources: nz(2),
                    scan: nz(3),
                    rows: nz(3),
                    bytes: nz(512),
                },
            })
            .unwrap()
        };
        let run = RunPolicy::new(NonZeroUsize::MIN, PreviewPolicy::RecordsPerSource(nz(3)));
        let a = [Snapshot {
            completion: Ok(()),
            source: &address("a"),
            revision: [1; 32],
            rows: &[],
        }];
        let b = [Snapshot {
            completion: Ok(()),
            source: &address("b"),
            revision: [1; 32],
            rows: &[row(3)],
        }];
        let token = ShutdownToken::detached();
        let mut storage = [0; 512];
        for (cut, inputs, expected) in [
            (
                make("add", Phase::Before, Capture::Sample),
                b.as_slice(),
                Failure::Binding,
            ),
            (
                make("add", Phase::Before, Capture::Sample),
                &[],
                Failure::Binding,
            ),
            (
                make("add", Phase::Before, Capture::Record),
                a.as_slice(),
                Failure::Unsupported,
            ),
            (
                make("add", Phase::After, Capture::Sample),
                a.as_slice(),
                Failure::Unsupported,
            ),
            (
                make("both", Phase::Before, Capture::Sample),
                a.as_slice(),
                Failure::Unsupported,
            ),
        ] {
            assert_eq!(
                run.sample_virtual_inputs(cut, inputs, &[], &mut storage, &token)
                    .err(),
                Some(expected)
            );
        }
        let sample = run
            .sample_virtual_inputs(
                make("a", Phase::After, Capture::Sample),
                &a,
                &[],
                &mut storage,
                &token,
            )
            .unwrap();
        assert_eq!(sample.manifest().end, End::SnapshotsExhausted);
        assert_eq!(sample.manifest().reads, 1);
        assert!(sample.rows().is_empty());
        token.request();
        assert_eq!(
            run.sample_virtual_inputs(
                make("add", Phase::Before, Capture::Sample),
                &a,
                &[],
                &mut storage,
                &token
            )
            .err(),
            Some(Failure::Cancelled)
        );
    }
}

#[path = "debugger_support/golden.rs"]
mod golden;
