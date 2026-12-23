#![cfg(feature = "debugger")]

use clinker_exec::executor::{DlqFailureStamp, debugger::transcript::*};
use clinker_record::{
    DocumentContext, DocumentId, EnvelopeRecord, FieldMetadata, Record, SchemaBuilder, Value,
    owned_storage::SharedStorage,
};
use std::sync::Arc;

const POS: Position = Position {
    sequence: 8,
    port: 2,
    parent: Some(3),
};
const SOURCE: Origin = Origin {
    source: 4,
    ordinal: 89,
};

fn document(section: &str) -> DocumentContext {
    DocumentContext::new(
        DocumentId::next(),
        Arc::from("batch.csv"),
        EnvelopeRecord::from_sections([(section.into(), Value::map([("n", Value::Integer(9))]))]),
    )
}

#[test]
fn fields_roles_document_grain_and_record_variables_round_trip() -> Result<(), Error> {
    let parent = document("head");
    let child = parent.child(DocumentId::next(), EnvelopeRecord::empty());
    let child_id = child.id();
    let mut record = Record::new(
        SchemaBuilder::new()
            .with_field("id")
            .with_field_meta(
                "$ck.id",
                FieldMetadata::SourceCorrelation {
                    source_field: "id".into(),
                },
            )
            .with_field_meta("$source.event_time", FieldMetadata::SourceEventTime)
            .with_field_meta("$reshape", FieldMetadata::ReshapeAudit)
            .build(),
        vec![
            Value::Integer(19),
            Value::Integer(17),
            Value::Integer(i64::MAX),
            Value::map([("prior", Value::Integer(17))]),
        ],
    );
    record
        .set_record_var("snapshot", Value::string_unique("new"))
        .unwrap();
    record.set_doc_ctx(SharedStorage::from_arc(Arc::new(child)));
    let mut frame = [0; 1024];
    let size = encode(&mut frame, POS, Event::Row(SOURCE, &record))?;
    let (pos, View::Row(origin, mut decoded)) = decode(&frame[..size])? else {
        panic!()
    };
    assert!(pos == POS && origin == SOURCE);
    assert_eq!(decoded.context.id, child_id);
    assert_eq!(decoded.context.grain, parent.id());
    assert_eq!(decoded.context.source_file, "batch.csv");
    let head = decoded.context.sections.next().unwrap();
    assert_eq!(head.name, "head");
    assert!(
        head.atoms
            .eq([Atom::Map(1), Atom::Key("n"), Atom::Integer(9)])
    );
    let field = decoded.fields.next().unwrap();
    assert!(field.role == Role::Plain && field.name == "id" && field.atoms.eq([Atom::Integer(19)]));
    let key = decoded.fields.next().unwrap();
    assert!(key.role == Role::SourceCorrelation("id") && key.atoms.eq([Atom::Integer(17)]));
    let time = decoded.fields.next().unwrap();
    assert!(time.role == Role::SourceEventTime && time.atoms.eq([Atom::Integer(i64::MAX)]));
    let audit = decoded.fields.next().unwrap();
    assert!(
        audit.role == Role::ReshapeAudit
            && audit
                .atoms
                .eq([Atom::Map(1), Atom::Key("prior"), Atom::Integer(17)])
    );
    assert!(decoded.fields.next().is_none());
    let var = decoded.variables.next().unwrap();
    assert!(var.name == "snapshot" && var.atoms.eq([Atom::String("new")]));
    Ok(())
}

#[test]
fn structural_close_retains_both_documents_and_original_failure() -> Result<(), Error> {
    let open = document("head");
    let close = document("trailer");
    let mut row = Record::new(
        SchemaBuilder::new().with_field("a").build(),
        vec![Value::Bool(false)],
    );
    let open_id = open.id();
    let mut frame = [0; 1024];
    let len = encode(&mut frame, POS, Event::Open(&open))?;
    assert!(matches!(decode(&frame[..len])?,(_,View::Open(c)) if c.id==open_id));
    let len = encode(&mut frame, POS, Event::Close(&close))?;
    assert!(matches!(decode(&frame[..len])?,(_,View::Close(c)) if c.id==close.id()));
    row.set_doc_ctx(SharedStorage::from_arc(Arc::new(open)));
    let stamp = DlqFailureStamp::now();
    let size = encode(
        &mut frame,
        POS,
        Event::StructuralReject {
            close: &close,
            origin: SOURCE,
            record: &row,
            message: "count mismatch",
            stamp: &stamp,
        },
    )?;
    let (_, View::StructuralReject(mut ctx, origin, row, fail)) = decode(&frame[..size])? else {
        panic!()
    };
    assert_eq!(ctx.id, close.id());
    assert_eq!(ctx.sections.next().unwrap().name, "trailer");
    assert_eq!(row.context.id, open_id);
    assert!(origin == SOURCE);
    assert_eq!(fail.message, "count mismatch");
    assert_eq!(fail.id, *stamp.id().as_bytes());
    assert_eq!(fail.trigger, *stamp.trigger_id().as_bytes());
    assert_eq!(
        (fail.seconds, fail.nanos),
        (stamp.at().timestamp(), stamp.at().timestamp_subsec_nanos())
    );
    Ok(())
}

#[test]
fn framing_is_versioned_exact_and_fails_closed() -> Result<(), Error> {
    let mut frame = [0; 128];
    let size = encode(&mut frame, POS, Event::Dropped(SOURCE))?;
    assert_eq!(&frame[..14], b"CLDF\x03\x00\x07\0\0\0\0\0\0\0");
    assert_eq!(&frame[14..21], &[8, 2, 1, 3, 4, 4, 89]);
    assert_eq!(&frame[21..size], blake3::hash(&frame[..21]).as_bytes());
    assert!(matches!(decode(&frame[..size])?,(pos,View::Dropped(src)) if pos==POS && src==SOURCE));
    for len in 0..size {
        assert!(decode(&frame[..len]).is_err());
    }
    assert!(matches!(decode(&frame[..size + 1]), Err(Error::Invalid)));
    frame[4] = 2;
    assert!(matches!(decode(&frame[..size]), Err(Error::Version)));
    frame[4] = VERSION as u8;
    frame[18] ^= 1;
    assert!(matches!(decode(&frame[..size]), Err(Error::Checksum)));
    let n = encode(
        &mut frame,
        POS,
        Event::Rejected(SOURCE, RejectCause::ConversionFailed, "bad value"),
    )?;
    assert!(
        matches!(decode(&frame[..n])?,(_,View::Rejected(src,RejectCause::ConversionFailed,"bad value")) if src==SOURCE)
    );
    let mut tiny = vec![255; n - 1];
    assert_eq!(
        encode(
            &mut tiny,
            POS,
            Event::Rejected(SOURCE, RejectCause::ConversionFailed, "bad value")
        ),
        Err(Error::Capacity)
    );
    assert!(tiny.iter().all(|b| *b == 0));
    assert_eq!(
        encode(
            &mut frame,
            Position {
                parent: Some(8),
                ..POS
            },
            Event::Dropped(SOURCE)
        ),
        Err(Error::Invalid)
    );
    assert_eq!(
        encode(
            &mut frame,
            POS,
            Event::Dropped(Origin {
                ordinal: 0,
                ..SOURCE
            })
        ),
        Err(Error::Invalid)
    );
    assert_eq!(frame, [0; 128]);
    Ok(())
}

#[test]
fn joined_rows_need_two_earlier_events() -> Result<(), Error> {
    let record = Record::new(
        SchemaBuilder::new().with_field("a").build(),
        vec![Value::Integer(1)],
    );
    let mut frame = [0; 256];
    // The same source row can occur on both sides, with distinct immediate events.
    let size = encode(&mut frame, POS, Event::Joined(SOURCE, SOURCE, 5, &record))?;
    let (position, View::Row(driver, row)) = decode(&frame[..size])? else {
        panic!()
    };
    assert!(driver == SOURCE && row.lookup == Some(SOURCE));
    assert_eq!(position.parent, Some(3));
    assert_eq!(row.lookup_parent, Some(5));
    // Preserve framing and checksum while changing just the lookup sequence.
    // Position, Joined tag and two two-byte origins precede the sequence.
    assert_eq!(frame[23], 5);
    frame[23] = 8;
    let hash = blake3::hash(&frame[..size - 32]);
    frame[size - 32..size].copy_from_slice(hash.as_bytes());
    assert!(matches!(decode(&frame[..size]), Err(Error::Invalid)));
    for (position, parent) in [
        (POS, 8),
        (POS, 9),
        (
            Position {
                parent: None,
                ..POS
            },
            1,
        ),
    ] {
        assert_eq!(
            encode(
                &mut frame,
                position,
                Event::Joined(SOURCE, SOURCE, parent, &record)
            ),
            Err(Error::Invalid)
        );
        assert!(frame.iter().all(|b| *b == 0));
    }
    Ok(())
}
