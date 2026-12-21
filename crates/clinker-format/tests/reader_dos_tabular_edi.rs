//! Pathological-input safety tests for CSV, fixed-width, HL7, X12, EDIFACT, and SWIFT readers.
//!
//! Companion to `reader_dos_json.rs` and `reader_dos_xml.rs`. Verifies that
//! oversized segments/blocks, truncated envelopes, malformed escapes, and
//! extreme field counts fail cleanly with `FormatError` rather than panicking
//! or exhausting memory.

use std::io::Cursor;

use clinker_format::csv::reader::{CsvReader, CsvReaderConfig};
use clinker_format::edifact::reader::{EdifactReader, EdifactReaderConfig};
use clinker_format::error::FormatError;
use clinker_format::fixed_width::reader::{FixedWidthReader, FixedWidthReaderConfig};
use clinker_format::hl7::reader::{Hl7Reader, Hl7ReaderConfig};
use clinker_format::schema::Column;
use clinker_format::swift::reader::{SwiftReader, SwiftReaderConfig};
use clinker_format::traits::FormatReader;
use clinker_format::x12::reader::{X12Reader, X12ReaderConfig};

fn drain<R: FormatReader>(reader: &mut R) -> Result<usize, FormatError> {
    reader.schema()?;
    let mut n = 0;
    while reader.next_record()?.is_some() {
        n += 1;
    }
    Ok(n)
}

#[test]
fn csv_unterminated_quote_and_truncated_input_fail_cleanly() {
    let data = b"a,b\n\"unterminated".to_vec();
    let mut reader = CsvReader::from_reader(Cursor::new(data), CsvReaderConfig::default());
    let unterminated = drain(&mut reader);
    assert!(
        unterminated.is_err(),
        "unterminated quoted CSV field must fail with FormatError, got {unterminated:?}"
    );

    let wide_row = format!("{}\n{}", "c", "v,".repeat(1024));
    let mut reader = CsvReader::from_reader(
        Cursor::new(wide_row.into_bytes()),
        CsvReaderConfig::default(),
    );
    let wide = drain(&mut reader);
    assert!(
        wide.is_err() || matches!(wide, Ok(1)),
        "wide row with mismatched column count must fail cleanly or emit 1 row, got {wide:?}"
    );
}

#[test]
fn fixed_width_short_line_and_bad_utf8_fail_cleanly() {
    use cxl::typecheck::Type;
    let cols = vec![
        Column {
            start: Some(0),
            width: Some(10),
            ..Column::bare("id", Type::String)
        },
        Column {
            start: Some(10),
            width: Some(10),
            ..Column::bare("name", Type::String)
        },
    ];
    let mut reader = FixedWidthReader::new(
        Cursor::new(vec![0xff, 0xfe, 0x0a]),
        cols,
        FixedWidthReaderConfig::default(),
    )
    .expect("layout is valid");
    let res = drain(&mut reader);
    assert!(
        res.is_err(),
        "invalid UTF-8 fixed-width line must return an error, got {res:?}"
    );
}

#[test]
fn hl7_oversized_segment_and_invalid_hex_escape_rejected() {
    let msh = "MSH|^~\\&|SEND|FAC|RCV|FAC|20240101||ADT^A01|MSG1|P|2.5\r";
    let huge = format!("{msh}{}", "A".repeat(256 * 1024 + 64));
    let mut reader = Hl7Reader::new(Cursor::new(huge.into_bytes()), Hl7ReaderConfig::default());
    match drain(&mut reader) {
        Err(FormatError::Hl7(_)) => {}
        other => panic!("expected Hl7 error on oversized segment, got {other:?}"),
    }

    let bad_hex = format!("{msh}PID|1||a\\XFF\\b\r");
    let mut reader = Hl7Reader::new(
        Cursor::new(bad_hex.into_bytes()),
        Hl7ReaderConfig::default(),
    );
    match drain(&mut reader) {
        Err(FormatError::Hl7(msg)) => assert!(msg.contains("invalid UTF-8"), "got: {msg}"),
        other => panic!("expected Hl7 invalid UTF-8 error on \\XFF\\, got {other:?}"),
    }
}

#[test]
fn x12_oversized_segment_and_truncated_envelope_rejected() {
    let isa = "ISA*00*          *00*          *ZZ*SENDER         \
               *ZZ*RECEIVER       *240101*1200*^*00501*000000001*0*P*:~";
    let huge = format!("{isa}{}", "A".repeat(64 * 1024 + 64));
    let mut reader = X12Reader::new(Cursor::new(huge.into_bytes()), X12ReaderConfig::default());
    match drain(&mut reader) {
        Err(FormatError::X12(_)) => {}
        other => panic!("expected X12 error on oversized segment, got {other:?}"),
    }

    let mut truncated = X12Reader::new(
        Cursor::new(isa.as_bytes().to_vec()),
        X12ReaderConfig::default(),
    );
    match drain(&mut truncated) {
        Err(FormatError::X12(_)) => {}
        other => panic!("expected X12 error on truncated interchange, got {other:?}"),
    }
}

#[test]
fn edifact_oversized_segment_and_truncated_interchange_rejected() {
    let huge = vec![b'A'; 64 * 1024 + 64];
    let mut reader = EdifactReader::new(Cursor::new(huge), EdifactReaderConfig::default());
    match drain(&mut reader) {
        Err(FormatError::Edifact(_)) => {}
        other => panic!("expected Edifact error on oversized segment, got {other:?}"),
    }

    let truncated = b"UNB+UNOA:1+S+R+240101:1200+1'".to_vec();
    let mut reader = EdifactReader::new(Cursor::new(truncated), EdifactReaderConfig::default());
    match drain(&mut reader) {
        Err(FormatError::Edifact(_)) => {}
        other => panic!("expected Edifact error on truncated interchange, got {other:?}"),
    }
}

#[test]
fn swift_oversized_block_and_unclosed_brace_rejected() {
    let mut unclosed = Vec::with_capacity(1024 * 1024 + 64);
    unclosed.extend_from_slice(b"{1:F01BANKBEBBAXXX0000000000}{4:\r\n");
    unclosed.resize(1024 * 1024 + 64, b'X');
    let mut reader = SwiftReader::new(Cursor::new(unclosed), SwiftReaderConfig::default());
    match drain(&mut reader) {
        Err(FormatError::Swift(_)) => {}
        other => panic!("expected Swift error on oversized/unclosed block, got {other:?}"),
    }
}
