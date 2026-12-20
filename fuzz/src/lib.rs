//! Reusable byte-slice fuzzing targets for Clinker's parser and reader surfaces.
//!
//! These entrypoints are shared between the offline deterministic smoke test
//! (`tests/corpus_and_mutation_smoke.rs`) and the standalone online libFuzzer
//! crate under `cargo-fuzz/`. Every target must terminate in bounded work and
//! must never panic on arbitrary bytes.

use std::io::Cursor;

use clinker_format::csv::reader::{CsvReader, CsvReaderConfig};
use clinker_format::edifact::reader::{EdifactReader, EdifactReaderConfig};
use clinker_format::envelope::EnvelopeConfig;
use clinker_format::fixed_width::reader::{FixedWidthReader, FixedWidthReaderConfig};
use clinker_format::hl7::reader::{Hl7Reader, Hl7ReaderConfig};
use clinker_format::json::reader::{JsonMode, JsonReader, JsonReaderConfig};
use clinker_format::schema::Column;
use clinker_format::swift::reader::{SwiftReader, SwiftReaderConfig};
use clinker_format::traits::FormatReader;
use clinker_format::x12::reader::{X12Reader, X12ReaderConfig};
use clinker_format::xml::reader::{XmlReader, XmlReaderConfig};
use clinker_record::Record;
use cxl::lexer::{Lexer, Span};
use cxl::parser::Parser;
use cxl::resolve::pass::resolve_program;
use cxl::typecheck::{AggregateMode, QualifiedField, Row, Type, type_check_with_mode};
use indexmap::IndexMap;

/// Upper bound on records drained from any reader per fuzz input so a crafted
/// or fan-out-heavy document cannot hang a fuzz iteration.
const MAX_RECORDS_PER_INPUT: usize = 128;

/// Sample column names exposed when resolving and type-checking fuzzed CXL.
const CXL_SAMPLE_FIELDS: &[&str] = &["id", "name", "amount", "flag", "date", "items"];

/// Drain at most [`MAX_RECORDS_PER_INPUT`] records from `reader`, exercising
/// schema discovery, optional envelope pre-scan, record iteration, and event
/// queue drainage without panicking or looping indefinitely.
fn drain_reader<R: FormatReader>(reader: &mut R, prepare_env: bool) -> Option<Record> {
    if prepare_env {
        let _ = reader.prepare_document(&EnvelopeConfig::default());
    }
    let _ = reader.schema();
    let mut last = None;
    for _ in 0..MAX_RECORDS_PER_INPUT {
        match reader.next_record() {
            Ok(Some(record)) => {
                let _ = reader.take_envelope_events();
                last = Some(record);
            }
            Ok(None) | Err(_) => break,
        }
    }
    let _ = reader.take_envelope_events();
    last
}

/// Fuzz Clinker's YAML loader and pipeline config parser on arbitrary bytes.
pub fn fuzz_yaml_config(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let _ = clinker_plan::yaml::from_str::<serde_json::Value>(text);
    // Known issue: `clinker_plan::config::parse_config` currently trips a
    // `debug_assert!(!yaml.contains('\0'))` in
    // `crates/clinker-plan/src/config/error.rs:112` (and silently rewrites NUL
    // bytes during `$$` escaping in release builds). Keep fuzzing
    // `yaml::from_str` with NUL bytes while guarding `parse_config` until that
    // function rejects or escapes NUL bytes properly.
    if !text.contains('\0') {
        let _ = clinker_plan::config::parse_config(text);
    }
}

/// Fuzz the CXL lexer, parser, AST builder, resolver, and type checker.
pub fn fuzz_cxl_pipeline(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let _tokens = Lexer::tokenize(text);
    let _module = Parser::parse_module(text);
    let parsed = Parser::parse(text);

    if let Ok(resolved) = resolve_program(parsed.ast, CXL_SAMPLE_FIELDS, parsed.node_count) {
        let mut declared = IndexMap::new();
        declared.insert(QualifiedField::bare("id"), Type::Int);
        declared.insert(QualifiedField::bare("name"), Type::String);
        declared.insert(QualifiedField::bare("amount"), Type::Decimal);
        declared.insert(QualifiedField::bare("flag"), Type::Bool);
        declared.insert(QualifiedField::bare("date"), Type::Date);
        declared.insert(QualifiedField::bare("items"), Type::Array);
        let row = Row::closed(declared, Span::new(0, 0));
        let mode = if data.first().is_some_and(|b| b & 1 == 1) {
            AggregateMode::GroupBy {
                group_by_fields: std::collections::HashSet::from(["name".to_string()]),
            }
        } else {
            AggregateMode::Row
        };
        let _ = type_check_with_mode(resolved, &row, mode);
    }
}

/// Fuzz HL7, X12, EDIFACT, and SWIFT streaming readers with bounded iteration.
pub fn fuzz_edi_readers(data: &[u8]) {
    let mut hl7 = Hl7Reader::new(Cursor::new(data), Hl7ReaderConfig::default());
    let _ = drain_reader(&mut hl7, true);

    let mut x12 = X12Reader::new(Cursor::new(data), X12ReaderConfig::default());
    let _ = drain_reader(&mut x12, true);

    let mut edifact = EdifactReader::new(Cursor::new(data), EdifactReaderConfig::default());
    let _ = drain_reader(&mut edifact, true);

    let mut swift = SwiftReader::new(Cursor::new(data), SwiftReaderConfig::default());
    let _ = drain_reader(&mut swift, true);
}

/// Fuzz CSV, fixed-width, JSON, and XML streaming readers with bounded iteration.
pub fn fuzz_tabular_structured_readers(data: &[u8]) {
    let mut csv_header = CsvReader::from_reader(Cursor::new(data), CsvReaderConfig::default());
    let _ = drain_reader(&mut csv_header, false);

    let mut csv_headless = CsvReader::from_reader(
        Cursor::new(data),
        CsvReaderConfig {
            has_header: false,
            ..CsvReaderConfig::default()
        },
    );
    let _ = drain_reader(&mut csv_headless, false);

    let fw_columns = vec![
        Column {
            start: Some(0),
            width: Some(4),
            ..Column::bare("id", Type::Int)
        },
        Column {
            start: Some(4),
            width: Some(8),
            ..Column::bare("name", Type::String)
        },
        Column {
            start: Some(12),
            width: Some(8),
            ..Column::bare("amount", Type::Float)
        },
    ];
    if let Ok(mut fw) = FixedWidthReader::new(
        Cursor::new(data),
        fw_columns,
        FixedWidthReaderConfig::default(),
    ) {
        let _ = drain_reader(&mut fw, false);
    }

    let bytes = data.to_vec();
    if let Ok(mut json_auto) =
        JsonReader::from_reader(Cursor::new(bytes.clone()), JsonReaderConfig::default())
    {
        let _ = drain_reader(&mut json_auto, false);
    }
    if let Ok(mut json_ndjson) = JsonReader::from_reader(
        Cursor::new(bytes.clone()),
        JsonReaderConfig {
            format: Some(JsonMode::Ndjson),
            ..JsonReaderConfig::default()
        },
    ) {
        let _ = drain_reader(&mut json_ndjson, false);
    }
    if let Ok(mut json_array) = JsonReader::from_reader(
        Cursor::new(bytes.clone()),
        JsonReaderConfig {
            format: Some(JsonMode::Array),
            ..JsonReaderConfig::default()
        },
    ) {
        let _ = drain_reader(&mut json_array, false);
    }

    if let Ok(mut xml_default) =
        XmlReader::from_reader(Cursor::new(bytes.clone()), XmlReaderConfig::default())
    {
        let _ = drain_reader(&mut xml_default, false);
    }
    if let Ok(mut xml_path) = XmlReader::from_reader(
        Cursor::new(bytes),
        XmlReaderConfig {
            record_path: Some("Root/Item".into()),
            ..XmlReaderConfig::default()
        },
    ) {
        let _ = drain_reader(&mut xml_path, false);
    }
}
