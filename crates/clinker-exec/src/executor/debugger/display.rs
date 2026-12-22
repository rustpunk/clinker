//! Display-only debugger data. A projection of a supplied record is never
//! a replay capsule, proof of execution, telemetry, lineage or restart state.

use super::{Admission, Stop};
use clinker_plan::plan::Row;
use clinker_record::{Record, Value};
use serde::ser::{Serialize, SerializeSeq, Serializer};
use std::num::NonZeroU64;

/// Format of a single display row, independent of executable transcripts.
pub const SAMPLE_VERSION: u16 = 1;

/// Host-authorized display of a scalar on one particular terminal.
/// Grant only after checking the user, workspace and selected boundary.
pub struct Grant<'a> {
    /// Index into the selected cut's ordered terminals.
    pub terminal: usize,
    /// Exact, case-sensitive authored name.
    pub field: &'a str,
}

/// A complete JSON row in caller-owned storage. No event or snapshot
/// completeness is implied. Treat the returned bytes as private user data.
pub struct SampleRow<'a> {
    data: &'a [u8],
    restricted: bool,
}

impl SampleRow<'_> {
    /// UTF-8 JSON with the version, terminal ordinal and ordered cells.
    pub fn json(&self) -> &[u8] {
        self.data
    }
    /// Whether any displayed cell was masked or omitted.
    pub fn restricted(&self) -> bool {
        self.restricted
    }
}

/// Failure to project one display row. A small caller buffer can be retried
/// without charging the row. A stopped admission cannot be resumed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisplayError {
    /// This terminal is absent or hidden in the current selection.
    Unavailable,
    /// More caller-owned scratch space is required.
    Buffer,
    /// A logical limit was reached or the admission already stopped.
    Stopped(Stop),
}

#[derive(serde::Serialize)]
struct Display<'a> {
    version: u16,
    terminal: usize,
    cells: Cells<'a>,
}

struct Cells<'a> {
    row: &'a Row,
    record: &'a Record,
    terminal: usize,
    grants: &'a [Grant<'a>],
    restricted: &'a std::cell::Cell<bool>,
}

#[derive(serde::Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(super) enum Cell<'a, T> {
    Redacted {
        name: &'a str,
    },
    Missing {
        name: &'a str,
    },
    Omitted {
        name: &'a str,
    },
    Value {
        name: &'a str,
        kind: &'static str,
        value: T,
    },
}

// Preserve exact numeric text for browsers, including integers above 2^53.
// A grant for a container cannot expose every nested key transitively.
struct Scalar<'a>(&'a Value);
impl Serialize for Scalar<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Null => s.serialize_none(),
            Value::Bool(v) => s.serialize_bool(*v),
            Value::String(v) => s.serialize_str(v.as_str()),
            Value::Integer(v) => s.collect_str(v),
            Value::Float(v) => s.collect_str(v),
            Value::Decimal(v) => s.collect_str(v),
            Value::Date(v) => s.collect_str(v),
            Value::DateTime(v) => s.collect_str(v),
            Value::Map(_) | Value::Array(_) => Err(serde::ser::Error::custom(
                "container requires a separate grant",
            )),
        }
    }
}

impl Serialize for Cells<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut sequence = s.serialize_seq(None)?;
        for field in self.row.field_names() {
            let name = field.name.as_ref();
            if field.qualifier.is_some() || name.starts_with('$') || !self.row.is_nameable(field) {
                continue;
            }
            let cell = if !self
                .grants
                .iter()
                .any(|g| g.terminal == self.terminal && g.field == name)
                || self.record.schema().field_metadata_by_name(name).is_some()
            {
                Cell::Redacted { name }
            } else {
                match self.record.get(name) {
                    None => Cell::Missing { name },
                    Some(Value::Map(_) | Value::Array(_)) => Cell::Omitted { name },
                    Some(value) => Cell::Value {
                        name,
                        kind: value.type_name(),
                        value: Scalar(value),
                    },
                }
            };
            if matches!(cell, Cell::Redacted { .. } | Cell::Omitted { .. }) {
                self.restricted.set(true);
            }
            sequence.serialize_element(&cell)?;
        }
        sequence.end()
    }
}

impl Admission<'_> {
    /// Project an already supplied terminal record into a bounded display row.
    /// This method does not dispatch or retain the record. No implicit widening,
    /// record variables, envelope state or engine columns cross this boundary.
    /// Use only the returned slice. Scratch storage is private to the caller.
    pub fn project_sample<'b>(
        &mut self,
        terminal: usize,
        record: &Record,
        grants: &[Grant<'_>],
        scratch: &'b mut [u8],
    ) -> Result<SampleRow<'b>, DisplayError> {
        if let Some(stop) = self.stopped() {
            return Err(DisplayError::Stopped(stop));
        }
        let point = self
            .cut
            .terminals()
            .get(terminal)
            .filter(|point| point.visible)
            .ok_or(DisplayError::Unavailable)?;
        if self.rows == 0 {
            self.stop = Some(Stop::Rows);
            return Err(DisplayError::Stopped(Stop::Rows));
        }
        let restricted = std::cell::Cell::new(false);
        let display = Display {
            version: SAMPLE_VERSION,
            terminal,
            cells: Cells {
                row: point.row,
                record,
                terminal,
                grants,
                restricted: &restricted,
            },
        };
        let limit = usize::try_from(self.bytes).unwrap_or(usize::MAX);
        let capacity = scratch.len().min(limit);
        let mut output = &mut scratch[..capacity];
        if serde_json::to_writer(&mut output, &display).is_err() {
            scratch[..capacity].fill(0);
            if capacity < limit {
                return Err(DisplayError::Buffer);
            }
            self.stop = Some(Stop::Bytes);
            return Err(DisplayError::Stopped(Stop::Bytes));
        }
        let used = capacity - output.len();
        let size = NonZeroU64::new(used as u64).ok_or(DisplayError::Buffer)?;
        self.charge_event(size).map_err(DisplayError::Stopped)?;
        Ok(SampleRow {
            data: &scratch[..used],
            restricted: restricted.get(),
        })
    }
}
