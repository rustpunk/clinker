//! Private, versioned debugger event frames. These bytes contain unredacted
//! data. Never serve them as display samples or send them to telemetry,
//! lineage, a dead-letter sink or restart storage. A valid frame proves
//! neither complete coverage nor authorization to execute a transcript.

mod value;
use super::super::DlqFailureStamp;
use clinker_record::{DocumentContext, DocumentId, FieldMetadata, Record};
use serde::{Deserialize, Serialize};
pub use value::Atom;

/// Frame schema. All discriminants and field orders below belong to this version.
pub const VERSION: u16 = 3;
const MAGIC: &[u8; 4] = b"CLDF";
pub(super) const HEADER: usize = 4 + 2 + 8;
const CHECKSUM: usize = 32;

/// No partial frame may be retained after an encoding or validation failure.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// Caller needs more admitted scratch space.
    Capacity,
    /// Unknown wire version.
    Version,
    /// Corrupt, truncated or ill-formed event.
    Invalid,
    /// The checksum did not match.
    Checksum,
    /// Value nesting exceeded the supported bound.
    Depth,
}

/// Event ordering is local to one capture. Ports are resolved against the
/// manifest, which must also include unselected and empty ports.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// Global zero-based event index.
    pub sequence: u64,
    /// Ordered manifest boundary index.
    pub port: u32,
    /// Causal event when established by the engine.
    pub parent: Option<u64>,
}

/// A source slot in the snapshot manifest and its one-based row number.
/// A local plan node index alone never identifies a row across captures.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct Origin {
    /// Index in the ordered snapshot manifest.
    pub source: u32,
    /// Original source ordinal.
    pub ordinal: u64,
}

/// Closed categories without values, field names, expressions or source locations.
/// Discriminants are part of the private frame version.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RejectCause {
    /// No more specific category is available.
    Evaluation,
    /// An operand has the wrong type.
    TypeMismatch,
    /// A divisor evaluated to zero.
    DivisionByZero,
    /// A conversion failed.
    ConversionFailed,
    /// An integer operation exceeded its range.
    IntegerOverflow,
    /// An element was outside the collection.
    IndexOutOfBounds,
    /// Expansion exceeded the configured limit.
    ExpansionLimit,
}

impl RejectCause {
    pub(super) fn classify(error: &cxl::eval::EvalError) -> Self {
        use cxl::eval::EvalErrorKind as Kind;
        match &error.kind {
            Kind::DivisionByZero => Self::DivisionByZero,
            Kind::ConversionFailed { .. } => Self::ConversionFailed,
            Kind::IntegerOverflow { .. } => Self::IntegerOverflow,
            Kind::IndexOutOfBounds { .. } => Self::IndexOutOfBounds,
            Kind::TypeMismatch { .. } => Self::TypeMismatch,
            Kind::ExpansionLimitExceeded { .. } => Self::ExpansionLimit,
            _ => Self::Evaluation,
        }
    }
}

/// One borrowed event to project. Document closing context can differ from
/// the representative row's context on a structural rejection.
pub enum Event<'a> {
    /// An input or emitted row.
    Row(Origin, &'a Record),
    /// Direct join emission with both source origins and the matched build event sequence.
    Joined(Origin, Origin, u64, &'a Record),
    /// Document start.
    Open(&'a DocumentContext),
    /// Normal end.
    Close(&'a DocumentContext),
    /// Document rejected at close.
    StructuralReject {
        /// Final envelope including trailer.
        close: &'a DocumentContext,
        /// Representative source identity.
        origin: Origin,
        /// Representative rejected record.
        record: &'a Record,
        /// Private diagnostic.
        message: &'a str,
        /// Original failure attribution.
        stamp: &'a DlqFailureStamp,
    },
    /// A filtered input without an output row.
    Dropped(Origin),
    /// A rejected input with a diagnostic.
    Rejected(Origin, RejectCause, &'a str),
}

/// Decoder view over the original private event payload.
pub enum View<'a> {
    /// A record with its inline context.
    Row(Origin, Row<'a>),
    /// Document start.
    Open(Context<'a>),
    /// Document end.
    Close(Context<'a>),
    /// Failed document end with the rejected row and original stamp.
    StructuralReject(Context<'a>, Origin, Row<'a>, Rejection<'a>),
    /// Filtered input.
    Dropped(Origin),
    /// Rejected input.
    Rejected(Origin, RejectCause, &'a str),
}

/// Original structural failure metadata.
#[derive(Serialize, Deserialize)]
pub struct Rejection<'a> {
    /// Unredacted diagnostic.
    pub message: &'a str,
    /// Unique failure identity.
    pub id: [u8; 16],
    /// Shared failure identity.
    pub trigger: [u8; 16],
    /// UTC seconds since epoch.
    pub seconds: i64,
    /// Nanoseconds within the second.
    pub nanos: u32,
}

/// Document identity and ordered section data at this event.
pub struct Context<'a> {
    /// Local document identifier.
    pub id: DocumentId,
    /// Root framing document for this level.
    pub grain: DocumentId,
    /// Private file identity.
    pub source_file: &'a str,
    /// Section names and values in declaration order.
    pub sections: Entries<'a>,
}

/// Logical row with all engine metadata and scoped variables.
pub struct Row<'a> {
    /// Source of the matched build row on a direct join emission only.
    pub lookup: Option<Origin>,
    /// Exact matched build event in this capture. The driver is Position::parent.
    pub lookup_parent: Option<u64>,
    /// Inline document state.
    pub context: Context<'a>,
    /// Typed values in schema order, including engine fields.
    pub fields: Entries<'a>,
    /// Scoped values in insertion order.
    pub variables: Entries<'a>,
}

/// Rebuild one validated virtual input against the original compiled layout.
/// Text is bounded by the read slot. Count container keys and values before
/// making any row allocations, including private record variables.
pub(super) fn restore_input(
    mut row: Row<'_>,
    schema: &clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
    limit: usize,
) -> Result<Record, Error> {
    if row.context.id != DocumentId::SYNTHETIC
        || row.context.grain != DocumentId::SYNTHETIC
        || !row.context.source_file.is_empty()
        || row.context.sections.next().is_some()
    {
        return Err(Error::Invalid);
    }
    // Decode already visited every token. Check the combined field and
    // variable budget before allocating the first value.
    if row
        .fields
        .atoms
        .checked_add(row.variables.atoms)
        .is_none_or(|n| n > limit)
    {
        return Err(Error::Capacity);
    }
    if row.fields.remaining != schema.column_count() {
        return Err(Error::Invalid);
    }
    let mut values = Vec::with_capacity(schema.column_count());
    for (index, mut field) in row.fields.enumerate() {
        if schema.column_name(index) != Some(field.name)
            || Role::from(schema.field_metadata(index)) != field.role
        {
            return Err(Error::Invalid);
        }
        values.push(value::restore(&mut field.atoms)?);
    }
    let mut record = Record::new(schema.clone(), values);
    for mut var in row.variables {
        record
            .set_record_var(var.name, value::restore(&mut var.atoms)?)
            .map_err(|_| Error::Invalid)?;
    }
    Ok(record)
}

/// Stable roles independent of the in-memory schema layout.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub enum Role<'a> {
    /// Ordinary field, section or variable.
    Plain,
    /// Frozen source key.
    SourceCorrelation(&'a str),
    /// Aggregate group index.
    AggregateGroupIndex(&'a str),
    /// Widened columns.
    WidenedSidecar,
    /// Source path.
    SourceFile,
    /// Source name.
    SourceName,
    /// Watermark event time.
    SourceEventTime,
    /// Reshape provenance.
    ReshapeAudit,
}

impl<'a> From<Option<&'a FieldMetadata>> for Role<'a> {
    fn from(meta: Option<&'a FieldMetadata>) -> Self {
        match meta {
            None => Self::Plain,
            Some(FieldMetadata::SourceCorrelation { source_field }) => {
                Self::SourceCorrelation(source_field.as_ref())
            }
            Some(FieldMetadata::AggregateGroupIndex { aggregate_name }) => {
                Self::AggregateGroupIndex(aggregate_name.as_ref())
            }
            Some(FieldMetadata::WidenedSidecar) => Self::WidenedSidecar,
            Some(FieldMetadata::SourceFile) => Self::SourceFile,
            Some(FieldMetadata::SourceName) => Self::SourceName,
            Some(FieldMetadata::SourceEventTime) => Self::SourceEventTime,
            Some(FieldMetadata::ReshapeAudit) => Self::ReshapeAudit,
        }
    }
}

struct Encoder<'a> {
    buffer: &'a mut [u8],
    used: usize,
}
impl<'a> Encoder<'a> {
    fn new(buffer: &'a mut [u8]) -> Self {
        Self { buffer, used: 0 }
    }
    fn len(&self) -> usize {
        self.used
    }
    fn write<T: Serialize + ?Sized>(&mut self, item: &T) -> Result<(), Error> {
        self.used += postcard::to_slice(item, &mut self.buffer[self.used..])
            .map_err(|_| Error::Capacity)?
            .len();
        Ok(())
    }
    fn context(&mut self, ctx: &DocumentContext) -> Result<(), Error> {
        self.write(&(
            ctx.id(),
            ctx.grain().document_id(),
            ctx.source_file().as_ref(),
        ))?;
        self.write(&ctx.envelope_record().sections().count())?;
        for (key, item) in ctx.envelope_record().sections() {
            self.write(&(key, Role::Plain))?;
            value::encode(self, item)?;
        }
        Ok(())
    }
    fn row(&mut self, record: &Record) -> Result<(), Error> {
        self.context(record.doc_ctx())?;
        self.write(&record.schema().column_count())?;
        for (i, (key, item)) in record.iter_all_fields().enumerate() {
            self.write(&(key, Role::from(record.schema().field_metadata(i))))?;
            value::encode(self, item)?;
        }
        self.write(&record.debug_record_vars().count())?;
        for (key, item) in record.debug_record_vars() {
            self.write(&(key, Role::Plain))?;
            value::encode(self, item)?;
        }
        Ok(())
    }
    fn event(&mut self, position: Position, event: Event<'_>) -> Result<(), Error> {
        self.write(&position)?;
        match event {
            Event::Row(origin, row) => {
                self.write(&(Tag::Row, origin))?;
                self.row(row)
            }
            Event::Joined(driver, lookup, parent, row) => {
                if position.parent.is_none_or(|p| p >= position.sequence)
                    || parent >= position.sequence
                {
                    return Err(Error::Invalid);
                }
                self.write(&(Tag::Joined, driver, lookup, parent))?;
                self.row(row)
            }
            Event::Open(ctx) => {
                self.write(&Tag::Open)?;
                self.context(ctx)
            }
            Event::Close(ctx) => {
                self.write(&Tag::Close)?;
                self.context(ctx)
            }
            Event::StructuralReject {
                close,
                origin,
                record,
                message,
                stamp,
            } => {
                self.write(&(Tag::StructuralReject, origin))?;
                self.context(close)?;
                self.row(record)?;
                self.write(&Rejection {
                    message,
                    id: *stamp.id().as_bytes(),
                    trigger: *stamp.trigger_id().as_bytes(),
                    seconds: stamp.at().timestamp(),
                    nanos: stamp.at().timestamp_subsec_nanos(),
                })
            }
            Event::Dropped(origin) => self.write(&(Tag::Dropped, origin)),
            Event::Rejected(origin, cause, message) => {
                self.write(&(Tag::Rejected, origin, cause, message))
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
enum Tag {
    Row,
    Open,
    Close,
    StructuralReject,
    Dropped,
    Rejected,
    Joined,
}

fn take<'a, T: Deserialize<'a>>(bytes: &mut &'a [u8]) -> Result<T, Error> {
    let (value, rest) = postcard::take_from_bytes(bytes).map_err(|_| Error::Invalid)?;
    *bytes = rest;
    Ok(value)
}

/// Iterator over validated, ordered names and typed values.
#[derive(Clone)]
pub struct Entries<'a> {
    data: &'a [u8],
    remaining: usize,
    atoms: usize,
}

/// One named value in a validated frame.
pub struct Entry<'a> {
    /// Original field, variable or section name.
    pub name: &'a str,
    /// Metadata associated with this column.
    pub role: Role<'a>,
    /// Preorder value tokens, preserving nested map order.
    pub atoms: Atoms<'a>,
}

/// Tokens of one validated value, including container lengths.
pub struct Atoms<'a>(&'a [u8]);
impl<'a> Iterator for Atoms<'a> {
    type Item = Atom<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            None
        } else {
            take(&mut self.0).ok()
        }
    }
}

fn entry<'a>(data: &mut &'a [u8]) -> Result<(Entry<'a>, usize), Error> {
    let (name, role) = take(data)?;
    let start = *data;
    let count = value::validate(data)?;
    Ok((
        Entry {
            name,
            role,
            atoms: Atoms(&start[..start.len() - data.len()]),
        },
        count,
    ))
}
impl<'a> Iterator for Entries<'a> {
    type Item = Entry<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let (item, atoms) = entry(&mut self.data).ok()?;
        self.remaining -= 1;
        self.atoms -= atoms;
        Some(item)
    }
}

fn entries<'a>(data: &mut &'a [u8], fields: bool) -> Result<Entries<'a>, Error> {
    let count: usize = take(data)?;
    let start = *data;
    let mut atoms = 0;
    for _ in 0..count {
        let (item, n) = entry(data)?;
        atoms += n;
        if !fields && item.role != Role::Plain {
            return Err(Error::Invalid);
        }
    }
    Ok(Entries {
        data: &start[..start.len() - data.len()],
        remaining: count,
        atoms,
    })
}

fn context<'a>(data: &mut &'a [u8]) -> Result<Context<'a>, Error> {
    let (id, grain, source_file) = take(data)?;
    Ok(Context {
        id,
        grain,
        source_file,
        sections: entries(data, false)?,
    })
}
fn row<'a>(data: &mut &'a [u8]) -> Result<Row<'a>, Error> {
    Ok(Row {
        lookup: None,
        lookup_parent: None,
        context: context(data)?,
        fields: entries(data, true)?,
        variables: entries(data, false)?,
    })
}
fn origin(data: &mut &[u8]) -> Result<Origin, Error> {
    let value: Origin = take(data)?;
    if value.ordinal == 0 {
        return Err(Error::Invalid);
    }
    Ok(value)
}

/// Encode exactly one private frame in caller-owned storage. On failure the
/// entire supplied region is cleared, so pass only an admitted event slot.
pub fn encode(buffer: &mut [u8], position: Position, event: Event<'_>) -> Result<usize, Error> {
    let result = write_frame(buffer, position, event);
    if result.is_err() {
        buffer.fill(0);
    }
    result
}

fn write_frame(buffer: &mut [u8], position: Position, event: Event<'_>) -> Result<usize, Error> {
    let end = buffer
        .len()
        .checked_sub(CHECKSUM)
        .filter(|n| *n >= HEADER)
        .ok_or(Error::Capacity)?;
    let mut out = Encoder::new(&mut buffer[HEADER..end]);
    out.event(position, event)?;
    let len = out.len();
    buffer[..4].copy_from_slice(MAGIC);
    buffer[4..6].copy_from_slice(&VERSION.to_le_bytes());
    buffer[6..HEADER].copy_from_slice(&(len as u64).to_le_bytes());
    let payload_end = HEADER + len;
    let hash = blake3::hash(&buffer[..payload_end]);
    buffer[payload_end..payload_end + CHECKSUM].copy_from_slice(hash.as_bytes());
    let size = payload_end + CHECKSUM;
    decode(&buffer[..size])?;
    Ok(size)
}

/// Determine the required slot without allocating for an untrusted length.
pub(super) fn frame_size(header: &[u8]) -> Result<usize, Error> {
    if header.len() != HEADER || &header[..4] != MAGIC {
        return Err(Error::Invalid);
    }
    if header[4..6] != VERSION.to_le_bytes() {
        return Err(Error::Version);
    }
    let length = u64::from_le_bytes(header[6..].try_into().map_err(|_| Error::Invalid)?);
    usize::try_from(length)
        .ok()
        .and_then(|size| size.checked_add(HEADER + CHECKSUM))
        .ok_or(Error::Invalid)
}

/// Validate the entire frame before exposing borrowed data. Checksums
/// detect corruption only. The owner must separately authorize the artifact,
/// check its manifest, sequence and source/port bindings, and enforce expiry.
pub fn decode(frame: &[u8]) -> Result<(Position, View<'_>), Error> {
    if frame_size(frame.get(..HEADER).ok_or(Error::Invalid)?)? != frame.len() {
        return Err(Error::Invalid);
    }
    let end = frame.len() - CHECKSUM;
    if blake3::hash(&frame[..end]).as_bytes() != &frame[end..] {
        return Err(Error::Checksum);
    }
    let mut data = &frame[HEADER..end];
    let position: Position = take(&mut data)?;
    if position
        .parent
        .is_some_and(|parent| parent >= position.sequence)
    {
        return Err(Error::Invalid);
    }
    let view = match take(&mut data)? {
        Tag::Row => View::Row(origin(&mut data)?, row(&mut data)?),
        Tag::Joined => {
            let driver = origin(&mut data)?;
            let lookup = origin(&mut data)?;
            let parent: u64 = take(&mut data)?;
            if position.parent.is_none() || parent >= position.sequence {
                return Err(Error::Invalid);
            }
            let mut record = row(&mut data)?;
            record.lookup = Some(lookup);
            record.lookup_parent = Some(parent);
            View::Row(driver, record)
        }
        Tag::Open => View::Open(context(&mut data)?),
        Tag::Close => View::Close(context(&mut data)?),
        Tag::StructuralReject => {
            let origin = origin(&mut data)?;
            let close = context(&mut data)?;
            let row = row(&mut data)?;
            let rejection: Rejection<'_> = take(&mut data)?;
            if chrono::DateTime::from_timestamp(rejection.seconds, rejection.nanos).is_none() {
                return Err(Error::Invalid);
            }
            View::StructuralReject(close, origin, row, rejection)
        }
        Tag::Dropped => View::Dropped(origin(&mut data)?),
        Tag::Rejected => View::Rejected(origin(&mut data)?, take(&mut data)?, take(&mut data)?),
    };
    if !data.is_empty() {
        return Err(Error::Invalid);
    }
    Ok((position, view))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_record::{EnvelopeRecord, SchemaBuilder, Value, owned_storage::SharedStorage};
    use std::sync::Arc;

    #[test]
    fn restoration_counts_map_keys_and_private_variables_before_allocation() -> Result<(), Error> {
        let schema = SchemaBuilder::new().with_field("n").with_field("m").build();
        let mut record = Record::new(
            schema.clone(),
            vec![Value::Integer(4), Value::map([("key", Value::Null)])],
        );
        record
            .set_record_var("v", Value::map([("key", Value::Bool(true))]))
            .unwrap();
        let mut frame = [0; 512];
        let n = encode(
            &mut frame,
            Position {
                sequence: 0,
                port: 0,
                parent: None,
            },
            Event::Row(
                Origin {
                    source: 0,
                    ordinal: 1,
                },
                &record,
            ),
        )?;
        let read = || {
            let (_, View::Row(_, row)) = decode(&frame[..n]).unwrap() else {
                panic!()
            };
            row
        };
        let mut entries = read().fields;
        assert_eq!((entries.remaining, entries.atoms), (2, 4));
        entries.next().unwrap();
        assert_eq!((entries.remaining, entries.atoms), (1, 3));
        assert_eq!(entries.clone().count(), 1);
        assert!(matches!(
            restore_input(read(), &schema, 6),
            Err(Error::Capacity)
        ));
        restore_input(read(), &schema, 7)?;
        Ok(())
    }

    #[test]
    fn reconstruction_requires_exact_layout_and_synthetic_context() -> Result<(), Error> {
        let schema = SchemaBuilder::new()
            .with_field_meta("path", FieldMetadata::SourceFile)
            .build();
        let mut record = Record::new(schema.clone(), vec![Value::string_unique("private")]);
        let mut frame = [0; 512];
        let pos = Position {
            sequence: 0,
            port: 0,
            parent: None,
        };
        let origin = Origin {
            source: 0,
            ordinal: 1,
        };
        let n = encode(&mut frame, pos, Event::Row(origin, &record))?;
        for wrong in [
            SchemaBuilder::new().with_field("path").build(),
            SchemaBuilder::new()
                .with_field_meta("other", FieldMetadata::SourceFile)
                .build(),
        ] {
            let (_, View::Row(_, row)) = decode(&frame[..n])? else {
                panic!()
            };
            assert!(matches!(restore_input(row, &wrong, 1), Err(Error::Invalid)));
        }
        record.set_doc_ctx(SharedStorage::from_arc(Arc::new(DocumentContext::new(
            DocumentId::next(),
            Arc::from("file"),
            EnvelopeRecord::empty(),
        ))));
        let n = encode(&mut frame, pos, Event::Row(origin, &record))?;
        let (_, View::Row(_, row)) = decode(&frame[..n])? else {
            panic!()
        };
        assert!(matches!(
            restore_input(row, &schema, 1),
            Err(Error::Invalid)
        ));
        Ok(())
    }
}
