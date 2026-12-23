//! Authorized inspection and baseline verification of a completed execution. Raw frames, manifest
//! data, diagnostics and private variables stay in the executor.
pub mod baseline;

use super::{Error, Lease, Part, Scope, Session, ShutdownToken};
use crate::executor::debugger::{
    DigestWriter,
    display::{Cell, DisplayError, Grant},
    outcomes::{Execution, Operator},
    transcript::{self, Atom, Entries, Role, View},
};
use clinker_plan::plan::{
    Row,
    debugger::{
        Selector,
        cut::{Capture, Cut, Phase},
    },
};
use serde::ser::{Serialize, SerializeSeq, Serializer};
use std::num::NonZeroU64;

/// Version of the newline-delimited display events. Independent of replay.
pub const VERSION: u16 = 1;

/// Live authorization supplied by the host for a single visible terminal.
/// The host must check the owner and grants anew for every request.
pub struct Request<'a> {
    /// Current principal, workspace and host session.
    pub scope: Scope,
    /// Freshly resolved selection for the original compilation.
    pub cut: &'a Cut<'a>,
    /// Current authorized virtual snapshot revision.
    pub revision: [u8; 32],
    /// Requested output index in the compiled terminal inventory.
    pub terminal: usize,
    /// Allowed scalar values at this terminal. Empty masks all values.
    pub grants: &'a [Grant<'a>],
    /// Maximum number of complete visible events to return.
    pub limit: NonZeroU64,
}

/// Why the display prefix ended. This applies only to the selected output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// Every visible event fit.
    Complete,
    /// A further visible event exceeded the requested count.
    RowLimit,
    /// A further visible event exceeded the slot or byte limit.
    ByteLimit,
}

/// Bounded display data. Never usable as a replay input.
pub struct Page<'a> {
    /// Complete JSON events in order, each followed by one newline.
    pub json: &'a [u8],
    /// Number of events in this page.
    pub events: u64,
    /// True if any returned field or diagnostic was withheld.
    pub restricted: bool,
    /// Coverage of this display projection.
    pub end: End,
}

/// A private session that only the production dispatch path can populate.
/// The host owns the directory quota, expiry sweep and access checks.
pub struct RetainedExecution {
    session: Session,
    binding: blake3::Hash,
    phase: Phase,
    transform: bool,
    show_origin: bool,
    // None means the virtual source directly feeds the selected stage.
    // Otherwise only this final forwarded port reaches its input.
    ingress_port: Option<usize>,
    limits: baseline::Limits,
}

fn binding(
    plan: [u8; 32],
    upstream: [u8; 32],
    target: [u8; 32],
    revision: [u8; 32],
    selector: &Selector,
) -> Result<blake3::Hash, Error> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"clinker.inspection.v2\0");
    for digest in [plan, upstream, target, revision] {
        hash.update(&digest);
    }
    serde_json::to_writer(DigestWriter(&mut hash), selector).map_err(|_| Error::Invalid)?;
    Ok(hash.finalize())
}

impl Execution {
    /// Transfer the executor result to verified private storage. Generic
    /// observations and display samples cannot construct this handle.
    pub fn retain(
        self,
        scope: Scope,
        lease: Lease<'_>,
        scratch: &mut [u8],
    ) -> Result<RetainedExecution, Error> {
        scratch.fill(0);
        let observations = self.into_observations();
        let (manifest, _) = observations.evidence();
        let binding = binding(
            manifest.plan,
            manifest.upstream,
            manifest.target,
            manifest.revision,
            &manifest.selector,
        )?;
        let limits = baseline::Limits::from_manifest(manifest);
        let phase = if manifest.operator == Operator::Input {
            Phase::Before
        } else {
            Phase::After
        };
        let transform = manifest.operator == Operator::Transform;
        let show_origin = transform
            && manifest.stages.is_empty()
            && manifest.selector.address.call_path().is_empty();
        let ingress_port = manifest
            .stages
            .last()
            .map(|stage| stage.offset + stage.forward);
        let session = Session::commit_observations(scope, lease, observations, scratch)?;
        Ok(RetainedExecution {
            session,
            binding,
            limits,
            phase,
            transform,
            show_origin,
            ingress_port,
        })
    }
}

pub(crate) enum Association {
    Default,
    Only(NonZeroU64),
    Outcomes(Option<NonZeroU64>),
    RouteFailures(Option<NonZeroU64>),
    Ingress,
    All,
}

impl RetainedExecution {
    /// Private host accounting for the entire execution, including hidden
    /// results. Authorize the complete capture before requesting this.
    pub fn storage_report(
        &mut self,
        scope: Scope,
        cancel: &ShutdownToken,
    ) -> Result<super::StorageReport, Error> {
        self.session.storage_report(scope, cancel)
    }

    /// Release storage immediately, including during host sign-out.
    pub fn release(&mut self) {
        self.session.release()
    }

    /// Invalidate expired or revoked evidence even without a read request.
    pub fn sweep(&mut self) -> Result<(), Error> {
        self.session.sweep()
    }

    pub(crate) fn authorize(
        &mut self,
        scope: Scope,
        cut: &Cut<'_>,
        revision: [u8; 32],
    ) -> Result<(), Error> {
        if scope != self.session.access.scope {
            return Err(Error::Denied);
        }
        self.sweep()?;
        let id = cut.identity();
        if cut.request().phase != self.phase
            || cut.request().capture != Capture::Record
            || self.binding
                != binding(
                    id.plan.digest(),
                    id.upstream.digest(),
                    id.target.digest(),
                    revision,
                    &cut.request().target,
                )?
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    /// Verify private storage and return a redacted prefix. Budget separate
    /// read and display slots. Expose only the returned slice after success.
    pub fn inspect<'a>(
        &mut self,
        request: Request<'_>,
        cancel: &ShutdownToken,
        read: &mut [u8],
        output: &'a mut [u8],
    ) -> Result<Page<'a>, Error> {
        self.inspect_for(request, Association::Default, cancel, read, output)
    }

    // Only the single-source facade can request a separately authorized
    // correlation. Filter before charging the display prefix, never during
    // capture or verification of private storage.
    pub(crate) fn inspect_for<'a>(
        &mut self,
        request: Request<'_>,
        association: Association,
        cancel: &ShutdownToken,
        read: &mut [u8],
        output: &'a mut [u8],
    ) -> Result<Page<'a>, Error> {
        read.fill(0);
        output.fill(0);
        let cut = request.cut;
        self.authorize(request.scope, cut, request.revision)?;
        if matches!(association, Association::Outcomes(_)) && !self.transform {
            return Err(Error::Denied);
        }
        let failures = matches!(association, Association::RouteFailures(_));
        if failures
            && (self.transform || self.phase != Phase::After || cut.request().target.port.is_some())
        {
            return Err(Error::Denied);
        }
        let ingress = matches!(association, Association::Ingress);
        let row = if ingress {
            if self.phase != Phase::After
                || request.terminal != 0
                || cut.request().target.port.is_some()
            {
                return Err(Error::Denied);
            }
            let target = cut.steps().last().ok_or(Error::Invalid)?;
            let [input] = target.boundary.inputs.as_slice() else {
                return Err(Error::Denied);
            };
            input.row.ok_or(Error::Invalid)?
        } else {
            cut.terminals()
                .get(request.terminal)
                .filter(|t| t.visible)
                .ok_or(Error::Denied)?
                .row
        };
        let limits = cut.request().limits;
        let limit = request.limit.get().min(limits.rows.get());
        let capacity = output
            .len()
            .min(usize::try_from(limits.bytes.get()).unwrap_or(usize::MAX));
        let mut used = 0;
        let mut events = 0;
        let mut end = End::Complete;
        let mut restricted = false;
        let mut invalid = false;
        let result = self.session.visit(request.scope, cancel, read, |part| {
            let Part::Frame(data) = part else { return };
            if end != End::Complete || invalid {
                return;
            }
            let Ok((pos, event)) = transcript::decode(data) else {
                invalid = true;
                return;
            };
            // Port zero is only a private placeholder for a failed decision.
            // Ancestors have distinct offsets beyond the target ports.
            if failures && !matches!(event,View::Rejected(..)) { return; }
            if ingress {
                // Source frames have no parent. A filtered or rejected
                // ancestor never handed a record to the selected operator.
                if pos.parent.map(|_| pos.port as usize) != self.ingress_port
                    || !matches!(event, View::Row(..)) {
                    return;
                }
            } else if pos.parent.is_none() || pos.port as usize != request.terminal {
                return;
            }
            let masked = std::cell::Cell::new(false);
            let mut reason = None;
            let (origin, outcome, fields) = match event {
                View::Row(origin, row) => (origin, "row", Some(row.fields)),
                View::Dropped(origin) if self.transform => {
                    reason = Some(Reason::Filtered);
                    (origin, "dropped", None)
                }
                View::Rejected(origin, cause, _) if self.transform || failures => {
                    reason = Some(Reason::Rejected(cause));
                    masked.set(true);
                    (origin, "rejected", None)
                }
                // Route failures have no destination. Port zero is a wire placeholder.
                View::Rejected(..) => return,
                _ => {
                    invalid = true;
                    return;
                }
            };
            if matches!(association,Association::Only(id) | Association::Outcomes(Some(id)) | Association::RouteFailures(Some(id)) if origin.source != 0 || origin.ordinal != id.get()) {
                return;
            }
            if events == limit {
                end = End::RowLimit;
                return;
            }
            let item = Event {
                version: VERSION,
                terminal: (!failures).then_some(request.terminal),
                source:None,lookup:None,
                outcome,
                reason: if failures || matches!(association, Association::Outcomes(_)) { reason } else { None },
                input: (failures || self.show_origin || matches!(association,Association::All | Association::Ingress | Association::Outcomes(None)) && origin.source == 0).then_some(Ordinal(origin.ordinal)),
                cells: fields.map(|fields| Cells {
                    fields,
                    row,
                    terminal: request.terminal,
                    grants: request.grants,
                    reshape_audit: false,
                    masked: &masked,
                }),
            };
            let mut writer = &mut output[used..capacity];
            match serde_json::to_writer(&mut writer, &item) {
                Ok(()) if !writer.is_empty() => {}
                Err(error) if !error.is_io() => {
                    invalid = true;
                    return;
                }
                _ => {
                    output[used..capacity].fill(0);
                    end = End::ByteLimit;
                    return;
                }
            }
            writer[0] = b'\n';
            used = capacity - writer.len() + 1;
            events += 1;
            restricted |= masked.get();
        });
        if let Err(error) = result {
            output.fill(0);
            return Err(error);
        }
        if invalid {
            output.fill(0);
            return Err(Error::Invalid);
        }
        Ok(Page {
            json: &output[..used],
            events,
            restricted,
            end,
        })
    }
}

struct Ordinal(u64);
impl Serialize for Ordinal {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(&self.0)
    }
}

#[derive(serde::Serialize)]
struct Lookup<'a> {
    source: &'a str,
    input: Ordinal,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum Reason {
    Filtered,
    #[serde(untagged)]
    Rejected(transcript::RejectCause),
}

#[derive(serde::Serialize)]
struct Event<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    lookup: Option<Lookup<'a>>,
    version: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    terminal: Option<usize>,
    outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<Reason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<Ordinal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cells: Option<Cells<'a>>,
}

struct Cells<'a> {
    row: &'a Row,
    fields: Entries<'a>,
    terminal: usize,
    grants: &'a [Grant<'a>],
    reshape_audit: bool,
    masked: &'a std::cell::Cell<bool>,
}

impl Serialize for Cells<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(None)?;
        for mut field in self.fields.clone() {
            let name = field.name;
            use clinker_plan::config::pipeline_node::{
                RESHAPE_MUTATED_BY_COLUMN, RESHAPE_SYNTHESIZED_BY_COLUMN, RESHAPE_SYNTHETIC_COLUMN,
            };
            let granted = self
                .grants
                .iter()
                .any(|g| g.terminal == self.terminal && g.field == name);
            // A granted name alone cannot turn a hidden engine column into
            // an audit value. Keep all other system columns out of the page.
            match field.role {
                Role::Plain if !name.starts_with('$') => {}
                Role::ReshapeAudit
                    if self.reshape_audit
                        && granted
                        && matches!(
                            name,
                            RESHAPE_MUTATED_BY_COLUMN
                                | RESHAPE_SYNTHESIZED_BY_COLUMN
                                | RESHAPE_SYNTHETIC_COLUMN
                        ) => {}
                _ => continue,
            }
            if !self.row.field_names().any(|f| {
                f.qualifier.is_none() && f.name.as_ref() == name && self.row.is_nameable(f)
            }) {
                continue;
            }
            let cell = if !granted {
                self.masked.set(true);
                Cell::Redacted { name }
            } else {
                let atom = field
                    .atoms
                    .next()
                    .ok_or_else(|| serde::ser::Error::custom("missing scalar"))?;
                let kind = match atom {
                    Atom::Null => "null",
                    Atom::Bool(_) => "bool",
                    Atom::String(_) => "string",
                    Atom::Integer(_) => "int",
                    Atom::Float(_) => "float",
                    Atom::Decimal(_) => "decimal",
                    Atom::Date(_) => "date",
                    Atom::DateTime(..) => "datetime",
                    Atom::Array(_) | Atom::Map(_) => {
                        self.masked.set(true);
                        let omitted: Cell<'_, ()> = Cell::Omitted { name };
                        seq.serialize_element(&omitted)?;
                        continue;
                    }
                    Atom::Key(_) => return Err(serde::ser::Error::custom("unexpected key")),
                };
                Cell::Value {
                    name,
                    kind,
                    value: Scalar(atom),
                }
            };
            seq.serialize_element(&cell)?;
        }
        seq.end()
    }
}

struct Scalar<'a>(Atom<'a>);
impl Serialize for Scalar<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Atom::Null => s.serialize_none(),
            Atom::Bool(v) => s.serialize_bool(v),
            Atom::String(v) => s.serialize_str(v),
            Atom::Integer(v) => s.collect_str(&v),
            Atom::Float(bits) => s.collect_str(&f64::from_bits(bits)),
            Atom::Decimal(bytes) => s.collect_str(&rust_decimal::Decimal::deserialize(bytes)),
            Atom::Date(days) => s.collect_str(
                &chrono::NaiveDate::from_num_days_from_ce_opt(days)
                    .ok_or_else(|| serde::ser::Error::custom("invalid date"))?,
            ),
            Atom::DateTime(sec, nanos) => s.collect_str(
                &chrono::DateTime::from_timestamp(sec, nanos)
                    .ok_or_else(|| serde::ser::Error::custom("invalid timestamp"))?
                    .naive_utc(),
            ),
            _ => Err(serde::ser::Error::custom("expected scalar")),
        }
    }
}

pub(crate) struct BatchDisplay<'a> {
    pub terminal: usize,
    pub grants: &'a [Grant<'a>],
    pub reshape_audit: bool,
}

/// Project one terminal of a completed batch. Only the host with grants for
/// every association may request the driving source and ordinal.
pub(crate) fn batch_row(
    row: &Row,
    fields: Entries<'_>,
    display: BatchDisplay<'_>,
    origin: Option<(&str, u64)>,
    lookup: Option<(&str, u64)>,
    output: &mut [u8],
) -> Result<(usize, bool), DisplayError> {
    let BatchDisplay {
        terminal,
        grants,
        reshape_audit,
    } = display;
    let restricted = std::cell::Cell::new(false);
    let item = Event {
        version: VERSION,
        terminal: Some(terminal),
        outcome: "row",
        reason: None,
        lookup: lookup.map(|(source, n)| Lookup {
            source,
            input: Ordinal(n),
        }),
        source: origin.map(|(name, _)| name),
        input: origin.map(|(_, i)| Ordinal(i)),
        cells: Some(Cells {
            row,
            fields,
            terminal,
            grants,
            reshape_audit,
            masked: &restricted,
        }),
    };
    write_batch(item, output).map(|size| (size, restricted.get()))
}

pub(crate) fn batch_stop(
    terminal: Option<usize>,
    origin: (&str, u64),
    cause: Option<transcript::RejectCause>,
    output: &mut [u8],
) -> Result<(usize, bool), DisplayError> {
    let item = Event {
        version: VERSION,
        terminal,
        lookup: None,
        source: Some(origin.0),
        input: Some(Ordinal(origin.1)),
        cells: None,
        outcome: if cause.is_some() {
            "rejected"
        } else {
            "dropped"
        },
        reason: Some(cause.map_or(Reason::Filtered, Reason::Rejected)),
    };
    write_batch(item, output).map(|size| (size, cause.is_some()))
}

fn write_batch(item: Event<'_>, output: &mut [u8]) -> Result<usize, DisplayError> {
    let capacity = output.len();
    let mut writer = &mut *output;
    serde_json::to_writer(&mut writer, &item).map_err(|e| {
        if e.is_io() {
            DisplayError::Buffer
        } else {
            DisplayError::Unavailable
        }
    })?;
    if writer.is_empty() {
        return Err(DisplayError::Buffer);
    }
    writer[0] = b'\n';
    Ok(capacity - writer.len() + 1)
}
