//! Admission and per-run accounting for finite debugger selections.
//! No production readers, writers or worker handles are accepted here.

pub(crate) mod batch;
pub mod display;
pub mod ingress;
pub mod outcomes;
pub mod sample;
pub mod session;
pub mod store;
pub mod transcript;

use super::{PreviewPolicy, RunPolicy};
use clinker_plan::plan::debugger::cut::{Cut, Operation};
use clinker_plan::plan::execution::CompiledSourceInstanceId;
use std::collections::BTreeMap;

// The workspace builds BLAKE3 without std. Feed the encoder directly into
// the digest so checksumming never builds a second payload-sized buffer.
struct DigestWriter<'a>(&'a mut blake3::Hasher);
impl std::io::Write for DigestWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Admission failures and hard stops. Exhaustion never establishes EOF.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// A normal publishing run cannot consume a debugger selection.
    Publishing,
    /// Config-only inspection cannot read records.
    ConfigOnly,
    /// The source does not belong to this selection.
    UnknownInput,
    /// Aggregate scan budget exhausted.
    Scan,
    /// A single source reached its policy cap.
    Source,
    /// Retained event count exhausted.
    Rows,
    /// The next event and its metadata would exceed the byte limit.
    Bytes,
}

/// One selection and its non-cloneable budget. The first stop is sticky.
/// This is neither proof of a complete capture nor an executable transcript.
pub struct Admission<'a> {
    cut: Cut<'a>,
    reads: BTreeMap<CompiledSourceInstanceId, u64>,
    scan: u64,
    rows: u64,
    bytes: u64,
    stop: Option<Stop>,
}

impl RunPolicy {
    /// Bind the existing per-source preview limit to the planner's aggregate
    /// ceilings. Never downgrade a normal run to a preview implicitly.
    pub fn admit_debug_cut(self, cut: Cut<'_>) -> Result<Admission<'_>, Stop> {
        let cap = match self.preview() {
            PreviewPolicy::Disabled => return Err(Stop::Publishing),
            PreviewPolicy::ConfigOnly => return Err(Stop::ConfigOnly),
            PreviewPolicy::RecordsPerSource(limit) => limit.get(),
        };
        let limits = cut.request().limits;
        let reads = cut
            .steps()
            .iter()
            .filter_map(|step| match step.operation {
                Operation::Virtual(id) => Some((id, cap)),
                Operation::Dispatch(..) => None,
            })
            .collect();
        Ok(Admission {
            cut,
            reads,
            scan: limits.scan.get(),
            rows: limits.rows.get(),
            bytes: limits.bytes.get(),
            stop: None,
        })
    }
}

impl<'a> Admission<'a> {
    /// The checked selection. Hosts must still bind immutable snapshots.
    pub fn cut(&self) -> &Cut<'a> {
        &self.cut
    }

    /// First stop, if a charge has failed.
    pub fn stopped(&self) -> Option<Stop> {
        self.stop
    }

    /// Charge immediately before asking a virtual input for the next record.
    /// Count attempts, including any needed to discover EOF.
    pub fn charge_read(&mut self, input: CompiledSourceInstanceId) -> Result<(), Stop> {
        if let Some(reason) = self.stop {
            return Err(reason);
        }
        let Some(left) = self.reads.get_mut(&input) else {
            return self.fail(Stop::UnknownInput);
        };
        if self.scan == 0 {
            return self.fail(Stop::Scan);
        }
        if *left == 0 {
            return self.fail(Stop::Source);
        }
        *left -= 1;
        self.scan -= 1;
        Ok(())
    }

    /// Reserve one retained event including encoded metadata before allocation.
    /// Hidden events share the same budget. This does not reserve runtime RAM.
    pub fn charge_event(&mut self, encoded_bytes: std::num::NonZeroU64) -> Result<(), Stop> {
        if let Some(reason) = self.stop {
            return Err(reason);
        }
        if self.rows == 0 {
            return self.fail(Stop::Rows);
        }
        let Some(left) = self.bytes.checked_sub(encoded_bytes.get()) else {
            return self.fail(Stop::Bytes);
        };
        self.bytes = left;
        self.rows -= 1;
        Ok(())
    }

    fn fail(&mut self, reason: Stop) -> Result<(), Stop> {
        self.stop = Some(reason);
        Err(reason)
    }
}
