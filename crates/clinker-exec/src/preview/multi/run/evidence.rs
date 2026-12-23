//! Read only the sealed target stream. Neither query reconstructs values,
//! replays operators or materializes an index of records or terminals.
use super::*;

/// Operation that committed the selected finite batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BatchOperation {
    /// Original capture, with or without retained inputs.
    Capture,
    /// Edited result after successful baseline verification.
    Replay,
    /// Extended selection on the unchanged compiled program.
    Downstream,
}

/// Private completion counters. These include hidden ports and intermediate
/// work. Never use them for a display page, telemetry or replay authorization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MultiSummary {
    /// The operation producing this result.
    pub operation: BatchOperation,
    /// Distinct immutable source instances, including empty sources.
    pub sources: usize,
    /// Source rows counted once regardless of repeated input aliases.
    pub input_rows: u64,
    /// Frames across the entire selection, including source and intermediate frames.
    pub events: u64,
    /// Logical encoded bytes of those frames, independent of spill and retention.
    pub frame_bytes: u64,
    /// Rows emitted by the selected target across all terminals.
    pub emitted: u64,
    /// Explicit target filter drops. A missing join result is not a drop event.
    pub dropped: u64,
    /// Explicit target rejections, including failures before route selection.
    pub rejected: u64,
}

/// Confirmed non-emissions for one driver at one selected join. Counts
/// span its descendants. Zero is no proof that an input reached the join.
#[derive(Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct JoinStops {
    /// No match survived key and residual comparison, and on_miss was skip.
    pub unmatched: u64,
    /// Matched pairs removed by the join body filter.
    pub filtered_matches: u64,
    /// Unmatched probes removed by the body filter under null_fields.
    pub filtered_misses: u64,
}

impl InputSet<'_> {
    pub(super) fn driver_key(
        &self,
        source: &AuthoredNodeAddress,
        ordinal: NonZeroU64,
    ) -> Result<(usize, u64), Error> {
        let index = self
            .inputs
            .iter()
            .position(|s| s.source == source)
            .ok_or(Error::Denied)?;
        if ordinal.get() > self.inputs[index].rows.len() as u64 {
            return Err(Error::Denied);
        }
        Ok((index, ordinal.get()))
    }
}

impl MultiCapture<'_> {
    /// Verify the sealed target and return private counts for this execution
    /// only. Requires permission for all inputs, outcomes and hidden ports.
    /// No retained ingress is read. Use [Self::verify] for reproduction.
    pub fn summary(&self, access: &Access<'_>) -> Result<MultiSummary, Error> {
        let output = self.check(access)?;
        let mut totals = MultiSummary {
            operation: self.operation,
            sources: self.bound.inputs.len(),
            // Each row and EOF already consumed the shared scan budget at bind.
            input_rows: self.bound.inputs.iter().map(|s| s.rows.len() as u64).sum(),
            events: output.events,
            frame_bytes: output.frame_bytes,
            emitted: 0,
            dropped: 0,
            rejected: 0,
        };
        self.scan_target(access, output, |_, event| match event {
            Outcome::Row(_) => totals.emitted += 1,
            Outcome::Dropped => totals.dropped += 1,
            Outcome::Rejected => totals.rejected += 1,
        })?;
        Ok(totals)
    }

    /// Mark named Route or Cull outputs reached by any descendant of this
    /// authorized driver. Requires access to the driver and every destination.
    /// Supply one flag per terminal in [Self::terminals] order. On error all
    /// flags are cleared. Absence alone supplies no rejection reason.
    pub fn observed_terminals(
        &self,
        access: &Access<'_>,
        source: &AuthoredNodeAddress,
        ordinal: NonZeroU64,
        flags: &mut [bool],
    ) -> Result<(), Error> {
        flags.fill(false);
        let output = self.check(access)?;
        let selection = self.bound.selection;
        if !matches!(
            selection.steps.last().ok_or(Error::Incomplete)?.node,
            PlanNode::Route { .. } | PlanNode::Cull { .. }
        ) {
            return Err(Error::Unsupported);
        }
        if flags.len() != selection.terminals.len() {
            return Err(Error::Denied);
        }
        let driver = self.bound.driver_key(source, ordinal)?;
        let result = self.scan_target(access, output, |origin, event| {
            if (origin.source as usize, origin.ordinal) == driver
                && let Outcome::Row(port) = event
            {
                flags[port] = true;
            }
        });
        if result.is_err() {
            flags.fill(false);
        }
        result
    }

    fn scan_target(
        &self,
        access: &Access<'_>,
        output: &Output,
        mut observe: impl FnMut(Origin, Outcome),
    ) -> Result<(), Error> {
        let selection = self.bound.selection;
        let node = selection.steps.last().ok_or(Error::Incomplete)?.node;
        let _walk = self.pool.enter();
        output.visit(|frame| {
            self.bound.poll(access, self.until)?;
            let (pos, view) = transcript::decode(frame).map_err(|_| Error::Incompatible)?;
            let port = pos.port as usize;
            let stop = port == 0 && pos.parent.is_some();
            let (origin, event) = match view {
                transcript::View::Row(id, _) if port < selection.terminals.len() => {
                    (id, Outcome::Row(port))
                }
                transcript::View::Dropped(id)
                    if stop && matches!(node, PlanNode::Transform { .. }) =>
                {
                    (id, Outcome::Dropped)
                }
                transcript::View::Rejected(id, ..)
                    if stop
                        && matches!(node, PlanNode::Transform { .. } | PlanNode::Route { .. }) =>
                {
                    (id, Outcome::Rejected)
                }
                _ => return Err(Error::Incompatible),
            };
            observe(origin, event);
            Ok(())
        })?;
        self.bound.poll(access, self.until)
    }
}

enum Outcome {
    Row(usize),
    Dropped,
    Rejected,
}
