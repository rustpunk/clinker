//! Rows a Sink's writer accepted, held back from the run's written and ok
//! counts until their bytes reach the destination.

use clinker_format::{FormatWriter, FormatWriterHandle};

use crate::executor::stream_event::SourceRowId;

/// The rows one writer accepted and has not delivered, oldest first.
///
/// A writer gathers less than one delivery buffer of output, so this holds at
/// most the rows that fit there, whatever the input size.
#[derive(Default)]
pub(crate) struct UndeliveredRows(Vec<SourceRowId>);

impl UndeliveredRows {
    /// `writer` accepted `row`: hold it, and pass every row now delivered to
    /// `delivered`. An Output without a writer delivers its rows at once.
    pub(crate) fn accept(
        &mut self,
        row: SourceRowId,
        writer: Option<&FormatWriterHandle>,
        delivered: impl FnMut(SourceRowId),
    ) {
        self.0.push(row);
        self.settle(writer, delivered);
    }

    /// Pass every row `writer` has delivered to `delivered`. Rows a failed or
    /// cancelled delivery left behind stay here and are never counted.
    pub(crate) fn settle(
        &mut self,
        writer: Option<&FormatWriterHandle>,
        delivered: impl FnMut(SourceRowId),
    ) {
        let undelivered = writer.map_or(0, |writer| writer.undelivered_records());
        let undelivered = usize::try_from(undelivered).unwrap_or(usize::MAX);
        let settled = self.0.len().saturating_sub(undelivered);
        self.0.drain(..settled).for_each(delivered);
    }
}
