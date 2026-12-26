//! Byte-counting I/O wrapper and shared counter.
//!
//! `SharedByteCounter` is shared between a `CountingWriter` (write side) and
//! a `CountedFormatWriter` or `SplittingWriter` (read side). `CountingWriter`
//! increments the counter by the bytes its destination accepted.
//!
//! Uses `Arc<AtomicU64>` for `Send + Sync` — required because `SplittingWriter`
//! and its contents must be `Send`.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use clinker_record::{DocumentContext, Record};

use crate::error::FormatError;
use crate::preparation::WriterScope;
use crate::reserved::ReservedBuffer;
use crate::traits::{FormatWriter, FormatWriterHandle};

/// Byte counter shared between a `CountingWriter` (write side) and
/// a `CountedFormatWriter` or `SplittingWriter` (read side).
///
/// Clone is cheap (`Arc` bump). The counter is monotonic within a single
/// writer lifetime; call `reset()` on rotation to zero out for the new file.
#[derive(Clone, Debug, Default)]
pub struct SharedByteCounter(Arc<AtomicU64>);

impl SharedByteCounter {
    pub fn new() -> Self {
        Self(Arc::new(AtomicU64::new(0)))
    }

    /// Total bytes written through the associated `CountingWriter`.
    pub fn bytes_written(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Reset counter to zero (e.g. on file rotation).
    pub fn reset(&self) {
        self.0.store(0, Ordering::Relaxed);
    }

    /// Increment by `n` bytes. Called internally by `CountingWriter::write`.
    fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }
}

/// How far one [`CountingWriter`]'s destination is behind what the writer
/// accepted, shared with the owner that counts records.
#[derive(Clone, Debug, Default)]
pub struct DeliveryProgress(Arc<DeliveryState>);

#[derive(Debug, Default)]
struct DeliveryState {
    accepted: AtomicU64,
    delivered: AtomicU64,
}

impl DeliveryProgress {
    fn accepted(&self) -> u64 {
        self.0.accepted.load(Ordering::Relaxed)
    }

    fn delivered(&self) -> u64 {
        self.0.delivered.load(Ordering::Relaxed)
    }

    fn accept(&self, n: u64) {
        self.0.accepted.fetch_add(n, Ordering::Relaxed);
    }

    fn deliver(&self, n: u64) {
        self.0.delivered.fetch_add(n, Ordering::Relaxed);
    }
}

/// Counts the records a writer accepted whose bytes its destination does not
/// hold in full, so a failed delivery is never reported as records written.
///
/// It keeps one offset per such record. Undelivered bytes never exceed one
/// delivery buffer, so neither do the offsets, whatever the input size.
#[derive(Debug, Default)]
pub(crate) struct RecordDelivery {
    progress: DeliveryProgress,
    /// Where each undelivered record ends in the accepted bytes, oldest first.
    ends: VecDeque<u64>,
}

impl RecordDelivery {
    pub(crate) fn new(progress: DeliveryProgress) -> Self {
        Self {
            progress,
            ends: VecDeque::new(),
        }
    }

    /// The writer accepted one more record.
    pub(crate) fn accepted(&mut self) {
        let delivered = self.progress.delivered();
        while self.ends.front().is_some_and(|end| *end <= delivered) {
            self.ends.pop_front();
        }
        let end = self.progress.accepted();
        if end > delivered {
            self.ends.push_back(end);
        }
    }

    /// The latest records the destination does not hold in full.
    pub(crate) fn undelivered(&self) -> u64 {
        let delivered = self.progress.delivered();
        let settled = self.ends.partition_point(|end| *end <= delivered);
        (self.ends.len() - settled) as u64
    }
}

/// Bytes a [`CountingWriter::buffered`] destination gathers before it writes.
const DELIVERY_BUFFER_BYTES: usize = 8 * 1024;

/// Writer wrapper that counts the bytes the inner writer accepted.
///
/// The counter can be read by the owner (e.g., `SplittingWriter`) without
/// reaching through the format writer's type hierarchy.
///
/// A [buffered](Self::buffered) destination gathers small writes, so output
/// made of short records does not cost a system call each. Gathered bytes are
/// counted only once delivered. `flush` delivers them and reports a failure:
/// flush is mandatory before the file is rotated or closed. Dropping the writer
/// still delivers what it accepted, so an output abandoned on a later failure
/// holds every record written before it, but a failure of that last delivery is
/// not reported. A cancelled run's writer delivers nothing more. A failed
/// delivery is never retried.
pub struct CountingWriter<W: Write> {
    inner: W,
    counter: SharedByteCounter,
    gathered: Option<ReservedBuffer>,
    /// The run a buffered destination belongs to, whose cancellation is
    /// checked between delivering the gathered bytes and flushing.
    scope: Option<WriterScope>,
    progress: DeliveryProgress,
    failed: bool,
}

impl<W: Write> CountingWriter<W> {
    pub fn new(inner: W, counter: SharedByteCounter) -> Self {
        Self {
            inner,
            counter,
            gathered: None,
            scope: None,
            progress: DeliveryProgress::default(),
            failed: false,
        }
    }

    /// Gather small writes in a buffer admitted from `scope`. The buffer is
    /// optional: when it does not fit now, every write goes straight through.
    pub fn buffered(inner: W, counter: SharedByteCounter, scope: &WriterScope) -> Self {
        let mut buffer = ReservedBuffer::new(scope.allocation().clone());
        let admitted = buffer
            .reserve_exact_with(DELIVERY_BUFFER_BYTES, true)
            .is_ok();
        let mut writer = Self::new(inner, counter);
        writer.gathered = admitted.then_some(buffer);
        writer.scope = Some(scope.clone());
        writer
    }

    /// This writer's delivery state, for the owner that counts its records.
    pub fn progress(&self) -> DeliveryProgress {
        self.progress.clone()
    }

    fn deliver_gathered(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("an earlier delivery failed"));
        }
        let Some(gathered) = &mut self.gathered else {
            return Ok(());
        };
        let mut rest = gathered.as_slice();
        while !rest.is_empty() {
            match self.inner.write(rest) {
                Ok(0) => {
                    self.failed = true;
                    return Err(io::ErrorKind::WriteZero.into());
                }
                Ok(n) => {
                    self.counter.add(n as u64);
                    self.progress.deliver(n as u64);
                    rest = &rest[n..];
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    self.failed = true;
                    return Err(error);
                }
            }
        }
        gathered.clear();
        Ok(())
    }

    /// Access the shared byte counter.
    pub fn counter(&self) -> &SharedByteCounter {
        &self.counter
    }

    /// Total bytes written through this writer (delegates to shared counter).
    pub fn bytes_written(&self) -> u64 {
        self.counter.bytes_written()
    }
}

impl<W: Write> Drop for CountingWriter<W> {
    fn drop(&mut self) {
        let cancelled = self
            .scope
            .as_ref()
            .is_some_and(|scope| scope.check_cancelled().is_err());
        if !self.failed && !cancelled && !std::thread::panicking() {
            let _ = self.deliver_gathered();
        }
    }
}

impl<W: Write> Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(gathered) = &self.gathered {
            if gathered.len() + buf.len() > gathered.capacity() || self.failed {
                self.deliver_gathered()?;
            }
            if let Some(gathered) = &mut self.gathered
                && buf.len() < gathered.capacity()
            {
                gathered.extend_from_slice(buf).map_err(io::Error::other)?;
                self.progress.accept(buf.len() as u64);
                return Ok(buf.len());
            }
        }
        let n = self.inner.write(buf)?;
        self.counter.add(n as u64);
        self.progress.accept(n as u64);
        self.progress.deliver(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.deliver_gathered()?;
        if let Some(scope) = &self.scope {
            scope.check_cancelled().map_err(io::Error::other)?;
        }
        self.inner.flush()
    }
}

/// Format writer wrapper that exposes byte count from a `SharedByteCounter`.
///
/// Retains the `FormatWriterHandle` produced by a writer factory that
/// used a `CountingWriter` internally. The `SharedByteCounter` is the
/// same instance passed to the `CountingWriter`, so `bytes_written()`
/// reflects actual bytes flushed to the I/O layer.
///
/// Used for non-split writers; split writers query their own counter
/// inside `SplittingWriter` directly.
pub struct CountedFormatWriter {
    inner: FormatWriterHandle,
    counter: SharedByteCounter,
    delivery: RecordDelivery,
}

impl CountedFormatWriter {
    /// Retain the inner writer and its ownership without allocating a wrapper.
    /// Heap-allocated counting wrappers require their own admitted handle.
    pub fn new(inner: FormatWriterHandle, counter: SharedByteCounter) -> Self {
        Self {
            inner,
            counter,
            delivery: RecordDelivery::default(),
        }
    }

    /// Follow the delivery of the [`CountingWriter`] under this writer, taken
    /// from [`CountingWriter::progress`] before it was handed over.
    pub fn with_progress(mut self, progress: DeliveryProgress) -> Self {
        self.delivery = RecordDelivery::new(progress);
        self
    }
}

impl FormatWriter for CountedFormatWriter {
    fn write_record(&mut self, record: &Record) -> Result<(), FormatError> {
        self.inner.write_record(record)?;
        self.delivery.accepted();
        Ok(())
    }

    fn flush(&mut self) -> Result<(), FormatError> {
        self.inner.flush()
    }

    /// Forward to the wrapped writer so byte-limit split accounting reaches the
    /// real format writer's non-finalizing drain rather than falling back to
    /// this shim's finalizing `flush`.
    fn flush_bytes(&mut self) -> Result<(), FormatError> {
        self.inner.flush_bytes()
    }

    fn bytes_written(&self) -> Option<u64> {
        Some(self.counter.bytes_written())
    }

    fn undelivered_records(&self) -> u64 {
        self.delivery.undelivered()
    }

    /// Forward to the wrapped writer so per-document framing reaches the real
    /// format writer rather than dying at this counting shim.
    fn begin_document(&mut self, doc: &DocumentContext) -> Result<(), FormatError> {
        self.inner.begin_document(doc)
    }

    /// Forward to the wrapped writer; see [`Self::begin_document`].
    fn end_document(&mut self, doc: &DocumentContext) -> Result<(), FormatError> {
        self.inner.end_document(doc)
    }

    /// Forward to the wrapped writer so its truncations reach the run report.
    fn truncation_summary(&self) -> Option<crate::truncation::TruncationSummary> {
        self.inner.truncation_summary()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shared_byte_counter_new_starts_at_zero() {
        let counter = SharedByteCounter::new();
        assert_eq!(counter.bytes_written(), 0);
    }

    #[test]
    fn test_shared_byte_counter_reset() {
        let counter = SharedByteCounter::new();
        counter.add(100);
        assert_eq!(counter.bytes_written(), 100);
        counter.reset();
        assert_eq!(counter.bytes_written(), 0);
    }

    #[test]
    fn test_shared_byte_counter_clone_shares_state() {
        let counter = SharedByteCounter::new();
        let clone = counter.clone();
        counter.add(42);
        assert_eq!(clone.bytes_written(), 42);
    }

    #[test]
    fn test_counting_writer_accuracy() {
        let counter = SharedByteCounter::new();
        let mut buf = Vec::new();
        let mut cw = CountingWriter::new(&mut buf, counter.clone());
        cw.write_all(b"hello").unwrap();
        cw.write_all(b" world").unwrap();
        assert_eq!(cw.bytes_written(), 11);
        assert_eq!(counter.bytes_written(), 11);
        drop(cw);
        assert_eq!(buf.len(), 11);
    }

    #[test]
    fn test_counting_writer_flush() {
        let counter = SharedByteCounter::new();
        let mut buf = Vec::new();
        let mut cw = CountingWriter::new(&mut buf, counter.clone());
        cw.write_all(b"data before flush").unwrap();
        cw.flush().unwrap();
        assert_eq!(counter.bytes_written(), 17);
    }

    #[test]
    fn test_counted_format_writer_bytes_written() {
        use clinker_record::{Schema, Value};
        use std::sync::Arc;

        use crate::csv::writer::{CsvEncoder, CsvWriterConfig};
        use crate::preparation::MemoryOnlyResources;

        let counter = SharedByteCounter::new();
        let buf: Vec<u8> = Vec::new();
        let counting = CountingWriter::new(buf, counter.clone());
        let schema =
            clinker_record::owned_storage::SharedStorage::from_arc(Arc::new(Schema::new(vec![
                "x".into(),
            ])));
        let provider = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
        let encoder = CsvEncoder::new(
            schema.clone(),
            &CsvWriterConfig::default(),
            provider.resources(),
        )
        .unwrap();
        let csv = encoder
            .into_boxed_writer(counting, provider.resources())
            .unwrap();
        let mut counted = CountedFormatWriter::new(csv, counter.clone());

        // FormatWriter::bytes_written should return Some via the shared counter
        assert_eq!(counted.bytes_written(), Some(0));

        let record = Record::new(schema.clone(), vec![Value::Integer(42)]);
        counted.write_record(&record).unwrap();
        counted.flush().unwrap();

        let bytes = counted.bytes_written().unwrap();
        assert!(bytes > 0, "should have written some bytes");
    }

    use crate::traits::test_support::HookProbe;

    #[test]
    fn counted_format_writer_forwards_document_hooks_to_inner() {
        use std::sync::{Arc, Mutex};

        use clinker_record::{DocumentId, EnvelopeRecord};

        let log = Arc::new(Mutex::new(Vec::new()));
        let probe = HookProbe::with_log(Arc::clone(&log));
        let mut counted = CountedFormatWriter::new(
            FormatWriterHandle::from_legacy(Box::new(probe)),
            SharedByteCounter::new(),
        );

        let doc = DocumentContext::new(
            DocumentId::next(),
            Arc::from("file.x12"),
            EnvelopeRecord::empty(),
        );
        counted.begin_document(&doc).unwrap();
        counted.end_document(&doc).unwrap();

        // The hooks must reach the wrapped writer rather than dying on the
        // counting shim's no-op default.
        assert_eq!(
            *log.lock().unwrap(),
            vec!["begin:file.x12", "end:file.x12"],
            "begin/end_document forward through the counting wrapper",
        );
    }

    #[test]
    fn counted_format_writer_forwards_flush_bytes_to_inner() {
        use std::sync::{Arc, Mutex};

        let log = Arc::new(Mutex::new(Vec::new()));
        let probe = HookProbe::with_log(Arc::clone(&log));
        let mut counted = CountedFormatWriter::new(
            FormatWriterHandle::from_legacy(Box::new(probe)),
            SharedByteCounter::new(),
        );

        // `flush_bytes` must reach the inner writer's non-finalizing drain, not
        // fall back to the finalizing `flush` default.
        counted.flush_bytes().unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            vec!["flush_bytes"],
            "flush_bytes forwards through the counting wrapper without finalizing",
        );
    }

    #[test]
    fn counted_format_writer_forwards_truncation_summary_to_inner() {
        use std::sync::{Arc, Mutex};

        let probe = HookProbe::with_log(Arc::new(Mutex::new(Vec::new())));
        let mut counted = CountedFormatWriter::new(
            FormatWriterHandle::from_legacy(Box::new(probe)),
            SharedByteCounter::new(),
        );
        assert_eq!(counted.truncation_summary(), None);
        let schema = clinker_record::owned_storage::SharedStorage::from_arc(Arc::new(
            clinker_record::Schema::new(vec![]),
        ));
        counted.write_record(&Record::new(schema, vec![])).unwrap();
        assert_eq!(
            counted
                .truncation_summary()
                .map(|summary| summary.total_cells()),
            Some(1),
            "the inner writer's account reaches the wrapper's caller",
        );
    }
}

#[cfg(test)]
mod buffered_tests {
    use super::*;
    use crate::preparation::MemoryOnlyResources;
    use std::num::NonZeroUsize;
    use std::sync::Mutex;

    /// Records each write; fails every write after `accept` bytes.
    #[derive(Clone, Default)]
    struct Probe {
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        accept: Option<usize>,
    }
    impl Write for Probe {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let mut writes = self.writes.lock().unwrap();
            let taken: usize = writes.iter().map(Vec::len).sum();
            let n = bytes.len().min(self.accept.unwrap_or(usize::MAX) - taken);
            if n == 0 {
                return Err(io::Error::other("destination is full"));
            }
            writes.push(bytes[..n].to_vec());
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn buffered(limit: usize, probe: &Probe) -> (CountingWriter<Probe>, MemoryOnlyResources) {
        let provider = MemoryOnlyResources::new(NonZeroUsize::new(limit).unwrap());
        let scope = provider.resources().scope().unwrap();
        let writer = CountingWriter::buffered(probe.clone(), SharedByteCounter::new(), &scope);
        (writer, provider)
    }

    #[test]
    fn small_writes_are_gathered_in_order_and_counted_on_delivery() {
        let probe = Probe::default();
        let (mut writer, provider) = buffered(DELIVERY_BUFFER_BYTES, &probe);
        assert_eq!(provider.used(), DELIVERY_BUFFER_BYTES, "buffer is admitted");
        let mut expected = Vec::new();
        for i in 0..5_000u32 {
            let line = format!("row {i}\n");
            writer.write_all(line.as_bytes()).unwrap();
            expected.extend_from_slice(line.as_bytes());
            let delivered: usize = probe.writes.lock().unwrap().iter().map(Vec::len).sum();
            assert_eq!(writer.bytes_written(), delivered as u64);
        }
        // A write that cannot fit goes straight out, after what it follows.
        let large = vec![b'x'; DELIVERY_BUFFER_BYTES];
        writer.write_all(&large).unwrap();
        expected.extend_from_slice(&large);
        writer.write_all(b"tail").unwrap();
        expected.extend_from_slice(b"tail");
        writer.flush().unwrap();
        assert_eq!(probe.writes.lock().unwrap().concat(), expected);
        assert_eq!(writer.bytes_written(), expected.len() as u64);
        assert!(probe.writes.lock().unwrap().len() < 14);
        drop(writer);
        assert_eq!(provider.used(), 0);
    }

    #[test]
    fn a_buffer_that_does_not_fit_writes_through() {
        let probe = Probe::default();
        let (mut writer, provider) = buffered(DELIVERY_BUFFER_BYTES - 1, &probe);
        assert_eq!(provider.used(), 0);
        writer.write_all(b"ab").unwrap();
        writer.write_all(b"cd").unwrap();
        assert_eq!(*probe.writes.lock().unwrap(), [b"ab", b"cd"]);
        assert_eq!(writer.bytes_written(), 4);
    }

    #[test]
    fn a_record_counts_as_delivered_once_the_destination_holds_all_of_it() {
        let probe = Probe {
            accept: Some(DELIVERY_BUFFER_BYTES + 5),
            ..Default::default()
        };
        let (mut writer, _provider) = buffered(DELIVERY_BUFFER_BYTES, &probe);
        let mut records = RecordDelivery::new(writer.progress());
        for (record, undelivered) in [
            (b"abc".to_vec(), 1),
            (b"def".to_vec(), 2),
            // Does not fit beside the first two, which are delivered whole.
            (vec![b'x'; DELIVERY_BUFFER_BYTES - 6], 3),
            (b"four".to_vec(), 1),
            (b"five".to_vec(), 2),
        ] {
            writer.write_all(&record).unwrap();
            records.accepted();
            assert_eq!(records.undelivered(), undelivered);
        }
        // The destination takes "four" and one byte of "five".
        writer.flush().unwrap_err();
        assert_eq!(records.undelivered(), 1);
        drop(writer);
        assert_eq!(records.undelivered(), 1, "a failed delivery is not retried");
    }

    #[test]
    fn a_writer_that_gathers_nothing_leaves_no_record_undelivered() {
        let mut writer = CountingWriter::new(Vec::new(), SharedByteCounter::new());
        let mut records = RecordDelivery::new(writer.progress());
        writer.write_all(b"abc").unwrap();
        records.accepted();
        assert_eq!(records.undelivered(), 0);
    }

    #[test]
    fn dropping_an_unflushed_writer_delivers_what_it_accepted() {
        let probe = Probe::default();
        let (mut writer, provider) = buffered(DELIVERY_BUFFER_BYTES, &probe);
        writer.write_all(b"unfinished").unwrap();
        assert!(probe.writes.lock().unwrap().is_empty());
        drop(writer);
        assert_eq!(probe.writes.lock().unwrap().concat(), b"unfinished");
        assert_eq!(provider.used(), 0);
    }

    #[test]
    fn a_failed_delivery_is_never_retried() {
        let probe = Probe {
            accept: Some(3),
            ..Probe::default()
        };
        let (mut writer, _provider) = buffered(DELIVERY_BUFFER_BYTES, &probe);
        writer.write_all(b"abcdef").unwrap();
        assert!(writer.flush().is_err());
        assert_eq!(writer.bytes_written(), 3, "only accepted bytes are counted");
        assert!(writer.flush().is_err());
        assert!(writer.write_all(b"more").is_err());
        drop(writer);
        assert_eq!(probe.writes.lock().unwrap().concat(), b"abc");
    }
}
