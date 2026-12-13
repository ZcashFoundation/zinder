//! The canonical writer scans deferred shielded payloads in height order.
//! A stride enters the verification record only after every payload passes.
//!
//! Holding the primary lock until the worker exits prevents an old scan
//! from overwriting a newer writer's record.

use std::{
    path::PathBuf,
    sync::Arc,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use parking_lot::{Condvar, Mutex};
use zinder_core::BlockHash;

use super::{
    SettledSegmentsError, VerifiedDir,
    cache::SettledSegmentReaderCache,
    layout::SettledSegmentIndexEntry,
    snapshot::DeferredStrideVerifier,
    verification_record::{RecordIo, SegmentVerificationRecord, StrideFileStamps},
};

/// Gauge of strides whose payloads await the background scan.
const DEFERRED_STRIDES_METRIC: &str = "zinder_store_settled_segment_deferred_payload_strides";
/// Counter of strides the background scan finished, by outcome.
const DEFERRED_SCANS_METRIC: &str = "zinder_store_settled_segment_deferred_payload_scans_total";
/// Target ceiling for average payload throughput between pauses.
const MAX_SCAN_BYTES_PER_SECOND: u64 = 64 * 1024 * 1024;
/// Payload bytes the scan reads between two pauses.
///
/// Shorter chunks compete with serving reads in more I/O time slices on
/// throttled disks. One typical stride leaves longer gaps between bursts.
const SCAN_CHUNK_BYTES: u64 = 16 * 1024 * 1024;
/// Minimum pause as a multiple of the time spent verifying a chunk.
const PAUSE_PER_BUSY: u32 = 3;
/// Least time between two record writes while the scan runs.
const RECORD_WRITE_INTERVAL: Duration = Duration::from_secs(5);

/// One stride an admission deferred.
#[derive(Clone, Debug)]
pub(crate) struct DeferredStride {
    pub(crate) entry: SettledSegmentIndexEntry,
    /// End hash of the preceding stride, which this one must link to.
    pub(crate) expected_prev_hash: Option<BlockHash>,
    /// Stamps of the files admission checked, whose raw blocks it already
    /// cross-checked against their supplement.
    pub(crate) stamps: StrideFileStamps,
}

/// Sets the gauge of strides whose payloads await the background scan.
fn set_deferred_stride_gauge(strides: usize) {
    #[allow(
        clippy::cast_precision_loss,
        reason = "Stride counts stay far below 2^52."
    )]
    metrics::gauge!(DEFERRED_STRIDES_METRIC).set(strides as f64);
}

/// The background scan of the strides one primary admission deferred.
///
/// Each state holds at most one pointer, which keeps the canonical store,
/// and the futures that hold it, small.
#[derive(Debug, Default)]
pub(crate) enum DeferredPayloadVerification {
    /// No stride awaits the scan, or the scan could not start.
    #[default]
    Idle,
    /// Deferred strides wait for the canonical writer to accept the store.
    Pending(Box<DeferredPayloadScan>),
    /// The scan runs on its own thread.
    Running(Box<DeferredPayloadScanHandle>),
}

impl DeferredPayloadVerification {
    pub(crate) fn pending(scan: Option<DeferredPayloadScan>) -> Self {
        scan.map_or(Self::Idle, |scan| Self::Pending(Box::new(scan)))
    }

    /// Starts a pending scan, admitting each stride it verifies into
    /// `cache`.
    ///
    /// A scan that cannot start leaves its strides unvouched. Their reads
    /// keep checking each payload digest and the next start defers them
    /// again, so the store keeps serving.
    pub(crate) fn start(&mut self, cache: &Arc<SettledSegmentReaderCache>) {
        *self = match std::mem::take(self) {
            Self::Idle => Self::Idle,
            Self::Running(handle) => Self::Running(handle),
            Self::Pending(scan) => {
                let strides = scan.strides.len();
                match (*scan).spawn(Arc::clone(cache)) {
                    Ok(handle) => Self::Running(Box::new(handle)),
                    Err(error) => {
                        tracing::error!(
                            target: "zinder::store",
                            event = "settled_segment_payload_verification_not_started",
                            strides,
                            %error,
                            "could not start the background scan of deferred settled segment payloads; their reads keep checking every payload digest and the next start defers them again"
                        );
                        Self::Idle
                    }
                }
            }
        };
    }

    /// Stops a running scan and waits for its last record write.
    pub(crate) fn stop(&mut self) {
        if let Self::Running(handle) = std::mem::take(self) {
            drop(handle);
        }
    }

    /// Waits for a running scan to finish every stride.
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn finish(&mut self) {
        if let Self::Running(handle) = std::mem::take(self) {
            (*handle).finish();
        }
    }
}

/// The strides one admission deferred and the record it wrote.
#[derive(Debug)]
pub(crate) struct DeferredPayloadScan {
    store_root: PathBuf,
    record: SegmentVerificationRecord,
    strides: Vec<DeferredStride>,
    record_io: RecordIo,
    #[cfg(all(test, target_os = "linux"))]
    pub(super) pause_on_first_stride: Option<std::sync::mpsc::Sender<()>>,
}

impl DeferredPayloadScan {
    pub(super) const fn new(
        store_root: PathBuf,
        record: SegmentVerificationRecord,
        strides: Vec<DeferredStride>,
        record_io: RecordIo,
    ) -> Self {
        Self {
            store_root,
            record,
            strides,
            record_io,
            #[cfg(all(test, target_os = "linux"))]
            pause_on_first_stride: None,
        }
    }

    /// Starts the scan on its own thread, admitting each stride it verifies
    /// into `cache`. Dropping the returned handle stops it.
    pub(crate) fn spawn(
        self,
        cache: Arc<SettledSegmentReaderCache>,
    ) -> Result<DeferredPayloadScanHandle, SettledSegmentsError> {
        let stop = Arc::new(StopSignal::default());
        let thread_stop = Arc::clone(&stop);
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let thread = std::thread::Builder::new()
            .name("zinder-vouch".to_owned())
            .spawn(move || {
                tracing::dispatcher::with_default(&dispatch, || self.run(&cache, &thread_stop));
            })?;
        Ok(DeferredPayloadScanHandle {
            stop,
            thread: Some(thread),
        })
    }

    fn run(mut self, cache: &SettledSegmentReaderCache, stop: &StopSignal) {
        let started = Instant::now();
        let _gauge = DeferredStrideGauge::start(self.strides.len());
        tracing::info!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_started",
            strides = self.strides.len(),
            "streaming the payloads of settled segments admitted before their first full verification"
        );
        let mut tally = ScanTally::default();
        match VerifiedDir::open_existing(&self.store_root, &[]).and_then(|root_dir| {
            DeferredStrideVerifier::open(&self.store_root, &self.strides, cache)
                .map(|verifier| (root_dir, verifier))
        }) {
            Ok((root_dir, verifier)) => {
                self.scan(&verifier, &root_dir, stop, &mut tally);
                self.write_record(&root_dir);
                self.record_failure(&root_dir, &mut tally, true);
            }
            Err(error) => {
                // Without its directories no stride can be verified; the next
                // admission reports why.
                tracing::error!(
                    target: "zinder::store",
                    event = "settled_segment_payload_verification_failed",
                    %error,
                    "could not open the settled segment directories to verify deferred payloads"
                );
            }
        }
        tracing::info!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_finished",
            vouched = tally.vouched,
            failed = tally.failed,
            remaining = self.strides.len() - tally.vouched - tally.failed,
            elapsed_ms = started.elapsed().as_millis(),
            "finished streaming deferred settled segment payloads"
        );
    }

    fn scan(
        &mut self,
        verifier: &DeferredStrideVerifier<'_>,
        root_dir: &VerifiedDir,
        stop: &StopSignal,
        tally: &mut ScanTally,
    ) {
        let pacer = ScanPacer::new(stop);
        let pace = |bytes| pacer.consumed(bytes);
        let mut last_write = Instant::now();
        for stride in &self.strides {
            if stop.raised() {
                return;
            }
            #[cfg(all(test, target_os = "linux"))]
            if let Some(started) = self.pause_on_first_stride.take() {
                let _ = started.send(());
                stop.changed
                    .wait_while(&mut stop.raised.lock(), |raised| !*raised);
            }
            match verifier.verify(stride, &pace) {
                Ok(stamps) => {
                    self.record.record_streamed(&stride.entry, &stamps);
                    tally.vouched += 1;
                    metrics::counter!(DEFERRED_SCANS_METRIC, "outcome" => "vouched").increment(1);
                }
                Err(error) => {
                    tracing::error!(
                        target: "zinder::store",
                        event = "settled_segment_payload_verification_failed",
                        start_height = stride.entry.start_height.value(),
                        end_height = stride.entry.end_block.height.value(),
                        %error,
                        "a settled segment failed its deferred payload verification; its reads check every payload digest, and the next start refuses the store unless it verifies"
                    );
                    tally.failed += 1;
                    metrics::counter!(DEFERRED_SCANS_METRIC, "outcome" => "failed").increment(1);
                }
            }
            metrics::gauge!(DEFERRED_STRIDES_METRIC).decrement(1.0);
            self.record_failure(root_dir, tally, false);
            if last_write.elapsed() >= RECORD_WRITE_INTERVAL {
                self.write_record(root_dir);
                last_write = Instant::now();
            }
        }
    }

    /// Creates the failed scan marker once a stride failed, retrying after
    /// each later stride until it succeeds. `last` marks the final attempt.
    fn record_failure(&self, root_dir: &VerifiedDir, tally: &mut ScanTally, last: bool) {
        if tally.failed == 0 || tally.failure_recorded {
            return;
        }
        match (self.record_io.mark_scan_failed)(root_dir) {
            Ok(()) => tally.failure_recorded = true,
            Err(error) if last => tracing::error!(
                target: "zinder::store",
                event = "settled_segment_payload_verification_failure_not_recorded",
                %error,
                "could not record the failed deferred settled segment verification, so the next start may defer that segment again; its reads keep checking every payload digest"
            ),
            Err(error) if !tally.failure_reported => {
                tally.failure_reported = true;
                tracing::error!(
                    target: "zinder::store",
                    event = "settled_segment_payload_verification_failure_not_recorded",
                    %error,
                    "could not record the failed deferred settled segment verification yet; retrying after each segment"
                );
            }
            Err(_) => {}
        }
    }

    fn write_record(&self, root_dir: &VerifiedDir) {
        if let Err(error) = (self.record_io.write)(&self.record, root_dir) {
            tracing::warn!(
                target: "zinder::store",
                event = "segment_verification_record_not_written",
                %error,
                "could not record deferred settled segment verification, so the next admission defers those strides again"
            );
        }
    }
}

#[derive(Default)]
struct ScanTally {
    vouched: usize,
    failed: usize,
    /// Whether the failed scan marker exists for this scan's failures.
    failure_recorded: bool,
    /// Whether a failed attempt to create the marker was logged.
    failure_reported: bool,
}

/// Holds the gauge of strides awaiting the scan while it runs and zeroes it
/// when the scan thread exits, even by unwinding.
struct DeferredStrideGauge;

impl DeferredStrideGauge {
    fn start(strides: usize) -> Self {
        set_deferred_stride_gauge(strides);
        Self
    }
}

impl Drop for DeferredStrideGauge {
    fn drop(&mut self) {
        set_deferred_stride_gauge(0);
    }
}

/// Spreads the scan's payload reads into chunks with a pause after each.
///
/// The pause lasts at least three times as long as reading the chunk took,
/// and long enough that the scan stays under [`MAX_SCAN_BYTES_PER_SECOND`].
/// Once the scan is asked to stop, it reads the rest of its stride without
/// pausing.
struct ScanPacer<'a> {
    stop: &'a StopSignal,
    chunk: Mutex<PacedChunk>,
}

struct PacedChunk {
    started: Instant,
    bytes: u64,
}

impl<'a> ScanPacer<'a> {
    fn new(stop: &'a StopSignal) -> Self {
        Self {
            stop,
            chunk: Mutex::new(PacedChunk {
                started: Instant::now(),
                bytes: 0,
            }),
        }
    }

    fn consumed(&self, bytes: u64) {
        let mut chunk = self.chunk.lock();
        chunk.bytes = chunk.bytes.saturating_add(bytes);
        if chunk.bytes < SCAN_CHUNK_BYTES {
            return;
        }
        let busy = chunk.started.elapsed();
        let at_max_rate = Duration::from_micros(
            chunk.bytes.saturating_mul(1_000_000) / MAX_SCAN_BYTES_PER_SECOND,
        );
        self.stop
            .wait((busy * PAUSE_PER_BUSY).max(at_max_rate.saturating_sub(busy)));
        *chunk = PacedChunk {
            started: Instant::now(),
            bytes: 0,
        };
    }
}

/// A running background scan, stopped and joined when dropped.
#[derive(Debug)]
pub(crate) struct DeferredPayloadScanHandle {
    stop: Arc<StopSignal>,
    thread: Option<JoinHandle<()>>,
}

impl DeferredPayloadScanHandle {
    /// Waits for the scan to finish every stride.
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn finish(mut self) {
        if let Some(thread) = self.thread.take() {
            join_scan(thread);
        }
    }
}

impl Drop for DeferredPayloadScanHandle {
    fn drop(&mut self) {
        self.stop.raise();
        if let Some(thread) = self.thread.take() {
            join_scan(thread);
        }
    }
}

fn join_scan(thread: JoinHandle<()>) {
    if thread.join().is_err() {
        tracing::error!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_panicked",
            "the background scan of deferred settled segment payloads panicked; the strides it had not recorded stay unvouched and the next start defers them again"
        );
    }
}

#[derive(Debug, Default)]
struct StopSignal {
    raised: Mutex<bool>,
    changed: Condvar,
}

impl StopSignal {
    fn raise(&self) {
        *self.raised.lock() = true;
        self.changed.notify_all();
    }

    fn raised(&self) -> bool {
        *self.raised.lock()
    }

    /// Waits up to `timeout`, returning whether the signal was raised.
    fn wait(&self, timeout: Duration) -> bool {
        let mut raised = self.raised.lock();
        if !*raised {
            let _ = self.changed.wait_for(&mut raised, timeout);
        }
        *raised
    }
}
