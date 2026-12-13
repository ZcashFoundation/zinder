//! The canonical writer scans deferred shielded payloads in height order.
//! A stride enters the verification record only after every payload passes.
//!
//! Holding the primary lock until the worker exits prevents an old scan
//! from overwriting a newer writer's record.

use std::{
    ops::ControlFlow,
    sync::{
        Arc,
        mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use zinder_core::BlockHash;

use crate::SettledShieldedSegmentError;

use super::{
    SettledSegmentsError,
    cache::SettledSegmentReaderCache,
    layout::SettledSegmentIndexEntry,
    snapshot::StrideVerifier,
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

    /// Starts a pending scan, admitting each verified stride to the writer's cache.
    ///
    /// A scan that cannot start leaves its strides unvouched. Their reads
    /// keep checking each payload digest and the next start defers them
    /// again, so the store keeps serving.
    pub(crate) fn start(&mut self) {
        *self = match std::mem::take(self) {
            Self::Idle => Self::Idle,
            Self::Running(handle) => Self::Running(handle),
            Self::Pending(scan) => {
                let strides = scan.strides.len();
                match (*scan).spawn() {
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
    cache: Arc<SettledSegmentReaderCache>,
    record: SegmentVerificationRecord,
    strides: Vec<DeferredStride>,
    record_io: RecordIo,
    #[cfg(all(test, target_os = "linux"))]
    pub(super) pause_on_frame: Option<(usize, Sender<()>)>,
}

impl DeferredPayloadScan {
    pub(super) const fn new(
        cache: Arc<SettledSegmentReaderCache>,
        record: SegmentVerificationRecord,
        strides: Vec<DeferredStride>,
        record_io: RecordIo,
    ) -> Self {
        Self {
            cache,
            record,
            strides,
            record_io,
            #[cfg(all(test, target_os = "linux"))]
            pause_on_frame: None,
        }
    }

    /// Starts the scan on its own thread. Dropping the returned handle stops it.
    pub(crate) fn spawn(self) -> Result<DeferredPayloadScanHandle, SettledSegmentsError> {
        let (running, stop) = mpsc::channel();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let thread = std::thread::Builder::new()
            .name("zinder-vouch".to_owned())
            .spawn(move || {
                tracing::dispatcher::with_default(&dispatch, || self.run(&stop));
            })?;
        Ok(DeferredPayloadScanHandle {
            worker: Some((running, thread)),
        })
    }

    fn run(mut self, stop: &Receiver<()>) {
        let started = Instant::now();
        let mut tally = ScanTally::default();
        if let Err(error) = self.scan(stop, &mut tally) {
            tracing::error!(
                target: "zinder::store",
                event = "settled_segment_payload_verification_not_started",
                strides = self.strides.len(),
                %error,
                "could not open the settled segment directories to verify deferred payloads"
            );
            return;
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
        stop: &Receiver<()>,
        tally: &mut ScanTally,
    ) -> Result<(), SettledSegmentsError> {
        let verifier = StrideVerifier::for_deferred(&self.strides, &self.cache)?;
        let _gauge = DeferredStrideGauge::start(self.strides.len());
        tracing::info!(
            target: "zinder::store",
            event = "settled_segment_payload_verification_started",
            strides = self.strides.len(),
            "streaming the payloads of settled segments admitted before their first full verification"
        );
        let mut pacer = ScanPacer::new(stop);
        let mut last_write = Instant::now();
        let mut saved = self.record.verified_strides();
        for stride in &self.strides {
            if pacer.stopped() {
                break;
            }
            let mut pace = |bytes| {
                #[cfg(all(test, target_os = "linux"))]
                if let Some((remaining, started)) = &mut self.pause_on_frame {
                    *remaining -= 1;
                    if *remaining == 0 {
                        let _ = started.send(());
                        let _ = stop.recv();
                    }
                }
                pacer.consumed(bytes)
            };
            match verifier.verify_deferred(stride, &mut pace) {
                Ok(stamps) => {
                    self.record.record_streamed(&stride.entry, stamps);
                    tally.vouched += 1;
                    metrics::counter!(DEFERRED_SCANS_METRIC, "outcome" => "vouched").increment(1);
                }
                Err(SettledSegmentsError::Shielded(SettledShieldedSegmentError::Cancelled)) => {
                    break;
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
            set_deferred_stride_gauge(self.strides.len() - tally.vouched - tally.failed);
            self.record_failure(tally, false);
            if last_write.elapsed() >= RECORD_WRITE_INTERVAL {
                self.write_progress(&mut saved);
                last_write = Instant::now();
            }
        }
        self.write_progress(&mut saved);
        self.record_failure(tally, true);
        Ok(())
    }

    /// Creates the failed scan marker once a stride failed, retrying after
    /// each later stride until it succeeds. `last` marks the final attempt.
    fn record_failure(&self, tally: &mut ScanTally, last: bool) {
        if tally.failed == 0 || tally.failure_recorded {
            return;
        }
        match (self.record_io.mark_scan_failed)(self.cache.root_dir()) {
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

    fn write_progress(&self, saved: &mut usize) {
        if *saved == self.record.verified_strides() {
            return;
        }
        match (self.record_io.write)(&self.record, self.cache.root_dir()) {
            Ok(()) => *saved = self.record.verified_strides(),
            Err(error) => tracing::warn!(
                target: "zinder::store",
                event = "segment_verification_record_not_written",
                %error,
                "could not record deferred settled segment verification, so the next admission defers those strides again"
            ),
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
struct ScanPacer<'a> {
    stop: &'a Receiver<()>,
    started: Instant,
    bytes: u64,
}

impl<'a> ScanPacer<'a> {
    fn new(stop: &'a Receiver<()>) -> Self {
        Self {
            stop,
            started: Instant::now(),
            bytes: 0,
        }
    }

    fn stopped(&self) -> bool {
        self.stop.try_recv() != Err(TryRecvError::Empty)
    }

    fn consumed(&mut self, bytes: u64) -> ControlFlow<()> {
        if self.stopped() {
            return ControlFlow::Break(());
        }
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes < SCAN_CHUNK_BYTES {
            return ControlFlow::Continue(());
        }
        let busy = self.started.elapsed();
        let at_max_rate =
            Duration::from_micros(self.bytes.saturating_mul(1_000_000) / MAX_SCAN_BYTES_PER_SECOND);
        let pause = (busy * PAUSE_PER_BUSY).max(at_max_rate.saturating_sub(busy));
        if self.stop.recv_timeout(pause) != Err(RecvTimeoutError::Timeout) {
            return ControlFlow::Break(());
        }
        self.started = Instant::now();
        self.bytes = 0;
        ControlFlow::Continue(())
    }
}

/// Dropping the sole sender cancels the scan, including any pacing wait.
#[derive(Debug)]
pub(crate) struct DeferredPayloadScanHandle {
    worker: Option<(Sender<()>, JoinHandle<()>)>,
}

impl DeferredPayloadScanHandle {
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn finish(mut self) {
        if let Some((_running, thread)) = self.worker.take() {
            join_scan(thread);
        }
    }
}

impl Drop for DeferredPayloadScanHandle {
    fn drop(&mut self) {
        if let Some((running, thread)) = self.worker.take() {
            drop(running);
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
