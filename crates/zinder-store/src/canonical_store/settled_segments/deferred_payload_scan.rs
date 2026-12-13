//! The canonical writer scans deferred shielded payloads in height order.
//! A stride enters the verification record only after every payload passes.
//!
//! Holding the primary lock until the worker exits prevents an old scan
//! from overwriting a newer writer's record.

use std::{
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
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

/// Strides a live writer deferred and has yet to verify successfully.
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

/// The strides one admission deferred and the record it wrote.
#[derive(Debug)]
pub(crate) struct DeferredPayloadScan {
    cache: Arc<SettledSegmentReaderCache>,
    record: SegmentVerificationRecord,
    strides: Vec<DeferredStride>,
    record_io: RecordIo,
    unverified: Arc<DeferredStrideGauge>,
    #[cfg(all(test, target_os = "linux"))]
    pub(super) pause_on_frame: Option<(usize, Sender<()>)>,
}

impl DeferredPayloadScan {
    pub(super) fn new(
        cache: Arc<SettledSegmentReaderCache>,
        record: SegmentVerificationRecord,
        strides: Vec<DeferredStride>,
        record_io: RecordIo,
    ) -> Self {
        Self {
            cache,
            record,
            unverified: Arc::new(DeferredStrideGauge::new(strides.len())),
            strides,
            record_io,
            #[cfg(all(test, target_os = "linux"))]
            pause_on_frame: None,
        }
    }

    /// Starts the scan on its own thread. Dropping the returned handle stops it.
    pub(crate) fn start(self) -> DeferredPayloadScanHandle {
        let unverified = Arc::clone(&self.unverified);
        let strides = self.strides.len();
        let (running, stop) = mpsc::channel();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let worker = std::thread::Builder::new()
            .name("zinder-vouch".to_owned())
            .spawn(move || {
                tracing::dispatcher::with_default(&dispatch, || self.run(&stop));
            })
            .map(|thread| (running, thread))
            .inspect_err(|error| {
                tracing::error!(
                    target: "zinder::store",
                    event = "settled_segment_payload_verification_not_started",
                    strides,
                    %error,
                    "could not start the background scan of deferred settled segment payloads"
                );
            })
            .ok();
        DeferredPayloadScanHandle {
            worker,
            _unverified: unverified,
        }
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
                    self.unverified.verified_one();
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
                        "a settled segment failed deferred verification and retains first-read digest checks"
                    );
                    tally.failed += 1;
                    metrics::counter!(DEFERRED_SCANS_METRIC, "outcome" => "failed").increment(1);
                }
            }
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
            Err(error) if last || !tally.failure_reported => {
                tally.failure_reported = true;
                tracing::error!(
                    target: "zinder::store",
                    event = "settled_segment_payload_verification_failure_not_recorded",
                    retrying = !last,
                    %error,
                    "could not save the verification failure marker, so the next start may defer this stride again"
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

/// Count outstanding strides from admission through writer close, even if a
/// scan cannot start or finishes with failed strides.
#[derive(Debug)]
struct DeferredStrideGauge {
    gauge: metrics::Gauge,
    remaining: AtomicUsize,
}

impl DeferredStrideGauge {
    #[allow(
        clippy::cast_precision_loss,
        reason = "Stride counts are bounded by the 32-bit height space."
    )]
    fn count(strides: usize) -> f64 {
        strides as f64
    }

    fn new(strides: usize) -> Self {
        let gauge = metrics::gauge!(DEFERRED_STRIDES_METRIC);
        gauge.increment(Self::count(strides));
        Self {
            gauge,
            remaining: AtomicUsize::new(strides),
        }
    }

    fn verified_one(&self) {
        self.remaining.fetch_sub(1, Ordering::Relaxed);
        self.gauge.decrement(1.0);
    }
}

impl Drop for DeferredStrideGauge {
    fn drop(&mut self) {
        self.gauge.decrement(Self::count(*self.remaining.get_mut()));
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
    _unverified: Arc<DeferredStrideGauge>,
}

impl DeferredPayloadScanHandle {
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn finish(&mut self) {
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
