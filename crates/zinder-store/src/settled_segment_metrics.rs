//! Metrics for opening settled segment readers, verifying their frames, and
//! the phases of a single-block read.

use std::time::{Duration, Instant};

use zinder_segment_format::{ShieldedFrameCheck, ShieldedFrameCheckTimer};

/// Histogram of the time to open and admit one settled segment reader.
const READER_OPEN_DURATION_METRIC: &str =
    "zinder_store_settled_segment_reader_open_duration_seconds";
/// Histogram of the time one shielded frame spent in one check.
const FRAME_CHECK_DURATION_METRIC: &str =
    "zinder_store_settled_segment_frame_check_duration_seconds";
/// Histogram of the time one single-block read spent in one phase.
const UNARY_READ_PHASE_DURATION_METRIC: &str =
    "zinder_store_settled_unary_read_phase_duration_seconds";

/// How a settled segment reader authenticates the bytes it reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SettledSegmentIntegrity {
    /// Linux `fs-verity` authenticates every page the kernel reads. A row's
    /// payload digest is checked in process only on the row's first read.
    KernelVerified,
    /// SHA-256 digests of the index pages, checked in process. Every read
    /// checks the payload digest.
    PortablePageDigests,
    /// Index pages admitted once and kept in memory, as `PostgreSQL` readers
    /// do. Every read checks the payload digest.
    ResidentPages,
}

impl SettledSegmentIntegrity {
    /// Value of the `integrity` label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::KernelVerified => "kernel",
            Self::PortablePageDigests => "portable",
            Self::ResidentPages => "resident",
        }
    }

    pub(crate) const fn from_kernel_verified(kernel_verified: bool) -> Self {
        if kernel_verified {
            Self::KernelVerified
        } else {
            Self::PortablePageDigests
        }
    }
}

/// Records how long a shielded segment index spends checking each frame, in
/// `zinder_store_settled_segment_frame_check_duration_seconds{check, integrity}`.
pub struct SettledShieldedFrameCheckMetrics {
    origin: Instant,
    payload_digest: metrics::Histogram,
    wire: metrics::Histogram,
}

impl SettledShieldedFrameCheckMetrics {
    /// Binds the histograms for a reader that authenticates with `integrity`.
    #[must_use]
    pub fn new(integrity: SettledSegmentIntegrity) -> Self {
        let integrity = integrity.as_str();
        Self {
            origin: Instant::now(),
            payload_digest: metrics::histogram!(
                FRAME_CHECK_DURATION_METRIC,
                "check" => "payload_digest",
                "integrity" => integrity
            ),
            wire: metrics::histogram!(
                FRAME_CHECK_DURATION_METRIC,
                "check" => "wire",
                "integrity" => integrity
            ),
        }
    }
}

impl ShieldedFrameCheckTimer for SettledShieldedFrameCheckMetrics {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn record(&self, check: ShieldedFrameCheck, elapsed: Duration) {
        match check {
            ShieldedFrameCheck::PayloadDigest => self.payload_digest.record(elapsed),
            ShieldedFrameCheck::Wire => self.wire.record(elapsed),
        }
    }
}

/// The histogram of opening and admitting readers of segment kind `kind`
/// that authenticate with `integrity`, bound once by its cache.
pub(crate) fn reader_open_histogram(
    kind: &'static str,
    integrity: SettledSegmentIntegrity,
) -> metrics::Histogram {
    metrics::histogram!(
        READER_OPEN_DURATION_METRIC,
        "kind" => kind,
        "integrity" => integrity.as_str()
    )
}

/// A phase of reading one block from settled segments, timed in
/// `zinder_store_settled_unary_read_phase_duration_seconds{phase}`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum UnaryReadPhase {
    /// Getting the shielded segment reader from the reader cache, opening it
    /// on a miss.
    ShieldedReader,
    /// Getting the supplement segment reader from the reader cache, opening
    /// it on a miss.
    SupplementReader,
    /// Reading, verifying, and decoding the block's shielded slab.
    ShieldedSlab,
    /// Reading the block's supplement chunk and splicing its transparent
    /// data into the block.
    SupplementChunk,
}

impl UnaryReadPhase {
    const ALL: [Self; 4] = [
        Self::ShieldedReader,
        Self::SupplementReader,
        Self::ShieldedSlab,
        Self::SupplementChunk,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::ShieldedReader => "shielded_reader",
            Self::SupplementReader => "supplement_reader",
            Self::ShieldedSlab => "shielded_slab",
            Self::SupplementChunk => "supplement_chunk",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::ShieldedReader => 0,
            Self::SupplementReader => 1,
            Self::ShieldedSlab => 2,
            Self::SupplementChunk => 3,
        }
    }
}

/// The single-block read phase histograms, bound once so a read records
/// each phase without a registry lookup.
#[derive(Clone)]
pub(crate) struct UnaryReadPhaseMetrics([metrics::Histogram; 4]);

impl UnaryReadPhaseMetrics {
    /// Binds one histogram per phase in the current recorder.
    pub(crate) fn new() -> Self {
        Self(UnaryReadPhase::ALL.map(
            |phase| metrics::histogram!(UNARY_READ_PHASE_DURATION_METRIC, "phase" => phase.label()),
        ))
    }

    /// Runs `phase_work` and records how long it took as `phase`.
    pub(crate) fn time<Output>(
        &self,
        phase: UnaryReadPhase,
        phase_work: impl FnOnce() -> Output,
    ) -> Output {
        let started_at = Instant::now();
        let output = phase_work();
        let elapsed = started_at.elapsed();
        self.0[phase.index()].record(elapsed);
        output
    }
}
