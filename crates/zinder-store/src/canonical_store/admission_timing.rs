//! Wall-time breakdown of one canonical store admission.

use std::time::{Duration, Instant};

use crate::StoreRole;

const PHASE_DURATION_METRIC: &str = "zinder_store_canonical_admission_phase_duration_seconds";

/// One step of canonical store admission, emitted as the `phase` label.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AdmissionPhase {
    /// Opening `RocksDB`: the writer's read-only admission probe and primary
    /// open, or a secondary's open and first catch-up.
    Open,
    /// Reading the control record, mempool lifecycle, construction manifest,
    /// and activation schedule.
    Control,
    /// Reading the settled segment index and admitting the segment files.
    SettledSegments,
    /// Validating the READY publication against the stored history.
    ReadyPublication,
}

impl AdmissionPhase {
    const ALL: [Self; 4] = [
        Self::Open,
        Self::Control,
        Self::SettledSegments,
        Self::ReadyPublication,
    ];

    const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Control => "control",
            Self::SettledSegments => "settled_segments",
            Self::ReadyPublication => "ready_publication",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

/// Charges the wall time of one admission to its phases.
///
/// Each [`Self::mark`] charges the time since the previous mark, so the
/// phases sum to the admission's total.
#[derive(Clone, Copy, Debug)]
pub(super) struct AdmissionPhaseTimer {
    last_mark: Instant,
    elapsed: [Duration; AdmissionPhase::ALL.len()],
}

impl AdmissionPhaseTimer {
    pub(super) fn start() -> Self {
        Self {
            last_mark: Instant::now(),
            elapsed: [Duration::ZERO; AdmissionPhase::ALL.len()],
        }
    }

    pub(super) fn mark(&mut self, phase: AdmissionPhase) {
        let now = Instant::now();
        self.elapsed[phase.index()] += now.saturating_duration_since(self.last_mark);
        self.last_mark = now;
    }

    fn phase_elapsed(&self, phase: AdmissionPhase) -> Duration {
        self.elapsed[phase.index()]
    }

    /// Records the breakdown of a completed admission for `role`.
    pub(super) fn record(&self, role: StoreRole, settled_segment_count: usize) {
        for phase in AdmissionPhase::ALL {
            metrics::histogram!(
                PHASE_DURATION_METRIC,
                "store_role" => role.as_str(),
                "phase" => phase.as_str()
            )
            .record(self.phase_elapsed(phase));
        }
        let millis = |elapsed: Duration| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        tracing::info!(
            target: "zinder::store",
            event = "canonical_store_admission_timed",
            store_role = role.as_str(),
            open_ms = millis(self.phase_elapsed(AdmissionPhase::Open)),
            control_ms = millis(self.phase_elapsed(AdmissionPhase::Control)),
            settled_segments_ms = millis(self.phase_elapsed(AdmissionPhase::SettledSegments)),
            ready_publication_ms = millis(self.phase_elapsed(AdmissionPhase::ReadyPublication)),
            total_ms = millis(self.elapsed.iter().sum()),
            settled_segment_count,
            "admitted the canonical store"
        );
    }
}
