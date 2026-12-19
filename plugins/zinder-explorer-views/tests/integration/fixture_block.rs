//! Captured block fixtures and gates shared by the integration tests.

use zinder_explorer_views::ViewBackfillGate;
use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness};

pub(super) use zinder_testkit::construction_fixture::{
    fixture_orchard_source_block, fixture_sapling_source_block, fixture_source_block,
};

/// A backfill gate whose writer follows the tip and whose replay covers it.
pub(super) fn following_tip_gate() -> ViewBackfillGate {
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = ViewBackfillGate::new(readiness);
    gate.set_materialized_views_caught_up(true);
    gate
}
