//! A materialized-view cursor promotes nothing without proof of the
//! published position.
//!
//! A view transition wider than one replay batch publishes rows batch by
//! batch and advances the event cursor only with its last batch, and one
//! synthetic transition can span several events, so two generations can
//! publish positions their verified events do not order. A
//! materialized-view stage switches only when it reports a finished
//! transition itself, with or without a READY active generation. Beside a
//! READY active generation whose verified cursor is level with the
//! stage's, it then switches only on a comparison of published positions
//! or when the active generation reports a finished transition too. Past
//! an active cursor, a later event places it only beside a finished active
//! transition, and otherwise only an explicit published position does. A
//! stage partway through a transition never switches, an explicit
//! `FenceOrder::Behind` never lets any stage switch, and a lower verified
//! event always leaves it behind. A wallet applies each event in one
//! commit, so its cursor is its position, as before.

use super::*;

const VIEWS: StoreIdentity = StoreIdentity::MaterializedViews;
const WALLET: StoreIdentity = StoreIdentity::Wallet;
const FINISHED: TransitionProgress = TransitionProgress::Finished;
const UNFINISHED: TransitionProgress = TransitionProgress::Unfinished;

/// Verified evidence for a stage that applied through `applied`, beside a
/// READY active generation at verified event 9 with `active_progress` and
/// `fence_order`, the stage reporting `staged_progress`.
///
/// The stage covers the active generation's independently replayed
/// consumer history, so only transition progress and position decide here.
fn level(
    applied: u64,
    staged_progress: Option<TransitionProgress>,
    active_progress: Option<TransitionProgress>,
    fence_order: Option<FenceOrder>,
) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let mut active = ActiveCursor::new(CursorHistory::Verified, 9);
    if let Some(progress) = active_progress {
        active = active.with_transition_progress(progress);
    }
    if let Some(order) = fence_order {
        active = active.with_fence_order(order);
    }
    let evidence = SourceEvidence::new(
        CursorHistory::Verified,
        SourceBinding::Matches,
        applied,
        floor,
    )
    .with_active_cursor(active)
    .with_consumer_history(ConsumerHistory::Covered);
    Ok(staged_progress.map_or(evidence, |progress| {
        evidence.with_transition_progress(progress)
    }))
}

/// Every level-cursor case, with the standing a materialized-view stage
/// and a wallet stage get.
fn level_cases() -> TestResult<Vec<(&'static str, SourceEvidence, SourceStanding, SourceStanding)>>
{
    use SourceStanding::{BehindActive, Current, Unknown};
    Ok(vec![
        ("no proof", level(9, None, None, None)?, Unknown, Current),
        (
            "no stage progress beside a finished active generation",
            level(9, None, Some(FINISHED), None)?,
            Unknown,
            Current,
        ),
        (
            "only the stage finished",
            level(9, Some(FINISHED), None, None)?,
            Unknown,
            Current,
        ),
        (
            "only the active generation finished",
            level(9, None, Some(FINISHED), None)?,
            Unknown,
            Current,
        ),
        (
            "both finished",
            level(9, Some(FINISHED), Some(FINISHED), None)?,
            Current,
            Current,
        ),
        (
            "published at or ahead",
            level(9, Some(FINISHED), None, Some(FenceOrder::AtOrAhead))?,
            Current,
            Current,
        ),
        (
            "published at or ahead, without stage progress",
            level(9, None, None, Some(FenceOrder::AtOrAhead))?,
            Unknown,
            Current,
        ),
        (
            "active rows lead its cursor",
            level(9, Some(FINISHED), Some(UNFINISHED), None)?,
            BehindActive,
            Current,
        ),
        (
            "active rows lead, without stage proof",
            level(9, None, Some(UNFINISHED), None)?,
            BehindActive,
            Current,
        ),
    ])
}

/// The cases an explicit order, a partial stage, or strictly ordered
/// events decide, with the standing a materialized-view stage and a wallet
/// stage get.
fn ordered_cases() -> TestResult<Vec<(&'static str, SourceEvidence, SourceStanding, SourceStanding)>>
{
    use SourceStanding::{BehindActive, TransitionUnfinished};
    Ok(vec![
        (
            "explicitly behind",
            level(9, None, None, Some(FenceOrder::Behind))?,
            BehindActive,
            BehindActive,
        ),
        (
            "explicitly behind despite finished transitions",
            level(9, Some(FINISHED), Some(FINISHED), Some(FenceOrder::Behind))?,
            BehindActive,
            BehindActive,
        ),
        (
            "explicitly behind with a later event",
            level(12, Some(FINISHED), Some(FINISHED), Some(FenceOrder::Behind))?,
            BehindActive,
            BehindActive,
        ),
        (
            "stage partway through a transition",
            level(9, Some(UNFINISHED), Some(FINISHED), None)?,
            TransitionUnfinished,
            TransitionUnfinished,
        ),
        (
            "stage partway through, published ahead",
            level(12, Some(UNFINISHED), None, Some(FenceOrder::AtOrAhead))?,
            TransitionUnfinished,
            TransitionUnfinished,
        ),
        // A lower verified event is behind whatever else is known.
        (
            "an earlier event",
            level(8, Some(FINISHED), Some(FINISHED), None)?,
            BehindActive,
            BehindActive,
        ),
        (
            "an earlier event without proof",
            level(8, None, Some(UNFINISHED), Some(FenceOrder::AtOrAhead))?,
            BehindActive,
            BehindActive,
        ),
    ])
}

/// Every case of a stage whose verified event is past the active one, with
/// the standing a materialized-view stage and a wallet stage get.
///
/// One synthetic view transition can span several events, so the active
/// generation's rows can lead its cursor past the stage's later event. A
/// later event places a view stage only beside a finished active
/// transition, and otherwise only an explicit published position does.
fn later_cases() -> TestResult<Vec<(&'static str, SourceEvidence, SourceStanding, SourceStanding)>>
{
    use SourceStanding::{Current, Unknown};
    Ok(vec![
        (
            "a later event without proof",
            level(12, None, None, None)?,
            Unknown,
            Current,
        ),
        (
            "a later finished stage beside unreported active progress",
            level(12, Some(FINISHED), None, None)?,
            Unknown,
            Current,
        ),
        (
            "a later finished stage beside an unfinished active transition",
            level(12, Some(FINISHED), Some(UNFINISHED), None)?,
            Unknown,
            Current,
        ),
        (
            "a later stage without progress beside a finished active generation",
            level(12, None, Some(FINISHED), None)?,
            Unknown,
            Current,
        ),
        (
            "a later finished pair",
            level(12, Some(FINISHED), Some(FINISHED), None)?,
            Current,
            Current,
        ),
        (
            "a later finished stage published ahead of an unfinished one",
            level(
                12,
                Some(FINISHED),
                Some(UNFINISHED),
                Some(FenceOrder::AtOrAhead),
            )?,
            Current,
            Current,
        ),
        (
            "a later stage published ahead, without stage progress",
            level(12, None, Some(UNFINISHED), Some(FenceOrder::AtOrAhead))?,
            Unknown,
            Current,
        ),
    ])
}

#[test]
fn a_level_view_cursor_needs_a_published_position_or_finished_transitions() -> TestResult {
    for (label, found, views, wallet) in level_cases()?
        .into_iter()
        .chain(ordered_cases()?)
        .chain(later_cases()?)
    {
        assert_eq!(found.standing(VIEWS, true), views, "views: {label}");
        assert_eq!(found.standing(WALLET, true), wallet, "wallet: {label}");
    }
    Ok(())
}

/// An active fence that left the source's branch places a level view stage
/// only against the source's tip, as it does a stage from another history.
#[test]
fn a_level_view_cursor_beside_an_abandoned_fence_follows_the_tip() -> TestResult {
    let off_branch = level(9, Some(FINISHED), None, Some(FenceOrder::ActiveOffBranch))?;
    for (tip, standing) in [
        (Some(9), SourceStanding::Current),
        (Some(10), SourceStanding::BehindSource),
        (Some(8), SourceStanding::Unknown),
        (None, SourceStanding::Unknown),
    ] {
        let found = tip.map_or(off_branch, |tip| off_branch.with_source_tip_event(tip));
        assert_eq!(found.standing(VIEWS, true), standing, "tip {tip:?}");
    }
    // The tip places only a stage that reports its own finished transition.
    let unreported = level(9, None, None, Some(FenceOrder::ActiveOffBranch))?;
    assert_eq!(
        unreported.with_source_tip_event(9).standing(VIEWS, true),
        SourceStanding::Unknown
    );
    Ok(())
}

/// Past an active generation whose transition may still be running, an
/// abandoned active fence places the view stage only against the source's
/// tip, never by its later event alone.
#[test]
fn a_later_view_cursor_beside_an_abandoned_running_transition_follows_the_tip() -> TestResult {
    for active_progress in [None, Some(UNFINISHED)] {
        let off_branch = level(
            12,
            Some(FINISHED),
            active_progress,
            Some(FenceOrder::ActiveOffBranch),
        )?;
        for (tip, standing) in [
            (Some(12), SourceStanding::Current),
            (Some(13), SourceStanding::BehindSource),
            (Some(11), SourceStanding::Unknown),
            (None, SourceStanding::Unknown),
        ] {
            let found = tip.map_or(off_branch, |tip| off_branch.with_source_tip_event(tip));
            assert_eq!(
                found.standing(VIEWS, true),
                standing,
                "active {active_progress:?} tip {tip:?}"
            );
            assert_eq!(
                found.standing(WALLET, true),
                SourceStanding::Current,
                "wallet: active {active_progress:?} tip {tip:?}"
            );
        }
    }
    Ok(())
}

/// A view stage needs its finished transition even beside no READY active
/// generation.
///
/// There is no served position to fall behind, but a materialized-view
/// stage still switches only once it reports its own finished transition.
/// A wallet stage switches as before.
#[test]
fn a_view_stage_beside_no_ready_active_generation_needs_its_finished_transition() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let unserved = SourceEvidence::new(CursorHistory::Verified, SourceBinding::Matches, 9, floor);
    for (found, views) in [
        (unserved, SourceStanding::Unknown),
        (
            unserved.with_transition_progress(UNFINISHED),
            SourceStanding::TransitionUnfinished,
        ),
        (
            unserved.with_transition_progress(FINISHED),
            SourceStanding::Current,
        ),
    ] {
        assert_eq!(found.standing(VIEWS, false), views, "{found:?}");
    }
    assert_eq!(unserved.standing(WALLET, false), SourceStanding::Current);

    // A READY view stage beside an unfinished active generation is
    // validated, not promoted, until it reports its finished transition.
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let pair = StoreObservation::new(StoreContents::Header(active))
        .with_rebuild(RebuildState::Unfinished)
        .with_staged_generation(GenerationObservation::new(StoreContents::Header(staged)));
    for (found, work) in [
        (unserved, SchemaWork::CheckStagedSource(staged)),
        (
            unserved.with_transition_progress(UNFINISHED),
            SchemaWork::CatchUpDerived(staged),
        ),
        (
            unserved.with_transition_progress(FINISHED),
            SchemaWork::PromoteDerived(staged),
        ),
    ] {
        assert_eq!(
            context
                .assess(pair.with_staged_source_evidence(found))
                .disposition(AdmissionRole::Writer),
            Disposition::Perform(work),
            "{found:?}"
        );
    }
    Ok(())
}

/// The stage's own verdicts outrank an unfinished transition, and an
/// unfinished stage switches no more beside an active generation that is
/// not READY than beside one that is.
#[test]
fn a_partial_stage_never_switches_and_ranks_below_its_own_verdicts() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let partial = |binding, applied, oldest: u64| -> TestResult<SourceEvidence> {
        Ok(SourceEvidence::new(
            CursorHistory::Verified,
            binding,
            applied,
            NonZeroU64::new(oldest).ok_or("a source retains a nonzero floor")?,
        )
        .with_transition_progress(UNFINISHED))
    };
    for (found, standing) in [
        (
            partial(SourceBinding::ReplayStopped, 9, 1)?,
            SourceStanding::ReplayStopped,
        ),
        (
            partial(SourceBinding::FenceReorganized, 9, 1)?,
            SourceStanding::FenceReorganized,
        ),
        (
            partial(SourceBinding::Matches, 8, 10)?,
            SourceStanding::CursorExpired,
        ),
        (
            SourceEvidence::new(
                CursorHistory::LineageDiffers,
                SourceBinding::Matches,
                9,
                floor,
            )
            .with_transition_progress(UNFINISHED),
            SourceStanding::LineageDiffers,
        ),
        (
            partial(SourceBinding::Matches, 9, 1)?,
            SourceStanding::TransitionUnfinished,
        ),
    ] {
        for active_ready in [true, false] {
            assert_eq!(
                found.standing(VIEWS, active_ready),
                standing,
                "{found:?} ready {active_ready}"
            );
        }
    }
    assert!(!SourceStanding::TransitionUnfinished.requires_fresh_generation());
    Ok(())
}

/// A READY view stage at a level cursor switches only on proof.
///
/// A READY `RocksDB` view stage level with the READY active generation is
/// validated without proof, promoted with it, and caught up while either
/// generation's rows lead its cursor or the engine reports it behind.
#[test]
fn a_ready_view_stage_at_a_level_cursor_switches_only_on_proof() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let pair = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(GenerationObservation::new(StoreContents::Header(staged)));
    for (found, work, standing) in [
        (
            level(9, None, None, None)?,
            SchemaWork::CheckStagedSource(staged),
            "unknown",
        ),
        (
            level(9, Some(FINISHED), Some(FINISHED), None)?,
            SchemaWork::PromoteDerived(staged),
            "current",
        ),
        (
            level(9, Some(FINISHED), Some(UNFINISHED), None)?,
            SchemaWork::CatchUpDerived(staged),
            "behind_active",
        ),
        (
            level(9, Some(FINISHED), Some(FINISHED), Some(FenceOrder::Behind))?,
            SchemaWork::CatchUpDerived(staged),
            "behind_active",
        ),
        (
            level(9, Some(UNFINISHED), Some(FINISHED), None)?,
            SchemaWork::CatchUpDerived(staged),
            "transition_unfinished",
        ),
        (
            level(12, Some(FINISHED), Some(UNFINISHED), None)?,
            SchemaWork::CheckStagedSource(staged),
            "unknown",
        ),
        (
            level(12, Some(FINISHED), Some(FINISHED), None)?,
            SchemaWork::PromoteDerived(staged),
            "current",
        ),
    ] {
        let assessment = context.assess(pair.with_staged_source_evidence(found));
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(work),
            "{found:?}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{found:?}"
        );
        let document = json(&assessment)?;
        assert!(
            document.contains(&format!(r#""staged_standing":"{standing}","#)),
            "{document}"
        );
    }
    Ok(())
}

/// The status document reports transition progress only where it was read.
///
/// It omits the field where the engine read none, so documents without it
/// keep their shape. A wallet stage at the same level cursor is promoted
/// without proof.
#[test]
fn transition_progress_is_reported_only_where_read() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let staged = header(VIEWS, 2, 2)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 2, 2)?;
    let pair = StoreObservation::new(StoreContents::Header(active))
        .with_staged_generation(GenerationObservation::new(StoreContents::Header(staged)));
    let reported = json(&context.assess(pair.with_staged_source_evidence(level(
        9,
        Some(UNFINISHED),
        Some(FINISHED),
        None,
    )?)))?;
    assert!(
        reported.contains(concat!(
            r#""fence_order":null,"transition":"finished"},"transition":"unfinished","#,
            r#""consumer_history":"covered"}"#
        )),
        "{reported}"
    );
    let unproven =
        json(&context.assess(pair.with_staged_source_evidence(level(9, None, None, None)?)))?;
    assert!(
        unproven.contains(
            r#""active_cursor":{"history":"verified","applied_event":9,"fence_order":null},"consumer_history":"covered"},"#
        ) && !unproven.contains(r#""transition""#),
        "{unproven}"
    );

    let wallet_active = header(WALLET, 1, 1)?;
    let wallet_staged = header(WALLET, 2, 2)?;
    let wallet = derived_context(StoreEngine::RocksDb, WALLET, 2, 2)?;
    let wallet_pair = StoreObservation::new(StoreContents::Header(wallet_active))
        .with_staged_generation(GenerationObservation::new(StoreContents::Header(
            wallet_staged,
        )))
        .with_staged_source_evidence(level(9, None, None, None)?);
    assert_eq!(
        wallet
            .assess(wallet_pair)
            .disposition(AdmissionRole::Writer),
        Disposition::Perform(SchemaWork::PromoteDerived(wallet_staged))
    );
    Ok(())
}

/// The replacement of a READY view generation a trigger retires is held
/// to the same proof: at a level cursor it is promoted only on a finished
/// pair, while readers keep serving the active generation.
#[test]
fn a_level_view_replacement_switches_only_on_proof() -> TestResult {
    let active = header(VIEWS, 1, 1)?;
    let context = derived_context(StoreEngine::RocksDb, VIEWS, 1, 1)?;
    let replacing = StoreObservation::new(StoreContents::Header(active))
        .with_rebuild_trigger(RebuildTrigger::ReplayContractChanged)
        .with_staged_generation(GenerationObservation::new(StoreContents::Header(active)));
    for (found, work) in [
        (
            level(9, None, None, None)?,
            SchemaWork::CheckStagedSource(active),
        ),
        (
            level(9, Some(FINISHED), Some(UNFINISHED), None)?,
            SchemaWork::CatchUpDerived(active),
        ),
        (
            level(9, Some(FINISHED), Some(FINISHED), None)?,
            SchemaWork::PromoteDerived(active),
        ),
    ] {
        let assessment = context.assess(replacing.with_staged_source_evidence(found));
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(work),
            "{found:?}"
        );
        assert!(
            matches!(
                assessment.disposition(AdmissionRole::Reader),
                Disposition::Open(admitted) if admitted.store() == active
            ),
            "{found:?}"
        );
    }
    Ok(())
}
