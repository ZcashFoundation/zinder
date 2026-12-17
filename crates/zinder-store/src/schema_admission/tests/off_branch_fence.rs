//! A replacement passes an active generation whose fence the source
//! abandoned only on explicit proof that it reached the source's tip.
//!
//! The active generation applied block 105 of fork A. The canonical store
//! was then restored from block 100 and extended on fork B through block
//! 104, so the active cursor no longer resumes the serving history and its
//! fence is on no branch the source can order. A replacement built on fork
//! B is shorter than the abandoned fence, yet current once it applied the
//! event that committed the source's tip. Without that proof its position
//! stays unknown, a demonstrated lag catches up, and divergence alone never
//! promotes a stage. Event numbers are compared only inside one history.

use super::*;

/// The event that committed block 104B, the serving source's tip.
const SOURCE_TIP: u64 = 104;

/// Source evidence for a stage verified in the serving history at
/// `applied`, beside a READY active generation at event 105 of a history
/// with `active_history`, whose fence left the source's branch.
fn abandoned_fence(
    active_history: CursorHistory,
    applied: u64,
    tip: Option<u64>,
) -> TestResult<SourceEvidence> {
    let floor = NonZeroU64::new(1).ok_or("a source retains a nonzero floor")?;
    let evidence = SourceEvidence::new(
        CursorHistory::Verified,
        SourceBinding::Matches,
        applied,
        floor,
    )
    .with_active_cursor(
        ActiveCursor::new(active_history, 105).with_fence_order(FenceOrder::ActiveOffBranch),
    );
    Ok(tip.map_or(evidence, |tip| evidence.with_source_tip_event(tip)))
}

/// Active cursor verdicts that make its event numbers incomparable.
const REPLACED_HISTORIES: [CursorHistory; 3] = [
    CursorHistory::LineageDiffers,
    CursorHistory::EventDiffers,
    CursorHistory::Unrecorded,
];

/// The same-schema replacement a READY `RocksDB` writer finds after a
/// restart: the active generation retired by the trigger its cursor
/// verdict requires, and a READY stage at its header beside it.
fn restarted_replacement(
    active: StoreHeader,
    active_history: CursorHistory,
    found: SourceEvidence,
) -> TestResult<StoreObservation> {
    let trigger = RebuildTrigger::for_cursor_history(active_history)
        .ok_or("an unverified active cursor retires its generation")?;
    Ok(StoreObservation::new(StoreContents::Header(active))
        .with_rebuild_trigger(trigger)
        .with_staged_generation(ready(active))
        .with_staged_source_evidence(found))
}

/// After a restart, a READY replacement at the source's tip is promoted
/// although it is shorter than the abandoned active fence, and readers keep
/// serving the active generation until the switch.
#[test]
fn a_short_replacement_at_the_source_tip_is_promoted_after_restart() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
        for history in REPLACED_HISTORIES {
            let label = format!("{identity:?} {history:?}");
            let found = transferred_by(
                identity,
                abandoned_fence(history, SOURCE_TIP, Some(SOURCE_TIP))?,
            );
            assert_eq!(
                found.standing(identity, true),
                SourceStanding::Current,
                "{label}"
            );
            let assessment = context.assess(restarted_replacement(active, history, found)?);
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::PromoteDerived(active)),
                "{label}"
            );
            assert!(
                matches!(
                    assessment.disposition(AdmissionRole::Reader),
                    Disposition::Open(admitted) if admitted.store() == active
                ),
                "{label}: readers keep serving the active generation"
            );
        }
    }
    Ok(())
}

/// Without a fence order, with an off-branch fence but no tip, or with a
/// tip read before the stage advanced, the stage's position is unknown and
/// the writer validates again instead of promoting.
#[test]
fn an_abandoned_fence_without_tip_proof_stays_unknown() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("nonzero")?;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
        for history in REPLACED_HISTORIES {
            let unordered = SourceEvidence::new(
                CursorHistory::Verified,
                SourceBinding::Matches,
                SOURCE_TIP,
                floor,
            )
            .with_active_cursor(ActiveCursor::new(history, 105))
            .with_source_tip_event(SOURCE_TIP);
            let cases = [
                (unordered, "a tip without an off-branch fence order"),
                (abandoned_fence(history, SOURCE_TIP, None)?, "no tip"),
                (
                    abandoned_fence(history, SOURCE_TIP, Some(SOURCE_TIP - 1))?,
                    "a stale tip below the stage",
                ),
            ];
            for (found, case) in cases {
                let label = format!("{identity:?} {history:?} {case}");
                assert_eq!(
                    found.standing(StoreIdentity::Wallet, true),
                    SourceStanding::Unknown,
                    "{label}"
                );
                assert_eq!(
                    context
                        .assess(restarted_replacement(active, history, found)?)
                        .disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::CheckStagedSource(active)),
                    "{label}"
                );
            }
            // Proof reported before the stage it describes is discarded.
            let current = abandoned_fence(history, SOURCE_TIP, Some(SOURCE_TIP))?;
            let trigger = RebuildTrigger::for_cursor_history(history).ok_or("trigger")?;
            let early = StoreObservation::new(StoreContents::Header(active))
                .with_rebuild_trigger(trigger)
                .with_staged_source_evidence(current)
                .with_staged_generation(ready(active));
            assert_eq!(
                context.assess(early).disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::CheckStagedSource(active)),
                "{identity:?} {history:?} early proof"
            );
        }
    }
    Ok(())
}

/// A stage behind the source's tip catches up before it switches. On
/// either engine an unfinished one keeps building, and nothing promotes it.
#[test]
fn a_replacement_lagging_the_source_tip_catches_up() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        for history in REPLACED_HISTORIES {
            let lagging = abandoned_fence(history, SOURCE_TIP - 2, Some(SOURCE_TIP))?;
            assert_eq!(
                lagging.standing(StoreIdentity::Wallet, true),
                SourceStanding::BehindSource
            );
            assert_eq!(
                ReplacementRequest::for_staged_source(active, SourceStanding::BehindSource),
                None
            );
            let rocksdb = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
            let assessment = rocksdb.assess(restarted_replacement(active, history, lagging)?);
            assert_eq!(
                assessment.disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::CatchUpDerived(active)),
                "{identity:?} {history:?}"
            );
            let document = json(&assessment)?;
            assert!(
                document.contains(r#""staged_standing":"behind_source","#)
                    && document.contains(r#""work":"catch_up_derived","#),
                "{document}"
            );
            let trigger = RebuildTrigger::for_cursor_history(history).ok_or("trigger")?;
            for engine in ENGINES {
                let context = derived_context(engine, identity, 1, 1)?;
                let building = StoreObservation::new(StoreContents::Header(active))
                    .with_rebuild_trigger(trigger)
                    .with_staged_generation(unfinished(active))
                    .with_staged_source_evidence(lagging);
                assert_eq!(
                    context.assess(building).disposition(AdmissionRole::Writer),
                    Disposition::Perform(SchemaWork::RebuildDerived(active)),
                    "{engine:?} {identity:?} {history:?}"
                );
            }
        }
    }
    Ok(())
}

/// An ordinary append after the source checks makes a promotable stage
/// stale, so the source fence covers appends as well as reorgs.
///
/// The checks read the source's tip at block 104B, event 104, and the
/// stage applied it: the writer may promote. With no reorg, no pruning, and
/// no contract or history change, the canonical writer then appends block
/// 105B at event 105. Revalidated, the same stage is `behind_source` and
/// catches up instead, so a switch that let the append commit between its
/// checks and its commit would serve a position the source had already
/// passed. Once the stage applies event 105 it is current again.
#[test]
fn an_ordinary_append_after_the_checks_holds_the_switch() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
        for history in REPLACED_HISTORIES {
            let label = format!("{identity:?} {history:?}");
            let switch_on = |applied: u64, tip: u64| -> TestResult<Disposition> {
                let found = transferred_by(identity, abandoned_fence(history, applied, Some(tip))?);
                Ok(context
                    .assess(restarted_replacement(active, history, found)?)
                    .disposition(AdmissionRole::Writer))
            };
            assert_eq!(
                switch_on(SOURCE_TIP, SOURCE_TIP)?,
                Disposition::Perform(SchemaWork::PromoteDerived(active)),
                "{label}: at the checked tip"
            );
            assert_eq!(
                transferred_by(
                    identity,
                    abandoned_fence(history, SOURCE_TIP, Some(SOURCE_TIP + 1))?
                )
                .standing(identity, true),
                SourceStanding::BehindSource,
                "{label}: after the append"
            );
            assert_eq!(
                switch_on(SOURCE_TIP, SOURCE_TIP + 1)?,
                Disposition::Perform(SchemaWork::CatchUpDerived(active)),
                "{label}: after the append"
            );
            assert_eq!(
                switch_on(SOURCE_TIP + 1, SOURCE_TIP + 1)?,
                Disposition::Perform(SchemaWork::PromoteDerived(active)),
                "{label}: caught up to the appended tip"
            );
        }
    }
    Ok(())
}

/// Divergence never promotes a stage that is not itself current.
///
/// A stage cursor from another history, one whose fence also left the
/// branch, or one whose next event the source no longer retains is
/// replaced, even at the source's tip.
#[test]
fn divergence_never_promotes_a_stage_from_another_history_or_past_retention() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("nonzero")?;
    let gone = NonZeroU64::new(SOURCE_TIP + 2).ok_or("nonzero")?;
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
        let off_branch = ActiveCursor::new(CursorHistory::EventDiffers, 105)
            .with_fence_order(FenceOrder::ActiveOffBranch);
        let at_tip = |history, binding, oldest| {
            SourceEvidence::new(history, binding, SOURCE_TIP, oldest)
                .with_active_cursor(off_branch)
                .with_source_tip_event(SOURCE_TIP)
        };
        let cases = [
            (
                at_tip(CursorHistory::LineageDiffers, SourceBinding::Matches, floor),
                SourceStanding::LineageDiffers,
            ),
            (
                at_tip(CursorHistory::EventDiffers, SourceBinding::Matches, floor),
                SourceStanding::CursorEventDiffers,
            ),
            (
                at_tip(CursorHistory::Unrecorded, SourceBinding::Matches, floor),
                SourceStanding::CursorUnrecorded,
            ),
            (
                at_tip(CursorHistory::Verified, SourceBinding::FenceDiverged, floor),
                SourceStanding::FenceDiverged,
            ),
            (
                at_tip(CursorHistory::Verified, SourceBinding::Matches, gone),
                SourceStanding::CursorExpired,
            ),
        ];
        for (found, standing) in cases {
            let label = format!("{identity:?} {standing:?}");
            assert_eq!(
                found.standing(StoreIdentity::Wallet, true),
                standing,
                "{label}"
            );
            assert_eq!(
                context
                    .assess(restarted_replacement(
                        active,
                        CursorHistory::EventDiffers,
                        found
                    )?)
                    .disposition(AdmissionRole::Writer),
                Disposition::Perform(SchemaWork::ReplaceDerived(active)),
                "{label}"
            );
        }
    }
    Ok(())
}

/// An active cursor verified in the serving history keeps comparing event
/// numbers.
///
/// An off-branch fence order and a source tip never override them. In that
/// shared history an irrecoverably diverged fence needs no tip proof,
/// because the source numbered every later event above it.
#[test]
fn a_verified_active_cursor_keeps_comparing_event_numbers() -> TestResult {
    let floor = NonZeroU64::new(1).ok_or("nonzero")?;
    let shared = ActiveCursor::new(CursorHistory::Verified, 105);
    let stage = |applied: u64, active: ActiveCursor| {
        SourceEvidence::new(
            CursorHistory::Verified,
            SourceBinding::Matches,
            applied,
            floor,
        )
        .with_active_cursor(active)
        .with_source_tip_event(applied)
    };
    assert_eq!(
        stage(
            SOURCE_TIP,
            shared.with_fence_order(FenceOrder::ActiveOffBranch)
        )
        .standing(StoreIdentity::Wallet, true),
        SourceStanding::BehindActive,
        "an off-branch order never overrides shared event numbers"
    );
    // Block 105A committed at event 105, the reorg to fork B at events 106
    // through 110, and the source no longer retains the transitions back.
    let past_fork = stage(110, shared);
    assert_eq!(
        past_fork.standing(StoreIdentity::Wallet, true),
        SourceStanding::Current
    );
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
        // A view engine reports both generations' finished transitions, so
        // the later event places the view stage as it does a wallet stage.
        let found = match identity {
            StoreIdentity::MaterializedViews => reported_by(
                identity,
                stage(
                    110,
                    shared.with_transition_progress(TransitionProgress::Finished),
                ),
            ),
            StoreIdentity::Wallet | StoreIdentity::Canonical => past_fork,
        };
        let observation = StoreObservation::new(StoreContents::Header(active))
            .with_rebuild_trigger(RebuildTrigger::FenceDiverged)
            .with_staged_generation(ready(active))
            .with_staged_source_evidence(found);
        assert_eq!(
            context
                .assess(observation)
                .disposition(AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::PromoteDerived(active)),
            "{identity:?}"
        );
    }
    Ok(())
}

/// A READY same-schema stage whose next event expired is replaced at the
/// active header, floor included, never at the binary's own floor.
#[test]
fn a_ready_same_schema_expired_stage_keeps_the_active_floor() -> TestResult {
    let expired = evidence(SourceBinding::Matches, 8, 10, Some(9))?;
    for identity in DERIVED {
        let active = header(identity, 2, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 2, 2)?;
        let observation = StoreObservation::new(StoreContents::Header(active))
            .with_rebuild_trigger(RebuildTrigger::SourceCursorExpired)
            .with_staged_generation(ready(active))
            .with_staged_source_evidence(expired);
        let assessment = context.assess(observation);
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Perform(SchemaWork::ReplaceDerived(active)),
            "{identity:?}"
        );
        assert!(
            json(&assessment)?.contains(r#""target":{"schema":2,"compat_floor":1},"#),
            "{identity:?}"
        );
    }
    Ok(())
}

/// The status document reports the off-branch verdict and the source tip
/// inside the staged evidence, and keeps its 25 top-level keys.
#[test]
fn the_status_document_reports_the_tip_proof_inside_the_evidence() -> TestResult {
    for identity in DERIVED {
        let active = header(identity, 1, 1)?;
        let context = derived_context(StoreEngine::RocksDb, identity, 1, 1)?;
        let found = transferred_by(
            identity,
            abandoned_fence(CursorHistory::EventDiffers, SOURCE_TIP, Some(SOURCE_TIP))?,
        );
        // A view engine also reports the stage's finished transition and
        // its consumer-history proof, a verified transfer across histories.
        let progress = match identity {
            StoreIdentity::MaterializedViews => {
                r#","transition":"finished","consumer_history":"transferred""#
            }
            StoreIdentity::Wallet | StoreIdentity::Canonical => "",
        };
        let assessment = context.assess(restarted_replacement(
            active,
            CursorHistory::EventDiffers,
            found,
        )?);
        let document = json(&assessment)?;
        assert!(
            document.contains(&format!(
                concat!(
                    r#""staged_source":{{"history":"verified","binding":"matches","#,
                    r#""applied_event":104,"oldest_retained_event":1,"source_tip_event":104,"#,
                    r#""active_cursor":{{"history":"event_differs","applied_event":105,"#,
                    r#""fence_order":"active_off_branch"}}{}}},"staged_standing":"current","#
                ),
                progress
            )),
            "{identity:?}: {document}"
        );
        let keys = serde_json::to_value(&assessment)
            .map_err(|error| error.to_string())?
            .as_object()
            .map(serde_json::Map::len);
        assert_eq!(keys, Some(25), "{identity:?}: {document}");
    }
    Ok(())
}
