#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{
    collections::BTreeMap, error::Error, num::NonZeroU32, path::Path, sync::Arc, time::Duration,
};

use parking_lot::RwLock;
use prost::Message as _;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use zinder_core::wire::decode_height_key_ascending;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CommitmentTreeAccumulator,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, Network, NetworkUpgradeActivations,
    UnixTimestampMillis,
};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalFollowConfig, CanonicalFollower, follow_canonical_tip,
    load_fresh_canonical,
};
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{
    BLOCK_SUMMARY_COLUMN_FAMILY, BLOCK_SUMMARY_CONSUMER_NAME, BlockKeyedConsumer,
    BlockSummaryConsumer, ChainEventBlockJoin, ChainEventDispatchConsumers,
    ChainEventDispatchInputs, ChainEventWriteProgress, MaterializedViewConsumer,
    MaterializedViewConsumerName, MaterializedViewDispatch, MaterializedViewReplayStop,
    MaterializedViewStore, MaterializedViewStoreOptions, MaterializedViewStoreTable,
    MaterializedViewTransitionPhase, MaterializedViewTransitionProgress,
    MaterializedViewTransitionTarget, RECENT_TRANSACTIONS_CONSUMER_NAME,
    REORG_INCIDENTS_CONSUMER_NAME, TRANSPARENT_ADDRESS_RANKING_COLUMN_FAMILIES,
    TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME, TRANSPARENT_ADDRESS_RANKING_MAX_PAGE_SIZE,
    TransparentAddressRankingConsumer, TransparentAddressRankingCoverage,
    TransparentAddressRankingMetadata, TransparentAddressRankingPage,
    bundled_materialized_view_consumer_definitions, decode_stored_record,
};
use zinder_materializer::{
    CanonicalBlockContextReader, MaterializedViewReplayConfig, MaterializedViewTailer,
    MaterializerError, ReplayPrevoutCaches, TransparentAddressRankingBuildStep, VolumeSpaceGuard,
    spawn_materialized_view_tailer_task,
};
use zinder_proto::v1::wallet::{MaterializedViewHealth, MaterializedViewStatus};
use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness};
use zinder_source::SourceBlock;
use zinder_store::{
    CanonicalBaselinePublication, CanonicalEventHistoryRequest, CanonicalReorgPolicy,
    CanonicalStoreBuildPlan, ChainEpochCommitted, ChainEvent, ChainRangeReverted,
    RocksDbCanonicalBuilder, RocksDbCanonicalSecondary, RocksDbCanonicalStore,
    RocksDbResourceBudget,
};
use zinder_testkit::{
    LogCapture, MockNodeSource, recompute_block_merkle_root, sample_regtest_upgrade_activations,
};

use super::fixture_block::fixture_source_block;

const SERIALIZED_HEADER_PARENT_OFFSET: usize = 4;
const SERIALIZED_HEADER_PARENT_END: usize = SERIALIZED_HEADER_PARENT_OFFSET + 32;
const SERIALIZED_HEADER_TIME_OFFSET: usize = 100;
const COINBASE_HEIGHT_OPCODE_OFFSET: usize = 1_534;
const BASELINE_TIP_HEIGHT: u32 = 2;
const CHAIN_TIP_HEIGHT: u32 = 4;
const REPLACEMENT_TIP_HEIGHT: u32 = 5;
const REORG_WINDOW_BLOCKS: u32 = 2;
const UNCURSORED_HEAD_REPLACED_EVENT: &str = "materialized_view_replay_uncursored_head_replaced";
const CURSOR_EXPIRED_EVENT: &str = "materialized_view_replay_cursor_expired";
const TRANSITION_RESUMED_EVENT: &str = "materialized_view_transition_resumed";
const TRANSITION_CONTINUED_EVENT: &str = "materialized_view_transition_continued";
const EVENT_BRANCH_REPLACED_EVENT: &str = "materialized_view_replay_event_branch_replaced";
const RANKING_ACTIVATED_EVENT: &str = "transparent_address_ranking_activated";
const RANKING_JOINED_REPLAY_EVENT: &str = "transparent_address_ranking_joined_replay";

#[tokio::test]
async fn a_fresh_view_store_rebuilds_the_rows_event_replay_would_have_written()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (_incremental_directory, incremental) = view_store()?;
    harness.tailer(&incremental).catch_up()?;
    assert_eq!(
        block_summary_hashes(&incremental, BASELINE_TIP_HEIGHT)?,
        harness.canonical_hashes(BASELINE_TIP_HEIGHT)
    );

    harness.follow_to_tip().await?;
    harness.tailer(&incremental).catch_up()?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;

    assert_eq!(
        block_summary_hashes(&incremental, CHAIN_TIP_HEIGHT)?,
        harness.canonical_hashes(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        block_summary_hashes(&rebuilt, CHAIN_TIP_HEIGHT)?,
        block_summary_hashes(&incremental, CHAIN_TIP_HEIGHT)?
    );
    assert_eq!(
        chain_event_cursors(&rebuilt)?,
        chain_event_cursors(&incremental)?
    );
    Ok(())
}

#[tokio::test]
async fn a_reorg_transition_reverts_and_reapplies_the_replaced_height() -> Result<(), Box<dyn Error>>
{
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    let replaced = harness.canonical_hashes(CHAIN_TIP_HEIGHT);

    harness.replace_tip().await?;
    harness.tailer(&view).catch_up()?;

    let reapplied = harness.canonical_hashes(REPLACEMENT_TIP_HEIGHT);
    assert_ne!(replaced, harness.canonical_hashes(CHAIN_TIP_HEIGHT));
    assert_eq!(
        block_summary_hashes(&view, REPLACEMENT_TIP_HEIGHT)?,
        reapplied
    );
    assert!(
        view.get_chain_event_cursor(REORG_INCIDENTS_CONSUMER_NAME)?
            .is_some(),
        "the reorg incident log must advance through the replacement transition"
    );
    Ok(())
}

#[tokio::test]
async fn a_reorg_interrupted_after_its_first_page_resumes_without_reverting_again()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.replace_tip().await?;

    let interrupted_at = harness.write_first_page_of_next_transition(&view, |_| {})?;
    let recorded = view
        .chain_event_transition()?
        .ok_or("an interrupted transition must record its progress")?;
    assert_eq!(recorded.phase, MaterializedViewTransitionPhase::Apply);
    assert_eq!(recorded.surviving_tip.height, interrupted_at);
    assert_eq!(recorded.next_height, interrupted_at.next().ok_or("height")?);
    assert!(
        recorded.dirty_from_height <= interrupted_at,
        "the first page commits the revert, so the dirty range starts at or below it"
    );
    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert!(
        capture.any(|event| event.field("event") == Some(TRANSITION_RESUMED_EVENT)),
        "the restarted replay must resume the recorded transition"
    );
    assert_eq!(view.chain_event_transition()?, None);
    assert_eq!(
        block_summary_hashes(&view, REPLACEMENT_TIP_HEIGHT)?,
        harness.canonical_hashes(REPLACEMENT_TIP_HEIGHT)
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);
    for definition in bundled_materialized_view_consumer_definitions() {
        for &column_family in definition.schema.column_families {
            assert_eq!(
                view_rows(&view, column_family)?,
                view_rows(&rebuilt, column_family)?,
                "{column_family} must match a view that applied only the winning branch"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_interrupted_transition_whose_surviving_tip_was_replaced_stops_without_writing()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.replace_tip().await?;
    harness.write_first_page_of_next_transition(&view, |recorded| {
        recorded.surviving_tip = BlockId::new(
            recorded.surviving_tip.height,
            BlockHash::from_bytes([0xab; 32]),
        );
    })?;
    let recorded = view.chain_event_transition()?;
    let cursors = chain_event_cursors(&view)?;

    let outcome = harness.tailer(&view).catch_up();

    assert!(
        matches!(
            outcome,
            Err(MaterializerError::InterruptedTransitionReplaced { surviving_tip_height })
                if Some(surviving_tip_height) == recorded.as_ref().map(|r| r.surviving_tip.height)
        ),
        "a surviving tip canonical storage no longer holds must stop replay, got {outcome:?}"
    );
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::TransitionReplaced)
    );
    assert_eq!(view.chain_event_transition()?, recorded);
    assert_eq!(chain_event_cursors(&view)?, cursors);
    Ok(())
}

#[tokio::test]
async fn a_second_reorg_over_an_interrupted_transition_stops_replay_before_expired_cursor_recovery()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::with_reorg_window(4).await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.reorg_to(6, 2, 1).await?;
    let interrupted_at = harness.write_first_page_of_next_transition(&view, |_| {})?;
    let recorded = view.chain_event_transition()?;
    let cursors = chain_event_cursors(&view)?;
    let rows = block_summary_hashes(&view, 7)?;
    harness.reorg_to(7, 2, 2).await?;
    harness.prune_events_to_fence()?;

    let outcome = harness.tailer(&view).catch_up();

    assert!(
        matches!(
            outcome,
            Err(MaterializerError::InterruptedTransitionReplaced { surviving_tip_height })
                if surviving_tip_height == interrupted_at
        ),
        "a replaced surviving tip must stop replay before expired-cursor recovery, got {outcome:?}"
    );
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::TransitionReplaced)
    );
    assert_eq!(view.chain_event_transition()?, recorded);
    assert_eq!(chain_event_cursors(&view)?, cursors);
    assert_eq!(
        block_summary_hashes(&view, 7)?,
        rows,
        "a stopped transition writes no block-derived rows"
    );
    Ok(())
}

#[tokio::test]
async fn an_expired_cursor_rebuild_interrupted_partway_continues_toward_a_newer_fence()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.follow_to_tip().await?;
    harness.prune_events_to_fence()?;
    harness.write_first_page_of_synthetic_rebuild(&view, BlockHeight::new(3))?;
    let recorded = view
        .chain_event_transition()?
        .ok_or("the interrupted rebuild must record its progress")?;
    harness.reorg_to(5, CHAIN_TIP_HEIGHT, 0).await?;

    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    assert!(
        capture.any(|event| event.field("event") == Some(TRANSITION_CONTINUED_EVENT)),
        "the synthetic rebuild must continue the recorded transition toward the newer fence"
    );
    assert_eq!(recorded.next_height, BlockHeight::new(4));
    assert_eq!(view.chain_event_transition()?, None);
    assert_eq!(view.replay_stop()?, None);
    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(block_summary_hashes(&view, 5)?, harness.canonical_hashes(5));
    for definition in bundled_materialized_view_consumer_definitions() {
        for &column_family in definition.schema.column_families {
            assert_eq!(
                view_rows(&view, column_family)?,
                view_rows(&rebuilt, column_family)?,
                "{column_family} must match a fresh store at the newer fence"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_retained_append_on_a_replaced_branch_is_never_applied_over_the_old_rows()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    // An append names A5, then a reorg replaces A4 and A5 before the views
    // apply either event.
    harness.reorg_to(5, CHAIN_TIP_HEIGHT, 0).await?;
    harness.reorg_to(6, 3, 1).await?;

    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    assert!(
        capture.any(|event| event.field("event") == Some(EVENT_BRANCH_REPLACED_EVENT)),
        "replay must refuse the append whose branch canonical storage replaced"
    );
    assert_eq!(block_summary_hashes(&view, 6)?, harness.canonical_hashes(6));
    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    for definition in bundled_materialized_view_consumer_definitions() {
        for &column_family in definition.schema.column_families {
            assert_eq!(
                view_rows(&view, column_family)?,
                view_rows(&rebuilt, column_family)?,
                "{column_family} must match a fresh store on the replacing branch"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_yielded_recovery_over_a_displaced_retained_event_continues_on_the_next_pass()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::with_reorg_window(4).await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    // B's retained event stays first after the views' cursor while C
    // displaced it; a recovery toward C wrote its first page and yielded.
    harness.reorg_to(6, 2, 1).await?;
    harness.reorg_to(7, 2, 2).await?;
    harness.write_first_page_of_window_recovery(&view, BlockHeight::new(2))?;

    harness.tailer(&view).catch_up()?;

    assert_eq!(view.replay_stop()?, None);
    assert_eq!(view.chain_event_transition()?, None);
    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(all_view_rows(&view)?, all_view_rows(&rebuilt)?);
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);
    Ok(())
}

#[tokio::test]
async fn views_without_cursors_whose_rows_reach_the_tip_complete_at_the_fence()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    let fenced = chain_event_cursors(&view)?;
    drop(view);
    delete_chain_event_cursors(
        directory.path(),
        MaterializedViewStore::bundled_chain_event_consumer_names()
            .iter()
            .copied(),
    )?;
    let view = open_view_store(directory.path())?;
    let rows = all_view_rows(&view)?;

    harness.tailer(&view).catch_up()?;

    assert_eq!(
        chain_event_cursors(&view)?,
        fenced,
        "a recovery with no heights left still moves the cursors to the fence"
    );
    assert_eq!(all_view_rows(&view)?, rows);
    Ok(())
}

#[tokio::test]
async fn the_spawned_tailer_writes_no_view_rows_until_the_writer_follows_the_tip()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::BulkCatchup));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness.clone());
    let cancel = CancellationToken::new();
    let handle = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );

    // A pass that evaluated the gate persists a paused status record.
    wait_until(|| {
        materialized_view_status(&view)
            .is_ok_and(|status| status.health == MaterializedViewHealth::Paused as i32)
    })
    .await?;
    let rows_during_catch_up = block_summary_hashes(&view, CHAIN_TIP_HEIGHT)?;
    let cursors_during_catch_up = chain_event_cursors(&view)?;
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let followed = wait_until(|| gate.is_open()).await;
    cancel.cancel();
    handle.await??;

    assert!(
        rows_during_catch_up.is_empty(),
        "view rows were written while the writer was catching up"
    );
    assert!(
        cursors_during_catch_up
            .iter()
            .all(|(_, cursor)| cursor.is_none())
    );
    followed?;
    assert_eq!(
        block_summary_hashes(&view, CHAIN_TIP_HEIGHT)?,
        harness.canonical_hashes(CHAIN_TIP_HEIGHT)
    );
    Ok(())
}

#[tokio::test]
async fn a_record_whose_next_height_skips_its_successor_stops_replay_without_writing()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::with_reorg_window(4).await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    // B replaces 3 and 4 and reaches 6, so the skipped height lies inside
    // the transition and only the record's own invariant can refuse it.
    harness.reorg_to(6, 2, 1).await?;
    harness.write_first_page_of_next_transition(&view, |recorded| {
        recorded.next_height = recorded
            .surviving_tip
            .height
            .next()
            .and_then(BlockHeight::next)
            .unwrap_or(recorded.next_height);
    })?;
    let rows = all_view_rows(&view)?;
    let cursors = chain_event_cursors(&view)?;

    assert!(
        view.chain_event_transition().is_err(),
        "a record that skips a height must not decode"
    );
    let outcome = harness.tailer(&view).catch_up();

    assert!(
        matches!(outcome, Err(MaterializerError::MaterializedViewStore(_))),
        "a record that skips a height must never resume, got {outcome:?}"
    );
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::TransitionUnsupported)
    );
    assert_eq!(all_view_rows(&view)?, rows);
    assert_eq!(chain_event_cursors(&view)?, cursors);
    Ok(())
}

#[tokio::test]
async fn a_stop_stays_when_the_stopped_branch_wins_again() -> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::with_reorg_window(5).await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.reorg_to(6, 2, 1).await?;
    harness.write_first_page_of_next_transition(&view, |_| {})?;
    let recorded = view.chain_event_transition()?;
    harness.reorg_to(7, 2, 2).await?;
    assert!(matches!(
        harness.tailer(&view).catch_up(),
        Err(MaterializerError::InterruptedTransitionReplaced { .. })
    ));
    let rows = all_view_rows(&view)?;

    harness.reorg_to(8, 2, 1).await?;
    let survivor = recorded
        .as_ref()
        .ok_or("the interrupted transition must record its progress")?
        .surviving_tip;
    harness.canonical.write().try_catch_up()?;
    assert!(
        matches!(
            harness.canonical.read().block_hash_lookup(survivor.hash)?,
            zinder_store::BlockHashLookup::Resolved(block) if block.height == survivor.height
        ),
        "the stopped branch must be canonical again"
    );
    let outcome = harness.tailer(&view).catch_up();

    assert!(
        matches!(outcome, Err(MaterializerError::ReplayStopped { .. })),
        "only an operator rebuild clears a stop, got {outcome:?}"
    );
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::TransitionReplaced)
    );
    assert_eq!(view.chain_event_transition()?, recorded);
    assert_eq!(all_view_rows(&view)?, rows);
    Ok(())
}

#[tokio::test]
async fn an_interrupted_rollback_stops_replay_because_this_release_cannot_resume_it()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.replace_tip().await?;
    harness.write_first_page_of_next_transition(&view, |recorded| {
        recorded.phase = MaterializedViewTransitionPhase::Rollback;
    })?;
    let recorded = view.chain_event_transition()?;
    let cursors = chain_event_cursors(&view)?;

    let outcome = harness.tailer(&view).catch_up();

    assert!(
        matches!(
            outcome,
            Err(MaterializerError::InterruptedRollbackUnsupported { next_height })
                if Some(next_height) == recorded.as_ref().map(|r| r.next_height)
        ),
        "a recorded rollback phase must stop replay, got {outcome:?}"
    );
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::TransitionUnsupported)
    );
    assert_eq!(view.chain_event_transition()?, recorded);
    assert_eq!(chain_event_cursors(&view)?, cursors);
    Ok(())
}

#[tokio::test]
async fn a_reorg_settled_while_replay_was_paused_reverts_the_displaced_rows()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = pruned_view_store()?;
    harness.tailer(&view).catch_up()?;
    let displaced = harness.canonical_hashes(CHAIN_TIP_HEIGHT);

    // While replay is paused, the writer replaces heights 3 and 4, settles the
    // replacement at height 3, and prunes the events the view never applied.
    harness.replace_tip().await?;
    harness.prune_events_to_fence()?;
    harness.canonical.write().try_catch_up()?;
    let settled_tip = harness.canonical.read().chain_epoch()?.settled_tip_height;
    assert!(settled_tip >= BlockHeight::new(BASELINE_TIP_HEIGHT + 1));
    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    assert!(
        capture.any(|event| {
            event.field("event") == Some(CURSOR_EXPIRED_EVENT)
                && event.field("newest_block_canonical") == Some("false")
        }),
        "the expired view must find its newest block displaced"
    );
    assert_ne!(displaced, harness.canonical_hashes(CHAIN_TIP_HEIGHT));
    assert_eq!(
        block_summary_hashes(&view, REPLACEMENT_TIP_HEIGHT)?,
        harness.canonical_hashes(REPLACEMENT_TIP_HEIGHT)
    );
    let (_unpruned_directory, unpruned) = view_store()?;
    harness.tailer(&unpruned).catch_up()?;
    assert_view_rows_match(
        &view,
        &unpruned,
        REPLACEMENT_TIP_HEIGHT - REORG_WINDOW_BLOCKS,
    )
}

#[tokio::test]
async fn a_reorg_whose_undo_entry_is_missing_fails_without_changing_rows_state_or_cursors()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    drop(view);
    delete_consumer_row(
        directory.path(),
        zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_INDEX_COLUMN_FAMILY,
        &zinder_core::wire::encode_height_key_ascending(BlockHeight::new(CHAIN_TIP_HEIGHT)),
    )?;
    let view = open_view_store(directory.path())?;
    let rows_before = all_view_rows(&view)?;
    let states_before = consumer_states(&view)?;
    let cursors_before = chain_event_cursors(&view)?;
    harness.replace_tip().await?;

    let outcome = harness.tailer(&view).catch_up();

    assert!(
        matches!(outcome, Err(MaterializerError::ViewWriteRefused { .. })),
        "a revert without its undo entry must fail the whole write: {outcome:?}"
    );
    assert_eq!(all_view_rows(&view)?, rows_before);
    assert_eq!(consumer_states(&view)?, states_before);
    assert_eq!(chain_event_cursors(&view)?, cursors_before);
    // No retry can supply the undo entry, so the refusal stops replay for
    // good and readers withdraw the displaced rows.
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::ViewWriteRefused)
    );
    assert!(matches!(
        harness.tailer(&view).catch_up(),
        Err(MaterializerError::ReplayStopped { .. })
    ));
    assert_eq!(all_view_rows(&view)?, rows_before);
    Ok(())
}

#[tokio::test]
async fn views_on_another_block_at_the_canonical_tip_height_never_report_live()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    // The views hold rows through the canonical tip's height, but their tip
    // names another block there, as a same-height replacement leaves them.
    let mut state = view
        .consumer_state(zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        .ok_or("the spend view must record its state")?;
    state.tip_hash = BlockHash::from_bytes([0x5a; 32]);
    view.put_consumer_state(
        zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
        state,
    )?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();

    let handle = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    let reported = wait_until(|| materialized_view_status(&view).is_ok()).await;
    cancel.cancel();
    handle.await??;
    reported?;

    let status = materialized_view_status(&view)?;
    assert_eq!(status.indexed_height, CHAIN_TIP_HEIGHT);
    assert_eq!(status.lag_blocks, 0, "the heights alone look caught up");
    assert_eq!(status.health, MaterializedViewHealth::CatchingUp as i32);
    Ok(())
}

#[tokio::test]
async fn stopped_replay_keeps_the_gate_closed_even_at_the_matching_tip()
-> Result<(), Box<dyn Error>> {
    let harness = CanonicalHarness::baseline().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    view.record_replay_stop(MaterializedViewReplayStop::TransitionReplaced)?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();
    let task = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    let refreshed = wait_until(|| materialized_view_status(&view).is_ok()).await;
    cancel.cancel();
    task.await??;
    refreshed?;
    let status = materialized_view_status(&view)?;
    assert_eq!(status.indexed_height, BASELINE_TIP_HEIGHT);
    assert_eq!(status.lag_blocks, 0);
    assert_ne!(status.health, MaterializedViewHealth::Live as i32);
    assert!(!gate.is_open());
    Ok(())
}

#[tokio::test]
async fn views_stopped_on_a_displaced_branch_never_report_live() -> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    drop(view);
    delete_consumer_row(
        directory.path(),
        zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_INDEX_COLUMN_FAMILY,
        &zinder_core::wire::encode_height_key_ascending(BlockHeight::new(CHAIN_TIP_HEIGHT)),
    )?;
    let view = open_view_store(directory.path())?;
    harness.replace_tip().await?;
    // The tailer's first status refresh then already compares the views with
    // the replacing branch.
    harness.canonical.write().try_catch_up()?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();

    let handle = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    let stopped = wait_until(|| {
        matches!(
            view.replay_stop(),
            Ok(Some(MaterializedViewReplayStop::ViewWriteRefused))
        ) && materialized_view_status(&view).is_ok()
    })
    .await;
    cancel.cancel();
    handle.await??;
    stopped?;

    assert_ne!(
        materialized_view_status(&view)?.health,
        MaterializedViewHealth::Live as i32
    );
    assert!(!gate.is_open(), "historical work must stay closed");
    Ok(())
}

#[tokio::test]
async fn a_view_missing_one_consumer_cursor_reverts_the_rows_a_reorg_replaced()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    drop(view);
    delete_chain_event_cursors(directory.path(), [RECENT_TRANSACTIONS_CONSUMER_NAME])?;
    let view = open_view_store(directory.path())?;

    harness.replace_tip().await?;
    harness.tailer(&view).catch_up()?;

    assert_eq!(
        block_summary_hashes(&view, REPLACEMENT_TIP_HEIGHT)?,
        harness.canonical_hashes(REPLACEMENT_TIP_HEIGHT)
    );
    Ok(())
}

#[tokio::test]
async fn a_rebuild_resumed_after_a_reorg_reverts_the_rows_it_wrote_from_the_replaced_chain()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    drop(view);
    delete_chain_event_cursors(
        directory.path(),
        MaterializedViewStore::bundled_chain_event_consumer_names()
            .iter()
            .copied(),
    )?;
    let view = open_view_store(directory.path())?;

    harness.replace_tip().await?;
    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        block_summary_hashes(&view, REPLACEMENT_TIP_HEIGHT)?,
        harness.canonical_hashes(REPLACEMENT_TIP_HEIGHT)
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);
    assert!(
        capture.any(|event| event.field("event") == Some(UNCURSORED_HEAD_REPLACED_EVENT)),
        "a resumed rebuild whose newest block was replaced must revert the reorg window"
    );
    Ok(())
}

#[tokio::test]
async fn a_rebuild_resumed_on_an_unchanged_chain_keeps_the_rows_it_already_wrote()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    drop(view);
    delete_chain_event_cursors(
        directory.path(),
        MaterializedViewStore::bundled_chain_event_consumer_names()
            .iter()
            .copied(),
    )?;
    let view = open_view_store(directory.path())?;

    harness.follow_to_tip().await?;
    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert!(
        !capture.any(|event| event.field("event") == Some(UNCURSORED_HEAD_REPLACED_EVENT)),
        "a resumed rebuild whose newest block is still canonical must not revert any height"
    );
    assert_eq!(
        block_summary_hashes(&view, CHAIN_TIP_HEIGHT)?,
        harness.canonical_hashes(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        block_summary_hashes(&view, CHAIN_TIP_HEIGHT)?,
        block_summary_hashes(&rebuilt, CHAIN_TIP_HEIGHT)?
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);
    Ok(())
}

#[tokio::test]
async fn catching_up_a_fresh_store_advances_every_dispatched_consumer_to_the_newest_event()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;

    let newest_event_cursor = view
        .get_chain_event_cursor(REORG_INCIDENTS_CONSUMER_NAME)?
        .ok_or("the event-only consumer must observe every retained event")?;
    for definition in bundled_materialized_view_consumer_definitions() {
        // A fresh store publishes its canonical snapshot at genesis, so a
        // snapshot-joined consumer replays with every other block consumer.
        let expected_cursor = match definition.dispatch {
            MaterializedViewDispatch::ChainEventBlocks { .. }
            | MaterializedViewDispatch::ChainEventEnvelope { .. } => {
                Some(newest_event_cursor.as_slice())
            }
            MaterializedViewDispatch::MempoolEvents { .. }
            | MaterializedViewDispatch::CanonicalBackfillOnly => None,
        };
        assert_eq!(
            view.get_chain_event_cursor(definition.schema.name)?
                .as_deref(),
            expected_cursor,
            "{} must be dispatched exactly through the events its registry entry declares",
            definition.schema.name.as_str()
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_fresh_view_store_publishes_the_transparent_address_ranking_and_follows_the_tip()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;

    let (metadata, page) = transparent_address_ranking(&view)?;
    assert_eq!(
        metadata.coverage,
        complete_ranking_coverage(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        view.get_chain_event_cursor(TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?,
        view.get_chain_event_cursor(BLOCK_SUMMARY_CONSUMER_NAME)?,
        "the ranking must replay at the shared block-consumer cursor"
    );
    let top = page
        .entries
        .first()
        .ok_or("the fixture chain must rank at least one transparent address")?;
    let summary = TransparentAddressRankingConsumer::summary(&view, top.lock_hash)?
        .ok_or("TransparentAddressActivity reads a summary for every ranked address")?;
    assert_eq!(summary, top.summary);
    assert!(summary.balance_zat > 0);

    harness.replace_tip().await?;
    harness.tailer(&view).catch_up()?;
    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;

    let followed = transparent_address_ranking(&view)?;
    assert_eq!(
        followed.0.coverage,
        complete_ranking_coverage(REPLACEMENT_TIP_HEIGHT)
    );
    assert_eq!(followed, transparent_address_ranking(&rebuilt)?);
    Ok(())
}

#[tokio::test]
async fn a_view_store_built_without_the_ranking_builds_and_activates_it_in_place()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    drop(view);
    clear_transparent_address_ranking(directory.path())?;
    let view = open_view_store(directory.path())?;
    assert!(TransparentAddressRankingConsumer::active_metadata(&view)?.is_none());

    let capture = LogCapture::install_for_target("zinder::materializer");
    harness.tailer(&view).catch_up()?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert!(
        capture.any(|event| event.field("event") == Some(RANKING_ACTIVATED_EVENT)),
        "a store built without the ranking must build and activate it in place"
    );
    let (metadata, _) = transparent_address_ranking(&view)?;
    assert_eq!(
        metadata.coverage,
        complete_ranking_coverage(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);

    harness.replace_tip().await?;
    harness.tailer(&view).catch_up()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    Ok(())
}

#[tokio::test]
async fn a_ranking_build_joins_views_that_are_still_rebuilding_below_the_tip()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.follow_to_tip().await?;
    drop(view);
    clear_transparent_address_ranking(directory.path())?;
    delete_chain_event_cursors(
        directory.path(),
        MaterializedViewStore::bundled_chain_event_consumer_names()
            .iter()
            .copied(),
    )?;
    let view = open_view_store(directory.path())?;
    harness.canonical.write().try_catch_up()?;
    let tailer = harness.tailer(&view);

    let capture = LogCapture::install_for_target("zinder::materializer");
    let step = tailer.advance_transparent_address_ranking_build()?;

    assert_eq!(
        step,
        TransparentAddressRankingBuildStep::Activated {
            height: BlockHeight::new(BASELINE_TIP_HEIGHT)
        },
        "the build must join the views at the height they materialized, below the tip"
    );
    assert!(capture.any(|event| event.field("event") == Some(RANKING_JOINED_REPLAY_EVENT)));
    let (joined, _) = transparent_address_ranking(&view)?;
    assert_eq!(
        joined.coverage,
        complete_ranking_coverage(BASELINE_TIP_HEIGHT)
    );
    assert!(
        view.get_chain_event_cursor(TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME)?
            .is_none(),
        "the shared replay supplies the joined ranking's cursor"
    );

    tailer.catch_up()?;
    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        transparent_address_ranking(&view)?.0.coverage,
        complete_ranking_coverage(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);

    harness.replace_tip().await?;
    tailer.catch_up()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    Ok(())
}

#[tokio::test]
async fn catching_up_joins_a_trailing_ranking_build_before_replay_moves_past_it()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.follow_to_tip().await?;
    drop(view);
    clear_transparent_address_ranking(directory.path())?;
    delete_chain_event_cursors(
        directory.path(),
        MaterializedViewStore::bundled_chain_event_consumer_names()
            .iter()
            .copied(),
    )?;
    let view = open_view_store(directory.path())?;
    let tailer = harness.tailer(&view);

    let capture = LogCapture::install_for_target("zinder::materializer");
    tailer.catch_up()?;

    let baseline_height = BASELINE_TIP_HEIGHT.to_string();
    assert!(
        capture.any(|event| {
            event.field("event") == Some(RANKING_JOINED_REPLAY_EVENT)
                && event.field("through_height") == Some(baseline_height.as_str())
        }),
        "the build must join the views at the height they materialized before replay applies the newer tip"
    );
    assert!(!capture.any(|event| event.field("event") == Some(RANKING_ACTIVATED_EVENT)));
    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        transparent_address_ranking(&view)?.0.coverage,
        complete_ranking_coverage(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);

    harness.replace_tip().await?;
    tailer.catch_up()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    Ok(())
}

#[tokio::test]
async fn the_spawned_tailer_builds_the_ranking_beside_a_rebuilding_replay()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    harness.follow_to_tip().await?;
    drop(view);
    clear_transparent_address_ranking(directory.path())?;
    delete_chain_event_cursors(
        directory.path(),
        MaterializedViewStore::bundled_chain_event_consumer_names()
            .iter()
            .copied(),
    )?;
    let view = open_view_store(directory.path())?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();
    let handle = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    let built = wait_until(|| {
        gate.is_open()
            && TransparentAddressRankingConsumer::active_metadata(&view)
                .ok()
                .flatten()
                .is_some_and(|active| {
                    active.coverage == complete_ranking_coverage(CHAIN_TIP_HEIGHT)
                })
    })
    .await;
    cancel.cancel();
    handle.await??;
    built?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;
    assert_eq!(
        transparent_address_ranking(&view)?,
        transparent_address_ranking(&rebuilt)?
    );
    assert_eq!(chain_event_cursors(&view)?, chain_event_cursors(&rebuilt)?);
    Ok(())
}

#[tokio::test]
async fn an_expired_cursor_recovers_onto_the_rows_a_clean_rebuild_produces()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (_recovered_directory, recovered) = view_store()?;
    harness.tailer(&recovered).catch_up()?;

    harness.follow_to_tip().await?;
    harness.prune_events_to_fence()?;
    harness.tailer(&recovered).catch_up()?;

    let (_rebuilt_directory, rebuilt) = view_store()?;
    harness.tailer(&rebuilt).catch_up()?;

    assert_eq!(
        block_summary_hashes(&recovered, CHAIN_TIP_HEIGHT)?,
        harness.canonical_hashes(CHAIN_TIP_HEIGHT)
    );
    assert_eq!(
        block_summary_hashes(&recovered, CHAIN_TIP_HEIGHT)?,
        block_summary_hashes(&rebuilt, CHAIN_TIP_HEIGHT)?
    );
    Ok(())
}

#[tokio::test]
async fn an_expired_cursor_recovers_a_pruned_view_store_onto_the_rows_of_an_unpruned_one()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (_pruned_directory, pruned) = pruned_view_store()?;
    let (_unpruned_directory, unpruned) = view_store()?;
    for view in [&pruned, &unpruned] {
        harness.tailer(view).catch_up()?;
    }

    harness.follow_to_tip().await?;
    harness.prune_events_to_fence()?;
    let capture = LogCapture::install_for_target("zinder::materializer");
    for view in [&pruned, &unpruned] {
        harness.tailer(view).catch_up()?;
    }

    assert!(
        capture.any(|event| event.field("event") == Some(CURSOR_EXPIRED_EVENT)),
        "both views must recover from an expired cursor"
    );
    assert_view_rows_match(&pruned, &unpruned, CHAIN_TIP_HEIGHT - REORG_WINDOW_BLOCKS)
}

#[tokio::test]
async fn a_reorg_reverts_a_pruned_view_store_onto_the_rows_of_an_unpruned_one()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_pruned_directory, pruned) = pruned_view_store()?;
    let (_unpruned_directory, unpruned) = view_store()?;
    for view in [&pruned, &unpruned] {
        harness.tailer(view).catch_up()?;
    }
    assert_view_rows_match(&pruned, &unpruned, CHAIN_TIP_HEIGHT - REORG_WINDOW_BLOCKS)?;

    harness.replace_tip().await?;
    for view in [&pruned, &unpruned] {
        harness.tailer(view).catch_up()?;
    }

    assert_eq!(
        block_summary_hashes(&pruned, REPLACEMENT_TIP_HEIGHT)?,
        harness.canonical_hashes(REPLACEMENT_TIP_HEIGHT)
    );
    assert_view_rows_match(
        &pruned,
        &unpruned,
        REPLACEMENT_TIP_HEIGHT - REORG_WINDOW_BLOCKS,
    )
}

#[tokio::test]
async fn an_undecodable_persisted_cursor_names_the_view_store_for_rebuild()
-> Result<(), Box<dyn Error>> {
    let harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    for consumer_name in MaterializedViewStore::bundled_chain_event_consumer_names() {
        view.put_chain_event_cursor(*consumer_name, &[0xA5; 64])?;
    }

    let error = harness
        .tailer(&view)
        .catch_up()
        .err()
        .ok_or("an undecodable cursor must refuse replay")?;

    let MaterializerError::MaterializedViewCursorUnreadable { path, .. } = error else {
        return Err(format!("expected an undecodable-cursor refusal, got {error:?}").into());
    };
    assert_eq!(path, directory.path());
    Ok(())
}

#[tokio::test]
async fn the_tailer_publishes_a_live_status_and_opens_the_historical_work_gate()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_directory, view) = view_store()?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();

    let handle = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    let opened = tokio::time::timeout(Duration::from_secs(30), async {
        while !gate.is_open() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    cancel.cancel();
    handle.await??;
    opened.map_err(|_| "the tailer must open the historical-work gate at the canonical tip")?;

    let status = materialized_view_status(&view)?;
    assert_eq!(status.indexed_height, CHAIN_TIP_HEIGHT);
    assert_eq!(status.lag_blocks, 0);
    assert_eq!(status.health, MaterializedViewHealth::Live as i32);
    Ok(())
}

#[tokio::test]
async fn a_volume_below_the_free_space_floor_pauses_replay_until_space_recovers()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();
    let guard = Arc::new(VolumeSpaceGuard::new(directory.path(), 1).ok_or("guard enabled")?);
    let mut tailer = harness.tailer(&view);
    tailer.volume_space_guard = Some(Arc::clone(&guard));
    let handle = spawn_materialized_view_tailer_task(
        tailer,
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );

    let phases = async {
        wait_until(|| gate.is_open()).await?;
        guard.set_min_free_bytes(u64::MAX);
        wait_until(|| !gate.is_open()).await?;
        harness.follow_to_tip().await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let paused = materialized_view_status(&view)?;
        guard.set_min_free_bytes(0);
        wait_until(|| {
            gate.is_open()
                && materialized_view_status(&view)
                    .is_ok_and(|status| status.indexed_height == CHAIN_TIP_HEIGHT)
        })
        .await?;
        Ok::<_, Box<dyn Error>>(paused)
    }
    .await;
    cancel.cancel();
    handle.await??;
    let paused = phases?;

    assert_eq!(paused.health, MaterializedViewHealth::Paused as i32);
    assert_eq!(paused.indexed_height, BASELINE_TIP_HEIGHT);
    assert_eq!(
        materialized_view_status(&view)?.health,
        MaterializedViewHealth::Live as i32
    );
    Ok(())
}

#[tokio::test]
async fn canonical_migration_pauses_backfills_and_invalid_selection_stops_the_tailer()
-> Result<(), Box<dyn Error>> {
    use zinder_runtime::{ReadinessCause, ReadinessState};

    let harness = CanonicalHarness::baseline().await?;
    let (directory, view) = view_store()?;
    let runtime = Readiness::default();
    let readiness = ComposedReadiness::new(runtime.clone(), &[]);
    readiness.publish_admission(ReadinessState::ready(None));
    readiness.update_admission(|state| state.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness);
    let cancel = CancellationToken::new();
    let guard = Arc::new(VolumeSpaceGuard::new(directory.path(), 1).ok_or("guard enabled")?);
    let mut tailer = harness.tailer(&view);
    tailer.volume_space_guard = Some(Arc::clone(&guard));
    let handle = spawn_materialized_view_tailer_task(
        tailer,
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    wait_until(|| gate.is_open()).await?;

    let root = harness.temporary.path();
    let pointer = root.join("canonical.active");
    let replace = |bytes: &[u8]| {
        let pending = root.join("pending");
        std::fs::write(&pending, bytes)?;
        std::fs::rename(pending, &pointer)
    };
    replace(
        br#"{"current":0,"retained":[],"migration":{"target":1,"version":1,"phase":"prepare"}}"#,
    )?;
    wait_until(|| runtime.report().cause == ReadinessCause::MigrationInProgress).await?;
    assert!(!gate.is_open());
    assert!(!cancel.is_cancelled());
    std::fs::remove_file(&pointer)?;
    wait_until(|| gate.is_open()).await?;
    assert_eq!(runtime.report().cause, ReadinessCause::Ready);

    guard.set_min_free_bytes(u64::MAX);
    wait_until(|| !gate.is_open()).await?;
    replace(b"{")?;
    wait_until(|| runtime.report().cause == ReadinessCause::StorageUnavailable).await?;
    assert!(!gate.is_open());
    tokio::time::timeout(Duration::from_secs(5), cancel.cancelled()).await?;
    assert!(matches!(
        handle.await?,
        Err(MaterializerError::CanonicalStore(
            zinder_store::CanonicalStoreError::PathUnavailable { .. }
        ))
    ));
    Ok(())
}

#[tokio::test]
async fn canonical_recovery_clears_the_migration_cause_even_when_view_replay_stopped()
-> Result<(), Box<dyn Error>> {
    use zinder_runtime::{ReadinessCause, ReadinessInput, ReadinessState};

    let harness = CanonicalHarness::baseline().await?;
    let (_directory, view) = view_store()?;
    harness.tailer(&view).catch_up()?;
    let runtime = Readiness::default();
    let readiness = ComposedReadiness::new(runtime, &[]);
    readiness.publish_admission(ReadinessState::ready(None));
    readiness.update_admission(|state| state.phase = Some(IngestPhase::FollowingTip));
    let gate = zinder_materializer::ViewBackfillGate::new(readiness.clone());
    let cancel = CancellationToken::new();
    let pointer = harness.temporary.path().join("canonical.active");
    std::fs::write(
        &pointer,
        br#"{"current":0,"retained":[],"migration":{"target":1,"version":1,"phase":"prepare"}}"#,
    )?;
    let handle = spawn_materialized_view_tailer_task(
        harness.tailer(&view),
        Duration::from_millis(10),
        gate.clone(),
        cancel.clone(),
    );
    let canonical = || readiness.input_cause(ReadinessInput::CanonicalCatchup);
    wait_until(|| canonical() == Some(ReadinessCause::MigrationInProgress)).await?;
    assert!(!gate.is_open());
    view.record_replay_stop(MaterializedViewReplayStop::TransitionReplaced)?;
    std::fs::remove_file(pointer)?;
    let refreshed = wait_until(|| {
        canonical() == Some(ReadinessCause::Ready)
            && materialized_view_status(&view)
                .is_ok_and(|status| status.health == MaterializedViewHealth::CatchingUp as i32)
    })
    .await;
    cancel.cancel();
    handle.await??;
    refreshed?;
    assert_eq!(
        view.replay_stop()?,
        Some(MaterializedViewReplayStop::TransitionReplaced)
    );
    assert!(!gate.is_open());
    Ok(())
}

async fn wait_until(condition: impl Fn() -> bool + Sync) -> Result<(), Box<dyn Error>> {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| "the tailer did not reach the expected state within 30 seconds".into())
}

/// Constructs the block consumers replay dispatches chain events to, as the
/// materializer selects them from the bundled registry.
fn replaying_block_consumers(
    view: &MaterializedViewStore,
) -> Result<Vec<Box<dyn BlockKeyedConsumer>>, Box<dyn Error>> {
    let mut consumers = Vec::new();
    for definition in bundled_materialized_view_consumer_definitions() {
        if !view.has_consumer(definition.schema.name) {
            continue;
        }
        let MaterializedViewDispatch::ChainEventBlocks { join, construct } = definition.dispatch
        else {
            continue;
        };
        let receives_events = match join {
            ChainEventBlockJoin::Replay | ChainEventBlockJoin::CanonicalBackfill => true,
            ChainEventBlockJoin::CanonicalSnapshot { is_active } => is_active(view)?,
        };
        if receives_events {
            consumers.push(construct());
        }
    }
    Ok(consumers)
}

pub(super) fn view_store() -> Result<(TempDir, MaterializedViewStore), Box<dyn Error>> {
    let directory = TempDir::new()?;
    let store = open_view_store(directory.path())?;
    Ok((directory, store))
}

fn open_view_store(path: &Path) -> Result<MaterializedViewStore, Box<dyn Error>> {
    Ok(MaterializedViewStore::open(
        path,
        MaterializedViewStoreOptions {
            sync_writes: false,
            consumers: MaterializedViewStore::bundled_consumers(),
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?)
}

/// Opens a view store that keeps its height undo indexes to the harness's
/// reorg window, as ingest opens it.
fn pruned_view_store() -> Result<(TempDir, MaterializedViewStore), Box<dyn Error>> {
    let directory = TempDir::new()?;
    let store = MaterializedViewStore::open(
        directory.path(),
        MaterializedViewStoreOptions {
            sync_writes: false,
            consumers: MaterializedViewStore::bundled_consumers(),
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: Some(CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?),
        },
    )?;
    Ok((directory, store))
}

/// Requires a pruned view to hold every row of an unpruned view that followed
/// the same chain, except the height undo rows at or below `pruned_through`.
fn assert_view_rows_match(
    pruned: &MaterializedViewStore,
    unpruned: &MaterializedViewStore,
    pruned_through: u32,
) -> Result<(), Box<dyn Error>> {
    let mut pruned_undo_rows = 0;
    for definition in bundled_materialized_view_consumer_definitions() {
        for &column_family in definition.schema.column_families {
            let mut expected = view_rows(unpruned, column_family)?;
            if definition.schema.height_undo_index == Some(column_family) {
                let held = expected.len();
                expected.retain(|key, _payload| {
                    decode_height_key_ascending(key)
                        .map_or(true, |height| height.value() > pruned_through)
                });
                pruned_undo_rows += held - expected.len();
            }
            assert_eq!(
                view_rows(pruned, column_family)?,
                expected,
                "{column_family} must hold the unpruned rows the reorg window reaches"
            );
        }
    }
    assert!(
        pruned_undo_rows > 0,
        "the fixture chain must outgrow the reorg window"
    );
    Ok(())
}

pub(super) fn view_rows(
    view: &MaterializedViewStore,
    column_family: &'static str,
) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, Box<dyn Error>> {
    let mut rows = BTreeMap::new();
    view.visit_consumer_rows(column_family, |key, payload| {
        rows.insert(key.to_vec(), payload.to_vec());
        Ok(())
    })?;
    Ok(rows)
}

/// Deletes one row from a closed view store, as damage or a lost write leaves it.
fn delete_consumer_row(
    path: &Path,
    column_family: &'static str,
    key: &[u8],
) -> Result<(), Box<dyn Error>> {
    let options = rust_rocksdb::Options::default();
    let column_families = rust_rocksdb::DB::list_cf(&options, path)?;
    let db = rust_rocksdb::DB::open_cf(&options, path, &column_families)?;
    let handle = db
        .cf_handle(column_family)
        .ok_or("a view store must own the column family")?;
    if db.get_cf(&handle, key)?.is_none() {
        return Err("the row to delete must exist".into());
    }
    db.delete_cf(&handle, key)?;
    Ok(())
}

/// Rows by column family, each keyed by its stored key.
type RowsByColumnFamily = BTreeMap<&'static str, BTreeMap<Vec<u8>, Vec<u8>>>;

/// Every row of every block-derived view: the reorg-incident log follows its
/// own event cursor and records the reorg whatever block replay does.
fn all_view_rows(view: &MaterializedViewStore) -> Result<RowsByColumnFamily, Box<dyn Error>> {
    let mut rows = BTreeMap::new();
    for definition in bundled_materialized_view_consumer_definitions() {
        if definition.schema.name == REORG_INCIDENTS_CONSUMER_NAME {
            continue;
        }
        for &column_family in definition.schema.column_families {
            rows.insert(column_family, view_rows(view, column_family)?);
        }
    }
    Ok(rows)
}

/// The atomic state every bundled view records.
fn consumer_states(
    view: &MaterializedViewStore,
) -> Result<Vec<Option<zinder_materialized_views::MaterializedViewState>>, Box<dyn Error>> {
    bundled_materialized_view_consumer_definitions()
        .iter()
        .map(|definition| Ok(view.consumer_state(definition.schema.name)?))
        .collect()
}

/// Removes chain-event cursors from a closed view store, leaving the rows they
/// describe in place, as a rebuild interrupted between pages leaves the store.
fn delete_chain_event_cursors(
    path: &Path,
    consumers: impl IntoIterator<Item = MaterializedViewConsumerName>,
) -> Result<(), Box<dyn Error>> {
    let options = rust_rocksdb::Options::default();
    let column_families = rust_rocksdb::DB::list_cf(&options, path)?;
    let db = rust_rocksdb::DB::open_cf(&options, path, &column_families)?;
    let cursors = db
        .cf_handle(MaterializedViewStoreTable::ChainEventCursor.column_family_name())
        .ok_or("a view store must own the chain-event cursor column family")?;
    for consumer in consumers {
        db.delete_cf(&cursors, consumer.as_str().as_bytes())?;
    }
    Ok(())
}

/// Removes every transparent-address ranking row and its cursor from a closed
/// view store, as a store whose views were built before the ranking was
/// published leaves them.
pub(super) fn clear_transparent_address_ranking(path: &Path) -> Result<(), Box<dyn Error>> {
    let options = rust_rocksdb::Options::default();
    let column_families = rust_rocksdb::DB::list_cf(&options, path)?;
    let db = rust_rocksdb::DB::open_cf(&options, path, &column_families)?;
    for column_family in TRANSPARENT_ADDRESS_RANKING_COLUMN_FAMILIES {
        let handle = db
            .cf_handle(column_family)
            .ok_or("a view store must own every ranking column family")?;
        let keys = db
            .iterator_cf(&handle, rust_rocksdb::IteratorMode::Start)
            .map(|entry| entry.map(|(key, _)| key))
            .collect::<Result<Vec<_>, _>>()?;
        for key in keys {
            db.delete_cf(&handle, key)?;
        }
    }
    let cursors = db
        .cf_handle(MaterializedViewStoreTable::ChainEventCursor.column_family_name())
        .ok_or("a view store must own the chain-event cursor column family")?;
    db.delete_cf(
        &cursors,
        TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME
            .as_str()
            .as_bytes(),
    )?;
    Ok(())
}

pub(super) fn transparent_address_ranking(
    view: &MaterializedViewStore,
) -> Result<
    (
        TransparentAddressRankingMetadata,
        TransparentAddressRankingPage,
    ),
    Box<dyn Error>,
> {
    let metadata = TransparentAddressRankingConsumer::active_metadata(view)?
        .ok_or("the transparent-address ranking must have an active generation")?;
    let page = TransparentAddressRankingConsumer::page(
        view,
        0,
        TRANSPARENT_ADDRESS_RANKING_MAX_PAGE_SIZE,
    )?
    .ok_or("the active ranking generation must serve a page")?;
    Ok((metadata, page))
}

const fn complete_ranking_coverage(tip_height: u32) -> TransparentAddressRankingCoverage {
    TransparentAddressRankingCoverage {
        balance_complete_through_height: BlockHeight::new(tip_height),
        history_complete_from_height: Some(BlockHeight::new(1)),
        history_complete_through_height: Some(BlockHeight::new(tip_height)),
        lifetime_statistics_complete: true,
    }
}

fn block_summary_hashes(
    view: &MaterializedViewStore,
    through_height: u32,
) -> Result<BTreeMap<u32, String>, Box<dyn Error>> {
    let mut hashes = BTreeMap::new();
    for height in 1..=through_height {
        let Some(encoded) = view.get_consumer(
            BLOCK_SUMMARY_COLUMN_FAMILY,
            &BlockSummaryConsumer::key_for_height(BlockHeight::new(height)),
        )?
        else {
            continue;
        };
        let summary = decode_stored_record(&encoded)?
            .summary
            .ok_or("a block summary record must carry a summary")?;
        hashes.insert(height, summary.block_hash);
    }
    Ok(hashes)
}

type ChainEventCursors = BTreeMap<&'static str, Option<Vec<u8>>>;

fn chain_event_cursors(view: &MaterializedViewStore) -> Result<ChainEventCursors, Box<dyn Error>> {
    let mut cursors = BTreeMap::new();
    for consumer_name in view.chain_event_consumer_names() {
        cursors.insert(
            consumer_name.as_str(),
            view.get_chain_event_cursor(consumer_name)?,
        );
    }
    Ok(cursors)
}

fn materialized_view_status(
    view: &MaterializedViewStore,
) -> Result<MaterializedViewStatus, Box<dyn Error>> {
    let encoded = view
        .get_materialized_view_status()?
        .ok_or("the tailer must persist a materialized-view status record")?;
    Ok(MaterializedViewStatus::decode(encoded.as_slice())?)
}

/// A published canonical store the driver tests extend, reorg, and prune.
struct CanonicalHarness {
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    source: MockNodeSource,
    store: Option<RocksDbCanonicalStore>,
    canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    activations: Arc<NetworkUpgradeActivations>,
    reorg_window: u32,
    temporary: TempDir,
}

impl CanonicalHarness {
    async fn baseline() -> Result<Self, Box<dyn Error>> {
        Self::with_reorg_window(REORG_WINDOW_BLOCKS).await
    }

    /// Builds the baseline under a wider reorg window, so a test can replace
    /// a multi-height transition twice.
    async fn with_reorg_window(reorg_window: u32) -> Result<Self, Box<dyn Error>> {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let blocks = chained_blocks(CHAIN_TIP_HEIGHT, 0)?;
        let source = static_chain_source(blocks.clone(), &activations)?;
        source.set_tip_height(BlockHeight::new(BASELINE_TIP_HEIGHT));
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            block_at(&blocks, 1)?.block_time_seconds.saturating_sub(1),
            block_id(&blocks, BASELINE_TIP_HEIGHT)?,
            zinder_store::RawBlobRetention::None,
            CanonicalReorgPolicy::new(reorg_window)?,
        )?;
        let builder = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let construction = CanonicalConstructionConfig::for_local_tests(
            Duration::from_secs(5),
            Arc::clone(&activations),
        );
        let built = load_fresh_canonical(builder, &source, &construction).await?;
        let validated = built.builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            block_id(&blocks, 1)?,
            UnixTimestampMillis::new(1_783_933_200_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let canonical = open_secondary(&store_path, temporary.path(), &activations, reorg_window)?;
        Ok(Self {
            blocks,
            source,
            store: Some(store),
            canonical: Arc::new(RwLock::new(canonical)),
            activations,
            reorg_window,
            temporary,
        })
    }

    fn tailer(&self, view: &MaterializedViewStore) -> MaterializedViewTailer {
        MaterializedViewTailer {
            canonical: Arc::clone(&self.canonical),
            materialized_view_store: view.clone(),
            config: MaterializedViewReplayConfig::DEFAULT,
            activations: Arc::clone(&self.activations),
            reorg_window_blocks: self.reorg_window,
            chain_event_retention_window: Some(Duration::from_hours(168)),
            cursor_at_risk_warning: Duration::from_hours(24),
            prevout_caches: ReplayPrevoutCaches::default(),
            volume_space_guard: None,
        }
    }

    async fn follow_to_tip(&mut self) -> Result<(), Box<dyn Error>> {
        self.source
            .set_tip_height(BlockHeight::new(CHAIN_TIP_HEIGHT));
        self.follow(BlockHeight::new(CHAIN_TIP_HEIGHT)).await
    }

    async fn replace_tip(&mut self) -> Result<(), Box<dyn Error>> {
        self.blocks = chained_blocks(REPLACEMENT_TIP_HEIGHT, 1)?;
        replace_chain(&self.source, self.blocks.clone(), &self.activations)?;
        self.source
            .set_tip_height(BlockHeight::new(REPLACEMENT_TIP_HEIGHT));
        self.follow(BlockHeight::new(REPLACEMENT_TIP_HEIGHT)).await
    }

    /// Replaces the chain above `fork_after` with a branch ending at `tip`.
    async fn reorg_to(
        &mut self,
        tip: u32,
        fork_after: u32,
        nonce: u8,
    ) -> Result<(), Box<dyn Error>> {
        self.blocks = forked_blocks(tip, fork_after, nonce)?;
        replace_chain(&self.source, self.blocks.clone(), &self.activations)?;
        self.source.set_tip_height(BlockHeight::new(tip));
        self.follow(BlockHeight::new(tip)).await
    }

    async fn follow(&mut self, target_height: BlockHeight) -> Result<(), Box<dyn Error>> {
        let store = self
            .store
            .take()
            .ok_or("the canonical store must be open")?;
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let follower = CanonicalFollower::new(
            &self.source,
            Arc::clone(&self.activations),
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: Some(target_height),
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: None,
            },
            &readiness,
            &cancel,
        );
        self.store = Some(follow_canonical_tip(store, follower).await?);
        Ok(())
    }

    /// Writes the first page of the next retained transition exactly as an
    /// interrupted replay leaves it, after `adjust` edits the progress record,
    /// and returns the last height it wrote.
    fn write_first_page_of_next_transition(
        &self,
        view: &MaterializedViewStore,
        adjust: impl FnOnce(&mut MaterializedViewTransitionProgress),
    ) -> Result<BlockHeight, Box<dyn Error>> {
        self.canonical.write().try_catch_up()?;
        let canonical = self.canonical.read();
        let cursor = view
            .get_chain_event_cursor(BLOCK_SUMMARY_CONSUMER_NAME)?
            .ok_or("the view must have applied an earlier transition")?;
        let retained = *canonical
            .canonical_event_history(CanonicalEventHistoryRequest::new(
                Some(&cursor),
                NonZeroU32::MIN,
            ))?
            .first()
            .ok_or("the replacement must leave a retained transition")?;
        let reverted = retained
            .reverted_range()
            .ok_or("the next transition must be the replacement reorg")?;
        let resulting_epoch = canonical.chain_epoch_at(retained.resulting_epoch_id())?;
        let committed = retained.committed_range();
        if committed.start >= committed.end {
            return Err("an interrupted transition must span more than one height".into());
        }
        let first_page = BlockHeightRange::inclusive(committed.start, committed.start);
        let contexts = CanonicalBlockContextReader::new(&canonical, &self.activations)
            .read_block_commit_contexts(first_page)?;
        drop(canonical);
        let last_written_hash = contexts
            .get(&first_page.end)
            .ok_or("the first page must hydrate its block")?
            .block_hash;
        let event = ChainEvent::ChainReorged {
            reverted: ChainRangeReverted {
                chain_epoch: resulting_epoch,
                block_range: reverted,
            },
            committed: ChainEpochCommitted {
                chain_epoch: resulting_epoch,
                block_range: first_page,
            },
        };
        let chain_cursor = retained.cursor().as_bytes();
        let mut progress = MaterializedViewTransitionProgress {
            target: MaterializedViewTransitionTarget {
                tip: BlockId::new(
                    resulting_epoch.visible_tip_height,
                    resulting_epoch.visible_tip_hash,
                ),
                settled_tip: BlockId::new(
                    resulting_epoch.settled_tip_height,
                    resulting_epoch.settled_tip_hash,
                ),
                chain_cursor: chain_cursor.to_vec(),
            },
            phase: MaterializedViewTransitionPhase::Apply,
            surviving_tip: BlockId::new(first_page.end, last_written_hash),
            next_height: first_page.end.next().ok_or("height overflow")?,
            dirty_from_height: reverted.start.min(committed.start),
            reverted: true,
        };
        adjust(&mut progress);
        let mut constructed = replaying_block_consumers(view)?;
        let mut block_consumers: Vec<&mut dyn BlockKeyedConsumer> = constructed
            .iter_mut()
            .map(|consumer| consumer.as_mut() as &mut dyn BlockKeyedConsumer)
            .collect();
        let mut event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
        view.write_chain_event_page(
            ChainEventDispatchConsumers {
                block_consumers: &mut block_consumers,
                event_consumers: &mut event_consumers,
            },
            ChainEventDispatchInputs {
                chain_epoch: resulting_epoch,
                chain_event: &event,
                chain_cursor: &chain_cursor,
                event_sequence: retained.cursor().event_sequence(),
                settled_tip_height: resulting_epoch.settled_tip_height,
            },
            &contexts,
            ChainEventWriteProgress::Partial(&progress),
        )?;
        Ok(first_page.end)
    }

    /// Writes the first page of a synthetic rebuild toward the current fence,
    /// through `page_end`, exactly as an interrupted expired-cursor recovery
    /// leaves it.
    fn write_first_page_of_synthetic_rebuild(
        &self,
        view: &MaterializedViewStore,
        page_end: BlockHeight,
    ) -> Result<(), Box<dyn Error>> {
        self.canonical.write().try_catch_up()?;
        let canonical = self.canonical.read();
        let epoch = canonical.chain_epoch()?;
        let fence_sequence = canonical.event_fence().chain_event_sequence();
        let first = if view.repair_pending() {
            BlockHeight::new(1)
        } else {
            view.last_materialized_height_ascending(
                zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_INDEX_COLUMN_FAMILY,
            )?
            .and_then(BlockHeight::next)
            .ok_or("the view must hold the baseline")?
        };
        let page = BlockHeightRange::inclusive(first, page_end);
        let contexts = CanonicalBlockContextReader::new(&canonical, &self.activations)
            .read_block_commit_contexts(page)?;
        drop(canonical);
        let survivor_hash = contexts
            .get(&page_end)
            .ok_or("the page must hydrate its last block")?
            .block_hash;
        let chain_cursor = zinder_store::CanonicalEventCursor::at(fence_sequence)?.as_bytes();
        let event = ChainEvent::ChainCommitted {
            committed: ChainEpochCommitted {
                chain_epoch: epoch,
                block_range: page,
            },
        };
        let progress = MaterializedViewTransitionProgress {
            target: MaterializedViewTransitionTarget {
                tip: BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                settled_tip: BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
                chain_cursor: chain_cursor.to_vec(),
            },
            phase: MaterializedViewTransitionPhase::Apply,
            surviving_tip: BlockId::new(page_end, survivor_hash),
            next_height: page_end.next().ok_or("height overflow")?,
            dirty_from_height: first,
            reverted: false,
        };
        let mut constructed = replaying_block_consumers(view)?;
        let mut block_consumers: Vec<&mut dyn BlockKeyedConsumer> = constructed
            .iter_mut()
            .map(|consumer| consumer.as_mut() as &mut dyn BlockKeyedConsumer)
            .collect();
        let mut event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
        view.write_chain_event_page(
            ChainEventDispatchConsumers {
                block_consumers: &mut block_consumers,
                event_consumers: &mut event_consumers,
            },
            ChainEventDispatchInputs {
                chain_epoch: epoch,
                chain_event: &event,
                chain_cursor: &chain_cursor,
                event_sequence: fence_sequence,
                settled_tip_height: epoch.settled_tip_height,
            },
            &contexts,
            ChainEventWriteProgress::Partial(&progress),
        )?;
        Ok(())
    }

    /// Writes the first page of a reorg-window recovery toward the current
    /// fence, through `page_end`, as a recovery that yielded after one page
    /// leaves it.
    fn write_first_page_of_window_recovery(
        &self,
        view: &MaterializedViewStore,
        page_end: BlockHeight,
    ) -> Result<(), Box<dyn Error>> {
        self.canonical.write().try_catch_up()?;
        let canonical = self.canonical.read();
        let epoch = canonical.chain_epoch()?;
        let fence_sequence = canonical.event_fence().chain_event_sequence();
        let durable = view
            .last_materialized_height_ascending(
                zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_INDEX_COLUMN_FAMILY,
            )?
            .ok_or("the view must hold rows")?;
        let revert_from = BlockHeight::new(
            durable
                .value()
                .saturating_sub(self.reorg_window)
                .saturating_add(1)
                .max(1),
        );
        let page = BlockHeightRange::inclusive(revert_from, page_end);
        let contexts = CanonicalBlockContextReader::new(&canonical, &self.activations)
            .read_block_commit_contexts(page)?;
        drop(canonical);
        let survivor_hash = contexts
            .get(&page_end)
            .ok_or("the page must hydrate its last block")?
            .block_hash;
        let chain_cursor = zinder_store::CanonicalEventCursor::at(fence_sequence)?.as_bytes();
        let event = ChainEvent::ChainReorged {
            reverted: ChainRangeReverted {
                chain_epoch: epoch,
                block_range: BlockHeightRange::inclusive(revert_from, durable),
            },
            committed: ChainEpochCommitted {
                chain_epoch: epoch,
                block_range: page,
            },
        };
        let progress = MaterializedViewTransitionProgress {
            target: MaterializedViewTransitionTarget {
                tip: BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                settled_tip: BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
                chain_cursor: chain_cursor.to_vec(),
            },
            phase: MaterializedViewTransitionPhase::Apply,
            surviving_tip: BlockId::new(page_end, survivor_hash),
            next_height: page_end.next().ok_or("height overflow")?,
            dirty_from_height: revert_from,
            reverted: true,
        };
        let mut constructed = replaying_block_consumers(view)?;
        let mut block_consumers: Vec<&mut dyn BlockKeyedConsumer> = constructed
            .iter_mut()
            .map(|consumer| consumer.as_mut() as &mut dyn BlockKeyedConsumer)
            .collect();
        let mut event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
        view.write_chain_event_page(
            ChainEventDispatchConsumers {
                block_consumers: &mut block_consumers,
                event_consumers: &mut event_consumers,
            },
            ChainEventDispatchInputs {
                chain_epoch: epoch,
                chain_event: &event,
                chain_cursor: &chain_cursor,
                event_sequence: fence_sequence,
                settled_tip_height: epoch.settled_tip_height,
            },
            &contexts,
            ChainEventWriteProgress::Partial(&progress),
        )?;
        Ok(())
    }

    /// Prunes every retained transition below the current fence, expiring any
    /// consumer cursor that still names an earlier one.
    fn prune_events_to_fence(&self) -> Result<(), Box<dyn Error>> {
        let store = self
            .store
            .as_ref()
            .ok_or("the canonical store must be open")?;
        store.prune_canonical_events_before(
            store.event_fence().chain_event_sequence(),
            UnixTimestampMillis::new(1_783_933_200_000),
        )?;
        Ok(())
    }

    fn canonical_hashes(&self, through_height: u32) -> BTreeMap<u32, String> {
        self.blocks
            .iter()
            .filter(|(height, _)| height.value() <= through_height)
            .map(|(height, block)| {
                (
                    height.value(),
                    zinder_core::wire::encode_rpc_block_hash_hex(block.hash),
                )
            })
            .collect()
    }
}

fn open_secondary(
    store_path: &Path,
    temporary_path: &Path,
    activations: &NetworkUpgradeActivations,
    reorg_window: u32,
) -> Result<RocksDbCanonicalSecondary, Box<dyn Error>> {
    Ok(RocksDbCanonicalSecondary::open_ready(
        store_path,
        temporary_path.join("canonical-secondary"),
        activations,
        zinder_store::CanonicalStoreRequirements::for_blob_retention(
            zinder_store::RawBlobRetention::None,
        ),
        CanonicalReorgPolicy::new(reorg_window)?,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}

/// Serves one prepared chain and its checkpoints, without a node.
fn static_chain_source(
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    activations: &NetworkUpgradeActivations,
) -> Result<MockNodeSource, Box<dyn Error>> {
    let checkpoints = chain_checkpoints(&blocks, activations)?;
    let source = MockNodeSource::from_blocks(blocks.into_values())
        .with_checkpoints(checkpoints.into_values());
    source.set_tip_height(BlockHeight::new(CHAIN_TIP_HEIGHT));
    Ok(source)
}

/// Replaces the chain `source` serves, as a node reorganizing would.
fn replace_chain(
    source: &MockNodeSource,
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    activations: &NetworkUpgradeActivations,
) -> Result<(), Box<dyn Error>> {
    source.replace_checkpoints(chain_checkpoints(&blocks, activations)?.into_values());
    source.replace_blocks(blocks.into_values());
    Ok(())
}

fn chain_checkpoints(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    activations: &NetworkUpgradeActivations,
) -> Result<BTreeMap<BlockHeight, CommitmentTreeCheckpoint>, Box<dyn Error>> {
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        activations,
    )?;
    let mut checkpoints = BTreeMap::new();
    for (height, block) in blocks {
        accumulator.append_block_commitments(*height, &[], &[], &[])?;
        checkpoints.insert(
            *height,
            CommitmentTreeCheckpoint::new(
                BlockId::new(*height, block.hash),
                block.block_time_seconds,
                accumulator.validated_frontiers()?,
            ),
        );
    }
    Ok(checkpoints)
}

fn chained_blocks(
    tip_height: u32,
    time_nonce: u8,
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn Error>> {
    let fixture = fixture_source_block()?;
    let mut parent_hash = Network::ZcashRegtest.genesis_hash();
    let mut blocks = BTreeMap::new();
    for height in 1..=tip_height {
        let block = chained_block(
            &fixture,
            BlockHeight::new(height),
            parent_hash,
            if height > BASELINE_TIP_HEIGHT {
                time_nonce
            } else {
                0
            },
        )?;
        parent_hash = block.hash;
        blocks.insert(block.height, block);
    }
    Ok(blocks)
}

/// Returns a chain whose heights above `fork_after` carry `nonce`, so it shares
/// every block through `fork_after` with the baseline chain.
fn forked_blocks(
    tip_height: u32,
    fork_after: u32,
    nonce: u8,
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn Error>> {
    let fixture = fixture_source_block()?;
    let mut parent_hash = Network::ZcashRegtest.genesis_hash();
    let mut blocks = BTreeMap::new();
    for height in 1..=tip_height {
        let block = chained_block(
            &fixture,
            BlockHeight::new(height),
            parent_hash,
            if height > fork_after { nonce } else { 0 },
        )?;
        parent_hash = block.hash;
        blocks.insert(block.height, block);
    }
    Ok(blocks)
}

fn chained_block(
    fixture: &SourceBlock,
    height: BlockHeight,
    parent_hash: BlockHash,
    time_nonce: u8,
) -> Result<SourceBlock, Box<dyn Error>> {
    let mut raw_block_bytes = fixture.raw_block_bytes.clone();
    raw_block_bytes
        .get_mut(SERIALIZED_HEADER_PARENT_OFFSET..SERIALIZED_HEADER_PARENT_END)
        .ok_or("fixture block is too short to carry a parent hash")?
        .copy_from_slice(&parent_hash.as_bytes());
    let block_time = raw_block_bytes
        .get_mut(SERIALIZED_HEADER_TIME_OFFSET)
        .ok_or("fixture block is too short to carry a block time")?;
    *block_time = block_time.wrapping_add(time_nonce);
    let coinbase_height_opcode = raw_block_bytes
        .get_mut(COINBASE_HEIGHT_OPCODE_OFFSET)
        .ok_or("fixture block is too short to carry a coinbase height")?;
    *coinbase_height_opcode = 0x50_u8.saturating_add(u8::try_from(height.value())?);
    Ok(SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        height,
        recompute_block_merkle_root(&raw_block_bytes)?,
    )?)
}

fn block_at(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    height: u32,
) -> Result<&SourceBlock, Box<dyn Error>> {
    blocks
        .get(&BlockHeight::new(height))
        .ok_or_else(|| format!("the chain must contain height {height}").into())
}

fn block_id(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    height: u32,
) -> Result<BlockId, Box<dyn Error>> {
    Ok(BlockId::new(
        BlockHeight::new(height),
        block_at(blocks, height)?.hash,
    ))
}

fn open_with_old_block_summary(
    root: &Path,
    options: MaterializedViewStoreOptions,
) -> Result<MaterializedViewStore, Box<dyn Error>> {
    use zinder_materialized_views::{
        BLOCK_SUMMARY_SCHEMA, MaterializedViewConsumerSchema, TRANSPARENT_OUTPOINT_SPEND_SCHEMA,
    };
    const OLD: &[MaterializedViewConsumerSchema] = &[TRANSPARENT_OUTPOINT_SPEND_SCHEMA, {
        let mut old = BLOCK_SUMMARY_SCHEMA;
        old.schema_version = 0;
        old
    }];
    Ok(MaterializedViewStore::open(
        root,
        MaterializedViewStoreOptions {
            consumers: OLD,
            ..options
        },
    )?)
}

// A v1 binary without scoped repair support admits only an unjournaled header.
fn check_previous_reader(
    path: &Path,
    expected: Result<u16, zinder_store::StoreAdmissionError>,
) -> Result<(), Box<dyn Error>> {
    let families = rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), path)?;
    let opened = zinder_store::open_bounded_rocksdb_read_only_probe(
        path,
        &families,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let header = zinder_store::StoreHeader {
        identity: zinder_materialized_views::MATERIALIZED_VIEW_STORE_SUBDIR.as_bytes(),
        schema_version: 1,
        compat_floor: 1,
    };
    let admission = header.admit_rocksdb(&opened.db, |source| {
        zinder_materialized_views::MaterializedViewStoreError::Open {
            path: path.to_owned(),
            source,
        }
    });
    match admission {
        Ok(version) => assert_eq!(expected, Ok(version)),
        Err(zinder_materialized_views::MaterializedViewStoreError::Header(reason)) => {
            assert_eq!(expected, Err(reason));
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn assert_first_repair_page(store: &MaterializedViewStore) {
    assert!(matches!(
        store.check_consumer_ready(BLOCK_SUMMARY_CONSUMER_NAME),
        Err(
            zinder_materialized_views::MaterializedViewStoreError::ConsumerRebuilding {
                consumer: "block_summary",
                applied_height: Some(1),
                target_height: Some(BASELINE_TIP_HEIGHT),
            }
        )
    ));
}

#[tokio::test]
async fn a_changed_block_view_rejoins_replay_without_rewriting_the_spend_view()
-> Result<(), Box<dyn Error>> {
    use zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME;
    let mut harness = CanonicalHarness::baseline().await?;
    let directory = TempDir::new()?;
    let root = MaterializedViewStore::path_for_canonical(directory.path());
    let budget = RocksDbResourceBudget::for_local_tests();
    let options = MaterializedViewStoreOptions {
        rocksdb_resource_budget: budget,
        ..Default::default()
    };
    let original = open_with_old_block_summary(&root, options)?;
    harness.tailer(&original).catch_up()?;
    let spend = original
        .consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        .ok_or("missing spend checkpoint")?;
    let cursor = original.get_chain_event_cursor(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?;
    drop(original);
    let policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let open_writer = || {
        zinder_materializer::open_primary_materialized_view_store(directory.path(), budget, policy)
    };
    let writer = open_writer()?;
    assert_eq!(
        writer.get_chain_event_cursor(BLOCK_SUMMARY_CONSUMER_NAME)?,
        None
    );
    let repair = writer.rebuilding_views().ok_or("no scoped replay")?;
    harness.write_first_page_of_synthetic_rebuild(&repair, BlockHeight::new(1))?;
    assert!(writer.chain_event_transition()?.is_none());
    assert_first_repair_page(&writer);
    drop(repair);
    drop(writer);
    check_previous_reader(
        &root,
        Err(zinder_store::StoreAdmissionError::MigrationInProgress),
    )?;
    let writer = open_writer()?;
    let reader = MaterializedViewStore::open_explorer_views_secondary(
        &root,
        directory.path().join("reader"),
        options,
    )?;
    assert!(reader.has_consumer(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME));
    assert!(!reader.has_consumer(BLOCK_SUMMARY_CONSUMER_NAME));
    assert_first_repair_page(&reader);
    reader.check_consumer_ready(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?;
    assert_eq!(
        reader.consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?,
        Some(spend)
    );
    harness.tailer(&writer).catch_up()?;
    reader.try_catch_up()?;
    reader.check_consumer_ready(BLOCK_SUMMARY_CONSUMER_NAME)?;
    assert_eq!(
        reader.consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?,
        Some(spend)
    );
    assert_eq!(
        reader.get_chain_event_cursor(BLOCK_SUMMARY_CONSUMER_NAME)?,
        cursor
    );
    assert_eq!(
        block_summary_hashes(&reader, BASELINE_TIP_HEIGHT)?,
        harness.canonical_hashes(BASELINE_TIP_HEIGHT)
    );
    check_previous_reader(&root, Ok(1))?;
    harness.follow_to_tip().await?;
    harness.tailer(&writer).catch_up()?;
    reader.try_catch_up()?;
    assert_eq!(
        block_summary_hashes(&reader, CHAIN_TIP_HEIGHT)?,
        harness.canonical_hashes(CHAIN_TIP_HEIGHT)
    );
    Ok(())
}

#[tokio::test]
async fn displaced_repair_page_restarts_without_stopping_shared_replay()
-> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let directory = TempDir::new()?;
    let root = MaterializedViewStore::path_for_canonical(directory.path());
    let options = MaterializedViewStoreOptions {
        rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
        ..Default::default()
    };
    let original = open_with_old_block_summary(&root, options)?;
    harness.tailer(&original).catch_up()?;
    drop(original);
    let writer = MaterializedViewStore::repair_explorer_views(&root, options)?;
    let repair = writer.rebuilding_views().ok_or("missing repair")?;
    harness.write_first_page_of_synthetic_rebuild(&repair, BlockHeight::new(3))?;
    drop(repair);
    harness.reorg_to(6, 2, 1).await?;
    harness.tailer(&writer).catch_up()?;
    assert!(writer.replay_stop()?.is_none());
    assert!(!writer.repair_pending());
    assert_eq!(
        block_summary_hashes(&writer, 6)?,
        harness.canonical_hashes(6)
    );
    let spend = writer
        .consumer_state(zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        .ok_or("missing surviving spend view")?;
    assert_eq!(spend.tip_height, BlockHeight::new(6));
    Ok(())
}

#[tokio::test]
async fn stale_replay_gate_cannot_publish_or_prune_while_a_transition_is_partial()
-> Result<(), Box<dyn Error>> {
    use zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME;
    use zinder_store::DerivedStoreRebuild;
    let mut harness = CanonicalHarness::baseline().await?;
    harness.follow_to_tip().await?;
    let (_dir, old) = view_store()?;
    let root = old.storage_path().to_owned();
    drop(old);
    let rebuild = DerivedStoreRebuild::begin(&root, &root)?;
    let staging = rebuild.staging_path().to_owned();
    let writer = MaterializedViewStore::open_explorer_views(
        &staging,
        MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        },
    )?;
    harness.tailer(&writer).catch_up()?;
    let epoch = harness.canonical.read().chain_epoch()?;
    assert!(writer.replay_complete_at(&epoch)?);
    assert!(MaterializedViewStore::ready_for_prune(&staging)?);
    // A reorg can return to the same block in a later epoch. Only the epoch
    // distinguishes these two checkpoints after the ready notification.
    let checkpoint = writer
        .consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        .ok_or("missing replay checkpoint")?;
    let mut stale = checkpoint;
    stale.chain_epoch_id = zinder_core::ChainEpochId::new(1);
    assert_ne!(stale.chain_epoch_id, checkpoint.chain_epoch_id);
    writer.put_consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME, stale)?;
    let rebuild = writer
        .try_publish_rebuild(rebuild, &epoch)?
        .ok_or("published a stale epoch with the same tip")?;
    assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
    assert!(!writer.replay_complete_at(&epoch)?);
    writer.put_consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME, checkpoint)?;
    assert!(writer.replay_complete_at(&epoch)?);
    harness.replace_tip().await?;
    harness.write_first_page_of_next_transition(&writer, |_| {})?;
    let partial = writer
        .chain_event_transition()?
        .ok_or("missing transition")?;
    let replacement = harness.canonical.read().chain_epoch()?;
    let partial_epoch = zinder_core::ChainEpoch {
        visible_tip_height: partial.surviving_tip.height,
        visible_tip_hash: partial.surviving_tip.hash,
        ..replacement
    };
    assert!(!MaterializedViewStore::ready_for_prune(&staging)?);
    let rebuild = writer
        .try_publish_rebuild(rebuild, &partial_epoch)?
        .ok_or("published a partial transition")?;
    assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
    harness.tailer(&writer).catch_up()?;
    let rebuild = writer
        .try_publish_rebuild(rebuild, &partial_epoch)?
        .ok_or("published against a stale fence")?;
    assert!(writer.try_publish_rebuild(rebuild, &replacement)?.is_none());
    assert_eq!(DerivedStoreRebuild::active_path(&root)?, staging);
    assert!(MaterializedViewStore::ready_for_prune(&staging)?);
    writer.record_replay_stop(MaterializedViewReplayStop::TransitionReplaced)?;
    assert!(!MaterializedViewStore::ready_for_prune(&staging)?);
    assert!(
        DerivedStoreRebuild::prune(&root, |active| {
            MaterializedViewStore::ready_for_prune(active).map_err(std::io::Error::other)
        })
        .is_err()
    );
    assert!(root.join("CURRENT").exists());
    Ok(())
}

#[tokio::test]
async fn shared_replay_advances_between_scoped_repair_pages() -> Result<(), Box<dyn Error>> {
    use zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME;
    let mut harness = CanonicalHarness::baseline().await?;
    let directory = TempDir::new()?;
    let root = directory.path();
    let options = MaterializedViewStoreOptions {
        rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
        ..Default::default()
    };
    let original = open_with_old_block_summary(root, options)?;
    harness.tailer(&original).catch_up()?;
    drop(original);
    assert!(MaterializedViewStore::ready_for_prune(root).is_err());
    let writer = MaterializedViewStore::repair_explorer_views(root, options)?;
    let mut tailer = harness.tailer(&writer);
    tailer.config.replay_batch_blocks = NonZeroU32::MIN;
    tailer.config.min_replay_batch_blocks = NonZeroU32::MIN;
    tailer.catch_up()?;
    assert!(writer.repair_pending());
    assert!(!MaterializedViewStore::ready_for_prune(root)?);
    harness.follow_to_tip().await?;
    tailer.catch_up()?;
    assert!(writer.repair_pending());
    let spend = writer
        .consumer_state(TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        .ok_or("matching view did not advance")?;
    assert_eq!(spend.tip_height, BlockHeight::new(CHAIN_TIP_HEIGHT));
    for _ in 0..CHAIN_TIP_HEIGHT {
        tailer.catch_up()?;
    }
    assert!(MaterializedViewStore::ready_for_prune(root)?);
    assert_eq!(
        block_summary_hashes(&writer, CHAIN_TIP_HEIGHT)?,
        harness.canonical_hashes(CHAIN_TIP_HEIGHT)
    );
    Ok(())
}
