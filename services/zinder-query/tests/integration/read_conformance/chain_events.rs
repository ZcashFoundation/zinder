//! Conformance cases for the visible and settled chain event streams of
//! [`CanonicalReader`].
//!
//! Each case checks both families. A settled event commits exactly the
//! blocks settled since the settled event before it, so every engine's
//! settled stream ends each range at the settled tip it reports and never
//! names a block above it.

use std::num::NonZeroU32;

use eyre::{ensure, eyre};
use zinder_core::BlockHeight;
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::{
    ChainEvent, ChainEventEnvelope, ChainEventStreamFamily, EventStreamStartPosition,
    RawBlobRetention, StreamCursorTokenV1, chain_event_family_tip,
};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::{
    ReaderHarness,
    canonical::{MANY_EVENTS, TIP, block_id, chain, committed_range, range, with_coinbases},
};

/// Settled tip of the baselines below their visible tip.
const SETTLED: u32 = 3;

pub(crate) async fn the_settled_stream_begins_with_the_settled_baseline_prefix<H: ReaderHarness>()
-> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;

    let visible = history(&reader, None, ChainEventStreamFamily::Visible).await?;
    let [visible_baseline] = visible.as_slice() else {
        return Err(eyre!("expected only the visible baseline, got {visible:?}"));
    };
    assert_eq!(committed_range(visible_baseline)?, range(1, TIP));
    let settled = history(&reader, None, ChainEventStreamFamily::Settled).await?;
    let [settled_baseline] = settled.as_slice() else {
        return Err(eyre!("expected only the settled baseline, got {settled:?}"));
    };
    assert_eq!(committed_range(settled_baseline)?, range(1, SETTLED));
    assert_eq!(
        settled_baseline.event_sequence,
        visible_baseline.event_sequence
    );
    assert_eq!(settled_baseline.chain_epoch, visible_baseline.chain_epoch);
    assert_settled_ranges(&settled, &reader)?;

    let earliest = reader
        .resolve_wallet_chain_event_stream_start(
            EventStreamStartPosition::EarliestRetained,
            ChainEventStreamFamily::Settled,
        )
        .await?;
    assert_eq!(earliest.family, ChainEventStreamFamily::Settled);
    assert_eq!(
        history(&reader, earliest.cursor, earliest.family).await?,
        settled
    );
    let tail = reader
        .resolve_wallet_chain_event_stream_start(
            EventStreamStartPosition::LiveTail,
            ChainEventStreamFamily::Settled,
        )
        .await?;
    ensure!(tail.cursor.is_some(), "a live tail resumes after an event");
    assert!(
        history(&reader, tail.cursor, tail.family).await?.is_empty(),
        "the settled live tail resumes after the baseline"
    );
    assert!(
        history(
            &reader,
            Some(settled_baseline.cursor.clone()),
            ChainEventStreamFamily::Settled
        )
        .await?
        .is_empty(),
        "nothing settles after the settled baseline"
    );
    Ok(())
}

pub(crate) async fn a_stationary_settled_tip_adds_no_settled_event<H: ReaderHarness>()
-> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None).extend_blocks(3);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP))
            .with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let tail = harness
        .canonical_reader()?
        .resolve_wallet_chain_event_stream_start(
            EventStreamStartPosition::LiveTail,
            ChainEventStreamFamily::Settled,
        )
        .await?;
    for _ in 0..2 {
        harness.append_live_block(&chain, block_id(&chain, SETTLED)?)?;
    }

    let held = harness.canonical_reader()?;
    assert_eq!(
        held.chain_epoch().visible_tip_height,
        BlockHeight::new(TIP + 2)
    );
    assert_eq!(
        held.chain_epoch().settled_tip_height,
        BlockHeight::new(SETTLED)
    );
    assert_eq!(
        history(&held, None, ChainEventStreamFamily::Visible)
            .await?
            .len(),
        3
    );
    let settled = history(&held, None, ChainEventStreamFamily::Settled).await?;
    let [baseline] = settled.as_slice() else {
        return Err(eyre!("a held settled tip adds no settled event"));
    };
    assert_eq!(committed_range(baseline)?, range(1, SETTLED));
    // The settled live tail adds no commit while the settled tip holds, and
    // moves its cursor past the visible commits it read.
    let idle = history(&held, tail.cursor.clone(), tail.family).await?;
    let [step] = idle.as_slice() else {
        return Err(eyre!("expected one cursor-only step, got {idle:?}"));
    };
    assert_eq!(step.event, ChainEvent::CursorAdvanced);
    assert_eq!(step.event_sequence, 3);
    assert_eq!(step.chain_epoch, held.chain_epoch());
    let idle_cursor = step.cursor.clone();

    harness.append_live_block(&chain, block_id(&chain, TIP + 2)?)?;
    let advanced = harness.canonical_reader()?;
    let settled = history(&advanced, None, ChainEventStreamFamily::Settled).await?;
    let [_, advance] = settled.as_slice() else {
        return Err(eyre!("expected the settled baseline and one advance"));
    };
    assert_eq!(committed_range(advance)?, range(SETTLED + 1, TIP + 2));
    assert_eq!(advance.chain_epoch, advanced.chain_epoch());
    assert_eq!(advance.event_sequence, 4);
    assert_settled_ranges(&settled, &advanced)?;
    assert_eq!(
        history(&advanced, tail.cursor, tail.family).await?,
        std::slice::from_ref(advance)
    );
    // Resuming from the cursor-only step skips nothing.
    assert_eq!(
        history(&advanced, Some(idle_cursor), tail.family).await?,
        std::slice::from_ref(advance)
    );
    // A one-event page reads past the held transitions to the next advance.
    assert_eq!(
        one_event_pages(&advanced, ChainEventStreamFamily::Settled).await?,
        settled
    );
    Ok(())
}

pub(crate) async fn settlement_advancing_over_a_reorg_commits_the_replacement_blocks<
    H: ReaderHarness,
>() -> eyre::Result<()> {
    let replaced_height = TIP - 1;
    // The writer archives each block a reorg displaces, which must start
    // with a coinbase.
    let chain = with_coinbases(chain(RawBlobRetention::None), replaced_height..=TIP)?;
    let replacement_chain = chain
        .fork_at(BlockHeight::new(replaced_height))?
        .extend_blocks(2);
    let advancing_chain = replacement_chain.clone().extend_blocks(1);
    let settled = replaced_height - 2;
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(settled)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = harness.canonical_reader()?;
    let settled_tail = before
        .resolve_wallet_chain_event_stream_start(
            EventStreamStartPosition::LiveTail,
            ChainEventStreamFamily::Settled,
        )
        .await?;
    let visible_tail = before
        .resolve_wallet_chain_event_stream_start(
            EventStreamStartPosition::LiveTail,
            ChainEventStreamFamily::Visible,
        )
        .await?;
    let settled_before = history(&before, None, ChainEventStreamFamily::Settled).await?;

    harness.replace_live_blocks(&replacement_chain, BlockHeight::new(replaced_height))?;
    harness.append_live_block(&advancing_chain, block_id(&replacement_chain, TIP)?)?;
    let after = harness.canonical_reader()?;
    assert_eq!(
        after.chain_epoch().settled_tip_hash,
        block_id(&replacement_chain, TIP)?.hash
    );

    let settled_events = history(&after, None, ChainEventStreamFamily::Settled).await?;
    let [baseline, advance] = settled_events.as_slice() else {
        return Err(eyre!(
            "the reorg settles nothing, so expected the baseline and one advance, got {settled_events:?}"
        ));
    };
    assert_eq!(committed_range(baseline)?, range(1, settled));
    assert_eq!(committed_range(advance)?, range(settled + 1, TIP));
    assert_eq!(advance.event_sequence, 3);
    assert_eq!(advance.chain_epoch, after.chain_epoch());
    assert_settled_ranges(&settled_events, &after)?;
    // Settled cursors anchor on blocks the reorg kept, so the baseline event
    // and its cursor are unchanged, and cursors issued before the reorg
    // resume.
    assert_eq!(settled_before.as_slice(), std::slice::from_ref(baseline));
    for cursor in [settled_tail.cursor, Some(baseline.cursor.clone())] {
        assert_eq!(
            history(&after, cursor, ChainEventStreamFamily::Settled).await?,
            std::slice::from_ref(advance)
        );
    }
    assert!(
        history(
            &after,
            Some(advance.cursor.clone()),
            ChainEventStreamFamily::Settled
        )
        .await?
        .is_empty(),
        "the advance's cursor anchors on the settled replacement block"
    );

    let visible = history(&after, visible_tail.cursor, visible_tail.family).await?;
    let [reorg, commit] = visible.as_slice() else {
        return Err(eyre!("expected the reorg and the append, got {visible:?}"));
    };
    assert!(
        matches!(reorg.event, ChainEvent::ChainReorged { .. }),
        "the visible stream serves the replacement as a reorg, got {:?}",
        reorg.event
    );
    assert_eq!(committed_range(commit)?, range(TIP + 1, TIP + 1));
    assert_eq!(commit.event_sequence, advance.event_sequence);
    Ok(())
}

/// A resume point captured before an append and a replacement hands each
/// change to its family's stream exactly once.
pub(crate) async fn a_resume_point_delivers_each_later_change_exactly_once<H: ReaderHarness>()
-> eyre::Result<()> {
    let replaced_height = TIP - 1;
    let settled = replaced_height - 2;
    let chain = with_coinbases(
        chain(RawBlobRetention::None).extend_blocks(1),
        replaced_height..=TIP + 1,
    )?;
    let replacement_chain = chain
        .fork_at(BlockHeight::new(replaced_height))?
        .extend_blocks(3);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP))
            .with_settled_tip(BlockHeight::new(settled)),
        &sample_regtest_upgrade_activations(),
    )?;
    let captured = harness.canonical_reader()?;
    let mut points = Vec::new();
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let point = captured.wallet_chain_event_resume_point(family).await?;
        assert_eq!(point.chain_epoch, captured.chain_epoch());
        assert_eq!(
            point.through_block,
            chain_event_family_tip(point.chain_epoch, family)
        );
        // The point resumes where a live tail on the same admission does.
        let tail = captured
            .resolve_wallet_chain_event_stream_start(EventStreamStartPosition::LiveTail, family)
            .await?;
        assert_eq!(tail.cursor.as_ref(), Some(&point.resume_cursor));
        points.push((family, point));
    }

    // Before anyone subscribes, the writer appends a block that settles one
    // more, then replaces every unsettled block.
    harness.append_live_block(&chain, block_id(&chain, settled + 1)?)?;
    harness.replace_live_blocks(&replacement_chain, BlockHeight::new(replaced_height))?;
    let subscribed = harness.canonical_reader()?;

    for (family, point) in points {
        let delivered = drain(&subscribed, point.resume_cursor, family).await?;
        assert_eq!(sequences(&delivered), [2, 3], "{family:?}");
        let [append, replacement] = delivered.as_slice() else {
            return Err(eyre!("expected two {family:?} events, got {delivered:?}"));
        };
        match family {
            ChainEventStreamFamily::Visible => {
                assert_eq!(committed_range(append)?, range(TIP + 1, TIP + 1));
                let ChainEvent::ChainReorged {
                    reverted,
                    committed,
                } = &replacement.event
                else {
                    return Err(eyre!("expected a reorg, got {:?}", replacement.event));
                };
                assert_eq!(reverted.block_range.start.value(), replaced_height);
                assert_eq!(committed.block_range, range(replaced_height, TIP + 1));
            }
            ChainEventStreamFamily::Settled => {
                // The settled stream continues right after the point's block,
                // and the replacement above the settled tip only moves the
                // cursor.
                assert_eq!(
                    committed_range(append)?,
                    range(point.through_block.height.value() + 1, settled + 1)
                );
                assert_eq!(replacement.event, ChainEvent::CursorAdvanced);
            }
        }
        assert_eq!(replacement.chain_epoch, subscribed.chain_epoch());
    }
    Ok(())
}

/// A cursor from a store that a rebuild replaced is refused, never resumed
/// from the rebuilt store's history.
pub(crate) async fn a_cursor_from_a_replaced_store_is_refused<H: ReaderHarness>() -> eyre::Result<()>
{
    let chain = chain(RawBlobRetention::None);
    let baseline = CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED));
    let activations = sample_regtest_upgrade_activations();
    let mut original = H::publish(&baseline, &activations)?;
    // The rebuilt store holds the same chain under the same event numbers,
    // so only its lineage tells it apart.
    let mut rebuilt = H::publish(&baseline, &activations)?;
    let original_reader = original.canonical_reader()?;
    let rebuilt_reader = rebuilt.canonical_reader()?;
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let point = original_reader
            .wallet_chain_event_resume_point(family)
            .await?;
        let rebuilt_point = rebuilt_reader
            .wallet_chain_event_resume_point(family)
            .await?;
        assert_eq!(rebuilt_point.through_block, point.through_block);
        assert_ne!(rebuilt_point.store_lineage_id, point.store_lineage_id);

        assert_store_replaced(
            history(&rebuilt_reader, Some(point.resume_cursor.clone()), family)
                .await
                .map(drop),
        )?;
        assert_store_replaced(
            rebuilt_reader
                .resolve_wallet_chain_event_stream_start(
                    EventStreamStartPosition::AfterCursor(point.resume_cursor),
                    family,
                )
                .await
                .map(drop),
        )?;
    }
    Ok(())
}

pub(crate) async fn pruning_keeps_settled_ranges_and_expires_older_cursors<H: ReaderHarness>()
-> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None).extend_blocks(3);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP))
            .with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    for settled_tip in [SETTLED, TIP + 1, TIP + 3] {
        harness.append_live_block(&chain, block_id(&chain, settled_tip)?)?;
    }
    let before = harness.canonical_reader()?;
    let visible = history(&before, None, ChainEventStreamFamily::Visible).await?;
    let settled = history(&before, None, ChainEventStreamFamily::Settled).await?;
    assert_eq!(sequences(&visible), [1, 2, 3, 4]);
    assert_eq!(sequences(&settled), [1, 3, 4]);
    assert_settled_ranges(&settled, &before)?;

    let floor = 3;
    harness.prune_chain_events_before(floor)?;
    let after = harness.canonical_reader()?;
    // The pruned event before the first retained one settled nothing, so
    // that event's range still starts above the settled tip of event 1.
    assert_eq!(
        history(&after, None, ChainEventStreamFamily::Settled).await?,
        settled.get(1..).unwrap_or_default()
    );
    assert_eq!(
        history(&after, None, ChainEventStreamFamily::Visible).await?,
        visible.get(2..).unwrap_or_default()
    );
    for (family, events) in [
        (ChainEventStreamFamily::Visible, &visible),
        (ChainEventStreamFamily::Settled, &settled),
    ] {
        let first = events
            .first()
            .ok_or_else(|| eyre!("the history must not be empty"))?;
        assert_expired(
            history(&after, Some(first.cursor.clone()), family).await,
            first.event_sequence,
            floor,
        )?;
    }
    let settled_resume = settled
        .get(1)
        .ok_or_else(|| eyre!("expected a retained settled event"))?;
    assert_eq!(
        history(
            &after,
            Some(settled_resume.cursor.clone()),
            ChainEventStreamFamily::Settled
        )
        .await?,
        settled.get(2..).unwrap_or_default()
    );
    Ok(())
}

pub(crate) async fn chain_event_cursors_resume_on_a_second_reader<H: ReaderHarness>()
-> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None).extend_blocks(2);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP))
            .with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    harness.append_live_block(&chain, block_id(&chain, SETTLED)?)?;
    let first = harness.canonical_reader()?;
    let mut tails = Vec::new();
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let start = first
            .resolve_wallet_chain_event_stream_start(EventStreamStartPosition::LiveTail, family)
            .await?;
        tails.push((history(&first, None, family).await?, start));
    }

    harness.append_live_block(&chain, block_id(&chain, TIP + 2)?)?;
    let second = harness.canonical_reader()?;
    for (served_first, tail) in tails {
        let served_second = history(&second, None, tail.family).await?;
        ensure!(
            served_second.len() == served_first.len() + 1,
            "the second reader serves one more {:?} event",
            tail.family
        );
        assert_eq!(
            served_second.get(..served_first.len()),
            Some(&served_first[..])
        );
        for (index, event) in served_first.iter().enumerate() {
            assert_eq!(
                history(&second, Some(event.cursor.clone()), tail.family).await?,
                served_second.get(index + 1..).unwrap_or_default(),
                "a cursor from the first reader resumes on the second"
            );
        }
        assert_eq!(
            history(&second, tail.cursor, tail.family).await?,
            served_second.get(served_first.len()..).unwrap_or_default()
        );
        if tail.family == ChainEventStreamFamily::Settled {
            assert_settled_ranges(&served_second, &second)?;
        }
    }
    Ok(())
}

pub(crate) async fn a_resume_across_a_prune_expires_or_delivers_contiguous_events<
    H: ReaderHarness,
>() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None).extend_blocks(3);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(TIP)),
        &sample_regtest_upgrade_activations(),
    )?;
    for height in TIP + 1..=TIP + 3 {
        harness.append_live_block(&chain, block_id(&chain, height)?)?;
    }
    let pinned = harness.canonical_reader()?;
    let mut served = Vec::new();
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let events = history(&pinned, None, family).await?;
        assert_eq!(sequences(&events), [1, 2, 3, 4]);
        served.push((family, events));
    }

    let floor = 3;
    harness.prune_chain_events_before(floor)?;
    let current = harness.canonical_reader()?;
    for (family, events) in served {
        let first = events
            .first()
            .ok_or_else(|| eyre!("the history must not be empty"))?;
        // A reader admitted before the prune either refuses the pruned
        // position or serves every event after it, never a gap.
        match history(&pinned, Some(first.cursor.clone()), family).await {
            Ok(resumed) => assert_eq!(resumed, events.get(1..).unwrap_or_default()),
            expired => assert_expired(expired, first.event_sequence, floor)?,
        }
        assert_expired(
            history(&current, Some(first.cursor.clone()), family).await,
            first.event_sequence,
            floor,
        )?;
    }
    Ok(())
}

async fn history(
    reader: &impl CanonicalReader,
    cursor: Option<StreamCursorTokenV1>,
    family: ChainEventStreamFamily,
) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
    reader
        .wallet_chain_event_history(cursor, family, MANY_EVENTS)
        .await
}

/// Reads the whole `family` stream one event per page.
async fn one_event_pages(
    reader: &impl CanonicalReader,
    family: ChainEventStreamFamily,
) -> eyre::Result<Vec<ChainEventEnvelope>> {
    let mut paged = Vec::new();
    let mut cursor = None;
    loop {
        let page = reader
            .wallet_chain_event_history(cursor, family, NonZeroU32::MIN)
            .await?;
        ensure!(page.len() <= 1, "a page must hold at most its bound");
        let Some(event) = page.into_iter().next() else {
            return Ok(paged);
        };
        cursor = Some(event.cursor.clone());
        paged.push(event);
    }
}

/// Reads `family` after `cursor` page by page until a page comes back empty.
async fn drain(
    reader: &impl CanonicalReader,
    mut cursor: StreamCursorTokenV1,
    family: ChainEventStreamFamily,
) -> eyre::Result<Vec<ChainEventEnvelope>> {
    let mut delivered: Vec<ChainEventEnvelope> = Vec::new();
    loop {
        let page = history(reader, Some(cursor), family).await?;
        let Some(last) = page.last() else {
            return Ok(delivered);
        };
        ensure!(
            page.first().map(|event| event.event_sequence)
                > delivered.last().map(|event| event.event_sequence),
            "a page must start after the page before it"
        );
        cursor = last.cursor.clone();
        delivered.extend(page);
    }
}

fn assert_store_replaced(outcome: Result<(), StorageReadError>) -> eyre::Result<()> {
    match outcome {
        Err(StorageReadError::ChainEventStoreReplaced { .. }) => Ok(()),
        other => Err(eyre!(
            "a cursor from a replaced store must be refused as replaced, got {other:?}"
        )),
    }
}

fn sequences(events: &[ChainEventEnvelope]) -> Vec<u64> {
    events.iter().map(|event| event.event_sequence).collect()
}

/// Requires each settled event to commit the blocks above the settled event
/// before it through its own settled tip, never above `reader`'s.
fn assert_settled_ranges(
    events: &[ChainEventEnvelope],
    reader: &impl CanonicalReader,
) -> eyre::Result<()> {
    let mut previous_end: Option<BlockHeight> = None;
    for event in events {
        let committed = committed_range(event)?;
        assert_eq!(committed.end, event.settled_tip_height);
        assert_eq!(
            event.settled_tip_height,
            event.chain_epoch.settled_tip_height
        );
        assert!(committed.end <= reader.chain_epoch().settled_tip_height);
        if let Some(previous_end) = previous_end {
            assert_eq!(Some(committed.start), previous_end.next());
        }
        previous_end = Some(committed.end);
    }
    Ok(())
}

fn assert_expired(
    outcome: Result<Vec<ChainEventEnvelope>, StorageReadError>,
    expected_event_sequence: u64,
    expected_floor: u64,
) -> eyre::Result<()> {
    match outcome {
        Err(StorageReadError::ChainEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        }) => {
            assert_eq!(event_sequence, expected_event_sequence);
            assert_eq!(oldest_retained_sequence, expected_floor);
            Ok(())
        }
        other => Err(eyre!(
            "a cursor whose next event was pruned must be expired, got {other:?}"
        )),
    }
}
