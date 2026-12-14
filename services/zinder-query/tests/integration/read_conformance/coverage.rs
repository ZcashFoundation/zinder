//! Conformance cases for the coverage a [`CanonicalReader`] admits: the
//! sealed tip and the chain event floor.
//!
//! A served response states its coverage from these two accessors, so every
//! engine must answer them from the fence it admitted, however the writer
//! moves on.

use zinder_core::{BlockHeight, BlockId, Network};
use zinder_query::CanonicalReader;
use zinder_store::{
    CanonicalReorgPolicy, ChainEventStreamFamily, DEFAULT_SETTLED_SEGMENT_BLOCKS, RawBlobRetention,
};
use zinder_testkit::{CanonicalBaseline, ChainFixture, sample_regtest_upgrade_activations};

use super::{
    ReaderHarness,
    canonical::{MANY_EVENTS, TIP, block_id, chain},
};

pub(crate) async fn the_sealed_tip_is_a_settled_block_at_or_below_the_height<H: ReaderHarness>()
-> eyre::Result<()> {
    const SETTLED: u32 = 3;
    let chain = chain(RawBlobRetention::None);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;

    assert_eq!(reader.sealed_tip_at_or_below(BlockHeight::new(0)), None);
    let mut previous = None;
    for height in 1..=TIP {
        let sealed = reader.sealed_tip_at_or_below(BlockHeight::new(height));
        if let Some(sealed) = sealed {
            assert!(
                sealed.height.value() <= height.min(SETTLED),
                "the sealed tip {sealed:?} is above height {height} or the settled tip"
            );
            assert_eq!(sealed, block_id(&chain, sealed.height.value())?);
        }
        assert!(
            sealed.map(|block| block.height) >= previous.map(|block: BlockId| block.height),
            "the sealed tip falls from {previous:?} to {sealed:?} at height {height}"
        );
        previous = sealed;
    }
    Ok(())
}

pub(crate) async fn the_event_floor_is_the_one_admitted_with_the_reader<H: ReaderHarness>()
-> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None).extend_blocks(2);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(TIP)),
        &sample_regtest_upgrade_activations(),
    )?;
    let settled_tip = block_id(&chain, TIP)?;
    for _ in 0..2 {
        harness.append_live_block(&chain, settled_tip)?;
    }
    let before = harness.canonical_reader()?;
    assert_eq!(before.oldest_retained_event_sequence(), 1);

    let floor = 3;
    harness.prune_chain_events_before(floor)?;
    let after = harness.canonical_reader()?;

    assert_eq!(after.oldest_retained_event_sequence(), floor);
    assert_eq!(
        before.oldest_retained_event_sequence(),
        1,
        "a reader keeps the floor it admitted"
    );
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let events = after
            .wallet_chain_event_history(None, family, MANY_EVENTS)
            .await?;
        assert!(
            events.iter().all(|event| event.event_sequence >= floor),
            "{family:?} serves an event below the floor {floor}: {events:?}"
        );
    }
    let visible = after
        .wallet_chain_event_history(None, ChainEventStreamFamily::Visible, MANY_EVENTS)
        .await?;
    assert_eq!(
        visible.first().map(|event| event.event_sequence),
        Some(floor),
        "the visible history starts at the floor"
    );
    Ok(())
}

pub(crate) async fn a_full_settled_segment_seals_its_last_block<H: ReaderHarness>()
-> eyre::Result<()> {
    const REORG_WINDOW: u32 = 2;
    let segment_end = DEFAULT_SETTLED_SEGMENT_BLOCKS;
    let tip = segment_end + REORG_WINDOW;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(tip);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?)
            .with_settled_tip(BlockHeight::new(segment_end)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;
    let sealed = block_id(&chain, segment_end)?;

    for height in segment_end..=tip {
        assert_eq!(
            reader.sealed_tip_at_or_below(BlockHeight::new(height)),
            Some(sealed),
            "height {height} is at or above the first segment end"
        );
    }
    assert_eq!(
        reader.sealed_tip_at_or_below(BlockHeight::new(segment_end - 1)),
        None
    );
    Ok(())
}
