use std::{
    error::Error,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use zinder_core::{BlockHeight, BlockHeightRange, BlockId, Network, TransactionId};
use zinder_segments::shielded::ShieldedProjectionSelection;
use zinder_store::{
    CanonicalLiveAppend, CanonicalStoreError, ChainEventHistoryRequest, ChainEventStreamFamily,
    CompactBlockSpliceSelection, DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS, EncodedCompactBlockOutput,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
    SpentOutputResolver, TreeStateCheckpointRowVerification, TreeStateCheckpointSelection,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    network_upgrade_fixtures::sample_regtest_upgrade_activations,
};

type Out = Result<(), Box<dyn Error + Send + Sync>>;

fn encoded_range_request(range: BlockHeightRange) -> EncodedCompactBlockRangeRequest {
    EncodedCompactBlockRangeRequest {
        range,
        order: HeightOrder::Ascending,
        selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
        include_transparent: false,
        include_pq_transparent: false,
        output: EncodedCompactBlockOutput::Blocks,
        max_bytes: usize::MAX,
        enforce_wire_fee_limit: true,
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies segment seal transition, retained reads, warmed resident hit, and logical tip clamping across 4,095 -> 4,096"
)]
fn seal_and_delete_append_preserves_older_handle_reads() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(4100)
        .with_raw_blob_retention(RawBlobRetention::All);
    let tx_height = BlockHeight::new(4000);
    let tx_hash = chain.block_at(tx_height).ok_or("tx block")?.hash;
    let txid = TransactionId::from_bytes([0x40; 32]);
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        txid,
        tx_height,
        tx_hash,
        vec![0x40, 0x41],
    ));
    // Start settled_tip at 4,095 (just below the 4,096-block seal stride).
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(4098))
        .with_settled_tip(BlockHeight::new(4095));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication(Duration::from_secs(30))?;
    let old = share.current_snapshot();
    let sealed_before = old.epoch().sealed_segment_ends.len();

    let h = BlockHeight::new(4000);
    let r = BlockHeightRange::inclusive(h, BlockHeight::new(4001));
    assert!(old.compact_block_at(h)?.is_some());
    assert_eq!(old.compact_blocks_in_range(r)?.len(), 2);
    assert!(old.block_blob_at(h)?.is_some());
    let loc_before = old.transaction_location(txid)?.ok_or("tx loc before")?;
    assert!(old.transaction_blob(loc_before)?.is_some());
    let settled_prefix_before = old.settled_prefix_checkpoint(BlockHeight::new(4000))?;

    // Advance settled_tip from 4,095 to 4,096 across the actual 4,096-block seal boundary.
    let anchor = store.append_anchor()?;
    let live = zinder_testkit::canonical_live_blocks(
        &chain,
        BlockHeightRange::inclusive(BlockHeight::new(4099), BlockHeight::new(4099)),
        &activations,
    )?
    .pop()
    .ok_or("live block")?;
    let settled = chain.block_at(BlockHeight::new(4096)).ok_or("settled")?;
    let _store = store.commit_live_append(
        CanonicalLiveAppend::new(
            anchor.event_fence(),
            live.block,
            live.subtree_roots,
            BlockId::new(settled.height, settled.hash),
            live.created_at,
        ),
        &activations,
    )?;

    let current = share.current_snapshot();
    assert!(
        current.epoch().sealed_segment_ends.len() > sealed_before,
        "advancing settled_tip 4,095 -> 4,096 must seal a new segment"
    );

    // Every read path on the older handle must route seamlessly through the
    // acquired snapshot's storage_epoch instead of returning false absence.
    assert!(old.compact_block_at(h)?.is_some());
    assert_eq!(old.compact_blocks_in_range(r)?.len(), 2);
    assert!(
        old.encoded_compact_block_range_up_to(encoded_range_request(r), None)?
            .is_some()
    );
    // Warm the segment reader cache via a waiting read, then require the
    // non-waiting resident read to return Some(Ok(..)).
    let resident =
        old.try_read_encoded_compact_block_range_without_waiting(encoded_range_request(r));
    let range = resident.ok_or("warmed resident range read must not return None")??;
    assert_eq!(range.block_count, 2);
    assert_eq!(old.collect_canonical_replay_range(r)?.len(), 2);
    assert_eq!(
        old.settled_prefix_checkpoint(BlockHeight::new(4000))?,
        settled_prefix_before
    );
    assert!(old.block_blob_at(h)?.is_some());
    assert_eq!(old.transaction_location(txid)?, Some(loc_before));
    assert!(old.transaction_blob(loc_before)?.is_some());
    assert!(old.block_header_at(BlockHeight::new(4099))?.is_none());
    let tip_plus_one_hash = chain.block_at(BlockHeight::new(4099)).ok_or("4099")?.hash;
    assert_eq!(
        old.block_hash_lookup(tip_plus_one_hash)?,
        zinder_store::BlockHashLookup::NotIndexed
    );
    assert_eq!(
        old.verify_tree_state_checkpoint_at(BlockHeight::new(4099), &activations)?,
        TreeStateCheckpointRowVerification::Absent
    );
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies logical visible-tip clamping across every primary read surface and wallet chain-event API"
)]
fn retained_epoch_clamps_all_reads_to_logical_visible_tip() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let tip = BlockHeight::new(42);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(42)
        .with_raw_blob_retention(RawBlobRetention::All);
    let tip_hash = chain.block_at(tip).ok_or("tip")?.hash;
    let txid = TransactionId::from_bytes([42; 32]);
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        txid,
        tip,
        tip_hash,
        vec![42],
    ));
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(41))
        .with_settled_tip(BlockHeight::new(1));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication(Duration::from_secs(30))?;
    let old = share.current_snapshot();
    let old_seq = old.ready_evidence().visible_event_sequence;
    assert!(old.transaction_location(txid)?.is_none());

    let anchor = store.append_anchor()?;
    let live = zinder_testkit::canonical_live_blocks(
        &chain,
        BlockHeightRange::inclusive(tip, tip),
        &activations,
    )?
    .pop()
    .ok_or("live block")?;
    let settled = chain.block_at(BlockHeight::new(1)).ok_or("settled")?;
    let (store, _) = store.commit_live_append(
        CanonicalLiveAppend::new(
            anchor.event_fence(),
            live.block,
            live.subtree_roots,
            BlockId::new(settled.height, settled.hash),
            live.created_at,
        ),
        &activations,
    )?;

    let current = share.current_snapshot();
    let future_loc = current
        .transaction_location(txid)?
        .ok_or("current snapshot must see tx at tip 42")?;
    assert_eq!(future_loc.block_height, tip);
    assert!(current.block_header_at(tip)?.is_some());
    assert!(current.compact_block_at(tip)?.is_some());
    assert!(current.transaction_blob(future_loc)?.is_some());
    assert!(current.block_blob_at(tip)?.is_some());

    // Older handle must hide every artifact at height 42 and future event sequence.
    assert!(old.block_header_at(tip)?.is_none());
    assert!(old.compact_block_at(tip)?.is_none());
    assert!(
        old.encoded_compact_block_at(tip, CompactBlockSpliceSelection::FULL_BLOCK)?
            .is_none()
    );
    assert!(old.block_blob_at(tip)?.is_none());
    assert_eq!(
        old.block_blobs_in_range(BlockHeightRange::inclusive(BlockHeight::new(41), tip))?
            .into_iter()
            .map(|b| b.is_some())
            .collect::<Vec<_>>(),
        vec![true, false]
    );
    assert!(old.transaction_location(txid)?.is_none());
    assert_eq!(old.transaction_locations(&[txid])?, vec![None]);
    assert!(old.transaction_blob(future_loc)?.is_none());
    assert!(old.stored_tree_state_at(tip)?.is_none());
    let clamped_cp = old
        .tree_state_checkpoint_at_or_before(tip)?
        .ok_or("clamped checkpoint")?;
    assert!(clamped_cp.block_id().height <= BlockHeight::new(41));
    assert!(old.retained_event(old_seq + 1).is_err());
    assert!(matches!(
        old.chain_epoch_at(current.chain_epoch().id),
        Err(CanonicalStoreError::CanonicalEpochNotRetained { .. })
    ));

    // API A: wallet chain-event methods must stay bound to logical_epoch.
    let old_resume = old.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
    assert_eq!(old_resume.through_block.height, BlockHeight::new(41));
    let current_resume =
        current.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
    assert_eq!(current_resume.through_block.height, tip);
    let old_history = old.wallet_chain_event_history(ChainEventHistoryRequest {
        family: ChainEventStreamFamily::Visible,
        from_cursor: None,
        max_events: DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS,
    })?;
    assert!(old_history.iter().all(|env| env.event_sequence <= old_seq));
    let start = old.resolve_wallet_chain_event_stream_start(
        &EventStreamStartPosition::LiveTail,
        ChainEventStreamFamily::Visible,
    )?;
    assert_eq!(start.family, ChainEventStreamFamily::Visible);
    assert!(start.cursor.is_some());

    drop(store);
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies replacement-clock TTL and 64-entry ring overflow eviction"
)]
fn replacement_clock_ttl_and_canonical_ring_eviction() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(120);
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(41))
        .with_settled_tip(BlockHeight::new(1));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication_with_retention(
        Duration::from_secs(30),
        Duration::from_millis(250),
        64,
    )?;
    let old = share.current_snapshot();

    // Current epoch never expires even after sleeping past epoch_retention.
    std::thread::sleep(Duration::from_millis(300));
    assert!(old.block_header_at(BlockHeight::new(1))?.is_some());

    // Superseding the epoch starts the replacement clock from now.
    let anchor = store.append_anchor()?;
    let live = zinder_testkit::canonical_live_blocks(
        &chain,
        BlockHeightRange::inclusive(BlockHeight::new(42), BlockHeight::new(42)),
        &activations,
    )?
    .pop()
    .ok_or("live 42")?;
    let settled = chain.block_at(BlockHeight::new(1)).ok_or("settled")?;
    let (store, _) = store.commit_live_append(
        CanonicalLiveAppend::new(
            anchor.event_fence(),
            live.block,
            live.subtree_roots,
            BlockId::new(settled.height, settled.hash),
            live.created_at,
        ),
        &activations,
    )?;
    assert!(old.block_header_at(BlockHeight::new(1))?.is_some());
    std::thread::sleep(Duration::from_millis(300));
    assert!(matches!(
        old.block_header_at(BlockHeight::new(1)),
        Err(CanonicalStoreError::ReaderInvalidated { .. })
    ));

    // Ring overflow eviction: with long TTL and 64-entry ring, 65 appends
    // evict the oldest handle and fail closed.
    let dir_ring = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(41))
        .with_settled_tip(BlockHeight::new(1));
    let mut ring_writer = CanonicalWriterFixture::publish(&dir_ring, &activations)?;
    let mut ring_store = ring_writer.take_canonical_primary()?;
    let ring_share = ring_store.enable_primary_publication_with_retention(
        Duration::from_secs(30),
        Duration::from_secs(60),
        64,
    )?;
    let oldest = ring_share.current_snapshot();
    for h in 42..=106_u32 {
        let anchor = ring_store.append_anchor()?;
        let live = zinder_testkit::canonical_live_blocks(
            &chain,
            BlockHeightRange::inclusive(BlockHeight::new(h), BlockHeight::new(h)),
            &activations,
        )?
        .pop()
        .ok_or("live")?;
        let settled = chain.block_at(BlockHeight::new(h - 10)).ok_or("settled")?;
        (ring_store, _) = ring_store.commit_live_append(
            CanonicalLiveAppend::new(
                anchor.event_fence(),
                live.block,
                live.subtree_roots,
                BlockId::new(settled.height, settled.hash),
                live.created_at,
            ),
            &activations,
        )?;
    }
    assert!(
        ring_share
            .snapshot_for_epoch_id(oldest.chain_epoch().id)
            .is_none()
    );
    assert!(matches!(
        oldest.block_header_at(BlockHeight::new(1)),
        Err(CanonicalStoreError::ReaderInvalidated { .. })
    ));
    drop(store);
    Ok(())
}

#[test]
fn canonical_primary_threaded_read_vs_commit_race() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(80);
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(41))
        .with_settled_tip(BlockHeight::new(1));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication(Duration::from_secs(30))?;
    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let share = share.clone();
        let stop = Arc::clone(&stop);
        readers.push(std::thread::spawn(move || -> Result<(), String> {
            let mut ok_reads = 0_u64;
            while !stop.load(Ordering::Acquire) {
                let snap = share.current_snapshot();
                let tip = snap.ready_evidence().visible_tip.height;
                match snap.block_header_at(tip) {
                    Ok(Some(h)) if h.height == tip => ok_reads += 1,
                    Ok(other) => {
                        return Err(format!("unexpected header at tip {tip:?}: {other:?}"));
                    }
                    Err(CanonicalStoreError::ReaderInvalidated { .. }) => {}
                    Err(err) => return Err(format!("unexpected error: {err}")),
                }
                match snap.compact_block_at(tip) {
                    Ok(Some(_)) => ok_reads += 1,
                    Err(CanonicalStoreError::ReaderInvalidated { .. }) => {}
                    Ok(None) => return Err(format!("missing compact block at tip {tip:?}")),
                    Err(err) => return Err(format!("unexpected compact error: {err}")),
                }
            }
            if ok_reads == 0 {
                return Err("reader achieved zero successful reads during race".to_owned());
            }
            Ok(())
        }));
    }
    let started = Instant::now();
    for h in 42..=65_u32 {
        let anchor = store.append_anchor()?;
        let live = zinder_testkit::canonical_live_blocks(
            &chain,
            BlockHeightRange::inclusive(BlockHeight::new(h), BlockHeight::new(h)),
            &activations,
        )?
        .pop()
        .ok_or("live")?;
        let settled = chain.block_at(BlockHeight::new(h - 10)).ok_or("settled")?;
        (store, _) = store.commit_live_append(
            CanonicalLiveAppend::new(
                anchor.event_fence(),
                live.block,
                live.subtree_roots,
                BlockId::new(settled.height, settled.hash),
                live.created_at,
            ),
            &activations,
        )?;
    }
    assert!(started.elapsed() < Duration::from_secs(30));
    stop.store(true, Ordering::Release);
    for handle in readers {
        handle.join().map_err(|_| "reader panicked")??;
    }
    Ok(())
}

#[test]
fn canonical_primary_worker_apis_densification_spent_outputs_and_verification() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(210);
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(210))
        .with_settled_tip(BlockHeight::new(200));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication(Duration::from_secs(30))?;
    let snap = share.current_snapshot();

    // Spent-output recording reads on primary snapshot.
    assert_eq!(snap.spent_output_recorded_through()?, None);
    let range = snap
        .next_spent_output_unrecorded_range()?
        .ok_or("expected unrecorded range")?;
    let mut resolver = SpentOutputResolver::default();
    let run = snap.resolve_spent_output_run(&mut resolver, range)?;
    let _ = store.commit_spent_outputs(&run)?;
    let refreshed = share.current_snapshot();
    assert_eq!(
        refreshed.spent_output_recorded_through()?,
        Some(BlockHeight::new(210))
    );
    assert_eq!(refreshed.next_spent_output_unrecorded_range()?, None);

    // Tree-state densification reads on primary snapshot.
    let selection = TreeStateCheckpointSelection::EveryBlock;
    if let Some(stride) = refreshed.next_tree_state_stride(BlockHeight::new(1), selection)? {
        let densified = refreshed.densify_tree_state_stride(stride, selection, &activations)?;
        let _ = store.commit_tree_state_stride(&densified)?;
        assert!(
            share
                .current_snapshot()
                .tree_state_stride_satisfied(stride.end_height(), selection)?
        );
    }

    // Tree-state verification on primary snapshot.
    let verified = share.current_snapshot().verify_tree_state_checkpoints(
        BlockHeight::new(0),
        NonZeroU32::new(100).ok_or("nonzero")?,
        &activations,
    )?;
    assert!(verified.mismatch.is_none());
    assert!(verified.verified_rows > 0);
    let single = share
        .current_snapshot()
        .verify_tree_state_checkpoint_at(BlockHeight::new(100), &activations)?;
    assert!(matches!(
        single,
        TreeStateCheckpointRowVerification::Intact | TreeStateCheckpointRowVerification::Absent
    ));
    Ok(())
}

#[test]
fn canonical_primary_rejects_foreign_epoch_and_mismatched_re_enable() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(10);
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(10))
        .with_settled_tip(BlockHeight::new(5));
    let mut writer_a = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store_a = writer_a.take_canonical_primary()?;
    let share_a = store_a.enable_primary_publication_with_retention(
        Duration::from_secs(30),
        Duration::from_secs(60),
        64,
    )?;
    let mut writer_b = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store_b = writer_b.take_canonical_primary()?;
    let share_b = store_b.enable_primary_publication_with_retention(
        Duration::from_secs(30),
        Duration::from_secs(60),
        64,
    )?;

    let epoch_a = share_a.current_epoch();
    assert!(share_b.snapshot_at(epoch_a).is_none());

    // Calling enable again with the same policy succeeds; mismatched policy fails closed.
    assert!(
        store_a
            .enable_primary_publication_with_retention(
                Duration::from_secs(30),
                Duration::from_secs(60),
                64,
            )
            .is_ok()
    );
    assert!(
        store_a
            .enable_primary_publication_with_retention(
                Duration::from_secs(10),
                Duration::from_secs(60),
                64,
            )
            .is_err()
    );
    let other_tracker = Arc::new(zinder_store::ReadSnapshotTracker::new(Duration::from_secs(
        30,
    )));
    assert!(
        store_a
            .enable_primary_publication_with_tracker_and_retention(
                other_tracker,
                Duration::from_secs(60),
                64,
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn canonical_primary_clamps_tree_state_verification_and_block_hash_above_visible_tip() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(10))
        .with_settled_tip(BlockHeight::new(5));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication(Duration::from_secs(30))?;
    let old = share.current_snapshot();

    let anchor = store.append_anchor()?;
    let live = zinder_testkit::canonical_live_blocks(
        &chain,
        BlockHeightRange::inclusive(BlockHeight::new(11), BlockHeight::new(11)),
        &activations,
    )?
    .pop()
    .ok_or("live 11")?;
    let settled = chain.block_at(BlockHeight::new(5)).ok_or("settled 5")?;
    let _store = store.commit_live_append(
        CanonicalLiveAppend::new(
            anchor.event_fence(),
            live.block,
            live.subtree_roots,
            BlockId::new(settled.height, settled.hash),
            live.created_at,
        ),
        &activations,
    )?;

    assert_eq!(
        old.verify_tree_state_checkpoint_at(BlockHeight::new(11), &activations)?,
        TreeStateCheckpointRowVerification::Absent
    );
    let hash_11 = chain.block_at(BlockHeight::new(11)).ok_or("block 11")?.hash;
    assert_eq!(
        old.block_hash_lookup(hash_11)?,
        zinder_store::BlockHashLookup::NotIndexed
    );
    Ok(())
}

#[test]
fn canonical_primary_event_pruning_invalidates_retained_epoch_and_updates_floor() -> Out {
    let activations = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let baseline = CanonicalBaseline::new(&chain)
        .through(BlockHeight::new(6))
        .with_settled_tip(BlockHeight::new(2));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let mut store = writer.take_canonical_primary()?;
    let share = store.enable_primary_publication_with_retention(
        Duration::from_secs(30),
        Duration::from_secs(60),
        64,
    )?;
    let old = share.current_snapshot();
    let old_seq = old.ready_evidence().visible_event_sequence;
    assert_eq!(old.oldest_retained_event_sequence(), 1);

    for h in 7..=9_u32 {
        let anchor = store.append_anchor()?;
        let live = zinder_testkit::canonical_live_blocks(
            &chain,
            BlockHeightRange::inclusive(BlockHeight::new(h), BlockHeight::new(h)),
            &activations,
        )?
        .pop()
        .ok_or("live block")?;
        let settled = chain.block_at(BlockHeight::new(h - 2)).ok_or("settled")?;
        (store, _) = store.commit_live_append(
            CanonicalLiveAppend::new(
                anchor.event_fence(),
                live.block,
                live.subtree_roots,
                BlockId::new(settled.height, settled.hash),
                live.created_at,
            ),
            &activations,
        )?;
    }
    let current = share.current_snapshot();
    let current_seq = current.ready_evidence().visible_event_sequence;
    assert!(current_seq > old_seq);

    let report = store.prune_canonical_events_before(
        current_seq,
        zinder_core::UnixTimestampMillis::new(1_800_000_000_000),
    )?;
    assert_eq!(report.oldest_retained_sequence, current_seq);
    assert_eq!(current.oldest_retained_event_sequence(), current_seq);
    assert_eq!(old.oldest_retained_event_sequence(), current_seq);
    assert!(matches!(
        old.canonical_event_retention_floor(),
        Err(CanonicalStoreError::ReaderInvalidated { .. })
    ));
    assert!(matches!(
        old.retained_event(old_seq),
        Err(CanonicalStoreError::ReaderInvalidated { .. })
    ));
    Ok(())
}
