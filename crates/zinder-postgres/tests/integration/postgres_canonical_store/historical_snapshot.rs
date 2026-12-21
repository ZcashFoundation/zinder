use zinder_core::{ChainEpoch, ChainEpochId, TransactionId};
use zinder_postgres::{
    CANONICAL_SCHEMA_FORMAT_VERSION_U16, CANONICAL_SCHEMA_REPLAY_CONTRACT,
    PostgresCanonicalSnapshot, PostgresSnapshotInvalidation, PostgresWriterFenceStatus,
};
use zinder_store::{CanonicalEventFence, EncodedCompactBlockRangeRequest};
use zinder_wallet_projection::TransparentUtxoSetCommitment;
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionAccumulator, WalletProjectionFamilyRowCounts,
    WalletProjectionReadyEvidence, WalletProjectionSourcePosition, WalletUtxoSetSummary,
};

use super::*;

fn wallet_source_from_canonical(
    fence: CanonicalEventFence,
    epoch: ChainEpoch,
) -> WalletCanonicalSourceIdentity {
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            fence.chain_epoch_id(),
            fence.visible_tip(),
            fence.chain_event_sequence(),
        ),
        fence.sequence_digest(),
        BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
    )
}

fn wallet_ready_evidence_at(
    fence: CanonicalEventFence,
    epoch: ChainEpoch,
) -> WalletProjectionReadyEvidence {
    let accumulator = WalletProjectionAccumulator::empty();
    let projection_digest = accumulator.display_digest();
    WalletProjectionReadyEvidence {
        source_position: WalletProjectionSourcePosition::new(
            fence.chain_epoch_id(),
            fence.visible_tip(),
            fence.chain_event_sequence(),
        ),
        source_sequence_digest: fence.sequence_digest(),
        settled_tip: BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
        projection_digest,
        projection_accumulator: accumulator,
        row_counts: WalletProjectionFamilyRowCounts::default(),
        utxo_summary: WalletUtxoSetSummary {
            utxo_count: 0,
            total_value_zat: 0,
            commitment: TransparentUtxoSetCommitment::empty(),
        },
    }
}

async fn append_block_with_settled_height(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    height: u32,
    settled_height: u32,
    salt: u8,
) -> Result<(CanonicalEventFence, ChainEpoch)> {
    let parent = writer.visible_epoch().visible_tip_hash;
    let block = build_synthetic_block(height, salt, parent, false)?;
    let settled_tip = if settled_height == height {
        BlockId::new(
            BlockHeight::new(settled_height),
            block.facts.block_header.block_hash,
        )
    } else {
        BlockId::new(
            BlockHeight::new(settled_height),
            synthetic_hash(settled_height, salt),
        )
    };
    let fence = writer
        .commit_live_append(
            LiveAppendCommit {
                block,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_000_000 + u64::from(height)),
            },
            activations,
        )
        .await?;
    Ok((fence, writer.visible_epoch()))
}

async fn assert_e1_snapshot_matches(
    snap_e1: &PostgresCanonicalSnapshot,
    fence_e1: &PostgresWriterFenceStatus,
    e1_epoch: ChainEpoch,
    e1_fence: CanonicalEventFence,
    wallet_e1_source: WalletCanonicalSourceIdentity,
) -> Result<()> {
    assert_eq!(snap_e1.chain_epoch(), e1_epoch);
    assert_eq!(snap_e1.event_fence(), e1_fence);
    assert_eq!(fence_e1.epoch, e1_epoch);
    assert_eq!(fence_e1.fence, e1_fence);
    assert_eq!(
        snap_e1.event_fence().schema_version(),
        CANONICAL_SCHEMA_FORMAT_VERSION_U16
    );
    assert_eq!(
        snap_e1.event_fence().replay_contract(),
        CANONICAL_SCHEMA_REPLAY_CONTRACT
    );
    assert_eq!(
        wallet_source_from_canonical(snap_e1.event_fence(), snap_e1.chain_epoch()),
        wallet_e1_source
    );

    // Blocks 1..=3 remain readable through the current catalog even after
    // height 3 was sealed into segment 3..=4 and pruned from live_tail_block.
    let range = snap_e1
        .encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range: BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3)),
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                include_transparent: false,
                include_pq_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: false,
            },
            None,
        )
        .await?
        .ok_or_else(|| eyre!("expected compact block range 1..=3 at E_1"))?;
    assert_eq!(range.block_count, 3);
    assert!(
        snap_e1
            .encoded_compact_block_at(
                BlockHeight::new(4),
                CompactBlockSpliceSelection::new(false, false),
            )
            .await?
            .is_none()
    );
    assert!(snap_e1.published_standard_fee().await?.is_none());
    let locations = snap_e1
        .transaction_locations(&[TransactionId::from_bytes([0x99; 32])])
        .await?;
    assert_eq!(locations.len(), 1);
    assert!(locations[0].is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn open_and_snapshot_at_e1_after_e2_through_e5_match_wallet_source() -> Result<()> {
    let env = PostgresTestEnv::setup("hist_e1_after_e5").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let reorg_policy = CanonicalReorgPolicy::new(5)?;
    let blocks = build_synthetic_chain(network, 3, 1, false)?;
    let e1_tip = BlockId::new(BlockHeight::new(3), blocks[2].facts.block_header.block_hash);
    let e1_settled = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        e1_tip,
        RawBlobRetention::None,
        reorg_policy,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), network).await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("historical-e1", 2, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (mut writer, e1_fence) = builder
        .finish_baseline(
            e1_settled,
            UnixTimestampMillis::new(1_700_000_000_001),
            &activations,
        )
        .await?;
    let e1_epoch = writer.visible_epoch();
    let wallet_e1_source = WalletCanonicalSourceIdentity::from_ready_evidence(
        &wallet_ready_evidence_at(e1_fence, e1_epoch),
    );

    // Advance canonical through E_2..=E_5, sealing segments 3..=4 and 5..=6.
    for (height, settled) in [(4, 3), (5, 4), (6, 5), (7, 6)] {
        let _ =
            append_block_with_settled_height(&mut writer, &activations, height, settled, 1).await?;
    }
    assert_eq!(writer.visible_epoch().id, ChainEpochId::new(5));

    let reader_cfg = env.reader_config(network, false);
    for opened in [
        PostgresCanonicalReader::open_at_epoch(reader_cfg.clone(), ChainEpochId::new(1)).await?,
        PostgresCanonicalReader::open_at_epoch_with_reorg_policy(
            reader_cfg.clone(),
            reorg_policy,
            ChainEpochId::new(1),
        )
        .await?,
    ] {
        let (_, snap_e1, fence_e1) = opened;
        assert_e1_snapshot_matches(&snap_e1, &fence_e1, e1_epoch, e1_fence, wallet_e1_source)
            .await?;
    }

    let (tip_reader, snap_e5, _) = PostgresCanonicalReader::open(reader_cfg).await?;
    assert_eq!(snap_e5.chain_epoch().id, ChainEpochId::new(5));
    let (snap_e1, fence_e1) = tip_reader.snapshot_at_epoch(ChainEpochId::new(1)).await?;
    assert_e1_snapshot_matches(&snap_e1, &fence_e1, e1_epoch, e1_fence, wallet_e1_source).await?;

    assert!(matches!(
        tip_reader.snapshot_at_epoch(ChainEpochId::new(6)).await,
        Err(PostgresStoreError::StoreNotReady { .. })
    ));
    assert!(matches!(
        PostgresCanonicalReader::open_at_epoch(
            env.reader_config(network, false),
            ChainEpochId::new(6),
        )
        .await,
        Err(PostgresStoreError::StoreNotReady { .. })
    ));
    assert!(matches!(
        tip_reader.snapshot_at_epoch(ChainEpochId::new(0)).await,
        Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: 0,
            reason: PostgresSnapshotInvalidation::MissingEpoch,
        })
    ));

    env.cleanup().await
}

async fn replace_suffix(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    heights: std::ops::RangeInclusive<u32>,
    parent_hash: BlockHash,
    salt: u8,
) -> Result<()> {
    let start_height = *heights.start();
    let mut replacement = Vec::new();
    let mut parent = parent_hash;
    for height in heights {
        let block = build_synthetic_block(height, salt, parent, false)?;
        parent = block.facts.block_header.block_hash;
        replacement.push((block, Vec::new()));
    }
    writer
        .commit_live_replacement(
            BlockHeight::new(start_height),
            replacement,
            activations,
            UnixTimestampMillis::new(1_700_000_000_000 + u64::from(salt) * 100),
        )
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn reorg_past_e1_invalidates_historical_epoch_snapshot() -> Result<()> {
    let env = PostgresTestEnv::setup("hist_reorg_e1").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let reorg_policy = CanonicalReorgPolicy::new(5)?;
    let blocks = build_synthetic_chain(network, 3, 1, false)?;
    let e1_tip = BlockId::new(BlockHeight::new(3), blocks[2].facts.block_header.block_hash);
    let settled_1 = BlockId::new(BlockHeight::new(1), blocks[0].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        e1_tip,
        RawBlobRetention::None,
        reorg_policy,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), network).await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("historical-reorg", 64, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (mut writer, _) = builder
        .finish_baseline(
            settled_1,
            UnixTimestampMillis::new(1_700_000_000_001),
            &activations,
        )
        .await?;

    let _ = append_block_with_settled_height(&mut writer, &activations, 4, 1, 1).await?;
    let reader_cfg = env.reader_config(network, false);
    let (reader, _, _) = PostgresCanonicalReader::open(reader_cfg.clone()).await?;
    let (before_reorg, _) = reader.snapshot_at_epoch(ChainEpochId::new(1)).await?;
    assert_eq!(
        before_reorg.chain_epoch().visible_tip_height,
        BlockHeight::new(3)
    );

    // Reorg at height 2 replacing heights 2..=4 (displaces E_1's tip at height 3).
    replace_suffix(&mut writer, &activations, 2..=4, settled_1.hash, 2).await?;
    assert!(matches!(
        reader.snapshot_at_epoch(ChainEpochId::new(1)).await,
        Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: 1,
            reason: PostgresSnapshotInvalidation::TipReplaced { pinned_height },
        }) if pinned_height == BlockHeight::new(3)
    ));
    assert!(matches!(
        PostgresCanonicalReader::open_at_epoch(reader_cfg, ChainEpochId::new(1)).await,
        Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: 1,
            reason: PostgresSnapshotInvalidation::TipReplaced { pinned_height },
        }) if pinned_height == BlockHeight::new(3)
    ));

    // Shorter reorg leaving published_tip_height < E_1's tip yields TipLowered.
    replace_suffix(&mut writer, &activations, 2..=2, settled_1.hash, 3).await?;
    assert!(matches!(
        reader.snapshot_at_epoch(ChainEpochId::new(1)).await,
        Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: 1,
            reason: PostgresSnapshotInvalidation::TipLowered {
                pinned_height,
                published_height,
            },
        }) if pinned_height == BlockHeight::new(3) && published_height == BlockHeight::new(2)
    ));

    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_historical_epoch_whose_events_were_pruned_is_refused() -> Result<()> {
    let env = PostgresTestEnv::setup("hist_events_pruned").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let reorg_policy = CanonicalReorgPolicy::new(5)?;
    let blocks = build_synthetic_chain(network, 3, 1, false)?;
    let e1_tip = BlockId::new(BlockHeight::new(3), blocks[2].facts.block_header.block_hash);
    let e1_settled = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        e1_tip,
        RawBlobRetention::None,
        reorg_policy,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), network).await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("historical-pruned", 2, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (mut writer, e1_fence) = builder
        .finish_baseline(
            e1_settled,
            UnixTimestampMillis::new(1_700_000_000_001),
            &activations,
        )
        .await?;
    let _ = append_block_with_settled_height(&mut writer, &activations, 4, 3, 1).await?;

    // Simulate pruning past E_1's event cursor: the row itself need not be
    // deleted for admission to prove the stream can no longer resume.
    let pruned_floor = e1_fence.chain_event_sequence().saturating_add(2);
    env.execute_sql(&format!(
        "UPDATE {{schema}}.store_metadata SET oldest_retained_event_sequence = {pruned_floor} WHERE id = 1"
    ))
    .await?;

    assert!(matches!(
        PostgresCanonicalReader::open_at_epoch(
            env.reader_config(network, false),
            ChainEpochId::new(1),
        )
        .await,
        Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: 1,
            reason: PostgresSnapshotInvalidation::EventsPruned { .. },
        })
    ));

    env.cleanup().await
}

fn full_digest_from_digests(
    digests: &[zinder_canonical_facts::CanonicalBlockFactsDigest],
) -> Result<zinder_canonical_facts::CanonicalBlockFactsSequenceDigest> {
    let mut builder = zinder_canonical_facts::CanonicalBlockFactsSequenceDigestBuilder::new(
        zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::V1,
    );
    for &digest in digests {
        builder.try_append(digest)?;
    }
    Ok(builder.finish())
}

async fn read_catalog_end_digest(
    env: &PostgresTestEnv,
    start_height: u32,
) -> Result<(i64, Vec<u8>)> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let sql = format!(
        "SELECT end_sequence_block_count, end_sequence_digest \
         FROM {}.settled_segment_catalog WHERE start_height = $1",
        env.schema_name
    );
    let row = client.query_one(&sql, &[&i64::from(start_height)]).await?;
    driver.abort();
    Ok((row.get(0), row.get(1)))
}

fn wallet_source_with_digest(
    fence: CanonicalEventFence,
    epoch: ChainEpoch,
    digest: zinder_canonical_facts::CanonicalBlockFactsSequenceDigest,
) -> WalletCanonicalSourceIdentity {
    let mut evidence = wallet_ready_evidence_at(fence, epoch);
    evidence.source_sequence_digest = digest;
    WalletCanonicalSourceIdentity::from_ready_evidence(&evidence)
}

async fn build_unsealed_e1_baseline(
    env: &PostgresTestEnv,
    activations: &zinder_core::NetworkUpgradeActivations,
    segment_blocks: u32,
) -> Result<(
    PostgresCanonicalWriter,
    zinder_store::CanonicalEventFence,
    Vec<zinder_canonical_facts::CanonicalBlockFactsDigest>,
)> {
    let mut chain = build_synthetic_chain(activations.network(), 4, 9, false)?;
    let block_digests: Vec<_> = chain
        .iter()
        .map(|blk| blk.facts.digest(CanonicalBlockFactsDigestVersion::CURRENT))
        .collect();
    let e1_tip = BlockId::new(BlockHeight::new(3), chain[2].facts.block_header.block_hash);
    let e1_settled = BlockId::new(BlockHeight::new(2), chain[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        e1_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(5)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), activations.network())
        .await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("unsealed-digest", segment_blocks, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    let initial: Vec<_> = chain.drain(..3).collect();
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (writer, fence) = builder
        .finish_baseline(
            e1_settled,
            UnixTimestampMillis::new(1_700_000_000_001),
            activations,
        )
        .await?;
    Ok((writer, fence, block_digests))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn snapshot_at_epoch_matches_real_wallet_source_and_preserves_sealed_checkpoint() -> Result<()>
{
    let env = PostgresTestEnv::setup("hist_unsealed_digest").await?;
    let activations = sample_regtest_upgrade_activations();
    let (mut writer, e1_fence, block_digests) =
        build_unsealed_e1_baseline(&env, &activations, 2).await?;

    // E_1: sealed_tip = 2 < visible_tip = 3.
    let e1_sealed_digest = full_digest_from_digests(&block_digests[..2])?;
    let e1_full_digest = full_digest_from_digests(&block_digests[..3])?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));
    assert_eq!(writer.sequence_digest(), e1_sealed_digest);
    assert_eq!(e1_fence.sequence_digest(), e1_full_digest);
    assert_eq!(
        read_catalog_end_digest(&env, 1).await?,
        (2, e1_sealed_digest.as_bytes().to_vec())
    );
    let wallet_e1_source =
        wallet_source_with_digest(e1_fence, writer.visible_epoch(), e1_full_digest);

    // E_2: append block 4 (settled = 3 -> still unsealed tail: sealed = 2 < visible = 4).
    let (e2_fence, e2_epoch) =
        append_block_with_settled_height(&mut writer, &activations, 4, 3, 9).await?;
    let e2_full_digest = full_digest_from_digests(&block_digests[..4])?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));
    assert_eq!(writer.sequence_digest(), e1_sealed_digest);
    assert_eq!(e2_fence.sequence_digest(), e2_full_digest);
    let wallet_e2_source = wallet_source_with_digest(e2_fence, e2_epoch, e2_full_digest);

    // E_3: append block 5 (settled = 4 -> seals segment 3..=4 from the 2-block sealed checkpoint).
    let _ = append_block_with_settled_height(&mut writer, &activations, 5, 4, 9).await?;
    writer.flush_background_sealer().await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(4));
    assert_eq!(writer.sequence_digest(), e2_full_digest);
    assert_eq!(
        read_catalog_end_digest(&env, 3).await?,
        (4, e2_full_digest.as_bytes().to_vec())
    );

    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let (snap_e1, _) = reader.snapshot_at_epoch(ChainEpochId::new(1)).await?;
    let (snap_e2, _) = reader.snapshot_at_epoch(ChainEpochId::new(2)).await?;
    assert_eq!(
        wallet_source_from_canonical(snap_e1.event_fence(), snap_e1.chain_epoch()),
        wallet_e1_source
    );
    assert_eq!(
        wallet_source_from_canonical(snap_e2.event_fence(), snap_e2.chain_epoch()),
        wallet_e2_source
    );

    // Live reorg at height 5 updates the visible full-tip digest while keeping the sealed checkpoint.
    let fork_blk5 = build_synthetic_block(5, 77, e2_fence.visible_tip().hash, false)?;
    let mut winning_digests = block_digests[..4].to_vec();
    winning_digests.push(
        fork_blk5
            .facts
            .digest(CanonicalBlockFactsDigestVersion::CURRENT),
    );
    let fork_fence = writer
        .commit_live_replacement(
            BlockHeight::new(5),
            vec![(fork_blk5, Vec::new())],
            &activations,
            UnixTimestampMillis::new(1_700_000_000_100),
        )
        .await?;
    assert_eq!(
        fork_fence.sequence_digest(),
        full_digest_from_digests(&winning_digests)?
    );
    assert_eq!(writer.sequence_digest(), e2_full_digest);

    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_replacement_on_unsealed_tail_recomputes_visible_digest_and_persists_across_reopen()
-> Result<()> {
    let env = PostgresTestEnv::setup("hist_reorg_live_tail").await?;
    let activations = sample_regtest_upgrade_activations();
    let (mut writer, _e1_fence, block_digests) =
        build_unsealed_e1_baseline(&env, &activations, 2).await?;

    let e1_sealed_digest = full_digest_from_digests(&block_digests[..2])?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));
    assert_eq!(writer.sequence_digest(), e1_sealed_digest);

    // Extend live tail to height 5 while keeping sealed_tip at 2 (unsealed tail = 3..=5).
    let (e2_fence, _) =
        append_block_with_settled_height(&mut writer, &activations, 4, 2, 9).await?;
    let _ = append_block_with_settled_height(&mut writer, &activations, 5, 2, 9).await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));
    assert_eq!(
        writer.visible_epoch().visible_tip_height,
        BlockHeight::new(5)
    );

    // Replace height 5 while sealed_tip = 2 (prefix_end = 4 > sealed_tip = 2).
    let fork_blk5 = build_synthetic_block(5, 77, e2_fence.visible_tip().hash, false)?;
    let mut expected_digests = block_digests[..4].to_vec();
    expected_digests.push(
        fork_blk5
            .facts
            .digest(CanonicalBlockFactsDigestVersion::CURRENT),
    );
    let expected_fork_digest = full_digest_from_digests(&expected_digests)?;

    let fork_fence = writer
        .commit_live_replacement(
            BlockHeight::new(5),
            vec![(fork_blk5, Vec::new())],
            &activations,
            UnixTimestampMillis::new(1_700_000_000_200),
        )
        .await?;
    let fork_epoch = writer.visible_epoch();
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));
    assert_eq!(writer.sequence_digest(), e1_sealed_digest);
    assert_eq!(fork_fence.sequence_digest(), expected_fork_digest);

    writer.release_lease().await?;
    let reopened = PostgresCanonicalWriter::open_ready(
        env.writer_config("reorg-reopen", 2, Duration::from_secs(30)),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(5)?,
        &activations,
    )
    .await?;
    assert_eq!(reopened.event_fence(), fork_fence);
    assert_eq!(reopened.visible_epoch(), fork_epoch);
    assert_eq!(reopened.sequence_digest(), e1_sealed_digest);
    assert_eq!(reopened.visible_sequence_digest(), expected_fork_digest);
    reopened.release_lease().await?;

    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let (snap, snap_status) = reader.snapshot_at_epoch(fork_epoch.id).await?;
    assert_eq!(snap.event_fence(), fork_fence);
    assert_eq!(snap.chain_epoch(), fork_epoch);
    assert_eq!(snap_status.fence, fork_fence);
    assert_eq!(snap_status.epoch, fork_epoch);

    env.cleanup().await
}
