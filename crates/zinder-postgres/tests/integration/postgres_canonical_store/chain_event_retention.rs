use zinder_core::ChainEpochId;
use zinder_store::ChainEventEnvelope;

use super::*;

const MANY_EVENTS: NonZeroU32 = NonZeroU32::MIN.saturating_add(99);

/// A snapshot admitted before a prune either expires a cursor whose next
/// events were pruned or delivers every event after it.
///
/// The snapshot keeps the retention floor it was admitted with, so a page
/// read after the prune must take the floor from the same transaction as the
/// rows it reads.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_resume_across_a_prune_expires_or_delivers_contiguous_events() -> Result<()> {
    let env = PostgresTestEnv::setup("prune_resume").await?;
    let activations = sample_regtest_upgrade_activations();
    let mut writer = settled_writer(&env, &activations).await?;
    for height in 4..=6 {
        append_settled(&mut writer, &activations, height).await?;
    }
    let (reader, admitted, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let mut cursors = Vec::new();
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let history = admitted
            .wallet_chain_event_history(None, family, MANY_EVENTS)
            .await?;
        assert_eq!(event_sequences(&history), vec![1, 2, 3, 4], "{family:?}");
        let cursor = history
            .first()
            .map(|event| event.cursor.clone())
            .ok_or_else(|| eyre!("the baseline event must be retained"))?;
        cursors.push((family, cursor));
    }

    writer.prune_events_before(3).await?;

    let (refreshed, _) = reader.refresh_snapshot().await?;
    for (family, cursor) in cursors {
        for snapshot in [&admitted, &refreshed] {
            let resumed = snapshot
                .wallet_chain_event_history(Some(cursor.clone()), family, MANY_EVENTS)
                .await;
            assert_expired_or_contiguous(resumed, 1, 3)?;
        }
    }
    assert_eq!(
        refreshed.chain_epoch().id,
        admitted.chain_epoch().id,
        "a prune publishes no epoch"
    );
    assert_eq!(admitted.chain_epoch().id, ChainEpochId::new(4));
    env.cleanup().await
}

/// Requires a resume after `cursor_sequence` to expire at `oldest_retained`
/// or to deliver every event after the cursor in order.
fn assert_expired_or_contiguous(
    resumed: Result<Vec<ChainEventEnvelope>, PostgresStoreError>,
    cursor_sequence: u64,
    oldest_retained: u64,
) -> Result<()> {
    match resumed {
        Err(PostgresStoreError::EventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        }) => {
            assert_eq!(event_sequence, cursor_sequence);
            assert_eq!(oldest_retained_sequence, oldest_retained);
            Ok(())
        }
        Ok(events) => {
            let sequences = event_sequences(&events);
            let expected = (cursor_sequence + 1..=4).collect::<Vec<_>>();
            assert_eq!(
                sequences, expected,
                "a resume must not skip pruned events silently"
            );
            Ok(())
        }
        Err(other) => Err(eyre!("unexpected resume failure: {other}")),
    }
}

fn event_sequences(events: &[ChainEventEnvelope]) -> Vec<u64> {
    events.iter().map(|event| event.event_sequence).collect()
}

/// Settled cursors anchor on the settled tip, so a writer refuses one that
/// is not a retained canonical block, as `RocksDB` does.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn settled_tips_must_name_retained_canonical_blocks() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let other_hash = BlockHash::from_bytes([0xee; 32]);
    for (slug, settled_tip) in [
        (
            "settled_below_history",
            BlockId::new(BlockHeight::new(0), activations.network().genesis_hash()),
        ),
        (
            "settled_other_hash",
            BlockId::new(BlockHeight::new(2), other_hash),
        ),
    ] {
        let env = PostgresTestEnv::setup(slug).await?;
        let (builder, _) = loaded_builder(&env, &activations).await?;
        let refused = builder
            .finish_baseline(settled_tip, UnixTimestampMillis::new(1), &activations)
            .await
            .err();
        assert!(
            matches!(refused, Some(PostgresStoreError::InvalidRequest { .. })),
            "{slug}: {refused:?}"
        );
        env.cleanup().await?;
    }

    let env = PostgresTestEnv::setup("settled_append_hash").await?;
    let mut writer = settled_writer(&env, &activations).await?;
    let parent = writer.visible_epoch().visible_tip_hash;
    let refused = writer
        .commit_live_append(
            LiveAppendCommit {
                block: build_synthetic_block(4, 1, parent, false)?,
                subtree_roots: Vec::new(),
                settled_tip: BlockId::new(BlockHeight::new(4), other_hash),
                created_at: UnixTimestampMillis::new(1_700_000_000_004),
            },
            &activations,
        )
        .await
        .err();
    assert!(
        matches!(refused, Some(PostgresStoreError::InvalidRequest { .. })),
        "{refused:?}"
    );
    append_settled(&mut writer, &activations, 4).await?;
    env.cleanup().await
}

/// Starts a construction of heights 1 through 3 and loads them, returning
/// the builder and the tip.
async fn loaded_builder(
    env: &PostgresTestEnv,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> Result<(PostgresCanonicalBuilder, BlockId)> {
    let blocks = build_synthetic_chain(activations.network(), 3, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(3), blocks[2].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), activations.network())
        .await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("chain-event-retention", 64, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    Ok((builder, tip))
}

/// Publishes heights 1 through 3 settled through height 3.
async fn settled_writer(
    env: &PostgresTestEnv,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> Result<PostgresCanonicalWriter> {
    let (builder, tip) = loaded_builder(env, activations).await?;
    let (writer, _) = builder
        .finish_baseline(
            tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            activations,
        )
        .await?;
    Ok(writer)
}

/// Appends the synthetic block at `height` and settles it.
async fn append_settled(
    writer: &mut PostgresCanonicalWriter,
    activations: &zinder_core::NetworkUpgradeActivations,
    height: u32,
) -> Result<()> {
    let parent = writer.visible_epoch().visible_tip_hash;
    let block = build_synthetic_block(height, 1, parent, false)?;
    let settled_tip = BlockId::new(
        BlockHeight::new(height),
        block.facts.block_header.block_hash,
    );
    writer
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
    Ok(())
}
