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
    for family in [
        ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled,
    ] {
        let history = admitted
            .wallet_chain_event_history(None, family, MANY_EVENTS)
            .await?;
        assert_eq!(event_sequences(&history), vec![1, 2, 3, 4], "{family:?}");
    }
    let visible = admitted
        .wallet_chain_event_history(None, ChainEventStreamFamily::Visible, MANY_EVENTS)
        .await?;
    let cursor = visible
        .first()
        .map(|event| event.cursor.clone())
        .ok_or_else(|| eyre!("the baseline event must be retained"))?;

    writer.prune_events_before(3).await?;

    let resumed = admitted
        .wallet_chain_event_history(
            Some(cursor.clone()),
            ChainEventStreamFamily::Visible,
            MANY_EVENTS,
        )
        .await;
    assert_expired_or_contiguous(resumed, 1, 3)?;
    let (refreshed, _) = reader.refresh_snapshot().await?;
    let resumed = refreshed
        .wallet_chain_event_history(Some(cursor), ChainEventStreamFamily::Visible, MANY_EVENTS)
        .await;
    assert_expired_or_contiguous(resumed, 1, 3)?;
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

/// Publishes heights 1 through 3 settled through height 3.
async fn settled_writer(
    env: &PostgresTestEnv,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> Result<PostgresCanonicalWriter> {
    let blocks = build_synthetic_chain(activations.network(), 3, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(3), blocks[2].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("chain-event-retention", 64, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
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
