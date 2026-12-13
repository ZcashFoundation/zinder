//! The PostgreSQL spent-output record commits only runs that extend the
//! recorded heights with the stored blocks, and a replacement deletes the
//! records of the heights it replaces.

use zinder_postgres::{PostgresCanonicalSnapshot, PostgresSpentOutputSource};
use zinder_store::{CanonicalStoreError, SpentOutputCommit, SpentOutputResolver, SpentOutputRun};

use super::*;

/// Resolves the run over `start..=end` from `snapshot` on a blocking thread,
/// as the ingest recording pass does.
async fn resolve(
    snapshot: &PostgresCanonicalSnapshot,
    (start, end): (u32, u32),
) -> Result<SpentOutputRun> {
    let snapshot = snapshot.clone();
    let runtime = tokio::runtime::Handle::current();
    let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
    Ok(tokio::task::spawn_blocking(move || {
        SpentOutputResolver::default()
            .resolve_run(&PostgresSpentOutputSource::new(&snapshot, runtime), range)
    })
    .await??)
}

fn refused(outcome: &Result<Option<SpentOutputCommit>, PostgresStoreError>) -> bool {
    matches!(
        outcome,
        Err(PostgresStoreError::SpentOutputRecord {
            source: CanonicalStoreError::SpentOutputCommitRefused { .. },
        })
    )
}

/// The block hashes whose values the snapshot reads at `heights`.
async fn recorded_blocks(
    snapshot: &PostgresCanonicalSnapshot,
    heights: &[u32],
) -> Result<Vec<Option<BlockHash>>> {
    let heights = heights
        .iter()
        .copied()
        .map(BlockHeight::new)
        .collect::<Vec<_>>();
    Ok(snapshot
        .block_spent_output_values_at_heights(&heights)
        .await?
        .into_iter()
        .map(|values| values.map(|values| values.block.hash))
        .collect())
}

/// Publishes blocks 1 through 4, settled through block 2, and returns the
/// writer and the block hashes.
async fn four_block_store(
    env: &PostgresTestEnv,
    activations: &NetworkUpgradeActivations,
) -> Result<(PostgresCanonicalWriter, Vec<BlockHash>)> {
    let initial = build_synthetic_chain(activations.network(), 4, 1, true)?;
    let hashes = initial
        .iter()
        .map(|block| block.facts.block_header.block_hash)
        .collect::<Vec<_>>();
    let build_tip = BlockId::new(BlockHeight::new(4), hashes[3]);
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        build_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-spent-outputs", 1, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (writer, _fence) = builder
        .finish_baseline(
            BlockId::new(BlockHeight::new(2), hashes[1]),
            UnixTimestampMillis::new(1_700_000_000_000),
            activations,
        )
        .await?;
    Ok((writer, hashes))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_record_extends_only_the_stored_chain_and_a_replacement_deletes_it() -> Result<()> {
    let env = PostgresTestEnv::setup("spent_output_record").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let (mut writer, hashes) = four_block_store(&env, &activations).await?;
    let recorder = writer.spent_output_writer();
    let (reader, before, _) =
        PostgresCanonicalReader::open(env.reader_config(network, true)).await?;
    assert_eq!(
        before.history_bounds().first_available_height(),
        BlockHeight::new(1)
    );

    let skipping = resolve(&before, (2, 4)).await?;
    assert!(
        refused(&recorder.commit_spent_outputs(&skipping).await),
        "a run must start at the first retained block"
    );
    let whole = resolve(&before, (1, 4)).await?;
    let commit = recorder.commit_spent_outputs(&whole).await?;
    assert_eq!(
        commit.map(|commit| commit.recorded_through),
        Some(BlockHeight::new(4))
    );
    assert!(
        refused(&recorder.commit_spent_outputs(&whole).await),
        "a recorded run does not commit again"
    );
    assert_eq!(
        before.spent_outputs_recorded_through().await?,
        Some(BlockHeight::new(4))
    );
    assert_eq!(
        recorded_blocks(&before, &[0, 1, 4, 5]).await?,
        [None, Some(hashes[0]), Some(hashes[3]), None]
    );
    let stale = resolve(&before, (4, 4)).await?;

    let fork_4 = build_synthetic_block(4, 9, hashes[2], true)?;
    let fork_5 = build_synthetic_block(5, 9, fork_4.facts.block_header.block_hash, true)?;
    let fork_hashes = [
        fork_4.facts.block_header.block_hash,
        fork_5.facts.block_header.block_hash,
    ];
    writer
        .commit_live_replacement(
            BlockHeight::new(4),
            vec![(fork_4, Vec::new()), (fork_5, Vec::new())],
            &activations,
            UnixTimestampMillis::new(1_700_000_002_000),
        )
        .await?;
    let (after, _) = reader.refresh_snapshot().await?;
    assert_eq!(
        after.spent_outputs_recorded_through().await?,
        Some(BlockHeight::new(3))
    );
    assert_eq!(
        recorded_blocks(&after, &[3, 4, 5]).await?,
        [Some(hashes[2]), None, None]
    );
    assert!(
        refused(&recorder.commit_spent_outputs(&stale).await),
        "a run that read a replaced block does not commit"
    );
    let gap = resolve(&after, (5, 5)).await?;
    assert!(refused(&recorder.commit_spent_outputs(&gap).await));
    let replacement = resolve(&after, (4, 5)).await?;
    recorder.commit_spent_outputs(&replacement).await?;
    assert_eq!(
        recorded_blocks(&after, &[4, 5]).await?,
        fork_hashes.map(Some)
    );

    writer.release_lease().await?;
    assert!(matches!(
        recorder.commit_spent_outputs(&replacement).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    drop(after);
    drop(before);
    drop(reader);
    env.cleanup().await
}
