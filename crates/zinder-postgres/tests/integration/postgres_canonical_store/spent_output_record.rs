//! The PostgreSQL spent-output record commits only runs that extend the
//! recorded heights with the stored blocks, and a replacement deletes the
//! records of the heights it replaces.

use zinder_postgres::{
    PostgresCanonicalSnapshot, PostgresSpentOutputSource, PostgresSpentOutputWriter,
};
use zinder_store::{
    CanonicalStoreError, SpentOutputCommit, SpentOutputResolver, SpentOutputRun,
    next_spent_output_run_range,
};

use super::{
    stalled_tree_state_verification::{STATEMENT_TIMEOUT, stalled_writer},
    *,
};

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

/// Records blocks 1 through 4 from `snapshot`, which retains them from block
/// 1, after refusing a run that skips the first retained block.
async fn record_blocks_1_through_4(
    recorder: &PostgresSpentOutputWriter,
    snapshot: &PostgresCanonicalSnapshot,
    hashes: &[BlockHash],
) -> Result<()> {
    let skipping = resolve(snapshot, (2, 4)).await?;
    assert!(
        refused(&recorder.commit_spent_outputs(skipping).await),
        "a run must start at the first retained block"
    );
    let whole = resolve(snapshot, (1, 4)).await?;
    let commit = recorder.commit_spent_outputs(whole.clone()).await?;
    assert_eq!(
        commit.map(|commit| commit.recorded_through),
        Some(BlockHeight::new(4))
    );
    assert!(
        refused(&recorder.commit_spent_outputs(whole).await),
        "a recorded run does not commit again"
    );
    assert_eq!(
        snapshot.spent_outputs_recorded_through().await?,
        Some(BlockHeight::new(4))
    );
    assert_eq!(
        recorded_blocks(snapshot, &[0, 1, 4, 5]).await?,
        [None, Some(hashes[0]), Some(hashes[3]), None]
    );
    Ok(())
}

/// Replaces blocks 4 and 5 with a fork above `parent` and returns the fork's
/// block hashes.
async fn replace_blocks_4_and_5(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    parent: BlockHash,
) -> Result<[BlockHash; 2]> {
    let fork_4 = build_synthetic_block(4, 9, parent, true)?;
    let fork_5 = build_synthetic_block(5, 9, fork_4.facts.block_header.block_hash, true)?;
    let fork_hashes = [
        fork_4.facts.block_header.block_hash,
        fork_5.facts.block_header.block_hash,
    ];
    writer
        .commit_live_replacement(
            BlockHeight::new(4),
            vec![(fork_4, Vec::new()), (fork_5, Vec::new())],
            activations,
            UnixTimestampMillis::new(1_700_000_002_000),
        )
        .await?;
    Ok(fork_hashes)
}

/// Appends block 6 above `parent`, records its spent outputs, and returns a
/// snapshot of the new tip.
async fn append_and_record_block_6(
    writer: &mut PostgresCanonicalWriter,
    reader: &PostgresCanonicalReader,
    activations: &NetworkUpgradeActivations,
    parent: BlockHash,
    settled_tip: BlockId,
) -> Result<PostgresCanonicalSnapshot> {
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: build_synthetic_block(6, 9, parent, true)?,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_003_000),
            },
            activations,
        )
        .await?;
    let (latest, _) = reader.refresh_snapshot().await?;
    writer
        .spent_output_writer()
        .commit_spent_outputs(resolve(&latest, (6, 6)).await?)
        .await?;
    Ok(latest)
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

    record_blocks_1_through_4(&recorder, &before, &hashes).await?;
    let stale = resolve(&before, (4, 4)).await?;

    let fork_hashes = replace_blocks_4_and_5(&mut writer, &activations, hashes[2]).await?;
    let (after, _) = reader.refresh_snapshot().await?;
    assert_eq!(
        after.spent_outputs_recorded_through().await?,
        Some(BlockHeight::new(3))
    );
    assert!(
        matches!(
            before.spent_outputs_recorded_through().await,
            Err(PostgresStoreError::SnapshotInvalidated { .. })
        ),
        "a snapshot of the replaced branch does not read the recorded heights"
    );
    assert_eq!(
        recorded_blocks(&after, &[3, 4, 5]).await?,
        [Some(hashes[2]), None, None]
    );
    assert!(
        refused(&recorder.commit_spent_outputs(stale).await),
        "a run that read a replaced block does not commit"
    );
    let gap = resolve(&after, (5, 5)).await?;
    assert!(refused(&recorder.commit_spent_outputs(gap).await));
    let replacement = resolve(&after, (4, 5)).await?;
    recorder.commit_spent_outputs(replacement.clone()).await?;
    assert_eq!(
        recorded_blocks(&after, &[4, 5]).await?,
        fork_hashes.map(Some)
    );

    let latest = append_and_record_block_6(
        &mut writer,
        &reader,
        &activations,
        fork_hashes[1],
        BlockId::new(BlockHeight::new(2), hashes[1]),
    )
    .await?;
    assert_eq!(
        after.spent_outputs_recorded_through().await?,
        Some(BlockHeight::new(5)),
        "a snapshot reads no recorded height above its visible tip"
    );

    writer.release_lease().await?;
    assert!(matches!(
        recorder.commit_spent_outputs(replacement).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    drop(latest);
    drop(after);
    drop(before);
    drop(reader);
    env.cleanup().await
}

/// A commit whose response never arrives fails at its client deadline
/// instead of holding the recording pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_commit_whose_response_never_arrives_fails_at_its_deadline() -> Result<()> {
    let (env, proxy, writer) = stalled_writer("spent_output_stalled_commit").await?;
    let network = sample_regtest_upgrade_activations().network();
    let (reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let range = next_spent_output_run_range(
        None,
        snapshot.history_bounds().first_available_height(),
        snapshot.chain_epoch().visible_tip_height,
    )
    .ok_or_else(|| eyre!("the store has no block to record"))?;
    let run = resolve(&snapshot, (range.start.value(), range.end.value())).await?;

    let mut withheld = proxy.withhold_next_commit_response();
    let commit = writer.spent_output_writer();
    let outcome =
        tokio::time::timeout(STATEMENT_TIMEOUT * 12, commit.commit_spent_outputs(run)).await?;

    assert!(withheld.try_recv().is_ok(), "the commit must reach COMMIT");
    assert!(
        matches!(
            outcome,
            Err(PostgresStoreError::WriteDeadlineElapsed { .. })
        ),
        "{outcome:?}"
    );
    drop(snapshot);
    drop(reader);
    drop(writer);
    env.cleanup().await
}
