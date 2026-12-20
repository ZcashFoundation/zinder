//! The PostgreSQL writer records the outputs each block spends as the
//! `RocksDB` writer records them.

use std::{sync::Arc, time::Duration};

use eyre::eyre;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockHeightRange, BlockId, TransparentLock, UnixTimestampMillis};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresSpentOutputSource,
    PostgresWriterConfig,
};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    RocksDbCanonicalBuilder, RocksDbCanonicalStore, RocksDbResourceBudget, SpentOutputResolver,
};
use zinder_testkit::{MockNodeSource, NU8_ACTIVATION_HEIGHT, Nu8RegtestChain};

use super::{
    drop_fixture_schema, fixture_writer_config,
    nu8_chain::{nu8_node, reader_config},
    postgres_ingest_fixture, run_until,
};

/// Script budgets each block is read within: no script, one P2PKH script
/// but not two, and every script.
const SCRIPT_BUDGETS: [u64; 3] = [0, 30, u64::MAX];

/// The PostgreSQL writer's recording pass records the NU8 fixture chain's
/// spent outputs exactly as the `RocksDB` store records them.
///
/// The chain spends script and post-quantum outputs in version 5 and
/// version 7 transactions. Every height from genesis to one above the tip
/// reads the same full record, values, and budgeted record from both
/// engines.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_records_the_spent_outputs_rocksdb_records() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let activations = Arc::new(chain.activations().clone());
    let tip = chain.tip()?;
    let tip = BlockId::new(tip.height, tip.hash);
    let mut fixture = postgres_ingest_fixture(
        None,
        "spent_outputs",
        CancellationToken::new(),
        nu8_node(&chain, tip)?,
    )?;
    fixture.command_config.spent_output_recording_enabled = true;
    fixture.command_config.runtime_config.reorg_window_blocks =
        tip.height.value() - (NU8_ACTIVATION_HEIGHT.value() - 1);
    let config = fixture_writer_config(&fixture)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    run_until(&fixture, &fixture.nodes, &activations, &readiness, || {
        recorded_through_is(&config, tip.height)
    })
    .await?;

    let (_temporary, rocksdb) = recorded_rocksdb_store(&chain).await?;
    let (reader, postgres, _) = PostgresCanonicalReader::open(reader_config(&config)).await?;
    assert_eq!(
        postgres.spent_outputs_recorded_through().await?,
        rocksdb.spent_outputs_recorded_through()?,
    );
    let heights = (0..=tip.height.value() + 1)
        .map(BlockHeight::new)
        .collect::<Vec<_>>();
    assert_engines_read_the_same_record(&rocksdb, &postgres, &heights).await?;
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let source = PostgresSpentOutputSource::new(&postgres, runtime);
        assert_identical_encodings(&rocksdb, &source, tip.height)
    })
    .await??;
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

/// Resolve one block at a time on PostgreSQL so spends of earlier blocks
/// take the canonical lookup even when the other engine resolves them in-run.
fn assert_identical_encodings(
    rocksdb: &RocksDbCanonicalStore,
    postgres: &PostgresSpentOutputSource<'_>,
    tip: BlockHeight,
) -> eyre::Result<()> {
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), tip);
    let together = rocksdb.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range)?;
    assert_eq!(
        together.records().last().map(|row| row.block().height),
        Some(tip)
    );
    let mut resolver = SpentOutputResolver::new(0);
    for expected in together.records() {
        let height = expected.block().height;
        let separate =
            resolver.resolve_run(postgres, BlockHeightRange::inclusive(height, height))?;
        let [actual] = separate.records() else {
            return Err(eyre!(
                "expected one spent-output record at {}",
                height.value()
            ));
        };
        assert_eq!(actual.block(), expected.block());
        assert_eq!(actual.row(), expected.row());
        assert_eq!(actual.script_chunks(), expected.script_chunks());
    }
    Ok(())
}

/// Checks every read of the record at `heights` in both engines, and that
/// the record spends both lock kinds.
async fn assert_engines_read_the_same_record(
    rocksdb: &RocksDbCanonicalStore,
    postgres: &PostgresCanonicalSnapshot,
    heights: &[BlockHeight],
) -> eyre::Result<()> {
    let records = rocksdb.block_spent_outputs_at_heights(heights)?;
    assert_eq!(
        postgres.block_spent_outputs_at_heights(heights).await?,
        records
    );
    assert_eq!(
        postgres
            .block_spent_output_values_at_heights(heights)
            .await?,
        rocksdb.block_spent_output_values_at_heights(heights)?,
    );
    for height in heights {
        for budget in SCRIPT_BUDGETS {
            assert_eq!(
                postgres
                    .block_spent_outputs_within_budget(*height, budget)
                    .await?,
                rocksdb.block_spent_outputs_within_budget(*height, budget)?,
                "the record at {} within {budget} script bytes",
                height.value()
            );
        }
    }
    let spent = records
        .iter()
        .flatten()
        .flat_map(|record| &record.spent_outputs)
        .collect::<Vec<_>>();
    assert!(
        spent
            .iter()
            .any(|output| matches!(output.lock, TransparentLock::Script { .. }))
    );
    assert!(
        spent
            .iter()
            .any(|output| matches!(output.lock, TransparentLock::PostQuantum { .. }))
    );
    Ok(())
}

/// Whether the PostgreSQL store records spent outputs through `height`.
async fn recorded_through_is(
    config: &PostgresWriterConfig,
    height: BlockHeight,
) -> eyre::Result<bool> {
    if !zinder_postgres::probe_ready_store(&config.pool, zinder_core::Network::ZcashRegtest).await?
    {
        return Ok(false);
    }
    let (_reader, snapshot, _) = PostgresCanonicalReader::open(reader_config(config)).await?;
    Ok(snapshot.spent_outputs_recorded_through().await? == Some(height))
}

/// Builds a `RocksDB` store of every fixture block through production
/// construction and records its spent outputs.
async fn recorded_rocksdb_store(
    chain: &Nu8RegtestChain,
) -> eyre::Result<(tempfile::TempDir, RocksDbCanonicalStore)> {
    let temporary = tempfile::tempdir()?;
    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre!("the NU8 fixture holds no block"))?;
    let tip = chain.tip()?;
    let tip = BlockId::new(tip.height, tip.hash);
    let builder = RocksDbCanonicalBuilder::create_fresh(
        temporary.path().join("canonical"),
        CanonicalStoreBuildPlan::complete(
            chain.activations(),
            first.block_time_seconds.saturating_sub(1),
            tip,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(3)?,
        )?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source = MockNodeSource::from_blocks(chain.source_blocks().values().cloned())
        .with_checkpoints(chain.tree_state_checkpoints()?.into_values());
    let construction = crate::CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::new(chain.activations().clone()),
    );
    let built = crate::load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    let store = validated.publish_baseline(publication)?;
    store.record_spent_outputs_through_visible_tip(&mut SpentOutputResolver::default())?;
    Ok((temporary, store))
}
