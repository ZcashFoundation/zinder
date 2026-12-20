//! The history-proof cases against a `PostgreSQL` light-client proof store,
//! and byte equality with the `RocksDB` store built from the same blocks.
//!
//! Each store keeps its rows in its own schema of the disposable database
//! that `ZINDER_TEST_POSTGRES_DATABASE_URL` names, and drops the schema when
//! it is dropped.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use eyre::{OptionExt as _, eyre};
use tempfile::TempDir;
use zinder_client::{BlockSelector, ChainIndex, ChainSnapshot, IndexerError};
use zinder_core::{BlockHeight, BlockId, NetworkUpgradeActivations};
use zinder_ingest::RawBlobPolicy;
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresPoolConfig,
    PostgresReaderConfig, PostgresSslMode, PostgresWriterConfig,
};
use zinder_query::{CanonicalReader, PostgresSnapshotReader};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{CanonicalReorgPolicy, CanonicalStoreBuildPlan};
use zinder_testkit::postgres::drop_test_schema;

use super::{
    cases,
    chain::{BASELINE_SETTLED, BASELINE_TIP, Branch, HistoryBranches, REORG_WINDOW_BLOCKS},
    rocksdb::RocksDbHistoryStore,
    server::{HistoryStore, MAIN_TIP},
};

const DATABASE_URL_VARIABLE: &str = "ZINDER_TEST_POSTGRES_DATABASE_URL";
const CURSOR_AUTH_KEY: [u8; 32] = [0x42; 32];

/// Numbers the schemas of one test process.
static NEXT_SCHEMA: AtomicU32 = AtomicU32::new(0);

/// A `PostgreSQL` canonical writer of the fixture, with readers admitted
/// afresh beside it.
pub(super) struct PostgresHistoryStore {
    writer: PostgresCanonicalWriter,
    activations: Arc<NetworkUpgradeActivations>,
    policy: RawBlobPolicy,
    blob_store: Arc<dyn SegmentBlobStore>,
    _segments: TempDir,
    // Declared last, so the writer's connections close before the schema
    // is dropped.
    schema: TestSchema,
}

impl HistoryStore for PostgresHistoryStore {
    async fn publish(
        chain: &HistoryBranches,
        policy: RawBlobPolicy,
        proofs: bool,
    ) -> eyre::Result<Self> {
        let activations = Arc::clone(chain.activations());
        let schema = TestSchema::create().await?;
        let segments = TempDir::new()?;
        let blob_store: Arc<dyn SegmentBlobStore> =
            Arc::new(FsSegmentBlobStore::open(segments.path())?);
        let config = PostgresWriterConfig::new(
            schema.pool_config(),
            Arc::clone(&blob_store),
            "history-proof",
        );
        let config = if proofs {
            config.with_light_client_proofs(&activations)
        } else {
            config
        };
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            chain.genesis_time_seconds(),
            chain.block_id(Branch::Main, BASELINE_TIP)?,
            policy.to_retention(),
            CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        )?
        .with_light_client_proofs(proofs)?;
        let blocks = (1..=BASELINE_TIP.value())
            .map(|height| {
                let height = BlockHeight::new(height);
                let mut block = chain.build_block(Branch::Main, height, policy, proofs)?;
                if height != BASELINE_TIP {
                    block.tree_state_checkpoint = None;
                }
                Ok(block)
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
        let mut builder =
            PostgresCanonicalBuilder::begin_construction(config, build_plan, CURSOR_AUTH_KEY)
                .await?;
        builder.bulk_load_blocks(blocks, Vec::new()).await?;
        builder
            .confirm_source_tip_checkpoint(chain.checkpoint(Branch::Main, BASELINE_TIP)?)
            .await?;
        let (writer, _) = builder
            .finish_baseline(
                chain.block_id(Branch::Main, BASELINE_SETTLED)?,
                chain.created_at(Branch::Main, BASELINE_TIP)?,
                &activations,
            )
            .await?;
        Ok(Self {
            writer,
            activations,
            policy,
            blob_store,
            _segments: segments,
            schema,
        })
    }

    async fn extend_main(
        &mut self,
        chain: &HistoryBranches,
        through: BlockHeight,
    ) -> eyre::Result<()> {
        self.append_through(chain, Branch::Main, through).await
    }

    async fn reorg(&mut self, chain: &HistoryBranches) -> eyre::Result<()> {
        let first_replaced = chain
            .fork_height()
            .next()
            .ok_or_eyre("the fork height cannot advance")?;
        let tip = chain.tip(Branch::Replacement)?;
        // Like the follower, replace up to one window above the settled tip and
        // append the rest.
        let settled = settled_below(chain, Branch::Main, self.visible_tip().height)?;
        let replaced_through = tip.height.min(BlockHeight::new(
            settled.height.value() + REORG_WINDOW_BLOCKS,
        ));
        let replacement = (first_replaced.value()..=replaced_through.value())
            .map(|height| {
                let block = chain.build_block(
                    Branch::Replacement,
                    BlockHeight::new(height),
                    self.policy,
                    self.writer.light_client_proofs(),
                )?;
                Ok((block, Vec::new()))
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        self.writer
            .commit_live_replacement(
                first_replaced,
                replacement,
                &self.activations,
                chain.created_at(Branch::Replacement, replaced_through)?,
            )
            .await?;
        self.append_through(chain, Branch::Replacement, tip.height)
            .await
    }

    async fn canonical_reader(&mut self) -> eyre::Result<Arc<dyn CanonicalReader>> {
        let config = PostgresReaderConfig::new(
            self.schema.pool_config(),
            Arc::clone(&self.blob_store),
            self.activations.network(),
        );
        let (_, snapshot, _) = zinder_postgres::PostgresCanonicalReader::open(config).await?;
        Ok(Arc::new(PostgresSnapshotReader::new(snapshot)))
    }
}

impl PostgresHistoryStore {
    async fn append_through(
        &mut self,
        chain: &HistoryBranches,
        branch: Branch,
        through: BlockHeight,
    ) -> eyre::Result<()> {
        let mut next = self.visible_tip().height;
        while next < through {
            next = next.next().ok_or_eyre("the visible tip cannot advance")?;
            self.writer
                .commit_live_append(
                    LiveAppendCommit {
                        block: chain.build_block(
                            branch,
                            next,
                            self.policy,
                            self.writer.light_client_proofs(),
                        )?,
                        subtree_roots: Vec::new(),
                        settled_tip: settled_below(chain, branch, next)?,
                        created_at: chain.created_at(branch, next)?,
                    },
                    &self.activations,
                )
                .await?;
        }
        Ok(())
    }

    fn visible_tip(&self) -> BlockId {
        self.writer.event_fence().visible_tip()
    }
}

/// The settled tip the follower publishes with the block at `height`: the
/// reorg window below it, and never below the baseline's.
fn settled_below(
    chain: &HistoryBranches,
    branch: Branch,
    height: BlockHeight,
) -> eyre::Result<BlockId> {
    let settled = height
        .value()
        .saturating_sub(REORG_WINDOW_BLOCKS)
        .max(BASELINE_SETTLED.value());
    chain.block_id(branch, BlockHeight::new(settled))
}

/// One store's schema, dropped with it.
struct TestSchema {
    database_url: String,
    name: String,
}

impl TestSchema {
    /// Names an empty schema of the test database, dropping one a crashed
    /// process left under the same name.
    async fn create() -> eyre::Result<Self> {
        let database_url = std::env::var(DATABASE_URL_VARIABLE)
            .map_err(|_| eyre!("{DATABASE_URL_VARIABLE} must name a disposable database"))?;
        let schema = Self {
            database_url,
            name: format!(
                "zpg_history_proof_{}_{}",
                std::process::id(),
                NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed)
            ),
        };
        schema.drop_schema().await?;
        Ok(schema)
    }

    fn pool_config(&self) -> PostgresPoolConfig {
        let mut pool = PostgresPoolConfig::new(self.database_url.clone().into(), &self.name);
        pool.ssl_mode = PostgresSslMode::Prefer;
        pool
    }

    async fn drop_schema(&self) -> eyre::Result<()> {
        let (client, connection) =
            tokio_postgres::connect(&self.database_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let dropped = drop_test_schema(&client, &self.name).await;
        drop(client);
        driver.abort();
        Ok(dropped?)
    }
}

impl Drop for TestSchema {
    #[allow(
        clippy::disallowed_methods,
        reason = "test fixture runs synchronous cleanup from a multi-thread test runtime"
    )]
    fn drop(&mut self) {
        // Blocking needs a multi-threaded runtime; the database is
        // disposable, so cleanup is best effort.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            let _ = tokio::task::block_in_place(|| {
                #[allow(
                    clippy::disallowed_methods,
                    reason = "synchronous Drop test cleanup uses block_in_place on a multi-thread runtime"
                )]
                runtime.block_on(tokio::time::timeout(
                    Duration::from_secs(10),
                    self.drop_schema(),
                ))
            });
        }
    }
}

macro_rules! postgres_cases {
    ($($case:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
            async fn $case() -> eyre::Result<()> {
                cases::$case::<PostgresHistoryStore>().await
            }
        )+
    };
}

postgres_cases!(
    scans_handle_pin_expiry_between_witness_pages,
    dense_witness_pages_bind_a_v6_sapling_spend,
    authenticated_scans_follow_the_named_branch,
    authenticated_scans_reject_changed_fields_and_missing_blocks,
    disabled_proofs_do_not_change_ordinary_reads,
    proof_wire_limits_and_pins_are_enforced,
    anchored_tree_states_verify_in_every_history_epoch,
    one_proof_bridges_every_activation_under_the_anchor,
    consensus_headers_are_the_fixture_headers,
    an_anchor_the_server_does_not_serve_is_refused,
    a_trusted_schedule_or_proof_that_disagrees_fails_closed,
    a_reorg_across_an_activation_serves_the_winning_branch,
);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn full_and_lean_stores_serve_identical_history_evidence() -> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let lean = cases::deploy::<PostgresHistoryStore>(&chain, RawBlobPolicy::None).await?;
    let full = cases::deploy::<PostgresHistoryStore>(&chain, RawBlobPolicy::All).await?;
    assert_eq!(
        cases::served_evidence(&lean.connect()?, &chain, Branch::Main).await?,
        cases::served_evidence(&full.connect()?, &chain, Branch::Main).await?,
    );
    lean.shut_down().await?;
    full.shut_down().await
}

/// A `PostgreSQL` store and a `RocksDB` store written from the same blocks
/// serve byte-identical consensus headers and history proofs before and
/// after the reorg.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_and_rocksdb_serve_identical_history_evidence() -> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let mut rocksdb = cases::deploy::<RocksDbHistoryStore>(&chain, RawBlobPolicy::None).await?;
    let mut postgres = cases::deploy::<PostgresHistoryStore>(&chain, RawBlobPolicy::None).await?;
    for branch in [Branch::Main, Branch::Replacement] {
        if branch == Branch::Replacement {
            rocksdb.reorg(&chain).await?;
            postgres.reorg(&chain).await?;
        }
        let from_rocksdb = cases::served_evidence(&rocksdb.connect()?, &chain, branch).await?;
        let from_postgres = cases::served_evidence(&postgres.connect()?, &chain, branch).await?;
        assert_eq!(from_rocksdb, from_postgres, "{branch:?}");
    }
    rocksdb.shut_down().await?;
    postgres.shut_down().await
}

async fn wait_for_both_history_reads(
    lock: &tokio_postgres::Transaction<'_>,
    table: &str,
) -> eyre::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: i64 = lock
                .query_one(
                    "SELECT count(DISTINCT pid) FROM pg_locks
                     WHERE relation = to_regclass($1) AND NOT granted AND mode = 'AccessShareLock'",
                    &[&table],
                )
                .await?
                .get(0);
            if waiting == 2 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn cancelled_history_calls_still_count_while_their_sql_is_blocked() -> eyre::Result<()> {
    use zinder_query::{
        QueryError, WalletQueryApi as _, WalletServingPairSlot, WalletServingQuery,
        WalletServingReadPair,
    };

    let chain = HistoryBranches::load()?;
    let mut store = PostgresHistoryStore::publish(&chain, RawBlobPolicy::None, true).await?;
    let pair = WalletServingReadPair::canonical_only(store.canonical_reader().await?)?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    let anchor = store.visible_tip();
    let height = BlockHeight::new(2);
    let header = || query.consensus_header_by_selector(BlockSelector::from_height(height), None);
    let proof = || query.history_proof(anchor, vec![height], None);

    let (mut client, connection) =
        tokio_postgres::connect(&store.schema.database_url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    let table = format!("{}.light_client_proof", store.schema.name);
    lock.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        .await?;
    // Drop both callers only once PostgreSQL has started both statements.
    tokio::select! {
        blocked = wait_for_both_history_reads(&lock, &table) => blocked?,
        result = header() => return Err(eyre!("header returned while locked: {:?}", result.err())),
        result = proof() => return Err(eyre!("proof returned while locked: {:?}", result.err())),
    }
    let third = tokio::time::timeout(Duration::from_secs(3), header()).await;
    lock.rollback().await?;
    drop(client);
    driver.await??;
    assert!(matches!(third?, Err(QueryError::HistoryProofLimitReached)));
    tokio::try_join!(header(), proof())?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn displaced_pin_takes_precedence_over_cached_tip_refusals() -> eyre::Result<()> {
    #[derive(Debug, Clone, Copy)]
    enum FirstRead {
        Proof(BlockId),
        ConsensusHeader,
        Header,
    }

    let chain = HistoryBranches::load()?;
    let winner = chain.tip(Branch::Replacement)?;
    let alternate = chain.block_id(Branch::Replacement, MAIN_TIP)?;
    assert!(winner.height > MAIN_TIP);
    // Each refusal must discover the reorg itself, before another request retires the pair.
    for first in [
        FirstRead::Proof(alternate),
        FirstRead::Proof(winner),
        FirstRead::ConsensusHeader,
        FirstRead::Header,
    ] {
        let mut deployment =
            cases::deploy::<PostgresHistoryStore>(&chain, RawBlobPolicy::None).await?;
        let index = deployment.connect()?;
        let snapshot = ChainSnapshot::capture(&index).await?;
        let pin = Some(snapshot.chain_epoch().pin());
        deployment.replace_before_refresh(&chain).await?;
        let selector = BlockSelector::Height(winner.height);
        let result = match first {
            FirstRead::Proof(anchor) => index
                .history_proof(anchor, &[BlockHeight::new(25)], pin)
                .await
                .map(|_| ()),
            FirstRead::ConsensusHeader => index
                .consensus_header_by_selector(selector, pin)
                .await
                .map(|_| ()),
            FirstRead::Header => index
                .block_header_by_selector(selector, pin)
                .await
                .map(|_| ()),
        };
        deployment.shut_down().await?;
        assert!(
            matches!(result, Err(IndexerError::ChainEpochPinUnavailable)),
            "{first:?}: {result:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_displaced_pin_cannot_finish_a_proof_with_a_cached_state() -> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let mut deployment = cases::deploy::<PostgresHistoryStore>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let snapshot = ChainSnapshot::capture(&index).await?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let heights = [BlockHeight::new(19), BlockHeight::new(20)];
    let states = snapshot.verified_tree_states_at(&heights, &anchor).await?;

    // Both settled blocks survive. Only the view that served the proof has changed.
    let verified = snapshot.verified_history(&anchor, &heights).await?;
    for (state, block) in states.iter().zip(&verified) {
        assert_eq!(state.block(), block);
        assert_eq!(
            block.block_id(),
            chain.block_id(Branch::Replacement, block.block_id().height)?
        );
    }
    deployment.replace_before_refresh(&chain).await?;
    let read = snapshot.tree_state_at(heights[0]).await.map(|_| ());
    deployment.shut_down().await?;
    assert!(
        matches!(read, Err(IndexerError::ChainEpochPinUnavailable)),
        "cached state read under a displaced pin returned {read:?}"
    );
    Ok(())
}
