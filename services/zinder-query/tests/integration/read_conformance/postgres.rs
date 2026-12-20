//! The canonical, chain event, coverage, `ChainIndex`, and spent-output
//! conformance cases run against the `PostgreSQL` reader, beside the
//! `ChainIndex` mempool reads only a `PostgreSQL` query serves from storage.
//!
//! Each harness keeps its store in its own schema of the database that
//! `ZINDER_TEST_POSTGRES_DATABASE_URL` names, and drops the schema when it is
//! dropped, so a reader it opens must not outlive it. Readers run as a role
//! that may only use the schema and select from its tables, the privileges a
//! production reader role holds.

mod reorg_halt;

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use eyre::{ensure, eyre};
use tempfile::TempDir;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, ChainFreshness, Network, NetworkUpgradeActivations,
    wire::encode_zinder_native_chain_name,
};
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalSnapshot, PostgresCanonicalWriter,
    PostgresMempoolReader, PostgresMempoolWriter, PostgresPoolConfig, PostgresReaderConfig,
    PostgresSpentOutputSource, PostgresSslMode, PostgresWalletSnapshot, PostgresWriterConfig,
    PostgresWriterFreshnessPublisher, PostgresWriterReorgHalt, WALLET_REQUIRED_TABLES,
    render_wallet_schema_ddl,
};
use zinder_query::{
    NativeIndexGrpcAdapter, OpenedPostgresCanonical, PostgresLiveMempool, PostgresSnapshotReader,
    PostgresWalletReader, WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery,
};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, canonical_live_blocks, postgres::drop_test_schema,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_projector::{
    postgres_build::{PostgresWalletBuildOptions, build_postgres_wallet_from_canonical},
    postgres_follow::{
        PostgresWalletFollowOptions, PostgresWalletFollowSession, PostgresWalletFollowStep,
    },
};

use zinder_store::{SpentOutputResolver, next_spent_output_run_range};

use super::{
    ReaderHarness, ReplacedFence, ScheduleRevisionHarness, WalletReaderHarness,
    follow_blocks::{
        FollowEndpoint, FollowHarness, WriterAttestation, canonical_only_pair, pin_retention,
    },
    follow_blocks_conformance,
    rocksdb::RocksDbReaderHarness,
    schedule_revision_conformance, shared_reader_conformance, spent_output_conformance,
    spent_outputs::SpentOutputHarness,
    store_lineage_conformance, wallet_reader_conformance,
};

mod transaction_work;
mod wallet_pairing;

const DATABASE_URL_VARIABLE: &str = "ZINDER_TEST_POSTGRES_DATABASE_URL";

/// Numbers the schemas of one test process.
static NEXT_SCHEMA: AtomicU32 = AtomicU32::new(0);

/// A `PostgreSQL` canonical writer, with each reader admitted afresh beside
/// it.
pub(crate) struct PostgresReaderHarness {
    writer: PostgresCanonicalWriter,
    activations: NetworkUpgradeActivations,
    blob_store: Arc<dyn SegmentBlobStore>,
    segments: TempDir,
    wallet_built: bool,
    // Declared last, so the writer's connections close before the schema is
    // dropped.
    schema: TestSchema,
}

/// The `PostgreSQL` and `RocksDB` readers of one published baseline.
struct PublishedReaders {
    postgres: PostgresSnapshotReader,
    rocksdb: <RocksDbReaderHarness as ReaderHarness>::Canonical,
    // Declared after the readers, so each reader closes before its store.
    _postgres_harness: PostgresReaderHarness,
    _rocksdb_harness: RocksDbReaderHarness,
}

impl PublishedReaders {
    fn publish(baseline: &CanonicalBaseline<'_>) -> eyre::Result<Self> {
        let activations = sample_regtest_upgrade_activations();
        let mut postgres_harness = PostgresReaderHarness::publish(baseline, &activations)?;
        let mut rocksdb_harness = RocksDbReaderHarness::publish(baseline, &activations)?;
        Ok(Self {
            postgres: postgres_harness.canonical_reader()?,
            rocksdb: rocksdb_harness.canonical_reader()?,
            _postgres_harness: postgres_harness,
            _rocksdb_harness: rocksdb_harness,
        })
    }
}

impl ReaderHarness for PostgresReaderHarness {
    type Canonical = PostgresSnapshotReader;

    // A reader confirms on every read that its pinned tip is still the stored
    // best chain, so a reorg that replaces that tip invalidates it.
    const REPLACED_FENCE: ReplacedFence = ReplacedFence::Invalidated;

    fn publish(
        baseline: &CanonicalBaseline<'_>,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<Self> {
        UnbuiltStore::create()?.build(baseline, activations)
    }

    fn append_live_block(
        &mut self,
        chain: &ChainFixture,
        settled_tip: BlockId,
    ) -> eyre::Result<()> {
        self.append_canonical_live_block_only(chain, settled_tip)?;
        if self.wallet_built {
            self.sync_wallet_store()?;
        }
        Ok(())
    }

    fn replace_live_blocks(
        &mut self,
        replacement_chain: &ChainFixture,
        first_replaced_height: BlockHeight,
    ) -> eyre::Result<()> {
        self.replace_canonical_live_blocks_only(replacement_chain, first_replaced_height)?;
        if self.wallet_built {
            self.sync_wallet_store()?;
        }
        Ok(())
    }

    fn prune_chain_events_before(&mut self, oldest_retained_sequence: u64) -> eyre::Result<()> {
        block_on(self.writer.prune_events_before(oldest_retained_sequence))?;
        Ok(())
    }

    fn canonical_reader(&mut self) -> eyre::Result<PostgresSnapshotReader> {
        Ok(PostgresSnapshotReader::new(self.snapshot()?))
    }
}

impl SpentOutputHarness for PostgresReaderHarness {
    /// Records runs as the ingest recording pass does: resolved on a
    /// blocking thread from a snapshot, then committed under the writer's
    /// fence.
    #[allow(
        clippy::disallowed_methods,
        reason = "test fixture runs synchronous cleanup from a multi-thread test runtime"
    )]
    fn record_spent_outputs(&mut self) -> eyre::Result<()> {
        let snapshot = self.snapshot()?;
        let spent_output_writer = self.writer.spent_output_writer();
        let mut resolver = SpentOutputResolver::default();
        while let Some(range) = next_spent_output_run_range(
            block_on(snapshot.spent_outputs_recorded_through())?,
            snapshot.history_bounds().first_available_height(),
            snapshot.chain_epoch().visible_tip_height,
        ) {
            let run = tokio::task::block_in_place(|| {
                resolver.resolve_run(
                    &PostgresSpentOutputSource::new(&snapshot, Handle::current()),
                    range,
                )
            })?;
            block_on(spent_output_writer.commit_spent_outputs(run))?;
        }
        Ok(())
    }
}

impl WalletReaderHarness for PostgresReaderHarness {
    type Wallet = PostgresWalletReader;

    // Every PostgresWalletReader validates on read that its pinned fork has not
    // been displaced by a reorg, so a reorg replacing its tip invalidates it.
    const WALLET_REPLACED_FENCE: ReplacedFence = ReplacedFence::Invalidated;

    fn wallet_reader(&mut self) -> eyre::Result<PostgresWalletReader> {
        self.ensure_wallet_synced()?;
        let snapshot = block_on(PostgresWalletSnapshot::open(
            self.schema.wallet_reader_pool_config()?,
            self.activations.network(),
        ))?;
        Ok(PostgresWalletReader::new(snapshot)?)
    }
}

impl PostgresReaderHarness {
    /// Opens a `PostgreSQL` wallet reader pinned at an explicit tip.
    pub(crate) fn wallet_reader_at_tip(
        &mut self,
        pinned_tip: BlockId,
    ) -> eyre::Result<PostgresWalletReader> {
        self.ensure_wallet_synced()?;
        let snapshot = block_on(PostgresWalletSnapshot::open_at_tip(
            self.schema.wallet_reader_pool_config()?,
            self.activations.network(),
            pinned_tip,
        ))?;
        Ok(PostgresWalletReader::new(snapshot)?)
    }

    fn ensure_wallet_synced(&mut self) -> eyre::Result<()> {
        if self.wallet_built {
            self.sync_wallet_store()
        } else {
            self.build_wallet_store()
        }
    }

    fn build_wallet_store(&mut self) -> eyre::Result<()> {
        let canonical_snapshot = self.snapshot()?;
        let wallet_schema = self.schema.wallet_schema_name();
        let ddl = render_wallet_schema_ddl(
            &wallet_schema,
            &self.schema.name,
            self.activations.network(),
        )?;
        let role = self.schema.reader_role();
        let readable_tables = WALLET_REQUIRED_TABLES
            .iter()
            .copied()
            .filter(|table| *table != "wallet_writer_fence")
            .chain(["store_header_v1", "schema_migrations_v1"])
            .map(|table| format!("{wallet_schema}.{table}"))
            .collect::<Vec<_>>()
            .join(", ");
        let grants = format!(
            "DO $$ BEGIN CREATE ROLE {role}; \
             EXCEPTION WHEN duplicate_object THEN NULL; END $$; \
             GRANT {role} TO CURRENT_USER; \
             GRANT USAGE ON SCHEMA {wallet_schema} TO {role}; \
             GRANT SELECT ON {readable_tables} TO {role}; \
             ALTER DEFAULT PRIVILEGES IN SCHEMA {wallet_schema} GRANT SELECT ON TABLES TO {role};"
        );
        block_on(self.schema.execute_batch(&format!("{ddl}\n{grants}")))?;

        let reader_config = PostgresReaderConfig::new(
            self.schema.pool_config(),
            Arc::clone(&self.blob_store),
            self.activations.network(),
        );
        let options = PostgresWalletBuildOptions::new(
            reader_config,
            self.schema.wallet_pool_config(),
            "read-conformance-wallet-builder",
            canonical_snapshot.reorg_window_blocks(),
        );
        block_on(build_postgres_wallet_from_canonical(options))?;
        self.wallet_built = true;
        Ok(())
    }

    fn sync_wallet_store(&self) -> eyre::Result<()> {
        let reader_config = PostgresReaderConfig::new(
            self.schema.pool_config(),
            Arc::clone(&self.blob_store),
            self.activations.network(),
        );
        let mut options = PostgresWalletFollowOptions::new(
            reader_config,
            self.schema.wallet_pool_config(),
            "read-conformance-wallet-follower",
        );
        options.secondary_catchup_interval = Duration::from_millis(10);
        block_on(async {
            let mut session = PostgresWalletFollowSession::open(options).await?;
            loop {
                match session.step().await? {
                    PostgresWalletFollowStep::CaughtUp { .. } => break,
                    PostgresWalletFollowStep::Applied { .. }
                    | PostgresWalletFollowStep::Reconverge => {}
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "PostgresWalletFollowStep is #[non_exhaustive]"
                    )]
                    other @ (PostgresWalletFollowStep::ParkedLogicalByteLimit { .. }
                    | PostgresWalletFollowStep::Cancelled)
                    | other => {
                        return Err(eyre!("unexpected wallet follow step: {other:?}"));
                    }
                }
            }
            session.close().await?;
            Ok(())
        })
    }
}

impl PostgresReaderHarness {
    /// Admits a snapshot at the current fence.
    fn snapshot(&self) -> eyre::Result<PostgresCanonicalSnapshot> {
        Ok(self.open_reader()?.1)
    }

    /// Admits a fresh reader and the snapshot it opened at the current fence.
    fn open_reader(
        &self,
    ) -> eyre::Result<(
        zinder_postgres::PostgresCanonicalReader,
        PostgresCanonicalSnapshot,
    )> {
        let (reader, snapshot, _) = self.open_reader_with_fence()?;
        Ok((reader, snapshot))
    }

    /// Admits a fresh reader, with the snapshot it opened and the writer
    /// fence recorded beside it.
    fn open_reader_with_fence(&self) -> eyre::Result<OpenedPostgresCanonical> {
        let config = PostgresReaderConfig::new(
            self.schema.reader_pool_config()?,
            Arc::clone(&self.blob_store),
            self.activations.network(),
        );
        Ok(block_on(zinder_postgres::PostgresCanonicalReader::open(
            config,
        ))?)
    }

    /// Records the writer's halt on a fork deeper than its reorg window, as a
    /// writer that parks does before it releases its lease.
    fn record_reorg_halt(&self, halt: PostgresWriterReorgHalt) -> eyre::Result<()> {
        block_on(self.writer.record_reorg_halt(halt))?;
        Ok(())
    }

    /// Clears the recorded halt, as a writer whose node confirms the stored
    /// tip does, and returns whether the store held one.
    fn clear_reorg_halt(&self) -> eyre::Result<bool> {
        Ok(block_on(self.writer.clear_reorg_halt())?)
    }

    /// Opens a reader of the store's mempool tables.
    fn mempool_reader(&self) -> eyre::Result<PostgresMempoolReader> {
        Ok(self.open_reader()?.0.mempool_reader())
    }

    /// Takes the mempool writer lease that publishes the store's mempool
    /// tables.
    fn mempool_writer(&self) -> eyre::Result<PostgresMempoolWriter> {
        Ok(block_on(self.writer.open_mempool_writer())?)
    }

    /// Moves the mempool writer's last loss of tip certification, and the
    /// visible tip's publication, `elapsed` into the past.
    fn backdate_tip_certification_loss(&self, elapsed: Duration) -> eyre::Result<()> {
        block_on(self.schema.backdate_tip_certification_loss(elapsed))
    }
}

impl PostgresReaderHarness {
    /// Runs `statement` against the store, with `{schema}` naming its schema,
    /// and returns the number of rows it changed.
    fn execute(&self, statement: &str) -> eyre::Result<u64> {
        block_on(self.schema.execute(statement))
    }

    /// The environment of a light-wallet query that reads this store as the
    /// reader role.
    fn query_environment(&self) -> eyre::Result<Vec<(String, String)>> {
        query_environment(&self.schema, &self.segments, self.activations.network())
    }

    /// Appends one canonical live block without advancing the wallet projection.
    pub(super) fn append_canonical_live_block_only(
        &mut self,
        chain: &ChainFixture,
        settled_tip: BlockId,
    ) -> eyre::Result<()> {
        let height = self
            .writer
            .event_fence()
            .visible_tip()
            .height
            .next()
            .ok_or_else(|| eyre!("the visible tip height cannot advance"))?;
        let live = canonical_live_blocks(
            chain,
            BlockHeightRange::inclusive(height, height),
            &self.activations,
        )?
        .pop()
        .ok_or_else(|| eyre!("the appended range holds its block"))?;
        block_on(self.writer.commit_live_append(
            LiveAppendCommit {
                block: live.block,
                subtree_roots: live.subtree_roots,
                settled_tip,
                created_at: live.created_at,
            },
            &self.activations,
        ))?;
        Ok(())
    }

    /// Replaces canonical live blocks from `first_replaced_height` without
    /// advancing the wallet projection.
    pub(super) fn replace_canonical_live_blocks_only(
        &mut self,
        replacement_chain: &ChainFixture,
        first_replaced_height: BlockHeight,
    ) -> eyre::Result<()> {
        let tip_height = replacement_chain
            .tip_height()
            .ok_or_else(|| eyre!("a replacement chain has blocks"))?;
        let blocks = canonical_live_blocks(
            replacement_chain,
            BlockHeightRange::inclusive(first_replaced_height, tip_height),
            &self.activations,
        )?;
        let created_at = blocks
            .last()
            .map(|live| live.created_at)
            .ok_or_else(|| eyre!("a replacement holds at least one block"))?;
        let replacement = blocks
            .into_iter()
            .map(|live| (live.block, live.subtree_roots))
            .collect();
        block_on(self.writer.commit_live_replacement(
            first_replaced_height,
            replacement,
            &self.activations,
            created_at,
        ))?;
        Ok(())
    }

    /// Cold-builds the PostgreSQL wallet projection if it has not been built yet.
    pub(super) fn ensure_wallet_built(&mut self) -> eyre::Result<()> {
        if !self.wallet_built {
            self.build_wallet_store()?;
        }
        Ok(())
    }

    /// Advances the PostgreSQL wallet projection to match the canonical store.
    pub(super) fn sync_wallet_only(&self) -> eyre::Result<()> {
        self.sync_wallet_store()
    }

    /// Loads a [`zinder_query::runtime::QueryConfig`] configured to mount both
    /// `ChainIndex` and `WalletIndex` against this store and its wallet schema.
    pub(super) fn wallet_query_config(
        &self,
        extra_env: &[(&str, &str)],
        reorg_window: u32,
    ) -> eyre::Result<zinder_query::runtime::QueryConfig> {
        let mut environment = self.query_environment()?;
        environment.extend(
            extra_env
                .iter()
                .map(|(key, setting)| ((*key).to_owned(), (*setting).to_owned())),
        );
        let config = zinder_query::runtime::load_query_config_with_env(
            None,
            zinder_query::runtime::QueryConfigOverrides {
                reorg_window_blocks: Some(reorg_window),
                ..zinder_query::runtime::QueryConfigOverrides::default()
            },
            environment,
        )?;
        let wallet_pool = self.schema.wallet_reader_pool_config()?;
        let wallet_database_url = self.schema.reader_database_url()?;
        let wallet_settings = zinder_runtime::ResolvedPostgresPoolSettings {
            database_url: wallet_database_url.into(),
            schema_name: wallet_pool.schema_name,
            ssl_mode: zinder_runtime::PostgresSslModeSetting::Disable,
            ca_cert_pem: None,
            max_connections: wallet_pool.max_connections,
            connect_timeout: wallet_pool.connect_timeout,
            statement_timeout: wallet_pool.statement_timeout,
        };
        Ok(config.with_postgres_wallet_reader(wallet_settings))
    }

    /// Admits `activations` as the store's network upgrade schedule.
    fn admit_network_upgrade_schedule(
        &mut self,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        block_on(self.writer.admit_network_upgrade_schedule(activations))?;
        self.activations = activations.clone();
        Ok(())
    }
}

/// A schema and segment directory no writer has built a store in yet.
pub(crate) struct UnbuiltStore {
    segments: TempDir,
    schema: TestSchema,
}

impl UnbuiltStore {
    /// Names an empty schema and segment directory for a writer to build in.
    pub(crate) fn create() -> eyre::Result<Self> {
        Ok(Self {
            segments: TempDir::new()?,
            schema: TestSchema::create()?,
        })
    }

    /// The environment of a light-wallet query that reads this store as the
    /// reader role.
    pub(crate) fn query_environment(
        &self,
        network: Network,
    ) -> eyre::Result<Vec<(String, String)>> {
        query_environment(&self.schema, &self.segments, network)
    }

    /// Builds the store `baseline` describes and publishes it.
    pub(crate) fn build(
        self,
        baseline: &CanonicalBaseline<'_>,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<PostgresReaderHarness> {
        self.build_with_segment_blocks(
            baseline,
            activations,
            zinder_store::DEFAULT_SETTLED_SEGMENT_BLOCKS,
        )
    }

    fn build_with_segment_blocks(
        self,
        baseline: &CanonicalBaseline<'_>,
        activations: &NetworkUpgradeActivations,
        segment_blocks: u32,
    ) -> eyre::Result<PostgresReaderHarness> {
        let Self { segments, schema } = self;
        let inputs = baseline.writer_inputs(activations)?;
        let blob_store: Arc<dyn SegmentBlobStore> =
            Arc::new(FsSegmentBlobStore::open(segments.path())?);
        let mut config = PostgresWriterConfig::new(
            schema.pool_config(),
            Arc::clone(&blob_store),
            "read-conformance",
        );
        config.segment_blocks = segment_blocks;
        let writer = block_on(async {
            zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
            let mut builder = PostgresCanonicalBuilder::begin_construction(
                config,
                inputs.build_plan,
                schema.cursor_auth_key(),
            )
            .await?;
            builder
                .bulk_load_blocks(inputs.blocks, inputs.subtree_roots)
                .await?;
            builder
                .confirm_source_tip_checkpoint(&inputs.tip_checkpoint)
                .await?;
            let (writer, _) = builder
                .finish_baseline(inputs.settled_tip, inputs.created_at, activations)
                .await?;
            Ok::<_, zinder_postgres::PostgresStoreError>(writer)
        })?;
        Ok(PostgresReaderHarness {
            writer,
            activations: activations.clone(),
            blob_store,
            segments,
            wallet_built: false,
            schema,
        })
    }
}

/// The environment of a light-wallet query that reads `schema`, with settled
/// segments in `segments`, as the reader role.
fn query_environment(
    schema: &TestSchema,
    segments: &TempDir,
    network: Network,
) -> eyre::Result<Vec<(String, String)>> {
    let segments = segments
        .path()
        .to_str()
        .ok_or_else(|| eyre!("the segment directory path is not UTF-8"))?;
    let read_url = schema.reader_database_url()?;
    Ok([
        (
            "ZINDER_NETWORK__NAME",
            encode_zinder_native_chain_name(network),
        ),
        ("ZINDER_DEPLOYMENT__PRESET", "light-wallet"),
        ("ZINDER_STORAGE__ENGINE", "postgres"),
        ("ZINDER_STORAGE__POSTGRES__READ_URL", &read_url),
        ("ZINDER_STORAGE__POSTGRES__SCHEMA", &schema.name),
        ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
        ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs"),
        ("ZINDER_STORAGE__SEGMENT_STORE__PATH", segments),
    ]
    .into_iter()
    .map(|(key, setting)| (key.to_owned(), setting.to_owned()))
    .collect())
}

impl WriterAttestation for PostgresWriterFreshnessPublisher {
    async fn attest(&self, freshness: &ChainFreshness) -> eyre::Result<()> {
        let published = self
            .publish(freshness, freshness.age.unwrap_or_default())
            .await?;
        ensure!(published, "the writer's lease refused its attestation");
        Ok(())
    }

    /// The store reports the schedule it holds with each attestation read.
    fn report_schedule(&self, _schedule: Option<zinder_query::NetworkUpgradeScheduleIdentity>) {}
}

impl FollowHarness for PostgresReaderHarness {
    type Writer = PostgresWriterFreshnessPublisher;

    async fn serve_follow(
        &mut self,
        idle_interval: Duration,
    ) -> eyre::Result<(FollowEndpoint, PostgresWriterFreshnessPublisher)> {
        let (slot, updater) =
            WalletServingPairSlot::with_updater(canonical_only_pair(self)?, pin_retention());
        // The mempool poller stops when the query and its endpoint drop.
        let (mempool, _poller) =
            PostgresLiveMempool::spawn(self.mempool_reader()?, CancellationToken::new());
        let servers = NativeIndexGrpcAdapter::new(
            WalletServingQuery::postgres_chain_index(slot, mempool),
            WalletEndpointMetadata::default(),
        )
        .with_follow_idle_interval(idle_interval)
        .into_servers();
        let endpoint =
            FollowEndpoint::spawn(Server::builder().add_service(servers.chain), updater).await?;
        Ok((endpoint, self.writer.writer_freshness_publisher()))
    }
}

/// One harness's schema, dropped with it.
struct TestSchema {
    database_url: String,
    name: String,
    number: u32,
}

impl TestSchema {
    /// Names an empty schema of the test database, dropping one a crashed
    /// process left under the same name.
    fn create() -> eyre::Result<Self> {
        let database_url = std::env::var(DATABASE_URL_VARIABLE)
            .map_err(|_| eyre!("{DATABASE_URL_VARIABLE} must name a disposable database"))?;
        let number = NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed);
        let schema = Self {
            database_url,
            name: format!("zpg_conformance_{}_{number}", std::process::id()),
            number,
        };
        block_on(schema.drop_schema())?;
        Ok(schema)
    }

    /// A cursor key no other schema of this process shares, so each store
    /// authenticates only the tokens it issued, as a writer's random key
    /// does.
    fn cursor_auth_key(&self) -> [u8; 32] {
        let mut key = [0x42; 32];
        key[..4].copy_from_slice(&std::process::id().to_be_bytes());
        key[4..8].copy_from_slice(&self.number.to_be_bytes());
        key
    }

    fn wallet_schema_name(&self) -> String {
        format!("{}_wallet", self.name)
    }

    fn pool_config(&self) -> PostgresPoolConfig {
        let mut pool = PostgresPoolConfig::new(self.database_url.clone().into(), &self.name);
        pool.ssl_mode = PostgresSslMode::Prefer;
        pool
    }

    fn wallet_pool_config(&self) -> PostgresPoolConfig {
        let mut pool =
            PostgresPoolConfig::new(self.database_url.clone().into(), self.wallet_schema_name());
        pool.ssl_mode = PostgresSslMode::Prefer;
        pool
    }

    /// Pool settings of a reader that holds only `USAGE` on the schema and
    /// `SELECT` on the tables it has now.
    fn reader_pool_config(&self) -> eyre::Result<PostgresPoolConfig> {
        let mut pool = PostgresPoolConfig::new(self.reader_database_url()?.into(), &self.name);
        pool.ssl_mode = PostgresSslMode::Prefer;
        Ok(pool)
    }

    /// Pool settings of a least-privilege wallet reader (`USAGE` + `SELECT`).
    fn wallet_reader_pool_config(&self) -> eyre::Result<PostgresPoolConfig> {
        let mut pool = PostgresPoolConfig::new(
            self.reader_database_url()?.into(),
            self.wallet_schema_name(),
        );
        pool.ssl_mode = PostgresSslMode::Prefer;
        Ok(pool)
    }

    /// The URL of a reader that holds only `USAGE` on the schema and
    /// `SELECT` on its tables, including those the writer creates later.
    fn reader_database_url(&self) -> eyre::Result<String> {
        let role = self.reader_role();
        block_on(self.execute_batch(&format!(
            "DO $$ BEGIN CREATE ROLE {role}; \
             EXCEPTION WHEN duplicate_object THEN NULL; END $$; \
             GRANT {role} TO CURRENT_USER; \
             CREATE SCHEMA IF NOT EXISTS {schema}; \
             GRANT USAGE ON SCHEMA {schema} TO {role}; \
             GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}; \
             ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO {role};",
            schema = self.name,
        )))?;
        let separator = if self.database_url.contains('?') {
            '&'
        } else {
            '?'
        };
        Ok(format!(
            "{}{separator}options=-crole%3D{role}",
            self.database_url
        ))
    }

    fn reader_role(&self) -> String {
        format!("{}_reader", self.name)
    }

    async fn drop_schema(&self) -> eyre::Result<()> {
        let (client, connection) =
            tokio_postgres::connect(&self.database_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let wallet_dropped = drop_test_schema(&client, &self.wallet_schema_name()).await;
        let dropped = drop_test_schema(&client, &self.name).await;
        let role_dropped = client
            .batch_execute(&format!("DROP ROLE IF EXISTS {}", self.reader_role()))
            .await;
        drop(client);
        driver.abort();
        wallet_dropped?;
        dropped?;
        Ok(role_dropped?)
    }

    async fn execute_batch(&self, statements: &str) -> eyre::Result<()> {
        let (client, connection) =
            tokio_postgres::connect(&self.database_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let executed = client.batch_execute(statements).await;
        drop(client);
        driver.abort();
        Ok(executed?)
    }

    async fn execute(&self, statement: &str) -> eyre::Result<u64> {
        let (client, connection) =
            tokio_postgres::connect(&self.database_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let changed = client
            .execute(&statement.replace("{schema}", &self.name), &[])
            .await;
        drop(client);
        driver.abort();
        Ok(changed?)
    }

    async fn backdate_tip_certification_loss(&self, elapsed: Duration) -> eyre::Result<()> {
        let (client, connection) =
            tokio_postgres::connect(&self.database_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let schema = &self.name;
        let updated = client
            .execute(
                &format!(
                    "WITH lost AS ( \
                         UPDATE {schema}.mempool_writer_state \
                         SET certification_lost_at = clock_timestamp() - make_interval(secs => $1) \
                         WHERE id = 1 RETURNING id) \
                     UPDATE {schema}.store_metadata \
                     SET visible_tip_published_at = clock_timestamp() - make_interval(secs => $1) \
                     WHERE id = 1 AND EXISTS (SELECT 1 FROM lost)"
                ),
                &[&elapsed.as_secs_f64()],
            )
            .await;
        drop(client);
        driver.abort();
        ensure!(
            updated? == 1,
            "the store must hold a mempool writer to backdate"
        );
        Ok(())
    }
}

impl Drop for TestSchema {
    fn drop(&mut self) {
        // Blocking needs a multi-threaded runtime; the database is disposable,
        // so cleanup is best effort.
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        if runtime.runtime_flavor() == RuntimeFlavor::MultiThread {
            #[allow(
                clippy::disallowed_methods,
                reason = "synchronous Drop test cleanup uses block_in_place on a multi-thread runtime"
            )]
            let _ = tokio::task::block_in_place(|| runtime.block_on(self.drop_schema()));
        }
    }
}

/// Runs `future` to completion from a synchronous harness method.
fn block_on<F: Future>(future: F) -> F::Output {
    #[allow(
        clippy::disallowed_methods,
        reason = "synchronous test harness helper uses block_in_place on a multi-thread runtime"
    )]
    tokio::task::block_in_place(|| Handle::current().block_on(future))
}

mod chain_index_mempool;
mod compact_block_ranges;
mod cursor_history;
mod live_pages;
mod range_work;
mod served_runtime;
mod stalled_open;
mod store_damage;
mod wallet_index;
mod wallet_reader;

shared_reader_conformance!(
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    PostgresReaderHarness
);

impl ScheduleRevisionHarness for PostgresReaderHarness {
    fn admit_upgrade_schedule(
        &mut self,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        self.admit_network_upgrade_schedule(activations)
    }
}

mod schedule_revision_cases {
    super::schedule_revision_conformance!(
        #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
        super::PostgresReaderHarness
    );
}

mod store_lineage_cases {
    super::store_lineage_conformance!(
        #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
        super::PostgresReaderHarness
    );
}

mod spent_output_cases {
    super::spent_output_conformance!(
        #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
        super::PostgresReaderHarness
    );
}

mod sealed_segment_cases {
    crate::integration::read_conformance::sealed_segment_conformance!(
        #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
        super::PostgresReaderHarness
    );
}

mod follow_blocks_cases {
    super::follow_blocks_conformance!(
        #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
        super::PostgresReaderHarness
    );
}

mod wallet_cases {
    super::wallet_reader_conformance!(
        #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
        super::PostgresReaderHarness
    );
}
