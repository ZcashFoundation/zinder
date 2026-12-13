//! The tree-state verification pass over a PostgreSQL canonical store.
//!
//! Each test publishes a store that holds blocks 1 through 4, settled at the
//! tip, whose checkpoints carry an empty frontier for exactly the pools
//! active at their height and the block time of their header, so every
//! settled row verifies until a test damages one.

use std::{sync::Arc, time::Duration};

use secrecy::ExposeSecret as _;
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CommitmentTreeFrontier, CommitmentTreeFrontiers,
    NetworkUpgradeActivations, ShieldedProtocol,
};
use zinder_postgres::{PostgresCanonicalReader, PostgresReaderConfig, PostgresWriterConfig};
use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness, ReadinessCause};
use zinder_store::{CanonicalReorgPolicy, CanonicalStoreDamage, CanonicalStoreDamageSite};

use super::{
    drop_fixture_schema, fixture_writer_config, open_successor_writer, postgres_ingest_fixture,
    publish_postgres_ingest_test_chain_with, run_until, tip_stub,
};
use crate::{
    CanonicalStoreDamageSignal, HistoricalWorkGate, TreeStateVerificationConfig,
    tree_state_verification::{PassSettings, run_postgres_tree_state_verification},
};

const TIP_HEIGHT: u32 = 4;
/// The row the damaging test breaks, whose first stored root is Sapling's.
const DAMAGED_HEIGHT: u32 = 3;
const PASS_DEADLINE: Duration = Duration::from_secs(20);

/// Ingest over an intact store runs the pass under its writer, which
/// records a completed cycle in the store and leaves readers serving.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_verifies_every_settled_checkpoint_of_an_intact_store() -> eyre::Result<()>
{
    let mut store = VerifiedStore::publish("verify_intact").await?;
    store.fixture.command_config.tree_state_verification = fast_pass();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    run_until(
        &store.fixture,
        &store.fixture.nodes,
        &store.activations,
        &readiness,
        || async { Ok(store.recorded().await? == Some(completed_cycle())) },
    )
    .await?;

    eyre::ensure!(
        store.reader_damage().await?.is_none(),
        "readers of an intact store must report no damage"
    );
    store.drop_schema().await
}

/// The pass checks a row against the stored header readers serve, so damage
/// confined to the header's encoded bytes is damage at that row.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_pass_reports_damage_confined_to_the_stored_header_bytes() -> eyre::Result<()> {
    let store = VerifiedStore::publish("verify_header_bytes").await?;
    // The block time ends at byte 139 of the encoded header, after the
    // height and four 32-byte fields.
    store
        .flip_low_bit("block_header", "header_bytes", 139, DAMAGED_HEIGHT)
        .await?;
    let gate = following_tip_gate();
    let store_damage = CanonicalStoreDamageSignal::default();

    store.run_pass(&gate, &store_damage).await?;

    let damage = CanonicalStoreDamage {
        site: CanonicalStoreDamageSite::Row(BlockHeight::new(DAMAGED_HEIGHT)),
        pool: None,
    };
    eyre::ensure!(
        store_damage.current() == Some(damage),
        "the pass must report the row whose header bytes are damaged, got {:?}",
        store_damage.current()
    );
    eyre::ensure!(
        store.reader_damage().await? == Some(damage),
        "readers must refuse traffic over damaged header bytes"
    );
    store.drop_schema().await
}

/// A damaged row parks ingest readiness, and the record the pass leaves
/// makes every reader refuse traffic. A later pass finds the restored row
/// intact and clears the record.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_pass_reports_a_damaged_row_to_readers_until_it_verifies_again() -> eyre::Result<()>
{
    let store = VerifiedStore::publish("verify_damaged").await?;
    store.flip_first_root_byte(DAMAGED_HEIGHT).await?;
    let gate = following_tip_gate();
    let store_damage = CanonicalStoreDamageSignal::default();

    store.run_pass(&gate, &store_damage).await?;

    let damage = CanonicalStoreDamage {
        site: CanonicalStoreDamageSite::Row(BlockHeight::new(DAMAGED_HEIGHT)),
        pool: Some(ShieldedProtocol::Sapling),
    };
    eyre::ensure!(
        store_damage.current() == Some(damage),
        "the pass must report the damaged row and its pool, got {:?}",
        store_damage.current()
    );
    eyre::ensure!(
        gate.readiness().runtime_readiness().report().cause
            == ReadinessCause::canonical_store_damaged(damage.height(), damage.pool),
        "store damage must park ingest readiness with canonical_store_damaged"
    );
    eyre::ensure!(
        store.recorded().await?
            == Some(RecordedRow {
                next_height: i64::from(DAMAGED_HEIGHT),
                damage_site: Some("row".to_owned()),
                damage_height: Some(i64::from(DAMAGED_HEIGHT)),
                damage_pool: Some("sapling".to_owned()),
            }),
        "the pass must record the damaged row in the store"
    );
    eyre::ensure!(
        store.reader_damage().await? == Some(damage),
        "readers must read the recorded damage with the writer status"
    );

    // A later writer checks the recorded row again first, finds it intact,
    // clears the record, and completes its cycle.
    store.flip_first_root_byte(DAMAGED_HEIGHT).await?;
    let gate = following_tip_gate();
    let store_damage = CanonicalStoreDamageSignal::default();
    let cancel = CancellationToken::new();
    let observe = async {
        // Every exit, including a failed read or assertion, stops the pass,
        // so `join!` cannot wait on a pass that never ends.
        let _stop_pass = cancel.clone().drop_guard();
        let deadline = tokio::time::Instant::now() + PASS_DEADLINE;
        while store.recorded().await? != Some(completed_cycle()) {
            eyre::ensure!(
                tokio::time::Instant::now() < deadline,
                "the restored row never verified; recorded {:?}",
                store.recorded().await?
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        eyre::Ok(())
    };
    let (observed, ran) = tokio::join!(
        observe,
        store.run_pass_until_cancelled(&gate, &store_damage, &cancel)
    );
    observed?;
    ran?;
    eyre::ensure!(
        store_damage.current().is_none() && store.reader_damage().await?.is_none(),
        "a row that verifies again must clear the reported damage"
    );
    store.drop_schema().await
}

/// A pass at a rate the test store finishes within moments.
fn fast_pass() -> TreeStateVerificationConfig {
    TreeStateVerificationConfig {
        enabled: true,
        max_rows_per_second: std::num::NonZeroU32::new(1_000).unwrap_or(std::num::NonZeroU32::MIN),
    }
}

/// One `tree_state_verification` row as the store holds it.
#[derive(Debug, Eq, PartialEq)]
struct RecordedRow {
    next_height: i64,
    damage_site: Option<String>,
    damage_height: Option<i64>,
    damage_pool: Option<String>,
}

/// The record a pass leaves when a cycle over the whole store passes.
const fn completed_cycle() -> RecordedRow {
    RecordedRow {
        next_height: 0,
        damage_site: None,
        damage_height: None,
        damage_pool: None,
    }
}

fn following_tip_gate() -> HistoricalWorkGate {
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    HistoricalWorkGate::new(readiness)
}

/// The frontiers a writer stores at `height`: an empty one for each pool
/// active there.
fn active_frontiers(
    activations: &NetworkUpgradeActivations,
    height: BlockHeight,
) -> eyre::Result<CommitmentTreeFrontiers> {
    let frontier = |protocol: ShieldedProtocol| {
        activations
            .activation_height_by_name(protocol.activation_upgrade_name())
            .is_some_and(|activation| activation <= height)
            .then(|| CommitmentTreeFrontier::empty(protocol))
    };
    Ok(CommitmentTreeFrontiers::from_validated_parts(
        frontier(ShieldedProtocol::Sapling),
        frontier(ShieldedProtocol::Orchard),
        frontier(ShieldedProtocol::Ironwood),
    )?)
}

/// A published store whose settled checkpoints all verify, and the ingest
/// fixture whose node reports its tip.
struct VerifiedStore {
    fixture: super::PostgresIngestFixture,
    config: PostgresWriterConfig,
    reorg: CanonicalReorgPolicy,
    activations: Arc<NetworkUpgradeActivations>,
}

impl VerifiedStore {
    async fn publish(label: &str) -> eyre::Result<Self> {
        let chain = (1..=TIP_HEIGHT)
            .map(|height| {
                let byte = u8::try_from(height).unwrap_or(u8::MAX);
                BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([byte; 32]))
            })
            .collect::<Vec<_>>();
        let tip = Self::tip_of(&chain)?;
        let fixture = postgres_ingest_fixture(
            None,
            label,
            CancellationToken::new(),
            zinder_testkit::JsonRpcTestServer::start([tip_stub(tip)])?,
        )?;
        let config = fixture_writer_config(&fixture)?;
        let reorg =
            CanonicalReorgPolicy::new(fixture.command_config.runtime_config.reorg_window_blocks)?;
        let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
        let mut frontiers = Vec::with_capacity(chain.len() + 1);
        for height in 0..=TIP_HEIGHT {
            frontiers.push(active_frontiers(&activations, BlockHeight::new(height))?);
        }
        publish_postgres_ingest_test_chain_with(
            config.clone(),
            reorg,
            &activations,
            (&chain, tip),
            |height| {
                usize::try_from(height.value())
                    .ok()
                    .and_then(|index| frontiers.get(index).cloned())
                    .unwrap_or_default()
            },
        )
        .await?;
        Ok(Self {
            fixture,
            config,
            reorg,
            activations,
        })
    }

    fn tip_of(chain: &[BlockId]) -> eyre::Result<BlockId> {
        chain
            .last()
            .copied()
            .ok_or_else(|| eyre::eyre!("empty test chain"))
    }

    /// Runs the pass under a new writer until it ends on its own.
    async fn run_pass(
        &self,
        gate: &HistoricalWorkGate,
        store_damage: &CanonicalStoreDamageSignal,
    ) -> eyre::Result<()> {
        tokio::time::timeout(
            PASS_DEADLINE,
            self.run_pass_until_cancelled(gate, store_damage, &CancellationToken::new()),
        )
        .await?
    }

    async fn run_pass_until_cancelled(
        &self,
        gate: &HistoricalWorkGate,
        store_damage: &CanonicalStoreDamageSignal,
        cancel: &CancellationToken,
    ) -> eyre::Result<()> {
        let writer =
            open_successor_writer(self.config.clone(), self.reorg, &self.activations).await?;
        let (_activations_tx, activations_rx) =
            tokio::sync::watch::channel(Arc::clone(&self.activations));
        run_postgres_tree_state_verification(
            writer.tree_state_verifier(),
            PassSettings {
                network_upgrade_activations: activations_rx,
                gate: gate.clone(),
                store_damage: store_damage.clone(),
                config: fast_pass(),
            },
            cancel.clone(),
        )
        .await;
        writer.release_lease().await?;
        Ok(())
    }

    /// Reads the verification record directly, so it does not take the
    /// writer fence from a running pass.
    async fn recorded(&self) -> eyre::Result<Option<RecordedRow>> {
        let schema = &self.config.pool.schema_name;
        let (client, connection) = tokio_postgres::connect(
            self.config.pool.database_url.expose_secret(),
            tokio_postgres::NoTls,
        )
        .await?;
        let driver = tokio::spawn(connection);
        let row = client
            .query_opt(
                &format!(
                    "SELECT next_height, damage_site, damage_height, damage_pool
                     FROM {schema}.tree_state_verification WHERE id = 1"
                ),
                &[],
            )
            .await;
        driver.abort();
        Ok(row?.map(|row| RecordedRow {
            next_height: row.get(0),
            damage_site: row.get(1),
            damage_height: row.get(2),
            damage_pool: row.get(3),
        }))
    }

    /// Returns the store damage a reader reads with the writer status.
    async fn reader_damage(&self) -> eyre::Result<Option<CanonicalStoreDamage>> {
        let (_reader, _snapshot, fence) = PostgresCanonicalReader::open(PostgresReaderConfig::new(
            self.config.pool.clone(),
            Arc::clone(&self.config.blob_store),
            self.activations.network(),
        ))
        .await?;
        Ok(fence.canonical_store_damaged)
    }

    /// Flips the first byte of the first stored root at `height`, Sapling's.
    async fn flip_first_root_byte(&self, height: u32) -> eyre::Result<()> {
        // Byte 0 flags the Sapling frontier present, and its root follows.
        self.flip_low_bit("tree_state_checkpoint", "frontiers_bytes", 1, height)
            .await
    }

    /// Flips the low bit of byte `index` of `column` in the `table` row at
    /// `height`.
    async fn flip_low_bit(
        &self,
        table: &str,
        column: &str,
        index: i32,
        height: u32,
    ) -> eyre::Result<()> {
        let schema = &self.config.pool.schema_name;
        let (client, connection) = tokio_postgres::connect(
            self.config.pool.database_url.expose_secret(),
            tokio_postgres::NoTls,
        )
        .await?;
        let driver = tokio::spawn(connection);
        let updated = client
            .execute(
                &format!(
                    "UPDATE {schema}.{table}
                     SET {column} = set_byte({column}, {index}, get_byte({column}, {index}) # 1)
                     WHERE height = $1"
                ),
                &[&i64::from(height)],
            )
            .await;
        driver.abort();
        eyre::ensure!(updated? == 1, "no {table} row is stored at {height}");
        Ok(())
    }

    async fn drop_schema(&self) -> eyre::Result<()> {
        drop_fixture_schema(&self.config.pool).await
    }
}
