//! Permanent pairing refusals of a mounted `PostgreSQL` `WalletIndex`.

use std::time::Duration;

use eyre::{ensure, eyre};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, Network};
use zinder_query::{
    PostgresWalletFollowError, WalletServingAdmissionError,
    runtime::{QueryConfig, QueryConfigError, serve_supervised},
};
use zinder_runtime::{
    PostgresSslModeSetting, Readiness, ReadinessCause, ResolvedPostgresPoolSettings,
};
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::{CanonicalBaseline, ChainFixture, sample_regtest_upgrade_activations};

use super::{super::ReaderHarness, PostgresReaderHarness};

const REORG_WINDOW: u32 = 100;
const SETTLED: u32 = 1;
const OPEN_DEADLINE: Duration = Duration::from_secs(20);

/// Points `config` at the wallet schema of `wallet_owner` instead of its own.
fn with_wallet_of(
    config: QueryConfig,
    wallet_owner: &PostgresReaderHarness,
) -> eyre::Result<QueryConfig> {
    let wallet_pool = wallet_owner.schema.wallet_reader_pool_config()?;
    Ok(
        config.with_postgres_wallet_reader(ResolvedPostgresPoolSettings {
            database_url: wallet_owner.schema.reader_database_url()?.into(),
            schema_name: wallet_pool.schema_name,
            ssl_mode: PostgresSslModeSetting::Disable,
            ca_cert_pem: None,
            max_connections: wallet_pool.max_connections,
            connect_timeout: wallet_pool.connect_timeout,
            statement_timeout: wallet_pool.statement_timeout,
        }),
    )
}

/// A wallet built from another canonical lineage is refused with a fatal
/// cause instead of leaving the query waiting in `syncing`.
///
/// Both lineages reach the same chain epoch, so the canonical snapshot at the
/// wallet's READY epoch opens, and only the source identities disagree. The
/// open must fail with the typed pairing refusal and withdraw readiness as a
/// schema mismatch.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_from_another_canonical_lineage_is_refused_instead_of_retried() -> eyre::Result<()>
{
    let activations = sample_regtest_upgrade_activations();
    let canonical_chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(3);
    let foreign_chain = canonical_chain
        .fork_at(BlockHeight::new(SETTLED))?
        .extend_blocks(2);
    let canonical_baseline = CanonicalBaseline::new(&canonical_chain)
        .with_settled_tip(BlockHeight::new(SETTLED))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);
    let foreign_baseline = CanonicalBaseline::new(&foreign_chain)
        .with_settled_tip(BlockHeight::new(SETTLED))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);

    let canonical = PostgresReaderHarness::publish(&canonical_baseline, &activations)?;
    let mut foreign = PostgresReaderHarness::publish(&foreign_baseline, &activations)?;
    foreign.ensure_wallet_built()?;

    let config = with_wallet_of(
        canonical.wallet_query_config(
            &[("ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS", "50")],
            REORG_WINDOW,
        )?,
        &foreign,
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();

    let outcome = tokio::time::timeout(
        OPEN_DEADLINE,
        serve_supervised(config, readiness.clone(), cancel.clone(), incoming),
    )
    .await
    .map_err(|_| eyre!("the query kept waiting instead of refusing the foreign wallet"))?;

    let refusal = outcome
        .err()
        .ok_or_else(|| eyre!("the query served a wallet from another canonical lineage"))?;
    ensure!(
        matches!(
            &refusal,
            QueryConfigError::PostgresWallet(PostgresWalletFollowError::PairInadmissible {
                cause: WalletServingAdmissionError::WalletSourceMismatch { .. },
                consecutive_failures: 3,
            })
        ),
        "expected a refused wallet source mismatch after 3 attempts, got {refusal:?}"
    );
    let report = readiness.report();
    ensure!(
        !report.is_ready && report.cause == ReadinessCause::SchemaMismatch,
        "expected SchemaMismatch readiness, got {report:?}"
    );
    Ok(())
}
