//! The `PostgreSQL` query, started through its runtime, serves what the
//! writer commits.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use eyre::{ensure, eyre};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use zinder_core::{
    BlockHeight, BlockId, Network, NetworkUpgradeActivations, wire::decode_rpc_block_hash_hex,
};
use zinder_postgres::{PostgresReaderConfig, PostgresStoreError};
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};
use zinder_query::{
    PostgresCanonicalFollowError, WalletServingReadiness, open_postgres_canonical,
    runtime::{
        QueryConfigError, QueryConfigOverrides, load_query_config_with_env, run_process_from_args,
        serve_supervised,
    },
};
use zinder_runtime::{Readiness, ReadinessCause, RuntimeSupervisionError, RuntimeTaskFailure};
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{
    ReaderHarness,
    canonical::{TIP, block_id, chain, with_coinbases},
};
use super::{PostgresReaderHarness, UnbuiltStore};

const WAIT: Duration = Duration::from_secs(10);
const SETTLED: u32 = 2;
const REORG_WINDOW: u32 = 100;
const RAISED_REORG_WINDOW: u32 = 2_000;

/// The query follows committed changes until its reorg window changes.
///
/// It admits traffic while the writer holds its lease, though no mempool
/// heartbeat runs. It then serves a new block and, within the served epoch, a
/// revised upgrade schedule. A window raise stops the reader.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_postgres_query_serves_each_change_the_writer_commits() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP - 1))
            .with_settled_tip(BlockHeight::new(SETTLED))
            .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?),
        &sample_regtest_upgrade_activations(),
    )?;
    let config = load_query_config_with_env(
        None,
        QueryConfigOverrides {
            reorg_window_blocks: Some(REORG_WINDOW),
            ..QueryConfigOverrides::default()
        },
        harness.query_environment()?,
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let serving = tokio::spawn(serve_supervised(
        config,
        readiness.clone(),
        cancel.clone(),
        incoming,
    ));

    eventually("the query to admit traffic", || async {
        Ok(readiness.report().is_ready)
    })
    .await?;
    let report = readiness.report();
    ensure!(
        report.cause == ReadinessCause::Ready && report.degraded.is_empty(),
        "the writer's lease alone decides readiness: {report:?}"
    );
    let mut client = ChainIndexClient::connect(format!("http://{address}")).await?;
    ensure!(visible_tip_height(&mut client).await? == TIP - 1);

    harness.append_live_block(&chain, block_id(&chain, SETTLED)?)?;
    eventually("the committed block to be served", || {
        let mut client = client.clone();
        async move { Ok(visible_tip_height(&mut client).await? == TIP) }
    })
    .await?;

    let revised = revised_schedule()?;
    harness.admit_network_upgrade_schedule(&revised)?;
    eventually("the revised settings to be served", || {
        let mut client = client.clone();
        let revised = revised.clone();
        async move { serves_settings(&mut client, &revised).await }
    })
    .await?;
    ensure!(visible_tip_height(&mut client).await? == TIP);

    harness.execute(&format!(
        "UPDATE {{schema}}.store_metadata SET reorg_window_blocks = {RAISED_REORG_WINDOW}"
    ))?;
    let stopped = tokio::time::timeout(WAIT, serving).await??;
    ensure!(
        matches!(
            &stopped,
            Err(QueryConfigError::Supervision(RuntimeSupervisionError::TaskFailed {
                source: RuntimeTaskFailure::Failed(error), ..
            })) if matches!(
                error.downcast_ref::<PostgresCanonicalFollowError>(),
                Some(PostgresCanonicalFollowError::Store(PostgresStoreError::AdmissionRefused { .. }))
            )
        ),
        "a window raise must stop the publisher with an admission error, got {stopped:?}"
    );
    Ok(())
}

/// A read that finds the served snapshot replaced by a reorg is answered
/// from the replacement at once, long before the next timed refresh.
///
/// The read reports the invalidated pair, and the report starts the refresh
/// that publishes its replacement while the read waits for it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_read_that_finds_a_reorg_is_answered_before_the_next_refresh() -> eyre::Result<()> {
    let replaced_height = BlockHeight::new(SETTLED + 1);
    // The writer archives each block a reorg displaces, which must start
    // with a coinbase.
    let chain = with_coinbases(chain(RawBlobRetention::None), SETTLED + 1..=TIP)?;
    let replacement_chain = chain.fork_at(replaced_height)?.extend_blocks(TIP - SETTLED);
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(SETTLED))
            .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?),
        &sample_regtest_upgrade_activations(),
    )?;
    let mut environment = harness.query_environment()?;
    environment.extend(
        [
            ("ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS", "600000"),
            (
                "ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS",
                "1200000",
            ),
        ]
        .map(|(key, setting)| (key.to_owned(), setting.to_owned())),
    );
    let config = load_query_config_with_env(
        None,
        QueryConfigOverrides {
            reorg_window_blocks: Some(REORG_WINDOW),
            ..QueryConfigOverrides::default()
        },
        environment,
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let serving = tokio::spawn(serve_supervised(
        config,
        readiness.clone(),
        cancel.clone(),
        incoming,
    ));
    eventually("the query to admit traffic", || async {
        Ok(readiness.report().is_ready)
    })
    .await?;
    let mut client = ChainIndexClient::connect(format!("http://{address}")).await?;

    harness.replace_live_blocks(&replacement_chain, replaced_height)?;
    let served = client
        .compact_block(chain::CompactBlockRequest {
            height: replaced_height.value(),
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner()
        .compact_block
        .ok_or_else(|| eyre!("the response omitted its compact block"))?;
    ensure!(
        BlockId::new(
            BlockHeight::new(served.height),
            decode_rpc_block_hash_hex(&served.block_hash)?,
        ) == block_id(&replacement_chain, replaced_height.value())?,
        "the read answered from the displaced chain"
    );

    cancel.cancel();
    tokio::time::timeout(WAIT, serving).await???;
    Ok(())
}

/// A standalone query started before the writer creates the store's tables
/// answers `/healthz` and reports that it waits for the store, then serves
/// the store once it is built.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_standalone_postgres_query_waits_for_the_writer_to_create_the_store() -> eyre::Result<()>
{
    let activations = sample_regtest_upgrade_activations();
    let store = UnbuiltStore::create()?;
    let address = unused_local_address().await?;
    let ops_address = unused_local_address().await?;
    let mut config = config_file_settings(&store.query_environment(activations.network())?)?;
    let query = settings_table(&mut config, "query")?;
    query.insert("listen_addr".to_owned(), address.to_string().into());
    query.insert(
        "reorg_window_blocks".to_owned(),
        i64::from(REORG_WINDOW).into(),
    );
    settings_table(&mut config, "ops")?
        .insert("listen_addr".to_owned(), ops_address.to_string().into());
    let config_dir = tempfile::TempDir::new()?;
    let config_path = config_dir.path().join("query.toml");
    std::fs::write(&config_path, toml::to_string(&config)?)?;
    let config_path = config_path
        .to_str()
        .ok_or_else(|| eyre!("the configuration path is not UTF-8"))?
        .to_owned();
    let process = tokio::spawn(run_process_from_args(
        "zinder-query",
        [
            "zinder-query".to_owned(),
            "--config".to_owned(),
            config_path,
        ],
    ));

    let waited = eventually(
        "the query to report that it waits for the store",
        || async {
            let readyz = http_get(ops_address, "/readyz").await.ok();
            let healthz = http_get(ops_address, "/healthz").await.ok();
            let syncing = readyz.is_some_and(|(status, body)| {
                status == 503
                    && serde_json::from_str::<serde_json::Value>(&body)
                        .is_ok_and(|readiness| readiness["cause"]["syncing"].is_object())
            });
            Ok(syncing && healthz.is_some_and(|(status, _)| status == 200))
        },
    )
    .await;
    if process.is_finished() {
        return Err(eyre!(
            "the query stopped before the writer created the store: {:?}",
            process.await?
        ));
    }
    if let Err(error) = waited {
        return Err(eyre!(
            "{error}: /readyz {:?}, /healthz {:?}",
            http_get(ops_address, "/readyz").await,
            http_get(ops_address, "/healthz").await
        ));
    }

    let chain = chain(RawBlobRetention::None);
    let _harness = store.build(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(SETTLED))
            .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?),
        &activations,
    )?;
    eventually("the query to admit traffic", || async {
        Ok(http_get(ops_address, "/readyz")
            .await
            .ok()
            .map(|(status, _)| status)
            == Some(200))
    })
    .await?;
    // The standalone listener binds after the store opens.
    eventually("the query to serve the built store", || async {
        let Ok(mut client) = ChainIndexClient::connect(format!("http://{address}")).await else {
            return Ok(false);
        };
        Ok(visible_tip_height(&mut client).await? == TIP)
    })
    .await?;
    process.abort();
    Ok(())
}

/// A query refuses a store built for another network or schema version at
/// once, rather than waiting for it as it waits for an unbuilt store.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_postgres_query_refuses_a_store_it_cannot_serve() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(SETTLED))
            .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?),
        &sample_regtest_upgrade_activations(),
    )?;
    ensure!(
        refuses(&harness, Network::ZcashTestnet).await?,
        "a query for another network must be refused"
    );
    harness.execute("UPDATE {schema}.store_header_v1 SET schema_version = 2, compat_floor = 2")?;
    ensure!(
        refuses(&harness, Network::ZcashRegtest).await?,
        "a query for another schema version must be refused"
    );
    Ok(())
}

/// A light-wallet query refuses a store built from a checkpoint before it
/// serves a pair.
///
/// The profile serves history from height 1 and every subtree root, so a
/// light-wallet reader of a `RocksDB` store refuses such a store too.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_light_wallet_postgres_query_refuses_a_checkpoint_built_store() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain)
            .with_history_floor(BlockHeight::new(1))
            .with_settled_tip(BlockHeight::new(SETTLED))
            .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?),
        &sample_regtest_upgrade_activations(),
    )?;
    let config = load_query_config_with_env(
        None,
        QueryConfigOverrides {
            reorg_window_blocks: Some(REORG_WINDOW),
            ..QueryConfigOverrides::default()
        },
        harness.query_environment()?,
    )?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let served = tokio::time::timeout(
        WAIT,
        serve_supervised(
            config,
            readiness.clone(),
            cancel,
            TcpListener::bind("127.0.0.1:0").await?,
        ),
    )
    .await?;
    let Err(QueryConfigError::PostgresCanonical(PostgresCanonicalFollowError::Store(
        PostgresStoreError::AdmissionRefused { reason },
    ))) = served
    else {
        return Err(eyre!("expected an admission refusal, got {served:?}"));
    };
    ensure!(
        reason
            == "store lacks required block history coverage (required from height 1, available from height 2)",
        "{reason}"
    );
    ensure!(
        readiness.report().served_epoch_age_seconds.is_none(),
        "the query served the store before refusing it"
    );
    Ok(())
}

/// Whether a query for `network` is refused admission to the store.
async fn refuses(harness: &PostgresReaderHarness, network: Network) -> eyre::Result<bool> {
    let config = PostgresReaderConfig::new(
        harness.schema.reader_pool_config()?,
        Arc::clone(&harness.blob_store),
        network,
    );
    let readiness = WalletServingReadiness::new(Readiness::default());
    let opened = tokio::time::timeout(
        WAIT,
        open_postgres_canonical(
            &config,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
            &readiness,
        ),
    )
    .await?;
    Ok(matches!(
        opened,
        Err(PostgresStoreError::SchemaAdmissionRefused { .. })
    ))
}

/// The settings of a configuration file that sets what `environment` does.
fn config_file_settings(environment: &[(String, String)]) -> eyre::Result<toml::Table> {
    let mut config = toml::Table::new();
    for (variable, setting) in environment {
        let path = variable
            .strip_prefix("ZINDER_")
            .ok_or_else(|| eyre!("{variable} is not a Zinder setting"))?
            .to_lowercase();
        let (tables, key) = path
            .rsplit_once("__")
            .ok_or_else(|| eyre!("{variable} names no section"))?;
        let mut table = &mut config;
        for name in tables.split("__") {
            table = settings_table(table, name)?;
        }
        table.insert(key.to_owned(), setting.clone().into());
    }
    Ok(config)
}

/// The `name` table of `table`, inserted empty when absent.
fn settings_table<'table>(
    table: &'table mut toml::Table,
    name: &str,
) -> eyre::Result<&'table mut toml::Table> {
    table
        .entry(name)
        .or_insert_with(|| toml::Table::new().into())
        .as_table_mut()
        .ok_or_else(|| eyre!("{name} is not a table"))
}

/// A loopback address no listener holds.
async fn unused_local_address() -> eyre::Result<SocketAddr> {
    Ok(TcpListener::bind("127.0.0.1:0").await?.local_addr()?)
}

/// The HTTP status and body `path` answers at `address`.
async fn http_get(address: SocketAddr, path: &str) -> eyre::Result<(u16, String)> {
    let mut stream = TcpStream::connect(address).await?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    let (head, body) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| eyre!("{path} answered no body delimiter"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| eyre!("{path} answered no status"))?
        .parse()?;
    Ok((status, body.to_owned()))
}

/// The sample schedule with its next upgrade, which activates above the
/// served tip, moved one block later.
fn revised_schedule() -> eyre::Result<NetworkUpgradeActivations> {
    let sample = sample_regtest_upgrade_activations();
    let mut activations = sample.activations().to_vec();
    let next_upgrade = activations
        .iter_mut()
        .find(|upgrade| upgrade.activation_height.value() > TIP)
        .ok_or_else(|| eyre!("the sample schedule has an upgrade above the tip"))?;
    next_upgrade.activation_height = next_upgrade
        .activation_height
        .next()
        .ok_or_else(|| eyre!("the activation height cannot advance"))?;
    Ok(NetworkUpgradeActivations::new(
        sample.network(),
        activations,
    )?)
}

async fn visible_tip_height(client: &mut ChainIndexClient<Channel>) -> eyre::Result<u32> {
    client
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner()
        .visible_tip_block
        .map(|block| block.height)
        .ok_or_else(|| eyre!("VisibleTipBlock omitted its block"))
}

async fn serves_settings(
    client: &mut ChainIndexClient<Channel>,
    schedule: &NetworkUpgradeActivations,
) -> eyre::Result<bool> {
    let served_window = client
        .server_info(chain::ServerInfoRequest {})
        .await?
        .into_inner()
        .info
        .ok_or_else(|| eyre!("ServerInfo omitted its information"))?
        .reorg_window_blocks;
    let response = client
        .network_upgrade_activations(chain::NetworkUpgradeActivationsRequest {
            include_chain_view: true,
        })
        .await?
        .into_inner();
    let schedule_view = response
        .chain_view
        .ok_or_else(|| eyre!("NetworkUpgradeActivations omitted its chain view"))?;
    ensure!(
        schedule_view.freshness.is_some(),
        "the schedule's chain view carries the writer's attestation"
    );
    // The schedule names the epoch it was served with, which holds the
    // committed tip whether or not this answer already carries the revision.
    let schedule_tip = schedule_view
        .chain_epoch
        .and_then(|chain_epoch| chain_epoch.visible_tip)
        .map(|tip| tip.height);
    ensure!(
        schedule_tip == Some(TIP),
        "the schedule must be served with the committed tip, got {schedule_tip:?}"
    );
    let served_schedule = response
        .activations
        .into_iter()
        .map(|activation| (activation.name, activation.activation_height));
    let expected_schedule = schedule.activations().iter().map(|activation| {
        (
            activation.name.clone(),
            activation.activation_height.value(),
        )
    });
    Ok(served_window == REORG_WINDOW && served_schedule.eq(expected_schedule))
}

async fn eventually<Check, Checked>(description: &str, mut check: Check) -> eyre::Result<()>
where
    Check: FnMut() -> Checked,
    Checked: Future<Output = eyre::Result<bool>>,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    while !check().await? {
        ensure!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}
