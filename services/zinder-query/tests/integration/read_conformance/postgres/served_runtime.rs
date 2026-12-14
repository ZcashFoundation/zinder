//! The `PostgreSQL` query, started through its runtime, serves what the
//! writer commits.

use std::{future::Future, time::Duration};

use eyre::{ensure, eyre};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use zinder_core::{
    BlockHeight, BlockId, NetworkUpgradeActivations, wire::decode_rpc_block_hash_hex,
};
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};
use zinder_query::runtime::{QueryConfigOverrides, load_query_config_with_env, serve_supervised};
use zinder_runtime::{Readiness, ReadinessCause};
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{
    ReaderHarness,
    canonical::{TIP, block_id, chain, with_coinbases},
};
use super::PostgresReaderHarness;

const WAIT: Duration = Duration::from_secs(10);
const SETTLED: u32 = 2;
const REORG_WINDOW: u32 = 100;
const RAISED_REORG_WINDOW: u32 = 2_000;

/// A query started through its runtime serves each change the writer commits.
///
/// It admits traffic while the writer holds its lease, though no mempool
/// heartbeat runs. It then serves a new block and, within the served epoch, a
/// revised upgrade schedule and a raised reorg window.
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
    harness.execute(&format!(
        "UPDATE {{schema}}.store_metadata SET reorg_window_blocks = {RAISED_REORG_WINDOW}"
    ))?;
    eventually("the revised settings to be served", || {
        let mut client = client.clone();
        let revised = revised.clone();
        async move { serves_settings(&mut client, &revised).await }
    })
    .await?;
    ensure!(visible_tip_height(&mut client).await? == TIP);

    cancel.cancel();
    tokio::time::timeout(WAIT, serving).await???;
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
    let served_schedule = client
        .network_upgrade_activations(chain::NetworkUpgradeActivationsRequest {})
        .await?
        .into_inner()
        .activations
        .into_iter()
        .map(|activation| (activation.name, activation.activation_height));
    let expected_schedule = schedule.activations().iter().map(|activation| {
        (
            activation.name.clone(),
            activation.activation_height.value(),
        )
    });
    Ok(served_window == RAISED_REORG_WINDOW && served_schedule.eq(expected_schedule))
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
