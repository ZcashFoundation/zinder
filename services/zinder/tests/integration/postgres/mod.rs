//! End-to-end validation of the PostgreSQL `WalletIndex` deployment.
//!
//! Exercises separated writer (`zinder index --preset wallet`) and reader
//! (`zinder run query`) processes sharing one PostgreSQL database and segment
//! store.

mod migrate;
#[cfg(unix)]
mod standby;

use std::{
    collections::BTreeSet,
    fs::File,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use eyre::{Result, ensure, eyre};
use serde_json::json;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    runtime::{Handle, RuntimeFlavor},
};
use tokio_stream::StreamExt as _;
use tonic::Request;
use zinder::{
    cli::{ConfigScopeArgs, Preset},
    config::{ConfigScope, prepare_supervision_plan_with_env},
    roles::ServiceRole,
};
use zinder_core::{
    BlockHeight, BlockId, Network, TransactionId, TransparentLockHash, TransparentOutPoint,
    TransparentSpendFact, TransparentUnspentOutput,
    wire::{encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex},
};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresPoolConfig, PostgresProbePool, PostgresSslMode,
    PostgresWalletStore, PostgresWriterConfig,
};
use zinder_proto::{
    capabilities::{
        CHAIN_EVENTS_MEMPOOL_V1, CHAIN_READ_SERVER_INFO_V1, CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
        WALLET_ADDRESS_TRANSPARENT_BALANCES_V1,
        WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1, WALLET_ADDRESS_TRANSPARENT_HISTORY_V1,
        WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1,
        WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1, WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1,
        WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1,
    },
    v1::{chain, wallet},
};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureBlock, FixtureTransactionRows, JsonRpcTestServer,
    NativeIndexClients, RpcReply, method, postgres::drop_test_schema, regtest_genesis_block_bytes,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::WalletProjectionBuildState;

const DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_DATABASE_URL";
const E2E_TIMEOUT: Duration = Duration::from_secs(90);
const WAIT_TIMEOUT: Duration = Duration::from_secs(30);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(15);
const REORG_WINDOW: u32 = 16;
const SETTLED_HEIGHT: u32 = 1;
const PRIMARY_SCRIPT: &[u8] = &[0x51];
const SECONDARY_SCRIPT: &[u8] = &[0x52];
const OUTPUT_ZAT: u64 = 2_500;
const EXPECTED_WALLET_CAPABILITIES: [&str; 7] = [
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1,
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1,
    WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1,
    WALLET_ADDRESS_TRANSPARENT_BALANCES_V1,
    WALLET_ADDRESS_TRANSPARENT_HISTORY_V1,
    WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1,
    WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1,
];

static NEXT_SCHEMA: AtomicU32 = AtomicU32::new(0);

struct PgE2eHarness {
    database_url: String,
    canonical_schema: String,
    wallet_schema: String,
    segments: TempDir,
    logs: TempDir,
    blob_store: Arc<dyn SegmentBlobStore>,
}

impl PgE2eHarness {
    async fn setup() -> Result<Self> {
        let database_url = std::env::var(DATABASE_URL_ENV).map_err(|_| {
            eyre!("{DATABASE_URL_ENV} must point to a disposable PostgreSQL database")
        })?;
        let seq = NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let canonical_schema = format!("zpg_e2e_c_{pid}_{seq}");
        let wallet_schema = format!("zpg_e2e_w_{pid}_{seq}");
        drop_schemas(&database_url, &canonical_schema, &wallet_schema).await?;

        let segments = TempDir::new()?;
        let logs = TempDir::new()?;
        let blob_store: Arc<dyn SegmentBlobStore> =
            Arc::new(FsSegmentBlobStore::open(segments.path())?);
        Ok(Self {
            database_url,
            canonical_schema,
            wallet_schema,
            segments,
            logs,
            blob_store,
        })
    }

    fn canonical_pool(&self) -> PostgresPoolConfig {
        let mut pool =
            PostgresPoolConfig::new(self.database_url.clone().into(), &self.canonical_schema);
        pool.ssl_mode = PostgresSslMode::Disable;
        pool
    }

    fn wallet_pool(&self) -> PostgresPoolConfig {
        let mut pool =
            PostgresPoolConfig::new(self.database_url.clone().into(), &self.wallet_schema);
        pool.ssl_mode = PostgresSslMode::Disable;
        pool
    }

    fn index_env(&self, node_url: &str, ops_addr: SocketAddr) -> Result<Vec<(String, String)>> {
        let segments_path = path_str(self.segments.path())?;
        Ok(vec![
            (
                "ZINDER_NETWORK__NAME".to_owned(),
                "zcash-regtest".to_owned(),
            ),
            ("ZINDER_NODE__JSON_RPC_ADDR".to_owned(), node_url.to_owned()),
            ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
            (
                "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
                self.database_url.clone(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
                self.database_url.clone(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__SCHEMA".to_owned(),
                self.canonical_schema.clone(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__SSL_MODE".to_owned(),
                "disable".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS".to_owned(),
                "50".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
                "fs".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__PATH".to_owned(),
                segments_path.to_owned(),
            ),
            (
                "ZINDER_WALLET__POSTGRES__SCHEMA".to_owned(),
                self.wallet_schema.clone(),
            ),
            (
                "ZINDER_WALLET__POSTGRES__WRITER_ID".to_owned(),
                "pg-wallet-e2e-projector".to_owned(),
            ),
            (
                "ZINDER_INGEST__REORG_WINDOW_BLOCKS".to_owned(),
                REORG_WINDOW.to_string(),
            ),
            (
                "ZINDER_WALLET_PROJECTOR__REORG_WINDOW_BLOCKS".to_owned(),
                REORG_WINDOW.to_string(),
            ),
            ("ZINDER_OPS__LISTEN_ADDR".to_owned(), ops_addr.to_string()),
        ])
    }

    fn query_env(
        &self,
        node_url: &str,
        grpc_addr: SocketAddr,
        ops_addr: SocketAddr,
    ) -> Result<Vec<(String, String)>> {
        let segments_path = path_str(self.segments.path())?;
        Ok(vec![
            ("ZINDER_DEPLOYMENT__PRESET".to_owned(), "wallet".to_owned()),
            (
                "ZINDER_NETWORK__NAME".to_owned(),
                "zcash-regtest".to_owned(),
            ),
            ("ZINDER_NODE__JSON_RPC_ADDR".to_owned(), node_url.to_owned()),
            ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
            (
                "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
                self.database_url.clone(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__SCHEMA".to_owned(),
                self.canonical_schema.clone(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__SSL_MODE".to_owned(),
                "disable".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS".to_owned(),
                "50".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
                "fs".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__PATH".to_owned(),
                segments_path.to_owned(),
            ),
            (
                "ZINDER_WALLET__POSTGRES__SCHEMA".to_owned(),
                self.wallet_schema.clone(),
            ),
            (
                "ZINDER_QUERY__REORG_WINDOW_BLOCKS".to_owned(),
                REORG_WINDOW.to_string(),
            ),
            (
                "ZINDER_QUERY__LISTEN_ADDR".to_owned(),
                grpc_addr.to_string(),
            ),
            ("ZINDER_OPS__LISTEN_ADDR".to_owned(), ops_addr.to_string()),
        ])
    }

    async fn cleanup(self) -> Result<()> {
        drop_schemas(
            &self.database_url,
            &self.canonical_schema,
            &self.wallet_schema,
        )
        .await
    }
}

impl Drop for PgE2eHarness {
    #[allow(
        clippy::disallowed_methods,
        reason = "test fixture runs synchronous cleanup from a multi-thread test runtime"
    )]
    fn drop(&mut self) {
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        if runtime.runtime_flavor() == RuntimeFlavor::MultiThread {
            let _ = tokio::task::block_in_place(|| {
                #[allow(
                    clippy::disallowed_methods,
                    reason = "synchronous Drop test cleanup uses block_in_place on a multi-thread runtime"
                )]
                runtime.block_on(drop_schemas(
                    &self.database_url,
                    &self.canonical_schema,
                    &self.wallet_schema,
                ))
            });
        }
    }
}

struct ChildGuard {
    label: &'static str,
    child: Option<Child>,
    log_path: std::path::PathBuf,
}

impl ChildGuard {
    fn spawn(
        label: &'static str,
        args: &[&str],
        env: &[(String, String)],
        log_path: std::path::PathBuf,
    ) -> Result<Self> {
        let mut cmd = Command::new(zinder_testkit::bin_exe!("zinder"));
        cmd.args(args);
        for (env_name, _) in std::env::vars_os() {
            if let Some(key) = env_name.to_str()
                && key.starts_with("ZINDER_")
            {
                cmd.env_remove(&env_name);
            }
        }
        for (key, setting) in env {
            cmd.env(key, setting);
        }
        let log_file = File::create(&log_path)?;
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log_file))
            .spawn()?;
        Ok(Self {
            label,
            child: Some(child),
            log_path,
        })
    }

    fn try_wait(&mut self) -> Result<Option<std::process::ExitStatus>> {
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        Ok(child.try_wait()?)
    }

    fn read_log(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    async fn terminate_and_wait(&mut self) -> Result<()> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        #[cfg(unix)]
        if let Ok(raw_pid) = i32::try_from(child.id())
            && let Some(pid) = rustix::process::Pid::from_raw(raw_pid)
        {
            rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
        }
        let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
        loop {
            if let Some(status) = child.try_wait()? {
                ensure!(
                    status.success(),
                    "{} exited with {status} on SIGTERM:\n{}",
                    self.label,
                    self.read_log()
                );
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                eyre::bail!(
                    "timed out waiting for {} to drain on SIGTERM:\n{}",
                    self.label,
                    self.read_log()
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct WalletFixture {
    chain: ChainFixture,
    tip: BlockId,
    spent_outpoint: TransparentOutPoint,
    unspent_outpoint: TransparentOutPoint,
    spender_txid: TransactionId,
    spend_block: BlockId,
    missing_outpoint: TransparentOutPoint,
}

impl WalletFixture {
    fn build() -> Result<Self> {
        let mut chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(3);
        let b1 = fixture_block(&chain, 1)?;
        let b2 = fixture_block(&chain, 2)?;
        let b3 = fixture_block(&chain, 3)?;

        chain = add_coinbase(chain, &b1, txid(0xc1, 1));
        chain = add_coinbase(chain, &b2, txid(0xc2, 2));
        chain = add_coinbase(chain, &b3, txid(0xc3, 3));

        let b1_first = txid(0x11, 1);
        let b1_second = txid(0x11, 2);
        chain = add_output_tx(chain, &b1, 1, b1_first, PRIMARY_SCRIPT);
        chain = add_output_tx(chain, &b1, 2, b1_second, PRIMARY_SCRIPT);

        chain = add_output_tx(chain, &b2, 1, txid(0x22, 1), PRIMARY_SCRIPT);
        chain = add_output_tx(chain, &b2, 2, txid(0x22, 2), PRIMARY_SCRIPT);
        chain = add_output_tx(chain, &b2, 3, txid(0x29, 1), SECONDARY_SCRIPT);

        let spent_outpoint = TransparentOutPoint::new(b1_first, 0);
        let spender_txid = txid(0x33, 1);
        chain = add_output_tx(chain, &b3, 1, spender_txid, PRIMARY_SCRIPT);
        chain = chain.with_transparent_spend_fact(TransparentSpendFact::new(
            spent_outpoint,
            0,
            spender_txid,
            0,
            b3.height,
            b3.hash,
            OUTPUT_ZAT,
            primary_lock(),
            b1.height,
            b1.hash,
        ));

        let spend_block = BlockId::new(b3.height, b3.hash);
        Ok(Self {
            chain,
            tip: spend_block,
            spent_outpoint,
            unspent_outpoint: TransparentOutPoint::new(spender_txid, 0),
            spender_txid,
            spend_block,
            missing_outpoint: TransparentOutPoint::new(txid(0x99, 9), 7),
        })
    }
}

/// End-to-end validation of the PostgreSQL `WalletIndex` deployment across
/// `zinder index --preset wallet` and `zinder run query` sharing one
/// PostgreSQL database and segment store.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_wallet_end_to_end_serves_wallet_index_and_releases_fence() -> Result<()> {
    tokio::time::timeout(E2E_TIMEOUT, run_postgres_wallet_e2e())
        .await
        .map_err(|_| eyre!("PostgreSQL wallet end-to-end test exceeded {E2E_TIMEOUT:?}"))?
}

async fn run_postgres_wallet_e2e() -> Result<()> {
    let harness = PgE2eHarness::setup().await?;
    let fixture = WalletFixture::build()?;
    seed_canonical_store(&harness, &fixture).await?;
    zinder_postgres::upgrade_wallet_schema(
        &harness.wallet_pool(),
        &harness.canonical_schema,
        Network::ZcashRegtest,
    )
    .await?;
    let node = start_mock_node(fixture.tip)?;

    let index_ops_addr = allocate_free_port()?;
    let index_env = harness.index_env(&node.url(), index_ops_addr)?;
    verify_index_supervision_plan(&index_env)?;

    let mut index_child = ChildGuard::spawn(
        "zinder index --preset wallet",
        &["index", "--preset", "wallet"],
        &index_env,
        harness.logs.path().join("index.stderr.log"),
    )?;
    wait_for_wallet_ready_and_ops(&harness, index_ops_addr, &mut index_child).await?;

    let query_grpc_addr = allocate_free_port()?;
    let query_ops_addr = allocate_free_port()?;
    let query_env = harness.query_env(&node.url(), query_grpc_addr, query_ops_addr)?;
    let mut query_child = ChildGuard::spawn(
        "zinder run query",
        &["run", "query"],
        &query_env,
        harness.logs.path().join("query.stderr.log"),
    )?;
    wait_for_ops_ready("zinder run query", query_ops_addr, &mut query_child).await?;

    let mut clients = NativeIndexClients::connect(format!("http://{query_grpc_addr}")).await?;
    assert_server_info(&mut clients).await?;
    assert_wallet_balances(&mut clients, fixture.tip).await?;
    assert_wallet_unspent_outputs(&mut clients, &fixture).await?;
    assert_wallet_spend_status(&mut clients, &fixture).await?;

    query_child.terminate_and_wait().await?;
    index_child.terminate_and_wait().await?;
    assert_wallet_fence_released(&harness).await?;
    harness.cleanup().await
}

fn verify_index_supervision_plan(index_env: &[(String, String)]) -> Result<()> {
    let scope = ConfigScope::index(ConfigScopeArgs {
        preset: Some(Preset::Wallet),
        readers_only: false,
        full_blocks: false,
        data_dir: None,
        config_path: None,
    });
    let plan = prepare_supervision_plan_with_env(&scope, index_env.iter().cloned())?;
    let roles: Vec<ServiceRole> = plan.roles.iter().map(|spec| spec.role).collect();
    ensure!(
        roles == [ServiceRole::Ingest, ServiceRole::Projector],
        "expected [Ingest, Projector] in index wallet plan, got {roles:?}"
    );
    Ok(())
}

async fn seed_canonical_store(harness: &PgE2eHarness, fixture: &WalletFixture) -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let baseline = CanonicalBaseline::new(&fixture.chain)
        .with_settled_tip(BlockHeight::new(SETTLED_HEIGHT))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);
    let inputs = baseline.writer_inputs(&activations)?;
    zinder_postgres::upgrade_canonical_schema(&harness.canonical_pool(), activations.network())
        .await?;
    let writer_cfg = PostgresWriterConfig::new(
        harness.canonical_pool(),
        Arc::clone(&harness.blob_store),
        "e2e-canonical-seed",
    );
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(writer_cfg, inputs.build_plan, [0x42; 32])
            .await?;
    builder
        .bulk_load_blocks(inputs.blocks, inputs.subtree_roots)
        .await?;
    builder
        .confirm_source_tip_checkpoint(&inputs.tip_checkpoint)
        .await?;
    let (writer, _) = builder
        .finish_baseline(inputs.settled_tip, inputs.created_at, &activations)
        .await?;
    writer.release_lease().await?;
    Ok(())
}

fn start_mock_node(tip: BlockId) -> Result<JsonRpcTestServer> {
    let activations = sample_regtest_upgrade_activations();
    let genesis_hex = hex::encode(regtest_genesis_block_bytes()?);
    let tip_hash_hex = encode_rpc_block_hash_hex(tip.hash);
    let blockchain_info = RpcReply::blockchain_info(
        json!({
            "pruned": false,
            "blocks": tip.height.value(),
            "bestblockhash": tip_hash_hex,
        }),
        &activations,
    )?;
    JsonRpcTestServer::start([
        method("rpc.discover").reply_with(|_| {
            RpcReply::result(json!({
                "openrpc": "1.3.2",
                "methods": [
                    {"name": "getblock"},
                    {"name": "getblockhash"},
                    {"name": "getbestblockheightandhash"},
                    {"name": "z_gettreestate"},
                    {"name": "z_getsubtreesbyindex"},
                    {"name": "getblockchaininfo"},
                    {"name": "getrawmempool"},
                    {"name": "getstandardfee"},
                    {"name": "rpc.discover"},
                ],
            }))
        }),
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        method("getblock").reply_with(move |_| RpcReply::result(json!(genesis_hex))),
        method("getblockhash").reply_with(move |_| RpcReply::result(json!(tip_hash_hex))),
        method("getbestblockheightandhash").reply_with(move |_| {
            RpcReply::result(json!({
                "height": tip.height.value(),
                "hash": tip.hash.as_bytes(),
            }))
        }),
        method("getrawmempool").reply_with(|_| RpcReply::result(json!([]))),
        method("getstandardfee")
            .reply_with(|_| RpcReply::result(json!({"standard_fee": 1000, "version": 1}))),
    ])
}

async fn wait_for_wallet_ready_and_ops(
    harness: &PgE2eHarness,
    ops_addr: SocketAddr,
    child: &mut ChildGuard,
) -> Result<()> {
    let probe_pool = PostgresProbePool::new_async(harness.wallet_pool()).await?;
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait()? {
            eyre::bail!(
                "{} exited early while waiting for wallet READY ({status}):\n{}",
                child.label,
                child.read_log()
            );
        }
        let control_ready = matches!(
            probe_pool
                .inspect_wallet_control_state(Network::ZcashRegtest)
                .await,
            Ok(Some(control)) if matches!(control.build_state, WalletProjectionBuildState::Ready(_))
        );
        let store_ready = probe_pool
            .probe_ready_wallet_store(Network::ZcashRegtest)
            .await
            .unwrap_or(false);
        let ops_ready = matches!(http_get(ops_addr, "/readyz").await, Ok((200, _)));
        if control_ready && store_ready && ops_ready {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            let last_ops = http_get(ops_addr, "/readyz").await;
            eyre::bail!(
                "timed out waiting for wallet control READY and {} /readyz (control_ready={control_ready}, store_ready={store_ready}, ops={last_ops:?}):\n{}",
                child.label,
                child.read_log()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_ops_ready(
    label: &str,
    ops_addr: SocketAddr,
    child: &mut ChildGuard,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait()? {
            eyre::bail!(
                "{label} exited early while waiting for /readyz ({status}):\n{}",
                child.read_log()
            );
        }
        if let Ok((200, _)) = http_get(ops_addr, "/readyz").await {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            let last_ops = http_get(ops_addr, "/readyz").await;
            eyre::bail!(
                "timed out waiting for {label} /readyz at {ops_addr} (last={last_ops:?}):\n{}",
                child.read_log()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_server_info(clients: &mut NativeIndexClients) -> Result<()> {
    let reply = clients
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await?
        .into_inner();
    let server_info = reply
        .info
        .as_ref()
        .ok_or_else(|| eyre!("ServerInfoResponse omitted info"))?;
    ensure!(
        server_info.reorg_window_blocks == REORG_WINDOW,
        "unexpected reorg_window_blocks: {}",
        server_info.reorg_window_blocks
    );
    let descriptor = server_info
        .common
        .as_ref()
        .ok_or_else(|| eyre!("ServerInfoResponse omitted common ServerInfo"))?;
    ensure!(
        descriptor.network == "zcash-regtest",
        "unexpected ServerInfo network: {}",
        descriptor.network
    );
    let advertised: BTreeSet<&str> = descriptor.capabilities.iter().map(String::as_str).collect();
    for expected in EXPECTED_WALLET_CAPABILITIES {
        ensure!(
            advertised.contains(expected),
            "missing wallet capability {expected} in {advertised:?}"
        );
    }
    for expected in [
        CHAIN_READ_SERVER_INFO_V1,
        CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
        CHAIN_EVENTS_MEMPOOL_V1,
    ] {
        ensure!(
            advertised.contains(expected),
            "missing chain capability {expected} in {advertised:?}"
        );
    }
    Ok(())
}

async fn assert_wallet_balances(clients: &mut NativeIndexClients, tip: BlockId) -> Result<()> {
    for (locks, expected_zat, expected_count) in [
        (vec![primary_lock()], 4 * OUTPUT_ZAT, 1_u32),
        (vec![secondary_lock()], OUTPUT_ZAT, 1_u32),
        (
            vec![primary_lock(), secondary_lock()],
            5 * OUTPUT_ZAT,
            2_u32,
        ),
    ] {
        let reply = clients
            .wallet
            .transparent_address_balances(wallet::TransparentAddressBalancesRequest {
                addresses: locks.into_iter().map(lock_lookup).collect(),
                at_epoch_id: None,
                at_visible_tip: None,
            })
            .await?
            .into_inner();
        let epoch = reply
            .chain_view
            .as_ref()
            .and_then(|view| view.chain_epoch.as_ref())
            .ok_or_else(|| eyre!("TransparentAddressBalancesResponse omitted chain_epoch"))?;
        let visible_height = epoch.visible_tip.as_ref().map(|blk| blk.height);
        let settled_height = epoch.settled_tip.as_ref().map(|blk| blk.height);
        ensure!(
            visible_height == Some(tip.height.value()) && settled_height == Some(SETTLED_HEIGHT),
            "unexpected wallet balance chain_epoch heights: {epoch:?}"
        );
        ensure!(
            reply.confirmed_zat == expected_zat && reply.address_count == expected_count,
            "unexpected balances: expected ({expected_zat}, {expected_count}), got ({}, {})",
            reply.confirmed_zat,
            reply.address_count
        );
    }
    Ok(())
}

async fn assert_wallet_unspent_outputs(
    clients: &mut NativeIndexClients,
    fixture: &WalletFixture,
) -> Result<()> {
    let primary_outputs = collect_unspent(clients, primary_lock()).await?;
    ensure!(
        primary_outputs.len() == 4,
        "expected 4 unspent outputs for primary lock, got {}",
        primary_outputs.len()
    );
    let spent_txid_hex = encode_rpc_transaction_id_hex(fixture.spent_outpoint.transaction_id);
    let unspent_txid_hex = encode_rpc_transaction_id_hex(fixture.unspent_outpoint.transaction_id);
    let mut saw_spender_output = false;
    for entry in &primary_outputs {
        ensure!(
            entry.value_zat == OUTPUT_ZAT,
            "unexpected output zat: {entry:?}"
        );
        let outpoint = entry
            .outpoint
            .as_ref()
            .ok_or_else(|| eyre!("unspent output omitted outpoint"))?;
        ensure!(
            outpoint.transaction_id != spent_txid_hex,
            "spent outpoint {spent_txid_hex} appeared in unspent outputs"
        );
        if outpoint.transaction_id == unspent_txid_hex
            && outpoint.output_index == fixture.unspent_outpoint.output_index
        {
            saw_spender_output = true;
        }
    }
    ensure!(
        saw_spender_output,
        "missing spender change output in unspent set"
    );

    let secondary_outputs = collect_unspent(clients, secondary_lock()).await?;
    ensure!(
        secondary_outputs.len() == 1 && secondary_outputs[0].value_zat == OUTPUT_ZAT,
        "unexpected secondary unspent outputs: {secondary_outputs:?}"
    );
    Ok(())
}

async fn collect_unspent(
    clients: &mut NativeIndexClients,
    lock: TransparentLockHash,
) -> Result<Vec<wallet::TransparentUnspentOutput>> {
    let mut stream = clients
        .wallet
        .transparent_address_unspent_outputs(Request::new(
            wallet::TransparentAddressUnspentOutputsRequest {
                address: Some(lock_lookup(lock)),
                start_height: 0,
                at_epoch_id: None,
                at_visible_tip: None,
            },
        ))
        .await?
        .into_inner();
    let mut outputs = Vec::new();
    let mut saw_header = false;
    while let Some(chunk) = stream.next().await.transpose()? {
        match chunk.body {
            Some(wallet::transparent_unspent_outputs_chunk::Body::Header(_)) => {
                saw_header = true;
            }
            Some(wallet::transparent_unspent_outputs_chunk::Body::Item(entry)) => {
                ensure!(saw_header, "unspent stream emitted entry before header");
                outputs.push(entry);
            }
            None => eyre::bail!("unspent stream chunk omitted body"),
        }
    }
    ensure!(saw_header, "unspent stream omitted header");
    Ok(outputs)
}

async fn assert_wallet_spend_status(
    clients: &mut NativeIndexClients,
    fixture: &WalletFixture,
) -> Result<()> {
    let reply = clients
        .wallet
        .transparent_outpoint_spend_status(wallet::TransparentOutpointSpendStatusRequest {
            outpoints: vec![
                proto_outpoint(fixture.spent_outpoint),
                proto_outpoint(fixture.unspent_outpoint),
                proto_outpoint(fixture.missing_outpoint),
            ],
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    ensure!(
        reply.entries.len() == 3,
        "expected 3 spend status entries, got {}",
        reply.entries.len()
    );
    match &reply.entries[0].status {
        Some(wallet::transparent_outpoint_spend_status_entry::Status::SpentBy(spent_by)) => {
            ensure!(
                spent_by.spending_transaction_id
                    == encode_rpc_transaction_id_hex(fixture.spender_txid)
                    && spent_by.input_index == 0
                    && spent_by
                        .block
                        .as_ref()
                        .is_some_and(|blk| blk.height == fixture.spend_block.height.value()),
                "unexpected spent_by entry: {spent_by:?}"
            );
        }
        other => eyre::bail!("expected SpentBy for spent outpoint, got {other:?}"),
    }
    ensure!(
        matches!(
            reply.entries[1].status,
            Some(wallet::transparent_outpoint_spend_status_entry::Status::Unspent(_))
        ),
        "expected Unspent for unspent outpoint, got {:?}",
        reply.entries[1].status
    );
    ensure!(
        matches!(
            reply.entries[2].status,
            Some(wallet::transparent_outpoint_spend_status_entry::Status::NotFound(_))
        ),
        "expected NotFound for missing outpoint, got {:?}",
        reply.entries[2].status
    );
    Ok(())
}

async fn assert_wallet_fence_released(harness: &PgE2eHarness) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(&harness.database_url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let row = client
        .query_one(
            &format!(
                "SELECT lease_expires_at <= clock_timestamp(), owner_id \
                 FROM {}.wallet_writer_fence WHERE id = 1",
                harness.wallet_schema
            ),
            &[],
        )
        .await;
    drop(client);
    driver.abort();
    let row = row?;
    let expired: bool = row.get(0);
    let owner_id: String = row.get(1);
    ensure!(
        expired && owner_id == "pg-wallet-e2e-projector",
        "wallet_writer_fence was not released cleanly (expired={expired}, owner_id={owner_id})"
    );

    let verifier_fence = PostgresWalletStore::claim_writer_fence(
        &harness.wallet_pool(),
        "post-e2e-verifier",
        Duration::from_secs(5),
    )
    .await?;
    PostgresWalletStore::release_writer_fence(&harness.wallet_pool(), &verifier_fence).await?;
    Ok(())
}

async fn drop_schemas(database_url: &str, canonical: &str, wallet: &str) -> Result<()> {
    let (client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let wallet_dropped = drop_test_schema(&client, wallet).await;
    let canonical_dropped = drop_test_schema(&client, canonical).await;
    drop(client);
    driver.abort();
    wallet_dropped?;
    canonical_dropped?;
    Ok(())
}

async fn http_get(addr: SocketAddr, path: &str) -> Result<(u16, String)> {
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status_line = text.lines().next().unwrap_or_default();
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|digits| digits.parse::<u16>().ok())
        .ok_or_else(|| eyre!("malformed HTTP status line: {status_line}"))?;
    let body = text
        .split_once("\r\n\r\n")
        .map_or("", |(_, b)| b)
        .to_owned();
    Ok((code, body))
}

fn allocate_free_port() -> Result<SocketAddr> {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?)
}

fn path_str(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| eyre!("path is not valid UTF-8"))
}

fn lock_lookup(lock: TransparentLockHash) -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::LockHash(
            lock.as_bytes().to_vec(),
        )),
    }
}

fn proto_outpoint(outpoint: TransparentOutPoint) -> chain::OutPoint {
    chain::OutPoint {
        transaction_id: encode_rpc_transaction_id_hex(outpoint.transaction_id),
        output_index: outpoint.output_index,
    }
}

fn primary_lock() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(PRIMARY_SCRIPT)
}

fn secondary_lock() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(SECONDARY_SCRIPT)
}

fn add_coinbase(chain: ChainFixture, block: &FixtureBlock, txid: TransactionId) -> ChainFixture {
    let raw = format!("pg-e2e-coinbase-{}", block.height.value()).into_bytes();
    chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        txid,
        block.height,
        block.hash,
        raw,
    ))
}

fn add_output_tx(
    chain: ChainFixture,
    block: &FixtureBlock,
    tx_index: u32,
    txid: TransactionId,
    script_pub_key: &[u8],
) -> ChainFixture {
    let raw = format!("pg-e2e-tx-{}-{}", block.height.value(), tx_index).into_bytes();
    let updated = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        txid,
        block.height,
        block.hash,
        tx_index,
        raw,
    ));
    updated.with_address_output_index(TransparentUnspentOutput::new(
        script_pub_key.to_vec(),
        TransparentOutPoint::new(txid, 0),
        OUTPUT_ZAT,
        block.height,
        block.hash,
    ))
}

fn txid(prefix: u8, index: u32) -> TransactionId {
    let mut bytes = [prefix; 32];
    bytes[28..].copy_from_slice(&index.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn fixture_block(chain: &ChainFixture, height: u32) -> Result<FixtureBlock> {
    chain
        .block_at(BlockHeight::new(height))
        .cloned()
        .ok_or_else(|| eyre!("the fixture has no block at height {height}"))
}
