#![allow(
    missing_docs,
    reason = "Integration test names describe the PostgreSQL lightwalletd wallet serving contract under test."
)]

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use eyre::{ensure, eyre};
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{
    Code, Request,
    transport::{Channel, Server},
};
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, Network, NetworkUpgradeActivations, TransactionId,
    TransparentLockHash, TransparentOutPoint, TransparentOutputFact, TransparentSpendFact,
    TransparentUnspentOutput, UnixTimestampMillis,
    wire::{
        encode_internal_transaction_id, encode_post_quantum_lookup, encode_rpc_block_hash_hex,
        parse_post_quantum_lookup,
    },
};
use zinder_ingest::{
    CanonicalConstructionConfig, CommitmentTreeSizes, RawBlobPolicy, load_fresh_canonical,
    position_canonical_block, prepare_canonical_block,
};
use zinder_lightwalletd::{CanonicalReaderSlot, LightwalletdGrpcAdapter};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresCanonicalReader, PostgresCanonicalWriter, PostgresPoolConfig,
    PostgresReaderConfig, PostgresSslMode, PostgresWriterConfig, upgrade_canonical_schema,
    upgrade_wallet_schema,
};
use zinder_proto::compat::lightwalletd::{
    self, AddressList, BlockId as ProtoBlockId, BlockRange, Empty, GetAddressUtxosArg,
    GetAddressUtxosReply, GetMempoolTxRequest, PoolType, TransparentAddressBlockFilter, TxFilter,
    compact_tx_streamer_client::CompactTxStreamerClient,
    compact_tx_streamer_server::CompactTxStreamer as _,
};
use zinder_query::{
    DEFAULT_TREE_STATE_REPLAY_WAIT, DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT, EpochPinRetention,
    ForwardedReadLimit, OrderedBroadcaster, PostgresSnapshotReader, PostgresWalletFollowPolicy,
    PostgresWalletRefresh, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair, WalletServingReadiness,
    open_postgres_wallet_serving_pair, spawn_postgres_wallet_refresh,
};
use zinder_runtime::Readiness;
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_source::{
    DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES, NodeAuth, NodeTarget, ZebraJsonRpcSource,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalLiveReplacement,
    CanonicalReorgPolicy, CanonicalReplacementBlock, CanonicalStoreBuildPlan, RawBlobRetention,
    RocksDbCanonicalBuilder, RocksDbResourceBudget,
};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureBlock, FixtureTransactionRows, JsonRpcTestServer,
    MockNodeSource, NU8_ACTIVATION_HEIGHT, Nu8ChainState, Nu8RegtestChain, RpcReply,
    WalletServingStoreFixture, canonical_live_blocks, coinbase_only_nu8_block, method,
    postgres::drop_test_schema, sample_regtest_upgrade_activations,
};
use zinder_wallet_projector::{
    postgres_build::{PostgresWalletBuildOptions, build_postgres_wallet_from_canonical},
    postgres_follow::{
        PostgresWalletFollowOptions, PostgresWalletFollowSession, PostgresWalletFollowStep,
    },
};

use crate::common::lookup_vectors::assert_post_quantum_admission;

const DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_DATABASE_URL";
const REORG_WINDOW: u32 = 2;
const SETTLED_HEIGHT: u32 = 1;

static NEXT_SCHEMA_SEQ: AtomicU32 = AtomicU32::new(0);

type StorageOnlyAdapter = LightwalletdGrpcAdapter<WalletServingQuery<()>>;
type NodeAdapter =
    LightwalletdGrpcAdapter<WalletServingQuery<Option<OrderedBroadcaster<ZebraJsonRpcSource>>>>;

struct TransparentChainSample {
    chain: ChainFixture,
    address_a: String,
    address_b: String,
    address_c: String,
    script_a: Vec<u8>,
    script_b: Vec<u8>,
}

struct PostgresWalletHarness {
    database_url: String,
    canonical_schema: String,
    wallet_schema: String,
    _segments: TempDir,
    blob_store: Arc<dyn SegmentBlobStore>,
    activations: NetworkUpgradeActivations,
    writer: PostgresCanonicalWriter,
}

impl PostgresWalletHarness {
    async fn build(chain: &ChainFixture) -> eyre::Result<Self> {
        let database_url = std::env::var(DATABASE_URL_ENV).map_err(|_| {
            eyre!("{DATABASE_URL_ENV} must point to a disposable PostgreSQL database")
        })?;
        let seq = NEXT_SCHEMA_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let canonical_schema = format!("zpg_lwd_w_c_{pid}_{seq}");
        let wallet_schema = format!("zpg_lwd_w_w_{pid}_{seq}");
        drop_schemas(&database_url, &[&canonical_schema, &wallet_schema]).await?;

        let segments = TempDir::new()?;
        let blob_store: Arc<dyn SegmentBlobStore> =
            Arc::new(FsSegmentBlobStore::open(segments.path())?);
        let activations = sample_regtest_upgrade_activations();
        let canonical_pool = pool_config(&database_url, &canonical_schema);
        let wallet_pool = pool_config(&database_url, &wallet_schema);
        upgrade_canonical_schema(&canonical_pool, activations.network()).await?;
        upgrade_wallet_schema(&wallet_pool, &canonical_schema, activations.network()).await?;

        let writer = seed_postgres_canonical(
            canonical_pool.clone(),
            Arc::clone(&blob_store),
            chain,
            &activations,
        )
        .await?;
        let reader_cfg = PostgresReaderConfig::new(
            canonical_pool,
            Arc::clone(&blob_store),
            activations.network(),
        );
        let build_opts = PostgresWalletBuildOptions::new(
            reader_cfg,
            wallet_pool,
            "lwd-pg-wallet-test-builder",
            REORG_WINDOW,
        );
        let _built = build_postgres_wallet_from_canonical(build_opts).await?;

        Ok(Self {
            database_url,
            canonical_schema,
            wallet_schema,
            _segments: segments,
            blob_store,
            activations,
            writer,
        })
    }

    fn canonical_pool(&self) -> PostgresPoolConfig {
        pool_config(&self.database_url, &self.canonical_schema)
    }

    fn wallet_pool(&self) -> PostgresPoolConfig {
        pool_config(&self.database_url, &self.wallet_schema)
    }

    fn reader_config(&self) -> PostgresReaderConfig {
        PostgresReaderConfig::new(
            self.canonical_pool(),
            Arc::clone(&self.blob_store),
            self.activations.network(),
        )
    }

    async fn sync_wallet(&self) -> eyre::Result<()> {
        let mut options = PostgresWalletFollowOptions::new(
            self.reader_config(),
            self.wallet_pool(),
            "lwd-pg-wallet-test-follower",
        );
        options.secondary_catchup_interval = Duration::from_millis(10);
        let mut session = PostgresWalletFollowSession::open(options).await?;
        loop {
            match session.step().await? {
                PostgresWalletFollowStep::CaughtUp { .. } => break,
                PostgresWalletFollowStep::Applied { .. } | PostgresWalletFollowStep::Reconverge => {
                }
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "PostgresWalletFollowStep is #[non_exhaustive]"
                )]
                other @ (PostgresWalletFollowStep::ParkedLogicalByteLimit { .. }
                | PostgresWalletFollowStep::Cancelled)
                | other => return Err(eyre!("unexpected wallet follow step: {other:?}")),
            }
        }
        session.close().await?;
        Ok(())
    }

    async fn cleanup(self) -> eyre::Result<()> {
        drop(self.writer);
        drop_schemas(
            &self.database_url,
            &[&self.wallet_schema, &self.canonical_schema],
        )
        .await
    }
}

struct RocksDbWalletHarness {
    _fixture: WalletServingStoreFixture,
    adapter: StorageOnlyAdapter,
}

impl RocksDbWalletHarness {
    fn build(chain: &ChainFixture) -> eyre::Result<Self> {
        let activations = sample_regtest_upgrade_activations();
        let mut store_fixture = WalletServingStoreFixture::from_chain(chain, &activations)?;
        let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
        let pair = WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
            Arc::new(RocksDbWalletReader::new(wallet_reader)),
        )?;
        let slot = WalletServingPairSlot::new(Arc::new(pair));
        let query = WalletServingQuery::from_serving_pair_slot(slot);
        let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
        Ok(Self {
            _fixture: store_fixture,
            adapter,
        })
    }
}

async fn drop_schemas(database_url: &str, schemas: &[&str]) -> eyre::Result<()> {
    let (client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    for schema in schemas {
        drop_test_schema(&client, schema).await?;
    }
    driver.abort();
    Ok(())
}

fn pool_config(database_url: &str, schema: &str) -> PostgresPoolConfig {
    let mut cfg = PostgresPoolConfig::new(database_url.to_owned().into(), schema);
    cfg.ssl_mode = PostgresSslMode::Disable;
    cfg
}

async fn seed_postgres_canonical(
    pool: PostgresPoolConfig,
    blob_store: Arc<dyn SegmentBlobStore>,
    chain: &ChainFixture,
    activations: &NetworkUpgradeActivations,
) -> eyre::Result<PostgresCanonicalWriter> {
    let tip_height = chain
        .tip_height()
        .map_or(SETTLED_HEIGHT, BlockHeight::value);
    let settled_height = tip_height.saturating_sub(REORG_WINDOW).max(SETTLED_HEIGHT);
    let baseline = CanonicalBaseline::new(chain)
        .with_settled_tip(BlockHeight::new(settled_height))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);
    let inputs = baseline.writer_inputs(activations)?;
    let writer_cfg = PostgresWriterConfig::new(pool, blob_store, "lwd-pg-wallet-test-writer");
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(writer_cfg, inputs.build_plan, [0x44; 32])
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
    Ok(writer)
}

fn transparent_address(seed: u8) -> ZebraTransparentAddress {
    ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, [seed; 20])
}

fn txid(tag: u8, index: u8) -> TransactionId {
    let mut bytes = [tag; 32];
    bytes[0] = index;
    TransactionId::from_bytes(bytes)
}

fn fixture_block(chain: &ChainFixture, height: u32) -> eyre::Result<FixtureBlock> {
    chain
        .block_at(BlockHeight::new(height))
        .cloned()
        .ok_or_else(|| eyre!("missing block at height {height}"))
}

fn add_coinbase(chain: ChainFixture, block: &FixtureBlock, id: TransactionId) -> ChainFixture {
    let height_byte = u8::try_from(block.height.value()).unwrap_or(u8::MAX);
    chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        id,
        block.height,
        block.hash,
        vec![0x01, 0x00, 0x00, height_byte],
    ))
}

fn add_output_tx(
    chain: ChainFixture,
    block: &FixtureBlock,
    (tx_index, id): (u32, TransactionId),
    script: &[u8],
    zatoshis: u64,
) -> ChainFixture {
    let raw_bytes = format!("tx-{}-{tx_index}-{zatoshis}", block.height.value()).into_bytes();
    chain
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            id,
            block.height,
            block.hash,
            tx_index,
            raw_bytes,
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script.to_vec(),
            TransparentOutPoint::new(id, 0),
            zatoshis,
            block.height,
            block.hash,
        ))
}

fn add_prefix_blocks_1_and_2(
    mut chain: ChainFixture,
    script_a: &[u8],
    script_b: &[u8],
) -> eyre::Result<(ChainFixture, FixtureBlock, TransactionId)> {
    let b1 = fixture_block(&chain, 1)?;
    let b2 = fixture_block(&chain, 2)?;
    chain = add_coinbase(chain, &b1, txid(0xc1, 1));
    chain = add_coinbase(chain, &b2, txid(0xc2, 2));

    let b1_tx1 = txid(0x11, 1);
    let b1_tx2 = txid(0x11, 2);
    chain = add_output_tx(chain, &b1, (1, b1_tx1), script_a, 2_500);
    chain = add_output_tx(chain, &b1, (2, b1_tx2), script_a, 3_500);

    chain = add_output_tx(chain, &b2, (1, txid(0x22, 1)), script_a, 4_000);
    chain = add_output_tx(chain, &b2, (2, txid(0x22, 2)), script_b, 5_000);
    Ok((chain, b1, b1_tx1))
}

fn build_transparent_chain_sample() -> eyre::Result<TransparentChainSample> {
    let addr_a = transparent_address(0x11);
    let addr_b = transparent_address(0x22);
    let addr_c = transparent_address(0x33);
    let script_a = addr_a.script().as_raw_bytes().to_vec();
    let script_b = addr_b.script().as_raw_bytes().to_vec();

    let base = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(3);
    let (mut chain, b1, b1_tx1) = add_prefix_blocks_1_and_2(base, &script_a, &script_b)?;
    let b3 = fixture_block(&chain, 3)?;
    chain = add_coinbase(chain, &b3, txid(0xc3, 3));

    let b3_spender = txid(0x33, 1);
    chain = add_output_tx(chain, &b3, (1, b3_spender), &script_b, 1_500);
    chain = chain.with_transparent_spend_fact(TransparentSpendFact::new(
        TransparentOutPoint::new(b1_tx1, 0),
        0,
        b3_spender,
        0,
        b3.height,
        b3.hash,
        2_500,
        TransparentLockHash::of_script_pub_key(&script_a),
        b1.height,
        b1.hash,
    ));

    Ok(TransparentChainSample {
        chain,
        address_a: addr_a.to_string(),
        address_b: addr_b.to_string(),
        address_c: addr_c.to_string(),
        script_a,
        script_b,
    })
}

fn default_follow_policy() -> PostgresWalletFollowPolicy {
    PostgresWalletFollowPolicy {
        catchup_interval: Duration::from_millis(25),
        replica_lag_threshold_chain_epochs: 10,
        staleness_ceiling: Duration::from_secs(10),
    }
}

async fn collect_utxo_stream<QueryApi>(
    adapter: &LightwalletdGrpcAdapter<QueryApi>,
    arg: GetAddressUtxosArg,
) -> eyre::Result<Vec<lightwalletd::GetAddressUtxosReply>>
where
    QueryApi: zinder_query::WalletQueryApi + Clone + Send + Sync + 'static,
{
    let mut stream = adapter
        .get_address_utxos_stream(Request::new(arg))
        .await?
        .into_inner();
    let mut collected = Vec::new();
    while let Some(reply) = stream.next().await {
        collected.push(reply?);
    }
    Ok(collected)
}

async fn collect_tx_stream<QueryApi>(
    adapter: &LightwalletdGrpcAdapter<QueryApi>,
    address: &str,
    start: u64,
    end: u64,
    use_transactions_alias: bool,
) -> eyre::Result<Vec<lightwalletd::RawTransaction>>
where
    QueryApi: zinder_query::WalletQueryApi + Clone + Send + Sync + 'static,
{
    let filter = TransparentAddressBlockFilter {
        address: address.to_owned(),
        range: Some(BlockRange {
            start: Some(ProtoBlockId {
                height: start,
                hash: Vec::new(),
            }),
            end: Some(ProtoBlockId {
                height: end,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        }),
    };
    let mut stream = if use_transactions_alias {
        adapter
            .get_taddress_transactions(Request::new(filter))
            .await?
            .into_inner()
    } else {
        adapter
            .get_taddress_txids(Request::new(filter))
            .await?
            .into_inner()
    };
    let mut collected = Vec::new();
    while let Some(tx) = stream.next().await {
        collected.push(tx?);
    }
    Ok(collected)
}

async fn assert_utxo_conformance(
    pg_adapter: &StorageOnlyAdapter,
    rocks_adapter: &StorageOnlyAdapter,
    sample: &TransparentChainSample,
) -> eyre::Result<()> {
    for arg in [
        GetAddressUtxosArg {
            addresses: vec![sample.address_a.clone()],
            start_height: 0,
            max_entries: 0,
        },
        GetAddressUtxosArg {
            addresses: vec![sample.address_a.clone()],
            start_height: 2,
            max_entries: 0,
        },
        GetAddressUtxosArg {
            addresses: vec![sample.address_a.clone(), sample.address_b.clone()],
            start_height: 0,
            max_entries: 0,
        },
        GetAddressUtxosArg {
            addresses: vec![sample.address_a.clone(), sample.address_b.clone()],
            start_height: 0,
            max_entries: 2,
        },
        GetAddressUtxosArg {
            addresses: vec![sample.address_c.clone()],
            start_height: 0,
            max_entries: 0,
        },
    ] {
        let pg_utxos = pg_adapter
            .get_address_utxos(Request::new(arg.clone()))
            .await?
            .into_inner();
        let rocks_utxos = rocks_adapter
            .get_address_utxos(Request::new(arg.clone()))
            .await?
            .into_inner();
        assert_eq!(pg_utxos, rocks_utxos);

        let pg_stream = collect_utxo_stream(pg_adapter, arg.clone()).await?;
        let rocks_stream = collect_utxo_stream(rocks_adapter, arg).await?;
        assert_eq!(pg_stream, rocks_stream);
    }

    let invalid_arg = GetAddressUtxosArg {
        addresses: vec!["not-a-zcash-address".to_owned()],
        start_height: 0,
        max_entries: 0,
    };
    let pg_err = pg_adapter
        .get_address_utxos(Request::new(invalid_arg.clone()))
        .await
        .err()
        .ok_or_else(|| eyre!("expected PostgreSQL invalid-address error"))?;
    let rocks_err = rocks_adapter
        .get_address_utxos(Request::new(invalid_arg))
        .await
        .err()
        .ok_or_else(|| eyre!("expected RocksDB invalid-address error"))?;
    assert_eq!(pg_err.code(), Code::InvalidArgument);
    assert_eq!(pg_err.code(), rocks_err.code());
    Ok(())
}

async fn assert_transparent_conformance(
    pg_adapter: &StorageOnlyAdapter,
    rocks_adapter: &StorageOnlyAdapter,
    sample: &TransparentChainSample,
) -> eyre::Result<()> {
    let pg_lightd = pg_adapter
        .get_lightd_info(Request::new(Empty {}))
        .await?
        .into_inner();
    let rocks_lightd = rocks_adapter
        .get_lightd_info(Request::new(Empty {}))
        .await?
        .into_inner();
    ensure!(pg_lightd.taddr_support && rocks_lightd.taddr_support);
    assert_eq!(pg_lightd.block_height, rocks_lightd.block_height);
    assert_eq!(pg_lightd.chain_name, rocks_lightd.chain_name);

    assert_utxo_conformance(pg_adapter, rocks_adapter, sample).await?;

    for addresses in [
        vec![sample.address_a.clone()],
        vec![sample.address_b.clone()],
        vec![sample.address_a.clone(), sample.address_b.clone()],
        vec![sample.address_c.clone()],
    ] {
        let pg_bal = pg_adapter
            .get_taddress_balance(Request::new(AddressList {
                addresses: addresses.clone(),
            }))
            .await?
            .into_inner();
        let rocks_bal = rocks_adapter
            .get_taddress_balance(Request::new(AddressList { addresses }))
            .await?
            .into_inner();
        assert_eq!(pg_bal, rocks_bal);
    }

    for address in [&sample.address_a, &sample.address_b, &sample.address_c] {
        for use_alias in [false, true] {
            let pg_txs = collect_tx_stream(pg_adapter, address, 1, 3, use_alias).await?;
            let rocks_txs = collect_tx_stream(rocks_adapter, address, 1, 3, use_alias).await?;
            assert_eq!(pg_txs, rocks_txs);
        }
    }

    let range_req = BlockRange {
        start: Some(ProtoBlockId {
            height: 1,
            hash: Vec::new(),
        }),
        end: Some(ProtoBlockId {
            height: 3,
            hash: Vec::new(),
        }),
        pool_types: vec![PoolType::Transparent as i32],
    };
    let pg_blocks: Vec<_> = pg_adapter
        .get_block_range(Request::new(range_req.clone()))
        .await?
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()?;
    let rocks_blocks: Vec<_> = rocks_adapter
        .get_block_range(Request::new(range_req))
        .await?
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()?;
    assert_eq!(pg_blocks, rocks_blocks);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_wallet_lightwalletd_conforms_to_rocksdb_across_transparent_methods()
-> eyre::Result<()> {
    let sample = build_transparent_chain_sample()?;
    let pg_harness = PostgresWalletHarness::build(&sample.chain).await?;
    let rocks_harness = RocksDbWalletHarness::build(&sample.chain)?;

    let readiness = WalletServingReadiness::for_postgres(Readiness::default());
    let opened = open_postgres_wallet_serving_pair(
        &pg_harness.reader_config(),
        &pg_harness.wallet_pool(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        default_follow_policy(),
        &readiness,
    )
    .await?;
    let slot = WalletServingPairSlot::new(opened.pair);
    let pg_query = WalletServingQuery::from_serving_pair_slot(slot);
    let pg_adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(pg_query)?;

    assert_transparent_conformance(&pg_adapter, &rocks_harness.adapter, &sample).await?;

    drop(pg_adapter);
    drop(opened.canonical_reader);
    drop(opened.wallet_snapshot);
    pg_harness.cleanup().await
}

async fn assert_outage_transparent_reads(
    adapter: &NodeAdapter,
    sample: &TransparentChainSample,
) -> eyre::Result<()> {
    let balance = adapter
        .get_taddress_balance(Request::new(AddressList {
            addresses: vec![sample.address_a.clone()],
        }))
        .await?
        .into_inner();
    assert_eq!(balance.value_zat, 7_500);

    let utxos = adapter
        .get_address_utxos(Request::new(GetAddressUtxosArg {
            addresses: vec![sample.address_a.clone()],
            start_height: 0,
            max_entries: 0,
        }))
        .await?
        .into_inner();
    assert_eq!(utxos.address_utxos.len(), 2);

    let streamed = collect_utxo_stream(
        adapter,
        GetAddressUtxosArg {
            addresses: vec![sample.address_b.clone()],
            start_height: 0,
            max_entries: 0,
        },
    )
    .await?;
    assert_eq!(streamed.len(), 2);

    let txids = collect_tx_stream(adapter, &sample.address_a, 1, 3, false).await?;
    assert_eq!(txids.len(), 4);
    let txs = collect_tx_stream(adapter, &sample.address_b, 1, 3, true).await?;
    assert_eq!(txs.len(), 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_wallet_lightwalletd_serves_transparent_methods_during_node_outage()
-> eyre::Result<()> {
    let sample = build_transparent_chain_sample()?;
    let pg_harness = PostgresWalletHarness::build(&sample.chain).await?;
    let runtime_readiness = Readiness::default();
    let serving_readiness = WalletServingReadiness::for_postgres(runtime_readiness.clone());
    let opened = open_postgres_wallet_serving_pair(
        &pg_harness.reader_config(),
        &pg_harness.wallet_pool(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        default_follow_policy(),
        &serving_readiness,
    )
    .await?;

    let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let unreachable_addr = closed_listener.local_addr()?;
    drop(closed_listener);
    let unreachable_node = NodeTarget::new(
        Network::ZcashRegtest,
        format!("http://{unreachable_addr}"),
        NodeAuth::None,
        Duration::from_millis(200),
        DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
    );
    let broadcaster = OrderedBroadcaster::connect(&unreachable_node, &[])?;

    let slot = WalletServingPairSlot::new(opened.pair);
    let query =
        WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(broadcaster));
    let cancel = CancellationToken::new();
    let probe = query.spawn_node_readiness_probe(
        serving_readiness.clone(),
        Duration::from_millis(50),
        cancel.clone(),
    );
    let adapter: NodeAdapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime_readiness.report().is_ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    ensure!(
        runtime_readiness.report().is_ready,
        "ADR-0016: wallet-backed lightwalletd must remain READY during node outage"
    );

    assert_outage_transparent_reads(&adapter, &sample).await?;

    cancel.cancel();
    probe.await?;
    drop(adapter);
    drop(opened.canonical_reader);
    drop(opened.wallet_snapshot);
    pg_harness.cleanup().await
}

fn build_reorg_replacement_chain(sample: &TransparentChainSample) -> eyre::Result<ChainFixture> {
    let forked = sample.chain.fork_at(BlockHeight::new(3))?.extend_blocks(1);
    let (mut replacement, _, _) =
        add_prefix_blocks_1_and_2(forked, &sample.script_a, &sample.script_b)?;
    let b3_alt = fixture_block(&replacement, 3)?;
    replacement = add_coinbase(replacement, &b3_alt, txid(0xd3, 3));
    replacement = add_output_tx(
        replacement,
        &b3_alt,
        (1, txid(0x44, 1)),
        &sample.script_a,
        9_000,
    );
    Ok(replacement)
}

async fn apply_live_reorg_and_wait(
    pg_harness: &mut PostgresWalletHarness,
    replacement: &ChainFixture,
    slot: &WalletServingPairSlot,
    initial_epoch: zinder_core::ChainEpochId,
) -> eyre::Result<()> {
    let live_blocks = canonical_live_blocks(
        replacement,
        BlockHeightRange::inclusive(BlockHeight::new(3), BlockHeight::new(3)),
        &pg_harness.activations,
    )?;
    let created_at = live_blocks
        .last()
        .map(|live| live.created_at)
        .ok_or_else(|| eyre!("expected replacement block at height 3"))?;
    let replacement_rows = live_blocks
        .into_iter()
        .map(|live| (live.block, live.subtree_roots))
        .collect();
    let _fence = pg_harness
        .writer
        .commit_live_replacement(
            BlockHeight::new(3),
            replacement_rows,
            &pg_harness.activations,
            created_at,
        )
        .await?;
    pg_harness.sync_wallet().await?;

    let mut publications = slot.subscribe_publications();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if slot.capture_ephemeral().chain_epoch().id > initial_epoch {
                break;
            }
            if publications.changed().await.is_err() {
                break;
            }
        }
    })
    .await?;
    ensure!(slot.capture_ephemeral().chain_epoch().id > initial_epoch);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_wallet_lightwalletd_reconverges_transparent_state_across_live_reorg()
-> eyre::Result<()> {
    let sample = build_transparent_chain_sample()?;
    let mut pg_harness = PostgresWalletHarness::build(&sample.chain).await?;

    let readiness = WalletServingReadiness::for_postgres(Readiness::default());
    let opened = open_postgres_wallet_serving_pair(
        &pg_harness.reader_config(),
        &pg_harness.wallet_pool(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        default_follow_policy(),
        &readiness,
    )
    .await?;
    let initial_epoch = opened.pair.chain_epoch().id;
    let (slot, updater) = WalletServingPairSlot::with_updater(
        opened.pair,
        EpochPinRetention::default().request_scoped(),
    );
    let cancel = CancellationToken::new();
    let refresh_handle = spawn_postgres_wallet_refresh(
        readiness.clone(),
        PostgresWalletRefresh {
            canonical_reader: opened.canonical_reader,
            wallet_snapshot: opened.wallet_snapshot,
            head_fence: opened.head_fence,
            attestation_deadline: opened.attestation_deadline,
            policy: default_follow_policy(),
            cancel: cancel.clone(),
            serving_slot: updater,
        },
    );
    let query = WalletServingQuery::from_serving_pair_slot(slot.clone());
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;

    let before_a = adapter
        .get_taddress_balance(Request::new(AddressList {
            addresses: vec![sample.address_a.clone()],
        }))
        .await?
        .into_inner();
    assert_eq!(before_a.value_zat, 7_500);

    let replacement = build_reorg_replacement_chain(&sample)?;
    apply_live_reorg_and_wait(&mut pg_harness, &replacement, &slot, initial_epoch).await?;

    let rocks_after = RocksDbWalletHarness::build(&replacement)?;
    assert_transparent_conformance(&adapter, &rocks_after.adapter, &sample).await?;

    let after_a = adapter
        .get_taddress_balance(Request::new(AddressList {
            addresses: vec![sample.address_a.clone()],
        }))
        .await?
        .into_inner();
    assert_eq!(after_a.value_zat, 19_000);
    let after_b = adapter
        .get_taddress_balance(Request::new(AddressList {
            addresses: vec![sample.address_b.clone()],
        }))
        .await?
        .into_inner();
    assert_eq!(after_b.value_zat, 5_000);

    cancel.cancel();
    refresh_handle.await??;
    drop(adapter);
    pg_harness.cleanup().await
}

#[derive(Clone, Debug)]
struct PgExpectedUtxoSpec {
    address: String,
    script: Vec<u8>,
    txid: TransactionId,
    tx_index: u32,
    output_index: u32,
    value_zat: u64,
    height: u32,
    spent: bool,
}

struct PgDeterministicUtxoDataset {
    chain: ChainFixture,
    busy_addresses: Vec<String>,
    sparse_addresses: Vec<String>,
    records: Vec<PgExpectedUtxoSpec>,
}

struct PgUtxoQueryCase<'a> {
    label: &'a str,
    addresses: Vec<String>,
    start_height: u64,
    max_entries: u32,
}

fn pg_seeded_address(seed: u32) -> ZebraTransparentAddress {
    let mut hash = [0_u8; 20];
    hash[..4].copy_from_slice(&seed.to_be_bytes());
    hash[19] = 0xA5;
    ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, hash)
}

fn pg_seeded_txid(height: u32, tx_index: u32, tag: u8) -> TransactionId {
    let mut bytes = [tag; 32];
    bytes[..4].copy_from_slice(&height.to_be_bytes());
    bytes[4..8].copy_from_slice(&tx_index.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn build_pg_deterministic_utxo_dataset() -> eyre::Result<PgDeterministicUtxoDataset> {
    let busy: Vec<ZebraTransparentAddress> = (1..=4).map(pg_seeded_address).collect();
    let sparse: Vec<ZebraTransparentAddress> = (101..=104).map(pg_seeded_address).collect();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(5);
    let mut records = Vec::new();

    for height in 1..=5_u32 {
        let block = fixture_block(&chain, height)?;
        for tx_index in 0..2_u32 {
            let tx_id = pg_seeded_txid(height, tx_index, 0x3C);
            let raw = format!("pg-utxo-fixture-h{height}-t{tx_index}").into_bytes();
            let mut tx_rows = FixtureTransactionRows::from_raw_transaction(
                tx_id,
                block.height,
                block.hash,
                tx_index,
                raw,
            );
            let mut tx_outputs = Vec::new();
            for output_index in 0..2_u32 {
                let addr_idx = usize::try_from((height + tx_index + output_index) % 4)?;
                let addr = busy[addr_idx];
                let script = addr.script().as_raw_bytes().to_vec();
                let zatoshis = u64::from(height) * 1_000
                    + u64::from(tx_index) * 100
                    + u64::from(output_index) * 10
                    + 7;
                tx_outputs.push(TransparentOutputFact::script(
                    output_index,
                    zatoshis,
                    script.clone(),
                ));
                records.push(PgExpectedUtxoSpec {
                    address: addr.to_string(),
                    script,
                    txid: tx_id,
                    tx_index,
                    output_index,
                    value_zat: zatoshis,
                    height,
                    spent: false,
                });
            }
            tx_rows.facts.public_facts.counts.transparent_output_count =
                u32::try_from(tx_outputs.len())?;
            tx_rows.facts.transparent_outputs = tx_outputs;
            chain = chain.with_transaction_rows(tx_rows);
        }
    }

    let chain = attach_pg_fixture_spends(chain, &mut records)?;
    Ok(PgDeterministicUtxoDataset {
        chain,
        busy_addresses: busy.iter().map(ToString::to_string).collect(),
        sparse_addresses: sparse.iter().map(ToString::to_string).collect(),
        records,
    })
}

fn attach_pg_fixture_spends(
    mut chain: ChainFixture,
    records: &mut [PgExpectedUtxoSpec],
) -> eyre::Result<ChainFixture> {
    let spend_block = fixture_block(&chain, 4)?;
    let spender_txid = pg_seeded_txid(4, 2, 0x5E);
    chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        spender_txid,
        spend_block.height,
        spend_block.hash,
        2,
        b"pg-utxo-fixture-spender".to_vec(),
    ));
    for (input_index, record_idx) in [0_usize, 5_usize].into_iter().enumerate() {
        let target = records
            .get_mut(record_idx)
            .ok_or_else(|| eyre!("missing record {record_idx}"))?;
        let created_block = fixture_block(&chain, target.height)?;
        target.spent = true;
        chain = chain.with_transparent_spend_fact(TransparentSpendFact::new(
            TransparentOutPoint::new(target.txid, target.output_index),
            u32::try_from(input_index)?,
            spender_txid,
            2,
            spend_block.height,
            spend_block.hash,
            target.value_zat,
            TransparentLockHash::of_script_pub_key(&target.script),
            created_block.height,
            created_block.hash,
        ));
    }
    Ok(chain)
}

fn pg_expected_replies_for(
    records: &[PgExpectedUtxoSpec],
    selectors: &[String],
    start_height: u64,
    max_entries: u32,
) -> eyre::Result<Vec<GetAddressUtxosReply>> {
    let selected: HashSet<&str> = selectors.iter().map(String::as_str).collect();
    let mut matching: Vec<&PgExpectedUtxoSpec> = records
        .iter()
        .filter(|spec| {
            !spec.spent
                && selected.contains(spec.address.as_str())
                && u64::from(spec.height) >= start_height
        })
        .collect();
    matching.sort_by_key(|spec| (spec.height, spec.tx_index, spec.output_index));

    let cap = usize::try_from(max_entries)?;
    let mut kept = Vec::new();
    let mut idx = 0_usize;
    while idx < matching.len() {
        let height = matching[idx].height;
        let mut group_end = idx;
        while group_end < matching.len() && matching[group_end].height == height {
            group_end += 1;
        }
        let group_len = group_end - idx;
        if cap > 0 && !kept.is_empty() && kept.len() + group_len > cap {
            break;
        }
        for spec in &matching[idx..group_end] {
            kept.push(GetAddressUtxosReply {
                address: spec.address.clone(),
                txid: encode_internal_transaction_id(spec.txid).to_vec(),
                index: i32::try_from(spec.output_index)?,
                script: spec.script.clone(),
                value_zat: i64::try_from(spec.value_zat)?,
                height: u64::from(spec.height),
                pq: None,
            });
        }
        if cap > 0 && kept.len() >= cap {
            break;
        }
        idx = group_end;
    }
    Ok(kept)
}

fn pg_selectors_of_len(dataset: &PgDeterministicUtxoDataset, count: usize) -> Vec<String> {
    let mut list = Vec::with_capacity(count);
    let busy_count = dataset.busy_addresses.len();
    for pos in 0..count {
        if pos == 0 || pos == 15 || pos == 16 || pos == 255 || pos == 256 || pos + 1 == count {
            list.push(dataset.busy_addresses[pos % busy_count].clone());
        } else {
            let seed = 10_000_u32.saturating_add(u32::try_from(pos).unwrap_or(u32::MAX));
            list.push(pg_seeded_address(seed).to_string());
        }
    }
    list
}

async fn assert_pg_unary_and_stream_match(
    client: &mut CompactTxStreamerClient<Channel>,
    records: &[PgExpectedUtxoSpec],
    case: &PgUtxoQueryCase<'_>,
) -> eyre::Result<()> {
    let expected = pg_expected_replies_for(
        records,
        &case.addresses,
        case.start_height,
        case.max_entries,
    )?;
    let arg = GetAddressUtxosArg {
        addresses: case.addresses.clone(),
        start_height: case.start_height,
        max_entries: case.max_entries,
    };

    let unary = client
        .get_address_utxos(arg.clone())
        .await
        .map_err(|status| eyre!("pg unary {} failed: {status:?}", case.label))?
        .into_inner()
        .address_utxos;
    assert_eq!(unary, expected, "pg unary mismatch for {}", case.label);

    let mut stream = client
        .get_address_utxos_stream(arg)
        .await
        .map_err(|status| eyre!("pg stream open {} failed: {status:?}", case.label))?
        .into_inner();
    let mut streamed = Vec::new();
    while let Some(reply) = stream
        .message()
        .await
        .map_err(|status| eyre!("pg stream item {} failed: {status:?}", case.label))?
    {
        streamed.push(reply);
    }
    assert_eq!(streamed, expected, "pg stream mismatch for {}", case.label);
    Ok(())
}

async fn spawn_pg_loopback_listener(
    adapter: StorageOnlyAdapter,
) -> eyre::Result<(
    CompactTxStreamerClient<Channel>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let listen_addr = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server_task = tokio::spawn(async move {
        Server::builder()
            .add_service(adapter.into_server())
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = shutdown_rx.await;
            })
            .await
    });
    let client = CompactTxStreamerClient::connect(format!("http://{listen_addr}")).await?;
    Ok((client, shutdown_tx, server_task))
}

fn pg_utxo_query_cases(dataset: &PgDeterministicUtxoDataset) -> Vec<PgUtxoQueryCase<'static>> {
    vec![
        PgUtxoQueryCase {
            label: "duplicates-and-sparse",
            addresses: vec![
                dataset.busy_addresses[0].clone(),
                dataset.sparse_addresses[0].clone(),
                dataset.busy_addresses[0].clone(),
                dataset.busy_addresses[1].clone(),
                dataset.busy_addresses[0].clone(),
            ],
            start_height: 0,
            max_entries: 0,
        },
        PgUtxoQueryCase {
            label: "sparse-only",
            addresses: dataset.sparse_addresses.clone(),
            start_height: 0,
            max_entries: 0,
        },
        PgUtxoQueryCase {
            label: "start-height-3",
            addresses: dataset.busy_addresses.clone(),
            start_height: 3,
            max_entries: 0,
        },
        PgUtxoQueryCase {
            label: "start-height-tip",
            addresses: dataset.busy_addresses.clone(),
            start_height: 5,
            max_entries: 0,
        },
        PgUtxoQueryCase {
            label: "start-height-above-tip",
            addresses: dataset.busy_addresses.clone(),
            start_height: 6,
            max_entries: 0,
        },
        PgUtxoQueryCase {
            label: "max-entries-height-complete",
            addresses: dataset.busy_addresses.clone(),
            start_height: 1,
            max_entries: 5,
        },
    ]
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_indexed_utxo_rows_match_fixture() -> eyre::Result<()> {
    let dataset = build_pg_deterministic_utxo_dataset()?;
    let pg_harness = PostgresWalletHarness::build(&dataset.chain).await?;

    let readiness = WalletServingReadiness::for_postgres(Readiness::default());
    let opened = open_postgres_wallet_serving_pair(
        &pg_harness.reader_config(),
        &pg_harness.wallet_pool(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        default_follow_policy(),
        &readiness,
    )
    .await?;
    let slot = WalletServingPairSlot::new(opened.pair);
    let pg_query = WalletServingQuery::from_serving_pair_slot(slot);
    let pg_adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(pg_query)?;
    let (mut client, shutdown_tx, server_task) = spawn_pg_loopback_listener(pg_adapter).await?;

    let lightd = client.get_lightd_info(Empty {}).await?.into_inner();
    ensure!(
        lightd.taddr_support,
        "PostgreSQL wallet listener must advertise taddr_support"
    );
    assert_eq!(lightd.block_height, 5);
    assert_eq!(lightd.chain_name, "test");

    for case in &pg_utxo_query_cases(&dataset) {
        assert_pg_unary_and_stream_match(&mut client, &dataset.records, case).await?;
    }

    for count in [1_usize, 16, 17, 256, 257, 10_000] {
        let label = format!("selector-count-{count}");
        let case = PgUtxoQueryCase {
            label: &label,
            addresses: pg_selectors_of_len(&dataset, count),
            start_height: 0,
            max_entries: 0,
        };
        assert_pg_unary_and_stream_match(&mut client, &dataset.records, &case).await?;
    }

    drop(client);
    let _ = shutdown_tx.send(());
    server_task.await??;
    drop(opened.canonical_reader);
    drop(opened.wallet_snapshot);
    pg_harness.cleanup().await
}

async fn build_rocksdb_nu8_wallet_fixture(
    chain: &Nu8RegtestChain,
) -> eyre::Result<WalletServingStoreFixture> {
    let temp_dir = TempDir::new()?;
    let store_path = temp_dir.path().join("canonical");
    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre!("empty NU8 fixture chain"))?;
    let tip = chain.tip()?;
    let tip_id = BlockId::new(tip.height, tip.hash);
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &store_path,
        CanonicalStoreBuildPlan::complete(
            chain.activations(),
            first.block_time_seconds.saturating_sub(1),
            tip_id,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
        )?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source = MockNodeSource::from_blocks(chain.source_blocks().values().cloned())
        .with_checkpoints(chain.tree_state_checkpoints()?.into_values());
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::new(chain.activations().clone()),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip_id,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    let canonical_store = validated.publish_baseline(publication)?;
    WalletServingStoreFixture::from_published_canonical(
        temp_dir,
        &store_path,
        canonical_store,
        chain.activations(),
    )
}

async fn build_rocksdb_nu8_wallet_adapter(
    chain: &Nu8RegtestChain,
) -> eyre::Result<(WalletServingStoreFixture, StorageOnlyAdapter)> {
    let mut fixture = build_rocksdb_nu8_wallet_fixture(chain).await?;
    let (canonical, wallet) = fixture.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
    Ok((fixture, adapter))
}

async fn build_rocksdb_nu8_replaced_tip_adapter(
    chain: &Nu8RegtestChain,
) -> eyre::Result<(WalletServingStoreFixture, StorageOnlyAdapter)> {
    let temp_dir = TempDir::new()?;
    let store_path = temp_dir.path().join("canonical");
    let activations = chain.activations();
    let fork_tip = chain.address_capture(Nu8ChainState::ShallowReorgedOut)?.tip;
    let tip = chain.tip()?;
    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre!("empty NU8 fixture chain"))?;
    let tip_id = BlockId::new(tip.height, tip.hash);
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &store_path,
        CanonicalStoreBuildPlan::complete(
            activations,
            first.block_time_seconds.saturating_sub(1),
            tip_id,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
        )?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source = MockNodeSource::from_blocks(chain.source_blocks().values().cloned())
        .with_checkpoints(chain.tree_state_checkpoints()?.into_values());
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::new(activations.clone()),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        fork_tip,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    let canonical_store = validated.publish_baseline(publication)?;
    let fence = canonical_store.event_fence();
    let replacement = coinbase_only_nu8_block(tip)?;
    let build_block = build_nu8_replacement_block(chain, &replacement, activations)?;
    let (canonical_store, _) = canonical_store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            fence,
            vec![CanonicalReplacementBlock::new(build_block, Vec::new())],
            UnixTimestampMillis::new(1_783_933_200_001),
        ),
        activations,
    )?;
    let mut fixture = WalletServingStoreFixture::from_published_canonical(
        temp_dir,
        &store_path,
        canonical_store,
        activations,
    )?;
    let (canonical, wallet) = fixture.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
    Ok((fixture, adapter))
}

fn build_nu8_replacement_block(
    chain: &Nu8RegtestChain,
    replacement: &zinder_source::SourceBlock,
    activations: &NetworkUpgradeActivations,
) -> eyre::Result<CanonicalBuildBlock> {
    let mut blocks = chain.source_blocks().clone();
    blocks.insert(replacement.height, replacement.clone());
    let mut checkpoints = Nu8RegtestChain::tree_state_checkpoints_for(&blocks, activations)?;
    let checkpoint = checkpoints
        .remove(&replacement.height)
        .ok_or_else(|| eyre!("missing replacement checkpoint at {:?}", replacement.height))?;
    let mut sizes = CommitmentTreeSizes::default();
    for height_num in 1..replacement.height.value() {
        let src_block = blocks
            .get(&BlockHeight::new(height_num))
            .ok_or_else(|| eyre!("missing block {height_num}"))?;
        let prepared = prepare_canonical_block(src_block, activations, RawBlobPolicy::All)?;
        let _positioned = position_canonical_block(prepared, &mut sizes)?;
    }
    let prepared = prepare_canonical_block(replacement, activations, RawBlobPolicy::All)?;
    let positioned = position_canonical_block(prepared, &mut sizes)?;
    Ok(CanonicalBuildBlock {
        proof_input: None,
        facts: positioned.facts,
        replay_envelope: positioned.replay_envelope,
        compact_block: positioned.compact_block,
        tip_metadata: positioned.tip_metadata,
        tree_state_checkpoint: Some(checkpoint),
        transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
        block_blob: positioned.retained_raw_blobs.block_blob,
    })
}

async fn build_postgres_nu8_wallet_harness(
    chain: &Nu8RegtestChain,
) -> eyre::Result<PostgresWalletHarness> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("{DATABASE_URL_ENV} must point to a disposable PostgreSQL database"))?;
    let seq = NEXT_SCHEMA_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let canonical_schema = format!("zpg_lwd_nu8_c_{pid}_{seq}");
    let wallet_schema = format!("zpg_lwd_nu8_w_{pid}_{seq}");
    drop_schemas(&database_url, &[&canonical_schema, &wallet_schema]).await?;

    let segments = TempDir::new()?;
    let blob_store: Arc<dyn SegmentBlobStore> =
        Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let activations = chain.activations().clone();
    let canonical_pool = pool_config(&database_url, &canonical_schema);
    let wallet_pool = pool_config(&database_url, &wallet_schema);
    upgrade_canonical_schema(&canonical_pool, activations.network()).await?;
    upgrade_wallet_schema(&wallet_pool, &canonical_schema, activations.network()).await?;

    let writer = seed_postgres_nu8_canonical(
        canonical_pool.clone(),
        Arc::clone(&blob_store),
        chain,
        &activations,
    )
    .await?;
    let reader_cfg = PostgresReaderConfig::new(
        canonical_pool,
        Arc::clone(&blob_store),
        activations.network(),
    );
    let build_opts = PostgresWalletBuildOptions::new(
        reader_cfg,
        wallet_pool,
        "lwd-pg-nu8-wallet-builder",
        REORG_WINDOW,
    );
    let _built = build_postgres_wallet_from_canonical(build_opts).await?;

    Ok(PostgresWalletHarness {
        database_url,
        canonical_schema,
        wallet_schema,
        _segments: segments,
        blob_store,
        activations,
        writer,
    })
}

async fn build_incomplete_nu8_postgres_wallet_harness(
    chain: &Nu8RegtestChain,
) -> eyre::Result<(PostgresWalletHarness, zinder_core::BlockHash)> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("{DATABASE_URL_ENV} must point to a disposable PostgreSQL database"))?;
    let seq = NEXT_SCHEMA_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let canonical_schema = format!("zpg_lwd_nu8_inc_c_{pid}_{seq}");
    let wallet_schema = format!("zpg_lwd_nu8_inc_w_{pid}_{seq}");
    drop_schemas(&database_url, &[&canonical_schema, &wallet_schema]).await?;

    let upgrades = chain
        .activations()
        .activations()
        .iter()
        .cloned()
        .map(|upgrade| zinder_core::NetworkUpgradeActivation {
            activation_height: BlockHeight::new(1),
            ..upgrade
        })
        .collect();
    let activations = NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;
    let fixture_chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(4);
    let tip_hash = fixture_chain
        .tip_hash()
        .ok_or_else(|| eyre!("incomplete NU8 fixture missing tip hash"))?;

    let segments = TempDir::new()?;
    let blob_store: Arc<dyn SegmentBlobStore> =
        Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let canonical_pool = pool_config(&database_url, &canonical_schema);
    let wallet_pool = pool_config(&database_url, &wallet_schema);
    upgrade_canonical_schema(&canonical_pool, activations.network()).await?;
    upgrade_wallet_schema(&wallet_pool, &canonical_schema, activations.network()).await?;

    let baseline = CanonicalBaseline::new(&fixture_chain)
        .with_history_floor(BlockHeight::new(1))
        .with_settled_tip(BlockHeight::new(2))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);
    let inputs = baseline.writer_inputs(&activations)?;
    let writer_cfg = PostgresWriterConfig::new(
        canonical_pool.clone(),
        Arc::clone(&blob_store),
        "lwd-pg-nu8-inc-writer",
    );
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(writer_cfg, inputs.build_plan, [0x67; 32])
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

    let reader_cfg = PostgresReaderConfig::new(
        canonical_pool,
        Arc::clone(&blob_store),
        activations.network(),
    );
    let build_opts = PostgresWalletBuildOptions::new(
        reader_cfg,
        wallet_pool,
        "lwd-pg-nu8-inc-wallet-builder",
        REORG_WINDOW,
    );
    let _built = build_postgres_wallet_from_canonical(build_opts).await?;

    Ok((
        PostgresWalletHarness {
            database_url,
            canonical_schema,
            wallet_schema,
            _segments: segments,
            blob_store,
            activations,
            writer,
        },
        tip_hash,
    ))
}

async fn seed_postgres_nu8_canonical(
    pool: PostgresPoolConfig,
    blob_store: Arc<dyn SegmentBlobStore>,
    chain: &Nu8RegtestChain,
    activations: &NetworkUpgradeActivations,
) -> eyre::Result<PostgresCanonicalWriter> {
    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre!("empty NU8 fixture chain"))?;
    let tip = chain.tip()?;
    let tip_id = BlockId::new(tip.height, tip.hash);
    let settled_height = BlockHeight::new(tip.height.value().saturating_sub(REORG_WINDOW));
    let settled_src = chain
        .source_blocks()
        .get(&settled_height)
        .ok_or_else(|| eyre!("missing NU8 settled block {settled_height:?}"))?;
    let settled_id = BlockId::new(settled_src.height, settled_src.hash);

    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        first.block_time_seconds.saturating_sub(1),
        tip_id,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
    )?;
    let writer_cfg = PostgresWriterConfig::new(pool, blob_store, "lwd-pg-nu8-canonical-writer");
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(writer_cfg, plan, [0x66; 32]).await?;
    let mut checkpoints = chain.tree_state_checkpoints()?;
    let mut sizes = CommitmentTreeSizes::default();
    let mut build_blocks = Vec::with_capacity(usize::try_from(tip.height.value())?);
    for height_num in 1..=tip.height.value() {
        let height = BlockHeight::new(height_num);
        let src_block = chain
            .source_blocks()
            .get(&height)
            .ok_or_else(|| eyre!("missing NU8 fixture block {height_num}"))?;
        let prepared = prepare_canonical_block(src_block, activations, RawBlobPolicy::All)?;
        let positioned = position_canonical_block(prepared, &mut sizes)?;
        build_blocks.push(CanonicalBuildBlock {
            facts: positioned.facts,
            replay_envelope: positioned.replay_envelope,
            compact_block: positioned.compact_block,
            tip_metadata: positioned.tip_metadata,
            tree_state_checkpoint: checkpoints.remove(&height),
            transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
            block_blob: positioned.retained_raw_blobs.block_blob,
            proof_input: None,
        });
    }
    builder.bulk_load_blocks(build_blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            settled_id,
            UnixTimestampMillis::new(1_783_933_200_000),
            activations,
        )
        .await?;
    Ok(writer)
}

fn start_verifiable_node(
    activations: &NetworkUpgradeActivations,
    tip_hash: zinder_core::BlockHash,
) -> eyre::Result<JsonRpcTestServer> {
    let blockchain_info = RpcReply::blockchain_info(serde_json::json!({}), activations)?;
    JsonRpcTestServer::start([
        method("rpc.discover").reply_with(|_| {
            RpcReply::result(serde_json::json!({
                "openrpc": "1.3.2",
                "methods": [
                    {"name": "rpc.discover"},
                    {"name": "sendrawtransaction"},
                    {"name": "getstandardfee"},
                ],
            }))
        }),
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        method("getblockhash").reply_with(move |_| {
            RpcReply::result(serde_json::json!(encode_rpc_block_hash_hex(tip_hash)))
        }),
        method("getaddressbalance")
            .reply_with(|_| RpcReply::result(serde_json::json!({"balance": 0, "received": 0}))),
        method("getaddressutxos").reply_with(|_| RpcReply::result(serde_json::json!([]))),
        method("getaddresstxids").reply_with(|_| RpcReply::result(serde_json::json!([]))),
    ])
}

async fn assert_pq_balance_and_utxo_parity(
    pg_adapter: &StorageOnlyAdapter,
    rocks_adapter: &StorageOnlyAdapter,
    lookups: &[String],
    label: &str,
) -> eyre::Result<()> {
    let mut query_sets: Vec<Vec<String>> = lookups.iter().map(|addr| vec![addr.clone()]).collect();
    let mut combined = lookups.to_vec();
    if let Some(first) = lookups.first() {
        combined.push(first.clone());
    }
    query_sets.push(combined);

    for addresses in query_sets {
        let pg_bal = pg_adapter
            .get_taddress_balance(Request::new(AddressList {
                addresses: addresses.clone(),
            }))
            .await?
            .into_inner();
        let rocks_bal = rocks_adapter
            .get_taddress_balance(Request::new(AddressList {
                addresses: addresses.clone(),
            }))
            .await?
            .into_inner();
        assert_eq!(pg_bal, rocks_bal, "{label}: GetTaddressBalance mismatch");

        for (start_height, max_entries) in [
            (0_u64, 0_u32),
            (u64::from(NU8_ACTIVATION_HEIGHT.value()), 0),
            (0, 1),
        ] {
            let arg = GetAddressUtxosArg {
                addresses: addresses.clone(),
                start_height,
                max_entries,
            };
            let pg_utxos = pg_adapter
                .get_address_utxos(Request::new(arg.clone()))
                .await?
                .into_inner();
            let rocks_utxos = rocks_adapter
                .get_address_utxos(Request::new(arg.clone()))
                .await?
                .into_inner();
            assert_eq!(pg_utxos, rocks_utxos, "{label}: GetAddressUtxos mismatch");

            let pg_stream = collect_utxo_stream(pg_adapter, arg.clone()).await?;
            let rocks_stream = collect_utxo_stream(rocks_adapter, arg).await?;
            assert_eq!(
                pg_stream, rocks_stream,
                "{label}: GetAddressUtxosStream mismatch"
            );
        }
    }
    Ok(())
}

async fn assert_pq_history_and_metadata_parity(
    pg_adapter: &StorageOnlyAdapter,
    rocks_adapter: &StorageOnlyAdapter,
    chain: &Nu8RegtestChain,
    tip_height: u64,
    label: &str,
) -> eyre::Result<()> {
    let start = u64::from(NU8_ACTIVATION_HEIGHT.value());
    for address in chain.post_quantum_lookup_strings() {
        for use_alias in [false, true] {
            let pg_txs =
                collect_tx_stream(pg_adapter, address, start, tip_height, use_alias).await?;
            let rocks_txs =
                collect_tx_stream(rocks_adapter, address, start, tip_height, use_alias).await?;
            assert_eq!(
                pg_txs, rocks_txs,
                "{label}: PQ history mismatch ({use_alias})"
            );
        }
    }

    let funding_oracle = chain
        .source_blocks()
        .keys()
        .flat_map(|&height| chain.oracles(height))
        .find(|oracle| !oracle.post_quantum_outputs.is_empty())
        .ok_or_else(|| eyre!("missing PQ funding oracle"))?;
    let tx_filter = TxFilter {
        hash: encode_internal_transaction_id(funding_oracle.transaction_id).to_vec(),
        ..TxFilter::default()
    };
    let pg_tx = pg_adapter
        .get_transaction(Request::new(tx_filter.clone()))
        .await?
        .into_inner();
    let rocks_tx = rocks_adapter
        .get_transaction(Request::new(tx_filter))
        .await?
        .into_inner();
    assert_eq!(pg_tx, rocks_tx, "{label}: GetTransaction mismatch");

    let pg_mempool_tx = pg_adapter
        .get_mempool_tx(Request::new(GetMempoolTxRequest::default()))
        .await
        .err()
        .map(|status| status.code());
    let rocks_mempool_tx = rocks_adapter
        .get_mempool_tx(Request::new(GetMempoolTxRequest::default()))
        .await
        .err()
        .map(|status| status.code());
    assert_eq!(
        pg_mempool_tx, rocks_mempool_tx,
        "{label}: GetMempoolTx mismatch"
    );

    let pg_mempool_stream = pg_adapter
        .get_mempool_stream(Request::new(Empty {}))
        .await
        .err()
        .map(|status| status.code());
    let rocks_mempool_stream = rocks_adapter
        .get_mempool_stream(Request::new(Empty {}))
        .await
        .err()
        .map(|status| status.code());
    assert_eq!(
        pg_mempool_stream, rocks_mempool_stream,
        "{label}: GetMempoolStream mismatch"
    );
    Ok(())
}

async fn assert_pq_wallet_parity(
    pg_adapter: &StorageOnlyAdapter,
    rocks_adapter: &StorageOnlyAdapter,
    chain: &Nu8RegtestChain,
    label: &str,
) -> eyre::Result<()> {
    let pg_lightd = pg_adapter
        .get_lightd_info(Request::new(Empty {}))
        .await?
        .into_inner();
    let rocks_lightd = rocks_adapter
        .get_lightd_info(Request::new(Empty {}))
        .await?
        .into_inner();
    ensure!(pg_lightd.pq_transparent_support && rocks_lightd.pq_transparent_support);
    ensure!(pg_lightd.pq_compact_support && rocks_lightd.pq_compact_support);
    ensure!(pg_lightd.taddr_support && rocks_lightd.taddr_support);
    assert_eq!(pg_lightd.block_height, rocks_lightd.block_height);
    assert_eq!(pg_lightd.chain_name, rocks_lightd.chain_name);
    assert_eq!(
        pg_lightd.consensus_branch_id,
        rocks_lightd.consensus_branch_id
    );

    assert_pq_balance_and_utxo_parity(
        pg_adapter,
        rocks_adapter,
        chain.post_quantum_lookup_strings(),
        label,
    )
    .await?;
    assert_pq_history_and_metadata_parity(
        pg_adapter,
        rocks_adapter,
        chain,
        pg_lightd.block_height,
        label,
    )
    .await
}

async fn assert_pq_non_canonical_and_refusal_precedence(
    pg_adapter: &StorageOnlyAdapter,
    rocks_adapter: &StorageOnlyAdapter,
    lookup: &str,
) -> eyre::Result<()> {
    assert_post_quantum_admission(pg_adapter, lookup, true).await?;

    let uppercase = lookup.to_ascii_uppercase();
    let canonical = parse_post_quantum_lookup(&uppercase, Network::ZcashRegtest)?;
    let arg = GetAddressUtxosArg {
        addresses: vec![lookup.to_owned(), uppercase.clone()],
        ..GetAddressUtxosArg::default()
    };
    let pg_utxos = pg_adapter
        .get_address_utxos(Request::new(arg.clone()))
        .await?
        .into_inner();
    let rocks_utxos = rocks_adapter
        .get_address_utxos(Request::new(arg))
        .await?
        .into_inner();
    assert_eq!(pg_utxos, rocks_utxos);
    for utxo in &pg_utxos.address_utxos {
        assert_eq!(utxo.address, canonical.canonical());
    }

    let companion_receiver = concat!(
        "turegtest1gggutvzns44dnzj3v9gnvwtrjcrhg042ay8eqtwma0k7my6vk90yruazft9gk9q8yk2",
        "spz9pcksj0q0nccenc94e8r7h6g9mchg0e8xgnxcvajuartwhfmgadm8whhmhefnq4qsecgwtmw",
        "qekakawzvmwy2r6srv"
    );
    for bad_addresses in [
        vec![companion_receiver.to_owned()],
        vec![lookup.to_owned(), "not-an-address".to_owned()],
        vec!["not-an-address".to_owned(), lookup.to_owned()],
    ] {
        let pg_err = pg_adapter
            .get_address_utxos(Request::new(GetAddressUtxosArg {
                addresses: bad_addresses.clone(),
                ..GetAddressUtxosArg::default()
            }))
            .await
            .err()
            .ok_or_else(|| eyre!("expected PostgreSQL refusal for {bad_addresses:?}"))?;
        let rocks_err = rocks_adapter
            .get_address_utxos(Request::new(GetAddressUtxosArg {
                addresses: bad_addresses,
                ..GetAddressUtxosArg::default()
            }))
            .await
            .err()
            .ok_or_else(|| eyre!("expected RocksDB refusal"))?;
        assert_eq!(pg_err.code(), Code::InvalidArgument);
        assert_eq!(pg_err.code(), rocks_err.code());
    }
    Ok(())
}

async fn assert_pq_shared_output_index_numbering(
    pg_adapter: &StorageOnlyAdapter,
    chain: &Nu8RegtestChain,
) -> eyre::Result<()> {
    let utxos = pg_adapter
        .get_address_utxos(Request::new(GetAddressUtxosArg {
            addresses: chain.post_quantum_lookup_strings().to_vec(),
            ..GetAddressUtxosArg::default()
        }))
        .await?
        .into_inner()
        .address_utxos;
    let oracles: Vec<_> = chain
        .source_blocks()
        .keys()
        .flat_map(|&height| chain.oracles(height))
        .collect();
    let mut follows_script_outputs = false;
    for utxo in &utxos {
        let oracle = oracles
            .iter()
            .find(|oracle| utxo.txid == encode_internal_transaction_id(oracle.transaction_id))
            .ok_or_else(|| eyre!("UTXO reply references unknown transaction"))?;
        let position = usize::try_from(utxo.index)?
            .checked_sub(oracle.script_outputs.len())
            .ok_or_else(|| eyre!("PQ output index {} falls within script outputs", utxo.index))?;
        let output = oracle
            .post_quantum_outputs
            .get(position)
            .ok_or_else(|| eyre!("missing PQ output at position {position}"))?;
        assert_eq!(utxo.value_zat, i64::try_from(output.value_zat)?);
        ensure!(utxo.script.is_empty(), "PQ UTXO must not carry a script");
        assert_eq!(
            utxo.pq,
            Some(lightwalletd::PqOutputData {
                format: u32::from(output.format),
                scheme: u32::from(output.scheme),
                commitment: output.commitment.to_vec(),
            })
        );
        follows_script_outputs |= !oracle.script_outputs.is_empty();
    }
    ensure!(
        follows_script_outputs,
        "fixture must include an unspent PQ output indexed after a legacy script output"
    );
    Ok(())
}

async fn replace_pg_nu8_tip(
    pg_harness: &mut PostgresWalletHarness,
    chain: &Nu8RegtestChain,
    replacement: &zinder_source::SourceBlock,
    created_at_ms: u64,
) -> eyre::Result<()> {
    let build_block = build_nu8_replacement_block(chain, replacement, &pg_harness.activations)?;
    let _fence = pg_harness
        .writer
        .commit_live_replacement(
            replacement.height,
            vec![(build_block, Vec::new())],
            &pg_harness.activations,
            UnixTimestampMillis::new(created_at_ms),
        )
        .await?;
    pg_harness.sync_wallet().await
}

async fn assert_pg_capability_transitions(
    complete_pair: Arc<WalletServingReadPair>,
    incomplete_pair: Arc<WalletServingReadPair>,
    lookup: &str,
) -> eyre::Result<()> {
    let (slot, updater) = WalletServingPairSlot::with_updater(
        Arc::clone(&incomplete_pair),
        EpochPinRetention::default().request_scoped(),
    );
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(slot),
    )?;
    assert_post_quantum_admission(&adapter, lookup, false).await?;

    // Transition false -> true when refreshed to a complete NU8 pair.
    drop(updater.publish(complete_pair)?);
    assert_post_quantum_admission(&adapter, lookup, true).await?;

    // Transition true -> false when refreshed to an incomplete-history pair.
    drop(updater.publish(incomplete_pair)?);
    assert_post_quantum_admission(&adapter, lookup, false).await
}

async fn assert_pg_light_wallet_stays_unadvertised(
    pg_harness: &PostgresWalletHarness,
    chain: &Nu8RegtestChain,
    lookup: &str,
) -> eyre::Result<()> {
    let (_handle, snapshot, _status) =
        PostgresCanonicalReader::open(pg_harness.reader_config()).await?;

    let canonical_only_pair = Arc::new(WalletServingReadPair::canonical_only(Arc::new(
        PostgresSnapshotReader::new(snapshot.clone()),
    ))?);
    let canonical_only_adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(canonical_only_pair)),
    )?;
    assert_post_quantum_admission(&canonical_only_adapter, lookup, false).await?;

    let tip = chain.tip()?;
    let node = start_verifiable_node(chain.activations(), tip.hash)?;
    let light_wallet_adapter = LightwalletdGrpcAdapter::for_light_wallet(
        CanonicalReaderSlot::new(Arc::new(PostgresSnapshotReader::new(snapshot))),
        ZebraJsonRpcSource::new(
            chain.activations().network(),
            node.url(),
            NodeAuth::None,
            Duration::from_secs(2),
        )?,
        DEFAULT_TREE_STATE_REPLAY_WAIT,
        DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        ForwardedReadLimit::default(),
    );
    assert_post_quantum_admission(&light_wallet_adapter, lookup, false).await?;
    for forwarded in ["getaddressbalance", "getaddressutxos", "getaddresstxids"] {
        assert_eq!(
            node.requests_for(forwarded)?.len(),
            0,
            "PostgreSQL light-wallet must never forward PQ lookup {forwarded}"
        );
    }
    Ok(())
}

async fn assert_pg_pq_refusal_on_harness(
    pg_harness: &PostgresWalletHarness,
    tip_hash: zinder_core::BlockHash,
    lookup: &str,
    expected_first_height: BlockHeight,
) -> eyre::Result<()> {
    let readiness = WalletServingReadiness::for_postgres(Readiness::default());
    let opened = open_postgres_wallet_serving_pair(
        &pg_harness.reader_config(),
        &pg_harness.wallet_pool(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        default_follow_policy(),
        &readiness,
    )
    .await?;
    assert_eq!(
        opened
            .pair
            .canonical()
            .history_bounds()
            .first_available_height(),
        expected_first_height
    );

    let node = start_verifiable_node(&pg_harness.activations, tip_hash)?;
    let target = NodeTarget::new(
        Network::ZcashRegtest,
        node.url(),
        NodeAuth::None,
        Duration::from_secs(2),
        DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
    );
    let broadcaster = OrderedBroadcaster::connect(&target, &[])?;
    let pg_slot = WalletServingPairSlot::new(opened.pair);
    broadcaster.verify(&pg_slot).await?;

    let pg_query =
        WalletServingQuery::from_serving_pair_slot(pg_slot).with_node_broadcast(Some(broadcaster));
    let pg_adapter: NodeAdapter =
        LightwalletdGrpcAdapter::from_admitted_compatibility_query(pg_query)?;
    let pg_lightd = pg_adapter
        .get_lightd_info(Request::new(Empty {}))
        .await?
        .into_inner();
    ensure!(!pg_lightd.pq_transparent_support);
    assert_post_quantum_admission(&pg_adapter, lookup, false).await?;

    for addresses in [
        vec![lookup.to_owned(), "not-an-address".to_owned()],
        vec!["not-an-address".to_owned(), lookup.to_owned()],
    ] {
        let err = pg_adapter
            .get_address_utxos(Request::new(GetAddressUtxosArg {
                addresses,
                ..GetAddressUtxosArg::default()
            }))
            .await
            .err()
            .ok_or_else(|| eyre!("expected INVALID_ARGUMENT precedence"))?;
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    for forwarded in ["getaddressbalance", "getaddressutxos", "getaddresstxids"] {
        assert_eq!(
            node.requests_for(forwarded)?.len(),
            0,
            "indexed PostgreSQL wallet path must never forward {forwarded}"
        );
    }

    drop(pg_adapter);
    drop(opened.canonical_reader);
    drop(opened.wallet_snapshot);
    Ok(())
}

async fn open_pg_wallet_adapter(
    pg_harness: &PostgresWalletHarness,
    readiness: &WalletServingReadiness,
) -> eyre::Result<(zinder_query::OpenedPostgresWalletPair, StorageOnlyAdapter)> {
    let opened = open_postgres_wallet_serving_pair(
        &pg_harness.reader_config(),
        &pg_harness.wallet_pool(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        default_follow_policy(),
        readiness,
    )
    .await?;
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::clone(
            &opened.pair,
        ))),
    )?;
    Ok((opened, adapter))
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_wallet_pq_matches_rocksdb() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let lookup = chain
        .post_quantum_lookup_strings()
        .first()
        .cloned()
        .ok_or_else(|| eyre!("NU8 fixture must provide at least one PQ lookup string"))?;

    let (_rocks_final, rocks_adapter) = build_rocksdb_nu8_wallet_adapter(&chain).await?;
    let mut pg_harness = build_postgres_nu8_wallet_harness(&chain).await?;
    let readiness = WalletServingReadiness::for_postgres(Readiness::default());

    let (opened, pg_adapter) = open_pg_wallet_adapter(&pg_harness, &readiness).await?;
    assert_pq_wallet_parity(&pg_adapter, &rocks_adapter, &chain, "initial").await?;
    assert_pq_non_canonical_and_refusal_precedence(&pg_adapter, &rocks_adapter, &lookup).await?;
    assert_pq_shared_output_index_numbering(&pg_adapter, &chain).await?;
    drop((pg_adapter, opened));

    // Restart: reopen fresh PostgreSQL readers against the same persisted schemas.
    let (restarted, restarted_adapter) = open_pg_wallet_adapter(&pg_harness, &readiness).await?;
    assert_pq_wallet_parity(&restarted_adapter, &rocks_adapter, &chain, "restart").await?;
    drop((restarted_adapter, restarted));

    // Fork / reorg: replace tip block 133 with a coinbase-only NU8 block.
    let fork_tip = coinbase_only_nu8_block(chain.tip()?)?;
    replace_pg_nu8_tip(&mut pg_harness, &chain, &fork_tip, 1_783_933_200_001).await?;
    let (_rocks_reorg, rocks_reorg_adapter) =
        build_rocksdb_nu8_replaced_tip_adapter(&chain).await?;
    let (reorged, reorged_adapter) = open_pg_wallet_adapter(&pg_harness, &readiness).await?;
    assert_pq_wallet_parity(&reorged_adapter, &rocks_reorg_adapter, &chain, "reorg").await?;
    drop((reorged_adapter, reorged));

    // Reapply: restore the original tip block 133 and confirm parity returns.
    replace_pg_nu8_tip(&mut pg_harness, &chain, chain.tip()?, 1_783_933_200_002).await?;
    let (reapplied, reapplied_adapter) = open_pg_wallet_adapter(&pg_harness, &readiness).await?;
    assert_pq_wallet_parity(&reapplied_adapter, &rocks_adapter, &chain, "reapply").await?;
    drop(reapplied_adapter);

    // Both capability transitions: incomplete (false) -> complete NU8 (true) -> incomplete (false).
    let (incomplete_harness, _) =
        Box::pin(build_incomplete_nu8_postgres_wallet_harness(&chain)).await?;
    let (incomplete_opened, _incomplete_adapter) =
        open_pg_wallet_adapter(&incomplete_harness, &readiness).await?;
    assert_pg_capability_transitions(
        Arc::clone(&reapplied.pair),
        Arc::clone(&incomplete_opened.pair),
        &lookup,
    )
    .await?;
    drop((incomplete_opened, reapplied));

    // PostgreSQL light-wallet stays unadvertised with zero forwarded user PQ lookups.
    assert_pg_light_wallet_stays_unadvertised(&pg_harness, &chain, &lookup).await?;

    incomplete_harness.cleanup().await?;
    pg_harness.cleanup().await
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_wallet_pq_refuses_unserved_addresses() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let lookup = chain
        .post_quantum_lookup_strings()
        .first()
        .cloned()
        .unwrap_or_else(|| encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5a; 32]));

    // 1. Incomplete-history PostgreSQL wallet pair (first_available_height = 2 > NU8 = 1).
    let (incomplete_harness, incomplete_tip_hash) =
        Box::pin(build_incomplete_nu8_postgres_wallet_harness(&chain)).await?;
    assert_pg_pq_refusal_on_harness(
        &incomplete_harness,
        incomplete_tip_hash,
        &lookup,
        BlockHeight::new(2),
    )
    .await?;
    incomplete_harness.cleanup().await?;

    // 2. Complete-history PostgreSQL wallet pair on a schedule omitting NU8.
    let sample = build_transparent_chain_sample()?;
    let no_nu8_tip_hash = sample
        .chain
        .tip_hash()
        .ok_or_else(|| eyre!("transparent sample chain missing tip hash"))?;
    let no_nu8_harness = PostgresWalletHarness::build(&sample.chain).await?;
    assert_pg_pq_refusal_on_harness(
        &no_nu8_harness,
        no_nu8_tip_hash,
        &lookup,
        BlockHeight::new(1),
    )
    .await?;
    no_nu8_harness.cleanup().await
}
