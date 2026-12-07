use std::{sync::Arc, time::Duration};

use secrecy::ExposeSecret as _;
use tokio_util::sync::CancellationToken;
use zinder_runtime::ComposedReadiness;
use zinder_source::ZebraJsonRpcSource;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_releases_leases_on_target_completion_and_shutdown() -> eyre::Result<()> {
    for target in [Some(1), None] {
        Box::pin(check_postgres_ingest_exit(target)).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_reopens_a_store_published_after_its_startup_probe() -> eyre::Result<()> {
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let genesis = zebra_chain::block::genesis::regtest_genesis_block().zcash_serialize_to_vec()?;
    let probe_completed = Arc::new(tokio::sync::Notify::new());
    let archive_query = Arc::clone(&probe_completed);
    let (published_tx, published_rx) = std::sync::mpsc::sync_channel(1);
    let publication = parking_lot::Mutex::new(published_rx);
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| {
            archive_query.notify_one();
            if publication
                .lock()
                .recv_timeout(Duration::from_secs(5))
                .is_err()
            {
                return RpcReply::error("fixture did not publish its canonical store");
            }
            RpcReply::result(serde_json::json!({"blocks": 1, "pruned": false}))
        }),
        method("getbestblockheightandhash").reply(RpcReply::result(
            serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}),
        )),
        method("getblock").reply(RpcReply::result(serde_json::Value::String(hex::encode(
            genesis,
        )))),
    ])?;
    let fixture =
        postgres_ingest_fixture(Some(1), "stale_probe", CancellationToken::new(), server)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    let publish = Box::pin(async {
        probe_completed.notified().await;
        publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
        published_tx.send(())?;
        Ok(())
    });
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(Box::pin(fixture.run(Arc::clone(&activations))), publish)
    })
    .await??;
    assert_successor_can_acquire(config, reorg, &activations).await
}

async fn check_postgres_ingest_exit(target: Option<u32>) -> eyre::Result<()> {
    let fixture = postgres_ingest_test_context(target)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let fixture_config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_baseline(fixture_config.clone(), reorg, &activations).await?;
    tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(fixture.run(Arc::clone(&activations))),
    )
    .await??;
    assert_eq!(fixture.cancel.is_cancelled(), target.is_none());
    assert_successor_can_acquire(fixture_config, reorg, &activations).await
}

async fn assert_successor_can_acquire(
    fixture_config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<()> {
    use zinder_postgres::PostgresCanonicalWriter;
    let mut successor = fixture_config;
    successor.owner_id = "fixture-successor".to_owned();
    let writer = PostgresCanonicalWriter::open_ready(
        successor.clone(),
        activations.network(),
        zinder_store::RawBlobRetention::None,
        reorg,
        activations,
    )
    .await?;
    assert_eq!(writer.event_fence().visible_tip().height.value(), 1);
    let _mempool = writer.open_mempool_writer().await?;
    writer.release_lease().await?;
    drop_fixture_schema(&successor.pool).await
}

async fn drop_fixture_schema(pool: &zinder_postgres::PostgresPoolConfig) -> eyre::Result<()> {
    let (client, connection) =
        tokio_postgres::connect(pool.database_url.expose_secret(), tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let dropped = zinder_testkit::postgres::drop_test_schema(&client, &pool.schema_name).await;
    driver.abort();
    dropped.map_err(Into::into)
}

/// A removal the node reports while a mempool snapshot loads takes the
/// transaction out of that snapshot and keeps its reason, as the `rocksdb` live
/// index stages it.
///
/// A transaction added again after its removal stays, and a removal of a
/// transaction the store never listed appends nothing.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_snapshot_applies_removals_reported_while_it_loads() -> eyre::Result<()> {
    use zinder_core::MempoolEvictionReason;
    use zinder_store::MempoolEvent;

    let mut harness = PostgresMempoolHarness::start("mempool_removals").await?;
    let [expired, mined, added, transient, returned, unknown] =
        [1, 2, 3, 4, 5, 6].map(synthetic_mempool_source_entry);
    let (expired, mined, added, transient) = (expired?, mined?, added?, transient?);
    let (returned, unknown) = (returned?, unknown?);
    let tip = harness.tip;
    harness.source.push_added(expired.clone())?;
    harness.source.push_added(mined.clone())?;
    harness.certify_generation().await?;
    let anchor = harness.latest_sequence().await?;

    harness.source.close_stream();
    harness.wait_for_generation(2).await?;
    for entry in [&mined, &added, &transient, &returned] {
        harness.source.push_added(entry.clone())?;
    }
    let source = &harness.source;
    source.push_invalidated(expired.transaction_id, MempoolEvictionReason::Expired)?;
    source.push_mined(mined.transaction_id, tip.height, tip.hash)?;
    source.push_invalidated(transient.transaction_id, MempoolEvictionReason::LowFee)?;
    source.push_invalidated(returned.transaction_id, MempoolEvictionReason::LowFee)?;
    source.push_added(returned.clone())?;
    source.push_invalidated(unknown.transaction_id, MempoolEvictionReason::Expired)?;
    harness.certify_generation().await?;

    let expected = std::collections::BTreeMap::from([
        (
            expired.transaction_id,
            MempoolEvent::Invalidated {
                transaction_id: expired.transaction_id,
                reason: MempoolEvictionReason::Expired,
            },
        ),
        (
            mined.transaction_id,
            MempoolEvent::Mined {
                transaction_id: mined.transaction_id,
                mined_height: tip.height,
                block_hash: tip.hash,
            },
        ),
        (
            added.transaction_id,
            MempoolEvent::Added {
                entry: crate::build_mempool_entry(added.clone(), harness.epoch)?,
            },
        ),
        (
            returned.transaction_id,
            MempoolEvent::Added {
                entry: crate::build_mempool_entry(returned.clone(), harness.epoch)?,
            },
        ),
    ]);
    let live = std::collections::BTreeSet::from([added.transaction_id, returned.transaction_id]);
    assert_eq!(
        harness.events_after(anchor).await?,
        expected.into_iter().collect::<Vec<_>>()
    );
    assert_eq!(
        harness
            .live_transactions()
            .await?
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        live
    );
    harness.finish().await
}

/// A PostgreSQL mempool worker following a scripted source at the baseline tip.
struct PostgresMempoolHarness {
    _fixture: PostgresIngestFixture,
    pool: zinder_postgres::PostgresPoolConfig,
    writer: zinder_postgres::PostgresCanonicalWriter,
    reader: zinder_postgres::PostgresMempoolReader,
    source: zinder_testkit::MockMempoolSourceControl,
    ready_gate: crate::MempoolReadyGate,
    epoch: zinder_core::ChainEpoch,
    tip: zinder_core::BlockId,
    cancel: CancellationToken,
    worker: tokio::task::JoinHandle<Result<(), zinder_postgres::PostgresStoreError>>,
}

impl PostgresMempoolHarness {
    async fn start(label: &str) -> eyre::Result<Self> {
        let server = zinder_testkit::JsonRpcTestServer::start([])?;
        let fixture = postgres_ingest_fixture(None, label, CancellationToken::new(), server)?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let config = fixture_writer_config(&fixture)?;
        let reorg = zinder_store::CanonicalReorgPolicy::new(
            fixture.command_config.runtime_config.reorg_window_blocks,
        )?;
        publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
        let writer = zinder_postgres::PostgresCanonicalWriter::open_ready(
            config.clone(),
            activations.network(),
            zinder_store::RawBlobRetention::None,
            reorg,
            &activations,
        )
        .await?;
        let (reader, _, _) = zinder_postgres::PostgresCanonicalReader::open(
            zinder_postgres::PostgresReaderConfig::new(
                config.pool.clone(),
                Arc::clone(&config.blob_store),
                activations.network(),
            ),
        )
        .await?;
        let epoch = writer.visible_epoch();
        let (source, control) = zinder_testkit::MockMempoolSource::streaming();
        let (ready_signal, ready_gate) = crate::mempool_ready_channel();
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(crate::writer::postgres_writer::run_postgres_mempool_worker(
            Arc::new(source),
            writer.open_mempool_writer().await?,
            ready_signal,
            tokio::sync::watch::channel(epoch).1,
            cancel.clone(),
        ));
        let harness = Self {
            _fixture: fixture,
            pool: config.pool,
            writer,
            reader: reader.mempool_reader(),
            source: control,
            ready_gate,
            epoch,
            tip: zinder_core::BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            cancel,
            worker,
        };
        harness.wait_for_generation(1).await?;
        Ok(harness)
    }

    /// Waits until the worker has opened source generation `generation`.
    async fn wait_for_generation(&self, generation: u32) -> eyre::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.source.open_count() < generation {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| eyre::eyre!("the worker did not open source generation {generation}"))
    }

    /// Completes the open generation's snapshot and waits for its certification.
    async fn certify_generation(&mut self) -> eyre::Result<()> {
        self.source.complete_initial_snapshot(self.tip)?;
        let tip = self.tip;
        let ready_gate = &mut self.ready_gate;
        tokio::time::timeout(Duration::from_secs(5), async {
            while ready_gate.certified_source_tip() != Some(tip) {
                ready_gate.changed().await?;
            }
            Ok::<_, eyre::Report>(())
        })
        .await?
    }

    async fn latest_sequence(&self) -> eyre::Result<u64> {
        Ok(self
            .reader
            .snapshot_page(
                None,
                std::num::NonZeroU32::MIN,
                zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await?
            .latest_sequence)
    }

    /// Events after `sequence`, ordered by transaction.
    async fn events_after(
        &self,
        sequence: u64,
    ) -> eyre::Result<Vec<(zinder_core::TransactionId, zinder_store::MempoolEvent)>> {
        let mut events: Vec<_> = self
            .reader
            .events_after(Some(sequence), std::num::NonZeroU32::MAX)
            .await?
            .into_iter()
            .map(|envelope| (envelope.event.transaction_id(), envelope.event))
            .collect();
        events.sort_by_key(|(transaction_id, _)| *transaction_id);
        Ok(events)
    }

    async fn live_transactions(&self) -> eyre::Result<Vec<zinder_core::TransactionId>> {
        let page = self
            .reader
            .snapshot_page(
                None,
                std::num::NonZeroU32::MAX,
                zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await?;
        Ok(page
            .entries
            .iter()
            .map(zinder_core::MempoolEntry::transaction_id)
            .collect())
    }

    async fn finish(self) -> eyre::Result<()> {
        self.cancel.cancel();
        self.worker.await??;
        self.writer.release_lease().await?;
        drop(self.reader);
        drop_fixture_schema(&self.pool).await
    }
}

/// Builds a parseable version 4 transaction whose identifier `nonce` selects.
fn synthetic_mempool_source_entry(nonce: u32) -> eyre::Result<zinder_source::MempoolSourceEntry> {
    use zebra_chain::{serialization::ZcashDeserializeInto as _, transaction::Transaction};

    let mut raw_bytes = Vec::with_capacity(27);
    raw_bytes.extend_from_slice(&0x8000_0004_u32.to_le_bytes());
    raw_bytes.extend_from_slice(&0x892F_2085_u32.to_le_bytes());
    raw_bytes.extend_from_slice(&[0, 0]);
    raw_bytes.extend_from_slice(&nonce.to_le_bytes());
    raw_bytes.extend_from_slice(&0_u32.to_le_bytes());
    raw_bytes.extend_from_slice(&0_i64.to_le_bytes());
    raw_bytes.extend_from_slice(&[0, 0, 0]);
    let transaction: Transaction = raw_bytes.as_slice().zcash_deserialize_into()?;
    Ok(zinder_source::MempoolSourceEntry {
        transaction_id: zinder_core::TransactionId::from_bytes(transaction.hash().0),
        auth_digest: None,
        raw_transaction_bytes: zinder_core::RawTransactionBytes::new(raw_bytes),
        observed_at_unix_millis: zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
    })
}

struct PostgresIngestFixture {
    command_config: super::IngestCommandConfig,
    nodes: zinder_source::NodeSet<super::IngestNodeEndpoint>,
    cancel: CancellationToken,
    _temporary: tempfile::TempDir,
    _server: zinder_testkit::JsonRpcTestServer,
}

impl PostgresIngestFixture {
    async fn run(
        &self,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
    ) -> eyre::Result<()> {
        use crate::writer::postgres_writer::{PostgresRunParams, run_postgres_ingest};

        let writer_config =
            super::canonical_writer_config(&self.command_config, Arc::clone(&activations));
        let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        let (outcome, monitor) = Box::pin(run_postgres_ingest(PostgresRunParams {
            command_config: &self.command_config,
            nodes: &self.nodes,
            activations,
            writer_config,
            readiness: &readiness,
            cancel: &self.cancel,
            endpoint_monitor: None,
        }))
        .await;
        outcome?;
        assert!(monitor.is_none());
        Ok(())
    }
}

fn postgres_ingest_test_context(target: Option<u32>) -> eyre::Result<PostgresIngestFixture> {
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let cancel = CancellationToken::new();
    let rpc_cancel = cancel.clone();
    let server =
        JsonRpcTestServer::start([method("getbestblockheightandhash").reply_with(move |_| {
            if target.is_none() {
                rpc_cancel.cancel();
            }
            RpcReply::result(serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}))
        })])?;
    let label = if target.is_some() {
        "target"
    } else {
        "shutdown"
    };
    postgres_ingest_fixture(target, label, cancel, server)
}

fn postgres_ingest_fixture(
    target: Option<u32>,
    label: &str,
    cancel: CancellationToken,
    server: zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<PostgresIngestFixture> {
    let temporary = tempfile::tempdir()?;
    let schema = format!("zpg_ingest_{}_{label}", std::process::id());
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let env = [
        ("ZINDER_DEPLOYMENT__PROFILE", "light-wallet".to_owned()),
        ("ZINDER_NETWORK__NAME", "zcash-regtest".to_owned()),
        ("ZINDER_NODE__JSON_RPC_ADDR", server.url()),
        ("ZINDER_STORAGE__ENGINE", "postgres".to_owned()),
        ("ZINDER_STORAGE__POSTGRES__WRITE_URL", url),
        ("ZINDER_STORAGE__POSTGRES__SCHEMA", schema),
        ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable".to_owned()),
        ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs".to_owned()),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__PATH",
            temporary.path().display().to_string(),
        ),
    ]
    .map(|(key, setting)| (key.to_owned(), setting));
    let config = super::config::load_ingest_config_with_env(
        None,
        super::IngestConfigOverrides {
            target_height: target,
            ..Default::default()
        },
        env,
    )?;
    let endpoint = super::IngestNodeEndpoint::ZebraJsonRpc(ZebraJsonRpcSource::new(
        zinder_core::Network::ZcashRegtest,
        server.url(),
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?);
    let (nodes, _) = zinder_source::NodeSet::new(endpoint, []);
    Ok(PostgresIngestFixture {
        command_config: config,
        nodes,
        cancel,
        _temporary: temporary,
        _server: server,
    })
}

fn fixture_writer_config(
    fixture: &PostgresIngestFixture,
) -> eyre::Result<zinder_postgres::PostgresWriterConfig> {
    use crate::writer::postgres_writer::{
        build_postgres_pool_config, build_writable_segment_blob_store,
    };
    let config = &fixture.command_config;
    let pool = config
        .runtime_config
        .postgres_writer
        .as_ref()
        .ok_or_else(|| eyre::eyre!("missing fixture PostgreSQL settings"))?;
    let segments = config
        .runtime_config
        .segment_store
        .as_ref()
        .ok_or_else(|| eyre::eyre!("missing fixture segment store settings"))?;
    Ok(zinder_postgres::PostgresWriterConfig::new(
        build_postgres_pool_config(pool),
        build_writable_segment_blob_store(segments)?,
        "fixture",
    ))
}

async fn publish_postgres_ingest_test_baseline(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<()> {
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, CanonicalBlockFacts,
        CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion, ChainTipMetadata,
        CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlockArtifact,
        CompactChainMetadata, SerializedBytesDigest, UnixTimestampMillis,
        encode_canonical_block_replay,
    };
    use zinder_store::{CanonicalBuildBlock, CanonicalStoreBuildPlan, RawBlobRetention};

    let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
    let parent = activations.network().genesis_hash();
    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            tip.height, tip.hash, parent, [0; 32], [0; 32], 1, 0, [0; 32], 4, 0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let block = CanonicalBuildBlock {
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::V1,
            CanonicalBlockFactsDigestVersion::V1,
        ),
        facts,
        compact_block: CompactBlockArtifact::empty(
            tip,
            parent,
            1,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        ),
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            tip,
            1,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
    };
    let plan =
        CanonicalStoreBuildPlan::complete(activations, 0, tip, RawBlobRetention::None, reorg)?;
    let mut builder =
        zinder_postgres::PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32])
            .await?;
    builder.bulk_load_blocks(vec![block], Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(tip, UnixTimestampMillis::new(1), activations)
        .await?;
    writer.release_lease().await?;
    Ok(())
}
