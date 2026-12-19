//! A plugin that reads the Explorer through `zinder_client::ExplorerIndex`.
//!
//! The Explorer serves view and canonical reads beside a native query, and
//! stamps each response that names a chain epoch with the writer
//! attestation the query relays from ingest control and with the coverage
//! its canonical reader, or else the query, states. The plugin pins reads to
//! one epoch, follows cursors, and reads freshness and coverage as typed
//! values.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use eyre::{Result, eyre};
use parking_lot::RwLock;
use tokio::net::TcpListener;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use zinder_client::explorer_messages::{
    BlockDetailRequest, BlockProductionInTimeRangeRequest, BlockProductionSeriesRequest,
    DisplacedBlockHistoryRequest, block_detail_request,
};
use zinder_client::{
    BlockHeightRange, CapabilityDescriptor as _, ChainEpoch, ChainEpochId, ChainFreshnessState,
    CoverageError, DataClass, ExplorerIndex, ExplorerResponse, IndexerError, RemoteOpenOptions,
};
use zinder_core::{BlockHash, BlockHeight, BlockId, ChainFreshness, Network, UpstreamHeights};
use zinder_explorer_query::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_proto::capabilities::{
    EXPLORER_BLOCK_DETAIL_V1, EXPLORER_CHAIN_DISPLACED_BLOCK_HISTORY_V1,
};
use zinder_proto::wire::chain_freshness_message;
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
    WalletServingReadiness, spawn_wallet_ingest_control_readiness_probe,
};
use zinder_runtime::Readiness;
use zinder_testkit::{IngestControlFixture, WalletServingStoreFixture};

use super::{
    BLOCK1_TIME, BLOCK3_TIME, ServerHandle, setup_canonical_chain_fixture, spawn_explorer_server,
};

/// How often the query polls ingest control for the writer's attestation.
const INGEST_PROBE_INTERVAL: Duration = Duration::from_millis(20);

/// Longer than the Explorer reuses one read of the attestation.
const ATTESTATION_REUSE_ELAPSED: Duration = Duration::from_millis(600);

#[tokio::test]
async fn plugin_reads_explorer_data_with_typed_freshness_pins_and_pages() -> Result<()> {
    let mut fixture = setup_canonical_chain_fixture()?;
    let wallet_fixture = fixture
        .wallet_fixture
        .take()
        .ok_or_else(|| eyre!("missing wallet fixture"))?;
    let canonical_secondary = fixture
        .canonical_secondary
        .take()
        .ok_or_else(|| eyre!("missing canonical secondary"))?;
    let wallet = serve_attested_wallet(wallet_fixture).await?;
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_canonical_store(Arc::new(RwLock::new(canonical_secondary)))
    .with_materialized_view_store(fixture.mv_secondary.clone())
    .with_wallet_query_endpoint(format!("http://{}", wallet.server.addr));
    let (explorer_server, _client) = spawn_explorer_server(adapter).await?;
    let explorer = ExplorerIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{}", explorer_server.addr),
        network: Network::ZcashRegtest,
    })?;

    assert!(explorer.server_info().await?.has(EXPLORER_BLOCK_DETAIL_V1));

    // Before the writer attests, freshness reads as unknown.
    let unattested = explorer.block_transactions(block_at_height(2)).await?;
    assert_eq!(unattested.freshness().state, ChainFreshnessState::Unknown);

    let attestation = current_attestation();
    wallet.attest(&attestation).await?;
    tokio::time::sleep(ATTESTATION_REUSE_ELAPSED).await;

    let block = explorer.block_transactions(block_at_height(2)).await?;
    let chain_epoch = *block
        .chain_epoch()
        .ok_or_else(|| eyre!("block read named no chain epoch"))?;
    assert_attested(&block, &attestation);
    assert_covers_the_chain(&block)?;

    assert_snapshot_reads_answer_at_its_epoch(&explorer, chain_epoch, &attestation).await?;
    assert_unretained_epoch_is_refused(&explorer, chain_epoch).await?;
    explorer_server.shutdown().await?;

    assert_query_coverage_without_a_canonical_store(&fixture, &wallet, &attestation).await?;
    wallet.shutdown().await
}

/// An Explorer without a canonical store of its own relays the canonical
/// classes of the coverage the query states at the response's epoch.
///
/// The query's transparent address index stays out, because the Explorer's
/// address reads come from its own views.
async fn assert_query_coverage_without_a_canonical_store(
    fixture: &super::ChainFixtureBundle,
    wallet: &AttestedWallet,
    attestation: &ChainFreshness,
) -> Result<()> {
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_materialized_view_store(fixture.mv_secondary.clone())
    .with_wallet_query_endpoint(format!("http://{}", wallet.server.addr));
    let (explorer_server, _client) = spawn_explorer_server(adapter).await?;
    let explorer = ExplorerIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{}", explorer_server.addr),
        network: Network::ZcashRegtest,
    })?;

    let block = explorer.block_detail(block_at_height(2)).await?;
    assert_attested(&block, attestation);
    assert_covers_the_chain(&block)?;
    let tip = block
        .chain_epoch()
        .ok_or_else(|| eyre!("block read named no chain epoch"))?
        .visible_tip_height;
    let address_index = block.coverage().require(
        &[DataClass::TransparentAddressIndex],
        BlockHeightRange::inclusive(BlockHeight::new(1), tip),
    );
    assert!(matches!(
        address_index,
        Err(CoverageError::ClassNotServed {
            class: DataClass::TransparentAddressIndex,
            ..
        })
    ));
    explorer_server.shutdown().await
}

#[tokio::test]
async fn plugin_sees_unknown_freshness_and_unadvertised_reads_without_a_chain_index() -> Result<()>
{
    let mut fixture = setup_canonical_chain_fixture()?;
    let canonical_secondary = fixture
        .canonical_secondary
        .take()
        .ok_or_else(|| eyre!("missing canonical secondary"))?;
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_canonical_store(Arc::new(RwLock::new(canonical_secondary)));
    let (explorer_server, _client) = spawn_explorer_server(adapter).await?;
    let explorer = ExplorerIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{}", explorer_server.addr),
        network: Network::ZcashRegtest,
    })?;

    let info = explorer.server_info().await?;
    assert!(info.has(EXPLORER_CHAIN_DISPLACED_BLOCK_HISTORY_V1));
    assert!(!info.has(EXPLORER_BLOCK_DETAIL_V1));

    let unadvertised = explorer.block_detail(block_at_height(2)).await;
    assert!(
        matches!(unadvertised, Err(IndexerError::FailedPrecondition { .. })),
        "{unadvertised:?}"
    );

    let pages = explorer
        .displaced_block_history_pages(DisplacedBlockHistoryRequest {
            page_size: 1,
            cursor: Vec::new(),
        })
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, IndexerError>>()?;
    assert_eq!(pages.len(), 1);
    for page in &pages {
        assert!(page.chain_epoch().is_some());
        assert_eq!(page.freshness(), &ChainFreshness::unknown());
        assert_covers_the_chain(page)?;
        assert_eq!(page.message().entries.len(), 1);
    }

    explorer_server.shutdown().await
}

async fn assert_snapshot_reads_answer_at_its_epoch(
    explorer: &ExplorerIndex,
    chain_epoch: ChainEpoch,
    attestation: &ChainFreshness,
) -> Result<()> {
    let snapshot = explorer.snapshot_at(chain_epoch);
    let series = snapshot
        .block_production_series(BlockProductionSeriesRequest {
            start_height: 1,
            end_height: 5,
            at_epoch_id: None,
        })
        .await?;
    assert_eq!(series.chain_epoch(), Some(&chain_epoch));
    assert_attested(&series, attestation);
    assert_covers_the_chain(&series)?;

    let pages = snapshot
        .block_production_in_time_range_pages(BlockProductionInTimeRangeRequest {
            start_time_unix_seconds: BLOCK1_TIME,
            end_time_unix_seconds: BLOCK3_TIME + 100,
            max_entries: 2,
            from_cursor: Vec::new(),
            at_epoch_id: None,
        })
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, IndexerError>>()?;
    assert_eq!(pages.len(), 2);
    assert_eq!(
        pages
            .iter()
            .map(|page| page.message().points.len())
            .sum::<usize>(),
        3
    );
    for page in &pages {
        assert_eq!(page.chain_epoch(), Some(&chain_epoch));
        assert_attested(page, attestation);
    }

    // The handle pins later pages to the first page's epoch on its own.
    let unpinned_pages = explorer
        .block_production_in_time_range_pages(BlockProductionInTimeRangeRequest {
            start_time_unix_seconds: BLOCK1_TIME,
            end_time_unix_seconds: BLOCK3_TIME + 100,
            max_entries: 2,
            from_cursor: Vec::new(),
            at_epoch_id: None,
        })
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, IndexerError>>()?;
    assert_eq!(unpinned_pages.len(), 2);
    assert!(
        unpinned_pages
            .iter()
            .all(|page| page.chain_epoch() == Some(&chain_epoch))
    );
    Ok(())
}

async fn assert_unretained_epoch_is_refused(
    explorer: &ExplorerIndex,
    chain_epoch: ChainEpoch,
) -> Result<()> {
    let mut unretained = chain_epoch;
    unretained.id = ChainEpochId::new(chain_epoch.id.value() + 1_000);
    let refused = explorer
        .snapshot_at(unretained)
        .block_detail(block_at_height(2))
        .await;
    assert!(
        matches!(refused, Err(IndexerError::ChainEpochPinUnavailable)),
        "{refused:?}"
    );
    Ok(())
}

fn assert_attested<M>(response: &ExplorerResponse<M>, attestation: &ChainFreshness) {
    let freshness = response.freshness();
    assert_eq!(freshness.state, ChainFreshnessState::Current);
    // The wire carries the observation time in whole milliseconds.
    let millis = |at: Option<SystemTime>| {
        at.and_then(|at| at.duration_since(UNIX_EPOCH).ok())
            .map(|since| since.as_millis())
    };
    assert_eq!(
        millis(freshness.observed_at),
        millis(attestation.observed_at)
    );
    assert_eq!(freshness.confirmed_block, attestation.confirmed_block);
    assert_eq!(freshness.upstream, attestation.upstream);
    assert!(freshness.age.is_some());
}

/// Checks that the Explorer's canonical reader stated coverage of every
/// height through the response's tip, as a store built from genesis holds.
fn assert_covers_the_chain<M>(response: &ExplorerResponse<M>) -> Result<()> {
    let tip = response
        .chain_epoch()
        .ok_or_else(|| eyre!("response names no chain epoch"))?
        .visible_tip_height;
    response.coverage().require(
        &[
            DataClass::BlockHeaders,
            DataClass::CompactBlocks,
            DataClass::TreeStates,
        ],
        BlockHeightRange::inclusive(BlockHeight::new(1), tip),
    )?;
    Ok(())
}

fn block_at_height(height: u32) -> BlockDetailRequest {
    BlockDetailRequest {
        selector: Some(block_detail_request::Selector::BlockHeight(height)),
        at_epoch_id: None,
    }
}

fn current_attestation() -> ChainFreshness {
    ChainFreshness::observed(
        ChainFreshnessState::Current,
        SystemTime::now(),
        Duration::ZERO,
        Some(BlockId::new(
            BlockHeight::new(3),
            BlockHash::from_bytes([0x33; 32]),
        )),
        UpstreamHeights {
            committed_height: Some(BlockHeight::new(3)),
            estimated_height: Some(BlockHeight::new(3)),
        },
    )
}

/// A native query whose ingest control relays a settable writer attestation.
struct AttestedWallet {
    server: ServerHandle,
    ingest: IngestControlFixture,
    admitted: AdmittedIngestControl,
    probe: CancellationToken,
    _wallet_fixture: WalletServingStoreFixture,
}

impl AttestedWallet {
    /// Publishes `attestation` and waits until the query relays it.
    async fn attest(&self, attestation: &ChainFreshness) -> Result<()> {
        self.ingest
            .set_freshness(Some(chain_freshness_message(attestation)));
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.admitted.writer_freshness().state != attestation.state {
                tokio::time::sleep(INGEST_PROBE_INTERVAL).await;
            }
        })
        .await
        .map_err(|_| eyre!("the query never relayed the writer attestation"))
    }

    async fn shutdown(self) -> Result<()> {
        self.probe.cancel();
        self.server.shutdown().await?;
        self.ingest.shutdown().await
    }
}

async fn serve_attested_wallet(
    mut wallet_fixture: WalletServingStoreFixture,
) -> Result<AttestedWallet> {
    let (canonical, wallet) = wallet_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let ingest = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted =
        AdmittedIngestControl::connect(ingest.endpoint(), None, Network::ZcashRegtest).await?;
    let probe = CancellationToken::new();
    drop(spawn_wallet_ingest_control_readiness_probe(
        admitted.clone(),
        WalletServingReadiness::new(Readiness::default()),
        INGEST_PROBE_INTERVAL,
        probe.clone(),
    ));
    let query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted.clone(),
    );
    let servers =
        NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()).into_servers();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let shutdown = cancel.clone();
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(servers.chain)
            .add_service(servers.wallet)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.cancelled_owned(),
            )
            .await
    });
    Ok(AttestedWallet {
        server: ServerHandle { addr, cancel, task },
        ingest,
        admitted,
        probe,
        _wallet_fixture: wallet_fixture,
    })
}
