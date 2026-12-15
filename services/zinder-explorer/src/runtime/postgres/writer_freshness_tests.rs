use std::time::SystemTime;

use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use zinder_client::{
    ExplorerIndex, ExplorerResponse, RemoteOpenOptions,
    explorer_messages::{DisplacedBlockHistoryRequest, DisplacedBlockHistoryResponse},
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, ChainFreshness, ChainFreshnessState, DataClass,
    Network, UpstreamHeights,
};
use zinder_postgres::{PostgresCanonicalWriter, PostgresPoolConfig};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_testkit::postgres::drop_test_schema;

use super::test_store::one_block_store;
use super::*;
use crate::grpc::ExplorerServerInfoSettings;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_explorer_responses_carry_the_writers_attestation_and_coverage() -> eyre::Result<()>
{
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_explorer_writer_freshness_{}", std::process::id());
    let pool = PostgresPoolConfig::new(url.clone().into(), &schema);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);

    let outcome = read_before_and_after_publication(pool, blobs).await;
    let cleanup = drop_test_schema(&client, &schema).await;
    driver.abort();
    let (reads, tip) = outcome?;
    cleanup?;
    let PublicationReads {
        unpublished,
        published,
        expired,
    } = reads;

    assert_eq!(*unpublished.freshness(), ChainFreshness::unknown());
    let freshness = published.freshness();
    assert_eq!(freshness.state, ChainFreshnessState::Current);
    assert_eq!(freshness.confirmed_block, Some(tip));
    assert_eq!(freshness.upstream.committed_height, Some(tip.height));
    assert!(freshness.observed_at.is_some() && freshness.age.is_some());
    assert_eq!(published.chain_epoch(), unpublished.chain_epoch());
    // An attestation older than the bound confirms nothing.
    let expired_freshness = expired.freshness();
    assert_eq!(expired_freshness.state, ChainFreshnessState::Unknown);
    assert_eq!(expired_freshness.confirmed_block, None);
    assert!(expired_freshness.age >= Some(STALE_ATTESTATION_AGE));
    // The store's reader states coverage whether or not the writer attests.
    for response in [&unpublished, &published, &expired] {
        response.coverage().require(
            &[
                DataClass::BlockHeaders,
                DataClass::CompactBlocks,
                DataClass::TreeStates,
            ],
            BlockHeightRange::inclusive(BlockHeight::new(1), tip.height),
        )?;
    }
    Ok(())
}

type HistoryResponse = ExplorerResponse<DisplacedBlockHistoryResponse>;

/// Age of an attestation past the Explorer's 20-second bound.
const STALE_ATTESTATION_AGE: Duration = Duration::from_secs(21);

/// Displaced-block history read before the writer publishes an attestation,
/// after it publishes a current one, and after it publishes a stale one.
struct PublicationReads {
    unpublished: HistoryResponse,
    published: HistoryResponse,
    expired: HistoryResponse,
}

async fn read_before_and_after_publication(
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
) -> eyre::Result<(PublicationReads, BlockId)> {
    let (writer, network, tip) = one_block_store(pool.clone(), Arc::clone(&blobs)).await?;
    let (explorer, server) = serve_postgres_explorer_for(pool, blobs, network).await?;
    let history = || explorer.displaced_block_history(DisplacedBlockHistoryRequest::default());
    let read = async {
        let unpublished = history().await?;
        publish_current(&writer, tip, Duration::ZERO).await?;
        // A response reuses an attestation for up to 500 ms.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let published = history().await?;
        publish_current(&writer, tip, STALE_ATTESTATION_AGE).await?;
        tokio::time::sleep(Duration::from_millis(600)).await;
        let expired = history().await?;
        eyre::Ok(PublicationReads {
            unpublished,
            published,
            expired,
        })
    }
    .await;
    server.cancel();
    let reads = read?;
    writer.release_lease().await?;
    Ok((reads, tip))
}

/// Publishes a `Current` attestation of `tip` that the writer observed `age`
/// ago.
async fn publish_current(
    writer: &PostgresCanonicalWriter,
    tip: BlockId,
    age: Duration,
) -> eyre::Result<()> {
    let freshness = ChainFreshness::observed(
        ChainFreshnessState::Current,
        SystemTime::now(),
        age,
        Some(tip),
        UpstreamHeights {
            committed_height: Some(tip.height),
            estimated_height: Some(tip.height),
        },
    );
    let written = writer
        .writer_freshness_publisher()
        .publish(&freshness, age)
        .await?;
    eyre::ensure!(written, "the writer's lease refused the attestation");
    Ok(())
}

/// Serves the `PostgreSQL` Explorer's canonical reads over the store and
/// connects a client to it.
async fn serve_postgres_explorer_for(
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
    network: Network,
) -> eyre::Result<(ExplorerIndex, CancellationToken)> {
    let writer_freshness: PostgresWriterFreshnessSlot = Arc::new(ArcSwapOption::empty());
    let state = Arc::new(Mutex::new(PostgresSlotState {
        config: PostgresReaderConfig::new(pool, blobs, network),
        reader: None,
        writer_freshness: Arc::clone(&writer_freshness),
        last_epoch_key: None,
        last_active_lease_at: None,
        staleness_ceiling: Duration::from_secs(30),
    }));
    let slot: SharedCanonicalReaderSlot = Arc::new(ArcSwapOption::empty());
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness, &[ReadinessInput::CanonicalCatchup]);
    refresh_slot_once(&slot, &state, &composed).await?;
    eyre::ensure!(
        slot.load().is_some(),
        "the explorer did not admit the store"
    );

    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings { network })
        .with_canonical_source(ExplorerCanonicalSource::from_reader_slot(slot, None))
        .with_postgres_writer_freshness(writer_freshness);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let stopping = CancellationToken::new();
    let shutdown = stopping.clone();
    tokio::spawn(async move {
        Server::builder()
            .add_service(adapter.into_server())
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.cancelled_owned(),
            )
            .await
    });
    let explorer = ExplorerIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network,
    })?;
    Ok((explorer, stopping))
}
