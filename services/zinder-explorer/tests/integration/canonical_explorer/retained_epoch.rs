//! Block reads at a retained chain epoch whose block at height 2 the views
//! have since replaced.
//!
//! The wallet reader first serves the baseline epoch (blocks 1 and `b2_old`)
//! and, after the reorg and append, the current epoch (blocks 1, `b2_new`,
//! and 3) while it retains the baseline epoch for pins. The views hold only
//! the current branch.

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::time::Duration;

use eyre::{Result, eyre};
use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange, Network};
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_proto::ZINDER_ERROR_DOMAIN;
use zinder_proto::v1::explorer::{
    BlockDetailRequest, BlockSummariesInRangeRequest, BlockSummary, block_detail_request,
    explorer_query_client::ExplorerQueryClient,
};
use zinder_proto::v1::ingest::{
    self, CanonicalWriterFence, CanonicalWriterStatusResponse,
    canonical_control_server::{CanonicalControl, CanonicalControlServer},
    ingest_control_server::IngestControlServer,
};
use zinder_proto::v1::ops::ErrorReason;
use zinder_runtime::{AuthenticatedChannel, Readiness, ReadinessState};
use zinder_store::{
    CanonicalEventHistoryRequest, CanonicalStoreRequirements, RawBlobRetention,
    RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    IngestControlFixture, IngestControlFixtureService, sample_regtest_upgrade_activations,
};
use zinder_wallet_query::{
    AdmittedIngestControl, EpochPinRetention, WalletServingPairConfig, WalletServingPairPublisher,
    WalletServingPairTeardownError, WalletServingReadiness,
};
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletBuildOutcome, build_wallet_from_canonical,
};

use super::{
    BaselineOutput, ServerHandle, apply_live_reorg_and_append, error_reason, freshness_epoch_id,
    open_explorer_secondaries, publish_baseline_store, serve_wallet_slot, spawn_explorer_server,
};

const B1_HASH: [u8; 32] = [0x11; 32];
const B2_OLD_HASH: [u8; 32] = [0x20; 32];
const B2_NEW_HASH: [u8; 32] = [0x22; 32];
const B3_HASH: [u8; 32] = [0x33; 32];

#[tokio::test]
async fn block_reads_at_a_retained_epoch_count_only_that_epochs_blocks() -> Result<()> {
    let mut epochs = TwoServingEpochs::start().await?;
    let current = epochs.current_epoch_id;
    let retained = epochs.retained_epoch_id;
    let client = &mut epochs.explorer_client;

    let (epoch, summary) = block_detail(client, height_selector(2), None).await?;
    assert_eq!(epoch, Some(current));
    assert_block(&summary, B2_NEW_HASH, true, 2);
    let (epoch, summaries) = block_summaries(client, Some(current)).await?;
    assert_eq!(epoch, Some(current));
    assert_blocks(
        &summaries,
        &[
            (B1_HASH, true, 3),
            (B2_NEW_HASH, true, 2),
            (B3_HASH, true, 1),
        ],
    );

    let (epoch, summary) = block_detail(client, hash_selector(B1_HASH), Some(retained)).await?;
    assert_eq!(epoch, Some(retained));
    assert_block(&summary, B1_HASH, true, 2);
    let (epoch, summary) = block_detail(client, height_selector(2), Some(retained)).await?;
    assert_eq!(epoch, Some(retained));
    assert_block(&summary, B2_NEW_HASH, false, 0);
    let (epoch, summary) = block_detail(client, height_selector(3), Some(retained)).await?;
    assert_eq!(epoch, Some(retained));
    assert_block(&summary, B3_HASH, false, 0);
    let (epoch, summaries) = block_summaries(client, Some(retained)).await?;
    assert_eq!(epoch, Some(retained));
    assert_blocks(
        &summaries,
        &[
            (B1_HASH, true, 2),
            (B2_NEW_HASH, false, 0),
            (B3_HASH, false, 0),
        ],
    );

    let replaced = block_detail(client, hash_selector(B2_OLD_HASH), Some(retained))
        .await
        .err()
        .ok_or_else(|| eyre!("BlockDetail served another block as the retained epoch's b2"))?;
    assert_eq!(replaced.code(), Code::FailedPrecondition, "{replaced}");
    assert_eq!(
        error_reason(&replaced),
        Some((
            ZINDER_ERROR_DOMAIN.to_owned(),
            ErrorReason::ExplorerPreconditionUnsatisfied
                .as_str_name()
                .to_owned(),
        )),
        "{replaced}"
    );

    epochs.shutdown().await
}

fn height_selector(height: u32) -> block_detail_request::Selector {
    block_detail_request::Selector::BlockHeight(height)
}

fn hash_selector(hash: [u8; 32]) -> block_detail_request::Selector {
    block_detail_request::Selector::BlockHash(encode_rpc_block_hash_hex(BlockHash::from_bytes(
        hash,
    )))
}

async fn block_detail(
    client: &mut ExplorerQueryClient<AuthenticatedChannel>,
    selector: block_detail_request::Selector,
    at_epoch_id: Option<u64>,
) -> std::result::Result<(Option<u64>, BlockSummary), Status> {
    let response = client
        .block_detail(BlockDetailRequest {
            selector: Some(selector),
            at_epoch_id,
        })
        .await?
        .into_inner();
    let summary = response
        .summary
        .ok_or_else(|| Status::internal("BlockDetailResponse.summary missing"))?;
    Ok((freshness_epoch_id(response.freshness.as_ref()), summary))
}

async fn block_summaries(
    client: &mut ExplorerQueryClient<AuthenticatedChannel>,
    at_epoch_id: Option<u64>,
) -> Result<(Option<u64>, Vec<BlockSummary>)> {
    let response = client
        .block_summaries_in_range(BlockSummariesInRangeRequest {
            start_height: 1,
            end_height: 3,
            at_epoch_id,
        })
        .await?
        .into_inner();
    Ok((
        freshness_epoch_id(response.freshness.as_ref()),
        response.summaries,
    ))
}

fn assert_block(summary: &BlockSummary, hash: [u8; 32], is_canonical: bool, confirmations: u32) {
    assert_eq!(
        (
            summary.block_hash.as_str(),
            summary.is_canonical,
            summary.confirmations,
        ),
        (
            encode_rpc_block_hash_hex(BlockHash::from_bytes(hash)).as_str(),
            is_canonical,
            confirmations,
        ),
        "block at height {}",
        summary.block_height
    );
}

fn assert_blocks(summaries: &[BlockSummary], expected: &[([u8; 32], bool, u32)]) {
    assert_eq!(summaries.len(), expected.len());
    for (summary, (hash, is_canonical, confirmations)) in summaries.iter().zip(expected) {
        assert_block(summary, *hash, *is_canonical, *confirmations);
    }
}

/// An Explorer over views on the current branch and a wallet reader that
/// serves the current epoch and retains the replaced baseline epoch.
struct TwoServingEpochs {
    retained_epoch_id: u64,
    current_epoch_id: u64,
    explorer_client: ExplorerQueryClient<AuthenticatedChannel>,
    explorer_server: ServerHandle,
    wallet_server: ServerHandle,
    writer_status_server: ServerHandle,
    publisher: JoinHandle<std::result::Result<(), WalletServingPairTeardownError>>,
    publisher_cancel: CancellationToken,
    serving_drained: CancellationToken,
    _ingest_control: IngestControlFixture,
    _stores: RetainedEpochStores,
}

struct RetainedEpochStores {
    _canonical_primary: RocksDbCanonicalStore,
    _wallet_primary: RocksDbWalletBuildOutcome,
    _mv_secondary: zinder_materialized_views::MaterializedViewStore,
    _canonical_secondary: zinder_store::RocksDbCanonicalSecondary,
    _directories: [TempDir; 3],
}

impl TwoServingEpochs {
    async fn start() -> Result<Self> {
        let activations = sample_regtest_upgrade_activations();
        let canonical_dir = TempDir::new()?;
        let canonical_path = canonical_dir.path().join("canonical");
        let secondary_dir = TempDir::new()?;
        let wallet_dir = TempDir::new()?;
        let (mut canonical_primary, mut baseline) =
            publish_baseline_store(&canonical_path, secondary_dir.path(), &activations)?;
        canonical_primary.admit_network_upgrade_schedule(&activations)?;
        let config = serving_pair_config(&canonical_primary, &canonical_path, wallet_dir.path());
        let mut wallet_primary = build_wallet_from_canonical(
            &canonical_primary,
            &config.wallet_primary_path,
            RocksDbWalletBuildOptions {
                supported_reorg_depth: canonical_primary.reorg_policy().reorg_window_blocks(),
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;

        let writer_status = Arc::new(Mutex::new(writer_status_for(&canonical_primary)));
        let writer_status_server = serve_writer_status(Arc::clone(&writer_status)).await?;
        let writer_endpoint = format!("http://{}", writer_status_server.addr);
        let admitted_control =
            AdmittedIngestControl::connect(&writer_endpoint, None, Network::ZcashRegtest).await?;
        let (publisher, slot) = WalletServingPairPublisher::bootstrap_with_admitted_ingest_control(
            config,
            WalletServingReadiness::new(Readiness::new(ReadinessState::starting())),
            &admitted_control,
        )
        .await?;
        let publisher_cancel = CancellationToken::new();
        let serving_drained = CancellationToken::new();
        let publisher = publisher.spawn(publisher_cancel.clone(), serving_drained.clone());
        let (wallet_server, ingest_control) = serve_wallet_slot(slot.clone()).await?;
        // A pair a request captured stays pinnable after its replacement.
        let retained_epoch_id = slot.capture().chain_epoch().id.value();

        let mut publications = slot.subscribe_publications();
        let reorg = apply_live_reorg_and_append(&mut baseline, canonical_primary, &activations)?;
        let canonical_primary = reorg.canonical_primary;
        project_wallet_over_reorg(&mut wallet_primary, &canonical_primary, &baseline)?;
        *writer_status.lock() = writer_status_for(&canonical_primary);
        let current_epoch_id = canonical_primary.event_fence().chain_epoch_id().value();
        tokio::time::timeout(Duration::from_secs(10), async {
            while slot.capture_ephemeral().chain_epoch().id.value() != current_epoch_id {
                publications.changed().await?;
            }
            Ok::<(), tokio::sync::watch::error::RecvError>(())
        })
        .await??;
        drop(slot);
        drop(baseline);

        let (canonical_secondary, mv_secondary) =
            open_explorer_secondaries(&canonical_path, secondary_dir.path())?;
        let explorer_adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: Network::ZcashRegtest,
        })
        .with_materialized_view_store(mv_secondary.clone())
        .with_wallet_query_endpoint(format!("http://{}", wallet_server.addr));
        let (explorer_server, explorer_client) = spawn_explorer_server(explorer_adapter).await?;
        Ok(Self {
            retained_epoch_id,
            current_epoch_id,
            explorer_client,
            explorer_server,
            wallet_server,
            writer_status_server,
            publisher,
            publisher_cancel,
            serving_drained,
            _ingest_control: ingest_control,
            _stores: RetainedEpochStores {
                _canonical_primary: canonical_primary,
                _wallet_primary: wallet_primary,
                _mv_secondary: mv_secondary,
                _canonical_secondary: canonical_secondary,
                _directories: [canonical_dir, secondary_dir, wallet_dir],
            },
        })
    }

    async fn shutdown(self) -> Result<()> {
        drop(self.explorer_client);
        self.explorer_server.shutdown().await?;
        self.wallet_server.shutdown().await?;
        self.publisher_cancel.cancel();
        self.serving_drained.cancel();
        self.publisher.await??;
        self.writer_status_server.shutdown().await
    }
}

fn serving_pair_config(
    canonical_primary: &RocksDbCanonicalStore,
    canonical_path: &std::path::Path,
    directory: &std::path::Path,
) -> WalletServingPairConfig {
    WalletServingPairConfig {
        canonical_primary_path: canonical_path.to_owned(),
        canonical_secondary_root: directory.join("canonical-secondaries"),
        wallet_primary_path: directory.join("wallet-primary"),
        wallet_secondary_root: directory.join("wallet-secondaries"),
        network: Network::ZcashRegtest,
        canonical_requirements: CanonicalStoreRequirements::for_blob_retention(
            RawBlobRetention::All,
        ),
        canonical_reorg_policy: canonical_primary.reorg_policy(),
        canonical_resource_budget: RocksDbResourceBudget::for_local_tests(),
        wallet_resource_budget: RocksDbResourceBudget::for_local_tests(),
        catchup_interval: Duration::from_millis(10),
        convergence_timeout: Duration::from_secs(5),
        convergence_attempts: std::num::NonZeroU8::MIN.saturating_add(3),
        replica_lag_threshold_chain_epochs: 4,
        serving_pair_staleness_ceiling: Duration::from_secs(30),
        epoch_pin_retention: EpochPinRetention::default(),
    }
}

/// Moves the wallet primary from the baseline epoch over the reorg of block 2
/// and the append of block 3 in one reconciliation.
fn project_wallet_over_reorg(
    wallet_primary: &mut RocksDbWalletBuildOutcome,
    canonical_primary: &RocksDbCanonicalStore,
    baseline: &BaselineOutput,
) -> Result<()> {
    let anchor = canonical_primary.append_anchor()?;
    let source = wallet_primary.report.canonical_source_identity();
    let cursor = source.source_position().event_cursor.as_bytes();
    let replay = baseline.tail_canonical.read();
    let events = replay.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(&cursor),
        NonZeroU32::MIN.saturating_add(7),
    ))?;
    let replaced = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(2));
    let replay_range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(3));
    let reconciled = wallet_primary.store.reconcile_canonical_event_sequence(
        source,
        &events,
        anchor.event_fence(),
        anchor.settled_tip(),
        Some(replaced),
        replay_range,
        NonZeroU64::MIN.saturating_add(1024 * 1024 - 1),
        replay.scan_canonical_replay_range(replay_range)?,
    );
    drop(replay);
    Ok(reconciled?)
}

fn writer_status_for(store: &RocksDbCanonicalStore) -> CanonicalWriterStatusResponse {
    let fence = store.event_fence();
    CanonicalWriterStatusResponse {
        network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
            .to_owned(),
        fence: Some(CanonicalWriterFence {
            chain_epoch_id: fence.chain_epoch_id().value(),
            event_sequence: fence.chain_event_sequence(),
            visible_tip_height: fence.visible_tip().height.value(),
            visible_tip_hash: fence.visible_tip().hash.as_bytes().to_vec(),
            visible_block_count: fence.sequence_digest().block_count(),
            canonical_sequence_digest: fence.sequence_digest().as_bytes().to_vec(),
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: store.network_upgrade_schedule().map(|schedule| {
            zinder_proto::wire::encode_canonical_network_upgrade_schedule(
                schedule.activations(),
                schedule.revision(),
            )
        }),
        ..CanonicalWriterStatusResponse::default()
    }
}

async fn serve_writer_status(
    status: Arc<Mutex<CanonicalWriterStatusResponse>>,
) -> Result<ServerHandle> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let shutdown = cancel.clone();
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(CanonicalControlServer::new(WriterStatus(status)))
            .add_service(IngestControlServer::new(IngestControlFixtureService::new(
                Network::ZcashRegtest,
            )))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.cancelled_owned(),
            )
            .await
    });
    Ok(ServerHandle { addr, cancel, task })
}

/// Canonical control that serves only the writer status the test sets.
struct WriterStatus(Arc<Mutex<CanonicalWriterStatusResponse>>);

const WRITER_STATUS_ONLY: &str = "fixture only serves writer status";

#[tonic::async_trait]
impl CanonicalControl for WriterStatus {
    async fn writer_status(
        &self,
        _: Request<ingest::CanonicalWriterStatusRequest>,
    ) -> std::result::Result<Response<CanonicalWriterStatusResponse>, Status> {
        Ok(Response::new(self.0.lock().clone()))
    }

    async fn event_page(
        &self,
        _: Request<ingest::CanonicalEventPageRequest>,
    ) -> std::result::Result<Response<ingest::CanonicalEventPageResponse>, Status> {
        Err(Status::unimplemented(WRITER_STATUS_ONLY))
    }

    async fn create_owner_checkpoint(
        &self,
        _: Request<ingest::CreateCanonicalOwnerCheckpointRequest>,
    ) -> std::result::Result<Response<ingest::CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented(WRITER_STATUS_ONLY))
    }

    async fn readmit_owner_checkpoint(
        &self,
        _: Request<ingest::ReadmitCanonicalOwnerCheckpointRequest>,
    ) -> std::result::Result<Response<ingest::CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented(WRITER_STATUS_ONLY))
    }

    async fn acquire_projection_build_lease(
        &self,
        _: Request<ingest::AcquireCanonicalProjectionBuildLeaseRequest>,
    ) -> std::result::Result<Response<ingest::CanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented(WRITER_STATUS_ONLY))
    }

    async fn renew_projection_build_lease(
        &self,
        _: Request<ingest::RenewCanonicalProjectionBuildLeaseRequest>,
    ) -> std::result::Result<Response<ingest::CanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented(WRITER_STATUS_ONLY))
    }

    async fn release_projection_build_lease(
        &self,
        _: Request<ingest::ReleaseCanonicalProjectionBuildLeaseRequest>,
    ) -> std::result::Result<Response<ingest::ReleaseCanonicalProjectionBuildLeaseResponse>, Status>
    {
        Err(Status::unimplemented(WRITER_STATUS_ONLY))
    }
}
