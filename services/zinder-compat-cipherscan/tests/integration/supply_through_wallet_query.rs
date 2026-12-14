//! `/api/supply` reads the value pools the writer's node reports through
//! `zinder-explorer` and `zinder-query`, which forwards `ChainValuePoolsAtTip`
//! to ingest control.

use std::{net::SocketAddr, sync::Arc};

use eyre::{Result, eyre};
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::Router},
};
use tower::ServiceExt as _;
use zinder_compat_cipherscan::{CipherscanMarketPriceEndpoints, CipherscanRestAdapter};
use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_proto::{
    capabilities::{
        CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1, EXPLORER_VALUE_POOL_SUMMARY_V1,
        INGEST_CONTROL_CHAIN_VALUE_POOLS_AT_TIP_V1,
    },
    v1::{
        chain,
        explorer::{self, explorer_query_client::ExplorerQueryClient},
        ingest::{
            MempoolTransactionRequest, ReportWalletProjectionFenceRequest,
            ReportWalletProjectionFenceResponse, ServerInfoRequest, ServerInfoResponse,
            WalletProjectionFencesRequest, WriterStatusRequest, WriterStatusResponse,
            ingest_control_server::{IngestControl, IngestControlServer},
        },
    },
};
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_runtime::{AuthenticatedChannel, connect_zinder_grpc};
use zinder_testkit::{
    ChainFixture, IngestControlFixtureService, WalletServingStoreFixture,
    sample_regtest_upgrade_activations,
};

const NETWORK: Network = Network::ZcashRegtest;

/// Pools the node reports at its tip, in zatoshis.
const NODE_VALUE_POOLS: [(&str, i64); 6] = [
    ("transparent", 4_000_000_000),
    ("sprout", 0),
    ("sapling", 1_250_000_000),
    ("orchard", 750_000_000),
    ("ironwood", 0),
    ("lockbox", 125_000_000),
];

/// Ingest control for a writer whose node reports value pools: the testkit
/// identity, plus `ChainValuePoolsAtTip` answering [`NODE_VALUE_POOLS`].
#[derive(Clone)]
struct ValuePoolIngestControl {
    identity: IngestControlFixtureService,
}

#[tonic::async_trait]
impl IngestControl for ValuePoolIngestControl {
    type VisibleChainEventsStream =
        <IngestControlFixtureService as IngestControl>::VisibleChainEventsStream;
    type MempoolEventsStream = <IngestControlFixtureService as IngestControl>::MempoolEventsStream;
    type WalletProjectionFencesStream =
        <IngestControlFixtureService as IngestControl>::WalletProjectionFencesStream;

    async fn server_info(
        &self,
        request: Request<ServerInfoRequest>,
    ) -> Result<Response<ServerInfoResponse>, Status> {
        let mut response = self.identity.server_info(request).await?;
        if let Some(server_info) = response.get_mut().server_info.as_mut() {
            server_info
                .capabilities
                .push(INGEST_CONTROL_CHAIN_VALUE_POOLS_AT_TIP_V1.to_owned());
        }
        Ok(response)
    }

    async fn writer_status(
        &self,
        request: Request<WriterStatusRequest>,
    ) -> Result<Response<WriterStatusResponse>, Status> {
        self.identity.writer_status(request).await
    }

    async fn visible_chain_events(
        &self,
        request: Request<chain::EventStreamStart>,
    ) -> Result<Response<Self::VisibleChainEventsStream>, Status> {
        self.identity.visible_chain_events(request).await
    }

    async fn mempool_snapshot(
        &self,
        request: Request<chain::MempoolSnapshotRequest>,
    ) -> Result<Response<chain::MempoolSnapshotResponse>, Status> {
        self.identity.mempool_snapshot(request).await
    }

    async fn mempool_transaction(
        &self,
        request: Request<MempoolTransactionRequest>,
    ) -> Result<Response<chain::TransactionStatusResponse>, Status> {
        self.identity.mempool_transaction(request).await
    }

    async fn mempool_events(
        &self,
        request: Request<chain::MempoolEventsRequest>,
    ) -> Result<Response<Self::MempoolEventsStream>, Status> {
        self.identity.mempool_events(request).await
    }

    async fn report_wallet_projection_fence(
        &self,
        request: Request<ReportWalletProjectionFenceRequest>,
    ) -> Result<Response<ReportWalletProjectionFenceResponse>, Status> {
        self.identity.report_wallet_projection_fence(request).await
    }

    async fn wallet_projection_fences(
        &self,
        request: Request<WalletProjectionFencesRequest>,
    ) -> Result<Response<Self::WalletProjectionFencesStream>, Status> {
        self.identity.wallet_projection_fences(request).await
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: Request<chain::ChainValuePoolsAtTipRequest>,
    ) -> Result<Response<chain::ChainValuePoolsAtTipResponse>, Status> {
        let chain_view = self
            .identity
            .writer_status(Request::new(WriterStatusRequest {}))
            .await?
            .into_inner()
            .chain_view;
        let source_tip = chain_view
            .as_ref()
            .and_then(|view| view.chain_epoch.as_ref())
            .and_then(|epoch| epoch.visible_tip.clone());
        Ok(Response::new(chain::ChainValuePoolsAtTipResponse {
            chain_view,
            pools: NODE_VALUE_POOLS
                .into_iter()
                .map(|(id, chain_value_zat)| chain::ChainValuePool {
                    id: id.to_owned(),
                    monitored: true,
                    chain_value_zat: Some(chain_value_zat),
                })
                .collect(),
            source_tip,
        }))
    }
}

/// The ingest-control, wallet, Explorer, and Cipherscan stack of one test.
struct SupplyStack {
    router: axum::Router,
    explorer: ExplorerQueryClient<AuthenticatedChannel>,
    cancel: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    _store: WalletServingStoreFixture,
}

impl SupplyStack {
    async fn start(node_reports_value_pools: bool) -> Result<Self> {
        let cancel = CancellationToken::new();
        let mut tasks = Vec::new();
        let identity = IngestControlFixtureService::new(NETWORK);
        let ingest_addr = if node_reports_value_pools {
            serve(
                Server::builder().add_service(IngestControlServer::new(ValuePoolIngestControl {
                    identity,
                })),
                &cancel,
                &mut tasks,
            )
            .await?
        } else {
            serve(
                Server::builder().add_service(IngestControlServer::new(identity)),
                &cancel,
                &mut tasks,
            )
            .await?
        };
        let ingest_control =
            AdmittedIngestControl::connect(&format!("http://{ingest_addr}"), None, NETWORK).await?;

        let mut store = WalletServingStoreFixture::from_chain(
            &ChainFixture::new(NETWORK).extend_blocks(1),
            &sample_regtest_upgrade_activations(),
        )?;
        let (canonical, wallet) = store.take_readers()?;
        let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?));
        let wallet_query = NativeIndexGrpcAdapter::new(
            WalletServingQuery::from_admitted_native_serving_pair(slot, ingest_control),
            WalletEndpointMetadata {
                network: encode_zinder_native_chain_name(NETWORK).to_owned(),
                ..WalletEndpointMetadata::default()
            },
        );
        let wallet_addr = serve(
            Server::builder().add_routes(wallet_query.into_routes()),
            &cancel,
            &mut tasks,
        )
        .await?;

        let explorer_adapter =
            ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings { network: NETWORK })
                .with_wallet_query_endpoint(format!("http://{wallet_addr}"));
        let explorer_addr = serve(
            Server::builder().add_service(explorer_adapter.into_server()),
            &cancel,
            &mut tasks,
        )
        .await?;
        let explorer_channel =
            connect_zinder_grpc(&format!("http://{explorer_addr}"), None).await?;
        let router = CipherscanRestAdapter::new(
            NETWORK,
            explorer_channel.clone(),
            connect_zinder_grpc(&format!("http://{wallet_addr}"), None).await?,
            CipherscanMarketPriceEndpoints::new(
                reqwest::Url::parse("http://127.0.0.1:9/current")?,
                "http://127.0.0.1:9/history/{date}".to_owned(),
            )?,
            cancel.clone(),
        )?
        .router();
        Ok(Self {
            router,
            explorer: ExplorerQueryClient::new(explorer_channel),
            cancel,
            tasks,
            _store: store,
        })
    }

    async fn explorer_advertises_value_pool_summary(&mut self) -> Result<bool> {
        let common = self
            .explorer
            .server_info(explorer::ServerInfoRequest {})
            .await?
            .into_inner()
            .info
            .and_then(|server_info| server_info.common)
            .ok_or_else(|| eyre!("Explorer ServerInfo omitted common metadata"))?;
        Ok(common
            .capabilities
            .iter()
            .any(|capability| capability == EXPLORER_VALUE_POOL_SUMMARY_V1))
    }

    async fn get(&self, uri: &str) -> Result<(axum::http::StatusCode, Value)> {
        let reply = self
            .router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())?,
            )
            .await?;
        let status = reply.status();
        let body = axum::body::to_bytes(reply.into_body(), usize::MAX).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }

    async fn stop(self) -> Result<()> {
        self.cancel.cancel();
        for task in self.tasks {
            task.await?;
        }
        Ok(())
    }
}

/// Serves `router` on a loopback port until `cancel` fires.
async fn serve(
    router: Router,
    cancel: &CancellationToken,
    tasks: &mut Vec<JoinHandle<()>>,
) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let shutdown = cancel.clone().cancelled_owned();
    tasks.push(tokio::spawn(async move {
        let _ = router
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
            .await;
    }));
    Ok(addr)
}

#[tokio::test(flavor = "multi_thread")]
async fn supply_reports_the_value_pools_the_writer_node_reports() -> Result<()> {
    let mut stack = SupplyStack::start(true).await?;

    assert!(stack.explorer_advertises_value_pool_summary().await?);
    let (status, body) = stack.get("/api/supply").await?;
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    let expected = NODE_VALUE_POOLS
        .into_iter()
        .map(|(id, chain_value_zat)| {
            json!({
                "id": id,
                "chainValueZat": chain_value_zat.to_string(),
                "monitored": true,
            })
        })
        .collect::<Vec<_>>();
    let observed = body
        .as_array()
        .ok_or_else(|| eyre!("/api/supply did not answer a list: {body}"))?
        .iter()
        .map(|pool| {
            json!({
                "id": pool["id"],
                "chainValueZat": pool["chainValueZat"],
                "monitored": pool["monitored"],
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(observed, expected);

    stack.stop().await
}

#[tokio::test(flavor = "multi_thread")]
async fn supply_reports_the_capability_refusal_when_the_writer_serves_no_value_pools() -> Result<()>
{
    let mut stack = SupplyStack::start(false).await?;

    assert!(!stack.explorer_advertises_value_pool_summary().await?);
    let (status, body) = stack.get("/api/supply").await?;
    assert_eq!(status, axum::http::StatusCode::BAD_GATEWAY, "{body}");
    assert_eq!(body["code"], "upstream_error", "{body}");
    let error = body["error"]
        .as_str()
        .ok_or_else(|| eyre!("/api/supply refusal omitted its error: {body}"))?;
    assert!(
        error.contains(CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1),
        "the refusal names the wallet capability: {body}"
    );

    stack.stop().await
}
