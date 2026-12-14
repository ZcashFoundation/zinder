//! A paired snapshot and chain-event resume cursor from one server answer.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicI32, AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, UnaryService},
    transport::Server,
};
use zinder_client::{
    BlockId, ChainEpochId, ChainEventStreamFamily, IndexerError, Network, RemoteChainIndex,
    RemoteOpenOptions, StoreLineageId,
};
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_proto::{
    capabilities::CHAIN_EVENTS_RESUME_POINT_V1, v1::chain, wire::chain_epoch_message,
};
use zinder_testkit::ChainFixture;

use super::WalletRevision;

const CURSOR: &[u8] = b"resume-after-the-snapshot";
const LINEAGE: [u8; 16] = [0x4c; 16];

/// Server that answers every `ChainEventsResumePoint` call with one scripted
/// response and records the family each call asked for.
#[derive(Clone)]
struct ScriptedResumePoint {
    capabilities: &'static [&'static str],
    response: chain::ChainEventsResumePointResponse,
    requested_family: Arc<AtomicI32>,
    calls: Arc<AtomicU64>,
}

impl ScriptedResumePoint {
    async fn serve(self) -> Result<RemoteChainIndex> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(
            Server::builder()
                .add_service(self)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Ok(RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint,
            network: Network::ZcashRegtest,
        })?)
    }
}

impl NamedService for ScriptedResumePoint {
    const NAME: &'static str = chain::chain_index_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for ScriptedResumePoint {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let server = self.clone();
        Box::pin(async move {
            Ok(match request.uri().path() {
                "/zinder.v1.chain.ChainIndex/ServerInfo" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(
                            WalletRevision::WithCapabilities(
                                zinder_proto::CONTRACT_REVISION,
                                server.capabilities,
                            ),
                            request,
                        )
                        .await
                }
                _ => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(server, request)
                        .await
                }
            })
        })
    }
}

impl UnaryService<chain::ChainEventsResumePointRequest> for ScriptedResumePoint {
    type Response = chain::ChainEventsResumePointResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<chain::ChainEventsResumePointRequest>) -> Self::Future {
        let server = self.clone();
        Box::pin(async move {
            server.calls.fetch_add(1, Ordering::SeqCst);
            server
                .requested_family
                .store(request.into_inner().family, Ordering::SeqCst);
            Ok(Response::new(server.response))
        })
    }
}

fn block_id_message(block: BlockId) -> chain::BlockId {
    chain::BlockId {
        height: block.height.value(),
        block_hash: encode_rpc_block_hash_hex(block.hash),
    }
}

/// A fixture epoch whose settled tip sits below its visible tip, and the
/// response that pairs it with `through_block`.
fn scripted(
    through: impl FnOnce(&zinder_client::ChainEpoch) -> BlockId,
    store_lineage_id: Vec<u8>,
) -> Result<(zinder_client::ChainEpoch, ScriptedResumePoint)> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(6);
    let mut epoch = chain
        .chain_epoch(ChainEpochId::new(7))
        .ok_or_eyre("empty fixture chain")?;
    let settled = chain
        .block_at(zinder_client::BlockHeight::new(4))
        .ok_or_eyre("fixture chain lacks height 4")?;
    epoch.settled_tip_height = settled.height;
    epoch.settled_tip_hash = settled.hash;
    let server = ScriptedResumePoint {
        capabilities: &[CHAIN_EVENTS_RESUME_POINT_V1],
        response: chain::ChainEventsResumePointResponse {
            chain_view: Some(chain::ChainView {
                chain_epoch: Some(chain_epoch_message(epoch)),
                ..Default::default()
            }),
            through_block: Some(block_id_message(through(&epoch))),
            resume_cursor: CURSOR.to_vec(),
            store_lineage_id,
        },
        requested_family: Arc::new(AtomicI32::new(0)),
        calls: Arc::new(AtomicU64::new(0)),
    };
    Ok((epoch, server))
}

fn settled_tip(epoch: &zinder_client::ChainEpoch) -> BlockId {
    BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash)
}

#[tokio::test]
async fn a_resume_point_pairs_the_snapshot_with_the_cursor_after_its_family_tip() -> Result<()> {
    let (epoch, server) = scripted(settled_tip, LINEAGE.to_vec())?;
    let requested_family = Arc::clone(&server.requested_family);
    let index = server.serve().await?;

    let point = index
        .chain_events_resume_point(ChainEventStreamFamily::Settled)
        .await?;

    assert_eq!(
        requested_family.load(Ordering::SeqCst),
        i32::from(chain::ChainEventStreamFamily::Settled)
    );
    assert_eq!(point.snapshot().chain_epoch(), epoch);
    assert_eq!(point.through_block(), settled_tip(&epoch));
    assert_eq!(point.resume_cursor().as_bytes(), CURSOR);
    assert_eq!(
        point.store_lineage_id(),
        StoreLineageId::from_bytes(LINEAGE)
    );
    Ok(())
}

#[tokio::test]
async fn a_resume_point_through_another_block_than_the_family_tip_is_malformed() -> Result<()> {
    // The server names the visible tip for a settled resume point.
    let (_epoch, server) = scripted(
        |epoch| BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
        LINEAGE.to_vec(),
    )?;
    let index = server.serve().await?;

    let refusal = index
        .chain_events_resume_point(ChainEventStreamFamily::Settled)
        .await
        .err()
        .ok_or_else(|| eyre!("a resume point past the settled tip was accepted"))?;

    assert!(
        matches!(
            refusal,
            IndexerError::MalformedResponse {
                field: "through_block",
                ..
            }
        ),
        "unexpected error: {refusal:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_resume_point_with_a_short_store_lineage_is_malformed() -> Result<()> {
    let (_epoch, server) = scripted(settled_tip, LINEAGE[..8].to_vec())?;
    let index = server.serve().await?;

    let refusal = index
        .chain_events_resume_point(ChainEventStreamFamily::Settled)
        .await
        .err()
        .ok_or_else(|| eyre!("a short store lineage was accepted"))?;

    assert!(
        matches!(
            refusal,
            IndexerError::MalformedResponse {
                field: "store_lineage_id",
                ..
            }
        ),
        "unexpected error: {refusal:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_without_the_capability_is_not_asked_for_a_resume_point() -> Result<()> {
    let (_epoch, mut server) = scripted(settled_tip, LINEAGE.to_vec())?;
    server.capabilities = &[];
    let calls = Arc::clone(&server.calls);
    let index = server.serve().await?;

    let refusal = index
        .chain_events_resume_point(ChainEventStreamFamily::Settled)
        .await
        .err()
        .ok_or_else(|| eyre!("a server without the capability served a resume point"))?;

    assert_eq!(calls.load(Ordering::SeqCst), 0, "{refusal:?}");
    Ok(())
}
