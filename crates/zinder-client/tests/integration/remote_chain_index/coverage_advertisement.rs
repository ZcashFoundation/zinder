//! Coverage a snapshot accepts only from an endpoint that advertises it.
//!
//! The endpoint states well-formed compact-block coverage on every snapshot
//! read. A snapshot trusts that statement only when discovery lists
//! `chain.read.data_coverage_v1`, and still captures the epoch when it does
//! not.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result};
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
    BlockHeight, BlockHeightRange, ChainCoverage, ChainEpoch, ChainEpochId, ChainIndex as _,
    CoverageError, DataClass, Network, RemoteChainIndex, RemoteOpenOptions,
};
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_proto::{
    capabilities::CHAIN_READ_DATA_COVERAGE_V1,
    v1::chain,
    wire::{chain_coverage_message, chain_epoch_message},
};
use zinder_testkit::ChainFixture;

use super::WalletRevision;

const TIP: u32 = 2;

fn covered_range() -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(TIP))
}

#[derive(Clone, Copy)]
struct CoverageStatingEndpoint {
    capabilities: &'static [&'static str],
    chain_epoch: ChainEpoch,
}

impl CoverageStatingEndpoint {
    async fn spawn(
        capabilities: &'static [&'static str],
    ) -> Result<(RemoteChainIndex, ChainEpoch)> {
        let chain_epoch = ChainFixture::new(Network::ZcashRegtest)
            .extend_blocks(TIP)
            .chain_epoch(ChainEpochId::new(7))
            .ok_or_eyre("missing fixture epoch")?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(
            Server::builder()
                .add_service(Self {
                    capabilities,
                    chain_epoch,
                })
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let index = RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint,
            network: Network::ZcashRegtest,
        })?;
        Ok((index, chain_epoch))
    }
}

impl NamedService for CoverageStatingEndpoint {
    const NAME: &'static str = chain::chain_index_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for CoverageStatingEndpoint {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let endpoint = *self;
        Box::pin(async move {
            Ok(match request.uri().path() {
                "/zinder.v1.chain.ChainIndex/ServerInfo" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(
                            WalletRevision::WithCapabilities(
                                zinder_proto::CONTRACT_REVISION,
                                endpoint.capabilities,
                            ),
                            request,
                        )
                        .await
                }
                "/zinder.v1.chain.ChainIndex/VisibleTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(endpoint, request)
                        .await
                }
                _ => Status::unimplemented("not served by this endpoint").into_http(),
            })
        })
    }
}

impl UnaryService<chain::VisibleTipBlockRequest> for CoverageStatingEndpoint {
    type Response = chain::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<chain::VisibleTipBlockRequest>) -> Self::Future {
        let coverage = ChainCoverage::new(BlockHeight::new(1), None)
            .with_class(DataClass::CompactBlocks, BlockHeight::new(1));
        ready(Ok(Response::new(chain::VisibleTipBlockResponse {
            chain_view: Some(chain::ChainView {
                chain_epoch: Some(chain_epoch_message(self.chain_epoch)),
                coverage: Some(chain_coverage_message(&coverage)),
                ..Default::default()
            }),
            visible_tip_block: Some(chain::BlockId {
                height: self.chain_epoch.visible_tip_height.value(),
                block_hash: encode_rpc_block_hash_hex(self.chain_epoch.visible_tip_hash),
            }),
        })))
    }
}

#[tokio::test]
async fn a_snapshot_ignores_coverage_the_endpoint_does_not_advertise() -> Result<()> {
    let (index, chain_epoch) = CoverageStatingEndpoint::spawn(&[]).await?;

    let snapshot = index.snapshot().await?;
    assert_eq!(snapshot.chain_epoch(), chain_epoch);
    assert_eq!(
        snapshot
            .coverage()
            .require(&[DataClass::CompactBlocks], covered_range()),
        Err(CoverageError::Unknown)
    );
    Ok(())
}

#[tokio::test]
async fn a_snapshot_accepts_coverage_the_endpoint_advertises() -> Result<()> {
    let (index, chain_epoch) =
        CoverageStatingEndpoint::spawn(&[CHAIN_READ_DATA_COVERAGE_V1]).await?;

    let snapshot = index.snapshot().await?;
    assert_eq!(snapshot.chain_epoch(), chain_epoch);
    snapshot
        .coverage()
        .require(&[DataClass::CompactBlocks], covered_range())?;
    Ok(())
}
