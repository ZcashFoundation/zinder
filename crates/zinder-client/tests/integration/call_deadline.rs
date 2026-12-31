//! Loopback tests of the per-call deadline on remote reads and stream openings.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use tokio::net::TcpListener;
use tokio_stream::{Stream, StreamExt as _, wrappers::TcpListenerStream};
use tonic::{
    Request, Response, Status,
    body::Body as TonicBody,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, ServerStreamingService, UnaryService},
    transport::Server,
};
use zinder_client::explorer_messages::{BlockDetailRequest, RecentTransactionsRequest};
use zinder_client::{
    BlockHeightRange, ChainEpochId, ChainIndex as _, ExplorerIndex, IndexerError, Network,
    RemoteChainIndex, RemoteClientOptions, RemoteOpenOptions, RetryPolicy,
};
use zinder_proto::{
    capabilities::{EXPLORER_BLOCK_DETAIL_V1, EXPLORER_TRANSACTION_RECENT_V1},
    v1::{chain, chain::compact_blocks_in_range_chunk::Body as RangeChunk, explorer, ops},
    wire::{chain_epoch_message, compact_block_message},
};
use zinder_testkit::ChainFixture;

const CALL_DEADLINE: Duration = Duration::from_millis(200);

/// Longest a test waits for a call before treating it as hung.
const HANG_GUARD: Duration = Duration::from_secs(10);

/// Upper bound on four attempts at [`CALL_DEADLINE`] (800 ms), the three
/// jittered backoff waits between them (at most 100, 200, and 400 ms), and
/// 500 ms of scheduling slack.
const RETRIED_CALL_BOUND: Duration = Duration::from_secs(2);

fn open_options(endpoint: String) -> RemoteOpenOptions {
    RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    }
}

/// Runs `call` under [`HANG_GUARD`], so a call the deadline does not bound
/// fails the test instead of hanging it.
async fn bounded<T>(call: impl Future<Output = T>) -> eyre::Result<(T, Duration)> {
    let started = Instant::now();
    let output = tokio::time::timeout(HANG_GUARD, call)
        .await
        .map_err(|_| eyre::eyre!("call still pending after {HANG_GUARD:?}"))?;
    Ok((output, started.elapsed()))
}

fn assert_deadline_failure(
    outcome: Result<impl Sized, IndexerError>,
    elapsed: Duration,
    bound: Duration,
) -> eyre::Result<()> {
    let Err(error) = outcome else {
        return Err(eyre::eyre!("a stalled call returned a value"));
    };
    if !matches!(error, IndexerError::DeadlineExceeded { .. }) {
        return Err(eyre::eyre!("expected DeadlineExceeded, got {error:?}"));
    }
    assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    assert!(
        elapsed >= CALL_DEADLINE && elapsed < bound,
        "call returned after {elapsed:?}, outside {CALL_DEADLINE:?}..{bound:?}"
    );
    Ok(())
}

#[tokio::test]
async fn remote_chain_index_bounds_stalled_reads_and_stream_openings() -> eyre::Result<()> {
    let fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let epoch = fixture
        .chain_epoch(ChainEpochId::new(1))
        .ok_or_else(|| eyre::eyre!("missing fixture epoch"))?;
    let range = BlockHeightRange::inclusive(epoch.visible_tip_height, epoch.visible_tip_height);

    for (options, attempts_per_call, bound) in [
        (
            RemoteClientOptions::default().with_call_deadline(CALL_DEADLINE),
            1,
            CALL_DEADLINE * 3,
        ),
        (
            RemoteClientOptions::default()
                .with_call_deadline(CALL_DEADLINE)
                .with_read_retries(),
            4,
            RETRIED_CALL_BOUND,
        ),
    ] {
        let stalled = StalledEndpoint::default();
        let (endpoint, server) = stalled.spawn().await?;
        let index = RemoteChainIndex::connect_with_options(open_options(endpoint), options)?;

        let (outcome, elapsed) = bounded(index.visible_tip_block(Some(epoch.pin()))).await?;
        assert_deadline_failure(outcome, elapsed, bound)?;
        assert_eq!(stalled.stalled_calls(), attempts_per_call);

        // A pinned range is admitted only on an endpoint that advertises
        // visible-tip pins, so this reaches the stalled stream opening.
        let (outcome, elapsed) =
            bounded(index.compact_blocks_in_range(range, Some(epoch.pin()))).await?;
        assert_deadline_failure(outcome, elapsed, bound)?;
        assert_eq!(stalled.stalled_calls(), attempts_per_call * 2);
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn remote_chain_index_bounds_a_stalled_server_info_read() -> eyre::Result<()> {
    for (options, attempts, bound) in [
        (
            RemoteClientOptions::default().with_call_deadline(CALL_DEADLINE),
            1,
            CALL_DEADLINE * 3,
        ),
        (
            RemoteClientOptions::default()
                .with_call_deadline(CALL_DEADLINE)
                .with_read_retries(),
            4,
            RETRIED_CALL_BOUND,
        ),
    ] {
        let stalled = StalledEndpoint {
            stall_server_info: true,
            ..StalledEndpoint::default()
        };
        let (endpoint, server) = stalled.spawn().await?;
        let index = RemoteChainIndex::connect_with_options(open_options(endpoint), options)?;

        // An explicit `server_info` read skips admission, so its own
        // deadline is the only bound on it.
        let (outcome, elapsed) = bounded(index.server_info()).await?;
        assert_deadline_failure(outcome, elapsed, bound)?;
        assert_eq!(stalled.stalled_calls(), attempts);
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn explorer_index_bounds_stalled_reads_and_stream_openings() -> eyre::Result<()> {
    for (options, attempts_per_call, bound) in [
        (
            RemoteClientOptions::default().with_call_deadline(CALL_DEADLINE),
            1,
            CALL_DEADLINE * 3,
        ),
        (
            RemoteClientOptions::default()
                .with_call_deadline(CALL_DEADLINE)
                .with_read_retries(),
            4,
            RETRIED_CALL_BOUND,
        ),
    ] {
        let stalled = StalledEndpoint::default();
        let (endpoint, server) = stalled.spawn().await?;
        let explorer = ExplorerIndex::connect_with_options(open_options(endpoint), options)?;

        let (outcome, elapsed) =
            bounded(explorer.block_detail(BlockDetailRequest::default())).await?;
        assert_deadline_failure(outcome, elapsed, bound)?;
        assert_eq!(stalled.stalled_calls(), attempts_per_call);

        let (outcome, elapsed) =
            bounded(explorer.recent_transactions(RecentTransactionsRequest::default())).await?;
        assert_deadline_failure(outcome, elapsed, bound)?;
        assert_eq!(stalled.stalled_calls(), attempts_per_call * 2);
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn call_deadline_does_not_cut_an_open_stream() -> eyre::Result<()> {
    let fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let epoch = fixture
        .chain_epoch(ChainEpochId::new(1))
        .ok_or_else(|| eyre::eyre!("missing fixture epoch"))?;
    let block = fixture
        .compact_block_artifacts()
        .into_iter()
        .last()
        .ok_or_else(|| eyre::eyre!("missing fixture block"))?;
    let range = BlockHeightRange::inclusive(block.height(), block.height());
    let slow_range = SlowCompactRange {
        header: chain::ChainView {
            chain_epoch: Some(chain_epoch_message(epoch)),
            ..Default::default()
        },
        block: compact_block_message(&block),
        gap: CALL_DEADLINE * 3,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let index = RemoteChainIndex::connect_with_options(
        open_options(format!("http://{}", listener.local_addr()?)),
        RemoteClientOptions::default().with_call_deadline(CALL_DEADLINE),
    )?;
    let server = tokio::spawn(
        Server::builder()
            .add_service(slow_range)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );

    let (stream, _) = bounded(index.compact_blocks_in_range(range, Some(epoch.pin()))).await?;
    let mut stream = stream?;
    let (first, elapsed) = bounded(stream.next()).await?;
    assert!(
        matches!(first, Some(Ok(ref received)) if received.height() == block.height()),
        "unexpected first item: {first:?}"
    );
    assert!(
        elapsed >= CALL_DEADLINE * 2,
        "the block arrived after {elapsed:?}"
    );
    assert!(bounded(stream.next()).await?.0.is_none());
    server.abort();
    Ok(())
}

/// An endpoint that answers `ServerInfo` on `ChainIndex` and
/// `ExplorerQuery`, advertising pinned chain reads and the explorer reads the
/// tests call, and accepts every other call without ever answering it.
#[derive(Clone, Default)]
struct StalledEndpoint {
    stalled: Arc<AtomicUsize>,
    /// Also accept `ChainIndex/ServerInfo` without ever answering it.
    stall_server_info: bool,
}

type ServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

impl StalledEndpoint {
    async fn spawn(&self) -> eyre::Result<(String, ServerTask)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(
            Server::builder()
                .add_service(StalledChainIndex(self.clone()))
                .add_service(StalledExplorerQuery(self.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Ok((endpoint, server))
    }

    fn stalled_calls(&self) -> usize {
        self.stalled.load(Ordering::Relaxed)
    }

    fn stall(&self) -> BoxFuture<http::Response<TonicBody>, Infallible> {
        self.stalled.fetch_add(1, Ordering::Relaxed);
        Box::pin(std::future::pending())
    }
}

#[derive(Clone)]
struct StalledChainIndex(StalledEndpoint);

impl NamedService for StalledChainIndex {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

impl Service<http::Request<TonicBody>> for StalledChainIndex {
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<TonicBody>) -> Self::Future {
        if !self.0.stall_server_info
            && request.uri().path() == "/zinder.v1.chain.ChainIndex/ServerInfo"
        {
            return chain_server_info(request);
        }
        self.0.stall()
    }
}

#[derive(Clone)]
struct StalledExplorerQuery(StalledEndpoint);

impl NamedService for StalledExplorerQuery {
    const NAME: &'static str = "zinder.v1.explorer.ExplorerQuery";
}

impl Service<http::Request<TonicBody>> for StalledExplorerQuery {
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<TonicBody>) -> Self::Future {
        struct ServerInfoMethod;

        impl UnaryService<explorer::ServerInfoRequest> for ServerInfoMethod {
            type Response = explorer::ServerInfoResponse;
            type Future = BoxFuture<Response<Self::Response>, Status>;

            fn call(&mut self, _request: Request<explorer::ServerInfoRequest>) -> Self::Future {
                Box::pin(async move {
                    Ok(Response::new(explorer::ServerInfoResponse {
                        info: Some(explorer::ExplorerServerInfo {
                            common: Some(ops::ServerInfo {
                                network: zinder_core::wire::encode_zinder_native_chain_name(
                                    Network::ZcashRegtest,
                                )
                                .to_owned(),
                                contract_revision: zinder_proto::CONTRACT_REVISION,
                                capabilities: vec![
                                    EXPLORER_BLOCK_DETAIL_V1.to_owned(),
                                    EXPLORER_TRANSACTION_RECENT_V1.to_owned(),
                                ],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }))
                })
            }
        }

        if request.uri().path() == "/zinder.v1.explorer.ExplorerQuery/ServerInfo" {
            return Box::pin(async move {
                Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(ServerInfoMethod, request)
                    .await)
            });
        }
        self.0.stall()
    }
}

fn chain_server_info(
    request: http::Request<TonicBody>,
) -> BoxFuture<http::Response<TonicBody>, Infallible> {
    struct ServerInfoMethod;

    impl UnaryService<chain::ServerInfoRequest> for ServerInfoMethod {
        type Response = chain::ServerInfoResponse;
        type Future = BoxFuture<Response<Self::Response>, Status>;

        fn call(&mut self, _request: Request<chain::ServerInfoRequest>) -> Self::Future {
            Box::pin(async move { Ok(Response::new(super::visible_tip_pin_server_info())) })
        }
    }

    Box::pin(async move {
        Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
            .unary(ServerInfoMethod, request)
            .await)
    })
}

/// A healthy `CompactBlocksInRange` that opens at once and sends its one
/// block after `gap`, longer than the call deadline.
#[derive(Clone)]
struct SlowCompactRange {
    header: chain::ChainView,
    block: chain::CompactBlock,
    gap: Duration,
}

impl NamedService for SlowCompactRange {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

impl Service<http::Request<TonicBody>> for SlowCompactRange {
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<TonicBody>) -> Self::Future {
        if request.uri().path() == "/zinder.v1.chain.ChainIndex/ServerInfo" {
            return chain_server_info(request);
        }
        let range_rpc = self.clone();
        Box::pin(async move {
            Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                .server_streaming(range_rpc, request)
                .await)
        })
    }
}

impl ServerStreamingService<chain::CompactBlocksInRangeRequest> for SlowCompactRange {
    type Response = chain::CompactBlocksInRangeChunk;
    type ResponseStream = Pin<Box<dyn Stream<Item = Result<Self::Response, Status>> + Send>>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;

    fn call(&mut self, _request: Request<chain::CompactBlocksInRangeRequest>) -> Self::Future {
        let Self { header, block, gap } = self.clone();
        Box::pin(async move {
            let header = tokio_stream::once(Ok(chain::CompactBlocksInRangeChunk {
                body: Some(RangeChunk::Header(header)),
            }));
            let block = futures_util::stream::once(async move {
                tokio::time::sleep(gap).await;
                Ok(chain::CompactBlocksInRangeChunk {
                    body: Some(RangeChunk::Item(block)),
                })
            });
            Ok(Response::new(
                Box::pin(header.chain(block)) as Self::ResponseStream
            ))
        })
    }
}

#[test]
fn a_zero_call_deadline_fails_when_the_handle_is_built() {
    let options = || RemoteClientOptions::default().with_call_deadline(Duration::ZERO);
    let endpoint = || open_options("http://127.0.0.1:1".to_owned());
    assert!(matches!(
        RemoteChainIndex::connect_with_options(endpoint(), options()),
        Err(IndexerError::InvalidRequest { .. })
    ));
    assert!(matches!(
        ExplorerIndex::connect_with_options(endpoint(), options()),
        Err(IndexerError::InvalidRequest { .. })
    ));
}
