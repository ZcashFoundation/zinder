//! The DATA frames a range of small rows travels in, with and without the
//! release gate.
//!
//! tonic's encoder sends what its source has ready each time the source
//! returns pending, and `tokio_stream::iter` yields every 32 items. A short
//! range of small rows therefore starts with a frame of 32 messages, which
//! lets a wallet decode its first rows a round trip earlier behind a gateway
//! that keeps frames. The gate must keep that frame.

use eyre::ensure;
use futures_util::stream::{self as futures_stream, StreamExt as _, TryStreamExt as _};
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;

use super::*;
use crate::{
    ClientAddressSource, GrpcReceiveLimitLayer, GrpcReceiveLimits, GrpcSendStallLayer,
    public_grpc_server_with,
};

const ROWS: usize = 1000;
const ROW_BYTES: usize = 400;
const FIRST_BATCH: usize = 32;
/// Batch size whose framed length (19,584 bytes) exceeds the 16 KiB
/// whole-frame probe threshold, exercising split 1-byte departure probes.
const LARGE_BATCH: usize = 48;
const ROWS_PATH: &str = "/zinder.test.v1.Rows/Range";
/// Producer pauses in a paced range, one before each batch after the first.
const PAUSES: usize = 200;
/// h2's smallest DATA frame budget, the default for a small connection window.
const MINIMUM_DATA_FRAME_BUDGET: usize = 25_600;
/// h2 charges a buffered DATA frame shorter than this against the budget.
const SMALL_DATA_FRAME: usize = 256;

/// The DATA bytes of a paced range's batch, each row in its gRPC frame.
fn paced_batch_bytes(batch_rows: usize, row_bytes: usize) -> usize {
    batch_rows * (5 + prost::Message::encoded_len(&vec![0_u8; row_bytes]))
}

type RowStream = Pin<Box<dyn futures_util::Stream<Item = Result<Vec<u8>, Status>> + Send>>;

/// The rows of one range, produced the way the compatibility reader produces them.
#[derive(Clone)]
enum Rows {
    Yield,
    PauseAfterFirst(Arc<Notify>),
    /// `PAUSES + 1` batches of `batch_rows` rows of `row_bytes` bytes each.
    /// Before each batch after the first, the producer stays pending, as
    /// between store reads, until `release` grants a permit.
    Paced {
        batch_rows: usize,
        row_bytes: usize,
        release: Arc<Semaphore>,
    },
}

impl tonic::server::ServerStreamingService<()> for Rows {
    type Response = Vec<u8>;
    type ResponseStream = RowStream;
    type Future = std::future::Ready<Result<tonic::Response<RowStream>, Status>>;

    fn call(&mut self, _request: tonic::Request<()>) -> Self::Future {
        let row =
            |index: usize| Ok::<_, Status>(vec![u8::try_from(index % 251).unwrap_or(0); ROW_BYTES]);
        let rows: RowStream = match self.clone() {
            // Batches of 32 rows with a yield between them, which is ready
            // again as soon as the task runs, as a reader handing chunks
            // through a channel can be.
            Self::Yield => Box::pin(futures_util::StreamExt::flatten(
                futures_util::StreamExt::then(
                    futures_stream::iter((0..ROWS).step_by(FIRST_BATCH)),
                    move |start| async move {
                        tokio::task::yield_now().await;
                        tokio_stream::iter((start..ROWS.min(start + FIRST_BATCH)).map(row))
                    },
                ),
            )),
            Self::PauseAfterFirst(release) => Box::pin(futures_util::StreamExt::chain(
                tokio_stream::iter((0..FIRST_BATCH).map(row)),
                futures_stream::once(async move {
                    release.notified().await;
                    tokio_stream::iter((FIRST_BATCH..ROWS).map(row))
                })
                .flatten(),
            )),
            Self::Paced {
                batch_rows,
                row_bytes,
                release,
            } => Box::pin(
                futures_util::StreamExt::then(futures_stream::iter(0..=PAUSES), move |batch| {
                    let release = Arc::clone(&release);
                    async move {
                        if batch > 0 {
                            release
                                .acquire()
                                .await
                                .map_err(|_| Status::cancelled("the fixture stopped"))?
                                .forget();
                        }
                        Ok::<_, Status>(futures_stream::iter(
                            (0..batch_rows).map(move |_| Ok(vec![7; row_bytes])),
                        ))
                    }
                })
                .try_flatten(),
            ),
        };
        std::future::ready(Ok(tonic::Response::new(rows)))
    }
}

impl NamedService for Rows {
    const NAME: &'static str = "zinder.test.v1.Rows";
}

impl Service<http::Request<Body>> for Rows {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let rows = self.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(ProstCodec::<Vec<u8>, ()>::default());
            Ok(grpc.server_streaming(rows, request).await)
        })
    }
}

/// Serves `rows` through the public layers, on Zinder's loop with the gate
/// or on tonic's own server without it.
async fn serve_rows(rows: Rows, gated: bool) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let limits = GrpcReceiveLimits::default();
    if gated {
        tokio::spawn(
            public_grpc_server_with(limits, STALL, ClientAddressSource::Connection)
                .add_service(rows)
                .serve_with_incoming(listener),
        );
    } else {
        tokio::spawn(
            tonic::transport::Server::builder()
                .layer(GrpcReceiveLimitLayer::new(
                    limits,
                    ClientAddressSource::Connection,
                ))
                .layer(GrpcSendStallLayer::new(STALL))
                .add_service(rows)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
    }
    Ok(address)
}

/// Opens the range with a window that never limits it, and returns its body.
async fn open_range(address: SocketAddr) -> Result<hyper::body::Incoming> {
    let io = TokioIo::new(tokio::net::TcpStream::connect(address).await?);
    let (mut sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .initial_stream_window_size(16 * 1024 * 1024)
        .initial_connection_window_size(16 * 1024 * 1024)
        .handshake(io)
        .await?;
    tokio::spawn(connection);
    let request = http::Request::post(format!("http://{address}{ROWS_PATH}"))
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .body(Full::new(Bytes::from_static(&[0, 0, 0, 0, 0])))?;
    Ok(sender.send_request(request).await?.into_body())
}

/// The size of each DATA frame of `body`, in the order they arrived.
async fn data_frame_sizes(mut body: hyper::body::Incoming) -> Result<Vec<usize>> {
    let mut sizes = Vec::new();
    while let Some(frame) = within_wait_limit(body.frame()).await? {
        if let Ok(chunk) = frame?.into_data() {
            sizes.push(chunk.len());
        }
    }
    Ok(sizes)
}

#[tokio::test]
async fn a_short_small_row_range_keeps_its_data_frames() -> Result<()> {
    let ungated =
        data_frame_sizes(open_range(serve_rows(Rows::Yield, false).await?).await?).await?;
    let gated = data_frame_sizes(open_range(serve_rows(Rows::Yield, true).await?).await?).await?;

    let total = |sizes: &[usize]| sizes.iter().sum::<usize>();
    assert_eq!(total(&gated), total(&ungated), "the body's length changed");
    // Every frame stays as it was: the last frame (3,264 bytes) fits within
    // the whole-frame probe threshold, so the gate probes it intact without
    // splitting off its trailing byte.
    assert_eq!(
        gated, ungated,
        "frames with the gate {gated:?}, without it {ungated:?}"
    );
    Ok(())
}

#[tokio::test]
async fn the_first_batch_arrives_before_the_producer_emits_the_next() -> Result<()> {
    let ungated_release = Arc::new(Notify::new());
    let ungated =
        open_range(serve_rows(Rows::PauseAfterFirst(Arc::clone(&ungated_release)), false).await?)
            .await?;
    let release = Arc::new(Notify::new());
    let mut gated =
        open_range(serve_rows(Rows::PauseAfterFirst(Arc::clone(&release)), true).await?).await?;

    // Without the gate, the first frame carries the first batch.
    let mut ungated = ungated;
    let ungated_first = within_wait_limit(ungated.frame())
        .await?
        .ok_or_else(|| eyre!("the ungated range ended"))??
        .into_data()
        .map_err(|_| eyre!("the ungated range sent no data first"))?;
    ungated_release.notify_one();

    // With it, the same 13,056-byte batch arrives whole as a single
    // ProbeChunk frame while the producer still waits.
    let mut first_batch = Vec::new();
    while first_batch.iter().sum::<usize>() < ungated_first.len() {
        let frame = within_wait_limit(gated.frame())
            .await?
            .ok_or_else(|| eyre!("the gated range ended"))??;
        if let Ok(chunk) = frame.into_data() {
            first_batch.push(chunk.len());
        }
    }
    assert_eq!(
        first_batch,
        [ungated_first.len()],
        "the first batch was {first_batch:?}"
    );
    release.notify_one();
    let rest = data_frame_sizes(gated).await?;
    assert!(
        !rest.is_empty(),
        "the rows after the first batch never came"
    );
    Ok(())
}

/// Reads a paced range on an h2 client with the minimum DATA frame budget.
///
/// The client reads nothing until the whole range has arrived, so h2 keeps
/// every frame buffered and unread while the next ones arrive. Each pause ends
/// only once h2 has received the batch before it and anything the server sent
/// during the pause. Returns each DATA frame's size, or the error the client
/// closed its connection with.
async fn read_once_buffered(
    batch_rows: usize,
    row_bytes: usize,
) -> Result<std::result::Result<Vec<usize>, h2::Error>> {
    let batch_bytes = paced_batch_bytes(batch_rows, row_bytes);
    let release = Arc::new(Semaphore::new(0));
    let rows = Rows::Paced {
        batch_rows,
        row_bytes,
        release: Arc::clone(&release),
    };
    let address = serve_rows(rows, true).await?;
    // Windows larger than the range, so the server never waits for a read.
    let (mut sender, connection) = h2::client::Builder::new()
        .initial_window_size(4 * 1024 * 1024)
        .initial_connection_window_size(4 * 1024 * 1024)
        .data_frame_budget(MINIMUM_DATA_FRAME_BUDGET)
        .handshake::<_, Bytes>(tokio::net::TcpStream::connect(address).await?)
        .await?;
    let request = http::Request::post(format!("http://{address}{ROWS_PATH}"))
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .body(())?;
    let (response, mut outgoing) = sender.send_request(request, false)?;
    outgoing.send_data(Bytes::from_static(&[0, 0, 0, 0, 0]), true)?;

    let received = async {
        let mut body = within_wait_limit(response).await??.into_body();
        for batch in 1..=PAUSES + 1 {
            let arrived = batch * batch_bytes;
            within_wait_limit(async {
                while body.flow_control().used_capacity() < arrived {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await?;
            release.add_permits(1);
        }
        let mut sizes = Vec::new();
        while let Some(chunk) = within_wait_limit(body.data()).await? {
            sizes.push(chunk?.len());
        }
        let trailers = within_wait_limit(body.trailers()).await??;
        let status = trailers
            .as_ref()
            .and_then(|headers| headers.get("grpc-status"));
        ensure!(
            status.is_some_and(|status| status == "0"),
            "the range ended with grpc-status {status:?}"
        );
        Ok(sizes)
    };
    tokio::select! {
        biased;
        closed = connection => match closed {
            Err(error) => Ok(Err(error)),
            Ok(()) => bail!("the connection ended during the range"),
        },
        sizes = received => sizes.map(Ok),
    }
}

#[tokio::test]
async fn pause_probes_cannot_exhaust_an_unread_minimum_data_frame_budget() -> Result<()> {
    let sizes = read_once_buffered(FIRST_BATCH, ROW_BYTES)
        .await?
        .map_err(|closed| eyre!("the client closed its connection: {closed:?}"))?;

    let range_bytes = (PAUSES + 1) * paced_batch_bytes(FIRST_BATCH, ROW_BYTES);
    assert_eq!(sizes.iter().sum::<usize>(), range_bytes);
    // The 13,056-byte batch fits within the 16 KiB whole-frame probe limit, so
    // it emits no 1-byte probe frames.
    let probes = sizes.iter().filter(|&&size| size == 1).count();
    assert_eq!(probes, 0, "unexpected 1-byte pause probes in {sizes:?}");
    let mut charged = 0_usize;
    let mut most_charged = 0;
    for size in sizes {
        charged = if size < SMALL_DATA_FRAME {
            charged + (SMALL_DATA_FRAME - size)
        } else {
            charged.saturating_sub(size - SMALL_DATA_FRAME)
        };
        most_charged = most_charged.max(charged);
    }
    assert_eq!(most_charged, 0);
    Ok(())
}

#[tokio::test]
async fn large_batch_pause_probes_cannot_exhaust_an_unread_minimum_data_frame_budget() -> Result<()>
{
    let batch_bytes = paced_batch_bytes(LARGE_BATCH, ROW_BYTES);
    assert!(batch_bytes > 16 * 1024);
    let sizes = read_once_buffered(LARGE_BATCH, ROW_BYTES)
        .await?
        .map_err(|closed| eyre!("the client closed its connection: {closed:?}"))?;

    let range_bytes = (PAUSES + 1) * batch_bytes;
    assert_eq!(sizes.iter().sum::<usize>(), range_bytes);
    let probes = sizes.iter().filter(|&&size| size == 1).count();
    assert!(probes >= PAUSES, "only {probes} pause probes in {sizes:?}");
    // h2 charges an unread frame under 256 bytes the difference, and credits
    // the excess of a larger frame. Each probe follows the larger rest of its
    // batch, so at most one probe's charge is ever outstanding.
    let mut charged = 0_usize;
    let mut most_charged = 0;
    for size in sizes {
        charged = if size < SMALL_DATA_FRAME {
            charged + (SMALL_DATA_FRAME - size)
        } else {
            charged.saturating_sub(size - SMALL_DATA_FRAME)
        };
        most_charged = most_charged.max(charged);
    }
    assert_eq!(most_charged, SMALL_DATA_FRAME - 1);
    Ok(())
}

/// Shows that the client above enforces its budget: the same pauses after
/// batches too small to earn credit make the client close the connection.
#[tokio::test]
async fn unread_small_frames_exhaust_the_minimum_data_frame_budget() -> Result<()> {
    let Err(error) = read_once_buffered(1, 8).await? else {
        bail!("the client read every small frame without closing");
    };
    assert!(error.is_go_away() && error.is_library(), "{error:?}");
    assert_eq!(error.reason(), Some(h2::Reason::ENHANCE_YOUR_CALM));
    Ok(())
}
