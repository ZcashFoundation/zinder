//! A reader one block behind another waits briefly for the block a wallet
//! learned from the other reader.
//!
//! Each test builds two readers from the same chain: the leading reader
//! serves block 9 and the lagging reader serves block 8. A wallet takes the
//! tip from the leading reader and asks the lagging reader for it, as it does
//! when a load balancer routes each request on its own.

use std::{
    future::Future,
    net::SocketAddr,
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::common::admitted_mempool_surface;
use eyre::eyre;
use futures_util::future::join_all;
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use tokio::net::TcpListener;
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Code, Request, Status, codegen::Bytes};
use tonic_types::StatusExt as _;
use zinder_compat_lightwalletd::{
    CanonicalReaderSlot, DEFAULT_TIP_WAIT_MAX_BLOCKS, DEFAULT_TIP_WAIT_MAX_WAITERS,
    LightwalletdGrpcAdapter, NodeBackedLightWallet, TipWait,
};
use zinder_core::{
    BlockHeight, Network, TransactionId,
    wire::{encode_internal_transaction_id, encode_rpc_block_hash_hex},
};
use zinder_proto::compat::lightwalletd::{self, compact_tx_streamer_server::CompactTxStreamer};
use zinder_proto::wire::TransactionAbsence;
use zinder_query::{
    CanonicalReader as _, DEFAULT_TREE_STATE_REPLAY_WAIT,
    DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT, EpochPinRetention, ForwardedReadLimit,
    OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
    WalletServingPairUpdater, WalletServingQuery, WalletServingReadPair,
};
use zinder_runtime::ReadinessState;
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    IngestControlFixture, RpcReply, WalletServingStoreFixture, method,
    sample_regtest_upgrade_activations,
};

const LAGGING_TIP: u32 = 8;
const SERVED_TIP: u32 = 9;
/// When the lagging reader publishes the block its waiting requests named.
const PUBLISH_DELAY: Duration = Duration::from_millis(300);
/// The wait the publication tests allow, long enough that a request still
/// waiting at its end shows up as a failed bound.
const PUBLICATION_WAIT: Duration = Duration::from_secs(5);
/// Every request the publication wakes must answer before this.
const ANSWERED_WITHIN: Duration = Duration::from_secs(4);
/// The wait a reader that never advances runs out.
const EXPIRING_WAIT: Duration = Duration::from_secs(1);
const HASH_MISMATCH: &str = "requested block hash does not match indexed block";

/// One request a wallet sends for the tip it learned, or for the range
/// ending at it.
#[derive(Clone, Copy, Debug)]
enum Call {
    Block,
    BlockWithHash,
    BlockNullifiers,
    BlockNullifiersWithHash,
    Range,
    DescendingRange,
    RangeNullifiers,
    EncodedRange,
    EncodedRangeNullifiers,
    TreeState,
}

impl Call {
    const fn carries_hash(self) -> bool {
        matches!(self, Self::BlockWithHash | Self::BlockNullifiersWithHash)
    }
}

/// The encoded messages a call answered with, or its status code and message.
type Outcome = Result<Vec<Vec<u8>>, (Code, String)>;

/// One block generation of a reader: its canonical and wallet readers.
pub(super) struct Generation {
    canonical: Arc<RocksDbCanonicalReader>,
    wallet: Arc<RocksDbWalletReader>,
    _paths: WalletServingStoreFixture,
}

impl Generation {
    pub(super) fn admit(writer: &mut CanonicalWriterFixture) -> eyre::Result<Self> {
        let mut paths = writer.serving_store_fixture()?;
        let (mut canonical, wallet) = paths.take_readers()?;
        canonical.try_catch_up()?;
        Ok(Self {
            canonical: Arc::new(RocksDbCanonicalReader::new(canonical)?),
            wallet: Arc::new(RocksDbWalletReader::new(wallet)),
            _paths: paths,
        })
    }

    pub(super) fn read_pair(&self) -> eyre::Result<Arc<WalletServingReadPair>> {
        Ok(Arc::new(WalletServingReadPair::new(
            self.canonical.clone(),
            self.wallet.clone(),
        )?))
    }
}

/// The block the lagging reader commits at the served tip height.
enum NextBlock {
    /// The block the leading reader serves.
    Served,
    /// A different block on the same parent.
    Sibling,
}

/// Two readers built from one chain, the lagging one a block behind.
struct Readers {
    leading: Generation,
    lagging: Generation,
    /// The lagging reader's generation at the served tip height, admitted but
    /// not yet published.
    lagging_next: Generation,
}

impl Readers {
    fn new(next_block: &NextBlock) -> eyre::Result<Self> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(SERVED_TIP);
        let mut leading_writer = lagging_writer(&chain)?;
        leading_writer.append_live_block(&chain)?;
        let leading = Generation::admit(&mut leading_writer)?;

        let mut writer = lagging_writer(&chain)?;
        let lagging = Generation::admit(&mut writer)?;
        match next_block {
            NextBlock::Served => writer.append_live_block(&chain)?,
            NextBlock::Sibling => writer.append_live_block(
                &chain
                    .fork_at(BlockHeight::new(SERVED_TIP))?
                    .extend_blocks(1),
            )?,
        };
        let lagging_next = Generation::admit(&mut writer)?;
        Ok(Self {
            leading,
            lagging,
            lagging_next,
        })
    }
}

/// A writer that published the chain through the lagging tip; its next
/// live append commits the served tip height.
fn lagging_writer(chain: &ChainFixture) -> eyre::Result<CanonicalWriterFixture> {
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(chain).through(BlockHeight::new(LAGGING_TIP)),
        &sample_regtest_upgrade_activations(),
    )
}

fn tip_wait(max_wait: Duration) -> TipWait {
    TipWait::new(
        max_wait,
        DEFAULT_TIP_WAIT_MAX_BLOCKS,
        DEFAULT_TIP_WAIT_MAX_WAITERS,
    )
}

/// One serving mode: how it serves a generation and publishes the next one.
trait Mode {
    type Server: CompactTxStreamer;
    type Slot: Clone + Send + Sync;

    /// The calls this mode serves.
    const CALLS: &'static [Call];

    fn slot(generation: &Generation) -> eyre::Result<Self::Slot>;

    fn server(slot: &Self::Slot, tip_wait: TipWait) -> eyre::Result<Self::Server>;

    fn publish(slot: &Self::Slot, generation: &Generation) -> eyre::Result<()>;
}

const EVERY_CALL: &[Call] = &[
    Call::Block,
    Call::BlockWithHash,
    Call::BlockNullifiers,
    Call::BlockNullifiersWithHash,
    Call::Range,
    Call::DescendingRange,
    Call::RangeNullifiers,
    Call::EncodedRange,
    Call::EncodedRangeNullifiers,
    Call::TreeState,
];

/// Light-wallet serving, over a canonical reader slot. No call here
/// reaches the node.
struct LightWallet;

impl Mode for LightWallet {
    type Server = LightwalletdGrpcAdapter<NodeBackedLightWallet>;
    type Slot = CanonicalReaderSlot;

    const CALLS: &'static [Call] = EVERY_CALL;

    fn slot(generation: &Generation) -> eyre::Result<Self::Slot> {
        Ok(CanonicalReaderSlot::new(Arc::clone(&generation.canonical)))
    }

    fn server(slot: &Self::Slot, tip_wait: TipWait) -> eyre::Result<Self::Server> {
        let node = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            "http://127.0.0.1:9",
            NodeAuth::None,
            Duration::from_secs(1),
        )?;
        Ok(LightwalletdGrpcAdapter::for_light_wallet(
            slot.clone(),
            node,
            DEFAULT_TREE_STATE_REPLAY_WAIT,
            DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
            zinder_query::ForwardedReadLimit::default(),
        )
        .with_tip_wait(tip_wait))
    }

    fn publish(slot: &Self::Slot, generation: &Generation) -> eyre::Result<()> {
        let _replaced = slot.publish(Arc::clone(&generation.canonical));
        Ok(())
    }
}

/// Wallet serving, over a serving-pair slot whose publications the test drives.
struct Wallet;

impl Mode for Wallet {
    type Server = LightwalletdGrpcAdapter<WalletServingQuery<()>>;
    type Slot = (WalletServingPairSlot, WalletServingPairUpdater);

    const CALLS: &'static [Call] = EVERY_CALL;

    fn slot(generation: &Generation) -> eyre::Result<Self::Slot> {
        Ok(WalletServingPairSlot::with_updater(
            generation.read_pair()?,
            EpochPinRetention::default(),
        ))
    }

    fn server((slot, _): &Self::Slot, tip_wait: TipWait) -> eyre::Result<Self::Server> {
        Ok(
            LightwalletdGrpcAdapter::new(WalletServingQuery::from_serving_pair_slot(slot.clone()))
                .with_tip_wait(tip_wait),
        )
    }

    fn publish((_, updater): &Self::Slot, generation: &Generation) -> eyre::Result<()> {
        let _released = updater.publish(generation.read_pair()?)?;
        Ok(())
    }
}

/// The tip a wallet learns from `server`.
async fn latest_block<S: CompactTxStreamer>(server: &S) -> eyre::Result<lightwalletd::BlockId> {
    Ok(server
        .get_latest_block(Request::new(lightwalletd::ChainSpec {}))
        .await?
        .into_inner())
}

fn block_id(height: u64, hash: &[u8]) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height,
        hash: hash.to_vec(),
    }
}

fn range(start: u64, end: u64) -> lightwalletd::BlockRange {
    lightwalletd::BlockRange {
        start: Some(block_id(start, &[])),
        end: Some(block_id(end, &[])),
        pool_types: Vec::new(),
    }
}

/// Sends `call` for `tip` to `server` and records how it answered.
async fn send<S: CompactTxStreamer>(
    server: &S,
    call: Call,
    tip: &lightwalletd::BlockId,
) -> eyre::Result<Outcome> {
    let height = tip.height;
    let below = height.saturating_sub(1);
    let outcome = match call {
        Call::Block => one(server.get_block(Request::new(block_id(height, &[]))).await),
        Call::BlockWithHash => one(server
            .get_block(Request::new(block_id(height, &tip.hash)))
            .await),
        Call::BlockNullifiers => one(server
            .get_block_nullifiers(Request::new(block_id(height, &[])))
            .await),
        Call::BlockNullifiersWithHash => one(server
            .get_block_nullifiers(Request::new(block_id(height, &tip.hash)))
            .await),
        Call::Range => {
            drain(
                server
                    .get_block_range(Request::new(range(below, height)))
                    .await,
            )
            .await
        }
        Call::DescendingRange => {
            drain(
                server
                    .get_block_range(Request::new(range(height, below)))
                    .await,
            )
            .await
        }
        Call::RangeNullifiers => {
            drain(
                server
                    .get_block_range_nullifiers(Request::new(range(below, height)))
                    .await,
            )
            .await
        }
        Call::EncodedRange => {
            let encoded = server
                .encoded_block_range()
                .ok_or_else(|| eyre!("the mode does not serve encoded block ranges"))?;
            drain_encoded(
                encoded
                    .get_encoded_block_range(Request::new(range(below, height)))
                    .await,
            )
            .await
        }
        Call::EncodedRangeNullifiers => {
            let encoded = server
                .encoded_block_range_nullifiers()
                .ok_or_else(|| eyre!("the mode does not serve encoded nullifier ranges"))?;
            drain_encoded(
                encoded
                    .get_encoded_block_range_nullifiers(Request::new(range(below, height)))
                    .await,
            )
            .await
        }
        Call::TreeState => one(server
            .get_tree_state(Request::new(block_id(height, &[])))
            .await),
    };
    Ok(outcome)
}

fn rejected(status: &Status) -> (Code, String) {
    (status.code(), status.message().to_owned())
}

fn one<M: Message>(answer: Result<tonic::Response<M>, Status>) -> Outcome {
    answer
        .map(|response| vec![response.into_inner().encode_to_vec()])
        .map_err(|status| rejected(&status))
}

async fn drain<M, St>(answer: Result<tonic::Response<St>, Status>) -> Outcome
where
    M: Message,
    St: Stream<Item = Result<M, Status>>,
{
    let stream = answer.map_err(|status| rejected(&status))?.into_inner();
    let mut stream = std::pin::pin!(stream);
    let mut messages = Vec::new();
    while let Some(message) = stream.next().await {
        messages.push(message.map_err(|status| rejected(&status))?.encode_to_vec());
    }
    Ok(messages)
}

async fn drain_encoded(
    answer: Result<tonic::Response<lightwalletd::EncodedBlockRangeStream>, Status>,
) -> Outcome {
    let mut stream = answer.map_err(|status| rejected(&status))?.into_inner();
    let mut messages = Vec::new();
    while let Some(message) = stream.next().await {
        messages.push(
            message
                .map_err(|status| rejected(&status))?
                .payload()
                .to_vec(),
        );
    }
    Ok(messages)
}

/// Runs `call` and returns how long it took to answer.
async fn timed<F: Future>(call: F) -> (F::Output, Duration) {
    let started = Instant::now();
    let answer = call.await;
    (answer, started.elapsed())
}

/// Sends every call of `M` to `server` at once and publishes `next` into
/// `slot` after `PUBLISH_DELAY`, while the calls wait.
async fn send_while_publishing<M: Mode>(
    server: &M::Server,
    tip: &lightwalletd::BlockId,
    slot: &M::Slot,
    next: &Generation,
) -> eyre::Result<Vec<(Call, Outcome, Duration)>> {
    let calls = join_all(M::CALLS.iter().map(|call| timed(send(server, *call, tip))));
    let publication = async {
        tokio::time::sleep(PUBLISH_DELAY).await;
        M::publish(slot, next)
    };
    let (answers, published) = tokio::join!(calls, publication);
    published?;
    M::CALLS
        .iter()
        .zip(answers)
        .map(|(call, (outcome, waited))| Ok((*call, outcome?, waited)))
        .collect()
}

fn assert_woken_by_the_publication(call: Call, waited: Duration) {
    assert!(
        waited >= PUBLISH_DELAY,
        "{call:?} answered after {waited:?}, before the publication at {PUBLISH_DELAY:?}"
    );
    assert!(
        waited < ANSWERED_WITHIN,
        "{call:?} answered after {waited:?}, not when the publication woke it"
    );
}

/// The lagging reader answers every call for the leading reader's tip with
/// the leading reader's bytes once it publishes that block.
async fn check_lagging_reader_serves_the_published_tip<M: Mode>() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let leading = M::server(&M::slot(&readers.leading)?, TipWait::disabled())?;
    let lagging_slot = M::slot(&readers.lagging)?;
    let lagging = M::server(&lagging_slot, tip_wait(PUBLICATION_WAIT))?;
    let tip = latest_block(&leading).await?;
    assert_eq!(tip.height, u64::from(SERVED_TIP));

    let mut expected = Vec::new();
    for call in M::CALLS {
        let outcome = send(&leading, *call, &tip).await?;
        assert!(
            outcome.is_ok(),
            "the leading reader refused {call:?}: {outcome:?}"
        );
        expected.push(outcome);
    }
    let answers =
        send_while_publishing::<M>(&lagging, &tip, &lagging_slot, &readers.lagging_next).await?;
    for ((call, outcome, waited), expected) in answers.into_iter().zip(expected) {
        assert_eq!(outcome, expected, "{call:?}");
        assert_woken_by_the_publication(call, waited);
    }
    Ok(())
}

#[tokio::test]
async fn a_lagging_light_wallet_reader_serves_the_tip_once_it_publishes() -> eyre::Result<()> {
    check_lagging_reader_serves_the_published_tip::<LightWallet>().await
}

#[tokio::test]
async fn a_lagging_wallet_reader_serves_the_tip_once_it_publishes() -> eyre::Result<()> {
    check_lagging_reader_serves_the_published_tip::<Wallet>().await
}

/// A lagging reader that adopts a sibling block at the requested height
/// serves its own block to height-only calls and refuses the leading
/// reader's hash, both as soon as it publishes.
async fn check_lagging_reader_serves_its_sibling<M: Mode>() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Sibling)?;
    let leading = M::server(&M::slot(&readers.leading)?, TipWait::disabled())?;
    let lagging_slot = M::slot(&readers.lagging)?;
    let lagging = M::server(&lagging_slot, tip_wait(PUBLICATION_WAIT))?;
    let lagging_now = M::server(&lagging_slot, TipWait::disabled())?;
    let tip = latest_block(&leading).await?;

    let answers =
        send_while_publishing::<M>(&lagging, &tip, &lagging_slot, &readers.lagging_next).await?;
    let sibling = latest_block(&lagging_now).await?;
    assert_eq!(sibling.height, tip.height);
    assert_ne!(
        sibling.hash, tip.hash,
        "the sibling must be a different block"
    );
    for (call, outcome, waited) in answers {
        assert_woken_by_the_publication(call, waited);
        if call.carries_hash() {
            assert_eq!(
                outcome,
                Err((Code::NotFound, HASH_MISMATCH.to_owned())),
                "{call:?}"
            );
            continue;
        }
        assert!(outcome.is_ok(), "{call:?} was refused: {outcome:?}");
        assert_eq!(outcome, send(&lagging_now, call, &tip).await?, "{call:?}");
        assert_ne!(
            outcome,
            send(&leading, call, &tip).await?,
            "{call:?} must serve the sibling, not the leading reader's block"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_lagging_light_wallet_reader_serves_the_sibling_it_adopts() -> eyre::Result<()> {
    check_lagging_reader_serves_its_sibling::<LightWallet>().await
}

#[tokio::test]
async fn a_lagging_wallet_reader_serves_the_sibling_it_adopts() -> eyre::Result<()> {
    check_lagging_reader_serves_its_sibling::<Wallet>().await
}

/// A reader that never advances answers every call, once its wait expires,
/// exactly as it answers with the wait disabled.
async fn check_expired_wait_answers_as_without_it<M: Mode>() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let leading = M::server(&M::slot(&readers.leading)?, TipWait::disabled())?;
    let lagging_slot = M::slot(&readers.lagging)?;
    let lagging = M::server(&lagging_slot, tip_wait(EXPIRING_WAIT))?;
    let lagging_now = M::server(&lagging_slot, TipWait::disabled())?;
    let tip = latest_block(&leading).await?;

    let answers = join_all(
        M::CALLS
            .iter()
            .map(|call| timed(send(&lagging, *call, &tip))),
    )
    .await;
    for (call, (outcome, waited)) in M::CALLS.iter().zip(answers) {
        let outcome = outcome?;
        let without_wait = send(&lagging_now, *call, &tip).await?;
        assert!(
            without_wait.is_err(),
            "{call:?} must fail without a wait: {without_wait:?}"
        );
        assert_eq!(outcome, without_wait, "{call:?}");
        assert!(
            waited >= EXPIRING_WAIT,
            "{call:?} answered after {waited:?}, before its wait expired"
        );
        if matches!(call, Call::TreeState) {
            assert_eq!(
                outcome,
                Err((
                    Code::InvalidArgument,
                    format!(
                        "tree state height {SERVED_TIP} is newer than latest block {LAGGING_TIP}"
                    )
                ))
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_expired_light_wallet_wait_answers_as_without_the_wait() -> eyre::Result<()> {
    check_expired_wait_answers_as_without_it::<LightWallet>().await
}

#[tokio::test]
async fn an_expired_wallet_wait_answers_as_without_the_wait() -> eyre::Result<()> {
    check_expired_wait_answers_as_without_it::<Wallet>().await
}

/// A height further past the tip than the block window fails at once.
#[tokio::test]
async fn a_height_past_the_block_window_fails_at_once() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let lagging = LightWallet::server(
        &LightWallet::slot(&readers.lagging)?,
        TipWait::new(
            PUBLICATION_WAIT,
            NonZeroU32::new(2).ok_or_else(|| eyre!("two is not zero"))?,
            DEFAULT_TIP_WAIT_MAX_WAITERS,
        ),
    )?;
    let three_ahead = u64::from(LAGGING_TIP + 3);
    let (outcome, waited) =
        timed(lagging.get_block(Request::new(block_id(three_ahead, &[])))).await;
    let Err(status) = outcome else {
        return Err(eyre!("a block three past the tip was served"));
    };
    assert_eq!(status.code(), Code::OutOfRange);
    assert!(
        waited < Duration::from_secs(2),
        "the refusal took {waited:?}"
    );
    Ok(())
}

/// A client deadline shorter than the wait ends the call with
/// `DEADLINE_EXCEEDED` through the public server stack, not with the
/// `OUT_OF_RANGE` the method answers after the wait.
#[tokio::test]
async fn a_client_deadline_inside_the_wait_ends_deadline_exceeded() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let adapter = LightWallet::server(
        &LightWallet::slot(&readers.lagging)?,
        tip_wait(Duration::from_secs(3)),
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        zinder_runtime::public_grpc_server(zinder_runtime::ClientAddressSource::Connection)
            .add_service(adapter.into_server())
            .serve_with_incoming_shutdown(listener, async move {
                let _stopped = stopped.await;
            })
            .await
    });

    let (status, waited) = timed(get_block_with_deadline(
        address,
        &block_id(u64::from(SERVED_TIP), &[]),
        "200m",
    ))
    .await;
    assert_eq!(
        status?.map(|status| status.code()),
        Some(Code::DeadlineExceeded)
    );
    assert!(
        waited >= Duration::from_millis(200) && waited < Duration::from_secs(2),
        "the deadline ended the call after {waited:?}"
    );
    let _stopped = stop.send(());
    server.await??;
    Ok(())
}

/// Sends `GetBlock` with `grpc_timeout` on a raw HTTP/2 connection and
/// returns the status the server ends the call with.
///
/// tonic's client enforces a request timeout itself and reports `CANCELLED`
/// when it fires first, so it cannot show the server's own status.
async fn get_block_with_deadline(
    address: SocketAddr,
    block: &lightwalletd::BlockId,
    grpc_timeout: &'static str,
) -> eyre::Result<Option<Status>> {
    let io = TokioIo::new(tokio::net::TcpStream::connect(address).await?);
    let (mut sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(io)
        .await?;
    tokio::spawn(connection);
    let message = block.encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.len())?.to_be_bytes());
    frame.extend_from_slice(&message);
    let request = http::Request::post(format!(
        "http://{address}/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlock"
    ))
    .header(http::header::CONTENT_TYPE, "application/grpc")
    .header(http::header::TE, "trailers")
    .header("grpc-timeout", grpc_timeout)
    .body(Full::new(Bytes::from(frame)))?;
    let response = sender.send_request(request).await?;
    if let Some(status) = Status::from_header_map(response.headers()) {
        return Ok(Some(status));
    }
    let trailers = response.into_body().collect().await?.trailers().cloned();
    Ok(trailers.as_ref().and_then(Status::from_header_map))
}

#[tokio::test]
async fn a_lean_transaction_recovery_reports_a_body_timeout_after_finding_the_location()
-> eyre::Result<()> {
    for status in recover_lean_transaction(true).await? {
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(
            status
                .get_error_details()
                .error_info()
                .map(|detail| detail.reason.as_str()),
            Some("TRANSACTION_BODY_UNAVAILABLE"),
        );
        assert!(
            status
                .message()
                .contains("transaction body from the node timed out"),
            "{status:?}"
        );
        assert!(!status.message().contains("retry with a fresh snapshot"));
        assert!(status.metadata().contains_key("grpc-retry-pushback-ms"));
    }
    Ok(())
}

#[tokio::test]
async fn a_lean_transaction_miss_recovered_at_the_writer_epoch_is_not_found() -> eyre::Result<()> {
    for status in recover_lean_transaction(false).await? {
        assert_eq!(status.code(), Code::NotFound, "{status:?}");
    }
    Ok(())
}

async fn recover_lean_transaction(mined: bool) -> eyre::Result<[Status; 2]> {
    let id = TransactionId::from_bytes([0x72; 32]);
    let schedule = crate::common::verified_node::one_upgrade_per_height()?;
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .with_raw_blob_retention(RawBlobRetention::None);
    let second = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre!("missing mining block"))?;
    if mined {
        let rows = FixtureTransactionRows::coinbase(id, second.height, second.hash, vec![0x55]);
        chain = chain.with_transaction_rows(rows);
    }
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(1)),
        &schedule,
    )?;
    let lagged = Generation::admit(&mut writer)?;
    writer.append_live_block(&chain)?;
    let current = Generation::admit(&mut writer)?;
    let lagged_tip = lagged.canonical.chain_epoch().visible_tip_hash;
    let writer_epoch = current.canonical.chain_epoch();
    let node = lean_recovery_node(&schedule, lagged_tip)?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        node.url(),
        NodeAuth::None,
        Duration::from_secs(3),
    )?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    control.set_mempool_transaction_error(Some(
        TransactionAbsence::at_epoch(writer_epoch, true).into_status("not in the mempool"),
    ));
    let mempool = admitted_mempool_surface(control.endpoint()).await?;
    let (wallet_slot, wallet_updater) =
        WalletServingPairSlot::with_updater(lagged.read_pair()?, EpochPinRetention::default());
    let wallet_query = WalletServingQuery::from_serving_pair_slot(wallet_slot)
        .with_node_broadcast(Some(OrderedBroadcaster::new(source.clone(), [])))
        .with_verified_cold_transactions(ForwardedReadLimit::default());
    let current_pair = current.read_pair()?;
    let wallet = LightwalletdGrpcAdapter::new(wallet_query)
        .with_mempool_surface(mempool.clone())
        .with_tip_wait(transaction_tip_wait());
    let slot = CanonicalReaderSlot::new(lagged.canonical.clone());
    let light_wallet = LightwalletdGrpcAdapter::for_light_wallet(
        slot.clone(),
        source,
        DEFAULT_TREE_STATE_REPLAY_WAIT,
        DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        ForwardedReadLimit::default(),
    )
    .with_mempool_surface(mempool)
    .with_tip_wait(transaction_tip_wait());

    let statuses = recover_after_lean_publication(&wallet, &light_wallet, id, || {
        let _released = wallet_updater.publish(current_pair)?;
        drop(slot.publish(current.canonical.clone()));
        Ok(())
    })
    .await?;
    if mined {
        assert_eq!(node.requests_for("getrawtransaction")?.len(), 2);
    } else {
        let calls = node.requests()?;
        assert!(
            calls.is_empty(),
            "a recovered miss called the node: {calls:?}"
        );
    }
    control.shutdown().await?;
    Ok(statuses)
}

fn lean_recovery_node(
    schedule: &zinder_core::NetworkUpgradeActivations,
    lagged_tip: zinder_core::BlockHash,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    let hash_at_lagged_tip = encode_rpc_block_hash_hex(lagged_tip);
    crate::common::verified_node::verifiable_node(
        schedule,
        lagged_tip,
        [
            method("getblockhash").reply_with(move |params| {
                if params == &serde_json::json!([1]) {
                    RpcReply::result(serde_json::json!(hash_at_lagged_tip))
                } else {
                    RpcReply::result(serde_json::json!("ff".repeat(32)))
                }
            }),
            method("getrawtransaction").reply_with(|_| {
                RpcReply::delayed(Duration::from_secs(2), RpcReply::error("stalled test body"))
            }),
        ],
    )
}

fn transaction_tip_wait() -> TipWait {
    TipWait::new(
        Duration::from_secs(3),
        DEFAULT_TIP_WAIT_MAX_BLOCKS,
        DEFAULT_TIP_WAIT_MAX_WAITERS,
    )
}

async fn recover_after_lean_publication(
    wallet: &impl CompactTxStreamer,
    light_wallet: &impl CompactTxStreamer,
    id: TransactionId,
    publish: impl FnOnce() -> eyre::Result<()> + Send,
) -> eyre::Result<[Status; 2]> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let request = || {
        let mut request = Request::new(lightwalletd::TxFilter {
            hash: encode_internal_transaction_id(id).to_vec(),
            ..lightwalletd::TxFilter::default()
        });
        request.set_timeout(Duration::from_secs(1));
        request
    };
    let lookups = async {
        tokio::join!(
            wallet.get_transaction(request()),
            light_wallet.get_transaction(request()),
        )
    };
    tokio::pin!(lookups);
    let lookups = std::future::poll_fn(|context| {
        metrics::with_local_recorder(&recorder, || lookups.as_mut().poll(context))
    });
    tokio::pin!(lookups);
    tokio::select! {
        replies = &mut lookups => return Err(eyre!("lookups completed before publication: {replies:?}")),
        seen = tokio::time::timeout(Duration::from_secs(2), async {
            while !metrics.render().contains("zinder_compat_tip_waiters 2\n") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }) => seen?,
    }
    publish()?;
    let (wallet_reply, light_wallet_reply) = lookups.await;
    assert!(
        !metrics
            .render()
            .contains("zinder_compat_get_transaction_epoch_miss_total")
    );
    let status = |reply: Result<_, Status>| reply.err().ok_or_else(|| eyre!("expected a refusal"));
    Ok([status(wallet_reply)?, status(light_wallet_reply)?])
}

/// A wallet adapter that reads its pair from `pair` and, when given, its
/// chain-only methods from `chain_view`, whose publisher admits traffic.
fn wallet_with_chain_view(
    pair: &Generation,
    chain_view: Option<&Generation>,
) -> eyre::Result<LightwalletdGrpcAdapter<WalletServingQuery<()>>> {
    wallet_with_chain_view_admitting(pair, chain_view, ReadinessState::ready(None))
}

/// [`wallet_with_chain_view`] with the chain view publisher's admission at
/// `admission`.
fn wallet_with_chain_view_admitting(
    pair: &Generation,
    chain_view: Option<&Generation>,
    admission: ReadinessState,
) -> eyre::Result<LightwalletdGrpcAdapter<WalletServingQuery<()>>> {
    let (slot, _updater) =
        WalletServingPairSlot::with_updater(pair.read_pair()?, EpochPinRetention::default());
    let adapter = LightwalletdGrpcAdapter::new(WalletServingQuery::from_serving_pair_slot(slot))
        .with_tip_wait(tip_wait(Duration::from_millis(50)));
    Ok(match chain_view {
        Some(chain_view) => {
            let readiness =
                zinder_runtime::ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
            readiness.publish_admission(admission);
            adapter.with_chain_view(
                CanonicalReaderSlot::new(Arc::clone(&chain_view.canonical)),
                readiness,
            )
        }
        None => adapter,
    })
}

#[tokio::test]
async fn a_chain_view_ahead_of_the_pair_answers_the_chain_only_methods() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let wallet = wallet_with_chain_view(&readers.lagging, Some(&readers.leading))?;

    let tip = latest_block(&wallet).await?;
    assert_eq!(tip.height, u64::from(SERVED_TIP));
    let block = wallet
        .get_block(Request::new(block_id(tip.height, &[])))
        .await?
        .into_inner();
    assert_eq!(block.hash, tip.hash);
    let blocks = drain(
        wallet
            .get_block_range(Request::new(range(u64::from(LAGGING_TIP), tip.height)))
            .await,
    )
    .await
    .map_err(|rejection| eyre!("the range was refused: {rejection:?}"))?;
    assert_eq!(blocks.len(), 2);
    let info = wallet
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert_eq!(info.block_height, tip.height);
    Ok(())
}

#[tokio::test]
async fn methods_off_the_chain_view_keep_reading_the_converged_pair() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let wallet = wallet_with_chain_view(&readers.lagging, Some(&readers.leading))?;

    // The chain view is a block ahead, while tree states, like every method
    // that reads wallet state, still answer from the pair.
    assert_eq!(latest_block(&wallet).await?.height, u64::from(SERVED_TIP));
    let tree_state = wallet
        .get_latest_tree_state(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert_eq!(tree_state.height, u64::from(LAGGING_TIP));
    Ok(())
}

#[tokio::test]
async fn a_chain_view_level_with_or_behind_the_pair_is_never_read() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Sibling)?;
    let behind = wallet_with_chain_view(&readers.leading, Some(&readers.lagging))?;
    let level = wallet_with_chain_view(&readers.leading, Some(&readers.lagging_next))?;

    let pair_tip = latest_block(&wallet_with_chain_view(&readers.leading, None)?).await?;
    assert_eq!(latest_block(&behind).await?, pair_tip);
    // The sibling is at the same height on another branch: the pair's block
    // is served, not the chain view's.
    assert_eq!(latest_block(&level).await?, pair_tip);
    Ok(())
}

#[tokio::test]
async fn a_chain_view_more_than_a_block_ahead_is_never_read() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(SERVED_TIP + 1);
    let mut chain_view_writer = lagging_writer(&chain)?;
    chain_view_writer.append_live_block(&chain)?;
    chain_view_writer.append_live_block(&chain)?;
    let chain_view = Generation::admit(&mut chain_view_writer)?;
    let pair = Generation::admit(&mut lagging_writer(&chain)?)?;
    let wallet = wallet_with_chain_view(&pair, Some(&chain_view))?;

    // Two blocks ahead means the wallet projection is not keeping up: the
    // chain-only methods stay with the pair rather than run further ahead.
    assert_eq!(latest_block(&wallet).await?.height, u64::from(LAGGING_TIP));
    Ok(())
}

#[tokio::test]
async fn a_chain_view_whose_publisher_refuses_traffic_is_never_read() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let wallet = wallet_with_chain_view_admitting(
        &readers.lagging,
        Some(&readers.leading),
        ReadinessState::not_ready(zinder_runtime::ReadinessCause::WriterStatusUnavailable),
    )?;

    // The chain view is a block ahead, but its publisher withdrew admission.
    assert_eq!(latest_block(&wallet).await?.height, u64::from(LAGGING_TIP));
    Ok(())
}

#[tokio::test]
async fn a_chain_view_no_newer_than_the_pair_is_never_read() -> eyre::Result<()> {
    // The chain view is a block above the pair, but the pair's chain epoch
    // is newer, as after a reorg to a shorter chain that the pair already
    // admitted: the chain view's block is a branch the pair has displaced.
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(SERVED_TIP);
    let mut chain_view_writer = lagging_writer(&chain)?;
    chain_view_writer.append_live_block(&chain)?;
    let chain_view = Generation::admit(&mut chain_view_writer)?;
    let mut pair_writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(LAGGING_TIP - 2)),
        &sample_regtest_upgrade_activations(),
    )?;
    pair_writer.append_live_block(&chain)?;
    pair_writer.append_live_block(&chain)?;
    let pair = Generation::admit(&mut pair_writer)?;
    let wallet = wallet_with_chain_view(&pair, Some(&chain_view))?;

    assert_eq!(latest_block(&wallet).await?.height, u64::from(LAGGING_TIP));
    Ok(())
}

#[tokio::test]
async fn a_point_read_above_the_chain_view_tip_reads_the_pair() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let with_chain_view = wallet_with_chain_view(&readers.lagging, Some(&readers.leading))?;
    let pair_only = wallet_with_chain_view(&readers.lagging, None)?;
    let above = || Request::new(block_id(u64::from(SERVED_TIP + 1), &[]));

    // Neither view has the block: the request waits on the pair, as it does
    // without a chain view, instead of waiting on the chain view.
    let with_chain_view = with_chain_view
        .get_block(above())
        .await
        .err()
        .ok_or_else(|| eyre!("a block above every tip must be refused"))?;
    let pair_only = pair_only
        .get_block(above())
        .await
        .err()
        .ok_or_else(|| eyre!("a block above every tip must be refused"))?;
    assert_eq!(with_chain_view.code(), pair_only.code());
    Ok(())
}

#[tokio::test]
async fn the_served_block_methods_read_the_chain_view() -> eyre::Result<()> {
    let readers = Readers::new(&NextBlock::Served)?;
    let wallet = wallet_with_chain_view(&readers.lagging, Some(&readers.leading))?;
    let tip = latest_block(&wallet).await?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(wallet.into_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let mut client = lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient::connect(
        format!("http://{addr}"),
    )
    .await?;

    // Through the generated server, block and range requests take the
    // encoded paths, which read the chain view too.
    let block = client
        .get_block(block_id(tip.height, &[]))
        .await?
        .into_inner();
    assert_eq!(block.hash, tip.hash);
    // The advertised tip is found by its hash alone too, though the pair
    // does not have it yet.
    let by_hash = client.get_block(block_id(0, &tip.hash)).await?.into_inner();
    assert_eq!(by_hash.height, tip.height);
    let mut blocks = client
        .get_block_range(range(u64::from(LAGGING_TIP), tip.height))
        .await?
        .into_inner();
    let mut heights = Vec::new();
    while let Some(block) = blocks.next().await {
        heights.push(block?.height);
    }
    assert_eq!(heights, [u64::from(LAGGING_TIP), tip.height]);
    server.abort();
    Ok(())
}

#[tokio::test]
async fn an_advertised_block_stays_readable_after_the_chain_view_moves_on() -> eyre::Result<()> {
    // The chain view advertised the served tip a block above the pair, then
    // admitted one more block while the pair stayed behind.
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(SERVED_TIP + 1);
    let mut chain_view_writer = lagging_writer(&chain)?;
    chain_view_writer.append_live_block(&chain)?;
    chain_view_writer.append_live_block(&chain)?;
    let chain_view = Generation::admit(&mut chain_view_writer)?;
    let pair = Generation::admit(&mut lagging_writer(&chain)?)?;
    let wallet = wallet_with_chain_view(&pair, Some(&chain_view))?;

    // The tip answer stays with the pair, two blocks being too far ahead,
    // but the block one above the pair is still served from the chain view.
    assert_eq!(latest_block(&wallet).await?.height, u64::from(LAGGING_TIP));
    let block = wallet
        .get_block(Request::new(block_id(u64::from(SERVED_TIP), &[])))
        .await?
        .into_inner();
    assert_eq!(block.height, u64::from(SERVED_TIP));
    let blocks = drain(
        wallet
            .get_block_range(Request::new(range(
                u64::from(LAGGING_TIP),
                u64::from(SERVED_TIP),
            )))
            .await,
    )
    .await
    .map_err(|rejection| eyre!("the range was refused: {rejection:?}"))?;
    assert_eq!(blocks.len(), 2);
    // Two blocks above the pair stays out of reach.
    assert!(
        wallet
            .get_block(Request::new(block_id(u64::from(SERVED_TIP + 1), &[])))
            .await
            .is_err()
    );
    Ok(())
}
