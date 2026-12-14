//! The publication check for a candidate tip against a reader that serves
//! one chain and relays one writer attestation.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime},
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
    BlockHash, BlockHeight, BlockId, ChainEpochId, ChainFreshness, ChainFreshnessState,
    IndexerError, Network, RemoteChainIndex, RemoteOpenOptions, TipConfirmation, UpstreamHeights,
    WithholdReason,
};
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_proto::{
    capabilities::{CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1, CHAIN_READ_VISIBLE_TIP_PIN_V1},
    status_for_reason,
    v1::{chain, ops::ErrorReason},
    wire::{chain_epoch_message, chain_epoch_pin_message, chain_freshness_message},
};
use zinder_testkit::ChainFixture;

use super::WalletRevision;

const TIP: u32 = 10;

/// Reader that serves `blocks`, at heights 1 through the tip, at one epoch,
/// and relays one writer attestation in every chain view.
#[derive(Clone)]
struct AttestedReader {
    blocks: Arc<Vec<BlockId>>,
    chain_view: chain::ChainView,
    visible_tip_pin: chain::BlockTip,
    /// Whether a read pinned to the served epoch answers, rather than failing
    /// as if the epoch left retention.
    retains_pins: bool,
    pinned_reads: Arc<AtomicU64>,
    /// How many unpinned reads answer as if the block were above the
    /// visible tip, as on a server still reaching it.
    unpinned_misses: Arc<AtomicU64>,
    /// The attestation a pinned read relays instead, as from a writer whose
    /// state changed after the first read.
    pinned_freshness: Option<ChainFreshness>,
    /// How long a pinned read takes to answer.
    pinned_delay: Duration,
    /// How long an unpinned read takes to answer.
    unpinned_delay: Duration,
}

impl AttestedReader {
    /// A reader that relays `freshness`, or no attestation.
    fn new(
        chain: &ChainFixture,
        freshness: Option<ChainFreshness>,
        retains_pins: bool,
    ) -> Result<Self> {
        let epoch = chain
            .chain_epoch(ChainEpochId::new(7))
            .ok_or_eyre("empty fixture chain")?;
        Ok(Self {
            blocks: Arc::new(fixture_blocks(chain)),
            chain_view: chain::ChainView {
                chain_epoch: Some(chain_epoch_message(epoch)),
                freshness: freshness.as_ref().map(chain_freshness_message),
                ..Default::default()
            },
            visible_tip_pin: chain_epoch_pin_message(epoch.pin()),
            retains_pins,
            pinned_reads: Arc::new(AtomicU64::new(0)),
            unpinned_misses: Arc::new(AtomicU64::new(0)),
            pinned_freshness: None,
            pinned_delay: Duration::ZERO,
            unpinned_delay: Duration::ZERO,
        })
    }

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

    async fn spawn(chain: &ChainFixture, freshness: ChainFreshness) -> Result<RemoteChainIndex> {
        Self::new(chain, Some(freshness), true)?.serve().await
    }

    /// Spawns a reader that relays `freshness`, or no attestation, and
    /// returns the count of pinned reads it answered or refused.
    async fn spawn_scripted(
        chain: &ChainFixture,
        freshness: Option<ChainFreshness>,
        retains_pins: bool,
    ) -> Result<(RemoteChainIndex, Arc<AtomicU64>)> {
        let reader = Self::new(chain, freshness, retains_pins)?;
        let pinned_reads = Arc::clone(&reader.pinned_reads);
        Ok((reader.serve().await?, pinned_reads))
    }

    async fn block_id(
        &self,
        request: chain::BlockSelectorRequest,
    ) -> std::result::Result<Response<chain::BlockIdResponse>, Status> {
        let above_visible_tip = || {
            status_for_reason(
                ErrorReason::BlockNotInBestChain,
                "height is above the visible tip",
            )
        };
        let mut chain_view = self.chain_view.clone();
        if let Some(pin) = request.at_visible_tip {
            self.pinned_reads.fetch_add(1, Ordering::SeqCst);
            if let Some(latest) = &self.pinned_freshness {
                chain_view.freshness = Some(chain_freshness_message(latest));
            }
            tokio::time::sleep(self.pinned_delay).await;
            if !self.retains_pins || pin != self.visible_tip_pin {
                return Err(status_for_reason(
                    ErrorReason::ChainEpochPinUnavailable,
                    "the pinned epoch is no longer retained",
                ));
            }
        } else {
            tokio::time::sleep(self.unpinned_delay).await;
            if self
                .unpinned_misses
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |misses| {
                    misses.checked_sub(1)
                })
                .is_ok()
            {
                return Err(above_visible_tip());
            }
        }
        let height = match request.selector.and_then(|selector| selector.selector) {
            Some(chain::block_selector::Selector::Height(height)) => height,
            Some(chain::block_selector::Selector::Hash(_)) | None => {
                return Err(Status::invalid_argument("expected a height selector"));
            }
        };
        let served = self
            .blocks
            .iter()
            .find(|block| block.height.value() == height)
            .ok_or_else(above_visible_tip)?;
        Ok(Response::new(chain::BlockIdResponse {
            chain_view: Some(chain_view),
            block_id: Some(block_id_message(*served)),
        }))
    }

    fn visible_tip(&self) -> Option<&BlockId> {
        self.blocks.last()
    }
}

impl NamedService for AttestedReader {
    const NAME: &'static str = chain::chain_index_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for AttestedReader {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let reader = self.clone();
        Box::pin(async move {
            Ok(match request.uri().path() {
                "/zinder.v1.chain.ChainIndex/ServerInfo" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(
                            WalletRevision::WithCapabilities(
                                zinder_proto::CONTRACT_REVISION,
                                &[
                                    CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1,
                                    CHAIN_READ_VISIBLE_TIP_PIN_V1,
                                ],
                            ),
                            request,
                        )
                        .await
                }
                "/zinder.v1.chain.ChainIndex/VisibleTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(VisibleTip(reader), request)
                        .await
                }
                _ => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(reader, request)
                        .await
                }
            })
        })
    }
}

impl UnaryService<chain::BlockSelectorRequest> for AttestedReader {
    type Response = chain::BlockIdResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<chain::BlockSelectorRequest>) -> Self::Future {
        let reader = self.clone();
        Box::pin(async move { reader.block_id(request.into_inner()).await })
    }
}

struct VisibleTip(AttestedReader);

impl UnaryService<chain::VisibleTipBlockRequest> for VisibleTip {
    type Response = chain::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<chain::VisibleTipBlockRequest>) -> Self::Future {
        ready(Ok(Response::new(chain::VisibleTipBlockResponse {
            chain_view: Some(self.0.chain_view.clone()),
            visible_tip_block: self.0.visible_tip().copied().map(block_id_message),
        })))
    }
}

fn block_id_message(block: BlockId) -> chain::BlockId {
    chain::BlockId {
        height: block.height.value(),
        block_hash: encode_rpc_block_hash_hex(block.hash),
    }
}

fn fixture_blocks(chain: &ChainFixture) -> Vec<BlockId> {
    (1..=TIP + 2)
        .map_while(|height| chain.block_at(BlockHeight::new(height)))
        .map(|block| BlockId::new(block.height, block.hash))
        .collect()
}

fn block_of(chain: &ChainFixture, height: u32) -> Result<BlockId> {
    let block = chain
        .block_at(BlockHeight::new(height))
        .ok_or_else(|| eyre!("fixture has no block at height {height}"))?;
    Ok(BlockId::new(block.height, block.hash))
}

fn attested(
    state: ChainFreshnessState,
    age: Duration,
    confirmed: Option<BlockId>,
) -> ChainFreshness {
    // The wire carries the observation time in whole milliseconds.
    let since_epoch = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    let observed_at = SystemTime::UNIX_EPOCH
        + Duration::from_millis(u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX));
    ChainFreshness::observed(
        state,
        observed_at,
        age,
        confirmed,
        UpstreamHeights::default(),
    )
}

fn main_chain() -> ChainFixture {
    ChainFixture::new(Network::ZcashRegtest).extend_blocks(TIP)
}

#[tokio::test]
async fn a_fresh_writer_confirms_its_tip_until_the_attestation_ages_out() -> Result<()> {
    let chain = main_chain();
    let tip = block_of(&chain, TIP)?;
    let freshness = attested(
        ChainFreshnessState::Current,
        Duration::from_secs(2),
        Some(tip),
    );
    let index = AttestedReader::spawn(&chain, freshness).await?;

    let asked_at = Instant::now();
    let TipConfirmation::Current(confirmation) = index.confirm_current(tip).await? else {
        return Err(eyre!("a fresh writer's tip was withheld"));
    };

    assert_eq!(confirmation.tip(), tip);
    assert_eq!(confirmation.freshness(), freshness);
    assert!(confirmation.is_valid());
    // A server stops vouching for an attestation 20 seconds old, and this one
    // was 2 seconds old when relayed.
    assert!(confirmation.valid_until() >= asked_at + Duration::from_secs(18));
    assert!(confirmation.valid_until() <= Instant::now() + Duration::from_secs(18));
    Ok(())
}

#[tokio::test]
async fn a_writer_confirmation_at_the_served_tip_confirms_a_lower_candidate_without_another_read()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 2)?;
    let freshness = attested(
        ChainFreshnessState::CatchingUp,
        Duration::from_secs(1),
        Some(block_of(&chain, TIP)?),
    );
    let (index, pinned_reads) =
        AttestedReader::spawn_scripted(&chain, Some(freshness), true).await?;

    assert!(matches!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Current(confirmation) if confirmation.tip() == candidate
    ));
    assert_eq!(pinned_reads.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn a_writer_confirmation_below_the_served_tip_is_checked_at_the_first_reads_epoch()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 4)?;
    let freshness = attested(
        ChainFreshnessState::CatchingUp,
        Duration::from_secs(1),
        Some(block_of(&chain, TIP - 2)?),
    );
    let (index, pinned_reads) =
        AttestedReader::spawn_scripted(&chain, Some(freshness), true).await?;

    assert!(matches!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Current(confirmation) if confirmation.tip() == candidate
    ));
    assert_eq!(pinned_reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_writer_confirmation_the_served_chain_cannot_show_leaves_the_candidate_unconfirmed()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 4)?;
    let other_branch = chain.fork_at(BlockHeight::new(TIP - 3))?.extend_blocks(3);
    let longer = ChainFixture::new(Network::ZcashRegtest).extend_blocks(TIP + 2);
    let cases = [
        // The writer confirmed a block on a branch this reader does not serve.
        (block_of(&other_branch, TIP - 2)?, true),
        // The writer confirmed a block this reader has not reached.
        (block_of(&longer, TIP + 2)?, true),
        // This reader dropped the epoch before the second read.
        (block_of(&chain, TIP - 2)?, false),
    ];
    for (confirmed, retains_pins) in cases {
        let freshness = attested(
            ChainFreshnessState::CatchingUp,
            Duration::from_secs(1),
            Some(confirmed),
        );
        let (index, _) =
            AttestedReader::spawn_scripted(&chain, Some(freshness), retains_pins).await?;
        assert_eq!(
            index.confirm_current(candidate).await?,
            TipConfirmation::Withheld(WithholdReason::Unconfirmed { confirmed }),
            "confirmed {confirmed:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_writer_that_confirmed_another_block_at_the_candidates_height_displaces_it() -> Result<()>
{
    let chain = main_chain();
    let candidate = block_of(&chain, TIP)?;
    let replacement = block_of(&chain.fork_at(BlockHeight::new(TIP))?.extend_blocks(1), TIP)?;
    let freshness = attested(
        ChainFreshnessState::Current,
        Duration::from_secs(1),
        Some(replacement),
    );
    let index = AttestedReader::spawn(&chain, freshness).await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::Displaced { replacement })
    );
    Ok(())
}

#[tokio::test]
async fn a_reorg_withholds_the_displaced_candidate_and_names_its_replacement() -> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP)?;
    let winner = chain.fork_at(BlockHeight::new(TIP - 1))?.extend_blocks(2);
    let replacement = block_of(&winner, TIP)?;
    let freshness = attested(
        ChainFreshnessState::Current,
        Duration::from_secs(1),
        Some(replacement),
    );
    let index = AttestedReader::spawn(&winner, freshness).await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::Displaced { replacement })
    );
    Ok(())
}

#[tokio::test]
async fn a_reorg_the_writer_confirmed_above_the_candidate_names_the_served_replacement()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 2)?;
    let winner = chain.fork_at(BlockHeight::new(TIP - 2))?.extend_blocks(3);
    let replacement = block_of(&winner, TIP - 2)?;
    // At the served tip the first read shows the confirmation; below it, a
    // second read at the first read's epoch does.
    for (confirmed, second_reads) in [
        (block_of(&winner, TIP)?, 0),
        (block_of(&winner, TIP - 1)?, 1),
    ] {
        let freshness = attested(
            ChainFreshnessState::Current,
            Duration::from_secs(1),
            Some(confirmed),
        );
        let (index, pinned_reads) =
            AttestedReader::spawn_scripted(&winner, Some(freshness), true).await?;
        assert_eq!(
            index.confirm_current(candidate).await?,
            TipConfirmation::Withheld(WithholdReason::Displaced { replacement }),
            "confirmed {confirmed:?}"
        );
        assert_eq!(pinned_reads.load(Ordering::SeqCst), second_reads);
    }
    Ok(())
}

#[tokio::test]
async fn a_replica_behind_its_writer_leaves_the_writers_candidate_unconfirmed() -> Result<()> {
    // A reorg replaced this reader's tip, and its writer already confirmed the
    // winning branch, which the reader has not reached.
    let chain = main_chain();
    let winner = chain.fork_at(BlockHeight::new(TIP - 1))?.extend_blocks(3);
    let candidate = block_of(&winner, TIP)?;
    for confirmed in [candidate, block_of(&winner, TIP + 1)?] {
        let freshness = attested(
            ChainFreshnessState::Current,
            Duration::from_secs(1),
            Some(confirmed),
        );
        let index = AttestedReader::spawn(&chain, freshness).await?;
        assert_eq!(
            index.confirm_current(candidate).await?,
            TipConfirmation::Withheld(WithholdReason::Unconfirmed { confirmed }),
            "confirmed {confirmed:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_writer_that_confirms_nothing_names_no_replacement() -> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP)?;
    let winner = chain.fork_at(BlockHeight::new(TIP - 1))?.extend_blocks(2);
    let freshness = attested(
        ChainFreshnessState::Disconnected,
        Duration::from_secs(1),
        None,
    );
    let index = AttestedReader::spawn(&winner, freshness).await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness })
    );
    Ok(())
}

#[tokio::test]
async fn a_stale_writer_withholds_the_candidate() -> Result<()> {
    let chain = main_chain();
    let tip = block_of(&chain, TIP)?;
    for freshness in [
        attested(
            ChainFreshnessState::Disconnected,
            Duration::from_secs(1),
            None,
        ),
        attested(
            ChainFreshnessState::Current,
            Duration::from_secs(25),
            Some(tip),
        ),
        // A reader stops vouching for an attestation at exactly 20 seconds.
        attested(
            ChainFreshnessState::Current,
            Duration::from_secs(20),
            Some(tip),
        ),
        ChainFreshness::unknown(),
    ] {
        let index = AttestedReader::spawn(&chain, freshness).await?;
        assert_eq!(
            index.confirm_current(tip).await?,
            TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness }),
            "freshness {freshness:?}"
        );
    }

    // A server that relays no attestation confirms nothing.
    let (index, _) = AttestedReader::spawn_scripted(&chain, None, true).await?;
    assert_eq!(
        index.confirm_current(tip).await?,
        TipConfirmation::Withheld(WithholdReason::StaleWriter {
            freshness: ChainFreshness::unknown()
        })
    );
    Ok(())
}

#[tokio::test]
async fn a_candidate_the_server_has_not_reached_is_withheld() -> Result<()> {
    let chain = main_chain();
    let served_tip = block_of(&chain, TIP)?;
    let index = AttestedReader::spawn(
        &chain,
        attested(
            ChainFreshnessState::Current,
            Duration::from_secs(1),
            Some(served_tip),
        ),
    )
    .await?;

    let candidate = BlockId::new(BlockHeight::new(TIP + 2), BlockHash::from_bytes([7; 32]));
    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::AboveServedTip { served_tip })
    );
    Ok(())
}

#[tokio::test]
async fn a_writer_that_replaced_a_candidate_the_server_has_not_reached_displaces_it() -> Result<()>
{
    // The reader serves through the tip, and its writer already confirmed
    // another block at the candidate's height.
    let chain = main_chain();
    let candidate = block_of(&chain.clone().extend_blocks(2), TIP + 2)?;
    let replacement = block_of(
        &chain.fork_at(BlockHeight::new(TIP + 1))?.extend_blocks(2),
        TIP + 2,
    )?;
    let index = AttestedReader::spawn(
        &chain,
        attested(
            ChainFreshnessState::Current,
            Duration::from_secs(1),
            Some(replacement),
        ),
    )
    .await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::Displaced { replacement })
    );
    Ok(())
}

#[tokio::test]
async fn a_writer_confirmation_that_cannot_show_a_replacement_leaves_the_candidate_above_the_served_tip()
-> Result<()> {
    let chain = main_chain();
    let served_tip = block_of(&chain, TIP)?;
    let longer = chain.clone().extend_blocks(3);
    let candidate = block_of(&longer, TIP + 2)?;
    let other_branch = chain.fork_at(BlockHeight::new(TIP + 1))?.extend_blocks(3);
    for confirmed in [
        // The writer confirmed the candidate itself.
        candidate,
        // The writer confirmed a block below the candidate, on its branch or
        // on another one, neither of which shows what holds its height.
        block_of(&longer, TIP + 1)?,
        block_of(&other_branch, TIP + 1)?,
        // The writer confirmed a block above the candidate on another
        // branch, but the reader serves no block that links it to the
        // candidate's height.
        block_of(&other_branch, TIP + 3)?,
    ] {
        let index = AttestedReader::spawn(
            &chain,
            attested(
                ChainFreshnessState::Current,
                Duration::from_secs(1),
                Some(confirmed),
            ),
        )
        .await?;
        assert_eq!(
            index.confirm_current(candidate).await?,
            TipConfirmation::Withheld(WithholdReason::AboveServedTip { served_tip }),
            "confirmed {confirmed:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_stale_writer_withholds_a_candidate_the_server_has_not_reached() -> Result<()> {
    let chain = main_chain();
    let tip = block_of(&chain, TIP)?;
    let candidate = BlockId::new(BlockHeight::new(TIP + 2), BlockHash::from_bytes([7; 32]));
    let replacement = block_of(&chain.clone().extend_blocks(2), TIP + 2)?;
    // A reader behind a stale writer has nothing to catch up to.
    for freshness in [
        attested(
            ChainFreshnessState::Disconnected,
            Duration::from_secs(1),
            None,
        ),
        attested(
            ChainFreshnessState::AwaitingReplacement,
            Duration::from_secs(1),
            None,
        ),
        attested(
            ChainFreshnessState::Current,
            Duration::from_secs(25),
            Some(tip),
        ),
        // An expired attestation shows no replacement either.
        attested(
            ChainFreshnessState::Current,
            Duration::from_secs(25),
            Some(replacement),
        ),
        ChainFreshness::unknown(),
    ] {
        let index = AttestedReader::spawn(&chain, freshness).await?;
        assert_eq!(
            index.confirm_current(candidate).await?,
            TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness }),
            "freshness {freshness:?}"
        );
    }

    // A server that relays no attestation confirms nothing, even above its
    // tip.
    let (index, _) = AttestedReader::spawn_scripted(&chain, None, true).await?;
    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::StaleWriter {
            freshness: ChainFreshness::unknown()
        })
    );
    Ok(())
}

#[tokio::test]
async fn a_writer_confirmation_below_the_candidate_leaves_it_unconfirmed() -> Result<()> {
    let chain = main_chain();
    let confirmed = block_of(&chain, TIP - 3)?;
    let index = AttestedReader::spawn(
        &chain,
        attested(
            ChainFreshnessState::CatchingUp,
            Duration::from_secs(1),
            Some(confirmed),
        ),
    )
    .await?;

    assert_eq!(
        index.confirm_current(block_of(&chain, TIP)?).await?,
        TipConfirmation::Withheld(WithholdReason::Unconfirmed { confirmed })
    );
    Ok(())
}

#[tokio::test]
async fn a_server_that_reaches_the_candidate_between_reads_confirms_it() -> Result<()> {
    let chain = main_chain();
    let tip = block_of(&chain, TIP)?;
    let freshness = attested(
        ChainFreshnessState::Current,
        Duration::from_secs(1),
        Some(tip),
    );

    let reader = AttestedReader::new(&chain, Some(freshness), true)?;
    reader.unpinned_misses.store(1, Ordering::SeqCst);
    let index = reader.serve().await?;
    assert!(matches!(
        index.confirm_current(tip).await?,
        TipConfirmation::Current(confirmation) if confirmation.tip() == tip
    ));

    // A tip at the candidate's height with no block there is an error, not
    // a reason to withhold.
    let reader = AttestedReader::new(&chain, Some(freshness), true)?;
    reader.unpinned_misses.store(2, Ordering::SeqCst);
    let index = reader.serve().await?;
    assert!(matches!(
        index.confirm_current(tip).await,
        Err(IndexerError::NotFound { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn a_second_read_that_never_answers_withholds_the_candidate_when_the_attestation_expires()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 4)?;
    // The attestation has one second left, enough for both reads to reach
    // the server, and the pinned read that shows the candidate under the
    // writer's confirmation does not answer.
    let freshness = attested(
        ChainFreshnessState::CatchingUp,
        Duration::from_secs(19),
        Some(block_of(&chain, TIP - 2)?),
    );
    let mut reader = AttestedReader::new(&chain, Some(freshness), true)?;
    reader.pinned_delay = Duration::from_secs(3_600);
    let pinned_reads = Arc::clone(&reader.pinned_reads);
    let index = reader.serve().await?;

    let confirmation =
        tokio::time::timeout(Duration::from_secs(10), index.confirm_current(candidate))
            .await
            .map_err(|_| eyre!("the check outlived the attestation"))??;
    assert_eq!(
        confirmation,
        TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness })
    );
    assert_eq!(pinned_reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_writer_that_stops_confirming_during_the_second_read_withholds_the_candidate()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 4)?;
    let freshness = attested(
        ChainFreshnessState::CatchingUp,
        Duration::from_secs(1),
        Some(block_of(&chain, TIP - 2)?),
    );
    // The reader still serves the first read's epoch, but by the pinned read
    // its writer saw the node switch branches, or lost the node.
    for latest in [
        attested(
            ChainFreshnessState::AwaitingReplacement,
            Duration::from_millis(100),
            None,
        ),
        attested(
            ChainFreshnessState::Disconnected,
            Duration::from_millis(100),
            None,
        ),
    ] {
        let mut reader = AttestedReader::new(&chain, Some(freshness), true)?;
        reader.pinned_freshness = Some(latest);
        let pinned_reads = Arc::clone(&reader.pinned_reads);
        let index = reader.serve().await?;
        assert_eq!(
            index.confirm_current(candidate).await?,
            TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness: latest }),
            "latest {latest:?}"
        );
        assert_eq!(pinned_reads.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
async fn a_writer_confirmation_that_moves_during_the_second_read_leaves_the_candidate_unconfirmed()
-> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 4)?;
    let freshness = attested(
        ChainFreshnessState::CatchingUp,
        Duration::from_secs(1),
        Some(block_of(&chain, TIP - 2)?),
    );
    // By the pinned read, the writer confirmed a block on another branch.
    let moved = block_of(
        &chain.fork_at(BlockHeight::new(TIP - 3))?.extend_blocks(3),
        TIP - 1,
    )?;
    let mut reader = AttestedReader::new(&chain, Some(freshness), true)?;
    reader.pinned_freshness = Some(attested(
        ChainFreshnessState::Current,
        Duration::from_millis(100),
        Some(moved),
    ));
    let index = reader.serve().await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::Unconfirmed { confirmed: moved })
    );
    Ok(())
}

#[tokio::test]
async fn a_first_read_that_outlasts_the_attestation_withholds_the_candidate_at_once() -> Result<()>
{
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 4)?;
    // The confirmation would need a second read, but the attestation expires
    // during the first.
    let freshness = attested(
        ChainFreshnessState::CatchingUp,
        Duration::from_millis(19_800),
        Some(block_of(&chain, TIP - 2)?),
    );
    let mut reader = AttestedReader::new(&chain, Some(freshness), true)?;
    reader.unpinned_delay = Duration::from_millis(600);
    let pinned_reads = Arc::clone(&reader.pinned_reads);
    let index = reader.serve().await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness })
    );
    assert_eq!(pinned_reads.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn a_second_read_that_outlasts_the_attestation_names_no_replacement() -> Result<()> {
    let chain = main_chain();
    let candidate = block_of(&chain, TIP - 2)?;
    let winner = chain.fork_at(BlockHeight::new(TIP - 2))?.extend_blocks(3);
    // The second read would show the writer confirmed the winning branch,
    // but the attestation expires a second later, before it answers.
    let freshness = attested(
        ChainFreshnessState::Current,
        Duration::from_secs(19),
        Some(block_of(&winner, TIP - 1)?),
    );
    let mut reader = AttestedReader::new(&winner, Some(freshness), true)?;
    reader.pinned_delay = Duration::from_secs(3);
    let pinned_reads = Arc::clone(&reader.pinned_reads);
    let index = reader.serve().await?;

    assert_eq!(
        index.confirm_current(candidate).await?,
        TipConfirmation::Withheld(WithholdReason::StaleWriter { freshness })
    );
    assert_eq!(pinned_reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_server_without_the_required_capabilities_cannot_run_the_check() -> Result<()> {
    let endpoint = super::spawn_malformed_event_service::<
        chain::ChainEventsRequest,
        chain::ChainEventEnvelope,
    >(
        "/zinder.v1.chain.ChainIndex/ChainEvents",
        Vec::new(),
        WalletRevision::WithCapabilities(
            zinder_proto::CONTRACT_REVISION,
            &[CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1],
        ),
    )
    .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;

    let tip = block_of(&main_chain(), TIP)?;
    assert!(matches!(
        index.confirm_current(tip).await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    Ok(())
}
