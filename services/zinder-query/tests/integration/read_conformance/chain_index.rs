//! `ChainIndex` conformance cases, served over gRPC from a canonical reader
//! alone.
//!
//! These cases exercise a canonical reader without a wallet projection.
//! A request pinned to a replaced epoch must follow the engine's
//! [`ReaderHarness::REPLACED_FENCE`] policy.
//! The listener here has no live mempool; `postgres::chain_index_mempool`
//! serves a `PostgreSQL` listener's mempool reads from the writer's tables.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use eyre::{ensure, eyre};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{
    Code, Status,
    transport::{Channel, Server},
};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, BlockId, NetworkUpgradeActivations, ShieldedProtocol, SubtreeRootHash,
    SubtreeRootIndex,
    wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex},
};
use zinder_proto::{
    capabilities,
    v1::{
        chain::{self, chain_index_client::ChainIndexClient},
        wallet,
    },
};
use zinder_query::{
    CanonicalReader, EpochPinRetention, NativeIndexGrpcAdapter, WalletEndpointMetadata,
    WalletServingPairSlot, WalletServingPairUpdater, WalletServingQuery, WalletServingReadPair,
};
use zinder_store::{
    CanonicalBuildSubtreeRoot, CanonicalReorgPolicy, ChainEventStreamFamily, RawBlobRetention,
};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, NativeIndexClients, sample_regtest_upgrade_activations,
};

use super::{
    ReaderHarness, ReplacedFence, ScheduleRevisionHarness,
    canonical::{
        MANY_EVENTS, MINED_HEIGHT, TIP, block_id, chain, chain_completing_subtrees,
        chain_with_mined_transaction, committed_range, fixture_block, with_coinbases,
    },
};

/// Height of the last settled block of the published baseline.
const SETTLED: u32 = 2;

/// `ServerInfo` reports the served chain's window even when the endpoint
/// metadata still carries its default.
pub(crate) async fn server_info_reports_the_served_reorg_window<H: ReaderHarness>()
-> eyre::Result<()> {
    const ADMITTED_WINDOW: u32 = 2_000;
    ensure!(WalletEndpointMetadata::default().reorg_window_blocks < ADMITTED_WINDOW);
    let chain = chain(RawBlobRetention::None);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(SETTLED))
            .with_reorg_policy(CanonicalReorgPolicy::new(ADMITTED_WINDOW)?),
        &sample_regtest_upgrade_activations(),
    )?;
    let mut endpoint = ChainIndexEndpoint::serve(&mut harness).await?;

    let server_info = endpoint
        .clients
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await?
        .into_inner()
        .info
        .ok_or_else(|| eyre!("ServerInfo omitted its information"))?;
    assert_eq!(server_info.reorg_window_blocks, ADMITTED_WINDOW);
    endpoint.shut_down().await
}

pub(crate) async fn a_canonical_only_listener_advertises_no_wallet_or_mempool_reads<
    H: ReaderHarness,
>() -> eyre::Result<()> {
    let (_harness, _chain, mut endpoint) = published::<H>().await?;

    let server_info = endpoint
        .clients
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await?
        .into_inner();
    let advertised = server_info
        .info
        .and_then(|server_info| server_info.common)
        .ok_or_else(|| eyre!("ServerInfo omitted its common information"))?
        .capabilities;
    for capability in &advertised {
        ensure!(
            capability.starts_with("chain."),
            "a ChainIndex listener advertised {capability}"
        );
    }
    for served in [
        capabilities::CHAIN_READ_SERVER_INFO_V1,
        capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V1,
        capabilities::CHAIN_READ_TREE_STATE_AT_HEIGHT_V1,
        capabilities::CHAIN_EVENTS_CHAIN_V1,
        capabilities::CHAIN_EVENTS_RESUME_POINT_V1,
    ] {
        ensure!(
            advertised.iter().any(|capability| capability == served),
            "a ChainIndex listener must advertise {served}, got {advertised:?}"
        );
    }
    for mempool_read in [
        capabilities::CHAIN_READ_TRANSACTION_STATUS_V1,
        capabilities::CHAIN_SNAPSHOT_MEMPOOL_V1,
        capabilities::CHAIN_EVENTS_MEMPOOL_V1,
    ] {
        ensure!(
            !advertised
                .iter()
                .any(|capability| capability == mempool_read),
            "a listener without a live mempool advertised {mempool_read}"
        );
    }

    let mempool = endpoint
        .clients
        .chain
        .mempool_snapshot(chain::MempoolSnapshotRequest {
            max_entries: 1,
            from_cursor: Vec::new(),
        })
        .await
        .err()
        .ok_or_else(|| eyre!("a listener without a live mempool answered MempoolSnapshot"))?;
    assert_eq!(mempool.code(), Code::FailedPrecondition, "{mempool:?}");
    let wallet = endpoint
        .clients
        .wallet
        .transparent_address_balances(wallet::TransparentAddressBalancesRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("a ChainIndex listener answered WalletIndex"))?;
    assert_eq!(wallet.code(), Code::Unimplemented, "{wallet:?}");
    endpoint.shut_down().await
}

pub(crate) async fn chain_index_reads_answer_from_the_served_fence<H: ReaderHarness>()
-> eyre::Result<()> {
    let (_harness, chain, mut endpoint) = published::<H>().await?;
    let chain = &chain;
    let tip = block_id(chain, TIP)?;

    let visible = endpoint
        .clients
        .chain
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner();
    assert_eq!(block_id_of(visible.visible_tip_block)?, tip);
    let served_epoch = chain_epoch_of(visible.chain_view)?;
    let settled = endpoint
        .clients
        .chain
        .settled_tip_block(chain::SettledTipBlockRequest::default())
        .await?
        .into_inner();
    assert_eq!(
        block_id_of(settled.settled_tip_block)?,
        block_id(chain, SETTLED)?
    );

    let middle = block_id(chain, 3)?;
    let by_hash = endpoint
        .clients
        .chain
        .block_id_by_selector(chain::BlockSelectorRequest {
            include_consensus_header: false,
            selector: Some(chain::BlockSelector {
                selector: Some(chain::block_selector::Selector::Hash(
                    encode_rpc_block_hash_hex(middle.hash),
                )),
            }),
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    assert_eq!(block_id_of(by_hash.block_id)?, middle);
    let block = endpoint
        .clients
        .chain
        .compact_block(chain::CompactBlockRequest {
            height: middle.height.value(),
            at_epoch_id: Some(served_epoch.chain_epoch_id),
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    assert_eq!(chain_epoch_of(block.chain_view)?, served_epoch);
    assert_eq!(
        block
            .compact_block
            .map(|block| (block.height, block.block_hash)),
        Some((
            middle.height.value(),
            encode_rpc_block_hash_hex(middle.hash)
        ))
    );

    assert_eq!(
        compact_range_heights(&mut endpoint.clients, 1, TIP).await?,
        (1..=TIP).collect::<Vec<_>>()
    );
    assert_eq!(
        compact_range_heights(&mut endpoint.clients, TIP, 1).await?,
        (1..=TIP).rev().collect::<Vec<_>>()
    );
    endpoint.shut_down().await
}

pub(crate) async fn chain_events_stream_the_reader_history<H: ReaderHarness>() -> eyre::Result<()> {
    let (mut harness, _chain, mut endpoint) = published::<H>().await?;
    let reader = harness.canonical_reader()?;
    for (family, wire_family) in [
        (
            ChainEventStreamFamily::Visible,
            chain::ChainEventStreamFamily::Visible,
        ),
        (
            ChainEventStreamFamily::Settled,
            chain::ChainEventStreamFamily::Settled,
        ),
    ] {
        let history = reader
            .wallet_chain_event_history(None, family, MANY_EVENTS)
            .await?;
        let first = history
            .first()
            .ok_or_else(|| eyre!("the baseline records a {family:?} event"))?;
        let envelope = first_streamed_event(&mut endpoint.clients, wire_family).await?;

        assert_eq!(envelope.event_sequence, first.event_sequence, "{family:?}");
        let Some(chain::chain_event_envelope::Event::ChainCommitted(committed)) = envelope.event
        else {
            return Err(eyre!("the first {family:?} event must commit the baseline"));
        };
        let committed = committed
            .committed
            .ok_or_else(|| eyre!("a commit event omitted its range"))?;
        let expected = committed_range(first)?;
        assert_eq!(
            (committed.start_height, committed.end_height),
            (expected.start.value(), expected.end.value()),
            "{family:?}"
        );
    }
    drop(reader);
    endpoint.shut_down().await
}

/// `ChainEventsResumePoint` answers with the epoch, family tip, cursor, and
/// lineage of the reader the listener serves.
pub(crate) async fn chain_events_resume_point_answers_from_the_served_fence<H: ReaderHarness>()
-> eyre::Result<()> {
    let (mut harness, _chain, mut endpoint) = published::<H>().await?;
    let reader = harness.canonical_reader()?;
    for (family, wire_family) in [
        (
            ChainEventStreamFamily::Visible,
            chain::ChainEventStreamFamily::Visible,
        ),
        (
            ChainEventStreamFamily::Settled,
            chain::ChainEventStreamFamily::Settled,
        ),
    ] {
        let expected = reader.wallet_chain_event_resume_point(family).await?;
        let response = endpoint
            .clients
            .chain
            .chain_events_resume_point(chain::ChainEventsResumePointRequest {
                family: wire_family.into(),
            })
            .await?
            .into_inner();
        let chain_epoch = chain_epoch_of(response.chain_view)?;
        assert_eq!(chain_epoch.chain_epoch_id, expected.chain_epoch.id.value());
        assert_eq!(block_id_of(response.through_block)?, expected.through_block);
        assert_eq!(response.resume_cursor, expected.resume_cursor.as_bytes());
        assert_eq!(
            response.store_lineage_id,
            expected.store_lineage_id.as_bytes()
        );
    }
    drop(reader);
    endpoint.shut_down().await
}

/// A `ChainEvents` cursor from another store of the engine is refused with
/// `STORE_REPLACED`, which tells the caller to rebuild.
pub(crate) async fn a_replaced_store_cursor_is_refused_as_store_replaced<H: ReaderHarness>()
-> eyre::Result<()> {
    let (_original, _chain, mut original_endpoint) = published::<H>().await?;
    let (_rebuilt, _rebuilt_chain, mut rebuilt_endpoint) = published::<H>().await?;
    let point = original_endpoint
        .clients
        .chain
        .chain_events_resume_point(chain::ChainEventsResumePointRequest {
            family: chain::ChainEventStreamFamily::Settled.into(),
        })
        .await?
        .into_inner();
    let opened = rebuilt_endpoint
        .clients
        .chain
        .chain_events(chain::ChainEventsRequest {
            start: Some(chain::EventStreamStart {
                position: Some(chain::event_stream_start::Position::AfterCursor(
                    point.resume_cursor,
                )),
            }),
            family: chain::ChainEventStreamFamily::Settled.into(),
        })
        .await;
    // A server may refuse the cursor when the stream opens or as its first item.
    let refusal = match opened {
        Err(refusal) => refusal,
        Ok(response) => match response.into_inner().message().await {
            Err(refusal) => refusal,
            Ok(message) => {
                return Err(eyre!(
                    "a cursor from a replaced store must be refused, got {message:?}"
                ));
            }
        },
    };
    assert_eq!(refusal.code(), Code::FailedPrecondition, "{refusal:?}");
    assert_eq!(
        refusal
            .get_details_error_info()
            .map(|error_info| error_info.reason),
        Some("STORE_REPLACED".to_owned()),
        "{refusal:?}"
    );
    original_endpoint.shut_down().await?;
    rebuilt_endpoint.shut_down().await
}

pub(crate) async fn a_pin_on_a_replaced_epoch_answers_from_its_chain_or_is_refused<
    H: ReaderHarness,
>() -> eyre::Result<()> {
    // Each tip read is once the first read at the pin after the reorg.
    for first_tip in [TipRead::Visible, TipRead::Settled] {
        pin_on_a_replaced_epoch::<H>(first_tip).await?;
    }
    Ok(())
}

async fn pin_on_a_replaced_epoch<H: ReaderHarness>(first_tip: TipRead) -> eyre::Result<()> {
    let ReplaceableChain {
        mut harness,
        chain,
        replacement,
        mut endpoint,
        pinned,
    } = ReplaceableChain::<H>::serve().await?;
    let pinned_read = PinnedRead::new(&chain, &pinned)?;
    harness.replace_live_blocks(&replacement, pinned_read.height)?;
    // The reorg is committed but its epoch is not published yet. A tip read
    // that comes first refuses the pin exactly when a block read does, as no
    // earlier read has found the reorg for it.
    let refuses_pin = matches!(H::REPLACED_FENCE, ReplacedFence::Invalidated);
    assert_eq!(
        pinned_read
            .tip_keeps_or_refuses(
                &mut endpoint.clients,
                first_tip,
                None,
                Some(pinned_read.pin.clone())
            )
            .await?,
        refuses_pin,
        "first {first_tip:?} read after replacement"
    );
    assert_eq!(
        pinned_read.keeps_or_refuses(&mut endpoint.clients).await?,
        refuses_pin
    );
    pinned_read
        .tips_keep_or_refuse(&mut endpoint.clients, refuses_pin)
        .await?;
    // Once a read has found the pinned chain replaced, an unpinned tip read
    // waits for the replacement rather than name the replaced epoch.
    let mut unpinned_client = endpoint.clients.chain.clone();
    let unpinned = tokio::spawn(async move {
        unpinned_client
            .visible_tip_block(chain::VisibleTipBlockRequest::default())
            .await
            .map(|response| response.into_inner().chain_view)
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    endpoint.publish(&mut harness)?;
    let unpinned = chain_epoch_of(unpinned.await??)?;
    ensure!(
        !refuses_pin || unpinned.chain_epoch_id > pinned.chain_epoch_id,
        "an unpinned tip read named the replaced epoch {}",
        unpinned.chain_epoch_id
    );

    let replaced = block_id(&replacement, REPLACED)?;
    let current = compact_block_at(&mut endpoint.clients, pinned_read.height, None).await?;
    assert!(chain_epoch_of(current.chain_view)?.chain_epoch_id > pinned.chain_epoch_id);
    assert_eq!(served_block_id(current.compact_block)?, replaced);

    // Once a read has found the pinned chain replaced, no read answers the
    // pin from that epoch's cached tips.
    assert_eq!(
        pinned_read.keeps_or_refuses(&mut endpoint.clients).await?,
        refuses_pin
    );
    pinned_read
        .tips_keep_or_refuse(&mut endpoint.clients, refuses_pin)
        .await?;
    endpoint.shut_down().await
}

/// A tree-state read pinned to an epoch a reorg replaced answers as a block
/// read at the pin does, even when an earlier read at the pin left its
/// answer cached.
pub(crate) async fn a_cached_tree_state_at_a_replaced_pin_answers_as_a_block_read<
    H: ReaderHarness,
>() -> eyre::Result<()> {
    for read in [
        TreeStateRead::LatestCheckpoint,
        TreeStateRead::AtHeight(TIP),
        TreeStateRead::AtHeight(SETTLED),
    ] {
        cached_tree_state_at_a_replaced_pin::<H>(read).await?;
    }
    Ok(())
}

async fn cached_tree_state_at_a_replaced_pin<H: ReaderHarness>(
    read: TreeStateRead,
) -> eyre::Result<()> {
    let ReplaceableChain {
        mut harness,
        chain,
        replacement,
        mut endpoint,
        pinned,
    } = ReplaceableChain::<H>::serve().await?;
    let pinned_read = PinnedRead::new(&chain, &pinned)?;
    let cached = read
        .at(&mut endpoint.clients.chain, &pinned_read.pin)
        .await?;
    assert_eq!(
        chain_epoch_of(cached.chain_view.clone())?,
        pinned,
        "{read:?}"
    );

    harness.replace_live_blocks(&replacement, pinned_read.height)?;
    // The reorg is committed but its epoch is not published yet, so the
    // pair that cached the answer still serves the pin.
    let tree_state_refused = match read.at(&mut endpoint.clients.chain, &pinned_read.pin).await {
        Ok(kept) => {
            assert_eq!(kept, cached, "{read:?}");
            false
        }
        Err(refusal) => {
            assert_pin_unavailable(&refusal);
            true
        }
    };
    let refuses_pin = matches!(H::REPLACED_FENCE, ReplacedFence::Invalidated);
    assert_eq!(tree_state_refused, refuses_pin, "cached {read:?}");
    assert_eq!(
        pinned_read.keeps_or_refuses(&mut endpoint.clients).await?,
        refuses_pin
    );
    endpoint.shut_down().await
}

/// An unpinned cached tree state above the settled tip follows a reorg.
///
/// On an engine whose readers lose a replaced tip, the read answers from the
/// replacement once a reorg replaced the served chain, while a settled height
/// keeps answering from the cache at once.
pub(crate) async fn an_unpinned_cached_unsettled_tree_state_follows_a_reorg<H: ReaderHarness>()
-> eyre::Result<()> {
    let ReplaceableChain {
        mut harness,
        replacement,
        mut endpoint,
        pinned,
        ..
    } = ReplaceableChain::<H>::serve().await?;
    let unsettled = [
        TreeStateRead::LatestCheckpoint,
        TreeStateRead::AtHeight(TIP),
    ];
    let mut cached = Vec::new();
    for read in unsettled {
        cached.push(read.unpinned(&mut endpoint.clients.chain).await?);
    }
    let settled = TreeStateRead::AtHeight(SETTLED);
    let cached_settled = settled.unpinned(&mut endpoint.clients.chain).await?;
    assert_eq!(chain_epoch_of(cached_settled.chain_view.clone())?, pinned);

    harness.replace_live_blocks(&replacement, BlockHeight::new(REPLACED))?;
    // The reorg is committed but its epoch is not published yet. No reorg
    // replaces a settled block, so the cached answer stays valid.
    let kept = tokio::time::timeout(
        Duration::from_secs(1),
        settled.unpinned(&mut endpoint.clients.chain),
    )
    .await??;
    assert_eq!(kept, cached_settled);

    let answers = unsettled.map(|read| {
        let mut client = endpoint.clients.chain.clone();
        tokio::spawn(async move { read.unpinned(&mut client).await })
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    endpoint.publish(&mut harness)?;
    let replaced_tip = block_id(&replacement, TIP)?;
    let follows_reorg = matches!(H::REPLACED_FENCE, ReplacedFence::Invalidated);
    for ((read, answer), cached) in unsettled.into_iter().zip(answers).zip(cached) {
        let answer = answer.await??;
        if follows_reorg {
            assert!(
                chain_epoch_of(answer.chain_view.clone())?.chain_epoch_id > pinned.chain_epoch_id,
                "{read:?} answered from the replaced epoch"
            );
            assert_eq!(
                (answer.height, answer.block_hash),
                (TIP, encode_rpc_block_hash_hex(replaced_tip.hash)),
                "{read:?}"
            );
        } else {
            assert_eq!(answer, cached, "{read:?}");
        }
    }
    endpoint.shut_down().await
}

/// A subtree-root read pinned to an epoch a reorg replaced answers as a
/// block read at the pin does, even when it starts past every completed
/// subtree and so reads no roots.
pub(crate) async fn an_empty_subtree_root_read_at_a_replaced_pin_answers_as_a_block_read<
    H: ReaderHarness,
>() -> eyre::Result<()> {
    let ReplaceableChain {
        mut harness,
        chain,
        replacement,
        mut endpoint,
        pinned,
    } = ReplaceableChain::<H>::serve().await?;
    let pinned_read = PinnedRead::new(&chain, &pinned)?;
    harness.replace_live_blocks(&replacement, pinned_read.height)?;
    // The reorg is committed but its epoch is not published yet, and this
    // is the first read at the pin since.
    let roots = endpoint
        .clients
        .chain
        .subtree_roots(chain::SubtreeRootsRequest {
            shielded_protocol: chain::ShieldedProtocol::Sapling.into(),
            start_index: 0,
            max_entries: 1,
            at_epoch_id: None,
            at_visible_tip: Some(pinned_read.pin.clone()),
        })
        .await;
    let roots_refused = match roots {
        Ok(kept) => {
            let kept = kept.into_inner();
            assert_eq!(chain_epoch_of(kept.chain_view)?, pinned);
            assert!(kept.subtree_roots.is_empty(), "{:?}", kept.subtree_roots);
            false
        }
        Err(refusal) => {
            assert_pin_unavailable(&refusal);
            true
        }
    };
    let refuses_pin = matches!(H::REPLACED_FENCE, ReplacedFence::Invalidated);
    assert_eq!(roots_refused, refuses_pin, "empty subtree-root read");
    assert_eq!(
        pinned_read.keeps_or_refuses(&mut endpoint.clients).await?,
        refuses_pin
    );
    endpoint.shut_down().await
}

/// Height of the first block a reorg of [`ReplaceableChain`] replaces.
const REPLACED: u32 = SETTLED + 1;

/// A served chain whose blocks from [`REPLACED`] a reorg can replace, and
/// the epoch a client pinned before the reorg.
///
/// The harness is kept because an engine may release the store when its
/// harness drops.
struct ReplaceableChain<H> {
    harness: H,
    chain: ChainFixture,
    replacement: ChainFixture,
    endpoint: ChainIndexEndpoint,
    pinned: chain::ChainEpoch,
}

impl<H: ReaderHarness> ReplaceableChain<H> {
    async fn serve() -> eyre::Result<Self> {
        // The writer archives each block a reorg displaces, which must start
        // with a coinbase.
        let chain = with_coinbases(chain(RawBlobRetention::None), REPLACED..=TIP)?;
        let replacement = chain
            .fork_at(BlockHeight::new(REPLACED))?
            .extend_blocks(TIP - SETTLED);
        let mut harness = H::publish(
            &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
            &sample_regtest_upgrade_activations(),
        )?;
        let mut endpoint = ChainIndexEndpoint::serve(&mut harness).await?;
        let pinned = chain_epoch_of(
            endpoint
                .clients
                .chain
                .visible_tip_block(chain::VisibleTipBlockRequest::default())
                .await?
                .into_inner()
                .chain_view,
        )?;
        Ok(Self {
            harness,
            chain,
            replacement,
            endpoint,
            pinned,
        })
    }
}

/// A `ChainIndex` tree-state read.
#[derive(Clone, Copy, Debug)]
enum TreeStateRead {
    LatestCheckpoint,
    AtHeight(u32),
}

impl TreeStateRead {
    async fn unpinned(
        self,
        clients: &mut ChainIndexClient<Channel>,
    ) -> Result<chain::TreeStateResponse, Status> {
        match self {
            Self::LatestCheckpoint => clients
                .latest_tree_state_checkpoint(chain::LatestTreeStateCheckpointRequest::default())
                .await,
            Self::AtHeight(height) => {
                clients
                    .tree_state_at_height(chain::TreeStateAtHeightRequest {
                        height,
                        at_epoch_id: None,
                        at_visible_tip: None,
                    })
                    .await
            }
        }
        .map(tonic::Response::into_inner)
    }

    async fn at(
        self,
        clients: &mut ChainIndexClient<Channel>,
        pin: &chain::BlockTip,
    ) -> Result<chain::TreeStateResponse, Status> {
        let at_visible_tip = Some(pin.clone());
        match self {
            Self::LatestCheckpoint => {
                clients
                    .latest_tree_state_checkpoint(chain::LatestTreeStateCheckpointRequest {
                        at_epoch_id: None,
                        at_visible_tip,
                    })
                    .await
            }
            Self::AtHeight(height) => {
                clients
                    .tree_state_at_height(chain::TreeStateAtHeightRequest {
                        height,
                        at_epoch_id: None,
                        at_visible_tip,
                    })
                    .await
            }
        }
        .map(tonic::Response::into_inner)
    }
}

/// A compact-block read pinned to an epoch a reorg replaced.
struct PinnedRead<'a> {
    height: BlockHeight,
    pin: chain::BlockTip,
    pinned: &'a chain::ChainEpoch,
    displaced: BlockId,
}

impl<'a> PinnedRead<'a> {
    /// The block read at [`REPLACED`] on `chain`, pinned to its visible tip.
    fn new(chain: &ChainFixture, pinned: &'a chain::ChainEpoch) -> eyre::Result<Self> {
        Ok(Self {
            height: BlockHeight::new(REPLACED),
            pin: pinned
                .visible_tip
                .clone()
                .ok_or_else(|| eyre!("the served epoch omitted its visible tip"))?,
            pinned,
            displaced: block_id(chain, REPLACED)?,
        })
    }

    /// Checks that the read answers from the pinned chain, or fails with
    /// `CHAIN_EPOCH_PIN_UNAVAILABLE`, at once, and returns whether it failed.
    async fn keeps_or_refuses(&self, clients: &mut NativeIndexClients) -> eyre::Result<bool> {
        let read = compact_block_at(clients, self.height, Some(self.pin.clone()));
        match tokio::time::timeout(Duration::from_secs(1), read).await? {
            Ok(kept) => {
                assert_eq!(&chain_epoch_of(kept.chain_view)?, self.pinned);
                assert_eq!(served_block_id(kept.compact_block)?, self.displaced);
                Ok(false)
            }
            Err(refusal) => {
                assert_pin_unavailable(&refusal);
                Ok(true)
            }
        }
    }

    /// Checks that the visible and settled tips at the pin answer from the
    /// pinned epoch, or, when `refused`, fail as a block read at the pin did.
    async fn tips_keep_or_refuse(
        &self,
        clients: &mut NativeIndexClients,
        refused: bool,
    ) -> eyre::Result<()> {
        let epoch = Some(self.pinned.chain_epoch_id);
        for tip in [TipRead::Visible, TipRead::Settled] {
            for (form, at_epoch_id, at_visible_tip) in [
                ("at_epoch_id", epoch, None),
                ("at_visible_tip", None, Some(self.pin.clone())),
                ("both", epoch, Some(self.pin.clone())),
            ] {
                assert_eq!(
                    self.tip_keeps_or_refuses(clients, tip, at_epoch_id, at_visible_tip)
                        .await?,
                    refused,
                    "{tip:?} with {form}"
                );
            }
        }
        Ok(())
    }

    /// Checks that the `tip` read answers from the pinned epoch, or fails
    /// with `CHAIN_EPOCH_PIN_UNAVAILABLE`, and returns whether it failed.
    async fn tip_keeps_or_refuses(
        &self,
        clients: &mut NativeIndexClients,
        tip: TipRead,
        at_epoch_id: Option<u64>,
        at_visible_tip: Option<chain::BlockTip>,
    ) -> eyre::Result<bool> {
        let answer = match tip {
            TipRead::Visible => clients
                .chain
                .visible_tip_block(chain::VisibleTipBlockRequest {
                    at_epoch_id,
                    at_visible_tip,
                })
                .await
                .map(|response| response.into_inner().chain_view),
            TipRead::Settled => clients
                .chain
                .settled_tip_block(chain::SettledTipBlockRequest {
                    at_epoch_id,
                    at_visible_tip,
                })
                .await
                .map(|response| response.into_inner().chain_view),
        };
        match answer {
            Ok(chain_view) => {
                assert_eq!(&chain_epoch_of(chain_view)?, self.pinned, "{tip:?}");
                Ok(false)
            }
            Err(refusal) => {
                assert_pin_unavailable(&refusal);
                Ok(true)
            }
        }
    }
}

/// A `ChainIndex` tip read.
#[derive(Clone, Copy, Debug)]
enum TipRead {
    Visible,
    Settled,
}

fn assert_pin_unavailable(refusal: &Status) {
    assert_eq!(refusal.code(), Code::FailedPrecondition, "{refusal:?}");
    assert_eq!(
        refusal
            .get_details_error_info()
            .map(|error_info| error_info.reason),
        Some("CHAIN_EPOCH_PIN_UNAVAILABLE".to_owned()),
        "{refusal:?}"
    );
}

/// Every `ChainIndex` read a canonical store answers alone answers from the
/// published chain.
///
/// `Transaction` falls back to the live mempool, so only a listener with one
/// serves it; the node reads need a node.
pub(crate) async fn every_stored_chain_read_answers_from_the_served_chain<H: ReaderHarness>()
-> eyre::Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let (chain, _mined) = chain_with_mined_transaction(RawBlobRetention::All)?;
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &activations,
    )?;
    let mut endpoint = ChainIndexEndpoint::serve(&mut harness).await?;
    let clients = &mut endpoint.clients.chain;

    assert_block_reads(clients, &chain).await?;
    assert_tree_state_reads(clients, &chain).await?;
    let schedule = clients
        .network_upgrade_activations(chain::NetworkUpgradeActivationsRequest {
            include_chain_view: true,
        })
        .await?
        .into_inner();
    let visible_tip = clients
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner();
    let schedule_view = schedule
        .chain_view
        .ok_or_else(|| eyre::eyre!("the upgrade schedule must carry its chain view"))?;
    assert_eq!(
        schedule_view.chain_epoch,
        visible_tip
            .chain_view
            .and_then(|chain_view| chain_view.chain_epoch),
        "the schedule states the epoch of the pair it was read from"
    );
    assert!(
        schedule_view.freshness.is_some(),
        "the schedule's chain view carries the writer's attestation"
    );
    let served_activations = schedule
        .activations
        .into_iter()
        .map(|activation| (activation.name, activation.activation_height))
        .collect::<Vec<_>>();
    assert_eq!(
        served_activations,
        activations
            .activations()
            .iter()
            .map(|activation| (
                activation.name.clone(),
                activation.activation_height.value()
            ))
            .collect::<Vec<_>>()
    );
    endpoint.shut_down().await
}

/// One `NetworkUpgradeActivations` answer pairs the table with the epoch of
/// the serving pair it was read from, across a writer-admitted schedule
/// revision that also advances the epoch.
pub(crate) async fn the_upgrade_schedule_is_served_with_the_epoch_that_admitted_it<
    H: ScheduleRevisionHarness,
>() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let original = sample_regtest_upgrade_activations();
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP - 1))
            .with_settled_tip(BlockHeight::new(SETTLED)),
        &original,
    )?;
    let mut endpoint = ChainIndexEndpoint::serve(&mut harness).await?;
    let (before_activations, before_view) = served_schedule(&mut endpoint.clients).await?;
    let before_epoch = chain_epoch_of(Some(before_view))?;

    let revised = schedule_with_a_later_upgrade(&original)?;
    harness.admit_upgrade_schedule(&revised)?;
    harness.append_live_block(&chain, block_id(&chain, SETTLED)?)?;
    endpoint.publish(&mut harness)?;
    let (after_activations, after_view) = served_schedule(&mut endpoint.clients).await?;
    ensure!(
        after_view.freshness.is_some(),
        "the schedule's chain view carries the writer's attestation"
    );
    let after_epoch = chain_epoch_of(Some(after_view))?;

    assert_eq!(before_activations, schedule_rows(&original));
    assert_eq!(visible_tip_height(&before_epoch), Some(TIP - 1));
    assert_eq!(after_activations, schedule_rows(&revised));
    assert_eq!(visible_tip_height(&after_epoch), Some(TIP));
    assert_ne!(
        before_epoch.chain_epoch_id, after_epoch.chain_epoch_id,
        "the revision is served with the epoch that followed it"
    );
    endpoint.shut_down().await
}

/// Reads `NetworkUpgradeActivations` as (name, height) rows and its view.
async fn served_schedule(
    clients: &mut NativeIndexClients,
) -> eyre::Result<(Vec<(String, u32)>, chain::ChainView)> {
    let response = clients
        .chain
        .network_upgrade_activations(chain::NetworkUpgradeActivationsRequest {
            include_chain_view: true,
        })
        .await?
        .into_inner();
    let chain_view = response
        .chain_view
        .ok_or_else(|| eyre!("the upgrade schedule must carry its chain view"))?;
    let rows = response
        .activations
        .into_iter()
        .map(|activation| (activation.name, activation.activation_height))
        .collect();
    Ok((rows, chain_view))
}

fn schedule_rows(activations: &NetworkUpgradeActivations) -> Vec<(String, u32)> {
    activations
        .activations()
        .iter()
        .map(|activation| {
            (
                activation.name.clone(),
                activation.activation_height.value(),
            )
        })
        .collect()
}

fn visible_tip_height(chain_epoch: &chain::ChainEpoch) -> Option<u32> {
    chain_epoch.visible_tip.as_ref().map(|tip| tip.height)
}

/// `activations` with its last upgrade, which activates above the served
/// tip, moved one block later.
fn schedule_with_a_later_upgrade(
    activations: &NetworkUpgradeActivations,
) -> eyre::Result<NetworkUpgradeActivations> {
    schedule_with_a_later_upgrade_above(activations, BlockHeight::new(TIP))
}

/// The schedule `activations` admits with its last upgrade, which activates
/// above `tip`, one block later: a revision a writer admits without moving
/// its tip.
pub(crate) fn schedule_with_a_later_upgrade_above(
    activations: &NetworkUpgradeActivations,
    tip: BlockHeight,
) -> eyre::Result<NetworkUpgradeActivations> {
    let mut entries = activations.activations().to_vec();
    let last = entries
        .last_mut()
        .filter(|upgrade| upgrade.activation_height > tip)
        .ok_or_else(|| eyre!("the schedule's last upgrade activates above the tip"))?;
    last.activation_height = last
        .activation_height
        .next()
        .ok_or_else(|| eyre!("the activation height cannot advance"))?;
    Ok(NetworkUpgradeActivations::new(
        activations.network(),
        entries,
    )?)
}

/// Every `ChainIndex` answer at the served epoch states the coverage of the
/// reader that answered it, the coverage `VisibleTipBlock` states.
pub(crate) async fn every_chain_index_answer_states_its_coverage<H: ReaderHarness>()
-> eyre::Result<()> {
    let (chain, _mined) = chain_with_mined_transaction(RawBlobRetention::All)?;
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let mut endpoint = ChainIndexEndpoint::serve(&mut harness).await?;
    let coverage = endpoint
        .clients
        .chain
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner()
        .chain_view
        .and_then(|chain_view| chain_view.coverage)
        .ok_or_else(|| eyre!("VisibleTipBlock stated no coverage"))?;

    let mut views = unary_answer_views(&mut endpoint.clients.chain).await?;
    views.extend(streamed_answer_views(&mut endpoint.clients).await?);
    for (method, chain_view) in views {
        assert_eq!(
            chain_view
                .and_then(|chain_view| chain_view.coverage)
                .as_ref(),
            Some(&coverage),
            "{method}"
        );
    }
    endpoint.shut_down().await
}

/// The chain view of each unary `ChainIndex` read that answers from storage.
async fn unary_answer_views(
    clients: &mut ChainIndexClient<Channel>,
) -> eyre::Result<Vec<(&'static str, Option<chain::ChainView>)>> {
    let selector = || chain::BlockSelectorRequest {
        include_consensus_header: false,
        selector: Some(chain::BlockSelector {
            selector: Some(chain::block_selector::Selector::Height(MINED_HEIGHT)),
        }),
        at_epoch_id: None,
        at_visible_tip: None,
    };
    Ok(vec![
        (
            "SettledTipBlock",
            clients
                .settled_tip_block(chain::SettledTipBlockRequest::default())
                .await?
                .into_inner()
                .chain_view,
        ),
        (
            "BlockIdBySelector",
            clients
                .block_id_by_selector(selector())
                .await?
                .into_inner()
                .chain_view,
        ),
        (
            "BlockHeaderBySelector",
            clients
                .block_header_by_selector(selector())
                .await?
                .into_inner()
                .chain_view,
        ),
        (
            "CompactBlock",
            compact_block_at_height(clients, MINED_HEIGHT).await?,
        ),
        (
            "FullBlock",
            clients
                .full_block(chain::FullBlockRequest {
                    height: MINED_HEIGHT,
                    at_epoch_id: None,
                    at_visible_tip: None,
                })
                .await?
                .into_inner()
                .chain_view,
        ),
        (
            "TreeStateAtHeight",
            clients
                .tree_state_at_height(chain::TreeStateAtHeightRequest {
                    height: TIP,
                    at_epoch_id: None,
                    at_visible_tip: None,
                })
                .await?
                .into_inner()
                .chain_view,
        ),
        (
            "LatestTreeStateCheckpoint",
            clients
                .latest_tree_state_checkpoint(chain::LatestTreeStateCheckpointRequest::default())
                .await?
                .into_inner()
                .chain_view,
        ),
    ])
}

async fn compact_block_at_height(
    clients: &mut ChainIndexClient<Channel>,
    height: u32,
) -> eyre::Result<Option<chain::ChainView>> {
    Ok(clients
        .compact_block(chain::CompactBlockRequest {
            height,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner()
        .chain_view)
}

/// The chain view of the first message of each `ChainIndex` stream that
/// answers from storage.
async fn streamed_answer_views(
    clients: &mut NativeIndexClients,
) -> eyre::Result<Vec<(&'static str, Option<chain::ChainView>)>> {
    let compact_header = clients
        .chain
        .compact_blocks_in_range(chain::CompactBlocksInRangeRequest {
            start_height: 1,
            end_height: TIP,
            ..chain::CompactBlocksInRangeRequest::default()
        })
        .await?
        .into_inner()
        .message()
        .await?
        .and_then(|chunk| {
            if let Some(chain::compact_blocks_in_range_chunk::Body::Header(chain_view)) = chunk.body
            {
                Some(chain_view)
            } else {
                None
            }
        });
    let nullifier_header = clients
        .chain
        .compact_nullifiers_in_range(chain::CompactNullifiersInRangeRequest {
            start_height: 1,
            end_height: TIP,
            ..chain::CompactNullifiersInRangeRequest::default()
        })
        .await?
        .into_inner()
        .message()
        .await?
        .and_then(|chunk| {
            if let Some(chain::compact_nullifiers_in_range_chunk::Body::Header(chain_view)) =
                chunk.body
            {
                Some(chain_view)
            } else {
                None
            }
        });
    let full_block = clients
        .chain
        .full_blocks_in_range(chain::FullBlocksInRangeRequest {
            start_height: 1,
            end_height: TIP,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner()
        .message()
        .await?
        .and_then(|chunk| chunk.chain_view);
    let mut views = vec![
        ("CompactBlocksInRange", compact_header),
        ("CompactNullifiersInRange", nullifier_header),
        ("FullBlocksInRange", full_block),
    ];
    for family in [
        chain::ChainEventStreamFamily::Visible,
        chain::ChainEventStreamFamily::Settled,
    ] {
        views.push((
            "ChainEvents",
            first_streamed_event(clients, family).await?.chain_view,
        ));
    }
    Ok(views)
}

/// Checks the header, full block, full-block range, and nullifier range
/// reads against `chain`.
async fn assert_block_reads(
    clients: &mut ChainIndexClient<Channel>,
    chain: &ChainFixture,
) -> eyre::Result<()> {
    let mined_block = fixture_block(chain, MINED_HEIGHT)?;
    let header = clients
        .block_header_by_selector(chain::BlockSelectorRequest {
            include_consensus_header: false,
            selector: Some(chain::BlockSelector {
                selector: Some(chain::block_selector::Selector::Height(MINED_HEIGHT)),
            }),
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner()
        .block_header
        .ok_or_else(|| eyre!("BlockHeaderBySelector omitted its header"))?;
    assert_eq!(
        block_id_of(header.block_id)?,
        BlockId::new(mined_block.height, mined_block.hash)
    );
    assert_eq!(
        header.previous_block_hash,
        encode_rpc_block_hash_hex(mined_block.parent_hash)
    );

    let full_block = clients
        .full_block(chain::FullBlockRequest {
            height: MINED_HEIGHT,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner()
        .full_block
        .ok_or_else(|| eyre!("FullBlock omitted its block"))?;
    assert_eq!(full_block.payload_bytes, mined_block.raw_block_bytes);
    let mut full_blocks = clients
        .full_blocks_in_range(chain::FullBlocksInRangeRequest {
            start_height: 1,
            end_height: TIP,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    let mut full_heights = Vec::new();
    while let Some(chunk) = full_blocks.message().await? {
        full_heights.extend(chunk.full_block.map(|block| block.height));
    }
    assert_eq!(full_heights, (1..=TIP).collect::<Vec<_>>());

    let mut nullifiers = clients
        .compact_nullifiers_in_range(chain::CompactNullifiersInRangeRequest {
            start_height: 1,
            end_height: TIP,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    let mut nullifier_heights = Vec::new();
    while let Some(chunk) = nullifiers.message().await? {
        if let Some(chain::compact_nullifiers_in_range_chunk::Body::Block(block)) = chunk.body {
            nullifier_heights.push(block.height);
        }
    }
    assert_eq!(nullifier_heights, (1..=TIP).collect::<Vec<_>>());
    Ok(())
}

/// Checks a stored and a replayed tree state, and the latest checkpoint,
/// against `chain`.
async fn assert_tree_state_reads(
    clients: &mut ChainIndexClient<Channel>,
    chain: &ChainFixture,
) -> eyre::Result<()> {
    let tip = block_id(chain, TIP)?;
    for expected in [tip, block_id(chain, TIP - 1)?] {
        let tree_state = clients
            .tree_state_at_height(chain::TreeStateAtHeightRequest {
                height: expected.height.value(),
                at_epoch_id: None,
                at_visible_tip: None,
            })
            .await?
            .into_inner();
        assert_eq!(
            (tree_state.height, tree_state.block_hash),
            (
                expected.height.value(),
                encode_rpc_block_hash_hex(expected.hash)
            )
        );
    }
    let latest = clients
        .latest_tree_state_checkpoint(chain::LatestTreeStateCheckpointRequest::default())
        .await?
        .into_inner();
    assert_eq!(
        (latest.height, latest.block_hash),
        (TIP, encode_rpc_block_hash_hex(tip.hash))
    );
    Ok(())
}

pub(crate) async fn subtree_roots_answer_the_completed_range_over_grpc<H: ReaderHarness>()
-> eyre::Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let (chain, completing_height) = chain_completing_subtrees(&activations)?;
    let completing_block = fixture_block(&chain, completing_height.value())?;
    let mut baseline = CanonicalBaseline::new(&chain);
    for (protocol, root_byte) in [
        (ShieldedProtocol::Sapling, 0x17),
        (ShieldedProtocol::Orchard, 0x18),
        (ShieldedProtocol::Ironwood, 0x19),
    ] {
        baseline = baseline.with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol,
            subtree_index: SubtreeRootIndex::new(0),
            root_hash: SubtreeRootHash::from_bytes([root_byte; 32]),
            completing_block_height: completing_height,
        });
    }
    let mut harness = H::publish(&baseline, &activations)?;
    let mut endpoint = ChainIndexEndpoint::serve(&mut harness).await?;

    let roots = endpoint
        .clients
        .chain
        .subtree_roots(chain::SubtreeRootsRequest {
            shielded_protocol: chain::ShieldedProtocol::Orchard.into(),
            start_index: 0,
            max_entries: 1,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner()
        .subtree_roots;
    let [root] = roots.as_slice() else {
        return Err(eyre!("one Orchard root must be served, got {roots:?}"));
    };
    assert_eq!(root.subtree_index, 0);
    assert_eq!(root.root_hash, vec![0x18; 32]);
    assert_eq!(root.completing_block_height, completing_height.value());
    assert_eq!(
        root.completing_block_hash,
        encode_rpc_block_hash_hex(completing_block.hash)
    );
    endpoint.shut_down().await
}

/// A gRPC listener that serves only `ChainIndex`, from one canonical reader
/// at a time.
struct ChainIndexEndpoint {
    clients: NativeIndexClients,
    updater: WalletServingPairUpdater,
    shutdown: CancellationToken,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl ChainIndexEndpoint {
    /// Serves `ChainIndex` from a reader `harness` opens at its current
    /// fence.
    async fn serve<H: ReaderHarness>(harness: &mut H) -> eyre::Result<Self> {
        let (slot, updater) = WalletServingPairSlot::with_updater(
            canonical_only_pair(harness)?,
            EpochPinRetention::default(),
        );
        let servers = NativeIndexGrpcAdapter::new(
            WalletServingQuery::chain_index_only(slot),
            WalletEndpointMetadata::default(),
        )
        .into_servers();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address: SocketAddr = listener.local_addr()?;
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(
            Server::builder()
                .add_service(servers.chain)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    shutdown.clone().cancelled_owned(),
                ),
        );
        let clients = NativeIndexClients::connect(format!("http://{address}")).await?;
        Ok(Self {
            clients,
            updater,
            shutdown,
            server,
        })
    }

    /// Serves a reader `harness` opens at its current fence, retaining the
    /// one it replaces for pinned requests.
    fn publish<H: ReaderHarness>(&self, harness: &mut H) -> eyre::Result<()> {
        self.updater.publish(canonical_only_pair(harness)?)?;
        Ok(())
    }

    /// Stops the listener, so it releases its readers before the harness
    /// that opened them drops.
    async fn shut_down(self) -> eyre::Result<()> {
        self.shutdown.cancel();
        drop(self.clients);
        self.server.await??;
        Ok(())
    }
}

/// Publishes a [`TIP`]-block chain settled at [`SETTLED`] and serves it.
///
/// The harness is returned beside the endpoint because an engine may release
/// the store when its harness drops.
async fn published<H: ReaderHarness>() -> eyre::Result<(H, ChainFixture, ChainIndexEndpoint)> {
    let chain = chain(RawBlobRetention::None);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let endpoint = ChainIndexEndpoint::serve(&mut harness).await?;
    Ok((harness, chain, endpoint))
}

fn canonical_only_pair<H: ReaderHarness>(
    harness: &mut H,
) -> eyre::Result<Arc<WalletServingReadPair>> {
    let reader: Arc<dyn CanonicalReader> = Arc::new(harness.canonical_reader()?);
    Ok(Arc::new(WalletServingReadPair::canonical_only(reader)?))
}

async fn compact_block_at(
    clients: &mut NativeIndexClients,
    height: BlockHeight,
    at_visible_tip: Option<chain::BlockTip>,
) -> Result<chain::CompactBlockResponse, Status> {
    clients
        .chain
        .compact_block(chain::CompactBlockRequest {
            height: height.value(),
            at_epoch_id: None,
            at_visible_tip,
        })
        .await
        .map(tonic::Response::into_inner)
}

/// Heights a `CompactBlocksInRange` stream from `start_height` to
/// `end_height` delivers, in delivery order.
async fn compact_range_heights(
    clients: &mut NativeIndexClients,
    start_height: u32,
    end_height: u32,
) -> eyre::Result<Vec<u32>> {
    let mut stream = clients
        .chain
        .compact_blocks_in_range(chain::CompactBlocksInRangeRequest {
            start_height,
            end_height,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    let mut heights = Vec::new();
    while let Some(chunk) = stream.message().await? {
        if let Some(chain::compact_blocks_in_range_chunk::Body::Item(block)) = chunk.body {
            heights.push(block.height);
        }
    }
    Ok(heights)
}

/// The first event a `ChainEvents` stream of `family` delivers from the
/// earliest retained event.
async fn first_streamed_event(
    clients: &mut NativeIndexClients,
    family: chain::ChainEventStreamFamily,
) -> eyre::Result<chain::ChainEventEnvelope> {
    let mut events = clients
        .chain
        .chain_events(chain::ChainEventsRequest {
            start: Some(chain::EventStreamStart {
                position: Some(chain::event_stream_start::Position::EarliestRetained(
                    chain::EarliestRetained {},
                )),
            }),
            family: family.into(),
        })
        .await?
        .into_inner();
    events
        .message()
        .await?
        .ok_or_else(|| eyre!("the {family:?} stream ended before its first event"))
}

fn chain_epoch_of(chain_view: Option<chain::ChainView>) -> eyre::Result<chain::ChainEpoch> {
    chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| eyre!("the response omitted its chain epoch"))
}

fn block_id_of(block_id: Option<chain::BlockId>) -> eyre::Result<BlockId> {
    let block_id = block_id.ok_or_else(|| eyre!("the response omitted its block"))?;
    Ok(BlockId::new(
        BlockHeight::new(block_id.height),
        decode_rpc_block_hash_hex(&block_id.block_hash)?,
    ))
}

fn served_block_id(block: Option<chain::CompactBlock>) -> eyre::Result<BlockId> {
    let block = block.ok_or_else(|| eyre!("the response omitted its compact block"))?;
    Ok(BlockId::new(
        BlockHeight::new(block.height),
        decode_rpc_block_hash_hex(&block.block_hash)?,
    ))
}
