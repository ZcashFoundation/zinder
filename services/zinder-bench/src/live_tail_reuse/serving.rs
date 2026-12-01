//! Two-generation secondary publishers, swappable wallet-serving query, and
//! supervised single-server lifecycle.

use std::{
    collections::VecDeque,
    net::SocketAddr,
    num::NonZeroU16,
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    task::JoinHandle,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use zinder_compat_lightwalletd::{
    LightwalletdGrpcAdapter, SharedMempoolSurface, SharedTipChangeWatcher, TipWait,
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockSelector, CanonicalHistoryBounds, ChainEpoch, ChainEpochId,
    ChainValuePoolsAtTip, Network, NetworkUpgradeActivations, RawTransactionBytes, StandardFee,
    SubtreeRootRange, TransactionBroadcastOutcome, TransactionId, TransparentAddressBalance,
    TransparentAddressScriptHash, TransparentOutPoint,
};
use zinder_query::{
    BlockHeaderAtEpoch, BlockIdAtEpoch, ChainEvents, CompactBlock, CompactBlockRange,
    CompactBlockStream, FullBlock, FullBlockStream, NativeWalletEndpointCapabilities, QueryError,
    RawTransaction, RocksDbCanonicalReader, RocksDbWalletReader, ServedTipSnapshot,
    ServedTreeStateHex, SettledTipBlock, StorageReadError, SubtreeRoots, Transaction,
    TransactionStatus, TransparentAddressTxIds, TransparentAddressTxIdsInRangeRequest,
    TransparentAddressUnspentOutputs, TransparentAddressUnspentOutputsRequest,
    TransparentOutpointSpendStatuses, TreeState, UpstreamNodeCapabilities, VisibleTipBlock,
    WalletQueryApi, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements, ChainEventStreamFamily,
    ChainEventStreamResume, EncodedCompactBlockRange, EncodedCompactBlockRangeRequest,
    EventStreamStartPosition, HeightOrder, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbResourceBudget, SharedSecondaryResources, StreamCursorTokenV1,
};
use zinder_wallet_rocksdb::{RocksDbWalletError, RocksDbWalletSecondary};

use crate::BenchError;
use rust_rocksdb::statistics::Ticker;

const WALLET_GENERATION_SLOTS: usize = 4;
const MAX_RETAINED_WALLET_GENERATIONS: usize = 2;
const MAX_MISSING_TABLE_RETRIES: usize = 8;

/// Retries [`RocksDbCanonicalSecondary::try_catch_up`] and
/// [`RocksDbCanonicalSecondary::chain_epoch`] while writer compaction deletes SST
/// files referenced by the closing manifest.
pub(crate) fn catch_up_canonical_secondary(
    sec: &mut RocksDbCanonicalSecondary,
) -> Result<ChainEpoch, CanonicalStoreError> {
    for attempt in 0..=MAX_MISSING_TABLE_RETRIES {
        match sec.try_catch_up().and_then(|_| sec.chain_epoch()) {
            Ok(epoch) => return Ok(epoch),
            Err(err) if err.is_missing_table_file() && attempt < MAX_MISSING_TABLE_RETRIES => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(err) => return Err(err),
        }
    }
    sec.try_catch_up().and_then(|_| sec.chain_epoch())
}

/// Retries [`RocksDbWalletSecondary::try_catch_up`] while projector compaction
/// deletes SST files referenced by the closing manifest.
pub(crate) fn catch_up_wallet_secondary(
    sec: &mut RocksDbWalletSecondary,
) -> Result<(), RocksDbWalletError> {
    for attempt in 0..=MAX_MISSING_TABLE_RETRIES {
        match sec.try_catch_up() {
            Ok(_) => return Ok(()),
            Err(err) if err.is_missing_table_file() && attempt < MAX_MISSING_TABLE_RETRIES => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(err) => return Err(err),
        }
    }
    sec.try_catch_up().map(|_| ())
}

/// Returns whether a query read or reader construction failed because writer or
/// projector compaction removed an SST file needed by a stale secondary view.
pub(crate) const fn is_storage_read_invalidated(err: &StorageReadError) -> bool {
    matches!(err, StorageReadError::ReaderInvalidated { .. })
}

struct PublishedWalletViews {
    current_epoch: ChainEpochId,
    current_query: WalletServingQuery<()>,
    current_pair: Arc<WalletServingReadPair>,
    retained: VecDeque<(ChainEpochId, WalletServingQuery<()>)>,
}

/// Replaceable [`WalletQueryApi`] delegating across bounded generations.
///
/// Serves each request from the latest [`WalletServingQuery`] (or a retained
/// previous generation when pinned by `ChainEpochId`) and notifies tip-wait
/// subscribers.
#[derive(Clone)]
pub(crate) struct SwappableWalletQuery {
    capabilities: NativeWalletEndpointCapabilities,
    views: Arc<Mutex<PublishedWalletViews>>,
    publications: Arc<watch::Sender<()>>,
}

impl SwappableWalletQuery {
    pub(crate) fn new(
        first: WalletServingQuery<()>,
        initial_pair: Arc<WalletServingReadPair>,
    ) -> Self {
        let current_epoch = initial_pair.chain_epoch().id;
        Self {
            capabilities: first.native_endpoint_capabilities().clone(),
            views: Arc::new(Mutex::new(PublishedWalletViews {
                current_epoch,
                current_query: first,
                current_pair: initial_pair,
                retained: VecDeque::with_capacity(MAX_RETAINED_WALLET_GENERATIONS),
            })),
            publications: Arc::new(watch::Sender::new(())),
        }
    }

    pub(crate) fn publish(
        &self,
        next: WalletServingQuery<()>,
        next_pair: Arc<WalletServingReadPair>,
        max_retained: usize,
    ) {
        let (prev_pair, evicted) = swap_published_views(&self.views, next, next_pair, max_retained);
        drop(prev_pair);
        drop(evicted);
        self.publications.send_replace(());
    }

    pub(crate) fn capture_pair(&self) -> Arc<WalletServingReadPair> {
        Arc::clone(&self.views.lock().current_pair)
    }

    fn now(&self) -> WalletServingQuery<()> {
        self.views.lock().current_query.clone()
    }

    fn for_epoch(&self, at_epoch_id: Option<ChainEpochId>) -> WalletServingQuery<()> {
        let guard = self.views.lock();
        let target_opt = at_epoch_id.filter(|id| *id != guard.current_epoch);
        let selected = target_opt
            .and_then(|target| {
                guard
                    .retained
                    .iter()
                    .find(|(epoch, _)| *epoch == target)
                    .map(|(_, query)| query.clone())
            })
            .unwrap_or_else(|| guard.current_query.clone());
        drop(guard);
        selected
    }
}

fn swap_published_views(
    views: &Mutex<PublishedWalletViews>,
    next: WalletServingQuery<()>,
    next_pair: Arc<WalletServingReadPair>,
    max_retained: usize,
) -> (Arc<WalletServingReadPair>, Vec<WalletServingQuery<()>>) {
    let next_epoch = next_pair.chain_epoch().id;
    let mut evicted = Vec::new();
    let mut guard = views.lock();
    let prev_epoch = guard.current_epoch;
    let prev_query = std::mem::replace(&mut guard.current_query, next);
    let prev_pair = std::mem::replace(&mut guard.current_pair, next_pair);
    guard.current_epoch = next_epoch;
    if max_retained > 0 && next_epoch != prev_epoch {
        for dup_epoch in [next_epoch, prev_epoch] {
            if let Some(pos) = guard.retained.iter().position(|(ep, _)| *ep == dup_epoch)
                && let Some((_, dup)) = guard.retained.remove(pos)
            {
                evicted.push(dup);
            }
        }
        guard.retained.push_front((prev_epoch, prev_query));
        while guard.retained.len() > max_retained {
            if let Some((_, dropped)) = guard.retained.pop_back() {
                evicted.push(dropped);
            }
        }
    } else {
        if max_retained == 0 {
            evicted.extend(guard.retained.drain(..).map(|(_, q)| q));
        }
        evicted.push(prev_query);
    }
    drop(guard);
    (prev_pair, evicted)
}

#[async_trait]
impl WalletQueryApi for SwappableWalletQuery {
    async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        at_epoch_id: Option<ChainEpochId>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, QueryError> {
        self.for_epoch(at_epoch_id)
            .encoded_compact_block_range_up_to(request, at_epoch_id, cancel)
            .await
    }

    fn subscribe_publications(&self) -> Option<watch::Receiver<()>> {
        Some(self.publications.subscribe())
    }

    fn current_visible_tip_height(&self) -> Option<BlockHeight> {
        self.now().current_visible_tip_height()
    }

    fn current_chain_epoch(&self) -> Option<ChainEpoch> {
        self.now().current_chain_epoch()
    }

    fn canonical_history_bounds(&self) -> Option<CanonicalHistoryBounds> {
        self.now().canonical_history_bounds()
    }

    fn native_endpoint_capabilities(&self) -> &NativeWalletEndpointCapabilities {
        &self.capabilities
    }

    fn upstream_node_capabilities(&self) -> Option<UpstreamNodeCapabilities> {
        self.now().upstream_node_capabilities()
    }

    async fn network_upgrade_activations(&self) -> Result<NetworkUpgradeActivations, QueryError> {
        self.now().network_upgrade_activations().await
    }

    async fn chain_value_pools_at_tip(&self) -> Result<ChainValuePoolsAtTip, QueryError> {
        self.now().chain_value_pools_at_tip().await
    }

    async fn visible_tip_block(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<VisibleTipBlock, QueryError> {
        self.for_epoch(at_epoch_id)
            .visible_tip_block(at_epoch_id)
            .await
    }

    async fn served_tip_snapshot(&self) -> Result<ServedTipSnapshot, QueryError> {
        self.now().served_tip_snapshot().await
    }

    async fn settled_tip_block(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<SettledTipBlock, QueryError> {
        self.for_epoch(at_epoch_id)
            .settled_tip_block(at_epoch_id)
            .await
    }

    async fn block_id_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockIdAtEpoch, QueryError> {
        self.for_epoch(at_epoch_id)
            .block_id_by_selector(selector, at_epoch_id)
            .await
    }

    async fn block_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockHeaderAtEpoch, QueryError> {
        self.for_epoch(at_epoch_id)
            .block_header_by_selector(selector, at_epoch_id)
            .await
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlock, QueryError> {
        self.for_epoch(at_epoch_id)
            .compact_block_at(height, at_epoch_id)
            .await
    }

    async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: zinder_store::CompactBlockSpliceSelection,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Option<zinder_query::EncodedCompactBlock>, QueryError> {
        self.for_epoch(at_epoch_id)
            .encoded_compact_block_at(height, selection, at_epoch_id)
            .await
    }

    async fn compact_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockRange, QueryError> {
        self.for_epoch(at_epoch_id)
            .compact_blocks_in_range(block_range, at_epoch_id)
            .await
    }

    async fn compact_block_stream(
        &self,
        block_range: BlockHeightRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockStream, QueryError> {
        self.for_epoch(at_epoch_id)
            .compact_block_stream(block_range, at_epoch_id)
            .await
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockRange, QueryError> {
        self.for_epoch(at_epoch_id)
            .compact_blocks_in_range_up_to(block_range, order, max_bytes, at_epoch_id)
            .await
    }

    async fn full_block_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<FullBlock, QueryError> {
        self.for_epoch(at_epoch_id)
            .full_block_at(height, at_epoch_id)
            .await
    }

    async fn full_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<FullBlockStream, QueryError> {
        self.for_epoch(at_epoch_id)
            .full_blocks_in_range(block_range, at_epoch_id)
            .await
    }

    async fn transaction(
        &self,
        transaction_id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransactionStatus, QueryError> {
        self.for_epoch(at_epoch_id)
            .transaction(transaction_id, at_epoch_id)
            .await
    }

    async fn transactions_in_order(
        &self,
        transaction_ids: Vec<TransactionId>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<zinder_query::TransactionsInOrder, QueryError>
    where
        Self: Sized + Clone,
    {
        self.for_epoch(at_epoch_id)
            .transactions_in_order(transaction_ids, at_epoch_id)
            .await
    }

    async fn transaction_at_block_index(
        &self,
        height: BlockHeight,
        tx_index: u64,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Transaction, QueryError> {
        self.for_epoch(at_epoch_id)
            .transaction_at_block_index(height, tx_index, at_epoch_id)
            .await
    }

    async fn raw_transaction(
        &self,
        transaction_id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<RawTransaction, QueryError> {
        self.for_epoch(at_epoch_id)
            .raw_transaction(transaction_id, at_epoch_id)
            .await
    }

    async fn transparent_address_unspent_outputs(
        &self,
        request: TransparentAddressUnspentOutputsRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
        self.for_epoch(at_epoch_id)
            .transparent_address_unspent_outputs(request, at_epoch_id)
            .await
    }

    async fn transparent_address_unspent_outputs_on_demand(
        &self,
        request: TransparentAddressUnspentOutputsRequest,
        first_page_size: NonZeroU16,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
        self.for_epoch(at_epoch_id)
            .transparent_address_unspent_outputs_on_demand(request, first_page_size, at_epoch_id)
            .await
    }

    async fn transparent_address_tx_ids_in_range(
        &self,
        request: TransparentAddressTxIdsInRangeRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressTxIds, QueryError> {
        self.for_epoch(at_epoch_id)
            .transparent_address_tx_ids_in_range(request, at_epoch_id)
            .await
    }

    async fn transparent_outpoint_spend_status(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentOutpointSpendStatuses, QueryError> {
        self.for_epoch(at_epoch_id)
            .transparent_outpoint_spend_status(outpoints, at_epoch_id)
            .await
    }

    async fn transparent_address_balance(
        &self,
        addresses: Vec<TransparentAddressScriptHash>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressBalance, QueryError> {
        self.for_epoch(at_epoch_id)
            .transparent_address_balance(addresses, at_epoch_id)
            .await
    }

    async fn tree_state_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TreeState, QueryError> {
        self.for_epoch(at_epoch_id)
            .tree_state_at(height, at_epoch_id)
            .await
    }

    async fn tree_state_hex_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        self.for_epoch(at_epoch_id)
            .tree_state_hex_at(height, at_epoch_id)
            .await
    }

    async fn latest_tree_state_checkpoint(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TreeState, QueryError> {
        self.for_epoch(at_epoch_id)
            .latest_tree_state_checkpoint(at_epoch_id)
            .await
    }

    async fn latest_tree_state_checkpoint_hex(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        self.for_epoch(at_epoch_id)
            .latest_tree_state_checkpoint_hex(at_epoch_id)
            .await
    }

    async fn subtree_roots(
        &self,
        subtree_root_range: SubtreeRootRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<SubtreeRoots, QueryError> {
        self.for_epoch(at_epoch_id)
            .subtree_roots(subtree_root_range, at_epoch_id)
            .await
    }

    async fn chain_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEvents, QueryError> {
        self.now().chain_events(from_cursor, family).await
    }

    async fn resolve_chain_events_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, QueryError> {
        self.now()
            .resolve_chain_events_start(start, requested_family)
            .await
    }

    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, QueryError> {
        self.now().broadcast_transaction(raw_transaction).await
    }

    async fn standard_fee(&self) -> Result<StandardFee, QueryError> {
        self.now().standard_fee().await
    }
}

/// Bounded 4-generation `(canonical, wallet)` pair publisher matching production
/// `WalletServingPairPublisher` (`SECONDARY_GENERATION_COUNT = 4`), backing
/// `SwappableWalletQuery` with retained epoch-pin lookup.
pub(crate) struct TwoGenWalletPairPublisher {
    query: SwappableWalletQuery,
    _can_resources: SharedSecondaryResources,
    _wal_resources: SharedSecondaryResources,
    state: Mutex<TwoGenWalletPairState>,
    invalidation_requested: AtomicBool,
}

struct StandbyPairHandles {
    canonical: RocksDbCanonicalSecondary,
    wallet: RocksDbWalletSecondary,
}

struct ActiveOrRetiredWalletHandles {
    canonical: Arc<RocksDbCanonicalSecondary>,
    wallet: Arc<RocksDbWalletSecondary>,
    pair_weak: Weak<WalletServingReadPair>,
}

struct TwoGenWalletPairState {
    active: Option<ActiveOrRetiredWalletHandles>,
    standby: VecDeque<StandbyPairHandles>,
    retired: VecDeque<ActiveOrRetiredWalletHandles>,
    generation_seq: u64,
}

/// Directories and storage policy needed to open [`TwoGenWalletPairPublisher`].
#[derive(Clone, Copy)]
pub(crate) struct WalletPairOpenConfig<'a> {
    pub(crate) canonical_dir: &'a Path,
    pub(crate) wallet_dir: &'a Path,
    pub(crate) secondary_dirs: &'a [PathBuf],
    pub(crate) wallet_secondary_dirs: &'a [PathBuf],
    pub(crate) reorg_window_blocks: u32,
    pub(crate) budget: RocksDbResourceBudget,
}

impl TwoGenWalletPairPublisher {
    /// Opens 4 canonical and 4 wallet secondary generations on shared bounded caches.
    pub(crate) fn open(cfg: WalletPairOpenConfig<'_>) -> Result<Arc<Self>, BenchError> {
        if cfg.secondary_dirs.len() < WALLET_GENERATION_SLOTS
            || cfg.wallet_secondary_dirs.len() < WALLET_GENERATION_SLOTS
        {
            return Err(BenchError::invalid_argument(
                "four-generation wallet pair publisher requires 4 canonical and 4 wallet secondary directories",
            ));
        }
        let can_resources = SharedSecondaryResources::new(cfg.budget);
        let wal_resources = SharedSecondaryResources::new(cfg.budget);
        let mut opened = open_wallet_slots(cfg, &can_resources, &wal_resources)?;

        let active_slot = opened.slots.remove(0);
        let active_can = Arc::new(active_slot.canonical);
        let active_wal = Arc::new(active_slot.wallet);
        let initial_pair = build_wallet_serving_pair(&active_can, &active_wal)?;
        let pair_weak = Arc::downgrade(&initial_pair);
        let initial_query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::clone(&initial_pair),
        ));

        Ok(Arc::new(Self {
            query: SwappableWalletQuery::new(initial_query, initial_pair),
            _can_resources: can_resources,
            _wal_resources: wal_resources,
            state: Mutex::new(TwoGenWalletPairState {
                active: Some(ActiveOrRetiredWalletHandles {
                    canonical: active_can,
                    wallet: active_wal,
                    pair_weak,
                }),
                standby: VecDeque::from(opened.slots),
                retired: VecDeque::new(),
                generation_seq: 1,
            }),
            invalidation_requested: AtomicBool::new(false),
        }))
    }

    pub(crate) fn query(&self) -> SwappableWalletQuery {
        self.query.clone()
    }

    pub(super) fn canonical_multiget_keys(&self) -> Result<u64, BenchError> {
        let guard = self.state.lock();
        let active = guard.active.as_ref().ok_or_else(|| {
            BenchError::canonical_read("wallet pair has no active canonical reader")
        })?;
        let keys = active
            .canonical
            .rocksdb_ticker_count(Ticker::NumberMultigetKeysRead);
        drop(guard);
        Ok(keys)
    }

    /// Catches up a standby canonical + wallet secondary pair to an aligned
    /// fence and swaps a new `WalletServingQuery` into [`SwappableWalletQuery`].
    pub(crate) async fn try_catch_up_and_publish(
        self: &Arc<Self>,
    ) -> Result<(u32, ChainEpoch, u64), BenchError> {
        let this = Arc::clone(self);
        tokio::task::spawn_blocking(move || this.catch_up_blocking(false))
            .await
            .map_err(|err| BenchError::tip_replay(err.to_string()))?
    }

    fn catch_up_blocking(&self, force_rotate: bool) -> Result<(u32, ChainEpoch, u64), BenchError> {
        let should_force = force_rotate || self.invalidation_requested.load(Ordering::Acquire);
        let mut standby = {
            let mut guard = self.state.lock();
            reclaim_wallet_retired(&mut guard);
            let current_pair = self.query.capture_pair();
            let current_epoch = current_pair.chain_epoch();
            let Some(standby) = guard.standby.pop_front() else {
                let seq = guard.generation_seq;
                drop(guard);
                return Ok((
                    current_epoch.visible_tip_height.value(),
                    current_epoch,
                    if force_rotate { 0 } else { seq },
                ));
            };
            drop(guard);
            standby
        };

        let current_epoch = self.query.capture_pair().chain_epoch();
        let current_seq = self.state.lock().generation_seq;

        let aligned = match converge_aligned_standby(&mut standby) {
            Ok(aligned) => aligned,
            Err(err) => {
                self.state.lock().standby.push_back(standby);
                return Err(err);
            }
        };
        let Some(new_epoch) = aligned else {
            self.state.lock().standby.push_back(standby);
            return Ok((
                current_epoch.visible_tip_height.value(),
                current_epoch,
                if force_rotate { 0 } else { current_seq },
            ));
        };
        if !should_force && new_epoch.id == current_epoch.id {
            self.state.lock().standby.push_back(standby);
            return Ok((
                current_epoch.visible_tip_height.value(),
                current_epoch,
                current_seq,
            ));
        }

        self.publish_wallet_standby(
            standby,
            WalletPublishMeta {
                current_epoch,
                new_epoch,
                current_seq,
                force_rotate,
            },
        )
    }

    fn publish_wallet_standby(
        &self,
        standby: StandbyPairHandles,
        meta: WalletPublishMeta,
    ) -> Result<(u32, ChainEpoch, u64), BenchError> {
        let active_can = Arc::new(standby.canonical);
        let active_wal = Arc::new(standby.wallet);
        let new_pair = match try_build_wallet_serving_pair(&active_can, &active_wal)? {
            BuildPairOutcome::Ready(pair) => pair,
            BuildPairOutcome::ReaderInvalidated => {
                if let (Ok(can), Ok(wal)) =
                    (Arc::try_unwrap(active_can), Arc::try_unwrap(active_wal))
                {
                    self.state.lock().standby.push_back(StandbyPairHandles {
                        canonical: can,
                        wallet: wal,
                    });
                }
                return Ok((
                    meta.current_epoch.visible_tip_height.value(),
                    meta.current_epoch,
                    if meta.force_rotate {
                        0
                    } else {
                        meta.current_seq
                    },
                ));
            }
        };
        let pair_weak = Arc::downgrade(&new_pair);
        let next_query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::clone(&new_pair),
        ));
        let max_retained = if meta.force_rotate {
            0
        } else {
            MAX_RETAINED_WALLET_GENERATIONS
        };
        self.query.publish(next_query, new_pair, max_retained);
        self.invalidation_requested.store(false, Ordering::Release);

        let new_seq = {
            let mut guard = self.state.lock();
            if let Some(prev_active) = guard.active.replace(ActiveOrRetiredWalletHandles {
                canonical: active_can,
                wallet: active_wal,
                pair_weak,
            }) {
                guard.retired.push_back(prev_active);
            }
            reclaim_wallet_retired(&mut guard);
            guard.generation_seq = guard.generation_seq.saturating_add(1);
            guard.generation_seq
        };
        Ok((
            meta.new_epoch.visible_tip_height.value(),
            meta.new_epoch,
            new_seq,
        ))
    }
}

#[derive(Clone, Copy)]
struct WalletPublishMeta {
    current_epoch: ChainEpoch,
    new_epoch: ChainEpoch,
    current_seq: u64,
    force_rotate: bool,
}

struct OpenedWalletSlots {
    slots: Vec<StandbyPairHandles>,
}

fn open_wallet_slots(
    cfg: WalletPairOpenConfig<'_>,
    can_resources: &SharedSecondaryResources,
    wal_resources: &SharedSecondaryResources,
) -> Result<OpenedWalletSlots, BenchError> {
    let reorg_policy = CanonicalReorgPolicy::new(cfg.reorg_window_blocks)?;
    let requirements = CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All);
    let mut slots = Vec::with_capacity(WALLET_GENERATION_SLOTS);
    for slot_idx in 0..WALLET_GENERATION_SLOTS {
        let can = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            cfg.canonical_dir,
            &cfg.secondary_dirs[slot_idx],
            Network::ZcashRegtest,
            requirements.clone(),
            reorg_policy,
            can_resources,
        )?;
        let wal = RocksDbWalletSecondary::open_ready(
            cfg.wallet_dir,
            &cfg.wallet_secondary_dirs[slot_idx],
            Network::ZcashRegtest,
            wal_resources,
        )?;
        slots.push(StandbyPairHandles {
            canonical: can,
            wallet: wal,
        });
    }
    Ok(OpenedWalletSlots { slots })
}

fn converge_aligned_standby(
    standby: &mut StandbyPairHandles,
) -> Result<Option<ChainEpoch>, BenchError> {
    for _ in 0..4 {
        let wal_seq = standby
            .wallet
            .ready_evidence()
            .source_position
            .event_sequence;
        let can_seq = standby.canonical.event_fence().chain_event_sequence();
        match catch_up_wallet_secondary(&mut standby.wallet) {
            Ok(()) => {}
            Err(err) if err.is_missing_table_file() => return Ok(None),
            Err(err) => return Err(err.into()),
        }
        if wal_seq >= can_seq {
            match catch_up_canonical_secondary(&mut standby.canonical) {
                Ok(_) => {}
                Err(err) if err.is_missing_table_file() => return Ok(None),
                Err(err) => return Err(err.into()),
            }
        }
        let wal_after = standby
            .wallet
            .ready_evidence()
            .source_position
            .event_sequence;
        let can_after = standby.canonical.event_fence().chain_event_sequence();
        if wal_after > can_after {
            match catch_up_canonical_secondary(&mut standby.canonical) {
                Ok(_) => {}
                Err(err) if err.is_missing_table_file() => return Ok(None),
                Err(err) => return Err(err.into()),
            }
        }
        let can_epoch = match standby.canonical.chain_epoch() {
            Ok(epoch) => epoch,
            Err(err) if err.is_missing_table_file() => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        if wal_after == standby.canonical.event_fence().chain_event_sequence()
            && standby
                .wallet
                .ready_evidence()
                .source_position
                .chain_epoch_id
                == can_epoch.id
        {
            return Ok(Some(can_epoch));
        }
    }
    Ok(None)
}

fn reclaim_wallet_retired(guard: &mut TwoGenWalletPairState) {
    let pending = guard.retired.len();
    for _ in 0..pending {
        let Some(retired) = guard.retired.pop_front() else {
            break;
        };
        if retired.pair_weak.strong_count() > 0 {
            guard.retired.push_back(retired);
            continue;
        }
        match (
            Arc::try_unwrap(retired.canonical),
            Arc::try_unwrap(retired.wallet),
        ) {
            (Ok(can), Ok(wal)) => {
                guard.standby.push_back(StandbyPairHandles {
                    canonical: can,
                    wallet: wal,
                });
            }
            (can_res, wal_res) => {
                let can = can_res.map_or_else(|arc| arc, Arc::new);
                let wal = wal_res.map_or_else(|arc| arc, Arc::new);
                guard.retired.push_back(ActiveOrRetiredWalletHandles {
                    canonical: can,
                    wallet: wal,
                    pair_weak: retired.pair_weak,
                });
            }
        }
    }
}

enum BuildPairOutcome {
    Ready(Arc<WalletServingReadPair>),
    ReaderInvalidated,
}

fn try_build_wallet_serving_pair(
    canonical_sec: &Arc<RocksDbCanonicalSecondary>,
    wallet_sec: &Arc<RocksDbWalletSecondary>,
) -> Result<BuildPairOutcome, BenchError> {
    let canonical_reader = match RocksDbCanonicalReader::new(Arc::clone(canonical_sec)) {
        Ok(reader) => reader,
        Err(err) if is_storage_read_invalidated(&err) => {
            return Ok(BuildPairOutcome::ReaderInvalidated);
        }
        Err(err) => return Err(BenchError::canonical_read(err.to_string())),
    };
    let wallet_reader = RocksDbWalletReader::new(Arc::clone(wallet_sec));
    let pair = WalletServingReadPair::new(Arc::new(canonical_reader), Arc::new(wallet_reader))
        .map_err(|err| BenchError::canonical_read(err.to_string()))?;
    Ok(BuildPairOutcome::Ready(Arc::new(pair)))
}

fn build_wallet_serving_pair(
    canonical_sec: &Arc<RocksDbCanonicalSecondary>,
    wallet_sec: &Arc<RocksDbWalletSecondary>,
) -> Result<Arc<WalletServingReadPair>, BenchError> {
    let canonical_reader = RocksDbCanonicalReader::new(Arc::clone(canonical_sec))
        .map_err(|err| BenchError::canonical_read(err.to_string()))?;
    let wallet_reader = RocksDbWalletReader::new(Arc::clone(wallet_sec));
    let pair = WalletServingReadPair::new(Arc::new(canonical_reader), Arc::new(wallet_reader))
        .map_err(|err| BenchError::canonical_read(err.to_string()))?;
    Ok(Arc::new(pair))
}

/// Supervised single gRPC listener per mode with clean shutdown and exit check.
pub(crate) struct SupervisedGrpcServer {
    pub(crate) addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: JoinHandle<Result<(), BenchError>>,
}

impl SupervisedGrpcServer {
    /// Spawns one full wallet-projection compatibility listener.
    pub(crate) async fn spawn_wallet_serving(
        query: SwappableWalletQuery,
        mempool: SharedMempoolSurface,
        tip_watcher: SharedTipChangeWatcher,
    ) -> Result<Self, BenchError> {
        let adapter = LightwalletdGrpcAdapter::new(query)
            .with_mempool_surface(mempool)
            .with_tip_change_watcher(tip_watcher)
            .with_tip_wait(TipWait::default());
        let (addr, incoming, shutdown_tx, shutdown_rx) = bind_listener().await?;
        let service = adapter.into_server();
        let handle = tokio::spawn(async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .map_err(|err| BenchError::canonical_read(format!("grpc server exited: {err}")))
        });
        Ok(Self {
            addr,
            shutdown_tx: Some(shutdown_tx),
            handle,
        })
    }

    /// Signals graceful shutdown and verifies the server exited without error.
    pub(crate) async fn shutdown(mut self) -> Result<(), BenchError> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.handle
            .await
            .map_err(|err| BenchError::canonical_read(err.to_string()))?
    }

    /// Stops the listener and waits for its task after a probe fails.
    pub(super) async fn abort(self) {
        self.handle.abort();
        let _ = self.handle.await;
    }
}

async fn bind_listener() -> Result<
    (
        SocketAddr,
        impl tokio_stream::Stream<Item = std::io::Result<tokio::net::TcpStream>> + Send,
        oneshot::Sender<()>,
        oneshot::Receiver<()>,
    ),
    BenchError,
> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|source| BenchError::io("127.0.0.1:0", source))?;
    let addr = listener
        .local_addr()
        .map_err(|source| BenchError::io("127.0.0.1:0", source))?;
    let incoming = tokio_stream::StreamExt::map(TcpListenerStream::new(listener), |accepted| {
        if let Ok(ref stream) = accepted {
            let _ = stream.set_nodelay(true);
        }
        accepted
    });
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    Ok((addr, incoming, shutdown_tx, shutdown_rx))
}
