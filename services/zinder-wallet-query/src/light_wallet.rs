//! Canonical reads and node access for the node-backed light-wallet serving composition.

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId, RawTransactionBytes,
    SubtreeRootRange, TransactionBroadcastOutcome,
};
use zinder_postgres::{PostgresSnapshotInvalidation, PostgresStoreError};
use zinder_source::{SourceError, TransactionBroadcaster, ZebraJsonRpcSource};
use zinder_store::{BlockHashLookup, ServedTreeState};

use crate::{
    CanonicalReader, IntoArcServedReader, QueryError, ServedCanonicalReader, ServedTreeStateHex,
    StorageReadError, SubtreeRoots, TreeState,
    broadcast_byte_budget::BroadcastByteBudget,
    node_broadcast::{BroadcastStage, log_endpoint_failure},
    served_canonical_reader::WeakServedReader,
    tree_state_replay_limit::{
        CachedTreeState, ReaderGeneration, ReadyState, ReplayKey, Selection, TreeStateReplayLimit,
        read_missing_height,
    },
    wallet_serving_query::{
        canonical_latest_tree_state_checkpoint, canonical_subtree_roots, tree_state_response,
    },
};

#[derive(Debug, thiserror::Error)]
#[error("block header at height {} is absent", .0.value())]
struct MissingRetainedHeader(BlockHeight);

/// Exposes a borrowed [`CanonicalReader`] across direct references and `Arc` handles.
pub trait AsCanonicalReader {
    /// Borrows the underlying canonical reader as a trait object.
    fn as_canonical_reader(&self) -> &dyn CanonicalReader;
}

impl<T: CanonicalReader> AsCanonicalReader for T {
    fn as_canonical_reader(&self) -> &dyn CanonicalReader {
        self
    }
}

impl<T: CanonicalReader> AsCanonicalReader for Arc<T> {
    fn as_canonical_reader(&self) -> &dyn CanonicalReader {
        self.as_ref()
    }
}

/// The canonical fence and upgrade schedule of one captured reader, which a
/// forwarded read requires the node to serve.
///
/// A request captures it once, so node admission checks the chain view the
/// request answers for even after the served reader changes.
pub struct VerifiedNodeTarget(crate::node_broadcast::VerificationTarget);

impl VerifiedNodeTarget {
    /// Captures the tip and schedule `reader` serves, for a read of the
    /// chain that view holds.
    ///
    /// The node's upgrade table must agree with the served schedule through
    /// the served tip. An upgrade only the node's table names one above the
    /// served tip, as while ingest holds below an upgrade this release cannot
    /// decode, does not refuse the read.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::SourceProtocolMismatch`] when the reader has no
    /// writer-admitted upgrade schedule.
    pub fn of<R: AsCanonicalReader + ?Sized>(reader: &R) -> Result<Self, SourceError> {
        crate::node_broadcast::VerificationTarget::from_canonical(
            reader.as_canonical_reader(),
            crate::node_broadcast::ScheduleAgreement::ServedChain,
        )
        .map(Self)
    }

    /// Captures the tip and schedule `reader` serves, for a request about a
    /// new transaction, such as a fee for the next block.
    ///
    /// The node's upgrade table must agree with the served schedule through
    /// the height a new transaction targets, one above the served tip.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::SourceProtocolMismatch`] when the reader has no
    /// writer-admitted upgrade schedule.
    pub fn for_new_transactions<R: AsCanonicalReader + ?Sized>(
        reader: &R,
    ) -> Result<Self, SourceError> {
        crate::node_broadcast::VerificationTarget::from_canonical(
            reader.as_canonical_reader(),
            crate::node_broadcast::ScheduleAgreement::NewTransactions,
        )
        .map(Self)
    }
}

/// Most node verifications [`LightWalletNodeQuery::verify_current`] makes
/// when the served reader changes under each of them.
const SERVED_VIEW_ATTEMPTS: u32 = 3;

/// Shortest interval between two logs of [`CurrentVerificationError::ServedViewChanging`].
const SERVED_VIEW_CHURN_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Why [`LightWalletNodeQuery::verify_current`] did not admit the node.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CurrentVerificationError {
    /// The node failed verification, or could not be verified, against a
    /// served reader.
    #[error(transparent)]
    Node(#[from] SourceError),
    /// The served reader changed during each verification. The node may be
    /// healthy, and no transaction was sent.
    #[error("served chain view changed during each of {attempts} node verification attempts")]
    ServedViewChanging {
        /// Verifications made.
        attempts: u32,
    },
}

/// Logs [`CurrentVerificationError::ServedViewChanging`] at most once per
/// [`SERVED_VIEW_CHURN_LOG_INTERVAL`], counting the refusals it skipped.
#[derive(Default)]
struct ServedViewChurnLog {
    /// When the last log was written, and the refusals since then.
    state: parking_lot::Mutex<(Option<tokio::time::Instant>, u64)>,
}

impl ServedViewChurnLog {
    fn record(&self) {
        let mut state = self.state.lock();
        let (last_logged, skipped) = &mut *state;
        if last_logged.is_some_and(|at| at.elapsed() < SERVED_VIEW_CHURN_LOG_INTERVAL) {
            *skipped += 1;
            return;
        }
        *last_logged = Some(tokio::time::Instant::now());
        let skipped = std::mem::take(skipped);
        drop(state);
        tracing::info!(
            target: "zinder::wallet_serving",
            event = "served_view_changed_during_each_node_verification",
            attempts = SERVED_VIEW_ATTEMPTS,
            refusals_not_logged = skipped,
            "the served chain view changed during each node verification attempt, so a request was refused without sending a transaction; this does not indicate a node outage"
        );
    }
}

type ReaderCapture = Arc<dyn Fn() -> Arc<ServedCanonicalReader> + Send + Sync>;
type CurrentReaderCheck = Arc<dyn Fn(&Arc<ServedCanonicalReader>) -> bool + Send + Sync>;

/// Reads for a node-backed lightwalletd server with one canonical store and one node.
#[derive(Clone)]
pub struct LightWalletNodeQuery {
    source: ZebraJsonRpcSource,
    identity: Arc<crate::node_identity::CachedNodeIdentity>,
    capture: ReaderCapture,
    is_current: Option<CurrentReaderCheck>,
    replays: TreeStateReplayLimit,
    verification: Arc<crate::node_broadcast::LightWalletNodeVerification>,
    churn_log: Arc<ServedViewChurnLog>,
}

impl LightWalletNodeQuery {
    /// Uses the primary node for forwarding and the wallet replay bounds for canonical reads.
    #[must_use]
    pub fn new<R: IntoArcServedReader + 'static>(
        capture: impl Fn() -> R + Send + Sync + 'static,
        source: ZebraJsonRpcSource,
        wait: Duration,
        waiters_per_slot: NonZeroU32,
    ) -> Self {
        Self {
            capture: Arc::new(move || capture().into_arc_served_reader()),
            is_current: None,
            source,
            verification: Arc::default(),
            churn_log: Arc::default(),
            identity: Arc::default(),
            replays: TreeStateReplayLimit::for_available_parallelism(wait)
                .with_waiters_per_slot(waiters_per_slot),
        }
    }

    /// Returns the cached build identity of the verified forwarding node.
    #[must_use]
    pub fn upstream_node_identity(&self) -> Option<zinder_source::NodeBuildIdentity> {
        let identity = self.identity.get()?;
        self.verification
            .verifies_reader((self.capture)().as_ref())
            .then_some(identity)
    }

    pub(crate) async fn refresh_identity_until(
        &self,
        verified: bool,
        next_probe: impl std::future::Future<Output = ()>,
    ) {
        self.identity
            .refresh_until(verified.then_some(&self.source), next_probe)
            .await;
    }

    /// Uses a lightweight current-generation predicate (such as an `ArcSwap`
    /// guard pointer check) to avoid cloning and dropping the current reader on
    /// settled tree-state cache hits.
    #[must_use]
    pub fn with_current_reader_check(
        mut self,
        is_current: impl Fn(&Arc<ServedCanonicalReader>) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.is_current = Some(Arc::new(is_current));
        self
    }

    /// Verifies the configured node against the schedule and tip of `target`,
    /// the reader generation a forwarded read answers for.
    ///
    /// The schedule check is shared and reused for up to a minute; the tip
    /// check is shared only with concurrent callers checking the same tip.
    pub async fn verified_node(
        &self,
        target: &VerifiedNodeTarget,
    ) -> Result<&ZebraJsonRpcSource, SourceError> {
        self.verification.verify(&self.source, &target.0).await?;
        Ok(&self.source)
    }

    /// Verifies the configured node's capabilities and upgrade schedule
    /// against `target`, without checking that its best chain holds the
    /// served tip.
    ///
    /// Use it only for a read whose node reply binds itself to the served
    /// chain view: mined transaction bytes the node reports in the served
    /// block, unspent outputs the node reports at the served tip, or address
    /// history pages bracketed by their own tip checks.
    pub async fn schedule_verified_node(
        &self,
        target: &VerifiedNodeTarget,
    ) -> Result<&ZebraJsonRpcSource, SourceError> {
        self.verification
            .verify_schedule_and_capabilities(&self.source, &target.0)
            .await?;
        Ok(&self.source)
    }

    /// Returns whether the configured node's best chain holds `block`,
    /// sharing one call with concurrent callers asking about the same block.
    pub async fn node_holds_block(&self, block: BlockId) -> Result<bool, SourceError> {
        self.verification.holds_block(&self.source, block).await
    }

    /// Returns whether the configured node's best chain holds `block`,
    /// charging one `kind` slot of `reads` inside the shared check.
    pub async fn node_holds_block_admitted(
        &self,
        block: BlockId,
        reads: &crate::ForwardedReadLimit,
        kind: crate::ForwardedReadKind,
        deadline: tokio::time::Instant,
    ) -> Result<bool, QueryError> {
        self.verification
            .holds_block_admitted(
                &self.source,
                block,
                crate::node_broadcast::AdmittedTipCheck {
                    limit: reads,
                    kind,
                    deadline,
                },
            )
            .await
    }

    /// Verifies the configured node against the currently served reader, as
    /// [`Self::verify_current`] does.
    pub(crate) async fn verified_current_node(
        &self,
    ) -> Result<&ZebraJsonRpcSource, CurrentVerificationError> {
        self.verify_current(&self.source).await
    }

    /// Returns the readiness-probe view of the configured node, whose calls
    /// never wait behind forwarded calls.
    pub(crate) fn readiness_probe_node(&self) -> ZebraJsonRpcSource {
        self.source.for_readiness_probes()
    }

    /// Checks the node's schedule again through `node`'s verification view
    /// whenever the kept check for the served reader ages, so requests
    /// rarely wait on the node for it. It never returns.
    pub(crate) fn keep_schedule_fresh<'a>(
        &'a self,
        node: &'a ZebraJsonRpcSource,
    ) -> impl std::future::Future<Output = std::convert::Infallible> + Send + 'a {
        self.verification.keep_schedule_fresh(node, || {
            crate::node_broadcast::VerificationTarget::from_canonical(
                (self.capture)().as_ref(),
                crate::node_broadcast::ScheduleAgreement::NewTransactions,
            )
            .ok()
        })
    }

    /// Verifies `node`, the configured node or a view of it, against the
    /// currently served reader, through the height a new transaction
    /// targets. Every view shares one schedule verification.
    ///
    /// The served reader is read again after the schedule and tip checks.
    /// When it changed, including a reorg that replaced the tip at the same
    /// height, the node is verified against the new reader, up to
    /// [`SERVED_VIEW_ATTEMPTS`] verifications in all. A refusal or node error
    /// against a reader that held still is returned as it is, and so is a
    /// node error that does not concern the served view.
    ///
    /// The configured node shares its tip check with concurrent forwarded
    /// requests. Any other view, such as the readiness-probe view, makes its
    /// own tip check through its own call slots, so it never waits on a call
    /// that holds a shared slot.
    pub(crate) async fn verify_current<'node>(
        &self,
        node: &'node ZebraJsonRpcSource,
    ) -> Result<&'node ZebraJsonRpcSource, CurrentVerificationError> {
        let shares_tip_checks = std::ptr::eq(node, &raw const self.source);
        for attempt in 1..=SERVED_VIEW_ATTEMPTS {
            let target = VerifiedNodeTarget::for_new_transactions((self.capture)().as_ref())?;
            let schedule = self
                .verification
                .verify_schedule_and_capabilities(node, &target.0)
                .await;
            let verified = match schedule {
                Ok(()) if !target.0.still_served_by((self.capture)().as_ref()) => continue,
                Ok(()) if shares_tip_checks => {
                    self.verification.verify_served_tip(node, &target.0).await
                }
                Ok(()) => crate::node_broadcast::verify_served_tip(node, &target.0).await,
                Err(error) => Err(error),
            };
            if target.0.still_served_by((self.capture)().as_ref()) {
                return verified
                    .map(|()| node)
                    .map_err(CurrentVerificationError::Node);
            }
            if let Err(error) = verified
                && !crate::node_broadcast::disagrees_with_served_view(&error)
            {
                return Err(CurrentVerificationError::Node(error));
            }
            tracing::debug!(
                target: "zinder::wallet_serving",
                event = "served_view_changed_during_node_verification",
                attempt,
                "the served chain view changed during node verification"
            );
        }
        self.churn_log.record();
        Err(CurrentVerificationError::ServedViewChanging {
            attempts: SERVED_VIEW_ATTEMPTS,
        })
    }

    /// Submits a transaction through the verified endpoint under the wallet broadcast byte budget.
    ///
    /// The transaction is sent at most once, and only after the node passed
    /// verification against the currently served reader.
    pub async fn broadcast(
        &self,
        bytes: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, QueryError> {
        let reservation = BroadcastByteBudget::process().try_reserve_transaction(bytes.len())?;
        let verification_started = tokio::time::Instant::now();
        let node = self
            .verified_current_node()
            .await
            .map_err(|refusal| match refusal {
                CurrentVerificationError::Node(error) => {
                    log_endpoint_failure(
                        0,
                        BroadcastStage::Verification,
                        verification_started.elapsed(),
                        &error,
                    );
                    QueryError::Node(error)
                }
                CurrentVerificationError::ServedViewChanging { .. } => {
                    QueryError::ServedViewChanged
                }
            })?;
        reservation
            .hold_during(async {
                let send_started = tokio::time::Instant::now();
                let outcome =
                    zinder_runtime::trace_node_rpc(node.broadcast_transaction(bytes)).await;
                crate::node_broadcast::record_attempt(0, &outcome);
                if let Err(error) = &outcome {
                    log_endpoint_failure(0, BroadcastStage::Send, send_started.elapsed(), error);
                }
                outcome.map_err(QueryError::Node)
            })
            .await
    }

    fn live_generation(
        &self,
        reader: &ServedCanonicalReader,
    ) -> (WeakServedReader, ReaderGeneration) {
        let generation = reader.downgrade_generation();
        let capture = Arc::clone(&self.capture);
        let weak_for_check = generation.clone();
        let cache_generation =
            reader.live_generation(move || weak_for_check.same_generation(&capture()));
        (generation, cache_generation)
    }

    fn cached_on_current_reader(
        &self,
        height: BlockHeight,
        visible_tip_height: BlockHeight,
        reader: &Arc<ServedCanonicalReader>,
    ) -> Option<ReadyState> {
        if matches!(reader.as_ref(), ServedCanonicalReader::Postgres(_)) {
            return None;
        }
        self.replays
            .cached_for_generation_addr(height, visible_tip_height, reader.generation_addr())
            .filter(|_| {
                self.is_current.as_ref().map_or_else(
                    || reader.same_generation(&(self.capture)()),
                    |check| check(reader),
                )
            })
    }

    async fn ready_or_select(
        &self,
        reader: &Arc<ServedCanonicalReader>,
        (key, cache_generation): (&ReplayKey, &ReaderGeneration),
        request_deadline: tokio::time::Instant,
        carried: &mut Option<crate::tree_state_replay_limit::TakeReplayPermit>,
    ) -> Result<Result<ReadyState, (Selection, BlockId)>, QueryError> {
        if let ServedCanonicalReader::Postgres(postgres) = reader.as_ref() {
            postgres
                .snapshot()
                .validate_pin()
                .await
                .map_err(crate::map_postgres_store_error)
                .map_err(QueryError::canonical_read)?;
        }
        let canonical = Arc::clone(reader) as Arc<dyn CanonicalReader>;
        let ready = self
            .replays
            .ready_state(key, cache_generation, &canonical, request_deadline)
            .await?;
        drop(canonical);
        match ready {
            Some(ready @ ReadyState::Stored(_)) => Ok(Ok(ready)),
            Some(ReadyState::Cached(state)) => {
                let block = state.state().block_id();
                Ok(Err((Selection::Ready(ReadyState::Cached(state)), block)))
            }
            None => {
                let height = key.height();
                let Some(block) = reader
                    .block_header_at(height)
                    .await
                    .map_err(QueryError::canonical_read)?
                else {
                    if (reader.history_bounds().first_available_height()
                        ..=reader.chain_epoch().visible_tip_height)
                        .contains(&height)
                    {
                        return Err(QueryError::canonical_read(StorageReadError::Unavailable {
                            source: Box::new(MissingRetainedHeader(height)),
                        }));
                    }
                    return Err(QueryError::BlockNotInBestChain);
                };
                let selected = if reader.is_postgres() {
                    self.replays.for_preparation().select(
                        key,
                        cache_generation,
                        request_deadline,
                        carried.take(),
                    )?
                } else {
                    self.replays
                        .select(key, cache_generation, request_deadline, carried.take())?
                };
                Ok(Err((selected, BlockId::new(height, block.block_hash))))
            }
        }
    }

    /// Resolves a tree-state hash selector against the request's captured reader.
    ///
    /// # Errors
    ///
    /// Returns [`QueryError::BlockNotInBestChain`] for unknown or displaced hashes
    /// and [`QueryError::ChainEpochPinUnavailable`] if a reorg invalidates the reader.
    pub async fn tree_state_height_by_hash(
        reader: &ServedCanonicalReader,
        hash: BlockHash,
    ) -> Result<BlockHeight, QueryError> {
        let lookup = reader
            .block_hash_lookup(hash)
            .await
            .map_err(QueryError::canonical_read)
            .map_err(tree_state_read_error)?;
        match lookup {
            BlockHashLookup::Resolved(id) => Ok(id.height),
            BlockHashLookup::NotIndexed | BlockHashLookup::NotInBestChain => {
                Err(QueryError::BlockNotInBestChain)
            }
        }
    }

    /// Reads a stored or reconstructed frontier, or the latest checkpoint when
    /// unset, formatted for lightwalletd `GetTreeState`, reusing pre-encoded
    /// hex strings on `RocksDB` cache hits.
    pub async fn tree_state_hex(
        &self,
        reader: impl IntoArcServedReader,
        height: Option<BlockHeight>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        let reader = reader.into_arc_served_reader();
        let epoch = reader.chain_epoch();
        let Some(height) = height else {
            return latest_checkpoint(reader.as_ref())
                .await
                .map(|checkpoint| checkpoint.into_hex(epoch))
                .map_err(tree_state_read_error);
        };
        if let Some(ready) =
            self.cached_on_current_reader(height, epoch.visible_tip_height, &reader)
        {
            return Ok(ready.serve_hex(epoch.network));
        }
        let state = self.tree_state(reader, Some(height)).await?;
        Ok(ServedTreeStateHex::from_tree_state(&state))
    }

    /// Reads a stored or reconstructed frontier at a height, or the latest checkpoint when unset.
    pub async fn tree_state(
        &self,
        reader: impl IntoArcServedReader,
        height: Option<BlockHeight>,
    ) -> Result<TreeState, QueryError> {
        let reader = reader.into_arc_served_reader();
        match height {
            Some(height) => self.tree_state_at(reader, height).await,
            None => latest_checkpoint(reader.as_ref())
                .await
                .map(|checkpoint| checkpoint.into_tree_state(reader.chain_epoch())),
        }
        .map_err(tree_state_read_error)
    }

    async fn tree_state_at(
        &self,
        mut reader: Arc<ServedCanonicalReader>,
        height: BlockHeight,
    ) -> Result<TreeState, QueryError> {
        let mut deadline = None;
        let mut carried = None;
        loop {
            let epoch = reader.chain_epoch();
            if let Some(ready) =
                self.cached_on_current_reader(height, epoch.visible_tip_height, &reader)
            {
                return Ok(tree_state_response(epoch, ready.serve()));
            }
            let request_deadline = *deadline.get_or_insert_with(|| self.replays.deadline());
            let key = ReplayKey::new(height, reader.as_ref());
            let (generation, cache_generation) = self.live_generation(&reader);
            let (selected, expected) = match self
                .ready_or_select(
                    &reader,
                    (&key, &cache_generation),
                    request_deadline,
                    &mut carried,
                )
                .await?
            {
                Ok(ready) => return Ok(tree_state_response(epoch, ready.serve())),
                Err(pending) => pending,
            };
            let subscription = match selected {
                Selection::Ready(state) => {
                    let current = (self.capture)();
                    if !retains_block(current.as_ref(), epoch, expected).await? {
                        return Err(QueryError::BlockNotInBestChain);
                    }
                    if ReplayKey::new(height, current.as_ref()) == key {
                        return Ok(tree_state_response(epoch, state.serve()));
                    }
                    reader = current;
                    continue;
                }
                Selection::Waiting(subscription) => subscription,
            };
            let postgres = reader.is_postgres();
            drop(reader);
            let slot = if postgres {
                subscription.admit(&self.replays.for_preparation()).await?
            } else {
                subscription.admit(&self.replays).await?
            };
            reader = (self.capture)();
            if !generation.same_generation(&reader) {
                if postgres == reader.is_postgres() {
                    carried = subscription.carry(&slot);
                }
                drop((subscription, slot));
                if !retains_block(reader.as_ref(), epoch, expected).await? {
                    return Err(QueryError::BlockNotInBestChain);
                }
                continue;
            }
            let replayed = if let Some(postgres) = reader.as_postgres() {
                subscription
                    .replay_postgres(slot, &self.replays, postgres.snapshot().clone())
                    .await?
            } else {
                let captured = Arc::clone(&reader);
                subscription
                    .replay(slot, |cancelled| async move {
                        read_missing_height(captured.as_ref(), height, cancelled).await
                    })
                    .await?
            };
            if let Some(state) = replayed {
                return Ok(tree_state_response(epoch, state));
            }
        }
    }

    /// Returns the completed roots in one bounded page as of the captured epoch, while its tip remains canonical.
    pub async fn subtree_roots(
        &self,
        epoch: ChainEpoch,
        range: SubtreeRootRange,
    ) -> Result<SubtreeRoots, QueryError> {
        crate::validate_subtree_root_range(range)?;
        let reader = (self.capture)();
        let initial_tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        if !retains_block(reader.as_ref(), epoch, initial_tip).await? {
            return Err(QueryError::ChainEpochPinUnavailable {
                chain_epoch_id: epoch.id,
            });
        }
        canonical_subtree_roots(reader.as_ref(), epoch, range).await
    }
}

fn tree_state_read_error(error: QueryError) -> QueryError {
    let QueryError::CanonicalStore(StorageReadError::ReaderInvalidated { source }) = &error else {
        return error;
    };
    // Shared replays retain the original storage error in an Arc.
    let source = if let Some(StorageReadError::ReaderInvalidated {
        source: replay_source,
    }) = source
        .downcast_ref::<Arc<StorageReadError>>()
        .map(Arc::as_ref)
    {
        replay_source
    } else {
        source
    };
    let Some(PostgresStoreError::SnapshotInvalidated {
        epoch_id,
        reason:
            PostgresSnapshotInvalidation::TipReplaced { .. }
            | PostgresSnapshotInvalidation::TipLowered { .. },
    }) = source.downcast_ref()
    else {
        return error;
    };
    tracing::debug!(target: "zinder::wallet_query", %error, "tree-state read lost its pinned tip");
    QueryError::ChainEpochPinUnavailable {
        chain_epoch_id: ChainEpochId::new(*epoch_id),
    }
}

/// The newest tree-state checkpoint at or below a captured reader's tip.
enum LatestCheckpoint {
    /// Shared by every request on one `RocksDB` reader generation.
    Cached(Arc<CachedTreeState>),
    /// Read for one request, because each `PostgreSQL` read checks its
    /// pinned tip, which a reorg can replace before the slot publishes a
    /// new reader.
    Owned(ServedTreeState),
}

impl LatestCheckpoint {
    fn into_tree_state(self, epoch: ChainEpoch) -> TreeState {
        match self {
            Self::Cached(cached) => tree_state_response(epoch, cached.state().clone()),
            Self::Owned(state) => tree_state_response(epoch, state),
        }
    }

    fn into_hex(self, epoch: ChainEpoch) -> ServedTreeStateHex {
        match self {
            Self::Cached(cached) => cached.to_hex(epoch.network),
            Self::Owned(state) => {
                ServedTreeStateHex::from_tree_state(&tree_state_response(epoch, state))
            }
        }
    }
}

async fn latest_checkpoint(reader: &ServedCanonicalReader) -> Result<LatestCheckpoint, QueryError> {
    match reader {
        ServedCanonicalReader::RocksDb(rocksdb) => rocksdb
            .latest_tree_state_checkpoint()
            .await
            .map(LatestCheckpoint::Cached),
        ServedCanonicalReader::Postgres(_) => {
            canonical_latest_tree_state_checkpoint(reader, reader.chain_epoch().visible_tip_height)
                .await
                .map(LatestCheckpoint::Owned)
        }
    }
}

async fn retains_block(
    reader: &ServedCanonicalReader,
    captured_epoch: ChainEpoch,
    block: BlockId,
) -> Result<bool, QueryError> {
    if reader.chain_epoch() == captured_epoch {
        return Ok(true);
    }
    let resolved = reader
        .block_hash_lookup(block.hash)
        .await
        .map_err(QueryError::canonical_read)?;
    Ok(resolved == BlockHashLookup::Resolved(block))
}

#[cfg(test)]
mod tests;
