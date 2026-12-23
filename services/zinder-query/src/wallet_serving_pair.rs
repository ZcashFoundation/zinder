//! Immutable, exact-fence read pairs for wallet serving.

use std::{
    collections::{HashMap, hash_map::Entry},
    fmt, io,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwap;
use parking_lot::{Mutex, MutexGuard};
use thiserror::Error;
use tokio::{
    sync::{Notify, OnceCell, watch},
    time::Instant,
};
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};
use zinder_core::{
    BlockHeight, BlockId, ChainEpoch, ChainEpochId, Network, NetworkUpgradeActivations,
    VisibleTipPin,
};
use zinder_source::decode::post_quantum_activation_height;
use zinder_store::{
    CanonicalActivationSchedule, CanonicalEventFence, RawBlobRetention, ServedTreeState,
};
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionReadyEvidence, WalletProjectionSourcePosition,
};

use crate::{
    CanonicalReader, QueryError, WalletProjectionReader,
    tree_state_replay_limit::{CachedTreeState, ReadyState, StoredTreeState},
};

/// Typed reason why canonical and wallet readers cannot form one serving pair.
///
/// This error is intentionally distinct from [`QueryError`]. Runtime pair
/// publishers use it to classify replica lag, wallet projection lag, and
/// malformed admitted evidence before deciding readiness. Query construction
/// maps it to a fail-closed request error.
#[derive(Debug, Error)]
pub enum WalletServingAdmissionError {
    /// The independently admitted readers committed different networks.
    #[error("canonical and wallet readers have different admitted networks")]
    NetworkMismatch {
        /// Network committed by the canonical reader.
        canonical: Network,
        /// Network committed by the wallet reader.
        wallet: Network,
    },
    /// The visible canonical epoch disagreed with the canonical READY fence.
    #[error("canonical READY epoch does not match its admitted event fence")]
    CanonicalFenceMismatch,
    /// The canonical reader carries no writer-admitted network-upgrade
    /// schedule, so the pair has no activation table to serve.
    #[error("canonical reader carries no writer-admitted network-upgrade schedule")]
    NetworkUpgradeScheduleNotAdmitted,
    /// The wallet READY identity did not exactly match canonical state.
    #[error("wallet READY evidence does not match the canonical fence and settlement boundary")]
    WalletSourceMismatch {
        /// Identity reconstructed from canonical READY state.
        canonical: Box<WalletCanonicalSourceIdentity>,
        /// Identity committed by wallet READY evidence.
        wallet: Box<WalletCanonicalSourceIdentity>,
    },
}

/// What a canonical reader admitted with its fence, as pair admission
/// compares it with wallet READY evidence.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CanonicalAdmission<'reader> {
    /// Network the reader admitted.
    pub(crate) network: Network,
    /// Network-upgrade schedule the canonical writer admitted with the fence.
    pub(crate) network_upgrade_schedule: Option<&'reader CanonicalActivationSchedule>,
    /// Exact admitted canonical event fence.
    pub(crate) event_fence: CanonicalEventFence,
    /// Chain epoch visible at the fence.
    pub(crate) chain_epoch: ChainEpoch,
}

impl<'reader> CanonicalAdmission<'reader> {
    /// Returns what `reader` admitted with its fence.
    fn of(reader: &'reader dyn CanonicalReader) -> Self {
        Self {
            network: reader.network(),
            network_upgrade_schedule: reader.network_upgrade_schedule(),
            event_fence: reader.event_fence(),
            chain_epoch: reader.chain_epoch(),
        }
    }
}

/// One immutable canonical and wallet reader pair at the exact same source.
///
/// Pair construction validates network, epoch, event cursor, visible tip,
/// sequence digest, and settled tip, and requires the canonical writer's
/// admitted network-upgrade schedule, which is the pair's activation table.
/// Callers can safely hold an `Arc` to this pair for an entire request while
/// a different generation catches up.
///
/// A held pair keeps its secondary generation open. A read that spans many
/// bounded steps checks between them whether the publisher has revoked reads
/// on the pair, which it does once the pair has been released for longer than
/// the released-pair read limit, and then fails and drops the pair.
///
/// A pair whose read found one of its table files deleted by a primary's
/// compaction is marked. A marked pair answers no pin, and it stays the
/// current pair only until the publisher publishes its replacement.
pub struct WalletServingReadPair {
    canonical: Arc<dyn CanonicalReader>,
    wallet: Option<Arc<dyn WalletProjectionReader>>,
    canonical_fence: CanonicalEventFence,
    wallet_source: WalletCanonicalSourceIdentity,
    network_upgrade_activations: NetworkUpgradeActivations,
    chain_epoch: ChainEpoch,
    reads_revoked: CancellationToken,
    table_file_missing: AtomicBool,
    observed_for_epoch_pin: AtomicBool,
    tip_block_time: OnceCell<i64>,
    latest_tree_state_checkpoint: OnceCell<Arc<CachedTreeState>>,
}

impl WalletServingReadPair {
    /// Creates an immutable pair only when both readers prove one exact source.
    pub fn new(
        canonical: Arc<dyn CanonicalReader>,
        wallet: Arc<dyn WalletProjectionReader>,
    ) -> Result<Self, QueryError> {
        Self::try_new(canonical, wallet).map_err(|error| pair_admission_query_error(&error))
    }

    /// Creates an immutable pair like [`Self::new`], keeping the typed
    /// admission failure so a follower can tell a retryable convergence gap
    /// from a permanent refusal.
    pub(crate) fn try_new(
        canonical: Arc<dyn CanonicalReader>,
        wallet: Arc<dyn WalletProjectionReader>,
    ) -> Result<Self, WalletServingAdmissionError> {
        let chain_epoch = Self::validate_admission(
            CanonicalAdmission::of(canonical.as_ref()),
            wallet.network(),
            wallet.ready_evidence(),
        )?;
        let wallet_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        Self::admitted(canonical, Some(wallet), chain_epoch, wallet_source)
    }

    /// Creates a pair that serves canonical reads only, for a deployment
    /// that runs no wallet projection.
    ///
    /// Every wallet read on the pair fails with
    /// [`QueryError::EndpointCapabilityUnavailable`].
    pub fn canonical_only(canonical: Arc<dyn CanonicalReader>) -> Result<Self, QueryError> {
        let (chain_epoch, canonical_source) =
            Self::admitted_canonical_source(CanonicalAdmission::of(canonical.as_ref()))
                .map_err(|error| pair_admission_query_error(&error))?;
        Self::admitted(canonical, None, chain_epoch, canonical_source)
            .map_err(|error| pair_admission_query_error(&error))
    }

    fn admitted(
        canonical: Arc<dyn CanonicalReader>,
        wallet: Option<Arc<dyn WalletProjectionReader>>,
        chain_epoch: ChainEpoch,
        wallet_source: WalletCanonicalSourceIdentity,
    ) -> Result<Self, WalletServingAdmissionError> {
        let network_upgrade_activations = canonical
            .network_upgrade_schedule()
            .map(|schedule| schedule.activations().clone())
            .ok_or(WalletServingAdmissionError::NetworkUpgradeScheduleNotAdmitted)?;
        Ok(Self {
            canonical_fence: canonical.event_fence(),
            wallet_source,
            network_upgrade_activations,
            chain_epoch,
            canonical,
            wallet,
            reads_revoked: CancellationToken::new(),
            table_file_missing: AtomicBool::new(false),
            observed_for_epoch_pin: AtomicBool::new(false),
            tip_block_time: OnceCell::new(),
            latest_tree_state_checkpoint: OnceCell::new(),
        })
    }

    /// Validates whether a canonical reader admitted as `canonical` and a
    /// wallet reader of `wallet_network` with `wallet_evidence` represent one
    /// exact source, and returns the canonical epoch they agree on.
    ///
    /// Candidate-pair publishers use this before publication. It compares the
    /// admitted network, epoch, event cursor, visible tip, sequence digest,
    /// and settlement boundary without retaining either reader.
    pub(crate) fn validate_admission(
        canonical: CanonicalAdmission<'_>,
        wallet_network: Network,
        wallet_evidence: &WalletProjectionReadyEvidence,
    ) -> Result<ChainEpoch, WalletServingAdmissionError> {
        if canonical.network != wallet_network {
            return Err(WalletServingAdmissionError::NetworkMismatch {
                canonical: canonical.network,
                wallet: wallet_network,
            });
        }
        let (canonical_epoch, canonical_source) = Self::admitted_canonical_source(canonical)?;
        if canonical.event_fence.replay_contract()
            != zinder_wallet_projection::REQUIRED_CANONICAL_REPLAY_CONTRACT
        {
            return Err(WalletServingAdmissionError::CanonicalFenceMismatch);
        }
        let wallet_source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet_evidence);
        if wallet_source != canonical_source {
            return Err(WalletServingAdmissionError::WalletSourceMismatch {
                canonical: Box::new(canonical_source),
                wallet: Box::new(wallet_source),
            });
        }
        Ok(canonical_epoch)
    }

    /// Checks that a canonical reader admitted as `canonical` carries a
    /// network-upgrade schedule and an epoch that matches its fence, and
    /// returns that epoch with the source identity the fence proves.
    fn admitted_canonical_source(
        canonical: CanonicalAdmission<'_>,
    ) -> Result<(ChainEpoch, WalletCanonicalSourceIdentity), WalletServingAdmissionError> {
        if canonical.network_upgrade_schedule.is_none() {
            return Err(WalletServingAdmissionError::NetworkUpgradeScheduleNotAdmitted);
        }
        let canonical_fence = canonical.event_fence;
        let canonical_epoch = canonical.chain_epoch;
        let canonical_visible_tip = BlockId::new(
            canonical_epoch.visible_tip_height,
            canonical_epoch.visible_tip_hash,
        );
        if canonical_epoch.network != canonical.network
            || canonical_epoch.id != canonical_fence.chain_epoch_id()
            || canonical_visible_tip != canonical_fence.visible_tip()
            || canonical_fence.replay_contract().sequence_digest_version()
                != canonical_fence.sequence_digest().version().value()
        {
            return Err(WalletServingAdmissionError::CanonicalFenceMismatch);
        }
        let canonical_source = WalletCanonicalSourceIdentity::new(
            WalletProjectionSourcePosition::new(
                canonical_fence.chain_epoch_id(),
                canonical_fence.visible_tip(),
                canonical_fence.chain_event_sequence(),
            ),
            canonical_fence.sequence_digest(),
            BlockId::new(
                canonical_epoch.settled_tip_height,
                canonical_epoch.settled_tip_hash,
            ),
        );
        Ok((canonical_epoch, canonical_source))
    }

    /// Returns the canonical reader frozen for this pair's entire lifetime.
    #[must_use]
    pub fn canonical(&self) -> &(dyn CanonicalReader + 'static) {
        self.canonical.as_ref()
    }

    /// Returns a cloned handle to the frozen canonical reader for detached tasks.
    #[must_use]
    pub(crate) fn canonical_arc(&self) -> Arc<dyn CanonicalReader> {
        Arc::clone(&self.canonical)
    }

    /// Returns the wallet reader frozen for this pair's entire lifetime, or
    /// `None` for a [canonical-only](Self::canonical_only) pair.
    #[must_use]
    pub fn wallet(&self) -> Option<&(dyn WalletProjectionReader + 'static)> {
        self.wallet.as_deref()
    }

    /// Returns whether this pair's wallet index answers post-quantum key
    /// lookups and covers every block that can hold a post-quantum coin.
    ///
    /// Admission proves that the wallet reader is READY at exactly the
    /// canonical tip served here. What remains is that the reader serves the
    /// lookups, that the admitted schedule includes NU8, and that history
    /// starts no later than NU8, so no post-quantum coin lies below it.
    pub(crate) fn serves_post_quantum_addresses(&self) -> bool {
        let reader_serves = self
            .wallet()
            .is_some_and(WalletProjectionReader::serves_post_quantum_addresses);
        reader_serves
            && post_quantum_activation_height(&self.network_upgrade_activations)
                .is_some_and(|nu8| self.canonical.history_bounds().first_available_height() <= nu8)
    }

    /// Returns the wallet reader for a read that needs `capability`, which a
    /// canonical-only pair refuses.
    pub(crate) fn wallet_for(
        &self,
        capability: &'static str,
    ) -> Result<&(dyn WalletProjectionReader + 'static), QueryError> {
        self.wallet()
            .ok_or(QueryError::EndpointCapabilityUnavailable { capability })
    }

    /// Returns the exact canonical fence admitted for this pair.
    #[must_use]
    pub const fn canonical_fence(&self) -> CanonicalEventFence {
        self.canonical_fence
    }

    /// Returns the exact wallet source admitted for this pair. A
    /// canonical-only pair takes it from its canonical fence.
    #[must_use]
    pub const fn wallet_source(&self) -> WalletCanonicalSourceIdentity {
        self.wallet_source
    }

    /// Returns the network-upgrade activation table the canonical writer
    /// admitted with this pair's fence.
    #[must_use]
    pub const fn network_upgrade_activations(&self) -> &NetworkUpgradeActivations {
        &self.network_upgrade_activations
    }

    /// Returns the canonical epoch this pair serves, read and validated
    /// against both readers when the pair was admitted.
    #[must_use]
    pub const fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    /// Returns the raw-blob retention admitted by this pair's canonical store.
    #[must_use]
    pub fn raw_blob_retention(&self) -> RawBlobRetention {
        self.canonical.raw_blob_retention()
    }

    /// Tells the reads still holding this pair to stop, returning `true` the
    /// first time.
    pub(crate) fn revoke_reads(&self) -> bool {
        let first_revocation = !self.reads_revoked.is_cancelled();
        self.reads_revoked.cancel();
        first_revocation
    }

    /// Resolves once the publisher has revoked reads on this pair.
    pub(crate) fn reads_revoked(&self) -> WaitForCancellationFuture<'_> {
        self.reads_revoked.cancelled()
    }

    /// Reports whether the publisher has revoked reads on this pair.
    pub(crate) fn are_reads_revoked(&self) -> bool {
        self.reads_revoked.is_cancelled()
    }

    /// Marks this pair as missing a table file, returning `true` the first
    /// time.
    pub(crate) fn mark_table_file_missing(&self) -> bool {
        !self.table_file_missing.swap(true, Ordering::AcqRel)
    }

    /// Reports whether a read found one of this pair's table files deleted.
    pub(crate) fn has_missing_table_file(&self) -> bool {
        self.table_file_missing.load(Ordering::Acquire)
    }

    /// Marks this pair as one whose chain epoch a request may have exposed,
    /// so the slot keeps it readable for pins once it is replaced.
    ///
    /// Only the slot calls this, while it holds its transition lock.
    pub(crate) fn mark_observed_for_epoch_pin(&self) {
        self.observed_for_epoch_pin.store(true, Ordering::Release);
    }

    /// Reports whether a request may have exposed this pair's chain epoch.
    pub(crate) fn is_observed_for_epoch_pin(&self) -> bool {
        self.observed_for_epoch_pin.load(Ordering::Acquire)
    }

    /// Clears the observation mark, so a test can replay the first
    /// observation of a pair.
    #[cfg(test)]
    pub(crate) fn clear_observation_for_test(&self) {
        self.observed_for_epoch_pin.store(false, Ordering::Release);
    }

    /// Returns the cached visible-tip block time if a prior read on this pair
    /// has already loaded it.
    pub(crate) fn cached_tip_block_time(&self) -> Option<i64> {
        self.tip_block_time.get().copied()
    }

    /// Reads the block time of this pair's visible tip once and keeps it, so
    /// the frequent single-shot tip calls read a header once per pair.
    pub(crate) async fn visible_tip_block_time(&self) -> Result<i64, QueryError> {
        self.tip_block_time
            .get_or_try_init(|| async {
                self.canonical
                    .block_header_at(self.chain_epoch.visible_tip_height)
                    .await
                    .map_err(QueryError::canonical_read)?
                    .ok_or(QueryError::BlockNotInBestChain)
                    .map(|stored| stored.into_header().block_time)
            })
            .await
            .copied()
    }

    /// Returns the cached latest tree-state checkpoint if a prior read on this
    /// pair has already loaded it.
    pub(crate) fn cached_latest_tree_state_checkpoint(&self) -> Option<&Arc<CachedTreeState>> {
        self.latest_tree_state_checkpoint.get()
    }

    /// Reads the newest tree-state checkpoint at or below this pair's visible
    /// tip once and keeps it for the life of the pair.
    ///
    /// Storage failures are never cached, so an invalidated reader can be
    /// retired and retried cleanly on its replacement pair.
    pub(crate) async fn latest_tree_state_checkpoint(
        &self,
    ) -> Result<&Arc<CachedTreeState>, QueryError> {
        self.latest_tree_state_checkpoint
            .get_or_try_init(|| async {
                let checkpoint =
                    crate::wallet_serving_query::canonical_latest_tree_state_checkpoint(
                        self.canonical.as_ref(),
                        self.chain_epoch.visible_tip_height,
                    )
                    .await?;
                Ok(Arc::new(CachedTreeState::new(checkpoint)))
            })
            .await
    }

    /// Returns a cached [`ReadyState`] when this pair's cached latest
    /// checkpoint sits at `height` within retained history.
    pub(crate) fn cached_latest_tree_state_at(&self, height: BlockHeight) -> Option<ReadyState> {
        let cached = self.latest_tree_state_checkpoint.get()?;
        if cached.state().block_id().height != height
            || height > self.chain_epoch.visible_tip_height
            || self
                .canonical
                .history_bounds()
                .preceding_checkpoint()
                .is_some_and(|block| height < block.height)
        {
            return None;
        }
        Some(ReadyState::Cached(Arc::clone(cached)))
    }

    /// Shares a freshly loaded stored checkpoint at this pair's visible tip
    /// with future `GetLatestTreeState` and `GetTreeState(tip)` calls.
    pub(crate) fn remember_tip_ready_state(&self, ready: ReadyState) -> ReadyState {
        match ready {
            ReadyState::Stored(StoredTreeState::Owned(state))
                if state.block_id().height == self.chain_epoch.visible_tip_height =>
            {
                ReadyState::Stored(StoredTreeState::Shared(self.share_latest_checkpoint(state)))
            }
            ReadyState::Stored(StoredTreeState::Shared(cached))
                if cached.state().block_id().height == self.chain_epoch.visible_tip_height =>
            {
                let shared = match self.latest_tree_state_checkpoint.set(Arc::clone(&cached)) {
                    Ok(()) => cached,
                    Err(_) => self
                        .latest_tree_state_checkpoint
                        .get()
                        .cloned()
                        .unwrap_or(cached),
                };
                ReadyState::Stored(StoredTreeState::Shared(shared))
            }
            other @ (ReadyState::Cached(_) | ReadyState::Stored(_)) => other,
        }
    }

    fn share_latest_checkpoint(&self, state: ServedTreeState) -> Arc<CachedTreeState> {
        let cached = Arc::new(CachedTreeState::new(state));
        match self.latest_tree_state_checkpoint.set(Arc::clone(&cached)) {
            Ok(()) => cached,
            Err(_) => self
                .latest_tree_state_checkpoint
                .get()
                .cloned()
                .unwrap_or(cached),
        }
    }

    /// Returns the failure a revoked read ends with: its epoch is no longer
    /// served, so the caller restarts at a newer one.
    pub(crate) const fn revoked_read_error(&self) -> QueryError {
        QueryError::ChainEpochPinUnavailable {
            chain_epoch_id: self.canonical_fence.chain_epoch_id(),
        }
    }
}

impl fmt::Debug for WalletServingReadPair {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WalletServingReadPair")
            .field("canonical_fence", &self.canonical_fence)
            .field("wallet_source", &self.wallet_source)
            .finish_non_exhaustive()
    }
}

pub(crate) fn pair_admission_query_error(error: &WalletServingAdmissionError) -> QueryError {
    QueryError::WalletProjectionRead {
        source: Box::new(io::Error::other(error.to_string())),
    }
}

/// Longest a read waits for the publisher to replace a pair whose table file
/// the writer's compaction deleted, before it fails with its storage error.
///
/// A replacement recycled from a drained generation is caught up well within
/// this bound. One that needs a cold open can take longer on a large store;
/// the read then fails, retryably, and later reads use the replacement.
const MISSING_TABLE_FILE_REPLACEMENT_WAIT: Duration = Duration::from_secs(5);

/// Duration for which a replaced serving pair remains available to epoch pins.
///
/// By default the window alone bounds retention, because a client that
/// received an epoch in a response can pin it at any time in the window.
/// [`Self::request_scoped`] also ends it once no request holds the epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EpochPinRetention {
    seconds: u64,
    request_scoped: bool,
}

impl EpochPinRetention {
    /// Minimum retention, in seconds.
    pub const MIN_SECONDS: u64 = 60;
    /// Maximum retention, in seconds.
    pub const MAX_SECONDS: u64 = 300;

    /// Accepts an epoch pin window within the supported bounds.
    #[must_use]
    pub const fn from_seconds(seconds: u64) -> Option<Self> {
        if seconds >= Self::MIN_SECONDS && seconds <= Self::MAX_SECONDS {
            Some(Self {
                seconds,
                request_scoped: false,
            })
        } else {
            None
        }
    }

    /// Keeps a replaced pair readable for pins only while a request holds
    /// its epoch through a [`ChainEpochHold`], and never past the window.
    ///
    /// Use it for a reader none of whose responses expose an epoch, such as
    /// lightwalletd compatibility. There no client can pin an epoch, so only
    /// the request that captured it reads by it again, and a replaced pair
    /// that no running request holds frees its generation at once.
    #[must_use]
    pub const fn request_scoped(self) -> Self {
        Self {
            seconds: self.seconds,
            request_scoped: true,
        }
    }

    /// Returns the retention window in seconds.
    #[must_use]
    pub const fn seconds(self) -> u64 {
        self.seconds
    }

    /// Reports whether retention ends once no request holds the epoch.
    #[must_use]
    pub const fn is_request_scoped(self) -> bool {
        self.request_scoped
    }

    pub(crate) const fn duration(self) -> Duration {
        Duration::from_secs(self.seconds)
    }
}

impl Default for EpochPinRetention {
    fn default() -> Self {
        Self {
            seconds: Self::MIN_SECONDS,
            request_scoped: false,
        }
    }
}

/// Keeps one chain epoch readable for pins while a request reads by it.
///
/// A reader with [`EpochPinRetention::request_scoped`] retention retains a
/// replaced pair only while a hold on its epoch lives, and never past the
/// retention window. Any other reader returns an empty hold, because its
/// window alone bounds retention. Dropping the hold ends it; the publisher
/// releases the pair at its next refresh.
#[must_use = "the epoch stays readable for the request's pins only while the hold lives"]
#[derive(Debug, Default)]
pub struct ChainEpochHold {
    _held: Option<HeldEpoch>,
}

#[derive(Debug)]
struct HeldEpoch {
    holds: Arc<EpochHolds>,
    chain_epoch_id: ChainEpochId,
}

impl Drop for HeldEpoch {
    fn drop(&mut self) {
        self.holds.release(self.chain_epoch_id);
    }
}

/// Live holds per epoch, shared by every clone of one slot.
#[derive(Debug, Default)]
struct EpochHolds(Mutex<HashMap<ChainEpochId, usize>>);

impl EpochHolds {
    fn hold(self: &Arc<Self>, chain_epoch_id: ChainEpochId) -> ChainEpochHold {
        *self.0.lock().entry(chain_epoch_id).or_insert(0) += 1;
        ChainEpochHold {
            _held: Some(HeldEpoch {
                holds: Arc::clone(self),
                chain_epoch_id,
            }),
        }
    }

    fn release(&self, chain_epoch_id: ChainEpochId) {
        let mut holds = self.0.lock();
        if let Entry::Occupied(mut count) = holds.entry(chain_epoch_id) {
            if *count.get() > 1 {
                *count.get_mut() -= 1;
            } else {
                count.remove();
            }
        }
    }

    fn is_held(&self, chain_epoch_id: ChainEpochId) -> bool {
        self.0.lock().contains_key(&chain_epoch_id)
    }
}

/// Reason a replacement serving pair cannot be published into a
/// [`WalletServingPairSlot`].
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum WalletServingPairUpdateError {
    /// The replacement pair serves a different Zcash network than the slot's
    /// initial pair, so an existing epoch pin ID could match across networks.
    #[error(
        "replacement serving pair network ({replacement:?}) does not match slot initial network ({expected:?})"
    )]
    NetworkMismatch {
        /// Network admitted by the slot's initial pair.
        expected: Network,
        /// Network of the rejected replacement pair.
        replacement: Network,
    },
    /// The replacement pair's canonical raw-blob retention differs from the
    /// slot's initial pair, which would drift from the immutable endpoint
    /// capabilities derived when the query was composed.
    #[error(
        "replacement serving pair raw-blob retention ({replacement:?}) does not match slot initial retention ({expected:?})"
    )]
    RawBlobRetentionMismatch {
        /// Retention admitted by the slot's initial pair.
        expected: RawBlobRetention,
        /// Retention of the rejected replacement pair.
        replacement: RawBlobRetention,
    },
    /// Replacing the pair would change the advertised header and proof reads.
    #[error("replacement serving pair has different light-client proof retention")]
    LightClientProofsMismatch,
    /// The replacement pair reuses an active chain epoch ID for a different
    /// canonical fence or settlement boundary than the pair already serving it.
    #[error(
        "replacement serving pair reuses chain epoch {} with conflicting source identity",
        chain_epoch_id.value()
    )]
    ConflictingChainEpoch {
        /// Chain epoch ID shared by both pairs.
        chain_epoch_id: ChainEpochId,
        /// Source identity of the current or retained pair already serving `chain_epoch_id`.
        existing: Box<WalletCanonicalSourceIdentity>,
        /// Source identity of the rejected replacement pair.
        replacement: Box<WalletCanonicalSourceIdentity>,
    },
}

/// Write handle returned by [`WalletServingPairSlot::with_updater`] to publish
/// replacement serving pairs whose network and capabilities match the initial
/// pair.
#[derive(Clone, Debug)]
pub struct WalletServingPairUpdater {
    slot: WalletServingPairSlot,
}

impl WalletServingPairUpdater {
    /// Publishes `pair` as the slot's current pair after confirming its
    /// network and raw-blob retention match the slot's initial pair and that
    /// its chain epoch ID does not conflict with any active pair in the slot.
    ///
    /// Evicts any previously retained pair whose pin window has elapsed and
    /// returns all pairs released from the slot.
    ///
    /// # Errors
    ///
    /// Returns [`WalletServingPairUpdateError::NetworkMismatch`],
    /// [`WalletServingPairUpdateError::RawBlobRetentionMismatch`], or
    /// [`WalletServingPairUpdateError::ConflictingChainEpoch`] without modifying
    /// the slot when `pair` is incompatible with the slot or reuses an active
    /// epoch ID for a different source identity.
    pub fn publish(
        &self,
        pair: Arc<WalletServingReadPair>,
    ) -> Result<Vec<Arc<WalletServingReadPair>>, WalletServingPairUpdateError> {
        self.publish_at(pair, Instant::now())
    }

    pub(crate) fn publish_at(
        &self,
        pair: Arc<WalletServingReadPair>,
        now: Instant,
    ) -> Result<Vec<Arc<WalletServingReadPair>>, WalletServingPairUpdateError> {
        self.slot.try_publish(pair, now)
    }

    /// Resolves once a read reports a pair of the slot invalidated or missing
    /// a table file, including a report made since the last wait.
    pub(crate) async fn invalidated_pair_reported(&self) {
        self.slot.signals.missing_table_file.notified().await;
    }

    /// Captures the currently published pair without marking its epoch as
    /// observed for pin retention.
    #[must_use]
    pub(crate) fn active_pair(&self) -> Arc<WalletServingReadPair> {
        self.slot.capture_ephemeral()
    }

    /// Releases every retained replaced pair immediately while keeping the
    /// current pair published.
    #[must_use]
    pub fn evict_retained(&self) -> Vec<Arc<WalletServingReadPair>> {
        self.slot.release_all_retained()
    }
}

/// Read-only handle to the currently published wallet-serving pair.
///
/// Consumers can capture one immutable pair for a request, while publication
/// goes exclusively through [`crate::WalletServingPairPublisher`] or an
/// explicit [`WalletServingPairUpdater`] paired at construction. This keeps
/// the storage evidence used to derive endpoint capabilities stable for the
/// lifetime of a composed query.
///
/// Each replaced pair that a request may have exposed to a client keeps
/// answering reads pinned to its chain epoch for the configured retention
/// window after replacement, however many pairs are published meanwhile. A replaced pair that
/// no request exposed is released at once, because no pin can name it.
/// With [`EpochPinRetention::request_scoped`] retention, a replaced pair is
/// kept only while a [`ChainEpochHold`] on its epoch lives, and still never
/// past the window.
#[derive(Clone)]
pub struct WalletServingPairSlot {
    published: Arc<ArcSwap<PublishedPairs>>,
    initial_network: Network,
    initial_raw_blob_retention: RawBlobRetention,
    proof_reads: Option<Arc<crate::history_reads::HistoryReadLimit>>,
    epoch_pin_retention: EpochPinRetention,
    holds: Arc<EpochHolds>,
    pub(crate) signals: Arc<SlotSignals>,
    /// Orders the first observation of a pair against its replacement.
    ///
    /// Held only for the once-per-pair observation and for a publication, so
    /// a request that finds its pair already observed never takes it.
    observation: Arc<Mutex<()>>,
}

/// Wake-ups exchanged between the requests reading a slot and its publisher.
pub(crate) struct SlotSignals {
    /// Wakes the publisher when a read first finds a pair missing a table
    /// file.
    pub(crate) missing_table_file: Notify,
    /// Changes on every publication, so a read can wait for a replacement.
    publication: watch::Sender<()>,
}

/// The current pair and the replaced pairs that still answer pinned reads.
struct PublishedPairs {
    current: Arc<WalletServingReadPair>,
    /// Newest first. No two entries share an epoch, and none shares the
    /// current pair's epoch.
    retained: Vec<RetainedPair>,
}

#[derive(Clone)]
struct RetainedPair {
    pair: Arc<WalletServingReadPair>,
    replaced_at: Instant,
}

impl RetainedPair {
    fn is_within_window(&self, now: Instant, retention: EpochPinRetention) -> bool {
        now.saturating_duration_since(self.replaced_at) < retention.duration()
    }
}

impl PublishedPairs {
    /// Reports whether the current pair answers `chain_epoch_id`.
    fn serves(&self, chain_epoch_id: ChainEpochId) -> bool {
        self.current.canonical_fence().chain_epoch_id() == chain_epoch_id
    }

    /// Returns the pair that answers a pin on `chain_epoch_id` at `now`: the
    /// current pair, else a retained pair inside its window without a missing
    /// table file, else the current pair at another epoch.
    fn pinned_pair(
        &self,
        chain_epoch_id: ChainEpochId,
        now: Instant,
        retention: EpochPinRetention,
    ) -> Arc<WalletServingReadPair> {
        if self.serves(chain_epoch_id) {
            return Arc::clone(&self.current);
        }
        self.retained
            .iter()
            .find(|retained| {
                retained.is_within_window(now, retention)
                    && !retained.pair.has_missing_table_file()
                    && retained.pair.canonical_fence().chain_epoch_id() == chain_epoch_id
            })
            .map_or_else(
                || Arc::clone(&self.current),
                |retained| Arc::clone(&retained.pair),
            )
    }
}

impl PublishedPairs {
    /// Returns the id of the pair a pin names at `now`: the current pair,
    /// else the newest retained pair inside its window without a missing
    /// table file. With `chain_epoch_id`, only the pair at that epoch
    /// qualifies.
    fn chain_epoch_id_for_pin(
        &self,
        pin: VisibleTipPin,
        chain_epoch_id: Option<ChainEpochId>,
        now: Instant,
        retention: EpochPinRetention,
    ) -> Option<ChainEpochId> {
        let readable_retained = self.retained.iter().filter(|retained| {
            retained.is_within_window(now, retention) && !retained.pair.has_missing_table_file()
        });
        std::iter::once(self.current.chain_epoch())
            .chain(readable_retained.map(|retained| retained.pair.chain_epoch()))
            .find(|chain_epoch| {
                pin.names(chain_epoch) && chain_epoch_id.is_none_or(|id| id == chain_epoch.id)
            })
            .map(|chain_epoch| chain_epoch.id)
    }
}

impl fmt::Debug for WalletServingPairSlot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let published = self.published.load();
        formatter
            .debug_struct("WalletServingPairSlot")
            .field("canonical_fence", &published.current.canonical_fence())
            .field("retained_pairs", &published.retained.len())
            .finish_non_exhaustive()
    }
}

impl WalletServingPairSlot {
    /// Creates a read-only slot from one admitted immutable pair.
    ///
    /// This constructor supports fixed-pair embeddings and contract tests.
    /// Production replacement is owned exclusively by
    /// [`crate::WalletServingPairPublisher`].
    #[must_use]
    pub fn new(initial_pair: Arc<WalletServingReadPair>) -> Self {
        Self::with_retention(initial_pair, EpochPinRetention::default())
    }

    /// Creates a slot paired with a capability-checked [`WalletServingPairUpdater`]
    /// so embeddings and tests can publish admitted replacement pairs without
    /// drifting from the initial pair's raw-blob retention.
    #[must_use]
    pub fn with_updater(
        initial_pair: Arc<WalletServingReadPair>,
        epoch_pin_retention: EpochPinRetention,
    ) -> (Self, WalletServingPairUpdater) {
        let slot = Self::with_retention(initial_pair, epoch_pin_retention);
        let updater = WalletServingPairUpdater { slot: slot.clone() };
        (slot, updater)
    }

    pub(crate) fn with_retention(
        initial_pair: Arc<WalletServingReadPair>,
        epoch_pin_retention: EpochPinRetention,
    ) -> Self {
        let initial_network = initial_pair.chain_epoch().network;
        let initial_raw_blob_retention = initial_pair.raw_blob_retention();
        let proof_reads = initial_pair
            .canonical()
            .history_read_mode()
            .map(|mode| Arc::new(crate::history_reads::HistoryReadLimit::new(mode)));
        Self {
            initial_network,
            initial_raw_blob_retention,
            proof_reads,
            epoch_pin_retention,
            holds: Arc::default(),
            published: Arc::new(ArcSwap::from_pointee(PublishedPairs {
                current: initial_pair,
                retained: Vec::new(),
            })),
            signals: Arc::new(SlotSignals {
                missing_table_file: Notify::new(),
                publication: watch::Sender::new(()),
            }),
            observation: Arc::new(Mutex::new(())),
        }
    }

    /// Captures the exact pair to retain for one request, and keeps that pair
    /// readable for pins after it is replaced.
    ///
    /// Use this when the response can expose the pair's chain epoch, or the
    /// request reads the pair again by that epoch. A request that only needs
    /// the current pair's data captures it with [`Self::capture_ephemeral`].
    #[must_use]
    pub fn capture(&self) -> Arc<WalletServingReadPair> {
        let published = self.published.load();
        if published.current.is_observed_for_epoch_pin() {
            return Arc::clone(&published.current);
        }
        drop(published);
        // Under the lock no publication runs, so the pair marked here is the
        // current pair at that moment and its replacement sees the mark.
        let _observation = self.observation.lock();
        let published = self.published.load();
        published.current.mark_observed_for_epoch_pin();
        Arc::clone(&published.current)
    }

    /// Captures the pair as [`Self::capture`] does, for a request that reads
    /// again by its epoch, and holds that epoch for the request.
    ///
    /// With [`EpochPinRetention::request_scoped`] retention, the replaced
    /// pair stays readable for pins while the returned hold lives, within the
    /// window. Otherwise the hold is empty and the window alone keeps it.
    pub(crate) fn capture_held(&self) -> (Arc<WalletServingReadPair>, ChainEpochHold) {
        if !self.epoch_pin_retention.is_request_scoped() {
            return (self.capture(), ChainEpochHold::default());
        }
        // Under the lock no publication runs, so the hold names the current
        // pair's epoch and the publication that replaces it sees the hold.
        let _observation = self.observation.lock();
        let published = self.published.load();
        published.current.mark_observed_for_epoch_pin();
        let hold = self
            .holds
            .hold(published.current.canonical_fence().chain_epoch_id());
        (Arc::clone(&published.current), hold)
    }

    /// Reports whether `retained` still answers pins at `now`: inside its
    /// window, and, with request-scoped retention, held by a request.
    fn keeps(&self, retained: &RetainedPair, now: Instant) -> bool {
        retained.is_within_window(now, self.epoch_pin_retention)
            && (!self.epoch_pin_retention.is_request_scoped()
                || self
                    .holds
                    .is_held(retained.pair.canonical_fence().chain_epoch_id()))
    }

    /// Captures the current pair for a read whose response exposes no chain
    /// epoch and which no later read continues by epoch.
    ///
    /// The pair is not kept readable for pins once it is replaced, unless
    /// another request captured it with [`Self::capture`], so such reads never
    /// hold a generation through the retention window. Taking it never waits
    /// for a publication.
    #[must_use]
    pub fn capture_ephemeral(&self) -> Arc<WalletServingReadPair> {
        Arc::clone(&self.published.load().current)
    }

    pub(crate) fn light_client_proofs(&self) -> bool {
        self.proof_reads.is_some()
    }

    pub(crate) fn proof_reads(
        &self,
        capability: &'static str,
    ) -> Result<&crate::history_reads::HistoryReadLimit, QueryError> {
        self.proof_reads
            .as_deref()
            .ok_or(QueryError::EndpointCapabilityUnavailable { capability })
    }

    /// Runs a synchronous, non-pinning read against the currently published
    /// pair without cloning or dropping its `Arc` reference count.
    pub(crate) fn with_ephemeral<Output>(
        &self,
        read: impl FnOnce(&Arc<WalletServingReadPair>) -> Output,
    ) -> Output {
        let published = self.published.load();
        read(&published.current)
    }

    /// Runs a synchronous, non-pinning read against the pair that answers a
    /// pin on `chain_epoch_id`, and the current pair.
    ///
    /// The first pair is the current one, a retained one at that epoch, or
    /// the current one again when no readable pair holds the epoch. Neither
    /// pair is kept readable for later pins.
    pub(crate) fn with_pinned_and_current<Output>(
        &self,
        chain_epoch_id: ChainEpochId,
        read: impl FnOnce(&WalletServingReadPair, &WalletServingReadPair) -> Output,
    ) -> Output {
        let published = self.published.load();
        let pinned =
            published.pinned_pair(chain_epoch_id, Instant::now(), self.epoch_pin_retention);
        read(&pinned, &published.current)
    }

    /// Subscribes to the slot's publications.
    ///
    /// The receiver reports a change for every pair published after this
    /// call, so a caller that subscribes before it reads the current pair
    /// cannot miss the publication that replaces it. Holding the receiver
    /// holds no pair.
    #[must_use]
    pub fn subscribe_publications(&self) -> watch::Receiver<()> {
        self.signals.publication.subscribe()
    }

    /// Reports whether `candidate` still names the currently published pair.
    #[must_use]
    pub(crate) fn is_current_weak(&self, candidate: &Weak<WalletServingReadPair>) -> bool {
        std::ptr::eq(
            candidate.as_ptr(),
            Arc::as_ptr(&self.published.load().current),
        )
    }

    /// Returns the id of the current or retained epoch whose visible tip
    /// `pin` names, without keeping any pair readable.
    ///
    /// Two epochs share a visible tip only when a reorg restores an earlier
    /// tip. They hold the same chain, so the current or newest one answers.
    #[must_use]
    pub(crate) fn chain_epoch_id_for_pin(
        &self,
        pin: VisibleTipPin,
        chain_epoch_id: Option<ChainEpochId>,
    ) -> Option<ChainEpochId> {
        self.published.load().chain_epoch_id_for_pin(
            pin,
            chain_epoch_id,
            Instant::now(),
            self.epoch_pin_retention,
        )
    }

    /// Captures the pair that answers a read pinned to `chain_epoch_id`.
    ///
    /// A retained pair answers a pin that names its epoch until its retention
    /// window ends, even before the publisher releases it, unless a read
    /// found one of its table files missing. Every other pin captures the
    /// current pair, so the caller's epoch check still reports a pin that no
    /// pair serves.
    ///
    /// An absent pin captures as [`Self::capture`] does, because the response
    /// exposes the epoch of the pair it answers. A pin that the current pair
    /// answers observes that pair too, because the caller holds its epoch
    /// from some response, perhaps one of another replica, and may pin it
    /// again after the pair is replaced.
    #[must_use]
    pub(crate) fn capture_at(
        &self,
        chain_epoch_id: Option<ChainEpochId>,
    ) -> Arc<WalletServingReadPair> {
        let Some(chain_epoch_id) = chain_epoch_id else {
            return self.capture();
        };
        let published = self.published.load();
        if !published.serves(chain_epoch_id) || published.current.is_observed_for_epoch_pin() {
            return published.pinned_pair(chain_epoch_id, Instant::now(), self.epoch_pin_retention);
        }
        drop(published);
        // A publication may have replaced the pair before the lock was taken,
        // so the pin is selected again from the pairs published under it.
        let _observation = self.observation.lock();
        let published = self.published.load();
        let pair = published.pinned_pair(chain_epoch_id, Instant::now(), self.epoch_pin_retention);
        if Arc::ptr_eq(&pair, &published.current) && published.serves(chain_epoch_id) {
            pair.mark_observed_for_epoch_pin();
        }
        pair
    }

    /// Makes `pair` current as the publisher would, for tests outside this
    /// module that replace the pair under a running read.
    #[cfg(test)]
    pub(crate) fn publish_for_test(&self, pair: Arc<WalletServingReadPair>) {
        let _released = self.publish(pair, Instant::now());
    }

    #[cfg(test)]
    pub(crate) fn retained_replaced_at(&self) -> Vec<(ChainEpochId, Instant)> {
        self.published
            .load()
            .retained
            .iter()
            .map(|retained| {
                (
                    retained.pair.canonical_fence().chain_epoch_id(),
                    retained.replaced_at,
                )
            })
            .collect()
    }

    pub(crate) fn retained_pair_count(&self) -> usize {
        self.published.load().retained.len()
    }

    pub(crate) fn try_publish(
        &self,
        pair: Arc<WalletServingReadPair>,
        replaced_at: Instant,
    ) -> Result<Vec<Arc<WalletServingReadPair>>, WalletServingPairUpdateError> {
        let replacement_network = pair.chain_epoch().network;
        if replacement_network != self.initial_network {
            return Err(WalletServingPairUpdateError::NetworkMismatch {
                expected: self.initial_network,
                replacement: replacement_network,
            });
        }
        let replacement_retention = pair.raw_blob_retention();
        if pair.canonical().history_read_mode() != self.proof_reads.as_ref().map(|limit| limit.mode)
        {
            return Err(WalletServingPairUpdateError::LightClientProofsMismatch);
        }
        if replacement_retention != self.initial_raw_blob_retention {
            return Err(WalletServingPairUpdateError::RawBlobRetentionMismatch {
                expected: self.initial_raw_blob_retention,
                replacement: replacement_retention,
            });
        }

        let observation = self.observation.lock();
        let previous = self.published.load_full();
        let chain_epoch_id = pair.canonical_fence().chain_epoch_id();
        if let Some(existing) = std::iter::once(&previous.current)
            .chain(
                previous
                    .retained
                    .iter()
                    .filter(|retained| {
                        retained.is_within_window(replaced_at, self.epoch_pin_retention)
                    })
                    .map(|retained| &retained.pair),
            )
            .find(|existing| {
                existing.canonical_fence().chain_epoch_id() == chain_epoch_id
                    && (existing.canonical_fence() != pair.canonical_fence()
                        || existing.wallet_source() != pair.wallet_source())
            })
        {
            return Err(WalletServingPairUpdateError::ConflictingChainEpoch {
                chain_epoch_id,
                existing: Box::new(existing.wallet_source()),
                replacement: Box::new(pair.wallet_source()),
            });
        }

        Ok(self.commit_publication(observation, &previous, pair, replaced_at))
    }

    /// Makes `pair` current, retains the pair it replaces if a request observed
    /// it, and evicts any previously retained pair whose window has ended at
    /// `replaced_at`.
    ///
    /// Returns the pairs that leave the slot: the replaced pair when no
    /// request observed it, retained pairs at `pair`'s epoch, which `pair` now
    /// answers, retained pairs whose retention window ended at `replaced_at`,
    /// and pairs missing a table file. With request-scoped retention, a pair
    /// whose epoch no request holds leaves too. A schedule revision or a
    /// replacement for a pair missing a table file republishes the current
    /// epoch, so the pair it replaces leaves at once instead of keeping a
    /// generation that no pin can reach. The republished pair inherits the
    /// observation of the pairs it replaces, because a client that received
    /// the epoch may still pin it, and holds name the epoch, so they keep the
    /// republished pair. Every other observed pair stays until its window
    /// ends. Only the publisher writes the slot, so the load and store below
    /// cannot race another publication.
    pub(crate) fn publish(
        &self,
        pair: Arc<WalletServingReadPair>,
        replaced_at: Instant,
    ) -> Vec<Arc<WalletServingReadPair>> {
        let observation = self.observation.lock();
        let previous = self.published.load_full();
        self.commit_publication(observation, &previous, pair, replaced_at)
    }

    fn commit_publication(
        &self,
        observation: MutexGuard<'_, ()>,
        previous: &PublishedPairs,
        pair: Arc<WalletServingReadPair>,
        replaced_at: Instant,
    ) -> Vec<Arc<WalletServingReadPair>> {
        let chain_epoch_id = pair.canonical_fence().chain_epoch_id();
        let (released, retained): (Vec<_>, Vec<_>) = std::iter::once(RetainedPair {
            pair: Arc::clone(&previous.current),
            replaced_at,
        })
        .chain(previous.retained.iter().cloned())
        .partition(|retained| {
            retained.pair.canonical_fence().chain_epoch_id() == chain_epoch_id
                || retained.pair.has_missing_table_file()
                || !retained.pair.is_observed_for_epoch_pin()
                || !self.keeps(retained, replaced_at)
        });
        if released.iter().any(|released| {
            released.pair.canonical_fence().chain_epoch_id() == chain_epoch_id
                && released.pair.is_observed_for_epoch_pin()
        }) {
            pair.mark_observed_for_epoch_pin();
        }
        self.published.store(Arc::new(PublishedPairs {
            current: pair,
            retained,
        }));
        drop(observation);
        self.signals.publication.send_replace(());
        released.into_iter().map(|released| released.pair).collect()
    }

    /// Releases retained pairs whose window has ended, those missing a table
    /// file, and, with request-scoped retention, those no request holds.
    pub(crate) fn release_expired(&self, now: Instant) -> Vec<Arc<WalletServingReadPair>> {
        let previous = self.published.load_full();
        let (retained, expired): (Vec<_>, Vec<_>) =
            previous.retained.iter().cloned().partition(|retained| {
                self.keeps(retained, now) && !retained.pair.has_missing_table_file()
            });
        if expired.is_empty() {
            return Vec::new();
        }
        self.published.store(Arc::new(PublishedPairs {
            current: Arc::clone(&previous.current),
            retained,
        }));
        expired.into_iter().map(|expired| expired.pair).collect()
    }

    fn release_all_retained(&self) -> Vec<Arc<WalletServingReadPair>> {
        let _observation = self.observation.lock();
        let previous = self.published.load_full();
        if previous.retained.is_empty() {
            return Vec::new();
        }
        self.published.store(Arc::new(PublishedPairs {
            current: Arc::clone(&previous.current),
            retained: Vec::new(),
        }));
        previous
            .retained
            .iter()
            .map(|retained| Arc::clone(&retained.pair))
            .collect()
    }

    /// Marks `pair` after a read through it failed with `error` because one
    /// of its table files was deleted, or because a `PostgreSQL` reorg
    /// invalidated its snapshot.
    ///
    /// The first report for a pair counts and logs it and wakes the publisher
    /// to replace it. Later reports change nothing: when no replacement can be
    /// published yet, such as while every inactive generation is taken, the
    /// publisher's periodic refresh retries, so sustained reads on the marked
    /// pair cannot drive back-to-back refreshes. The marked pair answers no
    /// new capture except as the current pair, which it stays until the
    /// publisher publishes its replacement.
    pub(crate) fn report_missing_table_file(
        &self,
        pair: &WalletServingReadPair,
        error: &QueryError,
    ) {
        if !pair.mark_table_file_missing() {
            return;
        }
        if error.postgres_snapshot_invalidation().is_some() {
            tracing::info!(
                target: "zinder::wallet_serving",
                event = "wallet_serving_pair_snapshot_invalidated",
                chain_epoch = pair.canonical_fence().chain_epoch_id().value(),
                error = %error_with_sources(error),
                "a PostgreSQL reorg invalidated the snapshot of the wallet-serving pair; replacing the pair"
            );
        } else {
            metrics::counter!("zinder_wallet_serving_missing_table_file_pairs_total").increment(1);
            tracing::warn!(
                target: "zinder::wallet_serving",
                event = "wallet_serving_pair_table_file_missing",
                chain_epoch = pair.canonical_fence().chain_epoch_id().value(),
                error = %error_with_sources(error),
                "a read found a table file of the wallet-serving pair deleted by the writer's compaction; replacing the pair"
            );
        }
        self.signals.missing_table_file.notify_one();
    }

    /// Reports `pair` as missing a table file and waits, for at most
    /// [`MISSING_TABLE_FILE_REPLACEMENT_WAIT`], for `capture` to return a pair
    /// without that mark.
    ///
    /// `capture` selects the replacement the way the read selected `pair`,
    /// with [`Self::capture_at`] for a read that observes its pair and
    /// [`Self::capture_ephemeral`] for one that does not, so recovery never
    /// changes whether the replacement is retained. Returns `None` when no
    /// unmarked pair is published in time. A pin whose epoch only the marked
    /// pair served gets the current pair, at another epoch, so the caller's
    /// epoch check refuses it.
    pub(crate) async fn replace_missing_table_file_pair(
        &self,
        pair: Arc<WalletServingReadPair>,
        error: &QueryError,
        capture: impl Fn() -> Arc<WalletServingReadPair>,
    ) -> Option<Arc<WalletServingReadPair>> {
        let mut publications = self.signals.publication.subscribe();
        self.report_missing_table_file(&pair, error);
        drop(pair);
        let deadline = Instant::now() + MISSING_TABLE_FILE_REPLACEMENT_WAIT;
        loop {
            let replacement = capture();
            if !replacement.has_missing_table_file() {
                return Some(replacement);
            }
            drop(replacement);
            if !matches!(
                tokio::time::timeout_at(deadline, publications.changed()).await,
                Ok(Ok(()))
            ) {
                return None;
            }
        }
    }
}

/// Renders `error` followed by each source its message does not already end
/// with.
///
/// The canonical store's `RocksDB` failure leaves the driver status, which
/// names the missing `.sst` path, to its source.
pub(crate) fn error_with_sources(error: &dyn std::error::Error) -> String {
    let mut rendered = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let message = cause.to_string();
        if !rendered.ends_with(&message) {
            rendered.push_str(": ");
            rendered.push_str(&message);
        }
        source = cause.source();
    }
    rendered
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::time::Instant;
    use zinder_core::{
        BlockHash, BlockHeight, Network, NetworkUpgradeActivations, TransactionId, VisibleTipPin,
    };
    use zinder_store::RawBlobRetention;
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
        WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use super::{
        EpochPinRetention, WalletServingPairSlot, WalletServingPairUpdateError,
        WalletServingReadPair,
    };
    use crate::data_coverage::chain_coverage_at;
    use crate::{NativeWalletEndpointCapabilities, RocksDbCanonicalReader, RocksDbWalletReader};

    fn serving_pair_from_writer(
        writer: &mut CanonicalWriterFixture,
    ) -> Result<(WalletServingStoreFixture, Arc<WalletServingReadPair>), Box<dyn std::error::Error>>
    {
        let mut fixture = writer.serving_store_fixture()?;
        let (canonical, wallet) = fixture.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((fixture, pair))
    }

    fn schedule_with_unknown_upgrade(
        future_height: BlockHeight,
    ) -> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
        use zinder_core::{ConsensusBranchId, NetworkUpgradeActivation};

        let mut upgrades = sample_regtest_upgrade_activations().activations().to_vec();
        upgrades.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(0xdead_beef),
            activation_height: future_height,
            name: "Future".to_owned(),
        });
        NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)
    }

    #[tokio::test(start_paused = true)]
    async fn out_of_range_history_reads_limit_pin_checks_before_planning()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::{
            HistoryReadMode, QueryError, WalletQueryApi, WalletServingQuery,
            history_reads::HistoryReadLimit, observed_canonical_reader::ObservedCanonicalReader,
        };
        use futures_util::FutureExt as _;
        use tokio_util::sync::CancellationToken;
        use zinder_core::{BlockHeightRange, BlockId, BlockSelector};

        let future_height = BlockHeight::new(1_000);
        let schedule = schedule_with_unknown_upgrade(future_height)?;
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
        let (canonical, _wallet) = store.take_readers()?;
        let reader = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        let pair = WalletServingReadPair::canonical_only(reader.clone())?;
        let epoch_id = pair.chain_epoch().id;
        let pin = Some(epoch_id);
        let mut slot = WalletServingPairSlot::new(Arc::new(pair));
        let limit = Arc::new(HistoryReadLimit::new(HistoryReadMode::Async));
        slot.proof_reads = Some(Arc::clone(&limit));
        let query = WalletServingQuery::from_serving_pair_slot(slot);
        let selector = BlockSelector::from_height(future_height);
        let anchor = BlockId::new(future_height, BlockHash::from_bytes([1; 32]));
        let proof = |pin| query.history_proof(anchor, vec![BlockHeight::new(2)], pin);
        let header = |pin| query.consensus_header_by_selector(selector, pin);
        let range = BlockHeightRange::inclusive(future_height, future_height);
        let witnesses = || query.compact_block_witnesses(range, epoch_id);
        let pinned_errors = async || {
            [
                header(pin).await.err(),
                proof(pin).await.err(),
                witnesses().await.err(),
            ]
        };

        {
            let finish = CancellationToken::new();
            let occupy = || limit.run(1, finish.clone().cancelled_owned().map(Ok));
            let mut first = Box::pin(occupy());
            let mut second = Box::pin(occupy());
            assert!(futures_util::poll!(&mut first).is_pending());
            assert!(futures_util::poll!(&mut second).is_pending());
            assert!(matches!(
                header(None).await,
                Err(QueryError::BlockNotInBestChain)
            ));
            assert!(matches!(
                proof(None).await,
                Err(QueryError::HistoryAnchorUnavailable)
            ));
            for error in pinned_errors().await {
                assert!(matches!(error, Some(QueryError::HistoryProofLimitReached)));
            }
            finish.cancel();
            tokio::try_join!(first, second)?;
        }
        assert!(matches!(
            header(pin).await,
            Err(QueryError::BlockNotInBestChain)
        ));
        assert!(matches!(
            proof(pin).await,
            Err(QueryError::HistoryAnchorUnavailable)
        ));
        assert!(matches!(
            witnesses().await,
            Err(QueryError::BlockNotInBestChain)
        ));
        reader.replace_snapshot();
        for error in pinned_errors().await {
            assert!(matches!(
                error,
                Some(QueryError::ChainEpochPinUnavailable { .. })
            ));
        }
        Ok(())
    }

    #[test]
    fn updater_rejects_mismatched_network_and_raw_blob_retention()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(2);
        let mut writer =
            CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
        let (_s1, initial) = serving_pair_from_writer(&mut writer)?;

        let all_chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(2);
        let mut all_writer =
            CanonicalWriterFixture::publish(&CanonicalBaseline::new(&all_chain), &activations)?;
        let (_s2, mismatched_retention) = serving_pair_from_writer(&mut all_writer)?;

        let testnet_activations = NetworkUpgradeActivations::new(
            Network::ZcashTestnet,
            activations.activations().to_vec(),
        )?;
        let testnet_chain = ChainFixture::new(Network::ZcashTestnet)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(2);
        let mut testnet_writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&testnet_chain),
            &testnet_activations,
        )?;
        let (_s3, mismatched_network) = serving_pair_from_writer(&mut testnet_writer)?;

        let (slot, updater) =
            WalletServingPairSlot::with_updater(Arc::clone(&initial), EpochPinRetention::default());
        let publications = slot.subscribe_publications();

        let Err(network_err) = updater.publish(mismatched_network) else {
            return Err("mismatched network must be rejected".into());
        };
        assert_eq!(
            network_err,
            WalletServingPairUpdateError::NetworkMismatch {
                expected: Network::ZcashRegtest,
                replacement: Network::ZcashTestnet,
            }
        );
        let Err(err) = updater.publish(mismatched_retention) else {
            return Err("mismatched raw_blob_retention must be rejected".into());
        };
        assert_eq!(
            err,
            WalletServingPairUpdateError::RawBlobRetentionMismatch {
                expected: RawBlobRetention::None,
                replacement: RawBlobRetention::All,
            }
        );
        assert_eq!(
            slot.capture_ephemeral().chain_epoch(),
            initial.chain_epoch()
        );
        assert!(!publications.has_changed()?);
        Ok(())
    }

    #[test]
    fn updater_publishes_matching_pairs_and_evicts_expired_retained_pairs()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(4);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
            &activations,
        )?;
        let (_s1, initial) = serving_pair_from_writer(&mut writer)?;
        writer.append_live_block(&chain)?;
        let (_s2, matching) = serving_pair_from_writer(&mut writer)?;
        writer.append_live_block(&chain)?;
        let (_s3, later) = serving_pair_from_writer(&mut writer)?;

        let retention = EpochPinRetention::default();
        let (slot, updater) = WalletServingPairSlot::with_updater(Arc::clone(&initial), retention);
        let publications = slot.subscribe_publications();

        // Observe initial pair, then publish matching replacement at a new epoch.
        let t0 = Instant::now();
        let _observed_initial = slot.capture();
        assert!(updater.publish_at(Arc::clone(&matching), t0)?.is_empty());
        assert!(publications.has_changed()?);
        assert_eq!(
            slot.capture_at(Some(initial.chain_epoch().id))
                .chain_epoch(),
            initial.chain_epoch()
        );

        // Publish a later replacement past the initial pair's retention window:
        // initial is evicted during publish while matching stays retained.
        let _observed_matching = slot.capture();
        let expired_on_publish =
            updater.publish_at(Arc::clone(&later), t0 + retention.duration())?;
        assert_eq!(expired_on_publish.len(), 1);
        assert!(Arc::ptr_eq(&expired_on_publish[0], &initial));
        assert_eq!(slot.retained_pair_count(), 1);

        let evicted = updater.evict_retained();
        assert_eq!(evicted.len(), 1);
        assert!(Arc::ptr_eq(&evicted[0], &matching));
        assert_eq!(
            slot.capture_at(Some(matching.chain_epoch().id))
                .chain_epoch(),
            later.chain_epoch()
        );
        Ok(())
    }

    #[test]
    fn visible_tip_pins_resolve_retained_epochs_and_refuse_another_stores_chain()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(4);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
            &activations,
        )?;
        let (_s1, initial) = serving_pair_from_writer(&mut writer)?;
        writer.append_live_block(&chain)?;
        let (_s2, current) = serving_pair_from_writer(&mut writer)?;

        // A store built later through height 3 numbers its first epoch as
        // the initial one, at another visible tip.
        let mut other_writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(3)),
            &activations,
        )?;
        let (_s3, other_store) = serving_pair_from_writer(&mut other_writer)?;
        assert_eq!(other_store.chain_epoch().id, initial.chain_epoch().id);

        let (slot, updater) =
            WalletServingPairSlot::with_updater(Arc::clone(&initial), EpochPinRetention::default());
        let _observed_initial = slot.capture();
        assert!(updater.publish(Arc::clone(&current))?.is_empty());

        assert_eq!(
            slot.chain_epoch_id_for_pin(current.chain_epoch().pin(), None),
            Some(current.chain_epoch().id)
        );
        assert_eq!(
            slot.chain_epoch_id_for_pin(initial.chain_epoch().pin(), None),
            Some(initial.chain_epoch().id)
        );
        // The other store's epoch 1 has a tip at height 3, which this slot's
        // epoch 2 also has, so its pin resolves to that same chain here.
        assert_eq!(
            slot.chain_epoch_id_for_pin(other_store.chain_epoch().pin(), None),
            Some(current.chain_epoch().id)
        );
        let initial_tip = initial.chain_epoch();
        let other_chain = VisibleTipPin::new(
            initial_tip.visible_tip_height,
            BlockHash::from_bytes([0xee; 32]),
        );
        assert_eq!(slot.chain_epoch_id_for_pin(other_chain, None), None);

        let _evicted = updater.evict_retained();
        assert_eq!(slot.chain_epoch_id_for_pin(initial_tip.pin(), None), None);
        Ok(())
    }

    /// Request-scoped retention keeps a replaced pair only while a hold on
    /// its epoch lives, never past the window, and treats an observation
    /// without a hold as no reason to retain.
    #[test]
    fn request_scoped_retention_keeps_a_replaced_pair_only_while_a_hold_lives()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(6);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
            &activations,
        )?;
        let mut served = Vec::new();
        for _ in 0..4 {
            served.push(serving_pair_from_writer(&mut writer)?);
            writer.append_live_block(&chain)?;
        }
        let pairs: Vec<_> = served.iter().map(|(_, pair)| Arc::clone(pair)).collect();
        let retention = EpochPinRetention::default().request_scoped();
        assert!(retention.is_request_scoped());
        assert_eq!(retention.seconds(), EpochPinRetention::MIN_SECONDS);
        let (slot, updater) = WalletServingPairSlot::with_updater(Arc::clone(&pairs[0]), retention);
        let epoch = |index: usize| pairs[index].chain_epoch().id;
        let t0 = Instant::now();

        // A held epoch answers its pins after it is replaced.
        let (captured, hold) = slot.capture_held();
        assert!(Arc::ptr_eq(&captured, &pairs[0]));
        drop(captured);
        assert!(updater.publish_at(Arc::clone(&pairs[1]), t0)?.is_empty());
        assert!(Arc::ptr_eq(&slot.capture_at(Some(epoch(0))), &pairs[0]));

        // Once the hold ends, the next release frees the pair and its pin
        // gets the current pair, which the caller's epoch check refuses.
        drop(hold);
        let released = slot.release_expired(t0);
        assert_eq!(released.len(), 1);
        assert!(Arc::ptr_eq(&released[0], &pairs[0]));
        assert!(Arc::ptr_eq(&slot.capture_at(Some(epoch(0))), &pairs[1]));

        // An observation without a hold retains nothing.
        drop(slot.capture());
        let released = updater.publish_at(Arc::clone(&pairs[2]), t0)?;
        assert_eq!(released.len(), 1);
        assert!(Arc::ptr_eq(&released[0], &pairs[1]));
        assert_eq!(slot.retained_pair_count(), 0);

        // A hold never keeps a pair past the window.
        let (_captured, _hold) = slot.capture_held();
        assert!(updater.publish_at(Arc::clone(&pairs[3]), t0)?.is_empty());
        assert_eq!(slot.retained_pair_count(), 1);
        assert!(slot.release_expired(t0).is_empty());
        let released = slot.release_expired(t0 + retention.duration());
        assert_eq!(released.len(), 1);
        assert!(Arc::ptr_eq(&released[0], &pairs[2]));
        Ok(())
    }

    /// Without request scope a hold is empty, and the window alone keeps an
    /// observed pair, as for a client that received its epoch.
    #[test]
    fn a_hold_changes_nothing_without_request_scoped_retention()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(4);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
            &activations,
        )?;
        let (_s1, initial) = serving_pair_from_writer(&mut writer)?;
        writer.append_live_block(&chain)?;
        let (_s2, replacement) = serving_pair_from_writer(&mut writer)?;
        let retention = EpochPinRetention::default();
        assert!(!retention.is_request_scoped());
        let (slot, updater) = WalletServingPairSlot::with_updater(Arc::clone(&initial), retention);
        let t0 = Instant::now();

        drop(slot.capture_held());
        assert!(updater.publish_at(Arc::clone(&replacement), t0)?.is_empty());
        assert!(slot.release_expired(t0).is_empty());
        assert!(Arc::ptr_eq(
            &slot.capture_at(Some(initial.chain_epoch().id)),
            &initial
        ));
        Ok(())
    }

    /// A read pinned to a retained epoch states coverage from the pair that
    /// answered it, though a reorg to a shorter branch left the current pair
    /// below that epoch's visible tip.
    #[test]
    fn coverage_comes_from_the_retained_pair_after_a_reorg_to_a_shorter_branch()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(4);
        let chain = with_coinbase(with_coinbase(chain, 3, 0x41)?, 4, 0x42)?;
        let shorter = chain.fork_at(BlockHeight::new(3))?.extend_blocks(1);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(2)),
            &sample_regtest_upgrade_activations(),
        )?;
        let (_s1, original) = serving_pair_from_writer(&mut writer)?;
        writer.replace_live_blocks(&shorter, BlockHeight::new(3))?;
        let (_s2, reorged) = serving_pair_from_writer(&mut writer)?;
        let (slot, updater) = WalletServingPairSlot::with_updater(
            Arc::clone(&original),
            EpochPinRetention::default(),
        );
        let _observed_original = slot.capture();
        assert!(updater.publish(Arc::clone(&reorged))?.is_empty());

        let pinned = original.chain_epoch();
        assert!(reorged.chain_epoch().visible_tip_height < pinned.visible_tip_height);
        let capabilities =
            NativeWalletEndpointCapabilities::for_wallet_serving_pair(RawBlobRetention::None);
        let coverage_from = |answering: &WalletServingReadPair, current: &WalletServingReadPair| {
            chain_coverage_at(
                answering.canonical(),
                current.canonical(),
                &capabilities,
                &pinned,
            )
        };
        let coverage = slot.with_pinned_and_current(pinned.id, coverage_from);
        assert_eq!(
            coverage.map(|coverage| coverage.history_floor()),
            Some(BlockHeight::new(1))
        );
        assert_eq!(slot.with_ephemeral(|pair| coverage_from(pair, pair)), None);
        Ok(())
    }

    fn with_coinbase(
        chain: ChainFixture,
        height: u32,
        marker: u8,
    ) -> Result<ChainFixture, Box<dyn std::error::Error>> {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or("the fixture chain has no block at the coinbase height")?;
        let (block_height, block_hash) = (block.height, block.hash);
        let mut transaction_id = [marker; 32];
        transaction_id[..4].copy_from_slice(&height.to_le_bytes());
        Ok(
            chain.with_transaction_rows(FixtureTransactionRows::coinbase(
                TransactionId::from_bytes(transaction_id),
                block_height,
                block_hash,
                [marker],
            )),
        )
    }

    #[test]
    fn both_pins_resolve_the_named_retained_epoch_after_a_reorg_restores_its_tip()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(3);
        let chain = with_coinbase(chain, 3, 0x31)?;
        let fork = with_coinbase(
            chain.fork_at(BlockHeight::new(3))?.extend_blocks(1),
            3,
            0x32,
        )?;
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(2)),
            &activations,
        )?;
        let (_s1, original) = serving_pair_from_writer(&mut writer)?;
        writer.replace_live_blocks(&fork, BlockHeight::new(3))?;
        let (_s2, reorged) = serving_pair_from_writer(&mut writer)?;
        writer.replace_live_blocks(&chain, BlockHeight::new(3))?;
        let (_s3, restored) = serving_pair_from_writer(&mut writer)?;
        let (slot, updater) = WalletServingPairSlot::with_updater(
            Arc::clone(&original),
            EpochPinRetention::default(),
        );
        let _observed_original = slot.capture();
        assert!(updater.publish(Arc::clone(&reorged))?.is_empty());
        let _observed_reorged = slot.capture();
        assert!(updater.publish(Arc::clone(&restored))?.is_empty());

        let (original, reorged, restored) = (
            original.chain_epoch(),
            reorged.chain_epoch(),
            restored.chain_epoch(),
        );
        assert_eq!(original.pin(), restored.pin());
        assert_ne!(original.id, restored.id);
        assert_eq!(
            slot.chain_epoch_id_for_pin(original.pin(), None),
            Some(restored.id)
        );
        assert_eq!(
            slot.chain_epoch_id_for_pin(original.pin(), Some(original.id)),
            Some(original.id)
        );
        assert_eq!(
            slot.chain_epoch_id_for_pin(original.pin(), Some(reorged.id)),
            None
        );
        Ok(())
    }

    #[test]
    fn updater_rejects_conflicting_same_epoch_views_and_allows_same_fence_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(3);
        let mut writer_a = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
            &activations,
        )?;
        let (_sa1, initial) = serving_pair_from_writer(&mut writer_a)?;
        let (_sa2, reopened) = serving_pair_from_writer(&mut writer_a)?;

        let mut writer_b = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(3)),
            &activations,
        )?;
        let (_sb, conflicting) = serving_pair_from_writer(&mut writer_b)?;
        assert_eq!(initial.chain_epoch().id, conflicting.chain_epoch().id);

        let (slot, updater) =
            WalletServingPairSlot::with_updater(Arc::clone(&initial), EpochPinRetention::default());
        let _pin = slot.capture();

        let Err(current_conflict) = updater.publish(Arc::clone(&conflicting)) else {
            return Err("conflicting baseline at current epoch ID must be rejected".into());
        };
        assert_eq!(
            current_conflict,
            WalletServingPairUpdateError::ConflictingChainEpoch {
                chain_epoch_id: initial.chain_epoch().id,
                existing: Box::new(initial.wallet_source()),
                replacement: Box::new(conflicting.wallet_source()),
            }
        );
        assert!(Arc::ptr_eq(
            &slot.capture_at(Some(initial.chain_epoch().id)),
            &initial
        ));

        let released = updater.publish(Arc::clone(&reopened))?;
        assert_eq!(released.len(), 1);
        assert!(Arc::ptr_eq(&released[0], &initial));

        writer_a.append_live_block(&chain)?;
        let (_sa3, advanced) = serving_pair_from_writer(&mut writer_a)?;
        assert!(updater.publish(advanced)?.is_empty());

        let Err(retained_conflict) = updater.publish(Arc::clone(&conflicting)) else {
            return Err("conflicting baseline at retained epoch ID must be rejected".into());
        };
        assert_eq!(
            retained_conflict,
            WalletServingPairUpdateError::ConflictingChainEpoch {
                chain_epoch_id: initial.chain_epoch().id,
                existing: Box::new(reopened.wallet_source()),
                replacement: Box::new(conflicting.wallet_source()),
            }
        );
        assert!(Arc::ptr_eq(
            &slot.capture_at(Some(initial.chain_epoch().id)),
            &reopened
        ));
        Ok(())
    }

    fn test_canonical_and_wallet_readers() -> Result<
        (
            WalletServingStoreFixture,
            RocksDbCanonicalReader,
            RocksDbWalletReader,
        ),
        Box<dyn std::error::Error>,
    > {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(2);
        let mut writer =
            CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
        let mut fixture = writer.serving_store_fixture()?;
        let (canonical, wallet) = fixture.take_readers()?;
        Ok((
            fixture,
            RocksDbCanonicalReader::new(canonical)?,
            RocksDbWalletReader::new(wallet),
        ))
    }

    #[test]
    fn admission_accepts_rocksdb_and_postgres_fences() -> Result<(), Box<dyn std::error::Error>> {
        use super::CanonicalAdmission;
        use crate::{CanonicalReader, WalletProjectionReader};
        use zinder_store::CanonicalEventFence;

        let (_fixture, canonical, wallet) = test_canonical_and_wallet_readers()?;
        let rocksdb_fence = canonical.event_fence();
        assert_eq!(
            rocksdb_fence.schema_version(),
            zinder_store::CANONICAL_STORE_SCHEMA_VERSION
        );
        let rocksdb_admission = CanonicalAdmission {
            network: canonical.network(),
            network_upgrade_schedule: canonical.network_upgrade_schedule(),
            event_fence: rocksdb_fence,
            chain_epoch: canonical.chain_epoch(),
        };
        assert_eq!(
            WalletServingReadPair::validate_admission(
                rocksdb_admission,
                wallet.network(),
                wallet.ready_evidence(),
            )?,
            canonical.chain_epoch()
        );

        // The engines version their stores separately, so the pair must accept a
        // fence whose schema differs from the RocksDB one.
        let postgres_schema_version = zinder_store::CANONICAL_STORE_SCHEMA_VERSION + 1;
        let postgres_fence = CanonicalEventFence::new(
            postgres_schema_version,
            rocksdb_fence.chain_epoch_id(),
            rocksdb_fence.chain_event_sequence(),
            rocksdb_fence.visible_tip(),
            rocksdb_fence.sequence_digest(),
        );
        let postgres_admission = CanonicalAdmission {
            event_fence: postgres_fence,
            ..rocksdb_admission
        };
        assert_eq!(
            WalletServingReadPair::validate_admission(
                postgres_admission,
                wallet.network(),
                wallet.ready_evidence(),
            )?,
            canonical.chain_epoch()
        );
        Ok(())
    }

    #[test]
    fn admission_refuses_mismatched_replay_contract() -> Result<(), Box<dyn std::error::Error>> {
        use super::{CanonicalAdmission, WalletServingAdmissionError};
        use crate::{CanonicalReader, WalletProjectionReader};
        use zinder_canonical_facts::CanonicalReplayContract;
        use zinder_store::CanonicalEventFence;
        use zinder_wallet_projection::{
            REQUIRED_CANONICAL_CONTRACT_IDENTITY, REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
            REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION, REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
        };

        let (_fixture, canonical, wallet) = test_canonical_and_wallet_readers()?;
        let rocksdb_fence = canonical.event_fence();
        let postgres_schema_version =
            u16::try_from(zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION)?;
        let postgres_fence = CanonicalEventFence::new(
            postgres_schema_version,
            rocksdb_fence.chain_epoch_id(),
            rocksdb_fence.chain_event_sequence(),
            rocksdb_fence.visible_tip(),
            rocksdb_fence.sequence_digest(),
        );
        let base_admission = CanonicalAdmission {
            network: canonical.network(),
            network_upgrade_schedule: canonical.network_upgrade_schedule(),
            event_fence: postgres_fence,
            chain_epoch: canonical.chain_epoch(),
        };

        for mismatched_contract in [
            CanonicalReplayContract::new(
                "other-canonical",
                REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
                REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
                REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
            ),
            CanonicalReplayContract::new(
                REQUIRED_CANONICAL_CONTRACT_IDENTITY,
                REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION + 1,
                REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
                REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
            ),
            CanonicalReplayContract::new(
                REQUIRED_CANONICAL_CONTRACT_IDENTITY,
                REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
                REQUIRED_CANONICAL_FACTS_DIGEST_VERSION + 1,
                REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
            ),
            CanonicalReplayContract::new(
                REQUIRED_CANONICAL_CONTRACT_IDENTITY,
                REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
                REQUIRED_CANONICAL_FACTS_DIGEST_VERSION + 1,
                REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
            ),
            // A sequence-digest mismatch never reaches the contract comparison:
            // admitted_canonical_source rejects it first as internally
            // inconsistent, with the same CanonicalFenceMismatch outcome.
        ] {
            let mismatched_admission = CanonicalAdmission {
                event_fence: postgres_fence.with_replay_contract(mismatched_contract),
                ..base_admission
            };
            assert!(matches!(
                WalletServingReadPair::validate_admission(
                    mismatched_admission,
                    wallet.network(),
                    wallet.ready_evidence(),
                ),
                Err(WalletServingAdmissionError::CanonicalFenceMismatch)
            ));
        }

        Ok(())
    }
}
