//! The `RocksDB` implementation of the serving readers.
//!
//! Each reader owns a shared handle to one admitted secondary that its owner
//! no longer catches up, and runs every storage read on the blocking pool
//! inside the caller's tracing span, or on the calling thread when
//! [`read_on_blocking_thread`](crate::read_on_blocking_thread) drives the
//! read there. A secondary uses direct I/O, so a cache miss is a synchronous
//! `pread`, which must never hold a reactor thread.
//!
//! A read that finds a table file of its secondary deleted by the writer's
//! compaction fails with [`StorageReadError::ReaderInvalidated`]. Every other
//! storage failure is [`StorageReadError::Unavailable`].

use std::{
    num::{NonZeroU16, NonZeroU32},
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use parking_lot::RwLock;
use tokio::sync::OnceCell;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockId, BlockSelector, CanonicalHistoryBounds, ChainEpoch, ChainEpochId,
    CompactBlock, DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, SubtreeRootArtifact, SubtreeRootRange, TransactionId,
    TransactionLocation, TransparentLockHash, TransparentOutPoint, TransparentOutpointSpendStatus,
};
use zinder_store::{
    ArtifactFamily, BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence,
    CanonicalStoreError, ChainEventEnvelope, ChainEventHistoryRequest, ChainEventStreamFamily,
    ChainEventStreamResume, ChainEventsResumePoint, CompactBlockSpliceSelection,
    DisplacedBlockCursor, DisplacedBlockSummaryPage, DisplacedFinalRootPage, DisplacedRootCursor,
    EncodedCompactBlockRange, EncodedCompactBlockRangeRequest, EventStreamStartPosition,
    HeightOrder, RawBlobRetention, RocksDbCanonicalSecondary, ServedTreeState, StreamCursorTokenV1,
    TreeStateLookup, TreeStateReplay, TreeStateReplayOutcome,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletProjectionReadyEvidence,
};
use zinder_wallet_rocksdb::{RocksDbWalletError, RocksDbWalletSecondary};

use crate::{
    ArtifactKey, CanonicalReader, CanonicalReplayFactsStream, EncodedCompactBlockLookup,
    IndexedTransaction, QueryError, SpendStatusReadEnd, StorageReadError, WalletProjectionReader,
    serving_readers::drives_blocking_read, tree_state_replay_limit::CachedTreeState,
};

/// A [`CanonicalReader`] over one admitted `RocksDB` canonical secondary.
///
/// The reader shares the secondary, so its owner takes the secondary back,
/// for example to catch it up for a later fence, only after every reader and
/// every read in flight has released it.
///
/// The reader serves one fixed chain epoch, so it reads the newest tree-state
/// checkpoint at or below that epoch's tip at most once and shares it with
/// its clones.
#[derive(Clone)]
pub struct RocksDbCanonicalReader {
    secondary: Arc<RocksDbCanonicalSecondary>,
    chain_epoch: ChainEpoch,
    generation: Arc<GenerationState>,
}

/// State one reader generation shares with its clones.
struct GenerationState {
    /// Last block of each settled segment sealed at admission, in height
    /// order.
    sealed_segment_ends: Arc<[BlockId]>,
    /// Oldest chain event retained at admission.
    oldest_retained_event_sequence: u64,
    latest_tree_state_checkpoint: OnceCell<Arc<CachedTreeState>>,
    #[cfg(test)]
    storage_reads: std::sync::atomic::AtomicUsize,
}

impl RocksDbCanonicalReader {
    /// Admits `secondary` at its current fence, reading the chain epoch and
    /// event retention floor it serves there on the calling thread.
    ///
    /// The caller must not catch the secondary up while the reader holds it.
    /// Taking ownership of the handle, or of the only other `Arc` to it,
    /// makes that structural.
    ///
    /// # Errors
    ///
    /// Returns the [`StorageReadError`] that kept the chain epoch from being
    /// read.
    pub fn new(
        secondary: impl Into<Arc<RocksDbCanonicalSecondary>>,
    ) -> Result<Self, StorageReadError> {
        let secondary = secondary.into();
        let chain_epoch = secondary.chain_epoch().map_err(canonical_read_error)?;
        let oldest_retained_event_sequence = secondary
            .canonical_event_retention_floor()
            .map_err(canonical_read_error)?;
        Ok(Self {
            generation: Arc::new(GenerationState {
                sealed_segment_ends: secondary.sealed_segment_ends(),
                oldest_retained_event_sequence,
                latest_tree_state_checkpoint: OnceCell::new(),
                #[cfg(test)]
                storage_reads: std::sync::atomic::AtomicUsize::new(0),
            }),
            secondary,
            chain_epoch,
        })
    }

    /// Returns the newest tree-state checkpoint at or below this reader's
    /// visible tip, reading it on the first call only.
    ///
    /// A failed read is not kept, so a later call reads again.
    pub(crate) async fn latest_tree_state_checkpoint(
        &self,
    ) -> Result<Arc<CachedTreeState>, QueryError> {
        self.generation
            .latest_tree_state_checkpoint
            .get_or_try_init(|| async {
                let checkpoint =
                    crate::wallet_serving_query::canonical_latest_tree_state_checkpoint(
                        self,
                        self.chain_epoch.visible_tip_height,
                    )
                    .await?;
                Ok(Arc::new(CachedTreeState::new(checkpoint)))
            })
            .await
            .cloned()
    }

    /// Returns how many storage reads this reader generation has dispatched.
    #[cfg(test)]
    pub(crate) fn storage_reads_for_test(&self) -> usize {
        self.generation
            .storage_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Returns the secondary this reader reads, for its owner's lifecycle
    /// work such as memory accounting.
    #[must_use]
    pub fn secondary(&self) -> &RocksDbCanonicalSecondary {
        &self.secondary
    }

    /// Returns the secondary once nothing else holds it, such as another
    /// clone of this reader or a read still in flight, so its owner can
    /// catch it up or close it; otherwise returns the reader.
    ///
    /// # Errors
    ///
    /// Returns `self` while anything else shares the secondary.
    pub fn into_secondary(self) -> Result<RocksDbCanonicalSecondary, Self> {
        let chain_epoch = self.chain_epoch;
        let generation = self.generation;
        Arc::try_unwrap(self.secondary).map_err(|secondary| Self {
            secondary,
            chain_epoch,
            generation,
        })
    }

    /// Runs `read` against the secondary off the async runtime.
    async fn read<Output>(
        &self,
        read: impl FnOnce(&RocksDbCanonicalSecondary) -> Result<Output, CanonicalStoreError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        #[cfg(test)]
        self.generation
            .storage_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let secondary = Arc::clone(&self.secondary);
        off_reactor(move || read(&secondary).map_err(canonical_read_error)).await
    }

    /// Reads where the served chain mines `transaction_id`, answering `None`
    /// only for a proven absence.
    ///
    /// # Errors
    ///
    /// Returns [`StorageReadError::CanonicalHistoryUnavailable`] for a miss
    /// below a checkpointed store's history floor.
    pub async fn mined_transaction_location(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<zinder_core::TransactionLocation>, StorageReadError> {
        self.read(move |secondary| secondary.transaction_location_or_proven_absence(transaction_id))
            .await
    }

    fn try_read_cached_encoded_range(
        &self,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
        self.secondary
            .try_read_encoded_compact_block_range_without_waiting(request)
            .map(|outcome| outcome.map_err(canonical_read_error))
    }
}

/// Where the served chain mines a transaction and the digest of the bytes
/// ingest committed for it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MinedTransactionDigest {
    /// The transaction's canonical location.
    pub location: zinder_core::TransactionLocation,
    /// The digest of the transaction's serialized bytes.
    pub serialized_bytes_digest: zinder_canonical_facts::SerializedBytesDigest,
}

impl MinedTransactionDigest {
    /// Reads the exact byte commitment from the indexed transaction location.
    ///
    /// # Errors
    ///
    /// Returns an artifact corruption error when the location has no digest.
    pub fn from_location(
        location: zinder_core::TransactionLocation,
    ) -> Result<Self, crate::QueryError> {
        let serialized_bytes_digest = location
            .serialized_bytes_sha256
            .map(zinder_canonical_facts::SerializedBytesDigest::from_bytes)
            .ok_or_else(|| crate::QueryError::ArtifactCorrupt {
                family: ArtifactFamily::TransactionLocation,
                reason: "canonical transaction location has no serialized byte digest".to_owned(),
            })?;
        Ok(Self {
            location,
            serialized_bytes_digest,
        })
    }

    /// Checks the node's containing block and the exact serialized bytes.
    ///
    /// # Errors
    ///
    /// Returns a node availability error for a different block and an artifact
    /// corruption error for a byte digest mismatch.
    pub fn verify_node_bytes(
        self,
        block: zinder_core::BlockId,
        bytes: &[u8],
    ) -> Result<(), crate::QueryError> {
        if block != zinder_core::BlockId::new(self.location.block_height, self.location.block_hash)
        {
            return Err(crate::QueryError::Node(
                zinder_source::SourceError::NodeUnavailable {
                    reason:
                        "node does not mine the transaction in the served block; retry with backoff"
                            .to_owned(),
                },
            ));
        }
        if zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(bytes)
            != self.serialized_bytes_digest
        {
            return Err(crate::QueryError::ArtifactCorrupt {
                family: ArtifactFamily::TransactionLocation,
                reason:
                    "node transaction bytes differ from the bytes committed to the served chain"
                        .to_owned(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum LockedEpochGuard {
    Exact(ChainEpoch),
    RetainedPrefix(ChainEpoch),
}

/// Point-in-time [`CanonicalReader`] backed by a shared canonical secondary.
///
/// Captures immutable chain metadata at admission time so reads run off-reactor
/// without holding a read guard across `.await`.
#[derive(Clone)]
pub struct RocksDbLockedCanonicalReader {
    secondary: Arc<RwLock<RocksDbCanonicalSecondary>>,
    network: Network,
    activation_schedule: Option<CanonicalActivationSchedule>,
    raw_blob_retention: RawBlobRetention,
    reorg_window_blocks: u32,
    light_client_proofs: bool,
    event_fence: CanonicalEventFence,
    chain_epoch: ChainEpoch,
    epoch_guard: LockedEpochGuard,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor_digest: [u8; 32],
    sealed_segment_ends: Arc<[BlockId]>,
    oldest_retained_event_sequence: u64,
    stream_token_authenticator: zinder_store::StreamTokenAuthenticator,
}

impl RocksDbLockedCanonicalReader {
    /// Captures canonical metadata from `guard` under its caller-held read lock,
    /// enforcing that the current epoch remains unchanged on every read.
    pub fn from_guard(
        secondary: Arc<RwLock<RocksDbCanonicalSecondary>>,
        guard: &RocksDbCanonicalSecondary,
    ) -> Result<Self, StorageReadError> {
        ensure_admitted_view(guard)?;
        let chain_epoch = guard.chain_epoch().map_err(canonical_read_error)?;
        Ok(Self {
            network: guard.network(),
            activation_schedule: guard.network_upgrade_schedule().cloned(),
            raw_blob_retention: guard.raw_blob_retention(),
            reorg_window_blocks: guard.reorg_policy().reorg_window_blocks(),
            light_client_proofs: guard.light_client_proofs(),
            event_fence: guard.event_fence(),
            chain_epoch,
            epoch_guard: LockedEpochGuard::Exact(chain_epoch),
            history_bounds: guard.history_bounds(),
            history_predecessor_digest: guard.history_predecessor_digest(),
            sealed_segment_ends: guard.sealed_segment_ends(),
            oldest_retained_event_sequence: guard
                .canonical_event_retention_floor()
                .map_err(canonical_read_error)?,
            stream_token_authenticator: guard.stream_token_authenticator(),
            secondary,
        })
    }

    /// Captures canonical metadata from `guard`, pinning `at_epoch_id`'s
    /// retained best-chain prefix when present and intact so subsequent reads
    /// remain valid across appends or reorgs strictly above that pinned height.
    pub fn from_guard_for_epoch(
        secondary: Arc<RwLock<RocksDbCanonicalSecondary>>,
        guard: &RocksDbCanonicalSecondary,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Self, StorageReadError> {
        let mut reader = Self::from_guard(secondary, guard)?;
        let Some(requested_id) = at_epoch_id else {
            return Ok(reader);
        };
        if requested_id > reader.chain_epoch.id {
            return Ok(reader);
        }
        let pinned = match guard.chain_epoch_at(requested_id) {
            Ok(epoch) => epoch,
            Err(CanonicalStoreError::CanonicalEpochNotRetained { .. }) => return Ok(reader),
            Err(error) => return Err(canonical_read_error(error)),
        };
        let intact = pinned.visible_tip_height == BlockHeight::new(0)
            || guard
                .block_header_at(pinned.visible_tip_height)
                .map_err(canonical_read_error)?
                .is_some_and(|header| header.block_hash == pinned.visible_tip_hash);
        if intact {
            reader.epoch_guard = LockedEpochGuard::RetainedPrefix(pinned);
        }
        Ok(reader)
    }

    async fn read<Output>(
        &self,
        read: impl FnOnce(&RocksDbCanonicalSecondary) -> Result<Output, CanonicalStoreError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        let secondary = Arc::clone(&self.secondary);
        let epoch_guard = self.epoch_guard;
        off_reactor(move || {
            let guard = secondary.read();
            ensure_locked_epoch_intact(&guard, epoch_guard)?;
            let outcome = read(&guard);
            drop(guard);
            outcome.map_err(canonical_read_error)
        })
        .await
    }
}

fn ensure_admitted_view(guard: &RocksDbCanonicalSecondary) -> Result<(), StorageReadError> {
    if !guard.has_admitted_view() {
        return Err(StorageReadError::ReaderInvalidated {
            source: Box::new(UnadmittedSecondaryView),
        });
    }
    Ok(())
}

fn ensure_locked_epoch_intact(
    guard: &RocksDbCanonicalSecondary,
    epoch_guard: LockedEpochGuard,
) -> Result<(), StorageReadError> {
    ensure_admitted_view(guard)?;
    match epoch_guard {
        LockedEpochGuard::Exact(pinned_epoch) => {
            let current = guard.chain_epoch().map_err(canonical_read_error)?;
            if current.id != pinned_epoch.id
                || current.visible_tip_hash != pinned_epoch.visible_tip_hash
            {
                return Err(StorageReadError::ReaderInvalidated {
                    source: Box::new(SupersededCanonicalEpoch(pinned_epoch.id.value())),
                });
            }
        }
        LockedEpochGuard::RetainedPrefix(pinned_epoch) => {
            let current = guard.chain_epoch().map_err(canonical_read_error)?;
            if current.id == pinned_epoch.id
                && current.visible_tip_hash == pinned_epoch.visible_tip_hash
            {
                return Ok(());
            }
            let retained = match guard.chain_epoch_at(pinned_epoch.id) {
                Ok(epoch) => epoch,
                Err(CanonicalStoreError::CanonicalEpochNotRetained { .. }) => {
                    return Err(StorageReadError::ReaderInvalidated {
                        source: Box::new(SupersededCanonicalEpoch(pinned_epoch.id.value())),
                    });
                }
                Err(error) => return Err(canonical_read_error(error)),
            };
            let tip_matches = retained == pinned_epoch
                && (pinned_epoch.visible_tip_height == BlockHeight::new(0)
                    || guard
                        .block_header_at(pinned_epoch.visible_tip_height)
                        .map_err(canonical_read_error)?
                        .is_some_and(|header| header.block_hash == pinned_epoch.visible_tip_hash));
            if !tip_matches {
                return Err(StorageReadError::ReaderInvalidated {
                    source: Box::new(SupersededCanonicalEpoch(pinned_epoch.id.value())),
                });
            }
        }
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("pinned canonical epoch {0} was superseded by a concurrent reorg")]
struct SupersededCanonicalEpoch(u64);

#[derive(Debug, thiserror::Error)]
#[error("canonical secondary has no admitted READY view after catch-up failure")]
struct UnadmittedSecondaryView;

const REPLAY_FACT_STREAM_BUFFER: usize = 2;
const REPLAY_FACT_BATCH_SIZE: usize = 8;

type ReplayFactStreamItem = Result<(BlockHeight, Option<CanonicalBlockFacts>), StorageReadError>;

fn single_block_unfold_stream<R: CanonicalReader + Sync>(
    reader: &R,
    heights: Vec<BlockHeight>,
) -> CanonicalReplayFactsStream<'_> {
    Box::pin(futures_util::stream::unfold(
        (heights, 0usize),
        move |(heights, index)| async move {
            let height = *heights.get(index)?;
            let next_fact = reader
                .block_replay_facts_at(height)
                .await
                .map(|facts| (height, facts));
            Some((next_fact, (heights, index + 1)))
        },
    ))
}

fn collect_chunk_replay_facts(
    secondary: &RocksDbCanonicalSecondary,
    chunk: &[BlockHeight],
) -> Result<Vec<Option<CanonicalBlockFacts>>, StorageReadError> {
    let mut batch_facts = vec![None; chunk.len()];
    secondary
        .visit_block_replay_facts_at_heights(chunk, |idx, facts| {
            if let Some(slot) = batch_facts.get_mut(idx) {
                *slot = facts;
            }
            Ok::<(), CanonicalStoreError>(())
        })
        .map_err(canonical_read_error)?;
    Ok(batch_facts)
}

fn stream_batched_replay_facts(
    heights: &[BlockHeight],
    tx: &tokio::sync::mpsc::Sender<ReplayFactStreamItem>,
    mut read_chunk: impl FnMut(
        &[BlockHeight],
    ) -> Result<Vec<Option<CanonicalBlockFacts>>, StorageReadError>,
) {
    for chunk in heights.chunks(REPLAY_FACT_BATCH_SIZE) {
        let batch_facts = match read_chunk(chunk) {
            Ok(batch_facts) => batch_facts,
            Err(error) => {
                drop(tx.blocking_send(Err(error)));
                return;
            }
        };
        for (&height, facts) in chunk.iter().zip(batch_facts) {
            if tx.blocking_send(Ok((height, facts))).is_err() {
                return;
            }
        }
    }
}

fn stream_secondary_replay_facts(
    secondary: &RocksDbCanonicalSecondary,
    heights: &[BlockHeight],
    tx: &tokio::sync::mpsc::Sender<ReplayFactStreamItem>,
) {
    stream_batched_replay_facts(heights, tx, |chunk| {
        collect_chunk_replay_facts(secondary, chunk)
    });
}

fn stream_locked_replay_facts(
    secondary: &RwLock<RocksDbCanonicalSecondary>,
    epoch_guard: LockedEpochGuard,
    heights: &[BlockHeight],
    tx: &tokio::sync::mpsc::Sender<ReplayFactStreamItem>,
) {
    stream_batched_replay_facts(heights, tx, |chunk| {
        let guard = secondary.read();
        ensure_locked_epoch_intact(&guard, epoch_guard)?;
        collect_chunk_replay_facts(&guard, chunk)
    });
}

macro_rules! impl_rocksdb_canonical_reader_ops {
    ($ty:ty, { $($sync_methods:item)* }) => {
        #[async_trait]
        impl CanonicalReader for $ty {
            $($sync_methods)*

            async fn chain_epoch_at(
            &self,
            epoch_id: ChainEpochId,
        ) -> Result<Option<ChainEpoch>, StorageReadError> {
            // A locked secondary can catch up past this reader's fence while
            // a retained-prefix guard still admits the read.
            let fence_epoch_id = self.chain_epoch.id;
            self.read(move |secondary| {
                if epoch_id > fence_epoch_id {
                    return Ok(None);
                }
                match secondary.chain_epoch_at(epoch_id) {
                    Ok(epoch) => Ok(Some(epoch)),
                    Err(CanonicalStoreError::CanonicalEpochNotRetained { .. }) => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .await
        }

        async fn consensus_header_by_selector(
            &self,
            selector: BlockSelector,
        ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, StorageReadError> {
            match selector {
                BlockSelector::Height(height) => {
                    self.read(move |secondary| secondary.consensus_header_at(height)).await
                }
                BlockSelector::Hash(hash) => {
                    self.read(move |secondary| match secondary.block_hash_lookup(hash)? {
                        BlockHashLookup::Resolved(id) => secondary.consensus_header_at(id.height),
                        BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => Ok(None),
                    }).await
                }
                _ => Err(StorageReadError::InvalidRequest {
                    reason: "unsupported block selector".to_owned(),
                }),
            }
        }

        async fn history_proof(
            &self,
            plan: &zinder_store::light_client_proofs::HistoryProofPlan,
        ) -> Result<Option<zinder_core::history::HistoryProof>, StorageReadError> {
            let plan = plan.clone();
            self.read(move |secondary| secondary.history_proof(&plan)).await
        }

    async fn history_leaves(
        &self, range: zinder_core::BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageReadError> {
        self.read(move |secondary| secondary.history_leaves(range)).await
    }

        async fn block_header_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
            self.read(move |secondary| secondary.block_header_at(height))
                .await
        }

        async fn block_headers_at(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
            if heights.is_empty() {
                return Ok(Vec::new());
            }
            let heights_owned = heights.to_vec();
            self.read(move |secondary| secondary.block_headers_at(&heights_owned))
                .await
        }

        async fn block_hashes_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<BlockHash>, StorageReadError> {
            self.read(move |secondary| {
                let heights = range.into_iter().collect::<Vec<_>>();
                secondary
                    .block_headers_at(&heights)?
                    .into_iter()
                    .zip(heights)
                    .map(|(header, height)| {
                        header.map(|header| header.block_hash).ok_or(
                            CanonicalStoreError::ArtifactUnavailable {
                                family: ArtifactFamily::BlockHeader,
                                height,
                            },
                        )
                    })
                    .collect()
            })
            .await
        }

        async fn block_hash_lookup(
            &self,
            block_hash: BlockHash,
        ) -> Result<BlockHashLookup, StorageReadError> {
            self.read(move |secondary| secondary.block_hash_lookup(block_hash))
                .await
        }

        async fn block_header_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
            self.read(
                move |secondary| match secondary.block_hash_lookup(block_hash)? {
                    BlockHashLookup::Resolved(block_id) => {
                        secondary.block_header_at(block_id.height)
                    }
                    BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => Ok(None),
                },
            )
            .await
        }

        async fn compact_block_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<CompactBlock>, StorageReadError> {
            self.read(
                move |secondary| match secondary.block_hash_lookup(block_hash)? {
                    BlockHashLookup::Resolved(block_id) => secondary
                        .compact_block_at(block_id.height)?
                        .map(Some)
                        .ok_or(CanonicalStoreError::ArtifactUnavailable {
                            family: ArtifactFamily::CompactBlock,
                            height: block_id.height,
                        }),
                    BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => Ok(None),
                },
            )
            .await
        }

        async fn compact_block_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<CompactBlock>, StorageReadError> {
            self.read(move |secondary| secondary.compact_block_at(height))
                .await
        }

        async fn encoded_compact_block_at(
            &self,
            height: BlockHeight,
            selection: CompactBlockSpliceSelection,
        ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
            self.read(move |secondary| {
                Ok(secondary
                    .encoded_compact_block_at(height, selection)?
                    .map_or(
                        EncodedCompactBlockLookup::NotFound,
                        EncodedCompactBlockLookup::Block,
                    ))
            })
            .await
        }

        async fn encoded_compact_block_by_hash(
            &self,
            block_hash: BlockHash,
            selection: CompactBlockSpliceSelection,
        ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
            self.read(
                move |secondary| match secondary.block_hash_lookup(block_hash)? {
                    BlockHashLookup::Resolved(block_id) => secondary
                        .encoded_compact_block_at(block_id.height, selection)?
                        .map(EncodedCompactBlockLookup::Block)
                        .ok_or(CanonicalStoreError::ArtifactUnavailable {
                            family: ArtifactFamily::CompactBlock,
                            height: block_id.height,
                        }),
                    BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => {
                        Ok(EncodedCompactBlockLookup::NotFound)
                    }
                },
            )
            .await
        }

        async fn compact_blocks_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<CompactBlock>, StorageReadError> {
            self.read(move |secondary| secondary.compact_blocks_in_range(range))
                .await
        }

        async fn compact_blocks_in_range_up_to(
            &self,
            range: BlockHeightRange,
            order: HeightOrder,
            max_bytes: usize,
        ) -> Result<Vec<CompactBlock>, StorageReadError> {
            self.read(move |secondary| {
                secondary.compact_blocks_in_range_up_to(range, order, max_bytes)
            })
            .await
        }

        async fn encoded_compact_block_range_up_to(
            &self,
            request: EncodedCompactBlockRangeRequest,
            cancel: Option<Arc<AtomicBool>>,
        ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
            self.read(move |secondary| {
                secondary.encoded_compact_block_range_up_to(request, cancel.as_deref())
            })
            .await
        }

        fn try_read_cached_encoded_compact_block_range(
            &self,
            request: EncodedCompactBlockRangeRequest,
        ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
            self.try_read_cached_encoded_range(request)
        }

        async fn block_blob_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
            self.read(move |secondary| secondary.block_blob_at(height))
                .await
        }

        async fn block_blobs_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
            self.read(move |secondary| secondary.block_blobs_in_range(range))
                .await
        }

        async fn mined_transaction(
            &self,
            transaction_id: TransactionId,
        ) -> Result<Option<IndexedTransaction>, StorageReadError> {
            self.read(move |secondary| {
                let Some((location, transaction_blob)) =
                    secondary.transaction_location_and_blob_or_proven_absence(transaction_id)?
                else {
                    return Ok(None);
                };
                Ok(Some(IndexedTransaction {
                    location,
                    block_header: secondary.block_header_at(location.block_height)?,
                    transaction_blob,
                }))
            })
            .await
        }

        async fn mined_transaction_without_body(
            &self,
            transaction_id: TransactionId,
        ) -> Result<Option<IndexedTransaction>, StorageReadError> {
            self.read(move |secondary| {
                // A miss is a proven absence for the reason `mined_transaction`
                // gives. The transaction blob family is never read.
                let Some(location) =
                    secondary.transaction_location_or_proven_absence(transaction_id)?
                else {
                    return Ok(None);
                };
                Ok(Some(IndexedTransaction {
                    location,
                    block_header: secondary.block_header_at(location.block_height)?,
                    transaction_blob: None,
                }))
            })
            .await
        }

        async fn mined_transactions(
            &self,
            transaction_ids: &[TransactionId],
        ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
            if transaction_ids.is_empty() {
                return Ok(Vec::new());
            }
            let ids = transaction_ids.to_vec();
            self.read(move |secondary| {
                let located = secondary.transaction_locations_and_blobs(&ids)?;
                let heights: Vec<BlockHeight> = located
                    .iter()
                    .filter_map(|entry| entry.as_ref().map(|(location, _)| location.block_height))
                    .collect();
                let mut headers = secondary.block_headers_at(&heights)?.into_iter();
                Ok(located
                    .into_iter()
                    .map(|entry| {
                        entry.map(|(location, transaction_blob)| IndexedTransaction {
                            location,
                            block_header: headers.next().flatten(),
                            transaction_blob,
                        })
                    })
                    .collect())
            })
            .await
        }

        async fn tree_state_checkpoint_at_or_before(
            &self,
            height: BlockHeight,
        ) -> Result<Option<ServedTreeState>, StorageReadError> {
            self.read(move |secondary| secondary.tree_state_checkpoint_at_or_before(height))
                .await
        }

        async fn stored_tree_state_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<ServedTreeState>, StorageReadError> {
            self.read_with_activations(move |secondary, _activations| {
                secondary.stored_tree_state_at(height)
            })
            .await
        }

        async fn tree_state_lookup(
            &self,
            height: BlockHeight,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<TreeStateLookup>, StorageReadError> {
            self.read_with_activations(move |secondary, activations| match cancel {
                Some(cancelled) => {
                    secondary.tree_state_lookup_until_cancelled(height, activations, || {
                        cancelled.load(std::sync::atomic::Ordering::Relaxed)
                    })
                }
                None => secondary.tree_state_lookup(height, activations),
            })
            .await
        }

        async fn replay_tree_state(
            &self,
            replay: TreeStateReplay,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
            self.read_with_activations(move |secondary, activations| match cancel {
                Some(cancelled) => {
                    secondary.replay_tree_state_until_cancelled(&replay, activations, || {
                        cancelled.load(std::sync::atomic::Ordering::Relaxed)
                    })
                }
                None => secondary.replay_tree_state(&replay, activations),
            })
            .await
        }

        async fn subtree_roots(
            &self,
            range: SubtreeRootRange,
        ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
            self.read(move |secondary| secondary.subtree_roots(range))
                .await
        }

        async fn transaction_locations(
            &self,
            transaction_ids: &[TransactionId],
        ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
            if transaction_ids.is_empty() {
                return Ok(Vec::new());
            }
            let ids = transaction_ids.to_vec();
            self.read(move |secondary| secondary.transaction_locations(&ids))
                .await
        }

        async fn block_replay_facts_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
            self.read(move |secondary| secondary.block_replay_facts_at(height))
                .await
        }

        fn stream_block_replay_facts_at_heights(
            &self,
            heights: Vec<BlockHeight>,
        ) -> CanonicalReplayFactsStream<'_> {
            self.stream_replay_facts(heights)
        }

        async fn block_spent_outputs_within_budget(
            &self,
            height: BlockHeight,
            max_script_bytes: u64,
        ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
            self.read(move |secondary| {
                secondary.block_spent_outputs_within_budget(height, max_script_bytes)
            })
            .await
        }

        async fn block_spent_output_values_at_heights(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
            if heights.is_empty() {
                return Ok(Vec::new());
            }
            let heights = heights.to_vec();
            self.read(move |secondary| secondary.block_spent_output_values_at_heights(&heights))
                .await
        }

        async fn stored_final_note_commitment_roots_in_range(
            &self,
            range: BlockHeightRange,
            activations: &NetworkUpgradeActivations,
        ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
            let activations = activations.clone();
            self.read(move |secondary| {
                match secondary.stored_final_note_commitment_roots_in_range(range, &activations) {
                    Ok(roots) => Ok(Some(roots)),
                    Err(CanonicalStoreError::AdmissionRefused { .. }) => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .await
        }

        async fn displaced_block_summary_page(
            &self,
            after: Option<DisplacedBlockCursor>,
            limit: NonZeroU32,
        ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
            self.read(move |secondary| {
                secondary.displaced_block_summary_page(after.as_ref(), limit)
            })
            .await
        }

        async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
            self.read(RocksDbCanonicalSecondary::displaced_block_count)
                .await
        }

        async fn displaced_block_archive_coverage(
            &self,
        ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
            self.read(RocksDbCanonicalSecondary::displaced_block_archive_coverage)
                .await
        }

        async fn displaced_block_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<DisplacedBlock>, StorageReadError> {
            self.read(move |secondary| secondary.displaced_block_by_hash(block_hash))
                .await
        }

        async fn search_displaced_final_note_commitment_roots_page(
            &self,
            root: FinalNoteCommitmentRoot,
            after: Option<DisplacedRootCursor>,
            limit: NonZeroU32,
        ) -> Result<DisplacedFinalRootPage, StorageReadError> {
            self.read(move |secondary| {
                secondary.search_displaced_final_note_commitment_roots_page(
                    root,
                    after.as_ref(),
                    limit,
                )
            })
            .await
        }

        async fn wallet_chain_event_history(
            &self,
            from_cursor: Option<StreamCursorTokenV1>,
            family: ChainEventStreamFamily,
            max_events: NonZeroU32,
        ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
            self.read(move |secondary| {
                secondary.wallet_chain_event_history(ChainEventHistoryRequest::new_for_family(
                    from_cursor.as_ref(),
                    family,
                    max_events,
                ))
            })
            .await
        }

        async fn resolve_wallet_chain_event_stream_start(
            &self,
            start: EventStreamStartPosition,
            requested_family: ChainEventStreamFamily,
        ) -> Result<ChainEventStreamResume, StorageReadError> {
            self.read(move |secondary| {
                secondary.resolve_wallet_chain_event_stream_start(&start, requested_family)
            })
            .await
        }

        async fn wallet_chain_event_resume_point(
            &self,
            family: ChainEventStreamFamily,
        ) -> Result<ChainEventsResumePoint, StorageReadError> {
            self.read(move |secondary| secondary.wallet_chain_event_resume_point(family))
                .await
        }
        }
    };
}

impl RocksDbCanonicalReader {
    fn stream_replay_facts(&self, heights: Vec<BlockHeight>) -> CanonicalReplayFactsStream<'_> {
        if heights.is_empty() {
            return Box::pin(futures_util::stream::empty());
        }
        if drives_blocking_read() {
            return single_block_unfold_stream(self, heights);
        }
        let secondary = Arc::clone(&self.secondary);
        let span = tracing::Span::current();
        let (tx, rx) = tokio::sync::mpsc::channel(REPLAY_FACT_STREAM_BUFFER);
        tokio::task::spawn_blocking(move || {
            span.in_scope(|| stream_secondary_replay_facts(&secondary, &heights, &tx));
        });
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
    }

    async fn read_with_activations<Output>(
        &self,
        read: impl FnOnce(
            &RocksDbCanonicalSecondary,
            &NetworkUpgradeActivations,
        ) -> Result<Output, CanonicalStoreError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        let secondary = Arc::clone(&self.secondary);
        off_reactor(move || {
            let activations = admitted_activations(&secondary)?;
            read(&secondary, activations).map_err(canonical_read_error)
        })
        .await
    }
}

impl RocksDbLockedCanonicalReader {
    fn stream_replay_facts(&self, heights: Vec<BlockHeight>) -> CanonicalReplayFactsStream<'_> {
        if heights.is_empty() {
            return Box::pin(futures_util::stream::empty());
        }
        if drives_blocking_read() {
            return single_block_unfold_stream(self, heights);
        }
        let secondary = Arc::clone(&self.secondary);
        let epoch_guard = self.epoch_guard;
        let span = tracing::Span::current();
        let (tx, rx) = tokio::sync::mpsc::channel(REPLAY_FACT_STREAM_BUFFER);
        tokio::task::spawn_blocking(move || {
            span.in_scope(|| {
                stream_locked_replay_facts(&secondary, epoch_guard, &heights, &tx);
            });
        });
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
    }

    async fn read_with_activations<Output>(
        &self,
        read: impl FnOnce(
            &RocksDbCanonicalSecondary,
            &NetworkUpgradeActivations,
        ) -> Result<Output, CanonicalStoreError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        let secondary = Arc::clone(&self.secondary);
        let epoch_guard = self.epoch_guard;
        off_reactor(move || {
            let guard = secondary.read();
            ensure_locked_epoch_intact(&guard, epoch_guard)?;
            let activations = admitted_activations(&guard)?;
            let outcome = read(&guard, activations);
            drop(guard);
            outcome.map_err(canonical_read_error)
        })
        .await
    }

    #[expect(
        clippy::unused_self,
        reason = "Matches RocksDbCanonicalReader so the shared reader macro stays uniform."
    )]
    fn try_read_cached_encoded_range(
        &self,
        _request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
        None
    }
}

impl_rocksdb_canonical_reader_ops!(RocksDbLockedCanonicalReader, {
    fn network(&self) -> Network {
        self.network
    }

    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.activation_schedule.as_ref()
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        self.raw_blob_retention
    }

    fn reorg_window_blocks(&self) -> Option<u32> {
        Some(self.reorg_window_blocks)
    }

    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        self.light_client_proofs
            .then_some(crate::HistoryReadMode::Blocking)
    }

    fn event_fence(&self) -> CanonicalEventFence {
        self.event_fence
    }

    fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.history_bounds
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        Some(self.history_predecessor_digest)
    }

    fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        sealed_tip_at_or_below(&self.sealed_segment_ends, height)
    }

    fn oldest_retained_event_sequence(&self) -> u64 {
        self.oldest_retained_event_sequence
    }

    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        Some(self.stream_token_authenticator.clone())
    }
});

impl_rocksdb_canonical_reader_ops!(RocksDbCanonicalReader, {
    fn network(&self) -> Network {
        self.secondary.network()
    }

    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.secondary.network_upgrade_schedule()
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        self.secondary.raw_blob_retention()
    }

    fn reorg_window_blocks(&self) -> Option<u32> {
        Some(self.secondary.reorg_policy().reorg_window_blocks())
    }

    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        self.secondary
            .light_client_proofs()
            .then_some(crate::HistoryReadMode::Blocking)
    }

    fn event_fence(&self) -> CanonicalEventFence {
        self.secondary.event_fence()
    }

    fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.secondary.history_bounds()
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        Some(self.secondary.history_predecessor_digest())
    }

    fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
        sealed_tip_at_or_below(&self.generation.sealed_segment_ends, height)
    }

    fn oldest_retained_event_sequence(&self) -> u64 {
        self.generation.oldest_retained_event_sequence
    }

    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        Some(self.secondary.stream_token_authenticator())
    }
});

/// Returns the highest of `sealed_segment_ends`, which are in height order,
/// at or below `height`.
fn sealed_tip_at_or_below(sealed_segment_ends: &[BlockId], height: BlockHeight) -> Option<BlockId> {
    let ending_at_or_below = sealed_segment_ends.partition_point(|end| end.height <= height);
    sealed_segment_ends
        .get(..ending_at_or_below)?
        .last()
        .copied()
}

/// A [`WalletProjectionReader`] over one admitted `RocksDB` wallet secondary.
///
/// The reader shares the secondary, so its owner takes the secondary back,
/// for example to catch it up for a later source, only after every reader and
/// every read in flight has released it.
#[derive(Clone)]
pub struct RocksDbWalletReader {
    secondary: Arc<RocksDbWalletSecondary>,
}

impl RocksDbWalletReader {
    /// Admits `secondary` at its current READY source.
    ///
    /// The caller must not catch the secondary up while the reader holds it.
    #[must_use]
    pub fn new(secondary: impl Into<Arc<RocksDbWalletSecondary>>) -> Self {
        Self {
            secondary: secondary.into(),
        }
    }

    /// Runs `read` against the secondary off the async runtime.
    async fn read<Output>(
        &self,
        read: impl FnOnce(&RocksDbWalletSecondary) -> Result<Output, RocksDbWalletError>
        + Send
        + 'static,
    ) -> Result<Output, StorageReadError>
    where
        Output: Send + 'static,
    {
        let secondary = Arc::clone(&self.secondary);
        off_reactor(move || read(&secondary).map_err(wallet_read_error)).await
    }
}

#[async_trait]
impl WalletProjectionReader for RocksDbWalletReader {
    fn network(&self) -> Network {
        self.secondary.network()
    }

    fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        self.secondary.ready_evidence()
    }

    fn serves_post_quantum_addresses(&self) -> bool {
        true
    }

    fn prefers_batched_unspent_first_pages(&self) -> bool {
        true
    }

    async fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, StorageReadError> {
        self.read(move |secondary| {
            secondary.address_unspent_outputs_page_from_height(
                lock_hash,
                start_height,
                after,
                page_size,
            )
        })
        .await
    }

    async fn addresses_unspent_outputs_first_pages_from_height(
        &self,
        lock_hashes: Vec<TransparentLockHash>,
        start_height: BlockHeight,
        page_size: NonZeroU16,
    ) -> Result<Vec<WalletAddressUnspentOutputsPage>, StorageReadError> {
        if lock_hashes.is_empty() {
            return Ok(Vec::new());
        }
        self.read(move |secondary| {
            secondary.addresses_unspent_outputs_first_pages_from_height(
                &lock_hashes,
                start_height,
                page_size,
            )
        })
        .await
    }

    async fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, StorageReadError> {
        self.read(move |secondary| {
            secondary.address_transaction_history_range_page(
                lock_hash,
                height_range,
                after,
                page_size,
            )
        })
        .await
    }

    async fn total_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
    ) -> Result<u64, StorageReadError> {
        self.read(move |secondary| {
            Ok(secondary
                .address_balances(&addresses)?
                .into_iter()
                .fold(0_u64, u64::saturating_add))
        })
        .await
    }

    async fn outpoint_spend_statuses(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        end: SpendStatusReadEnd,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, StorageReadError> {
        self.read(move |secondary| {
            secondary.outpoint_spend_statuses(&outpoints, end == SpendStatusReadEnd::FirstNotFound)
        })
        .await
    }
}

/// Runs `read` on the blocking pool inside the caller's tracing span, or on
/// this thread when [`read_on_blocking_thread`](crate::read_on_blocking_thread)
/// drives the read here.
async fn off_reactor<Output>(
    read: impl FnOnce() -> Result<Output, StorageReadError> + Send + 'static,
) -> Result<Output, StorageReadError>
where
    Output: Send + 'static,
{
    if drives_blocking_read() {
        return read();
    }
    let span = tracing::Span::current();
    tokio::task::spawn_blocking(move || span.in_scope(read))
        .await
        .unwrap_or_else(|join_error| {
            Err(StorageReadError::ReadTaskFailed {
                reason: join_error.to_string(),
            })
        })
}

/// Returns the network-upgrade activations the canonical writer admitted
/// with `secondary`'s fence, which tree states are derived under.
fn admitted_activations(
    secondary: &RocksDbCanonicalSecondary,
) -> Result<&NetworkUpgradeActivations, StorageReadError> {
    secondary
        .network_upgrade_activations()
        .ok_or_else(|| StorageReadError::Unavailable {
            source: Box::new(ScheduleNotAdmitted),
        })
}

/// A tree-state read on a secondary that carries no writer-admitted
/// network-upgrade schedule.
#[derive(Debug, thiserror::Error)]
#[error("canonical reader carries no writer-admitted network-upgrade schedule")]
struct ScheduleNotAdmitted;

/// Converts a [`CanonicalStoreError`] from `RocksDB` canonical storage into a
/// backend-neutral [`StorageReadError`].
#[must_use]
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "CanonicalStoreError is non-exhaustive; every failure a request cannot cause is a storage failure"
)]
pub fn map_canonical_store_error(error: CanonicalStoreError) -> StorageReadError {
    if error.is_missing_table_file() {
        return StorageReadError::ReaderInvalidated {
            source: Box::new(error),
        };
    }
    match error {
        CanonicalStoreError::ArtifactUnavailable { family, height } => {
            StorageReadError::ArtifactUnavailable {
                family,
                key: ArtifactKey::BlockHeight(height),
            }
        }
        CanonicalStoreError::SubtreeRootUnavailable {
            protocol,
            subtree_index,
        } => StorageReadError::ArtifactUnavailable {
            family: ArtifactFamily::SubtreeRoot,
            key: ArtifactKey::SubtreeRootIndex {
                protocol,
                index: subtree_index,
            },
        },
        CanonicalStoreError::CanonicalHistoryUnavailable {
            first_available_height,
        } => StorageReadError::CanonicalHistoryUnavailable {
            first_available_height,
        },
        CanonicalStoreError::CanonicalEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        } => StorageReadError::ChainEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        },
        CanonicalStoreError::CanonicalEventCursorMalformed { reason } => {
            StorageReadError::ChainEventCursorInvalid { reason }
        }
        CanonicalStoreError::CanonicalEventCursorStoreReplaced { reason } => {
            StorageReadError::ChainEventStoreReplaced { reason }
        }
        CanonicalStoreError::CanonicalEventCursorUnknownVersion { .. } => {
            StorageReadError::ChainEventCursorInvalid {
                reason: "cursor version is unsupported",
            }
        }
        CanonicalStoreError::ArtifactCorrupt { family, reason } => {
            StorageReadError::ArtifactCorrupt { family, reason }
        }
        CanonicalStoreError::DisplacedArchiveInvalid { reason }
            if reason.contains("archive cursor") =>
        {
            StorageReadError::InvalidRequest { reason }
        }
        CanonicalStoreError::AdmissionRefused { reason, .. } => {
            StorageReadError::AdmissionRefused { reason }
        }
        error @ CanonicalStoreError::SchemaNotAdmitted { .. }
            if !error.awaits_schema_admission() =>
        {
            StorageReadError::AdmissionRefused {
                reason: error.to_string(),
            }
        }
        CanonicalStoreError::ReplayCancelled => StorageReadError::Cancelled,
        error @ CanonicalStoreError::ReaderInvalidated { .. } => {
            StorageReadError::ReaderInvalidated {
                source: Box::new(error),
            }
        }
        error @ CanonicalStoreError::SnapshotExpired { .. } => StorageReadError::Unavailable {
            source: Box::new(error),
        },
        other => StorageReadError::Unavailable {
            source: Box::new(other),
        },
    }
}

fn canonical_read_error(error: CanonicalStoreError) -> StorageReadError {
    map_canonical_store_error(error)
}

fn wallet_read_error(error: RocksDbWalletError) -> StorageReadError {
    if error.is_missing_table_file()
        || matches!(
            error,
            RocksDbWalletError::ReaderInvalidated { .. }
                | RocksDbWalletError::SnapshotExpired { .. }
        )
    {
        StorageReadError::ReaderInvalidated {
            source: Box::new(error),
        }
    } else {
        StorageReadError::Unavailable {
            source: Box::new(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt as _;
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
    };

    use super::*;

    async fn assert_stream_preserves_request_order(
        reader: &(dyn CanonicalReader + Sync),
        chain: &ChainFixture,
        heights: &[BlockHeight],
    ) -> eyre::Result<()> {
        let emitted: Vec<(BlockHeight, Option<CanonicalBlockFacts>)> = reader
            .stream_block_replay_facts_at_heights(heights.to_vec())
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(emitted.len(), heights.len());
        for (&expected_height, (actual_height, maybe_facts)) in heights.iter().zip(emitted) {
            assert_eq!(actual_height, expected_height);
            let expected_block = chain.block_at(expected_height);
            match (expected_block, maybe_facts) {
                (None, None) => {}
                (Some(block), Some(facts)) => {
                    assert_eq!(facts.block_header.height, block.height);
                    assert_eq!(facts.block_header.block_hash, block.hash);
                }
                (expected, actual) => {
                    eyre::bail!(
                        "replay facts mismatch at height {expected_height:?}: expected present={}, got present={}",
                        expected.is_some(),
                        actual.is_some()
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn stream_block_replay_facts_preserves_unsorted_misses_and_duplicates() -> eyre::Result<()>
    {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(10);
        let activations = sample_regtest_upgrade_activations();
        let mut writer =
            CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
        let (canonical_secondary, _wallet) = writer.serving_store_fixture()?.take_readers()?;
        let shared_secondary = Arc::new(RwLock::new(canonical_secondary));

        let locked_reader = {
            let guard = shared_secondary.read();
            RocksDbLockedCanonicalReader::from_guard(Arc::clone(&shared_secondary), &guard)?
        };
        let requested_heights = [0, 9, 3, 1, 9, 99, 5, 2, 7, 4, 6, 4]
            .into_iter()
            .map(BlockHeight::new)
            .collect::<Vec<_>>();

        assert_stream_preserves_request_order(&locked_reader, &chain, &requested_heights).await?;
        drop(locked_reader);

        let owned_secondary = Arc::try_unwrap(shared_secondary)
            .map_err(|_| eyre::eyre!("canonical secondary stayed shared"))?
            .into_inner();
        let secondary_reader = RocksDbCanonicalReader::new(owned_secondary)?;
        assert_stream_preserves_request_order(&secondary_reader, &chain, &requested_heights).await
    }

    #[tokio::test]
    async fn a_locked_reader_answers_no_epoch_above_its_fence_after_catch_up() -> eyre::Result<()> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4);
        let activations = sample_regtest_upgrade_activations();
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(3)),
            &activations,
        )?;
        let (canonical_secondary, _wallet) = writer.serving_store_fixture()?.take_readers()?;
        let shared_secondary = Arc::new(RwLock::new(canonical_secondary));
        let exact_reader = RocksDbLockedCanonicalReader::from_guard(
            Arc::clone(&shared_secondary),
            &shared_secondary.read(),
        )?;
        let fence = exact_reader.chain_epoch();
        let prefix_reader = RocksDbLockedCanonicalReader::from_guard_for_epoch(
            Arc::clone(&shared_secondary),
            &shared_secondary.read(),
            Some(fence.id),
        )?;

        writer.append_live_block(&chain)?;
        let _ = shared_secondary.write().try_catch_up()?;
        let appended_epoch_id = shared_secondary.read().chain_epoch()?.id;
        eyre::ensure!(
            appended_epoch_id > fence.id,
            "the secondary caught up past the fence"
        );

        assert_eq!(prefix_reader.chain_epoch_at(fence.id).await?, Some(fence));
        for absent in [0, appended_epoch_id.value(), u64::MAX] {
            assert_eq!(
                prefix_reader
                    .chain_epoch_at(ChainEpochId::new(absent))
                    .await?,
                None,
                "epoch {absent}"
            );
        }
        let exact_answer = exact_reader.chain_epoch_at(appended_epoch_id).await;
        assert!(
            matches!(
                exact_answer,
                Err(StorageReadError::ReaderInvalidated { .. })
            ),
            "an exact reader refuses reads after catch-up, got {exact_answer:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "exercises batched balance and spend-status semantics on one published fixture"
    )]
    async fn batched_wallet_reader_balances_and_spend_statuses_preserve_semantics()
    -> eyre::Result<()> {
        use zinder_core::{
            BlockId, TransactionId, TransparentInputKind, TransparentLockHash, TransparentOutPoint,
            TransparentOutpointSpendStatus, TransparentSpendFact, TransparentUnspentOutput,
        };
        use zinder_testkit::FixtureTransactionRows;

        use super::{RocksDbWalletReader, SpendStatusReadEnd, WalletProjectionReader};

        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
        let b1 = chain
            .block_at(BlockHeight::new(1))
            .cloned()
            .ok_or_else(|| eyre::eyre!("missing block 1"))?;
        let b2 = chain
            .block_at(BlockHeight::new(2))
            .cloned()
            .ok_or_else(|| eyre::eyre!("missing block 2"))?;
        let (addr_a, addr_b, addr_missing) = (
            TransparentLockHash::of_script_pub_key(&[0x51]),
            TransparentLockHash::of_script_pub_key(&[0x52]),
            TransparentLockHash::of_script_pub_key(&[0x53]),
        );
        let (tx_create, tx_spend) = (
            TransactionId::from_bytes([1; 32]),
            TransactionId::from_bytes([2; 32]),
        );
        let (out_unspent, out_spent, out_missing) = (
            TransparentOutPoint::new(tx_create, 0),
            TransparentOutPoint::new(tx_create, 1),
            TransparentOutPoint::new(TransactionId::from_bytes([9; 32]), 0),
        );
        let large_value = (u64::MAX / 2) + 10;
        let chain = chain
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                tx_create,
                b1.height,
                b1.hash,
                0,
                vec![1],
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                vec![0x51],
                out_unspent,
                large_value,
                b1.height,
                b1.hash,
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                vec![0x52],
                out_spent,
                750,
                b1.height,
                b1.hash,
            ))
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                tx_spend,
                b2.height,
                b2.hash,
                0,
                vec![2],
            ))
            .with_transparent_spend_fact(TransparentSpendFact::new(
                out_spent, 0, tx_spend, 0, b2.height, b2.hash, 750, addr_b, b1.height, b1.hash,
            ));
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain),
            &sample_regtest_upgrade_activations(),
        )?;
        let (_canonical, wallet_secondary) = writer.serving_store_fixture()?.take_readers()?;
        let wallet = RocksDbWalletReader::new(wallet_secondary);

        assert_eq!(wallet.total_address_balance(Vec::new()).await?, 0);
        assert_eq!(wallet.total_address_balance(vec![addr_missing]).await?, 0);
        assert_eq!(
            wallet
                .total_address_balance(vec![addr_a, addr_b, addr_missing])
                .await?,
            large_value
        );
        assert_eq!(
            wallet.total_address_balance(vec![addr_a, addr_a]).await?,
            u64::MAX
        );

        let spent = TransparentOutpointSpendStatus::SpentBy {
            transaction_id: tx_spend,
            input_kind: TransparentInputKind::Script,
            input_index: 0,
            block: BlockId::new(b2.height, b2.hash),
        };
        let query = vec![out_unspent, out_missing, out_spent];
        assert_eq!(
            wallet
                .outpoint_spend_statuses(query.clone(), SpendStatusReadEnd::AllOutpoints)
                .await?,
            vec![
                TransparentOutpointSpendStatus::Unspent,
                TransparentOutpointSpendStatus::NotFound,
                spent,
            ]
        );
        assert_eq!(
            wallet
                .outpoint_spend_statuses(query, SpendStatusReadEnd::FirstNotFound)
                .await?,
            vec![
                TransparentOutpointSpendStatus::Unspent,
                TransparentOutpointSpendStatus::NotFound,
            ]
        );
        Ok(())
    }
}
