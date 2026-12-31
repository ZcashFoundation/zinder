//! Swappable canonical reader slot shared by light-wallet serving.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use arc_swap::ArcSwap;
use tokio::sync::watch;
use tonic::Status;
use zinder_core::{ChainEpoch, CompactBlock, NetworkUpgradeActivations};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_query::{
    ArtifactKey, CanonicalReader, EncodedCompactBlockLookup, IntoArcServedReader, QueryError,
    ServedCanonicalReader, StorageReadError, read_on_blocking_thread, status_from_query_error,
};
use zinder_store::{ArtifactFamily, CompactBlockSpliceSelection, EncodedCompactBlockRangeRequest};

use crate::block_methods::{
    ChunkRead, ChunkReadFailure, ChunkReadOutcome, ChunkView, CompactBlockReads,
    EncodedChunkReadOutcome, RequestedBlock,
};
use crate::block_range::{FirstChunkHold, chunk_through_tip};
use crate::recapture::captured_read_status;

/// The canonical reader light-wallet serving answers from, which its owner
/// replaces with the reader of each newer generation.
///
/// Clones share one slot. A request captures the current reader when it
/// starts and holds it until it no longer reads, so a replaced reader stays
/// open until its last read has ended. A block-range chunk after the first
/// captures the reader on the blocking thread that reads it and drops it
/// before its blocks are converted, so the stream holds a generation only
/// during that storage read.
#[derive(Clone)]
pub struct CanonicalReaderSlot {
    current: Arc<ArcSwap<ServedCanonicalReader>>,
    /// Changes on every publication, so a read can wait for a newer reader.
    publication: Arc<watch::Sender<()>>,
}

impl CanonicalReaderSlot {
    /// Creates a slot that serves `reader`.
    #[must_use]
    pub fn new(reader: impl IntoArcServedReader) -> Self {
        Self {
            current: Arc::new(ArcSwap::from(reader.into_arc_served_reader())),
            publication: Arc::new(watch::Sender::new(())),
        }
    }

    /// Returns the reader the slot serves now.
    #[must_use]
    pub fn capture(&self) -> Arc<ServedCanonicalReader> {
        self.current.load_full()
    }

    /// Returns whether `reader` is still the generation currently published in
    /// this slot, without cloning or dropping its reference count.
    #[must_use]
    pub fn is_current(&self, reader: &Arc<ServedCanonicalReader>) -> bool {
        let current = self.current.load();
        current.same_generation(reader)
    }

    /// Returns the visible tip height of the currently published reader without
    /// cloning or dropping its reference count.
    #[must_use]
    pub fn peek_visible_tip_height(&self) -> zinder_core::BlockHeight {
        self.current.load().chain_epoch().visible_tip_height
    }

    /// Serves `reader` from now on and returns the reader it replaces, which
    /// requests that captured it may still hold.
    #[must_use]
    pub fn publish(&self, reader: impl IntoArcServedReader) -> Arc<ServedCanonicalReader> {
        let replaced = self.current.swap(reader.into_arc_served_reader());
        self.publication.send_replace(());
        replaced
    }

    fn is_postgres_view(&self, view: &ChunkView<Arc<ServedCanonicalReader>>) -> bool {
        match view {
            ChunkView::Captured(reader) => reader.is_postgres(),
            ChunkView::Current => self.current.load().is_postgres(),
        }
    }
}

/// Light-wallet serving reads at the reader a request captures, so every
/// read of one view answers at that reader's fence.
impl CompactBlockReads for CanonicalReaderSlot {
    type View = Arc<ServedCanonicalReader>;

    fn is_postgres(&self) -> bool {
        self.current.load().is_postgres()
    }

    fn capture_view(
        &self,
    ) -> impl Future<Output = Result<Arc<ServedCanonicalReader>, Status>> + Send {
        std::future::ready(Ok(self.capture()))
    }

    fn subscribe_publications(&self) -> Option<watch::Receiver<()>> {
        Some(self.publication.subscribe())
    }

    fn peek_visible_tip_height(
        &self,
    ) -> impl Future<Output = Result<zinder_core::BlockHeight, Status>> + Send {
        std::future::ready(Ok(Self::peek_visible_tip_height(self)))
    }

    fn view_chain_epoch(view: &Arc<ServedCanonicalReader>) -> ChainEpoch {
        view.chain_epoch()
    }

    fn view_history_bounds(
        &self,
        view: &Arc<ServedCanonicalReader>,
    ) -> Option<zinder_core::CanonicalHistoryBounds> {
        Some(view.history_bounds())
    }

    fn view_activations(
        &self,
        view: &Arc<ServedCanonicalReader>,
    ) -> impl Future<Output = Result<NetworkUpgradeActivations, Status>> + Send {
        std::future::ready(
            view.network_upgrade_schedule()
                .map(|schedule| schedule.activations().clone())
                .ok_or_else(|| {
                    Status::failed_precondition(
                        "canonical reader carries no writer-admitted network-upgrade schedule",
                    )
                }),
        )
    }

    async fn tip_block_time(&self, view: &Arc<ServedCanonicalReader>) -> Result<i64, Status> {
        view.block_header_at(view.chain_epoch().visible_tip_height)
            .await
            .map_err(storage_status)?
            .map(|header| header.block_time)
            .ok_or_else(|| Status::unavailable("the served tip has no stored block header"))
    }

    async fn read_compact_block(
        &self,
        view: &Arc<ServedCanonicalReader>,
        block: RequestedBlock,
    ) -> Result<CompactBlock, Status> {
        match block {
            RequestedBlock::Height(height) => view
                .compact_block_at(height)
                .await
                .map_err(storage_status)?
                .ok_or_else(|| {
                    status_from_query_error(&QueryError::ArtifactUnavailable {
                        family: ArtifactFamily::CompactBlock,
                        key: ArtifactKey::BlockHeight(height),
                    })
                }),
            // The reader resolves the hash and reads its block in one read.
            RequestedBlock::Hash(block_hash) => view
                .compact_block_by_hash(block_hash)
                .await
                .map_err(storage_status)?
                .ok_or_else(|| status_from_query_error(&QueryError::BlockNotInBestChain)),
        }
    }

    async fn read_encoded_compact_block(
        &self,
        view: &Arc<ServedCanonicalReader>,
        block: RequestedBlock,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, Status> {
        let lookup = match block {
            RequestedBlock::Height(height) => view
                .encoded_compact_block_at(height, selection)
                .await
                .map_err(storage_status)?,
            // The reader resolves the hash and splices its block in one storage read.
            RequestedBlock::Hash(block_hash) => view
                .encoded_compact_block_by_hash(block_hash, selection)
                .await
                .map_err(storage_status)?,
        };
        match lookup {
            EncodedCompactBlockLookup::Block(encoded) => Ok(Some(encoded)),
            EncodedCompactBlockLookup::NotFound => Err(match block {
                RequestedBlock::Height(height) => {
                    status_from_query_error(&QueryError::ArtifactUnavailable {
                        family: ArtifactFamily::CompactBlock,
                        key: ArtifactKey::BlockHeight(height),
                    })
                }
                RequestedBlock::Hash(_) => {
                    status_from_query_error(&QueryError::BlockNotInBestChain)
                }
            }),
            EncodedCompactBlockLookup::Unsupported => Ok(None),
        }
    }

    fn try_read_cached_encoded_compact_block_chunk(
        &self,
        view: Option<&Self::View>,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<EncodedChunkReadOutcome<Self::View>> {
        if view.map_or_else(|| self.current.load().is_postgres(), |r| r.is_postgres()) {
            return None;
        }
        let reader = view.map_or_else(|| self.capture(), Arc::clone);
        let read_at = reader.chain_epoch();
        let request = EncodedCompactBlockRangeRequest {
            range: chunk_through_tip(read_at.visible_tip_height, request.range, request.order)?,
            ..request
        };
        let started_at = Instant::now();
        let outcome = reader.try_read_cached_encoded_compact_block_range(request)?;
        let read_duration = started_at.elapsed();
        drop(reader);
        outcome.ok().map(|range| EncodedChunkReadOutcome::Direct {
            read_at,
            range,
            read_duration,
        })
    }

    fn retains_first_chunk_hold_on_blocking_read(&self, view: &Self::View) -> bool {
        !view.is_postgres()
    }

    async fn read_encoded_compact_block_chunk(
        &self,
        view: ChunkView<Self::View>,
        request: EncodedCompactBlockRangeRequest,
        cancel: Arc<AtomicBool>,
    ) -> EncodedChunkReadOutcome<Self::View> {
        self.read_encoded_compact_block_chunk_holding(view, request, cancel, None)
            .await
            .0
    }

    async fn read_encoded_compact_block_chunk_holding(
        &self,
        view: ChunkView<Self::View>,
        request: EncodedCompactBlockRangeRequest,
        cancel: Arc<AtomicBool>,
        hold: Option<FirstChunkHold>,
    ) -> (EncodedChunkReadOutcome<Self::View>, Option<FirstChunkHold>) {
        if cancel.load(Ordering::Acquire) {
            return (
                EncodedChunkReadOutcome::Failed {
                    read_duration: None,
                    failure: ChunkReadFailure::Failed(Status::cancelled(
                        "block-range stream cancelled",
                    )),
                },
                hold,
            );
        }
        if self.is_postgres_view(&view) {
            return (
                read_encoded_chunk_async(self, view, request, &cancel).await,
                hold,
            );
        }
        let peek_epoch = match &view {
            ChunkView::Captured(reader) => reader.chain_epoch(),
            ChunkView::Current => self.current.load().chain_epoch(),
        };
        if chunk_through_tip(peek_epoch.visible_tip_height, request.range, request.order).is_none()
        {
            return (
                EncodedChunkReadOutcome::Failed {
                    read_duration: None,
                    failure: ChunkReadFailure::TipBelowChunk(peek_epoch),
                },
                hold,
            );
        }
        let slot = self.clone();
        let span = tracing::Span::current();
        tokio::task::spawn_blocking(move || {
            let outcome =
                span.in_scope(|| read_encoded_chunk_on_this_thread(&slot, view, request, &cancel));
            // Keep `hold` after `outcome` in the return tuple so a cancelled
            // caller drops the chunk before releasing the slot and permit.
            (outcome, hold)
        })
        .await
        .unwrap_or_else(|error| {
            (
                EncodedChunkReadOutcome::Failed {
                    read_duration: None,
                    failure: ChunkReadFailure::Failed(status_from_query_error(
                        &QueryError::BlockingTaskFailed {
                            reason: error.to_string(),
                        },
                    )),
                },
                None,
            )
        })
    }

    async fn read_compact_block_chunk<Output, Convert>(
        &self,
        read: ChunkRead<Arc<ServedCanonicalReader>>,
        convert: Convert,
    ) -> ChunkReadOutcome<Output>
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
    {
        self.read_compact_block_chunk_holding(read, convert, None)
            .await
    }

    async fn read_compact_block_chunk_holding<Output, Convert>(
        &self,
        read: ChunkRead<Arc<ServedCanonicalReader>>,
        convert: Convert,
        hold: Option<FirstChunkHold>,
    ) -> ChunkReadOutcome<Output>
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
    {
        if self.is_postgres_view(&read.view) {
            let outcome = read_chunk_async(self, read, convert).await;
            drop(hold);
            return outcome;
        }
        let slot = self.clone();
        let span = tracing::Span::current();
        let (outcome, hold) = tokio::task::spawn_blocking(move || {
            let outcome = span.in_scope(|| read_chunk_on_this_thread(&slot, read, convert));
            // Keep `hold` after `outcome` in the return tuple so a cancelled
            // caller drops the chunk before releasing the slot and permit.
            (outcome, hold)
        })
        .await
        .unwrap_or_else(|error| {
            (
                ChunkReadOutcome::unread(ChunkReadFailure::Failed(status_from_query_error(
                    &QueryError::BlockingTaskFailed {
                        reason: error.to_string(),
                    },
                ))),
                None,
            )
        });
        drop(hold);
        outcome
    }
}

const INLINE_CHUNK_CONVERT_BYTES_THRESHOLD: usize = 64 * 1024;

fn estimated_compact_blocks_bytes(blocks: &[CompactBlock]) -> usize {
    blocks.iter().fold(0_usize, |acc, block| {
        let tx_bytes = block.transactions().iter().fold(0_usize, |tx_acc, tx| {
            let body = &tx.data;
            let fields = body.sapling_spends.len().saturating_mul(32)
                + body.sapling_outputs.len().saturating_mul(116)
                + body.orchard_actions.len().saturating_mul(148)
                + body.ironwood_actions.len().saturating_mul(148)
                + body.transparent_inputs.len().saturating_mul(40)
                + body.transparent_outputs.len().saturating_mul(48)
                + body.post_quantum_inputs.len().saturating_mul(40)
                + body.post_quantum_outputs.len().saturating_mul(48);
            tx_acc.saturating_add(48).saturating_add(fields)
        });
        acc.saturating_add(96).saturating_add(tx_bytes)
    })
}

async fn convert_chunk_blocks<Output, Convert>(
    read_at: ChainEpoch,
    blocks: Vec<CompactBlock>,
    convert: Convert,
) -> Result<Output, ChunkReadFailure>
where
    Output: Send + 'static,
    Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
{
    if estimated_compact_blocks_bytes(&blocks) < INLINE_CHUNK_CONVERT_BYTES_THRESHOLD {
        return Ok(convert(read_at, blocks));
    }
    let span = tracing::Span::current();
    tokio::task::spawn_blocking(move || span.in_scope(|| convert(read_at, blocks)))
        .await
        .map_err(|error| {
            ChunkReadFailure::Failed(status_from_query_error(&QueryError::BlockingTaskFailed {
                reason: error.to_string(),
            }))
        })
}

async fn read_chunk_async<Output, Convert>(
    slot: &CanonicalReaderSlot,
    read: ChunkRead<Arc<ServedCanonicalReader>>,
    convert: Convert,
) -> ChunkReadOutcome<Output>
where
    Output: Send + 'static,
    Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
{
    let ChunkRead {
        chunk,
        order,
        max_bytes,
        view,
        cancel,
    } = read;
    if cancel.load(Ordering::Acquire) {
        return ChunkReadOutcome::unread(ChunkReadFailure::Failed(Status::cancelled(
            "block-range stream cancelled",
        )));
    }
    let (reader, is_current) = match view {
        ChunkView::Captured(reader) => (reader, false),
        ChunkView::Current => (slot.capture(), true),
    };
    let read_at = reader.chain_epoch();
    let Some(chunk) = chunk_through_tip(read_at.visible_tip_height, chunk, order) else {
        return ChunkReadOutcome::unread(ChunkReadFailure::TipBelowChunk(read_at));
    };
    let started_at = Instant::now();
    let blocks = if is_current {
        reader
            .compact_blocks_in_range_up_to_current(chunk, order, max_bytes)
            .await
    } else {
        reader
            .compact_blocks_in_range_up_to(chunk, order, max_bytes)
            .await
    };
    let read_duration = started_at.elapsed();
    drop(reader);
    if cancel.load(Ordering::Acquire) {
        return ChunkReadOutcome {
            read_duration: Some(read_duration),
            converted: Err(ChunkReadFailure::Failed(Status::cancelled(
                "block-range stream cancelled",
            ))),
        };
    }
    let converted = match blocks {
        Ok(blocks) => convert_chunk_blocks(read_at, blocks, convert).await,
        Err(error) => Err(ChunkReadFailure::Failed(storage_status(error))),
    };
    ChunkReadOutcome {
        read_duration: Some(read_duration),
        converted,
    }
}

async fn read_encoded_chunk_async(
    slot: &CanonicalReaderSlot,
    view: ChunkView<Arc<ServedCanonicalReader>>,
    request: EncodedCompactBlockRangeRequest,
    cancel: &Arc<AtomicBool>,
) -> EncodedChunkReadOutcome<Arc<ServedCanonicalReader>> {
    if cancel.load(Ordering::Acquire) {
        return EncodedChunkReadOutcome::Failed {
            read_duration: None,
            failure: ChunkReadFailure::Failed(Status::cancelled("block-range stream cancelled")),
        };
    }
    let (reader, was_captured) = match view {
        ChunkView::Captured(reader) => (reader, true),
        ChunkView::Current => (slot.capture(), false),
    };
    let read_at = reader.chain_epoch();
    let Some(range) = chunk_through_tip(read_at.visible_tip_height, request.range, request.order)
    else {
        drop(reader);
        return EncodedChunkReadOutcome::Failed {
            read_duration: None,
            failure: ChunkReadFailure::TipBelowChunk(read_at),
        };
    };
    let request = EncodedCompactBlockRangeRequest { range, ..request };
    let started_at = Instant::now();
    let outcome = if was_captured {
        reader
            .encoded_compact_block_range_up_to(request, Some(Arc::clone(cancel)))
            .await
    } else {
        reader
            .encoded_compact_block_range_up_to_current(request, Some(Arc::clone(cancel)))
            .await
    };
    let read_duration = started_at.elapsed();
    finalize_encoded_chunk_outcome(
        outcome,
        reader,
        was_captured,
        read_at,
        read_duration,
        cancel,
    )
}

/// Reads one chunk through the canonical read interface on the calling
/// blocking thread and converts its blocks there.
///
/// A later chunk captures the current generation here, on the thread that
/// reads it, so a read waiting for a blocking thread holds no generation.
/// The generation is dropped before the blocks are converted, and the read
/// stage leaves out the wait for this thread.
fn read_chunk_on_this_thread<Output>(
    slot: &CanonicalReaderSlot,
    read: ChunkRead<Arc<ServedCanonicalReader>>,
    convert: impl FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output,
) -> ChunkReadOutcome<Output> {
    let ChunkRead {
        chunk,
        order,
        max_bytes,
        view,
        cancel,
    } = read;
    if cancel.load(Ordering::Acquire) {
        return ChunkReadOutcome::unread(ChunkReadFailure::Failed(Status::cancelled(
            "block-range stream cancelled",
        )));
    }
    let (reader, is_current) = match view {
        ChunkView::Captured(reader) => (reader, false),
        ChunkView::Current => (slot.capture(), true),
    };
    let read_at = reader.chain_epoch();
    let Some(chunk) = chunk_through_tip(read_at.visible_tip_height, chunk, order) else {
        return ChunkReadOutcome::unread(ChunkReadFailure::TipBelowChunk(read_at));
    };
    let started_at = Instant::now();
    let blocks = if is_current {
        read_on_blocking_thread(
            reader.compact_blocks_in_range_up_to_current(chunk, order, max_bytes),
        )
    } else {
        read_on_blocking_thread(reader.compact_blocks_in_range_up_to(chunk, order, max_bytes))
    };
    let read_duration = started_at.elapsed();
    drop(reader);
    if cancel.load(Ordering::Acquire) {
        return ChunkReadOutcome {
            read_duration: Some(read_duration),
            converted: Err(ChunkReadFailure::Failed(Status::cancelled(
                "block-range stream cancelled",
            ))),
        };
    }
    ChunkReadOutcome {
        read_duration: Some(read_duration),
        converted: blocks
            .map(|blocks| convert(read_at, blocks))
            .map_err(|error| ChunkReadFailure::Failed(storage_status(error))),
    }
}

/// Reads one encoded chunk on the calling blocking thread.
///
/// Captures the current generation inside the blocking worker for later encoded
/// chunks so waiting in a saturated blocking pool does not retain a retired
/// generation, then drops the reader before returning.
fn read_encoded_chunk_on_this_thread(
    slot: &CanonicalReaderSlot,
    view: ChunkView<Arc<ServedCanonicalReader>>,
    request: EncodedCompactBlockRangeRequest,
    cancel: &Arc<AtomicBool>,
) -> EncodedChunkReadOutcome<Arc<ServedCanonicalReader>> {
    if cancel.load(Ordering::Acquire) {
        return EncodedChunkReadOutcome::Failed {
            read_duration: None,
            failure: ChunkReadFailure::Failed(Status::cancelled("block-range stream cancelled")),
        };
    }
    let (reader, was_captured) = match view {
        ChunkView::Captured(reader) => (reader, true),
        ChunkView::Current => (slot.capture(), false),
    };
    let read_at = reader.chain_epoch();
    let Some(range) = chunk_through_tip(read_at.visible_tip_height, request.range, request.order)
    else {
        drop(reader);
        return EncodedChunkReadOutcome::Failed {
            read_duration: None,
            failure: ChunkReadFailure::TipBelowChunk(read_at),
        };
    };
    let request = EncodedCompactBlockRangeRequest { range, ..request };
    let started_at = Instant::now();
    let outcome = if was_captured {
        read_on_blocking_thread(
            reader.encoded_compact_block_range_up_to(request, Some(Arc::clone(cancel))),
        )
    } else {
        read_on_blocking_thread(
            reader.encoded_compact_block_range_up_to_current(request, Some(Arc::clone(cancel))),
        )
    };
    let read_duration = started_at.elapsed();
    finalize_encoded_chunk_outcome(
        outcome,
        reader,
        was_captured,
        read_at,
        read_duration,
        cancel,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Maps one encoded chunk read result with its capture flag and timing metadata without duplicating async/blocking branches."
)]
fn finalize_encoded_chunk_outcome(
    outcome: Result<Option<zinder_store::EncodedCompactBlockRange>, StorageReadError>,
    reader: Arc<ServedCanonicalReader>,
    was_captured: bool,
    read_at: ChainEpoch,
    read_duration: std::time::Duration,
    cancel: &Arc<AtomicBool>,
) -> EncodedChunkReadOutcome<Arc<ServedCanonicalReader>> {
    match outcome {
        Ok(Some(range)) => {
            drop(reader);
            if cancel.load(Ordering::Acquire) {
                EncodedChunkReadOutcome::Failed {
                    read_duration: Some(read_duration),
                    failure: ChunkReadFailure::Failed(Status::cancelled(
                        "block-range stream cancelled",
                    )),
                }
            } else {
                EncodedChunkReadOutcome::Direct {
                    read_at,
                    range,
                    read_duration,
                }
            }
        }
        Ok(None) => {
            if was_captured {
                EncodedChunkReadOutcome::Fallback(ChunkView::Captured(reader))
            } else {
                drop(reader);
                EncodedChunkReadOutcome::Fallback(ChunkView::Current)
            }
        }
        Err(error) => {
            drop(reader);
            let status = if matches!(error, StorageReadError::Cancelled) {
                Status::cancelled("block-range stream cancelled")
            } else {
                storage_status(error)
            };
            EncodedChunkReadOutcome::Failed {
                read_duration: Some(read_duration),
                failure: ChunkReadFailure::Failed(status),
            }
        }
    }
}

fn storage_status(error: StorageReadError) -> Status {
    captured_read_status(&QueryError::canonical_read(error))
}

#[cfg(test)]
pub(crate) fn light_wallet_adapter_for_test(
    slot: CanonicalReaderSlot,
) -> Result<crate::LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>, zinder_source::SourceError>
{
    let network = slot.capture().chain_epoch().network;
    let node = zinder_source::ZebraJsonRpcSource::new(
        network,
        "http://127.0.0.1:9",
        zinder_source::NodeAuth::None,
        std::time::Duration::from_secs(1),
    )?;
    Ok(crate::LightwalletdGrpcAdapter::for_light_wallet(
        slot,
        node,
        zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
        zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        zinder_query::ForwardedReadLimit::default(),
    ))
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId,
        ChainTipMetadata, CompactBlock, CompactChainMetadata, Network, UnixTimestampMillis,
    };

    use super::{
        INLINE_CHUNK_CONVERT_BYTES_THRESHOLD, convert_chunk_blocks, estimated_compact_blocks_bytes,
    };

    #[tokio::test]
    async fn convert_chunk_blocks_runs_inline_below_threshold_and_offloads_above() {
        let epoch = ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(1),
            visible_tip_hash: BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([1; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        };
        let empty_block = |height: u32| {
            CompactBlock::empty(
                BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([1; 32])),
                BlockHash::from_bytes([0; 32]),
                0,
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            )
        };

        let caller_thread = std::thread::current().id();
        let small = vec![empty_block(1)];
        assert!(estimated_compact_blocks_bytes(&small) < INLINE_CHUNK_CONVERT_BYTES_THRESHOLD);
        let inline_thread = convert_chunk_blocks(epoch, small, |_, _| std::thread::current().id())
            .await
            .ok();
        assert_eq!(inline_thread, Some(caller_thread));

        let large: Vec<CompactBlock> = (1..=800).map(empty_block).collect();
        assert!(estimated_compact_blocks_bytes(&large) >= INLINE_CHUNK_CONVERT_BYTES_THRESHOLD);
        let offloaded_thread =
            convert_chunk_blocks(epoch, large, |_, _| std::thread::current().id())
                .await
                .ok();
        assert!(offloaded_thread.is_some());
        assert_ne!(offloaded_thread, Some(caller_thread));
    }

    #[tokio::test]
    async fn local_canonical_reader_slot_retains_first_chunk_hold_on_blocking_read()
    -> eyre::Result<()> {
        use crate::block_methods::CompactBlockReads as _;
        use crate::block_range::{
            BlockRangeStreamLimit, FirstChunkHold, LocalReadLane, RangeReadBackend,
        };
        use std::{num::NonZeroU32, sync::Arc, time::Duration};

        let chain = zinder_testkit::ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut fixture =
            zinder_testkit::WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = fixture.take_readers()?;
        drop(wallet);
        let slot = super::CanonicalReaderSlot::new(Arc::new(
            zinder_query::RocksDbCanonicalReader::new(canonical)?,
        ));
        let view = slot.capture();
        assert!(slot.retains_first_chunk_hold_on_blocking_read(&view));

        let limit = BlockRangeStreamLimit::new(NonZeroU32::MIN).with_max_wait(Duration::ZERO);
        let mut held_permits = limit.hold_free_encoded_range_read_permits();
        let hold = FirstChunkHold::new(limit.open().await?, held_permits.pop());
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        let request = zinder_store::EncodedCompactBlockRangeRequest {
            range,
            order: zinder_store::HeightOrder::Ascending,
            selection: zinder_store::ShieldedProjectionSelection::DEFAULT_SHIELDED,
            include_transparent: false,
            include_pq_transparent: false,
            output: zinder_store::EncodedCompactBlockOutput::Blocks,
            max_bytes: 1024 * 1024,
            enforce_wire_fee_limit: true,
        };
        let (_outcome, hold) = slot
            .read_encoded_compact_block_chunk_holding(
                crate::block_methods::ChunkView::Captured(view),
                request,
                Arc::default(),
                Some(hold),
            )
            .await;
        assert!(hold.is_some());
        assert!(limit.has_no_free_slots());
        drop(hold);
        assert!(!limit.has_no_free_slots());
        assert!(
            limit
                .try_encoded_range_read_permit_for(
                    RangeReadBackend::Local,
                    LocalReadLane::SparseOrOpening,
                )
                .is_some()
        );
        drop(held_permits);
        Ok(())
    }
}
