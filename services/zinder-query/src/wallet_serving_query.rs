//! Wallet query implementation over admitted canonical and wallet stores.

use std::{
    collections::HashSet,
    future::ready,
    num::{NonZeroU16, NonZeroU32},
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use tokio::sync::mpsc;
use tracing::Instrument as _;
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, BlockSelector, CanonicalHistoryBounds,
    ChainEpoch, ChainEpochId, ChainValuePoolsAtTip, CompactBlockNullifiers, CompactPool,
    MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, MinedTransaction, MinedTransactionChainContext,
    NetworkUpgradeActivations, RawTransactionBytes, StandardFee, TransactionId,
    TransparentAddressBalance, TransparentAddressTxIndexArtifact, TransparentLockHash,
    TransparentOutPoint, TransparentOutpointSpendStatus, TxStatus, VisibleTipPin,
};
use zinder_proto::capabilities::{
    self, CHAIN_BROADCAST_TRANSACTION_V1, CHAIN_READ_FULL_BLOCK_AT_V1,
    CHAIN_READ_FULL_BLOCK_RANGE_V1,
};
use zinder_source::TransactionBroadcaster;
use zinder_store::{
    ArtifactFamily, BlockHashLookup, ChainEventStreamFamily, ChainEventStreamResume,
    ChainEventsResumePoint, EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder,
    RawBlobRetention, ServedTreeState, StreamCursorTokenV1,
};
use zinder_wallet_projection::{
    WalletAddressTransactionKey, WalletCanonicalSourceIdentity, WalletProjectionSourcePosition,
};

use crate::{
    AdmittedIngestControl, ArtifactKey, BlockHeaderAtEpoch, BlockIdAtEpoch,
    COMPACT_BLOCK_STREAM_SUB_READ_BYTES, ChainEpochHold, ChainEvents, CompactBlockAtEpoch,
    CompactBlockRange, CompactBlockRangeRead, CompactBlockStream, DEFAULT_MAX_COMPACT_BLOCK_RANGE,
    DEFAULT_MAX_FULL_BLOCK_RANGE, EncodedCompactBlockRangeRead, FULL_BLOCK_STREAM_CHANNEL_CAPACITY,
    FULL_BLOCK_STREAM_SUB_READ_BLOCKS, FullBlock, FullBlockStream, IndexedTransaction,
    NativeWalletEndpointCapabilities, NetworkUpgradeSchedule, OrderedBroadcaster,
    PostgresLiveMempool, QueryError, ServedNetworkUpgrades, ServedTipSnapshot, ServedTreeStateHex,
    SettledTipBlock, SpendStatusReadEnd, SubtreeRoots, TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE,
    TransactionStatus, TransparentAddressTxIds, TransparentAddressTxIdsInRangeRequest,
    TransparentAddressUnspentOutputs, TransparentAddressUnspentOutputsRequest,
    TransparentAddressesUnspentOutputsBatchRequest, TransparentOutpointSpendStatuses, TreeState,
    TreeStateFrontiers, UpstreamNodeCapabilities, VisibleTipBlock, WalletProjectionReader,
    WalletQueryApi, WalletServingPairSlot, WalletServingReadPair,
    broadcast_byte_budget::BroadcastByteBudget,
    compact_range_stream::{self, CompactRangeRead, CompactRangeRequest, RangeBinding},
    node_broadcast::{EndpointVerifications, NodeChainValuePools},
    serving_read,
    transparent_unspent_output_stream::OnDemandAfterFirstPage,
    tree_state_replay_limit::{
        CachedTreeState, DEFAULT_TREE_STATE_REPLAY_WAIT, ReaderGeneration, ReadyState, ReplayKey,
        ReplayedState, Selection, TreeStateReplayLimit, read_missing_height,
    },
    validate_block_range, validate_subtree_root_range,
};

const TRANSPARENT_HISTORY_CURSOR_MAGIC: [u8; 4] = *b"zth1";
const TRANSPARENT_HISTORY_CURSOR_LEN: usize = 174;

/// Exact continuation state for one native transparent-history page.
///
/// The cursor carries the immutable wallet source that issued it. A publisher
/// can replace the serving pair between client page requests, so resuming with
/// only the ordered row key could otherwise combine histories from two forks.
#[derive(Clone, Copy)]
struct TransparentHistoryCursor {
    source: WalletCanonicalSourceIdentity,
    after: WalletAddressTransactionKey,
}

impl TransparentHistoryCursor {
    fn issue(
        source: WalletCanonicalSourceIdentity,
        after: WalletAddressTransactionKey,
    ) -> StreamCursorTokenV1 {
        let source_position = source.source_position();
        let sequence_digest = source.source_sequence_digest();
        let settled_tip = source.settled_tip();
        let mut encoded = Vec::with_capacity(TRANSPARENT_HISTORY_CURSOR_LEN);
        encoded.extend_from_slice(&TRANSPARENT_HISTORY_CURSOR_MAGIC);
        encoded.extend_from_slice(&source_position.chain_epoch_id.value().to_be_bytes());
        append_block_id(&mut encoded, source_position.tip);
        encoded.extend_from_slice(&source_position.event_sequence.to_be_bytes());
        encoded.extend_from_slice(&sequence_digest.version().value().to_be_bytes());
        encoded.extend_from_slice(&sequence_digest.block_count().to_be_bytes());
        encoded.extend_from_slice(&sequence_digest.as_bytes());
        append_block_id(&mut encoded, settled_tip);
        encoded.extend_from_slice(after.as_bytes());
        StreamCursorTokenV1::from_bytes(encoded)
    }

    fn parse(cursor: &StreamCursorTokenV1) -> Result<Self, QueryError> {
        Self::decode(cursor.as_bytes())
    }

    /// Chain epoch of the pair that issued this cursor.
    fn chain_epoch_id(self) -> ChainEpochId {
        self.source.source_position().chain_epoch_id
    }

    /// Returns the key to resume after when `expected_source` issued this
    /// cursor.
    fn resume_on(
        self,
        expected_source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletAddressTransactionKey, QueryError> {
        if self.source != expected_source {
            return Err(QueryError::ChainEpochPinUnavailable {
                chain_epoch_id: self.chain_epoch_id(),
            });
        }
        Ok(self.after)
    }

    fn decode(encoded: &[u8]) -> Result<Self, QueryError> {
        if encoded.len() != TRANSPARENT_HISTORY_CURSOR_LEN
            || !encoded.starts_with(&TRANSPARENT_HISTORY_CURSOR_MAGIC)
        {
            return Err(invalid_transparent_history_cursor());
        }

        let chain_epoch_id = ChainEpochId::new(u64::from_be_bytes(cursor_bytes(encoded, 4..12)?));
        let tip = decode_block_id(encoded, 12)?;
        let event_sequence = u64::from_be_bytes(cursor_bytes(encoded, 48..56)?);
        let digest_version = u16::from_be_bytes(cursor_bytes(encoded, 56..58)?);
        let digest_version = CanonicalBlockFactsSequenceDigestVersion::try_from(digest_version)
            .map_err(|_| invalid_transparent_history_cursor())?;
        let digest_block_count = u64::from_be_bytes(cursor_bytes(encoded, 58..66)?);
        let digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            digest_version,
            digest_block_count,
            cursor_bytes(encoded, 66..98)?,
        );
        let settled_tip = decode_block_id(encoded, 98)?;
        if chain_epoch_id.value() == 0
            || event_sequence == 0
            || digest.block_count() == 0
            || !settled_tip_is_within_source(tip, settled_tip)
        {
            return Err(invalid_transparent_history_cursor());
        }
        let after = WalletAddressTransactionKey::decode(&encoded[134..])
            .map_err(|_| invalid_transparent_history_cursor())?;
        Ok(Self {
            source: WalletCanonicalSourceIdentity::new(
                WalletProjectionSourcePosition::new(chain_epoch_id, tip, event_sequence),
                digest,
                settled_tip,
            ),
            after,
        })
    }
}

fn append_block_id(encoded: &mut Vec<u8>, block_id: BlockId) {
    encoded.extend_from_slice(&block_id.height.value().to_be_bytes());
    encoded.extend_from_slice(&block_id.hash.as_bytes());
}

fn decode_block_id(encoded: &[u8], start: usize) -> Result<BlockId, QueryError> {
    let height = BlockHeight::new(u32::from_be_bytes(cursor_bytes(encoded, start..start + 4)?));
    let hash = BlockHash::from_bytes(cursor_bytes(encoded, start + 4..start + 36)?);
    Ok(BlockId::new(height, hash))
}

fn settled_tip_is_within_source(source_tip: BlockId, settled_tip: BlockId) -> bool {
    settled_tip.height < source_tip.height
        || (settled_tip.height == source_tip.height && settled_tip.hash == source_tip.hash)
}

fn cursor_bytes<const N: usize>(
    encoded: &[u8],
    range: std::ops::Range<usize>,
) -> Result<[u8; N], QueryError> {
    encoded
        .get(range)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(invalid_transparent_history_cursor)
}

fn invalid_transparent_history_cursor() -> QueryError {
    QueryError::TransparentHistoryCursorInvalid {
        reason: "cursor is not a native transparent-history continuation",
    }
}

fn validate_transparent_history_cursor_key(
    key: WalletAddressTransactionKey,
    request: &TransparentAddressTxIdsInRangeRequest,
) -> Result<(), QueryError> {
    if key.lock_hash() != request.lock_hash {
        return Err(QueryError::TransparentHistoryCursorInvalid {
            reason: "cursor address does not match request address",
        });
    }
    let height = key.block_height();
    if height < request.start_height || height > request.end_height {
        return Err(QueryError::TransparentHistoryCursorInvalid {
            reason: "cursor height is outside request range",
        });
    }
    Ok(())
}

#[cfg(test)]
mod schedule_attestation_tests;
#[cfg(test)]
mod subtree_root_tests;

mod compact_witnesses;

#[cfg(test)]
mod tests {
    use std::{error::Error, sync::Arc, time::Duration};

    use zinder_canonical_facts::{
        CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
    };
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, ChainEpochId, Network, TransparentLockHash, TxStatus,
    };
    use zinder_testkit::{
        ChainFixture, FixtureTransactionRows, WalletServingStoreFixture,
        sample_regtest_upgrade_activations,
    };
    use zinder_wallet_projection::{
        WalletAddressTransactionKey, WalletCanonicalSourceIdentity, WalletProjectionSourcePosition,
    };

    use super::{
        QueryError, TransparentAddressTxIdsInRangeRequest, TransparentHistoryCursor,
        validate_transparent_history_cursor_key,
    };

    use crate::{
        RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi, WalletServingPairSlot,
        WalletServingQuery, WalletServingReadPair,
        observed_canonical_reader::ObservedCanonicalReader,
    };

    #[tokio::test(start_paused = true)]
    async fn transaction_deadline_includes_waiting_for_a_replacement_reader()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let reader = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        reader.fail_next_mined_transaction();
        let pair = Arc::new(WalletServingReadPair::new(
            reader,
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let epoch = pair.chain_epoch().id;
        let slot = WalletServingPairSlot::new(Arc::clone(&pair));
        let query = WalletServingQuery::from_serving_pair_slot(slot);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(200);

        let lookup = query
            .transaction(
                zinder_core::TransactionId::from_bytes([0x89; 32]),
                Some(epoch),
                Some(deadline),
            )
            .await;

        assert!(matches!(
            lookup,
            Err(QueryError::CanonicalTransactionReadTimedOut)
        ));
        assert_eq!(tokio::time::Instant::now(), deadline);
        assert!(pair.has_missing_table_file());
        Ok(())
    }

    /// A status-only lookup on a store that retains bodies never makes the
    /// body read, so a failing body read cannot fail it.
    #[tokio::test(start_paused = true)]
    async fn transaction_status_never_reads_a_retained_body() -> Result<(), Box<dyn Error>> {
        let mined_id = zinder_core::TransactionId::from_bytes([0x5c; 32]);
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(zinder_store::RawBlobRetention::All)
            .extend_blocks(1);
        let tip = chain
            .blocks()
            .last()
            .cloned()
            .ok_or("missing fixture tip")?;
        let chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            mined_id,
            tip.height,
            tip.hash,
            0,
            b"retained-body".to_vec(),
        ));
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let reader = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        // The body read is `mined_transaction`; make it fail.
        reader.fail_next_mined_transaction();
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::<ObservedCanonicalReader>::clone(&reader),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::clone(&pair),
        ));

        let lookup = query.transaction_status(mined_id, None).await?;

        let TxStatus::Mined(mined) = lookup.status else {
            return Err(format!("expected a mined status, got {:?}", lookup.status).into());
        };
        assert_eq!(mined.location.transaction_id, mined_id);
        assert_eq!(mined.location.block_height, tip.height);
        assert_eq!(mined.raw_transaction_bytes, None);
        assert!(!pair.has_missing_table_file());
        Ok(())
    }

    #[test]
    fn transparent_history_continuation_rejects_pair_replacement_and_preserves_current_paging()
    -> Result<(), Box<dyn Error>> {
        let first_page_source = source_identity(1, 0x11);
        let replacement_pair_source = source_identity(1, 0x22);
        let address = TransparentLockHash::from_bytes([0xa5; 32]);
        let first_page_after = WalletAddressTransactionKey::new(address, BlockHeight::new(12), 0);
        let second_page_after = WalletAddressTransactionKey::new(address, BlockHeight::new(13), 0);
        let first_page_cursor =
            TransparentHistoryCursor::issue(first_page_source, first_page_after);

        // The pair remains current while the client reads its second page.
        assert_eq!(
            resume_cursor(&first_page_cursor, first_page_source)?,
            first_page_after
        );
        let second_page_cursor =
            TransparentHistoryCursor::issue(first_page_source, second_page_after);
        assert_eq!(
            resume_cursor(&second_page_cursor, first_page_source)?,
            second_page_after
        );

        // A pair replacement between pages must never resume its raw key on
        // the replacement fork.
        let Err(error) = resume_cursor(&first_page_cursor, replacement_pair_source) else {
            return Err("replacement pair unexpectedly accepted prior-page cursor".into());
        };
        assert!(matches!(
            error,
            QueryError::ChainEpochPinUnavailable {
                chain_epoch_id
            } if chain_epoch_id == ChainEpochId::new(1)
        ));

        Ok(())
    }

    #[test]
    fn malformed_transparent_history_continuation_remains_invalid_input()
    -> Result<(), Box<dyn Error>> {
        let source = source_identity(1, 0x11);
        let malformed = zinder_store::StreamCursorTokenV1::from_bytes(vec![0; 40]);
        let Err(error) = resume_cursor(&malformed, source) else {
            return Err("malformed transparent-history cursor unexpectedly resumed".into());
        };
        assert!(matches!(
            error,
            QueryError::TransparentHistoryCursorInvalid { .. }
        ));
        Ok(())
    }

    #[test]
    fn structurally_impossible_transparent_history_source_is_invalid_input()
    -> Result<(), Box<dyn Error>> {
        let source = source_identity(1, 0x11);
        let after = WalletAddressTransactionKey::new(
            TransparentLockHash::from_bytes([0xa5; 32]),
            BlockHeight::new(12),
            0,
        );
        let cursor = TransparentHistoryCursor::issue(source, after);
        let mut zero_event_sequence = cursor.as_bytes().to_vec();
        let Some(event_sequence) = zero_event_sequence.get_mut(48..56) else {
            return Err("transparent-history cursor did not contain an event sequence".into());
        };
        event_sequence.fill(0);
        let zero_event_sequence =
            zinder_store::StreamCursorTokenV1::from_bytes(zero_event_sequence);

        let Err(error) = resume_cursor(&zero_event_sequence, source) else {
            return Err("zero event sequence unexpectedly resumed".into());
        };
        assert!(matches!(
            error,
            QueryError::TransparentHistoryCursorInvalid { .. }
        ));

        let mut zero_digest_block_count = cursor.as_bytes().to_vec();
        let Some(digest_block_count) = zero_digest_block_count.get_mut(58..66) else {
            return Err("transparent-history cursor did not contain a digest block count".into());
        };
        digest_block_count.fill(0);
        let zero_digest_block_count =
            zinder_store::StreamCursorTokenV1::from_bytes(zero_digest_block_count);
        let Err(error) = resume_cursor(&zero_digest_block_count, source) else {
            return Err("zero digest block count unexpectedly resumed".into());
        };
        assert!(matches!(
            error,
            QueryError::TransparentHistoryCursorInvalid { .. }
        ));

        Ok(())
    }

    #[test]
    fn transparent_history_continuation_must_match_its_request_scope() -> Result<(), Box<dyn Error>>
    {
        let request_address = TransparentLockHash::from_bytes([0xa5; 32]);
        let request = TransparentAddressTxIdsInRangeRequest {
            lock_hash: request_address,
            start_height: BlockHeight::new(10),
            end_height: BlockHeight::new(20),
            max_entries: std::num::NonZeroU32::MIN,
            from_cursor: None,
        };
        let other_address = WalletAddressTransactionKey::new(
            TransparentLockHash::from_bytes([0xa6; 32]),
            BlockHeight::new(12),
            0,
        );
        let Err(error) = validate_transparent_history_cursor_key(other_address, &request) else {
            return Err("address-mismatched cursor unexpectedly validated".into());
        };
        assert!(matches!(
            error,
            QueryError::TransparentHistoryCursorInvalid {
                reason: "cursor address does not match request address"
            }
        ));

        let outside_range =
            WalletAddressTransactionKey::new(request_address, BlockHeight::new(21), 0);
        let Err(error) = validate_transparent_history_cursor_key(outside_range, &request) else {
            return Err("range-mismatched cursor unexpectedly validated".into());
        };
        assert!(matches!(
            error,
            QueryError::TransparentHistoryCursorInvalid {
                reason: "cursor height is outside request range"
            }
        ));

        Ok(())
    }

    fn resume_cursor(
        cursor: &zinder_store::StreamCursorTokenV1,
        expected_source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletAddressTransactionKey, QueryError> {
        TransparentHistoryCursor::parse(cursor)?.resume_on(expected_source)
    }

    fn source_identity(chain_epoch: u64, hash_byte: u8) -> WalletCanonicalSourceIdentity {
        let tip = BlockId::new(BlockHeight::new(13), BlockHash::from_bytes([hash_byte; 32]));
        WalletCanonicalSourceIdentity::new(
            WalletProjectionSourcePosition::new(ChainEpochId::new(chain_epoch), tip, 9),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                13,
                [hash_byte; 32],
            ),
            tip,
        )
    }
}

/// Exact-fence wallet query over canonical and wallet-projection stores.
///
/// An epoch pin succeeds when it names the current pair's epoch or the epoch
/// of a pair the [`WalletServingPairSlot`] still retains. This composition
/// reports [`QueryError::ChainEpochPinUnavailable`] for every other epoch.
///
/// Every method captures its pair on the async side and then runs the whole
/// store read on the blocking pool. The secondaries use direct I/O, so a cache
/// miss is a synchronous `pread`; keeping one on a reactor thread would stall
/// the ops listener and the gRPC connection drivers sharing that runtime.
///
/// A tree state at a height without a stored checkpoint is reconstructed from
/// stored compact blocks. The query and its clones run at most one such
/// reconstruction per available CPU at once. A reconstruction that finds
/// every slot taken waits for one, by default up to
/// [`DEFAULT_TREE_STATE_REPLAY_WAIT`](crate::DEFAULT_TREE_STATE_REPLAY_WAIT)
/// alongside at most
/// [`DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT`](crate::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT)
/// other requests per slot, and is otherwise refused with
/// [`QueryError::TreeStateReplayLimitReached`].
#[derive(Clone)]
pub struct WalletServingQuery<Broadcaster, NativeIngest = ()> {
    serving_pair_slot: WalletServingPairSlot,
    broadcaster: Broadcaster,
    native_ingest: NativeIngest,
    tree_state_replays: TreeStateReplayLimit,
    compact_block_stream_sub_read_bytes: usize,
    broadcast_bytes: BroadcastByteBudget,
    native_endpoint_capabilities: NativeWalletEndpointCapabilities,
    node_verifications: Option<EndpointVerifications>,
    cold_transactions: Option<Arc<crate::cold_transaction::ColdTransactionSource>>,
}

impl<Broadcaster, NativeIngest> std::fmt::Debug for WalletServingQuery<Broadcaster, NativeIngest> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pair = self.capture_pair();
        formatter
            .debug_struct("WalletServingQuery")
            .field("canonical_fence", &pair.canonical_fence())
            .field("wallet_fence", &pair.wallet_source())
            .field(
                "native_endpoint_capabilities",
                &self.native_endpoint_capabilities,
            )
            .finish_non_exhaustive()
    }
}

/// The served canonical reader's raw-blob retention, and whether it issues
/// follow checkpoints.
fn served_canonical_traits(serving_pair_slot: &WalletServingPairSlot) -> (RawBlobRetention, bool) {
    serving_pair_slot.with_ephemeral(|pair| {
        let canonical = pair.canonical();
        (
            canonical.raw_blob_retention(),
            canonical.stream_token_authenticator().is_some(),
        )
    })
}

impl WalletServingQuery<()> {
    /// Builds a storage-only query over a swappable slot of already-admitted
    /// immutable pairs.
    ///
    /// Every [`WalletQueryApi`] method captures one `Arc` from this slot before
    /// reading. A publisher can therefore atomically replace the pair without
    /// changing the canonical or wallet reader observed by an in-flight request.
    /// The query advertises no transaction broadcast until
    /// [`WalletServingQuery::with_node_broadcast`] installs a node endpoint.
    #[must_use]
    pub fn from_serving_pair_slot(serving_pair_slot: WalletServingPairSlot) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let proofs = serving_pair_slot.light_client_proofs();
        Self {
            native_endpoint_capabilities:
                NativeWalletEndpointCapabilities::for_wallet_serving_pair(raw_blob_retention)
                    .with_follow_checkpoints(issues_checkpoints)
                    .with_light_client_proofs(proofs),
            serving_pair_slot,
            broadcaster: (),
            native_ingest: (),
            tree_state_replays: TreeStateReplayLimit::for_available_parallelism(
                DEFAULT_TREE_STATE_REPLAY_WAIT,
            ),
            compact_block_stream_sub_read_bytes: COMPACT_BLOCK_STREAM_SUB_READ_BYTES,
            broadcast_bytes: BroadcastByteBudget::process(),
            node_verifications: None,
            cold_transactions: None,
        }
    }
}

impl WalletServingQuery<(), crate::InProcessWriter> {
    /// Builds an in-process `ChainIndex` query backed by the host's live
    /// mempool owner without loopback `IngestControl` traffic.
    #[must_use]
    pub fn in_process_chain_index(
        serving_pair_slot: WalletServingPairSlot,
        writer: crate::InProcessWriter,
    ) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let proofs = serving_pair_slot.light_client_proofs();
        let storage_only = WalletServingQuery::from_serving_pair_slot(serving_pair_slot);
        Self {
            native_endpoint_capabilities:
                NativeWalletEndpointCapabilities::for_in_process_chain_index(raw_blob_retention)
                    .with_follow_checkpoints(issues_checkpoints)
                    .with_light_client_proofs(proofs),
            serving_pair_slot: storage_only.serving_pair_slot,
            broadcaster: (),
            native_ingest: writer,
            tree_state_replays: storage_only.tree_state_replays,
            compact_block_stream_sub_read_bytes: storage_only.compact_block_stream_sub_read_bytes,
            broadcast_bytes: storage_only.broadcast_bytes,
            node_verifications: None,
            cold_transactions: None,
        }
    }

    /// Builds an in-process `ChainIndex` and `WalletIndex` query backed by the
    /// host's live mempool owner without loopback `IngestControl` traffic.
    #[must_use]
    pub fn in_process_wallet_index(
        serving_pair_slot: WalletServingPairSlot,
        writer: crate::InProcessWriter,
    ) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let proofs = serving_pair_slot.light_client_proofs();
        let storage_only = WalletServingQuery::from_serving_pair_slot(serving_pair_slot);
        Self {
            native_endpoint_capabilities:
                NativeWalletEndpointCapabilities::for_in_process_wallet_index(raw_blob_retention)
                    .with_follow_checkpoints(issues_checkpoints)
                    .with_light_client_proofs(proofs),
            serving_pair_slot: storage_only.serving_pair_slot,
            broadcaster: (),
            native_ingest: writer,
            tree_state_replays: storage_only.tree_state_replays,
            compact_block_stream_sub_read_bytes: storage_only.compact_block_stream_sub_read_bytes,
            broadcast_bytes: storage_only.broadcast_bytes,
            node_verifications: None,
            cold_transactions: None,
        }
    }
}

impl WalletServingQuery<()> {
    /// Builds a storage-only `ChainIndex` query over a slot of
    /// [canonical-only](WalletServingReadPair::canonical_only) pairs.
    ///
    /// It advertises no `WalletIndex` capability, and no transaction lookup
    /// or mempool read, which need a live mempool;
    /// [`WalletServingQuery::postgres_chain_index`] adds the one a
    /// `PostgreSQL` writer publishes. Like
    /// [`WalletServingQuery::from_serving_pair_slot`], it advertises no
    /// transaction broadcast until
    /// [`WalletServingQuery::with_node_broadcast`] installs a node endpoint.
    #[must_use]
    pub fn chain_index_only(serving_pair_slot: WalletServingPairSlot) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let proofs = serving_pair_slot.light_client_proofs();
        Self {
            native_endpoint_capabilities: NativeWalletEndpointCapabilities::for_chain_index(
                raw_blob_retention,
            )
            .with_follow_checkpoints(issues_checkpoints)
            .with_light_client_proofs(proofs),
            ..Self::from_serving_pair_slot(serving_pair_slot)
        }
    }
}

impl WalletServingQuery<(), PostgresLiveMempool> {
    /// Builds the `ChainIndex` query of a deployment on `PostgreSQL` storage
    /// over a slot of [canonical-only](WalletServingReadPair::canonical_only)
    /// pairs.
    ///
    /// It reads the live mempool from the writer's mempool tables through
    /// `mempool`, so it serves transaction lookup and mempool reads without
    /// ingest control, and advertises no `WalletIndex` capability. It
    /// advertises no transaction broadcast until
    /// [`WalletServingQuery::with_node_broadcast`] installs a node endpoint.
    #[must_use]
    pub fn postgres_chain_index(
        serving_pair_slot: WalletServingPairSlot,
        mempool: PostgresLiveMempool,
    ) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let proofs = serving_pair_slot.light_client_proofs();
        let storage_only = WalletServingQuery::from_serving_pair_slot(serving_pair_slot);
        Self {
            native_endpoint_capabilities:
                NativeWalletEndpointCapabilities::for_postgres_chain_index(raw_blob_retention)
                    .with_follow_checkpoints(issues_checkpoints)
                    .with_light_client_proofs(proofs),
            serving_pair_slot: storage_only.serving_pair_slot,
            broadcaster: (),
            native_ingest: mempool,
            tree_state_replays: storage_only.tree_state_replays,
            compact_block_stream_sub_read_bytes: storage_only.compact_block_stream_sub_read_bytes,
            broadcast_bytes: storage_only.broadcast_bytes,
            node_verifications: None,
            cold_transactions: None,
        }
    }

    /// Builds the `ChainIndex` and `WalletIndex` query of a deployment on
    /// `PostgreSQL` storage over a slot of converged canonical and wallet
    /// projection pairs.
    ///
    /// It reads the live mempool from the writer's mempool tables through
    /// `mempool`, so it serves transaction lookup and mempool reads without
    /// ingest control, and advertises both `ChainIndex` and `WalletIndex`
    /// capabilities. It advertises no transaction broadcast until
    /// [`WalletServingQuery::with_node_broadcast`] installs a node endpoint.
    #[must_use]
    pub fn postgres_wallet_index(
        serving_pair_slot: WalletServingPairSlot,
        mempool: PostgresLiveMempool,
    ) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let storage_only = WalletServingQuery::from_serving_pair_slot(serving_pair_slot);
        Self {
            native_endpoint_capabilities:
                NativeWalletEndpointCapabilities::for_postgres_wallet_index(raw_blob_retention)
                    .with_follow_checkpoints(issues_checkpoints),
            serving_pair_slot: storage_only.serving_pair_slot,
            broadcaster: (),
            native_ingest: mempool,
            tree_state_replays: storage_only.tree_state_replays,
            compact_block_stream_sub_read_bytes: storage_only.compact_block_stream_sub_read_bytes,
            broadcast_bytes: storage_only.broadcast_bytes,
            node_verifications: None,
            cold_transactions: None,
        }
    }
}

impl<Broadcaster> WalletServingQuery<Broadcaster, crate::InProcessWriter> {
    pub(crate) const fn in_process_writer(&self) -> &crate::InProcessWriter {
        &self.native_ingest
    }
}

impl<Broadcaster, NativeIngest> WalletServingQuery<Broadcaster, NativeIngest> {
    /// Reads the chain value pools from the query's node, bound to the epoch
    /// the query served when the read started.
    pub(crate) async fn node_chain_value_pools_at_tip(
        &self,
    ) -> Result<ChainValuePoolsAtTip, QueryError>
    where
        Broadcaster: NodeChainValuePools,
        NativeIngest: Sync,
    {
        serving_read::record("chain_value_pools_at_tip", None, async {
            let chain_epoch = self.capture_pair().chain_epoch();
            self.track_broadcast_height();
            let value_pools = self
                .broadcaster
                .chain_value_pools_at_tip()
                .await
                .map_err(QueryError::Node)?;
            Ok(ChainValuePoolsAtTip::from_source(chain_epoch, value_pools))
        })
        .await
    }
}

impl<Broadcaster> WalletServingQuery<Broadcaster, PostgresLiveMempool> {
    pub(crate) const fn postgres_live_mempool(&self) -> &PostgresLiveMempool {
        &self.native_ingest
    }
}

impl WalletServingQuery<(), AdmittedIngestControl> {
    /// Builds the storage-only native query from an exact pair and admitted
    /// ingest control.
    ///
    /// The native instantiation is the only exact-pair query accepted by the
    /// standard native gRPC adapter. It advertises no transaction broadcast
    /// until [`WalletServingQuery::with_node_broadcast`] installs a node
    /// endpoint.
    #[must_use]
    pub fn from_admitted_native_serving_pair(
        serving_pair_slot: WalletServingPairSlot,
        ingest_control: AdmittedIngestControl,
    ) -> Self {
        let (raw_blob_retention, issues_checkpoints) = served_canonical_traits(&serving_pair_slot);
        let proofs = serving_pair_slot.light_client_proofs();
        Self {
            native_endpoint_capabilities:
                NativeWalletEndpointCapabilities::for_admitted_native_wallet_query(
                    raw_blob_retention,
                    &ingest_control,
                )
                .with_follow_checkpoints(issues_checkpoints)
                .with_light_client_proofs(proofs),
            serving_pair_slot,
            broadcaster: (),
            native_ingest: ingest_control,
            tree_state_replays: TreeStateReplayLimit::for_available_parallelism(
                DEFAULT_TREE_STATE_REPLAY_WAIT,
            ),
            compact_block_stream_sub_read_bytes: COMPACT_BLOCK_STREAM_SUB_READ_BYTES,
            broadcast_bytes: BroadcastByteBudget::process(),
            node_verifications: None,
            cold_transactions: None,
        }
    }
}

impl<Broadcaster> WalletServingQuery<Broadcaster, AdmittedIngestControl> {
    pub(crate) fn admitted_native_ingest(&self) -> &AdmittedIngestControl {
        &self.native_ingest
    }
}

impl<NativeIngest> WalletServingQuery<(), NativeIngest> {
    /// Broadcasts transactions through `nodes`, the operator's ordered node
    /// endpoints, or keeps the query storage-only when `nodes` is `None`.
    ///
    /// With nodes, the query advertises transaction broadcast from now on,
    /// for the life of the process, without contacting any node. A broadcast
    /// fails with [`QueryError::Node`] carrying
    /// [`zinder_source::SourceError::NodeUnavailable`] until an endpoint
    /// passes [`OrderedBroadcaster::verify`], and only verified endpoints
    /// receive it. `ServerInfo` reports the capabilities of the first
    /// verified endpoint in broadcast preference order.
    #[must_use]
    pub fn with_node_broadcast<Source>(
        self,
        nodes: Option<OrderedBroadcaster<Source>>,
    ) -> WalletServingQuery<Option<OrderedBroadcaster<Source>>, NativeIngest> {
        let native_endpoint_capabilities = if nodes.is_some() {
            self.native_endpoint_capabilities.with_node_broadcast()
        } else {
            self.native_endpoint_capabilities
        };
        WalletServingQuery {
            serving_pair_slot: self.serving_pair_slot,
            node_verifications: nodes.as_ref().map(OrderedBroadcaster::verifications),
            broadcaster: nodes,
            cold_transactions: self.cold_transactions,
            native_ingest: self.native_ingest,
            tree_state_replays: self.tree_state_replays,
            compact_block_stream_sub_read_bytes: self.compact_block_stream_sub_read_bytes,
            broadcast_bytes: self.broadcast_bytes,
            native_endpoint_capabilities,
        }
    }

    /// Makes each compact-range read keep at most `bytes` of stored blocks,
    /// so a test range takes one read per block.
    #[cfg(test)]
    pub(crate) fn with_compact_block_stream_sub_read_bytes(mut self, bytes: usize) -> Self {
        self.compact_block_stream_sub_read_bytes = bytes;
        self
    }
}

impl<NativeIngest>
    WalletServingQuery<Option<OrderedBroadcaster<zinder_source::ZebraJsonRpcSource>>, NativeIngest>
{
    /// Enables verified mined transaction byte reads from the configured primary node
    /// when the admitted canonical store has no transaction blobs.
    ///
    /// The reads wait for node-call slots of `reads` and share its verified
    /// byte cache with every other user of the same limit. A body the node
    /// does not return fails with [`QueryError::TransactionBodyUnavailable`],
    /// never with an absence.
    ///
    /// `chain.read.transaction_bytes_v1` is advertised only while the node
    /// passes verification against the served chain and reports archive
    /// storage: a pruned node can drop historical bodies. The task
    /// [`Self::spawn_node_readiness_probe`] starts re-evaluates it once per
    /// poll interval, so it starts withheld and follows the node.
    #[must_use]
    pub fn with_verified_cold_transactions(mut self, reads: crate::ForwardedReadLimit) -> Self {
        if !self
            .admitted_raw_blob_retention()
            .retains_transaction_blobs()
            && let Some(source) = self
                .broadcaster
                .as_ref()
                .and_then(OrderedBroadcaster::primary_source)
        {
            let cold_transactions = Arc::new(crate::cold_transaction::ColdTransactionSource::new(
                source.clone(),
                reads,
            ));
            self.native_endpoint_capabilities = self
                .native_endpoint_capabilities
                .with_forwarded_transaction_bytes(cold_transactions.archive_evidence());
            self.cold_transactions = Some(cold_transactions);
        }
        self
    }

    /// Re-evaluates whether the node that supplies omitted transaction
    /// bodies is a verified archive, which gates
    /// `chain.read.transaction_bytes_v1`, and returns the outcome.
    ///
    /// The readiness probe calls this once per poll interval; a query
    /// without a node byte source returns `false`.
    pub fn refresh_transaction_byte_evidence(
        &self,
    ) -> impl std::future::Future<Output = bool> + Send + 'static {
        refresh_byte_evidence(
            self.cold_transactions.clone(),
            self.serving_pair_slot.clone(),
        )
    }

    /// Monitors the query's broadcast nodes and, when configured, the primary
    /// node that supplies cold transaction bytes. Node outages degrade readiness
    /// while local reads remain available.
    #[must_use]
    pub fn spawn_node_readiness_probe(
        &self,
        readiness: crate::WalletServingReadiness,
        poll_interval: std::time::Duration,
        cancel: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_node_readiness_probe_with_tip(readiness, poll_interval, cancel, |_| {})
    }

    /// Reports the tip and health from each node observation to a tip-dependent
    /// caller, or `None` if the observation fails.
    #[must_use]
    pub fn spawn_node_readiness_probe_with_tip(
        &self,
        readiness: crate::WalletServingReadiness,
        poll_interval: std::time::Duration,
        cancel: tokio_util::sync::CancellationToken,
        observe_tip: impl FnMut(Option<(BlockHeight, &zinder_source::UpstreamHealthSnapshot)>)
        + Send
        + 'static,
    ) -> tokio::task::JoinHandle<()> {
        use crate::wallet_serving_pair_publisher::{WalletNodeProbe, spawn_wallet_node_probe};

        let probe = self.broadcaster.as_ref().map(|nodes| {
            WalletNodeProbe::new(
                nodes.clone(),
                self.serving_pair_slot.clone(),
                poll_interval,
                self.has_verified_cold_tx_source(),
            )
        });
        let node_probe = spawn_wallet_node_probe(probe, readiness, cancel.clone(), observe_tip);
        let Some(cold_transactions) = self.cold_transactions.clone() else {
            return node_probe;
        };
        let slot = self.serving_pair_slot.clone();
        let evidence = async move {
            let refreshes = async {
                loop {
                    refresh_byte_evidence(Some(Arc::clone(&cold_transactions)), slot.clone()).await;
                    tokio::time::sleep(poll_interval).await;
                }
            };
            tokio::select! {
                never = refreshes => never,
                never = cold_transactions.keep_schedule_fresh(&slot) => never,
            }
        };
        supervise_byte_evidence(node_probe, evidence, cancel)
    }
}

/// Runs `evidence` beside `node_probe` until `cancel` fires or the probe
/// ends.
///
/// The returned task ends as soon as the probe does, and resumes its panic,
/// so runtime supervision sees a probe that stopped early as a failure
/// instead of a probe that is still running.
fn supervise_byte_evidence(
    mut node_probe: tokio::task::JoinHandle<()>,
    evidence: impl Future<Output = std::convert::Infallible> + Send + 'static,
    cancel: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let probe_outcome = tokio::select! {
            () = cancel.cancelled() => (&mut node_probe).await,
            probe_outcome = &mut node_probe => probe_outcome,
            never = evidence => match never {},
        };
        if let Err(join_error) = probe_outcome
            && join_error.is_panic()
        {
            std::panic::resume_unwind(join_error.into_panic());
        }
    })
}

#[cfg(test)]
mod byte_evidence_supervision_tests {
    use std::{error::Error, future::pending, time::Duration};

    use tokio_util::sync::CancellationToken;

    use super::supervise_byte_evidence;

    const ENDS_WITHIN: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn an_aborted_node_probe_ends_the_evidence_task() -> Result<(), Box<dyn Error>> {
        let node_probe = tokio::spawn(pending::<()>());
        let abort = node_probe.abort_handle();
        let cancel = CancellationToken::new();
        let supervised = supervise_byte_evidence(node_probe, pending(), cancel.clone());
        tokio::task::yield_now().await;
        assert!(!supervised.is_finished());

        abort.abort();

        tokio::time::timeout(ENDS_WITHIN, supervised).await??;
        assert!(!cancel.is_cancelled());
        Ok(())
    }

    #[tokio::test]
    async fn a_panicking_node_probe_fails_the_evidence_task() -> Result<(), Box<dyn Error>> {
        let node_probe = tokio::spawn(async {
            tokio::task::yield_now().await;
            std::panic::resume_unwind(Box::new("injected probe panic"));
        });
        let supervised = supervise_byte_evidence(node_probe, pending(), CancellationToken::new());

        let outcome = tokio::time::timeout(ENDS_WITHIN, supervised).await?;

        assert!(outcome.is_err_and(|join_error| join_error.is_panic()));
        Ok(())
    }
}

/// Re-evaluates the archive evidence of `cold_transactions` against the pair
/// `slot` serves now, or returns `false` when there is no node byte source.
async fn refresh_byte_evidence(
    cold_transactions: Option<Arc<crate::cold_transaction::ColdTransactionSource>>,
    slot: WalletServingPairSlot,
) -> bool {
    let Some(cold_transactions) = cold_transactions else {
        return false;
    };
    let pair = slot.capture_ephemeral();
    let refresh = cold_transactions.refresh_archive_evidence(pair.canonical());
    drop(pair);
    refresh.await
}

impl<Broadcaster, NativeIngest> WalletServingQuery<Broadcaster, NativeIngest> {
    async fn canonical_transaction(
        pair: &WalletServingReadPair,
        id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransactionStatus, QueryError> {
        let chain_epoch = Self::chain_epoch(pair, at_epoch_id)?;
        let transaction = pair
            .canonical()
            .mined_transaction(id)
            .await
            .map_err(QueryError::canonical_read)?;
        Self::canonical_transaction_status(pair, chain_epoch, transaction)
    }

    /// Reads the canonical status of `id` without its body, so a body the
    /// store cannot read never fails the lookup.
    async fn canonical_transaction_without_body(
        pair: &WalletServingReadPair,
        id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransactionStatus, QueryError> {
        let chain_epoch = Self::chain_epoch(pair, at_epoch_id)?;
        let transaction = pair
            .canonical()
            .mined_transaction_without_body(id)
            .await
            .map_err(QueryError::canonical_read)?;
        Self::canonical_transaction_status(pair, chain_epoch, transaction)
    }

    fn canonical_transaction_status(
        pair: &WalletServingReadPair,
        chain_epoch: ChainEpoch,
        transaction: Option<IndexedTransaction>,
    ) -> Result<TransactionStatus, QueryError> {
        let Some(transaction) = transaction else {
            return Ok(TransactionStatus {
                chain_epoch,
                status: TxStatus::NotFound,
            });
        };
        let location = transaction.location;
        let header = transaction
            .block_header
            .ok_or(QueryError::BlockNotInBestChain)?;
        let chain_context = MinedTransactionChainContext::from_response_epoch(
            &chain_epoch,
            location.block_height,
            pair.network_upgrade_activations()
                .consensus_branch_id_at(location.block_height),
            header.block_time,
        );
        Ok(TransactionStatus {
            chain_epoch,
            status: TxStatus::Mined(MinedTransaction::new(
                location,
                chain_context,
                transaction
                    .transaction_blob
                    .map(|blob| blob.raw_transaction_bytes),
            )),
        })
    }

    async fn fill_transaction_body(
        pair: &WalletServingReadPair,
        lookup: &mut TransactionStatus,
        source: Option<&crate::cold_transaction::ColdTransactionSource>,
    ) -> Result<(), QueryError> {
        if let (TxStatus::Mined(mined), Some(source)) = (&mut lookup.status, source)
            && mined.raw_transaction_bytes.is_none()
        {
            let bytes = tokio::select! {
                biased;
                () = pair.reads_revoked() => return Err(pair.revoked_read_error()),
                bytes = source.fetch(pair.canonical(), mined.location) => bytes?,
            };
            mined.raw_transaction_bytes = Some(bytes);
        }
        Ok(())
    }

    /// Returns whether this query can verify mined bytes fetched from its configured node.
    #[must_use]
    pub const fn has_verified_cold_tx_source(&self) -> bool {
        self.cold_transactions.is_some()
    }

    /// Lets a tree-state reconstruction that finds every replay slot taken
    /// wait up to `wait` for one before it is refused.
    ///
    /// The wait is capped at
    /// [`MAX_TREE_STATE_REPLAY_WAIT`](crate::MAX_TREE_STATE_REPLAY_WAIT),
    /// because the reconstruction that follows it must still fit the client's
    /// deadline. `Duration::ZERO` refuses at once. The query and every clone
    /// made after this call share the new wait and the existing slots.
    #[must_use]
    pub fn with_tree_state_replay_wait(self, wait: std::time::Duration) -> Self {
        Self {
            tree_state_replays: self.tree_state_replays.with_wait(wait),
            ..self
        }
    }

    /// Lets at most `waiters_per_slot` tree-state reconstructions wait for
    /// each replay slot; a reconstruction that finds every waiting place
    /// taken is refused at once.
    ///
    /// The count is capped at
    /// [`MAX_TREE_STATE_REPLAY_WAITERS_PER_SLOT`](crate::MAX_TREE_STATE_REPLAY_WAITERS_PER_SLOT)
    /// and defaults to
    /// [`DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT`](crate::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT).
    /// The query and every clone made after this call share the new count,
    /// the existing slots, and the requests already waiting.
    #[must_use]
    pub fn with_tree_state_replay_waiters_per_slot(self, waiters_per_slot: NonZeroU32) -> Self {
        Self {
            tree_state_replays: self
                .tree_state_replays
                .with_waiters_per_slot(waiters_per_slot),
            ..self
        }
    }

    /// Captures the current pair for a read that exposes no chain epoch.
    fn capture_pair(&self) -> Arc<WalletServingReadPair> {
        self.serving_pair_slot.capture_ephemeral()
    }

    /// Reads the retained chain epoch `chain_epoch_id`, answering from the
    /// current pair without a read when it serves that epoch.
    pub(crate) async fn retained_chain_epoch(
        &self,
        chain_epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, QueryError>
    where
        Self: Sync,
    {
        let pair = self.capture_pair();
        if pair.chain_epoch().id == chain_epoch_id {
            return Ok(Some(pair.chain_epoch()));
        }
        serving_read::read_ephemeral_pair(&self.serving_pair_slot, pair, move |pair| async move {
            pair.canonical()
                .chain_epoch_at(chain_epoch_id)
                .await
                .map_err(QueryError::canonical_read)
        })
        .await
    }

    /// Records the served height a broadcast node must reach, holding the
    /// current pair only for the call.
    fn track_broadcast_height(&self) {
        if let Some(node_verifications) = &self.node_verifications {
            self.serving_pair_slot
                .with_ephemeral(|pair| node_verifications.track_broadcast_height(pair));
        }
    }

    /// Selects the pair a read pinned to `at_epoch_id` captures, or the
    /// current pair when the read is unpinned.
    fn pin(&self, at_epoch_id: Option<ChainEpochId>) -> serving_read::SlotPin<'_> {
        serving_read::SlotPin::new(&self.serving_pair_slot, at_epoch_id)
    }

    /// Selects an ephemeral pair when unpinned (`None`), or pins to `Some(id)`
    /// when a multi-step caller bound the read to a specific epoch.
    fn ephemeral_pin(&self, at_epoch_id: Option<ChainEpochId>) -> serving_read::SlotPin<'_> {
        serving_read::SlotPin::ephemeral_unless_pinned(&self.serving_pair_slot, at_epoch_id)
    }

    async fn resolve_tree_state_at<Ready, ReadyFuture>(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
        ready_step: Ready,
    ) -> Result<TreeState, QueryError>
    where
        Broadcaster: Send + Sync,
        NativeIngest: Send + Sync,
        Ready: Fn(
                TreeStateReplayLimit,
                ReplayKey,
                ReaderGeneration,
                Arc<dyn crate::CanonicalReader>,
                tokio::time::Instant,
            ) -> ReadyFuture
            + Clone
            + Send
            + Sync,
        ReadyFuture: Future<Output = Result<Option<ReadyState>, QueryError>> + Send,
    {
        serving_read::record("tree_state_at", None, async {
            let (epoch, served) = self
                .read_tree_state_at(self.pin(at_epoch_id), (height, at_epoch_id), ready_step)
                .await?;
            Ok(served.into_tree_state(epoch))
        })
        .await
    }

    async fn read_tree_state_at<Ready, ReadyFuture>(
        &self,
        pin: serving_read::SlotPin<'_>,
        (height, at_epoch_id): (BlockHeight, Option<ChainEpochId>),
        ready_step: Ready,
    ) -> Result<(ChainEpoch, ServedState), QueryError>
    where
        Broadcaster: Send + Sync,
        NativeIngest: Send + Sync,
        Ready: Fn(
                TreeStateReplayLimit,
                ReplayKey,
                ReaderGeneration,
                Arc<dyn crate::CanonicalReader>,
                tokio::time::Instant,
            ) -> ReadyFuture
            + Clone
            + Send
            + Sync,
        ReadyFuture: Future<Output = Result<Option<ReadyState>, QueryError>> + Send,
    {
        use std::ops::ControlFlow;

        let deadline = std::sync::OnceLock::new();
        let mut carried = None;
        loop {
            let deadline_ref = &deadline;
            let step = ready_step.clone();
            let selected = serving_read::read_at(pin, move |pair| async move {
                let epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                if let Some(ready) = pair.cached_latest_tree_state_at(height).or_else(|| {
                    self.tree_state_replays.cached_for_reader(
                        height,
                        epoch.visible_tip_height,
                        &pair,
                    )
                }) {
                    Self::confirm_tree_state_epoch(&pair, at_epoch_id, height).await?;
                    return Ok(ControlFlow::Break((epoch, ready)));
                }
                let req_deadline = *deadline_ref.get_or_init(|| self.tree_state_replays.deadline());
                let key = ReplayKey::new(height, pair.canonical());
                let generation = Arc::downgrade(&pair);
                let slot = self.serving_pair_slot.clone();
                let weak = generation.clone();
                let cache_gen =
                    ReaderGeneration::live(&generation, move || slot.is_current_weak(&weak));
                if let Some(ready) = step(
                    self.tree_state_replays.clone(),
                    key,
                    cache_gen.clone(),
                    pair.canonical_arc(),
                    req_deadline,
                )
                .await?
                {
                    // A stored state was read through the pair's snapshot,
                    // which checked its epoch in the same read.
                    if matches!(ready, ReadyState::Cached(_)) {
                        Self::confirm_tree_state_epoch(&pair, at_epoch_id, height).await?;
                    }
                    return Ok(ControlFlow::Break((
                        epoch,
                        pair.remember_tip_ready_state(ready),
                    )));
                }
                Ok(ControlFlow::Continue((
                    epoch,
                    key,
                    generation,
                    cache_gen,
                    req_deadline,
                )))
            })
            .await?;
            let (epoch, key, generation, cache_gen, req_deadline) = match selected {
                ControlFlow::Break((epoch, ready)) => {
                    return Ok((epoch, ServedState::Ready(ready)));
                }
                ControlFlow::Continue(missing) => missing,
            };
            match self
                .replay_missing_tree_state(
                    (pin, height, at_epoch_id, epoch),
                    (&key, &generation, &cache_gen),
                    req_deadline,
                    carried.take(),
                )
                .await?
            {
                ControlFlow::Break(served) => return Ok(served),
                ControlFlow::Continue(slot) => carried = slot,
            }
        }
    }

    async fn replay_missing_tree_state(
        &self,
        (pin, height, at_epoch_id, epoch): (
            serving_read::SlotPin<'_>,
            BlockHeight,
            Option<ChainEpochId>,
            ChainEpoch,
        ),
        (key, generation, cache_gen): (
            &ReplayKey,
            &std::sync::Weak<WalletServingReadPair>,
            &ReaderGeneration,
        ),
        req_deadline: tokio::time::Instant,
        carried: Option<crate::tree_state_replay_limit::TakeReplayPermit>,
    ) -> Result<
        std::ops::ControlFlow<
            (ChainEpoch, ServedState),
            Option<crate::tree_state_replay_limit::TakeReplayPermit>,
        >,
        QueryError,
    >
    where
        Broadcaster: Send + Sync,
        NativeIngest: Send + Sync,
    {
        use std::ops::ControlFlow;

        let subscription =
            match self
                .tree_state_replays
                .select(key, cache_gen, req_deadline, carried)?
            {
                // The settled cache keeps only settled heights, which a
                // reorg cannot replace, so only a pin needs confirming.
                Selection::Ready(state) => {
                    if at_epoch_id.is_some() {
                        serving_read::read_at(pin, move |pair| async move {
                            Self::chain_epoch(&pair, at_epoch_id)?;
                            Self::confirm_tree_state_epoch(&pair, at_epoch_id, height).await
                        })
                        .await?;
                    }
                    return Ok(ControlFlow::Break((epoch, ServedState::Ready(state))));
                }
                Selection::Waiting(subscription) => subscription,
            };
        let slot = subscription.admit(&self.tree_state_replays).await?;
        let generation = generation.clone();
        serving_read::read_at(pin, move |pair| async move {
            let epoch = Self::chain_epoch(&pair, at_epoch_id)?;
            if !generation.ptr_eq(&Arc::downgrade(&pair)) {
                return Ok(ControlFlow::Continue(subscription.carry(&slot)));
            }
            let replaying = Arc::clone(&pair);
            let replayed = subscription
                .replay_shared(slot, |cancelled| async move {
                    read_missing_height(replaying.canonical(), height, cancelled).await
                })
                .await?;
            let Some(replayed) = replayed else {
                return Ok(ControlFlow::Continue(None));
            };
            // A read can join a replay that another read started before a
            // reorg, so the state is kept for later reads only once its
            // epoch is confirmed.
            Self::confirm_tree_state_epoch(&pair, at_epoch_id, height).await?;
            Ok(ControlFlow::Break((
                epoch,
                ServedState::Replayed(subscription.remember(replayed)),
            )))
        })
        .await
    }

    /// Returns the canonical raw-blob retention authenticated by this query's
    /// currently admitted serving pair.
    ///
    /// Pair replacement is private to the serving-pair publisher, which
    /// admits every replacement against the same process retention contract.
    /// Consumers can therefore derive immutable startup claims from this
    /// value without turning later readiness changes into discovery mutations.
    #[must_use]
    pub fn admitted_raw_blob_retention(&self) -> RawBlobRetention {
        self.serving_pair_slot
            .with_ephemeral(|pair| pair.canonical().raw_blob_retention())
    }

    /// Returns the epoch `pair` serves when it answers `requested`, the
    /// epoch a pinned read names.
    pub(crate) fn chain_epoch(
        pair: &WalletServingReadPair,
        requested: Option<ChainEpochId>,
    ) -> Result<ChainEpoch, QueryError> {
        Self::pinned(pair.chain_epoch(), requested)
    }

    /// Returns `chain_epoch` when it answers `requested`, the epoch a pinned
    /// read names.
    fn pinned(
        chain_epoch: ChainEpoch,
        requested: Option<ChainEpochId>,
    ) -> Result<ChainEpoch, QueryError> {
        if requested.is_some_and(|requested| requested != chain_epoch.id) {
            return Err(QueryError::ChainEpochPinUnavailable {
                chain_epoch_id: requested.unwrap_or(chain_epoch.id),
            });
        }
        Ok(chain_epoch)
    }

    /// Returns the epoch a tip read answers from.
    ///
    /// The pair read and validated its epoch when it was admitted, so an
    /// unpinned tip on a pair no read has reported needs no storage read.
    /// Any other tip is confirmed against the pair's snapshot, because a
    /// `PostgreSQL` reorg can replace the tip before the next refresh retires
    /// the pair: a pinned read is then refused, and an unpinned one answers
    /// from the replacement.
    async fn tip_epoch(
        slot: &WalletServingPairSlot,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ChainEpoch, QueryError> {
        let pair = slot.capture_at(at_epoch_id);
        let chain_epoch = Self::pinned(pair.chain_epoch(), at_epoch_id)?;
        if at_epoch_id.is_none() && !pair.has_missing_table_file() {
            return Ok(chain_epoch);
        }
        serving_read::read_pair(slot, pair, at_epoch_id, move |pair| async move {
            Self::confirm_cached_epoch(&pair, at_epoch_id).await?;
            Self::pinned(pair.chain_epoch(), at_epoch_id)
        })
        .await
    }

    async fn read_served_tip_snapshot<Extra>(
        slot: &WalletServingPairSlot,
        extra: impl FnOnce(&WalletServingReadPair) -> Extra + Send,
    ) -> Result<(ServedTipSnapshot, Extra), QueryError>
    where
        Extra: Default + Send,
    {
        serving_read::record("visible_tip_block", None, async {
            if let Some(answer) = slot.with_ephemeral(|pair| {
                (!pair.has_missing_table_file())
                    .then(|| pair.cached_tip_block_time())
                    .flatten()
                    .map(|block_time_unix_seconds| {
                        (
                            ServedTipSnapshot {
                                chain_epoch: pair.chain_epoch(),
                                block_time_unix_seconds,
                            },
                            extra(pair),
                        )
                    })
            }) {
                return Ok(answer);
            }
            let pair = slot.capture_ephemeral();
            serving_read::read_ephemeral_pair(slot, pair, |pair| async move {
                Self::confirm_cached_epoch(&pair, None).await?;
                Ok((
                    ServedTipSnapshot {
                        chain_epoch: pair.chain_epoch(),
                        block_time_unix_seconds: pair.visible_tip_block_time().await?,
                    },
                    // The header read may have overlapped a pair refresh, so
                    // callers resolve post-read metadata from the current pair.
                    Extra::default(),
                ))
            })
            .await
        })
        .await
    }

    /// Confirms that `pair` still serves its epoch before a read answers
    /// from what the pair cached rather than from storage.
    ///
    /// A `PostgreSQL` reorg can replace the tip of a pair's snapshot before
    /// the next refresh retires the pair, and an answer cached earlier still
    /// names the replaced epoch. A pinned read, and any read of a pair that
    /// another read already reported, confirms the snapshot first. Run inside
    /// [`serving_read`], a pinned read is then refused, and an unpinned one
    /// answers from the replacement.
    async fn confirm_cached_epoch(
        pair: &WalletServingReadPair,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<(), QueryError> {
        if at_epoch_id.is_some() || pair.has_missing_table_file() {
            Self::validate_snapshot(pair).await?;
        }
        Ok(())
    }

    /// Confirms that `pair` still serves its epoch before a read answers the
    /// tree state at `height` from what the pair or the settled cache kept,
    /// or from a replay that another read started.
    ///
    /// A `PostgreSQL` reorg replaces only blocks above the settled tip, so a
    /// settled height is confirmed as [`Self::confirm_cached_epoch`] does,
    /// without a storage read for an unpinned read. A height above the
    /// settled tip is always confirmed, because the pair's snapshot may have
    /// lost its tip before the next refresh retires the pair: a pinned read
    /// is then refused, and an unpinned one answers from the replacement.
    async fn confirm_tree_state_epoch(
        pair: &WalletServingReadPair,
        at_epoch_id: Option<ChainEpochId>,
        height: BlockHeight,
    ) -> Result<(), QueryError> {
        if height > pair.chain_epoch().settled_tip_height {
            return Self::validate_snapshot(pair).await;
        }
        Self::confirm_cached_epoch(pair, at_epoch_id).await
    }

    /// Checks that `pair`'s snapshot still holds the tip it was admitted at.
    async fn validate_snapshot(pair: &WalletServingReadPair) -> Result<(), QueryError> {
        pair.canonical()
            .validate_snapshot()
            .await
            .map_err(QueryError::canonical_read)
    }

    async fn confirm_history_epoch(
        pair: Arc<WalletServingReadPair>,
        at_epoch_id: Option<ChainEpochId>,
        limit: &crate::history_reads::HistoryReadLimit,
    ) -> Result<(), QueryError> {
        if at_epoch_id.is_none() && !pair.has_missing_table_file() {
            return Ok(());
        }
        limit
            .run(1, async move {
                Self::confirm_cached_epoch(&pair, at_epoch_id).await
            })
            .await
    }

    /// Returns the latest tree-state checkpoint of `pair`, confirming its
    /// epoch as [`Self::confirm_tree_state_epoch`] does.
    ///
    /// The pair loads its checkpoint once, so a caller can receive a load
    /// that another read started before a reorg. The epoch is confirmed
    /// after the checkpoint arrives, whoever loaded it.
    async fn latest_checkpoint(
        pair: &WalletServingReadPair,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<&Arc<CachedTreeState>, QueryError> {
        let checkpoint = pair.latest_tree_state_checkpoint().await?;
        let height = checkpoint.state().block_id().height;
        Self::confirm_tree_state_epoch(pair, at_epoch_id, height).await?;
        Ok(checkpoint)
    }

    async fn block_id_at(
        pair: &WalletServingReadPair,
        height: BlockHeight,
    ) -> Result<BlockId, QueryError> {
        pair.canonical()
            .block_header_at(height)
            .await
            .map_err(QueryError::canonical_read)?
            .map(|header| BlockId::new(height, header.block_hash))
            .ok_or(QueryError::BlockNotInBestChain)
    }

    async fn selected_header(
        pair: &WalletServingReadPair,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockHeaderAtEpoch, QueryError> {
        let chain_epoch = Self::chain_epoch(pair, at_epoch_id)?;
        // A visible height needs no resolution, because the header
        // read answers whether the height is in the best chain, and
        // the reader resolves a hash and reads its header in one
        // read.
        let block_header = match selector {
            BlockSelector::Height(height) if height <= chain_epoch.visible_tip_height => {
                pair.canonical().block_header_at(height).await
            }
            BlockSelector::Hash(hash) => pair.canonical().block_header_by_hash(hash).await,
            BlockSelector::Height(_) => {
                Self::confirm_cached_epoch(pair, at_epoch_id).await?;
                return Err(QueryError::BlockNotInBestChain);
            }
            _ => return Err(unsupported_block_selector()),
        }
        .map_err(QueryError::canonical_read)?
        .ok_or(QueryError::BlockNotInBestChain)?
        .into_header();
        if block_header.block_id.height > chain_epoch.visible_tip_height {
            return Err(QueryError::BlockNotInBestChain);
        }
        Ok(BlockHeaderAtEpoch {
            chain_epoch,
            block_header,
        })
    }

    async fn resolve_block_id_by_selector(
        pair: &WalletServingReadPair,
        selector: BlockSelector,
        chain_epoch: ChainEpoch,
    ) -> Result<BlockIdAtEpoch, QueryError> {
        let block_id = match selector {
            BlockSelector::Height(height) if height <= chain_epoch.visible_tip_height => {
                Self::block_id_at(pair, height).await?
            }
            BlockSelector::Hash(hash) => match pair
                .canonical()
                .block_hash_lookup(hash)
                .await
                .map_err(QueryError::canonical_read)?
            {
                BlockHashLookup::Resolved(block_id) => block_id,
                BlockHashLookup::NotInBestChain | BlockHashLookup::NotIndexed => {
                    return Err(QueryError::BlockNotInBestChain);
                }
            },
            BlockSelector::Height(_) => {
                return Err(QueryError::BlockNotInBestChain);
            }
            _ => return Err(unsupported_block_selector()),
        };
        Ok(BlockIdAtEpoch {
            chain_epoch,
            block_id,
        })
    }
}

#[async_trait]
impl<Broadcaster, NativeIngest> WalletQueryApi for WalletServingQuery<Broadcaster, NativeIngest>
where
    Broadcaster: TransactionBroadcaster + Clone,
    NativeIngest: Send + Sync + 'static,
{
    fn is_postgres(&self) -> bool {
        self.serving_pair_slot
            .with_ephemeral(|pair| pair.canonical().is_postgres())
    }

    fn subscribe_publications(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        Some(self.serving_pair_slot.subscribe_publications())
    }

    fn current_visible_tip_height(&self) -> Option<BlockHeight> {
        Some(
            self.serving_pair_slot
                .with_ephemeral(|pair| pair.chain_epoch().visible_tip_height),
        )
    }

    fn current_chain_epoch(&self) -> Option<ChainEpoch> {
        Some(
            self.serving_pair_slot
                .with_ephemeral(|pair| pair.chain_epoch()),
        )
    }

    fn chain_epoch_id_for_pin(
        &self,
        pin: VisibleTipPin,
        chain_epoch_id: Option<ChainEpochId>,
    ) -> Option<ChainEpochId> {
        self.serving_pair_slot
            .chain_epoch_id_for_pin(pin, chain_epoch_id)
    }

    fn canonical_history_bounds(&self) -> Option<zinder_core::CanonicalHistoryBounds> {
        Some(
            self.serving_pair_slot
                .with_ephemeral(|pair| pair.canonical().history_bounds()),
        )
    }

    fn chain_coverage_at(&self, chain_epoch: &ChainEpoch) -> Option<zinder_core::ChainCoverage> {
        self.serving_pair_slot
            .with_pinned_and_current(chain_epoch.id, |answering, current| {
                crate::data_coverage::chain_coverage_at(
                    answering.canonical(),
                    current.canonical(),
                    &self.native_endpoint_capabilities,
                    chain_epoch,
                )
            })
    }

    fn data_coverage_policy(&self) -> Option<crate::DataCoveragePolicy> {
        Some(self.serving_pair_slot.with_ephemeral(|pair| {
            crate::data_coverage::data_coverage_policy(
                pair.canonical(),
                &self.native_endpoint_capabilities,
            )
        }))
    }

    fn native_endpoint_capabilities(&self) -> &NativeWalletEndpointCapabilities {
        &self.native_endpoint_capabilities
    }

    fn served_reorg_window_blocks(&self) -> Option<u32> {
        self.serving_pair_slot
            .with_ephemeral(|pair| pair.canonical().reorg_window_blocks())
    }

    fn upstream_node_identity(&self) -> Option<zinder_source::NodeBuildIdentity> {
        self.track_broadcast_height();
        self.node_verifications
            .as_ref()
            .and_then(EndpointVerifications::upstream_node_identity)
    }

    fn upstream_node_capabilities(&self) -> Option<UpstreamNodeCapabilities> {
        self.node_verifications
            .as_ref()
            .and_then(EndpointVerifications::verified_capabilities)
    }

    async fn network_upgrade_activations(&self) -> Result<NetworkUpgradeActivations, QueryError> {
        // The table alone names no epoch, so this read does not keep the pair
        // pinnable.
        let activations = self
            .serving_pair_slot
            .with_ephemeral(|pair| pair.network_upgrade_activations().clone());
        serving_read::record("network_upgrade_activations", None, ready(Ok(activations))).await
    }

    async fn served_network_upgrades(&self) -> Result<ServedNetworkUpgrades, QueryError> {
        let served = self
            .serving_pair_slot
            .with_ephemeral(|pair| ServedNetworkUpgrades {
                activations: pair.network_upgrade_activations().clone(),
                serves_post_quantum_addresses: pair.serves_post_quantum_addresses(),
            });
        serving_read::record("network_upgrade_activations", None, ready(Ok(served))).await
    }

    async fn network_upgrade_schedule(&self) -> Result<NetworkUpgradeSchedule, QueryError> {
        fn schedule_of(pair: &WalletServingReadPair) -> NetworkUpgradeSchedule {
            NetworkUpgradeSchedule {
                schedule_identity: pair
                    .canonical()
                    .network_upgrade_schedule()
                    .map(crate::NetworkUpgradeScheduleIdentity::of),
                chain_epoch: pair.chain_epoch(),
                activations: pair.network_upgrade_activations().clone(),
            }
        }
        serving_read::record("network_upgrade_activations", None, async {
            // The schedule exposes its epoch, so the pair it reads, and any
            // replacement it recovers onto, stays pinnable once replaced.
            let pair = self.serving_pair_slot.capture();
            if !pair.has_missing_table_file() {
                return Ok(schedule_of(&pair));
            }
            // A pair reported invalidated answers only once its epoch is
            // confirmed, so the schedule never names an epoch being replaced.
            serving_read::read_pair(&self.serving_pair_slot, pair, None, |pair| async move {
                Self::confirm_cached_epoch(&pair, None).await?;
                Ok(schedule_of(&pair))
            })
            .await
        })
        .await
    }

    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        self.serving_pair_slot
            .with_ephemeral(|pair| pair.canonical().stream_token_authenticator())
    }

    async fn displaced_block_by_hash(
        &self,
        block_hash: zinder_core::BlockHash,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Option<zinder_core::DisplacedBlock>, QueryError> {
        serving_read::run(
            "displaced_block_by_hash",
            self.ephemeral_pin(at_epoch_id),
            move |pair| async move {
                pair.canonical()
                    .displaced_block_by_hash(block_hash)
                    .await
                    .map_err(QueryError::canonical_read)
            },
        )
        .await
    }

    async fn visible_tip_block(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<VisibleTipBlock, QueryError> {
        serving_read::record("visible_tip_block", None, async {
            let chain_epoch = Self::tip_epoch(&self.serving_pair_slot, at_epoch_id).await?;
            Ok(VisibleTipBlock {
                height: chain_epoch.visible_tip_height,
                block_hash: chain_epoch.visible_tip_hash,
                chain_epoch,
            })
        })
        .await
    }

    async fn hold_visible_tip_block(
        &self,
    ) -> Result<(VisibleTipBlock, ChainEpochHold), QueryError> {
        serving_read::record("visible_tip_block", None, async {
            let (pair, hold) = self.serving_pair_slot.capture_held();
            let chain_epoch = pair.chain_epoch();
            Ok((
                VisibleTipBlock {
                    height: chain_epoch.visible_tip_height,
                    block_hash: chain_epoch.visible_tip_hash,
                    chain_epoch,
                },
                hold,
            ))
        })
        .await
    }

    async fn served_tip_snapshot(&self) -> Result<ServedTipSnapshot, QueryError> {
        Self::read_served_tip_snapshot(&self.serving_pair_slot, |_| ())
            .await
            .map(|(s, ())| s)
    }

    async fn served_tip_and_network_upgrades(
        &self,
    ) -> Result<(ServedTipSnapshot, Option<ServedNetworkUpgrades>), QueryError> {
        Self::read_served_tip_snapshot(&self.serving_pair_slot, |pair| {
            Some(ServedNetworkUpgrades {
                activations: pair.network_upgrade_activations().clone(),
                serves_post_quantum_addresses: pair.serves_post_quantum_addresses(),
            })
        })
        .await
    }

    async fn settled_tip_block(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<SettledTipBlock, QueryError> {
        serving_read::record("settled_tip_block", None, async {
            let chain_epoch = Self::tip_epoch(&self.serving_pair_slot, at_epoch_id).await?;
            Ok(SettledTipBlock {
                height: chain_epoch.settled_tip_height,
                block_hash: chain_epoch.settled_tip_hash,
                chain_epoch,
            })
        })
        .await
    }

    async fn block_id_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockIdAtEpoch, QueryError> {
        serving_read::run(
            "block_id_by_selector",
            self.pin(at_epoch_id),
            move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                Self::resolve_block_id_by_selector(&pair, selector, chain_epoch).await
            },
        )
        .await
    }

    async fn block_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockHeaderAtEpoch, QueryError> {
        serving_read::run(
            "block_header_by_selector",
            self.pin(at_epoch_id),
            move |pair| async move { Self::selected_header(&pair, selector, at_epoch_id).await },
        )
        .await
    }

    async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<(BlockHeaderAtEpoch, Vec<u8>), QueryError> {
        serving_read::run(
            "consensus_header_by_selector",
            self.pin(at_epoch_id),
            move |pair| async move {
                let limit = self
                    .serving_pair_slot
                    .proof_reads(capabilities::CHAIN_READ_CONSENSUS_HEADER_V1)?;
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                match selector {
                    BlockSelector::Height(height) if height > chain_epoch.visible_tip_height => {
                        Self::confirm_history_epoch(pair, at_epoch_id, limit).await?;
                        return Err(QueryError::BlockNotInBestChain);
                    }
                    BlockSelector::Hash(_) | BlockSelector::Height(_) => {}
                    _ => return Err(unsupported_block_selector()),
                }
                let (header, bytes) = limit
                    .run(1, async move {
                        pair.canonical()
                            .consensus_header_by_selector(selector)
                            .await
                            .map_err(QueryError::canonical_read)?
                            .ok_or(QueryError::BlockNotInBestChain)
                    })
                    .await?;
                if header.height > chain_epoch.visible_tip_height {
                    return Err(QueryError::BlockNotInBestChain);
                }
                Ok((
                    BlockHeaderAtEpoch {
                        chain_epoch,
                        block_header: header.into_header(),
                    },
                    bytes,
                ))
            },
        )
        .await
    }

    async fn compact_block_witnesses(
        &self,
        range: BlockHeightRange,
        at_epoch_id: ChainEpochId,
    ) -> Result<(ChainEpoch, Vec<zinder_core::history::CompactBlockWitness>), QueryError> {
        let at = Some(at_epoch_id);
        serving_read::run(
            "compact_block_witnesses",
            self.pin(at),
            move |pair| async move {
                let capability = capabilities::CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1;
                let limit = self.serving_pair_slot.proof_reads(capability)?;
                if !pair.raw_blob_retention().retains_block_blobs() {
                    return Err(unavailable(capability));
                }
                let epoch = Self::chain_epoch(&pair, at)?;
                if range.end > epoch.visible_tip_height {
                    Self::confirm_history_epoch(pair, at, limit).await?;
                    return Err(QueryError::BlockNotInBestChain);
                }
                compact_witnesses::validate(&pair, range)?;
                // Each page can read and hash multiple full blocks.
                let page = limit
                    .run_blocking(
                        zinder_proto::MAX_COMPACT_WITNESS_PAGE_BLOCKS as usize,
                        compact_witnesses::page(pair, range, Arc::clone(&limit.openings)),
                    )
                    .await?;
                Ok((epoch, page))
            },
        )
        .await
    }

    async fn history_proof(
        &self,
        anchor: BlockId,
        heights: Vec<BlockHeight>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<(ChainEpoch, zinder_core::history::HistoryProof), QueryError> {
        use zinder_core::history::HistoryError;
        use zinder_store::light_client_proofs::HistoryProofPlan;

        serving_read::run(
            "history_proof",
            self.pin(at_epoch_id),
            move |pair| async move {
                let capability = capabilities::CHAIN_READ_HISTORY_PROOF_V1;
                let limit = self.serving_pair_slot.proof_reads(capability)?;
                let epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                if anchor.height > epoch.visible_tip_height
                    || (anchor.height == epoch.visible_tip_height
                        && anchor.hash != epoch.visible_tip_hash)
                {
                    Self::confirm_history_epoch(pair, at_epoch_id, limit).await?;
                    return Err(QueryError::HistoryAnchorUnavailable);
                }
                let plan =
                    HistoryProofPlan::new(pair.network_upgrade_activations(), anchor, &heights)
                        .map_err(|error| {
                            if error == HistoryError::TooLarge {
                                QueryError::HistoryProofTooLarge
                            } else if error == HistoryError::InvalidLeaf {
                                QueryError::InvalidHistoryProofRequest
                            } else if error == HistoryError::UnsupportedUpgrade {
                                QueryError::EndpointCapabilityUnavailable { capability }
                            } else {
                                QueryError::ArtifactCorrupt {
                                    family: ArtifactFamily::BlockHeader,
                                    reason: error.to_string(),
                                }
                            }
                        })?;
                let proof = limit
                    .run(plan.heights().len(), async move {
                        pair.canonical()
                            .history_proof(&plan)
                            .await
                            .map_err(QueryError::canonical_read)?
                            .ok_or(QueryError::HistoryAnchorUnavailable)
                    })
                    .await?;
                Ok((epoch, proof))
            },
        )
        .await
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockAtEpoch, QueryError> {
        serving_read::run(
            "compact_block_at",
            self.pin(at_epoch_id),
            move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                let compact_block = pair
                    .canonical()
                    .compact_block_at(height)
                    .await
                    .map_err(QueryError::canonical_read)?
                    .ok_or_else(|| artifact_unavailable(ArtifactFamily::CompactBlock, height))?;
                Ok(CompactBlockAtEpoch {
                    chain_epoch,
                    compact_block,
                })
            },
        )
        .await
    }

    async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: zinder_store::CompactBlockSpliceSelection,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Option<crate::EncodedCompactBlock>, QueryError> {
        serving_read::run(
            "compact_block_at",
            self.pin(at_epoch_id),
            move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                match pair
                    .canonical()
                    .encoded_compact_block_at(height, selection)
                    .await
                    .map_err(QueryError::canonical_read)?
                {
                    crate::EncodedCompactBlockLookup::Block(compact_block) => {
                        Ok(Some(crate::EncodedCompactBlock {
                            chain_epoch,
                            compact_block,
                        }))
                    }
                    crate::EncodedCompactBlockLookup::NotFound => {
                        Err(artifact_unavailable(ArtifactFamily::CompactBlock, height))
                    }
                    crate::EncodedCompactBlockLookup::Unsupported => Ok(None),
                }
            },
        )
        .await
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockRange, QueryError> {
        let requested_blocks = Some(block_range.into_iter().len());
        serving_read::record("compact_blocks_in_range", requested_blocks, async {
            validate_block_range(block_range, DEFAULT_MAX_COMPACT_BLOCK_RANGE)?;
            serving_read::read_at(self.pin(at_epoch_id), move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                read_compact_block_range(
                    &pair,
                    chain_epoch,
                    (block_range, order, max_bytes),
                    at_epoch_id.is_none(),
                )
                .await
            })
            .await
        })
        .await
    }

    async fn current_compact_blocks_in_range_up_to(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<CompactBlockRangeRead, QueryError> {
        let requested_blocks = Some(block_range.into_iter().len());
        serving_read::record("compact_blocks_in_range", requested_blocks, async {
            validate_block_range(block_range, DEFAULT_MAX_COMPACT_BLOCK_RANGE)?;
            serving_read::read_at(self.pin(None), move |pair| async move {
                // The reach check reads the epoch the canonical read runs at,
                // so a tip lowered since the caller looked answers here
                // rather than as rows missing above it.
                let chain_epoch = Self::chain_epoch(&pair, None)?;
                if chain_epoch.visible_tip_height < block_range.end {
                    // A pair another read already invalidated must be replaced,
                    // not answered from its cached epoch.
                    Self::confirm_cached_epoch(&pair, None).await?;
                    return Ok(CompactBlockRangeRead::TipBelowRange { chain_epoch });
                }
                read_compact_block_range(&pair, chain_epoch, (block_range, order, max_bytes), true)
                    .await
                    .map(CompactBlockRangeRead::Read)
            })
            .await
        })
        .await
    }

    fn try_read_cached_encoded_compact_block_range(
        &self,
        request: EncodedCompactBlockRangeRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Option<EncodedCompactBlockRangeRead> {
        if request.range.start > request.range.end {
            return None;
        }
        self.serving_pair_slot.with_ephemeral(|pair| {
            if pair.has_missing_table_file() {
                return None;
            }
            let chain_epoch = pair.chain_epoch();
            if at_epoch_id.is_some_and(|id| id != chain_epoch.id)
                || chain_epoch.visible_tip_height < request.range.end
            {
                return None;
            }
            let range = pair
                .canonical()
                .try_read_cached_encoded_compact_block_range(request)?
                .ok()?;
            Some(EncodedCompactBlockRangeRead::Read { chain_epoch, range })
        })
    }

    async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        at_epoch_id: Option<ChainEpochId>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRangeRead>, QueryError> {
        if request.range.start > request.range.end {
            return Err(QueryError::InvalidBlockRange {
                start_height: request.range.start,
                end_height: request.range.end,
            });
        }
        let requested_blocks = Some(request.range.into_iter().len());
        serving_read::record("compact_blocks_in_range", requested_blocks, async {
            serving_read::read_at(self.pin(at_epoch_id), move |pair| {
                let cancel = cancel.clone();
                async move {
                    // The reach check reads the epoch the canonical read runs
                    // at, so a tip lowered since the caller looked answers
                    // here rather than as rows missing above it.
                    let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                    if chain_epoch.visible_tip_height < request.range.end {
                        // A pair another read already invalidated must be
                        // replaced, not answered from its cached epoch.
                        Self::confirm_cached_epoch(&pair, at_epoch_id).await?;
                        return Ok(Some(EncodedCompactBlockRangeRead::TipBelowRange {
                            chain_epoch,
                        }));
                    }
                    let range = if at_epoch_id.is_none() {
                        pair.canonical()
                            .encoded_compact_block_range_up_to_current(request, cancel)
                            .await
                            .map_err(QueryError::canonical_read)?
                    } else {
                        pair.canonical()
                            .encoded_compact_block_range_up_to(request, cancel)
                            .await
                            .map_err(QueryError::canonical_read)?
                    };
                    Ok(
                        range
                            .map(|range| EncodedCompactBlockRangeRead::Read { chain_epoch, range }),
                    )
                }
            })
            .await
        })
        .await
    }

    async fn ordered_compact_block_stream(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockStream, QueryError> {
        compact_range_stream::open(
            self.serving_pair_slot.clone(),
            CompactRangeRequest {
                operation: "compact_blocks_in_range",
                read: CompactRangeRead::new(
                    block_range,
                    order,
                    self.compact_block_stream_sub_read_bytes,
                ),
                binding: RangeBinding::OpeningView,
                at_epoch_id,
            },
            compact_range_stream::read_blocks,
        )
        .await
    }

    async fn compact_nullifier_stream(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        pools: Vec<CompactPool>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockStream<CompactBlockNullifiers>, QueryError> {
        let selection = compact_range_stream::nullifier_selection(&pools);
        compact_range_stream::open(
            self.serving_pair_slot.clone(),
            CompactRangeRequest {
                operation: "compact_nullifiers_in_range",
                read: CompactRangeRead::new(
                    block_range,
                    order,
                    self.compact_block_stream_sub_read_bytes,
                ),
                binding: RangeBinding::PinnedPair(DEFAULT_MAX_COMPACT_BLOCK_RANGE),
                at_epoch_id,
            },
            move |pair, read| compact_range_stream::read_nullifiers(pair, read, selection),
        )
        .await
    }

    async fn full_block_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<FullBlock, QueryError> {
        serving_read::run(
            "full_block_at",
            self.pin(at_epoch_id),
            move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                if !pair.canonical().raw_blob_retention().retains_block_blobs() {
                    return Err(unavailable(CHAIN_READ_FULL_BLOCK_AT_V1));
                }
                let block_blob = pair
                    .canonical()
                    .block_blob_at(height)
                    .await
                    .map_err(QueryError::canonical_read)?
                    .ok_or_else(|| artifact_unavailable(ArtifactFamily::BlockBlob, height))?;
                Ok(FullBlock {
                    chain_epoch,
                    block_blob,
                })
            },
        )
        .await
    }

    async fn full_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<FullBlockStream, QueryError> {
        serving_read::record("full_blocks_in_range", None, async {
            validate_block_range(block_range, DEFAULT_MAX_FULL_BLOCK_RANGE)?;
            // The pair validated its epoch and its retention when it was
            // admitted, so opening the stream reads no storage.
            let pair = self.serving_pair_slot.capture_at(at_epoch_id);
            let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
            if !pair.canonical().raw_blob_retention().retains_block_blobs() {
                return Err(unavailable(CHAIN_READ_FULL_BLOCK_RANGE_V1));
            }
            let (blocks, receiver) = mpsc::channel(FULL_BLOCK_STREAM_CHANNEL_CAPACITY);
            tokio::spawn(
                drive_serving_pair_full_block_range(
                    self.serving_pair_slot.clone(),
                    pair,
                    block_range,
                    blocks,
                )
                .in_current_span(),
            );
            Ok(FullBlockStream {
                chain_epoch,
                blocks: receiver,
            })
        })
        .await
    }

    async fn transaction(
        &self,
        transaction_id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<TransactionStatus, QueryError> {
        serving_read::record("transaction_by_id", None, async {
            let canonical = serving_read::read_at(self.pin(at_epoch_id), move |pair| async move {
                let lookup =
                    Self::canonical_transaction(&pair, transaction_id, at_epoch_id).await?;
                Ok((pair, lookup))
            });
            let (pair, mut lookup) = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, canonical)
                    .await
                    .map_err(|_| QueryError::CanonicalTransactionReadTimedOut)??,
                None => canonical.await?,
            };
            let fill =
                Self::fill_transaction_body(&pair, &mut lookup, self.cold_transactions.as_deref());
            match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, fill)
                    .await
                    .map_err(|_| QueryError::TransactionBodyReadTimedOut)??,
                None => fill.await?,
            }
            Ok(lookup)
        })
        .await
    }

    async fn transaction_status(
        &self,
        transaction_id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransactionStatus, QueryError> {
        serving_read::run(
            "transaction_status",
            self.pin(at_epoch_id),
            move |pair| async move {
                Self::canonical_transaction_without_body(&pair, transaction_id, at_epoch_id).await
            },
        )
        .await
    }

    async fn transactions_in_order(
        &self,
        transaction_ids: Vec<TransactionId>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<crate::TransactionsInOrder, QueryError>
    where
        Self: Sized + Clone,
    {
        serving_read::record("transactions_in_order", None, async {
            let pair = self.serving_pair_slot.capture_at(at_epoch_id);
            let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
            if pair.are_reads_revoked() {
                return Err(pair.revoked_read_error());
            }
            let retains_transaction_blobs = pair
                .canonical()
                .raw_blob_retention()
                .retains_transaction_blobs();
            drop(pair);
            Ok(crate::TransactionsInOrder::from_serving(
                self.serving_pair_slot.clone(),
                chain_epoch,
                retains_transaction_blobs,
                self.cold_transactions.clone(),
                transaction_ids,
            ))
        })
        .await
    }

    async fn transparent_addresses_unspent_outputs(
        &self,
        mut addresses: Vec<TransparentLockHash>,
        start_height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
        serving_read::record("transparent_addresses_unspent_outputs", None, async {
            if !(1..=zinder_core::MAX_TRANSPARENT_ADDRESSES_PER_BATCH).contains(&addresses.len()) {
                return Err(QueryError::InvalidAddress {
                    reason: "transparent address batch must contain 1 to 256 addresses",
                });
            }
            let mut seen = HashSet::new();
            addresses.retain(|address| seen.insert(*address));
            let pair = self.serving_pair_slot.capture_at(at_epoch_id);
            let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
            Ok(TransparentAddressUnspentOutputs::spawn_addresses(
                self.serving_pair_slot.clone(),
                pair,
                addresses,
                start_height,
                chain_epoch,
            ))
        })
        .await
    }

    async fn transparent_address_unspent_outputs_on_demand(
        &self,
        request: TransparentAddressUnspentOutputsRequest,
        first_page_size: NonZeroU16,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
        // The pair validated its epoch when it was admitted, so opening the
        // stream reads no storage. A separate operation keeps these cheap
        // opens out of the eager open's latency series.
        serving_read::record(
            "transparent_address_unspent_outputs_on_demand",
            None,
            async {
                let pair = self.serving_pair_slot.capture_at(at_epoch_id);
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                Ok(TransparentAddressUnspentOutputs::spawn_on_demand(
                    self.serving_pair_slot.clone(),
                    pair,
                    &request,
                    chain_epoch,
                    first_page_size,
                ))
            },
        )
        .await
    }

    async fn transparent_addresses_unspent_outputs_on_demand(
        &self,
        request: TransparentAddressesUnspentOutputsBatchRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Vec<TransparentAddressUnspentOutputs>, QueryError> {
        serving_read::record(
            "transparent_addresses_unspent_outputs_on_demand",
            None,
            async {
                let pair = self.serving_pair_slot.capture_at(at_epoch_id);
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                if request.lock_hashes.is_empty() {
                    return Ok(Vec::new());
                }
                if !pair
                    .wallet()
                    .is_some_and(WalletProjectionReader::prefers_batched_unspent_first_pages)
                {
                    return Ok(open_unbatched_on_demand_streams(
                        &self.serving_pair_slot,
                        &pair,
                        &request,
                        chain_epoch,
                    ));
                }
                open_batched_on_demand_streams(&self.serving_pair_slot, pair, request, chain_epoch)
                    .await
            },
        )
        .await
    }

    async fn transparent_address_tx_ids_in_range(
        &self,
        request: TransparentAddressTxIdsInRangeRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressTxIds, QueryError> {
        serving_read::record("transparent_address_tx_ids_in_range", None, async {
            // A continuation resumes on the pair that issued it, which can be
            // a retained pair after a newer one was published.
            let cursor = request
                .from_cursor
                .as_ref()
                .map(TransparentHistoryCursor::parse)
                .transpose()?;
            let pin = self.pin(
                cursor
                    .map(TransparentHistoryCursor::chain_epoch_id)
                    .or(at_epoch_id),
            );
            serving_read::read_at(pin, move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                if cursor.is_none() {
                    let history_bounds = pair.canonical().history_bounds();
                    if request.start_height <= request.end_height
                        && history_bounds.intentionally_excludes(request.start_height)
                    {
                        return Err(QueryError::CanonicalHistoryUnavailable {
                            first_available_height: history_bounds.first_available_height(),
                        });
                    }
                }
                let after = cursor
                    .map(|cursor| cursor.resume_on(pair.wallet_source()))
                    .transpose()?;
                if let Some(after) = after {
                    validate_transparent_history_cursor_key(after, &request)?;
                }
                let page_size =
                    NonZeroU16::new(u16::try_from(request.max_entries.get()).unwrap_or(u16::MAX))
                        .unwrap_or(NonZeroU16::MAX);
                let page = pair
                    .wallet_for(capabilities::WALLET_ADDRESS_TRANSPARENT_HISTORY_V1)?
                    .address_transaction_history_range_page(
                        request.lock_hash,
                        BlockHeightRange::inclusive(request.start_height, request.end_height),
                        after,
                        page_size,
                    )
                    .await
                    .map_err(QueryError::wallet_read)?;
                let artifacts = page
                    .transactions
                    .into_iter()
                    .map(|row| {
                        TransparentAddressTxIndexArtifact::new(
                            request.lock_hash,
                            row.key.block_height(),
                            row.key.tx_index_in_block(),
                            row.transaction_id,
                            row.block_hash,
                        )
                    })
                    .collect();
                Ok(TransparentAddressTxIds {
                    chain_epoch,
                    artifacts,
                    next_cursor: page
                        .next_page_after
                        .map(|key| TransparentHistoryCursor::issue(pair.wallet_source(), key)),
                })
            })
            .await
        })
        .await
    }

    async fn transparent_outpoint_spend_status(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentOutpointSpendStatuses, QueryError> {
        serving_read::record("transparent_outpoint_spend_status", None, async {
            if !(1..=MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST).contains(&outpoints.len()) {
                return Err(QueryError::TransparentOutpointCountOutOfRange {
                    requested: outpoints.len(),
                    maximum: MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST,
                });
            }
            serving_read::read_at(self.pin(at_epoch_id), move |pair| async move {
                // The pair's wallet reader is frozen at the same source as its
                // canonical epoch, so both output families answer at that
                // epoch; a pin naming another epoch fails here instead.
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                let history_bounds = pair.canonical().history_bounds();
                // Checkpointed history cannot prove an outpoint absent, so the
                // request fails at the first one the projection does not hold
                // and no outpoint after it is read.
                let end = if history_bounds.intentionally_excludes(BlockHeight::new(1)) {
                    SpendStatusReadEnd::FirstNotFound
                } else {
                    SpendStatusReadEnd::AllOutpoints
                };
                let statuses = pair
                    .wallet_for(capabilities::WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1)?
                    .outpoint_spend_statuses(outpoints, end)
                    .await
                    .map_err(QueryError::wallet_read)?
                    .into_iter()
                    .map(|status| proven_spend_status(status, history_bounds))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(TransparentOutpointSpendStatuses {
                    chain_epoch,
                    statuses,
                })
            })
            .await
        })
        .await
    }

    async fn transparent_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressBalance, QueryError> {
        serving_read::record("transparent_address_balance", None, async {
            let requested_address_count = addresses.len();
            let address_count = u32::try_from(requested_address_count).ok().filter(|count| {
                (1..=crate::MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES).contains(count)
            });
            if address_count.is_none() {
                return Err(QueryError::TransparentBalanceAddressCountExceeded {
                    requested: requested_address_count,
                    maximum: crate::MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES,
                });
            }
            let addresses = addresses
                .into_iter()
                .collect::<HashSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let address_count = u32::try_from(addresses.len()).unwrap_or(u32::MAX);
            serving_read::read_at(self.pin(at_epoch_id), move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                let confirmed_zat = pair
                    .wallet_for(capabilities::WALLET_ADDRESS_TRANSPARENT_BALANCES_V1)?
                    .total_address_balance(addresses)
                    .await
                    .map_err(QueryError::wallet_read)?;
                Ok(TransparentAddressBalance {
                    confirmed_zat,
                    address_count,
                    chain_epoch,
                })
            })
            .await
        })
        .await
    }

    async fn tree_state_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TreeState, QueryError> {
        self.resolve_tree_state_at(
            height,
            at_epoch_id,
            |replays, key, cache_gen, reader, req_deadline| async move {
                replays
                    .ready_state(&key, &cache_gen, &reader, req_deadline)
                    .await
            },
        )
        .await
    }

    async fn tree_state_hex_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        serving_read::record("tree_state_at", None, async {
            if at_epoch_id.is_none()
                && let Some((network, ready)) = self.serving_pair_slot.with_ephemeral(|pair| {
                    if pair.has_missing_table_file() {
                        return None;
                    }
                    let epoch = pair.chain_epoch();
                    // Only a settled height skips the snapshot check.
                    if height > epoch.settled_tip_height {
                        return None;
                    }
                    pair.cached_latest_tree_state_at(height)
                        .or_else(|| {
                            self.tree_state_replays.cached_for_reader(
                                height,
                                epoch.visible_tip_height,
                                pair,
                            )
                        })
                        .map(|ready| (epoch.network, ready))
                })
            {
                return Ok(ready.serve_hex(network));
            }
            let (epoch, served) = self
                .read_tree_state_at(
                    self.ephemeral_pin(at_epoch_id),
                    (height, at_epoch_id),
                    |replays, key, cache_gen, reader, req_deadline| async move {
                        replays
                            .ready_state(&key, &cache_gen, &reader, req_deadline)
                            .await
                    },
                )
                .await?;
            Ok(served.into_hex(epoch.network))
        })
        .await
    }

    async fn latest_tree_state_checkpoint(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TreeState, QueryError> {
        serving_read::run(
            "latest_tree_state_checkpoint",
            self.pin(at_epoch_id),
            move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                let cached = Self::latest_checkpoint(&pair, at_epoch_id).await?;
                Ok(tree_state_response(chain_epoch, cached.state().clone()))
            },
        )
        .await
    }

    async fn latest_tree_state_checkpoint_hex(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        serving_read::record("latest_tree_state_checkpoint", None, async {
            if at_epoch_id.is_none()
                && let Some((network, cached)) = self.serving_pair_slot.with_ephemeral(|pair| {
                    let epoch = pair.chain_epoch();
                    // Only a settled checkpoint skips the snapshot check.
                    (!pair.has_missing_table_file())
                        .then(|| pair.cached_latest_tree_state_checkpoint().cloned())
                        .flatten()
                        .filter(|cached| {
                            cached.state().block_id().height <= epoch.settled_tip_height
                        })
                        .map(|cached| (epoch.network, cached))
                })
            {
                return Ok(cached.to_hex(network));
            }
            serving_read::read_at(self.ephemeral_pin(at_epoch_id), move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                let cached = Self::latest_checkpoint(&pair, at_epoch_id).await?;
                Ok(cached.to_hex(chain_epoch.network))
            })
            .await
        })
        .await
    }

    async fn subtree_roots(
        &self,
        subtree_root_range: zinder_core::SubtreeRootRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<SubtreeRoots, QueryError> {
        serving_read::record("subtree_roots_in_range", None, async {
            validate_subtree_root_range(subtree_root_range)?;
            serving_read::read_at(self.pin(at_epoch_id), move |pair| async move {
                let chain_epoch = Self::chain_epoch(&pair, at_epoch_id)?;
                let roots =
                    canonical_subtree_roots(pair.canonical(), chain_epoch, subtree_root_range)
                        .await?;
                // A range past the completed subtrees reads no storage.
                if roots.subtree_roots.is_empty() {
                    Self::confirm_cached_epoch(&pair, at_epoch_id).await?;
                }
                Ok(roots)
            })
            .await
        })
        .await
    }

    async fn subtree_roots_on_branch(
        &self,
        range: zinder_core::SubtreeRootRange,
        opening_epoch: ChainEpoch,
    ) -> Result<SubtreeRoots, QueryError> {
        serving_read::record("subtree_roots_in_range", None, async {
            validate_subtree_root_range(range)?;
            serving_read::read_at(self.ephemeral_pin(None), move |pair| async move {
                let chain_epoch = pair.chain_epoch();
                if chain_epoch != opening_epoch {
                    crate::require_subtree_root_opening_tip(
                        opening_epoch,
                        Self::resolve_block_id_by_selector(
                            &pair,
                            BlockSelector::Height(opening_epoch.visible_tip_height),
                            chain_epoch,
                        )
                        .await,
                    )?;
                }
                canonical_subtree_roots(pair.canonical(), chain_epoch, range).await
            })
            .await
        })
        .await
    }

    async fn chain_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEvents, QueryError> {
        // The protocol adapter records the chain-event stream; each page read
        // here is one poll of that stream, so it records nothing itself.
        serving_read::read_at(self.pin(None), move |pair| async move {
            let event_envelopes = pair
                .canonical()
                .wallet_chain_event_history(
                    from_cursor,
                    family,
                    crate::DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS,
                )
                .await
                .map_err(QueryError::canonical_read)?;
            Ok(ChainEvents { event_envelopes })
        })
        .await
    }

    async fn resolve_chain_events_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, QueryError> {
        // Resolving the start is part of establishing the adapter-recorded
        // chain-event stream.
        serving_read::read_at(self.pin(None), move |pair| async move {
            pair.canonical()
                .resolve_wallet_chain_event_stream_start(start, requested_family)
                .await
                .map_err(QueryError::canonical_read)
        })
        .await
    }

    async fn chain_events_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, QueryError> {
        serving_read::read_at(self.pin(None), move |pair| async move {
            pair.canonical()
                .wallet_chain_event_resume_point(family)
                .await
                .map_err(QueryError::canonical_read)
        })
        .await
    }

    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<zinder_core::TransactionBroadcastOutcome, QueryError> {
        serving_read::record("broadcast_transaction", None, async {
            if !self
                .native_endpoint_capabilities
                .contains(CHAIN_BROADCAST_TRANSACTION_V1)
            {
                return Err(unavailable(CHAIN_BROADCAST_TRANSACTION_V1));
            }
            let reservation = self
                .broadcast_bytes
                .try_reserve_transaction(raw_transaction.len())?;
            // The pair is released before the node call, so a slow node never
            // keeps a replaced generation alive past its retirement bound.
            self.track_broadcast_height();
            reservation
                .hold_during(self.broadcaster.broadcast_transaction(raw_transaction))
                .await
                .map_err(QueryError::Node)
        })
        .await
    }

    async fn standard_fee(&self) -> Result<StandardFee, QueryError> {
        serving_read::record("standard_fee", None, async {
            let fee = self
                .capture_pair()
                .canonical()
                .published_standard_fee()
                .await;
            if let Some(fee) = fee {
                return Ok(fee);
            }
            self.track_broadcast_height();
            self.broadcaster
                .standard_fee()
                .await
                .map_err(QueryError::Node)
        })
        .await
    }
}

/// Streams one range while retaining the exact admitted pair captured by the
/// request. Each `RocksDB` multi-get runs in a short blocking task; client
/// backpressure is bounded by the response channel.
///
/// A sub-read that finds a table file of the pair deleted continues on the
/// pair that replaces it only at the range's epoch.
/// Reads compact blocks from `pair` as the range kept at `chain_epoch`.
async fn read_compact_block_range(
    pair: &WalletServingReadPair,
    chain_epoch: ChainEpoch,
    (block_range, order, max_bytes): (BlockHeightRange, HeightOrder, usize),
    unpinned: bool,
) -> Result<CompactBlockRange, QueryError> {
    let compact_blocks = if unpinned {
        pair.canonical()
            .compact_blocks_in_range_up_to_current(block_range, order, max_bytes)
            .await
            .map_err(QueryError::canonical_read)?
    } else {
        pair.canonical()
            .compact_blocks_in_range_up_to(block_range, order, max_bytes)
            .await
            .map_err(QueryError::canonical_read)?
    };
    let block_range = match (compact_blocks.first(), compact_blocks.last()) {
        (Some(lowest), Some(highest)) => {
            BlockHeightRange::inclusive(lowest.height(), highest.height())
        }
        _ => block_range,
    };
    Ok(CompactBlockRange {
        chain_epoch,
        block_range,
        compact_blocks,
    })
}

async fn drive_serving_pair_full_block_range(
    slot: WalletServingPairSlot,
    mut pair: Arc<WalletServingReadPair>,
    block_range: BlockHeightRange,
    block_sender: mpsc::Sender<Result<zinder_core::BlockBlobArtifact, QueryError>>,
) {
    let chain_epoch_id = pair.canonical_fence().chain_epoch_id();
    let last_height = block_range.end.value();
    let mut sub_read_start = block_range.start.value();
    loop {
        if pair.are_reads_revoked() {
            let error = pair.revoked_read_error();
            return fail_full_block_range(pair, &block_sender, error).await;
        }
        let sub_read_end = sub_read_start
            .saturating_add(FULL_BLOCK_STREAM_SUB_READ_BLOCKS - 1)
            .min(last_height);
        let sub_range = BlockHeightRange::inclusive(
            BlockHeight::new(sub_read_start),
            BlockHeight::new(sub_read_end),
        );
        let sub_read =
            serving_read::read_pair(&slot, pair, Some(chain_epoch_id), move |pair| async move {
                let block_blobs = pair
                    .canonical()
                    .block_blobs_in_range(sub_range)
                    .await
                    .map_err(QueryError::canonical_read)?;
                Ok((pair, block_blobs))
            })
            .await;
        let block_blobs = match sub_read {
            Ok((read_pair, block_blobs)) => {
                pair = read_pair;
                block_blobs
            }
            Err(error) => {
                // The failed sub-read has already released the pair.
                let _ = block_sender.send(Err(error)).await;
                return;
            }
        };
        // A consumer that stops reading blocks this send. Revocation ends the
        // range so the stalled stream cannot keep a released pair open.
        let forwarded = tokio::select! {
            biased;
            () = pair.reads_revoked() => None,
            forwarded = forward_serving_pair_full_block_sub_range(
                &block_sender,
                sub_range,
                block_blobs,
            ) => Some(forwarded),
        };
        match forwarded {
            Some(Ok(true)) if sub_read_end == last_height => return,
            Some(Ok(true)) => sub_read_start = sub_read_end.saturating_add(1),
            Some(Ok(false)) => return,
            Some(Err(error)) => return fail_full_block_range(pair, &block_sender, error).await,
            None => {
                let error = pair.revoked_read_error();
                return fail_full_block_range(pair, &block_sender, error).await;
            }
        }
    }
}

/// Releases `pair` and then ends a full-block range with `error`.
///
/// The pair is dropped first because the send can wait on a stalled client.
async fn fail_full_block_range(
    pair: Arc<WalletServingReadPair>,
    block_sender: &mpsc::Sender<Result<zinder_core::BlockBlobArtifact, QueryError>>,
    error: QueryError,
) {
    drop(pair);
    let _ = block_sender.send(Err(error)).await;
}

/// Sends the blocks of one sub-read in height order.
///
/// Returns `Ok(false)` once the client has gone away, and the failure that
/// ends the range when the sub-read is short or a block is missing.
async fn forward_serving_pair_full_block_sub_range(
    block_sender: &mpsc::Sender<Result<zinder_core::BlockBlobArtifact, QueryError>>,
    sub_range: BlockHeightRange,
    block_blobs: Vec<Option<zinder_core::BlockBlobArtifact>>,
) -> Result<bool, QueryError> {
    let expected_count = sub_range.into_iter().len();
    if block_blobs.len() != expected_count {
        return Err(QueryError::ArtifactCorrupt {
            family: ArtifactFamily::BlockBlob,
            reason: format!(
                "full-block range returned {} rows for {expected_count} requested heights",
                block_blobs.len()
            ),
        });
    }
    for (height, block_blob) in sub_range.into_iter().zip(block_blobs) {
        let Some(block_blob) = block_blob else {
            return Err(artifact_unavailable(ArtifactFamily::BlockBlob, height));
        };
        if block_sender.send(Ok(block_blob)).await.is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Returns `status` when it answers the request, which a `NotFound` does
/// only as a proven absence.
///
/// The projection covers exactly the canonical history the pair retains, so
/// a miss proves absence only when that history starts at height 1.
fn proven_spend_status(
    status: TransparentOutpointSpendStatus,
    history_bounds: CanonicalHistoryBounds,
) -> Result<TransparentOutpointSpendStatus, QueryError> {
    if status == TransparentOutpointSpendStatus::NotFound
        && history_bounds.intentionally_excludes(BlockHeight::new(1))
    {
        return Err(QueryError::CanonicalHistoryUnavailable {
            first_available_height: history_bounds.first_available_height(),
        });
    }
    Ok(status)
}

const fn unsupported_block_selector() -> QueryError {
    QueryError::UnsupportedBlockSelector {
        reason: "selector is not supported by the canonical reader",
    }
}

fn unavailable(capability: &'static str) -> QueryError {
    QueryError::EndpointCapabilityUnavailable { capability }
}

fn artifact_unavailable(family: ArtifactFamily, height: BlockHeight) -> QueryError {
    QueryError::ArtifactUnavailable {
        family,
        key: ArtifactKey::BlockHeight(height),
    }
}

pub(crate) async fn canonical_latest_tree_state_checkpoint(
    reader: &dyn crate::CanonicalReader,
    visible_tip_height: BlockHeight,
) -> Result<ServedTreeState, QueryError> {
    reader
        .tree_state_checkpoint_at_or_before(visible_tip_height)
        .await
        .map_err(QueryError::canonical_read)?
        .ok_or_else(|| artifact_unavailable(ArtifactFamily::TreeState, visible_tip_height))
}

pub(crate) async fn canonical_subtree_roots(
    reader: &dyn crate::CanonicalReader,
    chain_epoch: ChainEpoch,
    subtree_root_range: zinder_core::SubtreeRootRange,
) -> Result<SubtreeRoots, QueryError> {
    let completed_subtree_count = chain_epoch
        .tip_metadata
        .completed_subtree_count(subtree_root_range.protocol);
    if subtree_root_range.start_index.value() >= completed_subtree_count {
        return Ok(SubtreeRoots {
            chain_epoch,
            protocol: subtree_root_range.protocol,
            start_index: subtree_root_range.start_index,
            subtree_roots: Vec::new(),
        });
    }
    let available_entries = completed_subtree_count
        .saturating_sub(subtree_root_range.start_index.value())
        .min(subtree_root_range.max_entries.get());
    let available_entries =
        NonZeroU32::new(available_entries).ok_or_else(|| QueryError::ArtifactUnavailable {
            family: ArtifactFamily::SubtreeRoot,
            key: ArtifactKey::SubtreeRootIndex {
                protocol: subtree_root_range.protocol,
                index: subtree_root_range.start_index,
            },
        })?;
    let available_range = zinder_core::SubtreeRootRange::new(
        subtree_root_range.protocol,
        subtree_root_range.start_index,
        available_entries,
    );
    let subtree_roots = reader
        .subtree_roots(available_range)
        .await
        .map_err(QueryError::canonical_read)?;
    Ok(SubtreeRoots {
        chain_epoch,
        protocol: subtree_root_range.protocol,
        start_index: subtree_root_range.start_index,
        subtree_roots,
    })
}

enum ServedState {
    Ready(ReadyState),
    Replayed(ReplayedState),
}

impl ServedState {
    fn into_tree_state(self, epoch: ChainEpoch) -> TreeState {
        let served = match self {
            Self::Ready(ready) => ready.serve(),
            Self::Replayed(replayed) => replayed.into_served(),
        };
        tree_state_response(epoch, served)
    }

    fn into_hex(self, network: zinder_core::Network) -> ServedTreeStateHex {
        match self {
            Self::Ready(ready) => ready.serve_hex(network),
            Self::Replayed(ReplayedState::Cached(cached)) => cached.to_hex(network),
            Self::Replayed(ReplayedState::Uncached(state)) => {
                ServedTreeStateHex::from_served(network, &state)
            }
        }
    }
}

const ADDRESS_UTXO_FIRST_PAGE_BATCH_SIZE: usize = 256;
const ADDRESS_UTXO_FIRST_PAGE_BATCH_CONCURRENCY: usize = 4;

fn open_unbatched_on_demand_streams(
    slot: &WalletServingPairSlot,
    pair: &Arc<WalletServingReadPair>,
    request: &TransparentAddressesUnspentOutputsBatchRequest,
    chain_epoch: ChainEpoch,
) -> Vec<TransparentAddressUnspentOutputs> {
    request
        .lock_hashes
        .iter()
        .map(|&lock_hash| {
            TransparentAddressUnspentOutputs::spawn_on_demand(
                slot.clone(),
                Arc::clone(pair),
                &TransparentAddressUnspentOutputsRequest {
                    lock_hash,
                    start_height: request.start_height,
                },
                chain_epoch,
                request.first_page_size,
            )
            .with_on_demand_page_limit(request.page_size_limit)
        })
        .collect()
}

async fn open_batched_on_demand_streams(
    slot: &WalletServingPairSlot,
    pair: Arc<WalletServingReadPair>,
    request: TransparentAddressesUnspentOutputsBatchRequest,
    chain_epoch: ChainEpoch,
) -> Result<Vec<TransparentAddressUnspentOutputs>, QueryError> {
    let page_size_limit = request
        .page_size_limit
        .min(TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE);
    let first_page_size = request.first_page_size.min(page_size_limit);
    let next_page_size = first_page_size
        .saturating_mul(NonZeroU16::MIN.saturating_add(1))
        .min(page_size_limit);
    let start_height = request.start_height;
    let total_addresses = request.lock_hashes.len();
    let chunk_reads: Vec<_> = request
        .lock_hashes
        .chunks(ADDRESS_UTXO_FIRST_PAGE_BATCH_SIZE)
        .map(|chunk| {
            let chunk_locks = chunk.to_vec();
            let slot = slot.clone();
            let pair = Arc::clone(&pair);
            async move {
                let locks_for_read = chunk_locks.clone();
                let (read_pair, pages) = serving_read::read_pair(
                    &slot,
                    pair,
                    Some(chain_epoch.id),
                    move |read_pair| async move {
                        let pages = read_pair
                            .wallet_for(
                                capabilities::WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1,
                            )?
                            .addresses_unspent_outputs_first_pages_from_height(
                                locks_for_read,
                                start_height,
                                first_page_size,
                            )
                            .await
                            .map_err(QueryError::wallet_read)?;
                        Ok((read_pair, pages))
                    },
                )
                .await?;
                Ok::<_, QueryError>((read_pair, chunk_locks, pages))
            }
        })
        .collect();
    let mut buffered = std::pin::pin!(futures_util::StreamExt::buffered(
        futures_util::stream::iter(chunk_reads),
        ADDRESS_UTXO_FIRST_PAGE_BATCH_CONCURRENCY,
    ));
    let mut streams = Vec::with_capacity(total_addresses);
    while let Some(chunk_outcome) = futures_util::StreamExt::next(&mut buffered).await {
        let (read_pair, chunk_locks, pages) = chunk_outcome?;
        for (lock_hash, page) in chunk_locks.into_iter().zip(pages) {
            if page.next_page_after.is_none() {
                streams.push(TransparentAddressUnspentOutputs::preloaded_finished(
                    chain_epoch,
                    page.outputs,
                ));
            } else {
                streams.push(TransparentAddressUnspentOutputs::spawn_on_demand_after(
                    slot.clone(),
                    Arc::clone(&read_pair),
                    OnDemandAfterFirstPage {
                        request: TransparentAddressUnspentOutputsRequest {
                            lock_hash,
                            start_height,
                        },
                        chain_epoch,
                        first_page: page,
                        next_page_size,
                        page_size_limit,
                    },
                ));
            }
        }
    }
    Ok(streams)
}

pub(crate) fn tree_state_response(
    chain_epoch: ChainEpoch,
    tree_state: ServedTreeState,
) -> TreeState {
    let block_id = tree_state.block_id();
    let block_time_seconds = tree_state.block_time_seconds();
    let (sapling, orchard, ironwood) = tree_state.into_final_state_bytes();
    TreeState {
        chain_epoch,
        height: block_id.height,
        block_hash: block_id.hash,
        block_time_seconds,
        frontiers: TreeStateFrontiers {
            sapling_final_state: sapling.map(Vec::from),
            orchard_final_state: orchard.map(Vec::from),
            ironwood_final_state: ironwood.map(Vec::from),
        },
    }
}

#[cfg(test)]
mod tree_state_conversion_tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId,
        ChainTipMetadata, CommitmentTreeCheckpoint, CommitmentTreeFrontier,
        CommitmentTreeFrontiers, Network, ShieldedProtocol, UnixTimestampMillis,
    };
    use zinder_store::ServedTreeState;

    use super::tree_state_response;

    fn chain_epoch() -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(1),
            visible_tip_hash: BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([1; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(20),
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    /// The response must own the checkpoint's buffers, not copies of them.
    #[test]
    fn tree_state_response_moves_each_frontier_buffer_into_the_response()
    -> Result<(), zinder_core::CommitmentTreeFrontiersError> {
        let sapling = CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling);
        let orchard = CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard);
        let ironwood = CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood);
        let source_buffers = [
            sapling.final_state_bytes().as_ptr(),
            orchard.final_state_bytes().as_ptr(),
            ironwood.final_state_bytes().as_ptr(),
        ];
        let expected_lengths = [
            sapling.final_state_bytes().len(),
            orchard.final_state_bytes().len(),
            ironwood.final_state_bytes().len(),
        ];
        let checkpoint = CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([2; 32])),
            1_774_668_401,
            CommitmentTreeFrontiers::from_validated_parts(
                Some(sapling),
                Some(orchard),
                Some(ironwood),
            )?,
        );

        let tree_state = tree_state_response(chain_epoch(), ServedTreeState::from(checkpoint));
        let served = [
            tree_state.frontiers.sapling_final_state,
            tree_state.frontiers.orchard_final_state,
            tree_state.frontiers.ironwood_final_state,
        ];

        for ((served, source_buffer), expected_length) in
            served.iter().zip(source_buffers).zip(expected_lengths)
        {
            let served = served.as_deref().unwrap_or_default();
            assert_eq!(served.as_ptr(), source_buffer);
            assert_eq!(served.len(), expected_length);
        }
        assert_eq!(tree_state.height, BlockHeight::new(1));
        assert_eq!(tree_state.block_time_seconds, 1_774_668_401);
        Ok(())
    }
}

#[cfg(test)]
mod full_block_range_tests {
    use std::{error::Error, sync::Arc, time::Duration};

    use zinder_core::{BlockHeight, BlockHeightRange, Network};
    use zinder_store::RawBlobRetention;
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use crate::{
        FULL_BLOCK_STREAM_CHANNEL_CAPACITY, QueryError, RocksDbCanonicalReader,
        RocksDbWalletReader, WalletQueryApi, WalletServingPairSlot, WalletServingQuery,
        WalletServingReadPair,
    };

    /// Holders of a test pair while no read holds it: the test and the slot.
    const IDLE_PAIR_HOLDERS: usize = 2;

    /// A missing-block failure must not keep the pair while it waits for room.
    ///
    /// The range runs past the retained blocks, which fill the channel of a
    /// client that reads nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failing_full_block_range_releases_its_pair_before_a_stalled_client_reads()
    -> Result<(), Box<dyn Error>> {
        let retained_blocks = u32::try_from(FULL_BLOCK_STREAM_CHANNEL_CAPACITY)?;
        let fixture = FullBlockPair::with_blocks(retained_blocks)?;
        let mut stream = fixture
            .query
            .full_blocks_in_range(
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(8)),
                None,
            )
            .await?;

        fixture.wait_until_released().await?;

        for _ in 0..retained_blocks {
            stream
                .blocks
                .recv()
                .await
                .ok_or("the range ended early")??;
        }
        assert!(matches!(
            stream.blocks.recv().await,
            Some(Err(QueryError::ArtifactUnavailable { .. }))
        ));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn revoking_reads_releases_a_stalled_full_block_range() -> Result<(), Box<dyn Error>> {
        let block_count = 16;
        let fixture = FullBlockPair::with_blocks(block_count)?;
        let mut stream = fixture
            .query
            .full_blocks_in_range(
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(block_count)),
                None,
            )
            .await?;
        let epoch = stream.chain_epoch.id;

        assert!(fixture.pair.revoke_reads());
        fixture.wait_until_released().await?;

        let mut delivered = 0;
        let failure = loop {
            match stream.blocks.recv().await {
                Some(Ok(_)) => delivered += 1,
                Some(Err(error)) => break error,
                None => return Err("a revoked range ended as if complete".into()),
            }
        };
        assert!(
            matches!(
                failure,
                QueryError::ChainEpochPinUnavailable { chain_epoch_id } if chain_epoch_id == epoch
            ),
            "unexpected failure {failure:?}"
        );
        assert!(delivered < block_count);
        Ok(())
    }

    struct FullBlockPair {
        pair: Arc<WalletServingReadPair>,
        query: WalletServingQuery<()>,
        _store: WalletServingStoreFixture,
    }

    impl FullBlockPair {
        fn with_blocks(block_count: u32) -> Result<Self, Box<dyn Error>> {
            let activations = sample_regtest_upgrade_activations();
            let chain = ChainFixture::new(Network::ZcashRegtest)
                .with_raw_blob_retention(RawBlobRetention::All)
                .extend_blocks(block_count);
            let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
            let (canonical, wallet) = store.take_readers()?;
            let pair = Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?);
            let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
                Arc::clone(&pair),
            ));
            Ok(Self {
                pair,
                query,
                _store: store,
            })
        }

        async fn wait_until_released(&self) -> Result<(), Box<dyn Error>> {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while Arc::strong_count(&self.pair) > IDLE_PAIR_HOLDERS {
                if tokio::time::Instant::now() > deadline {
                    return Err("the full-block range kept its pair".into());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tree_state_replay_limit_tests {
    use std::{error::Error, num::NonZeroU32, sync::Arc, time::Duration};

    use metrics_exporter_prometheus::PrometheusBuilder;

    use zinder_core::{BlockHeight, ChainEpochId, Network, wire::encode_rpc_block_hash_hex};
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, WalletServingStoreFixture,
        sample_regtest_upgrade_activations,
    };

    use crate::{
        QueryError, RocksDbCanonicalReader, RocksDbWalletReader, TreeState, WalletQueryApi,
        WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
        observed_canonical_reader::{ObservedCanonicalReader, ReplayGate},
        tree_state_replay_limit::{ReaderGeneration, ReplayKey, Selection, TreeStateReplayLimit},
    };

    #[tokio::test(flavor = "multi_thread")]
    async fn a_shared_replay_releases_its_slot_when_the_last_wallet_leaves()
    -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let (canonical, replays) =
            ObservedCanonicalReader::holding_replays(RocksDbCanonicalReader::new(canonical)?);
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(canonical),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let mut query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);
        let reconstructed = BlockHeight::new(2);

        let cancelled = tokio::spawn({
            let query = query.clone();
            async move { query.tree_state_at(reconstructed, None).await }
        });
        replays.replay_started().await;
        let second = tokio::spawn({
            let query = query.clone();
            async move { query.tree_state_at(reconstructed, None).await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while query.tree_state_replays.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        cancelled.abort();
        assert!(cancelled.await.is_err_and(|error| error.is_cancelled()));
        assert!(!second.is_finished());
        assert!(query.tree_state_replays.admit().await.is_err());
        second.abort();
        assert!(second.await.is_err_and(|error| error.is_cancelled()));
        let permit = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(permit) = query.tree_state_replays.admit().await {
                    break permit;
                }
                tokio::task::yield_now().await;
            }
        })
        .await?;
        drop(permit);
        assert_eq!(replays.runs.load(std::sync::atomic::Ordering::Relaxed), 1);
        replays.release();
        assert_eq!(
            query.tree_state_at(reconstructed, None).await?.height,
            reconstructed
        );
        Ok(())
    }

    /// A query serving a chain through an observed reader whose replays wait
    /// for `replays`, and the epoch the chain is served at.
    struct HeldReplayQuery {
        _store: WalletServingStoreFixture,
        reader: Arc<ObservedCanonicalReader>,
        replays: Arc<ReplayGate>,
        query: WalletServingQuery<()>,
        pin: ChainEpochId,
    }

    fn held_replay_query(blocks: u32) -> Result<HeldReplayQuery, Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(blocks);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let (reader, replays) =
            ObservedCanonicalReader::holding_replays(RocksDbCanonicalReader::new(canonical)?);
        let reader = Arc::new(reader);
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::<ObservedCanonicalReader>::clone(&reader),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let pin = pair.chain_epoch().id;
        Ok(HeldReplayQuery {
            _store: store,
            reader,
            replays,
            query: WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair)),
            pin,
        })
    }

    fn refuses_pin(answer: &Result<TreeState, QueryError>, pin: ChainEpochId) -> bool {
        matches!(
            answer,
            Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if *chain_epoch_id == pin
        )
    }

    /// A pinned read that receives the pair's checkpoint load, which another
    /// read started before a reorg replaced the pinned tip, is refused.
    #[tokio::test]
    async fn a_pinned_read_joining_a_checkpoint_load_from_before_a_reorg_is_refused()
    -> Result<(), Box<dyn Error>> {
        let HeldReplayQuery {
            _store,
            reader,
            replays,
            query,
            pin,
        } = held_replay_query(5)?;
        replays.release();
        let loads = reader.hold_latest_checkpoints();
        let request = || {
            let query = query.clone();
            tokio::spawn(async move { query.latest_tree_state_checkpoint(Some(pin)).await })
        };
        let first = request();
        loads.replay_started().await;
        reader.replace_snapshot();
        let joined = request();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!joined.is_finished(), "the second read joins the load");
        loads.release();

        for (name, answer) in [("first", first.await?), ("joined", joined.await?)] {
            assert!(refuses_pin(&answer, pin), "{name} read answered {answer:?}");
        }
        Ok(())
    }

    /// A pinned read that joins a tree-state replay, which another read
    /// started before a reorg replaced the pinned tip, is refused.
    #[tokio::test]
    async fn a_pinned_read_joining_a_replay_from_before_a_reorg_is_refused()
    -> Result<(), Box<dyn Error>> {
        let HeldReplayQuery {
            _store,
            reader,
            replays,
            query,
            pin,
        } = held_replay_query(3)?;
        let height = BlockHeight::new(2);
        let request = || {
            let query = query.clone();
            tokio::spawn(async move { query.tree_state_at(height, Some(pin)).await })
        };
        let first = request();
        replays.replay_started().await;
        reader.replace_snapshot();
        let joined = request();
        tokio::time::timeout(Duration::from_secs(5), async {
            while query.tree_state_replays.waiter_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        replays.release();

        for (name, answer) in [("first", first.await?), ("joined", joined.await?)] {
            assert!(refuses_pin(&answer, pin), "{name} read answered {answer:?}");
        }
        assert_eq!(replays.runs.load(std::sync::atomic::Ordering::Relaxed), 1);
        // Neither read confirmed the replay's epoch, so neither kept it.
        let key = ReplayKey::new(height, reader.as_ref());
        let weak = Arc::downgrade(&reader);
        let generation = ReaderGeneration::static_for_test(&weak, true);
        let deadline = query.tree_state_replays.deadline();
        assert!(
            matches!(
                query
                    .tree_state_replays
                    .select(&key, &generation, deadline, None)?,
                Selection::Waiting(_)
            ),
            "a replay whose epoch was refused entered the settled cache"
        );
        Ok(())
    }

    /// An unpinned cached unsettled tree state follows a replaced tip.
    ///
    /// Once a reorg replaced the pair's tip, the read answers from the
    /// replacement, while a settled height keeps answering from the cache
    /// without a snapshot check.
    #[tokio::test]
    async fn an_unpinned_cached_unsettled_tree_state_follows_a_replaced_tip()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
        let replacement_chain = chain.fork_at(BlockHeight::new(3))?.extend_blocks(3);
        let stale = observed_serving_pair(&chain, 5, 2)?;
        let replacement = observed_serving_pair(&replacement_chain, 5, 2)?;
        let stale_pair = Arc::clone(&stale.pair);
        let replacement_pair = Arc::clone(&replacement.pair);
        let slot = WalletServingPairSlot::new(stale.pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        let (tip, settled) = (BlockHeight::new(5), BlockHeight::new(2));

        let cached_latest = query.latest_tree_state_checkpoint_hex(None).await?;
        assert_eq!(cached_latest.height, tip);
        let cached_tip = query.tree_state_at(tip, None).await?;
        let cached_settled = query.tree_state_at(settled, None).await?;
        let cached_settled_hex = query.tree_state_hex_at(settled, None).await?;
        let reads = stale.reader.reads();
        stale.reader.replace_snapshot();

        // No reorg replaces a settled block, so neither form checks the
        // snapshot or reads storage.
        assert_eq!(query.tree_state_at(settled, None).await?, cached_settled);
        assert_eq!(
            query.tree_state_hex_at(settled, None).await?,
            cached_settled_hex
        );
        assert_eq!(stale.reader.reads(), reads);
        assert!(!stale_pair.has_missing_table_file());

        let publish_replacement = async {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !stale_pair.has_missing_table_file() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            slot.publish_for_test(Arc::clone(&replacement_pair));
            Ok::<(), Box<dyn Error>>(())
        };
        let (native, hex, latest, published) = tokio::join!(
            query.tree_state_at(tip, None),
            query.tree_state_hex_at(tip, None),
            query.latest_tree_state_checkpoint_hex(None),
            publish_replacement,
        );
        published?;
        let replaced_tip = replacement_pair.chain_epoch().visible_tip_hash;
        assert_ne!(replaced_tip, cached_tip.block_hash);
        let native = native?;
        assert_eq!(native.block_hash, replaced_tip);
        assert_eq!(native.chain_epoch, replacement_pair.chain_epoch());
        let replaced_hex = encode_rpc_block_hash_hex(replaced_tip);
        assert_eq!(hex?.hash, replaced_hex);
        assert_eq!(latest?.hash, replaced_hex);
        Ok(())
    }

    /// A pinned read of an unsettled tree state that the pair cached is
    /// refused once a reorg replaced the pinned tip.
    #[tokio::test]
    async fn a_pinned_cached_unsettled_tree_state_is_refused_after_a_replaced_tip()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
        let stale = observed_serving_pair(&chain, 5, 2)?;
        let pin = stale.pair.chain_epoch().id;
        let query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(stale.pair));
        let tip = BlockHeight::new(5);
        query.tree_state_at(tip, Some(pin)).await?;
        query.tree_state_hex_at(tip, Some(pin)).await?;
        stale.reader.replace_snapshot();

        let native = query.tree_state_at(tip, Some(pin)).await;
        assert!(refuses_pin(&native, pin), "native read answered {native:?}");
        let hex = query.tree_state_hex_at(tip, Some(pin)).await;
        assert!(
            matches!(
                hex,
                Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == pin
            ),
            "hex read answered {hex:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_surviving_wallet_counts_one_answer_and_one_shared_seed_lookup()
    -> Result<(), Box<dyn Error>> {
        use std::sync::atomic::Ordering;

        let recorder = PrometheusBuilder::new().build_recorder();
        let metrics = recorder.handle();
        let _local_recorder = metrics::set_default_local_recorder(&recorder);
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let (reader, gate) =
            ObservedCanonicalReader::holding_replays(RocksDbCanonicalReader::new(canonical)?);
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(reader),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let mut query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO)
            .with_waiters_per_slot(NonZeroU32::MIN);
        let height = BlockHeight::new(2);
        let request = || {
            let query = query.clone();
            tokio::spawn(async move { query.tree_state_at(height, None).await })
        };
        let first = request();
        gate.replay_started().await;
        let follower = request();
        tokio::time::timeout(Duration::from_secs(5), async {
            while query.tree_state_replays.waiter_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert!(matches!(
            request().await?,
            Err(QueryError::TreeStateReplayLimitReached { .. })
        ));
        first.abort();
        assert!(first.await.is_err_and(|error| error.is_cancelled()));
        assert_eq!(query.tree_state_replays.waiter_count(), 0);
        gate.release();
        assert_eq!(follower.await??.height, height);
        assert_eq!(query.tree_state_at(height, None).await?.height, height);
        assert_eq!(gate.runs.load(Ordering::Relaxed), 1);
        assert_eq!(gate.seed_lookups.load(Ordering::Relaxed), 1);
        let rendered = metrics.render();
        for expected in [
            r#"zinder_query_tree_state_reads_total{source="coalesced"} 1"#,
            r#"zinder_query_tree_state_reads_total{source="cached"} 1"#,
            "zinder_query_tree_state_replayed_blocks_count 1",
            "zinder_query_tree_state_replay_duration_seconds_count 1",
        ] {
            assert!(
                rendered.lines().any(|line| line == expected),
                "missing {expected}"
            );
        }
        assert!(!rendered.contains(r#"source="replayed""#));
        Ok(())
    }

    /// A saturated limit refuses reconstructions but still serves a stored
    /// checkpoint, and admits reconstructions again once a slot frees.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_saturated_replay_limit_refuses_only_reconstructed_heights()
    -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let mut query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);
        let reconstructed = BlockHeight::new(2);
        let checkpointed_tip = BlockHeight::new(3);

        let held_slot = query.tree_state_replays.admit().await?;
        assert!(matches!(
            query.tree_state_at(reconstructed, None).await,
            Err(QueryError::TreeStateReplayLimitReached {
                max_concurrent_replays
            }) if max_concurrent_replays == NonZeroU32::MIN
        ));
        assert_eq!(
            query.tree_state_at(checkpointed_tip, None).await?.height,
            checkpointed_tip
        );

        drop(held_slot);
        assert_eq!(
            query.tree_state_at(reconstructed, None).await?.height,
            reconstructed
        );
        Ok(())
    }

    /// A reconstruction that finds the only slot taken waits for it and is
    /// served once the slot frees within the wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reconstruction_waits_for_a_slot_that_frees_within_the_wait()
    -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let mut query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);
        let query = query.with_tree_state_replay_wait(Duration::from_secs(5));
        let reconstructed = BlockHeight::new(2);

        let held_slot = query.tree_state_replays.admit().await?;
        let waiting = tokio::spawn({
            let query = query.clone();
            async move { query.tree_state_at(reconstructed, None).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !waiting.is_finished(),
            "the request did not wait for the slot"
        );
        drop(held_slot);

        assert_eq!(waiting.await??.height, reconstructed);
        Ok(())
    }

    /// A probe that exposes no epoch reads the current epoch without marking
    /// the pair observed, so it never retains a replaced generation for pins.
    #[tokio::test]
    async fn current_chain_epoch_leaves_the_pair_unobserved() -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let expected = pair.chain_epoch();
        let slot = WalletServingPairSlot::new(pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());

        assert_eq!(query.current_chain_epoch(), Some(expected));
        assert!(!slot.capture_ephemeral().is_observed_for_epoch_pin());
        query.visible_tip_block(None).await?;
        assert!(slot.capture_ephemeral().is_observed_for_epoch_pin());
        Ok(())
    }

    /// A subscription wakes on the publication that replaces the pair it saw.
    ///
    /// Neither the subscription nor the unpinned tip read marks a pair
    /// observed, so publication releases the replaced pair at once instead of
    /// retaining it for epoch pins.
    #[tokio::test]
    async fn a_publication_subscription_wakes_on_the_next_publication() -> Result<(), Box<dyn Error>>
    {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let activations = sample_regtest_upgrade_activations();
        let mut original = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let mut updated =
            WalletServingStoreFixture::from_chain(&chain.extend_blocks(1), &activations)?;
        let read_pair = |store: &mut WalletServingStoreFixture| -> Result<_, Box<dyn Error>> {
            let (canonical, wallet) = store.take_readers()?;
            Ok(Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?))
        };
        let first_pair = read_pair(&mut original)?;
        let first_tip = first_pair.chain_epoch().visible_tip_height;
        let replaced = Arc::downgrade(&first_pair);
        let slot = WalletServingPairSlot::new(first_pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        let mut publications = query
            .subscribe_publications()
            .ok_or("a slot-backed query publishes replacements")?;
        let seen = query
            .current_visible_tip_height()
            .ok_or("a slot-backed query reads its tip unpinned")?;
        assert_eq!(seen, first_tip);
        assert!(!slot.capture_ephemeral().is_observed_for_epoch_pin());
        assert!(!publications.has_changed()?);

        slot.publish_for_test(read_pair(&mut updated)?);
        tokio::time::timeout(Duration::from_secs(1), publications.changed()).await??;
        assert!(
            replaced.upgrade().is_none(),
            "the replaced pair was retained for epoch pins"
        );
        let advanced = query
            .current_visible_tip_height()
            .ok_or("a slot-backed query reads its tip unpinned")?;
        assert_eq!(advanced.value(), seen.value() + 1);
        assert!(!slot.capture_ephemeral().is_observed_for_epoch_pin());
        Ok(())
    }

    #[tokio::test]
    async fn replacement_serves_the_waiting_wallet_before_a_later_wallet()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let activations = sample_regtest_upgrade_activations();
        let mut original = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let mut updated =
            WalletServingStoreFixture::from_chain(&chain.extend_blocks(1), &activations)?;
        let read_pair = |store: &mut WalletServingStoreFixture| -> Result<_, Box<dyn Error>> {
            let (canonical, wallet) = store.take_readers()?;
            Ok(Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?))
        };
        let slot = WalletServingPairSlot::new(read_pair(&mut original)?);
        let mut query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        query.tree_state_replays =
            TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::from_secs(4));
        let occupied = query.tree_state_replays.admit().await?;
        let first = tokio::spawn({
            let query = query.clone();
            async move { query.tree_state_at(BlockHeight::new(2), None).await }
        });
        query.tree_state_replays.wait_for_waiters(1).await?;
        let later = query.tree_state_replays.admit();
        tokio::pin!(later);
        assert!(futures_util::poll!(&mut later).is_pending());
        slot.publish_for_test(read_pair(&mut updated)?);
        drop(occupied);
        let answer = first.await??;
        assert_eq!(answer.height, BlockHeight::new(2));
        assert_eq!(answer.chain_epoch.visible_tip_height, BlockHeight::new(4));
        drop(later.await?);
        Ok(())
    }

    /// A request whose pair is replaced while it waits for a rebuild slot
    /// records how the new pair answered: here from the checkpoint it
    /// stores, with no replayed blocks and no rebuild time.
    #[tokio::test]
    async fn a_pair_replaced_during_the_slot_wait_records_how_it_answered()
    -> Result<(), Box<dyn Error>> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let rendered = recorder.handle();
        let _local_recorder = metrics::set_default_local_recorder(&recorder);
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        // Construction checkpoints only the tip of the first store, and
        // height 2 as the build tip of the store that live-appends block 3.
        let mut replaying = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let mut storing =
            WalletServingStoreFixture::from_chain_after_live_append(&chain, &activations)?;
        let (canonical, wallet) = replaying.take_readers()?;
        let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?));
        let (canonical, wallet) = storing.take_readers()?;
        let replacement = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let replacement_epoch = replacement.canonical_fence().chain_epoch_id();
        let mut query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);
        let query = query.with_tree_state_replay_wait(Duration::from_secs(5));
        let height = BlockHeight::new(2);

        let held_slot = query.tree_state_replays.admit().await?;
        let waiting = tokio::spawn({
            let query = query.clone();
            async move { query.tree_state_at(height, None).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !waiting.is_finished(),
            "the request did not wait for the slot"
        );
        slot.publish_for_test(replacement);
        drop(held_slot);
        let tree_state = waiting.await??;

        assert_eq!(tree_state.height, height);
        assert_eq!(tree_state.chain_epoch.id, replacement_epoch);
        let rendered = rendered.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "zinder_query_tree_state_reads_total{source=\"stored\"} 1"),
            "the read must count as stored:\n{rendered}"
        );
        for absent in [
            "zinder_query_tree_state_reads_total{source=\"replayed\"",
            "zinder_query_tree_state_replay_duration_seconds",
        ] {
            assert!(
                !rendered.contains(absent),
                "a stored answer records no rebuild ({absent}):\n{rendered}"
            );
        }
        Ok(())
    }

    /// Reads count per caller and reconstruction work counts per rebuild.
    #[tokio::test]
    async fn tree_state_reads_record_depth_slot_and_replay_time() -> Result<(), Box<dyn Error>> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let rendered = recorder.handle();
        let _local_recorder = metrics::set_default_local_recorder(&recorder);
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let mut query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);

        query.tree_state_at(BlockHeight::new(3), None).await?;
        query.tree_state_at(BlockHeight::new(2), None).await?;
        let held_slot = query.tree_state_replays.admit().await?;
        assert_eq!(
            query.tree_state_at(BlockHeight::new(2), None).await?.height,
            BlockHeight::new(2)
        );
        assert!(
            query
                .tree_state_at(BlockHeight::new(1), None)
                .await
                .is_err()
        );
        drop(held_slot);

        let rendered = rendered.render();
        for expected in [
            "zinder_query_tree_state_reads_total{source=\"stored\"} 1",
            "zinder_query_tree_state_reads_total{source=\"replayed\"} 1",
            "zinder_query_tree_state_reads_total{source=\"cached\"} 1",
            "zinder_query_tree_state_replayed_blocks_count 1",
            "zinder_query_tree_state_replayed_commitments_count{pool=\"sapling\"} 1",
            "zinder_query_tree_state_replayed_commitments_count{pool=\"orchard\"} 1",
            "zinder_query_tree_state_replayed_commitments_count{pool=\"ironwood\"} 1",
            "zinder_query_tree_state_replay_duration_seconds_count 1",
            "zinder_query_tree_state_replay_wait_duration_seconds_count 3",
            "zinder_query_tree_state_replay_admissions_total 2",
            "zinder_query_tree_state_replay_refusals_total{reason=\"wait_expired\"} 1",
        ] {
            assert!(
                rendered.lines().any(|line| line == expected),
                "missing {expected}:\n{rendered}"
            );
        }
        Ok(())
    }

    fn build_serving_pair(
        chain: &ChainFixture,
        through: u32,
        settled: u32,
    ) -> Result<(WalletServingStoreFixture, Arc<WalletServingReadPair>), Box<dyn Error>> {
        let baseline = CanonicalBaseline::new(chain)
            .through(BlockHeight::new(through))
            .with_settled_tip(BlockHeight::new(settled));
        let mut store =
            CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?
                .into_serving_store_fixture()?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((store, pair))
    }

    #[tokio::test]
    async fn settled_cache_survives_tip_advances_and_resets_on_fork() -> Result<(), Box<dyn Error>>
    {
        let recorder = PrometheusBuilder::new().build_recorder();
        let rendered = recorder.handle();
        let _local_recorder = metrics::set_default_local_recorder(&recorder);
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
        let fork_chain = chain.fork_at(BlockHeight::new(2))?.extend_blocks(4);
        let (_s1, initial) = build_serving_pair(&chain, 3, 2)?;
        let (_s2, appended) = build_serving_pair(&chain, 4, 2)?;
        let (_s3, settled_extended) = build_serving_pair(&chain, 5, 4)?;
        let (_s4, settled_fork) = build_serving_pair(&fork_chain, 5, 4)?;

        let slot = WalletServingPairSlot::new(initial);
        let mut query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);
        let height = BlockHeight::new(2);

        let first = query.tree_state_at(height, None).await?;
        slot.publish_for_test(appended);
        let second = query.tree_state_at(height, None).await?;
        slot.publish_for_test(settled_extended);
        let third = query.tree_state_at(height, None).await?;
        assert_eq!(second.frontiers, first.frontiers);
        assert_eq!(third.frontiers, first.frontiers);

        slot.publish_for_test(settled_fork);
        let rebuilt = query.tree_state_at(height, None).await?;
        assert_ne!(rebuilt.block_hash, first.block_hash);

        let report = rendered.render();
        assert!(
            report
                .lines()
                .any(|line| line == "zinder_query_tree_state_reads_total{source=\"cached\"} 2"),
            "expected two cached hits across visible and settled tip advances:\n{report}"
        );
        assert!(
            report
                .lines()
                .any(|line| line == "zinder_query_tree_state_reads_total{source=\"replayed\"} 2"),
            "expected initial replay plus one post-fork rebuild:\n{report}"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn tree_state_at_preserves_deadline_across_reader_invalidation_retry()
    -> Result<(), Box<dyn Error>> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
        let (_s1, initial) = build_serving_pair(&chain, 4, 2)?;
        let (_s2, replacement) = build_serving_pair(&chain, 4, 2)?;
        let slot = WalletServingPairSlot::new(initial);
        let mut query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        let wait_budget = Duration::from_millis(200);
        query.tree_state_replays = TreeStateReplayLimit::new(NonZeroU32::MIN, wait_budget);

        // Hold the only replay slot so the replacement attempt hits `admit()`
        // and must time out at the original request deadline, not a reset one.
        let held_slot = query.tree_state_replays.admit().await?;
        let started = tokio::time::Instant::now();
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed_deadlines = Arc::new(parking_lot::Mutex::new(Vec::new()));

        let outcome = query
            .resolve_tree_state_at(BlockHeight::new(2), None, {
                let slot = slot.clone();
                let replacement = Arc::clone(&replacement);
                let attempts = Arc::clone(&attempts);
                let observed_deadlines = Arc::clone(&observed_deadlines);
                move |replays, key, cache_gen, reader, req_deadline| {
                    let slot = slot.clone();
                    let replacement = Arc::clone(&replacement);
                    let attempts = Arc::clone(&attempts);
                    let observed_deadlines = Arc::clone(&observed_deadlines);
                    async move {
                        observed_deadlines.lock().push(req_deadline);
                        if attempts.fetch_add(1, Ordering::AcqRel) == 0 {
                            tokio::time::sleep(Duration::from_millis(80)).await;
                            slot.publish_for_test(replacement);
                            return Err(QueryError::canonical_read(
                                crate::StorageReadError::ReaderInvalidated {
                                    source: Box::new(std::io::Error::other(
                                        "simulated missing table file",
                                    )),
                                },
                            ));
                        }
                        replays
                            .ready_state(&key, &cache_gen, &reader, req_deadline)
                            .await
                    }
                }
            })
            .await;

        let elapsed = started.elapsed();
        drop(held_slot);
        assert!(
            matches!(outcome, Err(QueryError::TreeStateReplayLimitReached { .. })),
            "expected replay wait expiry, got {outcome:?}"
        );
        let deadlines = observed_deadlines.lock().clone();
        assert_eq!(deadlines.len(), 2, "expected initial attempt + retry");
        assert_eq!(
            deadlines[0], deadlines[1],
            "reader invalidation retry must reuse the initial replay deadline"
        );
        assert_eq!(
            elapsed, wait_budget,
            "reader invalidation must not extend the request's wait budget"
        );
        Ok(())
    }

    struct ObservedPairFixture {
        _store: WalletServingStoreFixture,
        reader: Arc<ObservedCanonicalReader>,
        pair: Arc<WalletServingReadPair>,
    }

    fn observed_serving_pair(
        chain: &ChainFixture,
        through: u32,
        settled: u32,
    ) -> Result<ObservedPairFixture, Box<dyn Error>> {
        observed_serving_pair_after_appends(chain, through, settled, 0)
    }

    /// Builds the pair `observed_serving_pair` does, after `appends` live
    /// blocks, each committed at its own later epoch.
    fn observed_serving_pair_after_appends(
        chain: &ChainFixture,
        through: u32,
        settled: u32,
        appends: u32,
    ) -> Result<ObservedPairFixture, Box<dyn Error>> {
        let baseline = CanonicalBaseline::new(chain)
            .through(BlockHeight::new(through))
            .with_settled_tip(BlockHeight::new(settled));
        let mut writer =
            CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
        for _ in 0..appends {
            writer.append_live_block(chain)?;
        }
        let mut store = writer.into_serving_store_fixture()?;
        let (canonical, wallet) = store.take_readers()?;
        let reader = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::<ObservedCanonicalReader>::clone(&reader),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok(ObservedPairFixture {
            _store: store,
            reader,
            pair,
        })
    }

    #[tokio::test]
    async fn warm_latest_and_tip_hex_tree_states_perform_zero_storage_reads_and_follow_publications()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(6);
        let first = observed_serving_pair(&chain, 5, 2)?;
        let next = observed_serving_pair(&chain, 6, 3)?;
        let first_weak = Arc::downgrade(&first.pair);
        let slot = WalletServingPairSlot::new(first.pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());

        assert_eq!(first.reader.reads(), 0);
        let cold_latest = query.latest_tree_state_checkpoint_hex(None).await?;
        assert_eq!(cold_latest.height, BlockHeight::new(5));
        assert_eq!(first.reader.reads(), 1);
        assert!(
            !slot.capture_ephemeral().is_observed_for_epoch_pin(),
            "unpinned hex tree-state reads must not retain replaced pairs for epoch pins"
        );

        let warm_latest = query.latest_tree_state_checkpoint_hex(None).await?;
        let warm_tip = query.tree_state_hex_at(BlockHeight::new(5), None).await?;
        assert_eq!(warm_latest, cold_latest);
        assert_eq!(warm_tip, cold_latest);
        assert_eq!(
            first.reader.reads(),
            1,
            "warm latest and tip hex reads must perform zero storage reads"
        );
        assert!(!slot.capture_ephemeral().is_observed_for_epoch_pin());

        let native_tip = query.tree_state_at(BlockHeight::new(5), None).await?;
        assert_eq!(
            crate::ServedTreeStateHex::from_tree_state(&native_tip),
            warm_tip
        );
        assert_eq!(first.reader.reads(), 1);
        slot.capture_ephemeral().clear_observation_for_test();

        slot.publish_for_test(next.pair);
        assert!(
            first_weak.upgrade().is_none(),
            "unobserved pair must release immediately on publication"
        );
        let advanced_tip = query.tree_state_hex_at(BlockHeight::new(6), None).await?;
        let advanced_latest = query.latest_tree_state_checkpoint_hex(None).await?;
        assert_eq!(advanced_tip.height, BlockHeight::new(6));
        assert_eq!(advanced_latest, advanced_tip);
        assert_eq!(
            next.reader.reads(),
            1,
            "tip read populates the pair checkpoint cache for subsequent latest reads"
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalidated_latest_checkpoint_reader_is_never_cached_and_recovers_ephemerally()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
        let stale = observed_serving_pair(&chain, 5, 2)?;
        let replacement = observed_serving_pair(&chain, 5, 2)?;
        stale.reader.fail_next_latest_checkpoint();
        let stale_pair = Arc::clone(&stale.pair);
        let replacement_pair = Arc::clone(&replacement.pair);
        let slot = WalletServingPairSlot::new(stale.pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());

        let publish_replacement = async {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !stale_pair.has_missing_table_file() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            assert!(
                stale_pair.cached_latest_tree_state_checkpoint().is_none(),
                "invalidated storage read must never poison the pair checkpoint cache"
            );
            slot.publish_for_test(Arc::clone(&replacement_pair));
            Ok::<(), Box<dyn Error>>(())
        };
        let (hex, published) = tokio::join!(
            query.latest_tree_state_checkpoint_hex(None),
            publish_replacement
        );
        published?;
        let hex = hex?;
        assert_eq!(hex.height, BlockHeight::new(5));
        assert_eq!(stale.reader.reads(), 1);
        assert_eq!(replacement.reader.reads(), 1);
        assert!(
            !replacement_pair.is_observed_for_epoch_pin(),
            "ephemeral recovery must not observe the replacement pair"
        );
        Ok(())
    }

    /// The schedule names its epoch, so a pinned read can follow it: the pair
    /// it read stays pinnable after a publication replaces it. The table alone
    /// names no epoch and keeps no pair.
    #[tokio::test]
    async fn a_schedule_read_keeps_its_epoch_pinnable_after_publication()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(6);
        let first = observed_serving_pair(&chain, 5, 2)?;
        let next = observed_serving_pair_after_appends(&chain, 5, 2, 1)?;
        let first_epoch = first.pair.canonical_fence().chain_epoch_id();
        assert_ne!(next.pair.canonical_fence().chain_epoch_id(), first_epoch);
        let slot = WalletServingPairSlot::new(first.pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());

        let activations = query.network_upgrade_activations().await?;
        assert!(!slot.capture_ephemeral().is_observed_for_epoch_pin());
        let schedule = query.network_upgrade_schedule().await?;
        assert_eq!(schedule.activations, activations);
        assert_eq!(schedule.chain_epoch.id, first_epoch);
        assert!(slot.capture_ephemeral().is_observed_for_epoch_pin());

        slot.publish_for_test(next.pair);
        let retained: Vec<_> = slot
            .retained_replaced_at()
            .into_iter()
            .map(|(chain_epoch_id, _)| chain_epoch_id)
            .collect();
        assert_eq!(retained, vec![first_epoch]);
        Ok(())
    }

    /// A schedule read whose pair was reported invalidated recovers onto the
    /// replacement and keeps that pair pinnable too, since the schedule names
    /// the replacement's epoch.
    #[tokio::test]
    async fn a_schedule_read_recovering_onto_a_replacement_keeps_it_pinnable()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(7);
        let stale = observed_serving_pair(&chain, 5, 2)?;
        let replacement = observed_serving_pair_after_appends(&chain, 5, 2, 1)?;
        let later = observed_serving_pair_after_appends(&chain, 5, 2, 2)?;
        let stale_pair = Arc::clone(&stale.pair);
        let replacement_pair = Arc::clone(&replacement.pair);
        let replacement_epoch = replacement_pair.canonical_fence().chain_epoch_id();
        let slot = WalletServingPairSlot::new(stale.pair);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone());
        assert!(stale_pair.mark_table_file_missing());
        stale.reader.replace_snapshot();

        let reading = tokio::spawn({
            let query = query.clone();
            async move { query.network_upgrade_schedule().await }
        });
        // Publish only once the read captured the stale pair, so it reaches
        // the replacement through recovery rather than by capturing it.
        tokio::time::timeout(Duration::from_secs(5), async {
            while !stale_pair.is_observed_for_epoch_pin() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| "the schedule read never captured the stale pair")?;
        slot.publish_for_test(Arc::clone(&replacement_pair));
        let schedule = reading.await??;

        assert_eq!(schedule.chain_epoch, replacement_pair.chain_epoch());
        assert!(replacement_pair.is_observed_for_epoch_pin());
        slot.publish_for_test(later.pair);
        assert!(
            slot.retained_replaced_at()
                .iter()
                .any(|(chain_epoch_id, _)| *chain_epoch_id == replacement_epoch),
            "the recovered schedule's epoch is no longer pinnable"
        );
        Ok(())
    }
}

#[cfg(test)]
mod block_selector_read_tests {
    use std::{error::Error, sync::Arc};

    use zinder_core::{BlockHash, BlockHeight, BlockId, BlockSelector, Network};
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use crate::{
        QueryError, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi,
        WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
        observed_canonical_reader::ObservedCanonicalReader,
    };

    /// A header selected by hash is resolved and read in one storage read,
    /// so in one hop to the blocking pool.
    #[tokio::test]
    async fn a_header_selected_by_hash_takes_one_storage_read() -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let canonical = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::<ObservedCanonicalReader>::clone(&canonical),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        let block = chain
            .block_at(BlockHeight::new(2))
            .ok_or("the fixture has a block at height 2")?;

        let header = query
            .block_header_by_selector(BlockSelector::Hash(block.hash), None)
            .await?;
        assert_eq!(
            header.block_header.block_id,
            BlockId::new(block.height, block.hash)
        );
        assert_eq!(canonical.reads(), 1);

        let unknown = query
            .block_header_by_selector(BlockSelector::Hash(BlockHash::from_bytes([0xee; 32])), None)
            .await;
        assert!(matches!(unknown, Err(QueryError::BlockNotInBestChain)));
        assert_eq!(canonical.reads(), 2);
        Ok(())
    }
}

#[cfg(test)]
mod compact_block_stream_tests {
    use std::{error::Error, num::NonZeroU32, sync::Arc, time::Duration};

    use tokio_stream::StreamExt as _;
    use tonic::{Code, Request, Response, Status};
    use zinder_core::{BlockHeight, BlockHeightRange, ChainEpochId, Network};
    use zinder_proto::v1::chain::{self, chain_index_server::ChainIndex as ChainIndexService};
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixture,
        WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use crate::{
        AdmittedIngestControl, NativeIndexGrpcAdapter, QueryError, RocksDbCanonicalReader,
        RocksDbWalletReader, WalletEndpointMetadata, WalletQueryApi, WalletServingPairSlot,
        WalletServingQuery, WalletServingReadPair,
    };

    type NativeQuery = WalletServingQuery<(), AdmittedIngestControl>;

    /// The only blocking thread of a runtime built with one, held until
    /// [`release`](Self::release).
    struct HeldBlockingPool {
        release: tokio::sync::oneshot::Sender<()>,
        holder: tokio::task::JoinHandle<()>,
    }

    impl HeldBlockingPool {
        async fn hold() -> Result<Self, Box<dyn Error>> {
            let (pool_held, pool_held_receiver) = tokio::sync::oneshot::channel();
            let (release, pool_released) = tokio::sync::oneshot::channel::<()>();
            let holder = tokio::task::spawn_blocking(move || {
                let _ = pool_held.send(());
                let _ = pool_released.blocking_recv();
            });
            pool_held_receiver.await?;
            Ok(Self { release, holder })
        }

        async fn release(self) -> Result<(), Box<dyn Error>> {
            self.release
                .send(())
                .map_err(|()| "the held blocking thread stopped waiting")?;
            self.holder.await?;
            Ok(())
        }
    }

    /// A native adapter over three blocks that serves one stream at once,
    /// whose stream reads keep at most `sub_read_bytes` each.
    struct OneStreamAdapter {
        adapter: NativeIndexGrpcAdapter<NativeQuery>,
        /// Counts the canonical reads the adapter's streams issue.
        reader: Arc<crate::observed_canonical_reader::ObservedCanonicalReader>,
        pair: Arc<WalletServingReadPair>,
        pair_slot: WalletServingPairSlot,
        _store: WalletServingStoreFixture,
        _ingest: IngestControlFixture,
    }

    impl OneStreamAdapter {
        /// Publishes the current pair again, which wakes waiting follow
        /// streams without changing what they read.
        fn republish(&self) {
            self.pair_slot.publish_for_test(Arc::clone(&self.pair));
        }
    }

    async fn one_stream_adapter(sub_read_bytes: usize) -> Result<OneStreamAdapter, Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let reader = Arc::new(
            crate::observed_canonical_reader::ObservedCanonicalReader::new(
                RocksDbCanonicalReader::new(canonical)?,
            ),
        );
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::<crate::observed_canonical_reader::ObservedCanonicalReader>::clone(&reader),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let slot = WalletServingPairSlot::new(Arc::clone(&pair));
        let ingest_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let ingest_control =
            AdmittedIngestControl::connect(ingest_fixture.endpoint(), None, Network::ZcashRegtest)
                .await?;
        let mut query =
            WalletServingQuery::from_admitted_native_serving_pair(slot.clone(), ingest_control);
        query.compact_block_stream_sub_read_bytes = sub_read_bytes;
        let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default())
            .with_max_concurrent_compact_block_streams(NonZeroU32::MIN);
        Ok(OneStreamAdapter {
            adapter,
            reader,
            pair,
            pair_slot: slot,
            _store: store,
            _ingest: ingest_fixture,
        })
    }

    /// Only a gRPC request for the chain view observes the serving pair.
    ///
    /// A request for the table alone leaves it unobserved, so a client that
    /// polls the table keeps no generation; a request for the chain view
    /// observes the pair whose epoch it names.
    #[tokio::test]
    async fn only_a_chain_view_request_keeps_the_pair_pinnable() -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(usize::MAX).await?;
        let request = |include_chain_view| {
            Request::new(chain::NetworkUpgradeActivationsRequest { include_chain_view })
        };

        let table =
            ChainIndexService::network_upgrade_activations(&fixture.adapter, request(false))
                .await?
                .into_inner();
        assert_ne!(table.activations, Vec::new());
        assert!(table.chain_view.is_none());
        assert!(!fixture.pair.is_observed_for_epoch_pin());

        let schedule =
            ChainIndexService::network_upgrade_activations(&fixture.adapter, request(true))
                .await?
                .into_inner();
        assert_eq!(schedule.activations, table.activations);
        let served_epoch = schedule
            .chain_view
            .and_then(|view| view.chain_epoch)
            .ok_or("a chain view request was answered without its epoch")?;
        assert_eq!(
            served_epoch.chain_epoch_id,
            fixture.pair.chain_epoch().id.value()
        );
        assert!(fixture.pair.is_observed_for_epoch_pin());
        Ok(())
    }

    fn range_request(end_height: u32) -> Request<chain::CompactBlocksInRangeRequest> {
        Request::new(chain::CompactBlocksInRangeRequest {
            start_height: 1,
            end_height,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        })
    }

    /// Asserts that opening a stream is refused at once because the only
    /// slot is still taken.
    async fn assert_slot_taken(
        adapter: &NativeIndexGrpcAdapter<NativeQuery>,
    ) -> Result<(), Box<dyn Error>> {
        let opened = tokio::time::timeout(
            Duration::from_secs(1),
            ChainIndexService::compact_blocks_in_range(adapter, range_request(3)),
        )
        .await
        .map_err(|_| "a stream took the slot a queued read still needs")?;
        match opened {
            Ok(_) => Err("a stream opened while the only slot was taken".into()),
            Err(status) if status.code() == Code::ResourceExhausted => Ok(()),
            Err(status) => Err(format!("unexpected status {status:?}").into()),
        }
    }

    /// Waits until a stream opens again once the queued read has ended.
    async fn wait_for_free_slot(
        adapter: &NativeIndexGrpcAdapter<NativeQuery>,
    ) -> Result<(), Box<dyn Error>> {
        let started = std::time::Instant::now();
        loop {
            match ChainIndexService::compact_blocks_in_range(adapter, range_request(3)).await {
                Ok(_) => return Ok(()),
                Err(status) if status.code() == Code::ResourceExhausted => {}
                Err(status) => return Err(format!("unexpected status {status:?}").into()),
            }
            if started.elapsed() > Duration::from_secs(5) {
                return Err("the stream slot was never returned".into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn follow_request() -> Request<chain::FollowBlocksRequest> {
        Request::new(chain::FollowBlocksRequest {
            start: Some(chain::follow_blocks_request::Start::FromHeight(1)),
            family: chain::ChainEventStreamFamily::Visible as i32,
        })
    }

    /// Reads `follow` until it settles the block at `height`, the last step
    /// the stream queues over the three-block fixture.
    async fn read_through_settle(
        follow: &mut (impl tokio_stream::Stream<Item = Result<chain::FollowBlocksStep, Status>> + Unpin),
        height: u32,
    ) -> Result<(), Box<dyn Error>> {
        loop {
            let step = next_follow_step(follow).await?;
            if matches!(&step, chain::follow_blocks_step::Step::Settle(settle)
                if settle.settled_tip.as_ref().is_some_and(|tip| tip.height == height))
            {
                return Ok(());
            }
        }
    }

    /// Reads `follow` until it applies the block at `height`.
    async fn read_through_apply(
        follow: &mut (impl tokio_stream::Stream<Item = Result<chain::FollowBlocksStep, Status>> + Unpin),
        height: u32,
    ) -> Result<(), Box<dyn Error>> {
        loop {
            let step = next_follow_step(follow).await?;
            if matches!(&step, chain::follow_blocks_step::Step::Apply(apply)
                if apply.block.as_ref().is_some_and(|block| block.height == height))
            {
                return Ok(());
            }
        }
    }

    async fn next_follow_step(
        follow: &mut (impl tokio_stream::Stream<Item = Result<chain::FollowBlocksStep, Status>> + Unpin),
    ) -> Result<chain::follow_blocks_step::Step, Box<dyn Error>> {
        let step = tokio::time::timeout(Duration::from_secs(5), follow.next())
            .await
            .map_err(|_| "the follow stream sent nothing")?
            .ok_or("the follow stream ended")??
            .step
            .ok_or("a step without a body")?;
        Ok(step)
    }

    /// Retries `open` while every stream slot is taken.
    async fn open_when_free<T, Open, Opening>(open: Open) -> Result<T, Box<dyn Error>>
    where
        Open: Fn() -> Opening,
        Opening: std::future::Future<Output = Result<Response<T>, Status>>,
    {
        let started = std::time::Instant::now();
        loop {
            match open().await {
                Ok(opened) => return Ok(opened.into_inner()),
                Err(status) if status.code() == Code::ResourceExhausted => {}
                Err(status) => return Err(format!("unexpected status {status:?}").into()),
            }
            if started.elapsed() > Duration::from_secs(5) {
                return Err("no stream slot was returned".into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// `FollowBlocks` shares the compact-block stream slots: it is refused
    /// while every slot is taken, and a stream that delivered its blocks
    /// holds no slot while it waits for more.
    #[tokio::test]
    async fn a_follow_stream_holds_a_compact_block_slot_only_while_a_pass_runs()
    -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(crate::COMPACT_BLOCK_STREAM_SUB_READ_BYTES).await?;
        let adapter = &fixture.adapter;
        let range = ChainIndexService::compact_blocks_in_range(adapter, range_request(3)).await?;
        let refused = ChainIndexService::follow_blocks(adapter, follow_request())
            .await
            .err()
            .map(|status| status.code());
        assert_eq!(refused, Some(Code::ResourceExhausted));
        drop(range);

        let mut follow =
            open_when_free(|| ChainIndexService::follow_blocks(adapter, follow_request())).await?;
        read_through_settle(&mut follow, 3).await?;
        wait_for_free_slot(adapter).await
    }

    /// A follow stream keeps its slot until the client takes every step it
    /// queued, so queued blocks count against the slot limit.
    #[tokio::test]
    async fn a_follow_stream_keeps_its_slot_until_its_queued_steps_are_taken()
    -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(crate::COMPACT_BLOCK_STREAM_SUB_READ_BYTES).await?;
        let adapter = &fixture.adapter;
        let mut follow = ChainIndexService::follow_blocks(adapter, follow_request())
            .await?
            .into_inner();
        // Gives the stream time to queue its blocks and find nothing more.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_slot_taken(adapter).await?;

        read_through_apply(&mut follow, 3).await?;
        assert_slot_taken(adapter).await?;
        read_through_settle(&mut follow, 3).await?;
        wait_for_free_slot(adapter).await
    }

    /// A follow stream whose pass fails keeps its slot until the client takes
    /// every step queued before the failure, and the failure itself.
    #[tokio::test]
    async fn a_failed_follow_pass_keeps_its_slot_until_its_queued_steps_are_taken()
    -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(crate::COMPACT_BLOCK_STREAM_SUB_READ_BYTES).await?;
        let adapter = &fixture.adapter;
        // The first pass reads no header, so the second pass's check that
        // the caller's block is still on the chain fails.
        fixture.reader.fail_next_header_read();
        let mut follow = ChainIndexService::follow_blocks(adapter, follow_request())
            .await?
            .into_inner();
        // Gives the stream time to queue its blocks and fail its next pass.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_slot_taken(adapter).await?;

        read_through_settle(&mut follow, 3).await?;
        assert_slot_taken(adapter).await?;
        let failure = tokio::time::timeout(Duration::from_secs(5), follow.next())
            .await
            .map_err(|_| "the follow stream sent nothing")?;
        match failure {
            Some(Err(status)) if status.code() == Code::NotFound => {}
            other => return Err(format!("expected the failed pass, got {other:?}").into()),
        }
        wait_for_free_slot(adapter).await
    }

    /// A follow stream that needs a slot while every slot is taken keeps
    /// sending `Idle` steps until one frees.
    #[tokio::test]
    async fn a_follow_stream_reports_idle_while_it_waits_for_a_slot() -> Result<(), Box<dyn Error>>
    {
        let mut fixture = one_stream_adapter(crate::COMPACT_BLOCK_STREAM_SUB_READ_BYTES).await?;
        fixture.adapter = fixture
            .adapter
            .with_follow_idle_interval(Duration::from_millis(100));
        let adapter = &fixture.adapter;
        let mut follow = ChainIndexService::follow_blocks(adapter, follow_request())
            .await?
            .into_inner();
        read_through_settle(&mut follow, 3).await?;
        let range = open_when_free(|| {
            ChainIndexService::compact_blocks_in_range(adapter, range_request(3))
        })
        .await?;

        // The publication starts a pass, which waits for the slot the range
        // holds.
        fixture.republish();
        for _ in 0..3 {
            let step = next_follow_step(&mut follow).await?;
            assert!(
                matches!(step, chain::follow_blocks_step::Step::Idle(_)),
                "unexpected step {step:?}"
            );
        }
        drop(range);
        let step = next_follow_step(&mut follow).await?;
        assert!(matches!(step, chain::follow_blocks_step::Step::Idle(_)));
        Ok(())
    }

    fn one_blocking_thread_runtime() -> std::io::Result<tokio::runtime::Runtime> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
    }

    /// A request cancelled while its first read waits on the blocking pool
    /// keeps its stream slot until that read ends.
    #[test]
    fn a_cancelled_compact_block_stream_keeps_its_slot_until_its_read_ends()
    -> Result<(), Box<dyn Error>> {
        one_blocking_thread_runtime()?.block_on(cancel_a_stream_while_its_first_read_waits())
    }

    async fn cancel_a_stream_while_its_first_read_waits() -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(crate::COMPACT_BLOCK_STREAM_SUB_READ_BYTES).await?;
        let adapter = &fixture.adapter;
        let held_pool = HeldBlockingPool::hold().await?;

        let cancelled = tokio::time::timeout(
            Duration::from_millis(100),
            ChainIndexService::compact_blocks_in_range(adapter, range_request(3)),
        )
        .await;
        assert!(cancelled.is_err(), "the stream opened without reading");
        let competing =
            ChainIndexService::compact_nullifiers_in_range(adapter, nullifier_request(1, 3)).await;
        assert!(matches!(competing, Err(status) if status.code() == Code::ResourceExhausted));

        held_pool.release().await?;
        wait_for_free_slot(adapter).await
    }

    /// A follow request cancelled while its first pass waits on the blocking
    /// pool keeps its stream slot until that pass ends.
    #[test]
    fn a_cancelled_follow_open_keeps_its_slot_until_its_first_pass_ends()
    -> Result<(), Box<dyn Error>> {
        one_blocking_thread_runtime()?.block_on(cancel_a_follow_while_its_first_pass_waits())
    }

    async fn cancel_a_follow_while_its_first_pass_waits() -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(crate::COMPACT_BLOCK_STREAM_SUB_READ_BYTES).await?;
        let adapter = &fixture.adapter;
        let held_pool = HeldBlockingPool::hold().await?;

        let cancelled = tokio::time::timeout(
            Duration::from_millis(100),
            ChainIndexService::follow_blocks(adapter, follow_request()),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "the follow stream opened without reading"
        );
        let competing =
            ChainIndexService::compact_nullifiers_in_range(adapter, nullifier_request(1, 3)).await;
        assert!(matches!(competing, Err(status) if status.code() == Code::ResourceExhausted));

        held_pool.release().await?;
        wait_for_free_slot(adapter).await
    }

    /// A stream the client drops while its next read waits on the blocking
    /// pool keeps its slot until that read ends.
    #[test]
    fn a_dropped_compact_block_stream_keeps_its_slot_until_its_next_read_ends()
    -> Result<(), Box<dyn Error>> {
        one_blocking_thread_runtime()?.block_on(drop_a_stream_while_its_next_read_waits())
    }

    async fn drop_a_stream_while_its_next_read_waits() -> Result<(), Box<dyn Error>> {
        let fixture = one_stream_adapter(1).await?;
        let adapter = &fixture.adapter;
        let mut stream = ChainIndexService::compact_blocks_in_range(adapter, range_request(3))
            .await?
            .into_inner();
        assert_eq!(fixture.reader.reads(), 1, "only the first page was read");
        // Held before the stream's task runs, so its second read queues.
        let held_pool = HeldBlockingPool::hold().await?;
        for _ in 0..2 {
            stream.next().await.ok_or("the stream ended early")??;
        }
        // The second read is issued once the counter moves; the held blocking
        // thread keeps it from running.
        tokio::time::timeout(Duration::from_secs(5), async {
            while fixture.reader.reads() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| "the stream never issued its second read")?;

        drop(stream);
        assert_slot_taken(adapter).await?;

        held_pool.release().await?;
        wait_for_free_slot(adapter).await
    }

    fn query_over(
        blocks: u32,
    ) -> Result<(WalletServingQuery<()>, WalletServingStoreFixture), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(blocks);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair)),
            store,
        ))
    }

    /// A stream whose byte budget keeps one block per read still delivers
    /// every height of its range, in order, under the epoch it names.
    #[tokio::test]
    async fn a_compact_block_stream_reads_its_range_in_byte_capped_pieces()
    -> Result<(), Box<dyn Error>> {
        let (mut query, _store) = query_over(5)?;
        query.compact_block_stream_sub_read_bytes = 1;
        let current_epoch = query.visible_tip_block(None).await?.chain_epoch;

        let mut stream = query
            .ordered_compact_block_stream(
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(5)),
                zinder_store::HeightOrder::Ascending,
                Some(current_epoch.id),
            )
            .await?;
        let mut heights = Vec::new();
        while let Some(block) = stream.blocks.recv().await {
            heights.push(block?.height().value());
        }

        assert_eq!(stream.chain_epoch, current_epoch);
        assert_eq!(heights, [1, 2, 3, 4, 5]);
        Ok(())
    }

    /// A stream pinned to an epoch its pair does not serve fails before it
    /// delivers anything.
    #[tokio::test]
    async fn a_compact_block_stream_refuses_an_unserved_pin_before_streaming()
    -> Result<(), Box<dyn Error>> {
        let (query, _store) = query_over(3)?;
        let unserved = ChainEpochId::new(u64::MAX);

        let outcome = query
            .ordered_compact_block_stream(
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3)),
                zinder_store::HeightOrder::Ascending,
                Some(unserved),
            )
            .await;

        assert!(matches!(
            outcome,
            Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == unserved
        ));
        Ok(())
    }

    struct NativeCompactScan {
        adapter: NativeIndexGrpcAdapter<NativeQuery>,
        pair: Arc<WalletServingReadPair>,
        reader: Arc<crate::observed_canonical_reader::ObservedCanonicalReader>,
        blocks: Vec<zinder_core::CompactBlock>,
        _store: WalletServingStoreFixture,
        _ingest: IngestControlFixture,
    }

    impl NativeCompactScan {
        async fn new(encoded_ranges: bool) -> Result<Self, Box<dyn Error>> {
            use crate::observed_canonical_reader::ObservedCanonicalReader;

            let activations = sample_regtest_upgrade_activations();
            let mut chain = zinder_testkit::with_note_commitments(
                &ChainFixture::new(Network::ZcashRegtest).extend_blocks(4),
                &activations,
            )?;
            let mut nullifier_tag = 0_u8;
            for block in chain.compact_block_artifacts() {
                let mut block = block.into_parts();
                for transaction in &mut block.transactions {
                    for action in &mut transaction.data.orchard_actions {
                        nullifier_tag = nullifier_tag.checked_add(1).ok_or("too many actions")?;
                        action.nullifier[0] = nullifier_tag;
                    }
                }
                chain = chain.with_compact_block_artifact(zinder_core::CompactBlock::new(
                    block.block_id,
                    block.previous_block_hash,
                    block.time,
                    block.transactions,
                    block.chain_metadata,
                )?);
            }
            let mut store =
                WalletServingStoreFixture::from_chain_after_live_append(&chain, &activations)?;
            let (canonical, wallet) = store.take_readers()?;
            let reader = ObservedCanonicalReader::new(RocksDbCanonicalReader::new(canonical)?);
            let reader = Arc::new(if encoded_ranges {
                reader
            } else {
                reader.without_encoded_ranges()
            });
            let pair = Arc::new(WalletServingReadPair::new(
                reader.clone(),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?);
            let ingest = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
            let admitted =
                AdmittedIngestControl::connect(ingest.endpoint(), None, Network::ZcashRegtest)
                    .await?;
            let mut query = WalletServingQuery::from_admitted_native_serving_pair(
                WalletServingPairSlot::new(Arc::clone(&pair)),
                admitted,
            );
            query.compact_block_stream_sub_read_bytes = 1;
            let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default())
                .with_max_concurrent_compact_block_streams(NonZeroU32::MIN);
            Ok(Self {
                adapter,
                pair,
                reader,
                blocks: chain.compact_block_artifacts(),
                _store: store,
                _ingest: ingest,
            })
        }

        /// The range header's view, which carries no writer attestation here.
        fn expected_view(&self) -> chain::ChainView {
            let mut view = crate::data_coverage::served_chain_view_for_test(
                &self.pair,
                self.pair.chain_epoch(),
            );
            view.freshness = Some(zinder_proto::wire::chain_freshness_message(
                &zinder_core::ChainFreshness::unknown(),
            ));
            view
        }

        /// One read per block, plus the read of the tail hashes when the range
        /// reaches above the settled tip.
        fn expected_reads(&self, start: u32, end: u32) -> usize {
            let settled_tip = self.pair.chain_epoch().settled_tip_height.value();
            start.abs_diff(end) as usize + 1 + usize::from(start.max(end) > settled_tip)
        }

        fn expected_blocks(&self, start: u32, end: u32) -> Vec<&zinder_core::CompactBlock> {
            let mut blocks: Vec<_> = self
                .blocks
                .iter()
                .filter(|block| (start.min(end)..=start.max(end)).contains(&block.height().value()))
                .collect();
            if start > end {
                blocks.reverse();
            }
            blocks
        }

        async fn assert_compact_range(&self, start: u32, end: u32) -> Result<(), Box<dyn Error>> {
            use chain::compact_blocks_in_range_chunk::Body;
            use zinder_core::CompactPool;
            use zinder_proto::wire::compact_block_message_for_pools;
            let reads = self.reader.reads();
            let mut stream = ChainIndexService::compact_blocks_in_range(
                &self.adapter,
                Request::new(chain::CompactBlocksInRangeRequest {
                    start_height: start,
                    end_height: end,
                    at_epoch_id: Some(self.pair.chain_epoch().id.value()),
                    at_visible_tip: None,
                    pool_types: vec![chain::CompactPool::Orchard as i32],
                }),
            )
            .await?
            .into_inner();
            assert_eq!(
                stream.next().await.ok_or("missing chain view")??.body,
                Some(Body::Header(self.expected_view()))
            );
            let outcome = ChainIndexService::compact_nullifiers_in_range(
                &self.adapter,
                nullifier_request(start, end),
            )
            .await;
            assert!(matches!(outcome, Err(status) if status.code() == Code::ResourceExhausted));

            for block in self.expected_blocks(start, end) {
                let compact = stream.next().await.ok_or("missing compact block")??;
                assert_eq!(
                    compact.body,
                    Some(Body::Item(compact_block_message_for_pools(
                        block,
                        &[CompactPool::Orchard]
                    ))),
                );
            }
            assert!(stream.next().await.is_none());
            assert_eq!(self.reader.reads() - reads, self.expected_reads(start, end));
            Ok(())
        }

        async fn assert_nullifier_range(&self, start: u32, end: u32) -> Result<(), Box<dyn Error>> {
            use chain::compact_nullifiers_in_range_chunk::Body;
            let reads = self.reader.reads();
            let mut stream = ChainIndexService::compact_nullifiers_in_range(
                &self.adapter,
                nullifier_request(start, end),
            )
            .await?
            .into_inner();
            assert_eq!(
                stream.next().await.ok_or("missing chain view")??.body,
                Some(Body::Header(self.expected_view()))
            );
            assert_slot_taken(&self.adapter).await?;
            for expected in self.expected_blocks(start, end) {
                let Some(Body::Block(block)) =
                    stream.next().await.ok_or("missing nullifier block")??.body
                else {
                    return Err("expected nullifier block after chain view".into());
                };
                assert_orchard_projection(block, expected)?;
            }
            assert!(stream.next().await.is_none());
            assert_eq!(
                self.reader.reads() - reads,
                start.abs_diff(end) as usize + 1,
                "a pinned nullifier scan reads one page per block and no tail hashes"
            );
            Ok(())
        }
    }

    fn assert_orchard_projection(
        block: chain::CompactBlockNullifiers,
        expected: &zinder_core::CompactBlock,
    ) -> Result<(), Box<dyn Error>> {
        let block = zinder_proto::wire::compact_block_nullifiers_from_message(block)?;
        assert_eq!(block.height, expected.height());
        assert_eq!(block.block_hash, expected.block_hash());
        assert_eq!(block.previous_block_hash, expected.previous_block_hash());
        assert_eq!(block.time, expected.time());
        let expected_transactions: Vec<_> = expected
            .transactions()
            .iter()
            .filter(|tx| !tx.data.orchard_actions.is_empty())
            .map(|tx| zinder_core::CompactTransactionNullifiers {
                index: tx.index,
                transaction_id: tx.transaction_id,
                sapling_nullifiers: Vec::new(),
                orchard_nullifiers: tx
                    .data
                    .orchard_actions
                    .iter()
                    .map(|action| action.nullifier)
                    .collect(),
                ironwood_nullifiers: Vec::new(),
            })
            .collect();
        assert_eq!(block.transactions, expected_transactions);
        Ok(())
    }

    fn nullifier_request(start: u32, end: u32) -> Request<chain::CompactNullifiersInRangeRequest> {
        Request::new(chain::CompactNullifiersInRangeRequest {
            start_height: start,
            end_height: end,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: vec![chain::CompactPool::Orchard as i32],
        })
    }

    #[tokio::test]
    async fn native_compact_scans_cross_settlement_in_byte_capped_reads()
    -> Result<(), Box<dyn Error>> {
        let scan = NativeCompactScan::new(true).await?;
        assert_eq!(
            scan.pair.chain_epoch().settled_tip_height,
            BlockHeight::new(3)
        );
        for (start, end) in [(1, 4), (4, 1)] {
            scan.assert_compact_range(start, end).await?;
            scan.assert_nullifier_range(start, end).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_nullifier_capability_covers_structured_only_readers()
    -> Result<(), Box<dyn Error>> {
        use zinder_proto::capabilities::CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1;
        let scan = NativeCompactScan::new(false).await?;
        let server = ChainIndexService::server_info(
            &scan.adapter,
            Request::new(chain::ServerInfoRequest {}),
        )
        .await?
        .into_inner()
        .info
        .and_then(|wallet| wallet.common)
        .ok_or("missing server descriptor")?;
        assert!(
            server
                .capabilities
                .iter()
                .any(|capability| capability == CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1)
        );
        scan.assert_nullifier_range(1, 4).await?;
        scan.assert_nullifier_range(4, 1).await
    }

    #[test]
    fn revoked_native_nullifier_stream_ends_after_partial_delivery() -> Result<(), Box<dyn Error>> {
        use tonic_types::StatusExt as _;
        one_blocking_thread_runtime()?.block_on(async {
            let scan = NativeCompactScan::new(true).await?;
            let mut stream = ChainIndexService::compact_nullifiers_in_range(
                &scan.adapter,
                nullifier_request(4, 1),
            )
            .await?
            .into_inner();
            let held_pool = HeldBlockingPool::hold().await?;
            assert!(matches!(
                stream.next().await.ok_or("missing chain view")??.body,
                Some(chain::compact_nullifiers_in_range_chunk::Body::Header(_))
            ));
            let Some(chain::compact_nullifiers_in_range_chunk::Body::Block(first)) =
                stream.next().await.ok_or("missing first block")??.body
            else {
                return Err("expected first nullifier block".into());
            };
            assert_eq!(first.height, 4);
            assert_slot_taken(&scan.adapter).await?;
            assert!(scan.pair.revoke_reads());
            held_pool.release().await?;
            let error = stream
                .next()
                .await
                .ok_or("missing terminal status")?
                .err()
                .ok_or("revoked stream continued")?;
            let details = error.get_error_details();
            assert_eq!(
                details.error_info().map(|error| error.reason.as_str()),
                Some(zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable.as_str_name())
            );
            assert!(stream.next().await.is_none());
            Ok(())
        })
    }

    /// A serving pair over `chain` through `through`, settled at `settled`.
    fn settled_pair(
        chain: &ChainFixture,
        through: u32,
        settled: u32,
    ) -> Result<(WalletServingStoreFixture, Arc<WalletServingReadPair>), Box<dyn Error>> {
        let baseline = CanonicalBaseline::new(chain)
            .through(BlockHeight::new(through))
            .with_settled_tip(BlockHeight::new(settled));
        let mut store =
            CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?
                .into_serving_store_fixture()?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((store, pair))
    }

    /// Waits until a stream has read ahead as far as its channel allows, so
    /// its next read happens only after the client takes a block.
    async fn wait_for_full_channel<Block>(
        stream: &crate::CompactBlockStream<Block>,
    ) -> Result<(), Box<dyn Error>> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while stream.blocks.len() < crate::COMPACT_BLOCK_STREAM_CHANNEL_CAPACITY {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| "the stream never filled its channel")?;
        Ok(())
    }

    /// Takes blocks until the stream ends, returning their identities and
    /// the error that ended it, if any.
    async fn drain_stream<Block: crate::compact_range_stream::RangeBlock>(
        stream: &mut crate::CompactBlockStream<Block>,
    ) -> (Vec<zinder_core::BlockId>, Option<QueryError>) {
        let mut delivered = Vec::new();
        while let Some(block) = stream.blocks.recv().await {
            match block {
                Ok(block) => delivered.push(block.block_id()),
                Err(error) => return (delivered, Some(error)),
            }
        }
        (delivered, None)
    }

    fn chain_identities(
        chain: &ChainFixture,
        heights: std::ops::RangeInclusive<u32>,
    ) -> Vec<zinder_core::BlockId> {
        chain
            .blocks()
            .iter()
            .filter(|block| heights.contains(&block.height.value()))
            .map(|block| zinder_core::BlockId::new(block.height, block.hash))
            .collect()
    }

    /// A wide range that meets a replaced or shortened tail ends with its
    /// header epoch unavailable.
    ///
    /// Every block it sent first matches the header epoch: the settled prefix
    /// read from the newer epoch, and the tail blocks that still carry the
    /// hashes the header epoch served.
    #[tokio::test]
    async fn a_changed_tail_ends_a_wide_range_after_the_blocks_that_still_match()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(40);
        let forked = chain.fork_at(BlockHeight::new(35))?.extend_blocks(6);
        for (replacement_chain, replacement_tip, last_delivered) in
            [(&forked, 40, 34), (&chain, 37, 30)]
        {
            let (_opening_store, opening) = settled_pair(&chain, 40, 30)?;
            let (_replacement_store, replacement) =
                settled_pair(replacement_chain, replacement_tip, 30)?;
            let slot = WalletServingPairSlot::new(opening);
            let query = WalletServingQuery::from_serving_pair_slot(slot.clone())
                .with_compact_block_stream_sub_read_bytes(1);
            let mut stream = query
                .ordered_compact_block_stream(
                    BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(40)),
                    zinder_store::HeightOrder::Ascending,
                    None,
                )
                .await?;
            let header = stream.chain_epoch;
            wait_for_full_channel(&stream).await?;
            slot.publish_for_test(replacement);

            let (delivered, failure) = drain_stream(&mut stream).await;
            assert_eq!(delivered, chain_identities(&chain, 1..=last_delivered));
            assert_tail_changed(failure.as_ref(), header)?;
        }
        Ok(())
    }

    /// Asserts that a range ended with its header epoch's settled tip
    /// reported as the cutoff.
    fn assert_tail_changed(
        failure: Option<&QueryError>,
        header: zinder_core::ChainEpoch,
    ) -> Result<(), Box<dyn Error>> {
        match failure {
            Some(QueryError::CompactRangeEpochUnavailable {
                chain_epoch_id,
                settled_tip,
            }) if *chain_epoch_id == header.id
                && *settled_tip
                    == zinder_core::BlockId::new(
                        header.settled_tip_height,
                        header.settled_tip_hash,
                    ) =>
            {
                Ok(())
            }
            other => Err(format!("unexpected end {other:?}").into()),
        }
    }

    /// A range of heights 1 through 40 read across one publication, and what
    /// it sent before it ended.
    struct RangeAcrossPublication {
        query: WalletServingQuery<()>,
        header: zinder_core::ChainEpoch,
        sent: Vec<zinder_core::BlockId>,
        failure: Option<QueryError>,
    }

    /// Streams heights 1 through 40 from `opening` in pages of at most
    /// `page_bytes`, publishes `replacement` once the stream has read as far
    /// ahead as its channel allows, and drains the stream.
    async fn stream_across_publication(
        opening: Arc<WalletServingReadPair>,
        replacement: Arc<WalletServingReadPair>,
        page_bytes: usize,
    ) -> Result<RangeAcrossPublication, Box<dyn Error>> {
        let slot = WalletServingPairSlot::new(opening);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone())
            .with_compact_block_stream_sub_read_bytes(page_bytes);
        let mut stream = query
            .ordered_compact_block_stream(
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(40)),
                zinder_store::HeightOrder::Ascending,
                None,
            )
            .await?;
        let header = stream.chain_epoch;
        wait_for_full_channel(&stream).await?;
        slot.publish_for_test(replacement);
        let (sent, failure) = drain_stream(&mut stream).await;
        Ok(RangeAcrossPublication {
            query,
            header,
            sent,
            failure,
        })
    }

    impl RangeAcrossPublication {
        /// Resumes as the range contract says: keeps the sent blocks at or
        /// below the header's settled tip and reads every other requested
        /// height from the current epoch.
        async fn resume(self) -> Result<Vec<zinder_core::BlockId>, Box<dyn Error>> {
            let cutoff = self.header.settled_tip_height;
            let mut kept: Vec<_> = self
                .sent
                .into_iter()
                .filter(|block| block.height <= cutoff)
                .collect();
            let first_unkept = kept.last().map_or(1, |block| block.height.value() + 1);
            let mut rest = self
                .query
                .ordered_compact_block_stream(
                    BlockHeightRange::inclusive(
                        BlockHeight::new(first_unkept),
                        BlockHeight::new(40),
                    ),
                    zinder_store::HeightOrder::Ascending,
                    None,
                )
                .await?;
            let (read_again, failure) = drain_stream(&mut rest).await;
            if let Some(failure) = failure {
                return Err(format!("the resumed range ended with {failure:?}").into());
            }
            kept.extend(read_again);
            Ok(kept)
        }
    }

    /// A reorg that replaces tail blocks a range already sent ends the range
    /// at the next changed block, reporting the header's settled tip.
    ///
    /// Keeping the sent blocks at or below that height and reading the rest
    /// from the current epoch yields the replacement branch alone, although
    /// the range had sent blocks of the replaced one.
    #[tokio::test]
    async fn rewinding_to_the_settled_tip_discards_replaced_blocks_already_sent()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(40);
        let forked = chain.fork_at(BlockHeight::new(14))?.extend_blocks(27);
        let (_opening_store, opening) = settled_pair(&chain, 40, 10)?;
        let (_replacement_store, replacement) = settled_pair(&forked, 40, 10)?;

        let range = stream_across_publication(opening, replacement, 1).await?;
        let last_sent = u32::try_from(range.sent.len())?;
        assert!(
            last_sent >= 16,
            "the reorg must replace blocks the range already sent"
        );
        assert_eq!(range.sent, chain_identities(&chain, 1..=last_sent));
        assert_ne!(
            chain_identities(&chain, 14..=16),
            chain_identities(&forked, 14..=16),
            "the fork replaces heights the range already sent"
        );
        assert_tail_changed(range.failure.as_ref(), range.header)?;
        assert_eq!(range.resume().await?, chain_identities(&forked, 1..=40));
        Ok(())
    }

    /// Returns a page budget whose first page of `heights` holds between 4
    /// and 14 blocks on `pair`.
    async fn multi_block_page_bytes(
        pair: &WalletServingReadPair,
        heights: BlockHeightRange,
    ) -> Result<usize, Box<dyn Error>> {
        for page_bytes in [128, 256, 512, 1_024, 2_048, 4_096, 8_192, 16_384] {
            let page = pair
                .canonical()
                .compact_blocks_in_range_up_to(
                    heights,
                    zinder_store::HeightOrder::Ascending,
                    page_bytes,
                )
                .await?;
            if (4..=14).contains(&page.len()) {
                return Ok(page_bytes);
            }
        }
        Err("no page budget holds between 4 and 14 fixture blocks".into())
    }

    /// A page with a changed block anywhere in it is refused whole.
    ///
    /// The pages hold several blocks, the first tail page starts at height
    /// 31, and the replacement forks at height 33, so heights 31 and 32
    /// still match but are not sent: the range ends after the settled
    /// prefix it read from the newer epoch.
    #[tokio::test]
    async fn a_changed_block_inside_a_multi_block_page_refuses_the_page()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(40);
        let forked = chain.fork_at(BlockHeight::new(33))?.extend_blocks(8);
        let (_opening_store, opening) = settled_pair(&chain, 40, 30)?;
        let (_replacement_store, replacement) = settled_pair(&forked, 40, 30)?;
        let page_bytes = multi_block_page_bytes(
            &opening,
            BlockHeightRange::inclusive(BlockHeight::new(31), BlockHeight::new(40)),
        )
        .await?;

        let range = stream_across_publication(opening, replacement, page_bytes).await?;
        assert_eq!(range.sent, chain_identities(&chain, 1..=30));
        assert_eq!(
            chain_identities(&chain, 31..=32),
            chain_identities(&forked, 31..=32),
            "the refused page starts with blocks that still match"
        );
        assert_tail_changed(range.failure.as_ref(), range.header)?;
        assert_eq!(range.resume().await?, chain_identities(&forked, 1..=40));
        Ok(())
    }

    /// Settlement that advances during a range does not move its cutoff.
    ///
    /// Heights above the header's settled tip are still checked against the
    /// header epoch, so a reorg the newer epoch already settled ends the
    /// range at the header's settled tip.
    #[tokio::test]
    async fn settlement_advancing_mid_stream_keeps_the_header_cutoff() -> Result<(), Box<dyn Error>>
    {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(40);
        let (_opening_store, opening) = settled_pair(&chain, 40, 10)?;
        let (_settled_store, settled) = settled_pair(&chain, 40, 30)?;
        let range = stream_across_publication(opening, settled, 1).await?;
        assert!(
            range.failure.is_none(),
            "unexpected end {:?}",
            range.failure
        );
        assert_eq!(range.sent, chain_identities(&chain, 1..=40));

        let forked = chain.fork_at(BlockHeight::new(25))?.extend_blocks(16);
        let (_opening_store, opening) = settled_pair(&chain, 40, 10)?;
        let (_reorged_store, reorged) = settled_pair(&forked, 40, 30)?;
        let range = stream_across_publication(opening, reorged, 1).await?;
        assert_eq!(range.header.settled_tip_height, BlockHeight::new(10));
        assert_tail_changed(range.failure.as_ref(), range.header)?;
        assert!(range.sent.len() < 25);
        assert_eq!(range.resume().await?, chain_identities(&forked, 1..=40));
        Ok(())
    }

    /// A compact-block range reads past the revocation of the pair it opened
    /// on, because it holds no pair between reads, and the blocks it reads
    /// from the newer pair still match its header epoch.
    #[tokio::test]
    async fn a_range_outlives_the_revocation_of_its_opening_pair() -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(41);
        let (_opening_store, opening) = settled_pair(&chain, 40, 30)?;
        let (_extended_store, extended) = settled_pair(&chain, 41, 30)?;
        let slot = WalletServingPairSlot::new(Arc::clone(&opening));
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone())
            .with_compact_block_stream_sub_read_bytes(1);
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(40));
        let mut blocks = query
            .ordered_compact_block_stream(range, zinder_store::HeightOrder::Ascending, None)
            .await?;
        wait_for_full_channel(&blocks).await?;
        slot.publish_for_test(extended);
        assert!(opening.revoke_reads());
        assert_eq!(
            Arc::strong_count(&opening),
            1,
            "a waiting range held the pair it opened on"
        );

        let (ascending, failure) = drain_stream(&mut blocks).await;
        assert!(failure.is_none(), "unexpected end {failure:?}");
        assert_eq!(ascending, chain_identities(&chain, 1..=40));
        Ok(())
    }

    /// A nullifier scan pinned to an epoch reads every page from that
    /// epoch's pair, so it finishes on the epoch's branch after a reorg
    /// replaces blocks above the settled tip.
    #[tokio::test]
    async fn a_pinned_nullifier_scan_finishes_at_its_epoch_after_a_reorg()
    -> Result<(), Box<dyn Error>> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(40);
        let forked = chain.fork_at(BlockHeight::new(14))?.extend_blocks(27);
        let (_opening_store, opening) = settled_pair(&chain, 40, 10)?;
        let (_replacement_store, replacement) = settled_pair(&forked, 40, 10)?;
        let pinned = opening.chain_epoch();
        let slot = WalletServingPairSlot::new(opening);
        let query = WalletServingQuery::from_serving_pair_slot(slot.clone())
            .with_compact_block_stream_sub_read_bytes(1);
        let mut nullifiers = query
            .compact_nullifier_stream(
                BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(40)),
                zinder_store::HeightOrder::Ascending,
                Vec::new(),
                Some(pinned.id),
            )
            .await?;
        wait_for_full_channel(&nullifiers).await?;
        slot.publish_for_test(replacement);

        let (scanned, failure) = drain_stream(&mut nullifiers).await;
        assert!(failure.is_none(), "unexpected end {failure:?}");
        assert_eq!(nullifiers.chain_epoch, pinned);
        assert_eq!(scanned, chain_identities(&chain, 1..=40));
        assert_ne!(
            chain_identities(&chain, 14..=40),
            chain_identities(&forked, 14..=40)
        );
        Ok(())
    }

    /// Compact-block ranges are not bounded by the protocol's bounded width,
    /// and nullifier ranges still are.
    #[tokio::test]
    async fn only_nullifier_ranges_keep_the_bounded_width() -> Result<(), Box<dyn Error>> {
        let (query, _store) = query_over(3)?;
        let wide = BlockHeightRange::inclusive(
            BlockHeight::new(1),
            BlockHeight::new(crate::DEFAULT_MAX_COMPACT_BLOCK_RANGE.get() + 1),
        );

        let blocks = query
            .ordered_compact_block_stream(wide, zinder_store::HeightOrder::Ascending, None)
            .await;
        assert!(
            matches!(blocks, Err(QueryError::ArtifactUnavailable { .. })),
            "a wide range past the visible tip must name the missing height"
        );
        let nullifiers = query
            .compact_nullifier_stream(wide, zinder_store::HeightOrder::Ascending, Vec::new(), None)
            .await;
        assert!(matches!(
            nullifiers,
            Err(QueryError::BlockRangeTooLarge { .. })
        ));
        Ok(())
    }

    /// The visible tip answers from the admitted pair even while every
    /// blocking thread is busy, and keeps its pin check.
    #[test]
    fn the_visible_tip_answers_without_the_blocking_pool() -> Result<(), Box<dyn Error>> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(read_the_tip_while_the_blocking_pool_is_held())
    }

    async fn read_the_tip_while_the_blocking_pool_is_held() -> Result<(), Box<dyn Error>> {
        let (query, _store) = query_over(3)?;
        let (pool_held, pool_held_receiver) = tokio::sync::oneshot::channel();
        let (release_pool, pool_released) = tokio::sync::oneshot::channel::<()>();
        let held_pool = tokio::task::spawn_blocking(move || {
            let _ = pool_held.send(());
            let _ = pool_released.blocking_recv();
        });
        pool_held_receiver.await?;

        let tip = tokio::time::timeout(Duration::from_secs(1), query.visible_tip_block(None))
            .await
            .map_err(|_| "the visible tip waited for the blocking pool")??;
        assert_eq!(tip.height, BlockHeight::new(3));
        assert_eq!(
            query.visible_tip_block(Some(tip.chain_epoch.id)).await?,
            tip
        );
        let unserved = ChainEpochId::new(u64::MAX);
        assert!(matches!(
            query.visible_tip_block(Some(unserved)).await,
            Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == unserved
        ));

        release_pool
            .send(())
            .map_err(|()| "the held blocking thread stopped waiting")?;
        held_pool.await?;
        Ok(())
    }

    /// Warm settled and tip `tree_state_at` hits answer without entering the
    /// blocking pool, both unpinned and pinned to the current epoch.
    #[test]
    fn settled_tree_state_at_warm_hit_answers_without_the_blocking_pool()
    -> Result<(), Box<dyn Error>> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(read_warm_tree_state_while_the_blocking_pool_is_held())
    }

    async fn read_warm_tree_state_while_the_blocking_pool_is_held() -> Result<(), Box<dyn Error>> {
        let (query, _store) = query_over(5)?;
        let current_epoch = query.visible_tip_block(None).await?.chain_epoch;
        let settled_height = current_epoch.settled_tip_height;
        let tip_height = current_epoch.visible_tip_height;

        // Cold reads populate the settled LRU cache and tip tree-state cache.
        let expected_settled = query.tree_state_at(settled_height, None).await?;
        let expected_tip = query.tree_state_at(tip_height, None).await?;

        // Hold the sole blocking thread so any storage hop would time out.
        let (pool_held, pool_held_receiver) = tokio::sync::oneshot::channel();
        let (release_pool, pool_released) = tokio::sync::oneshot::channel::<()>();
        let held_pool = tokio::task::spawn_blocking(move || {
            let _ = pool_held.send(());
            let _ = pool_released.blocking_recv();
        });
        pool_held_receiver.await?;

        let warm_settled = tokio::time::timeout(
            Duration::from_secs(1),
            query.tree_state_at(settled_height, None),
        )
        .await
        .map_err(|_| "warm unpinned settled tree_state_at waited for the blocking pool")??;
        assert_eq!(warm_settled, expected_settled);

        let warm_settled_pinned = tokio::time::timeout(
            Duration::from_secs(1),
            query.tree_state_at(settled_height, Some(current_epoch.id)),
        )
        .await
        .map_err(|_| "warm pinned settled tree_state_at waited for the blocking pool")??;
        assert_eq!(warm_settled_pinned, expected_settled);

        let warm_tip = tokio::time::timeout(
            Duration::from_secs(1),
            query.tree_state_at(tip_height, None),
        )
        .await
        .map_err(|_| "warm unpinned tip tree_state_at waited for the blocking pool")??;
        assert_eq!(warm_tip, expected_tip);

        let warm_tip_pinned = tokio::time::timeout(
            Duration::from_secs(1),
            query.tree_state_at(tip_height, Some(current_epoch.id)),
        )
        .await
        .map_err(|_| "warm pinned tip tree_state_at waited for the blocking pool")??;
        assert_eq!(warm_tip_pinned, expected_tip);

        release_pool
            .send(())
            .map_err(|()| "the held blocking thread stopped waiting")?;
        held_pool.await?;
        Ok(())
    }
}

#[cfg(test)]
mod broadcast_byte_budget_tests {
    use std::{error::Error, sync::Arc, time::Duration};

    use zinder_core::{
        BroadcastDuplicate, MAX_RAW_TRANSACTION_BYTES, Network, RawTransactionBytes,
        TransactionBroadcastOutcome, TransactionId,
    };
    use zinder_testkit::{
        ChainFixture, MockTransactionBroadcaster, WalletServingStoreFixture,
        sample_regtest_upgrade_activations,
    };

    use crate::{
        OrderedBroadcaster, QueryError, RocksDbCanonicalReader, RocksDbWalletReader,
        WalletQueryApi, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
        broadcast_byte_budget::BroadcastByteBudget,
    };

    /// A broadcast that does not fit the bytes other broadcasts hold is
    /// refused before it reaches the node, and a finished broadcast returns
    /// its bytes to the budget.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_spent_broadcast_budget_refuses_until_bytes_return() -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?));
        let broadcaster = MockTransactionBroadcaster::accepted(TransactionId::from_bytes([7; 32]))
            .with_node_activations(activations);
        let node = OrderedBroadcaster::new(broadcaster.clone(), []);
        node.verify(&slot).await?;
        let mut query =
            WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(node));
        query.broadcast_bytes = BroadcastByteBudget::new(MAX_RAW_TRANSACTION_BYTES);
        let largest = || RawTransactionBytes::new(vec![0; MAX_RAW_TRANSACTION_BYTES]);

        let in_flight = query.broadcast_bytes.try_reserve(1)?;
        assert!(matches!(
            query.broadcast_transaction(largest()).await,
            Err(QueryError::BroadcastBudgetExhausted { budget_bytes })
                if budget_bytes == MAX_RAW_TRANSACTION_BYTES
        ));
        assert_eq!(broadcaster.call_count(), 0);

        drop(in_flight);
        query.broadcast_transaction(largest()).await?;
        query.broadcast_transaction(largest()).await?;
        assert_eq!(broadcaster.call_count(), 2);
        Ok(())
    }

    /// A broadcast cancelled while its transaction waits to be hashed on the
    /// blocking pool keeps its bytes reserved until that hashing ends.
    #[test]
    fn a_cancelled_broadcast_keeps_its_bytes_until_detached_hashing_ends()
    -> Result<(), Box<dyn Error>> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(cancel_a_broadcast_while_its_hashing_waits())
    }

    async fn cancel_a_broadcast_while_its_hashing_waits() -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?));
        // An unreachable endpoint followed by a duplicate answer makes the
        // broadcast hash the transaction to report it accepted.
        let node = OrderedBroadcaster::new(
            MockTransactionBroadcaster::node_unavailable("sendrawtransaction timed out")
                .with_node_activations(activations.clone()),
            [
                MockTransactionBroadcaster::returning(TransactionBroadcastOutcome::Duplicate(
                    BroadcastDuplicate {
                        error_code: Some(-27),
                        message: "transaction already exists in mempool".to_owned(),
                    },
                ))
                .with_node_activations(activations),
            ],
        );
        node.verify(&slot).await?;
        let mut query =
            WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(node));
        query.broadcast_bytes = BroadcastByteBudget::new(MAX_RAW_TRANSACTION_BYTES);

        // Hold the only blocking thread so the hashing task stays queued.
        let (pool_held, pool_held_receiver) = tokio::sync::oneshot::channel();
        let (release_pool, pool_released) = tokio::sync::oneshot::channel::<()>();
        let held_pool = tokio::task::spawn_blocking(move || {
            let _ = pool_held.send(());
            let _ = pool_released.blocking_recv();
        });
        pool_held_receiver.await?;

        let cancelled = tokio::time::timeout(
            Duration::from_millis(100),
            query.broadcast_transaction(RawTransactionBytes::new(vec![
                0;
                MAX_RAW_TRANSACTION_BYTES
            ])),
        )
        .await;
        assert!(cancelled.is_err(), "the broadcast finished without hashing");
        assert!(
            query.broadcast_bytes.try_reserve(1).is_err(),
            "the queued hashing task holds the transaction outside the budget"
        );

        release_pool
            .send(())
            .map_err(|()| "the held blocking thread stopped waiting")?;
        held_pool.await?;
        let started = std::time::Instant::now();
        while query.broadcast_bytes.try_reserve(1).is_err() {
            if started.elapsed() > Duration::from_secs(5) {
                return Err("the hashing task never returned its bytes".into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod pin_policy_routing_tests {
    use std::{
        error::Error,
        num::NonZeroU32,
        sync::{Arc, atomic::AtomicBool},
    };

    use async_trait::async_trait;
    use zinder_core::{
        BlockBlobArtifact, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
        ChainEpoch, CompactBlock, Network, SubtreeRootArtifact, SubtreeRootRange, TransactionId,
    };
    use zinder_store::{
        ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
        EncodedCompactBlockOutput, EncodedCompactBlockRangeRequest, EventStreamStartPosition,
        HeightOrder, RawBlobRetention, ShieldedProjectionSelection, StreamCursorTokenV1,
    };
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use crate::{
        CanonicalReader, IndexedTransaction, RocksDbCanonicalReader, RocksDbWalletReader,
        StorageReadError, WalletQueryApi, WalletServingPairSlot, WalletServingQuery,
        WalletServingReadPair, observed_canonical_reader::ObservedCanonicalReader,
    };

    #[tokio::test(flavor = "multi_thread")]
    async fn unpinned_range_reads_route_to_current_snapshot_while_pinned_stay_pinned()
    -> Result<(), Box<dyn Error>> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
        let (canonical, wallet) = store.take_readers()?;
        let observed = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::clone(&observed) as Arc<dyn crate::CanonicalReader>,
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let epoch_id = pair.canonical_fence().chain_epoch_id();
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        let encoded_req = EncodedCompactBlockRangeRequest {
            range,
            order: HeightOrder::Ascending,
            selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            include_transparent: false,
            include_pq_transparent: false,
            output: EncodedCompactBlockOutput::Blocks,
            max_bytes: usize::MAX,
            enforce_wire_fee_limit: false,
        };

        // Unpinned reads must route to *_current (CurrentSnapshot).
        let _ = query
            .compact_blocks_in_range_up_to(range, HeightOrder::Ascending, usize::MAX, None)
            .await?;
        let _ = query
            .current_compact_blocks_in_range_up_to(range, HeightOrder::Ascending, usize::MAX)
            .await?;
        let _ = query
            .encoded_compact_block_range_up_to(encoded_req, None, None)
            .await?;
        let mut unpinned_stream = query
            .ordered_compact_block_stream(range, HeightOrder::Ascending, None)
            .await?;
        while let Some(block) = unpinned_stream.blocks.recv().await {
            let _ = block?;
        }
        assert_eq!(observed.range_read_counts(), (4, 0));

        // Explicitly pinned reads must stay on the pinned path (PinnedEpoch).
        let _ = query
            .compact_blocks_in_range_up_to(
                range,
                HeightOrder::Ascending,
                usize::MAX,
                Some(epoch_id),
            )
            .await?;
        let _ = query
            .encoded_compact_block_range_up_to(encoded_req, Some(epoch_id), None)
            .await?;
        let mut pinned_stream = query
            .ordered_compact_block_stream(range, HeightOrder::Ascending, Some(epoch_id))
            .await?;
        while let Some(block) = pinned_stream.blocks.recv().await {
            let _ = block?;
        }
        assert_eq!(observed.range_read_counts(), (4, 3));
        Ok(())
    }

    struct FakePostgresCanonicalReader(Arc<RocksDbCanonicalReader>);

    #[async_trait]
    impl CanonicalReader for FakePostgresCanonicalReader {
        fn network(&self) -> Network {
            self.0.network()
        }

        fn network_upgrade_schedule(&self) -> Option<&zinder_store::CanonicalActivationSchedule> {
            self.0.network_upgrade_schedule()
        }

        fn is_postgres(&self) -> bool {
            true
        }

        fn raw_blob_retention(&self) -> RawBlobRetention {
            self.0.raw_blob_retention()
        }

        fn event_fence(&self) -> zinder_store::CanonicalEventFence {
            self.0.event_fence()
        }

        fn chain_epoch(&self) -> ChainEpoch {
            self.0.chain_epoch()
        }

        fn history_bounds(&self) -> zinder_core::CanonicalHistoryBounds {
            self.0.history_bounds()
        }

        fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId> {
            self.0.sealed_tip_at_or_below(height)
        }

        fn oldest_retained_event_sequence(&self) -> u64 {
            self.0.oldest_retained_event_sequence()
        }

        async fn block_header_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
            self.0.block_header_at(height).await
        }

        async fn block_hash_lookup(
            &self,
            block_hash: BlockHash,
        ) -> Result<zinder_store::BlockHashLookup, StorageReadError> {
            self.0.block_hash_lookup(block_hash).await
        }

        async fn block_header_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
            self.0.block_header_by_hash(block_hash).await
        }

        async fn compact_block_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<CompactBlock>, StorageReadError> {
            self.0.compact_block_by_hash(block_hash).await
        }

        async fn compact_block_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<CompactBlock>, StorageReadError> {
            self.0.compact_block_at(height).await
        }

        async fn compact_blocks_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<CompactBlock>, StorageReadError> {
            self.0.compact_blocks_in_range(range).await
        }

        async fn compact_blocks_in_range_up_to(
            &self,
            range: BlockHeightRange,
            order: HeightOrder,
            max_bytes: usize,
        ) -> Result<Vec<CompactBlock>, StorageReadError> {
            self.0
                .compact_blocks_in_range_up_to(range, order, max_bytes)
                .await
        }

        async fn block_blob_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
            self.0.block_blob_at(height).await
        }

        async fn block_blobs_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
            self.0.block_blobs_in_range(range).await
        }

        async fn mined_transaction(
            &self,
            transaction_id: TransactionId,
        ) -> Result<Option<IndexedTransaction>, StorageReadError> {
            self.0.mined_transaction(transaction_id).await
        }

        async fn tree_state_checkpoint_at_or_before(
            &self,
            height: BlockHeight,
        ) -> Result<Option<zinder_store::ServedTreeState>, StorageReadError> {
            self.0.tree_state_checkpoint_at_or_before(height).await
        }

        async fn tree_state_lookup(
            &self,
            height: BlockHeight,
            cancel: Option<Arc<AtomicBool>>,
        ) -> Result<Option<zinder_store::TreeStateLookup>, StorageReadError> {
            self.0.tree_state_lookup(height, cancel).await
        }

        async fn replay_tree_state(
            &self,
            replay: zinder_store::TreeStateReplay,
            cancel: Option<Arc<AtomicBool>>,
        ) -> Result<Option<zinder_store::TreeStateReplayOutcome>, StorageReadError> {
            self.0.replay_tree_state(replay, cancel).await
        }

        async fn subtree_roots(
            &self,
            range: SubtreeRootRange,
        ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
            self.0.subtree_roots(range).await
        }

        async fn wallet_chain_event_history(
            &self,
            from_cursor: Option<StreamCursorTokenV1>,
            family: ChainEventStreamFamily,
            max_events: NonZeroU32,
        ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
            self.0
                .wallet_chain_event_history(from_cursor, family, max_events)
                .await
        }

        async fn resolve_wallet_chain_event_stream_start(
            &self,
            start: EventStreamStartPosition,
            requested_family: ChainEventStreamFamily,
        ) -> Result<ChainEventStreamResume, StorageReadError> {
            self.0
                .resolve_wallet_chain_event_stream_start(start, requested_family)
                .await
        }

        async fn wallet_chain_event_resume_point(
            &self,
            family: ChainEventStreamFamily,
        ) -> Result<ChainEventsResumePoint, StorageReadError> {
            self.0.wallet_chain_event_resume_point(family).await
        }
    }

    #[test]
    fn wallet_serving_query_reports_is_postgres_from_canonical_reader() -> Result<(), Box<dyn Error>>
    {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
        let mut fixture =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = fixture.take_readers()?;
        let rocks_reader: Arc<RocksDbCanonicalReader> =
            Arc::new(RocksDbCanonicalReader::new(canonical)?);
        let rocks_pair = Arc::new(WalletServingReadPair::new(
            Arc::clone(&rocks_reader) as Arc<dyn CanonicalReader>,
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let rocks_query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(rocks_pair));
        assert!(!rocks_query.is_postgres());

        let fake_pg: Arc<dyn CanonicalReader> = Arc::new(FakePostgresCanonicalReader(rocks_reader));
        assert!(fake_pg.is_postgres());

        let pg_pair = Arc::new(WalletServingReadPair::canonical_only(fake_pg)?);
        let pg_query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pg_pair));
        assert!(pg_query.is_postgres());
        Ok(())
    }
}
