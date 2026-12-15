//! Protobuf encoders and decoders for store-owned chain-event values.

use prost::Message;
use thiserror::Error;
use zinder_core::wire::{
    decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex, decode_zinder_native_chain_name,
    encode_internal_transaction_id, encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex,
    encode_zinder_native_chain_name,
};
use zinder_core::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata,
    ChainValuePoolsAtTip, CompactBlock, CompactChainMetadata, CompactShieldedAction,
    CompactTransaction, CompactTransactionData, MempoolEntry, MempoolEvictionReason, TransactionId,
    TransparentOutPoint, TransparentSpendEntry, UnixTimestampMillis,
};
use zinder_proto::v1::chain;

use crate::{
    ChainEpochCommitted, ChainEvent, ChainEventEnvelope, ChainEventStreamFamily,
    ChainRangeReverted, EventStreamStartPosition, MempoolEvent, MempoolEventEnvelope,
    StreamCursorTokenV1,
};

/// Error returned when a store chain event cannot be represented on the v1 wallet proto.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChainEventEncodeError {
    /// Store returned a chain-event variant unsupported by the wallet protocol.
    #[error("unsupported chain event: {event}")]
    UnsupportedChainEvent {
        /// Unsupported event description.
        event: &'static str,
    },
    /// A mempool eviction reason has no representation in the wallet protocol.
    #[error("unsupported mempool eviction reason")]
    UnsupportedMempoolEvictionReason,
}

/// Encodes a store chain-event envelope into the wallet protocol message.
#[allow(
    unreachable_patterns,
    reason = "This encoder fails closed when it receives a chain-event variant the current wire contract cannot represent."
)]
pub fn chain_event_envelope_message(
    event_envelope: &ChainEventEnvelope,
) -> Result<chain::ChainEventEnvelope, ChainEventEncodeError> {
    let event = match &event_envelope.event {
        ChainEvent::ChainCommitted { committed } => {
            chain::chain_event_envelope::Event::ChainCommitted(chain::ChainCommitted {
                committed: Some(chain_epoch_committed_message(*committed)),
            })
        }
        ChainEvent::ChainReorged {
            reverted,
            committed,
        } => chain::chain_event_envelope::Event::ChainReorged(chain::ChainReorged {
            reverted: Some(chain_range_reverted_message(*reverted)),
            committed: Some(chain_epoch_committed_message(*committed)),
        }),
        ChainEvent::CursorAdvanced => {
            chain::chain_event_envelope::Event::CursorAdvanced(chain::CursorAdvanced {})
        }
        _ => {
            return Err(ChainEventEncodeError::UnsupportedChainEvent {
                event: "unknown chain event variant",
            });
        }
    };

    Ok(chain::ChainEventEnvelope {
        cursor: event_envelope.cursor.as_bytes().into(),
        event_sequence: event_envelope.event_sequence,
        chain_view: Some(chain_view_message(event_envelope.chain_epoch)),
        event: Some(event),
    })
}

fn chain_epoch_committed_message(committed: ChainEpochCommitted) -> chain::ChainEpochCommitted {
    chain::ChainEpochCommitted {
        chain_epoch: Some(chain_epoch_message(committed.chain_epoch)),
        start_height: committed.block_range.start.value(),
        end_height: committed.block_range.end.value(),
    }
}

fn chain_range_reverted_message(reverted: ChainRangeReverted) -> chain::ChainRangeReverted {
    chain::ChainRangeReverted {
        chain_epoch: Some(chain_epoch_message(reverted.chain_epoch)),
        start_height: reverted.block_range.start.value(),
        end_height: reverted.block_range.end.value(),
    }
}

/// Encodes a mempool entry into the wallet protocol message.
///
/// An opaque entry omits `compact_transaction_data` and carries no transparent
/// outputs or spends.
#[must_use]
pub fn mempool_entry_message(entry: &MempoolEntry) -> chain::MempoolEntry {
    zinder_proto::wire::mempool_entry_message(entry)
}

/// Encodes one structured compact block for the native wallet protocol.
#[must_use]
pub fn compact_block_message(block: &CompactBlock) -> chain::CompactBlock {
    chain::CompactBlock {
        height: block.height().value(),
        block_hash: encode_rpc_block_hash_hex(block.block_hash()),
        previous_block_hash: encode_rpc_block_hash_hex(block.previous_block_hash()),
        time: block.time(),
        transactions: block
            .transactions()
            .iter()
            .map(compact_transaction_message)
            .collect(),
        chain_metadata: Some(compact_chain_metadata_message(block.chain_metadata())),
    }
}

/// Encodes one compact block for canonical storage.
#[must_use]
pub fn encode_compact_block_artifact(block: &CompactBlock) -> Vec<u8> {
    compact_block_message(block).encode_to_vec()
}

/// Returns the exact encoded protobuf byte length of [`encode_compact_block_artifact`]
/// without allocating intermediate transaction or output vectors.
#[must_use]
pub(crate) fn encoded_compact_block_artifact_len(block: &CompactBlock) -> usize {
    const RPC_HEX_FIELD_LEN: usize = 66;
    const TXID_FIELD_LEN: usize = 34;

    let metadata = block.chain_metadata();
    let metadata_len = u32_field_len(metadata.sapling_commitment_tree_size)
        + u32_field_len(metadata.orchard_commitment_tree_size)
        + u32_field_len(metadata.ironwood_commitment_tree_size);

    let mut total = u32_field_len(block.height().value())
        + RPC_HEX_FIELD_LEN
        + RPC_HEX_FIELD_LEN
        + u32_field_len(block.time())
        + len_delimited_field_len(metadata_len);

    for tx in block.transactions() {
        let scan = &tx.data;
        let mut scan_len = scan
            .fee_zat
            .map_or(0, |fee| 1 + prost::encoding::encoded_len_varint(fee))
            + scan.sapling_spends.len() * 36
            + scan.sapling_outputs.len() * 124
            + scan.orchard_actions.len() * 159
            + scan.ironwood_actions.len() * 159;
        for inp in &scan.transparent_inputs {
            scan_len +=
                len_delimited_field_len(TXID_FIELD_LEN + u32_field_len(inp.previous_output_index));
        }
        for out in &scan.transparent_outputs {
            let script_len = if out.script_pub_key.is_empty() {
                0
            } else {
                len_delimited_field_len(out.script_pub_key.len())
            };
            scan_len += len_delimited_field_len(u64_field_len(out.value_zat) + script_len);
        }
        for inp in &scan.post_quantum_inputs {
            scan_len +=
                len_delimited_field_len(TXID_FIELD_LEN + u32_field_len(inp.previous_output_index));
        }
        for out in &scan.post_quantum_outputs {
            scan_len += len_delimited_field_len(
                u64_field_len(out.value_zat)
                    + u32_field_len(u32::from(out.format))
                    + u32_field_len(u32::from(out.scheme))
                    + TXID_FIELD_LEN,
            );
        }
        let tx_len = u64_field_len(tx.index) + TXID_FIELD_LEN + len_delimited_field_len(scan_len);
        total += len_delimited_field_len(tx_len);
    }

    total
}

fn len_delimited_field_len(payload_len: usize) -> usize {
    let payload_u64 = u64::try_from(payload_len).unwrap_or(u64::MAX);
    1 + prost::encoding::encoded_len_varint(payload_u64) + payload_len
}

fn u32_field_len(num: u32) -> usize {
    if num == 0 {
        0
    } else {
        1 + prost::encoding::encoded_len_varint(u64::from(num))
    }
}

fn u64_field_len(num: u64) -> usize {
    if num == 0 {
        0
    } else {
        1 + prost::encoding::encoded_len_varint(num)
    }
}

/// Decodes and validates one native compact block from canonical storage or the wire.
pub fn compact_block_from_message(
    message: chain::CompactBlock,
) -> Result<CompactBlock, MempoolDecodeError> {
    zinder_proto::wire::compact_block_from_message(message).map_err(|error| {
        MempoolDecodeError::MalformedMessage {
            field: error.field(),
        }
    })
}

/// Decodes one canonical-storage compact block value.
pub fn decode_compact_block_artifact(encoded: &[u8]) -> Result<CompactBlock, MempoolDecodeError> {
    let message =
        chain::CompactBlock::decode(encoded).map_err(|_| MempoolDecodeError::MalformedMessage {
            field: "compact_block",
        })?;
    compact_block_from_message(message)
}

fn compact_chain_metadata_message(metadata: CompactChainMetadata) -> chain::CompactChainMetadata {
    chain::CompactChainMetadata {
        sapling_commitment_tree_size: metadata.sapling_commitment_tree_size,
        orchard_commitment_tree_size: metadata.orchard_commitment_tree_size,
        ironwood_commitment_tree_size: metadata.ironwood_commitment_tree_size,
    }
}

fn compact_transaction_message(transaction: &CompactTransaction) -> chain::CompactTransaction {
    chain::CompactTransaction {
        index: transaction.index,
        transaction_id: encode_internal_transaction_id(transaction.transaction_id).to_vec(),
        data: Some(compact_transaction_data_message(&transaction.data)),
    }
}

/// Encodes shared structured wallet scan data.
#[must_use]
pub(crate) fn compact_transaction_data_message(
    scan_data: &CompactTransactionData,
) -> chain::CompactTransactionData {
    chain::CompactTransactionData {
        fee_zat: scan_data.fee_zat,
        sapling_spends: scan_data
            .sapling_spends
            .iter()
            .map(|spend| chain::CompactSaplingSpend {
                nullifier: spend.nullifier.to_vec(),
            })
            .collect(),
        sapling_outputs: scan_data
            .sapling_outputs
            .iter()
            .map(|output| chain::CompactSaplingOutput {
                commitment: output.commitment.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            })
            .collect(),
        orchard_actions: scan_data
            .orchard_actions
            .iter()
            .map(compact_shielded_action_message)
            .collect(),
        ironwood_actions: scan_data
            .ironwood_actions
            .iter()
            .map(compact_shielded_action_message)
            .collect(),
        transparent_inputs: scan_data
            .transparent_inputs
            .iter()
            .map(|input| chain::CompactTransparentInput {
                previous_transaction_id: encode_internal_transaction_id(
                    input.previous_transaction_id,
                )
                .to_vec(),
                previous_output_index: input.previous_output_index,
            })
            .collect(),
        transparent_outputs: scan_data
            .transparent_outputs
            .iter()
            .map(|output| chain::CompactTransparentOutput {
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key.clone(),
            })
            .collect(),
        post_quantum_inputs: scan_data
            .post_quantum_inputs
            .iter()
            .map(|input| chain::CompactTransparentInput {
                previous_transaction_id: encode_internal_transaction_id(
                    input.previous_transaction_id,
                )
                .to_vec(),
                previous_output_index: input.previous_output_index,
            })
            .collect(),
        post_quantum_outputs: scan_data
            .post_quantum_outputs
            .iter()
            .map(|output| chain::CompactPostQuantumOutput {
                value_zat: output.value_zat,
                format: u32::from(output.format),
                scheme: u32::from(output.scheme),
                commitment: output.commitment.to_vec(),
            })
            .collect(),
    }
}

fn compact_shielded_action_message(action: &CompactShieldedAction) -> chain::CompactShieldedAction {
    chain::CompactShieldedAction {
        nullifier: action.nullifier.to_vec(),
        commitment: action.commitment.to_vec(),
        ephemeral_key: action.ephemeral_key.to_vec(),
        ciphertext: action.ciphertext.to_vec(),
    }
}

/// Encodes a mempool-event envelope into the wallet protocol message.
#[allow(
    unreachable_patterns,
    reason = "This encoder fails closed when it receives a mempool-event variant the current wire contract cannot represent."
)]
pub fn mempool_event_envelope_message(
    event_envelope: &MempoolEventEnvelope,
) -> Result<chain::MempoolEventEnvelope, ChainEventEncodeError> {
    let event = match &event_envelope.event {
        MempoolEvent::Added { entry } => {
            chain::mempool_event_envelope::Event::Added(chain::MempoolAddedEvent {
                entry: Some(mempool_entry_message(entry)),
            })
        }
        MempoolEvent::Invalidated {
            transaction_id,
            reason,
        } => chain::mempool_event_envelope::Event::Invalidated(chain::MempoolInvalidatedEvent {
            transaction_id: encode_rpc_transaction_id_hex(*transaction_id),
            reason: mempool_eviction_reason_message(*reason)?.into(),
        }),
        MempoolEvent::Mined {
            transaction_id,
            mined_height,
            block_hash,
        } => chain::mempool_event_envelope::Event::Mined(chain::MempoolMinedEvent {
            transaction_id: encode_rpc_transaction_id_hex(*transaction_id),
            mined_height: mined_height.value(),
            block_hash: encode_rpc_block_hash_hex(*block_hash),
        }),
        _ => {
            return Err(ChainEventEncodeError::UnsupportedChainEvent {
                event: "unknown mempool event variant",
            });
        }
    };

    Ok(chain::MempoolEventEnvelope {
        cursor: event_envelope.cursor.as_bytes().into(),
        event_sequence: event_envelope.event_sequence,
        source_observed_unix_millis: event_envelope.source_observed_unix_millis,
        event: Some(event),
    })
}

/// Encodes a [`TransparentOutPoint`] into the wallet protocol message.
///
/// Public so every wallet-plane outpoint-keyed RPC encodes through one
/// canonical helper instead of re-deriving `(transaction_id, output_index)`.
#[must_use]
pub fn outpoint_message(outpoint: &TransparentOutPoint) -> chain::OutPoint {
    chain::OutPoint {
        transaction_id: encode_rpc_transaction_id_hex(outpoint.transaction_id),
        output_index: outpoint.output_index,
    }
}

/// Encodes a [`TransparentSpendEntry`] into the wallet protocol message.
///
/// `ExplorerQuery.TransactionDetail` projects each spent output through this
/// one encoder so the outpoint, spending transaction id, input index, and
/// spending-block hash all route through the shared wire helpers.
#[must_use]
pub fn transparent_spend_message(entry: &TransparentSpendEntry) -> chain::TransparentSpend {
    chain::TransparentSpend {
        spent_outpoint: Some(outpoint_message(&entry.spent_outpoint)),
        spending_transaction_id: encode_rpc_transaction_id_hex(entry.spending_transaction_id),
        input_index: entry.input_index,
        spending_block: Some(block_tip_message(
            entry.spending_block_height,
            entry.spending_block_hash,
        )),
    }
}

/// Decodes a stream cursor from the bytes carried by a request message.
///
/// Empty bytes encode "no cursor" (start at the beginning of the stream);
/// every other value materializes a [`StreamCursorTokenV1`] without
/// validating its envelope. Validation happens at the seek site.
#[must_use]
pub fn stream_cursor_from_message_bytes(cursor_bytes: Vec<u8>) -> Option<StreamCursorTokenV1> {
    if cursor_bytes.is_empty() {
        None
    } else {
        Some(StreamCursorTokenV1::from_bytes(cursor_bytes))
    }
}

/// Decodes the chain-event stream family carried by a request message.
///
/// The wire field is the integer encoding of `chain::ChainEventStreamFamily`.
/// Returns `None` for any unknown integer; callers map that to an
/// `INVALID_ARGUMENT` diagnostic at the transport boundary.
#[must_use]
pub fn chain_event_stream_family_from_message(family: i32) -> Option<ChainEventStreamFamily> {
    match chain::ChainEventStreamFamily::try_from(family) {
        Ok(chain::ChainEventStreamFamily::Visible) => Some(ChainEventStreamFamily::Visible),
        Ok(chain::ChainEventStreamFamily::Settled) => Some(ChainEventStreamFamily::Settled),
        Err(_) => None,
    }
}

/// Decodes the wire `EventStreamStart` into the typed start position.
///
/// Returns `None` when the message or its `position` oneof is unset, and
/// when `after_cursor` carries empty bytes; callers map `None` to
/// `INVALID_ARGUMENT` at the transport boundary.
#[must_use]
pub fn event_stream_start_from_message(
    start: Option<chain::EventStreamStart>,
) -> Option<EventStreamStartPosition> {
    match start?.position? {
        chain::event_stream_start::Position::AfterCursor(cursor_bytes) => {
            stream_cursor_from_message_bytes(cursor_bytes)
                .map(EventStreamStartPosition::AfterCursor)
        }
        chain::event_stream_start::Position::EarliestRetained(_) => {
            Some(EventStreamStartPosition::EarliestRetained)
        }
        chain::event_stream_start::Position::LiveTail(_) => {
            Some(EventStreamStartPosition::LiveTail)
        }
    }
}

/// Encodes a typed start position into the wire `EventStreamStart` message.
#[must_use]
pub fn event_stream_start_message(start: &EventStreamStartPosition) -> chain::EventStreamStart {
    let position = match start {
        EventStreamStartPosition::AfterCursor(cursor) => {
            chain::event_stream_start::Position::AfterCursor(cursor.as_bytes().to_vec())
        }
        EventStreamStartPosition::EarliestRetained => {
            chain::event_stream_start::Position::EarliestRetained(chain::EarliestRetained {})
        }
        EventStreamStartPosition::LiveTail => {
            chain::event_stream_start::Position::LiveTail(chain::LiveTail {})
        }
    };
    chain::EventStreamStart {
        position: Some(position),
    }
}

#[allow(
    unreachable_patterns,
    reason = "MempoolEvictionReason is non-exhaustive; the encoder rejects future variants until the wallet protocol represents them."
)]
fn mempool_eviction_reason_message(
    reason: MempoolEvictionReason,
) -> Result<chain::MempoolEvictionReason, ChainEventEncodeError> {
    match reason {
        MempoolEvictionReason::Conflict => Ok(chain::MempoolEvictionReason::Conflict),
        MempoolEvictionReason::Expired => Ok(chain::MempoolEvictionReason::Expired),
        MempoolEvictionReason::LowFee => Ok(chain::MempoolEvictionReason::LowFee),
        MempoolEvictionReason::NodeRejected => Ok(chain::MempoolEvictionReason::NodeRejected),
        MempoolEvictionReason::Unknown => Ok(chain::MempoolEvictionReason::Unknown),
        _ => Err(ChainEventEncodeError::UnsupportedMempoolEvictionReason),
    }
}

/// Encodes one named chain tip (height plus RPC-form block hash) into the
/// wallet protocol message.
#[must_use]
pub fn block_tip_message(height: BlockHeight, hash: BlockHash) -> chain::BlockTip {
    chain::BlockTip {
        height: height.value(),
        hash: encode_rpc_block_hash_hex(hash),
    }
}

/// Encodes chain-epoch metadata into the wallet protocol message.
#[must_use]
pub fn chain_epoch_message(chain_epoch: ChainEpoch) -> chain::ChainEpoch {
    chain::ChainEpoch {
        chain_epoch_id: chain_epoch.id.value(),
        network_name: encode_zinder_native_chain_name(chain_epoch.network).to_owned(),
        artifact_schema_version: u32::from(chain_epoch.artifact_schema_version.value()),
        created_at_millis: chain_epoch.created_at.value(),
        visible_tip: Some(block_tip_message(
            chain_epoch.visible_tip_height,
            chain_epoch.visible_tip_hash,
        )),
        settled_tip: Some(block_tip_message(
            chain_epoch.settled_tip_height,
            chain_epoch.settled_tip_hash,
        )),
        sapling_commitment_tree_size: chain_epoch.tip_metadata.sapling_commitment_tree_size,
        orchard_commitment_tree_size: chain_epoch.tip_metadata.orchard_commitment_tree_size,
        ironwood_commitment_tree_size: chain_epoch.tip_metadata.ironwood_commitment_tree_size,
    }
}

/// Wraps chain-epoch metadata in the cross-plane [`chain::ChainView`] envelope.
///
/// Leaves the materialized-view axes (`materialized_tip`, `upstream_tip`, `materialized_views`)
/// and `coverage` absent, which means unknown. The wallet plane owns the
/// epoch; each serving plane fills the remaining axes from its own state.
#[must_use]
pub fn chain_view_message(chain_epoch: ChainEpoch) -> chain::ChainView {
    chain::ChainView {
        chain_epoch: Some(chain_epoch_message(chain_epoch)),
        materialized_tip: None,
        upstream_tip: None,
        materialized_views: None,
        coverage: None,
        freshness: None,
    }
}

/// Encodes the chain value pools a node reported at its tip, with the chain
/// epoch Zinder served when it read them.
#[must_use]
pub fn chain_value_pools_at_tip_message(
    value_pools: ChainValuePoolsAtTip,
) -> chain::ChainValuePoolsAtTipResponse {
    chain::ChainValuePoolsAtTipResponse {
        chain_view: Some(chain_view_message(value_pools.chain_epoch)),
        pools: value_pools
            .pools
            .into_iter()
            .map(|pool| chain::ChainValuePool {
                id: pool.id,
                monitored: pool.monitored,
                chain_value_zat: pool.chain_value_zat,
            })
            .collect(),
        source_tip: Some(block_tip_message(
            value_pools.source_tip.height,
            value_pools.source_tip.hash,
        )),
    }
}

/// Failure decoding a wallet-protocol message into canonical types.
///
/// Each variant carries a static `field` path so consumers can map the error
/// to their own domain (e.g. `IndexerError::MalformedResponse`,
/// `MempoolSurfaceError::Unavailable`, `tonic::Status::invalid_argument`)
/// without losing the diagnostic.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum MempoolDecodeError {
    /// A protobuf message could not be decoded.
    #[error("{field} is not a valid wallet protocol message")]
    MalformedMessage {
        /// Static message path.
        field: &'static str,
    },
    /// A required protobuf field was absent.
    #[error("{field} is missing from the wallet protocol message")]
    MissingField {
        /// Static field path that was missing.
        field: &'static str,
    },
    /// A fixed-width byte field carried the wrong length.
    #[error("{field} expected {expected} bytes, got {actual}")]
    WrongLength {
        /// Static field path that carried the wrong length.
        field: &'static str,
        /// Required byte length.
        expected: usize,
        /// Observed byte length.
        actual: usize,
    },
    /// An RPC-form hex hash field failed to decode.
    #[error("{field}: invalid RPC-form hex hash: {reason}")]
    InvalidRpcHashHex {
        /// Static field path that carried the bad hex.
        field: &'static str,
        /// Human-readable description of the decode failure.
        reason: String,
    },
    /// An integer field overflowed the canonical type.
    #[error("{field} does not fit a {target}")]
    Overflow {
        /// Static field path that overflowed.
        field: &'static str,
        /// Target canonical type the value would not fit into.
        target: &'static str,
    },
    /// A network name was unknown.
    #[error("{field}: unknown network name {network_name}")]
    UnknownNetwork {
        /// Static field path that carried the unknown network name.
        field: &'static str,
        /// Observed network name.
        network_name: String,
    },
    /// A mempool eviction reason was unknown.
    #[error("{field}: unknown mempool eviction reason {encoded}")]
    UnknownEvictionReason {
        /// Static field path that carried the unknown encoded reason.
        field: &'static str,
        /// Encoded reason value.
        encoded: i32,
    },
}

impl MempoolDecodeError {
    /// Returns the static field path associated with this decode failure.
    #[must_use]
    pub const fn field(&self) -> &'static str {
        match self {
            Self::MalformedMessage { field }
            | Self::MissingField { field }
            | Self::WrongLength { field, .. }
            | Self::InvalidRpcHashHex { field, .. }
            | Self::Overflow { field, .. }
            | Self::UnknownNetwork { field, .. }
            | Self::UnknownEvictionReason { field, .. } => field,
        }
    }
}

/// Decodes a wallet-protocol [`chain::ChainEpoch`] into the canonical type.
#[allow(
    clippy::needless_pass_by_value,
    reason = "ChainEpoch fields are all small POD; taking by value keeps caller ergonomics symmetric with the message constructor and avoids a borrow-vs-clone choice at every callsite."
)]
pub fn chain_epoch_from_message(
    message: chain::ChainEpoch,
) -> Result<ChainEpoch, MempoolDecodeError> {
    let network = decode_zinder_native_chain_name(&message.network_name)
        .ok()
        .ok_or_else(|| MempoolDecodeError::UnknownNetwork {
            field: "chain_epoch.network_name",
            network_name: message.network_name.clone(),
        })?;
    let artifact_schema_version = u16::try_from(message.artifact_schema_version).map_err(|_| {
        MempoolDecodeError::Overflow {
            field: "chain_epoch.artifact_schema_version",
            target: "u16",
        }
    })?;
    let visible_tip = message
        .visible_tip
        .ok_or(MempoolDecodeError::MissingField {
            field: "chain_epoch.visible_tip",
        })?;
    let settled_tip = message
        .settled_tip
        .ok_or(MempoolDecodeError::MissingField {
            field: "chain_epoch.settled_tip",
        })?;
    Ok(ChainEpoch {
        id: ChainEpochId::new(message.chain_epoch_id),
        network,
        visible_tip_height: BlockHeight::new(visible_tip.height),
        visible_tip_hash: block_hash_from_rpc_hex(
            "chain_epoch.visible_tip.hash",
            &visible_tip.hash,
        )?,
        settled_tip_height: BlockHeight::new(settled_tip.height),
        settled_tip_hash: block_hash_from_rpc_hex(
            "chain_epoch.settled_tip.hash",
            &settled_tip.hash,
        )?,
        artifact_schema_version: ArtifactSchemaVersion::new(artifact_schema_version),
        tip_metadata: ChainTipMetadata::new(
            message.sapling_commitment_tree_size,
            message.orchard_commitment_tree_size,
            message.ironwood_commitment_tree_size,
        ),
        created_at: UnixTimestampMillis::new(message.created_at_millis),
    })
}

/// Decodes a wallet-protocol [`chain::MempoolEntry`] into the canonical type.
pub fn mempool_entry_from_message(
    message: chain::MempoolEntry,
) -> Result<MempoolEntry, MempoolDecodeError> {
    zinder_proto::wire::mempool_entry_from_message(message).map_err(|error| {
        MempoolDecodeError::MalformedMessage {
            field: error.field(),
        }
    })
}

/// Decodes a wallet-protocol [`chain::MempoolEventEnvelope`] into the canonical envelope.
pub fn mempool_event_envelope_from_message(
    message: chain::MempoolEventEnvelope,
) -> Result<MempoolEventEnvelope, MempoolDecodeError> {
    let event_message = message.event.ok_or(MempoolDecodeError::MissingField {
        field: "mempool_event_envelope.event",
    })?;
    let event = match event_message {
        chain::mempool_event_envelope::Event::Added(added) => {
            let entry_message = added.entry.ok_or(MempoolDecodeError::MissingField {
                field: "mempool_event_envelope.added.entry",
            })?;
            MempoolEvent::Added {
                entry: mempool_entry_from_message(entry_message)?,
            }
        }
        chain::mempool_event_envelope::Event::Invalidated(invalidated) => {
            MempoolEvent::Invalidated {
                transaction_id: transaction_id_from_rpc_hex(
                    "mempool_event_envelope.invalidated.transaction_id",
                    &invalidated.transaction_id,
                )?,
                reason: mempool_eviction_reason_from_message(
                    "mempool_event_envelope.invalidated.reason",
                    invalidated.reason,
                )?,
            }
        }
        chain::mempool_event_envelope::Event::Mined(mined) => MempoolEvent::Mined {
            transaction_id: transaction_id_from_rpc_hex(
                "mempool_event_envelope.mined.transaction_id",
                &mined.transaction_id,
            )?,
            mined_height: BlockHeight::new(mined.mined_height),
            block_hash: block_hash_from_rpc_hex(
                "mempool_event_envelope.mined.block_hash",
                &mined.block_hash,
            )?,
        },
    };
    Ok(MempoolEventEnvelope {
        cursor: StreamCursorTokenV1::from_bytes(message.cursor),
        event_sequence: message.event_sequence,
        source_observed_unix_millis: message.source_observed_unix_millis,
        event,
    })
}

fn mempool_eviction_reason_from_message(
    field: &'static str,
    encoded: i32,
) -> Result<MempoolEvictionReason, MempoolDecodeError> {
    match chain::MempoolEvictionReason::try_from(encoded) {
        Ok(chain::MempoolEvictionReason::Conflict) => Ok(MempoolEvictionReason::Conflict),
        Ok(chain::MempoolEvictionReason::Expired) => Ok(MempoolEvictionReason::Expired),
        Ok(chain::MempoolEvictionReason::LowFee) => Ok(MempoolEvictionReason::LowFee),
        Ok(chain::MempoolEvictionReason::NodeRejected) => Ok(MempoolEvictionReason::NodeRejected),
        Ok(chain::MempoolEvictionReason::Unknown) => Ok(MempoolEvictionReason::Unknown),
        Ok(chain::MempoolEvictionReason::Unspecified) | Err(_) => {
            Err(MempoolDecodeError::UnknownEvictionReason { field, encoded })
        }
    }
}

fn transaction_id_from_rpc_hex(
    field: &'static str,
    rpc_hex: &str,
) -> Result<TransactionId, MempoolDecodeError> {
    decode_rpc_transaction_id_hex(rpc_hex).map_err(|error| MempoolDecodeError::InvalidRpcHashHex {
        field,
        reason: error.to_string(),
    })
}

fn block_hash_from_rpc_hex(
    field: &'static str,
    rpc_hex: &str,
) -> Result<BlockHash, MempoolDecodeError> {
    decode_rpc_block_hash_hex(rpc_hex).map_err(|error| MempoolDecodeError::InvalidRpcHashHex {
        field,
        reason: error.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CompactBlock, CompactChainMetadata, CompactSaplingOutput,
        CompactSaplingSpend, CompactShieldedAction, CompactTransaction, CompactTransactionData,
        CompactTransparentInput, CompactTransparentOutput, PostQuantumOutput, TransactionId,
    };

    use super::{encode_compact_block_artifact, encoded_compact_block_artifact_len};

    #[test]
    fn encoded_compact_block_artifact_len_matches_wire_encoding()
    -> Result<(), Box<dyn std::error::Error>> {
        let empty = CompactBlock::empty(
            BlockId::new(BlockHeight::new(0), BlockHash::from_bytes([0x11; 32])),
            BlockHash::from_bytes([0x22; 32]),
            0,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        );
        assert_eq!(
            encoded_compact_block_artifact_len(&empty),
            encode_compact_block_artifact(&empty).len()
        );

        let mixed = sample_mixed_compact_block()?;
        assert_eq!(
            encoded_compact_block_artifact_len(&mixed),
            encode_compact_block_artifact(&mixed).len()
        );
        Ok(())
    }

    fn sample_mixed_compact_block() -> Result<CompactBlock, Box<dyn std::error::Error>> {
        let tx0 = CompactTransaction {
            index: 0,
            transaction_id: TransactionId::from_bytes([0x01; 32]),
            data: CompactTransactionData {
                fee_zat: None,
                transparent_outputs: vec![
                    CompactTransparentOutput {
                        value_zat: 0,
                        script_pub_key: Vec::new(),
                    },
                    CompactTransparentOutput {
                        value_zat: 123_456,
                        script_pub_key: vec![0x76, 0xa9, 0x14, 0x88],
                    },
                ],
                ..Default::default()
            },
        };
        let tx1 = sample_shielded_and_transparent_tx();
        let tx2 = CompactTransaction {
            index: 250,
            transaction_id: TransactionId::from_bytes([0x03; 32]),
            data: CompactTransactionData {
                fee_zat: Some(u64::MAX),
                sapling_spends: vec![
                    CompactSaplingSpend {
                        nullifier: [0x21; 32],
                    };
                    300
                ],
                ..Default::default()
            },
        };
        Ok(CompactBlock::new(
            BlockId::new(BlockHeight::new(987_654), BlockHash::from_bytes([0x33; 32])),
            BlockHash::from_bytes([0x44; 32]),
            1_750_000_123,
            vec![tx0, tx1, tx2],
            CompactChainMetadata {
                sapling_commitment_tree_size: 12_345,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 678_910,
            },
        )?)
    }

    fn sample_shielded_and_transparent_tx() -> CompactTransaction {
        CompactTransaction {
            index: 1,
            transaction_id: TransactionId::from_bytes([0x02; 32]),
            data: CompactTransactionData {
                fee_zat: Some(0),
                sapling_spends: vec![
                    CompactSaplingSpend {
                        nullifier: [0x55; 32],
                    };
                    10
                ],
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: [0x66; 32],
                    ephemeral_key: [0x77; 32],
                    ciphertext: [0x88; 52],
                }],
                orchard_actions: vec![CompactShieldedAction {
                    nullifier: [0x99; 32],
                    commitment: [0xaa; 32],
                    ephemeral_key: [0xbb; 32],
                    ciphertext: [0xcc; 52],
                }],
                ironwood_actions: vec![CompactShieldedAction {
                    nullifier: [0xdd; 32],
                    commitment: [0xee; 32],
                    ephemeral_key: [0xff; 32],
                    ciphertext: [0x12; 52],
                }],
                transparent_inputs: vec![
                    CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([0x13; 32]),
                        previous_output_index: 0,
                    },
                    CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([0x14; 32]),
                        previous_output_index: u32::MAX,
                    },
                ],
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: u64::MAX,
                    script_pub_key: vec![0xab; 200],
                }],
                post_quantum_inputs: vec![
                    CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([0x15; 32]),
                        previous_output_index: 0,
                    },
                    CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([0x16; 32]),
                        previous_output_index: u32::MAX,
                    },
                ],
                post_quantum_outputs: vec![
                    PostQuantumOutput {
                        value_zat: 0,
                        format: 0,
                        scheme: 0,
                        commitment: [0x17; 32],
                    },
                    PostQuantumOutput {
                        value_zat: u64::MAX,
                        format: u8::MAX,
                        scheme: u8::MAX,
                        commitment: [0x18; 32],
                    },
                ],
            },
        }
    }
}
