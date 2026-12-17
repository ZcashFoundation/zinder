//! Native protobuf encoders for wallet query responses.
//!
//! These synchronous functions translate typed query results into
//! `zinder_proto::v1::wallet` messages. They never read storage or call
//! upstream nodes, which keeps the [`WalletQueryApi`](crate::WalletQueryApi)
//! boundary free of `zinder_proto` types.

use zinder_source::{
    TransparentReceiver, TransparentReceiverParseError, parse_transparent_receiver,
};

use crate::{
    BlockHeaderAtEpoch, BlockIdAtEpoch, ChainEvents, CompactBlockAtEpoch, DataCoveragePolicy,
    FullBlock, NativeWalletEndpointCapabilities, QueryError, SettledTipBlock, SubtreeRoots,
    TransactionStatus, TransparentOutpointSpendStatuses, TreeState, UpstreamNodeCapabilities,
    VisibleTipBlock,
};
use zinder_core::{
    BlockBlobArtifact, BlockHeight, BroadcastAccepted, BroadcastDuplicate,
    BroadcastInvalidEncoding, BroadcastQueued, BroadcastRejected, BroadcastRejectionReason,
    BroadcastUnknown, ChainCoverage, ChainEpoch, CompactBlock, DataClass,
    MinedTransactionChainContext, Network, NetworkUpgradeActivations, ShieldedProtocol,
    SubtreeRootArtifact, TransactionBroadcastOutcome, TransactionLocation,
    TransparentAddressTxIndexArtifact, TransparentLock, TransparentLockHash, TransparentOutPoint,
    TransparentUnspentOutput, TxStatus,
    wire::{
        TransparentAddressError, TransparentAddressTextError, TransparentAddressTextKind,
        encode_rpc_block_hash_hex, encode_rpc_merkle_root_hex, encode_rpc_transaction_id_hex,
        transparent_address_text_kind,
    },
};
use zinder_proto::v1::{chain, ops, wallet};
use zinder_proto::wire::{
    chain_coverage_message, compact_block_message, encode_data_class, encode_history_retention,
    mempool_entry_message, transparent_outpoint_spend_status_entry_message,
    transparent_unspent_output_message,
};
use zinder_store::chain_view_message as build_chain_view_message;

/// Builds the [`chain::ChainView`] of a response at `chain_epoch`, stating
/// `coverage` when the query states it.
#[must_use]
pub(super) fn chain_view_message(
    chain_epoch: ChainEpoch,
    coverage: Option<ChainCoverage>,
) -> chain::ChainView {
    chain::ChainView {
        coverage: coverage.as_ref().map(chain_coverage_message),
        ..build_chain_view_message(chain_epoch)
    }
}
use zinder_store::{ChainEventEncodeError, chain_event_envelope_message};

/// Encodes the writer-admitted network-upgrade table, with the chain view of
/// the serving pair it was read from when the request asked for one.
pub(super) fn build_network_upgrade_activations_response(
    activations: &NetworkUpgradeActivations,
    chain_view: Option<chain::ChainView>,
) -> chain::NetworkUpgradeActivationsResponse {
    chain::NetworkUpgradeActivationsResponse {
        chain_view,
        activations: activations
            .activations()
            .iter()
            .map(|activation| chain::NetworkUpgradeActivation {
                consensus_branch_id: activation.branch_id.value(),
                name: activation.name.clone(),
                activation_height: activation.activation_height.value(),
            })
            .collect(),
    }
}

/// Descriptive endpoint metadata used to build `IndexServerInfo`.
///
/// Structural support is deliberately absent. The admitted query owns the
/// immutable capability set used by both native and operational discovery.
#[derive(Clone, Debug)]
pub struct WalletEndpointMetadata {
    /// Network identifier such as `"zcash-mainnet"` or `"zcash-regtest"`.
    pub network: String,
    /// Semver of the running binary, sourced from `CARGO_PKG_VERSION`.
    pub service_version: String,
    /// Git commit embedded by the build.
    pub build_git_commit: String,
    /// Canonical artifact schema version this build serves.
    pub schema_version: u32,
    /// Configured reorg window depth in blocks, reported while the served
    /// reader exposes no writer-admitted window.
    pub reorg_window_blocks: u32,
}

impl Default for WalletEndpointMetadata {
    /// Returns development-mode defaults safe for tests and local composition.
    ///
    /// Production deployments replace these through the runtime config loader,
    /// whose default canonical reorg window is bounded.
    fn default() -> Self {
        Self {
            network: "zcash-regtest".to_owned(),
            service_version: env!("CARGO_PKG_VERSION").to_owned(),
            build_git_commit: zinder_runtime::BUILD_GIT_COMMIT.to_owned(),
            schema_version: u32::from(zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value()),
            reorg_window_blocks: 100,
        }
    }
}

/// Builds the `IndexServerInfo` descriptor from admitted query evidence.
///
/// The capability set is passed through verbatim from the query that owns the
/// concrete handlers. Metadata cannot add or suppress support.
#[must_use]
pub(super) fn build_wallet_server_info(
    metadata: WalletEndpointMetadata,
    capabilities: &NativeWalletEndpointCapabilities,
    upstream: Option<&UpstreamNodeCapabilities>,
) -> chain::IndexServerInfo {
    let common = ops::ServerInfo {
        network: metadata.network,
        service_name: crate::runtime::SERVICE.name.to_owned(),
        service_version: metadata.service_version,
        build_git_commit: metadata.build_git_commit,
        contract_revision: zinder_proto::CONTRACT_REVISION,
        capabilities: capabilities.iter().map(str::to_owned).collect(),
    };

    chain::IndexServerInfo {
        common: Some(common),
        schema_version: metadata.schema_version,
        reorg_window_blocks: metadata.reorg_window_blocks,
        node: Some(build_node_capabilities_descriptor(upstream)),
        data_coverage: None,
    }
}

/// Encodes the data coverage policy discovery states.
pub(super) fn build_data_coverage_policy_message(
    policy: &DataCoveragePolicy,
) -> chain::DataCoveragePolicy {
    let encode_classes = |classes: &[DataClass]| {
        classes
            .iter()
            .map(|class| i32::from(encode_data_class(*class)))
            .collect()
    };
    chain::DataCoveragePolicy {
        served_classes: encode_classes(&policy.served_classes),
        history_retention: encode_history_retention(policy.history_retention).into(),
        method_omissions: policy
            .method_omissions
            .iter()
            .map(|omission| chain::MethodOmission {
                capability: omission.capability.to_owned(),
                omitted_classes: encode_classes(&omission.omitted_classes),
            })
            .collect(),
    }
}

pub(super) fn build_node_capabilities_descriptor(
    upstream: Option<&UpstreamNodeCapabilities>,
) -> chain::NodeCapabilitiesDescriptor {
    upstream.map_or_else(
        || chain::NodeCapabilitiesDescriptor {
            version: None,
            capabilities: Vec::new(),
        },
        |capabilities| chain::NodeCapabilitiesDescriptor {
            version: capabilities.version.clone(),
            capabilities: capabilities.names().map(str::to_owned).collect(),
        },
    )
}

/// Encodes one spend-status entry per requested outpoint, in request order.
pub(super) fn build_transparent_outpoint_spend_status_response(
    coverage: Option<ChainCoverage>,
    outpoints: &[TransparentOutPoint],
    response: TransparentOutpointSpendStatuses,
) -> wallet::TransparentOutpointSpendStatusResponse {
    wallet::TransparentOutpointSpendStatusResponse {
        chain_view: Some(chain_view_message(response.chain_epoch, coverage)),
        entries: outpoints
            .iter()
            .zip(response.statuses)
            .map(|(outpoint, status)| {
                transparent_outpoint_spend_status_entry_message(outpoint, status)
            })
            .collect(),
    }
}

/// Resolves a `wallet::AddressLookup` oneof to the typed
/// `TransparentLockHash`. Address text is parsed against `network` with
/// [`TransparentLockHash::of_address`]. Raw lock-hash bytes are taken verbatim.
pub fn address_lookup_to_lock_hash(
    address: Option<wallet::AddressLookup>,
    network: Network,
) -> Result<TransparentLockHash, QueryError> {
    let lookup = address.ok_or(QueryError::InvalidAddress {
        reason: "address selector is required",
    })?;
    let selector = lookup.selector.ok_or(QueryError::InvalidAddress {
        reason: "address selector is empty",
    })?;
    match selector {
        wallet::address_lookup::Selector::LockHash(bytes) => {
            let hash_bytes: [u8; 32] =
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| QueryError::InvalidAddress {
                        reason: "lock_hash must be 32 bytes",
                    })?;
            Ok(TransparentLockHash::from_bytes(hash_bytes))
        }
        wallet::address_lookup::Selector::Address(address_text) => {
            TransparentLockHash::of_address(&address_text, network)
                .map_err(|error| invalid_lock_address(&address_text, &error))
        }
    }
}

/// Parses the transparent lock that request text names on `network`: a
/// P2PKH or P2SH address, or a lookup string naming one post-quantum key.
///
/// # Errors
///
/// Returns [`QueryError::InvalidAddress`] for an oversized or malformed
/// encoding, a different network, a TEX address that has no receivable
/// script, or a lookup string that names no single post-quantum key.
pub fn parse_transparent_lock(text: &str, network: Network) -> Result<TransparentLock, QueryError> {
    TransparentLock::of_address(text, network).map_err(|error| invalid_lock_address(text, &error))
}

/// Parses a transparent receiver for a forwarded node lookup.
///
/// # Errors
///
/// Returns [`QueryError::InvalidAddress`] for an address the node cannot receive on.
pub fn parse_transparent_lookup(
    text: &str,
    network: Network,
) -> Result<TransparentReceiver, QueryError> {
    parse_transparent_receiver(text, network).map_err(|error| {
        invalid_address(
            text,
            matches!(error, TransparentReceiverParseError::WrongNetwork),
            matches!(error, TransparentReceiverParseError::NotReceivable),
        )
    })
}

fn invalid_lock_address(text: &str, error: &TransparentAddressError) -> QueryError {
    invalid_address(
        text,
        matches!(error, TransparentAddressError::WrongNetwork { .. }),
        matches!(error, TransparentAddressError::NotTransparent { .. }),
    )
}

fn invalid_address(text: &str, wrong_network: bool, not_receivable: bool) -> QueryError {
    let reason = match transparent_address_text_kind(text) {
        Err(TransparentAddressTextError::TooLong {
            kind: TransparentAddressTextKind::Script,
            ..
        }) => "transparent address is longer than any valid encoding",
        Err(TransparentAddressTextError::TooLong {
            kind: TransparentAddressTextKind::PostQuantumLookup,
            ..
        }) => "post-quantum lookup string is longer than any valid encoding",
        Ok(_) if wrong_network => "transparent address network does not match server network",
        Ok(TransparentAddressTextKind::PostQuantumLookup) => {
            "post-quantum lookup string does not name one post-quantum key"
        }
        Ok(TransparentAddressTextKind::Script) if not_receivable => {
            "transparent address does not produce a receivable script"
        }
        Err(TransparentAddressTextError::SurroundingWhitespace)
        | Ok(TransparentAddressTextKind::Script) => "transparent address could not be parsed",
    };
    QueryError::InvalidAddress { reason }
}

/// Builds the leading header chunk carrying the chain epoch pinned for the
/// whole tx-history stream.
#[must_use]
pub(super) fn build_transparent_address_tx_ids_header(
    coverage: Option<ChainCoverage>,
    chain_epoch: ChainEpoch,
) -> wallet::TransparentAddressTxIdsChunk {
    wallet::TransparentAddressTxIdsChunk {
        body: Some(wallet::transparent_address_tx_ids_chunk::Body::Header(
            chain_view_message(chain_epoch, coverage),
        )),
    }
}

/// Builds one streamed tx-history item chunk.
#[must_use]
pub(super) fn build_transparent_address_tx_ids_chunk(
    artifact: &TransparentAddressTxIndexArtifact,
    cursor: Vec<u8>,
) -> wallet::TransparentAddressTxIdsChunk {
    wallet::TransparentAddressTxIdsChunk {
        body: Some(wallet::transparent_address_tx_ids_chunk::Body::Item(
            wallet::TransparentAddressTxId {
                transaction_id: encode_rpc_transaction_id_hex(artifact.transaction_id),
                block_height: artifact.block_height.value(),
                tx_index_in_block: artifact.tx_index_in_block,
                block_hash: encode_rpc_block_hash_hex(artifact.block_hash),
                cursor,
            },
        )),
    }
}

/// Builds the leading `CompactBlocksInRange` chunk carrying the chain epoch
/// that answers the whole range.
#[must_use]
pub fn compact_blocks_in_range_header(
    coverage: Option<ChainCoverage>,
    chain_epoch: ChainEpoch,
) -> chain::CompactBlocksInRangeChunk {
    chain::CompactBlocksInRangeChunk {
        body: Some(chain::compact_blocks_in_range_chunk::Body::Header(
            chain_view_message(chain_epoch, coverage),
        )),
    }
}

/// Builds one `CompactBlocksInRange` item chunk.
#[must_use]
pub fn compact_blocks_in_range_item(
    compact_block: &CompactBlock,
) -> chain::CompactBlocksInRangeChunk {
    chain::CompactBlocksInRangeChunk {
        body: Some(chain::compact_blocks_in_range_chunk::Body::Item(
            build_compact_block_message(compact_block),
        )),
    }
}

/// Builds the leading header chunk carrying the chain epoch pinned for the
/// whole unspent-output stream.
#[must_use]
pub(super) fn build_transparent_unspent_outputs_header(
    coverage: Option<ChainCoverage>,
    chain_epoch: ChainEpoch,
) -> wallet::TransparentUnspentOutputsChunk {
    wallet::TransparentUnspentOutputsChunk {
        body: Some(wallet::transparent_unspent_outputs_chunk::Body::Header(
            chain_view_message(chain_epoch, coverage),
        )),
    }
}

/// Builds one streamed unspent-output item chunk.
#[must_use]
pub(super) fn build_transparent_unspent_output_message(
    output: &TransparentUnspentOutput,
) -> wallet::TransparentUnspentOutputsChunk {
    wallet::TransparentUnspentOutputsChunk {
        body: Some(wallet::transparent_unspent_outputs_chunk::Body::Item(
            transparent_unspent_output_message(output),
        )),
    }
}

pub(super) fn build_visible_tip_block_response(
    coverage: Option<ChainCoverage>,
    visible_tip_block: VisibleTipBlock,
) -> chain::VisibleTipBlockResponse {
    chain::VisibleTipBlockResponse {
        chain_view: Some(chain_view_message(visible_tip_block.chain_epoch, coverage)),
        visible_tip_block: Some(build_block_id_message(
            visible_tip_block.height,
            visible_tip_block.block_hash,
        )),
    }
}

pub(super) fn build_settled_tip_block_response(
    coverage: Option<ChainCoverage>,
    settled_tip_block: SettledTipBlock,
) -> chain::SettledTipBlockResponse {
    chain::SettledTipBlockResponse {
        chain_view: Some(chain_view_message(settled_tip_block.chain_epoch, coverage)),
        settled_tip_block: Some(build_block_id_message(
            settled_tip_block.height,
            settled_tip_block.block_hash,
        )),
    }
}

pub(super) fn build_block_id_response(
    coverage: Option<ChainCoverage>,
    response: BlockIdAtEpoch,
) -> chain::BlockIdResponse {
    chain::BlockIdResponse {
        chain_view: Some(chain_view_message(response.chain_epoch, coverage)),
        block_id: Some(build_block_id_message(
            response.block_id.height,
            response.block_id.hash,
        )),
    }
}

pub(super) fn build_block_header_response(
    coverage: Option<ChainCoverage>,
    response: &BlockHeaderAtEpoch,
    consensus_header: Option<Vec<u8>>,
) -> chain::BlockHeaderResponse {
    let header = &response.block_header;
    chain::BlockHeaderResponse {
        chain_view: Some(chain_view_message(response.chain_epoch, coverage)),
        block_header: Some(chain::BlockHeader {
            consensus_header,
            block_id: Some(build_block_id_message(
                header.block_id.height,
                header.block_id.hash,
            )),
            previous_block_hash: encode_rpc_block_hash_hex(header.previous_block_hash),
            merkle_root_hash: encode_rpc_merkle_root_hex(header.merkle_root_hash),
            commitment_bytes: header.commitment_bytes.to_vec(),
            block_time: header.block_time,
            bits: header.bits,
            nonce: header.nonce.to_vec(),
            version: header.version,
        }),
    }
}

pub(super) fn build_compact_block_response(
    coverage: Option<ChainCoverage>,
    compact_block: &CompactBlockAtEpoch,
) -> chain::CompactBlockResponse {
    chain::CompactBlockResponse {
        chain_view: Some(chain_view_message(compact_block.chain_epoch, coverage)),
        compact_block: Some(build_compact_block_message(&compact_block.compact_block)),
    }
}

pub(super) fn build_full_block_response(
    coverage: Option<ChainCoverage>,
    full_block: FullBlock,
) -> chain::FullBlockResponse {
    chain::FullBlockResponse {
        chain_view: Some(chain_view_message(full_block.chain_epoch, coverage)),
        full_block: Some(build_full_block_message(full_block.block_blob)),
    }
}

/// Encodes a located transaction status, or returns `None` for a proven
/// canonical absence at `status.chain_epoch`.
///
/// The wire oneof carries only located transactions, so the adapter decides
/// whether to consult the live mempool and encodes an absence as a
/// `TRANSACTION_NOT_FOUND` status.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "TxStatus is #[non_exhaustive]; new arms must be wired into the proto oneof in a deliberate change, not folded into a default branch."
)]
pub(super) fn build_transaction_status_response(
    coverage: Option<ChainCoverage>,
    status: TransactionStatus,
) -> Result<Option<chain::TransactionStatusResponse>, QueryError> {
    let chain_epoch = status.chain_epoch;
    let location = match status.status {
        TxStatus::Mined(mined) => {
            chain::transaction_location::Location::Mined(chain::MinedTransaction {
                location: Some(build_mined_block_location_message(mined.location)),
                chain_context: Some(build_mined_transaction_chain_context_message(
                    mined.chain_context,
                )),
                raw_transaction_bytes: mined.raw_transaction_bytes,
            })
        }
        TxStatus::InMempool(entry) => {
            chain::transaction_location::Location::InMempool(mempool_entry_message(&entry))
        }
        TxStatus::NotFound => return Ok(None),
        _ => {
            return Err(QueryError::UnsupportedTransactionStatus {
                reason: "transaction status variant has no wire representation",
            });
        }
    };
    Ok(Some(chain::TransactionStatusResponse {
        chain_view: Some(chain_view_message(chain_epoch, coverage)),
        location: Some(chain::TransactionLocation {
            location: Some(location),
        }),
    }))
}

fn build_mined_transaction_chain_context_message(
    chain_context: MinedTransactionChainContext,
) -> chain::MinedTransactionChainContext {
    chain::MinedTransactionChainContext {
        consensus_branch_id: chain_context.consensus_branch_id.value(),
        block_time: chain_context.block_time,
        confirmations: chain_context.confirmations,
    }
}

fn build_mined_block_location_message(
    transaction: TransactionLocation,
) -> chain::MinedBlockLocation {
    chain::MinedBlockLocation {
        transaction_id: encode_rpc_transaction_id_hex(transaction.transaction_id),
        block_height: transaction.block_height.value(),
        block_hash: encode_rpc_block_hash_hex(transaction.block_hash),
        tx_index_in_block: transaction.tx_index_in_block,
    }
}

pub(super) fn build_tree_state_response(
    coverage: Option<ChainCoverage>,
    tree_state: &TreeState,
) -> Result<chain::TreeStateResponse, QueryError> {
    let payload_bytes = tree_state.encode_json_payload()?;
    Ok(chain::TreeStateResponse {
        chain_view: Some(chain_view_message(tree_state.chain_epoch, coverage)),
        height: tree_state.height.value(),
        block_hash: encode_rpc_block_hash_hex(tree_state.block_hash),
        payload_bytes,
        block_time_seconds: Some(tree_state.block_time_seconds),
    })
}

pub(super) fn build_subtree_roots_response(
    coverage: Option<ChainCoverage>,
    subtree_roots: &SubtreeRoots,
) -> Result<chain::SubtreeRootsResponse, QueryError> {
    Ok(chain::SubtreeRootsResponse {
        chain_view: Some(chain_view_message(subtree_roots.chain_epoch, coverage)),
        shielded_protocol: native_shielded_protocol(subtree_roots.protocol)? as i32,
        start_index: subtree_roots.start_index.value(),
        subtree_roots: subtree_roots
            .subtree_roots
            .iter()
            .map(build_subtree_root_message)
            .collect(),
    })
}

pub(super) fn build_broadcast_transaction_response(
    broadcast_outcome: TransactionBroadcastOutcome,
) -> Result<chain::BroadcastTransactionResponse, QueryError> {
    use chain::broadcast_transaction_response::Outcome;

    let outcome = match broadcast_outcome {
        TransactionBroadcastOutcome::Accepted(accepted) => {
            Outcome::Accepted(build_broadcast_accepted_message(accepted))
        }
        TransactionBroadcastOutcome::Duplicate(duplicate) => {
            Outcome::Duplicate(build_broadcast_duplicate_message(duplicate))
        }
        TransactionBroadcastOutcome::InvalidEncoding(invalid_encoding) => {
            Outcome::InvalidEncoding(build_broadcast_invalid_encoding_message(invalid_encoding))
        }
        TransactionBroadcastOutcome::Queued(queued) => {
            Outcome::Queued(build_broadcast_queued_message(queued))
        }
        TransactionBroadcastOutcome::Rejected(rejected) => {
            Outcome::Rejected(build_broadcast_rejected_message(rejected)?)
        }
        TransactionBroadcastOutcome::Unknown(unknown) => {
            Outcome::Unknown(build_broadcast_unknown_message(unknown))
        }
        _ => {
            return Err(QueryError::UnsupportedWalletEncoding {
                value_kind: "transaction broadcast outcome",
            });
        }
    };

    Ok(chain::BroadcastTransactionResponse {
        outcome: Some(outcome),
    })
}

fn build_broadcast_accepted_message(accepted: BroadcastAccepted) -> chain::BroadcastAccepted {
    chain::BroadcastAccepted {
        transaction_id: encode_rpc_transaction_id_hex(accepted.transaction_id),
    }
}

fn build_broadcast_duplicate_message(duplicate: BroadcastDuplicate) -> chain::BroadcastDuplicate {
    chain::BroadcastDuplicate {
        error_code: duplicate.error_code,
        message: duplicate.message,
    }
}

fn build_broadcast_invalid_encoding_message(
    invalid_encoding: BroadcastInvalidEncoding,
) -> chain::BroadcastInvalidEncoding {
    chain::BroadcastInvalidEncoding {
        error_code: invalid_encoding.error_code,
        message: invalid_encoding.message,
    }
}

fn build_broadcast_rejected_message(
    rejected: BroadcastRejected,
) -> Result<chain::BroadcastRejected, QueryError> {
    Ok(chain::BroadcastRejected {
        error_code: rejected.error_code,
        message: rejected.message,
        kind: broadcast_rejection_reason_to_message(rejected.kind)? as i32,
    })
}

fn build_broadcast_queued_message(queued: BroadcastQueued) -> chain::BroadcastQueued {
    chain::BroadcastQueued {
        message: queued.message,
    }
}

#[allow(
    unreachable_patterns,
    reason = "BroadcastRejectionReason is non-exhaustive; the encoder fails closed for future variants."
)]
fn broadcast_rejection_reason_to_message(
    kind: BroadcastRejectionReason,
) -> Result<chain::BroadcastRejectionReason, QueryError> {
    match kind {
        BroadcastRejectionReason::InvalidSignature => {
            Ok(chain::BroadcastRejectionReason::InvalidSignature)
        }
        BroadcastRejectionReason::BadExpiryHeight => {
            Ok(chain::BroadcastRejectionReason::BadExpiryHeight)
        }
        BroadcastRejectionReason::BadConsensusBranch => {
            Ok(chain::BroadcastRejectionReason::BadConsensusBranch)
        }
        BroadcastRejectionReason::MempoolFull => Ok(chain::BroadcastRejectionReason::MempoolFull),
        BroadcastRejectionReason::UnsupportedTransactionVersion => {
            Ok(chain::BroadcastRejectionReason::UnsupportedTransactionVersion)
        }
        BroadcastRejectionReason::ExceedsBlockActionLimit => {
            Ok(chain::BroadcastRejectionReason::ExceedsBlockActionLimit)
        }
        BroadcastRejectionReason::Unknown => Ok(chain::BroadcastRejectionReason::Unknown),
        _ => Err(QueryError::UnsupportedWalletEncoding {
            value_kind: "transaction broadcast rejection reason",
        }),
    }
}

fn build_broadcast_unknown_message(unknown: BroadcastUnknown) -> chain::BroadcastUnknown {
    chain::BroadcastUnknown {
        error_code: unknown.error_code,
        message: unknown.message,
    }
}

/// Encodes `chain_events`, each envelope's chain view stating the coverage
/// `coverage_at` returns for its epoch.
pub(super) fn build_chain_events_response(
    chain_events: &ChainEvents,
    coverage_at: impl Fn(&ChainEpoch) -> Option<ChainCoverage>,
) -> Result<Vec<chain::ChainEventEnvelope>, QueryError> {
    chain_events
        .event_envelopes
        .iter()
        .map(|event_envelope| {
            let mut message = chain_event_envelope_message(event_envelope)
                .map_err(map_chain_event_encode_error)?;
            if let Some(chain_view) = message.chain_view.as_mut() {
                chain_view.coverage = coverage_at(&event_envelope.chain_epoch)
                    .as_ref()
                    .map(chain_coverage_message);
            }
            Ok(message)
        })
        .collect()
}

fn map_chain_event_encode_error(error: ChainEventEncodeError) -> QueryError {
    match error {
        ChainEventEncodeError::UnsupportedChainEvent { event } => {
            QueryError::UnsupportedChainEvent { event }
        }
        ChainEventEncodeError::UnsupportedMempoolEvictionReason => {
            QueryError::UnsupportedWalletEncoding {
                value_kind: "mempool eviction reason",
            }
        }
        _ => QueryError::UnsupportedWalletEncoding {
            value_kind: "chain event",
        },
    }
}

pub(super) fn build_chain_events_resume_point_response(
    coverage: Option<ChainCoverage>,
    point: &zinder_store::ChainEventsResumePoint,
) -> chain::ChainEventsResumePointResponse {
    chain::ChainEventsResumePointResponse {
        chain_view: Some(chain_view_message(point.chain_epoch, coverage)),
        through_block: Some(build_block_id_message(
            point.through_block.height,
            point.through_block.hash,
        )),
        resume_cursor: point.resume_cursor.as_bytes().to_vec(),
        store_lineage_id: point.store_lineage_id.as_bytes().to_vec(),
    }
}

pub(super) fn build_block_id_message(
    height: BlockHeight,
    block_hash: zinder_core::BlockHash,
) -> chain::BlockId {
    chain::BlockId {
        height: height.value(),
        block_hash: encode_rpc_block_hash_hex(block_hash),
    }
}

fn build_compact_block_message(compact_block: &CompactBlock) -> chain::CompactBlock {
    compact_block_message(compact_block)
}

pub(super) fn build_full_block_message(block_blob: BlockBlobArtifact) -> chain::FullBlock {
    chain::FullBlock {
        height: block_blob.height.value(),
        block_hash: encode_rpc_block_hash_hex(block_blob.block_hash),
        payload_bytes: block_blob.raw_block_bytes,
        parent_block_hash: encode_rpc_block_hash_hex(block_blob.parent_hash),
    }
}

fn build_subtree_root_message(subtree_root: &SubtreeRootArtifact) -> chain::SubtreeRoot {
    chain::SubtreeRoot {
        subtree_index: subtree_root.subtree_index.value(),
        root_hash: subtree_root.root_hash.as_bytes().into(),
        completing_block_hash: encode_rpc_block_hash_hex(subtree_root.completing_block_hash),
        completing_block_height: subtree_root.completing_block_height.value(),
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "non-exhaustive core protocols must fail closed until the native proto supports them"
)]
fn native_shielded_protocol(
    protocol: ShieldedProtocol,
) -> Result<chain::ShieldedProtocol, QueryError> {
    match protocol {
        ShieldedProtocol::Sapling => Ok(chain::ShieldedProtocol::Sapling),
        ShieldedProtocol::Orchard => Ok(chain::ShieldedProtocol::Orchard),
        ShieldedProtocol::Ironwood => Ok(chain::ShieldedProtocol::Ironwood),
        _ => Err(QueryError::UnsupportedShieldedProtocol { protocol }),
    }
}

#[cfg(test)]
mod server_info_tests;
