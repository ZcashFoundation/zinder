//! Native wallet protocol mappings for core domain values.

use prost::Message;
use thiserror::Error;
use zinder_core::wire::{
    decode_rpc_auth_digest_hex, decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex,
    decode_zinder_native_chain_name, encode_internal_transaction_id, encode_rpc_auth_digest_hex,
    encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex, encode_transparent_lock_hash,
    encode_zinder_native_chain_name,
};
use zinder_core::{
    ArtifactSchemaVersion, AuthDigest, BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId,
    ChainTipMetadata, CompactBlock, CompactBlockNullifiers, CompactChainMetadata, CompactPool,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransaction,
    CompactTransactionData, CompactTransactionNullifiers, CompactTransparentInput,
    CompactTransparentOutput, MempoolEntry, MempoolObservation, MempoolTransactionData,
    PostQuantumOutput, PostQuantumTransparentFacts, RawTransactionBytes, StandardFee,
    TransactionId, TransparentInputKind, TransparentLock, TransparentLockHash,
    TransparentMempoolOutput, TransparentMempoolSpend, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentUnspentOutput, UnixTimestampMillis, VisibleTipPin,
};

use crate::v1::{chain, wallet};

/// Failure decoding a native wallet-protocol message.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum WalletWireDecodeError {
    /// A protobuf message could not be decoded.
    #[error("{field} is not a valid wallet protocol message")]
    MalformedMessage {
        /// Static message path.
        field: &'static str,
    },
    /// A required protobuf field was absent.
    #[error("{field} is missing from the wallet protocol message")]
    MissingField {
        /// Static field path.
        field: &'static str,
    },
    /// A fixed-width byte field carried the wrong length.
    #[error("{field} expected {expected} bytes, got {actual}")]
    WrongLength {
        /// Static field path.
        field: &'static str,
        /// Required byte length.
        expected: usize,
        /// Observed byte length.
        actual: usize,
    },
    /// An RPC-form hex field failed to decode.
    #[error("{field}: invalid RPC-form hex value: {reason}")]
    InvalidRpcHex {
        /// Static field path.
        field: &'static str,
        /// Decode failure description.
        reason: String,
    },
    /// An integer field overflowed the canonical type.
    #[error("{field} does not fit a {target}")]
    Overflow {
        /// Static field path.
        field: &'static str,
        /// Canonical target type.
        target: &'static str,
    },
    /// A network name was unknown.
    #[error("{field}: unknown network name {network_name}")]
    UnknownNetwork {
        /// Static field path.
        field: &'static str,
        /// Unsupported wire value.
        network_name: String,
    },
    /// Derived transparent indexes contradict the structured scan data.
    #[error("mempool entry transparent indexes contradict compact transaction data")]
    InconsistentMempoolIndexes,
    /// Chain epoch tips violate canonical ordering or identity invariants.
    #[error("chain epoch has invalid visible and settled tips")]
    InvalidChainEpoch,
    /// Compact transaction indexes are not strictly increasing.
    #[error("compact block transaction indexes are not strictly increasing")]
    InvalidCompactTransactionOrder,
    /// A transparent lock hash is not the hash of the lock it accompanies.
    #[error("{field} is not the lock hash of the output's lock")]
    LockHashMismatch {
        /// Static field path.
        field: &'static str,
    },
}

impl WalletWireDecodeError {
    /// Returns the static field path associated with this failure.
    #[must_use]
    pub const fn field(&self) -> &'static str {
        match self {
            Self::MalformedMessage { field }
            | Self::MissingField { field }
            | Self::WrongLength { field, .. }
            | Self::InvalidRpcHex { field, .. }
            | Self::Overflow { field, .. }
            | Self::UnknownNetwork { field, .. }
            | Self::LockHashMismatch { field } => field,
            Self::InconsistentMempoolIndexes => "mempool_entry.transparent_indexes",
            Self::InvalidChainEpoch => "chain_epoch",
            Self::InvalidCompactTransactionOrder => "compact_block.transactions.index",
        }
    }
}

/// Encodes one structured compact block.
#[must_use]
pub fn compact_block_message(block: &CompactBlock) -> chain::CompactBlock {
    compact_block_message_for_pools(block, &[])
}

/// Encodes a compact block with only the requested pools' scan fields.
///
/// The block identity and commitment-tree sizes describe the full block.
#[must_use]
pub fn compact_block_message_for_pools(
    block: &CompactBlock,
    pools: &[CompactPool],
) -> chain::CompactBlock {
    chain::CompactBlock {
        height: block.height().value(),
        block_hash: encode_rpc_block_hash_hex(block.block_hash()),
        previous_block_hash: encode_rpc_block_hash_hex(block.previous_block_hash()),
        time: block.time(),
        transactions: block
            .transactions()
            .iter()
            .filter_map(|transaction| {
                let scan_fields =
                    compact_transaction_data_message_for_pools(&transaction.data, pools);
                if !pools.is_empty()
                    && scan_fields.sapling_spends.is_empty()
                    && scan_fields.sapling_outputs.is_empty()
                    && scan_fields.orchard_actions.is_empty()
                    && scan_fields.ironwood_actions.is_empty()
                    && scan_fields.transparent_inputs.is_empty()
                    && scan_fields.transparent_outputs.is_empty()
                    && scan_fields.post_quantum_inputs.is_empty()
                    && scan_fields.post_quantum_outputs.is_empty()
                {
                    return None;
                }
                Some(chain::CompactTransaction {
                    index: transaction.index,
                    transaction_id: encode_internal_transaction_id(transaction.transaction_id)
                        .to_vec(),
                    data: Some(scan_fields),
                })
            })
            .collect(),
        chain_metadata: Some(chain::CompactChainMetadata {
            sapling_commitment_tree_size: block.chain_metadata().sapling_commitment_tree_size,
            orchard_commitment_tree_size: block.chain_metadata().orchard_commitment_tree_size,
            ironwood_commitment_tree_size: block.chain_metadata().ironwood_commitment_tree_size,
        }),
    }
}

/// Encodes one compact block as its public wire value.
#[must_use]
pub fn encode_compact_block(block: &CompactBlock) -> Vec<u8> {
    compact_block_message(block).encode_to_vec()
}

/// Decodes and validates one structured compact block.
pub fn compact_block_from_message(
    message: chain::CompactBlock,
) -> Result<CompactBlock, WalletWireDecodeError> {
    let metadata = message
        .chain_metadata
        .ok_or(WalletWireDecodeError::MissingField {
            field: "compact_block.chain_metadata",
        })?;
    let transactions = message
        .transactions
        .into_iter()
        .map(|transaction| {
            Ok(CompactTransaction {
                index: transaction.index,
                transaction_id: TransactionId::from_bytes(fixed_bytes(
                    "compact_transaction.transaction_id",
                    transaction.transaction_id,
                )?),
                data: compact_transaction_data_from_message(transaction.data.ok_or(
                    WalletWireDecodeError::MissingField {
                        field: "compact_transaction.data",
                    },
                )?)?,
            })
        })
        .collect::<Result<Vec<_>, WalletWireDecodeError>>()?;
    let block_id = zinder_core::BlockId::new(
        BlockHeight::new(message.height),
        decode_block_hash("compact_block.block_hash", &message.block_hash)?,
    );
    CompactBlock::new(
        block_id,
        decode_block_hash(
            "compact_block.previous_block_hash",
            &message.previous_block_hash,
        )?,
        message.time,
        transactions,
        CompactChainMetadata {
            sapling_commitment_tree_size: metadata.sapling_commitment_tree_size,
            orchard_commitment_tree_size: metadata.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: metadata.ironwood_commitment_tree_size,
        },
    )
    .map_err(|_| WalletWireDecodeError::InvalidCompactTransactionOrder)
}

/// Decodes one encoded structured compact block.
pub fn decode_compact_block(encoded: &[u8]) -> Result<CompactBlock, WalletWireDecodeError> {
    compact_block_from_message(chain::CompactBlock::decode(encoded).map_err(|_| {
        WalletWireDecodeError::MalformedMessage {
            field: "compact_block",
        }
    })?)
}

/// Encodes structured scan data shared by mined and mempool transactions.
#[must_use]
pub fn compact_transaction_data_message(
    scan_data: &CompactTransactionData,
) -> chain::CompactTransactionData {
    compact_transaction_data_message_for_pools(scan_data, &[])
}

fn map_if<T, U>(items: &[T], include: bool, map_fn: impl FnMut(&T) -> U) -> Vec<U> {
    if include {
        items.iter().map(map_fn).collect()
    } else {
        Vec::new()
    }
}

fn compact_transparent_input_messages(
    inputs: &[CompactTransparentInput],
    include: bool,
) -> Vec<chain::CompactTransparentInput> {
    map_if(inputs, include, |input| chain::CompactTransparentInput {
        previous_transaction_id: encode_internal_transaction_id(input.previous_transaction_id)
            .to_vec(),
        previous_output_index: input.previous_output_index,
    })
}

fn compact_transparent_inputs_from_messages(
    field_name: &'static str,
    inputs: Vec<chain::CompactTransparentInput>,
) -> Result<Vec<CompactTransparentInput>, WalletWireDecodeError> {
    inputs
        .into_iter()
        .map(|input| {
            Ok(CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes(fixed_bytes(
                    field_name,
                    input.previous_transaction_id,
                )?),
                previous_output_index: input.previous_output_index,
            })
        })
        .collect()
}

fn compact_post_quantum_outputs_from_messages(
    outputs: Vec<chain::CompactPostQuantumOutput>,
) -> Result<Vec<PostQuantumOutput>, WalletWireDecodeError> {
    outputs
        .into_iter()
        .map(|output| {
            Ok(PostQuantumOutput {
                value_zat: output.value_zat,
                format: u8::try_from(output.format).map_err(|_| {
                    WalletWireDecodeError::Overflow {
                        field: "compact_post_quantum_output.format",
                        target: "u8",
                    }
                })?,
                scheme: u8::try_from(output.scheme).map_err(|_| {
                    WalletWireDecodeError::Overflow {
                        field: "compact_post_quantum_output.scheme",
                        target: "u8",
                    }
                })?,
                commitment: fixed_bytes(
                    "compact_post_quantum_output.commitment",
                    output.commitment,
                )?,
            })
        })
        .collect()
}

fn compact_transaction_data_message_for_pools(
    scan_data: &CompactTransactionData,
    pools: &[CompactPool],
) -> chain::CompactTransactionData {
    let includes = |pool| pools.is_empty() || pools.contains(&pool);
    chain::CompactTransactionData {
        fee_zat: scan_data.fee_zat,
        sapling_spends: map_if(
            &scan_data.sapling_spends,
            includes(CompactPool::Sapling),
            |spend| chain::CompactSaplingSpend {
                nullifier: spend.nullifier.to_vec(),
            },
        ),
        sapling_outputs: map_if(
            &scan_data.sapling_outputs,
            includes(CompactPool::Sapling),
            |output| chain::CompactSaplingOutput {
                commitment: output.commitment.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            },
        ),
        orchard_actions: map_if(
            &scan_data.orchard_actions,
            includes(CompactPool::Orchard),
            compact_action_message,
        ),
        ironwood_actions: map_if(
            &scan_data.ironwood_actions,
            includes(CompactPool::Ironwood),
            compact_action_message,
        ),
        transparent_inputs: compact_transparent_input_messages(
            &scan_data.transparent_inputs,
            includes(CompactPool::Transparent),
        ),
        transparent_outputs: map_if(
            &scan_data.transparent_outputs,
            includes(CompactPool::Transparent),
            |output| chain::CompactTransparentOutput {
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key.clone(),
            },
        ),
        post_quantum_inputs: compact_transparent_input_messages(
            &scan_data.post_quantum_inputs,
            pools.is_empty(),
        ),
        post_quantum_outputs: map_if(
            &scan_data.post_quantum_outputs,
            pools.is_empty(),
            |output| chain::CompactPostQuantumOutput {
                value_zat: output.value_zat,
                format: u32::from(output.format),
                scheme: u32::from(output.scheme),
                commitment: output.commitment.to_vec(),
            },
        ),
    }
}

/// Decodes and validates structured scan data.
pub fn compact_transaction_data_from_message(
    message: chain::CompactTransactionData,
) -> Result<CompactTransactionData, WalletWireDecodeError> {
    Ok(CompactTransactionData {
        fee_zat: message.fee_zat,
        sapling_spends: message
            .sapling_spends
            .into_iter()
            .map(|spend| {
                Ok(CompactSaplingSpend {
                    nullifier: fixed_bytes("compact_sapling_spend.nullifier", spend.nullifier)?,
                })
            })
            .collect::<Result<Vec<_>, WalletWireDecodeError>>()?,
        sapling_outputs: message
            .sapling_outputs
            .into_iter()
            .map(|output| {
                Ok(CompactSaplingOutput {
                    commitment: fixed_bytes(
                        "compact_sapling_output.commitment",
                        output.commitment,
                    )?,
                    ephemeral_key: fixed_bytes(
                        "compact_sapling_output.ephemeral_key",
                        output.ephemeral_key,
                    )?,
                    ciphertext: fixed_bytes(
                        "compact_sapling_output.ciphertext",
                        output.ciphertext,
                    )?,
                })
            })
            .collect::<Result<Vec<_>, WalletWireDecodeError>>()?,
        orchard_actions: compact_actions_from_messages(
            ActionFieldPaths {
                nullifier: "compact_transaction_data.orchard_actions.nullifier",
                commitment: "compact_transaction_data.orchard_actions.commitment",
                ephemeral_key: "compact_transaction_data.orchard_actions.ephemeral_key",
                ciphertext: "compact_transaction_data.orchard_actions.ciphertext",
            },
            message.orchard_actions,
        )?,
        ironwood_actions: compact_actions_from_messages(
            ActionFieldPaths {
                nullifier: "compact_transaction_data.ironwood_actions.nullifier",
                commitment: "compact_transaction_data.ironwood_actions.commitment",
                ephemeral_key: "compact_transaction_data.ironwood_actions.ephemeral_key",
                ciphertext: "compact_transaction_data.ironwood_actions.ciphertext",
            },
            message.ironwood_actions,
        )?,
        transparent_inputs: compact_transparent_inputs_from_messages(
            "compact_transparent_input.previous_transaction_id",
            message.transparent_inputs,
        )?,
        transparent_outputs: message
            .transparent_outputs
            .into_iter()
            .map(|output| CompactTransparentOutput {
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key,
            })
            .collect(),
        post_quantum_inputs: compact_transparent_inputs_from_messages(
            "compact_post_quantum_input.previous_transaction_id",
            message.post_quantum_inputs,
        )?,
        post_quantum_outputs: compact_post_quantum_outputs_from_messages(
            message.post_quantum_outputs,
        )?,
    })
}

/// Encodes a canonical mempool entry.
///
/// An opaque entry omits `compact_transaction_data` and carries no transparent
/// outputs or spends.
#[must_use]
pub fn mempool_entry_message(entry: &MempoolEntry) -> chain::MempoolEntry {
    let decoded = entry.decoded();
    chain::MempoolEntry {
        transaction_id: encode_rpc_transaction_id_hex(entry.transaction_id()),
        auth_digest: entry
            .auth_digest()
            .map_or_default(encode_rpc_auth_digest_hex),
        raw_transaction_bytes: entry.raw_transaction_bytes().as_slice().to_vec(),
        compact_transaction_data: decoded
            .map(|decoded| compact_transaction_data_message(decoded.compact_transaction_data())),
        first_seen_unix_millis: entry.first_seen_unix_millis().value(),
        first_seen_chain_epoch: Some(chain_epoch_message(entry.first_seen_chain_epoch())),
        transparent_outputs: decoded.map_or_default(|decoded| {
            decoded
                .transparent_outputs()
                .iter()
                .map(transparent_mempool_output_message)
                .collect()
        }),
        transparent_spends: decoded.map_or_default(|decoded| {
            decoded
                .transparent_spends()
                .iter()
                .map(transparent_mempool_spend_message)
                .collect()
        }),
    }
}

/// Decodes a canonical mempool entry and rejects contradictory derived indexes.
///
/// The script outputs and spends must match `compact_transaction_data`, and
/// the post-quantum ones must follow them. When `compact_transaction_data`
/// populates `post_quantum_inputs` or `post_quantum_outputs`, those fields must
/// also agree with the indexed post-quantum spends and outputs. A message
/// without `compact_transaction_data` decodes as an opaque entry and must carry
/// no transparent outputs or spends.
pub fn mempool_entry_from_message(
    message: chain::MempoolEntry,
) -> Result<MempoolEntry, WalletWireDecodeError> {
    let transaction_id =
        decode_transaction_id("mempool_entry.transaction_id", &message.transaction_id)?;
    let auth_digest = if message.auth_digest.is_empty() {
        None
    } else {
        Some(decode_auth_digest(
            "mempool_entry.auth_digest",
            &message.auth_digest,
        )?)
    };
    let post_quantum = post_quantum_mempool_facts_from_message(&message)?;
    let observation = MempoolObservation {
        first_seen_unix_millis: UnixTimestampMillis::new(message.first_seen_unix_millis),
        first_seen_chain_epoch: chain_epoch_from_message(message.first_seen_chain_epoch.ok_or(
            WalletWireDecodeError::MissingField {
                field: "mempool_entry.first_seen_chain_epoch",
            },
        )?)?,
    };
    let raw_transaction_bytes = RawTransactionBytes::new(message.raw_transaction_bytes);
    let entry = match message.compact_transaction_data {
        Some(compact_transaction_data) => {
            let compact_transaction_data =
                compact_transaction_data_from_message(compact_transaction_data)?;
            if !compact_pq_matches_facts(&compact_transaction_data, &post_quantum) {
                return Err(WalletWireDecodeError::InconsistentMempoolIndexes);
            }
            MempoolEntry::new(
                transaction_id,
                auth_digest,
                raw_transaction_bytes,
                MempoolTransactionData {
                    compact_transaction_data,
                    post_quantum,
                },
                observation,
            )
            .map_err(|_| WalletWireDecodeError::Overflow {
                field: "mempool_entry.compact_transaction_data.transparent_outputs",
                target: "u32 output index",
            })?
        }
        None => MempoolEntry::opaque(
            transaction_id,
            auth_digest,
            raw_transaction_bytes,
            observation,
        ),
    };
    let derived = mempool_entry_message(&entry);
    if derived.transparent_outputs != message.transparent_outputs
        || derived.transparent_spends != message.transparent_spends
    {
        return Err(WalletWireDecodeError::InconsistentMempoolIndexes);
    }
    Ok(entry)
}

fn compact_pq_matches_facts(
    compact: &CompactTransactionData,
    facts: &PostQuantumTransparentFacts,
) -> bool {
    let inputs_match = compact.post_quantum_inputs.is_empty()
        || (compact.post_quantum_inputs.len() == facts.spent_outpoints.len()
            && compact
                .post_quantum_inputs
                .iter()
                .zip(&facts.spent_outpoints)
                .all(|(input, outpoint)| {
                    input.previous_transaction_id == outpoint.transaction_id
                        && input.previous_output_index == outpoint.output_index
                }));
    let outputs_match = compact.post_quantum_outputs.is_empty()
        || (compact.post_quantum_outputs.len() == facts.outputs.len()
            && compact.post_quantum_outputs.iter().zip(&facts.outputs).all(
                |(compact_out, fact_out)| {
                    compact_out.value_zat == fact_out.value_zat
                        && compact_out.format == fact_out.format
                        && compact_out.scheme == fact_out.scheme
                        && compact_out.commitment == fact_out.commitment
                },
            ));
    inputs_match && outputs_match
}

/// Reads the post-quantum outputs and spends a mempool entry message lists,
/// which its compact transaction data has no field for.
fn post_quantum_mempool_facts_from_message(
    message: &chain::MempoolEntry,
) -> Result<PostQuantumTransparentFacts, WalletWireDecodeError> {
    use chain::transparent_mempool_output::Lock;

    let outputs = message
        .transparent_outputs
        .iter()
        .filter_map(|output| match &output.lock {
            Some(Lock::PostQuantum(lock)) => Some((output.value_zat, lock)),
            Some(Lock::ScriptPubKey(_)) | None => None,
        })
        .map(|(value_zat, lock)| {
            let (format, scheme, commitment) = post_quantum_lock_from_message(
                lock,
                [
                    "mempool_entry.transparent_outputs.post_quantum.format",
                    "mempool_entry.transparent_outputs.post_quantum.scheme",
                    "mempool_entry.transparent_outputs.post_quantum.commitment",
                ],
            )?;
            Ok(PostQuantumOutput {
                value_zat,
                format,
                scheme,
                commitment,
            })
        })
        .collect::<Result<Vec<_>, WalletWireDecodeError>>()?;
    let spent_outpoints = message
        .transparent_spends
        .iter()
        .filter(|spend| spend.post_quantum_input)
        .map(|spend| {
            let outpoint =
                spend
                    .spent_outpoint
                    .as_ref()
                    .ok_or(WalletWireDecodeError::MissingField {
                        field: "mempool_entry.transparent_spends.spent_outpoint",
                    })?;
            outpoint_from_message(
                "mempool_entry.transparent_spends.spent_outpoint.transaction_id",
                outpoint,
            )
        })
        .collect::<Result<Vec<_>, WalletWireDecodeError>>()?;
    Ok(PostQuantumTransparentFacts {
        outputs,
        spent_outpoints,
    })
}

/// Reads a post-quantum lock's format, scheme, and commitment, naming
/// `fields` in that order on failure.
fn post_quantum_lock_from_message(
    lock: &chain::PostQuantumLock,
    fields: [&'static str; 3],
) -> Result<(u8, u8, [u8; 32]), WalletWireDecodeError> {
    let [format_field, scheme_field, commitment_field] = fields;
    let byte = |field: &'static str, number: u32| {
        u8::try_from(number).map_err(|_| WalletWireDecodeError::Overflow {
            field,
            target: "u8",
        })
    };
    Ok((
        byte(format_field, lock.format)?,
        byte(scheme_field, lock.scheme)?,
        fixed_bytes(commitment_field, lock.commitment.clone())?,
    ))
}

/// Encodes a chain epoch for wallet messages.
#[must_use]
pub fn chain_epoch_message(epoch: ChainEpoch) -> chain::ChainEpoch {
    chain::ChainEpoch {
        chain_epoch_id: epoch.id.value(),
        network_name: encode_zinder_native_chain_name(epoch.network).to_owned(),
        visible_tip: Some(chain::BlockTip {
            height: epoch.visible_tip_height.value(),
            hash: encode_rpc_block_hash_hex(epoch.visible_tip_hash),
        }),
        settled_tip: Some(chain::BlockTip {
            height: epoch.settled_tip_height.value(),
            hash: encode_rpc_block_hash_hex(epoch.settled_tip_hash),
        }),
        artifact_schema_version: u32::from(epoch.artifact_schema_version.value()),
        sapling_commitment_tree_size: epoch.tip_metadata.sapling_commitment_tree_size,
        orchard_commitment_tree_size: epoch.tip_metadata.orchard_commitment_tree_size,
        ironwood_commitment_tree_size: epoch.tip_metadata.ironwood_commitment_tree_size,
        created_at_millis: epoch.created_at.value(),
    }
}

/// Encodes a visible-tip pin as the `at_visible_tip` of a wallet request.
#[must_use]
pub fn visible_tip_pin_message(pin: VisibleTipPin) -> chain::BlockTip {
    chain::BlockTip {
        height: pin.visible_tip_height.value(),
        hash: encode_rpc_block_hash_hex(pin.visible_tip_hash),
    }
}

/// Decodes the `at_visible_tip` of a wallet request.
pub fn visible_tip_pin_from_message(
    message: &chain::BlockTip,
) -> Result<VisibleTipPin, WalletWireDecodeError> {
    Ok(VisibleTipPin::new(
        BlockHeight::new(message.height),
        decode_block_hash("at_visible_tip.hash", &message.hash)?,
    ))
}

/// Decodes a chain epoch from a wallet message.
pub fn chain_epoch_from_message(
    message: chain::ChainEpoch,
) -> Result<ChainEpoch, WalletWireDecodeError> {
    let visible = message
        .visible_tip
        .ok_or(WalletWireDecodeError::MissingField {
            field: "chain_epoch.visible_tip",
        })?;
    let settled = message
        .settled_tip
        .ok_or(WalletWireDecodeError::MissingField {
            field: "chain_epoch.settled_tip",
        })?;
    let visible_tip_hash = decode_block_hash("chain_epoch.visible_tip.hash", &visible.hash)?;
    let settled_tip_hash = decode_block_hash("chain_epoch.settled_tip.hash", &settled.hash)?;
    if settled.height > visible.height
        || (settled.height == visible.height && settled_tip_hash != visible_tip_hash)
    {
        return Err(WalletWireDecodeError::InvalidChainEpoch);
    }
    Ok(ChainEpoch {
        id: ChainEpochId::new(message.chain_epoch_id),
        network: decode_zinder_native_chain_name(&message.network_name).map_err(|_| {
            WalletWireDecodeError::UnknownNetwork {
                field: "chain_epoch.network_name",
                network_name: message.network_name,
            }
        })?,
        visible_tip_height: BlockHeight::new(visible.height),
        visible_tip_hash,
        settled_tip_height: BlockHeight::new(settled.height),
        settled_tip_hash,
        artifact_schema_version: ArtifactSchemaVersion::new(
            u16::try_from(message.artifact_schema_version).map_err(|_| {
                WalletWireDecodeError::Overflow {
                    field: "chain_epoch.artifact_schema_version",
                    target: "u16",
                }
            })?,
        ),
        tip_metadata: ChainTipMetadata::new(
            message.sapling_commitment_tree_size,
            message.orchard_commitment_tree_size,
            message.ironwood_commitment_tree_size,
        ),
        created_at: UnixTimestampMillis::new(message.created_at_millis),
    })
}

fn compact_action_message(action: &CompactShieldedAction) -> chain::CompactShieldedAction {
    chain::CompactShieldedAction {
        nullifier: action.nullifier.to_vec(),
        commitment: action.commitment.to_vec(),
        ephemeral_key: action.ephemeral_key.to_vec(),
        ciphertext: action.ciphertext.to_vec(),
    }
}

/// Encodes a transparent outpoint for the native wallet protocol.
#[must_use]
pub fn outpoint_message(outpoint: &TransparentOutPoint) -> chain::OutPoint {
    chain::OutPoint {
        transaction_id: encode_rpc_transaction_id_hex(outpoint.transaction_id),
        output_index: outpoint.output_index,
    }
}

/// Decodes a transparent outpoint from the native wallet protocol.
///
/// `field` names the message path reported when the transaction id is not
/// RPC-form hex.
pub fn outpoint_from_message(
    field: &'static str,
    message: &chain::OutPoint,
) -> Result<TransparentOutPoint, WalletWireDecodeError> {
    Ok(TransparentOutPoint::new(
        decode_transaction_id(field, &message.transaction_id)?,
        message.output_index,
    ))
}

/// Encodes a post-quantum lock for the native wallet protocol.
#[must_use]
pub fn post_quantum_lock_message(
    format: u8,
    scheme: u8,
    commitment: &[u8; 32],
) -> chain::PostQuantumLock {
    chain::PostQuantumLock {
        format: u32::from(format),
        scheme: u32::from(scheme),
        commitment: commitment.to_vec(),
    }
}

/// Encodes one unspent transparent output as a native
/// `TransparentUnspentOutput`.
#[must_use]
pub fn transparent_unspent_output_message(
    output: &TransparentUnspentOutput,
) -> wallet::TransparentUnspentOutput {
    use wallet::transparent_unspent_output::Lock;

    let lock = match &output.lock {
        TransparentLock::Script { script_pub_key, .. } => {
            Lock::ScriptPubKey(script_pub_key.clone())
        }
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => Lock::PostQuantum(post_quantum_lock_message(*format, *scheme, commitment)),
    };
    wallet::TransparentUnspentOutput {
        lock_hash: encode_transparent_lock_hash(output.lock_hash()).to_vec(),
        lock: Some(lock),
        outpoint: Some(outpoint_message(&output.outpoint)),
        value_zat: output.value_zat,
        block_height: output.block_height.value(),
        block_hash: encode_rpc_block_hash_hex(output.block_hash),
        tx_index_in_block: output.tx_index_in_block,
    }
}

/// Decodes one native `TransparentUnspentOutput`.
///
/// `tx_index_in_block` keeps its presence for script and post-quantum outputs
/// alike: an absent field decodes to `None`, never to position 0.
///
/// # Errors
///
/// Returns [`WalletWireDecodeError`] when the outpoint or lock is missing, a
/// hash or commitment has the wrong length or encoding, a post-quantum field
/// does not fit a byte, or the lock hash is not the hash of the lock.
pub fn transparent_unspent_output_from_message(
    message: wallet::TransparentUnspentOutput,
) -> Result<TransparentUnspentOutput, WalletWireDecodeError> {
    use wallet::transparent_unspent_output::Lock;

    let lock_hash = TransparentLockHash::from_bytes(fixed_bytes(
        "transparent_unspent_output.lock_hash",
        message.lock_hash,
    )?);
    let lock = match message.lock.ok_or(WalletWireDecodeError::MissingField {
        field: "transparent_unspent_output.lock",
    })? {
        Lock::ScriptPubKey(script_pub_key) => TransparentLock::script(script_pub_key),
        Lock::PostQuantum(post_quantum) => {
            let (format, scheme, commitment) = post_quantum_lock_from_message(
                &post_quantum,
                [
                    "transparent_unspent_output.post_quantum.format",
                    "transparent_unspent_output.post_quantum.scheme",
                    "transparent_unspent_output.post_quantum.commitment",
                ],
            )?;
            TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            }
        }
    };
    if lock.lock_hash() != lock_hash {
        return Err(WalletWireDecodeError::LockHashMismatch {
            field: "transparent_unspent_output.lock_hash",
        });
    }
    let outpoint = message
        .outpoint
        .as_ref()
        .ok_or(WalletWireDecodeError::MissingField {
            field: "transparent_unspent_output.outpoint",
        })?;
    Ok(TransparentUnspentOutput {
        tx_index_in_block: message.tx_index_in_block,
        ..TransparentUnspentOutput::with_lock(
            lock,
            outpoint_from_message(
                "transparent_unspent_output.outpoint.transaction_id",
                outpoint,
            )?,
            message.value_zat,
            BlockHeight::new(message.block_height),
            decode_block_hash("transparent_unspent_output.block_hash", &message.block_hash)?,
        )
    })
}

/// Encodes one outpoint and its spend status as a native
/// `TransparentOutpointSpendStatus` response entry.
#[must_use]
pub fn transparent_outpoint_spend_status_entry_message(
    outpoint: &TransparentOutPoint,
    status: TransparentOutpointSpendStatus,
) -> wallet::TransparentOutpointSpendStatusEntry {
    use wallet::transparent_outpoint_spend_status_entry::Status;

    let status = match status {
        TransparentOutpointSpendStatus::Unspent => {
            Status::Unspent(wallet::TransparentOutpointUnspent {})
        }
        TransparentOutpointSpendStatus::SpentBy {
            transaction_id,
            input_kind,
            input_index,
            block,
        } => Status::SpentBy(wallet::TransparentOutpointSpentBy {
            spending_transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            input_index,
            block: Some(chain::BlockId {
                height: block.height.value(),
                block_hash: encode_rpc_block_hash_hex(block.hash),
            }),
            post_quantum_input: input_kind == TransparentInputKind::PostQuantum,
        }),
        TransparentOutpointSpendStatus::NotFound => {
            Status::NotFound(wallet::TransparentOutpointNotFound {})
        }
    };
    wallet::TransparentOutpointSpendStatusEntry {
        outpoint: Some(outpoint_message(outpoint)),
        status: Some(status),
    }
}

/// Decodes one native `TransparentOutpointSpendStatus` response entry into
/// its outpoint and spend status.
pub fn transparent_outpoint_spend_status_entry_from_message(
    entry: &wallet::TransparentOutpointSpendStatusEntry,
) -> Result<(TransparentOutPoint, TransparentOutpointSpendStatus), WalletWireDecodeError> {
    use wallet::transparent_outpoint_spend_status_entry::Status;

    let outpoint = entry
        .outpoint
        .as_ref()
        .ok_or(WalletWireDecodeError::MissingField {
            field: "entries.outpoint",
        })?;
    let outpoint = outpoint_from_message("entries.outpoint.transaction_id", outpoint)?;
    let status = match entry
        .status
        .as_ref()
        .ok_or(WalletWireDecodeError::MissingField {
            field: "entries.status",
        })? {
        Status::Unspent(_) => TransparentOutpointSpendStatus::Unspent,
        Status::SpentBy(spent_by) => {
            let block = spent_by
                .block
                .as_ref()
                .ok_or(WalletWireDecodeError::MissingField {
                    field: "entries.spent_by.block",
                })?;
            TransparentOutpointSpendStatus::SpentBy {
                transaction_id: decode_transaction_id(
                    "entries.spent_by.spending_transaction_id",
                    &spent_by.spending_transaction_id,
                )?,
                input_kind: if spent_by.post_quantum_input {
                    TransparentInputKind::PostQuantum
                } else {
                    TransparentInputKind::Script
                },
                input_index: spent_by.input_index,
                block: BlockId::new(
                    BlockHeight::new(block.height),
                    decode_block_hash("entries.spent_by.block.block_hash", &block.block_hash)?,
                ),
            }
        }
        Status::NotFound(_) => TransparentOutpointSpendStatus::NotFound,
    };
    Ok((outpoint, status))
}

fn transparent_mempool_output_message(
    output: &TransparentMempoolOutput,
) -> chain::TransparentMempoolOutput {
    use chain::transparent_mempool_output::Lock;

    let lock = match &output.lock {
        TransparentLock::Script { script_pub_key, .. } => {
            Lock::ScriptPubKey(script_pub_key.clone())
        }
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => Lock::PostQuantum(post_quantum_lock_message(*format, *scheme, commitment)),
    };
    chain::TransparentMempoolOutput {
        lock_hash: encode_transparent_lock_hash(output.lock_hash()).to_vec(),
        lock: Some(lock),
        outpoint: Some(outpoint_message(&output.outpoint)),
        value_zat: output.value_zat,
    }
}

fn transparent_mempool_spend_message(
    spend: &TransparentMempoolSpend,
) -> chain::TransparentMempoolSpend {
    chain::TransparentMempoolSpend {
        spent_outpoint: Some(outpoint_message(&spend.spent_outpoint)),
        spending_transaction_id: encode_rpc_transaction_id_hex(spend.spending_transaction_id),
        post_quantum_input: spend.input_kind == TransparentInputKind::PostQuantum,
    }
}

fn compact_actions_from_messages(
    fields: ActionFieldPaths,
    actions: Vec<chain::CompactShieldedAction>,
) -> Result<Vec<CompactShieldedAction>, WalletWireDecodeError> {
    actions
        .into_iter()
        .map(|action| {
            Ok(CompactShieldedAction {
                nullifier: fixed_bytes(fields.nullifier, action.nullifier)?,
                commitment: fixed_bytes(fields.commitment, action.commitment)?,
                ephemeral_key: fixed_bytes(fields.ephemeral_key, action.ephemeral_key)?,
                ciphertext: fixed_bytes(fields.ciphertext, action.ciphertext)?,
            })
        })
        .collect()
}

#[derive(Clone, Copy)]
struct ActionFieldPaths {
    nullifier: &'static str,
    commitment: &'static str,
    ephemeral_key: &'static str,
    ciphertext: &'static str,
}

fn fixed_bytes<const N: usize>(
    field: &'static str,
    bytes: Vec<u8>,
) -> Result<[u8; N], WalletWireDecodeError> {
    let actual = bytes.len();
    bytes
        .try_into()
        .map_err(|_| WalletWireDecodeError::WrongLength {
            field,
            expected: N,
            actual,
        })
}

fn decode_block_hash(
    field: &'static str,
    encoded: &str,
) -> Result<BlockHash, WalletWireDecodeError> {
    decode_rpc_block_hash_hex(encoded).map_err(|error| WalletWireDecodeError::InvalidRpcHex {
        field,
        reason: error.to_string(),
    })
}

fn decode_transaction_id(
    field: &'static str,
    encoded: &str,
) -> Result<TransactionId, WalletWireDecodeError> {
    decode_rpc_transaction_id_hex(encoded).map_err(|error| WalletWireDecodeError::InvalidRpcHex {
        field,
        reason: error.to_string(),
    })
}

fn decode_auth_digest(
    field: &'static str,
    encoded: &str,
) -> Result<AuthDigest, WalletWireDecodeError> {
    decode_rpc_auth_digest_hex(encoded).map_err(|error| WalletWireDecodeError::InvalidRpcHex {
        field,
        reason: error.to_string(),
    })
}

/// Encodes a compact scan pool for a native request.
#[must_use]
pub const fn compact_pool_message(pool: CompactPool) -> chain::CompactPool {
    match pool {
        CompactPool::Sapling => chain::CompactPool::Sapling,
        CompactPool::Orchard => chain::CompactPool::Orchard,
        CompactPool::Ironwood => chain::CompactPool::Ironwood,
        CompactPool::Transparent => chain::CompactPool::Transparent,
    }
}

/// Decodes a compact scan pool. Unspecified and unrecognized values return `None`.
#[must_use]
pub fn compact_pool_from_message(pool: i32) -> Option<CompactPool> {
    match chain::CompactPool::try_from(pool).ok()? {
        chain::CompactPool::Sapling => Some(CompactPool::Sapling),
        chain::CompactPool::Orchard => Some(CompactPool::Orchard),
        chain::CompactPool::Ironwood => Some(CompactPool::Ironwood),
        chain::CompactPool::Transparent => Some(CompactPool::Transparent),
        chain::CompactPool::Unspecified => None,
    }
}

/// Encodes a verified node's recommended marginal fee.
#[must_use]
pub const fn standard_fee_message(fee: StandardFee) -> chain::StandardFeeResponse {
    chain::StandardFeeResponse {
        fee_zat: fee.fee_zat(),
        estimator_version: fee.estimator_version(),
    }
}

/// Decodes a marginal fee. A zero fee is invalid.
#[must_use]
pub const fn standard_fee_from_message(message: chain::StandardFeeResponse) -> Option<StandardFee> {
    StandardFee::new(message.fee_zat, message.estimator_version)
}

/// Encodes a canonical block's selected shielded nullifiers.
#[must_use]
pub fn compact_block_nullifiers_message(
    block: &CompactBlockNullifiers,
) -> chain::CompactBlockNullifiers {
    chain::CompactBlockNullifiers {
        height: block.height.value(),
        block_hash: encode_rpc_block_hash_hex(block.block_hash),
        previous_block_hash: encode_rpc_block_hash_hex(block.previous_block_hash),
        time: block.time,
        transactions: block
            .transactions
            .iter()
            .map(|tx| chain::CompactTransactionNullifiers {
                index: tx.index,
                transaction_id: encode_internal_transaction_id(tx.transaction_id).to_vec(),
                sapling_nullifiers: tx.sapling_nullifiers.iter().map(|nf| nf.to_vec()).collect(),
                orchard_nullifiers: tx.orchard_nullifiers.iter().map(|nf| nf.to_vec()).collect(),
                ironwood_nullifiers: tx
                    .ironwood_nullifiers
                    .iter()
                    .map(|nf| nf.to_vec())
                    .collect(),
            })
            .collect(),
    }
}

/// Decodes a canonical block's selected shielded nullifiers.
pub fn compact_block_nullifiers_from_message(
    block: chain::CompactBlockNullifiers,
) -> Result<CompactBlockNullifiers, WalletWireDecodeError> {
    let transactions = block
        .transactions
        .into_iter()
        .map(|tx| {
            Ok(CompactTransactionNullifiers {
                index: tx.index,
                transaction_id: TransactionId::from_bytes(fixed_bytes(
                    "nullifiers.transaction_id",
                    tx.transaction_id,
                )?),
                sapling_nullifiers: decode_nullifiers(
                    "nullifiers.sapling_nullifiers",
                    tx.sapling_nullifiers,
                )?,
                orchard_nullifiers: decode_nullifiers(
                    "nullifiers.orchard_nullifiers",
                    tx.orchard_nullifiers,
                )?,
                ironwood_nullifiers: decode_nullifiers(
                    "nullifiers.ironwood_nullifiers",
                    tx.ironwood_nullifiers,
                )?,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if transactions
        .windows(2)
        .any(|pair| pair[0].index >= pair[1].index)
    {
        return Err(WalletWireDecodeError::InvalidCompactTransactionOrder);
    }
    Ok(CompactBlockNullifiers {
        height: BlockHeight::new(block.height),
        block_hash: decode_block_hash("nullifiers.block_hash", &block.block_hash)?,
        previous_block_hash: decode_block_hash(
            "nullifiers.previous_block_hash",
            &block.previous_block_hash,
        )?,
        time: block.time,
        transactions,
    })
}

fn decode_nullifiers(
    field: &'static str,
    nullifiers: Vec<Vec<u8>>,
) -> Result<Vec<[u8; 32]>, WalletWireDecodeError> {
    nullifiers
        .into_iter()
        .map(|nf| fixed_bytes(field, nf))
        .collect()
}

/// Decodes a stored nullifier projection from a canonical shielded block segment.
///
/// `encoded` is the protobuf payload without the gRPC length prefix.
pub fn decode_projected_block_nullifiers(
    encoded: &[u8],
) -> Result<CompactBlockNullifiers, WalletWireDecodeError> {
    let block = crate::compat::lightwalletd::CompactBlock::decode(encoded).map_err(|_| {
        WalletWireDecodeError::MalformedMessage {
            field: "projected_block_nullifiers",
        }
    })?;
    if block
        .vtx
        .windows(2)
        .any(|pair| pair[0].index >= pair[1].index)
    {
        return Err(WalletWireDecodeError::InvalidCompactTransactionOrder);
    }
    let mut transactions = Vec::with_capacity(block.vtx.len());
    for tx in block.vtx {
        if tx.spends.is_empty() && tx.actions.is_empty() && tx.ironwood_actions.is_empty() {
            continue;
        }
        transactions.push(CompactTransactionNullifiers {
            index: tx.index,
            transaction_id: TransactionId::from_bytes(fixed_bytes(
                "nullifiers.transaction_id",
                tx.txid,
            )?),
            sapling_nullifiers: decode_nullifiers(
                "nullifiers.sapling_nullifiers",
                tx.spends.into_iter().map(|spend| spend.nf).collect(),
            )?,
            orchard_nullifiers: decode_nullifiers(
                "nullifiers.orchard_nullifiers",
                tx.actions
                    .into_iter()
                    .map(|action| action.nullifier)
                    .collect(),
            )?,
            ironwood_nullifiers: decode_nullifiers(
                "nullifiers.ironwood_nullifiers",
                tx.ironwood_actions
                    .into_iter()
                    .map(|action| action.nullifier)
                    .collect(),
            )?,
        });
    }
    Ok(CompactBlockNullifiers {
        height: BlockHeight::new(u32::try_from(block.height).map_err(|_| {
            WalletWireDecodeError::Overflow {
                field: "nullifiers.height",
                target: "u32",
            }
        })?),
        block_hash: BlockHash::from_bytes(fixed_bytes("nullifiers.block_hash", block.hash)?),
        previous_block_hash: BlockHash::from_bytes(fixed_bytes(
            "nullifiers.previous_block_hash",
            block.prev_hash,
        )?),
        time: block.time,
        transactions,
    })
}
