//! Protobuf codec for persisted mempool event envelopes.
//!
//! A mempool entry record embeds its first-seen chain epoch, its structured
//! compact transaction data, and a version 7 transaction's post-quantum
//! outputs and spends, so this module also owns those sub-record codecs.

use prost::Message;
use zinder_core::{
    AuthDigest, BlockHash, BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransactionData,
    CompactTransparentInput, CompactTransparentOutput, MempoolEntry, MempoolEvictionReason,
    MempoolTransactionData, Network, PostQuantumOutput, PostQuantumTransparentFacts,
    RawTransactionBytes, TransactionId, TransparentOutPoint, UnixTimestampMillis,
};

use crate::{
    ArtifactFamily, CURRENT_ARTIFACT_SCHEMA_VERSION, CanonicalStoreError, MempoolEvent,
    MempoolEventEnvelope, StoreError, StreamCursorTokenV1,
};

use super::StoreKey;

/// Encodes a [`MempoolEventEnvelope`] into canonical protobuf bytes.
pub fn encode_mempool_event_envelope(
    event_envelope: &MempoolEventEnvelope,
) -> Result<Vec<u8>, CanonicalStoreError> {
    Ok(MempoolEventEnvelopeRecord {
        event_sequence: event_envelope.event_sequence,
        source_observed_unix_millis: event_envelope.source_observed_unix_millis,
        event: Some(
            mempool_event_record(&event_envelope.event)
                .map_err(|err| store_err_to_canonical(&err))?,
        ),
    }
    .encode_to_vec())
}

/// Decodes a [`MempoolEventEnvelope`] stored at `event_sequence`.
pub fn decode_mempool_event_envelope_for_sequence(
    event_sequence: u64,
    record_bytes: &[u8],
    network: Network,
    cursor_auth_key: [u8; 32],
) -> Result<MempoolEventEnvelope, CanonicalStoreError> {
    let key = StoreKey::mempool_event(event_sequence);
    decode_mempool_event_envelope(&key, record_bytes, network, cursor_auth_key)
        .map_err(|err| store_err_to_canonical(&err))
}

fn store_err_to_canonical(error: &StoreError) -> CanonicalStoreError {
    CanonicalStoreError::MempoolEventLogInvalid {
        reason: error.to_string(),
    }
}

pub(crate) fn decode_mempool_event_envelope(
    key: &StoreKey,
    record_bytes: &[u8],
    network: Network,
    cursor_auth_key: [u8; 32],
) -> Result<MempoolEventEnvelope, StoreError> {
    let record = MempoolEventEnvelopeRecord::decode(record_bytes).map_err(|_| {
        StoreError::ArtifactCorrupt {
            family: ArtifactFamily::MempoolEvent,
            key: key.clone().into(),
            reason: "mempool event envelope record is not valid protobuf",
        }
    })?;
    let event_record = record.event.ok_or_else(|| StoreError::ArtifactCorrupt {
        family: ArtifactFamily::MempoolEvent,
        key: key.clone().into(),
        reason: "mempool event envelope is missing event",
    })?;
    let event = decode_mempool_event_record(key, event_record)?;
    let cursor = StreamCursorTokenV1::mempool_event(
        network,
        record.event_sequence,
        event.transaction_id(),
        cursor_auth_key,
    )
    .map_err(|_| StoreError::ArtifactCorrupt {
        family: ArtifactFamily::MempoolEvent,
        key: key.clone().into(),
        reason: "mempool event cursor could not be reconstructed",
    })?;

    Ok(MempoolEventEnvelope {
        cursor,
        event_sequence: record.event_sequence,
        source_observed_unix_millis: record.source_observed_unix_millis,
        event,
    })
}

/// Kind discriminator of a persisted mempool event record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MempoolEventKind {
    Added,
    Invalidated,
    Mined,
}

impl MempoolEventKind {
    const fn from_kind(kind: u32) -> Option<Self> {
        match kind {
            MEMPOOL_EVENT_KIND_ADDED => Some(Self::Added),
            MEMPOOL_EVENT_KIND_INVALIDATED => Some(Self::Invalidated),
            MEMPOOL_EVENT_KIND_MINED => Some(Self::Mined),
            _ => None,
        }
    }
}

fn mempool_event_record(event: &MempoolEvent) -> Result<MempoolEventRecord, StoreError> {
    Ok(match event {
        MempoolEvent::Added { entry } => MempoolEventRecord {
            event_kind: MEMPOOL_EVENT_KIND_ADDED,
            added: Some(mempool_entry_record(entry)),
            invalidated: None,
            mined: None,
        },
        MempoolEvent::Invalidated {
            transaction_id,
            reason,
        } => MempoolEventRecord {
            event_kind: MEMPOOL_EVENT_KIND_INVALIDATED,
            added: None,
            invalidated: Some(MempoolInvalidatedRecord {
                transaction_id: transaction_id.as_bytes().to_vec(),
                reason_id: mempool_eviction_reason_id(*reason)?,
            }),
            mined: None,
        },
        MempoolEvent::Mined {
            transaction_id,
            mined_height,
            block_hash,
        } => MempoolEventRecord {
            event_kind: MEMPOOL_EVENT_KIND_MINED,
            added: None,
            invalidated: None,
            mined: Some(MempoolMinedRecord {
                transaction_id: transaction_id.as_bytes().to_vec(),
                mined_height: mined_height.value(),
                block_hash: block_hash.as_bytes().to_vec(),
            }),
        },
        // The Rust enum is `#[non_exhaustive]`; future variants force a
        // build error in this match because the encoder is not behind
        // `unreachable_patterns`.
    })
}

fn decode_mempool_event_record(
    key: &StoreKey,
    record: MempoolEventRecord,
) -> Result<MempoolEvent, StoreError> {
    match MempoolEventKind::from_kind(record.event_kind).ok_or_else(|| {
        StoreError::ArtifactCorrupt {
            family: ArtifactFamily::MempoolEvent,
            key: key.clone().into(),
            reason: "mempool event kind is unknown",
        }
    })? {
        MempoolEventKind::Added => {
            let entry_record = record.added.ok_or_else(|| StoreError::ArtifactCorrupt {
                family: ArtifactFamily::MempoolEvent,
                key: key.clone().into(),
                reason: "added mempool event is missing entry",
            })?;
            let entry = decode_mempool_entry_record(key, entry_record)?;
            Ok(MempoolEvent::Added { entry })
        }
        MempoolEventKind::Invalidated => {
            let invalidated = record
                .invalidated
                .ok_or_else(|| StoreError::ArtifactCorrupt {
                    family: ArtifactFamily::MempoolEvent,
                    key: key.clone().into(),
                    reason: "invalidated mempool event is missing payload",
                })?;
            Ok(MempoolEvent::Invalidated {
                transaction_id: decode_transaction_id_for_family(
                    ArtifactFamily::MempoolEvent,
                    key,
                    &invalidated.transaction_id,
                )?,
                reason: mempool_eviction_reason_from_id(invalidated.reason_id).ok_or_else(
                    || StoreError::ArtifactCorrupt {
                        family: ArtifactFamily::MempoolEvent,
                        key: key.clone().into(),
                        reason: "mempool eviction reason id is unknown",
                    },
                )?,
            })
        }
        MempoolEventKind::Mined => {
            let mined = record.mined.ok_or_else(|| StoreError::ArtifactCorrupt {
                family: ArtifactFamily::MempoolEvent,
                key: key.clone().into(),
                reason: "mined mempool event is missing payload",
            })?;
            Ok(MempoolEvent::Mined {
                transaction_id: decode_transaction_id_for_family(
                    ArtifactFamily::MempoolEvent,
                    key,
                    &mined.transaction_id,
                )?,
                mined_height: BlockHeight::new(mined.mined_height),
                block_hash: decode_block_hash(
                    ArtifactFamily::MempoolEvent,
                    key,
                    &mined.block_hash,
                )?,
            })
        }
    }
}

/// Encodes a [`MempoolEntry`] into canonical protobuf bytes.
#[must_use]
pub fn encode_mempool_entry(entry: &MempoolEntry) -> Vec<u8> {
    mempool_entry_record(entry).encode_to_vec()
}

/// Decodes a [`MempoolEntry`] from canonical protobuf bytes.
pub fn decode_mempool_entry(record_bytes: &[u8]) -> Result<MempoolEntry, CanonicalStoreError> {
    let key = StoreKey::mempool_event(0);
    let record = MempoolEntryRecord::decode(record_bytes)
        .map_err(|_| StoreError::ArtifactCorrupt {
            family: ArtifactFamily::MempoolEvent,
            key: key.clone().into(),
            reason: "mempool entry record is not valid protobuf",
        })
        .map_err(|err| store_err_to_canonical(&err))?;
    decode_mempool_entry_record(&key, record).map_err(|err| store_err_to_canonical(&err))
}

fn mempool_entry_record(entry: &MempoolEntry) -> MempoolEntryRecord {
    let post_quantum = entry
        .decoded()
        .map(zinder_core::DecodedMempoolTransaction::post_quantum);
    MempoolEntryRecord {
        transaction_id: entry.transaction_id().as_bytes().to_vec(),
        auth_digest: entry
            .auth_digest()
            .map_or_else(Vec::new, |digest| digest.as_bytes().to_vec()),
        raw_transaction_bytes: entry.raw_transaction_bytes().as_slice().to_vec(),
        compact_transaction_data: entry
            .decoded()
            .map(|decoded| compact_transaction_data_record(decoded.compact_transaction_data())),
        first_seen_unix_millis: entry.first_seen_unix_millis().value(),
        first_seen_chain_epoch: Some(chain_epoch_record(&entry.first_seen_chain_epoch())),
        opaque: entry.is_opaque(),
        post_quantum_outputs: post_quantum.map_or_else(Vec::new, |post_quantum| {
            post_quantum
                .outputs
                .iter()
                .map(|output| PostQuantumOutputRecord {
                    value_zat: output.value_zat,
                    format: u32::from(output.format),
                    scheme: u32::from(output.scheme),
                    commitment: output.commitment.to_vec(),
                })
                .collect()
        }),
        post_quantum_spent_outpoints: post_quantum.map_or_else(Vec::new, |post_quantum| {
            post_quantum
                .spent_outpoints
                .iter()
                .map(|outpoint| CompactTransparentInputRecord {
                    previous_transaction_id: outpoint.transaction_id.as_bytes().to_vec(),
                    previous_output_index: outpoint.output_index,
                })
                .collect()
        }),
    }
}

fn decode_mempool_entry_record(
    key: &StoreKey,
    record: MempoolEntryRecord,
) -> Result<MempoolEntry, StoreError> {
    let chain_epoch_record =
        record
            .first_seen_chain_epoch
            .ok_or_else(|| StoreError::ArtifactCorrupt {
                family: ArtifactFamily::MempoolEvent,
                key: key.clone().into(),
                reason: "mempool entry record is missing first-seen chain epoch",
            })?;
    let auth_digest = if record.auth_digest.is_empty() {
        None
    } else {
        let auth_digest_bytes =
            <[u8; 32]>::try_from(record.auth_digest.as_slice()).map_err(|_| {
                StoreError::ArtifactCorrupt {
                    family: ArtifactFamily::MempoolEvent,
                    key: key.clone().into(),
                    reason: "auth digest must be 32 bytes",
                }
            })?;
        Some(AuthDigest::from_bytes(auth_digest_bytes))
    };

    let transaction_id = decode_transaction_id_for_family(
        ArtifactFamily::MempoolEvent,
        key,
        &record.transaction_id,
    )?;
    let observation = zinder_core::MempoolObservation {
        first_seen_unix_millis: UnixTimestampMillis::new(record.first_seen_unix_millis),
        first_seen_chain_epoch: decode_chain_epoch_record(
            ArtifactFamily::MempoolEvent,
            key,
            &chain_epoch_record,
        )?,
    };
    let raw_transaction_bytes = RawTransactionBytes::new(record.raw_transaction_bytes);
    let post_quantum = decode_post_quantum_records(
        key,
        record.post_quantum_outputs,
        record.post_quantum_spent_outpoints,
    )?;
    let Some(compact_transaction_data_record) = decoded_compact_transaction_data_record(
        key,
        record.opaque,
        record.compact_transaction_data,
    )?
    else {
        if post_quantum != PostQuantumTransparentFacts::default() {
            return Err(StoreError::ArtifactCorrupt {
                family: ArtifactFamily::MempoolEvent,
                key: key.clone().into(),
                reason: "opaque mempool entry record carries post-quantum outputs or spends",
            });
        }
        return Ok(MempoolEntry::opaque(
            transaction_id,
            auth_digest,
            raw_transaction_bytes,
            observation,
        ));
    };
    MempoolEntry::new(
        transaction_id,
        auth_digest,
        raw_transaction_bytes,
        MempoolTransactionData {
            compact_transaction_data: decode_compact_transaction_data_record(
                ArtifactFamily::MempoolEvent,
                key,
                compact_transaction_data_record,
            )?,
            post_quantum,
        },
        observation,
    )
    .map_err(|_| StoreError::ArtifactCorrupt {
        family: ArtifactFamily::MempoolEvent,
        key: key.clone().into(),
        reason: "mempool entry transparent output count exceeds u32::MAX",
    })
}

fn decode_post_quantum_records(
    key: &StoreKey,
    outputs: Vec<PostQuantumOutputRecord>,
    spent_outpoints: Vec<CompactTransparentInputRecord>,
) -> Result<PostQuantumTransparentFacts, StoreError> {
    let family = ArtifactFamily::MempoolEvent;
    let byte = |number: u32, reason| {
        u8::try_from(number).map_err(|_| StoreError::ArtifactCorrupt {
            family,
            key: key.clone().into(),
            reason,
        })
    };
    let outputs = outputs
        .into_iter()
        .map(|output| {
            Ok(PostQuantumOutput {
                value_zat: output.value_zat,
                format: byte(output.format, "post-quantum output format must fit a byte")?,
                scheme: byte(output.scheme, "post-quantum output scheme must fit a byte")?,
                commitment: decode_compact_fixed(
                    family,
                    key,
                    output.commitment,
                    "post-quantum output commitment must be 32 bytes",
                )?,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let spent_outpoints = spent_outpoints
        .into_iter()
        .map(|outpoint| {
            Ok(TransparentOutPoint::new(
                TransactionId::from_bytes(decode_compact_fixed(
                    family,
                    key,
                    outpoint.previous_transaction_id,
                    "post-quantum spent transaction id must be 32 bytes",
                )?),
                outpoint.previous_output_index,
            ))
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok(PostQuantumTransparentFacts {
        outputs,
        spent_outpoints,
    })
}

/// Returns a decoded entry's compact data record, or `None` for an opaque
/// entry, and rejects records whose opaque flag contradicts their data.
fn decoded_compact_transaction_data_record(
    key: &StoreKey,
    opaque: bool,
    compact_transaction_data: Option<CompactTransactionDataRecord>,
) -> Result<Option<CompactTransactionDataRecord>, StoreError> {
    let corrupt = |reason| StoreError::ArtifactCorrupt {
        family: ArtifactFamily::MempoolEvent,
        key: key.clone().into(),
        reason,
    };
    match (opaque, compact_transaction_data) {
        (true, None) => Ok(None),
        (false, Some(compact_transaction_data)) => Ok(Some(compact_transaction_data)),
        (false, None) => Err(corrupt(
            "mempool entry record is missing compact transaction data",
        )),
        (true, Some(_)) => Err(corrupt(
            "opaque mempool entry record carries compact transaction data",
        )),
    }
}

#[allow(
    unreachable_patterns,
    reason = "MempoolEvictionReason is non-exhaustive; persistence must reject future variants until the durable contract assigns them an id."
)]
fn mempool_eviction_reason_id(reason: MempoolEvictionReason) -> Result<u32, StoreError> {
    match reason {
        MempoolEvictionReason::Conflict => Ok(1),
        MempoolEvictionReason::Expired => Ok(2),
        MempoolEvictionReason::LowFee => Ok(3),
        MempoolEvictionReason::NodeRejected => Ok(4),
        MempoolEvictionReason::Unknown => Ok(5),
        _ => Err(StoreError::InvalidChainEpochArtifacts {
            reason: "mempool eviction reason is unsupported by the durable event contract",
        }),
    }
}

const fn mempool_eviction_reason_from_id(reason_id: u32) -> Option<MempoolEvictionReason> {
    match reason_id {
        1 => Some(MempoolEvictionReason::Conflict),
        2 => Some(MempoolEvictionReason::Expired),
        3 => Some(MempoolEvictionReason::LowFee),
        4 => Some(MempoolEvictionReason::NodeRejected),
        5 => Some(MempoolEvictionReason::Unknown),
        _ => None,
    }
}

pub(super) fn compact_transaction_data_record(
    scan_data: &CompactTransactionData,
) -> CompactTransactionDataRecord {
    CompactTransactionDataRecord {
        fee_zat: scan_data.fee_zat,
        sapling_spends: scan_data
            .sapling_spends
            .iter()
            .map(|spend| CompactSaplingSpendRecord {
                nullifier: spend.nullifier.to_vec(),
            })
            .collect(),
        sapling_outputs: scan_data
            .sapling_outputs
            .iter()
            .map(|output| CompactSaplingOutputRecord {
                commitment: output.commitment.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            })
            .collect(),
        orchard_actions: scan_data
            .orchard_actions
            .iter()
            .map(compact_shielded_action_record)
            .collect(),
        ironwood_actions: scan_data
            .ironwood_actions
            .iter()
            .map(compact_shielded_action_record)
            .collect(),
        transparent_inputs: scan_data
            .transparent_inputs
            .iter()
            .map(|input| CompactTransparentInputRecord {
                previous_transaction_id: input.previous_transaction_id.as_bytes().to_vec(),
                previous_output_index: input.previous_output_index,
            })
            .collect(),
        transparent_outputs: scan_data
            .transparent_outputs
            .iter()
            .map(|output| CompactTransparentOutputRecord {
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key.clone(),
            })
            .collect(),
    }
}

fn compact_shielded_action_record(action: &CompactShieldedAction) -> CompactShieldedActionRecord {
    CompactShieldedActionRecord {
        nullifier: action.nullifier.to_vec(),
        commitment: action.commitment.to_vec(),
        ephemeral_key: action.ephemeral_key.to_vec(),
        ciphertext: action.ciphertext.to_vec(),
    }
}

pub(super) fn decode_compact_transaction_data_record(
    family: ArtifactFamily,
    key: &StoreKey,
    record: CompactTransactionDataRecord,
) -> Result<CompactTransactionData, StoreError> {
    Ok(CompactTransactionData {
        fee_zat: record.fee_zat,
        sapling_spends: record
            .sapling_spends
            .into_iter()
            .map(|spend| {
                Ok(CompactSaplingSpend {
                    nullifier: decode_compact_fixed(
                        family,
                        key,
                        spend.nullifier,
                        "compact Sapling nullifier must be 32 bytes",
                    )?,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?,
        sapling_outputs: record
            .sapling_outputs
            .into_iter()
            .map(|output| {
                Ok(CompactSaplingOutput {
                    commitment: decode_compact_fixed(
                        family,
                        key,
                        output.commitment,
                        "compact Sapling commitment must be 32 bytes",
                    )?,
                    ephemeral_key: decode_compact_fixed(
                        family,
                        key,
                        output.ephemeral_key,
                        "compact Sapling ephemeral key must be 32 bytes",
                    )?,
                    ciphertext: decode_compact_fixed(
                        family,
                        key,
                        output.ciphertext,
                        "compact Sapling ciphertext must be 52 bytes",
                    )?,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?,
        orchard_actions: decode_compact_actions(family, key, record.orchard_actions)?,
        ironwood_actions: decode_compact_actions(family, key, record.ironwood_actions)?,
        transparent_inputs: record
            .transparent_inputs
            .into_iter()
            .map(|input| {
                Ok(CompactTransparentInput {
                    previous_transaction_id: TransactionId::from_bytes(decode_compact_fixed(
                        family,
                        key,
                        input.previous_transaction_id,
                        "compact transparent previous transaction id must be 32 bytes",
                    )?),
                    previous_output_index: input.previous_output_index,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?,
        transparent_outputs: record
            .transparent_outputs
            .into_iter()
            .map(|output| CompactTransparentOutput {
                value_zat: output.value_zat,
                script_pub_key: output.script_pub_key,
            })
            .collect(),
    })
}

fn decode_compact_actions(
    family: ArtifactFamily,
    key: &StoreKey,
    records: Vec<CompactShieldedActionRecord>,
) -> Result<Vec<CompactShieldedAction>, StoreError> {
    records
        .into_iter()
        .map(|action| {
            Ok(CompactShieldedAction {
                nullifier: decode_compact_fixed(
                    family,
                    key,
                    action.nullifier,
                    "compact action nullifier must be 32 bytes",
                )?,
                commitment: decode_compact_fixed(
                    family,
                    key,
                    action.commitment,
                    "compact action commitment must be 32 bytes",
                )?,
                ephemeral_key: decode_compact_fixed(
                    family,
                    key,
                    action.ephemeral_key,
                    "compact action ephemeral key must be 32 bytes",
                )?,
                ciphertext: decode_compact_fixed(
                    family,
                    key,
                    action.ciphertext,
                    "compact action ciphertext must be 52 bytes",
                )?,
            })
        })
        .collect()
}

pub(super) fn decode_compact_fixed<const N: usize>(
    family: ArtifactFamily,
    key: &StoreKey,
    bytes: Vec<u8>,
    reason: &'static str,
) -> Result<[u8; N], StoreError> {
    bytes.try_into().map_err(|_| StoreError::ArtifactCorrupt {
        family,
        key: key.clone().into(),
        reason,
    })
}

pub(super) fn chain_epoch_record(chain_epoch: &ChainEpoch) -> ChainEpochRecord {
    ChainEpochRecord {
        chain_epoch: chain_epoch.id.value(),
        network_id: chain_epoch.network.id(),
        tip_height: chain_epoch.visible_tip_height.value(),
        tip_hash: chain_epoch.visible_tip_hash.as_bytes().to_vec(),
        settled_tip_height: chain_epoch.settled_tip_height.value(),
        settled_tip_hash: chain_epoch.settled_tip_hash.as_bytes().to_vec(),
        artifact_schema_version: u32::from(chain_epoch.artifact_schema_version.value()),
        sapling_commitment_tree_size: chain_epoch.tip_metadata.sapling_commitment_tree_size,
        orchard_commitment_tree_size: chain_epoch.tip_metadata.orchard_commitment_tree_size,
        ironwood_commitment_tree_size: chain_epoch.tip_metadata.ironwood_commitment_tree_size,
        created_at_millis: chain_epoch.created_at.value(),
    }
}

pub(super) fn decode_chain_epoch_record(
    family: ArtifactFamily,
    key: &StoreKey,
    record: &ChainEpochRecord,
) -> Result<ChainEpoch, StoreError> {
    let network =
        Network::from_id(record.network_id).ok_or_else(|| StoreError::ArtifactCorrupt {
            family,
            key: key.clone().into(),
            reason: "chain epoch record has an unknown network id",
        })?;

    Ok(ChainEpoch {
        id: ChainEpochId::new(record.chain_epoch),
        network,
        visible_tip_height: BlockHeight::new(record.tip_height),
        visible_tip_hash: decode_block_hash(family, key, &record.tip_hash)?,
        settled_tip_height: BlockHeight::new(record.settled_tip_height),
        settled_tip_hash: decode_block_hash(family, key, &record.settled_tip_hash)?,
        // An epoch reports the artifact schema version of this binary, as a
        // canonical epoch does. The saved version is ignored, because events
        // written by earlier releases saved the store layout version there.
        artifact_schema_version: CURRENT_ARTIFACT_SCHEMA_VERSION,
        tip_metadata: ChainTipMetadata::new(
            record.sapling_commitment_tree_size,
            record.orchard_commitment_tree_size,
            record.ironwood_commitment_tree_size,
        ),
        created_at: UnixTimestampMillis::new(record.created_at_millis),
    })
}

pub(super) fn decode_block_hash(
    family: ArtifactFamily,
    key: &StoreKey,
    hash_bytes: &[u8],
) -> Result<BlockHash, StoreError> {
    let hash_bytes = <[u8; 32]>::try_from(hash_bytes).map_err(|_| StoreError::ArtifactCorrupt {
        family,
        key: key.clone().into(),
        reason: "block hash must be 32 bytes",
    })?;

    Ok(BlockHash::from_bytes(hash_bytes))
}

pub(super) fn decode_transaction_id_for_family(
    family: ArtifactFamily,
    key: &StoreKey,
    transaction_id_bytes: &[u8],
) -> Result<TransactionId, StoreError> {
    let transaction_id_bytes =
        <[u8; 32]>::try_from(transaction_id_bytes).map_err(|_| StoreError::ArtifactCorrupt {
            family,
            key: key.clone().into(),
            reason: "transaction id must be 32 bytes",
        })?;

    Ok(TransactionId::from_bytes(transaction_id_bytes))
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct ChainEpochRecord {
    #[prost(uint64, tag = "1")]
    chain_epoch: u64,
    #[prost(uint32, tag = "2")]
    network_id: u32,
    #[prost(uint32, tag = "3")]
    tip_height: u32,
    #[prost(bytes, tag = "4")]
    tip_hash: Vec<u8>,
    #[prost(uint32, tag = "5")]
    settled_tip_height: u32,
    #[prost(bytes, tag = "6")]
    settled_tip_hash: Vec<u8>,
    #[prost(uint32, tag = "7")]
    artifact_schema_version: u32,
    #[prost(uint64, tag = "8")]
    created_at_millis: u64,
    #[prost(uint32, tag = "9")]
    sapling_commitment_tree_size: u32,
    #[prost(uint32, tag = "10")]
    orchard_commitment_tree_size: u32,
    #[prost(uint32, tag = "11")]
    ironwood_commitment_tree_size: u32,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct CompactTransactionDataRecord {
    #[prost(uint64, optional, tag = "1")]
    fee_zat: Option<u64>,
    #[prost(message, repeated, tag = "2")]
    sapling_spends: Vec<CompactSaplingSpendRecord>,
    #[prost(message, repeated, tag = "3")]
    sapling_outputs: Vec<CompactSaplingOutputRecord>,
    #[prost(message, repeated, tag = "4")]
    orchard_actions: Vec<CompactShieldedActionRecord>,
    #[prost(message, repeated, tag = "5")]
    ironwood_actions: Vec<CompactShieldedActionRecord>,
    #[prost(message, repeated, tag = "6")]
    transparent_inputs: Vec<CompactTransparentInputRecord>,
    #[prost(message, repeated, tag = "7")]
    transparent_outputs: Vec<CompactTransparentOutputRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct CompactSaplingSpendRecord {
    #[prost(bytes, tag = "1")]
    nullifier: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct CompactSaplingOutputRecord {
    #[prost(bytes, tag = "1")]
    commitment: Vec<u8>,
    #[prost(bytes, tag = "2")]
    ephemeral_key: Vec<u8>,
    #[prost(bytes, tag = "3")]
    ciphertext: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct CompactShieldedActionRecord {
    #[prost(bytes, tag = "1")]
    nullifier: Vec<u8>,
    #[prost(bytes, tag = "2")]
    commitment: Vec<u8>,
    #[prost(bytes, tag = "3")]
    ephemeral_key: Vec<u8>,
    #[prost(bytes, tag = "4")]
    ciphertext: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct CompactTransparentInputRecord {
    #[prost(bytes, tag = "1")]
    previous_transaction_id: Vec<u8>,
    #[prost(uint32, tag = "2")]
    previous_output_index: u32,
}

#[derive(Clone, PartialEq, Message)]
struct CompactTransparentOutputRecord {
    #[prost(uint64, tag = "1")]
    value_zat: u64,
    #[prost(bytes, tag = "2")]
    script_pub_key: Vec<u8>,
}

const MEMPOOL_EVENT_KIND_ADDED: u32 = 1;
const MEMPOOL_EVENT_KIND_INVALIDATED: u32 = 2;
const MEMPOOL_EVENT_KIND_MINED: u32 = 3;

#[derive(Clone, PartialEq, Message)]
struct MempoolEventEnvelopeRecord {
    #[prost(uint64, tag = "1")]
    event_sequence: u64,
    #[prost(uint64, tag = "2")]
    source_observed_unix_millis: u64,
    #[prost(message, optional, tag = "3")]
    event: Option<MempoolEventRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct MempoolEventRecord {
    #[prost(uint32, tag = "1")]
    event_kind: u32,
    #[prost(message, optional, tag = "2")]
    added: Option<MempoolEntryRecord>,
    #[prost(message, optional, tag = "3")]
    invalidated: Option<MempoolInvalidatedRecord>,
    #[prost(message, optional, tag = "4")]
    mined: Option<MempoolMinedRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct MempoolEntryRecord {
    #[prost(bytes, tag = "1")]
    transaction_id: Vec<u8>,
    #[prost(bytes, tag = "2")]
    auth_digest: Vec<u8>,
    #[prost(bytes, tag = "3")]
    raw_transaction_bytes: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    compact_transaction_data: Option<CompactTransactionDataRecord>,
    #[prost(uint64, tag = "5")]
    first_seen_unix_millis: u64,
    #[prost(message, optional, tag = "6")]
    first_seen_chain_epoch: Option<ChainEpochRecord>,
    /// Set when ingest could not decode the raw bytes; such a record carries
    /// no compact transaction data. A decoded entry leaves it unset, so its
    /// bytes match records written before the field existed.
    #[prost(bool, tag = "7")]
    opaque: bool,
    /// A version 7 transaction's post-quantum outputs, in order. A record
    /// without post-quantum data leaves this and the next field empty, so its
    /// bytes match records written before the fields existed.
    #[prost(message, repeated, tag = "8")]
    post_quantum_outputs: Vec<PostQuantumOutputRecord>,
    /// Outpoint each post-quantum input spends, in input order.
    #[prost(message, repeated, tag = "9")]
    post_quantum_spent_outpoints: Vec<CompactTransparentInputRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct PostQuantumOutputRecord {
    #[prost(uint64, tag = "1")]
    value_zat: u64,
    #[prost(uint32, tag = "2")]
    format: u32,
    #[prost(uint32, tag = "3")]
    scheme: u32,
    #[prost(bytes, tag = "4")]
    commitment: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct MempoolInvalidatedRecord {
    #[prost(bytes, tag = "1")]
    transaction_id: Vec<u8>,
    #[prost(uint32, tag = "2")]
    reason_id: u32,
}

#[derive(Clone, PartialEq, Message)]
struct MempoolMinedRecord {
    #[prost(bytes, tag = "1")]
    transaction_id: Vec<u8>,
    #[prost(uint32, tag = "2")]
    mined_height: u32,
    #[prost(bytes, tag = "3")]
    block_hash: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use zinder_core::ArtifactSchemaVersion;

    use super::*;

    const GOLDEN_NETWORK: Network = Network::ZcashRegtest;
    const GOLDEN_CURSOR_AUTH_KEY: [u8; 32] = [0x5a; 32];

    // Exact bytes persisted in the canonical mempool event column family.
    // Existing stores must keep decoding them, so any difference here is a
    // durable format change.
    const GOLDEN_ADDED_ENVELOPE_HEX: &str = "\
        080310d8d495ffbc311ac705080112c2050a20212121212121212121212121212121212121212121\
        21212121212121212121211220222222222222222222222222222222222222222222222222222222\
        22222222221a040500008022910408e80712220a2031313131313131313131313131313131313131\
        313131313131313131313131311a7a0a203232323232323232323232323232323232323232323232\
        32323232323232323212203333333333333333333333333333333333333333333333333333333333\
        3333331a343434343434343434343434343434343434343434343434343434343434343434343434\
        3434343434343434343434343434343434229c010a20414141414141414141414141414141414141\
        41414141414141414141414141411220424242424242424242424242424242424242424242424242\
        42424242424242421a20434343434343434343434343434343434343434343434343434343434343\
        43432234444444444444444444444444444444444444444444444444444444444444444444444444\
        444444444444444444444444444444442a9c010a2051515151515151515151515151515151515151\
        51515151515151515151515151122052525252525252525252525252525252525252525252525252\
        525252525252521a2053535353535353535353535353535353535353535353535353535353535353\
        53223454545454545454545454545454545454545454545454545454545454545454545454545454\
        54545454545454545454545454545432240a20616161616161616161616161616161616161616161\
        616161616161616161616110023a0808d08603120276a928f4d395ffbc31325b0807100318782220\
        11111111111111111111111111111111111111111111111111111111111111112814322012121212\
        1212121212121212121212121212121212121212121212121212121238074080d095ffbc31480150\
        025803";
    const GOLDEN_INVALIDATED_ENVELOPE_HEX: &str = "\
        080410bcd595ffbc311a2808021a240a207171717171717171717171717171717171717171717171\
        7171717171717171711003";
    const GOLDEN_MINED_ENVELOPE_HEX: &str = "\
        080510a0d695ffbc311a4a080322460a208181818181818181818181818181818181818181818181\
        81818181818181818110791a20828282828282828282828282828282828282828282828282828282\
        8282828282";
    // An opaque added event: tag 7 is set and the compact data (tag 4) is
    // absent.
    const GOLDEN_OPAQUE_ADDED_ENVELOPE_HEX: &str = "\
        080610b6d795ffbc311ab601080112b1010a20919191919191919191919191919191919191919191\
        91919191919191919191911220929292929292929292929292929292929292929292929292929292\
        92929292921a0508000080ff2884d795ffbc31325b08071003187822201111111111111111111111\
        11111111111111111111111111111111111111111128143220121212121212121212121212121212\
        121212121212121212121212121212121238014080d095ffbc314801500258033801";

    #[test]
    fn mempool_event_envelope_bytes_match_persisted_contract()
    -> Result<(), Box<dyn std::error::Error>> {
        // The golden added event was saved with the store layout version (7)
        // in its first-seen epoch, as events written before the artifact
        // schema version rule were; it decodes with the current version.
        let added = |artifact_schema_version| {
            golden_envelope(
                3,
                1_700_000_000_600,
                MempoolEvent::Added {
                    entry: golden_added_entry(artifact_schema_version)?,
                },
            )
        };
        let cases = [(
            added(ArtifactSchemaVersion::new(7))?,
            GOLDEN_ADDED_ENVELOPE_HEX,
            added(CURRENT_ARTIFACT_SCHEMA_VERSION)?,
        )];
        let unchanged = [
            (
                golden_envelope(
                    4,
                    1_700_000_000_700,
                    MempoolEvent::Invalidated {
                        transaction_id: TransactionId::from_bytes([0x71; 32]),
                        reason: MempoolEvictionReason::LowFee,
                    },
                )?,
                GOLDEN_INVALIDATED_ENVELOPE_HEX,
            ),
            (
                golden_envelope(
                    5,
                    1_700_000_000_800,
                    MempoolEvent::Mined {
                        transaction_id: TransactionId::from_bytes([0x81; 32]),
                        mined_height: BlockHeight::new(121),
                        block_hash: BlockHash::from_bytes([0x82; 32]),
                    },
                )?,
                GOLDEN_MINED_ENVELOPE_HEX,
            ),
        ];
        let cases = cases.into_iter().chain(
            unchanged
                .into_iter()
                .map(|(envelope, expected_hex)| (envelope.clone(), expected_hex, envelope)),
        );

        for (envelope, expected_hex, expected_decoded) in cases {
            let encoded = encode_mempool_event_envelope(&envelope)?;
            assert_eq!(
                lower_hex(&encoded)?,
                expected_hex,
                "mempool event {} bytes changed",
                envelope.event_sequence
            );
            let decoded = decode_mempool_event_envelope(
                &StoreKey::mempool_event(envelope.event_sequence),
                &encoded,
                GOLDEN_NETWORK,
                GOLDEN_CURSOR_AUTH_KEY,
            )?;
            assert_eq!(decoded, expected_decoded);
        }
        Ok(())
    }

    #[test]
    fn opaque_mempool_entry_round_trips_through_event_and_row_codecs()
    -> Result<(), Box<dyn std::error::Error>> {
        let opaque_entry = MempoolEntry::opaque(
            TransactionId::from_bytes([0x91; 32]),
            Some(AuthDigest::from_bytes([0x92; 32])),
            RawTransactionBytes::new(vec![0x08, 0x00, 0x00, 0x80, 0xff]),
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_900),
                first_seen_chain_epoch: golden_chain_epoch(CURRENT_ARTIFACT_SCHEMA_VERSION),
            },
        );
        let envelope = golden_envelope(
            6,
            1_700_000_000_950,
            MempoolEvent::Added {
                entry: opaque_entry.clone(),
            },
        )?;

        let encoded = encode_mempool_event_envelope(&envelope)?;
        assert_eq!(lower_hex(&encoded)?, GOLDEN_OPAQUE_ADDED_ENVELOPE_HEX);
        let decoded = decode_mempool_event_envelope(
            &StoreKey::mempool_event(envelope.event_sequence),
            &encoded,
            GOLDEN_NETWORK,
            GOLDEN_CURSOR_AUTH_KEY,
        )?;
        assert_eq!(decoded, envelope);

        let row_bytes = encode_mempool_entry(&opaque_entry);
        let decoded_row = decode_mempool_entry(&row_bytes)?;
        assert!(decoded_row.is_opaque());
        assert_eq!(decoded_row, opaque_entry);

        let decoded_entry = golden_added_entry(CURRENT_ARTIFACT_SCHEMA_VERSION)?;
        assert_eq!(
            decode_mempool_entry(&encode_mempool_entry(&decoded_entry))?,
            decoded_entry
        );
        Ok(())
    }

    // A decoded added event of a version 7 transaction with two post-quantum
    // outputs (tag 8) and one post-quantum spend (tag 9).
    const GOLDEN_POST_QUANTUM_ADDED_ENVELOPE_HEX: &str = "\
        080710e8d795ffbc311abb02080112b6020a20a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1\
        a1a1a1a1a1a1a1a1a1a1a11220a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2\
        a2a2a2a2a21a0407000080220c08b0093a0708a09c0112015128ded795ffbc31325b080710031878\
        22201111111111111111111111111111111111111111111111111111111111111111281432201212\
        12121212121212121212121212121212121212121212121212121212121238014080d095ffbc3148\
        0150025803422808b0ea0118012220b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1\
        b1b1b1b1b1b1b1422808c0b80218012220b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2\
        b2b2b2b2b2b2b2b2b24a240a20c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1\
        c1c1c1c1c11003";

    #[test]
    fn post_quantum_mempool_entry_round_trips_through_event_and_row_codecs()
    -> Result<(), Box<dyn std::error::Error>> {
        let entry = golden_post_quantum_entry()?;
        let envelope = golden_envelope(
            7,
            1_700_000_001_000,
            MempoolEvent::Added {
                entry: entry.clone(),
            },
        )?;

        let encoded = encode_mempool_event_envelope(&envelope)?;
        assert_eq!(lower_hex(&encoded)?, GOLDEN_POST_QUANTUM_ADDED_ENVELOPE_HEX);
        let decoded = decode_mempool_event_envelope(
            &StoreKey::mempool_event(envelope.event_sequence),
            &encoded,
            GOLDEN_NETWORK,
            GOLDEN_CURSOR_AUTH_KEY,
        )?;
        assert_eq!(decoded, envelope);

        let decoded_row = decode_mempool_entry(&encode_mempool_entry(&entry))?;
        assert_eq!(decoded_row, entry);
        assert_eq!(
            decoded_row
                .decoded()
                .map(|decoded| decoded.transparent_outputs().len()),
            Some(3)
        );
        Ok(())
    }

    #[test]
    fn post_quantum_mempool_entry_records_that_cannot_hold_their_facts_are_corrupt()
    -> Result<(), Box<dyn std::error::Error>> {
        let record = mempool_entry_record(&golden_post_quantum_entry()?);
        let mut wide_format = record.clone();
        if let Some(output) = wide_format.post_quantum_outputs.first_mut() {
            output.format = 256;
        }
        let mut short_commitment = record.clone();
        if let Some(output) = short_commitment.post_quantum_outputs.first_mut() {
            output.commitment.pop();
        }
        let mut short_spent_transaction_id = record.clone();
        if let Some(outpoint) = short_spent_transaction_id
            .post_quantum_spent_outpoints
            .first_mut()
        {
            outpoint.previous_transaction_id.pop();
        }
        let mut opaque_with_facts = record;
        opaque_with_facts.opaque = true;
        opaque_with_facts.compact_transaction_data = None;

        for corrupt in [
            wide_format,
            short_commitment,
            short_spent_transaction_id,
            opaque_with_facts,
        ] {
            assert!(decode_mempool_entry(&corrupt.encode_to_vec()).is_err());
        }
        Ok(())
    }

    #[test]
    fn mempool_entry_records_with_a_contradictory_opaque_flag_are_corrupt()
    -> Result<(), Box<dyn std::error::Error>> {
        let decoded_entry = golden_added_entry(CURRENT_ARTIFACT_SCHEMA_VERSION)?;
        let mut flagged_with_data = mempool_entry_record(&decoded_entry);
        flagged_with_data.opaque = true;
        let mut unflagged_without_data = flagged_with_data.clone();
        unflagged_without_data.opaque = false;
        unflagged_without_data.compact_transaction_data = None;

        for record in [flagged_with_data, unflagged_without_data] {
            assert!(decode_mempool_entry(&record.encode_to_vec()).is_err());
        }
        Ok(())
    }

    fn golden_chain_epoch(artifact_schema_version: ArtifactSchemaVersion) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(7),
            network: GOLDEN_NETWORK,
            visible_tip_height: BlockHeight::new(120),
            visible_tip_hash: BlockHash::from_bytes([0x11; 32]),
            settled_tip_height: BlockHeight::new(20),
            settled_tip_hash: BlockHash::from_bytes([0x12; 32]),
            artifact_schema_version,
            tip_metadata: ChainTipMetadata::new(1, 2, 3),
            created_at: UnixTimestampMillis::new(1_700_000_000_000),
        }
    }

    fn golden_added_entry(
        artifact_schema_version: ArtifactSchemaVersion,
    ) -> Result<MempoolEntry, Box<dyn std::error::Error>> {
        let first_seen_chain_epoch = golden_chain_epoch(artifact_schema_version);
        let shielded_action = |seed: u8| CompactShieldedAction {
            nullifier: [seed; 32],
            commitment: [seed.wrapping_add(1); 32],
            ephemeral_key: [seed.wrapping_add(2); 32],
            ciphertext: [seed.wrapping_add(3); 52],
        };
        Ok(MempoolEntry::new(
            TransactionId::from_bytes([0x21; 32]),
            Some(AuthDigest::from_bytes([0x22; 32])),
            RawTransactionBytes::new(vec![0x05, 0x00, 0x00, 0x80]),
            CompactTransactionData {
                fee_zat: Some(1_000),
                sapling_spends: vec![CompactSaplingSpend {
                    nullifier: [0x31; 32],
                }],
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: [0x32; 32],
                    ephemeral_key: [0x33; 32],
                    ciphertext: [0x34; 52],
                }],
                orchard_actions: vec![shielded_action(0x41)],
                ironwood_actions: vec![shielded_action(0x51)],
                transparent_inputs: vec![CompactTransparentInput {
                    previous_transaction_id: TransactionId::from_bytes([0x61; 32]),
                    previous_output_index: 2,
                }],
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: 50_000,
                    script_pub_key: vec![0x76, 0xa9],
                }],
            },
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_500),
                first_seen_chain_epoch,
            },
        )?)
    }

    fn golden_post_quantum_entry() -> Result<MempoolEntry, Box<dyn std::error::Error>> {
        Ok(MempoolEntry::new(
            TransactionId::from_bytes([0xa1; 32]),
            Some(AuthDigest::from_bytes([0xa2; 32])),
            RawTransactionBytes::new(vec![0x07, 0x00, 0x00, 0x80]),
            MempoolTransactionData {
                compact_transaction_data: CompactTransactionData {
                    fee_zat: Some(1_200),
                    transparent_outputs: vec![CompactTransparentOutput {
                        value_zat: 20_000,
                        script_pub_key: vec![0x51],
                    }],
                    ..CompactTransactionData::default()
                },
                post_quantum: PostQuantumTransparentFacts {
                    outputs: vec![
                        PostQuantumOutput {
                            value_zat: 30_000,
                            format: 0,
                            scheme: 1,
                            commitment: [0xb1; 32],
                        },
                        PostQuantumOutput {
                            value_zat: 40_000,
                            format: 0,
                            scheme: 1,
                            commitment: [0xb2; 32],
                        },
                    ],
                    spent_outpoints: vec![TransparentOutPoint::new(
                        TransactionId::from_bytes([0xc1; 32]),
                        3,
                    )],
                },
            },
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_990),
                first_seen_chain_epoch: golden_chain_epoch(CURRENT_ARTIFACT_SCHEMA_VERSION),
            },
        )?)
    }

    fn golden_envelope(
        event_sequence: u64,
        source_observed_unix_millis: u64,
        event: MempoolEvent,
    ) -> Result<MempoolEventEnvelope, Box<dyn std::error::Error>> {
        Ok(MempoolEventEnvelope {
            cursor: StreamCursorTokenV1::mempool_event(
                GOLDEN_NETWORK,
                event_sequence,
                event.transaction_id(),
                GOLDEN_CURSOR_AUTH_KEY,
            )?,
            event_sequence,
            source_observed_unix_millis,
            event,
        })
    }

    fn lower_hex(bytes: &[u8]) -> Result<String, std::fmt::Error> {
        let mut encoded = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            write!(encoded, "{byte:02x}")?;
        }
        Ok(encoded)
    }
}
