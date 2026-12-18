//! Deterministic source-block artifact builders.

use std::{fmt, time::Instant};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayEnvelope,
    CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, SerializedBytesDigest,
    encode_canonical_block_replay,
};
use zinder_core::{
    BlockBlobArtifact, BlockHash, BlockId, ChainTipMetadata, CompactBlock, CompactChainMetadata,
    CompactTransaction, NetworkUpgradeActivations, ShieldedProtocol, TransactionBlobArtifact,
    TransactionLocation,
    wire::{
        derive_lightwalletd_compact_fee, encode_rpc_block_hash_hex, encode_rpc_merkle_root_hex,
        encode_rpc_transaction_id_hex,
    },
};
use zinder_source::{
    SourceBlock,
    decode::{DecodeError, DecodedBlock, decode_block},
};
use zinder_store::RawBlobRetention;

/// Configured retention policy for raw consensus block and transaction blobs.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RawBlobPolicy {
    /// Write no raw block or transaction blobs.
    None,
    /// Write both raw block blobs and raw transaction blobs.
    All,
}

impl RawBlobPolicy {
    /// Returns the config spelling for this policy.
    #[must_use]
    pub const fn as_kebab_case(self) -> &'static str {
        self.to_retention().as_kebab_case()
    }

    /// Maps the configured policy to the immutable store retention contract
    /// used for capability discovery and commit validation.
    #[must_use]
    pub const fn to_retention(self) -> RawBlobRetention {
        match self {
            Self::None => RawBlobRetention::None,
            Self::All => RawBlobRetention::All,
        }
    }
}

impl From<RawBlobRetention> for RawBlobPolicy {
    fn from(retention: RawBlobRetention) -> Self {
        match retention {
            RawBlobRetention::None => Self::None,
            RawBlobRetention::All => Self::All,
        }
    }
}

/// Error returned while constructing canonical blocks from source blocks.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CanonicalBlockConstructionError {
    /// Source block payload is empty.
    #[error("source block payload is empty")]
    EmptySourcePayload,

    /// The block decoder refused the source bytes.
    #[error("block decode failed: {source}")]
    BlockParseFailed {
        /// Why the decoder refused the bytes.
        #[source]
        source: DecodeError,
    },

    /// The block parser left bytes after the one complete consensus block.
    #[error(
        "parsed block consumed {consumed_byte_count} of {source_byte_count} source payload bytes"
    )]
    SourcePayloadNotFullyConsumed {
        /// Bytes consumed by the consensus block parser.
        consumed_byte_count: usize,
        /// Bytes supplied by the source adapter.
        source_byte_count: usize,
    },

    /// Parsed block is missing the coinbase height.
    #[error("parsed block is missing coinbase height")]
    ParsedBlockMissingCoinbaseHeight,

    /// The block's transaction IDs do not hash to its header Merkle root.
    #[error("transaction Merkle root {computed} does not match header Merkle root {header}")]
    TransactionMerkleRootMismatch {
        /// Merkle root the block header commits to, in RPC byte order.
        header: String,
        /// Merkle root of the block's transaction IDs, in RPC byte order.
        computed: String,
    },

    /// The block lists one transaction ID more than once.
    #[error("block lists transaction {transaction_id} more than once")]
    DuplicateTransactionId {
        /// Repeated transaction ID, in RPC byte order.
        transaction_id: String,
    },

    /// Parsed block field disagrees with the source-supplied value.
    #[error("parsed {field} {actual} does not match source {field} {expected}")]
    SourceBlockMismatch {
        /// Block identity field that disagrees.
        field: BlockMismatchField,
        /// Source-supplied value.
        expected: String,
        /// Parsed value.
        actual: String,
    },

    /// Commitment-tree size advanced past `u32::MAX`.
    #[error("{protocol:?} commitment tree size overflowed u32")]
    CommitmentTreeOverflow {
        /// Protocol whose tree overflowed.
        protocol: ShieldedProtocol,
    },

    /// A counted field cannot be encoded as u32.
    #[error("{field} does not fit u32")]
    CountOverflow {
        /// Counted field name.
        field: &'static str,
    },

    /// Reading wallet scan data from a decoded transaction failed.
    #[error("compact scan data for transaction {index} could not be read: {source}")]
    CompactTransactionBuildFailed {
        /// Zero-based index of the transaction in the block.
        index: u64,
        /// Why the decoder could not produce scan data.
        #[source]
        source: DecodeError,
    },

    /// Transaction index cannot be represented as `u32`.
    #[error("transaction index does not fit u32")]
    TransactionIndexOverflow,

    /// Parsed transactions and prepared canonical facts lost their one-to-one order.
    #[error(
        "parsed transaction count {parsed_transaction_count} does not match canonical fact count {canonical_fact_count}"
    )]
    TransactionFactCountMismatch {
        /// Transactions owned by the parsed consensus block.
        parsed_transaction_count: usize,
        /// Canonical fact rows prepared from that same block.
        canonical_fact_count: usize,
    },

    /// Structured compact-block invariants failed during construction.
    #[error("compact block construction failed: {source}")]
    CompactBlockInvalid {
        /// Underlying compact-block invariant error.
        #[from]
        source: zinder_core::CompactBlockError,
    },

    /// The canonical replay encoder refused the block's facts, such as a
    /// version 7 fact on an earlier transaction.
    #[error("canonical block replay encoding refused the block facts: {source}")]
    ReplayEncodingRefused {
        /// Underlying replay encoding refusal.
        #[from]
        source: zinder_canonical_facts::CanonicalBlockReplayEncodeError,
    },

    /// Parsing typed transaction facts failed.
    #[error("transaction fact parse failed: {reason}")]
    TransactionFactsParseFailed {
        /// Parser failure reason.
        reason: String,
    },

    /// Parsed transaction sizes cannot be mapped back to the source block bytes.
    #[error("parsed transaction byte ranges exceed the {block_byte_count}-byte source block")]
    TransactionByteRangeMismatch {
        /// Source block byte length.
        block_byte_count: usize,
    },

    /// The header's Equihash solution could not be kept for light-client proofs.
    #[error("block header solution could not be retained: {source}")]
    HeaderSolutionInvalid {
        /// Why the solution was refused.
        #[source]
        source: zinder_core::history::HistoryError,
    },
}

/// Block identity field whose source/parsed values disagree.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum BlockMismatchField {
    /// Block height.
    Height,
    /// Block hash.
    Hash,
    /// Parent block hash.
    ParentHash,
    /// Block time.
    Time,
}

impl fmt::Display for BlockMismatchField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Height => formatter.write_str("block height"),
            Self::Hash => formatter.write_str("block hash"),
            Self::ParentHash => formatter.write_str("parent hash"),
            Self::Time => formatter.write_str("block time"),
        }
    }
}

/// Shielded commitment-tree positions at one block boundary.
///
/// `prepare_canonical_block` returns a per-block delta; `position_canonical_block` folds
/// those deltas into the running position. The same type expresses both
/// shapes, so callers can carry one running offset through a serial loop
/// or seed it from a `ChainTipMetadata` recovered from the store.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CommitmentTreeSizes {
    /// Sapling output count contributed by (or accumulated up to) this point.
    pub sapling: u32,
    /// Orchard action count contributed by (or accumulated up to) this point.
    pub orchard: u32,
    /// Ironwood action count contributed by (or accumulated up to) this point.
    pub ironwood: u32,
}

impl CommitmentTreeSizes {
    /// Seeds a running offset from chain-tip metadata recovered from the
    /// store.
    #[must_use]
    pub const fn from_tip_metadata(tip_metadata: ChainTipMetadata) -> Self {
        Self {
            sapling: tip_metadata.sapling_commitment_tree_size,
            orchard: tip_metadata.orchard_commitment_tree_size,
            ironwood: tip_metadata.ironwood_commitment_tree_size,
        }
    }

    /// Sums two positions; errors if any pool overflows `u32`.
    pub fn checked_add(self, additions: Self) -> Result<Self, CanonicalBlockConstructionError> {
        let sapling = self.sapling.checked_add(additions.sapling).ok_or(
            CanonicalBlockConstructionError::CommitmentTreeOverflow {
                protocol: ShieldedProtocol::Sapling,
            },
        )?;
        let orchard = self.orchard.checked_add(additions.orchard).ok_or(
            CanonicalBlockConstructionError::CommitmentTreeOverflow {
                protocol: ShieldedProtocol::Orchard,
            },
        )?;
        let ironwood = self.ironwood.checked_add(additions.ironwood).ok_or(
            CanonicalBlockConstructionError::CommitmentTreeOverflow {
                protocol: ShieldedProtocol::Ironwood,
            },
        )?;

        Ok(Self {
            sapling,
            orchard,
            ironwood,
        })
    }

    /// Lowers to native compact-block chain metadata.
    #[must_use]
    pub const fn chain_metadata(self) -> CompactChainMetadata {
        CompactChainMetadata {
            sapling_commitment_tree_size: self.sapling,
            orchard_commitment_tree_size: self.orchard,
            ironwood_commitment_tree_size: self.ironwood,
        }
    }

    /// Lowers to the canonical `ChainTipMetadata` stored alongside each
    /// chain epoch.
    #[must_use]
    pub const fn tip_metadata(self) -> ChainTipMetadata {
        ChainTipMetadata::new(self.sapling, self.orchard, self.ironwood)
    }
}

/// Parallel-safe preparation output for one source block.
///
/// [`prepare_canonical_block`] populates every field that depends only on the
/// block content. [`position_canonical_block`] stamps the position-dependent fields
/// (the `chain_metadata` inside `partial_compact_block` and the
/// `tip_metadata` in the returned [`PositionedCanonicalBlock`]) after folding
/// `tree_size_additions` into the running commitment-tree position.
#[derive(Debug)]
pub struct PreparedCanonicalBlock {
    /// Immutable facts computed from this source block alone.
    pub facts: CanonicalBlockFacts,
    /// Versioned materialized-view replay bytes encoded on the parallel prepare lane.
    pub replay_envelope: CanonicalBlockReplayEnvelope,
    /// Retained raw blobs kept outside semantic fact identity.
    pub retained_raw_blobs: RetainedRawBlobs,
    /// Structured compact block whose zero metadata is replaced by the
    /// serial folder's final tree-size position.
    pub partial_compact_block: CompactBlock,
    /// Commitment-tree-size delta this block contributes.
    pub tree_size_additions: CommitmentTreeSizes,
}

/// Retained consensus raw blobs for one canonical block.
///
/// These blobs are physically and semantically separate from the replay
/// envelope, so changing deployment retention does not change canonical digests.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RetainedRawBlobs {
    /// Optional serialized consensus block artifact.
    pub block_blob: Option<BlockBlobArtifact>,
    /// Optional serialized consensus transaction artifacts.
    pub transaction_blobs: Vec<TransactionBlobArtifact>,
    /// Equihash solution kept for light-client proofs when `block_blob` is
    /// not retained.
    pub header_solution: Option<Vec<u8>>,
}

/// Per-block bytes a canonical store keeps beyond the block's facts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CanonicalBlockRetention {
    /// Raw block and transaction blobs.
    pub(crate) raw_blobs: RawBlobRetention,
    /// Consensus headers and history-proof inputs.
    pub(crate) light_client_proofs: bool,
}

impl CanonicalBlockRetention {
    /// Whether the header solution must be kept apart from the block blob.
    const fn retains_separate_solution(self) -> bool {
        self.light_client_proofs && !self.raw_blobs.retains_block_blobs()
    }
}

impl From<RawBlobRetention> for CanonicalBlockRetention {
    fn from(raw_blobs: RawBlobRetention) -> Self {
        Self {
            raw_blobs,
            light_client_proofs: false,
        }
    }
}

/// Prepared canonical facts placed at an ordered commitment-tree position.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PositionedCanonicalBlock {
    /// Immutable block-local materialized-view facts.
    pub facts: CanonicalBlockFacts,
    /// Versioned replay envelope for `facts`.
    pub replay_envelope: CanonicalBlockReplayEnvelope,
    /// Retained raw blobs kept outside the replay envelope.
    pub retained_raw_blobs: RetainedRawBlobs,
    /// Native compact block with final chain metadata stamped.
    pub compact_block: CompactBlock,
    /// Running commitment-tree position after this block.
    pub tip_metadata: ChainTipMetadata,
}

/// Parses one source block and prepares its block-local canonical facts.
///
/// Preparation is parallel-safe because the returned value does not depend on
/// the block's position in the running chain state.
///
/// The output's compact block carries zero placeholder tree sizes;
/// [`position_canonical_block`] stamps the final commitment-tree position
/// before encoding the proto and validating against any source-supplied
/// observation.
pub fn prepare_canonical_block(
    source_block: &SourceBlock,
    activations: &NetworkUpgradeActivations,
    raw_blob_policy: RawBlobPolicy,
) -> Result<PreparedCanonicalBlock, CanonicalBlockConstructionError> {
    prepare_canonical_block_for_retention(
        source_block,
        activations,
        raw_blob_policy.to_retention().into(),
    )
}

#[allow(
    clippy::too_many_lines,
    reason = "one parse-and-construct pipeline keeps stage timing and field ownership auditable"
)]
pub(crate) fn prepare_canonical_block_for_retention(
    source_block: &SourceBlock,
    activations: &NetworkUpgradeActivations,
    retention: CanonicalBlockRetention,
) -> Result<PreparedCanonicalBlock, CanonicalBlockConstructionError> {
    let raw_blob_retention = retention.raw_blobs;
    validate_source_block_payload(source_block)?;
    let decoded_block =
        measure_canonical_construction_stage("block_parse", || decode_source_block(source_block))?;
    measure_canonical_construction_stage("identity_validation", || {
        validate_decoded_block_identity(&decoded_block, source_block)
    })?;
    let prepared_transactions = measure_canonical_construction_stage("transaction_facts", || {
        prepare_canonical_transactions(
            &decoded_block,
            source_block,
            activations,
            raw_blob_retention.retains_transaction_blobs(),
        )
    })?;
    let (compact_transactions, tree_size_additions) =
        measure_canonical_construction_stage("compact_artifacts", || {
            compact_transactions(&decoded_block, &prepared_transactions.facts)
        })?;
    let block_header = measure_canonical_construction_stage("block_header_artifact", || {
        Ok(decoded_block.header().block_header_artifact(
            source_block.height,
            usize_to_u64_saturating(source_block.raw_block_bytes.len()),
        ))
    })?;
    let block_blob = measure_canonical_construction_stage("block_blob", || {
        Ok(if raw_blob_retention.retains_block_blobs() {
            Some(BlockBlobArtifact::new(
                block_header.height,
                block_header.block_hash,
                block_header.parent_hash,
                source_block.raw_block_bytes.clone(),
            ))
        } else {
            record_raw_blob_disabled("block_blob", 1);
            None
        })
    })?;
    let header_solution = if retention.retains_separate_solution() {
        Some(
            zinder_store::light_client_proofs::extract_solution(&source_block.raw_block_bytes)
                .map_err(
                    |source| CanonicalBlockConstructionError::HeaderSolutionInvalid { source },
                )?,
        )
    } else {
        None
    };
    let partial_compact_block = CompactBlock::new(
        BlockId::new(source_block.height, source_block.hash),
        source_block.parent_hash,
        source_block.block_time_seconds,
        compact_transactions,
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;

    let facts = CanonicalBlockFacts {
        block_header,
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
            &source_block.raw_block_bytes,
        ),
        transactions: prepared_transactions.facts,
    };
    let replay_envelope = measure_canonical_construction_stage("block_replay", || {
        Ok(encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?)
    })?;

    Ok(PreparedCanonicalBlock {
        facts,
        replay_envelope,
        retained_raw_blobs: RetainedRawBlobs {
            block_blob,
            transaction_blobs: prepared_transactions.transaction_blobs,
            header_solution,
        },
        partial_compact_block,
        tree_size_additions,
    })
}

/// Positions one prepared block at its ordered commitment-tree position.
///
/// Applies `prepared.tree_size_additions` to `running_tree_sizes`, stamps
/// the final `chain_metadata` into the compact block, and returns the
/// positioned [`PositionedCanonicalBlock`].
/// Mutates `running_tree_sizes` in place so a sequential loop can carry
/// it forward across blocks.
pub fn position_canonical_block(
    prepared: PreparedCanonicalBlock,
    running_tree_sizes: &mut CommitmentTreeSizes,
) -> Result<PositionedCanonicalBlock, CanonicalBlockConstructionError> {
    let PreparedCanonicalBlock {
        facts,
        replay_envelope,
        retained_raw_blobs,
        partial_compact_block,
        tree_size_additions,
    } = prepared;

    let final_tree_sizes = running_tree_sizes.checked_add(tree_size_additions)?;

    let parts = partial_compact_block.into_parts();
    let compact_block = CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        parts.transactions,
        final_tree_sizes.chain_metadata(),
    )?;
    *running_tree_sizes = final_tree_sizes;

    Ok(PositionedCanonicalBlock {
        facts,
        replay_envelope,
        retained_raw_blobs,
        compact_block,
        tip_metadata: final_tree_sizes.tip_metadata(),
    })
}

struct PreparedCanonicalTransactions {
    facts: Vec<CanonicalTransactionFacts>,
    transaction_blobs: Vec<TransactionBlobArtifact>,
}

fn prepare_canonical_transactions(
    decoded_block: &DecodedBlock,
    source_block: &SourceBlock,
    activations: &NetworkUpgradeActivations,
    retain_transaction_blobs: bool,
) -> Result<PreparedCanonicalTransactions, CanonicalBlockConstructionError> {
    let mut transactions = Vec::with_capacity(decoded_block.transactions().len());
    let mut transaction_blobs = Vec::new();

    for (tx_index_in_block, transaction) in decoded_block.transactions().iter().enumerate() {
        let tx_index_in_block = u32::try_from(tx_index_in_block)
            .map_err(|_| CanonicalBlockConstructionError::TransactionIndexOverflow)?;
        let raw_transaction_bytes = source_block
            .raw_block_bytes
            .get(transaction.byte_range())
            .ok_or(
                CanonicalBlockConstructionError::TransactionByteRangeMismatch {
                    block_byte_count: source_block.raw_block_bytes.len(),
                },
            )?;
        let fact_set = transaction
            .public_fact_set(Some(source_block.height), activations)
            .map_err(
                |source| CanonicalBlockConstructionError::TransactionFactsParseFailed {
                    reason: source.to_string(),
                },
            )?;
        if retain_transaction_blobs {
            transaction_blobs.push(TransactionBlobArtifact::new(
                TransactionLocation::new(
                    fact_set.public_facts.transaction_id,
                    source_block.height,
                    source_block.hash,
                    tx_index_in_block,
                ),
                raw_transaction_bytes.to_vec(),
            ));
        } else {
            record_raw_blob_disabled("transaction_blob", 1);
        }
        transactions.push(CanonicalTransactionFacts {
            public_facts: fact_set.public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                raw_transaction_bytes,
            ),
            intrinsic_value_balances: fact_set.intrinsic_value_balances,
            transparent_inputs: fact_set.transparent_inputs,
            transparent_outputs: fact_set.transparent_outputs,
            post_quantum_inputs: fact_set.post_quantum_inputs,
            lockbox_deposits: fact_set.lockbox_deposits,
        });
    }

    Ok(PreparedCanonicalTransactions {
        facts: transactions,
        transaction_blobs,
    })
}

fn record_raw_blob_disabled(table: &'static str, row_count: u64) {
    metrics::counter!("zinder_ingest_raw_blob_disabled_total", "table" => table)
        .increment(row_count);
}

fn record_canonical_construction_stage<T>(
    stage: &'static str,
    started_at: Instant,
    outcome: &Result<T, CanonicalBlockConstructionError>,
) {
    metrics::histogram!(
        "zinder_ingest_canonical_block_construction_stage_duration_seconds",
        "stage" => stage,
        "status" => if outcome.is_ok() { "ok" } else { "error" }
    )
    .record(started_at.elapsed());
}

fn measure_canonical_construction_stage<T>(
    stage: &'static str,
    operation: impl FnOnce() -> Result<T, CanonicalBlockConstructionError>,
) -> Result<T, CanonicalBlockConstructionError> {
    let started_at = Instant::now();
    let outcome = operation();
    record_canonical_construction_stage(stage, started_at, &outcome);
    outcome
}

fn usize_to_u64_saturating(amount: usize) -> u64 {
    u64::try_from(amount).unwrap_or(u64::MAX)
}

fn validate_source_block_payload(
    source_block: &SourceBlock,
) -> Result<(), CanonicalBlockConstructionError> {
    if source_block.raw_block_bytes.is_empty() {
        return Err(CanonicalBlockConstructionError::EmptySourcePayload);
    }

    Ok(())
}

/// Decodes the source bytes as exactly one block whose transactions match
/// its header Merkle root.
fn decode_source_block(
    source_block: &SourceBlock,
) -> Result<DecodedBlock, CanonicalBlockConstructionError> {
    decode_block(&source_block.raw_block_bytes).map_err(block_decode_error)
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "every decode refusal without its own construction variant keeps the decoder's description"
)]
fn block_decode_error(error: DecodeError) -> CanonicalBlockConstructionError {
    match error {
        DecodeError::TrailingBytes {
            consumed_byte_count,
            total_byte_count,
        } => CanonicalBlockConstructionError::SourcePayloadNotFullyConsumed {
            consumed_byte_count,
            source_byte_count: total_byte_count,
        },
        DecodeError::MissingCoinbase => {
            CanonicalBlockConstructionError::ParsedBlockMissingCoinbaseHeight
        }
        DecodeError::TransactionMerkleRootMismatch { header, computed } => {
            CanonicalBlockConstructionError::TransactionMerkleRootMismatch {
                header: encode_rpc_merkle_root_hex(header),
                computed: encode_rpc_merkle_root_hex(computed),
            }
        }
        DecodeError::DuplicateTransactionId { transaction_id } => {
            CanonicalBlockConstructionError::DuplicateTransactionId {
                transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            }
        }
        source => CanonicalBlockConstructionError::BlockParseFailed { source },
    }
}

fn validate_decoded_block_identity(
    decoded_block: &DecodedBlock,
    source_block: &SourceBlock,
) -> Result<(), CanonicalBlockConstructionError> {
    let parsed_height = decoded_block
        .coinbase_height()
        .ok_or(CanonicalBlockConstructionError::ParsedBlockMissingCoinbaseHeight)?;
    if parsed_height != source_block.height {
        return Err(CanonicalBlockConstructionError::SourceBlockMismatch {
            field: BlockMismatchField::Height,
            expected: source_block.height.value().to_string(),
            actual: parsed_height.value().to_string(),
        });
    }

    let header = decoded_block.header();
    validate_hash_field(
        BlockMismatchField::Hash,
        source_block.hash,
        header.block_hash(),
    )?;
    validate_hash_field(
        BlockMismatchField::ParentHash,
        source_block.parent_hash,
        header.previous_block_hash(),
    )?;

    let parsed_time = u32::try_from(header.time()).map_err(|_| {
        CanonicalBlockConstructionError::CountOverflow {
            field: "parsed block time",
        }
    })?;
    if parsed_time != source_block.block_time_seconds {
        return Err(CanonicalBlockConstructionError::SourceBlockMismatch {
            field: BlockMismatchField::Time,
            expected: source_block.block_time_seconds.to_string(),
            actual: parsed_time.to_string(),
        });
    }

    Ok(())
}

fn validate_hash_field(
    field: BlockMismatchField,
    expected: BlockHash,
    actual: BlockHash,
) -> Result<(), CanonicalBlockConstructionError> {
    if actual == expected {
        return Ok(());
    }
    Err(CanonicalBlockConstructionError::SourceBlockMismatch {
        field,
        expected: encode_rpc_block_hash_hex(expected),
        actual: encode_rpc_block_hash_hex(actual),
    })
}

fn compact_transactions(
    decoded_block: &DecodedBlock,
    canonical_transactions: &[CanonicalTransactionFacts],
) -> Result<(Vec<CompactTransaction>, CommitmentTreeSizes), CanonicalBlockConstructionError> {
    let decoded_transactions = decoded_block.transactions();
    if decoded_transactions.len() != canonical_transactions.len() {
        return Err(
            CanonicalBlockConstructionError::TransactionFactCountMismatch {
                parsed_transaction_count: decoded_transactions.len(),
                canonical_fact_count: canonical_transactions.len(),
            },
        );
    }
    let mut compact_transactions = Vec::new();
    let mut tree_size_additions = CommitmentTreeSizes::default();

    for (transaction_index, (transaction, canonical_transaction)) in decoded_transactions
        .iter()
        .zip(canonical_transactions)
        .enumerate()
    {
        let index = u64::try_from(transaction_index).map_err(|_| {
            CanonicalBlockConstructionError::CountOverflow {
                field: "transaction index",
            }
        })?;
        let mut scan_data = transaction.compact_transaction_data().map_err(|source| {
            CanonicalBlockConstructionError::CompactTransactionBuildFailed { index, source }
        })?;
        scan_data.fee_zat =
            derive_lightwalletd_compact_fee(canonical_transaction.fee_facts()).map(u64::from);
        let compact_transaction = CompactTransaction {
            index,
            transaction_id: canonical_transaction.public_facts.transaction_id,
            data: scan_data,
        };
        tree_size_additions = tree_size_additions.checked_add(CommitmentTreeSizes {
            sapling: count_to_u32(
                compact_transaction.data.sapling_outputs.len(),
                "Sapling output count",
            )?,
            orchard: count_to_u32(
                compact_transaction.data.orchard_actions.len(),
                "Orchard action count",
            )?,
            ironwood: count_to_u32(
                compact_transaction.data.ironwood_actions.len(),
                "Ironwood action count",
            )?,
        })?;

        if compact_transaction_has_payload(&compact_transaction) {
            compact_transactions.push(compact_transaction);
        }
    }

    Ok((compact_transactions, tree_size_additions))
}

fn compact_transaction_has_payload(transaction: &CompactTransaction) -> bool {
    !transaction.data.sapling_spends.is_empty()
        || !transaction.data.sapling_outputs.is_empty()
        || !transaction.data.orchard_actions.is_empty()
        || !transaction.data.ironwood_actions.is_empty()
        || !transaction.data.transparent_inputs.is_empty()
        || !transaction.data.transparent_outputs.is_empty()
        || !transaction.data.post_quantum_inputs.is_empty()
        || !transaction.data.post_quantum_outputs.is_empty()
}

fn count_to_u32(count: usize, field: &'static str) -> Result<u32, CanonicalBlockConstructionError> {
    u32::try_from(count).map_err(|_| CanonicalBlockConstructionError::CountOverflow { field })
}

#[cfg(test)]
#[path = "artifact_builder_tests.rs"]
pub(crate) mod tests;
