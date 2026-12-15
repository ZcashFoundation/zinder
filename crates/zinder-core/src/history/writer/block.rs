//! Facts of one block as its header commits to them and its leaf records them.

use super::node::{LeafFields, PoolTransactionCounts};
use super::work::block_work;
use crate::history::{HistoryEpoch, HistoryError, HistoryVersion};
use crate::wire::encode_internal_block_hash;
use crate::{
    BlockFinalNoteCommitmentRoots, BlockHeaderArtifact, FinalNoteCommitmentRoot,
    TransactionPublicFacts,
};

/// ZIP 244 authorizing data commitment of a transaction before version 5.
const PRE_V5_AUTH_DIGEST: [u8; 32] = [0xff; 32];

/// Transaction facts of one block that the history tree commits to.
pub(super) struct BlockTransactions {
    pub(super) counts: PoolTransactionCounts,
    auth_digests: Vec<[u8; 32]>,
}

impl BlockTransactions {
    /// Reads every transaction of a block, in block order.
    pub(super) fn read<'a>(
        transactions: impl IntoIterator<Item = &'a TransactionPublicFacts>,
    ) -> Result<Self, HistoryError> {
        let mut counts = PoolTransactionCounts::default();
        let mut auth_digests = Vec::new();
        for transaction in transactions {
            if !transaction.version.is_supported() || !transaction.unsupported_sections.is_empty() {
                return Err(HistoryError::InvalidTransactions);
            }
            let auth_digest = match (
                transaction.version.effective_version() >= 5,
                transaction.auth_digest,
            ) {
                (true, Some(digest)) => digest.as_bytes(),
                (false, None) => PRE_V5_AUTH_DIGEST,
                (true, None) | (false, Some(_)) => {
                    return Err(HistoryError::InvalidTransactions);
                }
            };
            auth_digests.push(auth_digest);
            let components = transaction.counts;
            counts.sapling += u64::from(
                components.sapling_spend_count != 0 || components.sapling_output_count != 0,
            );
            counts.orchard += u64::from(components.orchard_action_count != 0);
            counts.ironwood += u64::from(components.ironwood_action_count != 0);
        }
        // Every block has a coinbase transaction.
        if auth_digests.is_empty() {
            return Err(HistoryError::InvalidTransactions);
        }
        Ok(Self {
            counts,
            auth_digests,
        })
    }

    /// The ZIP 244 `hashAuthDataRoot`: a Merkle tree over the authorizing
    /// data commitments, padded with zero leaves to a power of two.
    pub(super) fn auth_data_root(self) -> [u8; 32] {
        let mut layer = self.auth_digests;
        let padded = layer.len().next_power_of_two();
        layer.resize(padded, [0; 32]);
        for depth in (0..padded.ilog2()).rev() {
            for index in 0..(1_usize << depth) {
                let parent = blake2b_256(
                    b"ZcashAuthDatHash",
                    &[&layer[2 * index], &layer[2 * index + 1]],
                );
                layer[index] = parent;
            }
        }
        layer.first().copied().unwrap_or([0; 32])
    }
}

/// The ZIP 244 `hashBlockCommitments` of a block from NU5 onward.
pub(super) fn block_commitments(history_root: &[u8; 32], auth_data_root: &[u8; 32]) -> [u8; 32] {
    blake2b_256(
        b"ZcashBlockCommit",
        &[history_root, auth_data_root, &[0; 32]],
    )
}

fn blake2b_256(personalization: &[u8; 16], parts: &[&[u8; 32]]) -> [u8; 32] {
    let mut state = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(personalization)
        .to_state();
    for part in parts {
        state.update(*part);
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(state.finalize().as_bytes());
    digest
}

/// Derives a block's leaf fields from its stored facts.
pub(super) fn leaf_fields(
    epoch: HistoryEpoch,
    header: &BlockHeaderArtifact,
    roots: &BlockFinalNoteCommitmentRoots,
    counts: PoolTransactionCounts,
) -> Result<LeafFields, HistoryError> {
    if roots.height != header.height || roots.block_hash != header.block_hash {
        return Err(HistoryError::InvalidRoots);
    }
    let time = u32::try_from(header.block_time).map_err(|_| HistoryError::InvalidHeader)?;
    let work = block_work(header.bits)?;
    // Roots arrive in RPC display order, which reverses Sapling's encoding.
    let mut sapling_root = roots.sapling.ok_or(HistoryError::InvalidRoots)?.as_bytes();
    sapling_root.reverse();
    let required = |root: Option<FinalNoteCommitmentRoot>| {
        root.map(FinalNoteCommitmentRoot::as_bytes)
            .ok_or(HistoryError::InvalidRoots)
    };
    let (orchard_root, ironwood_root) = match epoch.version {
        HistoryVersion::V1 => ([0; 32], [0; 32]),
        HistoryVersion::V2 => (required(roots.orchard)?, [0; 32]),
        HistoryVersion::V3 => (required(roots.orchard)?, required(roots.ironwood)?),
    };
    Ok(LeafFields {
        branch_id: epoch.branch_id.value(),
        block_hash: encode_internal_block_hash(header.block_hash),
        time,
        bits: header.bits,
        work,
        height: u64::from(header.height.value()),
        sapling_root,
        orchard_root,
        ironwood_root,
        counts,
    })
}
