//! Engine-independent ZIP 221 storage and proof assembly.
//!
//! One row per retained height owns the leaf and the complete subtrees
//! finished by that block. A suffix replacement therefore has exactly the
//! same deletion boundary as the header index, including across upgrades.

use zinder_core::{
    BlockFinalNoteCommitmentRoots, BlockHeaderArtifact, Network, NetworkUpgradeActivations,
    history::{HistoryAppend, HistoryError, HistoryTree, HistoryVersion, MAX_HISTORY_NODE_BYTES},
};

use crate::{CanonicalBuildBlock, RawBlobRetention};

mod plan;

pub use plan::{HistoryProofPlan, HistorySeed};
pub use zinder_core::history::extract_solution;

const ROW_VERSION: u8 = 1;
const MAX_LEVELS: usize = u32::BITS as usize;

/// Block-local inputs available to the ordered writer before raw bytes are dropped.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProofInput {
    /// Final pool roots computed from the same block as the canonical checkpoints.
    pub roots: BlockFinalNoteCommitmentRoots,
    /// Separate Equihash solution for a store without raw block retention.
    pub solution: Option<Vec<u8>>,
}

/// Number of trailing solution bytes a reader can omit from a non-committing row.
///
/// Full-block stores have no suffix. Regtest and unknown networks have no
/// fixed length, so readers must fetch their complete rows.
#[must_use]
pub const fn fixed_row_solution_bytes(
    network: Network,
    retention: RawBlobRetention,
) -> Option<u16> {
    match (retention.full_blocks(), network) {
        (true, _) => Some(0),
        (false, Network::ZcashMainnet | Network::ZcashTestnet) => Some(1_344),
        _ => None,
    }
}

/// Checks the previous history commitment and encodes this block's complete nodes.
///
/// # Errors
///
/// Refuses a missing input, header mismatch, unsupported epoch, or invalid commitment.
/// Discard the staging tree if the enclosing commit fails.
pub fn encode_proof_row(
    tree: &mut HistoryTree,
    activations: &NetworkUpgradeActivations,
    block: &CanonicalBuildBlock,
    retention: RawBlobRetention,
) -> Result<Vec<u8>, HistoryError> {
    let input = block
        .proof_input
        .as_deref()
        .ok_or(HistoryError::InvalidRoots)?;
    let header = &block.facts.block_header;
    let solution = input.solution.as_deref();
    let raw = block
        .block_blob
        .as_ref()
        .map(|blob| blob.raw_block_bytes.as_slice());
    if raw.is_some() != retention.full_blocks() {
        return Err(HistoryError::InvalidHeader);
    }
    if let Some(size) = fixed_row_solution_bytes(activations.network(), retention)
        && solution.unwrap_or_default().len() != usize::from(size)
    {
        return Err(HistoryError::InvalidHeader);
    }
    check_header(header, solution, raw)?;
    let append = tree.append(
        activations,
        header,
        input.roots,
        block.facts.transactions.iter().map(|tx| &tx.public_facts),
    )?;
    encode_row(&append, solution)
}

/// Reassembles the exact consensus header and checks the pinned block hash.
///
/// # Errors
///
/// Refuses inconsistent retention, malformed rows, or a header for a different block.
pub fn consensus_header(
    header: &BlockHeaderArtifact,
    encoded_row: &[u8],
    raw_block: Option<&[u8]>,
) -> Result<Vec<u8>, HistoryError> {
    let row = Row::decode(encoded_row)?;
    check_header(header, row.solution, raw_block)
}

fn check_header(
    header: &BlockHeaderArtifact,
    solution: Option<&[u8]>,
    raw_block: Option<&[u8]>,
) -> Result<Vec<u8>, HistoryError> {
    match (solution, raw_block) {
        (None, Some(raw)) => zinder_core::history::consensus_header_from_block(header, raw),
        (Some(solution), None) => {
            zinder_core::history::consensus_header_from_solution(header, solution)
        }
        _ => Err(HistoryError::InvalidHeader),
    }
}

fn encode_row(append: &HistoryAppend, solution: Option<&[u8]>) -> Result<Vec<u8>, HistoryError> {
    let version = match append.epoch.map(|epoch| epoch.version) {
        None => 0,
        Some(HistoryVersion::V1) => 1,
        Some(HistoryVersion::V2) => 2,
        Some(HistoryVersion::V3) => 3,
    };
    let solution = solution.unwrap_or_default();
    let size = u16::try_from(solution.len()).map_err(|_| HistoryError::InvalidHeader)?;
    let mut bytes = Vec::with_capacity(
        5 + solution.len()
            + 32
            + append
                .nodes
                .iter()
                .map(|node| node.len() + 2)
                .sum::<usize>(),
    );
    let count = u8::try_from(append.nodes.len()).map_err(|_| HistoryError::InvalidNode)?;
    bytes.extend([ROW_VERSION, version, count]);
    bytes.extend(size.to_le_bytes());
    if let Some(auth) = append.auth_data_root {
        bytes.extend(auth);
    }
    for node in &append.nodes {
        let len = u16::try_from(node.len()).map_err(|_| HistoryError::InvalidNode)?;
        bytes.extend(len.to_le_bytes());
        bytes.extend(node);
    }
    bytes.extend(solution);
    Ok(bytes)
}

/// Borrows the ZIP 221 leaf in a complete stored history row.
///
/// # Errors
///
/// Rejects a malformed row or a height without a history leaf.
pub fn history_leaf(row: &[u8]) -> Result<&[u8], HistoryError> {
    Row::decode(row)?
        .nodes
        .first()
        .copied()
        .ok_or(HistoryError::InvalidLeaf)
}

struct Row<'a> {
    version: Option<HistoryVersion>,
    auth: Option<[u8; 32]>,
    solution: Option<&'a [u8]>,
    nodes: Vec<&'a [u8]>,
}

impl<'a> Row<'a> {
    fn decode(bytes: &'a [u8]) -> Result<Self, HistoryError> {
        Self::decode_prefix(bytes, 0)
    }

    fn decode_prefix(mut bytes: &'a [u8], omitted_solution: u16) -> Result<Self, HistoryError> {
        let [format, tag, count, lo, hi] = take_array(&mut bytes)?;
        let version = match tag {
            0 => None,
            1 => Some(HistoryVersion::V1),
            2 => Some(HistoryVersion::V2),
            3 => Some(HistoryVersion::V3),
            _ => return Err(HistoryError::InvalidNode),
        };
        if format != ROW_VERSION
            || usize::from(count) > MAX_LEVELS
            || (count == 0) != version.is_none()
        {
            return Err(HistoryError::InvalidNode);
        }
        let auth = (tag >= 2).then(|| take_array(&mut bytes)).transpose()?;
        let mut nodes = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let len = usize::from(u16::from_le_bytes(take_array(&mut bytes)?));
            if !(1..=MAX_HISTORY_NODE_BYTES).contains(&len) {
                return Err(HistoryError::InvalidNode);
            }
            let (node, rest) = bytes
                .split_at_checked(len)
                .ok_or(HistoryError::InvalidNode)?;
            nodes.push(node);
            bytes = rest;
        }
        let len = u16::from_le_bytes([lo, hi]);
        let complete = omitted_solution == 0 && bytes.len() == usize::from(len);
        let projected = omitted_solution == len && bytes.is_empty();
        if !matches!(len, 0 | 36 | 1344) || !(complete || projected) {
            return Err(HistoryError::InvalidHeader);
        }
        Ok(Self {
            version,
            auth,
            solution: (!bytes.is_empty()).then_some(bytes),
            nodes,
        })
    }
}

fn take_array<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], HistoryError> {
    let (part, rest) = bytes.split_first_chunk().ok_or(HistoryError::InvalidNode)?;
    *bytes = rest;
    Ok(*part)
}
