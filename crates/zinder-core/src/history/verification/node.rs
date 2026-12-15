//! Strict ZIP 221 node decoding with checked aggregation.
//!
//! This codec deliberately does not reuse `zcash_history`: its decoder accepts
//! trailing bytes and its combine panics when aggregate work overflows, and an
//! independent reading keeps the writer's encoding under test.

use blake2b_simd::Params;
use primitive_types::U256;

use super::difficulty::block_work;
use super::reader::{Malformed, Reader, put_compact_size};
use crate::ConsensusBranchId;
use crate::history::HistoryVersion;

/// Longest V3 node: every `CompactSize` field takes nine bytes.
const MAX_NODE_LEN: usize = 317;

/// One shielded pool's roots and transaction count across a node's span.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PoolSpan {
    pub(super) first_root: [u8; 32],
    pub(super) last_root: [u8; 32],
    pub(super) transactions: u64,
}

impl PoolSpan {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Malformed> {
        let first_root = reader.array()?;
        let last_root = reader.array()?;
        let transactions = reader.compact_size()?;
        Ok(Self {
            first_root,
            last_root,
            transactions,
        })
    }

    fn join(left: &Self, right: &Self) -> Result<Self, Malformed> {
        Ok(Self {
            first_root: left.first_root,
            last_root: right.last_root,
            transactions: left
                .transactions
                .checked_add(right.transactions)
                .ok_or(Malformed)?,
        })
    }

    fn join_optional(left: Option<&Self>, right: Option<&Self>) -> Result<Option<Self>, Malformed> {
        match (left, right) {
            (None, None) => Ok(None),
            (Some(left), Some(right)) => Self::join(left, right).map(Some),
            (None, Some(_)) | (Some(_), None) => Err(Malformed),
        }
    }

    fn put(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.first_root);
        output.extend_from_slice(&self.last_root);
        put_compact_size(output, self.transactions);
    }

    fn is_single_block(&self) -> bool {
        self.first_root == self.last_root
    }
}

/// A decoded history node: a leaf for one block or the parent of two subtrees.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct HistoryNode {
    /// Block hash for a leaf, or the hash of both children for a parent.
    pub(super) commitment: [u8; 32],
    pub(super) first_time: u32,
    pub(super) last_time: u32,
    pub(super) first_bits: u32,
    pub(super) last_bits: u32,
    /// Sapling transactions are counted in the V1 fields with its roots.
    pub(super) sapling: PoolSpan,
    pub(super) work: U256,
    pub(super) first_height: u64,
    pub(super) last_height: u64,
    pub(super) orchard: Option<PoolSpan>,
    pub(super) ironwood: Option<PoolSpan>,
}

impl HistoryNode {
    /// Decodes exactly one canonical node of `version`.
    pub(super) fn decode(version: HistoryVersion, bytes: &[u8]) -> Result<Self, Malformed> {
        if bytes.len() > MAX_NODE_LEN {
            return Err(Malformed);
        }
        let mut reader = Reader::new(bytes);
        let commitment = reader.array()?;
        let first_time = reader.u32_le()?;
        let last_time = reader.u32_le()?;
        let first_bits = reader.u32_le()?;
        let last_bits = reader.u32_le()?;
        let first_sapling_root = reader.array()?;
        let last_sapling_root = reader.array()?;
        let work = U256::from_little_endian(&reader.array::<32>()?);
        let first_height = reader.compact_size()?;
        let last_height = reader.compact_size()?;
        let sapling = PoolSpan {
            first_root: first_sapling_root,
            last_root: last_sapling_root,
            transactions: reader.compact_size()?,
        };
        let (orchard, ironwood) = match version {
            HistoryVersion::V1 => (None, None),
            HistoryVersion::V2 => (Some(PoolSpan::read(&mut reader)?), None),
            HistoryVersion::V3 => (
                Some(PoolSpan::read(&mut reader)?),
                Some(PoolSpan::read(&mut reader)?),
            ),
        };
        reader.finish()?;
        if first_height > last_height {
            return Err(Malformed);
        }
        Ok(Self {
            commitment,
            first_time,
            last_time,
            first_bits,
            last_bits,
            sapling,
            work,
            first_height,
            last_height,
            orchard,
            ironwood,
        })
    }

    /// Appends the consensus encoding, which `decode` accepts byte for byte.
    pub(super) fn put(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.commitment);
        output.extend_from_slice(&self.first_time.to_le_bytes());
        output.extend_from_slice(&self.last_time.to_le_bytes());
        output.extend_from_slice(&self.first_bits.to_le_bytes());
        output.extend_from_slice(&self.last_bits.to_le_bytes());
        output.extend_from_slice(&self.sapling.first_root);
        output.extend_from_slice(&self.sapling.last_root);
        let mut work = [0_u8; 32];
        self.work.to_little_endian(&mut work);
        output.extend_from_slice(&work);
        put_compact_size(output, self.first_height);
        put_compact_size(output, self.last_height);
        put_compact_size(output, self.sapling.transactions);
        for pool in [&self.orchard, &self.ironwood].into_iter().flatten() {
            pool.put(output);
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(MAX_NODE_LEN);
        self.put(&mut output);
        output
    }

    /// Returns the parent of two adjacent subtrees, refusing any overflow.
    pub(super) fn combine(
        branch_id: ConsensusBranchId,
        left: &Self,
        right: &Self,
    ) -> Result<Self, Malformed> {
        if left.last_height.checked_add(1) != Some(right.first_height) {
            return Err(Malformed);
        }
        let mut children = Vec::with_capacity(2 * MAX_NODE_LEN);
        left.put(&mut children);
        right.put(&mut children);
        Ok(Self {
            commitment: history_hash(branch_id, &children),
            first_time: left.first_time,
            last_time: right.last_time,
            first_bits: left.first_bits,
            last_bits: right.last_bits,
            sapling: PoolSpan::join(&left.sapling, &right.sapling)?,
            work: left.work.checked_add(right.work).ok_or(Malformed)?,
            first_height: left.first_height,
            last_height: right.last_height,
            orchard: PoolSpan::join_optional(left.orchard.as_ref(), right.orchard.as_ref())?,
            ironwood: PoolSpan::join_optional(left.ironwood.as_ref(), right.ironwood.as_ref())?,
        })
    }

    /// Whether this node covers exactly `first..=last`.
    pub(super) fn spans(&self, first: u64, last: u64) -> bool {
        self.first_height == first && self.last_height == last
    }

    /// Whether this is a well-formed leaf for the block at `height`.
    pub(super) fn is_leaf_at(&self, height: u64) -> bool {
        self.spans(height, height)
            && self.first_time == self.last_time
            && self.first_bits == self.last_bits
            && self.sapling.is_single_block()
            && [&self.orchard, &self.ironwood]
                .into_iter()
                .flatten()
                .all(PoolSpan::is_single_block)
            && block_work(self.first_bits) == Some(self.work)
    }
}

/// ZIP 221 `hashChainHistoryRoot` of a tree whose bagged peaks form `root`.
pub(super) fn history_root(branch_id: ConsensusBranchId, root: &HistoryNode) -> [u8; 32] {
    history_hash(branch_id, &root.encode())
}

fn history_hash(branch_id: ConsensusBranchId, bytes: &[u8]) -> [u8; 32] {
    let mut personal = [0_u8; 16];
    personal[..12].copy_from_slice(b"ZcashHistory");
    personal[12..].copy_from_slice(&branch_id.value().to_le_bytes());
    let digest = Params::new()
        .hash_length(32)
        .personal(&personal)
        .to_state()
        .update(bytes)
        .finalize();
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest.as_bytes());
    hash
}
