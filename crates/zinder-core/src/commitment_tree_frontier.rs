//! Serial validation of canonical note-commitment frontiers for wallets and writers.

use incrementalmerkletree::{
    Hashable, Position,
    frontier::{CommitmentTree, Frontier},
};
use orchard::tree::MerkleHashOrchard;
use sapling::Node as SaplingNode;
use std::{collections::VecDeque, io::Cursor};
use thiserror::Error;
use zcash_primitives::merkle_tree::{HashSer, read_commitment_tree, write_commitment_tree};

use crate::{FinalNoteCommitmentRoot, ShieldedProtocol};

/// Maximum canonical Zebra `finalState` size admitted for one commitment tree.
pub const MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES: usize = 1_090;
pub(super) const NOTE_COMMITMENT_TREE_DEPTH: u8 = 32;
/// Number of recently derived frontier roots kept for reuse.
///
/// Following one block validates the visible-tip frontier and the next
/// frontier of each of the three pools, so the bound covers that working set
/// with room for a replacement parent.
pub(super) const FRONTIER_ROOT_MEMO_CAPACITY: usize = 16;

/// A validated note-commitment-tree frontier of one shielded pool.
///
/// `final_state_bytes` contains the canonical legacy `CommitmentTree`
/// encoding used by `z_gettreestate`. `final_root` preserves Zebra's RPC
/// display byte order, which is reversed for Sapling and direct for Orchard
/// and Ironwood.
///
/// The frontier keeps the pool it was validated for, because neither its
/// bytes nor its root identify that pool: every empty tree encodes as the
/// same bytes, and Orchard and Ironwood trees share a hash function.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct CommitmentTreeFrontier {
    /// Shielded pool whose tree this frontier encodes.
    pub(super) protocol: ShieldedProtocol,
    /// Number of note commitments represented by this frontier.
    pub(super) tree_size: u32,
    /// Root computed from `final_state_bytes`, in Zebra RPC display order.
    pub(super) final_root: FinalNoteCommitmentRoot,
    /// Canonical `z_gettreestate` `finalState` bytes.
    pub(super) final_state_bytes: Box<[u8]>,
}

impl CommitmentTreeFrontier {
    /// Constructs the canonical empty frontier for an active shielded pool.
    #[must_use]
    pub fn empty(protocol: ShieldedProtocol) -> Self {
        match protocol {
            ShieldedProtocol::Sapling => {
                empty_frontier::<SaplingNode>(protocol, sapling_root_bytes_in_rpc_order)
            }
            ShieldedProtocol::Orchard | ShieldedProtocol::Ironwood => {
                empty_frontier::<MerkleHashOrchard>(protocol, orchard_root_bytes_in_rpc_order)
            }
        }
    }

    /// Validates and constructs one canonical Zebra commitment-tree frontier.
    ///
    /// The official Zcash codecs must accept the legacy `finalState` bytes,
    /// their canonical re-encoding must be byte-identical, and the derived
    /// root must equal `final_root` in Zebra RPC display order.
    ///
    /// The encoding checks and the root comparison run on every call. The
    /// root derivation itself is reused from a small thread-local memo when
    /// the same protocol and exact bytes were derived recently, because the
    /// root is a pure function of them.
    pub fn from_canonical_final_state(
        protocol: ShieldedProtocol,
        final_root: FinalNoteCommitmentRoot,
        final_state_bytes: impl Into<Box<[u8]>>,
    ) -> Result<Self, CommitmentTreeFrontierValidationError> {
        let frontier = Self::from_canonical_encoding(protocol, final_state_bytes.into())?;
        if frontier.final_root != final_root {
            return Err(CommitmentTreeFrontierValidationError::RootMismatch);
        }
        Ok(frontier)
    }

    /// Validates canonical `finalState` bytes and derives their root.
    fn from_canonical_encoding(
        protocol: ShieldedProtocol,
        final_state_bytes: Box<[u8]>,
    ) -> Result<Self, CommitmentTreeFrontierValidationError> {
        match protocol {
            ShieldedProtocol::Sapling => canonical_frontier::<SaplingNode>(
                protocol,
                final_state_bytes,
                sapling_root_bytes_in_rpc_order,
            ),
            ShieldedProtocol::Orchard | ShieldedProtocol::Ironwood => {
                canonical_frontier::<MerkleHashOrchard>(
                    protocol,
                    final_state_bytes,
                    orchard_root_bytes_in_rpc_order,
                )
            }
        }
    }

    /// Returns the shielded pool whose tree this frontier encodes.
    #[must_use]
    pub const fn protocol(&self) -> ShieldedProtocol {
        self.protocol
    }

    /// Returns the number of note commitments represented by this frontier.
    #[must_use]
    pub const fn tree_size(&self) -> u32 {
        self.tree_size
    }

    /// Returns the validated root in Zebra RPC display order.
    #[must_use]
    pub const fn final_root(&self) -> FinalNoteCommitmentRoot {
        self.final_root
    }

    /// Returns the canonical `z_gettreestate` `finalState` bytes.
    #[must_use]
    pub fn final_state_bytes(&self) -> &[u8] {
        &self.final_state_bytes
    }

    /// Consumes the frontier and returns its `finalState` bytes without copying.
    #[must_use]
    pub fn into_final_state_bytes(self) -> Box<[u8]> {
        self.final_state_bytes
    }
}

pub(super) fn sapling_root_bytes_in_rpc_order(root: &SaplingNode) -> [u8; 32] {
    let mut root_bytes = root.to_bytes();
    root_bytes.reverse();
    root_bytes
}

pub(super) fn orchard_root_bytes_in_rpc_order(root: &MerkleHashOrchard) -> [u8; 32] {
    root.to_bytes()
}

fn empty_frontier<Node>(
    protocol: ShieldedProtocol,
    root_bytes_in_rpc_order: impl Fn(&Node) -> [u8; 32],
) -> CommitmentTreeFrontier
where
    Node: Clone + Hashable,
{
    let root = frontier_root(&Frontier::<Node, NOTE_COMMITMENT_TREE_DEPTH>::empty());
    CommitmentTreeFrontier {
        protocol,
        tree_size: 0,
        final_root: FinalNoteCommitmentRoot::from_bytes(root_bytes_in_rpc_order(&root)),
        final_state_bytes: Box::from([0_u8, 0, 0]),
    }
}

/// Invalid canonical Zebra commitment-tree frontier.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum CommitmentTreeFrontierValidationError {
    /// The encoded frontier exceeds the version-1 admission bound.
    #[error("frontier is {byte_count} bytes; maximum is {max_byte_count}")]
    TooLarge {
        /// Observed `finalState` length.
        byte_count: usize,
        /// Maximum accepted `finalState` length.
        max_byte_count: usize,
    },
    /// The bytes are not one exact canonical legacy `CommitmentTree` encoding.
    #[error("invalid commitment-tree frontier encoding: {reason}")]
    InvalidEncoding {
        /// Stable validation reason.
        reason: &'static str,
    },
    /// The official frontier position cannot be represented by the v1 domain size.
    #[error("commitment-tree size {tree_size} does not fit u32")]
    TreeSizeOutOfRange {
        /// Size derived from the canonical frontier.
        tree_size: u64,
    },
    /// The canonical frontier derives a different Zebra-order root.
    #[error("commitment-tree frontier root does not match finalRoot")]
    RootMismatch,
}

pub(super) fn canonical_frontier<Node>(
    protocol: ShieldedProtocol,
    final_state_bytes: Box<[u8]>,
    root_bytes_in_rpc_order: impl Fn(&Node) -> [u8; 32],
) -> Result<CommitmentTreeFrontier, CommitmentTreeFrontierValidationError>
where
    Node: Clone + Hashable + HashSer,
{
    let (frontier, tree_size) = decode_canonical_frontier(&final_state_bytes)?;
    let final_root = memoized_frontier_root(protocol, &final_state_bytes, || {
        root_bytes_in_rpc_order(&frontier_root(&frontier))
    });
    Ok(CommitmentTreeFrontier {
        protocol,
        tree_size,
        final_root,
        final_state_bytes,
    })
}

pub(super) fn decode_canonical_frontier<Node>(
    final_state_bytes: &[u8],
) -> Result<(Frontier<Node, NOTE_COMMITMENT_TREE_DEPTH>, u32), CommitmentTreeFrontierValidationError>
where
    Node: Clone + Hashable + HashSer,
{
    decode_legacy_frontier_checked(final_state_bytes, true)
}

pub(super) fn decode_legacy_frontier_checked<Node>(
    final_state_bytes: &[u8],
    verify_reencoding: bool,
) -> Result<(Frontier<Node, NOTE_COMMITMENT_TREE_DEPTH>, u32), CommitmentTreeFrontierValidationError>
where
    Node: Clone + Hashable + HashSer,
{
    if final_state_bytes.len() > MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES {
        return Err(CommitmentTreeFrontierValidationError::TooLarge {
            byte_count: final_state_bytes.len(),
            max_byte_count: MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES,
        });
    }
    let mut reader = Cursor::new(final_state_bytes);
    let legacy_tree = read_commitment_tree::<Node, _, NOTE_COMMITMENT_TREE_DEPTH>(&mut reader)
        .map_err(|_| CommitmentTreeFrontierValidationError::InvalidEncoding {
            reason: "finalState is not a valid legacy CommitmentTree encoding",
        })?;
    if reader.position() != u64::try_from(final_state_bytes.len()).unwrap_or(u64::MAX) {
        return Err(CommitmentTreeFrontierValidationError::InvalidEncoding {
            reason: "finalState contains trailing bytes",
        });
    }

    let frontier = frontier_from_legacy_tree(&legacy_tree)?;
    let tree_size = frontier.tree_size();
    let tree_size = u32::try_from(tree_size)
        .map_err(|_| CommitmentTreeFrontierValidationError::TreeSizeOutOfRange { tree_size })?;
    if verify_reencoding {
        let canonical_tree = CommitmentTree::from_frontier(&frontier);
        let mut canonical_bytes = Vec::with_capacity(final_state_bytes.len());
        write_commitment_tree(&canonical_tree, &mut canonical_bytes).map_err(|_| {
            CommitmentTreeFrontierValidationError::InvalidEncoding {
                reason: "validated frontier could not be canonically encoded",
            }
        })?;
        if canonical_bytes.as_slice() != final_state_bytes {
            return Err(CommitmentTreeFrontierValidationError::InvalidEncoding {
                reason: "finalState is not the canonical Zebra RPC encoding",
            });
        }
    }
    Ok((frontier, tree_size))
}

#[cfg(test)]
thread_local! {
    pub(super) static ROOT_COMPUTATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };

}

pub(super) fn frontier_root<Node>(frontier: &Frontier<Node, NOTE_COMMITMENT_TREE_DEPTH>) -> Node
where
    Node: Clone + Hashable,
{
    #[cfg(test)]
    ROOT_COMPUTATIONS.set(ROOT_COMPUTATIONS.get().saturating_add(1));
    frontier.root()
}

/// Returns the root of canonical `final_state_bytes`, deriving it only when
/// the memo does not hold it.
///
/// `derive_root` must compute the root of the frontier decoded from exactly
/// `final_state_bytes`, so every memo entry is that pure function's value.
pub(super) fn memoized_frontier_root(
    protocol: ShieldedProtocol,
    final_state_bytes: &[u8],
    derive_root: impl FnOnce() -> [u8; 32],
) -> FinalNoteCommitmentRoot {
    if let Some(final_root) = with_frontier_root_memo(|memo| memo.get(protocol, final_state_bytes))
    {
        return final_root;
    }
    let final_root = FinalNoteCommitmentRoot::from_bytes(derive_root());
    with_frontier_root_memo(|memo| memo.insert(protocol, final_state_bytes, final_root));
    final_root
}

pub(super) fn with_frontier_root_memo<T>(access: impl FnOnce(&mut FrontierRootMemo) -> T) -> T {
    thread_local! {
        static FRONTIER_ROOT_MEMO: std::cell::RefCell<FrontierRootMemo> =
            const { std::cell::RefCell::new(FrontierRootMemo::new()) };
    }
    FRONTIER_ROOT_MEMO.with_borrow_mut(access)
}

/// Recently derived roots of canonical `finalState` encodings, least recently
/// used first.
///
/// Entries match on the protocol and the complete byte string. The memo only
/// replaces a root derivation; callers still compare the root they were given.
pub(super) struct FrontierRootMemo {
    pub(super) entries: VecDeque<FrontierRootMemoEntry>,
}

pub(super) struct FrontierRootMemoEntry {
    protocol: ShieldedProtocol,
    final_state_bytes: Box<[u8]>,
    final_root: FinalNoteCommitmentRoot,
}

impl FrontierRootMemo {
    pub(super) const fn new() -> Self {
        Self {
            entries: VecDeque::new(),
        }
    }

    pub(super) fn get(
        &mut self,
        protocol: ShieldedProtocol,
        final_state_bytes: &[u8],
    ) -> Option<FinalNoteCommitmentRoot> {
        let index = self.entries.iter().position(|entry| {
            entry.protocol == protocol && *entry.final_state_bytes == *final_state_bytes
        })?;
        let entry = self.entries.remove(index)?;
        let final_root = entry.final_root;
        self.entries.push_back(entry);
        Some(final_root)
    }

    pub(super) fn insert(
        &mut self,
        protocol: ShieldedProtocol,
        final_state_bytes: &[u8],
        final_root: FinalNoteCommitmentRoot,
    ) {
        let _inserted_or_matched = self.insert_or_verify(protocol, final_state_bytes, final_root);
    }

    pub(super) fn insert_or_verify(
        &mut self,
        protocol: ShieldedProtocol,
        final_state_bytes: &[u8],
        final_root: FinalNoteCommitmentRoot,
    ) -> bool {
        if let Some(existing_root) = self.get(protocol, final_state_bytes) {
            return existing_root == final_root;
        }
        if self.entries.len() == FRONTIER_ROOT_MEMO_CAPACITY {
            self.entries.pop_front();
        }
        self.entries.push_back(FrontierRootMemoEntry {
            protocol,
            final_state_bytes: Box::from(final_state_bytes),
            final_root,
        });
        true
    }
}

pub(super) fn frontier_from_legacy_tree<Node>(
    legacy_tree: &CommitmentTree<Node, NOTE_COMMITMENT_TREE_DEPTH>,
) -> Result<Frontier<Node, NOTE_COMMITMENT_TREE_DEPTH>, CommitmentTreeFrontierValidationError>
where
    Node: Clone,
{
    let (leaf, mut ommers, mut tree_size) = match (legacy_tree.left(), legacy_tree.right()) {
        (None, None) => {
            if legacy_tree.parents().iter().any(Option::is_some) {
                return Err(CommitmentTreeFrontierValidationError::InvalidEncoding {
                    reason: "empty tree contains parent nodes",
                });
            }
            return Ok(Frontier::empty());
        }
        (None, Some(_)) => {
            return Err(CommitmentTreeFrontierValidationError::InvalidEncoding {
                reason: "right leaf is present without a left leaf",
            });
        }
        (Some(left), None) => (left.clone(), Vec::new(), 1_u64),
        (Some(left), Some(right)) => (right.clone(), vec![left.clone()], 2_u64),
    };

    for (parent_index, parent) in legacy_tree.parents().iter().enumerate() {
        if let Some(parent) = parent {
            ommers.push(parent.clone());
            tree_size = tree_size.checked_add(1_u64 << (parent_index + 1)).ok_or(
                CommitmentTreeFrontierValidationError::InvalidEncoding {
                    reason: "legacy tree size overflowed u64",
                },
            )?;
        }
    }
    Frontier::from_parts(Position::from(tree_size - 1), leaf, ommers).map_err(|_| {
        CommitmentTreeFrontierValidationError::InvalidEncoding {
            reason: "legacy tree occupancy does not form a valid frontier",
        }
    })
}
