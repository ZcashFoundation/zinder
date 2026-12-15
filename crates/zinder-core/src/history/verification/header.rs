//! Consensus headers that commit to a history tree.

use primitive_types::U256;
use sha2::{Digest, Sha256};

use super::difficulty::{expanded_target, target_limit};
use super::reader::{Malformed, Reader};
use crate::Network;

/// Header bytes before the nonce, which Equihash takes as its input.
const EQUIHASH_INPUT_LEN: usize = 108;
const NONCE_LEN: usize = 32;
const MIN_BLOCK_VERSION: u32 = 4;

/// Why a header's proof of work does not hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WorkFault {
    /// The target is invalid, easier than the network allows, or above the hash.
    Target,
    /// The Equihash solution does not solve the header.
    Solution,
}

#[derive(Clone, Copy)]
struct Equihash {
    n: u32,
    k: u32,
    solution_len: usize,
}

impl Equihash {
    const fn for_network(network: Network) -> Self {
        match network {
            Network::ZcashMainnet | Network::ZcashTestnet => Self {
                n: 200,
                k: 9,
                solution_len: 1344,
            },
            Network::ZcashRegtest => Self {
                n: 48,
                k: 5,
                solution_len: 36,
            },
        }
    }
}

/// A header with one complete, canonically prefixed Equihash solution.
///
/// Parsing accepts either solution size on every network, because Zebra
/// proposes Regtest blocks with a Mainnet-sized placeholder. The work check,
/// not the parser, holds the solution to its network's parameters.
#[derive(Clone, Copy, Debug)]
pub(super) struct ConsensusHeader<'a> {
    network: Network,
    input: &'a [u8],
    nonce: &'a [u8],
    solution: &'a [u8],
    commitment: [u8; 32],
    time: u32,
    bits: u32,
    hash: [u8; 32],
}

impl<'a> ConsensusHeader<'a> {
    pub(super) fn parse(network: Network, bytes: &'a [u8]) -> Result<Self, Malformed> {
        let solution_len = match bytes.get(EQUIHASH_INPUT_LEN + NONCE_LEN..) {
            Some([0x24, ..]) => 36,
            Some([0xfd, 0x40, 0x05, ..]) => 1344,
            _ => return Err(Malformed),
        };

        let mut reader = Reader::new(bytes);
        let version = reader.u32_le()?;
        if version >> 31 != 0 || version < MIN_BLOCK_VERSION {
            return Err(Malformed);
        }
        let _previous_block_hash = reader.array::<32>()?;
        let _merkle_root = reader.array::<32>()?;
        let commitment = reader.array()?;
        let time = reader.u32_le()?;
        let bits = reader.u32_le()?;
        let nonce = reader.bytes(NONCE_LEN)?;
        if reader.compact_size()? != u64::try_from(solution_len).map_err(|_| Malformed)? {
            return Err(Malformed);
        }
        let solution = reader.bytes(solution_len)?;
        reader.finish()?;

        let input = bytes.get(..EQUIHASH_INPUT_LEN).ok_or(Malformed)?;
        Ok(Self {
            network,
            input,
            nonce,
            solution,
            commitment,
            time,
            bits,
            hash: Sha256::digest(Sha256::digest(bytes)).into(),
        })
    }

    #[cfg(feature = "authenticated-scan")]
    pub(super) fn matches_scan(&self, block: &crate::CompactBlock, root: &[u8; 32]) -> bool {
        self.hash == crate::wire::encode_internal_block_hash(block.block_hash())
            && self.input[4..36]
                == crate::wire::encode_internal_block_hash(block.previous_block_hash())
            && self.input[36..68] == *root
            && self.time == block.time()
    }

    /// Block hash in internal byte order.
    pub(super) const fn hash(&self) -> [u8; 32] {
        self.hash
    }

    /// `hashLightClientRoot` or `hashBlockCommitments`, by upgrade.
    pub(super) const fn commitment(&self) -> [u8; 32] {
        self.commitment
    }

    pub(super) const fn time(&self) -> u32 {
        self.time
    }

    pub(super) const fn bits(&self) -> u32 {
        self.bits
    }

    /// Checks the network target limit, the difficulty filter, and Equihash.
    ///
    /// Equihash runs last because it is the most expensive check.
    pub(super) fn check_work(&self) -> Result<(), WorkFault> {
        let target = expanded_target(self.bits).ok_or(WorkFault::Target)?;
        let limit = target_limit(self.network).ok_or(WorkFault::Target)?;
        if target > limit || U256::from_little_endian(&self.hash) > target {
            return Err(WorkFault::Target);
        }
        let equihash = Equihash::for_network(self.network);
        if self.solution.len() != equihash.solution_len {
            return Err(WorkFault::Solution);
        }
        equihash::is_valid_solution(
            equihash.n,
            equihash.k,
            self.input,
            self.nonce,
            self.solution,
        )
        .map_err(|_| WorkFault::Solution)
    }
}
