//! A shielded compact range and both of its checked boundary states.

use super::VerifiedTreeState;
use crate::CompactBlock;
#[cfg(feature = "remote")]
use crate::{
    BlockHeight, BlockHeightRange, HistoryAnchor, HistoryProof, IndexerError,
    MAX_AUTHENTICATED_SCAN_BLOCKS, TreeStateArtifact,
};

/// An authenticated, contiguous shielded range under one trusted anchor.
///
/// This covers the block identities, times, transaction positions and IDs,
/// shielded nullifiers, commitments, ephemeral keys and ciphertext prefixes.
/// Tree sizes are checked for consistency from the starting frontier. ZIP 221
/// commits to roots, which do not independently authenticate absolute sizes.
#[derive(Debug, Eq, PartialEq)]
pub struct AuthenticatedScan {
    prior: VerifiedTreeState,
    blocks: Vec<CompactBlock>,
    end: VerifiedTreeState,
}

impl AuthenticatedScan {
    /// Returns the checked state just before the first block.
    #[must_use]
    pub const fn prior(&self) -> &VerifiedTreeState {
        &self.prior
    }

    /// Returns the complete shielded scan in ascending order.
    #[must_use]
    pub fn blocks(&self) -> &[CompactBlock] {
        &self.blocks
    }

    /// Returns the checked state at the last block.
    #[must_use]
    pub const fn end(&self) -> &VerifiedTreeState {
        &self.end
    }

    /// Takes the prior state, shielded blocks, and expected end state for a wallet scan.
    #[must_use]
    pub fn into_parts(self) -> (VerifiedTreeState, Vec<CompactBlock>, VerifiedTreeState) {
        (self.prior, self.blocks, self.end)
    }
}

#[cfg(feature = "remote")]
pub(crate) fn scan_boundaries(range: BlockHeightRange) -> Result<[BlockHeight; 2], IndexerError> {
    let invalid = || {
        IndexerError::invalid_request(
            "an authenticated scan requires 1 to 1,000 ascending blocks and a history predecessor",
        )
    };
    let prior = range.start.value().checked_sub(1).ok_or_else(invalid)?;
    let len = range.end.value().checked_sub(prior).ok_or_else(invalid)?;
    if len == 0 || len as usize > MAX_AUTHENTICATED_SCAN_BLOCKS {
        return Err(invalid());
    }
    Ok([BlockHeight::new(prior), range.end])
}

#[cfg(feature = "remote")]
pub(crate) struct ScanInputs {
    pub(crate) states: [TreeStateArtifact; 2],
    pub(crate) blocks: Vec<CompactBlock>,
    pub(crate) proof: HistoryProof,
    pub(crate) witnesses: Vec<zinder_core::history::CompactBlockWitness>,
}

#[cfg(feature = "remote")]
impl ScanInputs {
    pub(crate) async fn verify(
        self,
        anchor: &HistoryAnchor,
    ) -> Result<AuthenticatedScan, IndexerError> {
        let anchor = anchor.clone();
        super::run_verification(move || {
            let [from, to] = zinder_core::history::verify_compact_scan(
                &anchor.schedule,
                anchor.block,
                &self.proof,
                &self.blocks,
                &self.witnesses,
            )
            .map_err(super::invalid_proof)?;
            let [first, last] = self.states;
            let prior = VerifiedTreeState::bind(first, from)?;
            let end = VerifiedTreeState::bind(last, to)?;
            check_sizes(prior.sizes, &self.blocks, end.sizes)?;
            Ok(AuthenticatedScan {
                prior,
                blocks: self.blocks,
                end,
            })
        })
        .await
    }
}

#[cfg(feature = "remote")]
fn check_sizes(
    mut sizes: zinder_core::CompactChainMetadata,
    blocks: &[CompactBlock],
    end: zinder_core::CompactChainMetadata,
) -> Result<(), IndexerError> {
    let add = |size: &mut u32, count: usize| -> Result<(), IndexerError> {
        *size = u32::try_from(count)
            .ok()
            .and_then(|n| size.checked_add(n))
            .ok_or_else(|| super::invalid_state("commitment tree size overflow"))?;
        Ok(())
    };
    for block in blocks {
        for tx in block.transactions() {
            add(
                &mut sizes.sapling_commitment_tree_size,
                tx.data.sapling_outputs.len(),
            )?;
            add(
                &mut sizes.orchard_commitment_tree_size,
                tx.data.orchard_actions.len(),
            )?;
            add(
                &mut sizes.ironwood_commitment_tree_size,
                tx.data.ironwood_actions.len(),
            )?;
        }
        if block.chain_metadata() != sizes {
            return Err(super::invalid_state(format!(
                "commitment tree sizes differ at height {}",
                block.height().value()
            )));
        }
    }
    if end != sizes {
        return Err(super::invalid_state(
            "ending frontier sizes differ from the scan",
        ));
    }
    Ok(())
}

#[cfg(all(test, feature = "remote"))]
mod tests {
    use zinder_core::CompactChainMetadata;

    use super::*;
    use crate::{BlockHash, BlockId};

    #[test]
    fn only_ascending_bounded_ranges_with_a_predecessor_are_admitted() -> eyre::Result<()> {
        let span =
            |from, to| BlockHeightRange::inclusive(BlockHeight::new(from), BlockHeight::new(to));
        for (start, end) in [(0, 1), (12, 11), (12, 5), (10, 1_010)] {
            assert!(scan_boundaries(span(start, end)).is_err());
        }
        assert_eq!(
            scan_boundaries(span(10, 1_009))?,
            [BlockHeight::new(9), BlockHeight::new(1_009)]
        );
        assert_eq!(
            scan_boundaries(span(u32::MAX, u32::MAX))?,
            [BlockHeight::new(u32::MAX - 1), BlockHeight::new(u32::MAX)]
        );
        Ok(())
    }

    #[test]
    fn a_quiet_block_cannot_add_leaves_or_change_the_ending_frontier_size() -> eyre::Result<()> {
        let start = CompactChainMetadata {
            sapling_commitment_tree_size: 10,
            orchard_commitment_tree_size: 7,
            ironwood_commitment_tree_size: 0,
        };
        let block = |sizes| {
            CompactBlock::new(
                BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([1; 32])),
                BlockHash::from_bytes([2; 32]),
                1,
                Vec::new(),
                sizes,
            )
        };
        check_sizes(start, &[block(start)?], start)?;
        for forged in [
            CompactChainMetadata {
                sapling_commitment_tree_size: 11,
                ..start
            },
            CompactChainMetadata {
                orchard_commitment_tree_size: 8,
                ..start
            },
            CompactChainMetadata {
                ironwood_commitment_tree_size: 1,
                ..start
            },
        ] {
            assert!(check_sizes(start, &[block(forged)?], forged).is_err());
            assert!(check_sizes(start, &[block(start)?], forged).is_err());
        }
        Ok(())
    }
}
