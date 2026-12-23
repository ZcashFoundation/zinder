//! Fetch one proof and keep every subsequent read under its visible tip.

use futures_util::TryStreamExt as _;
use zinder_core::history::CompactBlockWitness;
use zinder_proto::{
    MAX_COMPACT_WITNESS_PAGE_BLOCKS, MAX_COMPACT_WITNESS_PAGE_BYTES,
    v1::chain,
    wire::{decode_compact_witness, visible_tip_pin_message},
};

use super::{RemoteChainIndex, chain_epoch_from_chain_view_with_pin};
use crate::{
    AuthenticatedScan, BlockHeight, BlockHeightRange, Capability, ChainIndex, CompactBlock,
    CompactPool, CompactRangeQuery, HistoryAnchor, IndexerError, VisibleTipPin,
    history::ScanInputs,
};

const REQUIRED: &[Capability] = &[
    Capability::HistoryProof,
    Capability::TreeState,
    Capability::VisibleTipPin,
    Capability::CompactBlockRange,
    Capability::CompactBlockWitnesses,
];

// Bound each parallel read separately, including across page boundaries.
const MAX_SCAN_BYTES: usize = 64 * 1024 * 1024;

impl RemoteChainIndex {
    pub(super) async fn scan_in_view(
        &self,
        range: BlockHeightRange,
        heights: [BlockHeight; 2],
        anchor: &HistoryAnchor,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<AuthenticatedScan, IndexerError> {
        let (epoch, proof) = self
            .history_proof_with_epoch(anchor.block(), &heights, at_epoch, REQUIRED)
            .await?;
        anchor.check_schedule(&proof)?;
        let pin = epoch.pin();
        let (prior, end, blocks, witnesses) = tokio::try_join!(
            self.tree_state_at(heights[0], Some(pin)),
            self.tree_state_at(heights[1], Some(pin)),
            self.shielded_blocks(range, pin),
            self.witnesses(range, pin),
        )
        .map_err(scan_error)?;
        ScanInputs {
            states: [prior, end],
            blocks,
            proof,
            witnesses,
        }
        .verify(anchor)
        .await
    }

    async fn shielded_blocks(
        &self,
        range: BlockHeightRange,
        pin: VisibleTipPin,
    ) -> Result<Vec<CompactBlock>, IndexerError> {
        let query = CompactRangeQuery {
            pools: vec![
                CompactPool::Sapling,
                CompactPool::Orchard,
                CompactPool::Ironwood,
            ],
            at_epoch: Some(pin),
            ..CompactRangeQuery::new(range.start, range.end)
        };
        let mut stream = self.scan_compact_blocks(query).await?;
        let mut blocks = Vec::with_capacity(range.into_iter().count());
        let mut budget = MAX_SCAN_BYTES;
        for height in range {
            let Some(block) = stream.try_next().await? else {
                return Err(malformed("missing compact block"));
            };
            if block.height() != height {
                return Err(malformed("unexpected compact block height"));
            }
            blocks.push(shielded_fields(block, &mut budget)?);
        }
        if stream.try_next().await?.is_some() {
            return Err(malformed("additional compact block"));
        }
        Ok(blocks)
    }

    async fn witnesses(
        &self,
        range: BlockHeightRange,
        pin: VisibleTipPin,
    ) -> Result<Vec<CompactBlockWitness>, IndexerError> {
        let admitted = self.require_capabilities_channel(REQUIRED).await?;
        let mut expected = range.into_iter().peekable();
        let mut blocks = Vec::with_capacity(expected.clone().count());
        let mut budget = MAX_SCAN_BYTES;
        while let Some(&next) = expected.peek() {
            let start_height = next.value();
            let end_height = range
                .end
                .value()
                .min(start_height.saturating_add(MAX_COMPACT_WITNESS_PAGE_BLOCKS - 1));
            let (_, response) = self
                .read_rpc_on_admitted(
                    &admitted,
                    REQUIRED,
                    chain::CompactBlockWitnessesRequest {
                        start_height,
                        end_height,
                        at_visible_tip: Some(visible_tip_pin_message(pin)),
                    },
                    async |client, request| {
                        client
                            .chain
                            .max_decoding_message_size(MAX_COMPACT_WITNESS_PAGE_BYTES)
                            .compact_block_witnesses(request)
                            .await
                    },
                )
                .await
                .map_err(|failure| self.map_slot_rpc_failure(failure))?;
            let response = response.into_inner();
            chain_epoch_from_chain_view_with_pin(self.network, Some(pin), response.chain_view)?;
            if response.witnesses.is_empty() {
                return Err(malformed("empty witness page"));
            }
            for wire in response.witnesses {
                let witness = decode_compact_witness(wire);
                if witness.height.value() > end_height || Some(witness.height) != expected.next() {
                    return Err(malformed("unexpected witness height"));
                }
                spend(
                    &mut budget,
                    witness.transactions.len() + witness.final_roots.len(),
                )?;
                blocks.push(witness);
            }
        }
        Ok(blocks)
    }
}

// An authenticated scan never exposes the stream's partial progress.
fn scan_error(error: IndexerError) -> IndexerError {
    if error.reason() == Some(crate::ErrorReason::ChainEpochPinUnavailable) {
        IndexerError::ChainEpochPinUnavailable
    } else {
        error
    }
}

fn shielded_fields(block: CompactBlock, budget: &mut usize) -> Result<CompactBlock, IndexerError> {
    let mut parts = block.into_parts();
    spend(budget, size_of_val(parts.transactions.as_slice()))?;
    for tx in &mut parts.transactions {
        let fields = &mut tx.data;
        if !fields.transparent_inputs.is_empty()
            || !fields.transparent_outputs.is_empty()
            || !fields.post_quantum_inputs.is_empty()
            || !fields.post_quantum_outputs.is_empty()
        {
            return Err(malformed("unexpected transparent data"));
        }
        fields.fee_zat = None;
        spend(
            budget,
            size_of_val(fields.sapling_spends.as_slice())
                + size_of_val(fields.sapling_outputs.as_slice())
                + size_of_val(fields.orchard_actions.as_slice())
                + size_of_val(fields.ironwood_actions.as_slice()),
        )?;
    }
    CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        parts.transactions,
        parts.chain_metadata,
    )
    .map_err(|_| malformed("invalid compact transactions"))
}

fn spend(budget: &mut usize, bytes: usize) -> Result<(), IndexerError> {
    *budget = budget
        .checked_sub(bytes)
        .ok_or(IndexerError::AuthenticatedScanTooLarge)?;
    Ok(())
}

fn malformed(reason: &'static str) -> IndexerError {
    IndexerError::malformed("authenticated_scan", reason)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BlockHash, BlockId, RetryPolicy};

    #[test]
    fn pin_loss_after_the_stream_header_invalidates_the_entire_scan() {
        let settled_tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
        for error in [
            IndexerError::CompactRangeEpochUnavailable { settled_tip },
            IndexerError::CompactRangeInterrupted {
                settled_tip,
                cause: Box::new(IndexerError::ChainEpochPinUnavailable),
            },
        ] {
            assert!(matches!(
                scan_error(error),
                IndexerError::ChainEpochPinUnavailable
            ));
        }
        let other = IndexerError::CompactRangeInterrupted {
            settled_tip,
            cause: Box::new(malformed("missing block")),
        };
        assert!(matches!(
            scan_error(other),
            IndexerError::CompactRangeInterrupted { .. }
        ));
    }

    #[test]
    fn large_scans_require_a_smaller_range_without_refilling_the_budget() -> eyre::Result<()> {
        let mut budget = MAX_SCAN_BYTES;
        spend(&mut budget, MAX_SCAN_BYTES - 1)?;
        let error = spend(&mut budget, 2)
            .err()
            .ok_or_else(|| eyre::eyre!("scan exceeded budget"))?;
        assert!(matches!(error, IndexerError::AuthenticatedScanTooLarge));
        assert_eq!(error.retry_policy(), RetryPolicy::ClientError);
        assert_eq!(budget, 1);
        spend(&mut budget, 1)?;
        assert_eq!(budget, 0);
        Ok(())
    }
}
