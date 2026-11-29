//! Engine-neutral output evidence for one ascending compact-block range.
//!
//! Every storage engine that streams compact blocks reports the same evidence
//! for the blocks it returned: the count, the inclusive height bounds, the
//! encoded protobuf bytes, and one SHA-256 digest over every structured field a
//! wallet consumes. Two engines that return the same blocks therefore report
//! the same digest, whatever their storage layout.

use serde::Serialize;
use sha2::{Digest, Sha256};
use zinder_core::{BlockHeight, BlockHeightRange, CompactBlockArtifact};

use crate::BenchError;

/// Domain separator hashed ahead of the first block.
pub const COMPACT_BLOCK_RANGE_OUTPUT_DIGEST_DOMAIN: &[u8] =
    b"zinder-bench-compact-block-range-output-v2\0";

/// Count, bounds, byte totals, and structured digest of one returned range.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CompactBlockRangeOutputEvidence {
    /// Number of returned blocks.
    pub block_count: u32,
    /// Height of the first returned block.
    pub first_height: u32,
    /// Height of the last returned block.
    pub last_height: u32,
    /// Encoded compact-block protobuf bytes across every returned block.
    pub stored_bytes: u64,
    /// Bytes hashed into `digest_sha256`.
    pub structured_artifact_bytes: u64,
    /// Lowercase hex SHA-256 over the domain and every structured field.
    pub digest_sha256: String,
}

/// Incremental digest over contiguous ascending compact blocks.
///
/// Blocks must arrive in strictly consecutive ascending height order, so a
/// stream assembled from bounded chunks produces the same evidence as one
/// read of the whole range.
pub struct CompactBlockRangeOutputDigest {
    hasher: Sha256,
    structured_artifact_bytes: u64,
    stored_bytes: u64,
    block_count: u32,
    first_height: Option<BlockHeight>,
    next_height: BlockHeight,
}

impl CompactBlockRangeOutputDigest {
    /// Starts a digest whose first block must be at `first_height`.
    #[must_use]
    pub fn starting_at(first_height: BlockHeight) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(COMPACT_BLOCK_RANGE_OUTPUT_DIGEST_DOMAIN);
        Self {
            hasher,
            structured_artifact_bytes: 0,
            stored_bytes: 0,
            block_count: 0,
            first_height: None,
            next_height: first_height,
        }
    }

    /// Height the next appended block must carry.
    #[must_use]
    pub const fn next_height(&self) -> BlockHeight {
        self.next_height
    }

    /// Appends one block after checking that it continues the range.
    pub fn push(&mut self, block: &CompactBlockArtifact) -> Result<(), BenchError> {
        if block.height() != self.next_height {
            return Err(BenchError::report_format(format!(
                "compact-block range returned height {} where {} was expected",
                block.height().value(),
                self.next_height.value()
            )));
        }
        self.update_block(block)?;
        let encoded_len = u64::try_from(zinder_store::encode_compact_block_artifact(block).len())
            .map_err(|_| {
            BenchError::report_format("stored compact block exceeds u64::MAX bytes")
        })?;
        self.stored_bytes = self
            .stored_bytes
            .checked_add(encoded_len)
            .ok_or_else(|| BenchError::report_format("compact-block byte total exceeds u64"))?;
        self.block_count = self
            .block_count
            .checked_add(1)
            .ok_or_else(|| BenchError::report_format("compact-block range exceeds u32 rows"))?;
        self.first_height.get_or_insert_with(|| block.height());
        self.next_height = block
            .height()
            .next()
            .ok_or_else(|| BenchError::report_format("compact-block height overflow"))?;
        Ok(())
    }

    /// Finishes the digest, refusing an empty range.
    pub fn finish(self) -> Result<CompactBlockRangeOutputEvidence, BenchError> {
        let first_height = self
            .first_height
            .ok_or_else(|| BenchError::report_format("compact-block range returned no blocks"))?;
        let last_height = self.next_height.value().saturating_sub(1);
        Ok(CompactBlockRangeOutputEvidence {
            block_count: self.block_count,
            first_height: first_height.value(),
            last_height,
            stored_bytes: self.stored_bytes,
            structured_artifact_bytes: self.structured_artifact_bytes,
            digest_sha256: hex::encode(self.hasher.finalize()),
        })
    }

    fn update(&mut self, bytes: &[u8]) -> Result<(), BenchError> {
        let byte_count = u64::try_from(bytes.len()).map_err(|_| {
            BenchError::report_format("structured compact-block field exceeds u64::MAX bytes")
        })?;
        self.structured_artifact_bytes = self
            .structured_artifact_bytes
            .checked_add(byte_count)
            .ok_or_else(|| {
                BenchError::report_format("structured compact-block byte total exceeds u64::MAX")
            })?;
        self.hasher.update(bytes);
        Ok(())
    }

    fn update_count(&mut self, count: usize) -> Result<(), BenchError> {
        let count = u64::try_from(count).map_err(|_| {
            BenchError::report_format("structured compact-block count exceeds u64::MAX")
        })?;
        self.update(&count.to_be_bytes())
    }

    fn update_block(&mut self, block: &CompactBlockArtifact) -> Result<(), BenchError> {
        self.update(&block.height().value().to_be_bytes())?;
        self.update(&block.block_hash().as_bytes())?;
        self.update(&block.previous_block_hash().as_bytes())?;
        self.update(&block.time().to_be_bytes())?;
        let metadata = block.chain_metadata();
        self.update(&metadata.sapling_commitment_tree_size.to_be_bytes())?;
        self.update(&metadata.orchard_commitment_tree_size.to_be_bytes())?;
        self.update(&metadata.ironwood_commitment_tree_size.to_be_bytes())?;
        self.update_count(block.transactions().len())?;
        for transaction in block.transactions() {
            self.update_transaction(transaction)?;
        }
        Ok(())
    }

    fn update_transaction(
        &mut self,
        transaction: &zinder_core::CompactTransaction,
    ) -> Result<(), BenchError> {
        self.update(&transaction.index.to_be_bytes())?;
        self.update(&transaction.transaction_id.as_bytes())?;
        match transaction.data.fee_zat {
            Some(fee_zat) => {
                self.update(&[1])?;
                self.update(&fee_zat.to_be_bytes())?;
            }
            None => self.update(&[0])?,
        }
        self.update_count(transaction.data.sapling_spends.len())?;
        for spend in &transaction.data.sapling_spends {
            self.update(&spend.nullifier)?;
        }
        self.update_count(transaction.data.sapling_outputs.len())?;
        for output in &transaction.data.sapling_outputs {
            self.update(&output.commitment)?;
            self.update(&output.ephemeral_key)?;
            self.update(&output.ciphertext)?;
        }
        for actions in [
            &transaction.data.orchard_actions,
            &transaction.data.ironwood_actions,
        ] {
            self.update_count(actions.len())?;
            for action in actions {
                self.update(&action.nullifier)?;
                self.update(&action.commitment)?;
                self.update(&action.ephemeral_key)?;
                self.update(&action.ciphertext)?;
            }
        }
        self.update_count(transaction.data.transparent_inputs.len())?;
        for input in &transaction.data.transparent_inputs {
            self.update(&input.previous_transaction_id.as_bytes())?;
            self.update(&input.previous_output_index.to_be_bytes())?;
        }
        self.update_count(transaction.data.transparent_outputs.len())?;
        for output in &transaction.data.transparent_outputs {
            self.update(&output.value_zat.to_be_bytes())?;
            self.update_count(output.script_pub_key.len())?;
            self.update(&output.script_pub_key)?;
        }
        Ok(())
    }
}

/// Builds output evidence for one complete read of `range`.
///
/// `expected_block_count` is the number of rows the read must return, which is
/// smaller than `range` for a byte-bounded read.
pub fn compact_block_range_output(
    blocks: &[CompactBlockArtifact],
    range: BlockHeightRange,
    expected_block_count: u32,
) -> Result<CompactBlockRangeOutputEvidence, BenchError> {
    let observed_count = u32::try_from(blocks.len())
        .map_err(|_| BenchError::report_format("compact-block range exceeds u32::MAX rows"))?;
    if observed_count != expected_block_count {
        return Err(BenchError::report_format(format!(
            "compact-block range returned {observed_count} rows; expected {expected_block_count}"
        )));
    }
    let mut digest = CompactBlockRangeOutputDigest::starting_at(range.start);
    for block in blocks {
        digest.push(block)?;
    }
    let evidence = digest.finish()?;
    if evidence.last_height != range.end.value() {
        return Err(BenchError::report_format(format!(
            "compact-block range ended at {} where {} was expected",
            evidence.last_height,
            range.end.value()
        )));
    }
    Ok(evidence)
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlockArtifact,
        CompactChainMetadata, CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction,
        CompactTransaction, CompactTransactionData, CompactTransparentInput,
        CompactTransparentOutput, TransactionId,
    };

    use super::{CompactBlockRangeOutputDigest, compact_block_range_output};

    fn empty_block(height: u32, hash_byte: u8, parent_byte: u8, time: u32) -> CompactBlockArtifact {
        CompactBlockArtifact::empty(
            BlockId::new(
                BlockHeight::new(height),
                BlockHash::from_bytes([hash_byte; 32]),
            ),
            BlockHash::from_bytes([parent_byte; 32]),
            time,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )
    }

    #[test]
    fn output_digest_binds_order_identity_time_and_metadata()
    -> Result<(), Box<dyn std::error::Error>> {
        let first = empty_block(10, 1, 0, 100);
        let second = empty_block(11, 4, 1, 101);
        let range = BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(11));

        let evidence = compact_block_range_output(&[first.clone(), second.clone()], range, 2)?;
        let repeated = compact_block_range_output(&[first, second], range, 2)?;
        let changed = compact_block_range_output(
            &[empty_block(10, 1, 0, 100), empty_block(11, 4, 1, 102)],
            range,
            2,
        )?;

        assert_eq!(evidence, repeated);
        assert_ne!(evidence, changed);
        assert_eq!(evidence.structured_artifact_bytes, 184);
        Ok(())
    }

    #[test]
    fn chunked_digest_equals_one_complete_read() -> Result<(), Box<dyn std::error::Error>> {
        let blocks: Vec<_> = (10_u8..16)
            .map(|offset| empty_block(u32::from(offset), offset, offset - 1, u32::from(offset)))
            .collect();
        let range = BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(15));
        let whole = compact_block_range_output(&blocks, range, 6)?;

        let mut chunked = CompactBlockRangeOutputDigest::starting_at(BlockHeight::new(10));
        for chunk in blocks.chunks(4) {
            for block in chunk {
                chunked.push(block)?;
            }
        }
        assert_eq!(chunked.finish()?, whole);
        Ok(())
    }

    #[test]
    fn digest_refuses_gaps_and_empty_ranges() {
        let mut digest = CompactBlockRangeOutputDigest::starting_at(BlockHeight::new(10));
        assert!(digest.push(&empty_block(11, 1, 0, 1)).is_err());
        assert!(
            CompactBlockRangeOutputDigest::starting_at(BlockHeight::new(1))
                .finish()
                .is_err()
        );
    }

    #[test]
    fn output_digest_binds_every_transaction_field() -> Result<(), Box<dyn std::error::Error>> {
        let block = structured_block(0x51)?;
        let changed = structured_block(0x52)?;
        let range = BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(10));

        let evidence = compact_block_range_output(&[block], range, 1)?;
        let changed = compact_block_range_output(&[changed], range, 1)?;

        assert_ne!(evidence.digest_sha256, changed.digest_sha256);
        assert_eq!(
            evidence.structured_artifact_bytes,
            changed.structured_artifact_bytes
        );
        Ok(())
    }

    fn structured_block(
        script_byte: u8,
    ) -> Result<CompactBlockArtifact, Box<dyn std::error::Error>> {
        Ok(CompactBlockArtifact::new(
            BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([1; 32])),
            BlockHash::from_bytes([0; 32]),
            100,
            vec![CompactTransaction {
                index: 0,
                transaction_id: TransactionId::from_bytes([2; 32]),
                data: CompactTransactionData {
                    fee_zat: Some(1_000),
                    sapling_spends: vec![CompactSaplingSpend { nullifier: [3; 32] }],
                    sapling_outputs: vec![CompactSaplingOutput {
                        commitment: [4; 32],
                        ephemeral_key: [5; 32],
                        ciphertext: [6; 52],
                    }],
                    orchard_actions: vec![CompactShieldedAction {
                        nullifier: [7; 32],
                        commitment: [8; 32],
                        ephemeral_key: [9; 32],
                        ciphertext: [10; 52],
                    }],
                    ironwood_actions: vec![CompactShieldedAction {
                        nullifier: [11; 32],
                        commitment: [12; 32],
                        ephemeral_key: [13; 32],
                        ciphertext: [14; 52],
                    }],
                    transparent_inputs: vec![CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([15; 32]),
                        previous_output_index: 1,
                    }],
                    transparent_outputs: vec![CompactTransparentOutput {
                        value_zat: 500,
                        script_pub_key: vec![script_byte],
                    }],
                },
            }],
            CompactChainMetadata {
                sapling_commitment_tree_size: 1,
                orchard_commitment_tree_size: 2,
                ironwood_commitment_tree_size: 3,
            },
        )?)
    }
}
