//! Projection of canonical compact blocks onto the lightwalletd wire format.

use tonic::Status;
use zinder_core::{
    BlockHeight, CompactBlock, CompactShieldedAction, CompactTransaction, CompactTransactionData,
    CompactTransparentInput, NetworkUpgradeActivations, PostQuantumOutput, ShieldedProtocol,
    wire::{encode_internal_block_hash, encode_internal_transaction_id},
};
use zinder_proto::compat::lightwalletd::{self, EncodedBlock};
use zinder_store::{CompactBlockSpliceSelection, ShieldedProjectionSelection};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Payload {
    FullBlock,
    SelectedPools,
    /// Unary `GetBlockNullifiers`: retains every stored transaction (including
    /// transparent-only shells) with only shielded nullifiers kept.
    BlockNullifiers,
    /// Range `GetBlockRangeNullifiers`: filters transactions by selected
    /// shielded pools before redacting them to nullifiers only.
    Nullifiers,
    Mempool,
}

impl Payload {
    const fn is_nullifiers_only(self) -> bool {
        matches!(self, Self::BlockNullifiers | Self::Nullifiers)
    }

    const fn retains_all_transactions(self) -> bool {
        matches!(self, Self::FullBlock | Self::BlockNullifiers)
    }
}

/// The fields and transactions a lightwalletd compact-block method returns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "Each pool is independently selected on the wire."
)]
pub(crate) struct CompactBlockShape {
    sapling: bool,
    orchard: bool,
    ironwood: bool,
    transparent: bool,
    pq_transparent: bool,
    payload: Payload,
}

/// Range selection derived from [`CompactBlockShape`] for canonical `ZSHRNG01` + `ZSTSUP01` reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EncodedRangeSelection {
    pub(crate) shielded: ShieldedProjectionSelection,
    pub(crate) include_transparent: bool,
    pub(crate) include_pq_transparent: bool,
}

impl CompactBlockShape {
    /// `GetBlock` retains every stored transaction and all of its pools.
    pub(crate) const FULL_BLOCK: Self = Self {
        sapling: true,
        orchard: true,
        ironwood: true,
        transparent: true,
        pq_transparent: true,
        payload: Payload::FullBlock,
    };

    /// The shielded projection stored by the signed history and live tail.
    pub(crate) const DEFAULT_RANGE: Self = Self {
        transparent: false,
        pq_transparent: false,
        payload: Payload::SelectedPools,
        ..Self::FULL_BLOCK
    };

    /// The nullifier-only projection stored by the signed history's second
    /// slab and the live tail: every stored shielded transaction reduced to
    /// its nullifiers with an empty chain metadata envelope.
    pub(crate) const DEFAULT_NULLIFIER_RANGE: Self = Self {
        payload: Payload::Nullifiers,
        ..Self::DEFAULT_RANGE
    };

    /// All shielded pools plus transparent transactions in range mode.
    pub(crate) const DEFAULT_TRANSPARENT_RANGE: Self = Self {
        transparent: true,
        ..Self::DEFAULT_RANGE
    };

    /// `GetBlockNullifiers` retains every stored transaction in nullifier-only
    /// form across every shielded pool, keeping transparent-only transactions
    /// as `{index, txid, fee}` shells.
    pub(crate) const BLOCK_NULLIFIERS: Self = Self {
        transparent: false,
        pq_transparent: false,
        payload: Payload::BlockNullifiers,
        ..Self::FULL_BLOCK
    };

    /// Returns whether this shape requests post-quantum transparent fields.
    pub(crate) const fn includes_pq_transparent(self) -> bool {
        self.pq_transparent
    }

    /// Returns this shape with post-quantum transparent fields omitted.
    pub(crate) const fn without_pq_transparent(mut self) -> Self {
        self.pq_transparent = false;
        self
    }

    pub(crate) fn for_range(pool_types: &[i32]) -> Result<Self, Status> {
        Self::select(pool_types, Payload::SelectedPools)
    }

    pub(crate) fn for_nullifier_range(pool_types: &[i32]) -> Result<Self, Status> {
        Self::select(pool_types, Payload::Nullifiers)
    }

    pub(crate) fn for_mempool(pool_types: &[i32]) -> Result<Self, Status> {
        Self::select(pool_types, Payload::Mempool)
    }

    fn select(pool_types: &[i32], payload: Payload) -> Result<Self, Status> {
        let mut selected = Self {
            sapling: false,
            orchard: false,
            ironwood: false,
            transparent: false,
            pq_transparent: false,
            payload,
        };
        let mut use_default = true;
        for &pool_type in pool_types {
            match lightwalletd::PoolType::try_from(pool_type) {
                Ok(lightwalletd::PoolType::Sapling) => selected.sapling = true,
                Ok(lightwalletd::PoolType::Orchard) => selected.orchard = true,
                Ok(lightwalletd::PoolType::Ironwood) => selected.ironwood = true,
                Ok(lightwalletd::PoolType::Transparent | lightwalletd::PoolType::PqTransparent)
                    if payload.is_nullifiers_only() =>
                {
                    continue;
                }
                Ok(lightwalletd::PoolType::Transparent) => selected.transparent = true,
                Ok(lightwalletd::PoolType::PqTransparent) => selected.pq_transparent = true,
                Ok(lightwalletd::PoolType::Invalid) | Err(_) => {
                    return Err(Status::invalid_argument("invalid pool type requested"));
                }
            }
            use_default = false;
        }
        if use_default {
            return Ok(Self {
                payload,
                ..Self::DEFAULT_RANGE
            });
        }
        Ok(selected)
    }

    /// Converts a stored block, as [`Self::message`] does, into a gRPC-framed message.
    pub(crate) fn encoded(self, block: CompactBlock) -> Result<EncodedBlock, Status> {
        EncodedBlock::encode(&self.message(block)?)
            .map_err(|error| Status::internal(error.to_string()))
    }

    /// Converts a stored block and preserves the original indices of selected transactions.
    pub(crate) fn message(self, block: CompactBlock) -> Result<lightwalletd::CompactBlock, Status> {
        let block = block.into_parts();
        let mut vtx = if self.payload.retains_all_transactions() {
            Vec::with_capacity(block.transactions.len())
        } else {
            Vec::new()
        };
        for transaction in block.transactions {
            if let Some(selected) = self.encode_transaction(transaction)? {
                vtx.push(selected);
            }
        }
        let metadata = block.chain_metadata;
        Ok(lightwalletd::CompactBlock {
            height: u64::from(block.block_id.height.value()),
            hash: encode_internal_block_hash(block.block_id.hash).to_vec(),
            prev_hash: encode_internal_block_hash(block.previous_block_hash).to_vec(),
            time: block.time,
            header: Vec::new(),
            vtx,
            chain_metadata: Some(if self.payload.is_nullifiers_only() {
                lightwalletd::ChainMetadata::default()
            } else {
                lightwalletd::ChainMetadata {
                    sapling_commitment_tree_size: metadata.sapling_commitment_tree_size,
                    orchard_commitment_tree_size: metadata.orchard_commitment_tree_size,
                    ironwood_commitment_tree_size: metadata.ironwood_commitment_tree_size,
                }
            }),
        })
    }

    pub(crate) fn encode_transaction(
        self,
        transaction: CompactTransaction,
    ) -> Result<Option<lightwalletd::CompactTx>, Status> {
        let scan = transaction.data;
        // An unrepresentable fee is storage damage even when a pool filter would omit the transaction.
        let fee = scan
            .fee_zat
            .map(u32::try_from)
            .transpose()
            .map_err(|_| Status::data_loss("compact transaction fee exceeds u32"))?
            .unwrap_or_default();
        if !self.includes_transaction(&scan) {
            return Ok(None);
        }
        let nullifiers_only = self.payload.is_nullifiers_only();
        let mut message = lightwalletd::CompactTx {
            index: transaction.index,
            txid: encode_internal_transaction_id(transaction.transaction_id).to_vec(),
            fee,
            ..lightwalletd::CompactTx::default()
        };
        if self.sapling {
            message.spends = scan
                .sapling_spends
                .into_iter()
                .map(|spend| lightwalletd::CompactSaplingSpend {
                    nf: spend.nullifier.to_vec(),
                })
                .collect();
            if !nullifiers_only {
                message.outputs = scan
                    .sapling_outputs
                    .into_iter()
                    .map(|output| lightwalletd::CompactSaplingOutput {
                        cmu: output.commitment.to_vec(),
                        ephemeral_key: output.ephemeral_key.to_vec(),
                        ciphertext: output.ciphertext.to_vec(),
                    })
                    .collect();
            }
        }
        if self.orchard {
            message.actions = encode_actions(scan.orchard_actions, nullifiers_only);
        }
        if self.ironwood {
            message.ironwood_actions = encode_actions(scan.ironwood_actions, nullifiers_only);
        }
        let legacy_vout_count = scan.transparent_outputs.len();
        if self.transparent {
            message.vin = encode_compact_inputs(scan.transparent_inputs);
            message.vout = scan
                .transparent_outputs
                .into_iter()
                .map(|output| lightwalletd::TxOut {
                    value: output.value_zat,
                    script_pub_key: output.script_pub_key,
                })
                .collect();
        }
        if self.pq_transparent {
            message.pq_vin = encode_compact_inputs(scan.post_quantum_inputs);
            message.pq_vout =
                encode_pq_compact_outputs(legacy_vout_count, scan.post_quantum_outputs)?;
        }
        Ok(Some(message))
    }

    fn includes_transaction(self, scan: &CompactTransactionData) -> bool {
        // A Sapling output selects the transaction even when the nullifier RPC omits the output.
        self.payload.retains_all_transactions()
            || (self.sapling
                && (!scan.sapling_spends.is_empty() || !scan.sapling_outputs.is_empty()))
            || (self.orchard && !scan.orchard_actions.is_empty())
            || (self.ironwood && !scan.ironwood_actions.is_empty())
            || (self.transparent
                && (!scan.transparent_inputs.is_empty() || !scan.transparent_outputs.is_empty()))
            || (self.pq_transparent
                && (!scan.post_quantum_inputs.is_empty() || !scan.post_quantum_outputs.is_empty()))
    }

    /// Classifies how canonical `ZSHRNG01` + `ZSTSUP01` settled segments and
    /// `live_tail_block` stream a range shape directly, or returns `None` for
    /// unary shapes and mempool filtering.
    pub(crate) const fn encoded_range_selection(self) -> Option<EncodedRangeSelection> {
        if !matches!(self.payload, Payload::SelectedPools | Payload::Nullifiers) {
            return None;
        }
        Some(EncodedRangeSelection {
            shielded: ShieldedProjectionSelection::new(
                self.sapling,
                self.orchard,
                self.ironwood,
                self.payload.is_nullifiers_only(),
            ),
            include_transparent: self.transparent,
            include_pq_transparent: self.pq_transparent,
        })
    }

    /// Returns the unary wire-splice selection for `GetBlock` (`FULL_BLOCK`) and
    /// `GetBlockNullifiers` (`BLOCK_NULLIFIERS`), or `None` for range and mempool shapes.
    pub(crate) const fn unary_splice_selection(self) -> Option<CompactBlockSpliceSelection> {
        match self.payload {
            Payload::FullBlock => Some(
                CompactBlockSpliceSelection::FULL_BLOCK
                    .with_include_pq_transparent(self.pq_transparent),
            ),
            Payload::BlockNullifiers => Some(CompactBlockSpliceSelection::BLOCK_NULLIFIERS),
            Payload::SelectedPools | Payload::Nullifiers | Payload::Mempool => None,
        }
    }

    /// Returns whether canonical `ZSHRNG01` / `live_tail_block` wire streaming
    /// serves this shape.
    pub(crate) const fn uses_canonical_encoded_range(self) -> bool {
        self.encoded_range_selection().is_some()
    }

    /// Returns whether this shape is one of the two default all-pool
    /// projections that `ZSHRNG01` serves as zero-copy wire slices.
    pub(crate) const fn is_default_shielded_shape(self) -> bool {
        matches!(self, Self::DEFAULT_RANGE | Self::DEFAULT_NULLIFIER_RANGE)
    }

    /// Returns the default all-pool shape whose stored frames carry the exact
    /// same bytes this shape encodes for every block below Ironwood activation,
    /// or `None` when this shape differs from one by more than Ironwood.
    ///
    /// A pool selection that skips only Ironwood still keeps every
    /// transaction the default keeps and emits the same chain metadata, so
    /// below activation the two encodings are byte-identical.
    pub(crate) fn default_shielded_equivalent(self) -> Option<Self> {
        let without_ironwood_choice = Self {
            ironwood: true,
            ..self
        };
        if without_ironwood_choice == Self::DEFAULT_RANGE {
            Some(Self::DEFAULT_RANGE)
        } else if without_ironwood_choice == Self::DEFAULT_NULLIFIER_RANGE {
            Some(Self::DEFAULT_NULLIFIER_RANGE)
        } else if without_ironwood_choice == Self::DEFAULT_TRANSPARENT_RANGE {
            Some(Self::DEFAULT_TRANSPARENT_RANGE)
        } else {
            None
        }
    }
}

/// Returns whether Ironwood actions can appear in any block at or below
/// `end`, which is the case exactly when the network's Ironwood upgrade has
/// activated at or below that height.
pub(crate) fn ironwood_active_at_or_below(
    activations: &NetworkUpgradeActivations,
    end: BlockHeight,
) -> bool {
    activations
        .activation_height_by_name(ShieldedProtocol::Ironwood.activation_upgrade_name())
        .is_some_and(|activation| activation <= end)
}

fn encode_compact_inputs(inputs: Vec<CompactTransparentInput>) -> Vec<lightwalletd::CompactTxIn> {
    inputs
        .into_iter()
        .map(|input| lightwalletd::CompactTxIn {
            prevout_txid: encode_internal_transaction_id(input.previous_transaction_id).to_vec(),
            prevout_index: input.previous_output_index,
        })
        .collect()
}

fn encode_pq_compact_outputs(
    legacy_vout_count: usize,
    outputs: Vec<PostQuantumOutput>,
) -> Result<Vec<lightwalletd::CompactPqTxOut>, Status> {
    outputs
        .into_iter()
        .enumerate()
        .map(|(pq_pos, output)| {
            let shared_index = u32::try_from(legacy_vout_count + pq_pos)
                .map_err(|_| Status::data_loss("compact pq output index exceeds u32"))?;
            Ok(lightwalletd::CompactPqTxOut {
                value: output.value_zat,
                format: u32::from(output.format),
                scheme: u32::from(output.scheme),
                commitment: output.commitment.to_vec(),
                index: shared_index,
            })
        })
        .collect()
}

fn encode_actions(
    actions: Vec<CompactShieldedAction>,
    nullifiers_only: bool,
) -> Vec<lightwalletd::CompactOrchardAction> {
    actions
        .into_iter()
        .map(|action| {
            if nullifiers_only {
                lightwalletd::CompactOrchardAction {
                    nullifier: action.nullifier.to_vec(),
                    ..lightwalletd::CompactOrchardAction::default()
                }
            } else {
                lightwalletd::CompactOrchardAction {
                    nullifier: action.nullifier.to_vec(),
                    cmx: action.commitment.to_vec(),
                    ephemeral_key: action.ephemeral_key.to_vec(),
                    ciphertext: action.ciphertext.to_vec(),
                }
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CompactChainMetadata, CompactSaplingOutput,
        CompactSaplingSpend, CompactTransactionData, CompactTransparentInput,
        CompactTransparentOutput, TransactionId,
    };

    fn transaction(index: u64, scan: CompactTransactionData) -> CompactTransaction {
        CompactTransaction {
            index,
            transaction_id: TransactionId::from_bytes([1; 32]),
            data: scan,
        }
    }

    fn mixed_block() -> Result<CompactBlock, zinder_core::CompactBlockError> {
        let transparent = CompactTransactionData {
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 20,
                script_pub_key: vec![0x51],
            }],
            ..CompactTransactionData::default()
        };
        let sapling = CompactTransactionData {
            sapling_spends: vec![CompactSaplingSpend { nullifier: [7; 32] }],
            ..CompactTransactionData::default()
        };
        CompactBlock::new(
            BlockId::new(BlockHeight::new(139), BlockHash::from_bytes([1; 32])),
            BlockHash::from_bytes([2; 32]),
            0,
            vec![
                transaction(0, transparent.clone()),
                transaction(1, sapling.clone()),
                transaction(2, transparent),
                transaction(3, sapling),
                transaction(4, CompactTransactionData::default()),
            ],
            CompactChainMetadata {
                sapling_commitment_tree_size: 31,
                orchard_commitment_tree_size: 47,
                ironwood_commitment_tree_size: 53,
            },
        )
    }

    #[test]
    fn pool_selection_retains_original_positions_and_full_blocks_keep_empty_transactions()
    -> eyre::Result<()> {
        let block = mixed_block()?;
        let all = CompactBlockShape::FULL_BLOCK.message(block.clone())?;
        let shielded = CompactBlockShape::for_range(&[])?.message(block.clone())?;
        let transparent = CompactBlockShape::for_range(&[
            lightwalletd::PoolType::Transparent as i32,
            lightwalletd::PoolType::Transparent as i32,
        ])?
        .message(block)?;
        let mut shielded_expected = all.clone();
        shielded_expected.vtx.retain(|tx| matches!(tx.index, 1 | 3));
        let mut transparent_expected = all.clone();
        transparent_expected
            .vtx
            .retain(|tx| matches!(tx.index, 0 | 2));
        assert_eq!(
            all.vtx.iter().map(|tx| tx.index).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4]
        );
        let nullifiers = CompactBlockShape::for_nullifier_range(&[])?.message(mixed_block()?)?;
        assert_eq!(
            nullifiers.chain_metadata,
            Some(lightwalletd::ChainMetadata::default())
        );
        assert_eq!(nullifiers.vtx, shielded_expected.vtx);
        let block_nullifiers = CompactBlockShape::BLOCK_NULLIFIERS.message(mixed_block()?)?;
        assert_eq!(
            block_nullifiers.chain_metadata,
            Some(lightwalletd::ChainMetadata::default())
        );
        assert_eq!(
            block_nullifiers
                .vtx
                .iter()
                .map(|tx| tx.index)
                .collect::<Vec<_>>(),
            [0, 1, 2, 3, 4]
        );
        for index in [0_usize, 2, 4] {
            let expected_index = u64::try_from(index)?;
            assert_eq!(
                block_nullifiers.vtx[index],
                lightwalletd::CompactTx {
                    index: expected_index,
                    txid: vec![1; 32],
                    fee: 0,
                    ..lightwalletd::CompactTx::default()
                }
            );
        }
        assert_eq!(block_nullifiers.vtx[1], nullifiers.vtx[0]);
        assert_eq!(block_nullifiers.vtx[3], nullifiers.vtx[1]);
        assert_eq!(shielded, shielded_expected);
        assert_eq!(transparent, transparent_expected);
        Ok(())
    }

    #[test]
    fn default_nullifier_range_is_what_an_unspecified_request_selects() -> eyre::Result<()> {
        assert_eq!(
            CompactBlockShape::for_nullifier_range(&[])?,
            CompactBlockShape::DEFAULT_NULLIFIER_RANGE
        );
        assert_eq!(
            CompactBlockShape::DEFAULT_NULLIFIER_RANGE.encoded_range_selection(),
            Some(EncodedRangeSelection {
                shielded: ShieldedProjectionSelection::new(true, true, true, true),
                include_transparent: false,
                include_pq_transparent: false,
            })
        );
        assert_eq!(
            CompactBlockShape::DEFAULT_RANGE.encoded_range_selection(),
            Some(EncodedRangeSelection {
                shielded: ShieldedProjectionSelection::new(true, true, true, false),
                include_transparent: false,
                include_pq_transparent: false,
            })
        );
        assert!(CompactBlockShape::DEFAULT_NULLIFIER_RANGE.is_default_shielded_shape());
        assert!(CompactBlockShape::DEFAULT_RANGE.is_default_shielded_shape());
        let orchard_nullifiers =
            CompactBlockShape::for_nullifier_range(&[lightwalletd::PoolType::Orchard as i32])?;
        assert!(!orchard_nullifiers.is_default_shielded_shape());
        assert_eq!(
            orchard_nullifiers.encoded_range_selection(),
            Some(EncodedRangeSelection {
                shielded: ShieldedProjectionSelection::new(false, true, false, true),
                include_transparent: false,
                include_pq_transparent: false,
            })
        );
        let sapling_nullifiers =
            CompactBlockShape::for_nullifier_range(&[lightwalletd::PoolType::Sapling as i32])?;
        assert_eq!(
            sapling_nullifiers.encoded_range_selection(),
            Some(EncodedRangeSelection {
                shielded: ShieldedProjectionSelection::new(true, false, false, true),
                include_transparent: false,
                include_pq_transparent: false,
            })
        );
        let transparent_only_nullifiers =
            CompactBlockShape::for_nullifier_range(&[lightwalletd::PoolType::Transparent as i32])?;
        assert_eq!(
            transparent_only_nullifiers,
            CompactBlockShape::DEFAULT_NULLIFIER_RANGE
        );
        Ok(())
    }

    #[test]
    fn unary_and_transparent_shapes_map_to_splice_and_range_selections() -> eyre::Result<()> {
        assert_eq!(
            CompactBlockShape::FULL_BLOCK.unary_splice_selection(),
            Some(CompactBlockSpliceSelection::FULL_BLOCK)
        );
        assert_eq!(
            CompactBlockShape::BLOCK_NULLIFIERS.unary_splice_selection(),
            Some(CompactBlockSpliceSelection::BLOCK_NULLIFIERS)
        );
        assert!(!CompactBlockShape::BLOCK_NULLIFIERS.uses_canonical_encoded_range());
        assert!(!CompactBlockShape::FULL_BLOCK.uses_canonical_encoded_range());
        assert!(
            !CompactBlockShape::for_mempool(&[lightwalletd::PoolType::Orchard as i32])?
                .uses_canonical_encoded_range()
        );
        let transparent_orchard = CompactBlockShape::for_range(&[
            lightwalletd::PoolType::Transparent as i32,
            lightwalletd::PoolType::Orchard as i32,
        ])?;
        assert!(transparent_orchard.uses_canonical_encoded_range());
        assert_eq!(
            transparent_orchard.encoded_range_selection(),
            Some(EncodedRangeSelection {
                shielded: ShieldedProjectionSelection::new(false, true, false, false),
                include_transparent: true,
                include_pq_transparent: false,
            })
        );
        let orchard_range =
            CompactBlockShape::for_range(&[lightwalletd::PoolType::Orchard as i32])?;
        assert!(!orchard_range.is_default_shielded_shape());
        assert_eq!(
            orchard_range.encoded_range_selection(),
            Some(EncodedRangeSelection {
                shielded: ShieldedProjectionSelection::new(false, true, false, false),
                include_transparent: false,
                include_pq_transparent: false,
            })
        );
        Ok(())
    }

    #[test]
    fn an_ironwood_omitting_selection_has_a_default_shielded_equivalent() -> eyre::Result<()> {
        let sapling_orchard = &[
            lightwalletd::PoolType::Sapling as i32,
            lightwalletd::PoolType::Orchard as i32,
        ];
        for (shape, expected) in [
            (
                CompactBlockShape::for_range(sapling_orchard)?,
                Some(CompactBlockShape::DEFAULT_RANGE),
            ),
            (
                CompactBlockShape::for_nullifier_range(sapling_orchard)?,
                Some(CompactBlockShape::DEFAULT_NULLIFIER_RANGE),
            ),
            (
                CompactBlockShape::DEFAULT_RANGE,
                Some(CompactBlockShape::DEFAULT_RANGE),
            ),
            (
                CompactBlockShape::DEFAULT_NULLIFIER_RANGE,
                Some(CompactBlockShape::DEFAULT_NULLIFIER_RANGE),
            ),
        ] {
            assert_eq!(shape.default_shielded_equivalent(), expected);
        }
        for shape in [
            CompactBlockShape::for_range(&[lightwalletd::PoolType::Orchard as i32])?,
            CompactBlockShape::for_range(&[lightwalletd::PoolType::Ironwood as i32])?,
            CompactBlockShape::for_nullifier_range(&[lightwalletd::PoolType::Sapling as i32])?,
            CompactBlockShape::FULL_BLOCK,
            CompactBlockShape::BLOCK_NULLIFIERS,
        ] {
            assert_eq!(shape.default_shielded_equivalent(), None);
        }
        Ok(())
    }

    #[test]
    fn ironwood_omission_encodes_identically_below_activation() -> eyre::Result<()> {
        let block = mixed_block()?;
        let scan = CompactTransactionData {
            ironwood_actions: vec![CompactShieldedAction {
                nullifier: [0x41; 32],
                commitment: [0x42; 32],
                ephemeral_key: [0x43; 32],
                ciphertext: [0x44; 52],
            }],
            ..CompactTransactionData::default()
        };
        let with_ironwood = CompactBlock::new(
            BlockId::new(BlockHeight::new(9), BlockHash::from_bytes([9; 32])),
            BlockHash::from_bytes([8; 32]),
            9,
            vec![CompactTransaction {
                index: 0,
                transaction_id: TransactionId::from_bytes([1; 32]),
                data: scan,
            }],
            CompactChainMetadata {
                sapling_commitment_tree_size: 1,
                orchard_commitment_tree_size: 2,
                ironwood_commitment_tree_size: 3,
            },
        )?;
        let without_ironwood = CompactBlock::new(
            BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([10; 32])),
            BlockHash::from_bytes([9; 32]),
            10,
            Vec::new(),
            CompactChainMetadata {
                sapling_commitment_tree_size: 1,
                orchard_commitment_tree_size: 2,
                ironwood_commitment_tree_size: 3,
            },
        )?;
        let sapling_orchard = &[
            lightwalletd::PoolType::Sapling as i32,
            lightwalletd::PoolType::Orchard as i32,
        ];
        for (omitting, default) in [
            (
                CompactBlockShape::for_range(sapling_orchard)?,
                CompactBlockShape::DEFAULT_RANGE,
            ),
            (
                CompactBlockShape::for_nullifier_range(sapling_orchard)?,
                CompactBlockShape::DEFAULT_NULLIFIER_RANGE,
            ),
        ] {
            // A block without Ironwood actions encodes identically either way.
            assert_eq!(
                omitting.message(block.clone())?,
                default.message(block.clone())?
            );
            assert_eq!(
                omitting.message(without_ironwood.clone())?,
                default.message(without_ironwood.clone())?
            );
            // A block carrying Ironwood actions differs, so the equivalence
            // only holds below activation.
            assert_ne!(
                omitting.message(with_ironwood.clone())?,
                default.message(with_ironwood.clone())?
            );
        }
        Ok(())
    }

    #[test]
    fn ironwood_activation_judgement_follows_the_admitted_schedule() -> eyre::Result<()> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let activation = activations
            .activation_height_by_name(ShieldedProtocol::Ironwood.activation_upgrade_name())
            .ok_or_else(|| eyre::eyre!("fixture schedule lacks Ironwood activation"))?;
        assert!(!ironwood_active_at_or_below(
            &activations,
            BlockHeight::new(activation.value() - 1)
        ));
        assert!(ironwood_active_at_or_below(
            &activations,
            BlockHeight::new(activation.value())
        ));
        assert!(ironwood_active_at_or_below(
            &activations,
            BlockHeight::new(activation.value() + 1)
        ));
        Ok(())
    }

    #[test]
    fn fees_outside_the_wire_range_fail_even_for_an_omitted_transaction() -> eyre::Result<()> {
        let scan = CompactTransactionData {
            fee_zat: Some(u64::from(u32::MAX) + 1),
            ..CompactTransactionData::default()
        };
        let projected = CompactBlockShape::for_range(&[])?.encode_transaction(transaction(0, scan));
        assert!(matches!(projected, Err(status) if status.code() == tonic::Code::DataLoss));
        Ok(())
    }

    #[test]
    fn nullifiers_and_explicit_pools_select_orchard_and_ironwood_independently() -> eyre::Result<()>
    {
        let action = |nf| CompactShieldedAction {
            nullifier: [nf; 32],
            commitment: [10; 32],
            ephemeral_key: [11; 32],
            ciphertext: [12; 52],
        };
        let scan = CompactTransactionData {
            orchard_actions: vec![action(9)],
            ironwood_actions: vec![action(20)],
            ..CompactTransactionData::default()
        };
        let nullifiers = CompactBlockShape::for_nullifier_range(&[])?
            .encode_transaction(transaction(0, scan.clone()))?
            .ok_or_else(|| eyre::eyre!("missing nullifier transaction"))?;
        assert_eq!(
            nullifiers.ironwood_actions,
            [lightwalletd::CompactOrchardAction {
                nullifier: vec![20; 32],
                ..lightwalletd::CompactOrchardAction::default()
            }]
        );
        assert_eq!(
            nullifiers.actions,
            [lightwalletd::CompactOrchardAction {
                nullifier: vec![9; 32],
                ..lightwalletd::CompactOrchardAction::default()
            }]
        );
        let orchard = CompactBlockShape::for_range(&[lightwalletd::PoolType::Orchard as i32])?
            .encode_transaction(transaction(0, scan))?
            .ok_or_else(|| eyre::eyre!("missing Orchard transaction"))?;
        assert_eq!(
            orchard.ironwood_actions,
            [] as [lightwalletd::CompactOrchardAction; 0]
        );
        assert_eq!(orchard.actions.len(), 1);
        Ok(())
    }

    #[test]
    fn mempool_transparent_selection_exposes_inputs_and_outputs() -> eyre::Result<()> {
        let input_only = CompactTransactionData {
            transparent_inputs: vec![CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes([5; 32]),
                previous_output_index: 7,
            }],
            ..CompactTransactionData::default()
        };
        let selection =
            CompactBlockShape::for_mempool(&[lightwalletd::PoolType::Transparent as i32])?;
        let input_only_tx = selection
            .encode_transaction(transaction(0, input_only.clone()))?
            .ok_or_else(|| eyre::eyre!("missing mempool input-only transaction"))?;
        assert_eq!(
            input_only_tx.vin,
            [lightwalletd::CompactTxIn {
                prevout_txid: [5; 32].to_vec(),
                prevout_index: 7,
            }]
        );
        assert_eq!(input_only_tx.vout, [] as [lightwalletd::TxOut; 0]);
        let scan = CompactTransactionData {
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 11,
                script_pub_key: vec![0x51],
            }],
            ..input_only
        };
        let tx = selection
            .encode_transaction(transaction(0, scan))?
            .ok_or_else(|| eyre::eyre!("missing mempool output"))?;
        assert_eq!(
            tx.vin,
            [lightwalletd::CompactTxIn {
                prevout_txid: [5; 32].to_vec(),
                prevout_index: 7,
            }]
        );
        assert_eq!(
            tx.vout,
            [lightwalletd::TxOut {
                value: 11,
                script_pub_key: vec![0x51]
            }]
        );

        let pq_input_only = CompactTransactionData {
            post_quantum_inputs: vec![CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes([9; 32]),
                previous_output_index: 2,
            }],
            ..CompactTransactionData::default()
        };
        assert!(
            selection
                .encode_transaction(transaction(0, pq_input_only.clone()))?
                .is_none()
        );
        let pq_selection =
            CompactBlockShape::for_mempool(&[lightwalletd::PoolType::PqTransparent as i32])?;
        let pq_tx = pq_selection
            .encode_transaction(transaction(0, pq_input_only))?
            .ok_or_else(|| eyre::eyre!("missing mempool PQ-input-only transaction"))?;
        assert_eq!(
            pq_tx.pq_vin,
            [lightwalletd::CompactTxIn {
                prevout_txid: [9; 32].to_vec(),
                prevout_index: 2,
            }]
        );
        assert_eq!(pq_tx.pq_vout, [] as [lightwalletd::CompactPqTxOut; 0]);
        Ok(())
    }

    #[test]
    fn structured_scan_data_maps_every_pool_exactly() -> Result<(), Status> {
        let transaction_id = zinder_core::TransactionId::from_bytes([0x41; 32]);
        let previous_transaction_id = zinder_core::TransactionId::from_bytes([0x42; 32]);
        let data = CompactTransactionData {
            fee_zat: Some(23),
            sapling_spends: vec![CompactSaplingSpend {
                nullifier: [0x11; 32],
            }],
            sapling_outputs: vec![CompactSaplingOutput {
                commitment: [0x12; 32],
                ephemeral_key: [0x13; 32],
                ciphertext: [0x14; 52],
            }],
            orchard_actions: vec![CompactShieldedAction {
                nullifier: [0x21; 32],
                commitment: [0x22; 32],
                ephemeral_key: [0x23; 32],
                ciphertext: [0x24; 52],
            }],
            ironwood_actions: vec![CompactShieldedAction {
                nullifier: [0x31; 32],
                commitment: [0x32; 32],
                ephemeral_key: [0x33; 32],
                ciphertext: [0x34; 52],
            }],
            transparent_inputs: vec![CompactTransparentInput {
                previous_transaction_id,
                previous_output_index: 7,
            }],
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 99,
                script_pub_key: vec![0x51, 0x21],
            }],
            ..CompactTransactionData::default()
        };

        let mapped = CompactBlockShape::FULL_BLOCK
            .encode_transaction(CompactTransaction {
                index: 5,
                transaction_id,
                data,
            })?
            .ok_or_else(|| Status::internal("full block omitted a transaction"))?;

        assert_eq!(mapped.index, 5);
        assert_eq!(mapped.txid, encode_internal_transaction_id(transaction_id));
        assert_eq!(mapped.fee, 23);
        assert_eq!(mapped.spends[0].nf, vec![0x11; 32]);
        assert_eq!(mapped.outputs[0].cmu, vec![0x12; 32]);
        assert_eq!(mapped.outputs[0].ephemeral_key, vec![0x13; 32]);
        assert_eq!(mapped.outputs[0].ciphertext, vec![0x14; 52]);
        assert_eq!(mapped.actions[0].nullifier, vec![0x21; 32]);
        assert_eq!(mapped.actions[0].cmx, vec![0x22; 32]);
        assert_eq!(mapped.actions[0].ephemeral_key, vec![0x23; 32]);
        assert_eq!(mapped.actions[0].ciphertext, vec![0x24; 52]);
        assert_eq!(mapped.ironwood_actions[0].nullifier, vec![0x31; 32]);
        assert_eq!(mapped.ironwood_actions[0].cmx, vec![0x32; 32]);
        assert_eq!(mapped.ironwood_actions[0].ephemeral_key, vec![0x33; 32]);
        assert_eq!(mapped.ironwood_actions[0].ciphertext, vec![0x34; 52]);
        assert_eq!(
            mapped.vin[0].prevout_txid,
            encode_internal_transaction_id(previous_transaction_id)
        );
        assert_eq!(mapped.vin[0].prevout_index, 7);
        assert_eq!(mapped.vout[0].value, 99);
        assert_eq!(mapped.vout[0].script_pub_key, vec![0x51, 0x21]);
        Ok(())
    }

    #[test]
    fn pool_type_5_behavior_across_payloads() -> Result<(), Status> {
        let pq = lightwalletd::PoolType::PqTransparent as i32;
        let invalid = lightwalletd::PoolType::Invalid as i32;
        for payload in [Payload::SelectedPools, Payload::Mempool, Payload::FullBlock] {
            let expected = CompactBlockShape {
                sapling: false,
                orchard: false,
                ironwood: false,
                transparent: false,
                pq_transparent: true,
                payload,
            };
            assert_eq!(
                CompactBlockShape::select(&[pq], payload)?,
                expected,
                "payload {payload:?} [pq]"
            );
            assert_eq!(
                CompactBlockShape::select(&[lightwalletd::PoolType::Orchard as i32, pq], payload)?,
                CompactBlockShape {
                    orchard: true,
                    ..expected
                },
                "payload {payload:?} [orchard, pq]"
            );
        }
        for payload in [Payload::Nullifiers, Payload::BlockNullifiers] {
            assert_eq!(
                CompactBlockShape::select(&[pq], payload)?,
                CompactBlockShape {
                    payload,
                    ..CompactBlockShape::DEFAULT_NULLIFIER_RANGE
                }
            );
            assert_eq!(
                CompactBlockShape::select(&[pq, lightwalletd::PoolType::Orchard as i32], payload)?,
                CompactBlockShape::select(&[lightwalletd::PoolType::Orchard as i32], payload)?
            );
        }
        for bad_pool_types in [
            vec![99],
            vec![-1],
            vec![pq, 99],
            vec![99, pq],
            vec![invalid],
            vec![pq, invalid],
            vec![invalid, pq],
        ] {
            for payload in [
                Payload::SelectedPools,
                Payload::Nullifiers,
                Payload::Mempool,
                Payload::FullBlock,
                Payload::BlockNullifiers,
            ] {
                assert_eq!(
                    CompactBlockShape::select(&bad_pool_types, payload)
                        .err()
                        .map(|status| status.code()),
                    Some(tonic::Code::InvalidArgument),
                    "payload {payload:?} {bad_pool_types:?}"
                );
            }
        }
        Ok(())
    }
}
