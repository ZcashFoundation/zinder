//! Engine-independent wallet transition planning and storage seam.

mod accounting;
mod planner;
mod store;

pub use accounting::{
    MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, WalletDurableReadMemo,
    WalletTransitionByteAccounting, checked_transition_bytes, logical_entry_bytes,
    validate_transition_logical_byte_limit,
};
pub use planner::{
    PlannedWalletTransition, WalletTransitionError, WalletTransitionPlanLimits,
    WalletTransitionPlanner, WalletTransitionRequest, WalletUndoSuffixCheck,
    apply_wallet_transition, extend_source_sequence_digest, spending_inputs,
    validate_resulting_settled_tip,
};
pub use store::{
    WalletPlannedRows, WalletTransitionBatch, WalletTransitionPublication, WalletTransitionRead,
    WalletTransitionStore,
};

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        convert::Infallible,
        num::NonZeroU64,
    };

    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
        CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
        CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, ChainEpochId, LockTime,
        Network, PrivacyShape, SerializedBytesDigest, TransactionComponentCounts, TransactionId,
        TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
        TransparentInputFact, TransparentInputKind, TransparentLockHash, TransparentOutPoint,
        TransparentOutputFact, TransparentUtxoSetCommitment, ValidatedCanonicalBlockReplay,
    };

    use super::*;
    use crate::{
        StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
        WalletAddressTransactionKey, WalletAddressUnspentOutputKey, WalletBlockHash,
        WalletOutpointKey, WalletProjectionAccumulator, WalletProjectionBuildState,
        WalletProjectionContractError, WalletProjectionDigest, WalletProjectionDigestBuilder,
        WalletProjectionFamilyRowCounts, WalletProjectionReadyEvidence, WalletProjectionRowFamily,
        WalletProjectionSourcePosition, WalletReorgUndo, WalletStoreControlRecord,
        WalletStoredTransactionPosition, WalletUtxoSetSummary,
    };

    struct InMemoryWalletTransitionStore {
        unspent_outputs: BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput>,
        unspent_outputs_by_address: BTreeSet<WalletAddressUnspentOutputKey>,
        spent_outputs: BTreeMap<WalletOutpointKey, StoredWalletSpentOutput>,
        address_transactions: BTreeMap<WalletAddressTransactionKey, TransactionId>,
        address_balances: BTreeMap<TransparentLockHash, WalletAddressBalance>,
        reorg_undo: BTreeMap<BlockHeight, WalletReorgUndo>,
        block_hashes: BTreeMap<BlockHeight, WalletBlockHash>,
        control: WalletStoreControlRecord,
    }

    impl InMemoryWalletTransitionStore {
        fn new_checkpointed(
            epoch_id: ChainEpochId,
            checkpoint_tip: BlockId,
            sequence_digest: CanonicalBlockFactsSequenceDigest,
            supported_reorg_depth: u32,
        ) -> Result<Self, Box<dyn std::error::Error>> {
            let block_hash_row = WalletBlockHash::new(checkpoint_tip);
            let mut block_hashes = BTreeMap::new();
            block_hashes.insert(checkpoint_tip.height, block_hash_row);

            let mut builder = WalletProjectionDigestBuilder::new();
            builder.append_row(
                WalletProjectionRowFamily::BlockHashByHeight,
                &block_hash_row.encode_key(),
                &block_hash_row.encode_value(),
            )?;
            let row_counts = builder.row_counts();
            let (projection_accumulator, projection_digest) = builder.finish_with_accumulator();

            let ready = WalletProjectionReadyEvidence {
                source_position: WalletProjectionSourcePosition::new(epoch_id, checkpoint_tip, 1),
                source_sequence_digest: sequence_digest,
                settled_tip: checkpoint_tip,
                projection_digest,
                projection_accumulator,
                row_counts,
                utxo_summary: WalletUtxoSetSummary {
                    utxo_count: 0,
                    total_value_zat: 0,
                    commitment: TransparentUtxoSetCommitment::empty(),
                },
            };
            let control = WalletStoreControlRecord {
                network: Network::ZcashRegtest,
                supported_reorg_depth,
                writer_generation: 1,
                build_state: WalletProjectionBuildState::Ready(ready),
            };
            Ok(Self {
                unspent_outputs: BTreeMap::new(),
                unspent_outputs_by_address: BTreeSet::new(),
                spent_outputs: BTreeMap::new(),
                address_transactions: BTreeMap::new(),
                address_balances: BTreeMap::new(),
                reorg_undo: BTreeMap::new(),
                block_hashes,
                control,
            })
        }

        fn ready_evidence(&self) -> Result<&WalletProjectionReadyEvidence, &'static str> {
            if let WalletProjectionBuildState::Ready(ready) = &self.control.build_state {
                Ok(ready)
            } else {
                Err("expected READY control state")
            }
        }

        fn recompute_digest(
            &self,
        ) -> Result<
            (
                WalletProjectionDigest,
                WalletProjectionAccumulator,
                WalletProjectionFamilyRowCounts,
            ),
            WalletProjectionContractError,
        > {
            let mut builder = WalletProjectionDigestBuilder::new();
            for (key, row) in &self.unspent_outputs {
                builder.append_row(
                    WalletProjectionRowFamily::TransparentUnspentOutput,
                    key.as_bytes(),
                    &row.encode_value()?,
                )?;
            }
            for key in &self.unspent_outputs_by_address {
                builder.append_row(
                    WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
                    key.as_bytes(),
                    &[],
                )?;
            }
            for (key, row) in &self.spent_outputs {
                builder.append_row(
                    WalletProjectionRowFamily::TransparentSpentOutput,
                    key.as_bytes(),
                    &row.encode_value(),
                )?;
            }
            for (key, txid) in &self.address_transactions {
                builder.append_row(
                    WalletProjectionRowFamily::TransparentAddressTransaction,
                    key.as_bytes(),
                    &txid.as_bytes(),
                )?;
            }
            for (lock_hash, balance) in &self.address_balances {
                builder.append_row(
                    WalletProjectionRowFamily::TransparentAddressBalance,
                    &lock_hash.as_bytes(),
                    &balance.encode_value(),
                )?;
            }
            for (height, undo) in &self.reorg_undo {
                builder.append_row(
                    WalletProjectionRowFamily::ReorgUndo,
                    &height.value().to_be_bytes(),
                    &undo.encode_value()?,
                )?;
            }
            for (height, block_hash) in &self.block_hashes {
                builder.append_row(
                    WalletProjectionRowFamily::BlockHashByHeight,
                    &height.value().to_be_bytes(),
                    &block_hash.encode_value(),
                )?;
            }
            let counts = builder.row_counts();
            let (accumulator, digest) = builder.finish_with_accumulator();
            Ok((digest, accumulator, counts))
        }

        fn assert_digest_matches_evidence(&self) -> Result<(), Box<dyn std::error::Error>> {
            let (digest, accumulator, counts) = self.recompute_digest()?;
            let evidence = self.ready_evidence()?;
            assert_eq!(digest, evidence.projection_digest);
            assert_eq!(accumulator, evidence.projection_accumulator);
            assert_eq!(counts, evidence.row_counts);
            Ok(())
        }
    }

    impl WalletTransitionRead for InMemoryWalletTransitionStore {
        type Error = Infallible;

        fn read_unspent_output(
            &self,
            key: WalletOutpointKey,
        ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
            Ok(self.unspent_outputs.get(&key).cloned())
        }

        fn read_unspent_output_by_address(
            &self,
            key: WalletAddressUnspentOutputKey,
        ) -> Result<bool, Self::Error> {
            Ok(self.unspent_outputs_by_address.contains(&key))
        }

        fn read_spent_output(
            &self,
            key: WalletOutpointKey,
        ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
            Ok(self.spent_outputs.get(&key).copied())
        }

        fn read_address_transaction(
            &self,
            key: WalletAddressTransactionKey,
        ) -> Result<Option<TransactionId>, Self::Error> {
            Ok(self.address_transactions.get(&key).copied())
        }

        fn read_address_balance(
            &self,
            address: TransparentLockHash,
        ) -> Result<Option<WalletAddressBalance>, Self::Error> {
            Ok(self.address_balances.get(&address).copied())
        }

        fn read_reorg_undo(
            &self,
            height: BlockHeight,
        ) -> Result<Option<WalletReorgUndo>, Self::Error> {
            Ok(self.reorg_undo.get(&height).cloned())
        }

        fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
            let mut total = 0_u64;
            for (height, undo) in &self.reorg_undo {
                if let Ok(encoded) = undo.encode_value() {
                    total = total.saturating_add(
                        logical_entry_bytes::<Infallible>(
                            &height.value().to_be_bytes(),
                            Some(&encoded),
                        )
                        .unwrap_or(u64::MAX),
                    );
                }
            }
            Ok(total)
        }

        fn read_block_hash(
            &self,
            height: BlockHeight,
        ) -> Result<Option<WalletBlockHash>, Self::Error> {
            Ok(self.block_hashes.get(&height).copied())
        }

        fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
            Ok(self.control.clone())
        }
    }

    impl WalletTransitionStore for InMemoryWalletTransitionStore {
        fn apply_transition_batch(
            &mut self,
            publication: WalletTransitionPublication,
        ) -> Result<(), Self::Error> {
            let batch = publication.rows;
            apply_opt_map(&mut self.unspent_outputs, batch.unspent_outputs);
            for (key, present) in batch.unspent_outputs_by_address {
                if present {
                    self.unspent_outputs_by_address.insert(key);
                } else {
                    self.unspent_outputs_by_address.remove(&key);
                }
            }
            apply_opt_map(&mut self.spent_outputs, batch.spent_outputs);
            apply_opt_map(&mut self.address_transactions, batch.address_transactions);
            apply_opt_map(&mut self.address_balances, batch.address_balances);
            apply_opt_map(&mut self.reorg_undo, batch.reorg_undo);
            apply_opt_map(&mut self.block_hashes, batch.block_hashes);
            self.control = publication.control;
            Ok(())
        }
    }

    fn apply_opt_map<K: Ord, V>(target: &mut BTreeMap<K, V>, delta: BTreeMap<K, Option<V>>) {
        for (key, maybe_val) in delta {
            match maybe_val {
                Some(entry) => {
                    target.insert(key, entry);
                }
                None => {
                    target.remove(&key);
                }
            }
        }
    }

    fn test_tx(
        txid: TransactionId,
        is_coinbase: bool,
        inputs: Vec<TransparentInputFact>,
        outputs: Vec<TransparentOutputFact>,
    ) -> CanonicalTransactionFacts {
        CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: txid,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::V4,
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 120,
                counts: TransactionComponentCounts {
                    transparent_input_count: u32::try_from(inputs.len()).unwrap_or(u32::MAX),
                    transparent_output_count: u32::try_from(outputs.len()).unwrap_or(u32::MAX),
                    ..TransactionComponentCounts::EMPTY
                },
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::Unclassified,
                is_coinbase,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x55]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: inputs,
            transparent_outputs: outputs,
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    }

    fn test_replay_block(
        height: u32,
        parent_hash: [u8; 32],
        block_hash: [u8; 32],
        transactions: Vec<CanonicalTransactionFacts>,
    ) -> ValidatedCanonicalBlockReplay {
        let block_id_hash = BlockHash::from_bytes(block_hash);
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                BlockHeight::new(height),
                block_id_hash,
                BlockHash::from_bytes(parent_hash),
                [0; 32],
                [0; 32],
                i64::from(height),
                0,
                [0; 32],
                0,
                0,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &block_id_hash.as_bytes(),
            ),
            transactions,
        };
        ValidatedCanonicalBlockReplay::from_authenticated_facts(
            facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )
    }

    fn replay_block_id(replay: &ValidatedCanonicalBlockReplay) -> BlockId {
        let header = &replay.facts().block_header;
        BlockId::new(header.height, header.block_hash)
    }

    fn sequence_digest_of(
        blocks: &[&ValidatedCanonicalBlockReplay],
    ) -> Result<CanonicalBlockFactsSequenceDigest, Box<dyn std::error::Error>> {
        let mut builder = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::CURRENT,
        );
        for replay in blocks {
            builder.try_append(replay.reference_digest())?;
        }
        Ok(builder.finish())
    }

    fn transition_limits() -> Result<WalletTransitionPlanLimits, &'static str> {
        let bytes = NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero limit")?;
        Ok(WalletTransitionPlanLimits::new(bytes))
    }

    fn sample_round_trip_batch() -> Result<WalletTransitionBatch, Box<dyn std::error::Error>> {
        let output_fact_a = TransparentOutputFact::script(0, 1_500, [0x76, 0xa9]);
        let output_fact_b = TransparentOutputFact::script(1, 900, [0x88, 0xac]);
        let lock_hash_a = output_fact_a.lock_hash();
        let lock_hash_b = output_fact_b.lock_hash();
        let txid = TransactionId::from_bytes([0x33; 32]);
        let outpoint = TransparentOutPoint::new(txid, 0);
        let deleted_outpoint = TransparentOutPoint::new(TransactionId::from_bytes([0x44; 32]), 1);
        let height_101 = BlockHeight::new(101);
        let height_100 = BlockHeight::new(100);
        let block_id_101 = BlockId::new(height_101, BlockHash::from_bytes([0xa1; 32]));

        let mut batch = WalletTransitionBatch::default();
        batch.unspent_outputs.insert(
            WalletOutpointKey::new(outpoint),
            Some(StoredWalletUnspentOutput::new(
                outpoint,
                output_fact_a.lock,
                1_500,
                WalletStoredTransactionPosition::new(txid, 0, height_101),
            )?),
        );
        batch
            .unspent_outputs
            .insert(WalletOutpointKey::new(deleted_outpoint), None);
        batch.unspent_outputs_by_address.insert(
            WalletAddressUnspentOutputKey::from_parts(lock_hash_a, height_101, outpoint),
            true,
        );
        batch.unspent_outputs_by_address.insert(
            WalletAddressUnspentOutputKey::from_parts(lock_hash_b, height_100, deleted_outpoint),
            false,
        );
        batch.spent_outputs.insert(
            WalletOutpointKey::new(deleted_outpoint),
            Some(StoredWalletSpentOutput::new(
                WalletStoredTransactionPosition::new(txid, 1, height_101),
                TransparentInputKind::Script,
                0,
            )),
        );
        batch.address_transactions.insert(
            WalletAddressTransactionKey::new(lock_hash_a, height_101, 0),
            Some(txid),
        );
        batch.address_transactions.insert(
            WalletAddressTransactionKey::new(lock_hash_b, height_100, 0),
            None,
        );
        batch.address_balances.insert(
            lock_hash_a,
            Some(WalletAddressBalance {
                lock_hash: lock_hash_a,
                balance_zat: 1_500,
            }),
        );
        batch.address_balances.insert(lock_hash_b, None);
        Ok(populate_round_trip_undo_and_hashes(
            batch,
            height_100,
            height_101,
            block_id_101,
            outpoint,
        ))
    }

    fn populate_round_trip_undo_and_hashes(
        mut batch: WalletTransitionBatch,
        height_100: BlockHeight,
        height_101: BlockHeight,
        block_id_101: BlockId,
        outpoint: TransparentOutPoint,
    ) -> WalletTransitionBatch {
        let seq_before = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            1,
            [0x55; 32],
        );
        let seq_after = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::CURRENT,
            2,
            [0x66; 32],
        );
        batch.reorg_undo.insert(
            height_101,
            Some(WalletReorgUndo {
                block: block_id_101,
                parent_hash: BlockHash::from_bytes([0xa0; 32]),
                source_sequence_digest_before: seq_before,
                source_sequence_digest_after: seq_after,
                created_outpoints: vec![WalletOutpointKey::new(outpoint)],
                displaced_outputs: Vec::new(),
                address_transaction_keys: Vec::new(),
            }),
        );
        batch.reorg_undo.insert(height_100, None);
        batch
            .block_hashes
            .insert(height_101, Some(WalletBlockHash::new(block_id_101)));
        batch
    }

    #[test]
    fn transition_batch_encode_decode_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let batch = sample_round_trip_batch()?;
        let encoded = batch.encode_rows()?;
        assert_eq!(encoded.len(), batch.row_count());
        assert_eq!(WalletTransitionBatch::from_encoded_rows(&encoded)?, batch);
        Ok(())
    }

    struct SampleChainBlocks {
        checkpoint: ValidatedCanonicalBlockReplay,
        block_101: ValidatedCanonicalBlockReplay,
        block_102: ValidatedCanonicalBlockReplay,
        block_102_reorg: ValidatedCanonicalBlockReplay,
        alpha_lock: TransparentLockHash,
        beta_lock: TransparentLockHash,
        first_outpoint: TransparentOutPoint,
        second_outpoint: TransparentOutPoint,
    }

    fn build_sample_chain_blocks() -> SampleChainBlocks {
        let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
        let alpha_output = TransparentOutputFact::script(0, 500, [0x76, 0x01]);
        let beta_output = TransparentOutputFact::script(1, 700, [0x76, 0x02]);
        let alpha_lock = alpha_output.lock_hash();
        let beta_lock = beta_output.lock_hash();
        let tx_101 = TransactionId::from_bytes([0x10; 32]);
        let block_101 = test_replay_block(
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![test_tx(
                tx_101,
                true,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::COINBASE_SENTINEL,
                )],
                vec![alpha_output, beta_output],
            )],
        );
        let first_outpoint = TransparentOutPoint::new(tx_101, 0);
        let second_outpoint = TransparentOutPoint::new(tx_101, 1);
        let block_102 = test_replay_block(
            102,
            [0xa1; 32],
            [0xa2; 32],
            vec![test_tx(
                TransactionId::from_bytes([0x20; 32]),
                false,
                vec![TransparentInputFact::new(0, first_outpoint)],
                vec![TransparentOutputFact::script(0, 300, [0x76, 0x02])],
            )],
        );
        let block_102_reorg = test_replay_block(
            102,
            [0xa1; 32],
            [0xb2; 32],
            vec![test_tx(
                TransactionId::from_bytes([0x21; 32]),
                false,
                vec![TransparentInputFact::new(0, second_outpoint)],
                vec![TransparentOutputFact::script(0, 400, [0x76, 0x01])],
            )],
        );
        SampleChainBlocks {
            checkpoint,
            block_101,
            block_102,
            block_102_reorg,
            alpha_lock,
            beta_lock,
            first_outpoint,
            second_outpoint,
        }
    }

    #[test]
    fn apply_wallet_transition_append_reorg_and_settlement_match_recomputed_digest()
    -> Result<(), Box<dyn std::error::Error>> {
        let epoch_id = ChainEpochId::new(1);
        let sample = build_sample_chain_blocks();
        let checkpoint_tip = replay_block_id(&sample.checkpoint);
        let limits = transition_limits()?;
        let mut store = InMemoryWalletTransitionStore::new_checkpointed(
            epoch_id,
            checkpoint_tip,
            sequence_digest_of(&[&sample.checkpoint])?,
            2,
        )?;

        let tip_102 = replay_block_id(&sample.block_102);
        apply_wallet_transition(
            &mut store,
            WalletTransitionRequest {
                rollback_range: None,
                replay_range: BlockHeightRange::inclusive(
                    BlockHeight::new(101),
                    BlockHeight::new(102),
                ),
                replay_rows: [Ok(sample.block_101.clone()), Ok(sample.block_102.clone())],
                expected_tip: tip_102,
                expected_sequence_digest: sequence_digest_of(&[
                    &sample.checkpoint,
                    &sample.block_101,
                    &sample.block_102,
                ])?,
                resulting_settled_tip: checkpoint_tip,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    epoch_id, tip_102, 2,
                ),
                undo_suffix_check: WalletUndoSuffixCheck::Incremental,
                limits,
            },
        )?;
        store.assert_digest_matches_evidence()?;
        assert!(store.read_address_balance(sample.alpha_lock)?.is_none());
        assert_eq!(
            store
                .read_address_balance(sample.beta_lock)?
                .map(|balance| balance.balance_zat),
            Some(1_000)
        );

        reorg_sample_block_102(&mut store, epoch_id, &sample, limits)?;
        settle_sample_through_104(&mut store, epoch_id, &sample, limits)
    }

    fn reorg_sample_block_102(
        store: &mut InMemoryWalletTransitionStore,
        epoch_id: ChainEpochId,
        sample: &SampleChainBlocks,
        limits: WalletTransitionPlanLimits,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let checkpoint_tip = replay_block_id(&sample.checkpoint);
        let tip_102_reorg = replay_block_id(&sample.block_102_reorg);
        apply_wallet_transition(
            store,
            WalletTransitionRequest {
                rollback_range: Some(BlockHeightRange::inclusive(
                    BlockHeight::new(102),
                    BlockHeight::new(102),
                )),
                replay_range: BlockHeightRange::inclusive(
                    BlockHeight::new(102),
                    BlockHeight::new(102),
                ),
                replay_rows: [Ok(sample.block_102_reorg.clone())],
                expected_tip: tip_102_reorg,
                expected_sequence_digest: sequence_digest_of(&[
                    &sample.checkpoint,
                    &sample.block_101,
                    &sample.block_102_reorg,
                ])?,
                resulting_settled_tip: checkpoint_tip,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    epoch_id,
                    tip_102_reorg,
                    3,
                ),
                undo_suffix_check: WalletUndoSuffixCheck::Full,
                limits,
            },
        )?;
        store.assert_digest_matches_evidence()?;
        assert!(
            store
                .read_unspent_output(WalletOutpointKey::new(sample.first_outpoint))?
                .is_some()
        );
        assert!(
            store
                .read_spent_output(WalletOutpointKey::new(sample.second_outpoint))?
                .is_some()
        );
        assert_eq!(
            store
                .read_address_balance(sample.alpha_lock)?
                .map(|balance| balance.balance_zat),
            Some(900)
        );
        assert!(store.read_address_balance(sample.beta_lock)?.is_none());
        Ok(())
    }

    fn settle_sample_through_104(
        store: &mut InMemoryWalletTransitionStore,
        epoch_id: ChainEpochId,
        sample: &SampleChainBlocks,
        limits: WalletTransitionPlanLimits,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let block_103 = test_replay_block(103, [0xb2; 32], [0xb3; 32], Vec::new());
        let block_104 = test_replay_block(104, [0xb3; 32], [0xb4; 32], Vec::new());
        let tip_104 = replay_block_id(&block_104);
        let tip_102_reorg = replay_block_id(&sample.block_102_reorg);
        let seq_104 = sequence_digest_of(&[
            &sample.checkpoint,
            &sample.block_101,
            &sample.block_102_reorg,
            &block_103,
            &block_104,
        ])?;
        apply_wallet_transition(
            store,
            WalletTransitionRequest {
                rollback_range: None,
                replay_range: BlockHeightRange::inclusive(
                    BlockHeight::new(103),
                    BlockHeight::new(104),
                ),
                replay_rows: [Ok(block_103), Ok(block_104)],
                expected_tip: tip_104,
                expected_sequence_digest: seq_104,
                resulting_settled_tip: tip_102_reorg,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    epoch_id, tip_104, 4,
                ),
                undo_suffix_check: WalletUndoSuffixCheck::Incremental,
                limits,
            },
        )?;
        store.assert_digest_matches_evidence()?;
        assert!(store.read_reorg_undo(BlockHeight::new(101))?.is_none());
        assert!(store.read_reorg_undo(BlockHeight::new(102))?.is_none());
        assert!(store.read_reorg_undo(BlockHeight::new(103))?.is_some());
        assert!(store.read_reorg_undo(BlockHeight::new(104))?.is_some());
        Ok(())
    }
}
