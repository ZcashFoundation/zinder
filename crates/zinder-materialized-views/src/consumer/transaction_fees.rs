//! `TransactionFees` materialized-view consumer.
//!
//! Materializes one [`TransactionFeesRecord`] per non-coinbase canonical
//! transaction into the consumer-owned `transaction_fees` column family
//! keyed by the canonical transaction id. The handler-side
//! `TransactionDetail` reads the record at request time to populate
//! `paid_fee_zat`, `prevout_resolution_status`, and the per-input
//! `value_zat` list when the wallet plane's transparent-output
//! resolution capability is online.
//!
//! When prevout resolution is offline the consumer still writes a row
//! per transaction with status `UNAVAILABLE` so the read path stays
//! uniform: the wire surface either has the field populated or carries
//! a typed `UNAVAILABLE` chip; it never silently zeroes the value.
//!
//! `paid_fee_zat` is [`zinder_core::transaction_fee_zat`] over the
//! transaction's resolved transparent input values, its intrinsic shielded
//! value balances, and its transparent outputs, for every privacy shape.
//!
//! ## Rewind correctness
//!
//! The primary records are keyed by txid (32 bytes), so the consumer
//! maintains a per-height txid index in a second column family
//! [`TRANSACTION_FEES_INDEX_COLUMN_FAMILY`] keyed by ascending height.
//! On revert the consumer reads the persisted txid list for the reverted
//! height, deletes each primary record, and deletes the index entry. This
//! is what makes rewind correct under reorg: a reorg-then-rewrite at
//! height H replaces the canonical block, so re-fetching the block at H
//! and using *its* txids to drive deletes would delete the WRONG txids.
//! The persisted index captures what was actually written at apply time.
//! The index is the schema's height undo index, so a store opened with a
//! reorg window keeps it only for that window's newest heights.

use std::collections::HashMap;

use prost::Message as _;
use zinder_core::wire::encode_internal_transaction_id;
use zinder_core::{
    BlockHeight, NetworkUpgradeActivations, TransactionFactsArtifact, TransactionId,
    TransactionIntrinsicValueBalances, TransparentInputFact, TransparentOutPoint,
    TransparentSpendFact, transaction_fee_zat,
};
use zinder_proto::v1::explorer::{
    PrevoutResolutionStatus, TransactionFeesRecord, TransparentInputValueRecord,
};

use crate::MaterializedViewRead;
use crate::consumer::undo_index::{HeightUndoIndex, MissingUndoPolicy};
use crate::consumer::{
    BlockCommitContext, BlockKeyedConsumer, MaterializedViewConsumerCtx,
    MaterializedViewConsumerError, MaterializedViewConsumerName, MaterializedViewConsumerSchema,
};

/// Column family holding per-transaction fee records keyed by 32-byte txid.
pub const TRANSACTION_FEES_COLUMN_FAMILY: &str = "transaction_fees";

/// Column family holding the per-height txid index used by rewind.
///
/// Key: ascending big-endian block height (4 bytes).
/// Value: concatenation of 32-byte non-coinbase txids in canonical order.
pub const TRANSACTION_FEES_INDEX_COLUMN_FAMILY: &str = "transaction_fees_index";

/// Column families the consumer needs registered before its first write.
pub const TRANSACTION_FEES_COLUMN_FAMILIES: &[&str] = &[
    TRANSACTION_FEES_COLUMN_FAMILY,
    TRANSACTION_FEES_INDEX_COLUMN_FAMILY,
];

/// Stable consumer name persisted in the SDK cursor table.
pub const TRANSACTION_FEES_CONSUMER_NAME: MaterializedViewConsumerName =
    MaterializedViewConsumerName::from_static("transaction_fees");

/// On-disk schema declaration for the transaction-fees materialized-view consumer.
pub const TRANSACTION_FEES_SCHEMA: MaterializedViewConsumerSchema =
    MaterializedViewConsumerSchema::new(
        TRANSACTION_FEES_CONSUMER_NAME,
        4,
        TRANSACTION_FEES_COLUMN_FAMILIES,
    )
    .with_height_undo_index(TRANSACTION_FEES_INDEX_COLUMN_FAMILY);

const TXID_LEN: usize = 32;

const UNDO_INDEX: HeightUndoIndex<TXID_LEN, TXID_LEN, TransactionFeesConsumerError> =
    HeightUndoIndex {
        primary_cf: TRANSACTION_FEES_COLUMN_FAMILY,
        index_cf: TRANSACTION_FEES_INDEX_COLUMN_FAMILY,
        missing: MissingUndoPolicy::AllowAbsent,
        malformed: |height, bytes| TransactionFeesConsumerError::IndexLengthMismatch {
            height,
            bytes,
        },
        primary_key: |_height, transaction_id| *transaction_id,
    };

/// Materializes per-tx paid-fee records.
#[derive(Default)]
pub struct TransactionFeesConsumer;

impl TransactionFeesConsumer {
    /// Builds the consumer.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Returns the [`TransactionFeesRecord`] for `transaction_id`, when one
    /// was materialized.
    pub fn read_fees_record(
        store: &crate::store::MaterializedViewStore,
        transaction_id: TransactionId,
    ) -> Result<Option<TransactionFeesRecord>, crate::error::MaterializedViewStoreError> {
        let key = encode_internal_transaction_id(transaction_id);
        let Some(bytes) = store.get_consumer(TRANSACTION_FEES_COLUMN_FAMILY, &key)? else {
            return Ok(None);
        };
        Ok(TransactionFeesRecord::decode(bytes.as_slice()).ok())
    }

    /// Batch-reads fee records for `transaction_ids`. Issues one
    /// `multi_get_cf` so the read path avoids N seeks for an N-transaction
    /// page.
    pub fn read_fees_records_many(
        store: &crate::store::MaterializedViewStore,
        transaction_ids: &[TransactionId],
    ) -> Result<
        HashMap<TransactionId, TransactionFeesRecord>,
        crate::error::MaterializedViewStoreError,
    > {
        if transaction_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let keys: Vec<[u8; TXID_LEN]> = transaction_ids
            .iter()
            .map(|transaction_id| encode_internal_transaction_id(*transaction_id))
            .collect();
        let values = store.multi_get_consumer(TRANSACTION_FEES_COLUMN_FAMILY, &keys)?;
        let mut out = HashMap::with_capacity(values.len());
        for (transaction_id, maybe_bytes) in transaction_ids.iter().copied().zip(values) {
            if let Some(bytes) = maybe_bytes
                && let Ok(record) = TransactionFeesRecord::decode(bytes.as_slice())
            {
                out.insert(transaction_id, record);
            }
        }
        Ok(out)
    }
}

impl BlockKeyedConsumer for TransactionFeesConsumer {
    fn name(&self) -> MaterializedViewConsumerName {
        TRANSACTION_FEES_CONSUMER_NAME
    }

    fn apply_block(
        &mut self,
        block: &BlockCommitContext,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        let transparent_spends = block.transparent_spends();
        let intrinsic_value_balances = block.transaction_intrinsic_value_balances();
        let fees_cf = ctx
            .store
            .consumer_column_family(TRANSACTION_FEES_COLUMN_FAMILY)?;

        let non_coinbase = block
            .transactions
            .iter()
            .filter(|transaction| !transaction.public_facts.is_coinbase);
        let non_coinbase_count = block
            .transactions
            .iter()
            .filter(|transaction| !transaction.public_facts.is_coinbase)
            .count();
        let mut index_payload: Vec<u8> = Vec::with_capacity(non_coinbase_count * TXID_LEN);

        for transaction in non_coinbase {
            let transaction_id_bytes = transaction.location.transaction_id.as_bytes();
            let record = build_fee_record(
                transaction,
                &block.activations,
                block.height,
                transparent_spends.as_deref(),
                intrinsic_value_balances.as_deref(),
            );
            let mut payload = Vec::with_capacity(record.encoded_len());
            record
                .encode(&mut payload)
                .map_err(|error| TransactionFeesConsumerError::Encode(error.to_string()))?;
            ctx.batch.put_cf(&fees_cf, transaction_id_bytes, payload);
            index_payload.extend_from_slice(&transaction_id_bytes);
        }

        UNDO_INDEX.stage(ctx, block.height, index_payload)?;
        Ok(())
    }

    fn revert_block(
        &mut self,
        height: BlockHeight,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        UNDO_INDEX.revert(ctx, height)
    }
}

/// Builds one transaction's fee record.
///
/// Facts that [`transaction_fee_zat`] refuses as an impossible fee leave the
/// paid fee unknown, as an unresolved input does, rather than failing the
/// block. The resolution is complete only when every script input and every
/// post-quantum input resolved its previous output.
fn build_fee_record(
    transaction: &TransactionFactsArtifact,
    activations: &NetworkUpgradeActivations,
    height: BlockHeight,
    transparent_spends: Option<&HashMap<TransparentOutPoint, TransparentSpendFact>>,
    intrinsic_value_balances: Option<&HashMap<TransactionId, TransactionIntrinsicValueBalances>>,
) -> TransactionFeesRecord {
    let transaction_id = transaction.location.transaction_id;
    let input_values = |inputs: &[TransparentInputFact]| -> Vec<Option<u64>> {
        inputs
            .iter()
            .map(|input| {
                transparent_spends
                    .and_then(|spends| spends.get(&input.spent_outpoint))
                    .map(|spend| spend.spent_value_zat)
            })
            .collect()
    };
    let script_values_zat = input_values(&transaction.transparent_inputs);
    let post_quantum_values_zat = input_values(&transaction.post_quantum_inputs);
    let paid_fee_zat = transaction_fee_zat(
        &transaction.public_facts,
        intrinsic_value_balances.and_then(|balances| balances.get(&transaction_id).copied()),
        transaction
            .transparent_inputs
            .iter()
            .chain(&transaction.post_quantum_inputs)
            .map(|input| input.spent_outpoint)
            .zip(
                script_values_zat
                    .iter()
                    .chain(&post_quantum_values_zat)
                    .copied(),
            ),
        transaction
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    )
    .ok()
    .flatten();
    let logical_actions = transaction
        .public_facts
        .zip317_logical_actions(activations, height)
        .unwrap_or(0);
    if transparent_spends.is_none() {
        return TransactionFeesRecord {
            paid_fee_zat,
            prevout_resolution_status: PrevoutResolutionStatus::Unavailable as i32,
            transparent_inputs: Vec::new(),
            logical_actions,
            post_quantum_inputs: Vec::new(),
        };
    }
    let status = if script_values_zat
        .iter()
        .chain(&post_quantum_values_zat)
        .any(Option::is_none)
    {
        PrevoutResolutionStatus::Partial
    } else {
        PrevoutResolutionStatus::Resolved
    };
    TransactionFeesRecord {
        paid_fee_zat,
        prevout_resolution_status: status as i32,
        transparent_inputs: input_value_records(&transaction.transparent_inputs, script_values_zat),
        logical_actions,
        post_quantum_inputs: input_value_records(
            &transaction.post_quantum_inputs,
            post_quantum_values_zat,
        ),
    }
}

fn input_value_records(
    inputs: &[TransparentInputFact],
    values_zat: Vec<Option<u64>>,
) -> Vec<TransparentInputValueRecord> {
    inputs
        .iter()
        .zip(values_zat)
        .map(|(input, value_zat)| TransparentInputValueRecord {
            input_index: input.input_index,
            value_zat,
        })
        .collect()
}

/// Consumer-specific failure modes [`TransactionFeesConsumer`] can surface.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransactionFeesConsumerError {
    /// Storage encoding of the materialized record failed.
    #[error("TransactionFeesRecord prost encode failed: {0}")]
    Encode(String),
    /// Per-height txid index was not a clean multiple of 32 bytes.
    #[error(
        "transaction_fees_index entry for height {height} has {bytes} bytes, not a multiple of 32"
    )]
    IndexLengthMismatch {
        /// Height whose persisted index was malformed.
        height: u32,
        /// Byte length actually persisted.
        bytes: usize,
    },
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use zinder_core::{
        BlockHash, BlockHeight, LockTime, TransactionComponentCounts, TransactionFactsArtifact,
        TransactionId, TransactionIntrinsicValueBalances, TransactionLocation,
        TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLockHash,
        TransparentOutPoint, TransparentOutputFact, TransparentSpendFact, classify_privacy_shape,
    };
    use zinder_proto::v1::explorer::PrevoutResolutionStatus;

    use super::build_fee_record;

    const TRANSPARENT_INPUT_VALUE_ZAT: u64 = 50_000;
    const TRANSPARENT_OUTPUT_VALUE_ZAT: u64 = 40_000;

    type Spends = HashMap<TransparentOutPoint, TransparentSpendFact>;
    type Balances = HashMap<TransactionId, TransactionIntrinsicValueBalances>;

    fn transaction_id() -> TransactionId {
        TransactionId::from_bytes([2; 32])
    }

    fn transaction_with_resolved_transparent_input(
        counts: TransactionComponentCounts,
        transparent_output_value_zat: Option<u64>,
    ) -> (TransactionFactsArtifact, Spends) {
        let transaction_id = transaction_id();
        let block_height = BlockHeight::new(100);
        let block_hash = BlockHash::from_bytes([3; 32]);
        let spent_outpoint = TransparentOutPoint::new(TransactionId::from_bytes([1; 32]), 0);
        let transparent_outputs = transparent_output_value_zat.map_or_else(Vec::new, |value_zat| {
            vec![TransparentOutputFact::script(
                0,
                value_zat,
                b"script".to_vec(),
            )]
        });
        let transparent_inputs = if counts.transparent_input_count == 0 {
            Vec::new()
        } else {
            vec![TransparentInputFact::new(0, spent_outpoint)]
        };
        let transaction = TransactionFactsArtifact::new(
            TransactionLocation::new(transaction_id, block_height, block_hash, 1),
            TransactionPublicFacts {
                transaction_id,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::V5,
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 0,
                counts,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: classify_privacy_shape(counts, false, TransactionVersion::V5),
                is_coinbase: false,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
        )
        .with_transparent_facts(transparent_inputs, transparent_outputs);
        let transparent_spends = HashMap::from([(
            spent_outpoint,
            TransparentSpendFact::new(
                spent_outpoint,
                0,
                transaction_id,
                1,
                block_height,
                block_hash,
                TRANSPARENT_INPUT_VALUE_ZAT,
                TransparentLockHash::from_bytes([5; 32]),
                BlockHeight::new(50),
                BlockHash::from_bytes([6; 32]),
            ),
        )]);
        (transaction, transparent_spends)
    }

    fn balances(sapling_zat: i64) -> Balances {
        HashMap::from([(
            transaction_id(),
            TransactionIntrinsicValueBalances::new(0, sapling_zat, 0, 0),
        )])
    }

    #[test]
    fn transparent_only_transaction_materializes_resolved_paid_fee() {
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let (transaction, transparent_spends) =
            transaction_with_resolved_transparent_input(counts, Some(TRANSPARENT_OUTPUT_VALUE_ZAT));

        let record =
            build_test_fee_record(&transaction, Some(&transparent_spends), Some(&balances(0)));

        assert_eq!(record.paid_fee_zat, Some(10_000));
        assert_eq!(
            record.prevout_resolution_status,
            PrevoutResolutionStatus::Resolved as i32
        );
    }

    fn with_post_quantum_input(
        transaction: TransactionFactsArtifact,
        spends: &mut Spends,
        resolved: bool,
    ) -> TransactionFactsArtifact {
        let spent_outpoint = TransparentOutPoint::new(TransactionId::from_bytes([7; 32]), 3);
        if resolved {
            spends.insert(
                spent_outpoint,
                TransparentSpendFact::new(
                    spent_outpoint,
                    0,
                    transaction_id(),
                    1,
                    BlockHeight::new(100),
                    BlockHash::from_bytes([3; 32]),
                    20_000,
                    TransparentLockHash::of_post_quantum(1, 1, &[8; 32]),
                    BlockHeight::new(60),
                    BlockHash::from_bytes([6; 32]),
                ),
            );
        }
        transaction.with_post_quantum_inputs(vec![TransparentInputFact::new(0, spent_outpoint)])
    }

    #[test]
    fn post_quantum_input_values_complete_the_resolution() {
        // One script input and one post-quantum input.
        let counts = TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let (mut transaction, mut transparent_spends) =
            transaction_with_resolved_transparent_input(counts, Some(TRANSPARENT_OUTPUT_VALUE_ZAT));
        transaction.public_facts.version = TransactionVersion::V7;
        transaction.public_facts.explicit_fee_zat = Some(1_200);
        let unresolved =
            with_post_quantum_input(transaction.clone(), &mut transparent_spends, false);
        let partial =
            build_test_fee_record(&unresolved, Some(&transparent_spends), Some(&balances(0)));
        let resolved = with_post_quantum_input(transaction, &mut transparent_spends, true);
        let complete =
            build_test_fee_record(&resolved, Some(&transparent_spends), Some(&balances(0)));

        assert_eq!(partial.paid_fee_zat, Some(1_200));
        assert_eq!(
            partial.prevout_resolution_status,
            PrevoutResolutionStatus::Partial as i32
        );
        assert_eq!(complete.paid_fee_zat, Some(1_200));
        assert_eq!(
            complete.prevout_resolution_status,
            PrevoutResolutionStatus::Resolved as i32
        );
        assert_eq!(complete.transparent_inputs.len(), 1);
        assert_eq!(complete.post_quantum_inputs.len(), 1);
        assert_eq!(complete.post_quantum_inputs[0].value_zat, Some(20_000));
    }

    #[test]
    fn shielding_transaction_subtracts_the_value_entering_the_pool() {
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            sapling_output_count: 2,
            ..TransactionComponentCounts::EMPTY
        };
        let (transaction, transparent_spends) =
            transaction_with_resolved_transparent_input(counts, None);

        let record = build_test_fee_record(
            &transaction,
            Some(&transparent_spends),
            Some(&balances(-45_000)),
        );

        assert_eq!(record.paid_fee_zat, Some(5_000));
        assert_eq!(
            record.prevout_resolution_status,
            PrevoutResolutionStatus::Resolved as i32
        );
    }

    #[test]
    fn mixed_transaction_counts_transparent_and_shielded_value() {
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            sapling_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let (transaction, transparent_spends) =
            transaction_with_resolved_transparent_input(counts, Some(TRANSPARENT_OUTPUT_VALUE_ZAT));

        let record = build_test_fee_record(
            &transaction,
            Some(&transparent_spends),
            Some(&balances(-8_000)),
        );

        assert_eq!(record.paid_fee_zat, Some(2_000));
    }

    #[test]
    fn missing_value_balances_leave_the_paid_fee_unavailable() {
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let (transaction, transparent_spends) =
            transaction_with_resolved_transparent_input(counts, Some(TRANSPARENT_OUTPUT_VALUE_ZAT));

        let offline = build_test_fee_record(&transaction, Some(&transparent_spends), None);
        let missing_row = build_test_fee_record(
            &transaction,
            Some(&transparent_spends),
            Some(&HashMap::new()),
        );

        assert_eq!(offline.paid_fee_zat, None);
        assert_eq!(missing_row.paid_fee_zat, None);
        assert_eq!(
            missing_row.prevout_resolution_status,
            PrevoutResolutionStatus::Resolved as i32
        );
        assert_eq!(missing_row.transparent_inputs[0].value_zat, Some(50_000));
    }

    #[test]
    fn shielded_only_fee_needs_no_prevout_resolution() {
        let counts = TransactionComponentCounts {
            sapling_spend_count: 1,
            sapling_output_count: 2,
            ..TransactionComponentCounts::EMPTY
        };
        let (transaction, _) = transaction_with_resolved_transparent_input(counts, None);

        let record = build_test_fee_record(&transaction, None, Some(&balances(10_000)));

        assert_eq!(record.paid_fee_zat, Some(10_000));
        assert_eq!(
            record.prevout_resolution_status,
            PrevoutResolutionStatus::Unavailable as i32
        );
    }

    #[test]
    fn impossible_fee_is_recorded_as_unknown() {
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let (transaction, transparent_spends) =
            transaction_with_resolved_transparent_input(counts, Some(60_000));

        let record =
            build_test_fee_record(&transaction, Some(&transparent_spends), Some(&balances(0)));

        assert_eq!(record.paid_fee_zat, None);
        assert_eq!(
            record.prevout_resolution_status,
            PrevoutResolutionStatus::Resolved as i32
        );
    }

    fn build_test_fee_record(
        transaction: &TransactionFactsArtifact,
        transparent_spends: Option<&HashMap<TransparentOutPoint, TransparentSpendFact>>,
        intrinsic_value_balances: Option<
            &HashMap<TransactionId, TransactionIntrinsicValueBalances>,
        >,
    ) -> super::TransactionFeesRecord {
        let activations = zinder_core::NetworkUpgradeActivations::new(
            zinder_core::Network::ZcashRegtest,
            vec![zinder_core::NetworkUpgradeActivation {
                branch_id: zinder_core::ConsensusBranchId::new(0x0088_8888),
                activation_height: BlockHeight::new(100),
                name: zinder_core::ZIP317_REVISION_3_UPGRADE_NAME.to_owned(),
            }],
        )
        .unwrap_or_else(|_| {
            zinder_core::NetworkUpgradeActivations::empty(zinder_core::Network::ZcashRegtest)
        });
        build_fee_record(
            transaction,
            &activations,
            BlockHeight::new(100),
            transparent_spends,
            intrinsic_value_balances,
        )
    }
}
