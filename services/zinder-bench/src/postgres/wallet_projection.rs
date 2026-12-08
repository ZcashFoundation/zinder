//! Provisional PostgreSQL wallet projection builder: unspent outputs, spends,
//! and address activity.
//!
//! Splits block validation (`stage_block`) from in-memory mutation
//! (`commit_staged_for_bulk` / `commit_staged_persisted`) so rejected blocks or
//! aborted PostgreSQL transactions never leave partial state behind. Spent
//! outputs are evicted from the live lookup map immediately and spilled in
//! bounded sorted batches during bulk load so client RAM scales only with the
//! live unspent UTXO set plus the bounded flush batch.

use std::collections::{HashMap, HashSet};
use std::pin::pin;

use futures_util::TryStreamExt;
use tokio_postgres::{Client, types::ToSql};
use zinder_core::{
    BlockHeight, CanonicalBlockFacts, CanonicalTransactionFacts, TransactionId,
    TransparentLockHash, TransparentOutPoint,
    wire::{
        decode_internal_transaction_id, decode_transparent_lock_hash,
        encode_internal_transaction_id, encode_transparent_lock_hash,
    },
};

use crate::error::BenchError;

use super::database::{candidate_error, i32_to_u32, i64_to_u64, postgres_error};
use super::schema::WALLET_PACKED_ENTRY_BYTES;

/// A transparent output a block created, and its spend once spent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletUtxoRow {
    /// Transparent script-hash owning the output.
    pub script_hash: TransparentLockHash,
    /// Creating transaction identifier.
    pub txid: TransactionId,
    /// Creating output index within `txid`.
    pub output_index: u32,
    /// Height of the block that created this output.
    pub block_height: BlockHeight,
    /// Output amount in zatoshis.
    pub zatoshis: i64,
    /// Optional spending transaction identifier once spent.
    pub spent_by_txid: Option<TransactionId>,
    /// Optional spending block height once spent.
    pub spent_at_height: Option<BlockHeight>,
}

/// One address-history entry: a transaction that changed an address's balance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletAddressTxRow {
    /// Transparent script-hash affected by this transaction.
    pub script_hash: TransparentLockHash,
    /// Height of the containing block.
    pub block_height: BlockHeight,
    /// Canonical zero-based transaction index inside the block.
    pub tx_index: u32,
    /// Transaction identifier.
    pub txid: TransactionId,
    /// Net balance change in zatoshis contributed by this transaction to `script_hash`.
    pub net_delta_zatoshis: i64,
}

/// One transparent output spend applied incrementally during tip-follow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletOutpointSpend {
    /// Outpoint consumed by the tip transaction.
    pub outpoint: TransparentOutPoint,
    /// The unspent output the spend displaces, kept as live-tail undo.
    pub spent_output: LiveUtxoEntry,
    /// Spending transaction identifier.
    pub spent_by_txid: TransactionId,
    /// Height of the spending block.
    pub spent_at_height: BlockHeight,
}

/// Atomic SQL delta produced for a single newly mined tip block.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WalletBlockDelta {
    /// Newly created outputs inserted into `{schema}.wallet_unspent_output`.
    pub created_utxos: Vec<WalletUtxoRow>,
    /// Outputs this block spends, removed from the unspent set.
    pub spent_utxos: Vec<WalletOutpointSpend>,
    /// Address-history entries appended to `{schema}.wallet_live_address_tx`.
    pub address_tx_rows: Vec<WalletAddressTxRow>,
}

/// Validated wallet block delta ready to apply atomically after PostgreSQL commit.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StagedWalletBlock {
    /// SQL mutations derived for the block.
    pub delta: WalletBlockDelta,
}

/// Minimal unspent transparent output state kept in memory for future spend attribution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LiveUtxoEntry {
    /// Transparent script-hash owning the output.
    pub script_hash: TransparentLockHash,
    /// Height of the block that created this output.
    pub block_height: BlockHeight,
    /// Output amount in zatoshis.
    pub zatoshis: i64,
}

/// Deterministic in-memory provisional transparent wallet projection across canonical blocks.
#[derive(Clone, Debug, Default)]
pub struct ProvisionalWalletProjection {
    live_utxos: HashMap<TransparentOutPoint, LiveUtxoEntry>,
    pending_spent_utxos: Vec<WalletUtxoRow>,
    pending_address_txs: Vec<WalletAddressTxRow>,
    total_utxo_count: u64,
    address_tx_count: u64,
    peak_live_utxo_count: u64,
}

struct StageBuffers {
    created_utxos: Vec<WalletUtxoRow>,
    spent_utxos: Vec<WalletOutpointSpend>,
    address_tx_rows: Vec<WalletAddressTxRow>,
    staged_outputs: HashMap<TransparentOutPoint, LiveUtxoEntry>,
    staged_spends: HashSet<TransparentOutPoint>,
}

impl ProvisionalWalletProjection {
    /// Creates an empty projection state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Loads the projection a completed build persisted: every
    /// `wallet_unspent_output` row becomes a live output, and the totals
    /// continue from the persisted spends and address history.
    ///
    /// Rows stream into a map sized from a count taken first, so the load
    /// holds one copy of the unspent set and never rehashes it.
    pub async fn from_persisted(client: &Client, schema: &str) -> Result<Self, BenchError> {
        let totals = client
            .query_one(
                &format!(
                    "SELECT (SELECT COUNT(*) FROM {schema}.wallet_unspent_output),
                            (SELECT COALESCE(SUM(octet_length(spends) / {WALLET_PACKED_ENTRY_BYTES}), 0)::BIGINT
                             FROM {schema}.wallet_tx_spends),
                            (SELECT COALESCE(SUM(entry_count), 0)::BIGINT
                             FROM {schema}.wallet_address_tx_chunk)
                              + (SELECT COUNT(*) FROM {schema}.wallet_live_address_tx)"
                ),
                &[],
            )
            .await
            .map_err(|err| postgres_error("counting persisted wallet rows", &err))?;
        let unspent_count = i64_to_u64(totals.get(0), "wallet_unspent_output count")?;
        let spent_count = i64_to_u64(totals.get(1), "wallet_tx_spends entries")?;
        let rows = client
            .query_raw(
                &format!(
                    "SELECT address_key, creating_txid, output_index, creating_height, value_zat
                     FROM {schema}.wallet_unspent_output"
                ),
                std::iter::empty::<&(dyn ToSql + Sync)>(),
            )
            .await
            .map_err(|err| postgres_error("loading persisted unspent wallet outputs", &err))?;
        let mut rows = pin!(rows);
        let mut live_utxos = HashMap::with_capacity(usize::try_from(unspent_count).unwrap_or(0));
        while let Some(row) = rows
            .try_next()
            .await
            .map_err(|err| postgres_error("loading persisted unspent wallet outputs", &err))?
        {
            let (outpoint, entry) = decode_unspent_output_row(&row)?;
            live_utxos.insert(outpoint, entry);
        }
        let peak_live_utxo_count = u64::try_from(live_utxos.len()).unwrap_or(u64::MAX);
        Ok(Self {
            live_utxos,
            pending_spent_utxos: Vec::new(),
            pending_address_txs: Vec::new(),
            total_utxo_count: unspent_count.saturating_add(spent_count),
            address_tx_count: i64_to_u64(totals.get(2), "wallet address-history entries")?,
            peak_live_utxo_count,
        })
    }

    /// Unspent outputs created above `fork_height`, which a rollback to it removes.
    #[must_use]
    pub fn unspent_created_above(
        &self,
        fork_height: BlockHeight,
    ) -> Vec<(TransparentOutPoint, LiveUtxoEntry)> {
        let mut created: Vec<(TransparentOutPoint, LiveUtxoEntry)> = self
            .live_utxos
            .iter()
            .filter(|(_, entry)| entry.block_height > fork_height)
            .map(|(outpoint, entry)| (*outpoint, *entry))
            .collect();
        created.sort_by_key(|(outpoint, entry)| unspent_output_sort_key(outpoint, entry));
        created
    }

    /// Applies a persisted rollback to `fork_height`: drops the outputs
    /// created above it, restores the outputs its removed spends displaced,
    /// and takes the removed rows out of the totals.
    pub fn apply_rollback(&mut self, fork_height: BlockHeight, rollback: &WalletRollback) {
        self.live_utxos
            .retain(|_, entry| entry.block_height <= fork_height);
        for (outpoint, entry) in &rollback.restored_outputs {
            self.live_utxos.insert(*outpoint, *entry);
        }
        self.total_utxo_count = self
            .total_utxo_count
            .saturating_sub(rollback.removed_created_outputs);
        self.address_tx_count = self
            .address_tx_count
            .saturating_sub(rollback.removed_address_tx_rows);
    }

    /// Returns references to currently unspent outputs in
    /// `wallet_unspent_output` primary-key order: address, creating
    /// transaction, then output index.
    #[must_use]
    pub fn sorted_live_utxo_refs(&self) -> Vec<(&TransparentOutPoint, &LiveUtxoEntry)> {
        let mut refs: Vec<(&TransparentOutPoint, &LiveUtxoEntry)> =
            self.live_utxos.iter().collect();
        refs.sort_by_key(|(outpoint, entry)| unspent_output_sort_key(outpoint, entry));
        refs
    }

    /// Drains and sorts pending spent output rows in deterministic creation order.
    #[must_use]
    pub fn drain_pending_spent_utxos_sorted(&mut self) -> Vec<WalletUtxoRow> {
        let mut rows = std::mem::take(&mut self.pending_spent_utxos);
        rows.sort_by_key(|row| {
            (
                row.block_height,
                encode_internal_transaction_id(row.txid),
                row.output_index,
            )
        });
        rows
    }

    /// Drains accumulated pending address-transaction rows after batch `COPY` persistence.
    #[must_use]
    pub fn drain_address_tx_rows(&mut self) -> Vec<WalletAddressTxRow> {
        std::mem::take(&mut self.pending_address_txs)
    }

    /// Returns total historical UTXO rows created across bulk and tip phases.
    #[must_use]
    pub const fn utxo_count(&self) -> u64 {
        self.total_utxo_count
    }

    /// Returns the number of currently unspent outputs retained in memory.
    #[must_use]
    pub fn live_utxo_count(&self) -> u64 {
        u64::try_from(self.live_utxos.len()).unwrap_or(0)
    }

    /// Returns the largest live unspent output set held in memory so far.
    #[must_use]
    pub const fn peak_live_utxo_count(&self) -> u64 {
        self.peak_live_utxo_count
    }

    /// Returns the number of spent output rows queued for the next bulk `COPY` flush.
    #[must_use]
    pub fn pending_spent_utxo_count(&self) -> u64 {
        u64::try_from(self.pending_spent_utxos.len()).unwrap_or(0)
    }

    /// Returns the number of address-transaction rows queued for the next bulk `COPY` flush.
    #[must_use]
    pub fn pending_address_tx_count(&self) -> u64 {
        u64::try_from(self.pending_address_txs.len()).unwrap_or(0)
    }

    /// Returns total address-transaction rows emitted across bulk and tip phases.
    #[must_use]
    pub const fn address_tx_count(&self) -> u64 {
        self.address_tx_count
    }

    /// Purely validates `facts` and produces [`StagedWalletBlock`] without mutating `self`.
    pub fn stage_block(
        &self,
        facts: &CanonicalBlockFacts,
    ) -> Result<StagedWalletBlock, BenchError> {
        let block_height = facts.block_header.height;
        let mut buffers = StageBuffers {
            created_utxos: Vec::new(),
            spent_utxos: Vec::new(),
            address_tx_rows: Vec::new(),
            staged_outputs: HashMap::new(),
            staged_spends: HashSet::new(),
        };

        for (tx_position, tx_facts) in facts.transactions.iter().enumerate() {
            let tx_index = u32::try_from(tx_position)
                .map_err(|_| candidate_error("transaction index overflow in wallet projection"))?;
            let mut per_script_delta = HashMap::<TransparentLockHash, i128>::new();
            self.collect_tx_spends(block_height, tx_facts, &mut per_script_delta, &mut buffers)?;
            self.collect_tx_outputs(block_height, tx_facts, &mut per_script_delta, &mut buffers)?;
            append_address_tx_rows(
                block_height,
                tx_index,
                tx_facts.public_facts.transaction_id,
                per_script_delta,
                &mut buffers.address_tx_rows,
            )?;
        }

        Ok(StagedWalletBlock {
            delta: WalletBlockDelta {
                created_utxos: buffers.created_utxos,
                spent_utxos: buffers.spent_utxos,
                address_tx_rows: buffers.address_tx_rows,
            },
        })
    }

    /// Commits a staged bulk block, evicting spent outputs into `pending_spent_utxos`
    /// and queueing address activity for the next bounded `COPY` batch.
    pub fn commit_staged_for_bulk(&mut self, staged: StagedWalletBlock) {
        let delta = staged.delta;
        self.insert_created_and_bump_counts(&delta.created_utxos, delta.address_tx_rows.len());
        for spend in delta.spent_utxos {
            if let Some(live) = self.live_utxos.remove(&spend.outpoint) {
                self.pending_spent_utxos.push(WalletUtxoRow {
                    script_hash: live.script_hash,
                    txid: spend.outpoint.transaction_id,
                    output_index: spend.outpoint.output_index,
                    block_height: live.block_height,
                    zatoshis: live.zatoshis,
                    spent_by_txid: Some(spend.spent_by_txid),
                    spent_at_height: Some(spend.spent_at_height),
                });
            }
        }
        self.pending_address_txs.extend(delta.address_tx_rows);
    }

    /// Commits a staged tip block after SQL persistence, updating only the live UTXO
    /// map and cumulative counters without buffering already-persisted rows.
    pub fn commit_staged_persisted(&mut self, staged: StagedWalletBlock) {
        let delta = staged.delta;
        self.insert_created_and_bump_counts(&delta.created_utxos, delta.address_tx_rows.len());
        for spend in delta.spent_utxos {
            let _ = self.live_utxos.remove(&spend.outpoint);
        }
    }

    /// Validates `facts`, commits its delta for bulk `COPY` flushing, and returns the delta.
    pub fn apply_block_for_bulk(
        &mut self,
        facts: &CanonicalBlockFacts,
    ) -> Result<WalletBlockDelta, BenchError> {
        let staged = self.stage_block(facts)?;
        let delta = staged.delta.clone();
        self.commit_staged_for_bulk(staged);
        Ok(delta)
    }

    fn insert_created_and_bump_counts(
        &mut self,
        created_utxos: &[WalletUtxoRow],
        addr_rows_len: usize,
    ) {
        let added_utxos = u64::try_from(created_utxos.len()).unwrap_or(0);
        self.total_utxo_count = self.total_utxo_count.saturating_add(added_utxos);
        let added_addr_rows = u64::try_from(addr_rows_len).unwrap_or(0);
        self.address_tx_count = self.address_tx_count.saturating_add(added_addr_rows);
        for utxo in created_utxos {
            self.live_utxos.insert(
                TransparentOutPoint::new(utxo.txid, utxo.output_index),
                LiveUtxoEntry {
                    script_hash: utxo.script_hash,
                    block_height: utxo.block_height,
                    zatoshis: utxo.zatoshis,
                },
            );
        }
        self.peak_live_utxo_count = self.peak_live_utxo_count.max(self.live_utxo_count());
    }

    fn collect_tx_spends(
        &self,
        block_height: BlockHeight,
        tx_facts: &CanonicalTransactionFacts,
        per_script_delta: &mut HashMap<TransparentLockHash, i128>,
        buffers: &mut StageBuffers,
    ) -> Result<(), BenchError> {
        let txid = tx_facts.public_facts.transaction_id;
        // Rows key every coin by its lock hash, so a post-quantum input
        // spends like a script input.
        for spent in tx_facts
            .transparent_inputs
            .iter()
            .chain(&tx_facts.post_quantum_inputs)
        {
            let outpoint = spent.spent_outpoint;
            if buffers.staged_spends.contains(&outpoint) {
                return Err(candidate_error(format!(
                    "intra-block double-spend detected for outpoint {:?}:{}",
                    outpoint.transaction_id, outpoint.output_index
                )));
            }
            if let Some(prev) = self
                .live_utxos
                .get(&outpoint)
                .or_else(|| buffers.staged_outputs.get(&outpoint))
            {
                buffers.staged_spends.insert(outpoint);
                let delta = per_script_delta.entry(prev.script_hash).or_insert(0);
                *delta -= i128::from(prev.zatoshis);
                buffers.spent_utxos.push(WalletOutpointSpend {
                    outpoint,
                    spent_output: *prev,
                    spent_by_txid: txid,
                    spent_at_height: block_height,
                });
            }
        }
        Ok(())
    }

    fn collect_tx_outputs(
        &self,
        block_height: BlockHeight,
        tx_facts: &CanonicalTransactionFacts,
        per_script_delta: &mut HashMap<TransparentLockHash, i128>,
        buffers: &mut StageBuffers,
    ) -> Result<(), BenchError> {
        let txid = tx_facts.public_facts.transaction_id;
        for output in &tx_facts.transparent_outputs {
            let script_hash = output.lock_hash();
            let zatoshis = i64::try_from(output.value_zat)
                .map_err(|_| candidate_error("transparent output zatoshis exceed SQL BIGINT"))?;
            let outpoint = TransparentOutPoint::new(txid, output.output_index);
            if self.live_utxos.contains_key(&outpoint)
                || buffers.staged_outputs.contains_key(&outpoint)
            {
                return Err(candidate_error(format!(
                    "duplicate transparent outpoint {:?}:{}",
                    txid, output.output_index
                )));
            }
            let utxo = WalletUtxoRow {
                script_hash,
                txid,
                output_index: output.output_index,
                block_height,
                zatoshis,
                spent_by_txid: None,
                spent_at_height: None,
            };
            let delta = per_script_delta.entry(script_hash).or_insert(0);
            *delta += i128::from(zatoshis);
            buffers.staged_outputs.insert(
                outpoint,
                LiveUtxoEntry {
                    script_hash: utxo.script_hash,
                    block_height,
                    zatoshis,
                },
            );
            buffers.created_utxos.push(utxo);
        }
        Ok(())
    }
}

/// What a persisted live-tail rollback removed and restored in the wallet.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WalletRollback {
    /// Outputs that removed spends had displaced and that exist at the fork.
    pub restored_outputs: Vec<(TransparentOutPoint, LiveUtxoEntry)>,
    /// Outputs created above the fork, spent or not.
    pub removed_created_outputs: u64,
    /// Address-history entries above the fork.
    pub removed_address_tx_rows: u64,
}

/// `wallet_unspent_output` primary-key order of one unspent output.
fn unspent_output_sort_key(
    outpoint: &TransparentOutPoint,
    entry: &LiveUtxoEntry,
) -> ([u8; 32], [u8; 32], u32) {
    (
        encode_transparent_lock_hash(entry.script_hash),
        encode_internal_transaction_id(outpoint.transaction_id),
        outpoint.output_index,
    )
}

/// Decodes one `(address_key, creating_txid, output_index, creating_height,
/// value_zat)` row into its outpoint and live entry.
pub(super) fn decode_unspent_output_row(
    row: &tokio_postgres::Row,
) -> Result<(TransparentOutPoint, LiveUtxoEntry), BenchError> {
    let script_hash = decode_transparent_lock_hash(row.get(0))
        .map_err(|err| candidate_error(format!("invalid wallet address_key: {err}")))?;
    let txid = decode_internal_transaction_id(row.get(1))
        .map_err(|err| candidate_error(format!("invalid wallet creating_txid: {err}")))?;
    let outpoint = TransparentOutPoint::new(txid, i32_to_u32(row.get(2), "wallet output_index")?);
    Ok((
        outpoint,
        LiveUtxoEntry {
            script_hash,
            block_height: BlockHeight::new(i32_to_u32(row.get(3), "wallet creating_height")?),
            zatoshis: row.get(4),
        },
    ))
}

fn append_address_tx_rows(
    block_height: BlockHeight,
    tx_index: u32,
    txid: TransactionId,
    per_script_delta: HashMap<TransparentLockHash, i128>,
    address_tx_rows: &mut Vec<WalletAddressTxRow>,
) -> Result<(), BenchError> {
    let mut entries: Vec<(TransparentLockHash, i128)> = per_script_delta.into_iter().collect();
    entries.sort_by_key(|(script_hash, _)| encode_transparent_lock_hash(*script_hash));
    for (script_hash, net_delta) in entries {
        let net_delta_zatoshis = i64::try_from(net_delta)
            .map_err(|_| candidate_error("address net delta overflows SQL BIGINT"))?;
        address_tx_rows.push(WalletAddressTxRow {
            script_hash,
            block_height,
            tx_index,
            txid,
            net_delta_zatoshis,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, SerializedBytesDigest, TransactionComponentCounts,
        TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
        TransparentInputFact, TransparentOutputFact,
    };

    fn make_tx(
        txid_byte: u8,
        inputs: Vec<TransparentOutPoint>,
        outputs: Vec<(u32, u64, u8)>,
    ) -> Result<CanonicalTransactionFacts, BenchError> {
        let txid = TransactionId::from_bytes([txid_byte; 32]);
        let mut transparent_inputs = Vec::with_capacity(inputs.len());
        for (idx, outpoint) in inputs.into_iter().enumerate() {
            let input_index =
                u32::try_from(idx).map_err(|_| candidate_error("test input index exceeds u32"))?;
            transparent_inputs.push(TransparentInputFact::new(input_index, outpoint));
        }
        let transparent_outputs = outputs
            .into_iter()
            .map(|(idx, zats, script_byte)| {
                TransparentOutputFact::new(
                    idx,
                    zats,
                    vec![0x76, script_byte],
                    TransparentLockHash::from_bytes([script_byte; 32]),
                )
            })
            .collect();
        Ok(CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: txid,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::V4,
                consensus_branch_id: None,
                lock_time: zinder_core::LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 100,
                counts: TransactionComponentCounts {
                    transparent_input_count: 0,
                    transparent_output_count: 0,
                    sapling_spend_count: 0,
                    sapling_output_count: 0,
                    orchard_action_count: 0,
                    ironwood_action_count: 0,
                    sprout_joinsplit_count: 0,
                    transparent_input_size_bytes: 0,
                    transparent_output_size_bytes: 0,
                },
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: zinder_core::PrivacyShape::TransparentOnly,
                is_coinbase: false,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[txid_byte]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances {
                sprout_zat: 0,
                sapling_zat: 0,
                orchard_zat: 0,
                ironwood_zat: 0,
            },
            transparent_inputs,
            transparent_outputs,
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        })
    }

    fn make_block(height: u32, txs: Vec<CanonicalTransactionFacts>) -> CanonicalBlockFacts {
        let seed = u8::try_from(height % 250).unwrap_or(1);
        CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                BlockHeight::new(height),
                BlockHash::from_bytes([seed; 32]),
                BlockHash::from_bytes([0_u8; 32]),
                [seed; 32],
                [0_u8; 32],
                1_700_000_000 + i64::from(height),
                0x2007_ffff,
                [0_u8; 32],
                4,
                200,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[seed]),
            transactions: txs,
        }
    }

    #[test]
    fn stage_and_apply_reject_intra_and_inter_block_double_spends_cleanly() -> Result<(), BenchError>
    {
        let mut projection = ProvisionalWalletProjection::new();
        let tx1 = make_tx(1, vec![], vec![(0, 50_000, 0x11)])?;
        let block1 = make_block(1, vec![tx1]);
        let delta1 = projection.apply_block_for_bulk(&block1)?;
        assert_eq!(delta1.created_utxos.len(), 1);
        assert_eq!(delta1.address_tx_rows[0].net_delta_zatoshis, 50_000);

        let outpoint = TransparentOutPoint::new(TransactionId::from_bytes([1_u8; 32]), 0);
        let spend_a = make_tx(2, vec![outpoint], vec![(0, 40_000, 0x22)])?;
        let spend_b = make_tx(3, vec![outpoint], vec![(0, 40_000, 0x33)])?;
        assert!(
            projection
                .stage_block(&make_block(2, vec![spend_a, spend_b]))
                .is_err()
        );

        let dup_out = make_tx(1, vec![], vec![(0, 10_000, 0x44)])?;
        let valid_spend = make_tx(2, vec![outpoint], vec![(0, 40_000, 0x22)])?;
        assert!(
            projection
                .apply_block_for_bulk(&make_block(2, vec![valid_spend, dup_out]))
                .is_err()
        );

        // Neither rejected attempt mutated projection state.
        assert_eq!(projection.utxo_count(), 1);
        assert_eq!(projection.live_utxo_count(), 1);
        assert_eq!(projection.pending_spent_utxo_count(), 0);
        assert_eq!(projection.pending_address_tx_count(), 1);
        assert_eq!(projection.sorted_live_utxo_refs().len(), 1);
        Ok(())
    }

    #[test]
    fn spent_outputs_evict_from_live_map_while_preserving_complete_sorted_history()
    -> Result<(), BenchError> {
        let mut projection = ProvisionalWalletProjection::new();
        let tx1 = make_tx(1, vec![], vec![(0, 50_000, 0x11), (1, 30_000, 0x12)])?;
        let _ = projection.apply_block_for_bulk(&make_block(1, vec![tx1]))?;
        assert_eq!(projection.live_utxo_count(), 2);
        assert_eq!(projection.utxo_count(), 2);
        assert_eq!(projection.pending_spent_utxo_count(), 0);

        // Block 2 spends tx1:0, creates tx2:0, then spends tx2:0 intra-block in tx3.
        let out_a = TransparentOutPoint::new(TransactionId::from_bytes([1_u8; 32]), 0);
        let out_b = TransparentOutPoint::new(TransactionId::from_bytes([1_u8; 32]), 1);
        let out_c = TransparentOutPoint::new(TransactionId::from_bytes([2_u8; 32]), 0);
        let tx2 = make_tx(2, vec![out_a], vec![(0, 40_000, 0x21)])?;
        let tx3 = make_tx(3, vec![out_c], vec![(0, 35_000, 0x31)])?;
        let _ = projection.apply_block_for_bulk(&make_block(2, vec![tx2, tx3]))?;

        assert_eq!(projection.utxo_count(), 4);
        assert_eq!(projection.live_utxo_count(), 2);
        assert_eq!(projection.pending_spent_utxo_count(), 2);

        let spent_batch = projection.drain_pending_spent_utxos_sorted();
        assert_eq!(projection.pending_spent_utxo_count(), 0);
        assert_eq!(spent_batch.len(), 2);
        assert_eq!(spent_batch[0].txid, TransactionId::from_bytes([1_u8; 32]));
        assert_eq!(
            spent_batch[0].spent_by_txid,
            Some(TransactionId::from_bytes([2_u8; 32]))
        );
        assert_eq!(spent_batch[0].spent_at_height, Some(BlockHeight::new(2)));
        assert_eq!(spent_batch[1].txid, TransactionId::from_bytes([2_u8; 32]));
        assert_eq!(
            spent_batch[1].spent_by_txid,
            Some(TransactionId::from_bytes([3_u8; 32]))
        );
        assert_eq!(spent_batch[1].spent_at_height, Some(BlockHeight::new(2)));

        let live_refs = projection.sorted_live_utxo_refs();
        assert_eq!(live_refs.len(), 2);
        assert_eq!(live_refs[0].0, &out_b);
        assert_eq!(live_refs[1].1.block_height, BlockHeight::new(2));
        assert!(
            encode_transparent_lock_hash(live_refs[0].1.script_hash)
                < encode_transparent_lock_hash(live_refs[1].1.script_hash)
        );

        // Tip persistence evicts spent outputs without re-queuing bulk buffers.
        let _ = projection.drain_address_tx_rows();
        let tx4 = make_tx(4, vec![out_b], vec![(0, 25_000, 0x41)])?;
        let staged_tip = projection.stage_block(&make_block(3, vec![tx4]))?;
        projection.commit_staged_persisted(staged_tip);
        assert_eq!(projection.utxo_count(), 5);
        assert_eq!(projection.live_utxo_count(), 2);
        assert_eq!(projection.pending_spent_utxo_count(), 0);
        assert_eq!(projection.pending_address_tx_count(), 0);
        Ok(())
    }
}
