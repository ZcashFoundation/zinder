//! Domain-typed storage seam and coalesced batch contract for wallet transitions.

use std::collections::BTreeMap;

use zinder_core::{BlockHeight, TransactionId, TransparentLockHash};

use crate::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransaction, WalletAddressTransactionKey, WalletAddressUnspentOutputKey,
    WalletBlockHash, WalletOutpointKey, WalletProjectionContractError, WalletProjectionRowFamily,
    WalletReorgUndo, WalletStoreControlRecord,
};

/// Ordered map of coalesced row changes keyed by `(family, key_bytes)`.
///
/// A value of `Some(encoded)` inserts or replaces the row, while `None` deletes
/// it.
pub type WalletPlannedRows = BTreeMap<(WalletProjectionRowFamily, Vec<u8>), Option<Vec<u8>>>;

/// Domain-typed row mutations and updated control record for one atomic wallet
/// projection transition.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WalletTransitionBatch {
    /// Upserts (`Some`) and deletions (`None`) in `transparent_unspent_output`.
    pub unspent_outputs: BTreeMap<WalletOutpointKey, Option<StoredWalletUnspentOutput>>,
    /// Insertions (`true`) and deletions (`false`) in `transparent_unspent_output_by_address`.
    pub unspent_outputs_by_address: BTreeMap<WalletAddressUnspentOutputKey, bool>,
    /// Upserts (`Some`) and deletions (`None`) in `transparent_spent_output`.
    pub spent_outputs: BTreeMap<WalletOutpointKey, Option<StoredWalletSpentOutput>>,
    /// Upserts (`Some`) and deletions (`None`) in `transparent_address_transaction`.
    pub address_transactions: BTreeMap<WalletAddressTransactionKey, Option<TransactionId>>,
    /// Upserts (`Some`) and deletions (`None`) in `transparent_address_balance`.
    pub address_balances: BTreeMap<TransparentLockHash, Option<WalletAddressBalance>>,
    /// Upserts (`Some`) and deletions (`None`) in `reorg_undo`.
    pub reorg_undo: BTreeMap<BlockHeight, Option<WalletReorgUndo>>,
    /// Upserts (`Some`) and deletions (`None`) in `block_hash_by_height`.
    pub block_hashes: BTreeMap<BlockHeight, Option<WalletBlockHash>>,
}

impl WalletTransitionBatch {
    /// Returns `true` when the batch carries no row mutations across any of the
    /// seven logical families.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.unspent_outputs.is_empty()
            && self.unspent_outputs_by_address.is_empty()
            && self.spent_outputs.is_empty()
            && self.address_transactions.is_empty()
            && self.address_balances.is_empty()
            && self.reorg_undo.is_empty()
            && self.block_hashes.is_empty()
    }

    /// Returns the total number of distinct row operations in this batch.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.unspent_outputs.len()
            + self.unspent_outputs_by_address.len()
            + self.spent_outputs.len()
            + self.address_transactions.len()
            + self.address_balances.len()
            + self.reorg_undo.len()
            + self.block_hashes.len()
    }

    /// Encodes every row mutation in this batch into canonical `(family, key)`
    /// order.
    pub fn encode_rows(&self) -> Result<WalletPlannedRows, WalletProjectionContractError> {
        let mut rows = WalletPlannedRows::new();
        for (key, maybe_output) in &self.unspent_outputs {
            let encoded = maybe_output
                .as_ref()
                .map(StoredWalletUnspentOutput::encode_value)
                .transpose()?;
            rows.insert(
                (
                    WalletProjectionRowFamily::TransparentUnspentOutput,
                    key.as_bytes().to_vec(),
                ),
                encoded,
            );
        }
        for (key, &present) in &self.unspent_outputs_by_address {
            rows.insert(
                (
                    WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
                    key.as_bytes().to_vec(),
                ),
                present.then(Vec::new),
            );
        }
        for (key, maybe_spent) in &self.spent_outputs {
            let encoded = maybe_spent
                .as_ref()
                .map(StoredWalletSpentOutput::encode_value);
            rows.insert(
                (
                    WalletProjectionRowFamily::TransparentSpentOutput,
                    key.as_bytes().to_vec(),
                ),
                encoded,
            );
        }
        for (key, maybe_txid) in &self.address_transactions {
            rows.insert(
                (
                    WalletProjectionRowFamily::TransparentAddressTransaction,
                    key.as_bytes().to_vec(),
                ),
                maybe_txid.map(|txid| txid.as_bytes().to_vec()),
            );
        }
        for (lock_hash, maybe_balance) in &self.address_balances {
            rows.insert(
                (
                    WalletProjectionRowFamily::TransparentAddressBalance,
                    lock_hash.as_bytes().to_vec(),
                ),
                maybe_balance.map(|balance| balance.encode_value().to_vec()),
            );
        }
        for (height, maybe_undo) in &self.reorg_undo {
            let encoded = maybe_undo
                .as_ref()
                .map(WalletReorgUndo::encode_value)
                .transpose()?;
            rows.insert(
                (
                    WalletProjectionRowFamily::ReorgUndo,
                    height.value().to_be_bytes().to_vec(),
                ),
                encoded,
            );
        }
        for (height, maybe_block_hash) in &self.block_hashes {
            rows.insert(
                (
                    WalletProjectionRowFamily::BlockHashByHeight,
                    height.value().to_be_bytes().to_vec(),
                ),
                maybe_block_hash
                    .as_ref()
                    .map(|entry| entry.encode_value().to_vec()),
            );
        }
        Ok(rows)
    }

    /// Decodes a canonical [`WalletPlannedRows`] map into typed domain mutations.
    pub fn from_encoded_rows(
        encoded_rows: &WalletPlannedRows,
    ) -> Result<Self, WalletProjectionContractError> {
        let mut batch = Self::default();
        for ((family, key), maybe_encoded) in encoded_rows {
            decode_planned_row_into_batch(*family, key, maybe_encoded.as_deref(), &mut batch)?;
        }
        Ok(batch)
    }
}

fn decode_planned_row_into_batch(
    family: WalletProjectionRowFamily,
    key: &[u8],
    maybe_encoded: Option<&[u8]>,
    batch: &mut WalletTransitionBatch,
) -> Result<(), WalletProjectionContractError> {
    match family {
        WalletProjectionRowFamily::TransparentUnspentOutput => {
            let outpoint_key = WalletOutpointKey::decode(key)?;
            let decoded = maybe_encoded
                .map(|encoded| StoredWalletUnspentOutput::decode_value(outpoint_key, encoded))
                .transpose()?;
            batch.unspent_outputs.insert(outpoint_key, decoded);
        }
        WalletProjectionRowFamily::TransparentUnspentOutputByAddress => {
            let address_key = WalletAddressUnspentOutputKey::decode(key)?;
            if let Some(encoded) = maybe_encoded
                && !encoded.is_empty()
            {
                return Err(WalletProjectionContractError::DurableTrailingBytes {
                    field: "transparent_unspent_output_by_address value",
                });
            }
            batch
                .unspent_outputs_by_address
                .insert(address_key, maybe_encoded.is_some());
        }
        WalletProjectionRowFamily::TransparentSpentOutput => {
            let outpoint_key = WalletOutpointKey::decode(key)?;
            let decoded = maybe_encoded
                .map(StoredWalletSpentOutput::decode_value)
                .transpose()?;
            batch.spent_outputs.insert(outpoint_key, decoded);
        }
        WalletProjectionRowFamily::TransparentAddressTransaction => {
            let tx_key = WalletAddressTransactionKey::decode(key)?;
            let decoded = maybe_encoded
                .map(|encoded| WalletAddressTransaction::decode_stored_value(tx_key, encoded))
                .transpose()?;
            batch.address_transactions.insert(tx_key, decoded);
        }
        WalletProjectionRowFamily::TransparentAddressBalance => {
            let lock_hash_bytes: [u8; 32] = key.try_into().map_err(|_| {
                WalletProjectionContractError::DurableFieldLengthMismatch {
                    field: "transparent_address_balance key",
                    expected: 32,
                    actual: key.len(),
                }
            })?;
            let lock_hash = TransparentLockHash::from_bytes(lock_hash_bytes);
            let decoded = maybe_encoded
                .map(|encoded| WalletAddressBalance::decode(key, encoded))
                .transpose()?;
            batch.address_balances.insert(lock_hash, decoded);
        }
        WalletProjectionRowFamily::ReorgUndo => {
            let height = decode_height_key(key, "reorg_undo key")?;
            let decoded = maybe_encoded
                .map(|encoded| WalletReorgUndo::decode(key, encoded))
                .transpose()?;
            batch.reorg_undo.insert(height, decoded);
        }
        WalletProjectionRowFamily::BlockHashByHeight => {
            let height = decode_height_key(key, "block_hash_by_height key")?;
            let decoded = maybe_encoded
                .map(|encoded| WalletBlockHash::decode(key, encoded))
                .transpose()?;
            batch.block_hashes.insert(height, decoded);
        }
    }
    Ok(())
}

fn decode_height_key(
    key: &[u8],
    field: &'static str,
) -> Result<BlockHeight, WalletProjectionContractError> {
    let height_bytes: [u8; 4] =
        key.try_into().map_err(
            |_| WalletProjectionContractError::DurableFieldLengthMismatch {
                field,
                expected: 4,
                actual: key.len(),
            },
        )?;
    Ok(BlockHeight::new(u32::from_be_bytes(height_bytes)))
}

/// Complete atomic mutation published by a wallet transition: the coalesced row
/// changes paired with the updated singleton control record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletTransitionPublication {
    /// Domain-typed row mutations across the seven logical families.
    pub rows: WalletTransitionBatch,
    /// Updated singleton control record committed atomically with `rows`.
    pub control: WalletStoreControlRecord,
}

/// Domain-typed read interface required to plan a wallet projection transition.
pub trait WalletTransitionRead {
    /// Storage backend error type.
    type Error;

    /// Reads one currently unspent output by outpoint key.
    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error>;

    /// Reports whether the address secondary-index row exists for `key`.
    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error>;

    /// Reads one spent output by outpoint key.
    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error>;

    /// Reads one address-transaction entry by key.
    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error>;

    /// Reads one non-zero address balance by transparent lock hash.
    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error>;

    /// Reads one retained `reorg_undo` row by block height for a plan that may
    /// remove it.
    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error>;

    /// Inspects one retained `reorg_undo` row in place for suffix verification.
    ///
    /// Backends that support zero-copy pinned reads may decode in place without
    /// copying the serialized value; the default implementation delegates to
    /// [`Self::read_reorg_undo`].
    fn inspect_reorg_undo(
        &self,
        height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, Self::Error> {
        self.read_reorg_undo(height)
    }

    /// Returns the total accounted logical bytes across all retained `reorg_undo`
    /// rows.
    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error>;

    /// Reads one canonical block hash by height.
    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error>;

    /// Reads the singleton wallet control record.
    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error>;
}

/// Domain-typed storage seam for planning and committing atomic wallet
/// projection transitions.
pub trait WalletTransitionStore: WalletTransitionRead {
    /// Applies one coalesced transition batch and updated control record
    /// atomically.
    fn apply_transition_batch(
        &mut self,
        publication: WalletTransitionPublication,
    ) -> Result<(), Self::Error>;
}
