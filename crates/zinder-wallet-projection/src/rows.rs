//! Exact version-2 wallet projection query rows and durable byte layouts.

use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::wire::UtxoSetCommitmentElement;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, Network, TransactionId, TransparentInputKind,
    TransparentInputKindMismatch, TransparentLock, TransparentLockHash, TransparentOutPoint,
};

use crate::WalletProjectionContractError;
use crate::contract_error::encoded_len;

const OUTPOINT_KEY_LEN: usize = 36;
const ADDRESS_UNSPENT_OUTPUT_KEY_LEN: usize = 72;
const ADDRESS_TRANSACTION_KEY_LEN: usize = 40;
const BLOCK_HASH_KEY_LEN: usize = 4;
const BLOCK_HASH_VALUE_LEN: usize = 32;
const ADDRESS_TRANSACTION_VALUE_LEN: usize = 32;
const SCRIPT_KIND_RAW: u8 = 0;
const SCRIPT_KIND_P2PKH: u8 = 1;
const SCRIPT_KIND_P2SH: u8 = 2;
const LOCK_KIND_POST_QUANTUM: u8 = 3;
const P2PKH_SCRIPT_LEN: usize = 25;
const P2SH_SCRIPT_LEN: usize = 23;
const SCRIPT_HASH160_LEN: usize = 20;
/// Byte after a spend position that marks a post-quantum spending input.
const POST_QUANTUM_INPUT_MARKER: u8 = 0x01;
const SOURCE_SEQUENCE_DIGEST_ENCODED_LEN: usize = 2 + 8 + 32;
const REORG_UNDO_FIXED_VALUE_LEN: usize = 32 + 32 + (SOURCE_SEQUENCE_DIGEST_ENCODED_LEN * 2) + 12;

/// Position of one transaction in the canonical chain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletTransactionPosition {
    /// Transaction identifier.
    pub transaction_id: TransactionId,
    /// Block-local transaction index.
    pub tx_index_in_block: u32,
    /// Canonical block containing the transaction.
    pub block: BlockId,
}

impl WalletTransactionPosition {
    /// Creates a canonical transaction position.
    #[must_use]
    pub const fn new(
        transaction_id: TransactionId,
        tx_index_in_block: u32,
        block: BlockId,
    ) -> Self {
        Self {
            transaction_id,
            tx_index_in_block,
            block,
        }
    }
}

/// Height-only position persisted inside compact version-2 output rows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletStoredTransactionPosition {
    /// Transaction identifier.
    pub transaction_id: TransactionId,
    /// Block-local transaction index.
    pub tx_index_in_block: u32,
    /// Height of the canonical block containing the transaction.
    pub block_height: BlockHeight,
}

impl WalletStoredTransactionPosition {
    /// Creates a compact stored transaction position.
    #[must_use]
    pub const fn new(
        transaction_id: TransactionId,
        tx_index_in_block: u32,
        block_height: BlockHeight,
    ) -> Self {
        Self {
            transaction_id,
            tx_index_in_block,
            block_height,
        }
    }

    /// Strips the redundant block hash from a full transaction position.
    #[must_use]
    pub const fn from_position(position: WalletTransactionPosition) -> Self {
        Self {
            transaction_id: position.transaction_id,
            tx_index_in_block: position.tx_index_in_block,
            block_height: position.block.height,
        }
    }

    /// Reconstructs the full canonical transaction position using `block_hash`.
    #[must_use]
    pub const fn with_block_hash(self, block_hash: BlockHash) -> WalletTransactionPosition {
        WalletTransactionPosition::new(
            self.transaction_id,
            self.tx_index_in_block,
            BlockId::new(self.block_height, block_hash),
        )
    }
}

/// Canonical block hash indexed by block height in `block_hash_by_height`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletBlockHash {
    /// Canonical block identifier.
    pub block: BlockId,
}

impl WalletBlockHash {
    /// Creates one height-to-block-hash row.
    #[must_use]
    pub const fn new(block: BlockId) -> Self {
        Self { block }
    }

    /// Encodes the big-endian `u32` height key.
    #[must_use]
    pub const fn encode_key(&self) -> [u8; BLOCK_HASH_KEY_LEN] {
        self.block.height.value().to_be_bytes()
    }

    /// Encodes the exact 32-byte block hash value.
    #[must_use]
    pub const fn encode_value(&self) -> [u8; BLOCK_HASH_VALUE_LEN] {
        self.block.hash.as_bytes()
    }

    /// Decodes one `block_hash_by_height` row.
    pub fn decode(key: &[u8], encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        let height = BlockHeight::new(u32::from_be_bytes(fixed_array::<BLOCK_HASH_KEY_LEN>(
            key,
            "block_hash_by_height key",
        )?));
        let block_hash = BlockHash::from_bytes(fixed_array::<BLOCK_HASH_VALUE_LEN>(
            encoded,
            "block_hash_by_height value",
        )?);
        Ok(Self::new(BlockId::new(height, block_hash)))
    }
}

/// Full transparent output retained while it remains unspent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletUnspentOutput {
    /// Output identity.
    pub outpoint: TransparentOutPoint,
    /// What spending the output must satisfy: a script or a post-quantum lock.
    pub lock: TransparentLock,
    /// Output value in zatoshi.
    pub value_zat: u64,
    /// Transaction and block that created the output.
    pub created_at: WalletTransactionPosition,
}

impl WalletUnspentOutput {
    /// Creates an unspent wallet output.
    pub fn new(
        outpoint: TransparentOutPoint,
        lock: TransparentLock,
        value_zat: u64,
        created_at: WalletTransactionPosition,
    ) -> Result<Self, WalletProjectionContractError> {
        if outpoint.transaction_id != created_at.transaction_id {
            return Err(WalletProjectionContractError::OutputCreatorMismatch);
        }
        Ok(Self {
            outpoint,
            lock,
            value_zat,
            created_at,
        })
    }

    /// Lock hash of the output, the key of its address rows.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        self.lock.lock_hash()
    }

    /// Encodes the exact `transparent_unspent_output` value.
    pub fn encode_value(&self) -> Result<Vec<u8>, WalletProjectionContractError> {
        encode_unspent_parts(&UnspentOutputParts {
            lock: &self.lock,
            value_zat: self.value_zat,
            block_height: self.created_at.block.height,
            tx_index_in_block: self.created_at.tx_index_in_block,
        })
    }

    /// Decodes one version-2 `transparent_unspent_output` row and hydrates its
    /// creation block hash.
    pub fn decode_value_with_block_hash(
        key: WalletOutpointKey,
        encoded: &[u8],
        block_hash: BlockHash,
    ) -> Result<Self, WalletProjectionContractError> {
        Ok(StoredWalletUnspentOutput::decode_value(key, encoded)?.into_unspent(block_hash))
    }
}

/// Compact stored form of an unspent transparent output without its creation
/// block hash.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredWalletUnspentOutput {
    /// Output identity.
    pub outpoint: TransparentOutPoint,
    /// What spending the output must satisfy: a script or a post-quantum lock.
    pub lock: TransparentLock,
    /// Output value in zatoshi.
    pub value_zat: u64,
    /// Transaction and creation height for the output.
    pub created_at: WalletStoredTransactionPosition,
}

impl StoredWalletUnspentOutput {
    /// Creates a compact stored unspent output.
    pub fn new(
        outpoint: TransparentOutPoint,
        lock: TransparentLock,
        value_zat: u64,
        created_at: WalletStoredTransactionPosition,
    ) -> Result<Self, WalletProjectionContractError> {
        if outpoint.transaction_id != created_at.transaction_id {
            return Err(WalletProjectionContractError::OutputCreatorMismatch);
        }
        Ok(Self {
            outpoint,
            lock,
            value_zat,
            created_at,
        })
    }

    /// Converts a full unspent output into its compact stored representation.
    #[must_use]
    pub fn from_unspent(output: &WalletUnspentOutput) -> Self {
        Self {
            outpoint: output.outpoint,
            lock: output.lock.clone(),
            value_zat: output.value_zat,
            created_at: WalletStoredTransactionPosition::from_position(output.created_at),
        }
    }

    /// Hydrates a compact stored output with its canonical creation block hash.
    #[must_use]
    pub fn into_unspent(self, created_block_hash: BlockHash) -> WalletUnspentOutput {
        WalletUnspentOutput {
            outpoint: self.outpoint,
            lock: self.lock,
            value_zat: self.value_zat,
            created_at: self.created_at.with_block_hash(created_block_hash),
        }
    }

    /// Lock hash of the output, the key of its address rows.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        self.lock.lock_hash()
    }

    /// Returns the secondary address-index key corresponding to this output.
    #[must_use]
    pub fn address_unspent_output_key(&self) -> WalletAddressUnspentOutputKey {
        WalletAddressUnspentOutputKey::from_parts(
            self.lock_hash(),
            self.created_at.block_height,
            self.outpoint,
        )
    }

    /// Refuses a spend by an input of `input_kind` unless that kind of input
    /// can spend this output's lock.
    pub fn check_spending_input_kind(
        &self,
        input_kind: TransparentInputKind,
    ) -> Result<(), WalletProjectionContractError> {
        input_kind
            .check_spend(self.lock.spending_input_kind())
            .map_err(|error| match error {
                TransparentInputKindMismatch::PostQuantumInputSpendsScriptOutput => {
                    WalletProjectionContractError::PostQuantumInputSpendsScriptOutput
                }
                TransparentInputKindMismatch::ScriptInputSpendsPostQuantumOutput => {
                    WalletProjectionContractError::ScriptInputSpendsPostQuantumOutput
                }
            })
    }

    /// Encodes the exact `transparent_unspent_output` value.
    pub fn encode_value(&self) -> Result<Vec<u8>, WalletProjectionContractError> {
        encode_unspent_parts(&UnspentOutputParts {
            lock: &self.lock,
            value_zat: self.value_zat,
            block_height: self.created_at.block_height,
            tx_index_in_block: self.created_at.tx_index_in_block,
        })
    }

    /// Decodes one exact `transparent_unspent_output` row.
    pub fn decode_value(
        key: WalletOutpointKey,
        encoded: &[u8],
    ) -> Result<Self, WalletProjectionContractError> {
        let mut offset = 0;
        let decoded = decode_stored_unspent_prefix(
            key,
            encoded,
            &mut offset,
            "transparent_unspent_output value",
        )?;
        if offset != encoded.len() {
            return Err(WalletProjectionContractError::DurableTrailingBytes {
                field: "transparent_unspent_output value",
            });
        }
        Ok(decoded)
    }

    /// Returns the UTXO commitment element for this stored output.
    #[must_use]
    pub fn commitment_element(&self, network: Network) -> UtxoSetCommitmentElement<'_> {
        UtxoSetCommitmentElement {
            network_id: network.id(),
            outpoint: self.outpoint,
            value_zat: self.value_zat,
            lock: (&self.lock).into(),
            block_height: self.created_at.block_height,
        }
    }
}

/// Canonical position of the input that spent a transparent outpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletSpentOutput {
    /// Transaction and block that spent the output.
    pub spent_at: WalletTransactionPosition,
    /// Input list of the spending input.
    pub input_kind: TransparentInputKind,
    /// Index of the spending input within its list.
    pub input_index: u32,
}

impl WalletSpentOutput {
    /// Creates a spend position from its canonical transaction and input.
    #[must_use]
    pub const fn new(
        spent_at: WalletTransactionPosition,
        input_kind: TransparentInputKind,
        input_index: u32,
    ) -> Self {
        Self {
            spent_at,
            input_kind,
            input_index,
        }
    }

    /// Encodes the spend position without its block hash.
    #[must_use]
    pub fn encode_value(&self) -> Vec<u8> {
        StoredWalletSpentOutput::from_spent(self).encode_value()
    }
}

/// Durable spend position keyed by the original transparent outpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredWalletSpentOutput {
    /// Transaction and height that spent the output.
    pub spent_at: WalletStoredTransactionPosition,
    /// Input list of the spending input.
    pub input_kind: TransparentInputKind,
    /// Index of the spending input within its list.
    pub input_index: u32,
}

impl StoredWalletSpentOutput {
    /// Creates a compact stored spend position.
    #[must_use]
    pub const fn new(
        spent_at: WalletStoredTransactionPosition,
        input_kind: TransparentInputKind,
        input_index: u32,
    ) -> Self {
        Self {
            spent_at,
            input_kind,
            input_index,
        }
    }

    /// Drops the block hash from a canonical spend position.
    #[must_use]
    pub const fn from_spent(spent: &WalletSpentOutput) -> Self {
        Self::new(
            WalletStoredTransactionPosition::from_position(spent.spent_at),
            spent.input_kind,
            spent.input_index,
        )
    }

    /// Hydrates a stored spend position with the canonical spend block hash.
    #[must_use]
    pub const fn into_spent(self, spent_block_hash: BlockHash) -> WalletSpentOutput {
        WalletSpentOutput::new(
            self.spent_at.with_block_hash(spent_block_hash),
            self.input_kind,
            self.input_index,
        )
    }

    /// Encodes the spending transaction id, height, transaction index, and
    /// input index, then a marker byte for a post-quantum input.
    #[must_use]
    pub fn encode_value(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(41);
        bytes.extend_from_slice(&self.spent_at.transaction_id.as_bytes());
        encode_varint_u32(self.spent_at.block_height.value(), &mut bytes);
        encode_varint_u32(self.spent_at.tx_index_in_block, &mut bytes);
        encode_varint_u32(self.input_index, &mut bytes);
        if self.input_kind == TransparentInputKind::PostQuantum {
            bytes.push(POST_QUANTUM_INPUT_MARKER);
        }
        bytes
    }

    /// Decodes one exact `transparent_spent_output` value.
    pub fn decode_value(encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        let field = "transparent_spent_output value";
        let spent_txid_bytes = array_at::<32>(encoded, 0, "transparent_spent_output txid")?;
        let mut offset = 32;
        let spent_height = BlockHeight::new(decode_varint_u32(
            encoded,
            &mut offset,
            "transparent_spent_output height",
        )?);
        let spent_tx_index = decode_varint_u32(
            encoded,
            &mut offset,
            "transparent_spent_output transaction index",
        )?;
        let input_index =
            decode_varint_u32(encoded, &mut offset, "transparent_spent_output input index")?;
        let input_kind = match encoded.get(offset..) {
            Some([]) => TransparentInputKind::Script,
            Some([POST_QUANTUM_INPUT_MARKER]) => TransparentInputKind::PostQuantum,
            Some(_) | None => {
                return Err(WalletProjectionContractError::DurableTrailingBytes { field });
            }
        };
        Ok(Self::new(
            WalletStoredTransactionPosition::new(
                TransactionId::from_bytes(spent_txid_bytes),
                spent_tx_index,
                spent_height,
            ),
            input_kind,
            input_index,
        ))
    }
}

/// Lexicographically ordered version-1 `unspent_output` and `spent_output` key.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WalletOutpointKey([u8; OUTPOINT_KEY_LEN]);

impl WalletOutpointKey {
    /// Encodes an outpoint as `txid || output_index_be`.
    #[must_use]
    pub const fn new(outpoint: TransparentOutPoint) -> Self {
        let mut bytes = [0u8; OUTPOINT_KEY_LEN];
        let transaction_id = outpoint.transaction_id.as_bytes();
        let output_index = outpoint.output_index.to_be_bytes();
        let mut index = 0;
        while index < transaction_id.len() {
            bytes[index] = transaction_id[index];
            index += 1;
        }
        bytes[32] = output_index[0];
        bytes[33] = output_index[1];
        bytes[34] = output_index[2];
        bytes[35] = output_index[3];
        Self(bytes)
    }

    /// Returns the exact durable key bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; OUTPOINT_KEY_LEN] {
        &self.0
    }

    /// Decodes an exact version-1 outpoint key.
    pub fn decode(encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        Ok(Self(fixed_array::<OUTPOINT_KEY_LEN>(
            encoded,
            "wallet outpoint key",
        )?))
    }

    /// Returns the transparent outpoint represented by this key.
    #[must_use]
    pub fn outpoint(self) -> TransparentOutPoint {
        let mut transaction_id = [0; 32];
        transaction_id.copy_from_slice(&self.0[..32]);
        let mut output_index = [0; 4];
        output_index.copy_from_slice(&self.0[32..]);
        TransparentOutPoint::new(
            TransactionId::from_bytes(transaction_id),
            u32::from_be_bytes(output_index),
        )
    }
}

/// Ordered version-1 secondary key for unspent outputs belonging to an address.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WalletAddressUnspentOutputKey([u8; ADDRESS_UNSPENT_OUTPUT_KEY_LEN]);

impl WalletAddressUnspentOutputKey {
    /// Returns the first key at or after `height` for an address.
    ///
    /// The all-zero outpoint suffix makes this an inclusive lower bound for
    /// the address's creation-height ordering; it is not required to name an
    /// existing output.
    #[must_use]
    pub fn first_at_or_after(lock_hash: TransparentLockHash, height: BlockHeight) -> Self {
        let mut bytes = [0u8; ADDRESS_UNSPENT_OUTPUT_KEY_LEN];
        bytes[..32].copy_from_slice(&lock_hash.as_bytes());
        bytes[32..36].copy_from_slice(&height.value().to_be_bytes());
        Self(bytes)
    }

    /// Encodes `address_hash || creation_height_be || txid || output_index_be`.
    #[must_use]
    pub fn new(output: &WalletUnspentOutput) -> Self {
        Self::from_parts(
            output.lock_hash(),
            output.created_at.block.height,
            output.outpoint,
        )
    }

    /// Encodes `address_hash || creation_height_be || txid || output_index_be`
    /// directly from stored key components.
    #[must_use]
    pub fn from_parts(
        lock_hash: TransparentLockHash,
        creation_height: BlockHeight,
        outpoint: TransparentOutPoint,
    ) -> Self {
        let mut bytes = [0u8; ADDRESS_UNSPENT_OUTPUT_KEY_LEN];
        bytes[..32].copy_from_slice(&lock_hash.as_bytes());
        bytes[32..36].copy_from_slice(&creation_height.value().to_be_bytes());
        bytes[36..68].copy_from_slice(&outpoint.transaction_id.as_bytes());
        bytes[68..].copy_from_slice(&outpoint.output_index.to_be_bytes());
        Self(bytes)
    }

    /// Returns the exact durable key bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; ADDRESS_UNSPENT_OUTPUT_KEY_LEN] {
        &self.0
    }

    /// Decodes an exact version-1 address-unspent-output key.
    pub fn decode(encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        Ok(Self(fixed_array::<ADDRESS_UNSPENT_OUTPUT_KEY_LEN>(
            encoded,
            "transparent_unspent_output_by_address key",
        )?))
    }

    /// Returns the address lock hash encoded by this key.
    #[must_use]
    pub fn lock_hash(self) -> TransparentLockHash {
        let mut lock_hash = [0; 32];
        lock_hash.copy_from_slice(&self.0[..32]);
        TransparentLockHash::from_bytes(lock_hash)
    }

    /// Returns the creation height encoded by this key.
    #[must_use]
    pub fn creation_height(self) -> BlockHeight {
        let mut height = [0; 4];
        height.copy_from_slice(&self.0[32..36]);
        BlockHeight::new(u32::from_be_bytes(height))
    }

    /// Returns the outpoint encoded by this key.
    #[must_use]
    pub fn outpoint(self) -> TransparentOutPoint {
        let mut transaction_id = [0; 32];
        transaction_id.copy_from_slice(&self.0[36..68]);
        let mut output_index = [0; 4];
        output_index.copy_from_slice(&self.0[68..]);
        TransparentOutPoint::new(
            TransactionId::from_bytes(transaction_id),
            u32::from_be_bytes(output_index),
        )
    }
}

/// Ordered version-1 key for one address-touching transaction.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WalletAddressTransactionKey([u8; ADDRESS_TRANSACTION_KEY_LEN]);

impl WalletAddressTransactionKey {
    /// Returns the first key at or after `height` for an address.
    ///
    /// The zero transaction index makes this an inclusive lower bound for the
    /// address's block-height ordering; it is not required to name an existing
    /// transaction.
    #[must_use]
    pub fn first_at_or_after(lock_hash: TransparentLockHash, height: BlockHeight) -> Self {
        Self::new(lock_hash, height, 0)
    }

    /// Encodes `address_hash || height_be || transaction_index_be`.
    #[must_use]
    pub fn new(
        lock_hash: TransparentLockHash,
        block_height: BlockHeight,
        tx_index_in_block: u32,
    ) -> Self {
        let mut bytes = [0u8; ADDRESS_TRANSACTION_KEY_LEN];
        bytes[..32].copy_from_slice(&lock_hash.as_bytes());
        bytes[32..36].copy_from_slice(&block_height.value().to_be_bytes());
        bytes[36..].copy_from_slice(&tx_index_in_block.to_be_bytes());
        Self(bytes)
    }

    /// Returns the exact durable key bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; ADDRESS_TRANSACTION_KEY_LEN] {
        &self.0
    }

    /// Decodes an exact version-1 address-transaction key.
    pub fn decode(encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        Ok(Self(fixed_array::<ADDRESS_TRANSACTION_KEY_LEN>(
            encoded,
            "transparent_address_transaction key",
        )?))
    }

    /// Returns the address lock hash encoded by this key.
    #[must_use]
    pub fn lock_hash(self) -> TransparentLockHash {
        let mut lock_hash = [0; 32];
        lock_hash.copy_from_slice(&self.0[..32]);
        TransparentLockHash::from_bytes(lock_hash)
    }

    /// Returns the block height encoded by this key.
    #[must_use]
    pub fn block_height(self) -> BlockHeight {
        let mut height = [0; 4];
        height.copy_from_slice(&self.0[32..36]);
        BlockHeight::new(u32::from_be_bytes(height))
    }

    /// Returns the block-local transaction index encoded by this key.
    #[must_use]
    pub fn tx_index_in_block(self) -> u32 {
        let mut tx_index_in_block = [0; 4];
        tx_index_in_block.copy_from_slice(&self.0[36..]);
        u32::from_be_bytes(tx_index_in_block)
    }
}

/// One address-transaction row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletAddressTransaction {
    /// Ordered address-transaction key.
    pub key: WalletAddressTransactionKey,
    /// Transaction touching the address.
    pub transaction_id: TransactionId,
    /// Canonical block containing the transaction.
    pub block_hash: BlockHash,
}

impl WalletAddressTransaction {
    /// Creates one address-transaction row.
    #[must_use]
    pub const fn new(
        key: WalletAddressTransactionKey,
        transaction_id: TransactionId,
        block_hash: BlockHash,
    ) -> Self {
        Self {
            key,
            transaction_id,
            block_hash,
        }
    }

    /// Encodes the version-2 `transparent_address_transaction` value (`txid`).
    #[must_use]
    pub fn encode_value(self) -> [u8; ADDRESS_TRANSACTION_VALUE_LEN] {
        self.transaction_id.as_bytes()
    }

    /// Decodes one stored version-2 `transparent_address_transaction` value (`txid`).
    pub fn decode_stored_value(
        _key: WalletAddressTransactionKey,
        encoded: &[u8],
    ) -> Result<TransactionId, WalletProjectionContractError> {
        let transaction_id = fixed_array::<ADDRESS_TRANSACTION_VALUE_LEN>(
            encoded,
            "transparent_address_transaction value",
        )?;
        Ok(TransactionId::from_bytes(transaction_id))
    }

    /// Decodes one stored address-transaction row and hydrates its block hash.
    pub fn decode_value_with_block_hash(
        key: WalletAddressTransactionKey,
        encoded: &[u8],
        block_hash: BlockHash,
    ) -> Result<Self, WalletProjectionContractError> {
        let transaction_id = Self::decode_stored_value(key, encoded)?;
        Ok(Self::new(key, transaction_id, block_hash))
    }
}

/// One bounded page of current outputs ordered by creation position and outpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletAddressUnspentOutputsPage {
    /// Current outputs in durable version-2 address-index order.
    pub outputs: Vec<WalletUnspentOutput>,
    /// Exclusive continuation key to pass as `after` for the next page.
    pub next_page_after: Option<WalletAddressUnspentOutputKey>,
}

/// One bounded page of address history ordered by block height and transaction index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletAddressTransactionHistoryPage {
    /// Address-touching transactions in durable version-2 history order.
    pub transactions: Vec<WalletAddressTransaction>,
    /// Exclusive continuation key to pass as `after` for the next page.
    pub next_page_after: Option<WalletAddressTransactionKey>,
}

/// Current transparent balance for one address lock hash.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletAddressBalance {
    /// Address lock hash.
    pub lock_hash: TransparentLockHash,
    /// Sum of currently unspent outputs in zatoshi.
    pub balance_zat: u64,
}

impl WalletAddressBalance {
    /// Encodes the exact `address_balance` key.
    #[must_use]
    pub const fn encode_key(self) -> [u8; 32] {
        self.lock_hash.as_bytes()
    }

    /// Encodes the exact version-1 balance value.
    #[must_use]
    pub const fn encode_value(self) -> [u8; 8] {
        self.balance_zat.to_be_bytes()
    }

    /// Decodes one exact version-1 address-balance row.
    pub fn decode(key: &[u8], encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        Ok(Self {
            lock_hash: TransparentLockHash::from_bytes(fixed_array::<32>(
                key,
                "transparent_address_balance key",
            )?),
            balance_zat: u64::from_be_bytes(fixed_array::<8>(
                encoded,
                "transparent_address_balance value",
            )?),
        })
    }
}

/// Reversible changes made while projecting one canonical block.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletReorgUndo {
    /// Canonical block whose wallet changes this record reverses.
    pub block: BlockId,
    /// Parent hash the reverted block was validated against.
    pub parent_hash: BlockHash,
    /// Exact source digest immediately before this block was applied.
    pub source_sequence_digest_before: CanonicalBlockFactsSequenceDigest,
    /// Exact source digest immediately after this block was applied.
    pub source_sequence_digest_after: CanonicalBlockFactsSequenceDigest,
    /// Outputs created by this block.
    pub created_outpoints: Vec<WalletOutpointKey>,
    /// Prior outputs spent by this block, ordered by outpoint key.
    pub displaced_outputs: Vec<StoredWalletUnspentOutput>,
    /// Exact address-transaction rows inserted by this block.
    pub address_transaction_keys: Vec<WalletAddressTransactionKey>,
}

impl WalletReorgUndo {
    /// Encodes the exact version-1 height key.
    #[must_use]
    pub const fn encode_key(&self) -> [u8; 4] {
        self.block.height.value().to_be_bytes()
    }

    /// Encodes the exact version-3 undo value.
    pub fn encode_value(&self) -> Result<Vec<u8>, WalletProjectionContractError> {
        self.validate_source_sequence_bounds()?;
        validate_strict_key_order(&self.created_outpoints, "reorg_undo created outpoint list")?;
        validate_displaced_outputs(
            &self.displaced_outputs,
            &self.created_outpoints,
            self.block.height,
        )?;
        validate_strict_key_order(
            &self.address_transaction_keys,
            "reorg_undo address transaction list",
        )?;
        let created_count = encoded_len(self.created_outpoints.len(), "created outpoint list")?;
        let spent_count = encoded_len(self.displaced_outputs.len(), "displaced output list")?;
        let address_transaction_count = encoded_len(
            self.address_transaction_keys.len(),
            "address transaction key list",
        )?;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.block.hash.as_bytes());
        bytes.extend_from_slice(&self.parent_hash.as_bytes());
        encode_source_sequence_digest(self.source_sequence_digest_before, &mut bytes);
        encode_source_sequence_digest(self.source_sequence_digest_after, &mut bytes);
        bytes.extend_from_slice(&created_count.to_be_bytes());
        for key in &self.created_outpoints {
            bytes.extend_from_slice(key.as_bytes());
        }
        bytes.extend_from_slice(&spent_count.to_be_bytes());
        for output in &self.displaced_outputs {
            let encoded = output.encode_value()?;
            bytes.extend_from_slice(WalletOutpointKey::new(output.outpoint).as_bytes());
            bytes.extend_from_slice(
                &encoded_len(encoded.len(), "displaced output length")?.to_be_bytes(),
            );
            bytes.extend_from_slice(&encoded);
        }
        bytes.extend_from_slice(&address_transaction_count.to_be_bytes());
        for key in &self.address_transaction_keys {
            bytes.extend_from_slice(key.as_bytes());
        }
        Ok(bytes)
    }

    /// Decodes one exact version-3 reorg-undo row.
    pub fn decode(key: &[u8], encoded: &[u8]) -> Result<Self, WalletProjectionContractError> {
        let height = BlockHeight::new(u32::from_be_bytes(fixed_array::<4>(key, "reorg_undo key")?));
        if encoded.len() < REORG_UNDO_FIXED_VALUE_LEN {
            return Err(WalletProjectionContractError::DurableValueTooShort {
                field: "reorg_undo value",
                minimum: REORG_UNDO_FIXED_VALUE_LEN,
                actual: encoded.len(),
            });
        }
        let block_hash =
            BlockHash::from_bytes(array_at::<32>(encoded, 0, "reorg_undo block hash")?);
        let parent_hash =
            BlockHash::from_bytes(array_at::<32>(encoded, 32, "reorg_undo parent hash")?);
        let mut offset = 64;
        let source_sequence_digest_before =
            decode_source_sequence_digest(encoded, &mut offset, "reorg_undo source digest before")?;
        let source_sequence_digest_after =
            decode_source_sequence_digest(encoded, &mut offset, "reorg_undo source digest after")?;
        let created_outpoints =
            decode_outpoint_list(encoded, &mut offset, "reorg_undo created outpoint list")?;
        let displaced_outputs = decode_displaced_outputs(encoded, &mut offset)?;
        let address_transaction_keys = decode_address_transaction_list(
            encoded,
            &mut offset,
            "reorg_undo address transaction list",
        )?;
        if offset != encoded.len() {
            return Err(WalletProjectionContractError::DurableLengthPrefixMismatch {
                field: "reorg_undo value",
            });
        }
        let undo = Self {
            block: BlockId::new(height, block_hash),
            parent_hash,
            source_sequence_digest_before,
            source_sequence_digest_after,
            created_outpoints,
            displaced_outputs,
            address_transaction_keys,
        };
        undo.validate_source_sequence_bounds()?;
        validate_displaced_outputs(&undo.displaced_outputs, &undo.created_outpoints, height)?;
        Ok(undo)
    }

    fn validate_source_sequence_bounds(&self) -> Result<(), WalletProjectionContractError> {
        if self.source_sequence_digest_before.version()
            != CanonicalBlockFactsSequenceDigestVersion::V1
            || self.source_sequence_digest_after.version()
                != CanonicalBlockFactsSequenceDigestVersion::V1
        {
            return Err(WalletProjectionContractError::ReorgUndoSourceSequenceVersionMismatch);
        }
        if self
            .source_sequence_digest_before
            .block_count()
            .checked_add(1)
            != Some(self.source_sequence_digest_after.block_count())
        {
            return Err(WalletProjectionContractError::ReorgUndoSourceSequenceLengthMismatch);
        }
        Ok(())
    }
}

fn encode_source_sequence_digest(digest: CanonicalBlockFactsSequenceDigest, bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&digest.version().value().to_be_bytes());
    bytes.extend_from_slice(&digest.block_count().to_be_bytes());
    bytes.extend_from_slice(&digest.as_bytes());
}

fn decode_source_sequence_digest(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<CanonicalBlockFactsSequenceDigest, WalletProjectionContractError> {
    let version = u16::from_be_bytes(array_at::<2>(encoded, *offset, field)?);
    *offset = offset
        .checked_add(2)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    if version != CanonicalBlockFactsSequenceDigestVersion::V1.value() {
        return Err(WalletProjectionContractError::ReorgUndoSourceSequenceVersionMismatch);
    }
    let block_count = u64::from_be_bytes(array_at::<8>(encoded, *offset, field)?);
    *offset = offset
        .checked_add(8)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let digest = array_at::<32>(encoded, *offset, field)?;
    *offset = offset
        .checked_add(32)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    Ok(
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            block_count,
            digest,
        ),
    )
}

fn fixed_array<const LEN: usize>(
    encoded: &[u8],
    field: &'static str,
) -> Result<[u8; LEN], WalletProjectionContractError> {
    encoded.try_into().map_err(
        |_| WalletProjectionContractError::DurableFieldLengthMismatch {
            field,
            expected: LEN,
            actual: encoded.len(),
        },
    )
}

fn validate_strict_key_order<Key: Ord>(
    keys: &[Key],
    field: &'static str,
) -> Result<(), WalletProjectionContractError> {
    if keys.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(WalletProjectionContractError::DurableKeyOrder { field });
    }
    Ok(())
}

fn array_at<const LEN: usize>(
    encoded: &[u8],
    offset: usize,
    field: &'static str,
) -> Result<[u8; LEN], WalletProjectionContractError> {
    let end = offset
        .checked_add(LEN)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let Some(bytes) = encoded.get(offset..end) else {
        return Err(WalletProjectionContractError::DurableValueTooShort {
            field,
            minimum: end,
            actual: encoded.len(),
        });
    };
    fixed_array(bytes, field)
}

fn decode_outpoint_list(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<Vec<WalletOutpointKey>, WalletProjectionContractError> {
    let count = decode_count(encoded, offset, field)?;
    let byte_len = count
        .checked_mul(OUTPOINT_KEY_LEN)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let end = offset
        .checked_add(byte_len)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let Some(list_bytes) = encoded.get(*offset..end) else {
        return Err(WalletProjectionContractError::DurableLengthPrefixMismatch { field });
    };
    let mut keys = Vec::with_capacity(count);
    for encoded_outpoint in list_bytes.as_chunks::<OUTPOINT_KEY_LEN>().0 {
        let key = WalletOutpointKey::decode(encoded_outpoint)?;
        keys.push(key);
    }
    validate_strict_key_order(&keys, field)?;
    *offset = end;
    Ok(keys)
}

fn validate_displaced_outputs(
    outputs: &[StoredWalletUnspentOutput],
    created_outpoints: &[WalletOutpointKey],
    undo_height: BlockHeight,
) -> Result<(), WalletProjectionContractError> {
    let field = "reorg_undo displaced output list";
    if outputs.windows(2).any(|pair| {
        WalletOutpointKey::new(pair[0].outpoint) >= WalletOutpointKey::new(pair[1].outpoint)
    }) {
        return Err(WalletProjectionContractError::DurableKeyOrder { field });
    }
    if outputs.iter().any(|output| {
        output.created_at.block_height >= undo_height
            || created_outpoints
                .binary_search(&WalletOutpointKey::new(output.outpoint))
                .is_ok()
    }) {
        return Err(WalletProjectionContractError::DurableNonCanonicalEncoding { field });
    }
    Ok(())
}

fn decode_displaced_outputs(
    encoded: &[u8],
    offset: &mut usize,
) -> Result<Vec<StoredWalletUnspentOutput>, WalletProjectionContractError> {
    let field = "reorg_undo displaced output list";
    let count = decode_count(encoded, offset, field)?;
    if count > encoded.len().saturating_sub(*offset) / (OUTPOINT_KEY_LEN + 4) {
        return Err(WalletProjectionContractError::DurableLengthPrefixMismatch { field });
    }
    let mut outputs = Vec::with_capacity(count);
    for _ in 0..count {
        let key =
            WalletOutpointKey::decode(&array_at::<OUTPOINT_KEY_LEN>(encoded, *offset, field)?)?;
        *offset += OUTPOINT_KEY_LEN;
        let len = decode_count(encoded, offset, field)?;
        let end = offset
            .checked_add(len)
            .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
        let bytes = encoded
            .get(*offset..end)
            .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
        outputs.push(StoredWalletUnspentOutput::decode_value(key, bytes)?);
        *offset = end;
    }
    Ok(outputs)
}

fn decode_address_transaction_list(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<Vec<WalletAddressTransactionKey>, WalletProjectionContractError> {
    let count = decode_count(encoded, offset, field)?;
    let byte_len = count
        .checked_mul(ADDRESS_TRANSACTION_KEY_LEN)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let end = offset
        .checked_add(byte_len)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let Some(list_bytes) = encoded.get(*offset..end) else {
        return Err(WalletProjectionContractError::DurableLengthPrefixMismatch { field });
    };
    let mut keys = Vec::with_capacity(count);
    for encoded_address_transaction in list_bytes.as_chunks::<ADDRESS_TRANSACTION_KEY_LEN>().0 {
        let key = WalletAddressTransactionKey::decode(encoded_address_transaction)?;
        keys.push(key);
    }
    validate_strict_key_order(&keys, field)?;
    *offset = end;
    Ok(keys)
}

fn decode_count(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<usize, WalletProjectionContractError> {
    let count = u32::from_be_bytes(array_at::<4>(encoded, *offset, field)?);
    *offset = offset
        .checked_add(4)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    Ok(usize::try_from(count).unwrap_or(usize::MAX))
}

struct UnspentOutputParts<'a> {
    lock: &'a TransparentLock,
    value_zat: u64,
    block_height: BlockHeight,
    tx_index_in_block: u32,
}

fn encode_unspent_parts(
    parts: &UnspentOutputParts<'_>,
) -> Result<Vec<u8>, WalletProjectionContractError> {
    let mut bytes = Vec::with_capacity(64);
    append_unspent_parts(parts, &mut bytes)?;
    Ok(bytes)
}

fn append_unspent_parts(
    parts: &UnspentOutputParts<'_>,
    bytes: &mut Vec<u8>,
) -> Result<(), WalletProjectionContractError> {
    let script_pub_key = match parts.lock {
        TransparentLock::Script { script_pub_key } => script_pub_key,
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => {
            bytes.push(LOCK_KIND_POST_QUANTUM);
            append_position_parts(parts, bytes);
            bytes.extend_from_slice(&[*format, *scheme]);
            bytes.extend_from_slice(commitment);
            return Ok(());
        }
    };
    let p2pkh_hash160 = standard_p2pkh_hash160(script_pub_key);
    let p2sh_hash160 = standard_p2sh_hash160(script_pub_key);
    let kind_bits = if p2pkh_hash160.is_some() {
        SCRIPT_KIND_P2PKH
    } else if p2sh_hash160.is_some() {
        SCRIPT_KIND_P2SH
    } else {
        SCRIPT_KIND_RAW
    };
    bytes.push(kind_bits);
    append_position_parts(parts, bytes);
    if let Some(hash160) = p2pkh_hash160.or(p2sh_hash160) {
        bytes.extend_from_slice(hash160);
    } else {
        let script_len = encoded_len(script_pub_key.len(), "unspent output script")?;
        encode_varint_u32(script_len, bytes);
        bytes.extend_from_slice(script_pub_key);
    }
    Ok(())
}

/// Appends the value, creation height, and transaction index every unspent
/// output row carries after its flags.
fn append_position_parts(parts: &UnspentOutputParts<'_>, bytes: &mut Vec<u8>) {
    encode_varint_u64(parts.value_zat, bytes);
    encode_varint_u32(parts.block_height.value(), bytes);
    encode_varint_u32(parts.tx_index_in_block, bytes);
}

fn decode_stored_unspent_prefix(
    key: WalletOutpointKey,
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<StoredWalletUnspentOutput, WalletProjectionContractError> {
    let lock_kind = array_at::<1>(encoded, *offset, field)?[0];
    *offset = offset
        .checked_add(1)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    let value_zat = decode_varint_u64(encoded, offset, "transparent output amount")?;
    let creation_height = BlockHeight::new(decode_varint_u32(
        encoded,
        offset,
        "transparent output creation height",
    )?);
    let tx_index_in_block =
        decode_varint_u32(encoded, offset, "transparent output transaction index")?;
    let lock = decode_output_lock(lock_kind, encoded, offset, field)?;
    let outpoint = key.outpoint();
    StoredWalletUnspentOutput::new(
        outpoint,
        lock,
        value_zat,
        WalletStoredTransactionPosition::new(
            outpoint.transaction_id,
            tx_index_in_block,
            creation_height,
        ),
    )
}

fn decode_post_quantum_lock(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<TransparentLock, WalletProjectionContractError> {
    let [format, scheme] = array_at::<2>(encoded, *offset, "transparent output post-quantum lock")?;
    let commitment = array_at::<32>(
        encoded,
        offset.saturating_add(2),
        "transparent output post-quantum commitment",
    )?;
    *offset = offset
        .checked_add(34)
        .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
    Ok(TransparentLock::PostQuantum {
        format,
        scheme,
        commitment,
    })
}

fn decode_output_lock(
    lock_kind: u8,
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<TransparentLock, WalletProjectionContractError> {
    match lock_kind {
        SCRIPT_KIND_P2PKH => {
            let hash160 =
                array_at::<SCRIPT_HASH160_LEN>(encoded, *offset, "transparent output p2pkh hash")?;
            *offset = offset
                .checked_add(SCRIPT_HASH160_LEN)
                .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
            Ok(TransparentLock::script(expand_p2pkh(&hash160)))
        }
        SCRIPT_KIND_P2SH => {
            let hash160 =
                array_at::<SCRIPT_HASH160_LEN>(encoded, *offset, "transparent output p2sh hash")?;
            *offset = offset
                .checked_add(SCRIPT_HASH160_LEN)
                .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
            Ok(TransparentLock::script(expand_p2sh(&hash160)))
        }
        SCRIPT_KIND_RAW => {
            let script_len = usize::try_from(decode_varint_u32(
                encoded,
                offset,
                "transparent output script length",
            )?)
            .unwrap_or(usize::MAX);
            let end = offset
                .checked_add(script_len)
                .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
            let Some(raw_bytes) = encoded.get(*offset..end) else {
                return Err(WalletProjectionContractError::DurableValueTooShort {
                    field: "transparent output raw script",
                    minimum: end,
                    actual: encoded.len(),
                });
            };
            *offset = end;
            if standard_p2pkh_hash160(raw_bytes).is_some()
                || standard_p2sh_hash160(raw_bytes).is_some()
            {
                return Err(WalletProjectionContractError::DurableNonCanonicalEncoding {
                    field: "wallet output raw script",
                });
            }
            Ok(TransparentLock::script(raw_bytes))
        }
        LOCK_KIND_POST_QUANTUM => decode_post_quantum_lock(encoded, offset, field),
        other => Err(WalletProjectionContractError::UnsupportedEncodedValue {
            field: "wallet output flags",
            encoded: u64::from(other),
        }),
    }
}

fn standard_p2pkh_hash160(script: &[u8]) -> Option<&[u8; SCRIPT_HASH160_LEN]> {
    if script.len() == P2PKH_SCRIPT_LEN
        && script[0] == 0x76
        && script[1] == 0xa9
        && script[2] == 0x14
        && script[23] == 0x88
        && script[24] == 0xac
    {
        script[3..23].try_into().ok()
    } else {
        None
    }
}

fn standard_p2sh_hash160(script: &[u8]) -> Option<&[u8; SCRIPT_HASH160_LEN]> {
    if script.len() == P2SH_SCRIPT_LEN
        && script[0] == 0xa9
        && script[1] == 0x14
        && script[22] == 0x87
    {
        script[2..22].try_into().ok()
    } else {
        None
    }
}

fn expand_p2pkh(hash160: &[u8; SCRIPT_HASH160_LEN]) -> Vec<u8> {
    let mut script = Vec::with_capacity(P2PKH_SCRIPT_LEN);
    script.extend_from_slice(&[0x76, 0xa9, 0x14]);
    script.extend_from_slice(hash160);
    script.extend_from_slice(&[0x88, 0xac]);
    script
}

fn expand_p2sh(hash160: &[u8; SCRIPT_HASH160_LEN]) -> Vec<u8> {
    let mut script = Vec::with_capacity(P2SH_SCRIPT_LEN);
    script.extend_from_slice(&[0xa9, 0x14]);
    script.extend_from_slice(hash160);
    script.push(0x87);
    script
}

fn encode_varint_u32(number: u32, bytes: &mut Vec<u8>) {
    encode_varint_u64(u64::from(number), bytes);
}

fn encode_varint_u64(mut number: u64, bytes: &mut Vec<u8>) {
    loop {
        let low_bits = u8::try_from(number & 0x7f).unwrap_or(0);
        number >>= 7;
        if number == 0 {
            bytes.push(low_bits);
            return;
        }
        bytes.push(low_bits | 0x80);
    }
}

fn decode_varint_u32(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<u32, WalletProjectionContractError> {
    let wide = decode_varint_u64(encoded, offset, field)?;
    u32::try_from(wide)
        .map_err(|_| WalletProjectionContractError::DurableNonCanonicalEncoding { field })
}

fn decode_varint_u64(
    encoded: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> Result<u64, WalletProjectionContractError> {
    let mut decoded = 0u64;
    let mut shift = 0u32;
    loop {
        let Some(&byte) = encoded.get(*offset) else {
            return Err(WalletProjectionContractError::DurableValueTooShort {
                field,
                minimum: offset.saturating_add(1),
                actual: encoded.len(),
            });
        };
        *offset = offset
            .checked_add(1)
            .ok_or(WalletProjectionContractError::DurableLengthPrefixMismatch { field })?;
        if shift == 63 && byte > 1 {
            return Err(WalletProjectionContractError::DurableNonCanonicalEncoding { field });
        }
        if (byte & 0x80) == 0 {
            if byte == 0 && shift > 0 {
                return Err(WalletProjectionContractError::DurableNonCanonicalEncoding { field });
            }
            decoded |= u64::from(byte) << shift;
            return Ok(decoded);
        }
        decoded |= u64::from(byte & 0x7f) << shift;
        shift = shift
            .checked_add(7)
            .ok_or(WalletProjectionContractError::DurableNonCanonicalEncoding { field })?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_outpoint() -> TransparentOutPoint {
        TransparentOutPoint::new(TransactionId::from_bytes([0x11; 32]), 0x0102_0304)
    }

    fn p2pkh_script(fill: u8) -> Vec<u8> {
        let mut script = vec![0x76, 0xa9, 0x14];
        script.extend_from_slice(&[fill; SCRIPT_HASH160_LEN]);
        script.extend_from_slice(&[0x88, 0xac]);
        script
    }

    fn p2sh_script(fill: u8) -> Vec<u8> {
        let mut script = vec![0xa9, 0x14];
        script.extend_from_slice(&[fill; SCRIPT_HASH160_LEN]);
        script.push(0x87);
        script
    }

    fn sample_unspent_output() -> WalletUnspentOutput {
        let script = p2pkh_script(0x5a);
        WalletUnspentOutput::new(
            sample_outpoint(),
            TransparentLock::script(script),
            100_000_000,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x11; 32]),
                7,
                BlockId::new(
                    BlockHeight::new(2_500_000),
                    BlockHash::from_bytes([0x33; 32]),
                ),
            ),
        )
        .unwrap_or_else(|error| unreachable!("valid sample output: {error}"))
    }

    fn undo_for(
        block: BlockId,
        created_outpoints: Vec<WalletOutpointKey>,
        displaced_outputs: Vec<StoredWalletUnspentOutput>,
        address_transaction_keys: Vec<WalletAddressTransactionKey>,
    ) -> WalletReorgUndo {
        let before_count = u64::from(block.height.value().saturating_sub(1));
        WalletReorgUndo {
            block,
            parent_hash: BlockHash::from_bytes([0x44; 32]),
            source_sequence_digest_before:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    before_count,
                    [0x55; 32],
                ),
            source_sequence_digest_after:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    before_count.saturating_add(1),
                    [0x66; 32],
                ),
            created_outpoints,
            displaced_outputs,
            address_transaction_keys,
        }
    }

    #[test]
    fn outpoint_and_address_keys_have_exact_version_three_bytes() {
        let output = sample_unspent_output();
        let expected_address_hex = hex::encode(output.lock_hash().as_bytes());
        assert_eq!(
            hex::encode(WalletOutpointKey::new(output.outpoint).as_bytes()),
            concat!(
                "1111111111111111111111111111111111111111111111111111111111111111",
                "01020304"
            )
        );
        assert_eq!(
            hex::encode(WalletAddressUnspentOutputKey::new(&output).as_bytes()),
            format!(
                "{expected_address_hex}002625a0\
                 1111111111111111111111111111111111111111111111111111111111111111\
                 01020304"
            )
        );
    }

    #[test]
    fn unspent_and_spent_values_have_exact_bytes() {
        let output = sample_unspent_output();
        // P2PKH (0x01) + derived hash omitted + value(100_000_000 = 80c2d72f)
        // + height(2_500_000 = a0cb9801) + tx_index(7 = 07) + 20-byte hash160.
        assert_eq!(
            hex::encode(
                output
                    .encode_value()
                    .unwrap_or_else(|error| unreachable!("valid sample output: {error}"))
            ),
            concat!(
                "01",
                "80c2d72f",
                "a0cb9801",
                "07",
                "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"
            )
        );

        let spent = WalletSpentOutput::new(
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                3,
                BlockId::new(
                    BlockHeight::new(2_500_010),
                    BlockHash::from_bytes([0x55; 32]),
                ),
            ),
            TransparentInputKind::Script,
            1,
        );
        assert_eq!(
            hex::encode(spent.encode_value()),
            concat!(
                "4444444444444444444444444444444444444444444444444444444444444444",
                "aacb9801",
                "03",
                "01"
            )
        );
    }

    #[test]
    fn address_transaction_balance_block_hash_and_undo_have_exact_version_three_bytes() {
        let address = TransparentLockHash::from_bytes([0x22; 32]);
        let address_transaction_key =
            WalletAddressTransactionKey::new(address, BlockHeight::new(0x0a0b_0c0d), 0x1112_1314);
        let address_transaction = WalletAddressTransaction::new(
            address_transaction_key,
            TransactionId::from_bytes([0x11; 32]),
            BlockHash::from_bytes([0x33; 32]),
        );
        assert_eq!(
            hex::encode(address_transaction_key.as_bytes()),
            concat!(
                "2222222222222222222222222222222222222222222222222222222222222222",
                "0a0b0c0d",
                "11121314"
            )
        );
        assert_eq!(
            hex::encode(address_transaction.encode_value()),
            "1111111111111111111111111111111111111111111111111111111111111111"
        );

        let block_hash_row = WalletBlockHash::new(BlockId::new(
            BlockHeight::new(0x0a0b_0c0d),
            BlockHash::from_bytes([0x33; 32]),
        ));
        assert_eq!(hex::encode(block_hash_row.encode_key()), "0a0b0c0d");
        assert_eq!(hex::encode(block_hash_row.encode_value()), "33".repeat(32));
        assert_eq!(
            WalletBlockHash::decode(&block_hash_row.encode_key(), &block_hash_row.encode_value()),
            Ok(block_hash_row)
        );

        let balance = WalletAddressBalance {
            lock_hash: address,
            balance_zat: 0x0102_0304_0506_0708,
        };
        assert_eq!(hex::encode(balance.encode_key()), "22".repeat(32));
        assert_eq!(hex::encode(balance.encode_value()), "0102030405060708");

        let undo = undo_for(
            BlockId::new(
                BlockHeight::new(0x0a0b_0c0d),
                BlockHash::from_bytes([0x33; 32]),
            ),
            Vec::new(),
            vec![StoredWalletUnspentOutput::from_unspent(
                &sample_unspent_output(),
            )],
            vec![address_transaction_key],
        );
        assert_eq!(hex::encode(undo.encode_key()), "0a0b0c0d");
        let encoded = undo
            .encode_value()
            .unwrap_or_else(|error| unreachable!("valid sample undo: {error}"));
        assert_eq!(&encoded[..32], &undo.block.hash.as_bytes());
        assert_eq!(&encoded[32..64], &undo.parent_hash.as_bytes());
        assert_eq!(
            WalletReorgUndo::decode(&undo.encode_key(), &encoded),
            Ok(undo)
        );
    }

    #[test]
    fn reorg_undo_accepts_checkpoint_relative_source_counts()
    -> Result<(), WalletProjectionContractError> {
        let undo = WalletReorgUndo {
            block: BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([0x77; 32])),
            parent_hash: BlockHash::from_bytes([0x76; 32]),
            source_sequence_digest_before:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    0,
                    [0x75; 32],
                ),
            source_sequence_digest_after:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    1,
                    [0x74; 32],
                ),
            created_outpoints: Vec::new(),
            displaced_outputs: Vec::new(),
            address_transaction_keys: Vec::new(),
        };

        assert_eq!(
            WalletReorgUndo::decode(&undo.encode_key(), &undo.encode_value()?)?,
            undo
        );
        Ok(())
    }

    #[test]
    fn output_rows_round_trip_their_exact_bytes() -> Result<(), WalletProjectionContractError> {
        let unspent_output = sample_unspent_output();
        let outpoint_key = WalletOutpointKey::new(unspent_output.outpoint);
        assert_eq!(
            WalletOutpointKey::decode(outpoint_key.as_bytes())?,
            outpoint_key
        );
        assert_eq!(
            StoredWalletUnspentOutput::decode_value(outpoint_key, &unspent_output.encode_value()?)?,
            StoredWalletUnspentOutput::from_unspent(&unspent_output)
        );
        assert_eq!(
            WalletUnspentOutput::decode_value_with_block_hash(
                outpoint_key,
                &unspent_output.encode_value()?,
                unspent_output.created_at.block.hash,
            )?,
            unspent_output
        );

        let spent_output = WalletSpentOutput::new(
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                3,
                BlockId::new(
                    BlockHeight::new(2_500_020),
                    BlockHash::from_bytes([0x55; 32]),
                ),
            ),
            TransparentInputKind::Script,
            2,
        );
        assert_eq!(
            StoredWalletSpentOutput::decode_value(&spent_output.encode_value())?,
            StoredWalletSpentOutput::from_spent(&spent_output)
        );
        let encoded = spent_output.encode_value();
        assert_eq!(encoded.len(), 38);
        assert_eq!(
            StoredWalletSpentOutput::decode_value(&encoded)?
                .into_spent(spent_output.spent_at.block.hash),
            spent_output
        );
        Ok(())
    }

    #[test]
    fn address_and_undo_rows_round_trip_exact_version_three_bytes()
    -> Result<(), WalletProjectionContractError> {
        let unspent_output = sample_unspent_output();
        let outpoint_key = WalletOutpointKey::new(unspent_output.outpoint);
        let addr_out_key = WalletAddressUnspentOutputKey::new(&unspent_output);
        assert_eq!(
            WalletAddressUnspentOutputKey::decode(addr_out_key.as_bytes())?,
            addr_out_key
        );
        assert_eq!(addr_out_key.outpoint(), unspent_output.outpoint);

        let addr_tx_key = WalletAddressTransactionKey::new(
            unspent_output.lock_hash(),
            unspent_output.created_at.block.height,
            unspent_output.created_at.tx_index_in_block,
        );
        let addr_tx = WalletAddressTransaction::new(
            addr_tx_key,
            unspent_output.created_at.transaction_id,
            unspent_output.created_at.block.hash,
        );
        assert_eq!(
            WalletAddressTransaction::decode_value_with_block_hash(
                addr_tx_key,
                &addr_tx.encode_value(),
                unspent_output.created_at.block.hash,
            )?,
            addr_tx
        );

        let balance = WalletAddressBalance {
            lock_hash: unspent_output.lock_hash(),
            balance_zat: unspent_output.value_zat,
        };
        assert_eq!(
            WalletAddressBalance::decode(&balance.encode_key(), &balance.encode_value())?,
            balance
        );

        let undo = undo_for(
            unspent_output.created_at.block,
            vec![outpoint_key],
            Vec::new(),
            vec![addr_tx_key],
        );
        assert_eq!(
            WalletReorgUndo::decode(&undo.encode_key(), &undo.encode_value()?)?,
            undo
        );
        Ok(())
    }

    #[test]
    fn output_round_trips_standard_raw_and_empty_scripts()
    -> Result<(), WalletProjectionContractError> {
        let p2sh = p2sh_script(0x7c);
        let variants = [
            (p2sh, u64::MAX, u32::MAX, u32::MAX),
            (vec![0x51, 0xac], 0, 0, 0),
            (Vec::new(), 42, 1, 2),
            (p2pkh_script(0x19), 12_345, 500, 19),
        ];
        for (script, amount_zat, height, tx_index) in variants {
            let output = WalletUnspentOutput::new(
                sample_outpoint(),
                TransparentLock::script(script),
                amount_zat,
                WalletTransactionPosition::new(
                    sample_outpoint().transaction_id,
                    tx_index,
                    BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([0x88; 32])),
                ),
            )?;
            let decoded = WalletUnspentOutput::decode_value_with_block_hash(
                WalletOutpointKey::new(output.outpoint),
                &output.encode_value()?,
                output.created_at.block.hash,
            )?;
            assert_eq!(decoded, output);
        }
        Ok(())
    }

    #[test]
    fn output_decoders_reject_noncanonical_encodings_and_trailing_bytes()
    -> Result<(), WalletProjectionContractError> {
        let output = sample_unspent_output();
        let outpoint_key = WalletOutpointKey::new(output.outpoint);
        let mut trailing = output.encode_value()?;
        trailing.push(0);
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(outpoint_key, &trailing),
            Err(WalletProjectionContractError::DurableTrailingBytes { .. })
        ));
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(outpoint_key, &trailing[..3]),
            Err(WalletProjectionContractError::DurableValueTooShort { .. })
        ));

        // Raw-encoded standard P2PKH must be rejected.
        let mut raw_p2pkh = vec![SCRIPT_KIND_RAW];
        encode_varint_u64(output.value_zat, &mut raw_p2pkh);
        encode_varint_u32(output.created_at.block.height.value(), &mut raw_p2pkh);
        encode_varint_u32(output.created_at.tx_index_in_block, &mut raw_p2pkh);
        encode_varint_u32(25, &mut raw_p2pkh);
        raw_p2pkh.extend_from_slice(output.lock.script_pub_key().unwrap_or_default());
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(outpoint_key, &raw_p2pkh),
            Err(WalletProjectionContractError::DurableNonCanonicalEncoding { .. })
        ));

        // Overlong varint (0x80 0x00 for value = 0) must be rejected.
        let mut overlong_varint = vec![SCRIPT_KIND_P2PKH, 0x80, 0x00, 0x01, 0x00];
        overlong_varint.extend_from_slice(&[0x5a; SCRIPT_HASH160_LEN]);
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(outpoint_key, &overlong_varint),
            Err(WalletProjectionContractError::DurableNonCanonicalEncoding { .. })
        ));

        // Reserved upper flag bits must be rejected.
        let mut reserved_kind = output.encode_value()?;
        reserved_kind[0] = 0x08;
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(outpoint_key, &reserved_kind),
            Err(WalletProjectionContractError::UnsupportedEncodedValue { .. })
        ));

        assert!(matches!(
            WalletOutpointKey::decode(&outpoint_key.as_bytes()[..35]),
            Err(WalletProjectionContractError::DurableFieldLengthMismatch { .. })
        ));
        assert!(matches!(
            WalletBlockHash::decode(&[0; 3], &[0; 32]),
            Err(WalletProjectionContractError::DurableFieldLengthMismatch { .. })
        ));
        assert!(matches!(
            WalletBlockHash::decode(&[0; 4], &[0; 64]),
            Err(WalletProjectionContractError::DurableFieldLengthMismatch { .. })
        ));

        let address_transaction_key = WalletAddressTransactionKey::new(
            output.lock_hash(),
            output.created_at.block.height,
            output.created_at.tx_index_in_block,
        );
        let undo = undo_for(
            output.created_at.block,
            vec![outpoint_key, outpoint_key],
            Vec::new(),
            vec![address_transaction_key],
        );
        assert!(matches!(
            undo.encode_value(),
            Err(WalletProjectionContractError::DurableKeyOrder { .. })
        ));
        Ok(())
    }

    #[test]
    fn reorg_undo_requires_strict_key_order() {
        let output = sample_unspent_output();
        let lower_key = WalletOutpointKey::new(output.outpoint);
        let higher_key = WalletOutpointKey::new(TransparentOutPoint::new(
            TransactionId::from_bytes([0x22; 32]),
            0,
        ));
        let undo = undo_for(
            output.created_at.block,
            vec![higher_key, lower_key],
            Vec::new(),
            Vec::new(),
        );

        assert!(matches!(
            undo.encode_value(),
            Err(WalletProjectionContractError::DurableKeyOrder { .. })
        ));
    }

    #[test]
    fn reorg_undo_round_trips_displaced_outputs_and_rejects_invalid_entries()
    -> Result<(), WalletProjectionContractError> {
        let displaced_block = BlockId::new(
            BlockHeight::new(2_499_999),
            BlockHash::from_bytes([0x41; 32]),
        );
        let undo_block = BlockId::new(
            BlockHeight::new(2_500_010),
            BlockHash::from_bytes([0x42; 32]),
        );
        let p2pkh = p2pkh_script(0x5a);
        let p2sh = p2sh_script(0x7c);
        let raw_script = vec![0x51, 0xac];
        let mut displaced = vec![
            StoredWalletUnspentOutput::from_unspent(&WalletUnspentOutput::new(
                TransparentOutPoint::new(TransactionId::from_bytes([0x11; 32]), 0),
                TransparentLock::script(p2pkh),
                1_000,
                WalletTransactionPosition::new(
                    TransactionId::from_bytes([0x11; 32]),
                    0,
                    displaced_block,
                ),
            )?),
            StoredWalletUnspentOutput::from_unspent(&WalletUnspentOutput::new(
                TransparentOutPoint::new(TransactionId::from_bytes([0x12; 32]), 1),
                TransparentLock::script(p2sh),
                2_000,
                WalletTransactionPosition::new(
                    TransactionId::from_bytes([0x12; 32]),
                    1,
                    displaced_block,
                ),
            )?),
            StoredWalletUnspentOutput::from_unspent(&WalletUnspentOutput::new(
                TransparentOutPoint::new(TransactionId::from_bytes([0x13; 32]), 2),
                TransparentLock::script(raw_script),
                3_000,
                WalletTransactionPosition::new(
                    TransactionId::from_bytes([0x13; 32]),
                    2,
                    displaced_block,
                ),
            )?),
        ];
        let undo = undo_for(undo_block, Vec::new(), displaced.clone(), Vec::new());
        let mut encoded = undo.encode_value()?;
        assert_eq!(WalletReorgUndo::decode(&undo.encode_key(), &encoded)?, undo);

        encoded.push(0);
        assert!(matches!(
            WalletReorgUndo::decode(&undo.encode_key(), &encoded),
            Err(WalletProjectionContractError::DurableLengthPrefixMismatch {
                field: "reorg_undo value",
            })
        ));

        displaced.reverse();
        let reversed = undo_for(undo_block, Vec::new(), displaced, Vec::new());
        assert!(matches!(
            reversed.encode_value(),
            Err(WalletProjectionContractError::DurableKeyOrder { .. })
        ));
        Ok(())
    }

    fn post_quantum_unspent_output()
    -> Result<StoredWalletUnspentOutput, WalletProjectionContractError> {
        StoredWalletUnspentOutput::new(
            sample_outpoint(),
            TransparentLock::PostQuantum {
                format: 0,
                scheme: 1,
                commitment: [0x5c; 32],
            },
            10_000_000,
            WalletStoredTransactionPosition::new(
                sample_outpoint().transaction_id,
                1,
                BlockHeight::new(111),
            ),
        )
    }

    #[test]
    fn post_quantum_output_rows_have_exact_bytes() -> Result<(), WalletProjectionContractError> {
        let output = post_quantum_unspent_output()?;
        let encoded = output.encode_value()?;
        // Lock kind 3 + value(10_000_000 = 80ade204) + height(111 = 6f)
        // + tx_index(1 = 01) + format 0 + scheme 1 + 32-byte commitment.
        assert_eq!(
            hex::encode(&encoded),
            concat!(
                "03",
                "80ade204",
                "6f",
                "01",
                "00",
                "01",
                "5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c"
            )
        );
        let key = WalletOutpointKey::new(output.outpoint);
        assert_eq!(
            StoredWalletUnspentOutput::decode_value(key, &encoded)?,
            output
        );
        assert_eq!(
            output.lock_hash(),
            TransparentLockHash::of_post_quantum(0, 1, &[0x5c; 32])
        );

        let mut unknown_lock_kind = encoded.clone();
        unknown_lock_kind[0] |= 0x04;
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(key, &unknown_lock_kind),
            Err(WalletProjectionContractError::UnsupportedEncodedValue { .. })
        ));
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(key, &encoded[..encoded.len() - 1]),
            Err(WalletProjectionContractError::DurableValueTooShort { .. })
        ));
        let mut trailing = encoded;
        trailing.push(0);
        assert!(matches!(
            StoredWalletUnspentOutput::decode_value(key, &trailing),
            Err(WalletProjectionContractError::DurableTrailingBytes { .. })
        ));
        Ok(())
    }

    #[test]
    fn post_quantum_spend_rows_mark_their_input_list() -> Result<(), WalletProjectionContractError>
    {
        let position = WalletStoredTransactionPosition::new(
            TransactionId::from_bytes([0x44; 32]),
            1,
            BlockHeight::new(112),
        );
        let spent = StoredWalletSpentOutput::new(position, TransparentInputKind::PostQuantum, 0);
        let encoded = spent.encode_value();
        assert_eq!(
            hex::encode(&encoded),
            concat!(
                "4444444444444444444444444444444444444444444444444444444444444444",
                "70",
                "01",
                "00",
                "01"
            )
        );
        assert_eq!(StoredWalletSpentOutput::decode_value(&encoded)?, spent);
        let mut unknown_marker = encoded.clone();
        if let Some(marker) = unknown_marker.last_mut() {
            *marker = 0x02;
        }
        let mut doubled_marker = encoded;
        doubled_marker.push(POST_QUANTUM_INPUT_MARKER);
        for refused in [unknown_marker, doubled_marker] {
            assert!(matches!(
                StoredWalletSpentOutput::decode_value(&refused),
                Err(WalletProjectionContractError::DurableTrailingBytes { .. })
            ));
        }
        Ok(())
    }

    #[test]
    fn only_the_matching_input_kind_spends_a_lock() -> Result<(), WalletProjectionContractError> {
        let post_quantum = post_quantum_unspent_output()?;
        let script = StoredWalletUnspentOutput::from_unspent(&sample_unspent_output());
        assert_eq!(
            post_quantum.check_spending_input_kind(TransparentInputKind::PostQuantum),
            Ok(())
        );
        assert_eq!(
            script.check_spending_input_kind(TransparentInputKind::Script),
            Ok(())
        );
        assert_eq!(
            post_quantum.check_spending_input_kind(TransparentInputKind::Script),
            Err(WalletProjectionContractError::ScriptInputSpendsPostQuantumOutput)
        );
        assert_eq!(
            script.check_spending_input_kind(TransparentInputKind::PostQuantum),
            Err(WalletProjectionContractError::PostQuantumInputSpendsScriptOutput)
        );
        Ok(())
    }

    mod round_trip_properties {
        use std::collections::BTreeSet;

        use proptest::{
            arbitrary::any,
            collection::vec,
            prop_oneof,
            strategy::{Just, Strategy},
            test_runner::{Config, TestCaseError, TestRng, TestRunner},
        };

        use super::*;

        fn lock_strategy() -> impl Strategy<Value = TransparentLock> {
            prop_oneof![
                any::<[u8; SCRIPT_HASH160_LEN]>()
                    .prop_map(|hash160| { TransparentLock::script(expand_p2pkh(&hash160)) }),
                any::<[u8; SCRIPT_HASH160_LEN]>()
                    .prop_map(|hash160| { TransparentLock::script(expand_p2sh(&hash160)) }),
                vec(any::<u8>(), 0..=96).prop_map(TransparentLock::script),
                (any::<u8>(), any::<u8>(), any::<[u8; 32]>()).prop_map(
                    |(format, scheme, commitment)| TransparentLock::PostQuantum {
                        format,
                        scheme,
                        commitment,
                    }
                ),
            ]
        }

        fn outpoint_strategy() -> impl Strategy<Value = TransparentOutPoint> {
            (any::<[u8; 32]>(), any::<u32>()).prop_map(|(tx_bytes, output_index)| {
                TransparentOutPoint::new(TransactionId::from_bytes(tx_bytes), output_index)
            })
        }

        fn unspent_output_strategy(
            max_height: u32,
        ) -> impl Strategy<Value = StoredWalletUnspentOutput> {
            (
                outpoint_strategy(),
                lock_strategy(),
                any::<u64>(),
                0..=max_height,
                any::<u32>(),
            )
                .prop_filter_map(
                    "valid stored unspent output",
                    |(outpoint, lock, amount_zat, height, tx_index)| {
                        StoredWalletUnspentOutput::new(
                            outpoint,
                            lock,
                            amount_zat,
                            WalletStoredTransactionPosition::new(
                                outpoint.transaction_id,
                                tx_index,
                                BlockHeight::new(height),
                            ),
                        )
                        .ok()
                    },
                )
        }

        fn spent_output_strategy() -> impl Strategy<Value = StoredWalletSpentOutput> {
            (
                any::<[u8; 32]>(),
                any::<u32>(),
                any::<u32>(),
                prop_oneof![
                    Just(TransparentInputKind::Script),
                    Just(TransparentInputKind::PostQuantum),
                ],
                any::<u32>(),
            )
                .prop_map(
                    |(tx_bytes, block_height, tx_index, input_kind, input_index)| {
                        StoredWalletSpentOutput::new(
                            WalletStoredTransactionPosition::new(
                                TransactionId::from_bytes(tx_bytes),
                                tx_index,
                                BlockHeight::new(block_height),
                            ),
                            input_kind,
                            input_index,
                        )
                    },
                )
        }

        fn address_transaction_strategy() -> impl Strategy<Value = WalletAddressTransaction> {
            (
                any::<[u8; 32]>(),
                any::<u32>(),
                any::<u32>(),
                any::<[u8; 32]>(),
                any::<[u8; 32]>(),
            )
                .prop_map(|(lock_bytes, height, tx_index, tx_bytes, block_bytes)| {
                    let key = WalletAddressTransactionKey::new(
                        TransparentLockHash::from_bytes(lock_bytes),
                        BlockHeight::new(height),
                        tx_index,
                    );
                    WalletAddressTransaction::new(
                        key,
                        TransactionId::from_bytes(tx_bytes),
                        BlockHash::from_bytes(block_bytes),
                    )
                })
        }

        fn reorg_undo_strategy() -> impl Strategy<Value = WalletReorgUndo> {
            (
                1_u32..=1_000_000_u32,
                any::<[u8; 32]>(),
                any::<[u8; 32]>(),
                any::<u64>(),
                any::<[u8; 32]>(),
                any::<[u8; 32]>(),
                vec(outpoint_strategy(), 0..=4),
                vec(unspent_output_strategy(999_999), 0..=4),
                vec((any::<[u8; 32]>(), any::<u32>()), 0..=4),
            )
                .prop_map(
                    |(
                        height,
                        block_hash_bytes,
                        parent_hash_bytes,
                        before_count_raw,
                        before_digest_bytes,
                        after_digest_bytes,
                        created_raw,
                        displaced_raw,
                        addr_tx_raw,
                    )| {
                        let block_height = BlockHeight::new(height);
                        let before_count = before_count_raw % u64::MAX;
                        let created_set: BTreeSet<WalletOutpointKey> = created_raw
                            .into_iter()
                            .map(WalletOutpointKey::new)
                            .collect();
                        let mut displaced_by_key = std::collections::BTreeMap::new();
                        for output in displaced_raw {
                            let key = WalletOutpointKey::new(output.outpoint);
                            if output.created_at.block_height < block_height
                                && !created_set.contains(&key)
                            {
                                displaced_by_key.insert(key, output);
                            }
                        }
                        let addr_tx_set: BTreeSet<WalletAddressTransactionKey> = addr_tx_raw
                            .into_iter()
                            .map(|(lock_bytes, tx_index)| {
                                WalletAddressTransactionKey::new(
                                    TransparentLockHash::from_bytes(lock_bytes),
                                    block_height,
                                    tx_index,
                                )
                            })
                            .collect();
                        WalletReorgUndo {
                            block: BlockId::new(
                                block_height,
                                BlockHash::from_bytes(block_hash_bytes),
                            ),
                            parent_hash: BlockHash::from_bytes(parent_hash_bytes),
                            source_sequence_digest_before:
                                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                                    CanonicalBlockFactsSequenceDigestVersion::V1,
                                    before_count,
                                    before_digest_bytes,
                                ),
                            source_sequence_digest_after:
                                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                                    CanonicalBlockFactsSequenceDigestVersion::V1,
                                    before_count.saturating_add(1),
                                    after_digest_bytes,
                                ),
                            created_outpoints: created_set.into_iter().collect(),
                            displaced_outputs: displaced_by_key.into_values().collect(),
                            address_transaction_keys: addr_tx_set.into_iter().collect(),
                        }
                    },
                )
        }

        fn run_property<S: Strategy>(
            cases: u32,
            strategy: &S,
            check: impl Fn(S::Value) -> Result<(), WalletProjectionContractError>,
        ) -> Result<(), Box<dyn std::error::Error>> {
            let config = Config {
                cases,
                failure_persistence: None,
                ..Config::default()
            };
            let rng = TestRng::deterministic_rng(config.rng_algorithm);
            let mut runner = TestRunner::new_with_rng(config, rng);
            runner
                .run(strategy, |case| {
                    check(case).map_err(|err| TestCaseError::fail(err.to_string()))
                })
                .map_err(|err| format!("{err:?}").into())
        }

        #[test]
        fn unspent_output_round_trip_property() -> Result<(), Box<dyn std::error::Error>> {
            run_property(128, &unspent_output_strategy(u32::MAX), |row| {
                let key = WalletOutpointKey::new(row.outpoint);
                let decoded_key = WalletOutpointKey::decode(key.as_bytes())?;
                if decoded_key != key {
                    return Err(WalletProjectionContractError::DurableNonCanonicalEncoding {
                        field: "wallet outpoint key",
                    });
                }
                let encoded = row.encode_value()?;
                let decoded = StoredWalletUnspentOutput::decode_value(decoded_key, &encoded)?;
                assert_eq!(decoded, row);
                assert_eq!(decoded.encode_value()?, encoded);
                Ok(())
            })
        }

        #[test]
        fn address_unspent_output_key_round_trip_property() -> Result<(), Box<dyn std::error::Error>>
        {
            let strategy = (any::<[u8; 32]>(), any::<u32>(), outpoint_strategy()).prop_map(
                |(lock_bytes, height, outpoint)| {
                    WalletAddressUnspentOutputKey::from_parts(
                        TransparentLockHash::from_bytes(lock_bytes),
                        BlockHeight::new(height),
                        outpoint,
                    )
                },
            );
            run_property(128, &strategy, |key| {
                let decoded = WalletAddressUnspentOutputKey::decode(key.as_bytes())?;
                assert_eq!(decoded, key);
                assert_eq!(
                    WalletAddressUnspentOutputKey::from_parts(
                        decoded.lock_hash(),
                        decoded.creation_height(),
                        decoded.outpoint(),
                    ),
                    key
                );
                Ok(())
            })
        }

        #[test]
        fn spent_output_round_trip_property() -> Result<(), Box<dyn std::error::Error>> {
            run_property(128, &spent_output_strategy(), |row| {
                let encoded = row.encode_value();
                let decoded = StoredWalletSpentOutput::decode_value(&encoded)?;
                assert_eq!(decoded, row);
                assert_eq!(decoded.encode_value(), encoded);
                Ok(())
            })
        }

        #[test]
        fn address_transaction_round_trip_property() -> Result<(), Box<dyn std::error::Error>> {
            run_property(128, &address_transaction_strategy(), |row| {
                let decoded_key = WalletAddressTransactionKey::decode(row.key.as_bytes())?;
                assert_eq!(decoded_key, row.key);
                let encoded = row.encode_value();
                assert_eq!(
                    WalletAddressTransaction::decode_stored_value(decoded_key, &encoded)?,
                    row.transaction_id
                );
                let decoded = WalletAddressTransaction::decode_value_with_block_hash(
                    decoded_key,
                    &encoded,
                    row.block_hash,
                )?;
                assert_eq!(decoded, row);
                assert_eq!(decoded.encode_value(), encoded);
                Ok(())
            })
        }

        #[test]
        fn address_balance_round_trip_property() -> Result<(), Box<dyn std::error::Error>> {
            let strategy = (any::<[u8; 32]>(), any::<u64>()).prop_map(|(lock_bytes, amount)| {
                WalletAddressBalance {
                    lock_hash: TransparentLockHash::from_bytes(lock_bytes),
                    balance_zat: amount,
                }
            });
            run_property(128, &strategy, |row| {
                let key = row.encode_key();
                let encoded = row.encode_value();
                let decoded = WalletAddressBalance::decode(&key, &encoded)?;
                assert_eq!(decoded, row);
                assert_eq!(decoded.encode_key(), key);
                assert_eq!(decoded.encode_value(), encoded);
                Ok(())
            })
        }

        #[test]
        fn reorg_undo_round_trip_property() -> Result<(), Box<dyn std::error::Error>> {
            run_property(96, &reorg_undo_strategy(), |row| {
                let key = row.encode_key();
                let encoded = row.encode_value()?;
                let decoded = WalletReorgUndo::decode(&key, &encoded)?;
                assert_eq!(decoded, row);
                assert_eq!(decoded.encode_key(), key);
                assert_eq!(decoded.encode_value()?, encoded);
                Ok(())
            })
        }

        #[test]
        fn block_hash_round_trip_property() -> Result<(), Box<dyn std::error::Error>> {
            let strategy = (any::<u32>(), any::<[u8; 32]>()).prop_map(|(height, hash_bytes)| {
                WalletBlockHash::new(BlockId::new(
                    BlockHeight::new(height),
                    BlockHash::from_bytes(hash_bytes),
                ))
            });
            run_property(128, &strategy, |row| {
                let key = row.encode_key();
                let encoded = row.encode_value();
                let decoded = WalletBlockHash::decode(&key, &encoded)?;
                assert_eq!(decoded, row);
                assert_eq!(decoded.encode_key(), key);
                assert_eq!(decoded.encode_value(), encoded);
                Ok(())
            })
        }
    }
}
