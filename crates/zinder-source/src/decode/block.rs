//! Decoded blocks, their headers, and the header Merkle-root check.

use std::{
    collections::HashSet,
    io::{Cursor, Read as _},
    sync::Arc,
};

use zebra_chain::{
    block::{Hash as ZebraBlockHash, Header as ZebraBlockHeader, MAX_BLOCK_BYTES, merkle::Root},
    serialization::{
        CompactSizeMessage, SerializationError, TrustedPreallocate as _, ZcashDeserialize as _,
        ZcashDeserializeInto as _, ZcashSerialize as _,
    },
    transaction::{Hash as ZebraTransactionHash, Transaction as ZebraTransaction},
};
use zinder_core::{
    BlockHash, BlockHeader, BlockHeaderArtifact, BlockHeight, BlockId, TransactionId,
    wire::encode_internal_transaction_id,
};

use super::{
    DecodeError, DecodedTransaction,
    transaction::{LibraryTransaction, read_library_transaction, within_block_byte_limit},
};

/// One block the decoder accepted, with each transaction and the bytes it
/// occupies.
#[derive(Clone, Debug)]
pub struct DecodedBlock {
    header: DecodedBlockHeader,
    transactions: Vec<DecodedTransaction>,
}

impl DecodedBlock {
    /// Returns the block header.
    #[must_use]
    pub const fn header(&self) -> &DecodedBlockHeader {
        &self.header
    }

    /// Returns the transactions in block order.
    ///
    /// Each transaction's [`DecodedTransaction::byte_range`] locates its
    /// bytes in the decoded block bytes, and the ranges tile every byte after
    /// the header and the transaction count.
    #[must_use]
    pub fn transactions(&self) -> &[DecodedTransaction] {
        &self.transactions
    }

    /// Returns the height the coinbase transaction encodes, or `None` when
    /// the block has no transaction or its first transaction is not a
    /// coinbase.
    #[must_use]
    pub fn coinbase_height(&self) -> Option<BlockHeight> {
        self.transactions
            .first()
            .and_then(DecodedTransaction::coinbase_height)
    }
}

/// A decoded block header.
#[derive(Clone, Debug)]
pub struct DecodedBlockHeader {
    header: Arc<ZebraBlockHeader>,
    block_hash: BlockHash,
}

impl DecodedBlockHeader {
    fn new(header: Arc<ZebraBlockHeader>) -> Self {
        let block_hash = BlockHash::from_bytes(header.hash().0);
        Self { header, block_hash }
    }

    /// Returns the block hash: the double SHA-256 of the serialized header.
    #[must_use]
    pub const fn block_hash(&self) -> BlockHash {
        self.block_hash
    }

    /// Returns the hash of the parent block.
    #[must_use]
    pub fn previous_block_hash(&self) -> BlockHash {
        BlockHash::from_bytes(self.header.previous_block_hash.0)
    }

    /// Returns the transaction Merkle root the header commits to, in internal
    /// byte order.
    #[must_use]
    pub fn merkle_root(&self) -> [u8; 32] {
        self.header.merkle_root.0
    }

    /// Returns the header's block commitments field.
    #[must_use]
    pub fn block_commitments(&self) -> [u8; 32] {
        *self.header.commitment_bytes
    }

    /// Returns the block time in Unix seconds.
    #[must_use]
    pub fn time(&self) -> i64 {
        self.header.time.timestamp()
    }

    /// Returns the compact difficulty target (`nBits`).
    #[must_use]
    pub fn bits(&self) -> u32 {
        u32::from_be_bytes(self.header.difficulty_threshold.bytes_in_display_order())
    }

    /// Returns the Equihash nonce.
    #[must_use]
    pub fn nonce(&self) -> [u8; 32] {
        *self.header.nonce
    }

    /// Returns the block version.
    #[must_use]
    pub fn version(&self) -> u32 {
        self.header.version
    }

    /// Returns the header as the block-header read model at `height`.
    #[must_use]
    pub fn block_header(&self, height: BlockHeight) -> BlockHeader {
        BlockHeader::new(
            BlockId::new(height, self.block_hash),
            self.previous_block_hash(),
            self.merkle_root(),
            self.block_commitments(),
            self.time(),
            self.bits(),
            self.nonce(),
            self.version(),
        )
    }

    /// Returns the header as the canonical header artifact of a block at
    /// `height` that occupies `block_size_bytes`.
    #[must_use]
    pub fn block_header_artifact(
        &self,
        height: BlockHeight,
        block_size_bytes: u64,
    ) -> BlockHeaderArtifact {
        BlockHeaderArtifact::new(
            height,
            self.block_hash,
            self.previous_block_hash(),
            self.merkle_root(),
            self.block_commitments(),
            self.time(),
            self.bits(),
            self.nonce(),
            self.version(),
            block_size_bytes,
        )
    }

    /// Returns the hash this header would have if it linked to
    /// `previous_block_hash` and committed to `merkle_root`, every other
    /// field unchanged.
    #[must_use]
    pub fn relinked_hash(
        &self,
        previous_block_hash: BlockHash,
        merkle_root: [u8; 32],
    ) -> BlockHash {
        let mut header = *self.header;
        header.previous_block_hash = ZebraBlockHash(previous_block_hash.as_bytes());
        header.merkle_root = Root(merkle_root);
        BlockHash::from_bytes(header.hash().0)
    }
}

/// Decodes exactly one serialized block and checks its transaction IDs
/// against the header Merkle root.
///
/// The decode applies the consensus size limits: at most the maximum block
/// size, a transaction count within the allocation limit, and transactions
/// that average at least the smallest transparent transaction size.
///
/// # Errors
///
/// Returns [`DecodeError::TrailingBytes`] when bytes follow the block,
/// [`DecodeError::MissingCoinbase`] for a block without transactions,
/// [`DecodeError::TransactionMerkleRootMismatch`] or
/// [`DecodeError::DuplicateTransactionId`] when the transactions do not match
/// the header, and the variant that names the failure when the bytes do not
/// decode. The refusal of bytes longer than `MAX_BLOCK_BYTES` never names a
/// newer protocol.
pub fn decode_block(raw_block_bytes: &[u8]) -> Result<DecodedBlock, DecodeError> {
    let block = decode_block_without_merkle_check(raw_block_bytes)?;
    verify_transaction_merkle_root(&block.header.header, &block.transactions)?;
    Ok(block)
}

/// Decodes exactly one serialized block without checking its transactions
/// against its header.
///
/// Only a test-fixture server that accepts hand-built blocks, whose header
/// Merkle root need not match their transactions, uses this. Every other
/// caller uses [`decode_block`].
///
/// # Errors
///
/// Returns [`DecodeError::TrailingBytes`] when bytes follow the block, and
/// the variant that names the failure when the bytes do not decode. The
/// refusal of bytes longer than `MAX_BLOCK_BYTES` never names a newer
/// protocol.
pub fn decode_block_without_merkle_check(
    raw_block_bytes: &[u8],
) -> Result<DecodedBlock, DecodeError> {
    let parsed = parse_block(raw_block_bytes)?;
    decoded_block_from_parts(parsed, raw_block_bytes.len())
}

/// Decodes only the header prefix of serialized block bytes.
///
/// The transactions after the header are not read, so a caller that needs
/// only the header avoids decoding every transaction.
///
/// # Errors
///
/// Returns [`DecodeError::Malformed`] when the header prefix does not decode.
pub fn decode_block_header(raw_block_bytes: &[u8]) -> Result<DecodedBlockHeader, DecodeError> {
    let mut cursor = Cursor::new(raw_block_bytes);
    let header = ZebraBlockHeader::zcash_deserialize(&mut cursor).map_err(malformed)?;
    Ok(DecodedBlockHeader::new(Arc::new(header)))
}

/// Returns the Merkle root of `transaction_ids` in block order, in internal
/// byte order, or `None` for an empty list.
#[must_use]
pub fn transaction_merkle_root(
    transaction_ids: impl IntoIterator<Item = TransactionId>,
) -> Option<[u8; 32]> {
    let hashes = transaction_ids
        .into_iter()
        .map(|transaction_id| ZebraTransactionHash(encode_internal_transaction_id(transaction_id)))
        .collect::<Vec<_>>();
    if hashes.is_empty() {
        return None;
    }
    Some(hashes.into_iter().collect::<Root>().0)
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "`map_err` hands the library error over by value"
)]
fn malformed(error: SerializationError) -> DecodeError {
    DecodeError::Malformed {
        reason: error.to_string(),
    }
}

/// A parsed block with the byte range of each of its transactions.
struct ParsedBlock {
    header: Arc<ZebraBlockHeader>,
    transactions: Vec<LibraryTransaction>,
    transaction_layout: TransactionByteLayout,
}

/// Where each transaction's bytes sit in the block.
///
/// The block parse records these as it consumes the bytes, so a slice is
/// exactly the bytes the parser read for its transaction.
struct TransactionByteLayout {
    /// Bytes before the first transaction: the header and transaction count.
    first_transaction_offset: usize,
    /// Bytes the parser consumed for each transaction, in block order.
    transaction_sizes: Vec<usize>,
}

/// Parses the block as `zebra_chain`'s `Block` deserializer does, recording
/// how many bytes each transaction consumed.
///
/// The limits match `Block::zcash_deserialize` in zebra-chain 16: at most
/// `MAX_BLOCK_BYTES`, a transaction count within `max_allocation`, and
/// transactions that together take at least the smallest valid size of each.
/// Each transaction goes through the deserializer of the backend its header
/// selects, and that deserializer's checks. The smallest valid size is
/// `MIN_TRANSPARENT_TX_SIZE` for the versions `zebra-chain` decodes, and one
/// byte less for version 7, a size only a coinbase transaction reaches. A
/// block has one coinbase transaction, so the count limit `zebra-chain`
/// derives from `MIN_TRANSPARENT_TX_SIZE` still holds.
fn parse_block(raw_block_bytes: &[u8]) -> Result<ParsedBlock, DecodeError> {
    let source_byte_count = raw_block_bytes.len();
    let mut reader = Cursor::new(raw_block_bytes).take(MAX_BLOCK_BYTES);
    let header: Arc<ZebraBlockHeader> =
        (&mut reader).zcash_deserialize_into().map_err(malformed)?;
    let transaction_count: CompactSizeMessage =
        (&mut reader).zcash_deserialize_into().map_err(malformed)?;
    let transaction_count = u64::try_from(usize::from(transaction_count)).map_err(|_| {
        malformed(SerializationError::Parse(
            "transaction count doesn't fit in a u64",
        ))
    })?;
    if transaction_count > ZebraTransaction::max_allocation() {
        return Err(malformed(SerializationError::Parse(
            "Vector longer than max_allocation",
        )));
    }

    // A refused transaction is classified from the bytes the limited reader
    // can reach, so one cut off by the block byte limit is malformed whatever
    // the bytes past the limit name.
    let readable_bytes = within_block_byte_limit(raw_block_bytes);
    let remaining_at_first_transaction = reader.limit();
    let first_transaction_offset = bytes_consumed(&reader);
    let mut transactions = Vec::new();
    let mut transaction_sizes = Vec::new();
    let mut minimum_byte_count = 0_u64;
    for _ in 0..transaction_count {
        let remaining_before_transaction = reader.limit();
        let transaction_offset = bytes_consumed(&reader);
        let transaction = read_library_transaction(
            &mut reader,
            readable_bytes.get(transaction_offset..).unwrap_or_default(),
        )
        .map_err(|error| error.for_input_of_length(source_byte_count))?;
        let transaction_size =
            usize::try_from(remaining_before_transaction - reader.limit()).unwrap_or(usize::MAX);
        if let LibraryTransaction::Zebra(zebra_transaction) = &transaction {
            debug_assert_eq!(
                zebra_transaction.zcash_serialized_size(),
                transaction_size,
                "a transaction's parsed byte count must equal its serialized size",
            );
        }
        minimum_byte_count += transaction.minimum_serialized_size();
        transactions.push(transaction);
        transaction_sizes.push(transaction_size);
        if remaining_at_first_transaction - reader.limit() < minimum_byte_count {
            return Err(malformed(SerializationError::Parse(
                "block transactions are smaller than the smallest valid transaction",
            )));
        }
    }

    let consumed_byte_count = bytes_consumed(&reader);
    if consumed_byte_count != source_byte_count {
        return Err(DecodeError::TrailingBytes {
            consumed_byte_count,
            total_byte_count: source_byte_count,
        });
    }
    Ok(ParsedBlock {
        header,
        transactions,
        transaction_layout: TransactionByteLayout {
            first_transaction_offset,
            transaction_sizes,
        },
    })
}

/// Bytes a `MAX_BLOCK_BYTES`-limited reader has consumed so far.
fn bytes_consumed<R>(reader: &std::io::Take<R>) -> usize {
    usize::try_from(MAX_BLOCK_BYTES - reader.limit()).unwrap_or(usize::MAX)
}

fn decoded_block_from_parts(
    parsed: ParsedBlock,
    block_byte_count: usize,
) -> Result<DecodedBlock, DecodeError> {
    let ParsedBlock {
        header,
        transactions,
        transaction_layout,
    } = parsed;
    validate_transaction_byte_layout(&transaction_layout, transactions.len(), block_byte_count)?;
    let mut transaction_start = transaction_layout.first_transaction_offset;
    let transactions = transactions
        .into_iter()
        .zip(transaction_layout.transaction_sizes)
        .map(|(transaction, transaction_size)| {
            let transaction_end = transaction_start + transaction_size;
            let decoded = DecodedTransaction::new(transaction, transaction_start..transaction_end);
            transaction_start = transaction_end;
            decoded
        })
        .collect();
    Ok(DecodedBlock {
        header: DecodedBlockHeader::new(header),
        transactions,
    })
}

/// Checks that the recorded transaction byte ranges tile the block's
/// transaction region: one range per parsed transaction, starting right
/// after the transaction count and ending at the last block byte.
fn validate_transaction_byte_layout(
    transaction_layout: &TransactionByteLayout,
    parsed_transaction_count: usize,
    block_byte_count: usize,
) -> Result<(), DecodeError> {
    let layout_mismatch = || DecodeError::Malformed {
        reason: format!(
            "parsed transaction byte ranges do not tile the {block_byte_count}-byte block"
        ),
    };
    if transaction_layout.transaction_sizes.len() != parsed_transaction_count {
        return Err(layout_mismatch());
    }
    let transaction_region_end = transaction_layout
        .transaction_sizes
        .iter()
        .try_fold(transaction_layout.first_transaction_offset, |end, size| {
            end.checked_add(*size)
        });
    if transaction_region_end != Some(block_byte_count) {
        return Err(layout_mismatch());
    }
    Ok(())
}

/// Checks that the block's transaction IDs hash to its header Merkle root.
///
/// For version 5 and later transactions the root commits to the transaction
/// ID, which excludes authorizing data (ZIP-244). The Bitcoin-inherited tree
/// pairs an unpaired last node with itself, so repeating trailing
/// transactions can keep the root (CVE-2012-2459). Like Zebra's block
/// verifier, the check therefore also rejects a repeated transaction ID.
fn verify_transaction_merkle_root(
    header: &ZebraBlockHeader,
    transactions: &[DecodedTransaction],
) -> Result<(), DecodeError> {
    // zebra-chain's root computation indexes the first leaf.
    if transactions.is_empty() {
        return Err(DecodeError::MissingCoinbase);
    }
    let computed: Root = transactions
        .iter()
        .map(|transaction| {
            ZebraTransactionHash(encode_internal_transaction_id(transaction.transaction_id()))
        })
        .collect();
    if computed != header.merkle_root {
        return Err(DecodeError::TransactionMerkleRootMismatch {
            header: header.merkle_root.0,
            computed: computed.0,
        });
    }

    let mut transaction_ids = HashSet::with_capacity(transactions.len());
    for transaction in transactions {
        let transaction_id = transaction.transaction_id();
        if !transaction_ids.insert(transaction_id) {
            return Err(DecodeError::DuplicateTransactionId { transaction_id });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "block_tests.rs"]
mod tests;
