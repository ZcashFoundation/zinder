//! The decoder of record for serialized consensus blocks and transactions.
//!
//! Indexer components read consensus bytes here. A wallet can also check
//! v4 transaction bytes after proving their inclusion in a block.
//!
//! # Decoding
//!
//! `zebra-chain` decodes every transaction version, 1 through 7, and its
//! transaction type wraps the `zcash_primitives` parser. Version 7 follows
//! ZIP 248 with version group ID `0x8787A320`, post-quantum transparent input
//! and output lists, and ZIP 233 NSM value pool deltas (bundle type 6).
//!
//! The decoder adds the checks `zebra-chain` leaves to Zebra's verifier. A
//! transaction is read no further than `MAX_BLOCK_BYTES`, and a refusal is
//! classified from those bytes alone, so a block or transaction longer than
//! that is malformed whatever its first bytes name; only a coinbase
//! transaction may spend the null outpoint, and its input script must encode
//! a block height; and a version 7 transaction must pass the ZIP 248 rules it
//! decides by itself, such as the sign of its fee and the balance of its
//! value pool deltas.
//!
//! `zebra-chain` reports a refusal as text. When it refuses a version 7
//! transaction, the decoder rereads the bytes with the ZIP 248 byte layer to
//! tell an unknown consensus branch, bundle type, bundle variant, or
//! post-quantum scheme apart from malformed bytes.
//!
//! Callers receive Zinder values only: [`DecodedBlock`],
//! [`DecodedBlockHeader`], and [`DecodedTransaction`] keep the library value
//! private and answer with `zinder-core` types. [`DecodeError`] tells a
//! malformed encoding apart from a transaction format, consensus branch,
//! bundle type, or bundle variant this build does not decode.
//!
//! # Version 7 facts
//!
//! A version 7 transaction reports facts that earlier versions do not have:
//!
//! - Its post-quantum transparent outputs follow its script outputs in one
//!   output index space, so the `j`-th post-quantum output of a transaction
//!   with `n` script outputs has index `n + j`.
//! - Its post-quantum inputs spend outpoints, and
//!   [`TransactionPublicFactSet::post_quantum_inputs`] lists them apart from
//!   the script inputs.
//! - Its fee is the negated value of its fee bundle, which
//!   `TransactionPublicFacts::explicit_fee_zat` carries.
//! - Any ZIP 233 NSM removal (bundle type 6) is the negated value of its NSM
//!   value pool delta, which `TransactionPublicFacts::zip233_amount_zat`
//!   carries.
//! - A coinbase states its height and its lockbox deposits in its coinbase
//!   bundle.
//! - Its transparent bundle encodes a lock time only when it has a script or
//!   post-quantum transparent input.
//!
//! Compact transaction data lists post-quantum inputs and outputs apart from
//! the script ones.
//!
//! [`decode_block`] checks the block's transaction IDs against its header
//! Merkle root before it returns, so every decoded block a caller holds
//! commits to the transactions it lists.

mod block;
mod compact_openings;
mod error;
mod transaction;
mod v7_refusal;

#[cfg(test)]
mod nu8_tests;

pub use block::{
    DecodedBlock, DecodedBlockHeader, decode_block, decode_block_header,
    decode_block_without_merkle_check, transaction_merkle_root,
};
pub use compact_openings::compact_transaction_openings;
pub use error::{
    DecodeError, NewerProtocol, admits_transaction_version, decodes_consensus_branch,
    post_quantum_activation_height,
};
pub use transaction::{
    DecodedTransaction, TransactionPublicFactSet, decode_transaction, decode_transaction_prefix,
};
