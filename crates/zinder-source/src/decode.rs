//! The decoder of record for serialized consensus blocks and transactions.
//!
//! Every Zinder component that reads facts out of raw block or transaction
//! bytes calls this module, and no other production code decodes them.
//!
//! # Backend selection
//!
//! The module decodes each transaction with one of two libraries, chosen from
//! the transaction header alone:
//!
//! - A version 7 transaction goes to the published librustzcash NU8
//!   pre-release (`zcash_primitives =0.32.0-pre.0`), which decodes ZIP 248
//!   with version group ID `0x8787A320`, post-quantum transparent input and
//!   output lists, and ZIP 233 NSM value pool deltas (bundle type 6). Version
//!   7 under any other version group ID is refused as a newer protocol.
//! - A version 5 or 6 transaction goes to the NU8 pre-release decoder when it
//!   names a consensus branch that `zcash_protocol =0.12.0-pre.0` knows and
//!   the `zebra-chain`-aligned `zcash_protocol` does not, such as NU8.
//! - Every other transaction goes to `zebra-chain`, whose transaction type
//!   wraps the `zcash_primitives` parser.
//!
//! Both libraries read the same version 5 and 6 bytes to the same facts, so
//! the rule changes only which library can decode a transaction, never what a
//! decoded transaction reports.
//!
//! Both backends apply the same checks. A transaction is read no further than
//! `MAX_BLOCK_BYTES`, and a refusal is classified from those bytes alone, so
//! a block or transaction longer than that is malformed whatever its first
//! bytes name; only a coinbase transaction may spend the null
//! outpoint, and its input script must encode a block height; and a version
//! 7 transaction must pass the ZIP 248 rules it decides by itself, such as
//! the sign of its fee and the balance of its value pool deltas.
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
//!
//! Compact transaction data omits post-quantum inputs and outputs, because
//! the lightwalletd protocol has no field for them.
//!
//! [`decode_block`] checks the block's transaction IDs against its header
//! Merkle root before it returns, so every decoded block a caller holds
//! commits to the transactions it lists.

mod block;
mod error;
mod nu8;
mod transaction;

pub use block::{
    DecodedBlock, DecodedBlockHeader, decode_block, decode_block_header,
    decode_block_without_merkle_check, transaction_merkle_root,
};
pub use error::{DecodeError, NewerProtocol, admits_transaction_version, decodes_consensus_branch};
pub use transaction::{
    DecodedTransaction, TransactionPublicFactSet, decode_transaction, decode_transaction_prefix,
};
