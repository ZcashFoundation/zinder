//! Backend-independent facts, replay records, and commitments for Zinder storage.

mod canonical_block_facts;
mod canonical_block_replay;
mod lthash16;
mod utxo_set_commitment;
pub mod wire;

pub use canonical_block_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsReferenceEncoding, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockFactsSequenceLengthOverflow, CanonicalTransactionFacts, SerializedBytesDigest,
    UnsupportedCanonicalBlockFactsDigestVersion,
    UnsupportedCanonicalBlockFactsSequenceDigestVersion,
};
pub use canonical_block_replay::{
    CanonicalBlockReplayDecodeError, CanonicalBlockReplayEncodeError, CanonicalBlockReplayEnvelope,
    CanonicalBlockReplayFormatVersion, UnsupportedCanonicalBlockReplayFormatVersion,
    ValidatedCanonicalBlockReplay, decode_canonical_block_replay, encode_canonical_block_replay,
};
pub use lthash16::{LTHASH16_EXPANSION_LEN, expand_lthash16_element};
pub use utxo_set_commitment::{
    TransparentUtxoSetCommitment, UTXO_SET_COMMITMENT_DIGEST_LEN, UTXO_SET_COMMITMENT_LEN,
    UtxoSetCommitmentScheme, UtxoSetCommitmentSchemeMismatch,
};
