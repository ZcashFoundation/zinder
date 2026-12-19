//! Canonical block facts and their durable encodings.
//!
//! A canonical writer records each block as [`CanonicalBlockFacts`], commits
//! to it with [`CanonicalBlockFactsDigest`] and to an ordered run of blocks
//! with [`CanonicalBlockFactsSequenceDigest`], and replays it to other stores
//! through [`encode_canonical_block_replay`]. [`ResolvedBlockFacts`] pairs a
//! block with the outputs its inputs spend.
//!
//! These are storage contracts between Zinder's own runtimes. The published
//! `zinder-core` crate holds the chain vocabulary they are built from.

#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error!("Zinder supports only 32-bit and 64-bit pointer-width targets.");

mod canonical_block_facts;
mod canonical_block_replay;
mod spent_output;

pub use canonical_block_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsReferenceEncoding, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockFactsSequenceLengthOverflow, CanonicalTransactionFacts, SerializedBytesDigest,
    UnsupportedCanonicalBlockFactsDigestVersion,
    UnsupportedCanonicalBlockFactsSequenceDigestVersion,
};
pub use canonical_block_replay::{
    CANONICAL_CONTRACT_IDENTITY, CanonicalBlockReplayDecodeError, CanonicalBlockReplayEncodeError,
    CanonicalBlockReplayEnvelope, CanonicalBlockReplayFormatVersion, CanonicalReplayContract,
    STORED_UNSUPPORTED_TRANSACTION_VERSION_KIND, UnsupportedCanonicalBlockReplayFormatVersion,
    ValidatedCanonicalBlockReplay, decode_canonical_block_replay,
    decode_stored_supported_transaction_version, encode_canonical_block_replay,
    encode_stored_transaction_version_kind,
};
pub use spent_output::{
    BlockSpentOutputValues, BlockSpentOutputs, BlockSpentOutputsWithinBudget, HashedSpentOutput,
    ResolvedBlockFacts, ResolvedTransactionFacts, SpentOutput, SpentOutputAlignmentError,
    SpentOutputWithinBudget, block_spent_outpoints,
};
