//! Canonical writer fence wire mapping.
//!
//! `CanonicalControl.WriterStatus` publishes the writer's visible canonical
//! fence as one [`CanonicalWriterFence`] message. Every party that encodes or
//! attests a fence builds the message here, so the writer's emission and each
//! reader's expected fence agree field for field.

use zinder_core::{BlockId, ChainEpochId, wire::encode_internal_block_hash};

use crate::v1::ingest::CanonicalWriterFence;

/// Encodes one canonical fence as its private control-plane message.
///
/// The visible tip hash uses internal byte order. `canonical_sequence_digest`
/// is the writer's digest over the ordered facts of its visible blocks, and
/// `visible_block_count` is the number of blocks that digest commits to.
#[must_use]
pub fn canonical_writer_fence_message(
    chain_epoch_id: ChainEpochId,
    event_sequence: u64,
    visible_tip: BlockId,
    canonical_sequence_digest: [u8; 32],
    visible_block_count: u64,
) -> CanonicalWriterFence {
    CanonicalWriterFence {
        chain_epoch_id: chain_epoch_id.value(),
        event_sequence,
        visible_tip_height: visible_tip.height.value(),
        visible_tip_hash: encode_internal_block_hash(visible_tip.hash).to_vec(),
        canonical_sequence_digest: canonical_sequence_digest.to_vec(),
        visible_block_count,
    }
}
