//! Authenticated sequence checkpoints through settled canonical heights.
//!
//! The store persists a sequence checkpoint at the end of every sealed settled
//! segment and at the settled tip. A checkpoint through any other settled
//! height is derived from the persisted checkpoint at or below it and is
//! accepted only after the same replay reaches the next persisted checkpoint
//! unchanged, so every returned checkpoint is a prefix of a persisted one.

use zinder_core::{
    BlockHeight, BlockId, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceDigestVersion,
};

use super::{
    CanonicalSequenceCheckpoint, CanonicalStoreError, CanonicalStoreReadyEvidence,
    block_replay::read_persisted_replay,
    replay_tail::authenticate_next_replay,
    settled_segments::{
        layout::SettledSegmentIndexEntry, sealer::DEFAULT_SETTLED_SEGMENT_BLOCKS,
        store_access::SegmentStoreContext,
    },
};

/// Most replay rows read to bracket one settled height between persisted
/// checkpoints: one full segment below the settled tip and one full segment
/// of unsealed settled rows.
const MAX_SETTLED_PREFIX_BRACKET_BLOCKS: u32 = DEFAULT_SETTLED_SEGMENT_BLOCKS * 2;

/// Returns the authenticated sequence checkpoint through settled `height`.
pub(super) fn settled_prefix_checkpoint(
    ctx: SegmentStoreContext<'_>,
    sealed_segments: &[SettledSegmentIndexEntry],
    ready: &CanonicalStoreReadyEvidence,
    height: BlockHeight,
) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
    let settled = ready.sequence_checkpoint;
    let first_retained = ready.first_retained_block;
    if height < first_retained.height || height > settled.through().height {
        return Err(CanonicalStoreError::SettledPrefixUnavailable {
            height,
            first_retained_height: first_retained.height,
            settled_tip_height: settled.through().height,
        });
    }
    if height == settled.through().height {
        return Ok(settled);
    }
    let segments_through_height =
        sealed_segments.partition_point(|entry| entry.end_block.height <= height);
    let lower = segments_through_height
        .checked_sub(1)
        .and_then(|index| sealed_segments.get(index))
        .map(|entry| entry.end_sequence_checkpoint);
    if let Some(lower) = lower
        && lower.through().height == height
    {
        return Ok(lower);
    }
    let upper = sealed_segments
        .get(segments_through_height)
        .map_or(settled, |entry| entry.end_sequence_checkpoint);
    if upper.through().height <= height || upper.through().height > settled.through().height {
        return Err(CanonicalStoreError::block_replay_sequence(
            "settled segment index does not bracket the requested settled height",
        ));
    }
    let mut cursor = match lower {
        Some(lower) => lower,
        None => first_retained_checkpoint(ctx, first_retained)?,
    };
    let bracket_blocks = upper
        .through()
        .height
        .value()
        .saturating_sub(cursor.through().height.value());
    if bracket_blocks > MAX_SETTLED_PREFIX_BRACKET_BLOCKS {
        return Err(CanonicalStoreError::block_replay_sequence(format!(
            "settled height {} lies {bracket_blocks} blocks from a persisted checkpoint; maximum is {MAX_SETTLED_PREFIX_BRACKET_BLOCKS}",
            height.value()
        )));
    }
    let mut at_height = (cursor.through().height == height).then_some(cursor);
    while let Some(next) = cursor
        .through()
        .height
        .next()
        .filter(|next| *next <= upper.through().height)
    {
        cursor = authenticate_next_replay(ctx, cursor, next)?;
        if next == height {
            at_height = Some(cursor);
        }
    }
    if cursor != upper {
        return Err(CanonicalStoreError::block_replay_sequence(format!(
            "replay from settled height {} does not reach the persisted checkpoint at {}",
            height.value(),
            upper.through().height.value()
        )));
    }
    at_height.ok_or_else(|| {
        CanonicalStoreError::block_replay_sequence("settled height was not replayed")
    })
}

/// Returns the checkpoint through the first retained block alone.
fn first_retained_checkpoint(
    ctx: SegmentStoreContext<'_>,
    first_retained: BlockId,
) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
    let persisted = read_persisted_replay(ctx, first_retained.height)?;
    if persisted.replay.facts().block_header.block_hash != first_retained.hash {
        return Err(CanonicalStoreError::block_replay_sequence(
            "first retained replay row differs from READY",
        ));
    }
    let mut digest_builder =
        CanonicalBlockFactsSequenceDigestBuilder::new(CanonicalBlockFactsSequenceDigestVersion::V1);
    digest_builder
        .try_append(persisted.replay.reference_digest())
        .map_err(|source| CanonicalStoreError::block_replay_sequence(source.to_string()))?;
    Ok(CanonicalSequenceCheckpoint::from_admitted_parts(
        first_retained,
        1,
        digest_builder.finish(),
        persisted.logical_replay_bytes,
    ))
}
