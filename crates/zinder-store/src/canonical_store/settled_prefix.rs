//! Authenticated sequence checkpoints through settled canonical heights.
//!
//! The store persists a sequence checkpoint at the end of every sealed settled
//! segment and at the settled tip. The settled-tip checkpoint is the store's
//! admitted READY evidence. Every other result, including a segment's own end
//! checkpoint, is accepted only after the persisted rows replay from the
//! checkpoint below it to the checkpoint at or above it unchanged, so a
//! segment checkpoint that disagrees with its rows is never returned.

use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{BlockHeight, BlockHeightRange, BlockId};

use super::{
    CanonicalSequenceCheckpoint, CanonicalStoreError, CanonicalStoreReadyEvidence,
    block_replay::{PersistedReplayStep, read_persisted_replay},
    replay_tail::extend_checkpoint,
    settled_segments::{
        layout::SettledSegmentIndexEntry,
        sealer::DEFAULT_SETTLED_SEGMENT_BLOCKS,
        store_access::{
            SegmentStoreContext, open_replay_supplement_reader,
            reconstruct_replay_range_from_segment, replay_step_from_validated,
        },
    },
};

/// Most replay rows read to bracket one settled height between persisted
/// checkpoints: one full segment below the settled tip and one full segment
/// of unsealed settled rows.
const MAX_SETTLED_PREFIX_BRACKET_BLOCKS: u32 = DEFAULT_SETTLED_SEGMENT_BLOCKS * 2;

/// Sealed rows reconstructed per supplement read, so one compressed chunk is
/// decompressed once for the whole batch rather than once per height.
const SETTLED_PREFIX_BATCH_BLOCKS: u32 = 256;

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
    let segments_below = sealed_segments.partition_point(|entry| entry.end_block.height < height);
    let lower = segments_below
        .checked_sub(1)
        .and_then(|index| sealed_segments.get(index))
        .map(|entry| entry.end_sequence_checkpoint);
    let upper = sealed_segments
        .get(segments_below)
        .map_or(settled, |entry| entry.end_sequence_checkpoint);
    if upper.through().height < height || upper.through().height > settled.through().height {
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
    if let Some(first) = cursor.through().height.next()
        && first <= upper.through().height
    {
        visit_persisted_replay_steps(
            ctx,
            BlockHeightRange::inclusive(first, upper.through().height),
            |step_height, step| {
                cursor = extend_checkpoint(cursor, step_height, &step)?;
                if step_height == height {
                    at_height = Some(cursor);
                }
                Ok(())
            },
        )?;
    }
    if cursor != upper {
        return Err(CanonicalStoreError::block_replay_sequence(format!(
            "replay through settled height {} does not reach the persisted checkpoint at {}",
            height.value(),
            upper.through().height.value()
        )));
    }
    at_height.ok_or_else(|| {
        CanonicalStoreError::block_replay_sequence("settled height was not replayed")
    })
}

/// Visits the persisted replay step of every height in `range`, in order.
///
/// Sealed heights are reconstructed in batches from their segment, and
/// live-tail heights are read one row at a time.
fn visit_persisted_replay_steps(
    ctx: SegmentStoreContext<'_>,
    range: BlockHeightRange,
    mut visit: impl FnMut(BlockHeight, PersistedReplayStep) -> Result<(), CanonicalStoreError>,
) -> Result<(), CanonicalStoreError> {
    let mut next = Some(range.start);
    while let Some(start) = next.filter(|height| *height <= range.end) {
        ctx.check_snapshot_expired()?;
        let Some(entry) = ctx.resolve_settled_segment_for_height(start)? else {
            visit(start, read_persisted_replay(ctx, start)?)?;
            next = start.next();
            continue;
        };
        let batch_end = BlockHeight::new(
            start
                .value()
                .saturating_add(SETTLED_PREFIX_BATCH_BLOCKS - 1)
                .min(entry.end_block.height.value())
                .min(range.end.value()),
        );
        let supplement = open_replay_supplement_reader(ctx, &entry)?;
        let rows = reconstruct_replay_range_from_segment(
            ctx,
            &supplement,
            BlockHeightRange::inclusive(start, batch_end),
        )?;
        let mut expected = Some(start);
        for (row_height, replay) in rows {
            ctx.check_snapshot_expired()?;
            if Some(row_height) != expected {
                return Err(CanonicalStoreError::block_replay_sequence(format!(
                    "settled segment batch skipped to height {}",
                    row_height.value()
                )));
            }
            visit(row_height, replay_step_from_validated(replay)?)?;
            expected = row_height.next();
        }
        if expected != batch_end.next() {
            return Err(CanonicalStoreError::block_replay_sequence(
                "settled segment batch ended before its requested range",
            ));
        }
        next = batch_end.next();
    }
    Ok(())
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
