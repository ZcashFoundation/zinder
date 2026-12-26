//! RocksDB-to-settled-segments bridge.
//!
//! Provides `O(log N)` settled routing, split reads, lazy per-module opening,
//! grouped single-decompression raw-tx reads, live-tail conversion, consensus
//! tail-slicing, and segment manifest sync.

use std::{borrow::Cow, collections::BTreeMap, path::Path, sync::Arc};

use rust_rocksdb::{BoundColumnFamily, DB, DBPinnableSlice, Direction, IteratorMode, ReadOptions};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    SerializedBytesDigest, ValidatedCanonicalBlockReplay, encode_canonical_block_replay,
};
use zinder_core::{
    BlockBlobArtifact, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
    ChainTipMetadata, CompactBlock, Network, TransactionBlobArtifact,
    wire::{decode_height_key_ascending, decode_internal_block_hash, encode_height_key_ascending},
};

use crate::{
    ArtifactFamily, HeightOrder, RawBlobRetention,
    settled_raw_block_segment::{
        RawBlockSegmentIdentity, RawBlockTransactionSlice, SettledRawBlockSegmentError,
        SettledRawBlockSegmentReader,
    },
    settled_shielded_segment::{SettledShieldedSegmentError, SettledShieldedSegmentReader},
    settled_supplement_segment::{
        BlockSupplementRecord, SettledSupplementSegmentError, SettledSupplementSegmentReader,
        reconstruct_canonical_block_facts, reconstruct_compact_block_artifact,
    },
};

use super::super::live_tail::{LiveTailBlockRecord, LiveTailEncodeOptions, LiveTailRawBlock};
use super::super::{
    CanonicalStoreError, CanonicalStoredData, CanonicalStoredSet,
    block_load::{BLOCK_HEADER_VALUE_LEN, CanonicalBuildBlock},
    block_replay::PersistedReplayStep,
    reader::LocatedTransactionBlob,
    rocksdb::{
        BLOCK_HEADER_COLUMN_FAMILY, LIVE_TAIL_BLOCK_COLUMN_FAMILY,
        LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY, SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY,
        SETTLED_SEGMENT_INDEX_COLUMN_FAMILY,
    },
};
use super::{
    ByteReader, SettledSegmentsError,
    cache::SettledSegmentReaderCache,
    index_coverage::require_segment_files_indexed,
    layout::{
        CanonicalSegmentsManifest, SettledSegmentIndexEntry, SettledSegmentModules,
        decode_raw_block_index_entry_v1, decode_raw_block_index_entry_v1_unvalidated,
        read_segments_manifest, validate_contiguous_index_entries,
        validate_contiguous_raw_block_entries, write_segments_manifest_atomic,
    },
    snapshot::verify_pinned_segments_into_cache,
};

/// Shared shielded and optional supplement readers for compact-block reconstruction.
#[derive(Clone)]
pub(in crate::canonical_store) struct SegmentReplayReaders {
    /// Authenticated `ZSHRNG01` shielded segment reader.
    pub(in crate::canonical_store) shielded: Arc<SettledShieldedSegmentReader>,
    /// Authenticated `ZSTSUP01` supplement reader when enabled for this segment.
    pub(in crate::canonical_store) supplement: Option<Arc<SettledSupplementSegmentReader>>,
}

/// Borrowed store handles for settled/live-tail routing without exceeding clippy argument limits.
#[derive(Clone, Copy)]
pub(in crate::canonical_store) struct SegmentStoreContext<'a> {
    pub(in crate::canonical_store) db: &'a DB,
    pub(in crate::canonical_store) segment_cache: Option<&'a SettledSegmentReaderCache>,
    pub(in crate::canonical_store) sealed_segments: Option<&'a [SettledSegmentIndexEntry]>,
    pub(in crate::canonical_store) sealed_raw_block_segments: Option<&'a [RawBlockSegmentIdentity]>,
    pub(in crate::canonical_store) snapshot: Option<&'a dyn crate::kv::SnapshotReadContext>,
}

impl<'a> SegmentStoreContext<'a> {
    #[must_use]
    pub(in crate::canonical_store) fn bind_read_options(
        &self,
        options: ReadOptions,
    ) -> ReadOptions {
        match self.snapshot {
            Some(snap) => snap.bind_read_options(options),
            None => options,
        }
    }

    #[must_use]
    pub(in crate::canonical_store) fn cached_read_options(&self) -> ReadOptions {
        self.bind_read_options(cached_read_options())
    }

    #[must_use]
    pub(in crate::canonical_store) fn uncached_read_options(&self) -> ReadOptions {
        self.bind_read_options(uncached_read_options())
    }

    pub(in crate::canonical_store) fn resolve_settled_segment_for_height(
        &self,
        height: BlockHeight,
    ) -> Result<Option<Cow<'a, SettledSegmentIndexEntry>>, CanonicalStoreError> {
        if let Some(entries) = self.sealed_segments {
            return Ok(find_sealed_segment_in_slice(entries, height).map(Cow::Borrowed));
        }
        Ok(find_settled_segment_for_height_opt(self.db, height, self.snapshot)?.map(Cow::Owned))
    }

    pub(in crate::canonical_store) fn resolve_settled_raw_block_segment_for_height(
        &self,
        height: BlockHeight,
    ) -> Result<Option<RawBlockSegmentIdentity>, CanonicalStoreError> {
        if let Some(entries) = self.sealed_raw_block_segments {
            return Ok(find_sealed_raw_block_segment_in_slice(entries, height).copied());
        }
        find_settled_raw_block_segment_for_height_opt(self.db, height, self.snapshot)
    }

    pub(in crate::canonical_store) fn check_snapshot_expired(
        &self,
    ) -> Result<(), CanonicalStoreError> {
        let Some(snap) = self.snapshot else {
            return Ok(());
        };
        snap.check_expired()
            .map_err(|elapsed| CanonicalStoreError::SnapshotExpired {
                max_lifetime: snap.max_lifetime(),
                elapsed,
            })
    }
}

/// Binary-searches `entries` in `O(log N)` for the contiguous settled segment covering `height`.
#[must_use]
pub(in crate::canonical_store) fn find_sealed_segment_in_slice(
    entries: &[SettledSegmentIndexEntry],
    height: BlockHeight,
) -> Option<&SettledSegmentIndexEntry> {
    let idx = entries.partition_point(|entry| entry.end_block.height < height);
    let candidate = entries.get(idx)?;
    (candidate.start_height <= height && height <= candidate.end_block.height).then_some(candidate)
}

/// Binary-searches decoupled `raw_block_entries` in `O(log N)` for the `ZSBLKB01`
/// segment covering `height`.
#[must_use]
pub(in crate::canonical_store) fn find_sealed_raw_block_segment_in_slice(
    entries: &[RawBlockSegmentIdentity],
    height: BlockHeight,
) -> Option<&RawBlockSegmentIdentity> {
    let idx = entries.partition_point(|entry| entry.end_block.height < height);
    let candidate = entries.get(idx)?;
    (candidate.start_height <= height && height <= candidate.end_block.height).then_some(candidate)
}

/// Reads and validates every [`RawBlockSegmentIdentity`] from `settled_raw_block_segment_index`
/// against the core catalog's `first_height` and `sealed_tip`.
pub(in crate::canonical_store) fn read_all_settled_raw_block_entries(
    db: &DB,
    first_height: Option<BlockHeight>,
    sealed_tip: Option<BlockId>,
) -> Result<Vec<RawBlockSegmentIdentity>, CanonicalStoreError> {
    let entries = read_unlinked_settled_raw_block_entries(db)?;
    let _network = validate_contiguous_raw_block_entries(&entries, first_height, sealed_tip)?;
    Ok(entries)
}

/// Reads every row of `settled_raw_block_segment_index` in key order without
/// checking cross-row contiguity.
pub(in crate::canonical_store) fn read_unlinked_settled_raw_block_entries(
    db: &DB,
) -> Result<Vec<RawBlockSegmentIdentity>, CanonicalStoreError> {
    let family = db
        .cf_handle(SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_raw_block_segment_index column family is absent".to_owned(),
        })?;
    let mut entries = Vec::new();
    for row in db.iterator_cf_opt(&family, uncached_read_options(), IteratorMode::Start) {
        let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "settled raw block segment index scan",
            source,
        })?;
        entries.push(decode_and_check_raw_index_row(&key, &encoded)?);
    }
    Ok(entries)
}

/// Reads the entries of `settled_raw_block_segment_index` after `held` when
/// the index still starts with `held`.
pub(in crate::canonical_store) fn read_settled_raw_block_entries_after(
    db: &DB,
    held: &[RawBlockSegmentIdentity],
) -> Result<Option<Vec<RawBlockSegmentIdentity>>, CanonicalStoreError> {
    let Some(last_held) = held.last() else {
        return Ok(None);
    };
    let family = db
        .cf_handle(SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_raw_block_segment_index column family is absent".to_owned(),
        })?;
    let mut rows = db.iterator_cf_opt(&family, uncached_read_options(), IteratorMode::Start);
    for held_entry in held {
        let Some(Ok((key, encoded))) = rows.next() else {
            return Ok(None);
        };
        let matches = decode_height_key_ascending(&key)
            .is_ok_and(|height| height == held_entry.start_height)
            && decode_raw_block_index_entry_v1_unvalidated(&encoded)
                .is_ok_and(|entry| entry == *held_entry);
        if !matches {
            return Ok(None);
        }
    }
    let mut linked = vec![*last_held];
    for row in rows {
        let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "settled raw block segment index scan",
            source,
        })?;
        linked.push(decode_and_check_raw_index_row(&key, &encoded)?);
    }
    let last_tip = linked.last().map(|entry| entry.end_block);
    let _network =
        validate_contiguous_raw_block_entries(&linked, Some(last_held.start_height), last_tip)?;
    linked.remove(0);
    Ok(Some(linked))
}

pub(in crate::canonical_store) fn find_settled_raw_block_segment_for_height_opt(
    db: &DB,
    height: BlockHeight,
    snapshot: Option<&dyn crate::kv::SnapshotReadContext>,
) -> Result<Option<RawBlockSegmentIdentity>, CanonicalStoreError> {
    let family = db
        .cf_handle(SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_raw_block_segment_index column family is absent".to_owned(),
        })?;
    let start_key = encode_height_key_ascending(height);
    let ro = snapshot.map_or_else(cached_read_options, |snap| {
        snap.bind_read_options(cached_read_options())
    });
    let mut rows = db.iterator_cf_opt(
        &family,
        ro,
        IteratorMode::From(&start_key, Direction::Reverse),
    );
    let Some(row) = rows.next() else {
        return Ok(None);
    };
    let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
        operation: "settled raw block segment index lookup",
        source,
    })?;
    let entry = decode_and_check_raw_index_row(&key, &encoded)?;
    Ok((height >= entry.start_height && height <= entry.end_block.height).then_some(entry))
}

fn decode_and_check_raw_index_row(
    key: &[u8],
    encoded: &[u8],
) -> Result<RawBlockSegmentIdentity, CanonicalStoreError> {
    let key_height =
        decode_height_key_ascending(key).map_err(|source| CanonicalStoreError::SettledSegment {
            reason: format!("invalid settled_raw_block_segment_index key: {source}"),
        })?;
    let entry = decode_raw_block_index_entry_v1(encoded)?;
    if entry.start_height != key_height {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "settled_raw_block_segment_index key {} disagrees with entry start_height {}",
                key_height.value(),
                entry.start_height.value()
            ),
        });
    }
    Ok(entry)
}

/// Reads and validates every [`SettledSegmentIndexEntry`] from `settled_segment_index`.
pub(in crate::canonical_store) fn read_all_settled_segment_entries(
    db: &DB,
) -> Result<Vec<SettledSegmentIndexEntry>, CanonicalStoreError> {
    let entries = read_unlinked_settled_segment_entries(db)?;
    let _network = validate_contiguous_index_entries(&entries)?;
    Ok(entries)
}

/// Reads every row of `settled_segment_index` in key order, checking each
/// row alone but not that the rows link into one chain.
///
/// For naming the stride a gap lost after [`read_all_settled_segment_entries`]
/// refused the index.
pub(in crate::canonical_store) fn read_unlinked_settled_segment_entries(
    db: &DB,
) -> Result<Vec<SettledSegmentIndexEntry>, CanonicalStoreError> {
    let family = db
        .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_segment_index column family is absent".to_owned(),
        })?;
    let mut entries = Vec::new();
    for row in db.iterator_cf(&family, IteratorMode::Start) {
        let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "settled segment index scan",
            source,
        })?;
        entries.push(decode_and_check_index_row(&key, &encoded)?);
    }
    Ok(entries)
}

/// Reads the entries of `settled_segment_index` after `held`, the entries a
/// reader already admitted, when the index still starts with exactly `held`.
///
/// Each row of the held prefix is decoded and compared with its held entry,
/// without validating it again: an equal entry passed every check when the
/// reader admitted it, and the held entries are contiguous. The rows after
/// the prefix are validated, together with their link to the last held entry,
/// as [`read_all_settled_segment_entries`] validates every row. Returns `None`
/// when a prefix row is absent, unreadable, or differs, so that the caller
/// reads the whole index and reports what changed.
pub(in crate::canonical_store) fn read_settled_segment_entries_after(
    db: &DB,
    held: &[SettledSegmentIndexEntry],
) -> Result<Option<Vec<SettledSegmentIndexEntry>>, CanonicalStoreError> {
    let Some(last_held) = held.last() else {
        return Ok(None);
    };
    let family = db
        .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_segment_index column family is absent".to_owned(),
        })?;
    let mut rows = db.iterator_cf(&family, IteratorMode::Start);
    for held_entry in held {
        let Some(Ok((key, encoded))) = rows.next() else {
            return Ok(None);
        };
        let matches = decode_height_key_ascending(&key)
            .is_ok_and(|height| height == held_entry.start_height)
            && SettledSegmentIndexEntry::decode_v1_unvalidated(&encoded)
                .is_ok_and(|entry| entry == *held_entry);
        if !matches {
            return Ok(None);
        }
    }
    let mut linked = vec![last_held.clone()];
    for row in rows {
        let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "settled segment index scan",
            source,
        })?;
        linked.push(decode_and_check_index_row(&key, &encoded)?);
    }
    let _network = validate_contiguous_index_entries(&linked)?;
    linked.remove(0);
    Ok(Some(linked))
}

/// Resolves the [`SettledSegmentIndexEntry`] covering `height` from `settled_segment_index`.
pub(in crate::canonical_store) fn find_settled_segment_for_height_opt(
    db: &DB,
    height: BlockHeight,
    snapshot: Option<&dyn crate::kv::SnapshotReadContext>,
) -> Result<Option<SettledSegmentIndexEntry>, CanonicalStoreError> {
    let family = db
        .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_segment_index column family is absent".to_owned(),
        })?;
    let start_key = encode_height_key_ascending(height);
    let ro = snapshot.map_or_else(cached_read_options, |snap| {
        snap.bind_read_options(cached_read_options())
    });
    let mut rows = db.iterator_cf_opt(
        &family,
        ro,
        IteratorMode::From(&start_key, Direction::Reverse),
    );
    let Some(row) = rows.next() else {
        return Ok(None);
    };
    let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
        operation: "settled segment index lookup",
        source,
    })?;
    let entry = decode_and_check_index_row(&key, &encoded)?;
    Ok((height >= entry.start_height && height <= entry.end_block.height).then_some(entry))
}

/// Returns the inclusive `sealed_tip` of the latest sealed segment, or `None`.
pub(in crate::canonical_store) fn read_sealed_tip_opt(
    db: &DB,
    snapshot: Option<&dyn crate::kv::SnapshotReadContext>,
) -> Result<Option<BlockId>, CanonicalStoreError> {
    let family = db
        .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: "settled_segment_index column family is absent".to_owned(),
        })?;
    let ro = snapshot.map_or_else(cached_read_options, |snap| {
        snap.bind_read_options(cached_read_options())
    });
    let mut rows = db.iterator_cf_opt(&family, ro, IteratorMode::End);
    let Some(row) = rows.next() else {
        return Ok(None);
    };
    let (key, encoded) = row.map_err(|source| CanonicalStoreError::RocksDbOperation {
        operation: "settled segment sealed_tip lookup",
        source,
    })?;
    let entry = decode_and_check_index_row(&key, &encoded)?;
    Ok(Some(entry.end_block))
}

fn decode_and_check_index_row(
    key: &[u8],
    encoded: &[u8],
) -> Result<SettledSegmentIndexEntry, CanonicalStoreError> {
    let key_height =
        decode_height_key_ascending(key).map_err(|source| CanonicalStoreError::SettledSegment {
            reason: format!("invalid settled_segment_index key: {source}"),
        })?;
    let entry = SettledSegmentIndexEntry::decode_v1(encoded)?;
    if entry.start_height != key_height {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "settled_segment_index key {} disagrees with entry start_height {}",
                key_height.value(),
                entry.start_height.value()
            ),
        });
    }
    Ok(entry)
}

/// Standard `RocksDB` read options for serving point reads that populate the block cache.
///
/// `RocksDB` verifies block checksums by default (`verify_checksums = true`).
pub(crate) fn cached_read_options() -> ReadOptions {
    ReadOptions::default()
}

/// `RocksDB` read options for one-pass, verification, backfill, and archive scans
/// that must not pollute the block cache, with 2 MiB sequential readahead.
pub(crate) fn uncached_read_options() -> ReadOptions {
    let mut read_options = ReadOptions::default();
    read_options.fill_cache(false);
    read_options.set_readahead_size(2 * 1024 * 1024);
    read_options
}

/// `RocksDB` read options for uncached point lookups, small `MultiGet` batches,
/// and short bounded scans that must not pollute the block cache or trigger
/// multi-megabyte sequential readahead.
pub(crate) fn uncached_bounded_read_options() -> ReadOptions {
    let mut read_options = ReadOptions::default();
    read_options.fill_cache(false);
    read_options
}

fn live_tail_family_and_key<'db>(
    db: &'db DB,
    family_name: &'static str,
    height: BlockHeight,
) -> Result<(Arc<BoundColumnFamily<'db>>, [u8; 4]), CanonicalStoreError> {
    let family = db
        .cf_handle(family_name)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: format!("{family_name} column family is absent"),
        })?;
    Ok((family, encode_height_key_ascending(height)))
}

/// Reads the raw `V1` bytes of one unsealed `live_tail_block` row using `read_options`.
pub(in crate::canonical_store) fn read_live_tail_raw_bytes_with_options(
    db: &DB,
    height: BlockHeight,
    read_options: &ReadOptions,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    let (family, key) = live_tail_family_and_key(db, LIVE_TAIL_BLOCK_COLUMN_FAMILY, height)?;
    db.get_cf_opt(&family, key, read_options).map_err(|source| {
        CanonicalStoreError::RocksDbOperation {
            operation: "live tail block read",
            source,
        }
    })
}

/// Batch-reads pinned slices from `live_tail_block` preserving caller order.
pub(in crate::canonical_store) fn fetch_live_tail_batch_pinned<'a>(
    db: &'a DB,
    heights: &[BlockHeight],
    read_options: &ReadOptions,
) -> Result<Vec<Result<Option<DBPinnableSlice<'a>>, CanonicalStoreError>>, CanonicalStoreError> {
    fetch_height_batch_pinned(
        db,
        LIVE_TAIL_BLOCK_COLUMN_FAMILY,
        heights,
        read_options,
        "compact block batch read",
    )
}

fn fetch_height_batch_pinned<'a>(
    db: &'a DB,
    family_name: &'static str,
    heights: &[BlockHeight],
    read_options: &ReadOptions,
    operation: &'static str,
) -> Result<Vec<Result<Option<DBPinnableSlice<'a>>, CanonicalStoreError>>, CanonicalStoreError> {
    let family = db
        .cf_handle(family_name)
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: format!("{family_name} column family is absent"),
        })?;
    let sorted = heights.windows(2).all(|pair| pair[0] < pair[1]);
    let keys = heights
        .iter()
        .copied()
        .map(encode_height_key_ascending)
        .collect::<Vec<_>>();
    Ok(db
        .batched_multi_get_cf_opt(
            &family,
            keys.iter().map(<[u8; 4]>::as_slice),
            sorted,
            read_options,
        )
        .into_iter()
        .map(|row| {
            row.map_err(|source| CanonicalStoreError::RocksDbOperation { operation, source })
        })
        .collect())
}

/// Reads and authenticates one unsealed [`LiveTailBlockRecord`] at `height`.
pub(in crate::canonical_store) fn read_live_tail_record(
    db: &DB,
    height: BlockHeight,
) -> Result<Option<LiveTailBlockRecord>, CanonicalStoreError> {
    let Some(encoded) = read_live_tail_raw_bytes_with_options(db, height, &cached_read_options())?
    else {
        return Ok(None);
    };
    let record = LiveTailBlockRecord::decode_v1(&encoded)?;
    if record.block_id.height != height {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "live_tail_block key {} disagrees with record height {}",
                height.value(),
                record.block_id.height.value()
            ),
        });
    }
    Ok(Some(record))
}

/// Reads and authenticates one unsealed [`LiveTailRawBlock`] from `live_tail_raw_block`.
pub(in crate::canonical_store) fn read_live_tail_raw_block(
    db: &DB,
    height: BlockHeight,
) -> Result<Option<LiveTailRawBlock>, CanonicalStoreError> {
    read_live_tail_raw_block_opt(db, height, &cached_read_options())
}

pub(in crate::canonical_store) fn read_live_tail_raw_block_opt(
    db: &DB,
    height: BlockHeight,
    read_options: &ReadOptions,
) -> Result<Option<LiveTailRawBlock>, CanonicalStoreError> {
    let (family, key) = live_tail_family_and_key(db, LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY, height)?;
    let Some(encoded) = db
        .get_cf_opt(&family, key, read_options)
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "live tail raw block read",
            source,
        })?
    else {
        return Ok(None);
    };
    Ok(Some(LiveTailRawBlock::decode_v1(&encoded)?))
}

/// Builds a validated [`LiveTailRawBlock`] from binary [`RawBlobRetention`] inputs.
pub(in crate::canonical_store) fn live_tail_raw_block_from_blobs(
    facts: &CanonicalBlockFacts,
    block_blob: Option<&BlockBlobArtifact>,
    transaction_blobs: &[TransactionBlobArtifact],
    retention: RawBlobRetention,
) -> Result<Option<LiveTailRawBlock>, CanonicalStoreError> {
    match retention {
        RawBlobRetention::None => {
            if block_blob.is_some() || !transaction_blobs.is_empty() {
                return Err(CanonicalStoreError::block_load_sequence(format!(
                    "block {} unexpectedly carries raw blobs under none retention",
                    facts.block_header.height.value()
                )));
            }
            Ok(None)
        }
        RawBlobRetention::All => {
            let blob = block_blob.ok_or_else(|| {
                CanonicalStoreError::block_load_sequence(format!(
                    "block {} lacks raw block blob under all retention",
                    facts.block_header.height.value()
                ))
            })?;
            verify_block_blob_identity(facts, blob)?;
            verify_tx_blobs_against_facts(facts, transaction_blobs)?;
            let slices = verify_consensus_tail_slices(&blob.raw_block_bytes, transaction_blobs)?;
            let raw_block =
                LiveTailRawBlock::from_bytes_and_slices(blob.raw_block_bytes.clone(), &slices)?;
            Ok(Some(raw_block))
        }
    }
}

/// Encoded split live-tail payloads for `live_tail_block` and optional `live_tail_raw_block`.
pub(in crate::canonical_store) struct EncodedLiveTail {
    /// Encoded `ZSLVTL01` bytes for `live_tail_block`.
    pub(in crate::canonical_store) block_bytes: Vec<u8>,
    /// Optional encoded `ZSLVRB01` bytes for `live_tail_raw_block` when `full_blocks` is active.
    pub(in crate::canonical_store) raw_block_bytes: Option<Vec<u8>>,
}

/// Validates and encodes one [`CanonicalBuildBlock`] into split `live_tail_block` (`ZSLVTL01`)
/// and optional `live_tail_raw_block` (`ZSLVRB01`) records.
pub(in crate::canonical_store) fn encode_live_tail_from_build_block(
    block: &CanonicalBuildBlock,
    stored_set: CanonicalStoredSet,
) -> Result<EncodedLiveTail, CanonicalStoreError> {
    let raw_block = live_tail_raw_block_from_blobs(
        &block.facts,
        block.block_blob.as_ref(),
        &block.transaction_blobs,
        stored_set.raw_blob_retention(),
    )?;
    let raw_block_bytes = raw_block
        .as_ref()
        .map(LiveTailRawBlock::encode_v1)
        .transpose()?;
    let include_supplement = segment_modules_for_stored_set(stored_set).supplement;
    let (block_bytes, _) = LiveTailBlockRecord::encode_from_compact_block_v1(
        &block.compact_block,
        Some(block.facts.clone()),
        LiveTailEncodeOptions {
            include_supplement,
            retain_canonical_facts: true,
        },
    )?;
    Ok(EncodedLiveTail {
        block_bytes,
        raw_block_bytes,
    })
}

/// Maps [`CanonicalStoredSet`] retention flags to settled segment module configuration.
pub(in crate::canonical_store) const fn segment_modules_for_stored_set(
    stored_set: CanonicalStoredSet,
) -> SettledSegmentModules {
    SettledSegmentModules {
        supplement: true,
        raw_bodies: stored_set.raw_blob_retention().retains_block_blobs(),
    }
}

fn read_block_header_from_db(
    db: &DB,
    height: BlockHeight,
    header_reads: &ReadOptions,
) -> Result<Option<BlockHeaderArtifact>, CanonicalStoreError> {
    let family = db
        .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::publication("block_header column family is absent"))?;
    let key = encode_height_key_ascending(height);
    let Some(encoded) = db
        .get_cf_opt(&family, key, header_reads)
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "block header read",
            source,
        })?
    else {
        return Ok(None);
    };
    decode_block_header_record(height, &encoded).map(Some)
}

/// Opens ONLY `ZSHRNG01`, never opening `ZSTSUP01` or `ZSBLKB01`.
pub(in crate::canonical_store) fn open_shielded_segment_reader(
    ctx: SegmentStoreContext<'_>,
    entry: &SettledSegmentIndexEntry,
) -> Result<Arc<SettledShieldedSegmentReader>, CanonicalStoreError> {
    let opened = if let Some(cache) = ctx.segment_cache {
        cache.get_or_open_shielded(entry)
    } else {
        let temp_cache = SettledSegmentReaderCache::new(ctx.db.path(), 1, false)
            .map_err(map_settled_segments_read_error)?;
        temp_cache.get_or_open_shielded(entry)
    };
    opened.map_err(map_settled_segments_read_error)
}

/// Opens only `ZSTSUP01` when `entry.has_supplement` is enabled.
pub(in crate::canonical_store) fn open_supplement_segment_reader(
    ctx: SegmentStoreContext<'_>,
    entry: &SettledSegmentIndexEntry,
) -> Result<Option<Arc<SettledSupplementSegmentReader>>, CanonicalStoreError> {
    if !entry.has_supplement {
        return Ok(None);
    }
    let opened = if let Some(cache) = ctx.segment_cache {
        cache.get_or_open_supplement(entry)
    } else {
        let temp_cache = SettledSegmentReaderCache::new(ctx.db.path(), 1, false)
            .map_err(map_settled_segments_read_error)?;
        temp_cache.get_or_open_supplement(entry)
    };
    opened.map_err(map_settled_segments_read_error)
}

pub(in crate::canonical_store) fn map_supplement_read_error(
    error: impl Into<SettledSupplementSegmentError>,
) -> CanonicalStoreError {
    let error = error.into();
    match error {
        SettledSupplementSegmentError::Io(ref io_err)
            if rustix::io::Errno::from_io_error(io_err) == Some(rustix::io::Errno::IO) =>
        {
            CanonicalStoreError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason: error.to_string(),
            }
        }
        SettledSupplementSegmentError::Io(io_err) => CanonicalStoreError::SettledSegment {
            reason: io_err.to_string(),
        },
        SettledSupplementSegmentError::InvalidFormat(_)
        | SettledSupplementSegmentError::InvalidCodecId(_)
        | SettledSupplementSegmentError::ChainLinkage(_)
        | SettledSupplementSegmentError::PayloadIntegrity(_)
        | SettledSupplementSegmentError::PayloadLimitExceeded { .. }
        | SettledSupplementSegmentError::FsVerityRequired
        | SettledSupplementSegmentError::HeightOutOfRange { .. } => {
            CanonicalStoreError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason: error.to_string(),
            }
        }
    }
}

pub(in crate::canonical_store) fn map_shielded_read_error(
    error: impl Into<SettledShieldedSegmentError>,
) -> CanonicalStoreError {
    let error = error.into();
    match error {
        SettledShieldedSegmentError::Cancelled => CanonicalStoreError::ReplayCancelled,
        SettledShieldedSegmentError::Io(ref io_err)
            if rustix::io::Errno::from_io_error(io_err) == Some(rustix::io::Errno::IO) =>
        {
            CanonicalStoreError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason: error.to_string(),
            }
        }
        SettledShieldedSegmentError::Io(io_err) => CanonicalStoreError::SettledSegment {
            reason: io_err.to_string(),
        },
        SettledShieldedSegmentError::InvalidFormat(_)
        | SettledShieldedSegmentError::ChainLinkage(_)
        | SettledShieldedSegmentError::PayloadIntegrity(_)
        | SettledShieldedSegmentError::PayloadLimitExceeded { .. }
        | SettledShieldedSegmentError::FsVerityRequired
        | SettledShieldedSegmentError::HeightOutOfRange { .. } => {
            CanonicalStoreError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason: error.to_string(),
            }
        }
    }
}

pub(in crate::canonical_store) fn map_settled_segments_read_error(
    error: SettledSegmentsError,
) -> CanonicalStoreError {
    match error {
        SettledSegmentsError::Shielded(inner) => map_shielded_read_error(inner),
        SettledSegmentsError::Io(ref io_err)
            if rustix::io::Errno::from_io_error(io_err) == Some(rustix::io::Errno::IO) =>
        {
            CanonicalStoreError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason: error.to_string(),
            }
        }
        SettledSegmentsError::Io(io_err) => CanonicalStoreError::SettledSegment {
            reason: io_err.to_string(),
        },
        SettledSegmentsError::InvalidFormat(_)
        | SettledSegmentsError::Integrity(_)
        | SettledSegmentsError::ChainLinkage(_)
        | SettledSegmentsError::InvalidLayout(_)
        | SettledSegmentsError::Json(_) => CanonicalStoreError::ArtifactCorrupt {
            family: ArtifactFamily::CompactBlock,
            reason: error.to_string(),
        },
        SettledSegmentsError::StaleVerificationRecord { .. }
        | SettledSegmentsError::Supplement(_)
        | SettledSegmentsError::RawBlock(_) => CanonicalStoreError::from(error),
    }
}

/// Opens ONLY `ZSHRNG01` and (when enabled by `entry.modules.supplement`) `ZSTSUP01`,
/// never opening `ZSBLKB01`.
pub(in crate::canonical_store) fn open_replay_segment_readers(
    db: &DB,
    segment_cache: Option<&SettledSegmentReaderCache>,
    entry: &SettledSegmentIndexEntry,
) -> Result<SegmentReplayReaders, CanonicalStoreError> {
    if let Some(cache) = segment_cache {
        return open_replay_from_cache(cache, entry);
    }
    let temp_cache = SettledSegmentReaderCache::new(db.path(), 1, false)?;
    open_replay_from_cache(&temp_cache, entry)
}

fn open_replay_from_cache(
    cache: &SettledSegmentReaderCache,
    entry: &SettledSegmentIndexEntry,
) -> Result<SegmentReplayReaders, CanonicalStoreError> {
    let shielded = cache.get_or_open_shielded(entry)?;
    let supplement = if entry.has_supplement {
        cache.get_or_open_supplement(entry)?
    } else {
        None
    };
    Ok(SegmentReplayReaders {
        shielded,
        supplement,
    })
}

fn open_raw_block_reader(
    db: &DB,
    segment_cache: Option<&SettledSegmentReaderCache>,
    raw_id: &RawBlockSegmentIdentity,
) -> Result<Arc<SettledRawBlockSegmentReader>, CanonicalStoreError> {
    if let Some(cache) = segment_cache {
        return Ok(cache.get_or_open_raw_block(raw_id)?);
    }
    let temp_cache = SettledSegmentReaderCache::new(db.path(), 1, false)?;
    Ok(temp_cache.get_or_open_raw_block(raw_id)?)
}

/// Opens the authenticated supplement required for canonical replay.
pub(in crate::canonical_store) fn open_replay_supplement_reader(
    ctx: SegmentStoreContext<'_>,
    entry: &SettledSegmentIndexEntry,
) -> Result<Arc<SettledSupplementSegmentReader>, CanonicalStoreError> {
    open_supplement_segment_reader(ctx, entry)?.ok_or_else(|| CanonicalStoreError::SettledSegment {
        reason: format!(
            "settled supplement reader missing for segment at height {}",
            entry.start_height.value()
        ),
    })
}

fn reconstruct_replay_from_parts(
    header: BlockHeaderArtifact,
    sup_record: &BlockSupplementRecord,
) -> Result<ValidatedCanonicalBlockReplay, CanonicalStoreError> {
    let height = header.height;
    let facts = reconstruct_canonical_block_facts(header, sup_record).map_err(|err| {
        CanonicalStoreError::SettledSegment {
            reason: format!(
                "failed to reconstruct canonical facts at height {}: {err}",
                height.value()
            ),
        }
    })?;
    Ok(ValidatedCanonicalBlockReplay::from_authenticated_facts(
        facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    ))
}

/// Reconstructs and authenticates replay at `height` from `block_header` and `ZSTSUP01`.
pub(in crate::canonical_store) fn reconstruct_replay_from_segment(
    db: &DB,
    supplement: &SettledSupplementSegmentReader,
    height: BlockHeight,
    header_reads: &ReadOptions,
) -> Result<ValidatedCanonicalBlockReplay, CanonicalStoreError> {
    let header = read_block_header_from_db(db, height, header_reads)?.ok_or_else(|| {
        CanonicalStoreError::block_replay_sequence(format!(
            "block header at settled height {} is absent",
            height.value()
        ))
    })?;
    let mut records = supplement
        .read_range_for_headers(std::slice::from_ref(&header))
        .map_err(SettledSegmentsError::Supplement)?;
    let record = records
        .pop()
        .ok_or_else(|| CanonicalStoreError::SettledSegment {
            reason: format!(
                "settled supplement record missing at height {}",
                height.value()
            ),
        })?;
    reconstruct_replay_from_parts(header, &record)
}

/// Batch-reconstructs replay within one settled segment using a single header
/// iterator and a single supplement chunk pass.
pub(in crate::canonical_store) fn reconstruct_replay_range_from_segment(
    ctx: SegmentStoreContext<'_>,
    supplement: &SettledSupplementSegmentReader,
    range: BlockHeightRange,
) -> Result<Vec<(BlockHeight, ValidatedCanonicalBlockReplay)>, CanonicalStoreError> {
    if range.start > range.end {
        return Ok(Vec::new());
    }
    let headers = read_replay_headers_with_options(ctx.db, range, ctx.uncached_read_options())?;
    let records = supplement
        .read_range_for_headers(&headers)
        .map_err(SettledSegmentsError::Supplement)?;
    if records.len() != headers.len() {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "settled supplement returned unexpected batch count for {}..={}",
                range.start.value(),
                range.end.value()
            ),
        });
    }
    headers
        .into_iter()
        .zip(records)
        .map(|(header, record)| {
            let height = header.height;
            Ok((height, reconstruct_replay_from_parts(header, &record)?))
        })
        .collect()
}

#[cfg(test)]
fn read_replay_headers(
    db: &DB,
    range: BlockHeightRange,
) -> Result<Vec<BlockHeaderArtifact>, CanonicalStoreError> {
    read_replay_headers_with_options(db, range, uncached_read_options())
}

fn read_replay_headers_with_options(
    db: &DB,
    range: BlockHeightRange,
    read_options: ReadOptions,
) -> Result<Vec<BlockHeaderArtifact>, CanonicalStoreError> {
    let family = db
        .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
        .ok_or_else(|| CanonicalStoreError::publication("block_header column family is absent"))?;
    let mut rows = db.raw_iterator_cf_opt(&family, read_options);
    rows.seek(encode_height_key_ascending(range.start));
    let scan_error = |source| CanonicalStoreError::RocksDbOperation {
        operation: "block header replay scan",
        source,
    };
    let mut headers = Vec::with_capacity(range.into_iter().len());
    for height in range {
        let Some((key, encoded)) = rows.item() else {
            rows.status().map_err(scan_error)?;
            return Err(CanonicalStoreError::block_replay_sequence(format!(
                "block header at settled height {} is absent",
                height.value()
            )));
        };
        if key != encode_height_key_ascending(height) {
            return Err(CanonicalStoreError::block_replay_sequence(format!(
                "block header scan expected settled height {}, found key {key:02x?}",
                height.value()
            )));
        }
        headers.push(decode_block_header_record(height, encoded)?);
        rows.next();
    }
    // The next batch seeks to its start, so check for keys that seek would skip.
    match rows.item() {
        None => rows.status().map_err(scan_error)?,
        Some((key, _))
            if range
                .end
                .next()
                .is_none_or(|height| key < encode_height_key_ascending(height).as_slice()) =>
        {
            return Err(CanonicalStoreError::block_replay_sequence(format!(
                "block header scan found unexpected key {key:02x?} after settled height {}",
                range.end.value()
            )));
        }
        Some(_) => {}
    }
    Ok(headers)
}

/// Converts already-fetched `live_tail_block` bytes at `height` into a [`PersistedReplayStep`]
/// without rereading `RocksDB`.
pub(in crate::canonical_store) fn replay_step_from_live_tail_bytes(
    height: BlockHeight,
    encoded: &[u8],
) -> Result<PersistedReplayStep, CanonicalStoreError> {
    let facts =
        LiveTailBlockRecord::decode_canonical_facts_v1(encoded, height)?.ok_or_else(|| {
            CanonicalStoreError::block_replay_sequence(format!(
                "live-tail block {} is missing canonical_facts",
                height.value()
            ))
        })?;
    let replay = ValidatedCanonicalBlockReplay::from_authenticated_facts(
        facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    );
    replay_step_from_validated(replay)
}

pub(in crate::canonical_store) fn replay_step_from_validated(
    replay: ValidatedCanonicalBlockReplay,
) -> Result<PersistedReplayStep, CanonicalStoreError> {
    let encoded_len = encode_canonical_block_replay(
        replay.facts(),
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?
    .as_bytes()
    .len();
    let logical_replay_bytes = u64::try_from(encoded_len).map_err(|_| {
        CanonicalStoreError::block_replay_sequence("canonical replay bytes exceed u64::MAX")
    })?;
    Ok(PersistedReplayStep {
        replay,
        logical_replay_bytes,
    })
}

/// Reads and reconstructs one replay step across settled segments and `live_tail_block`.
///
/// Uses `O(log N)` settled routing first so settled heights skip `live_tail_block` probes.
pub(in crate::canonical_store) fn read_replay_step_split(
    ctx: SegmentStoreContext<'_>,
    height: BlockHeight,
) -> Result<PersistedReplayStep, CanonicalStoreError> {
    if let Some(entry) = ctx.resolve_settled_segment_for_height(height)? {
        let supplement = open_replay_supplement_reader(ctx, &entry)?;
        let read_options = ctx.uncached_read_options();
        let replay = reconstruct_replay_from_segment(ctx.db, &supplement, height, &read_options)?;
        return replay_step_from_validated(replay);
    }
    let read_options = ctx.bind_read_options(ReadOptions::default());
    if let Some(encoded) = read_live_tail_raw_bytes_with_options(ctx.db, height, &read_options)? {
        return replay_step_from_live_tail_bytes(height, &encoded);
    }
    Err(CanonicalStoreError::MissingLiveTailReplay { height })
}

fn read_compact_block_from_segment(
    readers: &SegmentReplayReaders,
    height: BlockHeight,
) -> Result<CompactBlock, CanonicalStoreError> {
    let range = BlockHeightRange::inclusive(height, height);
    let encoded_blocks = if readers.supplement.is_some() {
        readers
            .shielded
            .read_default_range_for_reconstruction(range, HeightOrder::Ascending)
    } else {
        readers
            .shielded
            .read_default_range(range, HeightOrder::Ascending)
    }
    .map_err(map_shielded_read_error)?;
    let [encoded_block] =
        <[_; 1]>::try_from(encoded_blocks).map_err(|_| CanonicalStoreError::SettledSegment {
            reason: format!(
                "shielded segment returned unexpected block count at height {}",
                height.value()
            ),
        })?;
    reconstruct_compact_from_shielded(readers, height, &encoded_block.payload())
}

fn segment_needs_supplement(
    sup_reader: &SettledSupplementSegmentReader,
    height: BlockHeight,
) -> Result<bool, CanonicalStoreError> {
    let has_transparent = sup_reader
        .has_transparent_at(height)
        .map_err(SettledSegmentsError::Supplement)?;
    let has_pq_transparent = sup_reader
        .has_pq_transparent_at(height)
        .map_err(SettledSegmentsError::Supplement)?;
    let has_wide_fee = sup_reader
        .has_wide_fee_at(height)
        .map_err(SettledSegmentsError::Supplement)?;
    Ok(has_transparent || has_pq_transparent || has_wide_fee)
}

fn empty_supplement_record() -> BlockSupplementRecord {
    BlockSupplementRecord {
        transparent_transactions: Vec::new(),
        canonical_metadata: None,
    }
}

fn reconstruct_compact_from_shielded(
    readers: &SegmentReplayReaders,
    height: BlockHeight,
    shielded_payload: &[u8],
) -> Result<CompactBlock, CanonicalStoreError> {
    if let Some(sup_reader) = &readers.supplement
        && segment_needs_supplement(sup_reader, height)?
    {
        return Ok(sup_reader
            .reconstruct_block(height, shielded_payload)
            .map_err(SettledSegmentsError::Supplement)?);
    }
    let empty_sup = empty_supplement_record();
    reconstruct_compact_block_artifact(shielded_payload, &empty_sup).map_err(|err| {
        CanonicalStoreError::SettledSegment {
            reason: format!(
                "failed to reconstruct shielded compact block at height {}: {err}",
                height.value()
            ),
        }
    })
}

/// Reads and reconstructs one [`CompactBlock`] across settled segments and `live_tail_block`.
pub(in crate::canonical_store) fn read_compact_block_split(
    ctx: SegmentStoreContext<'_>,
    height: BlockHeight,
) -> Result<Option<CompactBlock>, CanonicalStoreError> {
    read_compact_block_split_with_options(ctx, height, &ctx.cached_read_options())
}

fn read_compact_block_split_with_options(
    ctx: SegmentStoreContext<'_>,
    height: BlockHeight,
    read_options: &ReadOptions,
) -> Result<Option<CompactBlock>, CanonicalStoreError> {
    if let Some(entry) = ctx.resolve_settled_segment_for_height(height)? {
        let readers = open_replay_segment_readers(ctx.db, ctx.segment_cache, &entry)?;
        return Ok(Some(read_compact_block_from_segment(&readers, height)?));
    }
    if let Some(encoded) = read_live_tail_raw_bytes_with_options(ctx.db, height, read_options)? {
        let (compact, _) = LiveTailBlockRecord::decode_compact_block_v1(&encoded, height)
            .map_err(map_settled_segments_read_error)?;
        return Ok(Some(compact));
    }
    Ok(None)
}

/// Batch-reconstructs compact blocks across an aligned slice within a single settled segment.
pub(in crate::canonical_store) fn reconstruct_segment_compact_range(
    readers: &SegmentReplayReaders,
    range: BlockHeightRange,
) -> Result<Vec<CompactBlock>, CanonicalStoreError> {
    if range.start > range.end {
        return Ok(Vec::new());
    }
    let encoded_blocks = if readers.supplement.is_some() {
        readers
            .shielded
            .read_default_range_for_reconstruction(range, HeightOrder::Ascending)
    } else {
        readers
            .shielded
            .read_default_range(range, HeightOrder::Ascending)
    }
    .map_err(map_shielded_read_error)?;
    let expected =
        usize::try_from(u64::from(range.end.value()) - u64::from(range.start.value()) + 1)
            .map_err(|_| CanonicalStoreError::SettledSegment {
                reason: "compact block range exceeds usize".to_owned(),
            })?;
    if encoded_blocks.len() != expected {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "shielded segment returned unexpected count for {}..={}",
                range.start.value(),
                range.end.value()
            ),
        });
    }
    let empty_sup = empty_supplement_record();
    if let Some(sup_reader) = &readers.supplement {
        return reconstruct_range_with_optional_supplement(
            sup_reader,
            range,
            &encoded_blocks,
            &empty_sup,
        );
    }
    let mut artifacts = Vec::with_capacity(encoded_blocks.len());
    for encoded_block in encoded_blocks {
        artifacts.push(
            reconstruct_compact_block_artifact(&encoded_block.payload(), &empty_sup)
                .map_err(SettledSegmentsError::from)?,
        );
    }
    Ok(artifacts)
}

fn reconstruct_range_with_optional_supplement(
    sup_reader: &SettledSupplementSegmentReader,
    range: BlockHeightRange,
    encoded_blocks: &[zinder_proto::compat::lightwalletd::EncodedBlock],
    empty_sup: &BlockSupplementRecord,
) -> Result<Vec<CompactBlock>, CanonicalStoreError> {
    let mut needs = Vec::with_capacity(encoded_blocks.len());
    for height in range {
        needs.push(segment_needs_supplement(sup_reader, height)?);
    }
    let mut artifacts = Vec::with_capacity(encoded_blocks.len());
    let mut idx = 0_usize;
    while idx < encoded_blocks.len() {
        if !needs[idx] {
            artifacts.push(
                reconstruct_compact_block_artifact(&encoded_blocks[idx].payload(), empty_sup)
                    .map_err(SettledSegmentsError::from)?,
            );
            idx += 1;
            continue;
        }
        let run_start = idx;
        while idx < encoded_blocks.len() && needs[idx] {
            idx += 1;
        }
        let run_offset =
            u32::try_from(run_start).map_err(|_| CanonicalStoreError::SettledSegment {
                reason: "segment run index exceeds u32".to_owned(),
            })?;
        let run_height = range
            .start
            .value()
            .checked_add(run_offset)
            .map(BlockHeight::new)
            .ok_or_else(|| CanonicalStoreError::SettledSegment {
                reason: "segment run height overflow".to_owned(),
            })?;
        let payloads = encoded_blocks[run_start..idx]
            .iter()
            .map(zinder_proto::compat::lightwalletd::EncodedBlock::payload)
            .collect::<Vec<_>>();
        artifacts.extend(
            sup_reader
                .reconstruct_range(run_height, &payloads)
                .map_err(SettledSegmentsError::Supplement)?,
        );
    }
    Ok(artifacts)
}

/// Reads raw consensus block bytes across `ZSBLKB01` segments and `live_tail_raw_block`.
pub(in crate::canonical_store) fn read_raw_block_split(
    ctx: SegmentStoreContext<'_>,
    stored_set: CanonicalStoredSet,
    height: BlockHeight,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    read_raw_block_section(ctx, stored_set, height, |reader| {
        reader.read_raw_block(height)
    })
}

/// Settled reads need only the authenticated header prefix. A live row
/// already contains the full block and is checked as a unit.
pub(in crate::canonical_store) fn read_raw_header_source(
    ctx: SegmentStoreContext<'_>,
    stored_set: CanonicalStoredSet,
    header: &BlockHeaderArtifact,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    read_raw_block_section(ctx, stored_set, header.height, |reader| {
        reader.read_consensus_header(header)
    })
}

fn read_raw_block_section(
    ctx: SegmentStoreContext<'_>,
    stored_set: CanonicalStoredSet,
    height: BlockHeight,
    read_settled: impl FnOnce(
        &SettledRawBlockSegmentReader,
    ) -> Result<Vec<u8>, SettledRawBlockSegmentError>,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    if !stored_set.contains(CanonicalStoredData::BlockBodies) {
        return Ok(None);
    }
    if let Some(raw_id) = ctx.resolve_settled_raw_block_segment_for_height(height)? {
        let raw_reader = open_raw_block_reader(ctx.db, ctx.segment_cache, &raw_id)?;
        let raw_bytes = read_settled(&raw_reader).map_err(SettledSegmentsError::RawBlock)?;
        return Ok(Some(raw_bytes));
    }
    Ok(
        read_live_tail_raw_block_opt(ctx.db, height, &ctx.cached_read_options())?
            .map(|raw_block| raw_block.raw_block_bytes),
    )
}

/// Batch-reads raw consensus blocks across settled segments and `live_tail_raw_block` in `range` order.
pub(in crate::canonical_store) fn read_raw_blocks_in_range_split(
    ctx: SegmentStoreContext<'_>,
    stored_set: CanonicalStoredSet,
    range: BlockHeightRange,
) -> Result<Vec<Option<Vec<u8>>>, CanonicalStoreError> {
    if range.start > range.end {
        return Ok(Vec::new());
    }
    let count = usize::try_from(u64::from(range.end.value()) - u64::from(range.start.value()) + 1)
        .map_err(|_| CanonicalStoreError::SettledSegment {
            reason: "raw block range exceeds usize".to_owned(),
        })?;
    if !stored_set.contains(CanonicalStoredData::BlockBodies) {
        return Ok(vec![None; count]);
    }
    let mut out = vec![None; count];
    let mut live_tail_heights = Vec::new();
    let mut heights = range.into_iter().enumerate().peekable();
    while let Some((idx, height)) = heights.next() {
        ctx.check_snapshot_expired()?;
        let Some(raw_id) = ctx.resolve_settled_raw_block_segment_for_height(height)? else {
            live_tail_heights.push((idx, height));
            continue;
        };
        let reader = open_raw_block_reader(ctx.db, ctx.segment_cache, &raw_id)?;
        let end = raw_id.end_block.height;
        let following = std::iter::from_fn(|| heights.next_if(|(_, next)| *next <= end));
        for (idx, height) in std::iter::once((idx, height)).chain(following) {
            ctx.check_snapshot_expired()?;
            out[idx] = Some(
                reader
                    .read_raw_block(height)
                    .map_err(SettledSegmentsError::RawBlock)?,
            );
        }
    }
    populate_live_tail_raw_blocks(
        ctx.db,
        &live_tail_heights,
        &ctx.cached_read_options(),
        &mut out,
    )?;
    Ok(out)
}

fn populate_live_tail_raw_blocks(
    db: &DB,
    heights: &[(usize, BlockHeight)],
    read_options: &ReadOptions,
    out: &mut [Option<Vec<u8>>],
) -> Result<(), CanonicalStoreError> {
    if heights.is_empty() {
        return Ok(());
    }
    let keys_heights = heights.iter().map(|(_, h)| *h).collect::<Vec<_>>();
    let rows = fetch_height_batch_pinned(
        db,
        LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY,
        &keys_heights,
        read_options,
        "block blob batch read",
    )?;
    for ((out_idx, _), row) in heights.iter().zip(rows) {
        if let Some(encoded) = row? {
            let raw_block = LiveTailRawBlock::decode_v1(encoded.as_ref())?;
            out[*out_idx] = Some(raw_block.raw_block_bytes);
        }
    }
    Ok(())
}

/// Reads raw consensus transaction bytes across `ZSBLKB01` segments and `live_tail_raw_block`,
/// returning `Ok(None)` when retention excludes transaction bodies or `tx_index` is absent.
pub(in crate::canonical_store) fn read_raw_transaction_split(
    ctx: SegmentStoreContext<'_>,
    stored_set: CanonicalStoredSet,
    height: BlockHeight,
    tx_index: u32,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    if !stored_set.contains(CanonicalStoredData::TransactionBodies) {
        return Ok(None);
    }
    if let Some(raw_id) = ctx.resolve_settled_raw_block_segment_for_height(height)? {
        let raw_reader = open_raw_block_reader(ctx.db, ctx.segment_cache, &raw_id)?;
        return match raw_reader.read_raw_transaction(height, tx_index) {
            Ok(raw_tx) => Ok(Some(raw_tx)),
            Err(SettledRawBlockSegmentError::TransactionIndexOutOfRange { .. }) => Ok(None),
            Err(err) => Err(CanonicalStoreError::from(SettledSegmentsError::RawBlock(
                err,
            ))),
        };
    }
    let Some(raw_block) = read_live_tail_raw_block_opt(ctx.db, height, &ctx.cached_read_options())?
    else {
        return Ok(None);
    };
    let Ok(idx) = usize::try_from(tx_index) else {
        return Ok(None);
    };
    if idx >= raw_block.tx_slices.len() {
        return Ok(None);
    }
    Ok(Some(raw_block.read_verified_raw_transaction(idx)?))
}

/// Populates raw transaction blobs for every `Some((location, None))` slot.
///
/// Groups lookups by height so each settled block Zstd frame and each live-tail
/// raw block is decoded at most once across the entire batch.
pub(in crate::canonical_store) fn populate_raw_transaction_blobs_batch(
    ctx: SegmentStoreContext<'_>,
    stored_set: CanonicalStoredSet,
    slots: &mut [Option<LocatedTransactionBlob>],
) -> Result<(), CanonicalStoreError> {
    if !stored_set.contains(CanonicalStoredData::TransactionBodies) {
        return Ok(());
    }
    let mut requests = Vec::new();
    for (slot_idx, slot) in slots.iter().enumerate() {
        if let Some((location, None)) = slot {
            requests.push((location.block_height, location.tx_index_in_block, slot_idx));
        }
    }
    if requests.is_empty() {
        return Ok(());
    }
    requests.sort_unstable();

    let mut settled_groups: BTreeMap<BlockHeight, Vec<(u32, usize)>> = BTreeMap::new();
    let mut live_groups: BTreeMap<BlockHeight, Vec<(u32, usize)>> = BTreeMap::new();
    let mut settled_raw_entries = Vec::<RawBlockSegmentIdentity>::new();

    for &(height, tx_index, slot_idx) in &requests {
        ctx.check_snapshot_expired()?;
        if find_sealed_raw_block_segment_in_slice(&settled_raw_entries, height).is_some() {
            settled_groups
                .entry(height)
                .or_default()
                .push((tx_index, slot_idx));
            continue;
        }
        if let Some(raw_id) = ctx.resolve_settled_raw_block_segment_for_height(height)? {
            settled_raw_entries.push(raw_id);
            settled_groups
                .entry(height)
                .or_default()
                .push((tx_index, slot_idx));
        } else {
            live_groups
                .entry(height)
                .or_default()
                .push((tx_index, slot_idx));
        }
    }

    populate_settled_raw_tx_groups(ctx, &settled_raw_entries, settled_groups, slots)?;
    populate_live_raw_tx_groups(ctx.db, live_groups, &ctx.cached_read_options(), slots)
}

fn populate_settled_raw_tx_groups(
    ctx: SegmentStoreContext<'_>,
    settled_raw_entries: &[RawBlockSegmentIdentity],
    settled_groups: BTreeMap<BlockHeight, Vec<(u32, usize)>>,
    slots: &mut [Option<LocatedTransactionBlob>],
) -> Result<(), CanonicalStoreError> {
    let mut active_reader: Option<(BlockHeight, BlockHeight, Arc<SettledRawBlockSegmentReader>)> =
        None;
    for (height, items) in settled_groups {
        ctx.check_snapshot_expired()?;
        let raw_reader = if let Some((start, end, cached)) = &active_reader
            && height >= *start
            && height <= *end
        {
            Arc::clone(cached)
        } else {
            let Some(raw_id) = find_sealed_raw_block_segment_in_slice(settled_raw_entries, height)
            else {
                continue;
            };
            let reader = open_raw_block_reader(ctx.db, ctx.segment_cache, raw_id)?;
            active_reader = Some((
                raw_id.start_height,
                raw_id.end_block.height,
                Arc::clone(&reader),
            ));
            reader
        };
        let tx_indices = items.iter().map(|(tx_idx, _)| *tx_idx).collect::<Vec<_>>();
        let txs = match raw_reader.read_raw_transactions_in_block(height, &tx_indices) {
            Ok(txs) => txs,
            Err(SettledRawBlockSegmentError::TransactionIndexOutOfRange { .. }) => {
                for (tx_idx, slot_idx) in items {
                    match raw_reader.read_raw_transaction(height, tx_idx) {
                        Ok(bytes) => assign_tx_blob(slots, slot_idx, bytes),
                        Err(SettledRawBlockSegmentError::TransactionIndexOutOfRange { .. }) => {}
                        Err(err) => {
                            return Err(CanonicalStoreError::from(SettledSegmentsError::RawBlock(
                                err,
                            )));
                        }
                    }
                }
                continue;
            }
            Err(err) => {
                return Err(CanonicalStoreError::from(SettledSegmentsError::RawBlock(
                    err,
                )));
            }
        };
        for ((_, slot_idx), bytes) in items.into_iter().zip(txs) {
            assign_tx_blob(slots, slot_idx, bytes);
        }
    }
    Ok(())
}

fn populate_live_raw_tx_groups(
    db: &DB,
    live_groups: BTreeMap<BlockHeight, Vec<(u32, usize)>>,
    read_options: &ReadOptions,
    slots: &mut [Option<LocatedTransactionBlob>],
) -> Result<(), CanonicalStoreError> {
    if live_groups.is_empty() {
        return Ok(());
    }
    let heights = live_groups.keys().copied().collect::<Vec<_>>();
    let rows = fetch_height_batch_pinned(
        db,
        LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY,
        &heights,
        read_options,
        "transaction blob batch read",
    )?;
    for ((_, items), row) in live_groups.into_iter().zip(rows) {
        let Some(encoded) = row? else {
            continue;
        };
        let raw_block = LiveTailRawBlock::decode_v1(encoded.as_ref())?;
        for (tx_idx, slot_idx) in items {
            let Ok(idx) = usize::try_from(tx_idx) else {
                continue;
            };
            if idx < raw_block.tx_slices.len() {
                let bytes = raw_block.read_verified_raw_transaction(idx)?;
                assign_tx_blob(slots, slot_idx, bytes);
            }
        }
    }
    Ok(())
}

fn assign_tx_blob(
    slots: &mut [Option<LocatedTransactionBlob>],
    slot_idx: usize,
    raw_bytes: Vec<u8>,
) {
    if let Some(Some((location, blob_slot))) = slots.get_mut(slot_idx) {
        *blob_slot = Some(TransactionBlobArtifact::new(*location, raw_bytes));
    }
}

/// Reads commitment-tree tip metadata for `tip` across settled segments and `live_tail_block`.
pub(in crate::canonical_store) fn read_persisted_tip_metadata(
    ctx: SegmentStoreContext<'_>,
    tip: BlockId,
) -> Result<ChainTipMetadata, CanonicalStoreError> {
    let compact =
        read_compact_block_split_with_options(ctx, tip.height, &ctx.uncached_read_options())?
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("published tip compact block is absent")
            })?;
    if compact.height() != tip.height || compact.block_hash() != tip.hash {
        return Err(CanonicalStoreError::block_load_sequence(
            "published tip compact block has the wrong canonical identity",
        ));
    }
    let metadata = compact.chain_metadata();
    Ok(ChainTipMetadata::new(
        metadata.sapling_commitment_tree_size,
        metadata.orchard_commitment_tree_size,
        metadata.ironwood_commitment_tree_size,
    ))
}

/// Rewrites `segments-manifest.json` atomically from `settled_segment_index` and
/// `settled_raw_block_segment_index`.
pub(in crate::canonical_store) fn sync_segments_manifest_from_db(
    db: &DB,
    network: Network,
) -> Result<CanonicalSegmentsManifest, CanonicalStoreError> {
    let entries = read_all_settled_segment_entries(db)?;
    let raw_block_entries = read_all_settled_raw_block_entries(
        db,
        entries.first().map(|entry| entry.start_height),
        entries.last().map(|entry| entry.end_block),
    )?;
    if let Some(entries_net) = validate_contiguous_index_entries(&entries)?
        && entries_net != network
    {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "settled segment network {entries_net:?} disagrees with store network {network:?}"
            ),
        });
    }
    let manifest = CanonicalSegmentsManifest::from_entries_with_raw_blocks(
        network,
        entries,
        raw_block_entries,
    )?;
    write_segments_manifest_atomic(db.path(), &manifest)?;
    Ok(manifest)
}

pub(in crate::canonical_store) type VerifiedColdSegments = (
    Vec<SettledSegmentIndexEntry>,
    Vec<RawBlockSegmentIdentity>,
    Arc<SettledSegmentReaderCache>,
);

/// Verifies settled segment indexes, manifest, and pinned segment files into a shared cache.
///
/// Checks `settled_segment_index`, `settled_raw_block_segment_index`,
/// `segments-manifest.json`, and every pinned segment file into one shared
/// [`SettledSegmentReaderCache`], validating module parity against `stored_set`.
pub(in crate::canonical_store) fn verify_cold_segments_and_manifest(
    store_root: &Path,
    db: &DB,
    expected_network: Network,
    stored_set: CanonicalStoredSet,
) -> Result<VerifiedColdSegments, CanonicalStoreError> {
    let entries = read_all_settled_segment_entries(db)?;
    let raw_block_entries = read_all_settled_raw_block_entries(
        db,
        entries.first().map(|entry| entry.start_height),
        entries.last().map(|entry| entry.end_block),
    )?;
    let expected_modules = segment_modules_for_stored_set(stored_set);
    for entry in &entries {
        if entry.has_supplement != expected_modules.supplement {
            return Err(CanonicalStoreError::SettledSegment {
                reason: format!(
                    "settled segment {}..={} supplement flag {} disagrees with stored set {:?}",
                    entry.start_height.value(),
                    entry.end_block.height.value(),
                    entry.has_supplement,
                    expected_modules
                ),
            });
        }
    }
    if expected_modules.raw_bodies && !entries.is_empty() && raw_block_entries.is_empty() {
        return Err(CanonicalStoreError::SettledSegment {
            reason: "raw_bodies enabled on stored set but settled_raw_block_segment_index is empty"
                .to_owned(),
        });
    }
    if !expected_modules.raw_bodies && !raw_block_entries.is_empty() {
        return Err(CanonicalStoreError::SettledSegment {
            reason:
                "raw_bodies disabled on stored set but settled_raw_block_segment_index is non-empty"
                    .to_owned(),
        });
    }
    let manifest = read_segments_manifest(store_root)?;
    if manifest.network != expected_network {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "segments manifest network {:?} disagrees with expected store network {:?}",
                manifest.network, expected_network
            ),
        });
    }
    require_segment_files_indexed(store_root, &entries, &raw_block_entries)?;
    if manifest.entries != entries {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "segments manifest entries ({}) disagree with settled_segment_index ({})",
                manifest.entries.len(),
                entries.len()
            ),
        });
    }
    if manifest.raw_block_entries != raw_block_entries {
        return Err(CanonicalStoreError::SettledSegment {
            reason: format!(
                "segments manifest raw_block_entries ({}) disagree with settled_raw_block_segment_index ({})",
                manifest.raw_block_entries.len(),
                raw_block_entries.len()
            ),
        });
    }
    let segment_cache =
        SettledSegmentReaderCache::with_admitted_corpus(store_root, &entries, &raw_block_entries)?;
    verify_pinned_segments_into_cache(&entries, &raw_block_entries, false, &segment_cache)?;
    Ok((entries, raw_block_entries, segment_cache))
}

fn decode_block_header_record(
    height: BlockHeight,
    encoded: &[u8],
) -> Result<BlockHeaderArtifact, CanonicalStoreError> {
    if encoded.len() != BLOCK_HEADER_VALUE_LEN {
        return Err(CanonicalStoreError::publication(
            "block header is not the exact version-1 value",
        ));
    }
    let mut cursor = ByteReader::new(encoded);
    let block_hash_bytes = cursor.read_array::<32>("block_header.block_hash")?;
    let block_hash = decode_internal_block_hash(&block_hash_bytes).map_err(|source| {
        CanonicalStoreError::publication(format!("invalid block_header block_hash: {source}"))
    })?;
    let parent_hash_bytes = cursor.read_array::<32>("block_header.parent_hash")?;
    let parent_hash = decode_internal_block_hash(&parent_hash_bytes).map_err(|source| {
        CanonicalStoreError::publication(format!("invalid block_header parent_hash: {source}"))
    })?;
    let merkle_root_hash = cursor.read_array::<32>("block_header.merkle_root_hash")?;
    let commitment_bytes = cursor.read_array::<32>("block_header.commitment_bytes")?;
    let block_time = i64::from_le_bytes(cursor.read_array::<8>("block_header.block_time")?);
    let bits = u32::from_le_bytes(cursor.read_array::<4>("block_header.bits")?);
    let nonce = cursor.read_array::<32>("block_header.nonce")?;
    let version = u32::from_le_bytes(cursor.read_array::<4>("block_header.version")?);
    let block_size_bytes =
        u64::from_le_bytes(cursor.read_array::<8>("block_header.block_size_bytes")?);
    cursor.finish("block_header")?;
    Ok(BlockHeaderArtifact::new(
        height,
        block_hash,
        parent_hash,
        merkle_root_hash,
        commitment_bytes,
        block_time,
        bits,
        nonce,
        version,
        block_size_bytes,
    ))
}

fn verify_block_blob_identity(
    facts: &CanonicalBlockFacts,
    blob: &BlockBlobArtifact,
) -> Result<(), CanonicalStoreError> {
    let header = &facts.block_header;
    if blob.height != header.height
        || blob.block_hash != header.block_hash
        || blob.parent_hash != header.parent_hash
        || SerializedBytesDigest::from_serialized_bytes(&blob.raw_block_bytes)
            != facts.serialized_bytes_digest
    {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} raw block blob does not match canonical facts",
            header.height.value()
        )));
    }
    Ok(())
}

fn verify_tx_blobs_against_facts(
    facts: &CanonicalBlockFacts,
    transaction_blobs: &[TransactionBlobArtifact],
) -> Result<(), CanonicalStoreError> {
    let header = &facts.block_header;
    if transaction_blobs.len() != facts.transactions.len() {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} transaction blob count {} differs from facts count {}",
            header.height.value(),
            transaction_blobs.len(),
            facts.transactions.len()
        )));
    }
    for (tx_idx, (tx_facts, blob)) in facts.transactions.iter().zip(transaction_blobs).enumerate() {
        let expected_idx = u32::try_from(tx_idx).map_err(|_| {
            CanonicalStoreError::block_load_sequence("transaction index exceeds u32::MAX")
        })?;
        let loc = blob.location;
        if loc.transaction_id != tx_facts.public_facts.transaction_id
            || loc.block_height != header.height
            || loc.block_hash != header.block_hash
            || loc.tx_index_in_block != expected_idx
            || SerializedBytesDigest::from_serialized_bytes(&blob.raw_transaction_bytes)
                != tx_facts.serialized_bytes_digest
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} transaction {expected_idx} blob disagrees with canonical facts",
                header.height.value()
            )));
        }
    }
    Ok(())
}

fn verify_consensus_tail_slices(
    raw_block_bytes: &[u8],
    transaction_blobs: &[TransactionBlobArtifact],
) -> Result<Vec<RawBlockTransactionSlice>, CanonicalStoreError> {
    let total_tx_bytes = transaction_blobs.iter().try_fold(0_usize, |sum, blob| {
        sum.checked_add(blob.raw_transaction_bytes.len())
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("raw transaction bytes exceed usize::MAX")
            })
    })?;
    let tail_start = raw_block_bytes
        .len()
        .checked_sub(total_tx_bytes)
        .ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(
                "raw block bytes are shorter than concatenated transaction blobs",
            )
        })?;
    let mut slices = Vec::with_capacity(transaction_blobs.len());
    let mut cursor = tail_start;
    for blob in transaction_blobs {
        let len = blob.raw_transaction_bytes.len();
        let end = cursor.checked_add(len).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence("raw tx tail slice range overflow")
        })?;
        let observed_slice = raw_block_bytes.get(cursor..end).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence("raw tx tail slice out of block bounds")
        })?;
        if observed_slice != blob.raw_transaction_bytes.as_slice() {
            return Err(CanonicalStoreError::block_load_sequence(
                "raw transaction bytes do not match consensus tail slice of raw block",
            ));
        }
        let offset_u32 = u32::try_from(cursor).map_err(|_| {
            CanonicalStoreError::block_load_sequence("raw tx slice offset exceeds u32::MAX")
        })?;
        let len_u32 = u32::try_from(len).map_err(|_| {
            CanonicalStoreError::block_load_sequence("raw tx slice length exceeds u32::MAX")
        })?;
        slices.push(RawBlockTransactionSlice::new(offset_u32, len_u32));
        cursor = end;
    }
    Ok(slices)
}

#[cfg(test)]
mod tests {
    use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
    use rust_rocksdb::{ColumnFamilyDescriptor, Options};
    use tempfile::TempDir;
    use zinder_canonical_facts::{
        CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
        CanonicalTransactionFacts, decode_canonical_block_replay, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHash, CanonicalHistoryBounds, ChainEpochId, CompactTransparentOutput,
        ConsensusBranchId, LockTime, PrivacyShape, TransactionComponentCounts, TransactionId,
        TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
        TransactionVersion, TransparentOutputFact,
    };

    use super::super::super::{
        CANONICAL_STORE_SCHEMA_VERSION, CanonicalSequenceCheckpoint, CanonicalStoreReadyEvidence,
        block_load::encode_block_header,
        block_replay::{
            CanonicalReplayRangeScan, CanonicalReplayScan, validate_persisted_block_replays,
        },
        settled_segments::{
            layout::SettledSegmentFilePaths,
            replace_segment_file,
            sealer::{SettledSegmentBlockInput, SettledSegmentSealer, SettledSegmentSealerConfig},
        },
        stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
    };
    use super::*;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn open_bridge_test_db(path: &Path) -> Result<DB, Box<dyn std::error::Error>> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let descriptors = CANONICAL_DATA_COLUMN_FAMILIES
            .map(|name| ColumnFamilyDescriptor::new(name, Options::default()));
        Ok(DB::open_cf_descriptors(&opts, path, descriptors)?)
    }

    fn bridge_tx_fixture(
        txid: TransactionId,
        height: BlockHeight,
        block_hash: BlockHash,
        tx_index: u32,
        tx_bytes: &[u8],
    ) -> Result<
        (
            zinder_core::CompactTransaction,
            CanonicalTransactionFacts,
            TransactionBlobArtifact,
        ),
        Box<dyn std::error::Error>,
    > {
        let loc = TransactionLocation::new(txid, height, block_hash, tx_index);
        let script = vec![0x51];
        let compact_tx = zinder_core::CompactTransaction {
            index: u64::from(tx_index),
            transaction_id: txid,
            data: zinder_core::CompactTransactionData {
                fee_zat: Some(100),
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: 5_000,
                    script_pub_key: script.clone(),
                }],
                ..Default::default()
            },
        };
        let tx_fact = CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: txid,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::V5,
                consensus_branch_id: Some(ConsensusBranchId::new(0xc2d6_d0b4)),
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: u32::try_from(tx_bytes.len())?,
                counts: TransactionComponentCounts {
                    transparent_input_count: 0,
                    transparent_output_count: 1,
                    sapling_spend_count: 0,
                    sapling_output_count: 0,
                    orchard_action_count: 0,
                    ironwood_action_count: 0,
                    sprout_joinsplit_count: 0,
                    transparent_legacy_input_size_bytes: 0,
                    transparent_pq_input_size_bytes: 0,
                    transparent_output_size_bytes: 10,
                },
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::TransparentOnly,
                is_coinbase: false,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(tx_bytes),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::new(0, 0, 0, 0),
            transparent_inputs: Vec::new(),
            transparent_outputs: vec![TransparentOutputFact::script(0, 5_000, script)],
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        };
        let blob = TransactionBlobArtifact::new(loc, tx_bytes.to_vec());
        Ok((compact_tx, tx_fact, blob))
    }

    fn bridge_block_hashes(height_num: u32) -> (BlockHash, BlockHash) {
        let mut hash_bytes = [0_u8; 32];
        hash_bytes[0] = 0xa5;
        hash_bytes[1..5].copy_from_slice(&height_num.to_be_bytes());
        let block_hash = BlockHash::from_bytes(hash_bytes);
        let mut prev_bytes = [0_u8; 32];
        prev_bytes[0] = 0xa5;
        prev_bytes[1..5].copy_from_slice(&height_num.saturating_sub(1).to_be_bytes());
        let parent_hash = if height_num == 0 {
            BlockHash::from_bytes([0_u8; 32])
        } else {
            BlockHash::from_bytes(prev_bytes)
        };
        (block_hash, parent_hash)
    }

    fn bridge_compact_block(
        height_num: u32,
        block_hash: BlockHash,
        parent_hash: BlockHash,
        compact_txs: Vec<zinder_core::CompactTransaction>,
    ) -> Result<(CompactBlock, ChainTipMetadata), Box<dyn std::error::Error>> {
        let height = BlockHeight::new(height_num);
        let tip_metadata = ChainTipMetadata::new(height_num, height_num * 2, height_num * 3);
        let compact_meta = zinder_core::CompactChainMetadata {
            sapling_commitment_tree_size: tip_metadata.sapling_commitment_tree_size,
            orchard_commitment_tree_size: tip_metadata.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: tip_metadata.ironwood_commitment_tree_size,
        };
        let compact_block = CompactBlock::new(
            BlockId::new(height, block_hash),
            parent_hash,
            1_700_000_000 + height_num,
            compact_txs,
            compact_meta,
        )?;
        Ok((compact_block, tip_metadata))
    }

    type BridgeBlockFixture = (CanonicalBuildBlock, Vec<Vec<u8>>);

    fn bridge_block_fixture(
        height_num: u32,
        tx_count: u32,
    ) -> Result<BridgeBlockFixture, Box<dyn std::error::Error>> {
        let height = BlockHeight::new(height_num);
        let (block_hash, parent_hash) = bridge_block_hashes(height_num);
        let mut compact_txs = Vec::new();
        let mut tx_facts = Vec::new();
        let mut tx_blobs = Vec::new();
        let mut raw_tx_list = Vec::new();
        let mut raw_block_bytes = b"hdr:".to_vec();
        for tx_idx in 0..tx_count {
            let tx_bytes = format!("tx-payload-{height_num}-{tx_idx}").into_bytes();
            let mut txid_bytes = [0_u8; 32];
            txid_bytes[0] = u8::try_from(height_num % 200).unwrap_or(1);
            txid_bytes[1] = u8::try_from(tx_idx + 1).unwrap_or(1);
            let txid = TransactionId::from_bytes(txid_bytes);
            let (compact_tx, tx_fact, blob) =
                bridge_tx_fixture(txid, height, block_hash, tx_idx, &tx_bytes)?;
            compact_txs.push(compact_tx);
            tx_facts.push(tx_fact);
            tx_blobs.push(blob);
            raw_block_bytes.extend_from_slice(&tx_bytes);
            raw_tx_list.push(tx_bytes);
        }
        let header = BlockHeaderArtifact::new(
            height,
            block_hash,
            parent_hash,
            [0x11; 32],
            [0x22; 32],
            i64::from(1_700_000_000 + height_num),
            0x1f07_ffff,
            [0x33; 32],
            4,
            u64::try_from(raw_block_bytes.len())?,
        );
        let facts = CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&raw_block_bytes),
            transactions: tx_facts,
        };
        let (compact_block, tip_metadata) =
            bridge_compact_block(height_num, block_hash, parent_hash, compact_txs)?;
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        let build_block = CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block,
            tip_metadata,
            tree_state_checkpoint: None,
            transaction_blobs: tx_blobs,
            block_blob: Some(BlockBlobArtifact::new(
                height,
                block_hash,
                parent_hash,
                raw_block_bytes,
            )),
        };
        Ok((build_block, raw_tx_list))
    }

    type SealedSeedFixture = (
        Vec<SettledSegmentIndexEntry>,
        Vec<Vec<u8>>,
        Vec<Vec<Vec<u8>>>,
    );

    fn seed_settled_replay(
        db: &DB,
        stride: u32,
        segment_count: u32,
    ) -> Result<Vec<ValidatedCanonicalBlockReplay>, Box<dyn std::error::Error>> {
        let header_cf = db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("header cf missing")?;
        let index_cf = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("index cf missing")?;
        let modules = SettledSegmentModules {
            supplement: true,
            raw_bodies: false,
        };
        let config = SettledSegmentSealerConfig::new(Network::ZcashRegtest, 1, modules)
            .with_segment_blocks(stride);
        let mut sealer = SettledSegmentSealer::new(db.path(), config, None)?;
        let mut expected = Vec::new();
        for height in 1..=stride * segment_count {
            let (block, _) = bridge_block_fixture(height, 2)?;
            let header = &block.facts.block_header;
            db.put_cf(
                &header_cf,
                encode_height_key_ascending(header.height),
                encode_block_header(header),
            )?;
            expected.push(decode_canonical_block_replay(
                block.replay_envelope.as_bytes(),
            )?);
            let batch = sealer.push_block(SettledSegmentBlockInput {
                compact_block: block.compact_block,
                native_bytes: 512,
                canonical_facts: block.facts,
                raw_block: None,
            })?;
            for entry in batch.entries {
                db.put_cf(
                    &index_cf,
                    encode_height_key_ascending(entry.start_height),
                    entry.encode_v1()?,
                )?;
            }
        }
        Ok(expected)
    }

    #[test]
    fn settled_replay_matches_full_facts_across_partial_segments_without_shielded_files()
    -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let expected = seed_settled_replay(&db, 272, 2)?;
        let entries = read_all_settled_segment_entries(&db)?;
        assert_eq!(entries.len(), 2);
        for entry in &entries {
            std::fs::remove_file(SettledSegmentFilePaths::for_entry(dir.path(), entry)?.shielded)?;
        }
        let cache = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&cache),
            sealed_segments: Some(&entries),
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        let checkpoint = entries[1].end_sequence_checkpoint;
        let first = &expected[0].facts().block_header;
        let ready = CanonicalStoreReadyEvidence {
            schema_version: crate::CANONICAL_STORE_SCHEMA_VERSION,
            first_retained_block: BlockId::new(first.height, first.block_hash),
            visible_tip: checkpoint.through(),
            visible_epoch: ChainEpochId::new(1),
            visible_event_sequence: 1,
            visible_block_count: checkpoint.retained_block_count(),
            block_digest_version: CanonicalBlockFactsDigestVersion::CURRENT,
            replay_format_version: CanonicalBlockReplayFormatVersion::CURRENT,
            sequence_digest_version: checkpoint.sequence_digest().version(),
            visible_sequence_digest: checkpoint.sequence_digest().as_bytes(),
            visible_logical_replay_bytes: checkpoint.logical_replay_bytes(),
            sequence_checkpoint: checkpoint,
            construction_manifest_version: crate::CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION,
            construction_manifest_sha256: [0; 32],
        };
        let full = CanonicalReplayScan::new(ctx, &ready)?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(full, expected);
        let range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(274));
        let partial =
            CanonicalReplayRangeScan::new(ctx, &ready, range)?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(partial, expected[1..274]);
        // A smaller settled batch reconstructs only that many blocks ahead
        // and still yields the same connected range.
        let mut batched =
            CanonicalReplayRangeScan::new(ctx, &ready, range)?.with_settled_batch_blocks(8);
        let first_batched = batched.next().ok_or("the batched scan yielded nothing")??;
        assert_eq!(batched.buffered_blocks(), 7);
        let batched = std::iter::once(Ok(first_batched))
            .chain(batched)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(batched, expected[1..274]);
        assert_eq!(
            read_replay_step_split(ctx, range.end)?.replay,
            expected[273]
        );
        let persisted = validate_persisted_block_replays(ctx)?;
        assert_eq!(persisted.sequence_digest, checkpoint.sequence_digest());

        let family = db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("header cf missing")?;
        let mut malformed_key = encode_height_key_ascending(entries[0].end_block.height).to_vec();
        malformed_key.push(0);
        db.put_cf(&family, malformed_key, [0xff])?;
        assert!(matches!(
            CanonicalReplayRangeScan::new(ctx, &ready, range)?.collect::<Result<Vec<_>, _>>(),
            Err(CanonicalStoreError::BlockReplaySequenceInvalid { .. })
        ));
        Ok(())
    }

    fn ready_at_settled_checkpoint(
        first: BlockId,
        checkpoint: CanonicalSequenceCheckpoint,
    ) -> CanonicalStoreReadyEvidence {
        CanonicalStoreReadyEvidence {
            schema_version: crate::CANONICAL_STORE_SCHEMA_VERSION,
            first_retained_block: first,
            visible_tip: checkpoint.through(),
            visible_epoch: ChainEpochId::new(1),
            visible_event_sequence: 1,
            visible_block_count: checkpoint.retained_block_count(),
            block_digest_version: CanonicalBlockFactsDigestVersion::CURRENT,
            replay_format_version: CanonicalBlockReplayFormatVersion::CURRENT,
            sequence_digest_version: checkpoint.sequence_digest().version(),
            visible_sequence_digest: checkpoint.sequence_digest().as_bytes(),
            visible_logical_replay_bytes: checkpoint.logical_replay_bytes(),
            sequence_checkpoint: checkpoint,
            construction_manifest_version: crate::CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION,
            construction_manifest_sha256: [0; 32],
        }
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one sealed fixture covers every height, every segment end, and a forged checkpoint"
    )]
    fn settled_prefix_checkpoints_are_bracketed_by_persisted_segment_checkpoints() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let expected = seed_settled_replay(&db, 4, 3)?;
        let entries = read_all_settled_segment_entries(&db)?;
        assert_eq!(entries.len(), 3);
        let cache = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&cache),
            sealed_segments: Some(&entries),
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        let first_header = &expected[0].facts().block_header;
        let first = BlockId::new(first_header.height, first_header.block_hash);
        let settled = entries[2].end_sequence_checkpoint;
        let ready = ready_at_settled_checkpoint(first, settled);

        let mut digest = zinder_canonical_facts::CanonicalBlockFactsSequenceDigestBuilder::new(
            zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::V1,
        );
        for (index, replay) in expected.iter().enumerate() {
            digest.try_append(replay.reference_digest())?;
            let header = &replay.facts().block_header;
            let checkpoint = super::super::super::settled_prefix::settled_prefix_checkpoint(
                ctx,
                &entries,
                &ready,
                header.height,
            )?;
            assert_eq!(
                checkpoint.through(),
                BlockId::new(header.height, header.block_hash)
            );
            assert_eq!(checkpoint.retained_block_count(), u64::try_from(index)? + 1);
            assert_eq!(checkpoint.sequence_digest(), digest.clone().finish());
        }
        for entry in &entries {
            assert_eq!(
                super::super::super::settled_prefix::settled_prefix_checkpoint(
                    ctx,
                    &entries,
                    &ready,
                    entry.end_block.height,
                )?,
                entry.end_sequence_checkpoint
            );
        }
        for unavailable in [BlockHeight::new(0), BlockHeight::new(13)] {
            assert!(matches!(
                super::super::super::settled_prefix::settled_prefix_checkpoint(
                    ctx,
                    &entries,
                    &ready,
                    unavailable,
                ),
                Err(CanonicalStoreError::SettledPrefixUnavailable { .. })
            ));
        }

        // A segment checkpoint that disagrees with its rows is refused at its
        // own end height and at every height its replay brackets, including
        // the next segment, which replays from it. Heights the forged
        // checkpoint does not bracket, and the settled tip, still resolve.
        let mut forged = entries.clone();
        let original = forged[1].end_sequence_checkpoint;
        assert_eq!(original.through().height, BlockHeight::new(8));
        forged[1].end_sequence_checkpoint = CanonicalSequenceCheckpoint::from_admitted_parts(
            original.through(),
            original.retained_block_count(),
            zinder_canonical_facts::CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                original.sequence_digest().version(),
                original.sequence_digest().block_count(),
                [0xee; 32],
            ),
            original.logical_replay_bytes(),
        );
        for height in 5..=11 {
            assert!(
                matches!(
                    super::super::super::settled_prefix::settled_prefix_checkpoint(
                        ctx,
                        &forged,
                        &ready,
                        BlockHeight::new(height),
                    ),
                    Err(CanonicalStoreError::BlockReplaySequenceInvalid { .. })
                ),
                "forged segment checkpoint was accepted at height {height}"
            );
        }
        for height in [1, 4, 12] {
            assert!(
                super::super::super::settled_prefix::settled_prefix_checkpoint(
                    ctx,
                    &forged,
                    &ready,
                    BlockHeight::new(height),
                )
                .is_ok(),
                "height {height} lies outside the forged bracket"
            );
        }
        Ok(())
    }

    #[test]
    fn settled_replay_rejects_a_header_key_after_maximum_height() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let family = db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("header cf missing")?;
        let (mut block, _) = bridge_block_fixture(1, 1)?;
        let height = BlockHeight::new(u32::MAX);
        block.facts.block_header.height = height;
        let key = encode_height_key_ascending(height);
        db.put_cf(&family, key, encode_block_header(&block.facts.block_header))?;
        let range = BlockHeightRange::inclusive(height, height);
        assert_eq!(read_replay_headers(&db, range)?, [block.facts.block_header]);

        let mut malformed_key = key.to_vec();
        malformed_key.push(0);
        db.put_cf(&family, malformed_key, [0xff])?;
        assert!(matches!(
            read_replay_headers(&db, range),
            Err(CanonicalStoreError::BlockReplaySequenceInvalid { .. })
        ));
        Ok(())
    }

    #[test]
    fn settled_replay_rejects_missing_and_corrupt_header_rows() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let expected = seed_settled_replay(&db, 3, 1)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: None,
            sealed_segments: Some(&entries),
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        let supplement = open_replay_supplement_reader(ctx, &entries[0])?;
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
        let family = db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("header cf missing")?;
        let test_ctx = SegmentStoreContext {
            db: &db,
            segment_cache: None,
            sealed_segments: None,
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        for replay in &expected {
            let header = &replay.facts().block_header;
            let key = encode_height_key_ascending(header.height);
            db.delete_cf(&family, key)?;
            assert!(matches!(
                reconstruct_replay_range_from_segment(test_ctx, &supplement, range),
                Err(CanonicalStoreError::BlockReplaySequenceInvalid { .. })
            ));
            db.put_cf(&family, key, [0xff])?;
            let error = reconstruct_replay_range_from_segment(test_ctx, &supplement, range)
                .err()
                .ok_or("malformed header accepted")?;
            assert!(
                error
                    .to_string()
                    .contains("block header is not the exact version-1 value")
            );
            db.put_cf(&family, key, encode_block_header(header))?;
        }

        let header = &expected[1].facts().block_header;
        let key = encode_height_key_ascending(header.height);
        let mut malformed_key = key.to_vec();
        malformed_key.push(0);
        db.put_cf(&family, &malformed_key, encode_block_header(header))?;
        assert!(matches!(
            reconstruct_replay_range_from_segment(test_ctx, &supplement, range),
            Err(CanonicalStoreError::BlockReplaySequenceInvalid { .. })
        ));
        db.delete_cf(&family, malformed_key)?;

        let mut wrong_hash = header.clone();
        wrong_hash.block_hash = BlockHash::from_bytes([0xff; 32]);
        let mut wrong_parent = header.clone();
        wrong_parent.parent_hash = BlockHash::from_bytes([0xff; 32]);
        let mut wrong_time = header.clone();
        wrong_time.block_time += 1;
        for wrong_header in [wrong_hash, wrong_parent, wrong_time] {
            db.put_cf(&family, key, encode_block_header(&wrong_header))?;
            let error = reconstruct_replay_range_from_segment(test_ctx, &supplement, range)
                .err()
                .ok_or("mismatched header accepted")?;
            assert!(
                error
                    .to_string()
                    .contains("disagrees with ZSTSUP01 envelope")
            );
        }
        Ok(())
    }

    #[test]
    fn settled_replay_requires_authentic_supplement_chunks() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        seed_settled_replay(&db, 3, 1)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: None,
            sealed_segments: Some(&entries),
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        let entry = &entries[0];
        let height = entry.start_height;
        let reader = open_replay_supplement_reader(ctx, entry)?;
        let plan = reader.index().plan_block_range(height, height)?;
        let chunk = plan.chunks().first().ok_or("missing supplement chunk")?;
        let chunk_offset = usize::try_from(chunk.compressed_range().offset)?;
        drop(reader);

        let path = SettledSegmentFilePaths::for_entry(dir.path(), entry)?
            .supplement
            .ok_or("missing supplement path")?;
        let mut bytes = std::fs::read(&path)?;
        std::fs::remove_file(&path)?;
        assert!(matches!(
            read_replay_step_split(ctx, height),
            Err(CanonicalStoreError::SettledSegment { .. })
        ));
        bytes[chunk_offset] ^= 0xff;
        std::fs::write(path, bytes)?;
        let error = read_replay_step_split(ctx, height)
            .err()
            .ok_or("corrupt supplement accepted")?;
        assert!(
            error
                .to_string()
                .contains("supplement chunk 0 SHA-256 digest mismatch")
        );
        Ok(())
    }

    fn seed_segment_and_live_tail_db(
        dir: &Path,
        db: &DB,
        stored_all: CanonicalStoredSet,
        settled_blocks: u32,
    ) -> Result<SealedSeedFixture, Box<dyn std::error::Error>> {
        let header_cf = db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("header cf missing")?;
        let live_cf = db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live cf missing")?;
        let live_raw_cf = db
            .cf_handle(LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY)
            .ok_or("live raw cf missing")?;
        let index_cf = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("index cf missing")?;
        let raw_index_cf = db
            .cf_handle(SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("raw index cf missing")?;
        let modules = segment_modules_for_stored_set(stored_all);
        let config = SettledSegmentSealerConfig::new(
            Network::ZcashRegtest,
            CANONICAL_STORE_SCHEMA_VERSION,
            modules,
        )
        .with_segment_blocks(2);
        let mut sealer = SettledSegmentSealer::new(dir, config, None)?;
        let mut expected_txs = Vec::new();
        let mut expected_blocks = Vec::new();
        let mut sealed_entries = Vec::new();
        for h in 1..=settled_blocks + 1 {
            let (blk, tx_raws) = bridge_block_fixture(h, 2)?;
            let key = encode_height_key_ascending(BlockHeight::new(h));
            db.put_cf(
                &header_cf,
                key,
                encode_block_header(&blk.facts.block_header),
            )?;
            if h <= settled_blocks {
                let (input, raw_bytes) = bridge_settled_input(blk)?;
                expected_blocks.push(raw_bytes);
                expected_txs.push(tx_raws);
                let batch = sealer.push_block(input)?;
                for entry in batch.entries {
                    db.put_cf(
                        &index_cf,
                        encode_height_key_ascending(entry.start_height),
                        entry.encode_v1()?,
                    )?;
                    sealed_entries.push(entry);
                }
                for raw_entry in batch.raw_block_entries {
                    db.put_cf(
                        &raw_index_cf,
                        encode_height_key_ascending(raw_entry.start_height),
                        super::super::layout::encode_raw_block_index_entry_v1(&raw_entry)?,
                    )?;
                }
            } else {
                let live_bytes = blk
                    .block_blob
                    .as_ref()
                    .ok_or("missing live block blob")?
                    .raw_block_bytes
                    .clone();
                expected_blocks.push(live_bytes);
                expected_txs.push(tx_raws);
                let encoded = encode_live_tail_from_build_block(&blk, stored_all)?;
                db.put_cf(&live_cf, key, encoded.block_bytes)?;
                if let Some(raw_bytes) = encoded.raw_block_bytes {
                    db.put_cf(&live_raw_cf, key, raw_bytes)?;
                }
            }
        }
        Ok((sealed_entries, expected_blocks, expected_txs))
    }

    fn bridge_settled_input(
        mut block: CanonicalBuildBlock,
    ) -> Result<(SettledSegmentBlockInput, Vec<u8>), Box<dyn std::error::Error>> {
        let mut blob = block.block_blob.take().ok_or("missing block blob")?;
        let raw_block = live_tail_raw_block_from_blobs(
            &block.facts,
            Some(&blob),
            &block.transaction_blobs,
            RawBlobRetention::All,
        )?;
        let raw_bytes = blob.raw_block_bytes.clone();
        blob.raw_block_bytes.push(0xff);
        assert!(
            live_tail_raw_block_from_blobs(
                &block.facts,
                Some(&blob),
                &block.transaction_blobs,
                RawBlobRetention::All,
            )
            .is_err()
        );
        Ok((
            SettledSegmentBlockInput {
                compact_block: block.compact_block,
                native_bytes: 512,
                canonical_facts: block.facts,
                raw_block,
            },
            raw_bytes,
        ))
    }

    #[test]
    fn split_reads_lazy_opening_and_grouped_batch_tx_reads_work() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        let (entries, expected_blocks, expected_txs) =
            seed_segment_and_live_tail_db(dir.path(), &db, stored_all, 2)?;
        let [entry] = entries.as_slice() else {
            return Err("expected one settled segment".into());
        };
        let manifest = sync_segments_manifest_from_db(&db, Network::ZcashRegtest)?;
        assert_eq!(manifest.sealed_tip, Some(entry.end_block));
        assert_eq!(read_sealed_tip_opt(&db, None)?, Some(entry.end_block));
        assert_eq!(
            find_sealed_segment_in_slice(&entries, BlockHeight::new(2)),
            Some(entry)
        );
        assert_eq!(
            find_sealed_segment_in_slice(&entries, BlockHeight::new(3)),
            None
        );

        let cache = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&cache),
            sealed_segments: Some(&entries),
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        assert_split_reads_and_lazy_raw_open(
            ctx,
            &cache,
            stored_all,
            &expected_blocks,
            &expected_txs,
        )?;
        assert_grouped_batch_and_tip_reads(&db, ctx, stored_all, &expected_txs)?;

        let stored_none = CanonicalStoredSet::for_history(
            RawBlobRetention::None,
            CanonicalHistoryBounds::complete(),
        );
        assert_eq!(
            read_raw_block_split(ctx, stored_none, BlockHeight::new(1))?,
            None
        );
        assert_eq!(
            read_raw_transaction_split(ctx, stored_none, BlockHeight::new(1), 0)?,
            None
        );
        Ok(())
    }

    #[test]
    fn settled_segment_metrics_follow_schema_v2_reads_and_eviction() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        seed_segment_and_live_tail_db(dir.path(), &db, stored_all, 4)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let [first, second] = entries.as_slice() else {
            return Err("expected two settled segments".into());
        };
        let raw_entries = read_unlinked_settled_raw_block_entries(&db)?;
        let recorder = PrometheusBuilder::new()
            .set_buckets_for_metric(Matcher::Suffix("_duration_seconds".to_owned()), &[1.0])?
            .build_recorder();
        let metrics = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let cache = SettledSegmentReaderCache::new(dir.path(), 1, false)?;
            let ctx = SegmentStoreContext {
                db: &db,
                segment_cache: Some(&cache),
                sealed_segments: None,
                sealed_raw_block_segments: None,
                snapshot: None,
            };
            let initial = metrics.render();
            assert_segment_cache_metrics(&initial, [0; 3], 0, 0)?;

            read_metrics_fixture_block(ctx, stored_all, first.start_height)?;
            let cold = metrics.render();
            read_metrics_fixture_block(ctx, stored_all, first.start_height)?;
            let warm = metrics.render();

            let readers = cache.get_or_open(first)?;
            let raw_reader = cache
                .get_or_open_raw_block(raw_entries.first().ok_or("expected first raw segment")?)?;
            let heap = [
                readers.shielded.index_heap_bytes(),
                readers
                    .supplement
                    .as_ref()
                    .ok_or("supplement reader")?
                    .index_heap_bytes(),
                raw_reader.index_heap_bytes(),
            ];
            assert!(heap.iter().all(|bytes| *bytes > 0));
            assert_segment_cache_metrics(&cold, heap, 0, 1)?;

            assert_segment_cache_metrics(&warm, heap, 1, 1)?;
            assert_segment_io_increased(&cold, &warm)?;

            let second_reader = open_shielded_segment_reader(ctx, second)?;
            let evicted = metrics.render();
            assert_segment_residency(
                &evicted,
                [second_reader.index_heap_bytes(), 0, heap[2]],
                [1, 1, 0],
            )?;
            assert!(!cache.contains_start_height(first.start_height));
            assert!(cache.contains_start_height(second.start_height));

            let second_raw = raw_entries.get(1).ok_or("expected second raw segment")?;
            let second_raw_reader = cache.get_or_open_raw_block(second_raw)?;
            assert_segment_residency(
                &metrics.render(),
                [
                    second_reader.index_heap_bytes(),
                    0,
                    second_raw_reader.index_heap_bytes(),
                ],
                [1; 3],
            )?;

            drop(cache);
            assert_segment_residency(&metrics.render(), [0; 3], [1; 3])?;
            Ok(())
        })
    }

    /// A settled `GetBlock` read records reader opens, read phases, and frame checks.
    ///
    /// A portable segment checks the payload digest on every read and the
    /// wire fields only on a row's first read.
    #[test]
    fn a_settled_block_read_records_opens_phases_and_frame_checks() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        seed_segment_and_live_tail_db(dir.path(), &db, stored_all, 4)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let first = entries.first().ok_or("expected a settled segment")?;
        let paths = SettledSegmentFilePaths::for_entry(dir.path(), first)?;
        for path in std::iter::once(paths.shielded).chain(paths.supplement) {
            replace_segment_file(&path, &std::fs::read(&path)?)?;
        }
        let recorder = PrometheusBuilder::new()
            .set_buckets_for_metric(Matcher::Suffix("_duration_seconds".to_owned()), &[1.0])?
            .build_recorder();
        let metrics = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let cache = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
            let ctx = SegmentStoreContext {
                db: &db,
                segment_cache: Some(&cache),
                sealed_segments: None,
                sealed_raw_block_segments: None,
                snapshot: None,
            };
            for _ in 0..2 {
                super::super::super::encoded_compact_range::encoded_compact_block_at_for_context(
                    ctx,
                    first.start_height,
                    crate::settled_supplement_segment::CompactBlockSpliceSelection::FULL_BLOCK,
                )?;
            }
            let rendered = metrics.render();
            let count = |metric: &str, labels: &[&str]| {
                rendered
                    .lines()
                    .filter(|line| line.starts_with(&format!("{metric}_count{{")))
                    .find(|line| labels.iter().all(|label| line.contains(label)))
                    .and_then(|line| line.rsplit_once(' '))
                    .and_then(|(_, count)| count.parse::<u64>().ok())
            };
            for kind in ["kind=\"shielded\"", "kind=\"supplement\""] {
                assert_eq!(
                    count(
                        "zinder_store_settled_segment_reader_open_duration_seconds",
                        &[kind, "integrity=\"portable\""],
                    ),
                    Some(1),
                    "one open of {kind}"
                );
            }
            for phase in ["shielded_reader", "supplement_reader", "shielded_slab"] {
                assert_eq!(
                    count(
                        "zinder_store_settled_unary_read_phase_duration_seconds",
                        &[&format!("phase=\"{phase}\"")],
                    ),
                    Some(2),
                    "two reads through {phase}"
                );
            }
            let frame_checks = |check: &str| {
                count(
                    "zinder_store_settled_segment_frame_check_duration_seconds",
                    &[&format!("check=\"{check}\""), "integrity=\"portable\""],
                )
            };
            assert_eq!(frame_checks("payload_digest"), Some(2));
            assert_eq!(frame_checks("wire"), Some(1));
            Ok(())
        })
    }

    /// A settled `GetBlock` records its read phases in the histograms its
    /// reader cache bound when it was created, not ones looked up per read.
    #[test]
    fn settled_block_read_phases_use_the_histograms_bound_with_the_cache() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        seed_segment_and_live_tail_db(dir.path(), &db, stored_all, 4)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let first = entries.first().ok_or("expected a settled segment")?;
        let bound = PrometheusBuilder::new().build_recorder();
        let cache = metrics::with_local_recorder(&bound, || {
            SettledSegmentReaderCache::new(dir.path(), 4, false)
        })?;
        let later = PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&later, || {
            super::super::super::encoded_compact_range::encoded_compact_block_at_for_context(
                SegmentStoreContext {
                    db: &db,
                    segment_cache: Some(&cache),
                    sealed_segments: None,
                    sealed_raw_block_segments: None,
                    snapshot: None,
                },
                first.start_height,
                crate::settled_supplement_segment::CompactBlockSpliceSelection::FULL_BLOCK,
            )
        })?;
        let phase_count = |rendered: &str| {
            rendered
                .lines()
                .find(|line| {
                    line.starts_with(
                        "zinder_store_settled_unary_read_phase_duration_seconds_count{phase=\"shielded_slab\"}",
                    )
                })
                .and_then(|line| line.rsplit_once(' '))
                .and_then(|(_, count)| count.parse::<u64>().ok())
        };
        assert_eq!(phase_count(&bound.handle().render()), Some(1));
        assert_eq!(phase_count(&later.handle().render()), None);
        Ok(())
    }

    /// Concurrent cold `GetBlock` reads of one stride open each reader once
    /// and start at most one thread between them to open the supplement.
    #[test]
    fn concurrent_cold_reads_of_one_stride_start_at_most_one_open_thread() -> TestResult {
        use super::super::layout::SettledSegmentKind;

        const READS: usize = 16;
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        seed_segment_and_live_tail_db(dir.path(), &db, stored_all, 4)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let first = entries.first().ok_or("expected a settled segment")?;
        let cache = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
        // Slow opens keep the first one in flight while the other reads arrive.
        cache.set_on_disk_open_hook(Some(Arc::new(|_| {
            std::thread::sleep(std::time::Duration::from_millis(20));
        })));
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&cache),
            sealed_segments: None,
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        let barrier = std::sync::Barrier::new(READS);
        let reads = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..READS)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        super::super::super::encoded_compact_range::encoded_compact_block_at_for_context(
                            ctx,
                            first.start_height,
                            crate::settled_supplement_segment::CompactBlockSpliceSelection::FULL_BLOCK,
                        )
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(std::thread::ScopedJoinHandle::join)
                .collect::<Vec<_>>()
        });
        for read in reads {
            read.map_err(|_| "a read thread panicked")??;
        }
        assert!(cache.open_helper_threads() <= 1);
        assert_eq!(cache.open_count(SettledSegmentKind::Shielded), 1);
        assert_eq!(cache.open_count(SettledSegmentKind::Supplement), 1);
        Ok(())
    }

    #[test]
    fn settled_segment_residency_gauges_preserve_other_caches_on_drop() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        seed_segment_and_live_tail_db(dir.path(), &db, stored_all, 4)?;
        let entries = read_all_settled_segment_entries(&db)?;
        let first = entries.first().ok_or("expected first settled segment")?;
        let raw_entries = read_unlinked_settled_raw_block_entries(&db)?;
        let first_raw = raw_entries.first().ok_or("expected first raw segment")?;
        let recorder = PrometheusBuilder::new()
            .set_buckets_for_metric(Matcher::Suffix("_duration_seconds".to_owned()), &[1.0])?
            .build_recorder();
        let metrics = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let cache_a = SettledSegmentReaderCache::new(dir.path(), 2, false)?;
            let cache_b = SettledSegmentReaderCache::new(dir.path(), 2, false)?;

            let readers = cache_a.get_or_open(first)?;
            let raw_reader = cache_a.get_or_open_raw_block(first_raw)?;
            let heap = [
                readers.shielded.index_heap_bytes(),
                readers
                    .supplement
                    .as_ref()
                    .ok_or("supplement reader")?
                    .index_heap_bytes(),
                raw_reader.index_heap_bytes(),
            ];
            let _ = cache_b.get_or_open(first)?;
            let _ = cache_b.get_or_open_raw_block(first_raw)?;

            let both = metrics.render();
            for (kind, bytes) in METRIC_KINDS.into_iter().zip(heap) {
                assert_eq!(segment_metric(&both, "cache_open_readers", kind)?, 2);
                assert_eq!(
                    segment_metric(&both, "cache_index_heap_bytes", kind)?,
                    u64::try_from(bytes)? * 2
                );
            }

            drop(cache_a);
            assert_segment_residency(&metrics.render(), heap, [0; 3])?;

            drop(cache_b);
            assert_segment_residency(&metrics.render(), [0; 3], [0; 3])?;
            Ok(())
        })
    }

    const METRIC_KINDS: [&str; 3] = ["shielded", "supplement", "block_blob"];

    fn read_metrics_fixture_block(
        ctx: SegmentStoreContext<'_>,
        stored: CanonicalStoredSet,
        height: BlockHeight,
    ) -> TestResult {
        assert!(read_compact_block_split(ctx, height)?.is_some());
        assert!(read_raw_block_split(ctx, stored, height)?.is_some());
        Ok(())
    }

    fn segment_metric(
        exposition: &str,
        suffix: &str,
        kind: &str,
    ) -> Result<u64, Box<dyn std::error::Error>> {
        let prefix = format!("zinder_store_settled_segment_{suffix}{{kind=\"{kind}\"}} ");
        let sample = exposition
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .ok_or_else(|| format!("missing metric {prefix}"))?;
        Ok(sample.parse()?)
    }

    fn assert_segment_residency(
        exposition: &str,
        heap: [usize; 3],
        evictions: [u64; 3],
    ) -> TestResult {
        for ((kind, bytes), evicted) in METRIC_KINDS.into_iter().zip(heap).zip(evictions) {
            assert_eq!(
                segment_metric(exposition, "cache_open_readers", kind)?,
                u64::from(bytes != 0)
            );
            assert_eq!(
                segment_metric(exposition, "cache_index_heap_bytes", kind)?,
                u64::try_from(bytes)?
            );
            assert_eq!(
                segment_metric(exposition, "cache_evictions_total", kind)?,
                evicted
            );
        }
        Ok(())
    }

    fn assert_segment_cache_metrics(
        exposition: &str,
        heap: [usize; 3],
        hits: u64,
        misses: u64,
    ) -> TestResult {
        assert_segment_residency(exposition, heap, [0; 3])?;
        for kind in METRIC_KINDS {
            assert_eq!(segment_metric(exposition, "cache_hits_total", kind)?, hits);
            assert_eq!(
                segment_metric(exposition, "cache_misses_total", kind)?,
                misses
            );
        }
        Ok(())
    }

    fn assert_segment_io_increased(cold: &str, warm: &str) -> TestResult {
        for kind in METRIC_KINDS {
            for metric in ["pread_bytes_total", "pread_duration_seconds_count"] {
                let before = segment_metric(cold, metric, kind)?;
                assert!(before > 0, "cold {kind} {metric}");
                assert!(
                    segment_metric(warm, metric, kind)? > before,
                    "warm {kind} {metric}"
                );
            }
        }
        Ok(())
    }

    fn assert_split_reads_and_lazy_raw_open(
        ctx: SegmentStoreContext<'_>,
        cache: &SettledSegmentReaderCache,
        stored_all: CanonicalStoredSet,
        expected_blocks: &[Vec<u8>],
        expected_txs: &[Vec<Vec<u8>>],
    ) -> TestResult {
        use super::super::layout::SettledSegmentKind;

        for idx in 0..3_usize {
            let h = BlockHeight::new(u32::try_from(idx + 1)?);
            assert_ne!(read_replay_step_split(ctx, h)?.logical_replay_bytes, 0);
            assert!(read_compact_block_split(ctx, h)?.is_some());
        }
        assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 0);

        for idx in 0..3_usize {
            let h = BlockHeight::new(u32::try_from(idx + 1)?);
            assert_eq!(
                read_raw_block_split(ctx, stored_all, h)?,
                Some(expected_blocks[idx].clone())
            );
            assert_eq!(
                read_raw_transaction_split(ctx, stored_all, h, 0)?,
                Some(expected_txs[idx][0].clone())
            );
            assert_eq!(read_raw_transaction_split(ctx, stored_all, h, 9)?, None);
        }
        assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 1);
        Ok(())
    }

    fn assert_grouped_batch_and_tip_reads(
        db: &DB,
        ctx: SegmentStoreContext<'_>,
        stored_all: CanonicalStoredSet,
        expected_txs: &[Vec<Vec<u8>>],
    ) -> TestResult {
        let mut slots = vec![
            Some((
                TransactionLocation::new(
                    TransactionId::from_bytes([1; 32]),
                    BlockHeight::new(1),
                    bridge_block_hashes(1).0,
                    1,
                ),
                None,
            )),
            Some((
                TransactionLocation::new(
                    TransactionId::from_bytes([2; 32]),
                    BlockHeight::new(1),
                    bridge_block_hashes(1).0,
                    0,
                ),
                None,
            )),
            Some((
                TransactionLocation::new(
                    TransactionId::from_bytes([3; 32]),
                    BlockHeight::new(3),
                    bridge_block_hashes(3).0,
                    1,
                ),
                None,
            )),
        ];
        populate_raw_transaction_blobs_batch(ctx, stored_all, &mut slots)?;
        assert_eq!(
            slots[0]
                .as_ref()
                .and_then(|(_, b)| b.as_ref())
                .map(|b| &b.raw_transaction_bytes),
            Some(&expected_txs[0][1])
        );
        assert_eq!(
            slots[1]
                .as_ref()
                .and_then(|(_, b)| b.as_ref())
                .map(|b| &b.raw_transaction_bytes),
            Some(&expected_txs[0][0])
        );
        assert_eq!(
            slots[2]
                .as_ref()
                .and_then(|(_, b)| b.as_ref())
                .map(|b| &b.raw_transaction_bytes),
            Some(&expected_txs[2][1])
        );

        let tip_3 = BlockId::new(
            BlockHeight::new(3),
            bridge_block_fixture(3, 2)?.0.facts.block_header.block_hash,
        );
        assert_eq!(
            read_persisted_tip_metadata(
                SegmentStoreContext {
                    db,
                    segment_cache: None,
                    sealed_segments: None,
                    sealed_raw_block_segments: None,
                    snapshot: None,
                },
                tip_3
            )?,
            ChainTipMetadata::new(3, 6, 9)
        );
        Ok(())
    }

    struct ManifestTamper {
        name: &'static str,
        edits: Vec<(&'static str, serde_json::Value)>,
        expected_reason: &'static str,
    }

    const ENTRIES_DISAGREE: &str =
        "segments manifest entries (2) disagree with settled_segment_index (2)";

    fn forged_sha256() -> serde_json::Value {
        serde_json::Value::String("a".repeat(64))
    }

    fn manifest_identity_tamper_cases() -> Vec<ManifestTamper> {
        [
            ("first shielded hash", "/entries/0/shielded_identity/sha256"),
            ("last shielded hash", "/entries/1/shielded_identity/sha256"),
            (
                "shielded index hash",
                "/entries/1/shielded_identity/index_sha256",
            ),
            ("supplement hash", "/entries/0/supplement_identity/sha256"),
            (
                "sequence digest",
                "/entries/1/end_sequence_checkpoint/sequence_digest_sha256",
            ),
        ]
        .into_iter()
        .map(|(name, pointer)| ManifestTamper {
            name,
            edits: vec![(pointer, forged_sha256())],
            expected_reason: ENTRIES_DISAGREE,
        })
        .collect()
    }

    fn manifest_range_and_network_tamper_cases() -> Vec<ManifestTamper> {
        vec![
            ManifestTamper {
                name: "sealed tip hash",
                edits: vec![("/sealed_tip/hash", forged_sha256())],
                expected_reason: "manifest sealed_tip disagrees with trailing entry end_block",
            },
            ManifestTamper {
                name: "last entry end height",
                edits: vec![("/entries/1/end_block/height", serde_json::json!(5))],
                expected_reason: "shielded segment identity span does not match index entry",
            },
            ManifestTamper {
                name: "last entry start height",
                edits: vec![("/entries/1/start_height", serde_json::json!(4))],
                expected_reason: "shielded segment identity span does not match index entry",
            },
            ManifestTamper {
                name: "manifest network",
                edits: vec![("/network", serde_json::json!("zcash-testnet"))],
                expected_reason: "manifest network disagrees with segment entries",
            },
        ]
    }

    fn manifest_module_tamper_cases() -> Vec<ManifestTamper> {
        vec![
            ManifestTamper {
                name: "supplement flag without supplement identity",
                edits: vec![("/entries/0/modules/supplement", serde_json::json!(false))],
                expected_reason: "supplement module flag does not match supplement_identity presence",
            },
            ManifestTamper {
                name: "raw block hash",
                edits: vec![("/raw_block_entries/1/sha256", forged_sha256())],
                expected_reason: "segments manifest raw_block_entries (2) disagree with settled_raw_block_segment_index (2)",
            },
            ManifestTamper {
                name: "self-consistent manifest without raw bodies",
                edits: vec![("/raw_block_entries", serde_json::json!([]))],
                expected_reason: "segments manifest raw_block_entries (0) disagree with settled_raw_block_segment_index (2)",
            },
        ]
    }

    fn assert_cold_admission_refused(
        root: &Path,
        db: &DB,
        network: Network,
        stored_set: CanonicalStoredSet,
        (label, expected_reason): (&str, &str),
    ) -> TestResult {
        let refusal = verify_cold_segments_and_manifest(root, db, network, stored_set)
            .err()
            .ok_or_else(|| format!("{label}: cold admission accepted the store"))?;
        let CanonicalStoreError::SettledSegment { reason } = refusal else {
            return Err(format!("{label}: unexpected refusal variant {refusal:?}").into());
        };
        if !reason.contains(expected_reason) {
            return Err(format!("{label}: unexpected refusal reason {reason:?}").into());
        }
        Ok(())
    }

    fn seeded_two_segment_store(
        dir: &Path,
        db: &DB,
        stored_set: CanonicalStoredSet,
    ) -> Result<Vec<SettledSegmentIndexEntry>, Box<dyn std::error::Error>> {
        let (entries, _, _) = seed_segment_and_live_tail_db(dir, db, stored_set, 4)?;
        assert_eq!(entries.len(), 2);
        sync_segments_manifest_from_db(db, Network::ZcashRegtest)?;
        verify_cold_segments_and_manifest(dir, db, Network::ZcashRegtest, stored_set)?;
        Ok(entries)
    }

    #[test]
    fn cold_admission_refuses_manifest_content_that_disagrees_with_the_index() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        seeded_two_segment_store(dir.path(), &db, stored_all)?;
        let manifest_path = dir.path().join(crate::SEGMENTS_MANIFEST_FILE_NAME);
        let pristine = std::fs::read(&manifest_path)?;

        let cases = manifest_identity_tamper_cases()
            .into_iter()
            .chain(manifest_range_and_network_tamper_cases())
            .chain(manifest_module_tamper_cases());
        for case in cases {
            let mut document: serde_json::Value = serde_json::from_slice(&pristine)?;
            for (pointer, replacement) in case.edits {
                *document
                    .pointer_mut(pointer)
                    .ok_or_else(|| format!("{}: manifest has no {pointer}", case.name))? =
                    replacement;
            }
            std::fs::write(&manifest_path, serde_json::to_vec_pretty(&document)?)?;
            assert_cold_admission_refused(
                dir.path(),
                &db,
                Network::ZcashRegtest,
                stored_all,
                (case.name, case.expected_reason),
            )?;
        }

        std::fs::write(&manifest_path, &pristine)?;
        verify_cold_segments_and_manifest(dir.path(), &db, Network::ZcashRegtest, stored_all)?;
        Ok(())
    }

    #[test]
    fn cold_admission_refuses_network_module_and_entry_count_disagreement() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        let stored_none = CanonicalStoredSet::for_history(
            RawBlobRetention::None,
            CanonicalHistoryBounds::complete(),
        );
        let entries = seeded_two_segment_store(dir.path(), &db, stored_all)?;

        assert_cold_admission_refused(
            dir.path(),
            &db,
            Network::ZcashTestnet,
            stored_all,
            (
                "expected network differs from the manifest network",
                "segments manifest network ZcashRegtest disagrees with expected store network ZcashTestnet",
            ),
        )?;
        assert_cold_admission_refused(
            dir.path(),
            &db,
            Network::ZcashRegtest,
            stored_none,
            (
                "admitted modules differ from the index",
                "raw_bodies disabled on stored set but settled_raw_block_segment_index is non-empty",
            ),
        )?;

        let shortened =
            CanonicalSegmentsManifest::from_entries(Network::ZcashRegtest, entries[..1].to_vec())?;
        write_segments_manifest_atomic(dir.path(), &shortened)?;
        assert_cold_admission_refused(
            dir.path(),
            &db,
            Network::ZcashRegtest,
            stored_all,
            (
                "manifest omits the trailing segment",
                "segments manifest entries (1) disagree with settled_segment_index (2)",
            ),
        )?;

        sync_segments_manifest_from_db(&db, Network::ZcashRegtest)?;
        let index = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?;
        let raw_index = db
            .cf_handle(SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_raw_block_segment_index family is absent")?;
        db.delete_cf(&index, encode_height_key_ascending(entries[1].start_height))?;
        db.delete_cf(
            &raw_index,
            encode_height_key_ascending(entries[1].start_height),
        )?;
        let refusal =
            verify_cold_segments_and_manifest(dir.path(), &db, Network::ZcashRegtest, stored_all)
                .map(|_| ());
        let (path, start, end, indexed_through) = refused_stride(refusal)?;
        assert!(
            path.ends_with("segments/shielded/0000000003-0000000004.zshrng01"),
            "{path:?}"
        );
        assert_eq!((start, end, indexed_through), (3, 4, Some(2)));
        Ok(())
    }

    /// Evidence path, stride start and end, and indexed-through height.
    type RefusedStride = (std::path::PathBuf, u32, u32, Option<u32>);

    fn refused_stride(
        refusal: Result<(), CanonicalStoreError>,
    ) -> Result<RefusedStride, Box<dyn std::error::Error>> {
        match refusal {
            Err(CanonicalStoreError::SealedSegmentNotIndexed {
                path,
                start_height,
                end_height,
                indexed_through,
            }) => Ok((
                path,
                start_height.value(),
                end_height.value(),
                indexed_through.map(BlockHeight::value),
            )),
            other => Err(format!("expected SealedSegmentNotIndexed, got {other:?}").into()),
        }
    }

    #[test]
    fn manifest_witness_refuses_an_index_that_lost_a_recorded_stride() -> TestResult {
        use super::super::index_coverage::SealedStrideWitness;

        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        let entries = seeded_two_segment_store(dir.path(), &db, stored_all)?;
        let raw_entries = read_unlinked_settled_raw_block_entries(&db)?;
        let witness = SealedStrideWitness::read(dir.path());
        witness.require_indexed(dir.path(), &entries, &raw_entries)?;

        let index = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?;
        db.delete_cf(&index, encode_height_key_ascending(entries[1].start_height))?;
        let shortened = read_all_settled_segment_entries(&db)?;
        assert_eq!(shortened.len(), 1);
        assert_eq!(read_sealed_tip_opt(&db, None)?, Some(entries[0].end_block));
        assert_eq!(
            refused_stride(witness.require_indexed(dir.path(), &shortened, &raw_entries[..1]))?,
            (
                dir.path().join(crate::SEGMENTS_MANIFEST_FILE_NAME),
                entries[1].start_height.value(),
                entries[1].end_block.height.value(),
                Some(entries[0].end_block.height.value()),
            )
        );

        // A writer that crashed before rewriting the manifest leaves it
        // behind the index, and an absent or unreadable manifest proves
        // nothing: none of them refuses the index.
        let behind = CanonicalSegmentsManifest::from_entries_with_raw_blocks(
            Network::ZcashRegtest,
            entries[..1].to_vec(),
            raw_entries[..1].to_vec(),
        )?;
        write_segments_manifest_atomic(dir.path(), &behind)?;
        SealedStrideWitness::read(dir.path()).require_indexed(
            dir.path(),
            &entries,
            &raw_entries,
        )?;
        let manifest = dir.path().join(crate::SEGMENTS_MANIFEST_FILE_NAME);
        std::fs::write(&manifest, b"{ not json")?;
        SealedStrideWitness::read(dir.path()).require_indexed(
            dir.path(),
            &shortened,
            &raw_entries[..1],
        )?;
        std::fs::remove_file(&manifest)?;
        SealedStrideWitness::read(dir.path()).require_indexed(
            dir.path(),
            &shortened,
            &raw_entries[..1],
        )?;

        // The same heights with different metadata is a mismatch, not a
        // missing stride.
        let mut mismatched = entries.clone();
        mismatched[0].shielded_identity.sha256 = [0xab; 32];
        write_segments_manifest_atomic(
            dir.path(),
            &CanonicalSegmentsManifest::from_entries_with_raw_blocks(
                Network::ZcashRegtest,
                mismatched,
                raw_entries.clone(),
            )?,
        )?;
        match SealedStrideWitness::read(dir.path()).require_indexed(
            dir.path(),
            &entries,
            &raw_entries,
        ) {
            Err(CanonicalStoreError::SettledSegment { reason }) => assert!(
                reason.contains("disagrees with settled_segment_index at the same heights"),
                "{reason}"
            ),
            other => return Err(format!("expected a metadata mismatch, got {other:?}").into()),
        }
        Ok(())
    }

    #[test]
    fn cold_admission_refuses_segment_files_the_index_omits() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let stored_all = CanonicalStoredSet::for_history(
            RawBlobRetention::All,
            CanonicalHistoryBounds::complete(),
        );
        let entries = seeded_two_segment_store(dir.path(), &db, stored_all)?;
        let index = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?;
        let raw_index = db
            .cf_handle(SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_raw_block_segment_index family is absent")?;
        db.delete_cf(&index, encode_height_key_ascending(entries[1].start_height))?;
        db.delete_cf(
            &raw_index,
            encode_height_key_ascending(entries[1].start_height),
        )?;
        // The manifest agrees with the shortened index; only the files remain.
        sync_segments_manifest_from_db(&db, Network::ZcashRegtest)?;
        let lost_shielded = SettledSegmentFilePaths::for_entry(dir.path(), &entries[1])?.shielded;
        assert!(lost_shielded.is_file());
        assert_eq!(
            refused_stride(
                verify_cold_segments_and_manifest(
                    dir.path(),
                    &db,
                    Network::ZcashRegtest,
                    stored_all
                )
                .map(drop)
            )?,
            (
                lost_shielded,
                entries[1].start_height.value(),
                entries[1].end_block.height.value(),
                Some(entries[0].end_block.height.value()),
            )
        );
        Ok(())
    }

    #[test]
    fn empty_settled_index_still_writes_network_manifest() -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let manifest = sync_segments_manifest_from_db(&db, Network::ZcashTestnet)?;
        assert_eq!(manifest.network, Network::ZcashTestnet);
        assert_eq!(manifest.sealed_tip, None);
        assert_eq!(manifest.entries.len(), 0);
        assert_eq!(read_sealed_tip_opt(&db, None)?, None);
        Ok(())
    }

    /// Cold first-touch `GetBlock` latency through the store's single-block
    /// read path, with every segment file's pages evicted and a fresh reader
    /// cache before each round. Run it on the filesystem under test:
    ///
    /// ```text
    /// ZINDER_TEST_FIRST_TOUCH_DIR=/path/on/target/filesystem \
    ///   cargo test --release -p zinder-store --lib -- --ignored --nocapture \
    ///   first_touch_unary_read_latency
    /// ```
    ///
    /// Eviction uses `fadvise(DONTNEED)`, which may leave an fs-verity Merkle
    /// tree cached, so kernel-verified rounds can understate the cold cost.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "local latency measurement; set ZINDER_TEST_FIRST_TOUCH_DIR"]
    fn first_touch_unary_read_latency() -> TestResult {
        let Some(root) = std::env::var_os("ZINDER_TEST_FIRST_TOUCH_DIR") else {
            return Ok(());
        };
        let segments = first_touch_env("ZINDER_TEST_FIRST_TOUCH_SEGMENTS", 16)?;
        let rounds = first_touch_env("ZINDER_TEST_FIRST_TOUCH_ROUNDS", 8)?;
        let dir = TempDir::new_in(root)?;
        let db = open_bridge_test_db(dir.path())?;
        let entries = seed_first_touch_segments(&db, segments)?;
        let mut samples = Vec::new();
        for round in 0..rounds {
            for entry in &entries {
                let paths = SettledSegmentFilePaths::for_entry(dir.path(), entry)?;
                for path in std::iter::once(paths.shielded).chain(paths.supplement) {
                    let file = std::fs::File::open(path)?;
                    rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::DontNeed)?;
                }
            }
            let cache = SettledSegmentReaderCache::new(dir.path(), 1_024, false)?;
            let ctx = SegmentStoreContext {
                db: &db,
                segment_cache: Some(&cache),
                sealed_segments: Some(&entries),
                sealed_raw_block_segments: None,
                snapshot: None,
            };
            for (position, entry) in (0_u32..).zip(&entries) {
                let span = entry.end_block.height.value() - entry.start_height.value() + 1;
                let offset = round
                    .wrapping_mul(7_919)
                    .wrapping_add(position.wrapping_mul(104_729))
                    % span;
                let height = BlockHeight::new(entry.start_height.value() + offset);
                let started = std::time::Instant::now();
                super::super::super::encoded_compact_range::encoded_compact_block_at_for_context(
                    ctx,
                    height,
                    crate::settled_supplement_segment::CompactBlockSpliceSelection::FULL_BLOCK,
                )?;
                samples.push(started.elapsed());
            }
        }
        samples.sort_unstable();
        let percentile = |quantile: usize| samples[(samples.len() - 1) * quantile / 100];
        let total: std::time::Duration = samples.iter().sum();
        #[allow(
            clippy::print_stderr,
            reason = "an ignored local benchmark reports its percentiles on stderr"
        )]
        {
            eprintln!(
                "first-touch GetBlock over {} reads: p50 {:?}, p90 {:?}, mean {:?}",
                samples.len(),
                percentile(50),
                percentile(90),
                total / u32::try_from(samples.len())?,
            );
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn first_touch_env(name: &str, default: u32) -> Result<u32, Box<dyn std::error::Error>> {
        std::env::var(name).map_or(Ok(default), |raw| Ok(raw.parse()?))
    }

    /// Seals `segments` full-size segment pairs whose blocks carry Sapling
    /// outputs and Orchard actions as well as transparent outputs.
    #[cfg(target_os = "linux")]
    fn seed_first_touch_segments(
        db: &DB,
        segments: u32,
    ) -> Result<Vec<SettledSegmentIndexEntry>, Box<dyn std::error::Error>> {
        let index_cf = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("index cf missing")?;
        let modules = SettledSegmentModules {
            supplement: true,
            raw_bodies: false,
        };
        let config = SettledSegmentSealerConfig::new(Network::ZcashRegtest, 1, modules);
        let mut sealer = SettledSegmentSealer::new(db.path(), config, None)?;
        let mut entries = Vec::new();
        let mut height = 1;
        while entries.len() < usize::try_from(segments)? {
            let (block, _) = bridge_block_fixture(height, 3)?;
            let seed = u8::try_from(height % 251)?;
            let compact = block.compact_block;
            let transactions = compact
                .transactions()
                .iter()
                .cloned()
                .map(|mut transaction| {
                    transaction.data.sapling_outputs = vec![
                        zinder_core::CompactSaplingOutput {
                            commitment: [seed; 32],
                            ephemeral_key: [seed; 32],
                            ciphertext: [seed; 52],
                        };
                        2
                    ];
                    transaction.data.orchard_actions = vec![zinder_core::CompactShieldedAction {
                        nullifier: [seed; 32],
                        commitment: [seed; 32],
                        ephemeral_key: [seed; 32],
                        ciphertext: [seed; 52],
                    }];
                    transaction
                })
                .collect();
            let compact_block = CompactBlock::new(
                BlockId::new(compact.height(), compact.block_hash()),
                compact.previous_block_hash(),
                compact.time(),
                transactions,
                compact.chain_metadata(),
            )?;
            for entry in sealer
                .push_block(SettledSegmentBlockInput {
                    compact_block,
                    native_bytes: 512,
                    canonical_facts: block.facts,
                    raw_block: None,
                })?
                .entries
            {
                db.put_cf(
                    &index_cf,
                    encode_height_key_ascending(entry.start_height),
                    entry.encode_v1()?,
                )?;
                entries.push(entry);
            }
            height += 1;
        }
        Ok(entries)
    }

    fn bridge_pq_only_block(
        height_num: u32,
    ) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
        use zinder_core::{
            CompactTransparentInput, PostQuantumOutput, TransparentInputFact, TransparentOutPoint,
        };

        let (mut fixture, _) = bridge_block_fixture(height_num, 1)?;
        let parts = fixture.compact_block.into_parts();
        let mut tx = parts.transactions.into_iter().next().ok_or("missing tx")?;
        let pq_value = 5_000 + u64::from(height_num);
        tx.data.fee_zat = None;
        tx.data.transparent_inputs.clear();
        tx.data.transparent_outputs.clear();
        tx.data.sapling_spends.clear();
        tx.data.sapling_outputs.clear();
        tx.data.orchard_actions.clear();
        tx.data.ironwood_actions.clear();
        tx.data.post_quantum_inputs = vec![CompactTransparentInput {
            previous_transaction_id: TransactionId::from_bytes([0xaa; 32]),
            previous_output_index: height_num,
        }];
        tx.data.post_quantum_outputs = vec![PostQuantumOutput {
            value_zat: pq_value,
            format: 0,
            scheme: 1,
            commitment: [0xbb; 32],
        }];
        fixture.compact_block = CompactBlock::new(
            parts.block_id,
            parts.previous_block_hash,
            parts.time,
            vec![tx],
            parts.chain_metadata,
        )?;
        let tx_facts = &mut fixture.facts.transactions[0];
        tx_facts.public_facts.version = TransactionVersion::V7;
        tx_facts.public_facts.consensus_branch_id = Some(ConsensusBranchId::new(0x42E1_3092));
        tx_facts.public_facts.explicit_fee_zat = None;
        tx_facts.transparent_inputs.clear();
        tx_facts.transparent_outputs = vec![TransparentOutputFact::post_quantum(
            0, pq_value, 0, 1, [0xbb; 32],
        )];
        tx_facts.post_quantum_inputs = vec![TransparentInputFact::new(
            0,
            TransparentOutPoint::new(TransactionId::from_bytes([0xaa; 32]), height_num),
        )];
        tx_facts.public_facts.counts.transparent_input_count = 1;
        tx_facts.public_facts.counts.transparent_pq_input_size_bytes = 7_903;
        tx_facts.public_facts.counts.transparent_output_count = 1;
        tx_facts.public_facts.counts.transparent_output_size_bytes = 42;
        Ok(fixture)
    }

    #[test]
    fn settled_structured_block_and_range_reads_include_pq_only_supplement_across_settlement()
    -> TestResult {
        let dir = TempDir::new()?;
        let db = open_bridge_test_db(dir.path())?;
        let live_cf = db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live cf missing")?;
        let index_cf = db
            .cf_handle(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("index cf missing")?;
        let stored_all = CanonicalStoredSet::new(RawBlobRetention::All, BlockHeight::new(0));
        let config = SettledSegmentSealerConfig::new(
            Network::ZcashRegtest,
            CANONICAL_STORE_SCHEMA_VERSION,
            segment_modules_for_stored_set(stored_all),
        )
        .with_segment_blocks(2);
        let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;

        let blk1 = bridge_pq_only_block(1)?;
        let blk2 = bridge_pq_only_block(2)?;
        let expected_1 = blk1.compact_block.clone();
        let expected_2 = blk2.compact_block.clone();

        // Pre-settlement: live tail preserves PQ fields and PQ-only transactions.
        let encoded_live = encode_live_tail_from_build_block(&blk1, stored_all)?;
        db.put_cf(
            &live_cf,
            encode_height_key_ascending(BlockHeight::new(1)),
            encoded_live.block_bytes,
        )?;
        let cache = SettledSegmentReaderCache::new(dir.path(), 8, false)?;
        let live_ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&cache),
            sealed_segments: None,
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        assert_eq!(
            read_compact_block_split(live_ctx, BlockHeight::new(1))?,
            Some(expected_1.clone())
        );

        // Seal 1..=2 and remove height 1 from live tail so settled reconstruction runs.
        let mut sealed_entries = Vec::new();
        for blk in [blk1, blk2] {
            let (input, _) = bridge_settled_input(blk)?;
            for entry in sealer.push_block(input)?.entries {
                db.put_cf(
                    &index_cf,
                    encode_height_key_ascending(entry.start_height),
                    entry.encode_v1()?,
                )?;
                sealed_entries.push(entry);
            }
        }
        assert_eq!(sealed_entries.len(), 1);
        db.delete_cf(&live_cf, encode_height_key_ascending(BlockHeight::new(1)))?;

        let settled_ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&cache),
            sealed_segments: Some(&sealed_entries),
            sealed_raw_block_segments: None,
            snapshot: None,
        };
        let replay = open_replay_segment_readers(&db, Some(&cache), &sealed_entries[0])?;
        let sup = replay.supplement.as_ref().ok_or("missing supplement")?;
        assert!(!sup.has_transparent_at(BlockHeight::new(1))?);
        assert!(!sup.has_wide_fee_at(BlockHeight::new(1))?);
        assert!(sup.has_pq_transparent_at(BlockHeight::new(1))?);

        assert_eq!(
            read_compact_block_split(settled_ctx, BlockHeight::new(1))?,
            Some(expected_1.clone())
        );
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        assert_eq!(
            reconstruct_segment_compact_range(&replay, range)?,
            vec![expected_1, expected_2]
        );
        Ok(())
    }
}
