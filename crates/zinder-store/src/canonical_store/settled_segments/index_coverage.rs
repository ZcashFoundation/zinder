//! Admission checks that `settled_segment_index` covers every sealed stride.
//!
//! The index alone decides the sealed tip, so a lost trailing row shortens the
//! tip without any row disagreeing. Two independent witnesses catch that:
//!
//! - `segments-manifest.json`, written only after the synced `WriteBatch`
//!   that inserts the index rows. Index rows are never deleted, so every
//!   stride the manifest records must still be in the index.
//! - The segment files themselves, on a store with no writer. A writer
//!   promotes files before it commits their rows, so on a primary an
//!   uncovered file can be crash residue that reopen removes; on an
//!   immutable store no such window exists.

use std::path::{Path, PathBuf};

use zinder_core::BlockHeight;

use crate::settled_raw_block_segment::RawBlockSegmentIdentity;

use super::super::CanonicalStoreError;
use super::{
    SettledSegmentsError, VerifiedDir,
    layout::{
        CanonicalSegmentsManifest, SEGMENTS_DIR_NAME, SEGMENTS_MANIFEST_FILE_NAME,
        SettledSegmentIndexEntry, SettledSegmentKind, parse_segment_filename,
        read_segments_manifest,
    },
    store_access::{find_sealed_raw_block_segment_in_slice, find_sealed_segment_in_slice},
    verification_record::{FileStamp, regular_file_stamp},
};

/// Strides `segments-manifest.json` recorded before the index was read.
///
/// Read it before opening a `RocksDB` handle that may trail a running writer,
/// or before catching one up: the writer syncs the index rows before it
/// rewrites the manifest, so the handle opened or caught up afterwards sees
/// every row the manifest names.
pub(in crate::canonical_store) struct SealedStrideWitness {
    manifest: Option<CanonicalSegmentsManifest>,
    stamp: Option<FileStamp>,
}

impl SealedStrideWitness {
    /// Reads the manifest under `store_root`, or records no witness when it
    /// is absent or unreadable. A primary reopen rewrites such a manifest
    /// from the index, as before.
    pub(in crate::canonical_store) fn read(store_root: &Path) -> Self {
        // Stamp first: a rewrite between the stamp and the read leaves a
        // stale stamp, so the next caller reads the manifest again.
        let stamp = manifest_stamp(store_root);
        Self {
            manifest: read_manifest(store_root),
            stamp,
        }
    }

    /// Reads the manifest only when its file stamp differs from `held`, the
    /// stamp of the last manifest checked against the index.
    ///
    /// The writer rewrites the manifest once per sealed stride, so a reader
    /// that catches up once per block parses it only after a seal.
    pub(in crate::canonical_store) fn read_if_changed(
        store_root: &Path,
        held: Option<FileStamp>,
    ) -> Option<Self> {
        let stamp = manifest_stamp(store_root);
        // Without a stamp (a platform that has none, or an absent manifest),
        // read every time rather than skip the check forever.
        if stamp.is_some() && stamp == held {
            return None;
        }
        let manifest = read_manifest(store_root);
        Some(Self {
            // Keep the old stamp when the read failed, so the next catch-up
            // retries instead of trusting a cached failure.
            stamp: if manifest.is_some() { stamp } else { held },
            manifest,
        })
    }

    /// The manifest file stamp taken before the manifest was read.
    pub(in crate::canonical_store) const fn stamp(&self) -> Option<FileStamp> {
        self.stamp
    }

    /// Requires `entries` and `raw_block_entries` to start with every stride the manifest recorded.
    pub(in crate::canonical_store) fn require_indexed(
        &self,
        store_root: &Path,
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
    ) -> Result<(), CanonicalStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(());
        };
        for (position, witnessed) in manifest.entries.iter().enumerate() {
            match entries.get(position) {
                None => {
                    return Err(not_indexed(
                        store_root.join(SEGMENTS_MANIFEST_FILE_NAME),
                        witnessed.start_height,
                        witnessed.end_block.height,
                        entries,
                    ));
                }
                Some(entry)
                    if entry.start_height != witnessed.start_height
                        || entry.end_block.height != witnessed.end_block.height =>
                {
                    return Err(not_indexed(
                        store_root.join(SEGMENTS_MANIFEST_FILE_NAME),
                        witnessed.start_height,
                        witnessed.end_block.height,
                        entries,
                    ));
                }
                Some(entry) if entry != witnessed => {
                    return Err(CanonicalStoreError::SettledSegment {
                        reason: format!(
                            "segments manifest stride {}..={} disagrees with settled_segment_index at the same heights",
                            witnessed.start_height.value(),
                            witnessed.end_block.height.value()
                        ),
                    });
                }
                Some(_) => {}
            }
        }
        for (position, witnessed) in manifest.raw_block_entries.iter().enumerate() {
            match raw_block_entries.get(position) {
                None => {
                    return Err(not_indexed(
                        store_root.join(SEGMENTS_MANIFEST_FILE_NAME),
                        witnessed.start_height,
                        witnessed.end_block.height,
                        entries,
                    ));
                }
                Some(entry)
                    if entry.start_height != witnessed.start_height
                        || entry.end_block.height != witnessed.end_block.height =>
                {
                    return Err(not_indexed(
                        store_root.join(SEGMENTS_MANIFEST_FILE_NAME),
                        witnessed.start_height,
                        witnessed.end_block.height,
                        entries,
                    ));
                }
                Some(entry) if entry != witnessed => {
                    return Err(CanonicalStoreError::SettledSegment {
                        reason: format!(
                            "segments manifest raw block stride {}..={} disagrees with settled_raw_block_segment_index at the same heights",
                            witnessed.start_height.value(),
                            witnessed.end_block.height.value()
                        ),
                    });
                }
                Some(_) => {}
            }
        }
        Ok(())
    }
}

fn manifest_stamp(store_root: &Path) -> Option<FileStamp> {
    regular_file_stamp(&store_root.join(SEGMENTS_MANIFEST_FILE_NAME))
}

fn read_manifest(store_root: &Path) -> Option<CanonicalSegmentsManifest> {
    match read_segments_manifest(store_root) {
        Ok(manifest) => Some(manifest),
        Err(SettledSegmentsError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            None
        }
        Err(error) => {
            tracing::warn!(
                target: "zinder::store",
                event = "segments_manifest_unreadable_at_admission",
                store_path = %store_root.display(),
                error = %error,
                "segments manifest is unreadable, so admission cannot use it to check the settled segment index"
            );
            None
        }
    }
}

/// Requires every sealed segment file under `<store_root>/segments/` to
/// belong to an entry of `entries` (for `shielded`/`supplement`) or
/// `raw_block_entries` (for `raw_block`).
///
/// Only for a store no writer can change: a writer's promoted but
/// uncommitted files are not yet indexed. Names that do not parse as a
/// segment filename of their directory are left alone.
pub(in crate::canonical_store) fn require_segment_files_indexed(
    store_root: &Path,
    entries: &[SettledSegmentIndexEntry],
    raw_block_entries: &[RawBlockSegmentIdentity],
) -> Result<(), CanonicalStoreError> {
    let Some(segments) = VerifiedDir::open_existing_optional(store_root, &[SEGMENTS_DIR_NAME])?
    else {
        return Ok(());
    };
    let mut lowest: Option<(PathBuf, BlockHeight, BlockHeight)> = None;
    for kind in [
        SettledSegmentKind::Shielded,
        SettledSegmentKind::Supplement,
        SettledSegmentKind::RawBlock,
    ] {
        let Some(dir) = segments.open_child_dir_optional(kind.subdir_name())? else {
            continue;
        };
        for name in dir.list_entry_names()? {
            let Ok((start, end)) = parse_segment_filename(kind, &name) else {
                continue;
            };
            if is_indexed(entries, raw_block_entries, kind, start, end)
                || lowest
                    .as_ref()
                    .is_some_and(|(_, lowest_start, _)| *lowest_start <= start)
            {
                continue;
            }
            lowest = Some((dir.display_path().join(name), start, end));
        }
    }
    match lowest {
        Some((path, start, end)) => Err(not_indexed(path, start, end, entries)),
        None => Ok(()),
    }
}

fn is_indexed(
    entries: &[SettledSegmentIndexEntry],
    raw_block_entries: &[RawBlockSegmentIdentity],
    kind: SettledSegmentKind,
    start: BlockHeight,
    end: BlockHeight,
) -> bool {
    match kind {
        SettledSegmentKind::Shielded | SettledSegmentKind::Supplement => {
            find_sealed_segment_in_slice(entries, start).is_some_and(|entry| {
                entry.start_height == start
                    && entry.end_block.height == end
                    && match kind {
                        SettledSegmentKind::Shielded => true,
                        SettledSegmentKind::Supplement => entry.has_supplement,
                        SettledSegmentKind::RawBlock => false,
                    }
            })
        }
        SettledSegmentKind::RawBlock => {
            find_sealed_raw_block_segment_in_slice(raw_block_entries, start)
                .is_some_and(|entry| entry.start_height == start && entry.end_block.height == end)
        }
    }
}

fn not_indexed(
    path: PathBuf,
    start_height: BlockHeight,
    end_height: BlockHeight,
    entries: &[SettledSegmentIndexEntry],
) -> CanonicalStoreError {
    CanonicalStoreError::SealedSegmentNotIndexed {
        path,
        start_height,
        end_height,
        indexed_through: entries.last().map(|entry| entry.end_block.height),
    }
}
