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

use super::super::CanonicalStoreError;
use super::{
    SettledSegmentsError, VerifiedDir,
    layout::{
        CanonicalSegmentsManifest, SEGMENTS_DIR_NAME, SEGMENTS_MANIFEST_FILE_NAME,
        SettledSegmentIndexEntry, SettledSegmentKind, parse_segment_filename,
        read_segments_manifest,
    },
    store_access::find_sealed_segment_in_slice,
};

/// Strides `segments-manifest.json` recorded before the index was read.
///
/// Read it before opening a `RocksDB` handle that may trail a running writer:
/// the writer syncs the index rows before it rewrites the manifest, so the
/// handle opened afterwards sees every row the manifest names.
pub(in crate::canonical_store) struct SealedStrideWitness {
    manifest: Option<CanonicalSegmentsManifest>,
}

impl SealedStrideWitness {
    /// Reads the manifest under `store_root`, or records no witness when it
    /// is absent or unreadable. A primary reopen rewrites such a manifest
    /// from the index, as before.
    pub(in crate::canonical_store) fn read(store_root: &Path) -> Self {
        let manifest = match read_segments_manifest(store_root) {
            Ok(manifest) => Some(manifest),
            Err(SettledSegmentsError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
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
        };
        Self { manifest }
    }

    /// Requires `entries` to start with every stride the manifest recorded.
    pub(in crate::canonical_store) fn require_indexed(
        &self,
        store_root: &Path,
        entries: &[SettledSegmentIndexEntry],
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
        Ok(())
    }
}

/// Requires every sealed segment file under `<store_root>/segments/` to
/// belong to an entry of `entries` that enables its module.
///
/// Only for a store no writer can change: a writer's promoted but
/// uncommitted files are not yet indexed. Names that do not parse as a
/// segment filename of their directory are left alone.
pub(in crate::canonical_store) fn require_segment_files_indexed(
    store_root: &Path,
    entries: &[SettledSegmentIndexEntry],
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
            if is_indexed(entries, kind, start, end)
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
    kind: SettledSegmentKind,
    start: BlockHeight,
    end: BlockHeight,
) -> bool {
    find_sealed_segment_in_slice(entries, start).is_some_and(|entry| {
        entry.start_height == start
            && entry.end_block.height == end
            && match kind {
                SettledSegmentKind::Shielded => true,
                SettledSegmentKind::Supplement => entry.modules.supplement,
                SettledSegmentKind::RawBlock => entry.modules.raw_bodies,
            }
    })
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
