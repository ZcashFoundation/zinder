//! External settled segment filesystem layout, filenames, aligned strides,
//! `SettledSegmentIndexEntry` V1 binary codec, and JSON manifest helpers.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, Network,
    wire::{
        decode_internal_block_hash, decode_rpc_block_hash_hex, decode_zinder_native_chain_name,
        encode_internal_block_hash, encode_rpc_block_hash_hex, encode_zinder_native_chain_name,
    },
};

use zinder_segments::catalog::{self as segment_catalog, SegmentCatalogError, SegmentKind};

use crate::{
    settled_raw_block_segment::{RawBlockCodec, RawBlockSegmentIdentity},
    settled_shielded_segment::ShieldedSegmentIdentity,
    settled_supplement_segment::SupplementSegmentIdentity,
};

use super::super::CanonicalSequenceCheckpoint;
use super::{ByteReader, SettledSegmentsError, VerifiedDir};

pub use zinder_segments::catalog::{
    RAW_BLOCK_SEGMENT_DIR, SEGMENTS_DIR_NAME, SEGMENTS_MANIFEST_FILE_NAME, SHIELDED_SEGMENT_DIR,
    SUPPLEMENT_SEGMENT_DIR, validate_settled_segment_filename,
};
/// Staging directory name under `<store_root>/segments` holding in-flight files.
pub const SEGMENTS_STAGING_DIR_NAME: &str = ".staging";
/// Schema revision recorded in [`CanonicalSegmentsManifest`].
pub(crate) const CANONICAL_SEGMENTS_MANIFEST_SCHEMA_VERSION: u32 = 1;
/// Binary format version of encoded [`SettledSegmentIndexEntry`] records.
pub(crate) const SETTLED_SEGMENT_INDEX_FORMAT_V1: u16 = 1;

const INDEX_FLAG_SUPPLEMENT: u8 = 1 << 0;
const INDEX_KNOWN_FLAGS: u8 = INDEX_FLAG_SUPPLEMENT;
const MAX_SEGMENTS_MANIFEST_BYTES: usize = 64 * 1024 * 1024;

/// Kind of external settled segment file within `<store_root>/segments/`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum SettledSegmentKind {
    /// Always-present `ZSHRNG01` settled shielded segment.
    Shielded,
    /// Optional `ZSTSUP01` transparent and canonical-metadata supplement segment.
    Supplement,
    /// Optional `ZSBLKB01` consensus raw-block segment.
    RawBlock,
}

impl SettledSegmentKind {
    const fn as_segment_kind(self) -> SegmentKind {
        match self {
            Self::Shielded => SegmentKind::Shielded,
            Self::Supplement => SegmentKind::Supplement,
            Self::RawBlock => SegmentKind::RawBlock,
        }
    }

    /// Returns the `kind` label of settled segment read metrics.
    pub(crate) const fn metric_label(self) -> &'static str {
        match self {
            Self::Shielded => "shielded",
            Self::Supplement => "supplement",
            Self::RawBlock => "block_blob",
        }
    }

    /// Returns the segment label used in `fs-verity` and file diagnostics.
    pub(crate) const fn verity_label(self) -> &'static str {
        match self {
            Self::Shielded => "shielded segment",
            Self::Supplement => "supplement segment",
            Self::RawBlock => "raw block segment",
        }
    }

    /// Returns the short kind label used in writer diagnostics.
    pub(crate) const fn short_label(self) -> &'static str {
        match self {
            Self::Shielded => "shielded",
            Self::Supplement => "supplement",
            Self::RawBlock => "raw block",
        }
    }

    /// Returns the subdirectory name under `segments/`.
    #[must_use]
    pub(crate) const fn subdir_name(self) -> &'static str {
        self.as_segment_kind().subdir_name()
    }
}

fn map_catalog_error(error: SegmentCatalogError) -> SettledSegmentsError {
    match error {
        SegmentCatalogError::InvalidLayout(reason) => SettledSegmentsError::InvalidLayout(reason),
        SegmentCatalogError::ChainLinkage(reason) => SettledSegmentsError::ChainLinkage(reason),
        SegmentCatalogError::Shielded(err) => err.into(),
        SegmentCatalogError::Supplement(err) => err.into(),
        SegmentCatalogError::RawBlock(err) => err.into(),
        SegmentCatalogError::InvalidFormat(reason)
        | SegmentCatalogError::Authentication(reason) => {
            SettledSegmentsError::InvalidFormat(reason)
        }
        err @ SegmentCatalogError::UnsupportedBinaryVersion { .. } => {
            SettledSegmentsError::InvalidFormat(err.to_string())
        }
    }
}

/// Optional external settled segment modules active alongside `ZSHRNG01`.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub(crate) struct SettledSegmentModules {
    /// Whether `ZSTSUP01` supplement segments are retained.
    pub(crate) supplement: bool,
    /// Whether `ZSBLKB01` raw-block segments are retained.
    pub(crate) raw_bodies: bool,
}

fn core_flag_byte(has_supplement: bool) -> u8 {
    if has_supplement {
        INDEX_FLAG_SUPPLEMENT
    } else {
        0
    }
}

fn parse_core_flag_byte(flags: u8) -> Result<bool, SettledSegmentsError> {
    if (flags & !INDEX_KNOWN_FLAGS) != 0 {
        return Err(SettledSegmentsError::InvalidFormat(format!(
            "settled segment index entry has unknown module flags {flags:#04x}"
        )));
    }
    Ok((flags & INDEX_FLAG_SUPPLEMENT) != 0)
}

/// Returns `<store_root>/segments`.
#[must_use]
pub(crate) fn segments_root_dir(store_root: &Path) -> PathBuf {
    store_root.join(SEGMENTS_DIR_NAME)
}

/// Returns `<store_root>/segments/.staging`.
#[cfg(test)]
#[must_use]
pub(crate) fn segment_staging_dir_path(store_root: &Path) -> PathBuf {
    segments_root_dir(store_root).join(SEGMENTS_STAGING_DIR_NAME)
}

/// Returns `<store_root>/segments/{shielded,supplement,raw_block}`.
#[must_use]
pub(crate) fn segment_dir_path(store_root: &Path, kind: SettledSegmentKind) -> PathBuf {
    segments_root_dir(store_root).join(kind.subdir_name())
}

/// Returns the aligned inclusive end height for a stride beginning at `start_height`.
///
/// Positive heights align to positive multiples of `segment_blocks` (for
/// example `[1..=4096]`, `[4097..=8192]`, or mid-stride `[3..=4]` when
/// `segment_blocks == 4`). Height `0` aligns to `[0..=0]`.
pub(crate) fn aligned_segment_end_height(
    start_height: BlockHeight,
    segment_blocks: u32,
) -> Result<BlockHeight, SettledSegmentsError> {
    segment_catalog::aligned_segment_end_height(start_height, segment_blocks)
        .map_err(map_catalog_error)
}

/// Returns `true` when `height` is an aligned settled segment boundary for `segment_blocks`.
#[cfg(test)]
#[must_use]
pub(crate) const fn is_aligned_segment_end_height(
    height: BlockHeight,
    segment_blocks: u32,
) -> bool {
    segment_catalog::is_aligned_segment_end_height(height, segment_blocks)
}

/// Formats `<start:010>-<end:010>.<ext>` after validating height ordering.
pub(crate) fn format_segment_filename(
    kind: SettledSegmentKind,
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<String, SettledSegmentsError> {
    segment_catalog::format_segment_filename(kind.as_segment_kind(), start_height, end_height)
        .map_err(map_catalog_error)
}

/// Strictly parses `<start:010>-<end:010>.<ext>` for `kind`.
pub(crate) fn parse_segment_filename(
    kind: SettledSegmentKind,
    file_name: &str,
) -> Result<(BlockHeight, BlockHeight), SettledSegmentsError> {
    segment_catalog::parse_segment_filename(kind.as_segment_kind(), file_name)
        .map_err(map_catalog_error)
}

/// Builds the full path `<store_root>/segments/<dir>/<start:010>-<end:010>.<ext>`.
pub(crate) fn segment_file_path(
    store_root: &Path,
    kind: SettledSegmentKind,
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<PathBuf, SettledSegmentsError> {
    let filename = format_segment_filename(kind, start_height, end_height)?;
    Ok(segment_dir_path(store_root, kind).join(filename))
}

/// Concrete external core segment file paths for one [`SettledSegmentIndexEntry`].
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SettledSegmentFilePaths {
    /// Always-present `ZSHRNG01` file path.
    pub(crate) shielded: PathBuf,
    /// Present when `has_supplement` is `true`.
    pub(crate) supplement: Option<PathBuf>,
}

#[cfg(test)]
impl SettledSegmentFilePaths {
    /// Resolves and validates external core file paths for `entry` under `store_root`.
    pub(crate) fn for_entry(
        store_root: &Path,
        entry: &SettledSegmentIndexEntry,
    ) -> Result<Self, SettledSegmentsError> {
        entry.validate()?;
        let start = entry.start_height;
        let end = entry.end_block.height;
        let shielded = segment_file_path(store_root, SettledSegmentKind::Shielded, start, end)?;
        let supplement = entry
            .has_supplement
            .then(|| segment_file_path(store_root, SettledSegmentKind::Supplement, start, end))
            .transpose()?;
        Ok(Self {
            shielded,
            supplement,
        })
    }
}

/// Authenticated metadata and checkpoint pin for one aligned core (`ZSHRNG01` +
/// optional `ZSTSUP01`) settled segment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SettledSegmentIndexEntry {
    /// First block height covered by the segment (inclusive).
    pub(crate) start_height: BlockHeight,
    /// Last block covered by the segment (inclusive).
    pub(crate) end_block: BlockId,
    /// Whether an aligned `ZSTSUP01` supplement segment is present.
    pub(crate) has_supplement: bool,
    /// Authenticated identity of the mandatory `ZSHRNG01` shielded file.
    pub(crate) shielded_identity: ShieldedSegmentIdentity,
    /// Authenticated identity of the optional `ZSTSUP01` supplement file.
    pub(crate) supplement_identity: Option<SupplementSegmentIdentity>,
    /// Cumulative canonical-fact sequence checkpoint at `end_block`.
    pub(crate) end_sequence_checkpoint: CanonicalSequenceCheckpoint,
}

impl SettledSegmentIndexEntry {
    /// Validates internal span, module/identity parity, and sequence checkpoint bounds.
    pub(crate) fn validate(&self) -> Result<(), SettledSegmentsError> {
        if self.start_height > self.end_block.height {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "settled segment reversed span {}..={}",
                self.start_height.value(),
                self.end_block.height.value()
            )));
        }
        let span_blocks = self.shielded_identity.block_count()?;
        self.validate_shielded_identity()?;
        self.validate_supplement_identity()?;
        self.validate_checkpoint(u64::from(span_blocks))?;
        Ok(())
    }

    fn validate_shielded_identity(&self) -> Result<(), SettledSegmentsError> {
        if self.shielded_identity.start_height != self.start_height
            || self.shielded_identity.end_block != self.end_block
        {
            return Err(SettledSegmentsError::ChainLinkage(
                "shielded segment identity span does not match index entry".to_owned(),
            ));
        }
        Ok(())
    }

    fn validate_supplement_identity(&self) -> Result<(), SettledSegmentsError> {
        match (self.has_supplement, &self.supplement_identity) {
            (false, None) => Ok(()),
            (true, Some(sup_id)) => {
                sup_id.block_count()?;
                if sup_id.network != self.shielded_identity.network
                    || sup_id.artifact_schema_version
                        != self.shielded_identity.artifact_schema_version
                    || sup_id.start_height != self.start_height
                    || sup_id.end_block != self.end_block
                {
                    return Err(SettledSegmentsError::ChainLinkage(
                        "supplement segment identity does not match shielded span".to_owned(),
                    ));
                }
                Ok(())
            }
            (true, None) | (false, Some(_)) => Err(SettledSegmentsError::InvalidFormat(
                "supplement module flag does not match supplement_identity presence".to_owned(),
            )),
        }
    }

    fn validate_checkpoint(&self, span_blocks: u64) -> Result<(), SettledSegmentsError> {
        let checkpoint = segment_catalog::CatalogSequenceCheckpoint {
            through: self.end_sequence_checkpoint.through(),
            retained_block_count: self.end_sequence_checkpoint.retained_block_count(),
            sequence_digest: self.end_sequence_checkpoint.sequence_digest(),
            logical_replay_bytes: self.end_sequence_checkpoint.logical_replay_bytes(),
        };
        checkpoint
            .validate(self.end_block, span_blocks)
            .map_err(map_catalog_error)
    }

    /// Encodes `self` into the strict `V1` big-endian binary representation.
    pub(crate) fn encode_v1(&self) -> Result<Vec<u8>, SettledSegmentsError> {
        self.validate()?;
        let mut out = Vec::with_capacity(384);
        out.extend_from_slice(&SETTLED_SEGMENT_INDEX_FORMAT_V1.to_be_bytes());
        out.push(core_flag_byte(self.has_supplement));
        out.push(0);
        encode_span(&mut out, self.start_height, self.end_block);
        let shielded = VersionedIdentityParts::from_shielded(&self.shielded_identity);
        encode_versioned_identity(&mut out, &shielded);
        match &self.supplement_identity {
            Some(sup_id) => {
                out.push(1);
                let parts = VersionedIdentityParts::from_supplement(sup_id);
                encode_versioned_identity(&mut out, &parts);
            }
            None => out.push(0),
        }
        encode_sequence_checkpoint(&mut out, self.end_sequence_checkpoint);
        Ok(out)
    }

    /// Decodes one `V1` big-endian binary record, failing closed on any anomaly.
    pub(crate) fn decode_v1(bytes: &[u8]) -> Result<Self, SettledSegmentsError> {
        let entry = Self::decode_v1_unvalidated(bytes)?;
        entry.validate()?;
        Ok(entry)
    }

    /// Decodes one `V1` record's fields and format without [`Self::validate`].
    ///
    /// Only a caller that compares the result with an entry it already
    /// validated may skip the validation: an equal entry passes it as that
    /// entry did.
    pub(crate) fn decode_v1_unvalidated(bytes: &[u8]) -> Result<Self, SettledSegmentsError> {
        let mut cursor = ByteReader::new(bytes);
        let version = cursor.read_u16_be("index.format_version")?;
        if version != SETTLED_SEGMENT_INDEX_FORMAT_V1 {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "unsupported settled segment index format version {version}"
            )));
        }
        let flag_byte = cursor.read_u8("index.module_flags")?;
        let has_supplement = parse_core_flag_byte(flag_byte)?;
        let reserved = cursor.read_u8("index.reserved")?;
        if reserved != 0 {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "non-zero reserved byte {reserved} in settled segment index entry"
            )));
        }
        let (start_height, end_block) = decode_span(&mut cursor, "index")?;
        let shielded_identity = decode_versioned_identity(&mut cursor, "shielded")?.into_shielded();
        let supplement_identity = if cursor.read_bool("index.has_supplement")? {
            Some(decode_versioned_identity(&mut cursor, "supplement")?.into_supplement())
        } else {
            None
        };
        let end_sequence_checkpoint = decode_sequence_checkpoint(&mut cursor)?;
        cursor.finish("SettledSegmentIndexEntry")?;
        Ok(Self {
            start_height,
            end_block,
            has_supplement,
            shielded_identity,
            supplement_identity,
            end_sequence_checkpoint,
        })
    }
}

/// Encodes one decoupled `ZSBLKB01` [`RawBlockSegmentIdentity`] into the `V1`
/// big-endian binary format stored in `settled_raw_block_segment_index`.
pub(crate) fn encode_raw_block_index_entry_v1(
    id: &RawBlockSegmentIdentity,
) -> Result<Vec<u8>, SettledSegmentsError> {
    let _ = id.block_count()?;
    let mut out = Vec::with_capacity(160);
    out.extend_from_slice(&SETTLED_SEGMENT_INDEX_FORMAT_V1.to_be_bytes());
    encode_raw_block_identity(&mut out, id);
    Ok(out)
}

/// Decodes and validates one `V1` `settled_raw_block_segment_index` record.
pub(crate) fn decode_raw_block_index_entry_v1(
    bytes: &[u8],
) -> Result<RawBlockSegmentIdentity, SettledSegmentsError> {
    let id = decode_raw_block_index_entry_v1_unvalidated(bytes)?;
    let _ = id.block_count()?;
    Ok(id)
}

/// Decodes one `V1` `settled_raw_block_segment_index` record without span validation.
pub(crate) fn decode_raw_block_index_entry_v1_unvalidated(
    bytes: &[u8],
) -> Result<RawBlockSegmentIdentity, SettledSegmentsError> {
    let mut cursor = ByteReader::new(bytes);
    let version = cursor.read_u16_be("raw_index.format_version")?;
    if version != SETTLED_SEGMENT_INDEX_FORMAT_V1 {
        return Err(SettledSegmentsError::InvalidFormat(format!(
            "unsupported raw block segment index format version {version}"
        )));
    }
    let id = decode_raw_block_identity(&mut cursor)?;
    cursor.finish("RawBlockSegmentIdentity")?;
    Ok(id)
}

/// Validates contiguity, span integrity, shared network, and boundary alignment
/// of decoupled `raw_block_entries` against the core catalog's `first_height`
/// and `sealed_tip`.
pub(crate) fn validate_contiguous_raw_block_entries(
    entries: &[RawBlockSegmentIdentity],
    first_height: Option<BlockHeight>,
    sealed_tip: Option<BlockId>,
) -> Result<Option<Network>, SettledSegmentsError> {
    if entries.is_empty() {
        return Ok(None);
    }
    let (Some(expected_first), Some(expected_tip)) = (first_height, sealed_tip) else {
        return Err(SettledSegmentsError::ChainLinkage(
            "raw_block_entries present without core settled segments".to_owned(),
        ));
    };
    if entries[0].start_height != expected_first {
        return Err(SettledSegmentsError::ChainLinkage(format!(
            "raw_block_entries first height {} disagrees with core first height {}",
            entries[0].start_height.value(),
            expected_first.value()
        )));
    }
    if let Some(last) = entries.last()
        && last.end_block != expected_tip
    {
        return Err(SettledSegmentsError::ChainLinkage(
            "raw_block_entries trailing end_block disagrees with sealed_tip".to_owned(),
        ));
    }
    let mut prior: Option<&RawBlockSegmentIdentity> = None;
    let mut expected_network: Option<Network> = None;
    for entry in entries {
        let _ = entry.block_count()?;
        match expected_network {
            Some(net) if net != entry.network => {
                return Err(SettledSegmentsError::ChainLinkage(
                    "raw block segment entries mix distinct networks".to_owned(),
                ));
            }
            Some(_) => {}
            None => expected_network = Some(entry.network),
        }
        if let Some(prev) = prior {
            let expected_start = prev.end_block.height.value().checked_add(1);
            if expected_start != Some(entry.start_height.value()) {
                return Err(SettledSegmentsError::ChainLinkage(format!(
                    "non-contiguous raw block segment entries: prev end {} next start {}",
                    prev.end_block.height.value(),
                    entry.start_height.value()
                )));
            }
        }
        prior = Some(entry);
    }
    Ok(expected_network)
}

/// Validates contiguity, span integrity, and shared network across `entries`.
pub(crate) fn validate_contiguous_index_entries(
    entries: &[SettledSegmentIndexEntry],
) -> Result<Option<Network>, SettledSegmentsError> {
    let mut prior: Option<&SettledSegmentIndexEntry> = None;
    let mut expected_network: Option<Network> = None;
    for entry in entries {
        entry.validate()?;
        let entry_network = entry.shielded_identity.network;
        match expected_network {
            Some(net) if net != entry_network => {
                return Err(SettledSegmentsError::ChainLinkage(
                    "settled segment entries mix distinct networks".to_owned(),
                ));
            }
            Some(_) => {}
            None => expected_network = Some(entry_network),
        }
        if let Some(prev_entry) = prior {
            check_entry_contiguity(prev_entry, entry)?;
        }
        prior = Some(entry);
    }
    Ok(expected_network)
}

fn check_entry_contiguity(
    prev_entry: &SettledSegmentIndexEntry,
    next_entry: &SettledSegmentIndexEntry,
) -> Result<(), SettledSegmentsError> {
    let expected_start = prev_entry.end_block.height.value().checked_add(1);
    if expected_start != Some(next_entry.start_height.value()) {
        return Err(SettledSegmentsError::ChainLinkage(format!(
            "non-contiguous segment entries: prev end {} next start {}",
            prev_entry.end_block.height.value(),
            next_entry.start_height.value()
        )));
    }
    let span_blocks = u64::from(next_entry.shielded_identity.block_count()?);
    let expected_retained = prev_entry
        .end_sequence_checkpoint
        .retained_block_count()
        .checked_add(span_blocks);
    if expected_retained != Some(next_entry.end_sequence_checkpoint.retained_block_count()) {
        return Err(SettledSegmentsError::ChainLinkage(
            "non-contiguous retained_block_count across settled segments".to_owned(),
        ));
    }
    if next_entry.end_sequence_checkpoint.logical_replay_bytes()
        <= prev_entry.end_sequence_checkpoint.logical_replay_bytes()
    {
        return Err(SettledSegmentsError::ChainLinkage(
            "logical_replay_bytes did not strictly increase across settled segments".to_owned(),
        ));
    }
    Ok(())
}

/// JSON-persisted manifest enumerating pinned external settled segments.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CanonicalSegmentsManifest {
    /// Manifest format revision (`CANONICAL_SEGMENTS_MANIFEST_SCHEMA_VERSION`).
    pub(crate) schema_version: u32,
    /// Network shared by every entry in this store.
    pub(crate) network: Network,
    /// Last block pinned in `entries`, or `None` when zero segments are sealed.
    pub(crate) sealed_tip: Option<BlockId>,
    /// Ordered, contiguous core settled segment entries up through `sealed_tip`.
    pub(crate) entries: Vec<SettledSegmentIndexEntry>,
    /// Optional ordered, contiguous `ZSBLKB01` raw-block segment entries covering
    /// the exact same `[first_height ..= sealed_tip]` range when retained.
    pub(crate) raw_block_entries: Vec<RawBlockSegmentIdentity>,
}

impl CanonicalSegmentsManifest {
    /// Builds a validated manifest from contiguous core `entries` and explicit `network`
    /// with no raw-block entries.
    #[cfg(test)]
    pub(crate) fn from_entries(
        network: Network,
        entries: Vec<SettledSegmentIndexEntry>,
    ) -> Result<Self, SettledSegmentsError> {
        Self::from_entries_with_raw_blocks(network, entries, Vec::new())
    }

    /// Builds a validated manifest from contiguous core `entries`, decoupled
    /// `raw_block_entries`, and explicit `network`.
    pub(crate) fn from_entries_with_raw_blocks(
        network: Network,
        entries: Vec<SettledSegmentIndexEntry>,
        raw_block_entries: Vec<RawBlockSegmentIdentity>,
    ) -> Result<Self, SettledSegmentsError> {
        let sealed_tip = entries.last().map(|last| last.end_block);
        let manifest = Self {
            schema_version: CANONICAL_SEGMENTS_MANIFEST_SCHEMA_VERSION,
            network,
            sealed_tip,
            entries,
            raw_block_entries,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Validates schema version, network uniformity, contiguity, raw-block coverage,
    /// and `sealed_tip`.
    pub(crate) fn validate(&self) -> Result<(), SettledSegmentsError> {
        if self.schema_version != CANONICAL_SEGMENTS_MANIFEST_SCHEMA_VERSION {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "unsupported canonical segments manifest version {}",
                self.schema_version
            )));
        }
        let entries_net = validate_contiguous_index_entries(&self.entries)?;
        if let Some(net) = entries_net
            && net != self.network
        {
            return Err(SettledSegmentsError::ChainLinkage(
                "manifest network disagrees with segment entries".to_owned(),
            ));
        }
        let expected_tip = self.entries.last().map(|last| last.end_block);
        if self.sealed_tip != expected_tip {
            return Err(SettledSegmentsError::ChainLinkage(
                "manifest sealed_tip disagrees with trailing entry end_block".to_owned(),
            ));
        }
        let raw_net = validate_contiguous_raw_block_entries(
            &self.raw_block_entries,
            self.entries.first().map(|entry| entry.start_height),
            self.sealed_tip,
        )?;
        if let Some(net) = raw_net
            && net != self.network
        {
            return Err(SettledSegmentsError::ChainLinkage(
                "manifest network disagrees with raw block segment entries".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Reads and validates `<store_root>/segments-manifest.json`.
pub(crate) fn read_segments_manifest(
    store_root: &Path,
) -> Result<CanonicalSegmentsManifest, SettledSegmentsError> {
    let root_dir = VerifiedDir::open_existing(store_root, &[])?;
    let (raw, _) = root_dir.read_bounded_regular_file_nofollow(
        SEGMENTS_MANIFEST_FILE_NAME,
        MAX_SEGMENTS_MANIFEST_BYTES,
    )?;
    let parsed: ManifestJson = serde_json::from_slice(&raw)?;
    let manifest = parsed.into_domain()?;
    manifest.validate()?;
    Ok(manifest)
}

/// Atomically writes and fsyncs `<store_root>/segments-manifest.json`.
pub(crate) fn write_segments_manifest_atomic(
    store_root: &Path,
    manifest: &CanonicalSegmentsManifest,
) -> Result<(), SettledSegmentsError> {
    let root_dir = VerifiedDir::create_or_open(store_root, &[])?;
    write_segments_manifest_atomic_in_dir(&root_dir, manifest)
}

/// Atomically writes and fsyncs `segments-manifest.json` via a pinned [`VerifiedDir`].
pub(super) fn write_segments_manifest_atomic_in_dir(
    root_dir: &VerifiedDir,
    manifest: &CanonicalSegmentsManifest,
) -> Result<(), SettledSegmentsError> {
    write_segments_manifest_atomic_in_dir_with_limit(
        root_dir,
        manifest,
        MAX_SEGMENTS_MANIFEST_BYTES,
    )
}

pub(super) fn write_segments_manifest_atomic_in_dir_with_limit(
    root_dir: &VerifiedDir,
    manifest: &CanonicalSegmentsManifest,
    max_bytes: usize,
) -> Result<(), SettledSegmentsError> {
    manifest.validate()?;
    let dto = ManifestJson::from_domain(manifest);
    let mut bytes = serde_json::to_vec_pretty(&dto)?;
    bytes.push(b'\n');
    if bytes.len() > max_bytes {
        return Err(SettledSegmentsError::InvalidFormat(format!(
            "canonical segments manifest length {} exceeds {max_bytes}-byte limit",
            bytes.len()
        )));
    }
    root_dir.write_file_atomic(SEGMENTS_MANIFEST_FILE_NAME, &bytes)
}

#[derive(Clone, Copy)]
struct VersionedIdentityParts {
    network: Network,
    artifact_schema_version: u16,
    start_height: BlockHeight,
    end_block: BlockId,
    sha256: [u8; 32],
    index_sha256: [u8; 32],
    fs_verity_sha256: Option<[u8; 32]>,
}

impl VersionedIdentityParts {
    const fn from_shielded(id: &ShieldedSegmentIdentity) -> Self {
        Self {
            network: id.network,
            artifact_schema_version: id.artifact_schema_version,
            start_height: id.start_height,
            end_block: id.end_block,
            sha256: id.sha256,
            index_sha256: id.index_sha256,
            fs_verity_sha256: id.fs_verity_sha256,
        }
    }

    const fn from_supplement(id: &SupplementSegmentIdentity) -> Self {
        Self {
            network: id.network,
            artifact_schema_version: id.artifact_schema_version,
            start_height: id.start_height,
            end_block: id.end_block,
            sha256: id.sha256,
            index_sha256: id.index_sha256,
            fs_verity_sha256: id.fs_verity_sha256,
        }
    }

    const fn into_shielded(self) -> ShieldedSegmentIdentity {
        ShieldedSegmentIdentity {
            network: self.network,
            artifact_schema_version: self.artifact_schema_version,
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.sha256,
            index_sha256: self.index_sha256,
            fs_verity_sha256: self.fs_verity_sha256,
        }
    }

    const fn into_supplement(self) -> SupplementSegmentIdentity {
        SupplementSegmentIdentity {
            network: self.network,
            artifact_schema_version: self.artifact_schema_version,
            start_height: self.start_height,
            end_block: self.end_block,
            sha256: self.sha256,
            index_sha256: self.index_sha256,
            fs_verity_sha256: self.fs_verity_sha256,
        }
    }
}

fn encode_span(out: &mut Vec<u8>, start_height: BlockHeight, end_block: BlockId) {
    out.extend_from_slice(&start_height.value().to_be_bytes());
    out.extend_from_slice(&end_block.height.value().to_be_bytes());
    out.extend_from_slice(&encode_internal_block_hash(end_block.hash));
}

fn decode_span(
    cursor: &mut ByteReader<'_>,
    label: &str,
) -> Result<(BlockHeight, BlockId), SettledSegmentsError> {
    let start_val = cursor.read_u32_be(label)?;
    let end_val = cursor.read_u32_be(label)?;
    let hash_bytes = cursor.read_array::<32>(label)?;
    let end_hash = decode_internal_block_hash(&hash_bytes).map_err(|err| {
        SettledSegmentsError::InvalidFormat(format!("invalid {label} block hash: {err}"))
    })?;
    Ok((
        BlockHeight::new(start_val),
        BlockId::new(BlockHeight::new(end_val), end_hash),
    ))
}

fn encode_optional_verity(out: &mut Vec<u8>, verity: Option<[u8; 32]>) {
    match verity {
        Some(digest) => {
            out.push(1);
            out.extend_from_slice(&digest);
        }
        None => out.push(0),
    }
}

fn decode_optional_verity(
    cursor: &mut ByteReader<'_>,
    label: &str,
) -> Result<Option<[u8; 32]>, SettledSegmentsError> {
    if cursor.read_bool(label)? {
        Ok(Some(cursor.read_array::<32>(label)?))
    } else {
        Ok(None)
    }
}

fn encode_versioned_identity(out: &mut Vec<u8>, id: &VersionedIdentityParts) {
    out.extend_from_slice(&id.network.id().to_be_bytes());
    out.extend_from_slice(&id.artifact_schema_version.to_be_bytes());
    encode_span(out, id.start_height, id.end_block);
    out.extend_from_slice(&id.sha256);
    out.extend_from_slice(&id.index_sha256);
    encode_optional_verity(out, id.fs_verity_sha256);
}

fn decode_versioned_identity(
    cursor: &mut ByteReader<'_>,
    label: &str,
) -> Result<VersionedIdentityParts, SettledSegmentsError> {
    let net_label = format!("{label}.network");
    let schema_label = format!("{label}.artifact_schema_version");
    let sha_label = format!("{label}.sha256");
    let idx_sha_label = format!("{label}.index_sha256");
    let verity_label = format!("{label}.fs_verity");
    let network = decode_network_id(cursor.read_u32_be(&net_label)?)?;
    let artifact_schema_version = cursor.read_u16_be(&schema_label)?;
    let (start_height, end_block) = decode_span(cursor, label)?;
    let sha256 = cursor.read_array::<32>(&sha_label)?;
    let index_sha256 = cursor.read_array::<32>(&idx_sha_label)?;
    let fs_verity_sha256 = decode_optional_verity(cursor, &verity_label)?;
    Ok(VersionedIdentityParts {
        network,
        artifact_schema_version,
        start_height,
        end_block,
        sha256,
        index_sha256,
        fs_verity_sha256,
    })
}

fn encode_raw_block_identity(out: &mut Vec<u8>, id: &RawBlockSegmentIdentity) {
    out.extend_from_slice(&id.network.id().to_be_bytes());
    out.extend_from_slice(&id.codec.id().to_be_bytes());
    encode_span(out, id.start_height, id.end_block);
    out.extend_from_slice(&id.sha256);
    out.extend_from_slice(&id.index_sha256);
    encode_optional_verity(out, id.fs_verity_sha256);
}

fn decode_raw_block_identity(
    cursor: &mut ByteReader<'_>,
) -> Result<RawBlockSegmentIdentity, SettledSegmentsError> {
    let network = decode_network_id(cursor.read_u32_be("raw_block.network")?)?;
    let codec_id = cursor.read_u16_be("raw_block.codec")?;
    let codec = RawBlockCodec::from_id(codec_id).ok_or_else(|| {
        SettledSegmentsError::InvalidFormat(format!("unsupported raw block codec id {codec_id}"))
    })?;
    let (start_height, end_block) = decode_span(cursor, "raw_block")?;
    let sha256 = cursor.read_array::<32>("raw_block.sha256")?;
    let index_sha256 = cursor.read_array::<32>("raw_block.index_sha256")?;
    let fs_verity_sha256 = decode_optional_verity(cursor, "raw_block.fs_verity")?;
    Ok(RawBlockSegmentIdentity {
        network,
        codec,
        start_height,
        end_block,
        sha256,
        index_sha256,
        fs_verity_sha256,
    })
}

fn encode_sequence_checkpoint(out: &mut Vec<u8>, checkpoint: CanonicalSequenceCheckpoint) {
    let through = checkpoint.through();
    let digest = checkpoint.sequence_digest();
    out.extend_from_slice(&through.height.value().to_be_bytes());
    out.extend_from_slice(&encode_internal_block_hash(through.hash));
    out.extend_from_slice(&checkpoint.retained_block_count().to_be_bytes());
    out.extend_from_slice(&digest.version().value().to_be_bytes());
    out.extend_from_slice(&digest.block_count().to_be_bytes());
    out.extend_from_slice(&digest.as_bytes());
    out.extend_from_slice(&checkpoint.logical_replay_bytes().to_be_bytes());
}

fn decode_sequence_checkpoint(
    cursor: &mut ByteReader<'_>,
) -> Result<CanonicalSequenceCheckpoint, SettledSegmentsError> {
    let height = cursor.read_u32_be("checkpoint.height")?;
    let hash_bytes = cursor.read_array::<32>("checkpoint.hash")?;
    let hash = decode_internal_block_hash(&hash_bytes).map_err(|err| {
        SettledSegmentsError::InvalidFormat(format!("invalid checkpoint hash: {err}"))
    })?;
    let retained_block_count = cursor.read_u64_be("checkpoint.retained_block_count")?;
    let version_u16 = cursor.read_u16_be("checkpoint.sequence_digest_version")?;
    let digest_version = CanonicalBlockFactsSequenceDigestVersion::try_from(version_u16)
        .map_err(|err| SettledSegmentsError::InvalidFormat(err.to_string()))?;
    let digest_count = cursor.read_u64_be("checkpoint.sequence_digest_block_count")?;
    let digest_bytes = cursor.read_array::<32>("checkpoint.sequence_digest")?;
    let logical_replay_bytes = cursor.read_u64_be("checkpoint.logical_replay_bytes")?;
    let digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
        digest_version,
        digest_count,
        digest_bytes,
    );
    Ok(CanonicalSequenceCheckpoint::from_admitted_parts(
        BlockId::new(BlockHeight::new(height), hash),
        retained_block_count,
        digest,
        logical_replay_bytes,
    ))
}

fn decode_network_id(network_id: u32) -> Result<Network, SettledSegmentsError> {
    Network::from_id(network_id).ok_or_else(|| {
        SettledSegmentsError::InvalidFormat(format!("unknown network id {network_id}"))
    })
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestJson {
    schema_version: u32,
    network: String,
    sealed_tip: Option<ManifestBlockIdJson>,
    entries: Vec<ManifestSegmentEntryJson>,
    raw_block_entries: Vec<ManifestRawBlockIdentityJson>,
}

impl ManifestJson {
    fn from_domain(manifest: &CanonicalSegmentsManifest) -> Self {
        Self {
            schema_version: manifest.schema_version,
            network: encode_zinder_native_chain_name(manifest.network).to_owned(),
            sealed_tip: manifest.sealed_tip.map(ManifestBlockIdJson::from_domain),
            entries: manifest
                .entries
                .iter()
                .map(ManifestSegmentEntryJson::from_domain)
                .collect(),
            raw_block_entries: manifest
                .raw_block_entries
                .iter()
                .map(ManifestRawBlockIdentityJson::from_domain)
                .collect(),
        }
    }

    fn into_domain(self) -> Result<CanonicalSegmentsManifest, SettledSegmentsError> {
        let network = decode_native_network(&self.network)?;
        let sealed_tip = self
            .sealed_tip
            .map(ManifestBlockIdJson::into_domain)
            .transpose()?;
        let entries = self
            .entries
            .into_iter()
            .map(ManifestSegmentEntryJson::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        let raw_block_entries = self
            .raw_block_entries
            .into_iter()
            .map(ManifestRawBlockIdentityJson::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(CanonicalSegmentsManifest {
            schema_version: self.schema_version,
            network,
            sealed_tip,
            entries,
            raw_block_entries,
        })
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestBlockIdJson {
    height: u32,
    hash: String,
}

impl ManifestBlockIdJson {
    fn from_domain(block_id: BlockId) -> Self {
        Self {
            height: block_id.height.value(),
            hash: encode_rpc_block_hash_hex(block_id.hash),
        }
    }

    fn into_domain(self) -> Result<BlockId, SettledSegmentsError> {
        let hash = decode_rpc_hash(&self.hash, "block_id.hash")?;
        Ok(BlockId::new(BlockHeight::new(self.height), hash))
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestModulesJson {
    supplement: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestVersionedIdentityJson {
    network: String,
    artifact_schema_version: u16,
    start_height: u32,
    end_block: ManifestBlockIdJson,
    sha256: String,
    index_sha256: String,
    fs_verity_sha256: Option<String>,
}

impl ManifestVersionedIdentityJson {
    fn from_parts(parts: &VersionedIdentityParts) -> Self {
        Self {
            network: encode_zinder_native_chain_name(parts.network).to_owned(),
            artifact_schema_version: parts.artifact_schema_version,
            start_height: parts.start_height.value(),
            end_block: ManifestBlockIdJson::from_domain(parts.end_block),
            sha256: encode_lower_hex_32(parts.sha256),
            index_sha256: encode_lower_hex_32(parts.index_sha256),
            fs_verity_sha256: parts.fs_verity_sha256.map(encode_lower_hex_32),
        }
    }

    fn into_parts(self, label: &str) -> Result<VersionedIdentityParts, SettledSegmentsError> {
        let sha_label = format!("{label}.sha256");
        let idx_sha_label = format!("{label}.index_sha256");
        let verity_label = format!("{label}.fs_verity_sha256");
        Ok(VersionedIdentityParts {
            network: decode_native_network(&self.network)?,
            artifact_schema_version: self.artifact_schema_version,
            start_height: BlockHeight::new(self.start_height),
            end_block: self.end_block.into_domain()?,
            sha256: decode_lower_hex_32(&self.sha256, &sha_label)?,
            index_sha256: decode_lower_hex_32(&self.index_sha256, &idx_sha_label)?,
            fs_verity_sha256: self
                .fs_verity_sha256
                .as_deref()
                .map(|hex| decode_lower_hex_32(hex, &verity_label))
                .transpose()?,
        })
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestRawBlockIdentityJson {
    network: String,
    codec: String,
    start_height: u32,
    end_block: ManifestBlockIdJson,
    sha256: String,
    index_sha256: String,
    fs_verity_sha256: Option<String>,
}

impl ManifestRawBlockIdentityJson {
    fn from_domain(id: &RawBlockSegmentIdentity) -> Self {
        Self {
            network: encode_zinder_native_chain_name(id.network).to_owned(),
            codec: encode_raw_codec_name(id.codec).to_owned(),
            start_height: id.start_height.value(),
            end_block: ManifestBlockIdJson::from_domain(id.end_block),
            sha256: encode_lower_hex_32(id.sha256),
            index_sha256: encode_lower_hex_32(id.index_sha256),
            fs_verity_sha256: id.fs_verity_sha256.map(encode_lower_hex_32),
        }
    }

    fn into_domain(self) -> Result<RawBlockSegmentIdentity, SettledSegmentsError> {
        let sha256 = decode_lower_hex_32(&self.sha256, "raw_block_identity.sha256")?;
        let index_sha256 =
            decode_lower_hex_32(&self.index_sha256, "raw_block_identity.index_sha256")?;
        let fs_verity_sha256 = self
            .fs_verity_sha256
            .as_deref()
            .map(|hex| decode_lower_hex_32(hex, "raw_block_identity.fs_verity_sha256"))
            .transpose()?;
        Ok(RawBlockSegmentIdentity {
            network: decode_native_network(&self.network)?,
            codec: decode_raw_codec_name(&self.codec)?,
            start_height: BlockHeight::new(self.start_height),
            end_block: self.end_block.into_domain()?,
            sha256,
            index_sha256,
            fs_verity_sha256,
        })
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestSequenceCheckpointJson {
    through: ManifestBlockIdJson,
    retained_block_count: u64,
    sequence_digest_version: u16,
    sequence_digest_block_count: u64,
    sequence_digest_sha256: String,
    logical_replay_bytes: u64,
}

impl ManifestSequenceCheckpointJson {
    fn from_domain(cp: CanonicalSequenceCheckpoint) -> Self {
        let digest = cp.sequence_digest();
        Self {
            through: ManifestBlockIdJson::from_domain(cp.through()),
            retained_block_count: cp.retained_block_count(),
            sequence_digest_version: digest.version().value(),
            sequence_digest_block_count: digest.block_count(),
            sequence_digest_sha256: encode_lower_hex_32(digest.as_bytes()),
            logical_replay_bytes: cp.logical_replay_bytes(),
        }
    }

    fn into_domain(self) -> Result<CanonicalSequenceCheckpoint, SettledSegmentsError> {
        let through = self.through.into_domain()?;
        let version =
            CanonicalBlockFactsSequenceDigestVersion::try_from(self.sequence_digest_version)
                .map_err(|err| SettledSegmentsError::InvalidFormat(err.to_string()))?;
        let digest_bytes =
            decode_lower_hex_32(&self.sequence_digest_sha256, "sequence_digest_sha256")?;
        let digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            version,
            self.sequence_digest_block_count,
            digest_bytes,
        );
        Ok(CanonicalSequenceCheckpoint::from_admitted_parts(
            through,
            self.retained_block_count,
            digest,
            self.logical_replay_bytes,
        ))
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestSegmentEntryJson {
    start_height: u32,
    end_block: ManifestBlockIdJson,
    modules: ManifestModulesJson,
    shielded_identity: ManifestVersionedIdentityJson,
    supplement_identity: Option<ManifestVersionedIdentityJson>,
    end_sequence_checkpoint: ManifestSequenceCheckpointJson,
}

impl ManifestSegmentEntryJson {
    fn from_domain(entry: &SettledSegmentIndexEntry) -> Self {
        let shielded = VersionedIdentityParts::from_shielded(&entry.shielded_identity);
        Self {
            start_height: entry.start_height.value(),
            end_block: ManifestBlockIdJson::from_domain(entry.end_block),
            modules: ManifestModulesJson {
                supplement: entry.has_supplement,
            },
            shielded_identity: ManifestVersionedIdentityJson::from_parts(&shielded),
            supplement_identity: entry.supplement_identity.as_ref().map(|sup| {
                let parts = VersionedIdentityParts::from_supplement(sup);
                ManifestVersionedIdentityJson::from_parts(&parts)
            }),
            end_sequence_checkpoint: ManifestSequenceCheckpointJson::from_domain(
                entry.end_sequence_checkpoint,
            ),
        }
    }

    fn into_domain(self) -> Result<SettledSegmentIndexEntry, SettledSegmentsError> {
        let shielded_identity = self
            .shielded_identity
            .into_parts("shielded_identity")?
            .into_shielded();
        let supplement_identity = self
            .supplement_identity
            .map(|sup| sup.into_parts("supplement_identity"))
            .transpose()?
            .map(VersionedIdentityParts::into_supplement);
        Ok(SettledSegmentIndexEntry {
            start_height: BlockHeight::new(self.start_height),
            end_block: self.end_block.into_domain()?,
            has_supplement: self.modules.supplement,
            shielded_identity,
            supplement_identity,
            end_sequence_checkpoint: self.end_sequence_checkpoint.into_domain()?,
        })
    }
}

fn decode_native_network(raw: &str) -> Result<Network, SettledSegmentsError> {
    decode_zinder_native_chain_name(raw).map_err(|err| {
        SettledSegmentsError::InvalidFormat(format!("invalid network name {raw:?}: {err}"))
    })
}

fn decode_rpc_hash(hex_str: &str, field: &str) -> Result<BlockHash, SettledSegmentsError> {
    if hex_str.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(SettledSegmentsError::InvalidFormat(format!(
            "manifest {field} must be lowercase hex"
        )));
    }
    decode_rpc_block_hash_hex(hex_str).map_err(|err| {
        SettledSegmentsError::InvalidFormat(format!("invalid manifest {field}: {err}"))
    })
}

const fn encode_raw_codec_name(codec: RawBlockCodec) -> &'static str {
    codec.name()
}

fn decode_raw_codec_name(raw: &str) -> Result<RawBlockCodec, SettledSegmentsError> {
    match raw {
        "none" => Ok(RawBlockCodec::None),
        "zstd" => Ok(RawBlockCodec::Zstd),
        other => Err(SettledSegmentsError::InvalidFormat(format!(
            "unsupported raw block codec {other:?}"
        ))),
    }
}

fn encode_lower_hex_32(bytes: [u8; 32]) -> String {
    const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in bytes {
        out.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

fn decode_lower_hex_32(hex_str: &str, field: &str) -> Result<[u8; 32], SettledSegmentsError> {
    if hex_str.len() != 64 {
        return Err(SettledSegmentsError::InvalidFormat(format!(
            "expected 64 lowercase hex characters for {field}"
        )));
    }
    let mut out = [0_u8; 32];
    let bytes = hex_str.as_bytes();
    for (idx, slot) in out.iter_mut().enumerate() {
        let hi = decode_lower_nibble(bytes[idx * 2], field)?;
        let lo = decode_lower_nibble(bytes[idx * 2 + 1], field)?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_lower_nibble(byte: u8, field: &str) -> Result<u8, SettledSegmentsError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(SettledSegmentsError::InvalidFormat(format!(
            "non-lowercase-hex character in {field}"
        ))),
    }
}
