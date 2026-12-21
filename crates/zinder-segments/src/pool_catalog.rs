//! Public v1 settled-segment pool catalog (`zinder-pool-catalog.v1`) and
//! content-addressed object path helpers.
//!
//! This module is pure sans-I/O and `wasm32-unknown-unknown --no-default-features`
//! clean. Each published segment entry explicitly separates:
//! - `content_sha256`: SHA-256 of the complete published object (including its
//!   32-byte trailer), which addresses `v1/objects/<sha256[..2]>/<content_sha256>.zseg`.
//! - `file_sha256`: pre-trailer SHA-256 committed inside the segment's 32-byte
//!   trailer.
//! - `index_sha256`: SHA-256 over the segment header, raw index tables, and
//!   trailer for `O(index)` partial HTTP `Range` authentication.
//! - `byte_len`: exact total byte length of the segment object.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use zinder_core::{
    BlockHeight, BlockId, Network,
    wire::{
        decode_internal_block_hash, decode_zinder_native_chain_name, encode_internal_block_hash,
        encode_zinder_native_chain_name,
    },
};

use crate::{
    SegmentCodec, SegmentKind,
    catalog::{SEGMENTS_DIR_NAME, format_segment_filename},
};

/// Format identifier emitted in JSON [`PoolCatalogV1`] documents.
pub const POOL_CATALOG_FORMAT: &str = "zinder-pool-catalog.v1";
/// Schema revision emitted in [`PoolCatalogV1`] documents.
pub const POOL_CATALOG_SCHEMA_VERSION: u32 = 1;
/// Maximum accepted serialized byte length of a [`PoolCatalogV1`] document.
pub const MAX_POOL_CATALOG_BYTES: usize = 32 * 1024 * 1024;
/// Immutable content-addressed segment object prefix.
pub const POOL_OBJECTS_PREFIX: &str = "v1/objects";
/// Immutable content-addressed pool catalog prefix.
pub const POOL_CATALOGS_PREFIX: &str = "v1/catalogs";
/// Immutable content-addressed checkpoint directory prefix.
pub const POOL_CHECKPOINTS_PREFIX: &str = "v1/checkpoints";
/// Mutable availability track prefix.
pub const POOL_TRACKS_PREFIX: &str = "v1/tracks";
/// Filename of the signed availability envelope under each track.
pub const POOL_AVAILABILITY_FILE_NAME: &str = "availability.v1.json";

const MAX_POOL_CATALOG_ENTRIES: usize = 4_194_304;
const MAX_TRACK_ID_LEN: usize = 128;

/// Errors returned while constructing, validating, encoding, or decoding [`PoolCatalogV1`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PoolCatalogError {
    /// Catalog exceeds the size cap or contains malformed JSON, hex, or fields.
    #[error("invalid pool catalog format: {0}")]
    InvalidFormat(String),
    /// Non-contiguous heights, mismatched bounds, or invalid raw-block coverage.
    #[error("pool catalog linkage error: {0}")]
    Linkage(String),
    /// Track identifier or relative path violates pool path safety invariants.
    #[error("invalid pool path: {0}")]
    InvalidPath(String),
}

/// Validates a track identifier for `v1/tracks/<track_id>/availability.v1.json`.
pub fn validate_track_id(track_id: &str) -> Result<(), PoolCatalogError> {
    if track_id.is_empty()
        || track_id.len() > MAX_TRACK_ID_LEN
        || track_id.starts_with('.')
        || track_id.ends_with('.')
        || track_id.contains("..")
        || !track_id
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.'))
    {
        return Err(PoolCatalogError::InvalidPath(format!(
            "invalid pool track_id '{track_id}'"
        )));
    }
    Ok(())
}

/// Returns the immutable relative object path `v1/objects/<sha256[..2]>/<content_sha256>.zseg`.
#[must_use]
pub fn pool_object_relative_path(content_sha256: [u8; 32]) -> String {
    let digest_hex = hex::encode(content_sha256);
    format!(
        "{POOL_OBJECTS_PREFIX}/{}/{digest_hex}.zseg",
        &digest_hex[..2]
    )
}

/// Returns the immutable relative catalog path `v1/catalogs/<sha256[..2]>/<sha256>.json`.
#[must_use]
pub fn pool_catalog_relative_path(catalog_sha256: [u8; 32]) -> String {
    let digest_hex = hex::encode(catalog_sha256);
    format!(
        "{POOL_CATALOGS_PREFIX}/{}/{digest_hex}.json",
        &digest_hex[..2]
    )
}

/// Returns the immutable relative checkpoint file path
/// `v1/checkpoints/<sha256[..2]>/<sha256>/<relative_file>`.
pub fn pool_checkpoint_file_relative_path(
    checkpoint_sha256: [u8; 32],
    relative_file: &str,
) -> Result<String, PoolCatalogError> {
    validate_safe_relative_path(relative_file)?;
    let digest_hex = hex::encode(checkpoint_sha256);
    Ok(format!(
        "{POOL_CHECKPOINTS_PREFIX}/{}/{digest_hex}/{relative_file}",
        &digest_hex[..2]
    ))
}

/// Returns the mutable track availability path `v1/tracks/<track_id>/availability.v1.json`.
pub fn pool_track_availability_relative_path(track_id: &str) -> Result<String, PoolCatalogError> {
    validate_track_id(track_id)?;
    Ok(format!(
        "{POOL_TRACKS_PREFIX}/{track_id}/{POOL_AVAILABILITY_FILE_NAME}"
    ))
}

/// Validates that a slash-separated relative path contains only safe ASCII filename components.
pub fn validate_safe_relative_path(relative_path: &str) -> Result<(), PoolCatalogError> {
    if relative_path.is_empty()
        || relative_path.starts_with('/')
        || relative_path.ends_with('/')
        || relative_path.contains('\\')
    {
        return Err(PoolCatalogError::InvalidPath(format!(
            "unsafe pool relative path '{relative_path}'"
        )));
    }
    let mut component_count = 0_usize;
    for component in relative_path.split('/') {
        component_count = component_count.saturating_add(1);
        if component_count > 16
            || component.is_empty()
            || component.len() > 255
            || matches!(component, "." | "..")
            || !component
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(PoolCatalogError::InvalidPath(format!(
                "unsafe pool path component '{component}' in '{relative_path}'"
            )));
        }
    }
    Ok(())
}

/// Triple-digest pin for one immutable settled segment object in [`PoolCatalogV1`].
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PoolSegmentPin {
    /// Segment artifact format kind (`ZSHRNG01`, `ZSTSUP01`, or `ZSBLKB01`).
    pub kind: SegmentKind,
    /// Inclusive first block height covered by this segment.
    pub start_height: BlockHeight,
    /// Inclusive final block identity covered by this segment.
    pub end_block: BlockId,
    /// Exact total byte length of the published `.zseg` object.
    pub byte_len: u64,
    /// Whole-object SHA-256 digest (including the 32-byte trailer), used as the object key.
    pub content_sha256: [u8; 32],
    /// Pre-trailer SHA-256 digest recorded in the segment's trailing 32 bytes.
    pub file_sha256: [u8; 32],
    /// SHA-256 digest over header, raw index tables, and trailer.
    pub index_sha256: [u8; 32],
    /// Compact artifact schema revision (`0` for `ZSBLKB01`).
    pub artifact_schema_version: u16,
    /// Compression codec (`None` for `ZSHRNG01`, `Some(...)` for `ZSTSUP01`/`ZSBLKB01`).
    pub codec: Option<SegmentCodec>,
    /// Blocks per compressed chunk (`Some(...)` for `ZSTSUP01`, `None` otherwise).
    pub chunk_blocks: Option<u16>,
}

impl PoolSegmentPin {
    /// Returns the immutable pool object path `v1/objects/<sha256[..2]>/<content_sha256>.zseg`.
    #[must_use]
    pub fn object_relative_path(&self) -> String {
        pool_object_relative_path(self.content_sha256)
    }

    /// Returns the canonical local relative path under `canonical-rocksdb/`,
    /// e.g. `segments/shielded/0000000001-0000004096.zshrng01`.
    pub fn local_relative_path(&self) -> Result<String, PoolCatalogError> {
        let filename = format_segment_filename(self.kind, self.start_height, self.end_block.height)
            .map_err(|err| PoolCatalogError::InvalidFormat(err.to_string()))?;
        Ok(format!(
            "{SEGMENTS_DIR_NAME}/{}/{filename}",
            self.kind.subdir_name()
        ))
    }

    /// Validates height ordering, byte length, and kind-specific codec fields.
    pub fn validate(&self) -> Result<(), PoolCatalogError> {
        if self.start_height > self.end_block.height {
            return Err(PoolCatalogError::Linkage(
                "segment start_height exceeds end_block.height".to_owned(),
            ));
        }
        if self.byte_len <= 160 {
            return Err(PoolCatalogError::InvalidFormat(format!(
                "segment byte_len {} is too small for header and trailer",
                self.byte_len
            )));
        }
        match self.kind {
            SegmentKind::Shielded => {
                if self.codec.is_some() || self.chunk_blocks.is_some() {
                    return Err(PoolCatalogError::InvalidFormat(
                        "shielded pool pin must omit codec and chunk_blocks".to_owned(),
                    ));
                }
            }
            SegmentKind::Supplement => {
                let valid_chunks = self
                    .chunk_blocks
                    .is_some_and(|chunks| (1..=255).contains(&chunks));
                if self.codec.is_none() || !valid_chunks {
                    return Err(PoolCatalogError::InvalidFormat(
                        "supplement pool pin requires codec and chunk_blocks in 1..=255".to_owned(),
                    ));
                }
            }
            SegmentKind::RawBlock => {
                if self.codec.is_none() || self.chunk_blocks.is_some() {
                    return Err(PoolCatalogError::InvalidFormat(
                        "raw block pool pin requires codec and omits chunk_blocks".to_owned(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Aligned core (`ZSHRNG01` + optional `ZSTSUP01`) entry in [`PoolCatalogV1`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolCoreSegmentEntry {
    /// Inclusive first block height covered by this entry.
    pub start_height: BlockHeight,
    /// Inclusive final block identity covered by this entry.
    pub end_block: BlockId,
    /// Mandatory settled shielded segment pin.
    pub shielded: PoolSegmentPin,
    /// Optional settled supplement segment pin covering the exact same span.
    pub supplement: Option<PoolSegmentPin>,
}

impl PoolCoreSegmentEntry {
    /// Validates span and kind invariants for this core entry.
    pub fn validate(&self) -> Result<(), PoolCatalogError> {
        validate_pin_member(
            &self.shielded,
            SegmentKind::Shielded,
            self.start_height,
            self.end_block,
        )?;
        if let Some(supplement) = &self.supplement {
            validate_pin_member(
                supplement,
                SegmentKind::Supplement,
                self.start_height,
                self.end_block,
            )?;
            if supplement.artifact_schema_version != self.shielded.artifact_schema_version {
                return Err(PoolCatalogError::Linkage(
                    "supplement artifact_schema_version disagrees with shielded pin".to_owned(),
                ));
            }
        }
        Ok(())
    }
}

/// Decoupled `ZSBLKB01` raw-block entry in [`PoolCatalogV1`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolRawBlockSegmentEntry {
    /// Inclusive first block height covered by this raw-block segment.
    pub start_height: BlockHeight,
    /// Inclusive final block identity covered by this raw-block segment.
    pub end_block: BlockId,
    /// Settled raw-block segment pin (`SegmentKind::RawBlock`).
    pub raw_block: PoolSegmentPin,
}

impl PoolRawBlockSegmentEntry {
    /// Validates span and kind invariants for this raw-block entry.
    pub fn validate(&self) -> Result<(), PoolCatalogError> {
        validate_pin_member(
            &self.raw_block,
            SegmentKind::RawBlock,
            self.start_height,
            self.end_block,
        )
    }
}

/// Public v1 settled-segment pool catalog (`zinder-pool-catalog.v1`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolCatalogV1 {
    /// Network shared by every segment in this catalog.
    pub network: Network,
    /// First retained block identity covered by this catalog.
    pub history_floor: BlockId,
    /// Final settled block identity covered by this catalog.
    pub settled_tip: BlockId,
    /// Strictly contiguous core (`ZSHRNG01` + optional `ZSTSUP01`) segment entries.
    pub entries: Vec<PoolCoreSegmentEntry>,
    /// Optional strictly contiguous decoupled `ZSBLKB01` raw-block segment entries.
    pub raw_block_entries: Vec<PoolRawBlockSegmentEntry>,
}

impl PoolCatalogV1 {
    /// Validates structure, contiguity, and decoupled raw-block boundary alignment.
    pub fn validate(&self) -> Result<(), PoolCatalogError> {
        if self.entries.is_empty() {
            return Err(PoolCatalogError::Linkage(
                "pool catalog must contain at least one core segment entry".to_owned(),
            ));
        }
        if self.entries.len() > MAX_POOL_CATALOG_ENTRIES
            || self.raw_block_entries.len() > MAX_POOL_CATALOG_ENTRIES
        {
            return Err(PoolCatalogError::InvalidFormat(
                "pool catalog exceeds maximum entry count".to_owned(),
            ));
        }
        validate_core_entries(&self.entries, self.history_floor, self.settled_tip)?;
        if !self.raw_block_entries.is_empty() {
            validate_raw_entries(
                &self.raw_block_entries,
                self.history_floor,
                self.settled_tip,
            )?;
        }
        Ok(())
    }

    /// Iterates over every segment pin (`shielded`, optional `supplement`, and `raw_block`).
    pub fn all_pins(&self) -> impl Iterator<Item = &PoolSegmentPin> {
        let core = self
            .entries
            .iter()
            .flat_map(|entry| std::iter::once(&entry.shielded).chain(entry.supplement.iter()));
        let raw = self.raw_block_entries.iter().map(|entry| &entry.raw_block);
        core.chain(raw)
    }

    /// Serializes this validated catalog to deterministic JSON bytes.
    pub fn to_json_vec(&self) -> Result<Vec<u8>, PoolCatalogError> {
        self.validate()?;
        let wire = PoolCatalogWire::from_domain(self);
        let encoded = serde_json::to_vec_pretty(&wire)
            .map_err(|err| PoolCatalogError::InvalidFormat(err.to_string()))?;
        if encoded.len() > MAX_POOL_CATALOG_BYTES {
            return Err(PoolCatalogError::InvalidFormat(format!(
                "encoded pool catalog exceeds {MAX_POOL_CATALOG_BYTES} bytes"
            )));
        }
        Ok(encoded)
    }

    /// Parses and validates a [`PoolCatalogV1`] from JSON bytes (`deny_unknown_fields`).
    pub fn from_json_slice(bytes: &[u8]) -> Result<Self, PoolCatalogError> {
        if bytes.len() > MAX_POOL_CATALOG_BYTES {
            return Err(PoolCatalogError::InvalidFormat(format!(
                "pool catalog length {} exceeds {MAX_POOL_CATALOG_BYTES} bytes",
                bytes.len()
            )));
        }
        let wire: PoolCatalogWire = serde_json::from_slice(bytes)
            .map_err(|err| PoolCatalogError::InvalidFormat(err.to_string()))?;
        let catalog = wire.into_domain()?;
        catalog.validate()?;
        Ok(catalog)
    }

    /// Computes the exact SHA-256 digest of serialized catalog JSON bytes.
    #[must_use]
    pub fn sha256_of_bytes(bytes: &[u8]) -> [u8; 32] {
        Sha256::digest(bytes).into()
    }
}

fn validate_pin_member(
    pin: &PoolSegmentPin,
    expected_kind: SegmentKind,
    start_height: BlockHeight,
    end_block: BlockId,
) -> Result<(), PoolCatalogError> {
    if pin.kind != expected_kind {
        return Err(PoolCatalogError::InvalidFormat(
            "pool segment pin kind disagrees with entry slot".to_owned(),
        ));
    }
    if pin.start_height != start_height || pin.end_block != end_block {
        return Err(PoolCatalogError::Linkage(
            "pool segment pin bounds disagree with entry bounds".to_owned(),
        ));
    }
    pin.validate()
}

fn validate_core_entries(
    entries: &[PoolCoreSegmentEntry],
    history_floor: BlockId,
    settled_tip: BlockId,
) -> Result<(), PoolCatalogError> {
    let mut expected_start = history_floor.height;
    for entry in entries {
        entry.validate()?;
        if entry.start_height != expected_start {
            return Err(PoolCatalogError::Linkage(format!(
                "core segment gap or overlap: expected start {}, found {}",
                expected_start.value(),
                entry.start_height.value()
            )));
        }
        expected_start = BlockHeight::new(
            entry
                .end_block
                .height
                .value()
                .checked_add(1)
                .ok_or_else(|| PoolCatalogError::Linkage("core segment height overflow".into()))?,
        );
    }
    let last_end = entries.last().map(|entry| entry.end_block);
    if last_end != Some(settled_tip) {
        return Err(PoolCatalogError::Linkage(
            "core segment trailing end_block disagrees with catalog settled_tip".to_owned(),
        ));
    }
    Ok(())
}

fn validate_raw_entries(
    entries: &[PoolRawBlockSegmentEntry],
    history_floor: BlockId,
    settled_tip: BlockId,
) -> Result<(), PoolCatalogError> {
    let mut expected_start = history_floor.height;
    for entry in entries {
        entry.validate()?;
        if entry.start_height != expected_start {
            return Err(PoolCatalogError::Linkage(format!(
                "raw-block segment gap or overlap: expected start {}, found {}",
                expected_start.value(),
                entry.start_height.value()
            )));
        }
        expected_start = BlockHeight::new(
            entry
                .end_block
                .height
                .value()
                .checked_add(1)
                .ok_or_else(|| PoolCatalogError::Linkage("raw-block height overflow".into()))?,
        );
    }
    let last_end = entries.last().map(|entry| entry.end_block);
    if last_end != Some(settled_tip) {
        return Err(PoolCatalogError::Linkage(
            "raw-block trailing end_block disagrees with catalog settled_tip".to_owned(),
        ));
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PoolCatalogWire {
    format: String,
    schema_version: u32,
    network: String,
    history_floor: BlockIdWire,
    settled_tip: BlockIdWire,
    entries: Vec<PoolCoreEntryWire>,
    raw_block_entries: Vec<PoolRawBlockEntryWire>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BlockIdWire {
    height: u32,
    hash: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PoolCoreEntryWire {
    start_height: u32,
    end_block: BlockIdWire,
    shielded: PoolSegmentPinWire,
    supplement: Option<PoolSegmentPinWire>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PoolRawBlockEntryWire {
    start_height: u32,
    end_block: BlockIdWire,
    raw_block: PoolSegmentPinWire,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PoolSegmentPinWire {
    kind: String,
    start_height: u32,
    end_block: BlockIdWire,
    byte_len: u64,
    content_sha256: String,
    file_sha256: String,
    index_sha256: String,
    artifact_schema_version: u16,
    codec: Option<String>,
    chunk_blocks: Option<u16>,
}

impl PoolCatalogWire {
    fn from_domain(catalog: &PoolCatalogV1) -> Self {
        Self {
            format: POOL_CATALOG_FORMAT.to_owned(),
            schema_version: POOL_CATALOG_SCHEMA_VERSION,
            network: encode_zinder_native_chain_name(catalog.network).to_owned(),
            history_floor: BlockIdWire::from_domain(catalog.history_floor),
            settled_tip: BlockIdWire::from_domain(catalog.settled_tip),
            entries: catalog
                .entries
                .iter()
                .map(PoolCoreEntryWire::from_domain)
                .collect(),
            raw_block_entries: catalog
                .raw_block_entries
                .iter()
                .map(PoolRawBlockEntryWire::from_domain)
                .collect(),
        }
    }

    fn into_domain(self) -> Result<PoolCatalogV1, PoolCatalogError> {
        if self.format != POOL_CATALOG_FORMAT {
            return Err(PoolCatalogError::InvalidFormat(format!(
                "unsupported pool catalog format '{}'",
                self.format
            )));
        }
        if self.schema_version != POOL_CATALOG_SCHEMA_VERSION {
            return Err(PoolCatalogError::InvalidFormat(format!(
                "unsupported pool catalog schema_version {}",
                self.schema_version
            )));
        }
        let network = decode_zinder_native_chain_name(&self.network)
            .map_err(|err| PoolCatalogError::InvalidFormat(err.to_string()))?;
        let history_floor = self.history_floor.into_domain()?;
        let settled_tip = self.settled_tip.into_domain()?;
        let entries = self
            .entries
            .into_iter()
            .map(PoolCoreEntryWire::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        let raw_block_entries = self
            .raw_block_entries
            .into_iter()
            .map(PoolRawBlockEntryWire::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(PoolCatalogV1 {
            network,
            history_floor,
            settled_tip,
            entries,
            raw_block_entries,
        })
    }
}

impl BlockIdWire {
    fn from_domain(block: BlockId) -> Self {
        Self {
            height: block.height.value(),
            hash: hex::encode(encode_internal_block_hash(block.hash)),
        }
    }

    fn into_domain(self) -> Result<BlockId, PoolCatalogError> {
        let raw_bytes = decode_lower_hex_32(&self.hash, "block hash")?;
        let hash = decode_internal_block_hash(&raw_bytes)
            .map_err(|err| PoolCatalogError::InvalidFormat(err.to_string()))?;
        Ok(BlockId::new(BlockHeight::new(self.height), hash))
    }
}

impl PoolCoreEntryWire {
    fn from_domain(entry: &PoolCoreSegmentEntry) -> Self {
        Self {
            start_height: entry.start_height.value(),
            end_block: BlockIdWire::from_domain(entry.end_block),
            shielded: PoolSegmentPinWire::from_domain(&entry.shielded),
            supplement: entry
                .supplement
                .as_ref()
                .map(PoolSegmentPinWire::from_domain),
        }
    }

    fn into_domain(self) -> Result<PoolCoreSegmentEntry, PoolCatalogError> {
        Ok(PoolCoreSegmentEntry {
            start_height: BlockHeight::new(self.start_height),
            end_block: self.end_block.into_domain()?,
            shielded: self.shielded.into_domain()?,
            supplement: self
                .supplement
                .map(PoolSegmentPinWire::into_domain)
                .transpose()?,
        })
    }
}

impl PoolRawBlockEntryWire {
    fn from_domain(entry: &PoolRawBlockSegmentEntry) -> Self {
        Self {
            start_height: entry.start_height.value(),
            end_block: BlockIdWire::from_domain(entry.end_block),
            raw_block: PoolSegmentPinWire::from_domain(&entry.raw_block),
        }
    }

    fn into_domain(self) -> Result<PoolRawBlockSegmentEntry, PoolCatalogError> {
        Ok(PoolRawBlockSegmentEntry {
            start_height: BlockHeight::new(self.start_height),
            end_block: self.end_block.into_domain()?,
            raw_block: self.raw_block.into_domain()?,
        })
    }
}

impl PoolSegmentPinWire {
    fn from_domain(pin: &PoolSegmentPin) -> Self {
        Self {
            kind: encode_segment_kind(pin.kind).to_owned(),
            start_height: pin.start_height.value(),
            end_block: BlockIdWire::from_domain(pin.end_block),
            byte_len: pin.byte_len,
            content_sha256: hex::encode(pin.content_sha256),
            file_sha256: hex::encode(pin.file_sha256),
            index_sha256: hex::encode(pin.index_sha256),
            artifact_schema_version: pin.artifact_schema_version,
            codec: pin.codec.map(|codec| encode_codec(codec).to_owned()),
            chunk_blocks: pin.chunk_blocks,
        }
    }

    fn into_domain(self) -> Result<PoolSegmentPin, PoolCatalogError> {
        Ok(PoolSegmentPin {
            kind: decode_segment_kind(&self.kind)?,
            start_height: BlockHeight::new(self.start_height),
            end_block: self.end_block.into_domain()?,
            byte_len: self.byte_len,
            content_sha256: decode_lower_hex_32(&self.content_sha256, "content_sha256")?,
            file_sha256: decode_lower_hex_32(&self.file_sha256, "file_sha256")?,
            index_sha256: decode_lower_hex_32(&self.index_sha256, "index_sha256")?,
            artifact_schema_version: self.artifact_schema_version,
            codec: self.codec.as_deref().map(decode_codec).transpose()?,
            chunk_blocks: self.chunk_blocks,
        })
    }
}

const fn encode_segment_kind(kind: SegmentKind) -> &'static str {
    match kind {
        SegmentKind::Shielded => "shielded",
        SegmentKind::Supplement => "supplement",
        SegmentKind::RawBlock => "raw_block",
    }
}

fn decode_segment_kind(label: &str) -> Result<SegmentKind, PoolCatalogError> {
    match label {
        "shielded" => Ok(SegmentKind::Shielded),
        "supplement" => Ok(SegmentKind::Supplement),
        "raw_block" => Ok(SegmentKind::RawBlock),
        _ => Err(PoolCatalogError::InvalidFormat(format!(
            "unsupported pool segment kind '{label}'"
        ))),
    }
}

const fn encode_codec(codec: SegmentCodec) -> &'static str {
    match codec {
        SegmentCodec::None => "none",
        SegmentCodec::Zstd => "zstd",
    }
}

fn decode_codec(label: &str) -> Result<SegmentCodec, PoolCatalogError> {
    match label {
        "none" => Ok(SegmentCodec::None),
        "zstd" => Ok(SegmentCodec::Zstd),
        _ => Err(PoolCatalogError::InvalidFormat(format!(
            "unsupported pool segment codec '{label}'"
        ))),
    }
}

pub(crate) fn decode_lower_hex_32(
    encoded: &str,
    label: &str,
) -> Result<[u8; 32], PoolCatalogError> {
    if encoded.len() != 64
        || !encoded
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(PoolCatalogError::InvalidFormat(format!(
            "{label} must be 64 lowercase hexadecimal characters"
        )));
    }
    let mut out = [0_u8; 32];
    hex::decode_to_slice(encoded, &mut out)
        .map_err(|err| PoolCatalogError::InvalidFormat(format!("{label}: {err}")))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use zinder_core::BlockHash;

    use super::*;

    fn sample_pin(kind: SegmentKind, start: u32, end: u32, seed: u8) -> PoolSegmentPin {
        let (codec, chunk_blocks, schema_version) = match kind {
            SegmentKind::Shielded => (None, None, 1),
            SegmentKind::Supplement => (Some(SegmentCodec::Zstd), Some(16), 1),
            SegmentKind::RawBlock => (Some(SegmentCodec::Zstd), None, 0),
        };
        PoolSegmentPin {
            kind,
            start_height: BlockHeight::new(start),
            end_block: BlockId::new(BlockHeight::new(end), BlockHash::from_bytes([seed; 32])),
            byte_len: 4096,
            content_sha256: [seed; 32],
            file_sha256: [seed.wrapping_add(1); 32],
            index_sha256: [seed.wrapping_add(2); 32],
            artifact_schema_version: schema_version,
            codec,
            chunk_blocks,
        }
    }

    #[test]
    fn pool_catalog_round_trip_with_decoupled_raw_blocks() -> Result<(), Box<dyn std::error::Error>>
    {
        let floor = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
        let tip = BlockId::new(BlockHeight::new(4096), BlockHash::from_bytes([2; 32]));
        let catalog = PoolCatalogV1 {
            network: Network::ZcashMainnet,
            history_floor: floor,
            settled_tip: tip,
            entries: vec![PoolCoreSegmentEntry {
                start_height: BlockHeight::new(1),
                end_block: tip,
                shielded: sample_pin(SegmentKind::Shielded, 1, 4096, 2),
                supplement: Some(sample_pin(SegmentKind::Supplement, 1, 4096, 2)),
            }],
            raw_block_entries: vec![
                PoolRawBlockSegmentEntry {
                    start_height: BlockHeight::new(1),
                    end_block: BlockId::new(BlockHeight::new(2048), BlockHash::from_bytes([9; 32])),
                    raw_block: sample_pin(SegmentKind::RawBlock, 1, 2048, 9),
                },
                PoolRawBlockSegmentEntry {
                    start_height: BlockHeight::new(2049),
                    end_block: tip,
                    raw_block: sample_pin(SegmentKind::RawBlock, 2049, 4096, 2),
                },
            ],
        };
        let encoded = catalog.to_json_vec()?;
        let decoded = PoolCatalogV1::from_json_slice(&encoded)?;
        assert_eq!(decoded, catalog);
        assert_eq!(decoded.all_pins().count(), 4);
        assert_eq!(
            pool_object_relative_path([0xab; 32]),
            format!("v1/objects/ab/{}.zseg", hex::encode([0xab; 32]))
        );
        Ok(())
    }

    #[test]
    fn pool_catalog_rejects_raw_block_tip_mismatch() {
        let floor = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
        let tip = BlockId::new(BlockHeight::new(4096), BlockHash::from_bytes([2; 32]));
        let short_tip = BlockId::new(BlockHeight::new(4095), BlockHash::from_bytes([3; 32]));
        let catalog = PoolCatalogV1 {
            network: Network::ZcashMainnet,
            history_floor: floor,
            settled_tip: tip,
            entries: vec![PoolCoreSegmentEntry {
                start_height: BlockHeight::new(1),
                end_block: tip,
                shielded: sample_pin(SegmentKind::Shielded, 1, 4096, 2),
                supplement: None,
            }],
            raw_block_entries: vec![PoolRawBlockSegmentEntry {
                start_height: BlockHeight::new(1),
                end_block: short_tip,
                raw_block: sample_pin(SegmentKind::RawBlock, 1, 4095, 3),
            }],
        };
        assert!(matches!(
            catalog.validate(),
            Err(PoolCatalogError::Linkage(_))
        ));
    }

    #[test]
    fn pool_path_helpers_reject_traversal() {
        assert!(validate_track_id("../evil").is_err());
        assert!(validate_track_id("Mainnet").is_err());
        assert!(validate_track_id("mainnet-wallet-v1").is_ok());
        assert!(pool_checkpoint_file_relative_path([0x11; 32], "../CURRENT").is_err());
        assert!(
            pool_checkpoint_file_relative_path([0x11; 32], "canonical-rocksdb/CURRENT").is_ok()
        );
    }
}
