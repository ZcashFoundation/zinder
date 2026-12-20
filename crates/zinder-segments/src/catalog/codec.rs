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

use super::{
    CatalogSequenceCheckpoint, MAX_CATALOG_ENTRIES, RawBlockSegmentCatalogEntry,
    SEGMENT_CATALOG_BINARY_FORMAT_VERSION, SEGMENT_CATALOG_JSON_FORMAT, SegmentByteSpan,
    SegmentCatalog, SegmentCatalogEntry, SegmentCatalogError, SegmentCodec, SegmentFileDescriptor,
    SegmentKind, SegmentOffsets,
};

const CATALOG_BINARY_MAGIC: &[u8; 8] = b"ZNDRCAT1";
const MAX_JSON_CATALOG_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn encode_catalog_binary(
    catalog: &SegmentCatalog,
) -> Result<Vec<u8>, SegmentCatalogError> {
    let entry_count = u32::try_from(catalog.entries.len()).map_err(|_| {
        SegmentCatalogError::InvalidFormat("catalog entry count exceeds u32".to_owned())
    })?;
    let raw_entry_count = u32::try_from(catalog.raw_block_entries.len()).map_err(|_| {
        SegmentCatalogError::InvalidFormat("catalog raw block entry count exceeds u32".to_owned())
    })?;
    let mut out = Vec::with_capacity(
        64 + catalog.entries.len() * 512 + catalog.raw_block_entries.len() * 256,
    );
    out.extend_from_slice(CATALOG_BINARY_MAGIC);
    out.extend_from_slice(&SEGMENT_CATALOG_BINARY_FORMAT_VERSION.to_be_bytes());
    out.extend_from_slice(&catalog.schema_version.to_be_bytes());
    out.extend_from_slice(&catalog.network.id().to_be_bytes());
    encode_optional_block_id(&mut out, catalog.sealed_tip);
    out.extend_from_slice(&entry_count.to_be_bytes());
    for entry in &catalog.entries {
        encode_entry(&mut out, entry);
    }
    out.extend_from_slice(&raw_entry_count.to_be_bytes());
    for raw_entry in &catalog.raw_block_entries {
        encode_raw_block_entry(&mut out, raw_entry);
    }
    Ok(out)
}

pub(super) fn decode_catalog_binary(bytes: &[u8]) -> Result<SegmentCatalog, SegmentCatalogError> {
    let mut cursor = BinaryReader::new(bytes);
    let magic = cursor.read_exact::<8>("catalog.magic")?;
    if &magic != CATALOG_BINARY_MAGIC {
        return Err(SegmentCatalogError::InvalidFormat(
            "segment catalog magic mismatch".to_owned(),
        ));
    }
    let format_ver = cursor.read_u16("catalog.format_version")?;
    if format_ver != SEGMENT_CATALOG_BINARY_FORMAT_VERSION {
        return Err(SegmentCatalogError::UnsupportedBinaryVersion {
            found: format_ver,
            expected: SEGMENT_CATALOG_BINARY_FORMAT_VERSION,
        });
    }
    let schema_version = cursor.read_u32("catalog.schema_version")?;
    let network_id = cursor.read_u32("catalog.network_id")?;
    let network = Network::from_id(network_id).ok_or_else(|| {
        SegmentCatalogError::InvalidFormat(format!("unknown catalog network id {network_id}"))
    })?;
    let sealed_tip = decode_optional_block_id(&mut cursor, "catalog.sealed_tip")?;
    let entry_count = read_bounded_entry_count(&mut cursor, "catalog.entry_count")?;
    let mut entries = Vec::with_capacity(entry_count.min(1024));
    for _ in 0..entry_count {
        entries.push(decode_entry(&mut cursor)?);
    }
    let raw_entry_count = read_bounded_entry_count(&mut cursor, "catalog.raw_block_entry_count")?;
    let mut raw_block_entries = Vec::with_capacity(raw_entry_count.min(1024));
    for _ in 0..raw_entry_count {
        raw_block_entries.push(decode_raw_block_entry(&mut cursor)?);
    }
    cursor.finish()?;
    Ok(SegmentCatalog {
        schema_version,
        network,
        sealed_tip,
        entries,
        raw_block_entries,
    })
}

fn read_bounded_entry_count(
    cursor: &mut BinaryReader<'_>,
    label: &str,
) -> Result<usize, SegmentCatalogError> {
    let count_u32 = cursor.read_u32(label)?;
    let count = usize::try_from(count_u32).map_err(|_| {
        SegmentCatalogError::InvalidFormat("entry count overflows usize".to_owned())
    })?;
    if count > MAX_CATALOG_ENTRIES {
        return Err(SegmentCatalogError::InvalidFormat(
            "catalog entry count exceeds hard maximum".to_owned(),
        ));
    }
    Ok(count)
}

fn encode_entry(out: &mut Vec<u8>, entry: &SegmentCatalogEntry) {
    out.extend_from_slice(&entry.start_height.value().to_be_bytes());
    encode_block_id(out, entry.end_block);
    encode_descriptor(out, &entry.shielded);
    encode_optional_descriptor(out, entry.supplement.as_ref());
    encode_checkpoint(out, entry.end_sequence_checkpoint);
}

fn decode_entry(cursor: &mut BinaryReader<'_>) -> Result<SegmentCatalogEntry, SegmentCatalogError> {
    let start_height = BlockHeight::new(cursor.read_u32("entry.start_height")?);
    let end_block = decode_block_id(cursor, "entry.end_block")?;
    let shielded = decode_descriptor(cursor)?;
    let supplement = decode_optional_descriptor(cursor, "entry.supplement")?;
    let end_sequence_checkpoint = decode_checkpoint(cursor)?;
    Ok(SegmentCatalogEntry {
        start_height,
        end_block,
        shielded,
        supplement,
        end_sequence_checkpoint,
    })
}

fn encode_raw_block_entry(out: &mut Vec<u8>, entry: &RawBlockSegmentCatalogEntry) {
    out.extend_from_slice(&entry.start_height.value().to_be_bytes());
    encode_block_id(out, entry.end_block);
    encode_descriptor(out, &entry.raw_block);
}

fn decode_raw_block_entry(
    cursor: &mut BinaryReader<'_>,
) -> Result<RawBlockSegmentCatalogEntry, SegmentCatalogError> {
    let start_height = BlockHeight::new(cursor.read_u32("raw_entry.start_height")?);
    let end_block = decode_block_id(cursor, "raw_entry.end_block")?;
    let raw_block = decode_descriptor(cursor)?;
    Ok(RawBlockSegmentCatalogEntry {
        start_height,
        end_block,
        raw_block,
    })
}

fn encode_optional_descriptor(out: &mut Vec<u8>, maybe_desc: Option<&SegmentFileDescriptor>) {
    if let Some(desc) = maybe_desc {
        out.push(1);
        encode_descriptor(out, desc);
    } else {
        out.push(0);
    }
}

fn decode_optional_descriptor(
    cursor: &mut BinaryReader<'_>,
    label: &str,
) -> Result<Option<SegmentFileDescriptor>, SegmentCatalogError> {
    if cursor.read_bool(label)? {
        Ok(Some(decode_descriptor(cursor)?))
    } else {
        Ok(None)
    }
}

fn encode_descriptor(out: &mut Vec<u8>, desc: &SegmentFileDescriptor) {
    out.push(desc.kind.wire_tag());
    out.extend_from_slice(&desc.network.id().to_be_bytes());
    out.extend_from_slice(&desc.artifact_schema_version.to_be_bytes());
    match desc.codec {
        Some(codec) => {
            out.push(1);
            out.extend_from_slice(&codec.id().to_be_bytes());
        }
        None => out.push(0),
    }
    match desc.chunk_blocks {
        Some(chunk_blocks) => {
            out.push(1);
            out.extend_from_slice(&chunk_blocks.to_be_bytes());
        }
        None => out.push(0),
    }
    out.extend_from_slice(&desc.start_height.value().to_be_bytes());
    encode_block_id(out, desc.end_block);
    match desc.first_prev_hash {
        Some(hash) => {
            out.push(1);
            out.extend_from_slice(&encode_internal_block_hash(hash));
        }
        None => out.push(0),
    }
    out.extend_from_slice(&desc.byte_len.to_be_bytes());
    out.extend_from_slice(&desc.content_sha256);
    out.extend_from_slice(&desc.index_sha256);
    encode_offsets(out, desc.offsets);
}

fn decode_descriptor(
    cursor: &mut BinaryReader<'_>,
) -> Result<SegmentFileDescriptor, SegmentCatalogError> {
    let kind = SegmentKind::from_wire_tag(cursor.read_u8("descriptor.kind")?)?;
    let network_id = cursor.read_u32("descriptor.network_id")?;
    let network = Network::from_id(network_id).ok_or_else(|| {
        SegmentCatalogError::InvalidFormat(format!("unknown descriptor network id {network_id}"))
    })?;
    let artifact_schema_version = cursor.read_u16("descriptor.artifact_schema_version")?;
    let codec = if cursor.read_bool("descriptor.has_codec")? {
        Some(SegmentCodec::from_id(
            cursor.read_u16("descriptor.codec_id")?,
        )?)
    } else {
        None
    };
    let chunk_blocks = if cursor.read_bool("descriptor.has_chunk_blocks")? {
        Some(cursor.read_u16("descriptor.chunk_blocks")?)
    } else {
        None
    };
    let start_height = BlockHeight::new(cursor.read_u32("descriptor.start_height")?);
    let end_block = decode_block_id(cursor, "descriptor.end_block")?;
    let first_prev_hash = if cursor.read_bool("descriptor.has_first_prev_hash")? {
        let bytes = cursor.read_exact::<32>("descriptor.first_prev_hash")?;
        Some(decode_internal_block_hash(&bytes).map_err(|err| {
            SegmentCatalogError::InvalidFormat(format!("invalid first_prev_hash: {err}"))
        })?)
    } else {
        None
    };
    let byte_len = cursor.read_u64("descriptor.byte_len")?;
    let content_sha256 = cursor.read_exact::<32>("descriptor.content_sha256")?;
    let index_sha256 = cursor.read_exact::<32>("descriptor.index_sha256")?;
    let offsets = decode_offsets(cursor)?;
    Ok(SegmentFileDescriptor {
        kind,
        network,
        artifact_schema_version,
        codec,
        chunk_blocks,
        start_height,
        end_block,
        first_prev_hash,
        byte_len,
        content_sha256,
        index_sha256,
        offsets,
    })
}

fn encode_offsets(out: &mut Vec<u8>, offsets: SegmentOffsets) {
    encode_span(out, offsets.header_range);
    encode_span(out, offsets.payload_range);
    match offsets.secondary_table_range {
        Some(span) => {
            out.push(1);
            encode_span(out, span);
        }
        None => out.push(0),
    }
    encode_span(out, offsets.index_range);
    encode_span(out, offsets.trailer_range);
    out.extend_from_slice(&offsets.total_bytes.to_be_bytes());
}

fn decode_offsets(cursor: &mut BinaryReader<'_>) -> Result<SegmentOffsets, SegmentCatalogError> {
    let header_range = decode_span(cursor, "offsets.header")?;
    let payload_range = decode_span(cursor, "offsets.payload")?;
    let secondary_table_range = if cursor.read_bool("offsets.has_secondary_table")? {
        Some(decode_span(cursor, "offsets.secondary_table")?)
    } else {
        None
    };
    let index_range = decode_span(cursor, "offsets.index")?;
    let trailer_range = decode_span(cursor, "offsets.trailer")?;
    let total_bytes = cursor.read_u64("offsets.total_bytes")?;
    Ok(SegmentOffsets {
        header_range,
        payload_range,
        secondary_table_range,
        index_range,
        trailer_range,
        total_bytes,
    })
}

fn encode_span(out: &mut Vec<u8>, span: SegmentByteSpan) {
    out.extend_from_slice(&span.offset.to_be_bytes());
    out.extend_from_slice(&span.len.to_be_bytes());
}

fn decode_span(
    cursor: &mut BinaryReader<'_>,
    label: &str,
) -> Result<SegmentByteSpan, SegmentCatalogError> {
    let offset = cursor.read_u64(label)?;
    let len = cursor.read_u64(label)?;
    Ok(SegmentByteSpan::new(offset, len))
}

fn encode_checkpoint(out: &mut Vec<u8>, checkpoint: CatalogSequenceCheckpoint) {
    encode_block_id(out, checkpoint.through);
    out.extend_from_slice(&checkpoint.retained_block_count.to_be_bytes());
    out.extend_from_slice(&checkpoint.sequence_digest.version().value().to_be_bytes());
    out.extend_from_slice(&checkpoint.sequence_digest.block_count().to_be_bytes());
    out.extend_from_slice(&checkpoint.sequence_digest.as_bytes());
    out.extend_from_slice(&checkpoint.logical_replay_bytes.to_be_bytes());
}

fn decode_checkpoint(
    cursor: &mut BinaryReader<'_>,
) -> Result<CatalogSequenceCheckpoint, SegmentCatalogError> {
    let through = decode_block_id(cursor, "checkpoint.through")?;
    let retained_block_count = cursor.read_u64("checkpoint.retained_block_count")?;
    let version_u16 = cursor.read_u16("checkpoint.sequence_digest.version")?;
    let version =
        CanonicalBlockFactsSequenceDigestVersion::try_from(version_u16).map_err(|err| {
            SegmentCatalogError::InvalidFormat(format!(
                "unsupported catalog checkpoint sequence digest version {version_u16}: {err}"
            ))
        })?;
    let digest_count = cursor.read_u64("checkpoint.sequence_digest.block_count")?;
    let digest_bytes = cursor.read_exact::<32>("checkpoint.sequence_digest.bytes")?;
    let logical_replay_bytes = cursor.read_u64("checkpoint.logical_replay_bytes")?;
    Ok(CatalogSequenceCheckpoint {
        through,
        retained_block_count,
        sequence_digest: CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            version,
            digest_count,
            digest_bytes,
        ),
        logical_replay_bytes,
    })
}

fn encode_optional_block_id(out: &mut Vec<u8>, block: Option<BlockId>) {
    match block {
        Some(id) => {
            out.push(1);
            encode_block_id(out, id);
        }
        None => out.push(0),
    }
}

fn decode_optional_block_id(
    cursor: &mut BinaryReader<'_>,
    label: &str,
) -> Result<Option<BlockId>, SegmentCatalogError> {
    if cursor.read_bool(label)? {
        Ok(Some(decode_block_id(cursor, label)?))
    } else {
        Ok(None)
    }
}

fn encode_block_id(out: &mut Vec<u8>, block: BlockId) {
    out.extend_from_slice(&block.height.value().to_be_bytes());
    out.extend_from_slice(&encode_internal_block_hash(block.hash));
}

fn decode_block_id(
    cursor: &mut BinaryReader<'_>,
    label: &str,
) -> Result<BlockId, SegmentCatalogError> {
    let height = BlockHeight::new(cursor.read_u32(label)?);
    let bytes = cursor.read_exact::<32>(label)?;
    let hash = decode_internal_block_hash(&bytes).map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!("invalid block id hash at {label}: {err}"))
    })?;
    Ok(BlockId::new(height, hash))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CatalogJson {
    format: String,
    schema_version: u32,
    network: String,
    sealed_tip: Option<BlockIdJson>,
    entries: Vec<CatalogEntryJson>,
    raw_block_entries: Vec<RawBlockCatalogEntryJson>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BlockIdJson {
    height: u32,
    hash_hex: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ByteSpanJson {
    offset: u64,
    len: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OffsetsJson {
    header_range: ByteSpanJson,
    payload_range: ByteSpanJson,
    secondary_table_range: Option<ByteSpanJson>,
    index_range: ByteSpanJson,
    trailer_range: ByteSpanJson,
    total_bytes: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DescriptorJson {
    kind: String,
    network: String,
    artifact_schema_version: u16,
    codec: Option<String>,
    chunk_blocks: Option<u16>,
    start_height: u32,
    end_block: BlockIdJson,
    first_prev_hash_hex: Option<String>,
    byte_len: u64,
    content_sha256: String,
    index_sha256: String,
    offsets: OffsetsJson,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CheckpointJson {
    through: BlockIdJson,
    retained_block_count: u64,
    sequence_digest_version: u16,
    sequence_digest_block_count: u64,
    sequence_digest_hex: String,
    logical_replay_bytes: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CatalogEntryJson {
    start_height: u32,
    end_block: BlockIdJson,
    shielded: DescriptorJson,
    supplement: Option<DescriptorJson>,
    end_sequence_checkpoint: CheckpointJson,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawBlockCatalogEntryJson {
    start_height: u32,
    end_block: BlockIdJson,
    raw_block: DescriptorJson,
}

pub(super) fn encode_catalog_json(
    catalog: &SegmentCatalog,
) -> Result<Vec<u8>, SegmentCatalogError> {
    encode_catalog_json_with_limit(catalog, MAX_JSON_CATALOG_BYTES)
}

fn encode_catalog_json_with_limit(
    catalog: &SegmentCatalog,
    max_bytes: usize,
) -> Result<Vec<u8>, SegmentCatalogError> {
    let entries = catalog
        .entries
        .iter()
        .map(entry_to_json)
        .collect::<Vec<_>>();
    let raw_block_entries = catalog
        .raw_block_entries
        .iter()
        .map(raw_block_entry_to_json)
        .collect::<Vec<_>>();
    let dto = CatalogJson {
        format: SEGMENT_CATALOG_JSON_FORMAT.to_owned(),
        schema_version: catalog.schema_version,
        network: encode_zinder_native_chain_name(catalog.network).to_owned(),
        sealed_tip: catalog.sealed_tip.map(block_id_to_json),
        entries,
        raw_block_entries,
    };
    let encoded = serde_json::to_vec_pretty(&dto).map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!("failed to serialize catalog JSON: {err}"))
    })?;
    if encoded.len() > max_bytes {
        return Err(SegmentCatalogError::InvalidFormat(format!(
            "catalog JSON size {} exceeds limit {max_bytes}",
            encoded.len(),
        )));
    }
    Ok(encoded)
}

pub(super) fn decode_catalog_json(bytes: &[u8]) -> Result<SegmentCatalog, SegmentCatalogError> {
    if bytes.len() > MAX_JSON_CATALOG_BYTES {
        return Err(SegmentCatalogError::InvalidFormat(format!(
            "catalog JSON size {} exceeds limit {}",
            bytes.len(),
            MAX_JSON_CATALOG_BYTES
        )));
    }
    let dto: CatalogJson = serde_json::from_slice(bytes).map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!("invalid catalog JSON: {err}"))
    })?;
    if dto.format != SEGMENT_CATALOG_JSON_FORMAT {
        return Err(SegmentCatalogError::InvalidFormat(format!(
            "unsupported segment catalog JSON format {:?}",
            dto.format
        )));
    }
    let network = decode_zinder_native_chain_name(&dto.network).map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!("invalid catalog JSON network: {err}"))
    })?;
    let sealed_tip = dto
        .sealed_tip
        .as_ref()
        .map(block_id_from_json)
        .transpose()?;
    let mut entries = Vec::with_capacity(dto.entries.len());
    for entry_dto in &dto.entries {
        entries.push(entry_from_json(entry_dto)?);
    }
    let mut raw_block_entries = Vec::with_capacity(dto.raw_block_entries.len());
    for raw_dto in &dto.raw_block_entries {
        raw_block_entries.push(raw_block_entry_from_json(raw_dto)?);
    }
    Ok(SegmentCatalog {
        schema_version: dto.schema_version,
        network,
        sealed_tip,
        entries,
        raw_block_entries,
    })
}

fn entry_to_json(entry: &SegmentCatalogEntry) -> CatalogEntryJson {
    CatalogEntryJson {
        start_height: entry.start_height.value(),
        end_block: block_id_to_json(entry.end_block),
        shielded: descriptor_to_json(&entry.shielded),
        supplement: entry.supplement.as_ref().map(descriptor_to_json),
        end_sequence_checkpoint: checkpoint_to_json(entry.end_sequence_checkpoint),
    }
}

fn entry_from_json(dto: &CatalogEntryJson) -> Result<SegmentCatalogEntry, SegmentCatalogError> {
    Ok(SegmentCatalogEntry {
        start_height: BlockHeight::new(dto.start_height),
        end_block: block_id_from_json(&dto.end_block)?,
        shielded: descriptor_from_json(&dto.shielded)?,
        supplement: dto
            .supplement
            .as_ref()
            .map(descriptor_from_json)
            .transpose()?,
        end_sequence_checkpoint: checkpoint_from_json(&dto.end_sequence_checkpoint)?,
    })
}

fn raw_block_entry_to_json(entry: &RawBlockSegmentCatalogEntry) -> RawBlockCatalogEntryJson {
    RawBlockCatalogEntryJson {
        start_height: entry.start_height.value(),
        end_block: block_id_to_json(entry.end_block),
        raw_block: descriptor_to_json(&entry.raw_block),
    }
}

fn raw_block_entry_from_json(
    dto: &RawBlockCatalogEntryJson,
) -> Result<RawBlockSegmentCatalogEntry, SegmentCatalogError> {
    Ok(RawBlockSegmentCatalogEntry {
        start_height: BlockHeight::new(dto.start_height),
        end_block: block_id_from_json(&dto.end_block)?,
        raw_block: descriptor_from_json(&dto.raw_block)?,
    })
}

fn descriptor_to_json(desc: &SegmentFileDescriptor) -> DescriptorJson {
    DescriptorJson {
        kind: desc.kind.subdir_name().to_owned(),
        network: encode_zinder_native_chain_name(desc.network).to_owned(),
        artifact_schema_version: desc.artifact_schema_version,
        codec: desc.codec.map(|codec| codec_name(codec).to_owned()),
        chunk_blocks: desc.chunk_blocks,
        start_height: desc.start_height.value(),
        end_block: block_id_to_json(desc.end_block),
        first_prev_hash_hex: desc.first_prev_hash.map(encode_rpc_block_hash_hex),
        byte_len: desc.byte_len,
        content_sha256: hex::encode(desc.content_sha256),
        index_sha256: hex::encode(desc.index_sha256),
        offsets: offsets_to_json(desc.offsets),
    }
}

fn descriptor_from_json(
    dto: &DescriptorJson,
) -> Result<SegmentFileDescriptor, SegmentCatalogError> {
    let kind = match dto.kind.as_str() {
        super::SHIELDED_SEGMENT_DIR => SegmentKind::Shielded,
        super::SUPPLEMENT_SEGMENT_DIR => SegmentKind::Supplement,
        super::RAW_BLOCK_SEGMENT_DIR => SegmentKind::RawBlock,
        other => {
            return Err(SegmentCatalogError::InvalidFormat(format!(
                "unknown catalog descriptor kind {other:?}"
            )));
        }
    };
    let network = decode_zinder_native_chain_name(&dto.network).map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!("invalid descriptor network: {err}"))
    })?;
    let codec = dto.codec.as_deref().map(parse_codec_name).transpose()?;
    let first_prev_hash = dto
        .first_prev_hash_hex
        .as_deref()
        .map(parse_rpc_hash_hex)
        .transpose()?;
    Ok(SegmentFileDescriptor {
        kind,
        network,
        artifact_schema_version: dto.artifact_schema_version,
        codec,
        chunk_blocks: dto.chunk_blocks,
        start_height: BlockHeight::new(dto.start_height),
        end_block: block_id_from_json(&dto.end_block)?,
        first_prev_hash,
        byte_len: dto.byte_len,
        content_sha256: decode_lower_hex32(&dto.content_sha256, "content_sha256")?,
        index_sha256: decode_lower_hex32(&dto.index_sha256, "index_sha256")?,
        offsets: offsets_from_json(&dto.offsets),
    })
}

fn offsets_to_json(offsets: SegmentOffsets) -> OffsetsJson {
    OffsetsJson {
        header_range: ByteSpanJson {
            offset: offsets.header_range.offset,
            len: offsets.header_range.len,
        },
        payload_range: ByteSpanJson {
            offset: offsets.payload_range.offset,
            len: offsets.payload_range.len,
        },
        secondary_table_range: offsets.secondary_table_range.map(|span| ByteSpanJson {
            offset: span.offset,
            len: span.len,
        }),
        index_range: ByteSpanJson {
            offset: offsets.index_range.offset,
            len: offsets.index_range.len,
        },
        trailer_range: ByteSpanJson {
            offset: offsets.trailer_range.offset,
            len: offsets.trailer_range.len,
        },
        total_bytes: offsets.total_bytes,
    }
}

fn offsets_from_json(dto: &OffsetsJson) -> SegmentOffsets {
    SegmentOffsets {
        header_range: SegmentByteSpan::new(dto.header_range.offset, dto.header_range.len),
        payload_range: SegmentByteSpan::new(dto.payload_range.offset, dto.payload_range.len),
        secondary_table_range: dto
            .secondary_table_range
            .as_ref()
            .map(|span| SegmentByteSpan::new(span.offset, span.len)),
        index_range: SegmentByteSpan::new(dto.index_range.offset, dto.index_range.len),
        trailer_range: SegmentByteSpan::new(dto.trailer_range.offset, dto.trailer_range.len),
        total_bytes: dto.total_bytes,
    }
}

fn checkpoint_to_json(checkpoint: CatalogSequenceCheckpoint) -> CheckpointJson {
    CheckpointJson {
        through: block_id_to_json(checkpoint.through),
        retained_block_count: checkpoint.retained_block_count,
        sequence_digest_version: checkpoint.sequence_digest.version().value(),
        sequence_digest_block_count: checkpoint.sequence_digest.block_count(),
        sequence_digest_hex: hex::encode(checkpoint.sequence_digest.as_bytes()),
        logical_replay_bytes: checkpoint.logical_replay_bytes,
    }
}

fn checkpoint_from_json(
    dto: &CheckpointJson,
) -> Result<CatalogSequenceCheckpoint, SegmentCatalogError> {
    let version = CanonicalBlockFactsSequenceDigestVersion::try_from(dto.sequence_digest_version)
        .map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!(
            "unsupported JSON checkpoint digest version {}: {err}",
            dto.sequence_digest_version
        ))
    })?;
    let bytes = decode_lower_hex32(&dto.sequence_digest_hex, "sequence_digest_hex")?;
    Ok(CatalogSequenceCheckpoint {
        through: block_id_from_json(&dto.through)?,
        retained_block_count: dto.retained_block_count,
        sequence_digest: CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            version,
            dto.sequence_digest_block_count,
            bytes,
        ),
        logical_replay_bytes: dto.logical_replay_bytes,
    })
}

fn block_id_to_json(block: BlockId) -> BlockIdJson {
    BlockIdJson {
        height: block.height.value(),
        hash_hex: encode_rpc_block_hash_hex(block.hash),
    }
}

fn block_id_from_json(dto: &BlockIdJson) -> Result<BlockId, SegmentCatalogError> {
    let hash = parse_rpc_hash_hex(&dto.hash_hex)?;
    Ok(BlockId::new(BlockHeight::new(dto.height), hash))
}

fn parse_rpc_hash_hex(hex_str: &str) -> Result<BlockHash, SegmentCatalogError> {
    decode_rpc_block_hash_hex(hex_str).map_err(|err| {
        SegmentCatalogError::InvalidFormat(format!("invalid block hash hex {hex_str:?}: {err}"))
    })
}

const fn codec_name(codec: SegmentCodec) -> &'static str {
    match codec {
        SegmentCodec::None => "none",
        SegmentCodec::Zstd => "zstd",
    }
}

fn parse_codec_name(raw_name: &str) -> Result<SegmentCodec, SegmentCatalogError> {
    match raw_name {
        "none" => Ok(SegmentCodec::None),
        "zstd" => Ok(SegmentCodec::Zstd),
        other => Err(SegmentCatalogError::InvalidFormat(format!(
            "unsupported codec name {other:?}"
        ))),
    }
}

fn decode_lower_hex32(hex_str: &str, field: &str) -> Result<[u8; 32], SegmentCatalogError> {
    if hex_str.len() != 64 || hex_str.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(SegmentCatalogError::InvalidFormat(format!(
            "field {field} must be 64 lowercase hex characters"
        )));
    }
    let decoded = hex::decode(hex_str).map_err(|_| {
        SegmentCatalogError::InvalidFormat(format!("field {field} contains invalid hex"))
    })?;
    <[u8; 32]>::try_from(decoded.as_slice()).map_err(|_| {
        SegmentCatalogError::InvalidFormat(format!("field {field} decoded length mismatch"))
    })
}

struct BinaryReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> BinaryReader<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_exact<const N: usize>(&mut self, label: &str) -> Result<[u8; N], SegmentCatalogError> {
        let end = self.offset.checked_add(N).ok_or_else(|| {
            SegmentCatalogError::InvalidFormat(format!("offset overflow reading {label}"))
        })?;
        let slice = self.bytes.get(self.offset..end).ok_or_else(|| {
            SegmentCatalogError::InvalidFormat(format!("truncated catalog payload at {label}"))
        })?;
        self.offset = end;
        <[u8; N]>::try_from(slice).map_err(|_| {
            SegmentCatalogError::InvalidFormat(format!("slice length mismatch at {label}"))
        })
    }

    fn read_u8(&mut self, label: &str) -> Result<u8, SegmentCatalogError> {
        Ok(self.read_exact::<1>(label)?[0])
    }

    fn read_bool(&mut self, label: &str) -> Result<bool, SegmentCatalogError> {
        match self.read_u8(label)? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(SegmentCatalogError::InvalidFormat(format!(
                "invalid boolean byte {other} at {label}"
            ))),
        }
    }

    fn read_u16(&mut self, label: &str) -> Result<u16, SegmentCatalogError> {
        Ok(u16::from_be_bytes(self.read_exact::<2>(label)?))
    }

    fn read_u32(&mut self, label: &str) -> Result<u32, SegmentCatalogError> {
        Ok(u32::from_be_bytes(self.read_exact::<4>(label)?))
    }

    fn read_u64(&mut self, label: &str) -> Result<u64, SegmentCatalogError> {
        Ok(u64::from_be_bytes(self.read_exact::<8>(label)?))
    }

    fn finish(self) -> Result<(), SegmentCatalogError> {
        if self.offset != self.bytes.len() {
            return Err(SegmentCatalogError::InvalidFormat(format!(
                "trailing {} bytes after binary segment catalog",
                self.bytes.len() - self.offset
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use zinder_canonical_facts::{
        CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
    };

    use super::*;

    #[test]
    fn encode_catalog_json_enforces_byte_limit() -> Result<(), Box<dyn std::error::Error>> {
        let block_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let prev_hash = BlockHash::from_bytes([0x22; 32]);
        let desc = SegmentFileDescriptor {
            kind: SegmentKind::Shielded,
            network: Network::ZcashMainnet,
            artifact_schema_version: 2,
            codec: None,
            chunk_blocks: None,
            start_height: BlockHeight::new(1),
            end_block: block_id,
            first_prev_hash: Some(prev_hash),
            byte_len: 128 + 16 + 80 + 32,
            content_sha256: [0x33; 32],
            index_sha256: [0x44; 32],
            offsets: SegmentOffsets {
                header_range: SegmentByteSpan {
                    offset: 0,
                    len: 128,
                },
                payload_range: SegmentByteSpan {
                    offset: 128,
                    len: 16,
                },
                secondary_table_range: None,
                index_range: SegmentByteSpan {
                    offset: 144,
                    len: 80,
                },
                trailer_range: SegmentByteSpan {
                    offset: 224,
                    len: 32,
                },
                total_bytes: 128 + 16 + 80 + 32,
            },
        };
        let checkpoint = CatalogSequenceCheckpoint {
            through: block_id,
            retained_block_count: 1,
            sequence_digest: CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                1,
                [0x55; 32],
            ),
            logical_replay_bytes: 64,
        };
        let entry = SegmentCatalogEntry {
            start_height: BlockHeight::new(1),
            end_block: block_id,
            shielded: desc,
            supplement: None,
            end_sequence_checkpoint: checkpoint,
        };
        let catalog = SegmentCatalog::from_entries(Network::ZcashMainnet, vec![entry])?;
        let encoded = encode_catalog_json(&catalog)?;
        let rejected = encode_catalog_json_with_limit(&catalog, encoded.len() - 1);
        assert!(matches!(
            rejected,
            Err(SegmentCatalogError::InvalidFormat(_))
        ));
        Ok(())
    }

    fn sample_legacy_v1_descriptor(
        kind: SegmentKind,
        block_id: BlockId,
        prev_hash: BlockHash,
    ) -> SegmentFileDescriptor {
        let is_raw = kind == SegmentKind::RawBlock;
        let payload_len = if is_raw { 32 } else { 16 };
        let secondary_len = if is_raw { 64 } else { 0 };
        let index_offset = 128 + payload_len + secondary_len;
        let trailer_offset = index_offset + 80;
        let total = trailer_offset + 32;
        SegmentFileDescriptor {
            kind,
            network: Network::ZcashMainnet,
            artifact_schema_version: if is_raw { 1 } else { 2 },
            codec: is_raw.then_some(SegmentCodec::Zstd),
            chunk_blocks: None,
            start_height: BlockHeight::new(1),
            end_block: block_id,
            first_prev_hash: Some(prev_hash),
            byte_len: total,
            content_sha256: if is_raw { [0x66; 32] } else { [0x33; 32] },
            index_sha256: if is_raw { [0x77; 32] } else { [0x44; 32] },
            offsets: SegmentOffsets {
                header_range: SegmentByteSpan {
                    offset: 0,
                    len: 128,
                },
                payload_range: SegmentByteSpan {
                    offset: 128,
                    len: payload_len,
                },
                secondary_table_range: is_raw.then_some(SegmentByteSpan {
                    offset: 128 + payload_len,
                    len: secondary_len,
                }),
                index_range: SegmentByteSpan {
                    offset: index_offset,
                    len: 80,
                },
                trailer_range: SegmentByteSpan {
                    offset: trailer_offset,
                    len: 32,
                },
                total_bytes: total,
            },
        }
    }

    #[test]
    fn decode_catalog_binary_rejects_legacy_v1_with_and_without_raw_retention() {
        let block_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let prev_hash = BlockHash::from_bytes([0x22; 32]);
        let shielded = sample_legacy_v1_descriptor(SegmentKind::Shielded, block_id, prev_hash);
        let raw_block = sample_legacy_v1_descriptor(SegmentKind::RawBlock, block_id, prev_hash);
        let checkpoint = CatalogSequenceCheckpoint {
            through: block_id,
            retained_block_count: 1,
            sequence_digest: CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                1,
                [0x55; 32],
            ),
            logical_replay_bytes: 64,
        };

        let encode_legacy_v1 = |raw: Option<&SegmentFileDescriptor>| {
            let mut out = Vec::new();
            out.extend_from_slice(CATALOG_BINARY_MAGIC);
            out.extend_from_slice(&1_u16.to_be_bytes());
            out.extend_from_slice(&1_u32.to_be_bytes());
            out.extend_from_slice(&Network::ZcashMainnet.id().to_be_bytes());
            encode_optional_block_id(&mut out, Some(block_id));
            out.extend_from_slice(&1_u32.to_be_bytes());
            out.extend_from_slice(&1_u32.to_be_bytes());
            encode_block_id(&mut out, block_id);
            encode_descriptor(&mut out, &shielded);
            encode_optional_descriptor(&mut out, None);
            encode_optional_descriptor(&mut out, raw);
            encode_checkpoint(&mut out, checkpoint);
            out
        };

        for raw in [None, Some(&raw_block)] {
            let v1_bytes = encode_legacy_v1(raw);
            let err = decode_catalog_binary(&v1_bytes);
            assert!(
                matches!(
                    err,
                    Err(SegmentCatalogError::UnsupportedBinaryVersion {
                        found: 1,
                        expected: SEGMENT_CATALOG_BINARY_FORMAT_VERSION,
                    })
                ),
                "expected UnsupportedBinaryVersion for legacy v1 bytes (raw={}): {err:?}",
                raw.is_some()
            );
        }
    }
}
