//! Unit and integration tests for portable sans-I/O codecs, range planners,
//! and `SegmentCatalog` authentication and encoding in `zinder-segments`.

use eyre::{ContextCompat as _, Result, ensure};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlock, CompactChainMetadata,
    CompactShieldedAction, CompactTransaction, CompactTransactionData, CompactTransparentOutput,
    Network, TransactionId, wire::encode_internal_block_hash,
};
use zinder_proto::compat::lightwalletd;
use zinder_segments::{
    ByteRange, CatalogSequenceCheckpoint, HeightOrder, IndexPageIntegrity, RawBlockCodec,
    RawBlockRowIndexSlice, RawBlockSegmentCatalogEntry, RawBlockSegmentHeader,
    RawBlockSegmentIdentity, RawBlockTxTableSlice, SegmentCatalog, SegmentCatalogEntry,
    SegmentCatalogError, SegmentFileDescriptor, SettledRawBlockSegmentError,
    SettledRawBlockSegmentIndex, SettledShieldedSegmentError, SettledShieldedSegmentIndex,
    SettledSupplementSegmentError, SettledSupplementSegmentIndex, ShieldedFetchedSlab,
    ShieldedFrameCheck, ShieldedFrameCheckTimer, ShieldedIndexSlice, ShieldedProjectionSelection,
    ShieldedRangeByteBudget, ShieldedSegmentHeader, ShieldedSegmentIdentity,
    SupplementCompressionCodec, SupplementRowIndexSlice, SupplementSegmentHeader,
    SupplementSegmentIdentity, project_shielded_block_wire,
    raw_block::format::{
        DecodedRowIndexEntry as RawRowEntry, HEADER_LEN as RAW_HEADER_LEN,
        ROW_INDEX_ENTRY_LEN as RAW_ROW_INDEX_ENTRY_LEN, RawBlockSegmentHeaderFields,
        TxSliceEntry as RawTxSliceEntry,
    },
    shielded::{
        format::{
            DecodedRowIndexEntry as ShieldedRowEntry, HEADER_LEN as SHIELDED_HEADER_LEN,
            ROW_INDEX_ENTRY_LEN as SHIELDED_ROW_INDEX_ENTRY_LEN, ShieldedSegmentHeaderFields,
            encode_frame_prefix,
        },
        http_range::{
            PinnedShieldedSegment, ShieldedHttpPayload, ShieldedHttpRangeError,
            ShieldedHttpSegment, plan_http_range,
        },
        wire_projection::encode_default_shielded_block_with_options,
    },
    supplement::{
        BlockEnvelopeIdentity, BlockSupplementRecord, CompactBlockSpliceSelection,
        SpliceChunkRowsParams, SpliceScratch, encode_block_record,
        format::{
            DecodedChunkIndexEntry as SupplementChunkIndexEntry,
            DecodedRowIndexEntry as SupplementRowIndexEntry, HEADER_LEN as SUPPLEMENT_HEADER_LEN,
            ROW_INDEX_ENTRY_LEN as SUPPLEMENT_ROW_INDEX_ENTRY_LEN, SupplementSegmentHeaderFields,
        },
        reconstruct_compact_block_artifact, splice_chunk_rows_ordered,
        transparent_supplement_from_compact,
    },
};

#[cfg(not(feature = "zstd"))]
use zinder_segments::supplement::format::CHUNK_INDEX_ENTRY_LEN as SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN;

fn det_block_hash(tag: u32) -> BlockHash {
    let mut seed = [0_u8; 32];
    seed[..4].copy_from_slice(&tag.to_be_bytes());
    seed[31] = 1;
    BlockHash::from_bytes(seed)
}

fn det_txid(tag: u8) -> TransactionId {
    TransactionId::from_bytes([tag; 32])
}

fn make_shielded_and_transparent_block(height_num: u32) -> Result<CompactBlock> {
    let height = BlockHeight::new(height_num);
    let action = CompactShieldedAction {
        nullifier: [0xAA; 32],
        commitment: [0xBB; 32],
        ephemeral_key: [0xCC; 32],
        ciphertext: [0xDD; 52],
    };
    let tx = CompactTransaction {
        index: 0,
        transaction_id: det_txid(u8::try_from(height_num % 250)? + 1),
        data: CompactTransactionData {
            fee_zat: Some(1_000),
            orchard_actions: vec![action],
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 50_000,
                script_pub_key: vec![0x76, 0xA9, 0x14, 0x11, 0x22],
            }],
            ..Default::default()
        },
    };
    Ok(CompactBlock::new(
        BlockId::new(height, det_block_hash(height_num)),
        det_block_hash(height_num - 1),
        1_700_000_000 + height_num,
        vec![tx],
        CompactChainMetadata {
            sapling_commitment_tree_size: 10,
            orchard_commitment_tree_size: height_num,
            ironwood_commitment_tree_size: 0,
        },
    )?)
}

fn slice_byte_range(buffer: &[u8], byte_range: ByteRange) -> Result<&[u8]> {
    let start = usize::try_from(byte_range.offset)?;
    let end = start + byte_range.len;
    buffer
        .get(start..end)
        .ok_or_else(|| eyre::eyre!("byte range out of bounds"))
}

struct BuiltSegmentFixture {
    bytes: Vec<u8>,
    header_bytes: [u8; 128],
    index_sha256: [u8; 32],
    trailer_sha256: [u8; 32],
}

fn finalize_segment(
    header_bytes: [u8; 128],
    payload: &[u8],
    index_prefix: &[u8],
    row_index_bytes: &[u8],
) -> BuiltSegmentFixture {
    let mut body =
        Vec::with_capacity(128 + payload.len() + index_prefix.len() + row_index_bytes.len() + 32);
    body.extend_from_slice(&header_bytes);
    body.extend_from_slice(payload);
    body.extend_from_slice(index_prefix);
    body.extend_from_slice(row_index_bytes);
    let trailer_sha256: [u8; 32] = Sha256::digest(&body).into();
    body.extend_from_slice(&trailer_sha256);

    let mut idx_hasher = Sha256::new();
    idx_hasher.update(header_bytes);
    idx_hasher.update(index_prefix);
    idx_hasher.update(row_index_bytes);
    idx_hasher.update(trailer_sha256);
    let index_sha256: [u8; 32] = idx_hasher.finalize().into();
    BuiltSegmentFixture {
        bytes: body,
        header_bytes,
        index_sha256,
        trailer_sha256,
    }
}

fn build_shielded_segment(
    network: Network,
    blocks: &[CompactBlock],
) -> Result<(BuiltSegmentFixture, ShieldedSegmentIdentity)> {
    let first = blocks
        .first()
        .ok_or_else(|| eyre::eyre!("shielded segment requires at least one block"))?;
    let last = blocks
        .last()
        .ok_or_else(|| eyre::eyre!("shielded segment requires at least one block"))?;
    let mut slab = Vec::new();
    let mut row_bytes = Vec::with_capacity(blocks.len() * SHIELDED_ROW_INDEX_ENTRY_LEN);
    for blk in blocks {
        let encoded = encode_default_shielded_block_with_options(blk, false)?;
        let slab_rel = u32::try_from(slab.len())?;
        let frame_prefix = encode_frame_prefix(encoded.payload.len())?;
        slab.extend_from_slice(&frame_prefix);
        slab.extend_from_slice(&encoded.payload);
        let entry = ShieldedRowEntry {
            block_hash_wire: encode_internal_block_hash(blk.block_hash()),
            payload_sha256: Sha256::digest(&encoded.payload).into(),
            block_time: blk.time(),
            slab_rel_offset: slab_rel,
            native_bytes: u32::try_from(encoded.payload.len())?,
            pool_presence: encoded.pool_presence,
            row_flags: 0,
        };
        row_bytes.extend_from_slice(&entry.encode());
    }
    let slab_offset = u64::try_from(SHIELDED_HEADER_LEN)?;
    let index_offset = slab_offset + u64::try_from(slab.len())?;
    let header = ShieldedSegmentHeader::new(ShieldedSegmentHeaderFields {
        network_tag: network.id(),
        artifact_schema_version: 2,
        segment_flags: 0,
        start_height: first.height().value(),
        block_count: u32::try_from(blocks.len())?,
        first_prev_hash_wire: encode_internal_block_hash(first.previous_block_hash()),
        last_block_hash_wire: encode_internal_block_hash(last.block_hash()),
        slab_offset,
        index_offset,
    })?;
    let fixture = finalize_segment(header.encode(), &slab, &[], &row_bytes);
    let identity = ShieldedSegmentIdentity {
        network,
        artifact_schema_version: 2,
        start_height: first.height(),
        end_block: BlockId::new(last.height(), last.block_hash()),
        sha256: fixture.trailer_sha256,
        index_sha256: fixture.index_sha256,
    };
    Ok((fixture, identity))
}

fn build_uncompressed_supplement_segment(
    network: Network,
    blocks: &[CompactBlock],
) -> Result<(BuiltSegmentFixture, SupplementSegmentIdentity)> {
    let first = blocks
        .first()
        .ok_or_else(|| eyre::eyre!("supplement segment requires at least one block"))?;
    let last = blocks
        .last()
        .ok_or_else(|| eyre::eyre!("supplement segment requires at least one block"))?;
    let mut raw_chunk = Vec::new();
    let mut row_bytes = Vec::with_capacity(blocks.len() * SUPPLEMENT_ROW_INDEX_ENTRY_LEN);
    for blk in blocks {
        let rec = BlockSupplementRecord {
            transparent_transactions: transparent_supplement_from_compact(blk),
            canonical_metadata: None,
        };
        let env = BlockEnvelopeIdentity {
            height: blk.height(),
            block_hash_wire: encode_internal_block_hash(blk.block_hash()),
            prev_hash_wire: encode_internal_block_hash(blk.previous_block_hash()),
            block_time: blk.time(),
        };
        let (encoded_rec, row_flags) = encode_block_record(env, &rec)?;
        let chunk_rel = u32::try_from(raw_chunk.len())?;
        raw_chunk.extend_from_slice(&encoded_rec);
        let row = SupplementRowIndexEntry {
            block_hash_wire: env.block_hash_wire,
            payload_sha256: Sha256::digest(&encoded_rec).into(),
            chunk_rel_offset: chunk_rel,
            uncompressed_len: u32::try_from(encoded_rec.len())?,
            block_time: blk.time(),
            row_flags,
        };
        row_bytes.extend_from_slice(&row.encode());
    }
    let chunk_entry = SupplementChunkIndexEntry {
        data_rel_offset: 0,
        compressed_len: u32::try_from(raw_chunk.len())?,
        uncompressed_len: u32::try_from(raw_chunk.len())?,
        chunk_sha256: Sha256::digest(&raw_chunk).into(),
    };
    let data_offset = u64::try_from(SUPPLEMENT_HEADER_LEN)?;
    let chunk_index_offset = data_offset + u64::try_from(raw_chunk.len())?;
    let row_index_offset = chunk_index_offset + u64::try_from(chunk_entry.encode().len())?;
    let header = SupplementSegmentHeader::new(SupplementSegmentHeaderFields {
        network_tag: network.id(),
        artifact_schema_version: 2,
        segment_flags: 0,
        codec_id: SupplementCompressionCodec::None.id(),
        chunk_blocks: u16::try_from(blocks.len())?.max(16),
        start_height: first.height().value(),
        block_count: u32::try_from(blocks.len())?,
        first_prev_hash_wire: encode_internal_block_hash(first.previous_block_hash()),
        last_block_hash_wire: encode_internal_block_hash(last.block_hash()),
        data_offset,
        chunk_index_offset,
        row_index_offset,
    })?;
    let fixture = finalize_segment(
        header.encode(),
        &raw_chunk,
        &chunk_entry.encode(),
        &row_bytes,
    );
    let identity = SupplementSegmentIdentity {
        network,
        artifact_schema_version: 2,
        start_height: first.height(),
        end_block: BlockId::new(last.height(), last.block_hash()),
        sha256: fixture.trailer_sha256,
        index_sha256: fixture.index_sha256,
    };
    Ok((fixture, identity))
}

fn build_uncompressed_raw_segment(
    network: Network,
    blocks: &[CompactBlock],
) -> Result<(BuiltSegmentFixture, RawBlockSegmentIdentity, Vec<Vec<u8>>)> {
    let first = blocks
        .first()
        .ok_or_else(|| eyre::eyre!("raw segment requires at least one block"))?;
    let last = blocks
        .last()
        .ok_or_else(|| eyre::eyre!("raw segment requires at least one block"))?;
    let mut slab = Vec::new();
    let mut tx_table = Vec::new();
    let mut row_bytes = Vec::with_capacity(blocks.len() * RAW_ROW_INDEX_ENTRY_LEN);
    let mut raw_blocks = Vec::with_capacity(blocks.len());
    for (idx, blk) in blocks.iter().enumerate() {
        let mut tx_bytes = Vec::new();
        tx_bytes.extend_from_slice(b"raw-tx-prefix-");
        tx_bytes.extend_from_slice(&blk.height().value().to_be_bytes());
        let tx_offset = 4_u32;
        let tx_slice = tx_bytes
            .get(tx_offset as usize..)
            .ok_or_else(|| eyre::eyre!("short synthetic raw tx"))?;
        let tx_entry = RawTxSliceEntry {
            offset: tx_offset,
            len: u32::try_from(tx_slice.len())?,
            sha256: Sha256::digest(tx_slice).into(),
        };
        tx_table.extend_from_slice(&tx_entry.encode());
        let slab_rel = u32::try_from(slab.len())?;
        slab.extend_from_slice(&u32::try_from(tx_bytes.len())?.to_be_bytes());
        slab.extend_from_slice(&tx_bytes);
        let row = RawRowEntry {
            block_hash_wire: encode_internal_block_hash(blk.block_hash()),
            payload_sha256: Sha256::digest(&tx_bytes).into(),
            uncompressed_sha256: Sha256::digest(&tx_bytes).into(),
            slab_rel_offset: slab_rel,
            uncompressed_len: u32::try_from(tx_bytes.len())?,
            tx_start_index: u32::try_from(idx)?,
            tx_count: 1,
        };
        row_bytes.extend_from_slice(&row.encode());
        raw_blocks.push(tx_bytes);
    }
    let slab_offset = u64::try_from(RAW_HEADER_LEN)?;
    let tx_table_offset = slab_offset + u64::try_from(slab.len())?;
    let row_index_offset = tx_table_offset + u64::try_from(tx_table.len())?;
    let header = RawBlockSegmentHeader::new(RawBlockSegmentHeaderFields {
        network_tag: network.id(),
        segment_flags: 0,
        codec_id: RawBlockCodec::None.id(),
        start_height: first.height().value(),
        block_count: u32::try_from(blocks.len())?,
        first_prev_hash_wire: encode_internal_block_hash(first.previous_block_hash()),
        last_block_hash_wire: encode_internal_block_hash(last.block_hash()),
        slab_offset,
        tx_table_offset,
        row_index_offset,
    })?;
    let fixture = finalize_segment(header.encode(), &slab, &tx_table, &row_bytes);
    let identity = RawBlockSegmentIdentity {
        network,
        codec: RawBlockCodec::None,
        start_height: first.height(),
        end_block: BlockId::new(last.height(), last.block_hash()),
        sha256: fixture.trailer_sha256,
        index_sha256: fixture.index_sha256,
    };
    Ok((fixture, identity, raw_blocks))
}

fn descriptor_from_shielded_fixture(
    fixture: &BuiltSegmentFixture,
) -> Result<SegmentFileDescriptor> {
    let header = ShieldedSegmentHeader::decode_unchecked(&fixture.header_bytes)?;
    Ok(SegmentFileDescriptor::from_shielded_header(
        header,
        fixture.trailer_sha256,
        fixture.index_sha256,
    )?)
}

fn descriptor_from_supplement_fixture(
    fixture: &BuiltSegmentFixture,
) -> Result<SegmentFileDescriptor> {
    let header = SupplementSegmentHeader::decode_unchecked(&fixture.header_bytes)?;
    Ok(SegmentFileDescriptor::from_supplement_header(
        header,
        fixture.trailer_sha256,
        fixture.index_sha256,
    )?)
}

fn descriptor_from_raw_fixture(fixture: &BuiltSegmentFixture) -> Result<SegmentFileDescriptor> {
    let header = RawBlockSegmentHeader::decode_unchecked(&fixture.header_bytes)?;
    Ok(SegmentFileDescriptor::from_raw_block_header(
        header,
        fixture.trailer_sha256,
        fixture.index_sha256,
    )?)
}

fn make_checkpoint(
    through: BlockId,
    retained_block_count: u64,
    logical_replay_bytes: u64,
    seed_byte: u8,
) -> CatalogSequenceCheckpoint {
    let digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
        CanonicalBlockFactsSequenceDigestVersion::V1,
        retained_block_count,
        [seed_byte; 32],
    );
    CatalogSequenceCheckpoint {
        through,
        retained_block_count,
        sequence_digest: digest,
        logical_replay_bytes,
    }
}

fn build_two_entry_catalog(network: Network) -> Result<(SegmentCatalog, Vec<CompactBlock>)> {
    let b1 = make_shielded_and_transparent_block(1)?;
    let b2 = make_shielded_and_transparent_block(2)?;
    let b3 = make_shielded_and_transparent_block(3)?;
    let b4 = make_shielded_and_transparent_block(4)?;
    let (sh1, _) = build_shielded_segment(network, &[b1.clone(), b2.clone()])?;
    let (sup1, _) = build_uncompressed_supplement_segment(network, &[b1.clone(), b2.clone()])?;
    let (raw1, _, _) = build_uncompressed_raw_segment(network, std::slice::from_ref(&b1))?;
    let (raw2, _, _) = build_uncompressed_raw_segment(network, &[b2.clone(), b3.clone()])?;
    let (raw3, _, _) = build_uncompressed_raw_segment(network, std::slice::from_ref(&b4))?;
    let (sh2, _) = build_shielded_segment(network, &[b3.clone(), b4.clone()])?;
    let b1_id = BlockId::new(b1.height(), b1.block_hash());
    let b2_id = BlockId::new(b2.height(), b2.block_hash());
    let b3_id = BlockId::new(b3.height(), b3.block_hash());
    let b4_id = BlockId::new(b4.height(), b4.block_hash());
    let entry1 = SegmentCatalogEntry {
        start_height: BlockHeight::new(1),
        end_block: b2_id,
        shielded: descriptor_from_shielded_fixture(&sh1)?,
        supplement: Some(descriptor_from_supplement_fixture(&sup1)?),
        end_sequence_checkpoint: make_checkpoint(b2_id, 2, 1_024, 0x11),
    };
    let entry2 = SegmentCatalogEntry {
        start_height: BlockHeight::new(3),
        end_block: b4_id,
        shielded: descriptor_from_shielded_fixture(&sh2)?,
        supplement: None,
        end_sequence_checkpoint: make_checkpoint(b4_id, 4, 2_048, 0x22),
    };
    let raw_entries = vec![
        RawBlockSegmentCatalogEntry {
            start_height: BlockHeight::new(1),
            end_block: b1_id,
            raw_block: descriptor_from_raw_fixture(&raw1)?,
        },
        RawBlockSegmentCatalogEntry {
            start_height: BlockHeight::new(2),
            end_block: b3_id,
            raw_block: descriptor_from_raw_fixture(&raw2)?,
        },
        RawBlockSegmentCatalogEntry {
            start_height: BlockHeight::new(4),
            end_block: b4_id,
            raw_block: descriptor_from_raw_fixture(&raw3)?,
        },
    ];
    let catalog =
        SegmentCatalog::from_entries_with_raw_blocks(network, vec![entry1, entry2], raw_entries)?;
    Ok((catalog, vec![b1, b2, b3, b4]))
}

#[test]
fn resident_shielded_pages_still_verify_every_slab_fetch() -> Result<()> {
    let block = make_shielded_and_transparent_block(10)?;
    let (fixture, identity) = build_shielded_segment(Network::ZcashMainnet, &[block])?;
    let total_len = u64::try_from(fixture.bytes.len())?;
    let header = ShieldedSegmentHeader::decode(&fixture.header_bytes, &identity, total_len)?;
    let index = SettledShieldedSegmentIndex::decode_index_with_resident_pages(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?,
        &identity,
        total_len,
    )?;
    let range = BlockHeightRange::inclusive(identity.start_height, identity.end_block.height);
    let selection = ShieldedProjectionSelection::DEFAULT_SHIELDED;
    let read = |tamper: bool| -> Result<_> {
        let plan = index.plan_block_range(range, selection)?;
        let step = plan.steps().first().context("missing slab step")?;
        let rows = step
            .index_byte_range()
            .context("missing resident index range")?;
        let verified = index.authenticate_index_slice(ShieldedIndexSlice::new(
            rows.offset,
            slice_byte_range(&fixture.bytes, rows)?,
        ))?;
        let mut slab = slice_byte_range(
            &fixture.bytes,
            step.slab_byte_range().context("missing slab range")?,
        )?
        .to_vec();
        if tamper {
            slab[5] ^= 1;
        }
        Ok(index.verify_and_decode_slab(
            step,
            ShieldedFetchedSlab::new(Some(slab), Some(verified)),
            selection,
            HeightOrder::Ascending,
        ))
    };
    assert_eq!(read(false)??.len(), 1);
    assert!(matches!(
        read(true)?,
        Err(SettledShieldedSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

/// Counts the payload-digest and wire checks an index runs.
#[derive(Default)]
struct CountedFrameChecks {
    payload_digests: std::sync::atomic::AtomicUsize,
    wire: std::sync::atomic::AtomicUsize,
}

impl CountedFrameChecks {
    fn take(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering;
        (
            self.payload_digests.swap(0, Ordering::Relaxed),
            self.wire.swap(0, Ordering::Relaxed),
        )
    }
}

impl ShieldedFrameCheckTimer for CountedFrameChecks {
    fn now(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }

    fn record(&self, check: ShieldedFrameCheck, _elapsed: std::time::Duration) {
        let counter = if check == ShieldedFrameCheck::PayloadDigest {
            &self.payload_digests
        } else {
            &self.wire
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn admitted_payloads_skip_the_digest_only_for_externally_authenticated_first_reads() -> Result<()> {
    let block = make_shielded_and_transparent_block(10)?;
    let (fixture, identity) = build_shielded_segment(Network::ZcashMainnet, &[block])?;
    let total_len = u64::try_from(fixture.bytes.len())?;
    let header = ShieldedSegmentHeader::decode(&fixture.header_bytes, &identity, total_len)?;
    let index_and_trailer = slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?;
    let range = BlockHeightRange::inclusive(identity.start_height, identity.end_block.height);
    let selection = ShieldedProjectionSelection::DEFAULT_SHIELDED;
    let read = |index: &SettledShieldedSegmentIndex| -> Result<()> {
        let plan = index.plan_block_range(range, selection)?;
        let step = plan.steps().first().context("missing slab step")?;
        let verified = step
            .index_byte_range()
            .map(|rows| -> Result<_> {
                Ok(index.authenticate_index_slice(ShieldedIndexSlice::new(
                    rows.offset,
                    slice_byte_range(&fixture.bytes, rows)?,
                ))?)
            })
            .transpose()?;
        let slab = slice_byte_range(
            &fixture.bytes,
            step.slab_byte_range().context("missing slab range")?,
        )?
        .to_vec();
        index.verify_and_decode_slab(
            step,
            ShieldedFetchedSlab::new(Some(slab), verified),
            selection,
            HeightOrder::Ascending,
        )?;
        Ok(())
    };
    let externally_authenticated = || {
        SettledShieldedSegmentIndex::decode_index_with_integrity(
            &fixture.header_bytes,
            index_and_trailer,
            &identity,
            total_len,
            IndexPageIntegrity::ExternallyAuthenticated,
        )
    };
    let portable = || {
        SettledShieldedSegmentIndex::decode_index(
            &fixture.header_bytes,
            index_and_trailer,
            &identity,
            total_len,
        )
    };
    let resident = || {
        SettledShieldedSegmentIndex::decode_index_with_resident_pages(
            &fixture.header_bytes,
            index_and_trailer,
            &identity,
            total_len,
        )
    };
    // Each case lists the (payload digests, wire checks) of a first and a
    // second read of the same row.
    for (mut index, admitted, expected) in [
        (externally_authenticated()?, true, [(0, 1), (0, 0)]),
        (externally_authenticated()?, false, [(1, 1), (0, 0)]),
        (portable()?, true, [(1, 1), (1, 0)]),
        (resident()?, true, [(1, 1), (1, 0)]),
    ] {
        let checks = std::sync::Arc::new(CountedFrameChecks::default());
        index.set_frame_check_timer(checks.clone());
        if admitted {
            index.admit_payloads();
        }
        for expected_checks in expected {
            read(&index)?;
            ensure!(checks.take() == expected_checks);
        }
    }
    Ok(())
}

#[test]
fn shielded_sans_io_plan_bounded_and_nullifier_projection() -> Result<()> {
    let b1 = make_shielded_and_transparent_block(10)?;
    let b2 = make_shielded_and_transparent_block(11)?;
    let (fixture, identity) = build_shielded_segment(Network::ZcashMainnet, &[b1, b2])?;
    let total_len = u64::try_from(fixture.bytes.len())?;
    let header = ShieldedSegmentHeader::decode(&fixture.header_bytes, &identity, total_len)?;
    let index = SettledShieldedSegmentIndex::decode_index_with_integrity(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?,
        &identity,
        total_len,
        IndexPageIntegrity::PortablePageDigests,
    )?;

    let range = BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(11));
    let plan = index.plan_block_range(range, ShieldedProjectionSelection::DEFAULT_NULLIFIERS)?;
    ensure!(plan.block_count() == 2);
    let mut blocks_out = Vec::new();
    for step in plan.steps() {
        let slab_slice = step
            .slab_byte_range()
            .map(|r| slice_byte_range(&fixture.bytes, r).map(ToOwned::to_owned))
            .transpose()?;
        let verified_idx = step
            .index_byte_range()
            .map(|r| {
                let bytes = slice_byte_range(&fixture.bytes, r)?;
                Ok::<_, eyre::Report>(
                    index.authenticate_index_slice(ShieldedIndexSlice::new(r.offset, bytes))?,
                )
            })
            .transpose()?;
        blocks_out.extend(index.verify_and_decode_slab(
            step,
            ShieldedFetchedSlab::new(slab_slice, verified_idx),
            ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
            HeightOrder::Ascending,
        )?);
    }
    ensure!(blocks_out.len() == 2);
    let first_proto = lightwalletd::CompactBlock::decode(blocks_out[0].payload())?;
    ensure!(first_proto.vtx[0].actions[0].ciphertext.is_empty());

    let bounded = index.plan_bounded_block_range(
        range,
        HeightOrder::Descending,
        ShieldedRangeByteBudget {
            max_bytes: fixture.bytes.len(),
            allow_oversized_first: true,
            enforce_wire_fee_limit: true,
        },
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;
    let bounded_plan = bounded.ok_or_else(|| eyre::eyre!("expected non-empty bounded plan"))?;
    ensure!(bounded_plan.kept_blocks == 2);
    Ok(())
}

#[test]
fn shielded_projection_rejects_post_quantum_transparent_fields() -> Result<()> {
    let action = || lightwalletd::CompactOrchardAction {
        nullifier: vec![0xAA; 32],
        cmx: vec![0xBB; 32],
        ephemeral_key: vec![0xCC; 32],
        ciphertext: vec![0xDD; 52],
    };
    let with_pq_input = lightwalletd::CompactTx {
        txid: vec![1; 32],
        actions: vec![action()],
        pq_vin: vec![lightwalletd::CompactTxIn::default()],
        ..Default::default()
    };
    let with_pq_output = lightwalletd::CompactTx {
        txid: vec![1; 32],
        actions: vec![action()],
        pq_vout: vec![lightwalletd::CompactPqTxOut {
            value: 1,
            commitment: vec![0x55; 32],
            ..Default::default()
        }],
        ..Default::default()
    };
    for tx in [with_pq_input, with_pq_output] {
        let block = lightwalletd::CompactBlock {
            height: 1,
            hash: vec![0x08; 32],
            prev_hash: vec![0x09; 32],
            vtx: vec![tx],
            ..Default::default()
        };
        let mut framed = Vec::new();
        let projected = project_shielded_block_wire(
            &block.encode_to_vec(),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            &mut framed,
        );
        ensure!(
            matches!(
                projected,
                Err(SettledShieldedSegmentError::PayloadIntegrity(_))
            ),
            "a post-quantum transparent field must be refused like vin and vout, got {projected:?}"
        );
    }
    Ok(())
}

#[test]
fn supplement_sans_io_splice_and_reconstruct() -> Result<()> {
    let b1 = make_shielded_and_transparent_block(20)?;
    let b2 = make_shielded_and_transparent_block(21)?;
    let (sh_fix, sh_id) = build_shielded_segment(Network::ZcashMainnet, &[b1.clone(), b2.clone()])?;
    let (sup_fix, sup_id) =
        build_uncompressed_supplement_segment(Network::ZcashMainnet, &[b1.clone(), b2.clone()])?;
    let sh_total = u64::try_from(sh_fix.bytes.len())?;
    let sh_hdr = ShieldedSegmentHeader::decode(&sh_fix.header_bytes, &sh_id, sh_total)?;
    let sh_idx = SettledShieldedSegmentIndex::decode_index_with_integrity(
        &sh_fix.header_bytes,
        slice_byte_range(&sh_fix.bytes, sh_hdr.index_and_trailer_range()?)?,
        &sh_id,
        sh_total,
        IndexPageIntegrity::PortablePageDigests,
    )?;
    let sup_total = u64::try_from(sup_fix.bytes.len())?;
    let sup_hdr = SupplementSegmentHeader::decode(&sup_fix.header_bytes, &sup_id, sup_total)?;
    let sup_idx = SettledSupplementSegmentIndex::decode_index_with_integrity(
        &sup_fix.header_bytes,
        slice_byte_range(&sup_fix.bytes, sup_hdr.indexes_and_trailer_range()?)?,
        &sup_id,
        sup_total,
        IndexPageIntegrity::PortablePageDigests,
    )?;

    let range = BlockHeightRange::inclusive(BlockHeight::new(20), BlockHeight::new(21));
    let sh_plan = sh_idx.plan_block_range(range, ShieldedProjectionSelection::DEFAULT_SHIELDED)?;
    let mut shielded_frames = Vec::new();
    for step in sh_plan.steps() {
        let slab = step
            .slab_byte_range()
            .map(|r| slice_byte_range(&sh_fix.bytes, r).map(ToOwned::to_owned))
            .transpose()?;
        let verified_idx = step
            .index_byte_range()
            .map(|r| {
                let bytes = slice_byte_range(&sh_fix.bytes, r)?;
                Ok::<_, eyre::Report>(
                    sh_idx.authenticate_index_slice(ShieldedIndexSlice::new(r.offset, bytes))?,
                )
            })
            .transpose()?;
        shielded_frames.extend(sh_idx.verify_and_decode_slab(
            step,
            ShieldedFetchedSlab::new(slab, verified_idx),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            HeightOrder::Ascending,
        )?);
    }

    let sup_plan = sup_idx.plan_splice_range(
        BlockHeight::new(20),
        BlockHeight::new(21),
        CompactBlockSpliceSelection::FULL_BLOCK,
    )?;
    let row_slice = slice_byte_range(&sup_fix.bytes, sup_plan.row_index_range())?;
    let verified_rows = sup_idx.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        sup_plan.row_index_range().offset,
        row_slice,
    ))?;
    let mut reconstructed = Vec::new();
    for step in sup_plan.chunks() {
        let compressed = slice_byte_range(&sup_fix.bytes, step.decode_step().compressed_range())?;
        let chunk_records =
            sup_idx.verify_and_decode_chunk(step.decode_step(), compressed, verified_rows)?;
        for (local_offset, row_idx) in step.decode_step().row_range().enumerate() {
            let shielded_bytes = shielded_frames[row_idx - sup_plan.first_row()].payload();
            reconstructed.push(reconstruct_compact_block_artifact(
                &shielded_bytes,
                &chunk_records[local_offset],
            )?);
        }
    }
    ensure!(reconstructed == vec![b1, b2]);
    Ok(())
}

#[test]
fn raw_block_sans_io_verify_decode_and_tx_slice() -> Result<()> {
    let b1 = make_shielded_and_transparent_block(30)?;
    let b2 = make_shielded_and_transparent_block(31)?;
    let (fixture, identity, expected_raw) =
        build_uncompressed_raw_segment(Network::ZcashMainnet, &[b1, b2])?;
    let total_len = u64::try_from(fixture.bytes.len())?;
    let header = RawBlockSegmentHeader::decode(&fixture.header_bytes, &identity, total_len)?;
    let index = SettledRawBlockSegmentIndex::decode_index_with_integrity(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?,
        &identity,
        total_len,
        IndexPageIntegrity::PortablePageDigests,
    )?;

    let tx_plan = index.plan_tx_read(BlockHeight::new(31), 0)?;
    let raw_rows = slice_byte_range(&fixture.bytes, tx_plan.row_index_byte_range())?;
    let verified_rows = index.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        tx_plan.row_index_byte_range().offset,
        raw_rows,
    ))?;
    let raw_txs = slice_byte_range(&fixture.bytes, tx_plan.tx_table_byte_range())?;
    let verified_txs = index.authenticate_tx_table_slice(RawBlockTxTableSlice::new(
        tx_plan.tx_table_byte_range().offset,
        raw_txs,
    ))?;
    let frame = slice_byte_range(&fixture.bytes, tx_plan.slab_byte_range())?;
    let decoded_block =
        index.verify_and_decode_block(&tx_plan.block_plan(), verified_rows, frame)?;
    ensure!(decoded_block == expected_raw[1]);
    let tx_bytes = index.verify_and_decode_tx_from_block(&tx_plan, &decoded_block, verified_txs)?;
    ensure!(tx_bytes == expected_raw[1][4..]);
    Ok(())
}

#[test]
fn resident_raw_block_pages_still_verify_every_slab_fetch() -> Result<()> {
    let block = make_shielded_and_transparent_block(30)?;
    let (fixture, identity, expected) =
        build_uncompressed_raw_segment(Network::ZcashMainnet, &[block])?;
    let total_len = u64::try_from(fixture.bytes.len())?;
    let header = RawBlockSegmentHeader::decode(&fixture.header_bytes, &identity, total_len)?;
    let index = SettledRawBlockSegmentIndex::decode_index_with_resident_pages(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?,
        &identity,
        total_len,
    )?;
    let plan = index.plan_block_read(BlockHeight::new(30))?;
    let rows = plan.row_index_byte_range();
    let verified = index.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        rows.offset,
        slice_byte_range(&fixture.bytes, rows)?,
    ))?;
    let frame = slice_byte_range(&fixture.bytes, plan.slab_byte_range())?;
    assert_eq!(
        index.verify_and_decode_block(&plan, verified, frame)?,
        expected[0]
    );
    let mut tampered = frame.to_vec();
    let last = tampered.last_mut().context("missing raw payload")?;
    *last ^= 1;
    assert!(matches!(
        index.verify_and_decode_block(&plan, verified, &tampered),
        Err(zinder_segments::SettledRawBlockSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn segment_catalog_roundtrip_validation_and_hmac() -> Result<()> {
    let (catalog, blocks) = build_two_entry_catalog(Network::ZcashTestnet)?;
    let b2_id = BlockId::new(blocks[1].height(), blocks[1].block_hash());
    let b4_id = BlockId::new(blocks[3].height(), blocks[3].block_hash());
    ensure!(catalog.sealed_tip == Some(b4_id));
    ensure!(
        catalog
            .entry_for_height(BlockHeight::new(2))
            .map(|entry| entry.start_height)
            == Some(BlockHeight::new(1))
    );
    ensure!(
        catalog
            .entry_for_height(BlockHeight::new(3))
            .map(|entry| entry.start_height)
            == Some(BlockHeight::new(3))
    );
    ensure!(catalog.entry_for_height(BlockHeight::new(5)).is_none());

    let cold_range = catalog.entries[0].shielded.offsets.cold_admission_range()?;
    ensure!(cold_range.offset == catalog.entries[0].shielded.offsets.index_range.offset);
    ensure!(
        catalog.entries[0]
            .shielded
            .to_shielded_identity()?
            .end_block
            == b2_id
    );
    ensure!(catalog.entries[0].shielded.canonical_filename()? == "0000000001-0000000002.zshrng01");

    let bin = catalog.to_binary_vec()?;
    let decoded_bin = SegmentCatalog::from_binary_slice(&bin)?;
    ensure!(decoded_bin == catalog);
    let mut trailing = bin;
    trailing.push(0);
    ensure!(matches!(
        SegmentCatalog::from_binary_slice(&trailing),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));

    let json = catalog.to_json_vec()?;
    let decoded_json = SegmentCatalog::from_json_slice(&json)?;
    ensure!(decoded_json == catalog);
    let mut json_obj: serde_json::Value = serde_json::from_slice(&json)?;
    if let Some(map) = json_obj.as_object_mut() {
        map.insert("extra".to_owned(), serde_json::json!(1));
    }
    ensure!(matches!(
        SegmentCatalog::from_json_slice(&serde_json::to_vec(&json_obj)?),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));

    let key = b"test-catalog-hmac-key";
    let tag = catalog.sign_hmac_sha256(key)?;
    catalog.verify_hmac_sha256(key, &tag)?;
    let mut wrong_tag = tag;
    wrong_tag[0] ^= 0xFF;
    ensure!(matches!(
        catalog.verify_hmac_sha256(key, &wrong_tag),
        Err(SegmentCatalogError::Authentication(_))
    ));
    ensure!(matches!(
        catalog.sign_hmac_sha256(&[]),
        Err(SegmentCatalogError::Authentication(_))
    ));
    ensure!(catalog.catalog_sha256()? == decoded_json.catalog_sha256()?);
    Ok(())
}

#[test]
fn segment_catalog_rejects_linkage_and_filename_violations() -> Result<()> {
    let (mut catalog, _) = build_two_entry_catalog(Network::ZcashMainnet)?;
    let mut broken = catalog.clone();
    broken.entries[1].start_height = BlockHeight::new(4);
    ensure!(matches!(
        broken.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    catalog.entries[1].shielded.first_prev_hash = Some(det_block_hash(99));
    ensure!(matches!(
        catalog.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    ensure!(zinder_segments::validate_settled_segment_filename(
        zinder_segments::SHIELDED_SEGMENT_DIR,
        "0000000001-0000004096.zshrng01"
    ));
    ensure!(!zinder_segments::validate_settled_segment_filename(
        zinder_segments::SHIELDED_SEGMENT_DIR,
        "../0000000001-0000004096.zshrng01"
    ));
    ensure!(!zinder_segments::validate_settled_segment_filename(
        zinder_segments::SUPPLEMENT_SEGMENT_DIR,
        "0000000001-0000004096.zshrng01"
    ));
    ensure!(
        zinder_segments::aligned_segment_end_height(BlockHeight::new(1), 4096)?
            == BlockHeight::new(4096)
    );
    ensure!(zinder_segments::is_aligned_segment_end_height(
        BlockHeight::new(4096),
        4096
    ));
    Ok(())
}

#[test]
fn segment_catalog_rejects_mismatched_network_schema_checkpoint_and_magic() -> Result<()> {
    let (catalog, _) = build_two_entry_catalog(Network::ZcashMainnet)?;
    let mut bad_net = catalog.clone();
    bad_net.network = Network::ZcashTestnet;
    ensure!(matches!(
        bad_net.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut bad_schema = catalog.clone();
    bad_schema.schema_version = 99;
    ensure!(matches!(
        bad_schema.validate(),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));

    let mut bad_tip = catalog.clone();
    bad_tip.sealed_tip = Some(BlockId::new(BlockHeight::new(999), det_block_hash(999)));
    ensure!(matches!(
        bad_tip.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut bad_checkpoint = catalog.clone();
    bad_checkpoint.entries[1]
        .end_sequence_checkpoint
        .retained_block_count = 1;
    ensure!(matches!(
        bad_checkpoint.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut bad_magic = catalog.to_binary_vec()?;
    bad_magic[0] ^= 0xFF;
    ensure!(matches!(
        SegmentCatalog::from_binary_slice(&bad_magic),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));
    ensure!(matches!(
        SegmentCatalog::from_binary_slice(&bad_magic[..bad_magic.len() - 4]),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));
    let mut legacy_magic = catalog.to_binary_vec()?;
    legacy_magic[..8].copy_from_slice(b"ZSCAT001");
    ensure!(matches!(
        SegmentCatalog::from_binary_slice(&legacy_magic),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));

    let json = catalog.to_json_vec()?;
    let mut legacy_json_missing_format: serde_json::Value = serde_json::from_slice(&json)?;
    if let Some(map) = legacy_json_missing_format.as_object_mut() {
        map.remove("format");
    }
    ensure!(matches!(
        SegmentCatalog::from_json_slice(&serde_json::to_vec(&legacy_json_missing_format)?),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));
    let mut legacy_json_wrong_format: serde_json::Value = serde_json::from_slice(&json)?;
    if let Some(map) = legacy_json_wrong_format.as_object_mut() {
        map.insert(
            "format".to_owned(),
            serde_json::json!("zinder.segment-catalog.v0"),
        );
    }
    ensure!(matches!(
        SegmentCatalog::from_json_slice(&serde_json::to_vec(&legacy_json_wrong_format)?),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));
    Ok(())
}

#[cfg(not(feature = "zstd"))]
#[test]
fn disabled_zstd_supplement_fails_closed() -> Result<()> {
    let block = make_shielded_and_transparent_block(40)?;
    let (sup_fix, _) =
        build_uncompressed_supplement_segment(Network::ZcashMainnet, std::slice::from_ref(&block))?;
    let fake_zstd = b"\x28\xb5\x2f\xfd\x00\x00";
    let header_bytes = SupplementSegmentHeaderFields {
        network_tag: Network::ZcashMainnet.id(),
        artifact_schema_version: 2,
        segment_flags: 0,
        codec_id: SupplementCompressionCodec::Zstd.id(),
        chunk_blocks: 16,
        start_height: 40,
        block_count: 1,
        first_prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
        last_block_hash_wire: encode_internal_block_hash(block.block_hash()),
        data_offset: u64::try_from(SUPPLEMENT_HEADER_LEN)?,
        chunk_index_offset: u64::try_from(SUPPLEMENT_HEADER_LEN + fake_zstd.len())?,
        row_index_offset: u64::try_from(
            SUPPLEMENT_HEADER_LEN + fake_zstd.len() + SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN,
        )?,
    }
    .encode();
    let row_off = usize::try_from(
        SupplementSegmentHeader::decode_unchecked(&sup_fix.header_bytes)?.row_index_offset(),
    )?;
    let raw_row_slice = &sup_fix.bytes[row_off..row_off + SUPPLEMENT_ROW_INDEX_ENTRY_LEN];
    let decoded_row = SupplementRowIndexEntry::decode(raw_row_slice.try_into()?)?;
    let chunk_entry = SupplementChunkIndexEntry {
        data_rel_offset: 0,
        compressed_len: u32::try_from(fake_zstd.len())?,
        uncompressed_len: decoded_row.uncompressed_len,
        chunk_sha256: Sha256::digest(fake_zstd).into(),
    };
    let zstd_sup = finalize_segment(
        header_bytes,
        fake_zstd,
        &chunk_entry.encode(),
        raw_row_slice,
    );
    let sup_id = SupplementSegmentIdentity {
        network: Network::ZcashMainnet,
        artifact_schema_version: 2,
        start_height: block.height(),
        end_block: BlockId::new(block.height(), block.block_hash()),
        sha256: zstd_sup.trailer_sha256,
        index_sha256: zstd_sup.index_sha256,
    };
    let sup_total = u64::try_from(zstd_sup.bytes.len())?;
    let sup_hdr = SupplementSegmentHeader::decode(&zstd_sup.header_bytes, &sup_id, sup_total)?;
    let sup_idx = SettledSupplementSegmentIndex::decode_index_with_integrity(
        &zstd_sup.header_bytes,
        slice_byte_range(&zstd_sup.bytes, sup_hdr.indexes_and_trailer_range()?)?,
        &sup_id,
        sup_total,
        IndexPageIntegrity::PortablePageDigests,
    )?;
    let sup_plan = sup_idx.plan_block_range(block.height(), block.height())?;
    let verified_rows = sup_idx.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        sup_plan.row_index_range().offset,
        slice_byte_range(&zstd_sup.bytes, sup_plan.row_index_range())?,
    ))?;
    let step = &sup_plan.chunks()[0];
    let sup_outcome = sup_idx.verify_and_decode_chunk(
        step,
        slice_byte_range(&zstd_sup.bytes, step.compressed_range())?,
        verified_rows,
    );
    ensure!(matches!(
        sup_outcome,
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    Ok(())
}

#[cfg(not(feature = "zstd"))]
#[test]
fn disabled_zstd_raw_block_fails_closed() -> Result<()> {
    let block = make_shielded_and_transparent_block(40)?;
    let fake_zstd = b"\x28\xb5\x2f\xfd\x00\x00";
    let (raw_fix, _, _) =
        build_uncompressed_raw_segment(Network::ZcashMainnet, std::slice::from_ref(&block))?;
    let raw_hdr_orig = RawBlockSegmentHeader::decode_unchecked(&raw_fix.header_bytes)?;
    let raw_row_start = usize::try_from(raw_hdr_orig.row_index_offset())?;
    let raw_row_orig = RawRowEntry::decode(
        raw_fix.bytes[raw_row_start..raw_row_start + RAW_ROW_INDEX_ENTRY_LEN].try_into()?,
    )?;
    let mut raw_slab = Vec::new();
    raw_slab.extend_from_slice(&u32::try_from(fake_zstd.len())?.to_be_bytes());
    raw_slab.extend_from_slice(fake_zstd);
    let raw_hdr = RawBlockSegmentHeader::new(RawBlockSegmentHeaderFields {
        network_tag: Network::ZcashMainnet.id(),
        segment_flags: 0,
        codec_id: RawBlockCodec::Zstd.id(),
        start_height: 40,
        block_count: 1,
        first_prev_hash_wire: encode_internal_block_hash(block.previous_block_hash()),
        last_block_hash_wire: encode_internal_block_hash(block.block_hash()),
        slab_offset: u64::try_from(RAW_HEADER_LEN)?,
        tx_table_offset: u64::try_from(RAW_HEADER_LEN + raw_slab.len())?,
        row_index_offset: u64::try_from(RAW_HEADER_LEN + raw_slab.len())?,
    })?;
    let raw_row_zstd = RawRowEntry {
        payload_sha256: Sha256::digest(fake_zstd).into(),
        tx_start_index: 0,
        tx_count: 0,
        ..raw_row_orig
    };
    let zstd_raw = finalize_segment(raw_hdr.encode(), &raw_slab, &[], &raw_row_zstd.encode());
    let raw_id = RawBlockSegmentIdentity {
        network: Network::ZcashMainnet,
        codec: RawBlockCodec::Zstd,
        start_height: block.height(),
        end_block: BlockId::new(block.height(), block.block_hash()),
        sha256: zstd_raw.trailer_sha256,
        index_sha256: zstd_raw.index_sha256,
    };
    let raw_total = u64::try_from(zstd_raw.bytes.len())?;
    let parsed_raw_hdr = RawBlockSegmentHeader::decode(&zstd_raw.header_bytes, &raw_id, raw_total)?;
    let raw_idx = SettledRawBlockSegmentIndex::decode_index_with_integrity(
        &zstd_raw.header_bytes,
        slice_byte_range(&zstd_raw.bytes, parsed_raw_hdr.index_and_trailer_range()?)?,
        &raw_id,
        raw_total,
        IndexPageIntegrity::PortablePageDigests,
    )?;
    let read_plan = raw_idx.plan_block_read(block.height())?;
    let verified_raw_rows = raw_idx.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        read_plan.row_index_byte_range().offset,
        slice_byte_range(&zstd_raw.bytes, read_plan.row_index_byte_range())?,
    ))?;
    let raw_outcome = raw_idx.verify_and_decode_block(
        &read_plan,
        verified_raw_rows,
        slice_byte_range(&zstd_raw.bytes, read_plan.slab_byte_range())?,
    );
    ensure!(matches!(
        raw_outcome,
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    Ok(())
}

fn decode_raw_index(
    fixture: &BuiltSegmentFixture,
    id: &RawBlockSegmentIdentity,
) -> Result<SettledRawBlockSegmentIndex> {
    let total = u64::try_from(fixture.bytes.len())?;
    let header = RawBlockSegmentHeader::decode(&fixture.header_bytes, id, total)?;
    Ok(SettledRawBlockSegmentIndex::decode_index_with_integrity(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?,
        id,
        total,
        IndexPageIntegrity::PortablePageDigests,
    )?)
}

fn decode_supplement_index(
    fixture: &BuiltSegmentFixture,
    id: &SupplementSegmentIdentity,
) -> Result<SettledSupplementSegmentIndex> {
    let total = u64::try_from(fixture.bytes.len())?;
    let header = SupplementSegmentHeader::decode(&fixture.header_bytes, id, total)?;
    Ok(SettledSupplementSegmentIndex::decode_index_with_integrity(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.indexes_and_trailer_range()?)?,
        id,
        total,
        IndexPageIntegrity::PortablePageDigests,
    )?)
}

fn decode_shielded_index(
    fixture: &BuiltSegmentFixture,
    id: &ShieldedSegmentIdentity,
) -> Result<SettledShieldedSegmentIndex> {
    let total = u64::try_from(fixture.bytes.len())?;
    let header = ShieldedSegmentHeader::decode(&fixture.header_bytes, id, total)?;
    Ok(SettledShieldedSegmentIndex::decode_index_with_integrity(
        &fixture.header_bytes,
        slice_byte_range(&fixture.bytes, header.index_and_trailer_range()?)?,
        id,
        total,
        IndexPageIntegrity::PortablePageDigests,
    )?)
}

#[test]
fn cross_segment_raw_block_slice_and_plan_mismatches_fail_closed() -> Result<()> {
    let block_a = make_shielded_and_transparent_block(50)?;
    let block_b = make_shielded_and_transparent_block(60)?;
    let (raw_fix_a, raw_id_a, raw_bytes_a) =
        build_uncompressed_raw_segment(Network::ZcashMainnet, std::slice::from_ref(&block_a))?;
    let (raw_fix_b, raw_id_b, _) =
        build_uncompressed_raw_segment(Network::ZcashMainnet, std::slice::from_ref(&block_b))?;
    let raw_table_a = decode_raw_index(&raw_fix_a, &raw_id_a)?;
    let raw_table_b = decode_raw_index(&raw_fix_b, &raw_id_b)?;
    let tx_plan_a = raw_table_a.plan_tx_read(block_a.height(), 0)?;
    let tx_plan_b = raw_table_b.plan_tx_read(block_b.height(), 0)?;
    let rows_a = raw_table_a.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        tx_plan_a.row_index_byte_range().offset,
        slice_byte_range(&raw_fix_a.bytes, tx_plan_a.row_index_byte_range())?,
    ))?;
    let txs_a = raw_table_a.authenticate_tx_table_slice(RawBlockTxTableSlice::new(
        tx_plan_a.tx_table_byte_range().offset,
        slice_byte_range(&raw_fix_a.bytes, tx_plan_a.tx_table_byte_range())?,
    ))?;
    let rows_b = raw_table_b.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        tx_plan_b.row_index_byte_range().offset,
        slice_byte_range(&raw_fix_b.bytes, tx_plan_b.row_index_byte_range())?,
    ))?;
    let txs_b = raw_table_b.authenticate_tx_table_slice(RawBlockTxTableSlice::new(
        tx_plan_b.tx_table_byte_range().offset,
        slice_byte_range(&raw_fix_b.bytes, tx_plan_b.tx_table_byte_range())?,
    ))?;
    let frame_a = slice_byte_range(&raw_fix_a.bytes, tx_plan_a.slab_byte_range())?;

    ensure!(matches!(
        raw_table_a.verify_and_decode_block(&tx_plan_a.block_plan(), rows_b, frame_a),
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        raw_table_a.verify_and_decode_block(&tx_plan_b.block_plan(), rows_a, frame_a),
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        raw_table_a.verify_and_decode_tx(&tx_plan_a, rows_a, txs_b, frame_a),
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        raw_table_a.verify_and_decode_tx_from_block(&tx_plan_a, &raw_bytes_a[0], txs_b),
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    ensure!(raw_table_a.row_validation_state(0) == Some(0));
    let rows_a_ok = raw_table_a.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        tx_plan_a.row_index_byte_range().offset,
        slice_byte_range(&raw_fix_a.bytes, tx_plan_a.row_index_byte_range())?,
    ))?;
    let txs_a_ok = raw_table_a.authenticate_tx_table_slice(RawBlockTxTableSlice::new(
        tx_plan_a.tx_table_byte_range().offset,
        slice_byte_range(&raw_fix_a.bytes, tx_plan_a.tx_table_byte_range())?,
    ))?;
    ensure!(
        raw_table_a.verify_and_decode_block(&tx_plan_a.block_plan(), rows_a_ok, frame_a)?
            == raw_bytes_a[0]
    );
    ensure!(
        raw_table_a.verify_and_decode_tx(&tx_plan_a, rows_a, txs_a, frame_a)?
            == raw_table_a.verify_and_decode_tx_from_block(
                &tx_plan_a,
                &raw_bytes_a[0],
                txs_a_ok
            )?
    );
    Ok(())
}

#[test]
fn cross_segment_supplement_slice_and_step_mismatches_fail_closed() -> Result<()> {
    let block_a = make_shielded_and_transparent_block(70)?;
    let block_b = make_shielded_and_transparent_block(80)?;
    let (sup_fix_a, sup_id_a) = build_uncompressed_supplement_segment(
        Network::ZcashMainnet,
        std::slice::from_ref(&block_a),
    )?;
    let (sup_fix_b, sup_id_b) = build_uncompressed_supplement_segment(
        Network::ZcashMainnet,
        std::slice::from_ref(&block_b),
    )?;
    let sup_table_a = decode_supplement_index(&sup_fix_a, &sup_id_a)?;
    let sup_table_b = decode_supplement_index(&sup_fix_b, &sup_id_b)?;
    let plan_a = sup_table_a.plan_block_range(block_a.height(), block_a.height())?;
    let plan_b = sup_table_b.plan_block_range(block_b.height(), block_b.height())?;
    let rows_a = sup_table_a.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        plan_a.row_index_range().offset,
        slice_byte_range(&sup_fix_a.bytes, plan_a.row_index_range())?,
    ))?;
    let rows_b = sup_table_b.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        plan_b.row_index_range().offset,
        slice_byte_range(&sup_fix_b.bytes, plan_b.row_index_range())?,
    ))?;
    let chunk_a = slice_byte_range(&sup_fix_a.bytes, plan_a.chunks()[0].compressed_range())?;
    ensure!(matches!(
        sup_table_a.verify_and_decode_chunk(&plan_a.chunks()[0], chunk_a, rows_b),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        sup_table_a.verify_and_decode_chunk(&plan_b.chunks()[0], chunk_a, rows_a),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        sup_table_a.decode_chunk_rows(&plan_a.chunks()[0], chunk_a, rows_b),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        sup_table_a.expected_envelope_from_slice(0, rows_b),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        zinder_segments::supplement::expected_envelope_from_slice(&sup_table_a.header(), 0, rows_b,),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(sup_table_a.row_validation_state(0) == Some(0));
    ensure!(
        sup_table_a
            .verify_and_decode_chunk(&plan_a.chunks()[0], chunk_a, rows_a)?
            .len()
            == 1
    );
    Ok(())
}

#[test]
fn cross_segment_shielded_slice_and_step_mismatches_fail_closed() -> Result<()> {
    let block_a = make_shielded_and_transparent_block(90)?;
    let block_b = make_shielded_and_transparent_block(100)?;
    let (sh_fix_a, sh_id_a) =
        build_shielded_segment(Network::ZcashMainnet, std::slice::from_ref(&block_a))?;
    let (sh_fix_b, sh_id_b) =
        build_shielded_segment(Network::ZcashMainnet, std::slice::from_ref(&block_b))?;
    let sh_table_a = decode_shielded_index(&sh_fix_a, &sh_id_a)?;
    let sh_table_b = decode_shielded_index(&sh_fix_b, &sh_id_b)?;
    let plan_a = sh_table_a.plan_block_range(
        BlockHeightRange::inclusive(block_a.height(), block_a.height()),
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;
    let plan_b = sh_table_b.plan_block_range(
        BlockHeightRange::inclusive(block_b.height(), block_b.height()),
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;
    let range_a = plan_a.needed_index_byte_range().context("idx A")?;
    let range_b = plan_b.needed_index_byte_range().context("idx B")?;
    let idx_a = sh_table_a.authenticate_index_slice(ShieldedIndexSlice::new(
        range_a.offset,
        slice_byte_range(&sh_fix_a.bytes, range_a)?,
    ))?;
    let idx_b = sh_table_b.authenticate_index_slice(ShieldedIndexSlice::new(
        range_b.offset,
        slice_byte_range(&sh_fix_b.bytes, range_b)?,
    ))?;
    let slab_range_a = plan_a.steps()[0].slab_byte_range().context("slab A")?;
    let slab_a = slice_byte_range(&sh_fix_a.bytes, slab_range_a)?.to_vec();
    ensure!(matches!(
        sh_table_a.verify_and_decode_slab(
            &plan_a.steps()[0],
            ShieldedFetchedSlab::new(Some(slab_a.clone()), Some(idx_b)),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            HeightOrder::Ascending,
        ),
        Err(SettledShieldedSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        sh_table_a.verify_and_decode_slab(
            &plan_b.steps()[0],
            ShieldedFetchedSlab::new(Some(slab_a.clone()), Some(idx_a)),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            HeightOrder::Ascending,
        ),
        Err(SettledShieldedSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        sh_table_a.decode_block_hash_from_verified_slice(block_a.height(), idx_b),
        Err(SettledShieldedSegmentError::InvalidFormat(_))
    ));
    ensure!(
        sh_table_a.decode_block_hash_from_verified_slice(block_a.height(), idx_a)?
            == block_a.block_hash()
    );
    sh_table_a.mark_step_invalid(&plan_b.steps()[0]);
    sh_table_a.block_hash_byte_range(block_a.height())?;
    ensure!(
        sh_table_a
            .verify_and_decode_slab(
                &plan_a.steps()[0],
                ShieldedFetchedSlab::new(Some(slab_a), Some(idx_a)),
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
                HeightOrder::Ascending,
            )?
            .len()
            == 1
    );
    Ok(())
}

#[test]
fn row_lookup_overflow_and_partial_chunk_bounds_fail_closed() -> Result<()> {
    ensure!(matches!(
        zinder_segments::raw_block::index::raw_row_index_slice_at(&[], usize::MAX),
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    let b1 = make_shielded_and_transparent_block(1)?;
    let b2 = make_shielded_and_transparent_block(2)?;
    let b3 = make_shielded_and_transparent_block(3)?;
    let (sup_fix, sup_id) =
        build_uncompressed_supplement_segment(Network::ZcashMainnet, &[b1, b2, b3])?;
    let sup_idx = decode_supplement_index(&sup_fix, &sup_id)?;
    ensure!(matches!(
        sup_idx.chunk_index_for_row(3),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(matches!(
        sup_idx.ensure_row_not_invalid(3),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn catalog_rejects_disagreeing_companion_prev_hashes_and_bad_chunk_layouts() -> Result<()> {
    let (catalog, _) = build_two_entry_catalog(Network::ZcashMainnet)?;
    ensure!(
        catalog
            .raw_block_entry_for_height(BlockHeight::new(2))
            .is_some_and(|entry| entry.start_height == BlockHeight::new(2)
                && entry.end_block.height == BlockHeight::new(3))
    );
    let mut bad_companion = catalog.clone();
    bad_companion.entries[0]
        .supplement
        .as_mut()
        .context("supplement missing")?
        .first_prev_hash = Some(det_block_hash(9999));
    ensure!(matches!(
        bad_companion.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut truncated_raw = catalog.clone();
    truncated_raw.raw_block_entries.pop();
    ensure!(matches!(
        truncated_raw.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut bad_raw_prev = catalog.clone();
    bad_raw_prev.raw_block_entries[1].raw_block.first_prev_hash = Some(det_block_hash(7777));
    ensure!(matches!(
        bad_raw_prev.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut bad_next = catalog.clone();
    bad_next.entries[1].shielded.first_prev_hash = None;
    let mut sup2 = bad_next.entries[0].supplement.clone().context("sup1")?;
    sup2.start_height = bad_next.entries[1].start_height;
    sup2.end_block = bad_next.entries[1].end_block;
    sup2.first_prev_hash = Some(det_block_hash(8888));
    bad_next.entries[1].supplement = Some(sup2);
    ensure!(matches!(
        bad_next.validate(),
        Err(SegmentCatalogError::ChainLinkage(_))
    ));

    let mut bad_chunks = catalog.entries[0].supplement.clone().context("sup")?;
    bad_chunks.chunk_blocks = Some(65_535);
    ensure!(matches!(
        bad_chunks.validate(),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));

    let mut bad_sec_table = catalog.entries[0].supplement.clone().context("sup")?;
    bad_sec_table
        .offsets
        .secondary_table_range
        .as_mut()
        .context("sec table")?
        .len += 1;
    bad_sec_table.offsets.index_range.offset += 1;
    bad_sec_table.offsets.trailer_range.offset += 1;
    bad_sec_table.offsets.total_bytes += 1;
    bad_sec_table.byte_len += 1;
    ensure!(matches!(
        bad_sec_table.validate(),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));

    let mut bad_raw = catalog.raw_block_entries[0].raw_block.clone();
    bad_raw
        .offsets
        .secondary_table_range
        .as_mut()
        .context("raw sec")?
        .len += 1;
    bad_raw.offsets.index_range.offset += 1;
    bad_raw.offsets.trailer_range.offset += 1;
    bad_raw.offsets.total_bytes += 1;
    bad_raw.byte_len += 1;
    ensure!(matches!(
        bad_raw.validate(),
        Err(SegmentCatalogError::InvalidFormat(_))
    ));
    Ok(())
}

#[test]
fn wrong_page_coverage_does_not_latch_row_invalid_across_all_readers() -> Result<()> {
    let blocks: Vec<CompactBlock> = (1_u32..=65)
        .map(make_shielded_and_transparent_block)
        .collect::<Result<_>>()?;
    let h1 = BlockHeight::new(1);
    let h65 = BlockHeight::new(65);
    assert_raw_wrong_page_non_latching(&blocks, h1, h65)?;
    assert_supplement_wrong_page_non_latching(&blocks, h1, h65)?;
    assert_shielded_wrong_page_non_latching(&blocks, h1, h65)
}

fn assert_raw_wrong_page_non_latching(
    blocks: &[CompactBlock],
    h1: BlockHeight,
    h65: BlockHeight,
) -> Result<()> {
    let (raw_fix, raw_id, raw_bytes) =
        build_uncompressed_raw_segment(Network::ZcashMainnet, blocks)?;
    let raw_table = decode_raw_index(&raw_fix, &raw_id)?;
    let plan_first = raw_table.plan_block_read(h1)?;
    let plan_last = raw_table.plan_tx_read(h65, 0)?;
    let first_page_rows = raw_table.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        plan_first.row_index_byte_range().offset,
        slice_byte_range(&raw_fix.bytes, plan_first.row_index_byte_range())?,
    ))?;
    let second_page_rows = raw_table.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        plan_last.row_index_byte_range().offset,
        slice_byte_range(&raw_fix.bytes, plan_last.row_index_byte_range())?,
    ))?;
    let frame_first = slice_byte_range(&raw_fix.bytes, plan_first.slab_byte_range())?;
    ensure!(matches!(
        raw_table.verify_and_decode_block(&plan_first, second_page_rows, frame_first),
        Err(SettledRawBlockSegmentError::InvalidFormat(_))
    ));
    ensure!(raw_table.row_validation_state(0) == Some(0));
    ensure!(
        raw_table.verify_and_decode_block(&plan_first, first_page_rows, frame_first)?
            == raw_bytes[0]
    );
    Ok(())
}

fn assert_supplement_wrong_page_non_latching(
    blocks: &[CompactBlock],
    h1: BlockHeight,
    h65: BlockHeight,
) -> Result<()> {
    let (sup_fix, sup_id) = build_uncompressed_supplement_segment(Network::ZcashMainnet, blocks)?;
    let sup_table = decode_supplement_index(&sup_fix, &sup_id)?;
    let plan_first = sup_table.plan_block_range(h1, h1)?;
    let page_last_range = sup_table.block_hash_byte_range(h65)?;
    let first_page_rows = sup_table.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        plan_first.row_index_range().offset,
        slice_byte_range(&sup_fix.bytes, plan_first.row_index_range())?,
    ))?;
    let second_page_rows = sup_table.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        page_last_range.offset,
        slice_byte_range(&sup_fix.bytes, page_last_range)?,
    ))?;
    let chunk_first = slice_byte_range(&sup_fix.bytes, plan_first.chunks()[0].compressed_range())?;
    ensure!(matches!(
        sup_table.verify_and_decode_chunk(&plan_first.chunks()[0], chunk_first, second_page_rows),
        Err(SettledSupplementSegmentError::InvalidFormat(_))
    ));
    ensure!(sup_table.row_validation_state(0) == Some(0));
    ensure!(
        sup_table
            .verify_and_decode_chunk(&plan_first.chunks()[0], chunk_first, first_page_rows)?
            .len()
            == 1
    );
    Ok(())
}

fn assert_shielded_wrong_page_non_latching(
    blocks: &[CompactBlock],
    h1: BlockHeight,
    h65: BlockHeight,
) -> Result<()> {
    let (sh_fix, sh_id) = build_shielded_segment(Network::ZcashMainnet, blocks)?;
    let sh_table = decode_shielded_index(&sh_fix, &sh_id)?;
    let plan_first = sh_table.plan_block_range(
        BlockHeightRange::inclusive(h1, h1),
        ShieldedProjectionSelection::DEFAULT_SHIELDED,
    )?;
    let first_idx_range = plan_first.needed_index_byte_range().context("idx 0")?;
    let second_idx_range = sh_table.block_hash_byte_range(h65)?;
    let first_idx_slice = sh_table.authenticate_index_slice(ShieldedIndexSlice::new(
        first_idx_range.offset,
        slice_byte_range(&sh_fix.bytes, first_idx_range)?,
    ))?;
    let second_idx_slice = sh_table.authenticate_index_slice(ShieldedIndexSlice::new(
        second_idx_range.offset,
        slice_byte_range(&sh_fix.bytes, second_idx_range)?,
    ))?;
    let slab_first = slice_byte_range(
        &sh_fix.bytes,
        plan_first.steps()[0].slab_byte_range().context("slab 0")?,
    )?;
    ensure!(matches!(
        sh_table.verify_and_decode_slab(
            &plan_first.steps()[0],
            ShieldedFetchedSlab::new(Some(slab_first.to_vec()), Some(second_idx_slice)),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            HeightOrder::Ascending,
        ),
        Err(SettledShieldedSegmentError::InvalidFormat(_))
    ));
    ensure!(
        sh_table
            .verify_and_decode_slab(
                &plan_first.steps()[0],
                ShieldedFetchedSlab::new(Some(slab_first.to_vec()), Some(first_idx_slice)),
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
                HeightOrder::Ascending,
            )?
            .len()
            == 1
    );
    Ok(())
}

#[test]
fn splice_chunk_rows_ordered_rejects_mismatched_range_and_payloads() -> Result<()> {
    let block = make_shielded_and_transparent_block(1)?;
    let (sup_fix, sup_id) =
        build_uncompressed_supplement_segment(Network::ZcashMainnet, std::slice::from_ref(&block))?;
    let sup_table = decode_supplement_index(&sup_fix, &sup_id)?;
    let plan = sup_table.plan_block_range(block.height(), block.height())?;
    let rows = sup_table.authenticate_row_index_slice(SupplementRowIndexSlice::new(
        plan.row_index_range().offset,
        slice_byte_range(&sup_fix.bytes, plan.row_index_range())?,
    ))?;
    let header = sup_table.header();
    let payloads: Vec<Vec<u8>> = Vec::new();
    let mut scratch = SpliceScratch::default();

    for (row_range, first_row) in [
        (std::ops::Range { start: 2, end: 1 }, 0),
        (0..1, 1),
        (0..1, 0),
    ] {
        let outcome = splice_chunk_rows_ordered(
            SpliceChunkRowsParams {
                header: &header,
                verified_rows: rows,
                row_range,
                first_row,
                shielded_payloads: &payloads,
                decoded_chunk: None,
                selection: CompactBlockSpliceSelection::DEFAULT_SHIELDED,
                order: HeightOrder::Ascending,
            },
            &mut scratch,
            &mut |_| Ok(()),
        );
        ensure!(matches!(
            outcome,
            Err(SettledSupplementSegmentError::InvalidFormat(_))
        ));
    }
    Ok(())
}

fn pinned_shielded(
    fixture: &BuiltSegmentFixture,
    identity: ShieldedSegmentIdentity,
) -> PinnedShieldedSegment {
    PinnedShieldedSegment {
        content_sha256: Sha256::digest(&fixture.bytes).into(),
        byte_len: fixture.bytes.len() as u64,
        identity,
    }
}

fn admit_http_index(
    segment: &ShieldedHttpSegment,
    fixture: &BuiltSegmentFixture,
) -> Result<ShieldedHttpPayload> {
    let request = segment.index_request();
    let header = slice_byte_range(&fixture.bytes, request.header.bytes())?;
    let tail = slice_byte_range(&fixture.bytes, request.index_and_trailer.bytes())?;
    Ok(segment.verify_index(header, tail.to_vec())?)
}

#[test]
fn http_ranges_across_segments_preserve_default_get_block_range_bytes() -> Result<()> {
    let blocks = (1..=4_800)
        .map(make_shielded_and_transparent_block)
        .collect::<Result<Vec<_>>>()?;
    let (left, left_id) = build_shielded_segment(Network::ZcashMainnet, &blocks[..2_400])?;
    let (right, right_id) = build_shielded_segment(Network::ZcashMainnet, &blocks[2_400..])?;
    let pins = [
        pinned_shielded(&right, right_id),
        pinned_shielded(&left, left_id),
    ];
    let target = BlockHeightRange::inclusive(BlockHeight::new(73), BlockHeight::new(4_747));
    let plans = plan_http_range(
        "https://SEGMENTS.example.org/pool/",
        "schema v2/mainnet",
        &pins,
        target,
    )?;
    assert_eq!(plans.len(), 2);
    assert_eq!(plans[0].heights().start, target.start);
    assert_eq!(plans[1].heights().end, target.end);

    let mut expected = blocks[72..4_747].iter();
    for (segment, fixture) in plans.iter().zip([left, right]) {
        let digest = hex::encode(Sha256::digest(&fixture.bytes));
        assert_eq!(
            segment.url(),
            format!(
                "https://segments.example.org/pool/schema%20v2/mainnet/{}/{digest}.zseg",
                &digest[..2]
            )
        );
        let request = segment.index_request();
        assert_eq!(request.header.range_header(), "bytes=0-127");
        assert_eq!(request.index_sha256, fixture.index_sha256);
        let tail = request.index_and_trailer.bytes();
        assert_eq!(tail.len, 2_400 * SHIELDED_ROW_INDEX_ENTRY_LEN + 32);
        assert_eq!(
            request.index_and_trailer.range_header(),
            format!("bytes={}-{}", tail.offset, fixture.bytes.len() - 1)
        );

        let payload = admit_http_index(segment, &fixture)?;
        let slabs = payload.slabs_from(0)?;
        assert!(slabs.len() > 1);
        for (ordinal, slab) in slabs.iter().enumerate() {
            let bytes = slab.range.bytes();
            let end = bytes.end().context("slab end")?;
            assert!(end <= tail.offset);
            assert_eq!(
                slab.range.range_header(),
                format!("bytes={}-{}", bytes.offset, end - 1)
            );
            let decoded =
                payload.verify_slab(ordinal, slice_byte_range(&fixture.bytes, bytes)?.to_vec())?;
            assert_eq!(decoded.len(), slab.proofs.len());
            for (encoded, proof) in decoded.into_iter().zip(&slab.proofs) {
                let block = expected.next().context("unexpected block")?;
                let wire = encode_default_shielded_block_with_options(block, false)?.payload;
                assert_eq!(proof.height, block.height());
                assert_eq!(proof.sha256, <[u8; 32]>::from(Sha256::digest(&wire)));
                assert_eq!(slice_byte_range(&fixture.bytes, proof.payload)?, wire);
                assert_eq!(encoded.payload().as_ref(), wire);
            }
        }
    }
    assert!(expected.next().is_none());
    Ok(())
}

#[test]
fn http_ranges_resume_after_truncation_or_corruption() -> Result<()> {
    let blocks = (1..=3_000)
        .map(make_shielded_and_transparent_block)
        .collect::<Result<Vec<_>>>()?;
    let (fixture, identity) = build_shielded_segment(Network::ZcashMainnet, &blocks)?;
    let target = BlockHeightRange::inclusive(identity.start_height, identity.end_block.height);
    let plans = plan_http_range(
        "https://segments.example.org",
        "",
        &[pinned_shielded(&fixture, identity)],
        target,
    )?;
    let segment = plans.first().context("missing segment")?;
    let admitted = admit_http_index(segment, &fixture)?;
    let slabs = admitted.slabs_from(0)?;
    assert!(slabs.len() > 1);
    let read = |ordinal: usize| -> Result<Vec<u8>> {
        Ok(slice_byte_range(&fixture.bytes, slabs[ordinal].range.bytes())?.to_vec())
    };
    let first = admitted.verify_slab(0, read(0)?)?;
    assert_eq!(first.len(), slabs[0].proofs.len());
    let saved_next = 1;

    let resumed = admit_http_index(segment, &fixture)?;
    assert_eq!(resumed.slabs_from(saved_next)?, &slabs[saved_next..]);
    let mut corrupt = read(saved_next)?;
    corrupt[5] ^= 1;
    assert!(matches!(
        resumed.verify_slab(saved_next, corrupt),
        Err(ShieldedHttpRangeError::Segment(
            SettledShieldedSegmentError::PayloadIntegrity(_)
        ))
    ));
    let mut truncated = read(saved_next)?;
    truncated.pop();
    assert!(resumed.verify_slab(saved_next, truncated).is_err());
    let mut mismatched = read(saved_next)?;
    let foreign = read(0)?;
    let mismatch_len = mismatched.len().min(foreign.len());
    mismatched[..mismatch_len].copy_from_slice(&foreign[..mismatch_len]);
    assert!(resumed.verify_slab(saved_next, mismatched).is_err());
    for (ordinal, slab) in slabs.iter().enumerate().skip(saved_next) {
        assert_eq!(
            resumed.verify_slab(ordinal, read(ordinal)?)?.len(),
            slab.proofs.len()
        );
    }
    assert_eq!(resumed.slabs_from(slabs.len())?, []);
    assert!(resumed.verify_slab(slabs.len(), Vec::new()).is_err());
    Ok(())
}

#[test]
fn http_ranges_reject_invalid_index_coverage_and_location() -> Result<()> {
    let blocks = (1..=4)
        .map(make_shielded_and_transparent_block)
        .collect::<Result<Vec<_>>>()?;
    let (fixture, identity) = build_shielded_segment(Network::ZcashMainnet, &blocks[..2])?;
    let (next_fixture, next_identity) =
        build_shielded_segment(Network::ZcashMainnet, &blocks[2..])?;
    let pin = pinned_shielded(&fixture, identity);
    let next = pinned_shielded(&next_fixture, next_identity);
    let target = BlockHeightRange::inclusive(identity.start_height, identity.end_block.height);
    let base = "https://segments.example.org";
    let plans = plan_http_range(base, "", &[pin], target)?;
    let segment = &plans[0];
    let request = segment.index_request();
    let tail = slice_byte_range(&fixture.bytes, request.index_and_trailer.bytes())?;
    let mut corrupt = tail.to_vec();
    corrupt[31] ^= 1;
    assert!(
        segment
            .verify_index(&fixture.header_bytes, corrupt)
            .is_err()
    );
    assert!(
        segment
            .verify_index(&fixture.header_bytes, tail[..tail.len() - 1].to_vec())
            .is_err()
    );
    assert!(
        segment
            .verify_index(&fixture.header_bytes[..127], tail.to_vec())
            .is_err()
    );
    let mut corrupt_header = fixture.header_bytes;
    corrupt_header[32] ^= 1;
    assert!(
        segment
            .verify_index(&corrupt_header, tail.to_vec())
            .is_err()
    );

    let too_short = PinnedShieldedSegment {
        byte_len: 128,
        ..pin
    };
    assert!(plan_http_range(base, "", &[too_short], target).is_err());
    assert!(plan_http_range(base, "", &[pin, pin], target).is_err());
    let both = BlockHeightRange::inclusive(target.start, next_identity.end_block.height);
    assert!(plan_http_range(base, "", &[next], both).is_err());

    let wrong_end = ShieldedSegmentIdentity {
        end_block: BlockId::new(identity.end_block.height, det_block_hash(99)),
        ..identity
    };
    let mismatched = PinnedShieldedSegment {
        identity: wrong_end,
        ..pin
    };
    let plans = plan_http_range(base, "", &[mismatched, next], both)?;
    assert!(admit_http_index(&plans[1], &next_fixture).is_err());

    for location in [
        "http://segments.example.org",
        "https://",
        "https://a@b",
        "https://a/path?query",
        "https://a/../b",
        "https://a:0",
    ] {
        assert!(matches!(
            plan_http_range(location, "", &[pin], target),
            Err(ShieldedHttpRangeError::InvalidLocation)
        ));
    }
    assert!(plan_http_range(base, "a/../b", &[pin], target).is_err());
    Ok(())
}
