//! Read-only `PostgreSQL` chunk reader for long-range compact-block streaming.
//!
//! Each chunk runs in its own short `REPEATABLE READ READ ONLY` transaction,
//! the shape a transaction-mode pooler can multiplex. Settled heights are
//! rebuilt from the `ZSHRNG02` shielded and `ZSTSUP01` supplement segment
//! blobs with positioned reads, coalesced to one read per segment section;
//! heights above the settled tip come from `canonical_live_tail`.

use std::collections::HashMap;
use std::sync::Arc;

use tokio_postgres::types::Type;
use tokio_postgres::{Client, IsolationLevel, Transaction};
use zinder_core::wire::decode_internal_block_hash;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlockArtifact, Network,
};
use zinder_store::{
    BlockSupplementRecord, ByteRange, HeightOrder, SettledShieldedSegmentIndex,
    SettledSupplementSegmentIndex, ShieldedFetchedSlab, ShieldedIndexSlice,
    ShieldedProjectionSelection, ShieldedSegmentHeader, ShieldedSegmentIdentity,
    SupplementRowIndexSlice, SupplementSegmentHeader, SupplementSegmentIdentity,
    decode_compact_block_artifact, reconstruct_compact_block_artifact,
};

use crate::error::BenchError;
use crate::range_streaming::{RangeChunk, RangeChunkReader};

use super::database::{
    PostgresConnection, candidate_error, connect_postgres, i64_to_u32, postgres_error, u32_to_i64,
};
use super::reader::{
    SEGMENT_DESCRIPTOR_COLUMNS, SEGMENT_HEADER_LEN, SegmentCatalogRow, SegmentRowDescriptor,
    parse_segment_catalog_row, read_segment_slice,
};
use super::schema::validate_schema_name;
use super::segment_blob_store::SegmentBlobStore;

/// One reader connection that streams compact-block chunks from a schema.
pub struct PostgresRangeChunkReader {
    connection: PostgresConnection,
    schema_name: String,
    network: Network,
    segment_span_blocks: u32,
    segment_blob_store: Arc<dyn SegmentBlobStore>,
}

#[derive(Clone, Copy)]
struct ChunkReadContext<'a> {
    schema: &'a str,
    network: Network,
    segment_span_blocks: u32,
    store: &'a Arc<dyn SegmentBlobStore>,
}

struct SettledSectionWork {
    shielded_desc: SegmentRowDescriptor,
    supplement_desc: SegmentRowDescriptor,
    end_block: BlockId,
    section: BlockHeightRange,
}

struct CoalescedSlice {
    offset: u64,
    bytes: Vec<u8>,
}

impl PostgresRangeChunkReader {
    /// Connects one reader and reads the schema's settled segment span;
    /// settled bytes come from the blobs `segment_blob_store` holds.
    pub async fn connect(
        database_url: &str,
        schema_name: &str,
        network: Network,
        segment_blob_store: Arc<dyn SegmentBlobStore>,
    ) -> Result<Self, BenchError> {
        let schema = validate_schema_name(schema_name)?;
        let connection =
            connect_postgres(database_url, "connecting range streaming reader").await?;
        let span: i64 = connection
            .client
            .query_typed_one(
                &format!("SELECT settled_segment_blocks FROM {schema}.schema_meta WHERE singleton"),
                &[],
            )
            .await
            .map_err(|err| postgres_error("reading settled segment span", &err))?
            .get(0);
        Ok(Self {
            connection,
            schema_name: schema.to_owned(),
            network,
            segment_span_blocks: i64_to_u32(span, "settled_segment_blocks")?.max(1),
            segment_blob_store,
        })
    }
}

impl RangeChunkReader for PostgresRangeChunkReader {
    async fn read_chunk(&mut self, range: BlockHeightRange) -> Result<RangeChunk, BenchError> {
        let context = ChunkReadContext {
            schema: &self.schema_name,
            network: self.network,
            segment_span_blocks: self.segment_span_blocks,
            store: &self.segment_blob_store,
        };
        read_chunk_in_snapshot(&mut self.connection.client, context, range).await
    }
}

async fn read_chunk_in_snapshot(
    client: &mut Client,
    context: ChunkReadContext<'_>,
    range: BlockHeightRange,
) -> Result<RangeChunk, BenchError> {
    let txn = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(|err| postgres_error("starting range streaming transaction", &err))?;
    let settled_tip: Option<i64> = txn
        .query_typed_one(
            &format!(
                "SELECT settled_tip_height FROM {}.schema_meta WHERE singleton",
                context.schema
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading settled tip for range streaming", &err))?
        .get(0);
    let settled_tip = settled_tip
        .map(|height| i64_to_u32(height, "settled_tip_height").map(BlockHeight::new))
        .transpose()?;
    let mut chunk = RangeChunk {
        blocks: Vec::new(),
        fetched_bytes: 0,
    };
    if let Some(settled) = settled_tip.filter(|tip| *tip >= range.start) {
        let settled_range = BlockHeightRange::inclusive(range.start, range.end.min(settled));
        read_settled_range(&txn, context, settled_range, &mut chunk).await?;
    }
    let tail_start = settled_tip
        .and_then(BlockHeight::next)
        .map_or(range.start, |first_tail| first_tail.max(range.start));
    if tail_start <= range.end {
        let tail_range = BlockHeightRange::inclusive(tail_start, range.end);
        read_live_tail_range(&txn, context.schema, tail_range, &mut chunk).await?;
    }
    txn.commit()
        .await
        .map_err(|err| postgres_error("committing range streaming transaction", &err))?;
    Ok(chunk)
}

async fn read_settled_range(
    txn: &Transaction<'_>,
    context: ChunkReadContext<'_>,
    range: BlockHeightRange,
    chunk: &mut RangeChunk,
) -> Result<(), BenchError> {
    let shielded = segment_descriptors(txn, context, "shielded", range).await?;
    let supplements = segment_descriptors(txn, context, "supplement", range).await?;
    if shielded.len() != supplements.len() {
        return Err(candidate_error(
            "shielded and supplement segments covering a streamed chunk differ",
        ));
    }
    let end_hashes = segment_end_hashes(txn, context.schema, &shielded).await?;
    let mut work = Vec::with_capacity(shielded.len());
    for (shielded_desc, supplement_desc) in shielded.into_iter().zip(supplements) {
        if (shielded_desc.start_height, shielded_desc.end_height)
            != (supplement_desc.start_height, supplement_desc.end_height)
        {
            return Err(candidate_error(
                "shielded and supplement segment bounds differ inside a streamed chunk",
            ));
        }
        let end_hash = end_hashes
            .get(&shielded_desc.end_height.value())
            .copied()
            .ok_or_else(|| candidate_error("settled segment end block header is missing"))?;
        let end_block = BlockId::new(shielded_desc.end_height, end_hash);
        let section = BlockHeightRange::inclusive(
            range.start.max(shielded_desc.start_height),
            range.end.min(shielded_desc.end_height),
        );
        work.push(SettledSectionWork {
            shielded_desc,
            supplement_desc,
            end_block,
            section,
        });
    }
    let store = Arc::clone(context.store);
    let network = context.network;
    let (blocks, fetched_bytes) =
        tokio::task::spawn_blocking(move || decode_settled_sections(store.as_ref(), network, work))
            .await
            .map_err(|err| candidate_error(format!("settled blob reader task failed: {err}")))??;
    chunk.fetched_bytes = chunk.fetched_bytes.saturating_add(fetched_bytes);
    chunk.blocks.extend(blocks);
    Ok(())
}

fn decode_settled_sections(
    store: &dyn SegmentBlobStore,
    network: Network,
    sections: Vec<SettledSectionWork>,
) -> Result<(Vec<CompactBlockArtifact>, u64), BenchError> {
    let header_bytes = u64::try_from(SEGMENT_HEADER_LEN.saturating_mul(2)).unwrap_or(u64::MAX);
    let mut fetched_bytes = 0_u64;
    let mut blocks = Vec::new();
    for entry in sections {
        fetched_bytes = fetched_bytes.saturating_add(header_bytes);
        let payloads = read_shielded_payloads(
            store,
            network,
            (&entry.shielded_desc, entry.end_block),
            entry.section,
            &mut fetched_bytes,
        )?;
        let records = read_supplement_records(
            store,
            network,
            (&entry.supplement_desc, entry.end_block),
            entry.section,
            &mut fetched_bytes,
        )?;
        if payloads.len() != records.len() {
            return Err(candidate_error(
                "shielded and supplement block counts differ for a streamed section",
            ));
        }
        for (payload, record) in payloads.iter().zip(&records) {
            let block = reconstruct_compact_block_artifact(payload, record).map_err(|err| {
                candidate_error(format!("streamed compact block reconstruction: {err}"))
            })?;
            blocks.push(block);
        }
    }
    Ok((blocks, fetched_bytes))
}

async fn segment_descriptors(
    txn: &Transaction<'_>,
    context: ChunkReadContext<'_>,
    segment_kind: &str,
    range: BlockHeightRange,
) -> Result<Vec<SegmentRowDescriptor>, BenchError> {
    // Every sealed segment spans at most `settled_segment_blocks` heights, so
    // the start-height bound keeps the lookup an index range scan.
    let earliest_start = range
        .start
        .value()
        .saturating_sub(context.segment_span_blocks - 1);
    let earliest_pg = u32_to_i64(earliest_start);
    let range_end_pg = u32_to_i64(range.end.value());
    let range_start_pg = u32_to_i64(range.start.value());
    let rows = txn
        .query_typed(
            &format!(
                r"
SELECT {SEGMENT_DESCRIPTOR_COLUMNS}
FROM {}.canonical_settled_segment
WHERE segment_kind = $1
  AND start_height BETWEEN $2 AND $3
  AND end_height >= $4
ORDER BY start_height ASC
",
                context.schema
            ),
            &[
                (&segment_kind, Type::TEXT),
                (&earliest_pg, Type::INT8),
                (&range_end_pg, Type::INT8),
                (&range_start_pg, Type::INT8),
            ],
        )
        .await
        .map_err(|err| postgres_error("listing settled segments for a streamed chunk", &err))?;
    let catalog_rows = rows
        .iter()
        .map(parse_segment_catalog_row)
        .collect::<Result<Vec<SegmentCatalogRow>, BenchError>>()?;
    let store = Arc::clone(context.store);
    tokio::task::spawn_blocking(move || {
        catalog_rows
            .into_iter()
            .map(|row| row.load_descriptor(store.as_ref()))
            .collect()
    })
    .await
    .map_err(|err| candidate_error(format!("segment descriptor reader task failed: {err}")))?
}

async fn segment_end_hashes(
    txn: &Transaction<'_>,
    schema: &str,
    descriptors: &[SegmentRowDescriptor],
) -> Result<HashMap<u32, BlockHash>, BenchError> {
    let heights: Vec<i64> = descriptors
        .iter()
        .map(|desc| u32_to_i64(desc.end_height.value()))
        .collect();
    let rows = txn
        .query_typed(
            &format!("SELECT height, block_hash FROM {schema}.block_header WHERE height = ANY($1)"),
            &[(&heights, Type::INT8_ARRAY)],
        )
        .await
        .map_err(|err| postgres_error("reading settled segment end hashes", &err))?;
    let mut hashes = HashMap::with_capacity(rows.len());
    for row in rows {
        let height = i64_to_u32(row.get(0), "block_header.height")?;
        let hash = decode_internal_block_hash(row.get::<_, &[u8]>(1))
            .map_err(|err| candidate_error(format!("invalid segment end block hash: {err}")))?;
        hashes.insert(height, hash);
    }
    Ok(hashes)
}

fn read_shielded_payloads(
    store: &dyn SegmentBlobStore,
    network: Network,
    (desc, end_block): (&SegmentRowDescriptor, BlockId),
    section: BlockHeightRange,
    fetched_bytes: &mut u64,
) -> Result<Vec<Vec<u8>>, BenchError> {
    let expected = ShieldedSegmentIdentity {
        network,
        artifact_schema_version: desc.artifact_schema_version,
        start_height: desc.start_height,
        end_block,
        sha256: desc.segment_sha256,
        index_sha256: desc.index_sha256,
        fs_verity_sha256: None,
    };
    let header =
        ShieldedSegmentHeader::decode(&desc.header_bytes, &expected, desc.segment_byte_len)
            .map_err(|err| candidate_error(format!("streamed shielded header: {err}")))?;
    let index_range = header
        .index_and_trailer_range()
        .map_err(|err| candidate_error(format!("streamed shielded index range: {err}")))?;
    let index_bytes = fetch_counted(store, desc, index_range, fetched_bytes)?;
    let index = SettledShieldedSegmentIndex::decode_index(
        &desc.header_bytes,
        &index_bytes,
        &expected,
        desc.segment_byte_len,
        false,
    )
    .map_err(|err| candidate_error(format!("streamed shielded index: {err}")))?;
    // Reconstruction takes each fee from the supplement, so a fee wider than
    // the lightwalletd `u32` field is readable here, as it is for RocksDB.
    let plan = index
        .plan_block_range_with_wire_fee_check(
            section,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            false,
        )
        .map_err(|err| candidate_error(format!("streamed shielded plan: {err}")))?;
    let verified_index_bytes = match plan.needed_index_byte_range() {
        Some(range) => Some((
            range.offset,
            fetch_counted(store, desc, range, fetched_bytes)?,
        )),
        None => None,
    };
    let verified_index = verified_index_bytes
        .as_ref()
        .map(|(offset, bytes)| {
            index.authenticate_index_slice(ShieldedIndexSlice::new(*offset, bytes))
        })
        .transpose()
        .map_err(|err| candidate_error(format!("streamed shielded index slice: {err}")))?;
    let slab_ranges: Vec<ByteRange> = plan
        .steps()
        .iter()
        .filter_map(zinder_store::ShieldedReadStep::slab_byte_range)
        .collect();
    let slabs = fetch_coalesced(store, desc, &slab_ranges, fetched_bytes)?;
    let mut payloads = Vec::with_capacity(plan.block_count());
    for step in plan.steps() {
        let slab = step
            .slab_byte_range()
            .map(|range| slabs.slice(range).map(<[u8]>::to_vec))
            .transpose()?;
        let decoded = index
            .verify_and_decode_slab(
                step,
                ShieldedFetchedSlab::new(slab, verified_index),
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
                HeightOrder::Ascending,
            )
            .map_err(|err| candidate_error(format!("streamed shielded slab: {err}")))?;
        payloads.extend(decoded.iter().map(|block| block.payload().to_vec()));
    }
    Ok(payloads)
}

fn read_supplement_records(
    store: &dyn SegmentBlobStore,
    network: Network,
    (desc, end_block): (&SegmentRowDescriptor, BlockId),
    section: BlockHeightRange,
    fetched_bytes: &mut u64,
) -> Result<Vec<BlockSupplementRecord>, BenchError> {
    let expected = SupplementSegmentIdentity {
        network,
        artifact_schema_version: desc.artifact_schema_version,
        start_height: desc.start_height,
        end_block,
        sha256: desc.segment_sha256,
        index_sha256: desc.index_sha256,
        fs_verity_sha256: None,
    };
    let header =
        SupplementSegmentHeader::decode(&desc.header_bytes, &expected, desc.segment_byte_len)
            .map_err(|err| candidate_error(format!("streamed supplement header: {err}")))?;
    let index_range = header
        .indexes_and_trailer_range()
        .map_err(|err| candidate_error(format!("streamed supplement index range: {err}")))?;
    let index_bytes = fetch_counted(store, desc, index_range, fetched_bytes)?;
    let index = SettledSupplementSegmentIndex::decode_index(
        &desc.header_bytes,
        &index_bytes,
        &expected,
        desc.segment_byte_len,
        false,
    )
    .map_err(|err| candidate_error(format!("streamed supplement index: {err}")))?;
    let plan = index
        .plan_block_range(section.start, section.end)
        .map_err(|err| candidate_error(format!("streamed supplement plan: {err}")))?;
    let rows_range = plan.row_index_range();
    let rows_bytes = fetch_counted(store, desc, rows_range, fetched_bytes)?;
    let verified_rows = index
        .authenticate_row_index_slice(SupplementRowIndexSlice::new(rows_range.offset, &rows_bytes))
        .map_err(|err| candidate_error(format!("streamed supplement rows: {err}")))?;
    let chunk_ranges: Vec<ByteRange> = plan
        .chunks()
        .iter()
        .map(zinder_store::SupplementChunkReadStep::compressed_range)
        .collect();
    let compressed = fetch_coalesced(store, desc, &chunk_ranges, fetched_bytes)?;
    let mut records = Vec::new();
    for step in plan.chunks() {
        let bytes = compressed.slice(step.compressed_range())?;
        records.extend(
            index
                .verify_and_decode_chunk(step, bytes, verified_rows)
                .map_err(|err| candidate_error(format!("streamed supplement chunk: {err}")))?,
        );
    }
    Ok(records)
}

async fn read_live_tail_range(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
    chunk: &mut RangeChunk,
) -> Result<(), BenchError> {
    let start_pg = u32_to_i64(range.start.value());
    let end_pg = u32_to_i64(range.end.value());
    let rows = txn
        .query_typed(
            &format!(
                "SELECT compact_block_bytes FROM {schema}.canonical_live_tail WHERE height BETWEEN $1 AND $2 ORDER BY height ASC"
            ),
            &[(&start_pg, Type::INT8), (&end_pg, Type::INT8)],
        )
        .await
        .map_err(|err| postgres_error("reading live tail for range streaming", &err))?;
    for row in rows {
        let bytes: &[u8] = row.get(0);
        chunk.fetched_bytes = chunk
            .fetched_bytes
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        let block = decode_compact_block_artifact(bytes)
            .map_err(|err| candidate_error(format!("streamed live-tail block: {err}")))?;
        chunk.blocks.push(block);
    }
    Ok(())
}

fn fetch_counted(
    store: &dyn SegmentBlobStore,
    desc: &SegmentRowDescriptor,
    range: ByteRange,
    fetched_bytes: &mut u64,
) -> Result<Vec<u8>, BenchError> {
    let bytes = read_segment_slice(store, desc, range)?;
    *fetched_bytes = fetched_bytes.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    Ok(bytes)
}

fn fetch_coalesced(
    store: &dyn SegmentBlobStore,
    desc: &SegmentRowDescriptor,
    ranges: &[ByteRange],
    fetched_bytes: &mut u64,
) -> Result<CoalescedSlice, BenchError> {
    let Some(first_offset) = ranges.iter().map(|range| range.offset).min() else {
        return Ok(CoalescedSlice {
            offset: 0,
            bytes: Vec::new(),
        });
    };
    let mut last_end = first_offset;
    for range in ranges {
        let end = range
            .end()
            .ok_or_else(|| candidate_error("settled segment byte range overflows u64"))?;
        last_end = last_end.max(end);
    }
    let span = usize::try_from(last_end - first_offset)
        .map_err(|_| candidate_error("coalesced segment read exceeds usize"))?;
    if span == 0 {
        return Ok(CoalescedSlice {
            offset: first_offset,
            bytes: Vec::new(),
        });
    }
    let bytes = fetch_counted(
        store,
        desc,
        ByteRange::new(first_offset, span),
        fetched_bytes,
    )?;
    Ok(CoalescedSlice {
        offset: first_offset,
        bytes,
    })
}

impl CoalescedSlice {
    fn slice(&self, range: ByteRange) -> Result<&[u8], BenchError> {
        let start = range
            .offset
            .checked_sub(self.offset)
            .and_then(|relative| usize::try_from(relative).ok())
            .ok_or_else(|| candidate_error("segment byte range precedes the coalesced read"))?;
        let end = start
            .checked_add(range.len)
            .ok_or_else(|| candidate_error("segment byte range overflows usize"))?;
        self.bytes
            .get(start..end)
            .ok_or_else(|| candidate_error("segment byte range exceeds the coalesced read"))
    }
}
