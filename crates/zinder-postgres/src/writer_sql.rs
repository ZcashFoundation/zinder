//! SQL batch insertion, block preparation, and settlement helpers for `PostgresCanonicalWriter`.

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, SerializedBytesDigest, decode_canonical_block_replay,
};
use zinder_core::{BlockHash, BlockHeight, TransactionBlobArtifact};
use zinder_segments::RawBlockTransactionSlice;
use zinder_segments::shielded::encode_default_shielded_block_with_options;
use zinder_store::{
    ArtifactFamily, CanonicalBuildBlock, CanonicalBuildSubtreeRoot, RawBlobRetention,
    decode_compact_block_artifact, encode_compact_block_artifact,
};

use crate::PostgresStoreError;
use crate::encoding::{
    decode_raw_tx_slices_bytes, encode_block_header_bytes, encode_frontiers_bytes,
    encode_raw_tx_slices_bytes, i64_to_u32, protocol_to_i16, u32_to_i32, u64_to_i64,
};
use crate::segment_sealer::{
    SealBatchParams, SealedSegmentBatches, SettledSegmentBlock, seal_settled_segments,
    upload_sealed_bundles,
};

pub(crate) struct PreparedBlockRows {
    pub(crate) height: BlockHeight,
    pub(crate) block_hash: BlockHash,
    pub(crate) parent_hash: BlockHash,
    pub(crate) block_time: i64,
    pub(crate) header_bytes: Vec<u8>,
    /// `None` for a construction block sealed from memory, which never enters `live_tail_block`.
    pub(crate) live_tail: Option<LiveTailColumns>,
    pub(crate) tx_locations: Vec<PreparedTxLocationRow>,
    pub(crate) checkpoint_frontiers_bytes: Option<Vec<u8>>,
    /// Encoded ZIP 221 history row, set for every block of a store that keeps light-client proofs.
    pub(crate) proof_row: Option<Vec<u8>>,
    pub(crate) settled_block: SettledSegmentBlock,
}

/// Encoded `live_tail_block` columns for one block.
pub(crate) struct LiveTailColumns {
    pub(crate) compact_block_bytes: Vec<u8>,
    pub(crate) compact_block_proto: Vec<u8>,
    pub(crate) canonical_replay_bytes: Vec<u8>,
    pub(crate) raw_block_bytes: Option<Vec<u8>>,
    pub(crate) raw_tx_slices_bytes: Option<Vec<u8>>,
}

/// Whether [`prepare_build_block`] encodes the block's `live_tail_block` columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LiveTailEncoding {
    /// The block may be written to `live_tail_block`.
    Encode,
    /// The block is sealed from memory and never written to `live_tail_block`.
    Skip,
}

pub(crate) struct PreparedTxLocationRow {
    pub(crate) transaction_id: [u8; 32],
    pub(crate) block_height: i64,
    pub(crate) block_hash: [u8; 32],
    pub(crate) tx_index: i32,
    pub(crate) is_coinbase: bool,
    pub(crate) raw_offset: i64,
    pub(crate) raw_len: i64,
    pub(crate) serialized_digest: Option<Vec<u8>>,
}

/// Validates one [`CanonicalBuildBlock`] and extracts row payloads for Postgres + segment sealing.
pub(crate) fn prepare_build_block(
    block: &CanonicalBuildBlock,
    raw_retention: RawBlobRetention,
    live_tail_encoding: LiveTailEncoding,
) -> Result<PreparedBlockRows, PostgresStoreError> {
    let header = &block.facts.block_header;
    if block.compact_block.height() != header.height
        || block.compact_block.block_hash() != header.block_hash
        || block.compact_block.previous_block_hash() != header.parent_hash
    {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "compact block disagrees with canonical facts header at height {}",
                header.height.value()
            ),
        });
    }
    if block.replay_envelope.block_height() != header.height
        || block.replay_envelope.block_hash() != header.block_hash
    {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "replay envelope disagrees with canonical facts header at height {}",
                header.height.value()
            ),
        });
    }

    let (raw_block_bytes, raw_slices, tx_locations) =
        extract_raw_and_tx_locations(block, raw_retention)?;
    let live_tail = match live_tail_encoding {
        LiveTailEncoding::Encode => Some(encode_live_tail_columns(
            block,
            raw_block_bytes.clone(),
            raw_slices.as_deref(),
        )?),
        LiveTailEncoding::Skip => None,
    };
    let checkpoint_frontiers_bytes = block
        .tree_state_checkpoint
        .as_ref()
        .map(|cp| encode_frontiers_bytes(&cp.frontiers));

    let block_digest = block
        .facts
        .digest(zinder_canonical_facts::CanonicalBlockFactsDigestVersion::CURRENT);
    Ok(PreparedBlockRows {
        height: header.height,
        block_hash: header.block_hash,
        parent_hash: header.parent_hash,
        block_time: header.block_time,
        header_bytes: encode_block_header_bytes(header),
        live_tail,
        tx_locations,
        checkpoint_frontiers_bytes,
        proof_row: None,
        settled_block: SettledSegmentBlock {
            facts: block.facts.clone(),
            compact_block: block.compact_block.clone(),
            block_digest,
            raw_block_bytes,
            raw_tx_slices: raw_slices,
        },
    })
}

fn encode_live_tail_columns(
    block: &CanonicalBuildBlock,
    raw_block_bytes: Option<Vec<u8>>,
    raw_slices: Option<&[RawBlockTransactionSlice]>,
) -> Result<LiveTailColumns, PostgresStoreError> {
    let shielded =
        encode_default_shielded_block_with_options(&block.compact_block, true).map_err(|err| {
            PostgresStoreError::SegmentCodec {
                reason: format!(
                    "encoding compact block proto at height {}: {err}",
                    block.facts.block_header.height.value()
                ),
            }
        })?;
    Ok(LiveTailColumns {
        compact_block_bytes: encode_compact_block_artifact(&block.compact_block),
        compact_block_proto: shielded.payload,
        canonical_replay_bytes: block.replay_envelope.as_bytes().to_vec(),
        raw_block_bytes,
        raw_tx_slices_bytes: raw_slices.map(encode_raw_tx_slices_bytes),
    })
}

type RawBlockAndSlices = (Option<Vec<u8>>, Option<Vec<RawBlockTransactionSlice>>);

type ExtractedRawAndLocations = (
    Option<Vec<u8>>,
    Option<Vec<RawBlockTransactionSlice>>,
    Vec<PreparedTxLocationRow>,
);

fn extract_raw_block_and_slices(
    block: &CanonicalBuildBlock,
    raw_retention: RawBlobRetention,
) -> Result<RawBlockAndSlices, PostgresStoreError> {
    let header = &block.facts.block_header;
    match raw_retention {
        RawBlobRetention::None => {
            if block.block_blob.is_some() || !block.transaction_blobs.is_empty() {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "block {} carries raw blobs under RawBlobRetention::None",
                        header.height.value()
                    ),
                });
            }
            Ok((None, None))
        }
        RawBlobRetention::All => {
            let blob =
                block
                    .block_blob
                    .as_ref()
                    .ok_or_else(|| PostgresStoreError::InvalidRequest {
                        reason: format!(
                            "block {} missing raw block blob under RawBlobRetention::All",
                            header.height.value()
                        ),
                    })?;
            if blob.height != header.height || blob.block_hash != header.block_hash {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "raw block blob identity mismatch at height {}",
                        header.height.value()
                    ),
                });
            }
            if SerializedBytesDigest::from_serialized_bytes(&blob.raw_block_bytes)
                != block.facts.serialized_bytes_digest
            {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "raw block digest disagrees with canonical facts at height {}",
                        header.height.value()
                    ),
                });
            }
            let slices = derive_consensus_tail_slices(
                &blob.raw_block_bytes,
                &block.transaction_blobs,
                header.height,
            )?;
            Ok((Some(blob.raw_block_bytes.clone()), Some(slices)))
        }
    }
}

fn extract_raw_and_tx_locations(
    block: &CanonicalBuildBlock,
    raw_retention: RawBlobRetention,
) -> Result<ExtractedRawAndLocations, PostgresStoreError> {
    let header = &block.facts.block_header;
    let block_hash_wire = header.block_hash.as_bytes();
    let height_i64 = i64::from(header.height.value());
    let tx_facts = &block.facts.transactions;

    let (raw_block_bytes, raw_slices) = extract_raw_block_and_slices(block, raw_retention)?;
    if let Some(slices) = &raw_slices
        && slices.len() != tx_facts.len()
    {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!(
                "tx count mismatch ({} vs {}) at height {}",
                slices.len(),
                tx_facts.len(),
                header.height.value()
            ),
        });
    }

    let mut tx_locations = Vec::with_capacity(tx_facts.len());
    for (idx, tx_fact) in tx_facts.iter().enumerate() {
        let public = &tx_fact.public_facts;
        let tx_index = u32_to_i32(u32::try_from(idx).unwrap_or(u32::MAX), "tx_index")?;
        let expected_digest = tx_fact.serialized_bytes_digest;
        let (raw_offset, raw_len) = match (&raw_slices, block.transaction_blobs.get(idx)) {
            (Some(slices), Some(tx_blob)) => {
                if SerializedBytesDigest::from_serialized_bytes(&tx_blob.raw_transaction_bytes)
                    != expected_digest
                {
                    return Err(PostgresStoreError::InvalidRequest {
                        reason: format!(
                            "raw transaction digest disagrees with canonical facts at height {} index {}",
                            header.height.value(),
                            idx
                        ),
                    });
                }
                let slice = slices[idx];
                (i64::from(slice.offset), i64::from(slice.len))
            }
            _ => (0_i64, 0_i64),
        };
        tx_locations.push(PreparedTxLocationRow {
            transaction_id: public.transaction_id.as_bytes(),
            block_height: height_i64,
            block_hash: block_hash_wire,
            tx_index,
            is_coinbase: public.is_coinbase,
            raw_offset,
            raw_len,
            serialized_digest: Some(expected_digest.as_bytes().to_vec()),
        });
    }

    Ok((raw_block_bytes, raw_slices, tx_locations))
}

fn derive_consensus_tail_slices(
    raw_block_bytes: &[u8],
    transaction_blobs: &[TransactionBlobArtifact],
    height: BlockHeight,
) -> Result<Vec<RawBlockTransactionSlice>, PostgresStoreError> {
    let total_tx_bytes = transaction_blobs.iter().try_fold(0_usize, |sum, blob| {
        sum.checked_add(blob.raw_transaction_bytes.len())
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "raw transaction bytes exceed usize".to_owned(),
            })
    })?;
    let tail_start = raw_block_bytes
        .len()
        .checked_sub(total_tx_bytes)
        .ok_or_else(|| PostgresStoreError::InvalidRequest {
            reason: format!(
                "raw block at height {} shorter than concatenated transactions",
                height.value()
            ),
        })?;
    let mut slices = Vec::with_capacity(transaction_blobs.len());
    let mut cursor = tail_start;
    for blob in transaction_blobs {
        let len = blob.raw_transaction_bytes.len();
        let end = cursor
            .checked_add(len)
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "transaction slice offset overflow".to_owned(),
            })?;
        let observed =
            raw_block_bytes
                .get(cursor..end)
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: "raw block slice out of bounds".to_owned(),
                })?;
        if observed != blob.raw_transaction_bytes.as_slice() {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "raw block bytes at height {} do not match transaction blob bytes",
                    height.value()
                ),
            });
        }
        let offset_u32 = u32::try_from(cursor).map_err(|_| PostgresStoreError::InvalidRequest {
            reason: "transaction offset exceeds u32".to_owned(),
        })?;
        let len_u32 = u32::try_from(len).map_err(|_| PostgresStoreError::InvalidRequest {
            reason: "transaction length exceeds u32".to_owned(),
        })?;
        slices.push(RawBlockTransactionSlice::new(offset_u32, len_u32));
        cursor = end;
    }
    Ok(slices)
}

/// Inserts header, light-client proof, live-tail, transaction-location, subtree-root, and
/// tree-checkpoint rows via `UNNEST`.
pub(crate) async fn insert_prepared_block_batches(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
    subtree_roots: &[CanonicalBuildSubtreeRoot],
) -> Result<(), PostgresStoreError> {
    insert_prepared_block_batches_staging_above(txn, schema, blocks, subtree_roots, None).await
}

/// Like [`insert_prepared_block_batches`], but stages `live_tail_block` rows only for blocks
/// above `stage_live_tail_above` when it is set.
pub(crate) async fn insert_prepared_block_batches_staging_above(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
    subtree_roots: &[CanonicalBuildSubtreeRoot],
    stage_live_tail_above: Option<BlockHeight>,
) -> Result<(), PostgresStoreError> {
    if !blocks.is_empty() {
        insert_headers_and_live_tail(txn, schema, blocks, stage_live_tail_above).await?;
        insert_light_client_proof_rows(txn, schema, blocks).await?;
        insert_transaction_locations(txn, schema, blocks).await?;
        insert_tree_state_checkpoints(txn, schema, blocks).await?;
    }
    if !subtree_roots.is_empty() {
        insert_subtree_roots(txn, schema, subtree_roots).await?;
    }
    Ok(())
}

async fn insert_headers_and_live_tail(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
    stage_live_tail_above: Option<BlockHeight>,
) -> Result<(), PostgresStoreError> {
    insert_block_headers(txn, schema, blocks).await?;
    let staged = blocks
        .iter()
        .filter(|blk| stage_live_tail_above.is_none_or(|limit| blk.height > limit))
        .map(|blk| {
            blk.live_tail
                .as_ref()
                .map(|columns| (blk, columns))
                .ok_or_else(|| PostgresStoreError::InvalidRequest {
                    reason: format!(
                        "block {} is staged in live_tail_block without encoded live-tail columns",
                        blk.height.value()
                    ),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if staged.is_empty() {
        return Ok(());
    }
    insert_live_tail_rows(txn, schema, &staged).await
}

async fn insert_block_headers(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
) -> Result<(), PostgresStoreError> {
    let heights: Vec<i64> = blocks
        .iter()
        .map(|blk| i64::from(blk.height.value()))
        .collect();
    let hashes: Vec<[u8; 32]> = blocks.iter().map(|blk| blk.block_hash.as_bytes()).collect();
    let parents: Vec<[u8; 32]> = blocks
        .iter()
        .map(|blk| blk.parent_hash.as_bytes())
        .collect();
    let hash_slices: Vec<&[u8]> = hashes.iter().map(AsRef::as_ref).collect();
    let parent_slices: Vec<&[u8]> = parents.iter().map(AsRef::as_ref).collect();
    let times: Vec<i64> = blocks.iter().map(|blk| blk.block_time).collect();
    let headers: Vec<&[u8]> = blocks
        .iter()
        .map(|blk| blk.header_bytes.as_slice())
        .collect();

    let hdr_sql = format!(
        "INSERT INTO {schema}.block_header (height, block_hash, previous_block_hash, block_time, header_bytes) \
         SELECT * FROM unnest($1::int8[], $2::bytea[], $3::bytea[], $4::int8[], $5::bytea[])"
    );
    txn.execute_typed(
        &hdr_sql,
        &[
            (&heights, Type::INT8_ARRAY),
            (&hash_slices, Type::BYTEA_ARRAY),
            (&parent_slices, Type::BYTEA_ARRAY),
            (&times, Type::INT8_ARRAY),
            (&headers, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting block_header rows", &err))?;
    #[cfg(zinder_migration_rehearsal)]
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.{} (height, block_hash, parent_hash) \
             SELECT * FROM unnest($1::int8[], $2::bytea[], $3::bytea[])",
            crate::schema::REHEARSAL_TABLE
        ),
        &[
            (&heights, Type::INT8_ARRAY),
            (&hash_slices, Type::BYTEA_ARRAY),
            (&parent_slices, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting rehearsal rows", &err))?;
    Ok(())
}

/// Inserts the history rows a light-client proof store writes with each block's header.
///
/// A store without proofs prepares no rows, so this issues no statement.
async fn insert_light_client_proof_rows(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
) -> Result<(), PostgresStoreError> {
    if blocks.iter().all(|blk| blk.proof_row.is_none()) {
        return Ok(());
    }
    let mut heights = Vec::with_capacity(blocks.len());
    let mut rows: Vec<&[u8]> = Vec::with_capacity(blocks.len());
    for blk in blocks {
        let row = blk
            .proof_row
            .as_deref()
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: format!(
                    "block {} has no light-client proof row beside proof rows in its batch",
                    blk.height.value()
                ),
            })?;
        heights.push(i64::from(blk.height.value()));
        rows.push(row);
    }
    let sql = format!(
        "INSERT INTO {schema}.light_client_proof (height, proof_row) \
         SELECT * FROM unnest($1::int8[], $2::bytea[])"
    );
    txn.execute_typed(
        &sql,
        &[(&heights, Type::INT8_ARRAY), (&rows, Type::BYTEA_ARRAY)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting light_client_proof rows", &err))?;
    Ok(())
}

async fn insert_live_tail_rows(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[(&PreparedBlockRows, &LiveTailColumns)],
) -> Result<(), PostgresStoreError> {
    let heights: Vec<i64> = blocks
        .iter()
        .map(|(blk, _)| i64::from(blk.height.value()))
        .collect();
    let hashes: Vec<[u8; 32]> = blocks
        .iter()
        .map(|(blk, _)| blk.block_hash.as_bytes())
        .collect();
    let parents: Vec<[u8; 32]> = blocks
        .iter()
        .map(|(blk, _)| blk.parent_hash.as_bytes())
        .collect();
    let hash_slices: Vec<&[u8]> = hashes.iter().map(AsRef::as_ref).collect();
    let parent_slices: Vec<&[u8]> = parents.iter().map(AsRef::as_ref).collect();
    let compact_bytes: Vec<&[u8]> = blocks
        .iter()
        .map(|(_, cols)| cols.compact_block_bytes.as_slice())
        .collect();
    let compact_protos: Vec<&[u8]> = blocks
        .iter()
        .map(|(_, cols)| cols.compact_block_proto.as_slice())
        .collect();
    let replays: Vec<&[u8]> = blocks
        .iter()
        .map(|(_, cols)| cols.canonical_replay_bytes.as_slice())
        .collect();
    let raw_blocks: Vec<Option<&[u8]>> = blocks
        .iter()
        .map(|(_, cols)| cols.raw_block_bytes.as_deref())
        .collect();
    let raw_slices: Vec<Option<&[u8]>> = blocks
        .iter()
        .map(|(_, cols)| cols.raw_tx_slices_bytes.as_deref())
        .collect();

    let lt_sql = format!(
        "INSERT INTO {schema}.live_tail_block \
         (height, block_hash, previous_block_hash, compact_block_bytes, compact_block_proto, canonical_replay_bytes, raw_block_bytes, raw_tx_slices_bytes) \
         SELECT * FROM unnest($1::int8[], $2::bytea[], $3::bytea[], $4::bytea[], $5::bytea[], $6::bytea[], $7::bytea[], $8::bytea[])"
    );
    txn.execute_typed(
        &lt_sql,
        &[
            (&heights, Type::INT8_ARRAY),
            (&hash_slices, Type::BYTEA_ARRAY),
            (&parent_slices, Type::BYTEA_ARRAY),
            (&compact_bytes, Type::BYTEA_ARRAY),
            (&compact_protos, Type::BYTEA_ARRAY),
            (&replays, Type::BYTEA_ARRAY),
            (&raw_blocks, Type::BYTEA_ARRAY),
            (&raw_slices, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting live_tail_block rows", &err))?;
    Ok(())
}

async fn insert_transaction_locations(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
) -> Result<(), PostgresStoreError> {
    let total_txs: usize = blocks.iter().map(|blk| blk.tx_locations.len()).sum();
    if total_txs == 0 {
        return Ok(());
    }
    let mut txids: Vec<&[u8]> = Vec::with_capacity(total_txs);
    let mut heights = Vec::with_capacity(total_txs);
    let mut block_hashes: Vec<&[u8]> = Vec::with_capacity(total_txs);
    let mut tx_indices = Vec::with_capacity(total_txs);
    let mut coinbases = Vec::with_capacity(total_txs);
    let mut offsets = Vec::with_capacity(total_txs);
    let mut lens = Vec::with_capacity(total_txs);
    let mut digests: Vec<Option<&[u8]>> = Vec::with_capacity(total_txs);

    for blk in blocks {
        for tx_loc in &blk.tx_locations {
            txids.push(tx_loc.transaction_id.as_slice());
            heights.push(tx_loc.block_height);
            block_hashes.push(tx_loc.block_hash.as_slice());
            tx_indices.push(tx_loc.tx_index);
            coinbases.push(tx_loc.is_coinbase);
            offsets.push(tx_loc.raw_offset);
            lens.push(tx_loc.raw_len);
            digests.push(tx_loc.serialized_digest.as_deref());
        }
    }

    let sql = format!(
        "INSERT INTO {schema}.transaction_location \
         (transaction_id, block_height, block_hash, tx_index, is_coinbase, raw_offset, raw_len, serialized_digest) \
         SELECT * FROM unnest($1::bytea[], $2::int8[], $3::bytea[], $4::int4[], $5::bool[], $6::int8[], $7::int8[], $8::bytea[])"
    );
    txn.execute_typed(
        &sql,
        &[
            (&txids, Type::BYTEA_ARRAY),
            (&heights, Type::INT8_ARRAY),
            (&block_hashes, Type::BYTEA_ARRAY),
            (&tx_indices, Type::INT4_ARRAY),
            (&coinbases, Type::BOOL_ARRAY),
            (&offsets, Type::INT8_ARRAY),
            (&lens, Type::INT8_ARRAY),
            (&digests, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting transaction_location rows", &err))?;
    Ok(())
}

async fn insert_tree_state_checkpoints(
    txn: &Transaction<'_>,
    schema: &str,
    blocks: &[PreparedBlockRows],
) -> Result<(), PostgresStoreError> {
    let count = blocks
        .iter()
        .filter(|blk| blk.checkpoint_frontiers_bytes.is_some())
        .count();
    if count == 0 {
        return Ok(());
    }
    let mut heights = Vec::with_capacity(count);
    let mut hashes: Vec<[u8; 32]> = Vec::with_capacity(count);
    let mut times = Vec::with_capacity(count);
    let mut frontiers: Vec<&[u8]> = Vec::with_capacity(count);

    for blk in blocks {
        if let Some(bytes) = &blk.checkpoint_frontiers_bytes {
            heights.push(i64::from(blk.height.value()));
            hashes.push(blk.block_hash.as_bytes());
            times.push(blk.block_time);
            frontiers.push(bytes.as_slice());
        }
    }
    let hash_slices: Vec<&[u8]> = hashes.iter().map(AsRef::as_ref).collect();

    let sql = format!(
        "INSERT INTO {schema}.tree_state_checkpoint (height, block_hash, block_time, frontiers_bytes) \
         SELECT * FROM unnest($1::int8[], $2::bytea[], $3::int8[], $4::bytea[]) \
         ON CONFLICT (height) DO UPDATE SET block_hash = EXCLUDED.block_hash, block_time = EXCLUDED.block_time, frontiers_bytes = EXCLUDED.frontiers_bytes"
    );
    txn.execute_typed(
        &sql,
        &[
            (&heights, Type::INT8_ARRAY),
            (&hash_slices, Type::BYTEA_ARRAY),
            (&times, Type::INT8_ARRAY),
            (&frontiers, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting tree_state_checkpoint rows", &err))?;
    Ok(())
}

pub(crate) async fn insert_subtree_roots(
    txn: &Transaction<'_>,
    schema: &str,
    roots: &[CanonicalBuildSubtreeRoot],
) -> Result<(), PostgresStoreError> {
    let mut protocols = Vec::with_capacity(roots.len());
    let mut indices = Vec::with_capacity(roots.len());
    let mut hashes: Vec<[u8; 32]> = Vec::with_capacity(roots.len());
    let mut completing_heights = Vec::with_capacity(roots.len());

    for root in roots {
        protocols.push(protocol_to_i16(root.protocol)?);
        indices.push(u32_to_i32(root.subtree_index.value(), "subtree_index")?);
        hashes.push(root.root_hash.as_bytes());
        completing_heights.push(i64::from(root.completing_block_height.value()));
    }
    let hash_slices: Vec<&[u8]> = hashes.iter().map(AsRef::as_ref).collect();
    let sql = format!(
        "INSERT INTO {schema}.subtree_root (protocol, subtree_index, root_hash, completing_height) \
         SELECT * FROM unnest($1::int2[], $2::int4[], $3::bytea[], $4::int8[]) \
         ON CONFLICT (protocol, subtree_index) DO UPDATE SET root_hash = EXCLUDED.root_hash, completing_height = EXCLUDED.completing_height"
    );
    txn.execute_typed(
        &sql,
        &[
            (&protocols, Type::INT2_ARRAY),
            (&indices, Type::INT4_ARRAY),
            (&hash_slices, Type::BYTEA_ARRAY),
            (&completing_heights, Type::INT8_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting subtree_root rows", &err))?;
    Ok(())
}

/// Inserts settled core and raw-block segment catalog entries returned by `seal_settled_segments`.
pub(crate) async fn insert_settled_segment_bundles(
    txn: &Transaction<'_>,
    schema: &str,
    batches: &SealedSegmentBatches,
) -> Result<(), PostgresStoreError> {
    for bundle in &batches.core_bundles {
        let start_h = i64::from(bundle.start_height.value());
        let end_h = i64::from(bundle.end_block.height.value());
        let end_hash = bundle.end_block.hash.as_bytes();
        let span_blocks = u32_to_i32(bundle.segment_blocks, "segment_blocks")?;
        let sh_key = bundle.shielded.key.as_bytes();
        let sh_len = u64_to_i64(bundle.shielded.byte_len, "shielded_byte_len")?;
        let sup_key = bundle.supplement.key.as_bytes();
        let sup_len = u64_to_i64(bundle.supplement.byte_len, "supplement_byte_len")?;
        let seq_ver = i32::from(bundle.end_sequence_digest.version().value());
        let seq_cnt = u64_to_i64(
            bundle.end_sequence_digest.block_count(),
            "end_sequence_block_count",
        )?;
        let seq_digest = bundle.end_sequence_digest.as_bytes();

        let sql = format!(
            "INSERT INTO {schema}.settled_segment_catalog ( \
                start_height, end_height, end_hash, segment_blocks, modules_mask, \
                shielded_content_sha256, shielded_file_sha256, shielded_index_sha256, shielded_byte_len, \
                supplement_content_sha256, supplement_file_sha256, supplement_index_sha256, supplement_byte_len, \
                end_sequence_digest_version, end_sequence_block_count, end_sequence_digest \
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)"
        );
        txn.execute_typed(
            &sql,
            &[
                (&start_h, Type::INT8),
                (&end_h, Type::INT8),
                (&end_hash.as_slice(), Type::BYTEA),
                (&span_blocks, Type::INT4),
                (&bundle.modules_mask, Type::INT4),
                (&sh_key.as_slice(), Type::BYTEA),
                (&bundle.shielded.file_sha256.as_slice(), Type::BYTEA),
                (&bundle.shielded.index_sha256.as_slice(), Type::BYTEA),
                (&sh_len, Type::INT8),
                (&sup_key.as_slice(), Type::BYTEA),
                (&bundle.supplement.file_sha256.as_slice(), Type::BYTEA),
                (&bundle.supplement.index_sha256.as_slice(), Type::BYTEA),
                (&sup_len, Type::INT8),
                (&seq_ver, Type::INT4),
                (&seq_cnt, Type::INT8),
                (&seq_digest.as_slice(), Type::BYTEA),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("inserting settled_segment_catalog row", &err))?;
    }
    insert_settled_raw_block_bundles(txn, schema, &batches.raw_bundles).await
}

async fn insert_settled_raw_block_bundles(
    txn: &Transaction<'_>,
    schema: &str,
    raw_bundles: &[crate::segment_sealer::SealedRawBlockBundle],
) -> Result<(), PostgresStoreError> {
    for raw_bundle in raw_bundles {
        let start_h = i64::from(raw_bundle.start_height.value());
        let end_h = i64::from(raw_bundle.end_block.height.value());
        let end_hash = raw_bundle.end_block.hash.as_bytes();
        let span_blocks = u32_to_i32(raw_bundle.segment_blocks, "segment_blocks")?;
        let raw_key = raw_bundle.raw_block.key.as_bytes();
        let raw_len = u64_to_i64(raw_bundle.raw_block.byte_len, "raw_block_byte_len")?;
        let sql = format!(
            "INSERT INTO {schema}.settled_raw_block_segment_catalog ( \
                start_height, end_height, end_hash, segment_blocks, \
                raw_block_content_sha256, raw_block_file_sha256, raw_block_index_sha256, raw_block_byte_len \
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)"
        );
        txn.execute_typed(
            &sql,
            &[
                (&start_h, Type::INT8),
                (&end_h, Type::INT8),
                (&end_hash.as_slice(), Type::BYTEA),
                (&span_blocks, Type::INT4),
                (&raw_key.as_slice(), Type::BYTEA),
                (&raw_bundle.raw_block.file_sha256.as_slice(), Type::BYTEA),
                (&raw_bundle.raw_block.index_sha256.as_slice(), Type::BYTEA),
                (&raw_len, Type::INT8),
            ],
        )
        .await
        .map_err(|err| {
            PostgresStoreError::sql("inserting settled_raw_block_segment_catalog row", &err)
        })?;
    }
    Ok(())
}

/// Reads contiguous `[start_height, end_height]` blocks from `live_tail_block` for settlement.
pub(crate) async fn read_contiguous_live_tail_blocks(
    pool: &crate::connection::PostgresClientPool,
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<Vec<SettledSegmentBlock>, PostgresStoreError> {
    if end_height < start_height {
        return Ok(Vec::new());
    }
    let schema = pool.schema_name();
    let sql = format!(
        "SELECT height, compact_block_bytes, canonical_replay_bytes, raw_block_bytes, raw_tx_slices_bytes \
         FROM {schema}.live_tail_block \
         WHERE height >= $1 AND height <= $2 \
         ORDER BY height ASC"
    );
    let rows = pool
        .query_typed(
            "reading live_tail_block rows for segment settlement",
            &sql,
            &[
                (&i64::from(start_height.value()), Type::INT8),
                (&i64::from(end_height.value()), Type::INT8),
            ],
        )
        .await?;

    extract_and_decode_live_tail_rows(rows, Some((start_height, end_height))).await
}

/// Reads `[start_height, end_height]` blocks from `live_tail_block`, seals segments, uploads blobs,
/// and returns prepared `(SealedSegmentBatches, next_sequence_digest)`.
pub(crate) async fn seal_live_tail_range(
    pool: &crate::connection::PostgresClientPool,
    blob_store: &std::sync::Arc<dyn zinder_segment_store::SegmentBlobStore>,
    seal_params: SealBatchParams,
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Result<(SealedSegmentBatches, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    if end_height < start_height {
        return Ok((
            SealedSegmentBatches::default(),
            seal_params.preceding_sequence_digest,
        ));
    }
    let settled_blocks = read_contiguous_live_tail_blocks(pool, start_height, end_height).await?;

    let (bundles, next_digest) = seal_settled_segments(seal_params, settled_blocks).await?;
    upload_sealed_bundles(blob_store, &bundles).await?;
    Ok((bundles, next_digest))
}

type RawLiveTailSegmentRow = (u32, Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

/// Extracts raw columns from `live_tail_block` rows and decodes them on a blocking worker thread.
pub(crate) async fn extract_and_decode_live_tail_rows(
    rows: Vec<tokio_postgres::Row>,
    expected_contiguous: Option<(BlockHeight, BlockHeight)>,
) -> Result<Vec<SettledSegmentBlock>, PostgresStoreError> {
    let raw_rows: Vec<RawLiveTailSegmentRow> = rows
        .into_iter()
        .map(|row| {
            let height_u32 =
                i64_to_u32(row.get::<_, i64>(0), ArtifactFamily::CompactBlock, "height")?;
            Ok((height_u32, row.get(1), row.get(2), row.get(3), row.get(4)))
        })
        .collect::<Result<Vec<_>, PostgresStoreError>>()?;
    tokio::task::spawn_blocking(move || {
        decode_live_tail_segment_rows_sync(raw_rows, expected_contiguous)
    })
    .await
    .map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("live tail block decode task panicked or aborted: {err}"),
    })?
}

fn decode_live_tail_segment_rows_sync(
    raw_rows: Vec<RawLiveTailSegmentRow>,
    expected_contiguous: Option<(BlockHeight, BlockHeight)>,
) -> Result<Vec<SettledSegmentBlock>, PostgresStoreError> {
    let mut settled_blocks = Vec::with_capacity(raw_rows.len());
    let mut expected_height = expected_contiguous.map(|(start, _)| start.value());
    for (height_u32, compact_bytes, replay_bytes, raw_block_bytes, raw_slices_bytes) in raw_rows {
        if let Some(expected) = expected_height.as_mut() {
            if height_u32 != *expected {
                return Err(PostgresStoreError::ArtifactCorrupt {
                    family: ArtifactFamily::CompactBlock,
                    reason: format!(
                        "live_tail_block gap while sealing: expected height {expected}, found {height_u32}"
                    ),
                });
            }
            *expected = expected.saturating_add(1);
        }
        let compact_block = decode_compact_block_artifact(&compact_bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
        let facts = decode_canonical_block_replay(&replay_bytes)
            .map(zinder_canonical_facts::ValidatedCanonicalBlockReplay::into_facts)
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
            })?;
        let block_digest =
            facts.digest(zinder_canonical_facts::CanonicalBlockFactsDigestVersion::CURRENT);
        let raw_tx_slices = raw_slices_bytes
            .as_deref()
            .map(decode_raw_tx_slices_bytes)
            .transpose()?;
        settled_blocks.push(SettledSegmentBlock {
            facts,
            compact_block,
            block_digest,
            raw_block_bytes,
            raw_tx_slices,
        });
    }
    if let (Some(actual_next), Some((_, end_h))) = (expected_height, expected_contiguous)
        && actual_next != end_h.value().saturating_add(1)
    {
        return Err(PostgresStoreError::ArtifactUnavailable {
            family: ArtifactFamily::CompactBlock,
            height: BlockHeight::new(actual_next),
        });
    }
    Ok(settled_blocks)
}
