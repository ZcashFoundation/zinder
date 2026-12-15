//! Consensus headers and ZIP 221 history proofs read under one snapshot pin.
//!
//! Each lookup is one repeatable-read transaction that checks the pin first, so
//! every row at or below the pinned tip belongs to the pinned branch. Settled
//! raw blocks come from immutable segments that the same transaction located.

use std::collections::{BTreeMap, HashMap};

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::history::{HistoryError, HistoryProof};
use zinder_core::{BlockHeaderArtifact, BlockHeight, BlockId, BlockSelector};
use zinder_store::ArtifactFamily;
use zinder_store::light_client_proofs::{
    HistoryProofPlan, consensus_header, fixed_row_solution_bytes,
};

use super::{
    PostgresCanonicalSnapshot, SEGMENT_DESCRIPTOR_COLUMNS, load_headers_map_for_heights,
    parse_segment_descriptor_row, verify_pinned_branch_in_txn,
};
use crate::PostgresStoreError;
use crate::encoding::i64_to_u32;
use crate::reader_segments::{
    SegmentReadTarget, SettledSegmentDescriptor, read_settled_consensus_header,
};

/// Longest consensus header: 140 fixed bytes, a 3-byte solution length, and
/// an Equihash (200, 9) solution. A Regtest header is a shorter prefix.
const MAX_CONSENSUS_HEADER_BYTES: i32 = 1_487;

/// Rows one pinned transaction read for consensus headers and history proofs.
struct ProofSources {
    headers: HashMap<BlockHeight, BlockHeaderArtifact>,
    rows: BTreeMap<BlockHeight, Vec<u8>>,
    /// Raw block sources for the header heights, read only from a full-block store.
    raw: RawHeaderSources,
}

impl ProofSources {
    fn header(&self, height: BlockHeight) -> Result<&BlockHeaderArtifact, PostgresStoreError> {
        self.headers
            .get(&height)
            .ok_or_else(|| missing(ArtifactFamily::BlockHeader, height, "block header"))
    }
}

/// Where a full-block store holds the raw blocks of the requested headers.
#[derive(Default)]
struct RawHeaderSources {
    /// Consensus header prefixes of raw blocks still in the live tail.
    live_prefixes: HashMap<BlockHeight, Vec<u8>>,
    /// Settled segments holding the other raw blocks.
    descriptors: Vec<SettledSegmentDescriptor>,
}

impl PostgresCanonicalSnapshot {
    /// Reads the typed header and checked consensus bytes in one pinned statement.
    /// Returns `None` if proofs are disabled or the block is outside this view.
    pub async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if !self.light_client_proofs {
            return Ok(None);
        }
        let full = self.raw_blob_retention.full_blocks();
        let rows = match selector {
            BlockSelector::Height(height) => {
                if !self.height_in_retained_window(height) {
                    return Ok(None);
                }
                let sql = header_point_sql(self.schema(), "b.height = $3", full);
                self.read_pinned(
                    "reading a consensus header by height",
                    &sql,
                    &[(&i64::from(height.value()), Type::INT8)],
                )
                .await?
            }
            BlockSelector::Hash(hash) => {
                let sql = header_point_sql(self.schema(), "b.block_hash = $3", full);
                self.read_pinned(
                    "reading a consensus header by hash",
                    &sql,
                    &[(&hash.as_bytes().as_slice(), Type::BYTEA)],
                )
                .await?
            }
            _ => {
                return Err(PostgresStoreError::InvalidRequest {
                    reason: "unsupported block selector".to_owned(),
                });
            }
        };
        let row = &rows[0];
        let Some(encoded) = row.get::<_, Option<&[u8]>>("header_bytes") else {
            if let BlockSelector::Height(height) = selector {
                return Err(missing(ArtifactFamily::BlockHeader, height, "block header"));
            }
            return Ok(None);
        };
        let header = super::decode_block_header_bytes(encoded)?;
        if row.get::<_, i64>("height") != i64::from(header.height.value())
            || row.get::<_, &[u8]>("block_hash") != header.block_hash.as_bytes()
        {
            return Err(history_corrupt(header.height, HistoryError::InvalidHeader));
        }
        if !self.height_in_retained_window(header.height) {
            return Ok(None);
        }
        let proof_row = row
            .get::<_, Option<&[u8]>>("proof_row")
            .ok_or_else(|| missing(ArtifactFamily::BlockHeader, header.height, "history row"))?;
        let mut raw = RawHeaderSources::default();
        if full {
            if let Some(prefix) = row.get::<_, Option<Vec<u8>>>("prefix") {
                let _ = raw.live_prefixes.insert(header.height, prefix);
            } else if row.get::<_, Option<i64>>("start_height").is_some() {
                raw.descriptors.push(parse_segment_descriptor_row(row)?);
            }
        }
        let bytes = self.checked_header_bytes(&header, proof_row, &raw).await?;
        Ok(Some((header, bytes)))
    }

    /// Reads the ordered history leaves for one bounded witness page.
    /// Returns no page for an unsupported or unretained range.
    pub async fn history_leaves(
        &self,
        range: zinder_core::BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        if !self.light_client_proofs
            || !zinder_proto::valid_compact_witness_range(range)
            || !self.height_in_retained_window(range.start)
            || !self.height_in_retained_window(range.end)
        {
            return Ok(None);
        }
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        self.shared
            .pool
            .with_read_transaction("reading history leaves", move |txn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT height, proof_row FROM {schema}.light_client_proof \
                    WHERE height BETWEEN $1 AND $2 ORDER BY height"
                    );
                    let params: [(&(dyn tokio_postgres::types::ToSql + Sync), Type); 2] = [
                        (&i64::from(range.start.value()), Type::INT8),
                        (&i64::from(range.end.value()), Type::INT8),
                    ];
                    let ((), rows) = tokio::try_join!(
                        biased;
                        verify_pinned_branch_in_txn(&txn, &schema, &pin),
                        async {txn.query_typed(&sql, &params).await
                            .map_err(|err| PostgresStoreError::sql("reading history leaves", &err))}
                    )?;
                    let mut leaves = Vec::with_capacity(rows.len());
                    let mut rows = rows.iter();
                    for height in range {
                        let row = rows
                            .next()
                            .filter(|row| row.get::<_, i64>(0) == i64::from(height.value()))
                            .ok_or_else(|| {
                                missing(ArtifactFamily::BlockHeader, height, "history leaf")
                            })?;
                        let leaf = zinder_store::light_client_proofs::history_leaf(row.get(1))
                            .map_err(|source| history_corrupt(height, source))?;
                        leaves.push(leaf.to_vec());
                    }
                    Ok((txn, Some(leaves)))
                })
            })
            .await
    }

    /// Reads the history proof that `plan` describes under its anchor.
    ///
    /// Returns `None` when the store does not keep light-client proofs or the
    /// anchor is not a block in this snapshot. Once the anchor matches, a
    /// missing or malformed row is store damage.
    pub async fn history_proof(
        &self,
        plan: &HistoryProofPlan,
    ) -> Result<Option<HistoryProof>, PostgresStoreError> {
        self.shared.pool.check_admission()?;
        let anchor = plan.anchor();
        if !self.light_client_proofs || !self.height_in_retained_window(anchor.height) {
            return Ok(None);
        }
        if plan
            .heights()
            .iter()
            .chain(plan.committing_heights())
            .any(|&height| height > anchor.height)
        {
            return Err(PostgresStoreError::InvalidRequest {
                reason: "a history proof plan reads above its anchor".to_owned(),
            });
        }
        let omitted_solution_bytes =
            fixed_row_solution_bytes(self.network(), self.raw_blob_retention).unwrap_or_default();
        let sources = self
            .load_proof_sources(plan, omitted_solution_bytes)
            .await?;
        if sources.header(anchor.height)?.block_hash != anchor.hash {
            return Ok(None);
        }
        if let Some(&height) = plan
            .heights()
            .iter()
            .find(|height| !sources.rows.contains_key(height))
        {
            return Err(missing(ArtifactFamily::BlockHeader, height, "history row"));
        }
        let headers =
            Box::pin(self.committing_headers(&sources, plan.committing_heights())).await?;
        plan.assemble_from_prefixes(&sources.rows, &headers, omitted_solution_bytes)
            .map(Some)
            .map_err(|source| history_corrupt(anchor.height, source))
    }

    /// Reads headers, history rows, and raw block locations in one pinned transaction.
    ///
    /// The rows and raw locations are read only if the anchor
    /// is a block of the store, so a request under an unknown anchor reads
    /// nothing more than its headers in the same round trip.
    async fn load_proof_sources(
        &self,
        plan: &HistoryProofPlan,
        omitted_solution_bytes: u16,
    ) -> Result<ProofSources, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pin = self.snapshot_pin();
        let full_blocks = self.raw_blob_retention.full_blocks();
        let selection = ProofRowSelection {
            heights: to_sql_heights(plan.heights()),
            header_heights: to_sql_heights(plan.committing_heights()),
            omitted_solution_bytes,
        };
        let anchor = AnchorGate::new(plan.anchor());
        self.shared
            .pool
            .with_read_transaction("reading light-client proof sources", move |txn| {
                Box::pin(async move {
                    // A failed statement fails every later one, so poll in
                    // statement order to report the first failure.
                    let ((), headers, rows, raw) = tokio::try_join!(
                        biased;
                        verify_pinned_branch_in_txn(&txn, &schema, &pin),
                        load_headers_map_for_heights(&txn, &schema, &selection.header_heights),
                        load_history_rows(&txn, &schema, &selection, &anchor),
                        async {
                            if full_blocks {
                                load_raw_header_sources(&txn, &schema, &selection.header_heights, &anchor)
                                    .await
                            } else {
                                Ok(RawHeaderSources::default())
                            }
                        },
                    )?;
                    Ok((txn, ProofSources { headers, rows, raw }))
                })
            })
            .await
    }

    // A cross-upgrade proof may need several independent settled segments.
    // Match the four concurrent range reads used by the segment reader.
    async fn committing_headers(
        &self,
        sources: &ProofSources,
        heights: &[BlockHeight],
    ) -> Result<BTreeMap<BlockHeight, Vec<u8>>, PostgresStoreError> {
        let fetch = |height: Option<BlockHeight>| async move {
            let Some(height) = height else {
                return Ok(None);
            };
            let header = self.consensus_header_from(sources, height).await?;
            Ok::<_, PostgresStoreError>(Some((height, header)))
        };
        let mut headers = BTreeMap::new();
        for chunk in heights.chunks(4) {
            let mut chunk = chunk.iter().copied();
            let batch: [_; 4] = tokio::try_join!(
                fetch(chunk.next()),
                fetch(chunk.next()),
                fetch(chunk.next()),
                fetch(chunk.next()),
            )?
            .into();
            headers.extend(batch.into_iter().flatten());
        }
        Ok(headers)
    }

    /// Reassembles the consensus header at `height` from its row and, on a
    /// full-block store, its raw block.
    async fn consensus_header_from(
        &self,
        sources: &ProofSources,
        height: BlockHeight,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        let header = sources.header(height)?;
        let row = sources
            .rows
            .get(&height)
            .ok_or_else(|| missing(ArtifactFamily::BlockHeader, height, "history row"))?;
        self.checked_header_bytes(header, row, &sources.raw).await
    }

    async fn checked_header_bytes(
        &self,
        header: &BlockHeaderArtifact,
        row: &[u8],
        raw_sources: &RawHeaderSources,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        let height = header.height;
        let raw = if self.raw_blob_retention.full_blocks() {
            Some(self.raw_header_bytes(raw_sources, header).await?)
        } else {
            None
        };
        consensus_header(header, row, raw.as_deref())
            .map_err(|source| history_corrupt(height, source))
    }

    /// Reads the raw bytes that begin with the consensus header of `header`'s block.
    async fn raw_header_bytes(
        &self,
        raw: &RawHeaderSources,
        header: &BlockHeaderArtifact,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        if let Some(prefix) = raw.live_prefixes.get(&header.height) {
            return Ok(prefix.clone());
        }
        let desc = raw
            .descriptors
            .iter()
            .find(|desc| header.height >= desc.start_height && header.height <= desc.end_height)
            .ok_or_else(|| missing(ArtifactFamily::BlockBlob, header.height, "raw block"))?;
        read_settled_consensus_header(
            SegmentReadTarget {
                cache: &self.shared.index_cache,
                blob_store: self.shared.blob_store.as_ref(),
                network: self.shared.network,
                desc,
            },
            header,
        )
        .await
    }
}

// The descriptor decoder reads the leading columns by position. Lean
// stores need neither a live block lookup nor a segment descriptor.
fn header_point_sql(schema: &str, predicate: &str, full: bool) -> String {
    let (columns, joins) = if full {
        (
            format!(
                "segment.*, substring(tail.raw_block_bytes FROM 1 FOR {MAX_CONSENSUS_HEADER_BYTES}) AS prefix,"
            ),
            format!(
                "LEFT JOIN {schema}.live_tail_block tail ON tail.height = b.height
                 LEFT JOIN LATERAL (
                    SELECT {SEGMENT_DESCRIPTOR_COLUMNS} FROM {schema}.settled_segment_catalog
                    WHERE start_height <= b.height AND tail.raw_block_bytes IS NULL
                    ORDER BY start_height DESC LIMIT 1
                 ) segment ON segment.end_height >= b.height"
            ),
        )
    } else {
        (String::new(), String::new())
    };
    format!(
        "SELECT {columns} b.height, b.block_hash, b.header_bytes, proof.proof_row
         FROM {schema}.block_header b
         LEFT JOIN {schema}.light_client_proof proof ON proof.height = b.height
         {joins}
         WHERE {predicate} AND b.height <= $1"
    )
}

#[derive(Clone, Copy)]
struct AnchorGate {
    height: i64,
    hash: [u8; 32],
}

impl AnchorGate {
    fn new(anchor: BlockId) -> Self {
        Self {
            height: i64::from(anchor.height.value()),
            hash: anchor.hash.as_bytes(),
        }
    }

    fn condition(schema: &str, first: usize) -> String {
        let second = first + 1;
        format!(
            "EXISTS (SELECT 1 FROM {schema}.block_header \
             WHERE height = ${first} AND block_hash = ${second})"
        )
    }
}

fn to_sql_heights(heights: &[BlockHeight]) -> Vec<i64> {
    heights
        .iter()
        .map(|height| i64::from(height.value()))
        .collect()
}

#[derive(Clone)]
struct ProofRowSelection {
    heights: Vec<i64>,
    header_heights: Vec<i64>,
    omitted_solution_bytes: u16,
}

async fn load_history_rows(
    txn: &Transaction<'_>,
    schema: &str,
    selection: &ProofRowSelection,
    anchor: &AnchorGate,
) -> Result<BTreeMap<BlockHeight, Vec<u8>>, PostgresStoreError> {
    let sql = format!(
        "SELECT height, CASE WHEN $5 = 0 OR height = ANY($4) THEN proof_row
                     ELSE substring(proof_row FROM 1 FOR GREATEST(0, octet_length(proof_row) - $5))
                     END FROM {schema}.light_client_proof \
         WHERE height = ANY($1) AND {}",
        AnchorGate::condition(schema, 2)
    );
    let rows = txn
        .query_typed(
            &sql,
            &[
                (&selection.heights, Type::INT8_ARRAY),
                (&anchor.height, Type::INT8),
                (&anchor.hash.as_slice(), Type::BYTEA),
                (&selection.header_heights, Type::INT8_ARRAY),
                (&i32::from(selection.omitted_solution_bytes), Type::INT4),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading light_client_proof rows", &err))?;
    rows.into_iter()
        .map(|row| {
            let height = i64_to_u32(row.get(0), ArtifactFamily::BlockHeader, "height")?;
            Ok((BlockHeight::new(height), row.get(1)))
        })
        .collect()
}

/// Locates raw blocks: a bounded header prefix from the live tail, else the settled
/// segment that holds the block.
async fn load_raw_header_sources(
    txn: &Transaction<'_>,
    schema: &str,
    heights: &[i64],
    anchor: &AnchorGate,
) -> Result<RawHeaderSources, PostgresStoreError> {
    let live_sql = format!(
        "SELECT height, substring(raw_block_bytes FROM 1 FOR $2) FROM {schema}.live_tail_block \
         WHERE height = ANY($1) AND raw_block_bytes IS NOT NULL AND {}",
        AnchorGate::condition(schema, 3)
    );
    let segment_sql = format!(
        "SELECT segment.* FROM unnest($1::int8[]) AS wanted(height) \
         CROSS JOIN LATERAL ( \
             SELECT {SEGMENT_DESCRIPTOR_COLUMNS} FROM {schema}.settled_segment_catalog \
             WHERE start_height <= wanted.height ORDER BY start_height DESC LIMIT 1 \
         ) segment \
         WHERE segment.end_height >= wanted.height AND {}",
        AnchorGate::condition(schema, 2)
    );
    let (live_rows, segment_rows) = tokio::try_join!(
        biased;
        async {
            txn.query_typed(
                &live_sql,
                &[
                    (&heights, Type::INT8_ARRAY),
                    (&MAX_CONSENSUS_HEADER_BYTES, Type::INT4),
                    (&anchor.height, Type::INT8),
                    (&anchor.hash.as_slice(), Type::BYTEA),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("reading live_tail_block header prefixes", &err))
        },
        async {
            txn.query_typed(
                &segment_sql,
                &[
                    (&heights, Type::INT8_ARRAY),
                    (&anchor.height, Type::INT8),
                    (&anchor.hash.as_slice(), Type::BYTEA),
                ],
            )
            .await
                .map_err(|err| {
                    PostgresStoreError::sql("locating settled raw blocks for headers", &err)
                })
        },
    )?;
    let mut live_prefixes = HashMap::with_capacity(live_rows.len());
    for row in live_rows {
        let height = i64_to_u32(row.get(0), ArtifactFamily::BlockBlob, "height")?;
        let _ = live_prefixes.insert(BlockHeight::new(height), row.get(1));
    }
    let mut descriptors = segment_rows
        .iter()
        .map(parse_segment_descriptor_row)
        .collect::<Result<Vec<_>, _>>()?;
    descriptors.sort_unstable_by_key(|desc| desc.start_height);
    descriptors.dedup_by_key(|desc| desc.start_height);
    Ok(RawHeaderSources {
        live_prefixes,
        descriptors,
    })
}

/// A row the stored proof contract requires is absent from the pinned view.
fn missing(family: ArtifactFamily, height: BlockHeight, what: &str) -> PostgresStoreError {
    PostgresStoreError::corrupt(
        family,
        format!(
            "{what} at height {} is missing from a light-client proof store",
            height.value()
        ),
    )
}

/// Stored history data that cannot form a header or proof.
fn history_corrupt(height: BlockHeight, source: HistoryError) -> PostgresStoreError {
    PostgresStoreError::corrupt(
        ArtifactFamily::BlockHeader,
        format!(
            "light-client history data at height {} is invalid: {source}",
            height.value()
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PostgresPoolConfig, connection::PostgresClientPool};

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn only_committing_rows_send_their_solutions() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let pool = PostgresClientPool::new(PostgresPoolConfig::new(url.into(), "public"))?;
        pool.with_write_transaction("testing proof row projections", |txn| {
            Box::pin(async move {
                txn.batch_execute(
                    "CREATE TEMP TABLE block_header(height BIGINT PRIMARY KEY, block_hash BYTEA) ON COMMIT DROP;
                     INSERT INTO block_header VALUES (9, decode(repeat('01', 32), 'hex'));
                     CREATE TEMP TABLE light_client_proof(height BIGINT PRIMARY KEY, proof_row BYTEA) ON COMMIT DROP;
                     INSERT INTO light_client_proof SELECT h, decode(repeat('ab', 350), 'hex') ||
                         decode(repeat('cc', 1344), 'hex') FROM generate_series(5,9) h;"
                ).await.map_err(|e| PostgresStoreError::sql("creating proof row fixtures",&e))?;
                let mut selection = ProofRowSelection {
                    heights: vec![5, 6, 8, 9],
                    header_heights: vec![6, 9],
                    omitted_solution_bytes: 1_344,
                };
                let anchor = AnchorGate {height:9,hash:[1;32]};
                let prefixes=load_history_rows(&txn, "pg_temp", &selection, &anchor).await?;
                selection.omitted_solution_bytes=0;
                let complete=load_history_rows(&txn, "pg_temp", &selection, &anchor).await?;
                assert_eq!(prefixes.len(),4);
                for (height, row) in &prefixes {
                    let stored=&complete[height];
                    assert_eq!(stored.len(),350+1_344);
                    if matches!(height.value(),6 | 9) {
                        assert_eq!(row,stored);
                    } else {
                        assert_eq!(row,&stored[..350]);
                    }
                }
                let absent=AnchorGate {height:9,hash:[2;32]};
                assert!(load_history_rows(&txn, "pg_temp", &selection, &absent).await?.is_empty());
                Ok((txn, ()))
            })
        }).await?;
        Ok(())
    }
}
