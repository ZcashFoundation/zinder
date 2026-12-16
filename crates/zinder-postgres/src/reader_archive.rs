//! Displaced-block archive and wallet chain-event history queries for `PostgresCanonicalSnapshot`.

use std::num::NonZeroU32;

use tokio_postgres::types::Type;
use tokio_postgres::{Row, Transaction};
use zinder_core::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainEpoch,
    ChainEpochId, DisplacedBlock, DisplacedBlockArchiveCoverage, DisplacedRootArchiveCoverage,
    DisplacedRootCandidate, FinalNoteCommitmentRoot, Network, TransactionId, UnixTimestampMillis,
};
use zinder_store::{
    ArchivedDisplacedBlockSummary, ArtifactFamily, CHAIN_EVENT_LOCATOR_MAX, ChainEpochCommitted,
    ChainEvent, ChainEventCursorAnchor, ChainEventCursorPayload, ChainEventEnvelope,
    ChainEventLocator, ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
    ChainRangeReverted, DisplacedBlockCursor, DisplacedBlockSummaryPage, DisplacedFinalRootPage,
    DisplacedRootCursor, EventStreamStartPosition, StoreLineageId, StreamCursorError,
    StreamCursorTokenV1, chain_event_family_tip,
};

use crate::PostgresStoreError;
use crate::encoding::{
    PersistedChainEventRecord, PersistedDisplacedDetail, PersistedDisplacedSummary,
    decode_block_header_bytes, decode_canonical_replay_for_block, decode_displaced_roots_tuple,
    decode_frontiers_bytes, i16_to_protocol, i64_to_u32, i64_to_u64, protocol_to_i16,
    slice_to_array32, u64_to_i64,
};

/// Shared snapshot identity needed for displaced archive and wallet event decoding.
#[derive(Clone)]
pub(crate) struct ArchiveReadIdentity {
    pub(crate) network: Network,
    pub(crate) cursor_auth_key: [u8; 32],
    pub(crate) artifact_schema_version: ArtifactSchemaVersion,
    pub(crate) current_epoch: ChainEpoch,
    pub(crate) visible_event_sequence: u64,
}

pub(crate) async fn read_displaced_block_summary_page(
    txn: &Transaction<'_>,
    schema: &str,
    max_seq: u64,
    after: Option<DisplacedBlockCursor>,
    limit: NonZeroU32,
) -> Result<DisplacedBlockSummaryPage, PostgresStoreError> {
    let fetch_limit = i64::from(limit.get().saturating_add(1));
    let rows = query_displaced_summary_rows(txn, schema, max_seq, after, fetch_limit).await?;
    let page_cap = limit.get() as usize;
    let has_more = rows.len() > page_cap;
    let mut blocks = Vec::with_capacity(rows.len().min(page_cap));
    let mut last_cursor = None;

    for row in rows.into_iter().take(page_cap) {
        let parsed = parse_displaced_summary_row(&row)?;
        last_cursor = Some(DisplacedBlockCursor::from_position(
            parsed.displacement_event_sequence,
            parsed.header.height,
            parsed.block_hash,
        ));
        blocks.push(parsed);
    }

    let next_cursor = if has_more { last_cursor } else { None };
    Ok(DisplacedBlockSummaryPage {
        blocks,
        has_more,
        next_cursor,
    })
}

async fn query_displaced_summary_rows(
    txn: &Transaction<'_>,
    schema: &str,
    max_seq: u64,
    after: Option<DisplacedBlockCursor>,
    fetch_limit: i64,
) -> Result<Vec<tokio_postgres::Row>, PostgresStoreError> {
    let max_seq_i64 = u64_to_i64(max_seq, "max displacement_event_sequence")?;
    if let Some(cursor) = after {
        let cur_seq = u64_to_i64(cursor.event_sequence(), "cursor.event_sequence")?;
        let cur_h = i64::from(cursor.height().value());
        let cur_hash = cursor.block_hash().as_bytes();
        let sql = format!(
            "SELECT displacement_event_sequence, block_height, block_hash, summary_payload \
             FROM {schema}.displaced_block \
             WHERE displacement_event_sequence <= $1 \
               AND (displacement_event_sequence, block_height, block_hash) < ($2, $3, $4) \
             ORDER BY displacement_event_sequence DESC, block_height DESC, block_hash DESC \
             LIMIT $5"
        );
        return txn
            .query_typed(
                &sql,
                &[
                    (&max_seq_i64, Type::INT8),
                    (&cur_seq, Type::INT8),
                    (&cur_h, Type::INT8),
                    (&cur_hash.as_slice(), Type::BYTEA),
                    (&fetch_limit, Type::INT8),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("querying paged displaced_block", &err));
    }
    let sql = format!(
        "SELECT displacement_event_sequence, block_height, block_hash, summary_payload \
         FROM {schema}.displaced_block \
         WHERE displacement_event_sequence <= $1 \
         ORDER BY displacement_event_sequence DESC, block_height DESC, block_hash DESC \
         LIMIT $2"
    );
    txn.query_typed(
        &sql,
        &[(&max_seq_i64, Type::INT8), (&fetch_limit, Type::INT8)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("querying newest displaced_block", &err))
}

fn parse_displaced_summary_row(
    row: &tokio_postgres::Row,
) -> Result<ArchivedDisplacedBlockSummary, PostgresStoreError> {
    let seq = i64_to_u64(
        row.get(0),
        ArtifactFamily::CompactBlock,
        "displacement_event_sequence",
    )?;
    let _height = BlockHeight::new(i64_to_u32(
        row.get(1),
        ArtifactFamily::CompactBlock,
        "block_height",
    )?);
    let hash_raw: &[u8] = row.get(2);
    let hash = BlockHash::from_bytes(slice_to_array32(
        hash_raw,
        ArtifactFamily::CompactBlock,
        "block_hash",
    )?);
    let summary_bytes: &[u8] = row.get(3);
    let summary: PersistedDisplacedSummary =
        serde_json::from_slice(summary_bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let header = decode_block_header_bytes(&summary.header_bytes)?;
    let transaction_ids = summary
        .transaction_ids
        .into_iter()
        .map(TransactionId::from_bytes)
        .collect();
    Ok(ArchivedDisplacedBlockSummary {
        block_hash: hash,
        header,
        transaction_ids,
        coinbase_outputs: summary
            .coinbase_outputs
            .into_iter()
            .map(Into::into)
            .collect(),
        displacement_event_sequence: seq,
        displacement_epoch: ChainEpochId::new(summary.displacement_epoch_id),
        displaced_at: UnixTimestampMillis::new(summary.displaced_at_ms),
    })
}

pub(crate) async fn read_displaced_block_count(
    txn: &Transaction<'_>,
    schema: &str,
    max_seq: u64,
) -> Result<u64, PostgresStoreError> {
    let max_seq_i64 = u64_to_i64(max_seq, "max displacement_event_sequence")?;
    let sql = format!(
        "SELECT COUNT(*)::INT8 FROM {schema}.displaced_block WHERE displacement_event_sequence <= $1"
    );
    let row = txn
        .query_typed_one(&sql, &[(&max_seq_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("counting displaced_block rows", &err))?;
    i64_to_u64(
        row.get(0),
        ArtifactFamily::CompactBlock,
        "displaced_block_count",
    )
}

pub(crate) async fn read_displaced_block_archive_coverage(
    txn: &Transaction<'_>,
    schema: &str,
    max_seq: u64,
) -> Result<Option<DisplacedBlockArchiveCoverage>, PostgresStoreError> {
    let max_seq_i64 = u64_to_i64(max_seq, "max displacement_event_sequence")?;
    let sql = format!(
        "SELECT displacement_event_sequence, summary_payload \
         FROM {schema}.displaced_block \
         WHERE displacement_event_sequence <= $1 \
         ORDER BY displacement_event_sequence ASC LIMIT 1"
    );
    let Some(row) = txn
        .query_typed_opt(&sql, &[(&max_seq_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading displaced_block coverage", &err))?
    else {
        return Ok(None);
    };
    let activation_seq = i64_to_u64(
        row.get(0),
        ArtifactFamily::CompactBlock,
        "activation_event_sequence",
    )?;
    let summary_bytes: &[u8] = row.get(1);
    let summary: PersistedDisplacedSummary =
        serde_json::from_slice(summary_bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    Ok(Some(DisplacedBlockArchiveCoverage {
        activation_event_sequence: activation_seq,
        activation_epoch: ChainEpochId::new(summary.displacement_epoch_id),
        activated_at: UnixTimestampMillis::new(summary.displaced_at_ms),
    }))
}

pub(crate) async fn read_displaced_block_by_hash(
    txn: &Transaction<'_>,
    schema: &str,
    max_seq: u64,
    block_hash: BlockHash,
) -> Result<Option<DisplacedBlock>, PostgresStoreError> {
    let max_seq_i64 = u64_to_i64(max_seq, "max displacement_event_sequence")?;
    let hash_bytes = block_hash.as_bytes();
    let sql = format!(
        "SELECT displacement_event_sequence, summary_payload, detail_payload \
         FROM {schema}.displaced_block \
         WHERE block_hash = $1 AND displacement_event_sequence <= $2 \
         ORDER BY displacement_event_sequence DESC LIMIT 1"
    );
    let Some(row) = txn
        .query_typed_opt(
            &sql,
            &[
                (&hash_bytes.as_slice(), Type::BYTEA),
                (&max_seq_i64, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("looking up displaced_block by hash", &err))?
    else {
        return Ok(None);
    };
    let seq = i64_to_u64(
        row.get(0),
        ArtifactFamily::CompactBlock,
        "displacement_event_sequence",
    )?;
    let summary_bytes: &[u8] = row.get(1);
    let detail_bytes: &[u8] = row.get(2);
    let summary: PersistedDisplacedSummary =
        serde_json::from_slice(summary_bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let detail: PersistedDisplacedDetail = serde_json::from_slice(detail_bytes).map_err(|err| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
    })?;
    let header = decode_block_header_bytes(&summary.header_bytes)?;
    let _facts = decode_canonical_replay_for_block(&detail.canonical_replay_bytes)?;
    let transaction_ids = summary
        .transaction_ids
        .into_iter()
        .map(TransactionId::from_bytes)
        .collect();
    let final_note_commitment_roots =
        decode_displaced_roots_tuple(header.height, detail.final_roots);
    Ok(Some(DisplacedBlock {
        block_hash,
        header,
        transaction_ids,
        coinbase_outputs: summary
            .coinbase_outputs
            .into_iter()
            .map(Into::into)
            .collect(),
        raw_block_bytes: detail.raw_block_bytes,
        final_note_commitment_roots,
        displacement_event_sequence: seq,
        displacement_epoch: ChainEpochId::new(detail.displacement_epoch_id),
        displaced_at: UnixTimestampMillis::new(detail.displaced_at_ms),
    }))
}

pub(crate) struct DisplacedRootPageQuery {
    pub(crate) max_seq: u64,
    pub(crate) root: FinalNoteCommitmentRoot,
    pub(crate) after: Option<DisplacedRootCursor>,
    pub(crate) limit: NonZeroU32,
}

pub(crate) async fn search_displaced_roots_page(
    txn: &Transaction<'_>,
    schema: &str,
    query: DisplacedRootPageQuery,
) -> Result<DisplacedFinalRootPage, PostgresStoreError> {
    let fetch_limit = i64::from(query.limit.get().saturating_add(1));
    let rows = query_displaced_root_rows(txn, schema, &query, fetch_limit).await?;
    let page_cap = query.limit.get() as usize;
    let has_more = rows.len() > page_cap;
    let scanned_work = rows.len();
    let mut matches = Vec::with_capacity(scanned_work.min(page_cap));
    let mut last_cursor = None;

    for row in rows.into_iter().take(page_cap) {
        let candidate = parse_displaced_root_candidate(&row, query.root)?;
        last_cursor = Some(DisplacedRootCursor::from_position(
            candidate.displacement_event_sequence,
            candidate.block_id.height,
            candidate.block_id.hash,
            Some(candidate.protocol),
        ));
        matches.push(candidate);
    }

    let coverage = read_root_archive_coverage(txn, schema, query.max_seq).await?;
    Ok(DisplacedFinalRootPage {
        matches,
        has_more,
        next_cursor: has_more.then_some(last_cursor).flatten(),
        coverage,
        scan_complete: !has_more,
        scanned_work,
    })
}

async fn query_displaced_root_rows(
    txn: &Transaction<'_>,
    schema: &str,
    query: &DisplacedRootPageQuery,
    fetch_limit: i64,
) -> Result<Vec<tokio_postgres::Row>, PostgresStoreError> {
    let max_seq_i64 = u64_to_i64(query.max_seq, "max displacement_event_sequence")?;
    let root_bytes = query.root.as_bytes();
    if let Some(cursor) = query.after {
        let cur_seq = u64_to_i64(cursor.event_sequence(), "cursor.event_sequence")?;
        let cur_h = i64::from(cursor.height().value());
        let cur_hash = cursor.block_hash().as_bytes();
        let cur_proto = cursor
            .protocol()
            .map(protocol_to_i16)
            .transpose()?
            .unwrap_or(i16::MAX);
        let sql = format!(
            "SELECT r.protocol, r.displacement_event_sequence, r.block_height, r.block_hash, \
                    d.summary_payload \
             FROM {schema}.displaced_root r \
             JOIN {schema}.displaced_block d \
               ON d.displacement_event_sequence = r.displacement_event_sequence \
              AND d.block_height = r.block_height \
              AND d.block_hash = r.block_hash \
             WHERE r.final_root_bytes = $1 \
               AND r.displacement_event_sequence <= $2 \
               AND (r.displacement_event_sequence, r.block_height, r.block_hash, r.protocol) < ($3, $4, $5, $6) \
             ORDER BY r.displacement_event_sequence DESC, r.block_height DESC, r.block_hash DESC, r.protocol DESC \
             LIMIT $7"
        );
        return txn
            .query_typed(
                &sql,
                &[
                    (&root_bytes.as_slice(), Type::BYTEA),
                    (&max_seq_i64, Type::INT8),
                    (&cur_seq, Type::INT8),
                    (&cur_h, Type::INT8),
                    (&cur_hash.as_slice(), Type::BYTEA),
                    (&cur_proto, Type::INT2),
                    (&fetch_limit, Type::INT8),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("querying paged displaced_root", &err));
    }
    let sql = format!(
        "SELECT r.protocol, r.displacement_event_sequence, r.block_height, r.block_hash, \
                d.summary_payload \
         FROM {schema}.displaced_root r \
         JOIN {schema}.displaced_block d \
           ON d.displacement_event_sequence = r.displacement_event_sequence \
          AND d.block_height = r.block_height \
          AND d.block_hash = r.block_hash \
         WHERE r.final_root_bytes = $1 AND r.displacement_event_sequence <= $2 \
         ORDER BY r.displacement_event_sequence DESC, r.block_height DESC, r.block_hash DESC, r.protocol DESC \
         LIMIT $3"
    );
    txn.query_typed(
        &sql,
        &[
            (&root_bytes.as_slice(), Type::BYTEA),
            (&max_seq_i64, Type::INT8),
            (&fetch_limit, Type::INT8),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("querying initial displaced_root", &err))
}

fn parse_displaced_root_candidate(
    row: &tokio_postgres::Row,
    root: FinalNoteCommitmentRoot,
) -> Result<DisplacedRootCandidate, PostgresStoreError> {
    let protocol = i16_to_protocol(row.get(0), ArtifactFamily::CompactBlock)?;
    let seq = i64_to_u64(
        row.get(1),
        ArtifactFamily::CompactBlock,
        "displacement_event_sequence",
    )?;
    let height = BlockHeight::new(i64_to_u32(
        row.get(2),
        ArtifactFamily::CompactBlock,
        "block_height",
    )?);
    let hash_raw: &[u8] = row.get(3);
    let hash = BlockHash::from_bytes(slice_to_array32(
        hash_raw,
        ArtifactFamily::CompactBlock,
        "block_hash",
    )?);
    let summary_bytes: &[u8] = row.get(4);
    let summary: PersistedDisplacedSummary =
        serde_json::from_slice(summary_bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let header = decode_block_header_bytes(&summary.header_bytes)?;
    Ok(DisplacedRootCandidate {
        block_id: BlockId::new(height, hash),
        protocol,
        root,
        displacement_event_sequence: seq,
        displacement_epoch: ChainEpochId::new(summary.displacement_epoch_id),
        block_time_unix_seconds: header.block_time,
    })
}

async fn read_root_archive_coverage(
    txn: &Transaction<'_>,
    schema: &str,
    max_seq: u64,
) -> Result<Option<DisplacedRootArchiveCoverage>, PostgresStoreError> {
    let max_seq_i64 = u64_to_i64(max_seq, "max displacement_event_sequence")?;
    let sql = format!(
        "SELECT MIN(d.displacement_event_sequence), COUNT(*)::INT8, \
                (SELECT d2.summary_payload FROM {schema}.displaced_block d2 \
                 WHERE d2.displacement_event_sequence <= $1 \
                 ORDER BY d2.displacement_event_sequence ASC, d2.block_height ASC, d2.block_hash ASC \
                 LIMIT 1) \
         FROM {schema}.displaced_block d \
         WHERE d.displacement_event_sequence <= $1"
    );
    let row = txn
        .query_typed_one(&sql, &[(&max_seq_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading displaced root archive coverage", &err))?;
    let min_seq: Option<i64> = row.get(0);
    let Some(first_seq_raw) = min_seq else {
        return Ok(None);
    };
    let captured_count = i64_to_u64(
        row.get(1),
        ArtifactFamily::CompactBlock,
        "captured_block_count",
    )?;
    if captured_count == 0 {
        return Ok(None);
    }
    let activation_seq = i64_to_u64(
        first_seq_raw,
        ArtifactFamily::CompactBlock,
        "activation_event_sequence",
    )?;
    let summary_raw: Option<&[u8]> = row.get(2);
    let summary: Option<PersistedDisplacedSummary> = summary_raw
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
    let (activation_epoch, activated_at) = summary.map_or_else(
        || {
            (
                ChainEpochId::new(activation_seq),
                UnixTimestampMillis::new(0),
            )
        },
        |first_s| {
            (
                ChainEpochId::new(first_s.displacement_epoch_id),
                UnixTimestampMillis::new(first_s.displaced_at_ms),
            )
        },
    );
    Ok(Some(DisplacedRootArchiveCoverage {
        activation_event_sequence: activation_seq,
        activation_epoch,
        activated_at,
        captured_block_count: captured_count,
        root_artifact_unavailable_count: 0,
    }))
}

pub(crate) async fn resolve_wallet_chain_event_stream_start_txn(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    start: EventStreamStartPosition,
    requested_family: ChainEventStreamFamily,
) -> Result<ChainEventStreamResume, PostgresStoreError> {
    match start {
        EventStreamStartPosition::AfterCursor(cursor) => {
            let payload = decode_wallet_event_cursor(identity, &cursor)?;
            if requested_family != ChainEventStreamFamily::Visible
                && requested_family != payload.family
            {
                return Err(PostgresStoreError::EventCursorInvalid {
                    reason: "request family does not match the cursor's encoded family",
                });
            }
            Ok(ChainEventStreamResume {
                cursor: Some(cursor),
                family: payload.family,
            })
        }
        EventStreamStartPosition::EarliestRetained => Ok(ChainEventStreamResume {
            cursor: None,
            family: requested_family,
        }),
        EventStreamStartPosition::LiveTail => {
            if identity.visible_event_sequence == 0 {
                return Ok(ChainEventStreamResume {
                    cursor: None,
                    family: requested_family,
                });
            }
            let cursor =
                mint_head_wallet_event_cursor(txn, schema, identity, requested_family).await?;
            Ok(ChainEventStreamResume {
                cursor: Some(cursor),
                family: requested_family,
            })
        }
    }
}

/// Reads the snapshot's epoch together with the cursor that resumes
/// `family`'s stream exactly after it.
pub(crate) async fn read_wallet_chain_event_resume_point_txn(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    family: ChainEventStreamFamily,
) -> Result<ChainEventsResumePoint, PostgresStoreError> {
    let resume_cursor = mint_head_wallet_event_cursor(txn, schema, identity, family).await?;
    let store_lineage_id = StoreLineageId::from_cursor_auth_key(identity.cursor_auth_key)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string()))?;
    Ok(ChainEventsResumePoint {
        chain_epoch: identity.current_epoch,
        through_block: chain_event_family_tip(identity.current_epoch, family),
        resume_cursor,
        store_lineage_id,
    })
}

async fn mint_head_wallet_event_cursor(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    family: ChainEventStreamFamily,
) -> Result<StreamCursorTokenV1, PostgresStoreError> {
    mint_wallet_event_cursor(
        txn,
        schema,
        identity,
        EventCursorMintTarget {
            epoch: identity.current_epoch,
            family,
            event_sequence: identity.visible_event_sequence,
        },
    )
    .await
}

fn decode_wallet_event_cursor(
    identity: &ArchiveReadIdentity,
    cursor: &StreamCursorTokenV1,
) -> Result<ChainEventCursorPayload, PostgresStoreError> {
    cursor
        .decode_chain_event(identity.network, identity.cursor_auth_key)
        .map_err(|error| {
            if matches!(error, StreamCursorError::StoreLineageMismatch) {
                PostgresStoreError::EventCursorStoreReplaced {
                    reason: "cursor was issued by another store lineage",
                }
            } else {
                PostgresStoreError::EventCursorInvalid {
                    reason: "cursor token failed validation",
                }
            }
        })
}

/// Refuses a cursor whose tip is not the tip its family followed in the
/// epoch its event committed.
///
/// The writer mints every cursor of its lineage at exactly that tip and never
/// deletes `chain_epoch` rows, so a different tip means another history
/// numbered the cursor, such as a restored backup that re-ingested past it.
async fn check_cursor_history(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    payload: &ChainEventCursorPayload,
) -> Result<(), PostgresStoreError> {
    let chain_epoch = read_cursor_epoch(txn, schema, identity, payload.event_sequence).await?;
    let tip = chain_event_family_tip(chain_epoch, payload.family);
    if payload.locator.tip()
        != (ChainEventCursorAnchor {
            height: tip.height,
            hash: tip.hash,
        })
    {
        return Err(PostgresStoreError::EventCursorStoreReplaced {
            reason: "cursor tip does not match its historical chain epoch",
        });
    }
    Ok(())
}

/// Reads the epoch a cursor's event committed. Every event at or below the
/// visible head has one, because `chain_epoch` rows are never deleted.
async fn read_cursor_epoch(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    event_sequence: u64,
) -> Result<ChainEpoch, PostgresStoreError> {
    read_epoch_of_event(txn, schema, identity, event_sequence)
        .await?
        .ok_or_else(|| {
            PostgresStoreError::corrupt(
                ArtifactFamily::BlockHeader,
                format!("chain event {event_sequence} has no chain epoch"),
            )
        })
}

pub(crate) struct WalletChainEventHistoryQuery {
    pub(crate) from_cursor: Option<StreamCursorTokenV1>,
    pub(crate) family: ChainEventStreamFamily,
    pub(crate) max_events: NonZeroU32,
}

pub(crate) async fn read_wallet_chain_event_history_txn(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    query: WalletChainEventHistoryQuery,
) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
    // A prune can commit after the snapshot was admitted. Reading the floor in
    // the page's repeatable-read transaction keeps it consistent with the rows.
    let oldest_retained_sequence = read_retention_floor(txn, schema).await?;
    let Some(cursor) = query.from_cursor else {
        return read_retained_events(
            txn,
            schema,
            identity,
            RetainedEventsWindow {
                start_seq: oldest_retained_sequence,
                family: query.family,
                max_events: query.max_events,
            },
        )
        .await;
    };
    let payload = decode_wallet_event_cursor(identity, &cursor)?;
    if payload.event_sequence == 0 || payload.event_sequence > identity.visible_event_sequence {
        return Err(PostgresStoreError::EventCursorInvalid {
            reason: "cursor sequence is outside canonical history",
        });
    }
    check_cursor_history(txn, schema, identity, &payload).await?;
    let start_seq =
        payload
            .event_sequence
            .checked_add(1)
            .ok_or(PostgresStoreError::EventCursorInvalid {
                reason: "cursor sequence cannot advance",
            })?;
    let tip = payload.locator.tip();
    let tip_canonical =
        anchor_is_canonical(txn, schema, identity.current_epoch.visible_tip_height, tip).await?;
    if payload.family == ChainEventStreamFamily::Settled && !tip_canonical {
        return Err(PostgresStoreError::EventCursorExpired {
            event_sequence: payload.event_sequence,
            oldest_retained_sequence,
        });
    }
    if start_seq >= oldest_retained_sequence {
        return read_retained_events(
            txn,
            schema,
            identity,
            RetainedEventsWindow {
                start_seq,
                family: payload.family,
                max_events: query.max_events,
            },
        )
        .await;
    }
    if payload.family == ChainEventStreamFamily::Settled || tip_canonical {
        return Err(PostgresStoreError::EventCursorExpired {
            event_sequence: payload.event_sequence,
            oldest_retained_sequence,
        });
    }
    resolve_locator_reorg_txn(txn, schema, identity, &payload, oldest_retained_sequence).await
}

async fn read_retention_floor(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<u64, PostgresStoreError> {
    let sql =
        format!("SELECT oldest_retained_event_sequence FROM {schema}.store_metadata WHERE id = 1");
    let row = txn
        .query_typed_one(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading the chain event retention floor", &err))?;
    i64_to_u64(
        row.get(0),
        ArtifactFamily::BlockHeader,
        "oldest_retained_event_sequence",
    )
}

async fn resolve_locator_reorg_txn(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    payload: &ChainEventCursorPayload,
    oldest_retained_sequence: u64,
) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
    for &anchor in &payload.locator.entries()[1..] {
        if anchor_is_canonical(
            txn,
            schema,
            identity.current_epoch.visible_tip_height,
            anchor,
        )
        .await?
        {
            let reorg = synthesize_wallet_reorg(
                txn,
                schema,
                identity,
                ReorgSynthesisInput {
                    payload,
                    fork_point: anchor,
                    oldest_retained_sequence,
                },
            )
            .await?;
            return Ok(vec![reorg]);
        }
    }
    Err(PostgresStoreError::EventCursorExpired {
        event_sequence: payload.event_sequence,
        oldest_retained_sequence,
    })
}

struct RetainedEventsWindow {
    start_seq: u64,
    family: ChainEventStreamFamily,
    max_events: NonZeroU32,
}

/// One retained `chain_event` row.
struct RetainedEventRow {
    event_sequence: u64,
    epoch_id: u64,
    record: PersistedChainEventRecord,
}

impl RetainedEventRow {
    fn decode(row: &Row) -> Result<Self, PostgresStoreError> {
        let raw: &[u8] = row.get(2);
        Ok(Self {
            event_sequence: i64_to_u64(row.get(0), ArtifactFamily::BlockHeader, "event_sequence")?,
            epoch_id: i64_to_u64(row.get(1), ArtifactFamily::BlockHeader, "epoch_id")?,
            record: serde_json::from_slice(raw).map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string())
            })?,
        })
    }
}

pub(crate) async fn read_retained_visible_events_after_txn(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    after_event_sequence: u64,
    max_events: NonZeroU32,
) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
    let oldest_retained_sequence = read_retention_floor(txn, schema).await?;
    let start_seq =
        after_event_sequence
            .checked_add(1)
            .ok_or(PostgresStoreError::EventCursorInvalid {
                reason: "cursor sequence cannot advance",
            })?;
    if start_seq > identity.visible_event_sequence {
        return Ok(Vec::new());
    }
    if start_seq < oldest_retained_sequence {
        return Err(PostgresStoreError::EventCursorExpired {
            event_sequence: after_event_sequence,
            oldest_retained_sequence,
        });
    }
    let rows = read_contiguous_event_rows(
        txn,
        schema,
        start_seq,
        batch_end(start_seq, u64::from(max_events.get()), identity),
    )
    .await?;
    decode_visible_event_rows(&rows, identity)
}

async fn read_retained_events(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    window: RetainedEventsWindow,
) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
    if window.start_seq > identity.visible_event_sequence {
        return Ok(Vec::new());
    }
    match window.family {
        ChainEventStreamFamily::Visible => {
            let rows = read_contiguous_event_rows(
                txn,
                schema,
                window.start_seq,
                batch_end(
                    window.start_seq,
                    u64::from(window.max_events.get()),
                    identity,
                ),
            )
            .await?;
            decode_visible_event_rows(&rows, identity)
        }
        ChainEventStreamFamily::Settled => settled_envelopes(txn, schema, identity, window).await,
    }
}

fn decode_visible_event_rows(
    rows: &[Row],
    identity: &ArchiveReadIdentity,
) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
    let ctx = crate::encoding::ChainEventDecodeContext {
        network: identity.network,
        cursor_auth_key: identity.cursor_auth_key,
        artifact_schema_version: identity.artifact_schema_version,
    };
    rows.iter()
        .map(|row| {
            let row = RetainedEventRow::decode(row)?;
            row.record.to_visible_envelope(row.event_sequence, &ctx)
        })
        .collect()
}

/// Fewest rows a Settled page reads per query while it skips transitions
/// that hold the settled tip.
const SETTLED_SCAN_BATCH_ROWS: u64 = 256;

/// Returns the last sequence of a batch of at most `batch_rows` rows from
/// `start_seq`, within the snapshot's fence.
fn batch_end(start_seq: u64, batch_rows: u64, identity: &ArchiveReadIdentity) -> u64 {
    identity
        .visible_event_sequence
        .min(start_seq.saturating_add(batch_rows.max(1) - 1))
}

/// Reads the rows from `start_seq` through `end_seq` and requires every
/// sequence to be present.
///
/// A prune deletes rows and raises the retention floor in one transaction,
/// and the page reads the floor in its own, so a page that starts at or
/// above the floor finds every row unless the store is damaged.
async fn read_contiguous_event_rows(
    txn: &Transaction<'_>,
    schema: &str,
    start_seq: u64,
    end_seq: u64,
) -> Result<Vec<Row>, PostgresStoreError> {
    let start_i64 = u64_to_i64(start_seq, "chain event start sequence")?;
    let end_i64 = u64_to_i64(end_seq, "chain event end sequence")?;
    let sql = format!(
        "SELECT event_sequence, epoch_id, payload_bytes FROM {schema}.chain_event \
         WHERE event_sequence BETWEEN $1 AND $2 ORDER BY event_sequence ASC"
    );
    let rows = txn
        .query_typed(&sql, &[(&start_i64, Type::INT8), (&end_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading chain_event history rows", &err))?;
    let mut expected_sequence = start_seq;
    for row in &rows {
        let event_sequence = i64_to_u64(row.get(0), ArtifactFamily::BlockHeader, "event_sequence")?;
        if event_sequence != expected_sequence {
            break;
        }
        expected_sequence += 1;
    }
    if expected_sequence <= end_seq {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!("retained chain event history lacks event {expected_sequence}"),
        ));
    }
    Ok(rows)
}

/// Projects contiguous rows onto the Settled family, as `RocksDB` does.
///
/// Each transition that advances the settled tip commits the blocks above the
/// previous epoch's settled tip through its own. Every other transition is
/// skipped, so the page reads bounded batches until it fills or reaches the
/// snapshot's fence.
async fn settled_envelopes(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    window: RetainedEventsWindow,
) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
    let max_events = window.max_events.get() as usize;
    let mut commits = Vec::new();
    let mut last_scanned = None;
    let mut previous_settled_tip = None;
    let mut batch_start = window.start_seq;
    let batch_rows = u64::from(window.max_events.get()).max(SETTLED_SCAN_BATCH_ROWS);
    while commits.len() < max_events && batch_start <= identity.visible_event_sequence {
        let end_seq = batch_end(batch_start, batch_rows, identity);
        let rows = read_contiguous_event_rows(txn, schema, batch_start, end_seq).await?;
        for row in &rows {
            let row = RetainedEventRow::decode(row)?;
            if row.event_sequence == window.start_seq {
                previous_settled_tip = previous_settled_tip_before(txn, schema, &row).await?;
            }
            let commit = row.record.settled_commit(
                previous_settled_tip,
                identity.network,
                identity.artifact_schema_version,
            );
            previous_settled_tip = Some(BlockHeight::new(row.record.settled_tip_height));
            last_scanned = Some((
                row.event_sequence,
                row.record
                    .chain_epoch(identity.network, identity.artifact_schema_version),
            ));
            if let Some(committed) = commit {
                commits.push((row.event_sequence, row.record.settled_tip(), committed));
                if commits.len() == max_events {
                    break;
                }
            }
        }
        batch_start = end_seq.saturating_add(1);
    }
    if commits.is_empty()
        && let Some((event_sequence, chain_epoch)) = last_scanned
    {
        // Every scanned transition held the settled tip. Moving the cursor
        // past them keeps a quiet stream from expiring with nothing missed
        // and from reading them again on every poll.
        return Ok(vec![
            cursor_advanced_envelope(txn, schema, identity, event_sequence, chain_epoch).await?,
        ]);
    }
    let tips: Vec<_> = commits.iter().map(|(_, tip, _)| *tip).collect();
    let locators = canonical_locators(txn, schema, &tips).await?;
    commits
        .into_iter()
        .zip(locators)
        .map(|((event_sequence, _, committed), locator)| {
            let cursor = authenticated_cursor(
                identity,
                ChainEventStreamFamily::Settled,
                event_sequence,
                &locator,
            )?;
            let chain_epoch = committed.chain_epoch;
            Ok(ChainEventEnvelope::new(
                cursor,
                event_sequence,
                chain_epoch,
                chain_epoch.settled_tip_height,
                ChainEvent::ChainCommitted { committed },
            ))
        })
        .collect()
}

async fn cursor_advanced_envelope(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    event_sequence: u64,
    chain_epoch: ChainEpoch,
) -> Result<ChainEventEnvelope, PostgresStoreError> {
    let cursor = mint_wallet_event_cursor(
        txn,
        schema,
        identity,
        EventCursorMintTarget {
            epoch: chain_epoch,
            family: ChainEventStreamFamily::Settled,
            event_sequence,
        },
    )
    .await?;
    Ok(ChainEventEnvelope::new(
        cursor,
        event_sequence,
        chain_epoch,
        chain_epoch.settled_tip_height,
        ChainEvent::CursorAdvanced,
    ))
}

/// Returns the settled tip of the epoch before `row`'s transition, or `None`
/// for the baseline, which has no previous epoch.
///
/// Each transition commits one epoch and one event together, so the previous
/// epoch is the one the previous event committed.
async fn previous_settled_tip_before(
    txn: &Transaction<'_>,
    schema: &str,
    row: &RetainedEventRow,
) -> Result<Option<BlockHeight>, PostgresStoreError> {
    if row.event_sequence == 1 {
        return Ok(None);
    }
    let previous_epoch = u64_to_i64(row.epoch_id.saturating_sub(1), "previous epoch_id")?;
    let previous_sequence = u64_to_i64(row.event_sequence - 1, "previous event_sequence")?;
    let sql = format!(
        "SELECT settled_tip_height FROM {schema}.chain_epoch \
         WHERE epoch_id = $1 AND event_sequence = $2"
    );
    let row = txn
        .query_typed_opt(
            &sql,
            &[
                (&previous_epoch, Type::INT8),
                (&previous_sequence, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading the previous settled tip", &err))?
        .ok_or_else(|| {
            PostgresStoreError::corrupt(
                ArtifactFamily::BlockHeader,
                format!("chain event {previous_sequence} has no chain epoch"),
            )
        })?;
    Ok(Some(BlockHeight::new(i64_to_u32(
        row.get(0),
        ArtifactFamily::BlockHeader,
        "settled_tip_height",
    )?)))
}

async fn anchor_is_canonical(
    txn: &Transaction<'_>,
    schema: &str,
    tip_height: BlockHeight,
    anchor: ChainEventCursorAnchor,
) -> Result<bool, PostgresStoreError> {
    if anchor.height > tip_height {
        return Ok(false);
    }
    let h_i64 = i64::from(anchor.height.value());
    let sql = format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1");
    let Some(row) = txn
        .query_typed_opt(&sql, &[(&h_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("checking cursor anchor block_header", &err))?
    else {
        return Ok(false);
    };
    let hash_raw: &[u8] = row.get(0);
    let hash = BlockHash::from_bytes(slice_to_array32(
        hash_raw,
        ArtifactFamily::BlockHeader,
        "anchor block_hash",
    )?);
    Ok(hash == anchor.hash)
}

struct EventCursorMintTarget {
    epoch: ChainEpoch,
    family: ChainEventStreamFamily,
    event_sequence: u64,
}

/// Mints a cursor anchored at the tip `target.family` follows: the visible
/// tip, or the settled tip for the Settled family.
async fn mint_wallet_event_cursor(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    target: EventCursorMintTarget,
) -> Result<StreamCursorTokenV1, PostgresStoreError> {
    let tip = match target.family {
        ChainEventStreamFamily::Visible => ChainEventCursorAnchor {
            height: target.epoch.visible_tip_height,
            hash: target.epoch.visible_tip_hash,
        },
        ChainEventStreamFamily::Settled => ChainEventCursorAnchor {
            height: target.epoch.settled_tip_height,
            hash: target.epoch.settled_tip_hash,
        },
    };
    let locators = canonical_locators(txn, schema, &[tip]).await?;
    let locator = locators.first().ok_or_else(|| {
        PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, "cursor locator is missing")
    })?;
    authenticated_cursor(identity, target.family, target.event_sequence, locator)
}

fn authenticated_cursor(
    identity: &ArchiveReadIdentity,
    family: ChainEventStreamFamily,
    event_sequence: u64,
    locator: &ChainEventLocator,
) -> Result<StreamCursorTokenV1, PostgresStoreError> {
    StreamCursorTokenV1::chain_event(
        identity.network,
        family,
        event_sequence,
        locator,
        identity.cursor_auth_key,
    )
    .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string()))
}

/// Builds one locator per tip from the stored canonical blocks at and below
/// it, in one query.
///
/// Each tip must be the stored block at its height. A settled tip can never
/// be replaced, and the snapshot's visible tip is verified in the same
/// transaction, so a mismatch means the store is damaged.
async fn canonical_locators(
    txn: &Transaction<'_>,
    schema: &str,
    tips: &[ChainEventCursorAnchor],
) -> Result<Vec<ChainEventLocator>, PostgresStoreError> {
    if tips.is_empty() {
        return Ok(Vec::new());
    }
    let mut heights: Vec<i64> = tips
        .iter()
        .flat_map(|tip| locator_heights(tip.height))
        .map(|height| i64::from(height.value()))
        .collect();
    heights.sort_unstable();
    heights.dedup();
    let sql =
        format!("SELECT height, block_hash FROM {schema}.block_header WHERE height = ANY($1)");
    let rows = txn
        .query_typed(&sql, &[(&heights, Type::INT8_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql("building wallet event cursor locators", &err))?;
    let mut stored = std::collections::BTreeMap::new();
    for row in rows {
        let height = BlockHeight::new(i64_to_u32(
            row.get(0),
            ArtifactFamily::BlockHeader,
            "height",
        )?);
        let hash = BlockHash::from_bytes(slice_to_array32(
            row.get(1),
            ArtifactFamily::BlockHeader,
            "block_hash",
        )?);
        stored.insert(height, hash);
    }
    tips.iter()
        .map(|tip| {
            if stored.get(&tip.height) != Some(&tip.hash) {
                return Err(PostgresStoreError::corrupt(
                    ArtifactFamily::BlockHeader,
                    format!(
                        "cursor tip {} is not the stored block at its height",
                        tip.height.value()
                    ),
                ));
            }
            let anchors = locator_heights(tip.height)
                .filter_map(|height| {
                    stored
                        .get(&height)
                        .map(|&hash| ChainEventCursorAnchor { height, hash })
                })
                .collect();
            ChainEventLocator::new(anchors).map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string())
            })
        })
        .collect()
}

/// Locator heights from `tip` downward, each gap twice the last, above
/// genesis, as `RocksDB` mints them.
fn locator_heights(tip: BlockHeight) -> impl Iterator<Item = BlockHeight> {
    std::iter::successors(Some((tip.value(), 1_u32)), |&(height, step)| {
        (height > 1).then(|| (height.saturating_sub(step), step.saturating_mul(2)))
    })
    .take(CHAIN_EVENT_LOCATOR_MAX)
    .map(|(height, _)| height)
    .filter(|&height| height >= 1)
    .map(BlockHeight::new)
}

struct ReorgSynthesisInput<'a> {
    payload: &'a ChainEventCursorPayload,
    fork_point: ChainEventCursorAnchor,
    oldest_retained_sequence: u64,
}

async fn synthesize_wallet_reorg(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    input: ReorgSynthesisInput<'_>,
) -> Result<ChainEventEnvelope, PostgresStoreError> {
    let reverted_epoch =
        read_cursor_epoch(txn, schema, identity, input.payload.event_sequence).await?;
    let mut fork_point = input.fork_point;
    if fork_point.height < reverted_epoch.settled_tip_height {
        let settled_anchor = ChainEventCursorAnchor {
            height: reverted_epoch.settled_tip_height,
            hash: reverted_epoch.settled_tip_hash,
        };
        if !anchor_is_canonical(
            txn,
            schema,
            identity.current_epoch.visible_tip_height,
            settled_anchor,
        )
        .await?
        {
            return Err(PostgresStoreError::EventCursorExpired {
                event_sequence: input.payload.event_sequence,
                oldest_retained_sequence: input.oldest_retained_sequence,
            });
        }
        fork_point = settled_anchor;
    }
    let Some(reverted_start) = fork_point.height.next() else {
        return Err(PostgresStoreError::EventCursorExpired {
            event_sequence: input.payload.event_sequence,
            oldest_retained_sequence: input.oldest_retained_sequence,
        });
    };
    if identity.current_epoch.visible_tip_height < reverted_start {
        return Err(PostgresStoreError::EventCursorExpired {
            event_sequence: input.payload.event_sequence,
            oldest_retained_sequence: input.oldest_retained_sequence,
        });
    }
    let cursor = mint_wallet_event_cursor(
        txn,
        schema,
        identity,
        EventCursorMintTarget {
            epoch: identity.current_epoch,
            family: input.payload.family,
            event_sequence: identity.visible_event_sequence,
        },
    )
    .await?;
    let reverted_range =
        BlockHeightRange::inclusive(reverted_start, input.payload.locator.tip().height);
    let committed_range =
        BlockHeightRange::inclusive(reverted_start, identity.current_epoch.visible_tip_height);
    let event = ChainEvent::ChainReorged {
        reverted: ChainRangeReverted::new(reverted_epoch, reverted_range),
        committed: ChainEpochCommitted::new(identity.current_epoch, committed_range),
    };
    Ok(ChainEventEnvelope::new(
        cursor,
        identity.visible_event_sequence,
        identity.current_epoch,
        identity.current_epoch.settled_tip_height,
        event,
    ))
}

/// Reads the epoch that event `event_sequence` committed.
///
/// Both writers number epochs and events from 1 and advance them together,
/// so the lookup uses the epoch key and requires the matching sequence.
async fn read_epoch_of_event(
    txn: &Transaction<'_>,
    schema: &str,
    identity: &ArchiveReadIdentity,
    event_sequence: u64,
) -> Result<Option<ChainEpoch>, PostgresStoreError> {
    let evt_seq_i64 = u64_to_i64(event_sequence, "cursor event_sequence")?;
    let sql = format!(
        "SELECT epoch_id, visible_tip_height, visible_tip_hash, settled_tip_height, \
                settled_tip_hash, created_at_ms, visible_tip_frontiers \
         FROM {schema}.chain_epoch WHERE epoch_id = $1 AND event_sequence = $1"
    );
    let Some(row) = txn
        .query_typed_opt(&sql, &[(&evt_seq_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading the chain_epoch of an event", &err))?
    else {
        return Ok(None);
    };
    let epoch_id = i64_to_u64(row.get(0), ArtifactFamily::BlockHeader, "epoch_id")?;
    let reverted_tip_h = BlockHeight::new(i64_to_u32(
        row.get(1),
        ArtifactFamily::BlockHeader,
        "visible_tip_height",
    )?);
    let reverted_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(2),
        ArtifactFamily::BlockHeader,
        "visible_tip_hash",
    )?);
    let settled_h = BlockHeight::new(i64_to_u32(
        row.get(3),
        ArtifactFamily::BlockHeader,
        "settled_tip_height",
    )?);
    let settled_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(4),
        ArtifactFamily::BlockHeader,
        "settled_tip_hash",
    )?);
    let created_ms = i64_to_u64(row.get(5), ArtifactFamily::BlockHeader, "created_at_ms")?;
    let frontiers = decode_frontiers_bytes(row.get::<_, &[u8]>(6), ArtifactFamily::TreeState)?;

    Ok(Some(ChainEpoch {
        id: ChainEpochId::new(epoch_id),
        network: identity.network,
        visible_tip_height: reverted_tip_h,
        visible_tip_hash: reverted_tip_hash,
        settled_tip_height: settled_h,
        settled_tip_hash: settled_hash,
        artifact_schema_version: identity.artifact_schema_version,
        tip_metadata: frontiers.tip_metadata(),
        created_at: UnixTimestampMillis::new(created_ms),
    }))
}

#[cfg(test)]
mod tests {
    use zinder_core::BlockHeight;
    use zinder_store::CHAIN_EVENT_LOCATOR_MAX;

    use super::locator_heights;

    fn heights(tip: u32) -> Vec<u32> {
        locator_heights(BlockHeight::new(tip))
            .map(BlockHeight::value)
            .collect()
    }

    #[test]
    fn locators_double_their_gaps_down_to_height_one() {
        assert_eq!(heights(10), [10, 9, 7, 3]);
        assert_eq!(heights(8), [8, 7, 5, 1]);
        assert_eq!(heights(1), [1]);
    }

    #[test]
    fn locators_hold_at_most_the_cursor_maximum() {
        assert_eq!(heights(u32::MAX).len(), CHAIN_EVENT_LOCATOR_MAX);
    }
}
