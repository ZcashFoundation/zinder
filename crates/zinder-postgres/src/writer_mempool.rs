//! PostgreSQL live mempool writer (`mempool_writer_state`, `mempool_tx`, `mempool_event`).

use std::time::Duration;

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::{BlockId, MempoolEntry, Network, TransactionId, UnixTimestampMillis};
use zinder_store::{
    MempoolEvent, MempoolEventEnvelope, encode_mempool_entry, encode_mempool_event_envelope,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::{i64_to_u64, u64_to_i64};
use zinder_store::ArtifactFamily;

/// One mempool write batch against `mempool_writer_state`, `mempool_tx`, and `mempool_event`.
#[derive(Clone, Debug)]
pub struct PostgresMempoolDelta {
    /// Additions replacing or inserting active entries.
    pub added: Vec<(MempoolEntry, UnixTimestampMillis)>,
    /// Evictions/expirations removing active entries.
    pub invalidated: Vec<(
        TransactionId,
        zinder_core::MempoolEvictionReason,
        UnixTimestampMillis,
    )>,
    /// Confirmed mempool removals at canonical block commit.
    pub mined: Vec<(TransactionId, zinder_core::BlockId, UnixTimestampMillis)>,
}

/// Fenced writer handle updating `mempool_writer_state`, `mempool_tx`, and `mempool_event`.
#[derive(Clone, Debug)]
pub struct PostgresMempoolWriter {
    pool: PostgresClientPool,
    network: Network,
    writer_identity: String,
    writer_term: u64,
    lease_ttl: Duration,
    cursor_auth_key: [u8; 32],
    snapshot_epoch: u64,
    latest_sequence: u64,
    oldest_retained_sequence: u64,
}

impl PostgresMempoolWriter {
    /// Acquires or advances the fenced live mempool writer lease via DB `clock_timestamp()`.
    pub(crate) async fn acquire(
        pool: PostgresClientPool,
        network: Network,
        (writer_identity, canonical_term): (String, u64),
        lease_ttl: Duration,
        cursor_auth_key: [u8; 32],
    ) -> Result<Self, PostgresStoreError> {
        let ttl_secs = lease_ttl.as_secs_f64().max(1.0);
        let schema = pool.schema_name().to_owned();
        let network_name = zinder_core::wire::encode_zinder_native_chain_name(network).to_owned();
        let owner_for_txn = writer_identity.clone();

        let (writer_term, snapshot_epoch, latest_sequence, oldest_retained_sequence) = pool
            .with_write_transaction("acquiring mempool_writer_state lease", move |txn| Box::pin(async move {
                crate::writer::verify_and_renew_fence_txn(
                    &txn, &schema, &owner_for_txn, canonical_term, lease_ttl,
                ).await?;
                let sql = format!(
                    "INSERT INTO {schema}.mempool_writer_state \
                     (id, writer_term, writer_identity, snapshot_epoch, latest_sequence, oldest_retained_sequence, heartbeat_expires_at, network, updated_at) \
                     VALUES (1, 1, $1, 1, 0, 1, clock_timestamp() + make_interval(secs => $2), $3, clock_timestamp()) \
                     ON CONFLICT (id) DO UPDATE SET \
                         writer_term = {schema}.mempool_writer_state.writer_term + 1, \
                         writer_identity = EXCLUDED.writer_identity, \
                         certified_tip_height = NULL, certified_tip_hash = NULL, \
                         certification_lost_at = clock_timestamp(), \
                         heartbeat_expires_at = clock_timestamp() + make_interval(secs => $2), \
                         updated_at = clock_timestamp() \
                     WHERE {schema}.mempool_writer_state.writer_identity = EXCLUDED.writer_identity \
                        OR {schema}.mempool_writer_state.heartbeat_expires_at < clock_timestamp() \
                     RETURNING writer_term, snapshot_epoch, latest_sequence, oldest_retained_sequence, network"
                );
                let row = txn
                    .query_typed_opt(
                        &sql,
                        &[
                            (&owner_for_txn, Type::TEXT),
                            (&ttl_secs, Type::FLOAT8),
                            (&network_name, Type::TEXT),
                        ],
                    )
                    .await
                    .map_err(|err| PostgresStoreError::sql("updating mempool_writer_state", &err))?
                    .ok_or_else(|| PostgresStoreError::WriterFenceLost {
                        expected_term: 0,
                        reason: "active mempool writer lease is held by another owner".to_owned(),
                    })?;

                let stored_net: String = row.get(4);
                if stored_net != network_name {
                    return Err(PostgresStoreError::AdmissionRefused {
                        reason: format!(
                            "mempool_writer_state network '{stored_net}' != '{network_name}'"
                        ),
                    });
                }
                let term = i64_to_u64(row.get(0), ArtifactFamily::MempoolEvent, "writer_term")?;
                let epoch = i64_to_u64(row.get(1), ArtifactFamily::MempoolEvent, "snapshot_epoch")?;
                let latest = i64_to_u64(row.get(2), ArtifactFamily::MempoolEvent, "latest_sequence")?;
                let oldest = i64_to_u64(row.get(3), ArtifactFamily::MempoolEvent, "oldest_retained_sequence")?;
                Ok((txn, (term, epoch, latest, oldest)))
            }))
            .await?;

        Ok(Self {
            pool,
            network,
            writer_identity,
            writer_term,
            lease_ttl,
            cursor_auth_key,
            snapshot_epoch,
            latest_sequence,
            oldest_retained_sequence,
        })
    }

    /// Replaces the snapshot and certifies its source tip in the same transaction.
    pub async fn replace_snapshot(
        &mut self,
        entries: &[MempoolEntry],
        observed_at: UnixTimestampMillis,
        source_tip: BlockId,
    ) -> Result<(), PostgresStoreError> {
        let owner_owned = self.writer_identity.clone();
        let tip_height = i64::from(source_tip.height.value());
        let tip_hash = source_tip.hash.as_bytes();
        let rows = self.prepare_snapshot_rows(entries, observed_at)?;
        let schema = self.pool.schema_name().to_owned();
        let ttl_secs = self.lease_ttl.as_secs_f64().max(1.0);
        let term_i64 = u64_to_i64(self.writer_term, "writer_term")?;
        let next_epoch = self.snapshot_epoch.saturating_add(1);
        let next_epoch_i64 = u64_to_i64(next_epoch, "snapshot_epoch")?;
        let new_latest_i64 = u64_to_i64(rows.new_latest, "latest_sequence")?;
        let floor_i64 = u64_to_i64(rows.old_floor, "oldest_retained_sequence")?;
        let expected_term = self.writer_term;
        let new_latest = rows.new_latest;
        let old_floor = rows.old_floor;

        self.pool
            .with_write_transaction("replacing postgres mempool snapshot", move |txn| {
                Box::pin(async move {
                    let lease = MempoolLeaseExpectation {
                        owner_id: &owner_owned,
                        term_i64,
                        ttl_secs,
                        expected_term,
                    };
                    verify_mempool_lease_txn(&txn, &schema, &lease).await?;
                    write_snapshot_rows_txn(&txn, &schema, &rows).await?;
                    let upd = format!(
                        "UPDATE {schema}.mempool_writer_state \
                         SET snapshot_epoch = $1, latest_sequence = $2, oldest_retained_sequence = $3, \
                             heartbeat_expires_at = clock_timestamp() + make_interval(secs => $4), \
                             updated_at = clock_timestamp(), \
                             certified_tip_height = $6, certified_tip_hash = $7 \
                         WHERE id = 1 AND writer_term = $5"
                    );
                    txn.execute_typed(
                        &upd,
                        &[
                            (&next_epoch_i64, Type::INT8),
                            (&new_latest_i64, Type::INT8),
                            (&floor_i64, Type::INT8),
                            (&ttl_secs, Type::FLOAT8),
                            (&term_i64, Type::INT8),
                            (&tip_height, Type::INT8),
                            (&tip_hash.as_slice(), Type::BYTEA),
                        ],
                    )
                    .await
                    .map_err(|err| {
                        PostgresStoreError::sql("advancing mempool_writer_state snapshot", &err)
                    })?;
                    Ok((txn, ()))
                })
            })
            .await?;

        self.snapshot_epoch = next_epoch;
        self.latest_sequence = new_latest;
        self.oldest_retained_sequence = old_floor;
        Ok(())
    }

    /// Revokes tip certification when the source stream ends or resets.
    pub async fn withdraw_snapshot_certification(&self) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name();
        let term = u64_to_i64(self.writer_term, "writer_term")?;
        self.pool
            .execute_typed(
                "withdrawing mempool snapshot certification",
                &format!(
                    "UPDATE {schema}.mempool_writer_state m \
                 SET certified_tip_height = NULL, certified_tip_hash = NULL, \
                     certification_lost_at = CASE \
                         WHEN m.certified_tip_height = s.visible_tip_height \
                          AND m.certified_tip_hash = s.visible_tip_hash \
                         THEN clock_timestamp() ELSE m.certification_lost_at END \
                 FROM {schema}.store_metadata s \
                 WHERE m.id = 1 AND s.id = 1 AND m.writer_term = $1 AND m.writer_identity = $2 \
                   AND m.certified_tip_height IS NOT NULL"
                ),
                &[
                    (&term, Type::INT8),
                    (&self.writer_identity.as_str(), Type::TEXT),
                ],
            )
            .await?;
        Ok(())
    }

    fn prepare_snapshot_rows(
        &self,
        entries: &[MempoolEntry],
        observed_at: UnixTimestampMillis,
    ) -> Result<PreparedSnapshotRows, PostgresStoreError> {
        let mut txids: Vec<[u8; 32]> = Vec::with_capacity(entries.len());
        let mut seqs: Vec<i64> = Vec::with_capacity(entries.len());
        let mut entry_blobs: Vec<Vec<u8>> = Vec::with_capacity(entries.len());
        let mut envelopes: Vec<(i64, Vec<u8>)> = Vec::with_capacity(entries.len());

        let mut seq = self.latest_sequence;
        for entry in entries {
            seq = seq.saturating_add(1);
            let seq_i64 = u64_to_i64(seq, "mempool_event_sequence")?;
            let txid = entry.transaction_id();
            let cursor = zinder_store::StreamCursorTokenV1::mempool_event(
                self.network,
                seq,
                txid,
                self.cursor_auth_key,
            )
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
            })?;
            let env = MempoolEventEnvelope {
                cursor,
                event_sequence: seq,
                source_observed_unix_millis: observed_at.value(),
                event: MempoolEvent::Added {
                    entry: entry.clone(),
                },
            };
            let env_bytes = encode_mempool_event_envelope(&env).map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
            })?;
            txids.push(txid.as_bytes());
            seqs.push(seq_i64);
            entry_blobs.push(encode_mempool_entry(entry));
            envelopes.push((seq_i64, env_bytes));
        }
        let old_floor = self
            .oldest_retained_sequence
            .max(self.latest_sequence.saturating_add(1))
            .min(seq.saturating_add(1));
        Ok(PreparedSnapshotRows {
            txids,
            seqs,
            entry_blobs,
            envelopes,
            new_latest: seq,
            old_floor,
        })
    }

    /// Applies an incremental mempool delta (adds, evictions, mined confirmations) atomically.
    pub async fn apply_delta(
        &mut self,
        delta: &PostgresMempoolDelta,
        max_retained_events: u64,
    ) -> Result<(), PostgresStoreError> {
        let prepared = self.prepare_delta_rows(delta)?;
        if prepared.envelopes.is_empty() {
            return self.refresh_heartbeat().await;
        }

        let schema = self.pool.schema_name().to_owned();
        let owner_owned = self.writer_identity.clone();
        let term_i64 = u64_to_i64(self.writer_term, "writer_term")?;
        let ttl_secs = self.lease_ttl.as_secs_f64().max(1.0);
        let new_latest = prepared.new_latest;
        let new_latest_i64 = u64_to_i64(new_latest, "latest_sequence")?;
        let pruned_floor = new_latest
            .saturating_sub(max_retained_events)
            .saturating_add(1)
            .max(self.oldest_retained_sequence);
        let floor_i64 = u64_to_i64(pruned_floor, "oldest_retained_sequence")?;
        let expected_term = self.writer_term;

        let snapshot_epoch = self.snapshot_epoch;
        self.snapshot_epoch = self
            .pool
            .with_write_transaction("applying postgres mempool delta", move |txn| {
                Box::pin(async move {
                    let lease = MempoolLeaseExpectation {
                        owner_id: &owner_owned,
                        term_i64,
                        ttl_secs,
                        expected_term,
                    };
                    verify_mempool_lease_txn(&txn, &schema, &lease).await?;
                    let invalidates_snapshot = apply_mempool_rows_txn(
                        &txn,
                        &schema,
                        &prepared.removals,
                        &prepared.additions,
                        &prepared.envelopes,
                    )
                    .await?;
                    let next_snapshot_epoch = snapshot_epoch + u64::from(invalidates_snapshot);
                    prune_and_advance_mempool_state_txn(
                        &txn,
                        &schema,
                        MempoolStateAdvance {
                            floor_i64,
                            snapshot_epoch: u64_to_i64(next_snapshot_epoch, "snapshot_epoch")?,
                            new_latest_i64,
                            ttl_secs,
                            term_i64,
                        },
                    )
                    .await?;
                    Ok((txn, next_snapshot_epoch))
                })
            })
            .await?;

        self.latest_sequence = new_latest;
        self.oldest_retained_sequence = pruned_floor;
        Ok(())
    }

    fn prepare_delta_rows(
        &self,
        delta: &PostgresMempoolDelta,
    ) -> Result<PreparedDeltaRows, PostgresStoreError> {
        let mut removals: Vec<[u8; 32]> = Vec::new();
        let mut additions: Vec<([u8; 32], i64, Vec<u8>)> = Vec::new();
        let mut envelopes: Vec<(i64, Vec<u8>)> = Vec::new();
        let mut seq = self.latest_sequence;

        for (txid, reason, observed_at) in &delta.invalidated {
            seq = seq.saturating_add(1);
            removals.push(txid.as_bytes());
            envelopes.push(self.build_envelope_row(
                seq,
                *txid,
                *observed_at,
                MempoolEvent::Invalidated {
                    transaction_id: *txid,
                    reason: *reason,
                },
            )?);
        }
        for (txid, block_id, observed_at) in &delta.mined {
            seq = seq.saturating_add(1);
            removals.push(txid.as_bytes());
            envelopes.push(self.build_envelope_row(
                seq,
                *txid,
                *observed_at,
                MempoolEvent::Mined {
                    transaction_id: *txid,
                    mined_height: block_id.height,
                    block_hash: block_id.hash,
                },
            )?);
        }
        for (entry, observed_at) in &delta.added {
            seq = seq.saturating_add(1);
            let seq_i64 = u64_to_i64(seq, "mempool_event_sequence")?;
            let txid = entry.transaction_id();
            additions.push((txid.as_bytes(), seq_i64, encode_mempool_entry(entry)));
            envelopes.push(self.build_envelope_row(
                seq,
                txid,
                *observed_at,
                MempoolEvent::Added {
                    entry: entry.clone(),
                },
            )?);
        }
        Ok(PreparedDeltaRows {
            removals,
            additions,
            envelopes,
            new_latest: seq,
        })
    }

    fn build_envelope_row(
        &self,
        seq: u64,
        txid: TransactionId,
        observed_at: UnixTimestampMillis,
        event: MempoolEvent,
    ) -> Result<(i64, Vec<u8>), PostgresStoreError> {
        let seq_i64 = u64_to_i64(seq, "mempool_event_sequence")?;
        let cursor = zinder_store::StreamCursorTokenV1::mempool_event(
            self.network,
            seq,
            txid,
            self.cursor_auth_key,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })?;
        let env = MempoolEventEnvelope {
            cursor,
            event_sequence: seq,
            source_observed_unix_millis: observed_at.value(),
            event,
        };
        let bytes = encode_mempool_event_envelope(&env).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })?;
        Ok((seq_i64, bytes))
    }

    /// Renews the mempool writer heartbeat TTL via DB `clock_timestamp()`.
    pub async fn refresh_heartbeat(&self) -> Result<(), PostgresStoreError> {
        let owner_id = &self.writer_identity;
        let schema = self.pool.schema_name();
        let ttl_secs = self.lease_ttl.as_secs_f64().max(1.0);
        let term_i64 = u64_to_i64(self.writer_term, "writer_term")?;
        let sql = format!(
            "UPDATE {schema}.mempool_writer_state \
             SET heartbeat_expires_at = clock_timestamp() + make_interval(secs => $1), \
                 updated_at = clock_timestamp() \
             WHERE id = 1 AND writer_identity = $2 AND writer_term = $3 \
               AND heartbeat_expires_at >= clock_timestamp()"
        );
        let updated = self
            .pool
            .execute_typed(
                "renewing mempool writer heartbeat",
                &sql,
                &[
                    (&ttl_secs, Type::FLOAT8),
                    (&owner_id, Type::TEXT),
                    (&term_i64, Type::INT8),
                ],
            )
            .await?;
        if updated == 0 {
            return Err(PostgresStoreError::WriterFenceLost {
                expected_term: self.writer_term,
                reason: "mempool writer heartbeat lost lease or was preempted".to_owned(),
            });
        }
        Ok(())
    }
}

struct PreparedSnapshotRows {
    txids: Vec<[u8; 32]>,
    seqs: Vec<i64>,
    entry_blobs: Vec<Vec<u8>>,
    envelopes: Vec<(i64, Vec<u8>)>,
    new_latest: u64,
    old_floor: u64,
}

struct PreparedDeltaRows {
    removals: Vec<[u8; 32]>,
    additions: Vec<([u8; 32], i64, Vec<u8>)>,
    envelopes: Vec<(i64, Vec<u8>)>,
    new_latest: u64,
}

struct MempoolLeaseExpectation<'a> {
    owner_id: &'a str,
    term_i64: i64,
    ttl_secs: f64,
    expected_term: u64,
}

async fn write_snapshot_rows_txn(
    txn: &Transaction<'_>,
    schema: &str,
    rows: &PreparedSnapshotRows,
) -> Result<(), PostgresStoreError> {
    txn.execute_typed(&format!("DELETE FROM {schema}.mempool_tx"), &[])
        .await
        .map_err(|err| PostgresStoreError::sql("clearing mempool_tx", &err))?;

    if !rows.txids.is_empty() {
        let tx_slices: Vec<&[u8]> = rows.txids.iter().map(AsRef::as_ref).collect();
        let blob_slices: Vec<&[u8]> = rows.entry_blobs.iter().map(AsRef::as_ref).collect();
        let ins_tx = format!(
            "INSERT INTO {schema}.mempool_tx (transaction_id, added_sequence, entry_bytes) \
             SELECT * FROM unnest($1::bytea[], $2::int8[], $3::bytea[])"
        );
        txn.execute_typed(
            &ins_tx,
            &[
                (&tx_slices, Type::BYTEA_ARRAY),
                (&rows.seqs, Type::INT8_ARRAY),
                (&blob_slices, Type::BYTEA_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("inserting mempool_tx baseline", &err))?;
        insert_mempool_envelopes(txn, schema, &rows.envelopes).await?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct MempoolStateAdvance {
    floor_i64: i64,
    snapshot_epoch: i64,
    new_latest_i64: i64,
    ttl_secs: f64,
    term_i64: i64,
}

async fn prune_and_advance_mempool_state_txn(
    txn: &Transaction<'_>,
    schema: &str,
    advance: MempoolStateAdvance,
) -> Result<(), PostgresStoreError> {
    if advance.floor_i64 > 1 {
        txn.execute_typed(
            &format!("DELETE FROM {schema}.mempool_event WHERE event_sequence < $1"),
            &[(&advance.floor_i64, Type::INT8)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("pruning mempool_event rows", &err))?;
    }
    txn.execute_typed(
        &format!(
            "UPDATE {schema}.mempool_writer_state \
             SET latest_sequence = $1, oldest_retained_sequence = $2, \
                 heartbeat_expires_at = clock_timestamp() + make_interval(secs => $3), \
                 updated_at = clock_timestamp(), snapshot_epoch = $5 \
             WHERE id = 1 AND writer_term = $4"
        ),
        &[
            (&advance.new_latest_i64, Type::INT8),
            (&advance.floor_i64, Type::INT8),
            (&advance.ttl_secs, Type::FLOAT8),
            (&advance.term_i64, Type::INT8),
            (&advance.snapshot_epoch, Type::INT8),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("updating mempool_writer_state sequence", &err))?;
    Ok(())
}

async fn verify_mempool_lease_txn(
    txn: &Transaction<'_>,
    schema: &str,
    lease: &MempoolLeaseExpectation<'_>,
) -> Result<(), PostgresStoreError> {
    let sql = format!(
        "UPDATE {schema}.mempool_writer_state \
         SET heartbeat_expires_at = clock_timestamp() + make_interval(secs => $1), updated_at = clock_timestamp() \
         WHERE id = 1 AND writer_identity = $2 AND writer_term = $3 \
           AND heartbeat_expires_at >= clock_timestamp()"
    );
    let rows = txn
        .execute_typed(
            &sql,
            &[
                (&lease.ttl_secs, Type::FLOAT8),
                (&lease.owner_id, Type::TEXT),
                (&lease.term_i64, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("fencing mempool writer lease", &err))?;
    if rows == 0 {
        return Err(PostgresStoreError::WriterFenceLost {
            expected_term: lease.expected_term,
            reason: "mempool writer fence preempted or expired".to_owned(),
        });
    }
    Ok(())
}

async fn insert_mempool_envelopes(
    txn: &Transaction<'_>,
    schema: &str,
    envelopes: &[(i64, Vec<u8>)],
) -> Result<(), PostgresStoreError> {
    if envelopes.is_empty() {
        return Ok(());
    }
    let mut seqs = Vec::with_capacity(envelopes.len());
    let mut blobs: Vec<&[u8]> = Vec::with_capacity(envelopes.len());
    for (seq, bytes) in envelopes {
        seqs.push(*seq);
        blobs.push(bytes.as_slice());
    }
    let sql = format!(
        "INSERT INTO {schema}.mempool_event (event_sequence, envelope_bytes) \
         SELECT * FROM unnest($1::int8[], $2::bytea[])"
    );
    txn.execute_typed(
        &sql,
        &[(&seqs, Type::INT8_ARRAY), (&blobs, Type::BYTEA_ARRAY)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting mempool_event envelopes", &err))?;
    Ok(())
}

async fn apply_mempool_rows_txn(
    txn: &Transaction<'_>,
    schema: &str,
    removals: &[[u8; 32]],
    additions: &[([u8; 32], i64, Vec<u8>)],
    envelopes: &[(i64, Vec<u8>)],
) -> Result<bool, PostgresStoreError> {
    let mut invalidates_snapshot = if removals.is_empty() {
        false
    } else {
        let rm_slices: Vec<&[u8]> = removals.iter().map(AsRef::as_ref).collect();
        txn.execute_typed(
            &format!("DELETE FROM {schema}.mempool_tx WHERE transaction_id = ANY($1::bytea[])"),
            &[(&rm_slices, Type::BYTEA_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("deleting removed mempool_tx rows", &err))?
            > 0
    };
    if !additions.is_empty() {
        let mut txids: Vec<&[u8]> = Vec::with_capacity(additions.len());
        let mut seqs = Vec::with_capacity(additions.len());
        let mut blobs: Vec<&[u8]> = Vec::with_capacity(additions.len());
        for (txid, seq, blob) in additions {
            txids.push(txid.as_slice());
            seqs.push(*seq);
            blobs.push(blob.as_slice());
        }
        // The outer SELECT shares the upsert's statement snapshot and sees only preexisting rows.
        let sql = format!(
            "WITH upserted AS (
                 INSERT INTO {schema}.mempool_tx (transaction_id, added_sequence, entry_bytes)
                 SELECT * FROM unnest($1::bytea[], $2::int8[], $3::bytea[])
                 ON CONFLICT (transaction_id) DO UPDATE
                 SET added_sequence = EXCLUDED.added_sequence, entry_bytes = EXCLUDED.entry_bytes
             )
             SELECT EXISTS (SELECT 1 FROM {schema}.mempool_tx WHERE transaction_id = ANY($1))"
        );
        let row = txn
            .query_typed_one(
                &sql,
                &[
                    (&txids, Type::BYTEA_ARRAY),
                    (&seqs, Type::INT8_ARRAY),
                    (&blobs, Type::BYTEA_ARRAY),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("upserting added mempool_tx rows", &err))?;
        invalidates_snapshot |= row.get::<_, bool>(0);
    }
    insert_mempool_envelopes(txn, schema, envelopes).await?;
    Ok(invalidates_snapshot)
}
