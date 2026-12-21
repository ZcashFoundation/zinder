//! PostgreSQL live mempool writer (`mempool_writer_state`, `mempool_tx`, `mempool_event`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::{
    BlockId, MempoolEntry, MempoolEvictionReason, MempoolObservation, Network, TransactionId,
    UnixTimestampMillis,
};
use zinder_store::{
    MempoolEvent, MempoolEventEnvelope, decode_mempool_entry, encode_mempool_entry,
    encode_mempool_event_envelope,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::{i64_to_u64, slice_to_array32, u64_to_i64};
use zinder_proto::wire::mempool_snapshot_entry_encoded_len;
use zinder_store::ArtifactFamily;

/// One mempool write batch against `mempool_writer_state`, `mempool_tx`, and `mempool_event`.
#[derive(Clone, Debug)]
pub struct PostgresMempoolDelta {
    /// Additions of transactions that are not yet live. A decoded addition also
    /// replaces a live opaque entry for the same transaction and keeps that
    /// entry's first observation.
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

/// A removal the source reported while a mempool snapshot loaded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostgresMempoolRemoval {
    /// The source evicted the transaction without mining it.
    Invalidated {
        /// Identifier of the evicted transaction.
        transaction_id: TransactionId,
        /// Source-classified eviction reason.
        reason: MempoolEvictionReason,
    },
    /// The source observed the transaction mined into a block.
    Mined {
        /// Identifier of the mined transaction.
        transaction_id: TransactionId,
        /// Block the source reported as mining the transaction.
        block: BlockId,
    },
}

impl PostgresMempoolRemoval {
    const fn transaction_id(&self) -> TransactionId {
        match *self {
            Self::Invalidated { transaction_id, .. } | Self::Mined { transaction_id, .. } => {
                transaction_id
            }
        }
    }

    const fn event(self) -> MempoolEvent {
        match self {
            Self::Invalidated {
                transaction_id,
                reason,
            } => MempoolEvent::Invalidated {
                transaction_id,
                reason,
            },
            Self::Mined {
                transaction_id,
                block,
            } => MempoolEvent::Mined {
                transaction_id,
                mined_height: block.height,
                block_hash: block.hash,
            },
        }
    }
}

/// Fenced writer handle updating `mempool_writer_state`, `mempool_tx`, and `mempool_event`.
///
/// Each write checks the lease without locking it when it starts, and fences
/// the lease in its last statement before it commits. A
/// [`PostgresMempoolHeartbeat`] can therefore renew the lease while the write runs.
#[derive(Clone, Debug)]
pub struct PostgresMempoolWriter {
    pool: PostgresClientPool,
    /// One connection, outside `pool`, that [`PostgresMempoolHeartbeat`] handles share.
    heartbeat_pool: PostgresClientPool,
    network: Network,
    writer_identity: String,
    writer_term: u64,
    lease_ttl: Duration,
    cursor_auth_key: [u8; 32],
    snapshot_epoch: u64,
    latest_sequence: u64,
    oldest_retained_sequence: u64,
    /// Live transactions whose `mempool_tx` row holds an opaque entry, with that entry's first
    /// observation. The fenced lease makes this writer the only one that changes the table, so
    /// the map changes only after a committed write.
    opaque_live: BTreeMap<TransactionId, MempoolObservation>,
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

        let ((writer_term, snapshot_epoch, latest_sequence, oldest_retained_sequence), opaque_live) = pool
            .with_write_transaction("acquiring mempool_writer_state lease", move |txn| Box::pin(async move {
                crate::writer::verify_and_renew_fence_txn(
                    &txn, &schema, &owner_for_txn, canonical_term, lease_ttl,
                ).await?;
                // `verify_and_renew_fence_txn` already holds canonical_writer_fence
                // for this owner and term, and incrementing writer_term fences
                // out any previous mempool writer even if its independent
                // heartbeat TTL slightly outlived canonical_writer_fence.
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
                let opaque_live = read_opaque_observations_txn(&txn, &schema).await?;
                Ok((txn, ((term, epoch, latest, oldest), opaque_live)))
            }))
            .await?;

        Ok(Self {
            heartbeat_pool: pool.isolated_write_pool(),
            pool,
            network,
            writer_identity,
            writer_term,
            lease_ttl,
            cursor_auth_key,
            snapshot_epoch,
            latest_sequence,
            oldest_retained_sequence,
            opaque_live,
        })
    }

    /// Replaces the snapshot and certifies its source tip in the same transaction.
    ///
    /// The event log records only membership changes, as the `rocksdb` live index does. Each
    /// live transaction the snapshot no longer lists gets its event from `reported_removals`,
    /// the removals the source reported while the snapshot loaded, or an `Invalidated` event
    /// with an unknown reason when the source reported none. Each listed transaction that is
    /// not live gets an `Added` event. Transactions that stay live keep their rows and get no
    /// event, unless the snapshot decodes a transaction whose live entry is opaque: its row is
    /// replaced with the decoded entry, which keeps the opaque entry's first observation, and
    /// gets one `Added` event. A transaction the snapshot
    /// lists twice is added once. Retained events stay readable, so a client following the log
    /// from an earlier snapshot stays in sync.
    pub async fn replace_snapshot(
        &mut self,
        entries: &[MempoolEntry],
        reported_removals: &[(PostgresMempoolRemoval, UnixTimestampMillis)],
        observed_at: UnixTimestampMillis,
        source_tip: BlockId,
    ) -> Result<(), PostgresStoreError> {
        let owner_owned = self.writer_identity.clone();
        let tip_height = i64::from(source_tip.height.value());
        let tip_hash = source_tip.hash.as_bytes();
        let snapshot = entries.to_vec();
        let reported_removals = reported_removals.to_vec();
        let encoder = self.event_encoder();
        let log = MempoolRowChanges::after(self.latest_sequence, self.opaque_live.clone());
        let schema = self.pool.schema_name().to_owned();
        let ttl_secs = self.lease_ttl.as_secs_f64().max(1.0);
        let term_i64 = u64_to_i64(self.writer_term, "writer_term")?;
        let next_epoch = self.snapshot_epoch.saturating_add(1);
        let next_epoch_i64 = u64_to_i64(next_epoch, "snapshot_epoch")?;
        let expected_term = self.writer_term;

        let changes = self
            .pool
            .with_write_transaction("replacing postgres mempool snapshot", move |txn| {
                Box::pin(async move {
                    let lease = MempoolLeaseExpectation {
                        owner_id: &owner_owned,
                        term_i64,
                        ttl_secs,
                        expected_term,
                    };
                    check_mempool_lease_txn(&txn, &schema, &lease).await?;
                    let live = read_live_transaction_ids_txn(&txn, &schema, None).await?;
                    let changes = snapshot_changes(
                        encoder,
                        log,
                        &live,
                        (&snapshot, &reported_removals),
                        observed_at,
                    )?;
                    apply_mempool_rows_txn(&txn, &schema, &changes).await?;
                    let new_latest_i64 = u64_to_i64(changes.latest_sequence, "latest_sequence")?;
                    let upd = format!(
                        "UPDATE {schema}.mempool_writer_state \
                         SET snapshot_epoch = $1, latest_sequence = $2, \
                             heartbeat_expires_at = clock_timestamp() + make_interval(secs => $3), \
                             updated_at = clock_timestamp(), \
                             certified_tip_height = $5, certified_tip_hash = $6, \
                             snapshot_certified_at = clock_timestamp(), \
                             snapshot_certified_term = writer_term \
                         WHERE id = 1 AND writer_term = $4 AND writer_identity = $7 \
                           AND heartbeat_expires_at >= clock_timestamp()"
                    );
                    let fenced = txn
                        .execute_typed(
                            &upd,
                            &[
                                (&next_epoch_i64, Type::INT8),
                                (&new_latest_i64, Type::INT8),
                                (&ttl_secs, Type::FLOAT8),
                                (&term_i64, Type::INT8),
                                (&tip_height, Type::INT8),
                                (&tip_hash.as_slice(), Type::BYTEA),
                                (&owner_owned, Type::TEXT),
                            ],
                        )
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql("advancing mempool_writer_state snapshot", &err)
                        })?;
                    if fenced == 0 {
                        return Err(mempool_fence_lost(lease.expected_term));
                    }
                    Ok((txn, changes))
                })
            })
            .await?;

        self.snapshot_epoch = next_epoch;
        self.latest_sequence = changes.latest_sequence;
        self.opaque_live = changes.opaque_live;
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

    /// Applies an incremental mempool delta (adds, evictions, mined confirmations) atomically.
    ///
    /// Removals apply first, then additions. As in the `rocksdb` live index, a removal of a
    /// transaction that is not live and an addition of one that is already live change
    /// nothing and append no event, except that a decoded addition replaces a live opaque
    /// entry, keeps its first observation, and appends one `Added` event.
    pub async fn apply_delta(
        &mut self,
        delta: &PostgresMempoolDelta,
        max_retained_events: u64,
    ) -> Result<(), PostgresStoreError> {
        if delta.added.is_empty() && delta.invalidated.is_empty() && delta.mined.is_empty() {
            return self.refresh_heartbeat().await;
        }

        let delta = delta.clone();
        let encoder = self.event_encoder();
        let log = MempoolRowChanges::after(self.latest_sequence, self.opaque_live.clone());
        let oldest_retained_sequence = self.oldest_retained_sequence;
        let snapshot_epoch = self.snapshot_epoch;
        let schema = self.pool.schema_name().to_owned();
        let owner_owned = self.writer_identity.clone();
        let term_i64 = u64_to_i64(self.writer_term, "writer_term")?;
        let ttl_secs = self.lease_ttl.as_secs_f64().max(1.0);
        let expected_term = self.writer_term;

        let applied = self
            .pool
            .with_write_transaction("applying postgres mempool delta", move |txn| {
                Box::pin(async move {
                    let lease = MempoolLeaseExpectation {
                        owner_id: &owner_owned,
                        term_i64,
                        ttl_secs,
                        expected_term,
                    };
                    check_mempool_lease_txn(&txn, &schema, &lease).await?;
                    let mentioned = delta.transaction_ids();
                    let live =
                        read_live_transaction_ids_txn(&txn, &schema, Some(&mentioned)).await?;
                    let changes = delta_changes(encoder, log, live, &delta)?;
                    if changes.envelopes.is_empty() {
                        renew_mempool_lease_txn(&txn, &schema, &lease).await?;
                        return Ok((txn, None));
                    }
                    apply_mempool_rows_txn(&txn, &schema, &changes).await?;
                    let advanced = AdvancedMempoolLog {
                        latest_sequence: changes.latest_sequence,
                        oldest_retained_sequence: changes
                            .latest_sequence
                            .saturating_sub(max_retained_events)
                            .saturating_add(1)
                            .max(oldest_retained_sequence),
                        snapshot_epoch: snapshot_epoch + u64::from(!changes.removals.is_empty()),
                    };
                    prune_and_advance_mempool_state_txn(
                        &txn,
                        &schema,
                        &lease,
                        MempoolStateAdvance {
                            floor_i64: u64_to_i64(
                                advanced.oldest_retained_sequence,
                                "oldest_retained_sequence",
                            )?,
                            snapshot_epoch: u64_to_i64(advanced.snapshot_epoch, "snapshot_epoch")?,
                            new_latest_i64: u64_to_i64(
                                advanced.latest_sequence,
                                "latest_sequence",
                            )?,
                        },
                    )
                    .await?;
                    Ok((txn, Some((advanced, changes.opaque_live))))
                })
            })
            .await?;

        if let Some((advanced, opaque_live)) = applied {
            self.latest_sequence = advanced.latest_sequence;
            self.oldest_retained_sequence = advanced.oldest_retained_sequence;
            self.snapshot_epoch = advanced.snapshot_epoch;
            self.opaque_live = opaque_live;
        }
        Ok(())
    }

    /// Returns the lease duration each heartbeat renews.
    #[must_use]
    pub const fn lease_ttl(&self) -> Duration {
        self.lease_ttl
    }

    const fn event_encoder(&self) -> MempoolEventEncoder {
        MempoolEventEncoder {
            network: self.network,
            cursor_auth_key: self.cursor_auth_key,
        }
    }

    /// Returns a handle that renews this writer's heartbeat and cannot write mempool rows.
    ///
    /// The handle renews the lease while a write of this writer is in flight.
    /// Every handle of a writer shares one connection outside the writer's pool,
    /// so it renews even when the write holds every pooled connection.
    #[must_use]
    pub fn heartbeat(&self) -> PostgresMempoolHeartbeat {
        self.heartbeat_on(self.heartbeat_pool.clone())
    }

    /// Renews the mempool writer heartbeat TTL via DB `clock_timestamp()`.
    pub async fn refresh_heartbeat(&self) -> Result<(), PostgresStoreError> {
        self.heartbeat_on(self.pool.clone()).refresh().await
    }

    fn heartbeat_on(&self, pool: PostgresClientPool) -> PostgresMempoolHeartbeat {
        PostgresMempoolHeartbeat {
            pool,
            writer_identity: self.writer_identity.clone(),
            writer_term: self.writer_term,
            lease_ttl: self.lease_ttl,
        }
    }
}

/// Renews the heartbeat of one [`PostgresMempoolWriter`] lease term.
///
/// A renewal succeeds only while the term holds an unexpired lease, so a stale
/// term never revives a lease that has lapsed or passed to another writer.
#[derive(Clone, Debug)]
pub struct PostgresMempoolHeartbeat {
    pool: PostgresClientPool,
    writer_identity: String,
    writer_term: u64,
    lease_ttl: Duration,
}

impl PostgresMempoolHeartbeat {
    /// Renews the heartbeat TTL via DB `clock_timestamp()`.
    pub async fn refresh(&self) -> Result<(), PostgresStoreError> {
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

impl PostgresMempoolDelta {
    fn transaction_ids(&self) -> Vec<[u8; 32]> {
        self.invalidated
            .iter()
            .map(|(transaction_id, _, _)| *transaction_id)
            .chain(
                self.mined
                    .iter()
                    .map(|(transaction_id, _, _)| *transaction_id),
            )
            .chain(self.added.iter().map(|(entry, _)| entry.transaction_id()))
            .map(TransactionId::as_bytes)
            .collect()
    }
}

/// Encodes mempool event envelopes with cursors signed for one network and key.
#[derive(Clone, Copy)]
struct MempoolEventEncoder {
    network: Network,
    cursor_auth_key: [u8; 32],
}

impl MempoolEventEncoder {
    fn encode(
        self,
        sequence: u64,
        transaction_id: TransactionId,
        observed_at: UnixTimestampMillis,
        event: MempoolEvent,
    ) -> Result<Vec<u8>, PostgresStoreError> {
        let cursor = zinder_store::StreamCursorTokenV1::mempool_event(
            self.network,
            sequence,
            transaction_id,
            self.cursor_auth_key,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })?;
        let envelope = MempoolEventEnvelope {
            cursor,
            event_sequence: sequence,
            source_observed_unix_millis: observed_at.value(),
            event,
        };
        encode_mempool_event_envelope(&envelope).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })
    }
}

/// Events one mempool write appends, with the `mempool_tx` rows they remove and insert and
/// the live transactions whose rows hold an opaque entry afterwards.
struct MempoolRowChanges {
    latest_sequence: u64,
    removals: Vec<[u8; 32]>,
    additions: Vec<MempoolRowAddition>,
    envelopes: Vec<(i64, Vec<u8>)>,
    opaque_live: BTreeMap<TransactionId, MempoolObservation>,
}

/// One inserted `mempool_tx` row.
struct MempoolRowAddition {
    transaction_id: [u8; 32],
    added_sequence: i64,
    entry_bytes: Vec<u8>,
    /// Bytes the entry takes in a `MempoolSnapshotResponse`, which bound a
    /// snapshot page before its entries are read.
    snapshot_wire_bytes: i64,
}

impl MempoolRowChanges {
    const fn after(
        latest_sequence: u64,
        opaque_live: BTreeMap<TransactionId, MempoolObservation>,
    ) -> Self {
        Self {
            latest_sequence,
            removals: Vec::new(),
            additions: Vec::new(),
            envelopes: Vec::new(),
            opaque_live,
        }
    }

    fn remove(
        &mut self,
        encoder: MempoolEventEncoder,
        event: MempoolEvent,
        observed_at: UnixTimestampMillis,
    ) -> Result<(), PostgresStoreError> {
        let transaction_id = event.transaction_id();
        self.append(encoder, transaction_id, observed_at, event)?;
        self.removals.push(transaction_id.as_bytes());
        self.opaque_live.remove(&transaction_id);
        Ok(())
    }

    /// Returns the first observation of the live opaque entry that `entry` decodes, or `None`
    /// when `entry` is opaque or the transaction's live row is not.
    fn opaque_observation(&self, entry: &MempoolEntry) -> Option<MempoolObservation> {
        if entry.is_opaque() {
            return None;
        }
        self.opaque_live.get(&entry.transaction_id()).copied()
    }

    /// Replaces a live opaque row with the decoded `entry`, appending only its `Added` event.
    /// The decoded entry keeps the opaque entry's first `observation`.
    fn upgrade_opaque(
        &mut self,
        encoder: MempoolEventEncoder,
        (entry, observation): (&MempoolEntry, MempoolObservation),
        observed_at: UnixTimestampMillis,
    ) -> Result<(), PostgresStoreError> {
        let transaction_id = entry.transaction_id().as_bytes();
        // The opaque row may be one this write inserts, and `mempool_tx` holds one row per
        // transaction.
        self.additions
            .retain(|addition| addition.transaction_id != transaction_id);
        self.removals.push(transaction_id);
        self.add(
            encoder,
            &entry.clone().with_observation(observation),
            observed_at,
        )
    }

    fn add(
        &mut self,
        encoder: MempoolEventEncoder,
        entry: &MempoolEntry,
        observed_at: UnixTimestampMillis,
    ) -> Result<(), PostgresStoreError> {
        let transaction_id = entry.transaction_id();
        let sequence = self.append(
            encoder,
            transaction_id,
            observed_at,
            MempoolEvent::Added {
                entry: entry.clone(),
            },
        )?;
        self.additions.push(MempoolRowAddition {
            transaction_id: transaction_id.as_bytes(),
            added_sequence: sequence,
            entry_bytes: encode_mempool_entry(entry),
            snapshot_wire_bytes: i64::try_from(mempool_snapshot_entry_encoded_len(entry))
                .unwrap_or(i64::MAX),
        });
        if entry.is_opaque() {
            self.opaque_live.insert(transaction_id, entry.observation());
        } else {
            self.opaque_live.remove(&transaction_id);
        }
        Ok(())
    }

    fn append(
        &mut self,
        encoder: MempoolEventEncoder,
        transaction_id: TransactionId,
        observed_at: UnixTimestampMillis,
        event: MempoolEvent,
    ) -> Result<i64, PostgresStoreError> {
        let sequence = self.latest_sequence.saturating_add(1);
        let sequence_i64 = u64_to_i64(sequence, "mempool_event_sequence")?;
        let envelope = encoder.encode(sequence, transaction_id, observed_at, event)?;
        self.latest_sequence = sequence;
        self.envelopes.push((sequence_i64, envelope));
        Ok(sequence_i64)
    }
}

/// Membership changes from the live rows to a complete node snapshot.
fn snapshot_changes(
    encoder: MempoolEventEncoder,
    mut changes: MempoolRowChanges,
    live: &BTreeSet<TransactionId>,
    (snapshot, reported_removals): (
        &[MempoolEntry],
        &[(PostgresMempoolRemoval, UnixTimestampMillis)],
    ),
    observed_at: UnixTimestampMillis,
) -> Result<MempoolRowChanges, PostgresStoreError> {
    let listed: BTreeSet<TransactionId> =
        snapshot.iter().map(MempoolEntry::transaction_id).collect();
    let reported: BTreeMap<TransactionId, &(PostgresMempoolRemoval, UnixTimestampMillis)> =
        reported_removals
            .iter()
            .map(|removal| (removal.0.transaction_id(), removal))
            .collect();
    for transaction_id in live.difference(&listed) {
        let (event, removed_at) = reported.get(transaction_id).map_or_else(
            || {
                (
                    MempoolEvent::Invalidated {
                        transaction_id: *transaction_id,
                        reason: MempoolEvictionReason::Unknown,
                    },
                    observed_at,
                )
            },
            |(removal, removed_at)| (removal.event(), *removed_at),
        );
        changes.remove(encoder, event, removed_at)?;
    }
    let mut seen = BTreeSet::new();
    for entry in snapshot {
        let transaction_id = entry.transaction_id();
        if !seen.insert(transaction_id) {
            continue;
        }
        if !live.contains(&transaction_id) {
            changes.add(encoder, entry, observed_at)?;
        } else if let Some(observation) = changes.opaque_observation(entry) {
            changes.upgrade_opaque(encoder, (entry, observation), observed_at)?;
        }
    }
    Ok(changes)
}

/// Membership changes a delta makes to the live rows it names.
fn delta_changes(
    encoder: MempoolEventEncoder,
    mut changes: MempoolRowChanges,
    mut live: BTreeSet<TransactionId>,
    delta: &PostgresMempoolDelta,
) -> Result<MempoolRowChanges, PostgresStoreError> {
    for (transaction_id, reason, observed_at) in &delta.invalidated {
        if live.remove(transaction_id) {
            changes.remove(
                encoder,
                MempoolEvent::Invalidated {
                    transaction_id: *transaction_id,
                    reason: *reason,
                },
                *observed_at,
            )?;
        }
    }
    for (transaction_id, block_id, observed_at) in &delta.mined {
        if live.remove(transaction_id) {
            changes.remove(
                encoder,
                MempoolEvent::Mined {
                    transaction_id: *transaction_id,
                    mined_height: block_id.height,
                    block_hash: block_id.hash,
                },
                *observed_at,
            )?;
        }
    }
    for (entry, observed_at) in &delta.added {
        if live.insert(entry.transaction_id()) {
            changes.add(encoder, entry, *observed_at)?;
        } else if let Some(observation) = changes.opaque_observation(entry) {
            changes.upgrade_opaque(encoder, (entry, observation), *observed_at)?;
        }
    }
    Ok(changes)
}

/// Mempool log position and snapshot epoch after an applied delta.
#[derive(Clone, Copy)]
struct AdvancedMempoolLog {
    latest_sequence: u64,
    oldest_retained_sequence: u64,
    snapshot_epoch: u64,
}

struct MempoolLeaseExpectation<'a> {
    owner_id: &'a str,
    term_i64: i64,
    ttl_secs: f64,
    expected_term: u64,
}

/// Reads the live transaction IDs, or only those among `among` when given.
async fn read_live_transaction_ids_txn(
    txn: &Transaction<'_>,
    schema: &str,
    among: Option<&[[u8; 32]]>,
) -> Result<BTreeSet<TransactionId>, PostgresStoreError> {
    let rows = match among {
        None => {
            txn.query_typed(
                &format!("SELECT transaction_id FROM {schema}.mempool_tx"),
                &[],
            )
            .await
        }
        Some(transaction_ids) => {
            let id_slices: Vec<&[u8]> = transaction_ids.iter().map(AsRef::as_ref).collect();
            txn.query_typed(
                &format!(
                    "SELECT transaction_id FROM {schema}.mempool_tx \
                     WHERE transaction_id = ANY($1::bytea[])"
                ),
                &[(&id_slices, Type::BYTEA_ARRAY)],
            )
            .await
        }
    }
    .map_err(|err| PostgresStoreError::sql("reading live mempool_tx rows", &err))?;
    rows.iter()
        .map(|row| {
            slice_to_array32(
                row.get(0),
                ArtifactFamily::MempoolEvent,
                "mempool_tx.transaction_id",
            )
            .map(TransactionId::from_bytes)
        })
        .collect()
}

/// Reads the live transactions whose `mempool_tx` row holds an opaque entry, with that
/// entry's first observation.
async fn read_opaque_observations_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<BTreeMap<TransactionId, MempoolObservation>, PostgresStoreError> {
    let rows = txn
        .query_typed(&format!("SELECT entry_bytes FROM {schema}.mempool_tx"), &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading live mempool_tx entries", &err))?;
    let mut opaque = BTreeMap::new();
    for row in &rows {
        let entry = decode_mempool_entry(row.get::<_, &[u8]>(0)).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })?;
        if entry.is_opaque() {
            opaque.insert(entry.transaction_id(), entry.observation());
        }
    }
    Ok(opaque)
}

#[derive(Clone, Copy)]
struct MempoolStateAdvance {
    floor_i64: i64,
    snapshot_epoch: i64,
    new_latest_i64: i64,
}

/// Prunes the event log and advances the writer state under the lease fence.
///
/// The fence is the transaction's last statement, so the lease row stays
/// unlocked, and heartbeats keep renewing it, while the earlier statements run.
async fn prune_and_advance_mempool_state_txn(
    txn: &Transaction<'_>,
    schema: &str,
    lease: &MempoolLeaseExpectation<'_>,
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
    let fenced = txn
        .execute_typed(
            &format!(
                "UPDATE {schema}.mempool_writer_state \
                 SET latest_sequence = $1, oldest_retained_sequence = $2, \
                     heartbeat_expires_at = clock_timestamp() + make_interval(secs => $3), \
                     updated_at = clock_timestamp(), snapshot_epoch = $5 \
                 WHERE id = 1 AND writer_term = $4 AND writer_identity = $6 \
                   AND heartbeat_expires_at >= clock_timestamp()"
            ),
            &[
                (&advance.new_latest_i64, Type::INT8),
                (&advance.floor_i64, Type::INT8),
                (&lease.ttl_secs, Type::FLOAT8),
                (&lease.term_i64, Type::INT8),
                (&advance.snapshot_epoch, Type::INT8),
                (&lease.owner_id, Type::TEXT),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("updating mempool_writer_state sequence", &err))?;
    if fenced == 0 {
        return Err(mempool_fence_lost(lease.expected_term));
    }
    Ok(())
}

/// Fails with a lost fence unless this term still holds an unexpired lease.
///
/// The check does not lock the lease row, so heartbeats keep renewing the
/// lease while the write runs. The write's final statement fences it again.
async fn check_mempool_lease_txn(
    txn: &Transaction<'_>,
    schema: &str,
    lease: &MempoolLeaseExpectation<'_>,
) -> Result<(), PostgresStoreError> {
    let held = txn
        .query_typed_opt(
            &format!(
                "SELECT 1 FROM {schema}.mempool_writer_state \
                 WHERE id = 1 AND writer_identity = $1 AND writer_term = $2 \
                   AND heartbeat_expires_at >= clock_timestamp()"
            ),
            &[(&lease.owner_id, Type::TEXT), (&lease.term_i64, Type::INT8)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("checking mempool writer lease", &err))?;
    if held.is_none() {
        return Err(mempool_fence_lost(lease.expected_term));
    }
    Ok(())
}

/// Renews the lease under its fence, as the final statement of a write that
/// changes no rows.
async fn renew_mempool_lease_txn(
    txn: &Transaction<'_>,
    schema: &str,
    lease: &MempoolLeaseExpectation<'_>,
) -> Result<(), PostgresStoreError> {
    let renewed = txn
        .execute_typed(
            &format!(
                "UPDATE {schema}.mempool_writer_state \
                 SET heartbeat_expires_at = clock_timestamp() + make_interval(secs => $1), \
                     updated_at = clock_timestamp() \
                 WHERE id = 1 AND writer_identity = $2 AND writer_term = $3 \
                   AND heartbeat_expires_at >= clock_timestamp()"
            ),
            &[
                (&lease.ttl_secs, Type::FLOAT8),
                (&lease.owner_id, Type::TEXT),
                (&lease.term_i64, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("renewing mempool writer lease", &err))?;
    if renewed == 0 {
        return Err(mempool_fence_lost(lease.expected_term));
    }
    Ok(())
}

fn mempool_fence_lost(expected_term: u64) -> PostgresStoreError {
    PostgresStoreError::WriterFenceLost {
        expected_term,
        reason: "mempool writer fence preempted or expired".to_owned(),
    }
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
    changes: &MempoolRowChanges,
) -> Result<(), PostgresStoreError> {
    if !changes.removals.is_empty() {
        let rm_slices: Vec<&[u8]> = changes.removals.iter().map(AsRef::as_ref).collect();
        txn.execute_typed(
            &format!("DELETE FROM {schema}.mempool_tx WHERE transaction_id = ANY($1::bytea[])"),
            &[(&rm_slices, Type::BYTEA_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("deleting removed mempool_tx rows", &err))?;
    }
    if !changes.additions.is_empty() {
        let mut txids: Vec<&[u8]> = Vec::with_capacity(changes.additions.len());
        let mut seqs = Vec::with_capacity(changes.additions.len());
        let mut blobs: Vec<&[u8]> = Vec::with_capacity(changes.additions.len());
        let mut wire_sizes = Vec::with_capacity(changes.additions.len());
        for addition in &changes.additions {
            txids.push(addition.transaction_id.as_slice());
            seqs.push(addition.added_sequence);
            blobs.push(addition.entry_bytes.as_slice());
            wire_sizes.push(addition.snapshot_wire_bytes);
        }
        txn.execute_typed(
            &format!(
                "INSERT INTO {schema}.mempool_tx \
                     (transaction_id, added_sequence, entry_bytes, snapshot_wire_bytes) \
                 SELECT * FROM unnest($1::bytea[], $2::int8[], $3::bytea[], $4::int8[])"
            ),
            &[
                (&txids, Type::BYTEA_ARRAY),
                (&seqs, Type::INT8_ARRAY),
                (&blobs, Type::BYTEA_ARRAY),
                (&wire_sizes, Type::INT8_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("inserting added mempool_tx rows", &err))?;
    }
    insert_mempool_envelopes(txn, schema, &changes.envelopes).await
}
