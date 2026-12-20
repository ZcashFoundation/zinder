//! PostgreSQL live mempool reader (`mempool_writer_state`, `mempool_tx`, `mempool_event`).

use std::{future::Future, num::NonZeroU32, sync::Arc, time::Duration};

use tokio::{sync::Mutex, time::Instant};
use tokio_postgres::types::Type;
use zinder_core::{BlockHeight, ChainEpochId, MempoolEntry, Network, TransactionId};
use zinder_store::{
    ArtifactFamily, MempoolEventEnvelope, MempoolEventPosition, SnapshotPageCursorAnchor,
    StreamCursorError, StreamCursorTokenV1, decode_mempool_entry,
    decode_mempool_event_envelope_for_sequence,
};

use crate::PostgresStoreError;
use crate::canonical_admission::{
    ReaderAdmission, admit_reader_in_txn, store_admission_lock_sql, store_admits_sql,
};
use crate::connection::PostgresClientPool;
use crate::encoding::{i64_to_u32, i64_to_u64, slice_to_array32, u64_to_i64};
use crate::reader::ready_store_generation;
use crate::schema::validate_schema_name;

/// Default bounded snapshot page byte cap (`3.5 MiB`), matching the gRPC mempool wire budget.
pub const DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES: usize = 3_670_016;

/// Stored envelope bytes one mempool event page reads beyond its first
/// event, so a page of large `Added` events stays bounded by bytes as well as
/// by count.
const MEMPOOL_EVENT_PAGE_MAX_BYTES: i64 = 3_670_016;

const MEMPOOL_TIP_TRANSITION_READ_WAIT: Duration = Duration::from_secs(5);
const MEMPOOL_TIP_TRANSITION_POLL_INTERVAL: Duration = Duration::from_millis(75);

/// One bounded page of the live mempool, with an event resume cursor shared by the walk.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostgresMempoolSnapshotPage {
    /// Canonical chain epoch visible when this page was read.
    pub chain_epoch_id: ChainEpochId,
    /// `MempoolEvents` after-cursor captured when the walk began.
    pub events_resume_cursor: Option<StreamCursorTokenV1>,
    /// Ordered pending mempool entries included in this page.
    pub entries: Vec<MempoolEntry>,
    /// Authenticated continuation for the next page, if truncated.
    pub next_cursor: Option<StreamCursorTokenV1>,
    /// Milliseconds since the writer certified the current snapshot. Lease
    /// renewals and deltas applied to it do not reset this age.
    pub snapshot_age_millis: u64,
    /// Latest durable mempool event sequence when the lease was observed.
    pub latest_sequence: u64,
}

/// One page of the durable mempool event log.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PostgresMempoolEventPage {
    /// Events in sequence order.
    pub events: Vec<MempoolEventEnvelope>,
    /// Whether the log holds events after the last one here, which the page
    /// left out to stay within its event count or bytes.
    pub more: bool,
}

/// Point lookup outcome from `mempool_tx`, gated by an active writer lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostgresMempoolTransactionLookup {
    /// Transaction is currently present in the mempool.
    Pending {
        /// The pending entry.
        entry: Box<MempoolEntry>,
        /// Canonical chain epoch visible when the entry was read.
        chain_epoch_id: ChainEpochId,
    },
    /// Live writer lease proves absence coherent with `chain_epoch_id`.
    Absent {
        /// Canonical chain epoch visible when absence was proven.
        chain_epoch_id: ChainEpochId,
    },
}

/// Configuration for opening a [`PostgresMempoolReader`].
#[derive(Clone, Debug)]
pub struct PostgresMempoolReaderConfig {
    /// Read pool configuration pointing at primary or read replica.
    pub pool: crate::connection::PostgresPoolConfig,
    /// Expected blockchain network name enforced against `mempool_writer_state` and `store_metadata`.
    pub expected_network: Network,
}

/// Read-only handle querying `mempool_writer_state`, `mempool_tx`, and `mempool_event`.
#[derive(Clone, Debug)]
pub struct PostgresMempoolReader {
    pool: PostgresClientPool,
    network: Network,
    cursor_auth_key: [u8; 32],
    store_generation: Arc<str>,
    tip_certification: Arc<TipCertificationWait>,
    /// The identity of the admitted schedule journal last read with a
    /// writer attestation, shared by this reader's clones.
    admitted_schedules: crate::writer_freshness::AdmittedScheduleCache,
}

impl PostgresMempoolReader {
    /// Connects to PostgreSQL and admits the ready store's generation and cursor key.
    pub async fn open(config: PostgresMempoolReaderConfig) -> Result<Self, PostgresStoreError> {
        let pool = PostgresClientPool::new_async(config.pool).await?;
        let _ = validate_schema_name(pool.schema_name())?;
        let schema = pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(config.expected_network);

        let network = config.expected_network;
        let (key, store_generation) = pool
            .with_read_transaction("admitting postgres mempool reader metadata", move |txn| {
                Box::pin(async move {
                    admit_reader_in_txn(&txn, &schema, network, ReaderAdmission::Open).await?;
                    crate::verify_canonical_layout_in_txn(&txn, &schema).await?;
                    let sql = format!(
                        "SELECT network, cursor_auth_key, canonical_identity
                         FROM {schema}.store_metadata WHERE id = 1 AND ready"
                    );
                    let row = txn
                        .query_typed_opt(&sql, &[])
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql(
                                "reading store_metadata for mempool reader",
                                &err,
                            )
                        })?
                        .ok_or_else(|| PostgresStoreError::StoreNotReady {
                            schema: schema.clone(),
                        })?;
                    let stored_net: String = row.get(0);
                    if stored_net != expected_net {
                        return Err(PostgresStoreError::admission(format!(
                            "mempool store network '{stored_net}' != expected '{expected_net}'"
                        )));
                    }
                    let raw_key: &[u8] = row.get(1);
                    let key =
                        slice_to_array32(raw_key, ArtifactFamily::BlockHeader, "cursor_auth_key")?;
                    let generation = ready_store_generation(&row)?;
                    Ok((txn, (key, Arc::from(generation))))
                })
            })
            .await?;

        Ok(Self::from_admitted(
            pool,
            config.expected_network,
            key,
            store_generation,
        ))
    }

    /// Wraps an already-admitted [`PostgresClientPool`], cursor key, and store generation.
    #[must_use]
    pub(crate) fn from_admitted(
        pool: PostgresClientPool,
        network: Network,
        cursor_auth_key: [u8; 32],
        store_generation: Arc<str>,
    ) -> Self {
        Self {
            pool,
            network,
            cursor_auth_key,
            store_generation,
            tip_certification: Arc::default(),
            admitted_schedules: crate::writer_freshness::AdmittedScheduleCache::default(),
        }
    }

    /// Verifies an opaque mempool event cursor token against this store's network and HMAC key, returning its sequence.
    pub fn decode_event_cursor(
        &self,
        token: &StreamCursorTokenV1,
    ) -> Result<u64, PostgresStoreError> {
        token
            .decode_mempool_event(self.network, self.cursor_auth_key)
            .map(|payload| payload.event_sequence)
            .map_err(|_| PostgresStoreError::EventCursorInvalid {
                reason: "invalid mempool event cursor token",
            })
    }

    /// Reads one bounded mempool snapshot page whose entries take at most
    /// `max_encoded_bytes` in an encoded `MempoolSnapshotResponse` (default
    /// 3.5 MiB). The first entry is returned even when it alone exceeds that.
    ///
    /// Pass the preceding page's `next_cursor` to preserve the original entries and event anchor
    /// across inserts. If an entry is removed or replaced, or the snapshot is reset, restart
    /// the walk after [`PostgresStoreError::SnapshotCursorExpired`].
    ///
    /// Fails closed with [`PostgresStoreError::MempoolUnavailable`] when `mempool_writer_state`
    /// is missing, its heartbeat has expired, or an uncertified tip is a reorg.
    /// The canonical store must also match this reader's admitted generation and cursor key.
    /// Returns [`PostgresStoreError::MempoolTipCertificationPending`] for an initial page
    /// when a live writer has yet to certify the visible tip.
    pub async fn snapshot_page(
        &self,
        from_cursor: Option<&StreamCursorTokenV1>,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
    ) -> Result<PostgresMempoolSnapshotPage, PostgresStoreError> {
        self.read_snapshot_page(from_cursor, max_entries, max_encoded_bytes, None)
            .await
    }

    /// Reads a continuation only in the stream's opening canonical epoch.
    /// Returns [`PostgresStoreError::MempoolStreamEpochChanged`] if the tip moved.
    pub async fn stream_snapshot_page(
        &self,
        cursor: &StreamCursorTokenV1,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
        opening_epoch: ChainEpochId,
    ) -> Result<PostgresMempoolSnapshotPage, PostgresStoreError> {
        self.read_snapshot_page(
            Some(cursor),
            max_entries,
            max_encoded_bytes,
            Some(opening_epoch),
        )
        .await
    }

    async fn read_snapshot_page(
        &self,
        from_cursor: Option<&StreamCursorTokenV1>,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
        opening_epoch: Option<ChainEpochId>,
    ) -> Result<PostgresMempoolSnapshotPage, PostgresStoreError> {
        let expected_net = zinder_core::wire::encode_zinder_native_chain_name(self.network);
        let continuation = from_cursor
            .map(|cursor| {
                cursor.decode_snapshot_page_with_generation(self.network, self.cursor_auth_key)
            })
            .transpose()
            .map_err(snapshot_cursor_error)?;
        let after = continuation.map(|(cursor, _)| cursor.after_transaction_id);
        let generation = continuation.map(|(_, generation)| generation);
        let rows = self
            .read_snapshot_rows(after, generation, max_entries, max_encoded_bytes.max(1))
            .await?;
        let (mut entries, mut status): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|row| row.get::<_, Option<&[u8]>>(0).is_some());
        let status = status.pop().ok_or(PostgresStoreError::MempoolUnavailable)?;
        verify_stream_epoch(&status, 2, opening_epoch)?;
        let state = decode_live_mempool_state(&status, expected_net, 2)?;
        state.require_snapshot(generation)?;
        entries.sort_unstable_by(|a, b| a.get::<_, &[u8]>(0).cmp(b.get::<_, &[u8]>(0)));
        let (entries, next_after_txid) =
            collect_bounded_mempool_rows(&entries, max_entries.get() as usize)?;
        let anchor = if let Some((cursor, _)) = continuation {
            cursor.events_resume_anchor
        } else {
            self.decode_snapshot_resume_anchor(state.latest_sequence, status.get("envelope_bytes"))?
        };
        let (events_resume_cursor, next_cursor) = snapshot_cursors(
            self.network,
            self.cursor_auth_key,
            anchor,
            next_after_txid,
            generation.unwrap_or_else(|| state.generation()),
        )?;
        Ok(PostgresMempoolSnapshotPage {
            chain_epoch_id: state.visible_epoch_id,
            events_resume_cursor,
            entries,
            next_cursor,
            snapshot_age_millis: state.certified_age_ms,
            latest_sequence: state.latest_sequence,
        })
    }

    /// Reads the first snapshot page, waiting for certification only within
    /// five seconds of certification loss or visible tip publication, whichever is later.
    pub async fn snapshot_page_waiting_for_tip(
        &self,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
    ) -> Result<PostgresMempoolSnapshotPage, PostgresStoreError> {
        self.pool.check_admission()?;
        self.tip_certification
            .read(
                || self.observe_tip_certification(),
                || self.snapshot_page(None, max_entries, max_encoded_bytes),
            )
            .await
    }

    /// Reads the status row and the pending rows of one page.
    ///
    /// Pending rows carry their entry only while the bytes they take in a
    /// `MempoolSnapshotResponse` fit in `max_encoded_bytes`, apart from the
    /// first row, and only within `max_entries`. The row after the last one
    /// with an entry comes back without it, so the page knows another follows
    /// without reading it. A row written without its size fits only as the
    /// first row.
    async fn read_snapshot_rows(
        &self,
        after: Option<TransactionId>,
        generation: Option<(u64, u64)>,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
    ) -> Result<Vec<tokio_postgres::Row>, PostgresStoreError> {
        let schema = self.pool.schema_name();
        let expected_net = zinder_core::wire::encode_zinder_native_chain_name(self.network);
        let limit = i64::from(max_entries.get().saturating_add(1));
        // The query adds one to the budget for a row without a stored size.
        let byte_budget = i64::try_from(max_encoded_bytes)
            .unwrap_or(i64::MAX)
            .min(i64::MAX - 1);
        let state_sql = live_mempool_state_sql(schema, self.network, 6);
        let after = after.map(TransactionId::as_bytes);
        let after_bytes = after.as_ref().map(<[u8; 32]>::as_slice);
        // Out-of-range cursor generations cannot match a valid database generation.
        let snapshot_epoch = generation.map(|(epoch, _)| i64::try_from(epoch).unwrap_or(-1));
        let as_of_sequence = generation.map(|(_, sequence)| i64::try_from(sequence).unwrap_or(-1));
        let sql = format!(
            "WITH state AS MATERIALIZED ({state_sql})
             SELECT NULL::BYTEA AS transaction_id, NULL::BYTEA AS entry_bytes,
                    state.*, event.envelope_bytes
             FROM (VALUES (1)) anchor(id) LEFT JOIN state ON true
             LEFT JOIN {schema}.mempool_event event
                 ON $1 IS NULL AND state.alive AND state.network = $3 AND state.certified
                 AND event.event_sequence = state.latest_sequence AND state.latest_sequence > 0
             UNION ALL
             SELECT pending.transaction_id,
                    CASE WHEN pending.position < $2
                              AND (pending.position = 1 OR pending.bytes_through <= $8)
                         THEN pending.entry_bytes END,
                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
             FROM state CROSS JOIN LATERAL (
                 SELECT transaction_id, entry_bytes,
                        ROW_NUMBER() OVER page AS position,
                        SUM(wire_bytes) OVER page AS bytes_through,
                        SUM(wire_bytes) OVER page - wire_bytes AS bytes_before
                 FROM (
                     SELECT transaction_id, entry_bytes,
                            COALESCE(snapshot_wire_bytes, $8 + 1) AS wire_bytes
                     FROM {schema}.mempool_tx
                     WHERE state.alive AND state.network = $3 AND state.certified
                       AND ($4 IS NULL OR state.snapshot_epoch = $4)
                       AND ($5 IS NULL OR ($5 BETWEEN 0 AND state.latest_sequence AND added_sequence <= $5))
                       AND ($1 IS NULL OR transaction_id > $1)
                     ORDER BY transaction_id LIMIT $2
                 ) limited
                 WINDOW page AS (ORDER BY transaction_id)
             ) pending
             WHERE pending.position <= 2 OR pending.bytes_before <= $8"
        );
        self.pool
            .read_typed_with_cancel(
                "reading postgres mempool snapshot page",
                (&sql, Some(&store_admission_lock_sql(schema))),
                &[
                    (&after_bytes, Type::BYTEA),
                    (&limit, Type::INT8),
                    (&expected_net, Type::TEXT),
                    (&snapshot_epoch, Type::INT8),
                    (&as_of_sequence, Type::INT8),
                    (&self.cursor_auth_key.as_slice(), Type::BYTEA),
                    (&self.store_generation.as_ref(), Type::TEXT),
                    (&byte_budget, Type::INT8),
                ],
                None,
            )
            .await
    }

    fn decode_snapshot_resume_anchor(
        &self,
        sequence: u64,
        envelope_bytes: Option<&[u8]>,
    ) -> Result<Option<MempoolEventPosition>, PostgresStoreError> {
        envelope_bytes
            .map(|raw| {
                decode_mempool_event_envelope_for_sequence(
                    sequence,
                    raw,
                    self.network,
                    self.cursor_auth_key,
                )
                .map(|env| env.position())
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
                })
            })
            .transpose()
    }

    /// Reads the canonical writer's latest freshness attestation, with its
    /// age measured by the database clock in the same query, or `None` when
    /// no writer of this store has published one.
    pub async fn writer_freshness(
        &self,
    ) -> Result<Option<zinder_core::ChainFreshness>, PostgresStoreError> {
        Ok(self
            .writer_attestation()
            .await?
            .map(|attestation| attestation.freshness))
    }

    /// Reads the canonical writer's latest freshness attestation as
    /// [`Self::writer_freshness`] does, with the schedule revision the store
    /// held in the same statement.
    pub async fn writer_attestation(
        &self,
    ) -> Result<Option<crate::PostgresWriterAttestation>, PostgresStoreError> {
        self.pool.check_admission()?;
        crate::writer_freshness::read_writer_attestation(
            &self.pool,
            &self.store_generation,
            self.network,
            &self.admitted_schedules,
        )
        .await
    }

    /// Looks up a transaction in a live snapshot certified for the visible tip,
    /// waiting for certification only within five seconds of certification loss or visible tip publication, whichever is later.
    pub async fn transaction_lookup(
        &self,
        txid: TransactionId,
    ) -> Result<PostgresMempoolTransactionLookup, PostgresStoreError> {
        self.pool.check_admission()?;
        self.tip_certification
            .read(
                || self.observe_tip_certification(),
                || self.transaction_lookup_once(txid),
            )
            .await
    }

    async fn observe_tip_certification(&self) -> Result<Option<Duration>, PostgresStoreError> {
        let schema = self.pool.schema_name();
        let sql = live_mempool_state_sql(schema, self.network, 1);
        let rows = self
            .pool
            .read_typed_with_cancel(
                "observing postgres mempool tip certification",
                (&sql, Some(&store_admission_lock_sql(schema))),
                &[
                    (&self.cursor_auth_key.as_slice(), Type::BYTEA),
                    (&self.store_generation.as_ref(), Type::TEXT),
                ],
                None,
            )
            .await?;
        let row = rows.first().ok_or(PostgresStoreError::MempoolUnavailable)?;
        let expected_net = zinder_core::wire::encode_zinder_native_chain_name(self.network);
        match decode_live_mempool_state(row, expected_net, 0)?.require_snapshot(None) {
            Ok(()) => Ok(None),
            Err(PostgresStoreError::MempoolTipCertificationPending) => {
                let remaining_ms: i64 = row.get("tip_wait_remaining_ms");
                Ok(Some(Duration::from_millis(remaining_ms.cast_unsigned())))
            }
            Err(err) => Err(err),
        }
    }

    async fn transaction_lookup_once(
        &self,
        txid: TransactionId,
    ) -> Result<PostgresMempoolTransactionLookup, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let network = self.network;
        let txid_bytes = txid.as_bytes();
        let auth_key = self.cursor_auth_key;
        let store_generation = Arc::clone(&self.store_generation);

        self.pool
            .with_read_transaction("looking up postgres mempool transaction", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(
                        &txn,
                        &schema,
                        network,
                        (&auth_key, &store_generation),
                        None,
                    )
                    .await?;
                    state.require_snapshot(None)?;
                    let sql = format!(
                        "SELECT entry_bytes FROM {schema}.mempool_tx WHERE transaction_id = $1"
                    );
                    let row = txn
                        .query_typed_opt(&sql, &[(&txid_bytes.as_slice(), Type::BYTEA)])
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql("querying mempool_tx point row", &err)
                        })?;
                    let outcome = if let Some(found) = row {
                        let raw: &[u8] = found.get(0);
                        let entry = decode_mempool_entry(raw).map_err(|err| {
                            PostgresStoreError::corrupt(
                                ArtifactFamily::MempoolEvent,
                                err.to_string(),
                            )
                        })?;
                        PostgresMempoolTransactionLookup::Pending {
                            entry: Box::new(entry),
                            chain_epoch_id: state.visible_epoch_id,
                        }
                    } else {
                        PostgresMempoolTransactionLookup::Absent {
                            chain_epoch_id: state.visible_epoch_id,
                        }
                    };
                    Ok((txn, outcome))
                })
            })
            .await
    }

    /// Reads ordered durable events after `after_sequence` (or from oldest) while the visible tip is certified.
    ///
    /// A page holds at most `limit` events and ends early once their stored
    /// envelopes reach 3.5 MiB, keeping its first event however large. It
    /// reports whether the log holds more events past it.
    pub async fn events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
    ) -> Result<PostgresMempoolEventPage, PostgresStoreError> {
        self.read_events_after(after_sequence, limit, None).await
    }

    /// Reads events only in the stream's opening canonical epoch.
    /// Returns [`PostgresStoreError::MempoolStreamEpochChanged`] if the tip moved.
    pub async fn stream_events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
        opening_epoch: ChainEpochId,
    ) -> Result<PostgresMempoolEventPage, PostgresStoreError> {
        self.read_events_after(after_sequence, limit, Some(opening_epoch))
            .await
    }

    async fn read_events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
        opening_epoch: Option<ChainEpochId>,
    ) -> Result<PostgresMempoolEventPage, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let limit_i64 = i64::from(limit.get());
        let network = self.network;
        let auth_key = self.cursor_auth_key;
        let store_generation = Arc::clone(&self.store_generation);

        self.pool
            .with_read_transaction("reading postgres mempool events", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(
                        &txn,
                        &schema,
                        network,
                        (&auth_key, &store_generation),
                        opening_epoch,
                    )
                    .await?;
                    state.require_snapshot(None)?;
                    let start_seq = if let Some(after) = after_sequence {
                        let next =
                            after
                                .checked_add(1)
                                .ok_or(PostgresStoreError::EventCursorInvalid {
                                    reason: "mempool cursor sequence overflows u64",
                                })?;
                        if next < state.oldest_retained_sequence {
                            return Err(PostgresStoreError::EventCursorExpired {
                                event_sequence: after,
                                oldest_retained_sequence: state.oldest_retained_sequence,
                            });
                        }
                        next
                    } else {
                        state.oldest_retained_sequence
                    };
                    if start_seq > state.latest_sequence {
                        return Ok((txn, PostgresMempoolEventPage::default()));
                    }
                    let events =
                        read_event_page(&txn, &schema, (start_seq, limit_i64), network, auth_key)
                            .await?;
                    let more = events
                        .last()
                        .is_some_and(|last| last.event_sequence < state.latest_sequence);
                    Ok((txn, PostgresMempoolEventPage { events, more }))
                })
            })
            .await
    }

    /// Reads current live mempool heartbeat metadata if active, or `Ok(None)` when expired/absent.
    pub async fn live_heartbeat_age(&self) -> Result<Option<Duration>, PostgresStoreError> {
        match self.read_live_state("probing mempool heartbeat").await {
            Ok(state) if state.alive => Ok(Some(Duration::from_millis(state.age_ms))),
            Ok(_) | Err(PostgresStoreError::MempoolUnavailable) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Returns how long the writer has gone without certifying the visible
    /// tip, from the later of the tip's publication and the writer's last loss
    /// of certification, or `None` while its snapshot is certified for the
    /// visible tip.
    ///
    /// Fails closed with [`PostgresStoreError::MempoolUnavailable`] when the
    /// writer has no live heartbeat.
    pub async fn uncertified_for(&self) -> Result<Option<Duration>, PostgresStoreError> {
        let schema = self.pool.schema_name();
        let state_sql = live_mempool_state_sql(schema, self.network, 1);
        let sql = format!(
            "SELECT state.*, \
                    GREATEST(0, 1000 * EXTRACT(EPOCH FROM (clock_timestamp() \
                        - GREATEST(m.certification_lost_at, s.visible_tip_published_at))))::INT8 \
                        AS uncertified_ms \
             FROM ({state_sql}) state, {schema}.store_metadata s, {schema}.mempool_writer_state m \
             WHERE s.id = 1 AND m.id = 1"
        );
        let rows = self
            .pool
            .read_typed_with_cancel(
                "measuring postgres mempool certification loss",
                (&sql, Some(&store_admission_lock_sql(schema))),
                &[
                    (&self.cursor_auth_key.as_slice(), Type::BYTEA),
                    (&self.store_generation.as_ref(), Type::TEXT),
                ],
                None,
            )
            .await?;
        let row = rows.first().ok_or(PostgresStoreError::MempoolUnavailable)?;
        let expected_net = zinder_core::wire::encode_zinder_native_chain_name(self.network);
        let state = decode_live_mempool_state(row, expected_net, 0)?;
        state.require_no_tip_regression()?;
        state.require_alive()?;
        if state.certified {
            return Ok(None);
        }
        let uncertified_ms: i64 = row.get("uncertified_ms");
        Ok(Some(Duration::from_millis(uncertified_ms.cast_unsigned())))
    }

    /// Reads the latest durable event sequence of a live mempool writer, the
    /// position after which a stream that starts at the live tail reads.
    ///
    /// Fails closed with [`PostgresStoreError::MempoolUnavailable`] when the
    /// writer's heartbeat has expired.
    pub async fn latest_event_sequence(&self) -> Result<u64, PostgresStoreError> {
        let state = self
            .read_live_state("reading postgres mempool live tail")
            .await?;
        state.require_no_tip_regression()?;
        state.require_alive()?;
        Ok(state.latest_sequence)
    }

    async fn read_live_state(
        &self,
        operation: &'static str,
    ) -> Result<LiveMempoolState, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let network = self.network;
        let auth_key = self.cursor_auth_key;
        let store_generation = Arc::clone(&self.store_generation);
        self.pool
            .with_read_transaction(operation, move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(
                        &txn,
                        &schema,
                        network,
                        (&auth_key, &store_generation),
                        None,
                    )
                    .await?;
                    Ok((txn, state))
                })
            })
            .await
    }
}

#[derive(Debug, Default)]
struct TipCertificationWait {
    observation: Mutex<Option<TipCertificationObservation>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TipCertificationStatus {
    Certified,
    Pending(Instant),
    Expired,
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TipCertificationObservation {
    next_poll: Instant,
    status: TipCertificationStatus,
}

impl TipCertificationObservation {
    fn new(observed_at: Instant, status: TipCertificationStatus) -> Self {
        Self {
            next_poll: observed_at + MEMPOOL_TIP_TRANSITION_POLL_INTERVAL,
            status,
        }
    }

    fn recheck_at(self) -> Instant {
        match self.status {
            TipCertificationStatus::Pending(until) => self.next_poll.min(until),
            TipCertificationStatus::Certified
            | TipCertificationStatus::Expired
            | TipCertificationStatus::Unavailable => self.next_poll,
        }
    }
}

impl TipCertificationWait {
    async fn poll<Probe>(
        probe: &(impl Fn() -> Probe + Sync),
        cached: &mut Option<TipCertificationObservation>,
    ) -> Result<TipCertificationObservation, PostgresStoreError>
    where
        Probe: Future<Output = Result<Option<Duration>, PostgresStoreError>> + Send,
    {
        // A cancelled refresh must not leave the superseded observation usable.
        *cached = None;
        let remaining = probe().await;
        let observed_at = Instant::now();
        let status = match remaining {
            Ok(None) => TipCertificationStatus::Certified,
            Ok(Some(remaining)) if remaining.is_zero() => TipCertificationStatus::Expired,
            Ok(Some(remaining)) => TipCertificationStatus::Pending(observed_at + remaining),
            Err(PostgresStoreError::MempoolUnavailable) => TipCertificationStatus::Unavailable,
            Err(
                err @ (PostgresStoreError::Connect { .. }
                | PostgresStoreError::Tls { .. }
                | PostgresStoreError::Sql { .. }
                | PostgresStoreError::SerializationFailure { .. }
                | PostgresStoreError::ReadDeadlineElapsed { .. }),
            ) => {
                *cached = Some(TipCertificationObservation::new(
                    observed_at,
                    TipCertificationStatus::Unavailable,
                ));
                return Err(err);
            }
            Err(err) => return Err(err),
        };
        let observation = TipCertificationObservation::new(observed_at, status);
        *cached = Some(observation);
        Ok(observation)
    }

    async fn read<T, Probe, Read>(
        &self,
        probe: impl Fn() -> Probe + Send + Sync,
        read: impl Fn() -> Read + Send + Sync,
    ) -> Result<T, PostgresStoreError>
    where
        Probe: Future<Output = Result<Option<Duration>, PostgresStoreError>> + Send,
        Read: Future<Output = Result<T, PostgresStoreError>> + Send,
    {
        let wait_until = Instant::now() + MEMPOOL_TIP_TRANSITION_READ_WAIT;
        // Reserve one polling interval for the final status and payload reads.
        // This timeout also covers acquiring the lock and running its elected read.
        tokio::time::timeout_at(
            wait_until + MEMPOOL_TIP_TRANSITION_POLL_INTERVAL,
            self.read_until(&probe, &read, wait_until),
        )
        .await
        .unwrap_or(Err(PostgresStoreError::MempoolTipCertificationPending))
    }

    async fn read_until<T, Probe, Read>(
        &self,
        probe: &(impl Fn() -> Probe + Sync),
        read: &(impl Fn() -> Read + Sync),
        wait_until: Instant,
    ) -> Result<T, PostgresStoreError>
    where
        Probe: Future<Output = Result<Option<Duration>, PostgresStoreError>> + Send,
        Read: Future<Output = Result<T, PostgresStoreError>> + Send,
    {
        use TipCertificationStatus::{Certified, Expired, Pending, Unavailable};

        let mut previous = None;
        loop {
            let observation = {
                let mut cached = self.observation.lock().await;
                let observation = match *cached {
                    Some(shared)
                        if Some(shared) != previous && shared.recheck_at() > Instant::now() =>
                    {
                        shared
                    }
                    _ => Self::poll(probe, &mut cached).await?,
                };
                drop(cached);
                observation
            };

            match observation.status {
                // The payload query still verifies certification and store generation.
                Certified => match read().await {
                    Err(PostgresStoreError::MempoolTipCertificationPending) => {}
                    outcome => return outcome,
                },
                Unavailable => return Err(PostgresStoreError::MempoolUnavailable),
                Expired => return Err(PostgresStoreError::MempoolTipCertificationPending),
                Pending(_) if Instant::now() >= wait_until => {
                    return Err(PostgresStoreError::MempoolTipCertificationPending);
                }
                Pending(_) => {
                    tokio::time::sleep_until(observation.recheck_at().min(wait_until)).await;
                }
            }
            previous = Some(observation);
        }
    }
}

struct LiveMempoolState {
    visible_epoch_id: ChainEpochId,
    snapshot_epoch: u64,
    alive: bool,
    certified: bool,
    upstream_tip_regressed: Option<crate::PostgresWriterTipRegression>,
    latest_sequence: u64,
    oldest_retained_sequence: u64,
    /// Time since the writer last renewed or changed its state.
    age_ms: u64,
    /// Time since the writer certified its current snapshot.
    certified_age_ms: u64,
}

impl LiveMempoolState {
    const fn generation(&self) -> (u64, u64) {
        (self.snapshot_epoch, self.latest_sequence)
    }

    const fn require_no_tip_regression(&self) -> Result<(), PostgresStoreError> {
        if let Some(regression) = self.upstream_tip_regressed {
            Err(PostgresStoreError::UpstreamTipRegressed {
                local_tip_height: regression.local_tip_height,
                observed_tip_height: regression.observed_tip_height,
            })
        } else {
            Ok(())
        }
    }

    const fn require_alive(&self) -> Result<(), PostgresStoreError> {
        if self.alive {
            Ok(())
        } else {
            Err(PostgresStoreError::MempoolUnavailable)
        }
    }

    fn require_snapshot(&self, continuation: Option<(u64, u64)>) -> Result<(), PostgresStoreError> {
        self.require_no_tip_regression()?;
        self.require_alive()?;
        if let Some((snapshot_epoch, as_of_sequence)) = continuation
            && (!self.certified
                || snapshot_epoch != self.snapshot_epoch
                || as_of_sequence > self.latest_sequence)
        {
            return Err(PostgresStoreError::SnapshotCursorExpired);
        }
        if self.certified {
            Ok(())
        } else {
            Err(PostgresStoreError::MempoolTipCertificationPending)
        }
    }
}

async fn read_live_mempool_state(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    network: Network,
    (auth_key, store_generation): (&[u8; 32], &str),
    opening_epoch: Option<ChainEpochId>,
) -> Result<LiveMempoolState, PostgresStoreError> {
    let sql = live_mempool_state_sql(schema, network, 1);
    let lock = store_admission_lock_sql(schema);
    let auth_key = auth_key.as_slice();
    let params = [
        (&auth_key as _, Type::BYTEA),
        (&store_generation as _, Type::TEXT),
    ];
    // The lock is sent first, so the repeatable-read snapshot follows it.
    let (locked, state) = tokio::join!(
        biased;
        txn.batch_execute(&lock),
        txn.query_typed_opt(&sql, &params),
    );
    let Some(row) = locked
        .and(state)
        .map_err(|err| PostgresStoreError::sql("reading mempool_writer_state", &err))?
    else {
        return Err(PostgresStoreError::MempoolUnavailable);
    };
    verify_stream_epoch(&row, 0, opening_epoch)?;
    let expected_net = zinder_core::wire::encode_zinder_native_chain_name(network);
    decode_live_mempool_state(&row, expected_net, 0)
}

/// The row every mempool read decides on, or none.
///
/// It carries [`store_admits_sql`], so a mempool reader that outlives an
/// owner's blocking step fails closed instead of reading rows whose layout
/// this binary may not decode.
fn live_mempool_state_sql(schema: &str, network: Network, key_param: usize) -> String {
    let generation_param = key_param + 1;
    let wait_ms = MEMPOOL_TIP_TRANSITION_READ_WAIT.as_millis();
    format!(
        "SELECT m.latest_sequence, m.oldest_retained_sequence, m.network, \
                (m.heartbeat_expires_at > clock_timestamp()) AS alive, \
                GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - m.updated_at)) * 1000.0)::FLOAT8, \
                s.visible_epoch_id, m.snapshot_epoch, \
                COALESCE(m.certified_tip_height = s.visible_tip_height \
                    AND m.certified_tip_hash = s.visible_tip_hash, FALSE) AS certified, \
                LEAST({wait_ms}, GREATEST(0, {wait_ms} - 1000 * EXTRACT(EPOCH FROM (clock_timestamp() \
                    - GREATEST(m.certification_lost_at, s.visible_tip_published_at)))))::INT8 AS tip_wait_remaining_ms, \
                GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() \
                    - CASE WHEN m.snapshot_certified_term = m.writer_term \
                        THEN m.snapshot_certified_at ELSE m.updated_at END)) * 1000.0)::FLOAT8 \
                    AS certified_age_ms, \
                s.visible_tip_height, \
                w.state AS freshness_state, \
                w.upstream_committed_height AS freshness_upstream_committed_height \
         FROM {schema}.store_metadata s \
         LEFT JOIN {schema}.mempool_writer_state m ON m.id = 1 \
         LEFT JOIN {schema}.writer_freshness w ON w.id = 1 \
         WHERE s.id = 1 AND s.ready \
           AND s.cursor_auth_key = ${key_param} AND s.canonical_identity = ${generation_param} \
           AND {}",
        store_admits_sql(schema, network)
    )
}

fn verify_stream_epoch(
    row: &tokio_postgres::Row,
    offset: usize,
    opening_epoch: Option<ChainEpochId>,
) -> Result<(), PostgresStoreError> {
    if let Some(opening_epoch) = opening_epoch
        && let Some(visible_epoch) = row.get::<_, Option<i64>>(offset + 5)
        && i64_to_u64(
            visible_epoch,
            ArtifactFamily::BlockHeader,
            "visible_epoch_id",
        )? != opening_epoch.value()
    {
        return Err(PostgresStoreError::MempoolStreamEpochChanged);
    }
    Ok(())
}

/// Rounds an age the state query clamps at zero to whole milliseconds.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "GREATEST(0.0, ...) ensures non-negative age milliseconds bounded in u64"
)]
fn age_millis(age: f64) -> u64 {
    age.round() as u64
}

fn decode_live_mempool_state(
    row: &tokio_postgres::Row,
    expected_net: &str,
    offset: usize,
) -> Result<LiveMempoolState, PostgresStoreError> {
    let Some(visible_tip_raw) = row.get::<_, Option<i64>>(offset + 10) else {
        return Err(PostgresStoreError::MempoolUnavailable);
    };
    let visible_tip_height = BlockHeight::new(i64_to_u32(
        visible_tip_raw,
        ArtifactFamily::BlockHeader,
        "visible_tip_height",
    )?);
    let upstream_tip_regressed = crate::writer_freshness::decode_tip_regression(
        row.get(offset + 11),
        row.get(offset + 12),
        visible_tip_height,
    )?;
    let stored_net: Option<&str> = row.get(offset + 2);
    if let Some(stored_net) = stored_net
        && stored_net != expected_net
    {
        return Err(PostgresStoreError::admission(format!(
            "mempool_writer_state network '{stored_net}' != expected '{expected_net}'"
        )));
    }
    let alive = stored_net.is_some() && row.get::<_, Option<bool>>(offset + 3).unwrap_or(false);
    let Some(epoch_i64) = row.get::<_, Option<i64>>(offset + 5) else {
        return Err(PostgresStoreError::MempoolUnavailable);
    };
    let epoch_raw = i64_to_u64(epoch_i64, ArtifactFamily::BlockHeader, "visible_epoch_id")?;
    if !alive {
        return Ok(LiveMempoolState {
            visible_epoch_id: ChainEpochId::new(epoch_raw),
            snapshot_epoch: 0,
            alive: false,
            certified: false,
            upstream_tip_regressed,
            latest_sequence: 0,
            oldest_retained_sequence: 0,
            age_ms: 0,
            certified_age_ms: 0,
        });
    }
    let latest_sequence = i64_to_u64(
        row.get(offset),
        ArtifactFamily::MempoolEvent,
        "latest_sequence",
    )?;
    let oldest_retained_sequence = i64_to_u64(
        row.get(offset + 1),
        ArtifactFamily::MempoolEvent,
        "oldest_retained_sequence",
    )?;
    Ok(LiveMempoolState {
        visible_epoch_id: ChainEpochId::new(epoch_raw),
        snapshot_epoch: i64_to_u64(
            row.get(offset + 6),
            ArtifactFamily::MempoolEvent,
            "snapshot_epoch",
        )?,
        alive: true,
        certified: row.get(offset + 7),
        upstream_tip_regressed,
        latest_sequence,
        oldest_retained_sequence,
        age_ms: age_millis(row.get(offset + 4)),
        certified_age_ms: age_millis(row.get(offset + 9)),
    })
}

/// Reads the events of one page from `start_sequence`, at most `limit` of
/// them. The page keeps its first event and then the events whose stored
/// envelopes fit in [`MEMPOOL_EVENT_PAGE_MAX_BYTES`].
async fn read_event_page(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    (start_sequence, limit): (u64, i64),
    network: Network,
    auth_key: [u8; 32],
) -> Result<Vec<MempoolEventEnvelope>, PostgresStoreError> {
    let start = u64_to_i64(start_sequence, "mempool start sequence")?;
    let sql = format!(
        "SELECT event_sequence, envelope_bytes FROM ( \
             SELECT event_sequence, envelope_bytes, \
                    ROW_NUMBER() OVER page AS position, \
                    SUM(octet_length(envelope_bytes)) OVER page AS bytes_through \
             FROM ( \
                 SELECT event_sequence, envelope_bytes FROM {schema}.mempool_event \
                 WHERE event_sequence >= $1 ORDER BY event_sequence ASC LIMIT $2 \
             ) limited \
             WINDOW page AS (ORDER BY event_sequence) \
         ) sized \
         WHERE position = 1 OR bytes_through <= $3 \
         ORDER BY event_sequence ASC"
    );
    let rows = txn
        .query_typed(
            &sql,
            &[
                (&start, Type::INT8),
                (&limit, Type::INT8),
                (&MEMPOOL_EVENT_PAGE_MAX_BYTES, Type::INT8),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("querying mempool_event stream", &err))?;
    rows.iter()
        .map(|row| {
            let sequence = i64_to_u64(row.get(0), ArtifactFamily::MempoolEvent, "event_sequence")?;
            decode_mempool_event_envelope_for_sequence(sequence, row.get(1), network, auth_key)
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
                })
        })
        .collect()
}

fn collect_bounded_mempool_rows(
    rows: &[tokio_postgres::Row],
    max_entries: usize,
) -> Result<(Vec<MempoolEntry>, Option<TransactionId>), PostgresStoreError> {
    let mut entries = Vec::with_capacity(rows.len().min(max_entries));
    let mut last_included_txid: Option<TransactionId> = None;

    for (idx, row) in rows.iter().enumerate() {
        // The query sends an entry only while the page's response budget and
        // entry count hold, so the row after the last one comes without it.
        let entry_raw: Option<&[u8]> = row.get(1);
        let Some(entry_raw) = entry_raw.filter(|_| idx < max_entries) else {
            return Ok((entries, last_included_txid));
        };
        let txid_raw: &[u8] = row.get(0);
        let txid = TransactionId::from_bytes(slice_to_array32(
            txid_raw,
            ArtifactFamily::MempoolEvent,
            "mempool_tx.transaction_id",
        )?);
        let entry = decode_mempool_entry(entry_raw).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })?;
        last_included_txid = Some(txid);
        entries.push(entry);
    }
    Ok((entries, None))
}

fn snapshot_cursors(
    network: Network,
    auth_key: [u8; 32],
    events_resume_anchor: Option<MempoolEventPosition>,
    next_after_txid: Option<TransactionId>,
    generation: (u64, u64),
) -> Result<(Option<StreamCursorTokenV1>, Option<StreamCursorTokenV1>), PostgresStoreError> {
    let events_resume_cursor = events_resume_anchor
        .map(|anchor| {
            StreamCursorTokenV1::mempool_event(
                network,
                anchor.event_sequence,
                anchor.transaction_id,
                auth_key,
            )
        })
        .transpose()
        .map_err(snapshot_cursor_error)?;
    let next_cursor = next_after_txid
        .map(|after_transaction_id| {
            StreamCursorTokenV1::snapshot_page_with_generation(
                SnapshotPageCursorAnchor {
                    network,
                    events_resume_anchor,
                    after_transaction_id,
                },
                auth_key,
                generation,
            )
        })
        .transpose()
        .map_err(snapshot_cursor_error)?;
    Ok((events_resume_cursor, next_cursor))
}

const fn snapshot_cursor_error(_: StreamCursorError) -> PostgresStoreError {
    PostgresStoreError::EventCursorInvalid {
        reason: "invalid mempool snapshot cursor token",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::{pending, ready},
        sync::atomic::{AtomicUsize, Ordering},
    };

    use tokio::task::JoinSet;

    #[tokio::test(start_paused = true)]
    async fn concurrent_waiters_share_certification_reads() {
        for waiters in [1, 200] {
            let wait = Arc::new(TipCertificationWait::default());
            let start = Instant::now();
            let certification_at = MEMPOOL_TIP_TRANSITION_POLL_INTERVAL * 3;
            let probes = Arc::new(AtomicUsize::new(0));
            let reads = Arc::new(AtomicUsize::new(0));
            let mut requests = JoinSet::new();
            for _ in 0..waiters {
                let (wait, probes, reads) =
                    (Arc::clone(&wait), Arc::clone(&probes), Arc::clone(&reads));
                requests.spawn(async move {
                    wait.read(
                        || async {
                            probes.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(1)).await;
                            let still_pending = start.elapsed() < certification_at;
                            Ok(still_pending.then_some(MEMPOOL_TIP_TRANSITION_READ_WAIT))
                        },
                        || {
                            reads.fetch_add(1, Ordering::Relaxed);
                            ready(if start.elapsed() < certification_at {
                                Err(PostgresStoreError::MempoolTipCertificationPending)
                            } else {
                                Ok(())
                            })
                        },
                    )
                    .await
                });
            }
            while let Some(outcome) = requests.join_next().await {
                assert!(matches!(outcome, Ok(Ok(()))));
            }
            assert_eq!(probes.load(Ordering::Relaxed), 4);
            assert_eq!(reads.load(Ordering::Relaxed), waiters);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn certification_gets_a_final_shared_check_at_expiry() {
        let start = Instant::now();
        let remaining = Duration::from_millis(50);
        let certification_at = Duration::from_millis(45);
        let wait = TipCertificationWait::default();
        let probes = AtomicUsize::new(0);
        let probe = || {
            probes.fetch_add(1, Ordering::Relaxed);
            ready(Ok((start.elapsed() < certification_at).then_some(remaining)))
        };
        let read = || {
            ready(if start.elapsed() < certification_at {
                Err(PostgresStoreError::MempoolTipCertificationPending)
            } else {
                Ok(())
            })
        };
        let (first, second) = tokio::join!(wait.read(probe, read), wait.read(probe, read));
        assert!(first.is_ok() && second.is_ok());
        assert_eq!(start.elapsed(), remaining);
        assert_eq!(probes.load(Ordering::Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn new_lookup_refreshes_a_pending_observation_at_expiry() {
        let wait = TipCertificationWait::default();
        let started_at = Instant::now();
        *wait.observation.lock().await = Some(TipCertificationObservation::new(
            started_at,
            TipCertificationStatus::Pending(started_at),
        ));
        assert!(
            wait.read(|| ready(Ok(None)), || ready(Ok(())))
                .await
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn certification_window_starts_at_probe_completion() {
        let start = Instant::now();
        let wait = TipCertificationWait::default();
        let checkout = Duration::from_millis(150);
        let remaining = Duration::from_millis(40);
        let probes = AtomicUsize::new(0);
        let outcome = wait
            .read(
                || async {
                    if probes.fetch_add(1, Ordering::Relaxed) == 0 {
                        tokio::time::sleep(checkout).await;
                        Ok(Some(remaining))
                    } else {
                        Ok(None)
                    }
                },
                || {
                    ready(if start.elapsed() < checkout + remaining {
                        Err(PostgresStoreError::MempoolTipCertificationPending)
                    } else {
                        Ok(())
                    })
                },
            )
            .await;
        assert!(outcome.is_ok());
        assert_eq!(start.elapsed(), checkout + remaining);
        assert_eq!(probes.load(Ordering::Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn database_failure_is_shared_by_waiters_with_an_overdue_observation() {
        let wait = Arc::new(TipCertificationWait::default());
        let expired_at = Instant::now();
        *wait.observation.lock().await = Some(TipCertificationObservation::new(
            expired_at,
            TipCertificationStatus::Pending(expired_at),
        ));
        let probes = Arc::new(AtomicUsize::new(0));
        let mut requests = JoinSet::new();
        for _ in 0..200 {
            let (wait, probes) = (Arc::clone(&wait), Arc::clone(&probes));
            requests.spawn(async move {
                wait.read(
                    || async {
                        probes.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        Err(PostgresStoreError::Connect {
                            operation: "testing certification probe",
                            detail: "connection lost".into(),
                        })
                    },
                    pending::<Result<(), PostgresStoreError>>,
                )
                .await
            });
        }
        let mut connect_errors = 0;
        while let Some(outcome) = requests.join_next().await {
            if matches!(outcome, Ok(Err(PostgresStoreError::Connect { .. }))) {
                connect_errors += 1;
            } else {
                assert!(matches!(
                    outcome,
                    Ok(Err(PostgresStoreError::MempoolUnavailable))
                ));
            }
        }
        assert_eq!(connect_errors, 1);
        assert_eq!(probes.load(Ordering::Relaxed), 1);
        assert!(expired_at.elapsed() < MEMPOOL_TIP_TRANSITION_POLL_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_snapshot_payload_does_not_block_a_transaction_lookup() {
        let wait = TipCertificationWait::default();
        let probe = || ready(Ok(None));
        let (snapshot, lookup) = tokio::join!(
            wait.read(probe, || async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok("snapshot")
            }),
            async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                tokio::time::timeout(
                    Duration::from_millis(5),
                    wait.read(probe, || ready(Ok("transaction"))),
                )
                .await
            },
        );
        assert!(matches!(snapshot, Ok("snapshot")));
        assert!(matches!(lookup, Ok(Ok("transaction"))));
    }

    #[tokio::test(start_paused = true)]
    async fn stale_certified_cache_checks_for_withdrawal_before_reading_payloads() {
        let wait = Arc::new(TipCertificationWait::default());
        assert!(
            wait.read(|| ready(Ok(None)), || ready(Ok(())))
                .await
                .is_ok()
        );
        tokio::time::advance(MEMPOOL_TIP_TRANSITION_POLL_INTERVAL).await;

        let probes = Arc::new(AtomicUsize::new(0));
        let payloads = Arc::new(AtomicUsize::new(0));
        let mut requests = JoinSet::new();
        for _ in 0..200 {
            let (wait, probes, payloads) = (
                Arc::clone(&wait),
                Arc::clone(&probes),
                Arc::clone(&payloads),
            );
            requests.spawn(async move {
                wait.read(
                    || async {
                        let probe_index = probes.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        Ok((probe_index == 0).then_some(MEMPOOL_TIP_TRANSITION_READ_WAIT))
                    },
                    || {
                        payloads.fetch_add(1, Ordering::Relaxed);
                        ready(if probes.load(Ordering::Relaxed) < 2 {
                            Err(PostgresStoreError::MempoolTipCertificationPending)
                        } else {
                            Ok(())
                        })
                    },
                )
                .await
            });
        }
        while let Some(outcome) = requests.join_next().await {
            assert!(matches!(outcome, Ok(Ok(()))));
        }
        assert_eq!(probes.load(Ordering::Relaxed), 2);
        assert_eq!(payloads.load(Ordering::Relaxed), 200);
    }

    #[tokio::test(start_paused = true)]
    async fn certification_probe_and_lock_wait_are_bounded() {
        let start = Instant::now();
        let wait = TipCertificationWait::default();
        let read = || {
            ready(Err::<(), _>(
                PostgresStoreError::MempoolTipCertificationPending,
            ))
        };
        let probe = pending::<Result<Option<Duration>, PostgresStoreError>>;
        let (leader, follower) = tokio::join!(wait.read(probe, read), wait.read(probe, read));
        assert!(matches!(
            leader,
            Err(PostgresStoreError::MempoolTipCertificationPending)
        ));
        assert!(matches!(
            follower,
            Err(PostgresStoreError::MempoolTipCertificationPending)
        ));
        assert_eq!(
            start.elapsed(),
            MEMPOOL_TIP_TRANSITION_READ_WAIT + MEMPOOL_TIP_TRANSITION_POLL_INTERVAL
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_probe_leader_releases_the_next_waiter() {
        let wait = TipCertificationWait::default();
        let probes = AtomicUsize::new(0);
        let probe = || async {
            if probes.fetch_add(1, Ordering::Relaxed) == 0 {
                pending().await
            } else {
                Ok(None)
            }
        };
        let deadline = Duration::from_millis(5);
        let (leader, follower) = tokio::join!(
            tokio::time::timeout(
                deadline,
                wait.read(probe, || {
                    ready(Err::<(), _>(
                        PostgresStoreError::MempoolTipCertificationPending,
                    ))
                })
            ),
            async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                wait.read(probe, || ready(Ok(()))).await
            },
        );
        assert!(leader.is_err());
        assert!(follower.is_ok());
        assert_eq!(probes.load(Ordering::Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn cached_certification_still_checks_the_payload_and_bounds_a_stalled_read() {
        let start = Instant::now();
        let wait = TipCertificationWait::default();
        let probes = AtomicUsize::new(0);
        let reads = AtomicUsize::new(0);
        assert!(
            wait.read(|| ready(Ok(None)), || ready(Ok(())),)
                .await
                .is_ok()
        );
        let outcome = wait
            .read(
                || {
                    probes.fetch_add(1, Ordering::Relaxed);
                    ready(Ok(None))
                },
                || async {
                    if reads.fetch_add(1, Ordering::Relaxed) == 0 {
                        Err(PostgresStoreError::MempoolTipCertificationPending)
                    } else {
                        pending::<Result<(), PostgresStoreError>>().await
                    }
                },
            )
            .await;
        assert!(matches!(
            outcome,
            Err(PostgresStoreError::MempoolTipCertificationPending)
        ));
        assert_eq!(probes.load(Ordering::Relaxed), 1);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        assert_eq!(
            start.elapsed(),
            MEMPOOL_TIP_TRANSITION_READ_WAIT + MEMPOOL_TIP_TRANSITION_POLL_INTERVAL
        );
    }

    #[tokio::test(start_paused = true)]
    async fn non_pending_errors_return_without_retrying() {
        let start = Instant::now();
        let wait = TipCertificationWait::default();
        let outcome = wait
            .read(
                || ready(Ok(None)),
                || ready(Err::<(), _>(PostgresStoreError::SnapshotCursorExpired)),
            )
            .await;
        assert!(matches!(
            outcome,
            Err(PostgresStoreError::SnapshotCursorExpired)
        ));
        let outcome = wait
            .read(
                || ready(Err(PostgresStoreError::SnapshotCursorExpired)),
                || {
                    ready(Err::<(), _>(
                        PostgresStoreError::MempoolTipCertificationPending,
                    ))
                },
            )
            .await;
        assert!(matches!(
            outcome,
            Err(PostgresStoreError::SnapshotCursorExpired)
        ));
        assert!(start.elapsed().is_zero());
    }
}
