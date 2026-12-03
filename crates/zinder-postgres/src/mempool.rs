//! PostgreSQL live mempool reader (`mempool_writer_state`, `mempool_tx`, `mempool_event`).

use std::{future::Future, num::NonZeroU32, sync::Arc, time::Duration};

use tokio::{sync::Mutex, time::Instant};
use tokio_postgres::types::Type;
use zinder_core::{ChainEpochId, MempoolEntry, Network, TransactionId};
use zinder_store::{
    ArtifactFamily, MempoolEventEnvelope, MempoolEventPosition, SnapshotPageCursorAnchor,
    StreamCursorError, StreamCursorTokenV1, decode_mempool_entry,
    decode_mempool_event_envelope_for_sequence, encode_mempool_entry,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::{EVENT_KIND_REVERTED, i64_to_u64, slice_to_array32, u64_to_i64};
use crate::reader::store_generation_sql;
use crate::schema::validate_schema_name;

/// Default bounded snapshot page byte cap (`3.5 MiB`), matching the gRPC mempool wire budget.
pub const DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES: usize = 3_670_016;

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
    /// Current wall-clock age in milliseconds since the mempool writer last renewed its lease.
    pub snapshot_age_millis: u64,
    /// Latest durable mempool event sequence when the lease was observed.
    pub latest_sequence: u64,
}

/// Point lookup outcome from `mempool_tx`, gated by an active writer lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostgresMempoolTransactionLookup {
    /// Transaction is currently present in the mempool.
    Pending(Box<MempoolEntry>),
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
}

impl PostgresMempoolReader {
    /// Connects to PostgreSQL and admits the ready store's generation and cursor key.
    pub async fn open(config: PostgresMempoolReaderConfig) -> Result<Self, PostgresStoreError> {
        let pool = PostgresClientPool::new_async(config.pool).await?;
        let _ = validate_schema_name(pool.schema_name())?;
        let schema = pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(config.expected_network);

        let (key, store_generation) = pool
            .with_read_transaction("admitting postgres mempool reader metadata", move |txn| {
                Box::pin(async move {
                    let generation = store_generation_sql(&schema);
                    let sql = format!(
                        "SELECT network, cursor_auth_key, schema_version, {generation} AS store_generation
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
                    let schema_version: i32 = row.get(2);
                    if schema_version != crate::CANONICAL_SCHEMA_FORMAT_VERSION {
                        return Err(PostgresStoreError::admission(format!(
                            "unsupported schema_version {schema_version}"
                        )));
                    }
                    let stored_net: String = row.get(0);
                    if stored_net != expected_net {
                        return Err(PostgresStoreError::admission(format!(
                            "mempool store network '{stored_net}' != expected '{expected_net}'"
                        )));
                    }
                    let raw_key: &[u8] = row.get(1);
                    let key =
                        slice_to_array32(raw_key, ArtifactFamily::BlockHeader, "cursor_auth_key")?;
                    let generation: Option<&str> = row.get("store_generation");
                    let generation = generation.ok_or_else(|| {
                        PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, "READY store has no construction epoch")
                    })?;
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

    /// Reads one bounded mempool snapshot page (`<= max_encoded_bytes`, default 3.5 MiB).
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
        let limit = i64::from(max_entries.get().saturating_add(1));
        let rows = self
            .read_snapshot_rows(after, generation, limit, expected_net)
            .await?;
        let (mut entries, mut status): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|row| row.get::<_, Option<&[u8]>>(0).is_some());
        let status = status.pop().ok_or(PostgresStoreError::MempoolUnavailable)?;
        verify_stream_epoch(&status, 2, opening_epoch)?;
        let state = decode_live_mempool_state(&status, expected_net, 2)?;
        state.require_snapshot(generation)?;
        entries.sort_unstable_by(|a, b| a.get::<_, &[u8]>(0).cmp(b.get::<_, &[u8]>(0)));
        let (entries, next_after_txid) = collect_bounded_mempool_rows(
            &entries,
            max_entries.get() as usize,
            max_encoded_bytes.max(1),
        )?;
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
            snapshot_age_millis: state.age_ms,
            latest_sequence: state.latest_sequence,
        })
    }

    /// Reads the first snapshot page, waiting for certification only within
    /// five seconds of the visible epoch's creation.
    pub async fn snapshot_page_waiting_for_tip(
        &self,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
    ) -> Result<PostgresMempoolSnapshotPage, PostgresStoreError> {
        self.tip_certification
            .read(
                || self.observe_tip_certification(),
                || self.snapshot_page(None, max_entries, max_encoded_bytes),
            )
            .await
    }

    async fn read_snapshot_rows(
        &self,
        after: Option<TransactionId>,
        generation: Option<(u64, u64)>,
        limit: i64,
        expected_net: &str,
    ) -> Result<Vec<tokio_postgres::Row>, PostgresStoreError> {
        let schema = self.pool.schema_name();
        let state_sql = live_mempool_state_sql(schema, 6);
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
             SELECT pending.transaction_id, pending.entry_bytes,
                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
             FROM state CROSS JOIN LATERAL (
                 SELECT transaction_id, entry_bytes FROM {schema}.mempool_tx
                 WHERE state.alive AND state.network = $3 AND state.certified
                   AND ($4 IS NULL OR state.snapshot_epoch = $4)
                   AND ($5 IS NULL OR ($5 BETWEEN 0 AND state.latest_sequence AND added_sequence <= $5))
                   AND ($1 IS NULL OR transaction_id > $1)
                 ORDER BY transaction_id LIMIT $2
             ) pending"
        );
        self.pool
            .read_typed(
                "reading postgres mempool snapshot page",
                &sql,
                &[
                    (&after_bytes, Type::BYTEA),
                    (&limit, Type::INT8),
                    (&expected_net, Type::TEXT),
                    (&snapshot_epoch, Type::INT8),
                    (&as_of_sequence, Type::INT8),
                    (&self.cursor_auth_key.as_slice(), Type::BYTEA),
                    (&self.store_generation.as_ref(), Type::TEXT),
                ],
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

    /// Looks up a transaction in a live snapshot certified for the visible tip,
    /// waiting for certification only within five seconds of the visible epoch's creation.
    pub async fn transaction_lookup(
        &self,
        txid: TransactionId,
    ) -> Result<PostgresMempoolTransactionLookup, PostgresStoreError> {
        self.tip_certification
            .read(
                || self.observe_tip_certification(),
                || self.transaction_lookup_once(txid),
            )
            .await
    }

    async fn observe_tip_certification(&self) -> Result<Option<Instant>, PostgresStoreError> {
        let schema = self.pool.schema_name();
        let sql = live_mempool_state_sql(schema, 1);
        let started_at = Instant::now();
        let rows = self
            .pool
            .read_typed(
                "observing postgres mempool tip certification",
                &sql,
                &[
                    (&self.cursor_auth_key.as_slice(), Type::BYTEA),
                    (&self.store_generation.as_ref(), Type::TEXT),
                ],
            )
            .await?;
        let row = rows.first().ok_or(PostgresStoreError::MempoolUnavailable)?;
        let expected_net = zinder_core::wire::encode_zinder_native_chain_name(self.network);
        match decode_live_mempool_state(row, expected_net, 0)?.require_snapshot(None) {
            Ok(()) => Ok(None),
            Err(PostgresStoreError::MempoolTipCertificationPending) => {
                let remaining_ms: i64 = row.get("tip_wait_remaining_ms");
                Ok(Some(
                    started_at + Duration::from_millis(remaining_ms.cast_unsigned()),
                ))
            }
            Err(err) => Err(err),
        }
    }

    async fn transaction_lookup_once(
        &self,
        txid: TransactionId,
    ) -> Result<PostgresMempoolTransactionLookup, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(self.network).to_owned();
        let txid_bytes = txid.as_bytes();
        let auth_key = self.cursor_auth_key;
        let store_generation = Arc::clone(&self.store_generation);

        self.pool
            .with_read_transaction("looking up postgres mempool transaction", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(
                        &txn,
                        &schema,
                        &expected_net,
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
                        PostgresMempoolTransactionLookup::Pending(Box::new(entry))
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
    pub async fn events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
    ) -> Result<Vec<MempoolEventEnvelope>, PostgresStoreError> {
        self.read_events_after(after_sequence, limit, None).await
    }

    /// Reads events only in the stream's opening canonical epoch.
    /// Returns [`PostgresStoreError::MempoolStreamEpochChanged`] if the tip moved.
    pub async fn stream_events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
        opening_epoch: ChainEpochId,
    ) -> Result<Vec<MempoolEventEnvelope>, PostgresStoreError> {
        self.read_events_after(after_sequence, limit, Some(opening_epoch))
            .await
    }

    async fn read_events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
        opening_epoch: Option<ChainEpochId>,
    ) -> Result<Vec<MempoolEventEnvelope>, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(self.network).to_owned();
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
                        &expected_net,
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
                        return Ok((txn, Vec::new()));
                    }
                    let start_i64 = u64_to_i64(start_seq, "mempool start sequence")?;
                    let sql = format!(
                        "SELECT event_sequence, envelope_bytes FROM {schema}.mempool_event \
                     WHERE event_sequence >= $1 ORDER BY event_sequence ASC LIMIT $2"
                    );
                    let rows = txn
                        .query_typed(&sql, &[(&start_i64, Type::INT8), (&limit_i64, Type::INT8)])
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql("querying mempool_event stream", &err)
                        })?;

                    let mut events = Vec::with_capacity(rows.len());
                    for row in rows {
                        let seq =
                            i64_to_u64(row.get(0), ArtifactFamily::MempoolEvent, "event_sequence")?;
                        let raw: &[u8] = row.get(1);
                        let env =
                            decode_mempool_event_envelope_for_sequence(seq, raw, network, auth_key)
                                .map_err(|err| {
                                    PostgresStoreError::corrupt(
                                        ArtifactFamily::MempoolEvent,
                                        err.to_string(),
                                    )
                                })?;
                        events.push(env);
                    }
                    Ok((txn, events))
                })
            })
            .await
    }

    /// Reads current live mempool heartbeat metadata if active, or `Ok(None)` when expired/absent.
    pub async fn live_heartbeat_age(&self) -> Result<Option<Duration>, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(self.network).to_owned();
        let auth_key = self.cursor_auth_key;
        let store_generation = Arc::clone(&self.store_generation);
        match self
            .pool
            .with_read_transaction("probing mempool heartbeat", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(
                        &txn,
                        &schema,
                        &expected_net,
                        (&auth_key, &store_generation),
                        None,
                    )
                    .await?;
                    Ok((txn, Duration::from_millis(state.age_ms)))
                })
            })
            .await
        {
            Ok(age) => Ok(Some(age)),
            Err(PostgresStoreError::MempoolUnavailable) => Ok(None),
            Err(err) => Err(err),
        }
    }
}

#[derive(Debug, Default)]
struct TipCertificationWait {
    observation: Mutex<Option<TipCertificationObservation>>,
}

#[derive(Clone, Copy, Debug)]
struct TipCertificationObservation {
    next_poll: Instant,
    pending_until: Option<Instant>,
}

impl TipCertificationWait {
    async fn observe<Probe>(
        &self,
        probe: &(impl Fn() -> Probe + Sync),
    ) -> Result<TipCertificationObservation, PostgresStoreError>
    where
        Probe: Future<Output = Result<Option<Instant>, PostgresStoreError>> + Send,
    {
        // Hold the lock only through a status read. The elected caller can be
        // cancelled, and other waiters can then take over without a background task.
        let mut cached = self.observation.lock().await;
        if let Some(observation) = *cached
            && observation.next_poll > Instant::now()
        {
            return Ok(observation);
        }

        let pending_until = probe().await?;
        let observation = TipCertificationObservation {
            next_poll: Instant::now() + MEMPOOL_TIP_TRANSITION_POLL_INTERVAL,
            pending_until,
        };
        *cached = Some(observation);
        drop(cached);
        Ok(observation)
    }

    async fn read<T, Probe, Read>(
        &self,
        probe: impl Fn() -> Probe + Send + Sync,
        read: impl Fn() -> Read + Send,
    ) -> Result<T, PostgresStoreError>
    where
        Probe: Future<Output = Result<Option<Instant>, PostgresStoreError>> + Send,
        Read: Future<Output = Result<T, PostgresStoreError>> + Send,
    {
        let mut observation = self.observe(&probe).await?;
        let mut wait_deadline = None;
        loop {
            if observation.pending_until.is_none() {
                // SQL still verifies store identity and certification at the payload read.
                let outcome = match wait_deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, read())
                        .await
                        .unwrap_or(Err(PostgresStoreError::MempoolTipCertificationPending)),
                    None => read().await,
                };
                match outcome {
                    Err(PostgresStoreError::MempoolTipCertificationPending) => {}
                    outcome => return outcome,
                }
            }

            let now = Instant::now();
            let deadline = *wait_deadline.get_or_insert(now + MEMPOOL_TIP_TRANSITION_READ_WAIT);
            let deadline = observation.pending_until.unwrap_or(deadline).min(deadline);
            if now >= deadline {
                return Err(PostgresStoreError::MempoolTipCertificationPending);
            }
            observation = tokio::time::timeout_at(deadline, async {
                tokio::time::sleep_until(observation.next_poll).await;
                self.observe(&probe).await
            })
            .await
            .map_err(|_| PostgresStoreError::MempoolTipCertificationPending)??;
        }
    }
}

struct LiveMempoolState {
    visible_epoch_id: ChainEpochId,
    snapshot_epoch: u64,
    certified: bool,
    tip_reverted: bool,
    latest_sequence: u64,
    oldest_retained_sequence: u64,
    age_ms: u64,
}

impl LiveMempoolState {
    const fn generation(&self) -> (u64, u64) {
        (self.snapshot_epoch, self.latest_sequence)
    }

    fn require_snapshot(&self, continuation: Option<(u64, u64)>) -> Result<(), PostgresStoreError> {
        if let Some((snapshot_epoch, as_of_sequence)) = continuation
            && (!self.certified
                || snapshot_epoch != self.snapshot_epoch
                || as_of_sequence > self.latest_sequence)
        {
            return Err(PostgresStoreError::SnapshotCursorExpired);
        }
        if self.certified {
            Ok(())
        } else if self.tip_reverted {
            Err(PostgresStoreError::MempoolUnavailable)
        } else {
            Err(PostgresStoreError::MempoolTipCertificationPending)
        }
    }
}

async fn read_live_mempool_state(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    expected_net: &str,
    (auth_key, store_generation): (&[u8; 32], &str),
    opening_epoch: Option<ChainEpochId>,
) -> Result<LiveMempoolState, PostgresStoreError> {
    let sql = live_mempool_state_sql(schema, 1);
    let Some(row) = txn
        .query_typed_opt(
            &sql,
            &[
                (&auth_key.as_slice(), Type::BYTEA),
                (&store_generation, Type::TEXT),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading mempool_writer_state", &err))?
    else {
        return Err(PostgresStoreError::MempoolUnavailable);
    };
    verify_stream_epoch(&row, 0, opening_epoch)?;
    decode_live_mempool_state(&row, expected_net, 0)
}

fn live_mempool_state_sql(schema: &str, key_param: usize) -> String {
    let generation = store_generation_sql(schema);
    let generation_param = key_param + 1;
    let wait_ms = MEMPOOL_TIP_TRANSITION_READ_WAIT.as_millis();
    format!(
        "SELECT m.latest_sequence, m.oldest_retained_sequence, m.network, \
                (m.heartbeat_expires_at > clock_timestamp()) AS alive, \
                GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - m.updated_at)) * 1000.0)::FLOAT8, \
                s.visible_epoch_id, m.snapshot_epoch, \
                COALESCE(m.certified_tip_height = s.visible_tip_height \
                    AND m.certified_tip_hash = s.visible_tip_hash, FALSE) AS certified, \
                CASE WHEN (m.certified_tip_height, m.certified_tip_hash) \
                               IS DISTINCT FROM (s.visible_tip_height, s.visible_tip_hash) \
                     THEN EXISTS (SELECT 1 FROM {schema}.chain_event chain \
                                  WHERE chain.event_sequence = s.visible_event_sequence \
                                    AND chain.event_kind = {EVENT_KIND_REVERTED}) \
                     ELSE FALSE END AS tip_reverted, \
                LEAST({wait_ms}, GREATEST(0, s.epoch_created_at_ms \
                    - EXTRACT(EPOCH FROM clock_timestamp()) * 1000 + {wait_ms}))::INT8 AS tip_wait_remaining_ms \
         FROM {schema}.store_metadata s \
         LEFT JOIN {schema}.mempool_writer_state m ON m.id = 1 \
         WHERE s.id = 1 AND s.ready \
           AND s.cursor_auth_key = ${key_param} AND {generation} = ${generation_param}"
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

fn decode_live_mempool_state(
    row: &tokio_postgres::Row,
    expected_net: &str,
    offset: usize,
) -> Result<LiveMempoolState, PostgresStoreError> {
    let stored_net: &str = row
        .get::<_, Option<&str>>(offset + 2)
        .ok_or(PostgresStoreError::MempoolUnavailable)?;
    if stored_net != expected_net {
        return Err(PostgresStoreError::admission(format!(
            "mempool_writer_state network '{stored_net}' != expected '{expected_net}'"
        )));
    }
    let alive: bool = row.get(offset + 3);
    if !alive {
        return Err(PostgresStoreError::MempoolUnavailable);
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
    let age_f64: f64 = row.get(offset + 4);
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "GREATEST(0.0, ...) ensures non-negative age milliseconds bounded in u64"
    )]
    let age_ms = age_f64.round() as u64;
    let epoch_raw = i64_to_u64(
        row.get(offset + 5),
        ArtifactFamily::BlockHeader,
        "visible_epoch_id",
    )?;
    Ok(LiveMempoolState {
        visible_epoch_id: ChainEpochId::new(epoch_raw),
        snapshot_epoch: i64_to_u64(
            row.get(offset + 6),
            ArtifactFamily::MempoolEvent,
            "snapshot_epoch",
        )?,
        certified: row.get(offset + 7),
        tip_reverted: row.get(offset + 8),
        latest_sequence,
        oldest_retained_sequence,
        age_ms,
    })
}

fn collect_bounded_mempool_rows(
    rows: &[tokio_postgres::Row],
    max_entries: usize,
    byte_cap: usize,
) -> Result<(Vec<MempoolEntry>, Option<TransactionId>), PostgresStoreError> {
    let mut entries = Vec::with_capacity(rows.len().min(max_entries));
    let mut used_bytes = 0_usize;
    let mut last_included_txid: Option<TransactionId> = None;

    for (idx, row) in rows.iter().enumerate() {
        let txid_raw: &[u8] = row.get(0);
        let entry_raw: &[u8] = row.get(1);
        let txid = TransactionId::from_bytes(slice_to_array32(
            txid_raw,
            ArtifactFamily::MempoolEvent,
            "mempool_tx.transaction_id",
        )?);
        let entry = decode_mempool_entry(entry_raw).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
        })?;
        let approx_bytes = encode_mempool_entry(&entry).len().saturating_add(48);
        if idx >= max_entries
            || (!entries.is_empty() && used_bytes.saturating_add(approx_bytes) > byte_cap)
        {
            return Ok((entries, last_included_txid));
        }
        used_bytes = used_bytes.saturating_add(approx_bytes);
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
            let deadline = start + MEMPOOL_TIP_TRANSITION_READ_WAIT;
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
                            let still_pending =
                                start.elapsed() < MEMPOOL_TIP_TRANSITION_POLL_INTERVAL * 3;
                            Ok(still_pending.then_some(deadline))
                        },
                        || {
                            reads.fetch_add(1, Ordering::Relaxed);
                            ready(Ok(()))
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
    async fn tip_wait_ends_at_the_visible_epoch_deadline() {
        let start = Instant::now();
        let remaining = Duration::from_millis(100);
        let wait = TipCertificationWait::default();
        for _ in 0..2 {
            let outcome = wait
                .read(
                    || ready(Ok(Some(start + remaining))),
                    pending::<Result<(), PostgresStoreError>>,
                )
                .await;
            assert!(matches!(
                outcome,
                Err(PostgresStoreError::MempoolTipCertificationPending)
            ));
            assert_eq!(start.elapsed(), remaining);
        }
    }
}
