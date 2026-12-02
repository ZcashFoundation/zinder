//! PostgreSQL live mempool reader (`mempool_writer_state`, `mempool_tx`, `mempool_event`).

use std::num::NonZeroU32;
use std::time::Duration;

use tokio_postgres::types::Type;
use zinder_core::{ChainEpochId, MempoolEntry, Network, TransactionId};
use zinder_store::{
    ArtifactFamily, MempoolEventEnvelope, MempoolEventPosition, SnapshotPageCursorAnchor,
    StreamCursorError, StreamCursorTokenV1, decode_mempool_entry,
    decode_mempool_event_envelope_for_sequence, encode_mempool_entry,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::{i64_to_u64, slice_to_array32, u64_to_i64};
use crate::schema::validate_schema_name;

/// Default bounded snapshot page byte cap (`3.5 MiB`), matching the gRPC mempool wire budget.
pub const DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES: usize = 3_670_016;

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
}

impl PostgresMempoolReader {
    /// Connects to PostgreSQL and admits store metadata / `cursor_auth_key` for mempool cursors.
    pub async fn open(config: PostgresMempoolReaderConfig) -> Result<Self, PostgresStoreError> {
        let pool = PostgresClientPool::new_async(config.pool).await?;
        let _ = validate_schema_name(pool.schema_name())?;
        let schema = pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(config.expected_network);

        let key = pool
            .with_read_transaction("admitting postgres mempool reader metadata", move |txn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT network, cursor_auth_key, schema_version FROM {schema}.store_metadata WHERE id = 1"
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
                    Ok((txn, key))
                })
            })
            .await?;

        Ok(Self {
            pool,
            network: config.expected_network,
            cursor_auth_key: key,
        })
    }

    /// Wraps an already-admitted [`PostgresClientPool`] and `cursor_auth_key`.
    #[must_use]
    pub(crate) fn from_admitted(
        pool: PostgresClientPool,
        network: Network,
        cursor_auth_key: [u8; 32],
    ) -> Self {
        Self {
            pool,
            network,
            cursor_auth_key,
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
    /// is missing or its `heartbeat_expires_at` has elapsed (`<= clock_timestamp()`).
    pub async fn snapshot_page(
        &self,
        from_cursor: Option<&StreamCursorTokenV1>,
        max_entries: NonZeroU32,
        max_encoded_bytes: usize,
    ) -> Result<PostgresMempoolSnapshotPage, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(self.network).to_owned();
        let continuation = from_cursor
            .map(|cursor| {
                cursor.decode_snapshot_page_with_generation(self.network, self.cursor_auth_key)
            })
            .transpose()
            .map_err(snapshot_cursor_error)?;
        let after_bytes = continuation.map(|(cursor, _)| cursor.after_transaction_id.as_bytes());
        let limit_i64 = i64::from(max_entries.get().saturating_add(1));
        let byte_cap = max_encoded_bytes.max(1);
        let (network, auth_key) = (self.network, self.cursor_auth_key);

        self.pool
            .with_read_transaction("reading postgres mempool snapshot page", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(&txn, &schema, &expected_net).await?;
                    let continuation_generation = continuation.map(|(_, generation)| generation);
                    state.require_snapshot(continuation_generation)?;
                    let generation = continuation_generation.unwrap_or_else(|| state.generation());
                    let rows = if let Some(after) = after_bytes {
                        let as_of_sequence = u64_to_i64(generation.1, "snapshot event sequence")?;
                        let sql = format!(
                            "SELECT transaction_id, entry_bytes FROM {schema}.mempool_tx \
                         WHERE transaction_id > $1 AND added_sequence <= $3 \
                         ORDER BY transaction_id ASC LIMIT $2"
                        );
                        txn.query_typed(
                            &sql,
                            &[
                                (&after.as_slice(), Type::BYTEA),
                                (&limit_i64, Type::INT8),
                                (&as_of_sequence, Type::INT8),
                            ],
                        )
                        .await
                        .map_err(|err| PostgresStoreError::sql("querying paged mempool_tx", &err))?
                    } else {
                        let sql = format!(
                            "SELECT transaction_id, entry_bytes FROM {schema}.mempool_tx \
                         ORDER BY transaction_id ASC LIMIT $1"
                        );
                        txn.query_typed(&sql, &[(&limit_i64, Type::INT8)])
                            .await
                            .map_err(|err| {
                                PostgresStoreError::sql("querying initial mempool_tx", &err)
                            })?
                    };

                    let (entries, next_after_txid) =
                        collect_bounded_mempool_rows(&rows, max_entries.get() as usize, byte_cap)?;
                    let anchor = if let Some((cursor, _)) = continuation {
                        cursor.events_resume_anchor
                    } else {
                        read_mempool_resume_anchor(
                            &txn,
                            &schema,
                            network,
                            auth_key,
                            state.latest_sequence,
                        )
                        .await?
                    };
                    let (events_resume_cursor, next_cursor) =
                        snapshot_cursors(network, auth_key, anchor, next_after_txid, generation)?;

                    Ok((
                        txn,
                        PostgresMempoolSnapshotPage {
                            chain_epoch_id: state.visible_epoch_id,
                            events_resume_cursor,
                            entries,
                            next_cursor,
                            snapshot_age_millis: state.age_ms,
                            latest_sequence: state.latest_sequence,
                        },
                    ))
                })
            })
            .await
    }

    /// Looks up a transaction under a live lease. A miss requires a complete snapshot at the visible tip.
    pub async fn transaction_lookup(
        &self,
        txid: TransactionId,
    ) -> Result<PostgresMempoolTransactionLookup, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(self.network).to_owned();
        let txid_bytes = txid.as_bytes();

        self.pool
            .with_read_transaction("looking up postgres mempool transaction", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(&txn, &schema, &expected_net).await?;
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
                        state.require_snapshot(None)?;
                        PostgresMempoolTransactionLookup::Absent {
                            chain_epoch_id: state.visible_epoch_id,
                        }
                    };
                    Ok((txn, outcome))
                })
            })
            .await
    }

    /// Reads ordered durable `MempoolEventEnvelope` items strictly after `after_sequence` (or from oldest).
    pub async fn events_after(
        &self,
        after_sequence: Option<u64>,
        limit: NonZeroU32,
    ) -> Result<Vec<MempoolEventEnvelope>, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(self.network).to_owned();
        let limit_i64 = i64::from(limit.get());
        let network = self.network;
        let auth_key = self.cursor_auth_key;

        self.pool
            .with_read_transaction("reading postgres mempool events", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(&txn, &schema, &expected_net).await?;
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
        match self
            .pool
            .with_read_transaction("probing mempool heartbeat", move |txn| {
                Box::pin(async move {
                    let state = read_live_mempool_state(&txn, &schema, &expected_net).await?;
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

struct LiveMempoolState {
    visible_epoch_id: ChainEpochId,
    snapshot_epoch: u64,
    certified: bool,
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
        if !self.certified {
            return Err(PostgresStoreError::MempoolUnavailable);
        }
        Ok(())
    }
}

async fn read_live_mempool_state(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    expected_net: &str,
) -> Result<LiveMempoolState, PostgresStoreError> {
    let sql = format!(
        "SELECT m.latest_sequence, m.oldest_retained_sequence, m.network, \
                (m.heartbeat_expires_at > clock_timestamp()), \
                GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - m.updated_at)) * 1000.0)::FLOAT8, \
                s.visible_epoch_id, m.snapshot_epoch, \
                COALESCE(m.certified_tip_height = s.visible_tip_height \
                    AND m.certified_tip_hash = s.visible_tip_hash, FALSE) \
         FROM {schema}.mempool_writer_state m \
         JOIN {schema}.store_metadata s ON s.id = 1 \
         WHERE m.id = 1"
    );
    let Some(row) = txn
        .query_typed_opt(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading mempool_writer_state", &err))?
    else {
        return Err(PostgresStoreError::MempoolUnavailable);
    };
    let stored_net: String = row.get(2);
    if stored_net != expected_net {
        return Err(PostgresStoreError::admission(format!(
            "mempool_writer_state network '{stored_net}' != expected '{expected_net}'"
        )));
    }
    let alive: bool = row.get(3);
    if !alive {
        return Err(PostgresStoreError::MempoolUnavailable);
    }
    let latest_sequence = i64_to_u64(row.get(0), ArtifactFamily::MempoolEvent, "latest_sequence")?;
    let oldest_retained_sequence = i64_to_u64(
        row.get(1),
        ArtifactFamily::MempoolEvent,
        "oldest_retained_sequence",
    )?;
    let age_f64: f64 = row.get(4);
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "GREATEST(0.0, ...) ensures non-negative age milliseconds bounded in u64"
    )]
    let age_ms = age_f64.round() as u64;
    let epoch_raw = i64_to_u64(row.get(5), ArtifactFamily::BlockHeader, "visible_epoch_id")?;
    Ok(LiveMempoolState {
        visible_epoch_id: ChainEpochId::new(epoch_raw),
        snapshot_epoch: i64_to_u64(row.get(6), ArtifactFamily::MempoolEvent, "snapshot_epoch")?,
        certified: row.get(7),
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

async fn read_mempool_resume_anchor(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    network: Network,
    auth_key: [u8; 32],
    latest_sequence: u64,
) -> Result<Option<MempoolEventPosition>, PostgresStoreError> {
    if latest_sequence == 0 {
        return Ok(None);
    }
    let seq_i64 = u64_to_i64(latest_sequence, "latest_sequence")?;
    let sql =
        format!("SELECT envelope_bytes FROM {schema}.mempool_event WHERE event_sequence = $1");
    let Some(row) = txn
        .query_typed_opt(&sql, &[(&seq_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("reading latest mempool_event for cursor", &err))?
    else {
        return Ok(None);
    };
    let raw: &[u8] = row.get(0);
    let env = decode_mempool_event_envelope_for_sequence(latest_sequence, raw, network, auth_key)
        .map_err(|err| {
        PostgresStoreError::corrupt(ArtifactFamily::MempoolEvent, err.to_string())
    })?;
    Ok(Some(env.position()))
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
