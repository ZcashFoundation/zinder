//! The canonical writer's freshness attestation in `writer_freshness`.
//!
//! The writer records each observation with a time on the database clock,
//! and readers measure its age with the same clock in the query that reads
//! it, so writer and reader clocks never meet.

use std::time::{Duration, Instant, UNIX_EPOCH};

use tokio_postgres::types::Type;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainFreshness, Network,
    NetworkUpgradeActivationsFingerprintVersion, UpstreamHeights,
};
use zinder_proto::wire::{decode_chain_freshness_state, encode_chain_freshness_state};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::{PersistedActivationJournal, i64_to_u32, slice_to_array32, u64_to_i64};
use zinder_store::ArtifactFamily;

/// Publishes the canonical writer's freshness attestation under its lease.
#[derive(Clone, Debug)]
pub struct PostgresWriterFreshnessPublisher {
    pub(crate) pool: PostgresClientPool,
    pub(crate) owner_id: String,
    pub(crate) lease_term: u64,
}

impl PostgresWriterFreshnessPublisher {
    /// Records `freshness`, observed `age` before this call by the writer's
    /// monotonic clock, while this writer holds a live lease. Returns whether
    /// the row was written.
    ///
    /// The row stores the observation time as the database's statement time
    /// minus both `age` and the time this call waited before sending the
    /// statement, such as for a pool connection. A publication from an older
    /// lease term never replaces one from a newer term.
    pub async fn publish(
        &self,
        freshness: &ChainFreshness,
        age: Duration,
    ) -> Result<bool, PostgresStoreError> {
        const OPERATION: &str = "publishing postgres writer freshness";
        let schema = self.pool.schema_name();
        let sql = format!(
            "INSERT INTO {schema}.writer_freshness AS previous
                 (id, state, confirmed_height, confirmed_hash, upstream_committed_height,
                  upstream_estimated_height, lease_term, observed_at)
             SELECT 1, $1, $2, $3, $4, $5, f.lease_term,
                    statement_timestamp() - make_interval(secs => $8)
               FROM {schema}.canonical_writer_fence f
              WHERE f.id = 1 AND f.owner_id = $6 AND f.lease_term = $7
                AND f.lease_expires_at > statement_timestamp()
             ON CONFLICT (id) DO UPDATE SET
                state = EXCLUDED.state, confirmed_height = EXCLUDED.confirmed_height,
                confirmed_hash = EXCLUDED.confirmed_hash,
                upstream_committed_height = EXCLUDED.upstream_committed_height,
                upstream_estimated_height = EXCLUDED.upstream_estimated_height,
                lease_term = EXCLUDED.lease_term, observed_at = EXCLUDED.observed_at
             WHERE previous.lease_term <= EXCLUDED.lease_term"
        );
        let state =
            i16::try_from(encode_chain_freshness_state(freshness.state) as i32).map_err(|_| {
                PostgresStoreError::Config {
                    reason: "chain freshness state does not fit INT2".to_owned(),
                }
            })?;
        let confirmed_height = freshness
            .confirmed_block
            .map(|block| i64::from(block.height.value()));
        let confirmed_hash = freshness
            .confirmed_block
            .map(|block| block.hash.as_bytes().to_vec());
        let committed = freshness
            .upstream
            .committed_height
            .map(|height| i64::from(height.value()));
        let estimated = freshness
            .upstream
            .estimated_height
            .map(|height| i64::from(height.value()));
        let owner_id = self.owner_id.clone();
        let lease_term = u64_to_i64(self.lease_term, "lease_term")?;
        let called_at = Instant::now();
        self.pool
            .with_write_transaction(OPERATION, move |txn| {
                Box::pin(async move {
                    // Age the observation through every wait before the
                    // statement, so readers never see it younger than it is.
                    let age_secs = age.saturating_add(called_at.elapsed()).as_secs_f64();
                    let rows = txn
                        .execute_typed(
                            &sql,
                            &[
                                (&state, Type::INT2),
                                (&confirmed_height, Type::INT8),
                                (&confirmed_hash, Type::BYTEA),
                                (&committed, Type::INT8),
                                (&estimated, Type::INT8),
                                (&owner_id, Type::TEXT),
                                (&lease_term, Type::INT8),
                                (&age_secs, Type::FLOAT8),
                            ],
                        )
                        .await
                        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
                    Ok((txn, rows == 1))
                })
            })
            .await
    }
}

/// The canonical writer's freshness attestation, with the network-upgrade
/// schedule the store held when it was read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresWriterAttestation {
    /// The writer's attestation, aged by the database clock.
    pub freshness: ChainFreshness,
    /// Revision of the schedule the writer had admitted, read in the same
    /// statement. Admission only advances it, so it is the revision the
    /// attestation was made with or a later one.
    pub network_upgrade_schedule_revision: u64,
    /// Current-version fingerprint of that schedule's activation table.
    pub network_upgrade_schedule_fingerprint: [u8; 32],
}

/// Reads the attestation of the current lease term's writer, with the
/// store's admitted schedule revision and table fingerprint.
///
/// The store is the ready one whose generation is `store_generation`, and
/// the age is measured on the database clock.
///
/// Returns `None` when the current term has published none. A writer that
/// takes the lease advances the term, so an attestation from an earlier
/// term never speaks for it, including for a release that predates the
/// table and publishes nothing.
pub(crate) async fn read_writer_attestation(
    pool: &PostgresClientPool,
    store_generation: &str,
    network: Network,
) -> Result<Option<PostgresWriterAttestation>, PostgresStoreError> {
    let schema = pool.schema_name();
    let sql = format!(
        "SELECT w.state, w.confirmed_height, w.confirmed_hash, w.upstream_committed_height,
                w.upstream_estimated_height,
                (EXTRACT(EPOCH FROM w.observed_at) * 1000)::INT8,
                GREATEST((EXTRACT(EPOCH FROM now() - w.observed_at) * 1000)::INT8, 0),
                s.activation_schedule_json
           FROM {schema}.writer_freshness w
           JOIN {schema}.store_metadata s ON s.id = 1
           JOIN {schema}.canonical_writer_fence f ON f.id = 1
          WHERE w.id = 1 AND s.ready AND s.canonical_identity = $1
            AND w.lease_term = f.lease_term"
    );
    let rows = pool
        .read_typed(
            "reading postgres writer freshness",
            &sql,
            &[(&store_generation, Type::TEXT)],
        )
        .await?;
    rows.first()
        .map(|row| {
            let (network_upgrade_schedule_revision, network_upgrade_schedule_fingerprint) =
                admitted_schedule(row, network)?;
            Ok(PostgresWriterAttestation {
                freshness: decode_writer_freshness_row(row)?,
                network_upgrade_schedule_revision,
                network_upgrade_schedule_fingerprint,
            })
        })
        .transpose()
}

/// The admitted schedule's revision and current-version table fingerprint.
fn admitted_schedule(
    row: &tokio_postgres::Row,
    network: Network,
) -> Result<(u64, [u8; 32]), PostgresStoreError> {
    let journal: PersistedActivationJournal = serde_json::from_str(
        row.get::<_, Option<&str>>(7)
            .ok_or_else(|| PostgresStoreError::admission("missing activation_schedule_json"))?,
    )
    .map_err(|error| PostgresStoreError::admission(error.to_string()))?;
    journal
        .to_schedule(network)?
        .map(|schedule| {
            (
                schedule.revision(),
                schedule
                    .activations()
                    .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                    .as_bytes(),
            )
        })
        .ok_or_else(|| PostgresStoreError::admission("empty schedule journal"))
}

fn decode_writer_freshness_row(
    row: &tokio_postgres::Row,
) -> Result<ChainFreshness, PostgresStoreError> {
    let state = decode_chain_freshness_state(i32::from(row.get::<_, i16>(0)));
    let confirmed_height: Option<i64> = row.get(1);
    let confirmed_hash: Option<&[u8]> = row.get(2);
    let confirmed_block = confirmed_height
        .zip(confirmed_hash)
        .map(|(height, hash)| {
            Ok::<_, PostgresStoreError>(BlockId::new(
                BlockHeight::new(i64_to_u32(
                    height,
                    ArtifactFamily::BlockHeader,
                    "writer_freshness.confirmed_height",
                )?),
                BlockHash::from_bytes(slice_to_array32(
                    hash,
                    ArtifactFamily::BlockHeader,
                    "writer_freshness.confirmed_hash",
                )?),
            ))
        })
        .transpose()?;
    let height = |index: usize, field: &'static str| {
        row.get::<_, Option<i64>>(index)
            .map(|height| {
                i64_to_u32(height, ArtifactFamily::BlockHeader, field).map(BlockHeight::new)
            })
            .transpose()
    };
    let upstream = UpstreamHeights {
        committed_height: height(3, "writer_freshness.upstream_committed_height")?,
        estimated_height: height(4, "writer_freshness.upstream_estimated_height")?,
    };
    let millis = |index: usize| u64::try_from(row.get::<_, i64>(index)).unwrap_or(0);
    Ok(ChainFreshness::observed(
        state,
        UNIX_EPOCH + Duration::from_millis(millis(5)),
        Duration::from_millis(millis(6)),
        confirmed_block,
        upstream,
    ))
}
