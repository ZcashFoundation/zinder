//! The canonical writer's freshness attestation in `writer_freshness`.
//!
//! The writer records each observation with a time on the database clock,
//! and readers measure its age with the same clock in the query that reads
//! it, so writer and reader clocks never meet.

use std::{
    sync::Arc,
    time::{Duration, Instant, UNIX_EPOCH},
};

use parking_lot::Mutex;

use tokio_postgres::{Transaction, types::Type};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainFreshness, ChainFreshnessState, Network,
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
                lease_term = EXCLUDED.lease_term,
                observed_at = CASE
                    WHEN previous.state IS DISTINCT FROM EXCLUDED.state
                      OR previous.upstream_committed_height IS DISTINCT FROM EXCLUDED.upstream_committed_height
                    THEN GREATEST(EXCLUDED.observed_at, previous.observed_at + interval '1 microsecond')
                    ELSE EXCLUDED.observed_at
                END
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

/// A PostgreSQL canonical writer's observation that the upstream node tip
/// regressed below the store's visible tip without a replacement branch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresWriterTipRegression {
    /// Stored visible tip height that the node no longer serves.
    pub local_tip_height: BlockHeight,
    /// Lower tip height most recently reported by the node.
    pub observed_tip_height: BlockHeight,
}

impl PostgresWriterTipRegression {
    /// Returns the readiness detail a reader publishes for this regression.
    #[must_use]
    pub const fn readiness_detail(self) -> zinder_proto::v1::ops::UpstreamTipRegressedDetail {
        zinder_proto::v1::ops::UpstreamTipRegressedDetail {
            local_tip_height: self.local_tip_height.value(),
            observed_tip_height: self.observed_tip_height.value(),
        }
    }
}

/// Raw `writer_freshness` fields needed to detect tip regressions across lease terms.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RawWriterFreshness {
    pub(crate) state: Option<i16>,
    pub(crate) upstream_committed_height: Option<i64>,
    pub(crate) lease_term: i64,
    pub(crate) observed_at_us: i64,
}

/// The tip regression state as a reader observed it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ObservedTipRegression {
    pub(crate) epoch_id: u64,
    pub(crate) lease_term: i64,
    pub(crate) observed_at_us: i64,
    pub(crate) regression: Option<PostgresWriterTipRegression>,
}

impl ObservedTipRegression {
    /// Keeps the later of two observations of one store so a lagging standby
    /// cannot clear a regression recorded at a higher epoch, lease term, or timestamp.
    #[must_use]
    pub(crate) fn newer(self, observed: Self) -> Self {
        let current_key = (self.epoch_id, self.lease_term, self.observed_at_us);
        let observed_key = (
            observed.epoch_id,
            observed.lease_term,
            observed.observed_at_us,
        );
        match observed_key.cmp(&current_key) {
            std::cmp::Ordering::Greater => observed,
            std::cmp::Ordering::Equal => Self {
                regression: self.regression.or(observed.regression),
                ..self
            },
            std::cmp::Ordering::Less => self,
        }
    }

    /// Returns the regression a reader reports after observing `current`, with
    /// `self` the newest record it has seen, `current` included.
    #[must_use]
    pub(crate) fn reported_with(self, current: Self) -> Option<PostgresWriterTipRegression> {
        self.regression.or(current.regression)
    }
}

pub(crate) fn decode_tip_regression(
    state: Option<i16>,
    upstream_committed_height: Option<i64>,
    visible_tip_height: BlockHeight,
) -> Result<Option<PostgresWriterTipRegression>, PostgresStoreError> {
    let Some(state) = state else {
        return Ok(None);
    };
    if decode_chain_freshness_state(i32::from(state)) != ChainFreshnessState::AwaitingReplacement {
        return Ok(None);
    }
    let Some(observed_raw) = upstream_committed_height else {
        return Ok(None);
    };
    let observed_tip_height = BlockHeight::new(i64_to_u32(
        observed_raw,
        ArtifactFamily::BlockHeader,
        "writer_freshness.upstream_committed_height",
    )?);
    if observed_tip_height < visible_tip_height {
        Ok(Some(PostgresWriterTipRegression {
            local_tip_height: visible_tip_height,
            observed_tip_height,
        }))
    } else {
        Ok(None)
    }
}

pub(crate) fn decode_observed_tip_regression(
    raw: RawWriterFreshness,
    epoch_id: u64,
    visible_tip_height: BlockHeight,
) -> Result<ObservedTipRegression, PostgresStoreError> {
    let regression =
        decode_tip_regression(raw.state, raw.upstream_committed_height, visible_tip_height)?;
    Ok(ObservedTipRegression {
        epoch_id,
        lease_term: raw.lease_term,
        observed_at_us: raw.observed_at_us,
        regression,
    })
}

/// Reads raw `writer_freshness` without filtering by lease term so a
/// restarted writer or reader still observes a regression from an earlier term.
pub(crate) async fn read_raw_writer_freshness(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<RawWriterFreshness, PostgresStoreError> {
    let sql = format!(
        "SELECT state, upstream_committed_height, lease_term,
                ROUND(EXTRACT(EPOCH FROM observed_at) * 1000000)::INT8
           FROM {schema}.writer_freshness WHERE id = 1"
    );
    let Some(row) = txn.query_typed_opt(&sql, &[]).await.map_err(|err| {
        PostgresStoreError::sql("reading writer_freshness regression state", &err)
    })?
    else {
        return Ok(RawWriterFreshness::default());
    };
    Ok(RawWriterFreshness {
        state: Some(row.get(0)),
        upstream_committed_height: row.get(1),
        lease_term: row.get(2),
        observed_at_us: row.get(3),
    })
}

/// Clears a stored tip regression inside a committing append or replacement
/// transaction using `UPDATE` so writers without `DELETE` privilege succeed.
pub(crate) async fn clear_tip_regression_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let unknown = i16::try_from(encode_chain_freshness_state(ChainFreshnessState::Unknown) as i32)
        .map_err(|_| PostgresStoreError::Config {
            reason: "chain freshness state does not fit INT2".to_owned(),
        })?;
    let awaiting = i16::try_from(encode_chain_freshness_state(
        ChainFreshnessState::AwaitingReplacement,
    ) as i32)
    .map_err(|_| PostgresStoreError::Config {
        reason: "chain freshness state does not fit INT2".to_owned(),
    })?;
    let sql =
        format!("UPDATE {schema}.writer_freshness SET state = $1 WHERE id = 1 AND state = $2");
    txn.execute_typed(&sql, &[(&unknown, Type::INT2), (&awaiting, Type::INT2)])
        .await
        .map_err(|err| PostgresStoreError::sql("clearing writer_freshness tip regression", &err))?;
    Ok(())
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
    admitted_schedules: &AdmittedScheduleCache,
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
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let freshness = decode_writer_freshness_row(row)?;
    let journal_json = row
        .get::<_, Option<String>>(7)
        .ok_or_else(|| PostgresStoreError::admission("missing activation_schedule_json"))?;
    let schedule = admitted_schedules.identify(journal_json, network).await?;
    Ok(Some(PostgresWriterAttestation {
        freshness,
        network_upgrade_schedule_revision: schedule.revision,
        network_upgrade_schedule_fingerprint: schedule.fingerprint,
    }))
}

/// The revision and current-version table fingerprint of an admitted
/// schedule journal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AdmittedScheduleIdentity {
    revision: u64,
    fingerprint: [u8; 32],
}

/// A persisted schedule journal and the identity it resolved to.
type ResolvedJournal = (Arc<str>, AdmittedScheduleIdentity);

/// The identity of the last admitted schedule journal a reader resolved,
/// keyed by the journal exactly as the store persisted it.
///
/// Resolving a journal replays and validates every revision and hashes the
/// whole table, so freshness reads resolve it again only when the persisted
/// journal changed, and then off the async workers.
#[derive(Clone, Debug, Default)]
pub(crate) struct AdmittedScheduleCache {
    last: Arc<Mutex<Option<ResolvedJournal>>>,
    #[cfg(test)]
    resolutions: Arc<std::sync::atomic::AtomicUsize>,
}

impl AdmittedScheduleCache {
    /// Returns the identity of the schedule `journal_json` persists.
    async fn identify(
        &self,
        journal_json: String,
        network: Network,
    ) -> Result<AdmittedScheduleIdentity, PostgresStoreError> {
        self.identify_with(journal_json, move |journal| {
            resolve_admitted_schedule(journal, network)
        })
        .await
    }

    /// Returns the cached identity of `journal_json`, or resolves it with
    /// `resolve` on the blocking pool.
    ///
    /// The blocking job stores a successful resolution itself, so a caller
    /// cancelled while it runs, such as by a bounded freshness read, does
    /// not discard it: the next read finds it cached.
    async fn identify_with(
        &self,
        journal_json: String,
        resolve: impl FnOnce(&str) -> Result<AdmittedScheduleIdentity, PostgresStoreError>
        + Send
        + 'static,
    ) -> Result<AdmittedScheduleIdentity, PostgresStoreError> {
        if let Some((cached_json, identity)) = &*self.last.lock()
            && **cached_json == *journal_json
        {
            return Ok(*identity);
        }
        #[cfg(test)]
        self.resolutions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let last = Arc::clone(&self.last);
        tokio::task::spawn_blocking(move || {
            let identity = resolve(&journal_json)?;
            *last.lock() = Some((Arc::from(journal_json), identity));
            Ok(identity)
        })
        .await
        .map_err(|error| {
            PostgresStoreError::admission(format!(
                "resolving the admitted schedule failed: {error}"
            ))
        })?
    }
}

/// Replays and validates the persisted schedule journal and returns its
/// admitted revision and current-version table fingerprint.
fn resolve_admitted_schedule(
    journal_json: &str,
    network: Network,
) -> Result<AdmittedScheduleIdentity, PostgresStoreError> {
    let journal: PersistedActivationJournal = serde_json::from_str(journal_json)
        .map_err(|error| PostgresStoreError::admission(error.to_string()))?;
    journal
        .to_schedule(network)?
        .map(|schedule| AdmittedScheduleIdentity {
            revision: schedule.revision(),
            fingerprint: schedule
                .activations()
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes(),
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use zinder_core::{BlockHash, BlockHeight, BlockId, NetworkUpgradeActivations};
    use zinder_testkit::sample_regtest_upgrade_activations;

    use super::*;

    /// The journal a store built with `activations` persists.
    fn journal_json(
        activations: &NetworkUpgradeActivations,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let journal = PersistedActivationJournal::from_activations(
            activations.fingerprint(NetworkUpgradeActivationsFingerprintVersion::V1),
            BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32])),
            activations,
        );
        Ok(serde_json::to_string(&journal)?)
    }

    /// A freshness read resolves an unchanged journal once, and a changed
    /// journal again into the identity of its own table.
    #[tokio::test]
    async fn an_unchanged_journal_is_resolved_once_and_a_changed_one_again()
    -> Result<(), Box<dyn std::error::Error>> {
        let original = sample_regtest_upgrade_activations();
        let mut entries = original.activations().to_vec();
        let last = entries.last_mut().ok_or("the sample schedule is empty")?;
        last.activation_height = BlockHeight::new(last.activation_height.value() + 1);
        let changed = NetworkUpgradeActivations::new(original.network(), entries)?;
        let network = original.network();
        let cache = AdmittedScheduleCache::default();

        let first = cache.identify(journal_json(&original)?, network).await?;
        let again = cache.identify(journal_json(&original)?, network).await?;
        assert_eq!(first, again);
        assert_eq!(cache.resolutions.load(Ordering::SeqCst), 1);
        assert_eq!(
            first.fingerprint,
            original
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes()
        );

        let revised = cache.identify(journal_json(&changed)?, network).await?;
        assert_eq!(cache.resolutions.load(Ordering::SeqCst), 2);
        assert_eq!(
            revised.fingerprint,
            changed
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes()
        );
        assert_ne!(revised, first);
        Ok(())
    }

    /// A resolution whose caller is cancelled while it runs is still cached.
    ///
    /// A bounded freshness read can give up on a slow resolution; the next
    /// read must find it instead of replaying the journal again.
    #[tokio::test]
    async fn a_resolution_outlives_its_cancelled_caller() -> Result<(), Box<dyn std::error::Error>>
    {
        let activations = sample_regtest_upgrade_activations();
        let network = activations.network();
        let journal = journal_json(&activations)?;
        let cache = AdmittedScheduleCache::default();
        let (started, started_rx) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let caller = tokio::spawn({
            let cache = cache.clone();
            let journal = journal.clone();
            async move {
                cache
                    .identify_with(journal, move |journal| {
                        let _ = started.send(());
                        let _ = released.recv();
                        resolve_admitted_schedule(journal, network)
                    })
                    .await
            }
        });
        started_rx.await?;
        caller.abort();
        assert!(caller.await.is_err_and(|error| error.is_cancelled()));
        release.send(())?;

        tokio::time::timeout(Duration::from_secs(5), async {
            while cache.last.lock().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let identity = cache.identify(journal, network).await?;
        assert_eq!(cache.resolutions.load(Ordering::SeqCst), 1);
        assert_eq!(
            identity.fingerprint,
            activations
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes()
        );
        Ok(())
    }

    #[test]
    fn observed_tip_regression_tracks_newest_epoch_term_and_timestamp() {
        let reg = PostgresWriterTipRegression {
            local_tip_height: BlockHeight::new(255),
            observed_tip_height: BlockHeight::new(252),
        };
        let first = ObservedTipRegression {
            epoch_id: 10,
            lease_term: 1,
            observed_at_us: 100,
            regression: Some(reg),
        };
        let stale_standby = ObservedTipRegression {
            epoch_id: 10,
            lease_term: 1,
            observed_at_us: 50,
            regression: None,
        };
        assert_eq!(first.newer(stale_standby), first);
        assert_eq!(first.reported_with(stale_standby), Some(reg));

        let same_key_with_regression = ObservedTipRegression {
            epoch_id: 10,
            lease_term: 1,
            observed_at_us: 100,
            regression: None,
        };
        assert_eq!(same_key_with_regression.newer(first), first);
        assert_eq!(same_key_with_regression.reported_with(first), Some(reg));

        let cleared_later = ObservedTipRegression {
            epoch_id: 10,
            lease_term: 1,
            observed_at_us: 200,
            regression: None,
        };
        assert_eq!(first.newer(cleared_later), cleared_later);
        assert_eq!(cleared_later.reported_with(first), Some(reg));

        let cleared_new_epoch = ObservedTipRegression {
            epoch_id: 11,
            lease_term: 1,
            observed_at_us: 100,
            regression: None,
        };
        assert_eq!(first.newer(cleared_new_epoch), cleared_new_epoch);
        assert_eq!(cleared_new_epoch.reported_with(cleared_new_epoch), None);
    }

    #[test]
    fn decode_tip_regression_requires_awaiting_replacement_below_visible_tip()
    -> Result<(), Box<dyn std::error::Error>> {
        let awaiting = i16::try_from(encode_chain_freshness_state(
            ChainFreshnessState::AwaitingReplacement,
        ) as i32)?;
        let current =
            i16::try_from(encode_chain_freshness_state(ChainFreshnessState::Current) as i32)?;
        let disconnected =
            i16::try_from(encode_chain_freshness_state(ChainFreshnessState::Disconnected) as i32)?;
        assert_eq!(
            decode_tip_regression(Some(awaiting), Some(252), BlockHeight::new(255))?,
            Some(PostgresWriterTipRegression {
                local_tip_height: BlockHeight::new(255),
                observed_tip_height: BlockHeight::new(252),
            })
        );
        assert_eq!(
            decode_tip_regression(Some(awaiting), Some(255), BlockHeight::new(255))?,
            None
        );
        assert_eq!(
            decode_tip_regression(Some(current), Some(252), BlockHeight::new(255))?,
            None
        );
        assert_eq!(
            decode_tip_regression(Some(disconnected), Some(252), BlockHeight::new(255))?,
            None
        );
        assert_eq!(
            decode_tip_regression(None, None, BlockHeight::new(255))?,
            None
        );
        Ok(())
    }
}
