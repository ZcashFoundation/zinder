//! A PostgreSQL canonical writer's halt on a fork deeper than its reorg window.
//!
//! The writer records the halt in the `canonical_writer_reorg_halt` table under
//! its writer fence before it releases its lease, and readers read the row
//! with the writer fence. A PostgreSQL deployment has no writer control plane,
//! so the row is how readers learn that the writer stopped on a confirmed fork
//! rather than an ordinary outage.
//!
//! Clearing keeps the row and raises its revision, as every write does, so a
//! reader never takes an older revision, such as one a lagging standby still
//! serves, for a clear.

use std::time::Duration;

use tokio_postgres::{Transaction, types::Type};
use zinder_store::ArtifactFamily;

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::encoding::{i64_to_u32, u64_to_i64};
use crate::writer::verify_and_renew_fence_txn;

const RECORD_OPERATION: &str = "recording the postgres writer reorg halt";
const CLEAR_OPERATION: &str = "clearing the postgres writer reorg halt";

/// A PostgreSQL canonical writer's halt on a node fork deeper than its reorg
/// window.
///
/// The writer records it before it releases its lease, and the record outlives
/// that lease term, a takeover, and a restart. Only a writer whose node
/// confirms the store's visible tip, or that commits a replacement its node
/// serves, clears it. Readers find it in
/// [`PostgresWriterFenceStatus::reorg_window_exceeded`], and
/// [`Self::readiness_detail`] gives the detail of the `REORG_WINDOW_EXCEEDED`
/// readiness cause a reader that refuses traffic over it publishes.
///
/// [`PostgresWriterFenceStatus::reorg_window_exceeded`]: crate::PostgresWriterFenceStatus::reorg_window_exceeded
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresWriterReorgHalt {
    /// Replacement depth the node's fork required, one more than
    /// `covered_depth_blocks`.
    pub required_depth: u32,
    /// Reorg window the store enforces.
    pub configured_window_blocks: u32,
    /// Replaceable depth the window covered: the distance from the settled
    /// tip to the visible tip. Below `configured_window_blocks` while a
    /// raised window is still growing toward it.
    pub covered_depth_blocks: u32,
}

impl PostgresWriterReorgHalt {
    /// Returns the readiness detail a reader publishes for this halt.
    #[must_use]
    pub fn readiness_detail(self) -> zinder_proto::v1::ops::ReorgWindowExceededDetail {
        zinder_proto::v1::ops::ReorgWindowExceededDetail {
            depth: u64::from(self.required_depth),
            configured: u64::from(self.configured_window_blocks),
            covered: Some(u64::from(self.covered_depth_blocks)),
        }
    }
}

/// The reorg halt record as a reader observed it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ObservedReorgHalt {
    /// Revision of the record, which every record write raises, or 0 when no
    /// record exists.
    pub(crate) revision: i64,
    /// The halt the record names, if any.
    pub(crate) halt: Option<PostgresWriterReorgHalt>,
}

impl ObservedReorgHalt {
    /// Keeps the later of two observations of one store.
    ///
    /// A reader can move to an endpoint, such as a lagging standby, that has
    /// not replayed the last record write it saw. Only a strictly newer
    /// record replaces the newest one seen, and two copies at the same
    /// revision keep the halt either names.
    #[must_use]
    pub(crate) fn newer(self, observed: Self) -> Self {
        match observed.revision.cmp(&self.revision) {
            std::cmp::Ordering::Greater => observed,
            std::cmp::Ordering::Equal => Self {
                halt: self.halt.or(observed.halt),
                ..self
            },
            std::cmp::Ordering::Less => self,
        }
    }

    /// Returns the halt a reader reports after observing `current`, with
    /// `self` the newest record it has seen, `current` included.
    ///
    /// An endpoint whose own record still names a halt that a newer record
    /// cleared is refused too.
    #[must_use]
    pub(crate) fn reported_with(self, current: Self) -> Option<PostgresWriterReorgHalt> {
        self.halt.or(current.halt)
    }
}

/// Reads the reorg halt record and its revision, as a reader observes it.
///
/// A missing table returns a SQL error so a reader cannot mistake it for
/// an absent halt.
pub(crate) async fn read_observed_reorg_halt(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<ObservedReorgHalt, PostgresStoreError> {
    let sql = format!(
        "SELECT revision, required_depth, configured_window_blocks, covered_depth_blocks
         FROM {schema}.canonical_writer_reorg_halt WHERE id = 1"
    );
    let Some(row) = txn
        .query_typed_opt(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading canonical_writer_reorg_halt", &err))?
    else {
        return Ok(ObservedReorgHalt::default());
    };
    let family = ArtifactFamily::BlockHeader;
    let decode = |index: usize, label: &'static str| {
        row.get::<_, Option<i64>>(index)
            .map(|raw| i64_to_u32(raw, family, label))
            .transpose()
    };
    let halt = match (
        decode(1, "required_depth")?,
        decode(2, "configured_window_blocks")?,
        decode(3, "covered_depth_blocks")?,
    ) {
        (Some(required_depth), Some(configured_window_blocks), Some(covered_depth_blocks)) => {
            Some(PostgresWriterReorgHalt {
                required_depth,
                configured_window_blocks,
                covered_depth_blocks,
            })
        }
        (None, None, None) => None,
        _ => {
            return Err(PostgresStoreError::corrupt(
                family,
                "canonical_writer_reorg_halt names only part of a halt",
            ));
        }
    };
    Ok(ObservedReorgHalt {
        revision: row.get(0),
        halt,
    })
}

/// Reads the reorg halt row, whatever lease term recorded it.
pub(crate) async fn read_reorg_halt(
    pool: &PostgresClientPool,
) -> Result<Option<PostgresWriterReorgHalt>, PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    pool.with_read_transaction("reading postgres writer reorg halt", move |txn| {
        Box::pin(async move {
            let observed = read_observed_reorg_halt(&txn, &schema).await?;
            Ok((txn, observed.halt))
        })
    })
    .await
}

/// The writer fence a halt write checks and renews.
pub(crate) struct ReorgHaltFence<'a> {
    pub(crate) owner_id: &'a str,
    pub(crate) lease_term: u64,
    pub(crate) lease_ttl: Duration,
}

/// Records `halt` under `fence`, raising the record's revision.
///
/// The write runs in one transaction with the writer-fence check, so it
/// fails once another writer holds the store, and it fails unless it wrote
/// the row.
pub(crate) async fn record_reorg_halt(
    pool: &PostgresClientPool,
    fence: &ReorgHaltFence<'_>,
    halt: PostgresWriterReorgHalt,
) -> Result<(), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let owner_id = fence.owner_id.to_owned();
    let (term, ttl) = (fence.lease_term, fence.lease_ttl);
    let term_i64 = u64_to_i64(term, "lease_term")?;
    pool.with_write_transaction(RECORD_OPERATION, move |txn| {
        Box::pin(async move {
            verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
            let written = txn
                .execute_typed(
                    &format!(
                        "INSERT INTO {schema}.canonical_writer_reorg_halt
                             (id, required_depth, configured_window_blocks,
                              covered_depth_blocks, lease_term, revision, recorded_at)
                         VALUES (1, $1, $2, $3, $4, 1, clock_timestamp())
                         ON CONFLICT (id) DO UPDATE SET
                            revision = {schema}.canonical_writer_reorg_halt.revision + 1,
                            required_depth = EXCLUDED.required_depth,
                            configured_window_blocks = EXCLUDED.configured_window_blocks,
                            covered_depth_blocks = EXCLUDED.covered_depth_blocks,
                            lease_term = EXCLUDED.lease_term,
                            recorded_at = EXCLUDED.recorded_at"
                    ),
                    &[
                        (&i64::from(halt.required_depth), Type::INT8),
                        (&i64::from(halt.configured_window_blocks), Type::INT8),
                        (&i64::from(halt.covered_depth_blocks), Type::INT8),
                        (&term_i64, Type::INT8),
                    ],
                )
                .await
                .map_err(|err| PostgresStoreError::sql(RECORD_OPERATION, &err))?;
            if written != 1 {
                return Err(PostgresStoreError::admission(format!(
                    "recording the writer reorg halt wrote {written} rows instead of 1"
                )));
            }
            Ok((txn, ()))
        })
    })
    .await
}

/// Clears a recorded halt under `fence`, raising the record's revision, and
/// returns whether a halt was recorded.
///
/// The write runs in one transaction with the writer-fence check, so only
/// the writer that holds a live lease clears it.
pub(crate) async fn clear_reorg_halt(
    pool: &PostgresClientPool,
    fence: &ReorgHaltFence<'_>,
) -> Result<bool, PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let owner_id = fence.owner_id.to_owned();
    let (term, ttl) = (fence.lease_term, fence.lease_ttl);
    let term_i64 = u64_to_i64(term, "lease_term")?;
    pool.with_write_transaction(CLEAR_OPERATION, move |txn| {
        Box::pin(async move {
            verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
            let cleared = txn
                .execute_typed(
                    &format!(
                        "UPDATE {schema}.canonical_writer_reorg_halt SET
                            revision = revision + 1,
                            required_depth = NULL,
                            configured_window_blocks = NULL,
                            covered_depth_blocks = NULL,
                            lease_term = $1,
                            recorded_at = clock_timestamp()
                         WHERE id = 1 AND required_depth IS NOT NULL"
                    ),
                    &[(&term_i64, Type::INT8)],
                )
                .await
                .map_err(|err| PostgresStoreError::sql(CLEAR_OPERATION, &err))?;
            Ok((txn, cleared == 1))
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::{ObservedReorgHalt, PostgresWriterReorgHalt};

    const HALT: PostgresWriterReorgHalt = PostgresWriterReorgHalt {
        required_depth: 3,
        configured_window_blocks: 1_000,
        covered_depth_blocks: 2,
    };

    fn observed(revision: i64, halt: Option<PostgresWriterReorgHalt>) -> ObservedReorgHalt {
        ObservedReorgHalt { revision, halt }
    }

    #[test]
    fn an_older_record_never_clears_a_newer_halt() {
        let halted = observed(3, Some(HALT));
        let stale = observed(2, None);
        let newest = halted.newer(stale);
        assert_eq!(newest, halted);
        assert_eq!(newest.reported_with(stale), Some(HALT));
        let absent = ObservedReorgHalt::default();
        assert_eq!(halted.newer(absent).reported_with(absent), Some(HALT));
    }

    #[test]
    fn a_newer_clear_ends_the_halt_except_on_an_endpoint_that_still_names_it() {
        let halted = observed(3, Some(HALT));
        let cleared = observed(4, None);
        let newest = halted.newer(cleared);
        assert_eq!(newest, cleared);
        assert_eq!(newest.reported_with(cleared), None);
        // A lagging endpoint that still serves the halted record is refused.
        assert_eq!(newest.newer(halted).reported_with(halted), Some(HALT));
        // One that predates the halt has nothing to refuse over.
        let before_halt = observed(2, None);
        assert_eq!(newest.newer(before_halt).reported_with(before_halt), None);
    }

    #[test]
    fn a_newer_halt_replaces_a_clear_and_equal_revisions_keep_the_halt() {
        let cleared = observed(4, None);
        let halted_again = observed(5, Some(HALT));
        assert_eq!(cleared.newer(halted_again), halted_again);
        assert_eq!(
            observed(5, None)
                .newer(halted_again)
                .reported_with(halted_again),
            Some(HALT)
        );
        assert_eq!(halted_again.newer(observed(5, None)).halt, Some(HALT));
    }

    #[test]
    fn the_readiness_detail_names_the_recorded_depths() {
        let detail = HALT.readiness_detail();
        assert_eq!(detail.depth, 3);
        assert_eq!(detail.configured, 1_000);
        assert_eq!(detail.covered, Some(2));
    }
}
