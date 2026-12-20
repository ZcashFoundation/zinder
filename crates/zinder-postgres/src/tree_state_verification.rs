//! Verifying stored tree-state checkpoints of a PostgreSQL canonical store.
//!
//! A stored tree-state read serves a `tree_state_checkpoint` row after
//! checking only its framing. [`PostgresTreeStateVerifier`] reads settled rows
//! again in bounded pages, each with the stored header bytes at its height,
//! decoded as readers decode them, and checks every row with
//! [`verify_stored_tree_state_checkpoint`], the check `RocksDB` stores share.
//! A row must also name the decoded block hash. A read that PostgreSQL refuses because a data page or index
//! fails its checksum is damage at or above the page's first height.
//!
//! A read of stored final note-commitment roots checks each row it serves
//! with the same row check before returning the row's roots.
//!
//! The pass that drives the verifier records where its cycle continues, and
//! any damage it found, in the `tree_state_verification` table. Every reader
//! reads that record with its writer status and refuses traffic while it
//! names damage, so the record is how PostgreSQL readers learn of damage.
//! Every write raises the record's revision, and a reader never goes back to
//! an older revision than one it has seen.

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use tokio_postgres::{Row, Transaction, types::Type};
use zinder_core::{
    BlockFinalNoteCommitmentRoots, BlockHash, BlockHeight, BlockHeightRange,
    NetworkUpgradeActivations, ShieldedProtocol,
};
use zinder_store::{
    ArtifactFamily, CanonicalCheckpointBlock, CanonicalStoreDamage, CanonicalStoreDamageSite,
    StoredTreeStateCheckpoint, TreeStateCheckpointMismatch, TreeStateCheckpointMismatchKind,
    TreeStateCheckpointRowVerification, TreeStateCheckpointVerification,
    verify_stored_tree_state_checkpoint,
};

use crate::{
    PostgresStoreError,
    connection::PostgresClientPool,
    encoding::{
        decode_block_header_bytes, decode_stored_checkpoint_frontiers, i64_to_u32,
        slice_to_array32, u64_to_i64,
    },
    writer::verify_and_renew_fence_txn,
};

/// SQLSTATE codes PostgreSQL returns when a data page or an index fails its
/// checksum or structure checks.
const CORRUPTION_SQLSTATES: [&str; 2] = ["XX001", "XX002"];

const PAGE_OPERATION: &str = "reading tree-state checkpoints for verification";
const ROW_OPERATION: &str = "reading one tree-state checkpoint for verification";
const RECORD_OPERATION: &str = "recording tree-state verification progress";

/// Time past the statement timeout a record write waits for the server to
/// report its own timeout before the client gives up on the connection.
const RECORD_RESPONSE_GRACE: Duration = Duration::from_secs(1);

const DAMAGE_SITE_ROW: &str = "row";
const DAMAGE_SITE_AT_OR_ABOVE: &str = "at_or_above";
const DAMAGE_SITE_UNKNOWN: &str = "unknown";

/// What the `tree_state_verification` table records.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostgresTreeStateVerificationRecord {
    /// No pass has recorded progress for this store.
    Absent,
    /// A record the pass cannot use, for this reason.
    Unreadable(String),
    /// Where the recorded cycle continues, and any damage it found.
    Recorded {
        /// Height the cycle continues from.
        next_height: BlockHeight,
        /// Damage the pass found, which readers refuse traffic over.
        damage: Option<CanonicalStoreDamage>,
        /// Unix timestamp (seconds) of the last completed verification cycle,
        /// derived from `recorded_at` when `next_height == 0` and `damage` is
        /// absent.
        last_completed_at_unix_secs: Option<u64>,
    },
}

/// Reads stored tree-state checkpoints of a READY PostgreSQL canonical store
/// back for verification, and records the pass's progress.
///
/// It uses its own single connection, so verification never waits on or
/// delays the writer's commits. Every record write checks the writer fence
/// of the writer that created it.
pub struct PostgresTreeStateVerifier {
    pool: PostgresClientPool,
    owner_id: String,
    lease_term: u64,
    lease_ttl: Duration,
}

/// One row a verification page read, with the canonical block at its height.
pub(crate) struct CheckpointRow {
    height: BlockHeight,
    block_hash: Vec<u8>,
    block_time: i64,
    frontiers_bytes: Vec<u8>,
    /// Hash and time of the history predecessor, when the row is its
    /// checkpoint.
    predecessor_hash: Option<Vec<u8>>,
    predecessor_time: Option<i64>,
    /// The stored header at the row's height, which readers serve, for every
    /// other row.
    header_bytes: Option<Vec<u8>>,
}

impl PostgresTreeStateVerifier {
    pub(crate) fn new(
        pool: PostgresClientPool,
        owner_id: String,
        lease_term: u64,
        lease_ttl: Duration,
    ) -> Self {
        Self {
            pool,
            owner_id,
            lease_term,
            lease_ttl,
        }
    }

    /// Verifies up to `max_rows` settled checkpoint rows, in height order,
    /// from `from` through the settled tip, as
    /// `RocksDbTreeStateVerifier::verify_tree_state_checkpoints` does.
    ///
    /// The rows and their headers come from one statement, so they share one
    /// snapshot. Hashing runs on a blocking thread. An error means the rows
    /// could not be read, and none were verified.
    pub async fn verify_tree_state_checkpoints(
        &self,
        from: BlockHeight,
        max_rows: NonZeroU32,
        network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointVerification, PostgresStoreError> {
        let schema = self.pool.schema_name();
        // One row more than the page shows whether rows remain after it.
        let limit = i64::from(max_rows.get()) + 1;
        let sql = format!(
            "{} AND c.height >= $1 AND c.height <= m.settled_tip_height ORDER BY c.height LIMIT $2",
            checkpoint_rows_sql(schema)
        );
        let from_height = i64::from(from.value());
        // A read transaction applies the statement timeout and a client read
        // deadline, so a blocked read cannot hold the pass or shutdown.
        let rows = match self
            .pool
            .with_read_transaction(PAGE_OPERATION, move |txn| {
                Box::pin(async move {
                    let rows = txn
                        .query_typed(&sql, &[(&from_height, Type::INT8), (&limit, Type::INT8)])
                        .await
                        .map_err(|err| PostgresStoreError::sql(PAGE_OPERATION, &err))?;
                    Ok((txn, rows))
                })
            })
            .await
        {
            Ok(rows) => rows,
            Err(error) if is_corruption(&error) => {
                return Ok(TreeStateCheckpointVerification {
                    verified_rows: 0,
                    mismatch: Some(TreeStateCheckpointMismatch {
                        height: from,
                        kind: TreeStateCheckpointMismatchKind::UnreadableEntry,
                        pool: None,
                        reason: format!(
                            "a stored tree_state_checkpoint page at or above this height is corrupt: {error}"
                        ),
                    }),
                    next_from: from,
                    reached_settled_tip: false,
                });
            }
            Err(error) => return Err(error),
        };
        let reached_settled_tip = rows.len() <= max_rows_len(max_rows);
        let rows = rows
            .iter()
            .take(max_rows_len(max_rows))
            .map(CheckpointRow::decode)
            .collect::<Result<Vec<_>, _>>()?;
        verify_rows_blocking(rows, from, reached_settled_tip, network_upgrade_activations).await
    }

    /// Verifies the checkpoint stored at exactly `height`, as
    /// [`Self::verify_tree_state_checkpoints`] verifies a row.
    pub async fn verify_tree_state_checkpoint_at(
        &self,
        height: BlockHeight,
        network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    ) -> Result<TreeStateCheckpointRowVerification, PostgresStoreError> {
        let sql = format!(
            "{} AND c.height = $1",
            checkpoint_rows_sql(self.pool.schema_name())
        );
        let row_height = i64::from(height.value());
        let row = match self
            .pool
            .with_read_transaction(ROW_OPERATION, move |txn| {
                Box::pin(async move {
                    let row = txn
                        .query_typed_opt(&sql, &[(&row_height, Type::INT8)])
                        .await
                        .map_err(|err| PostgresStoreError::sql(ROW_OPERATION, &err))?;
                    Ok((txn, row))
                })
            })
            .await
        {
            Ok(Some(row)) => CheckpointRow::decode(&row)?,
            Ok(None) => return Ok(TreeStateCheckpointRowVerification::Absent),
            Err(error) if is_corruption(&error) => {
                return Ok(TreeStateCheckpointRowVerification::Mismatch(
                    TreeStateCheckpointMismatch {
                        height,
                        kind: TreeStateCheckpointMismatchKind::Row,
                        pool: None,
                        reason: format!(
                            "the stored tree_state_checkpoint page holding this height is corrupt: {error}"
                        ),
                    },
                ));
            }
            Err(error) => return Err(error),
        };
        let verification =
            verify_rows_blocking(vec![row], height, true, network_upgrade_activations).await?;
        Ok(verification.mismatch.map_or(
            TreeStateCheckpointRowVerification::Intact,
            TreeStateCheckpointRowVerification::Mismatch,
        ))
    }

    /// Reads what the pass last recorded.
    pub async fn recorded(
        &self,
    ) -> Result<PostgresTreeStateVerificationRecord, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        self.pool
            .with_read_transaction("reading the tree-state verification record", move |txn| {
                Box::pin(async move {
                    let record = read_verification_record(&txn, &schema).await?;
                    Ok((txn, record))
                })
            })
            .await
            .or_else(|error| {
                if is_corruption(&error) {
                    Ok(PostgresTreeStateVerificationRecord::Unreadable(format!(
                        "PostgreSQL refused the record as corrupt: {error}"
                    )))
                } else {
                    Err(error)
                }
            })
    }

    /// Records that the cycle continues from `next_height`, with the damage
    /// the pass found, if any.
    ///
    /// The write runs in one transaction with the writer-fence check, so it
    /// fails once another writer holds the store.
    pub async fn record(
        &self,
        next_height: BlockHeight,
        damage: Option<CanonicalStoreDamage>,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        let ttl = self.lease_ttl;
        let term_i64 = u64_to_i64(term, "lease_term")?;
        let (site, damage_height) = damage.map_or((None, None), |damage| match damage.site {
            CanonicalStoreDamageSite::Row(height) => {
                (Some(DAMAGE_SITE_ROW), Some(i64::from(height.value())))
            }
            CanonicalStoreDamageSite::AtOrAbove(height) => (
                Some(DAMAGE_SITE_AT_OR_ABOVE),
                Some(i64::from(height.value())),
            ),
            CanonicalStoreDamageSite::Unknown => (Some(DAMAGE_SITE_UNKNOWN), None),
        });
        let pool_name = damage
            .and_then(|damage| damage.pool)
            .map(ShieldedProtocol::rpc_pool_name);
        let write_deadline = self
            .pool
            .statement_timeout()
            .saturating_add(RECORD_RESPONSE_GRACE);
        let write = self
            .pool
            .with_write_transaction(RECORD_OPERATION, move |txn| {
                Box::pin(async move {
                    verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl).await?;
                    txn.execute_typed(
                        &format!(
                            "INSERT INTO {schema}.tree_state_verification
                                 (id, next_height, damage_site, damage_height, damage_pool,
                                  lease_term, revision, recorded_at)
                             VALUES (1, $1, $2, $3, $4, $5, 1, clock_timestamp())
                             ON CONFLICT (id) DO UPDATE SET
                                revision = {schema}.tree_state_verification.revision + 1,
                                next_height = EXCLUDED.next_height,
                                damage_site = EXCLUDED.damage_site,
                                damage_height = EXCLUDED.damage_height,
                                damage_pool = EXCLUDED.damage_pool,
                                lease_term = EXCLUDED.lease_term,
                                recorded_at = EXCLUDED.recorded_at"
                        ),
                        &[
                            (&i64::from(next_height.value()), Type::INT8),
                            (&site, Type::TEXT),
                            (&damage_height, Type::INT8),
                            (&pool_name, Type::TEXT),
                            (&term_i64, Type::INT8),
                        ],
                    )
                    .await
                    .map_err(|err| PostgresStoreError::sql(RECORD_OPERATION, &err))?;
                    Ok((txn, ()))
                })
            });
        // A connection that stops answering fails the write instead of
        // holding the pass, and the shutdown that waits for it.
        tokio::time::timeout(write_deadline, write)
            .await
            .map_err(|_| PostgresStoreError::WriteDeadlineElapsed {
                operation: RECORD_OPERATION,
            })?
    }
}

/// Selects checkpoint rows with the store's history predecessor and the
/// canonical header at each row's height; callers append the height filter.
fn checkpoint_rows_sql(schema: &str) -> String {
    format!(
        "SELECT c.height, c.block_hash, c.block_time, c.frontiers_bytes, \
                CASE WHEN c.height = m.history_predecessor_height \
                     THEN m.history_predecessor_hash END, \
                CASE WHEN c.height = m.history_predecessor_height \
                     THEN m.history_predecessor_timestamp END, \
                CASE WHEN c.height = m.history_predecessor_height \
                     THEN NULL ELSE h.header_bytes END \
         FROM {schema}.store_metadata m \
         JOIN {schema}.tree_state_checkpoint c ON TRUE \
         LEFT JOIN {schema}.block_header h ON h.height = c.height \
         WHERE m.id = 1 AND m.ready"
    )
}

/// Reads the checkpoint rows stored in `range`, in height order, each with
/// the canonical block at its height, as the verification pass reads them.
pub(crate) async fn read_checkpoint_rows_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
) -> Result<Vec<CheckpointRow>, PostgresStoreError> {
    const OPERATION: &str = "reading tree-state checkpoints for final roots";
    let sql = format!(
        "{} AND c.height BETWEEN $1 AND $2 ORDER BY c.height",
        checkpoint_rows_sql(schema)
    );
    let start = i64::from(range.start.value());
    let end = i64::from(range.end.value());
    txn.query_typed(&sql, &[(&start, Type::INT8), (&end, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql(OPERATION, &err))?
        .iter()
        .map(CheckpointRow::decode)
        .collect()
}

/// Checks `rows` as the verification pass checks them, on a blocking thread,
/// and returns the final roots each row stores, in the same order.
///
/// A row that fails the check is store damage, reported as a corrupt
/// tree-state artifact at its height.
pub(crate) async fn verified_final_roots_blocking(
    rows: Vec<CheckpointRow>,
    network_upgrade_activations: NetworkUpgradeActivations,
) -> Result<Vec<BlockFinalNoteCommitmentRoots>, PostgresStoreError> {
    tokio::task::spawn_blocking(move || {
        rows.into_iter()
            .map(|row| {
                row.into_verified_roots(&network_upgrade_activations)
                    .map_err(|mismatch| {
                        PostgresStoreError::corrupt(
                            ArtifactFamily::TreeState,
                            format!(
                                "tree-state checkpoint at height {} fails verification: {}",
                                mismatch.height.value(),
                                mismatch.reason
                            ),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()
    })
    .await
    .map_err(|error| PostgresStoreError::Config {
        reason: format!("final-root verification task failed: {error}"),
    })?
}

const fn max_rows_len(max_rows: NonZeroU32) -> usize {
    // Supported targets have at least 32-bit pointers.
    max_rows.get() as usize
}

impl CheckpointRow {
    fn decode(row: &Row) -> Result<Self, PostgresStoreError> {
        Ok(Self {
            height: BlockHeight::new(i64_to_u32(
                row.get(0),
                ArtifactFamily::TreeState,
                "tree_state_checkpoint.height",
            )?),
            block_hash: row.get(1),
            block_time: row.get(2),
            frontiers_bytes: row.get(3),
            predecessor_hash: row.get(4),
            predecessor_time: row.get(5),
            header_bytes: row.get(6),
        })
    }

    /// Checks the row with the shared check, after its framing, its block
    /// time's range, and its block hash.
    fn verify(
        self,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Option<TreeStateCheckpointMismatch> {
        self.into_verified_roots(network_upgrade_activations).err()
    }

    /// Checks the row as [`Self::verify`] does and returns the final roots it
    /// stores, paired with the block the row names.
    fn into_verified_roots(
        self,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<BlockFinalNoteCommitmentRoots, TreeStateCheckpointMismatch> {
        let height = self.height;
        let mismatch = |reason: String| TreeStateCheckpointMismatch {
            height,
            kind: TreeStateCheckpointMismatchKind::Row,
            pool: None,
            reason,
        };
        let frontiers = decode_stored_checkpoint_frontiers(&self.frontiers_bytes)
            .map_err(|error| mismatch(error.to_string()))?;
        let [sapling, orchard, ironwood] = frontiers
            .each_ref()
            .map(|frontier| frontier.as_ref().map(|stored| stored.final_root));
        let block_time_seconds = u32::try_from(self.block_time).map_err(|_| {
            mismatch(format!(
                "the checkpoint block time {} is outside the u32 range",
                self.block_time
            ))
        })?;
        let canonical_block = self.canonical_block();
        if let Some(failure) = verify_stored_tree_state_checkpoint(
            StoredTreeStateCheckpoint {
                height,
                block_time_seconds,
                frontiers,
            },
            network_upgrade_activations,
            || Ok::<_, std::convert::Infallible>(canonical_block),
        )
        .unwrap_or_else(|never| match never {})
        {
            return Err(failure);
        }
        let block_hash = slice_to_array32(
            &self.block_hash,
            ArtifactFamily::TreeState,
            "tree_state_checkpoint.block_hash",
        )
        .map_err(|error| mismatch(error.to_string()))?;
        Ok(BlockFinalNoteCommitmentRoots::new(
            height,
            BlockHash::from_bytes(block_hash),
            sapling,
            orchard,
            ironwood,
        ))
    }

    /// The canonical block the row must match: the history predecessor,
    /// which has no retained header, or the stored header at its height,
    /// decoded as readers decode it, whose hash must be the one the row
    /// names.
    fn canonical_block(&self) -> CanonicalCheckpointBlock {
        let canonical = match (
            self.predecessor_hash.as_deref(),
            self.predecessor_time,
            self.header_bytes.as_deref(),
        ) {
            (Some(hash), Some(block_time), _) => slice_to_array32(
                hash,
                ArtifactFamily::BlockHeader,
                "store_metadata.history_predecessor_hash",
            )
            .map(|hash| (BlockHash::from_bytes(hash), block_time)),
            (_, _, Some(header_bytes)) => match decode_block_header_bytes(header_bytes) {
                Ok(header) if header.height == self.height => {
                    Ok((header.block_hash, header.block_time))
                }
                Ok(header) => {
                    return CanonicalCheckpointBlock::Unusable(format!(
                        "the canonical block header at the checkpoint's height records height {}",
                        header.height.value()
                    ));
                }
                Err(error) => {
                    return CanonicalCheckpointBlock::Unusable(format!(
                        "the canonical block header at the checkpoint's height does not decode: {error}"
                    ));
                }
            },
            _ => {
                return CanonicalCheckpointBlock::Unusable(
                    "no canonical block header is stored at the checkpoint's height".to_owned(),
                );
            }
        };
        let row_hash = slice_to_array32(
            &self.block_hash,
            ArtifactFamily::TreeState,
            "tree_state_checkpoint.block_hash",
        )
        .map(BlockHash::from_bytes);
        match (row_hash, canonical) {
            (Ok(row_hash), Ok((canonical_hash, block_time))) if row_hash == canonical_hash => {
                CanonicalCheckpointBlock::BlockTime(block_time)
            }
            (Ok(_), Ok(_)) => CanonicalCheckpointBlock::Unusable(
                "the checkpoint names another block than the canonical block at its height"
                    .to_owned(),
            ),
            (Err(error), _) | (_, Err(error)) => {
                CanonicalCheckpointBlock::Unusable(error.to_string())
            }
        }
    }
}

/// Verifies `rows`, read from `from`, on a blocking thread, stopping at the
/// first that fails.
async fn verify_rows_blocking(
    rows: Vec<CheckpointRow>,
    from: BlockHeight,
    reached_settled_tip: bool,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
) -> Result<TreeStateCheckpointVerification, PostgresStoreError> {
    tokio::task::spawn_blocking(move || {
        let mut verification = TreeStateCheckpointVerification {
            verified_rows: 0,
            mismatch: None,
            next_from: from,
            reached_settled_tip: false,
        };
        for row in rows {
            let height = row.height;
            if let Some(mismatch) = row.verify(&network_upgrade_activations) {
                verification.next_from = height;
                verification.mismatch = Some(mismatch);
                return verification;
            }
            verification.verified_rows += 1;
            verification.next_from = height.next().unwrap_or(height);
        }
        verification.reached_settled_tip = reached_settled_tip;
        verification
    })
    .await
    .map_err(|error| PostgresStoreError::Config {
        reason: format!("tree-state verification task failed: {error}"),
    })
}

fn is_corruption(error: &PostgresStoreError) -> bool {
    matches!(
        error,
        PostgresStoreError::Sql { code: Some(code), .. }
            if CORRUPTION_SQLSTATES.contains(&code.as_str())
    )
}

/// The verification record as a reader observed it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ObservedVerification {
    /// Revision of the record, which every record write raises, or 0 when
    /// no record exists.
    pub(crate) revision: i64,
    /// Damage the record names, or damage at an unknown height when the
    /// record cannot be used.
    pub(crate) damage: Option<CanonicalStoreDamage>,
    /// Revision of the newest record seen that cleared damage an older record
    /// named, or 0. An endpoint whose record is older has not replayed that
    /// repair, so it may still hold the damaged rows.
    pub(crate) repaired_revision: i64,
}

impl ObservedVerification {
    /// Keeps the later of two observations of one store.
    ///
    /// A reader can move to an endpoint, such as a lagging standby, that has
    /// not replayed the last record write it saw. Only a strictly newer record
    /// replaces the newest one seen. Two copies at the same revision keep the
    /// damage either names, so a copy that decodes cannot clear damage another
    /// copy of the same write could not be read as.
    #[must_use]
    pub(crate) fn newer(self, observed: Self) -> Self {
        match observed.revision.cmp(&self.revision) {
            std::cmp::Ordering::Greater => Self {
                revision: observed.revision,
                damage: observed.damage,
                repaired_revision: if self.damage.is_some() && observed.damage.is_none() {
                    observed.revision
                } else {
                    self.repaired_revision.max(observed.repaired_revision)
                },
            },
            std::cmp::Ordering::Equal => Self {
                damage: self.damage.or(observed.damage),
                ..self
            },
            // An older record that names damage the newest one does not shows
            // that the newest record is at or after a repair.
            std::cmp::Ordering::Less if observed.damage.is_some() && self.damage.is_none() => {
                Self {
                    repaired_revision: self.repaired_revision.max(self.revision),
                    ..self
                }
            }
            std::cmp::Ordering::Less => self,
        }
    }

    /// Returns the damage a reader reports after observing `current`.
    ///
    /// The newest record governs what the store has cleared. An endpoint that
    /// names damage, or whose record predates a repair the reader has seen,
    /// may still serve damaged rows, so the reader refuses it too.
    #[must_use]
    pub(crate) fn damage_with(self, current: Self) -> Option<CanonicalStoreDamage> {
        self.damage.or(current.damage).or_else(|| {
            (current.revision < self.repaired_revision).then_some(CanonicalStoreDamage::UNKNOWN)
        })
    }
}

/// Reads the verification record and its revision, as a reader observes it.
pub(crate) async fn read_observed_verification(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<ObservedVerification, PostgresStoreError> {
    let Some((revision, record)) = read_verification_row(txn, schema).await? else {
        return Ok(ObservedVerification::default());
    };
    let damage = match record {
        PostgresTreeStateVerificationRecord::Absent => None,
        PostgresTreeStateVerificationRecord::Unreadable(_) => Some(CanonicalStoreDamage::UNKNOWN),
        PostgresTreeStateVerificationRecord::Recorded { damage, .. } => damage,
    };
    Ok(ObservedVerification {
        revision,
        damage,
        repaired_revision: 0,
    })
}

/// Reads the verification record inside `txn`.
pub(crate) async fn read_verification_record(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<PostgresTreeStateVerificationRecord, PostgresStoreError> {
    Ok(read_verification_row(txn, schema).await?.map_or(
        PostgresTreeStateVerificationRecord::Absent,
        |(_, record)| record,
    ))
}

async fn read_verification_row(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<Option<(i64, PostgresTreeStateVerificationRecord)>, PostgresStoreError> {
    let sql = format!(
        "SELECT next_height, damage_site, damage_height, damage_pool, revision,
                FLOOR(EXTRACT(EPOCH FROM recorded_at))::INT8
         FROM {schema}.tree_state_verification WHERE id = 1"
    );
    let row = txn
        .query_typed_opt(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading tree_state_verification", &err))?;
    Ok(row.map(|row| {
        (
            row.get(4),
            decode_verification_record(row.get(0), row.get(1), row.get(2), row.get(3), row.get(5)),
        )
    }))
}

fn decode_verification_record(
    next_height: i64,
    site: Option<&str>,
    damage_height: Option<i64>,
    pool: Option<&str>,
    recorded_at_unix_secs: i64,
) -> PostgresTreeStateVerificationRecord {
    let Ok(next_height) = u32::try_from(next_height) else {
        return PostgresTreeStateVerificationRecord::Unreadable(format!(
            "recorded next height {next_height} is outside the u32 range"
        ));
    };
    if site.is_none() && (damage_height.is_some() || pool.is_some()) {
        return PostgresTreeStateVerificationRecord::Unreadable(
            "recorded damage height or pool names no damage site".to_owned(),
        );
    }
    let damage_height = damage_height.map(u32::try_from).transpose();
    let site = match (site, damage_height) {
        (None, _) => None,
        (Some(DAMAGE_SITE_ROW), Ok(Some(height))) => {
            Some(CanonicalStoreDamageSite::Row(BlockHeight::new(height)))
        }
        (Some(DAMAGE_SITE_AT_OR_ABOVE), Ok(Some(height))) => Some(
            CanonicalStoreDamageSite::AtOrAbove(BlockHeight::new(height)),
        ),
        (Some(DAMAGE_SITE_UNKNOWN), _) => Some(CanonicalStoreDamageSite::Unknown),
        (Some(other), _) => {
            return PostgresTreeStateVerificationRecord::Unreadable(format!(
                "recorded damage site '{other}' names no height this release reads"
            ));
        }
    };
    let pool = match pool.map(|name| (name, ShieldedProtocol::from_rpc_pool_name(name))) {
        None => None,
        Some((_, Some(pool))) => Some(pool),
        Some((name, None)) => {
            return PostgresTreeStateVerificationRecord::Unreadable(format!(
                "recorded damage pool '{name}' names no pool this release reads"
            ));
        }
    };
    let damage = site.map(|site| CanonicalStoreDamage { site, pool });
    let last_completed_at_unix_secs = if next_height == 0 && damage.is_none() {
        u64::try_from(recorded_at_unix_secs).ok()
    } else {
        None
    };
    PostgresTreeStateVerificationRecord::Recorded {
        next_height: BlockHeight::new(next_height),
        damage,
        last_completed_at_unix_secs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_keeps_each_damage_site_and_its_pool() {
        assert_eq!(
            decode_verification_record(41, None, None, None, 1_700_000_000),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height: BlockHeight::new(41),
                damage: None,
                last_completed_at_unix_secs: None,
            }
        );
        assert_eq!(
            decode_verification_record(0, None, None, None, 1_700_000_000),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height: BlockHeight::new(0),
                damage: None,
                last_completed_at_unix_secs: Some(1_700_000_000),
            }
        );
        assert_eq!(
            decode_verification_record(0, None, None, None, -1),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height: BlockHeight::new(0),
                damage: None,
                last_completed_at_unix_secs: None,
            }
        );
        assert_eq!(
            decode_verification_record(
                200,
                Some(DAMAGE_SITE_ROW),
                Some(200),
                Some("sapling"),
                1_700_000_000,
            ),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height: BlockHeight::new(200),
                damage: Some(CanonicalStoreDamage {
                    site: CanonicalStoreDamageSite::Row(BlockHeight::new(200)),
                    pool: Some(ShieldedProtocol::Sapling),
                }),
                last_completed_at_unix_secs: None,
            }
        );
        assert_eq!(
            decode_verification_record(
                41,
                Some(DAMAGE_SITE_AT_OR_ABOVE),
                Some(41),
                None,
                1_700_000_000,
            ),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height: BlockHeight::new(41),
                damage: Some(CanonicalStoreDamage {
                    site: CanonicalStoreDamageSite::AtOrAbove(BlockHeight::new(41)),
                    pool: None,
                }),
                last_completed_at_unix_secs: None,
            }
        );
        assert_eq!(
            decode_verification_record(0, Some(DAMAGE_SITE_UNKNOWN), None, None, 1_700_000_000),
            PostgresTreeStateVerificationRecord::Recorded {
                next_height: BlockHeight::new(0),
                damage: Some(CanonicalStoreDamage::UNKNOWN),
                last_completed_at_unix_secs: None,
            }
        );
    }

    #[test]
    fn damage_metadata_without_a_site_is_unreadable() {
        for (damage_height, pool) in [
            (Some(7), None),
            (None, Some("orchard")),
            (Some(7), Some("sapling")),
        ] {
            assert!(matches!(
                decode_verification_record(41, None, damage_height, pool, 1_700_000_000),
                PostgresTreeStateVerificationRecord::Unreadable(_)
            ));
        }
    }

    #[test]
    fn a_reader_keeps_the_newest_verification_record_it_observed() {
        let damaged = ObservedVerification {
            revision: 2,
            damage: Some(CanonicalStoreDamage::UNKNOWN),
            repaired_revision: 0,
        };
        let older = ObservedVerification {
            revision: 1,
            damage: None,
            repaired_revision: 0,
        };
        let newer = ObservedVerification {
            revision: 3,
            damage: None,
            repaired_revision: 0,
        };

        assert_eq!(damaged.newer(older), damaged);
        assert_eq!(
            damaged.newer(newer),
            ObservedVerification {
                repaired_revision: 3,
                ..newer
            }
        );
        assert_eq!(ObservedVerification::default().newer(damaged), damaged);

        // A lagging endpoint at an older damaged revision still refuses.
        assert_eq!(newer.damage_with(damaged), damaged.damage);
        // A readable copy at the same revision cannot clear damage.
        let same_revision_clean = ObservedVerification {
            revision: 2,
            damage: None,
            repaired_revision: 0,
        };
        assert_eq!(damaged.newer(same_revision_clean), damaged);
        assert_eq!(same_revision_clean.newer(damaged), damaged);

        // A repair the reader has seen refuses an endpoint that predates it,
        // including one from before the damage was found.
        let repaired = damaged.newer(newer);
        assert_eq!(repaired.repaired_revision, 3);
        assert_eq!(repaired.damage_with(newer), None);
        assert_eq!(
            repaired.damage_with(older),
            Some(CanonicalStoreDamage::UNKNOWN)
        );
        assert_eq!(repaired.damage_with(damaged), damaged.damage);

        // A reader that first sees the repaired record and then an older
        // damaged one learns of the repair, and refuses a pre-detection copy.
        let learned = newer.newer(damaged);
        assert_eq!(learned.repaired_revision, 3);
        assert_eq!(
            learned.damage_with(older),
            Some(CanonicalStoreDamage::UNKNOWN)
        );
    }

    /// Only a missing row reads as a store never found damaged.
    #[test]
    fn a_record_that_cannot_be_used_is_unreadable() {
        for (next_height, site, damage_height) in [
            (-1, None, None),
            (0, Some(DAMAGE_SITE_ROW), None),
            (0, Some(DAMAGE_SITE_AT_OR_ABOVE), Some(-1)),
            (0, Some("elsewhere"), Some(1)),
        ] {
            assert!(
                matches!(
                    decode_verification_record(
                        next_height,
                        site,
                        damage_height,
                        None,
                        1_700_000_000,
                    ),
                    PostgresTreeStateVerificationRecord::Unreadable(_)
                ),
                "{next_height} {site:?} {damage_height:?}"
            );
        }
        assert!(matches!(
            decode_verification_record(
                0,
                Some(DAMAGE_SITE_ROW),
                Some(1),
                Some("elsewhere"),
                1_700_000_000,
            ),
            PostgresTreeStateVerificationRecord::Unreadable(_)
        ));
    }
}
