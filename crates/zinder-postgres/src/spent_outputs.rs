//! The spent-output record of a PostgreSQL canonical store.
//!
//! The record has the shape and rules of the `RocksDB` record. The
//! `block_spent_output` table holds one encoded row per block, keyed by
//! height: the value, creating height, and lock kind of every output the
//! block spends, without their scripts. The `block_spent_output_script` table
//! holds the block's scripts in the chunks its row locates, keyed by height
//! and chunk index. [`zinder_store::SpentOutputResolver`] resolves runs from a
//! pinned snapshot through [`PostgresSpentOutputSource`],
//! [`PostgresSpentOutputWriter`] commits them in order with the writer's
//! block commits, and
//! readers decode rows with [`zinder_store::SpentOutputRecordRow`]. A
//! replacement deletes the rows and chunks of the heights it replaces in its
//! own transaction, so the recorded heights stay a prefix of the visible
//! chain that starts at the first retained block.

use std::{collections::HashMap, ops::ControlFlow, time::Duration};

use tokio::runtime::Handle;
use tokio_postgres::{Transaction, types::Type};
use zinder_canonical_facts::CanonicalBlockFacts;
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange, TransactionId, TransactionLocation};
use zinder_store::{
    CanonicalStoreError, SPENT_OUTPUT_READ_BATCH_BLOCKS, SpentOutputBlockVisitor,
    SpentOutputCommit, SpentOutputRecordRow, SpentOutputRun, SpentOutputSource,
};

use crate::{
    PostgresCanonicalSnapshot, PostgresStoreError,
    connection::PostgresClientPool,
    writer::{SharedFence, lease_renewal_interval, lock_shared_fence},
};

/// Blocks one read of the blocks a run spends from takes, which bounds the
/// facts a read holds before the resolver keeps or drops them.
const CREATING_BLOCK_READ_BLOCKS: usize = 32;

const COMMIT_OPERATION: &str = "committing spent-output records";

/// Statements a commit runs, counting COMMIT: the check, the two inserts,
/// the fence lock, the check under it, and COMMIT.
const COMMIT_STATEMENTS: u32 = 6;

/// Time past the commit's statement timeouts in which its response must
/// arrive.
const COMMIT_RESPONSE_GRACE: Duration = Duration::from_secs(1);

/// Which script chunks a record read takes.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScriptChunkRead {
    /// No chunk: the read returns values only.
    Values,
    /// Every chunk of the row.
    All,
    /// The chunks a script budget of this many bytes reaches.
    WithinBudget(u64),
}

impl ScriptChunkRead {
    fn chunks(self, row: &SpentOutputRecordRow) -> u32 {
        match self {
            Self::Values => 0,
            Self::All => row.script_chunk_count(),
            Self::WithinBudget(max_script_bytes) => row.script_chunks_within(max_script_bytes),
        }
    }
}

/// A complete record and the script chunks a read took, in chunk-index
/// order.
pub(crate) type ReadRecord = (SpentOutputRecordRow, Vec<Vec<u8>>);

fn record_height(raw: i64) -> Result<BlockHeight, PostgresStoreError> {
    u32::try_from(raw).map(BlockHeight::new).map_err(|_| {
        CanonicalStoreError::SpentOutputRecordInvalid {
            height: BlockHeight::new(0),
            reason: format!("a spent-output height is out of range: {raw}"),
        }
        .into()
    })
}

/// Returns the highest recorded height at or below `visible_tip`, or `None`
/// when none is recorded.
pub(crate) async fn read_recorded_through(
    txn: &Transaction<'_>,
    schema: &str,
    visible_tip: BlockHeight,
) -> Result<Option<BlockHeight>, PostgresStoreError> {
    let row = txn
        .query_typed_one(
            &format!("SELECT max(height) FROM {schema}.block_spent_output WHERE height <= $1"),
            &[(&i64::from(visible_tip.value()), Type::INT8)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading recorded spent-output heights", &err))?;
    row.get::<_, Option<i64>>(0).map(record_height).transpose()
}

/// Reads the complete records at `heights`, which lie in the retained
/// visible chain, with the script chunks `scripts` asks for.
///
/// Each row is checked against the block header stored at its height, as
/// [`SpentOutputRecordRow::complete_for`] checks it. A height without a row,
/// or whose row records an output below the retained history, is absent
/// from the result.
pub(crate) async fn read_complete_records(
    txn: &Transaction<'_>,
    schema: &str,
    heights: &[BlockHeight],
    scripts: ScriptChunkRead,
) -> Result<HashMap<BlockHeight, ReadRecord>, PostgresStoreError> {
    let query_heights = heights
        .iter()
        .map(|height| i64::from(height.value()))
        .collect::<Vec<_>>();
    let rows = txn
        .query_typed(
            &format!(
                "SELECT r.height, r.row_bytes, h.block_hash \
                 FROM {schema}.block_spent_output r \
                 LEFT JOIN {schema}.block_header h ON h.height = r.height \
                 WHERE r.height = ANY($1)"
            ),
            &[(&query_heights, Type::INT8_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading spent-output rows", &err))?;
    let mut records = HashMap::with_capacity(rows.len());
    let mut wanted = (Vec::new(), Vec::new());
    for row in rows {
        let height = record_height(row.get(0))?;
        let stored = row
            .get::<_, Option<&[u8]>>(2)
            .map(|hash| {
                <[u8; 32]>::try_from(hash)
                    .map(BlockHash::from_bytes)
                    .map_err(|_| CanonicalStoreError::SpentOutputRecordInvalid {
                        height,
                        reason: "the stored block hash is not 32 bytes".to_owned(),
                    })
            })
            .transpose()?;
        let Some(record) =
            SpentOutputRecordRow::decode(height, row.get(1))?.complete_for(stored)?
        else {
            continue;
        };
        let chunks = scripts.chunks(&record);
        if chunks > 0 {
            wanted.0.push(i64::from(height.value()));
            wanted.1.push(i32::try_from(chunks).unwrap_or(i32::MAX));
        }
        records.insert(height, (record, Vec::new()));
    }
    if !wanted.0.is_empty() {
        read_script_chunks(txn, schema, &wanted, &mut records).await?;
    }
    Ok(records)
}

/// Reads the leading script chunks `wanted` names per height into
/// `records`, leaving a height's chunks short of a missing one, which the
/// row's read then refuses.
async fn read_script_chunks(
    txn: &Transaction<'_>,
    schema: &str,
    (heights, chunk_counts): &(Vec<i64>, Vec<i32>),
    records: &mut HashMap<BlockHeight, ReadRecord>,
) -> Result<(), PostgresStoreError> {
    let rows = txn
        .query_typed(
            &format!(
                "SELECT s.height, s.chunk_index, s.chunk_bytes \
                 FROM {schema}.block_spent_output_script s \
                 JOIN unnest($1::int8[], $2::int4[]) AS wanted(height, chunks) \
                   ON s.height = wanted.height AND s.chunk_index < wanted.chunks \
                 ORDER BY s.height, s.chunk_index"
            ),
            &[
                (heights, Type::INT8_ARRAY),
                (chunk_counts, Type::INT4_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading spent-output script chunks", &err))?;
    for row in rows {
        let height = record_height(row.get(0))?;
        let index: i32 = row.get(1);
        if let Some((_, chunks)) = records.get_mut(&height)
            && usize::try_from(index).is_ok_and(|index| index == chunks.len())
        {
            chunks.push(row.get(2));
        }
    }
    Ok(())
}

/// Returns the chunk with `index` of a record read.
pub(crate) fn chunk_at(chunks: &[Vec<u8>], index: u32) -> Option<&Vec<u8>> {
    usize::try_from(index)
        .ok()
        .and_then(|index| chunks.get(index))
}

/// Commits resolved spent-output runs to a PostgreSQL canonical store.
///
/// It uses its own connection, so a commit never waits for a pooled writer
/// connection. A commit checks and inserts a run without the fence of the
/// writer that created it, so the writer's block commits and lease renewals
/// never wait for that work. It then locks the fence, confirms the lease, and
/// checks the run again before COMMIT, which orders it with the writer's
/// block commits and replacements: a run commits only on the chain the store
/// holds when it commits, and a later replacement deletes its rows.
pub struct PostgresSpentOutputWriter {
    pool: PostgresClientPool,
    owner_id: String,
    lease_term: u64,
    lease_ttl: Duration,
}

impl PostgresSpentOutputWriter {
    pub(crate) const fn new(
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

    /// Records a resolved run's rows and script chunks in one transaction.
    ///
    /// The run must start right above the highest recorded height, or at the
    /// first retained block when nothing is recorded, end at or below the
    /// visible tip, and name the block the store holds at each height, as
    /// [`SpentOutputRun::check_commit`] checks it. Otherwise nothing is
    /// written. An empty run writes nothing.
    ///
    /// The fence stays locked from the second check through COMMIT. The
    /// server limits each of those statements, and each pause between them,
    /// to an eighth of the lease renewal interval or of the lease time left,
    /// whichever is shorter, so the lock ends within half of either even if
    /// this client stops responding, and a renewal that waits for it still
    /// finds the lease held. Every earlier statement may take the pool's
    /// statement timeout. A commit whose response has not arrived by then
    /// fails instead of holding the caller, and its outcome is unknown until
    /// the recorded heights are read again.
    ///
    /// # Errors
    ///
    /// Fails with [`PostgresStoreError::SpentOutputRecord`] holding
    /// [`CanonicalStoreError::SpentOutputCommitRefused`] when the run does not
    /// fit the store, with [`PostgresStoreError::WriterFenceLost`] when the
    /// writer lost its lease, with [`PostgresStoreError::WriteDeadlineElapsed`]
    /// when the response does not arrive in time, and with SQL errors.
    pub async fn commit_spent_outputs(
        &self,
        run: SpentOutputRun,
    ) -> Result<Option<SpentOutputCommit>, PostgresStoreError> {
        let Some((first, last)) = run.blocks() else {
            return Ok(None);
        };
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let term = self.lease_term;
        // The fence is held for a pause, the second check, a pause, and
        // COMMIT, so four steps end within half the renewal interval.
        let fence_step =
            (lease_renewal_interval(self.lease_ttl) / 8).min(self.pool.statement_timeout());
        let rows_written = run.records().len();
        let deadline = self
            .pool
            .statement_timeout()
            .saturating_mul(COMMIT_STATEMENTS)
            .saturating_add(COMMIT_RESPONSE_GRACE);
        let commit = self
            .pool
            .with_write_transaction(COMMIT_OPERATION, move |txn| {
                Box::pin(async move {
                    check_run_fits(&txn, &schema, &run, None).await?;
                    insert_run(&txn, &schema, &run).await?;
                    let fence = SharedFence {
                        schema: &schema,
                        owner: &owner_id,
                        term,
                    };
                    lock_shared_fence(&txn, &fence, fence_step).await?;
                    // A replacement that committed after the first check
                    // deleted none of the uncommitted rows, so check again.
                    check_run_fits(&txn, &schema, &run, Some(first.height)).await?;
                    Ok((txn, ()))
                })
            });
        // Dropping the transaction at the deadline discards its connection,
        // so a commit never lands on a connection the pool reuses.
        tokio::time::timeout(deadline, commit).await.map_err(|_| {
            PostgresStoreError::WriteDeadlineElapsed {
                operation: COMMIT_OPERATION,
            }
        })??;
        Ok(Some(SpentOutputCommit {
            recorded_through: last.height,
            rows_written,
        }))
    }
}

/// Checks `run` against the store's retained history, recorded heights,
/// visible tip, and stored headers in one statement.
///
/// With `recorded_below`, only heights recorded below it count, so a check
/// after the run's own inserts reads the recorded heights the run extends.
async fn check_run_fits(
    txn: &Transaction<'_>,
    schema: &str,
    run: &SpentOutputRun,
    recorded_below: Option<BlockHeight>,
) -> Result<(), PostgresStoreError> {
    let heights = run
        .records()
        .iter()
        .map(|record| i64::from(record.block().height.value()))
        .collect::<Vec<_>>();
    let below = recorded_below.map_or(i64::MAX, |height| i64::from(height.value()));
    let state = txn
        .query_typed_one(
            &format!(
                "SELECT m.history_first_height, m.visible_tip_height, \
                        (SELECT max(height) FROM {schema}.block_spent_output WHERE height < $2), \
                        ARRAY(SELECT h.block_hash \
                              FROM unnest($1::int8[]) WITH ORDINALITY AS run(height, position) \
                              LEFT JOIN {schema}.block_header h ON h.height = run.height \
                              ORDER BY run.position) \
                 FROM {schema}.store_metadata m WHERE m.id = 1"
            ),
            &[(&heights, Type::INT8_ARRAY), (&below, Type::INT8)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql(COMMIT_OPERATION, &err))?;
    let first_retained = record_height(state.get(0))?;
    let visible_tip = record_height(state.get(1))?;
    let recorded_through = state
        .get::<_, Option<i64>>(2)
        .map(record_height)
        .transpose()?;
    let stored = state
        .get::<_, Vec<Option<&[u8]>>>(3)
        .into_iter()
        .map(|hash| {
            hash.and_then(|hash| <[u8; 32]>::try_from(hash).ok())
                .map(BlockHash::from_bytes)
        })
        .collect::<Vec<_>>();
    run.check_commit(first_retained, recorded_through, visible_tip, &stored)?;
    Ok(())
}

async fn insert_run(
    txn: &Transaction<'_>,
    schema: &str,
    run: &SpentOutputRun,
) -> Result<(), PostgresStoreError> {
    let mut heights = Vec::with_capacity(run.records().len());
    let mut rows = Vec::with_capacity(run.records().len());
    let mut chunk_heights = Vec::new();
    let mut chunk_indexes = Vec::new();
    let mut chunks = Vec::new();
    for record in run.records() {
        let height = i64::from(record.block().height.value());
        heights.push(height);
        rows.push(record.row());
        for (index, chunk) in (0_i32..).zip(record.script_chunks()) {
            chunk_heights.push(height);
            chunk_indexes.push(index);
            chunks.push(chunk.as_slice());
        }
    }
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.block_spent_output (height, row_bytes) \
             SELECT * FROM unnest($1::int8[], $2::bytea[])"
        ),
        &[(&heights, Type::INT8_ARRAY), (&rows, Type::BYTEA_ARRAY)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql(COMMIT_OPERATION, &err))?;
    if !chunks.is_empty() {
        txn.execute_typed(
            &format!(
                "INSERT INTO {schema}.block_spent_output_script (height, chunk_index, chunk_bytes) \
                 SELECT * FROM unnest($1::int8[], $2::int4[], $3::bytea[])"
            ),
            &[
                (&chunk_heights, Type::INT8_ARRAY),
                (&chunk_indexes, Type::INT4_ARRAY),
                (&chunks, Type::BYTEA_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql(COMMIT_OPERATION, &err))?;
    }
    Ok(())
}

/// A pinned snapshot's reads as a [`SpentOutputSource`], so a
/// [`zinder_store::SpentOutputResolver`] resolves PostgreSQL runs by the
/// rules it resolves `RocksDB` runs by.
///
/// Each read runs on `runtime` and blocks until it finishes, so resolve on a
/// dedicated OS thread started with [`std::thread::Builder`] outside Tokio
/// worker and blocking pools. A replacement of the snapshot's tip fails the
/// next read, and the resolver resolves the run again from a fresh snapshot.
pub struct PostgresSpentOutputSource<'snapshot> {
    snapshot: &'snapshot PostgresCanonicalSnapshot,
    runtime: Handle,
}

impl<'snapshot> PostgresSpentOutputSource<'snapshot> {
    /// Reads `snapshot` on `runtime`.
    #[must_use]
    pub const fn new(snapshot: &'snapshot PostgresCanonicalSnapshot, runtime: Handle) -> Self {
        Self { snapshot, runtime }
    }

    fn replay_facts(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<CanonicalBlockFacts>>, PostgresStoreError> {
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous SpentOutputSource bridge runs on a dedicated OS thread outside Tokio workers"
        )]
        self.runtime
            .block_on(self.snapshot.block_replay_facts_batch(heights))
    }
}

impl SpentOutputSource for PostgresSpentOutputSource<'_> {
    type Error = PostgresStoreError;

    fn first_retained_height(&self) -> BlockHeight {
        self.snapshot.history_bounds().first_available_height()
    }

    fn visit_blocks_in_range(
        &self,
        range: BlockHeightRange,
        visit: &mut dyn FnMut(CanonicalBlockFacts) -> ControlFlow<()>,
    ) -> Result<(), PostgresStoreError> {
        let heights = range.into_iter().collect::<Vec<_>>();
        let batch_blocks = usize::try_from(SPENT_OUTPUT_READ_BATCH_BLOCKS).unwrap_or(1);
        for batch in heights.chunks(batch_blocks) {
            for (height, facts) in batch.iter().zip(self.replay_facts(batch)?) {
                let facts = facts.ok_or(PostgresStoreError::ArtifactUnavailable {
                    family: zinder_store::ArtifactFamily::CompactBlock,
                    height: *height,
                })?;
                if visit(facts).is_break() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, PostgresStoreError> {
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous SpentOutputSource bridge runs on a dedicated OS thread outside Tokio workers"
        )]
        self.runtime.block_on(
            self.snapshot
                .transaction_locations_in_retained_history(transaction_ids),
        )
    }

    fn visit_blocks_at_heights(
        &self,
        heights: &[BlockHeight],
        visit: &mut SpentOutputBlockVisitor<'_>,
    ) -> Result<(), PostgresStoreError> {
        let mut index = 0;
        for batch in heights.chunks(CREATING_BLOCK_READ_BLOCKS) {
            for facts in self.replay_facts(batch)? {
                visit(index, facts.as_ref())?;
                index += 1;
            }
        }
        Ok(())
    }
}
