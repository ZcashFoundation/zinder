//! ZIP 221 history rows that a light-client proof store writes beside each block.
//!
//! Every block's row commits in the same transaction as its header, so the rows
//! cover exactly the stored headers. The writer extends a staging tree and keeps
//! it only after the enclosing transaction commits.

use std::collections::BTreeMap;

use tokio_postgres::types::Type;
use zinder_core::history::{HistoryError, HistoryTree};
use zinder_core::{BlockHash, BlockHeight, BlockId, NetworkUpgradeActivations};
use zinder_store::light_client_proofs::{HistorySeed, encode_proof_row};
use zinder_store::{ArtifactFamily, CanonicalBuildBlock, RawBlobRetention};

use super::{PostgresCanonicalWriter, verify_and_renew_fence_txn};
use crate::PostgresStoreError;
use crate::encoding::i64_to_u32;
use crate::writer_sql::PreparedBlockRows;

/// History a builder extends batch by batch while it loads a proof store.
pub(super) struct ConstructionHistory {
    /// Construction schedule, whose fingerprint the build plan records.
    pub(super) activations: NetworkUpgradeActivations,
    /// Tree through `through`.
    pub(super) tree: HistoryTree,
    /// Last block whose row a committed batch stored.
    pub(super) through: BlockHeight,
}

/// Rows and tree a batch staged, kept only after the batch commits.
pub(super) struct StagedHistory {
    tree: HistoryTree,
    through: BlockHeight,
    rows: Vec<Vec<u8>>,
}

impl StagedHistory {
    /// Moves each block's row into the batch's prepared rows.
    pub(super) fn attach(
        &mut self,
        prepared: &mut [PreparedBlockRows],
    ) -> Result<(), PostgresStoreError> {
        attach_rows(std::mem::take(&mut self.rows), prepared)
    }
}

impl ConstructionHistory {
    /// Encodes the rows of a contiguous batch that continues the stored rows.
    ///
    /// The builder stages a batch before recording it, so a refused batch
    /// leaves the builder unchanged.
    pub(super) fn stage(
        &self,
        retention: RawBlobRetention,
        blocks: &[CanonicalBuildBlock],
    ) -> Result<Option<StagedHistory>, PostgresStoreError> {
        let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
            return Ok(None);
        };
        let first_height = first.facts.block_header.height;
        if Some(first_height) != self.through.next() {
            return Err(PostgresStoreError::InvalidRequest {
                reason: format!(
                    "light-client history ends at height {}, but the batch starts at {}",
                    self.through.value(),
                    first_height.value()
                ),
            });
        }
        let mut tree = self.tree.clone();
        let rows = encode_proof_rows(&mut tree, &self.activations, retention, blocks)?;
        Ok(Some(StagedHistory {
            tree,
            through: last.facts.block_header.height,
            rows,
        }))
    }

    /// Keeps a staged tree after its batch commits.
    pub(super) fn commit(&mut self, staged: StagedHistory) {
        self.tree = staged.tree;
        self.through = staged.through;
    }
}

impl PostgresCanonicalWriter {
    /// Stages the history row of a block appended above the visible tip.
    ///
    /// The tree through the visible tip is restored from stored peaks once and
    /// then kept between appends. A failed append drops it, and the next append
    /// restores it again.
    pub(super) async fn stage_appended_history(
        &mut self,
        block: &CanonicalBuildBlock,
        prepared: &mut PreparedBlockRows,
    ) -> Result<Option<HistoryTree>, PostgresStoreError> {
        if !self.light_client_proofs {
            refuse_proof_inputs(std::slice::from_ref(block))?;
            return Ok(None);
        }
        let mut tree = if let Some(tree) = self.history_tree.take() {
            tree
        } else {
            let visible_tip = BlockId::new(
                self.visible_epoch.visible_tip_height,
                self.visible_epoch.visible_tip_hash,
            );
            self.restore_history_tree(visible_tip)
                .await?
                .ok_or_else(|| {
                    PostgresStoreError::corrupt(
                        ArtifactFamily::BlockHeader,
                        format!(
                            "stored history does not match the writer's visible tip at height {}",
                            visible_tip.height.value()
                        ),
                    )
                })?
        };
        let rows = encode_proof_rows(
            &mut tree,
            self.schedule.activations(),
            self.raw_blob_retention,
            std::slice::from_ref(block),
        )?;
        attach_rows(rows, std::slice::from_mut(prepared))?;
        Ok(Some(tree))
    }

    /// Restores the history at the fork parent and stages the replacement suffix in order.
    ///
    /// `fork_parent_hash` is the parent the replacement's first block names.
    pub(super) async fn stage_replacement_history<'a>(
        &mut self,
        (first_replaced_height, fork_parent_hash): (BlockHeight, BlockHash),
        blocks: impl IntoIterator<Item = &'a CanonicalBuildBlock>,
        prepared: &mut [PreparedBlockRows],
    ) -> Result<Option<HistoryTree>, PostgresStoreError> {
        self.history_tree = None;
        if !self.light_client_proofs {
            refuse_proof_inputs(blocks)?;
            return Ok(None);
        }
        let fork_parent = first_replaced_height
            .value()
            .checked_sub(1)
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: "a replacement cannot start at genesis".to_owned(),
            })?;
        let mut tree = self
            .restore_history_tree(BlockId::new(
                BlockHeight::new(fork_parent),
                fork_parent_hash,
            ))
            .await?
            .ok_or_else(|| PostgresStoreError::InvalidRequest {
                reason: format!(
                    "replacement parent does not match the canonical block at height {fork_parent}"
                ),
            })?;
        let rows = encode_proof_rows(
            &mut tree,
            self.schedule.activations(),
            self.raw_blob_retention,
            blocks,
        )?;
        attach_rows(rows, prepared)?;
        Ok(Some(tree))
    }
}

/// Refuses proof inputs on a store that does not keep light-client proofs.
pub(super) fn refuse_proof_inputs<'a>(
    blocks: impl IntoIterator<Item = &'a CanonicalBuildBlock>,
) -> Result<(), PostgresStoreError> {
    let Some(block) = blocks.into_iter().find(|block| block.proof_input.is_some()) else {
        return Ok(());
    };
    Err(PostgresStoreError::InvalidRequest {
        reason: format!(
            "block {} carries light-client proof input, but the store does not keep light-client proofs",
            block.facts.block_header.height.value()
        ),
    })
}

/// Extends `tree` with `blocks` in order and encodes each block's row.
fn encode_proof_rows<'a>(
    tree: &mut HistoryTree,
    activations: &NetworkUpgradeActivations,
    retention: RawBlobRetention,
    blocks: impl IntoIterator<Item = &'a CanonicalBuildBlock>,
) -> Result<Vec<Vec<u8>>, PostgresStoreError> {
    blocks
        .into_iter()
        .map(|block| {
            encode_proof_row(tree, activations, block, retention)
                .map_err(|source| history_refused(block.facts.block_header.height, source))
        })
        .collect()
}

/// Attaches one encoded row to each block's prepared rows.
fn attach_rows(
    rows: Vec<Vec<u8>>,
    prepared: &mut [PreparedBlockRows],
) -> Result<(), PostgresStoreError> {
    if rows.len() != prepared.len() {
        return Err(PostgresStoreError::InvalidRequest {
            reason: "light-client proof rows need one prepared row per block".to_owned(),
        });
    }
    for (row, block_rows) in rows.into_iter().zip(prepared) {
        block_rows.proof_row = Some(row);
    }
    Ok(())
}

impl PostgresCanonicalWriter {
    /// Restores the tree from its peaks, returning `None` if the block
    /// supplied by the caller is absent from the stored branch.
    ///
    /// The read renews this writer's fence and checks the block at `through`
    /// in the same transaction, so a writer that lost its lease reports that
    /// instead of reading rows another writer committed.
    async fn restore_history_tree(
        &self,
        through: BlockId,
    ) -> Result<Option<HistoryTree>, PostgresStoreError> {
        let seed = HistorySeed::new(self.schedule.activations(), through.height)
            .map_err(|source| history_refused(through.height, source))?;
        if seed.heights().is_empty() {
            return seed
                .restore(&BTreeMap::new())
                .map(Some)
                .map_err(|source| history_corrupt(through.height, source));
        }
        let heights: Vec<i64> = seed
            .heights()
            .iter()
            .map(|height| i64::from(height.value()))
            .collect();
        let through_height = i64::from(through.height.value());
        let schema = self.pool.schema_name().to_owned();
        let owner_id = self.owner_id.clone();
        let (term, ttl) = (self.lease_term, self.lease_ttl);
        let (stored_hash, peak_rows) = self
            .pool
            .with_write_transaction("reading light-client history peaks", move |txn| {
                Box::pin(async move {
                    let hash_sql =
                        format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1");
                    let peaks_sql = format!(
                        "SELECT height, proof_row FROM {schema}.light_client_proof \
                         WHERE height = ANY($1)"
                    );
                    // Statements answer in order, so the fence result comes first.
                    let ((), hash_row, peak_rows) = tokio::try_join!(
                        biased;
                        verify_and_renew_fence_txn(&txn, &schema, &owner_id, term, ttl),
                        async {
                            txn.query_typed_opt(&hash_sql, &[(&through_height, Type::INT8)])
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql("reading the history restore block", &err)
                                })
                        },
                        async {
                            txn.query_typed(&peaks_sql, &[(&heights, Type::INT8_ARRAY)])
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql("reading light-client history peaks", &err)
                                })
                        },
                    )?;
                    let stored_hash = hash_row.map(|row| row.get::<_, Vec<u8>>(0));
                    Ok((txn, (stored_hash, peak_rows)))
                })
            })
            .await?;
        if stored_hash.as_deref() != Some(through.hash.as_bytes().as_slice()) {
            return Ok(None);
        }
        let mut rows = BTreeMap::new();
        for row in peak_rows {
            let height = i64_to_u32(row.get(0), ArtifactFamily::BlockHeader, "height")?;
            let _ = rows.insert(BlockHeight::new(height), row.get::<_, Vec<u8>>(1));
        }
        seed.restore(&rows)
            .map(Some)
            .map_err(|source| history_corrupt(through.height, source))
    }
}

/// A block or schedule that cannot extend the stored history.
fn history_refused(height: BlockHeight, source: HistoryError) -> PostgresStoreError {
    PostgresStoreError::InvalidRequest {
        reason: format!(
            "block {} cannot extend the light-client history: {source}",
            height.value()
        ),
    }
}

/// Stored history rows that cannot restore the tree.
fn history_corrupt(height: BlockHeight, source: HistoryError) -> PostgresStoreError {
    PostgresStoreError::corrupt(
        ArtifactFamily::BlockHeader,
        format!(
            "light-client history rows through height {} cannot restore the tree: {source}",
            height.value()
        ),
    )
}
