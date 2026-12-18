//! Memory seals of settled construction chunks that run beside the next batch inserts.

use std::sync::Arc;
use std::time::{Duration, Instant};

use metrics::Histogram;
use tokio::task::JoinHandle;
use zinder_canonical_facts::CanonicalBlockFactsSequenceDigest;
use zinder_core::BlockHeight;
use zinder_segment_store::SegmentBlobStore;

use super::{defer_construction_commit_flush, verify_and_renew_fence_txn};
use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::segment_sealer::{
    SealBatchParams, SettledSegmentBlock, seal_settled_segments, upload_sealed_bundles,
};
use crate::writer_sql::insert_settled_segment_bundles;

const CONSTRUCTION_STAGE_DURATION_METRIC: &str =
    "zinder_store_postgres_construction_stage_duration_seconds";

/// Durations of the PostgreSQL construction sink's stages, resolved once per construction.
#[derive(Clone)]
pub(super) struct ConstructionStageTimers {
    pub(super) bulk_load: Histogram,
    pub(super) prepare: Histogram,
    pub(super) batch_insert: Histogram,
    pub(super) seal_wait: Histogram,
    pub(super) seal_encode: Histogram,
    pub(super) blob_upload: Histogram,
    pub(super) catalog_commit: Histogram,
    pub(super) tail_seal: Histogram,
}

impl ConstructionStageTimers {
    pub(super) fn register() -> Self {
        let stage = |stage: &'static str| metrics::histogram!(CONSTRUCTION_STAGE_DURATION_METRIC, "stage" => stage);
        Self {
            bulk_load: stage("bulk_load"),
            prepare: stage("prepare"),
            batch_insert: stage("batch_insert"),
            seal_wait: stage("seal_wait"),
            seal_encode: stage("seal_encode"),
            blob_upload: stage("blob_upload"),
            catalog_commit: stage("catalog_commit"),
            tail_seal: stage("tail_seal"),
        }
    }
}

/// Writer lease identity every construction transaction verifies and renews.
#[derive(Clone)]
pub(super) struct ConstructionLease {
    pub(super) owner_id: String,
    pub(super) term: u64,
    pub(super) ttl: Duration,
}

/// One full chunk of settled blocks to encode, upload, and record in the segment catalog.
pub(super) struct MemorySealJob {
    pub(super) pool: PostgresClientPool,
    pub(super) blob_store: Arc<dyn SegmentBlobStore>,
    pub(super) lease: ConstructionLease,
    pub(super) params: SealBatchParams,
    pub(super) blocks: Vec<SettledSegmentBlock>,
    pub(super) end_height: BlockHeight,
    pub(super) timers: ConstructionStageTimers,
}

/// Catalog position a completed memory seal advanced the builder to.
pub(super) struct MemorySealOutcome {
    pub(super) end_height: BlockHeight,
    pub(super) next_digest: CanonicalBlockFactsSequenceDigest,
}

impl MemorySealJob {
    /// Starts the seal on the runtime. The caller joins it before starting the next seal, so
    /// catalog rows commit in sequence-digest order.
    pub(super) fn spawn(self) -> InFlightSeal {
        InFlightSeal {
            handle: tokio::spawn(self.run()),
        }
    }

    async fn run(self) -> Result<MemorySealOutcome, PostgresStoreError> {
        let Self {
            pool,
            blob_store,
            lease,
            params,
            blocks,
            end_height,
            timers,
        } = self;
        let started_at = Instant::now();
        let (bundles, next_digest) = seal_settled_segments(params, blocks).await?;
        timers.seal_encode.record(started_at.elapsed());

        let started_at = Instant::now();
        upload_sealed_bundles(&blob_store, &bundles).await?;
        timers.blob_upload.record(started_at.elapsed());

        let started_at = Instant::now();
        let schema = pool.schema_name().to_owned();
        pool.with_write_transaction("committing memory-sealed baseline segments", move |txn| {
            Box::pin(async move {
                defer_construction_commit_flush(&txn).await?;
                verify_and_renew_fence_txn(&txn, &schema, &lease.owner_id, lease.term, lease.ttl)
                    .await?;
                insert_settled_segment_bundles(&txn, &schema, &bundles).await?;
                Ok((txn, ()))
            })
        })
        .await?;
        timers.catalog_commit.record(started_at.elapsed());
        Ok(MemorySealOutcome {
            end_height,
            next_digest,
        })
    }
}

/// A memory seal running on the runtime. Dropping it aborts the seal, as a crash would.
pub(super) struct InFlightSeal {
    handle: JoinHandle<Result<MemorySealOutcome, PostgresStoreError>>,
}

impl InFlightSeal {
    pub(super) fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }

    pub(super) async fn abort(mut self) {
        self.handle.abort();
        let _ = (&mut self.handle).await;
    }

    pub(super) async fn join(mut self) -> Result<MemorySealOutcome, PostgresStoreError> {
        (&mut self.handle)
            .await
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("memory seal task panicked or aborted: {err}"),
            })?
    }
}

impl Drop for InFlightSeal {
    fn drop(&mut self) {
        self.handle.abort();
    }
}
