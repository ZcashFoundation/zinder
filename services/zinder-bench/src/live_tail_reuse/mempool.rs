//! Empty mempool surface and tip-change signal for compatibility readers.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::watch;
use zinder_compat_lightwalletd::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup, SharedMempoolSurface, SharedTipChangeWatcher, WatchTipChangeWatcher,
};
use zinder_core::{ChainEpochId, TransactionId};
use zinder_store::StreamCursorTokenV1;

/// Mempool that never holds a transaction, so range probes run without mempool traffic.
pub(super) struct EmptyMempoolSurface {
    chain_epoch_id: ChainEpochId,
}

impl EmptyMempoolSurface {
    /// Creates an empty mempool anchored at `chain_epoch_id`.
    pub(super) fn shared(chain_epoch_id: ChainEpochId) -> SharedMempoolSurface {
        Arc::new(Self { chain_epoch_id })
    }
}

/// Builds a [`WatchTipChangeWatcher`] and its driving sender.
pub(super) fn create_tip_watcher(
    initial_epoch_id: ChainEpochId,
) -> (watch::Sender<u64>, SharedTipChangeWatcher) {
    let (sender, receiver) = watch::channel(initial_epoch_id.value());
    (sender, Arc::new(WatchTipChangeWatcher::new(receiver)))
}

#[async_trait]
impl MempoolSurface for EmptyMempoolSurface {
    async fn mempool_snapshot_page(
        &self,
        _max_entries: u32,
        _from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        Ok(MempoolSnapshotPage {
            chain_epoch_id: self.chain_epoch_id,
            events_resume_cursor: None,
            entries: Vec::new(),
            next_cursor: None,
        })
    }

    async fn mempool_events(
        &self,
        _from_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        Ok(Box::pin(tokio_stream::empty()))
    }

    async fn mempool_transaction(
        &self,
        _transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        Ok(MempoolTransactionLookup::Absent {
            chain_epoch_id: self.chain_epoch_id,
        })
    }
}
