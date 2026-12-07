//! Removals a mempool source reports while a snapshot loads.

use std::collections::HashMap;

use zinder_core::TransactionId;

/// Most reported removals a loading mempool snapshot keeps.
///
/// A removal past it still takes its transaction out of the snapshot, and a
/// live transaction it names gets an `Invalidated` event with reason `Unknown`.
pub(crate) const MAX_STAGED_MEMPOOL_REMOVALS: usize = 16_384;

/// The removals a loading snapshot keeps, at most one per transaction and
/// [`MAX_STAGED_MEMPOOL_REMOVALS`] in all.
#[derive(Debug)]
pub(crate) struct StagedMempoolRemovals<R> {
    removals: HashMap<TransactionId, R>,
    capped: bool,
}

impl<R> Default for StagedMempoolRemovals<R> {
    fn default() -> Self {
        Self {
            removals: HashMap::new(),
            capped: false,
        }
    }
}

impl<R> StagedMempoolRemovals<R> {
    /// Keeps a transaction's removal, replacing any earlier one.
    ///
    /// Once the snapshot keeps the most removals, it drops the removal of a
    /// transaction it does not already keep, and warns on the first drop.
    pub(crate) fn stage(&mut self, transaction_id: TransactionId, removal: R) {
        if self.removals.len() >= MAX_STAGED_MEMPOOL_REMOVALS
            && !self.removals.contains_key(&transaction_id)
        {
            if !self.capped {
                self.capped = true;
                tracing::warn!(
                    target: "zinder::ingest",
                    event = "mempool_staged_removals_capped",
                    limit = MAX_STAGED_MEMPOOL_REMOVALS,
                    "loading mempool snapshot keeps no more reported removals"
                );
            }
            return;
        }
        self.removals.insert(transaction_id, removal);
    }

    /// Removes and returns the transaction's kept removal.
    pub(crate) fn take(&mut self, transaction_id: &TransactionId) -> Option<R> {
        self.removals.remove(transaction_id)
    }

    /// Returns the kept removals in no particular order.
    pub(crate) fn into_removals(self) -> impl Iterator<Item = R> {
        self.removals.into_values()
    }

    #[cfg(test)]
    pub(crate) fn kept_count(&self) -> usize {
        self.removals.len()
    }
}
