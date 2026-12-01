//! Optional observation of wallet build progress.

use zinder_rocksdb_bulk_load::BulkLoadProgress;

/// Rows a hot loop processes between two progress records.
pub(crate) const PROGRESS_RECORD_INTERVAL: u64 = 1_024;

/// Monotonic count of work units the running build step has finished.
///
/// Only a change in the count matters; its value has no meaning.
pub(crate) struct BuildProgress<'a> {
    cancelled: &'a (dyn Fn() -> bool + Sync),
    #[cfg(test)]
    on_record: Option<Box<dyn Fn(ProgressSource) + Sync>>,
}

/// Which code recorded a unit of progress, for tests that pace a build.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProgressSource {
    /// The wallet build recorded a scanned block, written rows, or ingested files.
    Build,
    /// A sort reported records it wrote to a run: a spill while records
    /// arrived, its final flush, or a merge pass.
    BulkLoad,
}

impl<'a> BuildProgress<'a> {
    pub(crate) const fn new(cancelled: &'a (dyn Fn() -> bool + Sync)) -> Self {
        Self {
            cancelled,
            #[cfg(test)]
            on_record: None,
        }
    }

    /// Calls `on_record` after each record, so a test can move a controlled
    /// clock in step with the work the build finishes.
    #[cfg(test)]
    pub(crate) fn observed_by(on_record: impl Fn(ProgressSource) + Sync + 'static) -> Self {
        Self {
            cancelled: &|| false,
            on_record: Some(Box::new(on_record)),
        }
    }

    #[cfg(test)]
    fn notify(&self, source: ProgressSource) {
        if let Some(on_record) = &self.on_record {
            on_record(source);
        }
    }
}

impl BulkLoadProgress for BuildProgress<'_> {
    fn records_written(&self, _records: u64) {
        #[cfg(test)]
        self.notify(ProgressSource::BulkLoad);
    }
}

/// Progress sink for a sort with no observer.
struct Unsupervised;

impl BulkLoadProgress for Unsupervised {
    fn records_written(&self, _records: u64) {}
}

/// Records one finished work unit when a build observes this step.
pub(crate) fn record_progress(progress: Option<&BuildProgress<'_>>) {
    #[cfg(test)]
    if let Some(progress) = progress {
        progress.notify(ProgressSource::Build);
    }
    #[cfg(not(test))]
    let _ = progress;
}

/// Records progress once every [`PROGRESS_RECORD_INTERVAL`] rows of a scan.
pub(crate) fn record_progress_every_interval(progress: Option<&BuildProgress<'_>>, row_count: u64) {
    if row_count.is_multiple_of(PROGRESS_RECORD_INTERVAL) {
        record_progress(progress);
    }
}

/// Returns where a sort reports the records it writes.
pub(crate) fn bulk_load_progress<'a>(
    progress: Option<&'a BuildProgress<'_>>,
) -> &'a dyn BulkLoadProgress {
    match progress {
        Some(progress) => progress,
        None => &Unsupervised,
    }
}

/// Stops a build before it makes further progress toward publication.
pub(crate) fn check_build_cancelled(
    progress: Option<&BuildProgress<'_>>,
) -> Result<(), crate::RocksDbWalletError> {
    if progress.is_some_and(|observer| (observer.cancelled)()) {
        return Err(crate::RocksDbWalletError::ProjectionBuildCancelled);
    }
    Ok(())
}
