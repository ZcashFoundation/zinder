//! What the background passes over the canonical store share: opening their
//! own canonical secondary once a store is published, and recording their
//! progress in a file beside the store.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tokio_util::sync::CancellationToken;
use zinder_core::NetworkUpgradeActivations;
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements, RawBlobRetention,
    RocksDbCanonicalSecondary, RocksDbOpenResources, RocksDbResourceBudget,
    RocksDbTreeStateVerifier,
};

use crate::runtime_config::{sleep_or_cancel, wait_for_work_or_cancelled};

/// How often a pass reopens its canonical secondary when no store is
/// published yet.
const OPEN_RETRY_INTERVAL: Duration = Duration::from_secs(10);

/// The canonical secondary one background pass reads through.
pub(crate) struct BackgroundSecondary<'pass> {
    pub(crate) canonical_primary_path: &'pass Path,
    pub(crate) secondary_path: &'pass Path,
    pub(crate) network_upgrade_activations: &'pass Arc<NetworkUpgradeActivations>,
    pub(crate) raw_blob_retention: RawBlobRetention,
    pub(crate) reorg_policy: CanonicalReorgPolicy,
    pub(crate) resource_budget: RocksDbResourceBudget,
}

/// A canonical secondary handle a background pass reads through.
pub(crate) trait BackgroundSecondaryHandle: Sized + Send + 'static {
    /// Opens the handle as `RocksDbCanonicalSecondary::open_ready` does.
    fn open_ready(opening: &SecondaryOpening) -> Result<Self, CanonicalStoreError>;
}

impl BackgroundSecondaryHandle for RocksDbCanonicalSecondary {
    fn open_ready(opening: &SecondaryOpening) -> Result<Self, CanonicalStoreError> {
        opening.open_canonical_secondary(RocksDbOpenResources::from)
    }
}

impl BackgroundSecondaryHandle for RocksDbTreeStateVerifier {
    fn open_ready(opening: &SecondaryOpening) -> Result<Self, CanonicalStoreError> {
        Self::open_ready(
            &opening.primary_path,
            &opening.secondary_path,
            &opening.activations,
            opening.raw_blob_retention,
            opening.reorg_policy,
            opening.resource_budget,
        )
    }
}

/// What one open of a background secondary needs, owned so it can move to a
/// blocking thread and reopen on demand after idle releases.
#[derive(Clone)]
pub(crate) struct SecondaryOpening {
    primary_path: PathBuf,
    secondary_path: PathBuf,
    activations: Arc<NetworkUpgradeActivations>,
    raw_blob_retention: RawBlobRetention,
    reorg_policy: CanonicalReorgPolicy,
    resource_budget: RocksDbResourceBudget,
}

impl SecondaryOpening {
    pub(crate) fn open_ready<Handle: BackgroundSecondaryHandle>(
        &self,
    ) -> Result<Handle, CanonicalStoreError> {
        Handle::open_ready(self)
    }

    pub(crate) fn open_canonical_secondary(
        &self,
        resources: fn(RocksDbResourceBudget) -> RocksDbOpenResources,
    ) -> Result<RocksDbCanonicalSecondary, CanonicalStoreError> {
        RocksDbCanonicalSecondary::open_ready(
            &self.primary_path,
            &self.secondary_path,
            &self.activations,
            CanonicalStoreRequirements::for_blob_retention(self.raw_blob_retention),
            self.reorg_policy,
            resources(self.resource_budget),
        )
    }
}

impl BackgroundSecondary<'_> {
    pub(crate) fn secondary_opening(&self) -> SecondaryOpening {
        SecondaryOpening {
            primary_path: self.canonical_primary_path.to_path_buf(),
            secondary_path: self.secondary_path.to_path_buf(),
            activations: Arc::clone(self.network_upgrade_activations),
            raw_blob_retention: self.raw_blob_retention,
            reorg_policy: self.reorg_policy,
            resource_budget: self.resource_budget,
        }
    }

    /// Opens the secondary once a READY store is published, retrying while
    /// none is, or returns `None` once `cancel` fires.
    ///
    /// Opening catches the secondary up and admits the store, which reads
    /// retained history, so each attempt runs off the async workers live
    /// ingest uses and waits for its pass to have work first. The first
    /// failed attempt logs `unavailable_event`.
    pub(crate) async fn open_when_published<Handle: BackgroundSecondaryHandle>(
        &self,
        has_work: impl Fn() -> bool + Send + Sync,
        cancel: &CancellationToken,
        unavailable_event: &'static str,
    ) -> Option<Handle> {
        let mut waiting_logged = false;
        loop {
            if wait_for_work_or_cancelled(&has_work, cancel).await {
                return None;
            }
            if cancel.is_cancelled() {
                return None;
            }
            match self.open().await {
                Ok(secondary) => return Some(secondary),
                Err(error) if !waiting_logged => {
                    waiting_logged = true;
                    tracing::info!(
                        target: "zinder::ingest",
                        event = unavailable_event,
                        error = %error,
                        retry_interval_seconds = OPEN_RETRY_INTERVAL.as_secs(),
                        "waiting for a published canonical store before starting a background pass"
                    );
                }
                Err(_) => {}
            }
            if sleep_or_cancel(OPEN_RETRY_INTERVAL, cancel).await {
                return None;
            }
        }
    }

    async fn open<Handle: BackgroundSecondaryHandle>(&self) -> Result<Handle, String> {
        let opening = self.secondary_opening();
        tokio::task::spawn_blocking(move || {
            Handle::open_ready(&opening).map_err(|error| error.to_string())
        })
        .await
        .unwrap_or_else(|error| Err(error.to_string()))
    }
}

/// Replaces the progress file at `path` atomically with `record`.
///
/// The record is synced before it replaces the file, and the directory after,
/// so a crash leaves either the previous record or this one.
pub(crate) fn write_progress_record(
    path: &Path,
    record: &impl serde::Serialize,
) -> std::io::Result<()> {
    use std::io::Write as _;
    let encoded = serde_json::to_vec(record).map_err(std::io::Error::other)?;
    let staged: PathBuf = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&staged)?;
    file.write_all(&encoded)?;
    file.sync_all()?;
    std::fs::rename(&staged, path)?;
    if let Some(directory) = path.parent() {
        std::fs::File::open(directory)?.sync_all()?;
    }
    Ok(())
}
