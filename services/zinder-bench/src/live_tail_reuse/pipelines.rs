//! Scratch paths, projector application, and follow configuration for the
//! live-tail reuse trial.

use std::{
    fs,
    num::NonZeroU64,
    path::{Path, PathBuf},
    time::Duration,
};

use tempfile::TempDir;
use zinder_core::{BlockHeight, BlockId};
use zinder_ingest::{
    CanonicalFollowConfig, DEFAULT_MAX_REPLACEMENT_BYTES, DEFAULT_TIP_FOLLOW_LAG_THRESHOLD_BLOCKS,
};
use zinder_store::{CanonicalRetainedEvent, RocksDbCanonicalSecondary};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{
    MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, RocksDbWalletFollowingStore,
};

use super::chain_fixture::{TemplateStores, create_scratch_tempdir};
use crate::BenchError;

/// On-disk scratch directories for one trial.
pub(super) struct TrialPaths {
    pub(super) _root: TempDir,
    pub(super) canonical_dir: PathBuf,
    pub(super) wallet_dir: PathBuf,
    pub(super) canonical_sec_dirs: Vec<PathBuf>,
    pub(super) wallet_sec_dirs: Vec<PathBuf>,
    pub(super) projector_sec_dir: PathBuf,
}

impl TrialPaths {
    pub(super) fn prepare(
        template: &TemplateStores,
        scratch_dir: Option<&Path>,
        label: &str,
    ) -> Result<Self, BenchError> {
        let root = create_scratch_tempdir(scratch_dir, label)?;
        let canonical_dir = root.path().join("canonical");
        let wallet_dir = root.path().join("wallet");

        template.clone_to(&canonical_dir, &wallet_dir)?;

        let mut canonical_sec_dirs = Vec::with_capacity(4);
        let mut wallet_sec_dirs = Vec::with_capacity(4);
        for index in 0..4 {
            let can_sec = root.path().join(format!("reader-can-sec-{index}"));
            let wal_sec = root.path().join(format!("reader-wal-sec-{index}"));
            fs::create_dir_all(&can_sec).map_err(|source| BenchError::io(&can_sec, source))?;
            fs::create_dir_all(&wal_sec).map_err(|source| BenchError::io(&wal_sec, source))?;
            canonical_sec_dirs.push(can_sec);
            wallet_sec_dirs.push(wal_sec);
        }
        let projector_sec_dir = root.path().join("projector-sec");
        fs::create_dir_all(&projector_sec_dir)
            .map_err(|source| BenchError::io(&projector_sec_dir, source))?;

        Ok(Self {
            _root: root,
            canonical_dir,
            wallet_dir,
            canonical_sec_dirs,
            wallet_sec_dirs,
            projector_sec_dir,
        })
    }
}

pub(super) fn apply_projector_event(
    secondary: &RocksDbCanonicalSecondary,
    wallet: &mut RocksDbWalletFollowingStore,
    event: CanonicalRetainedEvent,
    settled_tip: BlockId,
) -> Result<(), BenchError> {
    let current_source =
        WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    let replay_rows = secondary.scan_canonical_replay_range(event.committed_range())?;
    let max_bytes =
        NonZeroU64::new(MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES).unwrap_or(NonZeroU64::MIN);
    wallet.apply_canonical_event_range(
        current_source,
        event,
        event.resulting_fence(),
        settled_tip,
        max_bytes,
        replay_rows,
    )?;
    Ok(())
}

pub(super) fn follow_config_for(target_height: BlockHeight) -> CanonicalFollowConfig {
    CanonicalFollowConfig {
        request_timeout: Duration::from_secs(10),
        poll_interval: Duration::ZERO,
        lag_threshold_blocks: DEFAULT_TIP_FOLLOW_LAG_THRESHOLD_BLOCKS,
        target_height: Some(target_height),
        event_retention_window: None,
        event_retention_check_interval: Duration::from_secs(60),
        mempool_ready_gate: None,
        max_replacement_bytes: DEFAULT_MAX_REPLACEMENT_BYTES,
        node_failover: None,
        retained_history_check_interval: None,
    }
}
