//! FENCED wallet stores: complete through one authenticated settled prefix.

use std::{
    fs,
    path::{Path, PathBuf},
};

use zinder_core::Network;
use zinder_store::{
    BoundedRocksDbOpen, RocksDbOpenRole, RocksDbResourceBudget, open_bounded_rocksdb,
};
use zinder_wallet_projection::{
    WalletProjectionBuildState, WalletProjectionFencedEvidence, WalletSettledFence,
    WalletStoreControlRecord,
};

use crate::{
    RocksDbWalletError, WalletProjectionReplaySource,
    build::validate_wallet_settled_fence,
    store::{
        decode_only_control, require_exact_column_families, validate_resource_budget,
        wallet_column_family_descriptors,
    },
};

/// One wallet primary whose rows project a settled canonical prefix.
///
/// The rows cover every retained block through [`Self::fence`], and that fence
/// lies at or below a canonical settled tip, so no reorg can change them. The
/// store does not cover the canonical tip: READY, following, and query opens
/// refuse it with [`RocksDbWalletError::StoreFenced`], and this handle exposes
/// no query methods.
pub struct RocksDbWalletFencedStore {
    #[allow(
        dead_code,
        reason = "the open primary excludes every other writer while the caller holds the handle"
    )]
    bounded_open: BoundedRocksDbOpen,
    store_path: PathBuf,
    control: WalletStoreControlRecord,
    evidence: WalletProjectionFencedEvidence,
}

impl RocksDbWalletFencedStore {
    pub(crate) const fn from_published(
        bounded_open: BoundedRocksDbOpen,
        store_path: PathBuf,
        control: WalletStoreControlRecord,
        evidence: WalletProjectionFencedEvidence,
    ) -> Self {
        Self {
            bounded_open,
            store_path,
            control,
            evidence,
        }
    }

    /// Opens a FENCED store and verifies its recorded fence against `canonical_store`.
    ///
    /// The canonical store must still attest the exact block and sequence
    /// digest the wallet recorded at its fence height, derived from its
    /// persisted settled checkpoints. A canonical tip that advanced since the
    /// wallet was built passes. A rebuilt or replaced canonical history fails
    /// with [`RocksDbWalletError::SettledFenceMismatch`] and leaves the wallet
    /// unchanged. A BUILDING store fails with
    /// [`RocksDbWalletError::StoreNotReady`].
    pub fn open<Source>(
        path: impl AsRef<Path>,
        expected_network: Network,
        resource_budget: RocksDbResourceBudget,
        canonical_store: &Source,
    ) -> Result<Self, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
    {
        validate_resource_budget(resource_budget)?;
        let path = path.as_ref();
        let store_path =
            fs::canonicalize(path).map_err(|source| RocksDbWalletError::PathUnavailable {
                path: path.to_path_buf(),
                source,
            })?;
        require_exact_column_families(&store_path)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &store_path },
            resource_budget,
            wallet_column_family_descriptors,
        )
        .map_err(|source| RocksDbWalletError::rocksdb("fenced open", source))?;
        let control = decode_only_control(&bounded_open)?;
        if control.network != expected_network {
            return Err(RocksDbWalletError::NetworkMismatch {
                expected: expected_network,
                observed: control.network,
            });
        }
        let evidence = match &control.build_state {
            WalletProjectionBuildState::Fenced(evidence) => evidence.clone(),
            WalletProjectionBuildState::Ready(_) => {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "wallet store is READY, not FENCED; open it for following",
                });
            }
            WalletProjectionBuildState::Building(_) | _ => {
                return Err(RocksDbWalletError::StoreNotReady { path: store_path });
            }
        };
        validate_wallet_settled_fence(canonical_store, control.network, evidence.fence)?;
        Ok(Self {
            bounded_open,
            store_path,
            control,
            evidence,
        })
    }

    /// Returns the settled canonical prefix the rows project.
    #[must_use]
    pub const fn fence(&self) -> WalletSettledFence {
        self.evidence.fence
    }

    /// Returns the persisted FENCED evidence.
    #[must_use]
    pub const fn fenced_evidence(&self) -> &WalletProjectionFencedEvidence {
        &self.evidence
    }

    /// Returns the store's immutable network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.control.network
    }

    /// Returns the reorg depth the store retains undo for once it becomes READY.
    #[must_use]
    pub const fn supported_reorg_depth(&self) -> u32 {
        self.control.supported_reorg_depth
    }

    /// Returns the canonical path of the store.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.store_path
    }
}
