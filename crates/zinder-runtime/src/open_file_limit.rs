//! The process limit on open files, raised once at startup.

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use serde::Deserialize;
use zinder_core::Network;

use crate::{MergedConfig, NetworkSection, StorageEngine, StorageSection};

/// The soft limit every deployment manifest under `deploy/` sets.
const TARGET_OPEN_FILES: u64 = 65_536;

/// Largest soft limit macOS accepts whatever the kernel's per-process limit.
const MACOS_OPEN_FILES: u64 = 10_240;

/// Open files that a role over a synced public-network `RocksDB` store can need.
///
/// A wallet reader needs the most. On Mainnet it can hold about 2,800 segment
/// files and 4 secondary generations of about 250 canonical and up to 1,024
/// wallet table files each. The rest leaves room for client connections.
const PUBLIC_NETWORK_OPEN_FILES: u64 = 10_240;

/// Raises this process's soft open-file limit to 65,536, or to the hard limit
/// when that is lower.
///
/// Never lowers the limit. Child processes started afterwards inherit it. A
/// failure leaves the limit unchanged, and store-opening roles then log a
/// warning at startup if the limit is too low for a public-network store.
pub fn raise_open_file_limit() {
    let limit = getrlimit(Resource::Nofile);
    let Some(target) = raised_soft_limit(limit, TARGET_OPEN_FILES) else {
        return;
    };
    if set_soft_limit(limit, target).is_err()
        && cfg!(target_os = "macos")
        && let Some(fallback) = raised_soft_limit(limit, MACOS_OPEN_FILES)
    {
        let _ = set_soft_limit(limit, fallback);
    }
}

/// The soft limit to set, or `None` when `limit` already allows it.
fn raised_soft_limit(limit: Rlimit, wanted: u64) -> Option<u64> {
    let target = limit.maximum.map_or(wanted, |hard| hard.min(wanted));
    (target > limit.current?).then_some(target)
}

fn set_soft_limit(limit: Rlimit, soft: u64) -> rustix::io::Result<()> {
    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(soft),
            maximum: limit.maximum,
        },
    )
}

/// The settings that decide how many files a role holds open.
#[derive(Default, Deserialize)]
#[serde(default)]
struct StoreSettings {
    network: NetworkSection,
    storage: StorageSection,
}

/// Warns when the open-file limit is too low for the store `merged` selects.
///
/// This cannot refuse to start: a store built from a recent checkpoint has few
/// segment files and works under a low limit.
pub(crate) fn warn_if_open_file_limit_is_low(merged: &MergedConfig) {
    // The role's own configuration loader reports settings that do not parse.
    let Ok(settings) = merged.deserialize::<StoreSettings>() else {
        return;
    };
    let limit = getrlimit(Resource::Nofile);
    if let Some(open_files) = insufficient_soft_limit(limit, settings) {
        tracing::warn!(
            target: "zinder::runtime",
            event = "open_file_limit_low",
            open_file_limit = open_files,
            required_open_files = PUBLIC_NETWORK_OPEN_FILES,
            "the open-file limit is {open_files}, but a synced Mainnet or Testnet store can need \
             {PUBLIC_NETWORK_OPEN_FILES}; Zinder can stop with `Too many open files`. Raise the \
             hard open-file limit to {TARGET_OPEN_FILES} and restart"
        );
    }
}

/// The soft limit, when it is below what the selected store can need.
fn insufficient_soft_limit(limit: Rlimit, settings: StoreSettings) -> Option<u64> {
    let opens_public_store = !settings.storage.is_empty()
        && settings.storage.engine.unwrap_or_default() == StorageEngine::Rocksdb
        && settings
            .network
            .resolve()
            .is_ok_and(|network| network != Network::ZcashRegtest);
    limit
        .current
        .filter(|open_files| opens_public_store && *open_files < PUBLIC_NETWORK_OPEN_FILES)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    const fn limit(current: Option<u64>, maximum: Option<u64>) -> Rlimit {
        Rlimit { current, maximum }
    }

    #[test]
    fn the_soft_limit_rises_to_the_target_or_the_hard_limit_and_never_falls() {
        let raised = |current, maximum| raised_soft_limit(limit(current, maximum), 65_536);

        assert_eq!(raised(Some(1_024), Some(524_288)), Some(65_536));
        assert_eq!(raised(Some(1_024), None), Some(65_536));
        assert_eq!(raised(Some(1_024), Some(4_096)), Some(4_096));
        assert_eq!(raised(Some(1_024), Some(1_024)), None);
        assert_eq!(raised(Some(65_536), Some(524_288)), None);
        assert_eq!(raised(Some(100_000), Some(524_288)), None);
        assert_eq!(raised(None, None), None);
    }

    #[test]
    fn only_a_low_limit_over_a_public_network_rocksdb_store_is_insufficient() {
        let settings = |network, engine| StoreSettings {
            network: NetworkSection::from_network(network),
            storage: StorageSection {
                data_dir: Some(PathBuf::from("/data")),
                engine,
                ..StorageSection::default()
            },
        };
        let low = limit(Some(1_024), Some(1_024));

        assert_eq!(
            insufficient_soft_limit(low, settings(Network::ZcashMainnet, None)),
            Some(1_024)
        );
        assert_eq!(
            insufficient_soft_limit(low, settings(Network::ZcashTestnet, None)),
            Some(1_024)
        );
        assert_eq!(
            insufficient_soft_limit(low, settings(Network::ZcashRegtest, None)),
            None
        );
        let postgres = settings(Network::ZcashMainnet, Some(StorageEngine::Postgres));
        assert_eq!(insufficient_soft_limit(low, postgres), None);
        let storeless = StoreSettings {
            network: NetworkSection::from_network(Network::ZcashMainnet),
            storage: StorageSection::default(),
        };
        assert_eq!(insufficient_soft_limit(low, storeless), None);
        for enough in [Some(PUBLIC_NETWORK_OPEN_FILES), None] {
            assert_eq!(
                insufficient_soft_limit(limit(enough, None), settings(Network::ZcashMainnet, None)),
                None
            );
        }
    }
}
