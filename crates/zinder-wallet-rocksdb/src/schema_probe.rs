//! Read-only schema admission inspection for the wallet `RocksDB` store.
//!
//! The wallet store keeps the shared frozen header, journal, and derived
//! readiness keys in its `default` family, which
//! [`observe_rocksdb_schema`] reads for every layout. This module adds what
//! only the wallet layout knows: how a 0.x wallet store is positively
//! recognized, and, once a decision admits a store, its column-family
//! inventory. It never decodes the 0.x `store_control` record past the prefix
//! every 0.x schema shares, never reads a row family, and never compares the
//! store with a canonical store.

use std::path::Path;

use rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME;
use zinder_core::Network;
use zinder_store::{
    rocksdb_schema_probe::{
        ProbeRecord, ProbeScan, ProbeScanBounds, RocksDbSchemaLayout, RocksDbSchemaProbe,
        RocksDbSchemaProbeError, observe_rocksdb_schema, rocksdb_column_families,
    },
    schema_admission::{
        AdmittedSchema, SchemaSupport, SchemaVersion, StoreEngine, StoreIdentity, StoreObservation,
    },
};
use zinder_wallet_projection::{WALLET_PROJECTION_STORE_IDENTITY, WALLET_STORE_CONTROL_KEY};

use crate::{
    RocksDbWalletError, RocksDbWalletStore,
    store::{
        REORG_UNDO_COLUMN_FAMILY, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
        TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
        WALLET_DATA_COLUMN_FAMILIES,
    },
};

const WALLET_LAYOUT: RocksDbSchemaLayout = RocksDbSchemaLayout {
    identity: StoreIdentity::Wallet,
    pre_baseline_families: &PRE_BASELINE_WALLET_FAMILIES,
    pre_baseline_reads: &[],
    recognize_pre_baseline: wallet_pre_baseline,
};

/// The data families every 0.x wallet schema created, from schema 1 on.
pub(crate) const PRE_BASELINE_WALLET_FAMILIES: [&str; 4] = [
    TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
    TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
    TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
    REORG_UNDO_COLUMN_FAMILY,
];

/// The prefix every 0.x wallet control record starts with.
///
/// It is the identity, a big-endian u16 schema, a big-endian u16 value
/// encoding version, and a big-endian u32 network identifier. Every later
/// field changed across 0.x schemas, so nothing past it is read.
const PRE_BASELINE_CONTROL_PREFIX_LENGTH: usize =
    WALLET_PROJECTION_STORE_IDENTITY.len() + 2 + 2 + 4;

/// A 0.x wallet's `default` family holds only its control record, so the
/// probe visits at most one key there, no longer than any Zinder key.
const PRE_BASELINE_DEFAULT_SCAN: ProbeScanBounds = ProbeScanBounds {
    entries: 1,
    key_bytes: 64,
    value_bytes: usize::MAX,
    total_bytes: usize::MAX,
};

/// The column families a wallet binary opens on a store its schema admits.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletSchemaInventory {
    column_families: Vec<String>,
    preserved: Vec<String>,
}

impl WalletSchemaInventory {
    /// Returns every column family to open, sorted.
    #[must_use]
    pub fn column_families(&self) -> &[String] {
        &self.column_families
    }

    /// Returns the families a newer admitted schema added, sorted. A writer
    /// opens and keeps them without reading or changing them.
    #[must_use]
    pub fn preserved(&self) -> &[String] {
        &self.preserved
    }
}

impl RocksDbWalletStore {
    /// Returns the wallet `RocksDB` schema this binary supports: the 1.x
    /// baseline. A derived store declares no upgrade steps.
    #[must_use]
    pub const fn schema_support() -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Wallet)
    }

    /// Observes the wallet store at `path` for schema admission without
    /// changing it.
    ///
    /// Locations, headers, journals, and the readiness of a `wallet` header
    /// classify exactly as [`observe_rocksdb_schema`] describes; the 0.x
    /// `store_control` record is never the readiness of a header-bearing
    /// store. With no header, journal, or readiness record, the store is
    /// [`PreBaseline`](zinder_store::schema_admission::StoreContents::PreBaseline)
    /// only when it holds every data family that all 0.x wallet schemas
    /// created, its `default` family holds nothing but `store_control`, and
    /// that record starts with the `wallet` identity, a nonzero big-endian
    /// schema, a nonzero value encoding version, and a known network,
    /// whether it was building or READY, including schema 1. Every other
    /// store is unrecognized.
    ///
    /// # Errors
    ///
    /// Returns a [`RocksDbSchemaProbeError`] when the location or the store
    /// cannot be read, and outside Unix for a directory whose `CURRENT` is a
    /// regular file, as [`observe_rocksdb_schema`] describes. It is never an
    /// observation;
    /// [`RocksDbSchemaProbeError::is_transient_read_failure`] tells the
    /// caller whether a bounded retry can help.
    ///
    /// # Callers
    ///
    /// This forwards to [`observe_rocksdb_schema`], a raw probe, and its
    /// caller rules apply unchanged: call it only on a trusted configured
    /// store while opening it, or inside a resource-confined process. The
    /// workspace `clippy.toml` disallows every direct call.
    #[expect(
        clippy::disallowed_methods,
        reason = "forwards to the raw shared observation with the wallet layout; this method is disallowed in turn, so its own callers meet the trust or confinement condition"
    )]
    pub fn observe_schema(
        path: impl AsRef<Path>,
    ) -> Result<StoreObservation, RocksDbSchemaProbeError> {
        observe_rocksdb_schema(path.as_ref(), &WALLET_LAYOUT)
    }

    /// Checks the column-family inventory of a wallet store whose schema
    /// `admitted` opens, before any row is decoded.
    ///
    /// Every family of the binary's schema must exist. A family the binary
    /// does not know is refused unless the store's schema is newer than the
    /// binary's, in which case the admitted floor promises it is safe to
    /// keep, and it is preserved.
    ///
    /// `admitted` binds the engine, the header, and the binary schema, not a
    /// location: the caller passes the path of the same store whose
    /// observation the admission came from.
    ///
    /// # Errors
    ///
    /// Returns [`RocksDbWalletError::SchemaAdmission`] when `admitted` is not
    /// a `RocksDB` wallet admission for [`Self::schema_support`], which is
    /// refused before the location is read, including one another engine's
    /// assessment granted for the same identity and schema, a required family
    /// is missing, or an unknown family appears at the binary's own schema, and
    /// [`RocksDbWalletError::SchemaProbe`] when the families cannot be listed
    /// or exceed the probe's bounds, when `CURRENT` or its manifest is not
    /// a regular file, which [`rocksdb_column_families`] checks before
    /// `RocksDB` lists anything, and outside Unix for any `CURRENT` that
    /// resolves to an existing entry, a directory included.
    ///
    /// # Callers
    ///
    /// The families are listed through [`rocksdb_column_families`], whose
    /// memory follows the manifest's size, so [`observe_rocksdb_schema`]'s
    /// caller rules apply: pass the location the admission's observation
    /// came from, of a trusted configured store while opening it, or call
    /// this inside a resource-confined process that covers the listing. The
    /// workspace `clippy.toml` disallows every direct call.
    #[expect(
        clippy::disallowed_methods,
        reason = "lists the admitted store's families through the shared listing; this method is disallowed in turn, so its own callers meet the trust or confinement condition"
    )]
    pub fn admitted_inventory(
        path: impl AsRef<Path>,
        admitted: AdmittedSchema,
    ) -> Result<WalletSchemaInventory, RocksDbWalletError> {
        if admitted.engine() != StoreEngine::RocksDb
            || admitted.store().identity() != StoreIdentity::Wallet
            || admitted.binary_schema() != SchemaVersion::BASELINE
        {
            return Err(RocksDbWalletError::SchemaAdmission {
                reason: format!(
                    "no wallet RocksDB inventory for a {:?} admission at binary schema {} of a {} store",
                    admitted.engine(),
                    admitted.binary_schema(),
                    admitted.store().identity().as_str()
                ),
            });
        }
        let column_families = rocksdb_column_families(path.as_ref())?;
        let required = || {
            WALLET_DATA_COLUMN_FAMILIES
                .into_iter()
                .map(|(family, _)| family)
                .chain([DEFAULT_COLUMN_FAMILY_NAME])
        };
        let missing: Vec<&str> = required()
            .filter(|family| !column_families.iter().any(|found| found == family))
            .collect();
        if !missing.is_empty() {
            return Err(RocksDbWalletError::SchemaAdmission {
                reason: format!("admitted wallet store lacks column families {missing:?}"),
            });
        }
        let preserved: Vec<String> = column_families
            .iter()
            .filter(|found| !required().any(|family| family == found.as_str()))
            .cloned()
            .collect();
        if !preserved.is_empty() && !admitted.has_newer_additions() {
            return Err(RocksDbWalletError::SchemaAdmission {
                reason: format!(
                    "wallet schema {} holds unknown column families {preserved:?}",
                    admitted.store().schema()
                ),
            });
        }
        Ok(WalletSchemaInventory {
            column_families,
            preserved,
        })
    }
}

fn wallet_pre_baseline(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
    let mut only_control = true;
    let scan = probe.scan_prefix(
        DEFAULT_COLUMN_FAMILY_NAME,
        b"",
        PRE_BASELINE_DEFAULT_SCAN,
        |key, _| only_control &= key == WALLET_STORE_CONTROL_KEY,
    )?;
    if scan != (ProbeScan::Complete { entries: 1 }) || !only_control {
        return Ok(false);
    }
    let control = probe.read(
        DEFAULT_COLUMN_FAMILY_NAME,
        WALLET_STORE_CONTROL_KEY,
        usize::MAX,
        |control| {
            control
                .get(..PRE_BASELINE_CONTROL_PREFIX_LENGTH)
                .is_some_and(is_pre_baseline_control_prefix)
        },
    )?;
    Ok(matches!(control, ProbeRecord::Inspected(true)))
}

/// Whether `prefix` is the start of a 0.x wallet control record. No Zinder
/// release wrote schema or value encoding version zero, and every release
/// recorded a network it supports.
fn is_pre_baseline_control_prefix(prefix: &[u8]) -> bool {
    let Some(rest) = prefix.strip_prefix(WALLET_PROJECTION_STORE_IDENTITY) else {
        return false;
    };
    let Some((schema, rest)) = rest.split_first_chunk::<2>() else {
        return false;
    };
    let Some((value_encoding, rest)) = rest.split_first_chunk::<2>() else {
        return false;
    };
    let Some(network) = rest.first_chunk::<4>() else {
        return false;
    };
    u16::from_be_bytes(*schema) != 0
        && u16::from_be_bytes(*value_encoding) != 0
        && Network::from_id(u32::from_be_bytes(*network)).is_some()
}
