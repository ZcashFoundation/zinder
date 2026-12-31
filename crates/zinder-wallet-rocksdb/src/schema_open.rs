//! Schema admission on the wallet `RocksDB` opens and builds.
//!
//! The header file says whether a wallet's build is finished. A build records
//! an unfinished header before `RocksDB` creates a file, and the finished one
//! only once the READY publication is durable, so a wallet whose header is
//! unfinished holds nothing to keep, whatever its control record says.

use std::path::Path;

use zinder_core::Network;
use zinder_store::{
    header_admission::{HeaderAdmission, HeaderAdmissionError, OpenedSchemaCheck},
    schema_admission::{
        AdmissionRole, AdmittedSchema, Disposition, ReasonCode, RebuildCause, RefusalReason,
        SchemaWork, StoreHeader,
    },
    store_header_file::{self, Rebuild},
};

use crate::{RocksDbWalletError, RocksDbWalletStore};

fn admission(network: Network) -> HeaderAdmission {
    HeaderAdmission::new(RocksDbWalletStore::schema_support(), network)
}

/// Admits the finished wallet at `path` without opening its database.
///
/// A build that is unfinished, or that a reader has to wait for, is
/// [`RocksDbWalletError::StoreNotReady`]. A finished wallet that a schema
/// step has to upgrade first is [`RocksDbWalletError::SchemaStepPending`].
pub(crate) fn admit(
    path: &Path,
    network: Network,
    role: AdmissionRole,
) -> Result<AdmittedSchema, RocksDbWalletError> {
    admission(network)
        .admit(path, role)
        .map_err(|error| wallet_error(error, network))
}

/// Reads the header file again for a handle admitted with `admitted`.
pub(crate) fn recheck(
    path: &Path,
    network: Network,
    admitted: AdmittedSchema,
    check: OpenedSchemaCheck,
) -> Result<(), RocksDbWalletError> {
    admission(network)
        .recheck(path, admitted, check)
        .map_err(|error| wallet_error(error, network))
}

/// Returns the header of the unfinished build at `path`.
///
/// A finished wallet, and anything this binary does not own, is an error.
pub(crate) fn unfinished_header(
    path: &Path,
    network: Network,
) -> Result<StoreHeader, RocksDbWalletError> {
    admission(network)
        .unfinished_header(path)
        .map_err(|error| wallet_error(error, network))
}

/// Returns the header a fresh build at the empty location `path` records.
pub(crate) fn fresh_header(
    path: &Path,
    network: Network,
) -> Result<StoreHeader, RocksDbWalletError> {
    admission(network)
        .fresh_header(path)
        .map_err(|error| wallet_error(error, network))
}

/// Durably records `header` in the wallet directory `path`.
pub(crate) fn record_header(
    path: &Path,
    header: StoreHeader,
    rebuild: Rebuild,
) -> Result<(), RocksDbWalletError> {
    store_header_file::replace(path, header, rebuild, None)
        .map_err(|error| HeaderAdmissionError::from(error).into())
}

/// Returns whether `error` refuses a non-empty location that holds no store
/// header, such as a freshly formatted volume with only `lost+found`.
pub(crate) fn is_unrecognized_location(error: &RocksDbWalletError) -> bool {
    let RocksDbWalletError::SchemaAdmission(HeaderAdmissionError::NotAdmitted {
        disposition, ..
    }) = error
    else {
        return false;
    };
    matches!(
        **disposition,
        Disposition::Refuse(RefusalReason::RebuildRequired {
            cause: RebuildCause::Unrecognized,
        })
    )
}

fn wallet_error(error: HeaderAdmissionError, expected: Network) -> RocksDbWalletError {
    let HeaderAdmissionError::NotAdmitted { path, disposition } = error else {
        return error.into();
    };
    // A finished wallet that a step upgrades is never reported as not READY,
    // because the projector rebuilds a wallet that is not READY.
    let step = if let Disposition::Wait(
        code @ (ReasonCode::MigrationRequired | ReasonCode::MigrationInProgress),
    ) = &*disposition
    {
        Some(*code)
    } else if let Disposition::Perform(work @ SchemaWork::Upgrade(_)) = &*disposition {
        Some(work.code())
    } else {
        None
    };
    if let Some(code) = step {
        return RocksDbWalletError::SchemaStepPending { path, code };
    }
    // A writer is asked for the canonical store before it builds, and every
    // other role waits for it to.
    if matches!(
        *disposition,
        Disposition::Wait(_)
            | Disposition::CheckInputs(_)
            | Disposition::Perform(SchemaWork::RebuildDerived(_))
    ) {
        return RocksDbWalletError::StoreNotReady { path };
    }
    if let Disposition::Refuse(RefusalReason::ChainEpochNetworkMismatch { found }) = *disposition {
        return RocksDbWalletError::NetworkMismatch {
            expected,
            observed: found,
        };
    }
    HeaderAdmissionError::NotAdmitted { path, disposition }.into()
}
