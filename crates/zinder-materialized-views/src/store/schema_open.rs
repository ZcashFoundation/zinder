//! Schema admission on the view store's `RocksDB` opens.
//!
//! The header file says whether the store exists and whether this binary may
//! open it. What each view covers is recorded per consumer, never in the
//! header.

use std::path::Path;

use zinder_core::Network;
use zinder_store::{
    header_admission::{HeaderAdmission, HeaderAdmissionError, OpenedSchemaCheck},
    schema_admission::{AdmissionRole, AdmittedSchema, Disposition, SchemaWork, StoreHeader},
    store_header_file::{self, Rebuild},
};

use super::MaterializedViewStore;
use crate::error::MaterializedViewStoreError;

fn admission(network: Network) -> HeaderAdmission {
    HeaderAdmission::new(MaterializedViewStore::schema_support(), network)
}

/// Admits the store at `path` without opening its database.
///
/// A store that is missing or not created yet is
/// [`MaterializedViewStoreError::StoreNotReady`].
pub(super) fn admit(
    path: &Path,
    network: Network,
    role: AdmissionRole,
) -> Result<AdmittedSchema, MaterializedViewStoreError> {
    admission(network).admit(path, role).map_err(view_error)
}

/// Reads the header file again for a handle admitted with `admitted`.
pub(super) fn recheck(
    path: &Path,
    admitted: AdmittedSchema,
    check: OpenedSchemaCheck,
) -> Result<(), MaterializedViewStoreError> {
    admission(admitted.store().network())
        .recheck(path, admitted, check)
        .map_err(view_error)
}

/// Durably records the finished `header` in the store directory `path`.
pub(super) fn record_finished(
    path: &Path,
    header: StoreHeader,
) -> Result<(), MaterializedViewStoreError> {
    record(path, header, Rebuild::Finished)
}

/// Returns the header a writer must still create the store at `path` with, or
/// `None` when the store is finished.
pub(super) fn owed_header(
    path: &Path,
    network: Network,
) -> Result<Option<StoreHeader>, MaterializedViewStoreError> {
    let admission = admission(network);
    if let Ok(header) = admission
        .fresh_header(path)
        .or_else(|_| admission.unfinished_header(path))
    {
        return Ok(Some(header));
    }
    admit(path, network, AdmissionRole::Writer).map(|_| None)
}

/// Durably replaces the header file in the store directory `path`.
pub(super) fn record(
    path: &Path,
    header: StoreHeader,
    rebuild: Rebuild,
) -> Result<(), MaterializedViewStoreError> {
    store_header_file::replace(path, header, rebuild, None)
        .map_err(|error| HeaderAdmissionError::from(error).into())
}

fn view_error(error: HeaderAdmissionError) -> MaterializedViewStoreError {
    let HeaderAdmissionError::NotAdmitted { path, disposition } = error else {
        return error.into();
    };
    // Only the store's writer creates it, and every other role waits for it to.
    if matches!(
        *disposition,
        Disposition::Wait(_)
            | Disposition::CheckInputs(_)
            | Disposition::Perform(SchemaWork::Initialize(_) | SchemaWork::RebuildDerived(_))
    ) {
        return MaterializedViewStoreError::StoreNotReady { path };
    }
    HeaderAdmissionError::NotAdmitted { path, disposition }.into()
}
