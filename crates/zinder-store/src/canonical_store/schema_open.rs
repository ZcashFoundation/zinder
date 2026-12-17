//! Schema admission on the canonical `RocksDB` opens and fresh builds,
//! through the shared [`HeaderAdmission`].

use std::{fs, path::Path};

use zinder_core::Network;

use super::{CanonicalStoreError, RocksDbCanonicalStore};
use crate::{
    header_admission::{HeaderAdmission, HeaderAdmissionError},
    schema_admission::{AdmissionRole, AdmittedSchema, Disposition, StoreContents, StoreHeader},
    store_header_file::{self, Rebuild, StoreLocationError},
};

pub(super) use crate::header_admission::OpenedSchemaCheck;

fn admission(network: Network) -> HeaderAdmission {
    HeaderAdmission::new(RocksDbCanonicalStore::schema_support(), network)
}

/// Admits the store at `path` for `role` without opening its database.
pub(super) fn admit(
    path: &Path,
    network: Network,
    role: AdmissionRole,
) -> Result<AdmittedSchema, CanonicalStoreError> {
    let admitted = admission(network).admit(path, role)?;
    #[cfg(test)]
    after_preflight::run(path);
    Ok(admitted)
}

/// Admits the store at `path` for a read-only summary, before the caller
/// knows which network it expects.
///
/// Returns `None` when nothing is stored there. The header's own network is
/// assessed, and the open that follows compares it with the caller's.
pub(super) fn admit_summary(path: &Path) -> Result<Option<AdmittedSchema>, CanonicalStoreError> {
    let observation = RocksDbCanonicalStore::observe_schema(path)?;
    let network = match observation.active().contents() {
        StoreContents::Empty => return Ok(None),
        StoreContents::Header(header) => header.network(),
        // These are refused for every network.
        StoreContents::InvalidHeader { .. }
        | StoreContents::DefectiveHeader(_)
        | StoreContents::Unrecognized => Network::ZcashMainnet,
    };
    Ok(Some(admission(network).admit(path, AdmissionRole::Reader)?))
}

/// Returns the header a fresh build at `path` must record.
///
/// Only an empty location may be initialized.
pub(super) fn admit_fresh(
    path: &Path,
    network: Network,
) -> Result<StoreHeader, CanonicalStoreError> {
    admission(network).fresh_header(path).map_err(|error| {
        if let HeaderAdmissionError::NotAdmitted { path, disposition } = &error
            && matches!(**disposition, Disposition::Open(_))
        {
            return CanonicalStoreError::PathNotFresh { path: path.clone() };
        }
        error.into()
    })
}

/// Records `header` in `directory`, which the calling build just created, and
/// admits it.
pub(super) fn record_fresh_header(
    directory: &Path,
    network: Network,
    header: StoreHeader,
) -> Result<AdmittedSchema, CanonicalStoreError> {
    if let Some(parent) = directory.parent() {
        fs::File::open(parent)
            .and_then(|opened| opened.sync_all())
            .map_err(|source| CanonicalStoreError::PathUnavailable {
                path: parent.to_path_buf(),
                source,
            })?;
    }
    record_header(directory, header)?;
    let admitted = admission(network).admit(directory, AdmissionRole::Writer)?;
    if admitted.store() != header {
        return Err(HeaderAdmissionError::HeaderChanged {
            path: directory.to_path_buf(),
            admitted: header,
            found: admitted.store(),
        }
        .into());
    }
    Ok(admitted)
}

/// Writes the header of a finished canonical store into `directory`.
pub(super) fn record_header(
    directory: &Path,
    header: StoreHeader,
) -> Result<(), CanonicalStoreError> {
    store_header_file::replace(directory, header, Rebuild::Finished, None).map_err(
        |StoreLocationError { path, source }| CanonicalStoreError::PathUnavailable { path, source },
    )
}

/// Reads the header file again for a handle that was admitted with `admitted`.
pub(super) fn recheck_opened_schema(
    path: &Path,
    network: Network,
    admitted: AdmittedSchema,
    check: OpenedSchemaCheck,
) -> Result<(), CanonicalStoreError> {
    Ok(admission(network).recheck(path, admitted, check)?)
}

/// Lets a test change the store between an open's preflight and its handle.
#[cfg(test)]
pub(super) mod after_preflight {
    use std::{cell::RefCell, path::Path};

    type Hook = Box<dyn FnOnce(&Path)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Runs `hook` once, after the next preflight on this thread.
    pub(in crate::canonical_store) fn set(hook: impl FnOnce(&Path) + 'static) {
        HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn run(path: &Path) {
        if let Some(hook) = HOOK.with(|slot| slot.borrow_mut().take()) {
            hook(path);
        }
    }
}
