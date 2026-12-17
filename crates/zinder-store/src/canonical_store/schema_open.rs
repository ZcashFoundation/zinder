//! Schema admission on the canonical `RocksDB` opens and fresh builds.
//!
//! The shipping 0.x opens admit a store by its `store_control` record and
//! refuse one that has a header file. [`CanonicalSchemaAdmission::CandidateV1`]
//! is the internal 1.x rule: an open reads the header file first, and the 0.x
//! checks run only when the shared decision opens the store for its role.
//!
//! That first read is only a preflight. A writer reads the file again once
//! `RocksDB`'s lock keeps other writers out, and a secondary reads it again
//! after every catch-up. A journal is durable before its step changes
//! anything, so a secondary that can see a step's writes also sees its
//! journal.

use std::{fs, path::Path};

use zinder_core::Network;

use super::{CanonicalStoreError, RocksDbCanonicalStore};
use crate::{
    schema_admission::{
        AdmissionContext, AdmissionRole, AdmittedSchema, Disposition, SchemaAssessment, SchemaWork,
        StoreHeader,
    },
    store_header_file::{self, Rebuild, STORE_HEADER_FILE_NAME, StoreLocationError},
};

/// Which schema rule an open or a fresh build applies before the 0.x checks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum CanonicalSchemaAdmission {
    /// The shipping 0.x rule: a store has no header file.
    #[default]
    ZeroX,
    /// The internal 1.x candidate: the header file admits the store. Only
    /// tests select it until the version reset.
    CandidateV1,
}

/// Which assessment an opened handle repeats.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OpenedSchemaCheck {
    /// A writer that holds the store's lock.
    Writer,
    /// A secondary that does not serve anything yet.
    OpeningReader,
    /// A secondary that already serves the admitted store.
    ServingReader,
}

impl CanonicalSchemaAdmission {
    /// Returns the rule that a handle opened with `admitted` follows.
    pub(super) const fn of(admitted: Option<AdmittedSchema>) -> Self {
        match admitted {
            Some(_) => Self::CandidateV1,
            None => Self::ZeroX,
        }
    }

    /// Admits the store at `path` for `role` without opening its database.
    ///
    /// Returns the admitted header, or `None` under [`Self::ZeroX`].
    pub(super) fn admit(
        self,
        path: &Path,
        network: Network,
        role: AdmissionRole,
    ) -> Result<Option<AdmittedSchema>, CanonicalStoreError> {
        match self {
            Self::ZeroX => refuse_header_file(path).map(|()| None),
            Self::CandidateV1 => {
                let admitted = opened(path, assess(path, network)?.disposition(role))?;
                #[cfg(test)]
                after_preflight::run(path);
                Ok(Some(admitted))
            }
        }
    }

    /// Returns the header a fresh build at `path` must record, or `None`
    /// under [`Self::ZeroX`].
    ///
    /// Only an empty location may be initialized.
    pub(super) fn admit_fresh(
        self,
        path: &Path,
        network: Network,
    ) -> Result<Option<StoreHeader>, CanonicalStoreError> {
        if self == Self::ZeroX {
            return Ok(None);
        }
        match assess(path, network)?.disposition(AdmissionRole::Writer) {
            Disposition::Perform(SchemaWork::Initialize(header)) => Ok(Some(header)),
            Disposition::Open(_) => Err(CanonicalStoreError::PathNotFresh {
                path: path.to_path_buf(),
            }),
            other @ (Disposition::Perform(_)
            | Disposition::CheckInputs(_)
            | Disposition::NoOwnerWork
            | Disposition::Wait(_)
            | Disposition::Refuse(_)
            | Disposition::Report) => Err(not_admitted(path, other)),
        }
    }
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
    let admitted = opened(
        directory,
        assess(directory, network)?.disposition(AdmissionRole::Writer),
    )?;
    if admitted.store() != header {
        return Err(changed(directory, header, admitted.store()));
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
///
/// It must still open the store with the same header. A 0.x handle has no
/// header to compare.
pub(super) fn recheck_opened_schema(
    path: &Path,
    network: Network,
    admitted: Option<AdmittedSchema>,
    check: OpenedSchemaCheck,
) -> Result<(), CanonicalStoreError> {
    let Some(admitted) = admitted else {
        return Ok(());
    };
    let assessment = assess(path, network)?;
    let disposition = match check {
        OpenedSchemaCheck::Writer => assessment.disposition(AdmissionRole::Writer),
        OpenedSchemaCheck::OpeningReader => assessment.disposition(AdmissionRole::Reader),
        OpenedSchemaCheck::ServingReader => assessment.serving_reader_disposition(admitted),
    };
    let reopened = opened(path, disposition)?;
    if reopened != admitted {
        return Err(changed(path, admitted.store(), reopened.store()));
    }
    Ok(())
}

/// The 0.x format check does not cover the header file, so a 0.x open would
/// otherwise write to a 1.x store without reading its journal.
fn refuse_header_file(path: &Path) -> Result<(), CanonicalStoreError> {
    let file = path.join(STORE_HEADER_FILE_NAME);
    match fs::symlink_metadata(&file) {
        Ok(_) => Err(CanonicalStoreError::admission(
            path,
            format!("{STORE_HEADER_FILE_NAME} marks a 1.x store, which this release cannot open"),
        )),
        // A missing or unusable store path keeps the open's own error.
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(())
        }
        Err(source) => Err(CanonicalStoreError::PathUnavailable { path: file, source }),
    }
}

fn assess(path: &Path, network: Network) -> Result<SchemaAssessment, CanonicalStoreError> {
    let observation = RocksDbCanonicalStore::observe_schema(path)?;
    Ok(AdmissionContext::new(RocksDbCanonicalStore::schema_support(), network).assess(observation))
}

fn opened(path: &Path, disposition: Disposition) -> Result<AdmittedSchema, CanonicalStoreError> {
    match disposition {
        Disposition::Open(admitted) => Ok(admitted),
        other @ (Disposition::Perform(_)
        | Disposition::CheckInputs(_)
        | Disposition::NoOwnerWork
        | Disposition::Wait(_)
        | Disposition::Refuse(_)
        | Disposition::Report) => Err(not_admitted(path, other)),
    }
}

fn not_admitted(path: &Path, disposition: Disposition) -> CanonicalStoreError {
    CanonicalStoreError::SchemaNotAdmitted {
        path: path.to_path_buf(),
        disposition: Box::new(disposition),
    }
}

fn changed(path: &Path, admitted: StoreHeader, found: StoreHeader) -> CanonicalStoreError {
    CanonicalStoreError::admission(
        path,
        format!(
            "store header changed from schema {} floor {} to schema {} floor {} after admission",
            admitted.schema(),
            admitted.compat_floor(),
            found.schema(),
            found.compat_floor()
        ),
    )
}

/// Lets a test change the store between an open's preflight and its handle.
#[cfg(test)]
pub(super) mod after_preflight {
    use std::{cell::RefCell, path::Path};

    type Hook = Box<dyn FnOnce(&Path)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Runs `hook` once, after the next candidate preflight on this thread.
    pub(in crate::canonical_store) fn set(hook: impl FnOnce(&Path) + 'static) {
        HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn run(path: &Path) {
        if let Some(hook) = HOOK.with(|slot| slot.borrow_mut().take()) {
            hook(path);
        }
    }
}
