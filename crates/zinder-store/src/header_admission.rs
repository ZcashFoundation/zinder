//! Schema admission for the opens and builds of every 1.x `RocksDB` store.
//!
//! An open reads the store's [header file](crate::store_header_file) first,
//! and touches the database only when the shared decision opens the store for
//! its role.
//!
//! That first read is only a preflight. A writer reads the file again once
//! `RocksDB`'s lock keeps other writers out, and a secondary reads it again
//! after every catch-up. A journal or an unfinished rebuild is durable before
//! the work it describes changes anything, so a secondary that can see that
//! work also sees its record.

use std::path::{Path, PathBuf};

use zinder_core::Network;

use crate::{
    schema_admission::{
        AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema, Disposition,
        SchemaAssessment, SchemaSupport, SchemaWork, StoreHeader,
    },
    store_header_file::{self, StoreLocationError},
};

/// Which assessment an opened handle repeats.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OpenedSchemaCheck {
    /// A writer that holds the store's lock.
    Writer,
    /// A secondary that does not serve anything yet.
    OpeningReader,
    /// A secondary that already serves the admitted store.
    ServingReader,
}

/// Why a store's header file did not admit an open or a build.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HeaderAdmissionError {
    /// The store location could not be read.
    #[error(transparent)]
    Location(#[from] StoreLocationError),
    /// The shared decision told this role to do something other than open.
    #[error(
        "store schema admission did not open {path:?}: {}",
        describe_disposition(disposition)
    )]
    NotAdmitted {
        /// The store whose header was assessed.
        path: PathBuf,
        /// What the shared decision told this role to do.
        disposition: Box<Disposition>,
    },
    /// The header admits the role, but is not the one it was admitted with.
    #[error(
        "header of the store at {path:?} changed from schema {} floor {} to schema {} floor {} after admission",
        admitted.schema(), admitted.compat_floor(), found.schema(), found.compat_floor()
    )]
    HeaderChanged {
        /// The store whose header changed.
        path: PathBuf,
        /// Header the handle was admitted with.
        admitted: StoreHeader,
        /// Header found by the check.
        found: StoreHeader,
    },
}

/// Describes a schema disposition that did not open the store.
pub(crate) fn describe_disposition(disposition: &Disposition) -> String {
    match disposition {
        Disposition::Wait(code) => format!("{code}: waiting for another actor to finish"),
        Disposition::Refuse(reason) => format!("{reason} (remedy: {:?})", reason.remedy()),
        Disposition::Perform(work) => format!("{}: this open does not perform it", work.code()),
        Disposition::CheckInputs(inputs) => format!("this open does not check {inputs:?}"),
        Disposition::Open(_) | Disposition::NoOwnerWork | Disposition::Report => {
            format!("{disposition:?}")
        }
    }
}

/// Admits the opens and builds of one kind of `RocksDB` store on one network.
#[derive(Clone, Debug)]
pub struct HeaderAdmission {
    support: SchemaSupport,
    network: Network,
}

impl HeaderAdmission {
    /// Admits stores that `support` describes, on `network`.
    #[must_use]
    pub const fn new(support: SchemaSupport, network: Network) -> Self {
        Self { support, network }
    }

    /// Admits the store at `path` for `role` without opening its database.
    ///
    /// # Errors
    ///
    /// Returns [`HeaderAdmissionError::NotAdmitted`] with any disposition
    /// other than [`Disposition::Open`].
    pub fn admit(
        &self,
        path: &Path,
        role: AdmissionRole,
    ) -> Result<AdmittedSchema, HeaderAdmissionError> {
        opened(path, self.assess(path)?.disposition(role))
    }

    /// Returns the header a fresh build at `path` must record.
    ///
    /// The caller is the builder and already holds the sources it reads.
    ///
    /// # Errors
    ///
    /// Returns [`HeaderAdmissionError::NotAdmitted`] unless the location is
    /// empty. Its disposition is [`Disposition::Open`] when a usable store is
    /// already there.
    pub fn fresh_header(&self, path: &Path) -> Result<StoreHeader, HeaderAdmissionError> {
        let assessment = self.assess(path)?;
        if let AdmissionDecision::Pending {
            work: SchemaWork::Initialize(header),
            ..
        } = assessment.decision()
        {
            return Ok(*header);
        }
        Err(not_admitted(
            path,
            assessment.disposition(AdmissionRole::Writer),
        ))
    }

    /// Returns the header of the store at `path` whose rebuild is unfinished.
    ///
    /// This only identifies the build. It does not say that the sources a
    /// rebuild reads are available.
    ///
    /// # Errors
    ///
    /// Returns [`HeaderAdmissionError::NotAdmitted`] unless the store's own
    /// writer may rebuild it from scratch.
    pub fn unfinished_header(&self, path: &Path) -> Result<StoreHeader, HeaderAdmissionError> {
        let assessment = self.assess(path)?;
        if let AdmissionDecision::Pending {
            work: SchemaWork::RebuildDerived(header),
            ..
        } = assessment.decision()
        {
            return Ok(*header);
        }
        Err(not_admitted(
            path,
            assessment.disposition(AdmissionRole::Writer),
        ))
    }

    /// Reads the header file again for a handle that was admitted with
    /// `admitted`. It must still open the store with the same header.
    ///
    /// # Errors
    ///
    /// Returns [`HeaderAdmissionError::HeaderChanged`] when another header now
    /// opens the store.
    pub fn recheck(
        &self,
        path: &Path,
        admitted: AdmittedSchema,
        check: OpenedSchemaCheck,
    ) -> Result<(), HeaderAdmissionError> {
        let assessment = self.assess(path)?;
        let disposition = match check {
            OpenedSchemaCheck::Writer => assessment.disposition(AdmissionRole::Writer),
            OpenedSchemaCheck::OpeningReader => assessment.disposition(AdmissionRole::Reader),
            OpenedSchemaCheck::ServingReader => assessment.serving_reader_disposition(admitted),
        };
        let reopened = opened(path, disposition)?;
        if reopened == admitted {
            return Ok(());
        }
        Err(HeaderAdmissionError::HeaderChanged {
            path: path.to_path_buf(),
            admitted: admitted.store(),
            found: reopened.store(),
        })
    }

    fn assess(&self, path: &Path) -> Result<SchemaAssessment, HeaderAdmissionError> {
        let observation = store_header_file::observe(path)?;
        Ok(AdmissionContext::new(self.support.clone(), self.network).assess(observation))
    }
}

fn opened(path: &Path, disposition: Disposition) -> Result<AdmittedSchema, HeaderAdmissionError> {
    if let Disposition::Open(admitted) = disposition {
        return Ok(admitted);
    }
    Err(not_admitted(path, disposition))
}

fn not_admitted(path: &Path, disposition: Disposition) -> HeaderAdmissionError {
    HeaderAdmissionError::NotAdmitted {
        path: path.to_path_buf(),
        disposition: Box::new(disposition),
    }
}
