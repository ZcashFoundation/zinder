//! Schema admission on the canonical `RocksDB` writer and secondary opens.
//!
//! The shipping 0.x opens admit a store by its `store_control` record alone.
//! [`CanonicalSchemaAdmission::CandidateV1`] is the internal candidate of the
//! 1.x rule: before any column family is listed or `store_control` decoded,
//! the open observes the frozen header, the migration journal, and the
//! readiness key with [`RocksDbCanonicalStore::observe_schema`], asks the
//! shared [`AdmissionContext`] what its role does, and checks the strict
//! inventory of the admitted schema. Only then do the existing policy checks
//! run. The writer opens its read-only admission probe with that inventory
//! and assesses the header through it before it decodes `store_control`,
//! then again through its own handle once its open holds the store's
//! exclusive lock. A secondary assesses its handle after the first catch-up
//! and after every later one. Neither acts on the path observation alone.
//!
//! The same candidate lets the builder initialize a fresh store. Only a
//! location the shared decision observes as empty, and to which it tells
//! the writer to perform [`SchemaWork::Initialize`], may be created. The
//! builder then creates the directory itself, opens one primary handle that
//! creates every family and holds the store's lock until publication,
//! writes the frozen header in the same synced batch as its first control
//! record, and checks the header through its own handle and at every later
//! open of the build, through READY publication. Readers and inspection only
//! observe, so they never initialize anything.

use std::path::{Path, PathBuf};

use rust_rocksdb::DB;
use zinder_core::Network;

use super::{
    CanonicalStoreError, RocksDbCanonicalStore,
    rocksdb::canonical_store_path,
    schema_probe::{CanonicalSchemaInventory, observe_opened_schema, open_admitted_probe},
};
use crate::{
    BoundedRocksDbOpen, RocksDbOpenResources,
    schema_admission::{
        AdmissionContext, AdmissionRole, AdmittedSchema, Disposition, SchemaWork, StoreHeader,
    },
};

/// Which admission rule an open of an existing canonical store applies
/// before it reads `store_control`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum CanonicalSchemaAdmission {
    /// The shipping 0.x rule. `store_control` alone identifies the store, and
    /// any other `default` record, a `store_header` included, refuses it.
    #[default]
    ZeroX,
    /// The internal 1.x candidate. The frozen header, journal, network, and
    /// floor admit the store first, a 0.x store without a header is refused
    /// with `REBUILD_REQUIRED`, and `store_header` is the one `default`
    /// record the 0.x checks then also accept. No configuration selects it;
    /// the version reset will.
    CandidateV1,
}

/// Which assessment an opened handle repeats.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OpenedSchemaCheck {
    /// The writer, under the exclusive lock its open took.
    Writer,
    /// A secondary before it serves anything.
    OpeningReader,
    /// A secondary that already serves the admitted header and caught up.
    ServingReader,
}

/// What the candidate admission verified at a store's resolved path before
/// the open reads the store through a handle of its own.
pub(super) struct CandidateAdmission {
    schema: AdmittedSchema,
    inventory: CanonicalSchemaInventory,
}

impl CandidateAdmission {
    /// Returns the admitted header.
    pub(super) const fn schema(&self) -> AdmittedSchema {
        self.schema
    }

    /// Opens the read-only admission probe of the store at `path` on the
    /// verified inventory, through the shared probe's guards. The bounded
    /// open's own family listing still runs inside those guards, but the
    /// probe opens the verified inventory, not that listing.
    pub(super) fn open_probe(
        &self,
        path: &Path,
        resources: impl Into<RocksDbOpenResources>,
    ) -> Result<BoundedRocksDbOpen, CanonicalStoreError> {
        open_admitted_probe(path, &self.inventory, resources)
    }
}

impl CanonicalSchemaAdmission {
    /// Resolves the configured store `path` to the canonical path every
    /// later check and open uses, following symbolic links.
    ///
    /// [`Self::ZeroX`] keeps the 0.x error for a path that does not resolve.
    /// Under [`Self::CandidateV1`], a path that does not resolve because
    /// nothing exists there, at the leaf or at a missing parent, is the
    /// empty location the shared decision assesses for `role`: a writer
    /// stops, because initializing a store is not part of opening one, and a
    /// reader waits. The observation creates nothing, and a symbolic link
    /// whose target is missing keeps its retryable not-found error. A store
    /// that appears in between keeps the resolution error, so a retry
    /// resolves it before any check reads it.
    pub(super) fn resolve_store_path(
        self,
        path: &Path,
        network: Network,
        role: AdmissionRole,
    ) -> Result<PathBuf, CanonicalStoreError> {
        let unresolved = match canonical_store_path(path) {
            Ok(resolved) => return Ok(resolved),
            Err(error) => error,
        };
        let absent = matches!(
            &unresolved,
            CanonicalStoreError::PathUnavailable { source, .. }
                if source.kind() == std::io::ErrorKind::NotFound
        );
        if self == Self::ZeroX || !absent {
            return Err(unresolved);
        }
        let disposition = observed_disposition(path, network, role)?;
        if matches!(disposition, Disposition::Open(_)) {
            return Err(unresolved);
        }
        Err(not_admitted(path, disposition))
    }

    /// Admits the store at its resolved `path` for `role`, returning what
    /// the candidate verified under [`Self::CandidateV1`] and `None` under
    /// [`Self::ZeroX`].
    ///
    /// The candidate observes the location without changing it, then
    /// refuses, waits, or opens exactly as the shared decision says, before
    /// it lists a column family or decodes `store_control`. An open decision
    /// still needs the strict inventory of the admitted schema. A store whose
    /// newer admitted schema added column families is refused: an open
    /// creates only the descriptors this binary compiles in, so it cannot
    /// keep them.
    pub(super) fn admit_path(
        self,
        path: &Path,
        network: Network,
        role: AdmissionRole,
    ) -> Result<Option<CandidateAdmission>, CanonicalStoreError> {
        match self {
            Self::ZeroX => Ok(None),
            Self::CandidateV1 => {
                let admitted = admit_candidate_path(path, network, role)?;
                after_preflight::run(path);
                Ok(Some(admitted))
            }
        }
    }

    /// Decides whether a fresh build may initialize `path` for `network`,
    /// returning the frozen header it must record under
    /// [`Self::CandidateV1`] and `None` under [`Self::ZeroX`].
    ///
    /// The candidate observes the location without changing it and requires
    /// the shared decision to tell the writer to perform
    /// [`SchemaWork::Initialize`], which it does only for an empty location.
    /// An existing store the decision opens is not fresh, and every other
    /// disposition, such as a 0.x or unrecognized store, refuses the build
    /// with it. Creating the directory afterwards keeps any other build out,
    /// and the build's fresh-only open refuses anything that appears in it
    /// before or during engine creation, so a store that appears after this
    /// observation is refused, never opened or overwritten.
    pub(super) fn admit_fresh_location(
        self,
        path: &Path,
        network: Network,
    ) -> Result<Option<StoreHeader>, CanonicalStoreError> {
        match self {
            Self::ZeroX => Ok(None),
            Self::CandidateV1 => admit_candidate_fresh_location(path, network).map(Some),
        }
    }

    /// Returns the rule of a handle opened with `admitted`.
    pub(super) const fn of(admitted: Option<AdmittedSchema>) -> Self {
        match admitted {
            Some(_) => Self::CandidateV1,
            None => Self::ZeroX,
        }
    }

    /// Whether `store_control` admission also accepts a `store_header`
    /// record beside the 0.x control keys.
    pub(super) const fn keeps_header_record(self) -> bool {
        matches!(self, Self::CandidateV1)
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "observes the configured canonical store this process is opening, before it opens it"
)]
fn observed_disposition(
    path: &Path,
    network: Network,
    role: AdmissionRole,
) -> Result<Disposition, CanonicalStoreError> {
    let observation = RocksDbCanonicalStore::observe_schema(path)?;
    Ok(assessment_context(network)
        .assess(observation)
        .disposition(role))
}

#[expect(
    clippy::disallowed_methods,
    reason = "lists the configured canonical store this process is opening, at the location its observation came from, before it opens it"
)]
fn admit_candidate_path(
    path: &Path,
    network: Network,
    role: AdmissionRole,
) -> Result<CandidateAdmission, CanonicalStoreError> {
    let admitted = opened(path, observed_disposition(path, network, role)?)?;
    let inventory = RocksDbCanonicalStore::admitted_inventory(path, admitted)?;
    if !inventory.preserved().is_empty() {
        return Err(CanonicalStoreError::admission(
            path,
            format!(
                "canonical schema {} holds column families {:?} this binary does not open; a RocksDB family addition stays incompatible until every binary its floor admits keeps it",
                admitted.store().schema(),
                inventory.preserved()
            ),
        ));
    }
    Ok(CandidateAdmission {
        schema: admitted,
        inventory,
    })
}

#[expect(
    clippy::disallowed_methods,
    reason = "observes the location a fresh build was configured to create, before it creates it"
)]
fn admit_candidate_fresh_location(
    path: &Path,
    network: Network,
) -> Result<StoreHeader, CanonicalStoreError> {
    let observation = RocksDbCanonicalStore::observe_schema(path)?;
    match assessment_context(network)
        .assess(observation)
        .disposition(AdmissionRole::Writer)
    {
        Disposition::Perform(SchemaWork::Initialize(header)) => Ok(header),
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

/// Admits the header a fresh build just initialized through `db`, the
/// build's own primary handle of the store at `path`.
///
/// The shared decision must open exactly `header` for the writer, so the
/// build continues only on the store it initialized.
pub(super) fn admit_initialized_schema(
    db: &DB,
    path: &Path,
    network: Network,
    header: StoreHeader,
) -> Result<AdmittedSchema, CanonicalStoreError> {
    let assessment = assessment_context(network).assess(observe_opened_schema(path, db)?);
    let admitted = opened(path, assessment.disposition(AdmissionRole::Writer))?;
    if admitted.store() != header {
        return Err(CanonicalStoreError::admission(
            path,
            format!(
                "initialized header schema {} floor {} reads back as schema {} floor {}",
                header.schema(),
                header.compat_floor(),
                admitted.store().schema(),
                admitted.store().compat_floor()
            ),
        ));
    }
    Ok(admitted)
}

/// Repeats the header assessment through `db`, a handle of the store at
/// `path` that a writer or secondary opened after admitting `admitted`.
///
/// It must open the same header for the same binary. A wait or refusal
/// keeps its disposition, so a reader keeps retrying and a writer stops,
/// and a different header refuses the open as a store that changed while it
/// was opened.
pub(super) fn recheck_opened_schema(
    db: &DB,
    path: &Path,
    network: Network,
    admitted: AdmittedSchema,
    check: OpenedSchemaCheck,
) -> Result<(), CanonicalStoreError> {
    let assessment = assessment_context(network).assess(observe_opened_schema(path, db)?);
    let disposition = match check {
        OpenedSchemaCheck::Writer => assessment.disposition(AdmissionRole::Writer),
        OpenedSchemaCheck::OpeningReader => assessment.disposition(AdmissionRole::Reader),
        OpenedSchemaCheck::ServingReader => assessment.serving_reader_disposition(admitted),
    };
    let reopened = opened(path, disposition)?;
    if reopened != admitted {
        return Err(CanonicalStoreError::admission(
            path,
            format!(
                "store header changed from schema {} floor {} to schema {} floor {} after admission",
                admitted.store().schema(),
                admitted.store().compat_floor(),
                reopened.store().schema(),
                reopened.store().compat_floor()
            ),
        ));
    }
    Ok(())
}

/// A test seam between the candidate's path preflight and the open's own
/// handles, where a test plays another actor that changes the store.
#[cfg(all(test, unix))]
pub(super) mod after_preflight {
    use std::{cell::RefCell, path::Path};

    type Hook = Box<dyn FnOnce(&Path)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Runs `hook` once, on this thread, after the next candidate preflight
    /// admits a store and before the open reads it through its own handle.
    pub(in crate::canonical_store) fn set(hook: impl FnOnce(&Path) + 'static) {
        HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(in crate::canonical_store) fn run(path: &Path) {
        if let Some(hook) = HOOK.with(|slot| slot.borrow_mut().take()) {
            hook(path);
        }
    }
}

#[cfg(not(all(test, unix)))]
mod after_preflight {
    pub(super) const fn run(_path: &std::path::Path) {}
}

const fn assessment_context(network: Network) -> AdmissionContext {
    AdmissionContext::new(RocksDbCanonicalStore::schema_support(), network)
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
