//! Read-only schema admission inspection for the materialized-view container
//! and its individual views.
//!
//! The container keeps the shared frozen header, journal, and derived
//! readiness keys in its `default` family, which
//! [`observe_rocksdb_schema`] reads for every layout. This module adds what
//! only the view layout knows: how a 0.x container is positively recognized,
//! and, once a decision admits the container, the physical inventory of its
//! views. It reads the consumer manifest through bounded scans and decodes no
//! view rows and no cursor.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME;
use zinder_store::{
    rocksdb_schema_probe::{
        ProbeRecord, ProbeScan, ProbeScanBounds, RocksDbSchemaLayout, RocksDbSchemaProbe,
        RocksDbSchemaProbeError, observe_rocksdb_schema,
    },
    schema_admission::{
        AdmittedSchema, SchemaSupport, SchemaVersion, StoreEngine, StoreIdentity, StoreObservation,
    },
};

use super::{
    BUNDLED_CONSUMERS, CONSUMER_SCHEMA_KEY_PREFIX, MaterializedViewStore,
    MaterializedViewStoreTable, STORE_FORMAT_VERSION_KEY,
};
use crate::{MaterializedViewConsumerSchema, error::MaterializedViewStoreError};

const CONSUMER_METADATA: &str = MaterializedViewStoreTable::ConsumerMetadata.column_family_name();

/// The families every container has held since its first 0.x format: its
/// metadata and both cursor families.
const CONTAINER_FAMILIES: [&str; 3] = [
    MaterializedViewStoreTable::ChainEventCursor.column_family_name(),
    MaterializedViewStoreTable::MempoolEventCursor.column_family_name(),
    CONSUMER_METADATA,
];

const VIEW_CONTAINER_LAYOUT: RocksDbSchemaLayout = RocksDbSchemaLayout {
    identity: StoreIdentity::MaterializedViews,
    pre_baseline_families: &CONTAINER_FAMILIES,
    pre_baseline_reads: &[CONSUMER_METADATA],
    recognize_pre_baseline: container_pre_baseline,
};

/// The most views a manifest may record.
const MAXIMUM_MANIFEST_VIEWS: usize = 256;
/// The longest view name a manifest may record.
const MAXIMUM_VIEW_NAME_BYTES: usize = 128;
/// The most column families one manifest entry may record.
const MAXIMUM_VIEW_FAMILIES: usize = 64;
/// The longest manifest entry: a schema, a count, and that many names of
/// the longest length a store may list.
const MAXIMUM_MANIFEST_ENTRY_BYTES: usize = 4 + MAXIMUM_VIEW_FAMILIES * (2 + 255);
/// The most bytes the whole manifest may hold, counting each full key,
/// [`CONSUMER_SCHEMA_KEY_PREFIX`] included, and each entry.
const MAXIMUM_MANIFEST_BYTES: usize = 1 << 20;
/// The scan bounds of the whole manifest.
const MANIFEST_SCAN: ProbeScanBounds = ProbeScanBounds {
    entries: MAXIMUM_MANIFEST_VIEWS,
    key_bytes: MAXIMUM_VIEW_NAME_BYTES,
    value_bytes: MAXIMUM_MANIFEST_ENTRY_BYTES,
    total_bytes: MAXIMUM_MANIFEST_BYTES,
};

/// How one view's recorded schema compares with this release's bundle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MaterializedViewSchemaState {
    /// Recorded at the bundled schema with exactly the bundled column
    /// families.
    Current,
    /// Recorded at another schema or with other column families than this
    /// release bundles.
    SchemaDiffers,
    /// Bundled by this release but not recorded in the container.
    NotRecorded,
    /// Recorded in the container, with every family it names present, but
    /// not bundled by this release: a view an earlier release retired or a
    /// newer one added.
    NotBundled,
}

/// One view's schema in an admitted container.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedViewSchemaEntry {
    name: String,
    recorded_schema: Option<u16>,
    recorded_column_families: Vec<String>,
    bundled_schema: Option<u16>,
    state: MaterializedViewSchemaState,
}

impl MaterializedViewSchemaEntry {
    /// Returns the view's stable name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the schema the container records, if any.
    #[must_use]
    pub const fn recorded_schema(&self) -> Option<u16> {
        self.recorded_schema
    }

    /// Returns the column families the container records for the view,
    /// sorted. Each exists in the store.
    #[must_use]
    pub fn recorded_column_families(&self) -> &[String] {
        &self.recorded_column_families
    }

    /// Returns the schema this release bundles, if any.
    #[must_use]
    pub const fn bundled_schema(&self) -> Option<u16> {
        self.bundled_schema
    }

    /// Returns how the recorded schema compares with the bundle.
    #[must_use]
    pub const fn state(&self) -> MaterializedViewSchemaState {
        self.state
    }
}

/// The physical inventory of an admitted container: every recorded or
/// bundled view, and the families a newer schema added.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedViewSchemaInventory {
    views: Vec<MaterializedViewSchemaEntry>,
    preserved: Vec<String>,
}

impl MaterializedViewSchemaInventory {
    /// Returns each view, sorted by name.
    #[must_use]
    pub fn views(&self) -> &[MaterializedViewSchemaEntry] {
        &self.views
    }

    /// Returns the column families that neither the container nor any
    /// recorded view owns, sorted. Only a container whose schema is newer
    /// than the binary's has any; a writer keeps them without reading them.
    #[must_use]
    pub fn preserved(&self) -> &[String] {
        &self.preserved
    }

    /// Whether every view is [`MaterializedViewSchemaState::Current`].
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.views
            .iter()
            .all(|view| view.state == MaterializedViewSchemaState::Current)
    }
}

impl MaterializedViewStore {
    /// Returns the view container `RocksDB` schema this binary supports: the
    /// 1.x baseline. A derived store declares no upgrade steps; each view
    /// versions its own rows, which [`Self::admitted_view_schemas`] compares.
    #[must_use]
    pub const fn schema_support() -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::MaterializedViews)
    }

    /// Observes the view container at `path` for schema admission without
    /// changing it.
    ///
    /// Locations, headers, journals, and the readiness of a
    /// `materialized-views` header classify exactly as
    /// [`observe_rocksdb_schema`] describes; neither the consumer manifest
    /// nor any view's state is the container's readiness. With no header,
    /// journal, or readiness record, the container is
    /// [`PreBaseline`](zinder_store::schema_admission::StoreContents::PreBaseline)
    /// only when it holds `consumer_metadata` and both cursor families,
    /// `consumer_metadata` records a nonzero container version as exactly two
    /// big-endian bytes, including 0.x version 1, and the consumer manifest
    /// holds at least one well-formed view entry whose families all exist,
    /// within the probe's bounds. A container whose 0.x creation stopped
    /// before it recorded those, and any other store, is unrecognized.
    ///
    /// # Errors
    ///
    /// Returns a [`RocksDbSchemaProbeError`] when the location or the store
    /// cannot be read, and outside Unix for a directory whose `CURRENT` is a
    /// regular file, as [`observe_rocksdb_schema`] describes. It is never an
    /// observation.
    ///
    /// # Callers
    ///
    /// This forwards to [`observe_rocksdb_schema`], a raw probe, and its
    /// caller rules apply unchanged: call it only on a trusted configured
    /// store while opening it, or inside a resource-confined process. The
    /// workspace `clippy.toml` disallows every direct call.
    #[expect(
        clippy::disallowed_methods,
        reason = "forwards to the raw shared observation with the view-container layout; this method is disallowed in turn, so its own callers meet the trust or confinement condition"
    )]
    pub fn observe_schema(
        path: impl AsRef<Path>,
    ) -> Result<StoreObservation, RocksDbSchemaProbeError> {
        observe_rocksdb_schema(path.as_ref(), &VIEW_CONTAINER_LAYOUT)
    }

    /// Checks the physical inventory of the admitted container at `path` and
    /// compares each recorded view with the views this release bundles,
    /// without decoding any view row or cursor.
    ///
    /// The container's `consumer_metadata` and both cursor families must
    /// exist. Every manifest entry must be well formed within the probe's
    /// bounds, with a nonzero schema and distinct, nonempty family names, and
    /// every family it names must exist. No family may belong to two views,
    /// or to a view and the container or the `default` family. A family that
    /// neither the container nor a recorded view owns is refused unless the
    /// container's schema is newer than the binary's, in which case it is
    /// preserved. A recorded view this release does not bundle passes these
    /// checks like any other and is reported as
    /// [`MaterializedViewSchemaState::NotBundled`]. The inventory decides
    /// nothing about rebuilding a view.
    ///
    /// # Errors
    ///
    /// Returns [`MaterializedViewStoreError::SchemaAdmission`] when
    /// `admitted` is not a `RocksDB` view-container admission for
    /// [`Self::schema_support`], which is refused before the location is
    /// read, including one another engine's assessment granted for the same
    /// identity and schema, or when the families do not match the manifest,
    /// [`MaterializedViewStoreError::ConsumerManifest`] when a manifest entry
    /// is malformed or the manifest exceeds the probe's bounds, and
    /// [`MaterializedViewStoreError::SchemaProbe`] when the store cannot be
    /// read, including when `CURRENT`, its manifest, or a file the open reads
    /// by name is not a regular file, which [`RocksDbSchemaProbe::open`]
    /// checks before `RocksDB` reads anything, outside Unix for any `CURRENT`
    /// that resolves to an existing entry, a directory included, and when
    /// the manifest changed
    /// while the store was listed or opened, which
    /// [`MaterializedViewStoreError::may_heal_on_retry`] reports as
    /// transient.
    ///
    /// # Callers
    ///
    /// `admitted` binds the engine, the header, and the binary schema, not a
    /// location: the caller passes the path of the same container whose
    /// observation the admission came from.
    ///
    /// The container is opened through [`RocksDbSchemaProbe::open`], which
    /// replays the logged writes of `default` and `consumer_metadata` into
    /// memory, so this is a raw probe that
    /// [`observe_rocksdb_schema`]'s caller rules govern: call it only on a
    /// trusted configured store while opening it, or inside a
    /// resource-confined process. The workspace `clippy.toml` disallows
    /// every direct call.
    #[expect(
        clippy::disallowed_methods,
        reason = "opens the admitted container through the raw shared probe to read its manifest; this method is disallowed in turn, so its own callers meet the trust or confinement condition"
    )]
    pub fn admitted_view_schemas(
        path: impl AsRef<Path>,
        admitted: AdmittedSchema,
    ) -> Result<MaterializedViewSchemaInventory, MaterializedViewStoreError> {
        if admitted.engine() != StoreEngine::RocksDb
            || admitted.store().identity() != StoreIdentity::MaterializedViews
            || admitted.binary_schema() != SchemaVersion::BASELINE
        {
            return Err(admission_error(format!(
                "no view RocksDB inventory for a {:?} admission at binary schema {} of a {} store",
                admitted.engine(),
                admitted.binary_schema(),
                admitted.store().identity().as_str()
            )));
        }
        let probe = RocksDbSchemaProbe::open(path.as_ref(), &[CONSUMER_METADATA])?;
        let missing: Vec<&str> = CONTAINER_FAMILIES
            .into_iter()
            .filter(|family| probe.has_family(family) != Some(true))
            .collect();
        if !missing.is_empty() {
            return Err(admission_error(format!(
                "admitted view container lacks column families {missing:?}"
            )));
        }
        let manifest = read_manifest(&probe)?.map_err(manifest_error)?;
        let preserved = physical_inventory(&probe, &manifest).map_err(admission_error)?;
        if !preserved.is_empty() && !admitted.has_newer_additions() {
            return Err(admission_error(format!(
                "view container schema {} holds column families no view records {preserved:?}",
                admitted.store().schema()
            )));
        }
        Ok(MaterializedViewSchemaInventory {
            views: compare_with_bundle(&BUNDLED_CONSUMERS, manifest),
            preserved,
        })
    }
}

fn admission_error(reason: impl Into<String>) -> MaterializedViewStoreError {
    MaterializedViewStoreError::SchemaAdmission {
        reason: reason.into(),
    }
}

fn manifest_error(reason: String) -> MaterializedViewStoreError {
    MaterializedViewStoreError::ConsumerManifest {
        operation: "admitted_view_schemas",
        reason,
    }
}

/// One view's entry in the consumer manifest, as the probe decodes it.
struct RecordedView {
    schema: u16,
    column_families: Vec<String>,
}

/// Reads the consumer manifest within [`MANIFEST_SCAN`]. A `RocksDB` failure
/// is an error; a malformed or oversized manifest is the inner `Err`.
fn read_manifest(
    probe: &RocksDbSchemaProbe,
) -> Result<Result<BTreeMap<String, RecordedView>, String>, RocksDbSchemaProbeError> {
    let mut manifest = BTreeMap::new();
    let mut defect: Option<String> = None;
    let scan = probe.scan_prefix(
        CONSUMER_METADATA,
        CONSUMER_SCHEMA_KEY_PREFIX,
        MANIFEST_SCAN,
        |name, entry| {
            if defect.is_some() {
                return;
            }
            match decode_recorded_view(name, entry) {
                Ok((name, view)) => {
                    manifest.insert(name, view);
                }
                Err(reason) => defect = Some(reason),
            }
        },
    )?;
    if scan == ProbeScan::Exceeded {
        return Ok(Err(format!(
            "the consumer manifest exceeds {MAXIMUM_MANIFEST_VIEWS} entries, \
             {MAXIMUM_VIEW_NAME_BYTES}-byte names, {MAXIMUM_MANIFEST_ENTRY_BYTES}-byte entries, \
             or {MAXIMUM_MANIFEST_BYTES} bytes in all"
        )));
    }
    Ok(defect.map_or(Ok(manifest), Err))
}

/// Decodes one manifest entry, checking each length against the bytes left
/// before allocating for it.
///
/// The entry is a big-endian u16 schema, a big-endian u16 family count, and
/// that many families, each a big-endian u16 length and that many UTF-8
/// bytes, with nothing after them.
fn decode_recorded_view(name: &[u8], entry: &[u8]) -> Result<(String, RecordedView), String> {
    let name = std::str::from_utf8(name)
        .ok()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "a manifest view name is empty or not UTF-8".to_owned())?;
    let malformed = |what: &str| format!("manifest entry of view {name} {what}");
    let (schema, rest) = entry
        .split_first_chunk::<2>()
        .ok_or_else(|| malformed("is truncated"))?;
    let schema = u16::from_be_bytes(*schema);
    if schema == 0 {
        return Err(malformed("records schema zero"));
    }
    let (count, mut rest) = rest
        .split_first_chunk::<2>()
        .ok_or_else(|| malformed("is truncated"))?;
    let count = usize::from(u16::from_be_bytes(*count));
    // Each family takes at least its two length bytes, so a count the entry
    // cannot hold is refused before anything is allocated for it.
    let least_bytes = count.saturating_mul(2);
    if count > MAXIMUM_VIEW_FAMILIES || least_bytes > rest.len() {
        return Err(malformed("records more families than it holds"));
    }
    let mut column_families = Vec::with_capacity(count);
    for _ in 0..count {
        let (length, tail) = rest
            .split_first_chunk::<2>()
            .ok_or_else(|| malformed("is truncated"))?;
        let (family, tail) = tail
            .split_at_checked(usize::from(u16::from_be_bytes(*length)))
            .ok_or_else(|| malformed("is truncated"))?;
        let family = std::str::from_utf8(family)
            .ok()
            .filter(|family| !family.is_empty())
            .ok_or_else(|| malformed("names an empty or non-UTF-8 column family"))?;
        if column_families.iter().any(|seen| seen == family) {
            return Err(malformed("names a column family twice"));
        }
        column_families.push(family.to_owned());
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(malformed("has trailing bytes"));
    }
    column_families.sort_unstable();
    Ok((
        name.to_owned(),
        RecordedView {
            schema,
            column_families,
        },
    ))
}

/// Checks the manifest against the store's families and returns the families
/// that neither the container nor a recorded view owns.
fn physical_inventory(
    probe: &RocksDbSchemaProbe,
    manifest: &BTreeMap<String, RecordedView>,
) -> Result<Vec<String>, String> {
    let reserved: BTreeSet<&str> = CONTAINER_FAMILIES
        .into_iter()
        .chain([DEFAULT_COLUMN_FAMILY_NAME])
        .collect();
    let mut owners: BTreeMap<&str, &str> = BTreeMap::new();
    for (view, recorded) in manifest {
        for family in &recorded.column_families {
            if reserved.contains(family.as_str()) {
                return Err(format!(
                    "view {view} claims container column family {family}"
                ));
            }
            if let Some(other) = owners.insert(family, view) {
                return Err(format!(
                    "views {other} and {view} both claim column family {family}"
                ));
            }
            if probe.has_family(family) != Some(true) {
                return Err(format!("view {view} lacks its column family {family}"));
            }
        }
    }
    Ok(probe
        .column_families()
        .ok_or_else(|| "the probe did not list the container's column families".to_owned())?
        .iter()
        .filter(|family| {
            !reserved.contains(family.as_str()) && !owners.contains_key(family.as_str())
        })
        .cloned()
        .collect())
}

fn compare_with_bundle(
    bundled: &[MaterializedViewConsumerSchema],
    manifest: BTreeMap<String, RecordedView>,
) -> Vec<MaterializedViewSchemaEntry> {
    let mut views: BTreeMap<String, MaterializedViewSchemaEntry> = manifest
        .into_iter()
        .map(|(name, recorded)| {
            let entry = MaterializedViewSchemaEntry {
                name: name.clone(),
                recorded_schema: Some(recorded.schema),
                recorded_column_families: recorded.column_families,
                bundled_schema: None,
                state: MaterializedViewSchemaState::NotBundled,
            };
            (name, entry)
        })
        .collect();
    for consumer in bundled {
        let name = consumer.name.as_str();
        let declared: BTreeSet<&str> = consumer.column_families.iter().copied().collect();
        match views.get_mut(name) {
            None => {
                views.insert(
                    name.to_owned(),
                    MaterializedViewSchemaEntry {
                        name: name.to_owned(),
                        recorded_schema: None,
                        recorded_column_families: Vec::new(),
                        bundled_schema: Some(consumer.schema_version),
                        state: MaterializedViewSchemaState::NotRecorded,
                    },
                );
            }
            Some(entry) => {
                let exact = entry.recorded_schema == Some(consumer.schema_version)
                    && declared.len() == consumer.column_families.len()
                    && entry
                        .recorded_column_families
                        .iter()
                        .map(String::as_str)
                        .eq(declared.iter().copied());
                entry.bundled_schema = Some(consumer.schema_version);
                entry.state = if exact {
                    MaterializedViewSchemaState::Current
                } else {
                    MaterializedViewSchemaState::SchemaDiffers
                };
            }
        }
    }
    views.into_values().collect()
}

fn container_pre_baseline(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
    // A 0.x container records its format as exactly two big-endian bytes; no
    // Zinder release wrote format zero.
    let version = probe.read(CONSUMER_METADATA, STORE_FORMAT_VERSION_KEY, 2, |version| {
        <[u8; 2]>::try_from(version).is_ok_and(|version| u16::from_be_bytes(version) != 0)
    })?;
    if version != ProbeRecord::Inspected(true) {
        return Ok(false);
    }
    // A 0.x container records its views with its version, so a well-formed
    // manifest with at least one view whose families exist corroborates it.
    Ok(read_manifest(probe)?.is_ok_and(|manifest| {
        !manifest.is_empty()
            && manifest.values().all(|view| {
                view.column_families
                    .iter()
                    .all(|family| probe.has_family(family) == Some(true))
            })
    }))
}
