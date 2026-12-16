//! Pre-reset materialized-view container and its bundled views.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::Duration,
};

use eyre::{Result, ensure, eyre};
use parking_lot::RwLock;
use tempfile::TempDir;
use zinder_materialized_views::{
    MATERIALIZED_VIEW_STORE_FORMAT_VERSION, MaterializedViewStore, MaterializedViewStoreOptions,
};
use zinder_materializer::{MaterializedViewReplayConfig, MaterializedViewTailer};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbResourceBudget,
};
use zinder_testkit::{
    open_test_materialized_view_store_for_canonical, sample_regtest_upgrade_activations,
};

use super::{
    ArtifactProvenance, RocksDbSource, artifact_provenance, canonical, capture_or_read,
    draft_provenance, encode_json, merge_close_ranges, read_frozen, require_equal_outside,
    scenario, sha256_hex, volatile_ranges,
};

const ARTIFACT: &str = "materialized-views-rocksdb";
const FILE: &str = "materialized-views-rocksdb.json";
const METADATA_FAMILY: &str = "consumer_metadata";
const FORMAT_VERSION_KEY: &[u8] = b"\x00\x01schema_version";
const CONSUMER_SCHEMA_KEY_PREFIX: &[u8] = b"\x00\x03consumer_schema:";
/// Families the view container owns itself, apart from any view.
const VIEW_CONTAINER_FAMILIES: [&str; 4] = [
    "chain_event_cursor",
    "consumer_metadata",
    "default",
    "mempool_event_cursor",
];
/// Views whose pre-reset schema is 1, which a reset version 1 header must
/// not be confused with.
const LEGACY_VERSION_1_VIEWS: [&str; 4] = [
    "block_production_time",
    "commitment_root_search",
    "ironwood_migration",
    "value_pool_balance_history",
];

/// Replays the scenario's canonical store into every bundled view, as the
/// tailer of a fresh deployment does, and returns the closed view store path.
fn write_views(directory: &Path) -> Result<(std::path::PathBuf, canonical::WrittenCanonical)> {
    let writer = scenario::complete_history_writer()?;
    writer.record_spent_outputs()?;
    let (_, written) = canonical::capture_closed(canonical::WrittenCanonical { writer })?;
    std::fs::create_dir_all(directory)?;
    let activations = sample_regtest_upgrade_activations();
    let view_primary = open_test_materialized_view_store_for_canonical(written.path())?;
    let tail_canonical = RocksDbCanonicalSecondary::open_ready(
        written.path(),
        directory.join("tail-canonical"),
        &activations,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(scenario::REORG_WINDOW_BLOCKS)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    MaterializedViewTailer {
        canonical: Arc::new(RwLock::new(tail_canonical)),
        materialized_view_store: view_primary,
        config: MaterializedViewReplayConfig::DEFAULT,
        activations: Arc::new(activations),
        reorg_window_blocks: scenario::REORG_WINDOW_BLOCKS,
        chain_event_retention_window: Some(Duration::from_hours(168)),
        cursor_at_risk_warning: Duration::from_hours(24),
        volume_space_guard: None,
    }
    .catch_up()?;
    Ok((
        MaterializedViewStore::path_for_canonical(written.path()),
        written,
    ))
}

/// The container version and each bundled view's schema version.
fn compiled_versions() -> BTreeMap<String, u64> {
    let mut versions = BTreeMap::from([(
        "MATERIALIZED_VIEW_STORE_FORMAT_VERSION".to_owned(),
        u64::from(MATERIALIZED_VIEW_STORE_FORMAT_VERSION),
    )]);
    for consumer in MaterializedViewStore::bundled_consumers() {
        versions.insert(
            format!("view:{}", consumer.name.as_str()),
            u64::from(consumer.schema_version),
        );
    }
    versions
}

fn frozen() -> Result<RocksDbSource> {
    Ok(serde_json::from_slice(&read_frozen(ARTIFACT)?)?)
}

/// One view's frozen manifest: its schema version and owned families.
struct FrozenViewManifest {
    schema_version: u64,
    families: Vec<String>,
}

/// Parses a `consumer_schema` manifest: a big-endian `u16` schema version,
/// a `u16` family count, and each family as a `u16` length and its name.
fn parse_view_manifest(view: &str, manifest: &[u8]) -> Result<FrozenViewManifest> {
    let mut offset = 0;
    let mut take = |len: usize| -> Result<&[u8]> {
        let taken = manifest
            .get(offset..offset + len)
            .ok_or_else(|| eyre!("{view} manifest ends at {offset}"))?;
        offset += len;
        Ok(taken)
    };
    let mut read_u16 = || -> Result<u16> {
        let bytes = take(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    };
    let schema_version = u64::from(read_u16()?);
    let count = read_u16()?;
    let mut families = Vec::new();
    for _ in 0..count {
        let bytes = take(2)?;
        let len = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        families.push(String::from_utf8(take(len)?.to_vec())?);
    }
    ensure!(offset == manifest.len(), "{view} manifest has unread bytes");
    Ok(FrozenViewManifest {
        schema_version,
        families,
    })
}

/// Reads every view manifest the frozen source holds, by view name.
fn frozen_view_manifests(source: &RocksDbSource) -> Result<BTreeMap<String, FrozenViewManifest>> {
    let rows = source
        .families
        .get(METADATA_FAMILY)
        .ok_or_else(|| eyre!("missing family {METADATA_FAMILY}"))?;
    let mut manifests = BTreeMap::new();
    for (key, manifest) in rows {
        let key = hex::decode(key)?;
        let Some(view) = key.strip_prefix(CONSUMER_SCHEMA_KEY_PREFIX) else {
            continue;
        };
        let view = String::from_utf8(view.to_vec())?;
        let manifest = parse_view_manifest(&view, &hex::decode(manifest)?)?;
        manifests.insert(view, manifest);
    }
    Ok(manifests)
}

#[test]
fn materialized_view_source_carries_its_pre_reset_identity_bytes() -> Result<()> {
    let source = frozen()?;
    let recorded = artifact_provenance(ARTIFACT)?;
    let container = source.row(METADATA_FAMILY, FORMAT_VERSION_KEY)?;
    let container: [u8; 2] = container
        .as_slice()
        .try_into()
        .map_err(|_| eyre!("container version is not two bytes"))?;
    let container = u64::from(u16::from_be_bytes(container));
    ensure!(
        container > 1,
        "pre-reset container {container} collides with a reset version"
    );
    // The frozen rows, not the live bundle, define the view inventory: each
    // view records its schema version and owned families under its own key.
    let manifests = frozen_view_manifests(&source)?;
    let mut versions = BTreeMap::from([(
        "MATERIALIZED_VIEW_STORE_FORMAT_VERSION".to_owned(),
        container,
    )]);
    let mut owned = BTreeSet::from(VIEW_CONTAINER_FAMILIES.map(str::to_owned));
    for (view, manifest) in &manifests {
        versions.insert(format!("view:{view}"), manifest.schema_version);
        for family in &manifest.families {
            ensure!(
                owned.insert(family.clone()),
                "{view} claims {family}, which another view or the container owns"
            );
        }
    }
    ensure!(
        versions == recorded.source_versions,
        "frozen view inventory {versions:?} differs from provenance.json"
    );
    ensure!(
        owned.iter().eq(source.families.keys()),
        "frozen families {:?} differ from the views' owned families {owned:?}",
        source.families.keys().collect::<Vec<_>>()
    );
    let legacy: Vec<&str> = manifests
        .iter()
        .filter(|(_, manifest)| manifest.schema_version == 1)
        .map(|(view, _)| view.as_str())
        .collect();
    ensure!(
        legacy == LEGACY_VERSION_1_VIEWS,
        "views at schema 1 changed to {legacy:?}"
    );
    ensure!(
        source.empty_families() == recorded.empty_families,
        "views without a row changed to {:?}",
        source.empty_families()
    );
    Ok(())
}

#[test]
fn materialized_view_writer_still_produces_the_pre_reset_source() -> Result<()> {
    let directory = TempDir::new()?;
    let (first, _first_canonical) = write_views(&directory.path().join("first"))?;
    let first = RocksDbSource::capture(&first)?;
    let (second, _second_canonical) = write_views(&directory.path().join("second"))?;
    let second = RocksDbSource::capture(&second)?;
    let mut volatile = volatile_ranges(&first, &second)?;
    merge_close_ranges(&mut volatile);
    let frozen = capture_or_read(FILE, &encode_json(&first)?)?;
    draft_provenance(
        ARTIFACT,
        &ArtifactProvenance {
            file: FILE.to_owned(),
            sha256: sha256_hex(&frozen),
            source_versions: compiled_versions(),
            identity: String::new(),
            volatile: volatile.clone(),
            empty_families: first
                .empty_families()
                .into_iter()
                .map(str::to_owned)
                .collect(),
            embedded_versions: BTreeMap::new(),
        },
    )?;
    let frozen: RocksDbSource = serde_json::from_slice(&frozen)?;
    let recorded = artifact_provenance(ARTIFACT)?;
    ensure!(
        recorded.source_versions == compiled_versions(),
        "{ARTIFACT}: compiled versions {:?} differ from the pre-reset source. \
         Keep the frozen source and replace this check with its admission decision.",
        compiled_versions()
    );
    canonical::require_within(&volatile, &recorded.volatile)?;
    require_equal_outside(ARTIFACT, &frozen, &first, &recorded.volatile)
}

#[test]
fn materialized_view_source_is_admitted_by_the_pre_reset_reader() -> Result<()> {
    let directory = TempDir::new()?;
    let restored = directory.path().join("restored");
    frozen()?.restore(&restored)?;
    let (written, _canonical) = write_views(&directory.path().join("writer"))?;
    let open = |primary: &Path, secondary: &str| {
        MaterializedViewStore::open_explorer_views_secondary(
            primary,
            directory.path().join(secondary),
            MaterializedViewStoreOptions {
                sync_writes: false,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                reorg_policy: None,
            },
        )
        .map_err(eyre::Report::from)
    };
    let from_fixture = open(&restored, "fixture-secondary")?;
    let from_writer = open(&written, "writer-secondary")?;
    ensure!(
        from_fixture
            .consumer_identities()
            .eq(from_writer.consumer_identities()),
        "restored views admit different consumers"
    );
    let restored_keys = first_keys(&from_fixture)?;
    ensure!(
        restored_keys == first_keys(&from_writer)?,
        "restored first keys differ from the writer's"
    );
    ensure!(
        restored_keys.values().any(Option::is_some),
        "restored views hold no consumer row"
    );
    Ok(())
}

/// Reads the first key of every bundled view family from one snapshot.
fn first_keys(store: &MaterializedViewStore) -> Result<BTreeMap<&'static str, Option<Vec<u8>>>> {
    let snapshot = store.read_snapshot();
    MaterializedViewStore::bundled_consumers()
        .iter()
        .flat_map(|consumer| consumer.column_families.iter().copied())
        .map(|family| Ok((family, snapshot.first_consumer_key(family)?)))
        .collect()
}
