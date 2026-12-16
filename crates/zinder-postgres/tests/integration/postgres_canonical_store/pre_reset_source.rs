//! Pre-reset PostgreSQL canonical source for the format admission work in
//! issue #1106.
//!
//! The fixture keeps the production DDL, every row of every table as JSON,
//! and the settled segment blobs. It lives with the `RocksDB` sources in
//! `zinder-testkit`; that directory's README describes the checks. The
//! frozen-source check runs without a database. Capture, writer equivalence,
//! and reader admission need `ZINDER_TEST_POSTGRES_DATABASE_URL`.
//!
//! The table helpers here also serve the PostgreSQL wallet source.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path},
};

use eyre::{Result, WrapErr as _, ensure, eyre};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};
use zinder_postgres::{CANONICAL_SCHEMA_FORMAT_VERSION_U16, render_schema_ddl};

use super::*;

const ARTIFACT: &str = "postgres-canonical";
const FILE: &str = "postgres-canonical.json";
const FIXTURE_DIRECTORY: &str = "../zinder-testkit/tests/fixtures/pre-reset";
/// Schema name the frozen DDL is rendered for. Restore substitutes its own.
const SOURCE_SCHEMA: &str = "zinder_pre_reset_source";
const SEGMENT_BLOCKS: u32 = 2;
const TIP: u32 = 5;
const CREATED_AT: u64 = 1_700_000_000_000;
/// Version columns of the single `store_metadata` row. Construction manifest
/// version 1 and the digest versions 1 predate any reset header.
const METADATA_VERSION_COLUMNS: [&str; 4] = [
    "schema_version",
    "construction_manifest_version",
    "sequence_digest_version",
    "visible_sequence_digest_version",
];

/// The production DDL, every table's rows, and the segment blobs.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PostgresSource {
    /// DDL rendered by `render_schema_ddl` for [`SOURCE_SCHEMA`].
    ddl: String,
    /// Rows of each table as `row_to_json` objects in text order.
    tables: BTreeMap<String, Vec<Value>>,
    /// Segment blob files by path relative to the blob root, hex encoded.
    segment_blobs: BTreeMap<String, String>,
}

/// Rows of each table as `row_to_json` objects, sorted by their text.
pub(crate) type FrozenTables = BTreeMap<String, Vec<Value>>;

pub(crate) fn fixture_path(file: &str) -> std::path::PathBuf {
    Path::new(FIXTURE_DIRECTORY).join(file)
}

pub(crate) fn capturing() -> bool {
    std::env::var("ZINDER_TEST_WRITE_PRE_RESET_FIXTURES").as_deref() == Ok("1")
}

/// Reads the `provenance.json` entry of `artifact`.
pub(crate) fn recorded_entry(artifact: &str) -> Result<Value> {
    let path = fixture_path("provenance.json");
    let provenance: Value = serde_json::from_slice(
        &fs::read(&path).wrap_err_with(|| format!("reading {}", path.display()))?,
    )?;
    provenance["artifacts"]
        .get(artifact)
        .cloned()
        .ok_or_else(|| eyre!("provenance.json has no entry for {artifact}"))
}

fn recorded() -> Result<Value> {
    recorded_entry(ARTIFACT)
}

/// Reads a frozen fixture and checks it against its recorded digest.
pub(crate) fn read_frozen(artifact: &str, file: &str) -> Result<Vec<u8>> {
    let bytes = fs::read(fixture_path(file))?;
    ensure!(
        recorded_entry(artifact)?["sha256"].as_str() == Some(&hex::encode(Sha256::digest(&bytes))),
        "{file} differs from its recorded digest; pre-reset sources are immutable"
    );
    Ok(bytes)
}

fn frozen() -> Result<PostgresSource> {
    Ok(serde_json::from_slice(&read_frozen(ARTIFACT, FILE)?)?)
}

fn compiled_versions() -> BTreeMap<String, u64> {
    BTreeMap::from([(
        "CANONICAL_SCHEMA_FORMAT_VERSION".to_owned(),
        u64::from(CANONICAL_SCHEMA_FORMAT_VERSION_U16),
    )])
}

/// Builds four blocks with two-block segments, appends a fifth, and
/// replaces it, as the production writer does.
async fn write_store(env: &PostgresTestEnv) -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), TIP - 1, 1, true)?;
    let build_tip = BlockId::new(
        BlockHeight::new(TIP - 1),
        blocks[3].facts.block_header.block_hash,
    );
    let settled_tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("pre-reset-source", SEGMENT_BLOCKS, Duration::from_secs(60)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (mut writer, _) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(CREATED_AT),
            &activations,
        )
        .await?;
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: build_synthetic_block(TIP, 1, build_tip.hash, true)?,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(CREATED_AT + 1),
            },
            &activations,
        )
        .await?;
    writer
        .commit_live_replacement(
            BlockHeight::new(TIP),
            vec![(
                build_synthetic_block(TIP, 9, build_tip.hash, true)?,
                Vec::new(),
            )],
            &activations,
            UnixTimestampMillis::new(CREATED_AT + 2),
        )
        .await?;
    writer.release_lease().await?;
    Ok(())
}

async fn connect(env: &PostgresTestEnv) -> Result<tokio_postgres::Client> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// Reads every row of every base table in `schema`.
pub(crate) async fn capture_tables(
    client: &tokio_postgres::Client,
    schema: &str,
) -> Result<FrozenTables> {
    let names = client
        .query(
            "SELECT table_name::text FROM information_schema.tables \
             WHERE table_schema = $1 AND table_type = 'BASE TABLE' ORDER BY 1",
            &[&schema],
        )
        .await?;
    let mut tables = BTreeMap::new();
    for name in names {
        let name: String = name.get(0);
        let rows = client
            .query(
                &format!("SELECT row_to_json(t)::text FROM \"{schema}\".\"{name}\" t"),
                &[],
            )
            .await?;
        let mut encoded: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
        encoded.sort();
        let rows = encoded
            .iter()
            .map(|row| serde_json::from_str(row))
            .collect::<Result<Vec<Value>, _>>()?;
        tables.insert(name, rows);
    }
    Ok(tables)
}

/// Inserts frozen rows into the tables of `schema`, which must exist.
///
/// A table is filled only after every table its foreign keys reference.
pub(crate) async fn insert_tables(
    client: &tokio_postgres::Client,
    schema: &str,
    tables: &FrozenTables,
) -> Result<()> {
    let references = client
        .query(
            "SELECT child.relname::text, parent.relname::text FROM pg_constraint k \
             JOIN pg_class child ON child.oid = k.conrelid \
             JOIN pg_class parent ON parent.oid = k.confrelid \
             JOIN pg_namespace n ON n.oid = k.connamespace \
             WHERE k.contype = 'f' AND n.nspname = $1 AND k.conrelid <> k.confrelid",
            &[&schema],
        )
        .await?;
    let mut parents: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for reference in references {
        parents
            .entry(reference.get(0))
            .or_default()
            .insert(reference.get(1));
    }
    let mut filled = BTreeSet::new();
    while filled.len() < tables.len() {
        let ready: Vec<&String> = tables
            .keys()
            .filter(|table| !filled.contains(*table))
            .filter(|table| {
                parents
                    .get(*table)
                    .is_none_or(|needed| needed.iter().all(|parent| filled.contains(parent)))
            })
            .collect();
        ensure!(!ready.is_empty(), "foreign keys in {schema} form a cycle");
        for table in ready {
            let statement = format!(
                "INSERT INTO \"{schema}\".\"{table}\" OVERRIDING SYSTEM VALUE \
                 SELECT * FROM json_populate_record(NULL::\"{schema}\".\"{table}\", $1::text::json)"
            );
            for row in &tables[table] {
                client.execute(&statement, &[&row.to_string()]).await?;
            }
            filled.insert(table.clone());
        }
    }
    Ok(())
}

/// Names the tables the writer left without a row.
pub(crate) fn empty_tables(tables: &FrozenTables) -> Vec<&str> {
    tables
        .iter()
        .filter(|(_, rows)| rows.is_empty())
        .map(|(table, _)| table.as_str())
        .collect()
}

async fn capture(env: &PostgresTestEnv) -> Result<PostgresSource> {
    let client = connect(env).await?;
    let tables = capture_tables(&client, &env.schema_name).await?;
    let mut segment_blobs = BTreeMap::new();
    capture_blobs(
        env.segment_dir.path(),
        env.segment_dir.path(),
        &mut segment_blobs,
    )?;
    Ok(PostgresSource {
        ddl: render_schema_ddl(SOURCE_SCHEMA),
        tables,
        segment_blobs,
    })
}

fn capture_blobs(
    root: &Path,
    directory: &Path,
    blobs: &mut BTreeMap<String, String>,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            capture_blobs(root, &path, blobs)?;
        } else {
            let relative = path
                .strip_prefix(root)?
                .to_str()
                .ok_or_else(|| eyre!("non-UTF-8 blob path"))?
                .to_owned();
            blobs.insert(relative, hex::encode(fs::read(&path)?));
        }
    }
    Ok(())
}

/// Names the `table.column` values that differ between two writer runs.
pub(crate) fn volatile_columns(
    first: &FrozenTables,
    second: &FrozenTables,
) -> Result<BTreeSet<String>> {
    ensure!(
        first.keys().eq(second.keys()),
        "two writer runs created different tables"
    );
    let mut volatile = BTreeSet::new();
    for (table, rows) in first {
        let other = &second[table];
        ensure!(
            rows.len() == other.len(),
            "{table}: two runs wrote different row counts"
        );
        let columns: BTreeSet<&String> = rows
            .iter()
            .chain(other)
            .filter_map(Value::as_object)
            .flat_map(Map::keys)
            .collect();
        for column in columns {
            let values = |rows: &[Value]| {
                let mut column_values: Vec<String> =
                    rows.iter().map(|row| row[column].to_string()).collect();
                column_values.sort();
                column_values
            };
            if values(rows) != values(other) {
                volatile.insert(format!("{table}.{column}"));
            }
        }
    }
    Ok(volatile)
}

/// Nulls the volatile columns and sorts each table's rows again.
pub(crate) fn stable_rows(
    tables: &FrozenTables,
    volatile: &BTreeSet<String>,
) -> BTreeMap<String, Vec<String>> {
    tables
        .iter()
        .map(|(table, rows)| {
            let mut stable: Vec<String> = rows
                .iter()
                .map(|row| {
                    let mut row = row.clone();
                    if let Some(columns) = row.as_object_mut() {
                        for (column, cell) in columns.iter_mut() {
                            if volatile.contains(&format!("{table}.{column}")) {
                                *cell = Value::Null;
                            }
                        }
                    }
                    row.to_string()
                })
                .collect();
            stable.sort();
            (table.clone(), stable)
        })
        .collect()
}

/// The `table.column` names `provenance.json` records as volatile.
pub(crate) fn recorded_volatile(artifact: &str) -> Result<BTreeSet<String>> {
    Ok(recorded_entry(artifact)?["volatile"]
        .as_object()
        .map_or_else(BTreeSet::new, |entries| {
            entries
                .keys()
                .filter_map(|entry| entry.strip_prefix("column:"))
                .map(str::to_owned)
                .collect()
        }))
}

/// Writes the fixture when capturing and it is missing, reads it back, and
/// writes a draft provenance entry to the ignored `.tmp` directory.
pub(crate) fn capture_or_read(
    artifact: &str,
    file: &str,
    fresh: &impl Serialize,
    draft: impl FnOnce(&[u8]) -> Result<Value>,
) -> Result<Vec<u8>> {
    let path = fixture_path(file);
    if capturing() && !path.try_exists()? {
        let mut encoded = serde_json::to_vec_pretty(fresh)?;
        encoded.push(b'\n');
        fs::write(&path, encoded)?;
    }
    let frozen = fs::read(&path).wrap_err_with(|| {
        format!(
            "reading {}; capture with ZINDER_TEST_WRITE_PRE_RESET_FIXTURES=1",
            path.display()
        )
    })?;
    if capturing() {
        let directory = Path::new("../../.tmp/pre-reset-provenance");
        fs::create_dir_all(directory)?;
        fs::write(
            directory.join(format!("{artifact}.json")),
            serde_json::to_vec_pretty(&draft(&frozen)?)?,
        )?;
    }
    Ok(frozen)
}

/// Starts a draft provenance entry from what one capture observed.
pub(crate) fn draft_entry(
    file: &str,
    frozen: &[u8],
    source_versions: &BTreeMap<String, u64>,
    tables: &FrozenTables,
    volatile: &BTreeSet<String>,
) -> Value {
    serde_json::json!({
        "file": file,
        "sha256": hex::encode(Sha256::digest(frozen)),
        "source_versions": source_versions,
        "identity": "",
        "volatile": volatile
            .iter()
            .map(|column| (format!("column:{column}"), Vec::<(usize, usize)>::new()))
            .collect::<BTreeMap<_, _>>(),
        "empty_families": empty_tables(tables),
    })
}

/// Reads each `store_metadata` version column from the frozen row, keyed
/// as `provenance.json` records them.
fn embedded_versions(metadata: &Value) -> Result<BTreeMap<String, u64>> {
    METADATA_VERSION_COLUMNS
        .iter()
        .map(|column| {
            let number = metadata[column]
                .as_u64()
                .ok_or_else(|| eyre!("store_metadata has no {column}"))?;
            Ok((format!("store_metadata.{column}"), number))
        })
        .collect()
}

#[test]
fn postgres_canonical_source_carries_its_pre_reset_identity() -> Result<()> {
    let source = frozen()?;
    let recorded = recorded()?;
    // Read the versions from the frozen row, not through the production reader.
    let [metadata] = source
        .tables
        .get("store_metadata")
        .map(Vec::as_slice)
        .ok_or_else(|| eyre!("frozen source has no store_metadata table"))?
    else {
        return Err(eyre!("store_metadata must hold exactly one row"));
    };
    let versions = embedded_versions(metadata)?;
    let recorded_versions: BTreeMap<String, u64> =
        serde_json::from_value(recorded["embedded_versions"].clone())?;
    ensure!(
        versions == recorded_versions,
        "frozen store_metadata versions {versions:?} differ from provenance.json"
    );
    let schema = versions
        .get("store_metadata.schema_version")
        .copied()
        .unwrap_or_default();
    ensure!(
        Some(schema) == recorded["source_versions"]["CANONICAL_SCHEMA_FORMAT_VERSION"].as_u64(),
        "store_metadata schema {schema} differs from provenance.json"
    );
    ensure!(
        schema > 1,
        "pre-reset schema {schema} collides with a reset version"
    );
    // The identity is a fresh UUID per store, so only its shape is frozen.
    let identity = metadata["canonical_identity"]
        .as_str()
        .and_then(|identity| identity.strip_prefix("canonical:"))
        .ok_or_else(|| eyre!("canonical_identity lost its canonical: prefix"))?;
    ensure!(
        identity.len() == 36
            && identity.char_indices().all(|(index, character)| {
                if matches!(index, 8 | 13 | 18 | 23) {
                    character == '-'
                } else {
                    character.is_ascii_hexdigit()
                }
            }),
        "canonical_identity {identity} is not a UUID"
    );
    let empty = empty_tables(&source.tables);
    ensure!(
        Some(empty.iter().map(|table| Value::from(*table)).collect())
            == recorded["empty_families"].as_array().cloned(),
        "tables without a row changed to {empty:?}"
    );
    for table in source.tables.keys() {
        ensure!(
            source.ddl.contains(&format!(
                "CREATE TABLE IF NOT EXISTS {SOURCE_SCHEMA}.{table} ("
            )),
            "frozen DDL does not create {table}"
        );
    }
    ensure!(
        !source.segment_blobs.is_empty(),
        "frozen source has no settled segment blob"
    );
    require_row_digest_versions(&source, &recorded_versions)?;
    require_catalogued_blobs(&source)
}

/// Sequence digest version columns outside `store_metadata`, each with the
/// recorded `store_metadata` version it must equal.
///
/// The writer fills a `chain_epoch` row's settled and visible digests from the
/// same values it writes to `store_metadata`, and a catalog row's end digest
/// is the settled sequence digest at the segment's end. The reader decodes
/// all of them as one sequence digest version.
const ROW_DIGEST_VERSIONS: [(&str, &str, &str); 3] = [
    (
        "chain_epoch",
        "sequence_digest_version",
        "store_metadata.sequence_digest_version",
    ),
    (
        "chain_epoch",
        "visible_sequence_digest_version",
        "store_metadata.visible_sequence_digest_version",
    ),
    (
        "settled_segment_catalog",
        "end_sequence_digest_version",
        "store_metadata.sequence_digest_version",
    ),
];

/// Checks every frozen row's sequence digest version against the version
/// `provenance.json` records, reading the rows rather than the store.
fn require_row_digest_versions(
    source: &PostgresSource,
    recorded_versions: &BTreeMap<String, u64>,
) -> Result<()> {
    for (table, column, evidence) in ROW_DIGEST_VERSIONS {
        let expected = recorded_versions
            .get(evidence)
            .copied()
            .ok_or_else(|| eyre!("provenance.json records no {evidence}"))?;
        let rows = source
            .tables
            .get(table)
            .filter(|rows| !rows.is_empty())
            .ok_or_else(|| eyre!("frozen source has no {table} row"))?;
        for row in rows {
            let version = row[column]
                .as_u64()
                .ok_or_else(|| eyre!("a {table} row has no {column}"))?;
            ensure!(
                version == expected,
                "{table}.{column} {version} differs from the recorded {evidence} {expected}"
            );
        }
    }
    Ok(())
}

#[test]
fn postgres_canonical_row_digest_check_refuses_changed_versions() -> Result<()> {
    let recorded_versions: BTreeMap<String, u64> =
        serde_json::from_value(recorded()?["embedded_versions"].clone())?;
    require_row_digest_versions(&frozen()?, &recorded_versions)?;
    for (table, column, evidence) in ROW_DIGEST_VERSIONS {
        let mut changed = frozen()?;
        let rows = changed
            .tables
            .get_mut(table)
            .ok_or_else(|| eyre!("frozen source has no {table} table"))?;
        let last = rows
            .last_mut()
            .ok_or_else(|| eyre!("frozen source has no {table} row"))?;
        last[column] = Value::from(2);
        let mut missing = frozen()?;
        if let Some(row) = missing
            .tables
            .get_mut(table)
            .and_then(|rows| rows.first_mut())
            .and_then(Value::as_object_mut)
        {
            row.remove(column);
        }
        let mut empty = frozen()?;
        empty.tables.insert(table.to_owned(), Vec::new());
        let mut other_evidence = recorded_versions.clone();
        other_evidence.insert(evidence.to_owned(), 2);
        let mut no_evidence = recorded_versions.clone();
        no_evidence.remove(evidence);
        for (description, source, versions) in [
            ("a changed row version", &changed, &recorded_versions),
            ("a row without the column", &missing, &recorded_versions),
            ("a table without rows", &empty, &recorded_versions),
            ("a different recorded version", &frozen()?, &other_evidence),
            ("no recorded version", &frozen()?, &no_evidence),
        ] {
            ensure!(
                require_row_digest_versions(source, versions).is_err(),
                "the row digest check accepted {description} for {table}.{column}"
            );
        }
    }
    Ok(())
}

/// The artifacts each settled segment catalog row names by content digest.
const SEGMENT_ARTIFACTS: [&str; 3] = ["raw_block", "shielded", "supplement"];

/// Checks that the frozen segment blobs are content addressed and are
/// exactly the ones the frozen catalog names.
///
/// Each blob lives at `<first byte>/<SHA-256>.zseg` named by the SHA-256 of
/// its bytes, and each catalog row binds every artifact's content digest and
/// byte length. The check reads the frozen rows and bytes, not the store.
fn require_catalogued_blobs(source: &PostgresSource) -> Result<()> {
    let catalog = source
        .tables
        .get("settled_segment_catalog")
        .filter(|rows| !rows.is_empty())
        .ok_or_else(|| eyre!("frozen source has no settled segment catalog row"))?;
    let mut catalogued = BTreeMap::new();
    for row in catalog {
        for artifact in SEGMENT_ARTIFACTS {
            let digest = row[format!("{artifact}_content_sha256")]
                .as_str()
                .and_then(|digest| digest.strip_prefix("\\x"))
                .filter(|digest| {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                })
                .ok_or_else(|| eyre!("a catalog row has no {artifact} content digest"))?;
            let byte_len = row[format!("{artifact}_byte_len")]
                .as_u64()
                .ok_or_else(|| eyre!("a catalog row has no {artifact} byte length"))?;
            let path = format!("{}/{digest}.zseg", &digest[..2]);
            ensure!(
                catalogued.insert(path.clone(), byte_len).is_none(),
                "the catalog names {path} twice"
            );
        }
    }
    let mut stored = BTreeMap::new();
    for (path, encoded) in &source.segment_blobs {
        let bytes = hex::decode(encoded)?;
        let digest = hex::encode(Sha256::digest(&bytes));
        ensure!(
            *path == format!("{}/{digest}.zseg", &digest[..2]),
            "segment blob {path} is not addressed by its content digest {digest}"
        );
        stored.insert(path.clone(), u64::try_from(bytes.len())?);
    }
    ensure!(
        stored == catalogued,
        "segment blobs {stored:?} differ from the catalog's {catalogued:?}"
    );
    Ok(())
}

#[test]
fn postgres_canonical_blob_check_refuses_uncatalogued_or_changed_blobs() -> Result<()> {
    let source = frozen()?;
    require_catalogued_blobs(&source)?;
    let (path, encoded) = source
        .segment_blobs
        .iter()
        .next()
        .ok_or_else(|| eyre!("frozen source has no segment blob"))?;
    let mut changed_bytes = frozen()?;
    let mut bytes = hex::decode(encoded)?;
    bytes.push(0);
    changed_bytes
        .segment_blobs
        .insert(path.clone(), hex::encode(bytes));
    let mut renamed = frozen()?;
    renamed.segment_blobs.remove(path);
    renamed
        .segment_blobs
        .insert(format!("{path}.renamed"), encoded.clone());
    let mut extra = frozen()?;
    let extra_bytes = b"uncatalogued";
    let digest = hex::encode(Sha256::digest(extra_bytes));
    extra.segment_blobs.insert(
        format!("{}/{digest}.zseg", &digest[..2]),
        hex::encode(extra_bytes),
    );
    let mut changed_length = frozen()?;
    for row in changed_length
        .tables
        .get_mut("settled_segment_catalog")
        .into_iter()
        .flatten()
    {
        row["shielded_byte_len"] = Value::from(1);
    }
    for (description, changed) in [
        ("a blob whose bytes changed", changed_bytes),
        ("a blob under another name", renamed),
        ("a blob the catalog does not name", extra),
        (
            "a catalog byte length the blob does not have",
            changed_length,
        ),
    ] {
        ensure!(
            require_catalogued_blobs(&changed).is_err(),
            "the blob check accepted {description}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_canonical_writer_still_produces_the_pre_reset_source() -> Result<()> {
    let first_env = PostgresTestEnv::setup("pre_reset_first").await?;
    write_store(&first_env).await?;
    let first = capture(&first_env).await?;
    let second_env = PostgresTestEnv::setup("pre_reset_second").await?;
    write_store(&second_env).await?;
    let second = capture(&second_env).await?;
    let observed = volatile_columns(&first.tables, &second.tables)?;
    let frozen: PostgresSource =
        serde_json::from_slice(&capture_or_read(ARTIFACT, FILE, &first, |frozen| {
            Ok(draft_entry(
                FILE,
                frozen,
                &compiled_versions(),
                &first.tables,
                &observed,
            ))
        })?)?;
    let recorded_versions: BTreeMap<String, u64> =
        serde_json::from_value(recorded()?["source_versions"].clone())?;
    ensure!(
        recorded_versions == compiled_versions(),
        "{ARTIFACT}: compiled versions {:?} differ from the pre-reset source. \
         Keep the frozen source and replace this check with its admission decision.",
        compiled_versions()
    );
    let volatile = recorded_volatile(ARTIFACT)?;
    ensure!(
        observed.is_subset(&volatile),
        "columns {:?} vary between writer runs but are not recorded as volatile",
        observed.difference(&volatile).collect::<Vec<_>>()
    );
    ensure!(
        frozen.ddl == first.ddl,
        "{ARTIFACT}: the production DDL changed. \
         Keep the frozen source and replace this check with its admission decision."
    );
    ensure!(
        stable_rows(&frozen.tables, &volatile) == stable_rows(&first.tables, &volatile)
            && frozen.segment_blobs == first.segment_blobs,
        "{ARTIFACT}: the writer no longer produces the pre-reset rows or blobs. \
         Keep the frozen source and replace this check with its admission decision."
    );
    first_env.cleanup().await?;
    second_env.cleanup().await
}

/// Recreates the frozen schema, rows, and blobs in `env`.
async fn restore(source: &PostgresSource, env: &PostgresTestEnv) -> Result<()> {
    let client = connect(env).await?;
    client
        .batch_execute(&source.ddl.replace(SOURCE_SCHEMA, &env.schema_name))
        .await?;
    insert_tables(&client, &env.schema_name, &source.tables).await?;
    for (relative, encoded) in &source.segment_blobs {
        let relative = Path::new(relative);
        ensure!(
            relative
                .components()
                .all(|part| matches!(part, Component::Normal(_))),
            "segment blob path escapes the blob root"
        );
        let target = env.segment_dir.path().join(relative);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(target, hex::decode(encoded)?)?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_canonical_source_is_admitted_by_the_pre_reset_reader() -> Result<()> {
    let restored_env = PostgresTestEnv::setup("pre_reset_restored").await?;
    restore(&frozen()?, &restored_env).await?;
    let writer_env = PostgresTestEnv::setup("pre_reset_writer").await?;
    write_store(&writer_env).await?;
    let (fixture_reader, from_fixture, _) =
        PostgresCanonicalReader::open(restored_env.reader_config(Network::ZcashRegtest, true))
            .await?;
    let (writer_reader, from_writer, _) =
        PostgresCanonicalReader::open(writer_env.reader_config(Network::ZcashRegtest, true))
            .await?;
    let tip = from_fixture.event_fence().visible_tip();
    ensure!(
        tip.height == BlockHeight::new(TIP),
        "restored tip is {tip:?}"
    );
    ensure!(
        format!("{:?}", from_fixture.event_fence()) == format!("{:?}", from_writer.event_fence()),
        "restored fence differs from the writer's"
    );
    let heights: Vec<BlockHeight> = (1..=TIP).map(BlockHeight::new).collect();
    let restored_headers = from_fixture.block_headers_at(&heights).await?;
    ensure!(
        restored_headers.iter().all(Option::is_some)
            && restored_headers == from_writer.block_headers_at(&heights).await?,
        "restored block headers differ from the writer's"
    );
    for height in heights {
        let restored_block = from_fixture.compact_block_at(height).await?;
        ensure!(
            restored_block.is_some(),
            "restored store has no block at {height:?}"
        );
        ensure!(
            format!("{restored_block:?}")
                == format!("{:?}", from_writer.compact_block_at(height).await?)
                && format!("{:?}", from_fixture.block_blob_at(height).await?)
                    == format!("{:?}", from_writer.block_blob_at(height).await?),
            "restored block at {height:?} differs from the writer's"
        );
    }
    drop((fixture_reader, from_fixture, writer_reader, from_writer));
    restored_env.cleanup().await?;
    writer_env.cleanup().await
}
