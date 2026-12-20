//! `zinder migrate status` and `zinder migrate plan` through the real binary.
//!
//! The `RocksDB` fixtures write the
//! header file with their own encoder, independent of the adapter, and every
//! inspection must leave the store byte-for-byte unchanged.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use eyre::{Result, ensure, eyre};
use serde_json::{Value as JsonDocument, json};
use sha2::{Digest as _, Sha256};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
};

use zinder_core::Network;

const REGTEST: &str = "zcash-regtest";
const CHECKSUM: [u8; 32] = [0x5a; 32];

/// Runs `zinder migrate` with a cleared environment against the
/// canonical store at `store`, selected through `storage.path`, under the
/// `light-wallet` preset so canonical-only tests never inspect a wallet path.
fn migrate(args: &[&str], network: Option<&str>, store: &Path) -> Result<Output> {
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command
        .env_clear()
        .env("ZINDER_DEPLOYMENT__PRESET", "light-wallet")
        .env("ZINDER_STORAGE__PATH", store)
        .arg("migrate")
        .args(args);
    if let Some(network) = network {
        command.env("ZINDER_NETWORK__NAME", network);
    }
    Ok(command.output()?)
}

fn succeeded(output: Output) -> Result<Vec<u8>> {
    ensure!(
        output.status.success(),
        "zinder migrate failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output.stdout)
}

fn status_json(network: &str, store: &Path) -> Result<JsonDocument> {
    let stdout = succeeded(migrate(&["status", "--json"], Some(network), store)?)?;
    Ok(serde_json::from_slice(&stdout)?)
}

/// Every file under `root` with its length and SHA-256.
fn fingerprint(root: &Path) -> Result<BTreeMap<PathBuf, (u64, Vec<u8>)>> {
    let mut files = BTreeMap::new();
    if !root.exists() {
        return Ok(files);
    }
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let contents = fs::read(&path)?;
                files.insert(
                    path.strip_prefix(root)?.to_path_buf(),
                    (contents.len() as u64, Sha256::digest(&contents).to_vec()),
                );
            }
        }
    }
    Ok(files)
}

/// The three renderings of one inspection.
struct Inspected {
    json: JsonDocument,
    status: String,
    plan: String,
}

impl Inspected {
    /// Both text renderings carry `line` exactly.
    fn texts_contain_line(&self, line: &str) -> Result<()> {
        for text in [&self.status, &self.plan] {
            ensure!(
                text.lines().any(|candidate| candidate == line),
                "missing {line:?}:\n{text}"
            );
        }
        Ok(())
    }
}

/// Runs `status --json`, `status`, and `plan`, proving none changed the
/// store.
fn inspect_unchanged(network: &str, store: &Path) -> Result<Inspected> {
    let before = fingerprint(store)?;
    let existed = store.exists();
    let json = status_json(network, store)?;
    let status = String::from_utf8(succeeded(migrate(&["status"], Some(network), store)?)?)?;
    let plan = String::from_utf8(succeeded(migrate(&["plan"], Some(network), store)?)?)?;
    ensure!(store.exists() == existed, "inspection created the store");
    ensure!(
        fingerprint(store)? == before,
        "inspection changed the store"
    );
    Ok(Inspected { json, status, plan })
}

fn header_bytes(network: Network, schema: u16, floor: u16) -> Vec<u8> {
    framed_header("canonical", network.id(), schema, floor)
}

/// The frozen header frame around arbitrary, possibly defective, fields.
fn framed_header(identity: &str, network_id: u32, schema: u16, floor: u16) -> Vec<u8> {
    let mut encoded = b"ZNDRSH01".to_vec();
    encoded.push(u8::try_from(identity.len()).unwrap_or(u8::MAX));
    encoded.extend_from_slice(identity.as_bytes());
    encoded.extend_from_slice(&network_id.to_be_bytes());
    encoded.extend_from_slice(&schema.to_be_bytes());
    encoded.extend_from_slice(&floor.to_be_bytes());
    encoded
}

fn journal_bytes(from: u16, to: u16, floor: u16, progress: Option<(u64, u64)>) -> Vec<u8> {
    let mut encoded = b"ZNDRMJNL".to_vec();
    for schema in [from, to, floor] {
        encoded.extend_from_slice(&schema.to_be_bytes());
    }
    encoded.extend_from_slice(&CHECKSUM);
    // The step is blocking.
    encoded.push(0);
    match progress {
        None => encoded.push(0),
        Some((completed, total)) => {
            encoded.push(1);
            encoded.extend_from_slice(&completed.to_be_bytes());
            encoded.extend_from_slice(&total.to_be_bytes());
        }
    }
    encoded
}

/// A store at `<data_dir>/canonical` whose header file records `header`,
/// no unfinished rebuild, and `journal`, beside a damaged database that
/// no inspection may read.
fn rocksdb_store(header: &[u8], journal: &[u8]) -> Result<tempfile::TempDir> {
    let data_dir = tempfile::tempdir()?;
    let store = data_dir.path().join("canonical");
    fs::create_dir(&store)?;
    let mut encoded = header.to_vec();
    encoded.push(0);
    encoded.extend_from_slice(journal);
    let mut checksum = Sha256::new();
    checksum.update(b"zinder.store-header.file.v1\0");
    checksum.update(&encoded);
    encoded.extend_from_slice(&checksum.finalize());
    fs::write(store.join("store-header.v1.bin"), encoded)?;
    fs::write(store.join("CURRENT"), b"damaged")?;
    Ok(data_dir)
}

fn field<'a>(document: &'a JsonDocument, pointer: &str) -> Result<&'a JsonDocument> {
    document
        .pointer(pointer)
        .ok_or_else(|| eyre!("status document has no {pointer}: {document}"))
}

#[test]
fn status_document_keeps_the_shared_key_order() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let output = migrate(
        &["status", "--json"],
        Some(REGTEST),
        &data_dir.path().join("canonical"),
    )?;
    let stdout = String::from_utf8(succeeded(output)?)?;
    // The pretty printer indents top-level keys by exactly two spaces,
    // so these lines are the document's keys in printed order.
    let printed: Vec<&str> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("  \""))
        .filter_map(|line| line.split_once("\":").map(|(key, _)| key))
        .collect();
    let expected = [
        "engine",
        "identity",
        "network",
        "binary_schema",
        "store",
        "journal",
        "rebuild",
        "rebuild_trigger",
        "staged",
        "staged_source",
        "staged_standing",
        "replacement_request",
        "proposed_replacement_request",
        "outcome",
        "code",
        "serving",
        "actor",
        "command",
        "work",
        "target",
        "plan",
        "rebuild_requirements",
        "unmet",
        "remedy",
        "refusal",
    ];
    ensure!(
        printed == expected,
        "top-level keys differ from the shared document: {printed:?}\n{stdout}"
    );
    Ok(())
}

#[test]
fn missing_store_waits_for_the_writer_and_is_not_created() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(field(status, "/engine")?, "rocksdb");
    assert_eq!(field(status, "/network")?, REGTEST);
    assert_eq!(field(status, "/store")?, &json!({ "state": "empty" }));
    assert_eq!(field(status, "/outcome")?, "pending");
    assert_eq!(field(status, "/code")?, "STORE_UNINITIALIZED");
    assert_eq!(field(status, "/actor")?, "store_writer");
    assert_eq!(field(status, "/work")?, "initialize");
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    assert_eq!(field(status, "/plan")?, &JsonDocument::Null);
    assert_eq!(field(status, "/staged")?, &JsonDocument::Null);
    assert_eq!(field(status, "/rebuild_requirements")?, &JsonDocument::Null);
    // A canonical store has no derived generation to replace or serve.
    for key in [
        "rebuild_trigger",
        "staged_source",
        "staged_standing",
        "replacement_request",
        "proposed_replacement_request",
        "serving",
    ] {
        assert_eq!(field(status, &format!("/{key}"))?, &JsonDocument::Null);
    }
    ensure!(plan.contains("Next actor:  the canonical writer"), "{plan}");
    ensure!(
        plan.contains("Downtime:    unknown (not measured)"),
        "{plan}"
    );
    ensure!(
        plan.contains("Space:       unknown (not measured)"),
        "{plan}"
    );
    ensure!(
        plan.contains("Node:        not contacted by inspection"),
        "{plan}"
    );
    inspected.texts_contain_line("Outcome:     pending (STORE_UNINITIALIZED)")?;
    ensure!(
        plan.contains(
            "Node:        not contacted by inspection; not applicable, this work runs no migration step"
        ),
        "{plan}"
    );
    ensure!(!plan.contains("zinder migrate"), "{plan}");
    Ok(())
}

#[test]
fn store_without_a_header_is_refused_and_names_no_command() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(2);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let store = writer.canonical_primary_path().to_path_buf();
    // Inspection runs beside the live writer without taking its lock, and
    // admits the store that writer built.
    let live = status_json(REGTEST, &store)?;
    assert_eq!(field(&live, "/store/state")?, "header");
    assert_eq!(field(&live, "/outcome")?, "open");
    drop(writer.take_canonical_primary()?);
    fs::remove_file(store.join("store-header.v1.bin"))?;
    let inspected = inspect_unchanged(REGTEST, &store)?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(
        field(status, "/store")?,
        &json!({ "state": "unrecognized" })
    );
    assert_eq!(field(status, "/outcome")?, "refused");
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    assert_eq!(
        field(status, "/refusal")?,
        &json!({ "cause": { "kind": "unrecognized" } })
    );
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    assert_eq!(field(status, "/actor")?, &JsonDocument::Null);
    ensure!(
        plan.contains("Installed:   unrecognized: no 1.x store header"),
        "{plan}"
    );
    let current = binary_schema();
    ensure!(
        plan.contains(&format!(
            "This binary: candidate 1.x canonical schema {current}"
        )),
        "{plan}"
    );
    ensure!(plan.contains("Readiness:   not admitted:"), "{plan}");
    inspected.texts_contain_line(
        "Remedy:      to run this candidate binary, build the store again at an empty RocksDB path: set `storage.path`, or `storage.data_dir` whose `canonical` subdirectory the store uses, to a location that is absent or empty; the existing store stays untouched",
    )?;
    inspected.texts_contain_line(
        "Reason:      the location holds data without a 1.x store header, so it is not a store this release can open",
    )?;
    ensure!(!plan.contains("zinder migrate"), "{plan}");
    Ok(())
}

#[test]
fn unrecognized_directory_is_refused_without_mutation() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    fs::create_dir(data_dir.path().join("canonical"))?;
    fs::write(data_dir.path().join("canonical/notes.txt"), b"not a store")?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/store/state")?, "unrecognized");
    inspected.texts_contain_line(
        "Reason:      the location holds data without a 1.x store header, so it is not a store this release can open",
    )?;
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    Ok(())
}

fn binary_schema() -> u16 {
    zinder_store::RocksDbCanonicalStore::schema_support()
        .schema()
        .get()
}

#[test]
fn baseline_header_opens() -> Result<()> {
    let schema = binary_schema();
    let data_dir = rocksdb_store(&header_bytes(Network::ZcashRegtest, schema, schema), &[])?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(field(status, "/outcome")?, "open");
    assert_eq!(field(status, "/code")?, &JsonDocument::Null);
    assert_eq!(field(status, "/store/schema")?, schema);
    ensure!(plan.contains("Readiness:   schema admitted:"), "{plan}");
    inspected.texts_contain_line(
        "Scope:       schema admission of this candidate binary only; the store's inventory and runtime readiness are not checked",
    )?;
    ensure!(plan.contains("Downtime:    not applicable"), "{plan}");
    ensure!(
        plan.contains(
            "Node:        not contacted by inspection; not applicable, no work is pending"
        ),
        "{plan}"
    );
    ensure!(
        !inspected.status.contains("Reason:"),
        "{}",
        inspected.status
    );
    Ok(())
}

#[test]
fn header_for_another_network_is_refused() -> Result<()> {
    let schema = binary_schema();
    let data_dir = rocksdb_store(&header_bytes(Network::ZcashTestnet, schema, schema), &[])?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/code")?, "CHAIN_EPOCH_NETWORK_MISMATCH");
    assert_eq!(field(status, "/remedy")?, "check_store_path");
    assert_eq!(
        field(status, "/refusal")?,
        &json!({ "found": "zcash-testnet" })
    );
    inspected.texts_contain_line("Reason:      the store belongs to zcash-testnet")?;
    // The same store admits a process configured for its own network.
    let testnet = inspect_unchanged("zcash-testnet", &data_dir.path().join("canonical"))?.json;
    assert_eq!(field(&testnet, "/outcome")?, "open");
    Ok(())
}

#[test]
fn store_newer_than_binary_is_refused() -> Result<()> {
    let current = binary_schema();
    let floor = current + 1;
    let data_dir = rocksdb_store(
        &header_bytes(Network::ZcashRegtest, current + 2, floor),
        &[],
    )?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/code")?, "STORE_NEWER_THAN_BINARY");
    assert_eq!(field(status, "/remedy")?, "use_compatible_binary");
    assert_eq!(
        field(status, "/refusal")?,
        &json!({ "minimum_schema": floor })
    );
    inspected.texts_contain_line(&format!(
        "Reason:      the store requires binary schema {floor} or newer"
    ))?;
    Ok(())
}

#[test]
fn newer_schema_within_the_floor_opens() -> Result<()> {
    let current = binary_schema();
    let newer = current + 1;
    let data_dir = rocksdb_store(&header_bytes(Network::ZcashRegtest, newer, current), &[])?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/outcome")?, "open");
    assert_eq!(field(status, "/store/schema")?, newer);
    Ok(())
}

#[test]
fn recorded_step_routes_to_the_writer_and_names_no_command() -> Result<()> {
    let from = binary_schema();
    let to = from + 1;
    let data_dir = rocksdb_store(
        &header_bytes(Network::ZcashRegtest, from, from),
        &journal_bytes(from, to, from, Some((3, 8))),
    )?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(field(status, "/outcome")?, "blocked");
    assert_eq!(field(status, "/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(status, "/actor")?, "store_writer");
    assert_eq!(field(status, "/work")?, "finish_recorded_step");
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    assert_eq!(field(status, "/remedy")?, "resolve_recorded_step");
    assert_eq!(
        field(status, "/target")?,
        &json!({ "schema": to, "compat_floor": from })
    );
    assert_eq!(field(status, "/journal/progress/completed_units")?, 3);
    ensure!(
        plan.contains(&format!(
            "unfinished blocking step from schema {from} to {to} (floor {from}), 3 of 8 units done"
        )),
        "{plan}"
    );
    ensure!(plan.contains("Recovery:    no down-migrations"), "{plan}");
    ensure!(
        plan.lines().any(|line| line
            == format!(
                "Downtime:    for the recorded blocking step only: unknown (not measured); readers built for schema {from} or later wait while it runs; new opens built for schema {from} or later wait at least until it finishes; later steps, if any, are unknown to this binary"
            )),
        "{plan}"
    );
    inspected.texts_contain_line(&format!(
        "Reason:      this binary has no step from the recorded schema; unfinished blocking step from schema {from} to {to} (floor {from}), 3 of 8 units done"
    ))?;
    ensure!(
        plan.contains(
            "Node:        not contacted by inspection; unknown, only the release that recorded the step declares its inputs"
        ),
        "{plan}"
    );
    Ok(())
}

#[test]
fn recorded_step_that_raises_the_floor_refuses_this_binary() -> Result<()> {
    let from = binary_schema();
    let to = from + 1;
    let data_dir = rocksdb_store(
        &header_bytes(Network::ZcashRegtest, from, from),
        &journal_bytes(from, to, to, None),
    )?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/outcome")?, "refused");
    assert_eq!(field(status, "/code")?, "STORE_NEWER_THAN_BINARY");
    assert_eq!(field(status, "/remedy")?, "use_compatible_binary");
    assert_eq!(field(status, "/journal/compat_floor")?, to);
    inspected.texts_contain_line(&format!(
        "Journal:     unfinished blocking step from schema {from} to {to} (floor {to}), progress unknown"
    ))?;
    inspected.texts_contain_line(&format!(
        "Reason:      the store requires binary schema {to} or newer"
    ))?;
    ensure!(
        inspected
            .plan
            .lines()
            .any(|line| line == "Downtime:    not applicable"),
        "{}",
        inspected.plan
    );
    Ok(())
}

#[test]
fn unreadable_journal_is_refused_with_journal_recovery() -> Result<()> {
    let data_dir = rocksdb_store(
        &header_bytes(Network::ZcashRegtest, 1, 1),
        b"ZNDRMJNL-truncated",
    )?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(
        field(status, "/journal")?,
        &json!({ "state": "unreadable" })
    );
    assert_eq!(field(status, "/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(status, "/outcome")?, "refused");
    assert_eq!(field(status, "/remedy")?, "recover_journal");
    inspected.texts_contain_line("Reason:      the recorded journal cannot be read")?;
    Ok(())
}

#[test]
fn recorded_step_that_skips_a_schema_is_refused_with_journal_recovery() -> Result<()> {
    let data_dir = rocksdb_store(
        &header_bytes(Network::ZcashRegtest, 1, 1),
        &journal_bytes(1, 3, 1, Some((2, 5))),
    )?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/journal/state")?, "recorded");
    assert_eq!(field(status, "/journal/to")?, 3);
    assert_eq!(field(status, "/outcome")?, "refused");
    assert_eq!(field(status, "/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(status, "/refusal/cause")?, "not_adjacent");
    assert_eq!(field(status, "/remedy")?, "recover_journal");
    assert_eq!(field(status, "/actor")?, &JsonDocument::Null);
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    inspected.texts_contain_line(
        "Reason:      the recorded step skips a schema, so no release can finish it; unfinished blocking step from schema 1 to 3 (floor 1), 2 of 5 units done",
    )?;
    inspected.texts_contain_line(
        "Remedy:      abort the step with the release that started it, or restore the previous generation or a backup",
    )?;
    Ok(())
}

#[test]
fn damaged_header_file_requires_a_rebuild() -> Result<()> {
    let data_dir = rocksdb_store(
        &header_bytes(Network::ZcashRegtest, 1, 1),
        &journal_bytes(1, 2, 1, None),
    )?;
    let store = data_dir.path().join("canonical");
    let header = store.join("store-header.v1.bin");
    let mut encoded = fs::read(&header)?;
    let last = encoded.last_mut().ok_or_else(|| eyre!("empty header"))?;
    *last ^= 1;
    fs::write(&header, encoded)?;
    let inspected = inspect_unchanged(REGTEST, &store)?;
    let status = &inspected.json;
    assert_eq!(
        field(status, "/store")?,
        &json!({ "state": "invalid_header", "defect": { "kind": "checksum_mismatch" } })
    );
    // The damaged record cannot show whether a step is unfinished.
    assert_eq!(
        field(status, "/journal")?,
        &json!({ "state": "unreadable" })
    );
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    inspected.texts_contain_line("Reason:      the header cannot be read (checksum_mismatch)")?;
    Ok(())
}

#[test]
fn defective_foreign_header_is_refused_as_foreign() -> Result<()> {
    // Each frame is intact, so the lineage or network it names is
    // refused before its defect, and before the recorded journal.
    let cases = [
        (
            framed_header("wallet", Network::ZcashRegtest.id(), 0, 1),
            "STORE_IDENTITY_MISMATCH",
            json!({ "found": "wallet" }),
            "Reason:      the store is a wallet store",
        ),
        (
            framed_header("canonical", Network::ZcashTestnet.id(), 1, 2),
            "CHAIN_EPOCH_NETWORK_MISMATCH",
            json!({ "found": "zcash-testnet" }),
            "Reason:      the store belongs to zcash-testnet",
        ),
        (
            framed_header("zinder-v0", Network::ZcashTestnet.id(), 1, 1),
            "CHAIN_EPOCH_NETWORK_MISMATCH",
            json!({ "found": "zcash-testnet" }),
            "Reason:      the store belongs to zcash-testnet",
        ),
    ];
    for (header, code, refusal, reason) in cases {
        let data_dir = rocksdb_store(&header, &journal_bytes(1, 2, 1, None))?;
        let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
        let status = &inspected.json;
        assert_eq!(field(status, "/store/state")?, "invalid_header", "{code}");
        assert_eq!(field(status, "/outcome")?, "refused", "{code}");
        assert_eq!(field(status, "/code")?, code);
        assert_eq!(field(status, "/refusal")?, &refusal, "{code}");
        assert_eq!(field(status, "/remedy")?, "check_store_path", "{code}");
        inspected.texts_contain_line(reason)?;
    }
    Ok(())
}

#[test]
fn defective_own_header_requires_a_rebuild() -> Result<()> {
    let data_dir = rocksdb_store(
        &framed_header("canonical", Network::ZcashRegtest.id(), 0, 1),
        &[],
    )?;
    let inspected = inspect_unchanged(REGTEST, &data_dir.path().join("canonical"))?;
    let status = &inspected.json;
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    inspected.texts_contain_line("Reason:      the header cannot be read (invalid_schema)")?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn unmounted_store_is_a_read_error_and_never_an_empty_store() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let store = data_dir.path().join("canonical");
    std::os::unix::fs::symlink(data_dir.path().join("unmounted"), &store)?;
    for args in [&["status", "--json"][..], &["status"], &["plan"]] {
        let output = migrate(args, Some(REGTEST), &store)?;
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(
            stderr.contains("cannot read the canonical RocksDB store"),
            "{args:?}: {stderr}"
        );
    }
    Ok(())
}

#[test]
fn missing_network_fails_before_reading_the_store() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let output = migrate(
        &["status", "--json"],
        None,
        &data_dir.path().join("canonical"),
    )?;
    ensure!(
        !output.status.success(),
        "status succeeded without a network"
    );
    ensure!(output.stdout.is_empty(), "status printed a document");
    let stderr = String::from_utf8(output.stderr)?;
    ensure!(
        stderr.contains("zinder migrate status: missing configuration field: network.name"),
        "{stderr}"
    );
    Ok(())
}

#[test]
fn unknown_network_is_rejected_by_the_normal_config_loader() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let output = migrate(
        &["plan"],
        Some("zcash-moonnet"),
        &data_dir.path().join("canonical"),
    )?;
    ensure!(!output.status.success(), "plan accepted an unknown network");
    ensure!(output.stdout.is_empty(), "plan printed a report");
    Ok(())
}

#[test]
fn data_dir_flag_derives_the_canonical_path() -> Result<()> {
    let schema = binary_schema();
    let data_dir = rocksdb_store(&header_bytes(Network::ZcashRegtest, schema, schema), &[])?;
    let output = Command::new(zinder_testkit::bin_exe!("zinder"))
        .env_clear()
        .env("ZINDER_NETWORK__NAME", REGTEST)
        .args(["migrate", "status", "--json", "--data-dir"])
        .arg(data_dir.path())
        .output()?;
    let status: JsonDocument = serde_json::from_slice(&succeeded(output)?)?;
    assert_eq!(field(&status, "/outcome")?, "open");
    Ok(())
}

#[test]
fn config_file_selects_the_store_path() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let store = scratch.path().join("elsewhere");
    let config = scratch.path().join("zinder.toml");
    fs::write(
        &config,
        format!(
            "[network]\nname = \"{REGTEST}\"\n\n[storage]\npath = {:?}\n",
            store.display().to_string()
        ),
    )?;
    let output = Command::new(zinder_testkit::bin_exe!("zinder"))
        .env_clear()
        .args(["migrate", "status", "--json", "--config"])
        .arg(&config)
        .output()?;
    let status: JsonDocument = serde_json::from_slice(&succeeded(output)?)?;
    assert_eq!(field(&status, "/store/state")?, "empty");
    ensure!(!store.exists(), "inspection created the configured store");
    Ok(())
}

/// Where a rejected value comes from.
enum Source<'a> {
    Environment(&'a str),
    ConfigFile(&'a str),
    Flag,
}

/// Requires every rendering to reject `rejected` before reading a store.
///
/// Each runs from an empty working directory with `rejected` supplied
/// through `source`, and must fail with `message`, print nothing on
/// stdout, read no store, and write nothing.
fn rejected_before_reading(
    engine_environment: &[(&str, &str)],
    source: &Source<'_>,
    rejected: &str,
    message: &str,
) -> Result<()> {
    let working_directory = tempfile::tempdir()?;
    let config_directory = tempfile::tempdir()?;
    for rendering in [&["status", "--json"][..], &["status"], &["plan"]] {
        let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
        command
            .env_clear()
            .current_dir(working_directory.path())
            .env("ZINDER_NETWORK__NAME", REGTEST)
            .envs(engine_environment.iter().copied())
            .arg("migrate")
            .args(rendering);
        // LLVM otherwise writes its profile into the directory checked below.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        match source {
            Source::Environment(variable) => {
                command.env(variable, rejected);
            }
            Source::ConfigFile(key) => {
                let config = config_directory.path().join("zinder.toml");
                fs::write(&config, format!("[storage]\n{key} = {rejected:?}\n"))?;
                command.arg("--config").arg(config);
            }
            Source::Flag => {
                command.args(["--data-dir", rejected]);
            }
        }
        let output = command.output()?;
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(
            !output.status.success(),
            "{rendering:?} accepted {rejected:?}"
        );
        ensure!(output.stdout.is_empty(), "{rendering:?} printed a report");
        ensure!(stderr.contains(message), "{stderr}");
        ensure!(!stderr.contains("cannot read the canonical"), "{stderr}");
    }
    ensure!(
        fs::read_dir(working_directory.path())?.next().is_none(),
        "inspection wrote into the working directory"
    );
    Ok(())
}

const BLANK_AND_PLACEHOLDER: [(&str, &str); 4] = [
    ("", "must not be empty"),
    (" \t", "must not be empty"),
    ("[REDACTED]", "must not be `[REDACTED]`"),
    (" [REDACTED] ", "must not be `[REDACTED]`"),
];

/// The PostgreSQL reader is unreachable, so a passing run proves the
/// value is rejected before any connection.
const POSTGRES: [(&str, &str); 3] = [
    ("ZINDER_STORAGE__ENGINE", "postgres"),
    (
        "ZINDER_STORAGE__POSTGRES__READ_URL",
        "postgresql://reader@127.0.0.1:1/unreachable",
    ),
    ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
];

#[test]
fn blank_or_placeholder_store_path_is_rejected() -> Result<()> {
    for (rejected, message) in BLANK_AND_PLACEHOLDER {
        let message = format!("storage.path {message}");
        rejected_before_reading(&[], &Source::ConfigFile("path"), rejected, &message)?;
    }
    rejected_before_reading(
        &[],
        &Source::Environment("ZINDER_STORAGE__PATH"),
        "[REDACTED]",
        "storage.path must not be `[REDACTED]`",
    )
}

#[test]
fn blank_or_placeholder_data_dir_is_rejected_on_either_engine() -> Result<()> {
    for engine in [&[][..], &POSTGRES] {
        for (rejected, message) in BLANK_AND_PLACEHOLDER {
            let message = format!("storage.data_dir {message}");
            rejected_before_reading(engine, &Source::ConfigFile("data_dir"), rejected, &message)?;
            // An empty flag value is a clap error, not a configuration one.
            if !rejected.is_empty() {
                rejected_before_reading(engine, &Source::Flag, rejected, &message)?;
            }
        }
        rejected_before_reading(
            engine,
            &Source::Environment("ZINDER_STORAGE__DATA_DIR"),
            "[REDACTED]",
            "storage.data_dir must not be `[REDACTED]`",
        )?;
    }
    Ok(())
}

fn wallet_binary_schema() -> u16 {
    zinder_wallet_rocksdb::RocksDbWalletStore::schema_support()
        .schema()
        .get()
}

/// Writes a framed header file under `<data_dir>/<subdir>`.
fn write_store_header(
    data_dir: &Path,
    subdir: &str,
    identity: &str,
    rebuild_unfinished: bool,
    journal: &[u8],
) -> Result<()> {
    let store = data_dir.join(subdir);
    fs::create_dir_all(&store)?;
    let schema = match identity {
        "wallet" => wallet_binary_schema(),
        _ => binary_schema(),
    };
    let mut encoded = framed_header(identity, Network::ZcashRegtest.id(), schema, schema);
    encoded.push(u8::from(rebuild_unfinished));
    encoded.extend_from_slice(journal);
    let mut checksum = Sha256::new();
    checksum.update(b"zinder.store-header.file.v1\0");
    checksum.update(&encoded);
    encoded.extend_from_slice(&checksum.finalize());
    fs::write(store.join("store-header.v1.bin"), encoded)?;
    fs::write(store.join("CURRENT"), b"damaged")?;
    Ok(())
}

fn migrate_data_dir(args: &[&str], preset: Option<&str>, data_dir: &Path) -> Result<Output> {
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command
        .env_clear()
        .env("ZINDER_NETWORK__NAME", REGTEST)
        .arg("migrate")
        .args(args)
        .args(["--data-dir"])
        .arg(data_dir);
    if let Some(preset) = preset {
        command.args(["--preset", preset]);
    }
    Ok(command.output()?)
}

#[test]
fn wallet_and_explorer_presets_report_clean_rocksdb_wallet() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    write_store_header(data_dir.path(), "canonical", "canonical", false, &[])?;
    write_store_header(data_dir.path(), "wallet", "wallet", false, &[])?;
    let before = fingerprint(data_dir.path())?;

    for preset in [None, Some("wallet"), Some("explorer")] {
        let json_out = String::from_utf8(succeeded(migrate_data_dir(
            &["status", "--json"],
            preset,
            data_dir.path(),
        )?)?)?;
        let document: JsonDocument = serde_json::from_str(&json_out)?;
        assert_eq!(field(&document, "/outcome")?, "open", "{preset:?}");
        assert_eq!(
            field(&document, "/wallet/identity")?,
            "wallet",
            "{preset:?}"
        );
        assert_eq!(field(&document, "/wallet/engine")?, "rocksdb", "{preset:?}");
        assert_eq!(field(&document, "/wallet/outcome")?, "open", "{preset:?}");
        // `wallet` is appended last, matching PostgreSQL's status document shape.
        let top_keys: Vec<&str> = json_out
            .lines()
            .filter_map(|line| line.strip_prefix("  \""))
            .filter_map(|line| line.split_once("\":").map(|(key, _)| key))
            .collect();
        assert_eq!(top_keys.last().copied(), Some("wallet"), "{preset:?}");

        let status = String::from_utf8(succeeded(migrate_data_dir(
            &["status"],
            preset,
            data_dir.path(),
        )?)?)?;
        let plan = String::from_utf8(succeeded(migrate_data_dir(
            &["plan"],
            preset,
            data_dir.path(),
        )?)?)?;
        let canonical_schema = binary_schema();
        let wallet_schema = wallet_binary_schema();
        for text in [&status, &plan] {
            let sections: Vec<&str> = text.split("\n\n").collect();
            assert_eq!(sections.len(), 2, "{preset:?}:\n{text}");
            ensure!(
                sections[0].contains(&format!(
                    "candidate 1.x canonical schema {canonical_schema}"
                )),
                "{preset:?}:\n{text}"
            );
            ensure!(
                sections[1].contains(&format!("candidate 1.x wallet schema {wallet_schema}")),
                "{preset:?}:\n{text}"
            );
        }
    }
    ensure!(
        fingerprint(data_dir.path())? == before,
        "inspection changed the stores"
    );
    Ok(())
}

#[test]
fn rocksdb_wallet_unfinished_step_is_visible_without_projector_logs() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let from = wallet_binary_schema();
    let to = from + 1;
    write_store_header(data_dir.path(), "canonical", "canonical", false, &[])?;
    write_store_header(
        data_dir.path(),
        "wallet",
        "wallet",
        false,
        &journal_bytes(from, to, from, Some((3, 8))),
    )?;
    let before = fingerprint(data_dir.path())?;

    let document: JsonDocument = serde_json::from_slice(&succeeded(migrate_data_dir(
        &["status", "--json"],
        Some("wallet"),
        data_dir.path(),
    )?)?)?;
    assert_eq!(field(&document, "/outcome")?, "open");
    assert_eq!(field(&document, "/wallet/outcome")?, "blocked");
    assert_eq!(field(&document, "/wallet/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(&document, "/wallet/actor")?, "store_writer");
    assert_eq!(field(&document, "/wallet/work")?, "finish_recorded_step");
    assert_eq!(
        field(&document, "/wallet/journal/progress/completed_units")?,
        3
    );

    let status = String::from_utf8(succeeded(migrate_data_dir(
        &["status"],
        Some("wallet"),
        data_dir.path(),
    )?)?)?;
    let plan = String::from_utf8(succeeded(migrate_data_dir(
        &["plan"],
        Some("wallet"),
        data_dir.path(),
    )?)?)?;
    for text in [&status, &plan] {
        ensure!(
            text.contains(&format!(
                "unfinished blocking step from schema {from} to {to} (floor {from}), 3 of 8 units done"
            )),
            "{text}"
        );
    }
    ensure!(
        fingerprint(data_dir.path())? == before,
        "inspection changed the stores"
    );
    Ok(())
}

#[test]
fn rocksdb_wallet_unfinished_rebuild_is_visible_in_status_and_plan() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    write_store_header(data_dir.path(), "canonical", "canonical", false, &[])?;
    write_store_header(data_dir.path(), "wallet", "wallet", true, &[])?;
    let before = fingerprint(data_dir.path())?;

    let document: JsonDocument = serde_json::from_slice(&succeeded(migrate_data_dir(
        &["status", "--json"],
        Some("wallet"),
        data_dir.path(),
    )?)?)?;
    assert_eq!(field(&document, "/outcome")?, "open");
    assert_eq!(field(&document, "/wallet/rebuild/state")?, "unfinished");
    assert_eq!(field(&document, "/wallet/outcome")?, "pending");
    assert_eq!(field(&document, "/wallet/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(&document, "/wallet/work")?, "rebuild_derived");

    let status = String::from_utf8(succeeded(migrate_data_dir(
        &["status"],
        Some("wallet"),
        data_dir.path(),
    )?)?)?;
    let plan = String::from_utf8(succeeded(migrate_data_dir(
        &["plan"],
        Some("wallet"),
        data_dir.path(),
    )?)?)?;
    let wallet_schema = wallet_binary_schema();
    for text in [&status, &plan] {
        ensure!(
            text.contains(&format!("candidate 1.x wallet schema {wallet_schema}")),
            "{text}"
        );
        ensure!(
            text.contains("Outcome:     pending (REBUILD_REQUIRED)"),
            "{text}"
        );
    }
    ensure!(
        fingerprint(data_dir.path())? == before,
        "inspection changed the stores"
    );
    Ok(())
}

#[test]
fn light_wallet_preset_omits_rocksdb_wallet_even_when_unfinished() -> Result<()> {
    let data_dir = tempfile::tempdir()?;
    let from = wallet_binary_schema();
    write_store_header(data_dir.path(), "canonical", "canonical", false, &[])?;
    write_store_header(
        data_dir.path(),
        "wallet",
        "wallet",
        true,
        &journal_bytes(from, from + 1, from, Some((1, 4))),
    )?;
    // Invalid wallet.path must also be ignored under `light-wallet`.
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command
        .env_clear()
        .env("ZINDER_NETWORK__NAME", REGTEST)
        .env("ZINDER_WALLET__PATH", "[REDACTED]")
        .args([
            "migrate",
            "status",
            "--json",
            "--preset",
            "light-wallet",
            "--data-dir",
        ])
        .arg(data_dir.path());
    let document: JsonDocument = serde_json::from_slice(&succeeded(command.output()?)?)?;
    assert_eq!(field(&document, "/outcome")?, "open");
    assert!(document.get("wallet").is_none(), "{document}");

    let status = String::from_utf8(succeeded(migrate_data_dir(
        &["status"],
        Some("light-wallet"),
        data_dir.path(),
    )?)?)?;
    let plan = String::from_utf8(succeeded(migrate_data_dir(
        &["plan"],
        Some("light-wallet"),
        data_dir.path(),
    )?)?)?;
    for text in [&status, &plan] {
        ensure!(!text.contains("wallet schema"), "{text}");
        ensure!(!text.contains("\n\n"), "{text}");
    }
    Ok(())
}
