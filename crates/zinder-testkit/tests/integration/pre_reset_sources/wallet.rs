//! Pre-reset `RocksDB` wallet projection source.

use std::{collections::BTreeMap, path::Path};

use eyre::{Result, ensure, eyre};
use tempfile::TempDir;
use zinder_core::{Network, TransactionId, TransparentOutPoint};
use zinder_store::RocksDbResourceBudget;
use zinder_wallet_projection::{
    WALLET_PROJECTION_ACCUMULATOR_VERSION, WALLET_PROJECTION_SCHEMA_VERSION,
    WALLET_PROJECTION_VALUE_ENCODING_VERSION,
};
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletSecondary, build_wallet_from_canonical,
};

use super::{
    ArtifactProvenance, RocksDbSource, artifact_provenance, canonical, capture_or_read,
    draft_provenance, encode_json, merge_close_ranges, read_frozen, require_embedded_versions,
    require_equal_outside, scenario, sha256_hex, volatile_ranges,
};

const ARTIFACT: &str = "wallet-rocksdb";
const FILE: &str = "wallet-rocksdb.json";
/// The identity the pre-reset writer stamps, frozen rather than read from
/// the live constant a reset may change.
const FROZEN_IDENTITY: &[u8] = b"wallet";
/// Length of the pre-reset wallet event cursor: a version byte and a `u64`.
const EVENT_CURSOR_LEN: usize = 9;
/// Length of the pre-reset projection accumulator and UTXO commitment.
const ACCUMULATOR_LEN: usize = 2048;

/// Outpoints whose unspent and spent rows the scenario writes.
const OUTPOINTS: [TransparentOutPoint; 6] = [
    TransparentOutPoint::new(TransactionId::from_bytes([1; 32]), 0),
    TransparentOutPoint::new(TransactionId::from_bytes([1; 32]), 1),
    TransparentOutPoint::new(TransactionId::from_bytes([1; 32]), 2),
    scenario::POST_QUANTUM_CREDIT,
    TransparentOutPoint::new(TransactionId::from_bytes([3; 32]), 0),
    scenario::POST_QUANTUM_CHANGE,
];

/// Projects the scenario's canonical primary into a closed wallet store.
fn write_wallet(directory: &Path) -> Result<std::path::PathBuf> {
    let written = canonical::write_canonical()?;
    let primary = written.writer.canonical_primary()?;
    let path = directory.join("wallet");
    let outcome = build_wallet_from_canonical(
        primary,
        &path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: primary.reorg_policy().reorg_window_blocks(),
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    drop(outcome.store);
    Ok(path)
}

fn compiled_versions() -> BTreeMap<String, u64> {
    BTreeMap::from([
        (
            "WALLET_PROJECTION_SCHEMA_VERSION".to_owned(),
            u64::from(WALLET_PROJECTION_SCHEMA_VERSION),
        ),
        (
            "WALLET_PROJECTION_VALUE_ENCODING_VERSION".to_owned(),
            u64::from(WALLET_PROJECTION_VALUE_ENCODING_VERSION),
        ),
        (
            "WALLET_PROJECTION_ACCUMULATOR_VERSION".to_owned(),
            u64::from(WALLET_PROJECTION_ACCUMULATOR_VERSION),
        ),
    ])
}

fn frozen() -> Result<RocksDbSource> {
    Ok(serde_json::from_slice(&read_frozen(ARTIFACT)?)?)
}

/// Big-endian reader over the frozen wallet control record.
struct ControlCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl ControlCursor<'_> {
    fn take(&mut self, len: usize) -> Result<&[u8]> {
        let taken = self
            .bytes
            .get(self.offset..self.offset + len)
            .ok_or_else(|| eyre!("wallet control ends at {}", self.offset))?;
        self.offset += len;
        Ok(taken)
    }

    fn uint(&mut self, len: usize) -> Result<u64> {
        Ok(self
            .take(len)?
            .iter()
            .fold(0, |number, byte| (number << 8) | u64::from(*byte)))
    }
}

/// Reads every version number in the frozen wallet control record by
/// walking its pre-reset layout, without the production decoder.
///
/// The layout is the identity, the schema and value encoding, the network,
/// the canonical contract identity and versions, the reorg depth, the writer
/// generation, and the build state. A ready store then holds its source
/// position, source sequence digest, settled tip, projection accumulator,
/// row counts, and UTXO summary, which ends with the commitment scheme and
/// its fixed-length accumulator.
fn embedded_versions(control: &[u8]) -> Result<BTreeMap<String, u64>> {
    let mut cursor = ControlCursor {
        bytes: control,
        offset: 0,
    };
    ensure!(
        cursor.take(FROZEN_IDENTITY.len())? == FROZEN_IDENTITY,
        "wallet control lost its identity prefix"
    );
    let mut versions = BTreeMap::new();
    let mut record = |field: &str, number: u64| {
        versions.insert(format!("default/store_control#{field}"), number);
    };
    record("schema_version", cursor.uint(2)?);
    record("value_encoding_version", cursor.uint(2)?);
    cursor.take(4)?; // network
    let contract_len = usize::try_from(cursor.uint(2)?)?;
    ensure!(
        cursor.take(contract_len)? == b"canonical",
        "wallet control names another canonical contract"
    );
    record("canonical_replay_format_version", cursor.uint(4)?);
    record("canonical_facts_digest_version", cursor.uint(2)?);
    record("canonical_sequence_digest_version", cursor.uint(2)?);
    cursor.take(4 + 8)?; // reorg depth, writer generation
    let build_state = cursor.uint(1)?;
    record("build_state", build_state);
    ensure!(build_state == 2, "the frozen wallet is not ready");
    // Source position: epoch, tip height and hash, event sequence, cursor.
    cursor.take(8 + 4 + 32 + 8 + EVENT_CURSOR_LEN)?;
    record("source_sequence_digest_version", cursor.uint(2)?);
    cursor.take(8 + 32 + 4 + 32)?; // digest count and bytes, settled tip
    record("accumulator_version", cursor.uint(2)?);
    cursor.take(ACCUMULATOR_LEN + 7 * 8 + 8 + 8)?; // row counts, UTXO count and value
    record("utxo_commitment_scheme", cursor.uint(4)?);
    cursor.take(ACCUMULATOR_LEN)?;
    ensure!(
        cursor.offset == control.len(),
        "wallet control has {} unread bytes",
        control.len() - cursor.offset
    );
    Ok(versions)
}

#[test]
fn wallet_rocksdb_source_carries_its_pre_reset_identity_bytes() -> Result<()> {
    let source = frozen()?;
    let recorded = artifact_provenance(ARTIFACT)?;
    let versions = embedded_versions(&source.row("default", b"store_control")?)?;
    require_embedded_versions(ARTIFACT, &versions, &recorded)?;
    for (field, constant) in [
        ("schema_version", "WALLET_PROJECTION_SCHEMA_VERSION"),
        (
            "value_encoding_version",
            "WALLET_PROJECTION_VALUE_ENCODING_VERSION",
        ),
        (
            "accumulator_version",
            "WALLET_PROJECTION_ACCUMULATOR_VERSION",
        ),
    ] {
        ensure!(
            versions.get(&format!("default/store_control#{field}"))
                == recorded.source_versions.get(constant),
            "wallet control {field} differs from {constant} in provenance.json"
        );
    }
    let schema = versions
        .get("default/store_control#schema_version")
        .copied()
        .unwrap_or_default();
    ensure!(
        schema > 1,
        "pre-reset schema {schema} collides with a reset version"
    );
    ensure!(
        source.empty_families() == recorded.empty_families,
        "families without a row changed"
    );
    Ok(())
}

#[test]
fn wallet_rocksdb_writer_still_produces_the_pre_reset_source() -> Result<()> {
    let directory = TempDir::new()?;
    let first = RocksDbSource::capture(&write_wallet(&directory.path().join("first"))?)?;
    let second = RocksDbSource::capture(&write_wallet(&directory.path().join("second"))?)?;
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
fn wallet_rocksdb_source_is_admitted_by_the_pre_reset_reader() -> Result<()> {
    let directory = TempDir::new()?;
    let restored = directory.path().join("restored");
    frozen()?.restore(&restored)?;
    let written = write_wallet(&directory.path().join("writer"))?;
    let open = |primary: &Path, secondary: &str| {
        RocksDbWalletSecondary::open_ready(
            primary,
            directory.path().join(secondary),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )
        .map_err(eyre::Report::from)
    };
    let from_fixture = open(&restored, "fixture-secondary")?;
    let from_writer = open(&written, "writer-secondary")?;
    let mut found = 0;
    for outpoint in OUTPOINTS {
        let unspent = from_fixture.find_unspent_output(outpoint)?;
        let spent = from_fixture.find_spent_output(outpoint)?;
        found += usize::from(unspent.is_some()) + usize::from(spent.is_some());
        ensure!(
            format!("{unspent:?}") == format!("{:?}", from_writer.find_unspent_output(outpoint)?)
                && format!("{spent:?}")
                    == format!("{:?}", from_writer.find_spent_output(outpoint)?),
            "restored wallet rows for {outpoint:?} differ from the writer's"
        );
    }
    ensure!(
        found >= OUTPOINTS.len(),
        "restored wallet answered only {found} lookups"
    );
    Ok(())
}
