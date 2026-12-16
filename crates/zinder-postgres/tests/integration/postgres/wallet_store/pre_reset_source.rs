//! Pre-reset PostgreSQL wallet projection source for the format admission
//! work in issue #1106.
//!
//! The fixture keeps the production wallet DDL and every row of every wallet
//! table as JSON, written by `PostgresWalletStore` from a checkpoint at 100:
//! an append of 101 and 102, a reorg to another 102, and an append of 103 and
//! 104 that settles 102. It lives with the other pre-reset sources in
//! `zinder-testkit`; that directory's README describes the checks. The
//! frozen-source check runs without a database. Capture, writer equivalence,
//! and reader admission need `ZINDER_TEST_POSTGRES_DATABASE_URL`.

use std::collections::{BTreeMap, BTreeSet};

use eyre::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zinder_postgres::{WALLET_SCHEMA_FORMAT_VERSION_U16, render_wallet_schema_ddl};
use zinder_wallet_projection::{
    WALLET_PROJECTION_ACCUMULATOR_VERSION, WALLET_PROJECTION_VALUE_ENCODING_VERSION,
};

use super::*;
use crate::integration::postgres_canonical_store::pre_reset_source::{
    FrozenTables, capture_or_read, capture_tables, draft_entry, empty_tables, insert_tables,
    read_frozen, recorded_entry, recorded_volatile, stable_rows, volatile_columns,
};

const ARTIFACT: &str = "postgres-wallet";
const FILE: &str = "postgres-wallet.json";
/// Schema names the frozen DDL is rendered for. Restore substitutes its own.
const SOURCE_WALLET_SCHEMA: &str = "zinder_pre_reset_wallet";
const SOURCE_CANONICAL_SCHEMA: &str = "zinder_pre_reset_canonical";
const WRITER_OWNER: &str = "pre-reset-projector";
const SUPPORTED_REORG_DEPTH: u32 = 3;
/// Version columns of the single `wallet_control` row.
const CONTROL_VERSION_COLUMNS: [&str; 9] = [
    "schema_version",
    "value_encoding_version",
    "required_canonical_replay_format_version",
    "required_canonical_facts_digest_version",
    "required_canonical_sequence_digest_version",
    "build_state",
    "source_sequence_digest_version",
    "accumulator_version",
    "utxo_commitment_scheme_id",
];

/// The production wallet DDL and every table's rows.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PostgresWalletSource {
    /// DDL rendered by `render_wallet_schema_ddl` for the source schemas.
    ddl: String,
    /// Rows of each table as `row_to_json` objects in text order.
    tables: FrozenTables,
}

fn frozen() -> Result<PostgresWalletSource> {
    Ok(serde_json::from_slice(&read_frozen(ARTIFACT, FILE)?)?)
}

fn compiled_versions() -> BTreeMap<String, u64> {
    BTreeMap::from([
        (
            "WALLET_SCHEMA_FORMAT_VERSION".to_owned(),
            u64::from(WALLET_SCHEMA_FORMAT_VERSION_U16),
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

/// What one writer run leaves: its schemas and the reference store that
/// applied the same transitions in memory.
struct WrittenWallet {
    harness: PgStoreHarness,
    reference: ReferenceWalletStore,
    probe_keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
}

/// Runs the scenario through `PostgresWalletStore` and the reference store.
async fn write_wallet(slug: &str) -> Result<WrittenWallet> {
    let harness = PgStoreHarness::setup(slug).await?;
    let pool_config = harness.pool_config();
    let fence = PostgresWalletStore::claim_writer_fence(
        &pool_config,
        WRITER_OWNER,
        Duration::from_secs(60),
    )
    .await?;
    let chain = build_fixture_chain();
    let epoch_id = ChainEpochId::new(1);
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let checkpoint_sequence = sequence_digest_of(&[&chain.checkpoint])?;
    let limits = transition_limits()?;
    let mut reference = ReferenceWalletStore::new_checkpointed(
        epoch_id,
        checkpoint_tip,
        checkpoint_sequence,
        SUPPORTED_REORG_DEPTH,
    )?;
    let mut store =
        PostgresWalletStore::initialize_checkpointed(pool_config, reference.read_control()?, fence)
            .await?;
    let probe_keys = reference.collect_probe_keys(&chain, 100..=105);
    store = run_transition_step(
        store,
        &mut reference,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(102)),
            blocks: vec![chain.block_101.clone(), chain.block_102_a.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_a],
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    let reorged = BlockHeightRange::inclusive(BlockHeight::new(102), BlockHeight::new(102));
    store = run_transition_step(
        store,
        &mut reference,
        TransitionStep {
            epoch_id,
            rollback_range: Some(reorged),
            replay_range: reorged,
            blocks: vec![chain.block_102_b.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_b],
            settled_tip: checkpoint_tip,
            source_gen: 3,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await?;
    drop(apply_settlement_blocks(store, &mut reference, &chain, epoch_id, limits).await?);
    Ok(WrittenWallet {
        harness,
        reference,
        probe_keys,
    })
}

async fn capture(harness: &PgStoreHarness) -> Result<PostgresWalletSource> {
    Ok(PostgresWalletSource {
        ddl: render_wallet_schema_ddl(SOURCE_WALLET_SCHEMA, SOURCE_CANONICAL_SCHEMA)?,
        tables: capture_tables(&harness.client, &harness.wallet_schema).await?,
    })
}

/// Reads each `wallet_control` version column from the frozen row, keyed as
/// `provenance.json` records them.
fn embedded_versions(control: &Value) -> Result<BTreeMap<String, u64>> {
    CONTROL_VERSION_COLUMNS
        .iter()
        .map(|column| {
            let number = control[column]
                .as_u64()
                .ok_or_else(|| eyre!("wallet_control has no {column}"))?;
            Ok((format!("wallet_control.{column}"), number))
        })
        .collect()
}

#[test]
fn postgres_wallet_source_carries_its_pre_reset_identity() -> Result<()> {
    let source = frozen()?;
    let recorded = recorded_entry(ARTIFACT)?;
    // Read the frozen row, not through the production reader.
    let [control] = source
        .tables
        .get("wallet_control")
        .map(Vec::as_slice)
        .ok_or_else(|| eyre!("frozen source has no wallet_control table"))?
    else {
        return Err(eyre!("wallet_control must hold exactly one row"));
    };
    ensure!(
        control["store_identity"] == "wallet"
            && control["canonical_contract_identity"] == "canonical",
        "wallet_control lost its store or canonical contract identity"
    );
    let versions = embedded_versions(control)?;
    let recorded_versions: BTreeMap<String, u64> =
        serde_json::from_value(recorded["embedded_versions"].clone())?;
    ensure!(
        versions == recorded_versions,
        "frozen wallet_control versions {versions:?} differ from provenance.json"
    );
    let schema = versions
        .get("wallet_control.schema_version")
        .copied()
        .unwrap_or_default();
    ensure!(
        Some(schema) == recorded["source_versions"]["WALLET_SCHEMA_FORMAT_VERSION"].as_u64(),
        "wallet_control schema {schema} differs from provenance.json"
    );
    ensure!(
        schema > 1,
        "pre-reset schema {schema} collides with a reset version"
    );
    ensure!(
        source
            .ddl
            .contains(&format!("CHECK (schema_version = {schema})")),
        "frozen DDL does not pin schema {schema}"
    );
    for table in source.tables.keys() {
        ensure!(
            source.ddl.contains(&format!(
                "CREATE TABLE IF NOT EXISTS {SOURCE_WALLET_SCHEMA}.{table} ("
            )),
            "frozen DDL does not create {table}"
        );
    }
    let empty = empty_tables(&source.tables);
    ensure!(
        Some(empty.iter().map(|table| Value::from(*table)).collect())
            == recorded["empty_families"]
                .as_array()
                .cloned()
                .or_else(|| Some(Vec::new())),
        "tables without a row changed to {empty:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_wallet_writer_still_produces_the_pre_reset_source() -> Result<()> {
    let first_run = write_wallet("pre_reset_first").await?;
    let first = capture(&first_run.harness).await?;
    let second_run = write_wallet("pre_reset_second").await?;
    let second = capture(&second_run.harness).await?;
    let observed = volatile_columns(&first.tables, &second.tables)?;
    let frozen: PostgresWalletSource =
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
        serde_json::from_value(recorded_entry(ARTIFACT)?["source_versions"].clone())?;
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
        "{ARTIFACT}: the production wallet DDL changed. \
         Keep the frozen source and replace this check with its admission decision."
    );
    ensure!(
        stable_rows(&frozen.tables, &volatile) == stable_rows(&first.tables, &volatile),
        "{ARTIFACT}: the writer no longer produces the pre-reset rows. \
         Keep the frozen source and replace this check with its admission decision."
    );
    first_run.harness.cleanup().await?;
    second_run.harness.cleanup().await
}

/// Recreates the frozen DDL and rows in a fresh harness's schemas.
async fn restore(source: &PostgresWalletSource, slug: &str) -> Result<PgStoreHarness> {
    let harness = PgStoreHarness::setup(slug).await?;
    zinder_testkit::postgres::drop_test_schema(&harness.client, &harness.wallet_schema).await?;
    let ddl = source
        .ddl
        .replace(SOURCE_WALLET_SCHEMA, &harness.wallet_schema)
        .replace(SOURCE_CANONICAL_SCHEMA, &harness.canonical_schema);
    harness.client.batch_execute(&ddl).await?;
    insert_tables(&harness.client, &harness.wallet_schema, &source.tables).await?;
    Ok(harness)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_wallet_source_is_admitted_by_the_pre_reset_reader() -> Result<()> {
    let restored = restore(&frozen()?, "pre_reset_restored").await?;
    let written = write_wallet("pre_reset_writer").await?;
    let from_fixture =
        PostgresWalletSnapshot::open(restored.pool_config(), Network::ZcashRegtest).await?;
    let from_writer =
        PostgresWalletSnapshot::open(written.harness.pool_config(), Network::ZcashRegtest).await?;
    ensure!(
        from_fixture.pinned_tip() == from_writer.pinned_tip()
            && from_fixture.control() == from_writer.control(),
        "restored wallet control differs from the writer's"
    );
    // Every family answers the probe keys as the in-memory reference store
    // that applied the same transitions does.
    let reference = written.reference.clone();
    let probe_keys = written.probe_keys.clone();
    tokio::task::spawn_blocking(move || {
        assert_stores_match_all_families(&from_fixture, &reference, &probe_keys)?;
        assert_stores_match_all_families(&from_writer, &reference, &probe_keys)
    })
    .await??;
    restored.cleanup().await?;
    written.harness.cleanup().await
}
