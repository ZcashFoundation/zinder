use std::time::SystemTime;

use eyre::{Result, eyre};
use tokio::task::JoinHandle;
use tokio_postgres::error::{DbError, SqlState};
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls, Transaction};
use zinder_canonical_facts::{
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
};
use zinder_core::{BlockHash, BlockHeight, BlockId, ChainEpochId, Network};
use zinder_postgres::{
    PostgresStoreError, WALLET_REQUIRED_INDEX_SUFFIXES, WALLET_REQUIRED_TABLES,
    WALLET_SCHEMA_FORMAT_VERSION, WalletSchemaRoles, admit_live_block_sql,
    displace_live_blocks_sql, prune_displaced_live_blocks_sql, render_schema_ddl,
    render_wallet_role_grants_ddl, render_wallet_schema_ddl, require_empty_wallet_store,
    settled_outpoint_spend_status_sql, settled_unspent_outputs_by_address_sql,
    wallet_required_index_names,
};
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_CONTRACT_IDENTITY, REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
    REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION, REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
    WALLET_PROJECTION_ACCUMULATOR_VERSION, WALLET_PROJECTION_VALUE_ENCODING_VERSION,
    WalletProjectionAccumulator, WalletProjectionEventCursor, WalletProjectionFamilyRowCounts,
    WalletProjectionReadyEvidence, WalletProjectionSourcePosition, WalletUtxoSetSummary,
};
use zinder_wallet_projection::{TransparentUtxoSetCommitment, UtxoSetCommitmentScheme};

struct PgHarness {
    client: Client,
    driver: JoinHandle<()>,
    schemas: Vec<String>,
    roles: Vec<String>,
}

impl PgHarness {
    async fn connect(slug: &str) -> Result<(Self, String, String)> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL").map_err(|_| {
            eyre!("ZINDER_TEST_POSTGRES_DATABASE_URL must be set to run ignored postgres tests")
        })?;
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let pid = std::process::id();
        let wallet_schema = format!("zpg_w_{slug}_{pid}");
        let canonical_schema = format!("zpg_c_{slug}_{pid}");
        zinder_testkit::postgres::drop_test_schema(&client, &wallet_schema).await?;
        zinder_testkit::postgres::drop_test_schema(&client, &canonical_schema).await?;
        let harness = Self {
            client,
            driver,
            schemas: vec![wallet_schema.clone(), canonical_schema.clone()],
            roles: Vec::new(),
        };
        Ok((harness, wallet_schema, canonical_schema))
    }

    async fn register_schema(&mut self, schema: &str) -> Result<()> {
        zinder_testkit::postgres::drop_test_schema(&self.client, schema).await?;
        self.schemas.push(schema.to_owned());
        Ok(())
    }

    async fn create_disposable_roles(&mut self, slug: &str) -> Result<(String, String, String)> {
        let pid = std::process::id();
        let owner = format!("zpg_wo_{slug}_{pid}");
        let writer = format!("zpg_ww_{slug}_{pid}");
        let reader = format!("zpg_wr_{slug}_{pid}");
        for role in [&owner, &writer, &reader] {
            self.roles.push(role.clone());
            self.client
                .batch_execute(&format!(
                    "DO $$ BEGIN
                        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                            CREATE ROLE {role} NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOLOGIN;
                        END IF;
                    END $$;"
                ))
                .await?;
        }
        Ok((owner, writer, reader))
    }

    async fn cleanup(self) -> Result<()> {
        for schema in &self.schemas {
            zinder_testkit::postgres::drop_test_schema(&self.client, schema).await?;
        }
        for role in &self.roles {
            let sql = format!(
                "DO $$ BEGIN
                    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                        DROP OWNED BY {role} CASCADE;
                        DROP ROLE {role};
                    END IF;
                END $$;"
            );
            self.client.batch_execute(&sql).await?;
        }
        drop(self.client);
        self.driver.abort();
        Ok(())
    }
}

#[derive(Clone)]
struct ControlRowInsert {
    id: i16,
    store_identity: String,
    schema_version: i32,
    value_encoding_version: i32,
    network_id: i32,
    canonical_contract_identity: String,
    required_canonical_replay_format_version: i64,
    required_canonical_facts_digest_version: i32,
    required_canonical_sequence_digest_version: i32,
    supported_reorg_depth: i64,
    writer_generation: i64,
    build_state: i16,
    settled_tip_height: i64,
    settled_tip_hash: Vec<u8>,
    ready: Option<ReadyInsertFields>,
}

#[derive(Clone)]
struct ReadyInsertFields {
    source_chain_epoch_id: i64,
    source_tip_height: i64,
    source_tip_hash: Vec<u8>,
    source_event_sequence: i64,
    source_event_cursor: Vec<u8>,
    source_sequence_digest_version: i32,
    source_sequence_block_count: i64,
    source_sequence_digest: Vec<u8>,
    accumulator_version: i32,
    projection_accumulator: Vec<u8>,
    transparent_unspent_output_count: i64,
    transparent_unspent_output_by_address_count: i64,
    transparent_spent_output_count: i64,
    transparent_address_transaction_count: i64,
    transparent_address_balance_count: i64,
    reorg_undo_count: i64,
    block_hash_by_height_count: i64,
    utxo_count: i64,
    total_value_zat: i64,
    utxo_commitment_scheme_id: i32,
    utxo_commitment: Vec<u8>,
}

type ControlMutation = (&'static str, fn(&mut ControlRowInsert));

fn sample_ready_evidence() -> WalletProjectionReadyEvidence {
    let accumulator = WalletProjectionAccumulator::empty();
    let digest = accumulator.display_digest();
    let seq_digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
        CanonicalBlockFactsSequenceDigestVersion::V1,
        10,
        [0x55; 32],
    );
    WalletProjectionReadyEvidence {
        source_position: WalletProjectionSourcePosition::new(
            ChainEpochId::new(12),
            BlockId::new(BlockHeight::new(20), BlockHash::from_bytes([0x20; 32])),
            42,
        ),
        source_sequence_digest: seq_digest,
        settled_tip: BlockId::new(BlockHeight::new(15), BlockHash::from_bytes([0x15; 32])),
        projection_digest: digest,
        projection_accumulator: accumulator,
        row_counts: WalletProjectionFamilyRowCounts {
            transparent_unspent_output_count: 3,
            transparent_unspent_output_by_address_count: 3,
            transparent_spent_output_count: 2,
            transparent_address_transaction_count: 5,
            transparent_address_balance_count: 2,
            reorg_undo_count: 5,
            block_hash_by_height_count: 10,
        },
        utxo_summary: WalletUtxoSetSummary {
            utxo_count: 3,
            total_value_zat: 15_000,
            commitment: TransparentUtxoSetCommitment::empty(),
        },
    }
}

fn sample_ready_row() -> Result<ControlRowInsert> {
    let evidence = sample_ready_evidence();
    let net_id = i32::try_from(Network::ZcashRegtest.id())?;
    let scheme_id = i32::try_from(UtxoSetCommitmentScheme::LtHash16ChaCha12Locks.id())?;
    let to_i64 = |num: u64| i64::try_from(num).map_err(eyre::Error::from);
    Ok(ControlRowInsert {
        id: 1,
        store_identity: "wallet".to_owned(),
        schema_version: WALLET_SCHEMA_FORMAT_VERSION,
        value_encoding_version: i32::from(WALLET_PROJECTION_VALUE_ENCODING_VERSION),
        network_id: net_id,
        canonical_contract_identity: REQUIRED_CANONICAL_CONTRACT_IDENTITY.to_owned(),
        required_canonical_replay_format_version: i64::from(
            REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
        ),
        required_canonical_facts_digest_version: i32::from(REQUIRED_CANONICAL_FACTS_DIGEST_VERSION),
        required_canonical_sequence_digest_version: i32::from(
            REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
        ),
        supported_reorg_depth: 100,
        writer_generation: 7,
        build_state: 2,
        settled_tip_height: i64::from(evidence.settled_tip.height.value()),
        settled_tip_hash: evidence.settled_tip.hash.as_bytes().to_vec(),
        ready: Some(ReadyInsertFields {
            source_chain_epoch_id: to_i64(evidence.source_position.chain_epoch_id.value())?,
            source_tip_height: i64::from(evidence.source_position.tip.height.value()),
            source_tip_hash: evidence.source_position.tip.hash.as_bytes().to_vec(),
            source_event_sequence: to_i64(evidence.source_position.event_sequence)?,
            source_event_cursor: evidence.source_position.event_cursor.as_bytes().to_vec(),
            source_sequence_digest_version: i32::from(
                evidence.source_sequence_digest.version().value(),
            ),
            source_sequence_block_count: to_i64(evidence.source_sequence_digest.block_count())?,
            source_sequence_digest: evidence.source_sequence_digest.as_bytes().to_vec(),
            accumulator_version: i32::from(WALLET_PROJECTION_ACCUMULATOR_VERSION),
            projection_accumulator: evidence.projection_accumulator.as_bytes().to_vec(),
            transparent_unspent_output_count: to_i64(
                evidence.row_counts.transparent_unspent_output_count,
            )?,
            transparent_unspent_output_by_address_count: to_i64(
                evidence
                    .row_counts
                    .transparent_unspent_output_by_address_count,
            )?,
            transparent_spent_output_count: to_i64(
                evidence.row_counts.transparent_spent_output_count,
            )?,
            transparent_address_transaction_count: to_i64(
                evidence.row_counts.transparent_address_transaction_count,
            )?,
            transparent_address_balance_count: to_i64(
                evidence.row_counts.transparent_address_balance_count,
            )?,
            reorg_undo_count: to_i64(evidence.row_counts.reorg_undo_count)?,
            block_hash_by_height_count: to_i64(evidence.row_counts.block_hash_by_height_count)?,
            utxo_count: to_i64(evidence.utxo_summary.utxo_count)?,
            total_value_zat: to_i64(evidence.utxo_summary.total_value_zat)?,
            utxo_commitment_scheme_id: scheme_id,
            utxo_commitment: evidence.utxo_summary.commitment.accumulator().to_vec(),
        }),
    })
}

const CONTROL_INSERT_PREFIX: &str = "(
    id, store_identity, schema_version, value_encoding_version, network_id,
    canonical_contract_identity, required_canonical_replay_format_version,
    required_canonical_facts_digest_version, required_canonical_sequence_digest_version,
    supported_reorg_depth, writer_generation, build_state,
    settled_tip_height, settled_tip_hash,
    source_chain_epoch_id, source_tip_height, source_tip_hash,
    source_event_sequence, source_event_cursor, source_sequence_digest_version,
    source_sequence_block_count, source_sequence_digest, accumulator_version,
    projection_accumulator, transparent_unspent_output_count,
    transparent_unspent_output_by_address_count, transparent_spent_output_count,
    transparent_address_transaction_count, transparent_address_balance_count,
    reorg_undo_count, block_hash_by_height_count, utxo_count, total_value_zat,
    utxo_commitment_scheme_id, utxo_commitment
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
    $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26,
    $27, $28, $29, $30, $31, $32, $33, $34, $35
)";

async fn insert_control_row(
    client: &Client,
    wallet_schema: &str,
    row: &ControlRowInsert,
) -> std::result::Result<u64, tokio_postgres::Error> {
    let sql = format!("INSERT INTO {wallet_schema}.wallet_control {CONTROL_INSERT_PREFIX}");
    let r = row.ready.as_ref();
    let epoch_id = r.map(|f| f.source_chain_epoch_id);
    let tip_height = r.map(|f| f.source_tip_height);
    let tip_hash = r.map(|f| f.source_tip_hash.as_slice());
    let event_seq = r.map(|f| f.source_event_sequence);
    let event_cursor = r.map(|f| f.source_event_cursor.as_slice());
    let seq_dig_ver = r.map(|f| f.source_sequence_digest_version);
    let seq_blk_cnt = r.map(|f| f.source_sequence_block_count);
    let seq_dig = r.map(|f| f.source_sequence_digest.as_slice());
    let acc_ver = r.map(|f| f.accumulator_version);
    let acc = r.map(|f| f.projection_accumulator.as_slice());
    let uo_cnt = r.map(|f| f.transparent_unspent_output_count);
    let uo_addr_cnt = r.map(|f| f.transparent_unspent_output_by_address_count);
    let so_cnt = r.map(|f| f.transparent_spent_output_count);
    let atx_cnt = r.map(|f| f.transparent_address_transaction_count);
    let abal_cnt = r.map(|f| f.transparent_address_balance_count);
    let undo_cnt = r.map(|f| f.reorg_undo_count);
    let bh_cnt = r.map(|f| f.block_hash_by_height_count);
    let utxo_cnt = r.map(|f| f.utxo_count);
    let total_zat = r.map(|f| f.total_value_zat);
    let scheme = r.map(|f| f.utxo_commitment_scheme_id);
    let commit = r.map(|f| f.utxo_commitment.as_slice());

    client
        .execute_typed(
            &sql,
            &[
                (&row.id, Type::INT2),
                (&row.store_identity, Type::TEXT),
                (&row.schema_version, Type::INT4),
                (&row.value_encoding_version, Type::INT4),
                (&row.network_id, Type::INT4),
                (&row.canonical_contract_identity, Type::TEXT),
                (&row.required_canonical_replay_format_version, Type::INT8),
                (&row.required_canonical_facts_digest_version, Type::INT4),
                (&row.required_canonical_sequence_digest_version, Type::INT4),
                (&row.supported_reorg_depth, Type::INT8),
                (&row.writer_generation, Type::INT8),
                (&row.build_state, Type::INT2),
                (&row.settled_tip_height, Type::INT8),
                (&row.settled_tip_hash, Type::BYTEA),
                (&epoch_id, Type::INT8),
                (&tip_height, Type::INT8),
                (&tip_hash, Type::BYTEA),
                (&event_seq, Type::INT8),
                (&event_cursor, Type::BYTEA),
                (&seq_dig_ver, Type::INT4),
                (&seq_blk_cnt, Type::INT8),
                (&seq_dig, Type::BYTEA),
                (&acc_ver, Type::INT4),
                (&acc, Type::BYTEA),
                (&uo_cnt, Type::INT8),
                (&uo_addr_cnt, Type::INT8),
                (&so_cnt, Type::INT8),
                (&atx_cnt, Type::INT8),
                (&abal_cnt, Type::INT8),
                (&undo_cnt, Type::INT8),
                (&bh_cnt, Type::INT8),
                (&utxo_cnt, Type::INT8),
                (&total_zat, Type::INT8),
                (&scheme, Type::INT4),
                (&commit, Type::BYTEA),
            ],
        )
        .await
}

fn assert_pg_sqlstate(
    outcome: std::result::Result<u64, tokio_postgres::Error>,
    expected: &SqlState,
    label: &str,
) -> Result<()> {
    match outcome {
        Ok(rows) => Err(eyre!(
            "{label}: expected PostgreSQL SQLSTATE {}, but succeeded ({rows} rows)",
            expected.code()
        )),
        Err(err) => {
            let actual = err.as_db_error().map(DbError::code);
            if actual != Some(expected) {
                return Err(eyre!(
                    "{label}: expected SQLSTATE {}, got {actual:?} ({err})",
                    expected.code()
                ));
            }
            Ok(())
        }
    }
}

async fn insert_live_deltas(
    client: &Client,
    wallet_schema: &str,
    block_hash: &[u8],
    txid: &[u8],
    lock_hash: &[u8],
) -> Result<()> {
    let encoded_lock = vec![1_u8; 21];
    client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.live_created_output
                 (block_hash, creating_txid, output_index, lock_hash, encoded_lock,
                  creating_height, creating_tx_index, value_zat)
                 VALUES ($1, $2, 0, $3, $4, 10, 0, 5000)"
            ),
            &[
                (&block_hash, Type::BYTEA),
                (&txid, Type::BYTEA),
                (&lock_hash, Type::BYTEA),
                (&encoded_lock, Type::BYTEA),
            ],
        )
        .await?;
    client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.live_spent_output
                 (block_hash, creating_txid, output_index, spending_txid,
                  spending_height, spending_tx_index, input_index, input_kind)
                 VALUES ($1, $2, 1, $3, 10, 1, 0, 0)"
            ),
            &[
                (&block_hash, Type::BYTEA),
                (&[0x01_u8; 32].as_slice(), Type::BYTEA),
                (&txid, Type::BYTEA),
            ],
        )
        .await?;
    client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.live_address_transaction
                 (block_hash, lock_hash, block_height, tx_index_in_block, transaction_id)
                 VALUES ($1, $2, 10, 0, $3)"
            ),
            &[
                (&block_hash, Type::BYTEA),
                (&lock_hash, Type::BYTEA),
                (&txid, Type::BYTEA),
            ],
        )
        .await?;
    client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.live_address_balance_delta
                 (block_hash, lock_hash, balance_delta)
                 VALUES ($1, $2, 5000)"
            ),
            &[(&block_hash, Type::BYTEA), (&lock_hash, Type::BYTEA)],
        )
        .await?;
    Ok(())
}

async fn verify_max_length_schemas(harness: &mut PgHarness) -> Result<()> {
    let max_canon = format!("{}{}", "c".repeat(54), std::process::id() % 1_000_000_000);
    let max_canon = format!("{max_canon:c<63}");
    let max_w1 = format!("{}one", "w".repeat(60));
    let max_w2 = format!("{}two", "w".repeat(60));
    harness.register_schema(&max_canon).await?;
    harness.register_schema(&max_w1).await?;
    harness.register_schema(&max_w2).await?;

    harness
        .client
        .batch_execute(&render_schema_ddl(&max_canon, Network::ZcashRegtest))
        .await?;
    harness
        .client
        .batch_execute(&render_wallet_schema_ddl(
            &max_w1,
            &max_canon,
            Network::ZcashRegtest,
        )?)
        .await?;
    harness
        .client
        .batch_execute(&render_wallet_schema_ddl(
            &max_w2,
            &max_canon,
            Network::ZcashRegtest,
        )?)
        .await?;

    for max_wallet in [&max_w1, &max_w2] {
        let rows = harness
            .client
            .query_typed(
                "SELECT indexname FROM pg_indexes WHERE schemaname = $1",
                &[(max_wallet, Type::TEXT)],
            )
            .await?;
        let present: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
        for expected in wallet_required_index_names(max_wallet)? {
            assert!(expected.len() <= 63);
            assert!(
                present.contains(&expected),
                "missing index {expected} in {max_wallet}: {present:?}"
            );
        }
        assert_eq!(WALLET_REQUIRED_INDEX_SUFFIXES.len(), 8);
    }

    let canon_idx_rows = harness
        .client
        .query_typed(
            "SELECT indexname FROM pg_indexes WHERE schemaname = $1",
            &[(&max_canon, Type::TEXT)],
        )
        .await?;
    let canon_indexes: Vec<String> = canon_idx_rows.iter().map(|row| row.get(0)).collect();
    assert!(
        canon_indexes
            .iter()
            .any(|n| n == "idx_displaced_block_hash")
    );
    assert!(
        canon_indexes
            .iter()
            .any(|n| n == "idx_transaction_location_height")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn wallet_ddl_is_idempotent_and_max_length_schemas_avoid_index_collisions() -> Result<()> {
    let (mut harness, wallet_schema, canonical_schema) = PgHarness::connect("ddl_idem").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;
    let repeated = harness.client.batch_execute(&ddl).await;
    assert!(
        repeated.is_err(),
        "running the DDL over a store must fail instead of recording a header"
    );

    let table_rows = harness
        .client
        .query_typed(
            "SELECT tablename FROM pg_tables WHERE schemaname = $1",
            &[(&wallet_schema, Type::TEXT)],
        )
        .await?;
    let created_tables: Vec<String> = table_rows.iter().map(|row| row.get(0)).collect();
    for required in WALLET_REQUIRED_TABLES {
        assert!(
            created_tables.iter().any(|name| name == required),
            "missing table {required}"
        );
    }

    let has_proj_digest: bool = harness
        .client
        .query_typed_one(
            "SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = $1 AND table_name = 'wallet_control'
                  AND column_name = 'projection_digest'
            )",
            &[(&wallet_schema, Type::TEXT)],
        )
        .await?
        .get(0);
    assert!(!has_proj_digest);

    verify_max_length_schemas(&mut harness).await?;
    harness.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn require_empty_wallet_store_exempts_fence_and_rejects_other_rows() -> Result<()> {
    let (mut harness, wallet_schema, canonical_schema) = PgHarness::connect("empty_chk").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;

    let txn = harness.client.transaction().await?;
    require_empty_wallet_store(&txn, &wallet_schema).await?;
    txn.commit().await?;

    harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.wallet_writer_fence
                 (id, owner_id, lease_term, lease_expires_at)
                 VALUES (1, 'owner-1', 1, clock_timestamp() + interval '60 seconds')"
            ),
            &[],
        )
        .await?;

    let txn = harness.client.transaction().await?;
    require_empty_wallet_store(&txn, &wallet_schema).await?;
    txn.commit().await?;

    harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.settled_block_hash (height, block_hash)
                 VALUES (1, $1)"
            ),
            &[(&[0x11_u8; 32].as_slice(), Type::BYTEA)],
        )
        .await?;

    let txn = harness.client.transaction().await?;
    let outcome = require_empty_wallet_store(&txn, &wallet_schema).await;
    assert!(matches!(
        outcome,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));
    txn.rollback().await?;

    harness.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn control_row_building_ready_and_eleven_mutations_enforce_check_constraints() -> Result<()> {
    let (harness, wallet_schema, canonical_schema) = PgHarness::connect("ctrl_chk").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;

    let mut building = sample_ready_row()?;
    building.build_state = 1;
    building.settled_tip_height = 10;
    building.settled_tip_hash = vec![0x10; 32];
    building.ready = None;
    insert_control_row(&harness.client, &wallet_schema, &building).await?;
    harness
        .client
        .batch_execute(&format!("DELETE FROM {wallet_schema}.wallet_control"))
        .await?;

    let valid_ready = sample_ready_row()?;
    insert_control_row(&harness.client, &wallet_schema, &valid_ready).await?;
    harness
        .client
        .batch_execute(&format!("DELETE FROM {wallet_schema}.wallet_control"))
        .await?;

    let mutations: [ControlMutation; 11] = [
        ("schema_version_mismatch", |row| row.schema_version = 0),
        ("contract_identity_mismatch", |row| {
            row.canonical_contract_identity = "other".to_owned();
        }),
        ("building_with_ready_columns", |row| row.build_state = 1),
        ("ready_with_null_columns", |row| row.ready = None),
        ("settled_above_source", |row| row.settled_tip_height = 21),
        ("equal_height_hash_mismatch", |row| {
            row.settled_tip_height = 20;
            if let Some(ready) = row.ready.as_mut() {
                ready.reorg_undo_count = 0;
            }
        }),
        ("reorg_undo_count_mismatch", |row| {
            if let Some(ready) = row.ready.as_mut() {
                ready.reorg_undo_count = 4;
            }
        }),
        ("block_hash_count_mismatch", |row| {
            if let Some(ready) = row.ready.as_mut() {
                ready.block_hash_by_height_count = 9;
            }
        }),
        ("address_output_count_mismatch", |row| {
            if let Some(ready) = row.ready.as_mut() {
                ready.transparent_unspent_output_by_address_count = 2;
            }
        }),
        ("utxo_count_mismatch", |row| {
            if let Some(ready) = row.ready.as_mut() {
                ready.utxo_count = 2;
            }
        }),
        ("cursor_sequence_mismatch", |row| {
            if let Some(ready) = row.ready.as_mut() {
                ready.source_event_cursor = WalletProjectionEventCursor::for_sequence(99)
                    .as_bytes()
                    .to_vec();
            }
        }),
    ];

    for (label, mutate) in mutations {
        let mut mutated = valid_ready.clone();
        mutate(&mut mutated);
        let outcome = insert_control_row(&harness.client, &wallet_schema, &mutated).await;
        assert_pg_sqlstate(outcome, &SqlState::CHECK_VIOLATION, label)?;
    }

    harness.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn encoded_lock_check_constraints_enforce_per_kind_lengths_in_postgres() -> Result<()> {
    let (harness, wallet_schema, canonical_schema) = PgHarness::connect("lock_chk").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;

    let insert_sql = format!(
        "INSERT INTO {wallet_schema}.settled_unspent_output
         (creating_txid, output_index, lock_hash, encoded_lock,
          creating_height, creating_tx_index, value_zat)
         VALUES ($1, $2, $3, $4, 1, 0, 100)"
    );
    let txid = [0xAA_u8; 32];
    let lock_hash = [0xBB_u8; 32];

    let valid_locks: [&[u8]; 6] = [&[0, 0], &[0, 0x51], &[0; 10], &[1; 21], &[2; 21], &[3; 35]];
    for (idx, lock) in valid_locks.iter().enumerate() {
        let out_idx = i32::try_from(idx)?;
        harness
            .client
            .execute_typed(
                &insert_sql,
                &[
                    (&txid.as_slice(), Type::BYTEA),
                    (&out_idx, Type::INT4),
                    (&lock_hash.as_slice(), Type::BYTEA),
                    (lock, Type::BYTEA),
                ],
            )
            .await?;
    }

    let invalid_locks: [&[u8]; 8] = [
        &[],
        &[0],
        &[1; 20],
        &[1; 22],
        &[2; 20],
        &[3; 34],
        &[3; 36],
        &[4; 35],
    ];
    for (idx, lock) in invalid_locks.iter().enumerate() {
        let out_idx = i32::try_from(100 + idx)?;
        let outcome = harness
            .client
            .execute_typed(
                &insert_sql,
                &[
                    (&txid.as_slice(), Type::BYTEA),
                    (&out_idx, Type::INT4),
                    (&lock_hash.as_slice(), Type::BYTEA),
                    (lock, Type::BYTEA),
                ],
            )
            .await;
        assert_pg_sqlstate(outcome, &SqlState::CHECK_VIOLATION, "invalid encoded_lock")?;
    }

    harness.cleanup().await
}

async fn admit_block_query(
    client: &Client,
    admit_sql: &str,
    block_hash: &[u8],
    height: i32,
    parent_hash: &[u8],
) -> std::result::Result<Option<bool>, tokio_postgres::Error> {
    let row = client
        .query_typed_opt(
            admit_sql,
            &[
                (&block_hash, Type::BYTEA),
                (&height, Type::INT4),
                (&parent_hash, Type::BYTEA),
            ],
        )
        .await?;
    Ok(row.map(|r| r.get(0)))
}

async fn displace_one_block(
    client: &Client,
    displace_sql: &str,
    block_hash: &[u8; 32],
) -> Result<()> {
    let batch = [block_hash.as_slice()];
    client
        .execute_typed(displace_sql, &[(&batch.as_slice(), Type::BYTEA_ARRAY)])
        .await?;
    Ok(())
}

async fn assert_competing_height_rejected(
    client: &Client,
    admit_sql: &str,
    competing_hash: &[u8; 32],
    height: i32,
    parent_hash: &[u8; 32],
) -> Result<()> {
    let conflict = client
        .execute_typed(
            admit_sql,
            &[
                (&competing_hash.as_slice(), Type::BYTEA),
                (&height, Type::INT4),
                (&parent_hash.as_slice(), Type::BYTEA),
            ],
        )
        .await;
    assert_pg_sqlstate(
        conflict,
        &SqlState::UNIQUE_VIOLATION,
        "competing active height",
    )
}

async fn admit_with_deltas(
    client: &Client,
    wallet_schema: &str,
    block_hash: &[u8; 32],
    parent_hash: &[u8; 32],
    expected_fresh: bool,
) -> Result<()> {
    let admit_sql = admit_live_block_sql(wallet_schema)?;
    assert_eq!(
        admit_block_query(client, &admit_sql, block_hash, 10, parent_hash).await?,
        Some(expected_fresh)
    );
    insert_live_deltas(
        client,
        wallet_schema,
        block_hash,
        block_hash,
        &[0x33_u8; 32],
    )
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_window_displace_admit_reorg_cycle_preserves_deltas_and_active_height() -> Result<()> {
    let (harness, wallet_schema, canonical_schema) = PgHarness::connect("aba_reorg").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;

    let displace_sql = displace_live_blocks_sql(&wallet_schema)?;
    let admit_sql = admit_live_block_sql(&wallet_schema)?;
    let settled_hash = [0x09_u8; 32];
    let primary_hash = [0xa1_u8; 32];
    let competing_hash = [0xb1_u8; 32];
    let height = 10_i32;

    admit_with_deltas(
        &harness.client,
        &wallet_schema,
        &primary_hash,
        &settled_hash,
        true,
    )
    .await?;

    assert_competing_height_rejected(
        &harness.client,
        &admit_sql,
        &competing_hash,
        height,
        &settled_hash,
    )
    .await?;
    assert_eq!(
        admit_block_query(
            &harness.client,
            &admit_sql,
            &primary_hash,
            height,
            &settled_hash
        )
        .await?,
        None
    );

    displace_one_block(&harness.client, &displace_sql, &primary_hash).await?;
    admit_with_deltas(
        &harness.client,
        &wallet_schema,
        &competing_hash,
        &settled_hash,
        true,
    )
    .await?;
    assert_eq!(
        admit_block_query(
            &harness.client,
            &admit_sql,
            &primary_hash,
            11,
            &settled_hash
        )
        .await?,
        None
    );

    displace_one_block(&harness.client, &displace_sql, &competing_hash).await?;
    assert_eq!(
        admit_block_query(
            &harness.client,
            &admit_sql,
            &primary_hash,
            height,
            &settled_hash
        )
        .await?,
        Some(false)
    );

    assert_active_height_and_deltas(&harness.client, &wallet_schema, height, &primary_hash).await?;
    harness.cleanup().await
}

async fn assert_active_height_and_deltas(
    client: &Client,
    wallet_schema: &str,
    height: i32,
    expected_hash: &[u8; 32],
) -> Result<()> {
    let active_rows = client
        .query_typed(
            &format!(
                "SELECT block_hash, displaced_at IS NULL FROM {wallet_schema}.live_block
                 WHERE height = $1 AND displaced = FALSE"
            ),
            &[(&height, Type::INT4)],
        )
        .await?;
    assert_eq!(active_rows.len(), 1);
    assert_eq!(active_rows[0].get::<_, Vec<u8>>(0), expected_hash);
    assert!(active_rows[0].get::<_, bool>(1));

    for table in [
        "live_created_output",
        "live_spent_output",
        "live_address_transaction",
        "live_address_balance_delta",
    ] {
        let cnt: i64 = client
            .query_typed_one(
                &format!("SELECT COUNT(*) FROM {wallet_schema}.{table} WHERE block_hash = $1"),
                &[(&expected_hash.as_slice(), Type::BYTEA)],
            )
            .await?
            .get(0);
        assert_eq!(cnt, 1, "preserved delta row missing in {table}");
    }
    Ok(())
}

async fn seed_prune_fixture(
    client: &Client,
    wallet_schema: &str,
    hashes: [[u8; 32]; 3],
) -> Result<SystemTime> {
    insert_control_row(client, wallet_schema, &sample_ready_row()?).await?;
    let admit_sql = admit_live_block_sql(wallet_schema)?;
    let displace_sql = displace_live_blocks_sql(wallet_schema)?;
    let parent = [0x01_u8; 32];
    let lock_hash = [0x44_u8; 32];

    for (idx, hash) in hashes.into_iter().enumerate() {
        let height = 10 + i64::try_from(idx)?;
        admit_block_query(client, &admit_sql, &hash, i32::try_from(height)?, &parent).await?;
        insert_live_deltas(client, wallet_schema, &hash, &hash, &lock_hash).await?;
    }

    let cutoff: SystemTime = client
        .query_typed_one("SELECT clock_timestamp() + interval '1 second'", &[])
        .await?
        .get(0);

    for (hash, offset) in [
        (hashes[1], "- interval '120 seconds'"),
        (hashes[2], "+ interval '120 seconds'"),
    ] {
        let batch = [hash.as_slice()];
        client
            .execute_typed(&displace_sql, &[(&batch.as_slice(), Type::BYTEA_ARRAY)])
            .await?;
        client
            .execute_typed(
                &format!(
                    "UPDATE {wallet_schema}.live_block
                     SET displaced_at = $1 {offset}
                     WHERE block_hash = $2"
                ),
                &[
                    (&cutoff, Type::TIMESTAMPTZ),
                    (&hash.as_slice(), Type::BYTEA),
                ],
            )
            .await?;
    }
    Ok(cutoff)
}

async fn run_prune_query(
    client: &Client,
    prune_sql: &str,
    owner: &str,
    lease_term: i64,
    cutoff: SystemTime,
) -> Result<Vec<Vec<u8>>> {
    let rows = client
        .query_typed(
            prune_sql,
            &[
                (&owner, Type::TEXT),
                (&lease_term, Type::INT8),
                (&cutoff, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn prune_displaced_live_blocks_enforces_writer_fence_lease() -> Result<()> {
    let (harness, wallet_schema, canonical_schema) = PgHarness::connect("prune_lease").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;

    let hash_a = [0xaa_u8; 32];
    let hash_b = [0xbb_u8; 32];
    let hash_c = [0xcc_u8; 32];
    let cutoff =
        seed_prune_fixture(&harness.client, &wallet_schema, [hash_a, hash_b, hash_c]).await?;
    let prune_sql = prune_displaced_live_blocks_sql(&wallet_schema)?;

    harness
        .client
        .batch_execute(&format!(
            "INSERT INTO {wallet_schema}.wallet_writer_fence
             (id, owner_id, lease_term, lease_expires_at)
             VALUES (1, 'writer-1', 1, clock_timestamp() - interval '30 seconds')"
        ))
        .await?;
    assert_eq!(
        run_prune_query(&harness.client, &prune_sql, "writer-1", 1, cutoff).await?,
        Vec::<Vec<u8>>::new()
    );

    harness
        .client
        .batch_execute(&format!(
            "UPDATE {wallet_schema}.wallet_writer_fence
             SET lease_expires_at = clock_timestamp() + interval '60 seconds'
             WHERE id = 1"
        ))
        .await?;
    assert_eq!(
        run_prune_query(&harness.client, &prune_sql, "writer-2", 1, cutoff).await?,
        Vec::<Vec<u8>>::new()
    );

    let pruned = run_prune_query(&harness.client, &prune_sql, "writer-1", 1, cutoff).await?;
    assert_eq!(pruned, vec![hash_b.to_vec()]);

    let remaining: Vec<Vec<u8>> = harness
        .client
        .query_typed(
            &format!("SELECT block_hash FROM {wallet_schema}.live_block ORDER BY height ASC"),
            &[],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(remaining, vec![hash_a.to_vec(), hash_c.to_vec()]);

    let b_deltas: i64 = harness
        .client
        .query_typed_one(
            &format!(
                "SELECT COUNT(*) FROM {wallet_schema}.live_created_output WHERE block_hash = $1"
            ),
            &[(&hash_b.as_slice(), Type::BYTEA)],
        )
        .await?
        .get(0);
    assert_eq!(b_deltas, 0);

    harness.cleanup().await
}

async fn verify_reader_role(
    txn: &Transaction<'_>,
    wallet_schema: &str,
    canonical_schema: &str,
    reader: &str,
) -> Result<()> {
    verify_canonical_admission_reads(txn, canonical_schema, reader).await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {reader}"))
        .await?;
    txn.query_typed_one(
        &format!("SELECT 1 FROM {wallet_schema}.store_header_v1"),
        &[],
    )
    .await?;
    let _: i64 = txn
        .query_typed_one(
            &format!("SELECT COUNT(*) FROM {wallet_schema}.live_block"),
            &[],
        )
        .await?
        .get(0);
    let _: i64 = txn
        .query_typed_one(
            &format!("SELECT COUNT(*) FROM {canonical_schema}.store_metadata"),
            &[],
        )
        .await?
        .get(0);
    let _: i64 = txn
        .query_typed_one(
            &format!("SELECT COUNT(*) FROM {canonical_schema}.canonical_writer_reorg_halt"),
            &[],
        )
        .await?
        .get(0);
    let _: i64 = txn
        .query_typed_one(
            &format!("SELECT COUNT(*) FROM {canonical_schema}.writer_freshness"),
            &[],
        )
        .await?
        .get(0);
    txn.batch_execute("SAVEPOINT reader_fence_read").await?;
    let reader_fence_read = txn
        .execute_typed(
            &format!("SELECT 1 FROM {wallet_schema}.wallet_writer_fence"),
            &[],
        )
        .await;
    assert_pg_sqlstate(
        reader_fence_read,
        &SqlState::INSUFFICIENT_PRIVILEGE,
        "reader read wallet_writer_fence",
    )?;
    // The refused read aborts the transaction; return to the savepoint before
    // the next expected refusal.
    txn.batch_execute("ROLLBACK TO SAVEPOINT reader_fence_read")
        .await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {reader}"))
        .await?;
    txn.batch_execute("SAVEPOINT reader_insert").await?;
    let reader_insert = txn
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.live_block
                 (block_hash, height, parent_hash, displaced, displaced_at)
                 VALUES ($1, 1, $2, FALSE, NULL)"
            ),
            &[
                (&[0xaa_u8; 32].as_slice(), Type::BYTEA),
                (&[0xbb_u8; 32].as_slice(), Type::BYTEA),
            ],
        )
        .await;
    let outcome = assert_pg_sqlstate(
        reader_insert,
        &SqlState::INSUFFICIENT_PRIVILEGE,
        "reader insert into live_block",
    );
    txn.batch_execute("ROLLBACK TO SAVEPOINT reader_insert")
        .await?;
    outcome
}

/// Requires `role` to lock and read the tables every canonical open needs to
/// admit the store.
async fn verify_canonical_admission_reads(
    txn: &Transaction<'_>,
    canonical_schema: &str,
    role: &str,
) -> Result<()> {
    txn.batch_execute(&format!(
        "SET LOCAL ROLE {role};
         LOCK TABLE ONLY {canonical_schema}.store_header_v1 IN ACCESS SHARE MODE;
         SELECT 1 FROM {canonical_schema}.store_header_v1;
         SELECT 1 FROM {canonical_schema}.schema_migrations_v1;"
    ))
    .await?;
    Ok(())
}

async fn verify_writer_role(
    txn: &Transaction<'_>,
    wallet_schema: &str,
    canonical_schema: &str,
    writer: &str,
) -> Result<()> {
    verify_canonical_admission_reads(txn, canonical_schema, writer).await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {writer}"))
        .await?;
    txn.query_typed_one(
        &format!("SELECT 1 FROM {wallet_schema}.store_header_v1"),
        &[],
    )
    .await?;
    txn.batch_execute("SAVEPOINT writer_header").await?;
    let header_write = txn
        .execute_typed(
            &format!("UPDATE {wallet_schema}.store_header_v1 SET schema_version = 2"),
            &[],
        )
        .await;
    assert_pg_sqlstate(
        header_write,
        &SqlState::INSUFFICIENT_PRIVILEGE,
        "writer header update",
    )?;
    txn.batch_execute("ROLLBACK TO SAVEPOINT writer_header")
        .await?;
    txn.execute_typed(
        &format!(
            "INSERT INTO {wallet_schema}.live_block
             (block_hash, height, parent_hash, displaced, displaced_at)
             VALUES ($1, 1, $2, FALSE, NULL)"
        ),
        &[
            (&[0xaa_u8; 32].as_slice(), Type::BYTEA),
            (&[0xbb_u8; 32].as_slice(), Type::BYTEA),
        ],
    )
    .await?;
    txn.query_typed_one(
        &format!("SELECT COUNT(*) FROM {canonical_schema}.store_metadata"),
        &[],
    )
    .await?;
    txn.query_typed_one(
        &format!("SELECT COUNT(*) FROM {canonical_schema}.canonical_writer_reorg_halt"),
        &[],
    )
    .await?;
    txn.query_typed_one(
        &format!("SELECT COUNT(*) FROM {canonical_schema}.writer_freshness"),
        &[],
    )
    .await?;
    let mempool_read = txn
        .execute_typed(&format!("SELECT 1 FROM {canonical_schema}.mempool_tx"), &[])
        .await;
    assert_pg_sqlstate(
        mempool_read,
        &SqlState::INSUFFICIENT_PRIVILEGE,
        "writer read mempool_tx",
    )
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn wallet_role_grants_enforce_least_privilege_and_reader_denies_insert() -> Result<()> {
    let (mut harness, wallet_schema, canonical_schema) = PgHarness::connect("roles").await?;
    let (owner, writer, reader) = harness.create_disposable_roles("roles").await?;
    let roles = WalletSchemaRoles::new(&owner, &writer, &reader)?;

    harness
        .client
        .batch_execute(&render_schema_ddl(&canonical_schema, Network::ZcashRegtest))
        .await?;
    harness
        .client
        .batch_execute(&render_wallet_schema_ddl(
            &wallet_schema,
            &canonical_schema,
            Network::ZcashRegtest,
        )?)
        .await?;
    let grants = render_wallet_role_grants_ddl(&wallet_schema, &canonical_schema, &roles)?;
    harness.client.batch_execute(&grants).await?;
    harness.client.batch_execute(&grants).await?;

    let txn = harness.client.transaction().await?;
    verify_reader_role(&txn, &wallet_schema, &canonical_schema, &reader).await?;
    txn.rollback().await?;

    let txn = harness.client.transaction().await?;
    verify_writer_role(&txn, &wallet_schema, &canonical_schema, &writer).await?;
    txn.rollback().await?;

    let txn = harness.client.transaction().await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {writer}"))
        .await?;
    let writer_ddl = txn
        .execute_typed(&format!("CREATE TABLE {wallet_schema}.bad (id int)"), &[])
        .await;
    assert_pg_sqlstate(writer_ddl, &SqlState::INSUFFICIENT_PRIVILEGE, "writer DDL")?;
    txn.rollback().await?;

    // Verify ALTER DEFAULT PRIVILEGES applies to future tables created by schema_owner.
    let txn = harness.client.transaction().await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {owner}"))
        .await?;
    txn.batch_execute(&format!(
        "CREATE TABLE {wallet_schema}.future_probe (id INT4 NOT NULL)"
    ))
    .await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {writer}"))
        .await?;
    txn.batch_execute(&format!(
        "INSERT INTO {wallet_schema}.future_probe VALUES (1)"
    ))
    .await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {reader}"))
        .await?;
    txn.batch_execute("SAVEPOINT reader_probe").await?;
    let reader_probe_select = txn
        .execute_typed(&format!("SELECT 1 FROM {wallet_schema}.future_probe"), &[])
        .await;
    assert_pg_sqlstate(
        reader_probe_select,
        &SqlState::INSUFFICIENT_PRIVILEGE,
        "reader select from future_probe",
    )?;
    txn.batch_execute("ROLLBACK TO SAVEPOINT reader_probe")
        .await?;
    txn.batch_execute(&format!("SET LOCAL ROLE {reader}"))
        .await?;
    let reader_probe_insert = txn
        .execute_typed(
            &format!("INSERT INTO {wallet_schema}.future_probe VALUES (2)"),
            &[],
        )
        .await;
    assert_pg_sqlstate(
        reader_probe_insert,
        &SqlState::INSUFFICIENT_PRIVILEGE,
        "reader insert into future_probe",
    )?;
    txn.rollback().await?;

    harness.cleanup().await
}

/// The privileges `role` holds on `{wallet_schema}.{table}`, as one letter
/// each of `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `TRUNCATE`.
async fn table_privileges(
    client: &Client,
    role: &str,
    wallet_schema: &str,
    table: &str,
) -> Result<String> {
    let row = client
        .query_one(
            "SELECT string_agg(left(privilege, 1), '' ORDER BY position)
             FROM unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE'])
                  WITH ORDINALITY AS wanted(privilege, position)
             WHERE has_table_privilege($1, $2, privilege)",
            &[&role, &format!("{wallet_schema}.{table}")],
        )
        .await?;
    Ok(row.get::<_, Option<String>>(0).unwrap_or_default())
}

/// Every privilege granted to `role` on `{wallet_schema}.{table}`, by the
/// name the catalog lists it under, so one a newer server adds is included.
async fn granted_privileges(
    client: &Client,
    role: &str,
    wallet_schema: &str,
    table: &str,
) -> Result<String> {
    let row = client
        .query_one(
            "SELECT string_agg(g.privilege_type, ',' ORDER BY g.privilege_type)
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             CROSS JOIN LATERAL aclexplode(c.relacl) g
             WHERE n.nspname = $1 AND c.relname = $2 AND pg_get_userbyid(g.grantee) = $3",
            &[&wallet_schema, &table, &role],
        )
        .await?;
    Ok(row.get::<_, Option<String>>(0).unwrap_or_default())
}

/// The header and the ledger stay owner-written.
///
/// The writer's default privileges cover every table the owner creates later
/// in the wallet schema, and an operator can widen them to `ALL`, which
/// includes PostgreSQL 17's `MAINTAIN`. Both runtime roles hold `SELECT` on
/// the two tables and nothing else, as first provisioned and when the owner
/// creates the tables again.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_wallet_header_and_ledger_stay_owner_written() -> Result<()> {
    let (mut harness, wallet_schema, canonical_schema) = PgHarness::connect("ledger").await?;
    let (owner, writer, reader) = harness.create_disposable_roles("ledger").await?;
    let roles = WalletSchemaRoles::new(&owner, &writer, &reader)?;
    let wallet_ddl =
        render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    let grants = render_wallet_role_grants_ddl(&wallet_schema, &canonical_schema, &roles)?;
    harness
        .client
        .batch_execute(&render_schema_ddl(&canonical_schema, Network::ZcashRegtest))
        .await?;
    harness.client.batch_execute(&wallet_ddl).await?;
    harness.client.batch_execute(&grants).await?;

    let assert_owner_written = |stage: &'static str, reader_is_granted: bool| {
        let (client, wallet_schema) = (&harness.client, wallet_schema.as_str());
        let (writer, reader) = (writer.as_str(), reader.as_str());
        async move {
            for table in ["store_header_v1", "schema_migrations_v1"] {
                assert_eq!(
                    granted_privileges(client, writer, wallet_schema, table).await?,
                    "SELECT",
                    "{stage}: writer on {table}"
                );
                if reader_is_granted {
                    assert_eq!(
                        granted_privileges(client, reader, wallet_schema, table).await?,
                        "SELECT",
                        "{stage}: reader on {table}"
                    );
                }
            }
            assert_eq!(
                table_privileges(client, writer, wallet_schema, "wallet_control").await?,
                "SIUDT",
                "{stage}: writer on wallet_control"
            );
            if reader_is_granted {
                assert_eq!(
                    granted_privileges(client, reader, wallet_schema, "wallet_control").await?,
                    "SELECT",
                    "{stage}: the reader reads the wallet"
                );
            }
            Result::<()>::Ok(())
        }
    };
    assert_owner_written("provisioned", true).await?;

    // An operator widens the writer's default privileges to every table
    // privilege. The owner then drops the wallet's tables and creates them
    // again.
    harness
        .client
        .batch_execute(&format!(
            "ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {wallet_schema}
                 GRANT ALL ON TABLES TO {writer};
             DO $$ DECLARE dropped record; BEGIN
                 FOR dropped IN SELECT tablename FROM pg_tables WHERE schemaname = '{wallet_schema}'
                 LOOP EXECUTE format('DROP TABLE {wallet_schema}.%I CASCADE', dropped.tablename);
                 END LOOP;
                 EXECUTE format('GRANT CREATE ON DATABASE %I TO {owner}', current_database());
             END $$;
             SET ROLE {owner};"
        ))
        .await?;
    let recreated = harness.client.batch_execute(&wallet_ddl).await;
    harness.client.batch_execute("RESET ROLE").await?;
    recreated?;
    // No default privilege names the reader, so it holds nothing until the
    // grants are applied again.
    assert_owner_written("created again by the owner", false).await?;
    harness.client.batch_execute(&grants).await?;
    assert_owner_written("granted again", true).await?;

    harness.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn settled_reader_queries_left_join_missing_block_hash_as_null() -> Result<()> {
    let (harness, wallet_schema, canonical_schema) = PgHarness::connect("left_join").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;

    let lock_hash = [0x55_u8; 32];
    let encoded_lock = [1_u8; 21];
    let tx_ok = [0x10_u8; 32];
    let tx_missing_hash = [0x20_u8; 32];
    let hash_5 = [0x05_u8; 32];

    harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.settled_block_hash (height, block_hash) VALUES (5, $1)"
            ),
            &[(&hash_5.as_slice(), Type::BYTEA)],
        )
        .await?;
    for (txid, height) in [(tx_ok, 5_i64), (tx_missing_hash, 6_i64)] {
        harness
            .client
            .execute_typed(
                &format!(
                    "INSERT INTO {wallet_schema}.settled_unspent_output
                     (creating_txid, output_index, lock_hash, encoded_lock,
                      creating_height, creating_tx_index, value_zat)
                     VALUES ($1, 0, $2, $3, $4, 0, 1000)"
                ),
                &[
                    (&txid.as_slice(), Type::BYTEA),
                    (&lock_hash.as_slice(), Type::BYTEA),
                    (&encoded_lock.as_slice(), Type::BYTEA),
                    (&i32::try_from(height)?, Type::INT4),
                ],
            )
            .await?;
    }

    let addr_sql = settled_unspent_outputs_by_address_sql(&wallet_schema)?;
    let addr_rows = harness
        .client
        .query_typed(
            &addr_sql,
            &[
                (&lock_hash.as_slice(), Type::BYTEA),
                (&0_i32, Type::INT4),
                (&Option::<i32>::None, Type::INT4),
                (&Option::<&[u8]>::None, Type::BYTEA),
                (&Option::<i32>::None, Type::INT4),
                (&10_i64, Type::INT8),
            ],
        )
        .await?;
    assert_eq!(addr_rows.len(), 2);
    assert_eq!(
        addr_rows[0].get::<_, Option<Vec<u8>>>(6),
        Some(hash_5.to_vec())
    );
    assert_eq!(addr_rows[1].get::<_, Option<Vec<u8>>>(6), None);

    let spend_sql = settled_outpoint_spend_status_sql(&wallet_schema)?;
    let txids = [tx_ok.as_slice(), tx_missing_hash.as_slice()];
    let indices = [0_i32, 0_i32];
    let spend_rows = harness
        .client
        .query_typed(
            &spend_sql,
            &[
                (&txids.as_slice(), Type::BYTEA_ARRAY),
                (&indices.as_slice(), Type::INT4_ARRAY),
            ],
        )
        .await?;
    assert_eq!(spend_rows.len(), 2);
    assert_eq!(
        spend_rows[0].get::<_, Option<Vec<u8>>>(6),
        Some(hash_5.to_vec())
    );
    assert_eq!(spend_rows[1].get::<_, Option<Vec<u8>>>(6), None);

    harness.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn settled_tx_spends_enforces_bucket_bounds_and_logical_counts() -> Result<()> {
    let (harness, wallet_schema, canonical_schema) = PgHarness::connect("tx_spends").await?;
    let ddl = render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
    harness.client.batch_execute(&ddl).await?;
    let creating_txid = [0x61_u8; 32];

    let bucket_0_spends = vec![0_u8; 49 * 32];
    let bucket_1_spends = vec![0_u8; 49 * 5];
    harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.settled_tx_spends
                 (creating_txid, output_bucket, entry_count, spends)
                 VALUES ($1, 0, 32, $2), ($1, 1, 5, $3)"
            ),
            &[
                (&creating_txid.as_slice(), Type::BYTEA),
                (&bucket_0_spends.as_slice(), Type::BYTEA),
                (&bucket_1_spends.as_slice(), Type::BYTEA),
            ],
        )
        .await?;

    let count_sql = zinder_postgres::logical_transparent_spent_output_count_sql(&wallet_schema)?;
    let logical_count: i64 = harness.client.query_one(&count_sql, &[]).await?.get(0);
    assert_eq!(logical_count, 37);

    // Reject entry_count > 32 and mismatched byte length.
    let too_many = vec![0_u8; 49 * 33];
    let over_cap = harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.settled_tx_spends
                 (creating_txid, output_bucket, entry_count, spends)
                 VALUES ($1, 2, 33, $2)"
            ),
            &[
                (&creating_txid.as_slice(), Type::BYTEA),
                (&too_many.as_slice(), Type::BYTEA),
            ],
        )
        .await;
    assert_pg_sqlstate(over_cap, &SqlState::CHECK_VIOLATION, "entry_count > 32")?;

    let bad_len = vec![0_u8; 48];
    let bad_len_res = harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {wallet_schema}.settled_tx_spends
                 (creating_txid, output_bucket, entry_count, spends)
                 VALUES ($1, 2, 1, $2)"
            ),
            &[
                (&creating_txid.as_slice(), Type::BYTEA),
                (&bad_len.as_slice(), Type::BYTEA),
            ],
        )
        .await;
    assert_pg_sqlstate(bad_len_res, &SqlState::CHECK_VIOLATION, "spends length")?;

    harness.cleanup().await
}
