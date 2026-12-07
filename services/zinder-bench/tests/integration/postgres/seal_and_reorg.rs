//! Seal retries after a crash between the blob and SQL steps, live-tail
//! reorgs that restore displaced outputs, and the `K = 128` address-history
//! chunk layout shared by bulk builds and seals.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use eyre::{Result, eyre};
use tempfile::tempdir;
use tokio_postgres::Client;
use zinder_bench::{
    fixture::{
        CapturedBlockId, CapturedSubtreeRoot, FixtureManifest, FixtureNodeSource, SubtreeRootSet,
    },
    postgres::{
        database::{close_postgres, connect_postgres},
        loader::{
            BulkStreamConfig, BulkStreamOutcome, PendingSealTransition, StreamingPrepareState,
            WriterFenceHandle, acquire_post_finalize_writer_term, execute_streaming_bulk_load,
            mark_schema_completed, persist_sealed_tail_transition, prepare_block_range_from_source,
        },
        reader::{ValidationExpectations, validate_persisted_state_read_only},
        schema::{
            BENCHMARK_LEASE_DURATION_MS, MAX_SETTLED_SEGMENT_BYTES, build_create_schema_sql,
            build_wallet_finalize_schema_sql,
        },
        segment_blob_store::{
            LocalSegmentBlobStore, SegmentBlobKey, SegmentBlobStore, bundle_segments,
        },
        segment_builder::PreparedSettledBlock,
        tip_follow::{TipAdvanceTarget, TipFollowState},
        wallet_projection::ProvisionalWalletProjection,
        wallet_tables::{decode_address_history, decode_output_spends, seal_wallet_live_tail},
    },
};
use zinder_core::{
    BlockHeight, Network, ShieldedProtocol,
    wire::{encode_internal_transaction_id, encode_transparent_lock_hash},
};
use zinder_testkit::sample_regtest_upgrade_activations;

use super::{
    DATABASE_URL_ENV, drop_leftover_schemas, regtest_chain_blocks, regtest_seal_layout,
    regtest_tip_follow_parameters, write_fixture_dir_with_subtree_roots,
    write_postgres_regtest_fixture,
};

const WALLET_TABLES: [&str; 5] = [
    "wallet_unspent_output",
    "wallet_tx_spends",
    "wallet_address_tx_chunk",
    "wallet_live_address_tx",
    "wallet_live_spent_output",
];

/// A bulk build of the first `bulk_block_count` blocks of `fixture` with
/// three-block segments and a three-block live tail.
struct BulkBuild {
    manifest: FixtureManifest,
    source: FixtureNodeSource,
    wallet: ProvisionalWalletProjection,
    outcome: BulkStreamOutcome,
}

async fn bulk_build(
    client: &mut Client,
    fixture: &Path,
    schema: &str,
    (bulk_block_count, blob_store): (usize, &Arc<dyn SegmentBlobStore>),
) -> Result<BulkBuild> {
    let manifest = FixtureManifest::read(fixture)?;
    let manifest_sha256 = manifest.digest_sha256()?;
    let source = FixtureNodeSource::open(fixture, &manifest)?;
    let mut wallet = ProvisionalWalletProjection::new();
    let outcome = execute_streaming_bulk_load(
        client,
        &source,
        &BulkStreamConfig {
            manifest: &manifest,
            manifest_sha256: &manifest_sha256,
            schema_name: schema,
            full_blocks: false,
            max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
            settled_segment_blocks: 3,
            live_tail_max_blocks: 3,
            bulk_block_count,
            seed_lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
            post_finalize_lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
            segment_blob_store: Arc::clone(blob_store),
        },
        StreamingPrepareState::new(
            manifest.activations_typed()?,
            false,
            BlockHeight::new(manifest.from_height),
        ),
        &mut wallet,
    )
    .await?;
    Ok(BulkBuild {
        manifest,
        source,
        wallet,
        outcome,
    })
}

fn fence_of(writer_epoch: i64) -> WriterFenceHandle {
    WriterFenceHandle {
        writer_epoch,
        lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
    }
}

/// What a correct store holds after the writer's own bookkeeping.
fn writer_expectations(
    schema: &str,
    prepare_state: &StreamingPrepareState,
    wallet: &ProvisionalWalletProjection,
) -> Result<ValidationExpectations> {
    let (first_height, _, _) = prepare_state
        .first_block_meta
        .ok_or_else(|| eyre!("no first block"))?;
    let (tip_height, tip_hash, _) = prepare_state
        .last_block_meta
        .ok_or_else(|| eyre!("no tip block"))?;
    Ok(ValidationExpectations {
        schema_name: schema.to_owned(),
        network: Network::ZcashRegtest,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        live_tail_max_blocks: 3,
        expected_first_height: first_height,
        expected_tip_height: tip_height,
        expected_tip_hash: tip_hash,
        expected_sequence_digest_hex: hex::encode(
            prepare_state.sequence_builder.clone().finish().as_bytes(),
        ),
        expected_transaction_location_rows: prepare_state.total_tx_count,
        expected_block_header_rows: u64::from(tip_height.value() - first_height.value() + 1),
        expected_tree_state_checkpoint_rows: prepare_state.total_checkpoint_count,
        expected_subtree_root_rows: prepare_state.total_subtree_root_count,
        expected_unspent_outputs: wallet.live_utxo_count(),
        expected_spent_outputs: wallet.utxo_count() - wallet.live_utxo_count(),
        expected_address_tx_entries: wallet.address_tx_count(),
    })
}

/// Marks the schema complete at the writer's digest and validates it on the
/// same connection.
async fn complete_and_validate(
    client: &Client,
    schema: &str,
    (prepare_state, wallet): (&StreamingPrepareState, &ProvisionalWalletProjection),
    blob_store: &dyn SegmentBlobStore,
) -> Result<()> {
    let expectations = writer_expectations(schema, prepare_state, wallet)?;
    mark_schema_completed(client, schema, &expectations.expected_sequence_digest_hex).await?;
    validate_persisted_state_read_only(client, &expectations, blob_store).await?;
    Ok(())
}

async fn catalog_rows_starting_at(client: &Client, schema: &str, height: i64) -> Result<i64> {
    Ok(client
        .query_one(
            &format!(
                "SELECT COUNT(*)::BIGINT FROM {schema}.canonical_settled_segment WHERE start_height = $1"
            ),
            &[&height],
        )
        .await?
        .get(0))
}

/// Every blob of `seal` with its byte length.
fn sealed_blob_keys(seal: &PendingSealTransition) -> Result<Vec<(SegmentBlobKey, u64)>> {
    seal.bundles
        .iter()
        .flat_map(bundle_segments)
        .map(|segment| Ok((segment.content_sha256, u64::try_from(segment.bytes.len())?)))
        .collect()
}

/// Persists the seal's blobs, then fails its SQL step the way a crash before
/// the commit would, and returns the uncatalogued blobs it left behind.
async fn orphan_a_seal(
    client: &mut Client,
    (schema, fence): (&str, WriterFenceHandle),
    tail_slice: &[PreparedSettledBlock],
    (blob_store, local_store): (&Arc<dyn SegmentBlobStore>, &LocalSegmentBlobStore),
) -> Result<Vec<(SegmentBlobKey, u64)>> {
    let orphaned = PendingSealTransition::seal_and_persist(
        regtest_seal_layout(false),
        tail_slice.to_vec(),
        Arc::clone(blob_store),
    )
    .await?;
    client
        .execute(
            &format!(
                "UPDATE {schema}.canonical_writer_fence SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds'"
            ),
            &[],
        )
        .await?;
    let crashed = persist_sealed_tail_transition(client, schema, fence, false, &orphaned)
        .await
        .err();
    assert!(crashed.is_some(), "an expired lease must stop the SQL step");
    assert_eq!(catalog_rows_starting_at(client, schema, 4).await?, 0);
    let orphan_keys = sealed_blob_keys(&orphaned)?;
    assert_eq!(orphan_keys.len(), 2);
    for (key, _) in &orphan_keys {
        assert!(local_store.blob_path(*key).is_file(), "orphaned blob kept");
    }
    Ok(orphan_keys)
}

/// Damages a stored blob the way a torn write would.
fn damage_blob(
    local_store: &LocalSegmentBlobStore,
    (key, len): (SegmentBlobKey, u64),
) -> Result<()> {
    let path = local_store.blob_path(key);
    let mut damaged = std::fs::read(&path)?;
    damaged.iter_mut().take(64).for_each(|byte| *byte = !*byte);
    std::fs::write(&path, &damaged)?;
    assert!(local_store.verify(key, len).is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn a_seal_retried_after_a_crash_before_its_sql_commit_reuses_its_blobs() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixture_dir = write_postgres_regtest_fixture(10)?;
    let blob_dir = fixture_dir.path().join("segment-blobs");
    let blob_store = LocalSegmentBlobStore::open_shared(&blob_dir)?;
    let local_store = LocalSegmentBlobStore::open(&blob_dir)?;
    let schema = "zinder_bench_seg_seal_retry";
    drop_leftover_schemas(&database_url, &[schema]).await?;
    let mut conn = connect_postgres(&database_url, "connect seal retry test").await?;
    let mut build = bulk_build(
        &mut conn.client,
        fixture_dir.path(),
        schema,
        (6, &blob_store),
    )
    .await?;
    let tail = std::mem::take(&mut build.outcome.initial_tail);
    let fence = fence_of(build.outcome.writer_epoch);
    let orphan_keys = orphan_a_seal(
        &mut conn.client,
        (schema, fence),
        &tail[..2],
        (&blob_store, &local_store),
    )
    .await?;
    damage_blob(&local_store, orphan_keys[1])?;

    // The retry seals the same span to the same blobs and replaces the orphans.
    let retried = PendingSealTransition::seal_and_persist(
        regtest_seal_layout(false),
        tail[..2].to_vec(),
        Arc::clone(&blob_store),
    )
    .await?;
    assert_eq!(sealed_blob_keys(&retried)?, orphan_keys);
    for (key, len) in &orphan_keys {
        local_store.verify(*key, *len)?;
    }
    let renewed = fence_of(
        acquire_post_finalize_writer_term(
            &conn.client,
            schema,
            fence.writer_epoch,
            BENCHMARK_LEASE_DURATION_MS,
        )
        .await?,
    );
    persist_sealed_tail_transition(&mut conn.client, schema, renewed, false, &retried).await?;
    assert_eq!(catalog_rows_starting_at(&conn.client, schema, 4).await?, 2);

    let mut tip_state = TipFollowState::new(
        regtest_tip_follow_parameters(schema, renewed, &blob_store),
        tail[2..].to_vec(),
        build.outcome.initial_max_segment_bytes,
    );
    let mut target = TipAdvanceTarget {
        source: &build.source,
        prepare_state: &mut build.outcome.prepare_state,
        wallet_projection: &mut build.wallet,
    };
    tip_state
        .advance_height_range(&mut conn.client, &mut target, Some((7, 10)))
        .await?;
    complete_and_validate(
        &conn.client,
        schema,
        (&build.outcome.prepare_state, &build.wallet),
        blob_store.as_ref(),
    )
    .await?;
    close_postgres(conn).await?;
    Ok(())
}

/// `(address, creating_txid, output_index, creating_height, value_zat)`.
type UnspentRow = ([u8; 32], [u8; 32], u32, u32, i64);
/// `(creating_txid, output_index, spending_height, spending_txid)`.
type SpendRow = ([u8; 32], u32, u32, [u8; 32]);
/// `(address, height, tx_index, txid)`.
type HistoryEntryRow = ([u8; 32], u32, u32, [u8; 32]);

/// The wallet a correct store holds at `fork_height`, from the fixture alone.
#[derive(Debug, Default, Eq, PartialEq)]
struct WalletOracle {
    unspent: Vec<UnspentRow>,
    spends: Vec<SpendRow>,
    history: Vec<HistoryEntryRow>,
}

fn wallet_oracle(blocks: &[PreparedSettledBlock], fork_height: u32) -> Result<WalletOracle> {
    let mut projection = ProvisionalWalletProjection::new();
    let mut oracle = WalletOracle::default();
    for block in blocks
        .iter()
        .filter(|block| block.height.value() <= fork_height)
    {
        let delta = projection.apply_block_for_bulk(&block.facts)?;
        for spend in delta.spent_utxos {
            oracle.spends.push((
                encode_internal_transaction_id(spend.outpoint.transaction_id),
                spend.outpoint.output_index,
                spend.spent_at_height.value(),
                encode_internal_transaction_id(spend.spent_by_txid),
            ));
        }
        for row in delta.address_tx_rows {
            oracle.history.push((
                encode_transparent_lock_hash(row.script_hash),
                row.block_height.value(),
                row.tx_index,
                encode_internal_transaction_id(row.txid),
            ));
        }
    }
    oracle.unspent = projection
        .sorted_live_utxo_refs()
        .into_iter()
        .map(|(outpoint, entry)| {
            (
                encode_transparent_lock_hash(entry.script_hash),
                encode_internal_transaction_id(outpoint.transaction_id),
                outpoint.output_index,
                entry.block_height.value(),
                entry.zatoshis,
            )
        })
        .collect();
    oracle.spends.sort_unstable();
    oracle.history.sort_unstable();
    Ok(oracle)
}

fn bytes32(row: &tokio_postgres::Row, column: usize) -> Result<[u8; 32]> {
    Ok(row.get::<_, &[u8]>(column).try_into()?)
}

fn int_column(row: &tokio_postgres::Row, column: usize) -> Result<u32> {
    Ok(u32::try_from(row.get::<_, i32>(column))?)
}

/// Decodes the persisted wallet into the oracle's shape.
async fn persisted_wallet(client: &Client, schema: &str) -> Result<WalletOracle> {
    let mut persisted = WalletOracle::default();
    for row in client
        .query(
            &format!(
                "SELECT address_key, creating_txid, output_index, creating_height, value_zat
                 FROM {schema}.wallet_unspent_output ORDER BY 1, 2, 3"
            ),
            &[],
        )
        .await?
    {
        persisted.unspent.push((
            bytes32(&row, 0)?,
            bytes32(&row, 1)?,
            int_column(&row, 2)?,
            int_column(&row, 3)?,
            row.get(4),
        ));
    }
    for row in client
        .query(
            &format!("SELECT creating_txid, spends FROM {schema}.wallet_tx_spends"),
            &[],
        )
        .await?
    {
        let creator = bytes32(&row, 0)?;
        for spend in decode_output_spends(row.get(1))? {
            persisted.spends.push((
                creator,
                spend.output_index,
                spend.spending_height,
                spend.spending_txid,
            ));
        }
    }
    for row in client
        .query(
            &format!("SELECT address_key, entries FROM {schema}.wallet_address_tx_chunk"),
            &[],
        )
        .await?
    {
        let address = bytes32(&row, 0)?;
        for entry in decode_address_history(row.get(1))? {
            persisted
                .history
                .push((address, entry.height, entry.tx_index, entry.txid));
        }
    }
    for row in client
        .query(
            &format!(
                "SELECT address_key, height, tx_index, txid FROM {schema}.wallet_live_address_tx"
            ),
            &[],
        )
        .await?
    {
        persisted.history.push((
            bytes32(&row, 0)?,
            int_column(&row, 1)?,
            int_column(&row, 2)?,
            bytes32(&row, 3)?,
        ));
    }
    persisted.spends.sort_unstable();
    persisted.history.sort_unstable();
    Ok(persisted)
}

/// Every wallet table's rows as text, for an exact before-and-after comparison.
async fn wallet_snapshot(client: &Client, schema: &str) -> Result<Vec<String>> {
    let mut snapshot = Vec::with_capacity(WALLET_TABLES.len());
    for table in WALLET_TABLES {
        let rows: Option<String> = client
            .query_one(
                &format!(
                    "SELECT string_agg(t::TEXT, E'\\n' ORDER BY t::TEXT) FROM {schema}.{table} AS t"
                ),
                &[],
            )
            .await?
            .get(0);
        snapshot.push(format!("{table}:\n{}", rows.unwrap_or_default()));
    }
    Ok(snapshot)
}

async fn persisted_subtree_root_count(client: &Client, schema: &str) -> Result<i64> {
    Ok(client
        .query_one(
            &format!("SELECT COUNT(*)::BIGINT FROM {schema}.subtree_root"),
            &[],
        )
        .await?
        .get(0))
}

/// Rolls back to `fork_height`, checks the wallet and subtree roots against the
/// fork state, and replays the removed blocks from source.
async fn reorg_and_refollow(
    client: &mut Client,
    (tip_state, target): (&mut TipFollowState, &mut TipAdvanceTarget<'_>),
    oracle_blocks: &[PreparedSettledBlock],
    (schema, fork_height): (&str, u32),
) -> Result<usize> {
    let (_removed, rollback) = tip_state
        .rollback_live_tail(
            client,
            target.prepare_state,
            target.wallet_projection,
            BlockHeight::new(fork_height),
        )
        .await?;
    assert_eq!(
        persisted_wallet(client, schema).await?,
        wallet_oracle(oracle_blocks, fork_height)?,
        "wallet after rolling back to {fork_height}"
    );
    assert_eq!(
        persisted_subtree_root_count(client, schema).await?,
        1,
        "rolling back to {fork_height} must drop subtree roots completed at height 14"
    );
    let restored = rollback.wallet.restored_outputs.len();
    tip_state
        .advance_height_range(client, target, Some((fork_height + 1, 14)))
        .await?;
    assert_eq!(
        persisted_subtree_root_count(client, schema).await?,
        2,
        "replaying through height 14 must restore its subtree root"
    );
    Ok(restored)
}

async fn settled_tip_height(client: &Client, schema: &str) -> Result<u32> {
    let settled_tip: i64 = client
        .query_one(
            &format!("SELECT settled_tip_height FROM {schema}.schema_meta WHERE singleton"),
            &[],
        )
        .await?
        .get(0);
    Ok(u32::try_from(settled_tip)?)
}

/// Builds heights 1 to 8, checks the built wallet against the oracle, and
/// returns the build with every fixture block prepared for the oracle.
async fn reorg_build(
    client: &mut Client,
    fixture: &Path,
    schema: &str,
    blob_store: &Arc<dyn SegmentBlobStore>,
) -> Result<(BulkBuild, Vec<PreparedSettledBlock>)> {
    let build = bulk_build(client, fixture, schema, (8, blob_store)).await?;
    let mut oracle_state = StreamingPrepareState::new(
        build.manifest.activations_typed()?,
        false,
        BlockHeight::new(1),
    );
    let oracle_blocks =
        prepare_block_range_from_source(&build.source, &mut oracle_state, 1, 14).await?;
    assert_eq!(
        persisted_wallet(client, schema).await?,
        wallet_oracle(&oracle_blocks, 8)?,
        "bulk-built wallet"
    );
    Ok((build, oracle_blocks))
}

fn reorg_test_subtree_roots(chain: &[zinder_source::SourceBlock]) -> SubtreeRootSet {
    SubtreeRootSet {
        sapling: vec![
            CapturedSubtreeRoot {
                protocol: ShieldedProtocol::Sapling.rpc_pool_name().to_owned(),
                index: 0,
                root_hash_hex: "11".repeat(32),
                completing_block: CapturedBlockId {
                    height: chain[3].height.value(),
                    hash_hex: hex::encode(chain[3].hash.as_bytes()),
                },
            },
            CapturedSubtreeRoot {
                protocol: ShieldedProtocol::Sapling.rpc_pool_name().to_owned(),
                index: 1,
                root_hash_hex: "22".repeat(32),
                completing_block: CapturedBlockId {
                    height: chain[13].height.value(),
                    hash_hex: hex::encode(chain[13].hash.as_bytes()),
                },
            },
        ],
        ..SubtreeRootSet::default()
    }
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn live_tail_reorgs_restore_displaced_outputs_and_replay_to_the_same_wallet() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    // Every block from 9 spends the coinbase of the block below it.
    let chain = regtest_chain_blocks(14, &[4, 9, 10, 11, 12, 13, 14])?;
    let subtree_roots = reorg_test_subtree_roots(&chain);
    let fixture_dir = tempdir()?;
    write_fixture_dir_with_subtree_roots(
        fixture_dir.path(),
        &chain,
        &sample_regtest_upgrade_activations(),
        subtree_roots,
    )?;
    let blob_store = LocalSegmentBlobStore::open_shared(&fixture_dir.path().join("segment-blobs"))?;
    let schema = "zinder_bench_seg_reorg";
    drop_leftover_schemas(&database_url, &[schema]).await?;
    let mut conn = connect_postgres(&database_url, "connect live-tail reorg test").await?;
    let (mut build, oracle_blocks) =
        reorg_build(&mut conn.client, fixture_dir.path(), schema, &blob_store).await?;
    assert_eq!(persisted_subtree_root_count(&conn.client, schema).await?, 1);
    let mut tip_state = TipFollowState::new(
        regtest_tip_follow_parameters(schema, fence_of(build.outcome.writer_epoch), &blob_store),
        std::mem::take(&mut build.outcome.initial_tail),
        build.outcome.initial_max_segment_bytes,
    );
    let mut target = TipAdvanceTarget {
        source: &build.source,
        prepare_state: &mut build.outcome.prepare_state,
        wallet_projection: &mut build.wallet,
    };
    tip_state
        .advance_height_range(&mut conn.client, &mut target, Some((9, 14)))
        .await?;
    assert_eq!(persisted_subtree_root_count(&conn.client, schema).await?, 2);
    let followed = wallet_snapshot(&conn.client, schema).await?;
    assert_eq!(
        persisted_wallet(&conn.client, schema).await?,
        wallet_oracle(&oracle_blocks, 14)?
    );

    // Shallow: block 14 spent the coinbase block 13 created, which returns.
    // Deep: back to the settled tip, the deepest fork a live tail allows.
    let settled_tip = settled_tip_height(&conn.client, schema).await?;
    for fork_height in [13, settled_tip] {
        let restored = reorg_and_refollow(
            &mut conn.client,
            (&mut tip_state, &mut target),
            &oracle_blocks,
            (schema, fork_height),
        )
        .await?;
        assert!(
            restored >= 1,
            "the reorg to {fork_height} restores a displaced output"
        );
        assert_eq!(wallet_snapshot(&conn.client, schema).await?, followed);
    }
    let below_settled = tip_state
        .rollback_live_tail(
            &mut conn.client,
            target.prepare_state,
            target.wallet_projection,
            BlockHeight::new(settled_tip - 1),
        )
        .await;
    assert!(
        below_settled.is_err(),
        "a fork below the settled tip must be refused"
    );

    complete_and_validate(
        &conn.client,
        schema,
        (target.prepare_state, target.wallet_projection),
        blob_store.as_ref(),
    )
    .await?;
    close_postgres(conn).await?;
    Ok(())
}

/// One synthetic address-history entry: `(address, height, tx_index, txid)`.
type HistoryRow = ([u8; 32], i32, i32, [u8; 32]);

fn synthetic_history() -> Vec<HistoryRow> {
    let mut rows = Vec::new();
    for (address_byte, count) in [(0x11_u8, 300_i32), (0x22, 5), (0x33, 128), (0x44, 129)] {
        for height in 1..=count {
            let mut txid = [address_byte; 32];
            txid[..4].copy_from_slice(&height.to_be_bytes());
            rows.push(([address_byte; 32], height, 0, txid));
        }
    }
    rows
}

async fn insert_history(client: &Client, table: &str, rows: &[&HistoryRow]) -> Result<()> {
    let addresses: Vec<&[u8]> = rows.iter().map(|row| row.0.as_slice()).collect();
    let heights: Vec<i32> = rows.iter().map(|row| row.1).collect();
    let tx_indexes: Vec<i32> = rows.iter().map(|row| row.2).collect();
    let txids: Vec<&[u8]> = rows.iter().map(|row| row.3.as_slice()).collect();
    client
        .execute(
            &format!(
                "INSERT INTO {table} (address_key, height, tx_index, txid)
                 SELECT * FROM UNNEST($1::BYTEA[], $2::INTEGER[], $3::INTEGER[], $4::BYTEA[])"
            ),
            &[&addresses, &heights, &tx_indexes, &txids],
        )
        .await?;
    Ok(())
}

async fn chunk_layout(client: &Client, schema: &str) -> Result<Vec<String>> {
    Ok(client
        .query(
            &format!(
                "SELECT format('%s %s %s %s %s %s', encode(address_key, 'hex'), first_height,
                               first_tx_index, last_height, entry_count, encode(entries, 'hex'))
                 FROM {schema}.wallet_address_tx_chunk
                 ORDER BY address_key, first_height, first_tx_index"
            ),
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// Entry counts of each address's chunks in order, keyed by the address's first byte in hex.
async fn entries_per_address(client: &Client, schema: &str) -> Result<BTreeMap<String, Vec<i64>>> {
    let mut entries = BTreeMap::<String, Vec<i64>>::new();
    for row in client
        .query(
            &format!(
                "SELECT encode(substring(address_key FROM 1 FOR 1), 'hex'), entry_count::BIGINT
                 FROM {schema}.wallet_address_tx_chunk ORDER BY address_key, first_height"
            ),
            &[],
        )
        .await?
    {
        entries.entry(row.get(0)).or_default().push(row.get(1));
    }
    Ok(entries)
}

/// Stages `history` and finalizes the wallet with `settled_tip`.
async fn finalize_staged_history(
    client: &Client,
    schema: &str,
    history: &[HistoryRow],
    settled_tip: u32,
) -> Result<()> {
    client
        .batch_execute(&build_create_schema_sql(schema)?)
        .await?;
    let all: Vec<&HistoryRow> = history.iter().collect();
    insert_history(client, &format!("{schema}.wallet_address_tx_staging"), &all).await?;
    client
        .batch_execute(&build_wallet_finalize_schema_sql(
            schema,
            Some(BlockHeight::new(settled_tip)),
        )?)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn address_chunks_cross_128_entries_identically_in_bulk_builds_and_seals() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let (bulk, sealed) = ("zinder_bench_seg_chunk_bulk", "zinder_bench_seg_chunk_seal");
    drop_leftover_schemas(&database_url, &[bulk, sealed]).await?;
    let mut conn = connect_postgres(&database_url, "connect address chunk test").await?;
    let history = synthetic_history();
    // One build settles every entry; the other settles heights up to 100,
    // keeps the rest live, then two seals fold the live tail into its chunks.
    finalize_staged_history(&conn.client, bulk, &history, 300).await?;
    finalize_staged_history(&conn.client, sealed, &history, 100).await?;
    let live_rows: i64 = conn
        .client
        .query_one(
            &format!("SELECT COUNT(*)::BIGINT FROM {sealed}.wallet_live_address_tx"),
            &[],
        )
        .await?
        .get(0);
    let expected_live = history.iter().filter(|row| row.1 > 100).count();
    assert_eq!(usize::try_from(live_rows)?, expected_live);
    let txn = conn.client.transaction().await?;
    for (first, last) in [(101, 200), (201, 300)] {
        seal_wallet_live_tail(
            &txn,
            sealed,
            BlockHeight::new(first),
            BlockHeight::new(last),
        )
        .await?;
    }
    txn.commit().await?;

    assert_eq!(
        chunk_layout(&conn.client, bulk).await?,
        chunk_layout(&conn.client, sealed).await?
    );
    let entries = entries_per_address(&conn.client, bulk).await?;
    assert_eq!(entries["11"], vec![128, 128, 44]);
    assert_eq!(entries["22"], vec![5]);
    assert_eq!(entries["33"], vec![128]);
    assert_eq!(entries["44"], vec![128, 1]);
    assert_eq!(entries, entries_per_address(&conn.client, sealed).await?);
    close_postgres(conn).await?;
    Ok(())
}
