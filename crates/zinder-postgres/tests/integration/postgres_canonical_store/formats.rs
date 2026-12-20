//! Golden format gates for PostgreSQL canonical and wallet schemas, rows, and segment blobs.

use std::{collections::BTreeMap, process::Command};

use eyre::{WrapErr as _, ensure};
use tokio_postgres::{Client, config::Host};
use zinder_core::{ChainEpoch, SubtreeRootHash, SubtreeRootIndex, TransactionId};
use zinder_postgres::{CANONICAL_SCHEMA_FORMAT_VERSION_U16, WALLET_SCHEMA_FORMAT_VERSION_U16};
use zinder_store::{CanonicalBuildSubtreeRoot, MempoolEvent};
use zinder_testkit::formats;

use super::*;

fn pg_dump(url: &SecretString, schema_name: &str, mode: &[&str]) -> Result<String> {
    let dump_env = [
        ("PGOPTIONS", "-c timezone=America/Los_Angeles"),
        ("PGTZ", "UTC"),
    ];
    let config = url.expose_secret().parse::<tokio_postgres::Config>()?;
    let mut command = if let Some(id) = std::env::var_os("ZINDER_TEST_POSTGRES_CONTAINER") {
        let mut docker = Command::new("docker");
        docker.arg("exec");
        for (key, setting) in dump_env {
            docker.arg("--env").arg(format!("{key}={setting}"));
        }
        docker.arg(id).arg("pg_dump");
        docker
    } else {
        let [Host::Tcp(host)] = config.get_hosts() else {
            return Err(eyre!("postgres: expected a direct test database URL"));
        };
        let mut local = Command::new("pg_dump");
        local.envs(dump_env).env("PGHOST", host).env(
            "PGPORT",
            config.get_ports().first().unwrap_or(&5432).to_string(),
        );
        if let Some(password) = config.get_password() {
            local.env("PGPASSWORD", std::str::from_utf8(password)?);
        }
        local
    };
    let output = command
        .args([
            "--no-owner",
            "--no-privileges",
            "--no-password",
            "--schema",
            schema_name,
        ])
        .args([
            "--username",
            config
                .get_user()
                .ok_or_else(|| eyre!("missing postgres user"))?,
        ])
        .args([
            "--dbname",
            config
                .get_dbname()
                .ok_or_else(|| eyre!("missing postgres database"))?,
        ])
        .args(mode)
        .output()?;
    ensure!(
        output.status.success(),
        "postgres: pg_dump failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let mut sql = String::new();
    for line in std::str::from_utf8(&output.stdout)?.lines() {
        if line.is_empty()
            || line.starts_with("--")
            || line.starts_with("\\restrict ")
            || line.starts_with("\\unrestrict ")
        {
            continue;
        }
        sql.push_str(&line.replace(schema_name, "@schema@"));
        sql.push('\n');
    }
    Ok(sql)
}

fn fixture_activations() -> Result<NetworkUpgradeActivations> {
    let schedule = sample_regtest_upgrade_activations();
    let mut upgrades = schedule.activations().to_vec();
    for upgrade in &mut upgrades {
        if matches!(upgrade.name.as_str(), "NU6.1" | "NU6.2" | "NU6.3") {
            upgrade.activation_height = BlockHeight::new(2);
        }
    }
    Ok(NetworkUpgradeActivations::new(
        schedule.network(),
        upgrades,
    )?)
}

fn nonuniform_tx_id(height: u32, salt: u8) -> TransactionId {
    let seed = u8::try_from(height % 251)
        .unwrap_or(1)
        .wrapping_add(salt.wrapping_mul(3));
    TransactionId::from_bytes(formats::nonuniform_id(seed))
}

fn shielded_block(
    height: u32,
    salt: u8,
    trees: &mut CommitmentTreeAccumulator,
) -> Result<CanonicalBuildBlock> {
    let parent = synthetic_hash(height - 1, 1);
    let mut block = build_synthetic_block(height, salt, parent, true)?;
    let tx_id = nonuniform_tx_id(height, salt);
    let shielded = formats::shielded_data(tx_id);
    let block_id = BlockId::new(BlockHeight::new(height), synthetic_hash(height, salt));
    trees.append_block_commitments(
        block_id.height,
        &[shielded.sapling_outputs[0].commitment],
        &[shielded.orchard_actions[0].commitment],
        &[shielded.ironwood_actions[0].commitment],
    )?;
    let time = block.compact_block.time();
    block.tip_metadata = trees.tip_metadata();
    block.tree_state_checkpoint = Some(CommitmentTreeCheckpoint::new(
        block_id,
        time,
        trees.cross_checked_frontiers()?,
    ));
    block.compact_block = CompactBlock::new(
        block_id,
        parent,
        time,
        vec![CompactTransaction {
            index: 0,
            transaction_id: tx_id,
            data: shielded,
        }],
        CompactChainMetadata {
            sapling_commitment_tree_size: block.tip_metadata.sapling_commitment_tree_size,
            orchard_commitment_tree_size: block.tip_metadata.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: block.tip_metadata.ironwood_commitment_tree_size,
        },
    )?;
    block.facts.transactions[0].public_facts.transaction_id = tx_id;
    block.transaction_blobs[0].location.transaction_id = tx_id;
    block.replay_envelope = encode_canonical_block_replay(
        &block.facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    Ok(block)
}

fn fixture_blocks(activations: &NetworkUpgradeActivations) -> Result<[CanonicalBuildBlock; 4]> {
    let first = build_synthetic_block(1, 1, activations.network().genesis_hash(), true)?;
    let mut trees = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(1),
        &empty_frontiers_after_height(1, activations)?,
        activations,
    )?;
    let settled = shielded_block(2, 1, &mut trees)?;
    let displaced = with_mixed_coinbase(shielded_block(3, 1, &mut trees.clone())?)?;
    let replacement = shielded_block(3, 9, &mut trees)?;
    Ok([first, settled, displaced, replacement])
}

async fn seed_chain(env: &PostgresTestEnv) -> Result<PostgresCanonicalWriter> {
    let activations = fixture_activations()?;
    let settled_tip = BlockId::new(BlockHeight::new(2), synthetic_hash(2, 1));
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        settled_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(1)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), activations.network())
        .await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("golden", 4, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    let [first, settled, displaced, replacement] = fixture_blocks(&activations)?;
    builder
        .bulk_load_blocks(vec![first, settled], Vec::new())
        .await?;
    let (mut writer, _) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;

    let height = BlockHeight::new(3);
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: displaced,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_011_000),
            },
            &activations,
        )
        .await?;

    let root = CanonicalBuildSubtreeRoot {
        protocol: ShieldedProtocol::Sapling,
        subtree_index: SubtreeRootIndex::new(0),
        root_hash: SubtreeRootHash::from_bytes(formats::nonuniform_id(0x17)),
        completing_block_height: height,
    };
    writer
        .commit_live_replacement(
            height,
            vec![(replacement, vec![root])],
            &activations,
            UnixTimestampMillis::new(1_700_000_012_000),
        )
        .await?;
    Ok(writer)
}

async fn seed_writer_state(writer: &PostgresCanonicalWriter) -> Result<()> {
    let epoch = writer.visible_epoch();
    let entry = make_mempool_entry(1, 100, epoch)?;
    writer
        .open_mempool_writer()
        .await?
        .replace_snapshot(
            &[entry],
            &[],
            UnixTimestampMillis::new(1_700_000_013_000),
            writer.event_fence().visible_tip(),
        )
        .await?;
    let fee = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    assert!(
        writer
            .standard_fee_publisher(Arc::default())
            .publish(epoch, fee, Instant::now())
            .await?
    );
    writer
        .tree_state_verifier()
        .record(BlockHeight::new(3), None)
        .await?;
    writer
        .record_upgrade_park(PostgresWriterUpgradePark {
            height: BlockHeight::new(4),
            consensus_branch_id: ConsensusBranchId::new(0xFFFF_FFF0),
            transaction_version: Some(7),
            tip_unconfirmed: false,
        })
        .await?;
    Ok(())
}

async fn seed_wallet_schema(
    client: &Client,
    url: &SecretString,
    canonical_schema: &str,
    wallet_schema: &str,
) -> Result<()> {
    let wallet_pool = PostgresPoolConfig::new(url.clone(), wallet_schema);
    zinder_postgres::upgrade_wallet_schema(&wallet_pool, canonical_schema, Network::ZcashRegtest)
        .await?;
    let pq_lock_hash = formats::POST_QUANTUM_LOCK.lock_hash().as_bytes();
    let pq_encoded = match &formats::POST_QUANTUM_LOCK {
        zinder_core::TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => {
            let mut bytes = Vec::with_capacity(35);
            bytes.push(3);
            bytes.push(*format);
            bytes.push(*scheme);
            bytes.extend_from_slice(commitment);
            bytes
        }
        zinder_core::TransparentLock::Script { .. } => {
            return Err(eyre!("expected post-quantum fixture lock"));
        }
    };
    let tx_id = formats::funding_transaction_id().as_bytes();
    let block_hash = formats::nonuniform_id(0x21);
    let tx_hex = hex::encode(tx_id);
    let block_hex = hex::encode(block_hash);
    let lock_hash_hex = hex::encode(pq_lock_hash);
    let encoded_lock_hex = hex::encode(pq_encoded);
    client
        .batch_execute(&format!(
            "INSERT INTO {wallet_schema}.wallet_writer_fence
                 (id, owner_id, instance_id, lease_term, lease_expires_at, fenced_at)
             VALUES (1, 'golden-wallet', '00000000-0000-0000-0000-000000000003', 1, 'epoch', 'epoch');
             INSERT INTO {wallet_schema}.settled_block_hash (height, block_hash)
             VALUES (1, '\\x{block_hex}'), (2, '\\x{}');
             INSERT INTO {wallet_schema}.settled_unspent_output
                 (creating_txid, output_index, lock_hash, encoded_lock, creating_height, creating_tx_index, value_zat)
             VALUES ('\\x{tx_hex}', 3, '\\x{lock_hash_hex}', '\\x{encoded_lock_hex}', 1, 0, 12000);",
            hex::encode(formats::nonuniform_id(0x22))
        ))
        .await?;
    Ok(())
}

type TableDigests = BTreeMap<String, (i64, String)>;

async fn table_digests(client: &Client, schema: &str) -> Result<TableDigests> {
    let mut digests = TableDigests::new();
    let tables = client
        .query(
            "SELECT tablename, format('%I.%I', schemaname, tablename) FROM pg_catalog.pg_tables
             WHERE schemaname = $1 ORDER BY tablename",
            &[&schema],
        )
        .await?;
    ensure!(!tables.is_empty(), "postgres: no tables in {schema}");
    for row in tables {
        let name: &str = row.get(0);
        let table: &str = row.get(1);
        let fields = if name == "schema_migrations_v1" {
            "to_jsonb(t) - 'applied_at'"
        } else {
            "to_jsonb(t)"
        };
        let sql = format!(
            "SELECT count(*), encode(sha256(convert_to(coalesce(jsonb_agg(r ORDER BY r)::text, '[]'), 'UTF8')), 'hex')
             FROM (SELECT {fields} AS r FROM {table} AS t) AS rows"
        );
        let summary = client.query_one(&sql, &[]).await?;
        let count: i64 = summary.get(0);
        digests.insert(name.to_owned(), (count, summary.get(1)));
    }
    Ok(digests)
}

async fn segment_blobs(
    client: &Client,
    schema: &str,
) -> Result<Vec<(String, SegmentBlobKey, u64)>> {
    let mut blobs = Vec::new();
    let catalog = client
        .query(
            &format!("SELECT * FROM {schema}.settled_segment_catalog ORDER BY start_height"),
            &[],
        )
        .await?;
    for row in &catalog {
        let start: i64 = row.try_get("start_height")?;
        for (index, column) in row.columns().iter().enumerate() {
            let Some(module) = column.name().strip_suffix("_content_sha256") else {
                continue;
            };
            let Some(digest) = row.try_get::<_, Option<&[u8]>>(index)? else {
                continue;
            };
            let key = SegmentBlobKey::from_sha256(digest.try_into()?);
            let len = u64::try_from(row.try_get::<_, i64>(format!("{module}_byte_len").as_str())?)?;
            let module = module.replace('_', "-");
            let file = if catalog.len() == 1 {
                format!("postgres-{module}.zseg")
            } else {
                format!("postgres-{module}-{start}.zseg")
            };
            blobs.push((file, key, len));
        }
    }
    let raw_catalog = client
        .query(
            &format!(
                "SELECT start_height, raw_block_content_sha256, raw_block_byte_len \
                 FROM {schema}.settled_raw_block_segment_catalog ORDER BY start_height"
            ),
            &[],
        )
        .await?;
    for row in &raw_catalog {
        let start: i64 = row.try_get("start_height")?;
        let digest: &[u8] = row.try_get("raw_block_content_sha256")?;
        let key = SegmentBlobKey::from_sha256(digest.try_into()?);
        let len = u64::try_from(row.try_get::<_, i64>("raw_block_byte_len")?)?;
        let file = if raw_catalog.len() == 1 {
            "postgres-raw-block.zseg".to_owned()
        } else {
            format!("postgres-raw-block-{start}.zseg")
        };
        blobs.push((file, key, len));
    }
    Ok(blobs)
}

async fn assert_header_version(client: &Client, schema: &str, version: u16) -> Result<()> {
    let header = client
        .query_one(
            &format!("SELECT schema_version FROM {schema}.store_header_v1 WHERE id = 1"),
            &[],
        )
        .await?;
    assert_eq!(
        header.get::<_, i32>(0),
        i32::from(version),
        "postgres: {schema} store_header_v1 version"
    );
    Ok(())
}

async fn normalize_canonical_rows(client: &Client, schema: &str) -> Result<()> {
    client
        .batch_execute(&format!(
            "UPDATE {schema}.store_metadata SET canonical_identity = 'canonical:00000000-0000-0000-0000-000000000001',
                 visible_tip_published_at = 'epoch', updated_at = 'epoch';
             UPDATE {schema}.canonical_writer_fence SET instance_id = '00000000-0000-0000-0000-000000000002',
                 lease_expires_at = 'epoch', fenced_at = 'epoch';
             UPDATE {schema}.mempool_writer_state SET certification_lost_at = 'epoch',
                 snapshot_certified_at = 'epoch',
                 heartbeat_expires_at = 'epoch', updated_at = 'epoch';
             UPDATE {schema}.canonical_writer_park SET observed_at = 'epoch';
             UPDATE {schema}.tree_state_verification SET recorded_at = 'epoch';
             UPDATE {schema}.canonical_standard_fee SET observed_at = 'epoch';"
        ))
        .await?;
    Ok(())
}

async fn verify_restored_canonical(env: &PostgresTestEnv, epoch: ChainEpoch) -> Result<()> {
    let (reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashRegtest, true)).await?;
    assert_eq!(snapshot.chain_epoch(), epoch);
    assert_eq!(epoch.settled_tip_height, BlockHeight::new(2));
    let [first, settled, _, replacement] = fixture_blocks(&fixture_activations()?)?;
    for mut expected in [first, settled, replacement] {
        let height = expected.compact_block.height();
        let block = snapshot
            .compact_block_at(height)
            .await?
            .ok_or_else(|| eyre!("postgres: missing compact block at {height:?}"))?;
        assert_eq!(block, expected.compact_block);
        assert_eq!(snapshot.block_blob_at(height).await?, expected.block_blob);
        let digest = expected.facts.transactions[0].serialized_bytes_digest;
        expected.transaction_blobs[0]
            .location
            .serialized_bytes_sha256 = Some(digest.as_bytes());
        assert_eq!(
            snapshot
                .transaction_blob_by_id(expected.facts.transactions[0].public_facts.transaction_id)
                .await?,
            expected.transaction_blobs[0]
        );
    }
    let displaced = synthetic_hash(3, 1);
    let page = snapshot
        .displaced_block_summary_page(None, NonZeroU32::MIN)
        .await?;
    assert_eq!(page.blocks[0].block_hash, displaced);
    assert_eq!(page.blocks[0].transaction_ids, [nonuniform_tx_id(3, 1)]);

    let mempool = reader.mempool_reader();
    let entry = make_mempool_entry(1, 100, epoch)?;
    let observed_lookup = mempool.transaction_lookup(entry.transaction_id()).await?;
    assert!(matches!(
        observed_lookup,
        PostgresMempoolTransactionLookup::Pending {
            entry: ref observed_entry,
            ..
        } if observed_entry.as_ref() == &entry
    ));
    let events = mempool.events_after(None, NonZeroU32::MIN).await?;
    assert_eq!(events.events[0].event, MempoolEvent::Added { entry });
    Ok(())
}

async fn dump_and_verify_canonical(
    client: &Client,
    fresh: &PostgresTestEnv,
) -> Result<TableDigests> {
    let schema = &fresh.schema_name;
    let canonical_version = CANONICAL_SCHEMA_FORMAT_VERSION_U16;
    normalize_canonical_rows(client, schema).await?;
    assert_header_version(client, schema, canonical_version).await?;
    let expected_canonical = table_digests(client, schema).await?;
    let ddl = pg_dump(&fresh.write_url, schema, &["--schema-only"])?;
    formats::vector(
        "postgres",
        canonical_version,
        "postgres.sql",
        ddl.as_bytes(),
    )?;
    let rows = pg_dump(
        &fresh.write_url,
        schema,
        &["--data-only", "--column-inserts"],
    )?;
    ensure!(
        rows.contains("'1970-01-01 00:00:00+00'"),
        "postgres: pg_dump must render epoch timestamps in UTC"
    );
    formats::vector(
        "postgres",
        canonical_version,
        "postgres-rows.sql",
        rows.as_bytes(),
    )?;
    for (file, key, len) in segment_blobs(client, schema).await? {
        let bytes = fresh
            .blob_store
            .read_range(key, len, 0, usize::try_from(len)?)
            .await?;
        formats::vector("postgres", canonical_version, &file, &bytes)
            .wrap_err_with(|| format!("postgres: checking {file} for catalog key {key}"))?;
    }
    Ok(expected_canonical)
}

async fn dump_and_verify_wallet(
    client: &Client,
    url: &SecretString,
    canonical_schema: &str,
    wallet_schema: &str,
) -> Result<TableDigests> {
    seed_wallet_schema(client, url, canonical_schema, wallet_schema).await?;
    let wallet_version = WALLET_SCHEMA_FORMAT_VERSION_U16;
    assert_header_version(client, wallet_schema, wallet_version).await?;
    let expected_wallet = table_digests(client, wallet_schema).await?;
    let wallet_ddl = pg_dump(url, wallet_schema, &["--schema-only"])?
        .replace(canonical_schema, "@canonical_schema@");
    formats::vector(
        "postgres-wallet",
        wallet_version,
        "postgres-wallet.sql",
        wallet_ddl.as_bytes(),
    )?;
    let wallet_rows = pg_dump(url, wallet_schema, &["--data-only", "--column-inserts"])?;
    formats::vector(
        "postgres-wallet",
        wallet_version,
        "postgres-wallet-rows.sql",
        wallet_rows.as_bytes(),
    )?;
    Ok(expected_wallet)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL and pg_dump"]
async fn golden_format_postgres_canonical_and_wallet() -> Result<()> {
    let fresh = PostgresTestEnv::setup("golden").await?;
    let wallet_schema = format!("zpg_test_golden_wallet_{}", std::process::id());
    drop_schema_if_exists(fresh.write_url.expose_secret(), &wallet_schema).await?;
    let (client, connection) =
        tokio_postgres::connect(fresh.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let writer = Box::pin(seed_chain(&fresh)).await?;
    seed_writer_state(&writer).await?;
    let epoch = writer.visible_epoch();
    drop(writer);

    let expected_canonical = dump_and_verify_canonical(&client, &fresh).await?;
    let expected_wallet = dump_and_verify_wallet(
        &client,
        &fresh.write_url,
        &fresh.schema_name,
        &wallet_schema,
    )
    .await?;

    // Restore both schemas from frozen v1 dumps and verify reads and digests.
    let restored = PostgresTestEnv::setup("restored_v1").await?;
    for file in ["postgres.sql", "postgres-rows.sql"] {
        let sql = String::from_utf8(formats::read_fixture(1, file)?)?;
        client
            .batch_execute(&sql.replace("@schema@", &restored.schema_name))
            .await?;
    }
    for (file, key, len) in segment_blobs(&client, &restored.schema_name).await? {
        let bytes = formats::read_fixture(1, &file)?;
        restored.blob_store.put(key, bytes.into()).await?;
        restored.blob_store.verify(key, len).await?;
    }
    assert_eq!(
        table_digests(&client, &restored.schema_name).await?,
        expected_canonical
    );
    client
        .batch_execute(&format!(
            "UPDATE {}.mempool_writer_state SET heartbeat_expires_at = clock_timestamp() + interval '1 minute'",
            restored.schema_name
        ))
        .await?;
    verify_restored_canonical(&restored, epoch).await?;

    let restored_wallet = format!("zpg_test_restored_wallet_v1_{}", std::process::id());
    drop_schema_if_exists(fresh.write_url.expose_secret(), &restored_wallet).await?;
    for file in ["postgres-wallet.sql", "postgres-wallet-rows.sql"] {
        let sql = String::from_utf8(formats::read_fixture(1, file)?)?;
        client
            .batch_execute(&sql.replace("@schema@", &restored_wallet))
            .await?;
    }
    assert_eq!(
        table_digests(&client, &restored_wallet).await?,
        expected_wallet
    );

    drop_schema_if_exists(fresh.write_url.expose_secret(), &restored_wallet).await?;
    drop_schema_if_exists(fresh.write_url.expose_secret(), &wallet_schema).await?;
    restored.cleanup().await?;
    driver.abort();
    fresh.cleanup().await
}
