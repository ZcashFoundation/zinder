use std::{collections::BTreeMap, process::Command};

use eyre::{WrapErr as _, ensure};
use tokio_postgres::{Client, config::Host};
use zinder_core::{ChainEpoch, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange};
use zinder_postgres::{CANONICAL_SCHEMA_FORMAT_VERSION, apply_migrations, migration_status};
use zinder_store::{CanonicalBuildSubtreeRoot, MempoolEvent};
use zinder_testkit::formats;

use super::*;

fn pg_dump(env: &PostgresTestEnv, mode: &[&str]) -> Result<String> {
    // Give every dump a non-UTC default so losing the libpq session override
    // changes the timestamp fixture even on a UTC host.
    let dump_env = [
        ("PGOPTIONS", "-c timezone=America/Los_Angeles"),
        ("PGTZ", "UTC"),
    ];
    let config = env
        .write_url
        .expose_secret()
        .parse::<tokio_postgres::Config>()?;
    let mut command = if let Some(id) = std::env::var_os("ZINDER_TEST_POSTGRES_CONTAINER") {
        // Use the server image's pinned pg_dump over its local socket.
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
            &env.schema_name,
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
        "postgres: pg_dump failed, check the client major and disposable database"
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
        sql.push_str(&line.replace(&env.schema_name, "@schema@"));
        sql.push('\n');
    }
    Ok(sql)
}

fn fixture_activations() -> Result<NetworkUpgradeActivations> {
    let schedule = sample_regtest_upgrade_activations();
    let mut upgrades = schedule.activations().to_vec();
    // Activate Ironwood and its prerequisites by the last settled block.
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

fn shielded_block(
    height: u32,
    salt: u8,
    trees: &mut CommitmentTreeAccumulator,
) -> Result<CanonicalBuildBlock> {
    let parent = synthetic_hash(height - 1, 1);
    let mut block = build_synthetic_block(height, salt, parent, true)?;
    let id = make_tx_id(height, salt);
    let shielded = formats::shielded_data(id);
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
    block.compact_block = CompactBlockArtifact::new(
        block_id,
        parent,
        time,
        vec![CompactTransaction {
            index: 0,
            transaction_id: id,
            data: shielded,
        }],
        CompactChainMetadata {
            sapling_commitment_tree_size: block.tip_metadata.sapling_commitment_tree_size,
            orchard_commitment_tree_size: block.tip_metadata.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: block.tip_metadata.ironwood_commitment_tree_size,
        },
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

    // This short chain cannot complete a Sapling subtree. Encode a synthetic root with the replacement.
    let root = CanonicalBuildSubtreeRoot {
        protocol: ShieldedProtocol::Sapling,
        subtree_index: SubtreeRootIndex::new(0),
        root_hash: SubtreeRootHash::from_bytes([0x17; 32]),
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
        // Backfills may change heap order. Only the time of applying a step is run-specific.
        let fields = if name == "schema_migrations" {
            "to_jsonb(t) - 'applied_at'"
        } else {
            "to_jsonb(t)"
        };
        let sql = format!(
            "SELECT count(*), encode(sha256(convert_to(jsonb_agg(r ORDER BY r)::text, 'UTF8')), 'hex')
             FROM (SELECT {fields} AS r FROM {table} AS t) AS rows"
        );
        let summary = client.query_one(&sql, &[]).await?;
        let count: i64 = summary.get(0);
        ensure!(
            count > 0,
            "postgres: empty table {table}, add a fixture row through its writer"
        );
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
    Ok(blobs)
}

async fn verify_restored_rows(env: &PostgresTestEnv, epoch: ChainEpoch) -> Result<()> {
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
    let roots = snapshot
        .subtree_roots(SubtreeRootRange::new(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(0),
            NonZeroU32::MIN,
        ))
        .await?;
    assert_eq!(roots[0].root_hash, SubtreeRootHash::from_bytes([0x17; 32]));
    assert_eq!(roots[0].completing_block_hash, synthetic_hash(3, 9));

    let displaced = synthetic_hash(3, 1);
    let page = snapshot
        .displaced_block_summary_page(None, NonZeroU32::MIN)
        .await?;
    assert_eq!(page.blocks[0].block_hash, displaced);
    assert_eq!(page.blocks[0].transaction_ids, [make_tx_id(3, 1)]);
    let detail = snapshot
        .displaced_block_by_hash(displaced)
        .await?
        .ok_or_else(|| eyre!("postgres: missing displaced detail"))?;
    assert_eq!(detail.coinbase_outputs, page.blocks[0].coinbase_outputs);
    assert_eq!(detail.coinbase_outputs.len(), 4);
    assert!(detail.raw_block_bytes.is_some());
    let root = detail
        .final_note_commitment_roots
        .and_then(|roots| roots.sapling)
        .ok_or_else(|| eyre!("postgres: missing displaced Sapling root"))?;
    let matches = snapshot
        .search_displaced_final_note_commitment_roots_page(root, None, NonZeroU32::MIN)
        .await?;
    assert_eq!(matches.matches[0].block_id.hash, displaced);

    let mempool = reader.mempool_reader();
    let entry = make_mempool_entry(1, 100, epoch)?;
    assert_eq!(
        mempool.transaction_lookup(entry.transaction_id()).await?,
        PostgresMempoolTransactionLookup::Pending(Box::new(entry.clone()))
    );
    let events = mempool.events_after(None, NonZeroU32::MIN).await?;
    assert_eq!(events[0].event, MempoolEvent::Added { entry });
    Ok(())
}

async fn assert_checkpoint_version(client: &Client, schema: &str, version: u16) -> Result<()> {
    let header = client
        .query_one(
            &format!("SELECT schema_version FROM {schema}.store_metadata WHERE id = 1"),
            &[],
        )
        .await?;
    assert_eq!(
        header.get::<_, i32>(0),
        i32::from(version),
        "postgres: {schema} header"
    );
    let steps = client
        .query(
            &format!("SELECT version FROM {schema}.schema_migrations ORDER BY version"),
            &[],
        )
        .await?;
    assert_eq!(
        steps
            .iter()
            .map(|row| row.get::<_, i32>(0))
            .collect::<Vec<_>>(),
        (1..=i32::from(version)).collect::<Vec<_>>(),
        "postgres: {schema} must contain every ledger entry through v{version}"
    );
    Ok(())
}

async fn check_current_writer(client: &Client, fresh: &PostgresTestEnv) -> Result<TableDigests> {
    let schema = &fresh.schema_name;
    let version = CANONICAL_SCHEMA_FORMAT_VERSION;
    client.batch_execute(&format!("
        UPDATE {schema}.store_metadata SET canonical_identity = 'canonical:00000000-0000-0000-0000-000000000001',
            visible_tip_published_at = 'epoch', updated_at = 'epoch';
        UPDATE {schema}.canonical_writer_fence SET instance_id = '00000000-0000-0000-0000-000000000002',
            lease_expires_at = 'epoch', fenced_at = 'epoch';
        UPDATE {schema}.mempool_writer_state SET certification_lost_at = 'epoch',
            heartbeat_expires_at = 'epoch', updated_at = 'epoch';
        UPDATE {schema}.canonical_writer_park SET observed_at = 'epoch';
        UPDATE {schema}.tree_state_verification SET recorded_at = 'epoch';
        UPDATE {schema}.canonical_standard_fee SET observed_at = 'epoch';
        UPDATE {schema}.schema_migrations SET applied_at = 'epoch';
    ")).await?;
    let digests = table_digests(client, schema).await?;
    assert_checkpoint_version(client, schema, version).await?;
    let ddl = pg_dump(fresh, &["--schema-only"])?;
    formats::vector("postgres", version, "postgres.sql", ddl.as_bytes())?;
    let rows = pg_dump(fresh, &["--data-only", "--column-inserts"])?;
    ensure!(
        rows.contains("'1970-01-01 00:00:00+00'"),
        "postgres: pg_dump must render epoch timestamps in UTC"
    );
    formats::vector("postgres", version, "postgres-rows.sql", rows.as_bytes())?;
    for (file, key, len) in segment_blobs(client, schema).await? {
        let bytes = fresh
            .blob_store
            .read_range(key, len, 0, usize::try_from(len)?)
            .await?;
        formats::vector("postgres", version, &file, &bytes)
            .wrap_err_with(|| format!("postgres: checking {file} for catalog key {key}"))?;
    }
    Ok(digests)
}

async fn restore_checkpoint(client: &Client, version: u16) -> Result<PostgresTestEnv> {
    let restored = PostgresTestEnv::empty(&format!("restored_v{version}")).await?;
    let schema = &restored.schema_name;
    for file in ["postgres.sql", "postgres-rows.sql"] {
        let sql = String::from_utf8(formats::read_fixture(version, file)?)?;
        client
            .batch_execute(&sql.replace("@schema@", schema))
            .await?;
    }
    assert_checkpoint_version(client, schema, version).await?;
    for (file, key, len) in segment_blobs(client, schema).await? {
        let bytes = formats::read_fixture(version, &file)
            .wrap_err_with(|| format!("postgres: restoring {file} for catalog key {key}"))?;
        restored.blob_store.put(key, bytes.into()).await?;
        restored.blob_store.verify(key, len).await?;
    }
    Ok(restored)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL and pg_dump"]
async fn golden_format_postgres_migrations_and_regtest_rows() -> Result<()> {
    let fresh = PostgresTestEnv::setup("golden").await?;
    let (client, connection) =
        tokio_postgres::connect(fresh.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let writer = Box::pin(seed_chain(&fresh)).await?;
    seed_writer_state(&writer).await?;
    let epoch = writer.visible_epoch();
    // Releasing the lease withdraws tip certification from the mempool snapshot.
    drop(writer);
    let expected = check_current_writer(&client, &fresh).await?;
    let current = CANONICAL_SCHEMA_FORMAT_VERSION;
    for version in 1..=current {
        let restored = restore_checkpoint(&client, version).await?;
        apply_migrations(restored.write_pool_config(), Network::ZcashRegtest).await?;
        assert_eq!(
            migration_status(restored.write_pool_config(), Network::ZcashRegtest).await?,
            Some(current)
        );
        let schema = &restored.schema_name;
        assert_checkpoint_version(&client, schema, current).await?;
        let migrated = table_digests(&client, schema).await?;
        assert_eq!(
            migrated.len(),
            expected.len(),
            "postgres: v{version} table count"
        );
        for (table, digest) in &expected {
            assert_eq!(
                migrated.get(table),
                Some(digest),
                "postgres: v{version} migrated {table} differs from rebuilt"
            );
        }
        assert_eq!(
            restored.blob_store.usage().await?,
            fresh.blob_store.usage().await?,
            "postgres: v{version} segment catalog did not restore every fixture blob"
        );
        // The public mempool reader requires a live heartbeat even for a certified tip.
        client.batch_execute(&format!(
            "UPDATE {schema}.mempool_writer_state SET heartbeat_expires_at = clock_timestamp() + interval '1 minute'"
        )).await?;
        verify_restored_rows(&restored, epoch).await?;
        restored.cleanup().await?;
    }
    driver.abort();
    fresh.cleanup().await
}
