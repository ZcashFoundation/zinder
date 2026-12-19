use prost::Message as _;
use zinder_core::{
    BlockFinalNoteCommitmentRoots, CompactSaplingOutput, CompactShieldedAction, CompactTransaction,
    NetworkUpgradeActivation,
};
use zinder_postgres::{PostgresCanonicalSnapshot, PreparedTreeState};
use zinder_proto::compat::lightwalletd::CompactBlock as LwdCompactBlock;
use zinder_store::{
    ArtifactFamily, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS, ServedTreeState, TreeStateReplay,
};

use super::*;

fn commitment_block(
    height: u32,
    parent: BlockHash,
    accumulator: &mut CommitmentTreeAccumulator,
) -> Result<CanonicalBuildBlock> {
    let mut block = build_none_retention_block(height, 7, parent, None)?;
    let header = &block.facts.block_header;
    let block_id = BlockId::new(header.height, header.block_hash);
    let time = block.compact_block.time();
    let mut cmu = [0; 32];
    cmu[0] = u8::try_from(height)?;
    let mut cmx = [0; 32];
    cmx[0] = u8::try_from(height + 1)?;
    let sapling = if height >= 100 {
        std::slice::from_ref(&cmu)
    } else {
        &[]
    };
    let orchard = if height >= 100 {
        std::slice::from_ref(&cmx)
    } else {
        &[]
    };
    accumulator.append_block_commitments(header.height, sapling, orchard, orchard)?;
    block.tip_metadata = accumulator.tip_metadata();
    if matches!(height, 100 | 103) {
        block.tree_state_checkpoint = Some(CommitmentTreeCheckpoint::new(
            block_id,
            time,
            accumulator.cross_checked_frontiers()?,
        ));
    }
    if height >= 100 {
        let action = CompactShieldedAction {
            nullifier: [0; 32],
            commitment: cmx,
            ephemeral_key: [0; 32],
            ciphertext: [0; 52],
        };
        block.compact_block = CompactBlock::new(
            block_id,
            parent,
            time,
            vec![CompactTransaction {
                index: 0,
                transaction_id: make_tx_id(height, 7),
                data: CompactTransactionData {
                    sapling_outputs: vec![CompactSaplingOutput {
                        commitment: cmu,
                        ephemeral_key: [0; 32],
                        ciphertext: [0; 52],
                    }],
                    orchard_actions: vec![action.clone()],
                    ironwood_actions: vec![action],
                    ..CompactTransactionData::default()
                },
            }],
            CompactChainMetadata {
                sapling_commitment_tree_size: height - 99,
                orchard_commitment_tree_size: height - 99,
                ironwood_commitment_tree_size: height - 99,
            },
        )?;
    }
    Ok(block)
}

async fn replay_at(snapshot: &PostgresCanonicalSnapshot, height: u32) -> Result<ServedTreeState> {
    match snapshot
        .prepare_tree_state(BlockHeight::new(height), None)
        .await?
    {
        Some(PreparedTreeState::Replay(replay)) => {
            Ok(replay.reconstruct(None)?.tree_state().clone())
        }
        _ => Err(eyre!("expected replay at {height}")),
    }
}

/// A sparse store with checkpoints at 100 and 103 and a live tail starting at 102.
struct CommitmentStore {
    _writer: PostgresCanonicalWriter,
    snapshot: PostgresCanonicalSnapshot,
    activations: NetworkUpgradeActivations,
    /// Roots of the checkpoints stored at heights 100 and 103.
    stored_roots: [BlockFinalNoteCommitmentRoots; 2],
    frontiers_at_102: CommitmentTreeFrontiers,
}

async fn build_commitment_store(env: &PostgresTestEnv, owner: &str) -> Result<CommitmentStore> {
    let schedule = sample_regtest_upgrade_activations();
    let mut upgrades = schedule.activations().to_vec();
    let ironwood = upgrades
        .iter_mut()
        .find(|upgrade| upgrade.name == "NU6.3")
        .ok_or_else(|| eyre!("missing Ironwood activation"))?;
    ironwood.activation_height = BlockHeight::new(100);
    let network = schedule.network();
    let activations = NetworkUpgradeActivations::new(network, upgrades)?;
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        &activations,
    )?;
    let mut parent = network.genesis_hash();
    let mut blocks = Vec::new();
    let mut frontiers_at_102 = CommitmentTreeFrontiers::default();
    let mut stored_roots = Vec::new();
    for height in 1..=103 {
        let block = commitment_block(height, parent, &mut accumulator)?;
        parent = block.facts.block_header.block_hash;
        if let Some(checkpoint) = &block.tree_state_checkpoint {
            stored_roots.push(
                checkpoint
                    .frontiers
                    .final_note_commitment_roots(checkpoint.block_id),
            );
        }
        blocks.push(block);
        if height == 102 {
            frontiers_at_102 = accumulator.cross_checked_frontiers()?;
        }
    }
    let stored_roots = <[BlockFinalNoteCommitmentRoots; 2]>::try_from(stored_roots)
        .map_err(|roots| eyre!("expected two stored checkpoints, found {}", roots.len()))?;
    let tip = BlockId::new(BlockHeight::new(103), parent);
    let settled_tip = BlockId::new(
        BlockHeight::new(101),
        blocks[100].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), activations.network())
        .await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config(owner, 101, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(settled_tip, UnixTimestampMillis::new(1), &activations)
        .await?;
    let (_, snapshot, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    Ok(CommitmentStore {
        _writer: writer,
        snapshot,
        activations,
        stored_roots,
        frontiers_at_102,
    })
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn sparse_tree_state_checks_commitments_across_settled_and_live_rows() -> Result<()> {
    let env = PostgresTestEnv::setup("replay_notes").await?;
    let store = build_commitment_store(&env, "replay-notes").await?;
    let snapshot = &store.snapshot;
    assert_eq!(
        env.count_query("SELECT MIN(height) FROM {schema}.live_tail_block")
            .await?,
        102
    );
    let replayed = replay_at(snapshot, 102).await?;
    let expected = &store.frontiers_at_102;
    for (pool, frontier) in [
        (ShieldedProtocol::Sapling, expected.sapling()),
        (ShieldedProtocol::Orchard, expected.orchard()),
        (ShieldedProtocol::Ironwood, expected.ironwood()),
    ] {
        let frontier = frontier.ok_or_else(|| eyre!("missing expected {pool:?} frontier"))?;
        assert_eq!(
            replayed.final_state_bytes(pool),
            Some(frontier.final_state_bytes())
        );
    }
    assert_tree_state_reads_honor_cancellation(snapshot).await?;
    assert_lookup_cancelled_while_waiting_stops_before_its_seed(&env, snapshot).await?;
    assert_replay_rejects_damaged_history(&env, snapshot).await?;
    env.cleanup().await
}

/// Reads sparse height 102, stored height 103, and height 104 above the tip.
async fn assert_tree_state_reads_honor_cancellation(
    snapshot: &PostgresCanonicalSnapshot,
) -> Result<()> {
    let unset = Arc::new(AtomicBool::new(false));
    for cancel in [None, Some(unset.as_ref())] {
        assert!(matches!(
            snapshot
                .tree_state_lookup(BlockHeight::new(102), cancel)
                .await?,
            Some(TreeStateLookup::Replay(_))
        ));
        assert!(matches!(
            snapshot
                .tree_state_lookup(BlockHeight::new(103), cancel)
                .await?,
            Some(TreeStateLookup::Stored(_))
        ));
        assert!(
            snapshot
                .tree_state_lookup(BlockHeight::new(104), cancel)
                .await?
                .is_none()
        );
    }
    let Some(TreeStateLookup::Replay(sparse)) = snapshot
        .tree_state_lookup(BlockHeight::new(102), None)
        .await?
    else {
        return Err(eyre!("expected replay at 102"));
    };
    let stored = TreeStateReplay::new(sparse.seed().clone(), BlockHeight::new(103))
        .ok_or_else(|| eyre!("invalid replay at 103"))?;
    for cancel in [None, Some(Arc::clone(&unset))] {
        assert!(matches!(
            snapshot.replay_tree_state(&sparse, cancel.clone()).await?,
            Some(TreeStateReplayOutcome::Replayed { .. })
        ));
        assert!(matches!(
            snapshot.replay_tree_state(&stored, cancel).await?,
            Some(TreeStateReplayOutcome::Stored(_))
        ));
    }

    let cancelled = Arc::new(AtomicBool::new(true));
    for height in [102, 103, 104] {
        let lookup = snapshot
            .tree_state_lookup(BlockHeight::new(height), Some(cancelled.as_ref()))
            .await;
        assert!(
            matches!(lookup, Err(PostgresStoreError::Cancelled)),
            "{height}: {lookup:?}"
        );
    }
    for replay in [&sparse, &stored] {
        let outcome = snapshot
            .replay_tree_state(replay, Some(Arc::clone(&cancelled)))
            .await;
        assert!(
            matches!(outcome, Err(PostgresStoreError::Cancelled)),
            "{outcome:?}"
        );
    }
    Ok(())
}

/// Cancels a lookup while its checkpoint read waits on a table lock, then checks
/// that the read finishes on its connection and the pool still serves.
async fn assert_lookup_cancelled_while_waiting_stops_before_its_seed(
    env: &PostgresTestEnv,
    snapshot: &PostgresCanonicalSnapshot,
) -> Result<()> {
    let (locker, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    locker
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {}.tree_state_checkpoint IN ACCESS EXCLUSIVE MODE",
            env.schema_name
        ))
        .await?;
    let cancel = AtomicBool::new(false);
    let lookup = snapshot.tree_state_lookup(BlockHeight::new(102), Some(&cancel));
    let release = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while env
                .count_query(
                    "SELECT count(*) FROM pg_locks \
                     WHERE NOT granted AND relation = '{schema}.tree_state_checkpoint'::regclass",
                )
                .await?
                == 0
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, eyre::Report>(())
        })
        .await
        .map_err(|_| eyre!("the lookup never waited on tree_state_checkpoint"))??;
        cancel.store(true, Ordering::SeqCst);
        locker.batch_execute("ROLLBACK").await?;
        Ok::<_, eyre::Report>(())
    };
    let (lookup, released) = tokio::join!(lookup, release);
    driver.abort();
    released?;
    assert!(
        matches!(lookup, Err(PostgresStoreError::Cancelled)),
        "{lookup:?}"
    );
    assert!(matches!(
        snapshot
            .tree_state_lookup(BlockHeight::new(102), None)
            .await?,
        Some(TreeStateLookup::Replay(_))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn stored_final_roots_follow_the_canonical_read_contract() -> Result<()> {
    let env = PostgresTestEnv::setup("final_roots").await?;
    let store = build_commitment_store(&env, "final-roots").await?;
    assert_final_root_ranges(&store).await?;
    assert_final_root_schedules(&store).await?;
    assert_damaged_final_roots_fail(&env, &store).await?;
    env.cleanup().await
}

fn heights(first: u32, last: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(last))
}

async fn final_roots(
    store: &CommitmentStore,
    range: BlockHeightRange,
    activations: &NetworkUpgradeActivations,
) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>> {
    Ok(store
        .snapshot
        .stored_final_note_commitment_roots_in_range(range, activations)
        .await?)
}

/// Checks slots, sparse gaps, the pinned tip, inverted ranges, and the
/// range bound on a healthy store.
async fn assert_final_root_ranges(store: &CommitmentStore) -> Result<()> {
    let [at_100, at_103] = store.stored_roots;
    assert_eq!(
        final_roots(store, heights(98, 105), &store.activations).await?,
        Some(vec![
            None,
            None,
            Some(at_100),
            None,
            None,
            Some(at_103),
            None,
            None,
        ])
    );
    assert_eq!(
        final_roots(store, heights(200, 201), &store.activations).await?,
        Some(vec![None, None])
    );
    assert_eq!(
        final_roots(store, heights(5, 4), &store.activations).await?,
        Some(Vec::new())
    );
    let widest = heights(1, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS);
    let widest_roots = final_roots(store, widest, &store.activations)
        .await?
        .ok_or_else(|| eyre!("refused the widest admitted range"))?;
    assert_eq!(
        widest_roots.iter().flatten().copied().collect::<Vec<_>>(),
        vec![at_100, at_103]
    );
    let too_wide = heights(1, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS + 1);
    assert!(matches!(
        store
            .snapshot
            .stored_final_note_commitment_roots_in_range(too_wide, &store.activations)
            .await,
        Err(PostgresStoreError::InvalidRequest { .. })
    ));
    Ok(())
}

/// Checks that a table differing from the admitted schedule through the
/// range end reads as unsupported, and one differing only above it reads.
async fn assert_final_root_schedules(store: &CommitmentStore) -> Result<()> {
    let mut shifted = store.activations.activations().to_vec();
    let ironwood = shifted
        .iter_mut()
        .find(|upgrade| upgrade.name == "NU6.3")
        .ok_or_else(|| eyre!("missing Ironwood activation"))?;
    ironwood.activation_height = BlockHeight::new(101);
    let shifted = NetworkUpgradeActivations::new(store.activations.network(), shifted)?;
    assert_eq!(final_roots(store, heights(99, 103), &shifted).await?, None);
    assert_eq!(final_roots(store, heights(100, 100), &shifted).await?, None);
    assert_eq!(
        final_roots(store, heights(98, 99), &shifted).await?,
        Some(vec![None, None])
    );

    let mut extended = store.activations.activations().to_vec();
    extended.push(NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(0x0bad_f00d),
        activation_height: BlockHeight::new(500),
        name: "Future".to_owned(),
    });
    let extended = NetworkUpgradeActivations::new(store.activations.network(), extended)?;
    let [at_100, at_103] = store.stored_roots;
    assert_eq!(
        final_roots(store, heights(100, 103), &extended).await?,
        Some(vec![Some(at_100), None, None, Some(at_103)])
    );
    Ok(())
}

/// Damages the checkpoint row at height 103, in the live tail, one way at a
/// time, and checks that each read fails instead of reporting a gap.
async fn assert_damaged_final_roots_fail(
    env: &PostgresTestEnv,
    store: &CommitmentStore,
) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let schema = &env.schema_name;
    let checkpoints = format!("{schema}.tree_state_checkpoint");
    let original = client
        .query_one(
            &format!(
                "SELECT block_hash, block_time, frontiers_bytes FROM {checkpoints} WHERE height = 103"
            ),
            &[],
        )
        .await?;
    let (hash, time, frontiers): (Vec<u8>, i64, Vec<u8>) =
        (original.get(0), original.get(1), original.get(2));
    let damages = [
        ("block time", "block_time = block_time + 1".to_owned()),
        ("block hash", "block_hash = set_byte(block_hash, 0, (get_byte(block_hash, 0) + 1) % 256)".to_owned()),
        ("framing", "frontiers_bytes = substring(frontiers_bytes FROM 1 FOR length(frontiers_bytes) - 1)".to_owned()),
        ("stored root", "frontiers_bytes = set_byte(frontiers_bytes, 1, (get_byte(frontiers_bytes, 1) + 1) % 256)".to_owned()),
        ("pool presence", "frontiers_bytes = '\\x000000'::BYTEA".to_owned()),
    ];
    for (damage, assignment) in damages {
        client
            .execute(
                &format!("UPDATE {checkpoints} SET {assignment} WHERE height = 103"),
                &[],
            )
            .await?;
        assert_final_roots_corrupt(store, damage).await?;
        client
            .execute(
                &format!(
                    "UPDATE {checkpoints} SET block_hash = $1, block_time = $2, frontiers_bytes = $3 WHERE height = 103"
                ),
                &[&hash, &time, &frontiers],
            )
            .await?;
    }
    let [at_100, at_103] = store.stored_roots;
    assert_eq!(
        final_roots(store, heights(103, 103), &store.activations).await?,
        Some(vec![Some(at_103)])
    );

    client
        .execute(
            &format!("DELETE FROM {checkpoints} WHERE height = 103"),
            &[],
        )
        .await?;
    assert_eq!(
        final_roots(store, heights(100, 103), &store.activations).await?,
        Some(vec![Some(at_100), None, None, None])
    );
    client
        .execute(
            &format!("DELETE FROM {schema}.block_header WHERE height = 100"),
            &[],
        )
        .await?;
    assert_final_roots_corrupt(store, "absent header").await?;
    driver.abort();
    Ok(())
}

async fn assert_final_roots_corrupt(store: &CommitmentStore, damage: &str) -> Result<()> {
    let read = store
        .snapshot
        .stored_final_note_commitment_roots_in_range(heights(99, 103), &store.activations)
        .await;
    if matches!(
        read,
        Err(PostgresStoreError::ArtifactCorrupt {
            family: ArtifactFamily::TreeState,
            ..
        })
    ) {
        Ok(())
    } else {
        Err(eyre!("{damage} damage read as {read:?}"))
    }
}

async fn assert_replay_rejects_damaged_history(
    env: &PostgresTestEnv,
    snapshot: &PostgresCanonicalSnapshot,
) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let table = format!("{}.live_tail_block", env.schema_name);
    let row = client
        .query_one(
            &format!("SELECT compact_block_proto FROM {table} WHERE height = 102"),
            &[],
        )
        .await?;
    let original = LwdCompactBlock::decode(row.get::<_, &[u8]>(0))?;
    assert_eq!(original.vtx[0].actions.len(), 1);
    assert_eq!(original.vtx[0].ironwood_actions.len(), 1);
    let mut without_orchard = original.clone();
    without_orchard.vtx[0].actions.clear();
    let mut without_ironwood = original;
    without_ironwood.vtx[0].ironwood_actions.clear();
    for (protocol, block) in [("Orchard", without_orchard), ("Ironwood", without_ironwood)] {
        client
            .execute(
                &format!("UPDATE {table} SET compact_block_proto = $1 WHERE height = 102"),
                &[&block.encode_to_vec()],
            )
            .await?;
        let error = replay_at(snapshot, 102)
            .await
            .err()
            .ok_or_else(|| eyre!("accepted incomplete {protocol:?} replay"))?;
        assert!(error.to_string().contains("recorded tree sizes"), "{error}");
    }

    let table = format!("{}.tree_state_checkpoint", env.schema_name);
    let stored = snapshot.stored_tree_state_at(BlockHeight::new(103)).await?;
    client.execute(
        &format!("UPDATE {table} SET frontiers_bytes = set_byte(frontiers_bytes, 1, (get_byte(frontiers_bytes, 1) + 1) % 256) WHERE height IN (100, 103)"),
        &[],
    ).await?;
    assert!(stored.is_some());
    assert_eq!(
        snapshot.stored_tree_state_at(BlockHeight::new(103)).await?,
        stored
    );
    let error = replay_at(snapshot, 102)
        .await
        .err()
        .ok_or_else(|| eyre!("accepted a bad seed root"))?;
    assert!(error.to_string().contains("root"), "{error}");

    client
        .execute(&format!("DELETE FROM {table} WHERE height = 100"), &[])
        .await?;
    assert!(matches!(
        snapshot.prepare_tree_state(BlockHeight::new(102), None).await,
        Err(PostgresStoreError::TreeStateUnavailable { reason })
            if reason == "tree-state checkpoint at height 100 is absent"
    ));
    driver.abort();
    Ok(())
}
