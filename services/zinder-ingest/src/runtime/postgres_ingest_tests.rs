use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

use secrecy::ExposeSecret as _;
use tokio_util::sync::CancellationToken;
use zinder_runtime::ComposedReadiness;
use zinder_source::ZebraJsonRpcSource;

mod lease_recovery;
mod nu8_chain;
mod spent_outputs;
mod tree_state_verification;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_releases_leases_on_target_completion_and_shutdown() -> eyre::Result<()> {
    for target in [Some(1), None] {
        Box::pin(check_postgres_ingest_exit(target)).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_reopens_a_store_published_after_its_startup_probe() -> eyre::Result<()> {
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let genesis = zinder_testkit::regtest_genesis_block_bytes()?;
    let probe_completed = Arc::new(tokio::sync::Notify::new());
    let archive_query = Arc::clone(&probe_completed);
    let (published_tx, published_rx) = std::sync::mpsc::sync_channel(1);
    let publication = parking_lot::Mutex::new(published_rx);
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| {
            archive_query.notify_one();
            if publication
                .lock()
                .recv_timeout(Duration::from_secs(5))
                .is_err()
            {
                return RpcReply::error("fixture did not publish its canonical store");
            }
            RpcReply::result(serde_json::json!({"blocks": 1, "pruned": false}))
        }),
        method("getbestblockheightandhash").reply(RpcReply::result(
            serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}),
        )),
        method("getblock").reply(RpcReply::result(serde_json::Value::String(hex::encode(
            genesis,
        )))),
    ])?;
    let fixture =
        postgres_ingest_fixture(Some(1), "stale_probe", CancellationToken::new(), server)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    let publish = Box::pin(async {
        probe_completed.notified().await;
        publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
        published_tx.send(())?;
        Ok(())
    });
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(Box::pin(fixture.run(Arc::clone(&activations))), publish)
    })
    .await??;
    assert_successor_can_acquire(config, reorg, &activations, 1).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_waits_for_owner_initialization_before_constructing() -> eyre::Result<()> {
    use std::sync::atomic::Ordering;

    let (server, rpc_count) = counting_baseline_node()?;
    let fixture =
        postgres_ingest_fixture(None, "wait_owner_init", CancellationToken::new(), server)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    let readiness =
        zinder_runtime::ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    let cancel = fixture.cancel.clone();
    let wait_and_initialize = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let report = readiness.runtime_readiness().report();
                if !report.is_ready
                    && report.cause == zinder_runtime::ReadinessCause::StorageUnavailable
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await?;
        eyre::ensure!(
            rpc_count.load(Ordering::Relaxed) == 0,
            "contacted node before init"
        );
        let obs = zinder_postgres::inspect_canonical_store(&config.pool).await?;
        let assessment = zinder_store::schema_admission::AdmissionContext::new(
            zinder_postgres::canonical_schema_support(),
            activations.network(),
        )
        .assess(obs);
        eyre::ensure!(
            assessment.code()
                == Some(zinder_store::schema_admission::ReasonCode::StoreUninitialized),
            "unexpected code: {:?}",
            assessment.code()
        );
        publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let report = readiness.runtime_readiness().report();
                if report.phase == Some(zinder_runtime::IngestPhase::FollowingTip)
                    && report.current_height == Some(1)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| {
            eyre::eyre!(
                "timed out waiting for following at height 1; last report: {:?}",
                readiness.runtime_readiness().report()
            )
        })?;
        cancel.cancel();
        Ok::<(), eyre::Report>(())
    };
    Box::pin(tokio::time::timeout(Duration::from_secs(12), async {
        tokio::try_join!(
            Box::pin(fixture.run_with(
                &fixture.nodes,
                Arc::clone(&activations),
                (&readiness, &fixture.cancel),
            )),
            wait_and_initialize,
        )
    }))
    .await??;
    drop_fixture_schema(&config.pool).await
}

fn counting_baseline_node() -> eyre::Result<(
    zinder_testkit::JsonRpcTestServer,
    Arc<std::sync::atomic::AtomicUsize>,
)> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let genesis = zinder_testkit::regtest_genesis_block_bytes()?;
    let rpc_count = Arc::new(AtomicUsize::new(0));
    let tip_counter = Arc::clone(&rpc_count);
    let info_counter = Arc::clone(&rpc_count);
    let block_counter = Arc::clone(&rpc_count);
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| {
            info_counter.fetch_add(1, Ordering::Relaxed);
            RpcReply::result(serde_json::json!({"blocks": 1, "pruned": false}))
        }),
        method("getbestblockheightandhash").reply_with(move |_| {
            tip_counter.fetch_add(1, Ordering::Relaxed);
            RpcReply::result(serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}))
        }),
        method("getblock").reply_with(move |_| {
            block_counter.fetch_add(1, Ordering::Relaxed);
            RpcReply::result(serde_json::Value::String(hex::encode(&genesis)))
        }),
    ])?;
    Ok((server, rpc_count))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_waits_when_the_node_rewinds_before_it_reorgs() -> eyre::Result<()> {
    // The node reports block 2 of the store's chain, below the visible tip.
    Box::pin(check_postgres_follower_reports_regression_on_rewind(
        2, "rewind",
    ))
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_waits_when_the_node_tip_is_the_settled_tip() -> eyre::Result<()> {
    // The node is behind on the store's own chain, not on a deeper fork.
    Box::pin(check_postgres_follower_reports_regression_on_rewind(
        1,
        "settled_rewind",
    ))
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_stops_when_it_cannot_record_a_tip_regression() -> eyre::Result<()> {
    let (chain, _) = rewind_test_chain()?;
    let [_, lower_tip, _] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let follower = RewoundFollower::start(*lower_tip, "regression_write").await?;
    let pool = &follower.config.pool;
    let (client, connection) =
        tokio_postgres::connect(pool.database_url.expose_secret(), tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "ALTER TABLE {}.writer_freshness ADD CONSTRAINT refuse_regression
             CHECK (confirmed_height IS NOT NULL OR upstream_committed_height IS NULL) NOT VALID",
            pool.schema_name
        ))
        .await?;
    driver.abort();
    let outcome = tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(follower.fixture.run(Arc::clone(&follower.activations))),
    )
    .await;
    let error = outcome
        .map_err(|_| eyre::eyre!("writer kept renewing its lease after a failed regression write"))?
        .err()
        .ok_or_else(|| eyre::eyre!("expected a storage error"))?;
    assert!(
        matches!(
            error.downcast_ref::<crate::CanonicalWriterError>(),
            Some(crate::CanonicalWriterError::Follow(
                crate::CanonicalFollowError::PostgresStore(_)
            ))
        ),
        "{error:?}"
    );
    follower.assert_tip_intact().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_stops_when_the_node_forks_at_the_settled_tip() -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let fork_tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([9; 32]));
    let follower = RewoundFollower::start(fork_tip, "settled_fork").await?;
    assert_settled_fork_halts(&follower).await?;
    assert_eq!(
        follower.recorded_reorg_halt().await?,
        Some(follower.settled_fork_halt())
    );
    follower.assert_tip_intact().await
}

/// A recorded reorg halt outlives writer restarts while the node is behind
/// the stored tip or unreachable, and the writer clears it once its node
/// confirms the stored tip.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_reorg_halt_lasts_until_the_node_confirms_the_stored_tip() -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};
    use zinder_runtime::ReadinessCause;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let (chain, served_block) = rewind_test_chain()?;
    let [_, behind_tip, stored_tip] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let fork_tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([9; 32]));
    let follower = RewoundFollower::start(fork_tip, "reorg_halt_restarts").await?;
    let halted = Some(follower.settled_fork_halt());
    let reader = follower.open_reader().await?;
    let stored_halt = || async {
        Ok::<_, eyre::Report>(reader.refresh_snapshot().await?.1.reorg_window_exceeded)
    };
    assert_settled_fork_halts(&follower).await?;
    assert_eq!(stored_halt().await?, halted);

    // A restarted writer takes the released lease, and a node still behind
    // the stored tip confirms nothing.
    let behind = JsonRpcTestServer::start([tip_stub(*behind_tip), block_stub(&served_block)])?;
    let lagging = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &follower.fixture,
        &json_rpc_nodes(&behind)?,
        &follower.activations,
        &lagging,
        || async {
            Ok(matches!(
                lagging.runtime_readiness().report().cause,
                ReadinessCause::UpstreamTipRegressed {
                    local_tip_height: 3,
                    observed_tip_height,
                } if observed_tip_height == behind_tip.height.value()
            ))
        },
    )
    .await?;
    assert_eq!(stored_halt().await?, halted);

    let offline = JsonRpcTestServer::start([method("getbestblockheightandhash")
        .reply_with(|_| RpcReply::error("the node is restarting"))])?;
    let restarted = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &follower.fixture,
        &json_rpc_nodes(&offline)?,
        &follower.activations,
        &restarted,
        || async {
            Ok(matches!(
                restarted.runtime_readiness().report().cause,
                ReadinessCause::NodeUnavailable(_)
            ))
        },
    )
    .await?;
    assert_eq!(stored_halt().await?, halted);

    let confirming = JsonRpcTestServer::start([tip_stub(*stored_tip), block_stub(&served_block)])?;
    let confirmed = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &follower.fixture,
        &json_rpc_nodes(&confirming)?,
        &follower.activations,
        &confirmed,
        || async { Ok(stored_halt().await?.is_none()) },
    )
    .await?;
    drop(reader);
    follower.assert_tip_intact().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_reorg_halt_clears_after_an_in_window_replacement() -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let (chain, served_block) = rewind_test_chain()?;
    let [_, parent, old_tip] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let follower = RewoundFollower::start_with_activations(
        tip_stub(BlockId::new(
            BlockHeight::new(1),
            BlockHash::from_bytes([9; 32]),
        )),
        &served_block,
        "reorg_halt_replacement",
        pre_upgrade_activations()?,
    )
    .await?;
    let reader = follower.open_reader().await?;
    assert_settled_fork_halts(&follower).await?;
    let (before, halted) = reader.refresh_snapshot().await?;
    assert_eq!(
        halted.reorg_window_exceeded,
        Some(follower.settled_fork_halt())
    );
    assert_eq!(before.chain_epoch().visible_tip_hash, old_tip.hash);

    let block = block_at_height(parent.hash.as_bytes(), old_tip.height.value())?;
    let tip = BlockId::new(old_tip.height, BlockHash::from_bytes(block.hash().0));
    assert_ne!(tip.hash, old_tip.hash);
    let server = replacement_node(*parent, tip, &served_block, &block)?;
    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &follower.fixture,
        &json_rpc_nodes(&server)?,
        &follower.activations,
        &readiness,
        || async {
            let (after, fence) = reader.refresh_snapshot().await?;
            Ok(after.chain_epoch().visible_tip_hash == tip.hash
                && fence.reorg_window_exceeded.is_none())
        },
    )
    .await?;
    let (after, recovered) = reader.refresh_snapshot().await?;
    assert!(after.chain_epoch().id > before.chain_epoch().id);
    assert_eq!(after.event_fence().visible_tip(), tip);
    assert_eq!(recovered.reorg_window_exceeded, None);
    drop((before, after, reader));
    follower.assert_tip_intact().await
}

fn replacement_node(
    parent: zinder_core::BlockId,
    tip: zinder_core::BlockId,
    served_block: &[u8],
    block: &zebra_chain::block::Block,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    use serde_json::{Value, json};
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_core::wire::encode_rpc_block_hash_hex;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let checkpoint = empty_checkpoint(tip, block);
    let parent_keys = [
        parent.height.value().to_string(),
        encode_rpc_block_hash_hex(parent.hash),
    ];
    let second = Value::String(hex::encode(served_block));
    let third = Value::String(hex::encode(block.zcash_serialize_to_vec()?));
    // Background probes also read the tip. Stop confirming it as soon as the
    // writer receives the checkpoint it needs to commit the replacement.
    let served = Arc::new(AtomicBool::new(false));
    let offline = Arc::clone(&served);
    JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply_with(move |_| {
            if offline.load(Ordering::Acquire) {
                RpcReply::error("node offline")
            } else {
                RpcReply::result(json!({
                    "height": tip.height.value(), "hash": tip.hash.as_bytes(),
                }))
            }
        }),
        method("getblock").reply_with(move |params| {
            let key = params.get(0).and_then(Value::as_str).unwrap_or_default();
            RpcReply::result(if parent_keys.iter().any(|parent| parent == key) {
                second.clone()
            } else {
                third.clone()
            })
        }),
        method("z_gettreestate").reply_with(move |_| {
            served.store(true, Ordering::Release);
            RpcReply::result(checkpoint.clone())
        }),
    ])
}

fn pre_upgrade_activations() -> eyre::Result<Arc<zinder_core::NetworkUpgradeActivations>> {
    use zinder_core::BlockHeight;

    let delayed_upgrades = zinder_testkit::sample_regtest_upgrade_activations()
        .activations()
        .iter()
        .cloned()
        .map(|mut upgrade| {
            upgrade.activation_height = BlockHeight::new(1_000);
            upgrade
        })
        .collect();
    Ok(Arc::new(zinder_core::NetworkUpgradeActivations::new(
        zinder_core::Network::ZcashRegtest,
        delayed_upgrades,
    )?))
}

fn empty_checkpoint(
    next_tip: zinder_core::BlockId,
    next: &zebra_chain::block::Block,
) -> serde_json::Value {
    let empty = serde_json::json!({"commitments": {}});
    serde_json::json!({
        "height": next_tip.height.value(),
        "hash": zinder_core::wire::encode_rpc_block_hash_hex(next_tip.hash),
        "time": next.header.time.timestamp(),
        "sapling": empty,
        "orchard": empty,
        "ironwood": empty,
    })
}

async fn assert_settled_fork_halts(follower: &RewoundFollower) -> eyre::Result<()> {
    let error = tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(follower.fixture.run(Arc::clone(&follower.activations))),
    )
    .await?
    .err()
    .ok_or_else(|| eyre::eyre!("a fork at the settled tip must stop the writer"))?;
    assert!(
        matches!(
            error.downcast_ref::<crate::CanonicalWriterError>(),
            Some(crate::CanonicalWriterError::Follow(
                crate::CanonicalFollowError::ReorgWindowExceeded(_)
            ))
        ),
        "{error:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_halts_when_discovery_exhausts_its_budget_below_settlement()
-> eyre::Result<()> {
    use zebra_chain::serialization::ZcashSerialize as _;

    // The node's block 2 descends from a block the store never held, so its
    // branch leaves block 1, the settled tip.
    let foreign = block_on([5; 32]).zcash_serialize_to_vec()?;
    let (follower, error) =
        run_with_exhausted_replacement_budget(&foreign, "budget_below_settlement").await?;
    assert!(
        matches!(
            error.downcast_ref::<crate::CanonicalWriterError>(),
            Some(crate::CanonicalWriterError::Follow(
                crate::CanonicalFollowError::ReorgWindowExceeded(_)
            ))
        ),
        "{error:?}"
    );
    assert_eq!(
        follower.recorded_reorg_halt().await?,
        Some(follower.settled_fork_halt())
    );
    follower.assert_tip_intact().await
}

/// A PostgreSQL follower withdraws its tip confirmation when the node rewinds.
///
/// It confirms the visible tip once its node reports it, and withdraws the
/// confirmation as soon as the node reports a lower tip, so readers see
/// `AwaitingReplacement` rather than a displaced tip.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_withdraws_its_tip_confirmation_when_the_node_rewinds() -> eyre::Result<()>
{
    let (chain, served_block) = rewind_test_chain()?;
    let [_, lower_tip, visible_tip] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let node_tip = Arc::new(parking_lot::Mutex::new(*visible_tip));
    let reported_tip = Arc::clone(&node_tip);
    let tip_reply = zinder_testkit::method("getbestblockheightandhash").reply_with(move |_| {
        let tip = *reported_tip.lock();
        zinder_testkit::RpcReply::result(serde_json::json!({
            "height": tip.height.value(),
            "hash": tip.hash.as_bytes(),
        }))
    });
    let follower = RewoundFollower::start_serving(tip_reply, &served_block, "tip_evidence").await?;
    let mut writer = zinder_postgres::PostgresCanonicalWriter::open_ready(
        follower.config.clone(),
        follower.activations.network(),
        zinder_store::RawBlobRetention::None,
        follower.reorg,
        &follower.activations,
    )
    .await?;
    let (tip_evidence, tip_confirmation) =
        crate::writer::postgres_writer::PostgresTipEvidence::new(&follower.fixture.nodes);
    let observed_confirmation = tip_confirmation.clone();
    let observe = async {
        while !observed_confirmation.tip_confirmed() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        *node_tip.lock() = *lower_tip;
        while observed_confirmation.tip_confirmed() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        follower.fixture.cancel.cancel();
    };
    let (follow_outcome, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(
            Box::pin(follower.follow(&mut writer, (tip_evidence, tip_confirmation))),
            observe
        )
    })
    .await
    .map_err(|_| eyre::eyre!("the follower kept its tip confirmation"))?;
    // Cancellation can interrupt the replacement the lower tip started.
    match follow_outcome {
        Ok(()) | Err(crate::CanonicalFollowError::Cancelled) => {}
        Err(error) => return Err(error.into()),
    }
    writer.release_lease().await?;
    follower.assert_tip_intact().await
}

/// A fork whose node branch still descends from the settled tip stops on the
/// replacement budget instead, and records no halt.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_records_no_halt_when_discovery_exhausts_its_budget_above_settlement()
-> eyre::Result<()> {
    use zebra_chain::serialization::ZcashSerialize as _;

    let on_settled_tip = block_on([1; 32]).zcash_serialize_to_vec()?;
    let (follower, error) =
        run_with_exhausted_replacement_budget(&on_settled_tip, "budget_above_settlement").await?;
    assert!(
        matches!(
            error.downcast_ref::<crate::CanonicalWriterError>(),
            Some(crate::CanonicalWriterError::Follow(
                crate::CanonicalFollowError::ReplacementBytesExceeded { .. }
            ))
        ),
        "{error:?}"
    );
    assert_eq!(follower.recorded_reorg_halt().await?, None);
    follower.assert_tip_intact().await
}

/// Runs a writer with a one-byte replacement budget against a node whose tip
/// replaces the stored tip at block 3 and that serves `served_block` at every
/// height, and returns the error it stopped with.
async fn run_with_exhausted_replacement_budget(
    served_block: &[u8],
    label: &str,
) -> eyre::Result<(RewoundFollower, eyre::Report)> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let node_tip = BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([8; 32]));
    let mut follower =
        RewoundFollower::start_serving(tip_stub(node_tip), served_block, label).await?;
    follower
        .fixture
        .command_config
        .runtime_config
        .follow
        .max_replacement_bytes = std::num::NonZeroU64::MIN;
    let error = tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(follower.fixture.run(Arc::clone(&follower.activations))),
    )
    .await?
    .err()
    .ok_or_else(|| eyre::eyre!("an exhausted replacement budget must stop the writer"))?;
    Ok((follower, error))
}

/// Tip reads that answer do not end an outage that a later read of the same
/// iteration keeps failing, so repeated checkpoint failures reach failover.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_fails_over_when_checkpoint_reads_keep_failing() -> eyre::Result<()> {
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let (chain, second) = rewind_test_chain()?;
    let [settled_tip, visible_tip, _] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let next = block_on(visible_tip.hash.as_bytes());
    let next_tip = zinder_core::BlockId::new(
        zinder_core::BlockHeight::new(3),
        zinder_core::BlockHash::from_bytes(next.hash().0),
    );
    let primary = JsonRpcTestServer::start([
        tip_stub(next_tip),
        block_stub(&next.zcash_serialize_to_vec()?),
        method("z_gettreestate").reply_with(|_| RpcReply::close()),
    ])?;
    let standby_info = serde_json::json!({"blocks": visible_tip.height.value(), "pruned": false});
    let standby = JsonRpcTestServer::start([
        tip_stub(*visible_tip),
        block_stub(&second),
        method("getblockchaininfo").reply_with(move |_| RpcReply::result(standby_info.clone())),
    ])?;
    let mut fixture = postgres_ingest_fixture(
        None,
        "checkpoint_failover",
        CancellationToken::new(),
        primary,
    )?;
    let nodes = zinder_source::NodeSet::new(
        json_rpc_endpoint(&fixture.server)?,
        [json_rpc_endpoint(&standby)?],
    );
    fixture.nodes = nodes.0.clone();
    let failover =
        crate::NodeFailover::with_evaluated_standbys(nodes, crate::NodeFailoverPolicy::default());
    fixture.node_failover = Some(failover.clone());
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_chain(
        config.clone(),
        reorg,
        &activations,
        &chain[..2],
        *settled_tip,
    )
    .await?;
    let switched = async {
        while failover.active_position() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        fixture.cancel.cancel();
        eyre::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(Box::pin(fixture.run(Arc::clone(&activations))), switched)
    })
    .await
    .map_err(|_| eyre::eyre!("the writer never left the endpoint whose checkpoints fail"))??;
    let checkpoint_reads = fixture.server.requests_for("z_gettreestate")?.len();
    assert!(checkpoint_reads >= 3, "{checkpoint_reads} checkpoint reads");
    assert_successor_can_acquire(config, reorg, &activations, 2).await
}

/// A node that stays not ready is left for a standby although every read it
/// answers succeeds.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_fails_over_when_its_node_stays_not_ready() -> eyre::Result<()> {
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let (chain, second) = rewind_test_chain()?;
    let [settled_tip, visible_tip, _] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let node_at_visible_tip = || {
        let info = serde_json::json!({"blocks": visible_tip.height.value(), "pruned": false});
        JsonRpcTestServer::start([
            tip_stub(*visible_tip),
            block_stub(&second),
            method("getblockchaininfo").reply_with(move |_| RpcReply::result(info.clone())),
        ])
    };
    let standby = node_at_visible_tip()?;
    let mut fixture = postgres_ingest_fixture(
        None,
        "unready_failover",
        CancellationToken::new(),
        node_at_visible_tip()?,
    )?;
    let nodes = zinder_source::NodeSet::new(
        json_rpc_endpoint(&fixture.server)?,
        [json_rpc_endpoint(&standby)?],
    );
    fixture.nodes = nodes.0.clone();
    let failover = crate::NodeFailover::with_an_unready_active_endpoint(
        nodes,
        crate::NodeFailoverPolicy {
            upstream_not_ready_before_switch: Duration::ZERO,
            ..crate::NodeFailoverPolicy::default()
        },
    );
    fixture.node_failover = Some(failover.clone());
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_chain(
        config.clone(),
        reorg,
        &activations,
        &chain[..2],
        *settled_tip,
    )
    .await?;
    let switched = async {
        while failover.active_position() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        fixture.cancel.cancel();
        eyre::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(Box::pin(fixture.run(Arc::clone(&activations))), switched)
    })
    .await
    .map_err(|_| eyre::eyre!("the writer never left the node that stays not ready"))??;
    assert_successor_can_acquire(config, reorg, &activations, 2).await
}

/// The node answers the next block's checkpoint read only after the writer's
/// lease would have expired. The writer keeps its lease while it waits and
/// commits the block under the same fence term.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_keeps_its_lease_through_a_slow_node_request() -> eyre::Result<()> {
    let follower = SlowNodeFollower::start("slow_request").await?;
    let mut writer = follower.open_writer().await?;
    let lease_term = writer.lease_term();
    let answer_late = async {
        follower.checkpoint_read.arrived().await;
        tokio::time::sleep(SlowNodeFollower::SLOW_REQUEST).await;
        follower.checkpoint_read.answer();
    };
    let (follow_outcome, ()) = tokio::time::timeout(SlowNodeFollower::RUN_DEADLINE, async {
        tokio::join!(Box::pin(follower.follow(&mut writer)), answer_late)
    })
    .await
    .map_err(|_| eyre::eyre!("the writer did not commit the block the node held"))?;
    follow_outcome?;
    assert_eq!(writer.event_fence().visible_tip(), follower.next_tip);
    // A renewal succeeds only for the same owner and term on a live lease.
    writer.renew_lease().await?;
    assert_eq!(writer.lease_term(), lease_term);
    writer.release_lease().await?;
    follower.assert_visible_tip(3).await
}

/// A writer whose lease is taken while the node holds a request stops with
/// the lost fence before the node answers, and commits nothing.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_stops_when_its_lease_is_taken_mid_request() -> eyre::Result<()> {
    let follower = SlowNodeFollower::start("taken_lease").await?;
    let mut writer = follower.open_writer().await?;
    let lease_term = writer.lease_term();
    let take_lease = async {
        follower.checkpoint_read.arrived().await;
        // Reopening under the same owner takes the lease with a new term.
        follower.open_writer().await
    };
    // The node answers only after the run, and the read cannot time out
    // within it, so the writer can stop only by renewing during the read.
    let joined = Box::pin(tokio::time::timeout(
        SlowNodeFollower::RUN_DEADLINE,
        async { tokio::join!(Box::pin(follower.follow(&mut writer)), take_lease) },
    ))
    .await;
    follower.checkpoint_read.answer();
    let (follow_outcome, successor) = joined
        .map_err(|_| eyre::eyre!("the writer kept following while the node held its request"))?;
    let successor = successor?;
    assert!(successor.lease_term() > lease_term);
    assert!(
        matches!(
            follow_outcome,
            Err(crate::CanonicalFollowError::PostgresStore(
                zinder_postgres::PostgresStoreError::WriterFenceLost { expected_term, .. }
            )) if expected_term == lease_term
        ),
        "{follow_outcome:?}"
    );
    successor.release_lease().await?;
    follower.assert_visible_tip(2).await
}

/// A store at the second block of [`rewind_test_chain`] and a slow node.
///
/// The node reports the next block and holds each checkpoint read until the
/// test answers it. Every network upgrade activates above these blocks, so
/// their empty checkpoints are valid and the next block can commit.
struct SlowNodeFollower {
    fixture: PostgresIngestFixture,
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: Arc<zinder_core::NetworkUpgradeActivations>,
    next_tip: zinder_core::BlockId,
    checkpoint_read: HeldReply,
}

impl SlowNodeFollower {
    /// Longer than [`SHORT_WRITER_LEASE`].
    const SLOW_REQUEST: Duration = Duration::from_secs(5);
    /// Longer than [`Self::RUN_DEADLINE`], so no read times out in a test.
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
    const RUN_DEADLINE: Duration = Duration::from_secs(20);

    async fn start(label: &str) -> eyre::Result<Self> {
        use zebra_chain::serialization::ZcashSerialize as _;
        use zinder_core::{BlockHash, BlockHeight, BlockId};
        use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

        let (chain, _) = rewind_test_chain()?;
        let [settled_tip, visible_tip, _] = chain.as_slice() else {
            return Err(eyre::eyre!("the test chain has three blocks"));
        };
        let next = block_at_height(visible_tip.hash.as_bytes(), 3)?;
        let next_tip = BlockId::new(BlockHeight::new(3), BlockHash::from_bytes(next.hash().0));
        let checkpoint = empty_checkpoint(next_tip, &next);
        let checkpoint_read = HeldReply::default();
        let held = checkpoint_read.clone();
        let server = JsonRpcTestServer::start([
            tip_stub(next_tip),
            block_stub(&next.zcash_serialize_to_vec()?),
            method("z_gettreestate").reply_with(move |_| {
                held.hold();
                RpcReply::result(checkpoint.clone())
            }),
        ])?;
        let mut fixture = postgres_ingest_fixture(None, label, CancellationToken::new(), server)?;
        let endpoint = super::IngestNodeEndpoint::ZebraJsonRpc(ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            fixture.server.url(),
            zinder_source::NodeAuth::None,
            Self::REQUEST_TIMEOUT,
        )?);
        fixture.nodes = zinder_source::NodeSet::new(endpoint, []).0;
        let activations = pre_upgrade_activations()?;
        let config = fixture_writer_config(&fixture)?;
        let reorg = zinder_store::CanonicalReorgPolicy::new(
            fixture.command_config.runtime_config.reorg_window_blocks,
        )?;
        publish_postgres_ingest_test_chain(
            config.clone(),
            reorg,
            &activations,
            &chain[..2],
            *settled_tip,
        )
        .await?;
        Ok(Self {
            fixture,
            config,
            reorg,
            activations,
            next_tip,
            checkpoint_read,
        })
    }

    /// Opens the store as the fixture's owner with a [`SHORT_WRITER_LEASE`].
    async fn open_writer(&self) -> eyre::Result<zinder_postgres::PostgresCanonicalWriter> {
        let mut config = self.config.clone();
        config.lease_ttl = SHORT_WRITER_LEASE;
        Ok(zinder_postgres::PostgresCanonicalWriter::open_ready(
            config,
            self.activations.network(),
            zinder_store::RawBlobRetention::None,
            self.reorg,
            &self.activations,
        )
        .await?)
    }

    /// Follows the node until `writer` commits the node's tip.
    async fn follow(
        &self,
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
    ) -> Result<(), crate::CanonicalFollowError> {
        let mut follow = super::canonical_writer_config(
            &self.fixture.command_config,
            Arc::clone(&self.activations),
        )
        .follow;
        follow.request_timeout = Self::REQUEST_TIMEOUT;
        follow.target_height = Some(self.next_tip.height);
        let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        let (epoch_tx, epoch_rx) = tokio::sync::watch::channel(writer.visible_epoch());
        let (tip_evidence, tip_confirmation) =
            crate::writer::postgres_writer::PostgresTipEvidence::new(&self.fixture.nodes);
        let freshness_sync = crate::writer::postgres_writer::PostgresFreshnessSync::new(
            writer.writer_freshness_publisher(),
            readiness.clone(),
            epoch_rx,
            tip_confirmation,
        );
        crate::writer::postgres_writer::follow_postgres_writer(
            writer,
            &self.fixture.nodes,
            follow,
            (
                &self.activations,
                &readiness,
                &self.fixture.cancel,
                &epoch_tx,
            ),
            (tip_evidence, freshness_sync),
        )
        .await
    }

    /// Checks that a successor opens the store at `visible_tip_height`, then
    /// drops the store.
    async fn assert_visible_tip(self, visible_tip_height: u32) -> eyre::Result<()> {
        assert_successor_can_acquire(
            self.config,
            self.reorg,
            &self.activations,
            visible_tip_height,
        )
        .await
    }
}

/// A stub node reply that waits until the test answers it.
#[derive(Clone, Default)]
struct HeldReply(Arc<HeldReplyState>);

#[derive(Default)]
struct HeldReplyState {
    arrived: tokio::sync::Notify,
    answered: parking_lot::Mutex<bool>,
    on_answer: parking_lot::Condvar,
}

impl HeldReply {
    /// Blocks the stub's connection thread until [`Self::answer`].
    fn hold(&self) {
        self.0.arrived.notify_one();
        let mut answered = self.0.answered.lock();
        while !*answered {
            self.0.on_answer.wait(&mut answered);
        }
    }

    /// Resolves once a request is held.
    async fn arrived(&self) {
        self.0.arrived.notified().await;
    }

    /// Releases the held request and every later one.
    fn answer(&self) {
        *self.0.answered.lock() = true;
        self.0.on_answer.notify_all();
    }
}

/// Follows a node whose tip is `node_tip_height`, an older block of the store's chain.
///
/// The check passes once the writer reports `upstream_tip_regressed`, a
/// freshly opened reader observes it in `writer_freshness`, and the writer
/// stops cleanly on cancellation with its tip intact and no reorg halt.
async fn check_postgres_follower_reports_regression_on_rewind(
    node_tip_height: u32,
    label: &str,
) -> eyre::Result<()> {
    use zinder_runtime::ReadinessCause;

    let (chain, _) = rewind_test_chain()?;
    let node_tip = *chain
        .iter()
        .find(|block| block.height.value() == node_tip_height)
        .ok_or_else(|| eyre::eyre!("the node tip is not in the test chain"))?;
    let follower = RewoundFollower::start(node_tip, label).await?;
    let reader = follower.open_reader().await?;
    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    let expected = ReadinessCause::UpstreamTipRegressed {
        local_tip_height: 3,
        observed_tip_height: node_tip_height,
    };
    let waiting_on_node = async {
        loop {
            let report = readiness.runtime_readiness().report();
            if report.cause == expected && report.target_height == Some(node_tip_height) {
                let (_, fence) = reader.refresh_snapshot().await?;
                if fence.upstream_tip_regressed.is_some() {
                    follower.fixture.cancel.cancel();
                    return eyre::Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let run_outcome = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(
            Box::pin(
                follower
                    .fixture
                    .run_with_readiness(Arc::clone(&follower.activations), &readiness)
            ),
            waiting_on_node,
        )
    })
    .await;
    let readiness_cause = readiness.runtime_readiness().report().cause;
    run_outcome.map_err(|_| eyre::eyre!("the writer kept reporting {readiness_cause:?}"))??;
    assert_eq!(follower.recorded_reorg_halt().await?, None);
    let (_, fence) = reader.refresh_snapshot().await?;
    assert_eq!(
        fence.upstream_tip_regressed,
        Some(zinder_postgres::PostgresWriterTipRegression {
            local_tip_height: zinder_core::BlockHeight::new(3),
            observed_tip_height: zinder_core::BlockHeight::new(node_tip_height),
        })
    );
    drop(reader);
    follower.assert_tip_intact().await
}

/// A second rewind to a canonical tip at or below settlement updates
/// `observed_tip_height` without parking, survives a writer and reader
/// restart, and clears once the node confirms the stored tip again.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_tracks_second_rewind_below_settlement_across_restarts_and_recovers()
-> eyre::Result<()> {
    let (chain, served_block) = rewind_test_chain()?;
    let [settled_tip, above_settled_tip, stored_tip] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let node_tip = Arc::new(parking_lot::Mutex::new(*above_settled_tip));
    let reported_tip = Arc::clone(&node_tip);
    let tip_reply = zinder_testkit::method("getbestblockheightandhash").reply_with(move |_| {
        let tip = *reported_tip.lock();
        zinder_testkit::RpcReply::result(serde_json::json!({
            "height": tip.height.value(),
            "hash": tip.hash.as_bytes(),
        }))
    });
    let follower =
        RewoundFollower::start_serving(tip_reply, &served_block, "rewind_twice_restart").await?;
    let reader = follower.open_reader().await?;
    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    let driver = async {
        wait_for_pg_regression(&readiness, &reader, 2).await?;
        *node_tip.lock() = *settled_tip;
        wait_for_pg_regression(&readiness, &reader, 1).await?;
        follower.fixture.cancel.cancel();
        eyre::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(
            Box::pin(
                follower
                    .fixture
                    .run_with_readiness(Arc::clone(&follower.activations), &readiness)
            ),
            driver,
        )
    })
    .await??;
    assert_eq!(follower.recorded_reorg_halt().await?, None);
    verify_pg_regression_across_restarts(&follower, &served_block, *settled_tip, *stored_tip)
        .await?;
    drop(reader);
    follower.assert_tip_intact().await
}

async fn wait_for_pg_regression(
    readiness: &ComposedReadiness,
    reader: &zinder_postgres::PostgresCanonicalReader,
    expected_height: u32,
) -> eyre::Result<()> {
    use zinder_runtime::ReadinessCause;

    loop {
        let report = readiness.runtime_readiness().report();
        if matches!(
            report.cause,
            ReadinessCause::UpstreamTipRegressed {
                local_tip_height: 3,
                observed_tip_height,
            } if observed_tip_height == expected_height
        ) && reader
            .refresh_snapshot()
            .await?
            .1
            .upstream_tip_regressed
            .is_some_and(|reg| reg.observed_tip_height.value() == expected_height)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn verify_pg_regression_across_restarts(
    follower: &RewoundFollower,
    served_block: &[u8],
    settled_tip: zinder_core::BlockId,
    stored_tip: zinder_core::BlockId,
) -> eyre::Result<()> {
    use zinder_runtime::ReadinessCause;

    let restarted_reader = follower.open_reader().await?;
    assert_eq!(
        restarted_reader
            .refresh_snapshot()
            .await?
            .1
            .upstream_tip_regressed,
        Some(zinder_postgres::PostgresWriterTipRegression {
            local_tip_height: zinder_core::BlockHeight::new(3),
            observed_tip_height: zinder_core::BlockHeight::new(1),
        })
    );

    let still_low = zinder_testkit::JsonRpcTestServer::start([
        tip_stub(settled_tip),
        block_stub(served_block),
    ])?;
    let restarted_readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &follower.fixture,
        &json_rpc_nodes(&still_low)?,
        &follower.activations,
        &restarted_readiness,
        || async {
            let report = restarted_readiness.runtime_readiness().report();
            Ok(report.cause
                == ReadinessCause::UpstreamTipRegressed {
                    local_tip_height: 3,
                    observed_tip_height: 1,
                }
                && restarted_reader
                    .refresh_snapshot()
                    .await?
                    .1
                    .upstream_tip_regressed
                    .is_some())
        },
    )
    .await?;

    let restored =
        zinder_testkit::JsonRpcTestServer::start([tip_stub(stored_tip), block_stub(served_block)])?;
    let restored_readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &follower.fixture,
        &json_rpc_nodes(&restored)?,
        &follower.activations,
        &restored_readiness,
        || async {
            Ok(restarted_reader
                .refresh_snapshot()
                .await?
                .1
                .upstream_tip_regressed
                .is_none())
        },
    )
    .await
}

/// A writer over a store that holds [`rewind_test_chain`] settled at block 1,
/// following a node that reports a chosen tip and serves block 2.
struct RewoundFollower {
    fixture: PostgresIngestFixture,
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: Arc<zinder_core::NetworkUpgradeActivations>,
}

impl RewoundFollower {
    async fn start(node_tip: zinder_core::BlockId, label: &str) -> eyre::Result<Self> {
        let (_, served_block) = rewind_test_chain()?;
        Self::start_serving(tip_stub(node_tip), &served_block, label).await
    }

    /// Starts a writer whose node serves `served_block` at every height.
    async fn start_serving(
        tip_reply: zinder_testkit::JsonRpcStub,
        served_block: &[u8],
        label: &str,
    ) -> eyre::Result<Self> {
        Self::start_with_activations(
            tip_reply,
            served_block,
            label,
            Arc::new(zinder_testkit::sample_regtest_upgrade_activations()),
        )
        .await
    }

    async fn start_with_activations(
        tip_reply: zinder_testkit::JsonRpcStub,
        served_block: &[u8],
        label: &str,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
    ) -> eyre::Result<Self> {
        let (chain, _) = rewind_test_chain()?;
        let server =
            zinder_testkit::JsonRpcTestServer::start([tip_reply, block_stub(served_block)])?;
        let fixture = postgres_ingest_fixture(None, label, CancellationToken::new(), server)?;
        let config = fixture_writer_config(&fixture)?;
        let reorg = zinder_store::CanonicalReorgPolicy::new(
            fixture.command_config.runtime_config.reorg_window_blocks,
        )?;
        let settled_tip = *chain
            .first()
            .ok_or_else(|| eyre::eyre!("empty test chain"))?;
        publish_postgres_ingest_test_chain(
            config.clone(),
            reorg,
            &activations,
            &chain,
            settled_tip,
        )
        .await?;
        Ok(Self {
            fixture,
            config,
            reorg,
            activations,
        })
    }

    /// Follows the node with `writer` until the fixture is cancelled.
    async fn follow(
        &self,
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
        (tip_evidence, tip_confirmation): (
            crate::writer::postgres_writer::PostgresTipEvidence,
            crate::writer::postgres_writer::PostgresTipConfirmation,
        ),
    ) -> Result<(), crate::CanonicalFollowError> {
        let follow = super::canonical_writer_config(
            &self.fixture.command_config,
            Arc::clone(&self.activations),
        )
        .follow;
        let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        let (epoch_tx, epoch_rx) = tokio::sync::watch::channel(writer.visible_epoch());
        let freshness_sync = crate::writer::postgres_writer::PostgresFreshnessSync::new(
            writer.writer_freshness_publisher(),
            readiness.clone(),
            epoch_rx,
            tip_confirmation,
        );
        crate::writer::postgres_writer::follow_postgres_writer(
            writer,
            &self.fixture.nodes,
            follow,
            (
                &self.activations,
                &readiness,
                &self.fixture.cancel,
                &epoch_tx,
            ),
            (tip_evidence, freshness_sync),
        )
        .await
    }

    fn reader_config(&self) -> zinder_postgres::PostgresReaderConfig {
        zinder_postgres::PostgresReaderConfig::new(
            self.config.pool.clone(),
            Arc::clone(&self.config.blob_store),
            self.activations.network(),
        )
    }

    async fn open_reader(&self) -> eyre::Result<zinder_postgres::PostgresCanonicalReader> {
        let (reader, _, _) =
            zinder_postgres::PostgresCanonicalReader::open(self.reader_config()).await?;
        Ok(reader)
    }

    /// Returns the reorg halt a newly opened reader of the store reports.
    async fn recorded_reorg_halt(
        &self,
    ) -> eyre::Result<Option<zinder_postgres::PostgresWriterReorgHalt>> {
        let (_, _, fence) =
            zinder_postgres::PostgresCanonicalReader::open(self.reader_config()).await?;
        Ok(fence.reorg_window_exceeded)
    }

    /// The halt a node branch that leaves the settled tip at block 1 records:
    /// replacing it reaches depth 3, one block deeper than the window covers.
    fn settled_fork_halt(&self) -> zinder_postgres::PostgresWriterReorgHalt {
        zinder_postgres::PostgresWriterReorgHalt {
            required_depth: 3,
            configured_window_blocks: self.reorg.reorg_window_blocks(),
            covered_depth_blocks: 2,
        }
    }

    /// Checks that a successor writer opens the store at block 3, then drops it.
    async fn assert_tip_intact(self) -> eyre::Result<()> {
        assert_successor_can_acquire(self.config, self.reorg, &self.activations, 3).await
    }
}

/// Returns a three-block chain and the serialized second block.
///
/// The second block is a real block, so the node can serve it and the
/// follower finds its hash in the store. The other two exist only there.
fn rewind_test_chain() -> eyre::Result<(Vec<zinder_core::BlockId>, Vec<u8>)> {
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let second = block_on([1; 32]);
    let chain = vec![
        BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
        BlockId::new(BlockHeight::new(2), BlockHash::from_bytes(second.hash().0)),
        BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32])),
    ];
    Ok((chain, second.zcash_serialize_to_vec()?))
}

/// A decodable block whose parent is `parent`, built from the Regtest genesis block.
fn block_on(parent: [u8; 32]) -> zebra_chain::block::Block {
    let genesis = zebra_chain::block::genesis::regtest_genesis_block();
    let mut header = *genesis.header;
    header.previous_block_hash = zebra_chain::block::Hash(parent);
    zebra_chain::block::Block {
        header: Arc::new(header),
        transactions: genesis.transactions.clone(),
    }
}

/// A block at `height` whose parent is `parent`, made from [`block_on`] by
/// moving its coinbase to `height`.
fn block_at_height(parent: [u8; 32], height: u32) -> eyre::Result<zebra_chain::block::Block> {
    use zebra_chain::{
        block::{Height, merkle::Root},
        serialization::{ZcashDeserializeInto as _, ZcashSerialize as _},
        transparent::Input,
    };

    let mut block = block_on(parent);
    let coinbase = block
        .transactions
        .first()
        .ok_or_else(|| eyre::eyre!("missing coinbase"))?;
    let original = coinbase
        .inputs()
        .first()
        .ok_or_else(|| eyre::eyre!("missing coinbase input"))?
        .zcash_serialize_to_vec()?;
    let replacement = Input::Coinbase {
        height: Height(height),
        data: vec![0],
        sequence: u32::MAX,
    };
    // The only input of a version 1 transaction follows its version and input count.
    let input_bytes = 5..5 + original.len();
    let mut transaction = coinbase.zcash_serialize_to_vec()?;
    if transaction.get(input_bytes.clone()) != Some(original.as_slice()) {
        return Err(eyre::eyre!("the coinbase is not a version 1 transaction"));
    }
    transaction.splice(input_bytes, replacement.zcash_serialize_to_vec()?);
    block.transactions = vec![Arc::new(transaction.as_slice().zcash_deserialize_into()?)];
    let header = Arc::make_mut(&mut block.header);
    header.merkle_root = block.transactions.iter().collect::<Root>();
    Ok(block)
}

/// Answers every `getbestblockheightandhash` with `tip`.
fn tip_stub(tip: zinder_core::BlockId) -> zinder_testkit::JsonRpcStub {
    zinder_testkit::method("getbestblockheightandhash").reply_with(move |_| {
        zinder_testkit::RpcReply::result(serde_json::json!({
            "height": tip.height.value(),
            "hash": tip.hash.as_bytes(),
        }))
    })
}

/// Answers every `getblock` with the serialized `block`.
fn block_stub(block: &[u8]) -> zinder_testkit::JsonRpcStub {
    let block = serde_json::Value::String(hex::encode(block));
    zinder_testkit::method("getblock")
        .reply_with(move |_| zinder_testkit::RpcReply::result(block.clone()))
}

/// A PostgreSQL writer whose node schedules a branch this build cannot
/// decode holds below it and records the hold for readers.
///
/// A writer that starts later, in a new lease term, keeps the hold while its
/// node is unreachable, and a writer whose node no longer schedules the
/// branch clears it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_holds_at_an_undecodable_upgrade_across_lease_terms() -> eyre::Result<()> {
    use zinder_core::{BlockHeight, ConsensusBranchId};
    use zinder_postgres::PostgresWriterUpgradePark;
    use zinder_runtime::ReadinessCause;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let (fixture, config, reader) =
        upgrade_hold_fixture(&activations, upgrade_test_node(&activations, Some(2), 2)?).await?;
    let recorded = Some(PostgresWriterUpgradePark {
        height: BlockHeight::new(2),
        consensus_branch_id: ConsensusBranchId::new(UPGRADE_TEST_BRANCH),
        transaction_version: None,
        tip_unconfirmed: false,
    });
    let stored_park = || async {
        Ok::<_, eyre::Report>(reader.refresh_snapshot().await?.1.upgrade_not_decodable)
    };

    let held = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(&fixture, &fixture.nodes, &activations, &held, || async {
        Ok(stored_park().await?.is_some())
    })
    .await?;
    let report = held.runtime_readiness().report();
    assert!(matches!(
        report.cause,
        ReadinessCause::UpgradeNotDecodable { .. }
    ));
    assert!(report.is_ready, "readers keep serving below the held block");
    assert_eq!(stored_park().await?, recorded);

    let offline = JsonRpcTestServer::start([method("getbestblockheightandhash")
        .reply_with(|_| RpcReply::error("the node is restarting"))])?;
    let restarted = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &fixture,
        &json_rpc_nodes(&offline)?,
        &activations,
        &restarted,
        || async {
            Ok(matches!(
                restarted.runtime_readiness().report().cause,
                ReadinessCause::NodeUnavailable(_)
            ))
        },
    )
    .await?;
    assert_eq!(
        restarted.writer_upgrade_park().map(|park| park.height),
        Some(2),
        "a writer in a new lease term keeps the recorded hold through a node outage"
    );
    assert_eq!(stored_park().await?, recorded);

    let upgraded = upgrade_test_node(&activations, None, 1)?;
    let released = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(
        &fixture,
        &json_rpc_nodes(&upgraded)?,
        &activations,
        &released,
        || async { Ok(stored_park().await?.is_none()) },
    )
    .await?;
    assert_eq!(released.writer_upgrade_park(), None);
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

/// A consensus branch no build knows.
const UPGRADE_TEST_BRANCH: u32 = 0xFFFF_FFF0;

/// A fixture writing against `server`, a published one-block baseline, and
/// a reader of its store.
///
/// The baseline's tip is the genesis hash, because [`upgrade_test_node`]
/// serves the genesis block at every height and the writer compares the
/// block at its tip height with that tip.
async fn upgrade_hold_fixture(
    activations: &zinder_core::NetworkUpgradeActivations,
    server: zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<(
    PostgresIngestFixture,
    zinder_postgres::PostgresWriterConfig,
    zinder_postgres::PostgresCanonicalReader,
)> {
    let network = zinder_core::Network::ZcashRegtest;
    let fixture = postgres_ingest_fixture(None, "upgrade_hold", CancellationToken::new(), server)?;
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_baseline_at(
        config.clone(),
        reorg,
        activations,
        network.genesis_hash(),
    )
    .await?;
    let (reader, _, _) =
        zinder_postgres::PostgresCanonicalReader::open(zinder_postgres::PostgresReaderConfig::new(
            config.pool.clone(),
            Arc::clone(&config.blob_store),
            network,
        ))
        .await?;
    Ok((fixture, config, reader))
}

/// A node whose tip is at `tip_height` and that serves the genesis block at
/// every height, advertising `activations` and, when `unknown_at` is set,
/// [`UPGRADE_TEST_BRANCH`] activating there.
fn upgrade_test_node(
    activations: &zinder_core::NetworkUpgradeActivations,
    unknown_at: Option<u32>,
    tip_height: u32,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    use serde_json::json;
    use zinder_core::{BlockHeight, ConsensusBranchId, Network};
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let advertised = match unknown_at {
        Some(height) => activating(
            activations,
            ConsensusBranchId::new(UPGRADE_TEST_BRANCH),
            BlockHeight::new(height),
        )?,
        None => activations.clone(),
    };
    let tip_hash = if tip_height == 1 {
        Network::ZcashRegtest.genesis_hash().as_bytes()
    } else {
        [7; 32]
    };
    let genesis = hex::encode(zinder_testkit::regtest_genesis_block_bytes()?);
    let blockchain_info = RpcReply::blockchain_info(json!({}), &advertised)?;
    let tip = json!({"height": tip_height, "hash": tip_hash.to_vec()});
    JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        method("getbestblockheightandhash").reply_with(move |_| RpcReply::result(tip.clone())),
        method("getblock")
            .reply_with(move |_| RpcReply::result(serde_json::Value::String(genesis.clone()))),
    ])
}

/// `activations` with `branch_id` activating at `height` after every upgrade
/// at or below it.
fn activating(
    activations: &zinder_core::NetworkUpgradeActivations,
    branch_id: zinder_core::ConsensusBranchId,
    height: zinder_core::BlockHeight,
) -> eyre::Result<zinder_core::NetworkUpgradeActivations> {
    let mut entries = activations.activations().to_vec();
    entries.push(zinder_core::NetworkUpgradeActivation {
        branch_id,
        activation_height: height,
        name: zinder_core::wire::encode_branch_id_hex(branch_id),
    });
    Ok(zinder_core::NetworkUpgradeActivations::new(
        activations.network(),
        entries,
    )?)
}

/// A PostgreSQL writer holds below an undefined post-quantum scheme.
///
/// The block's version 7 transaction locks a post-quantum output under a
/// format and scheme this build does not define, where the node activates
/// NU8, and the writer records the hold for readers.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_holds_below_an_undefined_post_quantum_scheme() -> eyre::Result<()> {
    use zinder_core::{BlockHeight, ConsensusBranchId};
    use zinder_postgres::PostgresWriterUpgradePark;
    use zinder_runtime::ReadinessCause;

    let activations = Arc::new(activating(
        &zinder_testkit::sample_regtest_upgrade_activations(),
        ConsensusBranchId::new(NU8_TEST_BRANCH),
        BlockHeight::new(2),
    )?);
    let (fixture, config, reader) =
        upgrade_hold_fixture(&activations, undefined_scheme_test_node(&activations)?).await?;
    let stored_park = || async {
        Ok::<_, eyre::Report>(reader.refresh_snapshot().await?.1.upgrade_not_decodable)
    };

    let held = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    run_until(&fixture, &fixture.nodes, &activations, &held, || async {
        Ok(stored_park().await?.is_some())
    })
    .await?;
    assert!(matches!(
        held.runtime_readiness().report().cause,
        ReadinessCause::UpgradeNotDecodable { .. }
    ));
    assert_eq!(
        stored_park().await?,
        Some(PostgresWriterUpgradePark {
            height: BlockHeight::new(2),
            consensus_branch_id: ConsensusBranchId::new(NU8_TEST_BRANCH),
            transaction_version: Some(7),
            tip_unconfirmed: false,
        })
    );
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

/// The NU8 consensus branch, which this build decodes.
const NU8_TEST_BRANCH: u32 = 0x42E1_3092;

/// A PostgreSQL writer rechecks a hold that an earlier build recorded on a
/// branch this build decodes. Readers keep refusing until it confirms or
/// replaces the stored tip.
///
/// The store holds a branch past the held height that the node abandoned
/// for one forking there. Kept, the recorded hold would bound every
/// replacement below its height, so the writer would hold forever without
/// reading the node's block. This writer reads that block instead, refuses
/// its undefined post-quantum scheme, and records a hold on it with the
/// visible tip unconfirmed.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_keeps_tip_refusal_while_rechecking_a_decodable_hold() -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId, ConsensusBranchId, Network};
    use zinder_postgres::PostgresWriterUpgradePark;

    let network = Network::ZcashRegtest;
    let activations = Arc::new(activating(
        &zinder_testkit::sample_regtest_upgrade_activations(),
        ConsensusBranchId::new(NU8_TEST_BRANCH),
        BlockHeight::new(3),
    )?);
    let node = abandoning_test_node(&activations)?;
    let fixture =
        postgres_ingest_fixture(None, "recorded_hold", CancellationToken::new(), node.server)?;
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    let settled = BlockId::new(BlockHeight::new(1), network.genesis_hash());
    let chain = [
        settled,
        node.common_parent,
        BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32])),
    ];
    publish_postgres_ingest_test_chain(config.clone(), reorg, &activations, &chain, settled)
        .await?;
    let recorded = PostgresWriterUpgradePark {
        height: BlockHeight::new(3),
        consensus_branch_id: ConsensusBranchId::new(NU8_TEST_BRANCH),
        transaction_version: None,
        tip_unconfirmed: true,
    };
    record_earlier_writer_hold(config.clone(), reorg, &activations, recorded).await?;
    let (reader, _, _) =
        zinder_postgres::PostgresCanonicalReader::open(zinder_postgres::PostgresReaderConfig::new(
            config.pool.clone(),
            Arc::clone(&config.blob_store),
            network,
        ))
        .await?;
    let refused_on_node_branch = Some(PostgresWriterUpgradePark {
        height: BlockHeight::new(3),
        consensus_branch_id: ConsensusBranchId::new(NU8_TEST_BRANCH),
        transaction_version: Some(7),
        tip_unconfirmed: true,
    });

    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    let checked_paused_writer = AtomicBool::new(false);
    run_until(
        &fixture,
        &fixture.nodes,
        &activations,
        &readiness,
        || async {
            if !node.tip_read_started.load(Ordering::Acquire) {
                return Ok(false);
            }
            let (_, status) = reader.refresh_snapshot().await?;
            if !checked_paused_writer.swap(true, Ordering::AcqRel) {
                node.resume_tip_read.send(())?;
                eyre::ensure!(status.lease_active && status.fence.visible_tip() == chain[2]);
                eyre::ensure!(
                    status.upgrade_not_decodable == Some(recorded),
                    "reader lost the durable tip refusal before confirmation"
                );
            }
            Ok(status.upgrade_not_decodable == refused_on_node_branch)
        },
    )
    .await?;
    assert_eq!(
        readiness
            .writer_upgrade_park()
            .and_then(|park| park.transaction_version),
        Some(7)
    );
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

async fn record_earlier_writer_hold(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    hold: zinder_postgres::PostgresWriterUpgradePark,
) -> eyre::Result<()> {
    let config =
        zinder_postgres::PostgresWriterConfig::new(config.pool, config.blob_store, "earlier-build");
    let writer = zinder_postgres::PostgresCanonicalWriter::open_ready(
        config,
        activations.network(),
        zinder_store::RawBlobRetention::None,
        reorg,
        activations,
    )
    .await?;
    writer.record_upgrade_park(hold).await?;
    writer.release_lease().await?;
    Ok(())
}

/// A node whose branch forks above the block at height 2 it shares with the
/// store, and whose tip block at height 3 locks a coin under an undefined
/// post-quantum scheme.
struct AbandoningTestNode {
    server: zinder_testkit::JsonRpcTestServer,
    /// The node's block at height 2, which the store also holds.
    common_parent: zinder_core::BlockId,
    tip_read_started: Arc<AtomicBool>,
    resume_tip_read: mpsc::Sender<()>,
}

fn abandoning_test_node(
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<AbandoningTestNode> {
    use serde_json::{Value, json};
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CommitmentTreeFrontier, Network, ShieldedProtocol,
        wire::encode_rpc_block_hash_hex,
    };
    use zinder_testkit::{JsonRpcTestServer, Nu8RegtestChain, RpcReply, method};

    let genesis_hash = Network::ZcashRegtest.genesis_hash();
    let parent_block = block_on(genesis_hash.as_bytes());
    let common_parent = BlockId::new(
        BlockHeight::new(2),
        BlockHash::from_bytes(parent_block.hash().0),
    );
    let tip_block = block_on(common_parent.hash.as_bytes());
    let mut tip_bytes = tip_block.header.zcash_serialize_to_vec()?;
    tip_bytes.push(1);
    tip_bytes.extend(Nu8RegtestChain::load()?.with_post_quantum_output_pair(0, 2)?);
    let tip = BlockId::new(
        BlockHeight::new(3),
        BlockHash::from_bytes(tip_block.hash().0),
    );
    let genesis = Value::String(hex::encode(zinder_testkit::regtest_genesis_block_bytes()?));
    let parent = Value::String(hex::encode(parent_block.zcash_serialize_to_vec()?));
    let tip_hex = Value::String(hex::encode(tip_bytes));
    let genesis_keys = ["1".to_owned(), encode_rpc_block_hash_hex(genesis_hash)];
    let parent_keys = [
        "2".to_owned(),
        encode_rpc_block_hash_hex(common_parent.hash),
    ];
    let tip_keys = ["3".to_owned(), encode_rpc_block_hash_hex(tip.hash)];
    let tip_read_started = Arc::new(AtomicBool::new(false));
    let notify_tip_read = Arc::clone(&tip_read_started);
    let (resume_tip_read, resumed) = mpsc::channel();
    let wait_once = parking_lot::Mutex::new(Some(resumed));
    let blockchain_info = RpcReply::blockchain_info(json!({}), activations)?;
    let empty_tree = |protocol| {
        let frontier = CommitmentTreeFrontier::empty(protocol);
        json!({"commitments": {
            "finalRoot": hex::encode(frontier.final_root().as_bytes()),
            "finalState": hex::encode(frontier.final_state_bytes()),
        }})
    };
    let tree_state = json!({
        "height": tip.height.value(),
        "hash": encode_rpc_block_hash_hex(tip.hash),
        "time": tip_block.header.time.timestamp(),
        "sapling": empty_tree(ShieldedProtocol::Sapling),
        "orchard": empty_tree(ShieldedProtocol::Orchard),
        "ironwood": {"commitments": {}},
    });
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        tip_stub(tip),
        method("z_gettreestate").reply_with(move |_| RpcReply::result(tree_state.clone())),
        method("getblock").reply_with(move |params| {
            let key = params.get(0).and_then(Value::as_str).unwrap_or_default();
            if tip_keys.iter().any(|known| known == key)
                && let Some(resumed) = wait_once.lock().take()
            {
                notify_tip_read.store(true, Ordering::Release);
                if resumed.recv_timeout(Duration::from_secs(8)).is_err() {
                    return RpcReply::error("fixture did not resume the tip block read");
                }
            }
            RpcReply::result(if genesis_keys.iter().any(|known| known == key) {
                genesis.clone()
            } else if parent_keys.iter().any(|known| known == key) {
                parent.clone()
            } else {
                tip_hex.clone()
            })
        }),
    ])?;
    Ok(AbandoningTestNode {
        server,
        common_parent,
        tip_read_started,
        resume_tip_read,
    })
}

/// A node whose tip block locks a coin under an undefined post-quantum scheme.
///
/// It advertises `activations`, serves the genesis block at height 1, and
/// at its tip at height 2 serves a block on it whose only transaction locks
/// a post-quantum output under format 0, scheme 2, which no build defines.
/// The writer reads the tip's tree state before it decodes the block, so
/// the tree state of empty pools serves.
fn undefined_scheme_test_node(
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    use serde_json::{Value, json};
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CommitmentTreeFrontier, Network, ShieldedProtocol,
        wire::encode_rpc_block_hash_hex,
    };
    use zinder_testkit::{JsonRpcTestServer, Nu8RegtestChain, RpcReply, method};

    let genesis_hash = Network::ZcashRegtest.genesis_hash();
    let held_block = block_on(genesis_hash.as_bytes());
    let mut held_bytes = held_block.header.zcash_serialize_to_vec()?;
    held_bytes.push(1);
    held_bytes.extend(Nu8RegtestChain::load()?.with_post_quantum_output_pair(0, 2)?);
    let tip = BlockId::new(
        BlockHeight::new(2),
        BlockHash::from_bytes(held_block.hash().0),
    );
    let genesis = Value::String(hex::encode(zinder_testkit::regtest_genesis_block_bytes()?));
    let held = Value::String(hex::encode(held_bytes));
    let genesis_keys = ["1".to_owned(), encode_rpc_block_hash_hex(genesis_hash)];
    let blockchain_info = RpcReply::blockchain_info(json!({}), activations)?;
    let empty_tree = |protocol| {
        let frontier = CommitmentTreeFrontier::empty(protocol);
        json!({"commitments": {
            "finalRoot": hex::encode(frontier.final_root().as_bytes()),
            "finalState": hex::encode(frontier.final_state_bytes()),
        }})
    };
    let tree_state = json!({
        "height": tip.height.value(),
        "hash": encode_rpc_block_hash_hex(tip.hash),
        "time": held_block.header.time.timestamp(),
        "sapling": empty_tree(ShieldedProtocol::Sapling),
        "orchard": empty_tree(ShieldedProtocol::Orchard),
        "ironwood": {"commitments": {}},
    });
    JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        tip_stub(tip),
        method("z_gettreestate").reply_with(move |_| RpcReply::result(tree_state.clone())),
        method("getblock").reply_with(move |params| {
            let key = params.get(0).and_then(Value::as_str).unwrap_or_default();
            RpcReply::result(
                if genesis_keys.iter().any(|genesis_key| genesis_key == key) {
                    genesis.clone()
                } else {
                    held.clone()
                },
            )
        }),
    ])
}

/// Runs the fixture's writer against `nodes` until `reached` holds, then
/// stops it.
async fn run_until<Check, Checked>(
    fixture: &PostgresIngestFixture,
    nodes: &zinder_source::NodeSet<super::IngestNodeEndpoint>,
    activations: &Arc<zinder_core::NetworkUpgradeActivations>,
    readiness: &ComposedReadiness,
    reached: Check,
) -> eyre::Result<()>
where
    Check: Fn() -> Checked + Sync,
    Checked: std::future::Future<Output = eyre::Result<bool>> + Send,
{
    let cancel = CancellationToken::new();
    let observe = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let outcome = loop {
            match reached().await {
                Ok(true) => break Ok(()),
                Ok(false) if tokio::time::Instant::now() < deadline => {}
                Ok(false) => {
                    break Err(eyre::eyre!(
                        "the writer never reached the awaited state; readiness {:?}",
                        readiness.runtime_readiness().report().cause
                    ));
                }
                Err(error) => break Err(error),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        cancel.cancel();
        outcome
    };
    let (observed, ran) = tokio::join!(
        observe,
        Box::pin(fixture.run_with(nodes, Arc::clone(activations), (readiness, &cancel))),
    );
    ran?;
    observed
}

async fn check_postgres_ingest_exit(target: Option<u32>) -> eyre::Result<()> {
    let fixture = postgres_ingest_test_context(target)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let fixture_config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_baseline(fixture_config.clone(), reorg, &activations).await?;
    tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(fixture.run(Arc::clone(&activations))),
    )
    .await??;
    assert_eq!(fixture.cancel.is_cancelled(), target.is_none());
    assert_successor_can_acquire(fixture_config, reorg, &activations, 1).await
}

async fn assert_successor_can_acquire(
    fixture_config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    visible_tip_height: u32,
) -> eyre::Result<()> {
    let pool = fixture_config.pool.clone();
    let writer = open_successor_writer(fixture_config, reorg, activations).await?;
    assert_eq!(
        writer.event_fence().visible_tip().height.value(),
        visible_tip_height
    );
    let _mempool = writer.open_mempool_writer().await?;
    writer.release_lease().await?;
    drop_fixture_schema(&pool).await
}

/// Opens the store as a second writer, `fixture-successor`.
async fn open_successor_writer(
    fixture_config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<zinder_postgres::PostgresCanonicalWriter> {
    let successor = zinder_postgres::PostgresWriterConfig::new(
        fixture_config.pool,
        fixture_config.blob_store,
        "fixture-successor",
    );
    Ok(zinder_postgres::PostgresCanonicalWriter::open_ready(
        successor,
        activations.network(),
        zinder_store::RawBlobRetention::None,
        reorg,
        activations,
    )
    .await?)
}

async fn drop_fixture_schema(pool: &zinder_postgres::PostgresPoolConfig) -> eyre::Result<()> {
    let (client, connection) =
        tokio_postgres::connect(pool.database_url.expose_secret(), tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let dropped = zinder_testkit::postgres::drop_test_schema(&client, &pool.schema_name).await;
    driver.abort();
    dropped.map_err(Into::into)
}

/// A removal the node reports while a mempool snapshot loads takes the
/// transaction out of that snapshot and keeps its reason, as the `rocksdb` live
/// index stages it.
///
/// A transaction added again after its removal stays, and a removal of a
/// transaction the store never listed appends nothing.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_snapshot_applies_removals_reported_while_it_loads() -> eyre::Result<()> {
    use zinder_core::MempoolEvictionReason;
    use zinder_store::MempoolEvent;

    let mut harness = PostgresMempoolHarness::start("mempool_removals", None).await?;
    let [expired, mined, added, transient, returned, unknown] =
        [1, 2, 3, 4, 5, 6].map(synthetic_mempool_source_entry);
    let (expired, mined, added, transient) = (expired?, mined?, added?, transient?);
    let (returned, unknown) = (returned?, unknown?);
    let tip = harness.tip;
    harness.source.push_added(expired.clone())?;
    harness.source.push_added(mined.clone())?;
    harness.certify_generation().await?;
    let anchor = harness.latest_sequence().await?;

    harness.source.close_stream();
    harness.wait_for_generation(2).await?;
    for entry in [&mined, &added, &transient, &returned] {
        harness.source.push_added(entry.clone())?;
    }
    let source = &harness.source;
    source.push_invalidated(expired.transaction_id, MempoolEvictionReason::Expired)?;
    source.push_mined(mined.transaction_id, tip.height, tip.hash)?;
    source.push_invalidated(transient.transaction_id, MempoolEvictionReason::LowFee)?;
    source.push_invalidated(returned.transaction_id, MempoolEvictionReason::LowFee)?;
    source.push_added(returned.clone())?;
    source.push_invalidated(unknown.transaction_id, MempoolEvictionReason::Expired)?;
    harness.certify_generation().await?;

    let expected = std::collections::BTreeMap::from([
        (
            expired.transaction_id,
            MempoolEvent::Invalidated {
                transaction_id: expired.transaction_id,
                reason: MempoolEvictionReason::Expired,
            },
        ),
        (
            mined.transaction_id,
            MempoolEvent::Mined {
                transaction_id: mined.transaction_id,
                mined_height: tip.height,
                block_hash: tip.hash,
            },
        ),
        (
            added.transaction_id,
            MempoolEvent::Added {
                entry: crate::build_mempool_entry(added.clone(), harness.epoch)?,
            },
        ),
        (
            returned.transaction_id,
            MempoolEvent::Added {
                entry: crate::build_mempool_entry(returned.clone(), harness.epoch)?,
            },
        ),
    ]);
    let live = std::collections::BTreeSet::from([added.transaction_id, returned.transaction_id]);
    assert_eq!(
        harness.events_after(anchor).await?,
        expected.into_iter().collect::<Vec<_>>()
    );
    assert_eq!(
        harness
            .live_transactions()
            .await?
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        live
    );
    harness.finish().await
}

fn assert_completed_recoveries(
    recorder: &metrics_exporter_prometheus::PrometheusRecorder,
    expected: u64,
) {
    let rendered = recorder.handle().render();
    let count = rendered
        .lines()
        .find_map(|line| line.strip_prefix("zinder_mempool_recovery_duration_seconds_count "))
        .unwrap_or("0");
    assert_eq!(count, expected.to_string(), "{rendered}");
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_recovers_a_missed_removal_after_a_stream_error() -> eyre::Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let mut harness = PostgresMempoolHarness::start("mempool_recovery", None).await?;
    let removed = synthetic_mempool_source_entry(1)?;
    let retained = synthetic_mempool_source_entry(2)?;
    harness.source.push_added(removed.clone())?;
    harness.source.push_added(retained.clone())?;
    harness.certify_generation().await?;
    let anchor = harness.latest_sequence().await?;

    harness
        .source
        .push_error(zinder_source::SourceError::MempoolStreamUnavailable {
            reason: "subscriber fell behind".to_owned(),
        })?;
    harness.wait_for_generation(2).await?;
    harness.source.push_added(retained.clone())?;
    harness.assert_certification_withdrawn().await?;
    harness.certify_generation().await?;
    assert_eq!(
        harness.live_transactions().await?,
        [retained.transaction_id]
    );
    assert_eq!(
        harness.events_after(anchor).await?,
        [(
            removed.transaction_id,
            zinder_store::MempoolEvent::Invalidated {
                transaction_id: removed.transaction_id,
                reason: zinder_core::MempoolEvictionReason::Unknown,
            },
        )]
    );
    assert_completed_recoveries(&recorder, 1);
    harness.finish().await
}

/// A writer lease short enough to lapse within a test, with a one-second
/// renewal cadence.
const SHORT_WRITER_LEASE: Duration = Duration::from_secs(3);

/// The mempool worker renews its lease while its node is down for longer than
/// the lease, keeps the same lease term, and writes again when the node
/// returns.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_worker_keeps_its_lease_through_a_node_outage() -> eyre::Result<()> {
    let mut harness =
        PostgresMempoolHarness::start("mempool_outage", Some(SHORT_WRITER_LEASE)).await?;
    harness.certify_generation().await?;
    let lease = harness.mempool_lease().await?;

    harness.source.set_node_unavailable(true);
    harness.source.close_stream();
    tokio::time::sleep(SHORT_WRITER_LEASE * 2).await;
    assert!(
        harness.source.refused_count() > 1,
        "the worker must keep retrying the unavailable node"
    );
    harness.source.set_node_unavailable(false);
    harness.wait_for_generation(2).await?;
    let certified = harness.certify_generation().await;
    harness.ensure_worker_running().await?;
    certified?;
    let entry = synthetic_mempool_source_entry(1)?;
    harness.source.push_added(entry.clone())?;
    harness.wait_until_live(entry.transaction_id).await?;

    harness.ensure_worker_running().await?;
    assert_eq!(harness.mempool_lease().await?, lease);
    harness.finish().await
}

/// The mempool worker keeps its lease alive while one of its writes waits on
/// the database for longer than the lease.
///
/// Readers keep serving the certified mempool during the wait, and the write
/// commits under the same lease term once the database lets it continue.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_worker_keeps_its_lease_while_a_write_waits() -> eyre::Result<()> {
    let harness = PostgresMempoolHarness::start_with("mempool_slow_write", |config| {
        config.lease_ttl = SHORT_WRITER_LEASE;
    })
    .await?;
    Box::pin(check_lease_kept_while_a_write_waits(harness)).await
}

/// The heartbeat renews the lease on a connection of its own, so a writer
/// pool of one connection, which the waiting write holds, does not starve it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_worker_with_one_pooled_connection_keeps_its_lease_while_a_write_waits()
-> eyre::Result<()> {
    let harness = PostgresMempoolHarness::start_with("mempool_slow_write_one_conn", |config| {
        config.lease_ttl = SHORT_WRITER_LEASE;
        config.pool.max_connections = std::num::NonZeroU16::MIN;
    })
    .await?;
    Box::pin(check_lease_kept_while_a_write_waits(harness)).await
}

async fn check_lease_kept_while_a_write_waits(
    mut harness: PostgresMempoolHarness,
) -> eyre::Result<()> {
    harness.certify_generation().await?;
    let lease = harness.mempool_lease().await?;
    let anchor = harness.latest_sequence().await?;

    let table_lock = harness.lock_mempool_transactions().await?;
    let entry = synthetic_mempool_source_entry(1)?;
    harness.source.push_added(entry.clone())?;
    tokio::time::sleep(SHORT_WRITER_LEASE * 2).await;
    let during_wait = harness.latest_sequence().await;
    drop(table_lock);
    assert_eq!(during_wait?, anchor);

    harness.wait_until_live(entry.transaction_id).await?;
    harness.ensure_worker_running().await?;
    assert_eq!(harness.mempool_lease().await?, lease);
    harness.finish().await
}

/// A mempool write that waits past both the lease and the statement timeout
/// fails without costing the worker its lease.
///
/// The worker withdraws certification, reopens the node's mempool under the
/// same lease term, and writes again.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_worker_keeps_its_lease_when_a_waiting_write_times_out() -> eyre::Result<()>
{
    let mut harness = PostgresMempoolHarness::start_with("mempool_timed_out_write", |config| {
        config.lease_ttl = SHORT_WRITER_LEASE;
        config.pool.statement_timeout = SHORT_WRITER_LEASE * 2;
    })
    .await?;
    harness.certify_generation().await?;
    let lease = harness.mempool_lease().await?;

    let table_lock = harness.lock_mempool_transactions().await?;
    harness
        .source
        .push_added(synthetic_mempool_source_entry(1)?)?;
    tokio::time::sleep(SHORT_WRITER_LEASE * 3).await;
    drop(table_lock);

    let reopened = harness.wait_for_generation(2).await;
    harness.ensure_worker_running().await?;
    reopened?;
    harness.assert_certification_withdrawn().await?;
    let certified = harness.certify_generation().await;
    harness.ensure_worker_running().await?;
    certified?;
    let entry = synthetic_mempool_source_entry(2)?;
    harness.source.push_added(entry.clone())?;
    harness.wait_until_live(entry.transaction_id).await?;
    harness.ensure_worker_running().await?;
    assert_eq!(harness.mempool_lease().await?, lease);
    harness.finish().await
}

/// A worker whose leases pass to another writer stops with a lost fence,
/// even while its node is down.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_worker_stops_when_another_writer_takes_its_lease() -> eyre::Result<()> {
    let mut harness =
        PostgresMempoolHarness::start("mempool_takeover", Some(SHORT_WRITER_LEASE)).await?;
    harness.certify_generation().await?;
    harness.source.set_node_unavailable(true);
    harness.source.close_stream();
    let PostgresMempoolHarness {
        _fixture: fixture,
        config,
        reorg,
        writer,
        reader,
        worker,
        ..
    } = harness;
    writer.release_lease().await?;
    let activations = zinder_testkit::sample_regtest_upgrade_activations();
    let successor = open_successor_writer(config.clone(), reorg, &activations).await?;
    let _successor_mempool = successor.open_mempool_writer().await?;

    let outcome = tokio::time::timeout(SHORT_WRITER_LEASE * 2, worker)
        .await
        .map_err(|_| eyre::eyre!("the worker kept running after another writer took its lease"))?;
    assert!(
        matches!(
            outcome,
            Ok(Err(
                zinder_postgres::PostgresStoreError::WriterFenceLost { .. }
            ))
        ),
        "{outcome:?}"
    );
    successor.release_lease().await?;
    drop((reader, fixture));
    drop_fixture_schema(&config.pool).await
}

/// A node transaction that fails hydration abandons the generation, as in the
/// `rocksdb` live index.
///
/// Malformed bytes and a transaction ID that disagrees with the bytes each
/// fail hydration while the snapshot loads and after it is certified. The
/// worker withdraws certification, persists no event for the transaction, and
/// reopens the node's mempool after the recovery backoff.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_abandons_a_generation_when_a_transaction_fails_hydration()
-> eyre::Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let mut harness = PostgresMempoolHarness::start("mempool_hydration_failure", None).await?;
    let kept = synthetic_mempool_source_entry(1)?;
    let malformed = zinder_source::MempoolSourceEntry {
        transaction_id: zinder_core::TransactionId::from_bytes([0xEF; 32]),
        raw_transaction_bytes: zinder_core::RawTransactionBytes::new(vec![0; 4]),
        ..kept.clone()
    };
    let mismatched = zinder_source::MempoolSourceEntry {
        transaction_id: zinder_core::TransactionId::from_bytes([0xEE; 32]),
        ..synthetic_mempool_source_entry(2)?
    };
    let mut generation = 1;
    for failing in [&malformed, &mismatched] {
        harness.source.push_added(kept.clone())?;
        harness.source.push_added(failing.clone())?;
        harness.source.complete_initial_snapshot(harness.tip)?;
        generation += 1;
        harness.wait_for_generation(generation).await?;
        harness.assert_certification_withdrawn().await?;
    }
    harness.source.push_added(kept.clone())?;
    harness.certify_generation().await?;
    for failing in [&malformed, &mismatched] {
        harness.source.push_added(failing.clone())?;
        generation += 1;
        harness.wait_for_generation(generation).await?;
        harness.assert_certification_withdrawn().await?;
        harness.source.push_added(kept.clone())?;
        harness.certify_generation().await?;
    }

    assert_eq!(
        harness.events_after(0).await?,
        [(
            kept.transaction_id,
            zinder_store::MempoolEvent::Added {
                entry: crate::build_mempool_entry(kept.clone(), harness.epoch)?,
            },
        )]
    );
    assert_eq!(harness.live_transactions().await?, [kept.transaction_id]);
    assert_completed_recoveries(&recorder, 2);
    harness.finish().await
}

/// A pending version 7 transaction's post-quantum outputs and spends reach
/// PostgreSQL lookups, snapshot pages, and the event log after its script
/// ones, as in the `rocksdb` live index.
///
/// Block 125's transaction of the NU8 fixture spends a script coin and a
/// post-quantum coin and creates one of each.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_mempool_serves_pending_post_quantum_outputs_and_spends() -> eyre::Result<()> {
    let chain = zinder_testkit::Nu8RegtestChain::load()?;
    let height = zinder_core::BlockHeight::new(125);
    let oracle = chain
        .oracles(height)
        .get(1)
        .ok_or_else(|| eyre::eyre!("the fixture transaction has no oracle"))?;
    let mut harness = PostgresMempoolHarness::start("mempool_post_quantum", None).await?;
    harness
        .source
        .push_added(zinder_source::MempoolSourceEntry {
            transaction_id: oracle.transaction_id,
            auth_digest: oracle.auth_digest,
            raw_transaction_bytes: zinder_core::RawTransactionBytes::new(
                chain.transaction_bytes(height, 1)?,
            ),
            observed_at_unix_millis: zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        })?;
    harness.certify_generation().await?;

    let expected = (oracle.mempool_outputs(), oracle.mempool_spends());
    let lookup = harness
        .reader
        .transaction_lookup(oracle.transaction_id)
        .await?;
    let zinder_postgres::PostgresMempoolTransactionLookup::Pending {
        entry: looked_up, ..
    } = lookup
    else {
        return Err(eyre::eyre!(
            "the lookup does not find the transaction: {lookup:?}"
        ));
    };
    assert_eq!(transparent_lists(&looked_up)?, expected);
    let page = harness
        .reader
        .snapshot_page(
            None,
            std::num::NonZeroU32::MAX,
            zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
        )
        .await?;
    let [paged] = page.entries.as_slice() else {
        return Err(eyre::eyre!(
            "expected one snapshot entry: {:?}",
            page.entries
        ));
    };
    assert_eq!(transparent_lists(paged)?, expected);
    let events = harness.events_after(0).await?;
    let [(_, zinder_store::MempoolEvent::Added { entry: logged })] = events.as_slice() else {
        return Err(eyre::eyre!("expected one addition: {events:?}"));
    };
    assert_eq!(transparent_lists(logged)?, expected);
    harness.finish().await
}

fn transparent_lists(
    entry: &zinder_core::MempoolEntry,
) -> eyre::Result<(
    Vec<zinder_core::TransparentMempoolOutput>,
    Vec<zinder_core::TransparentMempoolSpend>,
)> {
    let decoded = entry
        .decoded()
        .ok_or_else(|| eyre::eyre!("the entry is opaque"))?;
    Ok((
        decoded.transparent_outputs().to_vec(),
        decoded.transparent_spends().to_vec(),
    ))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_tip_publication_refreshes_a_sleeping_mempool_poll() -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId, TransactionId, UnixTimestampMillis};
    use zinder_postgres::{LiveAppendCommit, PostgresMempoolTransactionLookup};

    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let genesis_tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
    let next_tip = BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32]));
    let (node_tip, observed_tip) = tokio::sync::watch::channel(genesis_tip);
    let server = polling_mempool_node(observed_tip)?;
    let node_url = server.url();
    let fixture =
        postgres_ingest_fixture(None, "wake_mempool_poll", CancellationToken::new(), server)?;
    let activations = zinder_testkit::sample_regtest_upgrade_activations();
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(1)?;
    publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
    let mut writer = open_successor_writer(config.clone(), reorg, &activations).await?;
    let (reader, _, _) =
        zinder_postgres::PostgresCanonicalReader::open(zinder_postgres::PostgresReaderConfig::new(
            config.pool.clone(),
            Arc::clone(&config.blob_store),
            activations.network(),
        ))
        .await?;
    let source = ZebraJsonRpcSource::new(
        activations.network(),
        &node_url,
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?;
    let (nodes, _) = zinder_source::NodeSet::new(source, Vec::new());
    let source = nodes.mempool_source(zinder_source::MempoolSourceAdmissionLimits::default());
    let (ready_signal, mut ready_gate) = crate::mempool_ready_channel();
    let (epochs, watch) = tokio::sync::watch::channel(writer.visible_epoch());
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(crate::writer::postgres_writer::run_postgres_mempool_worker(
        source,
        writer.open_mempool_writer().await?,
        ready_signal,
        watch,
        cancel.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        while ready_gate.certified_source_tip() != Some(genesis_tip) {
            ready_gate.changed().await?;
        }
        Ok::<_, eyre::Report>(())
    })
    .await??;

    node_tip.send_replace(next_tip);
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: test_build_block(next_tip, genesis_tip.hash)?,
                subtree_roots: Vec::new(),
                settled_tip: genesis_tip,
                created_at: UnixTimestampMillis::now(),
            },
            &activations,
        )
        .await?;
    let epoch = writer.visible_epoch();
    epochs.send_replace(epoch);
    let lookup = reader.mempool_reader();
    let answer = tokio::time::timeout(
        Duration::from_secs(1),
        lookup.transaction_lookup(TransactionId::from_bytes([99; 32])),
    )
    .await;
    cancel.cancel();
    worker.await??;
    assert_eq!(
        answer??,
        PostgresMempoolTransactionLookup::Absent {
            chain_epoch_id: epoch.id
        }
    );
    assert_completed_recoveries(&recorder, 0);
    writer.release_lease().await?;
    drop_fixture_schema(&config.pool).await
}

fn polling_mempool_node(
    observed_tip: tokio::sync::watch::Receiver<zinder_core::BlockId>,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    use serde_json::json;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply_with(move |_| {
            let tip = *observed_tip.borrow();
            RpcReply::result(json!({
                "height": tip.height.value(),
                "hash": tip.hash.as_bytes(),
            }))
        }),
        method("getrawmempool").reply_with(|_| RpcReply::result(json!([]))),
    ])
}

/// A PostgreSQL mempool worker following a scripted source at the baseline tip.
struct PostgresMempoolHarness {
    _fixture: PostgresIngestFixture,
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    writer: zinder_postgres::PostgresCanonicalWriter,
    reader: zinder_postgres::PostgresMempoolReader,
    source: zinder_testkit::MockMempoolSourceControl,
    ready_gate: crate::MempoolReadyGate,
    epoch: zinder_core::ChainEpoch,
    tip: zinder_core::BlockId,
    cancel: CancellationToken,
    worker: tokio::task::JoinHandle<Result<(), zinder_postgres::PostgresStoreError>>,
}

impl PostgresMempoolHarness {
    /// Starts a worker whose writer holds leases of `lease_ttl`, or the
    /// default duration.
    async fn start(label: &str, lease_ttl: Option<Duration>) -> eyre::Result<Self> {
        Self::start_with(label, |config| {
            if let Some(lease_ttl) = lease_ttl {
                config.lease_ttl = lease_ttl;
            }
        })
        .await
    }

    /// Starts a worker whose writer uses the fixture settings as `configure`
    /// changes them.
    async fn start_with(
        label: &str,
        configure: impl FnOnce(&mut zinder_postgres::PostgresWriterConfig),
    ) -> eyre::Result<Self> {
        let server = zinder_testkit::JsonRpcTestServer::start([])?;
        let fixture = postgres_ingest_fixture(None, label, CancellationToken::new(), server)?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut config = fixture_writer_config(&fixture)?;
        configure(&mut config);
        let reorg = zinder_store::CanonicalReorgPolicy::new(
            fixture.command_config.runtime_config.reorg_window_blocks,
        )?;
        publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
        let writer = zinder_postgres::PostgresCanonicalWriter::open_ready(
            config.clone(),
            activations.network(),
            zinder_store::RawBlobRetention::None,
            reorg,
            &activations,
        )
        .await?;
        let (reader, _, _) = zinder_postgres::PostgresCanonicalReader::open(
            zinder_postgres::PostgresReaderConfig::new(
                config.pool.clone(),
                Arc::clone(&config.blob_store),
                activations.network(),
            ),
        )
        .await?;
        let epoch = writer.visible_epoch();
        let (source, control) = zinder_testkit::MockMempoolSource::streaming();
        let (ready_signal, ready_gate) = crate::mempool_ready_channel();
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(crate::writer::postgres_writer::run_postgres_mempool_worker(
            Arc::new(source),
            writer.open_mempool_writer().await?,
            ready_signal,
            tokio::sync::watch::channel(epoch).1,
            cancel.clone(),
        ));
        let harness = Self {
            _fixture: fixture,
            config,
            reorg,
            writer,
            reader: reader.mempool_reader(),
            source: control,
            ready_gate,
            epoch,
            tip: zinder_core::BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            cancel,
            worker,
        };
        harness.wait_for_generation(1).await?;
        Ok(harness)
    }

    /// Waits until the worker has opened source generation `generation`.
    async fn wait_for_generation(&self, generation: u32) -> eyre::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.source.open_count() < generation {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| eyre::eyre!("the worker did not open source generation {generation}"))
    }

    /// Completes the open generation's snapshot and waits for its certification.
    async fn certify_generation(&mut self) -> eyre::Result<()> {
        self.source.complete_initial_snapshot(self.tip)?;
        let tip = self.tip;
        let ready_gate = &mut self.ready_gate;
        tokio::time::timeout(Duration::from_secs(5), async {
            while ready_gate.certified_source_tip() != Some(tip) {
                ready_gate.changed().await?;
            }
            Ok::<_, eyre::Report>(())
        })
        .await?
    }

    /// Fails with the worker's outcome if the worker has stopped.
    async fn ensure_worker_running(&mut self) -> eyre::Result<()> {
        if self.worker.is_finished() {
            let outcome = (&mut self.worker).await?;
            return Err(eyre::eyre!("the mempool worker stopped: {outcome:?}"));
        }
        Ok(())
    }

    /// Returns the mempool lease's term and holder.
    async fn mempool_lease(&self) -> eyre::Result<(i64, String)> {
        let pool = &self.config.pool;
        let (client, connection) =
            tokio_postgres::connect(pool.database_url.expose_secret(), tokio_postgres::NoTls)
                .await?;
        let driver = tokio::spawn(connection);
        let row = client
            .query_one(
                &format!(
                    "SELECT writer_term, writer_identity FROM {}.mempool_writer_state WHERE id = 1",
                    pool.schema_name
                ),
                &[],
            )
            .await;
        driver.abort();
        let row = row?;
        Ok((row.try_get(0)?, row.try_get(1)?))
    }

    /// Holds an `EXCLUSIVE` lock on `mempool_tx` until the returned client
    /// drops, so mempool writes wait while plain reads proceed.
    async fn lock_mempool_transactions(&self) -> eyre::Result<HeldTableLock> {
        let pool = &self.config.pool;
        let (client, connection) =
            tokio_postgres::connect(pool.database_url.expose_secret(), tokio_postgres::NoTls)
                .await?;
        let driver = tokio::spawn(connection);
        client
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE {}.mempool_tx IN EXCLUSIVE MODE",
                pool.schema_name
            ))
            .await?;
        Ok(HeldTableLock {
            _client: client,
            driver,
        })
    }

    /// Waits until the store lists `transaction_id` as live.
    async fn wait_until_live(
        &self,
        transaction_id: zinder_core::TransactionId,
    ) -> eyre::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.live_transactions().await?.contains(&transaction_id) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, eyre::Report>(())
        })
        .await
        .map_err(|_| eyre::eyre!("the worker never stored transaction {transaction_id:?}"))?
    }

    /// Checks that neither the worker nor the store certifies a mempool.
    async fn assert_certification_withdrawn(&self) -> eyre::Result<()> {
        assert_eq!(self.ready_gate.certified_source_tip(), None);
        let read = self
            .reader
            .events_after(None, std::num::NonZeroU32::MIN)
            .await;
        assert!(
            matches!(
                read,
                Err(zinder_postgres::PostgresStoreError::MempoolTipCertificationPending)
            ),
            "{read:?}"
        );
        Ok(())
    }

    async fn latest_sequence(&self) -> eyre::Result<u64> {
        Ok(self
            .reader
            .snapshot_page(
                None,
                std::num::NonZeroU32::MIN,
                zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await?
            .latest_sequence)
    }

    /// Events after `sequence`, ordered by transaction.
    async fn events_after(
        &self,
        sequence: u64,
    ) -> eyre::Result<Vec<(zinder_core::TransactionId, zinder_store::MempoolEvent)>> {
        let mut events: Vec<_> = self
            .reader
            .events_after(Some(sequence), std::num::NonZeroU32::MAX)
            .await?
            .events
            .into_iter()
            .map(|envelope| (envelope.event.transaction_id(), envelope.event))
            .collect();
        events.sort_by_key(|(transaction_id, _)| *transaction_id);
        Ok(events)
    }

    async fn live_transactions(&self) -> eyre::Result<Vec<zinder_core::TransactionId>> {
        let page = self
            .reader
            .snapshot_page(
                None,
                std::num::NonZeroU32::MAX,
                zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await?;
        Ok(page
            .entries
            .iter()
            .map(zinder_core::MempoolEntry::transaction_id)
            .collect())
    }

    async fn finish(self) -> eyre::Result<()> {
        self.cancel.cancel();
        self.worker.await??;
        self.writer.release_lease().await?;
        drop(self.reader);
        drop_fixture_schema(&self.config.pool).await
    }
}

/// A table lock that a separate PostgreSQL session holds until this value drops.
struct HeldTableLock {
    _client: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
}

impl Drop for HeldTableLock {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// Builds a parseable version 4 transaction whose identifier `nonce` selects.
fn synthetic_mempool_source_entry(nonce: u32) -> eyre::Result<zinder_source::MempoolSourceEntry> {
    use zebra_chain::{serialization::ZcashDeserializeInto as _, transaction::Transaction};

    let mut raw_bytes = Vec::with_capacity(27);
    raw_bytes.extend_from_slice(&0x8000_0004_u32.to_le_bytes());
    raw_bytes.extend_from_slice(&0x892F_2085_u32.to_le_bytes());
    raw_bytes.extend_from_slice(&[0, 0]);
    raw_bytes.extend_from_slice(&nonce.to_le_bytes());
    raw_bytes.extend_from_slice(&0_u32.to_le_bytes());
    raw_bytes.extend_from_slice(&0_i64.to_le_bytes());
    raw_bytes.extend_from_slice(&[0, 0, 0]);
    let transaction: Transaction = raw_bytes.as_slice().zcash_deserialize_into()?;
    Ok(zinder_source::MempoolSourceEntry {
        transaction_id: zinder_core::TransactionId::from_bytes(transaction.hash().0),
        auth_digest: None,
        raw_transaction_bytes: zinder_core::RawTransactionBytes::new(raw_bytes),
        observed_at_unix_millis: zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
    })
}

struct PostgresIngestFixture {
    command_config: super::IngestCommandConfig,
    nodes: zinder_source::NodeSet<super::IngestNodeEndpoint>,
    node_failover: Option<crate::NodeFailover>,
    cancel: CancellationToken,
    temporary: tempfile::TempDir,
    server: zinder_testkit::JsonRpcTestServer,
}

impl PostgresIngestFixture {
    async fn run(
        &self,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
    ) -> eyre::Result<()> {
        let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        self.run_with_readiness(activations, &readiness).await
    }

    async fn run_with_readiness(
        &self,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
        readiness: &ComposedReadiness,
    ) -> eyre::Result<()> {
        self.run_with(&self.nodes, activations, (readiness, &self.cancel))
            .await
    }

    /// Runs the writer against `nodes` rather than the fixture's own node.
    async fn run_with(
        &self,
        nodes: &zinder_source::NodeSet<super::IngestNodeEndpoint>,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
        (readiness, cancel): (&ComposedReadiness, &CancellationToken),
    ) -> eyre::Result<()> {
        run_fixture_writer(
            &self.command_config,
            nodes,
            activations,
            self.node_failover.clone(),
            (readiness, cancel),
        )
        .await
    }
}

async fn run_fixture_writer(
    command_config: &super::IngestCommandConfig,
    nodes: &zinder_source::NodeSet<super::IngestNodeEndpoint>,
    activations: Arc<zinder_core::NetworkUpgradeActivations>,
    node_failover: Option<crate::NodeFailover>,
    (readiness, cancel): (&ComposedReadiness, &CancellationToken),
) -> eyre::Result<()> {
    use crate::writer::postgres_writer::{PostgresRunParams, run_postgres_ingest};

    let mut writer_config =
        super::canonical_writer_config(command_config, Arc::clone(&activations));
    writer_config.follow.node_failover = node_failover;
    let (outcome, monitor) = Box::pin(run_postgres_ingest(PostgresRunParams {
        command_config,
        nodes,
        activations,
        writer_config,
        readiness,
        cancel,
        endpoint_monitor: None,
        verification: (
            crate::HistoricalWorkGate::new(readiness.clone()),
            crate::CanonicalStoreDamageSignal::default(),
        ),
    }))
    .await;
    outcome?;
    assert!(monitor.is_none());
    Ok(())
}

fn postgres_ingest_test_context(target: Option<u32>) -> eyre::Result<PostgresIngestFixture> {
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let cancel = CancellationToken::new();
    let rpc_cancel = cancel.clone();
    let server =
        JsonRpcTestServer::start([method("getbestblockheightandhash").reply_with(move |_| {
            if target.is_none() {
                rpc_cancel.cancel();
            }
            RpcReply::result(serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}))
        })])?;
    let label = if target.is_some() {
        "target"
    } else {
        "shutdown"
    };
    postgres_ingest_fixture(target, label, cancel, server)
}

fn postgres_ingest_fixture(
    target: Option<u32>,
    label: &str,
    cancel: CancellationToken,
    server: zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<PostgresIngestFixture> {
    let temporary = tempfile::tempdir()?;
    let schema = format!("zpg_ingest_{}_{label}", std::process::id());
    let config = fixture_ingest_config(
        target,
        server.url(),
        schema,
        temporary.path().display().to_string(),
        None,
    )?;
    Ok(PostgresIngestFixture {
        command_config: config,
        nodes: json_rpc_nodes(&server)?,
        node_failover: None,
        cancel,
        temporary,
        server,
    })
}

fn fixture_ingest_config(
    target: Option<u32>,
    node_url: String,
    schema: String,
    store_path: String,
    writer_id: Option<&str>,
) -> eyre::Result<super::IngestCommandConfig> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let env = [
        ("ZINDER_DEPLOYMENT__PRESET", "light-wallet".to_owned()),
        ("ZINDER_NETWORK__NAME", "zcash-regtest".to_owned()),
        ("ZINDER_NODE__JSON_RPC_ADDR", node_url),
        ("ZINDER_STORAGE__ENGINE", "postgres".to_owned()),
        ("ZINDER_STORAGE__POSTGRES__WRITE_URL", url),
        ("ZINDER_STORAGE__POSTGRES__SCHEMA", schema),
        ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable".to_owned()),
        ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs".to_owned()),
        // Fixture checkpoints carry no frontiers, so only the tests that
        // build verifiable rows run the verification pass.
        (
            "ZINDER_INGEST__TREE_STATE_VERIFICATION__ENABLED",
            "false".to_owned(),
        ),
        ("ZINDER_STORAGE__SEGMENT_STORE__PATH", store_path),
    ]
    .map(|(key, setting)| (key.to_owned(), setting));
    Ok(super::config::load_ingest_config_with_env(
        None,
        super::IngestConfigOverrides {
            target_height: target,
            ..Default::default()
        },
        env.into_iter().chain(writer_id.map(|id| {
            (
                "ZINDER_STORAGE__POSTGRES__WRITER_ID".to_owned(),
                id.to_owned(),
            )
        })),
    )?)
}

fn json_rpc_nodes(
    server: &zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<zinder_source::NodeSet<super::IngestNodeEndpoint>> {
    let (nodes, _) = zinder_source::NodeSet::new(json_rpc_endpoint(server)?, []);
    Ok(nodes)
}

fn json_rpc_endpoint(
    server: &zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<super::IngestNodeEndpoint> {
    Ok(super::IngestNodeEndpoint::ZebraJsonRpc(
        ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            zinder_source::NodeAuth::None,
            Duration::from_secs(2),
        )?,
    ))
}

fn fixture_writer_config(
    fixture: &PostgresIngestFixture,
) -> eyre::Result<zinder_postgres::PostgresWriterConfig> {
    use crate::writer::postgres_writer::{
        build_postgres_pool_config, build_writable_segment_blob_store,
    };
    let config = &fixture.command_config;
    let pool = config
        .runtime_config
        .postgres_writer
        .as_ref()
        .ok_or_else(|| eyre::eyre!("missing fixture PostgreSQL settings"))?;
    let segments = config
        .runtime_config
        .segment_store
        .as_ref()
        .ok_or_else(|| eyre::eyre!("missing fixture segment store settings"))?;
    Ok(zinder_postgres::PostgresWriterConfig::new(
        build_postgres_pool_config(pool),
        build_writable_segment_blob_store(segments)?,
        "fixture",
    ))
}

async fn publish_postgres_ingest_test_baseline(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<()> {
    publish_postgres_ingest_test_baseline_at(
        config,
        reorg,
        activations,
        zinder_core::BlockHash::from_bytes([1; 32]),
    )
    .await
}

/// Publishes a one-block baseline whose tip at height 1 has `tip_hash`.
async fn publish_postgres_ingest_test_baseline_at(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    tip_hash: zinder_core::BlockHash,
) -> eyre::Result<()> {
    use zinder_core::{BlockHeight, BlockId};

    let tip = BlockId::new(BlockHeight::new(1), tip_hash);
    publish_postgres_ingest_test_chain(config, reorg, activations, &[tip], tip).await
}

/// Publishes a READY store that holds `chain`, starting at height 1, and
/// settles it through `settled_tip`.
async fn publish_postgres_ingest_test_chain(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    chain: &[zinder_core::BlockId],
    settled_tip: zinder_core::BlockId,
) -> eyre::Result<()> {
    publish_postgres_ingest_test_chain_with(
        config,
        reorg,
        activations,
        (chain, settled_tip),
        |_| zinder_core::CommitmentTreeFrontiers::default(),
    )
    .await
}

/// Publishes a READY store as [`publish_postgres_ingest_test_chain`] does,
/// whose checkpoint at each height carries `frontiers_at` that height.
async fn publish_postgres_ingest_test_chain_with(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    (chain, settled_tip): (&[zinder_core::BlockId], zinder_core::BlockId),
    frontiers_at: impl Fn(zinder_core::BlockHeight) -> zinder_core::CommitmentTreeFrontiers,
) -> eyre::Result<()> {
    use zinder_core::UnixTimestampMillis;
    use zinder_store::{CanonicalStoreBuildPlan, RawBlobRetention};

    let tip = *chain
        .last()
        .ok_or_else(|| eyre::eyre!("empty test chain"))?;
    let mut parent = activations.network().genesis_hash();
    let mut blocks = Vec::with_capacity(chain.len());
    for block_id in chain {
        let mut block = test_build_block(*block_id, parent)?;
        block.tree_state_checkpoint = Some(zinder_core::CommitmentTreeCheckpoint::new(
            *block_id,
            1,
            frontiers_at(block_id.height),
        ));
        blocks.push(block);
        parent = block_id.hash;
    }
    let plan =
        CanonicalStoreBuildPlan::complete(activations, 0, tip, RawBlobRetention::None, reorg)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
    let mut builder =
        zinder_postgres::PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32])
            .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(settled_tip, UnixTimestampMillis::new(1), activations)
        .await?;
    writer.release_lease().await?;
    Ok(())
}

/// An empty block with `block_id` and `parent` and a checkpoint at it.
fn test_build_block(
    block_id: zinder_core::BlockId,
    parent: zinder_core::BlockHash,
) -> eyre::Result<zinder_store::CanonicalBuildBlock> {
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
        SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHeaderArtifact, ChainTipMetadata, CommitmentTreeCheckpoint, CommitmentTreeFrontiers,
        CompactBlock, CompactChainMetadata,
    };

    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            block_id.height,
            block_id.hash,
            parent,
            [0; 32],
            [0; 32],
            1,
            0,
            [0; 32],
            4,
            0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    Ok(zinder_store::CanonicalBuildBlock {
        proof_input: None,
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?,
        facts,
        compact_block: CompactBlock::empty(
            block_id,
            parent,
            1,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        ),
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            block_id,
            1,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
    })
}
