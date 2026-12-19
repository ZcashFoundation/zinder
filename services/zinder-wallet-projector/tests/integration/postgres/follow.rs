use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::time::Duration;

use eyre::{Result, eyre};
use zinder_canonical_facts::CanonicalBlockFacts;
use zinder_core::{
    BlockHeight, BlockId, ChainEpochId, Network, NetworkUpgradeActivations, TransparentInputFact,
    TransparentOutPoint, TransparentOutputFact, UnixTimestampMillis,
};
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalReader, PostgresCanonicalWriter,
    PostgresPoolConfig, PostgresStoreError, PostgresWalletStore, render_wallet_schema_ddl,
};
use zinder_runtime::ReadinessCause;
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
};
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionRowFamily, WalletProjectionSourcePosition,
    WalletTransitionRead,
};
use zinder_wallet_projector::postgres_build::build_postgres_wallet_from_canonical;
use zinder_wallet_projector::postgres_follow::{
    PostgresFollowTransitionKind, PostgresWalletFollowError, PostgresWalletFollowOptions,
    PostgresWalletFollowSession, PostgresWalletFollowStep,
};

use super::{
    CURSOR_AUTH_KEY, ChainFixture, PgBuildTestEnv, assert_pg_matches_oracle_all_families,
    assert_wallet_fence_released, build_block_from_facts, build_blocks_from_facts,
    build_rich_chain_fixture, collect_probe_keys, fixture_regtest_activations, make_block_facts,
    make_tx, p2pkh_script, p2sh_script, run_from_scratch_oracle, txid_tag,
};

fn follow_options(
    env: &PgBuildTestEnv,
    network: Network,
    owner_id: &str,
) -> PostgresWalletFollowOptions {
    let mut opts =
        PostgresWalletFollowOptions::new(env.reader_config(network), env.wallet_pool(), owner_id);
    opts.secondary_catchup_interval = Duration::from_millis(20);
    opts
}

struct FollowLayout {
    total_blocks: u32,
    settled_count: usize,
    segment_blocks: u32,
    reorg_window: u32,
    supported_reorg_depth: u32,
}

async fn setup_baseline_and_wallet(
    slug: &str,
    layout: FollowLayout,
) -> Result<(
    PgBuildTestEnv,
    NetworkUpgradeActivations,
    ChainFixture,
    PostgresCanonicalWriter,
)> {
    let env = PgBuildTestEnv::setup(slug).await?;
    let activations = fixture_regtest_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, layout.total_blocks)?;
    let blocks = build_blocks_from_facts(&fixture.facts, &activations)?;
    let last_hdr = &blocks
        .last()
        .ok_or_else(|| eyre!("empty fixture"))?
        .facts
        .block_header;
    let visible_tip = BlockId::new(last_hdr.height, last_hdr.block_hash);
    let settled_hdr = &blocks[layout.settled_count - 1].facts.block_header;
    let settled_tip = BlockId::new(settled_hdr.height, settled_hdr.block_hash);

    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        visible_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(layout.reorg_window)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config(layout.segment_blocks),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;

    let opts = env.build_options(network, layout.supported_reorg_depth, 4)?;
    let _outcome = Box::pin(build_postgres_wallet_from_canonical(opts)).await?;
    Ok((env, activations, fixture, writer))
}

pub(super) fn block_id_of(facts: &CanonicalBlockFacts) -> BlockId {
    BlockId::new(facts.block_header.height, facts.block_header.block_hash)
}

pub(super) async fn append_canonical_block(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    facts: &CanonicalBlockFacts,
    settled_tip: BlockId,
) -> Result<(ChainEpochId, u64)> {
    let h = facts.block_header.height.value();
    let fence = writer
        .commit_live_append(
            LiveAppendCommit {
                block: build_block_from_facts(facts.clone(), activations)?,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_000_000 + u64::from(h) * 100),
            },
            activations,
        )
        .await?;
    Ok((fence.chain_epoch_id(), fence.chain_event_sequence()))
}

pub(super) struct ForkReplacementBundle {
    pub(super) facts: Vec<CanonicalBlockFacts>,
    pub(super) build_blocks: Vec<(
        CanonicalBuildBlock,
        Vec<zinder_store::CanonicalBuildSubtreeRoot>,
    )>,
    fixture: ChainFixture,
}

pub(super) fn build_fork_replacement_blocks(
    activations: &NetworkUpgradeActivations,
    common_ancestor: BlockId,
    end_height: u32,
    tag_offset: u8,
) -> Result<ForkReplacementBundle> {
    let mut parent = common_ancestor.hash;
    let mut facts_vec = Vec::new();
    let mut build_vec = Vec::new();
    let mut all_outpoints = Vec::new();
    let mut all_addr_outpoints = Vec::new();
    let mut all_addr_txs = Vec::new();
    let lock_a = TransparentOutputFact::script(0, 1, p2pkh_script(0x11)).lock_hash();
    let lock_b = TransparentOutputFact::script(0, 1, p2sh_script(0x22)).lock_hash();
    let lock_c = TransparentOutputFact::script(0, 1, p2pkh_script(0x44)).lock_hash();

    for h in (common_ancestor.height.value() + 1)..=end_height {
        let bh = BlockHeight::new(h);
        let cb_txid = txid_tag(h, 0xc0_u8.wrapping_add(tag_offset));
        let op_a = TransparentOutPoint::new(cb_txid, 0);
        let op_c = TransparentOutPoint::new(cb_txid, 1);
        all_outpoints.push(zinder_wallet_projection::WalletOutpointKey::new(op_a));
        all_outpoints.push(zinder_wallet_projection::WalletOutpointKey::new(op_c));
        all_addr_outpoints.push(
            zinder_wallet_projection::WalletAddressUnspentOutputKey::from_parts(lock_a, bh, op_a),
        );
        all_addr_outpoints.push(
            zinder_wallet_projection::WalletAddressUnspentOutputKey::from_parts(lock_c, bh, op_c),
        );
        all_addr_txs.push(zinder_wallet_projection::WalletAddressTransactionKey::new(
            lock_a, bh, 0,
        ));
        all_addr_txs.push(zinder_wallet_projection::WalletAddressTransactionKey::new(
            lock_c, bh, 0,
        ));

        let cb = make_tx(
            cb_txid,
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            Vec::new(),
            vec![
                TransparentOutputFact::script(0, 900 + u64::from(h), p2pkh_script(0x11)),
                TransparentOutputFact::script(1, 450, p2pkh_script(0x44)),
            ],
        );
        let height_tag = u8::try_from(h & 0xff)?;
        let facts = make_block_facts(h, parent, height_tag ^ tag_offset, vec![cb]);
        parent = facts.block_header.block_hash;
        let build_blk = build_block_from_facts(facts.clone(), activations)?;
        facts_vec.push(facts);
        build_vec.push((build_blk, Vec::new()));
    }

    let extra_fixture = ChainFixture {
        facts: facts_vec.clone(),
        all_outpoints,
        all_addr_outpoints,
        all_addr_txs,
        all_locks: vec![lock_a, lock_b, lock_c],
    };
    Ok(ForkReplacementBundle {
        facts: facts_vec,
        build_blocks: build_vec,
        fixture: extra_fixture,
    })
}

fn merge_probe_keys(
    base: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
    extra: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
) -> BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>> {
    let mut merged = base;
    for (family, keys) in extra {
        merged.entry(family).or_default().extend(keys);
    }
    merged
}

async fn assert_matches_fresh_cold_build(
    env: &PgBuildTestEnv,
    (network, supported_reorg_depth): (Network, u32),
    followed_store: &PostgresWalletStore,
    probe_keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
    slug: &str,
) -> Result<()> {
    let ref_schema = format!("{}_ref_{slug}", env.wallet_schema);
    zinder_testkit::postgres::drop_test_schema(&env.client, &ref_schema).await?;
    let ddl = render_wallet_schema_ddl(&ref_schema, &env.canonical_schema, Network::ZcashRegtest)?;
    env.client.batch_execute(&ddl).await?;

    let mut ref_opts = env.build_options(network, supported_reorg_depth, 4)?;
    ref_opts.wallet_pool =
        PostgresPoolConfig::new(secrecy::SecretString::from(env.url.clone()), &ref_schema);
    ref_opts.writer_owner_id = format!("ref-build-{slug}");
    let ref_outcome = Box::pin(build_postgres_wallet_from_canonical(ref_opts)).await?;

    let followed_snap = followed_store.snapshot().clone();
    let ref_snap = ref_outcome.store.snapshot().clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        assert_eq!(followed_snap.ready_evidence()?, ref_snap.ready_evidence()?);
        assert_eq!(
            followed_snap.reorg_undo_logical_bytes()?,
            ref_snap.reorg_undo_logical_bytes()?
        );
        for (family, family_keys) in probe_keys {
            for key in family_keys {
                let actual = followed_snap.read_encoded(family, &key)?;
                let expected = ref_snap.read_encoded(family, &key)?;
                assert_eq!(
                    actual,
                    expected,
                    "followed vs rebuild mismatch in {family:?} for key {}",
                    hex::encode(&key)
                );
            }
        }
        Ok(())
    })
    .await??;

    zinder_testkit::postgres::drop_test_schema(&env.client, &ref_schema).await?;
    Ok(())
}

async fn drive_run_until_height(
    mut session: PostgresWalletFollowSession,
    target_height: u32,
) -> Result<PostgresWalletFollowSession> {
    let readiness = session.readiness().clone();
    let cancel = session.cancel_token().clone();
    let run_handle = tokio::spawn(async move {
        let outcome = session.run().await;
        (session, outcome)
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let report = readiness.report();
            if report.current_height == Some(target_height) && report.is_ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    cancel.cancel();
    let (session, outcome) = run_handle.await?;
    outcome?;
    Ok(session)
}

async fn assert_append_steps_match_oracle(
    session: &mut PostgresWalletFollowSession,
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    full_fixture: &ChainFixture,
    range: std::ops::Range<usize>,
) -> Result<()> {
    let network = activations.network();
    let mut expected_gen = session.writer_generation();
    for idx in range {
        let facts = &full_fixture.facts[idx];
        let settled_tip = block_id_of(&full_fixture.facts[idx - 4]);
        let (epoch_id, event_seq) =
            append_canonical_block(writer, activations, facts, settled_tip).await?;
        let step = session.step().await?;
        expected_gen += 1;
        assert!(matches!(
            step,
            PostgresWalletFollowStep::Applied {
                transition_kind: PostgresFollowTransitionKind::Append,
                writer_generation,
                ..
            } if writer_generation == expected_gen
        ));
        assert!(session.readiness_snapshot().is_ready);
        assert_eq!(
            session.readiness_snapshot().current_height,
            Some(facts.block_header.height.value())
        );
        let oracle = run_from_scratch_oracle(
            network,
            &full_fixture.facts[..=idx],
            settled_tip,
            (epoch_id, event_seq, 16),
        )?;
        let probe_keys =
            collect_probe_keys(full_fixture, &oracle, facts.block_header.height.value());
        assert_pg_matches_oracle_all_families(session.wallet_store(), &oracle, probe_keys).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follow_append_steps_match_from_scratch_rebuild_and_oracle() -> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "fapp",
        FollowLayout {
            total_blocks: 8,
            settled_count: 4,
            segment_blocks: 2,
            reorg_window: 4,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let full_fixture = build_rich_chain_fixture(network, 14)?;

    let mut session =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-append")).await?;
    assert!(session.readiness_snapshot().is_ready);
    assert_eq!(session.readiness_snapshot().current_height, Some(8));
    assert!(matches!(
        session.step().await?,
        PostgresWalletFollowStep::CaughtUp { .. }
    ));

    assert_append_steps_match_oracle(
        &mut session,
        &mut writer,
        &activations,
        &full_fixture,
        8..12,
    )
    .await?;

    for facts in full_fixture.facts.iter().take(14).skip(12) {
        let settled_idx = usize::try_from(facts.block_header.height.value() - 5)?;
        let settled_tip = block_id_of(&full_fixture.facts[settled_idx]);
        let _ = append_canonical_block(&mut writer, &activations, facts, settled_tip).await?;
    }
    let session = drive_run_until_height(session, 14).await?;

    let final_oracle = run_from_scratch_oracle(
        network,
        &full_fixture.facts,
        block_id_of(&full_fixture.facts[9]),
        (ChainEpochId::new(7), 7, 16),
    )?;
    let final_keys = collect_probe_keys(&full_fixture, &final_oracle, 14);
    assert_pg_matches_oracle_all_families(
        session.wallet_store(),
        &final_oracle,
        final_keys.clone(),
    )
    .await?;
    Box::pin(assert_matches_fresh_cold_build(
        &env,
        (network, 16),
        session.wallet_store(),
        final_keys,
        "fapp",
    ))
    .await?;

    session.close().await?;
    writer.release_lease().await?;
    assert_wallet_fence_released(&env).await?;
    env.cleanup().await
}

struct ReorgCaseSpec<'a> {
    replace_height: u32,
    end_height: u32,
    tag_offset: u8,
    expected_reverted: u32,
    expected_replayed: u32,
    settled_6: BlockId,
    epoch_num: u64,
    slug: &'a str,
}

async fn apply_and_verify_reorg_case(
    env: &PgBuildTestEnv,
    (session, writer, activations): (
        &mut PostgresWalletFollowSession,
        &mut PostgresCanonicalWriter,
        &NetworkUpgradeActivations,
    ),
    base_facts: &[CanonicalBlockFacts],
    spec: ReorgCaseSpec<'_>,
    existing_keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
) -> Result<(
    Vec<CanonicalBlockFacts>,
    BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
)> {
    let network = activations.network();
    let prefix_len = usize::try_from(spec.replace_height - 1)?;
    let common_ancestor = block_id_of(&base_facts[prefix_len - 1]);
    let fork = build_fork_replacement_blocks(
        activations,
        common_ancestor,
        spec.end_height,
        spec.tag_offset,
    )?;
    writer
        .commit_live_replacement(
            BlockHeight::new(spec.replace_height),
            fork.build_blocks,
            activations,
            UnixTimestampMillis::new(1_700_000_000_000 + spec.epoch_num * 1_000),
        )
        .await?;

    let reorg_step = session.step().await?;
    assert!(matches!(
        reorg_step,
        PostgresWalletFollowStep::Applied {
            transition_kind: PostgresFollowTransitionKind::Reorg {
                reverted_blocks,
                replayed_blocks,
            },
            ..
        } if reverted_blocks == spec.expected_reverted && replayed_blocks == spec.expected_replayed
    ));

    let mut winning_facts = base_facts[..prefix_len].to_vec();
    winning_facts.extend(fork.facts);
    let oracle = run_from_scratch_oracle(
        network,
        &winning_facts,
        spec.settled_6,
        (ChainEpochId::new(spec.epoch_num), spec.epoch_num, 16),
    )?;
    let probe_keys = merge_probe_keys(
        existing_keys,
        collect_probe_keys(&fork.fixture, &oracle, spec.end_height),
    );
    assert_pg_matches_oracle_all_families(session.wallet_store(), &oracle, probe_keys.clone())
        .await?;
    Box::pin(assert_matches_fresh_cold_build(
        env,
        (network, 16),
        session.wallet_store(),
        probe_keys.clone(),
        spec.slug,
    ))
    .await?;
    Ok((winning_facts, probe_keys))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follow_reorg_rolls_back_and_replays_winning_branch() -> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "freorg",
        FollowLayout {
            total_blocks: 10,
            settled_count: 6,
            segment_blocks: 2,
            reorg_window: 10,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let branch_a = build_rich_chain_fixture(network, 12)?;
    let settled_6 = block_id_of(&branch_a.facts[5]);

    let mut session =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-reorg")).await?;
    for facts in branch_a.facts.iter().take(12).skip(10) {
        let _ = append_canonical_block(&mut writer, &activations, facts, settled_6).await?;
        let step = session.step().await?;
        assert!(matches!(
            step,
            PostgresWalletFollowStep::Applied {
                transition_kind: PostgresFollowTransitionKind::Append,
                ..
            }
        ));
    }

    let initial_oracle = run_from_scratch_oracle(
        network,
        &branch_a.facts,
        settled_6,
        (ChainEpochId::new(3), 3, 16),
    )?;
    let base_keys = collect_probe_keys(&branch_a, &initial_oracle, 13);

    let (winning_facts, probe_keys) = apply_and_verify_reorg_case(
        &env,
        (&mut session, &mut writer, &activations),
        &branch_a.facts,
        ReorgCaseSpec {
            replace_height: 9,
            end_height: 13,
            tag_offset: 0x05,
            expected_reverted: 4,
            expected_replayed: 5,
            settled_6,
            epoch_num: 4,
            slug: "r1",
        },
        base_keys,
    )
    .await?;

    // Collapsed reorg: append 14_B, then replace 13'..=14_B with 13''..=14_C before follower steps.
    let tip_13b = block_id_of(&winning_facts[12]);
    let extra_14b = make_block_facts(14, tip_13b.hash, 0x77, Vec::new());
    let _ = append_canonical_block(&mut writer, &activations, &extra_14b, settled_6).await?;

    let _ = apply_and_verify_reorg_case(
        &env,
        (&mut session, &mut writer, &activations),
        &winning_facts,
        ReorgCaseSpec {
            replace_height: 13,
            end_height: 14,
            tag_offset: 0x09,
            expected_reverted: 1,
            expected_replayed: 2,
            settled_6,
            epoch_num: 6,
            slug: "r2",
        },
        probe_keys,
    )
    .await?;

    session.close().await?;
    writer.release_lease().await?;
    env.cleanup().await
}

async fn assert_settled_boundary_state(
    env: &PgBuildTestEnv,
    store: &PostgresWalletStore,
    settled_max: u32,
    live_heights: std::ops::RangeInclusive<u32>,
) -> Result<()> {
    let store_snap = store.snapshot().clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        for h in 1..=settled_max {
            assert!(store_snap.read_reorg_undo(BlockHeight::new(h))?.is_none());
        }
        for h in live_heights {
            assert!(store_snap.read_reorg_undo(BlockHeight::new(h))?.is_some());
        }
        Ok(())
    })
    .await??;

    let live_le_settled: i64 = env
        .client
        .query_typed_one(
            &format!(
                "SELECT COUNT(*) FROM {}.live_block WHERE displaced = FALSE AND height <= $1",
                env.wallet_schema
            ),
            &[(&i64::from(settled_max), tokio_postgres::types::Type::INT8)],
        )
        .await?
        .get(0);
    assert_eq!(live_le_settled, 0);

    let settled_hash_count: i64 = env
        .client
        .query_typed_one(
            &format!(
                "SELECT COUNT(*) FROM {}.settled_block_hash WHERE height <= $1",
                env.wallet_schema
            ),
            &[(&i64::from(settled_max), tokio_postgres::types::Type::INT8)],
        )
        .await?
        .get(0);
    assert_eq!(settled_hash_count, i64::from(settled_max));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follow_settlement_prunes_undo_and_populates_settled_tables() -> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "fsettle",
        FollowLayout {
            total_blocks: 8,
            settled_count: 4,
            segment_blocks: 2,
            reorg_window: 4,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 10)?;

    let mut opts = follow_options(&env, network, "follower-settle");
    opts.displaced_block_grace_period = Some(Duration::ZERO);
    let mut session = PostgresWalletFollowSession::open(opts).await?;
    assert_eq!(session.ready_evidence()?.row_counts.reorg_undo_count, 4);

    let _ = append_canonical_block(
        &mut writer,
        &activations,
        &fixture.facts[8],
        block_id_of(&fixture.facts[5]),
    )
    .await?;
    let _ = session.step().await?;
    assert_eq!(
        session.ready_evidence()?.settled_tip,
        block_id_of(&fixture.facts[5])
    );
    assert_eq!(session.ready_evidence()?.row_counts.reorg_undo_count, 3);

    let (epoch_id, event_seq) = append_canonical_block(
        &mut writer,
        &activations,
        &fixture.facts[9],
        block_id_of(&fixture.facts[7]),
    )
    .await?;
    let _ = session.step().await?;
    assert_eq!(
        session.ready_evidence()?.settled_tip,
        block_id_of(&fixture.facts[7])
    );
    assert_eq!(session.ready_evidence()?.row_counts.reorg_undo_count, 2);

    assert_settled_boundary_state(&env, session.wallet_store(), 8, 9..=10).await?;

    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[7]),
        (epoch_id, event_seq, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 10);
    assert_pg_matches_oracle_all_families(session.wallet_store(), &oracle, probe_keys.clone())
        .await?;
    Box::pin(assert_matches_fresh_cold_build(
        &env,
        (network, 16),
        session.wallet_store(),
        probe_keys,
        "settle",
    ))
    .await?;

    session.close().await?;
    writer.release_lease().await?;
    env.cleanup().await
}

async fn assert_logical_byte_park_unchanged(env: &PgBuildTestEnv, network: Network) -> Result<u64> {
    let mut tight_opts = follow_options(env, network, "follower-park");
    tight_opts.max_transition_logical_bytes =
        NonZeroU64::new(512).ok_or_else(|| eyre!("non-zero"))?;
    let mut tight_session = PostgresWalletFollowSession::open(tight_opts).await?;
    let initial_gen = tight_session.writer_generation();
    let park_step = tight_session.step().await?;
    assert!(matches!(
        park_step,
        PostgresWalletFollowStep::ParkedLogicalByteLimit { .. }
    ));
    assert_eq!(tight_session.writer_generation(), initial_gen);
    assert!(matches!(
        tight_session.readiness_snapshot().cause,
        ReadinessCause::WalletTransitionLimitExceeded { .. }
    ));
    tight_session.close().await?;
    Ok(initial_gen)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follow_parks_on_retention_expiry_and_logical_byte_limit() -> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "fret",
        FollowLayout {
            total_blocks: 6,
            settled_count: 4,
            segment_blocks: 2,
            reorg_window: 8,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 9)?;

    for facts in fixture.facts.iter().take(9).skip(6) {
        let _ = append_canonical_block(
            &mut writer,
            &activations,
            facts,
            block_id_of(&fixture.facts[3]),
        )
        .await?;
    }
    let initial_gen = assert_logical_byte_park_unchanged(&env, network).await?;

    // Prune below event 3 (leaving wallet at event 1), and assert WalletRebuildRequired.
    writer.prune_events_before(3).await?;

    let mut session =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-ret")).await?;
    let err = session
        .step()
        .await
        .err()
        .ok_or_else(|| eyre!("expected WalletRebuildRequired"))?;
    assert!(matches!(
        err,
        PostgresWalletFollowError::WalletRebuildRequired {
            wallet_event_sequence: 1,
            oldest_retained_event_sequence: 3,
        }
    ));
    assert!(!session.readiness_snapshot().is_ready);
    assert_eq!(session.ready_evidence()?.source_position.event_sequence, 1);
    assert_eq!(session.writer_generation(), initial_gen);

    let run_err = session
        .run()
        .await
        .err()
        .ok_or_else(|| eyre!("expected run() to fail with WalletRebuildRequired"))?;
    assert!(matches!(
        run_err,
        PostgresWalletFollowError::WalletRebuildRequired {
            wallet_event_sequence: 1,
            oldest_retained_event_sequence: 3,
        }
    ));
    assert_eq!(session.writer_generation(), initial_gen);

    session.close().await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follow_stops_when_another_owner_claims_writer_fence() -> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "ffence",
        FollowLayout {
            total_blocks: 6,
            settled_count: 4,
            segment_blocks: 2,
            reorg_window: 8,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 8)?;

    let mut session =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-1")).await?;
    let _ = append_canonical_block(
        &mut writer,
        &activations,
        &fixture.facts[6],
        block_id_of(&fixture.facts[3]),
    )
    .await?;
    let applied = session.step().await?;
    assert!(matches!(applied, PostgresWalletFollowStep::Applied { .. }));
    let gen_at_7 = session.writer_generation();

    // Expire and preempt the fence from another owner.
    env.client
        .execute_typed(
            &format!(
                "UPDATE {}.wallet_writer_fence SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = 1",
                env.wallet_schema
            ),
            &[],
        )
        .await?;
    let preempted = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "preemptor-2",
        Duration::from_secs(30),
    )
    .await?;

    let _ = append_canonical_block(
        &mut writer,
        &activations,
        &fixture.facts[7],
        block_id_of(&fixture.facts[3]),
    )
    .await?;
    let err = session
        .step()
        .await
        .err()
        .ok_or_else(|| eyre!("expected WriterFenceLost"))?;
    assert!(matches!(
        err,
        PostgresWalletFollowError::WalletStore {
            source: PostgresStoreError::WriterFenceLost { .. }
        }
    ));
    assert!(!session.readiness_snapshot().is_ready);
    assert_eq!(
        session.ready_evidence()?.source_position.tip,
        block_id_of(&fixture.facts[6])
    );
    assert_eq!(session.writer_generation(), gen_at_7);

    drop(session);
    PostgresWalletStore::release_writer_fence(&env.wallet_pool(), &preempted).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follow_restart_resumes_from_last_ready_generation() -> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "frestart",
        FollowLayout {
            total_blocks: 6,
            settled_count: 4,
            segment_blocks: 2,
            reorg_window: 8,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 10)?;

    let mut last_epoch = (ChainEpochId::new(1), 1_u64);
    for idx in 6..10 {
        let settled_tip = block_id_of(&fixture.facts[idx - 3]);
        last_epoch =
            append_canonical_block(&mut writer, &activations, &fixture.facts[idx], settled_tip)
                .await?;
    }

    let mut session_1 =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-restart"))
            .await?;
    let step_1 = session_1.step().await?;
    assert!(matches!(
        step_1,
        PostgresWalletFollowStep::Applied {
            transition_kind: PostgresFollowTransitionKind::Append,
            ..
        }
    ));
    let gen_after_1 = session_1.writer_generation();
    let tip_after_1 = session_1.ready_evidence()?.source_position.tip;
    assert_eq!(tip_after_1, block_id_of(&fixture.facts[6]));
    // Simulate process crash between transitions by dropping without close().
    drop(session_1);

    let mut session_2 =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-restart"))
            .await?;
    assert_eq!(session_2.writer_generation(), gen_after_1);
    assert_eq!(session_2.ready_evidence()?.source_position.tip, tip_after_1);

    loop {
        let step = session_2.step().await?;
        if matches!(step, PostgresWalletFollowStep::CaughtUp { .. }) {
            break;
        }
        if !matches!(
            step,
            PostgresWalletFollowStep::Applied { .. } | PostgresWalletFollowStep::Reconverge
        ) {
            return Err(eyre!(
                "unexpected follow step during restart catchup: {step:?}"
            ));
        }
    }

    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[6]),
        (last_epoch.0, last_epoch.1, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 10);
    assert_pg_matches_oracle_all_families(session_2.wallet_store(), &oracle, probe_keys.clone())
        .await?;
    Box::pin(assert_matches_fresh_cold_build(
        &env,
        (network, 16),
        session_2.wallet_store(),
        probe_keys,
        "restart",
    ))
    .await?;

    session_2.close().await?;
    writer.release_lease().await?;
    env.cleanup().await
}

fn canonical_identity_from_snapshot(
    snap: &zinder_postgres::PostgresCanonicalSnapshot,
) -> WalletCanonicalSourceIdentity {
    let fence = snap.event_fence();
    let epoch = snap.chain_epoch();
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            fence.chain_epoch_id(),
            fence.visible_tip(),
            fence.chain_event_sequence(),
        ),
        fence.sequence_digest(),
        BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
    )
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_wallet_ready_and_follow_pair_with_snapshot_at_epoch_on_unsealed_tail()
-> Result<()> {
    let (env, activations, _, mut writer) = Box::pin(setup_baseline_and_wallet(
        "fpair",
        FollowLayout {
            total_blocks: 5,
            settled_count: 3,
            segment_blocks: 2,
            reorg_window: 8,
            supported_reorg_depth: 16,
        },
    ))
    .await?;
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 8)?;
    let (canonical_reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(network)).await?;

    // Wallet was built at E_1 where sealed_tip = 2 < settled_tip = 3 < visible_tip = 5.
    let wallet_e1 = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    let wallet_e1_source =
        WalletCanonicalSourceIdentity::from_ready_evidence(wallet_e1.snapshot().ready_evidence()?);
    let (snap_e1, _) = canonical_reader
        .snapshot_at_epoch(ChainEpochId::new(1))
        .await?;
    assert_eq!(canonical_identity_from_snapshot(&snap_e1), wallet_e1_source);
    assert_eq!(snap_e1.event_fence().sequence_digest().block_count(), 5);
    drop(wallet_e1);

    // Append block 6 (E_2), step the wallet follower to E_2, then append block 7 (E_3) so
    // canonical moves ahead while wallet stays at E_2.
    let _ = append_canonical_block(
        &mut writer,
        &activations,
        &fixture.facts[5],
        block_id_of(&fixture.facts[3]),
    )
    .await?;
    let mut session =
        PostgresWalletFollowSession::open(follow_options(&env, network, "follower-pair")).await?;
    assert!(matches!(
        session.step().await?,
        PostgresWalletFollowStep::Applied {
            transition_kind: PostgresFollowTransitionKind::Append,
            ..
        }
    ));
    let wallet_e2_source =
        WalletCanonicalSourceIdentity::from_ready_evidence(session.ready_evidence()?);

    let _ = append_canonical_block(
        &mut writer,
        &activations,
        &fixture.facts[6],
        block_id_of(&fixture.facts[4]),
    )
    .await?;
    let (snap_e2, _) = canonical_reader
        .snapshot_at_epoch(ChainEpochId::new(2))
        .await?;
    assert_eq!(canonical_identity_from_snapshot(&snap_e2), wallet_e2_source);
    assert_eq!(snap_e2.event_fence().sequence_digest().block_count(), 6);

    session.close().await?;
    writer.release_lease().await?;
    env.cleanup().await
}
