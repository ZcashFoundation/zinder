use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use eyre::{Result, eyre};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockId, ChainEpochId, Network, UnixTimestampMillis};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresStoreError, PostgresWalletStore,
    probe_ready_wallet_store,
};
use zinder_runtime::{Readiness, ReadinessCause};
use zinder_store::{CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention};
use zinder_wallet_projection::WalletProjectionBuildState;
use zinder_wallet_projector::{
    postgres_follow::PostgresWalletFollowError,
    runtime::{
        ProjectorConfig, ProjectorConfigOverrides, ProjectorError, load_projector_config_with_env,
        run_owned_projector,
    },
};

use super::{
    CURSOR_AUTH_KEY, ChainFixture, PgBuildTestEnv, assert_pg_matches_oracle_all_families,
    assert_wallet_fence_released, build_blocks_from_facts, build_rich_chain_fixture,
    collect_probe_keys, fixture_regtest_activations,
    follow::{append_canonical_block, block_id_of},
    run_from_scratch_oracle,
};

#[cfg(zinder_migration_rehearsal)]
mod rehearsal;

fn projector_env(env: &PgBuildTestEnv, writer_id: &str) -> Vec<(String, String)> {
    vec![
        (
            "ZINDER_NETWORK__NAME".to_owned(),
            "zcash-regtest".to_owned(),
        ),
        ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
        (
            "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
            env.url.clone(),
        ),
        (
            "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
            env.url.clone(),
        ),
        (
            "ZINDER_STORAGE__POSTGRES__SCHEMA".to_owned(),
            env.canonical_schema.clone(),
        ),
        (
            "ZINDER_STORAGE__POSTGRES__SSL_MODE".to_owned(),
            "disable".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS".to_owned(),
            "50".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
            "fs".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__PATH".to_owned(),
            env.segment_dir.path().display().to_string(),
        ),
        (
            "ZINDER_WALLET__POSTGRES__SCHEMA".to_owned(),
            env.wallet_schema.clone(),
        ),
        (
            "ZINDER_WALLET__POSTGRES__WRITER_ID".to_owned(),
            writer_id.to_owned(),
        ),
        (
            "ZINDER_WALLET_PROJECTOR__REORG_WINDOW_BLOCKS".to_owned(),
            "16".to_owned(),
        ),
    ]
}

fn load_test_projector_config(env: &PgBuildTestEnv, writer_id: &str) -> Result<ProjectorConfig> {
    Ok(load_projector_config_with_env(
        None,
        ProjectorConfigOverrides::default(),
        projector_env(env, writer_id),
    )?)
}

async fn setup_canonical_chain(
    slug: &str,
    total_blocks: u32,
    settled_count: usize,
) -> Result<(
    PgBuildTestEnv,
    zinder_core::NetworkUpgradeActivations,
    ChainFixture,
    PostgresCanonicalWriter,
    ChainEpochId,
    u64,
)> {
    let env = PgBuildTestEnv::setup(slug).await?;
    let activations = fixture_regtest_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, total_blocks)?;
    let blocks = build_blocks_from_facts(&fixture.facts, &activations)?;
    let last_hdr = &blocks
        .last()
        .ok_or_else(|| eyre!("empty fixture"))?
        .facts
        .block_header;
    let visible_tip = BlockId::new(last_hdr.height, last_hdr.block_hash);
    let settled_hdr = &blocks[settled_count - 1].facts.block_header;
    let settled_tip = BlockId::new(settled_hdr.height, settled_hdr.block_hash);

    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        visible_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(8)?,
    )?;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(env.writer_config(2), plan, CURSOR_AUTH_KEY)
            .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;
    Ok((
        env,
        activations,
        fixture,
        writer,
        fence.chain_epoch_id(),
        fence.chain_event_sequence(),
    ))
}

async fn wait_for_ready_height(readiness: &Readiness, expected_height: u32) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let report = readiness.report();
            if report.is_ready
                && report.cause == ReadinessCause::Ready
                && report.current_height == Some(expected_height)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| eyre!("timed out waiting for READY at height {expected_height}"))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_builds_from_empty_schema_matches_oracle_and_releases_fence()
-> Result<()> {
    let (env, _, fixture, writer, epoch_id, event_sequence) =
        Box::pin(setup_canonical_chain("rt_empty", 6, 4)).await?;
    let network = Network::ZcashRegtest;

    // Drop and re-initialize the wallet schema as the owner so the runtime
    // builds into an initialized schema without wallet rows.
    zinder_testkit::postgres::drop_test_schema(&env.client, &env.wallet_schema).await?;
    zinder_postgres::upgrade_wallet_schema(&env.wallet_pool(), &env.canonical_schema, network)
        .await?;
    assert!(!probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    let config = load_test_projector_config(&env, "runtime-empty-1")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    wait_for_ready_height(&readiness, 6).await?;
    assert!(probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[3]),
        (epoch_id, event_sequence, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 6);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel.cancel();
    task.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_rebuilds_from_interrupted_building_state() -> Result<()> {
    let (env, _, fixture, writer, epoch_id, event_sequence) =
        Box::pin(setup_canonical_chain("rt_bldg", 6, 4)).await?;
    let network = Network::ZcashRegtest;

    let fence = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "crashed-builder",
        Duration::from_secs(30),
    )
    .await?;
    let session = PostgresWalletStore::begin_cold_build(
        env.wallet_pool(),
        network,
        16,
        BlockId::new(BlockHeight::new(0), network.genesis_hash()),
        fence.clone(),
    )
    .await?;
    assert!(matches!(
        session.control().build_state,
        WalletProjectionBuildState::Building(_)
    ));
    drop(session);
    PostgresWalletStore::release_writer_fence(&env.wallet_pool(), &fence).await?;
    assert!(!probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    let config = load_test_projector_config(&env, "runtime-rebuild-1")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    wait_for_ready_height(&readiness, 6).await?;
    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[3]),
        (epoch_id, event_sequence, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 6);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel.cancel();
    task.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_restart_resumes_following_and_catches_up() -> Result<()> {
    let (env, activations, _, mut writer, _, _) =
        Box::pin(setup_canonical_chain("rt_rstart", 6, 4)).await?;
    let network = activations.network();
    let full_fixture = build_rich_chain_fixture(network, 9)?;

    let config = load_test_projector_config(&env, "runtime-restart-slot")?;
    let readiness_1 = Readiness::default();
    let cancel_1 = CancellationToken::new();
    let task_readiness_1 = readiness_1.clone();
    let task_cancel_1 = cancel_1.clone();
    let task_config_1 = config.clone();
    let task_1 = tokio::spawn(async move {
        run_owned_projector(&task_config_1, &task_readiness_1, task_cancel_1).await
    });

    wait_for_ready_height(&readiness_1, 6).await?;
    cancel_1.cancel();
    task_1.await??;
    assert_wallet_fence_released(&env).await?;

    let mut last_epoch = (ChainEpochId::new(1), 1_u64);
    for idx in 6..9 {
        let settled_tip = block_id_of(&full_fixture.facts[idx - 3]);
        last_epoch = append_canonical_block(
            &mut writer,
            &activations,
            &full_fixture.facts[idx],
            settled_tip,
        )
        .await?;
    }

    let readiness_2 = Readiness::default();
    let cancel_2 = CancellationToken::new();
    let task_readiness_2 = readiness_2.clone();
    let task_cancel_2 = cancel_2.clone();
    let task_config_2 = config.clone();
    let task_2 = tokio::spawn(async move {
        run_owned_projector(&task_config_2, &task_readiness_2, task_cancel_2).await
    });

    wait_for_ready_height(&readiness_2, 9).await?;
    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    assert!(wallet_store.snapshot().control().writer_generation >= 3);
    let oracle = run_from_scratch_oracle(
        network,
        &full_fixture.facts,
        block_id_of(&full_fixture.facts[5]),
        (last_epoch.0, last_epoch.1, 16),
    )?;
    let probe_keys = collect_probe_keys(&full_fixture, &oracle, 9);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel_2.cancel();
    task_2.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_drops_readiness_on_fence_loss() -> Result<()> {
    let (env, _, _, writer, _, _) = Box::pin(setup_canonical_chain("rt_floss", 6, 4)).await?;

    let config = load_test_projector_config(&env, "runtime-fence-loss-1")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    wait_for_ready_height(&readiness, 6).await?;

    // Force-expire and preempt the wallet writer fence from another owner.
    env.client
        .execute_typed(
            &format!(
                "UPDATE {}.wallet_writer_fence \
                 SET lease_expires_at = clock_timestamp() - interval '1 second' \
                 WHERE id = 1",
                env.wallet_schema
            ),
            &[],
        )
        .await?;
    let preemptor_fence = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "preemptor-owner",
        Duration::from_secs(30),
    )
    .await?;

    let outcome = tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .map_err(|_| eyre!("projector did not exit after fence loss"))??;
    let err = outcome
        .err()
        .ok_or_else(|| eyre!("expected fence loss error from projector"))?;
    assert!(
        matches!(
            err,
            ProjectorError::PostgresFollow(PostgresWalletFollowError::WalletStore {
                source: PostgresStoreError::WriterFenceLost { .. }
            })
        ),
        "unexpected error on fence loss: {err}"
    );
    let report = readiness.report();
    assert!(!report.is_ready);
    assert_eq!(report.cause, ReadinessCause::StorageUnavailable);

    PostgresWalletStore::release_writer_fence(&env.wallet_pool(), &preemptor_fence).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

fn projector_env_without_writer_id(env: &PgBuildTestEnv) -> Vec<(String, String)> {
    projector_env(env, "unused")
        .into_iter()
        .filter(|(key, _)| key != "ZINDER_WALLET__POSTGRES__WRITER_ID")
        .collect()
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_waits_for_active_fence_and_takes_over_after_lease_expiry()
-> Result<()> {
    let (env, _, fixture, writer, epoch_id, event_sequence) =
        Box::pin(setup_canonical_chain("rt_fwait", 6, 4)).await?;
    let network = Network::ZcashRegtest;

    let held_fence = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "crashed-builder",
        Duration::from_secs(2),
    )
    .await?;
    let session = PostgresWalletStore::begin_cold_build(
        env.wallet_pool(),
        network,
        16,
        BlockId::new(BlockHeight::new(0), network.genesis_hash()),
        held_fence,
    )
    .await?;
    assert!(matches!(
        session.control().build_state,
        WalletProjectionBuildState::Building(_)
    ));
    drop(session);

    let config = load_projector_config_with_env(
        None,
        ProjectorConfigOverrides::default(),
        projector_env_without_writer_id(&env),
    )?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !task.is_finished(),
        "projector exited while another owner held wallet_writer_fence"
    );
    let waiting_report = readiness.report();
    assert!(!waiting_report.is_ready);
    assert!(
        matches!(waiting_report.cause, ReadinessCause::Syncing { .. }),
        "expected Syncing while waiting on active fence, got {:?}",
        waiting_report.cause
    );

    wait_for_ready_height(&readiness, 6).await?;
    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[3]),
        (epoch_id, event_sequence, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 6);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel.cancel();
    task.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

struct PausingHttpSegmentServer {
    base_url: String,
    task: tokio::task::JoinHandle<()>,
}

struct PausingHttpSegmentState {
    root: PathBuf,
    wallet_pool: zinder_postgres::PostgresPoolConfig,
    network: Network,
    paused_tx: parking_lot::Mutex<Option<oneshot::Sender<()>>>,
    resume: Arc<Notify>,
    did_pause: AtomicBool,
}

async fn start_pausing_http_segment_server(
    root: PathBuf,
    wallet_pool: zinder_postgres::PostgresPoolConfig,
    network: Network,
    paused_tx: oneshot::Sender<()>,
    resume: Arc<Notify>,
) -> Result<PausingHttpSegmentServer> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let base_url = format!("http://{addr}");
    let state = Arc::new(PausingHttpSegmentState {
        root,
        wallet_pool,
        network,
        paused_tx: parking_lot::Mutex::new(Some(paused_tx)),
        resume,
        did_pause: AtomicBool::new(false),
    });
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let _ = handle_http_segment_conn(&mut stream, &state).await;
            });
        }
    });
    Ok(PausingHttpSegmentServer { base_url, task })
}

async fn handle_http_segment_conn(
    stream: &mut tokio::net::TcpStream,
    state: &PausingHttpSegmentState,
) -> Result<()> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let read_len = stream.read(&mut chunk).await?;
        if read_len == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..read_len]);
        if buf.windows(4).any(|win| win == b"\r\n\r\n") {
            break;
        }
    }
    let header_text = String::from_utf8_lossy(&buf);
    let mut lines = header_text.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let raw_path = parts.next().unwrap_or_default();
    let relative = raw_path.trim_start_matches('/');
    let file_path = state.root.join(relative);
    let bytes = tokio::task::spawn_blocking(move || std::fs::read(&file_path)).await??;
    let total_len = bytes.len();

    if method == "GET" && !state.did_pause.load(Ordering::Acquire) {
        let building = matches!(
            PostgresWalletStore::inspect_control_state(&state.wallet_pool, state.network).await?,
            Some(ctrl) if matches!(ctrl.build_state, WalletProjectionBuildState::Building(_))
        );
        if building && !state.did_pause.swap(true, Ordering::AcqRel) {
            let taken_sender = state.paused_tx.lock().take();
            if let Some(tx) = taken_sender {
                let _ = tx.send(());
            }
            state.resume.notified().await;
        }
    }

    let range_header = lines
        .find(|line| line.to_ascii_lowercase().starts_with("range:"))
        .and_then(|line| line.split_once(':').map(|(_, rhs)| rhs.trim()));
    if method == "HEAD" {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {total_len}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(resp.as_bytes()).await?;
        return Ok(());
    }
    if let Some(range_spec) = range_header
        && let Some(bounds) = range_spec.strip_prefix("bytes=")
        && let Some((start_s, end_s)) = bounds.split_once('-')
    {
        let start: usize = start_s.parse()?;
        let end: usize = end_s.parse()?;
        let slice = bytes
            .get(start..=end)
            .ok_or_else(|| eyre!("invalid range {start}..={end} for {total_len}"))?;
        let resp = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{total_len}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            slice.len()
        );
        stream.write_all(resp.as_bytes()).await?;
        stream.write_all(slice).await?;
        return Ok(());
    }
    let resp =
        format!("HTTP/1.1 200 OK\r\nContent-Length: {total_len}\r\nConnection: close\r\n\r\n");
    stream.write_all(resp.as_bytes()).await?;
    stream.write_all(&bytes).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_cancels_during_cold_build_leaving_building_and_releasing_fence()
-> Result<()> {
    let (env, _, _, writer, _, _) = Box::pin(setup_canonical_chain("rt_cclb", 6, 4)).await?;
    let network = Network::ZcashRegtest;

    let (paused_tx, paused_rx) = oneshot::channel();
    let resume = Arc::new(Notify::new());
    let server = start_pausing_http_segment_server(
        env.segment_dir.path().to_path_buf(),
        env.wallet_pool(),
        network,
        paused_tx,
        Arc::clone(&resume),
    )
    .await?;

    let mut env_vars = projector_env(&env, "runtime-cancel-build");
    env_vars.retain(|(key, _)| {
        key != "ZINDER_STORAGE__SEGMENT_STORE__BACKEND"
            && key != "ZINDER_STORAGE__SEGMENT_STORE__PATH"
    });
    env_vars.push((
        "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
        "http".to_owned(),
    ));
    env_vars.push((
        "ZINDER_STORAGE__SEGMENT_STORE__PUBLIC_BASE_URL".to_owned(),
        server.base_url.clone(),
    ));

    let config =
        load_projector_config_with_env(None, ProjectorConfigOverrides::default(), env_vars)?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task =
        tokio::spawn(
            async move { run_owned_projector(&config, &task_readiness, task_cancel).await },
        );

    tokio::time::timeout(Duration::from_secs(10), paused_rx)
        .await
        .map_err(|_| eyre!("timed out waiting for cold build to hit paused segment fetch"))??;

    let active_fence_rows: i64 = env
        .client
        .query_typed_one(
            &format!(
                "SELECT COUNT(*) FROM {}.wallet_writer_fence \
                 WHERE id = 1 AND owner_id = 'runtime-cancel-build' AND lease_expires_at >= clock_timestamp()",
                env.wallet_schema
            ),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(active_fence_rows, 1);

    cancel.cancel();
    resume.notify_waiters();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .map_err(|_| eyre!("timed out waiting for cancelled cold build to exit"))???;
    server.task.abort();

    let control = PostgresWalletStore::inspect_control_state(&env.wallet_pool(), network)
        .await?
        .ok_or_else(|| eyre!("expected BUILDING wallet_control row after cancelled cold build"))?;
    assert!(
        matches!(control.build_state, WalletProjectionBuildState::Building(_)),
        "expected BUILDING state left behind, got {:?}",
        control.build_state
    );
    assert!(!probe_ready_wallet_store(&env.wallet_pool(), network).await?);
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_parks_with_transition_limit_exceeded_readiness() -> Result<()> {
    let (env, activations, _, mut writer, _, _) =
        Box::pin(setup_canonical_chain("rt_tlim", 6, 4)).await?;
    let network = activations.network();
    let full_fixture = build_rich_chain_fixture(network, 7)?;

    let build_config = load_test_projector_config(&env, "runtime-tlim-1")?;
    let readiness_1 = Readiness::default();
    let cancel_1 = CancellationToken::new();
    let task_readiness_1 = readiness_1.clone();
    let task_cancel_1 = cancel_1.clone();
    let task_1 = tokio::spawn(async move {
        run_owned_projector(&build_config, &task_readiness_1, task_cancel_1).await
    });
    wait_for_ready_height(&readiness_1, 6).await?;
    cancel_1.cancel();
    task_1.await??;
    assert_wallet_fence_released(&env).await?;

    let _ = append_canonical_block(
        &mut writer,
        &activations,
        &full_fixture.facts[6],
        block_id_of(&full_fixture.facts[3]),
    )
    .await?;

    let mut tight_env = projector_env(&env, "runtime-tlim-2");
    tight_env.push((
        "ZINDER_WALLET_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES".to_owned(),
        "512".to_owned(),
    ));
    let tight_config =
        load_projector_config_with_env(None, ProjectorConfigOverrides::default(), tight_env)?;
    let readiness_2 = Readiness::default();
    let cancel_2 = CancellationToken::new();
    let task_readiness_2 = readiness_2.clone();
    let task_cancel_2 = cancel_2.clone();
    let task_2 = tokio::spawn(async move {
        run_owned_projector(&tight_config, &task_readiness_2, task_cancel_2).await
    });

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let report = readiness_2.report();
            if !report.is_ready
                && matches!(
                    report.cause,
                    ReadinessCause::WalletTransitionLimitExceeded { .. }
                )
                && report.current_height == Some(6)
                && report.target_height == Some(7)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| eyre!("timed out waiting for WalletTransitionLimitExceeded readiness"))?;

    cancel_2.cancel();
    task_2.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_refuses_wrong_network() -> Result<()> {
    let (env, _, _, writer, _, _) = Box::pin(setup_canonical_chain("rt_wnet", 6, 4)).await?;
    let mut wrong_net_env = projector_env(&env, "runtime-wrong-net");
    for (key, val) in &mut wrong_net_env {
        if key == "ZINDER_NETWORK__NAME" {
            *val = "zcash-testnet".to_owned();
        }
    }
    let config =
        load_projector_config_with_env(None, ProjectorConfigOverrides::default(), wrong_net_env)?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        run_owned_projector(&config, &readiness, cancel),
    )
    .await
    .map_err(|_| eyre!("projector did not refuse wrong network promptly"))?;
    let err = outcome
        .err()
        .ok_or_else(|| eyre!("expected wrong-network admission refusal"))?;
    assert!(
        matches!(
            err,
            ProjectorError::PostgresStore(PostgresStoreError::SchemaAdmissionRefused { .. })
        ),
        "unexpected error for wrong network: {err}"
    );
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_rejects_reused_canonical_schema_name() -> Result<()> {
    let (env, _, _, writer, _, _) = Box::pin(setup_canonical_chain("rt_samesch", 6, 4)).await?;
    let mut config = load_test_projector_config(&env, "runtime-same-schema")?;
    let pg = config
        .postgres
        .as_deref_mut()
        .ok_or_else(|| eyre!("expected postgres projector config"))?;
    pg.wallet_writer.schema_name = pg.canonical_reader.schema_name.clone();

    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        run_owned_projector(&config, &readiness, cancel),
    )
    .await
    .map_err(|_| eyre!("projector did not reject reused canonical schema promptly"))?;
    let err = outcome
        .err()
        .ok_or_else(|| eyre!("expected runtime rejection of canonical schema name"))?;
    assert!(
        matches!(
            &err,
            ProjectorError::PostgresStore(PostgresStoreError::Config { reason })
                if reason.contains("must not match canonical schema")
        ),
        "unexpected error for reused canonical schema: {err}"
    );
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_waits_for_owner_wallet_initialization() -> Result<()> {
    let (env, _activations, _fixture, writer, _, _) =
        Box::pin(setup_canonical_chain("rt_wait_init", 6, 4)).await?;
    let network = zinder_core::Network::ZcashRegtest;
    zinder_testkit::postgres::drop_test_schema(&env.client, &env.wallet_schema).await?;
    let config = load_test_projector_config(&env, "runtime-wait-init")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let (config, readiness, cancel) = (config.clone(), readiness.clone(), cancel.clone());
        async move { run_owned_projector(&config, &readiness, cancel).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let report = readiness.report();
            if !report.is_ready && report.cause == ReadinessCause::StorageUnavailable {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    let exists: bool = env
        .client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&env.wallet_schema],
        )
        .await?
        .get(0);
    assert!(!exists, "waiting projector must not create wallet schema");
    assert!(!task.is_finished(), "waiting projector exited");

    zinder_postgres::upgrade_wallet_schema(&env.wallet_pool(), &env.canonical_schema, network)
        .await?;
    wait_for_ready_height(&readiness, 6).await?;
    cancel.cancel();
    task.await??;
    writer.release_lease().await?;
    env.cleanup().await
}
