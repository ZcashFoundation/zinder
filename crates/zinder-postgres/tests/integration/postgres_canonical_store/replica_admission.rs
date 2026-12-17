use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use super::*;

pub(super) async fn verify_lagging_replica(env: &PostgresTestEnv, standby_url: &str) -> Result<()> {
    let (primary, primary_task) = connect(env.write_url.expose_secret()).await?;
    let (standby, standby_task) = connect(standby_url).await?;
    assert!(
        standby
            .query_one("SELECT pg_is_in_recovery()", &[])
            .await?
            .get::<_, bool>(0)
    );
    let writer = rebuild_catalog_fixture(env, 10, 25, 2, CURSOR_AUTH_KEY).await?;
    publish_fixture_mempool(&writer).await?;
    let (old_reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashRegtest, false)).await?;
    assert!(
        old_reader
            .mempool_reader()
            .live_heartbeat_age()
            .await?
            .is_some()
    );
    wait_for_replay(&primary, &standby).await?;
    let old_tip: i64 = standby
        .query_one(
            &format!(
                "SELECT visible_tip_height FROM {}.store_metadata WHERE id = 1 AND ready",
                env.schema_name,
            ),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(
        old_tip,
        i64::from(writer.visible_epoch().visible_tip_height.value())
    );
    standby.execute("SELECT pg_wal_replay_pause()", &[]).await?;
    let outcome = check_replica_admission(env, standby_url, &primary, &standby).await;
    let resumed = standby.execute("SELECT pg_wal_replay_resume()", &[]).await;
    primary_task.abort();
    standby_task.abort();
    resumed?;
    outcome
}

pub(super) async fn wait_for_replay(
    primary: &tokio_postgres::Client,
    standby: &tokio_postgres::Client,
) -> Result<()> {
    let lsn: String = primary
        .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
        .await?
        .get(0);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !standby
            .query_one(
                "SELECT pg_last_wal_replay_lsn() >= $1::text::pg_lsn",
                &[&lsn],
            )
            .await?
            .get::<_, bool>(0)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), eyre::Report>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn connect(
    url: &str,
) -> Result<(tokio_postgres::Client, tokio::task::JoinHandle<()>)> {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await?;
    Ok((
        client,
        tokio::spawn(async move {
            let _ = conn.await;
        }),
    ))
}

async fn check_replica_admission(
    env: &PostgresTestEnv,
    standby_url: &str,
    primary: &tokio_postgres::Client,
    standby: &tokio_postgres::Client,
) -> Result<()> {
    wait_for_pause(standby).await?;
    let (unrelated, unrelated_task) = connect(env.write_url.expose_secret()).await?;
    unrelated
        .batch_execute("BEGIN; CREATE TEMP TABLE admission_unrelated (id int)")
        .await?;
    let ProxiedReader {
        config,
        backend,
        primary_addr,
        standby_addr,
        task: proxy_task,
    } = ProxiedReader::start(env, standby_url).await?;
    let outcome = async {
        let (old_reader, old_snapshot, _) = PostgresCanonicalReader::open(config.clone()).await?;
        let old_mempool = old_reader.mempool_reader();
        let _ = rebuild_catalog_fixture(env, 8, 26, 1, CURSOR_AUTH_KEY).await?;
        eyre::ensure!(
            matches!(old_reader.refresh_snapshot().await, Err(PostgresStoreError::AdmissionRefused { .. })),
            "the request-triggered refresh must refuse the replacement",
        );
        let opening_xmax: String = primary
            .query_one("SELECT pg_snapshot_xmax(pg_current_snapshot())::text", &[])
            .await?
            .get(0);
        let (reader, snapshot, _) = PostgresCanonicalReader::open(config).await?;
        snapshot.validate_pin().await?;

        backend.send_replace(standby_addr);
        assert_terminal_refusal(&old_reader, &old_snapshot, &old_mempool).await?;
        assert_standby_lag(&reader, &snapshot).await?;

        backend.send_replace(primary_addr);
        let (refreshed, _) = refresh_after_switch(&reader).await?;
        eyre::ensure!(
            refreshed.chain_epoch() == snapshot.chain_epoch(),
            "returning to the primary must recover the admitted snapshot",
        );
        refreshed.validate_pin().await?;
        let _ = rebuild_catalog_fixture(env, 8, 27, 1, [0x43; 32]).await?;
        standby.execute("SELECT pg_wal_replay_resume()", &[]).await?;
        wait_for_replay(primary, standby).await?;
        let xmin_held_back: bool = standby.query_one(
            "SELECT pg_snapshot_xmin(pg_current_snapshot()) < $1::text::xid8",
            &[&opening_xmax],
        ).await?.get(0);
        eyre::ensure!(xmin_held_back, "the unrelated transaction must hold back the snapshot xmin");

        backend.send_replace(standby_addr);
        eyre::ensure!(
            matches!(refresh_after_switch(&reader).await, Err(PostgresStoreError::AdmissionRefused { .. })),
            "a caught-up standby must confirm the replacement despite an unrelated open transaction",
        );

        Ok(())
    }
    .await;
    proxy_task.abort();
    unrelated_task.abort();
    outcome
}

/// Reader configuration whose connections a local proxy routes to the
/// primary or to the standby.
pub(super) struct ProxiedReader {
    pub(super) config: PostgresReaderConfig,
    pub(super) backend: watch::Sender<SocketAddr>,
    pub(super) primary_addr: SocketAddr,
    pub(super) standby_addr: SocketAddr,
    pub(super) task: tokio::task::JoinHandle<()>,
}

impl ProxiedReader {
    pub(super) async fn start(env: &PostgresTestEnv, standby_url: &str) -> Result<Self> {
        let mut primary_url = url::Url::parse(env.write_url.expose_secret())?;
        let primary_addr = address(&primary_url).await?;
        let standby_addr = address(&url::Url::parse(standby_url)?).await?;
        let proxy = TcpListener::bind("127.0.0.1:0").await?;
        primary_url.set_host(Some("127.0.0.1"))?;
        primary_url
            .set_port(Some(proxy.local_addr()?.port()))
            .map_err(|()| eyre!("invalid proxy port"))?;
        let (backend, route) = watch::channel(primary_addr);
        let task = tokio::spawn(relay(proxy, route));
        let config = PostgresReaderConfig {
            pool: PostgresPoolConfig::new(
                SecretString::from(primary_url.to_string()),
                &env.schema_name,
            ),
            ..env.reader_config(Network::ZcashRegtest, false)
        };
        Ok(Self {
            config,
            backend,
            primary_addr,
            standby_addr,
            task,
        })
    }
}

/// A standby replaying WAL from before a reorg window raise keeps the
/// refresh retryable, and a caught-up standby confirms a later raise.
pub(super) async fn verify_standby_reorg_window_raise(
    env: &PostgresTestEnv,
    standby_url: &str,
) -> Result<()> {
    let (primary, primary_task) = connect(env.write_url.expose_secret()).await?;
    let (mut standby, standby_task) = connect(standby_url).await?;
    let writer = rebuild_catalog_fixture(env, 4, 28, 2, CURSOR_AUTH_KEY).await?;
    writer.release_lease().await?;
    // The view blocks after the standby takes its snapshot but before it
    // samples the replay position. WAL replay itself never takes this lock.
    let schema = &env.schema_name;
    primary
        .batch_execute(&format!(
            "ALTER TABLE {schema}.store_metadata RENAME TO metadata_rows;
             CREATE VIEW {schema}.store_metadata AS SELECT * FROM {schema}.metadata_rows
             WHERE NOT pg_is_in_recovery() OR pg_advisory_xact_lock_shared(
                 '{schema}.metadata_rows'::regclass::oid::bigint
             ) IS NOT NULL"
        ))
        .await?;
    wait_for_replay(&primary, &standby).await?;
    standby.execute("SELECT pg_wal_replay_pause()", &[]).await?;
    let outcome = check_standby_reorg_window_raise(env, standby_url, &primary, &mut standby).await;
    let resumed = standby.execute("SELECT pg_wal_replay_resume()", &[]).await;
    primary_task.abort();
    standby_task.abort();
    resumed?;
    outcome
}

async fn check_standby_reorg_window_raise(
    env: &PostgresTestEnv,
    standby_url: &str,
    primary: &tokio_postgres::Client,
    standby: &mut tokio_postgres::Client,
) -> Result<()> {
    wait_for_pause(standby).await?;
    raise_reorg_window(env, 5).await?;
    let proxy = ProxiedReader::start(env, standby_url).await?;
    let outcome = async {
        let (reader, original, _) = PostgresCanonicalReader::open_with_reorg_policy(
            proxy.config.clone(),
            CanonicalReorgPolicy::new(5)?,
        )
        .await?;
        proxy.backend.send_replace(proxy.standby_addr);
        for _ in 0..3 {
            let refresh = refresh_after_switch(&reader).await;
            eyre::ensure!(
                matches!(refresh, Err(PostgresStoreError::StoreNotReady { .. })),
                "a standby still showing the window from before the raise must stay retryable: {:?}",
                refresh.err(),
            );
        }
        proxy.backend.send_replace(proxy.primary_addr);
        let _ = refresh_after_switch(&reader).await?;

        proxy.backend.send_replace(proxy.standby_addr);
        replay_during_window_refresh(&env.schema_name, primary, standby, &reader).await?;
        let (recovered, _) = reader.refresh_snapshot().await?;
        assert_eq!(recovered.chain_epoch(), original.chain_epoch());
        original.validate_pin().await?;

        raise_reorg_window(env, 7).await?;
        wait_for_replay(primary, standby).await?;
        for _ in 0..2 {
            eyre::ensure!(
                matches!(
                    refresh_after_switch(&reader).await,
                    Err(PostgresStoreError::AdmissionRefused { .. })
                ),
                "a caught-up standby must confirm the raise",
            );
        }
        Ok(())
    }
    .await;
    proxy.task.abort();
    outcome
}

async fn replay_during_window_refresh(
    schema: &str,
    primary: &tokio_postgres::Client,
    standby: &mut tokio_postgres::Client,
    reader: &PostgresCanonicalReader,
) -> Result<()> {
    let lock = standby.transaction().await?;
    let pid = lock
        .query_one(
            &format!(
                "SELECT pg_backend_pid(), pg_advisory_xact_lock(
                    '{schema}.metadata_rows'::regclass::oid::bigint
                )"
            ),
            &[],
        )
        .await?
        .get(0);
    let advance = async {
        wait_for_lock_waiter(&lock, pid).await?;
        lock.execute("SELECT pg_wal_replay_resume()", &[]).await?;
        wait_for_replay(primary, lock.client()).await?;
        lock.rollback().await?;
        Ok::<(), eyre::Report>(())
    };
    let refresh = async {
        let stale_window = refresh_after_switch(reader).await;
        eyre::ensure!(
            matches!(stale_window, Err(PostgresStoreError::StoreNotReady { .. })),
            "a stale window after replay must stay retryable: {:?}",
            stale_window.err()
        );
        Ok(())
    };
    tokio::try_join!(advance, refresh)?;
    Ok(())
}

async fn raise_reorg_window(env: &PostgresTestEnv, blocks: u32) -> Result<()> {
    PostgresCanonicalWriter::open_ready(
        env.writer_config("reorg-raise", 2, Duration::from_secs(30)),
        Network::ZcashRegtest,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(blocks)?,
        &sample_regtest_upgrade_activations(),
    )
    .await?
    .release_lease()
    .await?;
    Ok(())
}

/// A reorg halt a reader observed outlives an endpoint that never replayed
/// it, a writer takeover, and an endpoint that has not replayed its clear.
///
/// It builds its own store, because the reorg window test replaces the
/// shared store's metadata table with a view.
pub(super) async fn verify_standby_reorg_halt(standby_url: &str) -> Result<()> {
    let env = PostgresTestEnv::setup("halt_replica").await?;
    let (primary, primary_task) = connect(env.write_url.expose_secret()).await?;
    let (standby, standby_task) = connect(standby_url).await?;
    let outcome = check_standby_reorg_halt(&env, standby_url, &primary, &standby).await;
    let resumed = standby.execute("SELECT pg_wal_replay_resume()", &[]).await;
    primary_task.abort();
    standby_task.abort();
    resumed?;
    outcome?;
    env.cleanup().await
}

async fn check_standby_reorg_halt(
    env: &PostgresTestEnv,
    standby_url: &str,
    primary: &tokio_postgres::Client,
    standby: &tokio_postgres::Client,
) -> Result<()> {
    eyre::ensure!(
        standby
            .query_one("SELECT pg_is_in_recovery()", &[])
            .await?
            .get::<_, bool>(0),
        "the standby URL must name a physical standby",
    );
    drop(build_fee_test_writer(env).await?);
    let proxy = ProxiedReader::start(env, standby_url).await?;
    let outcome = async {
        let (reader, pin, initial) = PostgresCanonicalReader::open(proxy.config.clone()).await?;
        eyre::ensure!(
            initial.reorg_window_exceeded.is_none(),
            "a new store must not report a halt",
        );
        wait_for_replay(primary, standby).await?;
        standby.execute("SELECT pg_wal_replay_pause()", &[]).await?;
        wait_for_pause(standby).await?;
        let replica = ReorgHaltReplica {
            env,
            proxy: &proxy,
            primary,
            standby,
            reader: &reader,
        };
        let writer = replica.record_behind_standby(&pin, &initial).await?;
        let successor = replica.take_over(&writer).await?;
        let recovered = replica.clear_ahead_of_standby(&successor).await?;
        eyre::ensure!(
            recovered.chain_epoch() == pin.chain_epoch(),
            "a halt and its clear must not move the visible epoch",
        );
        pin.validate_pin().await?;
        Ok(())
    }
    .await;
    proxy.task.abort();
    outcome
}

/// A reader routed through a proxy, with a standby paused while a writer
/// records and clears a reorg halt on the primary.
struct ReorgHaltReplica<'a> {
    env: &'a PostgresTestEnv,
    proxy: &'a ProxiedReader,
    primary: &'a tokio_postgres::Client,
    standby: &'a tokio_postgres::Client,
    reader: &'a PostgresCanonicalReader,
}

impl ReorgHaltReplica<'_> {
    const HALTED_LEASE: Duration = Duration::from_secs(3);

    async fn record_behind_standby(
        &self,
        pin: &zinder_postgres::PostgresCanonicalSnapshot,
        initial: &zinder_postgres::PostgresWriterFenceStatus,
    ) -> Result<PostgresCanonicalWriter> {
        // The builder left its lease live, so only its owner reopens at once.
        let writer = open_halt_writer(self.env, "fee-test", Self::HALTED_LEASE).await?;
        writer.record_reorg_halt(REORG_HALT).await?;
        let (_, halted) = self.reader.refresh_snapshot().await?;
        eyre::ensure!(
            halted.epoch == initial.epoch && halted.reorg_window_exceeded == Some(REORG_HALT),
            "the primary must report the halt at the opening epoch",
        );
        eyre::ensure!(
            self.recorded_halts(self.standby).await? == 0,
            "the paused standby must not have replayed the halt",
        );
        self.proxy.backend.send_replace(self.proxy.standby_addr);
        let (stale_pin, stale) = refresh_after_switch(self.reader).await?;
        eyre::ensure!(
            stale_pin.chain_epoch() == pin.chain_epoch()
                && stale.lease_term == initial.lease_term
                && stale.lease_term != halted.lease_term,
            "the paused standby must serve the opening epoch and writer fence",
        );
        eyre::ensure!(
            stale.reorg_window_exceeded == Some(REORG_HALT),
            "a standby that never replayed the halt must not clear it",
        );
        pin.validate_pin().await?;
        Ok(writer)
    }

    async fn take_over(&self, writer: &PostgresCanonicalWriter) -> Result<PostgresCanonicalWriter> {
        self.wait_for_lease_expiry().await?;
        let successor = open_halt_writer(self.env, "successor", Duration::from_secs(60)).await?;
        eyre::ensure!(
            successor.reorg_halt().await? == Some(REORG_HALT),
            "the successor must keep its predecessor's halt",
        );
        eyre::ensure!(
            matches!(
                writer.clear_reorg_halt().await,
                Err(PostgresStoreError::WriterFenceLost { .. })
            ),
            "the previous owner must not clear the halt under the successor's fence",
        );
        self.standby
            .execute("SELECT pg_wal_replay_resume()", &[])
            .await?;
        wait_for_replay(self.primary, self.standby).await?;
        let (_, caught_up) = self.reader.refresh_snapshot().await?;
        eyre::ensure!(
            caught_up.lease_term == Some(successor.lease_term())
                && caught_up.reorg_window_exceeded == Some(REORG_HALT),
            "the caught-up standby must report the halt under the successor's fence",
        );
        Ok(successor)
    }

    async fn clear_ahead_of_standby(
        &self,
        successor: &PostgresCanonicalWriter,
    ) -> Result<zinder_postgres::PostgresCanonicalSnapshot> {
        self.standby
            .execute("SELECT pg_wal_replay_pause()", &[])
            .await?;
        wait_for_pause(self.standby).await?;
        self.proxy.backend.send_replace(self.proxy.primary_addr);
        eyre::ensure!(
            successor.clear_reorg_halt().await?,
            "the successor must clear the recorded halt",
        );
        let (_, cleared) = refresh_after_switch(self.reader).await?;
        eyre::ensure!(
            cleared.reorg_window_exceeded.is_none(),
            "the primary must report the clear",
        );
        eyre::ensure!(
            self.recorded_halts(self.primary).await? == 0
                && self.recorded_halts(self.standby).await? == 1,
            "only the primary must hold the clear",
        );
        self.proxy.backend.send_replace(self.proxy.standby_addr);
        for _ in 0..2 {
            let (_, stale) = refresh_after_switch(self.reader).await?;
            eyre::ensure!(
                stale.reorg_window_exceeded == Some(REORG_HALT),
                "an endpoint that still names the cleared halt must stay refused",
            );
        }
        self.standby
            .execute("SELECT pg_wal_replay_resume()", &[])
            .await?;
        wait_for_replay(self.primary, self.standby).await?;
        let (recovered, status) = self.reader.refresh_snapshot().await?;
        eyre::ensure!(
            status.reorg_window_exceeded.is_none() && self.recorded_halts(self.standby).await? == 0,
            "the standby must report the clear once it replays it",
        );
        Ok(recovered)
    }

    async fn recorded_halts(&self, client: &tokio_postgres::Client) -> Result<i64> {
        let sql = format!(
            "SELECT count(*) FROM {}.canonical_writer_reorg_halt
             WHERE required_depth IS NOT NULL",
            self.env.schema_name,
        );
        Ok(client.query_one(&sql, &[]).await?.get(0))
    }

    async fn wait_for_lease_expiry(&self) -> Result<()> {
        let sql = format!(
            "SELECT lease_expires_at < clock_timestamp()
             FROM {}.canonical_writer_fence WHERE id = 1",
            self.env.schema_name,
        );
        tokio::time::timeout(Self::HALTED_LEASE * 3, async {
            while !self.primary.query_one(&sql, &[]).await?.get::<_, bool>(0) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), eyre::Report>(())
        })
        .await??;
        Ok(())
    }
}

async fn open_halt_writer(
    env: &PostgresTestEnv,
    owner: &str,
    lease_ttl: Duration,
) -> Result<PostgresCanonicalWriter> {
    let activations = sample_regtest_upgrade_activations();
    let writer = PostgresCanonicalWriter::open_ready(
        env.writer_config(owner, 2, lease_ttl),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    Ok(writer)
}

pub(super) async fn wait_for_pause(standby: &tokio_postgres::Client) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        while standby
            .query_one("SELECT pg_get_wal_replay_pause_state()", &[])
            .await?
            .get::<_, &str>(0)
            != "paused"
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), eyre::Report>(())
    })
    .await??;

    Ok(())
}

async fn assert_terminal_refusal(
    reader: &PostgresCanonicalReader,
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    mempool: &zinder_postgres::PostgresMempoolReader,
) -> Result<()> {
    eyre::ensure!(
        matches!(
            reader.refresh_snapshot().await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ),
        "the periodic refresh must still refuse despite reaching the admitted generation",
    );
    eyre::ensure!(
        matches!(
            snapshot.validate_pin().await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ) && matches!(
            mempool.live_heartbeat_age().await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ),
        "existing read handles must carry the terminal refusal",
    );

    Ok(())
}

async fn assert_standby_lag(
    reader: &PostgresCanonicalReader,
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
) -> Result<()> {
    for _ in 0..3 {
        let refresh = refresh_after_switch(reader).await;
        eyre::ensure!(
            matches!(refresh, Err(PostgresStoreError::StoreNotReady { .. })),
            "repeated refresh against the older standby must stay retryable: {:?}",
            refresh.err(),
        );
    }
    eyre::ensure!(
        matches!(
            snapshot.validate_pin().await,
            Err(PostgresStoreError::SnapshotInvalidated { .. })
        ),
        "the old standby must invalidate the opening pin"
    );
    eyre::ensure!(
        reader
            .mempool_reader()
            .live_heartbeat_age()
            .await?
            .is_none(),
        "the old standby must not supply mempool data",
    );

    Ok(())
}

async fn address(url: &url::Url) -> Result<SocketAddr> {
    let host = url
        .host_str()
        .ok_or_else(|| eyre!("missing fixture host"))?;
    tokio::net::lookup_host((host, url.port().unwrap_or(5432)))
        .await?
        .next()
        .ok_or_else(|| eyre!("missing fixture address"))
}

async fn relay(proxy: TcpListener, route: watch::Receiver<SocketAddr>) {
    while let Ok((mut incoming, _)) = proxy.accept().await {
        let mut route = route.clone();
        let address = *route.borrow_and_update();
        tokio::spawn(async move {
            if let Ok(mut outgoing) = TcpStream::connect(address).await {
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut incoming, &mut outgoing) => {}
                    _ = route.changed() => {}
                }
            }
        });
    }
}

pub(super) async fn refresh_after_switch(
    reader: &PostgresCanonicalReader,
) -> Result<
    (
        zinder_postgres::PostgresCanonicalSnapshot,
        zinder_postgres::PostgresWriterFenceStatus,
    ),
    PostgresStoreError,
> {
    for _ in 0..5 {
        match reader.refresh_snapshot().await {
            Err(
                PostgresStoreError::Sql { code: None, .. } | PostgresStoreError::Connect { .. },
            ) => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            outcome => return outcome,
        }
    }
    reader.refresh_snapshot().await
}
