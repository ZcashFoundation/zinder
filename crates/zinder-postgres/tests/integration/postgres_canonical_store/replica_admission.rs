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
    let outcome = check_paused_replica(env, standby_url, &standby).await;
    let resumed = standby.execute("SELECT pg_wal_replay_resume()", &[]).await;
    primary_task.abort();
    standby_task.abort();
    resumed?;
    outcome
}

async fn connect(url: &str) -> Result<(tokio_postgres::Client, tokio::task::JoinHandle<()>)> {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await?;
    Ok((
        client,
        tokio::spawn(async move {
            let _ = conn.await;
        }),
    ))
}

async fn check_paused_replica(
    env: &PostgresTestEnv,
    standby_url: &str,
    standby: &tokio_postgres::Client,
) -> Result<()> {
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

    let mut primary_url = url::Url::parse(env.write_url.expose_secret())?;
    let primary_addr = address(&primary_url).await?;
    let standby_addr = address(&url::Url::parse(standby_url)?).await?;
    let proxy = TcpListener::bind("127.0.0.1:0").await?;
    primary_url.set_host(Some("127.0.0.1"))?;
    primary_url
        .set_port(Some(proxy.local_addr()?.port()))
        .map_err(|()| eyre!("invalid proxy port"))?;
    let (backend, route) = watch::channel(primary_addr);
    let proxy_task = tokio::spawn(relay(proxy, route));
    let outcome = async {
        let config = PostgresReaderConfig {
            pool: PostgresPoolConfig::new(
                SecretString::from(primary_url.to_string()),
                &env.schema_name,
            ),
            ..env.reader_config(Network::ZcashRegtest, false)
        };
        let _ = rebuild_catalog_fixture(env, 8, 26, 1, CURSOR_AUTH_KEY).await?;
        let (reader, snapshot, _) = PostgresCanonicalReader::open(config).await?;
        snapshot.validate_pin().await?;

        backend.send_replace(standby_addr);
        for _ in 0..3 {
            let refresh = refresh_after_switch(&reader).await;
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

        backend.send_replace(primary_addr);
        let (refreshed, _) = refresh_after_switch(&reader).await?;
        eyre::ensure!(
            refreshed.chain_epoch() == snapshot.chain_epoch(),
            "returning to the primary must recover the admitted snapshot",
        );
        refreshed.validate_pin().await?;
        Ok(())
    }
    .await;
    proxy_task.abort();
    outcome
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

async fn refresh_after_switch(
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
