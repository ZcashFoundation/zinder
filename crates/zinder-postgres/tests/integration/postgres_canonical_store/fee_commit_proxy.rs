use std::{
    io,
    sync::atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, tcp},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
};
use zinder_postgres::PostgresFeeCommitFence;

use super::*;

type RequestIntercept = Mutex<Option<(&'static [u8], oneshot::Sender<()>)>>;

pub(super) struct CommitProxy {
    address: std::net::SocketAddr,
    intercept: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    request_intercept: Arc<RequestIntercept>,
    silent: Arc<AtomicBool>,
    relay: JoinHandle<io::Result<()>>,
}

impl CommitProxy {
    pub(super) async fn start(upstream: &url::Url) -> Result<Self> {
        let host = upstream
            .host_str()
            .ok_or_else(|| eyre!("missing postgres host"))?;
        let upstream = (host.to_owned(), upstream.port().unwrap_or(5432));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let intercept = Arc::new(Mutex::new(None));
        let intercepted_commit = Arc::clone(&intercept);
        let request_intercept = Arc::new(Mutex::new(None));
        let intercepted_request = Arc::clone(&request_intercept);
        let silent = Arc::new(AtomicBool::new(false));
        let silenced = Arc::clone(&silent);
        let relay = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (client, _) = accepted?;
                        let endpoint = upstream.clone();
                        let intercept = Arc::clone(&intercepted_commit);
                        let request_intercept = Arc::clone(&intercepted_request);
                        let silent = Arc::clone(&silenced);
                        connections.spawn(async move {
                            let upstream = TcpStream::connect(endpoint).await?;
                            let (client_read, client_write) = client.into_split();
                            let (upstream_read, upstream_write) = upstream.into_split();
                            let armed = Mutex::new(None);
                            tokio::select! {
                                copied = relay_requests(client_read, upstream_write, &request_intercept, &armed) => copied,
                                relayed = relay_responses(upstream_read, client_write, &intercept, &armed, &silent) => relayed,
                            }
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            address,
            intercept,
            request_intercept,
            silent,
            relay,
        })
    }

    /// Withholds the completion of the next request whose bytes contain
    /// `marker`, shorter than 256 bytes, and every later response on its
    /// connection, while keeping the connection open.
    pub(super) fn withhold_response_to(&self, marker: &'static [u8]) -> oneshot::Receiver<()> {
        let (seen_request, received) = oneshot::channel();
        *self.request_intercept.lock() = Some((marker, seen_request));
        received
    }

    /// Stops relaying any response once a connection reports ready for a
    /// query, so a connection opens and then gets no answer.
    pub(super) fn stop_answering_after_startup(&self) {
        self.silent.store(true, Ordering::Release);
    }

    pub(super) fn withhold_next_commit_response(&self) -> oneshot::Receiver<()> {
        let (seen_commit, received) = oneshot::channel();
        *self.intercept.lock() = Some(seen_commit);
        received
    }

    pub(super) fn proxied_url(&self, mut upstream: url::Url) -> Result<SecretString> {
        upstream
            .set_ip_host(self.address.ip())
            .map_err(|()| eyre!("could not set proxy host"))?;
        upstream
            .set_port(Some(self.address.port()))
            .map_err(|()| eyre!("could not set proxy port"))?;
        Ok(SecretString::from(upstream.to_string()))
    }
}

impl Drop for CommitProxy {
    fn drop(&mut self) {
        self.relay.abort();
    }
}

/// The request bytes kept between reads, so a marker shorter than this that
/// TCP splits across reads still matches.
const CARRIED_REQUEST_BYTES: usize = 256;

/// Forwards requests, and arms `armed` with the intercepted request's signal
/// before forwarding the bytes that complete its marker.
async fn relay_requests(
    mut client: tcp::OwnedReadHalf,
    mut upstream: tcp::OwnedWriteHalf,
    intercept: &RequestIntercept,
    armed: &Mutex<Option<oneshot::Sender<()>>>,
) -> io::Result<()> {
    let mut buffer = vec![0; 64 * 1024];
    let mut recent = Vec::with_capacity(CARRIED_REQUEST_BYTES);
    loop {
        let read = client.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        let carried = recent.len();
        recent.extend_from_slice(&buffer[..read]);
        // A match must end in this read, so a marker that an earlier
        // request already carried does not arm a later one.
        let matched = intercept.lock().take_if(|(marker, _)| {
            let from = carried.saturating_sub(marker.len().saturating_sub(1));
            recent[from..]
                .windows(marker.len())
                .any(|window| window == *marker)
        });
        if let Some((_, seen_request)) = matched {
            *armed.lock() = Some(seen_request);
        }
        upstream.write_all(&buffer[..read]).await?;
        recent.drain(..recent.len().saturating_sub(CARRIED_REQUEST_BYTES));
    }
}

async fn connected_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let connecting = TcpStream::connect(listener.local_addr()?);
    let (connected, accepted) = tokio::join!(connecting, listener.accept());
    Ok((connected?, accepted?.0))
}

async fn forwarded(upstream: &mut TcpStream, expected: &[u8]) -> io::Result<()> {
    let mut received = vec![0; expected.len()];
    upstream.read_exact(&mut received).await?;
    assert_eq!(received, expected);
    Ok(())
}

/// A marker that TCP delivers in two reads arms the intercept, and a marker
/// an earlier request already carried does not arm a later intercept.
#[tokio::test]
async fn a_marker_split_across_reads_arms_the_intercept() -> Result<()> {
    let (mut client, proxy_client) = connected_pair().await?;
    let (proxy_upstream, mut upstream) = connected_pair().await?;
    let intercept = Mutex::new(None);
    let armed = Mutex::new(None);
    let (seen_request, _received) = oneshot::channel();
    *intercept.lock() = Some((b"FOR SHARE".as_slice(), seen_request));
    let relay = relay_requests(
        proxy_client.into_split().0,
        proxy_upstream.into_split().1,
        &intercept,
        &armed,
    );
    let requests = async {
        client.write_all(b"SELECT 1 FOR SH").await?;
        forwarded(&mut upstream, b"SELECT 1 FOR SH").await?;
        assert!(armed.lock().is_none());
        client.write_all(b"ARE").await?;
        forwarded(&mut upstream, b"ARE").await?;
        assert!(armed.lock().take().is_some(), "the split marker arms");

        let (seen_request, _received) = oneshot::channel();
        *intercept.lock() = Some((b"FOR SHARE".as_slice(), seen_request));
        client.write_all(b"SELECT 2").await?;
        forwarded(&mut upstream, b"SELECT 2").await?;
        assert!(
            armed.lock().is_none(),
            "an earlier request's marker does not arm"
        );
        io::Result::Ok(())
    };
    tokio::select! {
        relayed = relay => Err(eyre!("the relay stopped: {relayed:?}")),
        checked = requests => Ok(checked?),
    }
}

async fn relay_responses(
    mut upstream: tcp::OwnedReadHalf,
    mut client: tcp::OwnedWriteHalf,
    intercept: &Mutex<Option<oneshot::Sender<()>>>,
    armed: &Mutex<Option<oneshot::Sender<()>>>,
    silent: &AtomicBool,
) -> io::Result<()> {
    loop {
        let tag = upstream.read_u8().await?;
        let length = upstream.read_u32().await?;
        let payload_length = length.checked_sub(4).ok_or(io::ErrorKind::InvalidData)?;
        let mut payload = vec![0; usize::try_from(payload_length).map_err(io::Error::other)?];
        upstream.read_exact(&mut payload).await?;
        if tag == b'C' {
            let withheld = armed.lock().take().or_else(|| {
                (payload == b"COMMIT\0")
                    .then(|| intercept.lock().take())
                    .flatten()
            });
            if let Some(withheld) = withheld {
                let _ = withheld.send(());
                return std::future::pending().await;
            }
        }
        client.write_u8(tag).await?;
        client.write_u32(length).await?;
        client.write_all(&payload).await?;
        if tag == b'Z' && silent.load(Ordering::Acquire) {
            return std::future::pending().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn withheld_standard_fee_commit_response_requires_fencing_before_activation() -> Result<()> {
    let env = PostgresTestEnv::setup("fee_commit").await?;
    let upstream = url::Url::parse(env.write_url.expose_secret())?;
    let proxy = CommitProxy::start(&upstream).await?;
    let mut config = env.writer_config("fee-test", 2, Duration::from_secs(60));
    config.pool.database_url = proxy.proxied_url(upstream)?;
    config.pool.ssl_mode = PostgresSslMode::Disable;
    let writer = build_fee_test_writer_with_config(config).await?;
    let fence = Arc::new(PostgresFeeCommitFence::default());
    let publisher = writer.standard_fee_publisher(Arc::clone(&fence));
    let epoch = writer.visible_epoch();
    let fee = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    let response = proxy.withhold_next_commit_response();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let publication = publisher.publish_until(
        epoch,
        fee,
        Instant::now(),
        (deadline, std::future::pending(), || true),
    );
    tokio::pin!(publication);
    tokio::select! {
        outcome = &mut publication => return Err(eyre!("publication did not stall: {outcome:?}")),
        withheld = response => withheld?,
    }
    assert!(fence.try_activate(|| ()).is_none());
    let outcome = tokio::time::timeout_at(deadline + Duration::from_secs(2), publication).await?;
    assert!(matches!(
        outcome,
        Err(PostgresStoreError::WriteDeadlineElapsed { .. })
    ));
    assert!(fence.try_activate(|| ()).is_none());

    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(epoch.network, false)).await?;
    assert_eq!(snapshot.published_standard_fee().await?, Some(fee));
    tokio::time::timeout(Duration::from_secs(3), writer.renew_lease()).await??;
    assert_blocked_invalidation_preserves_lease_renewal(&env, &writer, &publisher).await?;
    assert!(fence.try_activate(|| ()).is_none());
    publisher
        .resolve_unknown_commit(tokio::time::Instant::now() + Duration::from_secs(3))
        .await?;
    assert_eq!(fence.try_activate(|| ()), Some(()));
    assert_eq!(snapshot.published_standard_fee().await?, None);
    assert!(publisher.publish(epoch, fee, Instant::now()).await?);
    assert_eq!(snapshot.published_standard_fee().await?, Some(fee));
    env.cleanup().await
}

async fn assert_blocked_invalidation_preserves_lease_renewal(
    env: &PostgresTestEnv,
    writer: &PostgresCanonicalWriter,
    publisher: &zinder_postgres::PostgresStandardFeePublisher,
) -> Result<()> {
    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    let pid = lock.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    lock.batch_execute(&format!(
        "LOCK TABLE {}.canonical_standard_fee IN ROW EXCLUSIVE MODE",
        env.schema_name,
    ))
    .await?;
    let invalidate =
        publisher.resolve_unknown_commit(tokio::time::Instant::now() + Duration::from_secs(2));
    tokio::pin!(invalidate);
    tokio::select! {
        outcome = &mut invalidate => return Err(eyre!("invalidation did not block: {outcome:?}")),
        blocked = wait_for_fee_test_blocker(&lock, pid) => blocked?,
    }
    tokio::time::timeout(Duration::from_secs(3), writer.renew_lease()).await??;
    assert!(matches!(
        invalidate.await,
        Err(PostgresStoreError::WriteDeadlineElapsed { .. })
    ));
    lock.rollback().await?;
    driver.abort();
    Ok(())
}
