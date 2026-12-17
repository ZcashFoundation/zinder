//! A `PostgreSQL` query whose server stops answering while it opens the
//! store keeps waiting, as it does for a store the writer has not built.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use eyre::{ensure, eyre};
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, tcp},
    task::{JoinHandle, JoinSet},
};
use zinder_core::{BlockHeight, Network};
use zinder_postgres::{PostgresReaderConfig, PostgresSslMode};
use zinder_query::{WalletServingReadiness, open_postgres_canonical};
use zinder_runtime::{Readiness, ReadinessCause};
use zinder_store::RawBlobRetention;
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{ReaderHarness, canonical::chain};
use super::PostgresReaderHarness;

/// The read deadline of the stalled reader, which bounds each probe.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(1);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_postgres_query_waits_out_a_server_that_stops_answering() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let baseline = CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(2));
    let harness = PostgresReaderHarness::publish(&baseline, &sample_regtest_upgrade_activations())?;
    let database_url = harness.schema.reader_database_url()?;
    let proxy = SilentProxy::start(&database_url).await?;
    let mut pool = harness.schema.reader_pool_config()?;
    pool.database_url = proxy.url(&database_url)?.into();
    pool.ssl_mode = PostgresSslMode::Disable;
    pool.statement_timeout = STATEMENT_TIMEOUT;
    let config =
        PostgresReaderConfig::new(pool, Arc::clone(&harness.blob_store), Network::ZcashRegtest);
    let readiness = Readiness::default();
    let serving_readiness = WalletServingReadiness::new(readiness.clone());

    let opening = open_postgres_canonical(&config, baseline.reorg_policy()?, &serving_readiness);
    tokio::pin!(opening);
    // Several read deadlines pass with no answer. The open keeps waiting
    // and reports syncing instead of failing.
    if let Ok(opened) = tokio::time::timeout(STATEMENT_TIMEOUT * 4, &mut opening).await {
        return Err(eyre!(
            "the open ended while the server gave no answer: {:?}",
            opened.err()
        ));
    }
    let cause = readiness.report().cause;
    ensure!(
        matches!(cause, ReadinessCause::Syncing { .. }),
        "a waiting open reports syncing: {cause:?}"
    );

    proxy.answer();
    tokio::time::timeout(Duration::from_secs(10), opening).await??;
    Ok(())
}

/// A relay to `PostgreSQL` that, until [`Self::answer`], lets each new
/// connection open and then forwards nothing more to it.
struct SilentProxy {
    address: SocketAddr,
    silent: Arc<AtomicBool>,
    relay: JoinHandle<io::Result<()>>,
}

impl SilentProxy {
    async fn start(database_url: &str) -> eyre::Result<Self> {
        let (_, upstream, _) = authority(database_url)?;
        let upstream = if upstream
            .rsplit_once(':')
            .is_some_and(|(_, port)| port.parse::<u16>().is_ok())
        {
            upstream.to_owned()
        } else {
            format!("{upstream}:5432")
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let silent = Arc::new(AtomicBool::new(true));
        let silenced = Arc::clone(&silent);
        let relay = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (client, _) = accepted?;
                        let upstream = upstream.clone();
                        let silent = Arc::clone(&silenced);
                        connections.spawn(async move {
                            let server = TcpStream::connect(upstream).await?;
                            // Each relayed message is several small writes.
                            client.set_nodelay(true)?;
                            server.set_nodelay(true)?;
                            let (mut client_read, client_write) = client.into_split();
                            let (server_read, mut server_write) = server.into_split();
                            tokio::select! {
                                sent = io::copy(&mut client_read, &mut server_write) => sent.map(drop),
                                answered = relay_answers(server_read, client_write, &silent) => answered,
                            }
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            address,
            silent,
            relay,
        })
    }

    /// `database_url` with its host and port replaced by this relay's.
    fn url(&self, database_url: &str) -> eyre::Result<String> {
        let (credentials, _, path) = authority(database_url)?;
        Ok(format!("{credentials}@{}{path}", self.address))
    }

    /// Relays every answer to connections opened from now on.
    fn answer(&self) {
        self.silent.store(false, Ordering::Release);
    }
}

impl Drop for SilentProxy {
    fn drop(&mut self) {
        self.relay.abort();
    }
}

/// The part of `database_url` before its host, its host and port, and the
/// rest after them.
fn authority(database_url: &str) -> eyre::Result<(&str, &str, &str)> {
    let (credentials, rest) = database_url
        .split_once('@')
        .ok_or_else(|| eyre!("the database URL names no credentials"))?;
    let (upstream, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
    Ok((credentials, upstream, path))
}

/// Relays `PostgreSQL` messages from `server` to `client`, and stops after
/// the first ready-for-query message while `silent` is set.
async fn relay_answers(
    mut server: tcp::OwnedReadHalf,
    mut client: tcp::OwnedWriteHalf,
    silent: &AtomicBool,
) -> io::Result<()> {
    let stalls = silent.load(Ordering::Acquire);
    loop {
        let tag = server.read_u8().await?;
        let length = server.read_u32().await?;
        let payload_length = length.checked_sub(4).ok_or(io::ErrorKind::InvalidData)?;
        let mut payload = vec![0; usize::try_from(payload_length).map_err(io::Error::other)?];
        server.read_exact(&mut payload).await?;
        client.write_u8(tag).await?;
        client.write_u32(length).await?;
        client.write_all(&payload).await?;
        if tag == b'Z' && stalls {
            return std::future::pending().await;
        }
    }
}
