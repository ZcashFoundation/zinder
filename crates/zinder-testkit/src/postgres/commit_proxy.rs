use std::{io, sync::Arc};

use eyre::{Result, eyre};
use parking_lot::Mutex;
use secrecy::{ExposeSecret as _, SecretString};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, tcp},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
};

enum CommitFault {
    Withhold(oneshot::Sender<()>),
    WithholdWrite(oneshot::Sender<()>),
    DisconnectAfterNotice(&'static str, oneshot::Sender<()>),
}

/// Relays unencrypted PostgreSQL test connections and intercepts commit acknowledgements.
pub struct CommitProxy {
    writer_url: SecretString,
    intercept: Arc<Mutex<Option<CommitFault>>>,
    relay: JoinHandle<io::Result<()>>,
}

impl CommitProxy {
    /// Starts a loopback proxy for a disposable database reached over TCP.
    pub async fn start(database_url: &SecretString) -> Result<Self> {
        let mut url = url::Url::parse(database_url.expose_secret())?;
        let host = url
            .host_str()
            .ok_or_else(|| eyre!("missing postgres host"))?;
        let upstream = (host.to_owned(), url.port().unwrap_or(5432));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        url.set_ip_host(address.ip())
            .map_err(|()| eyre!("could not set proxy host"))?;
        url.set_port(Some(address.port()))
            .map_err(|()| eyre!("could not set proxy port"))?;
        let intercept = Arc::new(Mutex::new(None));
        let intercepted_commit = Arc::clone(&intercept);
        let relay = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (client, _) = accepted?;
                        let endpoint = upstream.clone();
                        let intercept = Arc::clone(&intercepted_commit);
                        connections.spawn(async move {
                            let upstream = TcpStream::connect(endpoint).await?;
                            client.set_nodelay(true)?;
                            upstream.set_nodelay(true)?;
                            let (mut client_read, client_write) = client.into_split();
                            let (upstream_read, mut upstream_write) = upstream.into_split();
                            tokio::select! {
                                copied = tokio::io::copy(&mut client_read, &mut upstream_write) => copied.map(|_| ()),
                                relayed = relay_responses(upstream_read, client_write, &intercept) => relayed,
                            }
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            writer_url: SecretString::from(url.to_string()),
            intercept,
            relay,
        })
    }

    /// Returns the proxied connection URL. Disable TLS on the test client.
    #[must_use]
    pub fn writer_url(&self) -> SecretString {
        self.writer_url.clone()
    }

    /// Signals the next commit and leaves its connection open without answering.
    #[must_use]
    pub fn withhold_next_commit_response(&self) -> oneshot::Receiver<()> {
        let (seen_commit, received) = oneshot::channel();
        *self.intercept.lock() = Some(CommitFault::Withhold(seen_commit));
        received
    }

    /// Like [`Self::withhold_next_commit_response`], for the next transaction
    /// that inserted, updated, or deleted rows.
    #[must_use]
    pub fn withhold_next_write_commit_response(&self) -> oneshot::Receiver<()> {
        let (seen_commit, received) = oneshot::channel();
        *self.intercept.lock() = Some(CommitFault::WithholdWrite(seen_commit));
        received
    }

    /// Disconnects before acknowledging the commit of a transaction that emitted
    /// the specified PostgreSQL notice. Unrelated connections continue normally.
    #[must_use]
    pub fn disconnect_on_commit_after_notice(
        &self,
        message: &'static str,
    ) -> oneshot::Receiver<()> {
        let (seen_commit, received) = oneshot::channel();
        *self.intercept.lock() = Some(CommitFault::DisconnectAfterNotice(message, seen_commit));
        received
    }
}

impl Drop for CommitProxy {
    fn drop(&mut self) {
        self.relay.abort();
    }
}

async fn relay_responses(
    mut upstream: tcp::OwnedReadHalf,
    mut client: tcp::OwnedWriteHalf,
    intercept: &Mutex<Option<CommitFault>>,
) -> io::Result<()> {
    let mut marked = false;
    let mut wrote = false;
    loop {
        let tag = upstream.read_u8().await?;
        let length = upstream.read_u32().await?;
        let payload_length = length.checked_sub(4).ok_or(io::ErrorKind::InvalidData)?;
        let mut payload = vec![0; usize::try_from(payload_length).map_err(io::Error::other)?];
        upstream.read_exact(&mut payload).await?;
        if tag == b'N'
            && let Some(CommitFault::DisconnectAfterNotice(message, _)) = intercept.lock().as_ref()
        {
            marked |= payload
                .split(|byte| *byte == 0)
                .any(|field| field.strip_prefix(b"M") == Some(message.as_bytes()));
        }
        if tag == b'C' {
            wrote |= [&b"INSERT "[..], b"UPDATE ", b"DELETE "]
                .iter()
                .any(|command| payload.starts_with(command));
        }
        if tag == b'C' && payload == b"COMMIT\0" {
            let fault = intercept.lock().take_if(|fault| match fault {
                CommitFault::Withhold(_) => true,
                CommitFault::WithholdWrite(_) => wrote,
                CommitFault::DisconnectAfterNotice(..) => marked,
            });
            match fault {
                Some(
                    CommitFault::Withhold(seen_commit) | CommitFault::WithholdWrite(seen_commit),
                ) => {
                    let _ = seen_commit.send(());
                    return std::future::pending().await;
                }
                Some(CommitFault::DisconnectAfterNotice(_, seen_commit)) => {
                    let _ = seen_commit.send(());
                    return Ok(());
                }
                None => {}
            }
        }
        if tag == b'Z' && payload == b"I" {
            marked = false;
            wrote = false;
        }
        client.write_u8(tag).await?;
        client.write_u32(length).await?;
        client.write_all(&payload).await?;
    }
}
