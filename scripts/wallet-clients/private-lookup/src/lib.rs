//! Local, bounded publisher for the private wallet integration tests.
pub mod dataset;
mod display;
mod history;
mod journal;
mod publication;
mod records;
mod source;
mod testnet;

pub use testnet::capture::capture as capture_testnet;
pub use testnet::follow::serve as follow_testnet;
pub use testnet::scan::scan as scan_testnet;

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::Request,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use parking_lot::{Mutex, RwLock};
use publication::{Publication, State};
use serde_json::json;
use source::WriterReadiness;
use std::path::PathBuf;
use std::{net::SocketAddrV4, sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};
use tower::ServiceExt;
use zinder_client::{ChainIndex, Network, RemoteChainIndex, RemoteOpenOptions};

/// Display-order hash of Regtest genesis.
pub const GENESIS: &str = "029f11d80ef9765602235e1bc9727e3eb6ba20839319f761fee920d63401e327";
/// First payment to the test signer on the fixture's activation schedule.
pub const START: u64 = 11;
/// Bound the Regtest journal and the wallet's independent scan.
pub const MAX_TIP: u64 = 24_000;
/// Default listener shared by the standalone publisher and the wallet probe.
pub const PIR_ADDRESS: &str = "127.0.0.1:19090";
/// A separate endpoint for stale and incomplete publications in negative tests.
pub const FROZEN_ADDRESS: &str = "127.0.0.1:19091";

/// Check that a compact block omits every transparent field on a shielded-only route.
pub fn is_shielded_only_block(block: &zinder_proto::compat::lightwalletd::CompactBlock) -> bool {
    block.vtx.iter().all(|tx| {
        tx.vin.is_empty() && tx.vout.is_empty() && tx.pq_vin.is_empty() && tx.pq_vout.is_empty()
    })
}
/// What a frozen negative fixture leaves out of an otherwise complete publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Withhold {
    /// Publish every history event and display record.
    Nothing,
    /// Drop the first receipt from history so its later spend cannot resolve.
    FirstReceipt,
    /// Drop the tip spend's display record and publish its history unchanged.
    TipSpendDisplay,
}

const TIP_TIMEOUT: Duration = Duration::from_secs(4);
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const REFRESH: Duration = Duration::from_secs(1);

fn source(rpc: SocketAddrV4) -> Result<RemoteChainIndex> {
    ensure!(
        rpc.ip().is_loopback() && rpc.port() != 0,
        "use a loopback RPC address with a nonzero port"
    );
    Ok(RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{rpc}"),
        network: Network::ZcashRegtest,
    })?)
}

#[derive(Clone)]
enum Status {
    Starting,
    Updating,
    Unavailable,
    Ready(Arc<Publication>),
}

fn unavailable(state: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        Json(json!({"state": state})),
    )
        .into_response()
}

impl Status {
    fn readiness(&self) -> Response {
        match self {
            Self::Starting => unavailable("starting"),
            Self::Updating => unavailable("updating"),
            Self::Unavailable => unavailable("unavailable"),
            Self::Ready(publication) => Json(json!({
                "state": "ready", "publication": publication.coverage,
            }))
            .into_response(),
        }
    }
}

type Shared = Arc<RwLock<Status>>;

fn router(status: Shared) -> Router {
    let ready = status.clone();
    Router::new()
        .route("/healthz", get(|| async { "ok\n" }))
        .route(
            "/readyz",
            get(move || async move { ready.read().readiness() }),
        )
        .fallback(move |request: Request| {
            let current = status.read().clone();
            async move {
                match current {
                    Status::Ready(publication) => publication.routes.clone().oneshot(request).await,
                    _ => Ok(current.readiness()),
                }
            }
        })
}

struct Follower {
    db: Arc<Mutex<rusqlite::Connection>>,
    state: Option<State>,
}

impl Follower {
    fn open(path: Option<PathBuf>) -> Result<Self> {
        let db = journal::open(path.as_deref())?;
        let state = State::restore(&db).context("verify saved publication")?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            state: Some(state),
        })
    }

    async fn refresh(
        &mut self,
        index: &RemoteChainIndex,
        writer: &WriterReadiness,
        status: &Shared,
    ) -> Result<()> {
        if self.state.is_none() {
            let db = self.db.clone();
            self.state =
                Some(tokio::task::spawn_blocking(move || State::restore(&db.lock())).await??);
        }
        let state = self.state.as_ref().context("missing publisher state")?;
        let snapshot = timeout(TIP_TIMEOUT, index.snapshot())
            .await
            .context("tip read timed out")??;
        let pin = snapshot.chain_epoch().pin();
        let same = state.published().filter(|p| p.pin == pin);
        if same.is_none() {
            *status.write() = Status::Updating;
        }
        writer.check(pin).await?;
        if let Some(active) = same {
            if !matches!(*status.read(), Status::Ready(_)) {
                println!("{}", serde_json::to_string(&active.coverage)?);
                *status.write() = Status::Ready(active.clone());
            }
            return Ok(());
        }
        let changes = timeout(READ_TIMEOUT, state.chain.changes(&snapshot, state.sealed()))
            .await
            .context("range read timed out")??;
        let state = self.state.take().context("missing publisher state")?;
        let db = self.db.clone();
        let state = tokio::task::spawn_blocking(move || {
            state.advance(&mut db.lock(), changes, Withhold::Nothing)
        })
        .await??;
        let candidate = state
            .published()
            .context("no publication after update")?
            .clone();
        self.state = Some(state);
        // A restored generation needs the same branch checks as a fresh one.
        writer.check(candidate.pin).await?;
        let current = timeout(TIP_TIMEOUT, index.current_epoch())
            .await
            .context("tip confirmation timed out")??;
        ensure!(
            candidate.pin.names(&current),
            "tip changed during publication"
        );
        println!("{}", serde_json::to_string(&candidate.coverage)?);
        *status.write() = Status::Ready(candidate);
        Ok(())
    }

    async fn follow(mut self, index: RemoteChainIndex, writer: WriterReadiness, status: Shared) {
        let mut failing = false;
        loop {
            match self.refresh(&index, &writer, &status).await {
                Ok(()) => failing = false,
                Err(error) => {
                    *status.write() = Status::Unavailable;
                    if !failing {
                        eprintln!("Regtest publication unavailable: {error:#}");
                    }
                    failing = true;
                }
            }
            tokio::time::sleep(REFRESH).await;
        }
    }
}

async fn shutdown() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            interrupt = tokio::signal::ctrl_c() => interrupt,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

/// Follow a local Zinder ChainIndex endpoint until the listener stops.
pub async fn serve(
    rpc: SocketAddrV4,
    index_ops: SocketAddrV4,
    node_rpc: &str,
    listen: SocketAddrV4,
    state: Option<PathBuf>,
) -> Result<()> {
    ensure!(
        listen.ip().is_loopback() && listen.port() != 0,
        "use a loopback listener with a nonzero port"
    );
    ensure!(
        rpc != listen && index_ops != listen && rpc != index_ops,
        "use separate addresses for ChainIndex, index ops, and PIR"
    );
    let index = source(rpc)?;
    let writer = WriterReadiness::new(index_ops, node_rpc)?;
    let socket = TcpListener::bind(listen)
        .await
        .context("bind Regtest publisher")?;
    let status = Arc::new(RwLock::new(Status::Starting));
    let app = router(status.clone());
    let follow = async move {
        let follower = tokio::task::spawn_blocking(move || Follower::open(state)).await??;
        eprintln!(
            "Following Zinder Regtest at {rpc}, checking {index_ops}, serving http://{listen}"
        );
        follower.follow(index, writer, status).await;
        anyhow::bail!("publisher stopped")
    };
    tokio::select! {
        outcome = axum::serve(socket, app).into_future() => outcome?,
        outcome = follow => return outcome,
        outcome = shutdown() => outcome?,
    }
    Ok(())
}

/// Serve the offline Testnet sample with the same history and display routes.
pub async fn serve_testnet(path: PathBuf) -> Result<()> {
    let publication = tokio::task::spawn_blocking(move || testnet::replay(&path)).await??;
    let socket = TcpListener::bind(PIR_ADDRESS).await?;
    println!("{}", serde_json::to_string(&publication.coverage)?);
    let status = Arc::new(RwLock::new(Status::Ready(publication)));
    axum::serve(socket, router(status)).await?;
    Ok(())
}

/// Hold one deliberately stale or incomplete publication for isolated negative tests.
pub async fn serve_frozen(withhold: Withhold) -> Result<()> {
    let index = source("127.0.0.1:9102".parse()?)?;
    let snapshot = timeout(TIP_TIMEOUT, index.snapshot()).await??;
    let state = State::default();
    let changes = timeout(READ_TIMEOUT, state.chain.changes(&snapshot, 0)).await??;
    let state = tokio::task::spawn_blocking(move || {
        state.advance(&mut journal::open(None)?, changes, withhold)
    })
    .await??;
    let publication = state.published().context("missing frozen fixture")?;
    let socket = TcpListener::bind(FROZEN_ADDRESS).await?;
    println!("{}", serde_json::to_string(&publication.coverage)?);
    axum::serve(socket, publication.routes.clone()).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
