use super::remote::Remote;
use crate::{
    Follower, Shared, Status, dataset::Dataset::LiveTestnet, journal, publication::State, router,
    shutdown, source::Changes,
};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::UnixListener, time::sleep};
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_client::{BlockHeight, VisibleTipPin};

const SETTLEMENT: u64 = 1_000;
const POLL: Duration = Duration::from_secs(15);

pub(super) fn parent() -> Result<[u8; 32]> {
    Ok(*BlockHash::from_display_hex(LiveTestnet.parent().1)?.internal_bytes())
}

pub(super) async fn common_height(
    remote: &mut Remote,
    mut high: u64,
    sealed: u64,
    hash: impl Fn(u64) -> [u8; 32],
) -> Result<u64> {
    let base = LiveTestnet.parent().0;
    let mut low = base.max(sealed);
    ensure!(high >= low, "Testnet tip is below sealed history");
    if high == base {
        return Ok(base);
    }
    if remote.hash(high).await? == hash(high) {
        return Ok(high);
    }
    ensure!(
        low < high && (low == base || remote.hash(low).await? == hash(low)),
        "replacement crosses sealed Testnet history"
    );
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if remote.hash(mid).await? == hash(mid) {
            low = mid;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

async fn changes(remote: &mut Remote, state: &State, pin: VisibleTipPin) -> Result<Changes> {
    let end = u64::from(pin.visible_tip_height.value());
    let base = LiveTestnet.parent().0;
    ensure!(end >= LiveTestnet.first(), "Testnet behind coverage");
    let common = common_height(remote, end.min(state.chain.tip()), state.sealed(), |h| {
        *state.chain.block_hash(h).internal_bytes()
    })
    .await?;
    let previous = if common == base {
        parent()?
    } else {
        *state.chain.block_hash(common).internal_bytes()
    };
    let raw = remote
        .blocks(
            common + 1..=end,
            previous,
            &pin.visible_tip_hash.as_bytes(),
            true,
        )
        .await?;
    let blocks = raw
        .into_iter()
        .map(super::block)
        .collect::<Result<Vec<_>>>()?;
    let requests = state.records.required_bodies(&blocks)?;
    let mut bodies = crate::records::Bodies::new();
    if requests.len() > 5 {
        eprintln!("Checking {} public transaction bodies", requests.len());
    }
    for (id, at) in requests {
        let body = remote
            .transaction(id.as_bytes(), at, LiveTestnet.first())
            .await?;
        bodies.insert(id, (BlockHeight::new(body.height.try_into()?), body.data));
    }
    let settled = end.saturating_sub(SETTLEMENT).max(base);
    let settled_hash = if settled == base {
        BlockHash::from_internal_bytes(parent()?)
    } else if settled <= common {
        state.chain.block_hash(settled)
    } else {
        BlockHash::from_internal_bytes(
            blocks[(settled - common - 1) as usize]
                .block_hash()
                .as_bytes(),
        )
    };
    ensure!(
        remote.hash(end).await? == pin.visible_tip_hash.as_bytes(),
        "Testnet branch changed during download"
    );
    Ok(Changes {
        common,
        blocks,
        bodies,
        pin,
        settled,
        settled_hash,
    })
}

// A crash can leave a valid first publication before the wallet checks its lag.
// Hold it again until the journal contains a later publication.
fn bootstrap_limit(through: Option<u64>, checkpoint: Option<u64>) -> Result<Option<u64>> {
    if let (Some(limit), Some(height)) = (through, checkpoint) {
        ensure!(
            height >= limit,
            "checkpoint predates the requested bootstrap"
        );
        return Ok((height == limit).then_some(limit));
    }
    Ok(through)
}

impl Follower {
    fn open_live(path: PathBuf) -> Result<Self> {
        let db = journal::open_for(Some(&path), LiveTestnet)?;
        let state =
            State::restore_for(&db, LiveTestnet).context("verify the Testnet checkpoint")?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            state: Some(state),
        })
    }

    async fn publish_live(
        &mut self,
        remote: &mut Remote,
        status: &Shared,
        through: Option<u64>,
        checkpoint: Option<u64>,
    ) -> Result<()> {
        if self.state.is_none() {
            let db = self.db.clone();
            self.state = Some(
                tokio::task::spawn_blocking(move || State::restore_for(&db.lock(), LiveTestnet))
                    .await??,
            );
        }
        let target = remote.target(through).await?;
        let pin = VisibleTipPin::new(
            BlockHeight::new(target.height.try_into()?),
            zinder_client::BlockHash::from_bytes(target.hash.as_slice().try_into()?),
        );
        let state = self.state.as_ref().context("missing Testnet branch")?;
        let updated = state.published().is_none_or(|p| p.pin != pin);
        if updated {
            *status.write() = Status::Updating;
            let changes = changes(remote, state, pin).await?;
            let db = self.db.clone();
            let state = self.state.take().context("missing Testnet state")?;
            self.state = Some(
                tokio::task::spawn_blocking(move || {
                    state.advance(&mut db.lock(), changes, crate::Withhold::Nothing)
                })
                .await??,
            );
        }
        let current = self
            .state
            .as_ref()
            .and_then(State::published)
            .context("missing Testnet publication")?;
        ensure!(current.pin == pin, "unexpected Testnet checkpoint");
        let joining = !matches!(*status.read(), Status::Ready(_));
        if joining {
            // A new block during a long bootstrap is harmless if our anchor is
            // still on its branch. The wallet checks against its own tip.
            if updated {
                ensure!(
                    remote.hash(target.height).await? == target.hash.as_slice(),
                    "Testnet changed during publication"
                );
            }
            println!(
                "{}",
                json!({
                    "publication": current.coverage,
                    "restored": current.restored,
                    "checkpoint": checkpoint,
                    "reads": std::mem::take(&mut remote.reads),
                    "version": remote.info.version,
                    "commit": remote.info.git_commit,
                })
            );
            *status.write() = Status::Ready(current.clone());
        }
        Ok(())
    }

    async fn follow_live(mut self, status: Shared, bootstrap_through: Option<u64>) -> Result<()> {
        let checkpoint = self
            .state
            .as_ref()
            .and_then(State::published)
            .map(|p| p.coverage.height);
        let through = bootstrap_limit(bootstrap_through, checkpoint)?;
        let mut backoff = POLL;
        let mut connection = None;
        loop {
            let refresh = async {
                let remote = match &mut connection {
                    Some(remote) => remote,
                    None => connection.insert(Remote::connect().await?),
                };
                self.publish_live(remote, &status, through, checkpoint)
                    .await
            }
            .await;
            match refresh {
                Ok(()) => {
                    backoff = POLL;
                    sleep(POLL).await;
                }
                Err(error) => {
                    connection = None;
                    *status.write() = Status::Unavailable;
                    let pushback = error
                        .downcast_ref::<tonic::Status>()
                        .and_then(|s| s.metadata().get("grpc-retry-pushback-ms"))
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .map(Duration::from_millis)
                        .unwrap_or_default();
                    eprintln!("Testnet publication unavailable: {error:#}");
                    sleep(backoff.max(pushback)).await;
                    backoff = (backoff * 2).min(Duration::from_secs(120));
                }
            }
        }
    }
}

/// Follow Testnet using a private local socket and a resumable state file.
pub async fn serve(state: PathBuf, socket: PathBuf, bootstrap_through: Option<u64>) -> Result<()> {
    let socket = UnixListener::bind(socket).context("bind a new local Testnet socket")?;
    let status = Arc::new(RwLock::new(Status::Starting));
    let app = router(status.clone());
    let follow = async move {
        let follower = tokio::task::spawn_blocking(move || Follower::open_live(state)).await??;
        follower.follow_live(status, bootstrap_through).await
    };
    tokio::select! {
        outcome=axum::serve(socket,app).into_future()=>outcome?,
        outcome=follow=>return outcome,
        outcome=shutdown()=>outcome?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_later_commit_skips_the_bootstrap_limit() -> Result<()> {
        assert_eq!(bootstrap_limit(None, None)?, None);
        assert_eq!(bootstrap_limit(None, Some(7))?, None);
        assert_eq!(bootstrap_limit(Some(7), None)?, Some(7));
        assert_eq!(bootstrap_limit(Some(7), Some(7))?, Some(7));
        assert_eq!(bootstrap_limit(Some(7), Some(8))?, None);
        assert!(bootstrap_limit(Some(7), Some(6)).is_err());
        Ok(())
    }

    #[test]
    fn initialized_headless_state_bootstraps_and_damaged_state_fails_closed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let headless = |name: &str| -> Result<PathBuf> {
            let path = dir.path().join(name);
            drop(journal::open_for(Some(&path), LiveTestnet)?);
            Ok(path)
        };
        let path = headless("publisher.sqlite")?;
        let follower = Follower::open_live(path.clone())?;
        let state = follower.state.as_ref().context("missing initial state")?;
        assert!(state.published().is_none());
        assert!(Follower::open_live(path).is_err());

        for (mutation, reason) in [
            (
                "INSERT INTO blocks VALUES (1, x'00', x'00')",
                "missing publisher checkpoint",
            ),
            (
                "INSERT INTO head VALUES (1, x'7b7d', zeroblob(32))",
                "corrupt publisher checkpoint",
            ),
        ] {
            let path = headless("damaged.sqlite")?;
            rusqlite::Connection::open(&path)?.execute(mutation, [])?;
            let err = Follower::open_live(path.clone())
                .err()
                .context("accepted damaged state")?;
            assert!(format!("{err:#}").contains(reason), "{err:#}");
            assert!(path.try_exists()?);
            std::fs::remove_file(&path)?;
        }
        Ok(())
    }
}
