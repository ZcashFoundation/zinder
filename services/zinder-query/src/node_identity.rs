//! The build identity observed by one endpoint's background probe.

use std::future::Future;

use parking_lot::RwLock;
use zinder_source::{BroadcastNodeProbe, NodeBuildIdentity};

#[derive(Default)]
pub(crate) struct CachedNodeIdentity(RwLock<Option<NodeBuildIdentity>>);

impl CachedNodeIdentity {
    pub(crate) fn get(&self) -> Option<NodeBuildIdentity> {
        self.0.read().clone()
    }

    /// Refreshes during the probe's idle interval. A slow metadata RPC yields
    /// to the next verification, and an unavailable endpoint loses its identity.
    pub(crate) async fn refresh_until(
        &self,
        source: Option<&impl BroadcastNodeProbe>,
        next_probe: impl Future<Output = ()>,
    ) {
        let mut next_probe = std::pin::pin!(next_probe);
        let identity = if let Some(source) = source {
            tokio::select! {
                () = &mut next_probe => {
                    *self.0.write() = None;
                    return;
                }
                identity = source.fetch_build_identity() => identity.ok(),
            }
        } else {
            None
        };
        *self.0.write() =
            identity.filter(|node| !node.build.is_empty() || !node.subversion.is_empty());
        next_probe.await;
    }
}
