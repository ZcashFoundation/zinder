//! Capability preflight for a remote endpoint.

use std::sync::Arc;

use super::{RemoteChainIndex, RemoteClientOptions, RemoteOpenOptions};
use crate::{Capability, IndexerError};

impl RemoteChainIndex {
    /// Connects to a native query endpoint and checks, before returning, that
    /// it serves the expected network, a supported contract revision, and
    /// every capability in `required`.
    ///
    /// A server that falls short fails with one
    /// [`IndexerError::IncompatibleServer`] that lists every missing
    /// capability and any unsupported contract revision, so a plugin learns
    /// at startup everything the server cannot do for it.
    ///
    /// The handle keeps `required`. Each channel it opens later, such as
    /// after a transport failure, must meet the same requirements before any
    /// call uses it, so a server that lost a capability fails again rather
    /// than answering from a stale check. The handle caches only which
    /// capabilities a channel advertises; it reads coverage that moves with
    /// the chain, such as tips and retained ranges, from each response.
    ///
    /// ```no_run
    /// use zinder_client::{Capability, IndexerError, Network, RemoteChainIndex, RemoteOpenOptions};
    ///
    /// # async fn example() -> Result<(), IndexerError> {
    /// let index = RemoteChainIndex::connect_and_preflight(
    ///     RemoteOpenOptions {
    ///         endpoint: "https://zinder.example:443".to_owned(),
    ///         network: Network::ZcashMainnet,
    ///     },
    ///     &[Capability::FollowBlocks, Capability::BlockIdBySelector],
    /// )
    /// .await?;
    /// # let _ = index;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect_and_preflight(
        options: RemoteOpenOptions,
        required: &[Capability],
    ) -> Result<Self, IndexerError> {
        Self::connect_and_preflight_with_options(options, RemoteClientOptions::default(), required)
            .await
    }

    /// [`Self::connect_and_preflight`] with explicit TLS, proxy, or read
    /// retry settings.
    pub async fn connect_and_preflight_with_options(
        options: RemoteOpenOptions,
        client_options: RemoteClientOptions,
        required: &[Capability],
    ) -> Result<Self, IndexerError> {
        let mut index = Self::connect_with_options(options, client_options)?;
        let mut unique = Vec::with_capacity(required.len());
        for capability in required {
            if !unique.contains(capability) {
                unique.push(capability.clone());
            }
        }
        index.required = Some(Arc::from(unique));
        index.admit_channel(true).await?;
        Ok(index)
    }
}
