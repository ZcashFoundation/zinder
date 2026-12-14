//! Clients of the two native services one query listener serves.

use tonic::{
    codegen::{Body, Bytes, StdError},
    transport::{Channel, Endpoint},
};
use zinder_proto::v1::{
    chain::chain_index_client::ChainIndexClient, wallet::wallet_index_client::WalletIndexClient,
};

/// `ChainIndex` and `WalletIndex` clients that share one channel to a native
/// query listener.
#[derive(Clone, Debug)]
pub struct NativeIndexClients<T = Channel> {
    /// Client of `zinder.v1.chain.ChainIndex`.
    pub chain: ChainIndexClient<T>,
    /// Client of `zinder.v1.wallet.WalletIndex`.
    pub wallet: WalletIndexClient<T>,
}

impl NativeIndexClients<Channel> {
    /// Connects one channel to `endpoint` and builds both clients over it.
    ///
    /// # Errors
    ///
    /// Returns the transport error when `endpoint` is not a valid URI or the
    /// connection fails.
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, tonic::transport::Error> {
        let channel = Endpoint::from_shared(endpoint.into())?.connect().await?;
        Ok(Self::new(channel))
    }
}

impl<T> NativeIndexClients<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    /// Builds both clients over `channel`.
    #[must_use]
    pub fn new(channel: T) -> Self {
        Self {
            chain: ChainIndexClient::new(channel.clone()),
            wallet: WalletIndexClient::new(channel),
        }
    }
}
