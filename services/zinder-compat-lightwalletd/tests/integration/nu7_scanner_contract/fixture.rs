use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{BlockHeight, Network, NetworkUpgradeActivations};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, WalletServingStoreFixture,
    sample_regtest_upgrade_activations, with_note_commitments,
};

/// First height with an active Orchard pool (NU5).
pub(super) const ORCHARD_ACTIVATION_HEIGHT: u32 = 20;
/// First height with an active Ironwood pool (NU6.3).
pub(super) const IRONWOOD_ACTIVATION_HEIGHT: u32 = 60;
/// NU7 activation height, which adds no pool.
pub(super) const NU7_ACTIVATION_HEIGHT: u32 = 100;
/// Visible tip of the shared chain. Tree-state checkpoints exist at heights 100
/// and 200 and at the tip.
pub(super) const TIP_HEIGHT: u32 = 205;

/// Activation table that crosses NU5, NU6.3 (Ironwood), and NU7 inside one
/// short chain.
pub(super) fn scanner_activations() -> eyre::Result<NetworkUpgradeActivations> {
    let activations = sample_regtest_upgrade_activations()
        .activations()
        .iter()
        .map(|activation| {
            let activation_height = match activation.name.as_str() {
                "NU5" | "NU6" | "NU6.1" | "NU6.2" => BlockHeight::new(ORCHARD_ACTIVATION_HEIGHT),
                "NU6.3" => BlockHeight::new(IRONWOOD_ACTIVATION_HEIGHT),
                "NU7" => BlockHeight::new(NU7_ACTIVATION_HEIGHT),
                _ => activation.activation_height,
            };
            zinder_core::NetworkUpgradeActivation {
                activation_height,
                ..activation.clone()
            }
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// A regtest chain of `tip_height` blocks whose compact blocks carry note
/// commitments in every active pool.
pub(super) fn scanner_chain(
    activations: &NetworkUpgradeActivations,
    tip_height: u32,
) -> eyre::Result<ChainFixture> {
    with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(tip_height),
        activations,
    )
}

/// A production serving pair over a fixture chain.
///
/// Blocks at or below the settled height are served from settled segments
/// (the direct-frame path). Blocks above it are served from the live tail (the
/// artifact path).
pub(super) struct ServedChain {
    pub(super) query: WalletServingQuery<()>,
    _store: WalletServingStoreFixture,
}

pub(super) fn serve(
    chain: &ChainFixture,
    activations: &NetworkUpgradeActivations,
    tip_height: u32,
    settled_height: u32,
) -> eyre::Result<ServedChain> {
    serve_baseline(
        &CanonicalBaseline::new(chain)
            .through(BlockHeight::new(tip_height))
            .with_settled_tip(BlockHeight::new(settled_height)),
        activations,
    )
}

pub(super) fn serve_baseline(
    baseline: &CanonicalBaseline<'_>,
    activations: &NetworkUpgradeActivations,
) -> eyre::Result<ServedChain> {
    let mut store =
        CanonicalWriterFixture::publish(baseline, activations)?.into_serving_store_fixture()?;
    let (canonical, wallet) = store.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    Ok(ServedChain {
        query: WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair)),
        _store: store,
    })
}

/// A real gRPC listener serving the lightwalletd compat surface.
pub(super) struct CompatListener {
    endpoint: String,
    task: JoinHandle<()>,
}

impl CompatListener {
    pub(super) async fn start<QueryApi>(query: QueryApi) -> eyre::Result<Self>
    where
        QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let server = LightwalletdGrpcAdapter::new(query).into_server();
        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(server)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        Ok(Self { endpoint, task })
    }

    pub(super) async fn channel(&self) -> eyre::Result<Channel> {
        Ok(Channel::from_shared(self.endpoint.clone())?
            .connect()
            .await?)
    }

    pub(super) async fn client(&self) -> eyre::Result<CompactTxStreamerClient<Channel>> {
        Ok(CompactTxStreamerClient::new(self.channel().await?))
    }
}

impl Drop for CompatListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A `BlockRange` request over `start..=end` that selects no pool.
pub(super) fn block_range(start: u32, end: u32) -> lightwalletd::BlockRange {
    lightwalletd::BlockRange {
        start: Some(block_id_at(start)),
        end: Some(block_id_at(end)),
        pool_types: Vec::new(),
    }
}

pub(super) fn block_id_at(height: u32) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height: u64::from(height),
        hash: Vec::new(),
    }
}

/// Reads one server-streaming call to its end, failing on any non-`OK` end.
pub(super) async fn collect_stream<Message>(
    mut stream: tonic::Streaming<Message>,
) -> eyre::Result<Vec<Message>> {
    let mut messages = Vec::new();
    while let Some(message) = stream.message().await? {
        messages.push(message);
    }
    Ok(messages)
}
