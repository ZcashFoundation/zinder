use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{BlockHeight, CompactBlockArtifact, Network, NetworkUpgradeActivations};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, WalletServingStoreFixture,
    sample_regtest_upgrade_activations, with_note_commitments,
};
use zinder_wallet_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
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

/// Pool tag in [`distinct_nullifier`] for Orchard actions.
pub(super) const ORCHARD_NULLIFIER_TAG: u8 = 2;
/// Pool tag in [`distinct_nullifier`] for Ironwood actions.
pub(super) const IRONWOOD_NULLIFIER_TAG: u8 = 3;

/// The nullifier the fixture gives action `index` of `pool_tag` at `height`,
/// so a response that moves or zeroes a nullifier differs from it.
pub(super) fn distinct_nullifier(height: u32, pool_tag: u8, index: u8) -> [u8; 32] {
    let mut nullifier = [0x5c; 32];
    nullifier[..4].copy_from_slice(&height.to_le_bytes());
    nullifier[4] = pool_tag;
    nullifier[5] = index;
    nullifier
}

/// A regtest chain of `tip_height` blocks whose compact blocks carry note
/// commitments in every active pool and distinct nullifiers.
pub(super) fn scanner_chain(
    activations: &NetworkUpgradeActivations,
    tip_height: u32,
) -> eyre::Result<ChainFixture> {
    let annotated = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(tip_height),
        activations,
    )?;
    let mut chain = annotated.clone();
    for artifact in annotated.compact_block_artifacts() {
        let mut parts = artifact.into_parts();
        let height = parts.block_id.height.value();
        for transaction in &mut parts.transactions {
            for (tag, actions) in [
                (ORCHARD_NULLIFIER_TAG, &mut transaction.data.orchard_actions),
                (
                    IRONWOOD_NULLIFIER_TAG,
                    &mut transaction.data.ironwood_actions,
                ),
            ] {
                for (index, action) in (0_u8..).zip(actions.iter_mut()) {
                    action.nullifier = distinct_nullifier(height, tag, index);
                }
            }
        }
        chain = chain.with_compact_block_artifact(CompactBlockArtifact::new(
            parts.block_id,
            parts.previous_block_hash,
            parts.time,
            parts.transactions,
            parts.chain_metadata,
        )?);
    }
    Ok(chain)
}

/// A production serving pair over a fixture chain.
///
/// Blocks at or below the settled height are served from settled rows, which
/// seal into a segment only every 4,096 blocks, and blocks above it from the
/// live tail.
pub(super) struct ServedChain {
    pub(super) query: WalletServingQuery<()>,
    pub(super) pair: Arc<WalletServingReadPair>,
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
    serve_store(
        CanonicalWriterFixture::publish(baseline, activations)?.into_serving_store_fixture()?,
    )
}

/// Opens the serving readers of a published store.
pub(super) fn serve_store(mut store: WalletServingStoreFixture) -> eyre::Result<ServedChain> {
    let (canonical, wallet) = store.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    Ok(ServedChain {
        query: WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::clone(
            &pair,
        ))),
        pair,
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
