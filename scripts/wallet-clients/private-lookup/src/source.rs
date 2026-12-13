//! Build a single branch from Zinder's epoch-pinned, all-pool compact feed.
use crate::dataset::Dataset;
use crate::{
    MAX_TIP, START, TIP_TIMEOUT,
    records::{Bodies, needs_body},
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::net::SocketAddrV4;
use tokio_stream::StreamExt;
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_client::{
    BlockHeight, BlockHeightRange, BlockSelector, ChainEpochPin, ChainSnapshot,
    CompactBlockArtifact, Network, RemoteChainIndex, TxStatus,
};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};

pub(crate) struct WriterReadiness {
    node: ZebraJsonRpcSource,
    client: reqwest::Client,
    readiness: String,
}

#[derive(Deserialize)]
struct Readiness {
    mode: String,
    network: String,
    status: String,
    current_height: u32,
}

impl Readiness {
    fn confirms(&self, pin: ChainEpochPin, node_hash: zinder_client::BlockHash) -> bool {
        self.mode == "index"
            && self.network == "zcash-regtest"
            && self.status == "ready"
            && self.current_height == pin.visible_tip_height.value()
            && node_hash == pin.visible_tip_hash
    }
}

impl WriterReadiness {
    pub fn new(ops: SocketAddrV4, node_rpc: &str) -> Result<Self> {
        ensure!(
            node_rpc == "node:39232"
                || node_rpc
                    .parse::<SocketAddrV4>()
                    .is_ok_and(|addr| addr.ip().is_loopback() && addr.port() != 0),
            "use a loopback node address with a nonzero port or the fixture's node:39232"
        );
        ensure!(
            ops.ip().is_loopback() && ops.port() != 0,
            "use a loopback index ops address with a nonzero port"
        );
        Ok(Self {
            node: ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                format!("http://{node_rpc}"),
                NodeAuth::None,
                TIP_TIMEOUT,
            )?,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(TIP_TIMEOUT)
                .build()?,
            readiness: format!("http://{ops}/readyz"),
        })
    }

    pub async fn check(&self, pin: ChainEpochPin) -> Result<()> {
        let response = self.client.get(&self.readiness).send().await?;
        ensure!(response.status() == 200, "Regtest index is not ready");
        let ready: Readiness = serde_json::from_slice(&response.bytes().await?)?;
        // Writer readiness reports only height. WalletQuery may still expose
        // the displaced block after a same-height reorganization.
        let node_hash = self.node.fetch_block_hash(pin.visible_tip_height).await?;
        ensure!(
            ready.confirms(pin, node_hash),
            "Regtest writer, node, and wallet endpoint disagree on the published tip"
        );
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Chain {
    pub dataset: Dataset,
    blocks: Vec<CompactBlockArtifact>,
}

impl Chain {
    pub fn new(dataset: Dataset) -> Self {
        Self {
            dataset,
            blocks: Vec::new(),
        }
    }

    pub fn after(&self, height: u64) -> &[CompactBlockArtifact] {
        &self.blocks[height.saturating_sub(self.dataset.parent().0) as usize..]
    }

    pub fn truncate(&mut self, height: u64) {
        self.blocks
            .truncate(height.saturating_sub(self.dataset.parent().0) as usize);
    }

    pub fn tip(&self) -> u64 {
        self.dataset.parent().0 + self.blocks.len() as u64
    }

    pub fn block_hash(&self, height: u64) -> BlockHash {
        let (base, _) = self.dataset.parent();
        let hash = if height == 0 {
            self.dataset.network().genesis_hash()
        } else if height == base {
            self.blocks[0].previous_block_hash()
        } else {
            self.blocks[(height - base - 1) as usize].block_hash()
        };
        BlockHash::from_internal_bytes(hash.as_bytes())
    }

    pub fn hash(&self, height: u64) -> String {
        self.block_hash(height).to_display_hex()
    }

    pub fn append(&mut self, block: CompactBlockArtifact) -> Result<()> {
        let previous = match self.blocks.last() {
            Some(last) => last.block_hash().as_bytes(),
            None => *BlockHash::from_display_hex(self.dataset.parent().1)?.internal_bytes(),
        };
        ensure!(
            u64::from(block.height().value()) == self.tip() + 1
                && block.previous_block_hash().as_bytes() == previous,
            "compact blocks do not link to the expected chain"
        );
        self.blocks.push(block);
        Ok(())
    }

    pub fn pin(&self) -> Option<ChainEpochPin> {
        self.blocks
            .last()
            .map(|b| ChainEpochPin::new(b.height(), b.block_hash()))
    }

    async fn agrees(
        &self,
        snapshot: &ChainSnapshot<&RemoteChainIndex>,
        height: u32,
    ) -> Result<bool> {
        if height == 0 {
            return Ok(true);
        }
        let block = &self.blocks[height as usize - 1];
        let epoch = snapshot.chain_epoch();
        let hash = if height == epoch.visible_tip_height.value() {
            epoch.visible_tip_hash
        } else {
            snapshot
                .block_id_by_selector(BlockSelector::Height(block.height()))
                .await?
                .hash
        };
        Ok(hash == block.block_hash())
    }

    // A taller tip can have displaced the old tip too. Find the last shared
    // block under the same pin used to download the replacement.
    pub async fn changes(
        &self,
        snapshot: &ChainSnapshot<&RemoteChainIndex>,
        sealed: u64,
    ) -> Result<Changes> {
        let epoch = snapshot.chain_epoch();
        let end = epoch.visible_tip_height;
        ensure!(
            self.dataset == Dataset::Regtest
                && epoch.network == Network::ZcashRegtest
                && (START..=MAX_TIP).contains(&u64::from(end.value()))
                && epoch.settled_tip_height <= end,
            "expected Zcash Regtest height {START} through {MAX_TIP}"
        );
        let mut common = u32::try_from(self.tip())?.min(end.value());
        if !self.agrees(snapshot, common).await? {
            let mut hi = common;
            common = 0;
            while common + 1 < hi {
                let mid = common + (hi - common) / 2;
                if self.agrees(snapshot, mid).await? {
                    common = mid;
                } else {
                    hi = mid;
                }
            }
        }
        ensure!(
            u64::from(common) >= sealed,
            "replacement crosses sealed PIR history"
        );
        let mut blocks = Vec::new();
        if common < end.value() {
            let range = BlockHeightRange::inclusive(BlockHeight::new(common + 1), end);
            let mut stream = snapshot.compact_blocks_in_range(range).await?;
            while let Some(block) = stream.next().await {
                ensure!(
                    blocks.len() < (end.value() - common) as usize,
                    "range exceeded its pin"
                );
                blocks.push(block.context("read pinned compact range")?);
            }
        }
        let mut bodies = Bodies::new();
        let first = self.dataset.first();
        for block in blocks
            .iter()
            .filter(|block| u64::from(block.height().value()) >= first)
        {
            for tx in block.transactions().iter().filter(|tx| needs_body(tx)) {
                let TxStatus::Mined(mined) = snapshot.transaction_by_id(tx.transaction_id).await?
                else {
                    anyhow::bail!("missing pinned mixed transaction")
                };
                let loc = mined.location;
                ensure!(
                    loc.block_height == block.height()
                        && loc.block_hash == block.block_hash()
                        && u64::from(loc.tx_index_in_block) == tx.index
                        && loc.transaction_id == tx.transaction_id,
                    "mixed transaction does not belong to the pinned block"
                );
                let raw = mined
                    .raw_transaction_bytes
                    .context("mixed transaction requires full bytes")?;
                ensure!(
                    bodies
                        .insert(tx.transaction_id, (block.height(), raw))
                        .is_none(),
                    "repeated mixed transaction"
                );
            }
        }
        Ok(Changes {
            bodies,
            common: u64::from(common),
            blocks,
            pin: epoch.pin(),
            settled: u64::from(epoch.settled_tip_height.value()),
            settled_hash: BlockHash::from_internal_bytes(epoch.settled_tip_hash.as_bytes()),
        })
    }
}

pub(crate) struct Changes {
    pub common: u64,
    pub blocks: Vec<CompactBlockArtifact>,
    pub bodies: Bodies,
    pub pin: ChainEpochPin,
    pub settled: u64,
    pub settled_hash: BlockHash,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ready_reader_cannot_substitute_for_the_writer_at_the_same_height() {
        let hash = zinder_client::BlockHash::from_bytes([1; 32]);
        let pin = ChainEpochPin::new(BlockHeight::new(100), hash);
        let mut response = Readiness {
            mode: "index".into(),
            network: "zcash-regtest".into(),
            status: "ready".into(),
            current_height: 100,
        };
        assert!(response.confirms(pin, hash));
        assert!(!response.confirms(pin, zinder_client::BlockHash::from_bytes([2; 32])));
        response.current_height = 101;
        assert!(!response.confirms(pin, hash));
        response.current_height = 100;
        response.mode = "serve".into();
        assert!(!response.confirms(pin, hash));
        response.mode = "index".into();
        response.status = "not_ready".into();
        assert!(!response.confirms(pin, hash));
        response.status = "ready".into();
        response.network = "zcash-testnet".into();
        assert!(!response.confirms(pin, hash));
    }
}
