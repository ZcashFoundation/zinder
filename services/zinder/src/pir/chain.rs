use reqwest::Url;
use tonic::Code;
use zinder_core::{
    BlockHash, Network,
    wire::{decode_internal_block_hash, encode_bip70_chain_name},
};
use zinder_proto::compat::lightwalletd::{
    BlockId, ChainSpec, CompactBlock, Empty, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_runtime::{AuthenticatedChannel, connect_zinder_grpc};

use super::Problem;

pub(super) struct Chain {
    pub(super) tip: u64,
    tip_hash: BlockHash,
    client: CompactTxStreamerClient<AuthenticatedChannel>,
}

impl Chain {
    pub(super) async fn connect(base: &Url, network: Network) -> Result<Self, Problem> {
        let channel = connect_zinder_grpc(base.as_str(), None)
            .await
            .map_err(|_| Problem::RpcUnavailable)?;
        let mut client = CompactTxStreamerClient::new(channel);
        let server = client
            .get_lightd_info(Empty {})
            .await
            .map_err(|_| Problem::RpcUnavailable)?
            .into_inner();
        // Testnet and Regtest share a BIP70 name. The publication's genesis and
        // the block at its terminal height distinguish them even on a checkpoint.
        if server.chain_name != encode_bip70_chain_name(network) {
            return Err(Problem::WrongNetwork);
        }
        let tip = client
            .get_latest_block(ChainSpec {})
            .await
            .map_err(|_| Problem::RpcUnavailable)?
            .into_inner();
        Ok(Self {
            tip: tip.height,
            tip_hash: tip_hash(network, &tip)?,
            client,
        })
    }

    pub(super) async fn hash(&self, height: u64) -> Result<BlockHash, Problem> {
        if height == self.tip {
            return Ok(self.tip_hash);
        }
        if height == 0 || height > self.tip {
            return Err(Problem::MissingBlock);
        }
        let block = self
            .client
            .clone()
            .get_block(BlockId {
                height,
                ..BlockId::default()
            })
            .await
            .map_err(|status| {
                if matches!(status.code(), Code::NotFound | Code::OutOfRange) {
                    Problem::MissingBlock
                } else {
                    Problem::RpcUnavailable
                }
            })?
            .into_inner();
        block_hash(height, &block)
    }
}

fn tip_hash(network: Network, tip: &BlockId) -> Result<BlockHash, Problem> {
    u32::try_from(tip.height).map_err(|_| Problem::InvalidBlock)?;
    let hash = decode_internal_block_hash(&tip.hash).map_err(|_| Problem::InvalidBlock)?;
    if tip.height == 0 && hash != network.genesis_hash() {
        return Err(Problem::WrongNetwork);
    }
    Ok(hash)
}

fn block_hash(height: u64, block: &CompactBlock) -> Result<BlockHash, Problem> {
    if block.height != height {
        return Err(Problem::InvalidBlock);
    }
    decode_internal_block_hash(&block.hash).map_err(|_| Problem::InvalidBlock)
}

#[cfg(test)]
mod tests;
