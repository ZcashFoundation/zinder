//! Only the public range determines which transactions the publisher fetches.
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use zinder_proto::compat::lightwalletd::{
    BlockId, BlockRange, ChainSpec, CompactBlock, Empty, LightdInfo, PoolType, RawTransaction,
    TxFilter, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_source::decode::decode_transaction;

pub(super) const ENDPOINT: &str = "https://testnet.lwd.zfnd.org:443";
const RANGE: usize = 5_000;

#[derive(Default, Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Reads {
    get_lightd_info: usize,
    get_latest_block: usize,
    pub get_block_range: usize,
    get_transaction: usize,
}

pub(super) struct Remote {
    rpc: CompactTxStreamerClient<Channel>,
    pub info: LightdInfo,
    pub reads: Reads,
}

fn block(height: u64) -> Option<BlockId> {
    Some(BlockId {
        height,
        hash: vec![],
    })
}

fn validate_chunk_block(b: &CompactBlock, height: u64, publisher: bool) -> Result<()> {
    ensure!(
        b.height == height && b.hash.len() == 32 && b.prev_hash.len() == 32,
        "wrong Testnet height or hash"
    );
    if !publisher {
        ensure!(
            crate::is_shielded_only_block(b),
            "transparent fields in the wallet scan"
        );
    }
    Ok(())
}

impl Remote {
    pub async fn connect() -> Result<Self> {
        let channel = Endpoint::from_static(ENDPOINT)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .tls_config(ClientTlsConfig::new().with_native_roots())?
            .connect()
            .await?;
        let mut rpc = CompactTxStreamerClient::new(channel);
        let server = rpc.get_lightd_info(Empty {}).await?.into_inner();
        ensure!(server.chain_name == "test", "expected Testnet");
        Ok(Self {
            rpc,
            info: server,
            reads: Reads {
                get_lightd_info: 1,
                ..Default::default()
            },
        })
    }

    pub async fn target(&mut self, through: Option<u64>) -> Result<BlockId> {
        self.reads.get_latest_block += 1;
        let tip = self.rpc.get_latest_block(ChainSpec {}).await?.into_inner();
        ensure!(
            tip.height <= u64::from(u32::MAX) && tip.hash.len() == 32,
            "invalid Testnet tip"
        );
        if let Some(height) = through {
            ensure!(
                (crate::dataset::Dataset::LiveTestnet.first()..=tip.height).contains(&height),
                "requested height outside Testnet coverage"
            );
            if height < tip.height {
                return Ok(BlockId {
                    height,
                    hash: self.hash(height).await?.to_vec(),
                });
            }
        }
        Ok(tip)
    }

    pub async fn hash(&mut self, height: u64) -> Result<[u8; 32]> {
        self.chunk(height, height, false)
            .await?
            .pop()
            .context("missing anchor")?
            .hash
            .as_slice()
            .try_into()
            .context("invalid Testnet block hash")
    }

    async fn chunk(&mut self, start: u64, end: u64, publisher: bool) -> Result<Vec<CompactBlock>> {
        // The channel timeout ends at the response headers. Include the
        // final stream message even for a single anchor block.
        timeout(
            Duration::from_secs(90),
            self.read_chunk(start, end, publisher),
        )
        .await
        .context("Testnet block stream timed out")?
    }

    async fn read_chunk(
        &mut self,
        start: u64,
        end: u64,
        publisher: bool,
    ) -> Result<Vec<CompactBlock>> {
        let mut pools = vec![PoolType::Sapling, PoolType::Orchard, PoolType::Ironwood];
        if publisher {
            pools.push(PoolType::Transparent);
        }
        self.reads.get_block_range += 1;
        let mut stream = self
            .rpc
            .get_block_range(BlockRange {
                start: block(start),
                end: block(end),
                pool_types: pools.into_iter().map(i32::from).collect(),
            })
            .await?
            .into_inner();
        let mut blocks = Vec::new();
        for height in start..=end {
            let b = stream.message().await?.context("short Testnet range")?;
            validate_chunk_block(&b, height, publisher)?;
            blocks.push(b);
        }
        ensure!(stream.message().await?.is_none(), "extra Testnet block");
        Ok(blocks)
    }

    pub async fn blocks(
        &mut self,
        heights: std::ops::RangeInclusive<u64>,
        mut parent: [u8; 32],
        terminal: &[u8],
        publisher: bool,
    ) -> Result<Vec<CompactBlock>> {
        let mut range = vec![];
        let end = *heights.end();
        for first in heights.step_by(RANGE) {
            let last = (first + RANGE as u64 - 1).min(end);
            for b in self.chunk(first, last, publisher).await? {
                ensure!(b.prev_hash == parent, "broken Testnet link at {}", b.height);
                parent = b.hash.as_slice().try_into()?;
                range.push(b);
            }
        }
        ensure!(parent == terminal, "unexpected Testnet terminal hash");
        Ok(range)
    }

    pub async fn transaction(
        &mut self,
        txid: [u8; 32],
        at: Option<u64>,
        first: u64,
    ) -> Result<RawTransaction> {
        sleep(Duration::from_millis(200)).await;
        self.reads.get_transaction += 1;
        let raw = self
            .rpc
            .get_transaction(TxFilter {
                hash: txid.to_vec(),
                ..Default::default()
            })
            .await?
            .into_inner();
        ensure!(
            at.map_or_else(|| (1..first).contains(&raw.height), |h| h == raw.height)
                && decode_transaction(&raw.data)?.transaction_id().as_bytes() == txid,
            "wrong Testnet body"
        );
        Ok(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_proto::compat::lightwalletd::CompactTx;

    #[test]
    fn shielded_remote_scan_rejects_every_transparent_field() -> Result<()> {
        let base = CompactBlock {
            height: 100,
            hash: vec![1; 32],
            prev_hash: vec![2; 32],
            ..Default::default()
        };
        validate_chunk_block(&base, 100, false)?;
        for tx in [
            CompactTx {
                vin: vec![Default::default()],
                ..Default::default()
            },
            CompactTx {
                vout: vec![Default::default()],
                ..Default::default()
            },
            CompactTx {
                pq_vin: vec![Default::default()],
                ..Default::default()
            },
            CompactTx {
                pq_vout: vec![Default::default()],
                ..Default::default()
            },
        ] {
            let mut candidate = base.clone();
            candidate.vtx.push(tx);
            assert!(validate_chunk_block(&candidate, 100, false).is_err());
        }
        Ok(())
    }
}
