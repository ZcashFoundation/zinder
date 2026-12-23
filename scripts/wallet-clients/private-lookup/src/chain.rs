//! Only the publisher sees transparent compact fields. The wallet verifies
//! the publication against its own chain of shielded compact blocks.
use anyhow::{Context, Result, ensure};
use prost::Message;
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_private_wallet_regtest::{
    MAX_TIP, START,
    dataset::{Dataset, TESTNET_END, TESTNET_HASH},
    is_shielded_only_block,
};
use zinder_proto::compat::lightwalletd::{BlockId, BlockRange, ChainSpec, CompactBlock, PoolType};

const RANGE: usize = 5_000;

fn bytes(s: &[u8]) -> Result<[u8; 32]> {
    s.try_into().context("expected 32-byte identifier")
}

// The external OHTTP client opens the responses and preserves gRPC framing.
fn frame<M: Message + Default>(wire: &mut &[u8]) -> Result<M> {
    let (header, bytes) = wire.split_at_checked(5).context("missing gRPC header")?;
    ensure!(header[0] == 0, "expected identity encoding");
    let size = u32::from_be_bytes(header[1..].try_into()?) as usize;
    let (body, rest) = bytes.split_at_checked(size).context("short gRPC body")?;
    *wire = rest;
    Ok(M::decode(body)?)
}

pub struct Chain {
    pub dataset: Dataset,
    hashes: Vec<BlockHash>,
}

impl Chain {
    pub async fn read(attempts: &crate::observer::Attempts) -> Result<Self> {
        let mut rpc = attempts.client(false).await?;
        let tip = rpc.get_latest_block(ChainSpec {}).await?.into_inner();
        ensure!(
            (START..=MAX_TIP).contains(&tip.height),
            "unexpected regtest tip"
        );
        let pools = [PoolType::Sapling, PoolType::Orchard, PoolType::Ironwood];
        let mut blocks = Vec::new();
        for start in (1..=tip.height).step_by(RANGE) {
            let request = BlockRange {
                start: Some(BlockId {
                    height: start,
                    hash: vec![],
                }),
                end: Some(BlockId {
                    height: (start + RANGE as u64 - 1).min(tip.height),
                    hash: vec![],
                }),
                pool_types: pools.iter().copied().map(i32::from).collect(),
            };
            let mut stream = rpc.get_block_range(request).await?.into_inner();
            while let Some(block) = stream.message().await? {
                ensure!(blocks.len() < tip.height as usize);
                blocks.push(block);
            }
        }
        Self::validate(Dataset::Regtest, tip, blocks)
    }

    pub fn relayed(mut wire: &[u8]) -> Result<Self> {
        let tip = frame(&mut wire)?;
        let mut blocks = Vec::new();
        while !wire.is_empty() {
            ensure!(blocks.len() < MAX_TIP as usize);
            blocks.push(frame(&mut wire)?);
        }
        Self::validate(Dataset::Regtest, tip, blocks)
    }

    pub fn testnet(mut wire: &[u8]) -> Result<Self> {
        let dataset = Dataset::Testnet;
        let mut blocks = Vec::new();
        for _ in dataset.first()..=TESTNET_END {
            blocks.push(CompactBlock::decode_length_delimited(&mut wire)?);
        }
        ensure!(wire.is_empty(), "unexpected blocks after Testnet anchor");
        let tip = BlockId {
            height: TESTNET_END,
            hash: BlockHash::from_display_hex(TESTNET_HASH)?
                .internal_bytes()
                .to_vec(),
        };
        Self::validate(dataset, tip, blocks)
    }

    pub fn live(mut wire: &[u8]) -> Result<Self> {
        let mut blocks = Vec::new();
        while !wire.is_empty() {
            blocks.push(CompactBlock::decode_length_delimited(&mut wire)?);
        }
        let last = blocks.last().context("missing live Testnet scan")?;
        let tip = BlockId {
            height: last.height,
            hash: last.hash.clone(),
        };
        Self::validate(Dataset::LiveTestnet, tip, blocks)
    }

    fn validate(dataset: Dataset, tip: BlockId, blocks: Vec<CompactBlock>) -> Result<Self> {
        let (base, parent) = dataset.parent();
        ensure!(
            tip.height >= dataset.first()
                && blocks.len() as u64 + base == tip.height
                && blocks.last().is_some_and(|b| b.hash == tip.hash),
            "inconsistent tip"
        );
        let mut hashes = vec![BlockHash::from_display_hex(parent)?];
        for block in &blocks {
            ensure!(
                is_shielded_only_block(block),
                "wallet received transparent fields outside PIR"
            );
            ensure!(
                block.height == base + hashes.len() as u64
                    && Some(&BlockHash::from_internal_bytes(bytes(&block.prev_hash)?))
                        == hashes.last(),
                "compact blocks do not link to the expected chain"
            );
            hashes.push(BlockHash::from_internal_bytes(bytes(&block.hash)?));
        }
        Ok(Self { dataset, hashes })
    }

    pub fn tip(&self) -> u64 {
        self.dataset.parent().0 + self.hashes.len() as u64 - 1
    }

    pub fn hash(&self, height: u64) -> String {
        self.hashes[(height - self.dataset.parent().0) as usize].to_display_hex()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_proto::compat::lightwalletd::CompactTx;

    fn transparent_field_variants() -> [CompactTx; 4] {
        [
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
        ]
    }

    #[test]
    fn regtest_wallet_checks_its_parent_and_rejects_transparent_data() -> Result<()> {
        let dataset = Dataset::Regtest;
        let (base, parent) = dataset.parent();
        let mut blocks = Vec::new();
        let mut previous = BlockHash::from_display_hex(parent)?
            .internal_bytes()
            .to_vec();
        for height in base + 1..=dataset.first() {
            let hash = vec![height as u8; 32];
            blocks.push(CompactBlock {
                height,
                hash: hash.clone(),
                prev_hash: previous,
                ..Default::default()
            });
            previous = hash;
        }
        let tip = BlockId {
            height: dataset.first(),
            hash: previous,
        };
        let chain = Chain::validate(dataset, tip.clone(), blocks.clone())?;
        assert_eq!(chain.hash(base), parent);
        assert_eq!(chain.tip(), tip.height);
        blocks[0].prev_hash.reverse();
        assert!(Chain::validate(dataset, tip.clone(), blocks.clone()).is_err());
        blocks[0].prev_hash.reverse();
        for tx in transparent_field_variants() {
            let mut candidate = blocks.clone();
            candidate
                .last_mut()
                .context("missing compact block")?
                .vtx
                .push(tx);
            assert!(Chain::validate(dataset, tip.clone(), candidate).is_err());
        }
        Ok(())
    }

    #[test]
    fn testnet_wallet_checks_its_parent_and_rejects_transparent_data() -> Result<()> {
        let dataset = Dataset::Testnet;
        let (base, parent) = dataset.parent();
        let tip = BlockId {
            height: dataset.first(),
            hash: vec![1; 32],
        };
        let mut block = CompactBlock {
            height: tip.height,
            hash: tip.hash.clone(),
            prev_hash: BlockHash::from_display_hex(parent)?
                .internal_bytes()
                .to_vec(),
            ..Default::default()
        };
        let chain = Chain::validate(dataset, tip.clone(), vec![block.clone()])?;
        assert_eq!(chain.hash(base), parent);
        assert_eq!(chain.tip(), tip.height);
        block.prev_hash.reverse();
        assert!(Chain::validate(dataset, tip.clone(), vec![block.clone()]).is_err());
        block.prev_hash.reverse();
        for tx in transparent_field_variants() {
            let mut candidate = block.clone();
            candidate.vtx.push(tx);
            assert!(Chain::validate(dataset, tip.clone(), vec![candidate]).is_err());
        }
        Ok(())
    }

    #[test]
    fn relayed_frames_require_complete_uncompressed_messages() {
        for bytes in [
            &[0, 0, 0, 0][..],
            &[0, 0, 0, 0, 3, 8, 1],
            &[1, 0, 0, 0, 2, 8, 1],
        ] {
            assert!(frame::<BlockId>(&mut &*bytes).is_err());
        }
    }
}
