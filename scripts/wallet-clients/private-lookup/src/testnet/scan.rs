//! The wallet's only public reads are shielded compact blocks and the tip.
use super::{
    follow::{common_height, parent},
    remote::Remote,
};
use crate::dataset::Dataset::LiveTestnet;
use anyhow::{Result, ensure};
use prost::Message;
use serde_json::{Value, json};
use std::{io::Write, path::Path};
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_proto::compat::lightwalletd::CompactBlock;

fn anchors(mut wire: &[u8]) -> Result<Vec<([u8; 32], usize)>> {
    let mut checkpoints = vec![(parent()?, 0)];
    let base = LiveTestnet.parent().0;
    let size = wire.len();
    while !wire.is_empty() {
        let block = CompactBlock::decode_length_delimited(&mut wire)?;
        ensure!(
            block.height == base + checkpoints.len() as u64
                && checkpoints
                    .last()
                    .is_some_and(|(hash, _)| block.prev_hash == *hash)
                && crate::is_shielded_only_block(&block),
            "invalid cached Testnet wallet scan"
        );
        checkpoints.push((block.hash.as_slice().try_into()?, size - wire.len()));
    }
    Ok(checkpoints)
}

/// Append newly accepted shielded blocks, replacing a displaced suffix.
pub async fn scan(path: &Path, through: Option<u64>) -> Result<Value> {
    let mut remote = Remote::connect().await?;
    let tip = remote.target(through).await?;
    let end = tip.height;
    ensure!(
        end >= LiveTestnet.first(),
        "Testnet is behind the requested scan"
    );
    let hash: [u8; 32] = tip.hash.as_slice().try_into()?;
    let base = LiveTestnet.parent().0;
    let previous = if path.try_exists()? {
        std::fs::read(path)?
    } else {
        Vec::new()
    };
    let offsets = anchors(&previous)?;
    let height = base + offsets.len() as u64 - 1;
    let at = |h: u64| offsets[(h - base) as usize];
    let common = common_height(&mut remote, height.min(end), base, |h| at(h).0).await?;
    let blocks = remote
        .blocks(common + 1..=end, at(common).0, &hash, false)
        .await?;
    ensure!(
        remote.hash(end).await? == hash,
        "Testnet changed during wallet scan"
    );
    if common != height || end != height {
        let mut next = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
        next.write_all(&previous[..at(common).1])?;
        let mut suffix = Vec::new();
        for block in &blocks {
            block.encode_length_delimited(&mut suffix)?;
        }
        next.write_all(&suffix)?;
        next.flush()?;
        next.persist(path)?;
    }
    Ok(
        json!({"height":end,"hash":BlockHash::from_internal_bytes(hash).to_display_hex(),
        "previous":height,"common":common,"blocks":blocks.len(),"reads":remote.reads,
        "version":remote.info.version,"commit":remote.info.git_commit}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_proto::compat::lightwalletd::CompactTx;

    #[test]
    fn shielded_prefix_must_link_to_the_pinned_parent_and_omit_scripts() -> Result<()> {
        let mut block = CompactBlock {
            height: LiveTestnet.first(),
            prev_hash: parent()?.to_vec(),
            hash: vec![2; 32],
            ..Default::default()
        };
        let wire = block.encode_length_delimited_to_vec();
        let offsets = anchors(&wire)?;
        assert_eq!(offsets, vec![(parent()?, 0), ([2; 32], wire.len())]);
        assert!(anchors(&wire[..wire.len() - 1]).is_err());
        block.prev_hash.reverse();
        assert!(anchors(&block.encode_length_delimited_to_vec()).is_err());
        block.prev_hash.reverse();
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
            let mut candidate = block.clone();
            candidate.vtx.push(tx);
            assert!(anchors(&candidate.encode_length_delimited_to_vec()).is_err());
        }
        Ok(())
    }
}
