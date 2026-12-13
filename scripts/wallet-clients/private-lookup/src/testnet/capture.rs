use super::remote::{ENDPOINT, Remote};
use crate::dataset::{Dataset::Testnet, TESTNET_END, TESTNET_HASH};
use anyhow::{Result, ensure};
use prost::Message;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_proto::compat::lightwalletd::CompactBlock;

fn encode(blocks: &[CompactBlock]) -> Result<Vec<u8>> {
    let mut wire = vec![];
    for block in blocks {
        block.encode_length_delimited(&mut wire)?;
    }
    Ok(wire)
}

/// Read the fixed historical sample into an empty directory for offline replay.
pub async fn capture(directory: &Path) -> Result<()> {
    let mut rpc = Remote::connect().await?;
    ensure!(
        rpc.info.block_height >= TESTNET_END,
        "Testnet is behind the sample"
    );
    let parent = *BlockHash::from_display_hex(Testnet.parent().1)?.internal_bytes();
    let terminal = BlockHash::from_display_hex(TESTNET_HASH)?;
    let public = rpc
        .blocks(
            Testnet.first()..=TESTNET_END,
            parent,
            terminal.internal_bytes(),
            true,
        )
        .await?;
    let wallet = rpc
        .blocks(
            Testnet.first()..=TESTNET_END,
            parent,
            terminal.internal_bytes(),
            false,
        )
        .await?;
    ensure!(
        public.iter().zip(&wallet).all(|(p, w)| p.hash == w.hash),
        "Testnet ranges disagree"
    );
    let mut seen = BTreeSet::new();
    let mut requests = BTreeMap::new();
    for b in &public {
        for t in &b.vtx {
            let txid: [u8; 32] = t.txid.as_slice().try_into()?;
            for input in &t.vin {
                let previous: [u8; 32] = input.prevout_txid.as_slice().try_into()?;
                if !seen.contains(&previous) {
                    requests.insert(previous, None);
                }
            }
            ensure!(seen.insert(txid), "repeated transaction");
            if t.index != 0
                && (!t.vin.is_empty() || !t.vout.is_empty())
                && !(t.outputs.is_empty()
                    && t.spends.is_empty()
                    && t.actions.is_empty()
                    && t.ironwood_actions.is_empty())
            {
                requests.insert(txid, Some(b.height));
            }
        }
    }
    let previous = requests.values().filter(|h| h.is_none()).count();
    let count = requests.len();
    ensure!(
        previous == 36 && count == 343,
        "unexpected public range contents"
    );
    let mut bodies = vec![];
    for (txid, at) in requests {
        let raw = rpc.transaction(txid, at, Testnet.first()).await?;
        raw.encode_length_delimited(&mut bodies)?;
    }
    let publisher = directory.join("publisher");
    fs::create_dir(&publisher)?;
    fs::write(publisher.join("blocks.pb"), encode(&public)?)?;
    fs::write(publisher.join("transactions.pb"), bodies)?;
    fs::write(directory.join("wallet.pb"), encode(&wallet)?)?;
    fs::write(
        directory.join("capture.json"),
        serde_json::to_vec(&json!({
            "endpoint": ENDPOINT, "version": rpc.info.version, "commit": rpc.info.git_commit,
            "first":Testnet.first(), "height":TESTNET_END, "hash":TESTNET_HASH,
            "blocks":public.len(), "mixed":count - previous, "previous_transactions":previous,
            "capture_rpc":{"GetLightdInfo":1, "GetBlockRange":rpc.reads.get_block_range, "GetTransaction":count}
        }))?,
    )?;
    Ok(())
}
