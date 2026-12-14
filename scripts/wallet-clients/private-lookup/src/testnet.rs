//! Replay only the bounded public inputs. The wallet receives a different,
//! shielded-only file and cannot reach the public RPC endpoint.
pub(crate) mod capture;
pub(crate) mod follow;
mod remote;
pub(crate) mod scan;

use crate::{
    dataset::{Dataset::Testnet, TESTNET_END, TESTNET_HASH},
    publication::{Publication, State},
    records::{Bodies, Records},
    source::Chain,
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use std::{path::Path, sync::Arc};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CompactBlock, CompactChainMetadata, CompactSaplingOutput,
    CompactSaplingSpend, CompactShieldedAction, CompactTransaction, CompactTransactionData,
    CompactTransparentInput, CompactTransparentOutput, TransactionId,
};
use zinder_proto::compat::lightwalletd::{self, CompactOrchardAction, CompactTx, RawTransaction};
use zinder_source::decode::decode_transaction;

fn fixed<const N: usize>(v: Vec<u8>) -> Result<[u8; N]> {
    v.as_slice()
        .try_into()
        .context("unexpected compact field size")
}

fn action(a: CompactOrchardAction) -> Result<CompactShieldedAction> {
    Ok(CompactShieldedAction {
        nullifier: fixed(a.nullifier)?,
        commitment: fixed(a.cmx)?,
        ephemeral_key: fixed(a.ephemeral_key)?,
        ciphertext: fixed(a.ciphertext)?,
    })
}

fn transaction(tx: CompactTx) -> Result<CompactTransaction> {
    let scan = CompactTransactionData {
        // lightwalletd encodes an unknown fee as zero.
        fee_zat: (tx.fee != 0).then_some(u64::from(tx.fee)),
        sapling_spends: tx
            .spends
            .into_iter()
            .map(|s| {
                Ok(CompactSaplingSpend {
                    nullifier: fixed(s.nf)?,
                })
            })
            .collect::<Result<_>>()?,
        sapling_outputs: tx
            .outputs
            .into_iter()
            .map(|o| {
                Ok(CompactSaplingOutput {
                    commitment: fixed(o.cmu)?,
                    ephemeral_key: fixed(o.ephemeral_key)?,
                    ciphertext: fixed(o.ciphertext)?,
                })
            })
            .collect::<Result<_>>()?,
        orchard_actions: tx.actions.into_iter().map(action).collect::<Result<_>>()?,
        ironwood_actions: tx
            .ironwood_actions
            .into_iter()
            .map(action)
            .collect::<Result<_>>()?,
        transparent_inputs: tx
            .vin
            .into_iter()
            .map(|i| {
                Ok(CompactTransparentInput {
                    previous_transaction_id: TransactionId::from_bytes(fixed(i.prevout_txid)?),
                    previous_output_index: i.prevout_index,
                })
            })
            .collect::<Result<_>>()?,
        transparent_outputs: tx
            .vout
            .into_iter()
            .map(|o| CompactTransparentOutput {
                value_zat: o.value,
                script_pub_key: o.script_pub_key,
            })
            .collect(),
    };
    Ok(CompactTransaction {
        index: tx.index,
        transaction_id: TransactionId::from_bytes(fixed(tx.txid)?),
        data: scan,
    })
}

pub(super) fn block(b: lightwalletd::CompactBlock) -> Result<CompactBlock> {
    let sizes = b.chain_metadata.context("missing compact tree sizes")?;
    Ok(CompactBlock::new(
        BlockId::new(
            BlockHeight::new(b.height.try_into()?),
            BlockHash::from_bytes(fixed(b.hash)?),
        ),
        BlockHash::from_bytes(fixed(b.prev_hash)?),
        b.time,
        b.vtx.into_iter().map(transaction).collect::<Result<_>>()?,
        CompactChainMetadata {
            sapling_commitment_tree_size: sizes.sapling_commitment_tree_size,
            orchard_commitment_tree_size: sizes.orchard_commitment_tree_size,
            ironwood_commitment_tree_size: sizes.ironwood_commitment_tree_size,
        },
    )?)
}

fn transactions(mut bytes: &[u8]) -> Result<Bodies> {
    let mut bodies = Bodies::new();
    while !bytes.is_empty() {
        let raw = RawTransaction::decode_length_delimited(&mut bytes)?;
        ensure!(
            (1..=TESTNET_END).contains(&raw.height),
            "unmined or future transaction"
        );
        let txid = decode_transaction(&raw.data)?.transaction_id();
        let at = BlockHeight::new(raw.height.try_into()?);
        ensure!(
            bodies.insert(txid, (at, raw.data)).is_none(),
            "duplicate Testnet transaction"
        );
    }
    Ok(bodies)
}

pub(crate) fn replay(path: &Path) -> Result<Arc<Publication>> {
    let mut chain = Chain::new(Testnet);
    let bodies = transactions(&std::fs::read(path.join("transactions.pb"))?)?;
    let wire = std::fs::read(path.join("blocks.pb"))?;
    let mut blocks = wire.as_slice();
    while !blocks.is_empty() {
        let compact = lightwalletd::CompactBlock::decode_length_delimited(&mut blocks)?;
        chain.append(block(compact)?)?;
    }
    ensure!(
        chain.tip() == TESTNET_END && chain.hash(TESTNET_END) == TESTNET_HASH,
        "incomplete or conflicting Testnet sample"
    );
    let records = Records::load(&chain, bodies)?;
    State::replay(&chain, &records, TESTNET_END - 1_000)
}
