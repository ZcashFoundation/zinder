//! Compares stored NU8 facts with a Zakura `getblock` verbosity 2 response.

use std::collections::{BTreeMap, BTreeSet};

use eyre::{Result, ensure, eyre};
use serde::Deserialize;
use zinder_canonical_facts::{CanonicalBlockFacts, CanonicalTransactionFacts};
use zinder_core::{
    BlockHeight, TransactionVersion, TransparentInputFact, TransparentLock, TransparentOutPoint,
    wire::{
        decode_rpc_transaction_id_hex, encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex,
    },
};

/// Value pool delta bundle type that carries a version 7 transaction's fee.
const FEE_BUNDLE_ID: (u32, u32) = (5, 0);

/// Value pool delta bundle type that carries a version 7 transaction's
/// [ZIP 233] NSM removal amount.
///
/// [ZIP 233]: https://zips.z.cash/zip-0233
const NSM_BUNDLE_ID: (u32, u32) = (6, 0);

/// What the node's `getblock` verbosity 2 answer says about one block.
#[derive(Deserialize)]
pub(crate) struct NodeBlock {
    pub(crate) hash: String,
    pub(crate) tx: Vec<NodeTransaction>,
}

#[derive(Deserialize)]
pub(crate) struct NodeTransaction {
    txid: String,
    version: u32,
    #[serde(default)]
    vout: Vec<NodeScriptOutput>,
    #[serde(default)]
    pqvin: Vec<NodeOutPoint>,
    #[serde(default)]
    pqvout: Vec<NodePostQuantumOutput>,
    #[serde(default, rename = "valuePoolDeltas")]
    value_pool_deltas: Vec<NodeValuePoolDelta>,
}

#[derive(Deserialize)]
struct NodeScriptOutput {
    n: u32,
}

#[derive(Deserialize)]
struct NodeOutPoint {
    txid: String,
    vout: u32,
}

#[derive(Deserialize)]
struct NodePostQuantumOutput {
    n: u32,
    #[serde(rename = "valueZat")]
    value_zat: u64,
    format: u8,
    scheme: u8,
    commitment: String,
}

#[derive(Deserialize)]
struct NodeValuePoolDelta {
    #[serde(rename = "bundleType")]
    bundle_type: u32,
    #[serde(rename = "bundleVariant")]
    bundle_variant: u32,
    #[serde(rename = "valueZat")]
    value_zat: i64,
}

impl NodeTransaction {
    pub(crate) fn spends_post_quantum_coin(&self) -> bool {
        !self.pqvin.is_empty()
    }

    /// The fee a non-coinbase version 7 transaction states, which the node
    /// reports as a non-positive fee bundle delta or omits when zero per
    /// ZIP 248.
    fn stated_fee_zat(&self) -> Result<u64> {
        let deltas = self
            .value_pool_deltas
            .iter()
            .filter(|delta| (delta.bundle_type, delta.bundle_variant) == FEE_BUNDLE_ID)
            .map(|delta| delta.value_zat)
            .collect::<Vec<_>>();
        match deltas.as_slice() {
            [] => Ok(0),
            [delta] => {
                ensure!(
                    *delta <= 0,
                    "{} reports positive ZIP 248 fee delta {delta}",
                    self.txid
                );
                Ok(u64::try_from(
                    delta
                        .checked_neg()
                        .ok_or_else(|| eyre!("fee delta overflows"))?,
                )?)
            }
            _ => Err(eyre!("{} reports {} fee bundles", self.txid, deltas.len())),
        }
    }

    /// The value a version 7 transaction removes from circulation through the
    /// [ZIP 233] NSM bundle, which the node reports as a non-positive bundle
    /// type 6, variant 0 delta.
    fn zip233_amount_zat(&self) -> Result<Option<u64>> {
        let deltas = self
            .value_pool_deltas
            .iter()
            .filter(|delta| (delta.bundle_type, delta.bundle_variant) == NSM_BUNDLE_ID)
            .map(|delta| delta.value_zat)
            .collect::<Vec<_>>();
        match deltas.as_slice() {
            [] => Ok(None),
            [delta] => {
                ensure!(
                    *delta <= 0,
                    "{} reports positive ZIP 233 NSM delta {delta}",
                    self.txid
                );
                Ok(Some(u64::try_from(
                    delta
                        .checked_neg()
                        .ok_or_else(|| eyre!("NSM delta overflows"))?,
                )?))
            }
            _ => Err(eyre!("{} reports {} NSM bundles", self.txid, deltas.len())),
        }
    }

    pub(crate) fn post_quantum_inputs(&self) -> Result<Vec<TransparentInputFact>> {
        self.pqvin
            .iter()
            .enumerate()
            .map(|(index, input)| -> Result<TransparentInputFact> {
                Ok(TransparentInputFact::new(
                    u32::try_from(index)?,
                    TransparentOutPoint::new(
                        decode_rpc_transaction_id_hex(&input.txid)?,
                        input.vout,
                    ),
                ))
            })
            .collect()
    }
}

/// What the compared chain covers.
#[derive(Default)]
pub(crate) struct Coverage {
    versions_by_height: BTreeMap<u32, BTreeSet<u32>>,
    post_quantum_outputs: usize,
    post_quantum_inputs: usize,
    stated_fees: usize,
    nsm_transactions: usize,
}

impl Coverage {
    /// Returns how many version 7 transactions carried a ZIP 233 NSM delta.
    #[cfg(test)]
    #[allow(
        dead_code,
        reason = "Used by unit tests and live comparisons; some targets compile only one."
    )]
    pub(crate) const fn nsm_transactions(&self) -> usize {
        self.nsm_transactions
    }
    pub(crate) fn assert_crosses_nu8_with_a_post_quantum_spend(
        &self,
        nu8_height: BlockHeight,
    ) -> Result<()> {
        let versions = |below: bool| {
            self.versions_by_height
                .iter()
                .filter(|(height, _)| (**height < nu8_height.value()) == below)
                .flat_map(|(_, versions)| versions.iter().copied())
                .collect::<BTreeSet<_>>()
        };
        let (before, after) = (versions(true), versions(false));
        ensure!(
            before.contains(&4) && after.contains(&7),
            "the chain needs version 4 before NU8 and version 7 after it: {before:?} then {after:?}"
        );
        ensure!(
            before.union(&after).any(|version| *version == 5)
                && before.union(&after).any(|version| *version == 6),
            "the chain needs versions 5 and 6: {before:?} then {after:?}"
        );
        ensure!(
            self.post_quantum_outputs > 0 && self.post_quantum_inputs > 0 && self.stated_fees > 0,
            "the chain after NU8 needs a funded and spent post-quantum coin: {} outputs, {} inputs, {} stated fees",
            self.post_quantum_outputs,
            self.post_quantum_inputs,
            self.stated_fees
        );
        Ok(())
    }
}

pub(crate) fn assert_stored_block_matches_node(
    facts: &CanonicalBlockFacts,
    node: &NodeBlock,
    coverage: &mut Coverage,
) -> Result<()> {
    let height = facts.block_header.height.value();
    ensure_matches(
        &encode_rpc_block_hash_hex(facts.block_header.block_hash),
        &node.hash,
        format_args!("block hash at {height}"),
    )?;
    ensure_matches(
        &facts.transactions.len(),
        &node.tx.len(),
        format_args!("transaction count at {height}"),
    )?;
    for (index, (stored, oracle)) in facts.transactions.iter().zip(&node.tx).enumerate() {
        let public_facts = &stored.public_facts;
        ensure_matches(
            &encode_rpc_transaction_id_hex(public_facts.transaction_id),
            &oracle.txid,
            format_args!("transaction {index} at {height}"),
        )?;
        ensure_matches(
            &public_facts.version.effective_version(),
            &oracle.version,
            format_args!("version of {}", oracle.txid),
        )?;
        coverage
            .versions_by_height
            .entry(height)
            .or_default()
            .insert(oracle.version);
        coverage.post_quantum_outputs += assert_stored_outputs(stored, oracle)?;
        let expected_inputs = oracle.post_quantum_inputs()?;
        ensure_matches(
            &stored.post_quantum_inputs,
            &expected_inputs,
            format_args!("post-quantum inputs of {}", oracle.txid),
        )?;
        coverage.post_quantum_inputs += expected_inputs.len();
        if public_facts.version == TransactionVersion::V7 {
            let node_zip233_amount = oracle.zip233_amount_zat()?;
            ensure_matches(
                &public_facts.zip233_amount_zat,
                &node_zip233_amount,
                format_args!("ZIP 233 NSM amount of {}", oracle.txid),
            )?;
            if node_zip233_amount.is_some() {
                coverage.nsm_transactions += 1;
            }
            if index > 0 {
                let node_fee = oracle.stated_fee_zat()?;
                ensure_matches(
                    &public_facts.explicit_fee_zat,
                    &Some(node_fee),
                    format_args!("stated fee of {}", oracle.txid),
                )?;
                coverage.stated_fees += 1;
            }
        }
    }
    Ok(())
}

/// Checks the script outputs by index and each post-quantum output at its
/// index `n` with the node's value, scheme, and commitment, and returns how
/// many post-quantum outputs it checked.
fn assert_stored_outputs(
    stored: &CanonicalTransactionFacts,
    oracle: &NodeTransaction,
) -> Result<usize> {
    ensure_matches(
        &stored.transparent_outputs.len(),
        &(oracle.vout.len() + oracle.pqvout.len()),
        format_args!("output count of {}", oracle.txid),
    )?;
    ensure_matches(
        &stored
            .transparent_outputs
            .iter()
            .filter(|output| output.script_pub_key().is_some())
            .map(|output| output.output_index)
            .collect::<Vec<_>>(),
        &oracle
            .vout
            .iter()
            .map(|output| output.n)
            .collect::<Vec<_>>(),
        format_args!("script output indexes of {}", oracle.txid),
    )?;
    for output in &oracle.pqvout {
        let matching = stored
            .transparent_outputs
            .iter()
            .filter(|stored_output| stored_output.output_index == output.n)
            .collect::<Vec<_>>();
        let [stored_output] = matching.as_slice() else {
            return Err(eyre!(
                "output {} of {} is not stored once",
                output.n,
                oracle.txid
            ));
        };
        ensure_matches(
            &stored_output.value_zat,
            &output.value_zat,
            format_args!("value of {}:{}", oracle.txid, output.n),
        )?;
        ensure_matches(
            &stored_output.lock,
            &TransparentLock::PostQuantum {
                format: output.format,
                scheme: output.scheme,
                commitment: hex::decode(&output.commitment)?
                    .try_into()
                    .map_err(|_| eyre!("a post-quantum commitment is 32 bytes"))?,
            },
            format_args!("lock of {}:{}", oracle.txid, output.n),
        )?;
    }
    Ok(oracle.pqvout.len())
}

/// Fails with `what` when the stored value differs from the node's.
///
/// A comparison returns its mismatch instead of panicking, so a test that
/// reorganized the shared node still reconsiders the blocks it invalidated.
pub(crate) fn ensure_matches<Value: PartialEq + std::fmt::Debug + ?Sized>(
    stored: &Value,
    node: &Value,
    what: impl std::fmt::Display,
) -> Result<()> {
    ensure!(stored == node, "{what}: stored {stored:?}, node {node:?}");
    Ok(())
}
