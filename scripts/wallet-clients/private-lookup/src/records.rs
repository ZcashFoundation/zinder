use crate::{dataset::Dataset, display::SEAL, source::Chain};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use zakura_pir_publisher::transparent::{
    Block,
    display::{HeightCounts, height_counts},
    events::{ReceiveEvent, SpendEvent, TransparentEvent, Txid},
    filter::ScriptBytes,
    txid::{DisplayEntry, DisplayFacts, DisplayOutput},
};
use zinder_client::{BlockHeight, CompactBlock, Network, TransactionId};
use zinder_core::{
    CompactTransaction, CompactTransactionData, NetworkUpgradeActivations, transaction_fee_zat,
};
use zinder_source::decode::decode_transaction;

/// Bodies for the public block range, fetched by the publisher before any wallet request.
pub(crate) type Bodies = BTreeMap<TransactionId, (BlockHeight, Vec<u8>)>;

fn shielded(scan: &CompactTransactionData) -> bool {
    !(scan.sapling_spends.is_empty()
        && scan.sapling_outputs.is_empty()
        && scan.orchard_actions.is_empty()
        && scan.ironwood_actions.is_empty())
}

pub(crate) fn needs_body(tx: &CompactTransaction) -> bool {
    tx.index != 0
        && shielded(&tx.data)
        && !(tx.data.transparent_inputs.is_empty() && tx.data.transparent_outputs.is_empty())
        && tx.data.fee_zat.is_none()
}

// Live compact blocks cannot distinguish ZIP 233 from unrepresented
// post-quantum value flows. Keep their events and skip ambiguous displays.
fn candidate(tx: &CompactTransaction, spent_zat: u64) -> Result<bool> {
    let scan = &tx.data;
    if shielded(scan) {
        return Ok(true);
    }
    if scan.transparent_inputs.is_empty() || scan.transparent_outputs.is_empty() {
        return Ok(false);
    }
    let paid = scan
        .transparent_outputs
        .iter()
        .try_fold(0_u64, |sum, o| sum.checked_add(o.value_zat))
        .context("transparent amount overflow")?;
    Ok(scan
        .fee_zat
        .is_none_or(|fee| paid.checked_add(fee) == Some(spent_zat)))
}

fn mined_fee(
    tx: &CompactTransaction,
    height: BlockHeight,
    network: Network,
    raw: &[u8],
    spent: &[DisplayOutput],
) -> Result<Option<u64>> {
    let decoded = decode_transaction(raw)?;
    let mut compact = decoded.compact_transaction_data()?;
    compact.fee_zat = tx.data.fee_zat;
    ensure!(
        decoded.transaction_id() == tx.transaction_id && compact == tx.data,
        "mined transaction disagrees with the compact block"
    );
    let pq = decoded.post_quantum_transparent_facts();
    if !pq.outputs.is_empty() || !pq.spent_outpoints.is_empty() {
        return Ok(None);
    }
    let facts =
        decoded.public_fact_set(Some(height), &NetworkUpgradeActivations::empty(network))?;
    ensure!(
        !facts.public_facts.is_coinbase
            && facts.post_quantum_inputs.is_empty()
            && spent.len() == facts.transparent_inputs.len()
            && tx.data.transparent_outputs.len() == facts.transparent_outputs.len(),
        "incomplete transparent value flow"
    );
    transaction_fee_zat(
        &facts.public_facts,
        Some(facts.intrinsic_value_balances),
        facts
            .transparent_inputs
            .iter()
            .zip(spent)
            .map(|(i, previous)| (i.spent_outpoint, Some(previous.value))),
        tx.data.transparent_outputs.iter().map(|o| o.value_zat),
    )?
    .context("cannot determine the mined transaction fee")
    .map(Some)
}

#[derive(Default)]
pub(crate) struct Records {
    dataset: Dataset,
    outputs: BTreeMap<(Txid, u32), (DisplayOutput, bool)>,
    pub counts: Vec<HeightCounts>,
    ends: Vec<usize>,
    pub history: Vec<Block>,
    pub display: Vec<DisplayEntry>,
}

fn total(outputs: &[DisplayOutput]) -> Result<u64> {
    outputs
        .iter()
        .try_fold(0_u64, |sum, output| sum.checked_add(output.value))
        .context("transparent amount overflow")
}

fn display_entry(
    tx: &CompactTransaction,
    spent: Vec<DisplayOutput>,
    outputs: Vec<DisplayOutput>,
) -> Result<DisplayEntry> {
    let coinbase = tx.index == 0;
    let has_shielded_components = shielded(&tx.data);
    let fee = if coinbase {
        ensure!(
            tx.data.fee_zat.unwrap_or_default() == 0,
            "nonzero coinbase fee"
        );
        0
    } else if let Some(fee) = tx.data.fee_zat {
        // ZIP 233 removes value separately from the stated fee.
        fee
    } else {
        ensure!(!has_shielded_components, "mixed transaction has no fee");
        total(&spent)?
            .checked_sub(total(&outputs)?)
            .context("outputs exceed spent value")?
    };
    Ok(DisplayFacts {
        txid: Txid(tx.transaction_id.as_bytes()),
        coinbase,
        fee,
        has_shielded_components,
        spent,
        outputs,
    }
    .entry()?)
}

impl Records {
    pub fn new(dataset: Dataset) -> Self {
        Self {
            dataset,
            ..Default::default()
        }
    }

    // Earlier outputs supply spend values and scripts but never add receipts
    // to the wallet's covered history.
    pub fn seed_bodies(&mut self, bodies: &mut Bodies) -> Result<()> {
        let first = self.dataset.first();
        for (id, (height, raw)) in bodies.extract_if(.., |_, (h, _)| u64::from(h.value()) < first) {
            let tx = decode_transaction(&raw)?;
            ensure!(
                height.value() > 0 && id == tx.transaction_id(),
                "wrong previous transaction"
            );
            for (i, o) in tx
                .compact_transaction_data()?
                .transparent_outputs
                .into_iter()
                .enumerate()
            {
                let output = DisplayOutput {
                    value: o.value_zat,
                    script: o.script_pub_key,
                };
                let key = (Txid(id.as_bytes()), i.try_into()?);
                ensure!(
                    self.outputs.insert(key, (output, false)).is_none(),
                    "repeated previous output"
                );
            }
        }
        Ok(())
    }

    pub fn required_bodies(
        &self,
        blocks: &[CompactBlock],
    ) -> Result<BTreeMap<TransactionId, Option<u64>>> {
        let mut requests = BTreeMap::new();
        let mut recent = BTreeMap::new();
        for block in blocks {
            for tx in block.transactions() {
                let scan = &tx.data;
                let mut inputs = 0u64;
                let mut complete = true;
                for i in &scan.transparent_inputs {
                    let key = (
                        Txid(i.previous_transaction_id.as_bytes()),
                        i.previous_output_index,
                    );
                    let amount = recent
                        .get(&key)
                        .copied()
                        .or_else(|| self.outputs.get(&key).map(|(o, _)| o.value));
                    if let Some(zat) = amount {
                        inputs = inputs.checked_add(zat).context("input value overflow")?;
                    } else {
                        requests.insert(i.previous_transaction_id, None);
                        complete = false;
                    }
                }
                for (i, output) in scan.transparent_outputs.iter().enumerate() {
                    recent.insert(
                        (Txid(tx.transaction_id.as_bytes()), i.try_into()?),
                        output.value_zat,
                    );
                }
                if tx.index != 0
                    && !(scan.transparent_inputs.is_empty() && scan.transparent_outputs.is_empty())
                    && (!complete || candidate(tx, inputs)?)
                {
                    requests.insert(tx.transaction_id, Some(u64::from(block.height().value())));
                }
            }
        }
        Ok(requests)
    }

    pub fn load(chain: &Chain, mut bodies: Bodies) -> Result<Self> {
        let mut records = Self::new(chain.dataset);
        records.seed_bodies(&mut bodies)?;
        for block in chain.after(chain.dataset.parent().0) {
            records.append(block.clone(), &mut bodies)?;
        }
        ensure!(bodies.is_empty(), "unmatched transaction bodies");
        Ok(records)
    }

    fn offset(&self, first: u64) -> usize {
        if first == self.dataset.first() {
            0
        } else {
            self.ends[(first - self.dataset.first() - 1) as usize]
        }
    }

    pub fn entries(&self, start: u64, end: u64) -> &[DisplayEntry] {
        &self.display[self.offset(start)..self.offset(end + 1)]
    }

    pub fn truncate(&mut self, height: u64) -> Result<()> {
        ensure!(
            height + 1 >= self.dataset.first(),
            "outputs before coverage have no undo events"
        );
        let keep = (height + 1 - self.dataset.first()) as usize;
        ensure!(
            keep <= self.history.len(),
            "cannot extend history by truncating it"
        );
        // Undo in reverse order so a spend in the creating block is undone
        // before the output itself disappears.
        for (_, events) in self.history.drain(keep..).rev() {
            for (_, event) in events.into_iter().rev() {
                match event {
                    TransparentEvent::Receive(r) => {
                        self.outputs
                            .remove(&(r.txid, r.output_index))
                            .context("missing rolled-back receipt")?;
                    }
                    TransparentEvent::Spend(s) => {
                        self.outputs
                            .get_mut(&(s.spent_txid, s.spent_output_index))
                            .context("missing rolled-back spend")?
                            .1 = false;
                    }
                }
            }
        }
        self.counts.truncate(keep);
        self.ends.truncate(keep);
        self.display
            .truncate(self.ends.last().copied().unwrap_or_default());
        Ok(())
    }

    pub fn withhold_tip_spend_display(&mut self) -> Result<()> {
        let (end, earlier) = self.ends.split_last_mut().context("missing display tip")?;
        let begin = earlier.last().copied().unwrap_or_default();
        ensure!(
            matches!(&self.display[begin..], [coinbase, spend] if coinbase.coinbase && spend.input_count > 0),
            "expected one coinbase and one transparent spend at the tip"
        );
        self.display.pop();
        *end = self.display.len();
        // The recent window must count only the records the wallet can query.
        *self.counts.last_mut().context("missing tip counts")? =
            height_counts(&SEAL, &self.display[begin..]);
        Ok(())
    }

    pub fn append(&mut self, block: CompactBlock, bodies: &mut Bodies) -> Result<CompactBlock> {
        let height = block.height().value();
        // Blocks before coverage publish nothing, but later spends need their outputs.
        let covered = u64::from(height) >= self.dataset.first();
        let live = self.dataset == Dataset::LiveTestnet;
        if covered {
            ensure!(
                u64::from(height) == self.dataset.first() + self.history.len() as u64,
                "gap in the transparent record stream"
            );
            // The feed omits payload-free transactions, so indexes can be sparse.
            ensure!(
                live || block
                    .transactions()
                    .first()
                    .is_some_and(|tx| tx.index == 0 && !tx.data.transparent_outputs.is_empty()),
                "missing transparent coinbase at {height}"
            );
        }
        let begin = self.display.len();
        let mut events = vec![];
        let mut block = block.into_parts();
        for tx in &mut block.transactions {
            let transaction_index = u16::try_from(tx.index)?;
            let txid = Txid(tx.transaction_id.as_bytes());
            let coinbase = tx.index == 0;
            let has_inputs = !tx.data.transparent_inputs.is_empty();
            let has_outputs = !tx.data.transparent_outputs.is_empty();
            ensure!(
                !(coinbase && has_inputs)
                    && (live || shielded(&tx.data) || ((coinbase || has_inputs) && has_outputs)),
                "incomplete transaction at {height}"
            );
            if !has_inputs && !has_outputs {
                continue;
            }
            let mut spent = vec![];
            let mut outputs = vec![];
            for (i, input) in tx.data.transparent_inputs.iter().enumerate() {
                let spent_txid = Txid(input.previous_transaction_id.as_bytes());
                let spent_output_index = input.previous_output_index;
                let (previous, used) = self
                    .outputs
                    .get_mut(&(spent_txid, spent_output_index))
                    .context("missing previous output")?;
                ensure!(!*used, "duplicate transparent spend");
                *used = true;
                events.push((
                    ScriptBytes::new(previous.script.clone()),
                    TransparentEvent::Spend(SpendEvent {
                        height,
                        transaction_index,
                        spending_txid: txid,
                        spent_txid,
                        spent_output_index,
                        input_index: u32::try_from(i)?,
                        metadata: None,
                    }),
                ));
                spent.push(previous.clone());
            }
            for (i, out) in tx.data.transparent_outputs.iter().enumerate() {
                let output_index = u32::try_from(i)?;
                let output = DisplayOutput {
                    value: out.value_zat,
                    script: out.script_pub_key.clone(),
                };
                ensure!(
                    self.outputs
                        .insert((txid, output_index), (output.clone(), false))
                        .is_none()
                );
                events.push((
                    ScriptBytes::new(output.script.clone()),
                    TransparentEvent::Receive(ReceiveEvent {
                        height,
                        transaction_index,
                        txid,
                        output_index,
                        value: out.value_zat,
                        coinbase,
                        metadata: None,
                    }),
                ));
                outputs.push(output);
            }
            if !covered {
                continue;
            }
            let body = bodies.remove(&tx.transaction_id);
            if let Some((at, raw)) = &body {
                ensure!(
                    *at == block.block_id.height,
                    "mismatched transaction height"
                );
                let Some(fee) = mined_fee(
                    tx,
                    block.block_id.height,
                    self.dataset.network(),
                    raw,
                    &spent,
                )?
                else {
                    ensure!(live, "unsupported post-quantum payment");
                    continue;
                };
                ensure!(
                    tx.data.fee_zat.is_none_or(|f| f == fee),
                    "inconsistent mined fee"
                );
                // Persist the verified fee with the compact record. Restart needs no body lookup.
                tx.data.fee_zat = Some(fee);
            }
            // Decide eligibility with the same fee a checkpoint replay will see.
            if live && !coinbase {
                if !candidate(tx, total(&spent)?)? {
                    continue;
                }
                ensure!(
                    body.is_some(),
                    "missing the body for a Testnet display candidate"
                );
            }
            self.display.push(display_entry(tx, spent, outputs)?);
        }
        if covered {
            self.history.push((u64::from(height), events));
            self.counts
                .push(height_counts(&SEAL, &self.display[begin..]));
            self.ends.push(self.display.len());
        }
        Ok(CompactBlock::new(
            block.block_id,
            block.previous_block_hash,
            block.time,
            block.transactions,
            block.chain_metadata,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_core::wire::encode_rpc_transaction_id_hex;
    use zinder_source::decode::decode_block;
    use zinder_testkit::{
        block_fixtures::{
            ZCASH_TESTNET_ORCHARD_BLOCK_1842462, ZCASH_TESTNET_SAPLING_BLOCK_1842432,
            fixture_block_bytes,
        },
        nu8_regtest_chain::Nu8RegtestChain,
    };

    #[test]
    fn transparent_display_excludes_zip233_removals_from_the_fee() -> Result<()> {
        use zinder_client::{BlockHash, BlockId};
        use zinder_core::CompactChainMetadata;

        let chain = Nu8RegtestChain::load().map_err(|err| anyhow::Error::from_boxed(err.into()))?;
        let wire = chain
            .raw_block_bytes(BlockHeight::new(133))
            .context("missing NU8 block")?;
        let block = decode_block(wire)?;
        let mined = &block.transactions()[3];
        let mut tx = CompactTransaction {
            transaction_id: mined.transaction_id(),
            index: 3,
            data: mined.compact_transaction_data()?,
        };
        tx.data.fee_zat = mined.stated_fee_zat()?;
        let previous = chain
            .oracles(BlockHeight::new(124))
            .get(1)
            .context("missing previous transaction")?;
        let outpoint = &tx.data.transparent_inputs[0];
        let txid = Txid(outpoint.previous_transaction_id.as_bytes());
        assert_eq!(
            txid.to_display_hex(),
            encode_rpc_transaction_id_hex(previous.transaction_id)
        );
        let (&(_, value), script) = previous
            .script_outputs
            .iter()
            .zip(&previous.script_pub_keys)
            .find(|((index, _), _)| *index == outpoint.previous_output_index)
            .context("missing spent output")?;
        let spent = DisplayOutput {
            value,
            script: script.clone(),
        };
        let output = &tx.data.transparent_outputs[0];
        let paid = DisplayOutput {
            value: output.value_zat,
            script: output.script_pub_key.clone(),
        };
        assert_eq!(spent.value - paid.value, 510_000);
        assert_eq!(mined.zip233_amount_zat(), Some(500_000));
        assert!(!candidate(&tx, spent.value)?);
        assert_eq!(
            display_entry(&tx, vec![spent.clone()], vec![paid])?.fee,
            10_000
        );

        // A compact feed can omit the fee that identifies this value imbalance.
        let first = Dataset::LiveTestnet.first();
        let height = BlockHeight::new(u32::try_from(first)?);
        let mut records = Records::new(Dataset::LiveTestnet);
        records
            .outputs
            .insert((txid, outpoint.previous_output_index), (spent, false));
        let id = tx.transaction_id;
        tx.data.fee_zat = None;
        let mut bodies = Bodies::from([(id, (height, wire[mined.byte_range()].to_vec()))]);
        let live = CompactBlock::new(
            BlockId::new(height, BlockHash::from_bytes([1; 32])),
            BlockHash::from_bytes([0; 32]),
            0,
            vec![tx],
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )?;
        assert_eq!(
            records.required_bodies(std::slice::from_ref(&live))?,
            BTreeMap::from([(id, Some(first))])
        );
        let stored = records.append(live, &mut bodies)?;
        assert!(bodies.is_empty());
        assert_eq!(stored.transactions()[0].data.fee_zat, Some(10_000));
        let events = records.history[0].1.clone();
        assert!(matches!(
            events.as_slice(),
            [
                (_, TransparentEvent::Spend(_)),
                (_, TransparentEvent::Receive(_))
            ]
        ));
        let appended = records.display.clone();

        // A restart replays the stored record, whose fee is now known.
        records.truncate(first - 1)?;
        records.append(stored, &mut Bodies::new())?;
        assert_eq!(records.history[0].1, events);
        assert_eq!(records.display, appended);
        assert!(appended.is_empty());
        Ok(())
    }

    #[test]
    fn fee_includes_sapling_and_orchard_balances_from_pinned_blocks() -> Result<()> {
        let fixtures = [
            (ZCASH_TESTNET_SAPLING_BLOCK_1842432, vec![250_000_000; 50]),
            (
                ZCASH_TESTNET_ORCHARD_BLOCK_1842462,
                vec![250_028_000, 250_001_000],
            ),
        ];
        for (fixture, values) in fixtures {
            let wire = fixture_block_bytes(fixture)
                .map_err(|err| anyhow::Error::from_boxed(err.into()))?;
            let block = decode_block(&wire)?;
            let height = block.coinbase_height().context("missing height")?;
            let mined = &block.transactions()[1];
            let raw = &wire[mined.byte_range()];
            let mut tx = CompactTransaction {
                transaction_id: mined.transaction_id(),
                index: 1,
                data: mined.compact_transaction_data()?,
            };
            let spent: Vec<_> = values
                .into_iter()
                .map(|value| DisplayOutput {
                    value,
                    script: vec![],
                })
                .collect();
            let fee = |tx: &CompactTransaction, raw: &[u8], spent: &[DisplayOutput]| {
                mined_fee(tx, height, Network::ZcashTestnet, raw, spent)
            };
            assert!(needs_body(&tx));
            assert!(tx.data.transparent_outputs.is_empty());
            assert_eq!(fee(&tx, raw, &spent)?, Some(1_000));
            assert!(fee(&tx, &raw[..raw.len() - 1], &spent).is_err());
            assert!(fee(&tx, raw, &spent[1..]).is_err());
            tx.data.transparent_inputs[0].previous_output_index += 1;
            assert!(fee(&tx, raw, &spent).is_err());
            tx.data.transparent_inputs[0].previous_output_index -= 1;
            tx.transaction_id = TransactionId::from_bytes([0; 32]);
            assert!(fee(&tx, raw, &spent).is_err());
        }
        Ok(())
    }
}
