//! Terminal checks for simulated restores against an independently recorded,
//! frozen transparent wallet fixture.

use std::{collections::BTreeMap, ops::ControlFlow, path::Path};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use zinder_bench::BenchError;
use zinder_core::{
    TransactionId,
    wire::{decode_rpc_transaction_id_hex, encode_internal_transaction_id},
};
use zinder_proto::compat::lightwalletd::{
    AddressList, BlockId, BlockRange, CompactBlock, RawTransaction, TransparentAddressBlockFilter,
};
use zinder_source::decode::decode_transaction;

use super::{
    LightwalletdWalletLoadArgs, WalletPlan, WalletWorkload,
    calls::{self, CallFailure, Connector},
    setup::{ObservedBlock, SETUP_LIMITS},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Fixture {
    chain_name: String,
    from_height: u64,
    tip_height: u64,
    tip_hash_hex: String,
    wallets: Vec<ExpectedWallet>,
    #[serde(skip)]
    pub(super) sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedWallet {
    address: String,
    balance_zat: u64,
    history: Vec<Mined>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mined {
    height: u64,
    #[serde(deserialize_with = "decode_txid")]
    txid: TransactionId,
}

fn decode_txid<'de, D: serde::Deserializer<'de>>(input: D) -> Result<TransactionId, D::Error> {
    decode_rpc_transaction_id_hex(&String::deserialize(input)?).map_err(serde::de::Error::custom)
}

impl Mined {
    fn matches(height: u64, txid: TransactionId, tx: &RawTransaction) -> bool {
        height == tx.height
            && decode_transaction(&tx.data).is_ok_and(|decoded| decoded.transaction_id() == txid)
    }
}

// History and mined replies stay live together until the blocking check finishes.
const MAX_REPLY_SET_BYTES: usize = 8 * 1024 * 1024;

struct TerminalRows {
    rows: Vec<RawTransaction>,
    limit: usize,
    remaining_bytes: usize,
}

impl TerminalRows {
    fn new(expected: usize) -> Self {
        let limit = expected.min(MAX_REPLY_SET_BYTES / size_of::<RawTransaction>());
        Self {
            rows: Vec::with_capacity(limit),
            limit,
            remaining_bytes: MAX_REPLY_SET_BYTES - limit * size_of::<RawTransaction>(),
        }
    }

    fn retain(&mut self, tx: RawTransaction) -> ControlFlow<()> {
        if self.rows.len() == self.limit || tx.data.capacity() > self.remaining_bytes {
            return ControlFlow::Break(());
        }
        self.remaining_bytes -= tx.data.capacity();
        self.rows.push(tx);
        ControlFlow::Continue(())
    }
}

fn terminal_matches(expected: &[(u64, TransactionId)], blocks: &[RawTransaction]) -> bool {
    blocks.len() == expected.len()
        && blocks
            .iter()
            .zip(expected)
            .all(|(tx, &(height, txid))| Mined::matches(height, txid, tx))
}

/// Decodes and hashes the returned transactions off the async workers.
async fn check_terminal(
    expected: &[Mined],
    history: Vec<RawTransaction>,
    mined: Vec<RawTransaction>,
) -> Result<(bool, bool), CallFailure> {
    if history.len() != expected.len() && mined.len() != expected.len() {
        return Ok((false, false));
    }
    let expected = expected
        .iter()
        .map(|row| (row.height, row.txid))
        .collect::<Vec<_>>();
    match tokio::task::spawn_blocking(move || {
        (
            terminal_matches(&expected, &history),
            terminal_matches(&expected, &mined),
        )
    })
    .await
    {
        Ok(checked) => Ok(checked),
        Err(error) => Err(CallFailure {
            label: "client_error",
            detail: format!("wallet terminal-state check did not finish: {error}"),
        }),
    }
}

impl Fixture {
    pub(super) fn load(
        path: &Path,
        args: &LightwalletdWalletLoadArgs,
        chain: &str,
        tip: &ObservedBlock,
        plan: &WalletPlan,
    ) -> Result<Self, BenchError> {
        let bytes = std::fs::read(path).map_err(|error| BenchError::io(path, error))?;
        let mut fixture: Self = serde_json::from_slice(&bytes)?;
        fixture.sha256 = hex::encode(Sha256::digest(&bytes));
        if matches!(args.workload, WalletWorkload::PointReads)
            || fixture.wallets.len() != args.wallets as usize
            || fixture.chain_name != chain
            || fixture.from_height != plan.from_height
            || fixture.tip_height != plan.to_height
            || fixture.tip_height != tip.height
            || tip.hash_hex.len() != 64
            || !fixture.tip_hash_hex.eq_ignore_ascii_case(&tip.hash_hex)
        {
            return Err(BenchError::invalid_argument(
                "--restore-fixture requires a block workload with matching wallets, chain, range, and full tip hash",
            ));
        }
        for wallet in &fixture.wallets {
            if wallet.address.trim().is_empty()
                || wallet
                    .history
                    .iter()
                    .any(|tx| !(plan.from_height..=plan.to_height).contains(&tx.height))
            {
                return Err(BenchError::invalid_argument(
                    "--restore-fixture requires an address and valid in-range mined transaction IDs",
                ));
            }
        }
        Ok(fixture)
    }

    pub(super) async fn observe(
        &self,
        wallet_index: u32,
        connector: &Connector,
    ) -> Result<TerminalState, CallFailure> {
        let expected = &self.wallets[wallet_index as usize];
        let recorder = connector.recorder();
        let mut client = connector.connect().await?;
        let balance = calls::unary(
            recorder,
            "GetTaddressBalance",
            SETUP_LIMITS.unary,
            client.get_taddress_balance(AddressList {
                addresses: vec![expected.address.clone()],
            }),
        )
        .await?;
        let block = |height| {
            Some(BlockId {
                height,
                hash: Vec::new(),
            })
        };
        let filter = TransparentAddressBlockFilter {
            address: expected.address.clone(),
            range: Some(BlockRange {
                start: block(self.from_height),
                end: block(self.tip_height),
                pool_types: Vec::new(),
            }),
        };
        let mut history = TerminalRows::new(expected.history.len());
        let history_count = calls::stream_each(
            recorder,
            "GetTaddressTransactions",
            &SETUP_LIMITS,
            client.get_taddress_transactions(filter),
            |tx| history.retain(tx),
        )
        .await?;
        let mut mined = TerminalRows::new(expected.history.len());
        for row in &expected.history {
            let tx = calls::get_transaction(
                recorder,
                client.clone(),
                SETUP_LIMITS,
                encode_internal_transaction_id(row.txid).to_vec(),
            )
            .await?;
            if mined.retain(tx).is_break() {
                break;
            }
        }
        let (history_matches, mined_transactions_match) =
            check_terminal(&expected.history, history.rows, mined.rows).await?;
        Ok(TerminalState {
            balance_zat: balance.value_zat,
            balance_matches: u64::try_from(balance.value_zat) == Ok(expected.balance_zat),
            history_count,
            // The stream counts an excess row even though we discard it.
            history_matches: history_matches && history_count == expected.history.len() as u64,
            mined_transactions_match,
        })
    }
}

#[derive(Debug, Serialize)]
pub(super) struct TerminalState {
    balance_zat: i64,
    balance_matches: bool,
    history_count: u64,
    history_matches: bool,
    mined_transactions_match: bool,
}

impl TerminalState {
    pub(super) const fn certify(&self, range_complete: bool) -> Result<(), &'static str> {
        if !range_complete {
            Err("incomplete_restore")
        } else if !self.balance_matches {
            Err("balance_mismatch")
        } else if !self.history_matches {
            Err("history_mismatch")
        } else if !self.mined_transactions_match {
            Err("mined_transaction_mismatch")
        } else {
            Ok(())
        }
    }
}

/// Merge adjacent spans so retries cannot fill a gap by repeating a block,
/// and parallel ranges can arrive in either order.
pub(super) struct Coverage {
    first: u64,
    last: u64,
    spans: BTreeMap<u64, u64>,
    expected_hash: String,
    tip_matches: bool,
}

impl Coverage {
    pub(super) fn new(fixture: &Fixture) -> Self {
        Self {
            first: fixture.from_height,
            last: fixture.tip_height,
            spans: BTreeMap::new(),
            expected_hash: fixture.tip_hash_hex.clone(),
            tip_matches: false,
        }
    }

    pub(super) fn accept(&mut self, block: &CompactBlock) {
        let height = block.height;
        if height == self.last {
            self.tip_matches = ObservedBlock::from_wire(height, &block.hash)
                .is_ok_and(|tip| tip.hash_hex.eq_ignore_ascii_case(&self.expected_hash));
        }
        let end = self
            .spans
            .remove(&height.saturating_add(1))
            .unwrap_or(height);
        if let Some((_, previous)) = self.spans.range_mut(..=height).next_back()
            && previous.saturating_add(1) >= height
        {
            *previous = (*previous).max(end);
        } else {
            self.spans.insert(height, end);
        }
    }

    pub(super) fn complete(&self) -> bool {
        self.tip_matches && self.spans.get(&self.first) == Some(&self.last)
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, fs};

    use clap::Parser as _;
    use serde_json::{Value, json};
    use zinder_core::{
        ShieldedProtocol,
        wire::{encode_internal_transaction_id, encode_rpc_transaction_id_hex},
    };
    use zinder_proto::compat::lightwalletd::{CompactBlock, RawTransaction};
    use zinder_source::decode::decode_transaction;
    use zinder_testkit::frontier_of_size;

    use super::{Fixture, TerminalState};
    use crate::wallet_load::WalletProgress;
    use crate::{
        Cli, Command, run_wallet_load_command,
        wallet_load::mock_streamer::{self, MockStreamer, RangeEnding},
    };

    fn matching_state() -> TerminalState {
        TerminalState {
            balance_zat: 42,
            balance_matches: true,
            history_count: 1,
            history_matches: true,
            mined_transactions_match: true,
        }
    }

    #[test]
    fn complete_matching_restore_passes() {
        assert_eq!(matching_state().certify(true), Ok(()));
    }

    #[test]
    fn completed_restore_requires_both_balance_and_mined_history() {
        for state in [
            TerminalState {
                balance_matches: false,
                ..matching_state()
            },
            TerminalState {
                history_matches: false,
                ..matching_state()
            },
            TerminalState {
                mined_transactions_match: false,
                ..matching_state()
            },
        ] {
            assert!(state.certify(true).is_err());
        }
    }

    #[test]
    fn truncated_restore_cannot_pass_even_with_matching_terminal_state() {
        let fixture = Fixture {
            chain_name: "regtest".into(),
            from_height: 1,
            tip_height: 3,
            tip_hash_hex: "00".repeat(32),
            wallets: Vec::new(),
            sha256: String::new(),
        };
        let progress = WalletProgress::new(0, 1, Some(&fixture));
        let block = |height| CompactBlock {
            height,
            hash: vec![0; 32],
            ..CompactBlock::default()
        };
        let finish = || progress.finish(Ok(Some(matching_state())));
        progress.note_block(&block(1), 32);
        progress.note_block(&block(1), 32);
        assert_eq!(finish().failure, Some("incomplete_restore"));
        progress.note_block(&block(3), 32);
        assert!(!finish().complete);
        progress.note_block(&block(2), 32);
        assert!(finish().complete);
        assert!(!progress.finish(Ok(None)).complete);
    }

    async fn restore_report(
        history_len: usize,
        adjust: impl FnOnce(&mut MockStreamer),
    ) -> Result<(bool, Value), Box<dyn Error>> {
        let mut streamer = MockStreamer::new(RangeEnding::Clean);
        streamer.mainnet_sapling_frontier = Some(frontier_of_size(ShieldedProtocol::Sapling, 1)?);
        streamer.transparent_balance = 42;
        let tx = RawTransaction {
            data: vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            height: 249,
        };
        let txid = decode_transaction(&tx.data)?.transaction_id();
        streamer.transparent_txs.resize(history_len, tx.clone());
        streamer
            .transactions
            .insert(encode_internal_transaction_id(txid).to_vec(), tx);
        adjust(&mut streamer);
        let server = mock_streamer::serve(streamer).await?;
        let dir = tempfile::tempdir()?;
        let fixture = dir.path().join("restore.json");
        let report = dir.path().join("report.json");
        let row = json!({"height": 249, "txid": encode_rpc_transaction_id_hex(txid)});
        let expected = json!({
            "chain_name": "main", "from_height": 249, "tip_height": 250,
            "tip_hash_hex": "00000000000000fa".repeat(4),
            "wallets": [{"address": "fixture-address", "balance_zat": 42,
                         "history": vec![row; history_len]}]
        });
        fs::write(&fixture, serde_json::to_vec(&expected)?)?;
        let cli = Cli::try_parse_from([
            "zinder-bench",
            "lightwalletd-wallet-load",
            "--endpoint",
            &server.url,
            "--workload",
            "classic-sdk",
            "--from-height",
            "249",
            "--restore-fixture",
            fixture.to_str().ok_or("fixture path")?,
            "--report",
            report.to_str().ok_or("report path")?,
        ])?;
        let Command::LightwalletdWalletLoad(args) = cli.command else {
            return Err("wrong command".into());
        };
        let success = run_wallet_load_command(args).await.is_ok();
        Ok((success, serde_json::from_slice(&fs::read(report)?)?))
    }

    #[tokio::test]
    async fn certified_report_serializes_terminal_state_and_method_samples()
    -> Result<(), Box<dyn Error>> {
        let (success, report) = restore_report(1, |_| {}).await?;
        assert!(success, "{report}");
        assert_eq!(report["restore"]["certified"], true);
        assert_eq!(report["wallet_results"][0]["complete"], true);
        assert_eq!(report["wallet_results"][0]["terminal"]["balance_zat"], 42);
        assert_eq!(report["wallet_results"][0]["terminal"]["history_count"], 1);
        assert_eq!(report["time_to_first_useful_block_seconds"]["count"], 1);
        assert_eq!(
            report["cpu_seconds"],
            json!({"reader": null, "gateway": null, "node": null})
        );
        for method in [
            "GetTreeState",
            "GetBlockRange",
            "GetTransaction",
            "GetTaddressTransactions",
            "GetTaddressBalance",
        ] {
            let rpc = &report["rpcs"][method];
            assert_eq!(rpc["requests"], 1);
            assert!(rpc["bytes"].as_u64().is_some_and(|bytes| bytes > 0));
            for p in ["p50", "p95", "p99"] {
                assert!(rpc["ok_seconds"][p].is_number());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn history_stops_at_the_first_excess_row() -> Result<(), Box<dyn Error>> {
        let (success, report) = restore_report(1, |server| {
            server.transparent_txs.resize(3, RawTransaction::default());
        })
        .await?;
        assert!(!success);
        assert_eq!(report["wallet_failures"]["history_mismatch"], 1);
        assert_eq!(report["wallet_results"][0]["terminal"]["history_count"], 2);
        Ok(())
    }

    #[tokio::test]
    async fn oversized_history_stops_before_the_next_row() -> Result<(), Box<dyn Error>> {
        let (success, report) = restore_report(1, |server| {
            server.transparent_txs[0]
                .data
                .resize(super::MAX_REPLY_SET_BYTES, 0);
            server.transparent_txs.push(RawTransaction::default());
        })
        .await?;
        assert!(!success);
        assert_eq!(report["wallet_failures"]["history_mismatch"], 1);
        let terminal = &report["wallet_results"][0]["terminal"];
        assert_eq!(terminal["history_count"], 1);
        assert_eq!(terminal["mined_transactions_match"], true);
        Ok(())
    }

    #[tokio::test]
    async fn repeated_mined_replies_stop_at_the_byte_budget() -> Result<(), Box<dyn Error>> {
        let (success, report) = restore_report(6, |server| {
            for tx in server.transactions.values_mut() {
                tx.data.resize(super::MAX_REPLY_SET_BYTES / 5 + 1, 0);
            }
        })
        .await?;
        assert!(!success);
        assert_eq!(report["wallet_failures"]["mined_transaction_mismatch"], 1);
        assert_eq!(
            report["wallet_results"][0]["terminal"]["history_matches"],
            true
        );
        assert_eq!(report["rpcs"]["GetTransaction"]["requests"], 5);
        Ok(())
    }

    #[tokio::test]
    async fn failed_certification_preserves_the_report() -> Result<(), Box<dyn Error>> {
        let (success, report) = restore_report(1, |server| server.transparent_balance = 43).await?;
        assert!(!success);
        assert_eq!(report["wallets_completed"], 0);
        assert_eq!(report["wallet_failures"]["balance_mismatch"], 1);
        let (success, report) = restore_report(1, |server| server.transparent_txs.clear()).await?;
        assert!(!success);
        assert_eq!(
            report["wallet_results"][0]["terminal"]["history_matches"],
            false
        );
        let (success, report) = restore_report(1, |server| {
            for tx in server.transactions.values_mut() {
                tx.height = 0;
            }
        })
        .await?;
        assert!(!success);
        assert_eq!(report["wallet_failures"]["mined_transaction_mismatch"], 1);
        let (success, report) =
            restore_report(1, |server| server.subsequent_tip = Some(Ok(vec![3; 32]))).await?;
        assert!(!success);
        assert_eq!(report["restore"]["fixed_tip"], false);
        Ok(())
    }
}
