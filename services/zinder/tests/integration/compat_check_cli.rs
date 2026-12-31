//! Integration tests for `zinder compat check` against mock `CompactTxStreamer` listeners.

use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use eyre::{Result, ensure};
use serde_json::Value;
use tokio::{net::TcpListener, process::Command, time::timeout};
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Request, Response, Status, transport::Server};
use zinder_core::{BlockHash, wire::encode_rpc_block_hash_hex};
use zinder_proto::compat::lightwalletd::{
    Address, AddressList, Balance, BlockId, BlockRange, ChainSpec, CompactBlock,
    CompactOrchardAction, CompactTx, Duration as LwDuration, Empty, GetAddressUtxosArg,
    GetAddressUtxosReply, GetAddressUtxosReplyList, GetMempoolTxRequest, GetSubtreeRootsArg,
    LightdInfo, PingResponse, RawTransaction, SendResponse, StandardFee, SubtreeRoot,
    TransparentAddressBlockFilter, TreeState, TxFilter, TxOut,
    compact_tx_streamer_server::{CompactTxStreamer, CompactTxStreamerServer},
};

const SAPLING_ACTIVATION: u64 = 100;
const TIP_HEIGHT: u64 = 105;

/// How the mock answers a range that starts at or below its tip and ends above it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AcrossTip {
    /// Streams every block through the range tip, then ends `OUT_OF_RANGE`.
    Streams,
    /// Refuses the whole request up front.
    RejectsWhole,
    /// Sends every requested height even though the tip is below them.
    OverDelivers,
    /// Ends `OK` after the range tip, before the requested end.
    OkBeforeEnd,
    /// Sends every requested height, then ends `OUT_OF_RANGE`.
    OutOfRangeAfterEnd,
    /// Never stops sending blocks.
    Endless,
}

#[derive(Clone)]
struct MockLightwalletd {
    chain_name: &'static str,
    tip_height: u64,
    sapling_activation: u64,
    fee: u32,
    ironwood_tag: u8,
    not_found_message: String,
    branch_id: &'static str,
    range_item_delay: Duration,
    across_tip: AcrossTip,
    /// The tip an across-tip range serves, when it differs from `tip_height`.
    range_tip: Option<u64>,
    /// The tip `GetLatestBlock` reports after its first call.
    later_tip: Option<u64>,
    latest_block_calls: Arc<AtomicUsize>,
    abort_first_across_tip: Arc<AtomicBool>,
    /// Streams only a short prefix on the first across-tip request.
    short_prefix_first_across_tip: Arc<AtomicBool>,
    across_tip_requests: Arc<AtomicUsize>,
}

impl MockLightwalletd {
    fn zinder_regtest() -> Self {
        Self {
            chain_name: "test",
            tip_height: TIP_HEIGHT,
            sapling_activation: SAPLING_ACTIVATION,
            fee: 10_000,
            ironwood_tag: 0x22,
            not_found_message: "Transaction not found in mempool or best chain".to_owned(),
            branch_id: "37a5165b",
            range_item_delay: Duration::ZERO,
            across_tip: AcrossTip::Streams,
            range_tip: None,
            later_tip: None,
            latest_block_calls: Arc::new(AtomicUsize::new(0)),
            abort_first_across_tip: Arc::new(AtomicBool::new(false)),
            short_prefix_first_across_tip: Arc::new(AtomicBool::new(false)),
            across_tip_requests: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn reference_regtest() -> Self {
        Self {
            chain_name: "regtest",
            tip_height: TIP_HEIGHT,
            sapling_activation: SAPLING_ACTIVATION,
            fee: 0,
            ironwood_tag: 0x22,
            not_found_message: "No such mempool or main chain transaction".to_owned(),
            branch_id: "37a5165b",
            range_item_delay: Duration::ZERO,
            across_tip: AcrossTip::Streams,
            range_tip: None,
            later_tip: None,
            latest_block_calls: Arc::new(AtomicUsize::new(0)),
            abort_first_across_tip: Arc::new(AtomicBool::new(false)),
            short_prefix_first_across_tip: Arc::new(AtomicBool::new(false)),
            across_tip_requests: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn block_hash_internal(height: u64) -> Vec<u8> {
        let mut bytes = [0_u8; 32];
        bytes[..8].copy_from_slice(&height.to_le_bytes());
        bytes.to_vec()
    }

    fn block_hash_display_hex(height: u64) -> String {
        let mut bytes = [0_u8; 32];
        bytes[..8].copy_from_slice(&height.to_le_bytes());
        encode_rpc_block_hash_hex(BlockHash::from_bytes(bytes))
    }

    fn full_block(&self, height: u64) -> CompactBlock {
        let coinbase = CompactTx {
            index: 0,
            txid: vec![0x01; 32],
            vout: vec![TxOut {
                value: 50_000,
                script_pub_key: vec![0x76, 0xa9],
            }],
            ..CompactTx::default()
        };
        let shielded = CompactTx {
            index: 1,
            txid: vec![0x11; 32],
            fee: self.fee,
            actions: vec![CompactOrchardAction {
                nullifier: vec![0xaa; 32],
                ..CompactOrchardAction::default()
            }],
            ironwood_actions: vec![CompactOrchardAction {
                nullifier: vec![self.ironwood_tag; 32],
                ..CompactOrchardAction::default()
            }],
            vout: vec![TxOut {
                value: 1_000,
                script_pub_key: vec![0x51],
            }],
            ..CompactTx::default()
        };
        CompactBlock {
            height,
            hash: Self::block_hash_internal(height),
            prev_hash: Self::block_hash_internal(height.saturating_sub(1)),
            time: 1_700_000_000 + u32::try_from(height).unwrap_or(0),
            header: vec![0_u8; 140],
            vtx: vec![coinbase, shielded],
            chain_metadata: None,
        }
    }

    fn default_range_block(&self, height: u64) -> CompactBlock {
        let full = self.full_block(height);
        let shielded = full.vtx[1].clone();
        CompactBlock {
            vtx: vec![CompactTx {
                vout: Vec::new(),
                ..shielded
            }],
            ..full
        }
    }
}

impl MockLightwalletd {
    /// The items an across-tip range streams, as `self.across_tip` selects.
    fn across_tip_items(
        &self,
        start: u64,
        end: u64,
        serving_tip: u64,
    ) -> std::result::Result<Vec<std::result::Result<CompactBlock, Status>>, Status> {
        let blocks_through = |last: u64| -> Vec<std::result::Result<CompactBlock, Status>> {
            (start..=last)
                .map(|height| Ok(self.default_range_block(height)))
                .collect()
        };
        let out_of_range = |tip: u64| {
            Err(Status::out_of_range(format!(
                "block {} is newer than latest block {tip}",
                tip.saturating_add(1)
            )))
        };
        self.across_tip_requests.fetch_add(1, Ordering::AcqRel);
        if self
            .short_prefix_first_across_tip
            .swap(false, Ordering::AcqRel)
        {
            let mut items = blocks_through(serving_tip.saturating_sub(2));
            items.push(out_of_range(serving_tip.saturating_sub(2)));
            return Ok(items);
        }
        if self.abort_first_across_tip.swap(false, Ordering::AcqRel) {
            let mut items = blocks_through(start.saturating_add(1));
            items.push(Err(Status::aborted("a reorg replaced the chain")));
            return Ok(items);
        }
        match self.across_tip {
            AcrossTip::Streams => {
                let mut items = blocks_through(serving_tip);
                items.push(out_of_range(serving_tip));
                Ok(items)
            }
            AcrossTip::RejectsWhole => Err(Status::out_of_range("range above tip")),
            AcrossTip::OverDelivers => Ok(blocks_through(end)),
            AcrossTip::OkBeforeEnd => Ok(blocks_through(serving_tip)),
            AcrossTip::OutOfRangeAfterEnd => {
                let mut items = blocks_through(end);
                items.push(out_of_range(end));
                Ok(items)
            }
            AcrossTip::Endless => Ok(blocks_through(end.saturating_add(10))),
        }
    }
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = std::result::Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl CompactTxStreamer for MockLightwalletd {
    type GetBlockRangeStream = BoxStream<CompactBlock>;
    type GetBlockRangeNullifiersStream = BoxStream<CompactBlock>;
    type GetTaddressTxidsStream = BoxStream<RawTransaction>;
    type GetTaddressTransactionsStream = BoxStream<RawTransaction>;
    type GetMempoolTxStream = BoxStream<CompactTx>;
    type GetMempoolStreamStream = BoxStream<RawTransaction>;
    type GetSubtreeRootsStream = BoxStream<SubtreeRoot>;
    type GetAddressUtxosStreamStream = BoxStream<GetAddressUtxosReply>;

    async fn get_latest_block(
        &self,
        _request: Request<ChainSpec>,
    ) -> std::result::Result<Response<BlockId>, Status> {
        let calls = self.latest_block_calls.fetch_add(1, Ordering::AcqRel);
        let height = if calls == 0 {
            self.tip_height
        } else {
            self.later_tip.unwrap_or(self.tip_height)
        };
        Ok(Response::new(BlockId {
            height,
            hash: Self::block_hash_internal(height),
        }))
    }

    async fn get_block(
        &self,
        request: Request<BlockId>,
    ) -> std::result::Result<Response<CompactBlock>, Status> {
        let req = request.into_inner();
        if req.height == 0 && req.hash.is_empty() {
            return Err(Status::invalid_argument("empty block selector"));
        }
        if req.height > self.tip_height {
            return Err(Status::out_of_range("block above tip"));
        }
        Ok(Response::new(self.full_block(req.height)))
    }

    async fn get_block_nullifiers(
        &self,
        _request: Request<BlockId>,
    ) -> std::result::Result<Response<CompactBlock>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_block_range(
        &self,
        request: Request<BlockRange>,
    ) -> std::result::Result<Response<Self::GetBlockRangeStream>, Status> {
        let req = request.into_inner();
        if req.pool_types.contains(&0) {
            return Ok(Response::new(Box::pin(tokio_stream::once(Err(
                Status::invalid_argument("invalid pool type"),
            )))));
        }
        let start = req.start.map_or(0, |block| block.height);
        let end = req.end.map_or(0, |block| block.height);
        let across = end > self.tip_height && start <= self.tip_height;
        let serving_tip = if across {
            self.range_tip.unwrap_or(self.tip_height)
        } else {
            self.tip_height
        };
        if start > serving_tip {
            return Err(Status::out_of_range("range above tip"));
        }
        let blocks = if across {
            self.across_tip_items(start, end, serving_tip)?
        } else if end > serving_tip {
            return Err(Status::out_of_range("range above tip"));
        } else {
            (start..=end)
                .map(|height| Ok(self.default_range_block(height)))
                .collect()
        };
        let delay = self.range_item_delay;
        if delay.is_zero() {
            Ok(Response::new(Box::pin(tokio_stream::iter(blocks))))
        } else {
            let slow = tokio_stream::iter(blocks).then(move |entry| async move {
                tokio::time::sleep(delay).await;
                entry
            });
            Ok(Response::new(Box::pin(slow)))
        }
    }

    async fn get_block_range_nullifiers(
        &self,
        _request: Request<BlockRange>,
    ) -> std::result::Result<Response<Self::GetBlockRangeNullifiersStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_transaction(
        &self,
        _request: Request<TxFilter>,
    ) -> std::result::Result<Response<RawTransaction>, Status> {
        Err(Status::not_found(self.not_found_message.clone()))
    }

    async fn send_transaction(
        &self,
        _request: Request<RawTransaction>,
    ) -> std::result::Result<Response<SendResponse>, Status> {
        Err(Status::failed_precondition("must not be called"))
    }

    async fn get_taddress_txids(
        &self,
        _request: Request<TransparentAddressBlockFilter>,
    ) -> std::result::Result<Response<Self::GetTaddressTxidsStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_taddress_transactions(
        &self,
        _request: Request<TransparentAddressBlockFilter>,
    ) -> std::result::Result<Response<Self::GetTaddressTransactionsStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_taddress_balance(
        &self,
        _request: Request<AddressList>,
    ) -> std::result::Result<Response<Balance>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_taddress_balance_stream(
        &self,
        _request: Request<tonic::Streaming<Address>>,
    ) -> std::result::Result<Response<Balance>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_mempool_tx(
        &self,
        _request: Request<GetMempoolTxRequest>,
    ) -> std::result::Result<Response<Self::GetMempoolTxStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_mempool_stream(
        &self,
        _request: Request<Empty>,
    ) -> std::result::Result<Response<Self::GetMempoolStreamStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_tree_state(
        &self,
        request: Request<BlockId>,
    ) -> std::result::Result<Response<TreeState>, Status> {
        let req = request.into_inner();
        if req.height < self.sapling_activation {
            return Err(Status::invalid_argument("below sapling activation"));
        }
        Ok(Response::new(TreeState {
            network: self.chain_name.to_owned(),
            height: req.height,
            hash: Self::block_hash_display_hex(req.height),
            time: 1_700_000_000,
            sapling_tree: "aabbcc".to_owned(),
            orchard_tree: "ddeeff".to_owned(),
            ironwood_tree: "112233".to_owned(),
        }))
    }

    async fn get_latest_tree_state(
        &self,
        _request: Request<Empty>,
    ) -> std::result::Result<Response<TreeState>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_subtree_roots(
        &self,
        _request: Request<GetSubtreeRootsArg>,
    ) -> std::result::Result<Response<Self::GetSubtreeRootsStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_address_utxos(
        &self,
        _request: Request<GetAddressUtxosArg>,
    ) -> std::result::Result<Response<GetAddressUtxosReplyList>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_address_utxos_stream(
        &self,
        _request: Request<GetAddressUtxosArg>,
    ) -> std::result::Result<Response<Self::GetAddressUtxosStreamStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_lightd_info(
        &self,
        _request: Request<Empty>,
    ) -> std::result::Result<Response<LightdInfo>, Status> {
        Ok(Response::new(LightdInfo {
            chain_name: self.chain_name.to_owned(),
            taddr_support: true,
            block_height: self.tip_height,
            sapling_activation_height: self.sapling_activation,
            consensus_branch_id: self.branch_id.to_owned(),
            upgrade_name: "NU6.3".to_owned(),
            upgrade_height: 100,
            ..LightdInfo::default()
        }))
    }

    async fn get_standard_fee(
        &self,
        _request: Request<Empty>,
    ) -> std::result::Result<Response<StandardFee>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn ping(
        &self,
        _request: Request<LwDuration>,
    ) -> std::result::Result<Response<PingResponse>, Status> {
        Err(Status::failed_precondition("must not be called"))
    }
}

async fn spawn_mock_server(
    mock: MockLightwalletd,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let task = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(CompactTxStreamerServer::new(mock))
            .serve_with_incoming(incoming)
            .await;
    });
    Ok((addr, task))
}

async fn run_compat(args: &[&str]) -> Result<(Option<i32>, String, String)> {
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command
        .env_clear()
        .kill_on_drop(true)
        .args(["compat", "check"])
        .args(args);
    let output = timeout(Duration::from_secs(15), command.output()).await??;
    Ok((
        output.status.code(),
        String::from_utf8(output.stdout)?,
        String::from_utf8(output.stderr)?,
    ))
}

fn find_check<'a>(report: &'a Value, name: &str) -> Result<&'a Value> {
    report
        .get("checks")
        .and_then(Value::as_array)
        .and_then(|checks| {
            checks
                .iter()
                .find(|entry| entry.get("name").and_then(Value::as_str) == Some(name))
        })
        .ok_or_else(|| eyre::eyre!("missing check `{name}` in report: {report}"))
}

#[tokio::test]
async fn standalone_and_reference_regtest_parity_pass_with_default_range_projection() -> Result<()>
{
    let (cand_addr, cand_task) = spawn_mock_server(MockLightwalletd::zinder_regtest()).await?;
    let (ref_addr, ref_task) = spawn_mock_server(MockLightwalletd::reference_regtest()).await?;
    let cand_url = format!("http://{cand_addr}");
    let ref_url = format!("http://{ref_addr}");

    let (solo_code, solo_out, solo_err) =
        run_compat(&["--candidate", &cand_url, "--network", "regtest", "--json"]).await?;
    assert_eq!(solo_code, Some(0), "out={solo_out} err={solo_err}");

    let (pair_code, pair_out, pair_err) = run_compat(&[
        "--candidate",
        &cand_url,
        "--reference",
        &ref_url,
        "--network",
        "regtest",
        "--json",
    ])
    .await?;
    cand_task.abort();
    ref_task.abort();

    assert_eq!(pair_code, Some(0), "out={pair_out} err={pair_err}");
    let report: Value = serde_json::from_str(&pair_out)?;
    assert_eq!(report.get("ok").and_then(Value::as_bool), Some(true));
    assert_eq!(
        report.get("probe_height").and_then(Value::as_u64),
        Some(TIP_HEIGHT)
    );
    Ok(())
}

#[tokio::test]
async fn identical_regtest_chain_names_pass_without_network_flag() -> Result<()> {
    let (cand_addr, cand_task) = spawn_mock_server(MockLightwalletd::reference_regtest()).await?;
    let (ref_addr, ref_task) = spawn_mock_server(MockLightwalletd::reference_regtest()).await?;
    let cand_url = format!("http://{cand_addr}");
    let ref_url = format!("http://{ref_addr}");

    let (code, stdout, stderr) =
        run_compat(&["--candidate", &cand_url, "--reference", &ref_url, "--json"]).await?;
    cand_task.abort();
    ref_task.abort();

    assert_eq!(code, Some(0), "out={stdout} err={stderr}");
    Ok(())
}

#[tokio::test]
async fn ironwood_actions_mismatch_fails_paired_parity() -> Result<()> {
    let mut cand = MockLightwalletd::reference_regtest();
    cand.ironwood_tag = 0x99;
    let (cand_addr, cand_task) = spawn_mock_server(cand).await?;
    let (ref_addr, ref_task) = spawn_mock_server(MockLightwalletd::reference_regtest()).await?;
    let cand_url = format!("http://{cand_addr}");
    let ref_url = format!("http://{ref_addr}");

    let (code, stdout, _stderr) =
        run_compat(&["--candidate", &cand_url, "--reference", &ref_url, "--json"]).await?;
    cand_task.abort();
    ref_task.abort();

    assert_eq!(code, Some(1), "expected parity failure: {stdout}");
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(
        find_check(&report, "block_and_range")?
            .get("status")
            .and_then(Value::as_str),
        Some("fail")
    );
    Ok(())
}

#[tokio::test]
async fn slow_stream_exceeds_single_overall_deadline() -> Result<()> {
    let mut slow = MockLightwalletd::zinder_regtest();
    // Each of the 5 blocks takes 80ms (< 200ms timeout), total 400ms (> 200ms timeout).
    slow.range_item_delay = Duration::from_millis(80);
    let (addr, task) = spawn_mock_server(slow).await?;
    let url = format!("http://{addr}");

    let (code, stdout, _stderr) =
        run_compat(&["--candidate", &url, "--timeout-ms", "200", "--json"]).await?;
    task.abort();

    assert_eq!(code, Some(1), "expected overall stream timeout: {stdout}");
    let report: Value = serde_json::from_str(&stdout)?;
    let check = find_check(&report, "block_and_range")?;
    assert_eq!(check.get("status").and_then(Value::as_str), Some("fail"));
    assert!(
        check
            .get("detail")
            .and_then(Value::as_str)
            .is_some_and(|detail| detail.contains("timed out")),
        "expected timeout detail in {check}"
    );
    Ok(())
}

#[tokio::test]
async fn incompatible_not_found_message_fails_and_sanitizes_json_output() -> Result<()> {
    let mut bad = MockLightwalletd::zinder_regtest();
    bad.not_found_message = "\x1b[31msecret password=hunter2".to_owned();
    let (addr, task) = spawn_mock_server(bad).await?;
    let url = format!("http://{addr}");

    let (code, stdout, stderr) = run_compat(&["--candidate", &url, "--json"]).await?;
    task.abort();

    assert_eq!(code, Some(1), "expected failure on incompatible NOT_FOUND");
    ensure!(
        !stdout.contains("hunter2") && !stderr.contains("hunter2"),
        "unsanitized secret leaked: stdout={stdout:?} stderr={stderr:?}"
    );
    let report: Value = serde_json::from_str(&stdout)?;
    let check = find_check(&report, "unknown_transaction")?;
    assert_eq!(check.get("status").and_then(Value::as_str), Some("fail"));
    let detail = check
        .get("detail")
        .and_then(Value::as_str)
        .unwrap_or_default();
    ensure!(
        !detail.chars().any(char::is_control),
        "control character leaked in parsed JSON detail: {detail:?}"
    );
    Ok(())
}

#[tokio::test]
async fn rejects_non_loopback_plaintext_userinfo_and_missing_args() -> Result<()> {
    let (plain_code, plain_out, _err) =
        run_compat(&["--candidate", "http://example.invalid:9067", "--json"]).await?;
    assert_eq!(plain_code, Some(1));
    assert!(plain_out.contains("allow-plaintext-non-loopback"));

    let (opt_in_code, opt_in_out, _err) = run_compat(&[
        "--candidate",
        "http://example.invalid:9067",
        "--allow-plaintext-non-loopback",
        "--timeout-ms",
        "100",
        "--json",
    ])
    .await?;
    assert_eq!(opt_in_code, Some(1));
    assert!(!opt_in_out.contains("allow-plaintext-non-loopback"));

    let (cred_code, cred_out, cred_err) = run_compat(&[
        "--candidate",
        "http://user:topsecret99@127.0.0.1:9067",
        "--json",
    ])
    .await?;
    assert_eq!(cred_code, Some(1));
    ensure!(
        !cred_out.contains("topsecret99") && !cred_err.contains("topsecret99"),
        "URL credentials leaked: stdout={cred_out} stderr={cred_err}"
    );

    let (syntax_code, _out, _err) = run_compat(&[]).await?;
    assert_eq!(syntax_code, Some(2));
    Ok(())
}

/// Runs `zinder compat check` against `mock` and returns the status and
/// detail of its `range_error_contracts` check.
async fn range_error_contracts(mock: MockLightwalletd) -> Result<(String, String)> {
    let (addr, task) = spawn_mock_server(mock).await?;
    let url = format!("http://{addr}");
    let (_code, stdout, stderr) = run_compat(&["--candidate", &url, "--json"]).await?;
    task.abort();
    let report: Value = serde_json::from_str(&stdout)
        .map_err(|error| eyre::eyre!("report is not JSON ({error}): out={stdout} err={stderr}"))?;
    let check = find_check(&report, "range_error_contracts")?;
    let field = |name: &str| {
        check
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    Ok((field("status"), field("detail")))
}

#[tokio::test]
async fn rejecting_across_tip_range_fails_range_error_contracts() -> Result<()> {
    let mut bad = MockLightwalletd::zinder_regtest();
    bad.across_tip = AcrossTip::RejectsWhole;
    let (status, detail) = range_error_contracts(bad).await?;
    assert_eq!(status, "fail");
    assert!(detail.contains("below tip"), "{detail}");
    Ok(())
}

#[tokio::test]
async fn across_tip_range_over_delivering_past_the_live_tip_fails() -> Result<()> {
    let mut bad = MockLightwalletd::zinder_regtest();
    bad.across_tip = AcrossTip::OverDelivers;
    let (status, detail) = range_error_contracts(bad).await?;
    assert_eq!(status, "fail");
    assert!(detail.contains("above the live tip"), "{detail}");
    Ok(())
}

#[tokio::test]
async fn across_tip_range_ending_ok_before_its_end_fails() -> Result<()> {
    let mut bad = MockLightwalletd::zinder_regtest();
    bad.across_tip = AcrossTip::OkBeforeEnd;
    let (status, detail) = range_error_contracts(bad).await?;
    assert_eq!(status, "fail");
    assert!(detail.contains("ended with OK before height"), "{detail}");
    Ok(())
}

#[tokio::test]
async fn across_tip_range_out_of_range_after_every_height_fails() -> Result<()> {
    let mut bad = MockLightwalletd::zinder_regtest();
    bad.across_tip = AcrossTip::OutOfRangeAfterEnd;
    bad.later_tip = Some(TIP_HEIGHT + 300);
    let (status, detail) = range_error_contracts(bad).await?;
    assert_eq!(status, "fail");
    assert!(
        detail.contains("delivered every height and still ended OutOfRange"),
        "{detail}"
    );
    Ok(())
}

#[tokio::test]
async fn across_tip_endless_stream_fails_at_the_requested_width() -> Result<()> {
    let mut bad = MockLightwalletd::zinder_regtest();
    bad.across_tip = AcrossTip::Endless;
    let (status, detail) = range_error_contracts(bad).await?;
    assert_eq!(status, "fail");
    assert!(detail.contains("returned more than"), "{detail}");
    Ok(())
}

#[tokio::test]
async fn across_tip_range_follows_a_tip_that_advances_during_the_check() -> Result<()> {
    let mut advancing = MockLightwalletd::zinder_regtest();
    advancing.range_tip = Some(TIP_HEIGHT + 3);
    advancing.later_tip = Some(TIP_HEIGHT + 3);
    let (status, detail) = range_error_contracts(advancing).await?;
    assert_eq!(status, "pass", "{detail}");
    assert!(detail.contains(&format!("through height {}", TIP_HEIGHT + 3)));
    Ok(())
}

#[tokio::test]
async fn across_tip_range_accepts_a_tip_lowered_during_the_check() -> Result<()> {
    let mut lowered = MockLightwalletd::zinder_regtest();
    lowered.range_tip = Some(TIP_HEIGHT - 2);
    lowered.later_tip = Some(TIP_HEIGHT - 2);
    let (status, detail) = range_error_contracts(lowered).await?;
    assert_eq!(status, "pass", "{detail}");
    assert!(detail.contains("lowered tip"), "{detail}");
    Ok(())
}

#[tokio::test]
async fn across_tip_range_retries_an_unexplained_short_prefix_once() -> Result<()> {
    let recovering = MockLightwalletd::zinder_regtest();
    recovering
        .short_prefix_first_across_tip
        .store(true, Ordering::Release);
    let requests = Arc::clone(&recovering.across_tip_requests);
    let (status, detail) = range_error_contracts(recovering).await?;
    assert_eq!(status, "pass", "{detail}");
    assert_eq!(requests.load(Ordering::Acquire), 2);
    Ok(())
}

#[tokio::test]
async fn across_tip_range_retries_once_after_an_aborted_stream() -> Result<()> {
    let aborting = MockLightwalletd::zinder_regtest();
    aborting
        .abort_first_across_tip
        .store(true, Ordering::Release);
    let (status, detail) = range_error_contracts(aborting).await?;
    assert_eq!(status, "pass", "{detail}");
    Ok(())
}
