//! Integration tests for `zinder compat check` against mock `CompactTxStreamer` listeners.

use std::{net::SocketAddr, pin::Pin, time::Duration};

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
        Ok(Response::new(BlockId {
            height: self.tip_height,
            hash: Self::block_hash_internal(self.tip_height),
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
        if start > self.tip_height || end > self.tip_height {
            return Err(Status::out_of_range("range above tip"));
        }
        let blocks: Vec<std::result::Result<CompactBlock, Status>> = (start..=end)
            .map(|height| Ok(self.default_range_block(height)))
            .collect();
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
