use std::{fs, future::Future, net::SocketAddr, path::Path, sync::Arc, thread, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use eyre::{Result, ensure, eyre};
use http::{Request, header as http_header};
use http_body_util::{BodyExt as _, Full};
use prost::{Message, bytes::Bytes};
use reqwest::{Client, header};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, timeout_at},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    body::Body,
    transport::{Channel, Server},
};
use tonic_web::GrpcWebLayer;
use tower::{ServiceBuilder, ServiceExt as _};
use zinder_core::{
    BlockHeight, BlockId, CompactBlock, CompactChainMetadata, CompactSaplingOutput,
    CompactSaplingSpend, CompactShieldedAction, CompactTransaction, CompactTransactionData,
    CompactTransparentInput, CompactTransparentOutput, Network, TransactionId,
    wire::encode_height_key_ascending,
};
use zinder_lightwalletd::LightwalletdGrpcAdapter;
use zinder_proto::compat::lightwalletd::{
    self, CompactBlock as LwdCompactBlock, PoolType,
    compact_tx_streamer_client::CompactTxStreamerClient, compact_tx_streamer_server::SERVICE_NAME,
};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureBlock, FixtureTransactionRows,
    WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

use super::{
    CONTENT_TYPE, CompatProcess, ORIGIN, TEXT_CONTENT_TYPE, post_web_request, read_web_response,
};

const SEALED_SEGMENT_BLOCKS: u32 = 4_096;
const SETTLED_BLOCKS: u32 = 4_096;
const TOTAL_BLOCKS: u32 = 4_196;
/// Bounds every wait in a boundary scenario. The nextest kill window for these
/// tests must stay longer, so an expired wait reports itself.
const SCENARIO_DEADLINE: Duration = Duration::from_secs(50);

/// Bounds the waits of one scenario by a single deadline and records how long
/// each phase took, so a wait that expires names the operation still
/// outstanding and where the earlier time went.
struct ScenarioClock {
    started: Instant,
    limit: Duration,
    phase: &'static str,
    phase_started: Instant,
    finished_phases: Vec<(&'static str, Duration)>,
}

impl ScenarioClock {
    fn start(limit: Duration, phase: &'static str) -> Self {
        let started = Instant::now();
        Self {
            started,
            limit,
            phase,
            phase_started: started,
            finished_phases: Vec::new(),
        }
    }

    /// Ends the current phase and starts `phase`.
    fn begin(&mut self, phase: &'static str) {
        let now = Instant::now();
        self.finished_phases
            .push((self.phase, now.duration_since(self.phase_started)));
        self.phase = phase;
        self.phase_started = now;
    }

    async fn wait_for<T>(
        &self,
        operation: impl FnOnce() -> String,
        wait: impl Future<Output = T>,
    ) -> Result<T> {
        timeout_at(self.started + self.limit, wait)
            .await
            .map_err(|_| {
                let mut phases = self
                    .finished_phases
                    .iter()
                    .map(|(phase, took)| format!("{phase} took {took:?}"))
                    .collect::<Vec<_>>();
                phases.push(format!(
                    "{} has run for {:?}",
                    self.phase,
                    self.phase_started.elapsed()
                ));
                eyre!(
                    "the {:?} scenario deadline passed while waiting for {}; {}",
                    self.limit,
                    operation(),
                    phases.join(", ")
                )
            })
    }

    /// Runs the current phase's synchronous fixture work on its own thread so
    /// the deadline can report it, then starts `next_phase`. Runtime shutdown
    /// waits for `spawn_blocking` work, which would hold an expired wait's
    /// report until the kill window. The runtime does not own this thread, so
    /// the report returns at once and the process exit ends the work.
    async fn build<T: Send + 'static>(
        &mut self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
        next_phase: &'static str,
    ) -> Result<T> {
        let (built_tx, built_rx) = oneshot::channel();
        thread::Builder::new()
            .name(format!("{} fixture", self.phase))
            .spawn(move || drop(built_tx.send(work())))?;
        let built = self
            .wait_for(|| self.phase.to_owned(), built_rx)
            .await?
            .map_err(|_| eyre!("the {} work panicked", self.phase))??;
        self.begin(next_phase);
        Ok(built)
    }
}

#[derive(Clone, Copy)]
enum RangeRpc {
    BlockRange,
    BlockRangeNullifiers,
}

impl RangeRpc {
    const fn method(self) -> &'static str {
        match self {
            Self::BlockRange => "GetBlockRange",
            Self::BlockRangeNullifiers => "GetBlockRangeNullifiers",
        }
    }
}

fn boundary_txs(height_num: u32) -> Vec<CompactTransaction> {
    if !matches!(height_num, 4_095..=4_098) {
        return Vec::new();
    }
    let seed = height_num.to_le_bytes()[0];
    let mut txid_bytes = [seed; 32];
    txid_bytes[..4].copy_from_slice(&height_num.to_le_bytes());
    let mut cmx = [0_u8; 32];
    cmx[0] = seed;
    vec![CompactTransaction {
        index: 0,
        transaction_id: TransactionId::from_bytes(txid_bytes),
        data: CompactTransactionData {
            fee_zat: Some(2_000),
            transparent_inputs: vec![CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes([seed.wrapping_add(1); 32]),
                previous_output_index: 0,
            }],
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 1_500,
                script_pub_key: vec![0x51],
            }],
            sapling_spends: vec![CompactSaplingSpend {
                nullifier: [seed.wrapping_add(2); 32],
            }],
            sapling_outputs: vec![CompactSaplingOutput {
                commitment: cmx,
                ephemeral_key: [seed.wrapping_add(3); 32],
                ciphertext: [seed.wrapping_add(4); 52],
            }],
            orchard_actions: vec![CompactShieldedAction {
                nullifier: [seed.wrapping_add(5); 32],
                commitment: cmx,
                ephemeral_key: [seed.wrapping_add(6); 32],
                ciphertext: [seed.wrapping_add(7); 52],
            }],
            ..Default::default()
        },
    }]
}

fn attach_boundary_block(
    mut chain: ChainFixture,
    blk: &FixtureBlock,
    txs: &[CompactTransaction],
) -> Result<ChainFixture> {
    if txs.is_empty() {
        return Ok(chain);
    }
    for tx in txs {
        let index = u32::try_from(tx.index)?;
        let mut rows = FixtureTransactionRows::from_raw_transaction(
            tx.transaction_id,
            blk.height,
            blk.hash,
            index,
            vec![blk.height.value().to_le_bytes()[0]; 16],
        );
        rows.facts.public_facts.counts.sapling_spend_count =
            u32::try_from(tx.data.sapling_spends.len())?;
        rows.facts.public_facts.counts.sapling_output_count =
            u32::try_from(tx.data.sapling_outputs.len())?;
        rows.facts.public_facts.counts.orchard_action_count =
            u32::try_from(tx.data.orchard_actions.len())?;
        chain = chain.with_transaction_rows(rows);
    }
    let compact = CompactBlock::new(
        BlockId::new(blk.height, blk.hash),
        blk.parent_hash,
        blk.block_time_seconds,
        txs.to_vec(),
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;
    Ok(chain.with_compact_block_artifact(compact))
}

fn verify_only_first_segment_sealed(primary: &Path) -> Result<()> {
    let shielded_dir = primary.join("segments").join("shielded");
    let expected_name = format!("0000000001-{SEALED_SEGMENT_BLOCKS:010}.zshrng01");
    ensure!(
        shielded_dir.join(&expected_name).is_file(),
        "expected sealed segment {expected_name} in {}",
        shielded_dir.display()
    );
    let mut segment_names = Vec::new();
    for entry in fs::read_dir(&shielded_dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.ends_with(".zshrng01") {
            segment_names.push(name);
        }
    }
    ensure!(
        segment_names == vec![expected_name],
        "expected 4097+ to remain in live_tail_block, found segments {segment_names:?}"
    );
    Ok(())
}

fn build_boundary_writer(retention: RawBlobRetention) -> Result<CanonicalWriterFixture> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(retention)
        .extend_blocks(TOTAL_BLOCKS);
    for height_num in 4_095_u32..=4_098 {
        let height = BlockHeight::new(height_num);
        let blk = chain
            .block_at(height)
            .cloned()
            .ok_or_else(|| eyre!("missing fixture block at {height_num}"))?;
        let txs = boundary_txs(height_num);
        chain = attach_boundary_block(chain, &blk, &txs)?;
    }
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED_BLOCKS)),
        &sample_regtest_upgrade_activations(),
    )?;
    verify_only_first_segment_sealed(writer.canonical_primary_path())?;
    Ok(writer)
}

fn range_request(start: u64, end: u64, pool_types: &[i32]) -> lightwalletd::BlockRange {
    lightwalletd::BlockRange {
        start: Some(lightwalletd::BlockId {
            height: start,
            hash: Vec::new(),
        }),
        end: Some(lightwalletd::BlockId {
            height: end,
            hash: Vec::new(),
        }),
        pool_types: pool_types.to_vec(),
    }
}

#[allow(
    deprecated,
    reason = "Regression tests cover legacy GetBlockRangeNullifiers gRPC-Web parity."
)]
async fn collect_native_range(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    rpc: RangeRpc,
    request: &lightwalletd::BlockRange,
) -> Result<Vec<Vec<u8>>> {
    let mut stream = match rpc {
        RangeRpc::BlockRange => client.get_block_range(request.clone()).await?.into_inner(),
        RangeRpc::BlockRangeNullifiers => client
            .get_block_range_nullifiers(request.clone())
            .await?
            .into_inner(),
    };
    let mut encoded = Vec::new();
    while let Some(block) = stream.message().await? {
        encoded.push(block.encode_to_vec());
    }
    Ok(encoded)
}

fn assert_decoded_chain(encoded: &[Vec<u8>], first: u64, last: u64) -> Result<()> {
    let expected_heights: Vec<u64> = if first <= last {
        (first..=last).collect()
    } else {
        (last..=first).rev().collect()
    };
    ensure!(
        encoded.len() == expected_heights.len(),
        "decoded {} blocks, expected {} ({first}..={last})",
        encoded.len(),
        expected_heights.len()
    );
    let descending = first > last;
    let mut prior: Option<LwdCompactBlock> = None;
    for (bytes, expected_height) in encoded.iter().zip(expected_heights) {
        let block = LwdCompactBlock::decode(bytes.as_slice())?;
        assert_eq!(block.height, expected_height);
        if let Some(prev) = prior {
            if descending {
                assert_eq!(prev.prev_hash, block.hash);
            } else {
                assert_eq!(block.prev_hash, prev.hash);
            }
        }
        prior = Some(block);
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct WebTarget {
    addr: SocketAddr,
    expect_cors: bool,
}

struct DualEndpoint {
    addr: SocketAddr,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    _store: WalletServingStoreFixture,
}

fn build_boundary_query() -> Result<(WalletServingStoreFixture, WalletServingQuery<()>)> {
    let mut paths = build_boundary_writer(RawBlobRetention::None)?.into_serving_store_fixture()?;
    let (mut canonical, wallet) = paths.take_readers()?;
    canonical.try_catch_up()?;
    let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
    let pair = WalletServingReadPair::new(reader, Arc::new(RocksDbWalletReader::new(wallet)))?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    Ok((paths, query))
}

impl DualEndpoint {
    async fn start(clock: &mut ScenarioClock) -> Result<Self> {
        let (paths, query) = clock
            .build(build_boundary_query, "listener startup")
            .await?;
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(
            Server::builder()
                .accept_http1(true)
                .layer(GrpcWebLayer::new())
                .add_service(LightwalletdGrpcAdapter::new(query).into_server())
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Ok(Self {
            addr,
            task,
            _store: paths,
        })
    }

    const fn target(&self) -> WebTarget {
        WebTarget {
            addr: self.addr,
            expect_cors: false,
        }
    }
}

impl Drop for DualEndpoint {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn range_heights(request: &lightwalletd::BlockRange) -> (u64, u64) {
    (
        request.start.as_ref().map_or(0, |id| id.height),
        request.end.as_ref().map_or(0, |id| id.height),
    )
}

/// Names one range request for a wait that expires.
fn describe(transport: &str, rpc: RangeRpc, request: &lightwalletd::BlockRange) -> String {
    let (start, end) = range_heights(request);
    format!(
        "{transport} {} {start}..={end} with pool types {:?}",
        rpc.method(),
        request.pool_types
    )
}

/// A wallet's native and browser clients for one listener. The scenario clock
/// bounds every request and stream they wait on.
struct RangeClients {
    target: WebTarget,
    http: Client,
    native: CompactTxStreamerClient<Channel>,
    clock: ScenarioClock,
}

impl RangeClients {
    /// Waits for the native client to connect, which ends listener startup.
    async fn new(
        target: WebTarget,
        mut clock: ScenarioClock,
        native: impl Future<Output = Result<CompactTxStreamerClient<Channel>>>,
    ) -> Result<Self> {
        let native = clock
            .wait_for(
                || format!("a native client to connect to {}", target.addr),
                native,
            )
            .await??;
        clock.begin("stream waits");
        Ok(Self {
            target,
            http: Client::builder().http1_only().build()?,
            native,
            clock,
        })
    }

    async fn web_messages(
        &self,
        rpc: RangeRpc,
        request: &lightwalletd::BlockRange,
        encoding: &str,
        expected_code: Code,
    ) -> Result<Vec<Vec<u8>>> {
        let response = post_web_request(
            &self.http,
            self.target.addr,
            rpc.method(),
            encoding,
            request,
        )
        .await?;
        if self.target.expect_cors {
            assert_eq!(
                response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
                ORIGIN
            );
        }
        read_web_response(response, encoding, expected_code as i32).await
    }

    async fn web_parity(
        &mut self,
        rpc: RangeRpc,
        request: &lightwalletd::BlockRange,
    ) -> Result<Vec<Vec<u8>>> {
        let (start, end) = range_heights(request);
        let expected = self
            .clock
            .wait_for(
                || describe("native", rpc, request),
                collect_native_range(&mut self.native, rpc, request),
            )
            .await??;
        assert_decoded_chain(&expected, start, end)?;
        for encoding in [CONTENT_TYPE, TEXT_CONTENT_TYPE] {
            let actual = self
                .clock
                .wait_for(
                    || describe(encoding, rpc, request),
                    self.web_messages(rpc, request, encoding, Code::Ok),
                )
                .await??;
            assert_eq!(
                actual,
                expected,
                "{} {encoding} {start}..={end}",
                rpc.method()
            );
        }
        Ok(expected)
    }

    async fn web_error_status(
        &self,
        rpc: RangeRpc,
        request: &lightwalletd::BlockRange,
        expected_code: Code,
    ) -> Result<()> {
        for encoding in [CONTENT_TYPE, TEXT_CONTENT_TYPE] {
            let messages = self
                .clock
                .wait_for(
                    || describe(encoding, rpc, request),
                    self.web_messages(rpc, request, encoding, expected_code),
                )
                .await??;
            assert_eq!(messages, Vec::<Vec<u8>>::new());
        }
        Ok(())
    }

    #[allow(
        deprecated,
        reason = "Tests terminal statuses on both GetBlockRange and GetBlockRangeNullifiers."
    )]
    async fn terminal_error_statuses(&mut self) -> Result<()> {
        let past_tip = range_request(
            u64::from(TOTAL_BLOCKS) + 1,
            u64::from(TOTAL_BLOCKS) + 2,
            &[],
        );
        let unretained_zero = range_request(0, 4_097, &[]);
        let missing_start = lightwalletd::BlockRange {
            start: None,
            end: Some(lightwalletd::BlockId {
                height: 4_097,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        };
        for (req, expected_code) in [
            (&past_tip, Code::OutOfRange),
            (&unretained_zero, Code::NotFound),
            (&missing_start, Code::InvalidArgument),
        ] {
            let range_err = self
                .clock
                .wait_for(
                    || describe("native", RangeRpc::BlockRange, req),
                    self.native.get_block_range(req.clone()),
                )
                .await?
                .err()
                .ok_or_else(|| eyre!("expected GetBlockRange {expected_code:?}"))?;
            assert_eq!(range_err.code(), expected_code);
            let nullifier_err = self
                .clock
                .wait_for(
                    || describe("native", RangeRpc::BlockRangeNullifiers, req),
                    self.native.get_block_range_nullifiers(req.clone()),
                )
                .await?
                .err()
                .ok_or_else(|| eyre!("expected GetBlockRangeNullifiers {expected_code:?}"))?;
            assert_eq!(nullifier_err.code(), expected_code);
            self.web_error_status(RangeRpc::BlockRange, req, expected_code)
                .await?;
            self.web_error_status(RangeRpc::BlockRangeNullifiers, req, expected_code)
                .await?;
        }
        Ok(())
    }

    async fn pool_subset_parity(
        &mut self,
        range_asc: &[Vec<u8>],
        nf_asc: &[Vec<u8>],
    ) -> Result<()> {
        for pool in [PoolType::Sapling as i32, PoolType::Orchard as i32] {
            let asc = range_request(4_094, 4_099, &[pool]);
            let desc = range_request(4_099, 4_094, &[pool]);
            let pool_range = self.web_parity(RangeRpc::BlockRange, &asc).await?;
            self.web_parity(RangeRpc::BlockRange, &desc).await?;
            assert_boundary_payloads_differ(
                &pool_range,
                range_asc,
                "pool subset range vs default",
            )?;
            let pool_nf = self
                .web_parity(RangeRpc::BlockRangeNullifiers, &asc)
                .await?;
            self.web_parity(RangeRpc::BlockRangeNullifiers, &desc)
                .await?;
            assert_boundary_payloads_differ(&pool_nf, nf_asc, "pool subset nullifiers vs default")?;
        }
        Ok(())
    }
}

fn assert_boundary_payloads_differ(left: &[Vec<u8>], right: &[Vec<u8>], label: &str) -> Result<()> {
    ensure!(left.len() == 6 && right.len() == 6);
    assert_ne!(
        left[1..=2],
        right[1..=2],
        "{label} on sealed side 4095..=4096"
    );
    assert_ne!(
        left[3..=4],
        right[3..=4],
        "{label} on live-tail side 4097..=4098"
    );
    Ok(())
}

#[tokio::test]
async fn browser_wallet_streams_canonical_ranges_and_nullifiers_across_sealed_boundary()
-> Result<()> {
    let mut clock = ScenarioClock::start(SCENARIO_DEADLINE, "fixture construction");
    let endpoint = DualEndpoint::start(&mut clock).await?;
    let addr = endpoint.addr;
    let mut clients = RangeClients::new(endpoint.target(), clock, async move {
        Ok(CompactTxStreamerClient::connect(format!("http://{addr}")).await?)
    })
    .await?;

    // Multi-frame crossing (>16 KiB opening batch) across 4096 -> 4097.
    let wide = range_request(3_950, 4_105, &[]);
    let wide_blocks = clients.web_parity(RangeRpc::BlockRange, &wide).await?;
    let wide_nullifiers = clients
        .web_parity(RangeRpc::BlockRangeNullifiers, &wide)
        .await?;
    assert!(
        wide_blocks.iter().map(Vec::len).sum::<usize>() > 8 * 1024
            && wide_nullifiers.iter().map(Vec::len).sum::<usize>() > 8 * 1024
    );

    let default_asc = range_request(4_094, 4_099, &[]);
    let default_desc = range_request(4_099, 4_094, &[]);
    let range_asc = clients
        .web_parity(RangeRpc::BlockRange, &default_asc)
        .await?;
    clients
        .web_parity(RangeRpc::BlockRange, &default_desc)
        .await?;
    let nf_asc = clients
        .web_parity(RangeRpc::BlockRangeNullifiers, &default_asc)
        .await?;
    clients
        .web_parity(RangeRpc::BlockRangeNullifiers, &default_desc)
        .await?;
    assert_boundary_payloads_differ(&range_asc, &nf_asc, "range vs nullifiers")?;

    clients.pool_subset_parity(&range_asc, &nf_asc).await?;
    clients.terminal_error_statuses().await
}

#[tokio::test]
async fn a_stalled_range_stream_fails_with_the_outstanding_operation_named() -> Result<()> {
    const STALL_LIMIT: Duration = Duration::from_secs(2);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    // Accepts connections and never answers them, as a stalled listener would.
    let stalled = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                std::future::pending::<()>().await;
                drop(socket);
            });
        }
    });
    let target = WebTarget {
        addr,
        expect_cors: false,
    };
    let mut clients = RangeClients::new(
        target,
        ScenarioClock::start(STALL_LIMIT, "listener startup"),
        async move {
            Ok(CompactTxStreamerClient::new(
                Channel::from_shared(format!("http://{addr}"))?.connect_lazy(),
            ))
        },
    )
    .await?;

    let started = Instant::now();
    let outcome = clients
        .web_parity(RangeRpc::BlockRange, &range_request(3_950, 4_105, &[]))
        .await;
    let waited = started.elapsed();
    stalled.abort();
    let report = outcome
        .err()
        .ok_or_else(|| eyre!("a listener that never answers returned a range"))?
        .to_string();
    ensure!(
        waited < STALL_LIMIT + Duration::from_secs(3),
        "the stalled stream ran for {waited:?}"
    );
    ensure!(
        report.contains(
            "scenario deadline passed while waiting for native GetBlockRange 3950..=4105"
        ) && report.contains("listener startup took")
            && report.contains("stream waits has run for"),
        "unexpected report: {report}"
    );
    Ok(())
}

/// Drops its own runtime the way `#[tokio::test]` does before returning.
///
/// That drop waits for the runtime's blocking threads, so a fixture build
/// still running on one would hold back the report.
#[test]
fn an_overrunning_fixture_build_is_reported_before_its_runtime_shuts_down() -> Result<()> {
    const BUILD_LIMIT: Duration = Duration::from_millis(500);
    const OVERRUN: Duration = Duration::from_secs(30);
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let started = Instant::now();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let outcome = runtime.block_on(async {
        let mut clock = ScenarioClock::start(BUILD_LIMIT, "fixture construction");
        // Stands in for a fixture build that outlasts the kill window.
        clock
            .build(
                move || {
                    let _ = release_rx.recv_timeout(OVERRUN);
                    Ok(())
                },
                "listener startup",
            )
            .await
    });
    drop(runtime);
    let waited = started.elapsed();
    drop(release_tx);
    let report = outcome
        .err()
        .ok_or_else(|| eyre!("an overrunning fixture build was reported as built"))?
        .to_string();
    ensure!(
        waited < BUILD_LIMIT + Duration::from_secs(3),
        "the overrunning build was reported after {waited:?}"
    );
    ensure!(
        report.contains("scenario deadline passed while waiting for fixture construction")
            && report.contains("fixture construction has run for"),
        "unexpected report: {report}"
    );
    Ok(())
}

#[tokio::test]
async fn light_wallet_browser_listener_streams_canonical_boundary_and_nullifiers() -> Result<()> {
    let mut clock = ScenarioClock::start(SCENARIO_DEADLINE, "fixture construction");
    let writer = clock
        .build(
            || build_boundary_writer(RawBlobRetention::None),
            "listener startup",
        )
        .await?;
    let runtime = clock
        .wait_for(
            || "the light-wallet listener to start".to_owned(),
            CompatProcess::start_with_writer(
                "light-wallet",
                Some(ORIGIN),
                writer,
                RawBlobRetention::None,
                "",
            ),
        )
        .await??;
    let target = WebTarget {
        addr: runtime.addr,
        expect_cors: true,
    };
    let mut clients = RangeClients::new(target, clock, runtime.native_client()).await?;

    let sap = PoolType::Sapling as i32;
    for req in [
        range_request(3_950, 4_105, &[]),
        range_request(4_094, 4_099, &[]),
        range_request(4_094, 4_099, &[sap]),
        range_request(4_099, 4_094, &[]),
    ] {
        clients.web_parity(RangeRpc::BlockRange, &req).await?;
    }
    clients
        .web_parity(
            RangeRpc::BlockRangeNullifiers,
            &range_request(4_094, 4_099, &[]),
        )
        .await?;
    Ok(())
}

#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn corrupt_live_tail_block(primary: &Path, height: BlockHeight) -> Result<()> {
    let options = rust_rocksdb::Options::default();
    let families = rust_rocksdb::DB::list_cf(&options, primary)?;
    let db = rust_rocksdb::DB::open_cf(&options, primary, &families)?;
    let family = db
        .cf_handle("live_tail_block")
        .ok_or_else(|| eyre!("canonical primary has no live_tail_block family"))?;
    let key = encode_height_key_ascending(height);
    db.put_cf(&family, key, b"corrupt-live-tail")?;
    db.flush_cf(&family)?;
    Ok(())
}

fn in_process_web_request(
    rpc: RangeRpc,
    encoding: &str,
    range: &lightwalletd::BlockRange,
) -> Result<Request<Body>> {
    let mut wire = vec![0];
    wire.extend_from_slice(&u32::try_from(range.encoded_len())?.to_be_bytes());
    range.encode(&mut wire)?;
    if encoding == TEXT_CONTENT_TYPE {
        wire = STANDARD.encode(wire).into_bytes();
    }
    Ok(Request::post(format!("/{SERVICE_NAME}/{}", rpc.method()))
        .header(http_header::CONTENT_TYPE, encoding)
        .header(http_header::ACCEPT, encoding)
        .body(Body::new(Full::new(Bytes::from(wire))))?)
}

#[tokio::test]
async fn browser_canonical_streams_report_mid_stream_data_loss_at_live_tail_boundary() -> Result<()>
{
    // Pull-driven 32 KiB resident quanta do not necessarily align a chunk
    // boundary onto height 4,096; any contiguous non-empty prefix ending at or
    // before 4,096 followed by `Code::DataLoss` proves mid-stream failure
    // handling across the settled-to-live-tail boundary.
    const OPENING_CHUNK_BLOCKS: u64 = 1_000;
    const BOUNDARY_START: u64 = 4_096 - (1_000 + OPENING_CHUNK_BLOCKS) + 1;
    let writer = build_boundary_writer(RawBlobRetention::None)?;
    let primary = writer.canonical_primary_path().to_path_buf();
    let mut paths = writer.into_serving_store_fixture()?;
    corrupt_live_tail_block(&primary, BlockHeight::new(4_097))?;

    let (mut canonical, wallet) = paths.take_readers()?;
    canonical.try_catch_up()?;
    let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
    let pair = WalletServingReadPair::new(reader, Arc::new(RocksDbWalletReader::new(wallet)))?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    let server = ServiceBuilder::new()
        .layer(GrpcWebLayer::new())
        .service(LightwalletdGrpcAdapter::new(query).into_server());

    let request = range_request(BOUNDARY_START, 4_099, &[]);
    for rpc in [RangeRpc::BlockRange, RangeRpc::BlockRangeNullifiers] {
        for encoding in [CONTENT_TYPE, TEXT_CONTENT_TYPE] {
            let response = server
                .clone()
                .oneshot(in_process_web_request(rpc, encoding, &request)?)
                .await?;
            ensure!(
                response.status().is_success(),
                "HTTP status {}",
                response.status()
            );
            ensure!(
                response.headers()[http_header::CONTENT_TYPE] == encoding,
                "unexpected content type"
            );
            let header_status = response
                .headers()
                .get("grpc-status")
                .map(|code| code.to_str()?.parse::<i32>().map_err(eyre::Report::from))
                .transpose()?;
            let body = response.into_body().collect().await?.to_bytes();
            let messages =
                super::decode_web_frames(&body, encoding, header_status, Code::DataLoss as i32)?;
            ensure!(
                !messages.is_empty(),
                "expected non-empty prefix before live-tail corruption"
            );
            let last_height = BOUNDARY_START + u64::try_from(messages.len())? - 1;
            ensure!(
                last_height <= 4_096,
                "emitted height {last_height} past corrupt live-tail boundary 4,096"
            );
            assert_decoded_chain(&messages, BOUNDARY_START, last_height)?;
        }
    }
    Ok(())
}
