//! `pqTransparentSupport` and the forwarding of post-quantum lookups follow
//! what the node answers the support probe.

use super::*;
use zinder_core::wire::{encode_post_quantum_lookup, parse_post_quantum_lookup};

/// Wait between probes, short enough for a test to see several.
const PROBE_INTERVAL: Duration = Duration::from_millis(5);

/// What the stub node answers `getaddressbalance`.
#[derive(Clone, Copy, Debug)]
enum ProbeAnswer {
    Balance,
    Refused(i64),
    Malformed,
    Dropped,
    RateLimited,
    HttpError,
}

impl ProbeAnswer {
    fn reply(self) -> RpcReply {
        match self {
            Self::Balance => RpcReply::result(json!({"balance": 0, "received": 0})),
            Self::Refused(code) => RpcReply::error_with_code(code, "refused"),
            Self::Malformed => RpcReply::result(json!({"balance": "0"})),
            Self::Dropped => RpcReply::Close,
            Self::RateLimited => RpcReply::RateLimited,
            Self::HttpError => RpcReply::HttpStatus(503),
        }
    }
}

/// A light-wallet fixture whose node answers the support probe with an
/// answer the test changes while the probe runs.
struct ProbedFixture {
    fixture: Fixture,
    answer: Arc<parking_lot::Mutex<ProbeAnswer>>,
    _stop_probe: tokio_util::sync::DropGuard,
}

impl ProbedFixture {
    fn start(
        answer: ProbeAnswer,
        schedule: &zinder_core::NetworkUpgradeActivations,
        replies: impl IntoIterator<Item = JsonRpcStub>,
    ) -> Result<Self> {
        Self::start_with_reads(answer, schedule, replies, ForwardedReadLimit::default())
    }

    fn start_with_reads(
        answer: ProbeAnswer,
        schedule: &zinder_core::NetworkUpgradeActivations,
        replies: impl IntoIterator<Item = JsonRpcStub>,
        reads: ForwardedReadLimit,
    ) -> Result<Self> {
        let answer = Arc::new(parking_lot::Mutex::new(answer));
        let node_answer = Arc::clone(&answer);
        let probe_reply =
            method("getaddressbalance").reply_with(move |_| node_answer.lock().reply());
        let fixture = Fixture::with_reads(
            &ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
            schedule,
            std::iter::once(probe_reply).chain(replies),
            Duration::from_secs(2),
            reads,
        )?;
        assert!(
            fixture.node.requests()?.is_empty(),
            "the node was asked before the probe started"
        );
        let cancel = CancellationToken::new();
        let _probe = fixture
            .adapter
            .spawn_post_quantum_support_probe(PROBE_INTERVAL, cancel.clone());
        Ok(Self {
            fixture,
            answer,
            _stop_probe: cancel.drop_guard(),
        })
    }

    /// Waits until a probe sent after this call has been applied: the probe
    /// after it starts only then.
    async fn next_probe_applied(&self) -> Result<()> {
        let probes =
            || Ok::<_, eyre::Report>(self.fixture.node.requests_for("getaddressbalance")?.len());
        let seen = probes()?;
        tokio::time::timeout(Duration::from_secs(20), async {
            while probes()? < seen + 3 {
                tokio::time::sleep(PROBE_INTERVAL).await;
            }
            Ok::<_, eyre::Report>(())
        })
        .await?
    }

    async fn advertised_after(&self, answer: ProbeAnswer) -> Result<bool> {
        *self.answer.lock() = answer;
        self.next_probe_applied().await?;
        advertises_support(&self.fixture).await
    }
}

async fn advertises_support(fixture: &Fixture) -> Result<bool> {
    Ok(fixture
        .adapter
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner()
        .pq_transparent_support)
}

fn lookup_string() -> String {
    encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5a; 32])
}

fn post_quantum_utxos() -> Request<lightwalletd::GetAddressUtxosArg> {
    Request::new(lightwalletd::GetAddressUtxosArg {
        addresses: vec![lookup_string()],
        ..Default::default()
    })
}

#[tokio::test]
async fn the_probe_turns_support_on_and_off_with_the_node_answer() -> Result<()> {
    let probed = ProbedFixture::start(ProbeAnswer::Refused(-5), &schedule_through_nu8()?, [])?;
    probed.next_probe_applied().await?;
    assert!(!advertises_support(&probed.fixture).await?);

    for refusal in [
        ProbeAnswer::Refused(-5),
        ProbeAnswer::Refused(-32_601),
        ProbeAnswer::Refused(-1),
        ProbeAnswer::Refused(-32_603),
        ProbeAnswer::Malformed,
    ] {
        assert!(probed.advertised_after(ProbeAnswer::Balance).await?);
        assert!(!probed.advertised_after(refusal).await?, "{refusal:?}");
    }

    let requests = probed.fixture.node.requests_for("getaddressbalance")?;
    assert_eq!(
        requests[0].params,
        json!([{"addresses": [encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0; 32])]}])
    );
    Ok(())
}

/// A refusal raises no node-error alert, so this counter shows it.
#[tokio::test]
async fn probes_are_counted_by_outcome() -> Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let rendered = recorder.handle();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let counted = |outcome: &str| {
        let series = format!(
            "zinder_lightwalletd_post_quantum_support_probes_total{{outcome=\"{outcome}\"}} "
        );
        rendered
            .render()
            .lines()
            .find_map(|line| line.strip_prefix(&series)?.parse::<u64>().ok())
            .ok_or_else(|| eyre!("no {outcome} series"))
    };
    let probed = ProbedFixture::start(ProbeAnswer::Balance, &schedule_through_nu8()?, [])?;
    for outcome in ["balance", "refused", "unexpected_reply", "unanswered"] {
        assert_eq!(counted(outcome)?, 0, "{outcome}");
    }
    for (answer, outcome) in [
        (ProbeAnswer::Balance, "balance"),
        (ProbeAnswer::Refused(-5), "refused"),
        (ProbeAnswer::Malformed, "unexpected_reply"),
        (ProbeAnswer::RateLimited, "unanswered"),
    ] {
        probed.advertised_after(answer).await?;
        assert!(counted(outcome)? > 0, "{outcome}");
    }
    Ok(())
}

#[tokio::test]
async fn a_probe_the_node_does_not_answer_keeps_the_last_value() -> Result<()> {
    let unanswered = [
        ProbeAnswer::Dropped,
        ProbeAnswer::RateLimited,
        ProbeAnswer::HttpError,
    ];
    let probed = ProbedFixture::start(ProbeAnswer::Dropped, &schedule_through_nu8()?, [])?;
    for failure in unanswered {
        assert!(!probed.advertised_after(failure).await?, "{failure:?}");
    }
    assert!(probed.advertised_after(ProbeAnswer::Balance).await?);
    for failure in unanswered {
        assert!(probed.advertised_after(failure).await?, "{failure:?}");
    }
    Ok(())
}

#[tokio::test]
async fn supported_lookups_are_forwarded_and_replies_carry_the_post_quantum_lock() -> Result<()> {
    let tip = served_tip(1)?;
    let row = json!({"address": lookup_string(), "txid": "02".repeat(32), "outputIndex": 3,
        "script": "", "satoshis": 5_000, "height": 1});
    let probed = ProbedFixture::start(
        ProbeAnswer::Balance,
        &schedule_through_nu8()?,
        [
            method("getaddressutxos").reply_with(move |_| utxos_at(tip, &json!([row]))),
            method("getaddresstxids").reply_with(|_| RpcReply::result(json!([]))),
        ],
    )?;
    probed.next_probe_applied().await?;
    let adapter = &probed.fixture.adapter;

    let receiver = parse_post_quantum_lookup(&lookup_string(), Network::ZcashRegtest)?;
    let expected = lightwalletd::GetAddressUtxosReply {
        address: lookup_string(),
        txid: vec![0x02; 32],
        index: 3,
        script: Vec::new(),
        value_zat: 5_000,
        height: 1,
        pq: Some(lightwalletd::PqOutputData {
            format: 0,
            scheme: 1,
            commitment: receiver.commitment().to_vec(),
        }),
    };
    let unary = adapter.get_address_utxos(post_quantum_utxos()).await?;
    assert_eq!(
        unary.into_inner().address_utxos,
        std::slice::from_ref(&expected)
    );
    let streamed = adapter
        .get_address_utxos_stream(post_quantum_utxos())
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(streamed, [expected]);

    let balance = adapter
        .get_taddress_balance(Request::new(lightwalletd::AddressList {
            addresses: vec![lookup_string()],
        }))
        .await?;
    assert_eq!(balance.into_inner().value_zat, 5_000);

    let mut history = history_request(1, 1);
    history.get_mut().address = lookup_string();
    let transactions = adapter
        .get_taddress_transactions(history)
        .await?
        .into_inner()
        .collect::<Vec<_>>()
        .await;
    assert!(transactions.is_empty());
    assert_eq!(
        probed.fixture.node.requests_for("getaddresstxids")?[0].params[0]["addresses"],
        json!([lookup_string()])
    );
    Ok(())
}

/// Advertisement and admission follow the same probe answer on every method.
#[tokio::test]
async fn each_address_method_admits_what_the_probe_answer_advertises() -> Result<()> {
    let tip = served_tip(1)?;
    let probed = ProbedFixture::start(
        ProbeAnswer::Refused(-5),
        &schedule_through_nu8()?,
        [
            method("getaddressutxos").reply_with(move |_| utxos_at(tip, &json!([]))),
            method("getaddresstxids").reply_with(|_| RpcReply::result(json!([]))),
        ],
    )?;
    for (answer, supported) in [
        (ProbeAnswer::Refused(-5), false),
        (ProbeAnswer::Balance, true),
        (ProbeAnswer::Refused(-32_601), false),
    ] {
        assert_eq!(probed.advertised_after(answer).await?, supported);
        crate::common::lookup_vectors::assert_post_quantum_admission(
            &probed.fixture.adapter,
            &lookup_string(),
            supported,
        )
        .await?;
    }
    Ok(())
}

/// A transparent address the node cannot read is a node fault, so the status
/// does not name post-quantum support.
#[tokio::test]
async fn a_forwarded_transparent_address_the_node_cannot_read_is_a_node_fault() -> Result<()> {
    let fixture = Fixture::new([method("getaddressutxos")
        .reply_with(|_| RpcReply::error_with_code(-5, "parse error: invalid address"))])?;
    let refused = fixture
        .adapter
        .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
            addresses: vec![ADDRESS.to_owned()],
            ..Default::default()
        }))
        .await
        .err()
        .ok_or_else(|| eyre!("served a lookup the node refused"))?;
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
    assert!(!refused.message().contains("post-quantum"), "{refused:?}");
    Ok(())
}

/// The node can lose support between two probes. Its refusal does not name
/// the address, so only a lookup of post-quantum addresses alone blames them.
#[tokio::test]
async fn a_refused_lookup_is_unimplemented_only_when_every_address_is_post_quantum() -> Result<()> {
    let probed = ProbedFixture::start(
        ProbeAnswer::Balance,
        &schedule_through_nu8()?,
        [method("getaddressutxos")
            .reply_with(|_| RpcReply::error_with_code(-5, "parse error: invalid Bech32 encoding"))],
    )?;
    probed.next_probe_applied().await?;
    for (addresses, code) in [
        (vec![lookup_string()], Code::Unimplemented),
        (
            vec![ADDRESS.to_owned(), lookup_string()],
            Code::FailedPrecondition,
        ),
    ] {
        let utxos = probed
            .fixture
            .adapter
            .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
                addresses: addresses.clone(),
                ..Default::default()
            }))
            .await
            .err();
        let balance = probed
            .fixture
            .adapter
            .get_taddress_balance(Request::new(lightwalletd::AddressList { addresses }))
            .await
            .err();
        for refused in [utxos, balance] {
            let refused = refused.ok_or_else(|| eyre!("served a lookup the node refused"))?;
            assert_eq!(refused.code(), code, "{refused:?}");
            assert_eq!(
                refused.message().contains("post-quantum"),
                code == Code::Unimplemented,
                "{refused:?}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_supporting_node_is_not_asked_before_the_schedule_names_nu8() -> Result<()> {
    let probed = ProbedFixture::start(ProbeAnswer::Balance, &one_upgrade_per_height()?, [])?;
    probed.next_probe_applied().await?;
    assert!(!advertises_support(&probed.fixture).await?);
    let refused = probed
        .fixture
        .adapter
        .get_address_utxos(post_quantum_utxos())
        .await
        .err()
        .ok_or_else(|| eyre!("served a post-quantum lookup without NU8"))?;
    assert_eq!(refused.code(), Code::Unimplemented);
    assert!(
        probed
            .fixture
            .node
            .requests_for("getaddressutxos")?
            .is_empty()
    );
    Ok(())
}

#[test]
fn a_post_quantum_lookup_reads_its_reply_off_the_workers_while_admitted() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(post_quantum_reply_admission())
}

/// Occupies the only blocking thread to prove both sides of the 64 KiB JSON
/// decode boundary:
/// - `< 64 KiB` `GetAddressUtxos` and `GetTaddressBalance` replies complete on
///   the async worker with `0` `spawn_blocking` hops.
/// - `>= 64 KiB` `GetAddressUtxos` replies fetch over HTTP asynchronously,
///   offload JSON deserialization to the blocking pool, keep their response
///   slot while queued, and return it immediately on cancellation without
///   waiting for the blocking pool.
#[allow(
    clippy::too_many_lines,
    reason = "verifies inline small-reply serving and blocking-pool offload for large replies under one occupied blocking thread"
)]
async fn post_quantum_reply_admission() -> Result<()> {
    let tip = served_tip(1)?;
    let small_row = json!({"address": lookup_string(), "txid": "02".repeat(32), "outputIndex": 3,
        "script": "", "satoshis": 5_000, "height": 1});
    let large_rows: Vec<_> = (0_u32..400)
        .map(|output_index| {
            json!({
                "address": lookup_string(),
                "txid": "03".repeat(32),
                "outputIndex": output_index,
                "script": "",
                "satoshis": 1_000,
                "height": 1,
            })
        })
        .collect();
    let large_json = json!(large_rows);
    assert!(
        large_json.to_string().len() >= 64 * 1024,
        "large fixture reply must exceed the 64 KiB blocking decode threshold"
    );
    let large_reply = utxos_at(tip, &large_json);
    let small_json = json!([small_row]);
    assert!(
        small_json.to_string().len() < 64 * 1024,
        "small fixture reply must stay below the 64 KiB blocking decode threshold"
    );
    let small_reply = utxos_at(tip, &small_json);
    let empty_reply = utxos_at(tip, &json!([]));
    let serve_large = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let serve_empty = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let serve_large_flag = std::sync::Arc::clone(&serve_large);
    let serve_empty_flag = std::sync::Arc::clone(&serve_empty);

    let reads = ForwardedReadLimit::new(ForwardedReadConfig::default().with_response_limit(
        ForwardedResponseKind::UtxoResponse,
        std::num::NonZeroU32::MIN,
        0,
    ));
    let probed = ProbedFixture::start_with_reads(
        ProbeAnswer::Balance,
        &schedule_through_nu8()?,
        [method("getaddressutxos").reply_with(move |_| {
            if serve_large_flag.load(std::sync::atomic::Ordering::SeqCst) {
                large_reply.clone()
            } else if serve_empty_flag.load(std::sync::atomic::Ordering::SeqCst) {
                empty_reply.clone()
            } else {
                small_reply.clone()
            }
        })],
        reads.clone(),
    )?;
    probed.next_probe_applied().await?;
    let adapter = &probed.fixture.adapter;

    let logs = zinder_testkit::LogCapture::install_for_target("zinder::source");
    let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let blocking_slot = tokio::task::spawn_blocking(move || {
        let _ = occupied.send(());
        let _ = blocked.blocking_recv();
    });
    entered_blocking_pool.await?;

    // 0-row and < 64 KiB GetAddressUtxos and GetTaddressBalance replies must
    // complete with 0 spawn_blocking hops while the only blocking thread is held.
    let empty_utxos = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_address_utxos(post_quantum_utxos()),
    )
    .await??;
    assert_eq!(empty_utxos.into_inner().address_utxos.len(), 0);

    serve_empty.store(false, std::sync::atomic::Ordering::SeqCst);
    let small_utxos = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_address_utxos(post_quantum_utxos()),
    )
    .await??;
    assert_eq!(small_utxos.into_inner().address_utxos.len(), 1);

    let balance = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_taddress_balance(Request::new(lightwalletd::AddressList {
            addresses: vec![lookup_string()],
        })),
    )
    .await??;
    assert_eq!(balance.into_inner().value_zat, 5_000);
    assert!(
        !logs
            .events()
            .iter()
            .any(|event| event.message()
                == "queued getaddressutxos reply decode on a blocking thread"),
        "small replies must not touch the blocking pool"
    );

    // A >= 64 KiB JSON body fetches asynchronously and offloads deserialization
    // to the blocking pool.
    serve_large.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut lookup = adapter.get_address_utxos(post_quantum_utxos());
    tokio::select! {
        _ = &mut lookup => return Err(eyre!("the >= 64 KiB lookup was answered off the blocking pool")),
        queued = tokio::time::timeout(Duration::from_secs(10), async {
            while !logs.events().iter().any(|event| {
                event.message() == "queued getaddressutxos reply decode on a blocking thread"
            }) {
                tokio::task::yield_now().await;
            }
        }) => queued?,
    }
    refused_while_admitted(adapter).await?;
    drop(lookup);
    reads
        .admit_response(ForwardedResponseKind::UtxoResponse, reads.deadline())
        .await?;

    release
        .send(())
        .map_err(|()| eyre!("blocking pool gate closed early"))?;
    blocking_slot.await?;
    let served = adapter.get_address_utxos(post_quantum_utxos()).await?;
    assert_eq!(served.into_inner().address_utxos.len(), 400);
    Ok(())
}

/// Checks that another lookup still holds the only response slot.
async fn refused_while_admitted(
    adapter: &LightwalletdGrpcAdapter<NodeBackedLightWallet>,
) -> Result<()> {
    let refused = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_address_utxos(post_quantum_utxos()),
    )
    .await
    .map_err(|_| eyre!("a second lookup was admitted"))?
    .err()
    .ok_or_else(|| eyre!("a second lookup was answered"))?;
    refused_for_admission(&refused);
    Ok(())
}

/// Takes the only blocking thread as soon as the node has answered, so the
/// rows can become replies only once the test frees it. A reply built on the
/// async worker would answer the lookup meanwhile.
#[test]
fn a_reply_is_built_off_the_workers_while_admitted() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(reply_construction_admission())
}

#[allow(
    clippy::disallowed_methods,
    reason = "test harness drives deterministic in-memory channel events without backpressure"
)]
async fn reply_construction_admission() -> Result<()> {
    let tip = served_tip(1)?;
    let rows = (0..2_000)
        .map(|index| {
            json!({"address": lookup_string(), "txid": "02".repeat(32), "outputIndex": index,
                "script": "", "satoshis": 5_000, "height": 1})
        })
        .collect::<Vec<_>>();
    let (asked, mut node_asked) = tokio::sync::mpsc::unbounded_channel();
    let (answer, answers) = std::sync::mpsc::channel::<()>();
    let answers = parking_lot::Mutex::new(answers);
    let reads = ForwardedReadLimit::new(ForwardedReadConfig::default().with_response_limit(
        ForwardedResponseKind::UtxoResponse,
        std::num::NonZeroU32::MIN,
        0,
    ));
    let probed = ProbedFixture::start_with_reads(
        ProbeAnswer::Balance,
        &schedule_through_nu8()?,
        [method("getaddressutxos").reply_with(move |_| {
            let _ = asked.send(());
            let _ = answers.lock().recv();
            utxos_at(tip, &json!(rows))
        })],
        reads.clone(),
    )?;
    probed.next_probe_applied().await?;
    let adapter = &probed.fixture.adapter;
    let logs = zinder_testkit::LogCapture::install();

    let mut lookup = adapter.get_address_utxos(post_quantum_utxos());
    tokio::select! {
        _ = &mut lookup => return Err(eyre!("the lookup was answered before its node")),
        asked = node_asked.recv() => asked.ok_or_else(|| eyre!("the node stopped"))?,
    }
    answer.send(())?;
    // Wait until the large reply's JSON decode is queued on the single blocking
    // thread, then queue `blocking_slot` behind it so the thread is held before
    // `utxo_page_replies` runs.
    tokio::select! {
        _ = &mut lookup => return Err(eyre!("the reply was built before blocking_slot queued")),
        queued = tokio::time::timeout(Duration::from_secs(10), async {
            while !logs.events().iter().any(|event| {
                event.message() == "queued getaddressutxos reply decode on a blocking thread"
            }) {
                tokio::task::yield_now().await;
            }
        }) => queued?,
    }
    let (release, blocked) = tokio::sync::oneshot::channel::<()>();
    let blocking_slot = tokio::task::spawn_blocking(move || blocked.blocking_recv());
    tokio::select! {
        _ = &mut lookup => return Err(eyre!("the reply was built off the blocking pool")),
        queued = tokio::time::timeout(Duration::from_secs(10), async {
            while !logs.events().iter().any(|event| {
                event.message() == "queued unspent-output rows on a blocking thread"
            }) {
                tokio::task::yield_now().await;
            }
        }) => queued?,
    }
    refused_while_admitted(adapter).await?;
    drop(lookup);
    reads
        .admit_response(ForwardedResponseKind::UtxoResponse, reads.deadline())
        .await?;

    release
        .send(())
        .map_err(|()| eyre!("blocking pool gate closed early"))?;
    blocking_slot.await??;
    answer.send(())?;
    let served = adapter.get_address_utxos(post_quantum_utxos()).await?;
    assert_eq!(served.into_inner().address_utxos.len(), 2_000);
    Ok(())
}

fn distinct_lookup_strings(count: u32) -> Vec<String> {
    (0..count)
        .map(|key| {
            let mut commitment = [0; 32];
            commitment[..4].copy_from_slice(&key.to_le_bytes());
            encode_post_quantum_lookup(Network::ZcashRegtest, 1, &commitment)
        })
        .collect()
}

fn utxos_of(addresses: Vec<String>) -> Request<lightwalletd::GetAddressUtxosArg> {
    Request::new(lightwalletd::GetAddressUtxosArg {
        addresses,
        ..Default::default()
    })
}

fn unsupporting_fixture() -> Result<Fixture> {
    Fixture::from_chain(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
        &schedule_through_nu8()?,
        [],
        Duration::from_secs(2),
    )
}

/// Counts how often another task runs on the only worker while a request
/// decodes 10,000 addresses. The node offers no support, so the request is
/// refused right after its addresses are decoded.
#[tokio::test]
async fn decoding_a_large_address_list_lets_other_tasks_run() -> Result<()> {
    const ADDRESSES: u32 = 10_000;
    let fixture = unsupporting_fixture()?;
    let turns = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let other_task = tokio::spawn({
        let turns = Arc::clone(&turns);
        async move {
            loop {
                turns.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        }
    });
    let utxos = fixture
        .adapter
        .get_address_utxos(utxos_of(distinct_lookup_strings(ADDRESSES)))
        .await;
    let turns = turns.load(Ordering::Relaxed);
    other_task.abort();
    assert_eq!(utxos.err().map(|s| s.code()), Some(Code::Unimplemented));
    assert!(
        turns >= usize::try_from(ADDRESSES / 512)?,
        "another task ran {turns} times"
    );
    Ok(())
}

/// A list that yields while it decodes is kept outside the response pool, so
/// only 64 may do so at once. Short lists decode in one turn and need no slot.
#[tokio::test]
async fn long_address_lists_past_the_decoding_limit_are_refused_at_once() -> Result<()> {
    let fixture = unsupporting_fixture()?;
    let adapter = &fixture.adapter;
    let long_list = distinct_lookup_strings(257);
    let mut decoding = Vec::new();
    for _ in 0..64 {
        let mut lookup = adapter.get_address_utxos(utxos_of(long_list.clone()));
        assert!(
            futures_util::future::poll_immediate(&mut lookup)
                .await
                .is_none(),
            "a long list decoded in one turn"
        );
        decoding.push(lookup);
    }

    let mut refusals = Vec::new();
    refusals.push(
        adapter
            .get_address_utxos(utxos_of(long_list.clone()))
            .await
            .err(),
    );
    refusals.push(
        adapter
            .get_address_utxos_stream(utxos_of(long_list.clone()))
            .await
            .err(),
    );
    for refused in refusals {
        refused_for_admission(&refused.ok_or_else(|| eyre!("a 65th long list decoded"))?);
    }
    let short = adapter.get_address_utxos(post_quantum_utxos()).await;
    assert_eq!(short.err().map(|s| s.code()), Some(Code::Unimplemented));

    drop(decoding.pop());
    let admitted = adapter.get_address_utxos(utxos_of(long_list)).await;
    assert_eq!(admitted.err().map(|s| s.code()), Some(Code::Unimplemented));
    Ok(())
}
