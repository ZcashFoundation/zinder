use std::sync::Arc;

use async_trait::async_trait;
use eyre::{Result, eyre};
use tokio::sync::Notify;
use zinder_core::{BlockId, Network, NetworkUpgradeActivations};
use zinder_source::{BroadcastNodeProbe, NodeCapabilities, NodeCapability, SourceError};
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};

use super::{LightWalletNodeVerification, ScheduleAgreement, VerificationTarget};
use crate::RocksDbCanonicalReader;

/// How the double answers `getblockhash` for the served tip.
#[derive(Clone, Copy, Debug)]
enum TipAnswer {
    Holds,
    AnotherBlock,
    RateLimited,
}

/// How the double answers `rpc.discover` and `getblockchaininfo`.
#[derive(Clone, Copy, Debug)]
enum ScheduleAnswer {
    Lists,
    LacksBroadcast,
    Unavailable,
}

#[derive(Default)]
struct Calls {
    capability_probes: usize,
    schedule_reads: usize,
    tip_checks: usize,
}

/// A node double that serves `activations` and counts every call.
#[derive(Clone)]
struct CountingNode {
    activations: NetworkUpgradeActivations,
    tip: Arc<parking_lot::Mutex<TipAnswer>>,
    schedule: Arc<parking_lot::Mutex<ScheduleAnswer>>,
    calls: Arc<parking_lot::Mutex<Calls>>,
    /// When set, tip checks wait for a notification before answering.
    tip_gate: Option<Arc<Notify>>,
    /// When set, capability probes wait for a notification before answering.
    schedule_gate: Option<Arc<Notify>>,
}

impl CountingNode {
    fn new(activations: NetworkUpgradeActivations) -> Self {
        Self {
            activations,
            tip: Arc::new(parking_lot::Mutex::new(TipAnswer::Holds)),
            schedule: Arc::new(parking_lot::Mutex::new(ScheduleAnswer::Lists)),
            calls: Arc::default(),
            tip_gate: None,
            schedule_gate: None,
        }
    }

    fn answer_tip(&self, answer: TipAnswer) {
        *self.tip.lock() = answer;
    }

    fn answer_schedule(&self, answer: ScheduleAnswer) {
        *self.schedule.lock() = answer;
    }

    fn counts(&self) -> (usize, usize, usize) {
        let calls = self.calls.lock();
        (
            calls.capability_probes,
            calls.schedule_reads,
            calls.tip_checks,
        )
    }
}

#[async_trait]
impl BroadcastNodeProbe for CountingNode {
    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        self.calls.lock().capability_probes += 1;
        if let Some(gate) = &self.schedule_gate {
            gate.notified().await;
        }
        let answer = *self.schedule.lock();
        let methods = match answer {
            ScheduleAnswer::Lists => vec![
                NodeCapability::JsonRpc,
                NodeCapability::TransactionBroadcast,
            ],
            ScheduleAnswer::LacksBroadcast => vec![NodeCapability::JsonRpc],
            ScheduleAnswer::Unavailable => {
                return Err(SourceError::NodeUnavailable {
                    reason: "Request rejected `503`".to_owned(),
                });
            }
        };
        NodeCapabilities::new(methods).map_err(|_| SourceError::SourceProtocolMismatch {
            reason: "duplicate capability",
        })
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        self.calls.lock().schedule_reads += 1;
        Ok(self.activations.clone())
    }

    async fn holds_block(&self, _block: BlockId) -> Result<bool, SourceError> {
        self.calls.lock().tip_checks += 1;
        if let Some(gate) = &self.tip_gate {
            gate.notified().await;
        }
        let answer = *self.tip.lock();
        match answer {
            TipAnswer::Holds => Ok(true),
            TipAnswer::AnotherBlock => Ok(false),
            TipAnswer::RateLimited => Err(SourceError::NodeRateLimited {
                operation: "getblockhash",
            }),
        }
    }
}

fn target() -> Result<(WalletServingStoreFixture, VerificationTarget)> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let reader = RocksDbCanonicalReader::new(store.take_readers()?.0)?;
    let target = VerificationTarget::from_canonical(&reader, ScheduleAgreement::NewTransactions)?;
    Ok((store, target))
}

#[tokio::test]
async fn a_failed_tip_check_never_forces_a_new_schedule_verification() -> Result<()> {
    let (_store, target) = target()?;
    let node = CountingNode::new(sample_regtest_upgrade_activations());
    let verification = LightWalletNodeVerification::default();

    verification.verify(&node, &target).await?;
    assert_eq!(node.counts(), (1, 1, 1));

    for answer in [TipAnswer::AnotherBlock, TipAnswer::RateLimited] {
        node.answer_tip(answer);
        for _ in 0..8 {
            assert!(verification.verify(&node, &target).await.is_err());
        }
    }
    let rate_limited = verification.verify(&node, &target).await;
    assert!(
        matches!(rate_limited, Err(SourceError::NodeRateLimited { .. })),
        "{rate_limited:?}"
    );
    node.answer_tip(TipAnswer::Holds);
    verification.verify(&node, &target).await?;
    verification
        .verify_schedule_and_capabilities(&node, &target)
        .await?;

    let (probes, schedules, tip_checks) = node.counts();
    assert_eq!(
        (probes, schedules),
        (1, 1),
        "a lagging or rate-limited tip check reset the schedule verification"
    );
    assert_eq!(tip_checks, 19);
    Ok(())
}

#[tokio::test]
async fn a_schedule_verification_makes_no_tip_check() -> Result<()> {
    let schedule = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let reader = RocksDbCanonicalReader::new(store.take_readers()?.0)?;
    let target = VerificationTarget::from_canonical(&reader, ScheduleAgreement::NewTransactions)?;
    let node = CountingNode::new(schedule);
    node.answer_tip(TipAnswer::AnotherBlock);
    let verification = LightWalletNodeVerification::default();

    for _ in 0..4 {
        verification
            .verify_schedule_and_capabilities(&node, &target)
            .await?;
    }
    assert!(verification.verifies_reader(&reader));
    assert_eq!(node.counts(), (1, 1, 0));
    Ok(())
}

/// A table that disagrees only one above the served tip refuses a
/// new-transaction check and is kept.
///
/// Reads reuse that table and a later broadcast rechecks the disagreement.
#[tokio::test]
async fn a_refusal_above_the_served_tip_keeps_the_table_for_served_chain_reads() -> Result<()> {
    let schedule = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let reader = RocksDbCanonicalReader::new(store.take_readers()?.0)?;
    let reads = VerificationTarget::from_canonical(&reader, ScheduleAgreement::ServedChain)?;
    let new_transactions =
        VerificationTarget::from_canonical(&reader, ScheduleAgreement::NewTransactions)?;
    let mut node_table = schedule.activations().to_vec();
    node_table.push(zinder_core::NetworkUpgradeActivation {
        branch_id: zinder_core::ConsensusBranchId::new(0x4242_4242),
        activation_height: reads
            .served_tip()
            .height
            .next()
            .ok_or_else(|| eyre!("the tip is the last height"))?,
        name: "Undecodable".to_owned(),
    });
    let node = CountingNode::new(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        node_table,
    )?);
    let verification = LightWalletNodeVerification::default();

    let refused = verification
        .verify_schedule_and_capabilities(&node, &new_transactions)
        .await;
    assert!(
        matches!(refused, Err(SourceError::SourceProtocolMismatch { .. })),
        "{refused:?}"
    );
    verification.verify(&node, &reads).await?;
    assert_eq!(node.counts(), (1, 1, 1));
    assert!(!verification.verifies_reader(&reader));

    let refused = verification.verify(&node, &new_transactions).await;
    assert!(
        matches!(refused, Err(SourceError::SourceProtocolMismatch { .. })),
        "{refused:?}"
    );
    verification
        .verify_schedule_and_capabilities(&node, &reads)
        .await?;
    assert_eq!(node.counts(), (2, 2, 1));
    Ok(())
}

#[tokio::test]
async fn concurrent_tip_checks_of_one_block_share_one_call_and_keep_no_answer() -> Result<()> {
    let (_store, target) = target()?;
    let gate = Arc::new(Notify::new());
    let node = CountingNode {
        tip_gate: Some(Arc::clone(&gate)),
        ..CountingNode::new(sample_regtest_upgrade_activations())
    };
    let verification = Arc::new(LightWalletNodeVerification::default());
    let target = Arc::new(target);

    let mut checks = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let (verification, node, target) =
            (Arc::clone(&verification), node.clone(), Arc::clone(&target));
        checks.spawn(async move { verification.verify_served_tip(&node, &target).await });
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while node.counts().2 == 0 || verification.tip_checks.running() != 1 {
            tokio::task::yield_now().await;
        }
        // Let every spawned check join the running call before it answers.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    gate.notify_waiters();
    while let Some(check) = checks.join_next().await {
        check??;
    }
    assert_eq!(
        node.counts().2,
        1,
        "concurrent checks of one tip made separate calls"
    );
    assert_eq!(verification.tip_checks.running(), 0);

    node.answer_tip(TipAnswer::AnotherBlock);
    let after = tokio::spawn({
        let (verification, node, target) =
            (Arc::clone(&verification), node.clone(), Arc::clone(&target));
        async move { verification.verify_served_tip(&node, &target).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while node.counts().2 != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    gate.notify_waiters();
    let after = after.await?;
    assert!(
        matches!(after, Err(SourceError::SourceProtocolMismatch { .. })),
        "a completed tip check answered a later caller: {after:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_cancelled_tip_check_leaves_no_running_call_behind() -> Result<()> {
    let (_store, target) = target()?;
    let gate = Arc::new(Notify::new());
    let node = CountingNode {
        tip_gate: Some(Arc::clone(&gate)),
        ..CountingNode::new(sample_regtest_upgrade_activations())
    };
    let verification = Arc::new(LightWalletNodeVerification::default());
    let target = Arc::new(target);
    let check = tokio::spawn({
        let (verification, node, target) =
            (Arc::clone(&verification), node.clone(), Arc::clone(&target));
        async move { verification.verify_served_tip(&node, &target).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while node.counts().2 == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    check.abort();
    assert!(check.await.is_err_and(|error| error.is_cancelled()));
    assert_eq!(verification.tip_checks.running(), 0);

    let node = CountingNode::new(sample_regtest_upgrade_activations());
    verification
        .verify_served_tip(&node, &target)
        .await
        .map_err(|error| eyre!("a later check failed: {error}"))?;
    Ok(())
}

/// Yields until `condition` holds, without letting a paused clock advance.
async fn yield_until(condition: impl Fn() -> bool) -> Result<()> {
    for _ in 0..10_000 {
        if condition() {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err(eyre!("the condition never held"))
}

fn served_reader() -> Result<(WalletServingStoreFixture, RocksDbCanonicalReader)> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let reader = RocksDbCanonicalReader::new(store.take_readers()?.0)?;
    Ok((store, reader))
}

fn new_transactions(reader: &RocksDbCanonicalReader) -> Option<VerificationTarget> {
    VerificationTarget::from_canonical(reader, ScheduleAgreement::NewTransactions).ok()
}

/// Callers waiting on one inconclusive schedule check get the node's own
/// error, and a caller arriving after it makes its own check.
#[tokio::test]
async fn concurrent_callers_share_the_node_error_of_one_schedule_check() -> Result<()> {
    let (_store, target) = target()?;
    let gate = Arc::new(Notify::new());
    let node = CountingNode {
        schedule_gate: Some(Arc::clone(&gate)),
        ..CountingNode::new(sample_regtest_upgrade_activations())
    };
    node.answer_schedule(ScheduleAnswer::Unavailable);
    let verification = Arc::new(LightWalletNodeVerification::default());
    let target = Arc::new(target);

    let mut checks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (verification, node, target) =
            (Arc::clone(&verification), node.clone(), Arc::clone(&target));
        checks.spawn(async move {
            verification
                .verify_schedule_and_capabilities(&node, &target)
                .await
        });
    }
    yield_until(|| node.counts().0 == 1 && verification.schedule_checks.running() == 1).await?;
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    gate.notify_waiters();
    while let Some(check) = checks.join_next().await {
        let refused = check?;
        assert!(
            matches!(&refused, Err(SourceError::NodeUnavailable { reason }) if reason.contains("503")),
            "a waiter did not get the node's error: {refused:?}"
        );
    }
    assert_eq!(
        node.counts().0,
        1,
        "concurrent callers made separate checks"
    );
    assert_eq!(verification.schedule_checks.running(), 0);

    node.answer_schedule(ScheduleAnswer::Lists);
    gate.notify_one();
    verification
        .verify_schedule_and_capabilities(&node, &target)
        .await?;
    assert_eq!(node.counts().0, 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn expired_schedule_discovery_cannot_admit_the_node() -> Result<()> {
    let (_store, target) = target()?;
    let gate = Arc::new(Notify::new());
    let node = CountingNode {
        schedule_gate: Some(Arc::clone(&gate)),
        ..CountingNode::new(sample_regtest_upgrade_activations())
    };
    let verification = LightWalletNodeVerification::default();
    let delayed_discovery = async {
        yield_until(|| node.counts().0 == 1).await?;
        tokio::time::advance(super::STALE_VERIFICATION_GRACE).await;
        gate.notify_one();
        Ok::<_, eyre::Report>(())
    };
    let (verified, advanced) = tokio::join!(verification.verify(&node, &target), delayed_discovery);
    advanced?;
    assert!(matches!(verified, Err(SourceError::NodeUnavailable { .. })));
    assert!(verification.schedule.load().is_none());
    assert_eq!(node.counts(), (1, 1, 0));
    gate.notify_one();
    verification.verify(&node, &target).await?;
    assert_eq!(node.counts(), (2, 2, 1));
    Ok(())
}

/// Requests and the served node identity keep reading the kept check while
/// the background check runs, so neither waits on the node nor flickers.
#[tokio::test(start_paused = true)]
async fn a_running_schedule_check_never_hides_the_kept_answer() -> Result<()> {
    let (_store, reader) = served_reader()?;
    let target = new_transactions(&reader).ok_or_else(|| eyre!("no schedule"))?;
    let gate = Arc::new(Notify::new());
    let node = CountingNode {
        schedule_gate: Some(Arc::clone(&gate)),
        ..CountingNode::new(sample_regtest_upgrade_activations())
    };
    let verification = LightWalletNodeVerification::default();
    gate.notify_one();
    verification
        .verify_schedule_and_capabilities(&node, &target)
        .await?;
    tokio::time::advance(std::time::Duration::from_secs(31)).await;

    let checks = async {
        yield_until(|| node.counts().0 == 2).await?;
        assert!(verification.verifies_reader(&reader));
        verification
            .verify_schedule_and_capabilities(&node, &target)
            .await?;
        assert_eq!(node.counts().0, 2, "a request waited on the running check");
        gate.notify_one();
        yield_until(|| verification.schedule_checks.running() == 0).await?;
        assert!(verification.verifies_reader(&reader));
        Ok::<_, eyre::Report>(())
    };
    tokio::select! {
        never = verification.keep_schedule_fresh(&node, || new_transactions(&reader)) => match never {},
        checked = checks => checked?,
    }
    assert_eq!(node.counts(), (2, 2, 0));
    Ok(())
}

/// A healthy node's kept check is renewed every 30 seconds in the
/// background.
#[tokio::test(start_paused = true)]
async fn a_healthy_schedule_is_checked_again_every_thirty_seconds() -> Result<()> {
    let (_store, reader) = served_reader()?;
    let target = new_transactions(&reader).ok_or_else(|| eyre!("no schedule"))?;
    let node = CountingNode::new(sample_regtest_upgrade_activations());
    let verification = LightWalletNodeVerification::default();
    verification
        .verify_schedule_and_capabilities(&node, &target)
        .await?;

    tokio::select! {
        never = verification.keep_schedule_fresh(&node, || new_transactions(&reader)) => match never {},
        () = tokio::time::sleep(std::time::Duration::from_secs(95)) => {}
    }

    assert_eq!(node.counts(), (4, 4, 0));
    assert!(verification.verifies_reader(&reader));
    Ok(())
}

/// Failing background checks retry a bounded number of times and never
/// extend the kept check past one minute.
#[tokio::test(start_paused = true)]
async fn a_kept_schedule_expires_after_one_minute_while_background_checks_fail() -> Result<()> {
    let (_store, reader) = served_reader()?;
    let target = new_transactions(&reader).ok_or_else(|| eyre!("no schedule"))?;
    let node = CountingNode::new(sample_regtest_upgrade_activations());
    let verification = LightWalletNodeVerification::default();
    verification
        .verify_schedule_and_capabilities(&node, &target)
        .await?;
    node.answer_schedule(ScheduleAnswer::Unavailable);

    let checks = async {
        tokio::time::sleep(std::time::Duration::from_secs(59)).await;
        // Retries at 30, 32, 36, and 44 seconds.
        assert_eq!(node.counts().0, 5);
        assert!(verification.verifies_reader(&reader));
        verification
            .verify_schedule_and_capabilities(&node, &target)
            .await?;
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert!(!verification.verifies_reader(&reader));
        let expired = verification
            .verify_schedule_and_capabilities(&node, &target)
            .await;
        assert!(
            matches!(&expired, Err(SourceError::NodeUnavailable { .. })),
            "an expired check still answered: {expired:?}"
        );
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        Ok::<_, eyre::Report>(())
    };
    tokio::select! {
        never = verification.keep_schedule_fresh(&node, || new_transactions(&reader)) => match never {},
        checked = checks => checked?,
    }
    assert_eq!(
        node.counts().0,
        6,
        "background checks ran without a live kept check"
    );
    Ok(())
}

#[tokio::test]
async fn a_new_request_rechecks_a_missing_node_capability() -> Result<()> {
    let (_store, target) = target()?;
    let node = CountingNode::new(sample_regtest_upgrade_activations());
    let verification = LightWalletNodeVerification::default();
    node.answer_schedule(ScheduleAnswer::LacksBroadcast);
    let refused = verification
        .verify_schedule_and_capabilities(&node, &target)
        .await;
    assert!(matches!(
        refused,
        Err(SourceError::NodeCapabilityMissing { .. })
    ));
    node.answer_schedule(ScheduleAnswer::Lists);
    verification
        .verify_schedule_and_capabilities(&node, &target)
        .await?;
    assert_eq!(node.counts().0, 2);
    Ok(())
}

/// A JSON-RPC node that serves `schedule`, holds `tip`, and holds every
/// `getrawtransaction` call until `gate` opens, so a caller can take every
/// shared call slot of a source.
struct SaturableNode {
    server: zinder_testkit::JsonRpcTestServer,
    build: Arc<parking_lot::Mutex<Option<&'static str>>>,
    entered: tokio::sync::mpsc::UnboundedReceiver<()>,
    gate: Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
}

impl SaturableNode {
    #[allow(
        clippy::disallowed_methods,
        reason = "test harness drives deterministic in-memory channel events without backpressure"
    )]
    fn start(schedule: &NetworkUpgradeActivations, tip: BlockId) -> Result<Self> {
        use serde_json::json;
        use zinder_core::wire::{encode_branch_id_hex, encode_rpc_block_hash_hex};
        use zinder_testkit::{RpcReply, method};

        let upgrades: serde_json::Map<_, _> = schedule
            .activations()
            .iter()
            .map(|activation| {
                (
                    encode_branch_id_hex(activation.branch_id),
                    json!({"name": activation.name, "status": "active",
                        "activationheight": activation.activation_height.value()}),
                )
            })
            .collect();
        let (entered_tx, entered) = tokio::sync::mpsc::unbounded_channel();
        let gate = Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new()));
        let held = Arc::clone(&gate);
        let build = Arc::new(parking_lot::Mutex::new(None));
        let reported_build = Arc::clone(&build);
        let server = zinder_testkit::JsonRpcTestServer::start([
            method("getinfo").reply_with(move |_| {
                reported_build.lock().map_or_else(
                    || RpcReply::error("getinfo unavailable"),
                    |build| RpcReply::result(json!({"build": build})),
                )
            }),
            method("getbestblockheightandhash").reply_with(move |_| {
                RpcReply::result(json!({"height": tip.height.value(), "hash": tip.hash.as_bytes()}))
            }),
            method("rpc.discover").reply_with(|_| {
                RpcReply::result(json!({"methods": [{"name": "sendrawtransaction"}]}))
            }),
            method("getblockchaininfo").reply_with(move |_| {
                RpcReply::result(json!({"upgrades": upgrades, "blocks": tip.height.value()}))
            }),
            method("getblockhash")
                .reply_with(move |_| RpcReply::result(json!(encode_rpc_block_hash_hex(tip.hash)))),
            method("getrawtransaction").reply_with(move |_| {
                let _ = entered_tx.send(());
                let (released, opened) = &*held;
                let mut released = released.lock();
                opened.wait_while_for(
                    &mut released,
                    |released| !*released,
                    std::time::Duration::from_secs(20),
                );
                RpcReply::error("released")
            }),
        ])?;
        Ok(Self {
            server,
            build,
            entered,
            gate,
        })
    }

    /// A source with one shared call slot and a long request timeout.
    fn one_slot_source(&self) -> Result<zinder_source::ZebraJsonRpcSource> {
        Ok(zinder_source::ZebraJsonRpcSource::with_options(
            Network::ZcashRegtest,
            self.server.url(),
            zinder_source::NodeAuth::None,
            zinder_source::ZebraJsonRpcSourceOptions {
                request_timeout: std::time::Duration::from_secs(15),
                max_concurrent_requests: std::num::NonZeroU32::MIN,
                ..zinder_source::ZebraJsonRpcSourceOptions::default()
            },
        )?)
    }

    /// Takes the source's only shared slot with a call the node holds.
    async fn saturate(
        &mut self,
        source: &zinder_source::ZebraJsonRpcSource,
    ) -> Result<tokio::task::JoinHandle<()>> {
        let holder = source.clone();
        let call = tokio::spawn(async move {
            let _ = holder
                .fetch_mined_transaction_bytes(zinder_core::TransactionId::from_bytes([7; 32]))
                .await;
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), self.entered.recv())
            .await?
            .ok_or_else(|| eyre!("the saturating call never reached the node"))?;
        Ok(call)
    }

    fn open(&self) {
        let (released, opened) = &*self.gate;
        *released.lock() = true;
        opened.notify_all();
    }
}

const PROMPTLY: std::time::Duration = std::time::Duration::from_secs(3);

/// The sample Regtest upgrades, one activating at each height from 1, which
/// a node reports the same way it is stored.
fn one_upgrade_per_height() -> Result<NetworkUpgradeActivations> {
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        sample_regtest_upgrade_activations()
            .activations()
            .iter()
            .zip(1..)
            .map(
                |(activation, height)| zinder_core::NetworkUpgradeActivation {
                    activation_height: zinder_core::BlockHeight::new(height),
                    ..activation.clone()
                },
            )
            .collect(),
    )?)
}

#[tokio::test]
async fn light_wallet_schedule_verification_and_readiness_pass_while_shared_slots_are_full()
-> Result<()> {
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let reader = Arc::new(RocksDbCanonicalReader::new(store.take_readers()?.0)?);
    let tip = crate::CanonicalReader::event_fence(reader.as_ref()).visible_tip();
    let mut node = SaturableNode::start(&schedule, tip)?;
    let source = node.one_slot_source()?;
    let captured = Arc::clone(&reader);
    let query = crate::LightWalletNodeQuery::new(
        move || Arc::clone(&captured),
        source.clone(),
        std::time::Duration::from_secs(1),
        std::num::NonZeroU32::MIN,
    );
    let target = crate::VerifiedNodeTarget::of(&reader)?;
    let held = node.saturate(&source).await?;

    // A foreground request refreshes the schedule while it holds the
    // verification lock, and the readiness probe then verifies behind it.
    tokio::time::timeout(PROMPTLY, query.schedule_verified_node(&target))
        .await
        .map_err(|_| eyre!("a schedule refresh waited behind saturated shared slots"))??;
    let probe = query.readiness_probe_node();
    tokio::time::timeout(PROMPTLY, query.verify_current(&probe))
        .await
        .map_err(|_| eyre!("the readiness probe waited behind saturated shared slots"))??;

    node.open();
    held.await?;
    Ok(())
}

#[tokio::test]
async fn broadcast_endpoint_reverification_passes_while_shared_slots_are_full() -> Result<()> {
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let (canonical, wallet) = store.take_readers()?;
    let pair = Arc::new(crate::WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(crate::RocksDbWalletReader::new(wallet)),
    )?);
    let tip = pair.canonical_fence().visible_tip();
    let slot = crate::WalletServingPairSlot::new(pair);
    let mut node = SaturableNode::start(&schedule, tip)?;
    let source = node.one_slot_source()?;
    let nodes = crate::OrderedBroadcaster::new(source.clone(), []);
    let held = node.saturate(&source).await?;

    tokio::time::timeout(PROMPTLY, nodes.verify_endpoint(0, &slot))
        .await
        .map_err(|_| eyre!("endpoint verification waited behind saturated shared slots"))??;
    assert!(nodes.verified_capabilities().is_some());

    node.open();
    held.await?;
    Ok(())
}

#[tokio::test]
async fn upstream_identity_follows_the_first_verified_endpoint_even_when_its_build_is_unknown()
-> Result<()> {
    use crate::{WalletQueryApi as _, WalletServingQuery, WalletServingReadPair};

    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let (canonical, wallet) = store.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(crate::RocksDbWalletReader::new(wallet)),
    )?);
    let primary = SaturableNode::start(&schedule, pair.canonical_fence().visible_tip())?;
    let fallback = SaturableNode::start(&schedule, pair.canonical_fence().visible_tip())?;
    *primary.build.lock() = Some("primary-build");
    let nodes =
        crate::OrderedBroadcaster::new(primary.one_slot_source()?, [fallback.one_slot_source()?]);
    let (slot, publisher) =
        crate::WalletServingPairSlot::with_updater(pair, crate::EpochPinRetention::default());
    nodes.verify(&slot).await?;
    let query =
        WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(nodes.clone()));
    let reported_build = || {
        query
            .upstream_node_identity()
            .map(|identity| identity.build)
    };
    assert_eq!(reported_build(), None);
    let cancel = tokio_util::sync::CancellationToken::new();
    let probe = query.spawn_node_readiness_probe(
        crate::WalletServingReadiness::new(zinder_runtime::Readiness::default()),
        std::time::Duration::from_millis(100),
        cancel.clone(),
    );
    let wait_for = async |expected: Option<&str>| {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while reported_build().as_deref() != expected {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
    };
    wait_for(Some("primary-build")).await?;
    nodes.prefer_after_unreachable(1);
    assert_eq!(reported_build(), None);
    *fallback.build.lock() = Some("fallback-build");
    wait_for(Some("fallback-build")).await?;
    *fallback.build.lock() = None;
    wait_for(None).await?;
    nodes.prefer_after_unreachable(0);
    wait_for(Some("primary-build")).await?;
    cancel.cancel();
    probe.await?;
    assert_eq!(reported_build().as_deref(), Some("primary-build"));

    let mut revised = schedule.activations().to_vec();
    revised.retain(|upgrade| upgrade.activation_height.value() != 4);
    let revised = NetworkUpgradeActivations::new(Network::ZcashRegtest, revised)?;
    let mut replacement = WalletServingStoreFixture::from_chain_after_admitted_live_append(
        &chain, &schedule, &revised,
    )?;
    let (canonical, wallet) = replacement.take_readers()?;
    publisher.publish(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(crate::RocksDbWalletReader::new(wallet)),
    )?))?;
    assert_eq!(reported_build(), None);
    Ok(())
}
