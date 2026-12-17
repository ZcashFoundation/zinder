//! `FollowBlocks` conformance cases.
//!
//! Each case serves `ChainIndex` from an engine's canonical reader, composed
//! with that engine's path to the writer's freshness attestation as the
//! runtime composes it, and drives the stream over gRPC while the harness
//! plays the writer. Every engine must deliver the same steps: a reorg
//! rewinds the caller to the exact common ancestor of both branches, live or
//! after the caller restarts from its saved checkpoint; a quiet stream
//! reports the writer's attestation; an attestation older than two idle
//! intervals reads as `UNKNOWN`; and a checkpoint another store issued is
//! refused before any step.

use std::{
    future::Future,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime},
};

use eyre::{ensure, eyre};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Status, Streaming, transport::server::Router};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, BlockId, ChainFreshness, ChainFreshnessState, Network, NetworkUpgradeActivations,
    UpstreamHeights, wire::decode_rpc_block_hash_hex,
};
use zinder_proto::{
    v1::chain::{self, follow_blocks_request::Start, follow_blocks_step::Step},
    wire::decode_chain_freshness,
};
use zinder_query::{
    CanonicalReader, EpochPinRetention, NetworkUpgradeScheduleIdentity, WalletServingPairUpdater,
    WalletServingReadPair,
};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, NativeIndexClients, sample_regtest_upgrade_activations,
};

use super::{
    ReaderHarness, ScheduleRevisionHarness,
    canonical::{block_id, with_coinbases},
};

/// Height of the last settled block of every published chain.
const SETTLED: u32 = 1;
/// Time a quiet stream waits before it sends an `Idle` step.
pub(crate) const IDLE: Duration = Duration::from_millis(400);
/// Longest wait for one step, far above any pass on a loaded host.
const STEP_WAIT: Duration = Duration::from_secs(30);

/// A [`ReaderHarness`] that serves `FollowBlocks` beside its writer's
/// freshness attestation.
pub(crate) trait FollowHarness: ReaderHarness {
    /// The writer's side of the attestation path the endpoint reads.
    type Writer: WriterAttestation;

    /// Serves `ChainIndex` from a reader at the current fence, composed with
    /// this engine's attestation path, with quiet follow streams sending
    /// `Idle` after `idle_interval`.
    fn serve_follow(
        &mut self,
        idle_interval: Duration,
    ) -> impl Future<Output = eyre::Result<(FollowEndpoint, Self::Writer)>>;
}

/// The writer's freshness attestation, as an engine publishes it.
pub(crate) trait WriterAttestation {
    /// Publishes `freshness`, observed now, as the writer's latest
    /// attestation.
    fn attest(&self, freshness: &ChainFreshness) -> impl Future<Output = eyre::Result<()>>;

    /// Reports `schedule` as the network-upgrade schedule the writer's later
    /// attestations are made with. An engine whose store reports the
    /// schedule it holds ignores it.
    fn report_schedule(&self, schedule: Option<NetworkUpgradeScheduleIdentity>);
}

/// A gRPC listener that serves `ChainIndex` from one canonical reader at a
/// time.
pub(crate) struct FollowEndpoint {
    clients: NativeIndexClients,
    updater: WalletServingPairUpdater,
    shutdown: CancellationToken,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl FollowEndpoint {
    /// Serves `router` on a loopback port. `updater` replaces the pair the
    /// router's query reads.
    pub(crate) async fn spawn(
        router: Router,
        updater: WalletServingPairUpdater,
    ) -> eyre::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address: SocketAddr = listener.local_addr()?;
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(router.serve_with_incoming_shutdown(
            TcpListenerStream::new(listener),
            shutdown.clone().cancelled_owned(),
        ));
        let clients = NativeIndexClients::connect(format!("http://{address}")).await?;
        Ok(Self {
            clients,
            updater,
            shutdown,
            server,
        })
    }

    /// Serves a reader `harness` opens at its current fence.
    pub(crate) fn publish<H: ReaderHarness>(&self, harness: &mut H) -> eyre::Result<()> {
        self.updater.publish(canonical_only_pair(harness)?)?;
        Ok(())
    }

    /// Opens a follow stream.
    pub(crate) async fn follow(
        &mut self,
        start: Start,
        family: chain::ChainEventStreamFamily,
    ) -> Result<Streaming<chain::FollowBlocksStep>, Status> {
        self.clients
            .chain
            .follow_blocks(chain::FollowBlocksRequest {
                start: Some(start),
                family: family.into(),
            })
            .await
            .map(tonic::Response::into_inner)
    }

    /// Stops the listener, so it releases its readers before the harness
    /// that opened them drops.
    pub(crate) async fn shut_down(self) -> eyre::Result<()> {
        self.shutdown.cancel();
        drop(self.clients);
        self.server.await??;
        Ok(())
    }
}

/// A pair of only the canonical reader `harness` opens at its current fence.
pub(crate) fn canonical_only_pair<H: ReaderHarness>(
    harness: &mut H,
) -> eyre::Result<Arc<WalletServingReadPair>> {
    let reader: Arc<dyn CanonicalReader> = Arc::new(harness.canonical_reader()?);
    Ok(Arc::new(WalletServingReadPair::canonical_only(reader)?))
}

/// Epoch-pin retention for every follow listener.
pub(crate) fn pin_retention() -> EpochPinRetention {
    EpochPinRetention::default()
}

/// One step as a caller sees it, without its checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Seen {
    Apply(BlockId),
    Rewind(BlockId),
    Settle(BlockId),
}

/// The steps one pass delivered, and the `Idle` step that ended it.
pub(crate) struct Batch {
    pub(crate) steps: Vec<Seen>,
    /// The checkpoint of the last `Apply` or `Rewind` step.
    pub(crate) checkpoint: Option<Vec<u8>>,
    pub(crate) idle: ChainFreshness,
}

/// Skips `Idle` steps until the stream delivers another step, then returns
/// the steps up to the next `Idle`.
pub(crate) async fn next_batch(
    stream: &mut Streaming<chain::FollowBlocksStep>,
) -> eyre::Result<Batch> {
    let mut steps = Vec::new();
    let mut checkpoint = None;
    loop {
        let step = next_step(stream).await?;
        match step {
            Step::Idle(_) if steps.is_empty() => {}
            Step::Idle(idle) => {
                return Ok(Batch {
                    steps,
                    checkpoint,
                    idle: idle_freshness(idle)?,
                });
            }
            Step::Apply(apply) => {
                let block = apply
                    .block
                    .ok_or_else(|| eyre!("an Apply step omitted its block"))?;
                steps.push(Seen::Apply(BlockId::new(
                    BlockHeight::new(block.height),
                    decode_rpc_block_hash_hex(&block.block_hash)?,
                )));
                checkpoint = Some(apply.checkpoint);
            }
            Step::Rewind(rewind) => {
                steps.push(Seen::Rewind(block_id_of(rewind.fork_point)?));
                checkpoint = Some(rewind.checkpoint);
            }
            Step::Settle(settle) => steps.push(Seen::Settle(block_id_of(settle.settled_tip)?)),
        }
    }
}

/// Waits for the next `Idle` step, failing on any other step.
pub(crate) async fn next_idle(
    stream: &mut Streaming<chain::FollowBlocksStep>,
) -> eyre::Result<ChainFreshness> {
    match next_step(stream).await? {
        Step::Idle(idle) => idle_freshness(idle),
        other @ (Step::Apply(_) | Step::Rewind(_) | Step::Settle(_)) => {
            Err(eyre!("a quiet stream sent {other:?}"))
        }
    }
}

/// Skips `Idle` steps until the stream fails, and returns its failure.
pub(crate) async fn stream_failure(
    stream: &mut Streaming<chain::FollowBlocksStep>,
) -> eyre::Result<Status> {
    loop {
        let received = timeout(STEP_WAIT, stream.message())
            .await
            .map_err(|_| eyre!("the follow stream sent nothing for {STEP_WAIT:?}"))?;
        match received {
            Err(status) => return Ok(status),
            Ok(Some(chain::FollowBlocksStep {
                step: Some(Step::Idle(_)),
            })) => {}
            Ok(other) => return Err(eyre!("expected the stream to fail, got {other:?}")),
        }
    }
}

async fn next_step(stream: &mut Streaming<chain::FollowBlocksStep>) -> eyre::Result<Step> {
    timeout(STEP_WAIT, stream.message())
        .await
        .map_err(|_| eyre!("the follow stream sent nothing for {STEP_WAIT:?}"))??
        .ok_or_else(|| eyre!("the follow stream ended"))?
        .step
        .ok_or_else(|| eyre!("a follow step omitted its body"))
}

fn idle_freshness(idle: chain::FollowBlocksIdle) -> eyre::Result<ChainFreshness> {
    let message = idle
        .freshness
        .ok_or_else(|| eyre!("an Idle step omitted its freshness"))?;
    Ok(decode_chain_freshness(&message)?)
}

fn block_id_of(block_id: Option<chain::BlockId>) -> eyre::Result<BlockId> {
    let block_id = block_id.ok_or_else(|| eyre!("the step omitted its block"))?;
    Ok(BlockId::new(
        BlockHeight::new(block_id.height),
        decode_rpc_block_hash_hex(&block_id.block_hash)?,
    ))
}

/// The `Apply` steps of `chain`'s blocks from `first` through `last`.
fn applies(chain: &ChainFixture, first: u32, last: u32) -> eyre::Result<Vec<Seen>> {
    (first..=last)
        .map(|height| block_id(chain, height).map(Seen::Apply))
        .collect()
}

/// A reorg: the chain's tip, the first height the winning branch replaces,
/// and how many blocks the winning branch has from that height.
#[derive(Clone, Copy, Debug)]
struct ReorgShape {
    tip: u32,
    first_replaced: u32,
    winning_blocks: u32,
}

impl ReorgShape {
    /// Displaces `depth` blocks with a branch one block longer.
    const fn depth(depth: u32) -> Self {
        let tip = depth + 5;
        Self {
            tip,
            first_replaced: tip - depth + 1,
            winning_blocks: depth + 1,
        }
    }

    /// Displaces three blocks with a branch of the same height.
    const EQUAL_HEIGHT: Self = Self {
        tip: 6,
        first_replaced: 4,
        winning_blocks: 3,
    };

    /// Displaces three blocks with a branch one block shorter.
    const SHORTER: Self = Self {
        tip: 6,
        first_replaced: 4,
        winning_blocks: 2,
    };

    const ALL: [Self; 5] = [
        Self::depth(1),
        Self::depth(2),
        Self::depth(50),
        Self::EQUAL_HEIGHT,
        Self::SHORTER,
    ];

    const fn fork_point(self) -> u32 {
        self.first_replaced - 1
    }

    const fn winning_tip(self) -> u32 {
        self.fork_point() + self.winning_blocks
    }
}

pub(crate) async fn a_one_block_reorg_rewinds_to_its_parent<H: FollowHarness>() -> eyre::Result<()>
{
    follow_through_reorg::<H>(ReorgShape::depth(1), false).await
}

pub(crate) async fn a_two_block_reorg_rewinds_to_the_common_ancestor<H: FollowHarness>()
-> eyre::Result<()> {
    follow_through_reorg::<H>(ReorgShape::depth(2), false).await
}

pub(crate) async fn a_fifty_block_reorg_rewinds_to_the_common_ancestor<H: FollowHarness>()
-> eyre::Result<()> {
    follow_through_reorg::<H>(ReorgShape::depth(50), false).await
}

pub(crate) async fn an_equal_height_fork_rewinds_to_the_common_ancestor<H: FollowHarness>()
-> eyre::Result<()> {
    follow_through_reorg::<H>(ReorgShape::EQUAL_HEIGHT, false).await
}

pub(crate) async fn a_shorter_winning_branch_rewinds_to_the_common_ancestor<H: FollowHarness>()
-> eyre::Result<()> {
    follow_through_reorg::<H>(ReorgShape::SHORTER, false).await
}

pub(crate) async fn a_restart_from_a_saved_checkpoint_rewinds_to_the_common_ancestor<
    H: FollowHarness,
>() -> eyre::Result<()> {
    for shape in ReorgShape::ALL {
        follow_through_reorg::<H>(shape, true).await?;
    }
    Ok(())
}

/// Follows a chain to its tip, reorgs it by `shape`, and requires the
/// caller to rewind to the fork point and apply the winning branch.
///
/// With `restart`, the caller drops its stream before the reorg and resumes
/// from its saved checkpoint on a new listener.
async fn follow_through_reorg<H: FollowHarness>(
    shape: ReorgShape,
    restart: bool,
) -> eyre::Result<()> {
    let chain = with_coinbases(
        ChainFixture::new(Network::ZcashRegtest).extend_blocks(shape.tip),
        SETTLED + 1..=shape.tip,
    )?;
    let winning = chain
        .fork_at(BlockHeight::new(shape.first_replaced))?
        .extend_blocks(shape.winning_blocks);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (mut endpoint, _writer) = harness.serve_follow(IDLE).await?;
    let mut stream = endpoint
        .follow(Start::FromHeight(1), chain::ChainEventStreamFamily::Visible)
        .await?;
    let followed = next_batch(&mut stream).await?;
    let mut expected = applies(&chain, 1, shape.tip)?;
    expected.push(Seen::Settle(block_id(&chain, SETTLED)?));
    assert_eq!(followed.steps, expected, "{shape:?}");

    let checkpoint = followed
        .checkpoint
        .ok_or_else(|| eyre!("the stream issued no checkpoint"))?;
    harness.replace_live_blocks(&winning, BlockHeight::new(shape.first_replaced))?;
    let mut expected = vec![Seen::Rewind(block_id(&chain, shape.fork_point())?)];
    expected.extend(applies(
        &winning,
        shape.first_replaced,
        shape.winning_tip(),
    )?);
    if restart {
        drop(stream);
        endpoint.shut_down().await?;
        (endpoint, _) = harness.serve_follow(IDLE).await?;
        stream = endpoint
            .follow(
                Start::Checkpoint(checkpoint),
                chain::ChainEventStreamFamily::Visible,
            )
            .await?;
        // A resumed stream announces the settled watermark again.
        expected.push(Seen::Settle(block_id(&chain, SETTLED)?));
    } else {
        endpoint.publish(&mut harness)?;
    }
    let rewound = next_batch(&mut stream).await?;
    assert_eq!(rewound.steps, expected, "{shape:?}, restart: {restart}");
    drop(stream);
    endpoint.shut_down().await
}

/// A caller that started above the fork point holds no block at or below
/// it, so after the rewind the winning branch resumes at the caller's first
/// height rather than right above the fork point.
pub(crate) async fn a_reorg_below_the_first_height_resumes_the_winning_branch_there<
    H: FollowHarness,
>() -> eyre::Result<()> {
    let chain = with_coinbases(
        ChainFixture::new(Network::ZcashRegtest).extend_blocks(6),
        SETTLED + 1..=6,
    )?;
    let winning = chain.fork_at(BlockHeight::new(3))?.extend_blocks(5);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (mut endpoint, _writer) = harness.serve_follow(IDLE).await?;
    let mut stream = endpoint
        .follow(Start::FromHeight(5), chain::ChainEventStreamFamily::Visible)
        .await?;
    assert_eq!(next_batch(&mut stream).await?.steps, applies(&chain, 5, 6)?);

    harness.replace_live_blocks(&winning, BlockHeight::new(3))?;
    endpoint.publish(&mut harness)?;
    let mut expected = vec![Seen::Rewind(block_id(&chain, 2)?)];
    expected.extend(applies(&winning, 5, 7)?);
    assert_eq!(next_batch(&mut stream).await?.steps, expected);
    drop(stream);
    endpoint.shut_down().await
}

pub(crate) async fn the_settled_family_applies_only_settled_blocks<H: FollowHarness>()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(6);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(4))
            .with_settled_tip(BlockHeight::new(2)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (mut endpoint, _writer) = harness.serve_follow(IDLE).await?;
    let mut stream = endpoint
        .follow(Start::FromHeight(1), chain::ChainEventStreamFamily::Settled)
        .await?;
    assert_eq!(next_batch(&mut stream).await?.steps, applies(&chain, 1, 2)?);

    harness.append_live_block(&chain, block_id(&chain, 4)?)?;
    endpoint.publish(&mut harness)?;
    assert_eq!(next_batch(&mut stream).await?.steps, applies(&chain, 3, 4)?);
    drop(stream);
    endpoint.shut_down().await
}

/// A height start settles only blocks it applied: nothing before its first
/// block, and never below its first height.
pub(crate) async fn a_height_start_settles_only_blocks_it_applied<H: FollowHarness>()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(4))
            .with_settled_tip(BlockHeight::new(2)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (mut endpoint, _writer) = harness.serve_follow(IDLE).await?;
    let mut above_the_tip = endpoint
        .follow(Start::FromHeight(5), chain::ChainEventStreamFamily::Visible)
        .await?;
    next_idle(&mut above_the_tip).await?;
    let mut above_the_settled_tip = endpoint
        .follow(Start::FromHeight(3), chain::ChainEventStreamFamily::Visible)
        .await?;
    assert_eq!(
        next_batch(&mut above_the_settled_tip).await?.steps,
        applies(&chain, 3, 4)?
    );
    drop((above_the_tip, above_the_settled_tip));
    endpoint.shut_down().await
}

pub(crate) async fn a_quiet_stream_reports_the_writer_attestation_until_it_expires<
    H: FollowHarness,
>() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &sample_regtest_upgrade_activations(),
    )?;
    let tip = block_id(&chain, 3)?;
    let (mut endpoint, writer) = harness.serve_follow(ATTESTATION_IDLE).await?;
    let upstream = UpstreamHeights {
        committed_height: Some(tip.height),
        estimated_height: Some(tip.height),
    };
    writer
        .attest(&observed_now(
            ChainFreshnessState::Current,
            Some(tip),
            upstream,
        ))
        .await?;
    let current = visible_tip_freshness(&mut endpoint, ChainFreshnessState::Current).await?;
    assert_eq!(current.confirmed_block, Some(tip));
    assert_eq!(current.upstream, upstream);

    let mut stream = endpoint
        .follow(Start::FromHeight(1), chain::ChainEventStreamFamily::Visible)
        .await?;
    let followed = next_batch(&mut stream).await?;
    assert_eq!(
        followed.steps.last(),
        Some(&Seen::Settle(block_id(&chain, SETTLED)?))
    );
    let idle = followed.idle;
    assert_eq!(idle.state, ChainFreshnessState::Current, "{idle:?}");
    assert_eq!(idle.confirmed_block, Some(tip));
    assert_eq!(idle.upstream, upstream);
    ensure!(
        idle.observed_at.is_some() && idle.age.is_some_and(|age| age < 2 * ATTESTATION_IDLE),
        "a fresh attestation carries its observation time and age: {idle:?}"
    );

    // Every age the endpoint measures from this attestation is less than the
    // time since `attested_at` plus `OBSERVATION_RESOLUTION`.
    let attested_at = Instant::now();
    writer
        .attest(&observed_now(
            ChainFreshnessState::Disconnected,
            None,
            UpstreamHeights::default(),
        ))
        .await?;
    let disconnected = loop {
        let idle = next_idle(&mut stream).await?;
        if idle.state != ChainFreshnessState::Current {
            break idle;
        }
    };
    assert_eq!(disconnected.state, ChainFreshnessState::Disconnected);
    assert_eq!(disconnected.confirmed_block, None);

    // The writer stops attesting. Its last attestation expires after two
    // idle intervals, and the first idle step after that reports it.
    let expired = loop {
        let idle = next_idle(&mut stream).await?;
        if idle.state != ChainFreshnessState::Disconnected {
            break idle;
        }
        ensure!(
            attested_at.elapsed() < 3 * ATTESTATION_IDLE + STALE_SLACK,
            "an expired attestation was still reported {:?} after it was made",
            attested_at.elapsed()
        );
    };
    let expired_after = attested_at.elapsed();
    assert_eq!(expired.state, ChainFreshnessState::Unknown, "{expired:?}");
    assert_eq!(expired.confirmed_block, None);
    ensure!(
        expired.age.is_some_and(|age| age > 2 * ATTESTATION_IDLE),
        "an expired attestation keeps its age: {expired:?}"
    );
    ensure!(
        expired_after + OBSERVATION_RESOLUTION > 2 * ATTESTATION_IDLE
            && expired_after < 3 * ATTESTATION_IDLE + STALE_SLACK,
        "the attestation expired {expired_after:?} after it was made"
    );
    drop(stream);
    endpoint.shut_down().await
}

/// Scheduling slack for an `Idle` step sent at the end of its interval.
const STALE_SLACK: Duration = Duration::from_millis(600);

/// Idle interval of the attestation case, longer than the 500 ms a
/// `PostgreSQL` reader reuses one freshness read, so every `Idle` step reads
/// the writer's latest attestation and reports it before it expires.
const ATTESTATION_IDLE: Duration = Duration::from_millis(600);

/// Resolution of the observation time or age a reader measures from, in
/// whole milliseconds, which can make an attestation read up to this much
/// older than it is.
const OBSERVATION_RESOLUTION: Duration = Duration::from_millis(1);

fn observed_now(
    state: ChainFreshnessState,
    confirmed_block: Option<BlockId>,
    upstream: UpstreamHeights,
) -> ChainFreshness {
    ChainFreshness::observed(
        state,
        SystemTime::now(),
        Duration::ZERO,
        confirmed_block,
        upstream,
    )
}

/// A writer that admits a schedule revision without moving its tip, and
/// attests `Current` at that tip, does not vouch for the older table the
/// endpoint's serving pair still holds.
///
/// Once the reader learns the writer's revision, the old table is answered
/// with an `Unknown` attestation that confirms no block, so a client never
/// takes it as current. The pair holding the revision is answered with the
/// writer's `Current` attestation again.
pub(crate) async fn a_same_tip_schedule_revision_is_attested_only_with_its_table<
    H: FollowHarness + ScheduleRevisionHarness,
>() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let activations = sample_regtest_upgrade_activations();
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED)),
        &activations,
    )?;
    let tip = block_id(&chain, 3)?;
    let (mut endpoint, writer) = harness.serve_follow(ATTESTATION_IDLE).await?;
    let attest_current = || {
        observed_now(
            ChainFreshnessState::Current,
            Some(tip),
            UpstreamHeights::default(),
        )
    };

    let original_rows = activation_rows(&activations);
    let revised =
        super::chain_index::schedule_with_a_later_upgrade_above(&activations, tip.height)?;
    let revised_rows = activation_rows(&revised);
    // The revision moves one height, so only the rows themselves tell the
    // two tables apart.
    assert_ne!(original_rows, revised_rows);

    writer.report_schedule(admitted_schedule(&mut harness)?);
    writer.attest(&attest_current()).await?;
    let (rows, served) = served_schedule_until(&mut endpoint, |_, freshness| {
        freshness.state == ChainFreshnessState::Current
    })
    .await?;
    assert_eq!(rows, original_rows);
    assert_eq!(served.confirmed_block, Some(tip));

    harness.admit_upgrade_schedule(&revised)?;
    writer.report_schedule(admitted_schedule(&mut harness)?);
    writer.attest(&attest_current()).await?;
    let (rows, stale) = served_schedule_until(&mut endpoint, |_, freshness| {
        freshness.state != ChainFreshnessState::Current
    })
    .await?;
    assert_eq!(rows, original_rows);
    assert_eq!(stale.state, ChainFreshnessState::Unknown);
    assert_eq!(stale.confirmed_block, None);

    endpoint.publish(&mut harness)?;
    let (rows, current) = served_schedule_until(&mut endpoint, |rows, freshness| {
        *rows == revised_rows && freshness.state == ChainFreshnessState::Current
    })
    .await?;
    assert_eq!(rows, revised_rows);
    assert_eq!(current.confirmed_block, Some(tip));
    endpoint.shut_down().await
}

/// The schedule a reader opened at the harness's current fence holds, which
/// is the one its writer admitted.
fn admitted_schedule<H: ReaderHarness>(
    harness: &mut H,
) -> eyre::Result<Option<NetworkUpgradeScheduleIdentity>> {
    Ok(canonical_only_pair(harness)?
        .canonical()
        .network_upgrade_schedule()
        .map(NetworkUpgradeScheduleIdentity::of))
}

/// One schedule row as the wire carries it: branch id, name, and height.
type ActivationRow = (u32, String, u32);

/// The rows `activations` answers with.
fn activation_rows(activations: &NetworkUpgradeActivations) -> Vec<ActivationRow> {
    activations
        .activations()
        .iter()
        .map(|upgrade| {
            (
                upgrade.branch_id.value(),
                upgrade.name.clone(),
                upgrade.activation_height.value(),
            )
        })
        .collect()
}

/// Reads the schedule with its chain view until `accept` takes the served
/// rows and the relayed attestation, and returns both.
async fn served_schedule_until(
    endpoint: &mut FollowEndpoint,
    accept: impl Fn(&Vec<ActivationRow>, &ChainFreshness) -> bool,
) -> eyre::Result<(Vec<ActivationRow>, ChainFreshness)> {
    let deadline = Instant::now() + STEP_WAIT;
    loop {
        let response = endpoint
            .clients
            .chain
            .network_upgrade_activations(chain::NetworkUpgradeActivationsRequest {
                include_chain_view: true,
            })
            .await?
            .into_inner();
        let freshness = response
            .chain_view
            .and_then(|chain_view| chain_view.freshness)
            .ok_or_else(|| eyre!("the schedule's chain view omitted its freshness"))?;
        let freshness = decode_chain_freshness(&freshness)?;
        let rows = response
            .activations
            .into_iter()
            .map(|row| (row.consensus_branch_id, row.name, row.activation_height))
            .collect::<Vec<_>>();
        if accept(&rows, &freshness) {
            return Ok((rows, freshness));
        }
        ensure!(
            Instant::now() < deadline,
            "the schedule was answered with {rows:?} and {freshness:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Reads `VisibleTipBlock` until its chain view carries an attestation in
/// `state`, which the endpoint may learn a moment after the writer makes it.
async fn visible_tip_freshness(
    endpoint: &mut FollowEndpoint,
    state: ChainFreshnessState,
) -> eyre::Result<ChainFreshness> {
    let deadline = Instant::now() + ATTESTATION_IDLE;
    loop {
        let freshness = endpoint
            .clients
            .chain
            .visible_tip_block(chain::VisibleTipBlockRequest::default())
            .await?
            .into_inner()
            .chain_view
            .and_then(|chain_view| chain_view.freshness)
            .ok_or_else(|| eyre!("a ChainIndex chain view omitted its freshness"))?;
        let freshness = decode_chain_freshness(&freshness)?;
        if freshness.state == state {
            return Ok(freshness);
        }
        ensure!(
            Instant::now() < deadline,
            "the chain view reported {freshness:?}, not {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) async fn a_checkpoint_another_store_issued_is_refused<H: FollowHarness>()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let baseline = CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED));
    let activations = sample_regtest_upgrade_activations();
    let mut issuer = H::publish(&baseline, &activations)?;
    let mut harness = H::publish(&baseline, &activations)?;
    let (mut issuing, _issuer_writer) = issuer.serve_follow(IDLE).await?;
    let foreign = saved_checkpoint(&mut issuing).await?;
    issuing.shut_down().await?;

    let (mut endpoint, _writer) = harness.serve_follow(IDLE).await?;
    let own = saved_checkpoint(&mut endpoint).await?;
    let mut tampered = own.clone();
    if let Some(last) = tampered.last_mut() {
        *last ^= 0x01;
    }
    for refused in [foreign, tampered, Vec::new()] {
        let refusal = endpoint
            .follow(
                Start::Checkpoint(refused),
                chain::ChainEventStreamFamily::Visible,
            )
            .await
            .err()
            .ok_or_else(|| eyre!("a checkpoint this store did not issue opened a stream"))?;
        assert_eq!(refusal.code(), Code::InvalidArgument, "{refusal:?}");
        assert_eq!(
            refusal
                .get_details_error_info()
                .map(|error_info| error_info.reason),
            Some("FOLLOW_CHECKPOINT_INVALID".to_owned()),
            "{refusal:?}"
        );
    }
    let refusal = endpoint
        .follow(
            Start::Checkpoint(own.clone()),
            chain::ChainEventStreamFamily::Settled,
        )
        .await
        .err()
        .ok_or_else(|| eyre!("a visible checkpoint opened a settled stream"))?;
    assert_eq!(refusal.code(), Code::InvalidArgument, "{refusal:?}");

    // The store's own checkpoint still resumes after the refusals.
    let mut stream = endpoint
        .follow(
            Start::Checkpoint(own),
            chain::ChainEventStreamFamily::Visible,
        )
        .await?;
    let resumed = next_batch(&mut stream).await?;
    let mut expected = applies(&chain, 2, 3)?;
    expected.push(Seen::Settle(block_id(&chain, SETTLED)?));
    assert_eq!(resumed.steps, expected);
    drop(stream);
    endpoint.shut_down().await
}

/// Follows the first block from height 1 and returns its checkpoint.
async fn saved_checkpoint(endpoint: &mut FollowEndpoint) -> eyre::Result<Vec<u8>> {
    let mut stream = endpoint
        .follow(Start::FromHeight(1), chain::ChainEventStreamFamily::Visible)
        .await?;
    match next_step(&mut stream).await? {
        Step::Apply(apply) => Ok(apply.checkpoint),
        other @ (Step::Rewind(_) | Step::Settle(_) | Step::Idle(_)) => {
            Err(eyre!("a new stream began with {other:?}"))
        }
    }
}
