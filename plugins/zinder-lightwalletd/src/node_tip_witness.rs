//! Whether the writer's node vouches for the tip this process serves.
//!
//! A served tip can be old for two very different reasons. The network may
//! simply not have produced a block, in which case the tip is still the chain
//! tip and wallets should keep using it. Or the served chain may have stopped
//! while the network moved on: the node is unreachable, or the writer is
//! behind its node, or the node itself is behind the network. The stale-tip
//! limit refuses only the second kind, so the process reads the writer's
//! `WriterStatus` from ingest control, which reports the node's committed tip
//! while the writer reaches its node, omits it while the node is unreachable,
//! and carries `upstream_not_ready` while the node reports itself behind.
//! With PostgreSQL, the reader's own node probe supplies the tip and health
//! together. Both paths apply the same peer-health rule.

use std::{sync::Arc, time::Duration};

use arc_swap::ArcSwapOption;
use tokio::{task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, Network, wire::encode_zinder_native_chain_name};
use zinder_proto::v1::ingest::{
    WriterStatusRequest, WriterStatusResponse, ingest_control_client::IngestControlClient,
};
use zinder_query::wallet_ingest_control_request;
use zinder_runtime::{AuthenticatedChannel, BearerToken, connect_zinder_grpc};
use zinder_source::{UpstreamHealthSnapshot, upstream_health_shows_node_behind_peers};

/// Shortest time one `WriterStatus` reading vouches for a served tip.
///
/// The witness polls every storage catch-up interval, one second by default,
/// and a reading lasts at least three intervals, so only a stopped ingest
/// control lets the readings expire.
pub const NODE_TIP_OBSERVATION_MAX_AGE: Duration = Duration::from_secs(30);

/// Shortest time a node tip keeps vouching after the node reports a newer
/// one.
///
/// A reader serves a new block up to one catch-up interval after the writer
/// commits it, so without this grace the first block after a long gap would
/// briefly refuse the tip it replaces. The grace lasts three poll intervals
/// when that is longer.
const SUPERSEDED_NODE_TIP_GRACE: Duration = Duration::from_secs(10);

/// Shortest time readings that name no node tip must keep failing before the
/// witness stops vouching.
///
/// The follower reports its node unavailable after one failed call and backs
/// off for 2 seconds, so a single failed call must not withdraw. The delay
/// lasts two poll intervals when that is longer.
const NODE_OUTAGE_WITHDRAWAL_DELAY: Duration = Duration::from_secs(5);

/// Longest time readings that name no node tip keep a witness vouching.
///
/// It stays far below the shortest stale-tip limit, 5 minutes, however long
/// the poll interval is.
const MAX_NODE_OUTAGE_WITHDRAWAL_DELAY: Duration = Duration::from_mins(1);

/// Most superseded node tips a witness remembers at once.
///
/// One is added only when the node's tip rises, so the oldest is dropped only
/// when the node has gained more blocks than this within one grace, and a
/// reader serving that tip is behind its node.
const MAX_SUPERSEDED_NODE_TIPS: usize = 64;

/// The writer's latest report of its node's committed tip, shared by every
/// clone.
///
/// A witness that has observed nothing, or only an unreachable node, vouches
/// for no tip.
#[derive(Clone, Debug)]
pub struct NodeTipWitness {
    latest: Arc<ArcSwapOption<NodeTipObservation>>,
    max_age: Duration,
    superseded_grace: Duration,
    withdrawal_delay: Duration,
}

impl Default for NodeTipWitness {
    fn default() -> Self {
        Self {
            latest: Arc::default(),
            max_age: NODE_TIP_OBSERVATION_MAX_AGE,
            superseded_grace: SUPERSEDED_NODE_TIP_GRACE,
            withdrawal_delay: NODE_OUTAGE_WITHDRAWAL_DELAY,
        }
    }
}

/// The latest `WriterStatus` reading that named a node tip, or one that named
/// none when the witness has no such reading to keep.
#[derive(Clone, Debug)]
struct NodeTipObservation {
    /// The node's committed tip, or `None` when the writer could not report
    /// one.
    node_tip_height: Option<BlockHeight>,
    observed_at: Instant,
    /// Each node tip a newer one replaced, with when the node first reported
    /// a block above it, while its grace runs. Heights and times both rise.
    superseded: Vec<(BlockHeight, Instant)>,
    /// When readings started to name no node tip, while this one is kept.
    unreachable_since: Option<Instant>,
}

impl NodeTipWitness {
    /// Returns a witness for readings polled every `poll_interval`.
    ///
    /// A reading vouches for three intervals or
    /// [`NODE_TIP_OBSERVATION_MAX_AGE`], whichever is longer. A superseded
    /// node tip keeps vouching for three intervals or 10 seconds, and failed
    /// readings withdraw after two intervals or 5 seconds, but never later
    /// than one minute.
    #[must_use]
    pub fn for_poll_interval(poll_interval: Duration) -> Self {
        Self {
            latest: Arc::default(),
            max_age: poll_interval
                .saturating_mul(3)
                .max(NODE_TIP_OBSERVATION_MAX_AGE),
            superseded_grace: poll_interval
                .saturating_mul(3)
                .max(SUPERSEDED_NODE_TIP_GRACE),
            withdrawal_delay: poll_interval.saturating_mul(2).clamp(
                NODE_OUTAGE_WITHDRAWAL_DELAY,
                MAX_NODE_OUTAGE_WITHDRAWAL_DELAY,
            ),
        }
    }

    /// Returns this witness with readings that name no node tip withdrawing
    /// after `delay`, so a test over real connections need not wait seconds.
    #[cfg(test)]
    pub(crate) const fn with_outage_withdrawal_delay(mut self, delay: Duration) -> Self {
        self.withdrawal_delay = delay;
        self
    }

    /// Records that the writer reported its node at `node_tip_height`, or
    /// could not report a node tip when it is `None`.
    ///
    /// A reading that names no node tip keeps the last fresh one that did
    /// until such readings have lasted the withdrawal delay.
    pub fn observe(&self, node_tip_height: Option<BlockHeight>) {
        let now = Instant::now();
        let previous = self.latest.load_full();
        let reachable = previous.as_deref().filter(|previous| {
            previous.node_tip_height.is_some()
                && previous.observed_at.elapsed() <= self.max_age
                && !self.outage_withdraws(previous)
        });
        let observation = match (node_tip_height, reachable) {
            (None, Some(reachable)) => NodeTipObservation {
                unreachable_since: Some(reachable.unreachable_since.unwrap_or(now)),
                ..reachable.clone()
            },
            (None, None) => NodeTipObservation {
                node_tip_height: None,
                observed_at: now,
                superseded: Vec::new(),
                unreachable_since: None,
            },
            (Some(height), reachable) => NodeTipObservation {
                node_tip_height: Some(height),
                observed_at: now,
                superseded: reachable
                    .map_or_default(|previous| self.superseded_by(previous, height, now)),
                unreachable_since: None,
            },
        };
        self.latest.store(Some(Arc::new(observation)));
    }

    /// Returns the superseded node tips to keep when a reading at `height`
    /// follows `previous`: those whose grace still runs, plus the previous
    /// tip when `height` is above it.
    ///
    /// A tip the node passes again after a reorg starts its grace anew, and
    /// replaces any remembered tip at or above it, whose readers it covers
    /// with a later time.
    fn superseded_by(
        &self,
        previous: &NodeTipObservation,
        height: BlockHeight,
        now: Instant,
    ) -> Vec<(BlockHeight, Instant)> {
        let mut superseded: Vec<_> = previous
            .superseded
            .iter()
            .copied()
            .filter(|&(_, superseded_at)| {
                now.duration_since(superseded_at) <= self.superseded_grace
            })
            .collect();
        if let Some(previous_height) = previous.node_tip_height
            && previous_height < height
        {
            superseded.retain(|&(superseded_height, _)| superseded_height < previous_height);
            superseded.push((previous_height, now));
            let excess = superseded.len().saturating_sub(MAX_SUPERSEDED_NODE_TIPS);
            superseded.drain(..excess);
        }
        superseded
    }

    /// Returns whether readings naming no node tip have lasted longer than
    /// the withdrawal delay since `observation`.
    fn outage_withdraws(&self, observation: &NodeTipObservation) -> bool {
        observation
            .unreachable_since
            .is_some_and(|since| since.elapsed() > self.withdrawal_delay)
    }

    /// Returns whether the latest reading, within its maximum age, shows a
    /// reachable node with no block above `served_tip_height`, or one that
    /// first passed that height within the superseded grace, so the served
    /// tip is the node's tip.
    #[must_use]
    pub fn vouches_for(&self, served_tip_height: BlockHeight) -> bool {
        self.latest.load().as_deref().is_some_and(|observation| {
            if observation.observed_at.elapsed() > self.max_age
                || self.outage_withdraws(observation)
            {
                return false;
            }
            let Some(node_tip_height) = observation.node_tip_height else {
                return false;
            };
            node_tip_height <= served_tip_height
                || observation
                    .superseded
                    .iter()
                    .any(|&(superseded_height, superseded_at)| {
                        superseded_height <= served_tip_height
                            && superseded_at.elapsed() <= self.superseded_grace
                    })
        })
    }
}

/// Returns the node tip a `WriterStatus` of `network` reports, or `None` when
/// the writer cannot vouch for one.
///
/// A writer that reaches its node reports the node's committed tip in
/// `chain_view.upstream_tip`. A writer whose node is unreachable reports no
/// upstream tip, a node that its peers show to be behind the network cannot
/// vouch that its tip is the network's, a parked writer no longer follows its
/// node, and a writer of another network says nothing about this one.
#[must_use]
pub fn node_tip_from_writer_status(
    writer_status: &WriterStatusResponse,
    network: Network,
) -> Option<BlockHeight> {
    if writer_status.reorg_window_exceeded.is_some()
        || writer_status.upstream_tip_regressed.is_some()
        || writer_status
            .upstream_not_ready
            .as_ref()
            .is_some_and(|detail| {
                upstream_health_shows_node_behind_peers(
                    &detail.upstream_health_source,
                    &detail.upstream_health_reason,
                )
            })
        || writer_status.network_name != encode_zinder_native_chain_name(network)
    {
        return None;
    }
    writer_status
        .chain_view
        .as_ref()?
        .upstream_tip
        .as_ref()?
        .committed_height
        .map(BlockHeight::new)
}

/// Uses the higher committed height if the fallback observed another block
/// between the tip and health requests, as ingest does for `WriterStatus`.
pub(crate) fn node_tip_from_direct_reading(
    reading: Option<(BlockHeight, &UpstreamHealthSnapshot)>,
) -> Option<BlockHeight> {
    let (height, health) = reading?;
    if upstream_health_shows_node_behind_peers(health.source, &health.reason) {
        return None;
    }
    Some(
        health
            .upstream_committed_height
            .map_or(height, |committed| height.max(BlockHeight::new(committed))),
    )
}

/// Starts polling the `WriterStatus` of the `network` writer every
/// `poll_interval` and returns the witness it updates.
///
/// A failed call records that no node tip could be read. The witness stops
/// vouching once such readings have lasted its withdrawal delay, a few
/// seconds by default, rather than when the last reading ages out.
#[must_use]
pub fn spawn_node_tip_witness(
    ingest_control_endpoint: String,
    bearer_token: Option<BearerToken>,
    network: Network,
    poll_interval: Duration,
    cancel: CancellationToken,
) -> (NodeTipWitness, JoinHandle<()>) {
    let witness = NodeTipWitness::for_poll_interval(poll_interval);
    let handle = tokio::spawn({
        let witness = witness.clone();
        async move {
            let mut client = None;
            loop {
                let node_tip_height = tokio::select! {
                    () = cancel.cancelled() => break,
                    node_tip_height = read_node_tip(
                        &ingest_control_endpoint,
                        bearer_token.as_ref(),
                        network,
                        &mut client,
                    ) => node_tip_height,
                };
                witness.observe(node_tip_height);
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(poll_interval) => {}
                }
            }
        }
    });
    (witness, handle)
}

/// Reads one `WriterStatus`, dialing ingest control first when no channel is
/// open, and returns the node tip it reports.
///
/// The dial is bounded by the transport's connect timeout and the call by
/// [`zinder_query::WALLET_INGEST_CONTROL_REQUEST_TIMEOUT`], so a stalled connection attempt
/// records a failed reading and the next poll dials again.
async fn read_node_tip(
    endpoint: &str,
    bearer_token: Option<&BearerToken>,
    network: Network,
    client: &mut Option<IngestControlClient<AuthenticatedChannel>>,
) -> Option<BlockHeight> {
    if client.is_none() {
        *client = connect_zinder_grpc(endpoint, bearer_token)
            .await
            .ok()
            .map(IngestControlClient::new);
    }
    let writer_status = client
        .as_mut()?
        .writer_status(wallet_ingest_control_request(WriterStatusRequest {}))
        .await
        .ok()?
        .into_inner();
    node_tip_from_writer_status(&writer_status, network)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use zinder_core::{BlockHeight, Network, wire::encode_zinder_native_chain_name};
    use zinder_proto::v1::{
        chain::{ChainView, UpstreamTip},
        ingest::WriterStatusResponse,
        ops::{ReorgWindowExceededDetail, UpstreamNotReadyDetail},
    };

    use zinder_runtime::DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT;
    use zinder_source::UpstreamHealthSnapshot;

    use super::{
        NODE_OUTAGE_WITHDRAWAL_DELAY, NODE_TIP_OBSERVATION_MAX_AGE, NodeTipWitness,
        SUPERSEDED_NODE_TIP_GRACE, node_tip_from_direct_reading, node_tip_from_writer_status,
        read_node_tip,
    };

    const NETWORK: Network = Network::ZcashTestnet;

    /// Every health report the peer-health rule distinguishes, with whether
    /// it shows the node behind its peers.
    const HEALTH_REPORTS: [(&str, &str, bool); 7] = [
        ("zebra_ready_endpoint", "syncing", true),
        ("zebra_ready_endpoint", "insufficient peers", true),
        ("zebra_ready_endpoint", "no tip", true),
        ("zebra_ready_endpoint", "tip_age=1800s", false),
        ("zebra_ready_endpoint", "lag=24 blocks", false),
        (
            "verification_progress_fallback",
            "estimated_gap_above_floor",
            false,
        ),
        (
            "verification_progress_fallback",
            "verification_progress_below_floor",
            false,
        ),
    ];

    fn writer_status(upstream_committed_height: Option<u32>) -> WriterStatusResponse {
        WriterStatusResponse {
            chain_view: Some(ChainView {
                coverage: None,
                upstream_tip: upstream_committed_height.map(|committed_height| UpstreamTip {
                    committed_height: Some(committed_height),
                    estimated_height: None,
                }),
                ..ChainView::default()
            }),
            network_name: encode_zinder_native_chain_name(NETWORK).to_owned(),
            ..WriterStatusResponse::default()
        }
    }

    #[test]
    fn writer_status_reports_the_node_tip_only_while_the_writer_follows_its_node() {
        assert_eq!(
            node_tip_from_writer_status(&writer_status(Some(120)), NETWORK),
            Some(BlockHeight::new(120))
        );
        // A node outage clears the writer's upstream tip.
        assert_eq!(
            node_tip_from_writer_status(&writer_status(None), NETWORK),
            None
        );
        assert_eq!(
            node_tip_from_writer_status(&WriterStatusResponse::default(), NETWORK),
            None
        );
        let parked = WriterStatusResponse {
            reorg_window_exceeded: Some(ReorgWindowExceededDetail::default()),
            ..writer_status(Some(120))
        };
        assert_eq!(node_tip_from_writer_status(&parked, NETWORK), None);
        let not_ready = |source: &str, reason: &str| WriterStatusResponse {
            upstream_not_ready: Some(UpstreamNotReadyDetail {
                upstream_health_source: source.to_owned(),
                upstream_health_reason: reason.to_owned(),
                ..UpstreamNotReadyDetail::default()
            }),
            ..writer_status(Some(120))
        };
        for reason in ["syncing", "insufficient peers", "no tip"] {
            assert_eq!(
                node_tip_from_writer_status(&not_ready("zebra_ready_endpoint", reason), NETWORK),
                None,
                "a node its peers show behind cannot vouch: {reason}"
            );
        }
        // Reasons derived from the tip's age also fire on a quiet chain.
        for (source, reason) in [
            ("zebra_ready_endpoint", "tip_age=1800s"),
            ("zebra_ready_endpoint", "lag=24 blocks"),
            (
                "verification_progress_fallback",
                "estimated_gap_above_floor",
            ),
            (
                "verification_progress_fallback",
                "verification_progress_below_floor",
            ),
        ] {
            assert_eq!(
                node_tip_from_writer_status(&not_ready(source, reason), NETWORK),
                Some(BlockHeight::new(120)),
                "a quiet chain's {reason} still vouches"
            );
        }
        assert_eq!(
            node_tip_from_writer_status(&writer_status(Some(120)), Network::ZcashMainnet),
            None,
            "a writer of another network vouches for nothing here"
        );
    }

    #[test]
    fn a_direct_reading_and_writer_status_share_the_peer_health_rule() {
        let tip = BlockHeight::new(120);
        for (source, reason, behind) in HEALTH_REPORTS {
            let health = UpstreamHealthSnapshot::not_ready(source, reason, None, None, None);
            let expected = if behind { None } else { Some(tip) };
            assert_eq!(
                node_tip_from_direct_reading(Some((tip, &health))),
                expected,
                "direct reading, {source}: {reason}"
            );
            let writer_status = WriterStatusResponse {
                upstream_not_ready: Some(UpstreamNotReadyDetail {
                    upstream_health_source: source.to_owned(),
                    upstream_health_reason: reason.to_owned(),
                    ..UpstreamNotReadyDetail::default()
                }),
                ..writer_status(Some(120))
            };
            assert_eq!(
                node_tip_from_writer_status(&writer_status, NETWORK),
                expected,
                "writer status, {source}: {reason}"
            );
        }
        assert_eq!(node_tip_from_direct_reading(None), None);
        for (committed, expected) in [(None, 120), (Some(119), 120), (Some(121), 121)] {
            let ready = UpstreamHealthSnapshot::ready(
                "verification_progress_fallback",
                committed,
                None,
                None,
            );
            assert_eq!(
                node_tip_from_direct_reading(Some((tip, &ready))),
                Some(BlockHeight::new(expected))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_behind_its_peers_withdraws_after_the_delay_and_recovers_at_once() {
        let witness = NodeTipWitness::default();
        let served = BlockHeight::new(120);
        let ready = UpstreamHealthSnapshot::ready("zebra_ready_endpoint", None, None, None);
        let behind = UpstreamHealthSnapshot::not_ready(
            "zebra_ready_endpoint",
            "insufficient peers",
            None,
            None,
            None,
        );
        witness.observe(node_tip_from_direct_reading(Some((served, &ready))));
        assert!(witness.vouches_for(served));

        witness.observe(node_tip_from_direct_reading(Some((served, &behind))));
        tokio::time::sleep(NODE_OUTAGE_WITHDRAWAL_DELAY).await;
        witness.observe(node_tip_from_direct_reading(Some((served, &behind))));
        assert!(
            witness.vouches_for(served),
            "a report shorter than the withdrawal delay keeps vouching"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!witness.vouches_for(served));

        witness.observe(node_tip_from_direct_reading(Some((served, &ready))));
        assert!(witness.vouches_for(served), "a ready node vouches again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_fresh_reachable_node_at_or_below_the_served_tip_vouches_for_it() {
        let witness = NodeTipWitness::default();
        let served = BlockHeight::new(120);
        assert!(!witness.vouches_for(served), "no observation yet");

        witness.observe(Some(BlockHeight::new(120)));
        assert!(witness.vouches_for(served));
        // The writer is behind a node that has had a newer block for a while.
        witness.observe(Some(BlockHeight::new(125)));
        tokio::time::sleep(SUPERSEDED_NODE_TIP_GRACE + Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(125)));
        assert!(!witness.vouches_for(served));

        witness.observe(Some(BlockHeight::new(120)));
        tokio::time::sleep(NODE_TIP_OBSERVATION_MAX_AGE).await;
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !witness.vouches_for(served),
            "a reading older than the bound vouches for nothing"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_tip_keeps_vouching_briefly_after_the_node_moves_past_it() {
        let witness = NodeTipWitness::default();
        let served = BlockHeight::new(120);
        witness.observe(Some(BlockHeight::new(120)));
        // A new block: the writer commits it before the reader serves it.
        witness.observe(Some(BlockHeight::new(121)));
        assert!(witness.vouches_for(served));
        tokio::time::sleep(SUPERSEDED_NODE_TIP_GRACE).await;
        witness.observe(Some(BlockHeight::new(121)));
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(121)));
        assert!(
            !witness.vouches_for(served),
            "a reader still behind after the grace is behind its node"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_superseded_node_tip_vouches_for_three_poll_intervals() {
        let witness = NodeTipWitness::for_poll_interval(Duration::from_secs(20));
        let served = BlockHeight::new(120);
        witness.observe(Some(BlockHeight::new(120)));
        witness.observe(Some(BlockHeight::new(121)));
        // The reader catches up only once per poll interval.
        tokio::time::sleep(Duration::from_secs(15)).await;
        witness.observe(Some(BlockHeight::new(121)));
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(45)).await;
        witness.observe(Some(BlockHeight::new(121)));
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(121)));
        assert!(!witness.vouches_for(served));
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_two_blocks_behind_keeps_the_grace_of_the_first() {
        let witness = NodeTipWitness::default();
        let served = BlockHeight::new(120);
        witness.observe(Some(BlockHeight::new(120)));
        witness.observe(Some(BlockHeight::new(121)));
        tokio::time::sleep(Duration::from_secs(4)).await;
        witness.observe(Some(BlockHeight::new(122)));
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(6)).await;
        witness.observe(Some(BlockHeight::new(122)));
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(122)));
        assert!(
            !witness.vouches_for(served),
            "the grace runs from the first block past the served tip"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn each_superseded_node_tip_keeps_its_own_grace() {
        let witness = NodeTipWitness::default();
        witness.observe(Some(BlockHeight::new(120)));
        witness.observe(Some(BlockHeight::new(121)));
        tokio::time::sleep(Duration::from_secs(9)).await;
        witness.observe(Some(BlockHeight::new(122)));
        tokio::time::sleep(Duration::from_secs(2)).await;
        witness.observe(Some(BlockHeight::new(122)));
        assert!(
            !witness.vouches_for(BlockHeight::new(120)),
            "the node passed 120 eleven seconds ago"
        );
        assert!(
            witness.vouches_for(BlockHeight::new(121)),
            "the node passed 121 two seconds ago"
        );
        tokio::time::sleep(Duration::from_secs(8)).await;
        witness.observe(Some(BlockHeight::new(122)));
        assert!(witness.vouches_for(BlockHeight::new(121)));
        tokio::time::sleep(Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(122)));
        assert!(!witness.vouches_for(BlockHeight::new(121)));
    }

    #[tokio::test(start_paused = true)]
    async fn one_failed_reading_keeps_vouching_and_a_lasting_outage_withdraws() {
        let witness = NodeTipWitness::default();
        let served = BlockHeight::new(120);
        witness.observe(Some(BlockHeight::new(120)));

        // One failed reading is a blip.
        witness.observe(None);
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(120)));
        assert!(witness.vouches_for(served));

        // Readings keep failing for longer than the withdrawal delay.
        witness.observe(None);
        tokio::time::sleep(Duration::from_secs(5)).await;
        witness.observe(None);
        assert!(witness.vouches_for(served));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !witness.vouches_for(served),
            "a lasting outage withdraws without waiting for another reading"
        );
        witness.observe(None);
        assert!(!witness.vouches_for(served));

        // The node returns past the served tip: the tip from before the
        // outage gets no grace.
        witness.observe(Some(BlockHeight::new(122)));
        assert!(!witness.vouches_for(BlockHeight::new(121)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_blip_keeps_the_grace_and_an_expired_reading_starts_none() {
        let witness = NodeTipWitness::default();
        let served = BlockHeight::new(120);
        witness.observe(Some(BlockHeight::new(120)));
        witness.observe(None);
        witness.observe(Some(BlockHeight::new(121)));
        assert!(
            witness.vouches_for(served),
            "a block reported right after a blip keeps the grace"
        );

        // A hung call lets the reading expire before the node moves on.
        witness.observe(Some(BlockHeight::new(121)));
        tokio::time::sleep(NODE_TIP_OBSERVATION_MAX_AGE + Duration::from_secs(1)).await;
        witness.observe(None);
        witness.observe(Some(BlockHeight::new(125)));
        assert!(!witness.vouches_for(BlockHeight::new(121)));
        tokio::time::sleep(NODE_TIP_OBSERVATION_MAX_AGE + Duration::from_secs(1)).await;
        witness.observe(Some(BlockHeight::new(126)));
        assert!(!witness.vouches_for(BlockHeight::new(125)));

        // A reorg to a lower tip vouches for that tip.
        witness.observe(Some(BlockHeight::new(124)));
        assert!(witness.vouches_for(BlockHeight::new(124)));
    }

    #[tokio::test(start_paused = true)]
    async fn the_outage_withdrawal_delay_scales_with_the_poll_interval_up_to_a_minute() {
        let witness = NodeTipWitness::for_poll_interval(Duration::from_secs(20));
        witness.observe(Some(BlockHeight::new(120)));
        witness.observe(None);
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert!(witness.vouches_for(BlockHeight::new(120)));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!witness.vouches_for(BlockHeight::new(120)));

        let witness = NodeTipWitness::for_poll_interval(Duration::from_mins(10));
        witness.observe(Some(BlockHeight::new(120)));
        witness.observe(None);
        tokio::time::sleep(Duration::from_mins(1)).await;
        assert!(witness.vouches_for(BlockHeight::new(120)));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !witness.vouches_for(BlockHeight::new(120)),
            "the delay stays far below the stale-tip limit"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_dial_records_a_failed_reading_and_leaves_the_next_poll_to_redial()
    -> Result<(), std::io::Error> {
        // The listener's backlog accepts the TCP connection, but nothing
        // answers the TLS handshake.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("https://{}", listener.local_addr()?);
        let mut client = None;
        let node_tip_height = tokio::time::timeout(
            DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT + Duration::from_secs(1),
            read_node_tip(&endpoint, None, NETWORK, &mut client),
        )
        .await;
        assert!(
            matches!(node_tip_height, Ok(None)),
            "the dial gives up within the transport connect timeout"
        );
        assert!(client.is_none(), "the next poll dials again");
        Ok(())
    }

    #[test]
    fn a_long_poll_interval_lengthens_how_long_a_reading_vouches() {
        assert_eq!(
            NodeTipWitness::for_poll_interval(Duration::from_secs(1)).max_age,
            NODE_TIP_OBSERVATION_MAX_AGE
        );
        assert_eq!(
            NodeTipWitness::for_poll_interval(Duration::from_mins(1)).max_age,
            Duration::from_mins(3)
        );
    }

    #[test]
    fn a_writer_reporting_upstream_tip_regressed_vouches_for_no_tip() {
        let status = WriterStatusResponse {
            network_name: encode_zinder_native_chain_name(NETWORK).to_owned(),
            upstream_tip_regressed: Some(zinder_proto::v1::ops::UpstreamTipRegressedDetail {
                local_tip_height: 255,
                observed_tip_height: 252,
            }),
            chain_view: Some(zinder_proto::v1::chain::ChainView {
                upstream_tip: Some(zinder_proto::v1::chain::UpstreamTip {
                    committed_height: Some(252),
                    estimated_height: None,
                }),
                ..zinder_proto::v1::chain::ChainView::default()
            }),
            ..WriterStatusResponse::default()
        };
        assert_eq!(node_tip_from_writer_status(&status, NETWORK), None);
    }
}
