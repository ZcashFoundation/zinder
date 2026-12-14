//! `ChainIndex.FollowBlocks`: the ordered steps that keep a caller's
//! block-derived state on the writer's visible or settled chain.
//!
//! The caller's position is its last applied block, carried in an opaque
//! checkpoint the store authenticates. Each pass reads one served epoch,
//! checks that the caller's block is still on that epoch's chain, walks the
//! displaced-block archive back to the exact common ancestor when it is not,
//! and then delivers the blocks above the caller's position.

use std::time::Duration;

use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep, sleep_until},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, ChainEpoch, CompactBlock,
    DEFAULT_CHAIN_FRESHNESS_MAX_AGE, DisplacedBlock, Network,
};
use zinder_proto::{
    BOUNDED_RANGE_MAX_BLOCKS,
    v1::chain::{self, follow_blocks_step::Step},
    wire::compact_block_message,
};
use zinder_store::{ArtifactFamily, ChainEventStreamFamily, HeightOrder, StreamTokenAuthenticator};

use super::{
    chain_view_freshness::writer_freshness_message,
    compact_block_stream_limit::{CompactBlockStreamLimit, CompactBlockStreamSlot},
    encode::build_block_id_message,
    status_from_query_error,
    writer_reads::WriterReads,
};
use crate::{QueryError, WalletQueryApi};

/// Default time a quiet follow stream waits before it sends an `Idle` step:
/// half the default freshness bound, as [`freshness_max_age`] derives it.
pub(super) const DEFAULT_FOLLOW_IDLE_INTERVAL: Duration =
    Duration::from_secs(DEFAULT_CHAIN_FRESHNESS_MAX_AGE.as_secs() / 2);

/// Age past which a reader reports the writer's attestation as `Unknown`:
/// two idle intervals, so one late observation is tolerated.
pub(super) const fn freshness_max_age(idle_interval: Duration) -> Duration {
    idle_interval.saturating_mul(2)
}

/// Bytes of compact blocks one pass reads before it delivers them.
const FOLLOW_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Steps queued for a client that reads slower than the stream produces.
const FOLLOW_STEP_BUFFER: usize = 64;
/// Polling period for a query that publishes no serving replacements.
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// Passes in a row that may lose their epoch to a replacement before the
/// stream gives up.
const MAX_EPOCH_RETRIES: usize = 8;
/// Waits a caller's unresolved block gets, for a lagging reader to reach the
/// epoch that issued it, before the stream asks for a fresh snapshot.
const MAX_UNRESOLVED_WAITS: u8 = 2;

const CHECKPOINT_VERSION: u8 = 1;
const CHECKPOINT_DOMAIN: &[u8] = b"zinder.follow_checkpoint.v1";
const CHECKPOINT_HEADER_LEN: usize = 11;
const CHECKPOINT_TIP_LEN: usize = 36;
const CHECKPOINT_TAG_LEN: usize = 32;

type FollowStepResult = Result<chain::FollowBlocksStep, Status>;

/// Where a follow stream starts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum FollowStart {
    /// The first block to apply, for a caller with no saved progress.
    Height(BlockHeight),
    /// The opaque checkpoint the caller saved with its last step.
    Checkpoint(Vec<u8>),
}

/// A decoded follow request.
#[derive(Clone, Debug)]
pub(super) struct FollowRequest {
    /// Where the stream starts.
    pub(super) start: FollowStart,
    /// Which chain the stream follows.
    pub(super) family: ChainEventStreamFamily,
    /// Network the serving store indexes.
    pub(super) network: Network,
    /// Time a quiet stream waits before it sends an `Idle` step.
    pub(super) idle_interval: Duration,
}

/// The position a checkpoint encodes: the caller's last applied block, or
/// the height its first block will have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FollowCheckpoint {
    network: Network,
    family: ChainEventStreamFamily,
    first_height: BlockHeight,
    tip: Option<BlockId>,
}

impl FollowCheckpoint {
    /// Height of the next block the caller applies. A rewind below the
    /// caller's first height resumes at that height, never below it.
    fn next_height(&self) -> Option<BlockHeight> {
        let Some(tip) = self.tip else {
            return Some(self.first_height);
        };
        tip.height.next().map(|next| next.max(self.first_height))
    }

    fn body(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(CHECKPOINT_HEADER_LEN + CHECKPOINT_TIP_LEN);
        body.push(CHECKPOINT_VERSION);
        body.extend_from_slice(&self.network.id().to_be_bytes());
        body.push(match self.family {
            ChainEventStreamFamily::Visible => 0,
            ChainEventStreamFamily::Settled => 1,
        });
        body.extend_from_slice(&self.first_height.value().to_be_bytes());
        match self.tip {
            None => body.push(0),
            Some(tip) => {
                body.push(1);
                body.extend_from_slice(&tip.height.value().to_be_bytes());
                body.extend_from_slice(&tip.hash.as_bytes());
            }
        }
        body
    }

    fn encode(&self, authenticator: &StreamTokenAuthenticator) -> Result<Vec<u8>, QueryError> {
        let mut token = self.body();
        let tag = authenticator
            .tag(CHECKPOINT_DOMAIN, &token)
            .map_err(|error| QueryError::BlockingTaskFailed {
                reason: format!("the store cannot authenticate follow checkpoints: {error}"),
            })?;
        token.extend_from_slice(&tag);
        Ok(token)
    }

    fn decode(
        token: &[u8],
        network: Network,
        authenticator: &StreamTokenAuthenticator,
    ) -> Result<Self, QueryError> {
        let invalid = |reason| QueryError::FollowCheckpointInvalid { reason };
        let body_len = token
            .len()
            .checked_sub(CHECKPOINT_TAG_LEN)
            .filter(|len| {
                *len == CHECKPOINT_HEADER_LEN || *len == CHECKPOINT_HEADER_LEN + CHECKPOINT_TIP_LEN
            })
            .ok_or_else(|| invalid("checkpoint has an invalid length"))?;
        let (body, tag) = token.split_at(body_len);
        if body.first() != Some(&CHECKPOINT_VERSION) {
            return Err(invalid("checkpoint version is unsupported"));
        }
        authenticator
            .verify(CHECKPOINT_DOMAIN, body, tag)
            .map_err(|_| invalid("checkpoint was not issued by this store"))?;
        let checkpoint = Self::read_body(body).ok_or_else(|| invalid("checkpoint is malformed"))?;
        if checkpoint.network != network {
            return Err(invalid("checkpoint was issued for another network"));
        }
        Ok(checkpoint)
    }

    fn read_body(body: &[u8]) -> Option<Self> {
        let network = Network::from_id(read_u32(body, 1)?)?;
        let family = match body.get(5)? {
            0 => ChainEventStreamFamily::Visible,
            1 => ChainEventStreamFamily::Settled,
            _ => return None,
        };
        let first_height = BlockHeight::new(read_u32(body, 6)?);
        let tip = match (body.get(10)?, body.len()) {
            (0, CHECKPOINT_HEADER_LEN) => None,
            (1, len) if len == CHECKPOINT_HEADER_LEN + CHECKPOINT_TIP_LEN => {
                let height = BlockHeight::new(read_u32(body, CHECKPOINT_HEADER_LEN)?);
                let hash: [u8; 32] = body.get(CHECKPOINT_HEADER_LEN + 4..)?.try_into().ok()?;
                Some(BlockId::new(
                    height,
                    zinder_core::BlockHash::from_bytes(hash),
                ))
            }
            _ => return None,
        };
        Some(Self {
            network,
            family,
            first_height,
            tip,
        })
    }
}

fn read_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let field: [u8; 4] = bytes.get(offset..offset.checked_add(4)?)?.try_into().ok()?;
    Some(u32::from_be_bytes(field))
}

/// The caller's progress that each delivered step advances. A pass works on
/// a copy and keeps it only when every step it built is queued, so a pass
/// that loses its epoch leaves no trace.
#[derive(Clone, Copy, Debug)]
struct FollowPosition {
    checkpoint: FollowCheckpoint,
    last_settled: Option<BlockHeight>,
    unresolved_waits: u8,
}

/// How the caller's last block relates to one served epoch.
enum Reconciled {
    /// The block is on the epoch's chain, or the caller has applied nothing.
    OnChain,
    /// The block left the chain; the caller rewinds to this common ancestor.
    Rewind(BlockId),
    /// The epoch cannot place the block yet: either it is above the epoch's
    /// tip, or the archive does not hold it.
    Unresolved,
}

struct Follower<Q> {
    query_api: Q,
    authenticator: StreamTokenAuthenticator,
    idle_interval: Duration,
    stream_slots: CompactBlockStreamLimit,
}

/// The first pass's steps and the compact-block stream slot it took.
type FollowPass = (Vec<chain::FollowBlocksStep>, CompactBlockStreamSlot);

/// Opens a follow stream.
///
/// A caller whose position no trusted point reaches fails here when the open
/// pass proves it, and otherwise receives the same refusal as the stream's
/// last item.
///
/// The stream holds one of `stream_slots` while it reads and delivers
/// blocks, until the client has taken every queued step, so a caught-up
/// stream holds none. Opening fails when every slot is taken, and a later
/// pass waits for one.
pub(super) async fn open_follow_blocks<Q>(
    query_api: Q,
    request: FollowRequest,
    stream_slots: CompactBlockStreamLimit,
) -> Result<ReceiverStream<FollowStepResult>, QueryError>
where
    Q: WalletQueryApi + WriterReads + Clone + 'static,
{
    let authenticator = query_api.stream_token_authenticator().ok_or(
        QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_FOLLOW_BLOCKS_V1,
        },
    )?;
    let checkpoint = match request.start {
        FollowStart::Height(first_height) => FollowCheckpoint {
            network: request.network,
            family: request.family,
            first_height,
            tip: None,
        },
        FollowStart::Checkpoint(token) => {
            FollowCheckpoint::decode(&token, request.network, &authenticator)?
        }
    };
    if checkpoint.family != request.family {
        return Err(QueryError::FollowCheckpointInvalid {
            reason: "checkpoint was issued for the other follow family",
        });
    }
    let slot = stream_slots.try_open()?;
    let follower = Follower {
        query_api,
        authenticator,
        idle_interval: request.idle_interval,
        stream_slots,
    };
    let publications = follower.query_api.subscribe_publications();
    let mut position = FollowPosition {
        checkpoint,
        last_settled: None,
        unresolved_waits: 0,
    };
    // The first pass runs in a task of its own, so a cancelled request
    // leaves the slot taken until the pass's storage reads end.
    let first_pass = tokio::spawn(async move {
        let steps = follower.next_pass(&mut position).await;
        (follower, position, steps, slot)
    });
    let (follower, position, first_steps, slot) =
        first_pass
            .await
            .map_err(|error| QueryError::BlockingTaskFailed {
                reason: error.to_string(),
            })?;
    let first_steps = first_steps?;
    let (sender, receiver) = mpsc::channel(FOLLOW_STEP_BUFFER);
    tokio::spawn(follower.run(position, (first_steps, slot), publications, sender));
    Ok(ReceiverStream::new(receiver))
}

impl<Q> Follower<Q>
where
    Q: WalletQueryApi + WriterReads + Clone + 'static,
{
    /// Delivers steps until the client leaves or the stream fails.
    ///
    /// The stream keeps its slot from pass to pass while passes find steps.
    /// Once a pass finds none, it returns the slot after the client has taken
    /// every queued step, so queued blocks count against the limit, and then
    /// waits for the next publication. A pass that fails returns the slot the
    /// same way, once the client has also taken the error.
    async fn run(
        self,
        mut position: FollowPosition,
        first_pass: FollowPass,
        mut publications: Option<watch::Receiver<()>>,
        sender: mpsc::Sender<FollowStepResult>,
    ) {
        let (mut steps, slot) = first_pass;
        let mut slot = Some(slot);
        let mut last_step_at = Instant::now();
        loop {
            if steps.is_empty() {
                if let Some(held) = slot.take() {
                    // A full buffer's capacity is free only once the client
                    // has taken every queued step.
                    if sender.reserve_many(FOLLOW_STEP_BUFFER).await.is_err() {
                        return;
                    }
                    drop(held);
                }
                let retry_after_idle = position.unresolved_waits > 0;
                if !self
                    .await_publication(
                        &mut publications,
                        &sender,
                        &mut last_step_at,
                        retry_after_idle,
                    )
                    .await
                {
                    return;
                }
            } else {
                for step in steps {
                    if sender.send(Ok(step)).await.is_err() {
                        return;
                    }
                }
                last_step_at = Instant::now();
            }
            if slot.is_none() {
                let Some(opened) = self.await_slot(&sender, &mut last_step_at).await else {
                    return;
                };
                slot = Some(opened);
            }
            steps = match self.next_pass(&mut position).await {
                Ok(next_steps) => next_steps,
                Err(error) => {
                    let _ignored = sender.send(Err(status_from_query_error(&error))).await;
                    let _drained = sender.reserve_many(FOLLOW_STEP_BUFFER).await;
                    drop(slot);
                    return;
                }
            };
        }
    }

    /// Waits for the next publication, sending an `Idle` step whenever the
    /// stream sent nothing for an idle interval. Returns `false` once the
    /// client leaves.
    ///
    /// Only a publication changes what a pass finds, except that a pass
    /// that could not place the caller's block counts its waits: with
    /// `retry_after_idle`, the wait also ends after each `Idle`, so those
    /// waits run out even when nothing is published.
    async fn await_publication(
        &self,
        publications: &mut Option<watch::Receiver<()>>,
        sender: &mpsc::Sender<FollowStepResult>,
        last_step_at: &mut Instant,
        retry_after_idle: bool,
    ) -> bool {
        loop {
            tokio::select! {
                () = sender.closed() => return false,
                () = next_publication(publications) => return true,
                () = sleep_until(*last_step_at + self.idle_interval) => {
                    if !self.send_idle(sender, last_step_at).await {
                        return false;
                    }
                    if retry_after_idle {
                        return true;
                    }
                }
            }
        }
    }

    /// Waits for a stream slot, keeping its place in the queue while it sends
    /// `Idle` steps on schedule. Returns `None` once the client leaves.
    async fn await_slot(
        &self,
        sender: &mpsc::Sender<FollowStepResult>,
        last_step_at: &mut Instant,
    ) -> Option<CompactBlockStreamSlot> {
        let opening = self.stream_slots.open();
        tokio::pin!(opening);
        loop {
            tokio::select! {
                () = sender.closed() => return None,
                slot = &mut opening => return Some(slot),
                () = sleep_until(*last_step_at + self.idle_interval) => {
                    if !self.send_idle(sender, last_step_at).await {
                        return None;
                    }
                }
            }
        }
    }

    /// Sends an `Idle` step, returning whether the client still listens.
    async fn send_idle(
        &self,
        sender: &mpsc::Sender<FollowStepResult>,
        last_step_at: &mut Instant,
    ) -> bool {
        let listening = sender.send(Ok(self.idle_step().await)).await.is_ok();
        *last_step_at = Instant::now();
        listening
    }

    async fn idle_step(&self) -> chain::FollowBlocksStep {
        let max_age = freshness_max_age(self.idle_interval);
        follow_step(Step::Idle(chain::FollowBlocksIdle {
            freshness: Some(writer_freshness_message(&self.query_api, max_age).await),
        }))
    }

    /// Builds the next steps from the current epoch, retrying a pass whose
    /// epoch a newer one replaced while it read.
    async fn next_pass(
        &self,
        position: &mut FollowPosition,
    ) -> Result<Vec<chain::FollowBlocksStep>, QueryError> {
        let mut retries = 0;
        loop {
            let mut attempt = *position;
            match self.pass(&mut attempt).await {
                Err(error) if retries < MAX_EPOCH_RETRIES && epoch_replaced(&error) => {
                    retries += 1;
                }
                Err(error) => return Err(error),
                Ok(steps) => {
                    *position = attempt;
                    return Ok(steps);
                }
            }
        }
    }

    async fn pass(
        &self,
        position: &mut FollowPosition,
    ) -> Result<Vec<chain::FollowBlocksStep>, QueryError> {
        let (visible_tip, _epoch_hold) = self.query_api.hold_visible_tip_block().await?;
        let chain_epoch = visible_tip.chain_epoch;
        let mut steps = Vec::new();
        match self.reconcile(chain_epoch, position.checkpoint).await? {
            Reconciled::OnChain => position.unresolved_waits = 0,
            Reconciled::Rewind(fork_point) => {
                position.unresolved_waits = 0;
                position.checkpoint.tip = Some(fork_point);
                position.last_settled = position
                    .last_settled
                    .filter(|settled| *settled <= fork_point.height);
                steps.push(follow_step(Step::Rewind(chain::FollowBlocksRewind {
                    fork_point: Some(block_id_message(fork_point)),
                    checkpoint: position.checkpoint.encode(&self.authenticator)?,
                })));
            }
            Reconciled::Unresolved => return wait_for_unresolved(chain_epoch, position),
        }
        self.apply_steps(chain_epoch, position, &mut steps).await?;
        settle_step(chain_epoch, position, &mut steps);
        Ok(steps)
    }

    async fn reconcile(
        &self,
        chain_epoch: ChainEpoch,
        checkpoint: FollowCheckpoint,
    ) -> Result<Reconciled, QueryError> {
        let Some(tip) = checkpoint.tip else {
            return Ok(Reconciled::OnChain);
        };
        if self.is_on_chain(tip, chain_epoch).await? {
            return Ok(Reconciled::OnChain);
        }
        let Some(displaced) = self
            .query_api
            .displaced_block_by_hash(tip.hash, Some(chain_epoch.id))
            .await?
        else {
            return Ok(Reconciled::Unresolved);
        };
        if checkpoint.family == ChainEventStreamFamily::Settled {
            return Err(QueryError::ResnapshotRequired {
                reason: "a block the settled stream delivered is no longer on the chain",
            });
        }
        self.fork_point(chain_epoch, displaced)
            .await
            .map(Reconciled::Rewind)
    }

    /// Walks the displaced branch down to the first ancestor that is on the
    /// epoch's chain, which is the exact common ancestor of both branches.
    async fn fork_point(
        &self,
        chain_epoch: ChainEpoch,
        mut displaced: DisplacedBlock,
    ) -> Result<BlockId, QueryError> {
        loop {
            let parent_height = displaced
                .header
                .height
                .value()
                .checked_sub(1)
                .map(BlockHeight::new)
                .ok_or(QueryError::ResnapshotRequired {
                    reason: "the displaced branch has no common ancestor with the chain",
                })?;
            let parent = BlockId::new(parent_height, displaced.header.parent_hash);
            if self.is_on_chain(parent, chain_epoch).await? {
                return Ok(parent);
            }
            displaced = self
                .query_api
                .displaced_block_by_hash(parent.hash, Some(chain_epoch.id))
                .await?
                .ok_or(QueryError::ResnapshotRequired {
                    reason: "the displaced-block archive no longer reaches the common ancestor",
                })?;
        }
    }

    async fn is_on_chain(
        &self,
        block: BlockId,
        chain_epoch: ChainEpoch,
    ) -> Result<bool, QueryError> {
        if block.height > chain_epoch.visible_tip_height {
            return Ok(false);
        }
        // A store that starts from a checkpoint holds no block below it, so
        // the caller's block cannot be confirmed there.
        match self
            .query_api
            .block_id_by_selector(BlockSelector::Height(block.height), Some(chain_epoch.id))
            .await
        {
            Ok(canonical) => Ok(canonical.block_id == block),
            Err(QueryError::BlockNotInBestChain) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Appends an `Apply` step for each block above the caller's position, up
    /// to the family's tip, within one batch.
    async fn apply_steps(
        &self,
        chain_epoch: ChainEpoch,
        position: &mut FollowPosition,
        steps: &mut Vec<chain::FollowBlocksStep>,
    ) -> Result<(), QueryError> {
        let target = match position.checkpoint.family {
            ChainEventStreamFamily::Visible => chain_epoch.visible_tip_height,
            ChainEventStreamFamily::Settled => chain_epoch.settled_tip_height,
        };
        let Some(next) = position
            .checkpoint
            .next_height()
            .filter(|next| *next <= target)
        else {
            return Ok(());
        };
        let batch_end = BlockHeight::new(
            next.value()
                .saturating_add(BOUNDED_RANGE_MAX_BLOCKS.get() - 1)
                .min(target.value()),
        );
        let batch = self
            .query_api
            .compact_blocks_in_range_up_to(
                BlockHeightRange::inclusive(next, batch_end),
                HeightOrder::Ascending,
                FOLLOW_BATCH_BYTES,
                Some(chain_epoch.id),
            )
            .await?;
        for block in &batch.compact_blocks {
            check_links_to(position.checkpoint.tip, block)?;
            position.checkpoint.tip = Some(BlockId::new(block.height(), block.block_hash()));
            steps.push(follow_step(Step::Apply(chain::FollowBlocksApply {
                block: Some(compact_block_message(block)),
                checkpoint: position.checkpoint.encode(&self.authenticator)?,
            })));
        }
        Ok(())
    }
}

/// Gives a lagging reader time to reach the epoch that issued the caller's
/// block.
///
/// A block above this epoch's tip waits as long as it takes; one the epoch's
/// chain should hold waits a bounded number of passes.
fn wait_for_unresolved(
    chain_epoch: ChainEpoch,
    position: &mut FollowPosition,
) -> Result<Vec<chain::FollowBlocksStep>, QueryError> {
    let above_tip = position
        .checkpoint
        .tip
        .is_some_and(|tip| tip.height > chain_epoch.visible_tip_height);
    if above_tip {
        return Ok(Vec::new());
    }
    if position.unresolved_waits >= MAX_UNRESOLVED_WAITS {
        return Err(QueryError::ResnapshotRequired {
            reason: "the caller's last block is neither on the chain nor in the displaced-block archive",
        });
    }
    position.unresolved_waits += 1;
    Ok(Vec::new())
}

/// Appends a `Settle` step when the settled watermark covers more of the
/// caller's blocks than the last one it sent. Only the visible family
/// settles; every settled-family block is settled when applied.
fn settle_step(
    chain_epoch: ChainEpoch,
    position: &mut FollowPosition,
    steps: &mut Vec<chain::FollowBlocksStep>,
) {
    if position.checkpoint.family != ChainEventStreamFamily::Visible {
        return;
    }
    let Some(tip) = position.checkpoint.tip else {
        return;
    };
    let settled = if tip.height <= chain_epoch.settled_tip_height {
        tip
    } else {
        BlockId::new(chain_epoch.settled_tip_height, chain_epoch.settled_tip_hash)
    };
    let already_sent = position
        .last_settled
        .is_some_and(|last| last >= settled.height);
    if already_sent || settled.height < position.checkpoint.first_height {
        return;
    }
    position.last_settled = Some(settled.height);
    steps.push(follow_step(Step::Settle(chain::FollowBlocksSettle {
        settled_tip: Some(block_id_message(settled)),
    })));
}

/// Refuses a block that does not extend the caller's last block. Every read
/// of one pass shares its epoch, so a broken link means the store is damaged.
fn check_links_to(tip: Option<BlockId>, block: &CompactBlock) -> Result<(), QueryError> {
    let Some(tip) = tip else {
        return Ok(());
    };
    if tip.height.next() != Some(block.height()) || block.previous_block_hash() == tip.hash {
        return Ok(());
    }
    Err(QueryError::ArtifactCorrupt {
        family: ArtifactFamily::CompactBlock,
        reason: format!(
            "compact block at height {} does not extend the block before it",
            block.height().value()
        ),
    })
}

fn epoch_replaced(error: &QueryError) -> bool {
    matches!(
        error,
        QueryError::ChainEpochPinUnavailable { .. }
            | QueryError::VisibleTipPinUnavailable { .. }
            | QueryError::ServedViewChanged
    )
}

/// Waits for the next serving replacement, or one poll period when the
/// query publishes none.
async fn next_publication(publications: &mut Option<watch::Receiver<()>>) {
    if let Some(receiver) = publications {
        if receiver.changed().await.is_ok() {
            return;
        }
        *publications = None;
    }
    sleep(FOLLOW_POLL_INTERVAL).await;
}

fn block_id_message(block: BlockId) -> chain::BlockId {
    build_block_id_message(block.height, block.hash)
}

const fn follow_step(step: Step) -> chain::FollowBlocksStep {
    chain::FollowBlocksStep { step: Some(step) }
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, ChainEpochId, ChainTipMetadata, UnixTimestampMillis,
    };

    use super::*;

    const KEY: [u8; 32] = [0x24; 32];

    fn checkpoint(tip: Option<BlockId>) -> FollowCheckpoint {
        FollowCheckpoint {
            network: Network::ZcashRegtest,
            family: ChainEventStreamFamily::Visible,
            first_height: BlockHeight::new(3),
            tip,
        }
    }

    fn tip() -> BlockId {
        BlockId::new(BlockHeight::new(7), BlockHash::from_bytes([0x07; 32]))
    }

    fn decoded(token: &[u8], key: [u8; 32]) -> Result<FollowCheckpoint, QueryError> {
        FollowCheckpoint::decode(
            token,
            Network::ZcashRegtest,
            &StreamTokenAuthenticator::new(key),
        )
    }

    fn refusal(outcome: &Result<FollowCheckpoint, QueryError>) -> Option<&'static str> {
        match outcome {
            Err(QueryError::FollowCheckpointInvalid { reason }) => Some(*reason),
            Ok(_) | Err(_) => None,
        }
    }

    #[test]
    fn a_checkpoint_round_trips_with_and_without_a_tip() -> Result<(), QueryError> {
        let authenticator = StreamTokenAuthenticator::new(KEY);
        for original in [checkpoint(None), checkpoint(Some(tip()))] {
            let token = original.encode(&authenticator)?;
            assert_eq!(decoded(&token, KEY)?, original);
        }
        Ok(())
    }

    #[test]
    fn a_checkpoint_from_another_key_or_with_a_changed_byte_is_refused() -> Result<(), QueryError> {
        let token = checkpoint(Some(tip())).encode(&StreamTokenAuthenticator::new(KEY))?;
        let not_issued = Some("checkpoint was not issued by this store");
        assert_eq!(refusal(&decoded(&token, [0x25; 32])), not_issued);
        for index in 1..token.len() {
            let mut changed = token.clone();
            if let Some(byte) = changed.get_mut(index) {
                *byte ^= 0x01;
            }
            assert_eq!(refusal(&decoded(&changed, KEY)), not_issued, "byte {index}");
        }
        Ok(())
    }

    #[test]
    fn a_checkpoint_of_another_network_length_or_version_is_refused() -> Result<(), QueryError> {
        let authenticator = StreamTokenAuthenticator::new(KEY);
        let testnet = FollowCheckpoint {
            network: Network::ZcashTestnet,
            ..checkpoint(None)
        }
        .encode(&authenticator)?;
        assert_eq!(
            refusal(&decoded(&testnet, KEY)),
            Some("checkpoint was issued for another network")
        );
        let token = checkpoint(None).encode(&authenticator)?;
        for truncated in [&token[..0], &token[..token.len() - 1]] {
            assert_eq!(
                refusal(&decoded(truncated, KEY)),
                Some("checkpoint has an invalid length")
            );
        }
        let mut future_version = token;
        if let Some(version) = future_version.first_mut() {
            *version = CHECKPOINT_VERSION + 1;
        }
        assert_eq!(
            refusal(&decoded(&future_version, KEY)),
            Some("checkpoint version is unsupported")
        );
        Ok(())
    }

    #[test]
    fn the_default_idle_interval_expires_freshness_at_the_published_bound() {
        assert_eq!(
            freshness_max_age(DEFAULT_FOLLOW_IDLE_INTERVAL),
            DEFAULT_CHAIN_FRESHNESS_MAX_AGE
        );
    }

    #[test]
    fn a_rewind_below_the_first_height_resumes_at_the_first_height() {
        assert_eq!(checkpoint(None).next_height(), Some(BlockHeight::new(3)));
        let below = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x01; 32]));
        assert_eq!(
            checkpoint(Some(below)).next_height(),
            Some(BlockHeight::new(3))
        );
        assert_eq!(
            checkpoint(Some(tip())).next_height(),
            Some(BlockHeight::new(8))
        );
    }

    #[test]
    fn an_unresolved_block_below_the_tip_waits_a_bounded_number_of_passes() {
        let chain_epoch = ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(9),
            visible_tip_hash: BlockHash::from_bytes([0x09; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([0x01; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(20),
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            created_at: UnixTimestampMillis::new(0),
        };
        let mut position = FollowPosition {
            checkpoint: checkpoint(Some(tip())),
            last_settled: None,
            unresolved_waits: 0,
        };
        for _ in 0..MAX_UNRESOLVED_WAITS {
            assert!(matches!(
                wait_for_unresolved(chain_epoch, &mut position),
                Ok(steps) if steps.is_empty()
            ));
        }
        assert!(matches!(
            wait_for_unresolved(chain_epoch, &mut position),
            Err(QueryError::ResnapshotRequired { .. })
        ));

        let lagging = ChainEpoch {
            visible_tip_height: BlockHeight::new(5),
            ..chain_epoch
        };
        for _ in 0..=MAX_UNRESOLVED_WAITS {
            assert!(wait_for_unresolved(lagging, &mut position).is_ok());
        }
    }
}
