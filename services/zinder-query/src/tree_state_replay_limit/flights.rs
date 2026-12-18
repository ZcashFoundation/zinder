use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::{
    FutureExt as _,
    future::{BoxFuture, Shared},
};
use parking_lot::{Mutex, RwLock};
use tokio::{
    sync::{OwnedSemaphorePermit, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use zinder_canonical_facts::CanonicalBlockFactsSequenceDigest;
use zinder_core::{
    BlockHeight, BlockId, CanonicalHistoryBounds, ChainEpoch, Network,
    NetworkUpgradeActivationsFingerprint,
};
use zinder_postgres::{PostgresCanonicalSnapshot, PreparedTreeState};
use zinder_store::{ServedTreeState, TreeStateLookup, TreeStateReplayOutcome};

use super::{
    ReplayRefusal, TreeStateReplayLimit, WaitingPlace, replay_holding_slot,
    settled_cache::{
        CachedTreeState, LookupStep, ReaderGeneration, ServedTreeStateHex, SettledChainAnchor,
        SettledStates,
    },
};
use crate::{CanonicalReader, QueryError, StorageReadError};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ReplayKey {
    height: BlockHeight,
    epoch: ChainEpoch,
    sequence: CanonicalBlockFactsSequenceDigest,
    schedule_revision: Option<u64>,
    activations_fingerprint: Option<NetworkUpgradeActivationsFingerprint>,
    retained: CanonicalHistoryBounds,
    predecessor_digest: Option<[u8; 32]>,
}

impl ReplayKey {
    pub(crate) fn new(height: BlockHeight, reader: &dyn CanonicalReader) -> Self {
        let schedule = reader.network_upgrade_schedule();
        Self {
            height,
            epoch: reader.chain_epoch(),
            sequence: reader.event_fence().sequence_digest(),
            schedule_revision: schedule.map(zinder_store::CanonicalActivationSchedule::revision),
            activations_fingerprint: schedule
                .map(zinder_store::CanonicalActivationSchedule::activations_fingerprint),
            retained: reader.history_bounds(),
            predecessor_digest: reader.history_predecessor_digest(),
        }
    }

    pub(crate) const fn height(&self) -> BlockHeight {
        self.height
    }

    pub(super) fn settled_anchor(&self) -> SettledChainAnchor {
        SettledChainAnchor {
            network: self.epoch.network,
            artifact_schema: self.epoch.artifact_schema_version,
            retained: self.retained,
            predecessor_digest: self.predecessor_digest,
            schedule_revision: self.schedule_revision,
            activations_fingerprint: self.activations_fingerprint,
            settled_tip: BlockId::new(self.epoch.settled_tip_height, self.epoch.settled_tip_hash),
        }
    }
}

#[derive(Default, Debug)]
pub(super) struct Flights {
    running: HashMap<(ReplayKey, usize), Weak<Flight>>,
    active_verify: Option<ActiveAnchorVerify>,
}

type AnchorVerifyOutcome = Result<bool, Arc<StorageReadError>>;

#[derive(Clone, Debug)]
struct ActiveAnchorVerify {
    prior: SettledChainAnchor,
    target: SettledChainAnchor,
    reader_addr: usize,
    outcome: watch::Receiver<Option<AnchorVerifyOutcome>>,
}

impl ActiveAnchorVerify {
    fn matches(
        &self,
        prior: SettledChainAnchor,
        target: SettledChainAnchor,
        reader_addr: usize,
    ) -> bool {
        self.prior == prior && self.target == target && self.reader_addr == reader_addr
    }
}

struct ActiveAnchorVerifyGuard {
    flights: Arc<Mutex<Flights>>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for ActiveAnchorVerifyGuard {
    fn drop(&mut self) {
        self.flights.lock().active_verify = None;
    }
}

enum AnchorVerifyStep {
    Ready(Option<Arc<CachedTreeState>>),
    Wait {
        rx: watch::Receiver<Option<AnchorVerifyOutcome>>,
        is_leader: bool,
        waited: bool,
    },
}

#[derive(Debug)]
pub(crate) enum StoredTreeState {
    Owned(ServedTreeState),
    Shared(Arc<CachedTreeState>),
}

impl StoredTreeState {
    pub(crate) fn as_served(&self) -> &ServedTreeState {
        match self {
            Self::Owned(state) => state,
            Self::Shared(cached) => cached.state(),
        }
    }

    fn into_served(self) -> ServedTreeState {
        match self {
            Self::Owned(state) => state,
            Self::Shared(cached) => cached.state().clone(),
        }
    }

    fn into_hex(self, network: Network) -> ServedTreeStateHex {
        match self {
            Self::Owned(state) => ServedTreeStateHex::from_served(network, &state),
            Self::Shared(cached) => cached.to_hex(network),
        }
    }
}

impl PartialEq<ServedTreeState> for StoredTreeState {
    fn eq(&self, other: &ServedTreeState) -> bool {
        self.as_served() == other
    }
}

pub(crate) enum ReadyState {
    Cached(Arc<CachedTreeState>),
    Stored(StoredTreeState),
}

impl ReadyState {
    pub(crate) fn serve(self) -> ServedTreeState {
        let (source, state) = match self {
            Self::Cached(cached) => ("cached", cached.state().clone()),
            Self::Stored(stored) => ("stored", stored.into_served()),
        };
        super::record_tree_state_read(source);
        state
    }

    pub(crate) fn serve_hex(self, network: Network) -> ServedTreeStateHex {
        match self {
            Self::Cached(cached) => {
                super::record_tree_state_read("cached");
                cached.to_hex(network)
            }
            Self::Stored(stored) => {
                super::record_tree_state_read("stored");
                stored.into_hex(network)
            }
        }
    }
}

pub(crate) enum ReplayedState {
    Cached(Arc<CachedTreeState>),
    Uncached(ServedTreeState),
}

impl ReplayedState {
    pub(crate) fn into_served(self) -> ServedTreeState {
        match self {
            Self::Cached(cached) => cached.state().clone(),
            Self::Uncached(state) => state,
        }
    }
}

fn spawn_anchor_verify_task(
    (flights, settled): (Arc<Mutex<Flights>>, Arc<RwLock<SettledStates>>),
    (prior, target): (SettledChainAnchor, SettledChainAnchor),
    task_generation: ReaderGeneration,
    reader: Arc<dyn CanonicalReader>,
    (send, permit): (
        watch::Sender<Option<AnchorVerifyOutcome>>,
        OwnedSemaphorePermit,
    ),
) {
    let guard = ActiveAnchorVerifyGuard {
        flights: Arc::clone(&flights),
        _permit: permit,
    };
    tokio::spawn(
        async move {
            let outcome = reader
                .block_header_at(prior.settled_tip.height)
                .await
                .map(|header| {
                    header.is_some_and(|stored| stored.block_hash == prior.settled_tip.hash)
                })
                .map_err(Arc::new);
            {
                let mut state = flights.lock();
                if let Ok(extends_prior) = outcome {
                    settled.write().apply_extension_result(
                        (prior, target),
                        &task_generation,
                        extends_prior,
                    );
                }
                state.active_verify = None;
            }
            send.send_replace(Some(outcome));
            drop(guard);
        }
        .in_current_span(),
    );
}

async fn wait_anchor_verify(
    limit: &TreeStateReplayLimit,
    rx: &mut watch::Receiver<Option<AnchorVerifyOutcome>>,
    (is_leader, waited): (bool, bool),
    deadline: Instant,
) -> Result<(), QueryError> {
    let needs_timeout = !is_leader || !limit.wait.is_zero() || waited;
    if !needs_timeout {
        let _ = rx.wait_for(Option::is_some).await;
        return Ok(());
    }
    let _place = if is_leader {
        None
    } else {
        if Instant::now() >= deadline {
            return Err(limit.refused(ReplayRefusal::WaitExpired));
        }
        Some(
            WaitingPlace::take(&limit.waiters, limit.max_waiters)
                .ok_or_else(|| limit.refused(ReplayRefusal::WaitersFull))?,
        )
    };
    let _ = tokio::time::timeout_at(deadline, rx.wait_for(Option::is_some))
        .await
        .map_err(|_| limit.refused(ReplayRefusal::WaitExpired))?;
    Ok(())
}

impl TreeStateReplayLimit {
    fn try_verify_step(
        &self,
        (target, height): (SettledChainAnchor, BlockHeight),
        generation: &ReaderGeneration,
        reader: &Arc<dyn CanonicalReader>,
        (held_permit, waited): (Option<OwnedSemaphorePermit>, bool),
    ) -> std::ops::ControlFlow<AnchorVerifyStep> {
        use std::ops::ControlFlow;

        let mut state = self.flights.lock();
        let step = self
            .settled
            .write()
            .classify_lookup(target, generation, height);
        match step {
            LookupStep::Hit(cached) => {
                drop(state);
                drop(held_permit);
                ControlFlow::Break(AnchorVerifyStep::Ready(Some(cached)))
            }
            LookupStep::Miss => {
                drop(state);
                drop(held_permit);
                ControlFlow::Break(AnchorVerifyStep::Ready(None))
            }
            LookupStep::VerifyExtension(prior) => {
                if let Some(active) = &state.active_verify
                    && active.matches(prior, target, generation.addr())
                {
                    let rx = active.outcome.clone();
                    drop(state);
                    drop(held_permit);
                    return ControlFlow::Break(AnchorVerifyStep::Wait {
                        rx,
                        is_leader: false,
                        waited,
                    });
                }
                if let Some(permit) =
                    held_permit.or_else(|| self.anchor_verify_slot.clone().try_acquire_owned().ok())
                {
                    let (send, rx) = watch::channel(None);
                    state.active_verify = Some(ActiveAnchorVerify {
                        prior,
                        target,
                        reader_addr: generation.addr(),
                        outcome: rx.clone(),
                    });
                    drop(state);
                    spawn_anchor_verify_task(
                        (Arc::clone(&self.flights), Arc::clone(&self.settled)),
                        (prior, target),
                        generation.clone(),
                        Arc::clone(reader),
                        (send, permit),
                    );
                    return ControlFlow::Break(AnchorVerifyStep::Wait {
                        rx,
                        is_leader: true,
                        waited,
                    });
                }
                ControlFlow::Continue(())
            }
        }
    }

    async fn acquire_verify_permit(
        &self,
        deadline: Instant,
    ) -> Result<OwnedSemaphorePermit, QueryError> {
        if Instant::now() >= deadline {
            return Err(self.refused(ReplayRefusal::WaitExpired));
        }
        let _place = WaitingPlace::take(&self.waiters, self.max_waiters)
            .ok_or_else(|| self.refused(ReplayRefusal::WaitersFull))?;
        tokio::time::timeout_at(deadline, self.anchor_verify_slot.clone().acquire_owned())
            .await
            .map_err(|_| self.refused(ReplayRefusal::WaitExpired))?
            .map_err(|_| self.refused(ReplayRefusal::WaitExpired))
    }

    async fn acquire_or_join_verify(
        &self,
        (target, height): (SettledChainAnchor, BlockHeight),
        generation: &ReaderGeneration,
        reader: &Arc<dyn CanonicalReader>,
        deadline: Instant,
    ) -> Result<AnchorVerifyStep, QueryError> {
        let first_step = self.try_verify_step((target, height), generation, reader, (None, false));
        if let std::ops::ControlFlow::Break(step) = first_step {
            return Ok(step);
        }
        loop {
            let next_step = self.try_verify_step(
                (target, height),
                generation,
                reader,
                (Some(self.acquire_verify_permit(deadline).await?), true),
            );
            if let std::ops::ControlFlow::Break(step) = next_step {
                return Ok(step);
            }
        }
    }

    async fn lookup_settled(
        &self,
        key: &ReplayKey,
        generation: &ReaderGeneration,
        reader: &Arc<dyn CanonicalReader>,
        deadline: Instant,
    ) -> Result<Option<Arc<CachedTreeState>>, QueryError> {
        let target = key.settled_anchor();
        let (mut rx, is_leader, waited) = match self
            .acquire_or_join_verify((target, key.height), generation, reader, deadline)
            .await?
        {
            AnchorVerifyStep::Ready(state) => return Ok(state),
            AnchorVerifyStep::Wait {
                rx,
                is_leader,
                waited,
            } => (rx, is_leader, waited),
        };
        if rx.borrow().is_none() {
            wait_anchor_verify(self, &mut rx, (is_leader, waited), deadline).await?;
        }
        let outcome = rx.borrow().clone();
        match outcome {
            Some(Err(err)) => Err(shared_read_error(err)),
            Some(Ok(false)) => Ok(None),
            Some(Ok(true)) => Ok(self
                .settled
                .write()
                .cached_after_extension(target, generation, key.height)),
            None => Err(QueryError::BlockingTaskFailed {
                reason: "settled anchor verification ended early".to_owned(),
            }),
        }
    }

    pub(crate) fn cached_for_reader<T>(
        &self,
        height: BlockHeight,
        visible_tip_height: BlockHeight,
        reader: &Arc<T>,
    ) -> Option<ReadyState> {
        self.cached_for_generation_addr(height, visible_tip_height, Arc::as_ptr(reader).addr())
    }

    pub(crate) fn cached_for_generation_addr(
        &self,
        height: BlockHeight,
        visible_tip_height: BlockHeight,
        generation_addr: usize,
    ) -> Option<ReadyState> {
        if height > visible_tip_height {
            return None;
        }
        self.settled
            .read()
            .cached_for_tracked_generation(generation_addr, height)
            .map(ReadyState::Cached)
    }

    pub(crate) async fn ready_state(
        &self,
        key: &ReplayKey,
        generation: &ReaderGeneration,
        reader: &Arc<dyn CanonicalReader>,
        deadline: Instant,
    ) -> Result<Option<ReadyState>, QueryError> {
        if key.height > key.epoch.visible_tip_height
            || key
                .retained
                .preceding_checkpoint()
                .is_some_and(|block| key.height < block.height)
        {
            return Err(QueryError::BlockNotInBestChain);
        }
        let lookup_refusal = match self.lookup_settled(key, generation, reader, deadline).await {
            Ok(Some(state)) => return Ok(Some(ReadyState::Cached(state))),
            Ok(None) => None,
            Err(err @ QueryError::TreeStateReplayLimitReached { .. }) => Some(err),
            Err(err) => return Err(err),
        };
        let stored = reader
            .stored_tree_state_at(key.height)
            .await
            .map_err(QueryError::canonical_read)?;
        if let Some(state) = stored {
            let anchor = key.settled_anchor();
            if state.block_id().height == key.height
                && anchor.covers(key.height)
                && generation.is_current()
            {
                let remembered = self
                    .settled
                    .write()
                    .remember_owned(anchor, generation, state);
                let stored_state = match remembered {
                    Ok(cached) => StoredTreeState::Shared(cached),
                    Err(unretained) => StoredTreeState::Owned(unretained),
                };
                return Ok(Some(ReadyState::Stored(stored_state)));
            }
            return Ok(Some(ReadyState::Stored(StoredTreeState::Owned(state))));
        }
        if let Some(refusal) = lookup_refusal {
            return Err(refusal);
        }
        Ok(None)
    }

    pub(crate) fn select(
        &self,
        key: &ReplayKey,
        generation: &ReaderGeneration,
        deadline: Instant,
        mut carried: Option<TakeReplayPermit>,
    ) -> Result<Selection, QueryError> {
        let id = (*key, generation.addr());
        let mut flights = self.flights.lock();
        let cached = self
            .settled
            .read()
            .cached_at_anchor(key.settled_anchor(), key.height);
        if let Some(state) = cached {
            return Ok(Selection::Ready(ReadyState::Cached(state)));
        }
        if let Some(flight) = flights.running.get(&id).and_then(Weak::upgrade)
            && flight.try_join(self, &mut carried)?
        {
            return Ok(Selection::Waiting(Subscription::new(flight, deadline)));
        }
        flights.running.retain(|_, old| old.strong_count() > 0);
        let (admission, place) = Admission::new(self, deadline, carried)?;
        let flight = Arc::new(Flight {
            key: *key,
            generation: generation.clone(),
            settled: Arc::clone(&self.settled),
            cancelled: Arc::default(),
            cancellation: CancellationToken::new(),
            admission,
            state: Mutex::new(FlightState {
                subscribers: SubscriberPlaces::first(place),
                work: Work::Waiting,
            }),
        });
        flights.running.insert(id, Arc::downgrade(&flight));
        drop(flights);
        Ok(Selection::Waiting(Subscription::new(flight, deadline)))
    }

    #[cfg(test)]
    fn subscribe<T: Send + Sync + 'static>(
        &self,
        key: &ReplayKey,
        generation: &Weak<T>,
        deadline: Instant,
    ) -> Result<Arc<Subscription>, QueryError> {
        let cache_generation = ReaderGeneration::static_for_test(generation, true);
        match self.select(key, &cache_generation, deadline, None)? {
            Selection::Waiting(subscription) => Ok(subscription),
            Selection::Ready(_) => Err(QueryError::BlockNotInBestChain),
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_waiters(
        &self,
        count: u32,
    ) -> Result<(), tokio::time::error::Elapsed> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while self.waiter_count() != count {
                tokio::task::yield_now().await;
            }
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn waiter_count(&self) -> u32 {
        self.waiters.load(Ordering::Acquire)
    }
}

pub(crate) type TakeReplayPermit = Arc<dyn Fn() -> Option<OwnedSemaphorePermit> + Send + Sync>;
type ReplayOutcome = Result<Option<(ServedTreeState, bool)>, ReplayFailure>;
type ReplayRead = watch::Receiver<Option<ReplayOutcome>>;

#[derive(Clone)]
enum ReplayFailure {
    Storage(Arc<StorageReadError>),
    Admission(ReplayRefusal, std::num::NonZeroU32),
}

impl From<StorageReadError> for ReplayFailure {
    fn from(error: StorageReadError) -> Self {
        Self::Storage(Arc::new(error))
    }
}

pub(crate) enum Selection {
    Ready(ReadyState),
    Waiting(Arc<Subscription>),
}

fn transferable(permit: OwnedSemaphorePermit) -> TakeReplayPermit {
    let slot = Mutex::new(Some(permit));
    Arc::new(move || slot.lock().take())
}

type SlotDecision = Result<TakeReplayPermit, ReplayRefusal>;

struct Admission {
    slot: Shared<BoxFuture<'static, SlotDecision>>,
    decision: Option<watch::Sender<Option<SlotDecision>>>,
}

impl Admission {
    fn new(
        limit: &TreeStateReplayLimit,
        deadline: Instant,
        carried: Option<TakeReplayPermit>,
    ) -> Result<(Self, Option<WaitingPlace>), QueryError> {
        if let Some(slot) = carried {
            return Ok((
                Self {
                    slot: futures_util::future::ready(Ok(slot)).boxed().shared(),
                    decision: None,
                },
                None,
            ));
        }
        let (queued, place) = limit.admit_until(deadline)?;
        let admitted = queued.map(|admission| admission.map(transferable));
        if place.is_none() {
            return Ok((
                Self {
                    slot: admitted.boxed().shared(),
                    decision: None,
                },
                None,
            ));
        }
        Ok((Self::queued(admitted), place))
    }

    fn queued(admitted: impl Future<Output = SlotDecision> + Send + 'static) -> Self {
        let (decision, mut accepted) = watch::channel(None::<SlotDecision>);
        let publish = decision.clone();
        let slot = async move {
            tokio::select! {
                biased;
                Some(slot) = async {
                    accepted.changed().await.ok()?;
                    accepted.borrow_and_update().clone()
                } => slot,
                mut slot = admitted => {
                    // The queued acquisition and a carried permit can both complete in the same poll.
                    publish.send_if_modified(|chosen| {
                        if let Some(first) = chosen {
                            slot.clone_from(first);
                            false
                        } else {
                            *chosen = Some(slot.clone());
                            true
                        }
                    });
                    slot
                }
            }
        };
        Self {
            slot: slot.boxed().shared(),
            decision: Some(decision),
        }
    }

    /// A refusal leaves the incoming permit available for a fresh flight.
    fn accept_carried(&self, carried: &mut Option<TakeReplayPermit>) -> bool {
        let Some(decision) = &self.decision else {
            return true;
        };
        decision.send_if_modified(|chosen| {
            if chosen.is_none()
                && let Some(slot) = carried.take()
            {
                *chosen = Some(Ok(slot));
                true
            } else {
                false
            }
        });
        decision.borrow().as_ref().is_some_and(Result::is_ok)
    }

    fn refused(&self) -> bool {
        self.decision
            .as_ref()
            .is_some_and(|decision| decision.borrow().as_ref().is_some_and(Result::is_err))
    }
}

// A queued flight needs one waiting place per caller. After admission the slot
// covers one live caller, regardless of which subscriber leaves next.
struct SubscriberPlaces {
    count: usize,
    admitted: bool,
    waiting: Vec<WaitingPlace>,
}

impl SubscriberPlaces {
    fn first(place: Option<WaitingPlace>) -> Self {
        Self {
            count: 1,
            admitted: place.is_none(),
            waiting: place.into_iter().collect(),
        }
    }

    fn leave(&mut self, moved: bool) {
        self.count -= 1;
        if moved && self.admitted {
            self.admitted = false;
        } else {
            self.waiting.pop();
        }
    }
}

struct Flight {
    key: ReplayKey,
    // Keep the allocation address and ownership context without pinning its storage reader.
    generation: ReaderGeneration,
    settled: Arc<RwLock<SettledStates>>,
    cancelled: Arc<AtomicBool>,
    cancellation: CancellationToken,
    admission: Admission,
    state: Mutex<FlightState>,
}

struct FlightState {
    subscribers: SubscriberPlaces,
    work: Work,
}

enum Work {
    Waiting,
    Running(ReplayRead),
    Moved,
}

impl Flight {
    fn try_join(
        &self,
        limit: &TreeStateReplayLimit,
        carried: &mut Option<TakeReplayPermit>,
    ) -> Result<bool, QueryError> {
        let mut state = self.state.lock();
        match &state.work {
            Work::Moved => return Ok(false),
            Work::Running(rx) if matches!(rx.borrow().as_ref(), Some(Err(_))) => return Ok(false),
            Work::Waiting if self.admission.refused() => return Ok(false),
            Work::Waiting | Work::Running(_) => {}
        }
        let places = &mut state.subscribers;
        if carried.is_some() && !places.admitted {
            if !self.admission.accept_carried(carried) {
                return Ok(false);
            }
            places.admitted = true;
        } else if places.count != 0 || !places.admitted {
            let place = WaitingPlace::take(&limit.waiters, limit.max_waiters)
                .ok_or_else(|| limit.refused(ReplayRefusal::WaitersFull))?;
            places.waiting.push(place);
        }
        places.count += 1;
        drop(state);
        Ok(true)
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.cancellation.cancel();
    }
}

pub(crate) struct Subscription {
    flight: Arc<Flight>,
    deadline: Instant,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut state = self.flight.state.lock();
        let moved = matches!(state.work, Work::Moved);
        state.subscribers.leave(moved);
    }
}

impl Subscription {
    fn new(flight: Arc<Flight>, deadline: Instant) -> Arc<Self> {
        Arc::new(Self { flight, deadline })
    }

    /// Transfers unstarted work's slot. Subscribers that still need the old generation retry there.
    pub(crate) fn carry(&self, slot: &TakeReplayPermit) -> Option<TakeReplayPermit> {
        let mut state = self.flight.state.lock();
        if !matches!(state.work, Work::Waiting) {
            return None;
        }
        let permit = slot()?;
        state.work = Work::Moved;
        drop(state);
        Some(transferable(permit))
    }

    pub(crate) async fn admit(
        &self,
        limit: &TreeStateReplayLimit,
    ) -> Result<TakeReplayPermit, QueryError> {
        let admission = &self.flight.admission;
        let slot = tokio::time::timeout_at(self.deadline, admission.slot.clone())
            .await
            .map_err(|_| limit.refused(ReplayRefusal::WaitExpired))?
            .map_err(|reason| limit.refused(reason))?;
        let mut state = self.flight.state.lock();
        if !state.subscribers.admitted && !matches!(state.work, Work::Moved) {
            state.subscribers.admitted = true;
            state.subscribers.waiting.pop();
        }
        drop(state);
        Ok(slot)
    }

    pub(crate) async fn replay<Read, Reading>(
        &self,
        take_permit: TakeReplayPermit,
        read: Read,
    ) -> Result<Option<ServedTreeState>, QueryError>
    where
        Read: FnOnce(Arc<AtomicBool>) -> Reading,
        Reading: Future<Output = Result<Option<TreeStateReplayOutcome>, StorageReadError>>
            + Send
            + 'static,
    {
        self.replay_shared(take_permit, read)
            .await
            .map(|replayed| replayed.map(|state| self.remember(state).into_served()))
    }

    /// Replays the flight's height and returns the state without keeping it,
    /// so the caller can confirm the epoch the state answers before
    /// [`Self::remember`] lets a later read reuse it.
    pub(crate) async fn replay_shared<Read, Reading>(
        &self,
        take_permit: TakeReplayPermit,
        read: Read,
    ) -> Result<Option<ServedTreeState>, QueryError>
    where
        Read: FnOnce(Arc<AtomicBool>) -> Reading,
        Reading: Future<Output = Result<Option<TreeStateReplayOutcome>, StorageReadError>>
            + Send
            + 'static,
    {
        self.run(take_permit, |permit, cancelled| {
            let reading = read(cancelled);
            async move {
                replay_holding_slot(permit, reading)
                    .await
                    .map_err(ReplayFailure::from)
            }
        })
        .await
    }

    pub(crate) async fn replay_postgres(
        &self,
        take_permit: TakeReplayPermit,
        limit: &TreeStateReplayLimit,
        snapshot: PostgresCanonicalSnapshot,
    ) -> Result<Option<ServedTreeState>, QueryError> {
        let height = self.flight.key.height;
        let cancellation = self.flight.cancellation.clone();
        let limit = limit.clone();
        self.run(take_permit, move |prepared_slot, cancelled| async move {
            let started_at = std::time::Instant::now();
            let prepared = snapshot
                .prepare_tree_state(height, Some(&cancelled))
                .await
                .map_err(crate::map_postgres_store_error)?;
            drop(snapshot);
            let replay = match prepared {
                Some(PreparedTreeState::Stored(state)) => return Ok(Some((state, false))),
                Some(PreparedTreeState::Replay(replay)) => replay,
                None => return Ok(None),
            };
            let outcome = limit
                .hash_prepared(&cancellation, prepared_slot, move || {
                    replay
                        .reconstruct(Some(&cancelled))
                        .map_err(crate::map_postgres_store_error)
                })
                .await?;
            Ok(Some(super::record_replay_outcome(
                started_at.elapsed(),
                outcome,
            )))
        })
        .await
        .map(|replayed| replayed.map(|state| self.remember(state).into_served()))
    }

    /// Keeps `state`, replayed for this flight, in the settled cache when
    /// its height is settled history, and returns it for serving.
    pub(crate) fn remember(&self, state: ServedTreeState) -> ReplayedState {
        let flight = &self.flight;
        if state.block_id().height != flight.key.height {
            return ReplayedState::Uncached(state);
        }
        let remembered = flight.settled.write().remember_owned(
            flight.key.settled_anchor(),
            &flight.generation,
            state,
        );
        match remembered {
            Ok(cached) => ReplayedState::Cached(cached),
            Err(unretained) => ReplayedState::Uncached(unretained),
        }
    }

    async fn run<Read, Reading>(
        &self,
        take_permit: TakeReplayPermit,
        read: Read,
    ) -> Result<Option<ServedTreeState>, QueryError>
    where
        Read: FnOnce(OwnedSemaphorePermit, Arc<AtomicBool>) -> Reading,
        Reading: Future<Output = ReplayOutcome> + Send + 'static,
    {
        let flight = &self.flight;
        let (mut pending, joined) = {
            let mut state = flight.state.lock();
            match &state.work {
                Work::Moved => return Ok(None),
                Work::Running(pending) => (pending.clone(), true),
                Work::Waiting => {
                    let (send, pending) = watch::channel(None);
                    let work = read(
                        take_permit().ok_or_else(|| QueryError::BlockingTaskFailed {
                            reason: "tree-state replay lost its slot".to_owned(),
                        })?,
                        flight.cancelled.clone(),
                    );
                    tokio::spawn(
                        async move {
                            send.send_replace(Some(work.await));
                        }
                        .in_current_span(),
                    );
                    state.work = Work::Running(pending.clone());
                    drop(state);
                    (pending, false)
                }
            }
        };
        let (state, reconstructed) = pending
            .wait_for(Option::is_some)
            .await
            .map_err(|failure| QueryError::BlockingTaskFailed {
                reason: failure.to_string(),
            })?
            .clone()
            .ok_or(QueryError::BlockNotInBestChain)?
            .map_err(|error| match error {
                ReplayFailure::Storage(error) => shared_read_error(error),
                ReplayFailure::Admission(reason, capacity) => reason.query_error(capacity),
            })?
            .ok_or(QueryError::BlockNotInBestChain)?;
        let source = if joined {
            "coalesced"
        } else if reconstructed {
            "replayed"
        } else {
            "stored"
        };
        super::record_tree_state_read(source);
        Ok(Some(state))
    }
}

impl TreeStateReplayLimit {
    async fn hash_prepared<T: Send + 'static>(
        &self,
        cancellation: &CancellationToken,
        prepared_slot: OwnedSemaphorePermit,
        hash: impl FnOnce() -> Result<T, StorageReadError> + Send + 'static,
    ) -> Result<T, ReplayFailure> {
        let permit = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Err(StorageReadError::Cancelled.into()),
            permit = self.admit_hashing(self.deadline()) =>
                permit.map_err(|reason| ReplayFailure::Admission(reason, self.max_replays))?,
        };
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            drop(prepared_slot);
            hash()
        })
        .await
        .map_err(|err| StorageReadError::ReadTaskFailed {
            reason: err.to_string(),
        })?
        .map_err(ReplayFailure::from)
    }
}

pub(crate) async fn read_missing_height(
    reader: &dyn CanonicalReader,
    height: BlockHeight,
    cancelled: Arc<AtomicBool>,
) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
    if cancelled.load(Ordering::Relaxed) {
        return Ok(None);
    }
    match reader
        .tree_state_lookup(height, Some(cancelled.clone()))
        .await?
    {
        Some(TreeStateLookup::Replay(replay)) => {
            reader.replay_tree_state(replay, Some(cancelled)).await
        }
        Some(TreeStateLookup::Stored(state)) => Ok(Some(TreeStateReplayOutcome::Stored(state))),
        None => Ok(None),
    }
}

fn shared_read_error(error: Arc<StorageReadError>) -> QueryError {
    use StorageReadError as E;
    let copy = match *error {
        E::ReaderInvalidated { .. } => E::ReaderInvalidated {
            source: Box::new(error),
        },
        E::Unavailable { .. } => E::Unavailable {
            source: Box::new(error),
        },
        E::ReadTaskFailed { ref reason } => E::ReadTaskFailed {
            reason: reason.clone(),
        },
        E::ArtifactUnavailable { family, key } => E::ArtifactUnavailable { family, key },
        E::CanonicalHistoryUnavailable {
            first_available_height,
        } => E::CanonicalHistoryUnavailable {
            first_available_height,
        },
        E::ChainEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        } => E::ChainEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        },
        E::ChainEventCursorInvalid { reason } => E::ChainEventCursorInvalid { reason },
        E::ChainEventStoreReplaced { reason } => E::ChainEventStoreReplaced { reason },
        E::ArtifactCorrupt { family, ref reason } => E::ArtifactCorrupt {
            family,
            reason: reason.clone(),
        },
        E::InvalidRequest { ref reason } => E::InvalidRequest {
            reason: reason.clone(),
        },
        E::AdmissionRefused { ref reason } => E::AdmissionRefused {
            reason: reason.clone(),
        },
        E::Cancelled => E::Cancelled,
    };
    QueryError::canonical_read(copy)
}

#[cfg(test)]
mod tests;
