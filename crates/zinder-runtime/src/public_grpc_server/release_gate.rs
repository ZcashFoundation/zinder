//! Ending a response only once h2 has encoded the data before it.
//!
//! hyper finishes an HTTP/2 response's task as soon as it queues the
//! response's end, and h2 then counts the stream as closed. If DATA queued
//! before that end has not been sent, nothing can reset the stream any more:
//! it keeps that data and its place among the connection's streams until the
//! data goes out or the connection closes. Window for the data is not enough,
//! because a client can take window back with `SETTINGS`. The gate keeps that
//! state from arising.
//!
//! Before the gate ends a response, and whenever the response pauses because
//! its producer has nothing ready, it probes the stream's flow-control window.
//! A chunk of at most [`WHOLE_FRAME_PROBE_MAX_BYTES`] goes out whole wrapped in
//! [`ProbeChunk`]; a larger chunk holds back its last byte to send on its own
//! in [`ProbeByte`]. hyper hands a chunk it holds to h2 only once the stream
//! has send capacity left after the data already queued, and h2 sends a
//! stream's DATA in order. When the stream's window covers only part of a
//! [`ProbeChunk`], h2 advances the `Bytes` cursor over the sent prefix and
//! re-queues the unwritten remainder on the stream without dropping the owner.
//! h2 drops [`ProbeByte`] as it copies the byte into its write buffer, and
//! drops [`ProbeChunk`] once the whole chunk has been charged to the window and
//! encoded (immediately in `buffer` below h2's chain threshold, or in
//! `reclaim_written_frame` as soon as the single DATA frame flushes). Only once
//! the probe is dropped does the gate release the end or poll the producer
//! again: everything up through the probe has then been charged to the window
//! and encoded, which no later `SETTINGS` change can undo. Until then the
//! transport still holds the probe, so the stall timer keeps running. Until it
//! releases the end, the gate reports that it has not ended, because hyper
//! sends `END_STREAM` with the last data frame of a body that has.
//!
//! A producer that yields to the scheduler, as `tokio_stream::iter` does every
//! 32 items, is ready again as soon as its task runs. The gate therefore waits
//! one turn of its task before it treats a pending producer as paused, so such
//! a yield sends no probe and leaves the response's frames as they were. The
//! frame it holds for that turn goes out whole if more data follows, and is
//! never merged with later data.
//!
//! The probe depends on hyper waiting for capacity before it sends a chunk it
//! holds (`proto::h2::PipeToSendStream` in hyper 1.13.1), and on h2 keeping a
//! DATA frame's `Bytes` owner alive until every byte of that frame has been
//! charged to flow control and encoded (`proto::streams::Prioritize` and
//! `codec::FramedWrite` in h2 0.4.21). The listener's tests fail if an upgrade
//! changes either.
//!
//! The gate records each piece the transport takes and each time the
//! transport asks for the next. The task that carries the response resets
//! the transport once it has held one piece for the send stall timeout
//! ([`super::stream_reset`]), which ends the HTTP/2 stream, or closes the
//! HTTP/1.1 connection, and drops the response. HTTP/1.1 has no flow-control
//! window, so the gate sends no probe there.

use std::{
    cell::{Cell, RefCell},
    future::Future,
    mem,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
    time::Duration,
};

use bytes::{Buf as _, Bytes};
use futures_util::task::AtomicWaker;
use http_body::{Frame, SizeHint};
use parking_lot::Mutex;
use tokio::time::{Instant, Sleep};
use tonic::Status;
#[cfg(test)]
use tonic::body::Body;
use zinder_proto::compat::lightwalletd::BoundedChunkRetention;

use super::{
    call_termination::CallBody,
    message_boundaries::MessageBoundaries,
    range_admission::RangePermit,
    send_stall::{Pieces, RESPONSE_PIECE_BYTES},
    stream_reset::TransportReset,
    wallet_rpc_metrics::{ObservedRpc, RpcCompletion},
};

/// Default per-connection budget of ended-stream DATA bytes that may be
/// released together with `TRAILERS` without waiting for a [`Departure`] probe.
pub(super) const DEFAULT_ENDED_STREAM_BUDGET_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BudgetEpoch {
    Zero,
    One,
}

impl BudgetEpoch {
    const fn other(self) -> Self {
        match self {
            Self::Zero => Self::One,
            Self::One => Self::Zero,
        }
    }
}

#[derive(Debug, Default)]
struct EpochSlot {
    bytes: usize,
    started_at: Option<Instant>,
}

#[derive(Debug)]
struct BudgetState {
    zero: EpochSlot,
    one: EpochSlot,
    active: BudgetEpoch,
}

impl Default for BudgetState {
    fn default() -> Self {
        Self {
            zero: EpochSlot::default(),
            one: EpochSlot::default(),
            active: BudgetEpoch::Zero,
        }
    }
}

impl BudgetState {
    const fn slot(&self, epoch: BudgetEpoch) -> &EpochSlot {
        match epoch {
            BudgetEpoch::Zero => &self.zero,
            BudgetEpoch::One => &self.one,
        }
    }

    const fn slot_mut(&mut self, epoch: BudgetEpoch) -> &mut EpochSlot {
        match epoch {
            BudgetEpoch::Zero => &mut self.zero,
            BudgetEpoch::One => &mut self.one,
        }
    }
}

/// Tracks un-encoded ended-stream bytes for one HTTP/2 connection.
///
/// Two epoch counters, each recording the [`Instant`] of its oldest
/// outstanding reservation, and an active epoch selector are guarded by a
/// per-connection mutex. Sealing one epoch while healthy streams continue
/// reserving into the other lets [`EndedStreamStallWatch`] bound every
/// reservation from when its own epoch first became non-empty without
/// sibling-stream starvation.
#[derive(Debug)]
pub(super) struct EndedStreamBudget {
    limit: usize,
    state: Mutex<BudgetState>,
}

impl Default for EndedStreamBudget {
    fn default() -> Self {
        Self::new(DEFAULT_ENDED_STREAM_BUDGET_BYTES)
    }
}

impl EndedStreamBudget {
    pub(super) fn new(limit_bytes: usize) -> Self {
        Self {
            limit: limit_bytes,
            state: Mutex::new(BudgetState::default()),
        }
    }

    fn try_reserve(self: &Arc<Self>, len: usize) -> Option<BudgetReservation> {
        if self.limit == 0 || len == 0 || len > self.limit {
            return None;
        }
        let epoch = {
            let mut state = self.state.lock();
            let total = state.zero.bytes.checked_add(state.one.bytes)?;
            if total.checked_add(len)? > self.limit {
                return None;
            }
            let epoch = state.active;
            let slot = state.slot_mut(epoch);
            if slot.bytes == 0 {
                slot.started_at = Some(Instant::now());
            }
            slot.bytes += len;
            drop(state);
            epoch
        };
        Some(BudgetReservation {
            budget: Arc::clone(self),
            len,
            epoch,
        })
    }

    fn epoch_bytes(&self, epoch: BudgetEpoch) -> usize {
        self.state.lock().slot(epoch).bytes
    }

    fn seal_non_empty_epoch(&self) -> Option<(BudgetEpoch, Instant)> {
        let mut state = self.state.lock();
        let active = state.active;
        let other = active.other();
        let epoch = if state.slot(other).bytes > 0 {
            other
        } else if state.slot(active).bytes > 0 {
            state.active = other;
            active
        } else {
            return None;
        };
        let since = state.slot(epoch).started_at.unwrap_or_else(Instant::now);
        drop(state);
        Some((epoch, since))
    }

    #[cfg(test)]
    pub(super) fn in_flight_bytes(&self) -> usize {
        let state = self.state.lock();
        state.zero.bytes.saturating_add(state.one.bytes)
    }
}

struct BudgetReservation {
    budget: Arc<EndedStreamBudget>,
    len: usize,
    epoch: BudgetEpoch,
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock();
        let slot = state.slot_mut(self.epoch);
        slot.bytes = slot.bytes.saturating_sub(self.len);
        if slot.bytes == 0 {
            slot.started_at = None;
        }
        drop(state);
    }
}

/// Connection-level stall watch for budgeted ended-stream bytes.
///
/// While no bytes are reserved, no timer is armed and no clock is read. Once
/// an epoch is sealed with non-zero bytes, it must drain to zero within
/// `timeout` of its oldest outstanding reservation or the connection is closed.
pub(super) struct EndedStreamStallWatch {
    timeout: Duration,
    draining: Option<(BudgetEpoch, Instant)>,
    timer: Option<Pin<Box<Sleep>>>,
}

impl EndedStreamStallWatch {
    pub(super) const fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            draining: None,
            timer: None,
        }
    }

    pub(super) fn poll_stalled(
        &mut self,
        budget: &EndedStreamBudget,
        cx: &mut Context<'_>,
    ) -> bool {
        if budget.limit == 0 {
            return false;
        }
        loop {
            let Some((epoch, since)) = self.draining else {
                let Some(sealed) = budget.seal_non_empty_epoch() else {
                    return false;
                };
                self.draining = Some(sealed);
                continue;
            };
            if budget.epoch_bytes(epoch) == 0 {
                self.draining = None;
                continue;
            }
            let due = since + self.timeout;
            let timer = self
                .timer
                .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(due)));
            if timer.deadline() != due {
                timer.as_mut().reset(due);
            }
            while timer.as_mut().poll(cx).is_ready() {
                if timer.deadline() >= due {
                    if budget.epoch_bytes(epoch) == 0 {
                        self.draining = None;
                        break;
                    }
                    return true;
                }
                timer.as_mut().reset(due);
            }
            if self.draining.is_some() {
                return false;
            }
        }
    }
}

/// Drops a deferred call body if the enclosing poll exits before
/// [`ReleaseGate::apply_with`] takes ownership of it.
pub(super) struct DeferredCallBody {
    call: Option<Arc<dyn CallBody>>,
}

impl DeferredCallBody {
    fn new(call: Arc<dyn CallBody>) -> Self {
        Self { call: Some(call) }
    }

    fn take(&mut self) -> Option<Arc<dyn CallBody>> {
        self.call.take()
    }
}

impl Drop for DeferredCallBody {
    fn drop(&mut self) {
        if let Some(call) = self.call.take() {
            call.release();
        }
    }
}

/// Per-poll handoff slot shared between listener layers and
/// [`ReleaseGatedBody`] so native HTTP/2 responses fold chunking, call
/// termination, and wallet RPC observation without boxing intermediate bodies.
#[derive(Default)]
struct DeferredResponse {
    call: Option<DeferredCallBody>,
    observer: Option<ObservedRpc>,
    chunk_in_gate: bool,
    native_http2_grpc: bool,
}

tokio::task_local! {
    /// Present while the gate is looking ahead past a DATA frame; records
    /// whether an inner [`super::call_termination`] body held terminal trailers
    /// (or a shutdown termination) instead of returning them during look-ahead.
    static LOOKING_AHEAD: Cell<bool>;
    /// Present only during a listener stream task's response poll so
    /// [`super::call_termination`], [`super::send_stall`], and
    /// [`super::wallet_rpc_metrics`] can hand state directly to
    /// [`ReleaseGatedBody`] without allocating intermediate `Body::new` boxes
    /// or `http::Extensions`.
    static DEFERRED_RESPONSE: RefCell<DeferredResponse>;
}

/// Output captured from one [`scope_deferred_response`] poll.
pub(super) struct DeferredHandoff {
    pub(super) call: Option<Arc<dyn CallBody>>,
    pub(super) observer: Option<ObservedRpc>,
    pub(super) chunk_in_gate: bool,
}

/// Runs `poll` with the deferred handoff slot active and returns any call,
/// observer, or chunking flag captured during that poll.
pub(super) fn scope_deferred_response<T>(
    native_http2_grpc: bool,
    poll: impl FnOnce() -> T,
) -> (T, DeferredHandoff) {
    let initial = DeferredResponse {
        native_http2_grpc,
        ..DeferredResponse::default()
    };
    DEFERRED_RESPONSE.sync_scope(RefCell::new(initial), || {
        let outcome = poll();
        let handoff = DEFERRED_RESPONSE.with(|slot| {
            let mut guard = slot.borrow_mut();
            DeferredHandoff {
                call: guard.call.as_mut().and_then(DeferredCallBody::take),
                observer: guard.observer.take(),
                chunk_in_gate: guard.chunk_in_gate,
            }
        });
        (outcome, handoff)
    })
}

/// Reports whether the current poll runs inside a listener task serving an
/// untranslated native HTTP/2 gRPC request, so chunking, call termination, and
/// observation can fold directly into [`ReleaseGatedBody`].
pub(super) fn can_defer_native_http2() -> bool {
    DEFERRED_RESPONSE
        .try_with(|slot| slot.borrow().native_http2_grpc)
        .unwrap_or(false)
}

/// Marks that [`super::send_stall`] skipped `ChunkedBody` for the current
/// native HTTP/2 response so [`ReleaseGatedBody`] chunks pieces inline.
pub(super) fn mark_defer_chunking() {
    let _ = DEFERRED_RESPONSE.try_with(|slot| {
        slot.borrow_mut().chunk_in_gate = true;
    });
}

/// Hands `call` to the enclosing [`ReleaseGatedBody`] without allocating a
/// `TerminableBody` wrapper. Returns `false` when no handoff slot is active.
pub(super) fn try_defer_call_body(call: Arc<dyn CallBody>) -> bool {
    let mut call = Some(call);
    DEFERRED_RESPONSE
        .try_with(|slot| {
            let mut guard = slot.borrow_mut();
            if guard.call.is_none()
                && let Some(handle) = call.take()
            {
                guard.call = Some(DeferredCallBody::new(handle));
                return true;
            }
            false
        })
        .unwrap_or(false)
}

/// Reports whether a deferred call body is waiting for [`ReleaseGatedBody`]
/// and whether its underlying stream has already ended.
pub(super) fn deferred_call_is_end_stream() -> Option<bool> {
    DEFERRED_RESPONSE
        .try_with(|slot| {
            let guard = slot.borrow();
            let deferred = guard.call.as_ref()?;
            Some(deferred.call.as_ref()?.is_end_stream())
        })
        .ok()
        .flatten()
}

/// Attaches a wallet RPC observer to the enclosing [`ReleaseGatedBody`]
/// instead of allocating `Body::new(ObservedBody)`. Returns `Some(observer)`
/// when no handoff slot is active or one is already registered.
pub(super) fn try_defer_observer(observer: ObservedRpc) -> Option<ObservedRpc> {
    let mut observer = Some(observer);
    let _ = DEFERRED_RESPONSE.try_with(|slot| {
        let mut guard = slot.borrow_mut();
        if guard.observer.is_none() {
            guard.observer = observer.take();
        }
    });
    observer
}

/// Terminal trailers must stay in the tracked call until preceding DATA
/// departs. This also keeps them replaceable before gRPC-Web encodes them.
pub(super) fn looking_ahead() -> bool {
    LOOKING_AHEAD.try_with(|_| ()).is_ok()
}

/// Records that an inner tracked call saw terminal trailers (or shutdown
/// termination) during a look-ahead poll, so the gate knows the producer did
/// not merely yield.
pub(super) fn note_held_end() {
    let _ = LOOKING_AHEAD.try_with(|saw_held_end| saw_held_end.set(true));
}

/// How a listener gates the responses it sends.
#[derive(Clone, Debug)]
pub(super) struct ReleaseGate {
    /// Whether the response travels on an HTTP/2 stream, whose end the gate
    /// releases only after a probe or within `ended_budget`.
    pub(super) probe_window: bool,
    pub(super) observer: GateObserver,
    /// Per-listener counter handle bound once at listener startup.
    pub(super) release_probes: metrics::Counter,
    /// Per-connection budget for releasing ended small responses without a
    /// [`Departure`] wait.
    pub(super) ended_budget: Arc<EndedStreamBudget>,
}

/// Lets a test see when a response starts waiting for h2 to encode its
/// probe. It does nothing outside tests.
#[derive(Clone, Debug, Default)]
pub(super) struct GateObserver {
    #[cfg(test)]
    departure_waits: Option<tokio::sync::watch::Sender<usize>>,
}

impl GateObserver {
    /// An observer and the count of departure waits it reports.
    #[cfg(test)]
    pub(super) fn new() -> (Self, tokio::sync::watch::Receiver<usize>) {
        let (departure_waits, count) = tokio::sync::watch::channel(0);
        (
            Self {
                departure_waits: Some(departure_waits),
            },
            count,
        )
    }

    #[cfg_attr(
        not(test),
        expect(clippy::unused_self, reason = "the observer reports only in tests")
    )]
    fn waiting_for_departure(&self) {
        #[cfg(test)]
        if let Some(departure_waits) = &self.departure_waits {
            departure_waits.send_modify(|waits| *waits += 1);
        }
    }
}

impl ReleaseGate {
    /// Gates `response` on the transport whose task is polling the caller,
    /// folding chunking, call-termination, and observer handles into a single
    /// unboxed [`ReleaseGatedBody`].
    pub(super) fn apply_with<B>(
        self,
        response: http::Response<B>,
        handoff: DeferredHandoff,
    ) -> http::Response<ReleaseGatedBody<B>>
    where
        B: http_body::Body<Data = Bytes, Error = Status> + Unpin,
    {
        let transport = TransportReset::current();
        let pieces = Pieces::for_response(&response);
        let DeferredHandoff {
            call,
            observer,
            chunk_in_gate,
        } = handoff;
        response.map(|body| {
            let source = call.map_or_else(
                || InnerSource::Body(body),
                |call| InnerSource::Call { call, ended: false },
            );
            let chunk_mode = if chunk_in_gate {
                ChunkMode::Inline(pieces)
            } else {
                ChunkMode::Passthrough
            };
            ReleaseGatedBody::new(source, self, transport, chunk_mode, observer)
        })
    }

    /// Gates `response` on the transport whose task is polling the caller.
    ///
    /// Outside a public listener's transport task there is nothing to reset,
    /// and the response is returned unchanged.
    #[cfg(test)]
    pub(super) fn apply(self, response: http::Response<Body>) -> http::Response<Body> {
        let Some(transport) = TransportReset::current() else {
            return response;
        };
        response.map(|inner| {
            Body::new(ReleaseGatedBody::new(
                InnerSource::Body(inner),
                self,
                Some(transport),
                ChunkMode::Passthrough,
                None,
            ))
        })
    }
}

enum InnerSource<B> {
    Body(B),
    Call {
        call: Arc<dyn CallBody>,
        ended: bool,
    },
}

/// Whether `ReleaseGatedBody` chunks oversized frames inline and whether the
/// current frame is the tail of a split chunk (which must remain probe-gated).
#[derive(Clone, Copy)]
enum ChunkMode {
    Passthrough,
    Inline(Pieces),
    InlineSplit(Pieces),
}

impl ChunkMode {
    const fn pieces(self) -> Option<Pieces> {
        match self {
            Self::Passthrough => None,
            Self::Inline(pieces) | Self::InlineSplit(pieces) => Some(pieces),
        }
    }

    const fn is_split(self) -> bool {
        matches!(self, Self::InlineSplit(_))
    }

    const fn mark_split(self) -> Self {
        match self {
            Self::Inline(pieces) | Self::InlineSplit(pieces) => Self::InlineSplit(pieces),
            Self::Passthrough => Self::Passthrough,
        }
    }

    const fn clear_split(self) -> Self {
        match self {
            Self::InlineSplit(pieces) | Self::Inline(pieces) => Self::Inline(pieces),
            Self::Passthrough => Self::Passthrough,
        }
    }
}

/// A response body that bounds stalled HTTP/2 ends.
///
/// Uses the per-connection ended-stream budget for small ended responses and
/// falls back to probe gating otherwise, while folding chunking, call
/// termination, and RPC observation inline on native HTTP/2 listeners.
pub(super) struct ReleaseGatedBody<B> {
    inner: InnerSource<B>,
    /// Remainder of a chunk larger than [`RESPONSE_PIECE_BYTES`] when
    /// `chunk_mode` is inline.
    unsent: Bytes,
    slice_unsent: bool,
    chunk_mode: ChunkMode,
    observer: Option<(ObservedRpc, MessageBoundaries)>,
    /// A data frame taken from `inner` that the transport has not taken.
    ahead: Option<Bytes>,
    /// The last byte of the data handed out, held back to probe the window.
    probe: Option<Bytes>,
    /// What follows the data the gate handed out last.
    next: Next,
    /// Whether the gate already waited one turn for the producer after the
    /// frame it holds in `ahead`.
    waited_for_producer: bool,
    gate: ReleaseGate,
    transport: Option<TransportReset>,
    /// Reports when h2 has encoded the probe last handed out.
    departure: Option<Arc<Departure>>,
    rpc_completion: Option<RpcCompletion>,
}

/// Whether h2 has let go of a probe.
///
/// h2 sends a stream's DATA in order and copies a frame this small into its
/// write buffer, dropping the frame as it does. Once the probe is dropped,
/// every byte queued ahead of it has been charged to the window and encoded,
/// so a later `SETTINGS` change cannot leave it queued. h2 also drops the
/// probe unsent when it resets the stream or the connection ends, and then
/// there is nothing left to wait for.
#[derive(Default)]
struct Departure {
    departed: AtomicBool,
    waker: AtomicWaker,
}

impl Departure {
    fn poll_departed(&self, cx: &Context<'_>) -> bool {
        if self.departed.load(Ordering::Acquire) {
            return true;
        }
        self.waker.register(cx.waker());
        self.departed.load(Ordering::Acquire)
    }
}

/// Maximum frame size sent whole as a single departure probe instead of
/// splitting off its final byte.
///
/// Matches HTTP/2's default 16 KiB `max_frame_size`. Small unary responses
/// (such as `GetTreeState`, `GetLatestTreeState`, `GetLatestBlock`, and
/// `GetLightdInfo`) and sparse `GetBlockRange` responses (~12 KiB) fit in a
/// single DATA frame instead of splitting off a trailing 1-byte probe, keeping
/// worst-case slow-client window shortfalls near 80 KiB (a 64 KiB queued piece
/// plus up to 16 KiB, rather than 128 KiB at a 64 KiB probe limit) and leaving
/// messages larger than 16 KiB on the split-probe path. h2 advances the `Bytes`
/// cursor without dropping [`ProbeChunk`] if the peer's window covers only part
/// of the chunk, and drops [`ProbeChunk`] once the entire frame is charged to
/// flow control and encoded.
const WHOLE_FRAME_PROBE_MAX_BYTES: usize = 16 * 1024;

/// A small data chunk handed out whole as its own departure probe.
struct ProbeChunk {
    chunk: Bytes,
    departure: Arc<Departure>,
}

impl AsRef<[u8]> for ProbeChunk {
    fn as_ref(&self) -> &[u8] {
        &self.chunk
    }
}

impl Drop for ProbeChunk {
    fn drop(&mut self) {
        self.departure.departed.store(true, Ordering::Release);
        self.departure.waker.wake();
    }
}

/// An ended small data chunk whose bytes are reserved against the
/// connection's [`EndedStreamBudget`] until h2 encodes or drops it.
///
/// Also retains any [`RangePermit`] so a client with a tiny flow-control
/// window cannot bypass per-client range quotas before h2 encodes the bytes.
struct BudgetedChunk {
    chunk: Bytes,
    _reservation: BudgetReservation,
    _range_permit: Option<RangePermit>,
}

impl AsRef<[u8]> for BudgetedChunk {
    fn as_ref(&self) -> &[u8] {
        &self.chunk
    }
}

/// The one byte of a probe, which reports when h2 drops it.
struct ProbeByte {
    byte: [u8; 1],
    departure: Arc<Departure>,
}

impl AsRef<[u8]> for ProbeByte {
    fn as_ref(&self) -> &[u8] {
        &self.byte
    }
}

impl Drop for ProbeByte {
    fn drop(&mut self) {
        self.departure.departed.store(true, Ordering::Release);
        self.departure.waker.wake();
    }
}

enum Next {
    /// The gate polls `inner` when it needs a frame.
    Unknown,
    /// `inner` had nothing ready, so the gate polls it again after the probe.
    Paused,
    /// `inner` ended with these trailers, or with none.
    End(Option<http::HeaderMap>),
    /// `inner` failed after the data the gate handed out last.
    Failed(Status),
    /// The gate released the end.
    Released,
}

/// What `inner` produced when the gate polled it.
enum Polled {
    Data(Bytes),
    End(Option<http::HeaderMap>),
    Failed(Status),
}

impl<B> ReleaseGatedBody<B>
where
    B: http_body::Body<Data = Bytes, Error = Status> + Unpin,
{
    fn new(
        inner: InnerSource<B>,
        gate: ReleaseGate,
        transport: Option<TransportReset>,
        chunk_mode: ChunkMode,
        observer: Option<ObservedRpc>,
    ) -> Self {
        let observer = observer.map(|rpc| (rpc, MessageBoundaries::default()));
        Self {
            inner,
            unsent: Bytes::new(),
            slice_unsent: false,
            chunk_mode,
            observer,
            ahead: None,
            probe: None,
            next: Next::Unknown,
            waited_for_producer: false,
            gate,
            transport,
            departure: None,
            rpc_completion: None,
        }
    }

    fn take_chunk(&mut self, chunk: Bytes) {
        self.slice_unsent = self.chunk_mode.pieces() == Some(Pieces::Sliced)
            && chunk.len() <= BoundedChunkRetention::MAX_ALLOCATION_BYTES;
        self.chunk_mode = self.chunk_mode.mark_split();
        self.unsent = chunk;
    }

    fn hand_out_piece(&mut self) -> Bytes {
        let piece_len = self.unsent.len().min(RESPONSE_PIECE_BYTES);
        if self.slice_unsent {
            return self.unsent.split_to(piece_len);
        }
        let piece = Bytes::copy_from_slice(self.unsent.get(..piece_len).unwrap_or_default());
        self.unsent.advance(piece_len);
        if self.unsent.is_empty() {
            self.unsent = Bytes::new();
        }
        piece
    }

    /// The next non-empty data chunk, or the end, of `inner`.
    fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<Polled> {
        loop {
            let next_frame = match &mut self.inner {
                InnerSource::Body(body) => ready!(Pin::new(body).poll_frame(cx)),
                InnerSource::Call { call, .. } => {
                    if let Some((rpc, _)) = &self.observer
                        && let Some(span) = rpc.span()
                    {
                        ready!(span.in_scope(|| call.poll_frame(cx)))
                    } else {
                        ready!(call.poll_frame(cx))
                    }
                }
            };
            if let Some((rpc, boundaries)) = &mut self.observer
                && rpc.observe_ready_frame(boundaries, next_frame.as_ref())
                && let Some((finished_rpc, _)) = self.observer.take()
            {
                finished_rpc.finish_from_frame(next_frame.as_ref());
            }
            let polled = match next_frame {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(chunk) if chunk.is_empty() => continue,
                    Ok(chunk) => Polled::Data(chunk),
                    Err(frame) => {
                        if let InnerSource::Call { ended, .. } = &mut self.inner {
                            *ended = true;
                        }
                        Polled::End(frame.into_trailers().ok())
                    }
                },
                Some(Err(status)) => {
                    if let InnerSource::Call { ended, .. } = &mut self.inner {
                        *ended = true;
                    }
                    Polled::Failed(status)
                }
                None => {
                    if let InnerSource::Call { ended, .. } = &mut self.inner {
                        *ended = true;
                    }
                    Polled::End(None)
                }
            };
            return Poll::Ready(polled);
        }
    }

    /// Hands `chunk` to the transport, which times how long it holds it.
    fn hand_out(&mut self, chunk: Bytes) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.waited_for_producer = false;
        if let Some(transport) = &self.transport {
            transport.took_piece();
        }
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    /// Wraps a small chunk whole as a single departure probe without splitting
    /// off its last byte.
    fn probe_whole_chunk(&mut self, chunk: Bytes) -> Bytes {
        self.gate.release_probes.increment(1);
        let departure = Arc::new(Departure::default());
        let probed = Bytes::from_owner(ProbeChunk {
            chunk,
            departure: Arc::clone(&departure),
        });
        self.departure = Some(departure);
        probed
    }

    /// Attempts to release an ended small chunk under the connection's
    /// ended-stream budget without waiting for a [`Departure`] probe.
    fn try_budget_ended_chunk(&mut self, chunk: &Bytes) -> Option<Bytes> {
        if chunk.len() > WHOLE_FRAME_PROBE_MAX_BYTES {
            return None;
        }
        let reservation = self.gate.ended_budget.try_reserve(chunk.len())?;
        let range_permit = self
            .observer
            .as_mut()
            .and_then(|(rpc, _)| rpc.take_range_permit());
        Some(Bytes::from_owner(BudgetedChunk {
            chunk: chunk.clone(),
            _reservation: reservation,
            _range_permit: range_permit,
        }))
    }

    /// Splits off the last byte of `chunk` as the probe and returns the rest,
    /// which is empty for a one-byte chunk.
    fn hold_back_probe(&mut self, mut chunk: Bytes) -> Bytes {
        self.gate.release_probes.increment(1);
        let last = chunk.len().saturating_sub(1);
        // Its own allocation, so the probe pins none of the bytes before it,
        // and its drop shows when h2 has encoded it.
        let departure = Arc::new(Departure::default());
        self.probe = Some(Bytes::from_owner(ProbeByte {
            byte: [chunk.get(last).copied().unwrap_or_default()],
            departure: Arc::clone(&departure),
        }));
        self.departure = Some(departure);
        chunk.truncate(last);
        chunk
    }

    fn hand_out_ended_or_probed(
        &mut self,
        current: Bytes,
        ended_stream: bool,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if ended_stream
            && !self.chunk_mode.is_split()
            && let Some(budgeted) = self.try_budget_ended_chunk(&current)
        {
            return self.hand_out(budgeted);
        }
        self.chunk_mode = self.chunk_mode.clear_split();
        if current.len() <= WHOLE_FRAME_PROBE_MAX_BYTES {
            let probed = self.probe_whole_chunk(current);
            return self.hand_out(probed);
        }
        let rest = self.hold_back_probe(current);
        match self.probe.take() {
            Some(probe) if rest.is_empty() => self.hand_out(probe),
            probe => {
                self.probe = probe;
                self.hand_out(rest)
            }
        }
    }

    fn poll_window_gated(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if let Some(probe) = self.probe.take() {
            return self.hand_out(probe);
        }
        match mem::replace(&mut self.next, Next::Unknown) {
            Next::End(trailers) => return self.release(trailers),
            Next::Released => return self.release(None),
            Next::Failed(status) => return Poll::Ready(Some(Err(status))),
            Next::Unknown | Next::Paused => {}
        }
        let inline_chunking = self.chunk_mode.pieces().is_some();
        let current = match self.ahead.take() {
            Some(current) => current,
            None if !self.unsent.is_empty() => self.hand_out_piece(),
            None => match ready!(self.poll_inner(cx)) {
                Polled::Data(chunk) if inline_chunking && chunk.len() > RESPONSE_PIECE_BYTES => {
                    self.take_chunk(chunk);
                    self.hand_out_piece()
                }
                Polled::Data(chunk) => {
                    self.chunk_mode = self.chunk_mode.clear_split();
                    chunk
                }
                Polled::End(trailers) => return self.release(trailers),
                Polled::Failed(status) => return Poll::Ready(Some(Err(status))),
            },
        };
        if !self.unsent.is_empty() {
            return self.hand_out(current);
        }
        let (lookahead, saw_held_end) = LOOKING_AHEAD.sync_scope(Cell::new(false), || {
            let outcome = self.poll_inner(cx);
            (outcome, LOOKING_AHEAD.with(Cell::get))
        });
        let ended_stream = match lookahead {
            Poll::Ready(Polled::Data(next)) => {
                if inline_chunking && next.len() > RESPONSE_PIECE_BYTES {
                    self.take_chunk(next);
                } else {
                    self.ahead = Some(next);
                }
                return self.hand_out(current);
            }
            Poll::Ready(Polled::End(trailers)) => {
                self.next = Next::End(trailers);
                true
            }
            Poll::Ready(Polled::Failed(status)) => {
                self.next = Next::Failed(status);
                return self.hand_out(current);
            }
            Poll::Pending if saw_held_end => {
                self.next = Next::Paused;
                true
            }
            Poll::Pending if !self.waited_for_producer => {
                self.waited_for_producer = true;
                self.ahead = Some(current);
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Pending => {
                self.next = Next::Paused;
                false
            }
        };
        self.hand_out_ended_or_probed(current, ended_stream)
    }

    fn release(
        &mut self,
        trailers: Option<http::HeaderMap>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.next = Next::Released;
        Poll::Ready(trailers.map(|trailers| Ok(Frame::trailers(trailers))))
    }

    fn poll_passed_through(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if !self.unsent.is_empty() {
            let piece = self.hand_out_piece();
            if let Some(transport) = &self.transport {
                transport.took_piece();
            }
            return Poll::Ready(Some(Ok(Frame::data(piece))));
        }
        let next_frame = match &mut self.inner {
            InnerSource::Body(body) => ready!(Pin::new(body).poll_frame(cx)),
            InnerSource::Call { call, ended } => {
                let polled = if let Some((rpc, _)) = &self.observer
                    && let Some(span) = rpc.span()
                {
                    ready!(span.in_scope(|| call.poll_frame(cx)))
                } else {
                    ready!(call.poll_frame(cx))
                };
                if matches!(&polled, Some(Ok(frame)) if frame.is_trailers())
                    || matches!(&polled, Some(Err(_)) | None)
                {
                    *ended = true;
                }
                polled
            }
        };
        if let Some((rpc, boundaries)) = &mut self.observer
            && rpc.observe_ready_frame(boundaries, next_frame.as_ref())
            && let Some((finished_rpc, _)) = self.observer.take()
        {
            finished_rpc.finish_from_frame(next_frame.as_ref());
        }
        let Some(Ok(frame)) = next_frame else {
            return Poll::Ready(next_frame);
        };
        match frame.into_data() {
            Ok(chunk) if chunk.is_empty() => Poll::Ready(Some(Ok(Frame::data(chunk)))),
            Ok(chunk)
                if self.chunk_mode.pieces().is_some() && chunk.len() > RESPONSE_PIECE_BYTES =>
            {
                self.take_chunk(chunk);
                let piece = self.hand_out_piece();
                if let Some(transport) = &self.transport {
                    transport.took_piece();
                }
                Poll::Ready(Some(Ok(Frame::data(piece))))
            }
            Ok(chunk) => {
                if let Some(transport) = &self.transport {
                    transport.took_piece();
                }
                Poll::Ready(Some(Ok(Frame::data(chunk))))
            }
            Err(frame) => Poll::Ready(Some(Ok(frame))),
        }
    }
}

impl<B> http_body::Body for ReleaseGatedBody<B>
where
    B: http_body::Body<Data = Bytes, Error = Status> + Unpin,
{
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        // Until h2 has encoded the probe, the transport still holds it, so
        // its stall timer keeps running.
        if this.probe.is_none()
            && let Some(departure) = &this.departure
        {
            if !departure.poll_departed(cx) {
                this.gate.observer.waiting_for_departure();
                return Poll::Pending;
            }
            this.departure = None;
        }
        if let Some(transport) = &this.transport {
            transport.asked_for_next();
        }
        if this.gate.probe_window {
            let held = this.rpc_completion.take();
            let (frame, completion) = RpcCompletion::capture(held, || this.poll_window_gated(cx));
            this.rpc_completion = completion;
            let ended = match &frame {
                Poll::Pending => false,
                Poll::Ready(Some(Ok(frame))) => frame.is_trailers(),
                Poll::Ready(None | Some(Err(_))) => true,
            };
            if ended && let Some(completion) = this.rpc_completion.take() {
                completion.release();
            }
            frame
        } else {
            this.poll_passed_through(cx)
        }
    }

    fn is_end_stream(&self) -> bool {
        let inner_ended = || match &self.inner {
            InnerSource::Body(body) => body.is_end_stream(),
            InnerSource::Call { call, .. } => call.is_end_stream(),
        };
        if !self.gate.probe_window {
            return self.unsent.is_empty() && inner_ended();
        }
        match self.next {
            Next::Released => true,
            Next::End(_) | Next::Paused | Next::Failed(_) => false,
            Next::Unknown => {
                self.unsent.is_empty()
                    && self.probe.is_none()
                    && self.ahead.is_none()
                    && inner_ended()
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self.next {
            Next::Unknown
                if self.unsent.is_empty() && self.probe.is_none() && self.ahead.is_none() =>
            {
                match &self.inner {
                    InnerSource::Body(body) => body.size_hint(),
                    InnerSource::Call { call, .. } => call.size_hint(),
                }
            }
            Next::Unknown | Next::Paused | Next::End(_) | Next::Failed(_) | Next::Released => {
                SizeHint::default()
            }
        }
    }
}

impl<B> Drop for ReleaseGatedBody<B> {
    /// hyper drops an HTTP/1.1 body as soon as it reports its end, without
    /// asking for another frame, and the connection then carries the next
    /// response. Its last piece no longer belongs to this response.
    fn drop(&mut self) {
        if let InnerSource::Call { call, ended: false } = &self.inner {
            call.release();
        }
        if let Some(transport) = &self.transport {
            transport.asked_for_next();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use http_body::Body as _;
    use http_body_util::{BodyExt as _, StreamBody};
    use tonic::Code;

    use super::*;
    use crate::public_grpc_server::stream_reset::resettable;

    #[tokio::test]
    async fn data_produced_before_an_error_goes_out_before_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let inner = Body::new(StreamBody::new(tokio_stream::iter([
            Ok(Frame::data(Bytes::from_static(b"message"))),
            Err(Status::internal("the producer failed")),
        ])));
        let frames = resettable(
            async move {
                let mut body = ReleaseGate {
                    probe_window: true,
                    observer: GateObserver::default(),
                    release_probes: metrics::Counter::noop(),
                    ended_budget: Arc::new(EndedStreamBudget::new(0)),
                }
                .apply(http::Response::new(inner))
                .into_body();
                let first = body.frame().await;
                let second = body.frame().await;
                (first, second)
            },
            Duration::from_secs(60),
        )
        .await
        .ok_or("the transport was reset")?;
        let data = frames
            .0
            .ok_or("the body ended at once")??
            .into_data()
            .map_err(|_| "the first frame carried no data")?;
        assert_eq!(data, Bytes::from_static(b"message"));
        let error = frames.1.ok_or("the body ended without its error")?.err();
        assert_eq!(error.map(|status| status.code()), Some(Code::Internal));
        Ok(())
    }

    #[tokio::test]
    async fn held_terminal_trailers_probe_without_producer_yield_reschedule()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct HeldTrailersBody {
            payload: Option<Bytes>,
            trailers: Option<http::HeaderMap>,
            polls: Arc<AtomicUsize>,
        }

        impl http_body::Body for HeldTrailersBody {
            type Data = Bytes;
            type Error = Status;

            fn poll_frame(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
                let this = self.get_mut();
                this.polls.fetch_add(1, Ordering::Relaxed);
                if let Some(payload) = this.payload.take() {
                    return Poll::Ready(Some(Ok(Frame::data(payload))));
                }
                if looking_ahead() {
                    note_held_end();
                    return Poll::Pending;
                }
                Poll::Ready(this.trailers.take().map(|t| Ok(Frame::trailers(t))))
            }
        }

        let payload = Bytes::from(vec![0xAB_u8; 1_653]);
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        let inner_polls = Arc::new(AtomicUsize::new(0));
        let inner = Body::new(HeldTrailersBody {
            payload: Some(payload.clone()),
            trailers: Some(trailers),
            polls: Arc::clone(&inner_polls),
        });
        let (data_lengths, trailer_count, outer_polls) = resettable(
            async move {
                let mut body = ReleaseGate {
                    probe_window: true,
                    observer: GateObserver::default(),
                    release_probes: metrics::Counter::noop(),
                    ended_budget: Arc::new(EndedStreamBudget::new(0)),
                }
                .apply(http::Response::new(inner))
                .into_body();
                let mut data_lengths = Vec::new();
                let mut trailer_count = 0_usize;
                let mut outer_polls = 0_usize;
                let waker = futures_util::task::noop_waker();
                let mut cx = Context::from_waker(&waker);
                loop {
                    outer_polls += 1;
                    match Pin::new(&mut body).poll_frame(&mut cx) {
                        Poll::Ready(Some(Ok(frame))) => {
                            if let Some(chunk) = frame.data_ref() {
                                data_lengths.push(chunk.len());
                            } else if frame.is_trailers() {
                                trailer_count += 1;
                            }
                            drop(frame);
                        }
                        Poll::Ready(Some(Err(_))) => return Err("unexpected error frame"),
                        Poll::Ready(None) => break,
                        Poll::Pending => return Err("unexpected pending poll on held trailers"),
                    }
                }
                Ok((data_lengths, trailer_count, outer_polls))
            },
            Duration::from_secs(60),
        )
        .await
        .ok_or("the transport was reset")??;
        assert_eq!(data_lengths, vec![payload.len()]);
        assert_eq!(trailer_count, 1);
        assert_eq!(
            outer_polls, 3,
            "expected whole-frame probed DATA(len), trailers, None without Pending reschedule"
        );
        assert_eq!(inner_polls.load(Ordering::Relaxed), 3);
        Ok(())
    }

    #[tokio::test]
    async fn whole_frame_probe_boundary_is_16_kib() -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::AtomicU64;

        struct CountingCounter(AtomicU64);

        impl metrics::CounterFn for CountingCounter {
            fn increment(&self, value: u64) {
                self.0.fetch_add(value, Ordering::Relaxed);
            }

            fn absolute(&self, value: u64) {
                self.0.store(value, Ordering::Relaxed);
            }
        }

        async fn collect_lengths(
            len: usize,
        ) -> Result<(Vec<usize>, u64), Box<dyn std::error::Error>> {
            let counter_handle = Arc::new(CountingCounter(AtomicU64::new(0)));
            let counter_fn =
                Arc::clone(&counter_handle) as Arc<dyn metrics::CounterFn + Send + Sync>;
            let counter = metrics::Counter::from_arc(counter_fn);
            let inner = Body::new(StreamBody::new(tokio_stream::once(Ok::<_, Status>(
                Frame::data(Bytes::from(vec![0x5A_u8; len])),
            ))));
            let lengths = resettable(
                async move {
                    let mut body = ReleaseGate {
                        probe_window: true,
                        observer: GateObserver::default(),
                        release_probes: counter,
                        ended_budget: Arc::new(EndedStreamBudget::new(0)),
                    }
                    .apply(http::Response::new(inner))
                    .into_body();
                    let mut lengths = Vec::new();
                    while let Some(frame) = body.frame().await {
                        if let Ok(chunk) = frame?.into_data() {
                            lengths.push(chunk.len());
                        }
                    }
                    Ok::<_, Status>(lengths)
                },
                Duration::from_secs(60),
            )
            .await
            .ok_or("the transport was reset")??;
            Ok((lengths, counter_handle.0.load(Ordering::Relaxed)))
        }

        let (at_limit, at_limit_probes) = collect_lengths(WHOLE_FRAME_PROBE_MAX_BYTES).await?;
        assert_eq!(at_limit, vec![16 * 1024]);
        assert_eq!(at_limit_probes, 1);

        let (over_limit, over_limit_probes) =
            collect_lengths(WHOLE_FRAME_PROBE_MAX_BYTES + 1).await?;
        assert_eq!(over_limit, vec![16 * 1024, 1]);
        assert_eq!(over_limit_probes, 1);
        Ok(())
    }

    #[test]
    fn ended_stream_budget_enforces_cap_and_releases_on_drop()
    -> Result<(), Box<dyn std::error::Error>> {
        let budget = Arc::new(EndedStreamBudget::new(DEFAULT_ENDED_STREAM_BUDGET_BYTES));
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(
                budget
                    .try_reserve(16 * 1024)
                    .ok_or("expected reservation within 64 KiB budget")?,
            );
        }
        assert_eq!(budget.in_flight_bytes(), DEFAULT_ENDED_STREAM_BUDGET_BYTES);
        assert!(
            budget.try_reserve(1).is_none(),
            "reservation exceeding budget must fall back"
        );
        held.pop();
        assert_eq!(
            budget.in_flight_bytes(),
            DEFAULT_ENDED_STREAM_BUDGET_BYTES - 16 * 1024
        );
        let refilled = budget
            .try_reserve(16 * 1024)
            .ok_or("expected released capacity to be reusable")?;
        drop((held, refilled));
        assert_eq!(budget.in_flight_bytes(), 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn ended_stream_stall_watch_fires_despite_healthy_sibling_reservations()
    -> Result<(), Box<dyn std::error::Error>> {
        let timeout = Duration::from_secs(1);
        let budget = Arc::new(EndedStreamBudget::new(DEFAULT_ENDED_STREAM_BUDGET_BYTES));
        let stalled_reservation = budget
            .try_reserve(1_024)
            .ok_or("expected stalled reservation")?;
        let mut watch = EndedStreamStallWatch::new(timeout);
        let started = tokio::time::Instant::now();

        let stalled = std::future::poll_fn(|cx| {
            if watch.poll_stalled(&budget, cx) {
                Poll::Ready(true)
            } else {
                Poll::Pending
            }
        });
        tokio::pin!(stalled);

        // First poll seals epoch 0 containing the stalled reservation.
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(stalled.as_mut().poll(&mut cx).is_pending());

        // Healthy sibling streams churn in epoch 1 within the deadline.
        for _ in 0..5 {
            tokio::time::sleep(timeout / 6).await;
            let sibling = budget
                .try_reserve(512)
                .ok_or("expected sibling reservation in active epoch")?;
            drop(sibling);
        }

        // The stalled reservation in the sealed epoch still fires at `timeout`.
        assert!(stalled.await);
        assert_eq!(started.elapsed(), timeout);
        drop(stalled_reservation);
        assert_eq!(budget.in_flight_bytes(), 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn ended_stream_stall_watch_tracks_first_reservation_per_epoch()
    -> Result<(), Box<dyn std::error::Error>> {
        let timeout = Duration::from_secs(1);
        let budget = Arc::new(EndedStreamBudget::new(DEFAULT_ENDED_STREAM_BUDGET_BYTES));
        let mut watch = EndedStreamStallWatch::new(timeout);
        let started = tokio::time::Instant::now();

        let stalled = std::future::poll_fn(|cx| {
            if watch.poll_stalled(&budget, cx) {
                Poll::Ready(true)
            } else {
                Poll::Pending
            }
        });
        tokio::pin!(stalled);

        // Epoch 0 receives a reservation at t = 0 and is sealed on the first poll.
        let epoch0 = budget
            .try_reserve(1_024)
            .ok_or("expected epoch-0 reservation")?;
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(stalled.as_mut().poll(&mut cx).is_pending());

        // Epoch 1 receives its first reservation shortly after epoch 0 seals.
        let epoch1_offset = Duration::from_millis(100);
        tokio::time::sleep(epoch1_offset).await;
        let epoch1 = budget
            .try_reserve(1_024)
            .ok_or("expected epoch-1 reservation")?;

        // Epoch 0 drains just before its own timeout expires.
        let before_timeout = timeout
            .saturating_sub(epoch1_offset)
            .saturating_sub(Duration::from_millis(10));
        tokio::time::sleep(before_timeout).await;
        drop(epoch0);

        // Epoch 1 must trip at 1x timeout from its own first reservation, not
        // 1x timeout from when epoch 0 drained (which would be ~2x).
        assert!(stalled.await);
        assert_eq!(started.elapsed(), epoch1_offset + timeout);
        drop(epoch1);
        assert_eq!(budget.in_flight_bytes(), 0);
        Ok(())
    }
}
