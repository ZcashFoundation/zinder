//! [`MempoolSource`] fake for ingest and source layer tests.
//!
//! `MockMempoolSource` records how many times a consumer opens its event
//! stream and forwards scripted events into the most recently opened
//! stream. The mock exposes a control handle ([`MockMempoolSourceControl`])
//! that tests use to push lifecycle and generation-control
//! [`MempoolSourceEvent`] values, push [`SourceError`] errors, close the
//! stream, and refuse new streams as a node that is down does.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, Ordering},
};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use zinder_core::{BlockHash, BlockHeight, BlockId, MempoolEvictionReason, TransactionId};
use zinder_source::{
    MempoolSource, MempoolSourceBackend, MempoolSourceCapabilities, MempoolSourceEntry,
    MempoolSourceEvent, MempoolSourceEventStream, SourceError,
};

/// A [`MempoolSource`] fake driven by a [`MockMempoolSourceControl`].
#[derive(Clone, Debug)]
pub struct MockMempoolSource {
    capabilities: MempoolSourceCapabilities,
    inner: Arc<MockMempoolSourceInner>,
}

#[derive(Debug)]
struct MockMempoolSourceInner {
    pending_sender: Mutex<Option<mpsc::UnboundedSender<Result<MempoolSourceEvent, SourceError>>>>,
    open_count: AtomicU32,
    node_unavailable: AtomicBool,
    refused_count: AtomicU32,
}

/// Control handle used by tests to push events into the most recently
/// opened [`MockMempoolSource`] stream.
#[derive(Clone, Debug)]
pub struct MockMempoolSourceControl {
    inner: Arc<MockMempoolSourceInner>,
}

/// Error returned when the test tries to push an event before the system
/// under test has opened a stream, or after the stream has been closed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("mock mempool source has no open event stream")]
pub struct MockMempoolSourceClosed;

impl MockMempoolSource {
    /// Creates a streaming-backend mock, returning the control handle.
    #[must_use]
    pub fn streaming() -> (Self, MockMempoolSourceControl) {
        Self::with_capabilities(MempoolSourceCapabilities::streaming())
    }

    /// Creates a polling-backend mock, returning the control handle.
    #[must_use]
    pub fn polling() -> (Self, MockMempoolSourceControl) {
        Self::with_capabilities(MempoolSourceCapabilities::polling())
    }

    fn with_capabilities(
        capabilities: MempoolSourceCapabilities,
    ) -> (Self, MockMempoolSourceControl) {
        let inner = Arc::new(MockMempoolSourceInner {
            pending_sender: Mutex::new(None),
            open_count: AtomicU32::new(0),
            node_unavailable: AtomicBool::new(false),
            refused_count: AtomicU32::new(0),
        });
        let mock = Self {
            capabilities,
            inner: Arc::clone(&inner),
        };
        let control = MockMempoolSourceControl { inner };
        (mock, control)
    }
}

impl MockMempoolSourceControl {
    /// Pushes a hydrated `Added` event into the open stream.
    pub fn push_added(&self, entry: MempoolSourceEntry) -> Result<(), MockMempoolSourceClosed> {
        self.push_result(Ok(MempoolSourceEvent::Added(entry)))
    }

    /// Marks the currently scripted source generation as fully hydrated.
    ///
    /// The marker is a source-control event. It is intentionally distinct
    /// from `Added`, `Invalidated`, and `Mined` so tests can prove that
    /// consumers do not append it to durable mempool lifecycle history.
    pub fn complete_initial_snapshot(
        &self,
        source_tip: BlockId,
    ) -> Result<(), MockMempoolSourceClosed> {
        self.push_result(Ok(MempoolSourceEvent::InitialSnapshotComplete {
            source_tip,
        }))
    }

    /// Ends the provisional or certified generation because its source tip
    /// changed.
    pub fn change_source_tip(
        &self,
        generation_source_tip: BlockId,
        observed_source_tip: BlockId,
    ) -> Result<(), MockMempoolSourceClosed> {
        self.push_result(Ok(MempoolSourceEvent::SourceTipChanged {
            generation_source_tip,
            observed_source_tip,
        }))
    }

    /// Pushes an `Invalidated` event into the open stream.
    pub fn push_invalidated(
        &self,
        transaction_id: TransactionId,
        reason: MempoolEvictionReason,
    ) -> Result<(), MockMempoolSourceClosed> {
        self.push_result(Ok(MempoolSourceEvent::Invalidated {
            transaction_id,
            reason,
        }))
    }

    /// Pushes a `Mined` event into the open stream.
    pub fn push_mined(
        &self,
        transaction_id: TransactionId,
        mined_height: BlockHeight,
        block_hash: BlockHash,
    ) -> Result<(), MockMempoolSourceClosed> {
        self.push_result(Ok(MempoolSourceEvent::Mined {
            transaction_id,
            mined_height,
            block_hash,
        }))
    }

    /// Pushes a [`SourceError`] item into the open stream.
    pub fn push_error(&self, error: SourceError) -> Result<(), MockMempoolSourceClosed> {
        self.push_result(Err(error))
    }

    /// Closes the currently open stream by dropping the sender.
    pub fn close_stream(&self) {
        *self.inner.pending_sender.lock() = None;
    }

    /// Returns the number of times the system under test has opened a
    /// fresh event stream.
    #[must_use]
    pub fn open_count(&self) -> u32 {
        self.inner.open_count.load(Ordering::SeqCst)
    }

    /// While `unavailable` is true, refuses every new event stream with
    /// [`SourceError::NodeUnavailable`], as a source whose node is down does.
    ///
    /// An open stream is unaffected; close it with [`Self::close_stream`].
    pub fn set_node_unavailable(&self, unavailable: bool) {
        self.inner
            .node_unavailable
            .store(unavailable, Ordering::SeqCst);
    }

    /// Returns the number of event streams refused while the node was
    /// unavailable.
    #[must_use]
    pub fn refused_count(&self) -> u32 {
        self.inner.refused_count.load(Ordering::SeqCst)
    }

    fn push_result(
        &self,
        outcome: Result<MempoolSourceEvent, SourceError>,
    ) -> Result<(), MockMempoolSourceClosed> {
        let active_sender = self
            .inner
            .pending_sender
            .lock()
            .as_ref()
            .cloned()
            .ok_or(MockMempoolSourceClosed)?;
        active_sender
            .send(outcome)
            .map_err(|_| MockMempoolSourceClosed)
    }
}

#[async_trait]
impl MempoolSource for MockMempoolSource {
    fn capabilities(&self) -> MempoolSourceCapabilities {
        self.capabilities
    }

    async fn events(&self) -> Result<MempoolSourceEventStream, SourceError> {
        if self.inner.node_unavailable.load(Ordering::SeqCst) {
            self.inner.refused_count.fetch_add(1, Ordering::SeqCst);
            return Err(SourceError::NodeUnavailable {
                reason: "mock mempool source node is unavailable".to_owned(),
            });
        }
        #[allow(
            clippy::disallowed_methods,
            reason = "test fixture injects synthetic mempool events synchronously without async backpressure"
        )]
        let (event_sender, event_receiver) = mpsc::unbounded_channel();
        *self.inner.pending_sender.lock() = Some(event_sender);
        self.inner.open_count.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(UnboundedReceiverStream::new(event_receiver)))
    }
}

impl MockMempoolSource {
    /// Returns the configured backend kind.
    #[must_use]
    pub const fn backend(&self) -> MempoolSourceBackend {
        self.capabilities.backend
    }
}

#[cfg(test)]
mod tests {
    use super::{MockMempoolSource, MockMempoolSourceClosed};
    use std::error::Error;
    use tokio_stream::StreamExt;
    use zinder_core::{
        AuthDigest, BlockHash, BlockHeight, BlockId, MempoolEvictionReason, RawTransactionBytes,
        TransactionId, UnixTimestampMillis,
    };
    use zinder_source::{
        MempoolSource, MempoolSourceBackend, MempoolSourceEntry, MempoolSourceEvent,
    };

    fn sample_entry(transaction_id_byte: u8) -> MempoolSourceEntry {
        MempoolSourceEntry {
            transaction_id: TransactionId::from_bytes([transaction_id_byte; 32]),
            auth_digest: Some(AuthDigest::from_bytes([transaction_id_byte; 32])),
            raw_transaction_bytes: RawTransactionBytes::new(vec![transaction_id_byte; 16]),
            observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn streaming_mock_yields_pushed_events() -> Result<(), Box<dyn Error>> {
        let (mock, control) = MockMempoolSource::streaming();
        assert_eq!(mock.backend(), MempoolSourceBackend::Streaming);
        let mut stream = mock.events().await?;

        control.push_added(sample_entry(0x10))?;
        control.complete_initial_snapshot(BlockId::new(
            BlockHeight::new(100),
            BlockHash::from_bytes([0x10; 32]),
        ))?;
        control.push_mined(
            TransactionId::from_bytes([0x11; 32]),
            BlockHeight::new(101),
            BlockHash::from_bytes([0x11; 32]),
        )?;
        control.close_stream();

        let first_event = stream.next().await.ok_or("expected first event")??;
        assert!(matches!(first_event, MempoolSourceEvent::Added(_)));

        let second_event = stream.next().await.ok_or("expected second event")??;
        assert!(matches!(
            second_event,
            MempoolSourceEvent::InitialSnapshotComplete { .. }
        ));

        let third_event = stream.next().await.ok_or("expected third event")??;
        assert!(matches!(third_event, MempoolSourceEvent::Mined { .. }));

        let after_close = stream.next().await;
        assert!(after_close.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pushing_before_open_returns_closed() {
        let (_mock, control) = MockMempoolSource::streaming();
        let outcome = control.push_invalidated(
            TransactionId::from_bytes([0x20; 32]),
            MempoolEvictionReason::Conflict,
        );
        assert_eq!(outcome, Err(MockMempoolSourceClosed));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn control_pushes_source_tip_change_marker() -> Result<(), Box<dyn Error>> {
        let (mock, control) = MockMempoolSource::streaming();
        let mut stream = mock.events().await?;
        let generation_source_tip =
            BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([0x10; 32]));
        let observed_source_tip =
            BlockId::new(BlockHeight::new(101), BlockHash::from_bytes([0x11; 32]));

        control.change_source_tip(generation_source_tip, observed_source_tip)?;

        assert!(matches!(
            stream.next().await,
            Some(Ok(MempoolSourceEvent::SourceTipChanged {
                generation_source_tip: event_generation_tip,
                observed_source_tip: event_observed_tip,
            })) if event_generation_tip == generation_source_tip
                && event_observed_tip == observed_source_tip
        ));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn open_count_increments_per_events_call() -> Result<(), Box<dyn Error>> {
        let (mock, control) = MockMempoolSource::polling();
        let _first = mock.events().await?;
        let _second = mock.events().await?;
        assert_eq!(control.open_count(), 2);
        Ok(())
    }
}
