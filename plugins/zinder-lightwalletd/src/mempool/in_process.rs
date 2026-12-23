//! In-process [`MempoolSurface`] backed directly by the host's live mempool
//! owner without loopback `IngestControl` gRPC traffic.

use std::sync::Arc;

use async_trait::async_trait;
use zinder_core::{ChainEpochId, MempoolEntry, TransactionId};
use zinder_store::{EventStreamStartPosition, MempoolEventEnvelope, StreamCursorTokenV1};

use super::surface::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup,
};

/// Minimal host-implemented backend bridged to `zinder-ingest`'s live mempool
/// owner so `zinder-lightwalletd` avoids depending on `zinder-ingest`.
#[async_trait]
pub trait InProcessMempoolBackend: Send + Sync + 'static {
    /// Reads one snapshot page certified at the canonical writer's current tip.
    async fn snapshot_page_at_canonical_tip(
        &self,
        max_entries: u32,
        from_cursor: Vec<u8>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError>;

    /// Looks up `transaction_id` in the live mempool certified at the canonical
    /// writer's current tip.
    async fn transaction_at_canonical_tip(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError>;

    /// Resolves a mempool event stream start position.
    async fn resolve_event_start(
        &self,
        start: EventStreamStartPosition,
    ) -> Result<Vec<MempoolEventEnvelope>, MempoolSurfaceError>;

    /// Reads the next retained mempool event page after `after_cursor`.
    async fn event_page(
        &self,
        after_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<Vec<MempoolEventEnvelope>, MempoolSurfaceError>;

    /// Resolves the event sequence encoded by `cursor` so an empty initial
    /// catch-up page parks on the live head instead of spinning from `0`.
    async fn resolve_cursor_sequence(
        &self,
        _cursor: &StreamCursorTokenV1,
    ) -> Result<u64, MempoolSurfaceError> {
        Ok(0)
    }

    /// Waits until an event arrives after `after_sequence`, or returns an
    /// error if the mempool owner withdraws or closes.
    async fn wait_for_event_or_withdrawal(
        &self,
        after_sequence: u64,
    ) -> Result<(), MempoolSurfaceError>;
}

/// [`MempoolSurface`] implementation forwarding directly to an
/// [`InProcessMempoolBackend`] inside the same OS process.
#[derive(Clone)]
pub struct InProcessMempoolSurface {
    backend: Arc<dyn InProcessMempoolBackend>,
}

impl std::fmt::Debug for InProcessMempoolSurface {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InProcessMempoolSurface")
            .finish_non_exhaustive()
    }
}

impl InProcessMempoolSurface {
    /// Creates an in-process mempool surface backed directly by `backend`.
    #[must_use]
    pub fn new(backend: Arc<dyn InProcessMempoolBackend>) -> Self {
        Self { backend }
    }

    /// Maps a raw `(chain_epoch_id, Option<MempoolEntry>)` lookup into a
    /// [`MempoolTransactionLookup`].
    #[must_use]
    pub fn transaction_lookup(
        chain_epoch_id: ChainEpochId,
        entry: Option<Arc<MempoolEntry>>,
    ) -> MempoolTransactionLookup {
        entry.map_or(
            MempoolTransactionLookup::Absent { chain_epoch_id },
            |entry| MempoolTransactionLookup::Pending(Box::new((*entry).clone())),
        )
    }
}

#[async_trait]
impl MempoolSurface for InProcessMempoolSurface {
    async fn mempool_snapshot_page(
        &self,
        max_entries: u32,
        from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        self.backend
            .snapshot_page_at_canonical_tip(max_entries, from_cursor.unwrap_or_default())
            .await
    }

    async fn mempool_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        let initial = match from_cursor.clone() {
            Some(cursor) => self.backend.event_page(Some(cursor)).await?,
            None => {
                self.backend
                    .resolve_event_start(EventStreamStartPosition::EarliestRetained)
                    .await?
            }
        };
        let initial_seq = match (initial.last(), from_cursor.as_ref()) {
            (Some(last), _) => last.event_sequence,
            (None, Some(cursor)) => self.backend.resolve_cursor_sequence(cursor).await?,
            (None, None) => 0,
        };
        let backend = Arc::clone(&self.backend);
        let stream = futures_util::stream::unfold(
            (
                backend,
                initial.into_iter(),
                from_cursor,
                initial_seq,
                false,
            ),
            |(backend, mut pending, mut cursor, mut last_seq, mut failed)| async move {
                loop {
                    if let Some(envelope) = pending.next() {
                        cursor = Some(envelope.cursor.clone());
                        last_seq = envelope.event_sequence;
                        return Some((Ok(envelope), (backend, pending, cursor, last_seq, failed)));
                    }
                    if failed {
                        return None;
                    }
                    match backend.event_page(cursor.clone()).await {
                        Ok(batch) if batch.is_empty() => {
                            if let Err(error) = backend.wait_for_event_or_withdrawal(last_seq).await
                            {
                                failed = true;
                                return Some((
                                    Err(error),
                                    (backend, pending, cursor, last_seq, failed),
                                ));
                            }
                        }
                        Ok(batch) => {
                            pending = batch.into_iter();
                        }
                        Err(error) => {
                            failed = true;
                            return Some((
                                Err(error),
                                (backend, pending, cursor, last_seq, failed),
                            ));
                        }
                    }
                }
            },
        );
        Ok(Box::pin(stream))
    }

    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        self.backend
            .transaction_at_canonical_tip(transaction_id)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use async_trait::async_trait;
    use parking_lot::Mutex;
    use tokio::sync::Notify;
    use tokio_stream::StreamExt;
    use zinder_core::{ChainEpochId, MempoolEntry, TransactionId};
    use zinder_store::{
        EventStreamStartPosition, MempoolEvent, MempoolEventEnvelope, StreamCursorTokenV1,
    };

    use super::{InProcessMempoolBackend, InProcessMempoolSurface};
    use crate::mempool::{
        MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError, MempoolTransactionLookup,
    };

    struct LiveStubBackend {
        epoch: ChainEpochId,
        events: Mutex<Vec<MempoolEventEnvelope>>,
        withdrawn: AtomicBool,
        notify: Notify,
    }

    impl LiveStubBackend {
        fn push_event(&self, envelope: MempoolEventEnvelope) {
            self.events.lock().push(envelope);
            self.notify.notify_waiters();
        }

        fn withdraw(&self) {
            self.withdrawn.store(true, Ordering::Release);
            self.notify.notify_waiters();
        }
    }

    fn test_entry(epoch_id: ChainEpochId, transaction_id: TransactionId, byte: u8) -> MempoolEntry {
        let epoch = zinder_core::ChainEpoch {
            id: epoch_id,
            network: zinder_core::Network::ZcashRegtest,
            visible_tip_height: zinder_core::BlockHeight::new(1),
            visible_tip_hash: zinder_core::BlockHash::from_bytes([1; 32]),
            settled_tip_height: zinder_core::BlockHeight::new(0),
            settled_tip_hash: zinder_core::BlockHash::from_bytes([0; 32]),
            artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
            tip_metadata: zinder_core::ChainTipMetadata::empty(),
            created_at: zinder_core::UnixTimestampMillis::new(1_000),
        };
        MempoolEntry::opaque(
            transaction_id,
            None,
            zinder_core::RawTransactionBytes::new(vec![byte]),
            zinder_core::MempoolObservation {
                first_seen_unix_millis: zinder_core::UnixTimestampMillis::new(1_000),
                first_seen_chain_epoch: epoch,
            },
        )
    }

    #[async_trait]
    impl InProcessMempoolBackend for LiveStubBackend {
        async fn snapshot_page_at_canonical_tip(
            &self,
            _max_entries: u32,
            _from_cursor: Vec<u8>,
        ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
            let resume = self.events.lock().last().map(|event| event.cursor.clone());
            Ok(MempoolSnapshotPage {
                chain_epoch_id: self.epoch,
                events_resume_cursor: resume,
                entries: Vec::new(),
                next_cursor: None,
            })
        }

        async fn transaction_at_canonical_tip(
            &self,
            transaction_id: TransactionId,
        ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
            if transaction_id == TransactionId::from_bytes([1; 32]) {
                return Ok(InProcessMempoolSurface::transaction_lookup(
                    self.epoch,
                    Some(Arc::new(test_entry(self.epoch, transaction_id, 0xaa))),
                ));
            }
            Ok(InProcessMempoolSurface::transaction_lookup(
                self.epoch, None,
            ))
        }

        async fn resolve_event_start(
            &self,
            start: EventStreamStartPosition,
        ) -> Result<Vec<MempoolEventEnvelope>, MempoolSurfaceError> {
            assert_eq!(start, EventStreamStartPosition::EarliestRetained);
            Ok(self.events.lock().clone())
        }

        async fn event_page(
            &self,
            after_cursor: Option<StreamCursorTokenV1>,
        ) -> Result<Vec<MempoolEventEnvelope>, MempoolSurfaceError> {
            let events = self.events.lock();
            if let Some(cursor) = after_cursor
                && let Some(pos) = events.iter().position(|event| event.cursor == cursor)
            {
                return Ok(events[pos + 1..].to_vec());
            }
            Ok(events.clone())
        }

        async fn resolve_cursor_sequence(
            &self,
            cursor: &StreamCursorTokenV1,
        ) -> Result<u64, MempoolSurfaceError> {
            Ok(self
                .events
                .lock()
                .iter()
                .find(|event| event.cursor == *cursor)
                .map_or(0, |event| event.event_sequence))
        }

        async fn wait_for_event_or_withdrawal(
            &self,
            after_sequence: u64,
        ) -> Result<(), MempoolSurfaceError> {
            loop {
                let notified = self.notify.notified();
                if self.withdrawn.load(Ordering::Acquire) {
                    return Err(MempoolSurfaceError::Unavailable {
                        reason: "mempool owner withdrew".to_owned(),
                    });
                }
                if self
                    .events
                    .lock()
                    .last()
                    .is_some_and(|event| event.event_sequence > after_sequence)
                {
                    return Ok(());
                }
                notified.await;
            }
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "covers snapshot, catch-up, nonzero-cursor resume, live tail, and withdrawal in one flow"
    )]
    async fn in_process_mempool_surface_stays_open_after_catchup_and_errors_on_withdrawal()
    -> Result<(), Box<dyn std::error::Error>> {
        let tx_pending = TransactionId::from_bytes([1; 32]);
        let tx_absent = TransactionId::from_bytes([2; 32]);
        let tx_late = TransactionId::from_bytes([3; 32]);
        let first = MempoolEventEnvelope {
            cursor: StreamCursorTokenV1::from_bytes([9_u8; 32]),
            event_sequence: 7,
            source_observed_unix_millis: 1_000,
            event: MempoolEvent::Added {
                entry: test_entry(ChainEpochId::new(42), tx_pending, 0xbb),
            },
        };
        let second = MempoolEventEnvelope {
            cursor: StreamCursorTokenV1::from_bytes([10_u8; 32]),
            event_sequence: 8,
            source_observed_unix_millis: 1_001,
            event: MempoolEvent::Added {
                entry: test_entry(ChainEpochId::new(42), tx_late, 0xcc),
            },
        };
        let backend = Arc::new(LiveStubBackend {
            epoch: ChainEpochId::new(42),
            events: Mutex::new(vec![first.clone()]),
            withdrawn: AtomicBool::new(false),
            notify: Notify::new(),
        });
        let surface = InProcessMempoolSurface::new(backend.clone());

        let page = surface.mempool_snapshot_page(16, None).await?;
        assert_eq!(page.chain_epoch_id, ChainEpochId::new(42));
        assert_eq!(page.events_resume_cursor, Some(first.cursor.clone()));
        assert!(matches!(
            surface.mempool_transaction(tx_pending).await?,
            MempoolTransactionLookup::Pending(_)
        ));
        assert!(matches!(
            surface.mempool_transaction(tx_absent).await?,
            MempoolTransactionLookup::Absent { chain_epoch_id } if chain_epoch_id == ChainEpochId::new(42)
        ));

        let first_for_resume = first.clone();
        let mut stream = surface.mempool_events(None).await?;
        assert_eq!(stream.next().await.transpose()?, Some(first));

        // Insert a transaction after catch-up: the stream must deliver it instead of EOF.
        let producer = Arc::clone(&backend);
        let late_event = second.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            producer.push_event(late_event);
        });
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                .await?
                .transpose()?,
            Some(second)
        );

        // Withdrawal ends the stream with Unavailable, never silent EOF.
        let withdrawer = Arc::clone(&backend);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            withdrawer.withdraw();
        });
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await?
            .ok_or("expected withdrawal error item")?;
        assert!(matches!(
            outcome,
            Err(MempoolSurfaceError::Unavailable { .. })
        ));
        assert!(stream.next().await.is_none());

        // Resuming from a nonzero cursor with no pending events must park at that
        // cursor sequence instead of busy-looping from 0.
        let resumed_backend = Arc::new(LiveStubBackend {
            epoch: ChainEpochId::new(42),
            events: Mutex::new(vec![first_for_resume.clone()]),
            withdrawn: AtomicBool::new(false),
            notify: Notify::new(),
        });
        let resumed_surface = InProcessMempoolSurface::new(resumed_backend.clone());
        let mut resumed_stream = resumed_surface
            .mempool_events(Some(first_for_resume.cursor))
            .await?;
        let third = MempoolEventEnvelope {
            cursor: StreamCursorTokenV1::from_bytes([11_u8; 32]),
            event_sequence: 9,
            source_observed_unix_millis: 1_002,
            event: MempoolEvent::Added {
                entry: test_entry(ChainEpochId::new(42), tx_late, 0xdd),
            },
        };
        let resumed_producer = Arc::clone(&resumed_backend);
        let third_event = third.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            resumed_producer.push_event(third_event);
        });
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), resumed_stream.next())
                .await?
                .transpose()?,
            Some(third)
        );
        Ok(())
    }
}
