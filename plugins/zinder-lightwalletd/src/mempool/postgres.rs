//! PostgreSQL-backed [`MempoolSurface`] implementation for lightwalletd serving.

use std::num::NonZeroU32;

use async_trait::async_trait;
use futures_util::TryStreamExt as _;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::{ChainEpochId, TransactionId};
use zinder_postgres::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolReader, PostgresMempoolSnapshotPage,
    PostgresMempoolTransactionLookup, PostgresStoreError,
};
use zinder_query::{PostgresMempoolEventFeed, PostgresMempoolFeedError};
use zinder_store::StreamCursorTokenV1;

use super::surface::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup,
};

/// Live mempool surface backed directly by [`PostgresMempoolReader`].
#[derive(Clone, Debug)]
pub(crate) struct PostgresMempoolSurface {
    reader: PostgresMempoolReader,
    events: PostgresMempoolEventFeed,
}

impl PostgresMempoolSurface {
    /// Starts the runtime's shared mempool event poller. Its streams wait
    /// for the writer to certify a new tip, however long that takes.
    pub(crate) fn spawn(
        reader: PostgresMempoolReader,
        cancel: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let (events, task) = PostgresMempoolEventFeed::spawn(reader.clone(), None, cancel);
        (Self { reader, events }, task)
    }

    async fn read_snapshot_page(
        &self,
        max_entries: u32,
        continuation: Option<&StreamCursorTokenV1>,
    ) -> Result<PostgresMempoolSnapshotPage, MempoolSurfaceError> {
        let max_entries = NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MAX);
        let page = match continuation {
            Some(cursor) => {
                self.reader
                    .snapshot_page(
                        Some(cursor),
                        max_entries,
                        DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
                    )
                    .await
            }
            None => {
                self.reader
                    .snapshot_page_waiting_for_tip(max_entries, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
                    .await
            }
        };
        page.map_err(|error| map_pg_mempool_error(&error))
    }
}

#[async_trait]
impl MempoolSurface for PostgresMempoolSurface {
    async fn mempool_snapshot_page(
        &self,
        max_entries: u32,
        from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let continuation = from_cursor
            .filter(|bytes| !bytes.is_empty())
            .map(StreamCursorTokenV1::from_bytes);
        let page = self
            .read_snapshot_page(max_entries, continuation.as_ref())
            .await?;
        Ok(compat_snapshot_page(page))
    }

    async fn mempool_stream_snapshot_page(
        &self,
        max_entries: u32,
        cursor: Vec<u8>,
        opening_epoch: ChainEpochId,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let page = self
            .reader
            .stream_snapshot_page(
                &StreamCursorTokenV1::from_bytes(cursor),
                NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MAX),
                DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
                opening_epoch,
            )
            .await;
        match page {
            Err(PostgresStoreError::MempoolStreamEpochChanged) => std::future::pending().await,
            Ok(page) => Ok(compat_snapshot_page(page)),
            Err(error) => Err(map_pg_mempool_error(&error)),
        }
    }

    async fn open_mempool_stream(
        &self,
        max_entries: u32,
    ) -> Result<(MempoolSnapshotPage, MempoolEventEnvelopeStream), MempoolSurfaceError> {
        let page = self.read_snapshot_page(max_entries, None).await?;
        let (after_sequence, opening_epoch) = snapshot_stream_anchor(&page);
        let events = event_stream(&self.events, Some(after_sequence), Some(opening_epoch));
        Ok((compat_snapshot_page(page), events))
    }

    async fn mempool_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<MempoolEventEnvelopeStream, MempoolSurfaceError> {
        let after_sequence = from_cursor
            .as_ref()
            .map(|token| self.reader.decode_event_cursor(token))
            .transpose()
            .map_err(|error| map_pg_mempool_error(&error))?;
        if after_sequence == Some(u64::MAX) {
            return Err(MempoolSurfaceError::CursorInvalid);
        }
        Ok(event_stream(&self.events, after_sequence, None))
    }

    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        let outcome = self
            .reader
            .transaction_lookup(transaction_id)
            .await
            .map_err(|error| map_pg_mempool_error(&error))?;
        Ok(match outcome {
            PostgresMempoolTransactionLookup::Pending { entry, .. } => {
                MempoolTransactionLookup::Pending(entry)
            }
            PostgresMempoolTransactionLookup::Absent { chain_epoch_id } => {
                MempoolTransactionLookup::Absent { chain_epoch_id }
            }
        })
    }
}

/// The sequence and epoch a snapshot stream's events follow.
///
/// A cursor token can be absent even when the log has advanced, so the
/// stream carries the database sequence to detect pruning during the walk.
const fn snapshot_stream_anchor(page: &PostgresMempoolSnapshotPage) -> (u64, ChainEpochId) {
    (page.latest_sequence, page.chain_epoch_id)
}

fn compat_snapshot_page(page: PostgresMempoolSnapshotPage) -> MempoolSnapshotPage {
    MempoolSnapshotPage {
        chain_epoch_id: page.chain_epoch_id,
        events_resume_cursor: page.events_resume_cursor,
        entries: page.entries,
        next_cursor: page.next_cursor.map(|cursor| cursor.as_bytes().to_vec()),
    }
}

fn event_stream(
    feed: &PostgresMempoolEventFeed,
    after_sequence: Option<u64>,
    opening_epoch: Option<ChainEpochId>,
) -> MempoolEventEnvelopeStream {
    Box::pin(
        feed.events(after_sequence, opening_epoch)
            .map_err(map_feed_error),
    )
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresMempoolFeedError is #[non_exhaustive]"
)]
fn map_feed_error(error: PostgresMempoolFeedError) -> MempoolSurfaceError {
    match error {
        PostgresMempoolFeedError::Store(error) => map_pg_mempool_error(&error),
        other => MempoolSurfaceError::Unavailable {
            reason: other.to_string(),
        },
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresStoreError is #[non_exhaustive]"
)]
fn map_pg_mempool_error(error: &PostgresStoreError) -> MempoolSurfaceError {
    match error {
        PostgresStoreError::EventCursorInvalid { .. } => MempoolSurfaceError::CursorInvalid,
        PostgresStoreError::EventCursorExpired { .. }
        | PostgresStoreError::SnapshotCursorExpired => MempoolSurfaceError::CursorExpired,
        PostgresStoreError::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        } => MempoolSurfaceError::UpstreamTipRegressed {
            local_tip_height: local_tip_height.value(),
            observed_tip_height: observed_tip_height.value(),
        },
        _ => MempoolSurfaceError::Unavailable {
            reason: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use std::sync::Arc;

    use super::*;

    #[test]
    fn opening_uses_the_snapshot_sequence_even_without_a_cursor_token() {
        for anchor in [0, 40] {
            let page = PostgresMempoolSnapshotPage {
                chain_epoch_id: ChainEpochId::new(1),
                events_resume_cursor: None,
                entries: Vec::new(),
                next_cursor: None,
                snapshot_age_millis: 0,
                latest_sequence: anchor,
            };
            assert_eq!(
                snapshot_stream_anchor(&page),
                (anchor, ChainEpochId::new(1))
            );
        }
    }

    #[test]
    fn postgres_mempool_errors_map_to_surface_vocabulary() {
        assert!(matches!(
            map_pg_mempool_error(&PostgresStoreError::EventCursorInvalid { reason: "bad" }),
            MempoolSurfaceError::CursorInvalid
        ));
        assert!(matches!(
            map_pg_mempool_error(&PostgresStoreError::EventCursorExpired {
                event_sequence: 1,
                oldest_retained_sequence: 5,
            }),
            MempoolSurfaceError::CursorExpired
        ));
        assert!(matches!(
            map_pg_mempool_error(&PostgresStoreError::MempoolUnavailable),
            MempoolSurfaceError::Unavailable { .. }
        ));
    }

    #[test]
    fn feed_failures_keep_the_surface_vocabulary() {
        assert!(matches!(
            map_feed_error(PostgresMempoolFeedError::Store(Arc::new(
                PostgresStoreError::EventCursorExpired {
                    event_sequence: 1,
                    oldest_retained_sequence: 5,
                }
            ))),
            MempoolSurfaceError::CursorExpired
        ));
        assert!(matches!(
            map_feed_error(PostgresMempoolFeedError::Stopped),
            MempoolSurfaceError::Unavailable { reason }
                if reason == "PostgreSQL mempool poller stopped"
        ));
    }
}
