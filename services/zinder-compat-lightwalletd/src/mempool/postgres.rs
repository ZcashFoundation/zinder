//! PostgreSQL-backed [`MempoolSurface`] implementation for lightwalletd serving.

use std::{collections::VecDeque, num::NonZeroU32, time::Duration};

use async_trait::async_trait;
use futures_util::stream::try_unfold;
use zinder_core::TransactionId;
use zinder_postgres::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolReader, PostgresMempoolTransactionLookup,
    PostgresStoreError,
};
use zinder_store::{MempoolEventEnvelope, StreamCursorTokenV1};

use super::surface::{
    MempoolEventEnvelopeStream, MempoolSnapshotPage, MempoolSurface, MempoolSurfaceError,
    MempoolTransactionLookup,
};

const POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT: u32 = 256;
const POSTGRES_MEMPOOL_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Live mempool surface backed directly by [`PostgresMempoolReader`].
#[derive(Clone, Debug)]
pub(crate) struct PostgresMempoolSurface {
    reader: PostgresMempoolReader,
}

impl PostgresMempoolSurface {
    /// Creates a PostgreSQL mempool surface from an admitted mempool reader.
    #[must_use]
    pub(crate) const fn new(reader: PostgresMempoolReader) -> Self {
        Self { reader }
    }
}

#[async_trait]
impl MempoolSurface for PostgresMempoolSurface {
    async fn mempool_snapshot_page(
        &self,
        max_entries: u32,
        from_cursor: Option<Vec<u8>>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let after_txid = decode_snapshot_cursor(from_cursor)?;
        let max_entries = NonZeroU32::new(max_entries).unwrap_or(NonZeroU32::MAX);
        let page = self
            .reader
            .snapshot_page(after_txid, max_entries, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
            .await
            .map_err(|error| map_pg_mempool_error(&error))?;
        Ok(MempoolSnapshotPage {
            chain_epoch_id: page.chain_epoch_id,
            events_resume_cursor: page.events_resume_cursor,
            entries: page.entries,
            next_cursor: page.next_after_txid.map(|txid| txid.as_bytes().to_vec()),
        })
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
        let batch_limit =
            NonZeroU32::new(POSTGRES_MEMPOOL_EVENT_BATCH_LIMIT).unwrap_or(NonZeroU32::MIN);
        let initial_batch = self
            .reader
            .events_after(after_sequence, batch_limit)
            .await
            .map_err(|error| map_pg_mempool_error(&error))?;
        let state = EventPollState {
            reader: self.reader.clone(),
            after_sequence,
            buffered: VecDeque::from(initial_batch),
            batch_limit,
        };
        Ok(Box::pin(try_unfold(state, next_polled_mempool_event)))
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
            PostgresMempoolTransactionLookup::Pending(entry) => {
                MempoolTransactionLookup::Pending(entry)
            }
            PostgresMempoolTransactionLookup::Absent { chain_epoch_id } => {
                MempoolTransactionLookup::Absent { chain_epoch_id }
            }
        })
    }
}

struct EventPollState {
    reader: PostgresMempoolReader,
    after_sequence: Option<u64>,
    buffered: VecDeque<MempoolEventEnvelope>,
    batch_limit: NonZeroU32,
}

async fn next_polled_mempool_event(
    mut state: EventPollState,
) -> Result<Option<(MempoolEventEnvelope, EventPollState)>, MempoolSurfaceError> {
    loop {
        if let Some(envelope) = state.buffered.pop_front() {
            state.after_sequence = Some(envelope.event_sequence);
            return Ok(Some((envelope, state)));
        }
        tokio::time::sleep(POSTGRES_MEMPOOL_POLL_INTERVAL).await;
        let fetched = state
            .reader
            .events_after(state.after_sequence, state.batch_limit)
            .await
            .map_err(|error| map_pg_mempool_error(&error))?;
        state.buffered.extend(fetched);
    }
}

fn decode_snapshot_cursor(
    cursor: Option<Vec<u8>>,
) -> Result<Option<TransactionId>, MempoolSurfaceError> {
    let Some(bytes) = cursor.filter(|bytes| !bytes.is_empty()) else {
        return Ok(None);
    };
    let txid_bytes: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| MempoolSurfaceError::CursorInvalid)?;
    Ok(Some(TransactionId::from_bytes(txid_bytes)))
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresStoreError is #[non_exhaustive]"
)]
fn map_pg_mempool_error(error: &PostgresStoreError) -> MempoolSurfaceError {
    match error {
        PostgresStoreError::EventCursorInvalid { .. } => MempoolSurfaceError::CursorInvalid,
        PostgresStoreError::EventCursorExpired { .. } => MempoolSurfaceError::CursorExpired,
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

    use super::*;

    #[test]
    fn snapshot_cursor_decodes_empty_and_32_byte_txids_and_rejects_short_bytes() {
        assert_eq!(decode_snapshot_cursor(None).ok(), Some(None));
        assert_eq!(decode_snapshot_cursor(Some(Vec::new())).ok(), Some(None));
        let expected = TransactionId::from_bytes([0xab; 32]);
        assert_eq!(
            decode_snapshot_cursor(Some(vec![0xab; 32])).ok(),
            Some(Some(expected))
        );
        assert!(matches!(
            decode_snapshot_cursor(Some(vec![1, 2, 3])),
            Err(MempoolSurfaceError::CursorInvalid)
        ));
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
}
