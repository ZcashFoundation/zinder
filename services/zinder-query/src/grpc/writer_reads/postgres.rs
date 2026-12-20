//! The live mempool a `PostgreSQL` writer publishes to its mempool tables.

use std::{
    borrow::Borrow,
    future::Future,
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use prost::Message as _;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tonic_types::ErrorDetails;
use zinder_core::{ChainEpoch, ChainEpochId, TransactionId};
use zinder_postgres::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolEventPage, PostgresMempoolReader,
    PostgresMempoolSnapshotPage, PostgresMempoolTransactionLookup, PostgresStoreError,
};
use zinder_proto::{
    status_for_reason, status_with_reason,
    v1::{chain, ops::ErrorReason},
    wire::{TransactionAbsence, mempool_entry_message},
};
use zinder_store::{
    EventStreamStartPosition, MempoolEventEnvelope, StreamCursorTokenV1, block_tip_message,
    chain_view_message, event_stream_start_from_message, mempool_event_envelope_message,
};

use super::MempoolEventMessages;
use crate::{
    NetworkUpgradeScheduleIdentity, PostgresMempoolEventFeed, PostgresMempoolFeedError, QueryError,
    WriterAttestation, grpc::status_from_query_error,
    postgres_serving_readers::map_shared_postgres_store_error,
};

/// The `MempoolSnapshot` page size for a request that names none, as
/// `zinder-ingest` answers it.
const DEFAULT_SNAPSHOT_PAGE_ENTRIES: u32 = 256;
/// The largest `MempoolSnapshot` page, as `zinder-ingest` bounds it.
const MAX_SNAPSHOT_PAGE_ENTRIES: u32 = 1_024;
const EVENT_PAGE_ENTRIES: NonZeroU32 = NonZeroU32::MIN.saturating_add(255);
/// How long responses reuse one read of the writer's freshness attestation.
const FRESHNESS_REUSE: Duration = Duration::from_millis(500);
/// How long the writer may go without certifying the visible tip before its
/// mempool reads fail as unavailable, matching the grace `zinder-ingest`
/// gives its replacement mempool after a new block.
const TIP_TRANSITION_GRACE: Duration = Duration::from_secs(30);
/// Bytes a snapshot page reserves for its chain view, cursors, source tip,
/// and age, as `zinder-ingest` reserves them.
const SNAPSHOT_ENVELOPE_HEADROOM_BYTES: usize = 4 * 1_024;
/// Bytes a snapshot page's entries may take.
const SNAPSHOT_ENTRY_BUDGET_BYTES: usize =
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES - SNAPSHOT_ENVELOPE_HEADROOM_BYTES;

/// The live mempool a `PostgreSQL` writer publishes to its mempool tables,
/// which a `ChainIndex` query over `PostgreSQL` storage reads in place of the
/// writer's ingest control.
#[derive(Clone, Debug)]
pub struct PostgresLiveMempool {
    reader: PostgresMempoolReader,
    events: PostgresMempoolEventFeed,
    /// The last attestation read, behind an async lock that a refresh holds
    /// across its database read, so refreshes run one at a time and a slower
    /// earlier read can never replace a later one.
    freshness: Arc<tokio::sync::Mutex<Option<CachedFreshness>>>,
}

/// One database read of the writer's attestation, reused for
/// [`FRESHNESS_REUSE`] with its age advanced by the reader's monotonic clock.
#[derive(Clone, Copy, Debug)]
struct CachedFreshness {
    attestation: WriterAttestation,
    /// When the read was requested. The database aged the attestation at
    /// some point before it answered, so counting from the request never
    /// leaves the round trip out of a later response's age.
    requested_at: Instant,
    /// When the read answered, from which the reuse window runs, so a read
    /// slower than [`FRESHNESS_REUSE`] still serves the callers that waited
    /// for it.
    completed_at: Instant,
}

/// Which cursor a mempool read decoded, which names its refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MempoolCursor {
    SnapshotPage,
    Event,
}

impl PostgresLiveMempool {
    /// Starts the poller that every mempool event stream of the query shares,
    /// which stops when `cancel` fires or the query is dropped.
    #[must_use]
    pub fn spawn(
        reader: PostgresMempoolReader,
        cancel: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let (events, poller) =
            PostgresMempoolEventFeed::spawn(reader.clone(), Some(TIP_TRANSITION_GRACE), cancel);
        (
            Self {
                reader,
                events,
                freshness: Arc::default(),
            },
            poller,
        )
    }

    /// Reads the writer's freshness attestation from the writer's table,
    /// aged by the database clock, with the schedule revision the store held
    /// in the same statement.
    ///
    /// Responses within [`FRESHNESS_REUSE`] of one read share it, with the
    /// time since the read was requested added to its age. A failed read or a store whose
    /// writer has published nothing returns [`WriterAttestation::unknown`].
    pub(super) async fn writer_attestation(&self) -> WriterAttestation {
        reuse_or_read(&self.freshness, async {
            match self.reader.writer_attestation().await {
                Ok(Some(read)) => WriterAttestation {
                    freshness: read.freshness,
                    network_upgrade_schedule: Some(NetworkUpgradeScheduleIdentity {
                        revision: read.network_upgrade_schedule_revision,
                        activations_fingerprint: read.network_upgrade_schedule_fingerprint,
                    }),
                },
                Ok(None) => WriterAttestation::unknown(),
                Err(error) => {
                    tracing::debug!(%error, "could not read postgres writer freshness");
                    WriterAttestation::unknown()
                }
            }
        })
        .await
    }

    /// Looks `transaction_id` up in the mempool tables, answering at the
    /// epoch `resolve_epoch` returns for the mempool's visible epoch.
    pub(super) async fn transaction<Resolve, Resolving>(
        &self,
        transaction_id: TransactionId,
        resolve_epoch: Resolve,
    ) -> Result<chain::TransactionStatusResponse, Status>
    where
        Resolve: FnOnce(ChainEpochId) -> Resolving,
        Resolving: Future<Output = Result<Option<ChainEpoch>, QueryError>>,
    {
        let lookup = match self.reader.transaction_lookup(transaction_id).await {
            Ok(lookup) => lookup,
            Err(error) => return Err(refusal(&self.reader, error, MempoolCursor::Event).await),
        };
        match lookup {
            PostgresMempoolTransactionLookup::Pending {
                entry,
                chain_epoch_id,
            } => {
                let chain_epoch = retained_epoch(resolve_epoch, chain_epoch_id).await?;
                Ok(chain::TransactionStatusResponse {
                    chain_view: Some(chain_view_message(chain_epoch)),
                    location: Some(chain::TransactionLocation {
                        location: Some(chain::transaction_location::Location::InMempool(
                            mempool_entry_message(&entry),
                        )),
                    }),
                })
            }
            PostgresMempoolTransactionLookup::Absent { chain_epoch_id } => {
                let chain_epoch = retained_epoch(resolve_epoch, chain_epoch_id).await?;
                Err(TransactionAbsence::at_epoch(chain_epoch, true)
                    .into_status("transaction is not visible in the live mempool"))
            }
        }
    }

    /// Reads one page of the mempool tables, answering at the epoch
    /// `resolve_epoch` returns for the page's visible epoch.
    pub(super) async fn snapshot<Resolve, Resolving>(
        &self,
        request: chain::MempoolSnapshotRequest,
        resolve_epoch: Resolve,
    ) -> Result<chain::MempoolSnapshotResponse, Status>
    where
        Resolve: FnOnce(ChainEpochId) -> Resolving,
        Resolving: Future<Output = Result<Option<ChainEpoch>, QueryError>>,
    {
        let max_entries = snapshot_page_entries(request.max_entries);
        let page = if request.from_cursor.is_empty() {
            self.reader
                .snapshot_page_waiting_for_tip(max_entries, SNAPSHOT_ENTRY_BUDGET_BYTES)
                .await
        } else {
            let cursor = StreamCursorTokenV1::from_bytes(request.from_cursor);
            self.reader
                .snapshot_page(Some(&cursor), max_entries, SNAPSHOT_ENTRY_BUDGET_BYTES)
                .await
        };
        let page = match page {
            Ok(page) => page,
            Err(error) => {
                return Err(refusal(&self.reader, error, MempoolCursor::SnapshotPage).await);
            }
        };
        let chain_epoch = retained_epoch(resolve_epoch, page.chain_epoch_id).await?;
        let response = snapshot_response(page, chain_epoch);
        // The reader bounds a page's entries by their encoded size, so only an
        // entry too large for an otherwise empty page can exceed the budget.
        if response.encoded_len() > DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES {
            return Err(status_for_reason(
                ErrorReason::UnsupportedWalletEncoding,
                format!(
                    "mempool snapshot response ({} bytes) exceeds the {DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES}-byte response budget",
                    response.encoded_len(),
                ),
            ));
        }
        Ok(response)
    }

    /// Opens a stream of the events in the mempool tables from the request's
    /// start, reading new events from the query's shared poller once the
    /// stream has caught up.
    ///
    /// The first page is read before the stream opens, so an expired cursor
    /// or a writer without a live heartbeat refuses the call itself.
    pub(super) async fn events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<MempoolEventMessages, Status> {
        let start = event_stream_start_from_message(request.start)
            .ok_or_else(|| Status::invalid_argument("event stream start is required"))?;
        let after_sequence = match start {
            EventStreamStartPosition::AfterCursor(cursor) => Some(
                self.reader
                    .decode_event_cursor(&cursor)
                    .map_err(|error| mempool_status(error, MempoolCursor::Event))?,
            ),
            EventStreamStartPosition::EarliestRetained => None,
            EventStreamStartPosition::LiveTail => Some(
                self.reader
                    .latest_event_sequence()
                    .await
                    .map_err(|error| mempool_status(error, MempoolCursor::Event))?,
            ),
        };
        let first_page = read_event_page(&self.reader, after_sequence).await?;
        let resume_after = first_page
            .events
            .last()
            .map(|envelope| envelope.event_sequence)
            .or(after_sequence);
        let live = self.events.events(resume_after, None).map_err(feed_status);
        Ok(event_messages(
            stream::iter(first_page.events.into_iter().map(Ok)).chain(live),
        ))
    }
}

fn snapshot_page_entries(requested: u32) -> NonZeroU32 {
    let entries = match requested {
        0 => DEFAULT_SNAPSHOT_PAGE_ENTRIES,
        requested => requested.min(MAX_SNAPSHOT_PAGE_ENTRIES),
    };
    NonZeroU32::new(entries).unwrap_or(NonZeroU32::MIN)
}

fn snapshot_response(
    page: PostgresMempoolSnapshotPage,
    chain_epoch: ChainEpoch,
) -> chain::MempoolSnapshotResponse {
    let cursor_bytes = |cursor: Option<StreamCursorTokenV1>| {
        cursor.map_or_else(Vec::new, |cursor| cursor.as_bytes().to_vec())
    };
    chain::MempoolSnapshotResponse {
        chain_view: Some(chain_view_message(chain_epoch)),
        events_resume_cursor: cursor_bytes(page.events_resume_cursor),
        snapshot_age_millis: page.snapshot_age_millis,
        entries: page.entries.iter().map(mempool_entry_message).collect(),
        next_cursor: cursor_bytes(page.next_cursor),
        source_tip: Some(block_tip_message(
            chain_epoch.visible_tip_height,
            chain_epoch.visible_tip_hash,
        )),
    }
}

/// Reads the events after `after_sequence`, or from the oldest retained
/// event.
///
/// A writer certifies each new tip shortly after it is published, so within
/// [`TIP_TRANSITION_GRACE`] of the tip change an uncertified tip reads as no
/// new events. After the grace it refuses with `NODE_UNAVAILABLE`, so silence
/// never looks like an unchanged mempool.
async fn read_event_page(
    reader: &PostgresMempoolReader,
    after_sequence: Option<u64>,
) -> Result<PostgresMempoolEventPage, Status> {
    match reader
        .events_after(after_sequence, EVENT_PAGE_ENTRIES)
        .await
    {
        Ok(page) => Ok(page),
        Err(PostgresStoreError::MempoolTipCertificationPending) => {
            match reader.uncertified_for().await {
                Ok(Some(uncertified)) if uncertified >= TIP_TRANSITION_GRACE => {
                    Err(missed_tip_transition_grace())
                }
                Ok(_) => Ok(PostgresMempoolEventPage::default()),
                Err(error) => Err(mempool_status(error, MempoolCursor::Event)),
            }
        }
        Err(error) => Err(mempool_status(error, MempoolCursor::Event)),
    }
}

/// Encodes `events`, ending the stream after its first failure.
fn event_messages(
    events: impl futures_util::Stream<Item = Result<MempoolEventEnvelope, Status>> + Send + 'static,
) -> MempoolEventMessages {
    let messages = events
        .map(|event| {
            event.and_then(|envelope| {
                mempool_event_envelope_message(&envelope).map_err(|_| {
                    Status::failed_precondition("durable mempool event cannot be encoded")
                })
            })
        })
        .scan(false, |failed, message| {
            let emitted = (!*failed).then_some(message);
            *failed = emitted.as_ref().is_none_or(Result::is_err);
            std::future::ready(emitted)
        });
    Box::pin(messages)
}

/// Names the failure that ended a stream reading the shared poller.
fn feed_status(error: PostgresMempoolFeedError) -> Status {
    match error {
        PostgresMempoolFeedError::Store(shared) => mempool_status(shared, MempoolCursor::Event),
        PostgresMempoolFeedError::TipCertificationLapsed => missed_tip_transition_grace(),
        // The poller stops only when the query shuts down.
        stopped @ PostgresMempoolFeedError::Stopped => Status::unavailable(stopped.to_string()),
    }
}

async fn retained_epoch<Resolve, Resolving>(
    resolve_epoch: Resolve,
    chain_epoch_id: ChainEpochId,
) -> Result<ChainEpoch, Status>
where
    Resolve: FnOnce(ChainEpochId) -> Resolving,
    Resolving: Future<Output = Result<Option<ChainEpoch>, QueryError>>,
{
    resolve_epoch(chain_epoch_id)
        .await
        .map_err(|error| status_from_query_error(&error))?
        .ok_or_else(|| {
            status_with_reason(
                ErrorReason::ChainEpochMissing,
                format!(
                    "the live mempool answered at chain epoch {}, which this reader does not retain; retry",
                    chain_epoch_id.value()
                ),
                ErrorDetails::with_resource_info(
                    zinder_core::artifact_family::CHAIN_EPOCH,
                    format!("chain_epoch:{}", chain_epoch_id.value()),
                    "query",
                    "the live mempool's epoch is not retained by this reader",
                ),
            )
        })
}

/// Names the refusal of a mempool read, measuring how long the writer has
/// gone uncertified when it refused for the visible tip.
///
/// Within [`TIP_TRANSITION_GRACE`] of the tip change the replacement mempool
/// is still expected, so the read fails as an incoherent pin; after it, the
/// read fails with `NODE_UNAVAILABLE`, as `zinder-ingest` answers both.
async fn refusal(
    reader: &PostgresMempoolReader,
    error: PostgresStoreError,
    cursor: MempoolCursor,
) -> Status {
    if !matches!(error, PostgresStoreError::MempoolTipCertificationPending) {
        return mempool_status(error, cursor);
    }
    match reader.uncertified_for().await {
        Ok(Some(uncertified)) if uncertified >= TIP_TRANSITION_GRACE => {
            missed_tip_transition_grace()
        }
        Ok(_) => mempool_status(error, cursor),
        Err(probe_error) => mempool_status(probe_error, cursor),
    }
}

fn missed_tip_transition_grace() -> Status {
    status_for_reason(
        ErrorReason::NodeUnavailable,
        "the live mempool has not certified the visible tip within the tip-transition grace",
    )
}

/// Names the refusal of a mempool read. A failure the shared poller hands
/// to several streams arrives in an `Arc` and maps the same way.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "PostgresStoreError is non-exhaustive; every other failure is a storage failure"
)]
fn mempool_status<E>(error: E, cursor: MempoolCursor) -> Status
where
    E: Borrow<PostgresStoreError> + std::error::Error + Send + Sync + 'static,
{
    match error.borrow() {
        PostgresStoreError::MempoolUnavailable => status_for_reason(
            ErrorReason::NodeUnavailable,
            "the PostgreSQL mempool writer has no live heartbeat",
        ),
        PostgresStoreError::MempoolTipCertificationPending => status_for_reason(
            ErrorReason::ChainEpochPinUnavailable,
            "the live mempool did not certify the visible tip within the read bound",
        ),
        PostgresStoreError::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        } => zinder_runtime::not_ready_status(
            &zinder_runtime::ReadinessCause::UpstreamTipRegressed {
                local_tip_height: local_tip_height.value(),
                observed_tip_height: observed_tip_height.value(),
            },
        ),
        PostgresStoreError::SnapshotCursorExpired => status_for_reason(
            ErrorReason::SnapshotPageCursorExpired,
            "mempool snapshot page cursor has expired",
        ),
        PostgresStoreError::EventCursorExpired { .. } => status_for_reason(
            ErrorReason::MempoolEventCursorExpired,
            "mempool event cursor has expired",
        ),
        PostgresStoreError::EventCursorInvalid { .. } if cursor == MempoolCursor::SnapshotPage => {
            status_for_reason(
                ErrorReason::SnapshotPageCursorInvalid,
                "mempool snapshot page cursor is invalid",
            )
        }
        PostgresStoreError::EventCursorInvalid { .. } => {
            Status::invalid_argument("mempool event cursor is invalid")
        }
        _ => status_from_query_error(&QueryError::canonical_read(
            map_shared_postgres_store_error(error),
        )),
    }
}

/// Returns the attestation `cache` holds while it is within
/// [`FRESHNESS_REUSE`] of its answer, or awaits `read` and caches its answer,
/// aged from the time it was requested.
///
/// The lock is held across `read`, so concurrent misses wait for one read
/// and reuse its answer rather than race their own reads into the cache.
async fn reuse_or_read(
    cache: &tokio::sync::Mutex<Option<CachedFreshness>>,
    read: impl Future<Output = WriterAttestation>,
) -> WriterAttestation {
    let mut cache = cache.lock().await;
    if let Some(cached) = *cache
        && cached.completed_at.elapsed() < FRESHNESS_REUSE
    {
        return aged(cached);
    }
    let requested_at = Instant::now();
    let attestation = read.await;
    let cached = CachedFreshness {
        attestation,
        requested_at,
        completed_at: Instant::now(),
    };
    *cache = Some(cached);
    drop(cache);
    aged(cached)
}

/// Returns the cached attestation with the time since its read was requested
/// added to its age.
fn aged(cached: CachedFreshness) -> WriterAttestation {
    let mut attestation = cached.attestation;
    attestation.freshness.age = attestation
        .freshness
        .age
        .map(|age| age.saturating_add(cached.requested_at.elapsed()));
    attestation
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use zinder_core::{ChainFreshness, ChainFreshnessState, UpstreamHeights};

    use super::*;

    const DATABASE_ROUND_TRIP: Duration = Duration::from_millis(40);
    const DATABASE_AGE: Duration = Duration::from_secs(19);

    fn read_by_the_database() -> WriterAttestation {
        read_with_revision(1)
    }

    fn read_with_revision(revision: u64) -> WriterAttestation {
        WriterAttestation {
            freshness: ChainFreshness::observed(
                ChainFreshnessState::Current,
                SystemTime::now(),
                DATABASE_AGE,
                None,
                UpstreamHeights::default(),
            ),
            network_upgrade_schedule: Some(NetworkUpgradeScheduleIdentity {
                revision,
                activations_fingerprint: [0; 32],
            }),
        }
    }

    /// The database ages the attestation while its statement runs, so the
    /// response that waited for it and every response reusing it count the
    /// round trip.
    #[tokio::test]
    async fn a_reused_read_counts_the_round_trip_before_the_database_answered()
    -> Result<(), Box<dyn std::error::Error>> {
        let cache = tokio::sync::Mutex::new(None);
        let first = reuse_or_read(&cache, async {
            tokio::time::sleep(DATABASE_ROUND_TRIP).await;
            read_by_the_database()
        })
        .await;
        // A second database read would answer without an age.
        let reused = reuse_or_read(&cache, async { WriterAttestation::unknown() }).await;
        for attestation in [first, reused] {
            let age = attestation.freshness.age.ok_or("the read carries an age")?;
            assert!(
                age >= DATABASE_AGE + DATABASE_ROUND_TRIP,
                "age {age:?} leaves out the round trip"
            );
        }
        Ok(())
    }

    /// A miss during a read in flight reuses that read's answer.
    ///
    /// It waits instead of reading again, so a newer revision it would have
    /// cached cannot be replaced by the older read finishing late.
    #[tokio::test]
    async fn a_miss_during_a_read_in_flight_reuses_it_instead_of_racing_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let cache = Arc::new(tokio::sync::Mutex::new(None));
        let (older_started, older_started_rx) = tokio::sync::oneshot::channel();
        let (release_older, older_released) = tokio::sync::oneshot::channel::<()>();
        let older = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move {
                reuse_or_read(&cache, async move {
                    let _ = older_started.send(());
                    let _ = older_released.await;
                    read_with_revision(1)
                })
                .await
            }
        });
        older_started_rx.await?;

        let newer_read_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let newer = tokio::spawn({
            let cache = Arc::clone(&cache);
            let newer_read_ran = Arc::clone(&newer_read_ran);
            async move {
                reuse_or_read(&cache, async move {
                    newer_read_ran.store(true, std::sync::atomic::Ordering::SeqCst);
                    read_with_revision(2)
                })
                .await
            }
        });
        // Give the newer miss every chance to read and cache revision 2
        // before the older read completes.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        release_older
            .send(())
            .map_err(|()| "the older read stopped waiting")?;

        let served = [older.await?, newer.await?];
        assert!(!newer_read_ran.load(std::sync::atomic::Ordering::SeqCst));
        let cached = cache
            .lock()
            .await
            .ok_or("the read was cached")?
            .attestation
            .network_upgrade_schedule;
        for attestation in served {
            assert_eq!(attestation.network_upgrade_schedule, cached);
        }
        Ok(())
    }

    /// A miss queued behind a read slower than the reuse window reuses it.
    ///
    /// The window runs from the answer, not the request, so the waiting
    /// caller does not start another serial read.
    #[tokio::test]
    async fn a_miss_queued_behind_a_slow_read_reuses_its_answer()
    -> Result<(), Box<dyn std::error::Error>> {
        let cache = Arc::new(tokio::sync::Mutex::new(None));
        let (slow_started, slow_started_rx) = tokio::sync::oneshot::channel();
        let slow = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move {
                reuse_or_read(&cache, async move {
                    let _ = slow_started.send(());
                    tokio::time::sleep(FRESHNESS_REUSE + Duration::from_millis(100)).await;
                    read_with_revision(1)
                })
                .await
            }
        });
        slow_started_rx.await?;

        let queued_read_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let queued = reuse_or_read(&cache, {
            let queued_read_ran = Arc::clone(&queued_read_ran);
            async move {
                queued_read_ran.store(true, std::sync::atomic::Ordering::SeqCst);
                read_with_revision(2)
            }
        })
        .await;
        let slow = slow.await?;
        assert!(!queued_read_ran.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(
            queued.network_upgrade_schedule,
            slow.network_upgrade_schedule
        );
        let age = queued.freshness.age.ok_or("the read carries an age")?;
        assert!(age >= DATABASE_AGE + FRESHNESS_REUSE);
        Ok(())
    }
}
