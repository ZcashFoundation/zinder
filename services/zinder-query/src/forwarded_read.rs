//! Admission for wallet reads that a reader forwards to its node, and the
//! verified transaction bytes those reads share.
//!
//! Two layers bound forwarded work. The first is a budget of node calls:
//! each forwarded read holds a slot only while one call to the node runs, so
//! a slow client never keeps a node slot. Transaction lookups, address UTXO
//! lookups, and address history pages each have a reserved floor of that
//! budget and a cap, and share the rest. The second layer bounds what a
//! forwarded response holds while the client reads it: unspent-output
//! response bodies and open address-history streams. A request takes its
//! response slot before any node slot and never holds a node slot while it
//! waits for a response slot, so the layers cannot wait on each other.
//!
//! Each kind waits for a slot in arrival order up to the configured wait, and
//! is refused when the wait ends or when its waiting places are full.

mod slot_pool;
mod transaction_bytes;

#[cfg(test)]
mod tests;

use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc, time::Duration};

use thiserror::Error;
use tokio::{task::JoinHandle, time::Instant};
use tokio_util::sync::{CancellationToken, DropGuard};
use zinder_source::{
    MAX_MINED_TRANSACTION_BATCH_SIZE, SourceError, SourceFailureClass, ZebraJsonRpcSource,
};

use crate::{MinedTransactionDigest, QueryError};
use slot_pool::{ClassShare, PoolSlot, SlotPool};
use transaction_bytes::TransactionBytes;

/// Default node calls that forwarded reads run at once, per process.
///
/// It stays well below Zebra's default limit of 100 JSON-RPC connections,
/// which ingest and other readers of the same node share.
pub const DEFAULT_FORWARDED_READ_MAX_CONCURRENT: NonZeroU32 = NonZeroU32::MIN.saturating_add(31);

/// Most node calls an operator may let forwarded reads run at once.
pub const MAX_FORWARDED_READ_MAX_CONCURRENT: NonZeroU32 = NonZeroU32::MIN.saturating_add(255);

/// Default time a forwarded read waits for a slot before it is refused.
pub const DEFAULT_FORWARDED_READ_WAIT: Duration = Duration::from_secs(10);

/// Longest wait for a slot an operator may configure.
pub const MAX_FORWARDED_READ_WAIT: Duration = Duration::from_secs(30);

/// Default requests that may wait for each slot of a kind's cap.
///
/// At 64 waiters per slot, the 8-slot UTXO cap holds up to 512 waiting calls,
/// enough for 256 concurrent wallets issuing paired UTXO lookups to queue and
/// drain well inside [`DEFAULT_FORWARDED_READ_WAIT`].
pub const DEFAULT_FORWARDED_READ_WAITERS_PER_SLOT: NonZeroU32 = NonZeroU32::MIN.saturating_add(63);

/// Most requests an operator may let wait for each slot of a kind's cap.
pub const MAX_FORWARDED_READ_WAITERS_PER_SLOT: NonZeroU32 = NonZeroU32::MIN.saturating_add(255);

/// Default size of the verified transaction byte cache: 64 MiB.
pub const DEFAULT_FORWARDED_TRANSACTION_CACHE_BYTES: u64 = 64 * 1024 * 1024;

/// Same-block miss threshold for verified `getblock` coalescing.
///
/// When at least this many distinct cold misses share one block, the batch
/// tries a single verified `getblock` before falling back to batched
/// `getrawtransaction`.
const SAME_BLOCK_GETBLOCK_MIN_TXS: usize = 8;

/// Decoded byte threshold at or above which SHA-256 verification of a batch
/// runs on the blocking pool instead of inline on an async worker.
const BLOCKING_DIGEST_VERIFY_THRESHOLD_BYTES: usize = 64 * 1024;

/// Largest verified transaction byte cache an operator may configure: 1 GiB.
pub const MAX_FORWARDED_TRANSACTION_CACHE_BYTES: u64 = 1024 * 1024 * 1024;

/// Longest a forwarded address-history request runs, from its first node
/// call through the last row of its stream.
pub const FORWARDED_HISTORY_DEADLINE: Duration = Duration::from_mins(1);

/// Default unspent-output response bodies held at once.
///
/// One decoded body keeps at most [`MAX_FORWARDED_UTXO_RESPONSE_BYTES`], so
/// 48 bodies keep under 2.5 GiB even when every request names an address at
/// the row cap. With the default waiting places full of the largest requests,
/// that is under 4.75 GiB of the default 8 GiB serving container. A wallet body of a few outputs keeps about a kilobyte. Node replies still
/// being decoded are bounded separately by the node-call budget.
pub const DEFAULT_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT: NonZeroU32 =
    NonZeroU32::MIN.saturating_add(47);

/// Most unspent-output response bodies an operator may let be held at once.
pub const MAX_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT: NonZeroU32 =
    NonZeroU32::MIN.saturating_add(2_047);

/// Wallets that start at once whose forwarded requests the default response
/// pools queue without a refusal.
///
/// A starting wallet opens two requests of a kind together, so each pool's
/// default waiting places hold twice this burst.
const WALLET_STARTUP_BURST: u32 = 512;

/// Default requests that may wait for an unspent-output response slot.
///
/// It holds a burst of 512 wallets that each open two UTXO streams.
pub const DEFAULT_FORWARDED_UTXO_RESPONSE_MAX_WAITERS: u32 = 2 * WALLET_STARTUP_BURST;

/// Default address-history streams open at once.
///
/// History pages run at most 16 node calls at the default budget, so more
/// open streams would only move the queue to the node-call budget.
pub const DEFAULT_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT: NonZeroU32 =
    NonZeroU32::MIN.saturating_add(31);

/// Most address-history streams an operator may let be open at once.
pub const MAX_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT: NonZeroU32 =
    NonZeroU32::MIN.saturating_add(1_023);

/// Default requests that may wait for an address-history stream slot.
///
/// It holds a burst of 512 wallets that each open two address-history
/// streams.
pub const DEFAULT_FORWARDED_HISTORY_STREAM_MAX_WAITERS: u32 = 2 * WALLET_STARTUP_BURST;

/// Most requests an operator may let wait for one response pool.
///
/// A waiting request holds its parsed request but no response body. A UTXO
/// request may name 10,000 addresses. With post-quantum addresses, the
/// largest, it keeps at most 2.25 MiB, so a full queue of 2,048 keeps at most
/// 4.5 GiB of requests. The queue stays short enough to scan when a waiter
/// leaves.
pub const MAX_FORWARDED_RESPONSE_MAX_WAITERS: u32 = 2_048;

/// Most bytes one decoded unspent-output response body keeps.
///
/// A body near the 100,000-row response cap keeps about 50 MB at its peak,
/// allocator rounding included, when post-quantum replies with small values
/// are held with their encoded message. The bound starts once the node reply
/// is decoded; the reply's JSON and its parse happen under a node-call slot.
pub const MAX_FORWARDED_UTXO_RESPONSE_BYTES: u64 = 52 * 1024 * 1024;

const UTXO_RESPONSE_LIMIT: ResponseLimit = ResponseLimit {
    active: DEFAULT_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT,
    waiters: DEFAULT_FORWARDED_UTXO_RESPONSE_MAX_WAITERS,
};

const HISTORY_STREAM_LIMIT: ResponseLimit = ResponseLimit {
    active: DEFAULT_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT,
    waiters: DEFAULT_FORWARDED_HISTORY_STREAM_MAX_WAITERS,
};

/// How often a [`ForwardedReadLimit`] logs the refusals since its last
/// warning.
pub const FORWARDED_READ_REFUSAL_WARNING_INTERVAL: Duration = Duration::from_secs(30);

/// How many responses of one kind are held at once, and how many requests
/// may wait for one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ResponseLimit {
    active: NonZeroU32,
    waiters: u32,
}

const ACTIVE_GAUGE: &str = "zinder_forwarded_read_active";
const QUEUED_GAUGE: &str = "zinder_forwarded_read_queued";
const WAIT_HISTOGRAM: &str = "zinder_forwarded_read_wait_duration_seconds";
const REFUSALS_COUNTER: &str = "zinder_forwarded_read_refusals_total";
const CACHE_LOOKUPS_COUNTER: &str = "zinder_forwarded_transaction_cache_lookups_total";

/// Settings of a [`ForwardedReadLimit`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForwardedReadConfig {
    max_concurrent: NonZeroU32,
    wait: Duration,
    waiters_per_slot: NonZeroU32,
    transaction_cache_bytes: u64,
    utxo_responses: ResponseLimit,
    history_streams: ResponseLimit,
}

impl Default for ForwardedReadConfig {
    fn default() -> Self {
        Self {
            max_concurrent: DEFAULT_FORWARDED_READ_MAX_CONCURRENT,
            wait: DEFAULT_FORWARDED_READ_WAIT,
            waiters_per_slot: DEFAULT_FORWARDED_READ_WAITERS_PER_SLOT,
            transaction_cache_bytes: DEFAULT_FORWARDED_TRANSACTION_CACHE_BYTES,
            utxo_responses: UTXO_RESPONSE_LIMIT,
            history_streams: HISTORY_STREAM_LIMIT,
        }
    }
}

impl ForwardedReadConfig {
    /// Validates operator settings, taking the default for each one unset.
    ///
    /// # Errors
    ///
    /// Returns the first setting outside its accepted range.
    pub fn resolve(
        max_concurrent: Option<u32>,
        wait_ms: Option<u64>,
        waiters_per_slot: Option<u32>,
        transaction_cache_bytes: Option<u64>,
    ) -> Result<Self, ForwardedReadConfigError> {
        let defaults = Self::default();
        let max_concurrent = match max_concurrent {
            None => defaults.max_concurrent,
            Some(configured) => NonZeroU32::new(configured)
                .filter(|slots| *slots <= MAX_FORWARDED_READ_MAX_CONCURRENT)
                .ok_or(ForwardedReadConfigError::MaxConcurrent)?,
        };
        let wait = match wait_ms {
            None => defaults.wait,
            Some(configured) => Some(Duration::from_millis(configured))
                .filter(|wait| *wait <= MAX_FORWARDED_READ_WAIT)
                .ok_or(ForwardedReadConfigError::Wait)?,
        };
        let waiters_per_slot = match waiters_per_slot {
            None => defaults.waiters_per_slot,
            Some(configured) => NonZeroU32::new(configured)
                .filter(|waiters| *waiters <= MAX_FORWARDED_READ_WAITERS_PER_SLOT)
                .ok_or(ForwardedReadConfigError::WaitersPerSlot)?,
        };
        let transaction_cache_bytes = match transaction_cache_bytes {
            None => defaults.transaction_cache_bytes,
            Some(configured) if configured <= MAX_FORWARDED_TRANSACTION_CACHE_BYTES => configured,
            Some(_) => return Err(ForwardedReadConfigError::TransactionCacheBytes),
        };
        Ok(Self {
            max_concurrent,
            wait,
            waiters_per_slot,
            transaction_cache_bytes,
            ..defaults
        })
    }

    /// Validates the operator's response pool of `kind`, keeping the current
    /// value of each setting unset.
    ///
    /// `max_concurrent` bounds the responses held at once and must be
    /// nonzero. `max_waiters` bounds the requests waiting for one; zero
    /// refuses a request at once when every slot is taken.
    ///
    /// # Errors
    ///
    /// Returns the first setting outside its accepted range.
    pub fn resolve_response_limit(
        self,
        kind: ForwardedResponseKind,
        max_concurrent: Option<u32>,
        max_waiters: Option<u32>,
    ) -> Result<Self, ForwardedReadConfigError> {
        let (current, max_active, active_error, waiters_error) = match kind {
            ForwardedResponseKind::UtxoResponse => (
                self.utxo_responses,
                MAX_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT,
                ForwardedReadConfigError::UtxoResponseMaxConcurrent,
                ForwardedReadConfigError::UtxoResponseMaxWaiters,
            ),
            ForwardedResponseKind::HistoryStream => (
                self.history_streams,
                MAX_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT,
                ForwardedReadConfigError::HistoryStreamMaxConcurrent,
                ForwardedReadConfigError::HistoryStreamMaxWaiters,
            ),
        };
        let active = match max_concurrent {
            None => current.active,
            Some(configured) => NonZeroU32::new(configured)
                .filter(|active| *active <= max_active)
                .ok_or(active_error)?,
        };
        let waiters = match max_waiters {
            None => current.waiters,
            Some(configured) if configured <= MAX_FORWARDED_RESPONSE_MAX_WAITERS => configured,
            Some(_) => return Err(waiters_error),
        };
        Ok(self.with_response_limit(kind, active, waiters))
    }

    /// Returns these settings with at most `active` responses of `kind` held
    /// at once and at most `waiters` requests waiting for one, without the
    /// operator bounds [`Self::resolve_response_limit`] applies.
    #[must_use]
    pub const fn with_response_limit(
        self,
        kind: ForwardedResponseKind,
        active: NonZeroU32,
        waiters: u32,
    ) -> Self {
        let limit = ResponseLimit { active, waiters };
        match kind {
            ForwardedResponseKind::UtxoResponse => Self {
                utxo_responses: limit,
                ..self
            },
            ForwardedResponseKind::HistoryStream => Self {
                history_streams: limit,
                ..self
            },
        }
    }

    /// Responses of `kind` held at once.
    #[must_use]
    pub const fn response_max_concurrent(&self, kind: ForwardedResponseKind) -> NonZeroU32 {
        self.response_limit(kind).active
    }

    /// Requests that may wait for a response slot of `kind`.
    #[must_use]
    pub const fn response_max_waiters(&self, kind: ForwardedResponseKind) -> u32 {
        self.response_limit(kind).waiters
    }

    const fn response_limit(&self, kind: ForwardedResponseKind) -> ResponseLimit {
        match kind {
            ForwardedResponseKind::UtxoResponse => self.utxo_responses,
            ForwardedResponseKind::HistoryStream => self.history_streams,
        }
    }

    /// Node calls forwarded reads run at once.
    #[must_use]
    pub const fn max_concurrent(&self) -> NonZeroU32 {
        self.max_concurrent
    }

    /// Longest a forwarded read waits for a slot.
    #[must_use]
    pub const fn wait(&self) -> Duration {
        self.wait
    }

    /// Requests that may wait for each slot of a kind's cap.
    #[must_use]
    pub const fn waiters_per_slot(&self) -> NonZeroU32 {
        self.waiters_per_slot
    }

    /// Size of the verified transaction byte cache; zero disables it.
    #[must_use]
    pub const fn transaction_cache_bytes(&self) -> u64 {
        self.transaction_cache_bytes
    }
}

/// A forwarded-read setting outside its accepted range.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[non_exhaustive]
pub enum ForwardedReadConfigError {
    /// The node-call budget is zero or too large.
    #[error("forwarded_read_max_concurrent must be in 1..={MAX_FORWARDED_READ_MAX_CONCURRENT}")]
    MaxConcurrent,
    /// The slot wait is too long.
    #[error("forwarded_read_wait_ms must be in 0..={}", MAX_FORWARDED_READ_WAIT.as_millis())]
    Wait,
    /// The waiters per slot are zero or too many.
    #[error("forwarded_read_waiters_per_slot must be in 1..={MAX_FORWARDED_READ_WAITERS_PER_SLOT}")]
    WaitersPerSlot,
    /// The transaction cache is too large.
    #[error(
        "forwarded_transaction_cache_bytes must be in 0..={MAX_FORWARDED_TRANSACTION_CACHE_BYTES}"
    )]
    TransactionCacheBytes,
    /// The unspent-output response bodies held at once are zero or too many.
    #[error(
        "forwarded_utxo_response_max_concurrent must be in 1..={MAX_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT}"
    )]
    UtxoResponseMaxConcurrent,
    /// Too many requests may wait for an unspent-output response slot.
    #[error(
        "forwarded_utxo_response_max_waiters must be in 0..={MAX_FORWARDED_RESPONSE_MAX_WAITERS}"
    )]
    UtxoResponseMaxWaiters,
    /// The address-history streams open at once are zero or too many.
    #[error(
        "forwarded_history_stream_max_concurrent must be in 1..={MAX_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT}"
    )]
    HistoryStreamMaxConcurrent,
    /// Too many requests may wait for an address-history stream slot.
    #[error(
        "forwarded_history_stream_max_waiters must be in 0..={MAX_FORWARDED_RESPONSE_MAX_WAITERS}"
    )]
    HistoryStreamMaxWaiters,
}

/// What a forwarded node call reads, which sets its share of the node-call
/// budget.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ForwardedReadKind {
    /// Mined transaction bytes, for `GetTransaction`.
    Transaction,
    /// Unspent outputs of transparent addresses, including balance lookups.
    Utxo,
    /// Address history pages and mined transaction bytes of address history rows.
    History,
}

impl ForwardedReadKind {
    const ALL: [Self; 3] = [Self::Transaction, Self::Utxo, Self::History];

    const fn class(self) -> usize {
        match self {
            Self::Transaction => 0,
            Self::Utxo => 1,
            Self::History => 2,
        }
    }

    /// The `kind` metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Transaction => "transaction",
            Self::Utxo => "utxo",
            Self::History => "history",
        }
    }

    /// Parts of 32 that the kind reserves and may hold at most.
    const fn proportions(self) -> (u32, u32) {
        match self {
            Self::Transaction => (12, 24),
            Self::Utxo => (4, 8),
            Self::History => (4, 16),
        }
    }
}

/// A forwarded response that holds memory or a stream while its client reads
/// it.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ForwardedResponseKind {
    /// An unspent-output response body.
    UtxoResponse,
    /// An open address-history stream.
    HistoryStream,
}

impl ForwardedResponseKind {
    /// The `kind` metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::UtxoResponse => "utxo_response",
            Self::HistoryStream => "history_stream",
        }
    }
}

/// The configuration section that bounds a [`ForwardedReadLimit`], whose
/// keys its refusal warnings name.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ForwardedReadConfigSection {
    /// `[query]`, for native wallet serving.
    Query,
    /// `[lightwalletd]`, for lightwalletd-compatible serving.
    Compat,
}

impl ForwardedReadConfigSection {
    /// The key that bounds node-call refusals for `reason`.
    const fn node_call_key(self, reason: RefusalReason) -> &'static str {
        match (self, reason) {
            (Self::Query, RefusalReason::WaitersFull) => "query.forwarded_read_waiters_per_slot",
            (Self::Compat, RefusalReason::WaitersFull) => {
                "lightwalletd.forwarded_read_waiters_per_slot"
            }
            (Self::Query, RefusalReason::WaitTimeout | RefusalReason::NodeRateLimited) => {
                "query.forwarded_read_wait_ms"
            }
            (Self::Compat, RefusalReason::WaitTimeout | RefusalReason::NodeRateLimited) => {
                "lightwalletd.forwarded_read_wait_ms"
            }
        }
    }

    /// The key that bounds response refusals of `kind` for `reason`.
    ///
    /// Only `[lightwalletd]` configures response pools, so their waiting places are
    /// always named there.
    const fn response_key(
        self,
        kind: ForwardedResponseKind,
        reason: RefusalReason,
    ) -> &'static str {
        match (kind, reason) {
            (ForwardedResponseKind::UtxoResponse, RefusalReason::WaitersFull) => {
                "lightwalletd.forwarded_utxo_response_max_waiters"
            }
            (ForwardedResponseKind::HistoryStream, RefusalReason::WaitersFull) => {
                "lightwalletd.forwarded_history_stream_max_waiters"
            }
            (
                ForwardedResponseKind::UtxoResponse | ForwardedResponseKind::HistoryStream,
                RefusalReason::WaitTimeout | RefusalReason::NodeRateLimited,
            ) => self.node_call_key(RefusalReason::WaitTimeout),
        }
    }
}

/// Why a forwarded read was refused, as the refusal counter labels it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RefusalReason {
    WaitersFull,
    WaitTimeout,
    NodeRateLimited,
}

impl RefusalReason {
    const ALL: [Self; 3] = [Self::WaitersFull, Self::WaitTimeout, Self::NodeRateLimited];

    const fn label(self) -> &'static str {
        match self {
            Self::WaitersFull => "waiters_full",
            Self::WaitTimeout => "wait_timeout",
            Self::NodeRateLimited => "node_rate_limited",
        }
    }
}

/// A forwarded read refused because its kind's slots stayed taken through
/// the wait or its waiting places were full.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error(
    "forwarded {kind} reads are at their limit of {max_concurrent} at once; retry with backoff"
)]
pub struct ForwardedReadRefused {
    kind: &'static str,
    max_concurrent: u32,
}

impl ForwardedReadRefused {
    /// The `kind` metric label of the refused read.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        self.kind
    }

    /// Most reads of the refused kind that run at once.
    #[must_use]
    pub const fn max_concurrent(&self) -> u32 {
        self.max_concurrent
    }
}

impl From<ForwardedReadRefused> for QueryError {
    fn from(refused: ForwardedReadRefused) -> Self {
        Self::ForwardedReadLimitReached {
            kind: refused.kind,
            max_concurrent: refused.max_concurrent,
        }
    }
}

/// Why verified mined transaction bytes could not be read from the node.
#[derive(Clone, Debug, Error)]
#[non_exhaustive]
pub enum ForwardedTransactionError {
    /// The node-call budget refused the read.
    #[error(transparent)]
    Refused(#[from] ForwardedReadRefused),
    /// The node reports the transaction mined in a block other than the
    /// served one.
    #[error("node does not mine the transaction in the served block; retry with backoff")]
    OutsideServedView,
    /// The node returned no transaction the served block mines: a pruned
    /// node no longer stores its body, or the node has not reached or no
    /// longer holds the block. The store's location stays authoritative, so
    /// this is never an absence.
    #[error("node did not return the body of a transaction the served block mines")]
    BodyNotReturned {
        /// Where the served chain mines the transaction.
        location: zinder_core::TransactionLocation,
    },
    /// The node returned bytes other than the ones ingest committed.
    #[error("node transaction bytes differ from the bytes committed to the served chain")]
    DigestMismatch,
    /// The node call failed.
    #[error("{0}")]
    Node(Arc<SourceError>),
}

impl From<ForwardedTransactionError> for QueryError {
    fn from(error: ForwardedTransactionError) -> Self {
        match error {
            ForwardedTransactionError::Refused(refused) => refused.into(),
            ForwardedTransactionError::OutsideServedView => {
                Self::Node(SourceError::NodeUnavailable {
                    reason: error.to_string(),
                })
            }
            ForwardedTransactionError::BodyNotReturned { location } => {
                Self::TransactionBodyUnavailable {
                    transaction_id: location.transaction_id,
                    block_height: location.block_height,
                }
            }
            ForwardedTransactionError::DigestMismatch => Self::ArtifactCorrupt {
                family: zinder_store::ArtifactFamily::TransactionLocation,
                reason: error.to_string(),
            },
            ForwardedTransactionError::Node(source) => Self::Node(owned_source_error(source)),
        }
    }
}

/// Takes `error` back from a result that coalesced callers shared, or rebuilds
/// an equivalent one when another caller still holds it.
///
/// The rebuilt error keeps the failure class and message of the original, so
/// every caller maps it to the same status.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "variants without their own failure class keep their message as an unavailable node"
)]
pub(crate) fn owned_source_error(error: Arc<SourceError>) -> SourceError {
    Arc::try_unwrap(error).unwrap_or_else(|shared| match &*shared {
        SourceError::NodeRateLimited { operation } => SourceError::NodeRateLimited { operation },
        SourceError::SourceProtocolMismatch { reason } => {
            SourceError::SourceProtocolMismatch { reason }
        }
        SourceError::InvalidRawTransactionHex { source } => {
            SourceError::InvalidRawTransactionHex { source: *source }
        }
        SourceError::SourceResponseTooLarge {
            operation,
            max_response_bytes,
        } => SourceError::SourceResponseTooLarge {
            operation,
            max_response_bytes: *max_response_bytes,
        },
        SourceError::NodeResponseTooLarge { operation, reason } => {
            SourceError::NodeResponseTooLarge {
                operation,
                reason: reason.clone(),
            }
        }
        SourceError::TransparentAddressRowLimitExceeded {
            operation,
            max_rows,
        } => SourceError::TransparentAddressRowLimitExceeded {
            operation,
            max_rows: *max_rows,
        },
        SourceError::TransparentAddressIndexesUnavailable { reason } => {
            SourceError::TransparentAddressIndexesUnavailable {
                reason: reason.clone(),
            }
        }
        SourceError::TransparentAddressUnreadableByNode { reason } => {
            SourceError::TransparentAddressUnreadableByNode {
                reason: reason.clone(),
            }
        }
        SourceError::BlockCommittedDuringRead { operation, reason } => {
            SourceError::BlockCommittedDuringRead {
                operation,
                reason: reason.clone(),
            }
        }
        SourceError::ChainTipChangedDuringFetch {
            operation,
            attempts,
        } => SourceError::ChainTipChangedDuringFetch {
            operation,
            attempts: *attempts,
        },
        SourceError::NodeCapabilityMissing { capability } => SourceError::NodeCapabilityMissing {
            capability: *capability,
        },
        SourceError::HistoricalTreeStateUnavailable { height, reason } => {
            SourceError::HistoricalTreeStateUnavailable {
                height: *height,
                reason: reason.clone(),
            }
        }
        SourceError::HistoricalBlockBodyUnavailable { height, reason } => {
            SourceError::HistoricalBlockBodyUnavailable {
                height: *height,
                reason: reason.clone(),
            }
        }
        SourceError::HistoricalSubtreeRootsUnavailable {
            protocol,
            start_index,
            reason,
        } => SourceError::HistoricalSubtreeRootsUnavailable {
            protocol: *protocol,
            start_index: *start_index,
            reason: reason.clone(),
        },
        other => SourceError::NodeUnavailable {
            reason: other.to_string(),
        },
    })
}

/// Bounds the reads a process forwards to its node and holds the verified
/// transaction bytes they share.
///
/// Clones share one budget, one queue per kind, and one cache.
#[derive(Clone)]
pub struct ForwardedReadLimit {
    inner: Arc<LimitInner>,
}

struct LimitInner {
    config: ForwardedReadConfig,
    node_calls: Arc<SlotPool>,
    utxo_responses: Arc<SlotPool>,
    history_streams: Arc<SlotPool>,
    transactions: TransactionBytes,
}

impl std::fmt::Debug for ForwardedReadLimit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ForwardedReadLimit")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Default for ForwardedReadLimit {
    fn default() -> Self {
        Self::new(ForwardedReadConfig::default())
    }
}

impl ForwardedReadLimit {
    /// Builds the budget, queues, and cache `config` describes, and reports
    /// every kind's gauges and refusal counters at zero.
    #[must_use]
    pub fn new(config: ForwardedReadConfig) -> Self {
        let (shares, elastic) = node_call_shares(config);
        for outcome in ["hit", "coalesced", "miss"] {
            metrics::counter!(CACHE_LOOKUPS_COUNTER, "outcome" => outcome).increment(0);
        }
        let response_pool = |kind: ForwardedResponseKind, limit: ResponseLimit| {
            SlotPool::new(
                &[ClassShare {
                    label: kind.label(),
                    reserved: limit.active.get(),
                    cap: limit.active.get(),
                    max_waiters: usize::try_from(limit.waiters).unwrap_or(usize::MAX),
                }],
                0,
            )
        };
        Self {
            inner: Arc::new(LimitInner {
                config,
                node_calls: SlotPool::new(&shares, elastic),
                utxo_responses: response_pool(
                    ForwardedResponseKind::UtxoResponse,
                    config.utxo_responses,
                ),
                history_streams: response_pool(
                    ForwardedResponseKind::HistoryStream,
                    config.history_streams,
                ),
                transactions: TransactionBytes::new(
                    usize::try_from(config.transaction_cache_bytes).unwrap_or(usize::MAX),
                ),
            }),
        }
    }

    /// Returns the settings this limit was built from.
    #[must_use]
    pub fn config(&self) -> ForwardedReadConfig {
        self.inner.config
    }

    /// Returns the most node calls `kind` may hold at once under this budget.
    #[must_use]
    pub fn max_concurrent(&self, kind: ForwardedReadKind) -> NonZeroU32 {
        self.inner
            .node_calls
            .share(kind.class())
            .and_then(|share| NonZeroU32::new(share.cap))
            .unwrap_or(NonZeroU32::MIN)
    }

    /// Spawns the task that logs this limit's refusals, and returns it with
    /// the guard that stops it.
    ///
    /// Every [`FORWARDED_READ_REFUSAL_WARNING_INTERVAL`] it logs one
    /// `forwarded_read_refused` warning for each kind and reason refused since
    /// the last warning, naming the key of `section` that bounds it. It stops
    /// once `stop` is cancelled or the guard drops, whichever comes first, and
    /// then logs the refusals left.
    ///
    /// Pass the token cancelled once the server has drained, so refusals
    /// during the drain are logged too. Hold the guard in the future that owns
    /// the server, so the task cannot outlive that future when it returns
    /// early or is dropped before `stop` is cancelled.
    #[must_use = "supervise the warning task and hold its guard while the server runs"]
    pub fn spawn_refusal_warnings(
        &self,
        section: ForwardedReadConfigSection,
        stop: &CancellationToken,
    ) -> (JoinHandle<()>, DropGuard) {
        let stop = stop.child_token();
        let guard = stop.clone().drop_guard();
        let limit = self.clone();
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval_at(
                Instant::now() + FORWARDED_READ_REFUSAL_WARNING_INTERVAL,
                FORWARDED_READ_REFUSAL_WARNING_INTERVAL,
            );
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    _ = ticks.tick() => limit.warn_refusals(section),
                }
            }
            limit.warn_refusals(section);
        });
        (task, guard)
    }

    /// Logs one warning for each kind and reason refused since the last call.
    fn warn_refusals(&self, section: ForwardedReadConfigSection) {
        let node_calls = ForwardedReadKind::ALL.map(|kind| {
            let refusals = self.inner.node_calls.take_refusals(kind.class());
            (
                kind.label(),
                refusals.map(|(reason, count)| (reason, count, section.node_call_key(reason))),
            )
        });
        let responses = [
            (
                ForwardedResponseKind::UtxoResponse,
                &self.inner.utxo_responses,
            ),
            (
                ForwardedResponseKind::HistoryStream,
                &self.inner.history_streams,
            ),
        ]
        .map(|(kind, pool)| {
            let refusals = pool.take_refusals(0);
            (
                kind.label(),
                refusals.map(|(reason, count)| (reason, count, section.response_key(kind, reason))),
            )
        });
        for (kind, refusals) in node_calls.into_iter().chain(responses) {
            for (reason, count, config_key) in refusals {
                if count > 0 {
                    tracing::warn!(
                        target: "zinder::wallet_serving",
                        event = "forwarded_read_refused",
                        kind,
                        reason = reason.label(),
                        count,
                        config_key,
                        "forwarded reads were refused for want of a slot; config_key names the setting that bounds them"
                    );
                }
            }
        }
    }

    /// Returns when a read starting now stops waiting for a slot.
    #[must_use]
    pub fn deadline(&self) -> Instant {
        Instant::now() + self.inner.config.wait
    }

    /// Runs `call` under a node-call slot of `kind`, waiting for one in
    /// arrival order until `deadline`, and returns the slot once the call
    /// returns.
    ///
    /// A call the node refuses with HTTP 429 is counted as a refusal with
    /// reason `node_rate_limited`.
    ///
    /// # Errors
    ///
    /// Returns [`ForwardedReadRefused`] without calling the node when no slot
    /// frees before `deadline` or the kind's waiting places are full.
    pub async fn node_call<T>(
        &self,
        kind: ForwardedReadKind,
        deadline: Instant,
        call: impl Future<Output = Result<T, SourceError>>,
    ) -> Result<Result<T, SourceError>, ForwardedReadRefused> {
        let slot = self.node_call_slot(kind, deadline).await?;
        let outcome = call.await;
        drop(slot);
        record_rate_limit(kind, &outcome);
        Ok(outcome)
    }

    async fn node_call_slot(
        &self,
        kind: ForwardedReadKind,
        deadline: Instant,
    ) -> Result<PoolSlot, ForwardedReadRefused> {
        let pool = &self.inner.node_calls;
        pool.acquire(kind.class(), deadline)
            .await
            .map_err(|_| ForwardedReadRefused {
                kind: kind.label(),
                max_concurrent: pool.share(kind.class()).map_or(0, |share| share.cap),
            })
    }

    /// Takes a response slot of `kind`, waiting for one in arrival order
    /// until `deadline`. The slot is held until the returned permit drops.
    ///
    /// Take it before any node call of the same request, so a request never
    /// holds a node-call slot while it waits for a response slot.
    ///
    /// # Errors
    ///
    /// Returns [`ForwardedReadRefused`] when no slot frees before `deadline`
    /// or the kind's waiting places are full.
    pub async fn admit_response(
        &self,
        kind: ForwardedResponseKind,
        deadline: Instant,
    ) -> Result<ForwardedResponsePermit, ForwardedReadRefused> {
        let pool = match kind {
            ForwardedResponseKind::UtxoResponse => &self.inner.utxo_responses,
            ForwardedResponseKind::HistoryStream => &self.inner.history_streams,
        };
        pool.acquire(0, deadline)
            .await
            .map(|slot| ForwardedResponsePermit { _slot: slot })
            .map_err(|_| ForwardedReadRefused {
                kind: kind.label(),
                max_concurrent: pool.share(0).map_or(0, |share| share.cap),
            })
    }

    /// Returns the cached verified bytes of `mined`, without contacting the
    /// node, or `None` when they are not cached.
    #[must_use]
    pub fn cached_transaction(&self, mined: &MinedTransactionDigest) -> Option<Arc<[u8]>> {
        self.inner.transactions.cached(mined)
    }

    /// Returns the bytes of `mined` that the node reports mined in its served
    /// block, verified against the digest ingest committed.
    ///
    /// Cached bytes are returned without contacting the node or taking a
    /// slot. Otherwise concurrent callers of the same `kind` for the same
    /// transaction and digest share one node call, run under a `kind` slot
    /// that the first caller waits for until `deadline`; a caller of `kind`
    /// that joins it shares that wait, a caller that leaves does not cancel
    /// the call for the others, and a waiting caller takes verified bytes
    /// another kind caches while it waits. `deadline` bounds only the wait
    /// for a slot, never the node call. Verified bytes are cached across all
    /// kinds; failures are not.
    ///
    /// # Errors
    ///
    /// Returns [`ForwardedTransactionError::Refused`] when no slot frees
    /// before `deadline`, [`ForwardedTransactionError::BodyNotReturned`] when
    /// the node returns no such transaction,
    /// [`ForwardedTransactionError::OutsideServedView`] when the node mines
    /// it in another block,
    /// [`ForwardedTransactionError::DigestMismatch`] when its bytes differ,
    /// and [`ForwardedTransactionError::Node`] when the call fails.
    pub async fn mined_transaction_bytes(
        &self,
        node: &ZebraJsonRpcSource,
        mined: MinedTransactionDigest,
        kind: ForwardedReadKind,
        deadline: Instant,
    ) -> Result<Arc<[u8]>, ForwardedTransactionError> {
        let fetch = match self.inner.transactions.lookup(mined, kind, || {
            let limit = self.clone();
            let node = node.clone();
            async move { limit.fetch_verified(&node, mined, kind, deadline).await }
        }) {
            transaction_bytes::Lookup::Cached(bytes) => return Ok(bytes),
            transaction_bytes::Lookup::Fetch(fetch) => fetch,
        };
        fetch.await
    }

    /// Returns verified bytes for every transaction in `mined_transactions`,
    /// preserving exact input order.
    ///
    /// Cache hits and in-flight single-flight entries of the same `kind` are
    /// resolved without new node calls. Distinct cold misses share bounded
    /// JSON-RPC array batches ([`MAX_MINED_TRANSACTION_BATCH_SIZE`]), and when
    /// eight or more distinct cold misses belong to the same block they are
    /// coalesced into a single verified `getblock` request (falling back to
    /// batched `getrawtransaction` on non-rate-limit failures or missing
    /// entries).
    pub async fn mined_transaction_bytes_batch(
        &self,
        node: &ZebraJsonRpcSource,
        mined_transactions: &[MinedTransactionDigest],
        kind: ForwardedReadKind,
        deadline: Instant,
    ) -> Vec<Result<Arc<[u8]>, ForwardedTransactionError>> {
        match mined_transactions {
            [] => return Vec::new(),
            [single] => {
                return vec![
                    self.mined_transaction_bytes(node, *single, kind, deadline)
                        .await,
                ];
            }
            _ => {}
        }
        let lookups = self
            .inner
            .transactions
            .lookup_batch(mined_transactions, kind, |misses| {
                let limit = self.clone();
                let node = node.clone();
                async move {
                    limit
                        .fetch_verified_batch(&node, misses, kind, deadline)
                        .await
                }
            });
        let mut results = Vec::with_capacity(lookups.len());
        for lookup in lookups {
            match lookup {
                transaction_bytes::Lookup::Cached(bytes) => results.push(Ok(bytes)),
                transaction_bytes::Lookup::Fetch(fetch) => results.push(fetch.await),
            }
        }
        results
    }

    async fn fetch_verified_batch(
        &self,
        node: &ZebraJsonRpcSource,
        misses: Vec<MinedTransactionDigest>,
        kind: ForwardedReadKind,
        deadline: Instant,
    ) -> Vec<BatchOutcome> {
        let mut outcomes: Vec<Option<BatchOutcome>> = vec![None; misses.len()];

        // Group distinct cold misses by block ID so dense same-block misses
        // can coalesce into one verified `getblock` request.
        let mut by_block: BTreeMap<(u32, [u8; 32]), Vec<usize>> = BTreeMap::new();
        for (index, mined) in misses.iter().enumerate() {
            by_block
                .entry((
                    mined.location.block_height.value(),
                    mined.location.block_hash.as_bytes(),
                ))
                .or_default()
                .push(index);
        }

        let context = BatchFetchContext {
            limit: self,
            node,
            misses: &misses,
            kind,
            deadline,
        };
        let mut remaining_indices = Vec::new();
        for ((block_height, block_hash), indices) in by_block {
            if indices.len() < SAME_BLOCK_GETBLOCK_MIN_TXS {
                remaining_indices.extend(indices);
                continue;
            }
            let block_id = zinder_core::BlockId::new(
                zinder_core::BlockHeight::new(block_height),
                zinder_core::BlockHash::from_bytes(block_hash),
            );
            context
                .fetch_block_group(block_id, indices, &mut outcomes, &mut remaining_indices)
                .await;
        }

        remaining_indices.sort_unstable();
        for chunk in remaining_indices.chunks(MAX_MINED_TRANSACTION_BATCH_SIZE) {
            context.fetch_raw_chunk(chunk, &mut outcomes).await;
        }

        outcomes
            .into_iter()
            .map(|entry| {
                entry.unwrap_or_else(|| {
                    Err(ForwardedTransactionError::Node(Arc::new(
                        SourceError::SourceProtocolMismatch {
                            reason: "batched transaction lookup omitted an entry",
                        },
                    )))
                })
            })
            .collect()
    }

    async fn fetch_verified(
        &self,
        node: &ZebraJsonRpcSource,
        mined: MinedTransactionDigest,
        kind: ForwardedReadKind,
        deadline: Instant,
    ) -> Result<Arc<[u8]>, ForwardedTransactionError> {
        let slot = match self.acquire_slot_or_cached(&mined, kind, deadline).await? {
            Ok(slot) => slot,
            Err(cached) => return Ok(cached),
        };
        let location = mined.location;
        let outcome = node
            .fetch_mined_transaction_bytes(location.transaction_id)
            .await;
        drop(slot);
        if let Err(error) = &outcome
            && error.upstream_classification() == SourceFailureClass::NodeRateLimited
        {
            metrics::counter!(
                REFUSALS_COUNTER,
                "kind" => kind.label(),
                "reason" => RefusalReason::NodeRateLimited.label(),
            )
            .increment(1);
        }
        let (block, bytes) = outcome
            .map_err(|error| ForwardedTransactionError::Node(Arc::new(error)))?
            .ok_or(ForwardedTransactionError::BodyNotReturned { location })?;
        if block != zinder_core::BlockId::new(location.block_height, location.block_hash) {
            return Err(ForwardedTransactionError::OutsideServedView);
        }
        if zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&bytes)
            != mined.serialized_bytes_digest
        {
            return Err(ForwardedTransactionError::DigestMismatch);
        }
        Ok(Arc::from(bytes))
    }

    async fn acquire_slot_or_cached(
        &self,
        mined: &MinedTransactionDigest,
        kind: ForwardedReadKind,
        deadline: Instant,
    ) -> Result<Result<PoolSlot, Arc<[u8]>>, ForwardedReadRefused> {
        let slot_future = self.node_call_slot(kind, deadline);
        tokio::pin!(slot_future);
        loop {
            let notified = self.inner.transactions.cache_populated().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(bytes) = self.inner.transactions.cached_without_metric(mined) {
                return Ok(Err(bytes));
            }
            tokio::select! {
                slot = &mut slot_future => {
                    let slot = slot?;
                    if let Some(bytes) = self.inner.transactions.cached_without_metric(mined) {
                        return Ok(Err(bytes));
                    }
                    return Ok(Ok(slot));
                }
                () = &mut notified => {}
            }
        }
    }
}

#[cfg(test)]
impl ForwardedReadLimit {
    /// Returns the node-call slots `kind` holds and the requests of `kind`
    /// waiting for one.
    pub(crate) fn node_call_counts(&self, kind: ForwardedReadKind) -> (u32, usize) {
        self.inner.node_calls.counts(kind.class())
    }
}

/// Counts a call the node refused with HTTP 429.
fn record_rate_limit<T>(kind: ForwardedReadKind, outcome: &Result<T, SourceError>) {
    if let Err(error) = outcome
        && error.upstream_classification() == SourceFailureClass::NodeRateLimited
    {
        metrics::counter!(
            REFUSALS_COUNTER,
            "kind" => kind.label(),
            "reason" => RefusalReason::NodeRateLimited.label(),
        )
        .increment(1);
    }
}

async fn verify_batch_digests(
    expected: Vec<MinedTransactionDigest>,
    entries: Vec<Option<Vec<u8>>>,
) -> Vec<Option<Result<Arc<[u8]>, ForwardedTransactionError>>> {
    let total_bytes = entries.iter().fold(0_usize, |sum, entry| {
        sum.saturating_add(entry.as_ref().map_or(0, Vec::len))
    });
    let count = expected.len();
    let verify = move || {
        expected
            .into_iter()
            .zip(entries)
            .map(|(mined, entry)| {
                let bytes = entry?;
                if zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&bytes)
                    != mined.serialized_bytes_digest
                {
                    return Some(Err(ForwardedTransactionError::DigestMismatch));
                }
                Some(Ok(Arc::from(bytes)))
            })
            .collect()
    };
    if total_bytes < BLOCKING_DIGEST_VERIFY_THRESHOLD_BYTES {
        verify()
    } else {
        match crate::run_abandonable_on_blocking_thread(verify).await {
            Ok(results) => results,
            Err(error) => {
                tracing::warn!(
                    target: "zinder::wallet_serving",
                    %error,
                    "blocking transaction digest verification failed; falling back to per-tx fetch"
                );
                vec![None; count]
            }
        }
    }
}

type BatchOutcome = Result<Arc<[u8]>, ForwardedTransactionError>;
type MinedBatchEntry = Result<Option<(zinder_core::BlockId, Vec<u8>)>, SourceError>;

struct BatchFetchContext<'a> {
    limit: &'a ForwardedReadLimit,
    node: &'a ZebraJsonRpcSource,
    misses: &'a [MinedTransactionDigest],
    kind: ForwardedReadKind,
    deadline: Instant,
}

impl BatchFetchContext<'_> {
    /// Acquires a node-call slot for `active` batch miss indices, resolving
    /// any entries populated in cache while waiting. Returns `Ok(None)` when
    /// every entry in `active` was satisfied from cache without a node call.
    async fn acquire_slot(
        &self,
        active: &mut Vec<usize>,
        outcomes: &mut [Option<BatchOutcome>],
    ) -> Result<Option<PoolSlot>, ForwardedReadRefused> {
        let resolve_cached = |active: &mut Vec<usize>, outcomes: &mut [Option<BatchOutcome>]| {
            active.retain(|&index| {
                self.limit
                    .inner
                    .transactions
                    .cached_without_metric(&self.misses[index])
                    .is_none_or(|bytes| {
                        outcomes[index] = Some(Ok(bytes));
                        false
                    })
            });
        };

        resolve_cached(active, outcomes);
        if active.is_empty() {
            return Ok(None);
        }

        let slot_future = self.limit.node_call_slot(self.kind, self.deadline);
        tokio::pin!(slot_future);
        loop {
            let notified = self.limit.inner.transactions.cache_populated().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            resolve_cached(active, outcomes);
            if active.is_empty() {
                return Ok(None);
            }
            tokio::select! {
                slot = &mut slot_future => {
                    resolve_cached(active, outcomes);
                    if active.is_empty() {
                        return Ok(None);
                    }
                    return Ok(Some(slot?));
                }
                () = &mut notified => {}
            }
        }
    }

    async fn fetch_block_group(
        &self,
        block_id: zinder_core::BlockId,
        mut indices: Vec<usize>,
        outcomes: &mut [Option<BatchOutcome>],
        remaining_indices: &mut Vec<usize>,
    ) {
        let Some(slot) = (match self.acquire_slot(&mut indices, outcomes).await {
            Ok(slot) => slot,
            Err(refused) => {
                for index in indices {
                    outcomes[index] = Some(Err(ForwardedTransactionError::Refused(refused)));
                }
                return;
            }
        }) else {
            return;
        };
        if indices.len() < SAME_BLOCK_GETBLOCK_MIN_TXS {
            drop(slot);
            remaining_indices.extend(indices);
            return;
        }
        let txids: Vec<_> = indices
            .iter()
            .map(|&index| self.misses[index].location.transaction_id)
            .collect();
        let block_outcome = self.node.fetch_block_transactions(block_id, &txids).await;
        drop(slot);
        record_rate_limit(self.kind, &block_outcome);
        match block_outcome {
            Ok(Some(entries)) if entries.len() == indices.len() => {
                let expected: Vec<_> = indices.iter().map(|&index| self.misses[index]).collect();
                let verified = verify_batch_digests(expected, entries).await;
                for (index, verified_outcome) in indices.into_iter().zip(verified) {
                    match verified_outcome {
                        Some(outcome) => outcomes[index] = Some(outcome),
                        // Missing entry falls back to batched getrawtransaction for
                        // exact BodyNotReturned / OutsideServedView semantics.
                        None => remaining_indices.push(index),
                    }
                }
            }
            Err(error)
                if error.upstream_classification() == SourceFailureClass::NodeRateLimited =>
            {
                let err = Arc::new(error);
                for index in indices {
                    outcomes[index] = Some(Err(ForwardedTransactionError::Node(Arc::clone(&err))));
                }
            }
            Ok(None | Some(_)) | Err(_) => remaining_indices.extend(indices),
        }
    }

    async fn fetch_raw_chunk(&self, chunk: &[usize], outcomes: &mut [Option<BatchOutcome>]) {
        let mut active = chunk.to_vec();
        let Some(slot) = (match self.acquire_slot(&mut active, outcomes).await {
            Ok(slot) => slot,
            Err(refused) => {
                for index in active {
                    outcomes[index] = Some(Err(ForwardedTransactionError::Refused(refused)));
                }
                return;
            }
        }) else {
            return;
        };
        let txids: Vec<_> = active
            .iter()
            .map(|&index| self.misses[index].location.transaction_id)
            .collect();
        let batch_outcome = self.node.fetch_mined_transaction_bytes_batch(&txids).await;
        drop(slot);
        record_rate_limit(self.kind, &batch_outcome);
        let entries = match batch_outcome {
            Ok(entries) => entries,
            Err(error) => {
                let err = Arc::new(error);
                for index in active {
                    outcomes[index] = Some(Err(ForwardedTransactionError::Node(Arc::clone(&err))));
                }
                return;
            }
        };
        let expected: Vec<_> = active.iter().map(|&index| self.misses[index]).collect();
        let verified = verify_mined_batch_entries(expected, entries).await;
        for (index, outcome) in active.into_iter().zip(verified) {
            outcomes[index] = Some(outcome);
        }
    }
}

async fn verify_mined_batch_entries(
    expected: Vec<MinedTransactionDigest>,
    entries: Vec<MinedBatchEntry>,
) -> Vec<Result<Arc<[u8]>, ForwardedTransactionError>> {
    let total_bytes = entries.iter().fold(0_usize, |sum, entry| match entry {
        Ok(Some((_, bytes))) => sum.saturating_add(bytes.len()),
        _ => sum,
    });
    let count = expected.len();
    let verify = move || {
        expected
            .into_iter()
            .zip(entries)
            .map(|(mined, entry)| {
                let location = mined.location;
                let (block, bytes) = entry
                    .map_err(|error| ForwardedTransactionError::Node(Arc::new(error)))?
                    .ok_or(ForwardedTransactionError::BodyNotReturned { location })?;
                if block != zinder_core::BlockId::new(location.block_height, location.block_hash) {
                    return Err(ForwardedTransactionError::OutsideServedView);
                }
                if zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&bytes)
                    != mined.serialized_bytes_digest
                {
                    return Err(ForwardedTransactionError::DigestMismatch);
                }
                Ok(Arc::from(bytes))
            })
            .collect()
    };
    if total_bytes < BLOCKING_DIGEST_VERIFY_THRESHOLD_BYTES {
        verify()
    } else {
        match crate::run_abandonable_on_blocking_thread(verify).await {
            Ok(results) => results,
            Err(error) => {
                let err = Arc::new(SourceError::NodeUnavailable {
                    reason: format!("batch digest verification task did not finish: {error}"),
                });
                (0..count)
                    .map(|_| Err(ForwardedTransactionError::Node(Arc::clone(&err))))
                    .collect()
            }
        }
    }
}

/// A taken response slot of a [`ForwardedReadLimit`], returned when dropped.
#[derive(Debug)]
pub struct ForwardedResponsePermit {
    _slot: PoolSlot,
}

/// Splits `config`'s node-call budget into each kind's reserved floor and
/// cap, and the shared remainder.
///
/// At the default 32 slots, transaction lookups reserve 12 and hold at most
/// 24, UTXO lookups reserve 4 and hold at most 8, history pages reserve 4 and
/// hold at most 16, and 12 slots are shared. Other budgets scale the same
/// parts of 32, and every kind keeps at least one reserved slot once the
/// budget has three.
fn node_call_shares(config: ForwardedReadConfig) -> ([ClassShare; 3], u32) {
    let budget = config.max_concurrent.get();
    let scaled = |parts: u32| u32::try_from(u64::from(budget) * u64::from(parts) / 32).unwrap_or(0);
    let reserved = ForwardedReadKind::ALL.map(|kind| {
        if budget < 3 {
            0
        } else {
            scaled(kind.proportions().0).max(1)
        }
    });
    let elastic = budget.saturating_sub(reserved.iter().sum());
    let shares = ForwardedReadKind::ALL.map(|kind| {
        let floor = reserved[kind.class()];
        let cap = scaled(kind.proportions().1).clamp(floor.max(1), floor + elastic);
        ClassShare {
            label: kind.label(),
            reserved: floor,
            cap,
            max_waiters: usize::try_from(cap.saturating_mul(config.waiters_per_slot.get()))
                .unwrap_or(usize::MAX),
        }
    });
    (shares, elastic)
}

/// Registers `# HELP` and `# TYPE` text for the forwarded-read metrics.
pub(crate) fn describe_metrics() {
    metrics::describe_gauge!(
        ACTIVE_GAUGE,
        metrics::Unit::Count,
        "Forwarded reads holding a slot, by kind: node calls (`transaction`, `utxo`, \
         `history`) and response slots (`utxo_response`, `history_stream`)."
    );
    metrics::describe_gauge!(
        QUEUED_GAUGE,
        metrics::Unit::Count,
        "Forwarded reads waiting for a slot, by kind."
    );
    metrics::describe_histogram!(
        WAIT_HISTOGRAM,
        metrics::Unit::Seconds,
        "Time a forwarded read waited for a slot, by kind and outcome (`admitted`, \
         `refused`, or `cancelled`)."
    );
    metrics::describe_counter!(
        REFUSALS_COUNTER,
        metrics::Unit::Count,
        "Forwarded reads refused, by kind and reason: `waiters_full` when every waiting \
         place was taken, `wait_timeout` when no slot freed within the wait, and \
         `node_rate_limited` when the node refused the call with HTTP 429."
    );
    metrics::describe_counter!(
        CACHE_LOOKUPS_COUNTER,
        metrics::Unit::Count,
        "Forwarded transaction byte lookups, by outcome: `hit` from the verified cache, \
         `coalesced` onto a node call already running, or `miss` starting a node call."
    );
}
