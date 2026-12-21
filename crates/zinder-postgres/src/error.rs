//! Typed errors and URL credential redaction for `zinder-postgres`.

use thiserror::Error;
use tokio_postgres::error::SqlState;
use url::Url;
use zinder_core::{BlockHeight, ShieldedProtocol};
use zinder_segment_store::SegmentBlobError;
use zinder_store::ArtifactFamily;
use zinder_store::schema_admission::{ReasonCode, RefusalReason};
use zinder_wallet_projection::WalletProjectionContractError;

/// Redacts credentials, passwords, and query strings from a PostgreSQL DSN before logging.
#[must_use]
pub fn redact_postgres_url(raw: &str) -> String {
    Url::parse(raw).map_or_else(
        |_| String::from("<redacted-invalid-postgres-url>"),
        |mut parsed| {
            let had_user = !parsed.username().is_empty();
            let had_password = parsed.password().is_some();
            if had_user {
                let _ = parsed.set_username("redacted");
            }
            if had_password {
                let _ = parsed.set_password(Some("redacted"));
            }
            if parsed.query().is_some() {
                parsed.set_query(None);
            }
            parsed.set_fragment(None);
            parsed.into()
        },
    )
}

/// Why an admitted PostgreSQL snapshot can no longer serve its pinned tip.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresSnapshotInvalidation {
    /// The observed store generation or readiness differs from admission.
    #[error("canonical store generation changed or store is not ready")]
    StoreGenerationChanged,
    /// The pinned header is absent inside the published tip.
    #[error("pinned tip height {} no longer present", .pinned_height.value())]
    MissingTip {
        /// Height of the pinned tip.
        pinned_height: BlockHeight,
    },
    /// A reorg left the published tip below the pinned height.
    #[error(
        "published tip lowered to {} below pinned tip {}",
        .published_height.value(),
        .pinned_height.value()
    )]
    TipLowered {
        /// Height of the pinned tip.
        pinned_height: BlockHeight,
        /// Lower published tip observed alongside the missing header.
        published_height: BlockHeight,
    },
    /// A reorg replaced the block at the pinned height.
    #[error("pinned tip block at height {} replaced by reorg", .pinned_height.value())]
    TipReplaced {
        /// Height of the pinned tip.
        pinned_height: BlockHeight,
    },
    /// The historical chain epoch row is absent from `chain_epoch`.
    #[error("pinned chain epoch row is absent")]
    MissingEpoch,
    /// The event stream after the pinned epoch is no longer retained.
    #[error(
        "events after pinned epoch event {epoch_event_sequence} were pruned; oldest retained is {oldest_retained_event_sequence}"
    )]
    EventsPruned {
        /// Event sequence of the pinned epoch.
        epoch_event_sequence: u64,
        /// Oldest event sequence the store still retains.
        oldest_retained_event_sequence: u64,
    },
}

/// Failure initializing, writing, or reading the `PostgreSQL` + object-storage canonical store.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresStoreError {
    /// Invalid PostgreSQL configuration or schema name.
    #[error("invalid postgres configuration: {reason}")]
    Config {
        /// Validation detail.
        reason: String,
    },

    /// TLS configuration or verification failure.
    #[error("postgres TLS error: {reason}")]
    Tls {
        /// Redacted TLS error detail.
        reason: String,
    },

    /// PostgreSQL TCP/handshake connection failure.
    #[error("postgres connection failed during {operation}: {detail}")]
    Connect {
        /// Operation underway when connecting failed.
        operation: &'static str,
        /// Redacted error detail.
        detail: String,
    },

    /// The client deadline elapsed while waiting for a PostgreSQL read.
    #[error("postgres read deadline elapsed during {operation}")]
    ReadDeadlineElapsed {
        /// Read operation underway.
        operation: &'static str,
    },

    /// The client deadline elapsed during a write. The outcome may be unknown.
    #[error("postgres write deadline elapsed during {operation}")]
    WriteDeadlineElapsed {
        /// Operation that reached its client deadline.
        operation: &'static str,
    },

    /// PostgreSQL query or transaction failure.
    #[error("postgres SQL failed during {operation}: {detail}")]
    Sql {
        /// Operation underway.
        operation: &'static str,
        /// Optional SQLSTATE code.
        code: Option<String>,
        /// Error detail.
        detail: String,
    },

    /// PostgreSQL aborted the statement or transaction with a serialization failure.
    #[error("retryable postgres serialization failure during {operation}: {detail}")]
    SerializationFailure {
        /// Operation aborted by PostgreSQL.
        operation: &'static str,
        /// PostgreSQL's diagnostic message and optional detail.
        detail: String,
    },

    /// Settled segment object store failure.
    #[error("segment blob store failed during {operation}: {source}")]
    SegmentStore {
        /// Segment operation name.
        operation: &'static str,
        /// Underlying blob store error.
        #[source]
        source: SegmentBlobError,
    },

    /// Settled segment codec or construction error.
    #[error("settled segment codec failed: {reason}")]
    SegmentCodec {
        /// Codec failure detail.
        reason: String,
    },

    /// The store has yet to publish a READY baseline or replay a required change.
    #[error("postgres canonical store in schema '{schema}' is not READY yet")]
    StoreNotReady {
        /// Target PostgreSQL schema name.
        schema: String,
    },

    /// Construction found a published baseline after acquiring the writer lease.
    #[error("postgres canonical store in schema '{schema}' is already READY")]
    StoreAlreadyReady {
        /// Target PostgreSQL schema name.
        schema: String,
    },

    /// Store metadata or schedule disagrees with caller admission requirements.
    #[error("postgres store admission refused: {reason}")]
    AdmissionRefused {
        /// Exact mismatch reason.
        reason: String,
    },

    /// Header admission found the store not yet open for this role, such as
    /// an unfinished schema step. The open changed nothing; open again after
    /// the code clears.
    #[error("postgres store schema admission is waiting: {code}")]
    SchemaAdmissionWait {
        /// The store's stable reason code.
        code: ReasonCode,
    },

    /// Header admission refused the store for this role. The open changed
    /// nothing, and retrying in this process cannot succeed.
    #[error("postgres store schema admission refused: {reason}")]
    SchemaAdmissionRefused {
        /// The refusal, with its code and remedy.
        reason: RefusalReason,
    },

    /// The node's activation table differs from the admitted schedule at or
    /// below the visible tip, so the writer refuses the store unchanged.
    ///
    /// A chain that shares this network's genesis but activates upgrades
    /// differently needs its own store.
    #[error(
        "postgres canonical admission refused: node activation table differs from admitted schedule revision {admitted_revision} at or below canonical tip {tip}; a chain that activates upgrades differently needs its own store",
        tip = .canonical_tip_height.value()
    )]
    NetworkUpgradeScheduleConflict {
        /// Schedule revision the store admitted.
        admitted_revision: u64,
        /// Visible tip height through which the tables must agree.
        canonical_tip_height: BlockHeight,
    },

    /// Writer fence lease was preempted or expired while executing a write transition.
    #[error("canonical writer fence term {expected_term} lost: {reason}")]
    WriterFenceLost {
        /// Term expected by this writer instance.
        expected_term: u64,
        /// Explanation of fence preemption.
        reason: String,
    },

    /// An immutable snapshot can no longer serve its pinned epoch.
    #[error("canonical snapshot at epoch {epoch_id} invalidated: {reason}")]
    SnapshotInvalidated {
        /// Epoch identifier originally captured by the snapshot.
        epoch_id: u64,
        /// Reason the snapshot can no longer serve consistent epoch reads.
        reason: PostgresSnapshotInvalidation,
    },

    /// Store history begins above height 1, so missing lookups cannot prove absence.
    #[error(
        "canonical history begins at height {}; absence cannot be proven",
        .first_available_height.value()
    )]
    CanonicalHistoryUnavailable {
        /// Lowest retained block height.
        first_available_height: BlockHeight,
    },

    /// Requested canonical artifact is missing from the store or retained window.
    #[error("{family:?} artifact is unavailable at height {}", .height.value())]
    ArtifactUnavailable {
        /// Artifact family requested.
        family: ArtifactFamily,
        /// Target block height.
        height: BlockHeight,
    },

    /// The canonical store cannot serve a tree state because its stored inputs are inconsistent.
    #[error("tree state unavailable: {reason}")]
    TreeStateUnavailable {
        /// Failure detail for the stored checkpoint or replay.
        reason: String,
    },

    /// Requested subtree root completed below the store's retained history.
    #[error("subtree root ({protocol:?}, {subtree_index}) is unavailable")]
    SubtreeRootUnavailable {
        /// Shielded pool protocol.
        protocol: ShieldedProtocol,
        /// Zero-based subtree index.
        subtree_index: u32,
    },

    /// Data the published snapshot advertises is absent from storage.
    ///
    /// The store is damaged or incompletely published. A reader stays up and
    /// refuses the affected request as a storage failure.
    #[error("canonical publication refused: {reason}")]
    PublicationRefused {
        /// The advertised data that is absent.
        reason: String,
    },

    /// Stored canonical row or segment payload failed integrity validation.
    #[error("corrupt {family:?} artifact: {reason}")]
    ArtifactCorrupt {
        /// Artifact family whose validation failed.
        family: ArtifactFamily,
        /// Failure detail.
        reason: String,
    },

    /// Chain or mempool cursor failed validation or HMAC authentication.
    #[error("stream cursor is invalid: {reason}")]
    EventCursorInvalid {
        /// Validation failure reason.
        reason: &'static str,
    },

    /// A chain-event cursor was issued by a store this one replaced.
    #[error("stream cursor was issued by a replaced store: {reason}")]
    EventCursorStoreReplaced {
        /// Validation failure reason.
        reason: &'static str,
    },

    /// Cursor references an event sequence pruned below the retention floor.
    #[error(
        "stream cursor expired: event sequence {event_sequence}, oldest retained {oldest_retained_sequence}"
    )]
    EventCursorExpired {
        /// Cursor event sequence.
        event_sequence: u64,
        /// Oldest retained event sequence.
        oldest_retained_sequence: u64,
    },

    /// The live snapshot changed after the continuation was issued.
    #[error("mempool snapshot cursor expired")]
    SnapshotCursorExpired,

    /// The mempool writer lease or tip certification is unavailable.
    #[error("mempool writer lease or tip certification unavailable")]
    MempoolUnavailable,

    /// The live writer has yet to certify its snapshot at the visible tip.
    #[error("mempool snapshot is awaiting certification at the visible tip")]
    MempoolTipCertificationPending,

    /// The canonical writer observed the upstream node's tip below its stored
    /// visible tip without serving a replacement branch.
    #[error(
        "upstream node tip regressed from height {} to {} without a replacement branch",
        .local_tip_height.value(),
        .observed_tip_height.value()
    )]
    UpstreamTipRegressed {
        /// Stored visible tip height that the node no longer serves.
        local_tip_height: BlockHeight,
        /// Lower tip height most recently reported by the node.
        observed_tip_height: BlockHeight,
    },

    /// The canonical tip changed after a compatibility mempool stream opened.
    #[error("postgres mempool stream opening epoch has changed")]
    MempoolStreamEpochChanged,

    /// Malformed or out-of-range reader/writer argument.
    #[error("invalid postgres request: {reason}")]
    InvalidRequest {
        /// Validation detail.
        reason: String,
    },

    /// Operation aborted via cooperative cancellation.
    #[error("postgres operation cancelled")]
    Cancelled,

    /// A spent-output record or run broke the record's rules.
    #[error("spent-output record: {source}")]
    SpentOutputRecord {
        /// The rule the record or run broke.
        #[source]
        source: zinder_store::CanonicalStoreError,
    },

    /// A wallet projection contract or encoding rule was violated.
    #[error("wallet projection contract failed: {source}")]
    WalletContract {
        /// Underlying wallet projection contract error.
        #[from]
        source: WalletProjectionContractError,
    },

    /// A pinned wallet snapshot can no longer serve consistent reads at `(V, hash_V)`.
    #[error(
        "wallet snapshot at height {} invalidated: {reason}",
        .pinned_height.value()
    )]
    WalletSnapshotInvalidated {
        /// Pinned visible tip height `V`.
        pinned_height: BlockHeight,
        /// Exact reason the snapshot's pinned fork is no longer valid.
        reason: String,
    },

    /// Wallet transition compare-and-swap failed on `wallet_control.writer_generation`.
    #[error("wallet writer generation mismatch: expected {expected}, observed {observed}")]
    WalletWriterGenerationMismatch {
        /// Generation expected by the transition publication.
        expected: u64,
        /// Persisted generation observed in `wallet_control`.
        observed: u64,
    },

    /// A wallet transition publication was rejected for violating store invariants.
    #[error("wallet transition rejected: {reason}")]
    WalletTransitionRejected {
        /// Rejection reason.
        reason: String,
    },

    /// Stored wallet projection rows failed integrity validation.
    #[error("corrupt wallet projection state: {reason}")]
    WalletProjectionCorrupt {
        /// Integrity failure detail.
        reason: String,
    },
}

impl From<zinder_store::CanonicalStoreError> for PostgresStoreError {
    fn from(source: zinder_store::CanonicalStoreError) -> Self {
        Self::SpentOutputRecord { source }
    }
}

pub(crate) const ACTIVE_CANONICAL_FENCE_HELD_REASON: &str =
    "canonical_writer_fence is held by another active owner";

pub(crate) const ACTIVE_WALLET_FENCE_HELD_REASON: &str =
    "wallet_writer_fence is held by another active owner";

impl PostgresStoreError {
    pub(crate) fn config(reason: impl Into<String>) -> Self {
        Self::Config {
            reason: reason.into(),
        }
    }

    pub(crate) fn admission(reason: impl Into<String>) -> Self {
        Self::AdmissionRefused {
            reason: reason.into(),
        }
    }

    pub(crate) fn corrupt(family: ArtifactFamily, reason: impl Into<String>) -> Self {
        Self::ArtifactCorrupt {
            family,
            reason: reason.into(),
        }
    }

    pub(crate) fn publication(reason: impl Into<String>) -> Self {
        Self::PublicationRefused {
            reason: reason.into(),
        }
    }

    pub(crate) fn tree_state_unavailable(reason: impl Into<String>) -> Self {
        Self::TreeStateUnavailable {
            reason: reason.into(),
        }
    }

    pub(crate) fn wallet_corrupt(reason: impl Into<String>) -> Self {
        Self::WalletProjectionCorrupt {
            reason: reason.into(),
        }
    }

    pub(crate) fn wallet_snapshot_invalidated(
        pinned_height: BlockHeight,
        reason: impl Into<String>,
    ) -> Self {
        Self::WalletSnapshotInvalidated {
            pinned_height,
            reason: reason.into(),
        }
    }

    pub(crate) fn wallet_transition_rejected(reason: impl Into<String>) -> Self {
        Self::WalletTransitionRejected {
            reason: reason.into(),
        }
    }

    pub(crate) fn sql(operation: &'static str, error: &tokio_postgres::Error) -> Self {
        if error.is_closed()
            || std::error::Error::source(error)
                .and_then(<dyn std::error::Error>::downcast_ref::<std::io::Error>)
                .is_some_and(|source| {
                    matches!(
                        source.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::UnexpectedEof
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::NotConnected
                            // A restarting server removes its Unix socket until it listens again.
                            | std::io::ErrorKind::NotFound
                    )
                })
        {
            return Self::Connect {
                operation,
                detail: error.to_string(),
            };
        }
        if let Some(db_error) = error.as_db_error()
            && db_error.code() == &SqlState::T_R_SERIALIZATION_FAILURE
        {
            let mut detail = db_error.message().to_owned();
            if let Some(context) = db_error.detail() {
                detail.push_str(": ");
                detail.push_str(context);
            }
            return Self::SerializationFailure { operation, detail };
        }
        let code = error.code().map(|sqlstate| sqlstate.code().to_owned());
        Self::Sql {
            operation,
            code,
            detail: error.to_string(),
        }
    }

    /// Whether a new connection can recover a disconnected or stalled writer. SQL errors
    /// unrelated to connection loss, including authentication refusals, fail closed.
    #[must_use]
    pub fn is_connection_failure(&self) -> bool {
        let Self::Sql {
            code: Some(code), ..
        } = self
        else {
            return matches!(
                self,
                Self::Connect { .. } | Self::ReadDeadlineElapsed { .. }
            );
        };
        matches!(
            SqlState::from_code(code),
            SqlState::CONNECTION_EXCEPTION
                | SqlState::CONNECTION_DOES_NOT_EXIST
                | SqlState::CONNECTION_FAILURE
                | SqlState::SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION
                | SqlState::TRANSACTION_RESOLUTION_UNKNOWN
                | SqlState::ADMIN_SHUTDOWN
                | SqlState::CRASH_SHUTDOWN
                | SqlState::CANNOT_CONNECT_NOW
        )
    }

    /// Returns whether this error is non-recoverable for a stateless reader runtime.
    #[must_use]
    pub const fn is_fatal_for_reader(&self) -> bool {
        matches!(
            self,
            Self::Config { .. }
                | Self::Tls { .. }
                | Self::AdmissionRefused { .. }
                | Self::SchemaAdmissionRefused { .. }
                | Self::NetworkUpgradeScheduleConflict { .. }
                | Self::ArtifactCorrupt { .. }
                | Self::WalletProjectionCorrupt { .. }
        )
    }

    /// Returns whether this error is non-recoverable for a fenced writer process.
    #[must_use]
    pub const fn is_fatal_for_writer(&self) -> bool {
        matches!(
            self,
            Self::Config { .. }
                | Self::Tls { .. }
                | Self::AdmissionRefused { .. }
                | Self::SchemaAdmissionRefused { .. }
                | Self::NetworkUpgradeScheduleConflict { .. }
                | Self::WriterFenceLost { .. }
                | Self::ArtifactCorrupt { .. }
                | Self::WalletProjectionCorrupt { .. }
        )
    }

    /// Returns whether initial canonical writer fence acquisition failed solely
    /// because another active owner currently holds the lease.
    #[must_use]
    pub fn is_active_canonical_fence_held(&self) -> bool {
        matches!(
            self,
            Self::WriterFenceLost {
                expected_term: 0,
                reason,
            } if reason == ACTIVE_CANONICAL_FENCE_HELD_REASON
        )
    }

    /// Returns whether initial wallet writer fence acquisition failed solely
    /// because another active owner currently holds the lease.
    #[must_use]
    pub fn is_active_wallet_fence_held(&self) -> bool {
        matches!(
            self,
            Self::WriterFenceLost {
                expected_term: 0,
                reason,
            } if reason == ACTIVE_WALLET_FENCE_HELD_REASON
        )
    }

    /// Returns whether the store is yet to open for this role: its baseline
    /// is not READY, or its schema owner has unfinished work on it.
    ///
    /// A role waits on it, and opens or reads again once it clears.
    #[must_use]
    pub const fn is_awaiting_store(&self) -> bool {
        matches!(
            self,
            Self::StoreNotReady { .. } | Self::SchemaAdmissionWait { .. }
        )
    }

    /// Returns whether a statement named a relation or column the schema does
    /// not hold as this binary reads it, or may not read.
    pub(crate) fn is_unresolved_name(&self) -> bool {
        matches!(self, Self::Sql { code: Some(code), .. }
            if code.starts_with("42") || SqlState::from_code(code) == SqlState::INVALID_SCHEMA_NAME)
    }

    /// Returns whether PostgreSQL rejected the query with `SQLSTATE 42501`
    /// (`insufficient_privilege`).
    #[must_use]
    pub fn is_insufficient_privilege(&self) -> bool {
        matches!(
            self,
            Self::Sql {
                code: Some(code),
                ..
            } if SqlState::from_code(code) == SqlState::INSUFFICIENT_PRIVILEGE
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_reconnects_only_for_connection_failures() {
        let sql = |code: &str| PostgresStoreError::Sql {
            operation: "opening writer",
            code: Some(code.to_owned()),
            detail: String::new(),
        };
        assert!(sql("08006").is_connection_failure());
        assert!(sql("57P03").is_connection_failure());
        assert!(!sql("28P01").is_connection_failure());
        assert!(!sql("42P01").is_connection_failure());
        assert!(!sql("57014").is_connection_failure());
        assert!(!PostgresStoreError::admission("wrong network").is_connection_failure());
        assert!(
            !PostgresStoreError::WriteDeadlineElapsed {
                operation: "publishing standard fees",
            }
            .is_connection_failure()
        );
        assert!(
            !PostgresStoreError::WriterFenceLost {
                expected_term: 1,
                reason: "preempted".to_owned(),
            }
            .is_connection_failure()
        );
    }

    #[tokio::test]
    async fn a_missing_unix_socket_is_a_connection_failure() -> Result<(), String> {
        let missing = std::env::temp_dir().join("zinder-missing-postgres-socket-directory");
        let config = format!("host={} user=zinder dbname=zinder", missing.display());
        let Err(error) = tokio_postgres::connect(&config, tokio_postgres::NoTls).await else {
            return Err("connected to a socket that does not exist".to_owned());
        };
        let classified = PostgresStoreError::sql("opening writer", &error);
        assert!(classified.is_connection_failure(), "{classified}");
        assert!(!classified.is_fatal_for_writer(), "{classified}");
        Ok(())
    }
}
