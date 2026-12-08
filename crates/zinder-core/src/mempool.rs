//! Mempool entry vocabulary.
//!
//! These values describe a single hydrated mempool transaction as the
//! indexer observed it. They are produced by ingest after the source layer
//! delivers raw observations and the ingest layer stamps them with the chain
//! epoch visible at first observation.

use crate::{
    AuthDigest, ChainEpoch, CompactTransactionData, PostQuantumTransparentFacts,
    RawTransactionBytes, TransactionId, TransparentInputKind, TransparentLock, TransparentLockHash,
    TransparentOutPoint, UnixTimestampMillis,
};
use thiserror::Error;

/// Hydrated record describing a mempool transaction observed by the indexer.
///
/// `MempoolEntry` is the canonical server-observed type. It is never used to
/// describe wallet-local pending state. Wallet-local "pending" can include
/// transactions the network never accepted; `MempoolEntry` only describes
/// transactions that an upstream node observed in its mempool.
///
/// A decoded entry publishes scan data and transparent facts through
/// [`Self::decoded`]. An opaque entry publishes its identifiers and raw bytes
/// without decoded facts. Ingest may keep an entry opaque when the protocol
/// is newer than the decoder supports or the decoded entry exceeds the
/// snapshot page budget. See the [opaque mempool entry rules](
/// https://github.com/ZcashFoundation/zinder/blob/main/docs/architecture/wallet-data-plane.md#opaque-mempool-entries).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MempoolEntry {
    /// Transaction identifier reported by the source.
    transaction_id: TransactionId,
    /// ZIP-244 authorization digest, when the source provides one.
    ///
    /// Set for v5+ transactions; `None` for v1-v4 transactions where the
    /// txid alone authenticates witness data.
    auth_digest: Option<AuthDigest>,
    /// Raw serialized transaction bytes hydrated from the source.
    raw_transaction_bytes: RawTransactionBytes,
    /// Facts decoded from the raw transaction; `None` for an opaque entry.
    decoded: Option<DecodedMempoolTransaction>,
    /// Wall-clock time when the indexer first observed this mempool entry.
    first_seen_unix_millis: UnixTimestampMillis,
    /// Chain epoch visible to ingest when this mempool entry was first
    /// observed.
    first_seen_chain_epoch: ChainEpoch,
}

/// Facts ingest decoded from a mempool transaction's raw bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedMempoolTransaction {
    /// Structured wallet scan data derived from the raw transaction.
    compact_transaction_data: CompactTransactionData,
    /// Post-quantum inputs and outputs, which the compact data has no field
    /// for.
    post_quantum: PostQuantumTransparentFacts,
    /// Transparent outputs created by this mempool transaction, indexed for
    /// address lookups.
    transparent_outputs: Vec<TransparentMempoolOutput>,
    /// Transparent inputs that spend previously-known outpoints.
    transparent_spends: Vec<TransparentMempoolSpend>,
}

impl DecodedMempoolTransaction {
    /// Returns structured wallet scan data.
    ///
    /// Like a mined compact transaction, it leaves a version 7 transaction's
    /// post-quantum inputs and outputs out; [`Self::post_quantum`] lists them.
    #[must_use]
    pub const fn compact_transaction_data(&self) -> &CompactTransactionData {
        &self.compact_transaction_data
    }

    /// Returns a version 7 transaction's post-quantum inputs and outputs.
    #[must_use]
    pub const fn post_quantum(&self) -> &PostQuantumTransparentFacts {
        &self.post_quantum
    }

    /// Returns every transparent output the transaction creates: its script
    /// outputs, then its post-quantum outputs, numbered `n + j` after the `n`
    /// script outputs.
    #[must_use]
    pub fn transparent_outputs(&self) -> &[TransparentMempoolOutput] {
        &self.transparent_outputs
    }

    /// Returns every outpoint the transaction spends: those its script inputs
    /// spend, then those its post-quantum inputs spend.
    #[must_use]
    pub fn transparent_spends(&self) -> &[TransparentMempoolSpend] {
        &self.transparent_spends
    }
}

/// What a decoded [`MempoolEntry`] is built from.
///
/// A transaction without post-quantum inputs or outputs converts from its
/// [`CompactTransactionData`] alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MempoolTransactionData {
    /// Structured wallet scan data derived from the raw transaction.
    pub compact_transaction_data: CompactTransactionData,
    /// A version 7 transaction's post-quantum inputs and outputs, which the
    /// compact data has no field for.
    pub post_quantum: PostQuantumTransparentFacts,
}

impl From<CompactTransactionData> for MempoolTransactionData {
    fn from(compact_transaction_data: CompactTransactionData) -> Self {
        Self {
            compact_transaction_data,
            post_quantum: PostQuantumTransparentFacts::default(),
        }
    }
}

impl MempoolEntry {
    /// Creates a decoded entry and derives its transparent lookup indexes from
    /// the transaction data and enclosing transaction identifier.
    ///
    /// Script outputs take outpoint indexes `0..n` and post-quantum outputs
    /// `n..`, so a version 7 transaction's entry lists its post-quantum
    /// inputs and outputs only when `transaction_data` carries them.
    pub fn new(
        transaction_id: TransactionId,
        auth_digest: Option<AuthDigest>,
        raw_transaction_bytes: RawTransactionBytes,
        transaction_data: impl Into<MempoolTransactionData>,
        observation: MempoolObservation,
    ) -> Result<Self, MempoolEntryBuildError> {
        let MempoolTransactionData {
            compact_transaction_data,
            post_quantum,
        } = transaction_data.into();
        let script_outputs = compact_transaction_data
            .transparent_outputs
            .iter()
            .map(|output| {
                (
                    output.value_zat,
                    TransparentLock::script(output.script_pub_key.clone()),
                )
            });
        let post_quantum_outputs = post_quantum
            .outputs
            .iter()
            .map(|output| (output.value_zat, output.lock()));
        let transparent_outputs = script_outputs
            .chain(post_quantum_outputs)
            .enumerate()
            .map(|(output_index, (value_zat, lock))| {
                let output_index = u32::try_from(output_index)
                    .map_err(|_| MempoolEntryBuildError::TransparentOutputIndexOverflow)?;
                Ok(TransparentMempoolOutput {
                    lock,
                    outpoint: TransparentOutPoint::new(transaction_id, output_index),
                    value_zat,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let script_spends = compact_transaction_data
            .transparent_inputs
            .iter()
            .map(|input| {
                (
                    TransparentOutPoint::new(
                        input.previous_transaction_id,
                        input.previous_output_index,
                    ),
                    TransparentInputKind::Script,
                )
            });
        let post_quantum_spends = post_quantum
            .spent_outpoints
            .iter()
            .map(|outpoint| (*outpoint, TransparentInputKind::PostQuantum));
        let transparent_spends = script_spends
            .chain(post_quantum_spends)
            .map(|(spent_outpoint, input_kind)| TransparentMempoolSpend {
                spent_outpoint,
                spending_transaction_id: transaction_id,
                input_kind,
            })
            .collect();

        Ok(Self {
            transaction_id,
            auth_digest,
            raw_transaction_bytes,
            decoded: Some(DecodedMempoolTransaction {
                compact_transaction_data,
                post_quantum,
                transparent_outputs,
                transparent_spends,
            }),
            first_seen_unix_millis: observation.first_seen_unix_millis,
            first_seen_chain_epoch: observation.first_seen_chain_epoch,
        })
    }

    /// Creates an entry that publishes the supplied identifiers and raw bytes
    /// without decoded facts. See the [opaque mempool entry rules](
    /// https://github.com/ZcashFoundation/zinder/blob/main/docs/architecture/wallet-data-plane.md#opaque-mempool-entries).
    #[must_use]
    pub const fn opaque(
        transaction_id: TransactionId,
        auth_digest: Option<AuthDigest>,
        raw_transaction_bytes: RawTransactionBytes,
        observation: MempoolObservation,
    ) -> Self {
        Self {
            transaction_id,
            auth_digest,
            raw_transaction_bytes,
            decoded: None,
            first_seen_unix_millis: observation.first_seen_unix_millis,
            first_seen_chain_epoch: observation.first_seen_chain_epoch,
        }
    }

    /// Returns the transaction identifier.
    #[must_use]
    pub const fn transaction_id(&self) -> TransactionId {
        self.transaction_id
    }

    /// Returns the authorization digest when available.
    #[must_use]
    pub const fn auth_digest(&self) -> Option<AuthDigest> {
        self.auth_digest
    }

    /// Returns the raw serialized transaction bytes.
    #[must_use]
    pub const fn raw_transaction_bytes(&self) -> &RawTransactionBytes {
        &self.raw_transaction_bytes
    }

    /// Returns the facts decoded from the raw transaction, or `None` for an
    /// opaque entry.
    #[must_use]
    pub const fn decoded(&self) -> Option<&DecodedMempoolTransaction> {
        self.decoded.as_ref()
    }

    /// Returns whether this build could not decode the raw transaction.
    #[must_use]
    pub const fn is_opaque(&self) -> bool {
        self.decoded.is_none()
    }

    /// Returns the first-observed timestamp.
    #[must_use]
    pub const fn first_seen_unix_millis(&self) -> UnixTimestampMillis {
        self.first_seen_unix_millis
    }

    /// Returns the chain epoch visible at first observation.
    #[must_use]
    pub const fn first_seen_chain_epoch(&self) -> ChainEpoch {
        self.first_seen_chain_epoch
    }

    /// Returns the first observation's time and chain epoch.
    #[must_use]
    pub const fn observation(&self) -> MempoolObservation {
        MempoolObservation {
            first_seen_unix_millis: self.first_seen_unix_millis,
            first_seen_chain_epoch: self.first_seen_chain_epoch,
        }
    }

    /// Returns this entry with `observation` as its first observation.
    ///
    /// A decoded entry that replaces a live opaque entry for the same
    /// transaction keeps the opaque entry's observation, because the
    /// transaction never left the mempool.
    #[must_use]
    pub const fn with_observation(mut self, observation: MempoolObservation) -> Self {
        self.first_seen_unix_millis = observation.first_seen_unix_millis;
        self.first_seen_chain_epoch = observation.first_seen_chain_epoch;
        self
    }

    /// Consumes the entry into source-observed fields; derived indexes are
    /// intentionally omitted because they are reconstructed by [`Self::new`].
    #[must_use]
    pub fn into_parts(self) -> MempoolEntryParts {
        MempoolEntryParts {
            transaction_id: self.transaction_id,
            auth_digest: self.auth_digest,
            raw_transaction_bytes: self.raw_transaction_bytes,
            transaction_data: self.decoded.map(|decoded| MempoolTransactionData {
                compact_transaction_data: decoded.compact_transaction_data,
                post_quantum: decoded.post_quantum,
            }),
            observation: MempoolObservation {
                first_seen_unix_millis: self.first_seen_unix_millis,
                first_seen_chain_epoch: self.first_seen_chain_epoch,
            },
        }
    }
}

/// Source-observed fields that uniquely determine a mempool entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MempoolEntryParts {
    /// Transaction identifier.
    pub transaction_id: TransactionId,
    /// Authorization digest when available.
    pub auth_digest: Option<AuthDigest>,
    /// Raw serialized transaction bytes.
    pub raw_transaction_bytes: RawTransactionBytes,
    /// Decoded transaction data, or `None` for an opaque entry.
    pub transaction_data: Option<MempoolTransactionData>,
    /// First-observation chain context and time.
    pub observation: MempoolObservation,
}

/// Chain context and time attached to the first source observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MempoolObservation {
    /// Wall-clock time when the indexer first observed the transaction.
    pub first_seen_unix_millis: UnixTimestampMillis,
    /// Chain epoch visible at the first observation.
    pub first_seen_chain_epoch: ChainEpoch,
}

/// Error returned when structured mempool data cannot form lookup indexes.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[non_exhaustive]
pub enum MempoolEntryBuildError {
    /// The transaction has more transparent outputs, script and
    /// post-quantum, than an outpoint can index.
    #[error("transparent output count exceeds u32::MAX")]
    TransparentOutputIndexOverflow,
}

/// Reason a mempool transaction was removed from the source's mempool view
/// without being mined.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MempoolEvictionReason {
    /// A transaction spending the same inputs was admitted instead.
    Conflict,
    /// Source mempool expiry policy removed the transaction.
    Expired,
    /// Fee policy rejected the transaction at the source.
    LowFee,
    /// Source consensus or policy verifier rejected the transaction.
    NodeRejected,
    /// Source removed the transaction without a classifiable reason.
    ///
    /// Polling backends that observe a txid disappear without a chain
    /// commit emit this reason. The streaming `MempoolChange` wire
    /// envelope from Zebra carries no eviction reason, so streaming
    /// backends always emit `Unknown`.
    Unknown,
}

/// Transparent output visible in the live mempool index.
///
/// Mempool outputs do not carry a block height because the transaction has
/// not been mined yet. Consumers correlating mempool outputs with mined
/// outputs must compare on [`TransparentOutPoint`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentMempoolOutput {
    /// What spending the output must satisfy: a script, or a version 7
    /// transaction's post-quantum lock.
    pub lock: TransparentLock,
    /// Output identity within the mempool transaction.
    pub outpoint: TransparentOutPoint,
    /// Output value in zatoshis.
    pub value_zat: u64,
}

impl TransparentMempoolOutput {
    /// Returns the output's lock hash, the key transparent address lookups
    /// use.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        self.lock.lock_hash()
    }
}

/// Transparent input visible in the live mempool index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransparentMempoolSpend {
    /// Outpoint consumed by this mempool input.
    pub spent_outpoint: TransparentOutPoint,
    /// Transaction in the mempool that consumes the outpoint.
    pub spending_transaction_id: TransactionId,
    /// Input list the spending input belongs to: the script inputs, or a
    /// version 7 transaction's post-quantum inputs.
    pub input_kind: TransparentInputKind,
}
