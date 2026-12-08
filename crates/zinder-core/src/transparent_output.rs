//! Transparent output facts and address indexes.

use crate::{BlockHash, BlockHeight, BlockId, TransactionId};

/// Hash of what spending a transparent output must satisfy: the key every
/// transparent address index uses.
///
/// A script lock and a post-quantum lock hash under different tags, so the two
/// kinds never share a key. [`crate::wire`] owns the derivation; see
/// [`Self::of_script_pub_key`] and [`Self::of_post_quantum`].
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TransparentLockHash([u8; 32]);

impl TransparentLockHash {
    /// Creates a lock hash from fixed 32-byte material.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the lock hash bytes.
    #[must_use]
    pub const fn as_bytes(self) -> [u8; 32] {
        self.0
    }
}

/// Transparent transaction output identity.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TransparentOutPoint {
    /// Transaction that created the transparent output.
    pub transaction_id: TransactionId,
    /// Output index within the transaction.
    pub output_index: u32,
}

impl TransparentOutPoint {
    /// Sentinel outpoint used by Zcash transaction inputs to mark coinbase.
    pub const COINBASE_SENTINEL: Self = Self::new(TransactionId::from_bytes([0u8; 32]), u32::MAX);

    /// Creates a transparent outpoint.
    #[must_use]
    pub const fn new(transaction_id: TransactionId, output_index: u32) -> Self {
        Self {
            transaction_id,
            output_index,
        }
    }

    /// Returns true when this outpoint is the Zcash coinbase input sentinel.
    #[must_use]
    pub fn is_coinbase_sentinel(self) -> bool {
        self == Self::COINBASE_SENTINEL
    }
}

/// Which input list of a transaction an input index counts.
///
/// A version 7 transaction lists its post-quantum inputs apart from its script
/// inputs, and numbers each list from zero.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TransparentInputKind {
    /// A script input, which satisfies a `scriptPubKey`.
    Script,
    /// A post-quantum input of a version 7 transaction.
    PostQuantum,
}

/// Transparent input fact local to a mined transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransparentInputFact {
    /// Transparent input index within the transaction.
    pub input_index: u32,
    /// Output consumed by this transparent input.
    pub spent_outpoint: TransparentOutPoint,
}

impl TransparentInputFact {
    /// Creates an ordered transparent input fact.
    #[must_use]
    pub const fn new(input_index: u32, spent_outpoint: TransparentOutPoint) -> Self {
        Self {
            input_index,
            spent_outpoint,
        }
    }
}

/// What spending a transparent output must satisfy.
///
/// Legacy outputs are locked by a script. A version 7 transaction can also
/// create post-quantum outputs, locked by a commitment to a post-quantum key;
/// they share the transaction's output index space and its value pool, but
/// have no script.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum TransparentLock {
    /// A legacy output, spent by satisfying its script.
    Script {
        /// Raw `scriptPubKey` bytes.
        script_pub_key: Vec<u8>,
        /// Lock hash of `script_pub_key`, the key transparent address indexes
        /// use.
        lock_hash: TransparentLockHash,
    },
    /// A post-quantum output of a version 7 transaction.
    PostQuantum {
        /// Post-quantum output format.
        format: u8,
        /// Signature scheme within `format`.
        scheme: u8,
        /// Commitment to the script that spends the output.
        commitment: [u8; 32],
    },
}

impl TransparentLock {
    /// Builds a script lock, hashing `script_pub_key` into its lock hash.
    #[must_use]
    pub fn script(script_pub_key: impl Into<Vec<u8>>) -> Self {
        let script_pub_key = script_pub_key.into();
        let lock_hash = TransparentLockHash::of_script_pub_key(&script_pub_key);
        Self::Script {
            script_pub_key,
            lock_hash,
        }
    }

    /// Returns the `scriptPubKey` of a script lock, or `None` for a
    /// post-quantum lock, which has no script.
    #[must_use]
    pub fn script_pub_key(&self) -> Option<&[u8]> {
        match self {
            Self::Script { script_pub_key, .. } => Some(script_pub_key),
            Self::PostQuantum { .. } => None,
        }
    }

    /// Returns the lock hash, the key transparent address indexes use.
    ///
    /// A script lock carries its hash; a post-quantum lock hashes its fields.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        match self {
            Self::Script { lock_hash, .. } => *lock_hash,
            Self::PostQuantum {
                format,
                scheme,
                commitment,
            } => TransparentLockHash::of_post_quantum(*format, *scheme, commitment),
        }
    }

    /// Returns true for a post-quantum lock.
    #[must_use]
    pub const fn is_post_quantum(&self) -> bool {
        matches!(self, Self::PostQuantum { .. })
    }

    /// Kind of input that can spend an output with this lock: a script input
    /// for a script lock, a post-quantum input for a post-quantum lock.
    #[must_use]
    pub const fn spending_input_kind(&self) -> TransparentInputKind {
        match self {
            Self::Script { .. } => TransparentInputKind::Script,
            Self::PostQuantum { .. } => TransparentInputKind::PostQuantum,
        }
    }
}

/// A post-quantum output of a version 7 transaction, before it takes its
/// outpoint index.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PostQuantumOutput {
    /// Output value in zatoshis.
    pub value_zat: u64,
    /// Post-quantum output format.
    pub format: u8,
    /// Signature scheme within `format`.
    pub scheme: u8,
    /// Commitment to the script that spends the output.
    pub commitment: [u8; 32],
}

impl PostQuantumOutput {
    /// Returns what spending the output must satisfy.
    #[must_use]
    pub const fn lock(&self) -> TransparentLock {
        TransparentLock::PostQuantum {
            format: self.format,
            scheme: self.scheme,
            commitment: self.commitment,
        }
    }
}

/// The post-quantum inputs and outputs of a version 7 transaction, which
/// compact transaction data has no field for.
///
/// Both lists are empty for any other transaction.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PostQuantumTransparentFacts {
    /// Post-quantum outputs in order. Output `j` takes outpoint index `n + j`
    /// after the transaction's `n` script outputs.
    pub outputs: Vec<PostQuantumOutput>,
    /// Outpoint each post-quantum input spends, in input order.
    pub spent_outpoints: Vec<TransparentOutPoint>,
}

/// Transparent output fact local to a mined transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentOutputFact {
    /// Transparent output index within the transaction.
    ///
    /// A version 7 transaction's post-quantum output `j` has index `n + j`
    /// after its `n` legacy outputs.
    pub output_index: u32,
    /// Output value in zatoshis.
    pub value_zat: u64,
    /// What spending the output must satisfy.
    pub lock: TransparentLock,
}

impl TransparentOutputFact {
    /// Creates an ordered transparent output fact locked by a script.
    #[must_use]
    pub fn new(
        output_index: u32,
        value_zat: u64,
        script_pub_key: impl Into<Vec<u8>>,
        lock_hash: TransparentLockHash,
    ) -> Self {
        Self {
            output_index,
            value_zat,
            lock: TransparentLock::Script {
                script_pub_key: script_pub_key.into(),
                lock_hash,
            },
        }
    }

    /// Creates an ordered transparent output fact locked by a script, hashing
    /// `script_pub_key` into its lock hash.
    #[must_use]
    pub fn script(output_index: u32, value_zat: u64, script_pub_key: impl Into<Vec<u8>>) -> Self {
        Self {
            output_index,
            value_zat,
            lock: TransparentLock::script(script_pub_key),
        }
    }

    /// Creates an ordered post-quantum output fact.
    #[must_use]
    pub const fn post_quantum(
        output_index: u32,
        value_zat: u64,
        format: u8,
        scheme: u8,
        commitment: [u8; 32],
    ) -> Self {
        Self {
            output_index,
            value_zat,
            lock: TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            },
        }
    }

    /// Returns the output's `scriptPubKey`, or `None` for a post-quantum
    /// output.
    #[must_use]
    pub fn script_pub_key(&self) -> Option<&[u8]> {
        self.lock.script_pub_key()
    }

    /// Returns the output's lock hash, the key transparent address indexes
    /// use.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        self.lock.lock_hash()
    }
}

/// Canonical transparent output fact keyed by outpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentOutputArtifact {
    /// Output identity.
    pub outpoint: TransparentOutPoint,
    /// Output value in zatoshis.
    pub value_zat: u64,
    /// Raw scriptPubKey bytes.
    pub script_pub_key: Vec<u8>,
    /// Hash of the transparent output script.
    pub lock_hash: TransparentLockHash,
    /// Height of the block that mined the output.
    pub block_height: BlockHeight,
    /// Hash of the block that mined the output.
    pub block_hash: BlockHash,
}

impl TransparentOutputArtifact {
    /// Creates a transparent output artifact.
    #[must_use]
    #[allow(
        clippy::too_many_arguments,
        reason = "transparent output artifacts are immutable persisted facts"
    )]
    pub fn new(
        outpoint: TransparentOutPoint,
        value_zat: u64,
        script_pub_key: impl Into<Vec<u8>>,
        lock_hash: TransparentLockHash,
        block_height: BlockHeight,
        block_hash: BlockHash,
    ) -> Self {
        Self {
            outpoint,
            value_zat,
            script_pub_key: script_pub_key.into(),
            lock_hash,
            block_height,
            block_hash,
        }
    }
}

/// Unspent transparent output projected for one transparent address.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentUnspentOutput {
    /// What spending the output must satisfy: a script, or a post-quantum
    /// lock.
    pub lock: TransparentLock,
    /// Output identity.
    pub outpoint: TransparentOutPoint,
    /// Output value in zatoshis.
    pub value_zat: u64,
    /// Height of the block that mined the output.
    pub block_height: BlockHeight,
    /// Hash of the block that mined the output.
    pub block_hash: BlockHash,
}

impl TransparentUnspentOutput {
    /// Creates an unspent transparent output row locked by a script.
    #[must_use]
    #[allow(
        clippy::too_many_arguments,
        reason = "unspent transparent output rows are immutable persisted facts"
    )]
    pub fn new(
        lock_hash: TransparentLockHash,
        script_pub_key: impl Into<Vec<u8>>,
        outpoint: TransparentOutPoint,
        value_zat: u64,
        block_height: BlockHeight,
        block_hash: BlockHash,
    ) -> Self {
        Self::with_lock(
            TransparentLock::Script {
                script_pub_key: script_pub_key.into(),
                lock_hash,
            },
            outpoint,
            value_zat,
            block_height,
            block_hash,
        )
    }

    /// Creates an unspent transparent output row with any lock.
    #[must_use]
    pub const fn with_lock(
        lock: TransparentLock,
        outpoint: TransparentOutPoint,
        value_zat: u64,
        block_height: BlockHeight,
        block_hash: BlockHash,
    ) -> Self {
        Self {
            lock,
            outpoint,
            value_zat,
            block_height,
            block_hash,
        }
    }

    /// Returns the output's lock hash, the key transparent address indexes
    /// use.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        self.lock.lock_hash()
    }
}

/// Maximum number of outpoints one transparent outpoint spend-status request
/// may carry.
///
/// The bound keeps one request to a fixed number of point reads. Typed clients
/// split larger batches into requests of at most this size at one pinned epoch.
pub const MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST: usize = 1_024;

/// Spend status of one transparent outpoint on the canonical chain of one
/// chain epoch.
///
/// The status covers mined transactions only, from height 1 through the
/// epoch's visible tip. A spend that is still in the mempool leaves the output
/// [`Self::Unspent`].
///
/// The three variants partition every outpoint, so the enum is exhaustive and
/// a caller's `match` must handle each one. An indexer that cannot prove an
/// absence returns an error instead of a status.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransparentOutpointSpendStatus {
    /// A mined transaction created the output, and no mined transaction
    /// spends it.
    Unspent,
    /// A mined transaction spends the output.
    SpentBy {
        /// Transaction that spends the output.
        transaction_id: TransactionId,
        /// Input list of the spending input: post-quantum for a post-quantum
        /// output, script otherwise.
        input_kind: TransparentInputKind,
        /// Index of the spending input within its list.
        input_index: u32,
        /// Block that mined the spending transaction.
        block: BlockId,
    },
    /// No mined transaction created an output at this outpoint.
    ///
    /// This includes the coinbase input sentinel and the genesis coinbase
    /// output, which is unspendable and never indexed.
    NotFound,
}

/// Canonical transparent spend fact resolved from a spend-index row and the
/// transparent output it consumes.
///
/// The ingest writer persists this fact once with the chain epoch that mined
/// the spending transaction. Materialized-view consumers read it directly instead of
/// rehydrating spend context from transparent-output rows during replay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentSpendFact {
    /// Output consumed by this transparent input.
    pub spent_outpoint: TransparentOutPoint,
    /// Transparent input index within the spending transaction.
    pub input_index: u32,
    /// Spending transaction identifier.
    pub spending_transaction_id: TransactionId,
    /// Spending transaction's block-local index.
    pub tx_index_in_block: u32,
    /// Height of the block that mined the spending transaction.
    pub block_height: BlockHeight,
    /// Hash of the block that mined the spending transaction.
    pub block_hash: BlockHash,
    /// Value of the spent output in zatoshis.
    pub spent_value_zat: u64,
    /// Hash of the spent output script.
    pub spent_output_lock_hash: TransparentLockHash,
    /// Height of the block that mined the spent output.
    pub spent_block_height: BlockHeight,
    /// Hash of the block that mined the spent output.
    pub spent_block_hash: BlockHash,
}

impl TransparentSpendFact {
    /// Creates a resolved transparent spend fact.
    #[must_use]
    #[allow(
        clippy::too_many_arguments,
        reason = "transparent spend facts are immutable persisted facts"
    )]
    pub fn new(
        spent_outpoint: TransparentOutPoint,
        input_index: u32,
        spending_transaction_id: TransactionId,
        tx_index_in_block: u32,
        block_height: BlockHeight,
        block_hash: BlockHash,
        spent_value_zat: u64,
        spent_output_lock_hash: TransparentLockHash,
        spent_block_height: BlockHeight,
        spent_block_hash: BlockHash,
    ) -> Self {
        Self {
            spent_outpoint,
            input_index,
            spending_transaction_id,
            tx_index_in_block,
            block_height,
            block_hash,
            spent_value_zat,
            spent_output_lock_hash,
            spent_block_height,
            spent_block_hash,
        }
    }

    /// Builds a resolved spend fact from a transparent input and its consumed
    /// canonical output.
    #[must_use]
    #[allow(
        clippy::too_many_arguments,
        reason = "the spending input identity and consumed output identity are both persisted"
    )]
    pub fn from_input_and_output(
        spent_outpoint: TransparentOutPoint,
        input_index: u32,
        spending_transaction_id: TransactionId,
        tx_index_in_block: u32,
        block_height: BlockHeight,
        block_hash: BlockHash,
        output: &TransparentOutputArtifact,
    ) -> Self {
        Self::new(
            spent_outpoint,
            input_index,
            spending_transaction_id,
            tx_index_in_block,
            block_height,
            block_hash,
            output.value_zat,
            output.lock_hash,
            output.block_height,
            output.block_hash,
        )
    }
}

/// Canonical-chain spend of one transparent outpoint: the spending
/// transaction, its input index, and the block that mined it.
///
/// Derived from a [`TransparentSpendFact`] by keeping the spending-side
/// identity and dropping the spent-output value and script. The durable
/// `transparent_outpoint_spend` Explorer view stores these entries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentSpendEntry {
    /// Outpoint that was spent.
    pub spent_outpoint: TransparentOutPoint,
    /// Transaction that spends the outpoint.
    pub spending_transaction_id: TransactionId,
    /// Transparent input index of the spend within the spending transaction.
    pub input_index: u32,
    /// Height of the block that mined the spending transaction.
    pub spending_block_height: BlockHeight,
    /// Hash of the block that mined the spending transaction.
    pub spending_block_hash: BlockHash,
}

impl TransparentSpendEntry {
    /// Projects a [`TransparentSpendFact`] onto the reverse-spend entry.
    #[must_use]
    pub fn from_spend_fact(fact: &TransparentSpendFact) -> Self {
        Self {
            spent_outpoint: fact.spent_outpoint,
            spending_transaction_id: fact.spending_transaction_id,
            input_index: fact.input_index,
            spending_block_height: fact.block_height,
            spending_block_hash: fact.block_hash,
        }
    }
}
