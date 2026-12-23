//! PostgreSQL wallet projection store adapter for the shared transition seam.
//!
//! [`PostgresWalletSnapshot`] opens at a pinned tip `(V, hash_V)` and validates
//! in every SQL statement that `hash_V` exists in the wallet schema and links
//! back to `wallet_control.settled_tip` (`S <= V`), reconstructing all seven
//! logical wallet families from `settled_*` tables plus the active/retained
//! `live_*` deltas along the pinned fork.
//!
//! [`PostgresWalletStore`] wraps an admitted [`PostgresWalletSnapshot`] and
//! optional [`PostgresWalletWriterFence`], implementing both
//! [`WalletTransitionRead`] (where each standalone read runs in its own
//! `REPEATABLE READ READ ONLY` transaction and separate calls do not share one
//! database snapshot; multi-read planning must use
//! [`PostgresWalletStore::read_transaction`], which can retry once on
//! `SQLSTATE 40001`) and [`WalletTransitionStore`] (applying deltas, advancing
//! settlement, updating `wallet_control`, and bumping `writer_generation`
//! atomically in one fenced, compare-and-swap read-write transaction).
//!
//! All queries and writes are stateless and transaction-scoped (no session-level
//! `SET`, temporary tables, advisory locks, or named prepared statements),
//! compatible with `PgBouncer` `pool_mode = transaction` and Cloudflare
//! Hyperdrive.

mod codec;
mod read;
mod serving_read;
mod write;

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::num::NonZeroU16;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::{mpsc as tokio_mpsc, oneshot};
use tokio_postgres::Transaction;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, Network, TransactionId, TransparentLockHash,
    TransparentOutPoint, TransparentOutpointSpendStatus,
};
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletBlockHash,
    WalletOutpointKey, WalletProjectionBuildState, WalletProjectionReadyEvidence,
    WalletProjectionRowFamily, WalletReorgUndo, WalletStoreControlRecord, WalletTransitionError,
    WalletTransitionPublication, WalletTransitionRead, WalletTransitionStore,
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig, PostgresProbePool};
use crate::wallet_schema::validate_postgres_identifier;
use crate::wallet_store::codec::{decode_height_key, decode_lock_hash_key};

/// Fenced writer lease identity for [`PostgresWalletStore`] mutations against
/// `wallet.wallet_writer_fence`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostgresWalletWriterFence {
    /// Owner identifier recorded in `wallet_writer_fence.owner_id`.
    pub owner_id: String,
    /// Monotonic lease term recorded in `wallet_writer_fence.lease_term`.
    pub lease_term: u64,
}

impl PostgresWalletWriterFence {
    /// Constructs a wallet writer fence token for `owner_id` and `lease_term`.
    #[must_use]
    pub fn new(owner_id: impl Into<String>, lease_term: u64) -> Self {
        Self {
            owner_id: owner_id.into(),
            lease_term,
        }
    }
}

/// Admitted, fork-pinned read-only snapshot over the PostgreSQL wallet schema.
///
/// Separate [`WalletTransitionRead`] calls on [`Self`] open separate
/// `REPEATABLE READ READ ONLY` transactions and do **not** share one database
/// snapshot across calls. Any multi-read planning pass (such as
/// `plan_wallet_transition`) must run through [`Self::read_transaction`], which
/// holds one `REPEATABLE READ READ ONLY` snapshot and can retry once on
/// PostgreSQL serialization failure (`SQLSTATE 40001`). Every read validates
/// that `pinned_tip` (`(V, hash_V)`) exists and links back to the persisted
/// settled tip `S <= V`.
///
/// [`WalletTransitionRead::read_control`] is supported only when the snapshot
/// was admitted at the current tip (`admitted_control.source_position.tip ==
/// pinned_tip`) and refuses historical [`Self::open_at_tip`] pins with
/// [`PostgresStoreError::InvalidRequest`].
#[derive(Clone)]
pub struct PostgresWalletSnapshot {
    pool: PostgresClientPool,
    runtime: Handle,
    admitted_control: WalletStoreControlRecord,
    pinned_tip: BlockId,
}

impl PostgresWalletSnapshot {
    /// Opens an admitted wallet snapshot pinned at the store's current READY
    /// `source_tip` `(V, hash_V)`.
    pub async fn open(
        pool_config: PostgresPoolConfig,
        expected_network: Network,
    ) -> Result<Self, PostgresStoreError> {
        Self::open_inner(pool_config, expected_network, None).await
    }

    /// Opens an admitted wallet snapshot pinned at an explicit historical or
    /// retained displaced tip `(V, hash_V)`.
    ///
    /// Point and fork reads answer from `(V, hash_V)` while that fork remains
    /// retained, whereas [`WalletTransitionRead::read_control`] refuses
    /// historical pins (`admitted_control.source_position.tip != pinned_tip`)
    /// with [`PostgresStoreError::InvalidRequest`].
    pub async fn open_at_tip(
        pool_config: PostgresPoolConfig,
        expected_network: Network,
        pinned_tip: BlockId,
    ) -> Result<Self, PostgresStoreError> {
        Self::open_inner(pool_config, expected_network, Some(pinned_tip)).await
    }

    async fn open_inner(
        pool_config: PostgresPoolConfig,
        expected_network: Network,
        requested_tip: Option<BlockId>,
    ) -> Result<Self, PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config).await?;
        let runtime = Handle::current();
        let (admitted_control, pinned_tip) =
            read::admit_wallet_snapshot(&pool, expected_network, requested_tip).await?;
        Ok(Self {
            pool,
            runtime,
            admitted_control,
            pinned_tip,
        })
    }

    /// Returns the pinned tip `(V, hash_V)` observed by this snapshot.
    #[must_use]
    pub const fn pinned_tip(&self) -> BlockId {
        self.pinned_tip
    }

    /// Returns the blockchain network admitted by this snapshot.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.admitted_control.network
    }

    /// Returns the control record captured when this snapshot was admitted.
    #[must_use]
    pub const fn control(&self) -> &WalletStoreControlRecord {
        &self.admitted_control
    }

    /// Returns the READY evidence captured when this snapshot was admitted.
    ///
    /// # Errors
    ///
    /// Returns [`PostgresStoreError::StoreNotReady`] if the admitted control
    /// record is not in the READY state.
    pub fn ready_evidence(&self) -> Result<&WalletProjectionReadyEvidence, PostgresStoreError> {
        match &self.admitted_control.build_state {
            WalletProjectionBuildState::Ready(evidence) => Ok(evidence),
            #[allow(
                clippy::wildcard_enum_match_arm,
                reason = "WalletProjectionBuildState is #[non_exhaustive]"
            )]
            WalletProjectionBuildState::Building(_) | _ => Err(PostgresStoreError::StoreNotReady {
                schema: self.pool.schema_name().to_owned(),
            }),
        }
    }

    /// Refreshes the snapshot to the latest READY tip `(V, hash_V)`.
    pub async fn refresh(&self) -> Result<Self, PostgresStoreError> {
        let (admitted_control, pinned_tip) =
            read::admit_wallet_snapshot(&self.pool, self.admitted_control.network, None).await?;
        Ok(Self {
            pool: self.pool.clone(),
            runtime: self.runtime.clone(),
            admitted_control,
            pinned_tip,
        })
    }

    /// Executes `body` inside one `REPEATABLE READ READ ONLY` transaction,
    /// exposing a [`PostgresWalletReadTxn`] pinned at `self.pinned_tip()`.
    ///
    /// Multi-read planning passes must use this method because separate
    /// [`WalletTransitionRead`] calls on [`Self`] do not share one database
    /// snapshot. `read_transaction_async` may retry `body` once on PostgreSQL
    /// serialization failure (`SQLSTATE 40001`) within the pool's read
    /// deadline, so `body` must be idempotent and free of external side
    /// effects.
    pub async fn read_transaction_async<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.admitted_control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Ready,
        };
        target
            .run_read_transaction(
                &self.pool,
                &self.admitted_control,
                (
                    "executing wallet read transaction",
                    BridgedTxnIsolation::TokioBlockingPool,
                ),
                body,
            )
            .await
    }

    /// Executes an async `body` directly on the calling Tokio task inside one
    /// `REPEATABLE READ READ ONLY` transaction, exposing a
    /// [`PostgresWalletAsyncReadTxn`] pinned at `self.pinned_tip()` with zero
    /// OS thread spawns and zero command-channel hops.
    ///
    /// Preserves the exact snapshot isolation, `SQLSTATE 40001` retry,
    /// deadline/cancellation, and pin-validation contracts of
    /// [`Self::read_transaction_async`].
    pub async fn with_async_read_transaction<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut PostgresWalletAsyncReadTxn<'a>,
            ) -> Pin<
                Box<dyn Future<Output = Result<T, PostgresStoreError>> + Send + 'a>,
            > + Send
            + Clone
            + 'static,
    {
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.admitted_control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Ready,
        };
        target
            .run_async_read_transaction(
                &self.pool,
                &self.admitted_control,
                "executing async wallet read transaction",
                body,
            )
            .await
    }

    /// Synchronous equivalent of [`Self::read_transaction_async`].
    ///
    /// Call outside async Tokio worker threads (for example from a dedicated OS
    /// thread). The inner read-transaction bridge runs on its own dedicated OS
    /// thread rather than `spawn_blocking`, avoiding re-entrant blocking-pool
    /// deadlocks.
    pub fn read_transaction<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.admitted_control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Ready,
        };
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous PostgresWalletSnapshot bridge runs outside Tokio async workers and isolates its inner read transaction on a dedicated OS thread"
        )]
        self.runtime.block_on(target.run_read_transaction(
            &self.pool,
            &self.admitted_control,
            (
                "executing wallet read transaction",
                BridgedTxnIsolation::DedicatedThread,
            ),
            body,
        ))
    }

    /// Asynchronous equivalent of [`WalletTransitionRead::read_encoded`].
    pub async fn read_encoded_async(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<PostgresStoreError>> {
        let key_vec = key.to_vec();
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.admitted_control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Ready,
        };
        self.pool
            .with_read_transaction("reading logical encoded wallet row", move |txn| {
                let key_vec = key_vec.clone();
                let target = target.clone();
                Box::pin(async move {
                    let ctx = target.read_ctx(&txn, None);
                    let encoded = read_encoded_in_txn(ctx, None, family, &key_vec)
                        .await
                        .map_err(|err| match err {
                            WalletTransitionError::Store(store_err) => store_err,
                            WalletTransitionError::Contract(contract_err) => {
                                PostgresStoreError::WalletContract {
                                    source: contract_err,
                                }
                            }
                            WalletTransitionError::InvalidLogicalByteLimit { .. }
                            | WalletTransitionError::LogicalByteLimitExceeded { .. }
                            | WalletTransitionError::LogicalByteAccountingOverflow
                            | WalletTransitionError::AccountedReorgUndoMemoryLimit { .. }
                            | WalletTransitionError::RebuildRequired { .. }
                            | WalletTransitionError::Rejected { .. }
                            | WalletTransitionError::TransitionGenerationOverflow => {
                                PostgresStoreError::wallet_transition_rejected(err.to_string())
                            }
                        })?;
                    Ok((txn, encoded))
                })
            })
            .await
            .map_err(map_postgres_or_contract_error)
    }

    fn run_read<T: Send + 'static>(
        &self,
        operation: &'static str,
        body: impl for<'a> FnOnce(
            read::ReadTxnContext<'a>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T, PostgresStoreError>> + Send + 'a>,
        > + Clone
        + Send
        + 'static,
    ) -> Result<T, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_network = self.admitted_control.network;
        let pinned_tip = self.pinned_tip;
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous WalletTransitionRead bridge runs outside async Tokio contexts"
        )]
        self.runtime
            .block_on(self.pool.with_read_transaction(operation, move |txn| {
                let schema = schema.clone();
                let body = body.clone();
                Box::pin(async move {
                    let ctx = read::ReadTxnContext {
                        txn: &txn,
                        schema: &schema,
                        expected_network,
                        pinned_tip,
                        expected_build_state: read::ExpectedBuildState::Ready,
                        statement_count: None,
                    };
                    let outcome = body(ctx).await?;
                    Ok((txn, outcome))
                })
            }))
    }
}

impl WalletTransitionRead for PostgresWalletSnapshot {
    fn prefers_batched_reads(&self) -> bool {
        true
    }
    type Error = PostgresStoreError;

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        self.run_read("reading wallet unspent output", move |ctx| {
            Box::pin(read::read_unspent_output_in_txn(
                ctx,
                read::ForkQuery::Recursive,
                key,
            ))
        })
    }

    fn read_unspent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletUnspentOutput>>, Self::Error> {
        let keys_vec = keys.to_vec();
        self.run_read("reading wallet unspent outputs", move |ctx| {
            Box::pin(async move {
                read::read_unspent_outputs_in_txn(ctx, read::ForkQuery::Recursive, &keys_vec).await
            })
        })
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error> {
        self.run_read("reading wallet address unspent output", move |ctx| {
            Box::pin(read::read_unspent_output_by_address_in_txn(
                ctx,
                read::ForkQuery::Recursive,
                key,
            ))
        })
    }

    fn read_unspent_outputs_by_address(
        &self,
        keys: &[WalletAddressUnspentOutputKey],
    ) -> Result<Vec<bool>, Self::Error> {
        let keys_vec = keys.to_vec();
        self.run_read(
            "reading wallet address unspent output indexes",
            move |ctx| {
                Box::pin(async move {
                    read::read_unspent_outputs_by_address_in_txn(
                        ctx,
                        read::ForkQuery::Recursive,
                        &keys_vec,
                    )
                    .await
                })
            },
        )
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
        self.run_read("reading wallet spent output", move |ctx| {
            Box::pin(read::read_spent_output_in_txn(
                ctx,
                read::ForkQuery::Recursive,
                key,
            ))
        })
    }

    fn read_spent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletSpentOutput>>, Self::Error> {
        let keys_vec = keys.to_vec();
        self.run_read("reading wallet spent outputs", move |ctx| {
            Box::pin(async move {
                read::read_spent_outputs_in_txn(ctx, read::ForkQuery::Recursive, &keys_vec).await
            })
        })
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error> {
        self.run_read("reading wallet address transaction", move |ctx| {
            Box::pin(read::read_address_transaction_in_txn(
                ctx,
                read::ForkQuery::Recursive,
                key,
            ))
        })
    }

    fn read_address_transactions(
        &self,
        keys: &[WalletAddressTransactionKey],
    ) -> Result<Vec<Option<TransactionId>>, Self::Error> {
        let keys_vec = keys.to_vec();
        self.run_read("reading wallet address transactions", move |ctx| {
            Box::pin(async move {
                read::read_address_transactions_in_txn(ctx, read::ForkQuery::Recursive, &keys_vec)
                    .await
            })
        })
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error> {
        self.run_read("reading wallet address balance", move |ctx| {
            Box::pin(read::read_address_balance_in_txn(
                ctx,
                read::ForkQuery::Recursive,
                address,
            ))
        })
    }

    fn read_address_balances(
        &self,
        addresses: &[TransparentLockHash],
    ) -> Result<Vec<Option<WalletAddressBalance>>, Self::Error> {
        let addr_vec = addresses.to_vec();
        self.run_read("reading wallet address balances", move |ctx| {
            Box::pin(async move {
                read::read_address_balances_vec_in_txn(ctx, read::ForkQuery::Recursive, &addr_vec)
                    .await
            })
        })
    }

    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error> {
        self.run_read("reading wallet reorg undo", move |ctx| {
            Box::pin(read::read_reorg_undo_in_txn(ctx, None, height))
        })
    }

    fn read_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        let heights_vec = heights.to_vec();
        self.run_read("reading wallet reorg undos", move |ctx| {
            Box::pin(async move { read::read_reorg_undos_in_txn(ctx, None, &heights_vec).await })
        })
    }

    fn inspect_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        self.read_reorg_undos(heights)
    }

    fn read_encoded(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous WalletTransitionRead bridge runs outside async Tokio contexts"
        )]
        self.runtime.block_on(self.read_encoded_async(family, key))
    }

    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
        self.run_read("computing wallet reorg undo bytes", move |ctx| {
            Box::pin(read::reorg_undo_logical_bytes_in_txn(ctx, None))
        })
    }

    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error> {
        self.run_read("reading wallet block hash", move |ctx| {
            Box::pin(read::read_block_hash_in_txn(
                ctx,
                read::ForkQuery::Recursive,
                height,
            ))
        })
    }

    fn read_block_hashes(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletBlockHash>>, Self::Error> {
        let heights_vec = heights.to_vec();
        self.run_read("reading wallet block hashes", move |ctx| {
            Box::pin(async move {
                read::read_block_hashes_in_txn(ctx, read::ForkQuery::Recursive, &heights_vec).await
            })
        })
    }

    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
        let admitted = self.admitted_control.clone();
        self.run_read("reading wallet control", move |ctx| {
            Box::pin(async move {
                read::read_control_in_txn(ctx, read::ForkQuery::Recursive, &admitted).await
            })
        })
    }
}

/// Bounded command channel capacity between the dedicated OS thread running a
/// synchronous [`PostgresWalletReadTxn`] closure and the async task driving the
/// PostgreSQL read transaction.
const WALLET_READ_TXN_COMMAND_CAPACITY: usize = 8;

/// Single-transaction [`WalletTransitionRead`] view bound to one active
/// `REPEATABLE READ READ ONLY` [`Transaction`].
///
/// Caches the validated pinned fork's block hashes once per transaction while
/// continuing to validate `wallet_control` and `pinned_tip` in every SQL
/// statement.
pub struct PostgresWalletReadTxn<'txn> {
    cmd_tx: tokio_mpsc::Sender<TxnReadCommand>,
    pinned_tip: BlockId,
    statement_count: Arc<AtomicU64>,
    _lifetime: PhantomData<fn(&'txn ()) -> &'txn ()>,
}

enum TxnReadCommand {
    UnspentOutput(
        WalletOutpointKey,
        std_mpsc::SyncSender<Result<Option<StoredWalletUnspentOutput>, PostgresStoreError>>,
    ),
    UnspentOutputs(
        Vec<WalletOutpointKey>,
        std_mpsc::SyncSender<Result<Vec<Option<StoredWalletUnspentOutput>>, PostgresStoreError>>,
    ),
    UnspentOutputByAddress(
        WalletAddressUnspentOutputKey,
        std_mpsc::SyncSender<Result<bool, PostgresStoreError>>,
    ),
    UnspentOutputsByAddress(
        Vec<WalletAddressUnspentOutputKey>,
        std_mpsc::SyncSender<Result<Vec<bool>, PostgresStoreError>>,
    ),
    SpentOutput(
        WalletOutpointKey,
        std_mpsc::SyncSender<Result<Option<StoredWalletSpentOutput>, PostgresStoreError>>,
    ),
    SpentOutputs(
        Vec<WalletOutpointKey>,
        std_mpsc::SyncSender<Result<Vec<Option<StoredWalletSpentOutput>>, PostgresStoreError>>,
    ),
    AddressTransaction(
        WalletAddressTransactionKey,
        std_mpsc::SyncSender<Result<Option<TransactionId>, PostgresStoreError>>,
    ),
    AddressTransactions(
        Vec<WalletAddressTransactionKey>,
        std_mpsc::SyncSender<Result<Vec<Option<TransactionId>>, PostgresStoreError>>,
    ),
    AddressBalance(
        TransparentLockHash,
        std_mpsc::SyncSender<Result<Option<WalletAddressBalance>, PostgresStoreError>>,
    ),
    AddressBalanceBatch(
        Vec<TransparentLockHash>,
        std_mpsc::SyncSender<Result<Vec<Option<WalletAddressBalance>>, PostgresStoreError>>,
    ),
    ReorgUndo(
        BlockHeight,
        std_mpsc::SyncSender<Result<Option<WalletReorgUndo>, PostgresStoreError>>,
    ),
    ReorgUndos(
        Vec<BlockHeight>,
        std_mpsc::SyncSender<Result<Vec<Option<WalletReorgUndo>>, PostgresStoreError>>,
    ),
    Encoded(
        WalletProjectionRowFamily,
        Vec<u8>,
        std_mpsc::SyncSender<Result<Option<Vec<u8>>, WalletTransitionError<PostgresStoreError>>>,
    ),
    ReorgUndoLogicalBytes(std_mpsc::SyncSender<Result<u64, PostgresStoreError>>),
    BlockHash(
        BlockHeight,
        std_mpsc::SyncSender<Result<Option<WalletBlockHash>, PostgresStoreError>>,
    ),
    BlockHashes(
        Vec<BlockHeight>,
        std_mpsc::SyncSender<Result<Vec<Option<WalletBlockHash>>, PostgresStoreError>>,
    ),
    Control(std_mpsc::SyncSender<Result<WalletStoreControlRecord, PostgresStoreError>>),
    ValidatePin {
        active_only: bool,
        reply: std_mpsc::SyncSender<Result<(), PostgresStoreError>>,
    },
    UnspentOutputsPage {
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
        reply: std_mpsc::SyncSender<Result<WalletAddressUnspentOutputsPage, PostgresStoreError>>,
    },
    UnspentOutputsFirstPages {
        lock_hashes: Vec<TransparentLockHash>,
        start_height: BlockHeight,
        page_size: NonZeroU16,
        reply:
            std_mpsc::SyncSender<Result<Vec<WalletAddressUnspentOutputsPage>, PostgresStoreError>>,
    },
    AddressTransactionHistoryPage {
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
        reply:
            std_mpsc::SyncSender<Result<WalletAddressTransactionHistoryPage, PostgresStoreError>>,
    },
    AddressBalances {
        addresses: Vec<TransparentLockHash>,
        reply: std_mpsc::SyncSender<Result<BTreeMap<TransparentLockHash, u64>, PostgresStoreError>>,
    },
    OutpointSpendStatuses {
        outpoints: Vec<TransparentOutPoint>,
        reply:
            std_mpsc::SyncSender<Result<Vec<TransparentOutpointSpendStatus>, PostgresStoreError>>,
    },
}

struct BridgedTxnState<'a> {
    ctx: read::ReadTxnContext<'a>,
    control: &'a WalletStoreControlRecord,
    cached_fork: Option<Arc<read::CachedPinnedFork>>,
}

impl BridgedTxnState<'_> {
    async fn ensure_fork(&mut self) -> Result<Arc<read::CachedPinnedFork>, PostgresStoreError> {
        if self.cached_fork.is_none() {
            let collected = read::collect_pinned_fork_in_txn(self.ctx).await?;
            self.cached_fork = Some(Arc::new(collected));
        }
        self.cached_fork
            .clone()
            .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing cached pinned fork"))
    }
}

/// Async-native single-transaction serving view bound directly to one active
/// `REPEATABLE READ READ ONLY` [`Transaction`].
///
/// Runs all queries directly on the calling Tokio task without spawning an OS
/// thread or hopping through per-statement `mpsc`/`oneshot` channels.
pub struct PostgresWalletAsyncReadTxn<'a> {
    state: BridgedTxnState<'a>,
    statement_count: &'a AtomicU64,
}

impl PostgresWalletAsyncReadTxn<'_> {
    /// Returns the pinned tip `(V, hash_V)` validated on every query.
    #[must_use]
    pub const fn pinned_tip(&self) -> BlockId {
        self.state.ctx.pinned_tip
    }

    /// Returns the number of SQL statements executed so far in this read
    /// transaction.
    #[doc(hidden)]
    #[must_use]
    pub fn statement_count(&self) -> u64 {
        self.statement_count.load(Ordering::Relaxed)
    }

    /// Validates that the snapshot's pinned tip `(V, hash_V)` still links back
    /// to `wallet_control.settled_tip` in this transaction's snapshot.
    pub async fn validate_pin(&mut self) -> Result<(), PostgresStoreError> {
        let _ = self.state.ensure_fork().await?;
        Ok(())
    }

    /// Validates that the snapshot's pinned tip `(V, hash_V)` links back to
    /// `wallet_control.settled_tip` and has not been marked displaced by a
    /// reorg in this transaction's snapshot.
    pub async fn validate_active_pin(&mut self) -> Result<(), PostgresStoreError> {
        let fork = self.state.ensure_fork().await?;
        if fork.any_displaced() {
            return Err(PostgresStoreError::wallet_snapshot_invalidated(
                self.state.ctx.pinned_tip.height,
                "pinned fork includes a displaced live block",
            ));
        }
        Ok(())
    }

    /// Reads at most `page_size` unspent outputs of `lock_hash` created at or
    /// above `start_height`, after `after`, in ascending `(height, outpoint)`
    /// order as of the pinned fork.
    pub async fn address_unspent_outputs_page_from_height(
        &mut self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, PostgresStoreError> {
        let fork = self.state.ensure_fork().await?;
        let req = serving_read::UnspentPageRequest {
            lock_hash,
            start_height,
            after,
            page_size,
        };
        serving_read::read_unspent_outputs_page_from_height_in_txn(self.state.ctx, &fork, req).await
    }

    /// Reads the first unspent-output page at or above `start_height` for each
    /// address in `lock_hashes`, returning one page per entry in request order
    /// as of the pinned fork.
    pub async fn addresses_unspent_outputs_first_pages_from_height(
        &mut self,
        lock_hashes: &[TransparentLockHash],
        start_height: BlockHeight,
        page_size: NonZeroU16,
    ) -> Result<Vec<WalletAddressUnspentOutputsPage>, PostgresStoreError> {
        let fork = self.state.ensure_fork().await?;
        serving_read::read_unspent_outputs_first_pages_from_height_in_txn(
            self.state.ctx,
            &fork,
            lock_hashes,
            start_height,
            page_size,
        )
        .await
    }

    /// Reads at most `page_size` transactions touching `lock_hash` within
    /// `height_range`, after `after`, in ascending `(height, tx_index)` order
    /// as of the pinned fork.
    pub async fn address_transaction_history_range_page(
        &mut self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, PostgresStoreError> {
        let fork = self.state.ensure_fork().await?;
        let req = serving_read::HistoryRangePageRequest {
            lock_hash,
            height_range,
            after,
            page_size,
        };
        serving_read::read_address_transaction_history_range_page_in_txn(self.state.ctx, &fork, req)
            .await
    }

    /// Reads the non-zero reconstructed confirmed balances for the unique
    /// addresses in `addresses` as of the pinned fork.
    pub async fn read_address_balances(
        &mut self,
        addresses: &[TransparentLockHash],
    ) -> Result<BTreeMap<TransparentLockHash, u64>, PostgresStoreError> {
        let fork = self.state.ensure_fork().await?;
        serving_read::read_address_balances_in_txn(self.state.ctx, &fork, addresses).await
    }

    /// Reads the spend status of one outpoint as of the pinned fork.
    pub async fn outpoint_spend_status(
        &mut self,
        outpoint: TransparentOutPoint,
    ) -> Result<TransparentOutpointSpendStatus, PostgresStoreError> {
        let mut statuses = self.outpoint_spend_statuses(&[outpoint]).await?;
        statuses.pop().ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("single outpoint spend status returned zero items")
        })
    }

    /// Reads the spend status of each outpoint in `outpoints`, in request
    /// order, as of the pinned fork.
    pub async fn outpoint_spend_statuses(
        &mut self,
        outpoints: &[TransparentOutPoint],
    ) -> Result<Vec<TransparentOutpointSpendStatus>, PostgresStoreError> {
        let fork = self.state.ensure_fork().await?;
        serving_read::read_outpoint_spend_statuses_in_txn(self.state.ctx, &fork, outpoints).await
    }
}

#[derive(Clone, Copy)]
enum BridgedTxnIsolation {
    /// Async callers reuse Tokio's blocking thread pool (`spawn_blocking`),
    /// avoiding per-transaction OS thread creation and teardown.
    TokioBlockingPool,
    /// Synchronous `block_on` bridges (`read_transaction`) isolate on a
    /// dedicated OS thread so they can never exhaust or deadlock the Tokio
    /// blocking pool.
    DedicatedThread,
}

fn spawn_bridged_txn_worker<T, F>(
    isolation: BridgedTxnIsolation,
    cmd_tx: tokio_mpsc::Sender<TxnReadCommand>,
    pinned_tip: BlockId,
    statement_count: Arc<AtomicU64>,
    body: F,
) -> Result<oneshot::Receiver<Result<T, PostgresStoreError>>, PostgresStoreError>
where
    T: Send + 'static,
    F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError> + Send + 'static,
{
    let (result_tx, result_rx) = oneshot::channel();
    let run = move || {
        let view = PostgresWalletReadTxn {
            cmd_tx,
            pinned_tip,
            statement_count,
            _lifetime: PhantomData,
        };
        let outcome = body(&view);
        drop(view);
        let _ = result_tx.send(outcome);
    };
    match isolation {
        BridgedTxnIsolation::TokioBlockingPool => {
            drop(tokio::task::spawn_blocking(run));
        }
        BridgedTxnIsolation::DedicatedThread => {
            std::thread::Builder::new()
                .name("zinder-pg-wallet-read-txn".to_owned())
                .spawn(run)
                .map_err(|err| PostgresStoreError::Config {
                    reason: format!("failed to spawn wallet read transaction thread: {err}"),
                })?;
        }
    }
    Ok(result_rx)
}

async fn run_bridged_read_txn<T, F>(
    txn: &Transaction<'_>,
    target: &ForkTarget,
    control: &WalletStoreControlRecord,
    isolation: BridgedTxnIsolation,
    body: F,
) -> Result<T, PostgresStoreError>
where
    T: Send + 'static,
    F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError> + Send + 'static,
{
    let (cmd_tx, mut cmd_rx) = tokio_mpsc::channel(WALLET_READ_TXN_COMMAND_CAPACITY);
    let statement_count = Arc::new(AtomicU64::new(0));
    let result_rx = spawn_bridged_txn_worker(
        isolation,
        cmd_tx,
        target.pinned_tip,
        Arc::clone(&statement_count),
        body,
    )?;
    let mut state = BridgedTxnState {
        ctx: target.read_ctx(txn, Some(&statement_count)),
        control,
        cached_fork: None,
    };
    while let Some(cmd) = cmd_rx.recv().await {
        dispatch_txn_command(&mut state, cmd).await;
    }
    result_rx
        .await
        .map_err(|join_err| PostgresStoreError::Config {
            reason: format!("wallet read transaction worker failed: {join_err}"),
        })?
}

async fn dispatch_txn_command(state: &mut BridgedTxnState<'_>, cmd: TxnReadCommand) {
    if let TxnReadCommand::Encoded(family, key, reply) = cmd {
        let _ = reply
            .send(read_encoded_in_txn(state.ctx, Some(&mut state.cached_fork), family, &key).await);
        return;
    }
    let ctx = state.ctx;
    let control = state.control;
    let fork_res = state.ensure_fork().await;
    match (fork_res, cmd) {
        (Err(err), TxnReadCommand::UnspentOutput(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::UnspentOutputs(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::UnspentOutputByAddress(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::UnspentOutputsByAddress(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::SpentOutput(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::SpentOutputs(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::AddressTransaction(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::AddressTransactions(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::AddressBalance(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::AddressBalanceBatch(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::ReorgUndo(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::ReorgUndos(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::ReorgUndoLogicalBytes(reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::BlockHash(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::BlockHashes(_, reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::Control(reply)) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::ValidatePin { reply, .. }) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::UnspentOutputsPage { reply, .. }) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::UnspentOutputsFirstPages { reply, .. }) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::AddressTransactionHistoryPage { reply, .. }) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::AddressBalances { reply, .. }) => {
            let _ = reply.send(Err(err));
        }
        (Err(err), TxnReadCommand::OutpointSpendStatuses { reply, .. }) => {
            let _ = reply.send(Err(err));
        }
        (Ok(fork), cmd) => dispatch_fork_validated_command(ctx, control, &fork, cmd).await,
        (_, TxnReadCommand::Encoded(..)) => {}
    }
}

async fn dispatch_fork_validated_command(
    ctx: read::ReadTxnContext<'_>,
    control: &WalletStoreControlRecord,
    fork: &read::CachedPinnedFork,
    cmd: TxnReadCommand,
) {
    let fq = read::ForkQuery::Cached(fork);
    match cmd {
        TxnReadCommand::UnspentOutput(key, reply) => {
            let _ = reply.send(read::read_unspent_output_in_txn(ctx, fq, key).await);
        }
        TxnReadCommand::UnspentOutputs(keys, reply) => {
            let _ = reply.send(read::read_unspent_outputs_in_txn(ctx, fq, &keys).await);
        }
        TxnReadCommand::UnspentOutputByAddress(key, reply) => {
            let _ = reply.send(read::read_unspent_output_by_address_in_txn(ctx, fq, key).await);
        }
        TxnReadCommand::UnspentOutputsByAddress(keys, reply) => {
            let _ = reply.send(read::read_unspent_outputs_by_address_in_txn(ctx, fq, &keys).await);
        }
        TxnReadCommand::SpentOutput(key, reply) => {
            let _ = reply.send(read::read_spent_output_in_txn(ctx, fq, key).await);
        }
        TxnReadCommand::SpentOutputs(keys, reply) => {
            let _ = reply.send(read::read_spent_outputs_in_txn(ctx, fq, &keys).await);
        }
        TxnReadCommand::AddressTransaction(key, reply) => {
            let _ = reply.send(read::read_address_transaction_in_txn(ctx, fq, key).await);
        }
        TxnReadCommand::AddressTransactions(keys, reply) => {
            let _ = reply.send(read::read_address_transactions_in_txn(ctx, fq, &keys).await);
        }
        TxnReadCommand::AddressBalance(address, reply) => {
            let _ = reply.send(read::read_address_balance_in_txn(ctx, fq, address).await);
        }
        TxnReadCommand::AddressBalanceBatch(addresses, reply) => {
            let _ = reply.send(read::read_address_balances_vec_in_txn(ctx, fq, &addresses).await);
        }
        TxnReadCommand::ReorgUndo(height, reply) => {
            let _ = reply.send(read::read_reorg_undo_in_txn(ctx, Some(fork), height).await);
        }
        TxnReadCommand::ReorgUndos(heights, reply) => {
            let _ = reply.send(read::read_reorg_undos_in_txn(ctx, Some(fork), &heights).await);
        }
        TxnReadCommand::ReorgUndoLogicalBytes(reply) => {
            let _ = reply.send(read::reorg_undo_logical_bytes_in_txn(ctx, Some(fork)).await);
        }
        TxnReadCommand::BlockHash(height, reply) => {
            let _ = reply.send(read::read_block_hash_in_txn(ctx, fq, height).await);
        }
        TxnReadCommand::BlockHashes(heights, reply) => {
            let _ = reply.send(read::read_block_hashes_in_txn(ctx, fq, &heights).await);
        }
        TxnReadCommand::Control(reply) => {
            let _ = reply.send(read::read_control_in_txn(ctx, fq, control).await);
        }
        TxnReadCommand::UnspentOutputsFirstPages {
            lock_hashes,
            start_height,
            page_size,
            reply,
        } => {
            let outcome = serving_read::read_unspent_outputs_first_pages_from_height_in_txn(
                ctx,
                fork,
                &lock_hashes,
                start_height,
                page_size,
            )
            .await;
            let _ = reply.send(outcome);
        }
        cmd @ (TxnReadCommand::Encoded(..)
        | TxnReadCommand::ValidatePin { .. }
        | TxnReadCommand::UnspentOutputsPage { .. }
        | TxnReadCommand::AddressTransactionHistoryPage { .. }
        | TxnReadCommand::AddressBalances { .. }
        | TxnReadCommand::OutpointSpendStatuses { .. }) => {
            dispatch_serving_read_command(ctx, fork, cmd).await;
        }
    }
}

async fn dispatch_serving_read_command(
    ctx: read::ReadTxnContext<'_>,
    fork: &read::CachedPinnedFork,
    cmd: TxnReadCommand,
) {
    match cmd {
        TxnReadCommand::ValidatePin { active_only, reply } => {
            let outcome = if active_only && fork.any_displaced() {
                Err(PostgresStoreError::wallet_snapshot_invalidated(
                    ctx.pinned_tip.height,
                    "pinned fork includes a displaced live block",
                ))
            } else {
                Ok(())
            };
            let _ = reply.send(outcome);
        }
        TxnReadCommand::UnspentOutputsPage {
            lock_hash,
            start_height,
            after,
            page_size,
            reply,
        } => {
            let req = serving_read::UnspentPageRequest {
                lock_hash,
                start_height,
                after,
                page_size,
            };
            let _ = reply.send(
                serving_read::read_unspent_outputs_page_from_height_in_txn(ctx, fork, req).await,
            );
        }
        TxnReadCommand::AddressTransactionHistoryPage {
            lock_hash,
            height_range,
            after,
            page_size,
            reply,
        } => {
            let req = serving_read::HistoryRangePageRequest {
                lock_hash,
                height_range,
                after,
                page_size,
            };
            let _ = reply.send(
                serving_read::read_address_transaction_history_range_page_in_txn(ctx, fork, req)
                    .await,
            );
        }
        TxnReadCommand::AddressBalances { addresses, reply } => {
            let _ =
                reply.send(serving_read::read_address_balances_in_txn(ctx, fork, &addresses).await);
        }
        TxnReadCommand::OutpointSpendStatuses { outpoints, reply } => {
            let _ = reply.send(
                serving_read::read_outpoint_spend_statuses_in_txn(ctx, fork, &outpoints).await,
            );
        }
        TxnReadCommand::UnspentOutputsFirstPages { .. }
        | TxnReadCommand::UnspentOutput(..)
        | TxnReadCommand::UnspentOutputs(..)
        | TxnReadCommand::UnspentOutputByAddress(..)
        | TxnReadCommand::UnspentOutputsByAddress(..)
        | TxnReadCommand::SpentOutput(..)
        | TxnReadCommand::SpentOutputs(..)
        | TxnReadCommand::AddressTransaction(..)
        | TxnReadCommand::AddressTransactions(..)
        | TxnReadCommand::AddressBalance(..)
        | TxnReadCommand::AddressBalanceBatch(..)
        | TxnReadCommand::ReorgUndo(..)
        | TxnReadCommand::ReorgUndos(..)
        | TxnReadCommand::Encoded(..)
        | TxnReadCommand::ReorgUndoLogicalBytes(_)
        | TxnReadCommand::BlockHash(..)
        | TxnReadCommand::BlockHashes(..)
        | TxnReadCommand::Control(_) => {}
    }
}

fn send_txn_query<T, E>(
    tx: &tokio_mpsc::Sender<TxnReadCommand>,
    make_cmd: impl FnOnce(std_mpsc::SyncSender<Result<T, E>>) -> TxnReadCommand,
    map_closed: impl FnOnce(&'static str) -> E,
) -> Result<T, E> {
    let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
    if tx.blocking_send(make_cmd(reply_tx)).is_err() {
        return Err(map_closed("wallet read transaction command channel closed"));
    }
    reply_rx
        .recv()
        .unwrap_or_else(|_| Err(map_closed("wallet read transaction reply dropped")))
}

impl PostgresWalletReadTxn<'_> {
    /// Returns the pinned tip `(V, hash_V)` validated on every query.
    #[must_use]
    pub const fn pinned_tip(&self) -> BlockId {
        self.pinned_tip
    }

    /// Returns the number of SQL statements executed so far in this read
    /// transaction.
    #[doc(hidden)]
    #[must_use]
    pub fn statement_count(&self) -> u64 {
        self.statement_count.load(Ordering::Relaxed)
    }

    /// Validates that the snapshot's pinned tip `(V, hash_V)` still links back
    /// to `wallet_control.settled_tip` in this transaction's snapshot.
    pub fn validate_pin(&self) -> Result<(), PostgresStoreError> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::ValidatePin {
                active_only: false,
                reply,
            },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    /// Validates that the snapshot's pinned tip `(V, hash_V)` links back to
    /// `wallet_control.settled_tip` and has not been marked displaced by a
    /// reorg in this transaction's snapshot.
    pub fn validate_active_pin(&self) -> Result<(), PostgresStoreError> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::ValidatePin {
                active_only: true,
                reply,
            },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    /// Reads at most `page_size` unspent outputs of `lock_hash` created at or
    /// above `start_height`, after `after`, in ascending `(height, outpoint)`
    /// order as of the pinned fork.
    pub fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, PostgresStoreError> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::UnspentOutputsPage {
                lock_hash,
                start_height,
                after,
                page_size,
                reply,
            },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    /// Reads the first unspent-output page at or above `start_height` for each
    /// address in `lock_hashes`, returning one page per entry in request order
    /// as of the pinned fork.
    pub fn addresses_unspent_outputs_first_pages_from_height(
        &self,
        lock_hashes: Vec<TransparentLockHash>,
        start_height: BlockHeight,
        page_size: NonZeroU16,
    ) -> Result<Vec<WalletAddressUnspentOutputsPage>, PostgresStoreError> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::UnspentOutputsFirstPages {
                lock_hashes,
                start_height,
                page_size,
                reply,
            },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    /// Reads at most `page_size` transactions touching `lock_hash` within
    /// `height_range`, after `after`, in ascending `(height, tx_index)` order
    /// as of the pinned fork.
    pub fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, PostgresStoreError> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::AddressTransactionHistoryPage {
                lock_hash,
                height_range,
                after,
                page_size,
                reply,
            },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    /// Reads the non-zero reconstructed confirmed balances for the unique
    /// addresses in `addresses` as of the pinned fork.
    pub fn read_address_balances(
        &self,
        addresses: &[TransparentLockHash],
    ) -> Result<BTreeMap<TransparentLockHash, u64>, PostgresStoreError> {
        let addresses = addresses.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::AddressBalances { addresses, reply },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    /// Reads the spend status of one outpoint as of the pinned fork.
    pub fn outpoint_spend_status(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<TransparentOutpointSpendStatus, PostgresStoreError> {
        let mut statuses = self.outpoint_spend_statuses(&[outpoint])?;
        statuses.pop().ok_or_else(|| {
            PostgresStoreError::wallet_corrupt("single outpoint spend status returned zero items")
        })
    }

    /// Reads the spend status of each outpoint in `outpoints`, in request
    /// order, as of the pinned fork.
    pub fn outpoint_spend_statuses(
        &self,
        outpoints: &[TransparentOutPoint],
    ) -> Result<Vec<TransparentOutpointSpendStatus>, PostgresStoreError> {
        let outpoints = outpoints.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::OutpointSpendStatuses { outpoints, reply },
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }
}

impl WalletTransitionRead for PostgresWalletReadTxn<'_> {
    fn prefers_batched_reads(&self) -> bool {
        true
    }
    type Error = PostgresStoreError;

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::UnspentOutput(key, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_unspent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletUnspentOutput>>, Self::Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let keys_vec = keys.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::UnspentOutputs(keys_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::UnspentOutputByAddress(key, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_unspent_outputs_by_address(
        &self,
        keys: &[WalletAddressUnspentOutputKey],
    ) -> Result<Vec<bool>, Self::Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let keys_vec = keys.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::UnspentOutputsByAddress(keys_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::SpentOutput(key, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_spent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletSpentOutput>>, Self::Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let keys_vec = keys.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::SpentOutputs(keys_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::AddressTransaction(key, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_address_transactions(
        &self,
        keys: &[WalletAddressTransactionKey],
    ) -> Result<Vec<Option<TransactionId>>, Self::Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let keys_vec = keys.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::AddressTransactions(keys_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::AddressBalance(address, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_address_balances(
        &self,
        addresses: &[TransparentLockHash],
    ) -> Result<Vec<Option<WalletAddressBalance>>, Self::Error> {
        if addresses.is_empty() {
            return Ok(Vec::new());
        }
        let addr_vec = addresses.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::AddressBalanceBatch(addr_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::ReorgUndo(height, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        let heights_vec = heights.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::ReorgUndos(heights_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn inspect_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        self.read_reorg_undos(heights)
    }

    fn read_encoded(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
        let key_vec = key.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::Encoded(family, key_vec, reply),
            |msg| {
                WalletTransitionError::Store(PostgresStoreError::Config {
                    reason: msg.to_owned(),
                })
            },
        )
    }

    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
        send_txn_query(&self.cmd_tx, TxnReadCommand::ReorgUndoLogicalBytes, |msg| {
            PostgresStoreError::Config {
                reason: msg.to_owned(),
            }
        })
    }

    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error> {
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::BlockHash(height, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_block_hashes(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletBlockHash>>, Self::Error> {
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        let heights_vec = heights.to_vec();
        send_txn_query(
            &self.cmd_tx,
            |reply| TxnReadCommand::BlockHashes(heights_vec, reply),
            |msg| PostgresStoreError::Config {
                reason: msg.to_owned(),
            },
        )
    }

    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
        send_txn_query(&self.cmd_tx, TxnReadCommand::Control, |msg| {
            PostgresStoreError::Config {
                reason: msg.to_owned(),
            }
        })
    }
}

/// Fenced cold-build session driving an unpublished `BUILD_STATE_BUILDING`
/// PostgreSQL wallet schema until its final atomic `READY` publication.
///
/// Readers (`PostgresWalletSnapshot`) refuse `BUILD_STATE_BUILDING` stores, so
/// partial chunks committed through [`Self::apply_building_batch`] are never
/// query-visible until [`Self::finish_ready`] transitions `wallet_control` to
/// `BUILD_STATE_READY`.
pub struct PostgresWalletBuildSession {
    pool_config: PostgresPoolConfig,
    pool: PostgresClientPool,
    runtime: Handle,
    control: WalletStoreControlRecord,
    pinned_tip: BlockId,
    fence: PostgresWalletWriterFence,
}

impl PostgresWalletBuildSession {
    /// Returns the current `BUILDING` control record.
    #[must_use]
    pub const fn control(&self) -> &WalletStoreControlRecord {
        &self.control
    }

    /// Returns the currently persisted build tip `(height, hash)`.
    #[must_use]
    pub const fn pinned_tip(&self) -> BlockId {
        self.pinned_tip
    }

    /// Returns the active wallet writer fence held for this build session.
    #[must_use]
    pub const fn writer_fence(&self) -> &PostgresWalletWriterFence {
        &self.fence
    }

    /// Executes `body` inside one `REPEATABLE READ READ ONLY` transaction over
    /// the in-progress `BUILDING` state, pinned at `self.pinned_tip()`.
    pub async fn read_transaction_async<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Building,
        };
        target
            .run_read_transaction(
                &self.pool,
                &self.control,
                (
                    "executing wallet cold-build read transaction",
                    BridgedTxnIsolation::TokioBlockingPool,
                ),
                body,
            )
            .await
    }

    /// Executes an async `body` directly on the calling Tokio task over the
    /// in-progress `BUILDING` state, pinned at `self.pinned_tip()`.
    pub async fn with_async_read_transaction<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut PostgresWalletAsyncReadTxn<'a>,
            ) -> Pin<
                Box<dyn Future<Output = Result<T, PostgresStoreError>> + Send + 'a>,
            > + Send
            + Clone
            + 'static,
    {
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Building,
        };
        target
            .run_async_read_transaction(
                &self.pool,
                &self.control,
                "executing async wallet cold-build read transaction",
                body,
            )
            .await
    }

    /// Synchronous equivalent of [`Self::read_transaction_async`].
    ///
    /// Call outside async Tokio worker threads (for example from a dedicated OS
    /// thread). The inner read-transaction bridge runs on its own dedicated OS
    /// thread rather than `spawn_blocking`, avoiding re-entrant blocking-pool
    /// deadlocks.
    pub fn read_transaction<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        let target = ForkTarget {
            schema: self.pool.schema_name().to_owned(),
            expected_network: self.control.network,
            pinned_tip: self.pinned_tip,
            expected_build_state: read::ExpectedBuildState::Building,
        };
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous PostgresWalletBuildSession bridge runs outside Tokio async workers and isolates its inner read transaction on a dedicated OS thread"
        )]
        self.runtime.block_on(target.run_read_transaction(
            &self.pool,
            &self.control,
            (
                "executing wallet cold-build read transaction",
                BridgedTxnIsolation::DedicatedThread,
            ),
            body,
        ))
    }

    /// Commits one bounded intermediate cold-build batch while keeping
    /// `wallet_control.build_state = BUILD_STATE_BUILDING`.
    pub async fn apply_building_batch(
        &mut self,
        next_tip: BlockId,
        publication: WalletTransitionPublication,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_network = self.control.network;
        let supported_reorg_depth = self.control.supported_reorg_depth;
        let fence = self.fence.clone();
        let control = publication.control.clone();

        self.pool
            .with_write_transaction("applying wallet cold-build batch", move |txn| {
                let schema = schema.clone();
                let fence = fence.clone();
                Box::pin(async move {
                    let ctx = write::WriteContext {
                        schema: &schema,
                        expected_network,
                        supported_reorg_depth,
                        fence: Some(&fence),
                        lifecycle: write::TransitionLifecycle::BuildingToBuilding {
                            next_tip_height: next_tip.height,
                        },
                    };
                    write::apply_transition_batch_in_txn(&txn, &ctx, &publication).await?;
                    Ok((txn, ()))
                })
            })
            .await?;

        self.pinned_tip = next_tip;
        self.control = control;
        Ok(())
    }

    /// Commits the final cold-build batch and atomically transitions
    /// `wallet_control` from `BUILD_STATE_BUILDING` to `BUILD_STATE_READY`,
    /// returning an admitted [`PostgresWalletStore`] pinned at the new READY tip.
    pub async fn finish_ready(
        self,
        publication: WalletTransitionPublication,
    ) -> Result<PostgresWalletStore, PostgresStoreError> {
        let schema = self.pool.schema_name().to_owned();
        let expected_network = self.control.network;
        let supported_reorg_depth = self.control.supported_reorg_depth;
        let fence = self.fence.clone();

        self.pool
            .with_write_transaction("publishing READY wallet cold build", move |txn| {
                let schema = schema.clone();
                let fence = fence.clone();
                Box::pin(async move {
                    let ctx = write::WriteContext {
                        schema: &schema,
                        expected_network,
                        supported_reorg_depth,
                        fence: Some(&fence),
                        lifecycle: write::TransitionLifecycle::BuildingToReady,
                    };
                    write::apply_transition_batch_in_txn(&txn, &ctx, &publication).await?;
                    Ok((txn, ()))
                })
            })
            .await?;

        PostgresWalletStore::open(self.pool_config, expected_network, Some(self.fence)).await
    }
}

/// Fenced PostgreSQL wallet store implementing [`WalletTransitionRead`] and
/// [`WalletTransitionStore`].
///
/// Opens through an admitted [`PostgresWalletSnapshot`] pinned at `(V, hash_V)`.
/// Synchronous trait calls run on the Tokio [`Handle`] captured when opened and
/// must be called from a blocking thread (`tokio::task::spawn_blocking`) when
/// invoked from inside an async runtime.
pub struct PostgresWalletStore {
    snapshot: PostgresWalletSnapshot,
    fence: Option<PostgresWalletWriterFence>,
}

impl PostgresWalletStore {
    /// Admits an existing PostgreSQL wallet schema for its writer on
    /// `network` before claiming `wallet_writer_fence`.
    ///
    /// An absent or empty schema waits with
    /// [`PostgresStoreError::SchemaAdmissionWait`] carrying
    /// [`zinder_store::schema_admission::ReasonCode::StoreUninitialized`].
    pub async fn admit_writer(
        pool_config: &PostgresPoolConfig,
        network: Network,
    ) -> Result<(), PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        if !crate::wallet_schema::admit_wallet_writer(&pool, network).await? {
            return Err(PostgresStoreError::SchemaAdmissionWait {
                code: zinder_store::schema_admission::ReasonCode::StoreUninitialized,
            });
        }
        Ok(())
    }

    /// Claims or reclaims `wallet.wallet_writer_fence` for `owner_id` with
    /// `lease_ttl`.
    pub async fn claim_writer_fence(
        pool_config: &PostgresPoolConfig,
        owner_id: &str,
        lease_ttl: Duration,
    ) -> Result<PostgresWalletWriterFence, PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        write::claim_wallet_writer_fence(&pool, owner_id, lease_ttl).await
    }

    /// Renews an active `wallet.wallet_writer_fence` lease held by `fence`.
    ///
    /// Fails with [`PostgresStoreError::WriterFenceLost`] if the lease already
    /// expired or was preempted by another owner.
    pub async fn renew_writer_fence(
        pool_config: &PostgresPoolConfig,
        fence: &PostgresWalletWriterFence,
        lease_ttl: Duration,
    ) -> Result<(), PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        write::renew_wallet_writer_fence(&pool, fence, lease_ttl).await
    }

    /// Admits an initialized PostgreSQL wallet schema and verifies required
    /// tables exist without running DDL.
    ///
    /// An absent or empty schema waits with
    /// [`PostgresStoreError::SchemaAdmissionWait`] carrying
    /// [`zinder_store::schema_admission::ReasonCode::StoreUninitialized`].
    pub async fn admit_writer_schema(
        pool_config: &PostgresPoolConfig,
        canonical_schema: &str,
        network: Network,
    ) -> Result<(), PostgresStoreError> {
        let probe = PostgresProbePool::new_async(pool_config.clone()).await?;
        probe
            .admit_wallet_writer_schema(canonical_schema, network)
            .await
    }

    /// Inspects `wallet_control` row 1 without requiring `BUILD_STATE_READY`.
    ///
    /// Returns `Ok(None)` when the wallet schema or `wallet_control` row 1 does
    /// not exist yet, and `Ok(Some(control))` for `Building` or `Ready` states.
    pub async fn inspect_control_state(
        pool_config: &PostgresPoolConfig,
        expected_network: Network,
    ) -> Result<Option<WalletStoreControlRecord>, PostgresStoreError> {
        let probe = PostgresProbePool::new_async(pool_config.clone()).await?;
        probe.inspect_wallet_control_state(expected_network).await
    }

    /// Releases `wallet.wallet_writer_fence` if it is still held by `fence`.
    pub async fn release_writer_fence(
        pool_config: &PostgresPoolConfig,
        fence: &PostgresWalletWriterFence,
    ) -> Result<(), PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        write::release_wallet_writer_fence(&pool, fence).await
    }

    /// Opens or resets a wallet schema into a fenced [`PostgresWalletBuildSession`]
    /// in `BUILD_STATE_BUILDING` starting at `initial_settled_tip`.
    ///
    /// Refuses an already-READY schema with [`PostgresStoreError::StoreAlreadyReady`],
    /// refuses any non-empty schema lacking `wallet_control` row 1 via
    /// [`crate::require_empty_wallet_store`], and discards any prior incomplete
    /// `BUILD_STATE_BUILDING` state for `network` before initializing a fresh build.
    pub async fn begin_cold_build(
        pool_config: PostgresPoolConfig,
        network: Network,
        supported_reorg_depth: u32,
        initial_settled_tip: BlockId,
        fence: PostgresWalletWriterFence,
    ) -> Result<PostgresWalletBuildSession, PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        let runtime = Handle::current();
        let control = write::begin_cold_build_wallet_store(
            &pool,
            network,
            supported_reorg_depth,
            initial_settled_tip,
            &fence,
        )
        .await?;
        Ok(PostgresWalletBuildSession {
            pool_config,
            pool,
            runtime,
            control,
            pinned_tip: initial_settled_tip,
            fence,
        })
    }

    /// Initializes an empty wallet schema from a checkpointed `control` record
    /// (writing `wallet_control` and `settled_block_hash` at `settled_tip`) under
    /// an active [`PostgresWalletWriterFence`], and opens [`Self`] through an
    /// admitted [`PostgresWalletSnapshot`].
    pub async fn initialize_checkpointed(
        pool_config: PostgresPoolConfig,
        control: WalletStoreControlRecord,
        fence: PostgresWalletWriterFence,
    ) -> Result<Self, PostgresStoreError> {
        let _ = validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
        let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
        write::initialize_checkpointed_wallet_store(&pool, &control, &fence).await?;
        Self::open(pool_config, control.network, Some(fence)).await
    }

    /// Opens [`Self`] through an admitted [`PostgresWalletSnapshot`] pinned at
    /// the current READY `source_tip`.
    pub async fn open(
        pool_config: PostgresPoolConfig,
        expected_network: Network,
        fence: Option<PostgresWalletWriterFence>,
    ) -> Result<Self, PostgresStoreError> {
        let snapshot = PostgresWalletSnapshot::open(pool_config, expected_network).await?;
        Ok(Self { snapshot, fence })
    }

    /// Opens [`Self`] through an admitted [`PostgresWalletSnapshot`] pinned at
    /// `pinned_tip`.
    pub async fn open_at_tip(
        pool_config: PostgresPoolConfig,
        expected_network: Network,
        pinned_tip: BlockId,
        fence: Option<PostgresWalletWriterFence>,
    ) -> Result<Self, PostgresStoreError> {
        let snapshot =
            PostgresWalletSnapshot::open_at_tip(pool_config, expected_network, pinned_tip).await?;
        Ok(Self { snapshot, fence })
    }

    /// Wraps an already-admitted [`PostgresWalletSnapshot`] with an optional
    /// writer fence.
    #[must_use]
    pub const fn from_snapshot(
        snapshot: PostgresWalletSnapshot,
        fence: Option<PostgresWalletWriterFence>,
    ) -> Self {
        Self { snapshot, fence }
    }

    /// Returns the underlying admitted [`PostgresWalletSnapshot`].
    #[must_use]
    pub const fn snapshot(&self) -> &PostgresWalletSnapshot {
        &self.snapshot
    }

    /// Returns the currently pinned tip `(V, hash_V)`.
    #[must_use]
    pub const fn pinned_tip(&self) -> BlockId {
        self.snapshot.pinned_tip()
    }

    /// Returns the configured writer fence token, if any.
    #[must_use]
    pub const fn writer_fence(&self) -> Option<&PostgresWalletWriterFence> {
        self.fence.as_ref()
    }

    /// Replaces the writer fence token held by this store handle.
    pub fn set_writer_fence(&mut self, fence: Option<PostgresWalletWriterFence>) {
        self.fence = fence;
    }

    /// Executes an async `body` directly on the calling Tokio task inside one
    /// `REPEATABLE READ READ ONLY` transaction pinned at the store's latest tip.
    pub async fn with_async_read_transaction<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut PostgresWalletAsyncReadTxn<'a>,
            ) -> Pin<
                Box<dyn Future<Output = Result<T, PostgresStoreError>> + Send + 'a>,
            > + Send
            + Clone
            + 'static,
    {
        self.snapshot.with_async_read_transaction(body).await
    }

    /// Asynchronous equivalent of [`Self::read_transaction`].
    pub async fn read_transaction_async<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        self.snapshot.read_transaction_async(body).await
    }

    /// Executes `body` inside one `REPEATABLE READ READ ONLY` transaction on
    /// the underlying snapshot.
    ///
    /// Multi-read planning passes must use this method because separate
    /// [`WalletTransitionRead`] calls on [`Self`] do not share one database
    /// snapshot. `read_transaction` may retry `body` once on PostgreSQL
    /// serialization failure (`SQLSTATE 40001`) within the pool's read
    /// deadline, so `body` must be idempotent and side-effect-free.
    pub fn read_transaction<T, F>(&self, body: F) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        self.snapshot.read_transaction(body)
    }

    /// Prunes displaced `live_block` rows (and their `ON DELETE CASCADE` delta
    /// rows) at `height <= wallet_control.settled_tip_height` whose
    /// `displaced_at` is older than `clock_timestamp() - grace_period`,
    /// returning the number of deleted `live_block` rows.
    ///
    /// Verifies `self.writer_fence()` against `wallet_writer_fence` and fails
    /// with [`PostgresStoreError::WriterFenceLost`] if no fence is configured
    /// or the lease is expired or preempted.
    pub async fn prune_displaced_live_blocks(
        &self,
        grace_period: Duration,
    ) -> Result<u64, PostgresStoreError> {
        write::prune_displaced_live_blocks_with_grace(
            &self.snapshot.pool,
            grace_period,
            self.fence.as_ref(),
        )
        .await
    }

    /// Asynchronous equivalent of [`WalletTransitionStore::apply_transition_batch`].
    pub async fn apply_transition_batch_async(
        &mut self,
        publication: Arc<WalletTransitionPublication>,
    ) -> Result<(), PostgresStoreError> {
        let schema = self.snapshot.pool.schema_name().to_owned();
        let expected_network = self.snapshot.admitted_control.network;
        let supported_reorg_depth = self.snapshot.admitted_control.supported_reorg_depth;
        let fence = self.fence.clone();
        let control = publication.control.clone();

        self.snapshot
            .pool
            .with_write_transaction("applying wallet transition batch", move |txn| {
                let schema = schema.clone();
                let fence = fence.clone();
                let publication = Arc::clone(&publication);
                Box::pin(async move {
                    let ctx = write::WriteContext {
                        schema: &schema,
                        expected_network,
                        supported_reorg_depth,
                        fence: fence.as_ref(),
                        lifecycle: write::TransitionLifecycle::ReadyToReady,
                    };
                    write::apply_transition_batch_in_txn(&txn, &ctx, &publication).await?;
                    Ok((txn, ()))
                })
            })
            .await?;

        if let WalletProjectionBuildState::Ready(ready) = &control.build_state {
            self.snapshot.pinned_tip = ready.source_position.tip;
        }
        self.snapshot.admitted_control = control;
        Ok(())
    }
}

impl WalletTransitionRead for PostgresWalletStore {
    fn prefers_batched_reads(&self) -> bool {
        true
    }
    type Error = PostgresStoreError;

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        self.snapshot.read_unspent_output(key)
    }

    fn read_unspent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletUnspentOutput>>, Self::Error> {
        self.snapshot.read_unspent_outputs(keys)
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error> {
        self.snapshot.read_unspent_output_by_address(key)
    }

    fn read_unspent_outputs_by_address(
        &self,
        keys: &[WalletAddressUnspentOutputKey],
    ) -> Result<Vec<bool>, Self::Error> {
        self.snapshot.read_unspent_outputs_by_address(keys)
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
        self.snapshot.read_spent_output(key)
    }

    fn read_spent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletSpentOutput>>, Self::Error> {
        self.snapshot.read_spent_outputs(keys)
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error> {
        self.snapshot.read_address_transaction(key)
    }

    fn read_address_transactions(
        &self,
        keys: &[WalletAddressTransactionKey],
    ) -> Result<Vec<Option<TransactionId>>, Self::Error> {
        self.snapshot.read_address_transactions(keys)
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error> {
        self.snapshot.read_address_balance(address)
    }

    fn read_address_balances(
        &self,
        addresses: &[TransparentLockHash],
    ) -> Result<Vec<Option<WalletAddressBalance>>, Self::Error> {
        self.snapshot.read_address_balances(addresses)
    }

    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error> {
        self.snapshot.read_reorg_undo(height)
    }

    fn read_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        self.snapshot.read_reorg_undos(heights)
    }

    fn inspect_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        self.snapshot.inspect_reorg_undos(heights)
    }

    fn read_encoded(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
        self.snapshot.read_encoded(family, key)
    }

    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
        self.snapshot.reorg_undo_logical_bytes()
    }

    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error> {
        self.snapshot.read_block_hash(height)
    }

    fn read_block_hashes(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletBlockHash>>, Self::Error> {
        self.snapshot.read_block_hashes(heights)
    }

    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
        self.snapshot.read_control()
    }
}

impl WalletTransitionStore for PostgresWalletStore {
    fn apply_transition_batch(
        &mut self,
        publication: WalletTransitionPublication,
    ) -> Result<(), Self::Error> {
        let runtime = self.snapshot.runtime.clone();
        #[allow(
            clippy::disallowed_methods,
            reason = "synchronous WalletTransitionStore bridge runs outside async Tokio contexts"
        )]
        runtime.block_on(self.apply_transition_batch_async(Arc::new(publication)))
    }
}

#[derive(Clone)]
struct ForkTarget {
    schema: String,
    expected_network: Network,
    pinned_tip: BlockId,
    expected_build_state: read::ExpectedBuildState,
}

impl ForkTarget {
    async fn run_read_transaction<T, F>(
        &self,
        pool: &PostgresClientPool,
        control: &WalletStoreControlRecord,
        (operation, isolation): (&'static str, BridgedTxnIsolation),
        body: F,
    ) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&PostgresWalletReadTxn<'_>) -> Result<T, PostgresStoreError>
            + Send
            + Clone
            + 'static,
    {
        let target = self.clone();
        let control = control.clone();
        pool.with_read_transaction(operation, move |txn| {
            let body = body.clone();
            let target = target.clone();
            Box::pin(async move {
                let outcome =
                    run_bridged_read_txn(&txn, &target, &control, isolation, body).await?;
                Ok((txn, outcome))
            })
        })
        .await
    }

    async fn run_async_read_transaction<T, F>(
        &self,
        pool: &PostgresClientPool,
        control: &WalletStoreControlRecord,
        operation: &'static str,
        body: F,
    ) -> Result<T, PostgresStoreError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut PostgresWalletAsyncReadTxn<'a>,
            ) -> Pin<
                Box<dyn Future<Output = Result<T, PostgresStoreError>> + Send + 'a>,
            > + Send
            + Clone
            + 'static,
    {
        let target = self.clone();
        let control = control.clone();
        pool.with_read_transaction(operation, move |txn| {
            let body = body.clone();
            let target = target.clone();
            Box::pin(async move {
                let statement_count = AtomicU64::new(0);
                let outcome = {
                    let mut view = PostgresWalletAsyncReadTxn {
                        state: BridgedTxnState {
                            ctx: target.read_ctx(&txn, Some(&statement_count)),
                            control: &control,
                            cached_fork: None,
                        },
                        statement_count: &statement_count,
                    };
                    body(&mut view).await?
                };
                Ok((txn, outcome))
            })
        })
        .await
    }

    fn read_ctx<'a>(
        &'a self,
        txn: &'a Transaction<'a>,
        statement_count: Option<&'a AtomicU64>,
    ) -> read::ReadTxnContext<'a> {
        read::ReadTxnContext {
            txn,
            schema: &self.schema,
            expected_network: self.expected_network,
            pinned_tip: self.pinned_tip,
            expected_build_state: self.expected_build_state,
            statement_count,
        }
    }
}

async fn resolve_fork_for_encoded<'a>(
    ctx: read::ReadTxnContext<'_>,
    cached_fork: Option<&'a mut Option<Arc<read::CachedPinnedFork>>>,
) -> Result<Option<&'a read::CachedPinnedFork>, WalletTransitionError<PostgresStoreError>> {
    let Some(slot) = cached_fork else {
        return Ok(None);
    };
    if slot.is_none() {
        let collected = read::collect_pinned_fork_in_txn(ctx)
            .await
            .map_err(WalletTransitionError::Store)?;
        *slot = Some(Arc::new(collected));
    }
    Ok(slot.as_deref())
}

async fn read_encoded_in_txn(
    ctx: read::ReadTxnContext<'_>,
    cached_fork: Option<&mut Option<Arc<read::CachedPinnedFork>>>,
    family: WalletProjectionRowFamily,
    key: &[u8],
) -> Result<Option<Vec<u8>>, WalletTransitionError<PostgresStoreError>> {
    match family {
        WalletProjectionRowFamily::TransparentUnspentOutput => {
            let outpoint_key = WalletOutpointKey::decode(key)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork)
                .await?
                .map_or(read::ForkQuery::Recursive, read::ForkQuery::Cached);
            read::read_unspent_output_in_txn(ctx, fork, outpoint_key)
                .await
                .map_err(WalletTransitionError::Store)?
                .map(|row| row.encode_value().map_err(Into::into))
                .transpose()
        }
        WalletProjectionRowFamily::TransparentUnspentOutputByAddress => {
            let address_key = WalletAddressUnspentOutputKey::decode(key)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork)
                .await?
                .map_or(read::ForkQuery::Recursive, read::ForkQuery::Cached);
            Ok(
                read::read_unspent_output_by_address_in_txn(ctx, fork, address_key)
                    .await
                    .map_err(WalletTransitionError::Store)?
                    .then(Vec::new),
            )
        }
        WalletProjectionRowFamily::TransparentSpentOutput => {
            let outpoint_key = WalletOutpointKey::decode(key)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork)
                .await?
                .map_or(read::ForkQuery::Recursive, read::ForkQuery::Cached);
            Ok(read::read_spent_output_in_txn(ctx, fork, outpoint_key)
                .await
                .map_err(WalletTransitionError::Store)?
                .map(|row| row.encode_value()))
        }
        WalletProjectionRowFamily::TransparentAddressTransaction => {
            let tx_key = WalletAddressTransactionKey::decode(key)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork)
                .await?
                .map_or(read::ForkQuery::Recursive, read::ForkQuery::Cached);
            Ok(read::read_address_transaction_in_txn(ctx, fork, tx_key)
                .await
                .map_err(WalletTransitionError::Store)?
                .map(|txid| txid.as_bytes().to_vec()))
        }
        WalletProjectionRowFamily::TransparentAddressBalance => {
            let lock_hash = decode_lock_hash_key(key).map_err(map_postgres_or_contract_error)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork)
                .await?
                .map_or(read::ForkQuery::Recursive, read::ForkQuery::Cached);
            Ok(read::read_address_balance_in_txn(ctx, fork, lock_hash)
                .await
                .map_err(WalletTransitionError::Store)?
                .map(|balance| balance.encode_value().to_vec()))
        }
        WalletProjectionRowFamily::ReorgUndo => {
            let height =
                decode_height_key(key, "reorg_undo key").map_err(map_postgres_or_contract_error)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork).await?;
            read::read_reorg_undo_in_txn(ctx, fork, height)
                .await
                .map_err(WalletTransitionError::Store)?
                .map(|undo| undo.encode_value().map_err(Into::into))
                .transpose()
        }
        WalletProjectionRowFamily::BlockHashByHeight => {
            let height = decode_height_key(key, "block_hash_by_height key")
                .map_err(map_postgres_or_contract_error)?;
            let fork = resolve_fork_for_encoded(ctx, cached_fork)
                .await?
                .map_or(read::ForkQuery::Recursive, read::ForkQuery::Cached);
            Ok(read::read_block_hash_in_txn(ctx, fork, height)
                .await
                .map_err(WalletTransitionError::Store)?
                .map(|block_hash| block_hash.encode_value().to_vec()))
        }
    }
}

impl PostgresProbePool {
    /// Admits an initialized PostgreSQL wallet schema and verifies required
    /// tables exist using this reusable probe pool, without running DDL.
    pub async fn admit_wallet_writer_schema(
        &self,
        canonical_schema: &str,
        network: Network,
    ) -> Result<(), PostgresStoreError> {
        let _ = validate_postgres_identifier(self.schema_name(), "wallet schema name")?;
        crate::wallet_schema::admit_wallet_writer_schema(self.inner(), canonical_schema, network)
            .await
    }

    /// Inspects `wallet_control` row 1 without requiring `BUILD_STATE_READY`,
    /// reusing pooled connections.
    pub async fn inspect_wallet_control_state(
        &self,
        expected_network: Network,
    ) -> Result<Option<WalletStoreControlRecord>, PostgresStoreError> {
        let _ = validate_postgres_identifier(self.schema_name(), "wallet schema name")?;
        read::inspect_wallet_control_state(self.inner(), expected_network).await
    }

    /// Probes whether this pool's wallet schema exists and holds a READY wallet
    /// projection for `expected_network`, reusing pooled connections.
    pub async fn probe_ready_wallet_store(
        &self,
        expected_network: Network,
    ) -> Result<bool, PostgresStoreError> {
        let Some(control) = self.inspect_wallet_control_state(expected_network).await? else {
            return Ok(false);
        };
        Ok(matches!(
            control.build_state,
            WalletProjectionBuildState::Ready(_)
        ))
    }
}

/// Probes whether `pool_config`'s wallet schema exists and holds a READY
/// wallet projection for `expected_network`.
///
/// An absent schema, missing `wallet_control` row, or `BUILD_STATE_BUILDING`
/// state reads as `Ok(false)`. A wallet built for another network, schema
/// version, or encoding version is refused.
pub async fn probe_ready_wallet_store(
    pool_config: &PostgresPoolConfig,
    expected_network: Network,
) -> Result<bool, PostgresStoreError> {
    let probe = PostgresProbePool::new_async(pool_config.clone()).await?;
    probe.probe_ready_wallet_store(expected_network).await
}

fn map_postgres_or_contract_error(
    err: PostgresStoreError,
) -> WalletTransitionError<PostgresStoreError> {
    if let PostgresStoreError::WalletContract { source } = err {
        WalletTransitionError::Contract(source)
    } else {
        WalletTransitionError::Store(err)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::thread::ThreadId;

    use tokio::sync::mpsc as tokio_mpsc;
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    use super::{BridgedTxnIsolation, WALLET_READ_TXN_COMMAND_CAPACITY, spawn_bridged_txn_worker};

    #[test]
    fn async_read_txn_reuses_tokio_blocking_pool_without_spawning_os_threads()
    -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?;

        runtime.block_on(async {
            // Prime the single Tokio blocking thread before measuring.
            let pool_tid: ThreadId = tokio::task::spawn_blocking(|| std::thread::current().id())
                .await
                .map_err(|err| format!("prime blocking pool failed: {err}"))?;

            let mut observed_tids = HashSet::new();
            let pinned_tip = BlockId::new(BlockHeight::new(42), BlockHash::from_bytes([7; 32]));
            for _ in 0..8 {
                let (cmd_tx, _cmd_rx) = tokio_mpsc::channel(WALLET_READ_TXN_COMMAND_CAPACITY);
                let result_rx = spawn_bridged_txn_worker(
                    BridgedTxnIsolation::TokioBlockingPool,
                    cmd_tx,
                    pinned_tip,
                    Arc::new(AtomicU64::new(0)),
                    move |txn| {
                        let current = std::thread::current();
                        assert_ne!(
                            current.name(),
                            Some("zinder-pg-wallet-read-txn"),
                            "read_transaction_async must not spawn dedicated zinder-pg-wallet-read-txn OS threads"
                        );
                        assert_eq!(txn.pinned_tip(), pinned_tip);
                        Ok(current.id())
                    },
                )?;
                let tid = result_rx
                    .await
                    .map_err(|err| format!("worker result dropped: {err}"))??;
                let _ = observed_tids.insert(tid);
            }

            assert_eq!(
                observed_tids.len(),
                1,
                "all async read transactions should reuse the pooled blocking thread"
            );
            assert!(
                observed_tids.contains(&pool_tid),
                "async read transactions should run on the existing Tokio blocking thread"
            );
            Ok::<(), Box<dyn std::error::Error>>(())
        })
    }

    #[test]
    fn sync_read_txn_bridge_keeps_dedicated_thread_isolation()
    -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?;

        runtime.block_on(async {
            let pinned_tip = BlockId::new(BlockHeight::new(7), BlockHash::from_bytes([3; 32]));
            let (cmd_tx, _cmd_rx) = tokio_mpsc::channel(WALLET_READ_TXN_COMMAND_CAPACITY);
            let result_rx = spawn_bridged_txn_worker(
                BridgedTxnIsolation::DedicatedThread,
                cmd_tx,
                pinned_tip,
                Arc::new(AtomicU64::new(0)),
                |_| Ok(std::thread::current().name().map(str::to_owned)),
            )?;
            let name = result_rx
                .await
                .map_err(|err| format!("worker result dropped: {err}"))??;
            assert_eq!(name.as_deref(), Some("zinder-pg-wallet-read-txn"));
            Ok::<(), Box<dyn std::error::Error>>(())
        })
    }
}
