//! Fenced, compare-and-swap transactional writes for [`super::PostgresWalletStore`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::{BlockHeight, BlockId, Network, TransactionId, TransparentLockHash};
use zinder_store::schema_admission::AdmissionRole;
use zinder_wallet_projection::{
    StoredWalletUnspentOutput, WalletOutpointKey, WalletProjectionBuildPlan,
    WalletProjectionBuildState, WalletReorgUndo, WalletStoreControlRecord, WalletTransitionBatch,
    WalletTransitionPublication,
};

use crate::PostgresStoreError;
use crate::connection::PostgresClientPool;
use crate::wallet_admission::{admit_wallet_in_txn, recheck_wallet_writer_in_txn};
use crate::wallet_schema::{
    BUILD_STATE_BUILDING, BUILD_STATE_READY, WALLET_ADDRESS_TX_CHUNK_ENTRIES,
    WALLET_PACKED_ENTRY_BYTES, WALLET_REQUIRED_TABLES, WALLET_SCHEMA_FORMAT_VERSION,
    WALLET_STORE_IDENTITY_STR, WALLET_VALUE_ENCODING_VERSION, admit_live_block_sql,
    displace_live_blocks_sql, prune_displaced_live_blocks_sql, require_empty_wallet_store,
};
use crate::wallet_store::PostgresWalletWriterFence;
use crate::wallet_store::codec::{
    ControlReadyParams, PackedSpendEntry, decode_control_row, decode_outpoint_keys,
    decode_physical_spent_row, decode_sequence_digest_42, encode_outpoint_keys,
    encode_packed_tx_entry, encode_physical_lock, encode_sequence_digest_42, i32_to_u32,
    i64_to_u64, input_kind_to_i16, merge_spend_bucket_bytes, output_bucket_i32, slice_to_32,
    u32_to_i32, u32_to_i64, u64_to_i64,
};
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_CONTRACT_IDENTITY, REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
    REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION, REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
};

/// The tables that record each settled block's hash by height. The migration
/// rehearsal's sample step adds a second one, which every settlement then
/// writes with the first.
const SETTLED_BLOCK_HASH_TABLES: &[&str] = &[
    "settled_block_hash",
    #[cfg(zinder_migration_rehearsal)]
    crate::wallet_schema::WALLET_REHEARSAL_TABLE,
];

pub(crate) async fn claim_wallet_writer_fence(
    pool: &PostgresClientPool,
    owner_id: &str,
    lease_ttl: Duration,
) -> Result<PostgresWalletWriterFence, PostgresStoreError> {
    if owner_id.is_empty() {
        return Err(PostgresStoreError::config(
            "wallet writer fence owner_id must not be empty",
        ));
    }
    let schema = pool.schema_name().to_owned();
    let owner = owner_id.to_owned();
    let ttl_secs = lease_ttl.as_secs_f64().max(1.0);
    let instance_uuid = new_instance_uuid()?;
    let lease_term = pool
        .with_write_transaction("claiming wallet_writer_fence lease", move |txn| {
            Box::pin(async move {
                let inserted = txn
                    .query_typed_opt(
                        &format!(
                            "INSERT INTO {schema}.wallet_writer_fence
                                 (id, owner_id, instance_id, lease_term, lease_expires_at)
                             VALUES (1, $1, $2::text::uuid, 1, clock_timestamp() + make_interval(secs => $3))
                             ON CONFLICT (id) DO NOTHING
                             RETURNING lease_term"
                        ),
                        &[
                            (&owner, Type::TEXT),
                            (&instance_uuid, Type::TEXT),
                            (&ttl_secs, Type::FLOAT8),
                        ],
                    )
                    .await
                    .map_err(|err| {
                        PostgresStoreError::sql("inserting wallet_writer_fence", &err)
                    })?;
                if let Some(row) = inserted {
                    recheck_wallet_writer_in_txn(&txn, &schema).await?;
                    let term = i64_to_u64(row.get(0), "lease_term")?;
                    return Ok((txn, term));
                }

                let updated = txn
                    .query_typed_opt(
                        &format!(
                            "UPDATE {schema}.wallet_writer_fence
                             SET lease_term = lease_term + 1,
                                 owner_id = $1,
                                 instance_id = $2::text::uuid,
                                 lease_expires_at = clock_timestamp() + make_interval(secs => $3),
                                 fenced_at = clock_timestamp()
                             WHERE id = 1
                               AND (owner_id = $1 OR lease_expires_at < clock_timestamp())
                             RETURNING lease_term"
                        ),
                        &[
                            (&owner, Type::TEXT),
                            (&instance_uuid, Type::TEXT),
                            (&ttl_secs, Type::FLOAT8),
                        ],
                    )
                    .await
                    .map_err(|err| {
                        PostgresStoreError::sql("updating wallet_writer_fence", &err)
                    })?
                    .ok_or_else(|| PostgresStoreError::WriterFenceLost {
                        expected_term: 0,
                        reason: crate::error::ACTIVE_WALLET_FENCE_HELD_REASON.to_owned(),
                    })?;
                recheck_wallet_writer_in_txn(&txn, &schema).await?;
                let term = i64_to_u64(updated.get(0), "lease_term")?;
                Ok((txn, term))
            })
        })
        .await?;
    Ok(PostgresWalletWriterFence::new(owner_id, lease_term))
}

pub(crate) async fn verify_wallet_writer_fence_txn(
    txn: &Transaction<'_>,
    schema: &str,
    fence: &PostgresWalletWriterFence,
) -> Result<(), PostgresStoreError> {
    let row = txn
        .query_typed_opt(
            &format!(
                "SELECT owner_id, lease_term, (lease_expires_at >= clock_timestamp()) AS active
                 FROM {schema}.wallet_writer_fence
                 WHERE id = 1
                 FOR UPDATE"
            ),
            &[],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("verifying wallet_writer_fence", &err))?
        .ok_or_else(|| PostgresStoreError::WriterFenceLost {
            expected_term: fence.lease_term,
            reason: "wallet_writer_fence row 1 is absent".to_owned(),
        })?;
    let observed_owner: &str = row.get("owner_id");
    let observed_term = i64_to_u64(row.get::<_, i64>("lease_term"), "lease_term")?;
    let active: bool = row.get("active");
    if observed_owner != fence.owner_id || observed_term != fence.lease_term || !active {
        return Err(PostgresStoreError::WriterFenceLost {
            expected_term: fence.lease_term,
            reason: format!(
                "wallet_writer_fence mismatch (observed owner='{observed_owner}', term={observed_term}, active={active})"
            ),
        });
    }
    Ok(())
}

pub(crate) async fn renew_wallet_writer_fence(
    pool: &PostgresClientPool,
    fence: &PostgresWalletWriterFence,
    lease_ttl: Duration,
) -> Result<(), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let owner = fence.owner_id.clone();
    let expected_term = fence.lease_term;
    let term_i64 = u64_to_i64(expected_term, "lease_term")?;
    let ttl_secs = lease_ttl.as_secs_f64().max(1.0);
    pool.with_write_transaction("renewing wallet_writer_fence lease", move |txn| {
        Box::pin(async move {
            let renewed = txn
                .query_typed_opt(
                    &format!(
                        "UPDATE {schema}.wallet_writer_fence
                         SET lease_expires_at = clock_timestamp() + make_interval(secs => $3)
                         WHERE id = 1
                           AND owner_id = $1
                           AND lease_term = $2
                           AND lease_expires_at >= clock_timestamp()
                         RETURNING lease_term"
                    ),
                    &[
                        (&owner, Type::TEXT),
                        (&term_i64, Type::INT8),
                        (&ttl_secs, Type::FLOAT8),
                    ],
                )
                .await
                .map_err(|err| PostgresStoreError::sql("renewing wallet_writer_fence", &err))?;
            if renewed.is_none() {
                return Err(PostgresStoreError::WriterFenceLost {
                    expected_term,
                    reason: "wallet_writer_fence lease expired or was preempted before renewal"
                        .to_owned(),
                });
            }
            Ok((txn, ()))
        })
    })
    .await
}

const FENCE_RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn release_wallet_writer_fence(
    pool: &PostgresClientPool,
    fence: &PostgresWalletWriterFence,
) -> Result<(), PostgresStoreError> {
    const OPERATION: &str = "releasing wallet_writer_fence lease";
    let schema = pool.schema_name().to_owned();
    let owner = fence.owner_id.clone();
    let term_i64 = u64_to_i64(fence.lease_term, "lease_term")?;
    let release = pool.with_write_transaction(OPERATION, move |txn| {
        Box::pin(async move {
            txn.execute_typed(
                &format!(
                    "UPDATE {schema}.wallet_writer_fence
                     SET lease_expires_at = clock_timestamp() - interval '1 millisecond'
                     WHERE id = 1
                       AND owner_id = $1
                       AND lease_term = $2"
                ),
                &[(&owner, Type::TEXT), (&term_i64, Type::INT8)],
            )
            .await
            .map_err(|err| PostgresStoreError::sql(OPERATION, &err))?;
            Ok((txn, ()))
        })
    });
    tokio::time::timeout(FENCE_RELEASE_TIMEOUT, release)
        .await
        .map_err(|_| PostgresStoreError::WriteDeadlineElapsed {
            operation: OPERATION,
        })?
}

pub(crate) async fn begin_cold_build_wallet_store(
    pool: &PostgresClientPool,
    network: Network,
    supported_reorg_depth: u32,
    initial_settled_tip: BlockId,
    fence: &PostgresWalletWriterFence,
) -> Result<WalletStoreControlRecord, PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let fence = fence.clone();
    let control = WalletStoreControlRecord {
        network,
        supported_reorg_depth,
        writer_generation: 0,
        build_state: WalletProjectionBuildState::Building(WalletProjectionBuildPlan::new(
            initial_settled_tip,
        )),
    };
    let control_ret = control.clone();
    pool.with_write_transaction("initializing postgres wallet cold build", move |txn| {
        Box::pin(async move {
            verify_wallet_writer_fence_txn(&txn, &schema, &fence).await?;
            admit_wallet_build_in_txn(&txn, &schema, network).await?;
            let existing = txn
                .query_typed_opt(
                    &format!("SELECT * FROM {schema}.wallet_control WHERE id = 1 FOR UPDATE"),
                    &[],
                )
                .await
                .map_err(|err| {
                    PostgresStoreError::sql("locking wallet_control for cold build", &err)
                })?;
            if let Some(row) = existing {
                let decoded = decode_control_row(&row, network)?;
                match decoded.build_state {
                    WalletProjectionBuildState::Building(_) => {
                        truncate_non_fence_wallet_tables(&txn, &schema).await?;
                    }
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "WalletProjectionBuildState is #[non_exhaustive]"
                    )]
                    WalletProjectionBuildState::Ready(_) | _ => {
                        return Err(PostgresStoreError::StoreAlreadyReady { schema });
                    }
                }
            } else {
                require_empty_wallet_store(&txn, &schema).await?;
            }
            insert_control_row(&txn, &schema, &control).await?;
            Ok((txn, control))
        })
    })
    .await?;
    Ok(control_ret)
}

/// Admits the wallet header for the writer that starts a build in `txn`.
async fn admit_wallet_build_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
) -> Result<(), PostgresStoreError> {
    if admit_wallet_in_txn(txn, schema, network, AdmissionRole::Writer).await? {
        return Ok(());
    }
    Err(PostgresStoreError::admission(format!(
        "wallet schema '{schema}' holds no wallet store"
    )))
}

async fn truncate_non_fence_wallet_tables(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let tables = WALLET_REQUIRED_TABLES
        .iter()
        .copied()
        .filter(|table| *table != "wallet_writer_fence")
        .map(|table| format!("{schema}.{table}"))
        .collect::<Vec<_>>()
        .join(", ");
    txn.batch_execute(&format!("TRUNCATE {tables}"))
        .await
        .map_err(|err| PostgresStoreError::sql("discarding incomplete wallet build tables", &err))
}

pub(crate) async fn initialize_checkpointed_wallet_store(
    pool: &PostgresClientPool,
    control: &WalletStoreControlRecord,
    fence: &PostgresWalletWriterFence,
) -> Result<(), PostgresStoreError> {
    let schema = pool.schema_name().to_owned();
    let control = control.clone();
    let fence = fence.clone();
    pool.with_write_transaction("initializing checkpointed wallet store", move |txn| {
        Box::pin(async move {
            verify_wallet_writer_fence_txn(&txn, &schema, &fence).await?;
            admit_wallet_build_in_txn(&txn, &schema, control.network).await?;
            require_empty_wallet_store(&txn, &schema).await?;
            insert_control_row(&txn, &schema, &control).await?;
            if let WalletProjectionBuildState::Ready(ready) = &control.build_state {
                let height = u32_to_i32(ready.settled_tip.height.value(), "settled_tip_height")?;
                let hash = ready.settled_tip.hash.as_bytes();
                for table in SETTLED_BLOCK_HASH_TABLES {
                    txn.execute_typed(
                        &format!(
                            "INSERT INTO {schema}.{table} (height, block_hash)
                             VALUES ($1, $2)"
                        ),
                        &[(&height, Type::INT4), (&hash.as_slice(), Type::BYTEA)],
                    )
                    .await
                    .map_err(|err| {
                        PostgresStoreError::sql("inserting checkpoint settled_block_hash", &err)
                    })?;
                }
            }
            Ok((txn, ()))
        })
    })
    .await
}

const MAX_PRUNE_GRACE_SECS: u64 = 100 * 365 * 86_400;

pub(crate) async fn prune_displaced_live_blocks_with_grace(
    pool: &PostgresClientPool,
    grace_period: Duration,
    fence: Option<&PostgresWalletWriterFence>,
) -> Result<u64, PostgresStoreError> {
    let fence = fence
        .ok_or_else(|| PostgresStoreError::WriterFenceLost {
            expected_term: 0,
            reason: "wallet writer fence is required to prune displaced live blocks".to_owned(),
        })?
        .clone();
    let grace_secs = grace_period.as_secs_f64();
    if !grace_secs.is_finite() || grace_period.as_secs() > MAX_PRUNE_GRACE_SECS {
        return Err(PostgresStoreError::InvalidRequest {
            reason: format!("invalid displaced-block prune grace period: {grace_period:?}"),
        });
    }
    let schema = pool.schema_name().to_owned();
    let prune_sql = prune_displaced_live_blocks_sql(&schema)?;
    let term_i64 = u64_to_i64(fence.lease_term, "lease_term")?;
    pool.with_write_transaction("pruning displaced wallet live blocks", move |txn| {
        Box::pin(async move {
            verify_wallet_writer_fence_txn(&txn, &schema, &fence).await?;
            let ctrl_row = txn
                .query_typed_opt(
                    &format!(
                        "SELECT build_state FROM {schema}.wallet_control WHERE id = 1 FOR SHARE"
                    ),
                    &[],
                )
                .await
                .map_err(|err| {
                    PostgresStoreError::sql("checking wallet_control before prune", &err)
                })?
                .ok_or_else(|| PostgresStoreError::StoreNotReady {
                    schema: schema.clone(),
                })?;
            if ctrl_row.get::<_, i16>(0) != BUILD_STATE_READY {
                return Err(PostgresStoreError::StoreNotReady {
                    schema: schema.clone(),
                });
            }
            let cutoff: std::time::SystemTime = txn
                .query_typed_one(
                    "SELECT clock_timestamp() - make_interval(secs => $1)",
                    &[(&grace_secs, Type::FLOAT8)],
                )
                .await
                .map_err(|err| {
                    PostgresStoreError::sql("computing displaced block prune cutoff", &err)
                })?
                .get(0);
            let rows = txn
                .query_typed(
                    &prune_sql,
                    &[
                        (&fence.owner_id, Type::TEXT),
                        (&term_i64, Type::INT8),
                        (&cutoff, Type::TIMESTAMPTZ),
                    ],
                )
                .await
                .map_err(|err| {
                    PostgresStoreError::sql("pruning displaced live_block rows", &err)
                })?;
            u64::try_from(rows.len())
                .map(|count| (txn, count))
                .map_err(|_| PostgresStoreError::wallet_corrupt("pruned live_block count overflow"))
        })
    })
    .await
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TransitionLifecycle {
    ReadyToReady,
    BuildingToBuilding { next_tip_height: BlockHeight },
    BuildingToReady,
}

impl TransitionLifecycle {
    pub(crate) const fn defers_commit_flush(self) -> bool {
        matches!(self, Self::BuildingToBuilding { .. })
    }
}

pub(crate) struct WriteContext<'a> {
    pub(crate) schema: &'a str,
    pub(crate) expected_network: Network,
    pub(crate) supported_reorg_depth: u32,
    pub(crate) fence: Option<&'a PostgresWalletWriterFence>,
    pub(crate) lifecycle: TransitionLifecycle,
}

pub(crate) async fn apply_transition_batch_in_txn(
    txn: &Transaction<'_>,
    ctx: &WriteContext<'_>,
    publication: &WalletTransitionPublication,
) -> Result<(), PostgresStoreError> {
    if ctx.lifecycle.defers_commit_flush() {
        txn.batch_execute("SET LOCAL synchronous_commit = off")
            .await
            .map_err(|err| PostgresStoreError::sql("deferring cold-build commit flush", &err))?;
    }
    let schema = ctx.schema;
    let fence = ctx
        .fence
        .ok_or_else(|| PostgresStoreError::WriterFenceLost {
            expected_term: 0,
            reason: "wallet writer fence is required to apply transitions".to_owned(),
        })?;
    verify_wallet_writer_fence_txn(txn, schema, fence).await?;

    let old_control = lock_and_verify_control(txn, ctx, publication).await?;
    let active_blocks = load_active_live_blocks(txn, schema).await?;
    let (old_settled_h, old_tip_height) = control_heights(&old_control, &active_blocks)?;
    let (new_settled_h, new_tip_h) = publication_heights(ctx.lifecycle, &publication.control)?;

    let post_rollback_height = displace_rolled_back_blocks(
        txn,
        schema,
        &RollbackContext {
            active_blocks: &active_blocks,
            old_tip_height,
            new_tip_height: new_tip_h,
            batch: &publication.rows,
        },
    )
    .await?;

    let existing_settle_end = post_rollback_height.min(new_settled_h);
    if existing_settle_end > old_settled_h {
        settle_existing_live_blocks(txn, schema, old_settled_h, existing_settle_end).await?;
    }

    let created_outputs_index = index_created_outputs(&publication.rows, post_rollback_height);
    let replay_start_val = post_rollback_height
        .value()
        .checked_add(1)
        .ok_or_else(|| PostgresStoreError::wallet_transition_rejected("replay height overflow"))?;
    for h_val in replay_start_val..=new_tip_h.value() {
        let height = BlockHeight::new(h_val);
        if height > new_settled_h {
            apply_live_replay_block(
                txn,
                schema,
                height,
                &publication.rows,
                &created_outputs_index,
            )
            .await?;
        }
    }

    if new_settled_h > post_rollback_height {
        apply_newly_settled_replay_blocks(
            txn,
            schema,
            (post_rollback_height, new_settled_h),
            &publication.rows,
            &created_outputs_index,
        )
        .await?;
    }

    update_control_row_cas(
        txn,
        schema,
        &publication.control,
        publication.expected_previous_writer_generation,
    )
    .await
}

fn control_heights(
    control: &WalletStoreControlRecord,
    active_blocks: &BTreeMap<BlockHeight, [u8; 32]>,
) -> Result<(BlockHeight, BlockHeight), PostgresStoreError> {
    match &control.build_state {
        WalletProjectionBuildState::Ready(ready) => {
            Ok((ready.settled_tip.height, ready.source_position.tip.height))
        }
        WalletProjectionBuildState::Building(plan) => {
            let tip_height = active_blocks
                .keys()
                .max()
                .copied()
                .unwrap_or(plan.settled_tip.height);
            Ok((plan.settled_tip.height, tip_height))
        }
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "WalletProjectionBuildState is #[non_exhaustive]"
        )]
        _ => Err(PostgresStoreError::wallet_transition_rejected(
            "unsupported WalletProjectionBuildState variant",
        )),
    }
}

fn publication_heights(
    lifecycle: TransitionLifecycle,
    control: &WalletStoreControlRecord,
) -> Result<(BlockHeight, BlockHeight), PostgresStoreError> {
    match (lifecycle, &control.build_state) {
        (
            TransitionLifecycle::ReadyToReady | TransitionLifecycle::BuildingToReady,
            WalletProjectionBuildState::Ready(ready),
        ) => Ok((ready.settled_tip.height, ready.source_position.tip.height)),
        (
            TransitionLifecycle::BuildingToBuilding { next_tip_height },
            WalletProjectionBuildState::Building(plan),
        ) => {
            if next_tip_height < plan.settled_tip.height {
                return Err(PostgresStoreError::wallet_transition_rejected(
                    "building batch tip height precedes settled tip",
                ));
            }
            Ok((plan.settled_tip.height, next_tip_height))
        }
        _ => Err(PostgresStoreError::wallet_transition_rejected(
            "publication build_state disagrees with transition lifecycle",
        )),
    }
}

async fn lock_and_verify_control(
    txn: &Transaction<'_>,
    ctx: &WriteContext<'_>,
    publication: &WalletTransitionPublication,
) -> Result<WalletStoreControlRecord, PostgresStoreError> {
    let schema = ctx.schema;
    let ctrl_row = txn
        .query_typed_opt(
            &format!("SELECT * FROM {schema}.wallet_control WHERE id = 1 FOR UPDATE"),
            &[],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("locking wallet_control", &err))?
        .ok_or_else(|| PostgresStoreError::StoreNotReady {
            schema: schema.to_owned(),
        })?;
    let old_control = decode_control_row(&ctrl_row, ctx.expected_network)?;
    verify_lifecycle_states(schema, ctx.lifecycle, &old_control, &publication.control)?;
    if old_control.writer_generation != publication.expected_previous_writer_generation {
        return Err(PostgresStoreError::WalletWriterGenerationMismatch {
            expected: publication.expected_previous_writer_generation,
            observed: old_control.writer_generation,
        });
    }
    validate_publication_control(
        &old_control,
        publication,
        ctx.expected_network,
        ctx.supported_reorg_depth,
    )?;
    Ok(old_control)
}

fn verify_lifecycle_states(
    schema: &str,
    lifecycle: TransitionLifecycle,
    old_control: &WalletStoreControlRecord,
    new_control: &WalletStoreControlRecord,
) -> Result<(), PostgresStoreError> {
    match (
        lifecycle,
        &old_control.build_state,
        &new_control.build_state,
    ) {
        (
            TransitionLifecycle::ReadyToReady,
            WalletProjectionBuildState::Ready(_),
            WalletProjectionBuildState::Ready(_),
        ) => Ok(()),
        (
            TransitionLifecycle::BuildingToBuilding { .. },
            WalletProjectionBuildState::Building(old_plan),
            WalletProjectionBuildState::Building(new_plan),
        ) => {
            if new_plan.settled_tip.height < old_plan.settled_tip.height
                || (new_plan.settled_tip.height == old_plan.settled_tip.height
                    && new_plan.settled_tip.hash != old_plan.settled_tip.hash)
            {
                return Err(PostgresStoreError::wallet_transition_rejected(
                    "building batch settled_tip regressed",
                ));
            }
            Ok(())
        }
        (
            TransitionLifecycle::BuildingToReady,
            WalletProjectionBuildState::Building(old_plan),
            WalletProjectionBuildState::Ready(new_ready),
        ) => {
            if new_ready.settled_tip.height < old_plan.settled_tip.height
                || (new_ready.settled_tip.height == old_plan.settled_tip.height
                    && new_ready.settled_tip.hash != old_plan.settled_tip.hash)
            {
                return Err(PostgresStoreError::wallet_transition_rejected(
                    "ready publication settled_tip regressed from building state",
                ));
            }
            Ok(())
        }
        (TransitionLifecycle::ReadyToReady, WalletProjectionBuildState::Building(_), _) => {
            Err(PostgresStoreError::StoreNotReady {
                schema: schema.to_owned(),
            })
        }
        (
            TransitionLifecycle::BuildingToBuilding { .. } | TransitionLifecycle::BuildingToReady,
            WalletProjectionBuildState::Ready(_),
            _,
        ) => Err(PostgresStoreError::StoreAlreadyReady {
            schema: schema.to_owned(),
        }),
        _ => Err(PostgresStoreError::wallet_transition_rejected(
            "wallet transition publication build_state is incompatible with lifecycle",
        )),
    }
}

fn validate_publication_control(
    old_control: &WalletStoreControlRecord,
    publication: &WalletTransitionPublication,
    expected_network: Network,
    supported_reorg_depth: u32,
) -> Result<(), PostgresStoreError> {
    if Some(publication.control.writer_generation)
        != publication
            .expected_previous_writer_generation
            .checked_add(1)
    {
        return Err(PostgresStoreError::wallet_transition_rejected(
            "publication writer_generation must equal expected_previous_writer_generation + 1",
        ));
    }
    if publication.control.network != expected_network
        || old_control.network != expected_network
        || publication.control.supported_reorg_depth != supported_reorg_depth
        || old_control.supported_reorg_depth != supported_reorg_depth
    {
        return Err(PostgresStoreError::wallet_transition_rejected(
            "publication control network or supported_reorg_depth mismatch",
        ));
    }
    Ok(())
}

async fn load_active_live_blocks(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<BTreeMap<BlockHeight, [u8; 32]>, PostgresStoreError> {
    let rows = txn
        .query_typed(
            &format!(
                "SELECT height, block_hash
                 FROM {schema}.live_block
                 WHERE displaced = FALSE
                 ORDER BY height ASC"
            ),
            &[],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading active live_block rows", &err))?;
    let mut map = BTreeMap::new();
    for row in rows {
        let height = BlockHeight::new(i32_to_u32(row.get::<_, i32>(0), "live_block.height")?);
        let hash = slice_to_32(row.get::<_, &[u8]>(1), "live_block.block_hash")?;
        map.insert(height, hash);
    }
    Ok(map)
}

struct RollbackContext<'a> {
    active_blocks: &'a BTreeMap<BlockHeight, [u8; 32]>,
    old_tip_height: BlockHeight,
    new_tip_height: BlockHeight,
    batch: &'a WalletTransitionBatch,
}

async fn displace_rolled_back_blocks(
    txn: &Transaction<'_>,
    schema: &str,
    ctx: &RollbackContext<'_>,
) -> Result<BlockHeight, PostgresStoreError> {
    let mut first_displaced: Option<BlockHeight> = None;
    for (&height, active_hash) in ctx.active_blocks {
        let displaced_here = height > ctx.new_tip_height
            || match ctx.batch.block_hashes.get(&height) {
                Some(None) => true,
                Some(Some(wbh)) => wbh.block.hash.as_bytes() != *active_hash,
                None => false,
            };
        if displaced_here {
            first_displaced = Some(height);
            break;
        }
    }
    let Some(fork_height) = first_displaced else {
        return Ok(ctx.old_tip_height);
    };

    let displaced_hashes: Vec<&[u8]> = ctx
        .active_blocks
        .range(fork_height..)
        .map(|(_, hash)| hash.as_slice())
        .collect();
    let sql = displace_live_blocks_sql(schema)?;
    let updated = txn
        .execute_typed(&sql, &[(&displaced_hashes, Type::BYTEA_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql("displacing rolled-back live blocks", &err))?;
    if updated != u64::try_from(displaced_hashes.len()).unwrap_or(u64::MAX) {
        return Err(PostgresStoreError::wallet_corrupt(
            "displace_live_blocks affected unexpected row count",
        ));
    }
    let post_rollback = fork_height
        .value()
        .checked_sub(1)
        .ok_or_else(|| PostgresStoreError::wallet_transition_rejected("rollback below height 0"))?;
    Ok(BlockHeight::new(post_rollback))
}

fn index_created_outputs(
    batch: &WalletTransitionBatch,
    post_rollback_height: BlockHeight,
) -> BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput> {
    let mut created = BTreeMap::new();
    for (key, maybe_output) in &batch.unspent_outputs {
        if let Some(output) = maybe_output
            && output.created_at.block_height > post_rollback_height
        {
            created.insert(*key, output.clone());
        }
    }
    for undo in batch.reorg_undo.values().flatten() {
        for displaced in &undo.displaced_outputs {
            if displaced.created_at.block_height > post_rollback_height {
                created.insert(
                    WalletOutpointKey::new(displaced.outpoint),
                    displaced.clone(),
                );
            }
        }
    }
    created
}

struct ExpectedUndoMeta<'a> {
    block_hash: &'a [u8; 32],
    digest_before: &'a [u8; 42],
    digest_after: &'a [u8; 42],
    same_block_created: &'a [WalletOutpointKey],
}

async fn apply_live_replay_block(
    txn: &Transaction<'_>,
    schema: &str,
    height: BlockHeight,
    batch: &WalletTransitionBatch,
    created_outputs_index: &BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput>,
) -> Result<(), PostgresStoreError> {
    let wbh = batch
        .block_hashes
        .get(&height)
        .and_then(Option::as_ref)
        .ok_or_else(|| {
            PostgresStoreError::wallet_transition_rejected(format!(
                "missing block_hash_by_height for live replay height {}",
                height.value()
            ))
        })?;
    let undo = batch
        .reorg_undo
        .get(&height)
        .and_then(Option::as_ref)
        .ok_or_else(|| {
            PostgresStoreError::wallet_transition_rejected(format!(
                "missing reorg_undo for live replay height {}",
                height.value()
            ))
        })?;
    if undo.block != wbh.block {
        return Err(PostgresStoreError::wallet_transition_rejected(
            "reorg_undo.block disagrees with block_hash_by_height",
        ));
    }

    let (created_for_block, same_block_created) =
        partition_created_outputs(height, undo, created_outputs_index)?;
    let block_hash_bytes = wbh.block.hash.as_bytes();
    let parent_hash_bytes = undo.parent_hash.as_bytes();
    let digest_before = encode_sequence_digest_42(undo.source_sequence_digest_before);
    let digest_after = encode_sequence_digest_42(undo.source_sequence_digest_after);

    let inserted_fresh =
        admit_live_block_row(txn, schema, height, &block_hash_bytes, &parent_hash_bytes).await?;
    if !inserted_fresh {
        verify_readmitted_live_block(
            txn,
            schema,
            &ExpectedUndoMeta {
                block_hash: &block_hash_bytes,
                digest_before: &digest_before,
                digest_after: &digest_after,
                same_block_created: &same_block_created,
            },
        )
        .await?;
        return Ok(());
    }

    let same_block_encoded = encode_outpoint_keys(&same_block_created);
    txn.execute_typed(
        &format!(
            "UPDATE {schema}.live_block
             SET source_sequence_digest_before = $2,
                 source_sequence_digest_after = $3,
                 same_block_created_outpoints = $4
             WHERE block_hash = $1"
        ),
        &[
            (&block_hash_bytes.as_slice(), Type::BYTEA),
            (&digest_before.as_slice(), Type::BYTEA),
            (&digest_after.as_slice(), Type::BYTEA),
            (&same_block_encoded.as_deref(), Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("recording live_block undo digests", &err))?;

    insert_live_created_outputs(txn, schema, &block_hash_bytes, &created_for_block).await?;
    insert_live_spent_outputs(txn, schema, &block_hash_bytes, height, batch).await?;
    insert_live_address_transactions(txn, schema, &block_hash_bytes, height, batch).await?;
    insert_live_balance_deltas(txn, schema, &block_hash_bytes, &created_for_block, undo).await
}

fn partition_created_outputs<'a>(
    height: BlockHeight,
    undo: &WalletReorgUndo,
    created_outputs_index: &'a BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput>,
) -> Result<(Vec<&'a StoredWalletUnspentOutput>, Vec<WalletOutpointKey>), PostgresStoreError> {
    let mut created_for_block = Vec::new();
    let mut same_block_created = Vec::new();
    for &key in &undo.created_outpoints {
        if let Some(output) = created_outputs_index.get(&key) {
            if output.created_at.block_height != height {
                return Err(PostgresStoreError::wallet_transition_rejected(
                    "created output height disagrees with reorg_undo height",
                ));
            }
            created_for_block.push(output);
        } else {
            same_block_created.push(key);
        }
    }
    Ok((created_for_block, same_block_created))
}

async fn admit_live_block_row(
    txn: &Transaction<'_>,
    schema: &str,
    height: BlockHeight,
    block_hash: &[u8; 32],
    parent_hash: &[u8; 32],
) -> Result<bool, PostgresStoreError> {
    let admit_sql = admit_live_block_sql(schema)?;
    let height_i32 = u32_to_i32(height.value(), "live_block.height")?;
    let inserted_fresh: bool = txn
        .query_typed_opt(
            &admit_sql,
            &[
                (&block_hash.as_slice(), Type::BYTEA),
                (&height_i32, Type::INT4),
                (&parent_hash.as_slice(), Type::BYTEA),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("admitting live_block row", &err))?
        .ok_or_else(|| {
            PostgresStoreError::wallet_transition_rejected(format!(
                "live_block admission rejected at height {}",
                height.value()
            ))
        })?
        .get(0);
    Ok(inserted_fresh)
}

async fn verify_readmitted_live_block(
    txn: &Transaction<'_>,
    schema: &str,
    expected: &ExpectedUndoMeta<'_>,
) -> Result<(), PostgresStoreError> {
    let row = txn
        .query_typed_one(
            &format!(
                "SELECT source_sequence_digest_before, source_sequence_digest_after,
                        same_block_created_outpoints
                 FROM {schema}.live_block
                 WHERE block_hash = $1"
            ),
            &[(&expected.block_hash.as_slice(), Type::BYTEA)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("verifying re-admitted live_block", &err))?;
    let observed_before = row
        .get::<_, Option<&[u8]>>(0)
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing digest_before on re-admit"))?;
    let observed_after = row
        .get::<_, Option<&[u8]>>(1)
        .ok_or_else(|| PostgresStoreError::wallet_corrupt("missing digest_after on re-admit"))?;
    let observed_same_block = decode_outpoint_keys(row.get(2))?;
    if decode_sequence_digest_42(observed_before, "digest_before")?
        != decode_sequence_digest_42(expected.digest_before, "expected_before")?
        || decode_sequence_digest_42(observed_after, "digest_after")?
            != decode_sequence_digest_42(expected.digest_after, "expected_after")?
        || observed_same_block != expected.same_block_created
    {
        return Err(PostgresStoreError::wallet_corrupt(
            "re-admitted displaced live_block differs from expected undo digests",
        ));
    }
    Ok(())
}

async fn insert_live_created_outputs(
    txn: &Transaction<'_>,
    schema: &str,
    block_hash: &[u8; 32],
    outputs: &[&StoredWalletUnspentOutput],
) -> Result<(), PostgresStoreError> {
    if outputs.is_empty() {
        return Ok(());
    }
    let mut block_hashes = Vec::with_capacity(outputs.len());
    let mut txids = Vec::with_capacity(outputs.len());
    let mut out_idxs = Vec::with_capacity(outputs.len());
    let mut lock_hashes = Vec::with_capacity(outputs.len());
    let mut encoded_locks = Vec::with_capacity(outputs.len());
    let mut heights = Vec::with_capacity(outputs.len());
    let mut tx_idxs = Vec::with_capacity(outputs.len());
    let mut values = Vec::with_capacity(outputs.len());
    for output in outputs {
        block_hashes.push(block_hash.as_slice());
        txids.push(output.outpoint.transaction_id.as_bytes());
        out_idxs.push(u32_to_i32(output.outpoint.output_index, "output_index")?);
        lock_hashes.push(output.lock_hash().as_bytes());
        encoded_locks.push(encode_physical_lock(output)?);
        heights.push(u32_to_i32(
            output.created_at.block_height.value(),
            "creating_height",
        )?);
        tx_idxs.push(u32_to_i32(
            output.created_at.tx_index_in_block,
            "creating_tx_index",
        )?);
        values.push(u64_to_i64(output.value_zat, "output.value_zat")?);
    }
    let txid_slices: Vec<&[u8]> = txids.iter().map(<[u8; 32]>::as_slice).collect();
    let lock_hash_slices: Vec<&[u8]> = lock_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let encoded_lock_slices: Vec<&[u8]> = encoded_locks.iter().map(Vec::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.live_created_output (
                 block_hash, creating_txid, output_index, lock_hash, encoded_lock,
                 creating_height, creating_tx_index, value_zat
             )
             SELECT * FROM unnest(
                 $1::bytea[], $2::bytea[], $3::int4[], $4::bytea[],
                 $5::bytea[], $6::int4[], $7::int4[], $8::int8[]
             )"
        ),
        &[
            (&block_hashes, Type::BYTEA_ARRAY),
            (&txid_slices, Type::BYTEA_ARRAY),
            (&out_idxs, Type::INT4_ARRAY),
            (&lock_hash_slices, Type::BYTEA_ARRAY),
            (&encoded_lock_slices, Type::BYTEA_ARRAY),
            (&heights, Type::INT4_ARRAY),
            (&tx_idxs, Type::INT4_ARRAY),
            (&values, Type::INT8_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting live_created_output rows", &err))?;
    Ok(())
}

async fn insert_live_spent_outputs(
    txn: &Transaction<'_>,
    schema: &str,
    block_hash: &[u8; 32],
    height: BlockHeight,
    batch: &WalletTransitionBatch,
) -> Result<(), PostgresStoreError> {
    let mut block_hashes = Vec::new();
    let mut creating_txids = Vec::new();
    let mut out_idxs = Vec::new();
    let mut spending_txids = Vec::new();
    let mut spending_heights = Vec::new();
    let mut spending_tx_idxs = Vec::new();
    let mut input_idxs = Vec::new();
    let mut input_kinds = Vec::new();

    for (key, maybe_spent) in &batch.spent_outputs {
        let Some(spent) = maybe_spent else {
            continue;
        };
        if spent.spent_at.block_height != height {
            continue;
        }
        let outpoint = key.outpoint();
        block_hashes.push(block_hash.as_slice());
        creating_txids.push(outpoint.transaction_id.as_bytes());
        out_idxs.push(u32_to_i32(outpoint.output_index, "output_index")?);
        spending_txids.push(spent.spent_at.transaction_id.as_bytes());
        spending_heights.push(u32_to_i32(
            spent.spent_at.block_height.value(),
            "spending_height",
        )?);
        spending_tx_idxs.push(u32_to_i32(
            spent.spent_at.tx_index_in_block,
            "spending_tx_index",
        )?);
        input_idxs.push(u32_to_i32(spent.input_index, "input_index")?);
        input_kinds.push(input_kind_to_i16(spent.input_kind));
    }
    if block_hashes.is_empty() {
        return Ok(());
    }
    let creating_slices: Vec<&[u8]> = creating_txids.iter().map(<[u8; 32]>::as_slice).collect();
    let spending_slices: Vec<&[u8]> = spending_txids.iter().map(<[u8; 32]>::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.live_spent_output (
                 block_hash, creating_txid, output_index, spending_txid,
                 spending_height, spending_tx_index, input_index, input_kind
             )
             SELECT * FROM unnest(
                 $1::bytea[], $2::bytea[], $3::int4[], $4::bytea[],
                 $5::int4[], $6::int4[], $7::int4[], $8::int2[]
             )"
        ),
        &[
            (&block_hashes, Type::BYTEA_ARRAY),
            (&creating_slices, Type::BYTEA_ARRAY),
            (&out_idxs, Type::INT4_ARRAY),
            (&spending_slices, Type::BYTEA_ARRAY),
            (&spending_heights, Type::INT4_ARRAY),
            (&spending_tx_idxs, Type::INT4_ARRAY),
            (&input_idxs, Type::INT4_ARRAY),
            (&input_kinds, Type::INT2_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting live_spent_output rows", &err))?;
    Ok(())
}

async fn insert_live_address_transactions(
    txn: &Transaction<'_>,
    schema: &str,
    block_hash: &[u8; 32],
    height: BlockHeight,
    batch: &WalletTransitionBatch,
) -> Result<(), PostgresStoreError> {
    let mut block_hashes = Vec::new();
    let mut lock_hashes = Vec::new();
    let mut heights = Vec::new();
    let mut tx_idxs = Vec::new();
    let mut txids = Vec::new();

    for (key, maybe_txid) in &batch.address_transactions {
        let Some(txid) = maybe_txid else {
            continue;
        };
        if key.block_height() != height {
            continue;
        }
        block_hashes.push(block_hash.as_slice());
        lock_hashes.push(key.lock_hash().as_bytes());
        heights.push(u32_to_i32(key.block_height().value(), "block_height")?);
        tx_idxs.push(u32_to_i32(key.tx_index_in_block(), "tx_index_in_block")?);
        txids.push(txid.as_bytes());
    }
    if block_hashes.is_empty() {
        return Ok(());
    }
    let lock_slices: Vec<&[u8]> = lock_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let txid_slices: Vec<&[u8]> = txids.iter().map(<[u8; 32]>::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.live_address_transaction (
                 block_hash, lock_hash, block_height, tx_index_in_block, transaction_id
             )
             SELECT * FROM unnest($1::bytea[], $2::bytea[], $3::int4[], $4::int4[], $5::bytea[])"
        ),
        &[
            (&block_hashes, Type::BYTEA_ARRAY),
            (&lock_slices, Type::BYTEA_ARRAY),
            (&heights, Type::INT4_ARRAY),
            (&tx_idxs, Type::INT4_ARRAY),
            (&txid_slices, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting live_address_transaction rows", &err))?;
    Ok(())
}

async fn insert_live_balance_deltas(
    txn: &Transaction<'_>,
    schema: &str,
    block_hash: &[u8; 32],
    created_outputs: &[&StoredWalletUnspentOutput],
    undo: &WalletReorgUndo,
) -> Result<(), PostgresStoreError> {
    let mut deltas: BTreeMap<TransparentLockHash, i128> = BTreeMap::new();
    for output in created_outputs {
        let entry = deltas.entry(output.lock_hash()).or_insert(0);
        *entry += i128::from(output.value_zat);
    }
    for displaced in &undo.displaced_outputs {
        let entry = deltas.entry(displaced.lock_hash()).or_insert(0);
        *entry -= i128::from(displaced.value_zat);
    }

    let mut block_hashes = Vec::new();
    let mut lock_hashes = Vec::new();
    let mut delta_vals = Vec::new();
    for (lock_hash, delta) in deltas {
        if delta == 0 {
            continue;
        }
        let delta_i64 = i64::try_from(delta).map_err(|_| {
            PostgresStoreError::wallet_transition_rejected("address balance delta exceeds INT8")
        })?;
        block_hashes.push(block_hash.as_slice());
        lock_hashes.push(lock_hash.as_bytes());
        delta_vals.push(delta_i64);
    }
    if block_hashes.is_empty() {
        return Ok(());
    }
    let lock_slices: Vec<&[u8]> = lock_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.live_address_balance_delta (block_hash, lock_hash, balance_delta)
             SELECT * FROM unnest($1::bytea[], $2::bytea[], $3::int8[])"
        ),
        &[
            (&block_hashes, Type::BYTEA_ARRAY),
            (&lock_slices, Type::BYTEA_ARRAY),
            (&delta_vals, Type::INT8_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting live_address_balance_delta rows", &err))?;
    Ok(())
}

async fn settle_existing_live_blocks(
    txn: &Transaction<'_>,
    schema: &str,
    old_settled: BlockHeight,
    settle_end: BlockHeight,
) -> Result<(), PostgresStoreError> {
    let start_excl = u32_to_i32(old_settled.value(), "old_settled_height")?;
    let end_incl = u32_to_i32(settle_end.value(), "settle_end_height")?;

    for table in SETTLED_BLOCK_HASH_TABLES {
        txn.execute_typed(
            &format!(
                "INSERT INTO {schema}.{table} (height, block_hash)
                 SELECT height, block_hash
                 FROM {schema}.live_block
                 WHERE displaced = FALSE AND height > $1 AND height <= $2
                 ORDER BY height ASC"
            ),
            &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("settling block_hash rows", &err))?;
    }

    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.settled_unspent_output (
                 creating_txid, output_index, lock_hash, encoded_lock,
                 creating_height, creating_tx_index, value_zat
             )
             SELECT lco.creating_txid, lco.output_index, lco.lock_hash, lco.encoded_lock,
                    lco.creating_height, lco.creating_tx_index, lco.value_zat
             FROM {schema}.live_created_output AS lco
             JOIN {schema}.live_block AS lb ON lb.block_hash = lco.block_hash
             WHERE lb.displaced = FALSE AND lb.height > $1 AND lb.height <= $2"
        ),
        &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("settling created outputs", &err))?;

    txn.execute_typed(
        &format!(
            "DELETE FROM {schema}.settled_unspent_output AS suo
             USING {schema}.live_spent_output AS lso
             JOIN {schema}.live_block AS lb ON lb.block_hash = lso.block_hash
             WHERE lb.displaced = FALSE AND lb.height > $1 AND lb.height <= $2
               AND suo.creating_txid = lso.creating_txid
               AND suo.output_index = lso.output_index"
        ),
        &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("removing spent outputs from settled base", &err))?;

    settle_tx_spends_from_live(txn, schema, start_excl, end_incl).await?;
    settle_address_balances_from_live(txn, schema, start_excl, end_incl).await?;
    settle_address_txs_from_live(txn, schema, start_excl, end_incl).await?;

    txn.execute_typed(
        &format!(
            "DELETE FROM {schema}.live_block
             WHERE displaced = FALSE AND height > $1 AND height <= $2"
        ),
        &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("pruning settled live_block rows", &err))?;
    Ok(())
}

async fn settle_tx_spends_from_live(
    txn: &Transaction<'_>,
    schema: &str,
    start_excl: i32,
    end_incl: i32,
) -> Result<(), PostgresStoreError> {
    let rows = txn
        .query_typed(
            &format!(
                "SELECT lso.creating_txid, lso.output_index, lso.spending_txid,
                        lso.spending_height, lso.spending_tx_index,
                        lso.input_index, lso.input_kind
                 FROM {schema}.live_spent_output AS lso
                 JOIN {schema}.live_block AS lb ON lb.block_hash = lso.block_hash
                 WHERE lb.displaced = FALSE AND lb.height > $1 AND lb.height <= $2"
            ),
            &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading settling live_spent_output rows", &err))?;

    let mut grouped: BTreeMap<([u8; 32], i32), Vec<PackedSpendEntry>> = BTreeMap::new();
    for row in rows {
        let creating_txid = slice_to_32(row.get(0), "lso.creating_txid")?;
        let output_index = i32_to_u32(row.get(1), "lso.output_index")?;
        let spent =
            decode_physical_spent_row(row.get(2), row.get(3), row.get(4), row.get(5), row.get(6))?;
        let bucket = output_bucket_i32(output_index)?;
        grouped
            .entry((creating_txid, bucket))
            .or_default()
            .push(PackedSpendEntry {
                output_index,
                spent,
            });
    }
    upsert_settled_tx_spends(txn, schema, &grouped).await
}

async fn upsert_settled_tx_spends(
    txn: &Transaction<'_>,
    schema: &str,
    grouped: &BTreeMap<([u8; 32], i32), Vec<PackedSpendEntry>>,
) -> Result<(), PostgresStoreError> {
    if grouped.is_empty() {
        return Ok(());
    }
    let key_txids: Vec<[u8; 32]> = grouped.keys().map(|(txid, _)| *txid).collect();
    let key_txid_slices: Vec<&[u8]> = key_txids.iter().map(<[u8; 32]>::as_slice).collect();
    let key_buckets: Vec<i32> = grouped.keys().map(|(_, bucket)| *bucket).collect();

    let existing_rows = txn
        .query_typed(
            &format!(
                "SELECT sts.creating_txid, sts.output_bucket, sts.entry_count, sts.spends
                 FROM unnest($1::bytea[], $2::int4[]) WITH ORDINALITY
                     AS req(creating_txid, output_bucket, ord)
                 JOIN {schema}.settled_tx_spends AS sts
                   ON sts.creating_txid = req.creating_txid
                  AND sts.output_bucket = req.output_bucket
                 ORDER BY req.ord ASC
                 FOR UPDATE OF sts"
            ),
            &[
                (&key_txid_slices, Type::BYTEA_ARRAY),
                (&key_buckets, Type::INT4_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("locking settled_tx_spends buckets", &err))?;

    let mut existing: BTreeMap<([u8; 32], i32), (i16, Vec<u8>)> = BTreeMap::new();
    for row in existing_rows {
        let txid = slice_to_32(row.get(0), "sts.creating_txid")?;
        let bucket: i32 = row.get(1);
        let count: i16 = row.get(2);
        let spends: Vec<u8> = row.get(3);
        existing.insert((txid, bucket), (count, spends));
    }

    let mut out_txids = Vec::with_capacity(grouped.len());
    let mut out_buckets = Vec::with_capacity(grouped.len());
    let mut out_counts = Vec::with_capacity(grouped.len());
    let mut out_spends = Vec::with_capacity(grouped.len());
    for (&(txid, bucket), incoming) in grouped {
        let prev = existing
            .get(&(txid, bucket))
            .map(|(cnt, raw)| (raw.as_slice(), *cnt));
        let (entry_count, encoded) = merge_spend_bucket_bytes(prev, incoming, bucket)?;
        out_txids.push(txid);
        out_buckets.push(bucket);
        out_counts.push(entry_count);
        out_spends.push(encoded);
    }

    let out_txid_slices: Vec<&[u8]> = out_txids.iter().map(<[u8; 32]>::as_slice).collect();
    let out_spend_slices: Vec<&[u8]> = out_spends.iter().map(Vec::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.settled_tx_spends (
                 creating_txid, output_bucket, entry_count, spends
             )
             SELECT * FROM unnest($1::bytea[], $2::int4[], $3::int2[], $4::bytea[])
             ON CONFLICT (creating_txid, output_bucket) DO UPDATE
                 SET entry_count = EXCLUDED.entry_count,
                     spends = EXCLUDED.spends"
        ),
        &[
            (&out_txid_slices, Type::BYTEA_ARRAY),
            (&out_buckets, Type::INT4_ARRAY),
            (&out_counts, Type::INT2_ARRAY),
            (&out_spend_slices, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("upserting settled_tx_spends buckets", &err))?;
    Ok(())
}

async fn settle_address_balances_from_live(
    txn: &Transaction<'_>,
    schema: &str,
    start_excl: i32,
    end_incl: i32,
) -> Result<(), PostgresStoreError> {
    let rows = txn
        .query_typed(
            &format!(
                "SELECT d.lock_hash, SUM(d.balance_delta)::INT8 AS delta_sum, sab.balance_zat
                 FROM {schema}.live_address_balance_delta AS d
                 JOIN {schema}.live_block AS lb ON lb.block_hash = d.block_hash
                 LEFT JOIN {schema}.settled_address_balance AS sab ON sab.lock_hash = d.lock_hash
                 WHERE lb.displaced = FALSE AND lb.height > $1 AND lb.height <= $2
                 GROUP BY d.lock_hash, sab.balance_zat"
            ),
            &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("aggregating settling balance deltas", &err))?;

    let mut updates: BTreeMap<TransparentLockHash, u64> = BTreeMap::new();
    for row in rows {
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(row.get(0), "d.lock_hash")?);
        let delta_sum: i64 = row.get(1);
        let existing: Option<i64> = row.get(2);
        let base = existing.unwrap_or(0);
        let next = i128::from(base) + i128::from(delta_sum);
        if next < 0 {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "settled address balance underflow ({next})"
            )));
        }
        let next_u64 = u64::try_from(next)
            .map_err(|_| PostgresStoreError::wallet_corrupt("settled address balance overflow"))?;
        updates.insert(lock_hash, next_u64);
    }
    apply_settled_address_balance_updates(txn, schema, &updates).await
}

async fn apply_settled_address_balance_updates(
    txn: &Transaction<'_>,
    schema: &str,
    updates: &BTreeMap<TransparentLockHash, u64>,
) -> Result<(), PostgresStoreError> {
    let mut delete_hashes = Vec::new();
    let mut upsert_hashes = Vec::new();
    let mut upsert_vals = Vec::new();
    for (lock_hash, &bal) in updates {
        if bal == 0 {
            delete_hashes.push(lock_hash.as_bytes());
        } else {
            upsert_hashes.push(lock_hash.as_bytes());
            upsert_vals.push(u64_to_i64(bal, "settled_address_balance")?);
        }
    }
    if !delete_hashes.is_empty() {
        let del_slices: Vec<&[u8]> = delete_hashes.iter().map(<[u8; 32]>::as_slice).collect();
        txn.execute_typed(
            &format!(
                "DELETE FROM {schema}.settled_address_balance WHERE lock_hash = ANY($1::bytea[])"
            ),
            &[(&del_slices, Type::BYTEA_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("deleting zero settled_address_balance", &err))?;
    }
    if !upsert_hashes.is_empty() {
        let up_slices: Vec<&[u8]> = upsert_hashes.iter().map(<[u8; 32]>::as_slice).collect();
        txn.execute_typed(
            &format!(
                "INSERT INTO {schema}.settled_address_balance (lock_hash, balance_zat)
                 SELECT * FROM unnest($1::bytea[], $2::int8[])
                 ON CONFLICT (lock_hash) DO UPDATE
                     SET balance_zat = EXCLUDED.balance_zat"
            ),
            &[
                (&up_slices, Type::BYTEA_ARRAY),
                (&upsert_vals, Type::INT8_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("upserting settled_address_balance", &err))?;
    }
    Ok(())
}

async fn settle_address_txs_from_live(
    txn: &Transaction<'_>,
    schema: &str,
    start_excl: i32,
    end_incl: i32,
) -> Result<(), PostgresStoreError> {
    let rows = txn
        .query_typed(
            &format!(
                "SELECT lat.lock_hash, lat.block_height, lat.tx_index_in_block, lat.transaction_id
                 FROM {schema}.live_address_transaction AS lat
                 JOIN {schema}.live_block AS lb ON lb.block_hash = lat.block_hash
                 WHERE lb.displaced = FALSE AND lb.height > $1 AND lb.height <= $2
                 ORDER BY lat.lock_hash ASC, lat.block_height ASC, lat.tx_index_in_block ASC"
            ),
            &[(&start_excl, Type::INT4), (&end_incl, Type::INT4)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reading settling address transactions", &err))?;

    let mut grouped: BTreeMap<TransparentLockHash, Vec<(u32, u32, TransactionId)>> =
        BTreeMap::new();
    for row in rows {
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(row.get(0), "lock_hash")?);
        let h = i32_to_u32(row.get(1), "block_height")?;
        let tx_idx = i32_to_u32(row.get(2), "tx_index_in_block")?;
        let txid = TransactionId::from_bytes(slice_to_32(row.get(3), "transaction_id")?);
        grouped
            .entry(lock_hash)
            .or_default()
            .push((h, tx_idx, txid));
    }
    append_settled_address_tx_chunks(txn, schema, &grouped).await
}

struct ExistingLastChunk {
    first_h: i32,
    first_tx: i32,
    last_h: u32,
    last_tx: u32,
    entry_count: usize,
    entries: Vec<u8>,
}

#[derive(Default)]
struct SettledChunkUpdateBatch {
    lock_hashes: Vec<[u8; 32]>,
    first_heights: Vec<i32>,
    first_tx_indices: Vec<i32>,
    last_heights: Vec<i32>,
    last_tx_indices: Vec<i32>,
    entry_counts: Vec<i16>,
    entries: Vec<Vec<u8>>,
}

#[derive(Default)]
struct SettledChunkInsertBatch {
    lock_hashes: Vec<[u8; 32]>,
    first_heights: Vec<i32>,
    first_tx_indices: Vec<i32>,
    last_heights: Vec<i32>,
    last_tx_indices: Vec<i32>,
    entry_counts: Vec<i16>,
    entries: Vec<Vec<u8>>,
}

async fn append_settled_address_tx_chunks(
    txn: &Transaction<'_>,
    schema: &str,
    grouped: &BTreeMap<TransparentLockHash, Vec<(u32, u32, TransactionId)>>,
) -> Result<(), PostgresStoreError> {
    let lock_hashes: Vec<[u8; 32]> = grouped
        .iter()
        .filter(|(_, entries)| !entries.is_empty())
        .map(|(lock_hash, _)| lock_hash.as_bytes())
        .collect();
    if lock_hashes.is_empty() {
        return Ok(());
    }
    let mut existing = lock_last_settled_chunks(txn, schema, &lock_hashes).await?;
    let (updates, inserts) = build_settled_chunk_batches(grouped, &mut existing)?;
    execute_settled_chunk_updates(txn, schema, &updates).await?;
    execute_settled_chunk_inserts(txn, schema, &inserts).await
}

async fn lock_last_settled_chunks(
    txn: &Transaction<'_>,
    schema: &str,
    lock_hashes: &[[u8; 32]],
) -> Result<BTreeMap<TransparentLockHash, ExistingLastChunk>, PostgresStoreError> {
    let lock_slices: Vec<&[u8]> = lock_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let rows = txn
        .query_typed(
            &format!(
                "SELECT req.lock_hash, c.first_height, c.first_tx_index,
                        c.last_height, c.last_tx_index, c.entry_count, c.entries
                 FROM unnest($1::bytea[]) WITH ORDINALITY AS req(lock_hash, ord)
                 JOIN LATERAL (
                     SELECT satc.first_height, satc.first_tx_index,
                            satc.last_height, satc.last_tx_index, satc.entry_count, satc.entries
                     FROM {schema}.settled_address_tx_chunk AS satc
                     WHERE satc.lock_hash = req.lock_hash
                     ORDER BY satc.first_height DESC, satc.first_tx_index DESC
                     LIMIT 1
                     FOR UPDATE
                 ) AS c ON TRUE
                 ORDER BY req.ord ASC"
            ),
            &[(&lock_slices, Type::BYTEA_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("locking last settled_address_tx_chunk", &err))?;

    let mut existing = BTreeMap::new();
    for row in rows {
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(row.get(0), "lock_hash")?);
        let entry_count = usize::try_from(row.get::<_, i16>(5)).map_err(|_| {
            PostgresStoreError::wallet_corrupt("negative settled_address_tx_chunk entry_count")
        })?;
        let chunk = ExistingLastChunk {
            first_h: row.get(1),
            first_tx: row.get(2),
            last_h: i32_to_u32(row.get(3), "last_height")?,
            last_tx: i32_to_u32(row.get(4), "last_tx_index")?,
            entry_count,
            entries: row.get(6),
        };
        if existing.insert(lock_hash, chunk).is_some() {
            return Err(PostgresStoreError::wallet_corrupt(
                "duplicate last settled_address_tx_chunk row",
            ));
        }
    }
    Ok(existing)
}

fn build_settled_chunk_batches(
    grouped: &BTreeMap<TransparentLockHash, Vec<(u32, u32, TransactionId)>>,
    existing: &mut BTreeMap<TransparentLockHash, ExistingLastChunk>,
) -> Result<(SettledChunkUpdateBatch, SettledChunkInsertBatch), PostgresStoreError> {
    let mut updates = SettledChunkUpdateBatch::default();
    let mut inserts = SettledChunkInsertBatch::default();
    for (lock_hash, entries) in grouped {
        if entries.is_empty() {
            continue;
        }
        let lock_bytes = lock_hash.as_bytes();
        let remaining = if let Some(mut last_chunk) = existing.remove(lock_hash) {
            if (entries[0].0, entries[0].1) <= (last_chunk.last_h, last_chunk.last_tx) {
                return Err(PostgresStoreError::wallet_corrupt(
                    "settling address transaction precedes existing settled chunk",
                ));
            }
            if last_chunk.entry_count < WALLET_ADDRESS_TX_CHUNK_ENTRIES {
                let take =
                    (WALLET_ADDRESS_TX_CHUNK_ENTRIES - last_chunk.entry_count).min(entries.len());
                let (head, tail) = entries.split_at(take);
                last_chunk
                    .entries
                    .reserve(head.len() * WALLET_PACKED_ENTRY_BYTES);
                for &(h, tx_idx, txid) in head {
                    encode_packed_tx_entry(h, tx_idx, txid, &mut last_chunk.entries);
                }
                let new_count =
                    i16::try_from(last_chunk.entry_count + head.len()).map_err(|_| {
                        PostgresStoreError::wallet_corrupt("chunk entry_count overflow")
                    })?;
                let (new_last_h, new_last_tx, _) = head[head.len() - 1];
                updates.lock_hashes.push(lock_bytes);
                updates.first_heights.push(last_chunk.first_h);
                updates.first_tx_indices.push(last_chunk.first_tx);
                updates
                    .last_heights
                    .push(u32_to_i32(new_last_h, "last_height")?);
                updates
                    .last_tx_indices
                    .push(u32_to_i32(new_last_tx, "last_tx_index")?);
                updates.entry_counts.push(new_count);
                updates.entries.push(last_chunk.entries);
                tail
            } else {
                entries.as_slice()
            }
        } else {
            entries.as_slice()
        };
        push_new_settled_chunks(&mut inserts, lock_bytes, remaining)?;
    }
    Ok((updates, inserts))
}

fn push_new_settled_chunks(
    inserts: &mut SettledChunkInsertBatch,
    lock_bytes: [u8; 32],
    remaining: &[(u32, u32, TransactionId)],
) -> Result<(), PostgresStoreError> {
    for chunk in remaining.chunks(WALLET_ADDRESS_TX_CHUNK_ENTRIES) {
        let mut buf = Vec::with_capacity(chunk.len() * WALLET_PACKED_ENTRY_BYTES);
        for &(h, tx_idx, txid) in chunk {
            encode_packed_tx_entry(h, tx_idx, txid, &mut buf);
        }
        let first = chunk[0];
        let last = chunk[chunk.len() - 1];
        let count_i16 = i16::try_from(chunk.len())
            .map_err(|_| PostgresStoreError::wallet_corrupt("chunk entry_count overflow"))?;
        inserts.lock_hashes.push(lock_bytes);
        inserts
            .first_heights
            .push(u32_to_i32(first.0, "first_height")?);
        inserts
            .first_tx_indices
            .push(u32_to_i32(first.1, "first_tx_index")?);
        inserts
            .last_heights
            .push(u32_to_i32(last.0, "last_height")?);
        inserts
            .last_tx_indices
            .push(u32_to_i32(last.1, "last_tx_index")?);
        inserts.entry_counts.push(count_i16);
        inserts.entries.push(buf);
    }
    Ok(())
}

async fn execute_settled_chunk_updates(
    txn: &Transaction<'_>,
    schema: &str,
    updates: &SettledChunkUpdateBatch,
) -> Result<(), PostgresStoreError> {
    if updates.lock_hashes.is_empty() {
        return Ok(());
    }
    let lock_slices: Vec<&[u8]> = updates
        .lock_hashes
        .iter()
        .map(<[u8; 32]>::as_slice)
        .collect();
    let entry_slices: Vec<&[u8]> = updates.entries.iter().map(Vec::as_slice).collect();
    let updated_rows = txn
        .execute_typed(
            &format!(
                "UPDATE {schema}.settled_address_tx_chunk AS satc
                 SET last_height = u.last_height,
                     last_tx_index = u.last_tx_index,
                     entry_count = u.entry_count,
                     entries = u.entries
                 FROM unnest(
                     $1::bytea[], $2::int4[], $3::int4[],
                     $4::int4[], $5::int4[], $6::int2[], $7::bytea[]
                 ) AS u(
                     lock_hash, first_height, first_tx_index,
                     last_height, last_tx_index, entry_count, entries
                 )
                 WHERE satc.lock_hash = u.lock_hash
                   AND satc.first_height = u.first_height
                   AND satc.first_tx_index = u.first_tx_index"
            ),
            &[
                (&lock_slices, Type::BYTEA_ARRAY),
                (&updates.first_heights, Type::INT4_ARRAY),
                (&updates.first_tx_indices, Type::INT4_ARRAY),
                (&updates.last_heights, Type::INT4_ARRAY),
                (&updates.last_tx_indices, Type::INT4_ARRAY),
                (&updates.entry_counts, Type::INT2_ARRAY),
                (&entry_slices, Type::BYTEA_ARRAY),
            ],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("updating settled_address_tx_chunk", &err))?;
    if updated_rows != u64::try_from(updates.lock_hashes.len()).unwrap_or(u64::MAX) {
        return Err(PostgresStoreError::wallet_corrupt(
            "settled_address_tx_chunk batch update affected unexpected row count",
        ));
    }
    Ok(())
}

async fn execute_settled_chunk_inserts(
    txn: &Transaction<'_>,
    schema: &str,
    inserts: &SettledChunkInsertBatch,
) -> Result<(), PostgresStoreError> {
    if inserts.lock_hashes.is_empty() {
        return Ok(());
    }
    let lock_slices: Vec<&[u8]> = inserts
        .lock_hashes
        .iter()
        .map(<[u8; 32]>::as_slice)
        .collect();
    let entry_slices: Vec<&[u8]> = inserts.entries.iter().map(Vec::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.settled_address_tx_chunk (
                 lock_hash, first_height, first_tx_index,
                 last_height, last_tx_index, entry_count, entries
             )
             SELECT * FROM unnest(
                 $1::bytea[], $2::int4[], $3::int4[],
                 $4::int4[], $5::int4[], $6::int2[], $7::bytea[]
             )"
        ),
        &[
            (&lock_slices, Type::BYTEA_ARRAY),
            (&inserts.first_heights, Type::INT4_ARRAY),
            (&inserts.first_tx_indices, Type::INT4_ARRAY),
            (&inserts.last_heights, Type::INT4_ARRAY),
            (&inserts.last_tx_indices, Type::INT4_ARRAY),
            (&inserts.entry_counts, Type::INT2_ARRAY),
            (&entry_slices, Type::BYTEA_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting settled_address_tx_chunk", &err))?;
    Ok(())
}

async fn apply_newly_settled_replay_blocks(
    txn: &Transaction<'_>,
    schema: &str,
    (post_rollback_height, new_settled_h): (BlockHeight, BlockHeight),
    batch: &WalletTransitionBatch,
    created_outputs_index: &BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput>,
) -> Result<(), PostgresStoreError> {
    let start_h = post_rollback_height
        .value()
        .checked_add(1)
        .ok_or_else(|| PostgresStoreError::wallet_transition_rejected("replay height overflow"))?;

    let mut settled_hashes_h = Vec::new();
    let mut settled_hashes_b = Vec::new();
    for h_val in start_h..=new_settled_h.value() {
        let height = BlockHeight::new(h_val);
        let wbh = batch
            .block_hashes
            .get(&height)
            .and_then(Option::as_ref)
            .ok_or_else(|| {
                PostgresStoreError::wallet_transition_rejected(
                    "missing block_hash_by_height for settled replay block",
                )
            })?;
        settled_hashes_h.push(u32_to_i32(h_val, "settled_block_hash.height")?);
        settled_hashes_b.push(wbh.block.hash.as_bytes());
    }
    if !settled_hashes_h.is_empty() {
        let hash_slices: Vec<&[u8]> = settled_hashes_b.iter().map(<[u8; 32]>::as_slice).collect();
        for table in SETTLED_BLOCK_HASH_TABLES {
            txn.execute_typed(
                &format!(
                    "INSERT INTO {schema}.{table} (height, block_hash)
                     SELECT * FROM unnest($1::int4[], $2::bytea[])"
                ),
                &[
                    (&settled_hashes_h, Type::INT4_ARRAY),
                    (&hash_slices, Type::BYTEA_ARRAY),
                ],
            )
            .await
            .map_err(|err| {
                PostgresStoreError::sql("inserting settled replay block hashes", &err)
            })?;
        }
    }

    let settled_spent_keys: BTreeSet<WalletOutpointKey> = batch
        .spent_outputs
        .iter()
        .filter_map(|(k, v)| {
            v.as_ref()
                .filter(|s| s.spent_at.block_height <= new_settled_h)
                .map(|_| *k)
        })
        .collect();
    let settled_created: Vec<&StoredWalletUnspentOutput> = created_outputs_index
        .iter()
        .filter_map(|(k, out)| {
            (out.created_at.block_height <= new_settled_h && !settled_spent_keys.contains(k))
                .then_some(out)
        })
        .collect();
    insert_settled_unspent_outputs(txn, schema, &settled_created).await?;
    apply_settled_spends(txn, schema, new_settled_h, batch).await?;

    let mut tx_grouped: BTreeMap<TransparentLockHash, Vec<(u32, u32, TransactionId)>> =
        BTreeMap::new();
    for (key, maybe_txid) in &batch.address_transactions {
        let Some(txid) = maybe_txid else {
            continue;
        };
        if key.block_height() > post_rollback_height && key.block_height() <= new_settled_h {
            tx_grouped.entry(key.lock_hash()).or_default().push((
                key.block_height().value(),
                key.tx_index_in_block(),
                *txid,
            ));
        }
    }
    append_settled_address_tx_chunks(txn, schema, &tx_grouped).await?;
    reconcile_settled_address_balances(txn, schema, batch).await
}

async fn insert_settled_unspent_outputs(
    txn: &Transaction<'_>,
    schema: &str,
    outputs: &[&StoredWalletUnspentOutput],
) -> Result<(), PostgresStoreError> {
    if outputs.is_empty() {
        return Ok(());
    }
    let mut txids = Vec::with_capacity(outputs.len());
    let mut out_idxs = Vec::with_capacity(outputs.len());
    let mut lock_hashes = Vec::with_capacity(outputs.len());
    let mut encoded_locks = Vec::with_capacity(outputs.len());
    let mut heights = Vec::with_capacity(outputs.len());
    let mut tx_idxs = Vec::with_capacity(outputs.len());
    let mut values = Vec::with_capacity(outputs.len());
    for output in outputs {
        txids.push(output.outpoint.transaction_id.as_bytes());
        out_idxs.push(u32_to_i32(output.outpoint.output_index, "output_index")?);
        lock_hashes.push(output.lock_hash().as_bytes());
        encoded_locks.push(encode_physical_lock(output)?);
        heights.push(u32_to_i32(
            output.created_at.block_height.value(),
            "creating_height",
        )?);
        tx_idxs.push(u32_to_i32(
            output.created_at.tx_index_in_block,
            "creating_tx_index",
        )?);
        values.push(u64_to_i64(output.value_zat, "output.value_zat")?);
    }
    let txid_slices: Vec<&[u8]> = txids.iter().map(<[u8; 32]>::as_slice).collect();
    let lock_slices: Vec<&[u8]> = lock_hashes.iter().map(<[u8; 32]>::as_slice).collect();
    let encoded_slices: Vec<&[u8]> = encoded_locks.iter().map(Vec::as_slice).collect();
    txn.execute_typed(
        &format!(
            "INSERT INTO {schema}.settled_unspent_output (
                 creating_txid, output_index, lock_hash, encoded_lock,
                 creating_height, creating_tx_index, value_zat
             )
             SELECT * FROM unnest(
                 $1::bytea[], $2::int4[], $3::bytea[], $4::bytea[],
                 $5::int4[], $6::int4[], $7::int8[]
             )"
        ),
        &[
            (&txid_slices, Type::BYTEA_ARRAY),
            (&out_idxs, Type::INT4_ARRAY),
            (&lock_slices, Type::BYTEA_ARRAY),
            (&encoded_slices, Type::BYTEA_ARRAY),
            (&heights, Type::INT4_ARRAY),
            (&tx_idxs, Type::INT4_ARRAY),
            (&values, Type::INT8_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting settled_unspent_output rows", &err))?;
    Ok(())
}

async fn apply_settled_spends(
    txn: &Transaction<'_>,
    schema: &str,
    new_settled_h: BlockHeight,
    batch: &WalletTransitionBatch,
) -> Result<(), PostgresStoreError> {
    let mut creating_txids = Vec::new();
    let mut out_idxs = Vec::new();
    let mut grouped: BTreeMap<([u8; 32], i32), Vec<PackedSpendEntry>> = BTreeMap::new();

    for (key, maybe_spent) in &batch.spent_outputs {
        let Some(spent) = maybe_spent else {
            continue;
        };
        if spent.spent_at.block_height > new_settled_h {
            continue;
        }
        let outpoint = key.outpoint();
        let txid = outpoint.transaction_id.as_bytes();
        let out_idx = u32_to_i32(outpoint.output_index, "output_index")?;
        let bucket = output_bucket_i32(outpoint.output_index)?;
        creating_txids.push(txid);
        out_idxs.push(out_idx);
        grouped
            .entry((txid, bucket))
            .or_default()
            .push(PackedSpendEntry {
                output_index: outpoint.output_index,
                spent: *spent,
            });
    }
    if creating_txids.is_empty() {
        return Ok(());
    }
    let creating_slices: Vec<&[u8]> = creating_txids.iter().map(<[u8; 32]>::as_slice).collect();
    txn.execute_typed(
        &format!(
            "DELETE FROM {schema}.settled_unspent_output AS suo
             USING unnest($1::bytea[], $2::int4[]) AS spent(creating_txid, output_index)
             WHERE suo.creating_txid = spent.creating_txid
               AND suo.output_index = spent.output_index"
        ),
        &[
            (&creating_slices, Type::BYTEA_ARRAY),
            (&out_idxs, Type::INT4_ARRAY),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("deleting settled spent outputs", &err))?;

    upsert_settled_tx_spends(txn, schema, &grouped).await
}

async fn reconcile_settled_address_balances(
    txn: &Transaction<'_>,
    schema: &str,
    batch: &WalletTransitionBatch,
) -> Result<(), PostgresStoreError> {
    if batch.address_balances.is_empty() {
        return Ok(());
    }
    let lock_bytes: Vec<[u8; 32]> = batch
        .address_balances
        .keys()
        .map(|k| k.as_bytes())
        .collect();
    let lock_slices: Vec<&[u8]> = lock_bytes.iter().map(<[u8; 32]>::as_slice).collect();
    let rows = txn
        .query_typed(
            &format!(
                "SELECT req.lock_hash,
                        COALESCE((
                            SELECT SUM(d.balance_delta)::INT8
                            FROM {schema}.live_address_balance_delta AS d
                            JOIN {schema}.live_block AS lb ON lb.block_hash = d.block_hash
                            WHERE lb.displaced = FALSE AND d.lock_hash = req.lock_hash
                        ), 0)::INT8 AS live_delta
                 FROM unnest($1::bytea[]) AS req(lock_hash)"
            ),
            &[(&lock_slices, Type::BYTEA_ARRAY)],
        )
        .await
        .map_err(|err| PostgresStoreError::sql("reconciling settled_address_balance", &err))?;

    let mut updates = BTreeMap::new();
    for row in rows {
        let lock_hash = TransparentLockHash::from_bytes(slice_to_32(row.get(0), "req.lock_hash")?);
        let live_delta: i64 = row.get(1);
        let final_balance = batch
            .address_balances
            .get(&lock_hash)
            .and_then(|opt| opt.map(|b| b.balance_zat))
            .unwrap_or(0);
        let settled_bal = i128::from(final_balance) - i128::from(live_delta);
        if settled_bal < 0 {
            return Err(PostgresStoreError::wallet_corrupt(format!(
                "reconciled settled address balance underflow ({settled_bal})"
            )));
        }
        let settled_u64 = u64::try_from(settled_bal)
            .map_err(|_| PostgresStoreError::wallet_corrupt("settled balance overflow"))?;
        updates.insert(lock_hash, settled_u64);
    }
    apply_settled_address_balance_updates(txn, schema, &updates).await
}

fn insert_control_sql(schema: &str) -> String {
    format!(
        "INSERT INTO {schema}.wallet_control (
             id, store_identity, schema_version, value_encoding_version, network_id,
             canonical_contract_identity, required_canonical_replay_format_version,
             required_canonical_facts_digest_version, required_canonical_sequence_digest_version,
             supported_reorg_depth, writer_generation, build_state,
             settled_tip_height, settled_tip_hash,
             source_chain_epoch_id, source_tip_height, source_tip_hash,
             source_event_sequence, source_event_cursor, source_sequence_digest_version,
             source_sequence_block_count, source_sequence_digest, accumulator_version,
             projection_accumulator, transparent_unspent_output_count,
             transparent_unspent_output_by_address_count, transparent_spent_output_count,
             transparent_address_transaction_count, transparent_address_balance_count,
             reorg_undo_count, block_hash_by_height_count, utxo_count, total_value_zat,
             utxo_commitment_scheme_id, utxo_commitment
         ) VALUES (
             1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
             $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25,
             $26, $27, $28, $29, $30, $31, $32, $33, $34
         )"
    )
}

fn update_control_cas_sql(schema: &str) -> String {
    format!(
        "UPDATE {schema}.wallet_control
         SET writer_generation = $1,
             build_state = {BUILD_STATE_READY},
             settled_tip_height = $2,
             settled_tip_hash = $3,
             source_chain_epoch_id = $4,
             source_tip_height = $5,
             source_tip_hash = $6,
             source_event_sequence = $7,
             source_event_cursor = $8,
             source_sequence_digest_version = $9,
             source_sequence_block_count = $10,
             source_sequence_digest = $11,
             accumulator_version = $12,
             projection_accumulator = $13,
             transparent_unspent_output_count = $14,
             transparent_unspent_output_by_address_count = $15,
             transparent_spent_output_count = $16,
             transparent_address_transaction_count = $17,
             transparent_address_balance_count = $18,
             reorg_undo_count = $19,
             block_hash_by_height_count = $20,
             utxo_count = $21,
             total_value_zat = $22,
             utxo_commitment_scheme_id = $23,
             utxo_commitment = $24,
             updated_at = clock_timestamp()
         WHERE id = 1
           AND writer_generation = $25"
    )
}

async fn insert_control_row(
    txn: &Transaction<'_>,
    schema: &str,
    control: &WalletStoreControlRecord,
) -> Result<(), PostgresStoreError> {
    let network_id = i32::try_from(control.network.id())
        .map_err(|_| PostgresStoreError::config("network id overflow"))?;
    let supported_reorg_depth = u32_to_i64(control.supported_reorg_depth);
    let writer_generation = u64_to_i64(control.writer_generation, "writer_generation")?;
    let (build_state, settled_tip, ready_params) = match &control.build_state {
        WalletProjectionBuildState::Building(plan) => {
            (BUILD_STATE_BUILDING, plan.settled_tip, None)
        }
        WalletProjectionBuildState::Ready(evidence) => (
            BUILD_STATE_READY,
            evidence.settled_tip,
            Some(ControlReadyParams::from_evidence(evidence)?),
        ),
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "WalletProjectionBuildState is #[non_exhaustive]"
        )]
        _ => {
            return Err(PostgresStoreError::config(
                "unsupported WalletProjectionBuildState variant",
            ));
        }
    };
    let settled_h = u32_to_i64(settled_tip.height.value());
    let settled_hash = settled_tip.hash.as_bytes();
    let r = ready_params.as_ref();
    let sql = insert_control_sql(schema);
    let replay_fmt = i64::from(REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION);
    let facts_ver = i32::from(REQUIRED_CANONICAL_FACTS_DIGEST_VERSION);
    let seq_ver = i32::from(REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION);
    let value_ver = i32::from(WALLET_VALUE_ENCODING_VERSION);
    execute_insert_control(
        txn,
        &sql,
        &InsertControlHeader {
            value_ver,
            network_id,
            replay_fmt,
            facts_ver,
            seq_ver,
            supported_reorg_depth,
            writer_generation,
            build_state,
            settled_h,
            settled_hash: &settled_hash,
        },
        r,
    )
    .await
}

struct InsertControlHeader<'a> {
    value_ver: i32,
    network_id: i32,
    replay_fmt: i64,
    facts_ver: i32,
    seq_ver: i32,
    supported_reorg_depth: i64,
    writer_generation: i64,
    build_state: i16,
    settled_h: i64,
    settled_hash: &'a [u8],
}

async fn execute_insert_control(
    txn: &Transaction<'_>,
    sql: &str,
    h: &InsertControlHeader<'_>,
    r: Option<&ControlReadyParams>,
) -> Result<(), PostgresStoreError> {
    let epoch_id = r.map(|p| p.source_chain_epoch_id);
    let tip_h = r.map(|p| p.source_tip_height);
    let tip_hash = r.map(|p| p.source_tip_hash.as_slice());
    let event_seq = r.map(|p| p.source_event_sequence);
    let event_cursor = r.map(|p| p.source_event_cursor.as_slice());
    let seq_dig_ver = r.map(|p| p.source_sequence_digest_version);
    let seq_blk_cnt = r.map(|p| p.source_sequence_block_count);
    let seq_dig = r.map(|p| p.source_sequence_digest.as_slice());
    let acc_ver = r.map(|p| p.accumulator_version);
    let acc = r.map(|p| p.projection_accumulator.as_slice());
    let uo_cnt = r.map(|p| p.transparent_unspent_output_count);
    let uo_addr_cnt = r.map(|p| p.transparent_unspent_output_by_address_count);
    let so_cnt = r.map(|p| p.transparent_spent_output_count);
    let atx_cnt = r.map(|p| p.transparent_address_transaction_count);
    let abal_cnt = r.map(|p| p.transparent_address_balance_count);
    let undo_cnt = r.map(|p| p.reorg_undo_count);
    let bh_cnt = r.map(|p| p.block_hash_by_height_count);
    let utxo_cnt = r.map(|p| p.utxo_count);
    let total_zat = r.map(|p| p.total_value_zat);
    let scheme_id = r.map(|p| p.utxo_commitment_scheme_id);
    let commit = r.map(|p| p.utxo_commitment.as_slice());
    txn.execute_typed(
        sql,
        &[
            (&WALLET_STORE_IDENTITY_STR, Type::TEXT),
            (&WALLET_SCHEMA_FORMAT_VERSION, Type::INT4),
            (&h.value_ver, Type::INT4),
            (&h.network_id, Type::INT4),
            (&REQUIRED_CANONICAL_CONTRACT_IDENTITY, Type::TEXT),
            (&h.replay_fmt, Type::INT8),
            (&h.facts_ver, Type::INT4),
            (&h.seq_ver, Type::INT4),
            (&h.supported_reorg_depth, Type::INT8),
            (&h.writer_generation, Type::INT8),
            (&h.build_state, Type::INT2),
            (&h.settled_h, Type::INT8),
            (&h.settled_hash, Type::BYTEA),
            (&epoch_id, Type::INT8),
            (&tip_h, Type::INT8),
            (&tip_hash, Type::BYTEA),
            (&event_seq, Type::INT8),
            (&event_cursor, Type::BYTEA),
            (&seq_dig_ver, Type::INT4),
            (&seq_blk_cnt, Type::INT8),
            (&seq_dig, Type::BYTEA),
            (&acc_ver, Type::INT4),
            (&acc, Type::BYTEA),
            (&uo_cnt, Type::INT8),
            (&uo_addr_cnt, Type::INT8),
            (&so_cnt, Type::INT8),
            (&atx_cnt, Type::INT8),
            (&abal_cnt, Type::INT8),
            (&undo_cnt, Type::INT8),
            (&bh_cnt, Type::INT8),
            (&utxo_cnt, Type::INT8),
            (&total_zat, Type::INT8),
            (&scheme_id, Type::INT4),
            (&commit, Type::BYTEA),
        ],
    )
    .await
    .map_err(|err| PostgresStoreError::sql("inserting wallet_control row", &err))?;
    Ok(())
}

fn update_control_building_cas_sql(schema: &str) -> String {
    format!(
        "UPDATE {schema}.wallet_control
         SET writer_generation = $1,
             settled_tip_height = $2,
             settled_tip_hash = $3,
             updated_at = clock_timestamp()
         WHERE id = 1
           AND build_state = {BUILD_STATE_BUILDING}
           AND writer_generation = $4"
    )
}

async fn update_control_row_cas(
    txn: &Transaction<'_>,
    schema: &str,
    control: &WalletStoreControlRecord,
    expected_previous_generation: u64,
) -> Result<(), PostgresStoreError> {
    let next_gen = u64_to_i64(control.writer_generation, "writer_generation")?;
    let expected_gen = u64_to_i64(
        expected_previous_generation,
        "expected_previous_writer_generation",
    )?;
    let updated = match &control.build_state {
        WalletProjectionBuildState::Building(plan) => {
            let settled_h = u32_to_i64(plan.settled_tip.height.value());
            let settled_hash = plan.settled_tip.hash.as_bytes();
            let sql = update_control_building_cas_sql(schema);
            txn.execute_typed(
                &sql,
                &[
                    (&next_gen, Type::INT8),
                    (&settled_h, Type::INT8),
                    (&settled_hash.as_slice(), Type::BYTEA),
                    (&expected_gen, Type::INT8),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("updating BUILDING wallet_control", &err))?
        }
        WalletProjectionBuildState::Ready(evidence) => {
            let settled_h = u32_to_i64(evidence.settled_tip.height.value());
            let settled_hash = evidence.settled_tip.hash.as_bytes();
            let p = ControlReadyParams::from_evidence(evidence)?;
            let sql = update_control_cas_sql(schema);
            txn.execute_typed(
                &sql,
                &[
                    (&next_gen, Type::INT8),
                    (&settled_h, Type::INT8),
                    (&settled_hash.as_slice(), Type::BYTEA),
                    (&p.source_chain_epoch_id, Type::INT8),
                    (&p.source_tip_height, Type::INT8),
                    (&p.source_tip_hash.as_slice(), Type::BYTEA),
                    (&p.source_event_sequence, Type::INT8),
                    (&p.source_event_cursor.as_slice(), Type::BYTEA),
                    (&p.source_sequence_digest_version, Type::INT4),
                    (&p.source_sequence_block_count, Type::INT8),
                    (&p.source_sequence_digest.as_slice(), Type::BYTEA),
                    (&p.accumulator_version, Type::INT4),
                    (&p.projection_accumulator.as_slice(), Type::BYTEA),
                    (&p.transparent_unspent_output_count, Type::INT8),
                    (&p.transparent_unspent_output_by_address_count, Type::INT8),
                    (&p.transparent_spent_output_count, Type::INT8),
                    (&p.transparent_address_transaction_count, Type::INT8),
                    (&p.transparent_address_balance_count, Type::INT8),
                    (&p.reorg_undo_count, Type::INT8),
                    (&p.block_hash_by_height_count, Type::INT8),
                    (&p.utxo_count, Type::INT8),
                    (&p.total_value_zat, Type::INT8),
                    (&p.utxo_commitment_scheme_id, Type::INT4),
                    (&p.utxo_commitment.as_slice(), Type::BYTEA),
                    (&expected_gen, Type::INT8),
                ],
            )
            .await
            .map_err(|err| PostgresStoreError::sql("updating wallet_control with CAS", &err))?
        }
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "WalletProjectionBuildState is #[non_exhaustive]"
        )]
        _ => {
            return Err(PostgresStoreError::wallet_transition_rejected(
                "unsupported WalletProjectionBuildState variant",
            ));
        }
    };

    if updated != 1 {
        return Err(PostgresStoreError::WalletWriterGenerationMismatch {
            expected: expected_previous_generation,
            observed: 0,
        });
    }
    Ok(())
}

fn new_instance_uuid() -> Result<String, PostgresStoreError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|source| PostgresStoreError::Config {
        reason: format!("failed to generate postgres wallet instance UUID: {source}"),
    })?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(hex::encode(bytes))
}

#[cfg(test)]
mod tests {
    use super::TransitionLifecycle;
    use zinder_core::BlockHeight;

    #[test]
    fn only_building_to_building_defers_commit_flush() {
        assert!(
            TransitionLifecycle::BuildingToBuilding {
                next_tip_height: BlockHeight::new(100),
            }
            .defers_commit_flush()
        );
        assert!(!TransitionLifecycle::BuildingToReady.defers_commit_flush());
        assert!(!TransitionLifecycle::ReadyToReady.defers_commit_flush());
    }
}
