//! PostgreSQL canonical store reader (`PostgresCanonicalReader`, `PostgresCanonicalSnapshot`).

use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::{
    ArtifactSchemaVersion, BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash,
    BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, CanonicalBlockFacts,
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalHistoryBounds, ChainEpoch, ChainEpochId, CommitmentTreeAccumulator,
    CommitmentTreeCheckpoint, CompactBlockArtifact, DisplacedBlockArchiveCoverage,
    FinalNoteCommitmentRoot, Network, NetworkUpgradeActivations, SubtreeRootArtifact,
    SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange, TransactionBlobArtifact, TransactionId,
    TransactionLocation, UnixTimestampMillis,
};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_segment_store::{SegmentBlobKey, SegmentBlobStore};
use zinder_store::{
    ArtifactFamily, BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence,
    ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume,
    CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
    ServedTreeState, StreamCursorTokenV1, TreeStateLookup, TreeStateReplay, TreeStateReplayOutcome,
    decode_compact_block_artifact,
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig};
use crate::encoding::{
    PersistedActivationJournal, decode_block_header_bytes, decode_canonical_replay_for_block,
    decode_chain_tip_metadata_bytes, decode_frontiers_bytes, decode_raw_blob_retention, i64_to_u32,
    i64_to_u64, protocol_to_i16, slice_to_array32, slice_to_opt_array32, u32_to_i32, u64_to_i64,
};
use crate::mempool::PostgresMempoolReader;
use crate::reader_archive::{
    ArchiveReadIdentity, DisplacedRootPageQuery, WalletChainEventHistoryQuery,
    read_displaced_block_archive_coverage, read_displaced_block_by_hash,
    read_displaced_block_count, read_displaced_block_summary_page,
    read_wallet_chain_event_history_txn, resolve_wallet_chain_event_stream_start_txn,
    search_displaced_roots_page,
};
use crate::reader_segments::{
    EncodedRangeAccumulator, SegmentIndexCache, SegmentReadTarget, SettledSegmentDescriptor,
    encode_live_compact_block, read_settled_block_blob, read_settled_compact_blocks_section,
    read_settled_encoded_compact_block, read_settled_encoded_section,
    read_settled_replay_facts_section, read_settled_tx_blob,
};
use crate::schema::{CANONICAL_SCHEMA_FORMAT_VERSION, validate_schema_name};

const DEFAULT_SEGMENT_INDEX_CACHE_ENTRIES: usize = 256;

/// Configuration for opening [`PostgresCanonicalReader`].
#[derive(Clone, Debug)]
pub struct PostgresReaderConfig {
    /// Read pool configuration pointing at PostgreSQL primary, replica, or TLS `PgBouncer`.
    pub pool: PostgresPoolConfig,
    /// Shared object store (`S3`/`R2`, `HttpRange`, or `Fs`) holding settled `.zseg` blobs.
    pub blob_store: Arc<dyn SegmentBlobStore>,
    /// Required blockchain network admitted from `store_metadata`.
    pub expected_network: Network,
    /// Fail closed if store metadata reports `RawBlobRetention::None`.
    pub require_raw_blobs: bool,
    /// Minimum canonical reorg retention window required at admission.
    pub min_reorg_window_blocks: u32,
    /// Bounded in-memory cache capacity for admitted segment indexes per segment kind.
    pub index_cache_entries: usize,
}

impl PostgresReaderConfig {
    /// Constructs default reader configuration for `pool`, `blob_store`, and `expected_network`.
    #[must_use]
    pub fn new(
        pool: PostgresPoolConfig,
        blob_store: Arc<dyn SegmentBlobStore>,
        expected_network: Network,
    ) -> Self {
        Self {
            pool,
            blob_store,
            expected_network,
            require_raw_blobs: false,
            min_reorg_window_blocks: 1,
            index_cache_entries: DEFAULT_SEGMENT_INDEX_CACHE_ENTRIES,
        }
    }
}

/// Canonical writer fence and chain-epoch status observed from PostgreSQL `clock_timestamp()`.
#[derive(Clone, Debug)]
pub struct PostgresWriterFenceStatus {
    /// Chain epoch published by the store when status was read.
    pub epoch: ChainEpoch,
    /// Canonical event fence pairing epoch and event sequence.
    pub fence: CanonicalEventFence,
    /// Writer owner identifier recorded in `canonical_writer_fence`, if present.
    pub owner_id: Option<String>,
    /// Writer lease term recorded in `canonical_writer_fence`.
    pub lease_term: Option<u64>,
    /// Whether `lease_expires_at > clock_timestamp()`.
    pub lease_active: bool,
    /// Signed milliseconds remaining until `lease_expires_at` (`<= 0` when expired).
    pub lease_expires_in_ms: i64,
    /// Milliseconds elapsed since `store_metadata.updated_at`.
    pub metadata_updated_age_ms: u64,
    /// Writer-admitted activation schedule, when present.
    pub activation_schedule: Option<CanonicalActivationSchedule>,
}

/// Probes whether `pool_config`'s schema exists and holds a READY baseline for `expected_network`.
pub async fn probe_ready_store(
    pool_config: &PostgresPoolConfig,
    expected_network: Network,
) -> Result<bool, PostgresStoreError> {
    let pool = PostgresClientPool::new(pool_config.clone())?;
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    let expected_net = zinder_core::wire::encode_zinder_native_chain_name(expected_network);
    let table_name = format!("{schema}.store_metadata");
    let exists: Option<String> = pool
        .query_typed_opt(
            "probing store_metadata existence",
            "SELECT to_regclass($1)::text",
            &[(&table_name, Type::TEXT)],
        )
        .await?
        .and_then(|row| row.get(0));
    if exists.is_none() {
        return Ok(false);
    }
    let sql =
        format!("SELECT schema_version, network, ready FROM {schema}.store_metadata WHERE id = 1");
    let Some(row) = pool
        .query_typed_opt("probing store_metadata ready flag", &sql, &[])
        .await?
    else {
        return Ok(false);
    };
    let schema_ver: i32 = row.get(0);
    if schema_ver != CANONICAL_SCHEMA_FORMAT_VERSION {
        return Err(PostgresStoreError::admission(format!(
            "unsupported postgres canonical schema_version {schema_ver} != {CANONICAL_SCHEMA_FORMAT_VERSION}"
        )));
    }
    let stored_net: String = row.get(1);
    if stored_net != expected_net {
        return Err(PostgresStoreError::admission(format!(
            "postgres store network '{stored_net}' != expected '{expected_net}'"
        )));
    }
    let ready: bool = row.get(2);
    Ok(ready)
}

/// Reads a READY writer admission summary without opening the segment blob store.
pub async fn probe_ready_store_summary(
    pool_config: &PostgresPoolConfig,
    expected_network: Network,
    configured_reorg: zinder_store::CanonicalReorgPolicy,
) -> Result<Option<zinder_store::CanonicalReadyStoreSummary>, PostgresStoreError> {
    if !probe_ready_store(pool_config, expected_network).await? {
        return Ok(None);
    }
    let pool = PostgresClientPool::new(pool_config.clone())?;
    let state = load_admitted_state(
        &pool,
        pool.schema_name(),
        expected_network,
        zinder_core::wire::encode_zinder_native_chain_name(expected_network),
    )
    .await?;
    if !state.ready {
        return Ok(None);
    }
    if configured_reorg.reorg_window_blocks() < state.reorg_window_blocks {
        return Err(PostgresStoreError::admission(format!(
            "configured reorg window {} < stored {}",
            configured_reorg.reorg_window_blocks(),
            state.reorg_window_blocks,
        )));
    }
    let schedule = state
        .fence_status
        .activation_schedule
        .as_ref()
        .ok_or_else(|| {
            PostgresStoreError::admission("READY store has no admitted activation schedule")
        })?;
    Ok(Some(
        zinder_store::CanonicalReadyStoreSummary::from_admitted_epoch(
            state.fence_status.epoch,
            state.history_bounds.first_available_height(),
            configured_reorg,
            schedule,
        ),
    ))
}

struct PostgresCanonicalShared {
    pool: PostgresClientPool,
    blob_store: Arc<dyn SegmentBlobStore>,
    index_cache: Arc<SegmentIndexCache>,
    network: Network,
    raw_blob_retention: RawBlobRetention,
    require_raw_blobs: bool,
    min_reorg_window_blocks: u32,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor: CommitmentTreeCheckpoint,
    history_predecessor_digest: [u8; 32],
    cursor_auth_key: [u8; 32],
}

/// Admitted PostgreSQL + object-storage canonical reader issuing pinned [`PostgresCanonicalSnapshot`]s.
pub struct PostgresCanonicalReader {
    shared: Arc<PostgresCanonicalShared>,
}

impl PostgresCanonicalReader {
    /// Validates reader pool and TLS settings without opening network connections.
    pub fn validate_config(config: &PostgresReaderConfig) -> Result<(), PostgresStoreError> {
        let _pool = PostgresClientPool::new(config.pool.clone())?;
        Ok(())
    }

    /// Opens the pool, verifies schema identity and READY admission, and captures an initial snapshot.
    pub async fn open(
        config: PostgresReaderConfig,
    ) -> Result<(Self, PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError>
    {
        let pool = PostgresClientPool::new_async(config.pool).await?;
        let schema = validate_schema_name(pool.schema_name())?.to_owned();
        let expected_net =
            zinder_core::wire::encode_zinder_native_chain_name(config.expected_network);
        let probe_name = format!("{schema}.store_metadata");
        let exists: Option<String> = pool
            .query_typed_opt(
                "checking canonical store table presence",
                "SELECT to_regclass($1)::text",
                &[(&probe_name, Type::TEXT)],
            )
            .await?
            .and_then(|row| row.get(0));
        if exists.is_none() {
            return Err(PostgresStoreError::StoreNotReady { schema });
        }

        let init =
            load_admitted_state(&pool, &schema, config.expected_network, expected_net).await?;
        if !init.ready {
            return Err(PostgresStoreError::StoreNotReady { schema });
        }
        if config.require_raw_blobs && init.raw_blob_retention == RawBlobRetention::None {
            return Err(PostgresStoreError::admission(
                "raw block retention is disabled in store_metadata while require_raw_blobs is set",
            ));
        }
        if init.reorg_window_blocks < config.min_reorg_window_blocks {
            return Err(PostgresStoreError::admission(format!(
                "store reorg_window_blocks {} < required {}",
                init.reorg_window_blocks, config.min_reorg_window_blocks
            )));
        }

        let shared = Arc::new(PostgresCanonicalShared {
            pool,
            blob_store: config.blob_store,
            index_cache: Arc::new(SegmentIndexCache::new(config.index_cache_entries.max(1))),
            network: config.expected_network,
            raw_blob_retention: init.raw_blob_retention,
            require_raw_blobs: config.require_raw_blobs,
            min_reorg_window_blocks: config.min_reorg_window_blocks,
            history_bounds: init.history_bounds,
            history_predecessor: init.history_predecessor,
            history_predecessor_digest: init.history_predecessor_digest,
            cursor_auth_key: init.cursor_auth_key,
        });
        let snapshot = PostgresCanonicalSnapshot {
            shared: Arc::clone(&shared),
            chain_epoch: init.fence_status.epoch,
            event_fence: init.fence_status.fence,
            activation_schedule: init.fence_status.activation_schedule.clone(),
            oldest_retained_event_sequence: init.oldest_retained_event_sequence,
        };
        Ok((Self { shared }, snapshot, init.fence_status))
    }

    /// Captures the latest committed canonical epoch and writer fence status from PostgreSQL.
    pub async fn refresh_snapshot(
        &self,
    ) -> Result<(PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError> {
        let schema = self.shared.pool.schema_name().to_owned();
        let expected_net = zinder_core::wire::encode_zinder_native_chain_name(self.shared.network);
        let state = load_admitted_state(
            &self.shared.pool,
            &schema,
            self.shared.network,
            expected_net,
        )
        .await?;
        if !state.ready {
            return Err(PostgresStoreError::StoreNotReady { schema });
        }
        if self.shared.require_raw_blobs && state.raw_blob_retention == RawBlobRetention::None {
            return Err(PostgresStoreError::admission(
                "raw block retention is disabled in store_metadata while require_raw_blobs is set",
            ));
        }
        if state.reorg_window_blocks < self.shared.min_reorg_window_blocks {
            return Err(PostgresStoreError::admission(format!(
                "store reorg_window_blocks {} < required {}",
                state.reorg_window_blocks, self.shared.min_reorg_window_blocks
            )));
        }
        let snapshot = PostgresCanonicalSnapshot {
            shared: Arc::clone(&self.shared),
            chain_epoch: state.fence_status.epoch,
            event_fence: state.fence_status.fence,
            activation_schedule: state.fence_status.activation_schedule.clone(),
            oldest_retained_event_sequence: state.oldest_retained_event_sequence,
        };
        Ok((snapshot, state.fence_status))
    }

    /// Creates a [`PostgresMempoolReader`] sharing the same admitted pool and cursor auth key.
    #[must_use]
    pub fn mempool_reader(&self) -> PostgresMempoolReader {
        PostgresMempoolReader::from_admitted(
            self.shared.pool.clone(),
            self.shared.network,
            self.shared.cursor_auth_key,
        )
    }
}

/// Point-in-time pinned canonical reader snapshot backed by PostgreSQL and immutable `.zseg` blobs.
#[derive(Clone)]
pub struct PostgresCanonicalSnapshot {
    shared: Arc<PostgresCanonicalShared>,
    chain_epoch: ChainEpoch,
    event_fence: CanonicalEventFence,
    activation_schedule: Option<CanonicalActivationSchedule>,
    oldest_retained_event_sequence: u64,
}

impl PostgresCanonicalSnapshot {
    /// Returns the blockchain network configured for this store.
    #[must_use]
    pub fn network(&self) -> Network {
        self.shared.network
    }

    /// Returns the writer-admitted network upgrade schedule captured in this snapshot.
    #[must_use]
    pub fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
        self.activation_schedule.as_ref()
    }

    /// Returns the retained raw-blob storage policy.
    #[must_use]
    pub fn raw_blob_retention(&self) -> RawBlobRetention {
        self.shared.raw_blob_retention
    }

    /// Returns the immutable canonical event fence captured with this snapshot.
    #[must_use]
    pub fn event_fence(&self) -> CanonicalEventFence {
        self.event_fence
    }

    /// Returns the pinned canonical chain epoch of this snapshot.
    #[must_use]
    pub fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    /// Returns retained canonical height bounds.
    #[must_use]
    pub fn history_bounds(&self) -> CanonicalHistoryBounds {
        self.shared.history_bounds
    }

    /// Returns the history predecessor sequence digest when present.
    #[must_use]
    pub fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        Some(self.shared.history_predecessor_digest)
    }

    /// Reads an admitted historical [`ChainEpoch`] by `epoch_id` if still retained.
    pub async fn chain_epoch_at(
        &self,
        epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let eid = u64_to_i64(epoch_id.value(), "epoch_id")?;
        let artifact_schema_version = self.chain_epoch.artifact_schema_version;
        let network = self.shared.network;

        self.shared
            .pool
            .with_read_transaction("reading postgres chain_epoch_at", move |txn| Box::pin(async move {
                let sql = format!(
                    "SELECT epoch_id, visible_tip_height, visible_tip_hash, \
                            settled_tip_height, settled_tip_hash, created_at_ms, visible_tip_frontiers \
                     FROM {schema}.chain_epoch WHERE epoch_id = $1"
                );
                let ((), row_opt) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                    async {
                        txn.query_typed_opt(&sql, &[(&eid, Type::INT8)])
                            .await
                            .map_err(|err| PostgresStoreError::sql("querying chain_epoch_at", &err))
                    },
                )?;
                let Some(row) = row_opt else {
                    return Ok((txn, None));
                };
                let parsed_id = i64_to_u64(row.get(0), ArtifactFamily::BlockHeader, "epoch_id")?;
                let tip_h = BlockHeight::new(i64_to_u32(
                    row.get(1),
                    ArtifactFamily::BlockHeader,
                    "visible_tip_height",
                )?);
                let tip_hash = BlockHash::from_bytes(slice_to_array32(
                    row.get(2),
                    ArtifactFamily::BlockHeader,
                    "visible_tip_hash",
                )?);
                let settled_h = BlockHeight::new(i64_to_u32(
                    row.get(3),
                    ArtifactFamily::BlockHeader,
                    "settled_tip_height",
                )?);
                let settled_hash = BlockHash::from_bytes(slice_to_array32(
                    row.get(4),
                    ArtifactFamily::BlockHeader,
                    "settled_tip_hash",
                )?);
                let created_ms = i64_to_u64(row.get(5), ArtifactFamily::BlockHeader, "created_at_ms")?;
                let frontiers_raw: &[u8] = row.get(6);
                let frontiers = decode_frontiers_bytes(frontiers_raw, ArtifactFamily::TreeState)?;
                Ok((
                    txn,
                    Some(ChainEpoch {
                        id: ChainEpochId::new(parsed_id),
                        network,
                        visible_tip_height: tip_h,
                        visible_tip_hash: tip_hash,
                        settled_tip_height: settled_h,
                        settled_tip_hash: settled_hash,
                        artifact_schema_version,
                        tip_metadata: frontiers.tip_metadata(),
                        created_at: UnixTimestampMillis::new(created_ms),
                    }),
                ))
            }))
            .await
    }

    /// Checks that the pinned tip still belongs to the canonical branch before serving cached data.
    pub async fn validate_pin(&self) -> Result<(), PostgresStoreError> {
        let schema = self.schema().to_owned();
        let epoch = self.chain_epoch.id.value();
        let tip = self.pinned_tip();
        self.shared
            .pool
            .with_read_transaction("validating canonical snapshot pin", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, epoch, tip).await?;
                    Ok((txn, ()))
                })
            })
            .await
    }

    /// Reads canonical block headers for `heights` in request order.
    pub async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, PostgresStoreError> {
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let tip_i64 = i64::from(pinned_tip.height.value());
        let first_h = self.shared.history_bounds.first_available_height().value();
        let query_heights: Vec<i64> = heights
            .iter()
            .map(|h| h.value())
            .filter(|&h| h >= first_h && h <= pinned_tip.height.value())
            .map(i64::from)
            .collect();

        let by_h: HashMap<BlockHeight, BlockHeaderArtifact> = if query_heights.is_empty() {
            HashMap::new()
        } else {
            self.shared
                .pool
                .with_read_transaction("reading batch block_header rows", move |txn| {
                    Box::pin(async move {
                        let sql = format!(
                            "SELECT height, header_bytes FROM {schema}.block_header \
                         WHERE height = ANY($1) AND height <= $2"
                        );
                        let ((), rows) = tokio::try_join!(
                            verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                            async {
                                txn.query_typed(
                                    &sql,
                                    &[(&query_heights, Type::INT8_ARRAY), (&tip_i64, Type::INT8)],
                                )
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql("querying block_header batch", &err)
                                })
                            },
                        )?;
                        let mut out = HashMap::with_capacity(rows.len());
                        for row in rows {
                            let h = BlockHeight::new(i64_to_u32(
                                row.get(0),
                                ArtifactFamily::BlockHeader,
                                "height",
                            )?);
                            let hdr_raw: &[u8] = row.get(1);
                            let hdr = decode_block_header_bytes(hdr_raw)?;
                            let _ = out.insert(h, hdr);
                        }
                        Ok((txn, out))
                    })
                })
                .await?
        };
        Ok(heights.iter().map(|h| by_h.get(h).cloned()).collect())
    }

    /// Reads canonical block hashes across an inclusive height range.
    pub async fn block_hashes_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockHash>, PostgresStoreError> {
        if range.start > range.end {
            return Ok(Vec::new());
        }
        let heights: Vec<BlockHeight> = range.into_iter().collect();
        let headers = self.block_headers_at(&heights).await?;
        headers
            .into_iter()
            .zip(heights)
            .map(|(opt, h)| {
                opt.map(|hdr| hdr.block_hash)
                    .ok_or(PostgresStoreError::ArtifactUnavailable {
                        family: ArtifactFamily::BlockHeader,
                        height: h,
                    })
            })
            .collect()
    }

    /// Resolves a block hash against visible `block_header` or `displaced_block`.
    pub async fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let tip_i64 = i64::from(pinned_tip.height.value());
        let max_seq = u64_to_i64(self.event_fence.chain_event_sequence(), "event_sequence")?;
        let hash_bytes = block_hash.as_bytes();

        self.shared
            .pool
            .with_read_transaction("looking up block_hash", move |txn| Box::pin(async move {
                let hdr_sql = format!(
                    "SELECT height FROM {schema}.block_header WHERE block_hash = $1 AND height <= $2"
                );
                let disp_sql = format!(
                    "SELECT 1 FROM {schema}.displaced_block \
                     WHERE block_hash = $1 AND displacement_event_sequence <= $2 LIMIT 1"
                );
                let ((), hdr_opt, disp_opt) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                    async {
                        txn.query_typed_opt(
                            &hdr_sql,
                            &[(&hash_bytes.as_slice(), Type::BYTEA), (&tip_i64, Type::INT8)],
                        )
                        .await
                        .map_err(|err| PostgresStoreError::sql("querying block_header by hash", &err))
                    },
                    async {
                        txn.query_typed_opt(
                            &disp_sql,
                            &[(&hash_bytes.as_slice(), Type::BYTEA), (&max_seq, Type::INT8)],
                        )
                        .await
                        .map_err(|err| PostgresStoreError::sql("probing displaced_block for hash", &err))
                    },
                )?;
                if let Some(row) = hdr_opt {
                    let h = BlockHeight::new(i64_to_u32(
                        row.get(0),
                        ArtifactFamily::BlockHeader,
                        "height",
                    )?);
                    return Ok((txn, BlockHashLookup::Resolved(BlockId::new(h, block_hash))));
                }
                let outcome = if disp_opt.is_some() {
                    BlockHashLookup::NotInBestChain
                } else {
                    BlockHashLookup::NotIndexed
                };
                Ok((txn, outcome))
            }))
            .await
    }

    /// Reads the canonical header for a visible best-chain block hash.
    pub async fn block_header_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let tip_i64 = i64::from(pinned_tip.height.value());
        let hash_bytes = block_hash.as_bytes();

        self.shared
            .pool
            .with_read_transaction("reading block_header_by_hash", move |txn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT header_bytes FROM {schema}.block_header \
                     WHERE block_hash = $1 AND height <= $2"
                    );
                    let ((), row_opt) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                        async {
                            txn.query_typed_opt(
                                &sql,
                                &[
                                    (&hash_bytes.as_slice(), Type::BYTEA),
                                    (&tip_i64, Type::INT8),
                                ],
                            )
                            .await
                            .map_err(|err| {
                                PostgresStoreError::sql("querying block_header by hash", &err)
                            })
                        },
                    )?;
                    let Some(row) = row_opt else {
                        return Ok((txn, None));
                    };
                    let raw: &[u8] = row.get(0);
                    Ok((txn, Some(decode_block_header_bytes(raw)?)))
                })
            })
            .await
    }

    /// Reads one lossless `CompactBlockArtifact` at `height`.
    pub async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlockArtifact>, PostgresStoreError> {
        if !self.height_in_retained_window(height) {
            return Ok(None);
        }
        let range = BlockHeightRange::inclusive(height, height);
        let mut blocks = self.compact_blocks_in_range(range).await?;
        Ok(blocks.pop())
    }

    /// Reads all lossless `CompactBlockArtifact` rows in `range`.
    pub async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlockArtifact>, PostgresStoreError> {
        self.compact_blocks_in_range_up_to(range, HeightOrder::Ascending, usize::MAX)
            .await
    }

    /// Reads lossless `CompactBlockArtifact` rows in `range` in `order` bounded by `max_bytes`.
    pub async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlockArtifact>, PostgresStoreError> {
        if range.start > range.end
            || range.start < self.shared.history_bounds.first_available_height()
            || range.end > self.chain_epoch.visible_tip_height
        {
            return Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                height: range.start,
            });
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let plan_rows = self
            .shared
            .pool
            .with_read_transaction("planning compact_blocks_in_range", move |txn| {
                Box::pin(async move {
                    let plan =
                        load_compact_read_plan(&txn, &schema, pinned_epoch, pinned_tip, range)
                            .await?;
                    Ok((txn, plan))
                })
            })
            .await?;

        let (settled_tip, descriptors, live_rows) = plan_rows;
        assemble_compact_blocks_up_to(
            &self.shared,
            CompactBlockAssemblyInput {
                range,
                order,
                max_bytes,
                settled_tip,
                descriptors,
                live_rows,
            },
        )
        .await
    }

    /// Reads one pre-encoded unary `EncodedBlock` at `height`.
    pub async fn encoded_compact_block_at(
        &self,
        height: BlockHeight,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, PostgresStoreError> {
        if !self.height_in_retained_window(height) {
            return Ok(None);
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let single_range = BlockHeightRange::inclusive(height, height);
        let outcome = self
            .shared
            .pool
            .with_read_transaction("planning single encoded compact block read", move |txn| {
                Box::pin(async move {
                    let (sealed_tip, descs, live_rows) = load_compact_read_plan(
                        &txn,
                        &schema,
                        pinned_epoch,
                        pinned_tip,
                        single_range,
                    )
                    .await?;
                    let src = if height <= sealed_tip {
                        EitherBlockSource::Settled(descs.into_iter().next().map(Box::new))
                    } else {
                        EitherBlockSource::Live(live_rows.into_iter().next())
                    };
                    Ok((txn, src))
                })
            })
            .await?;

        let encoded = match outcome {
            EitherBlockSource::Settled(Some(desc)) => {
                read_settled_encoded_compact_block(
                    SegmentReadTarget {
                        cache: &self.shared.index_cache,
                        blob_store: self.shared.blob_store.as_ref(),
                        network: self.shared.network,
                        desc: &desc,
                    },
                    height,
                    selection,
                )
                .await?
            }
            EitherBlockSource::Live(Some((_h, cb_bytes, proto_bytes))) => {
                encode_live_unary_compact_block(&cb_bytes, &proto_bytes, selection)?
            }
            EitherBlockSource::Settled(None) | EitherBlockSource::Live(None) => {
                return Ok(None);
            }
        };
        Ok(Some(encoded))
    }

    /// Reads bounded canonical wire-encoded blocks or batched frames across settled segments and live tail.
    pub async fn encoded_compact_block_range_up_to(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<EncodedCompactBlockRange>, PostgresStoreError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if request.range.start > request.range.end {
            return Ok(None);
        }
        let range = request.range;
        if range.start < self.shared.history_bounds.first_available_height()
            || range.end > self.chain_epoch.visible_tip_height
        {
            return Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                height: range.start,
            });
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let (settled_tip, descriptors, live_rows) = self
            .shared
            .pool
            .with_read_transaction("planning encoded compact range", move |txn| {
                Box::pin(async move {
                    let plan =
                        load_compact_read_plan(&txn, &schema, pinned_epoch, pinned_tip, range)
                            .await?;
                    Ok((txn, plan))
                })
            })
            .await?;

        let plan = EncodedStreamPlan {
            settled_tip,
            descriptors: &descriptors,
            live_rows: &live_rows,
            cancel,
        };
        let mut acc = EncodedRangeAccumulator::new(request);
        match request.order {
            HeightOrder::Ascending => {
                stream_encoded_ascending(&self.shared, &plan, &mut acc).await?;
            }
            HeightOrder::Descending => {
                stream_encoded_descending(&self.shared, &plan, &mut acc).await?;
            }
        }
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        Ok(acc.finish())
    }

    /// Reads one retained consensus raw block blob at `height`.
    pub async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, PostgresStoreError> {
        if self.shared.raw_blob_retention == RawBlobRetention::None
            || !self.height_in_retained_window(height)
        {
            return Ok(None);
        }
        let mut blobs = self
            .block_blobs_in_range(BlockHeightRange::inclusive(height, height))
            .await?;
        Ok(blobs.pop().flatten())
    }

    /// Reads retained raw block blobs over `range` in ascending height order.
    pub async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, PostgresStoreError> {
        let len = range.into_iter().len();
        if self.shared.raw_blob_retention == RawBlobRetention::None || range.start > range.end {
            return Ok(vec![None; len]);
        }
        let first = self.shared.history_bounds.first_available_height();
        let tip = self.chain_epoch.visible_tip_height;
        let overlap_start = range.start.max(first);
        let overlap_end = range.end.min(tip);
        let mut out = vec![None; len];
        if overlap_start > overlap_end {
            return Ok(out);
        }
        let overlap = BlockHeightRange::inclusive(overlap_start, overlap_end);
        let (descriptors, headers_map, live_blobs) = self.load_block_blob_sources(overlap).await?;

        for h in overlap {
            let idx = usize::try_from(h.value() - range.start.value()).unwrap_or(0);
            let Some(hdr) = headers_map.get(&h) else {
                continue;
            };
            if let Some(raw_bytes) = live_blobs.get(&h) {
                out[idx] = Some(BlockBlobArtifact {
                    height: h,
                    block_hash: hdr.block_hash,
                    parent_hash: hdr.parent_hash,
                    raw_block_bytes: raw_bytes.clone(),
                });
            } else if let Some(desc) = descriptors
                .iter()
                .find(|d| h >= d.start_height && h <= d.end_height)
            {
                let blob = read_settled_block_blob(
                    SegmentReadTarget {
                        cache: &self.shared.index_cache,
                        blob_store: self.shared.blob_store.as_ref(),
                        network: self.shared.network,
                        desc,
                    },
                    hdr,
                )
                .await?;
                out[idx] = Some(blob);
            }
        }
        Ok(out)
    }

    async fn load_block_blob_sources(
        &self,
        overlap: BlockHeightRange,
    ) -> Result<BlockBlobSources, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        self.shared
            .pool
            .with_read_transaction("planning block_blobs_in_range", move |txn| {
                Box::pin(async move {
                    let s_i64 = i64::from(overlap.start.value());
                    let e_i64 = i64::from(overlap.end.value());
                    let lt_sql = format!(
                        "SELECT height, raw_block_bytes FROM {schema}.live_tail_block \
                         WHERE height BETWEEN $1 AND $2 AND raw_block_bytes IS NOT NULL"
                    );
                    let ((), descriptors, hdrs, lt_rows) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                        load_segment_descriptors(&txn, &schema, overlap),
                        load_headers_map_for_range(&txn, &schema, overlap),
                        async {
                            txn.query_typed(&lt_sql, &[(&s_i64, Type::INT8), (&e_i64, Type::INT8)])
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql(
                                        "loading live_tail_block raw_block_bytes",
                                        &err,
                                    )
                                })
                        },
                    )?;
                    let mut live = HashMap::with_capacity(lt_rows.len());
                    for row in lt_rows {
                        let h = BlockHeight::new(i64_to_u32(
                            row.get(0),
                            ArtifactFamily::BlockBlob,
                            "height",
                        )?);
                        let raw: Vec<u8> = row.get(1);
                        let _ = live.insert(h, raw);
                    }
                    Ok((txn, (descriptors, hdrs, live)))
                })
            })
            .await
    }

    /// Reads mined canonical locations, headers, and optional raw tx bytes for `transaction_ids`.
    pub async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<LocatedMinedTransaction>>, PostgresStoreError> {
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        let first_h = self.shared.history_bounds.first_available_height().value();
        let raw_retention = self.shared.raw_blob_retention;
        let (mut map, segs) = self.load_mined_transaction_rows(transaction_ids).await?;
        let mut results = Vec::with_capacity(transaction_ids.len());
        for &txid in transaction_ids {
            let Some(entry) = map.remove(&txid) else {
                if first_h > 1 {
                    return Err(PostgresStoreError::CanonicalHistoryUnavailable {
                        first_available_height: BlockHeight::new(first_h),
                    });
                }
                results.push(None);
                continue;
            };
            let tx_blob = self
                .resolve_located_tx_blob(&entry, &segs, raw_retention)
                .await?;
            results.push(Some(LocatedMinedTransaction {
                location: entry.location,
                block_header: entry.block_header,
                transaction_blob: tx_blob,
            }));
        }
        Ok(results)
    }

    async fn load_mined_transaction_rows(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<
        (
            HashMap<TransactionId, ResolvedTxRow>,
            Vec<SettledSegmentDescriptor>,
        ),
        PostgresStoreError,
    > {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let tip_i64 = i64::from(pinned_tip.height.value());
        let raw_retention = self.shared.raw_blob_retention;
        let ids_raw: Vec<[u8; 32]> = transaction_ids
            .iter()
            .copied()
            .map(TransactionId::as_bytes)
            .collect();

        self.shared
            .pool
            .with_read_transaction("querying mined transaction locations", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip).await?;
                    let id_slices: Vec<&[u8]> = ids_raw.iter().map(AsRef::as_ref).collect();
                    let sql = format!(
                        "SELECT tl.transaction_id, tl.block_height, tl.block_hash, tl.tx_index, \
                                tl.is_coinbase, tl.raw_offset, tl.raw_len, tl.serialized_digest, \
                                bh.header_bytes, lt.raw_block_bytes \
                         FROM {schema}.transaction_location tl \
                         LEFT JOIN {schema}.block_header bh ON bh.height = tl.block_height \
                         LEFT JOIN {schema}.live_tail_block lt ON lt.height = tl.block_height \
                         WHERE tl.transaction_id = ANY($1) AND tl.block_height <= $2"
                    );
                    let rows = txn
                        .query_typed(
                            &sql,
                            &[(&id_slices, Type::BYTEA_ARRAY), (&tip_i64, Type::INT8)],
                        )
                        .await
                        .map_err(|err| {
                            PostgresStoreError::sql("querying transaction_location batch", &err)
                        })?;

                    let mut map: HashMap<TransactionId, ResolvedTxRow> =
                        HashMap::with_capacity(rows.len());
                    let mut missing_settled_heights = Vec::new();
                    for row in rows {
                        let parsed = parse_resolved_tx_row(&row)?;
                        if raw_retention == RawBlobRetention::All && parsed.live_raw_block.is_none()
                        {
                            missing_settled_heights.push(parsed.location.block_height);
                        }
                        let _ = map.insert(parsed.location.transaction_id, parsed);
                    }
                    let segs = if missing_settled_heights.is_empty() {
                        Vec::new()
                    } else {
                        let min_h = missing_settled_heights
                            .iter()
                            .copied()
                            .min()
                            .unwrap_or(BlockHeight::new(1));
                        let max_h = missing_settled_heights
                            .iter()
                            .copied()
                            .max()
                            .unwrap_or(BlockHeight::new(1));
                        load_segment_descriptors(
                            &txn,
                            &schema,
                            BlockHeightRange::inclusive(min_h, max_h),
                        )
                        .await?
                    };
                    Ok((txn, (map, segs)))
                })
            })
            .await
    }

    async fn resolve_located_tx_blob(
        &self,
        entry: &ResolvedTxRow,
        segs: &[SettledSegmentDescriptor],
        raw_retention: RawBlobRetention,
    ) -> Result<Option<TransactionBlobArtifact>, PostgresStoreError> {
        if raw_retention != RawBlobRetention::All {
            return Ok(None);
        }
        if let Some(live_block) = &entry.live_raw_block {
            let slice = slice_live_tx(live_block, entry.raw_offset, entry.raw_len)?;
            return Ok(Some(TransactionBlobArtifact::new(entry.location, slice)));
        }
        let Some(desc) = segs.iter().find(|d| {
            entry.location.block_height >= d.start_height
                && entry.location.block_height <= d.end_height
        }) else {
            return Ok(None);
        };
        read_settled_tx_blob(
            SegmentReadTarget {
                cache: &self.shared.index_cache,
                blob_store: self.shared.blob_store.as_ref(),
                network: self.shared.network,
                desc,
            },
            entry.location,
        )
        .await
        .map(Some)
    }

    /// Reads raw consensus bytes for one transaction or returns a typed unavailability error.
    pub async fn transaction_blob_by_id(
        &self,
        transaction_id: TransactionId,
    ) -> Result<TransactionBlobArtifact, PostgresStoreError> {
        let mut rows = self.mined_transactions(&[transaction_id]).await?;
        match rows.pop().flatten() {
            Some(tx) => match tx.transaction_blob {
                Some(blob) => Ok(blob),
                None => Err(PostgresStoreError::ArtifactUnavailable {
                    family: ArtifactFamily::TransactionBlob,
                    height: tx.location.block_height,
                }),
            },
            None => Err(PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::TransactionLocation,
                height: self.shared.history_bounds.first_available_height(),
            }),
        }
    }

    /// Reads the newest tree-state checkpoint at or below `height`.
    pub async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, PostgresStoreError> {
        let Some(cp) = self.read_checkpoint_row_at_or_before(height).await? else {
            return Ok(None);
        };
        ServedTreeState::from_stored_final_states(
            cp.block_id,
            cp.block_time_seconds,
            cp.frontiers
                .sapling()
                .map(|f| f.final_state_bytes().to_vec()),
            cp.frontiers
                .orchard()
                .map(|f| f.final_state_bytes().to_vec()),
            cp.frontiers
                .ironwood()
                .map(|f| f.final_state_bytes().to_vec()),
        )
        .map(Some)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string()))
    }

    /// Reads a stored tree-state checkpoint at exact `height` without replaying.
    pub async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, PostgresStoreError> {
        let pred_h = self.shared.history_predecessor.block_id.height;
        if height < pred_h || height > self.chain_epoch.visible_tip_height {
            return Ok(None);
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let h_i64 = i64::from(height.value());
        let row_opt = self
            .shared
            .pool
            .with_read_transaction("reading exact tree_state_checkpoint", move |txn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT block_hash, block_time, frontiers_bytes \
                     FROM {schema}.tree_state_checkpoint WHERE height = $1"
                    );
                    let ((), opt) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                        async {
                            txn.query_typed_opt(&sql, &[(&h_i64, Type::INT8)])
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql(
                                        "querying exact tree_state_checkpoint",
                                        &err,
                                    )
                                })
                        },
                    )?;
                    match opt {
                        Some(row) => Ok((txn, Some(parse_checkpoint_fields(height, &row)?))),
                        None => Ok((txn, None)),
                    }
                })
            })
            .await?;

        let cp_opt = match row_opt {
            Some(cp) => Some(cp),
            None if height == pred_h => Some(self.shared.history_predecessor.clone()),
            None => None,
        };
        cp_opt
            .map(|cp| {
                ServedTreeState::from_stored_final_states(
                    cp.block_id,
                    cp.block_time_seconds,
                    cp.frontiers
                        .sapling()
                        .map(|f| f.final_state_bytes().to_vec()),
                    cp.frontiers
                        .orchard()
                        .map(|f| f.final_state_bytes().to_vec()),
                    cp.frontiers
                        .ironwood()
                        .map(|f| f.final_state_bytes().to_vec()),
                )
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string())
                })
            })
            .transpose()
    }

    /// Looks up exact stored checkpoint or prepares a bounded replay seed from the nearest checkpoint below `height`.
    pub async fn tree_state_lookup(
        &self,
        height: BlockHeight,
    ) -> Result<Option<TreeStateLookup>, PostgresStoreError> {
        let pred_h = self.shared.history_predecessor.block_id.height.value();
        if height.value() < pred_h || height > self.chain_epoch.visible_tip_height {
            return Ok(None);
        }
        let Some(cp) = self.read_checkpoint_row_at_or_before(height).await? else {
            return Ok(None);
        };
        if cp.block_id.height == height {
            let served = ServedTreeState::from_stored_final_states(
                cp.block_id,
                cp.block_time_seconds,
                cp.frontiers
                    .sapling()
                    .map(|f| f.final_state_bytes().to_vec()),
                cp.frontiers
                    .orchard()
                    .map(|f| f.final_state_bytes().to_vec()),
                cp.frontiers
                    .ironwood()
                    .map(|f| f.final_state_bytes().to_vec()),
            )
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string())
            })?;
            return Ok(Some(TreeStateLookup::Stored(served)));
        }
        let Some(replay) = TreeStateReplay::new(cp, height) else {
            return Ok(None);
        };
        Ok(Some(TreeStateLookup::Replay(replay)))
    }

    /// Executes a [`TreeStateReplay`] using the admitted network upgrade schedule and compact blocks.
    pub async fn replay_tree_state(
        &self,
        replay: &TreeStateReplay,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<TreeStateReplayOutcome>, PostgresStoreError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        let target_h = replay.height();
        let pred_h = self.shared.history_predecessor.block_id.height.value();
        if target_h.value() < pred_h || target_h > self.chain_epoch.visible_tip_height {
            return Ok(None);
        }
        let Some(schedule) = &self.activation_schedule else {
            return Err(PostgresStoreError::admission(
                "tree state replay requires an admitted activation schedule",
            ));
        };
        let seed_cp = match self.read_checkpoint_row_at_or_before(target_h).await? {
            Some(cp) if cp.block_id.height == target_h => {
                let served = ServedTreeState::from_stored_final_states(
                    cp.block_id,
                    cp.block_time_seconds,
                    cp.frontiers
                        .sapling()
                        .map(|f| f.final_state_bytes().to_vec()),
                    cp.frontiers
                        .orchard()
                        .map(|f| f.final_state_bytes().to_vec()),
                    cp.frontiers
                        .ironwood()
                        .map(|f| f.final_state_bytes().to_vec()),
                )
                .map_err(|err| {
                    PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string())
                })?;
                return Ok(Some(TreeStateReplayOutcome::Stored(served)));
            }
            Some(cp) => cp,
            None => return Ok(None),
        };
        let Some(first_step) = seed_cp.block_id.height.next() else {
            return Ok(None);
        };
        let span = BlockHeightRange::inclusive(first_step, target_h);
        let blocks = self.compact_blocks_in_range(span).await?;
        let headers = self.block_headers_at(&[target_h]).await?;
        let target_header = headers.into_iter().flatten().next().ok_or(
            PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::BlockHeader,
                height: target_h,
            },
        )?;
        let activations = schedule.activations().clone();
        let seed_clone = seed_cp.clone();
        let served = tokio::task::spawn_blocking(move || {
            replay_compact_blocks_sync(&seed_clone, &blocks, &activations, &target_header)
        })
        .await
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("tree state replay worker failed: {err}"),
        })??;

        let effective_replay = TreeStateReplay::new(seed_cp, target_h).ok_or_else(|| {
            PostgresStoreError::corrupt(
                ArtifactFamily::TreeState,
                "invalid replayed tree state seed",
            )
        })?;
        Ok(Some(TreeStateReplayOutcome::Replayed {
            replay: Box::new(effective_replay),
            tree_state: served,
        }))
    }

    /// Reads completed subtree roots across a contiguous range bounded by `visible_tip_height`.
    pub async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, PostgresStoreError> {
        let proto_i16 = protocol_to_i16(range.protocol)?;
        let start_idx = u32_to_i32(range.start_index.value(), "start_index")?;
        let max_count_i64 = i64::from(range.max_entries.get());
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let tip_i64 = i64::from(pinned_tip.height.value());
        let protocol = range.protocol;

        self.shared
            .pool
            .with_read_transaction("reading postgres subtree_root range", move |txn| Box::pin(async move {
                let sql = format!(
                    "SELECT sr.subtree_index, sr.root_hash, sr.completing_height, bh.block_hash \
                     FROM {schema}.subtree_root sr \
                     JOIN {schema}.block_header bh ON bh.height = sr.completing_height \
                     WHERE sr.protocol = $1 AND sr.subtree_index >= $2 AND sr.completing_height <= $3 \
                     ORDER BY sr.subtree_index ASC LIMIT $4"
                );
                let ((), rows) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                    async {
                        txn.query_typed(
                            &sql,
                            &[
                                (&proto_i16, Type::INT2),
                                (&start_idx, Type::INT4),
                                (&tip_i64, Type::INT8),
                                (&max_count_i64, Type::INT8),
                            ],
                        )
                        .await
                        .map_err(|err| PostgresStoreError::sql("querying subtree_root range", &err))
                    },
                )?;

                let mut out = Vec::with_capacity(rows.len());
                let mut expected_idx = range.start_index.value();
                for row in rows {
                    let raw_idx: i32 = row.get(0);
                    let idx_u32 = u32::try_from(raw_idx).map_err(|_| {
                        PostgresStoreError::corrupt(ArtifactFamily::SubtreeRoot, "negative subtree_index")
                    })?;
                    if idx_u32 != expected_idx {
                        return Err(PostgresStoreError::SubtreeRootUnavailable {
                            protocol,
                            subtree_index: expected_idx,
                        });
                    }
                    expected_idx = expected_idx.saturating_add(1);
                    let root_raw: &[u8] = row.get(1);
                    let completing_h = BlockHeight::new(i64_to_u32(
                        row.get(2),
                        ArtifactFamily::SubtreeRoot,
                        "completing_height",
                    )?);
                    let completing_hash_raw: &[u8] = row.get(3);
                    out.push(SubtreeRootArtifact {
                        protocol,
                        subtree_index: SubtreeRootIndex::new(idx_u32),
                        root_hash: SubtreeRootHash::from_bytes(slice_to_array32(
                            root_raw,
                            ArtifactFamily::SubtreeRoot,
                            "root_hash",
                        )?),
                        completing_block_height: completing_h,
                        completing_block_hash: BlockHash::from_bytes(slice_to_array32(
                            completing_hash_raw,
                            ArtifactFamily::SubtreeRoot,
                            "completing_block_hash",
                        )?),
                    });
                }
                Ok((txn, out))
            }))
            .await
    }

    /// Reads canonical transaction locations for `transaction_ids` preserving request order.
    pub async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, PostgresStoreError> {
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let tip_i64 = i64::from(pinned_tip.height.value());
        let first_h = self.shared.history_bounds.first_available_height().value();
        let ids_raw: Vec<[u8; 32]> = transaction_ids
            .iter()
            .copied()
            .map(TransactionId::as_bytes)
            .collect();

        let map: HashMap<TransactionId, TransactionLocation> = self
            .shared
            .pool
            .with_read_transaction("querying transaction_locations", move |txn| Box::pin(async move {
                let slices: Vec<&[u8]> = ids_raw.iter().map(AsRef::as_ref).collect();
                let sql = format!(
                    "SELECT transaction_id, block_height, block_hash, tx_index, is_coinbase, serialized_digest \
                     FROM {schema}.transaction_location \
                     WHERE transaction_id = ANY($1) AND block_height <= $2"
                );
                let ((), rows) = tokio::try_join!(
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                    async {
                        txn.query_typed(&sql, &[(&slices, Type::BYTEA_ARRAY), (&tip_i64, Type::INT8)])
                            .await
                            .map_err(|err| PostgresStoreError::sql("querying transaction_locations", &err))
                    },
                )?;
                let mut out = HashMap::with_capacity(rows.len());
                for row in rows {
                    let loc = parse_tx_location_row(&row)?;
                    let _ = out.insert(loc.transaction_id, loc);
                }
                Ok((txn, out))
            }))
            .await?;

        let mut results = Vec::with_capacity(transaction_ids.len());
        for txid in transaction_ids {
            match map.get(txid) {
                Some(&loc) => results.push(Some(loc)),
                None if first_h > 1 => {
                    return Err(PostgresStoreError::CanonicalHistoryUnavailable {
                        first_available_height: BlockHeight::new(first_h),
                    });
                }
                None => results.push(None),
            }
        }
        Ok(results)
    }

    /// Reads canonical replay facts (`CanonicalBlockFacts`) for `heights` in request order.
    pub async fn block_replay_facts_batch(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<CanonicalBlockFacts>>, PostgresStoreError> {
        if heights.is_empty() {
            return Ok(Vec::new());
        }
        let retained_heights: Vec<BlockHeight> = heights
            .iter()
            .copied()
            .filter(|&h| self.height_in_retained_window(h))
            .collect();
        if retained_heights.is_empty() {
            return Ok(vec![None; heights.len()]);
        }
        let (settled_tip, descriptors, live_map, headers_map) =
            self.load_replay_facts_sources(&retained_heights).await?;

        let mut facts_map: HashMap<BlockHeight, CanonicalBlockFacts> =
            HashMap::with_capacity(retained_heights.len());
        let mut needed_settled = Vec::new();
        for &h in &retained_heights {
            if let Some(raw_replay) = live_map.get(&h) {
                let _ = facts_map.insert(h, decode_canonical_replay_for_block(raw_replay)?);
            } else if h <= settled_tip {
                needed_settled.push(h);
            }
        }
        needed_settled.sort_unstable();
        needed_settled.dedup();
        if !needed_settled.is_empty() {
            read_settled_facts_into_map(
                &self.shared,
                &descriptors,
                &headers_map,
                &needed_settled,
                &mut facts_map,
            )
            .await?;
        }
        Ok(heights.iter().map(|h| facts_map.get(h).cloned()).collect())
    }

    async fn load_replay_facts_sources(
        &self,
        retained_heights: &[BlockHeight],
    ) -> Result<ReplayFactsSources, PostgresStoreError> {
        let min_h = retained_heights
            .iter()
            .copied()
            .min()
            .unwrap_or(BlockHeight::new(1));
        let max_h = retained_heights
            .iter()
            .copied()
            .max()
            .unwrap_or(BlockHeight::new(1));
        let span = BlockHeightRange::inclusive(min_h, max_h);
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let retained_owned = retained_heights.to_vec();
        let query_h_i64: Vec<i64> = retained_owned
            .iter()
            .map(|h| i64::from(h.value()))
            .collect();

        self.shared
            .pool
            .with_read_transaction("planning batch replay facts read", move |txn| {
                Box::pin(async move {
                    let lt_sql = format!(
                        "SELECT height, canonical_replay_bytes FROM {schema}.live_tail_block \
                         WHERE height = ANY($1)"
                    );
                    let ((), sealed_tip, descriptors, lt_rows) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                        read_sealed_tip_in_txn(&txn, &schema),
                        load_segment_descriptors(&txn, &schema, span),
                        async {
                            txn.query_typed(&lt_sql, &[(&query_h_i64, Type::INT8_ARRAY)])
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql("querying live_tail replay bytes", &err)
                                })
                        },
                    )?;
                    let mut live = HashMap::with_capacity(lt_rows.len());
                    for row in lt_rows {
                        let h = BlockHeight::new(i64_to_u32(
                            row.get(0),
                            ArtifactFamily::CompactBlock,
                            "height",
                        )?);
                        let raw: Vec<u8> = row.get(1);
                        let _ = live.insert(h, raw);
                    }
                    let header_heights =
                        collect_replay_header_heights(&descriptors, &retained_owned, sealed_tip);
                    let hdrs = load_headers_map_for_heights(&txn, &schema, &header_heights).await?;
                    Ok((txn, (sealed_tip, descriptors, live, hdrs)))
                })
            })
            .await
    }

    /// Reads stored final note commitment roots across `range` if checkpoints exist.
    pub async fn stored_final_note_commitment_roots_in_range(
        &self,
        range: BlockHeightRange,
        _activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, PostgresStoreError> {
        if range.start > range.end {
            return Ok(Some(Vec::new()));
        }
        let len = range.into_iter().len();
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let first = self.shared.history_bounds.first_available_height();
        let overlap_start = range.start.max(first);
        let overlap_end = range.end.min(pinned_tip.height);
        let mut out = vec![None; len];
        if overlap_start > overlap_end {
            return Ok(Some(out));
        }
        let start_i64 = i64::from(overlap_start.value());
        let end_i64 = i64::from(overlap_end.value());
        let rows = self
            .shared
            .pool
            .with_read_transaction("reading tree_state_checkpoint final roots", move |txn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT height, block_hash, frontiers_bytes \
                     FROM {schema}.tree_state_checkpoint \
                     WHERE height BETWEEN $1 AND $2 ORDER BY height ASC"
                    );
                    let ((), fetched) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                        async {
                            txn.query_typed(
                                &sql,
                                &[(&start_i64, Type::INT8), (&end_i64, Type::INT8)],
                            )
                            .await
                            .map_err(|err| {
                                PostgresStoreError::sql("querying stored final roots", &err)
                            })
                        },
                    )?;
                    let mut pairs = Vec::with_capacity(fetched.len());
                    for row in fetched {
                        let h = BlockHeight::new(i64_to_u32(
                            row.get(0),
                            ArtifactFamily::TreeState,
                            "height",
                        )?);
                        let hash = BlockHash::from_bytes(slice_to_array32(
                            row.get(1),
                            ArtifactFamily::TreeState,
                            "block_hash",
                        )?);
                        let frontiers =
                            decode_frontiers_bytes(row.get(2), ArtifactFamily::TreeState)?;
                        pairs.push(frontiers.final_note_commitment_roots(BlockId::new(h, hash)));
                    }
                    Ok((txn, pairs))
                })
            })
            .await?;

        for roots in rows {
            if let Some(offset) = roots.height.value().checked_sub(range.start.value())
                && let Ok(idx) = usize::try_from(offset)
                && let Some(slot) = out.get_mut(idx)
            {
                *slot = Some(roots);
            }
        }
        Ok(Some(out))
    }

    /// Reads one newest-first page of archived displaced blocks.
    pub async fn displaced_block_summary_page(
        &self,
        after: Option<DisplacedBlockCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let max_seq = self.event_fence.chain_event_sequence();
        self.shared
            .pool
            .with_read_transaction("reading displaced_block summary page", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip).await?;
                    let page =
                        read_displaced_block_summary_page(&txn, &schema, max_seq, after, limit)
                            .await?;
                    Ok((txn, page))
                })
            })
            .await
    }

    /// Counts archived displaced blocks visible up to this snapshot's event sequence.
    pub async fn displaced_block_count(&self) -> Result<u64, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let max_seq = self.event_fence.chain_event_sequence();
        self.shared
            .pool
            .with_read_transaction("counting displaced_block archive", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip).await?;
                    let count = read_displaced_block_count(&txn, &schema, max_seq).await?;
                    Ok((txn, count))
                })
            })
            .await
    }

    /// Returns min/max heights covered by the displaced-block archive.
    pub async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let max_seq = self.event_fence.chain_event_sequence();
        self.shared
            .pool
            .with_read_transaction("reading displaced_block coverage", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip).await?;
                    let cov = read_displaced_block_archive_coverage(&txn, &schema, max_seq).await?;
                    Ok((txn, cov))
                })
            })
            .await
    }

    /// Reads one displaced block detail record by `block_hash`.
    pub async fn displaced_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<zinder_core::DisplacedBlock>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let max_seq = self.event_fence.chain_event_sequence();
        self.shared
            .pool
            .with_read_transaction("reading displaced_block detail", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip).await?;
                    let block =
                        read_displaced_block_by_hash(&txn, &schema, max_seq, block_hash).await?;
                    Ok((txn, block))
                })
            })
            .await
    }

    /// Searches displaced blocks matching `root` via reverse index `displaced_root`.
    pub async fn search_displaced_final_note_commitment_roots_page(
        &self,
        root: FinalNoteCommitmentRoot,
        after: Option<DisplacedRootCursor>,
        limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let max_seq = self.event_fence.chain_event_sequence();
        self.shared
            .pool
            .with_read_transaction("searching displaced_root index", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip).await?;
                    let page = search_displaced_roots_page(
                        &txn,
                        &schema,
                        DisplacedRootPageQuery {
                            max_seq,
                            root,
                            after,
                            limit,
                        },
                    )
                    .await?;
                    Ok((txn, page))
                })
            })
            .await
    }

    /// Reads retained wallet chain events strictly after `from_cursor`, synthesizing rollback events if needed.
    pub async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let identity = self.archive_identity();
        let floor = self.oldest_retained_event_sequence;
        self.shared
            .pool
            .with_read_transaction("reading wallet chain event history", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(
                        &txn,
                        &schema,
                        identity.current_epoch.id.value(),
                        pinned_tip,
                    )
                    .await?;
                    let events = read_wallet_chain_event_history_txn(
                        &txn,
                        &schema,
                        &identity,
                        WalletChainEventHistoryQuery {
                            oldest_retained_sequence: floor,
                            from_cursor,
                            family,
                            max_events,
                        },
                    )
                    .await?;
                    Ok((txn, events))
                })
            })
            .await
    }

    /// Resolves start cursor and effective family for a resumable wallet chain-event subscription.
    pub async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, PostgresStoreError> {
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let identity = self.archive_identity();
        self.shared
            .pool
            .with_read_transaction("resolving wallet chain event stream start", move |txn| {
                Box::pin(async move {
                    verify_pinned_branch_in_txn(
                        &txn,
                        &schema,
                        identity.current_epoch.id.value(),
                        pinned_tip,
                    )
                    .await?;
                    let res = resolve_wallet_chain_event_stream_start_txn(
                        &txn,
                        &schema,
                        &identity,
                        start,
                        requested_family,
                    )
                    .await?;
                    Ok((txn, res))
                })
            })
            .await
    }

    fn schema(&self) -> &str {
        self.shared.pool.schema_name()
    }

    const fn pinned_tip(&self) -> BlockId {
        BlockId::new(
            self.chain_epoch.visible_tip_height,
            self.chain_epoch.visible_tip_hash,
        )
    }

    fn height_in_retained_window(&self, height: BlockHeight) -> bool {
        height.value() >= self.shared.history_bounds.first_available_height().value()
            && height <= self.chain_epoch.visible_tip_height
    }

    fn archive_identity(&self) -> ArchiveReadIdentity {
        ArchiveReadIdentity {
            network: self.shared.network,
            cursor_auth_key: self.shared.cursor_auth_key,
            artifact_schema_version: self.chain_epoch.artifact_schema_version,
            current_epoch: self.chain_epoch,
            visible_event_sequence: self.event_fence.chain_event_sequence(),
        }
    }

    async fn read_checkpoint_row_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CommitmentTreeCheckpoint>, PostgresStoreError> {
        let pred_cp = self.shared.history_predecessor.clone();
        if height < pred_cp.block_id.height {
            return Ok(None);
        }
        let schema = self.schema().to_owned();
        let pinned_tip = self.pinned_tip();
        let pinned_epoch = self.chain_epoch.id.value();
        let clamp_h = height.min(pinned_tip.height);
        let h_i64 = i64::from(clamp_h.value());

        self.shared
            .pool
            .with_read_transaction("reading tree_state_checkpoint at or before", move |txn| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT height, block_hash, block_time, frontiers_bytes \
                     FROM {schema}.tree_state_checkpoint \
                     WHERE height <= $1 ORDER BY height DESC LIMIT 1"
                    );
                    let ((), row_opt) = tokio::try_join!(
                        verify_pinned_branch_in_txn(&txn, &schema, pinned_epoch, pinned_tip),
                        async {
                            txn.query_typed_opt(&sql, &[(&h_i64, Type::INT8)])
                                .await
                                .map_err(|err| {
                                    PostgresStoreError::sql(
                                        "querying checkpoint at or before",
                                        &err,
                                    )
                                })
                        },
                    )?;
                    let Some(row) = row_opt else {
                        return Ok((txn, Some(pred_cp)));
                    };
                    let parsed_h = BlockHeight::new(i64_to_u32(
                        row.get(0),
                        ArtifactFamily::TreeState,
                        "height",
                    )?);
                    let cp = parse_checkpoint_at(parsed_h, &row)?;
                    Ok((txn, Some(cp)))
                })
            })
            .await
    }
}

/// Complete mined transaction metadata returned by [`PostgresCanonicalSnapshot::mined_transactions`].
#[derive(Clone, Debug)]
pub struct LocatedMinedTransaction {
    /// Canonical transaction coordinates and digest commitment.
    pub location: TransactionLocation,
    /// Block header mining the transaction, when retained.
    pub block_header: Option<BlockHeaderArtifact>,
    /// Raw consensus transaction bytes when `raw_blob_retention == RawBlobRetention::All`.
    pub transaction_blob: Option<TransactionBlobArtifact>,
}

enum EitherBlockSource {
    Settled(Option<Box<SettledSegmentDescriptor>>),
    Live(Option<(BlockHeight, Vec<u8>, Vec<u8>)>),
}

fn encode_live_unary_compact_block(
    cb_bytes: &[u8],
    proto_bytes: &[u8],
    selection: CompactBlockSpliceSelection,
) -> Result<EncodedBlock, PostgresStoreError> {
    let cb = decode_compact_block_artifact(cb_bytes).map_err(|err| {
        PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
    })?;
    for tx in cb.transactions() {
        if let Some(fee) = tx.data.fee_zat
            && u32::try_from(fee).is_err()
        {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                "compact transaction fee exceeds u32",
            ));
        }
    }
    let transparent = zinder_segments::supplement::transparent_supplement_from_compact(&cb);
    if transparent.is_empty() && !selection.nullifiers_only {
        encode_live_compact_block(
            &cb,
            proto_bytes,
            zinder_segments::ShieldedProjectionSelection::DEFAULT_SHIELDED,
            false,
            false,
        )
    } else {
        zinder_segments::splice_compact_block_wire(proto_bytes, &transparent, selection).map_err(
            |err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()),
        )
    }
}

struct AdmittedStoreState {
    ready: bool,
    raw_blob_retention: RawBlobRetention,
    reorg_window_blocks: u32,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor: CommitmentTreeCheckpoint,
    history_predecessor_digest: [u8; 32],
    cursor_auth_key: [u8; 32],
    oldest_retained_event_sequence: u64,
    fence_status: PostgresWriterFenceStatus,
}

async fn load_admitted_state(
    pool: &PostgresClientPool,
    schema: &str,
    expected_network: Network,
    expected_net_name: &'static str,
) -> Result<AdmittedStoreState, PostgresStoreError> {
    let schema_owned = schema.to_owned();
    pool.with_read_transaction("reading postgres canonical admission state", move |txn| {
        Box::pin(async move {
            let meta_sql = format!(
                "SELECT schema_version, network, raw_blob_retention, reorg_window_blocks, \
                        history_first_height, history_predecessor_height, history_predecessor_hash, \
                        history_predecessor_digest, cursor_auth_key, activation_schedule_json, ready, \
                        visible_epoch_id, visible_tip_height, visible_tip_hash, \
                        visible_tip_commitment_sizes, visible_event_sequence, \
                        settled_tip_height, settled_tip_hash, oldest_retained_event_sequence, \
                        epoch_created_at_ms, \
                        GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - updated_at)) * 1000.0)::FLOAT8, \
                        sequence_digest_version, sequence_block_count, sequence_digest, \
                        history_predecessor_timestamp, history_predecessor_seed \
                 FROM {schema_owned}.store_metadata WHERE id = 1"
            );
            let (row_opt, fence) = tokio::try_join!(
                async {
                    txn.query_typed_opt(&meta_sql, &[]).await.map_err(|err| {
                        PostgresStoreError::sql("reading store_metadata admission row", &err)
                    })
                },
                read_writer_fence_row(&txn, &schema_owned),
            )?;
            let row = row_opt.ok_or_else(|| PostgresStoreError::StoreNotReady {
                schema: schema_owned.clone(),
            })?;
            let decoded =
                decode_admitted_metadata_row(&row, expected_network, expected_net_name)?;
            Ok((txn, build_admitted_store_state(decoded, fence)))
        })
    })
    .await
}

struct DecodedAdmittedMetadata {
    ready: bool,
    raw_blob_retention: RawBlobRetention,
    reorg_window_blocks: u32,
    history_bounds: CanonicalHistoryBounds,
    history_predecessor: CommitmentTreeCheckpoint,
    history_predecessor_digest: [u8; 32],
    cursor_auth_key: [u8; 32],
    oldest_retained_event_sequence: u64,
    metadata_updated_age_ms: u64,
    activation_schedule: Option<CanonicalActivationSchedule>,
    visible_event_sequence: u64,
    sequence_digest: CanonicalBlockFactsSequenceDigest,
    epoch: ChainEpoch,
}

fn decode_history_predecessor_row(
    row: &tokio_postgres::Row,
) -> Result<(CanonicalHistoryBounds, CommitmentTreeCheckpoint, [u8; 32]), PostgresStoreError> {
    let pred_h = BlockHeight::new(i64_to_u32(
        row.get(5),
        ArtifactFamily::BlockHeader,
        "history_predecessor_height",
    )?);
    let pred_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(6),
        ArtifactFamily::BlockHeader,
        "history_predecessor_hash",
    )?);
    let pred_time = i64_to_u32(
        row.get(24),
        ArtifactFamily::TreeState,
        "history_predecessor_timestamp",
    )?;
    let pred_frontiers = decode_frontiers_bytes(row.get(25), ArtifactFamily::TreeState)?;
    let pred_id = BlockId::new(pred_h, pred_hash);
    let history_bounds = if pred_h.value() == 0 {
        CanonicalHistoryBounds::complete()
    } else {
        CanonicalHistoryBounds::checkpointed(pred_id).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string())
        })?
    };
    let history_predecessor_digest = slice_to_array32(
        row.get(7),
        ArtifactFamily::BlockHeader,
        "history_predecessor_digest",
    )?;
    Ok((
        history_bounds,
        CommitmentTreeCheckpoint::new(pred_id, pred_time, pred_frontiers),
        history_predecessor_digest,
    ))
}

fn decode_admitted_metadata_row(
    row: &tokio_postgres::Row,
    expected_network: Network,
    expected_net_name: &'static str,
) -> Result<DecodedAdmittedMetadata, PostgresStoreError> {
    let schema_ver: i32 = row.get(0);
    if schema_ver != CANONICAL_SCHEMA_FORMAT_VERSION {
        return Err(PostgresStoreError::admission(format!(
            "unsupported schema_version {schema_ver} != {CANONICAL_SCHEMA_FORMAT_VERSION}"
        )));
    }
    let stored_net: String = row.get(1);
    if stored_net != expected_net_name {
        return Err(PostgresStoreError::admission(format!(
            "store network '{stored_net}' != expected '{expected_net_name}'"
        )));
    }
    let raw_ret_str: String = row.get(2);
    let raw_blob_retention = decode_raw_blob_retention(&raw_ret_str)?;
    let reorg_window_blocks = i64_to_u32(
        i64::from(row.get::<_, i32>(3)),
        ArtifactFamily::BlockHeader,
        "reorg_window_blocks",
    )?;
    let (history_bounds, history_predecessor, history_predecessor_digest) =
        decode_history_predecessor_row(row)?;
    let cursor_auth_key =
        slice_to_array32(row.get(8), ArtifactFamily::BlockHeader, "cursor_auth_key")?;
    let schedule_json: Option<String> = row.get(9);
    let activation_schedule =
        parse_activation_schedule(schedule_json.as_deref(), expected_network)?;
    let ready: bool = row.get(10);
    let epoch = decode_admitted_epoch(row, expected_network)?;
    let visible_event_sequence = i64_to_u64(
        row.get(15),
        ArtifactFamily::BlockHeader,
        "visible_event_sequence",
    )?;
    let oldest_retained_event_sequence = i64_to_u64(
        row.get(18),
        ArtifactFamily::BlockHeader,
        "oldest_retained_event_sequence",
    )?;
    let updated_age_f64: f64 = row.get(20);
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "GREATEST(0.0, ...) bounds metadata_updated_age_ms non-negative"
    )]
    let metadata_updated_age_ms = updated_age_f64.round() as u64;
    let sequence_digest = decode_sequence_digest_cols(row, 21, 22, 23)?;
    Ok(DecodedAdmittedMetadata {
        ready,
        raw_blob_retention,
        reorg_window_blocks,
        history_bounds,
        history_predecessor,
        history_predecessor_digest,
        cursor_auth_key,
        oldest_retained_event_sequence,
        metadata_updated_age_ms,
        activation_schedule,
        visible_event_sequence,
        sequence_digest,
        epoch,
    })
}

fn decode_admitted_epoch(
    row: &tokio_postgres::Row,
    expected_network: Network,
) -> Result<ChainEpoch, PostgresStoreError> {
    let visible_epoch_id = ChainEpochId::new(i64_to_u64(
        row.get(11),
        ArtifactFamily::BlockHeader,
        "visible_epoch_id",
    )?);
    let visible_tip_height = BlockHeight::new(i64_to_u32(
        row.get(12),
        ArtifactFamily::BlockHeader,
        "visible_tip_height",
    )?);
    let visible_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(13),
        ArtifactFamily::BlockHeader,
        "visible_tip_hash",
    )?);
    let tip_metadata = decode_chain_tip_metadata_bytes(row.get(14), ArtifactFamily::BlockHeader)?;
    let settled_tip_height = BlockHeight::new(i64_to_u32(
        row.get(16),
        ArtifactFamily::BlockHeader,
        "settled_tip_height",
    )?);
    let settled_tip_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(17),
        ArtifactFamily::BlockHeader,
        "settled_tip_hash",
    )?);
    let epoch_created_at_ms = i64_to_u64(
        row.get(19),
        ArtifactFamily::BlockHeader,
        "epoch_created_at_ms",
    )?;
    Ok(ChainEpoch {
        id: visible_epoch_id,
        network: expected_network,
        visible_tip_height,
        visible_tip_hash,
        settled_tip_height,
        settled_tip_hash,
        artifact_schema_version: ArtifactSchemaVersion::new(1),
        tip_metadata,
        created_at: UnixTimestampMillis::new(epoch_created_at_ms),
    })
}

fn decode_sequence_digest_cols(
    row: &tokio_postgres::Row,
    ver_col: usize,
    cnt_col: usize,
    bytes_col: usize,
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    let seq_ver_raw: i32 = row.get(ver_col);
    let seq_ver_typed = match seq_ver_raw {
        1 => CanonicalBlockFactsSequenceDigestVersion::V1,
        other => {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::BlockHeader,
                format!("unsupported sequence_digest_version {other}"),
            ));
        }
    };
    let seq_block_count = i64_to_u64(
        row.get(cnt_col),
        ArtifactFamily::BlockHeader,
        "sequence_block_count",
    )?;
    let seq_digest_bytes = slice_to_array32(
        row.get(bytes_col),
        ArtifactFamily::BlockHeader,
        "sequence_digest",
    )?;
    Ok(
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            seq_ver_typed,
            seq_block_count,
            seq_digest_bytes,
        ),
    )
}

async fn read_writer_fence_row(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(Option<String>, Option<u64>, bool, i64), PostgresStoreError> {
    let fence_sql = format!(
        "SELECT owner_id, lease_term, (lease_expires_at > clock_timestamp()), \
                (EXTRACT(EPOCH FROM (lease_expires_at - clock_timestamp())) * 1000.0)::FLOAT8 \
         FROM {schema}.canonical_writer_fence WHERE id = 1"
    );
    let Some(frow) = txn
        .query_typed_opt(&fence_sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading canonical_writer_fence", &err))?
    else {
        return Ok((None, None, false, 0));
    };
    let term = i64_to_u64(frow.get(1), ArtifactFamily::BlockHeader, "lease_term")?;
    let active: bool = frow.get(2);
    let rem_f64: f64 = frow.get(3);
    #[allow(
        clippy::cast_possible_truncation,
        reason = "remaining ms clamped to i64 range"
    )]
    let rem_ms = rem_f64.round() as i64;
    Ok((Some(frow.get(0)), Some(term), active, rem_ms))
}

fn build_admitted_store_state(
    meta: DecodedAdmittedMetadata,
    fence_tuple: (Option<String>, Option<u64>, bool, i64),
) -> AdmittedStoreState {
    let (owner_id, lease_term, lease_active, lease_expires_in_ms) = fence_tuple;
    let fence = CanonicalEventFence::new(
        meta.epoch.id,
        meta.visible_event_sequence,
        BlockId::new(meta.epoch.visible_tip_height, meta.epoch.visible_tip_hash),
        meta.sequence_digest,
    );
    AdmittedStoreState {
        ready: meta.ready,
        raw_blob_retention: meta.raw_blob_retention,
        reorg_window_blocks: meta.reorg_window_blocks,
        history_bounds: meta.history_bounds,
        history_predecessor: meta.history_predecessor,
        history_predecessor_digest: meta.history_predecessor_digest,
        cursor_auth_key: meta.cursor_auth_key,
        oldest_retained_event_sequence: meta.oldest_retained_event_sequence,
        fence_status: PostgresWriterFenceStatus {
            epoch: meta.epoch,
            fence,
            owner_id,
            lease_term,
            lease_active,
            lease_expires_in_ms,
            metadata_updated_age_ms: meta.metadata_updated_age_ms,
            activation_schedule: meta.activation_schedule,
        },
    }
}

fn parse_activation_schedule(
    raw: Option<&str>,
    network: Network,
) -> Result<Option<CanonicalActivationSchedule>, PostgresStoreError> {
    let Some(json_str) = raw else {
        return Ok(None);
    };
    let journal: PersistedActivationJournal = serde_json::from_str(json_str)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string()))?;
    journal.to_schedule(network)
}

async fn verify_pinned_branch_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    pinned_epoch_id: u64,
    pinned_tip: BlockId,
) -> Result<(), PostgresStoreError> {
    let tip_h_i64 = i64::from(pinned_tip.height.value());
    let sql = format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1");
    let Some(row) = txn
        .query_typed_opt(&sql, &[(&tip_h_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("verifying pinned snapshot tip header", &err))?
    else {
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: pinned_epoch_id,
            reason: format!(
                "pinned tip height {} no longer present",
                pinned_tip.height.value()
            ),
        });
    };
    let observed_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(0),
        ArtifactFamily::BlockHeader,
        "block_hash",
    )?);
    if observed_hash != pinned_tip.hash {
        return Err(PostgresStoreError::SnapshotInvalidated {
            epoch_id: pinned_epoch_id,
            reason: format!(
                "pinned tip block at height {} replaced by reorg",
                pinned_tip.height.value()
            ),
        });
    }
    Ok(())
}

async fn load_compact_read_plan(
    txn: &Transaction<'_>,
    schema: &str,
    pinned_epoch_id: u64,
    pinned_tip: BlockId,
    range: BlockHeightRange,
) -> Result<
    (
        BlockHeight,
        Vec<SettledSegmentDescriptor>,
        Vec<LiveTailCompactRow>,
    ),
    PostgresStoreError,
> {
    let ((), sealed_tip, descriptors, mut live_rows) = tokio::try_join!(
        verify_pinned_branch_in_txn(txn, schema, pinned_epoch_id, pinned_tip),
        read_sealed_tip_in_txn(txn, schema),
        load_segment_descriptors(txn, schema, range),
        load_live_tail_compact_rows_span(txn, schema, range, pinned_tip.height),
    )?;
    live_rows.retain(|(h, _, _)| *h > sealed_tip);
    Ok((sealed_tip, descriptors, live_rows))
}

async fn read_sealed_tip_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<BlockHeight, PostgresStoreError> {
    let sql =
        format!("SELECT COALESCE(MAX(end_height), 0)::INT8 FROM {schema}.settled_segment_catalog");
    let row = txn
        .query_typed_one(&sql, &[])
        .await
        .map_err(|err| PostgresStoreError::sql("reading sealed_tip_height", &err))?;
    Ok(BlockHeight::new(i64_to_u32(
        row.get(0),
        ArtifactFamily::CompactBlock,
        "sealed_tip_height",
    )?))
}

async fn load_segment_descriptors(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
) -> Result<Vec<SettledSegmentDescriptor>, PostgresStoreError> {
    let start_i64 = i64::from(range.start.value());
    let end_i64 = i64::from(range.end.value());
    let sql = format!(
        "SELECT start_height, end_height, end_hash, modules_mask, \
                shielded_content_sha256, shielded_file_sha256, shielded_index_sha256, shielded_byte_len, \
                supplement_content_sha256, supplement_file_sha256, supplement_index_sha256, supplement_byte_len, \
                raw_block_content_sha256, raw_block_file_sha256, raw_block_index_sha256, raw_block_byte_len \
         FROM {schema}.settled_segment_catalog \
         WHERE end_height >= $1 AND start_height <= $2 \
         ORDER BY start_height ASC"
    );
    let rows = txn
        .query_typed(&sql, &[(&start_i64, Type::INT8), (&end_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("querying settled_segment_catalog", &err))?;

    let mut descriptors = Vec::with_capacity(rows.len());
    for row in rows {
        descriptors.push(parse_segment_descriptor_row(&row)?);
    }
    Ok(descriptors)
}

fn parse_segment_descriptor_row(
    row: &tokio_postgres::Row,
) -> Result<SettledSegmentDescriptor, PostgresStoreError> {
    let fam = ArtifactFamily::CompactBlock;
    let start_height = BlockHeight::new(i64_to_u32(row.get(0), fam, "start_height")?);
    let end_height = BlockHeight::new(i64_to_u32(row.get(1), fam, "end_height")?);
    let end_hash = BlockHash::from_bytes(slice_to_array32(row.get(2), fam, "end_hash")?);
    let modules_mask: i32 = row.get(3);
    let shielded_content_key = SegmentBlobKey::from_sha256(slice_to_array32(
        row.get(4),
        fam,
        "shielded_content_sha256",
    )?);
    let shielded_file_sha256 = slice_to_array32(row.get(5), fam, "shielded_file_sha256")?;
    let shielded_index_sha256 = slice_to_array32(row.get(6), fam, "shielded_index_sha256")?;
    let shielded_byte_len = i64_to_u64(row.get(7), fam, "shielded_byte_len")?;

    let supplement_content_key =
        slice_to_opt_array32(row.get(8), fam, "supplement_content_sha256")?
            .map(SegmentBlobKey::from_sha256);
    let supplement_file_sha256 = slice_to_opt_array32(row.get(9), fam, "supplement_file_sha256")?;
    let supplement_index_sha256 =
        slice_to_opt_array32(row.get(10), fam, "supplement_index_sha256")?;
    let supplement_byte_len = row
        .get::<_, Option<i64>>(11)
        .map(|val| i64_to_u64(val, fam, "supplement_byte_len"))
        .transpose()?;

    let raw_block_content_key = slice_to_opt_array32(row.get(12), fam, "raw_block_content_sha256")?
        .map(SegmentBlobKey::from_sha256);
    let raw_block_file_sha256 = slice_to_opt_array32(row.get(13), fam, "raw_block_file_sha256")?;
    let raw_block_index_sha256 = slice_to_opt_array32(row.get(14), fam, "raw_block_index_sha256")?;
    let raw_block_byte_len = row
        .get::<_, Option<i64>>(15)
        .map(|val| i64_to_u64(val, fam, "raw_block_byte_len"))
        .transpose()?;

    Ok(SettledSegmentDescriptor {
        start_height,
        end_height,
        end_hash,
        modules_mask,
        shielded_content_key,
        shielded_file_sha256,
        shielded_index_sha256,
        shielded_byte_len,
        supplement_content_key,
        supplement_file_sha256,
        supplement_index_sha256,
        supplement_byte_len,
        raw_block_content_key,
        raw_block_file_sha256,
        raw_block_index_sha256,
        raw_block_byte_len,
    })
}

type LiveTailCompactRow = (BlockHeight, Vec<u8>, Vec<u8>);

async fn load_live_tail_compact_rows_span(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
    pinned_tip: BlockHeight,
) -> Result<Vec<LiveTailCompactRow>, PostgresStoreError> {
    let tail_start = range.start;
    let tail_end = range.end.min(pinned_tip);
    if tail_start > tail_end {
        return Ok(Vec::new());
    }
    let s_i64 = i64::from(tail_start.value());
    let e_i64 = i64::from(tail_end.value());
    let sql = format!(
        "SELECT height, compact_block_bytes, compact_block_proto \
         FROM {schema}.live_tail_block WHERE height BETWEEN $1 AND $2 ORDER BY height ASC"
    );
    let rows = txn
        .query_typed(&sql, &[(&s_i64, Type::INT8), (&e_i64, Type::INT8)])
        .await
        .map_err(|err| PostgresStoreError::sql("loading live_tail_block compact rows", &err))?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let h = BlockHeight::new(i64_to_u32(
            row.get(0),
            ArtifactFamily::CompactBlock,
            "height",
        )?);
        let cb: Vec<u8> = row.get(1);
        let proto: Vec<u8> = row.get(2);
        out.push((h, cb, proto));
    }
    Ok(out)
}

type BlockBlobSources = (
    Vec<SettledSegmentDescriptor>,
    HashMap<BlockHeight, BlockHeaderArtifact>,
    HashMap<BlockHeight, Vec<u8>>,
);

type ReplayFactsSources = (
    BlockHeight,
    Vec<SettledSegmentDescriptor>,
    HashMap<BlockHeight, Vec<u8>>,
    HashMap<BlockHeight, BlockHeaderArtifact>,
);

struct CompactBlockAssemblyInput {
    range: BlockHeightRange,
    order: HeightOrder,
    max_bytes: usize,
    settled_tip: BlockHeight,
    descriptors: Vec<SettledSegmentDescriptor>,
    live_rows: Vec<(BlockHeight, Vec<u8>, Vec<u8>)>,
}

struct EncodedStreamPlan<'a> {
    settled_tip: BlockHeight,
    descriptors: &'a [SettledSegmentDescriptor],
    live_rows: &'a [(BlockHeight, Vec<u8>, Vec<u8>)],
    cancel: Option<&'a AtomicBool>,
}

async fn load_headers_map_for_range(
    txn: &Transaction<'_>,
    schema: &str,
    range: BlockHeightRange,
) -> Result<HashMap<BlockHeight, BlockHeaderArtifact>, PostgresStoreError> {
    let heights: Vec<i64> = range.into_iter().map(|h| i64::from(h.value())).collect();
    load_headers_map_for_heights(txn, schema, &heights).await
}

fn collect_replay_header_heights(
    descriptors: &[SettledSegmentDescriptor],
    retained_heights: &[BlockHeight],
    settled_tip: BlockHeight,
) -> Vec<i64> {
    let mut expanded = retained_heights.to_vec();
    for desc in descriptors {
        let seg_end = desc.end_height.min(settled_tip);
        let mut min_in_seg: Option<BlockHeight> = None;
        let mut max_in_seg: Option<BlockHeight> = None;
        for &h in retained_heights {
            if h >= desc.start_height && h <= seg_end {
                min_in_seg = Some(min_in_seg.map_or(h, |cur| cur.min(h)));
                max_in_seg = Some(max_in_seg.map_or(h, |cur| cur.max(h)));
            }
        }
        if let (Some(first), Some(last)) = (min_in_seg, max_in_seg) {
            for h in BlockHeightRange::inclusive(first, last) {
                expanded.push(h);
            }
        }
    }
    expanded.sort_unstable();
    expanded.dedup();
    expanded.into_iter().map(|h| i64::from(h.value())).collect()
}

async fn load_headers_map_for_heights(
    txn: &Transaction<'_>,
    schema: &str,
    heights_i64: &[i64],
) -> Result<HashMap<BlockHeight, BlockHeaderArtifact>, PostgresStoreError> {
    let hdr_sql =
        format!("SELECT height, header_bytes FROM {schema}.block_header WHERE height = ANY($1)");
    let hdr_rows = txn
        .query_typed(&hdr_sql, &[(&heights_i64, Type::INT8_ARRAY)])
        .await
        .map_err(|err| PostgresStoreError::sql("loading headers from block_header", &err))?;
    let mut hdrs = HashMap::with_capacity(hdr_rows.len());
    for row in hdr_rows {
        let h = BlockHeight::new(i64_to_u32(
            row.get(0),
            ArtifactFamily::BlockHeader,
            "height",
        )?);
        let raw: &[u8] = row.get(1);
        let _ = hdrs.insert(h, decode_block_header_bytes(raw)?);
    }
    Ok(hdrs)
}

async fn assemble_compact_blocks_up_to(
    shared: &Arc<PostgresCanonicalShared>,
    input: CompactBlockAssemblyInput,
) -> Result<Vec<CompactBlockArtifact>, PostgresStoreError> {
    let mut blocks = Vec::new();
    let settled_end = input.range.end.min(input.settled_tip);
    if input.range.start <= settled_end {
        for desc in &input.descriptors {
            let s = input.range.start.max(desc.start_height);
            let e = settled_end.min(desc.end_height);
            if s <= e {
                let sec = BlockHeightRange::inclusive(s, e);
                let decoded = read_settled_compact_blocks_section(
                    SegmentReadTarget {
                        cache: &shared.index_cache,
                        blob_store: shared.blob_store.as_ref(),
                        network: shared.network,
                        desc,
                    },
                    sec,
                )
                .await?;
                blocks.extend(decoded);
            }
        }
    }
    for (_, cb_bytes, _) in input.live_rows {
        let cb = decode_compact_block_artifact(&cb_bytes).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
        blocks.push(cb);
    }
    if input.order == HeightOrder::Descending {
        blocks.reverse();
    }
    if input.max_bytes < usize::MAX {
        let mut used = 0_usize;
        let mut kept = Vec::with_capacity(blocks.len());
        for cb in blocks {
            let approx = zinder_store::encode_compact_block_artifact(&cb).len();
            if !kept.is_empty() && used.saturating_add(approx) > input.max_bytes {
                break;
            }
            used = used.saturating_add(approx);
            kept.push(cb);
        }
        return Ok(kept);
    }
    Ok(blocks)
}

async fn stream_encoded_ascending(
    shared: &Arc<PostgresCanonicalShared>,
    plan: &EncodedStreamPlan<'_>,
    acc: &mut EncodedRangeAccumulator,
) -> Result<(), PostgresStoreError> {
    if !stream_settled_sections(shared, plan, plan.descriptors.iter(), acc).await? {
        return Ok(());
    }
    for (_, cb_bytes, proto_bytes) in plan.live_rows {
        if plan.cancel.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if !acc.push_live_tail_row(cb_bytes, proto_bytes)? {
            break;
        }
    }
    Ok(())
}

async fn stream_encoded_descending(
    shared: &Arc<PostgresCanonicalShared>,
    plan: &EncodedStreamPlan<'_>,
    acc: &mut EncodedRangeAccumulator,
) -> Result<(), PostgresStoreError> {
    for (_, cb_bytes, proto_bytes) in plan.live_rows.iter().rev() {
        if plan.cancel.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if !acc.push_live_tail_row(cb_bytes, proto_bytes)? {
            return Ok(());
        }
    }
    let _done = stream_settled_sections(shared, plan, plan.descriptors.iter().rev(), acc).await?;
    Ok(())
}

async fn stream_settled_sections<'a>(
    shared: &Arc<PostgresCanonicalShared>,
    plan: &EncodedStreamPlan<'a>,
    descriptors: impl Iterator<Item = &'a SettledSegmentDescriptor>,
    acc: &mut EncodedRangeAccumulator,
) -> Result<bool, PostgresStoreError> {
    let request = acc.request;
    let settled_end = request.range.end.min(plan.settled_tip);
    if request.range.start > settled_end {
        return Ok(true);
    }
    for desc in descriptors {
        if plan.cancel.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err(PostgresStoreError::Cancelled);
        }
        if acc.is_budget_spent() {
            return Ok(false);
        }
        let s = request.range.start.max(desc.start_height);
        let e = settled_end.min(desc.end_height);
        if s <= e {
            let sec = BlockHeightRange::inclusive(s, e);
            let complete = read_settled_encoded_section(
                SegmentReadTarget {
                    cache: &shared.index_cache,
                    blob_store: shared.blob_store.as_ref(),
                    network: shared.network,
                    desc,
                },
                sec,
                acc,
            )
            .await?;
            if !complete {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

async fn read_settled_facts_into_map(
    shared: &Arc<PostgresCanonicalShared>,
    descriptors: &[SettledSegmentDescriptor],
    headers_map: &HashMap<BlockHeight, BlockHeaderArtifact>,
    needed_heights: &[BlockHeight],
    out_map: &mut HashMap<BlockHeight, CanonicalBlockFacts>,
) -> Result<(), PostgresStoreError> {
    for desc in descriptors {
        let covered: Vec<BlockHeight> = needed_heights
            .iter()
            .copied()
            .filter(|&h| h >= desc.start_height && h <= desc.end_height)
            .collect();
        if covered.is_empty() {
            continue;
        }
        let sec = BlockHeightRange::inclusive(
            *covered.first().unwrap_or(&desc.start_height),
            *covered.last().unwrap_or(&desc.end_height),
        );
        let mut sec_headers = Vec::with_capacity(sec.into_iter().len());
        for h in sec {
            let hdr =
                headers_map
                    .get(&h)
                    .cloned()
                    .ok_or(PostgresStoreError::ArtifactUnavailable {
                        family: ArtifactFamily::BlockHeader,
                        height: h,
                    })?;
            sec_headers.push(hdr);
        }
        let decoded = read_settled_replay_facts_section(
            SegmentReadTarget {
                cache: &shared.index_cache,
                blob_store: shared.blob_store.as_ref(),
                network: shared.network,
                desc,
            },
            sec,
            sec_headers,
        )
        .await?;
        for fact in decoded {
            let _ = out_map.insert(fact.block_header.height, fact);
        }
    }
    Ok(())
}

struct ResolvedTxRow {
    location: TransactionLocation,
    block_header: Option<BlockHeaderArtifact>,
    live_raw_block: Option<Vec<u8>>,
    raw_offset: i64,
    raw_len: i64,
}

fn parse_tx_location_row(
    row: &tokio_postgres::Row,
) -> Result<TransactionLocation, PostgresStoreError> {
    let txid = TransactionId::from_bytes(slice_to_array32(
        row.get(0),
        ArtifactFamily::TransactionLocation,
        "transaction_id",
    )?);
    let h = BlockHeight::new(i64_to_u32(
        row.get(1),
        ArtifactFamily::TransactionLocation,
        "block_height",
    )?);
    let block_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(2),
        ArtifactFamily::TransactionLocation,
        "block_hash",
    )?);
    let tx_index_raw: i32 = row.get(3);
    let tx_index = u32::try_from(tx_index_raw).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionLocation, "negative tx_index")
    })?;
    let _is_coinbase: bool = row.get(4);
    let digest_opt = slice_to_opt_array32(
        row.get(5),
        ArtifactFamily::TransactionLocation,
        "serialized_digest",
    )?;
    Ok(TransactionLocation {
        transaction_id: txid,
        block_height: h,
        block_hash,
        tx_index_in_block: tx_index,
        serialized_bytes_sha256: digest_opt,
    })
}

fn parse_resolved_tx_row(row: &tokio_postgres::Row) -> Result<ResolvedTxRow, PostgresStoreError> {
    let txid = TransactionId::from_bytes(slice_to_array32(
        row.get(0),
        ArtifactFamily::TransactionLocation,
        "transaction_id",
    )?);
    let h = BlockHeight::new(i64_to_u32(
        row.get(1),
        ArtifactFamily::TransactionLocation,
        "block_height",
    )?);
    let block_hash = BlockHash::from_bytes(slice_to_array32(
        row.get(2),
        ArtifactFamily::TransactionLocation,
        "block_hash",
    )?);
    let tx_index_raw: i32 = row.get(3);
    let tx_index = u32::try_from(tx_index_raw).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionLocation, "negative tx_index")
    })?;
    let _is_coinbase: bool = row.get(4);
    let raw_offset: i64 = row.get(5);
    let raw_len: i64 = row.get(6);
    let digest_opt = slice_to_opt_array32(
        row.get(7),
        ArtifactFamily::TransactionLocation,
        "serialized_digest",
    )?;
    let hdr_opt: Option<&[u8]> = row.get(8);
    let block_header = hdr_opt.map(decode_block_header_bytes).transpose()?;
    let live_raw_block: Option<Vec<u8>> = row.get(9);
    Ok(ResolvedTxRow {
        location: TransactionLocation {
            transaction_id: txid,
            block_height: h,
            block_hash,
            tx_index_in_block: tx_index,
            serialized_bytes_sha256: digest_opt,
        },
        block_header,
        live_raw_block,
        raw_offset,
        raw_len,
    })
}

fn slice_live_tx(
    raw_block: &[u8],
    raw_offset: i64,
    raw_len: i64,
) -> Result<Vec<u8>, PostgresStoreError> {
    let start = usize::try_from(raw_offset).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, "negative raw_offset")
    })?;
    let len = usize::try_from(raw_len).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::TransactionBlob, "negative raw_len")
    })?;
    let end = start.checked_add(len).ok_or_else(|| {
        PostgresStoreError::corrupt(
            ArtifactFamily::TransactionBlob,
            "raw tx range overflows usize",
        )
    })?;
    raw_block
        .get(start..end)
        .map(<[u8]>::to_vec)
        .ok_or_else(|| {
            PostgresStoreError::corrupt(
                ArtifactFamily::TransactionBlob,
                "raw tx slice out of live_tail_block bounds",
            )
        })
}

fn parse_checkpoint_at(
    height: BlockHeight,
    row: &tokio_postgres::Row,
) -> Result<CommitmentTreeCheckpoint, PostgresStoreError> {
    let hash = BlockHash::from_bytes(slice_to_array32(
        row.get(1),
        ArtifactFamily::TreeState,
        "block_hash",
    )?);
    let time_secs = i64_to_u32(row.get(2), ArtifactFamily::TreeState, "block_time")?;
    let frontiers = decode_frontiers_bytes(row.get(3), ArtifactFamily::TreeState)?;
    Ok(CommitmentTreeCheckpoint::new(
        BlockId::new(height, hash),
        time_secs,
        frontiers,
    ))
}

fn parse_checkpoint_fields(
    height: BlockHeight,
    row: &tokio_postgres::Row,
) -> Result<CommitmentTreeCheckpoint, PostgresStoreError> {
    let hash = BlockHash::from_bytes(slice_to_array32(
        row.get(0),
        ArtifactFamily::TreeState,
        "block_hash",
    )?);
    let time_secs = i64_to_u32(row.get(1), ArtifactFamily::TreeState, "block_time")?;
    let frontiers = decode_frontiers_bytes(row.get(2), ArtifactFamily::TreeState)?;
    Ok(CommitmentTreeCheckpoint::new(
        BlockId::new(height, hash),
        time_secs,
        frontiers,
    ))
}

fn replay_compact_blocks_sync(
    seed: &CommitmentTreeCheckpoint,
    blocks: &[CompactBlockArtifact],
    activations: &NetworkUpgradeActivations,
    target_header: &BlockHeaderArtifact,
) -> Result<ServedTreeState, PostgresStoreError> {
    let mut acc = CommitmentTreeAccumulator::from_validated_frontiers(
        seed.block_id.height,
        &seed.frontiers,
        activations,
    )
    .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string()))?;
    let mut expected_prev = seed.block_id.hash;
    for cb in blocks {
        if cb.previous_block_hash() != expected_prev {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::TreeState,
                format!(
                    "replayed compact block {} does not link to previous block",
                    cb.height().value()
                ),
            ));
        }
        let mut sapling = Vec::new();
        let mut orchard = Vec::new();
        let mut ironwood = Vec::new();
        for tx in cb.transactions() {
            sapling.extend(tx.data.sapling_outputs.iter().map(|out| out.commitment));
            orchard.extend(tx.data.orchard_actions.iter().map(|act| act.commitment));
            ironwood.extend(tx.data.ironwood_actions.iter().map(|act| act.commitment));
        }
        acc.append_block_commitments(cb.height(), &sapling, &orchard, &ironwood)
            .map_err(|err| {
                PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string())
            })?;
        expected_prev = cb.block_hash();
    }
    if expected_prev != target_header.block_hash {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::TreeState,
            format!(
                "replayed compact blocks did not reach target block {} ({:?})",
                target_header.height.value(),
                target_header.block_hash
            ),
        ));
    }
    let frontiers = acc
        .cross_checked_frontiers()
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string()))?;
    let tip_time = u32::try_from(target_header.block_time).map_err(|_| {
        PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            "target header block_time exceeds u32",
        )
    })?;
    ServedTreeState::from_stored_final_states(
        BlockId::new(target_header.height, target_header.block_hash),
        tip_time,
        frontiers.sapling().map(|f| f.final_state_bytes().to_vec()),
        frontiers.orchard().map(|f| f.final_state_bytes().to_vec()),
        frontiers.ironwood().map(|f| f.final_state_bytes().to_vec()),
    )
    .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::TreeState, err.to_string()))
}
