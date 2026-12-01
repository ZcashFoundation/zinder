//! Pooler-safe concurrent PostgreSQL readers and fresh-connection end-to-end
//! oracle validation using positioned segment blob reads and Zinder segment codecs.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::Instant;

use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, IsolationLevel, Transaction};
use zinder_core::wire::{decode_internal_block_hash, decode_zinder_native_chain_name};
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
    CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceDigestVersion, CompactBlockArtifact, Network,
    decode_canonical_block_replay,
};
use zinder_store::{
    ByteRange, CURRENT_ARTIFACT_SCHEMA_VERSION, HeightOrder, RawBlockCodec, RawBlockRowIndexSlice,
    RawBlockSegmentHeader, RawBlockSegmentIdentity, SettledRawBlockSegmentIndex,
    SettledShieldedSegmentIndex, SettledSupplementSegmentIndex, ShieldedFetchedSlab,
    ShieldedIndexSlice, ShieldedProjectionSelection, ShieldedSegmentHeader,
    ShieldedSegmentIdentity, SupplementRowIndexSlice, SupplementSegmentHeader,
    SupplementSegmentIdentity, decode_compact_block_artifact, reconstruct_canonical_block_facts,
    reconstruct_compact_block_artifact,
};

use crate::error::BenchError;

use super::database::{
    candidate_error, close_postgres, connect_postgres, i32_to_u32, i64_to_u32, i64_to_u64,
    postgres_error, slice_to_32_bytes, u32_to_i32, u32_to_i64,
};
use super::schema::{
    POSTGRES_SEGMENTED_CONTRACT_IDENTITY, POSTGRES_SEGMENTED_SCHEMA_VERSION,
    WALLET_ADDRESS_TX_CHUNK_ENTRIES, WALLET_PACKED_ENTRY_BYTES, validate_schema_name,
};
use super::segment_blob_store::{SegmentBlobKey, SegmentBlobStore};
use super::wallet_tables::decode_address_history;

pub(super) const SEGMENT_HEADER_LEN: usize = 128;
/// Catalog columns [`parse_segment_descriptor`] reads, in order.
pub(super) const SEGMENT_DESCRIPTOR_COLUMNS: &str = "start_height, end_height, artifact_schema_version, segment_sha256, index_sha256, segment_byte_len, content_sha256";
const READER_RANGE_WINDOW_BLOCKS: u32 = 16;

/// Pooler topology declared for concurrent reader connections.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReaderConnectionMode {
    /// Readers connect directly to PostgreSQL without an external transaction pooler.
    #[default]
    Direct,
    /// Readers connect through a transaction-mode pooler such as `PgBouncer` (`pool_mode=transaction`).
    PgbouncerTransaction,
}

impl ReaderConnectionMode {
    /// Stable lowercase identifier stamped into benchmark reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::PgbouncerTransaction => "pgbouncer-transaction",
        }
    }
}

/// Configuration shared by concurrent reader workers.
#[derive(Clone)]
pub struct ConcurrentReaderPoolConfig {
    /// `PostgreSQL` or `PgBouncer` connection string used exclusively for reads.
    pub database_url: String,
    /// Validated schema name holding benchmark tables.
    pub schema_name: String,
    /// Number of concurrent reader tasks to spawn.
    pub reader_count: u32,
    /// Expected chain network name matching `{schema}.schema_meta`.
    pub network: Network,
    /// Declared connection mode for observability.
    pub connection_mode: ReaderConnectionMode,
    /// Maximum allowed rows in `{schema}.canonical_live_tail` checked on each snapshot.
    pub live_tail_max_blocks: u32,
    /// Store holding the settled segment blobs the catalog pins.
    pub segment_blob_store: Arc<dyn SegmentBlobStore>,
}

#[derive(Clone)]
struct ReaderLoopParams {
    schema_name: String,
    network: Network,
    worker_index: u32,
    live_tail_max_blocks: u32,
    segment_blob_store: Arc<dyn SegmentBlobStore>,
}

/// Streaming throughput and activity metrics observed by one reader worker.
#[derive(Clone, Debug, Default)]
pub struct ReaderWorkerThroughput {
    /// Zero-based reader worker ordinal.
    pub worker_index: u32,
    /// Completed read-only transactions.
    pub completed_transactions: u64,
    /// Verified settled compact-block range decodes.
    pub settled_range_reads: u64,
    /// Total compact blocks decoded across settled segments and live tail.
    pub blocks_decoded: u64,
    /// Total payload bytes read from segment blobs and the live tail.
    pub bytes_fetched: u64,
    /// Active wall-clock time spent reading by this worker.
    pub elapsed_seconds: f64,
    /// Mean blocks per second streamed by this individual reader.
    pub blocks_per_second: f64,
    /// Mean payload bytes per second streamed by this individual reader.
    pub bytes_per_second: f64,
    /// Individual transaction latencies collected by this worker.
    pub tx_latencies_ms: Vec<f64>,
}

/// Aggregated concurrent reader execution metrics collected across all workers.
#[derive(Clone, Debug, Default)]
pub struct ConcurrentReaderSummary {
    /// Reader workers that completed readiness warm-up before the writer started.
    pub ready_workers: u32,
    /// Reader workers that completed at least one iteration overlapping the active writer phase.
    pub overlapping_workers: u32,
    /// Total read-only transactions completed cleanly during the active writer phase.
    pub completed_transactions: u64,
    /// Settled shielded range decodes served by positioned segment blob reads.
    pub settled_range_reads: u64,
    /// Individual compact blocks decoded across settled and live-tail reads.
    pub blocks_decoded: u64,
    /// Exact payload bytes read from segment blobs and live-tail queries.
    pub bytes_fetched: u64,
    /// Per-reader mean streaming throughput in blocks/sec.
    pub per_reader_blocks_per_second_mean: f64,
    /// Per-reader mean streaming throughput in bytes/sec.
    pub per_reader_bytes_per_second_mean: f64,
    /// Aggregate blocks/sec across concurrent readers during contended window.
    pub aggregate_blocks_per_second: f64,
    /// Aggregate bytes/sec across concurrent readers during contended window.
    pub aggregate_bytes_per_second: f64,
    /// Per-transaction latencies in milliseconds across all workers.
    pub tx_latencies_ms: Vec<f64>,
    /// Individual worker summaries.
    pub per_reader_stats: Vec<ReaderWorkerThroughput>,
}

/// Expected persisted counts and digests checked by `validate_persisted_state_read_only`.
pub struct ValidationExpectations {
    /// Schema name to inspect.
    pub schema_name: String,
    /// Expected Zcash network.
    pub network: Network,
    /// Expected full-block retention flag (`ZSBLKB01` presence).
    pub full_blocks: bool,
    /// Expected maximum settled segment byte cap.
    pub max_segment_bytes: u64,
    /// Expected live-tail upper bound in blocks.
    pub live_tail_max_blocks: u32,
    /// Expected first committed block height.
    pub expected_first_height: BlockHeight,
    /// Expected highest committed block height.
    pub expected_tip_height: BlockHeight,
    /// Expected highest committed block hash.
    pub expected_tip_hash: BlockHash,
    /// Expected canonical sequence digest hex over all blocks.
    pub expected_sequence_digest_hex: String,
    /// Expected row count in `{schema}.transaction_location`.
    pub expected_transaction_location_rows: u64,
    /// Expected row count in `{schema}.block_header`, which also serves hash lookups.
    pub expected_block_header_rows: u64,
    /// Expected row count in `{schema}.tree_state_checkpoint`.
    pub expected_tree_state_checkpoint_rows: u64,
    /// Expected row count in `{schema}.subtree_root`.
    pub expected_subtree_root_rows: u64,
    /// Expected row count in `{schema}.wallet_unspent_output`.
    pub expected_unspent_outputs: u64,
    /// Expected spend entries packed in `{schema}.wallet_tx_spends`.
    pub expected_spent_outputs: u64,
    /// Expected address-history entries across chunks and the live tail.
    pub expected_address_tx_entries: u64,
}

/// Validated metadata and block counts observed on a fresh connection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistedValidationSummary {
    /// Confirmed canonical sequence digest hex matching `schema_meta`.
    pub observed_sequence_digest_hex: String,
    /// Number of settled blocks reconstructed from `ZSHRNG02` + `ZSTSUP01`.
    pub settled_blocks_verified: u64,
    /// Number of live-tail blocks verified from `canonical_live_tail`.
    pub live_tail_blocks_verified: u64,
    /// Number of settled raw blocks verified from `ZSBLKB01`.
    pub raw_blocks_verified: u64,
}

pub(super) struct SegmentCatalogRow {
    pub(super) start_height: BlockHeight,
    pub(super) end_height: BlockHeight,
    pub(super) artifact_schema_version: u16,
    pub(super) segment_sha256: [u8; 32],
    pub(super) index_sha256: [u8; 32],
    pub(super) content_sha256: SegmentBlobKey,
    pub(super) segment_byte_len: u64,
}

impl SegmentCatalogRow {
    pub(super) fn load_descriptor(
        self,
        store: &dyn SegmentBlobStore,
    ) -> Result<SegmentRowDescriptor, BenchError> {
        let header_slice = store.read_range(
            self.content_sha256,
            self.segment_byte_len,
            0,
            SEGMENT_HEADER_LEN,
        )?;
        let header_bytes: [u8; SEGMENT_HEADER_LEN] =
            header_slice.as_slice().try_into().map_err(|_| {
                candidate_error(format!(
                    "segment header must be {SEGMENT_HEADER_LEN} bytes, found {}",
                    header_slice.len()
                ))
            })?;
        Ok(SegmentRowDescriptor {
            start_height: self.start_height,
            end_height: self.end_height,
            artifact_schema_version: self.artifact_schema_version,
            segment_sha256: self.segment_sha256,
            index_sha256: self.index_sha256,
            content_sha256: self.content_sha256,
            segment_byte_len: self.segment_byte_len,
            header_bytes,
        })
    }
}

pub(super) struct SegmentRowDescriptor {
    pub(super) start_height: BlockHeight,
    pub(super) end_height: BlockHeight,
    pub(super) artifact_schema_version: u16,
    pub(super) segment_sha256: [u8; 32],
    pub(super) index_sha256: [u8; 32],
    pub(super) content_sha256: SegmentBlobKey,
    pub(super) segment_byte_len: u64,
    pub(super) header_bytes: [u8; SEGMENT_HEADER_LEN],
}

struct ValidationCursor {
    sequence_builder: CanonicalBlockFactsSequenceDigestBuilder,
    prior_hash: Option<BlockHash>,
}

const PHASE_WARMING_UP: u8 = 0;
const PHASE_WRITER_ACTIVE: u8 = 1;
const PHASE_STOPPING: u8 = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerGateSignal {
    Standby,
    Active,
    Stop,
}

struct WriterPhaseWindow {
    epoch: Instant,
    phase: AtomicU8,
    writer_started_nanos: AtomicU64,
    writer_finished_nanos: AtomicU64,
}

impl WriterPhaseWindow {
    fn new() -> Self {
        Self {
            epoch: Instant::now(),
            phase: AtomicU8::new(PHASE_WARMING_UP),
            writer_started_nanos: AtomicU64::new(u64::MAX),
            writer_finished_nanos: AtomicU64::new(u64::MAX),
        }
    }

    fn elapsed_nanos(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX - 1)
    }

    fn begin_writer_phase(&self) {
        let now_ns = self.elapsed_nanos();
        let _ = self.writer_started_nanos.compare_exchange(
            u64::MAX,
            now_ns,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.phase.store(PHASE_WRITER_ACTIVE, Ordering::Release);
    }

    fn finish_writer_phase(&self) {
        let now_ns = self.elapsed_nanos();
        let _ = self.writer_finished_nanos.compare_exchange(
            u64::MAX,
            now_ns,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.phase.store(PHASE_STOPPING, Ordering::Release);
    }

    fn is_stopping(&self) -> bool {
        self.phase.load(Ordering::Acquire) == PHASE_STOPPING
    }

    fn window_bounds(&self) -> Option<(u64, u64)> {
        let start_ns = self.writer_started_nanos.load(Ordering::Acquire);
        let end_ns = self.writer_finished_nanos.load(Ordering::Acquire);
        if start_ns == u64::MAX || end_ns == u64::MAX || end_ns < start_ns {
            None
        } else {
            Some((start_ns, end_ns))
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ObservedReaderIteration {
    start_ns: u64,
    end_ns: u64,
    latency_ms: f64,
    settled_reads: u64,
    blocks_decoded: u64,
    bytes_fetched: u64,
}

struct RawWorkerOutput {
    worker_index: u32,
    iterations: Vec<ObservedReaderIteration>,
}

struct WorkerHandshake {
    window: Arc<WriterPhaseWindow>,
    ready_tx: oneshot::Sender<()>,
    active_tx: oneshot::Sender<()>,
    gate_rx: watch::Receiver<WorkerGateSignal>,
}

/// Active reader pool handle stopped cooperatively at the end of contended tip-follow.
pub struct RunningReaderPool {
    window: Arc<WriterPhaseWindow>,
    gate_tx: watch::Sender<WorkerGateSignal>,
    active_rxs: Option<Vec<oneshot::Receiver<()>>>,
    ready_workers: u32,
    workers: Vec<JoinHandle<Result<RawWorkerOutput, BenchError>>>,
}

impl RunningReaderPool {
    /// Releases all warmed-up reader workers into the active contended loop and
    /// awaits confirmation that every worker has entered its first active iteration.
    pub async fn begin_writer_phase(&mut self) -> Result<(), BenchError> {
        self.window.begin_writer_phase();
        let _ = self.gate_tx.send(WorkerGateSignal::Active);
        if let Some(receivers) = self.active_rxs.take() {
            for rx in receivers {
                if rx.await.is_err() {
                    self.window.finish_writer_phase();
                    let _ = self.gate_tx.send(WorkerGateSignal::Stop);
                    return Err(candidate_error(
                        "concurrent reader worker terminated before entering contended workload",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Signals all concurrent reader tasks to stop and aggregates only iterations
    /// overlapping the active writer phase.
    pub async fn stop_and_collect(self) -> Result<ConcurrentReaderSummary, BenchError> {
        self.window.finish_writer_phase();
        let _ = self.gate_tx.send(WorkerGateSignal::Stop);
        let mut raw_outputs = Vec::with_capacity(self.workers.len());
        for worker in self.workers {
            let output = worker.await.map_err(|join_err| {
                candidate_error(format!("concurrent reader worker panicked: {join_err}"))
            })??;
            raw_outputs.push(output);
        }
        Ok(aggregate_overlapping_outputs(
            self.ready_workers,
            self.window.window_bounds(),
            raw_outputs,
        ))
    }
}

fn aggregate_overlapping_outputs(
    ready_workers: u32,
    window_bounds: Option<(u64, u64)>,
    raw_outputs: Vec<RawWorkerOutput>,
) -> ConcurrentReaderSummary {
    let mut combined = ConcurrentReaderSummary {
        ready_workers,
        ..ConcurrentReaderSummary::default()
    };
    let Some((writer_start_ns, writer_end_ns)) = window_bounds else {
        return combined;
    };
    let mut global_min_start: Option<u64> = None;
    let mut global_max_end: Option<u64> = None;

    for raw in raw_outputs {
        let mut worker_min_start: Option<u64> = None;
        let mut worker_max_end: Option<u64> = None;
        let mut stats = ReaderWorkerThroughput {
            worker_index: raw.worker_index,
            ..ReaderWorkerThroughput::default()
        };
        for iter in raw.iterations {
            if iter.end_ns < writer_start_ns || iter.start_ns > writer_end_ns {
                continue;
            }
            worker_min_start =
                Some(worker_min_start.map_or(iter.start_ns, |s| s.min(iter.start_ns)));
            worker_max_end = Some(worker_max_end.map_or(iter.end_ns, |e| e.max(iter.end_ns)));
            stats.completed_transactions = stats.completed_transactions.saturating_add(1);
            stats.settled_range_reads =
                stats.settled_range_reads.saturating_add(iter.settled_reads);
            stats.blocks_decoded = stats.blocks_decoded.saturating_add(iter.blocks_decoded);
            stats.bytes_fetched = stats.bytes_fetched.saturating_add(iter.bytes_fetched);
            stats.tx_latencies_ms.push(iter.latency_ms);
        }
        if stats.completed_transactions > 0 {
            combined.overlapping_workers = combined.overlapping_workers.saturating_add(1);
            let eff_start = worker_min_start.map_or(writer_start_ns, |s| s.min(writer_start_ns));
            let eff_end = worker_max_end.map_or(writer_end_ns, |e| e.max(writer_end_ns));
            global_min_start = Some(global_min_start.map_or(eff_start, |s| s.min(eff_start)));
            global_max_end = Some(global_max_end.map_or(eff_end, |e| e.max(eff_end)));
            let elapsed_secs = nanos_span_seconds(eff_start, eff_end);
            stats.elapsed_seconds = elapsed_secs;
            stats.blocks_per_second = u64_to_f64_lossy(stats.blocks_decoded) / elapsed_secs;
            stats.bytes_per_second = u64_to_f64_lossy(stats.bytes_fetched) / elapsed_secs;
        }
        combined.completed_transactions = combined
            .completed_transactions
            .saturating_add(stats.completed_transactions);
        combined.settled_range_reads = combined
            .settled_range_reads
            .saturating_add(stats.settled_range_reads);
        combined.blocks_decoded = combined.blocks_decoded.saturating_add(stats.blocks_decoded);
        combined.bytes_fetched = combined.bytes_fetched.saturating_add(stats.bytes_fetched);
        combined
            .tx_latencies_ms
            .extend(stats.tx_latencies_ms.iter().copied());
        combined.per_reader_stats.push(stats);
    }

    finalize_aggregate_rates(
        &mut combined,
        (writer_start_ns, writer_end_ns),
        global_min_start,
        global_max_end,
    );
    combined
}

fn finalize_aggregate_rates(
    combined: &mut ConcurrentReaderSummary,
    writer_bounds: (u64, u64),
    global_min_start: Option<u64>,
    global_max_end: Option<u64>,
) {
    if !combined.per_reader_stats.is_empty() {
        let count = f64::from(u32::try_from(combined.per_reader_stats.len()).unwrap_or(1));
        let blocks_rate_sum: f64 = combined
            .per_reader_stats
            .iter()
            .map(|w| w.blocks_per_second)
            .sum();
        let bytes_rate_sum: f64 = combined
            .per_reader_stats
            .iter()
            .map(|w| w.bytes_per_second)
            .sum();
        combined.per_reader_blocks_per_second_mean = blocks_rate_sum / count;
        combined.per_reader_bytes_per_second_mean = bytes_rate_sum / count;
    }
    let agg_start = global_min_start.map_or(writer_bounds.0, |s| s.min(writer_bounds.0));
    let agg_end = global_max_end.map_or(writer_bounds.1, |e| e.max(writer_bounds.1));
    let agg_secs = nanos_span_seconds(agg_start, agg_end);
    combined.aggregate_blocks_per_second = u64_to_f64_lossy(combined.blocks_decoded) / agg_secs;
    combined.aggregate_bytes_per_second = u64_to_f64_lossy(combined.bytes_fetched) / agg_secs;
}

fn nanos_span_seconds(start_ns: u64, end_ns: u64) -> f64 {
    let span_ns = end_ns.saturating_sub(start_ns);
    (u64_to_f64_lossy(span_ns) / 1_000_000_000.0).max(1e-6)
}

/// Spawns `config.reader_count` independent read-only workers targeting `config.database_url`,
/// awaiting warm-up readiness from all workers before returning.
///
/// Readers use transaction-local `REPEATABLE READ READ ONLY` blocks, execute zero
/// session-pinned SQL commands (`SET`, advisory locks, temp tables, `LISTEN`),
/// and stream/decode blocks from the segment blobs `canonical_settled_segment`
/// pins and from `canonical_live_tail`.
pub async fn spawn_concurrent_readers(
    config: ConcurrentReaderPoolConfig,
) -> Result<RunningReaderPool, BenchError> {
    validate_schema_name(&config.schema_name)?;
    let window = Arc::new(WriterPhaseWindow::new());
    let (gate_tx, gate_rx) = watch::channel(WorkerGateSignal::Standby);
    let cap = usize::try_from(config.reader_count).unwrap_or(0);
    let mut workers = Vec::with_capacity(cap);
    let mut ready_rxs = Vec::with_capacity(cap);
    let mut active_rxs = Vec::with_capacity(cap);

    for worker_index in 0..config.reader_count {
        let mut connection =
            match connect_postgres(&config.database_url, "connecting concurrent reader").await {
                Ok(conn) => conn,
                Err(err) => {
                    shutdown_spawned_workers(&window, &gate_tx, workers).await;
                    return Err(err);
                }
            };
        let (ready_tx, ready_rx) = oneshot::channel();
        let (active_tx, active_rx) = oneshot::channel();
        let handshake = WorkerHandshake {
            window: Arc::clone(&window),
            ready_tx,
            active_tx,
            gate_rx: gate_rx.clone(),
        };
        let loop_params = ReaderLoopParams {
            schema_name: config.schema_name.clone(),
            network: config.network,
            worker_index,
            live_tail_max_blocks: config.live_tail_max_blocks,
            segment_blob_store: Arc::clone(&config.segment_blob_store),
        };
        let handle = tokio::spawn(async move {
            let outcome = run_handshake_worker_loop(
                worker_index,
                handshake,
                PostgresReaderDriver {
                    client: &mut connection.client,
                    params: &loop_params,
                },
            )
            .await;
            let close_outcome = close_postgres(connection).await;
            let summary = outcome?;
            close_outcome?;
            Ok(summary)
        });
        workers.push(handle);
        ready_rxs.push(ready_rx);
        active_rxs.push(active_rx);
    }

    for ready_rx in ready_rxs {
        if ready_rx.await.is_err() {
            return Err(collect_early_worker_error(&window, &gate_tx, workers).await);
        }
    }

    Ok(RunningReaderPool {
        window,
        gate_tx,
        active_rxs: Some(active_rxs),
        ready_workers: config.reader_count,
        workers,
    })
}

async fn shutdown_spawned_workers(
    window: &WriterPhaseWindow,
    gate_tx: &watch::Sender<WorkerGateSignal>,
    workers: Vec<JoinHandle<Result<RawWorkerOutput, BenchError>>>,
) {
    window.finish_writer_phase();
    let _ = gate_tx.send(WorkerGateSignal::Stop);
    for worker in workers {
        let _ = worker.await;
    }
}

async fn collect_early_worker_error(
    window: &WriterPhaseWindow,
    gate_tx: &watch::Sender<WorkerGateSignal>,
    workers: Vec<JoinHandle<Result<RawWorkerOutput, BenchError>>>,
) -> BenchError {
    window.finish_writer_phase();
    let _ = gate_tx.send(WorkerGateSignal::Stop);
    for worker in workers {
        match worker.await {
            Ok(Err(err)) => return err,
            Ok(Ok(_)) => {}
            Err(join_err) => {
                return candidate_error(format!("concurrent reader worker panicked: {join_err}"));
            }
        }
    }
    candidate_error("concurrent reader worker failed readiness handshake")
}

trait ReaderIterationDriver {
    fn execute_iteration(
        &mut self,
        iteration: u64,
    ) -> impl Future<Output = Result<IterationStats, BenchError>> + Send;
}

struct PostgresReaderDriver<'a> {
    client: &'a mut Client,
    params: &'a ReaderLoopParams,
}

impl ReaderIterationDriver for PostgresReaderDriver<'_> {
    fn execute_iteration(
        &mut self,
        iteration: u64,
    ) -> impl Future<Output = Result<IterationStats, BenchError>> + Send {
        execute_reader_iteration(self.client, self.params, iteration)
    }
}

impl<F, Fut> ReaderIterationDriver for F
where
    F: FnMut(u64) -> Fut + Send,
    Fut: Future<Output = Result<IterationStats, BenchError>> + Send,
{
    fn execute_iteration(
        &mut self,
        iteration: u64,
    ) -> impl Future<Output = Result<IterationStats, BenchError>> + Send {
        self(iteration)
    }
}

async fn run_handshake_worker_loop(
    worker_index: u32,
    handshake: WorkerHandshake,
    mut driver: impl ReaderIterationDriver,
) -> Result<RawWorkerOutput, BenchError> {
    let _warmup = driver.execute_iteration(0).await?;
    let _ = handshake.ready_tx.send(());

    let mut gate_rx = handshake.gate_rx;
    let gate = gate_rx
        .wait_for(|sig| *sig != WorkerGateSignal::Standby)
        .await
        .map_or(WorkerGateSignal::Stop, |guard| *guard);
    if gate == WorkerGateSignal::Stop || handshake.window.is_stopping() {
        let _ = handshake.active_tx.send(());
        return Ok(RawWorkerOutput {
            worker_index,
            iterations: Vec::new(),
        });
    }

    let mut active_tx = Some(handshake.active_tx);
    let mut iterations = Vec::new();
    let mut iteration = 1_u64;

    loop {
        if handshake.window.is_stopping() {
            drop(active_tx.take());
            break;
        }
        let iter_started = Instant::now();
        let start_ns = handshake.window.elapsed_nanos();
        if let Some(tx) = active_tx.take() {
            let _ = tx.send(());
        }
        let iter_stats = driver.execute_iteration(iteration).await?;
        let end_ns = handshake.window.elapsed_nanos();
        iterations.push(ObservedReaderIteration {
            start_ns,
            end_ns,
            latency_ms: iter_started.elapsed().as_secs_f64() * 1000.0,
            settled_reads: iter_stats.settled_reads,
            blocks_decoded: iter_stats.blocks_decoded,
            bytes_fetched: iter_stats.bytes_fetched,
        });
        iteration = iteration.saturating_add(1);
        if handshake.window.is_stopping() {
            break;
        }
        tokio::task::yield_now().await;
    }

    Ok(RawWorkerOutput {
        worker_index,
        iterations,
    })
}

struct IterationStats {
    settled_reads: u64,
    blocks_decoded: u64,
    bytes_fetched: u64,
}

async fn execute_reader_iteration(
    client: &mut Client,
    params: &ReaderLoopParams,
    iteration: u64,
) -> Result<IterationStats, BenchError> {
    let schema = &params.schema_name;
    let txn = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(|err| postgres_error("starting read-only reader transaction", &err))?;

    let meta_row = txn
        .query_typed_one(
            &format!(
                "SELECT settled_tip_height, canonical_tip_height FROM {schema}.schema_meta WHERE singleton"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading schema_meta in reader", &err))?;
    let settled_tip: Option<i64> = meta_row.get(0);
    let canonical_tip: i64 = meta_row.get(1);
    if let Some(st) = settled_tip
        && canonical_tip < st
    {
        return Err(candidate_error(
            "reader observed canonical_tip_height < settled_tip_height",
        ));
    }

    let mut stats = IterationStats {
        settled_reads: 0,
        blocks_decoded: 0,
        bytes_fetched: 0,
    };

    let seg_count: i64 = txn
        .query_typed_one(
            &format!(
                "SELECT COUNT(*)::BIGINT FROM {schema}.canonical_settled_segment WHERE segment_kind = 'shielded'"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("counting shielded segments in reader", &err))?
        .get(0);
    if seg_count > 0 {
        let modulo = u64::try_from(seg_count).unwrap_or(1).max(1);
        let row_offset =
            i64::try_from((iteration + u64::from(params.worker_index)) % modulo).unwrap_or(0);
        let (blocks, fetched) = read_one_shielded_range_slice(&txn, params, row_offset).await?;
        stats.settled_reads = 1;
        stats.blocks_decoded = stats.blocks_decoded.saturating_add(blocks);
        stats.bytes_fetched = stats.bytes_fetched.saturating_add(fetched);
    }

    read_live_tail_and_index_probes(&txn, schema, params.live_tail_max_blocks, &mut stats).await?;
    probe_wallet_tables(&txn, schema).await?;

    txn.commit()
        .await
        .map_err(|err| postgres_error("committing read-only reader transaction", &err))?;
    Ok(stats)
}

async fn read_live_tail_and_index_probes(
    txn: &Transaction<'_>,
    schema: &str,
    live_tail_max_blocks: u32,
    stats: &mut IterationStats,
) -> Result<(), BenchError> {
    let tail_count = i64_to_u64(
        txn.query_typed_one(
            &format!("SELECT COUNT(*)::BIGINT FROM {schema}.canonical_live_tail"),
            &[],
        )
        .await
        .map_err(|err| postgres_error("counting canonical_live_tail in reader", &err))?
        .get(0),
        "reader.canonical_live_tail_count",
    )?;
    if tail_count > u64::from(live_tail_max_blocks) {
        return Err(candidate_error(format!(
            "reader observed canonical_live_tail ({tail_count} rows) exceeding live_tail_max_blocks ({live_tail_max_blocks})"
        )));
    }

    let tail_rows = txn
        .query_typed(
            &format!(
                "SELECT compact_block_bytes FROM {schema}.canonical_live_tail ORDER BY height DESC LIMIT 8"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading canonical_live_tail in reader", &err))?;
    for row in tail_rows {
        let cb_bytes: &[u8] = row.get(0);
        let _decoded = decode_compact_block_artifact(cb_bytes)
            .map_err(|err| candidate_error(format!("reader live-tail decode failed: {err}")))?;
        stats.blocks_decoded = stats.blocks_decoded.saturating_add(1);
        stats.bytes_fetched = stats
            .bytes_fetched
            .saturating_add(u64::try_from(cb_bytes.len()).unwrap_or(0));
    }

    // A block-hash lookup goes through `block_header`'s unique hash index.
    let _hash_probe = txn
        .query_typed_opt(
            &format!(
                "SELECT height FROM {schema}.block_header
                 WHERE block_hash = (SELECT block_hash FROM {schema}.block_header ORDER BY height DESC LIMIT 1)"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("probing block_header by hash in reader", &err))?;
    let _tx_probe = txn
        .query_typed_opt(
            &format!("SELECT block_height FROM {schema}.transaction_location LIMIT 1"),
            &[],
        )
        .await
        .map_err(|err| postgres_error("probing transaction_location in reader", &err))?;
    Ok(())
}

/// Reads one address's balance, its newest settled history chunk, and its
/// live history, the shape of an address query.
async fn probe_wallet_tables(txn: &Transaction<'_>, schema: &str) -> Result<(), BenchError> {
    let Some(balance) = txn
        .query_typed_opt(
            &format!(
                "SELECT address_key, SUM(value_zat)::BIGINT FROM {schema}.wallet_unspent_output GROUP BY address_key LIMIT 1"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("probing wallet_unspent_output in reader", &err))?
    else {
        return Ok(());
    };
    let address_key: &[u8] = balance.get(0);
    let newest_chunk = txn
        .query_typed_opt(
            &format!(
                "SELECT entries FROM {schema}.wallet_address_tx_chunk WHERE address_key = $1
                 ORDER BY first_height DESC, first_tx_index DESC LIMIT 1"
            ),
            &[(&address_key, Type::BYTEA)],
        )
        .await
        .map_err(|err| postgres_error("probing wallet_address_tx_chunk in reader", &err))?;
    if let Some(chunk) = newest_chunk {
        let _history = decode_address_history(chunk.get(0))?;
    }
    let _live_history = txn
        .query_typed(
            &format!(
                "SELECT height, tx_index, txid FROM {schema}.wallet_live_address_tx
                 WHERE address_key = $1 ORDER BY height, tx_index"
            ),
            &[(&address_key, Type::BYTEA)],
        )
        .await
        .map_err(|err| postgres_error("probing wallet_live_address_tx in reader", &err))?;
    Ok(())
}

async fn read_one_shielded_range_slice(
    txn: &Transaction<'_>,
    params: &ReaderLoopParams,
    row_offset: i64,
) -> Result<(u64, u64), BenchError> {
    let schema = params.schema_name.as_str();
    let store = params.segment_blob_store.as_ref();
    let desc = fetch_shielded_descriptor_by_offset(txn, schema, store, row_offset).await?;
    let end_hash = fetch_block_hash_by_height_txn(txn, schema, desc.end_height).await?;
    let expected = ShieldedSegmentIdentity {
        network: params.network,
        artifact_schema_version: desc.artifact_schema_version,
        start_height: desc.start_height,
        end_block: BlockId::new(desc.end_height, end_hash),
        sha256: desc.segment_sha256,
        index_sha256: desc.index_sha256,
        fs_verity_sha256: None,
    };

    let header =
        ShieldedSegmentHeader::decode(&desc.header_bytes, &expected, desc.segment_byte_len)
            .map_err(|err| candidate_error(format!("shielded segment header decode: {err}")))?;
    let idx_range = header
        .index_and_trailer_range()
        .map_err(|err| candidate_error(format!("shielded index range: {err}")))?;
    let idx_bytes = read_segment_slice(store, &desc, idx_range)?;
    let fetched_bytes = u64::try_from(desc.header_bytes.len() + idx_bytes.len()).unwrap_or(0);

    let index = SettledShieldedSegmentIndex::decode_index(
        &desc.header_bytes,
        &idx_bytes,
        &expected,
        desc.segment_byte_len,
        false,
    )
    .map_err(|err| candidate_error(format!("shielded index decode: {err}")))?;

    let span_end = desc
        .start_height
        .value()
        .saturating_add(READER_RANGE_WINDOW_BLOCKS - 1)
        .min(desc.end_height.value());
    let plan = index
        .plan_block_range(
            BlockHeightRange::inclusive(desc.start_height, BlockHeight::new(span_end)),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
        )
        .map_err(|err| candidate_error(format!("shielded range plan: {err}")))?;

    let (payloads, extra_bytes) = decode_shielded_plan_steps(store, &desc, &index, &plan)?;
    let decoded = u64::try_from(payloads.len()).unwrap_or(0);
    Ok((decoded, fetched_bytes.saturating_add(extra_bytes)))
}

/// Verifies and decodes every slab of `plan` from the segment blob, and
/// returns the block payloads with the bytes read for them.
fn decode_shielded_plan_steps(
    store: &dyn SegmentBlobStore,
    desc: &SegmentRowDescriptor,
    index: &SettledShieldedSegmentIndex,
    plan: &zinder_store::ShieldedRangePlan,
) -> Result<(Vec<Vec<u8>>, u64), BenchError> {
    let mut fetched_bytes = 0_u64;
    let verified_buf = match plan.needed_index_byte_range() {
        Some(range) => {
            let slice = read_segment_slice(store, desc, range)?;
            fetched_bytes = fetched_bytes.saturating_add(u64::try_from(slice.len()).unwrap_or(0));
            Some((range.offset, slice))
        }
        None => None,
    };
    let verified_view = match verified_buf.as_ref() {
        Some((off, bytes)) => Some(
            index
                .authenticate_index_slice(ShieldedIndexSlice::new(*off, bytes))
                .map_err(|err| candidate_error(format!("shielded index slice auth: {err}")))?,
        ),
        None => None,
    };

    let mut payloads = Vec::with_capacity(plan.block_count());
    for step in plan.steps() {
        let slab_bytes = match step.slab_byte_range() {
            Some(slab_range) => {
                let slab = read_segment_slice(store, desc, slab_range)?;
                fetched_bytes =
                    fetched_bytes.saturating_add(u64::try_from(slab.len()).unwrap_or(0));
                Some(slab)
            }
            None => None,
        };
        let decoded = index
            .verify_and_decode_slab(
                step,
                ShieldedFetchedSlab::new(slab_bytes, verified_view),
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
                HeightOrder::Ascending,
            )
            .map_err(|err| candidate_error(format!("shielded slab decode: {err}")))?;
        payloads.extend(decoded.iter().map(|block| block.payload().to_vec()));
    }
    Ok((payloads, fetched_bytes))
}

async fn fetch_shielded_descriptor_by_offset(
    txn: &Transaction<'_>,
    schema: &str,
    store: &dyn SegmentBlobStore,
    row_offset: i64,
) -> Result<SegmentRowDescriptor, BenchError> {
    let desc_row = txn
        .query_typed_one(
            &format!(
                r"
SELECT {SEGMENT_DESCRIPTOR_COLUMNS}
FROM {schema}.canonical_settled_segment
WHERE segment_kind = 'shielded'
ORDER BY start_height ASC
OFFSET $1 LIMIT 1
"
            ),
            &[(&row_offset, Type::INT8)],
        )
        .await
        .map_err(|err| postgres_error("reading shielded segment descriptor", &err))?;
    parse_segment_descriptor(&desc_row, store)
}

async fn fetch_block_hash_by_height_txn(
    txn: &Transaction<'_>,
    schema: &str,
    height: BlockHeight,
) -> Result<BlockHash, BenchError> {
    let height_pg = u32_to_i64(height.value());
    let row = txn
        .query_typed_one(
            &format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1"),
            &[(&height_pg, Type::INT8)],
        )
        .await
        .map_err(|err| postgres_error("reading segment end block hash", &err))?;
    decode_internal_block_hash(row.get::<_, &[u8]>(0))
        .map_err(|err| candidate_error(format!("invalid segment end block hash: {err}")))
}

/// Reads `range` of the segment `desc` pins from the blob store.
pub(super) fn read_segment_slice(
    store: &dyn SegmentBlobStore,
    desc: &SegmentRowDescriptor,
    range: ByteRange,
) -> Result<Vec<u8>, BenchError> {
    store.read_range(
        desc.content_sha256,
        desc.segment_byte_len,
        range.offset,
        range.len,
    )
}

/// Parses the SQL metadata columns of [`SEGMENT_DESCRIPTOR_COLUMNS`] without
/// performing filesystem I/O.
pub(super) fn parse_segment_catalog_row(
    row: &tokio_postgres::Row,
) -> Result<SegmentCatalogRow, BenchError> {
    let start_h = BlockHeight::new(i64_to_u32(row.get(0), "start_height")?);
    let end_h = BlockHeight::new(i64_to_u32(row.get(1), "end_height")?);
    let schema_ver = u16::try_from(i32_to_u32(row.get(2), "artifact_schema_version")?)
        .map_err(|_| candidate_error("artifact_schema_version exceeds u16"))?;
    let segment_sha256 = slice_to_32_bytes(row.get(3), "segment_sha256")?;
    let index_sha256 = slice_to_32_bytes(row.get(4), "index_sha256")?;
    let segment_byte_len = i64_to_u64(row.get(5), "segment_byte_len")?;
    let content_sha256 =
        SegmentBlobKey::from_sha256(slice_to_32_bytes(row.get(6), "content_sha256")?);
    Ok(SegmentCatalogRow {
        start_height: start_h,
        end_height: end_h,
        artifact_schema_version: schema_ver,
        segment_sha256,
        index_sha256,
        content_sha256,
        segment_byte_len,
    })
}

/// Parses a [`SEGMENT_DESCRIPTOR_COLUMNS`] row and reads the segment header
/// from the blob the row pins.
pub(super) fn parse_segment_descriptor(
    row: &tokio_postgres::Row,
    store: &dyn SegmentBlobStore,
) -> Result<SegmentRowDescriptor, BenchError> {
    parse_segment_catalog_row(row)?.load_descriptor(store)
}

/// Validates persisted metadata, bounded live tail, settled segments (`ZSHRNG02`,
/// `ZSTSUP01`, optional `ZSBLKB01`), and the full `CanonicalBlockFactsSequenceDigest`
/// oracle over a fresh read-only connection.
///
/// Every settled segment blob is read whole from `store` and must hash to the
/// content digest its catalog row pins.
pub async fn validate_persisted_state_read_only(
    client: &Client,
    expected: &ValidationExpectations,
    store: &dyn SegmentBlobStore,
) -> Result<PersistedValidationSummary, BenchError> {
    let schema = validate_schema_name(&expected.schema_name)?;
    let (settled_tip, canonical_tip) = validate_schema_metadata(client, schema, expected).await?;
    validate_secondary_table_counts(client, schema, expected).await?;
    validate_transaction_location_segments(client, schema, settled_tip).await?;
    validate_wallet_layout(client, schema, settled_tip).await?;

    let mut cursor = ValidationCursor {
        sequence_builder: CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::CURRENT,
        ),
        prior_hash: None,
    };

    let (settled_blocks_verified, raw_blocks_verified) = verify_all_settled_segments(
        &SettledVerifier {
            client,
            schema,
            expected,
            store,
        },
        settled_tip,
        &mut cursor,
    )
    .await?;
    let live_tail_blocks_verified = verify_live_tail_sequence(
        client,
        schema,
        expected,
        (settled_tip, canonical_tip),
        &mut cursor,
    )
    .await?;

    let observed_hex = hex::encode(cursor.sequence_builder.finish().as_bytes());
    if observed_hex != expected.expected_sequence_digest_hex {
        return Err(BenchError::canonical_replay_storage_sequence_mismatch(
            format!(
                "postgres-segmented reconstructed sequence digest {observed_hex} disagrees with oracle {}",
                expected.expected_sequence_digest_hex
            ),
        ));
    }

    Ok(PersistedValidationSummary {
        observed_sequence_digest_hex: observed_hex,
        settled_blocks_verified,
        live_tail_blocks_verified,
        raw_blocks_verified,
    })
}

async fn validate_schema_metadata(
    client: &Client,
    schema: &str,
    expected: &ValidationExpectations,
) -> Result<(Option<BlockHeight>, BlockHeight), BenchError> {
    let meta = client
        .query_typed_one(
            &format!(
                r"
SELECT
    contract_identity, schema_version, network, artifact_schema_version,
    full_blocks, max_segment_bytes, live_tail_max_blocks, completed,
    first_height, settled_tip_height, canonical_tip_height,
    canonical_tip_hash, expected_sequence_digest
FROM {schema}.schema_meta
WHERE singleton
"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading schema_meta for validation", &err))?;

    validate_meta_identity_and_flags(&meta, expected)?;
    let first_height = BlockHeight::new(i64_to_u32(meta.get(8), "first_height")?);
    if first_height != expected.expected_first_height {
        return Err(candidate_error("schema_meta.first_height mismatch"));
    }
    let settled_tip_opt: Option<i64> = meta.get(9);
    let settled_tip = settled_tip_opt
        .map(|raw| i64_to_u32(raw, "settled_tip_height").map(BlockHeight::new))
        .transpose()?;
    let canonical_tip = BlockHeight::new(i64_to_u32(meta.get(10), "canonical_tip_height")?);
    let canonical_tip_hash = decode_internal_block_hash(meta.get::<_, &[u8]>(11))
        .map_err(|err| candidate_error(format!("invalid canonical_tip_hash: {err}")))?;
    if canonical_tip != expected.expected_tip_height
        || canonical_tip_hash != expected.expected_tip_hash
    {
        return Err(candidate_error(
            "persisted canonical tip does not match fixture tip",
        ));
    }
    let stored_seq_digest: String = meta.get(12);
    if stored_seq_digest != expected.expected_sequence_digest_hex {
        return Err(BenchError::canonical_replay_storage_sequence_mismatch(
            "schema_meta.expected_sequence_digest disagrees with expected oracle digest",
        ));
    }
    Ok((settled_tip, canonical_tip))
}

fn validate_meta_identity_and_flags(
    meta: &tokio_postgres::Row,
    expected: &ValidationExpectations,
) -> Result<(), BenchError> {
    let identity: String = meta.get(0);
    if identity != POSTGRES_SEGMENTED_CONTRACT_IDENTITY {
        return Err(candidate_error(format!(
            "unexpected schema_meta contract_identity `{identity}`"
        )));
    }
    let schema_ver = u16::try_from(i32_to_u32(meta.get(1), "schema_version")?)
        .map_err(|_| candidate_error("schema_version exceeds u16"))?;
    if schema_ver != POSTGRES_SEGMENTED_SCHEMA_VERSION {
        return Err(candidate_error(format!(
            "unexpected schema_version {schema_ver}"
        )));
    }
    let stored_network = decode_zinder_native_chain_name(meta.get::<_, &str>(2))
        .map_err(|err| candidate_error(format!("invalid stored chain name: {err}")))?;
    if stored_network != expected.network {
        return Err(candidate_error(
            "stored network disagrees with benchmark expectation",
        ));
    }
    let artifact_ver = u16::try_from(i32_to_u32(meta.get(3), "artifact_schema_version")?)
        .map_err(|_| candidate_error("artifact_schema_version exceeds u16"))?;
    if artifact_ver != CURRENT_ARTIFACT_SCHEMA_VERSION.value() {
        return Err(candidate_error("artifact_schema_version mismatch"));
    }
    if meta.get::<_, bool>(4) != expected.full_blocks {
        return Err(candidate_error(
            "stored full_blocks disagrees with expectation",
        ));
    }
    if i64_to_u64(meta.get(5), "max_segment_bytes")? != expected.max_segment_bytes {
        return Err(candidate_error(
            "stored max_segment_bytes disagrees with config",
        ));
    }
    if i64_to_u32(meta.get(6), "live_tail_max_blocks")? != expected.live_tail_max_blocks {
        return Err(candidate_error(
            "stored live_tail_max_blocks disagrees with config",
        ));
    }
    if !meta.get::<_, bool>(7) {
        return Err(BenchError::acceptance_completion_mismatch(
            "postgres-segmented schema_meta.completed is false",
        ));
    }
    Ok(())
}

async fn validate_secondary_table_counts(
    client: &Client,
    schema: &str,
    expected: &ValidationExpectations,
) -> Result<(), BenchError> {
    let counts = client
        .query_typed_one(
            &format!(
                r"
SELECT
    (SELECT COUNT(*)::BIGINT FROM {schema}.transaction_location),
    (SELECT COUNT(*)::BIGINT FROM {schema}.block_header),
    (SELECT COUNT(*)::BIGINT FROM {schema}.tree_state_checkpoint),
    (SELECT COUNT(*)::BIGINT FROM {schema}.subtree_root),
    (SELECT COUNT(*)::BIGINT FROM {schema}.wallet_unspent_output),
    (SELECT COALESCE(SUM(octet_length(spends) / {WALLET_PACKED_ENTRY_BYTES}), 0)::BIGINT
     FROM {schema}.wallet_tx_spends),
    (SELECT COALESCE(SUM(entry_count), 0)::BIGINT FROM {schema}.wallet_address_tx_chunk)
      + (SELECT COUNT(*)::BIGINT FROM {schema}.wallet_live_address_tx),
    (SELECT COUNT(*)::BIGINT FROM {schema}.canonical_live_tail)
"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("validating table row counts", &err))?;

    let checks = [
        (
            "transaction_location",
            expected.expected_transaction_location_rows,
        ),
        ("block_header", expected.expected_block_header_rows),
        (
            "tree_state_checkpoint",
            expected.expected_tree_state_checkpoint_rows,
        ),
        ("subtree_root", expected.expected_subtree_root_rows),
        ("wallet_unspent_output", expected.expected_unspent_outputs),
        ("wallet_tx_spends entries", expected.expected_spent_outputs),
        (
            "address-history entries",
            expected.expected_address_tx_entries,
        ),
    ];
    for (column, (table, wanted)) in checks.into_iter().enumerate() {
        let observed = i64_to_u64(counts.get(column), "validated row count")?;
        if observed != wanted {
            return Err(candidate_error(format!(
                "validated row count mismatch for `{table}`: expected {wanted}, observed {observed}"
            )));
        }
    }
    let live_tail_count = i64_to_u64(counts.get(7), "canonical_live_tail")?;
    if live_tail_count > u64::from(expected.live_tail_max_blocks) {
        return Err(candidate_error(format!(
            "canonical_live_tail ({live_tail_count} rows) exceeds live_tail_max_blocks ({})",
            expected.live_tail_max_blocks
        )));
    }
    Ok(())
}

/// Checks the wallet's split between settled chunks and the live tail.
///
/// Every address chunk but the last is full and its bounds match its first
/// and last entries, settled chunks end at or below the settled tip, and
/// live history and spend undo lie above it.
async fn validate_wallet_layout(
    client: &Client,
    schema: &str,
    settled_tip: Option<BlockHeight>,
) -> Result<(), BenchError> {
    let settled_pg = settled_tip
        .map(|height| u32_to_i32(height.value(), "settled_tip_height"))
        .transpose()?;
    let violations = client
        .query_typed_one(
            &format!(
                r"
SELECT
    (SELECT COUNT(*)::BIGINT FROM (
        SELECT entry_count, lead(first_height) OVER (
            PARTITION BY address_key ORDER BY first_height, first_tx_index
        ) AS next_first_height
        FROM {schema}.wallet_address_tx_chunk
     ) AS ordered
     WHERE next_first_height IS NOT NULL AND entry_count <> {WALLET_ADDRESS_TX_CHUNK_ENTRIES}),
    (SELECT COUNT(*)::BIGINT FROM {schema}.wallet_address_tx_chunk
     WHERE substring(entries FROM 1 FOR 8) <> int4send(first_height) || int4send(first_tx_index)
        OR substring(entries FROM octet_length(entries) - {WALLET_PACKED_ENTRY_BYTES} + 1 FOR 4)
           <> int4send(last_height)),
    (SELECT COUNT(*)::BIGINT FROM {schema}.wallet_address_tx_chunk
     WHERE $1::INTEGER IS NULL OR last_height > $1),
    (SELECT COUNT(*)::BIGINT FROM {schema}.wallet_live_address_tx WHERE height <= $1),
    (SELECT COUNT(*)::BIGINT FROM {schema}.wallet_live_spent_output WHERE spending_height <= $1)
"
            ),
            &[(&settled_pg, Type::INT4)],
        )
        .await
        .map_err(|err| postgres_error("validating the wallet table layout", &err))?;
    let labels = [
        "short inner address-history chunks",
        "address-history chunks whose bounds differ from their entries",
        "address-history chunks above the settled tip",
        "live address-history rows at or below the settled tip",
        "live spend undo rows at or below the settled tip",
    ];
    for (column, label) in labels.into_iter().enumerate() {
        let found = i64_to_u64(violations.get(column), "wallet layout violation count")?;
        if found != 0 {
            return Err(candidate_error(format!(
                "wallet layout invalid: {found} {label}"
            )));
        }
    }
    Ok(())
}

async fn validate_transaction_location_segments(
    client: &Client,
    schema: &str,
    settled_tip: Option<BlockHeight>,
) -> Result<(), BenchError> {
    let settled_tip_pg = settled_tip.map(|h| u32_to_i64(h.value()));
    let mismatch = client
        .query_typed_one(
            &format!(
                r"
SELECT
    (SELECT COUNT(*)::BIGINT
     FROM {schema}.transaction_location tl
     LEFT JOIN {schema}.canonical_live_tail lt
       ON lt.height = tl.block_height AND lt.block_hash = tl.block_hash
     WHERE tl.segment_kind = 0
       AND (lt.height IS NULL OR ($1::BIGINT IS NOT NULL AND tl.block_height <= $1))) AS bad_live,
    (SELECT COUNT(*)::BIGINT
     FROM {schema}.transaction_location tl
     LEFT JOIN {schema}.canonical_live_tail lt
       ON lt.height = tl.block_height AND lt.block_hash = tl.block_hash
     WHERE tl.segment_kind = 1
       AND (lt.height IS NOT NULL OR $1::BIGINT IS NULL OR tl.block_height > $1)) AS bad_settled,
    (SELECT COUNT(*)::BIGINT
     FROM {schema}.transaction_location
     WHERE segment_kind NOT IN (0, 1)) AS invalid_kind
"
            ),
            &[(&settled_tip_pg, Type::INT8)],
        )
        .await
        .map_err(|err| postgres_error("validating transaction_location segment_kind", &err))?;

    let bad_live = i64_to_u64(mismatch.get(0), "bad_live")?;
    let bad_settled = i64_to_u64(mismatch.get(1), "bad_settled")?;
    let invalid_kind = i64_to_u64(mismatch.get(2), "invalid_kind")?;
    if bad_live != 0 || bad_settled != 0 || invalid_kind != 0 {
        return Err(candidate_error(format!(
            "transaction_location segment_kind mismatch with canonical_live_tail/settled_tip (bad_live={bad_live}, bad_settled={bad_settled}, invalid_kind={invalid_kind})"
        )));
    }
    Ok(())
}

/// Catalog, blob store, and expectations a settled-segment validation reads.
struct SettledVerifier<'a> {
    client: &'a Client,
    schema: &'a str,
    expected: &'a ValidationExpectations,
    store: &'a dyn SegmentBlobStore,
}

async fn verify_all_settled_segments(
    verifier: &SettledVerifier<'_>,
    settled_tip: Option<BlockHeight>,
    cursor: &mut ValidationCursor,
) -> Result<(u64, u64), BenchError> {
    let (client, schema, expected) = (verifier.client, verifier.schema, verifier.expected);
    verify_catalog_kind_counts(verifier).await?;
    let shielded_rows = client
        .query_typed(
            &format!(
                r"
SELECT {SEGMENT_DESCRIPTOR_COLUMNS}
FROM {schema}.canonical_settled_segment
WHERE segment_kind = 'shielded'
ORDER BY start_height ASC
"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("listing settled shielded segments", &err))?;

    let mut settled_blocks_verified = 0_u64;
    let mut raw_blocks_verified = 0_u64;
    let mut next_expected_height = expected.expected_first_height.value();

    for shielded_row in &shielded_rows {
        let desc = parse_segment_descriptor(shielded_row, verifier.store)?;
        if desc.start_height.value() != next_expected_height
            || desc.segment_byte_len > expected.max_segment_bytes
        {
            return Err(candidate_error(format!(
                "settled segment boundary or byte limit violated at start_height {}",
                desc.start_height.value()
            )));
        }
        let verified_count = verify_one_settled_span(verifier, &desc, cursor).await?;
        settled_blocks_verified = settled_blocks_verified.saturating_add(verified_count);
        if expected.full_blocks {
            raw_blocks_verified = raw_blocks_verified.saturating_add(verified_count);
        }
        next_expected_height = desc.end_height.value().saturating_add(1);
    }

    match settled_tip {
        None if settled_blocks_verified != 0 => {
            return Err(candidate_error(
                "unexpected settled segments when settled_tip_height IS NULL",
            ));
        }
        Some(tip_h)
            if settled_blocks_verified == 0
                || next_expected_height.saturating_sub(1) != tip_h.value() =>
        {
            return Err(candidate_error(format!(
                "settled segments end at {} while schema_meta reports {}",
                next_expected_height.saturating_sub(1),
                tip_h.value()
            )));
        }
        _ => {}
    }

    Ok((settled_blocks_verified, raw_blocks_verified))
}

/// Every shielded segment has exactly one supplement and, with full blocks,
/// one raw block segment, and no raw block segment exists without them.
async fn verify_catalog_kind_counts(verifier: &SettledVerifier<'_>) -> Result<(), BenchError> {
    let schema = verifier.schema;
    let counts = verifier
        .client
        .query_typed_one(
            &format!(
                "SELECT
                    COUNT(*) FILTER (WHERE segment_kind = 'shielded')::BIGINT,
                    COUNT(*) FILTER (WHERE segment_kind = 'supplement')::BIGINT,
                    COUNT(*) FILTER (WHERE segment_kind = 'raw_block')::BIGINT
                 FROM {schema}.canonical_settled_segment"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("counting settled segment catalog rows", &err))?;
    let shielded: i64 = counts.get(0);
    let raw_expected = if verifier.expected.full_blocks {
        shielded
    } else {
        0
    };
    if counts.get::<_, i64>(1) != shielded || counts.get::<_, i64>(2) != raw_expected {
        return Err(candidate_error(
            "settled segment catalog kinds do not pair one supplement (and raw block) per shielded segment",
        ));
    }
    Ok(())
}

async fn verify_one_settled_span(
    verifier: &SettledVerifier<'_>,
    shielded_desc: &SegmentRowDescriptor,
    cursor: &mut ValidationCursor,
) -> Result<u64, BenchError> {
    let (client, schema, expected) = (verifier.client, verifier.schema, verifier.expected);
    let start_h_pg = u32_to_i64(shielded_desc.start_height.value());
    let end_h_pg = u32_to_i64(shielded_desc.end_height.value());
    let end_hash = fetch_block_hash_client(client, schema, end_h_pg).await?;
    let end_block = BlockId::new(shielded_desc.end_height, end_hash);

    verify_segment_blob(verifier.store, shielded_desc)?;
    let compact_blocks =
        decode_shielded_segment(verifier.store, expected.network, shielded_desc, end_block)?;

    let sup_desc = fetch_segment_descriptor_client(verifier, "supplement", shielded_desc).await?;
    if sup_desc.segment_byte_len > expected.max_segment_bytes {
        return Err(candidate_error(
            "supplement segment exceeds max_segment_bytes",
        ));
    }
    verify_segment_blob(verifier.store, &sup_desc)?;
    let supplement_records =
        decode_supplement_segment(verifier.store, expected.network, &sup_desc, end_block)?;
    if compact_blocks.len() != supplement_records.len() {
        return Err(candidate_error(
            "shielded and supplement block counts differ",
        ));
    }

    let raw_digests = if expected.full_blocks {
        Some(verify_raw_block_segment(verifier, shielded_desc, end_block).await?)
    } else {
        None
    };

    let headers = load_block_headers_in_range(client, schema, start_h_pg, end_h_pg).await?;
    if headers.len() != compact_blocks.len() {
        return Err(candidate_error(
            "block_header rows missing inside settled segment range",
        ));
    }

    verify_settled_span_blocks(
        &compact_blocks,
        &supplement_records,
        &headers,
        raw_digests.as_deref(),
        cursor,
    )?;
    Ok(u64::try_from(compact_blocks.len()).unwrap_or(0))
}

/// Hashes the whole blob `desc` pins and fails closed on any difference.
fn verify_segment_blob(
    store: &dyn SegmentBlobStore,
    desc: &SegmentRowDescriptor,
) -> Result<(), BenchError> {
    store.verify(desc.content_sha256, desc.segment_byte_len)
}

fn verify_settled_span_blocks(
    compact_blocks: &[Vec<u8>],
    supplement_records: &[zinder_store::BlockSupplementRecord],
    headers: &[BlockHeaderArtifact],
    raw_digests: Option<&[[u8; 32]]>,
    cursor: &mut ValidationCursor,
) -> Result<(), BenchError> {
    for (idx, ((shielded_payload, sup_record), header)) in compact_blocks
        .iter()
        .zip(supplement_records.iter())
        .zip(headers.iter())
        .enumerate()
    {
        let reconstructed_cb = reconstruct_compact_block_artifact(shielded_payload, sup_record)
            .map_err(|err| candidate_error(format!("reconstruct compact block failed: {err}")))?;
        let facts = reconstruct_canonical_block_facts(header.clone(), sup_record)
            .map_err(|err| candidate_error(format!("reconstruct canonical facts failed: {err}")))?;

        verify_chain_continuity(&mut cursor.prior_hash, &reconstructed_cb)?;
        if let Some(digests) = raw_digests {
            let expected_sha = digests
                .get(idx)
                .ok_or_else(|| candidate_error("missing raw block digest in ZSBLKB01 check"))?;
            if *expected_sha != facts.serialized_bytes_digest.as_bytes() {
                return Err(candidate_error(format!(
                    "ZSBLKB01 decompressed SHA-256 differs from canonical_facts at height {}",
                    header.height.value()
                )));
            }
        }
        let block_digest = facts.digest(CanonicalBlockFactsDigestVersion::V1);
        cursor
            .sequence_builder
            .try_append(block_digest)
            .map_err(|err| candidate_error(format!("sequence digest append: {err}")))?;
    }
    Ok(())
}

async fn fetch_block_hash_client(
    client: &Client,
    schema: &str,
    height_pg: i64,
) -> Result<BlockHash, BenchError> {
    let row = client
        .query_typed_one(
            &format!("SELECT block_hash FROM {schema}.block_header WHERE height = $1"),
            &[(&height_pg, Type::INT8)],
        )
        .await
        .map_err(|err| postgres_error("reading block_header hash", &err))?;
    decode_internal_block_hash(row.get(0))
        .map_err(|err| candidate_error(format!("invalid block_header hash: {err}")))
}

/// The `kind` segment that spans the same heights as `shielded_desc`.
async fn fetch_segment_descriptor_client(
    verifier: &SettledVerifier<'_>,
    kind: &str,
    shielded_desc: &SegmentRowDescriptor,
) -> Result<SegmentRowDescriptor, BenchError> {
    let schema = verifier.schema;
    let start_h_pg = u32_to_i64(shielded_desc.start_height.value());
    let end_h_pg = u32_to_i64(shielded_desc.end_height.value());
    let row = verifier
        .client
        .query_typed_one(
            &format!(
                r"
SELECT {SEGMENT_DESCRIPTOR_COLUMNS}
FROM {schema}.canonical_settled_segment
WHERE segment_kind = $1 AND start_height = $2 AND end_height = $3
"
            ),
            &[
                (&kind, Type::TEXT),
                (&start_h_pg, Type::INT8),
                (&end_h_pg, Type::INT8),
            ],
        )
        .await
        .map_err(|err| postgres_error("reading canonical_settled_segment descriptor", &err))?;
    parse_segment_descriptor(&row, verifier.store)
}

fn decode_shielded_segment(
    store: &dyn SegmentBlobStore,
    network: Network,
    desc: &SegmentRowDescriptor,
    end_block: BlockId,
) -> Result<Vec<Vec<u8>>, BenchError> {
    let expected = ShieldedSegmentIdentity {
        network,
        artifact_schema_version: desc.artifact_schema_version,
        start_height: desc.start_height,
        end_block,
        sha256: desc.segment_sha256,
        index_sha256: desc.index_sha256,
        fs_verity_sha256: None,
    };
    let header =
        ShieldedSegmentHeader::decode(&desc.header_bytes, &expected, desc.segment_byte_len)
            .map_err(|err| candidate_error(format!("shielded header validation: {err}")))?;
    let idx_range = header
        .index_and_trailer_range()
        .map_err(|err| candidate_error(format!("shielded index range: {err}")))?;
    let idx_bytes = read_segment_slice(store, desc, idx_range)?;
    let index = SettledShieldedSegmentIndex::decode_index(
        &desc.header_bytes,
        &idx_bytes,
        &expected,
        desc.segment_byte_len,
        false,
    )
    .map_err(|err| candidate_error(format!("shielded index validation: {err}")))?;

    // Validation reconstructs canonical blocks with fees from the supplement,
    // so it admits fees wider than the lightwalletd `u32` field.
    let plan = index
        .plan_block_range_with_wire_fee_check(
            BlockHeightRange::inclusive(desc.start_height, desc.end_height),
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
            false,
        )
        .map_err(|err| candidate_error(format!("shielded full plan: {err}")))?;
    let (payloads, _fetched) = decode_shielded_plan_steps(store, desc, &index, &plan)?;
    Ok(payloads)
}

fn decode_supplement_segment(
    store: &dyn SegmentBlobStore,
    network: Network,
    desc: &SegmentRowDescriptor,
    end_block: BlockId,
) -> Result<Vec<zinder_store::BlockSupplementRecord>, BenchError> {
    let expected = SupplementSegmentIdentity {
        network,
        artifact_schema_version: desc.artifact_schema_version,
        start_height: desc.start_height,
        end_block,
        sha256: desc.segment_sha256,
        index_sha256: desc.index_sha256,
        fs_verity_sha256: None,
    };
    let header =
        SupplementSegmentHeader::decode(&desc.header_bytes, &expected, desc.segment_byte_len)
            .map_err(|err| candidate_error(format!("supplement header validation: {err}")))?;
    let idx_range = header
        .indexes_and_trailer_range()
        .map_err(|err| candidate_error(format!("supplement index range: {err}")))?;
    let idx_bytes = read_segment_slice(store, desc, idx_range)?;
    let index = SettledSupplementSegmentIndex::decode_index(
        &desc.header_bytes,
        &idx_bytes,
        &expected,
        desc.segment_byte_len,
        false,
    )
    .map_err(|err| candidate_error(format!("supplement index validation: {err}")))?;

    let plan = index
        .plan_block_range(desc.start_height, desc.end_height)
        .map_err(|err| candidate_error(format!("supplement plan: {err}")))?;
    let rows_range = plan.row_index_range();
    let rows_bytes = read_segment_slice(store, desc, rows_range)?;
    let verified_rows = index
        .authenticate_row_index_slice(SupplementRowIndexSlice::new(rows_range.offset, &rows_bytes))
        .map_err(|err| candidate_error(format!("supplement auth row slice: {err}")))?;

    let mut records = Vec::new();
    for step in plan.chunks() {
        let chunk_bytes = read_segment_slice(store, desc, step.compressed_range())?;
        let decoded = index
            .verify_and_decode_chunk(step, &chunk_bytes, verified_rows)
            .map_err(|err| candidate_error(format!("supplement chunk verify: {err}")))?;
        records.extend(decoded);
    }
    Ok(records)
}

async fn verify_raw_block_segment(
    verifier: &SettledVerifier<'_>,
    shielded_desc: &SegmentRowDescriptor,
    end_block: BlockId,
) -> Result<Vec<[u8; 32]>, BenchError> {
    let desc = fetch_segment_descriptor_client(verifier, "raw_block", shielded_desc).await?;
    if desc.segment_byte_len > verifier.expected.max_segment_bytes {
        return Err(candidate_error(
            "raw block segment exceeds max_segment_bytes",
        ));
    }
    verify_segment_blob(verifier.store, &desc)?;
    let start_height = desc.start_height;
    let raw_identity = RawBlockSegmentIdentity {
        network: verifier.expected.network,
        codec: RawBlockCodec::Zstd,
        start_height,
        end_block,
        sha256: desc.segment_sha256,
        index_sha256: desc.index_sha256,
        fs_verity_sha256: None,
    };
    let header =
        RawBlockSegmentHeader::decode(&desc.header_bytes, &raw_identity, desc.segment_byte_len)
            .map_err(|err| candidate_error(format!("raw header validation: {err}")))?;
    let idx_range = header
        .index_and_trailer_range()
        .map_err(|err| candidate_error(format!("raw index range: {err}")))?;
    let idx_bytes = read_segment_slice(verifier.store, &desc, idx_range)?;
    let index = SettledRawBlockSegmentIndex::decode_index(
        &desc.header_bytes,
        &idx_bytes,
        &raw_identity,
        desc.segment_byte_len,
        false,
    )
    .map_err(|err| candidate_error(format!("raw block index decode: {err}")))?;
    raw_block_digests(verifier.store, &desc, &index, end_block)
}

fn raw_block_digests(
    store: &dyn SegmentBlobStore,
    desc: &SegmentRowDescriptor,
    index: &SettledRawBlockSegmentIndex,
    end_block: BlockId,
) -> Result<Vec<[u8; 32]>, BenchError> {
    let row_idx_range = index
        .plan_row_index_range(desc.start_height, end_block.height)
        .map_err(|err| candidate_error(format!("raw block row index plan: {err}")))?;
    let rows_bytes = read_segment_slice(store, desc, row_idx_range)?;
    let verified_rows = index
        .authenticate_row_index_slice(RawBlockRowIndexSlice::new(
            row_idx_range.offset,
            &rows_bytes,
        ))
        .map_err(|err| candidate_error(format!("raw block auth row slice: {err}")))?;

    let mut digests = Vec::new();
    for height_val in desc.start_height.value()..=end_block.height.value() {
        let plan = index
            .plan_block_read(BlockHeight::new(height_val))
            .map_err(|err| candidate_error(format!("raw block read plan: {err}")))?;
        let frame = read_segment_slice(store, desc, plan.slab_byte_range())?;
        let raw_block = index
            .verify_and_decode_block(&plan, verified_rows, &frame)
            .map_err(|err| candidate_error(format!("raw block frame verify: {err}")))?;
        digests.push(Sha256::digest(&raw_block).into());
    }
    Ok(digests)
}

async fn load_block_headers_in_range(
    client: &Client,
    schema: &str,
    start_height: i64,
    end_height: i64,
) -> Result<Vec<BlockHeaderArtifact>, BenchError> {
    let rows = client
        .query_typed(
            &format!(
                r"
SELECT
    height, block_hash, previous_hash, version, time_unix,
    bits, nonce, merkle_root, final_sapling_root, block_size_bytes
FROM {schema}.block_header
WHERE height BETWEEN $1 AND $2
ORDER BY height ASC
"
            ),
            &[(&start_height, Type::INT8), (&end_height, Type::INT8)],
        )
        .await
        .map_err(|err| postgres_error("loading block_header range", &err))?;

    let mut headers = Vec::with_capacity(rows.len());
    for row in rows {
        headers.push(BlockHeaderArtifact::new(
            BlockHeight::new(i64_to_u32(row.get(0), "header.height")?),
            decode_internal_block_hash(row.get(1))
                .map_err(|err| candidate_error(format!("invalid header block_hash: {err}")))?,
            decode_internal_block_hash(row.get(2))
                .map_err(|err| candidate_error(format!("invalid header previous_hash: {err}")))?,
            slice_to_32_bytes(row.get(7), "header.merkle_root")?,
            slice_to_32_bytes(row.get(8), "header.final_sapling_root")?,
            row.get(4),
            i64_to_u32(row.get(5), "header.bits")?,
            slice_to_32_bytes(row.get(6), "header.nonce")?,
            i64_to_u32(row.get(3), "header.version")?,
            i64_to_u64(row.get(9), "header.block_size_bytes")?,
        ));
    }
    Ok(headers)
}

async fn verify_live_tail_sequence(
    client: &Client,
    schema: &str,
    expected: &ValidationExpectations,
    tip_bounds: (Option<BlockHeight>, BlockHeight),
    cursor: &mut ValidationCursor,
) -> Result<u64, BenchError> {
    let (settled_tip, canonical_tip) = tip_bounds;
    let rows = client
        .query_typed(
            &format!(
                r"
SELECT
    height, block_hash, previous_hash,
    compact_block_bytes, canonical_facts_bytes, raw_block_bytes
FROM {schema}.canonical_live_tail
ORDER BY height ASC
"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("loading canonical_live_tail rows", &err))?;

    let mut next_height = settled_tip.map_or_else(
        || expected.expected_first_height.value(),
        |h| h.value().saturating_add(1),
    );
    let mut verified_count = 0_u64;
    for row in rows {
        let height = BlockHeight::new(i64_to_u32(row.get(0), "tail.height")?);
        if height.value() != next_height {
            return Err(candidate_error(format!(
                "canonical_live_tail gap: expected height {next_height}, found {}",
                height.value()
            )));
        }
        verify_single_live_tail_row(&row, height, expected.full_blocks, cursor)?;
        next_height = next_height.saturating_add(1);
        verified_count = verified_count.saturating_add(1);
    }

    let expect_tail = settled_tip.is_none_or(|st| st < canonical_tip);
    if expect_tail && next_height.saturating_sub(1) != canonical_tip.value() {
        return Err(candidate_error(format!(
            "canonical_live_tail stops at {} instead of canonical_tip_height {}",
            next_height.saturating_sub(1),
            canonical_tip.value()
        )));
    }
    Ok(verified_count)
}

fn verify_single_live_tail_row(
    row: &tokio_postgres::Row,
    height: BlockHeight,
    full_blocks: bool,
    cursor: &mut ValidationCursor,
) -> Result<(), BenchError> {
    let block_hash = decode_internal_block_hash(row.get(1))
        .map_err(|err| candidate_error(format!("invalid tail block_hash: {err}")))?;
    let prev_hash = decode_internal_block_hash(row.get(2))
        .map_err(|err| candidate_error(format!("invalid tail previous_hash: {err}")))?;
    let compact_block = decode_compact_block_artifact(row.get(3))
        .map_err(|err| candidate_error(format!("invalid tail compact_block: {err}")))?;
    if compact_block.height() != height
        || compact_block.block_hash() != block_hash
        || compact_block.previous_block_hash() != prev_hash
    {
        return Err(candidate_error(
            "tail compact_block identity disagrees with row metadata",
        ));
    }
    verify_chain_continuity(&mut cursor.prior_hash, &compact_block)?;

    let replay = decode_canonical_block_replay(row.get(4))
        .map_err(|err| candidate_error(format!("invalid tail replay envelope: {err}")))?;
    let raw_opt: Option<Vec<u8>> = row.get(5);
    if full_blocks {
        let raw_bytes = raw_opt.ok_or_else(|| {
            candidate_error(format!(
                "missing raw_block_bytes in canonical_live_tail at height {}",
                height.value()
            ))
        })?;
        let raw_sha: [u8; 32] = Sha256::digest(&raw_bytes).into();
        if raw_sha != replay.facts().serialized_bytes_digest.as_bytes() {
            return Err(candidate_error("tail raw_block_bytes SHA-256 mismatch"));
        }
    }
    cursor
        .sequence_builder
        .try_append(replay.reference_digest())
        .map_err(|err| candidate_error(format!("tail sequence digest append: {err}")))
}

fn verify_chain_continuity(
    prior_hash: &mut Option<BlockHash>,
    compact_block: &CompactBlockArtifact,
) -> Result<(), BenchError> {
    if let Some(expected_prev) = *prior_hash
        && compact_block.previous_block_hash() != expected_prev
    {
        return Err(candidate_error(format!(
            "chain continuity broken at height {}",
            compact_block.height().value()
        )));
    }
    *prior_hash = Some(compact_block.block_hash());
    Ok(())
}

#[allow(
    clippy::cast_precision_loss,
    reason = "u64 byte/block counters convert cleanly to f64 for throughput rates"
)]
fn u64_to_f64_lossy(value_in: u64) -> f64 {
    value_in as f64
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use tokio::sync::{oneshot, watch};

    use super::{
        IterationStats, ObservedReaderIteration, RawWorkerOutput, ReaderConnectionMode,
        WorkerGateSignal, WorkerHandshake, WriterPhaseWindow, aggregate_overlapping_outputs,
        collect_early_worker_error, run_handshake_worker_loop,
    };

    #[test]
    fn reader_connection_mode_strings_match_cli_contract() {
        assert_eq!(ReaderConnectionMode::Direct.as_str(), "direct");
        assert_eq!(
            ReaderConnectionMode::PgbouncerTransaction.as_str(),
            "pgbouncer-transaction"
        );
    }

    #[test]
    fn overlap_aggregator_excludes_warmup_and_post_writer_iterations() {
        let summary = aggregate_overlapping_outputs(
            2,
            Some((1_000_000, 3_000_000)),
            vec![
                RawWorkerOutput {
                    worker_index: 0,
                    iterations: vec![
                        ObservedReaderIteration {
                            start_ns: 100_000,
                            end_ns: 900_000,
                            latency_ms: 0.8,
                            settled_reads: 1,
                            blocks_decoded: 16,
                            bytes_fetched: 1_000,
                        },
                        ObservedReaderIteration {
                            start_ns: 1_100_000,
                            end_ns: 2_100_000,
                            latency_ms: 1.0,
                            settled_reads: 1,
                            blocks_decoded: 8,
                            bytes_fetched: 500,
                        },
                        ObservedReaderIteration {
                            start_ns: 3_100_000,
                            end_ns: 4_000_000,
                            latency_ms: 0.9,
                            settled_reads: 1,
                            blocks_decoded: 32,
                            bytes_fetched: 2_000,
                        },
                    ],
                },
                RawWorkerOutput {
                    worker_index: 1,
                    iterations: vec![ObservedReaderIteration {
                        start_ns: 3_500_000,
                        end_ns: 4_500_000,
                        latency_ms: 1.0,
                        settled_reads: 1,
                        blocks_decoded: 64,
                        bytes_fetched: 4_000,
                    }],
                },
            ],
        );

        assert_eq!(summary.ready_workers, 2);
        assert_eq!(summary.overlapping_workers, 1);
        assert_eq!(summary.completed_transactions, 1);
        assert_eq!(summary.blocks_decoded, 8);
        assert_eq!(summary.bytes_fetched, 500);
        assert_eq!(summary.per_reader_stats[1].completed_transactions, 0);
        assert_eq!(summary.per_reader_stats[1].blocks_per_second, 0.0);
    }

    #[tokio::test]
    async fn handshake_waits_for_delayed_worker_and_stops_before_post_writer_iteration()
    -> Result<(), crate::BenchError> {
        let window = Arc::new(WriterPhaseWindow::new());
        let (gate_tx, gate_rx) = watch::channel(WorkerGateSignal::Standby);
        let (ready_tx, ready_rx) = oneshot::channel();
        let (active_tx, active_rx) = oneshot::channel();
        let writer_finished = Arc::new(AtomicBool::new(false));
        let writer_finished_worker = Arc::clone(&writer_finished);

        let handle = tokio::spawn(run_handshake_worker_loop(
            0,
            WorkerHandshake {
                window: Arc::clone(&window),
                ready_tx,
                active_tx,
                gate_rx,
            },
            move |iter| {
                let finished_flag = Arc::clone(&writer_finished_worker);
                async move {
                    if iter == 0 {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        return Ok(IterationStats {
                            settled_reads: 1,
                            blocks_decoded: 100,
                            bytes_fetched: 4_096,
                        });
                    }
                    assert!(!finished_flag.load(Ordering::Acquire));
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    Ok(IterationStats {
                        settled_reads: 1,
                        blocks_decoded: 8,
                        bytes_fetched: 256,
                    })
                }
            },
        ));

        ready_rx.await.map_err(|_| {
            crate::postgres_segmented::database::candidate_error("worker dropped ready channel")
        })?;
        window.begin_writer_phase();
        let _ = gate_tx.send(WorkerGateSignal::Active);
        active_rx.await.map_err(|_| {
            crate::postgres_segmented::database::candidate_error("worker dropped active channel")
        })?;

        tokio::time::sleep(Duration::from_millis(12)).await;
        writer_finished.store(true, Ordering::Release);
        window.finish_writer_phase();
        let _ = gate_tx.send(WorkerGateSignal::Stop);

        let output = handle.await.map_err(|err| {
            crate::postgres_segmented::database::candidate_error(err.to_string())
        })??;
        let summary = aggregate_overlapping_outputs(1, window.window_bounds(), vec![output]);
        assert_eq!(summary.ready_workers, 1);
        assert_eq!(summary.overlapping_workers, 1);
        assert!(summary.completed_transactions >= 1);
        assert!(summary.blocks_decoded < 100);
        Ok(())
    }

    #[tokio::test]
    async fn readiness_failure_surfaces_worker_error_without_deadlock() {
        let window = Arc::new(WriterPhaseWindow::new());
        let (gate_tx, gate_rx) = watch::channel(WorkerGateSignal::Standby);
        let (ready_tx, ready_rx) = oneshot::channel();
        let (active_tx, _active_rx) = oneshot::channel();

        let handle = tokio::spawn(run_handshake_worker_loop(
            0,
            WorkerHandshake {
                window: Arc::clone(&window),
                ready_tx,
                active_tx,
                gate_rx,
            },
            |_iter| async {
                Err(crate::postgres_segmented::database::candidate_error(
                    "boom during warmup",
                ))
            },
        ));

        assert!(ready_rx.await.is_err());
        let err = collect_early_worker_error(&window, &gate_tx, vec![handle]).await;
        assert!(err.to_string().contains("boom during warmup"));
    }
}
