//! Sequential shielded range probes across published wallet reader generations.

use std::{num::NonZeroU32, path::PathBuf, sync::Arc, time::Instant};

use prost::bytes::Bytes;
use rustix::time::{ClockId, clock_gettime};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tonic::client::Grpc;
use zinder_core::{BlockHeight, BlockId, UnixTimestampMillis};
use zinder_ingest::{
    CanonicalFollower, CommitmentTreeSizes, RawBlobPolicy, follow_canonical_tip,
    position_canonical_block, prepare_canonical_block,
};
use zinder_runtime::{AuthenticatedChannel, ComposedReadiness, Readiness};
use zinder_store::{
    CanonicalBuildBlock, CanonicalBuildSubtreeRoot, CanonicalEventFence,
    CanonicalEventHistoryRequest, CanonicalLiveReplacement, CanonicalReorgPolicy,
    CanonicalReplacementBlock, CanonicalStoreRequirements, CompactBlockSpliceSelection,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbIoMode,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{RocksDbWalletFollowingStore, RocksDbWalletStore};

use super::{
    ActiveWriterPublicationConfig,
    chain_fixture::{
        AdvancingChainSource, ChainSpecConfig, GeneratedChain, TemplateStores, reader_budget,
        writer_budget,
    },
    mempool::{BenchmarkMempoolSurface, as_mempool_surface, create_tip_watcher},
    parity::open_raw_block_range,
    pipelines::{ModePaths, apply_projector_event, follow_config_for},
    runner::connect_channel,
    serving::{SupervisedGrpcServer, TwoGenWalletPairPublisher, WalletPairOpenConfig},
};
use crate::BenchError;

const BASE_HEIGHT: u32 = 60;
const APPENDS: u32 = 3;
const REORG_WINDOW: u32 = 48;
const HISTORICAL_START: u32 = 2;
const HISTORICAL_END: u32 = 9;

/// Workload for the shielded live-tail reuse benchmark.
#[derive(Clone, Debug)]
pub struct LiveTailReuseConfig {
    /// Number of tip range blocks, from 2 through 48.
    pub window_blocks: u32,
    /// Number of bidirectional rounds per published generation.
    pub rounds: NonZeroU32,
    /// Start each round with a descending request.
    pub descending_first: bool,
    /// Number of Orchard actions in each dense block.
    pub orchard_actions: NonZeroU32,
    /// Parent directory for disposable stores.
    pub scratch_dir: Option<PathBuf>,
}

/// Observations from three append generations and one same-height tip replacement.
#[derive(Debug, Serialize)]
pub struct LiveTailReuseReport {
    window_blocks: u32,
    rounds: NonZeroU32,
    descending_first: bool,
    orchard_actions: NonZeroU32,
    generations: Vec<Generation>,
}

#[derive(Debug, Serialize)]
struct Generation {
    replacement: bool,
    height: u32,
    hash: String,
    event_sequence: u64,
    commit_ns: u64,
    oracle_ns: u64,
    projector_ns: u64,
    publication_ns: u64,
    requests: Vec<RangeSample>,
    historical: RangeSample,
    cached_framed_bytes: usize,
    cached_frames: usize,
}

#[derive(Debug, Serialize)]
struct RangeSample {
    start: u32,
    end: u32,
    first_frame_ns: u64,
    completion_ns: u64,
    process_cpu_ns: u64,
    canonical_multiget_keys: u64,
    payload_bytes: usize,
}

struct RangeReader<'a> {
    grpc: Grpc<AuthenticatedChannel>,
    publisher: &'a Arc<TwoGenWalletPairPublisher>,
}

/// Runs shielded lightwalletd range reads on a Regtest wallet serving pair.
///
/// # Errors
///
/// Returns an error for invalid window bounds, failed store transitions, a
/// failed range, or a response whose raw frames differ from the canonical writer.
#[allow(
    clippy::too_many_lines,
    reason = "keeps the timed writer, publication, and request sequence together"
)]
pub async fn run_live_tail_reuse(
    config: &LiveTailReuseConfig,
) -> Result<LiveTailReuseReport, BenchError> {
    let (chain, replacement) = build_fixture(config)?;
    let io = RocksDbIoMode::Buffered;
    let template = TemplateStores::build(
        &chain,
        &ActiveWriterPublicationConfig {
            scratch_dir: config.scratch_dir.clone(),
            io_mode: io,
            ..ActiveWriterPublicationConfig::default()
        },
    )
    .await?;
    let paths = ModePaths::prepare(&template, config.scratch_dir.as_deref(), "tail-reuse")?;
    let (mut writer, mut stores, publisher) = TrialStores::open(&paths, &chain, io)?;
    let initial_epoch = publisher.query().capture_pair().chain_epoch();
    let (_tip_watcher_tx, tip_watcher) = create_tip_watcher(initial_epoch.id);
    let server = SupervisedGrpcServer::spawn_wallet_serving(
        publisher.query(),
        as_mempool_surface(BenchmarkMempoolSurface::new(initial_epoch)),
        tip_watcher,
    )
    .await?;
    let mut reader = RangeReader {
        grpc: Grpc::new(connect_channel(server.addr).await?)
            .max_decoding_message_size(16 * 1024 * 1024),
        publisher: &publisher,
    };

    let historical = oracle(&writer, HISTORICAL_START, HISTORICAL_END)?;
    // Establish a populated prior generation before measuring invalidation.
    reader
        .sample(
            BASE_HEIGHT,
            BASE_HEIGHT - config.window_blocks + 1,
            &oracle(&writer, BASE_HEIGHT - config.window_blocks + 1, BASE_HEIGHT)?,
        )
        .await?;
    let mut generations = Vec::new();
    for offset in 1..=APPENDS + 1 {
        let replacing = offset > APPENDS;
        let tip = BlockHeight::new(BASE_HEIGHT + offset.min(APPENDS));
        let top = tip.value();
        let floor = top - config.window_blocks + 1;
        let clock = Instant::now();
        let active_chain = if replacing { &replacement } else { &chain };
        writer = commit(writer, active_chain, tip, replacing).await?;
        let commit_ns = nanoseconds(clock.elapsed());
        let fence = writer.event_fence();
        if fence.visible_tip() != active_chain.block_id(tip)? {
            return Err(BenchError::canonical_read(
                "writer did not reach the expected tip",
            ));
        }
        let clock = Instant::now();
        let expected = oracle(&writer, floor, top)?;
        let oracle_ns = nanoseconds(clock.elapsed());
        let (projector_ns, publication_ns) = stores.publish(&publisher, fence).await?;
        let requests = reader.rounds(config, floor, top, &expected).await?;
        let historical = reader
            .sample(HISTORICAL_END, HISTORICAL_START, &historical)
            .await?;
        let (cached_frames, cached_framed_bytes) = reader.cached_frames(floor, &expected).await?;
        generations.push(Generation {
            replacement: replacing,
            height: top,
            hash: hex::encode(fence.visible_tip().hash.as_bytes()),
            event_sequence: fence.chain_event_sequence(),
            commit_ns,
            oracle_ns,
            projector_ns,
            publication_ns,
            requests,
            historical,
            cached_frames,
            cached_framed_bytes,
        });
    }
    drop(reader);
    server.shutdown().await?;
    Ok(LiveTailReuseReport {
        window_blocks: config.window_blocks,
        rounds: config.rounds,
        descending_first: config.descending_first,
        orchard_actions: config.orchard_actions,
        generations,
    })
}

fn build_fixture(
    config: &LiveTailReuseConfig,
) -> Result<(GeneratedChain, GeneratedChain), BenchError> {
    if !(2..=REORG_WINDOW).contains(&config.window_blocks) {
        return Err(BenchError::invalid_argument(
            "window-blocks must be between 2 and 48",
        ));
    }
    let actions = config.orchard_actions.get();
    let replacement_actions = actions.checked_add(1).ok_or_else(|| {
        BenchError::invalid_argument("replacement Orchard action count overflows")
    })?;
    let spec = ChainSpecConfig {
        base_blocks: BASE_HEIGHT,
        live_blocks: APPENDS,
        reorg_window_blocks: REORG_WINDOW,
        dense_block_cadence: 1,
        dense_txs_per_block: 1,
        dense_orchard_actions_per_tx: actions,
    };
    Ok((
        GeneratedChain::build(spec)?,
        GeneratedChain::build_with_tip_actions(spec, replacement_actions)?,
    ))
}

struct TrialStores {
    projector: RocksDbCanonicalSecondary,
    wallet: RocksDbWalletFollowingStore,
}

impl TrialStores {
    fn open(
        paths: &ModePaths,
        chain: &GeneratedChain,
        io: RocksDbIoMode,
    ) -> Result<(RocksDbCanonicalStore, Self, Arc<TwoGenWalletPairPublisher>), BenchError> {
        let reorg = CanonicalReorgPolicy::new(REORG_WINDOW)?;
        let writer = RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
            &paths.canonical_dir,
            &chain.activations,
            RawBlobRetention::All,
            reorg,
            writer_budget(io),
        )?;
        let projector = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            &paths.canonical_dir,
            &paths.projector_sec_dir,
            chain.network,
            CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            reorg,
            reader_budget(io),
        )?;
        let wallet = RocksDbWalletStore::open_ready_for_following(
            &paths.wallet_dir,
            chain.network,
            writer_budget(io),
        )?;
        let publisher = TwoGenWalletPairPublisher::open(WalletPairOpenConfig {
            canonical_dir: &paths.canonical_dir,
            wallet_dir: &paths.wallet_dir,
            secondary_dirs: &paths.canonical_sec_dirs,
            wallet_secondary_dirs: &paths.wallet_sec_dirs,
            reorg_window_blocks: REORG_WINDOW,
            budget: reader_budget(io),
        })?;
        Ok((writer, Self { projector, wallet }, publisher))
    }

    async fn publish(
        &mut self,
        publisher: &Arc<TwoGenWalletPairPublisher>,
        fence: CanonicalEventFence,
    ) -> Result<(u64, u64), BenchError> {
        let project = Instant::now();
        self.projector.try_catch_up_following()?;
        let cursor =
            WalletCanonicalSourceIdentity::from_ready_evidence(self.wallet.ready_evidence())
                .source_position()
                .event_cursor
                .as_bytes();
        let events = self
            .projector
            .canonical_event_history(CanonicalEventHistoryRequest::new(
                Some(&cursor),
                NonZeroU32::new(2).unwrap_or(NonZeroU32::MIN),
            ))?;
        let [event] = events.as_slice() else {
            return Err(BenchError::canonical_read(
                "expected one wallet projection transition",
            ));
        };
        let epoch = self.projector.chain_epoch_at(event.resulting_epoch_id())?;
        let settled = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
        apply_projector_event(&self.projector, &mut self.wallet, *event, settled)?;
        let projector_ns = nanoseconds(project.elapsed());
        let publish = Instant::now();
        publisher.try_catch_up_and_publish().await?;
        let publication_ns = nanoseconds(publish.elapsed());
        if publisher.query().capture_pair().canonical_fence() != fence {
            return Err(BenchError::canonical_read(
                "wallet reader published a different canonical fence",
            ));
        }
        Ok((projector_ns, publication_ns))
    }
}

async fn commit(
    writer: RocksDbCanonicalStore,
    chain: &GeneratedChain,
    tip: BlockHeight,
    replacing: bool,
) -> Result<RocksDbCanonicalStore, BenchError> {
    if replacing {
        return replace_tip(writer, chain, tip);
    }
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let source = AdvancingChainSource::new(chain, tip);
    let follower = CanonicalFollower::new(
        &source,
        Arc::clone(&chain.activations),
        follow_config_for(tip),
        &readiness,
        &cancel,
    );
    Ok(follow_canonical_tip(writer, follower).await?)
}

fn replace_tip(
    writer: RocksDbCanonicalStore,
    chain: &GeneratedChain,
    tip: BlockHeight,
) -> Result<RocksDbCanonicalStore, BenchError> {
    let checkpoint = chain
        .checkpoints
        .get(&tip)
        .cloned()
        .ok_or_else(|| BenchError::fixture_format("missing replacement checkpoint"))?;
    let predecessor = chain
        .checkpoints
        .get(&BlockHeight::new(tip.value() - 1))
        .ok_or_else(|| BenchError::fixture_format("missing replacement parent checkpoint"))?;
    let source = chain
        .blocks
        .get(&tip)
        .ok_or_else(|| BenchError::fixture_format("missing replacement block"))?;
    let prepared = prepare_canonical_block(source, &chain.activations, RawBlobPolicy::All)?;
    let mut sizes = CommitmentTreeSizes::from_tip_metadata(predecessor.tip_metadata());
    let position = position_canonical_block(prepared, &mut sizes)?;
    let block = CanonicalBuildBlock {
        facts: position.facts,
        replay_envelope: position.replay_envelope,
        compact_block: position.compact_block,
        tip_metadata: position.tip_metadata,
        tree_state_checkpoint: Some(checkpoint),
        transaction_blobs: position.retained_raw_blobs.transaction_blobs,
        block_blob: position.retained_raw_blobs.block_blob,
    };
    let roots = chain
        .subtrees
        .iter()
        .filter(|root| root.completing_block_height == tip)
        .map(|root| CanonicalBuildSubtreeRoot {
            protocol: root.protocol,
            subtree_index: root.subtree_index,
            root_hash: root.root_hash,
            completing_block_height: root.completing_block_height,
        })
        .collect();
    let replacement = CanonicalLiveReplacement::new(
        writer.event_fence(),
        vec![CanonicalReplacementBlock::new(block, roots)],
        UnixTimestampMillis::new(u64::from(source.block_time_seconds) * 1_000),
    );
    let (writer, _) = writer.commit_live_replacement(replacement, &chain.activations)?;
    Ok(writer)
}

fn oracle(writer: &RocksDbCanonicalStore, start: u32, end: u32) -> Result<Vec<Bytes>, BenchError> {
    (start..=end)
        .map(|height| {
            writer
                .encoded_compact_block_at(
                    BlockHeight::new(height),
                    CompactBlockSpliceSelection::DEFAULT_SHIELDED,
                )?
                .map(|frame| frame.payload())
                .ok_or_else(|| {
                    BenchError::canonical_read(format!("missing canonical oracle block {height}"))
                })
        })
        .collect()
}

impl RangeReader<'_> {
    async fn rounds(
        &mut self,
        config: &LiveTailReuseConfig,
        floor: u32,
        top: u32,
        expected: &[Bytes],
    ) -> Result<Vec<RangeSample>, BenchError> {
        let mut requests = Vec::new();
        let directions = if config.descending_first {
            [(top, floor), (floor, top)]
        } else {
            [(floor, top), (top, floor)]
        };
        for _ in 0..config.rounds.get() {
            for (start, end) in directions {
                requests.push(self.sample(start, end, expected).await?);
            }
        }
        Ok(requests)
    }

    async fn sample(
        &mut self,
        start: u32,
        end: u32,
        expected: &[Bytes],
    ) -> Result<RangeSample, BenchError> {
        let keys_before = self.publisher.canonical_multiget_keys()?;
        let mut frames = Vec::with_capacity(expected.len());
        let cpu_before = process_cpu_ns();
        let started = Instant::now();
        let mut stream = open_raw_block_range(&mut self.grpc, start, end).await?;
        let mut first_frame_ns = None;
        while let Some(frame) = stream
            .message()
            .await
            .map_err(|err| BenchError::canonical_read(err.to_string()))?
        {
            first_frame_ns.get_or_insert_with(|| nanoseconds(started.elapsed()));
            frames.push(frame);
        }
        let completion_ns = nanoseconds(started.elapsed());
        let process_cpu_ns = process_cpu_ns().saturating_sub(cpu_before);
        let canonical_multiget_keys = self
            .publisher
            .canonical_multiget_keys()?
            .saturating_sub(keys_before);
        let parity = if start <= end {
            frames.iter().eq(expected)
        } else {
            frames.iter().eq(expected.iter().rev())
        };
        if !parity {
            return Err(BenchError::canonical_read(format!(
                "raw frame mismatch for range {start}:{end}"
            )));
        }
        let first_frame_ns =
            first_frame_ns.ok_or_else(|| BenchError::canonical_read("range returned no frames"))?;
        Ok(RangeSample {
            start,
            end,
            first_frame_ns,
            completion_ns,
            process_cpu_ns,
            canonical_multiget_keys,
            payload_bytes: frames.iter().map(Bytes::len).sum(),
        })
    }

    async fn cached_frames(
        &mut self,
        floor: u32,
        expected: &[Bytes],
    ) -> Result<(usize, usize), BenchError> {
        let mut frames = 0;
        let mut bytes = 0;
        for (height, frame) in (floor..).zip(expected) {
            let witness = self
                .sample(height, height, std::slice::from_ref(frame))
                .await?;
            if witness.canonical_multiget_keys == 0 {
                frames += 1;
                bytes += frame.len() + zinder_proto::compat::lightwalletd::EncodedBlock::PREFIX_LEN;
            }
        }
        Ok((frames, bytes))
    }
}

fn nanoseconds(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn process_cpu_ns() -> u64 {
    let time = clock_gettime(ClockId::ProcessCPUTime);
    let secs = u64::try_from(time.tv_sec).unwrap_or_default();
    let nanos = u64::try_from(time.tv_nsec).unwrap_or_default();
    secs.saturating_mul(1_000_000_000).saturating_add(nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tip_replays_refill_after_append_and_same_height_replacement() -> Result<(), BenchError>
    {
        let report = run_live_tail_reuse(&LiveTailReuseConfig {
            window_blocks: 5,
            rounds: NonZeroU32::MIN,
            descending_first: true,
            orchard_actions: NonZeroU32::MIN,
            scratch_dir: None,
        })
        .await?;
        assert_eq!(report.generations.len(), 4);
        for (index, generation) in report.generations.iter().enumerate() {
            let [cold, warm] = generation.requests.as_slice() else {
                return Err(BenchError::canonical_read(
                    "expected one bidirectional round",
                ));
            };
            assert!(cold.start > cold.end);
            assert!(warm.start < warm.end);
            assert!(cold.canonical_multiget_keys >= 5);
            assert_eq!(warm.canonical_multiget_keys, 0);
            assert_eq!(generation.cached_frames, 5);
            assert!(generation.cached_framed_bytes > cold.payload_bytes);
            assert!(generation.historical.canonical_multiget_keys > 0);
            assert_eq!(generation.replacement, index == 3);
        }
        let [.., append, replacement] = report.generations.as_slice() else {
            return Err(BenchError::canonical_read(
                "expected append and replacement",
            ));
        };
        assert_eq!(replacement.height, append.height);
        assert_ne!(replacement.hash, append.hash);
        assert_eq!(replacement.event_sequence, append.event_sequence + 1);
        assert!(replacement.requests[0].payload_bytes > append.requests[0].payload_bytes);
        Ok(())
    }
}
