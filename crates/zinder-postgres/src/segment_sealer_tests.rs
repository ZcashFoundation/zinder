use tempfile::TempDir;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, SerializedBytesDigest,
    encode_canonical_block_replay,
};
use zinder_core::{
    BlockBlobArtifact, BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, ChainTipMetadata,
    CommitmentTreeCheckpoint, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlock,
    CompactChainMetadata, CompactSaplingOutput, CompactTransaction, CompactTransactionData,
    CompactTransparentOutput, LockTime, Network, PrivacyShape, ShieldedProtocol, SubtreeRootHash,
    SubtreeRootIndex, TransactionBlobArtifact, TransactionComponentCounts, TransactionId,
    TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
    TransactionVersion, UnixTimestampMillis, UnsupportedSection,
};
use zinder_segments::raw_block::MAX_RAW_SEGMENT_TX_ENTRIES;
use zinder_segments::{
    CoreBlockSplitMetrics, CoreSplitPolicy, CoreStrideSplitter, DEFAULT_SEGMENT_STRIDE_BLOCKS,
    RawBlockCodec, RawBlockSplitMetrics, RawBlockTransactionSlice, RawSplitPolicy,
    RawStrideSplitter, SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS, SplitSpan,
    SupplementCompressionCodec,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalBuildSubtreeRoot,
    CanonicalReorgPolicy, CanonicalStoreBuildPlan, DEFAULT_SETTLED_SEGMENT_BLOCKS,
    RawBlobRetention, RocksDbCanonicalBuilder, RocksDbResourceBudget, SEGMENTS_MANIFEST_FILE_NAME,
};
use zinder_testkit::{frontier_of_size, sample_regtest_upgrade_activations};

use super::{
    DEFAULT_MAX_SETTLED_SEGMENT_BYTES, SealBatchParams, SettledSegmentBlock, seal_settled_segments,
};

type TestOutcome<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq)]
struct CoreSegmentDigest {
    start_height: u32,
    end_height: u32,
    shielded_sha256: String,
    shielded_index_sha256: String,
    supplement_sha256: String,
    supplement_index_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RawSegmentDigest {
    start_height: u32,
    end_height: u32,
    raw_sha256: String,
    raw_index_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SegmentManifestSummary {
    core: Vec<CoreSegmentDigest>,
    raw: Vec<RawSegmentDigest>,
}

struct DenseChainSpec {
    start_height: u32,
    block_count: u32,
    raw_bytes_len: usize,
    sapling_outputs_per_block: usize,
}

fn deterministic_hash(tag: u8, height: u32) -> [u8; 32] {
    let mut bytes = [tag; 32];
    bytes[..4].copy_from_slice(&height.to_be_bytes());
    bytes[28..].copy_from_slice(&height.to_le_bytes());
    bytes
}

fn checkpoint_at(height: u32, sapling_size: u32) -> TestOutcome<CommitmentTreeCheckpoint> {
    let sapling = if sapling_size == 0 {
        CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)
    } else {
        frontier_of_size(ShieldedProtocol::Sapling, sapling_size)?
    };
    let frontiers = CommitmentTreeFrontiers::from_validated_parts(
        Some(sapling),
        Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
        Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
    )?;
    Ok(CommitmentTreeCheckpoint::new(
        BlockId::new(
            BlockHeight::new(height),
            BlockHash::from_bytes(deterministic_hash(0x11, height)),
        ),
        1_700_000_000 + height,
        frontiers,
    ))
}

fn sample_tx_facts(
    tx_id: TransactionId,
    raw_bytes: &[u8],
    sapling_outputs: u32,
) -> CanonicalTransactionFacts {
    let mut counts = TransactionComponentCounts::EMPTY;
    counts.sapling_output_count = sapling_outputs;
    counts.transparent_output_count = 1;
    counts.transparent_output_size_bytes = 16;
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id: tx_id,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::Unsupported {
                effective_version: 0,
                version_group_id: None,
            },
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: u32::try_from(raw_bytes.len()).unwrap_or(u32::MAX),
            counts,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: PrivacyShape::Unclassified,
            is_coinbase: false,
            unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(raw_bytes),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
        transparent_inputs: Vec::new(),
        transparent_outputs: Vec::new(),
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    }
}

fn build_dense_compact_block(
    block_id: BlockId,
    parent_hash: BlockHash,
    tx_id: TransactionId,
    cumulative_sapling_size: u32,
    sapling_outputs_per_block: usize,
) -> TestOutcome<CompactBlock> {
    let height = block_id.height.value();
    let mut sapling_outputs = Vec::with_capacity(sapling_outputs_per_block);
    for idx in 0..sapling_outputs_per_block {
        let seed = u8::try_from((idx + usize::try_from(height)?) % 251)?;
        sapling_outputs.push(CompactSaplingOutput {
            commitment: [seed; 32],
            ephemeral_key: [seed.wrapping_add(1); 32],
            ciphertext: [seed.wrapping_add(2); 52],
        });
    }
    let compact_tx = CompactTransaction {
        index: 0,
        transaction_id: tx_id,
        data: CompactTransactionData {
            fee_zat: Some(1_000),
            sapling_outputs,
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 50_000,
                script_pub_key: vec![0x76, 0xa9, 0x14, 0xaa, 0xbb, 0x88, 0xac],
            }],
            ..CompactTransactionData::default()
        },
    };
    Ok(CompactBlock::new(
        block_id,
        parent_hash,
        1_700_000_000 + height,
        vec![compact_tx],
        CompactChainMetadata {
            sapling_commitment_tree_size: cumulative_sapling_size,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?)
}

fn build_dense_block(
    height: u32,
    cumulative_sapling_size: u32,
    spec: &DenseChainSpec,
    retention: RawBlobRetention,
    is_tip: bool,
) -> TestOutcome<(CanonicalBuildBlock, SettledSegmentBlock)> {
    let block_height = BlockHeight::new(height);
    let block_hash = BlockHash::from_bytes(deterministic_hash(0x11, height));
    let parent_hash = BlockHash::from_bytes(deterministic_hash(0x11, height - 1));
    let tx_id = TransactionId::from_bytes(deterministic_hash(0x22, height));
    let raw_len = spec.raw_bytes_len.max(64);
    let raw_block_bytes = vec![0_u8; raw_len];
    let raw_tx_slice = RawBlockTransactionSlice::new(0, u32::try_from(raw_len)?);
    let compact_block = build_dense_compact_block(
        BlockId::new(block_height, block_hash),
        parent_hash,
        tx_id,
        cumulative_sapling_size,
        spec.sapling_outputs_per_block,
    )?;

    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            block_height,
            block_hash,
            parent_hash,
            [3; 32],
            [4; 32],
            i64::from(1_700_000_000 + height),
            0x1d00_ffff,
            [5; 32],
            4,
            u64::try_from(raw_len)?,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&raw_block_bytes),
        transactions: vec![sample_tx_facts(
            tx_id,
            &raw_block_bytes,
            u32::try_from(spec.sapling_outputs_per_block)?,
        )],
    };
    let replay_envelope = encode_canonical_block_replay(
        &facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    let (block_blob, transaction_blobs, pg_raw_bytes, pg_raw_slices) = match retention {
        RawBlobRetention::None => (None, Vec::new(), None, None),
        RawBlobRetention::All => (
            Some(BlockBlobArtifact::new(
                block_height,
                block_hash,
                parent_hash,
                raw_block_bytes.clone(),
            )),
            vec![TransactionBlobArtifact::new(
                TransactionLocation::new(tx_id, block_height, block_hash, 0),
                raw_block_bytes.clone(),
            )],
            Some(raw_block_bytes),
            Some(vec![raw_tx_slice]),
        ),
    };
    let tree_state_checkpoint = is_tip
        .then(|| checkpoint_at(height, cumulative_sapling_size))
        .transpose()?;
    let build_block = CanonicalBuildBlock {
        proof_input: None,
        facts: facts.clone(),
        compact_block: compact_block.clone(),
        replay_envelope,
        block_blob,
        transaction_blobs,
        tree_state_checkpoint,
        tip_metadata: ChainTipMetadata::new(cumulative_sapling_size, 0, 0),
    };
    let pg_block = SettledSegmentBlock {
        block_digest: facts.digest(CanonicalBlockFactsDigestVersion::CURRENT),
        facts,
        compact_block,
        raw_block_bytes: pg_raw_bytes,
        raw_tx_slices: pg_raw_slices,
    };
    Ok((build_block, pg_block))
}

fn build_dense_chain(
    spec: &DenseChainSpec,
    retention: RawBlobRetention,
) -> TestOutcome<(
    CommitmentTreeCheckpoint,
    Vec<CanonicalBuildBlock>,
    Vec<SettledSegmentBlock>,
)> {
    let checkpoint = checkpoint_at(spec.start_height - 1, 0)?;
    let settled_end = spec.start_height + spec.block_count - 1;
    let tip_height = settled_end + 1;
    let mut rocksdb_blocks = Vec::with_capacity(usize::try_from(spec.block_count + 1)?);
    let mut pg_blocks = Vec::with_capacity(usize::try_from(spec.block_count)?);
    let mut cumulative_sapling = 0_u32;
    for height in spec.start_height..=settled_end {
        cumulative_sapling =
            cumulative_sapling.saturating_add(u32::try_from(spec.sapling_outputs_per_block)?);
        let (build_block, pg_block) =
            build_dense_block(height, cumulative_sapling, spec, retention, false)?;
        rocksdb_blocks.push(build_block);
        pg_blocks.push(pg_block);
    }
    // One live-tail block above the settled boundary satisfies reorg_window = 1 while
    // sealing the entire [start_height..=settled_end] span on RocksDB.
    let tail_spec = DenseChainSpec {
        start_height: tip_height,
        block_count: 1,
        raw_bytes_len: 64,
        sapling_outputs_per_block: 1,
    };
    cumulative_sapling = cumulative_sapling.saturating_add(1);
    let (tail_block, _) =
        build_dense_block(tip_height, cumulative_sapling, &tail_spec, retention, true)?;
    rocksdb_blocks.push(tail_block);
    Ok((checkpoint, rocksdb_blocks, pg_blocks))
}

fn parse_rocksdb_manifest(store_path: &std::path::Path) -> TestOutcome<SegmentManifestSummary> {
    let manifest_bytes = std::fs::read(store_path.join(SEGMENTS_MANIFEST_FILE_NAME))?;
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes)?;
    let core = manifest["entries"]
        .as_array()
        .ok_or("manifest missing entries")?
        .iter()
        .map(|entry| -> TestOutcome<CoreSegmentDigest> {
            Ok(CoreSegmentDigest {
                start_height: u32::try_from(
                    entry["start_height"].as_u64().ok_or("missing start")?,
                )?,
                end_height: u32::try_from(
                    entry["end_block"]["height"].as_u64().ok_or("missing end")?,
                )?,
                shielded_sha256: entry["shielded_identity"]["sha256"]
                    .as_str()
                    .ok_or("missing shielded sha256")?
                    .to_owned(),
                shielded_index_sha256: entry["shielded_identity"]["index_sha256"]
                    .as_str()
                    .ok_or("missing shielded index_sha256")?
                    .to_owned(),
                supplement_sha256: entry["supplement_identity"]["sha256"]
                    .as_str()
                    .ok_or("missing supplement sha256")?
                    .to_owned(),
                supplement_index_sha256: entry["supplement_identity"]["index_sha256"]
                    .as_str()
                    .ok_or("missing supplement index_sha256")?
                    .to_owned(),
            })
        })
        .collect::<TestOutcome<Vec<_>>>()?;
    let raw = manifest["raw_block_entries"]
        .as_array()
        .ok_or("manifest missing raw_block_entries")?
        .iter()
        .map(|entry| -> TestOutcome<RawSegmentDigest> {
            Ok(RawSegmentDigest {
                start_height: u32::try_from(
                    entry["start_height"].as_u64().ok_or("missing raw start")?,
                )?,
                end_height: u32::try_from(
                    entry["end_block"]["height"]
                        .as_u64()
                        .ok_or("missing raw end")?,
                )?,
                raw_sha256: entry["sha256"]
                    .as_str()
                    .ok_or("missing raw sha256")?
                    .to_owned(),
                raw_index_sha256: entry["index_sha256"]
                    .as_str()
                    .ok_or("missing raw index_sha256")?
                    .to_owned(),
            })
        })
        .collect::<TestOutcome<Vec<_>>>()?;
    Ok(SegmentManifestSummary { core, raw })
}

fn seal_on_rocksdb(
    checkpoint: CommitmentTreeCheckpoint,
    blocks: Vec<CanonicalBuildBlock>,
    retention: RawBlobRetention,
) -> TestOutcome<SegmentManifestSummary> {
    let activations = sample_regtest_upgrade_activations();
    let first_height = blocks
        .first()
        .ok_or("empty block batch")?
        .facts
        .block_header
        .height;
    let settled_header = &blocks
        .get(blocks.len().saturating_sub(2))
        .ok_or("missing settled tip block")?
        .facts
        .block_header;
    let settled_tip = BlockId::new(settled_header.height, settled_header.block_hash);
    let tip_header = &blocks.last().ok_or("empty block batch")?.facts.block_header;
    let build_tip = BlockId::new(tip_header.height, tip_header.block_hash);
    let tip_checkpoint = blocks
        .last()
        .and_then(|block| block.tree_state_checkpoint.clone())
        .ok_or("missing tip checkpoint")?;
    let plan = CanonicalStoreBuildPlan::checkpointed(
        &activations,
        checkpoint,
        build_tip,
        retention,
        CanonicalReorgPolicy::new(1)?,
    )?;
    let dir = TempDir::new()?;
    let store_path = dir.path().join("canonical");
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        &store_path,
        plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    builder.bulk_load_blocks(
        &activations,
        blocks.into_iter().map(Ok::<_, std::io::Error>),
    )?;
    let mut roots = Vec::new();
    for range in builder.required_subtree_root_ranges()? {
        for offset in 0..range.max_entries.get() {
            let idx = range.start_index.value().saturating_add(offset);
            roots.push(CanonicalBuildSubtreeRoot {
                protocol: range.protocol,
                subtree_index: SubtreeRootIndex::new(idx),
                root_hash: SubtreeRootHash::from_bytes(deterministic_hash(0x44, idx)),
                completing_block_height: first_height,
            });
        }
    }
    builder.load_subtree_roots(roots)?;
    builder.confirm_source_tip_checkpoint(&tip_checkpoint)?;
    let validated = builder.prepare_trusted_fresh_publication()?;
    let prepared = validated.prepare_baseline(CanonicalBaselinePublication {
        settled_tip,
        created_at: UnixTimestampMillis::new(1_700_000_010_000),
    })?;
    let _published = validated.publish_baseline(prepared)?;
    parse_rocksdb_manifest(&store_path)
}

async fn seal_on_postgres(
    blocks: Vec<SettledSegmentBlock>,
    retention: RawBlobRetention,
) -> TestOutcome<SegmentManifestSummary> {
    let initial_seq =
        CanonicalBlockFactsSequenceDigestBuilder::new(CanonicalBlockFactsSequenceDigestVersion::V1)
            .finish();
    let (batches, _) = seal_settled_segments(
        SealBatchParams {
            network: Network::ZcashRegtest,
            raw_blob_retention: retention,
            segment_blocks: DEFAULT_SETTLED_SEGMENT_BLOCKS,
            max_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            preceding_sequence_digest: initial_seq,
        },
        blocks,
    )
    .await?;
    let core = batches
        .core_bundles
        .into_iter()
        .map(|bundle| CoreSegmentDigest {
            start_height: bundle.start_height.value(),
            end_height: bundle.end_block.height.value(),
            shielded_sha256: hex::encode(bundle.shielded.file_sha256),
            shielded_index_sha256: hex::encode(bundle.shielded.index_sha256),
            supplement_sha256: hex::encode(bundle.supplement.file_sha256),
            supplement_index_sha256: hex::encode(bundle.supplement.index_sha256),
        })
        .collect();
    let raw = batches
        .raw_bundles
        .into_iter()
        .map(|bundle| RawSegmentDigest {
            start_height: bundle.start_height.value(),
            end_height: bundle.end_block.height.value(),
            raw_sha256: hex::encode(bundle.raw_block.file_sha256),
            raw_index_sha256: hex::encode(bundle.raw_block.index_sha256),
        })
        .collect();
    Ok(SegmentManifestSummary { core, raw })
}

async fn assert_cross_engine_parity(
    spec: &DenseChainSpec,
    expected_core_segments: usize,
    expected_raw_segments_when_all: usize,
) -> TestOutcome {
    let (cp_all, rocks_all_blocks, pg_all_blocks) = build_dense_chain(spec, RawBlobRetention::All)?;
    let rocks_none_blocks: Vec<CanonicalBuildBlock> = rocks_all_blocks
        .iter()
        .map(|block| CanonicalBuildBlock {
            proof_input: block.proof_input.clone(),
            facts: block.facts.clone(),
            compact_block: block.compact_block.clone(),
            replay_envelope: block.replay_envelope.clone(),
            block_blob: None,
            transaction_blobs: Vec::new(),
            tree_state_checkpoint: block.tree_state_checkpoint.clone(),
            tip_metadata: block.tip_metadata,
        })
        .collect();
    let pg_none_blocks: Vec<SettledSegmentBlock> = pg_all_blocks
        .iter()
        .map(|block| SettledSegmentBlock {
            block_digest: block.block_digest,
            facts: block.facts.clone(),
            compact_block: block.compact_block.clone(),
            raw_block_bytes: None,
            raw_tx_slices: None,
        })
        .collect();

    let rocks_none = seal_on_rocksdb(cp_all.clone(), rocks_none_blocks, RawBlobRetention::None)?;
    let rocks_all = seal_on_rocksdb(cp_all, rocks_all_blocks, RawBlobRetention::All)?;
    let pg_none = seal_on_postgres(pg_none_blocks, RawBlobRetention::None).await?;
    let pg_all = seal_on_postgres(pg_all_blocks, RawBlobRetention::All).await?;

    assert_eq!(rocks_none.core.len(), expected_core_segments);
    assert_eq!(rocks_none.core, rocks_all.core);
    assert_eq!(rocks_none.core, pg_none.core);
    assert_eq!(rocks_none.core, pg_all.core);

    assert_eq!(rocks_none.raw, Vec::new());
    assert_eq!(pg_none.raw, Vec::new());
    assert_eq!(rocks_all.raw.len(), expected_raw_segments_when_all);
    assert_eq!(rocks_all.raw, pg_all.raw);
    Ok(())
}

#[tokio::test]
async fn cross_engine_sealing_matches_on_dense_raw_128_mib_and_non_aligned_checkpoint()
-> TestOutcome {
    // 10 blocks x 15 MiB = 150 MiB raw (> 128 MiB cap), starting at non-aligned height 4_087.
    let spec = DenseChainSpec {
        start_height: 4_087,
        block_count: 10,
        raw_bytes_len: 15 * 1024 * 1024,
        sapling_outputs_per_block: 4,
    };
    assert_cross_engine_parity(&spec, 1, 2).await
}

#[tokio::test]
async fn cross_engine_sealing_matches_on_dense_shielded_128_mib_rollover() -> TestOutcome {
    // 96 blocks x ~1.5 MiB shielded outputs (~144 MiB > 128 MiB cap), non-aligned start 4_001.
    let spec = DenseChainSpec {
        start_height: 4_001,
        block_count: 96,
        raw_bytes_len: 256,
        sapling_outputs_per_block: 12_000,
    };
    assert_cross_engine_parity(&spec, 2, 1).await
}

#[test]
fn raw_stride_splitter_rolls_over_at_max_raw_segment_tx_entries() -> TestOutcome {
    let mut core_splitter = CoreStrideSplitter::new(CoreSplitPolicy {
        segment_blocks: DEFAULT_SEGMENT_STRIDE_BLOCKS,
        max_shielded_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
        max_supplement_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
        include_supplement: true,
        supplement_chunk_blocks: SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS,
        supplement_codec: SupplementCompressionCodec::Zstd,
    })?;
    let tx_cap = 100_000_u64.min(u64::try_from(MAX_RAW_SEGMENT_TX_ENTRIES)?);
    let mut raw_splitter = RawStrideSplitter::new(RawSplitPolicy {
        segment_blocks: DEFAULT_SEGMENT_STRIDE_BLOCKS,
        max_raw_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
        max_raw_tx_entries: tx_cap,
        raw_codec: RawBlockCodec::Zstd,
    })?;
    let mut core_spans = Vec::new();
    let mut raw_spans = Vec::new();
    let per_block_txs = (tx_cap / 3) + 1;

    for height in 4_090..=4_096_u32 {
        let block_height = BlockHeight::new(height);
        let core_step = core_splitter.push_block(CoreBlockSplitMetrics {
            height: block_height,
            shielded_payload_bytes: 512,
            supplement_uncompressed_bytes: 128,
        })?;
        if let Some(rollover) = core_step.rollover {
            core_spans.push(rollover);
        }
        if let Some(completed) = core_step.completed {
            core_spans.push(completed);
        }
        let raw_step = raw_splitter.push_block(RawBlockSplitMetrics {
            height: block_height,
            raw_block_bytes: 1_024,
            raw_tx_entries: per_block_txs,
        })?;
        if let Some(rollover) = raw_step.rollover {
            raw_spans.push(rollover);
        }
        if let Some(completed) = raw_step.completed {
            raw_spans.push(completed);
        }
    }
    if let Some(tail) = core_splitter.finish_partial() {
        core_spans.push(tail);
    }
    if let Some(tail) = raw_splitter.finish_partial() {
        raw_spans.push(tail);
    }
    assert_eq!(
        core_spans,
        vec![SplitSpan {
            start_height: BlockHeight::new(4_090),
            end_height: BlockHeight::new(4_096),
        }]
    );
    assert_eq!(
        raw_spans,
        vec![
            SplitSpan {
                start_height: BlockHeight::new(4_090),
                end_height: BlockHeight::new(4_091),
            },
            SplitSpan {
                start_height: BlockHeight::new(4_092),
                end_height: BlockHeight::new(4_093),
            },
            SplitSpan {
                start_height: BlockHeight::new(4_094),
                end_height: BlockHeight::new(4_095),
            },
            SplitSpan {
                start_height: BlockHeight::new(4_096),
                end_height: BlockHeight::new(4_096),
            },
        ]
    );
    Ok(())
}
