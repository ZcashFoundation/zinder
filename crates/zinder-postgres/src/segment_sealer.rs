//! Settled segment builder (`ZSHRNG01`, `ZSTSUP01`, decoupled `ZSBLKB01`) and
//! concurrent blob-store uploader.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use tempfile::{NamedTempFile, TempDir};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder,
};
use zinder_core::{BlockHeight, BlockId, CompactBlock, Network};
use zinder_segment_store::{SegmentBlobKey, SegmentBlobStore};
use zinder_segments::{
    CoreSplitPolicy, CoreStrideSplitter,
    DEFAULT_MAX_SETTLED_SEGMENT_BYTES as SEGMENTS_DEFAULT_MAX_BYTES, RawBlockCodec,
    RawBlockSplitMetrics, RawBlockTransactionSlice, RawSplitPolicy, RawStrideSplitter,
    SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS, SplitSpan, SupplementCompressionCodec,
};
use zinder_store::{
    RawBlobRetention, RawBlockSegmentIdentity, SettledRawBlockSegmentWriter,
    SettledShieldedSegmentWriter, SettledSupplementSegmentWriteOptions,
    SettledSupplementSegmentWriter, ShieldedSegmentIdentity, SupplementSegmentIdentity,
    core_block_split_metrics, encode_compact_block_artifact,
};

use crate::PostgresStoreError;
use crate::encoding::{MODULE_SHIELDED, MODULE_SUPPLEMENT};

/// Default per-blob size cap (`128 MiB`) before rolling over a settled segment span.
pub const DEFAULT_MAX_SETTLED_SEGMENT_BYTES: u64 = SEGMENTS_DEFAULT_MAX_BYTES;

/// One verified settled block ready for sealing into immutable segment blobs.
#[derive(Clone, Debug)]
pub(crate) struct SettledSegmentBlock {
    pub(crate) facts: CanonicalBlockFacts,
    pub(crate) compact_block: CompactBlock,
    pub(crate) block_digest: CanonicalBlockFactsDigest,
    pub(crate) raw_block_bytes: Option<Vec<u8>>,
    pub(crate) raw_tx_slices: Option<Vec<RawBlockTransactionSlice>>,
}

/// Content-addressed artifact bytes and triple-SHA256 pin for one segment blob.
#[derive(Clone, Debug)]
pub(crate) struct SealedBlobArtifact {
    pub(crate) key: SegmentBlobKey,
    pub(crate) file_sha256: [u8; 32],
    pub(crate) index_sha256: [u8; 32],
    pub(crate) byte_len: u64,
    pub(crate) bytes: Bytes,
}

/// One sealed core settled segment interval (`[start_height, end_height]`).
#[derive(Clone, Debug)]
pub(crate) struct SealedSegmentBundle {
    pub(crate) start_height: BlockHeight,
    pub(crate) end_block: BlockId,
    pub(crate) segment_blocks: u32,
    pub(crate) modules_mask: i32,
    pub(crate) shielded: SealedBlobArtifact,
    pub(crate) supplement: SealedBlobArtifact,
    pub(crate) end_sequence_digest: CanonicalBlockFactsSequenceDigest,
}

/// One sealed decoupled `ZSBLKB01` raw-block segment interval.
#[derive(Clone, Debug)]
pub(crate) struct SealedRawBlockBundle {
    pub(crate) start_height: BlockHeight,
    pub(crate) end_block: BlockId,
    pub(crate) segment_blocks: u32,
    pub(crate) raw_block: SealedBlobArtifact,
}

/// Paired core and decoupled raw-block segment batches returned by [`seal_settled_segments`].
#[derive(Clone, Debug, Default)]
pub(crate) struct SealedSegmentBatches {
    pub(crate) core_bundles: Vec<SealedSegmentBundle>,
    pub(crate) raw_bundles: Vec<SealedRawBlockBundle>,
}

impl SealedSegmentBatches {
    pub(crate) fn is_empty(&self) -> bool {
        self.core_bundles.is_empty() && self.raw_bundles.is_empty()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SealBatchParams {
    pub(crate) network: Network,
    pub(crate) raw_blob_retention: RawBlobRetention,
    pub(crate) segment_blocks: u32,
    pub(crate) max_segment_bytes: u64,
    pub(crate) preceding_sequence_digest: CanonicalBlockFactsSequenceDigest,
}

/// Seals `blocks` on a blocking worker using the shared deterministic
/// [`CoreStrideSplitter`] and [`RawStrideSplitter`].
pub(crate) async fn seal_settled_segments(
    params: SealBatchParams,
    blocks: Vec<SettledSegmentBlock>,
) -> Result<(SealedSegmentBatches, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    if blocks.is_empty() {
        return Ok((
            SealedSegmentBatches::default(),
            params.preceding_sequence_digest,
        ));
    }
    tokio::task::spawn_blocking(move || seal_batches_sync(params, &blocks))
        .await
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("segment sealer worker panicked or aborted: {err}"),
        })?
}

/// Uploads every core (`ZSHRNG01`, `ZSTSUP01`) and decoupled raw-block (`ZSBLKB01`)
/// blob concurrently and idempotently before Postgres catalog rows commit.
pub(crate) async fn upload_sealed_bundles(
    blob_store: &Arc<dyn SegmentBlobStore>,
    batches: &SealedSegmentBatches,
) -> Result<(), PostgresStoreError> {
    let upload_core = async {
        for bundle in &batches.core_bundles {
            tokio::try_join!(
                upload_one_blob(blob_store, &bundle.shielded),
                upload_one_blob(blob_store, &bundle.supplement),
            )?;
        }
        Ok::<(), PostgresStoreError>(())
    };
    let upload_raw = async {
        for raw_bundle in &batches.raw_bundles {
            upload_one_blob(blob_store, &raw_bundle.raw_block).await?;
        }
        Ok::<(), PostgresStoreError>(())
    };
    tokio::try_join!(upload_core, upload_raw)?;
    Ok(())
}

async fn upload_one_blob(
    blob_store: &Arc<dyn SegmentBlobStore>,
    artifact: &SealedBlobArtifact,
) -> Result<(), PostgresStoreError> {
    blob_store
        .put(artifact.key, artifact.bytes.clone())
        .await
        .map_err(|source| PostgresStoreError::SegmentStore {
            operation: "uploading sealed segment blob",
            source,
        })
}

fn seal_batches_sync(
    params: SealBatchParams,
    blocks: &[SettledSegmentBlock],
) -> Result<(SealedSegmentBatches, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    let first_height = blocks
        .first()
        .map(|blk| blk.facts.block_header.height)
        .ok_or_else(|| PostgresStoreError::SegmentCodec {
            reason: "cannot seal empty settled block batch".to_owned(),
        })?;
    let core_spans = plan_core_spans(params, blocks)?;
    let raw_spans = match params.raw_blob_retention {
        RawBlobRetention::All => plan_raw_spans(params, blocks)?,
        RawBlobRetention::None => Vec::new(),
    };

    let scratch_dir = TempDir::new().map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("creating segment staging directory failed: {err}"),
    })?;
    let mut seq_builder = CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(
        params.preceding_sequence_digest,
    );
    let mut core_bundles = Vec::with_capacity(core_spans.len());
    for span in core_spans {
        let slice = slice_for_span(blocks, first_height, span)?;
        core_bundles.push(seal_core_span(
            scratch_dir.path(),
            params,
            slice,
            &mut seq_builder,
        )?);
    }

    let mut raw_bundles = Vec::with_capacity(raw_spans.len());
    for span in raw_spans {
        let slice = slice_for_span(blocks, first_height, span)?;
        raw_bundles.push(seal_raw_span(scratch_dir.path(), params, slice)?);
    }

    Ok((
        SealedSegmentBatches {
            core_bundles,
            raw_bundles,
        },
        seq_builder.finish(),
    ))
}

fn plan_core_spans(
    params: SealBatchParams,
    blocks: &[SettledSegmentBlock],
) -> Result<Vec<SplitSpan>, PostgresStoreError> {
    let policy = CoreSplitPolicy {
        segment_blocks: params.segment_blocks.max(1),
        max_shielded_segment_bytes: params.max_segment_bytes,
        max_supplement_segment_bytes: params.max_segment_bytes,
        include_supplement: true,
        supplement_codec: SupplementCompressionCodec::Zstd,
        supplement_chunk_blocks: SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS,
    };
    let mut splitter =
        CoreStrideSplitter::new(policy).map_err(|err| PostgresStoreError::SegmentCodec {
            reason: err.to_string(),
        })?;
    let mut spans = Vec::new();
    for blk in blocks {
        let metrics = core_block_split_metrics(&blk.compact_block, Some(&blk.facts), true)
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("computing core split metrics: {err}"),
            })?;
        let step =
            splitter
                .push_block(metrics)
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: err.to_string(),
                })?;
        if let Some(rollover) = step.rollover {
            spans.push(rollover);
        }
        if let Some(completed) = step.completed {
            spans.push(completed);
        }
    }
    if let Some(partial) = splitter.finish_partial() {
        spans.push(partial);
    }
    Ok(spans)
}

fn plan_raw_spans(
    params: SealBatchParams,
    blocks: &[SettledSegmentBlock],
) -> Result<Vec<SplitSpan>, PostgresStoreError> {
    let policy = RawSplitPolicy {
        segment_blocks: params.segment_blocks.max(1),
        max_raw_segment_bytes: params.max_segment_bytes,
        ..RawSplitPolicy::default()
    };
    let mut splitter =
        RawStrideSplitter::new(policy).map_err(|err| PostgresStoreError::SegmentCodec {
            reason: err.to_string(),
        })?;
    let mut spans = Vec::new();
    for blk in blocks {
        let height = blk.facts.block_header.height;
        let raw_bytes =
            blk.raw_block_bytes
                .as_deref()
                .ok_or_else(|| PostgresStoreError::SegmentCodec {
                    reason: format!(
                        "missing raw block bytes at height {} under RawBlobRetention::All",
                        height.value()
                    ),
                })?;
        let tx_slices =
            blk.raw_tx_slices
                .as_deref()
                .ok_or_else(|| PostgresStoreError::SegmentCodec {
                    reason: format!(
                        "missing raw tx slices at height {} under RawBlobRetention::All",
                        height.value()
                    ),
                })?;
        let metrics = RawBlockSplitMetrics {
            height,
            raw_block_bytes: u64::try_from(raw_bytes.len()).map_err(|_| {
                PostgresStoreError::SegmentCodec {
                    reason: "raw block length exceeds u64".to_owned(),
                }
            })?,
            raw_tx_entries: u64::try_from(tx_slices.len()).map_err(|_| {
                PostgresStoreError::SegmentCodec {
                    reason: "raw tx slice count exceeds u64".to_owned(),
                }
            })?,
        };
        let step =
            splitter
                .push_block(metrics)
                .map_err(|err| PostgresStoreError::SegmentCodec {
                    reason: err.to_string(),
                })?;
        if let Some(rollover) = step.rollover {
            spans.push(rollover);
        }
        if let Some(completed) = step.completed {
            spans.push(completed);
        }
    }
    if let Some(partial) = splitter.finish_partial() {
        spans.push(partial);
    }
    Ok(spans)
}

fn slice_for_span(
    blocks: &[SettledSegmentBlock],
    first_height: BlockHeight,
    span: SplitSpan,
) -> Result<&[SettledSegmentBlock], PostgresStoreError> {
    let start_idx = usize::try_from(
        span.start_height
            .value()
            .checked_sub(first_height.value())
            .ok_or_else(|| PostgresStoreError::SegmentCodec {
                reason: "split span precedes batch start height".to_owned(),
            })?,
    )
    .map_err(|_| PostgresStoreError::SegmentCodec {
        reason: "split span start index overflows usize".to_owned(),
    })?;
    let end_exclusive = usize::try_from(
        span.end_height
            .value()
            .checked_sub(first_height.value())
            .and_then(|offset| offset.checked_add(1))
            .ok_or_else(|| PostgresStoreError::SegmentCodec {
                reason: "split span end index overflow".to_owned(),
            })?,
    )
    .map_err(|_| PostgresStoreError::SegmentCodec {
        reason: "split span end index overflows usize".to_owned(),
    })?;
    blocks
        .get(start_idx..end_exclusive)
        .ok_or_else(|| PostgresStoreError::SegmentCodec {
            reason: "split span exceeds settled block batch bounds".to_owned(),
        })
}

fn seal_core_span(
    scratch_root: &Path,
    params: SealBatchParams,
    slice: &[SettledSegmentBlock],
    seq_builder: &mut CanonicalBlockFactsSequenceDigestBuilder,
) -> Result<SealedSegmentBundle, PostgresStoreError> {
    let (start_height, end_block, span_blocks) = span_bounds(slice)?;
    let shielded = seal_shielded(scratch_root, params.network, start_height, end_block, slice)?;
    let supplement = seal_supplement(scratch_root, params.network, start_height, end_block, slice)?;
    for blk in slice {
        seq_builder.try_append(blk.block_digest).map_err(|err| {
            PostgresStoreError::SegmentCodec {
                reason: format!("sequence digest length overflow: {err}"),
            }
        })?;
    }
    Ok(SealedSegmentBundle {
        start_height,
        end_block,
        segment_blocks: span_blocks,
        modules_mask: MODULE_SHIELDED | MODULE_SUPPLEMENT,
        shielded,
        supplement,
        end_sequence_digest: seq_builder.clone().finish(),
    })
}

fn seal_raw_span(
    scratch_root: &Path,
    params: SealBatchParams,
    slice: &[SettledSegmentBlock],
) -> Result<SealedRawBlockBundle, PostgresStoreError> {
    let (start_height, end_block, span_blocks) = span_bounds(slice)?;
    let raw_block = seal_raw_block(scratch_root, params.network, start_height, end_block, slice)?;
    Ok(SealedRawBlockBundle {
        start_height,
        end_block,
        segment_blocks: span_blocks,
        raw_block,
    })
}

fn span_bounds(
    slice: &[SettledSegmentBlock],
) -> Result<(BlockHeight, BlockId, u32), PostgresStoreError> {
    let first = slice
        .first()
        .ok_or_else(|| PostgresStoreError::SegmentCodec {
            reason: "cannot seal empty settled block span".to_owned(),
        })?;
    let last = slice
        .last()
        .ok_or_else(|| PostgresStoreError::SegmentCodec {
            reason: "cannot seal empty settled block span".to_owned(),
        })?;
    let start_height = first.facts.block_header.height;
    let end_block = BlockId::new(
        last.facts.block_header.height,
        last.facts.block_header.block_hash,
    );
    let span_blocks = u32::try_from(slice.len()).map_err(|_| PostgresStoreError::SegmentCodec {
        reason: "segment block count overflows u32".to_owned(),
    })?;
    Ok((start_height, end_block, span_blocks))
}

struct RemoveOnDrop(std::path::PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        drop(fs::remove_file(&self.0));
    }
}

fn seal_shielded(
    scratch_root: &Path,
    network: Network,
    start_height: BlockHeight,
    end_block: BlockId,
    slice: &[SettledSegmentBlock],
) -> Result<SealedBlobArtifact, PostgresStoreError> {
    let target_path = scratch_root.join(format!(
        "shielded-{}-{}.zshrng01",
        start_height.value(),
        end_block.height.value()
    ));
    let _cleanup = RemoveOnDrop(target_path.clone());
    let staged =
        NamedTempFile::new_in(scratch_root).map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("shielded staging file create: {err}"),
        })?;
    let identity = ShieldedSegmentIdentity::span(network, 1, start_height, end_block);
    let mut writer =
        SettledShieldedSegmentWriter::create(&target_path, staged, identity).map_err(|err| {
            PostgresStoreError::SegmentCodec {
                reason: format!("shielded segment writer create: {err}"),
            }
        })?;
    for block in slice {
        let native_bytes = encode_compact_block_artifact(&block.compact_block).len();
        writer
            .push_with_supplement(&block.compact_block, native_bytes)
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("shielded segment push: {err}"),
            })?;
    }
    let finished = writer
        .finish()
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("shielded segment finish: {err}"),
        })?;
    read_and_remove_sealed_file(&target_path, finished.sha256, finished.index_sha256)
}

fn seal_supplement(
    scratch_root: &Path,
    network: Network,
    start_height: BlockHeight,
    end_block: BlockId,
    slice: &[SettledSegmentBlock],
) -> Result<SealedBlobArtifact, PostgresStoreError> {
    let target_path = scratch_root.join(format!(
        "supplement-{}-{}.zstsup01",
        start_height.value(),
        end_block.height.value()
    ));
    let _cleanup = RemoveOnDrop(target_path.clone());
    let identity = SupplementSegmentIdentity::span(network, 1, start_height, end_block);
    let write_options = SettledSupplementSegmentWriteOptions {
        codec: SupplementCompressionCodec::Zstd,
        chunk_blocks: SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS,
    };
    let mut writer = SettledSupplementSegmentWriter::create(&target_path, identity, write_options)
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("supplement segment writer create: {err}"),
        })?;
    for block in slice {
        writer
            .push(&block.compact_block, Some(&block.facts))
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("supplement segment push: {err}"),
            })?;
    }
    let finished = writer
        .finish()
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("supplement segment finish: {err}"),
        })?;
    read_and_remove_sealed_file(&target_path, finished.sha256, finished.index_sha256)
}

fn seal_raw_block(
    scratch_root: &Path,
    network: Network,
    start_height: BlockHeight,
    end_block: BlockId,
    slice: &[SettledSegmentBlock],
) -> Result<SealedBlobArtifact, PostgresStoreError> {
    let target_path = scratch_root.join(format!(
        "raw-block-{}-{}.zsblkb01",
        start_height.value(),
        end_block.height.value()
    ));
    let _cleanup = RemoveOnDrop(target_path.clone());
    let staged =
        NamedTempFile::new_in(scratch_root).map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("raw block staging file create: {err}"),
        })?;
    let identity =
        RawBlockSegmentIdentity::span(network, RawBlockCodec::Zstd, start_height, end_block);
    let mut writer =
        SettledRawBlockSegmentWriter::create(&target_path, staged, identity).map_err(|err| {
            PostgresStoreError::SegmentCodec {
                reason: format!("raw block segment writer create: {err}"),
            }
        })?;
    for block in slice {
        let header = &block.facts.block_header;
        let raw_bytes =
            block
                .raw_block_bytes
                .as_deref()
                .ok_or_else(|| PostgresStoreError::SegmentCodec {
                    reason: format!(
                        "missing raw block bytes at height {} under RawBlobRetention::All",
                        header.height.value()
                    ),
                })?;
        let tx_slices =
            block
                .raw_tx_slices
                .as_deref()
                .ok_or_else(|| PostgresStoreError::SegmentCodec {
                    reason: format!(
                        "missing raw tx slices at height {} under RawBlobRetention::All",
                        header.height.value()
                    ),
                })?;
        writer
            .push(
                BlockId::new(header.height, header.block_hash),
                header.parent_hash,
                raw_bytes,
                tx_slices,
            )
            .map_err(|err| PostgresStoreError::SegmentCodec {
                reason: format!("raw block segment push: {err}"),
            })?;
    }
    let finished = writer
        .finish()
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("raw block segment finish: {err}"),
        })?;
    read_and_remove_sealed_file(&target_path, finished.sha256, finished.index_sha256)
}

fn read_and_remove_sealed_file(
    target_path: &Path,
    file_sha256: [u8; 32],
    index_sha256: [u8; 32],
) -> Result<SealedBlobArtifact, PostgresStoreError> {
    let raw = fs::read(target_path).map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("reading staged segment '{}': {err}", target_path.display()),
    })?;
    drop(fs::remove_file(target_path));
    let byte_len = u64::try_from(raw.len()).map_err(|_| PostgresStoreError::SegmentCodec {
        reason: "sealed segment length overflows u64".to_owned(),
    })?;
    let key = SegmentBlobKey::of_content(&raw);
    Ok(SealedBlobArtifact {
        key,
        file_sha256,
        index_sha256,
        byte_len,
        bytes: Bytes::from(raw),
    })
}

#[cfg(test)]
#[path = "segment_sealer_tests.rs"]
mod tests;
