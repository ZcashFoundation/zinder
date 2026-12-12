//! Settled segment builder (`ZSHRNG02`, `ZSTSUP01`, `ZSBLKB01`) and blob-store uploader.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use tempfile::{NamedTempFile, TempDir};
use zinder_canonical::{
    CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder,
};
use zinder_core::{BlockHeight, BlockId, CompactBlockArtifact, Network};
use zinder_segment_store::{SegmentBlobKey, SegmentBlobStore};
use zinder_segments::{
    RawBlockCodec, RawBlockTransactionSlice, SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS,
    SupplementCompressionCodec,
};
use zinder_store::{
    RawBlobRetention, RawBlockSegmentIdentity, SettledRawBlockSegmentWriter,
    SettledShieldedSegmentWriter, SettledSupplementSegmentWriteOptions,
    SettledSupplementSegmentWriter, ShieldedSegmentIdentity, SupplementSegmentIdentity,
    encode_compact_block_artifact,
};

use crate::PostgresStoreError;
use crate::encoding::{MODULE_RAW_BLOCK, MODULE_SHIELDED, MODULE_SUPPLEMENT};

/// Default per-blob size cap (`128 MiB`) before splitting a settled segment span.
pub const DEFAULT_MAX_SETTLED_SEGMENT_BYTES: u64 = 128 * 1024 * 1024;

/// One verified settled block ready for sealing into immutable segment blobs.
#[derive(Clone, Debug)]
pub(crate) struct SettledSegmentBlock {
    pub(crate) facts: CanonicalBlockFacts,
    pub(crate) compact_block: CompactBlockArtifact,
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

/// One sealed settled segment interval (`[start_height, end_height]`).
#[derive(Clone, Debug)]
pub(crate) struct SealedSegmentBundle {
    pub(crate) start_height: BlockHeight,
    pub(crate) end_block: BlockId,
    pub(crate) segment_blocks: u32,
    pub(crate) modules_mask: i32,
    pub(crate) shielded: SealedBlobArtifact,
    pub(crate) supplement: SealedBlobArtifact,
    pub(crate) raw_block: Option<SealedBlobArtifact>,
    pub(crate) end_sequence_digest: CanonicalBlockFactsSequenceDigest,
}

struct UnsequencedSpan {
    start_height: BlockHeight,
    end_block: BlockId,
    segment_blocks: u32,
    modules_mask: i32,
    shielded: SealedBlobArtifact,
    supplement: SealedBlobArtifact,
    raw_block: Option<SealedBlobArtifact>,
}

#[derive(Clone, Copy)]
pub(crate) struct SealBatchParams {
    pub(crate) network: Network,
    pub(crate) raw_blob_retention: RawBlobRetention,
    pub(crate) segment_blocks: u32,
    pub(crate) max_segment_bytes: u64,
    pub(crate) preceding_sequence_digest: CanonicalBlockFactsSequenceDigest,
}

/// Seals `blocks` on a blocking worker into size-bounded immutable segment blobs.
pub(crate) async fn seal_settled_segments(
    params: SealBatchParams,
    blocks: Vec<SettledSegmentBlock>,
) -> Result<(Vec<SealedSegmentBundle>, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    if blocks.is_empty() {
        return Ok((Vec::new(), params.preceding_sequence_digest));
    }
    tokio::task::spawn_blocking(move || seal_batches_sync(params, &blocks))
        .await
        .map_err(|err| PostgresStoreError::SegmentCodec {
            reason: format!("segment sealer worker panicked or aborted: {err}"),
        })?
}

/// Uploads every blob in `bundles` idempotently before Postgres catalog rows commit.
pub(crate) async fn upload_sealed_bundles(
    blob_store: &Arc<dyn SegmentBlobStore>,
    bundles: &[SealedSegmentBundle],
) -> Result<(), PostgresStoreError> {
    for bundle in bundles {
        upload_one_blob(blob_store, &bundle.shielded).await?;
        upload_one_blob(blob_store, &bundle.supplement).await?;
        if let Some(raw_blob) = &bundle.raw_block {
            upload_one_blob(blob_store, raw_blob).await?;
        }
    }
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
) -> Result<(Vec<SealedSegmentBundle>, CanonicalBlockFactsSequenceDigest), PostgresStoreError> {
    let chunk_cap = usize::try_from(params.segment_blocks.max(1)).map_err(|_| {
        PostgresStoreError::InvalidRequest {
            reason: "segment_blocks exceeds usize".to_owned(),
        }
    })?;
    let scratch_dir = TempDir::new().map_err(|err| PostgresStoreError::SegmentCodec {
        reason: format!("creating segment staging directory failed: {err}"),
    })?;
    let mut seq_builder = CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(
        params.preceding_sequence_digest,
    );
    let mut bundles = Vec::new();
    for chunk in blocks.chunks(chunk_cap) {
        seal_recursive_split(
            scratch_dir.path(),
            params,
            chunk,
            &mut seq_builder,
            &mut bundles,
        )?;
    }
    Ok((bundles, seq_builder.finish()))
}

fn seal_recursive_split(
    scratch_root: &Path,
    params: SealBatchParams,
    slice: &[SettledSegmentBlock],
    seq_builder: &mut CanonicalBlockFactsSequenceDigestBuilder,
    out_bundles: &mut Vec<SealedSegmentBundle>,
) -> Result<(), PostgresStoreError> {
    let candidate = seal_single_span_unsequenced(
        scratch_root,
        params.network,
        params.raw_blob_retention,
        slice,
    )?;
    let max_bytes = candidate
        .shielded
        .byte_len
        .max(candidate.supplement.byte_len)
        .max(candidate.raw_block.as_ref().map_or(0, |b| b.byte_len));
    if max_bytes <= params.max_segment_bytes || slice.len() <= 1 {
        if max_bytes > params.max_segment_bytes {
            let height = slice
                .first()
                .map_or(0, |blk| blk.facts.block_header.height.value());
            return Err(PostgresStoreError::SegmentCodec {
                reason: format!(
                    "single block at height {height} exceeds max_segment_bytes ({max_bytes} > {})",
                    params.max_segment_bytes
                ),
            });
        }
        for blk in slice {
            seq_builder.try_append(blk.block_digest).map_err(|err| {
                PostgresStoreError::SegmentCodec {
                    reason: format!("sequence digest length overflow: {err}"),
                }
            })?;
        }
        out_bundles.push(SealedSegmentBundle {
            start_height: candidate.start_height,
            end_block: candidate.end_block,
            segment_blocks: candidate.segment_blocks,
            modules_mask: candidate.modules_mask,
            shielded: candidate.shielded,
            supplement: candidate.supplement,
            raw_block: candidate.raw_block,
            end_sequence_digest: seq_builder.clone().finish(),
        });
        return Ok(());
    }

    let mid = slice.len() / 2;
    let (left, right) = slice.split_at(mid);
    seal_recursive_split(scratch_root, params, left, seq_builder, out_bundles)?;
    seal_recursive_split(scratch_root, params, right, seq_builder, out_bundles)
}

fn seal_single_span_unsequenced(
    scratch_root: &Path,
    network: Network,
    raw_blob_retention: RawBlobRetention,
    slice: &[SettledSegmentBlock],
) -> Result<UnsequencedSpan, PostgresStoreError> {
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

    let shielded = seal_shielded(scratch_root, network, start_height, end_block, slice)?;
    let supplement = seal_supplement(scratch_root, network, start_height, end_block, slice)?;
    let mut modules_mask = MODULE_SHIELDED | MODULE_SUPPLEMENT;
    let raw_block = match raw_blob_retention {
        RawBlobRetention::All => {
            modules_mask |= MODULE_RAW_BLOCK;
            Some(seal_raw_block(
                scratch_root,
                network,
                start_height,
                end_block,
                slice,
            )?)
        }
        RawBlobRetention::None => None,
    };

    Ok(UnsequencedSpan {
        start_height,
        end_block,
        segment_blocks: span_blocks,
        modules_mask,
        shielded,
        supplement,
        raw_block,
    })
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
        "shielded-{}-{}.zshrng02",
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
