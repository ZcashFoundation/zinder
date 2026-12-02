//! Content-addressed, immutable storage for sealed settled segment blobs.
//!
//! The `PostgreSQL` arm keeps only segment catalog metadata in SQL.
//! Delegates filesystem persistence and verification to [`zinder_segment_store`]
//! while preserving `zinder-bench`'s synchronous blob-store interface used inside
//! blocking benchmark loops.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobError};

use crate::error::BenchError;

use super::database::candidate_error;
use super::segment_builder::{SealedSegmentBundle, SealedSegmentBytes};

pub use zinder_segment_store::{SEGMENT_BLOB_EXTENSION, SegmentBlobKey, SegmentBlobStoreUsage};

/// Durable, immutable segment blob storage keyed by content SHA-256.
pub trait SegmentBlobStore: fmt::Debug + Send + Sync {
    /// Verifies that `content` hashes to `key` and persists it durably under `key`.
    fn put(&self, key: SegmentBlobKey, content: &[u8]) -> Result<(), BenchError>;

    /// Reads `len` bytes at `offset` from the blob `key`, which the catalog
    /// pins to `expected_len` bytes.
    fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, BenchError>;

    /// Hashes the whole blob `key` and fails unless it has `expected_len`
    /// bytes and hashes to `key`.
    fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), BenchError>;

    /// Counts the objects and bytes the store holds.
    fn usage(&self) -> Result<SegmentBlobStoreUsage, BenchError>;
}

/// [`SegmentBlobStore`] on a local filesystem directory backed by [`FsSegmentBlobStore`].
#[derive(Debug)]
pub struct LocalSegmentBlobStore {
    inner: FsSegmentBlobStore,
}

impl LocalSegmentBlobStore {
    /// Opens the store at `root`, creating any missing directories durably.
    pub fn open(root: &Path) -> Result<Self, BenchError> {
        let inner = FsSegmentBlobStore::open(root).map_err(map_blob_error)?;
        Ok(Self { inner })
    }

    /// Opens the store at `root` as a shared trait object.
    pub fn open_shared(root: &Path) -> Result<Arc<dyn SegmentBlobStore>, BenchError> {
        Ok(Arc::new(Self::open(root)?))
    }

    /// Root directory of the store.
    #[must_use]
    pub fn root(&self) -> &Path {
        self.inner.root()
    }

    /// Path at which the blob `key` is stored.
    #[must_use]
    pub fn blob_path(&self, key: SegmentBlobKey) -> PathBuf {
        self.inner.blob_path(key)
    }
}

impl SegmentBlobStore for LocalSegmentBlobStore {
    fn put(&self, key: SegmentBlobKey, content: &[u8]) -> Result<(), BenchError> {
        self.inner.put_sync(key, content).map_err(map_blob_error)
    }

    fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, BenchError> {
        self.inner
            .read_range_sync(key, expected_len, offset, len)
            .map(|bytes| bytes.to_vec())
            .map_err(map_blob_error)
    }

    fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), BenchError> {
        self.inner
            .verify_sync(key, expected_len)
            .map_err(map_blob_error)
    }

    fn usage(&self) -> Result<SegmentBlobStoreUsage, BenchError> {
        self.inner.usage_sync().map_err(map_blob_error)
    }
}

fn map_blob_error(error: SegmentBlobError) -> BenchError {
    match error {
        SegmentBlobError::Io { path, source } => BenchError::io(PathBuf::from(path), source),
        SegmentBlobError::DigestMismatch { .. } | SegmentBlobError::LengthMismatch { .. } => {
            candidate_error(format!("segment blob is corrupt: {error}"))
        }
        SegmentBlobError::Config { .. }
        | SegmentBlobError::InvalidRange { .. }
        | SegmentBlobError::Missing { .. }
        | SegmentBlobError::Unsupported { .. }
        | SegmentBlobError::Auth { .. }
        | SegmentBlobError::Transport { .. }
        | _ => candidate_error(error.to_string()),
    }
}

/// Persists every segment of `bundles` durably in `store` on a blocking worker
/// and hands the bundles back for their catalog rows.
pub async fn persist_sealed_bundle_blobs(
    store: Arc<dyn SegmentBlobStore>,
    bundles: Vec<SealedSegmentBundle>,
) -> Result<Vec<SealedSegmentBundle>, BenchError> {
    tokio::task::spawn_blocking(move || {
        for bundle in &bundles {
            for segment in bundle_segments(bundle) {
                store.put(segment.content_sha256, &segment.bytes)?;
            }
        }
        Ok(bundles)
    })
    .await
    .map_err(|err| candidate_error(format!("segment blob persistence worker failed: {err}")))?
}

/// Segments of `bundle` in catalog order: shielded, supplement, then raw block.
pub fn bundle_segments(bundle: &SealedSegmentBundle) -> impl Iterator<Item = &SealedSegmentBytes> {
    [Some(&bundle.shielded), Some(&bundle.supplement)]
        .into_iter()
        .chain(std::iter::once(bundle.raw_block.as_ref()))
        .flatten()
}
