//! Content-addressed, immutable storage for sealed Zinder settled segment blobs.
//!
//! Each sealed `ZSHRNG01`, `ZSTSUP01`, or `ZSBLKB01` segment blob is stored
//! under `<hex[..2]>/<hex>.zseg` (optionally beneath an object prefix), where
//! `<hex>` is the lowercase SHA-256 digest of its exact bytes.
//!
//! Three backends share [`SegmentBlobStore`]:
//! - [`FsSegmentBlobStore`]: durable local filesystem storage with staging
//!   writes, `sync_all`, atomic rename, and shard/root directory syncs.
//! - [`S3SegmentBlobStore`]: pure-Rust AWS Signature Version 4 client for
//!   Cloudflare R2, Amazon S3, `MinIO`, and compatible object stores.
//! - [`HttpRangeSegmentBlobStore`]: read-only HTTP `Range` client for CDN or
//!   Cloudflare R2 custom domains without write credentials.

use std::fmt;

use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use thiserror::Error;

mod fs;
mod http_common;
mod http_range;
mod s3;
mod sigv4;

pub use fs::{FsSegmentBlobStore, create_dir_all_durable};
pub use http_common::{
    ResumableDownloadOptions, ResumableDownloadOutcome, ResumableDownloadRequest,
    download_resumable_to_file, parse_strong_etag,
};
pub use http_range::{HttpRangeSegmentBlobStore, HttpRangeSegmentBlobStoreConfig};
pub use s3::{S3AddressingStyle, S3SegmentBlobStore, S3SegmentBlobStoreConfig};
pub use sigv4::EMPTY_SHA256_HEX;

/// File extension of every persisted segment blob.
pub const SEGMENT_BLOB_EXTENSION: &str = "zseg";

/// HTTP `Cache-Control` metadata written with immutable content-addressed blobs.
pub const IMMUTABLE_SEGMENT_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";

/// HTTP `Cache-Control` metadata written with mutable availability envelopes.
pub const MUTABLE_NO_STORE_CACHE_CONTROL: &str = "no-store, no-cache, max-age=0, must-revalidate";

/// SHA-256 of a segment blob's exact bytes, which also names the stored object.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SegmentBlobKey([u8; 32]);

impl SegmentBlobKey {
    /// Computes the content key of `content`.
    #[must_use]
    pub fn of_content(content: &[u8]) -> Self {
        Self(Sha256::digest(content).into())
    }

    /// Wraps a content SHA-256 recorded in a segment catalog row.
    #[must_use]
    pub const fn from_sha256(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    /// Raw 32-byte SHA-256 digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Lowercase 64-character hex representation.
    #[must_use]
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    /// Sharded `<hex[..2]>/<hex>.zseg` relative object path.
    #[must_use]
    pub fn relative_path(&self) -> String {
        let key_hex = self.to_hex();
        format!("{}/{key_hex}.{SEGMENT_BLOB_EXTENSION}", &key_hex[..2])
    }
}

impl fmt::Debug for SegmentBlobKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SegmentBlobKey")
            .field(&self.to_hex())
            .finish()
    }
}

impl fmt::Display for SegmentBlobKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_hex())
    }
}

/// Byte and object counts reported by local segment stores.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SegmentBlobStoreUsage {
    /// Complete `.zseg` segment blobs present.
    pub object_count: u64,
    /// Total bytes across all files in the store, including in-flight staging files.
    pub stored_bytes: u64,
}

/// Failure reading, verifying, or persisting a settled segment blob.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SegmentBlobError {
    /// Invalid store configuration or prefix.
    #[error("invalid segment blob store configuration: {reason}")]
    Config {
        /// Human-readable validation detail.
        reason: String,
    },

    /// Requested byte interval is out of bounds or overflows `u64`.
    #[error("segment blob {key} range {offset}+{len} exceeds pinned {expected_len} bytes")]
    InvalidRange {
        /// Target segment key.
        key: SegmentBlobKey,
        /// Catalog-pinned total length.
        expected_len: u64,
        /// Requested starting offset.
        offset: u64,
        /// Requested byte count.
        len: usize,
    },

    /// Requested segment blob does not exist in the backing store.
    #[error("segment blob {key} is missing from {location}")]
    Missing {
        /// Target segment key.
        key: SegmentBlobKey,
        /// Redacted store location description.
        location: String,
    },

    /// Stored object length or range response length differs from the catalog pin.
    #[error(
        "segment blob {key} length mismatch: expected {expected} bytes, observed {actual} bytes"
    )]
    LengthMismatch {
        /// Target segment key.
        key: SegmentBlobKey,
        /// Expected byte length.
        expected: u64,
        /// Observed byte length.
        actual: u64,
    },

    /// Stored bytes or supplied upload content do not match `key`.
    #[error("segment blob {key} SHA-256 digest mismatch: observed {actual}")]
    DigestMismatch {
        /// Expected content key.
        key: SegmentBlobKey,
        /// Actual SHA-256 digest of the bytes read or supplied.
        actual: SegmentBlobKey,
    },

    /// Operation is forbidden on this backend (for example, `put` on read-only HTTP Range).
    #[error("segment blob operation unsupported: {reason}")]
    Unsupported {
        /// Explanation of why the operation cannot proceed.
        reason: String,
    },

    /// Object store rejected credentials or bucket permissions (`401`/`403`).
    #[error("segment blob authentication failed during {operation}: HTTP {status}")]
    Auth {
        /// HTTP verb or operation name.
        operation: &'static str,
        /// HTTP status code returned by the object store.
        status: u16,
    },

    /// Remote HTTP or S3 transport failure.
    #[error("segment blob transport failed during {operation}: {reason}")]
    Transport {
        /// Operation that failed.
        operation: &'static str,
        /// Redacted error detail.
        reason: String,
        /// Whether retrying this idempotent operation could succeed.
        retryable: bool,
    },

    /// Local filesystem I/O failure.
    #[error("segment blob I/O failed at {path}: {source}")]
    Io {
        /// Filesystem path involved.
        path: String,
        /// Underlying OS error.
        #[source]
        source: std::io::Error,
    },
}

impl SegmentBlobError {
    /// Returns whether this failure represents a transient I/O or remote transport
    /// condition that may succeed on retry, rather than catalog corruption or a
    /// permanent configuration/auth rejection.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Transport {
                retryable: true,
                ..
            }
        )
    }

    pub(crate) fn config(reason: impl Into<String>) -> Self {
        Self::Config {
            reason: reason.into(),
        }
    }
}

/// Durable, content-addressed, immutable storage for settled segment blobs.
#[async_trait]
pub trait SegmentBlobStore: fmt::Debug + Send + Sync {
    /// Verifies that `content` hashes to `key` and persists it idempotently.
    async fn put(&self, key: SegmentBlobKey, content: Bytes) -> Result<(), SegmentBlobError>;

    /// Probes whether `key` exists and returns its total byte length if present.
    async fn head(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError>;

    /// Reads `len` bytes at `offset` from `key`, failing closed unless the blob
    /// exists, has total length `expected_len`, and yields all `len` bytes.
    async fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Bytes, SegmentBlobError>;

    /// Streams the complete blob `key` and verifies exact length `expected_len`
    /// and SHA-256 digest `key`.
    async fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), SegmentBlobError>;

    /// Returns object and byte counts when the backend supports local accounting,
    /// or `None` for remote object stores.
    async fn usage(&self) -> Result<Option<SegmentBlobStoreUsage>, SegmentBlobError>;
}

pub(crate) fn verify_put_digest(
    key: SegmentBlobKey,
    content: &[u8],
) -> Result<(), SegmentBlobError> {
    let actual = SegmentBlobKey::of_content(content);
    if actual != key {
        return Err(SegmentBlobError::DigestMismatch { key, actual });
    }
    Ok(())
}

pub(crate) fn validate_range_bounds(
    key: SegmentBlobKey,
    expected_len: u64,
    offset: u64,
    len: usize,
) -> Result<(), SegmentBlobError> {
    let invalid = || SegmentBlobError::InvalidRange {
        key,
        expected_len,
        offset,
        len,
    };
    let len_u64 = u64::try_from(len).map_err(|_| invalid())?;
    let end = offset.checked_add(len_u64).ok_or_else(invalid)?;
    if end > expected_len {
        return Err(invalid());
    }
    Ok(())
}
