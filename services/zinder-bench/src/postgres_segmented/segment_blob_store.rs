//! Content-addressed, immutable storage for sealed settled segment blobs.
//!
//! The segmented `PostgreSQL` arm keeps only segment catalog metadata in SQL.
//! Each sealed `ZSHRNG02`, `ZSTSUP01`, or `ZSBLKB01` segment lives in a
//! [`SegmentBlobStore`] under the SHA-256 of its exact bytes, so a blob that a
//! crashed seal left behind is overwritten by the identical bytes of the retry
//! and never conflicts with another segment.
//!
//! A seal persists its blobs durably before the SQL transaction that inserts
//! their catalog rows commits. Readers pin each blob by the catalog's content
//! digest and byte length and fail closed when the blob is missing, has another
//! length, or (for a full verification) hashes to another digest.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use crate::error::BenchError;

use super::database::candidate_error;
use super::segment_builder::{SealedSegmentBundle, SealedSegmentBytes};

/// File extension of a stored segment blob.
pub const SEGMENT_BLOB_EXTENSION: &str = "zseg";

const VERIFY_READ_BUFFER_BYTES: usize = 1024 * 1024;
const MAX_STAGING_ATTEMPTS: usize = 64;

/// SHA-256 of a segment blob's exact bytes, which is also its storage key.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SegmentBlobKey([u8; 32]);

impl SegmentBlobKey {
    /// Computes the key of `content`.
    #[must_use]
    pub fn of_content(content: &[u8]) -> Self {
        Self(Sha256::digest(content).into())
    }

    /// Wraps a content SHA-256 read from the segment catalog.
    #[must_use]
    pub const fn from_sha256(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    /// Content SHA-256 bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Lowercase hex form used in object paths and errors.
    #[must_use]
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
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

/// Bytes and objects a blob store holds, orphaned blobs and staging files included.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SegmentBlobStoreUsage {
    /// Stored segment blobs.
    pub object_count: u64,
    /// Bytes of every file under the store, staging files included.
    pub stored_bytes: u64,
}

/// Durable, immutable segment blob storage keyed by content SHA-256.
pub trait SegmentBlobStore: fmt::Debug + Send + Sync {
    /// Verifies that `content` hashes to `key` and persists it durably under
    /// `key`. Persisting the same key again replaces the stored blob with the
    /// same bytes, which makes a retried seal idempotent.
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

/// [`SegmentBlobStore`] on a local filesystem directory.
///
/// A blob lives at `<root>/<first two hex digits>/<hex>.zseg`. It is written
/// to a staging file beside that path, synced, renamed over the final path,
/// and the directory is synced, so a crash leaves either the complete blob or
/// no blob at its path.
pub struct LocalSegmentBlobStore {
    root: PathBuf,
    staging_counter: AtomicU64,
    synced_shards: Box<[Mutex<bool>; 256]>,
}

impl fmt::Debug for LocalSegmentBlobStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalSegmentBlobStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl LocalSegmentBlobStore {
    /// Opens the store at `root`, creating any missing directories durably.
    pub fn open(root: &Path) -> Result<Self, BenchError> {
        create_dir_all_durable(root)?;
        Ok(Self {
            root: root.to_path_buf(),
            staging_counter: AtomicU64::new(0),
            synced_shards: Box::new(std::array::from_fn(|_| Mutex::new(false))),
        })
    }

    /// Opens the store at `root` as a shared trait object.
    pub fn open_shared(root: &Path) -> Result<Arc<dyn SegmentBlobStore>, BenchError> {
        Ok(Arc::new(Self::open(root)?))
    }

    /// Root directory of the store.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path at which the blob `key` is stored.
    #[must_use]
    pub fn blob_path(&self, key: SegmentBlobKey) -> PathBuf {
        let key_hex = key.to_hex();
        self.root
            .join(&key_hex[..2])
            .join(format!("{key_hex}.{SEGMENT_BLOB_EXTENSION}"))
    }

    fn open_pinned(&self, key: SegmentBlobKey, expected_len: u64) -> Result<File, BenchError> {
        let path = self.blob_path(key);
        let file = File::open(&path).map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                candidate_error(format!(
                    "segment blob {} is missing from {}",
                    key.to_hex(),
                    self.root.display()
                ))
            } else {
                BenchError::io(&path, err)
            }
        })?;
        let stored_len = file
            .metadata()
            .map_err(|err| BenchError::io(&path, err))?
            .len();
        if stored_len != expected_len {
            return Err(candidate_error(format!(
                "segment blob {} holds {stored_len} bytes, but its catalog row pins {expected_len}",
                key.to_hex()
            )));
        }
        Ok(file)
    }

    fn ensure_shard_directory(&self, key: SegmentBlobKey, shard: &Path) -> Result<(), BenchError> {
        self.ensure_shard_directory_with_sync(key, shard, sync_directory)
    }

    fn ensure_shard_directory_with_sync<F>(
        &self,
        key: SegmentBlobKey,
        shard: &Path,
        mut sync_dir: F,
    ) -> Result<(), BenchError>
    where
        F: FnMut(&Path) -> Result<(), BenchError>,
    {
        let shard_idx = usize::from(key.as_bytes()[0]);
        let mut synced = self.synced_shards[shard_idx].lock();
        if *synced {
            return Ok(());
        }
        match fs::create_dir(shard) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists && shard.is_dir() => {}
            Err(err) => return Err(BenchError::io(shard, err)),
        }
        sync_dir(shard)?;
        sync_dir(&self.root)?;
        *synced = true;
        drop(synced);
        Ok(())
    }

    fn create_unique_staging_file(
        &self,
        shard: &Path,
        key: SegmentBlobKey,
    ) -> Result<(File, PathBuf), BenchError> {
        let key_hex = key.to_hex();
        let pid = std::process::id();
        for _ in 0..MAX_STAGING_ATTEMPTS {
            let seq = self.staging_counter.fetch_add(1, Ordering::Relaxed);
            let staging_path = shard.join(format!(".{key_hex}.{pid}.{seq}.staging"));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staging_path)
            {
                Ok(file) => return Ok((file, staging_path)),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => return Err(BenchError::io(&staging_path, err)),
            }
        }
        Err(candidate_error(format!(
            "exhausted {MAX_STAGING_ATTEMPTS} staging filenames for segment blob {key_hex}"
        )))
    }
}

impl SegmentBlobStore for LocalSegmentBlobStore {
    fn put(&self, key: SegmentBlobKey, content: &[u8]) -> Result<(), BenchError> {
        let content_key = SegmentBlobKey::of_content(content);
        if content_key != key {
            return Err(candidate_error(format!(
                "segment blob content hashes to {}, not to its key {}",
                content_key.to_hex(),
                key.to_hex()
            )));
        }
        let final_path = self.blob_path(key);
        let shard = final_path
            .parent()
            .ok_or_else(|| candidate_error("segment blob path has no parent directory"))?
            .to_path_buf();
        self.ensure_shard_directory(key, &shard)?;
        let (file, staging_path) = self.create_unique_staging_file(&shard, key)?;
        if let Err(err) = write_sync_and_rename(file, &staging_path, &final_path, content) {
            let _ = fs::remove_file(&staging_path);
            return Err(BenchError::io(&final_path, err));
        }
        sync_directory(&shard)
    }

    fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, BenchError> {
        let len_u64 = u64::try_from(len).map_err(|_| candidate_error("blob read length"))?;
        if offset
            .checked_add(len_u64)
            .is_none_or(|end| end > expected_len)
        {
            return Err(candidate_error(format!(
                "segment blob {} read {offset}+{len} exceeds its {expected_len} bytes",
                key.to_hex()
            )));
        }
        let mut file = self.open_pinned(key, expected_len)?;
        let path = self.blob_path(key);
        file.seek(SeekFrom::Start(offset))
            .map_err(|err| BenchError::io(&path, err))?;
        let mut slice = vec![0_u8; len];
        file.read_exact(&mut slice)
            .map_err(|err| BenchError::io(&path, err))?;
        Ok(slice)
    }

    fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), BenchError> {
        let mut file = self.open_pinned(key, expected_len)?;
        let path = self.blob_path(key);
        let mut hasher = Sha256::new();
        let mut buffer = vec![0_u8; VERIFY_READ_BUFFER_BYTES];
        loop {
            let read = file
                .read(&mut buffer)
                .map_err(|err| BenchError::io(&path, err))?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        let digest = SegmentBlobKey::from_sha256(hasher.finalize().into());
        if digest != key {
            return Err(candidate_error(format!(
                "segment blob {} hashes to {}; the stored blob is corrupt",
                key.to_hex(),
                digest.to_hex()
            )));
        }
        Ok(())
    }

    fn usage(&self) -> Result<SegmentBlobStoreUsage, BenchError> {
        let mut usage = SegmentBlobStoreUsage::default();
        for shard in fs::read_dir(&self.root).map_err(|err| BenchError::io(&self.root, err))? {
            let shard = shard.map_err(|err| BenchError::io(&self.root, err))?;
            let shard_path = shard.path();
            if !shard_path.is_dir() {
                continue;
            }
            for entry in
                fs::read_dir(&shard_path).map_err(|err| BenchError::io(&shard_path, err))?
            {
                let entry = entry.map_err(|err| BenchError::io(&shard_path, err))?;
                let entry_path = entry.path();
                let metadata = entry
                    .metadata()
                    .map_err(|err| BenchError::io(&entry_path, err))?;
                usage.stored_bytes = usage.stored_bytes.saturating_add(metadata.len());
                if entry_path.extension().and_then(|ext| ext.to_str())
                    == Some(SEGMENT_BLOB_EXTENSION)
                {
                    usage.object_count = usage.object_count.saturating_add(1);
                }
            }
        }
        Ok(usage)
    }
}

fn write_sync_and_rename(
    mut file: File,
    staging_path: &Path,
    final_path: &Path,
    content: &[u8],
) -> std::io::Result<()> {
    file.write_all(content)?;
    file.sync_all()?;
    drop(file);
    fs::rename(staging_path, final_path)
}

fn create_dir_all_durable(target: &Path) -> Result<(), BenchError> {
    create_dir_all_durable_with_sync(target, sync_directory)
}

fn create_dir_all_durable_with_sync<F>(target: &Path, mut sync_dir: F) -> Result<(), BenchError>
where
    F: FnMut(&Path) -> Result<(), BenchError>,
{
    if target.as_os_str().is_empty() {
        return Err(candidate_error("segment blob root path must not be empty"));
    }
    let mut missing = Vec::new();
    let mut cursor = Some(target);
    while let Some(dir) = cursor {
        if dir.as_os_str().is_empty() || dir.is_dir() {
            break;
        }
        missing.push(dir.to_path_buf());
        cursor = dir.parent();
    }
    let first_existing = cursor
        .filter(|dir| !dir.as_os_str().is_empty())
        .map(Path::to_path_buf);
    missing.reverse();
    for dir in &missing {
        match fs::create_dir(dir) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists && dir.is_dir() => {}
            Err(err) => return Err(BenchError::io(dir, err)),
        }
        sync_dir(dir)?;
        if let Some(parent) = existing_sync_parent(dir) {
            sync_dir(parent)?;
        }
    }
    if let Some(existing) = first_existing.as_deref() {
        let mut ancestor = Some(existing);
        let mut synced_current_dir = false;
        while let Some(dir) = ancestor {
            let sync_target = if dir.as_os_str().is_empty() {
                Path::new(".")
            } else {
                dir
            };
            if sync_target != Path::new(".") || !synced_current_dir {
                sync_dir(sync_target)?;
                if sync_target == Path::new(".") {
                    synced_current_dir = true;
                }
            }
            ancestor = dir.parent();
        }
    }
    Ok(())
}

fn existing_sync_parent(directory: &Path) -> Option<&Path> {
    directory.parent().map(|parent| {
        if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        }
    })
}

fn sync_directory(directory: &Path) -> Result<(), BenchError> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(|err| BenchError::io(directory, err))
}

/// Persists every segment of `bundles` durably in `store` on a blocking
/// worker and hands the bundles back for their catalog rows.
///
/// This is the first step of a seal: the catalog rows that reference these
/// blobs commit only after it returns.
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

#[cfg(test)]
mod tests {
    use super::*;

    fn store_in(directory: &Path) -> Result<LocalSegmentBlobStore, BenchError> {
        LocalSegmentBlobStore::open(&directory.join("blobs"))
    }

    #[test]
    fn put_then_read_returns_the_pinned_bytes() -> Result<(), BenchError> {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let store = store_in(directory.path())?;
        let content = b"zinder settled segment bytes".to_vec();
        let key = SegmentBlobKey::of_content(&content);
        store.put(key, &content)?;
        let len = u64::try_from(content.len()).map_err(|_| candidate_error("len"))?;
        assert_eq!(store.read_range(key, len, 7, 7)?, b"settled".to_vec());
        store.verify(key, len)?;
        assert!(store.read_range(key, len, len - 1, 2).is_err());
        let usage = store.usage()?;
        assert_eq!(usage.object_count, 1);
        assert_eq!(usage.stored_bytes, len);
        Ok(())
    }

    #[test]
    fn put_refuses_content_that_does_not_hash_to_its_key() -> Result<(), BenchError> {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let store = store_in(directory.path())?;
        let key = SegmentBlobKey::of_content(b"expected");
        let refused = store.put(key, b"different").err();
        assert!(refused.is_some_and(|err| err.to_string().contains("not to its key")));
        assert!(!store.blob_path(key).exists());
        assert_eq!(store.usage()?, SegmentBlobStoreUsage::default());
        Ok(())
    }

    #[test]
    fn retried_put_overwrites_an_orphaned_or_corrupt_blob() -> Result<(), BenchError> {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let store = store_in(directory.path())?;
        let content = vec![0x5a_u8; 4096];
        let key = SegmentBlobKey::of_content(&content);
        let len = u64::try_from(content.len()).map_err(|_| candidate_error("len"))?;
        store.put(key, &content)?;
        // A seal that crashed before its SQL commit leaves this blob behind;
        // damage it the way a torn copy would.
        let mut damaged = content.clone();
        damaged[100] ^= 0xff;
        fs::write(store.blob_path(key), &damaged)
            .map_err(|err| BenchError::io(store.blob_path(key), err))?;
        let corrupt = store.verify(key, len).err();
        assert!(corrupt.is_some_and(|err| err.to_string().contains("corrupt")));

        store.put(key, &content)?;
        store.verify(key, len)?;
        store.put(key, &content)?;
        assert_eq!(store.usage()?.object_count, 1);
        assert_eq!(store.usage()?.stored_bytes, len);
        Ok(())
    }

    #[test]
    fn reads_fail_closed_for_missing_or_resized_blobs() -> Result<(), BenchError> {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let store = store_in(directory.path())?;
        let content = vec![7_u8; 64];
        let key = SegmentBlobKey::of_content(&content);
        let missing = store.read_range(key, 64, 0, 8).err();
        assert!(missing.is_some_and(|err| err.to_string().contains("is missing")));
        store.put(key, &content)?;
        let resized = store.read_range(key, 65, 0, 8).err();
        assert!(resized.is_some_and(|err| err.to_string().contains("pins 65")));
        assert!(store.verify(key, 63).is_err());
        Ok(())
    }

    #[test]
    fn open_creates_nested_missing_ancestors_and_put_preserves_foreign_staging_file()
    -> Result<(), BenchError> {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let nested_root = directory.path().join("nested/a/b/blobs");
        let store = LocalSegmentBlobStore::open(&nested_root)?;
        assert!(nested_root.is_dir());

        let content = b"payload surviving foreign staging collision".to_vec();
        let key = SegmentBlobKey::of_content(&content);
        let len = u64::try_from(content.len()).map_err(|_| candidate_error("len"))?;
        let final_path = store.blob_path(key);
        let shard = final_path
            .parent()
            .ok_or_else(|| candidate_error("missing shard dir"))?;
        fs::create_dir_all(shard).map_err(|err| BenchError::io(shard, err))?;

        let foreign_staging = shard.join(format!(
            ".{}.{}.0.staging",
            key.to_hex(),
            std::process::id()
        ));
        let sentinel = b"foreign writer in flight";
        fs::write(&foreign_staging, sentinel)
            .map_err(|err| BenchError::io(&foreign_staging, err))?;

        store.put(key, &content)?;
        store.verify(key, len)?;
        assert_eq!(
            fs::read(&foreign_staging).map_err(|err| BenchError::io(&foreign_staging, err))?,
            sentinel
        );
        Ok(())
    }

    #[test]
    fn retrying_root_and_shard_creation_syncs_existing_dirs_and_parents() -> Result<(), BenchError>
    {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let root = directory.path().join("blobs");
        let first_attempt = create_dir_all_durable_with_sync(&root, |path| {
            if path == directory.path() {
                Err(BenchError::io(
                    path,
                    std::io::Error::other("injected parent sync failure"),
                ))
            } else {
                sync_directory(path)
            }
        });
        assert!(first_attempt.is_err());
        assert!(root.is_dir());

        let mut root_retry_synced = Vec::new();
        create_dir_all_durable_with_sync(&root, |path| {
            root_retry_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert!(root_retry_synced.contains(&root));
        assert!(root_retry_synced.contains(&directory.path().to_path_buf()));

        let store = LocalSegmentBlobStore::open(&root)?;
        let key = SegmentBlobKey::of_content(b"shard sync retry");
        let final_path = store.blob_path(key);
        let shard = final_path
            .parent()
            .ok_or_else(|| candidate_error("missing shard dir"))?
            .to_path_buf();
        assert!(
            store
                .ensure_shard_directory_with_sync(key, &shard, |path| {
                    if path == root {
                        Err(BenchError::io(
                            path,
                            std::io::Error::other("injected root sync failure"),
                        ))
                    } else {
                        sync_directory(path)
                    }
                })
                .is_err()
        );
        assert!(shard.is_dir());

        let mut shard_retry_synced = Vec::new();
        store.ensure_shard_directory_with_sync(key, &shard, |path| {
            shard_retry_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(shard_retry_synced, vec![shard.clone(), root.clone()]);

        let mut third_call_synced = Vec::new();
        store.ensure_shard_directory_with_sync(key, &shard, |path| {
            third_call_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(third_call_synced, Vec::<PathBuf>::new());

        let reopened = LocalSegmentBlobStore::open(&root)?;
        let mut reopened_synced = Vec::new();
        reopened.ensure_shard_directory_with_sync(key, &shard, |path| {
            reopened_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(reopened_synced, vec![shard, root]);
        Ok(())
    }

    #[test]
    fn retrying_nested_root_creation_syncs_preexisting_base_ancestor() -> Result<(), BenchError> {
        let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
        let nested_root = directory.path().join("a/b/blobs");
        let first_attempt = create_dir_all_durable_with_sync(&nested_root, |path| {
            if path == directory.path() {
                Err(BenchError::io(
                    path,
                    std::io::Error::other("injected base ancestor sync failure"),
                ))
            } else {
                sync_directory(path)
            }
        });
        assert!(first_attempt.is_err());
        assert!(directory.path().join("a").is_dir());

        let mut retry_synced = Vec::new();
        create_dir_all_durable_with_sync(&nested_root, |path| {
            retry_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert!(retry_synced.contains(&nested_root));
        assert!(retry_synced.contains(&directory.path().join("a")));
        assert!(retry_synced.contains(&directory.path().to_path_buf()));
        #[cfg(unix)]
        assert!(retry_synced.contains(&PathBuf::from("/")));
        Ok(())
    }

    #[test]
    fn retrying_relative_root_creation_syncs_current_directory() -> Result<(), BenchError> {
        const RELATIVE_ROOT_RETRY_CHILD_ENV: &str = "ZINDER_TEST_RELATIVE_BLOB_ROOT_CHILD";
        const TEST_PATH: &str = "postgres_segmented::segment_blob_store::tests::retrying_relative_root_creation_syncs_current_directory";

        if std::env::var_os(RELATIVE_ROOT_RETRY_CHILD_ENV).is_none() {
            let directory = tempfile::tempdir().map_err(|err| BenchError::io("tempdir", err))?;
            let current_exe =
                std::env::current_exe().map_err(|err| BenchError::io("current_exe", err))?;
            let output = std::process::Command::new(current_exe)
                .current_dir(directory.path())
                .env(RELATIVE_ROOT_RETRY_CHILD_ENV, "1")
                .args([TEST_PATH, "--exact", "--nocapture"])
                .output()
                .map_err(|err| BenchError::io("spawn child test", err))?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !output.status.success() || !stdout.contains("1 passed") {
                return Err(candidate_error(format!(
                    "relative root child test failed (status={}): stdout={stdout}; stderr={stderr}",
                    output.status
                )));
            }
            return Ok(());
        }

        let target = Path::new("blobs");
        let first_attempt = create_dir_all_durable_with_sync(target, |path| {
            if path == Path::new(".") {
                Err(BenchError::io(
                    path,
                    std::io::Error::other("injected relative parent sync failure"),
                ))
            } else {
                sync_directory(path)
            }
        });
        assert!(first_attempt.is_err());
        assert!(target.is_dir());

        let second_attempt = create_dir_all_durable_with_sync(target, |path| {
            if path == Path::new(".") {
                Err(BenchError::io(
                    path,
                    std::io::Error::other("injected relative parent sync failure on retry"),
                ))
            } else {
                sync_directory(path)
            }
        });
        assert!(second_attempt.is_err());

        let mut retry_synced = Vec::new();
        create_dir_all_durable_with_sync(target, |path| {
            retry_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(
            retry_synced,
            vec![PathBuf::from("blobs"), PathBuf::from(".")]
        );

        let mut dot_slash_synced = Vec::new();
        create_dir_all_durable_with_sync(Path::new("./blobs"), |path| {
            dot_slash_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(
            dot_slash_synced,
            vec![PathBuf::from("./blobs"), PathBuf::from(".")]
        );
        Ok(())
    }
}
