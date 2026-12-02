//! Durable local filesystem [`SegmentBlobStore`] backend.
//!
//! Blobs live at `<root>/<hex[..2]>/<hex>.zseg`. Each `put` verifies the
//! digest, writes to a process-unique staging file in the shard directory,
//! calls `sync_all()`, atomically renames over the final path, and syncs the
//! shard directory so a crash leaves either the complete blob or no blob at its
//! final path.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use crate::{
    SEGMENT_BLOB_EXTENSION, SegmentBlobError, SegmentBlobKey, SegmentBlobStore,
    SegmentBlobStoreUsage, validate_range_bounds, verify_put_digest,
};

const VERIFY_READ_BUFFER_BYTES: usize = 1024 * 1024;
const MAX_STAGING_ATTEMPTS: usize = 64;

/// Local filesystem [`SegmentBlobStore`].
#[derive(Clone)]
pub struct FsSegmentBlobStore {
    root: PathBuf,
    staging_counter: Arc<AtomicU64>,
    synced_shards: Arc<[Mutex<bool>; 256]>,
}

impl fmt::Debug for FsSegmentBlobStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FsSegmentBlobStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl FsSegmentBlobStore {
    /// Opens or creates the store at `root`, syncing newly created ancestor
    /// directories for crash durability.
    pub fn open(root: &Path) -> Result<Self, SegmentBlobError> {
        create_dir_all_durable(root)?;
        Ok(Self {
            root: root.to_path_buf(),
            staging_counter: Arc::new(AtomicU64::new(0)),
            synced_shards: Arc::new(std::array::from_fn(|_| Mutex::new(false))),
        })
    }

    /// Opens the store at `root` wrapped in an `Arc<Self>`.
    pub fn open_shared(root: &Path) -> Result<Arc<Self>, SegmentBlobError> {
        Ok(Arc::new(Self::open(root)?))
    }

    /// Root directory of this local blob store.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Filesystem path at which `key` is stored.
    #[must_use]
    pub fn blob_path(&self, key: SegmentBlobKey) -> PathBuf {
        let key_hex = key.to_hex();
        self.root
            .join(&key_hex[..2])
            .join(format!("{key_hex}.{SEGMENT_BLOB_EXTENSION}"))
    }

    /// Blocking variant of [`SegmentBlobStore::put`].
    pub fn put_sync(&self, key: SegmentBlobKey, content: &[u8]) -> Result<(), SegmentBlobError> {
        verify_put_digest(key, content)?;
        let final_path = self.blob_path(key);
        let shard = final_path
            .parent()
            .ok_or_else(|| SegmentBlobError::config("segment blob path has no parent directory"))?
            .to_path_buf();
        self.ensure_shard_directory(key, &shard)?;
        let (file, staging_path) = self.create_unique_staging_file(&shard, key)?;
        if let Err(err) = write_sync_and_rename(file, &staging_path, &final_path, content) {
            drop(fs::remove_file(&staging_path));
            return Err(io_error(&final_path, err));
        }
        sync_directory(&shard)
    }

    /// Blocking variant of [`SegmentBlobStore::head`].
    pub fn head_sync(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError> {
        let path = self.blob_path(key);
        match fs::metadata(&path) {
            Ok(metadata) => Ok(Some(metadata.len())),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(io_error(&path, err)),
        }
    }

    /// Blocking variant of [`SegmentBlobStore::read_range`].
    pub fn read_range_sync(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Bytes, SegmentBlobError> {
        validate_range_bounds(key, expected_len, offset, len)?;
        let mut file = self.open_pinned(key, expected_len)?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        let path = self.blob_path(key);
        file.seek(SeekFrom::Start(offset))
            .map_err(|err| io_error(&path, err))?;
        let mut slice = vec![0_u8; len];
        file.read_exact(&mut slice)
            .map_err(|err| io_error(&path, err))?;
        Ok(Bytes::from(slice))
    }

    /// Blocking variant of [`SegmentBlobStore::verify`].
    pub fn verify_sync(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
    ) -> Result<(), SegmentBlobError> {
        let mut file = self.open_pinned(key, expected_len)?;
        let path = self.blob_path(key);
        let mut hasher = Sha256::new();
        let mut buffer = vec![0_u8; VERIFY_READ_BUFFER_BYTES];
        loop {
            let read_bytes = file.read(&mut buffer).map_err(|err| io_error(&path, err))?;
            if read_bytes == 0 {
                break;
            }
            hasher.update(&buffer[..read_bytes]);
        }
        let actual = SegmentBlobKey::from_sha256(hasher.finalize().into());
        if actual != key {
            return Err(SegmentBlobError::DigestMismatch { key, actual });
        }
        Ok(())
    }

    /// Blocking variant of [`SegmentBlobStore::usage`].
    pub fn usage_sync(&self) -> Result<SegmentBlobStoreUsage, SegmentBlobError> {
        let mut usage = SegmentBlobStoreUsage::default();
        for shard in fs::read_dir(&self.root).map_err(|err| io_error(&self.root, err))? {
            let shard = shard.map_err(|err| io_error(&self.root, err))?;
            let shard_path = shard.path();
            if !shard_path.is_dir() {
                continue;
            }
            accumulate_shard_usage(&shard_path, &mut usage)?;
        }
        Ok(usage)
    }

    fn open_pinned(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
    ) -> Result<File, SegmentBlobError> {
        let path = self.blob_path(key);
        let file = File::open(&path).map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                SegmentBlobError::Missing {
                    key,
                    location: self.root.display().to_string(),
                }
            } else {
                io_error(&path, err)
            }
        })?;
        let stored_len = file.metadata().map_err(|err| io_error(&path, err))?.len();
        if stored_len != expected_len {
            return Err(SegmentBlobError::LengthMismatch {
                key,
                expected: expected_len,
                actual: stored_len,
            });
        }
        Ok(file)
    }

    fn ensure_shard_directory(
        &self,
        key: SegmentBlobKey,
        shard: &Path,
    ) -> Result<(), SegmentBlobError> {
        self.ensure_shard_directory_with_sync(key, shard, sync_directory)
    }

    fn ensure_shard_directory_with_sync<F>(
        &self,
        key: SegmentBlobKey,
        shard: &Path,
        mut sync_dir: F,
    ) -> Result<(), SegmentBlobError>
    where
        F: FnMut(&Path) -> Result<(), SegmentBlobError>,
    {
        let shard_idx = usize::from(key.as_bytes()[0]);
        let mut synced = self.synced_shards[shard_idx].lock();
        if *synced {
            return Ok(());
        }
        match fs::create_dir(shard) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists && shard.is_dir() => {}
            Err(err) => return Err(io_error(shard, err)),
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
    ) -> Result<(File, PathBuf), SegmentBlobError> {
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
                Err(err) => return Err(io_error(&staging_path, err)),
            }
        }
        Err(SegmentBlobError::Io {
            path: shard.display().to_string(),
            source: std::io::Error::other(format!(
                "exhausted {MAX_STAGING_ATTEMPTS} staging filenames for segment blob {key_hex}"
            )),
        })
    }
}

#[async_trait]
impl SegmentBlobStore for FsSegmentBlobStore {
    async fn put(&self, key: SegmentBlobKey, content: Bytes) -> Result<(), SegmentBlobError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.put_sync(key, &content))
            .await
            .map_err(|err| task_join_error("put", &err))?
    }

    async fn head(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let path = store.blob_path(key);
            match fs::metadata(&path) {
                Ok(metadata) => Ok(Some(metadata.len())),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
                Err(err) => Err(io_error(&path, err)),
            }
        })
        .await
        .map_err(|err| task_join_error("head", &err))?
    }

    async fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Bytes, SegmentBlobError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.read_range_sync(key, expected_len, offset, len))
            .await
            .map_err(|err| task_join_error("read_range", &err))?
    }

    async fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), SegmentBlobError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.verify_sync(key, expected_len))
            .await
            .map_err(|err| task_join_error("verify", &err))?
    }

    async fn usage(&self) -> Result<Option<SegmentBlobStoreUsage>, SegmentBlobError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.usage_sync().map(Some))
            .await
            .map_err(|err| task_join_error("usage", &err))?
    }
}

fn task_join_error(operation: &'static str, err: &tokio::task::JoinError) -> SegmentBlobError {
    SegmentBlobError::Transport {
        operation,
        reason: format!("filesystem worker failed: {err}"),
        retryable: false,
    }
}

fn accumulate_shard_usage(
    shard_path: &Path,
    usage: &mut SegmentBlobStoreUsage,
) -> Result<(), SegmentBlobError> {
    for entry in fs::read_dir(shard_path).map_err(|err| io_error(shard_path, err))? {
        let entry = entry.map_err(|err| io_error(shard_path, err))?;
        let entry_path = entry.path();
        let metadata = entry.metadata().map_err(|err| io_error(&entry_path, err))?;
        usage.stored_bytes = usage.stored_bytes.saturating_add(metadata.len());
        if entry_path.extension().and_then(|ext| ext.to_str()) == Some(SEGMENT_BLOB_EXTENSION) {
            usage.object_count = usage.object_count.saturating_add(1);
        }
    }
    Ok(())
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

/// Creates `target` and every missing ancestor, syncing each created directory
/// and its parent chain.
pub fn create_dir_all_durable(target: &Path) -> Result<(), SegmentBlobError> {
    create_dir_all_durable_with_sync(target, sync_directory)
}

fn create_dir_all_durable_with_sync<F>(
    target: &Path,
    mut sync_dir: F,
) -> Result<(), SegmentBlobError>
where
    F: FnMut(&Path) -> Result<(), SegmentBlobError>,
{
    if target.as_os_str().is_empty() {
        return Err(SegmentBlobError::config(
            "segment blob root path must not be empty",
        ));
    }
    let (missing, first_existing) = collect_missing_ancestors(target);
    for dir in &missing {
        match fs::create_dir(dir) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists && dir.is_dir() => {}
            Err(err) => return Err(io_error(dir, err)),
        }
        sync_dir(dir)?;
        if let Some(parent) = existing_sync_parent(dir) {
            sync_dir(parent)?;
        }
    }
    if let Some(existing) = first_existing.as_deref() {
        sync_ancestor_chain(existing, &mut sync_dir)?;
    }
    Ok(())
}

fn collect_missing_ancestors(target: &Path) -> (Vec<PathBuf>, Option<PathBuf>) {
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
    (missing, first_existing)
}

fn sync_ancestor_chain<F>(existing: &Path, sync_dir: &mut F) -> Result<(), SegmentBlobError>
where
    F: FnMut(&Path) -> Result<(), SegmentBlobError>,
{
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

fn sync_directory(directory: &Path) -> Result<(), SegmentBlobError> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(|err| io_error(directory, err))
}

fn io_error(path: &Path, source: std::io::Error) -> SegmentBlobError {
    SegmentBlobError::Io {
        path: path.display().to_string(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store_in(directory: &Path) -> Result<FsSegmentBlobStore, SegmentBlobError> {
        FsSegmentBlobStore::open(&directory.join("blobs"))
    }

    #[test]
    fn put_then_read_returns_the_pinned_bytes() -> Result<(), SegmentBlobError> {
        let directory = tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
        let store = store_in(directory.path())?;
        let content = b"zinder settled segment bytes".to_vec();
        let key = SegmentBlobKey::of_content(&content);
        store.put_sync(key, &content)?;
        let len = u64::try_from(content.len())
            .map_err(|_| SegmentBlobError::config("content length overflow"))?;
        assert_eq!(store.read_range_sync(key, len, 7, 7)?.as_ref(), b"settled");
        store.verify_sync(key, len)?;
        assert!(store.read_range_sync(key, len, len - 1, 2).is_err());
        let usage = store.usage_sync()?;
        assert_eq!(usage.object_count, 1);
        assert_eq!(usage.stored_bytes, len);
        Ok(())
    }

    #[test]
    fn put_refuses_content_that_does_not_hash_to_its_key() -> Result<(), SegmentBlobError> {
        let directory = tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
        let store = store_in(directory.path())?;
        let key = SegmentBlobKey::of_content(b"expected");
        let refused = store.put_sync(key, b"different").err();
        assert!(matches!(
            refused,
            Some(SegmentBlobError::DigestMismatch { .. })
        ));
        assert!(!store.blob_path(key).exists());
        assert_eq!(store.usage_sync()?, SegmentBlobStoreUsage::default());
        Ok(())
    }

    #[test]
    fn retried_put_overwrites_an_orphaned_or_corrupt_blob() -> Result<(), SegmentBlobError> {
        let directory = tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
        let store = store_in(directory.path())?;
        let content = vec![0x5a_u8; 4096];
        let key = SegmentBlobKey::of_content(&content);
        let len = u64::try_from(content.len())
            .map_err(|_| SegmentBlobError::config("content length overflow"))?;
        store.put_sync(key, &content)?;
        let mut damaged = content.clone();
        damaged[100] ^= 0xff;
        fs::write(store.blob_path(key), &damaged)
            .map_err(|err| io_error(&store.blob_path(key), err))?;
        let corrupt = store.verify_sync(key, len).err();
        assert!(matches!(
            corrupt,
            Some(SegmentBlobError::DigestMismatch { .. })
        ));

        store.put_sync(key, &content)?;
        store.verify_sync(key, len)?;
        store.put_sync(key, &content)?;
        assert_eq!(store.usage_sync()?.object_count, 1);
        assert_eq!(store.usage_sync()?.stored_bytes, len);
        Ok(())
    }

    #[test]
    fn reads_fail_closed_for_missing_or_resized_blobs() -> Result<(), SegmentBlobError> {
        let directory = tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
        let store = store_in(directory.path())?;
        let content = vec![7_u8; 64];
        let key = SegmentBlobKey::of_content(&content);
        let missing = store.read_range_sync(key, 64, 0, 8).err();
        assert!(matches!(missing, Some(SegmentBlobError::Missing { .. })));
        store.put_sync(key, &content)?;
        let resized = store.read_range_sync(key, 65, 0, 8).err();
        assert!(matches!(
            resized,
            Some(SegmentBlobError::LengthMismatch { .. })
        ));
        assert!(store.verify_sync(key, 63).is_err());
        Ok(())
    }

    #[test]
    fn open_creates_nested_missing_ancestors_and_put_preserves_foreign_staging_file()
    -> Result<(), SegmentBlobError> {
        let directory = tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
        let nested_root = directory.path().join("nested/a/b/blobs");
        let store = FsSegmentBlobStore::open(&nested_root)?;
        assert!(nested_root.is_dir());

        let content = b"payload surviving foreign staging collision".to_vec();
        let key = SegmentBlobKey::of_content(&content);
        let len = u64::try_from(content.len())
            .map_err(|_| SegmentBlobError::config("content length overflow"))?;
        let final_path = store.blob_path(key);
        let shard = final_path
            .parent()
            .ok_or_else(|| SegmentBlobError::config("missing shard dir"))?;
        fs::create_dir_all(shard).map_err(|err| io_error(shard, err))?;

        let foreign_staging = shard.join(format!(
            ".{}.{}.0.staging",
            key.to_hex(),
            std::process::id()
        ));
        let sentinel = b"foreign writer in flight";
        fs::write(&foreign_staging, sentinel).map_err(|err| io_error(&foreign_staging, err))?;

        store.put_sync(key, &content)?;
        store.verify_sync(key, len)?;
        assert_eq!(
            fs::read(&foreign_staging).map_err(|err| io_error(&foreign_staging, err))?,
            sentinel
        );
        Ok(())
    }

    #[test]
    fn retrying_root_and_shard_creation_syncs_existing_dirs_and_parents()
    -> Result<(), SegmentBlobError> {
        let directory = tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
        let root = directory.path().join("blobs");
        let first_attempt = create_dir_all_durable_with_sync(&root, |path| {
            if path == directory.path() {
                Err(io_error(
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

        let store = FsSegmentBlobStore::open(&root)?;
        let key = SegmentBlobKey::of_content(b"shard sync retry");
        let final_path = store.blob_path(key);
        let shard = final_path
            .parent()
            .ok_or_else(|| SegmentBlobError::config("missing shard dir"))?
            .to_path_buf();
        assert!(
            store
                .ensure_shard_directory_with_sync(key, &shard, |path| {
                    if path == root {
                        Err(io_error(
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
        assert_eq!(shard_retry_synced, vec![shard.clone(), root]);

        let mut third_call_synced = Vec::new();
        store.ensure_shard_directory_with_sync(key, &shard, |path| {
            third_call_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(third_call_synced, Vec::<PathBuf>::new());
        Ok(())
    }

    #[test]
    fn retrying_relative_root_creation_syncs_current_directory() -> Result<(), SegmentBlobError> {
        const RELATIVE_ROOT_RETRY_CHILD_ENV: &str = "ZINDER_TEST_RELATIVE_BLOB_ROOT_CHILD";
        const TEST_PATH: &str =
            "fs::tests::retrying_relative_root_creation_syncs_current_directory";

        if std::env::var_os(RELATIVE_ROOT_RETRY_CHILD_ENV).is_none() {
            let directory =
                tempfile::tempdir().map_err(|err| io_error(Path::new("tempdir"), err))?;
            let current_exe =
                std::env::current_exe().map_err(|err| io_error(Path::new("current_exe"), err))?;
            let output = std::process::Command::new(current_exe)
                .current_dir(directory.path())
                .env(RELATIVE_ROOT_RETRY_CHILD_ENV, "1")
                .args([TEST_PATH, "--exact", "--nocapture"])
                .output()
                .map_err(|err| io_error(Path::new("spawn child test"), err))?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !output.status.success() || !stdout.contains("1 passed") {
                return Err(SegmentBlobError::Io {
                    path: TEST_PATH.to_owned(),
                    source: std::io::Error::other(format!(
                        "relative root child test failed (status={}): stdout={stdout}; stderr={stderr}",
                        output.status
                    )),
                });
            }
            return Ok(());
        }

        let target = Path::new("blobs");
        let first_attempt = create_dir_all_durable_with_sync(target, |path| {
            if path == Path::new(".") {
                Err(io_error(
                    path,
                    std::io::Error::other("injected relative parent sync failure"),
                ))
            } else {
                sync_directory(path)
            }
        });
        assert!(first_attempt.is_err());
        assert!(target.is_dir());

        let mut retry_synced = Vec::new();
        create_dir_all_durable_with_sync(target, |path| {
            retry_synced.push(path.to_path_buf());
            sync_directory(path)
        })?;
        assert_eq!(
            retry_synced,
            vec![PathBuf::from("blobs"), PathBuf::from(".")]
        );
        Ok(())
    }
}
