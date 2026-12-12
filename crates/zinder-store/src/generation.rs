//! Durable selection of a sibling store. Generation zero is the original directory.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Component, Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

#[derive(Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActiveSet {
    pub(crate) current: u64,
    pub(crate) retained: Vec<u64>,
    pub(crate) migration: Option<Migration>,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Migration {
    pub(crate) target: u64,
    pub(crate) version: u16,
    pub(crate) phase: Phase,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    Prepare,
    Transform,
    Verify,
}

// RocksDB keys its in-process lock registry by path. All aliases must select
// the same pointer and use the same physical LOCK name, including generation zero.
// Resolve once at the entry point so a retargeted alias cannot redirect a held lock.
pub(crate) fn logical_root(root: &Path) -> io::Result<PathBuf> {
    match root.canonicalize() {
        Ok(resolved) => Ok(resolved),
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                && root.file_name().is_some()
                && !root.is_symlink() =>
        {
            Ok(root.to_owned())
        }
        Err(error) => Err(error),
    }
}

fn sibling(root: &Path, suffix: &str) -> io::Result<PathBuf> {
    let mut name = root
        .file_name()
        .ok_or_else(|| io::Error::other("store has no directory name"))?
        .to_owned();
    name.push(suffix);
    Ok(root.with_file_name(name))
}

fn parent(root: &Path) -> &Path {
    root.parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

pub(crate) fn path(root: &Path, id: u64) -> io::Result<PathBuf> {
    if id == 0 {
        return Ok(root.to_owned());
    }
    sibling(root, &format!(".generation-{id:016x}"))
}

// A secondary can create its leaf directory. A retained name can also be
// temporarily absent if pruning stopped before the active set was updated.
fn directory_identity(path: &Path) -> io::Result<impl Eq + use<>> {
    #[cfg(unix)]
    let resolve = |path: &Path| {
        use std::os::unix::fs::MetadataExt as _;
        path.metadata().map(|meta| (meta.dev(), meta.ino()))
    };
    #[cfg(not(unix))]
    let resolve = Path::canonicalize;
    match resolve(path) {
        Ok(identity) => Ok((identity, None)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let name = path.file_name().ok_or(error)?;
            Ok((resolve(parent(path))?, Some(name.to_owned())))
        }
        Err(error) => Err(error),
    }
}

/// Keep the resolved directory alive even when a sibling becomes active.
pub(crate) fn pin(path: &Path) -> io::Result<File> {
    let directory = File::open(path)?;
    directory.try_lock_shared().map_err(io::Error::from)?;
    Ok(directory)
}

/// A reader can outlive publication. Only prune after the last handle closes.
pub(crate) fn lock_retired(path: &Path) -> io::Result<File> {
    if path.is_symlink() || !path.is_dir() {
        return Err(io::Error::other("invalid retired generation directory"));
    }
    let directory = File::open(path)?;
    directory.try_lock().map_err(|error| {
        io::Error::other(format!(
            "retained generation {} is in use: {error}",
            path.display()
        ))
    })?;
    Ok(directory)
}

pub(crate) fn new_id(root: &Path) -> io::Result<u64> {
    let id = getrandom::u64().map_err(io::Error::other)?;
    if id == 0 || path(root, id)?.try_exists()? {
        return Err(io::Error::other("generation path already exists"));
    }
    Ok(id)
}

impl ActiveSet {
    pub(crate) fn rejects_secondary_path(&self, root: &Path, candidate: &Path) -> io::Result<bool> {
        // Creating a missing parent can change where a subsequent ".." resolves.
        if candidate
            .components()
            .any(|part| part == Component::ParentDir)
        {
            return Ok(true);
        }
        // Validate the existing prefix before creating any missing parents.
        // A missing retained sibling must stay reserved until prune commits.
        let absolute = std::path::absolute(candidate)?;
        let mut existing = absolute.as_path();
        let mut first_missing = None;
        while !existing.try_exists()? {
            if existing.file_name().is_none() || existing.is_symlink() {
                return Err(io::Error::other("unresolvable secondary metadata path"));
            }
            first_missing = Some(existing);
            existing = parent(existing);
        }
        let candidate = directory_identity(first_missing.unwrap_or(existing))?;
        let original = directory_identity(root)?;
        let siblings = std::iter::once(self.current)
            .chain(self.retained.iter().copied())
            .filter(|&id| id != 0)
            .map(|id| directory_identity(&path(root, id)?))
            .collect::<io::Result<Vec<_>>>()?;
        let protected = |identity| original == identity || siblings.contains(&identity);
        if protected(candidate) {
            return Ok(true);
        }
        // Prune removes siblings and the original segments tree recursively.
        // Compare resolved ancestors by identity to include aliases and bind mounts.
        for ancestor in existing.canonicalize()?.ancestors() {
            if protected(directory_identity(ancestor)?) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn read(root: &Path) -> io::Result<Self> {
        let pointer = sibling(root, ".active")?;
        let bytes = match fs::read(&pointer) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        let set: Self = serde_json::from_slice(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if set.retained.contains(&set.current)
            || set.migration.is_some_and(|job| {
                job.target == 0 || job.target == set.current || set.retained.contains(&job.target)
            })
            || !path(root, set.current)?.join("CURRENT").is_file()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid active store generation",
            ));
        }
        Ok(set)
    }

    pub(crate) fn persist(&self, root: &Path) -> io::Result<()> {
        let pointer = sibling(root, ".active")?;
        let parent = parent(&pointer);
        let mut file = NamedTempFile::new_in(parent)?;
        file.write_all(&serde_json::to_vec(self)?)?;
        file.as_file().sync_all()?;
        file.persist(&pointer)?;
        File::open(parent)?.sync_all()
    }

    pub(crate) fn finish_prune(mut self, root: &Path) -> io::Result<()> {
        // Make removals durable before the pointer loses the IDs needed for a retry.
        File::open(parent(&sibling(root, ".active")?))?.sync_all()?;
        self.retained.clear();
        self.persist(root)
    }

    pub(crate) fn publish(mut self, root: &Path, id: u64) -> io::Result<()> {
        self.retained.push(self.current);
        self.current = id;
        self.migration = None;
        self.persist(root)
    }
}
