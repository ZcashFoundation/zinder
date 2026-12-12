//! Durable selection of a sibling store. Generation zero is the original directory.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Component, Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

const GENERATION_PREFIX: &str = ".generation-";
pub(crate) const SECONDARY_PATH_REFUSAL: &str = "secondary metadata path must omit '..' and stay outside the store, its generations, and reserved sibling paths";

#[derive(Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActiveSet {
    pub(crate) current: u64,
    pub(crate) retained: Vec<u64>,
    pub(crate) migration: Option<Migration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rebuild: Option<u64>,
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

// The pointer, lock, and sibling generations must share the root's mount.
// A bind mount can have the same device as its parent.
fn derived_root(configured: &Path) -> io::Result<PathBuf> {
    checked_derived_root(configured, is_mount_root)
}

fn checked_derived_root(
    configured: &Path,
    mounted: impl FnOnce(&Path) -> io::Result<bool>,
) -> io::Result<PathBuf> {
    let root = logical_root(configured)?;
    if root.parent().is_none() || (root.try_exists()? && mounted(&root)?) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "derived store {} is a mount root. To keep rebuilt generations and their active pointer on persistent storage, mount the parent directory and configure a subdirectory for this store",
                root.display()
            ),
        ));
    }
    Ok(root)
}

#[cfg(target_os = "linux")]
fn is_mount_root(root: &Path) -> io::Result<bool> {
    use rustix::fs::{AtFlags, CWD, StatxAttributes, StatxFlags, statx};
    use std::os::fd::AsRawFd as _;

    if let Ok(stat) = statx(CWD, root, AtFlags::empty(), StatxFlags::empty())
        && stat
            .stx_attributes_mask
            .contains(StatxAttributes::MOUNT_ROOT)
    {
        return Ok(stat.stx_attributes.contains(StatxAttributes::MOUNT_ROOT));
    }

    // Older kernels expose the mount ID through fdinfo but not statx.
    let mount_id = |path: &Path| -> io::Result<u64> {
        let directory = File::open(path)?;
        let metadata = fs::read_to_string(format!("/proc/self/fdinfo/{}", directory.as_raw_fd()))?;
        metadata
            .lines()
            .find_map(|line| line.strip_prefix("mnt_id:"))
            .and_then(|id| id.trim().parse().ok())
            .ok_or_else(|| io::Error::other("cannot determine the derived store mount ID"))
    };
    Ok(mount_id(root)? != mount_id(parent(root))?)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn is_mount_root(root: &Path) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    Ok(root.metadata()?.dev() != parent(root).metadata()?.dev())
}

#[cfg(not(unix))]
fn is_mount_root(root: &Path) -> io::Result<bool> {
    Ok(root.canonicalize()?.parent().is_none())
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
    sibling(root, &format!("{GENERATION_PREFIX}{id:016x}"))
}

// A secondary can start before a writer reserves a generation or creates its
// work directories. Protect those names only in the store's own parent.
fn reserved_sibling(root: &Path, candidate: &Path) -> io::Result<bool> {
    let (Some(store), Some(name)) = (root.file_name(), candidate.file_name()) else {
        return Ok(false);
    };
    let Some(suffix) = name
        .as_encoded_bytes()
        .strip_prefix(store.as_encoded_bytes())
    else {
        return Ok(false);
    };
    let reserved = matches!(
        suffix,
        b".active"
            | b".rebuild-lock"
            | b".build-lock"
            | b".initializing"
            | b".projection-load-staging"
    ) || suffix
        .strip_prefix(GENERATION_PREFIX.as_bytes())
        .and_then(|name| name.split_at_checked(16))
        .is_some_and(|(id, rest)| {
            id.iter().all(u8::is_ascii_hexdigit) && (rest.is_empty() || rest.starts_with(b"."))
        });
    Ok(reserved && directory_identity(parent(candidate))? == directory_identity(parent(root))?)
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
    fn owned_directories(&self, root: &Path) -> impl Iterator<Item = io::Result<PathBuf>> {
        let Self {
            current,
            retained,
            migration,
            rebuild,
        } = self;
        let siblings = std::iter::once(*current)
            .chain(retained.iter().copied())
            .chain(migration.map(|job| job.target))
            .chain(*rebuild)
            .filter(|&id| id != 0);
        std::iter::once(Ok(root.to_owned()))
            .chain(siblings.map(move |id| path(root, id)))
            .chain(rebuild.map(|id| sibling(&path(root, id)?, ".discarding")))
    }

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
        let owned = self
            .owned_directories(root)
            .map(|dir| directory_identity(&dir?))
            .collect::<io::Result<Vec<_>>>()?;
        // A symlink can lead into a generation or out of a directory that
        // discard will remove. Check both paths, including bind mount aliases.
        let resolved = existing.canonicalize()?;
        let aliases = (resolved != existing).then(|| resolved.ancestors());
        for directory in first_missing
            .into_iter()
            .chain(existing.ancestors())
            .chain(aliases.into_iter().flatten())
        {
            if owned.contains(&directory_identity(directory)?) || reserved_sibling(root, directory)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn read(root: &Path) -> io::Result<Self> {
        Ok(Self::published(root)?.map_or_default(|(set, _)| set))
    }

    fn published(root: &Path) -> io::Result<Option<(Self, PathBuf)>> {
        let pointer = sibling(root, ".active")?;
        let bytes = match fs::read(&pointer) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if pointer.is_symlink() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("dangling active store pointer {}", pointer.display()),
                    ));
                }
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let set: Self = serde_json::from_slice(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if set.retained.contains(&set.current)
            || set.rebuild.is_some_and(|id| {
                id == 0
                    || id == set.current
                    || set.retained.contains(&id)
                    || set.migration.is_some()
            })
            || set.migration.is_some_and(|job| {
                job.target == 0 || job.target == set.current || set.retained.contains(&job.target)
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid active store generation",
            ));
        }
        // The journal reserves an unpublished sibling, never the selected
        // directory. Only the reserved path may still need initialization.
        let selected = path(root, set.current)?;
        let current = selected.join("CURRENT");
        if !current.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "active store pointer {} selects a missing or inaccessible RocksDB file {}",
                    pointer.display(),
                    current.display()
                ),
            ));
        }
        Ok(Some((set, selected)))
    }

    fn select_derived(root: &Path) -> io::Result<(Self, PathBuf)> {
        let reason = zinder_proto::v1::ops::ErrorReason::StorageUnavailable.as_str_name();
        let Some((set, selected)) = Self::published(root)
            .map_err(|error| io::Error::new(error.kind(), format!("{reason}: {error}")))?
        else {
            return Ok((Self::default(), root.to_owned()));
        };
        if set.migration.is_some() {
            return Err(io::Error::other(
                "canonical migration pending on derived path",
            ));
        }
        let current = selected.join("CURRENT");
        File::open(&current).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "{reason}: cannot read selected generation {}: {error}",
                    current.display()
                ),
            )
        })?;
        Ok((set, selected))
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

/// A secondary's pinned physical generation and the logical root it follows.
/// The directory lock outlives the database and blocks retirement during reads.
pub struct SecondaryGeneration {
    root: PathBuf,
    id: u64,
    primary: PathBuf,
    _pin: File,
    metadata: Option<tempfile::TempDir>,
}

impl SecondaryGeneration {
    pub(crate) fn pinned(root: &Path, id: u64, primary: PathBuf, pin: File) -> Self {
        Self {
            root: root.to_owned(),
            id,
            primary,
            _pin: pin,
            metadata: None,
        }
    }

    /// Pins the selected wallet or view store. Replacement readers need their
    /// own metadata while in-flight requests still own the previous database.
    pub fn open_derived(root: &Path, secondary: &Path) -> io::Result<Self> {
        let root = &derived_root(root)?;
        let (set, primary) = ActiveSet::select_derived(root)?;
        if set.rejects_secondary_path(root, secondary)? {
            return Err(io::Error::other(SECONDARY_PATH_REFUSAL));
        }
        let lock = pin(&primary)?;
        let mut generation = Self::pinned(root, set.current, primary, lock);
        if set.current != 0 {
            if !secondary.is_dir() {
                fs::create_dir(secondary)?;
            }
            generation.metadata = Some(
                tempfile::Builder::new()
                    .prefix("secondary-")
                    .tempdir_in(secondary)?,
            );
        }
        Ok(generation)
    }

    /// Logical path to resolve again after a generation change.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The physical database protected by this reader.
    #[must_use]
    pub fn primary_path(&self) -> &Path {
        &self.primary
    }

    /// Metadata directory reserved for this attachment.
    #[must_use]
    pub fn secondary_path<'a>(&'a self, original: &'a Path) -> &'a Path {
        self.metadata
            .as_ref()
            .map_or(original, tempfile::TempDir::path)
    }

    /// Whether this wallet or view reader can still serve after a catch-up.
    pub fn is_current(&self) -> io::Result<bool> {
        self.check_selection(|root| {
            let set = ActiveSet::read(root)?;
            if set.migration.is_some() {
                return Err(io::Error::other("migration pending on derived path"));
            }
            Ok(set.current)
        })
    }

    pub(crate) fn check_selection<E>(
        &self,
        resolve: impl FnOnce(&Path) -> Result<u64, E>,
    ) -> Result<bool, E> {
        Ok(resolve(&self.root)? == self.id)
    }
}

/// Exclusive staging area for rebuilding a wallet or view container from canonical history.
///
/// Readers keep resolving the original generation until its owner has verified
/// READY and called [`Self::publish`]. A restart can reuse the staging path.
pub struct DerivedStoreRebuild {
    root: PathBuf,
    staging: PathBuf,
    selected: ActiveSet,
    _lock: File,
}

impl DerivedStoreRebuild {
    /// Resolves the selected generation without creating any files.
    ///
    /// Only a store with no pointer can start at a fresh path. A published
    /// generation must have a readable `CURRENT` file, even during a rebuild.
    /// The configured directory must share its parent's mount so a replacement
    /// and its active pointer stay on the same volume as generation zero.
    pub fn active_path(root: &Path) -> io::Result<PathBuf> {
        let root = &derived_root(root)?;
        let (_, selected) = ActiveSet::select_derived(root)?;
        Ok(selected)
    }

    /// Returns whether the writer has reserved a replacement and still owes publication.
    /// The reservation survives interruption, including before the first replay page.
    pub fn is_pending(root: &Path) -> io::Result<bool> {
        let (set, _) = ActiveSet::select_derived(&derived_root(root)?)?;
        Ok(set.rebuild.is_some())
    }

    /// Reserves a sibling only if the generation refused by admission is still selected.
    pub fn begin(root: &Path, refused: &Path) -> io::Result<Self> {
        let resolved = derived_root(root)?;
        let refused = if refused == root {
            resolved.as_path()
        } else {
            refused
        };
        let root = resolved.as_path();
        let lock = Self::writer_lock(root)?;
        let mut selected = ActiveSet::read(root)?;
        if !refused.join("CURRENT").is_file()
            || path(root, selected.current)? != refused
            || selected.migration.is_some()
        {
            return Err(io::Error::other(
                "derived generation changed during admission",
            ));
        }
        let id = if let Some(id) = selected.rebuild {
            id
        } else {
            let id = new_id(root)?;
            selected.rebuild = Some(id);
            selected.persist(root)?;
            id
        };
        let staging = path(root, id)?;
        // A crash during recursive deletion must never expose a half-deleted DB to admission.
        let discarded = sibling(&staging, ".discarding")?;
        if discarded.try_exists()? {
            fs::remove_dir_all(discarded)?;
        }
        Ok(Self {
            root: root.to_owned(),
            staging,
            selected,
            _lock: lock,
        })
    }

    fn writer_lock(root: &Path) -> io::Result<File> {
        // The active pointer is replaced at publication. Lock a stable sibling
        // so pruning and rebuilding can never overwrite each other's selection.
        let lock = File::options()
            .create(true)
            .append(true)
            .open(sibling(root, ".rebuild-lock")?)?;
        lock.try_lock().map_err(io::Error::from)?;
        Ok(lock)
    }

    /// Reclaims superseded derived databases. A busy reader leaves the
    /// generation listed for a later retry. The active database is untouched.
    /// The caller verifies the selected wallet or view store under the same
    /// lock that excludes a competing cutover.
    pub fn prune(root: &Path, verify: impl FnOnce(&Path) -> io::Result<bool>) -> io::Result<usize> {
        let root = &derived_root(root)?;
        if ActiveSet::read(root)?.retained.is_empty() {
            return Ok(0);
        }
        let _lock = Self::writer_lock(root)?;
        let selected = ActiveSet::read(root)?;
        let active = path(root, selected.current)?;
        if selected.rebuild.is_some()
            || selected.migration.is_some()
            || active.is_symlink()
            || !verify(&active)?
        {
            return Err(io::Error::other("expected a published derived generation"));
        }
        let count = selected.retained.len();
        for &id in &selected.retained {
            let retired = path(root, id)?;
            if !retired.try_exists()? {
                continue;
            }
            let directory = lock_retired(&retired)?;
            // DestroyDB removes empty directories. Keep generation zero resolvable
            // through a configured symlink even if the process dies during cleanup.
            let marker = retired.join(".zinder-pruning");
            if id == 0 {
                fs::create_dir_all(&marker)?;
                directory.sync_all()?;
            }
            // Destroy only RocksDB's files, never unrelated operator files.
            rust_rocksdb::DB::destroy(&rust_rocksdb::Options::default(), &retired)
                .map_err(io::Error::other)?;
            if id == 0 {
                fs::remove_dir(marker)?;
            }
            if retired.try_exists()? {
                directory.sync_all()?;
            }
        }
        selected.finish_prune(root)?;
        Ok(count)
    }

    /// Physical path for reconstruction. It can contain an interrupted build.
    #[must_use]
    pub fn staging_path(&self) -> &Path {
        &self.staging
    }

    /// Discards an incompatible, unpublished store while retaining its exclusive reservation.
    pub fn discard_staging(&self) -> io::Result<()> {
        if ActiveSet::read(&self.root)? != self.selected {
            return Err(io::Error::other(
                "derived generation changed during rebuild",
            ));
        }
        let _directory = lock_retired(&self.staging)?;
        let discarded = sibling(&self.staging, ".discarding")?;
        fs::rename(&self.staging, &discarded)?;
        File::open(parent(&self.staging))?.sync_all()?;
        fs::remove_dir_all(discarded)
    }

    /// Switches readers to the new generation after the writer has durably published READY.
    pub fn publish(mut self) -> io::Result<()> {
        if !self.staging.join("CURRENT").is_file() || ActiveSet::read(&self.root)? != self.selected
        {
            return Err(io::Error::other("derived generation is missing or changed"));
        }
        let id = self
            .selected
            .rebuild
            .take()
            .ok_or_else(|| io::Error::other("no rebuild pending"))?;
        File::open(&self.staging)?.sync_all()?;
        self.selected.publish(&self.root, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bind_mount_refuses_reservation_even_on_the_same_filesystem() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let root = parent.path().join("wallet");
        fs::create_dir(&root)?;
        fs::write(root.join("CURRENT"), "old")?;
        let physical = root.canonicalize()?;
        let mounted = |candidate: &Path| Ok(candidate == physical);
        let refusal = checked_derived_root(&root, mounted);
        assert!(refusal.is_err_and(|error| error.kind() == io::ErrorKind::InvalidInput));
        assert_eq!(fs::read(root.join("CURRENT"))?, b"old");
        assert_eq!(fs::read_dir(parent.path())?.count(), 1);

        let reservation = DerivedStoreRebuild::begin(&root, &root)?;
        assert_eq!(reservation.staging_path().parent(), physical.parent());
        drop(reservation);
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, physical);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn derived_mount_root_refusal_names_the_required_layout() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let alias = temp.path().join("wallet");
        std::os::unix::fs::symlink("/proc", &alias)?;
        let error = DerivedStoreRebuild::active_path(&alias)
            .err()
            .ok_or_else(|| io::Error::other("accepted a mount root as a wallet directory"))?;
        assert!(
            error.to_string().contains("mount the parent directory"),
            "{error}"
        );
        assert!(!alias.with_extension("active").try_exists()?);
        Ok(())
    }

    #[test]
    fn interrupted_staging_discard_resumes_without_touching_the_selected_store() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("wallet");
        fs::create_dir(&root)?;
        fs::write(root.join("CURRENT"), "old")?;
        let pending = DerivedStoreRebuild::begin(&root, &root)?;
        let staging = pending.staging_path().to_owned();
        fs::create_dir(&staging)?;
        fs::write(staging.join("CURRENT"), "obsolete")?;
        let reader = pin(&staging)?;
        assert!(pending.discard_staging().is_err());
        assert_eq!(fs::read(staging.join("CURRENT"))?, b"obsolete");
        drop(reader);
        let discarded = sibling(&staging, ".discarding")?;
        fs::rename(&staging, &discarded)?;
        drop(pending);
        let resumed = DerivedStoreRebuild::begin(&root, &root)?;
        assert_eq!(resumed.staging_path(), staging);
        assert!(!discarded.try_exists()?);
        assert!(!staging.try_exists()?);
        assert_eq!(fs::read(root.join("CURRENT"))?, b"old");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn interrupted_derived_prune_reuses_the_original_symlink_target() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("views");
        let alias = temp.path().join("configured");
        fs::create_dir(&root)?;
        std::os::unix::fs::symlink(&root, &alias)?;
        fs::write(root.join("CURRENT"), "old")?;
        let rebuild = DerivedStoreRebuild::begin(&alias, &alias)?;
        let selected = rebuild.staging_path().to_owned();
        fs::create_dir(&selected)?;
        fs::write(selected.join("CURRENT"), "ready")?;
        rebuild.publish()?;

        // Simulate interruption after DestroyDB removed the last database file.
        fs::create_dir(root.join(".zinder-pruning"))?;
        fs::remove_file(root.join("CURRENT"))?;
        assert_eq!(DerivedStoreRebuild::active_path(&alias)?, selected);
        assert_eq!(
            DerivedStoreRebuild::prune(&alias, |active| Ok(active == selected))?,
            1
        );
        assert!(fs::read_dir(&root)?.next().is_none());
        assert_eq!(DerivedStoreRebuild::active_path(&alias)?, selected);
        assert_eq!(DerivedStoreRebuild::prune(&alias, |_| Ok(true))?, 0);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn derived_publication_keeps_the_root_locked_before_an_alias_changed() -> io::Result<()> {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir()?;
        let root = temp.path().join("wallet");
        let alias = temp.path().join("configured");
        let other = temp.path().join("other");
        for dir in [&root, &other] {
            fs::create_dir(dir)?;
            fs::write(dir.join("CURRENT"), "old")?;
        }
        symlink(&root, &alias)?;
        let pending = DerivedStoreRebuild::begin(&alias, &alias)?;
        let staging = pending.staging_path().to_owned();
        fs::create_dir(&staging)?;
        fs::write(staging.join("CURRENT"), "ready")?;
        fs::remove_file(&alias)?;
        symlink(&other, &alias)?;
        pending.publish()?;
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, staging);
        assert_eq!(
            DerivedStoreRebuild::active_path(&alias)?,
            other.canonicalize()?
        );
        assert!(!other.with_extension("active").try_exists()?);
        Ok(())
    }

    #[test]
    fn selected_generation_requires_a_readable_current_even_during_another_rebuild()
    -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("wallet");
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        fs::create_dir(&root)?;
        fs::write(root.join("CURRENT"), "old")?;
        let rebuild = DerivedStoreRebuild::begin(&root, &root)?;
        let active = rebuild.staging_path().to_owned();
        assert!(!active.try_exists()?);
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        fs::create_dir(&active)?;
        let current = active.join("CURRENT");
        fs::write(&current, "new")?;
        rebuild.publish()?;

        let next = DerivedStoreRebuild::begin(&root, &active)?;
        let pointer = root.with_extension("active");
        let before = fs::read(&pointer)?;
        let reader = temp.path().join("reader");
        let unavailable = || -> io::Result<()> {
            let error = DerivedStoreRebuild::active_path(&root)
                .err()
                .ok_or_else(|| io::Error::other("accepted damaged generation"))?;
            assert!(error.to_string().contains("STORAGE_UNAVAILABLE"), "{error}");
            assert!(
                error.to_string().contains(&*current.to_string_lossy()),
                "{error}"
            );
            assert!(SecondaryGeneration::open_derived(&root, &reader).is_err());
            assert!(!reader.try_exists()?);
            assert!(!next.staging_path().try_exists()?);
            assert_eq!(fs::read(&pointer)?, before);
            assert_eq!(fs::read(root.join("CURRENT"))?, b"old");
            Ok(())
        };
        let hidden = temp.path().join("hidden");
        fs::rename(&active, &hidden)?;
        unavailable()?;
        assert!(!active.try_exists()?);
        fs::rename(&hidden, &active)?;
        fs::rename(&current, &hidden)?;
        unavailable()?;
        assert!(!current.try_exists()?);
        fs::rename(&hidden, &current)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let original = current.metadata()?.permissions();
            fs::set_permissions(&current, fs::Permissions::from_mode(0o000))?;
            if File::open(&current).is_err() {
                unavailable()?;
            }
            fs::set_permissions(&current, original)?;
        }
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, active);
        assert_eq!(
            SecondaryGeneration::open_derived(&root, &reader)?.primary_path(),
            active
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn a_dangling_active_pointer_cannot_authorize_initial_construction() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("views");
        std::os::unix::fs::symlink("missing", root.with_extension("active"))?;
        assert!(DerivedStoreRebuild::active_path(&root).is_err());
        assert!(!root.try_exists()?);
        Ok(())
    }

    #[test]
    fn reserved_generation_names_protect_metadata_before_creation_and_during_discard()
    -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("wallet");
        fs::create_dir(&root)?;
        fs::write(root.join("CURRENT"), "old")?;
        let reader = temp.path().join("reader");
        let reserved = |directory: &Path| -> io::Result<()> {
            assert!(
                SecondaryGeneration::open_derived(&root, directory).is_err(),
                "{}",
                directory.display()
            );
            assert!(
                SecondaryGeneration::open_derived(&root, &directory.join("nested/reader")).is_err()
            );
            assert!(!directory.join("nested").try_exists()?);
            Ok(())
        };
        let future = path(&root, 77)?;
        reserved(&future)?;
        assert!(!future.try_exists()?);
        for suffix in [
            ".active",
            ".rebuild-lock",
            ".build-lock",
            ".initializing",
            ".projection-load-staging",
        ] {
            let name = sibling(&root, suffix)?;
            reserved(&name)?;
            assert!(!name.try_exists()?);
        }
        #[cfg(unix)]
        {
            fs::create_dir(&reader)?;
            let link = sibling(&root, ".initializing")?;
            std::os::unix::fs::symlink(&reader, &link)?;
            reserved(&link)?;
        }
        let rebuild = DerivedStoreRebuild::begin(&root, &root)?;
        let staging = rebuild.staging_path().to_owned();
        let discarded = sibling(&staging, ".discarding")?;
        for directory in [
            &staging,
            &discarded,
            &sibling(&staging, ".initializing")?,
            &sibling(&staging, ".projection-load-staging")?,
        ] {
            reserved(directory)?;
            assert!(!directory.try_exists()?);
        }
        fs::create_dir(&staging)?;
        fs::write(staging.join("CURRENT"), "stale")?;
        reserved(&staging)?;
        fs::rename(&staging, &discarded)?;
        reserved(&discarded)?;
        #[cfg(unix)]
        {
            let alias = temp.path().join("discard-alias");
            std::os::unix::fs::symlink(&discarded, &alias)?;
            reserved(&alias)?;
        }
        drop(rebuild);
        let resumed = DerivedStoreRebuild::begin(&root, &root)?;
        assert!(!discarded.try_exists()?);
        assert_eq!(resumed.staging_path(), staging);
        reserved(&staging)?;
        SecondaryGeneration::open_derived(&root, &reader)?;
        SecondaryGeneration::open_derived(&root, &temp.path().join("wallet.generation-reader"))?;
        let elsewhere = temp.path().join("other");
        fs::create_dir(&elsewhere)?;
        SecondaryGeneration::open_derived(
            &root,
            &elsewhere.join("wallet.generation-000000000000004d"),
        )?;
        Ok(())
    }

    #[test]
    fn derived_cutover_keeps_one_staging_path_and_fences_competing_writers() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("wallet");
        fs::create_dir(&root)?;
        fs::write(root.join("CURRENT"), "old")?;
        let pending = DerivedStoreRebuild::begin(&root, &root)?;
        let staging = pending.staging_path().to_owned();
        let nested = staging.join("reader");
        assert!(SecondaryGeneration::open_derived(&root, &nested).is_err());
        assert!(!staging.try_exists()?);
        assert!(DerivedStoreRebuild::begin(&root, &root).is_err());
        assert!(pending.publish().is_err());
        let resumed = DerivedStoreRebuild::begin(&root, &root)?;
        assert_eq!(resumed.staging_path(), staging);
        fs::create_dir(&staging)?;
        fs::write(staging.join("CURRENT"), "ready")?;
        assert!(SecondaryGeneration::open_derived(&root, &nested).is_err());
        assert!(!nested.try_exists()?);
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, root);
        resumed.publish()?;
        assert_eq!(DerivedStoreRebuild::active_path(&root)?, staging);
        assert!(DerivedStoreRebuild::begin(&root, &root).is_err());
        assert_eq!(fs::read(root.join("CURRENT"))?, b"old");
        Ok(())
    }
}
