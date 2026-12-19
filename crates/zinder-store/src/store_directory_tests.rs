use std::{error::Error, fs, io, path::PathBuf};

use super::*;

#[test]
fn install_syncs_the_parent_after_the_rename_lands() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let staged = root.path().join("canonical.building");
    let target = root.path().join("canonical");
    fs::create_dir(&staged)?;
    fs::write(staged.join("CURRENT"), b"MANIFEST-000001\n")?;

    let mut synced: Vec<(PathBuf, bool, bool)> = Vec::new();
    install_with(&staged, &target, |directory| {
        // Record what the directory holds at the moment it is synced.
        synced.push((
            directory.to_path_buf(),
            target.join("CURRENT").is_file(),
            staged.exists(),
        ));
        sync_directory_entries(directory)
    })?;

    assert_eq!(synced, vec![(root.path().to_path_buf(), true, false)]);
    assert!(target.join("CURRENT").is_file());
    assert!(!staged.exists());
    Ok(())
}

#[test]
fn install_reports_a_failed_sync_and_keeps_the_renamed_store() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let staged = root.path().join("wallet.initializing");
    let target = root.path().join("wallet");
    fs::create_dir(&staged)?;

    let error = install_with(&staged, &target, |_| {
        Err(io::Error::other("injected sync failure"))
    })
    .err()
    .ok_or("install succeeded although its sync failed")?;

    assert_eq!(error.path, root.path());
    assert_eq!(error.source.to_string(), "injected sync failure");
    // Nothing is cleaned up or rolled back: the caller stops on the error.
    assert!(target.is_dir());
    assert!(!staged.exists());
    Ok(())
}

#[test]
fn install_syncs_both_parents_when_the_rename_crosses_directories() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let staging_root = root.path().join("staging");
    let store_root = root.path().join("stores");
    fs::create_dir(&staging_root)?;
    fs::create_dir(&store_root)?;
    let staged = staging_root.join("canonical");
    fs::create_dir(&staged)?;

    let mut synced = Vec::new();
    install_with(&staged, &store_root.join("canonical"), |directory| {
        synced.push(directory.to_path_buf());
        sync_directory_entries(directory)
    })?;

    assert_eq!(synced, vec![store_root, staging_root]);
    Ok(())
}

#[test]
fn install_does_not_sync_after_a_failed_rename() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let target = root.path().join("canonical");

    let mut synced = 0_u32;
    let error = install_with(&root.path().join("missing"), &target, |_| {
        synced += 1;
        Ok(())
    })
    .err()
    .ok_or("installed a missing staging directory")?;

    assert_eq!(error.path, target);
    assert_eq!(error.source.kind(), io::ErrorKind::NotFound);
    assert_eq!(synced, 0);
    Ok(())
}

#[test]
fn install_and_sync_succeed_on_a_real_directory() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let staged = root.path().join("canonical.building");
    let target = root.path().join("canonical");
    fs::create_dir(&staged)?;

    install_staged_directory(&staged, &target)?;
    sync_directory(&target)?;

    assert!(target.is_dir());
    assert!(!staged.exists());
    Ok(())
}

#[test]
fn a_bare_relative_name_lives_in_the_working_directory() {
    assert_eq!(
        containing_directory(Path::new("canonical")),
        PathBuf::from(".")
    );
    assert_eq!(
        containing_directory(Path::new("stores/canonical")),
        PathBuf::from("stores")
    );
}

#[test]
fn creating_missing_ancestors_syncs_each_new_entry_from_the_top() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = a.join("b");
    let c = b.join("c");

    let mut synced = Vec::new();
    create_all_with(&c, |directory| {
        synced.push(directory.to_path_buf());
        sync_directory_entries(directory)
    })?;

    // The deepest existing directory is the temporary root itself, so its
    // parent is synced first in case an earlier call created it.
    let root_parent = root.path().parent().ok_or("temporary root has no parent")?;
    assert_eq!(
        synced,
        vec![root_parent.to_path_buf(), root.path().to_path_buf(), a, b]
    );
    assert!(c.is_dir());
    Ok(())
}

#[test]
fn an_existing_tree_syncs_only_the_parent_of_its_leaf() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let b = root.path().join("a").join("b");
    let c = b.join("c");
    fs::create_dir_all(&c)?;

    let mut synced = Vec::new();
    create_all_with(&c, |directory| {
        synced.push(directory.to_path_buf());
        Ok(())
    })?;

    // An earlier call may have created `c` and stopped before syncing `b`.
    assert_eq!(synced, vec![b]);
    Ok(())
}

#[test]
fn creating_ancestors_stops_on_a_failed_sync_and_a_retry_completes_it() -> Result<(), Box<dyn Error>>
{
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = a.join("b");

    let error = create_all_with(&b, |directory| {
        if directory == root.path() {
            Err(io::Error::other("injected sync failure"))
        } else {
            Ok(())
        }
    })
    .err()
    .ok_or("created ancestors although a sync failed")?;

    assert_eq!(error.path, root.path());
    assert!(a.is_dir());
    assert!(!b.exists());

    // The retry finds `a` already there and must still persist its entry in
    // the root before creating `b`.
    let mut synced = Vec::new();
    create_all_with(&b, |directory| {
        synced.push(directory.to_path_buf());
        Ok(())
    })?;

    assert_eq!(synced, vec![root.path().to_path_buf(), a]);
    assert!(b.is_dir());
    Ok(())
}

#[test]
fn the_filesystem_root_and_the_working_directory_need_no_outer_sync() -> Result<(), Box<dyn Error>>
{
    let mut synced = Vec::new();
    create_all_with(Path::new("/"), |directory| {
        synced.push(directory.to_path_buf());
        Ok(())
    })?;
    create_all_with(Path::new("."), |directory| {
        synced.push(directory.to_path_buf());
        Ok(())
    })?;

    assert_eq!(synced, Vec::<PathBuf>::new());
    Ok(())
}

#[test]
fn creating_under_a_file_is_refused() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let file = root.path().join("data");
    fs::write(&file, b"")?;

    let store = file.join("canonical");
    let error = create_directory_all_durably(&store)
        .err()
        .ok_or("created a directory under a file")?;

    // The filesystem refuses the lookup below the file itself.
    assert_eq!(error.path, store);
    assert_eq!(error.source.kind(), io::ErrorKind::NotADirectory);
    Ok(())
}

#[test]
fn durable_creation_and_reopen_sync_succeed_on_a_real_directory() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let store = root.path().join("data").join("canonical");

    create_directory_all_durably(&store)?;
    sync_containing_directory(&store)?;

    assert!(store.is_dir());
    Ok(())
}

#[test]
fn permission_denied_sync_for_a_created_directory_fails_closed() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = a.join("b");

    let error = create_all_with(&b, |directory| {
        if directory == root.path() {
            Err(io::Error::from(io::ErrorKind::PermissionDenied))
        } else {
            Ok(())
        }
    })
    .err()
    .ok_or("created ancestors although syncing the new entry's parent returned PermissionDenied")?;

    assert_eq!(error.path, root.path());
    assert_eq!(error.source.kind(), io::ErrorKind::PermissionDenied);
    assert!(a.is_dir());
    assert!(!b.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn search_only_parent_of_existing_base_directory_is_allowed() -> Result<(), Box<dyn Error>> {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePermissions(PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
        }
    }

    let root = tempfile::tempdir()?;
    let restricted = root.path().join("restricted");
    let data = restricted.join("data");
    fs::create_dir_all(&data)?;
    let _restore = RestorePermissions(restricted.clone());
    fs::set_permissions(&restricted, fs::Permissions::from_mode(0o111))?;
    if File::open(&restricted).is_ok() {
        // A privileged user ignores the mode, so EACCES cannot be triggered.
        return Ok(());
    }

    create_directory_all_durably(&data)?;
    let nested = data.join("nested").join("canonical");
    create_directory_all_durably(&nested)?;

    assert!(nested.is_dir());
    Ok(())
}
