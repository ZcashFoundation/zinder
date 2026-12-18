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
