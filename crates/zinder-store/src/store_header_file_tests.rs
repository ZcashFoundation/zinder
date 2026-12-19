use std::{
    error::Error,
    fs,
    io::ErrorKind,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use zinder_core::Network;

use super::*;
use crate::schema_admission::StoreIdentity;

fn schema(version: u16) -> Result<SchemaVersion, Box<dyn Error>> {
    SchemaVersion::new(version).ok_or_else(|| "schema zero".into())
}

fn header(version: u16) -> Result<StoreHeader, Box<dyn Error>> {
    StoreHeader::new(
        StoreIdentity::Canonical,
        Network::ZcashRegtest,
        schema(version)?,
        schema(1)?,
    )
    .ok_or_else(|| "floor above schema".into())
}

fn journal(progress: Option<(u64, u64)>) -> Result<MigrationJournal, Box<dyn Error>> {
    let journal = MigrationJournal::new(schema(1)?, schema(2)?, schema(2)?, [7; 32])
        .ok_or("invalid journal")?;
    Ok(match progress {
        None => journal,
        Some((completed, total)) => {
            journal.with_progress(StepProgress::new(completed, total).ok_or("invalid progress")?)
        }
    })
}

fn observed(path: &Path) -> Result<StoreObservation, StoreLocationError> {
    observe(path)
}

fn recorded(header: StoreHeader, journal: JournalState) -> StoreObservation {
    StoreObservation::new(StoreContents::Header(header)).with_journal(journal)
}

#[test]
fn a_replaced_record_reads_back_with_and_without_a_journal() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    let online = journal(None)?.with_compatibility(StepCompatibility::Online);
    for journal in [
        None,
        Some(journal(None)?),
        Some(journal(Some((3, 9)))?),
        Some(online),
        None,
    ] {
        replace(store.path(), header(1)?, Rebuild::Finished, journal)?;
        assert_eq!(
            observed(store.path())?,
            recorded(
                header(1)?,
                journal.map_or(JournalState::Absent, JournalState::Recorded)
            )
        );
    }
    Ok(())
}

/// The byte layout is persisted, so a change to it must fail here.
#[test]
fn the_file_layout_is_frozen() -> Result<(), Box<dyn Error>> {
    let encoded = encode(header(2)?, Rebuild::Finished, Some(journal(Some((3, 9)))?));
    let mut expected = b"ZNDRSH01\x09canonical".to_vec();
    expected.extend_from_slice(&Network::ZcashRegtest.id().to_be_bytes());
    expected.extend_from_slice(&[0, 2, 0, 1]);
    expected.push(0);
    expected.extend_from_slice(b"ZNDRMJNL\x00\x01\x00\x02\x00\x02");
    expected.extend_from_slice(&[7; 32]);
    expected.extend_from_slice(&[0, 1]);
    expected.extend_from_slice(&3_u64.to_be_bytes());
    expected.extend_from_slice(&9_u64.to_be_bytes());
    let mut digest = Sha256::new();
    digest.update(b"zinder.store-header.file.v1\0");
    digest.update(&expected);
    expected.extend_from_slice(&digest.finalize());
    assert_eq!(encoded, expected);
    Ok(())
}

#[test]
fn no_damaged_byte_or_length_yields_a_header() -> Result<(), Box<dyn Error>> {
    for journal in [None, Some(journal(Some((3, 9)))?)] {
        let encoded = encode(header(2)?, Rebuild::Finished, journal);
        let refused = |bytes: &[u8]| {
            let found = decode(bytes);
            let found = found.active();
            // Nothing verified that no step or rebuild is unfinished.
            matches!(found.contents(), StoreContents::InvalidHeader { .. })
                && found.journal() == JournalState::Unreadable
                && found.rebuild() == RebuildState::Unreadable
        };
        for index in 0..encoded.len() {
            for bit in 0..8 {
                let mut damaged = encoded.clone();
                damaged[index] ^= 1 << bit;
                assert!(refused(&damaged), "byte {index} bit {bit}");
            }
            assert!(refused(&encoded[..index]), "truncated to {index}");
        }
        for extra in [1, 63, 4096] {
            let mut longer = encoded.clone();
            longer.resize(encoded.len() + extra, 0);
            assert!(refused(&longer), "{extra} extra bytes");
        }
    }
    Ok(())
}

/// The size limit must admit every record the frozen shapes can encode: a
/// later release may name a longer identity and still record a journal.
#[test]
fn the_longest_possible_record_is_read_and_one_byte_more_is_not() {
    let contents = |length: usize| {
        let mut recorded = b"ZNDRSH01\xff".to_vec();
        recorded.resize(length - CHECKSUM_LENGTH, b'x');
        decode(&[&recorded[..], &checksum(&recorded)].concat())
            .active()
            .contents()
    };
    assert!(matches!(
        contents(369),
        StoreContents::DefectiveHeader(defective)
            if defective.defect() == HeaderDefect::UnknownIdentity
    ));
    assert_eq!(
        contents(370),
        StoreContents::InvalidHeader {
            defect: HeaderDefect::Length { found: 370 }
        }
    );
}

/// The reported length is what was read, so it shows where the read stopped.
#[test]
fn a_larger_header_file_is_read_only_one_byte_past_the_limit() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    let mut oversized = header(1)?.encode();
    oversized.resize(64 * 1024, 0);
    fs::write(store.path().join(STORE_HEADER_FILE_NAME), oversized)?;
    assert_eq!(
        observed(store.path())?.active().contents(),
        StoreContents::InvalidHeader {
            defect: HeaderDefect::Length { found: 370 }
        }
    );
    Ok(())
}

#[test]
fn a_state_that_does_not_decode_is_unreadable_beside_its_header() -> Result<(), Box<dyn Error>> {
    let sealed = |rest: &[u8]| -> Result<Vec<u8>, Box<dyn Error>> {
        let recorded = [&header(1)?.encode(), rest].concat();
        Ok([&recorded[..], &checksum(&recorded)].concat())
    };
    let valid = StoreObservation::new(StoreContents::Header(header(1)?));
    assert_eq!(decode(&sealed(&[0])?), valid);
    assert_eq!(
        decode(&sealed(&[2])?),
        valid.with_rebuild(RebuildState::Unreadable)
    );
    assert_eq!(
        decode(&sealed(b"\0ZNDRMJNL from a later release")?),
        valid.with_journal(JournalState::Unreadable)
    );
    Ok(())
}

/// A later release may add a class or a progress tag. Read as a known one, it
/// could admit a reader beside a step that must block it.
#[test]
fn an_unknown_class_or_progress_tag_leaves_the_journal_unreadable() -> Result<(), Box<dyn Error>> {
    for progress in [None, Some((3, 9))] {
        let encoded = encode(header(2)?, Rebuild::Finished, Some(journal(progress)?));
        let class = header(2)?.encode().len() + 1 + JOURNAL_MAGIC.len() + 6 + 32;
        for (index, field) in [(class, "class"), (class + 1, "progress tag")] {
            let mut recorded = encoded[..encoded.len() - CHECKSUM_LENGTH].to_vec();
            recorded[index] = 2;
            assert_eq!(
                decode(&[&recorded[..], &checksum(&recorded)].concat()),
                self::recorded(header(2)?, JournalState::Unreadable),
                "{field} beside {progress:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn an_unfinished_rebuild_reads_back_until_it_is_finished() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    replace(store.path(), header(1)?, Rebuild::Unfinished, None)?;
    let finished = recorded(header(1)?, JournalState::Absent);
    assert_eq!(
        observed(store.path())?,
        finished.with_rebuild(RebuildState::Unfinished)
    );
    replace(store.path(), header(1)?, Rebuild::Finished, None)?;
    assert_eq!(observed(store.path())?, finished);
    Ok(())
}

#[test]
fn a_location_without_a_header_is_empty_only_when_nothing_is_there() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    assert_eq!(
        observed(root.path())?,
        StoreObservation::new(StoreContents::Empty)
    );
    for missing in ["missing", "missing/", "missing/parent"] {
        assert_eq!(
            observed(&root.path().join(missing))?,
            StoreObservation::new(StoreContents::Empty)
        );
    }
    assert!(!root.path().join("missing").exists());

    let file = root.path().join("file");
    fs::write(&file, b"not a store")?;
    let unrecognized = StoreObservation::new(StoreContents::Unrecognized);
    assert_eq!(observed(&file)?, unrecognized);
    assert_eq!(observed(root.path())?, unrecognized);
    Ok(())
}

/// A writer can install a finished store after the first read.
#[test]
fn a_store_installed_during_the_scan_is_read_as_that_store() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    fs::write(store.path().join("CURRENT"), b"MANIFEST-000001\n")?;
    let installed = header(1)?;
    let mut replaced = Ok(());
    let found = observe_with(store.path(), || {
        replaced = replace(store.path(), installed, Rebuild::Finished, None);
    })?;
    replaced?;
    assert_eq!(found, recorded(installed, JournalState::Absent));
    Ok(())
}

#[test]
fn an_interrupted_first_record_leaves_the_location_empty() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    fs::write(store.path().join(TEMPORARY_FILE_NAME), b"ZNDR")?;
    assert_eq!(
        observed(store.path())?,
        StoreObservation::new(StoreContents::Empty)
    );
    fs::write(store.path().join("CURRENT"), b"MANIFEST-000001\n")?;
    assert_eq!(
        observed(store.path())?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

#[test]
fn an_interrupted_replacement_keeps_the_previous_record() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    replace(store.path(), header(1)?, Rebuild::Finished, None)?;
    fs::write(store.path().join(TEMPORARY_FILE_NAME), b"ZNDR")?;
    assert_eq!(
        observed(store.path())?,
        recorded(header(1)?, JournalState::Absent)
    );
    replace(store.path(), header(2)?, Rebuild::Finished, None)?;
    assert_eq!(
        observed(store.path())?,
        recorded(header(2)?, JournalState::Absent)
    );
    assert_eq!(fs::read_dir(store.path())?.count(), 1);
    Ok(())
}

/// Writing through a link would damage the published record or another file
/// before the rename.
#[cfg(unix)]
#[test]
fn a_replacement_never_writes_through_a_leftover_link() -> Result<(), Box<dyn Error>> {
    let outside = tempfile::tempdir()?;
    let other = outside.path().join("other");
    fs::write(&other, b"other")?;
    let store = tempfile::tempdir()?;
    let published = store.path().join(STORE_HEADER_FILE_NAME);
    let temporary = store.path().join(TEMPORARY_FILE_NAME);
    replace(store.path(), header(1)?, Rebuild::Finished, None)?;

    fs::hard_link(&published, &temporary)?;
    let held = fs::File::open(&published)?;
    let length = held.metadata()?.len();
    replace(
        store.path(),
        header(1)?,
        Rebuild::Finished,
        Some(journal(None)?),
    )?;
    assert_eq!(held.metadata()?.len(), length);

    std::os::unix::fs::symlink(&other, &temporary)?;
    replace(store.path(), header(2)?, Rebuild::Finished, None)?;
    assert_eq!(fs::read(&other)?, b"other");
    assert!(fs::symlink_metadata(&published)?.is_file());
    assert_eq!(
        observed(store.path())?,
        recorded(header(2)?, JournalState::Absent)
    );
    Ok(())
}

/// An interrupted first record leaves a regular file. Anything else under that
/// name was put there by something else, so the location is not empty.
#[test]
fn only_a_regular_temporary_file_is_an_interrupted_record() -> Result<(), Box<dyn Error>> {
    let unrecognized = StoreObservation::new(StoreContents::Unrecognized);
    let store = tempfile::tempdir()?;
    fs::create_dir(store.path().join(TEMPORARY_FILE_NAME))?;
    assert_eq!(observed(store.path())?, unrecognized);
    #[cfg(unix)]
    {
        let store = tempfile::tempdir()?;
        std::os::unix::fs::symlink("missing", store.path().join(TEMPORARY_FILE_NAME))?;
        assert_eq!(observed(store.path())?, unrecognized);
    }
    Ok(())
}

/// A canonical build removes its staging directory when this holds, so any other
/// entry must keep the directory.
#[test]
fn only_header_files_leave_a_directory_without_a_database() -> Result<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    assert!(holds_no_database(path)?);
    for name in [STORE_HEADER_FILE_NAME, TEMPORARY_FILE_NAME] {
        fs::write(path.join(name), b"")?;
        assert!(holds_no_database(path)?, "{name}");
    }

    fs::write(path.join("CURRENT"), b"")?;
    assert!(!holds_no_database(path)?);
    fs::remove_file(path.join("CURRENT"))?;

    for name in [STORE_HEADER_FILE_NAME, TEMPORARY_FILE_NAME] {
        fs::remove_file(path.join(name))?;
        fs::create_dir(path.join(name))?;
        assert!(!holds_no_database(path)?, "{name}");
        fs::remove_dir(path.join(name))?;
    }
    Ok(())
}

/// The caller learns why the leftover could not be removed, not that its name
/// is taken.
#[test]
fn a_leftover_that_cannot_be_removed_fails_with_the_reason() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    fs::create_dir(store.path().join(TEMPORARY_FILE_NAME))?;
    let error = replace(store.path(), header(1)?, Rebuild::Finished, None)
        .err()
        .ok_or("replaced over a directory")?;
    assert_ne!(error.source.kind(), ErrorKind::AlreadyExists);
    Ok(())
}

/// A component that cannot be searched says nothing about what is below it.
#[cfg(unix)]
#[test]
fn a_path_that_cannot_be_searched_is_not_absent() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let file = root.path().join("file");
    fs::write(&file, b"")?;
    let error = is_absent(&file.join("store"))
        .err()
        .ok_or("searched a regular file")?;
    assert_eq!(error.kind(), ErrorKind::NotADirectory);
    Ok(())
}

#[test]
fn a_reader_beside_a_writer_sees_only_whole_records() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    let before = (header(1)?, None);
    let during = (header(1)?, Some(journal(Some((3, 9)))?));
    let after = (header(2)?, None);
    let expected = [before, during, after].map(|(header, journal)| {
        recorded(
            header,
            journal.map_or(JournalState::Absent, JournalState::Recorded),
        )
    });
    replace(store.path(), before.0, Rebuild::Finished, before.1)?;
    let writing = AtomicBool::new(true);
    std::thread::scope(|scope| -> Result<(), Box<dyn Error>> {
        let writer = scope.spawn(|| {
            let written = (0..200).try_for_each(|_| {
                [before, during, after]
                    .into_iter()
                    .try_for_each(|(header, journal)| {
                        replace(store.path(), header, Rebuild::Finished, journal)
                    })
            });
            writing.store(false, Ordering::Release);
            written
        });
        while writing.load(Ordering::Acquire) {
            let found = observed(store.path())?;
            assert!(expected.contains(&found), "{found:?}");
        }
        writer.join().map_err(|_| "writer panicked")??;
        Ok(())
    })
}

#[cfg(unix)]
#[test]
fn a_dangling_link_is_an_error_and_never_an_empty_location() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let volume = root.path().join("volume");
    std::os::unix::fs::symlink(root.path().join("unmounted"), &volume)?;
    for path in [volume.clone(), volume.join(""), volume.join("canonical")] {
        let error = observed(&path).err().ok_or("observed a dangling link")?;
        assert_eq!(error.source.kind(), ErrorKind::NotFound, "{path:?}");
    }

    let store = root.path().join("store");
    fs::create_dir(&store)?;
    std::os::unix::fs::symlink(
        root.path().join("unmounted"),
        store.join(STORE_HEADER_FILE_NAME),
    )?;
    assert!(observed(&store).is_err());

    // The same links resolve once their targets exist.
    fs::create_dir(root.path().join("unmounted"))?;
    assert_eq!(
        observed(&volume)?,
        StoreObservation::new(StoreContents::Empty)
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_header_that_is_not_a_regular_file_fails_without_blocking() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let fifo = root.path().join("fifo");
    // Apple targets have no `mknodat`, so the portable tool creates it.
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()?
            .success()
    );
    let entries: [fn(&Path, &Path) -> std::io::Result<()>; 3] = [
        |_, target| fs::create_dir(target),
        |fifo, target| fs::hard_link(fifo, target),
        |fifo, target| std::os::unix::fs::symlink(fifo, target),
    ];
    for (index, create) in entries.into_iter().enumerate() {
        let store = root.path().join(index.to_string());
        fs::create_dir(&store)?;
        create(&fifo, &store.join(STORE_HEADER_FILE_NAME))?;
        let error = observed(&store).err().ok_or("observed a special file")?;
        assert_eq!(error.source.kind(), ErrorKind::InvalidData);
    }
    // Past the first check, the open itself must not block on the FIFO.
    assert!(!open_without_blocking(&fifo)?.metadata()?.is_file());
    Ok(())
}

/// Pre-baseline v0.44.0 header files and magic bytes are refused unchanged.
#[test]
fn pre_baseline_header_file_and_magic_are_refused() -> Result<(), Box<dyn Error>> {
    let legacy_store = tempfile::tempdir()?;
    let mut legacy_bytes = b"ZNDRSTHD".to_vec();
    legacy_bytes.extend_from_slice(&[9, b'c', b'a', b'n', b'o', b'n', b'i', b'c', b'a', b'l']);
    legacy_bytes.extend_from_slice(&Network::ZcashRegtest.id().to_be_bytes());
    legacy_bytes.extend_from_slice(&1_u16.to_be_bytes());
    legacy_bytes.extend_from_slice(&1_u16.to_be_bytes());
    let legacy_path = legacy_store.path().join("store-header.bin");
    fs::write(&legacy_path, &legacy_bytes)?;
    fs::write(legacy_store.path().join("CURRENT"), b"MANIFEST-000001\n")?;

    assert_eq!(
        observed(legacy_store.path())?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    assert_eq!(fs::read(&legacy_path)?, legacy_bytes);
    assert!(!legacy_store.path().join(STORE_HEADER_FILE_NAME).exists());

    let wrong_magic_store = tempfile::tempdir()?;
    let wrong_magic_path = wrong_magic_store.path().join(STORE_HEADER_FILE_NAME);
    let mut payload = legacy_bytes;
    payload.push(REBUILD_FINISHED);
    let digest = Sha256::new()
        .chain_update(CHECKSUM_DOMAIN)
        .chain_update(&payload)
        .finalize();
    payload.extend_from_slice(&digest);
    fs::write(&wrong_magic_path, &payload)?;

    assert_eq!(
        observed(wrong_magic_store.path())?,
        StoreObservation::new(StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingMagic,
        })
        .with_journal(JournalState::Unreadable)
        .with_rebuild(RebuildState::Unreadable)
    );
    assert_eq!(fs::read(&wrong_magic_path)?, payload);
    Ok(())
}
