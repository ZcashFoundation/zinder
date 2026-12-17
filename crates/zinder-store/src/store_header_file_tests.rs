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

fn observed(path: &Path) -> Result<StoreLocation, StoreLocationError> {
    observe(path, |name| name == "earlier")
}

fn recorded(header: StoreHeader, journal: JournalState) -> StoreLocation {
    StoreLocation::Recorded {
        contents: StoreContents::Header(header),
        journal,
    }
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
        replace(store.path(), header(1)?, journal)?;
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
    let encoded = encode(header(2)?, Some(journal(Some((3, 9)))?));
    let mut expected = b"ZNDRSTHD\x09canonical".to_vec();
    expected.extend_from_slice(&Network::ZcashRegtest.id().to_be_bytes());
    expected.extend_from_slice(&[0, 2, 0, 1]);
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
        let encoded = encode(header(2)?, journal);
        let refused = |bytes: &[u8]| matches!(decode(bytes).0, StoreContents::InvalidHeader { .. });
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
fn the_longest_possible_record_is_read_and_one_byte_more_is_not() -> Result<(), Box<dyn Error>> {
    let mut longest = b"ZNDRSTHD\xff".to_vec();
    longest.extend_from_slice(&[b'x'; 255]);
    longest.extend_from_slice(&Network::ZcashRegtest.id().to_be_bytes());
    longest.extend_from_slice(&[0, 1, 0, 1]);
    let step = encode(header(1)?, Some(journal(Some((3, 9)))?));
    longest.extend_from_slice(&step[header(1)?.encode().len()..step.len() - CHECKSUM_LENGTH]);
    let observe_sealed = |recorded: &[u8]| -> Result<StoreLocation, Box<dyn Error>> {
        let store = tempfile::tempdir()?;
        let sealed = [recorded, &checksum(recorded)].concat();
        fs::write(store.path().join(STORE_HEADER_FILE_NAME), sealed)?;
        Ok(observed(store.path())?)
    };
    let StoreLocation::Recorded {
        contents: StoreContents::DefectiveHeader(defective),
        journal: JournalState::Recorded(_),
    } = observe_sealed(&longest)?
    else {
        return Err("the longest record was not read".into());
    };
    assert_eq!(defective.defect(), HeaderDefect::UnknownIdentity);

    longest.push(0);
    assert_eq!(
        observe_sealed(&longest)?,
        StoreLocation::Recorded {
            contents: StoreContents::InvalidHeader {
                defect: HeaderDefect::Length { found: 369 }
            },
            journal: JournalState::Absent,
        }
    );
    Ok(())
}

#[test]
fn a_journal_that_does_not_decode_is_unreadable_beside_its_header() -> Result<(), Box<dyn Error>> {
    let mut encoded = header(1)?.encode();
    encoded.extend_from_slice(b"ZNDRMJNL from a later release");
    let checksum = checksum(&encoded);
    encoded.extend_from_slice(&checksum);
    assert_eq!(
        decode(&encoded),
        (StoreContents::Header(header(1)?), JournalState::Unreadable)
    );
    Ok(())
}

#[test]
fn a_location_without_a_header_is_empty_only_when_nothing_is_there() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    assert_eq!(observed(root.path())?, StoreLocation::Empty);
    for missing in ["missing", "missing/", "missing/parent"] {
        assert_eq!(observed(&root.path().join(missing))?, StoreLocation::Empty);
    }
    assert!(!root.path().join("missing").exists());

    let file = root.path().join("file");
    fs::write(&file, b"not a store")?;
    let unrecognized = StoreLocation::Headerless {
        earlier_layout: false,
    };
    assert_eq!(observed(&file)?, unrecognized);
    assert_eq!(observed(root.path())?, unrecognized);
    fs::write(root.path().join("earlier"), b"")?;
    assert_eq!(
        observed(root.path())?,
        StoreLocation::Headerless {
            earlier_layout: true
        }
    );
    Ok(())
}

/// The name check runs during the directory scan, so it stands in for a
/// writer that installs a finished store there meanwhile.
#[test]
fn a_store_installed_during_the_scan_is_read_as_that_store() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    fs::write(store.path().join("CURRENT"), b"MANIFEST-000001\n")?;
    let installed = header(1)?;
    let found = observe(store.path(), |_| {
        replace(store.path(), installed, None).is_err()
    })?;
    assert_eq!(found, recorded(installed, JournalState::Absent));
    Ok(())
}

#[test]
fn an_interrupted_first_record_leaves_the_location_empty() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    fs::write(store.path().join(TEMPORARY_FILE_NAME), b"ZNDR")?;
    assert_eq!(observed(store.path())?, StoreLocation::Empty);
    fs::write(store.path().join("CURRENT"), b"MANIFEST-000001\n")?;
    assert_eq!(
        observed(store.path())?,
        StoreLocation::Headerless {
            earlier_layout: false
        }
    );
    Ok(())
}

#[test]
fn an_interrupted_replacement_keeps_the_previous_record() -> Result<(), Box<dyn Error>> {
    let store = tempfile::tempdir()?;
    replace(store.path(), header(1)?, None)?;
    fs::write(store.path().join(TEMPORARY_FILE_NAME), b"ZNDR")?;
    assert_eq!(
        observed(store.path())?,
        recorded(header(1)?, JournalState::Absent)
    );
    replace(store.path(), header(2)?, None)?;
    assert_eq!(
        observed(store.path())?,
        recorded(header(2)?, JournalState::Absent)
    );
    assert_eq!(fs::read_dir(store.path())?.count(), 1);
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
    replace(store.path(), before.0, before.1)?;
    let writing = AtomicBool::new(true);
    std::thread::scope(|scope| -> Result<(), Box<dyn Error>> {
        let writer = scope.spawn(|| {
            let written = (0..200).try_for_each(|_| {
                [before, during, after]
                    .into_iter()
                    .try_for_each(|(header, journal)| replace(store.path(), header, journal))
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
    assert_eq!(observed(&volume)?, StoreLocation::Empty);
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
