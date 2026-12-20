#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! Characterizes what an interrupted fresh canonical construction leaves on
//! disk and what the next start does with it.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use zinder_core::BlockHeight;
use zinder_ingest::{
    CanonicalWriterConfig, CanonicalWriterError, admit_canonical_store, read_ready_store_summary,
    run_canonical_writer, upgrade_store_schema,
};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_store::{CanonicalBuildLock, CanonicalStoreError, DEFAULT_SETTLED_SEGMENT_BLOCKS};

use crate::common::construction_fixture::{
    GatedConstructionSource, MultiBlockConstructionSource, gated_construction_writer_config,
    regtest_activations,
};

/// Bound for the first settled stride's segment files to appear on disk.
const SEALED_SEGMENT_WAIT: Duration = Duration::from_secs(20);

/// Bound for a cancelled construction to return.
const CANCELLED_CONSTRUCTION_STOP_BOUND: Duration = Duration::from_secs(5);

/// An interrupted construction discards sealed segments a rebuild reproduces.
///
/// A construction interrupted after it sealed a settled stride leaves the
/// stride's segment files in staging while every data family is still empty,
/// so no row references them. The next start deletes the staging and fetches
/// every block again, and the rebuilt store holds byte-identical segment files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_construction_discards_sealed_segments_that_a_rebuild_reproduces()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = regtest_activations();
    // A checkpoint two blocks below the stride boundary keeps the load short
    // while it still crosses one aligned settled boundary.
    let stride_end = DEFAULT_SETTLED_SEGMENT_BLOCKS;
    let checkpoint_height = stride_end - 2;
    let inner = MultiBlockConstructionSource::build(stride_end + 4, &activations)?;
    let source = GatedConstructionSource::new(inner.clone());
    let temporary = TempDir::new()?;
    let mut config = gated_construction_writer_config(
        temporary.path().join("canonical"),
        Arc::clone(&activations),
        1,
    )?;
    config.checkpoint_height = Some(BlockHeight::new(checkpoint_height));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let staging = temporary.path().join("canonical.building");
    let block_load_staging = temporary
        .path()
        .join("canonical.building.block-load-staging");

    // Release only the first three-block source segment, which carries the
    // load past the stride boundary, and hold the rest.
    source.allow_through(checkpoint_height + 3);
    interrupt_after_first_sealed_stride(&source, &config, &readiness, &staging).await?;

    // What survives once the cancelled loader has joined its sealer: the
    // unpublished store with every data family empty, its block-load staging,
    // and the stride's shielded and supplement segment files.
    assert!(!config.storage_path.exists());
    assert!(staging.is_dir());
    assert!(block_load_staging.is_dir());
    let sealed_before = segment_files(&staging)?;
    assert_eq!(sealed_before.len(), 2, "{:?}", sealed_before.keys());
    for module in ["shielded", "supplement"] {
        assert!(sealed_before.keys().any(|name| name.starts_with(module)));
    }
    assert_eq!(nonempty_column_families(&staging)?, Vec::<String>::new());
    let marker = Path::new("segments")
        .join("shielded")
        .join("interrupted-build-marker");
    std::fs::write(staging.join(&marker), b"left by the interrupted build")?;

    // The next start deletes all of it and fetches every block again.
    let requests_before_restart = inner.chain_segment_requests.load(Ordering::SeqCst);
    source.allow_through(u32::MAX);
    let store = admit_canonical_store(
        &source,
        Arc::clone(&activations),
        &config,
        &readiness,
        &CancellationToken::new(),
    )
    .await?;
    assert!(!staging.exists());
    assert!(!block_load_staging.exists());
    assert!(!config.storage_path.join(&marker).exists());
    let rebuild_requests =
        inner.chain_segment_requests.load(Ordering::SeqCst) - requests_before_restart;
    let loaded_blocks = usize::try_from(store.event_fence().visible_tip().height.value())?
        - usize::try_from(checkpoint_height)?;
    assert!(rebuild_requests >= loaded_blocks.div_ceil(3));

    // The discarded segment files were already the final bytes.
    assert_eq!(segment_files(&config.storage_path)?, sealed_before);
    Ok(())
}

/// Runs construction until the first stride's shielded segment file exists,
/// then cancels it and waits for the loader, which joins the segment sealer.
async fn interrupt_after_first_sealed_stride(
    source: &GatedConstructionSource,
    config: &CanonicalWriterConfig,
    readiness: &ComposedReadiness,
    staging: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let cancel = CancellationToken::new();
    let admission = admit_canonical_store(
        source,
        Arc::clone(&config.construction.network_upgrade_activations),
        config,
        readiness,
        &cancel,
    );
    tokio::pin!(admission);
    tokio::select! {
        sealed = wait_for_sealed_stride(staging) => sealed?,
        _ = &mut admission => {
            return Err("construction finished before the held source segment".into());
        }
    }
    cancel.cancel();
    let stopped = tokio::time::timeout(CANCELLED_CONSTRUCTION_STOP_BOUND, admission)
        .await
        .map_err(|_| "cancelled construction outlived its shutdown bound")?;
    assert!(matches!(stopped, Err(CanonicalWriterError::Cancelled)));
    Ok(())
}

/// Polls staging until the first settled stride's shielded segment file
/// appears. The caller reads the files only after the loader stops.
async fn wait_for_sealed_stride(staging: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + SEALED_SEGMENT_WAIT;
    let shielded = staging.join("segments").join("shielded");
    loop {
        if shielded.is_dir() && directory_files(&shielded)?.next().is_some() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("no settled segment was sealed during the held load".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Returns every sealed segment file under `<store>/segments/`, excluding the
/// writer's `.staging` spool.
fn segment_files(store: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>, Box<dyn std::error::Error>> {
    let root = store.join("segments");
    let mut files = BTreeMap::new();
    for module in std::fs::read_dir(&root)? {
        let module = module?;
        if !module.file_type()?.is_dir() || module.file_name() == ".staging" {
            continue;
        }
        for entry in directory_files(&module.path())? {
            let path = entry?;
            files.insert(
                path.strip_prefix(&root)?.to_path_buf(),
                std::fs::read(&path)?,
            );
        }
    }
    Ok(files)
}

fn directory_files(
    directory: &Path,
) -> Result<impl Iterator<Item = std::io::Result<PathBuf>>, std::io::Error> {
    Ok(
        std::fs::read_dir(directory)?.filter_map(|entry| match entry {
            Ok(entry) => match entry.file_type() {
                Ok(kind) if kind.is_file() => Some(Ok(entry.path())),
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            },
            Err(error) => Some(Err(error)),
        }),
    )
}

/// Returns every column family except `default` that holds a row.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn nonempty_column_families(staging: &Path) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let options = rust_rocksdb::Options::default();
    let families = rust_rocksdb::DB::list_cf(&options, staging)?;
    let db = rust_rocksdb::DB::open_cf_for_read_only(&options, staging, &families, false)?;
    let mut nonempty = Vec::new();
    for name in families.iter().filter(|name| *name != "default") {
        let family = db
            .cf_handle(name)
            .ok_or_else(|| format!("missing {name} family"))?;
        if db
            .iterator_cf(&family, rust_rocksdb::IteratorMode::Start)
            .next()
            .transpose()?
            .is_some()
        {
            nonempty.push(name.clone());
        }
    }
    Ok(nonempty)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_admit_refuses_while_canonical_construction_holds_build_lock()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = regtest_activations();
    let stride_end = DEFAULT_SETTLED_SEGMENT_BLOCKS;
    let checkpoint_height = stride_end - 2;
    let inner = MultiBlockConstructionSource::build(stride_end + 4, &activations)?;
    let source = GatedConstructionSource::new(inner);
    let temporary = TempDir::new()?;
    let mut config = gated_construction_writer_config(
        temporary.path().join("canonical"),
        Arc::clone(&activations),
        1,
    )?;
    config.checkpoint_height = Some(BlockHeight::new(checkpoint_height));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let staging = temporary.path().join("canonical.building");
    let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

    source.allow_through(checkpoint_height + 3);
    let cancel = CancellationToken::new();
    let first = admit_canonical_store(
        &source,
        Arc::clone(&activations),
        &config,
        &readiness,
        &cancel,
    );
    tokio::pin!(first);
    tokio::select! {
        sealed = wait_for_sealed_stride(&staging) => sealed?,
        _ = &mut first => {
            return Err("first construction finished before the held source segment".into());
        }
    }

    let second = admit_canonical_store(
        &source,
        Arc::clone(&activations),
        &config,
        &readiness,
        &CancellationToken::new(),
    )
    .await
    .err()
    .ok_or("second admit must refuse while the first holds the canonical build lock")?;
    assert!(matches!(
        &second,
        CanonicalWriterError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));
    let message = second.to_string();
    assert!(message.contains("canonical build lock"), "{message}");
    assert!(message.contains("canonical.build-lock"), "{message}");

    let summary_error = read_ready_store_summary(&config.storage_path)
        .err()
        .ok_or("read_ready_store_summary must refuse while the build lock is held")?;
    assert!(matches!(
        &summary_error,
        CanonicalWriterError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));

    cancel.cancel();
    let stopped = tokio::time::timeout(CANCELLED_CONSTRUCTION_STOP_BOUND, first)
        .await
        .map_err(|_| "cancelled construction outlived its shutdown bound")?;
    assert!(matches!(stopped, Err(CanonicalWriterError::Cancelled)));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_build_lock_prevents_recovery_and_upgrade_from_deleting_staging()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = regtest_activations();
    let stride_end = DEFAULT_SETTLED_SEGMENT_BLOCKS;
    let checkpoint_height = stride_end - 2;
    let inner = MultiBlockConstructionSource::build(stride_end + 4, &activations)?;
    let source = GatedConstructionSource::new(inner);
    let temporary = TempDir::new()?;
    let mut config = gated_construction_writer_config(
        temporary.path().join("canonical"),
        Arc::clone(&activations),
        1,
    )?;
    config.checkpoint_height = Some(BlockHeight::new(checkpoint_height));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let staging = temporary.path().join("canonical.building");
    let block_load_staging = temporary
        .path()
        .join("canonical.building.block-load-staging");

    source.allow_through(checkpoint_height + 3);
    interrupt_after_first_sealed_stride(&source, &config, &readiness, &staging).await?;
    assert!(staging.is_dir());
    assert!(block_load_staging.is_dir());
    let marker = staging.join("interrupted-marker");
    std::fs::write(&marker, b"keep while locked")?;

    let held = CanonicalBuildLock::acquire(&config.storage_path)?;
    let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

    let admit_error = admit_canonical_store(
        &source,
        Arc::clone(&activations),
        &config,
        &readiness,
        &CancellationToken::new(),
    )
    .await
    .err()
    .ok_or("admit must refuse staged-store recovery while the build lock is held")?;
    assert!(matches!(
        &admit_error,
        CanonicalWriterError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));
    assert!(marker.is_file());
    assert!(block_load_staging.is_dir());

    let upgrade_error = upgrade_store_schema(
        &config.storage_path,
        zinder_core::Network::ZcashRegtest,
        config.resource_budget,
        || false,
    )
    .err()
    .ok_or("upgrade_store_schema must refuse while the build lock is held")?;
    assert!(matches!(
        &upgrade_error,
        CanonicalWriterError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));
    assert!(marker.is_file());
    assert!(block_load_staging.is_dir());

    drop(held);
    upgrade_store_schema(
        &config.storage_path,
        zinder_core::Network::ZcashRegtest,
        config.resource_budget,
        || false,
    )?;
    source.allow_through(u32::MAX);
    drop(
        admit_canonical_store(
            &source,
            Arc::clone(&activations),
            &config,
            &readiness,
            &CancellationToken::new(),
        )
        .await?,
    );
    assert!(!staging.exists());
    assert!(!block_load_staging.exists());
    assert!(!config.storage_path.join("interrupted-marker").exists());
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "keeps admission, following contention, and shutdown release assertions in one linear scenario"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_canonical_writer_holds_build_lock_while_following_and_releases_on_shutdown()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = regtest_activations();
    let stride_end = DEFAULT_SETTLED_SEGMENT_BLOCKS;
    let checkpoint_height = stride_end - 2;
    let inner = MultiBlockConstructionSource::build(stride_end + 4, &activations)?;
    let source = GatedConstructionSource::new(inner);
    source.allow_through(u32::MAX);
    let temporary = TempDir::new()?;
    let mut config = gated_construction_writer_config(
        temporary.path().join("canonical"),
        Arc::clone(&activations),
        1,
    )?;
    config.checkpoint_height = Some(BlockHeight::new(checkpoint_height));
    config.follow.poll_interval = Duration::from_millis(20);
    let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

    // Pre-publish a READY store so run_canonical_writer moves straight from
    // admission into live following.
    let initial_readiness = ComposedReadiness::new(Readiness::default(), &[]);
    drop(
        admit_canonical_store(
            &source,
            Arc::clone(&activations),
            &config,
            &initial_readiness,
            &CancellationToken::new(),
        )
        .await?,
    );

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let writer_source = source.clone();
    let writer_activations = Arc::clone(&activations);
    let writer_config = config.clone();
    let writer_readiness = readiness.clone();
    let writer_cancel = cancel.clone();
    let writer = tokio::spawn(async move {
        run_canonical_writer(
            &writer_source,
            writer_activations,
            writer_config,
            &writer_readiness,
            &writer_cancel,
        )
        .await
    });

    if let Err(error) = wait_for_writer_ready(&readiness).await {
        cancel.cancel();
        let _ = writer.await;
        return Err(error);
    }

    let second_writer = run_canonical_writer(
        &source,
        Arc::clone(&activations),
        config.clone(),
        &ComposedReadiness::new(Readiness::default(), &[]),
        &CancellationToken::new(),
    )
    .await
    .err()
    .ok_or("second run_canonical_writer must refuse while the first is following")?;
    assert!(matches!(
        &second_writer,
        CanonicalWriterError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));

    let second_admit = admit_canonical_store(
        &source,
        Arc::clone(&activations),
        &config,
        &ComposedReadiness::new(Readiness::default(), &[]),
        &CancellationToken::new(),
    )
    .await
    .err()
    .ok_or("second admit_canonical_store must refuse while writer is following")?;
    assert!(matches!(
        &second_admit,
        CanonicalWriterError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));

    cancel.cancel();
    let finished = tokio::time::timeout(CANCELLED_CONSTRUCTION_STOP_BOUND, writer)
        .await
        .map_err(|_| "run_canonical_writer outlived its shutdown bound")??;
    drop(finished?);

    let reacquired = CanonicalBuildLock::acquire(&config.storage_path)?;
    assert_eq!(reacquired.lock_path(), expected_lock);
    Ok(())
}

async fn wait_for_writer_ready(
    readiness: &ComposedReadiness,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !readiness.runtime_readiness().report().is_ready {
        if tokio::time::Instant::now() >= deadline {
            return Err("run_canonical_writer did not reach ready following state".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}
