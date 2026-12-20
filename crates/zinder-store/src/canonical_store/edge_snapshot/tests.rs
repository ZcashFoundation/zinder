use ring::{rand::SystemRandom, signature::KeyPair};
use rust_rocksdb::IteratorMode;
use zinder_core::{MempoolEvictionReason, Network, UnixTimestampMillis};

use super::*;
use crate::{
    ChainEventHistoryRequest, ChainEventStreamFamily, EventStreamStartPosition, MempoolEvent,
    MempoolEventHistoryRequest, RocksDbCanonicalSecondary,
    canonical_store::{
        CanonicalLiveAppend, CanonicalLiveReplacement, CanonicalReplacementBlock,
        control::{decode_store_control, encode_ready_store_control_with_revisions},
        live_replacement_tests::replacement_block_with_retention,
        mempool_lifecycle::{MEMPOOL_EVENT_RETENTION_FLOOR_KEY, MEMPOOL_EVENT_SEQUENCE_KEY},
        publication::column_family,
        rocksdb::{MEMPOOL_EVENT_COLUMN_FAMILY, STORE_CONTROL_KEY},
    },
};
use zinder_testkit::{CanonicalBaseline, CanonicalWriterFixture, ChainFixture};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[tokio::test]
async fn signed_snapshot_preserves_proofs_across_an_activation_and_refuses_a_mismatched_store()
-> TestResult {
    let root = tempfile::tempdir()?;
    let mut source = super::super::light_client_proof_tests::published_proof_store(
        &root.path().join("publisher"),
        4096,
        4096,
    )?;
    let anchor = source.event_fence().visible_tip();
    let activations = source
        .network_upgrade_activations()
        .ok_or("missing upgrade schedule")?
        .clone();
    let plan = crate::light_client_proofs::HistoryProofPlan::new(
        &activations,
        anchor,
        &[4, 5, 6, 8, 4095].map(BlockHeight::new),
    )?;
    let expected = source.history_proof(&plan)?.ok_or("no publisher proof")?;
    assert_eq!(expected.epochs.len(), 2);
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let signer =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let keys = [signer.public_key().as_ref().try_into()?];
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    let bundle = root.path().join("bundle");
    export_edge_snapshot(&mut source, &bundle, &key_file)?;
    let target = root.path().join("target");
    let config = |light_client_proofs| EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs,
        reorg_policy: source.reorg_policy(),
        required_first_available_height: BlockHeight::new(1),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let bootstrap = |proofs| {
        let destination = EdgeSnapshotDestination::reserve(&target, false);
        let run = EdgeSnapshotBootstrap {
            source: &bundle,
            trusted_keys: &keys,
            spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
        };
        let settings = config(proofs);
        async move {
            prepare_bootstrapped_store(destination?, run, settings, |evidence| async move {
                assert!(
                    proofs,
                    "the receiver must reject a mismatch before attestation"
                );
                assert_eq!(evidence.checkpoint.block_id, anchor);
                Ok::<_, EdgeSnapshotError>(())
            })
            .await
        }
    };
    assert!(bootstrap(false).await.is_err());
    assert!(!target.exists());
    bootstrap(true).await?;
    let restored = config(true).open(&target)?;
    assert!(restored.light_client_proofs());
    assert_eq!(restored.history_proof(&plan)?, Some(expected));
    for height in [1, 4, 5, 6, 4095, 4096].map(BlockHeight::new) {
        assert_eq!(
            restored.consensus_header_at(height)?,
            source.consensus_header_at(height)?
        );
    }
    Ok(())
}

#[tokio::test]
async fn publishes_only_after_attestation_and_rotates_cursor_key() -> TestResult {
    let root = tempfile::tempdir()?;
    let (_source_directory, mut source) = admitted_source()?;
    let old_key = source.cursor_auth_key;
    seed_mempool(&source)?;
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let keys = [publisher.public_key().as_ref().try_into()?];
    let bundle = root.path().join("bundle");
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    export_edge_snapshot(&mut source, &bundle, &key_file)?;
    assert_eq!(old_key, source.cursor_auth_key);
    let history = MempoolEventHistoryRequest::with_default_limit(None);
    assert_eq!(source.mempool_event_history(history)?.len(), 3);
    let activations = source
        .network_upgrade_activations()
        .ok_or("missing schedule")?
        .clone();
    let config = || EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs: source.light_client_proofs(),
        reorg_policy: source.reorg_policy(),
        required_first_available_height: BlockHeight::new(u32::MAX),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let target = root.path().join("target");
    let run = || EdgeSnapshotBootstrap {
        source: &bundle,
        trusted_keys: &keys,
        spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
    };
    let reserve = || EdgeSnapshotDestination::reserve(&target, false);
    assert!(
        prepare_bootstrapped_store(reserve()?, run(), config(), |_| async {
            Err(refused("validator mismatch"))
        })
        .await
        .is_err()
    );
    assert!(!target.exists());
    assert!(!root.path().join("target.bootstrap.staging").exists());

    check_corrupt_files(&bundle, || {
        let stage = root.path().join("probe");
        create_private_dir(&stage)?;
        let staged = stage_files(&run(), &stage, &config());
        fs::remove_dir_all(stage)?;
        assert!(staged.is_err());
        Ok(())
    })?;

    prepare_bootstrapped_store(reserve()?, run(), config(), |evidence| async move {
        assert_eq!(evidence.checkpoint.block_id.height, BlockHeight::new(4096));
        assert!((32..=33).contains(&evidence.blocks.len()));
        assert!(
            evidence
                .blocks
                .iter()
                .any(|block| block.block == evidence.checkpoint.block_id)
        );
        Ok::<_, EdgeSnapshotError>(())
    })
    .await?;
    let restored = config().open(&target)?;
    assert_ne!(restored.cursor_auth_key, old_key);
    assert_eq!(restored.mempool_event_history(history)?, []);
    assert_eq!(restored.ready_evidence(), source.ready_evidence());
    assert!(reserve().is_err());
    Ok(())
}

fn seed_mempool(source: &RocksDbCanonicalStore) -> TestResult {
    for (sequence, seed) in [(1, 17), (2, 18), (3, 19)] {
        let event = MempoolEvent::Invalidated {
            transaction_id: TransactionId::from_bytes([seed; 32]),
            reason: MempoolEvictionReason::Conflict,
        };
        source.append_mempool_event(event, UnixTimestampMillis::new(sequence))?;
    }
    Ok(())
}

fn admitted_source() -> TestResult<(CanonicalWriterFixture, RocksDbCanonicalStore)> {
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let chain = ChainFixture::new(Network::ZcashTestnet).extend_blocks(4096);
    let baseline = CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(4059));
    let mut fixture = CanonicalWriterFixture::publish(&baseline, &activations)
        .map_err(|error| error.to_string())?;
    let external = fixture
        .take_canonical_primary()
        .map_err(|error| error.to_string())?;
    let reorg_policy = CanonicalReorgPolicy::new(external.reorg_policy().reorg_window_blocks())?;
    drop(external);
    let store = RocksDbCanonicalStore::open_ready(
        fixture.canonical_primary_path(),
        &activations,
        RawBlobRetention::None,
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok((fixture, store))
}

fn check_corrupt_files(bundle: &Path, mut check: impl FnMut() -> TestResult) -> TestResult {
    let sst = inventory(bundle)?
        .into_iter()
        .find(|(name, _)| Path::new(name).extension() == Some(std::ffi::OsStr::new("sst")))
        .ok_or("no sst")?
        .1;
    let mut modified = fs::read(&sst)?;
    *modified.last_mut().ok_or("empty sst")? ^= 1;
    // Replacing the link preserves the source and the immutable checkpoint.
    let moved = sst.with_extension("backup");
    fs::rename(&sst, &moved)?;
    fs::write(&sst, modified)?;
    let backup = bundle.parent().ok_or("missing parent")?.join("backup");
    fs::rename(moved, &backup)?;
    check()?;
    fs::remove_file(&sst)?;
    check()?;
    fs::rename(backup, &sst)?;
    fs::write(bundle.join("unexpected"), b"extra")?;
    check()?;
    fs::remove_file(bundle.join("unexpected"))?;
    fs::create_dir(bundle.join("unsigned-directory"))?;
    fs::write(bundle.join("unsigned-directory").join("unsigned"), b"extra")?;
    check()?;
    fs::remove_dir_all(bundle.join("unsigned-directory"))?;
    std::os::unix::fs::symlink(&sst, bundle.join("symlink"))?;
    check()?;
    fs::remove_file(bundle.join("symlink"))?;
    Ok(())
}

#[test]
fn signature_and_paths_are_strict() -> TestResult {
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let key = publisher.public_key().as_ref().try_into()?;
    let block = || BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash()).into();
    let mut manifest = EdgeSnapshotManifest {
        format: FORMAT.into(),
        anchors: ManifestAnchors {
            canonical_schema_version: CANONICAL_STORE_SCHEMA_VERSION,
            network_id: Network::ZcashRegtest.id(),
            genesis_hash: Network::ZcashRegtest.genesis_hash().as_bytes(),
            activation_fingerprint: [0; 32],
            raw_blob_retention: RawBlobRetention::None,
            light_client_proofs: false,
            reorg_window_blocks: 2,
            history_floor: block(),
            snapshot: block(),
            trees: [None, None, None],
        },
        files: [
            "CURRENT",
            "MANIFEST-00001",
            CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME,
            crate::SEGMENTS_MANIFEST_FILE_NAME,
            crate::store_header_file::STORE_HEADER_FILE_NAME,
        ]
        .into_iter()
        .map(|file| SnapshotFile {
            path: format!("{CANONICAL}/{file}"),
            bytes: 0,
            sha256: [0; 32],
        })
        .collect(),
    };
    let bytes = serde_json::to_vec(&manifest)?;
    let signature = publisher.sign(&signature_message(&bytes));
    EdgeSnapshotManifest::verify(&bytes, signature.as_ref(), &[key])?;
    assert!(EdgeSnapshotManifest::verify(&bytes, signature.as_ref(), &[[0; 32]]).is_err());
    assert!(EdgeSnapshotManifest::verify(&bytes, &signature.as_ref()[..63], &[key]).is_err());
    let mut modified = bytes;
    modified.push(b' ');
    assert!(EdgeSnapshotManifest::verify(&modified, signature.as_ref(), &[key]).is_err());
    for path in [
        "../evil",
        "/evil",
        "canonical-rocksdb/../evil",
        "canonical-rocksdb/CURRENT",
    ] {
        manifest.files.push(SnapshotFile {
            path: path.into(),
            bytes: 0,
            sha256: [0; 32],
        });
        let bytes = serde_json::to_vec(&manifest)?;
        let signature = publisher.sign(&signature_message(&bytes));
        assert!(EdgeSnapshotManifest::verify(&bytes, signature.as_ref(), &[key]).is_err());
        manifest.files.pop();
    }
    Ok(())
}

fn valid_v1_signed_manifest(
    source: &RocksDbCanonicalStore,
    activations: &NetworkUpgradeActivations,
) -> EdgeSnapshotManifest {
    let network = activations.network();
    let genesis = || BlockId::new(BlockHeight::new(0), network.genesis_hash()).into();
    let shielded_segment = format!("{SEGMENTS_DIR_NAME}/shielded/0000000000-0000000000.zshrng01");
    let files = [
        "CURRENT",
        "MANIFEST-00001",
        CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME,
        crate::SEGMENTS_MANIFEST_FILE_NAME,
        STORE_HEADER_FILE_NAME,
        shielded_segment.as_str(),
    ];
    EdgeSnapshotManifest {
        format: FORMAT.into(),
        anchors: ManifestAnchors {
            canonical_schema_version: 1,
            network_id: network.id(),
            genesis_hash: network.genesis_hash().as_bytes(),
            activation_fingerprint: activations
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes(),
            raw_blob_retention: source.raw_blob_retention(),
            light_client_proofs: source.light_client_proofs(),
            reorg_window_blocks: source.reorg_policy().reorg_window_blocks(),
            history_floor: genesis(),
            snapshot: genesis(),
            trees: [None, None, None],
        },
        files: files
            .into_iter()
            .map(|name| SnapshotFile {
                path: format!("{CANONICAL}/{name}"),
                bytes: 0,
                sha256: [0; 32],
            })
            .collect(),
    }
}

fn assert_manifest_refused_before_staging(
    root: &Path,
    publisher: &Ed25519KeyPair,
    config: &EdgeSnapshotStoreConfig<'_>,
    (label, manifest, expected_reason): (&str, &EdgeSnapshotManifest, &str),
) -> TestResult {
    manifest.validate_store_config(config)?;
    assert!(
        matches!(
            manifest.validate_inventory(),
            Err(EdgeSnapshotError::Refused(reason)) if reason.contains(expected_reason)
        ),
        "{label}: expected refusal containing {expected_reason:?}"
    );

    let keys = [publisher.public_key().as_ref().try_into()?];
    let bundle = root.join(format!("bundle-{label}"));
    fs::create_dir(&bundle)?;
    let manifest_bytes = serde_json::to_vec(manifest)?;
    fs::write(bundle.join(MANIFEST_FILE), &manifest_bytes)?;
    fs::write(
        bundle.join(SIGNATURE_FILE),
        publisher.sign(&signature_message(&manifest_bytes)).as_ref(),
    )?;

    let target = root.join(format!("restored-{label}"));
    let destination = EdgeSnapshotDestination::reserve(&target, false)?;
    let input = EdgeSnapshotBootstrap {
        source: &bundle,
        trusted_keys: &keys,
        spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
    };
    let stage = &destination.stage.path;
    let failure = stage_files(&input, stage, config);
    assert!(
        matches!(failure, Err(EdgeSnapshotError::Refused(_))),
        "{label}: {:?}",
        failure.err()
    );
    let entries: Vec<_> = fs::read_dir(stage)?
        .map(|entry| entry.map(|e| e.file_name()))
        .collect::<io::Result<_>>()?;
    assert_eq!(entries, [WORKSPACE_MARKER], "{label}");
    assert!(!target.exists(), "{label}");
    Ok(())
}

#[test]
fn pre_baseline_signed_manifest_is_rejected_before_staging_copies_files() -> TestResult {
    let root = tempfile::tempdir()?;
    let (_source_directory, source) = admitted_source()?;
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher = Ed25519KeyPair::from_pkcs8(key.as_ref()).map_err(|_| "key parsing failed")?;
    let activations = source
        .network_upgrade_activations()
        .ok_or("missing schedule")?
        .clone();
    let config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs: source.light_client_proofs(),
        reorg_policy: source.reorg_policy(),
        required_first_available_height: BlockHeight::new(u32::MAX),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let baseline = valid_v1_signed_manifest(&source, &activations);
    baseline.validate_inventory()?;
    baseline.validate_store_config(&config)?;

    let mut with_legacy_header = valid_v1_signed_manifest(&source, &activations);
    with_legacy_header.files.push(SnapshotFile {
        path: format!("{CANONICAL}/store-header.bin"),
        bytes: 0,
        sha256: [0; 32],
    });
    let mut with_legacy_segment = valid_v1_signed_manifest(&source, &activations);
    let old_segment =
        format!("{CANONICAL}/{SEGMENTS_DIR_NAME}/shielded/0000000000-0000000000.zshrng01");
    let legacy_segment =
        format!("{CANONICAL}/{SEGMENTS_DIR_NAME}/shielded/0000000000-0000000000.zshrng02");
    for file in &mut with_legacy_segment.files {
        if file.path == old_segment {
            file.path.clone_from(&legacy_segment);
        }
    }
    let mut missing_v1_header = baseline;
    let v1_header = format!("{CANONICAL}/{STORE_HEADER_FILE_NAME}");
    missing_v1_header
        .files
        .retain(|file| file.path != v1_header);

    for (label, manifest, expected_reason) in [
        ("legacy-header", with_legacy_header, "unexpected"),
        ("legacy-segment", with_legacy_segment, "unexpected"),
        ("missing-v1-header", missing_v1_header, "incomplete"),
    ] {
        assert_manifest_refused_before_staging(
            root.path(),
            &publisher,
            &config,
            (label, &manifest, expected_reason),
        )?;
    }
    Ok(())
}

#[test]
fn reservation_refuses_occupied_target_or_staging_workspace() -> TestResult {
    let root = tempfile::tempdir()?;
    let target = root.path().join("canonical");
    let staging = root.path().join("canonical.bootstrap.staging");
    let download = root.path().join("canonical.bootstrap.download");
    let occupied = root.path().join("occupied");
    fs::create_dir(&occupied)?;
    fs::write(occupied.join("segment"), b"preserved")?;
    let failure = EdgeSnapshotDestination::reserve(&occupied, true);
    assert!(
        matches!(failure, Err(EdgeSnapshotError::Refused(reason)) if reason.contains("occupied"))
    );
    assert_eq!(fs::read(occupied.join("segment"))?, b"preserved");

    fs::create_dir(&staging)?;
    let failure = EdgeSnapshotDestination::reserve(&target, true);
    assert!(failure.is_err());
    assert!(!target.exists());
    assert!(!download.exists());
    assert_eq!(fs::read_dir(&staging)?.count(), 0);
    Ok(())
}

#[test]
fn incompatible_local_manifest_refuses_before_any_payload_is_copied() -> TestResult {
    let root = tempfile::tempdir()?;
    let (_source_directory, mut source) = admitted_source()?;
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher = Ed25519KeyPair::from_pkcs8(key.as_ref()).map_err(|_| "key parsing failed")?;
    let keys = [publisher.public_key().as_ref().try_into()?];
    let key_path = root.path().join("signer.der");
    fs::write(&key_path, key.as_ref())?;
    let bundle = root.path().join("bundle");
    export_edge_snapshot(&mut source, &bundle, &key_path)?;
    let target = root.path().join("restored");
    let destination = EdgeSnapshotDestination::reserve(&target, false)?;
    let activations = NetworkUpgradeActivations::new(Network::ZcashRegtest, Vec::new())?;
    let config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs: source.light_client_proofs(),
        reorg_policy: source.reorg_policy(),
        required_first_available_height: BlockHeight::new(u32::MAX),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let input = EdgeSnapshotBootstrap {
        source: &bundle,
        trusted_keys: &keys,
        spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
    };
    let stage = &destination.stage.path;
    let failure = stage_files(&input, stage, &config);
    assert!(
        matches!(failure, Err(EdgeSnapshotError::Refused(reason)) if reason.contains("store identity"))
    );
    let entries = fs::read_dir(stage)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    assert_eq!(entries, [WORKSPACE_MARKER]);
    assert!(!target.exists());
    Ok(())
}

#[test]
fn aliased_directory_identities_detect_destination_and_workspace_overlap() {
    let shared = (7, 11);
    let entry = |path, tail| PathIdentity {
        path: Path::new(path),
        deepest: shared,
        ancestors: vec![shared, (7, 1)],
        tail: Path::new(tail),
    };
    let target = entry("/first/canonical", "canonical");
    assert!(target.overlaps(&entry("/second/canonical", "canonical")));
    assert!(target.overlaps(&entry("/second/canonical/sidecar", "canonical/sidecar")));
    let workspace = entry(
        "/second/history.bootstrap.staging",
        "history.bootstrap.staging",
    );
    assert!(
        entry(
            "/first/history.bootstrap.staging",
            "history.bootstrap.staging"
        )
        .overlaps(&workspace)
    );
    assert!(!target.overlaps(&workspace));

    let existing = entry("/first", "");
    let descendant = PathIdentity {
        path: Path::new("/second/child/sidecar"),
        deepest: (7, 12),
        ancestors: vec![(7, 12), shared, (7, 1)],
        tail: Path::new("sidecar"),
    };
    assert!(existing.overlaps(&descendant));
    assert!(descendant.overlaps(&existing));
}

#[test]
fn workspace_cleanup_preserves_a_replacement_directory() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("workspace");
    let work = Workspace::create(path.clone())?;
    assert!(path.join(WORKSPACE_MARKER).is_file());
    assert!(require_empty_or_absent(&path).is_err());
    let outside = root.path().join("outside");
    fs::create_dir(&outside)?;
    fs::write(outside.join("keep"), b"outside")?;
    let subtree = path.join("nested");
    fs::create_dir(&subtree)?;
    fs::write(subtree.join("payload"), b"owned")?;
    std::os::unix::fs::symlink(&outside, subtree.join("link"))?;
    let moved = root.path().join("moved");
    fs::rename(&path, &moved)?;
    fs::create_dir(&path)?;
    fs::write(path.join("keep"), b"replacement")?;
    drop(work);
    assert_eq!(fs::read(path.join("keep"))?, b"replacement");
    assert_eq!(fs::read(outside.join("keep"))?, b"outside");
    assert_eq!(fs::read_dir(&moved)?.count(), 0);
    Ok(())
}

#[test]
fn exported_checkpoint_removes_publisher_keys_leases_and_mempool() -> TestResult {
    use crate::{CanonicalEventHistoryRequest, ProjectionBuildLease, ProjectionBuildLeaseId};

    let root = tempfile::tempdir()?;
    let (_source_directory, mut source) = admitted_source()?;
    let publisher_keys = [[0x91; 32], [0xa7; 32]];
    set_publisher_cursor_keys(&mut source, publisher_keys)?;
    seed_mempool(&source)?;
    let now = UnixTimestampMillis::new(10);
    let anchor = source
        .canonical_event_history(CanonicalEventHistoryRequest::new(None, NonZeroU32::MIN))?
        .first()
        .ok_or("missing baseline event")?
        .projection_build_anchor();
    let lease = source.acquire_projection_build_lease(
        ProjectionBuildLease::new(
            ProjectionBuildLeaseId::from_bytes([9; 16]),
            anchor,
            UnixTimestampMillis::new(20),
        ),
        now,
    )?;
    let history = MempoolEventHistoryRequest::with_default_limit(None);
    let source_events = source.mempool_event_history(history)?;
    let source_control = source.bounded_open.db.get(STORE_CONTROL_KEY)?;
    let db = &source.bounded_open.db;
    db.flush()?;
    db.flush_cf(&column_family(db, MEMPOOL_EVENT_COLUMN_FAMILY)?)?;
    let inherited = sensitive_tables(db)?;
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let signer =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    let bundle = root.path().join("bundle");
    export_edge_snapshot(&mut source, &bundle, &key_file)?;

    let trusted = [signer.public_key().as_ref().try_into()?];
    let manifest = EdgeSnapshotManifest::verify(
        &fs::read(bundle.join(MANIFEST_FILE))?,
        &fs::read(bundle.join(SIGNATURE_FILE))?,
        &trusted,
    )?;
    validate_local_inventory(&bundle, &manifest)?;
    for (path, bytes, digest) in manifest.files() {
        assert_eq!(
            transfer(&bundle.join(path), None, Some(bytes))?,
            (bytes, digest)
        );
    }
    inspect_exported_checkpoint(&bundle.join(CANONICAL), &inherited, &publisher_keys)?;
    assert_eq!(source.cursor_auth_key, publisher_keys[1]);
    assert_eq!(
        source.bounded_open.db.get(STORE_CONTROL_KEY)?,
        source_control
    );
    assert_eq!(source.mempool_event_history(history)?, source_events);
    assert_eq!(
        source.active_projection_build_lease(lease.id(), now)?,
        Some(lease)
    );
    Ok(())
}

fn set_publisher_cursor_keys(
    source: &mut RocksDbCanonicalStore,
    publisher_keys: [[u8; 32]; 2],
) -> TestResult {
    let db = &source.bounded_open.db;
    let original = db
        .get(STORE_CONTROL_KEY)?
        .ok_or("missing source store control")?;
    let control = decode_store_control(db.path(), &original)?;
    for key in publisher_keys {
        db.put(
            STORE_CONTROL_KEY,
            encode_ready_store_control_with_revisions(
                &control.build_plan,
                key,
                &source.ready_evidence(),
                control.revisions(),
            )?,
        )?;
        db.flush()?;
        source.cursor_auth_key = key;
    }
    Ok(())
}

fn sensitive_tables(db: &rust_rocksdb::DB) -> TestResult<BTreeSet<String>> {
    Ok(db
        .live_files()?
        .into_iter()
        .filter(|sst| {
            matches!(
                sst.column_family_name.as_str(),
                "default" | MEMPOOL_EVENT_COLUMN_FAMILY
            )
        })
        .map(|sst| sst.name)
        .collect())
}

#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn inspect_exported_checkpoint(
    path: &Path,
    inherited: &BTreeSet<String>,
    publisher_keys: &[[u8; 32]; 2],
) -> TestResult {
    use crate::canonical_store::event_lifecycle::PROJECTION_BUILD_LEASE_PREFIX;
    use rust_rocksdb::{DB, Options};

    let options = Options::default();
    let families = DB::list_cf(&options, path)?;
    let checkpoint = DB::open_cf_for_read_only(&options, path, &families, false)?;
    let encoded = checkpoint
        .get(STORE_CONTROL_KEY)?
        .ok_or("missing exported store control")?;
    let control = decode_store_control(path, &encoded)?;
    assert!(!publisher_keys.contains(&control.cursor_auth_key));
    assert!(checkpoint.get(MEMPOOL_EVENT_SEQUENCE_KEY)?.is_none());
    assert!(checkpoint.get(MEMPOOL_EVENT_RETENTION_FLOOR_KEY)?.is_none());
    assert!(sensitive_tables(&checkpoint)?.is_disjoint(inherited));
    let live = checkpoint.live_files()?;
    for family in families {
        let cf = checkpoint
            .cf_handle(&family)
            .ok_or("missing exported column family")?;
        let mut visible = 0_u64;
        for row in checkpoint.iterator_cf(&cf, IteratorMode::Start) {
            let (key, encoded) = row?;
            assert!(!key.starts_with(PROJECTION_BUILD_LEASE_PREFIX) || family != "default");
            assert_no_publisher_key(&key, publisher_keys);
            assert_no_publisher_key(&encoded, publisher_keys);
            visible += 1;
        }
        if family == MEMPOOL_EVENT_COLUMN_FAMILY {
            assert_eq!(visible, 0);
        }
        if family == "default" {
            // The decoded row scan accounts for compression. The table entry
            // count also rules out hidden superseded rows in this family.
            let entries: u64 = live
                .iter()
                .filter(|sst| sst.column_family_name == family)
                .map(|sst| sst.num_entries)
                .sum();
            assert_eq!(entries, visible);
        }
    }
    for entry in fs::read_dir(path)? {
        let file = entry?.path();
        match file.extension().and_then(std::ffi::OsStr::to_str) {
            Some("sst") => assert_no_publisher_key(&fs::read(file)?, publisher_keys),
            Some("log") => assert_eq!(fs::metadata(file)?.len(), 0),
            _ => {}
        }
    }
    Ok(())
}

fn assert_no_publisher_key(bytes: &[u8], keys: &[[u8; 32]; 2]) {
    for key in keys {
        assert!(!bytes.windows(key.len()).any(|window| window == key));
    }
}

#[test]
fn marker_collision_preserves_unowned_entries() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("workspace");
    let marker = path.join(WORKSPACE_MARKER);
    let payload = path.join("keep");
    let result = Workspace::create_with_marker(path, |directory| {
        fs::write(&marker, b"unowned marker")?;
        fs::write(&payload, b"unowned payload")?;
        create_workspace_marker(directory)
    });
    assert!(
        matches!(result, Err(EdgeSnapshotError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists)
    );
    assert_eq!(fs::read(marker)?, b"unowned marker");
    assert_eq!(fs::read(payload)?, b"unowned payload");
    Ok(())
}

#[test]
fn marker_error_preserves_a_populated_reservation() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("workspace");
    let payload = path.join("keep");
    let result = Workspace::create_with_marker(path, |_| {
        fs::write(&payload, b"unowned payload")?;
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    });
    assert!(
        matches!(result, Err(EdgeSnapshotError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied)
    );
    assert_eq!(fs::read(payload)?, b"unowned payload");
    Ok(())
}

#[test]
fn empty_reservation_failure_allows_immediate_retry() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("workspace");
    let result = Workspace::create_with_marker(path.clone(), |_| {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    });
    assert!(
        matches!(result, Err(EdgeSnapshotError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied)
    );
    assert!(!path.exists());

    let workspace = Workspace::create(path.clone())?;
    assert!(path.join(WORKSPACE_MARKER).is_file());
    drop(workspace);
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn substituted_directories_are_refused_after_attestation() -> TestResult {
    let root = tempfile::tempdir()?;
    let (_source_directory, mut source) = admitted_source()?;
    let signing = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher =
        Ed25519KeyPair::from_pkcs8(signing.as_ref()).map_err(|_| "key parsing failed")?;
    let keys = [publisher.public_key().as_ref().try_into()?];
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing.as_ref())?;
    let bundle = root.path().join("bundle");
    export_edge_snapshot(&mut source, &bundle, &key_file)?;
    let activations = source
        .network_upgrade_activations()
        .ok_or("missing schedule")?;
    for label in ["stage", CANONICAL] {
        let target = root.path().join(format!("{label}-target"));
        let destination = EdgeSnapshotDestination::reserve(&target, false)?;
        let stage = destination.stage.path.clone();
        let replaced = match label {
            "stage" => stage.clone(),
            child => stage.join(child),
        };
        let moved = root.path().join(format!("{label}-moved"));
        let replacement = if label == "stage" {
            replaced.join(CANONICAL)
        } else {
            replaced.clone()
        };
        let unadmitted = replacement.join("unadmitted");
        let config = EdgeSnapshotStoreConfig {
            activations,
            raw_blob_retention: source.raw_blob_retention(),
            light_client_proofs: source.light_client_proofs(),
            reorg_policy: source.reorg_policy(),
            required_first_available_height: BlockHeight::new(u32::MAX),
            resource_budget: RocksDbResourceBudget::for_local_tests(),
        };
        let failure = prepare_bootstrapped_store(
            destination,
            EdgeSnapshotBootstrap {
                source: &bundle,
                trusted_keys: &keys,
                spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
            },
            config,
            |_| async {
                tokio::task::yield_now().await;
                fs::rename(&replaced, &moved)?;
                fs::create_dir_all(&replacement)?;
                fs::write(&unadmitted, b"unadmitted")?;
                Ok::<_, EdgeSnapshotError>(())
            },
        )
        .await;
        assert!(
            matches!(failure, Err(EdgeSnapshotError::Refused(reason)) if reason == "snapshot workspace was substituted during attestation")
        );
        assert!(!target.exists());
        if label == "stage" {
            assert_eq!(fs::read(&unadmitted)?, b"unadmitted");
        }
    }
    Ok(())
}

#[test]
fn export_refuses_source_path_children_and_symlink_aliases() -> TestResult {
    let root = tempfile::tempdir()?;
    let (fixture, mut source) = admitted_source()?;
    let store_path = fixture.canonical_primary_path().to_path_buf();
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;

    let direct_failure = export_edge_snapshot(&mut source, &store_path, &key_file);
    assert!(matches!(direct_failure, Err(EdgeSnapshotError::Refused(_))));

    let absent_child = store_path.join("bundle");
    let absent_child_failure = export_edge_snapshot(&mut source, &absent_child, &key_file);
    assert!(
        matches!(
            absent_child_failure,
            Err(EdgeSnapshotError::Refused(ref reason)) if reason == "snapshot paths must not overlap"
        ),
        "expected overlap refusal for child path, got {absent_child_failure:?}"
    );
    assert!(!absent_child.exists());

    let empty_child = store_path.join("empty-child");
    fs::create_dir(&empty_child)?;
    let empty_child_failure = export_edge_snapshot(&mut source, &empty_child, &key_file);
    assert!(
        matches!(
            empty_child_failure,
            Err(EdgeSnapshotError::Refused(ref reason)) if reason == "snapshot paths must not overlap"
        ),
        "expected overlap refusal for empty child dir, got {empty_child_failure:?}"
    );
    assert_eq!(fs::read_dir(&empty_child)?.count(), 0);
    fs::remove_dir(&empty_child)?;

    let store_alias = root.path().join("store-alias");
    std::os::unix::fs::symlink(&store_path, &store_alias)?;
    let alias_failure = export_edge_snapshot(&mut source, &store_alias, &key_file);
    assert!(matches!(alias_failure, Err(EdgeSnapshotError::Refused(_))));

    let alias_child = store_alias.join("bundle");
    let alias_child_failure = export_edge_snapshot(&mut source, &alias_child, &key_file);
    assert!(
        matches!(
            alias_child_failure,
            Err(EdgeSnapshotError::Refused(ref reason)) if reason == "snapshot paths must not overlap"
        ),
        "expected overlap refusal for symlink alias child, got {alias_child_failure:?}"
    );
    assert!(!alias_child.exists());
    assert!(!store_path.join("bundle.export.staging").exists());
    Ok(())
}

#[test]
fn export_refuses_source_overlapping_staging_path() -> TestResult {
    let root = tempfile::tempdir()?;
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let chain = ChainFixture::new(Network::ZcashTestnet).extend_blocks(4096);
    let baseline = CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(4059));
    let mut fixture = CanonicalWriterFixture::publish(&baseline, &activations)
        .map_err(|error| error.to_string())?;
    let handle = fixture
        .take_canonical_primary()
        .map_err(|error| error.to_string())?;
    let reorg_policy = CanonicalReorgPolicy::new(handle.reorg_policy().reorg_window_blocks())?;
    drop(handle);
    let original_path = fixture.canonical_primary_path().to_path_buf();
    let parent_dir = original_path.parent().ok_or("missing parent directory")?;
    let staging_named_store = parent_dir.join("bundle.export.staging");
    fs::rename(&original_path, &staging_named_store)?;
    let mut source = RocksDbCanonicalStore::open_ready(
        &staging_named_store,
        &activations,
        RawBlobRetention::None,
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;

    let output_bundle = parent_dir.join("bundle");
    let stage_failure = export_edge_snapshot(&mut source, &output_bundle, &key_file);
    assert!(
        matches!(
            stage_failure,
            Err(EdgeSnapshotError::Refused(ref reason)) if reason == "snapshot paths must not overlap"
        ),
        "expected overlap refusal when source collides with staging path, got {stage_failure:?}"
    );
    assert!(!output_bundle.exists());
    drop(source);
    let _ = fixture.take_canonical_primary();
    Ok(())
}

/// A source store whose blocks 1 through 4096 are sealed into one stride,
/// opened after its segment files became plain, writable copies.
///
/// The build seals only strides that end a reorg window below the tip, and
/// an export needs a tip aligned to 4096 blocks.
#[cfg(target_os = "linux")]
fn sealed_source() -> TestResult<(CanonicalWriterFixture, RocksDbCanonicalStore, Vec<PathBuf>)> {
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let chain = ChainFixture::new(Network::ZcashTestnet).extend_blocks(8192);
    let mut fixture =
        CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)
            .map_err(|error| error.to_string())?;
    let external = fixture
        .take_canonical_primary()
        .map_err(|error| error.to_string())?;
    let reorg_policy = CanonicalReorgPolicy::new(external.reorg_policy().reorg_window_blocks())?;
    drop(external);
    let segments = segment_files(
        &fixture
            .canonical_primary_path()
            .join(crate::SEGMENTS_DIR_NAME),
    )?;
    for segment in &segments {
        crate::canonical_store::settled_segments::replace_segment_file(
            segment,
            &fs::read(segment)?,
        )?;
    }
    let store = RocksDbCanonicalStore::open_ready(
        fixture.canonical_primary_path(),
        &activations,
        RawBlobRetention::None,
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok((fixture, store, segments))
}

#[cfg(target_os = "linux")]
fn segment_files(dir: &Path) -> TestResult<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            files.extend(segment_files(&path)?);
        } else if fs::read(&path)?.starts_with(b"ZS") {
            files.push(path);
        }
    }
    Ok(files)
}

/// An export signs only payloads its working copy streamed.
///
/// The working copy is a fresh checkpoint without the source's verification
/// record. Its kernel-verified shielded file here disagrees with its own row
/// index under the pin of its sealed bytes, which only a payload stream
/// detects.
#[cfg(target_os = "linux")]
#[test]
fn export_refuses_a_kernel_verified_stride_whose_payload_disagrees_with_its_index() -> TestResult {
    use std::{io::Write as _, os::unix::fs::FileExt as _};

    use crate::segment_verity::simulated::SimulatedVerity;

    let root = tempfile::tempdir()?;
    let (_fixture, mut source, segments) = sealed_source()?;
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    export_edge_snapshot(&mut source, &root.path().join("intact"), &key_file)?;

    let mut verity = Vec::new();
    for segment in &segments {
        let mut tree = fs_verity::new_dyn(fs_verity::InnerHashAlgorithm::Sha256);
        tree.write_all(&fs::read(segment)?)?;
        let pin: [u8; 32] = tree.finalize().as_ref().try_into()?;
        verity.push(SimulatedVerity::new(&fs::File::open(segment)?, pin)?);
    }
    let shielded = segments
        .iter()
        .find(|segment| fs::read(segment).is_ok_and(|bytes| bytes.starts_with(b"ZSHRNG01")))
        .ok_or("the source sealed no shielded segment")?;
    // An interior block's payload, between the header's slab and row index
    // offsets, which admission reads only when it streams the stride.
    let bytes = fs::read(shielded)?;
    let offset = |at: usize| -> TestResult<u64> {
        Ok(u64::from_be_bytes(
            bytes
                .get(at..at + 8)
                .ok_or("truncated header")?
                .try_into()?,
        ))
    };
    let (slab, index) = (offset(88)?, offset(96)?);
    let at = slab + (index - slab) / 2;
    let byte = bytes.get(usize::try_from(at)?).ok_or("empty slab")? ^ 0xff;
    let modified = fs::metadata(shielded)?.modified()?;
    let file = fs::OpenOptions::new().write(true).open(shielded)?;
    file.write_all_at(&[byte], at)?;
    file.set_modified(modified)?;
    file.sync_all()?;

    let refused = export_edge_snapshot(&mut source, &root.path().join("damaged"), &key_file);
    assert!(
        refused
            .as_ref()
            .is_err_and(|error| error.to_string().contains("settled shielded segment")),
        "the export signed an unverified payload: {refused:?}"
    );
    assert!(!root.path().join("damaged").exists());
    drop(verity);
    Ok(())
}

#[test]
fn store_identity_includes_light_client_proof_retention() -> TestResult {
    let activations = super::super::test_network_upgrade_activations(Network::ZcashRegtest)?;
    let genesis = || BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash()).into();
    let manifest = |light_client_proofs| EdgeSnapshotManifest {
        format: FORMAT.into(),
        anchors: ManifestAnchors {
            canonical_schema_version: CANONICAL_STORE_SCHEMA_VERSION,
            network_id: Network::ZcashRegtest.id(),
            genesis_hash: Network::ZcashRegtest.genesis_hash().as_bytes(),
            activation_fingerprint: activations
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes(),
            raw_blob_retention: RawBlobRetention::None,
            light_client_proofs,
            reorg_window_blocks: 2,
            history_floor: genesis(),
            snapshot: genesis(),
            trees: [None, None, None],
        },
        files: Vec::new(),
    };
    for (snapshot, receiver) in [(false, false), (true, true), (false, true), (true, false)] {
        let config = EdgeSnapshotStoreConfig {
            activations: &activations,
            raw_blob_retention: RawBlobRetention::None,
            light_client_proofs: receiver,
            reorg_policy: CanonicalReorgPolicy::new(2)?,
            required_first_available_height: BlockHeight::new(0),
            resource_budget: RocksDbResourceBudget::for_local_tests(),
        };
        assert_eq!(
            manifest(snapshot).validate_store_config(&config).is_ok(),
            snapshot == receiver,
            "snapshot {snapshot}, receiver {receiver}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn edge_snapshot_restore_after_different_reorg_sequence_refuses_old_cursor() -> TestResult {
    let root = tempfile::tempdir()?;
    let (source_fixture, mut source) = admitted_source()?;
    let source_path = source_fixture.canonical_primary_path().to_path_buf();
    let activations = source
        .network_upgrade_activations()
        .ok_or("missing upgrade schedule")?
        .clone();
    let reorg_policy = source.reorg_policy();
    let tip_4096 = source.event_fence().visible_tip();
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let keys = [publisher.public_key().as_ref().try_into()?];
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    let bundle = root.path().join("bundle");
    export_edge_snapshot(&mut source, &bundle, &key_file)?;

    let target = root.path().join("restored");
    let config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs: source.light_client_proofs(),
        reorg_policy,
        required_first_available_height: BlockHeight::new(u32::MAX),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    prepare_bootstrapped_store(
        EdgeSnapshotDestination::reserve(&target, false)?,
        EdgeSnapshotBootstrap {
            source: &bundle,
            trusted_keys: &keys,
            spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
        },
        config,
        |_| async { Ok::<_, EdgeSnapshotError>(()) },
    )
    .await?;

    let source = follow_snapshot_reorgs(source, &activations, tip_4096, [0x71, 0x72], 1)?;
    let restored = RocksDbCanonicalStore::open_ready(
        &target,
        &activations,
        RawBlobRetention::None,
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let restored = follow_snapshot_reorgs(restored, &activations, tip_4096, [0x79, 0x78], 10)?;

    let source_secondary = open_snapshot_secondary(
        &source_path,
        &root.path().join("src-sec"),
        &activations,
        reorg_policy,
    )?;
    let mut restored_secondary = open_snapshot_secondary(
        &target,
        &root.path().join("dst-sec"),
        &activations,
        reorg_policy,
    )?;
    assert_snapshot_cursor_replaced_and_resumes(
        &source_secondary,
        &mut restored_secondary,
        restored,
        tip_4096,
        &activations,
    )?;
    drop(source);
    Ok(())
}

fn assert_snapshot_cursor_replaced_and_resumes(
    source_secondary: &RocksDbCanonicalSecondary,
    restored_secondary: &mut RocksDbCanonicalSecondary,
    restored: RocksDbCanonicalStore,
    tip_4096: BlockId,
    activations: &NetworkUpgradeActivations,
) -> TestResult {
    let source_point =
        source_secondary.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
    let restored_point =
        restored_secondary.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
    assert_eq!(source_point.through_block, restored_point.through_block);
    assert_eq!(source_secondary.event_fence().chain_event_sequence(), 4);
    assert_eq!(restored_secondary.event_fence().chain_event_sequence(), 4);
    assert_ne!(
        source_point.store_lineage_id,
        restored_point.store_lineage_id
    );

    let history_error = restored_secondary
        .wallet_chain_event_history(ChainEventHistoryRequest::new_for_family(
            Some(&source_point.resume_cursor),
            ChainEventStreamFamily::Visible,
            NonZeroU32::MAX,
        ))
        .err()
        .ok_or("pre-snapshot cursor must be refused")?;
    assert!(matches!(
        history_error,
        CanonicalStoreError::CanonicalEventCursorStoreReplaced { .. }
    ));
    let start_error = restored_secondary
        .resolve_wallet_chain_event_stream_start(
            &EventStreamStartPosition::AfterCursor(source_point.resume_cursor),
            ChainEventStreamFamily::Visible,
        )
        .err()
        .ok_or("pre-snapshot cursor must not start a stream")?;
    assert!(matches!(
        start_error,
        CanonicalStoreError::CanonicalEventCursorStoreReplaced { .. }
    ));

    let fence = restored.event_fence();
    let (_restored, _) = restored.commit_live_append(
        CanonicalLiveAppend::new(
            fence,
            replacement_block_with_retention(
                BlockHeight::new(4098),
                [0x88; 32],
                [0x75; 32],
                0x88,
                RawBlobRetention::None,
            )?,
            Vec::new(),
            tip_4096,
            UnixTimestampMillis::new(100),
        ),
        activations,
    )?;
    restored_secondary.try_catch_up()?;
    let delivered =
        restored_secondary.wallet_chain_event_history(ChainEventHistoryRequest::new_for_family(
            Some(&restored_point.resume_cursor),
            ChainEventStreamFamily::Visible,
            NonZeroU32::MAX,
        ))?;
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].event_sequence, 5);
    Ok(())
}

fn follow_snapshot_reorgs(
    store: RocksDbCanonicalStore,
    activations: &NetworkUpgradeActivations,
    settled: BlockId,
    intermediate_hashes: [u8; 2],
    created_at_base: u64,
) -> TestResult<RocksDbCanonicalStore> {
    let parent = settled.hash.as_bytes();
    let fence = store.event_fence();
    let (store, _) = store.commit_live_append(
        CanonicalLiveAppend::new(
            fence,
            replacement_block_with_retention(
                BlockHeight::new(4097),
                [intermediate_hashes[0]; 32],
                parent,
                intermediate_hashes[0],
                RawBlobRetention::None,
            )?,
            Vec::new(),
            settled,
            UnixTimestampMillis::new(created_at_base),
        ),
        activations,
    )?;
    let fence = store.event_fence();
    let (store, _) = store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            fence,
            vec![CanonicalReplacementBlock::new(
                replacement_block_with_retention(
                    BlockHeight::new(4097),
                    [intermediate_hashes[1]; 32],
                    parent,
                    intermediate_hashes[1],
                    RawBlobRetention::None,
                )?,
                Vec::new(),
            )],
            UnixTimestampMillis::new(created_at_base + 1),
        ),
        activations,
    )?;
    let fence = store.event_fence();
    let (store, _) = store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            fence,
            vec![CanonicalReplacementBlock::new(
                replacement_block_with_retention(
                    BlockHeight::new(4097),
                    [0x75; 32],
                    parent,
                    0x75,
                    RawBlobRetention::None,
                )?,
                Vec::new(),
            )],
            UnixTimestampMillis::new(created_at_base + 2),
        ),
        activations,
    )?;
    Ok(store)
}

fn open_snapshot_secondary(
    primary: &Path,
    secondary: &Path,
    activations: &NetworkUpgradeActivations,
    reorg_policy: CanonicalReorgPolicy,
) -> TestResult<RocksDbCanonicalSecondary> {
    Ok(RocksDbCanonicalSecondary::open_ready(
        primary,
        secondary,
        activations,
        crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}

#[tokio::test]
async fn reservation_and_bootstrap_hold_canonical_build_lock_until_finished() -> TestResult {
    let root = tempfile::tempdir()?;
    let (_source_directory, mut source) = admitted_source()?;
    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let keys = [publisher.public_key().as_ref().try_into()?];
    let bundle = root.path().join("bundle");
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    export_edge_snapshot(&mut source, &bundle, &key_file)?;
    let activations = source
        .network_upgrade_activations()
        .ok_or("missing schedule")?
        .clone();
    let config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs: source.light_client_proofs(),
        reorg_policy: source.reorg_policy(),
        required_first_available_height: BlockHeight::new(u32::MAX),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let target = root.path().join("canonical");
    let expected_lock = fs::canonicalize(root.path())?.join("canonical.build-lock");

    // While another writer holds the destination lock, reserve must refuse
    // before creating private staging or download directories.
    let external_lock = CanonicalBuildLock::acquire(&target)?;
    let refusal = EdgeSnapshotDestination::reserve(&target, true)
        .err()
        .ok_or("reserve must refuse while canonical build lock is held")?;
    assert!(matches!(
        &refusal,
        EdgeSnapshotError::Store(CanonicalStoreError::BuildInProgress { lock_path, .. })
            if lock_path == &expected_lock
    ));
    assert!(!root.path().join("canonical.bootstrap.staging").exists());
    assert!(!root.path().join("canonical.bootstrap.download").exists());
    drop(external_lock);

    // Once reserve acquires the lock, it stays held through attestation and
    // publication until prepare_bootstrapped_store drops the destination.
    let destination = EdgeSnapshotDestination::reserve(&target, false)?;
    let run = EdgeSnapshotBootstrap {
        source: &bundle,
        trusted_keys: &keys,
        spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
    };
    let attest_lock_path = expected_lock.clone();
    let attest_target = target.clone();
    prepare_bootstrapped_store(destination, run, config, move |_evidence| async move {
        let during_attest = CanonicalBuildLock::acquire(&attest_target)
            .err()
            .ok_or_else(|| refused("build lock must stay held during snapshot attestation"))?;
        assert!(matches!(
            &during_attest,
            CanonicalStoreError::BuildInProgress { lock_path, .. }
                if lock_path == &attest_lock_path
        ));
        Ok::<_, EdgeSnapshotError>(())
    })
    .await?;

    let reacquired = CanonicalBuildLock::acquire(&target)?;
    assert_eq!(reacquired.lock_path(), expected_lock);
    assert!(target.is_dir());
    Ok(())
}

#[cfg(not(zinder_migration_rehearsal))]
fn seal_golden_bundle(
    source: &mut RocksDbCanonicalStore,
    fresh: &Path,
    bundle: &Path,
    key: &Ed25519KeyPair,
) -> TestResult {
    use zinder_testkit::formats;

    create_private_dir(bundle)?;
    source.create_owner_checkpoint_physical(fresh)?;
    formats::checkpoint(
        "edge-snapshot",
        CANONICAL_STORE_SCHEMA_VERSION,
        fresh,
        &bundle.join(CANONICAL),
    )?;
    let anchors = EdgeSnapshotAttestation::read(source)?.manifest_anchors(source)?;
    let mut files = Vec::new();
    for (relative, path) in inventory(bundle)? {
        let (bytes, sha256) = transfer(&path, None, None)?;
        files.push(SnapshotFile {
            path: relative,
            bytes,
            sha256,
        });
    }
    let manifest = EdgeSnapshotManifest {
        format: FORMAT.to_owned(),
        anchors,
        files,
    };
    manifest.validate_inventory()?;
    let encoded_manifest = serde_json::to_vec(&manifest)?;
    let signature = key.sign(&signature_message(&encoded_manifest));
    let version: u16 = FORMAT
        .strip_prefix("zinder-edge-snapshot.v")
        .ok_or("invalid edge-snapshot format")?
        .parse()?;
    let golden_manifest =
        formats::vector("edge-snapshot", version, MANIFEST_FILE, &encoded_manifest)?;
    let golden_signature =
        formats::vector("edge-snapshot", version, SIGNATURE_FILE, signature.as_ref())?;
    fs::write(bundle.join(MANIFEST_FILE), &golden_manifest)?;
    fs::write(bundle.join(SIGNATURE_FILE), &golden_signature)?;
    Ok(())
}

#[cfg(not(zinder_migration_rehearsal))]
#[test]
fn golden_format_edge_snapshot_manifest_and_bootstrap() -> TestResult {
    let temp = tempfile::tempdir()?;
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashRegtest)?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4096);
    let baseline = CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(4059));
    let mut fixture =
        CanonicalWriterFixture::publish(&baseline, &activations).map_err(|e| e.to_string())?;
    let primary_path = fixture.canonical_primary_path().to_path_buf();
    let external = fixture
        .take_canonical_primary()
        .map_err(|e| e.to_string())?;
    let reorg_policy = CanonicalReorgPolicy::new(external.reorg_policy().reorg_window_blocks())?;
    drop(external);
    let mut source = RocksDbCanonicalStore::open_ready(
        &primary_path,
        &activations,
        RawBlobRetention::None,
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let bundle = temp.path().join("bundle");
    let key = Ed25519KeyPair::from_seed_unchecked(&[0x5a; 32]).map_err(|_| "seed key failed")?;
    seal_golden_bundle(&mut source, &temp.path().join("fresh"), &bundle, &key)?;

    let stage = temp.path().join("stage");
    create_private_dir(&stage)?;
    let config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: source.raw_blob_retention(),
        light_client_proofs: source.light_client_proofs(),
        reorg_policy: source.reorg_policy(),
        required_first_available_height: source.ready_evidence().first_retained_block.height,
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let verified = stage_files(
        &EdgeSnapshotBootstrap {
            source: &bundle,
            trusted_keys: &[key.public_key().as_ref().try_into()?],
            spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
        },
        &stage,
        &config,
    )?;
    let root = stage.join(CANONICAL);
    File::create_new(root.join("LOCK"))?;
    let restored = config.open(&root)?;
    assert_eq!(
        EdgeSnapshotAttestation::read(&restored)?.manifest_anchors(&restored)?,
        verified.anchors
    );
    assert_eq!(
        restored.ready_evidence().visible_sequence_digest,
        source.ready_evidence().visible_sequence_digest
    );
    Ok(())
}

fn drop_raw_block_segment_index_cf(path: &Path) -> TestResult {
    let opts = rust_rocksdb::Options::default();
    let cfs = rust_rocksdb::DB::list_cf(&opts, path)?;
    let descriptors: Vec<rust_rocksdb::ColumnFamilyDescriptor> = cfs
        .into_iter()
        .map(|name| {
            rust_rocksdb::ColumnFamilyDescriptor::new(name, rust_rocksdb::Options::default())
        })
        .collect();
    let db = rust_rocksdb::DB::open_cf_descriptors(&opts, path, descriptors)?;
    db.drop_cf("settled_raw_block_segment_index")?;
    drop(db);
    Ok(())
}

fn resign_bundle_manifest(bundle: &Path, publisher: &Ed25519KeyPair) -> TestResult {
    let old_manifest: EdgeSnapshotManifest =
        serde_json::from_slice(&fs::read(bundle.join(MANIFEST_FILE))?)?;
    fs::remove_file(bundle.join(MANIFEST_FILE))?;
    fs::remove_file(bundle.join(SIGNATURE_FILE))?;
    let mut files = Vec::new();
    for (relative, path) in inventory(bundle)? {
        let (bytes, sha256) = transfer(&path, None, None)?;
        files.push(SnapshotFile {
            path: relative,
            bytes,
            sha256,
        });
    }
    let resigned_manifest = EdgeSnapshotManifest {
        format: FORMAT.to_owned(),
        anchors: old_manifest.anchors,
        files,
    };
    let encoded = serde_json::to_vec(&resigned_manifest)?;
    fs::write(
        bundle.join(SIGNATURE_FILE),
        publisher.sign(&signature_message(&encoded)).as_ref(),
    )?;
    fs::write(bundle.join(MANIFEST_FILE), encoded)?;
    Ok(())
}

fn assert_legacy_primary_and_secondary_refuse(
    source_path: &Path,
    secondary_dir: &Path,
    activations: &NetworkUpgradeActivations,
    raw_retention: RawBlobRetention,
    reorg_policy: CanonicalReorgPolicy,
) -> TestResult {
    drop_raw_block_segment_index_cf(source_path)?;
    let expected_cfs = rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), source_path)?;
    assert!(
        !expected_cfs
            .iter()
            .any(|name| name == "settled_raw_block_segment_index")
    );
    assert!(
        RocksDbCanonicalStore::open_ready(
            source_path,
            activations,
            raw_retention,
            reorg_policy,
            RocksDbResourceBudget::for_local_tests(),
        )
        .is_err(),
        "primary open must refuse legacy v1 CF layout"
    );
    assert_eq!(
        rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), source_path)?,
        expected_cfs
    );
    assert!(
        open_snapshot_secondary(source_path, secondary_dir, activations, reorg_policy).is_err(),
        "secondary open must refuse legacy v1 CF layout"
    );
    assert_eq!(
        rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), source_path)?,
        expected_cfs
    );
    Ok(())
}

#[tokio::test]
async fn legacy_v1_store_missing_raw_block_segment_index_cf_is_refused_without_mutation()
-> TestResult {
    let root = tempfile::tempdir()?;
    let (fixture, mut source, _segments) = sealed_source()?;
    let source_path = fixture.canonical_primary_path().to_path_buf();
    let activations = super::super::test_network_upgrade_activations(Network::ZcashRegtest)?;
    let reorg_policy = source.reorg_policy();
    let raw_retention = source.raw_blob_retention();
    let light_client_proofs = source.light_client_proofs();

    let signing_key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| "key generation failed")?;
    let publisher =
        Ed25519KeyPair::from_pkcs8(signing_key.as_ref()).map_err(|_| "key parsing failed")?;
    let trusted_keys = [publisher.public_key().as_ref().try_into()?];
    let key_file = root.path().join("signer.der");
    fs::write(&key_file, signing_key.as_ref())?;
    let bundle = root.path().join("bundle");
    export_edge_snapshot(&mut source, &bundle, &key_file)?;
    drop(source);

    assert_legacy_primary_and_secondary_refuse(
        &source_path,
        &root.path().join("secondary"),
        &activations,
        raw_retention,
        reorg_policy,
    )?;

    let bundle_canonical = bundle.join(CANONICAL);
    drop_raw_block_segment_index_cf(&bundle_canonical)?;
    let bundle_cfs =
        rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), &bundle_canonical)?;
    resign_bundle_manifest(&bundle, &publisher)?;

    let target = root.path().join("restored-legacy");
    let config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: raw_retention,
        light_client_proofs,
        reorg_policy,
        required_first_available_height: BlockHeight::new(u32::MAX),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    };
    let staged_err = prepare_bootstrapped_store(
        EdgeSnapshotDestination::reserve(&target, false)?,
        EdgeSnapshotBootstrap {
            source: &bundle,
            trusted_keys: &trusted_keys,
            spot_check_blocks: DEFAULT_SPOT_CHECK_BLOCKS,
        },
        config,
        |_| async { Ok::<_, EdgeSnapshotError>(()) },
    )
    .await;
    assert!(
        staged_err.is_err(),
        "edge snapshot staged open must refuse legacy v1 CF layout"
    );
    assert!(
        !target.exists(),
        "refused edge snapshot must not publish destination"
    );
    assert_eq!(
        rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), &bundle_canonical)?,
        bundle_cfs
    );
    Ok(())
}
