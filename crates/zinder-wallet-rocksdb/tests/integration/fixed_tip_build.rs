use std::{
    fs,
    num::{NonZeroU16, NonZeroU32, NonZeroU64},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

#[cfg(unix)]
use std::os::unix::fs::symlink;

use tempfile::TempDir;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, SerializedBytesDigest,
    encode_canonical_block_replay,
};
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, ChainTipMetadata,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlock, CompactChainMetadata,
    ConsensusBranchId, LockTime, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
    PrivacyShape, TransactionBlobArtifact, TransactionComponentCounts, TransactionId,
    TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
    TransactionVersion, TransparentInputFact, TransparentLockHash, TransparentOutPoint,
    TransparentOutputFact, UnixTimestampMillis,
};
use zinder_store::{
    CANONICAL_STORE_IDENTITY, CANONICAL_STORE_SCHEMA_VERSION, CanonicalBaselinePublication,
    CanonicalBuildBlock, CanonicalEventFence, CanonicalEventHistoryRequest, CanonicalLiveAppend,
    CanonicalLiveReplacement, CanonicalReorgPolicy, CanonicalReplacementBlock,
    CanonicalReplaySliceSource, CanonicalSequenceCheckpoint, CanonicalStoreBuildPlan,
    CanonicalStoreError, CanonicalStoreReadyEvidence, RawBlobRetention, RocksDbCanonicalBuilder,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
#[cfg(unix)]
use zinder_testkit::process_crash;
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_CONTRACT_IDENTITY, REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
    REQUIRED_CANONICAL_REPLAY_CONTRACT, REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
    REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION, WALLET_PROJECTION_STORE_IDENTITY,
    WALLET_STORE_CONTROL_KEY, WalletAddressTransactionKey, WalletAddressUnspentOutputKey,
    WalletCanonicalSourceIdentity, WalletProjectionContractError, WalletProjectionFamilyRowCounts,
};
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletBuildOutcome, RocksDbWalletBuildReport,
    RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletFollowingStore,
    RocksDbWalletSecondary, RocksDbWalletStore, WalletProjectionReplaySource,
    WalletRecoveryAdmissionConfig, build_wallet_from_canonical,
    build_wallet_from_canonical_secondary,
};

#[test]
fn checkpointed_canonical_history_builds_wallet_from_its_authenticated_first_retained_block()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let checkpoint = CommitmentTreeCheckpoint::new(
        BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0xc1; 32])),
        1,
        CommitmentTreeFrontiers::default(),
    );
    let transaction_two = TransactionId::from_bytes([0x22; 32]);
    let transaction_three = TransactionId::from_bytes([0x33; 32]);
    let block_two_output = TransparentOutPoint::new(transaction_two, 0);
    let blocks = vec![
        block_facts(
            2,
            [0xc1; 32],
            [0xc2; 32],
            vec![transaction_facts(
                transaction_two,
                true,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::COINBASE_SENTINEL,
                )],
                vec![TransparentOutputFact::script(0, 7, SCRIPT_A)],
            )],
        ),
        block_facts(
            3,
            [0xc2; 32],
            [0xc3; 32],
            vec![transaction_facts(
                transaction_three,
                false,
                vec![TransparentInputFact::new(0, block_two_output)],
                vec![TransparentOutputFact::script(0, 5, SCRIPT_A)],
            )],
        ),
    ];
    let canonical_store =
        build_ready_checkpointed_canonical_store(&temporary, checkpoint, &blocks)?;
    let canonical_ready = canonical_store.ready_evidence();
    let expected_first = block_id(&blocks[0]);
    let expected_tip = block_id(&blocks[1]);
    assert_eq!(canonical_ready.first_retained_block, expected_first);
    assert_eq!(canonical_ready.visible_tip, expected_tip);
    assert_eq!(canonical_ready.visible_block_count, 2);

    let outcome = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet-checkpointed"),
        RocksDbWalletBuildOptions::for_local_tests(),
    )?;
    let wallet_ready = outcome.store.ready_evidence();
    let expected_source_digest = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
        canonical_ready.sequence_digest_version,
        canonical_ready.visible_block_count,
        canonical_ready.visible_sequence_digest,
    );

    assert_eq!(outcome.report.scanned_block_count, 2);
    assert_eq!(wallet_ready.source_position.tip, expected_tip);
    assert_eq!(wallet_ready.source_sequence_digest, expected_source_digest);
    assert_eq!(wallet_ready.source_position, outcome.report.source_position);
    assert_eq!(
        wallet_ready.source_sequence_digest,
        outcome.report.source_sequence_digest
    );
    assert_eq!(
        wallet_ready.projection_digest,
        outcome.report.projection_digest
    );
    assert_eq!(wallet_ready.row_counts, outcome.report.row_counts);
    Ok(())
}

#[test]
fn checkpointed_wallet_build_rejects_spends_whose_outputs_precede_the_retained_floor()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let checkpoint = CommitmentTreeCheckpoint::new(
        BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0xc1; 32])),
        1,
        CommitmentTreeFrontiers::default(),
    );
    let precheckpoint_output = TransparentOutPoint::new(TransactionId::from_bytes([0x11; 32]), 0);
    let block_two = block_facts(
        2,
        [0xc1; 32],
        [0xc2; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x22; 32]),
            false,
            vec![TransparentInputFact::new(0, precheckpoint_output)],
            Vec::new(),
        )],
    );
    let canonical_store =
        build_ready_checkpointed_canonical_store(&temporary, checkpoint, &[block_two])?;

    let result = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet-unresolved-prefix"),
        RocksDbWalletBuildOptions::for_local_tests(),
    );

    assert!(matches!(
        result,
        Err(RocksDbWalletError::Contract(
            WalletProjectionContractError::MissingTransparentPredecessor
        ))
    ));
    Ok(())
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the owner-checkpoint round trip keeps both stores and their shared advancement fence in one causal proof"
)]
fn owner_checkpoints_are_cold_admitted_and_remain_exact_after_sources_advance()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let activations = inactive_upgrade_activations()?;
    let mut canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let canonical_before = canonical_store.ready_evidence();
    let wallet_path = temporary.path().join("wallet-checkpoint-source");
    let wallet_outcome = build_wallet_from_canonical(
        &canonical_store,
        &wallet_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let wallet_before = wallet_outcome.store.ready_evidence().clone();
    let wallet_source_before = wallet_outcome.report.canonical_source_identity();
    drop(wallet_outcome.store);
    let mut wallet_store = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    let canonical_existing_target = temporary.path().join("canonical-existing-target");
    fs::create_dir(&canonical_existing_target)?;
    let canonical_sentinel = canonical_existing_target.join("sentinel");
    fs::write(&canonical_sentinel, b"canonical-target-must-remain")?;
    assert!(matches!(
        canonical_store.create_owner_checkpoint(
            &canonical_existing_target,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(CanonicalStoreError::CheckpointTargetExists { ref path })
            if path == &canonical_existing_target
    ));
    assert_eq!(
        fs::read(&canonical_sentinel)?,
        b"canonical-target-must-remain"
    );
    assert_eq!(fs::read_dir(&canonical_existing_target)?.count(), 1);

    let wallet_existing_target = temporary.path().join("wallet-existing-target");
    fs::create_dir(&wallet_existing_target)?;
    let wallet_sentinel = wallet_existing_target.join("sentinel");
    fs::write(&wallet_sentinel, b"wallet-target-must-remain")?;
    assert!(matches!(
        wallet_store.create_owner_checkpoint(
            &wallet_existing_target,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::CheckpointTargetExists { ref path })
            if path == &wallet_existing_target
    ));
    assert_eq!(fs::read(&wallet_sentinel)?, b"wallet-target-must-remain");
    assert_eq!(fs::read_dir(&wallet_existing_target)?.count(), 1);

    let canonical_checkpoint_path = temporary.path().join("canonical-checkpoint");
    let canonical_checkpoint = canonical_store.create_owner_checkpoint(
        &canonical_checkpoint_path,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        canonical_checkpoint.store_identity,
        CANONICAL_STORE_IDENTITY
    );
    assert_eq!(
        canonical_checkpoint.schema_version,
        CANONICAL_STORE_SCHEMA_VERSION
    );
    assert_eq!(canonical_checkpoint.ready_evidence, canonical_before);
    assert_eq!(
        canonical_checkpoint.build_plan,
        *canonical_store.build_plan()
    );

    let wallet_checkpoint_path = temporary.path().join("wallet-checkpoint");
    let wallet_checkpoint = wallet_store.create_owner_checkpoint(
        &wallet_checkpoint_path,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        wallet_checkpoint.store_identity,
        WALLET_PROJECTION_STORE_IDENTITY
    );
    assert_eq!(
        wallet_checkpoint.schema_version,
        RocksDbWalletStore::schema_support().schema().get()
    );
    assert_eq!(wallet_checkpoint.network, Network::ZcashRegtest);
    assert_eq!(wallet_checkpoint.ready_evidence, wallet_before);

    let initial_fence = canonical_store.event_fence();
    let appended = block_facts(
        4,
        [0xc3; 32],
        [0xc4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x40; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 1, SCRIPT_A)],
        )],
    );
    let (canonical_store, append_fence) = canonical_store.commit_live_append(
        CanonicalLiveAppend::new(
            initial_fence,
            canonical_build_block(appended, true)?,
            Vec::new(),
            initial_fence.visible_tip(),
            UnixTimestampMillis::new(1_750_000_000_100),
        ),
        &activations,
    )?;
    assert_ne!(canonical_store.ready_evidence(), canonical_before);

    let secondary =
        open_incremental_secondary(&temporary, "canonical-secondary-checkpoint", &activations)?;
    apply_current_retained_event(
        &mut wallet_store,
        &secondary,
        wallet_source_before,
        append_fence,
    )?;
    assert_ne!(wallet_store.ready_evidence(), &wallet_before);

    let cold_canonical_checkpoint = RocksDbCanonicalStore::open_ready(
        &canonical_checkpoint_path,
        &activations,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(100)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        cold_canonical_checkpoint.ready_evidence(),
        canonical_checkpoint.ready_evidence
    );
    assert_eq!(
        cold_canonical_checkpoint.build_plan(),
        &canonical_checkpoint.build_plan
    );
    let cold_wallet_checkpoint = RocksDbWalletStore::open_ready_for_following(
        &wallet_checkpoint_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        cold_wallet_checkpoint.ready_evidence(),
        &wallet_checkpoint.ready_evidence
    );
    assert_eq!(
        WalletCanonicalSourceIdentity::from_ready_evidence(cold_wallet_checkpoint.ready_evidence()),
        wallet_source_before
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn owner_checkpoints_refuse_and_preserve_broken_symlink_targets()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let mut canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let wallet_path = temporary.path().join("wallet-checkpoint-source");
    let wallet_outcome = build_wallet_from_canonical(
        &canonical_store,
        &wallet_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    drop(wallet_outcome.store);
    let mut wallet_store = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    let canonical_missing_target = temporary.path().join("canonical-missing-checkpoint");
    let canonical_checkpoint_target = temporary.path().join("canonical-checkpoint-link");
    symlink(&canonical_missing_target, &canonical_checkpoint_target)?;
    assert!(matches!(
        canonical_store.create_owner_checkpoint(
            &canonical_checkpoint_target,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(CanonicalStoreError::CheckpointTargetExists { ref path })
            if path == &canonical_checkpoint_target
    ));
    assert_eq!(
        fs::read_link(&canonical_checkpoint_target)?,
        canonical_missing_target
    );
    assert!(
        fs::symlink_metadata(&canonical_checkpoint_target)?
            .file_type()
            .is_symlink()
    );
    assert!(!canonical_missing_target.exists());

    let wallet_missing_target = temporary.path().join("wallet-missing-checkpoint");
    let wallet_checkpoint_target = temporary.path().join("wallet-checkpoint-link");
    symlink(&wallet_missing_target, &wallet_checkpoint_target)?;
    assert!(matches!(
        wallet_store.create_owner_checkpoint(
            &wallet_checkpoint_target,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::CheckpointTargetExists { ref path })
            if path == &wallet_checkpoint_target
    ));
    assert_eq!(
        fs::read_link(&wallet_checkpoint_target)?,
        wallet_missing_target
    );
    assert!(
        fs::symlink_metadata(&wallet_checkpoint_target)?
            .file_type()
            .is_symlink()
    );
    assert!(!wallet_missing_target.exists());
    Ok(())
}

#[test]
fn owner_checkpoint_cold_admission_refuses_a_replaced_same_plan_checkpoint()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;

    let source_path = temporary.path().join("wallet-checkpoint-source");
    let source_outcome = build_wallet_from_canonical(
        &canonical_store,
        &source_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let source_ready = source_outcome.store.ready_evidence().clone();
    drop(source_outcome.store);
    let mut source = RocksDbWalletStore::open_ready_for_following(
        &source_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    let replacement_path = temporary.path().join("wallet-checkpoint-replacement");
    let replacement_outcome = build_wallet_from_canonical(
        &canonical_store,
        &replacement_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let replacement_ready = replacement_outcome.store.ready_evidence().clone();
    assert_eq!(replacement_ready, source_ready);
    drop(replacement_outcome.store);
    let mut replacement = RocksDbWalletStore::open_ready_for_following(
        &replacement_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    let candidate = temporary.path().join("candidate");
    fs::create_dir(&candidate)?;
    let target = candidate.join("wallet.rocksdb");
    let admission = source.create_owner_checkpoint_physical(&target)?;
    let replacement_target = temporary.path().join("replacement-checkpoint");
    let _replacement_admission =
        replacement.create_owner_checkpoint_physical(&replacement_target)?;
    fs::remove_dir_all(&target)?;
    fs::rename(&replacement_target, &target)?;

    let error = RocksDbWalletFollowingStore::cold_admit_owner_checkpoint(
        &target,
        &admission,
        RocksDbResourceBudget::for_local_tests(),
    )
    .err()
    .ok_or("replaced wallet checkpoint unexpectedly passed cold admission")?;
    assert!(matches!(
        error,
        RocksDbWalletError::AdmissionChanged {
            reason: "checkpoint database identity differs from the physical owner checkpoint"
        }
    ));
    let preserved = RocksDbWalletStore::open_ready_for_following(
        &target,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(preserved.ready_evidence(), &replacement_ready);
    Ok(())
}

#[test]
fn build_removes_siblings_a_crash_left_before_the_wallet_path_existed()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let abandoned = [
        temporary.path().join("wallet.projection-load-staging"),
        temporary.path().join("wallet.initializing"),
    ];
    for path in &abandoned {
        std::fs::create_dir(path)?;
        std::fs::write(path.join("partial"), [0_u8])?;
    }

    let outcome = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet"),
        RocksDbWalletBuildOptions::for_local_tests(),
    )?;

    assert_store(&outcome, &fixture)?;
    for path in &abandoned {
        assert!(!path.exists(), "{} survived the build", path.display());
    }
    Ok(())
}

#[test]
fn fixed_tip_build_matches_exact_version_one_wallet_contract()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    assert_eq!(
        canonical_store.ready_evidence().schema_version,
        zinder_store::CANONICAL_STORE_SCHEMA_VERSION
    );
    assert_eq!(
        canonical_store.ready_evidence().replay_contract(),
        REQUIRED_CANONICAL_REPLAY_CONTRACT
    );

    let outcome = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet"),
        RocksDbWalletBuildOptions {
            max_secondary_sort_memory_bytes_per_sorter: 128,
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;

    assert!(
        !temporary
            .path()
            .join("wallet.projection-load-staging")
            .exists()
    );
    assert_report(&outcome);
    assert_store(&outcome, &fixture)?;
    let expected_source = outcome.report.canonical_source_identity();
    drop(outcome.store);
    let reopened = RocksDbWalletStore::open_ready(
        temporary.path().join("wallet"),
        Network::ZcashRegtest,
        expected_source,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        reopened.ready_evidence().source_sequence_digest,
        expected_source.source_sequence_digest()
    );
    Ok(())
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn bulk_built_hash_keyed_families_carry_partitioned_filters_and_the_rest_do_not()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let activations = inactive_upgrade_activations()?;
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    // The settled prefix supplies the SST rows. The tail writes its undo
    // through the normal live write path.
    let initial_fence = canonical_store.event_fence();
    let unsettled_block = block_facts(
        4,
        [0xc3; 32],
        [0xc4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x70; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 4, SCRIPT_A)],
        )],
    );
    let (_canonical_store, _) = canonical_store.commit_live_append(
        CanonicalLiveAppend::new(
            initial_fence,
            canonical_build_block(unsettled_block, true)?,
            Vec::new(),
            initial_fence.visible_tip(),
            UnixTimestampMillis::new(1_750_000_000_010),
        ),
        &activations,
    )?;
    let secondary = open_incremental_secondary(&temporary, "canonical-secondary", &activations)?;
    let wallet_path = temporary.path().join("wallet");
    let outcome = build_wallet_from_canonical(
        &secondary,
        &wallet_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    assert_eq!(outcome.report.row_counts.reorg_undo_count, 1);
    drop(outcome.store);

    let families = rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), &wallet_path)?;
    let wallet = rust_rocksdb::DB::open_cf_for_read_only(
        &rust_rocksdb::Options::default(),
        &wallet_path,
        &families,
        false,
    )?;
    for (name, filtered, has_prefix_filter) in [
        ("transparent_unspent_output", true, false),
        ("transparent_unspent_output_by_address", true, true),
        ("transparent_spent_output", true, false),
        ("transparent_address_transaction", true, true),
        ("transparent_address_balance", false, false),
        ("block_hash_by_height", false, false),
    ] {
        let property = |field| aggregated_table_property(&wallet, name, field);
        let entries = property("# entries")?;
        assert!(entries > Some(0), "{name} has no SST rows");
        if filtered {
            assert!(property("filter block size")? > Some(0), "{name}");
            if has_prefix_filter {
                assert!(
                    property("# entries for filter")? > entries,
                    "{name} should record both whole-key and prefix filter entries"
                );
            } else {
                assert_eq!(property("# entries for filter")?, entries, "{name}");
            }
            assert!(property("# index partitions")? > Some(0), "{name}");
        } else {
            assert_eq!(property("filter block size")?, Some(0), "{name}");
            assert_eq!(property("# entries for filter")?, Some(0), "{name}");
            assert_eq!(property("# index partitions")?, None, "{name}");
        }
    }
    Ok(())
}

#[test]
fn a_prefix_filtered_wallet_answers_address_reads_exactly_and_skips_files_without_the_address()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let wallet_path = temporary.path().join("wallet");
    let outcome = build_wallet_from_canonical(
        &canonical_store,
        &wallet_path,
        RocksDbWalletBuildOptions {
            max_secondary_sort_memory_bytes_per_sorter: 128,
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;

    // The build's cold validation scans across addresses and the reads below
    // stay inside one; both answer as the unfiltered contract test expects.
    assert_store(&outcome, &fixture)?;
    // The public page reads for an address the files do not hold are
    // answered by the prefix filters, without reading a data block.
    let absent = address_between(fixture.address_a, fixture.address_b);
    let before = page_read_tickers(&outcome.store);
    assert_eq!(
        collect_address_unspent_outputs(&outcome.store, absent, NonZeroU16::MIN)?.len(),
        0
    );
    assert_eq!(
        collect_address_transaction_history(&outcome.store, absent, NonZeroU16::MIN)?.len(),
        0
    );
    let after = page_read_tickers(&outcome.store);
    assert!(
        after.filtered >= before.filtered + 2,
        "both page reads must skip files by prefix: {before:?} -> {after:?}"
    );
    assert_eq!(
        after.data_blocks, before.data_blocks,
        "no data block may be read"
    );
    drop(outcome.store);

    assert!(address_seek_checks_prefix_filters(
        &wallet_path,
        fixture.address_a
    )?);
    Ok(())
}

/// Seek-filter skips and data-block reads a wallet store has counted.
#[derive(Debug)]
struct PageReadTickers {
    filtered: u64,
    data_blocks: u64,
}

fn page_read_tickers(store: &RocksDbWalletStore) -> PageReadTickers {
    use rust_rocksdb::statistics::Ticker;
    PageReadTickers {
        filtered: store.rocksdb_ticker_count(Ticker::LastLevelSeekFiltered)
            + store.rocksdb_ticker_count(Ticker::NonLastLevelSeekFiltered),
        data_blocks: store.rocksdb_ticker_count(Ticker::BlockCacheDataHit)
            + store.rocksdb_ticker_count(Ticker::BlockCacheDataMiss),
    }
}

/// An address that sorts just after the smaller of `first` and `second`
/// and is neither.
fn address_between(first: TransparentLockHash, second: TransparentLockHash) -> TransparentLockHash {
    let mut bytes = first.as_bytes().min(second.as_bytes());
    bytes[31] = bytes[31].wrapping_add(1);
    TransparentLockHash::from_bytes(bytes)
}

/// Reports whether seeking `address` in the wallet consulted a prefix filter.
///
/// The seek reads the unspent-by-address family of the wallet at
/// `wallet_path` for `address`, which it holds. `RocksDB` consults a file's
/// prefix filter only in files built with the same prefix extractor.
fn address_seek_checks_prefix_filters(
    wallet_path: &std::path::Path,
    address: TransparentLockHash,
) -> Result<bool, Box<dyn std::error::Error>> {
    let mut options = rust_rocksdb::Options::default();
    options.enable_statistics();
    let families = rust_rocksdb::DB::list_cf(&options, wallet_path)?;
    let cache = rust_rocksdb::Cache::new_lru_cache(8 * 1024 * 1024);
    let descriptors = families.iter().map(|name| {
        let mut family_options = rust_rocksdb::Options::default();
        family_options.set_block_based_table_factory(
            &zinder_store::build_point_lookup_block_based_table_factory(&cache),
        );
        if name.starts_with("transparent_unspent_output_by_address")
            || name.starts_with("transparent_address_transaction")
        {
            family_options
                .set_prefix_extractor(rust_rocksdb::SliceTransform::create_fixed_prefix(32));
        }
        rust_rocksdb::ColumnFamilyDescriptor::new(name, family_options)
    });
    let wallet =
        rust_rocksdb::DB::open_cf_descriptors_read_only(&options, wallet_path, descriptors, false)?;
    let family = wallet
        .cf_handle("transparent_unspent_output_by_address")
        .ok_or("the address family is absent")?;
    let mut read_options = rust_rocksdb::ReadOptions::default();
    read_options.set_prefix_same_as_start(true);
    let seek_key = WalletAddressUnspentOutputKey::first_at_or_after(address, BlockHeight::new(0));
    let mut iterator = wallet.raw_iterator_cf_opt(&family, read_options);
    iterator.seek(seek_key.as_bytes());
    assert!(
        iterator
            .key()
            .is_some_and(|key| key.starts_with(&address.as_bytes()))
    );
    iterator.status()?;
    // An iterator seek counts each consulted file filter as a match or a
    // skip, per level kind.
    let consulted = [
        rust_rocksdb::statistics::Ticker::LastLevelSeekFiltered,
        rust_rocksdb::statistics::Ticker::LastLevelSeekFilterMatch,
        rust_rocksdb::statistics::Ticker::NonLastLevelSeekFiltered,
        rust_rocksdb::statistics::Ticker::NonLastLevelSeekFilterMatch,
    ]
    .into_iter()
    .map(|ticker| options.get_ticker_count(ticker))
    .sum::<u64>();
    Ok(consulted > 0)
}

fn compact_address_families_without_prefix_filters(
    wallet_path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let options = rust_rocksdb::Options::default();
    let families = rust_rocksdb::DB::list_cf(&options, wallet_path)?;
    let cache = rust_rocksdb::Cache::new_lru_cache(8 * 1024 * 1024);
    let descriptors = families.iter().map(|name| {
        let mut family_options = rust_rocksdb::Options::default();
        if name.starts_with("transparent_unspent_output_by_address")
            || name.starts_with("transparent_address_transaction")
        {
            family_options.set_block_based_table_factory(
                &zinder_store::build_point_lookup_block_based_table_factory(&cache),
            );
        }
        rust_rocksdb::ColumnFamilyDescriptor::new(name, family_options)
    });
    let db = rust_rocksdb::DB::open_cf_descriptors(&options, wallet_path, descriptors)?;
    for name in &families {
        if name.starts_with("transparent_unspent_output_by_address")
            || name.starts_with("transparent_address_transaction")
        {
            let family = db.cf_handle(name).ok_or("wallet column family is absent")?;
            let mut compact_options = rust_rocksdb::CompactOptions::default();
            compact_options
                .set_bottommost_level_compaction(rust_rocksdb::BottommostLevelCompaction::Force);
            db.compact_range_cf_opt::<&[u8], &[u8]>(&family, None, None, &compact_options);
        }
    }
    Ok(())
}

#[test]
fn a_wallet_built_without_prefix_filters_answers_the_same_once_reopened()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let wallet_path = temporary.path().join("wallet");
    let outcome = build_wallet_from_canonical(
        &canonical_store,
        &wallet_path,
        RocksDbWalletBuildOptions {
            max_secondary_sort_memory_bytes_per_sorter: 128,
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let expected_source = outcome.report.canonical_source_identity();
    let expected_outputs =
        collect_address_unspent_outputs(&outcome.store, fixture.address_a, NonZeroU16::MIN)?;
    let expected_history =
        collect_address_transaction_history(&outcome.store, fixture.address_a, NonZeroU16::MIN)?;
    drop(outcome.store);

    // Rewrite the address-index SSTs without prefix filters to match a store
    // built before prefix filters were enabled by default.
    compact_address_families_without_prefix_filters(&wallet_path)?;
    assert!(!address_seek_checks_prefix_filters(
        &wallet_path,
        fixture.address_a
    )?);

    let reopened = RocksDbWalletStore::open_ready(
        &wallet_path,
        Network::ZcashRegtest,
        expected_source,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    assert_eq!(
        collect_address_unspent_outputs(&reopened, fixture.address_a, NonZeroU16::MIN)?,
        expected_outputs
    );
    assert_eq!(
        collect_address_transaction_history(&reopened, fixture.address_a, NonZeroU16::MIN)?
            .iter()
            .map(|transaction| transaction.key)
            .collect::<Vec<_>>(),
        expected_history
            .iter()
            .map(|transaction| transaction.key)
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Reads one numeric field of the family's `rocksdb.aggregated-table-properties`.
///
/// The aggregate sums the family's live SST files and never carries a filter
/// policy name, and `# index partitions` appears only when nonzero.
fn aggregated_table_property(
    wallet: &rust_rocksdb::DB,
    family_name: &str,
    field: &str,
) -> Result<Option<u64>, Box<dyn std::error::Error>> {
    let family = wallet
        .cf_handle(family_name)
        .ok_or("wallet column family is absent")?;
    let properties = wallet
        .property_value_cf(&family, "rocksdb.aggregated-table-properties")?
        .ok_or("aggregated table properties are unavailable")?;
    for entry in properties.split("; ") {
        if let Some((name, number)) = entry.split_once('=')
            && name.trim() == field
        {
            return Ok(Some(number.trim().parse()?));
        }
    }
    Ok(None)
}

#[test]
fn built_wallet_passes_independent_semantic_rederivation_after_digest_readback()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let wallet_path = temporary.path().join("wallet");
    let outcome = build_wallet_from_canonical(
        &canonical_store,
        &wallet_path,
        RocksDbWalletBuildOptions {
            max_secondary_sort_memory_bytes_per_sorter: 128,
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let built_evidence = outcome.store.ready_evidence().clone();
    drop(outcome.store);

    let mut owner = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let checkpoint_path = temporary.path().join("wallet-checkpoint");
    owner.create_owner_checkpoint(&checkpoint_path, RocksDbResourceBudget::for_local_tests())?;
    drop(owner);

    let admitted = RocksDbWalletFollowingStore::cold_admit_recovery_checkpoint(
        &checkpoint_path,
        Network::ZcashRegtest,
        WalletRecoveryAdmissionConfig {
            resource_budget: RocksDbResourceBudget::for_local_tests(),
            staging_path: temporary.path(),
            max_sort_memory_bytes_per_sorter: 128,
            max_temporary_file_bytes_per_sorter: 256 * 1024 * 1024,
            max_accounted_reorg_undo_bytes: 16 * 1024 * 1024,
        },
    )?;
    assert_eq!(admitted.ready_evidence, built_evidence);
    Ok(())
}

/// Each sorter's peak temporary-run bytes cover at least the final runs it
/// left for its reader, and the build records them once as gauges.
#[test]
fn build_reports_and_records_each_sorters_peak_temporary_file_bytes()
-> Result<(), Box<dyn std::error::Error>> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let rendered_metrics = recorder.handle();
    let _recorder_guard = metrics::set_default_local_recorder(&recorder);
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let outcome = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet"),
        RocksDbWalletBuildOptions {
            max_secondary_sort_memory_bytes_per_sorter: 128,
            supported_reorg_depth: 2,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    let report = &outcome.report;

    let rendered = rendered_metrics.render();
    let mut sorter_total = 0_u64;
    for (sorter, evidence) in [
        ("outpoint", report.outpoint_sort),
        ("address_index", report.address_index_sort),
        ("address_transaction", report.address_transaction_sort),
    ] {
        assert!(evidence.final_run_file_bytes > 0, "{sorter} wrote no runs");
        assert!(
            evidence.peak_temporary_file_bytes >= evidence.final_run_file_bytes,
            "{sorter} peak {evidence:?} is below its final runs",
        );
        let gauge = format!(
            "zinder_wallet_projection_build_peak_temporary_file_bytes{{sorter=\"{sorter}\"}} {}",
            evidence.peak_temporary_file_bytes
        );
        assert!(
            rendered.lines().any(|line| line == gauge),
            "missing `{gauge}` in:\n{rendered}"
        );
        sorter_total = sorter_total
            .checked_add(evidence.peak_temporary_file_bytes)
            .ok_or("peak sum overflow")?;
    }
    assert_eq!(report.peak_temporary_file_bytes(), sorter_total);
    Ok(())
}

#[test]
fn closed_canonical_primary_secondary_build_matches_primary_oracle()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let options = RocksDbWalletBuildOptions {
        max_secondary_sort_memory_bytes_per_sorter: 128,
        supported_reorg_depth: 2,
        ..RocksDbWalletBuildOptions::for_local_tests()
    };
    let primary_outcome = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet-primary"),
        options,
    )?;
    let primary_report = primary_outcome.report.clone();
    drop(primary_outcome.store);
    drop(canonical_store);

    let mut secondary = RocksDbCanonicalSecondary::open_ready(
        temporary.path().join("canonical"),
        temporary.path().join("canonical-secondary"),
        &inactive_upgrade_activations()?,
        zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(100)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let secondary_outcome = build_wallet_from_canonical_secondary(
        &mut secondary,
        temporary.path().join("wallet-secondary"),
        options,
        || false,
    )?;

    assert_eq!(
        secondary_outcome.report.source_position,
        primary_report.source_position
    );
    assert_eq!(
        secondary_outcome.report.source_sequence_digest,
        primary_report.source_sequence_digest
    );
    assert_eq!(
        secondary_outcome.report.projection_digest,
        primary_report.projection_digest
    );
    assert_eq!(
        secondary_outcome.report.row_counts,
        primary_report.row_counts
    );
    assert_eq!(
        secondary_outcome.report.utxo_summary,
        primary_report.utxo_summary
    );
    assert_store(&secondary_outcome, &fixture)?;
    Ok(())
}

#[test]
fn cold_build_applies_blocks_committed_after_the_settled_scan_starts()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical = build_ready_canonical_store(&temporary, &fixture)?;
    let activations = inactive_upgrade_activations()?;
    let mut secondary =
        open_incremental_secondary(&temporary, "canonical-secondary-during-build", &activations)?;
    let initial_fence = canonical.event_fence();
    let appended = canonical_build_block(block_facts(4, [0xc3; 32], [0xc4; 32], Vec::new()), true)?;
    let pending = parking_lot::Mutex::new(Some((canonical, appended)));
    let committed = parking_lot::Mutex::new(None);
    let wallet = temporary.path().join("wallet");
    let outcome = build_wallet_from_canonical_secondary(
        &mut secondary,
        &wallet,
        RocksDbWalletBuildOptions::for_local_tests(),
        || {
            if wallet.exists()
                && let Some((writer, block)) = pending.lock().take()
            {
                *committed.lock() = Some(writer.commit_live_append(
                    CanonicalLiveAppend::new(
                        initial_fence,
                        block,
                        Vec::new(),
                        initial_fence.visible_tip(),
                        UnixTimestampMillis::new(1_750_000_000_001),
                    ),
                    &activations,
                ));
            }
            false
        },
    )?;
    let (_writer, visible_fence) = committed
        .into_inner()
        .ok_or("the chain did not advance during the build")??;
    assert_eq!(outcome.report.scanned_block_count, 3);
    assert_eq!(
        outcome.report.source_position.tip,
        visible_fence.visible_tip()
    );
    assert_eq!(
        outcome.report.source_sequence_digest,
        visible_fence.sequence_digest()
    );
    assert_eq!(outcome.report.row_counts.reorg_undo_count, 1);
    assert_eq!(outcome.store.find_reorg_undo(BlockHeight::new(3))?, None);
    assert_eq!(
        outcome
            .store
            .find_reorg_undo(BlockHeight::new(4))?
            .map(|undo| undo.block),
        Some(visible_fence.visible_tip())
    );
    Ok(())
}

#[test]
fn cancelled_cold_build_can_be_restarted() -> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical = build_ready_canonical_store(&temporary, &fixture)?;
    let mut secondary = open_incremental_secondary(
        &temporary,
        "canonical-secondary-cancelled",
        &inactive_upgrade_activations()?,
    )?;
    let wallet = temporary.path().join("wallet");
    let checks = std::sync::atomic::AtomicU32::new(0);
    let options = RocksDbWalletBuildOptions::for_local_tests();
    assert!(matches!(
        build_wallet_from_canonical_secondary(&mut secondary, &wallet, options, || checks
            .fetch_add(1, Ordering::Relaxed)
            == 1),
        Err(RocksDbWalletError::ProjectionBuildCancelled)
    ));
    assert!(!RocksDbWalletSecondary::primary_is_ready(
        &wallet,
        Network::ZcashRegtest
    )?);
    RocksDbWalletBuildStore::open(&wallet, Network::ZcashRegtest, options.resource_budget)?
        .discard_unpublished()?;
    let rebuilt = build_wallet_from_canonical(&canonical, wallet, options)?;
    assert_store(&rebuilt, &fixture)
}

#[cfg(unix)]
/// Script of every output the first fixture address receives. A lock hash is
/// a function of the script, so each address has exactly one script.
const SCRIPT_A: [u8; 1] = [0xa1];

/// Script of every output the second fixture address receives.
const SCRIPT_B: [u8; 1] = [0xb2];

const COLD_BUILD_CRASH_POINT: &str = "wallet_cold_build.before_live_tail";

#[cfg(unix)]
#[test]
fn cold_build_crash_child() -> Result<(), Box<dyn std::error::Error>> {
    let Some(child) = process_crash::crash_child() else {
        return Ok(());
    };
    let root = child.store_path();
    let mut canonical = open_incremental_secondary(
        root,
        "canonical-crash-secondary",
        &inactive_upgrade_activations()?,
    )?;
    let wallet = root.join("wallet");
    let staging = root.join("wallet.projection-load-staging");
    build_wallet_from_canonical_secondary(
        &mut canonical,
        &wallet,
        RocksDbWalletBuildOptions::for_local_tests(),
        || {
            if wallet.is_dir() && !staging.exists() {
                process_crash::crash_point(COLD_BUILD_CRASH_POINT);
            }
            false
        },
    )?;
    Err("cold build returned before reaching the crash point".into())
}

#[cfg(unix)]
#[test]
fn interrupted_cold_build_can_be_restarted_across_process_abort()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    drop(build_ready_canonical_store(&temporary, &fixture)?);
    let canonical_path = temporary.path().join("canonical");
    let canonical_before = directory_bytes(&canonical_path)?;
    process_crash::run_crash_child(
        "integration::fixed_tip_build::cold_build_crash_child",
        temporary.path(),
        COLD_BUILD_CRASH_POINT,
    )?;

    let wallet = temporary.path().join("wallet");
    assert!(wallet.is_dir());
    assert!(!RocksDbWalletSecondary::primary_is_ready(
        &wallet,
        Network::ZcashRegtest
    )?);
    let options = RocksDbWalletBuildOptions::for_local_tests();
    RocksDbWalletBuildStore::open(&wallet, Network::ZcashRegtest, options.resource_budget)?
        .discard_unpublished()?;
    assert!(!wallet.exists());
    // The aborted wallet build and its discard leave every canonical file
    // byte-identical, so a projection-only failure costs no canonical work.
    assert_eq!(directory_bytes(&canonical_path)?, canonical_before);
    let mut canonical = open_incremental_secondary(
        &temporary,
        "canonical-crash-secondary",
        &inactive_upgrade_activations()?,
    )?;
    let rebuilt =
        build_wallet_from_canonical_secondary(&mut canonical, &wallet, options, || false)?;
    assert_store(&rebuilt, &fixture)
}

#[test]
fn an_over_limit_hashing_worker_count_is_refused_before_building_state_exists()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let wallet_path = temporary.path().join("wallet-over-limit-workers");
    let options = RocksDbWalletBuildOptions {
        accumulator_hashing_workers: std::num::NonZeroU32::new(65)
            .ok_or("the test worker count must be nonzero")?,
        ..RocksDbWalletBuildOptions::for_local_tests()
    };

    assert!(matches!(
        build_wallet_from_canonical(&canonical_store, &wallet_path, options),
        Err(RocksDbWalletError::AccumulatorHashingWorkersOutOfRange {
            workers: 65,
            maximum: 64,
        })
    ));
    assert!(!wallet_path.exists());
    Ok(())
}

/// A replay source that reports a canonical store whose schema version differs
/// from the wallet projection contract while every other fence field matches,
/// and records whether a replay was requested.
struct SchemaVersionMismatchReplaySource<'a> {
    canonical_store: &'a RocksDbCanonicalStore,
    ready: CanonicalStoreReadyEvidence,
    scan_invocations: &'a AtomicU64,
}

impl WalletProjectionReplaySource for SchemaVersionMismatchReplaySource<'_> {
    fn wallet_projection_network(&self) -> Network {
        self.canonical_store.network()
    }

    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.ready
    }

    fn wallet_projection_slice_source(&self) -> CanonicalReplaySliceSource<'_> {
        self.scan_invocations.fetch_add(1, Ordering::Relaxed);
        self.canonical_store.canonical_replay_slice_source()
    }

    fn wallet_projection_settled_prefix(
        &self,
        _height: BlockHeight,
    ) -> Result<zinder_store::CanonicalSequenceCheckpoint, CanonicalStoreError> {
        self.scan_invocations.fetch_add(1, Ordering::Relaxed);
        Err(CanonicalStoreError::ReplayCancelled)
    }
}

fn schema_version_mismatch_source<'a>(
    canonical_store: &'a RocksDbCanonicalStore,
    scan_invocations: &'a AtomicU64,
) -> SchemaVersionMismatchReplaySource<'a> {
    let mut ready = canonical_store.ready_evidence();
    ready.schema_version = zinder_store::CANONICAL_STORE_SCHEMA_VERSION.saturating_add(1);
    SchemaVersionMismatchReplaySource {
        canonical_store,
        ready,
        scan_invocations,
    }
}

#[test]
fn canonical_ready_evidence_records_the_versions_the_wallet_store_requires()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let canonical_store = build_ready_canonical_store(&temporary, &wallet_baseline_fixture())?;
    let ready = canonical_store.ready_evidence();

    assert_eq!(
        ready.schema_version,
        zinder_store::CANONICAL_STORE_SCHEMA_VERSION
    );
    assert_eq!(ready.replay_contract(), REQUIRED_CANONICAL_REPLAY_CONTRACT);
    assert_eq!(
        ready.replay_format_version.value(),
        REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION
    );
    assert_eq!(
        ready.block_digest_version.value(),
        REQUIRED_CANONICAL_FACTS_DIGEST_VERSION
    );
    assert_eq!(
        ready.sequence_digest_version.value(),
        REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION
    );
    Ok(())
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn a_wallet_store_recording_another_canonical_facts_digest_is_refused()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let canonical_store = build_ready_canonical_store(&temporary, &wallet_baseline_fixture())?;
    let wallet_path = temporary.path().join("wallet");
    let outcome = build_wallet_from_canonical(
        &canonical_store,
        &wallet_path,
        RocksDbWalletBuildOptions::for_local_tests(),
    )?;
    let expected_source = outcome.report.canonical_source_identity();
    drop(outcome.store);

    // Record an unsupported facts digest version to prove admission refuses it.
    let unsupported_facts_digest = REQUIRED_CANONICAL_FACTS_DIGEST_VERSION + 1;
    {
        let families = rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), &wallet_path)?;
        let wallet =
            rust_rocksdb::DB::open_cf(&rust_rocksdb::Options::default(), &wallet_path, families)?;
        let mut control = wallet
            .get(WALLET_STORE_CONTROL_KEY)?
            .ok_or("missing wallet store control")?;
        let facts_digest_offset = WALLET_PROJECTION_STORE_IDENTITY.len()
            + 2
            + 2
            + 4
            + 2
            + REQUIRED_CANONICAL_CONTRACT_IDENTITY.len()
            + 4;
        let facts_digest = control
            .get_mut(facts_digest_offset..facts_digest_offset + 2)
            .ok_or("short wallet store control")?;
        assert_eq!(
            facts_digest,
            REQUIRED_CANONICAL_FACTS_DIGEST_VERSION.to_be_bytes()
        );
        facts_digest.copy_from_slice(&unsupported_facts_digest.to_be_bytes());
        wallet.put(WALLET_STORE_CONTROL_KEY, control)?;
    }

    let canonical_facts_digest = canonical_store
        .ready_evidence()
        .block_digest_version
        .value();
    assert!(matches!(
        RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            expected_source,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::Contract(
            WalletProjectionContractError::CanonicalContractMismatch {
                contract: "facts digest",
                recorded,
                canonical,
            }
        )) if recorded == u64::from(unsupported_facts_digest) && canonical == u64::from(canonical_facts_digest)
    ));
    Ok(())
}

#[test]
fn canonical_schema_mismatch_is_rejected_at_build_startup_before_scanning_or_creating_paths()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let scan_invocations = AtomicU64::new(0);
    let source = schema_version_mismatch_source(&canonical_store, &scan_invocations);
    let wallet_path = temporary.path().join("wallet-schema-mismatch");
    let staging_path = temporary
        .path()
        .join("wallet-schema-mismatch.projection-load-staging");
    let initialization_path = temporary.path().join("wallet-schema-mismatch.initializing");

    assert!(matches!(
        build_wallet_from_canonical(
            &source,
            &wallet_path,
            RocksDbWalletBuildOptions::for_local_tests(),
        ),
        Err(RocksDbWalletError::CanonicalSourceFenceMismatch { .. })
    ));
    assert_eq!(scan_invocations.load(Ordering::Relaxed), 0);
    assert!(!wallet_path.exists());
    assert!(!staging_path.exists());
    assert!(!initialization_path.exists());
    Ok(())
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the end-to-end follower test keeps cancellation, collapsed reconciliation, and cold-build equality in one causal scenario"
)]
fn incremental_cancellation_and_collapsed_reconciliation_match_a_cold_wallet_projection()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let activations = inactive_upgrade_activations()?;
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let options = RocksDbWalletBuildOptions {
        supported_reorg_depth: 2,
        ..RocksDbWalletBuildOptions::for_local_tests()
    };
    let wallet_path = temporary.path().join("wallet-incremental");
    let initial = build_wallet_from_canonical(&canonical_store, &wallet_path, options)?;
    let initial_source = initial.report.canonical_source_identity();
    let wallet = initial.store;
    let initial_fence = canonical_store.event_fence();
    let appended = block_facts(
        4,
        [0xc3; 32],
        [0xc4; 32],
        vec![
            transaction_facts(
                TransactionId::from_bytes([0x40; 32]),
                true,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::COINBASE_SENTINEL,
                )],
                vec![TransparentOutputFact::script(0, 1, SCRIPT_A)],
            ),
            transaction_facts(
                TransactionId::from_bytes([0x41; 32]),
                false,
                vec![TransparentInputFact::new(
                    0,
                    fixture.final_secondary_unspent,
                )],
                vec![TransparentOutputFact::script(0, 4, SCRIPT_B)],
            ),
        ],
    );
    let (canonical_store, append_fence) = canonical_store.commit_live_append(
        CanonicalLiveAppend::new(
            initial_fence,
            canonical_build_block(appended, true)?,
            Vec::new(),
            initial_fence.visible_tip(),
            UnixTimestampMillis::new(1_750_000_000_001),
        ),
        &activations,
    )?;
    drop(wallet);
    let mut wallet = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        zinder_wallet_projection::WalletCanonicalSourceIdentity::from_ready_evidence(
            wallet.ready_evidence(),
        ),
        initial_source
    );
    let secondary =
        open_incremental_secondary(&temporary, "canonical-secondary-append", &activations)?;
    let append_event = retained_event_for_fence(&secondary, append_fence)?;
    let before_cancellation = wallet.ready_evidence().clone();
    assert!(matches!(
        wallet.apply_canonical_event_range(
            initial_source,
            append_event,
            append_fence,
            secondary.ready_evidence().sequence_checkpoint.through(),
            NonZeroU64::MIN,
            secondary.scan_canonical_replay_range(append_event.committed_range())?,
        ),
        Err(RocksDbWalletError::TransitionLogicalByteLimit { .. })
    ));
    assert_eq!(wallet.ready_evidence(), &before_cancellation);
    assert!(matches!(
        wallet.apply_canonical_event_range_cancellable(
            initial_source,
            append_event,
            append_fence,
            secondary.ready_evidence().sequence_checkpoint.through(),
            transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(append_event.committed_range())?,
            || true,
        ),
        Err(RocksDbWalletError::ProjectionTransitionCancelled)
    ));
    assert_eq!(wallet.ready_evidence(), &before_cancellation);
    drop(secondary);

    let replacement = block_facts(
        4,
        [0xc3; 32],
        [0xd4; 32],
        vec![
            transaction_facts(
                TransactionId::from_bytes([0x43; 32]),
                true,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::COINBASE_SENTINEL,
                )],
                vec![TransparentOutputFact::script(0, 2, SCRIPT_B)],
            ),
            transaction_facts(
                TransactionId::from_bytes([0x42; 32]),
                false,
                vec![TransparentInputFact::new(0, fixture.final_primary_unspent)],
                vec![TransparentOutputFact::script(0, 9, SCRIPT_A)],
            ),
        ],
    );
    let (canonical_store, reorg_fence) = canonical_store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            append_fence,
            vec![CanonicalReplacementBlock::new(
                canonical_build_block(replacement, true)?,
                Vec::new(),
            )],
            UnixTimestampMillis::new(1_750_000_000_002),
        ),
        &activations,
    )?;
    let secondary =
        open_incremental_secondary(&temporary, "canonical-secondary-reorg", &activations)?;
    let retained_events = retained_events_after(&secondary, initial_source)?;
    assert_eq!(retained_events.len(), 2);
    assert_eq!(retained_events[0].resulting_fence(), append_fence);
    assert_eq!(retained_events[1].resulting_fence(), reorg_fence);
    let replay_range = BlockHeightRange::inclusive(BlockHeight::new(4), BlockHeight::new(4));
    assert_eq!(retained_events[1].committed_range(), replay_range);
    wallet.reconcile_canonical_event_sequence(
        initial_source,
        &retained_events,
        reorg_fence,
        secondary.ready_evidence().sequence_checkpoint.through(),
        None,
        replay_range,
        transition_logical_byte_limit(),
        secondary.scan_canonical_replay_range(replay_range)?,
    )?;
    assert_eq!(
        wallet.ready_evidence().source_position.tip,
        reorg_fence.visible_tip()
    );
    let source_after_collapsed_reconciliation =
        WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    drop(secondary);

    // The follower now contains the first replacement's height-four undo row.
    // Replacing that current suffix exercises direct reconciliation with a
    // verified non-empty durable rollback rather than an append-only replay.
    let second_replacement = block_facts(
        4,
        [0xc3; 32],
        [0xe4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x44; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 6, SCRIPT_A)],
        )],
    );
    let (canonical_store, second_reorg_fence) = canonical_store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            reorg_fence,
            vec![CanonicalReplacementBlock::new(
                canonical_build_block(second_replacement, true)?,
                Vec::new(),
            )],
            UnixTimestampMillis::new(1_750_000_000_003),
        ),
        &activations,
    )?;
    let secondary =
        open_incremental_secondary(&temporary, "canonical-secondary-second-reorg", &activations)?;
    let retained_events = retained_events_after(&secondary, source_after_collapsed_reconciliation)?;
    assert_eq!(retained_events.len(), 1);
    assert_eq!(retained_events[0].resulting_fence(), second_reorg_fence);
    let replacement_undo = wallet
        .find_reorg_undo(BlockHeight::new(4))?
        .ok_or("replacement undo must exist before the second reorg")?;
    assert!(
        replacement_undo
            .displaced_outputs
            .iter()
            .any(|output| output.outpoint == fixture.final_primary_unspent)
    );
    wallet.reconcile_canonical_event_sequence(
        source_after_collapsed_reconciliation,
        &retained_events,
        second_reorg_fence,
        secondary.ready_evidence().sequence_checkpoint.through(),
        Some(replay_range),
        replay_range,
        transition_logical_byte_limit(),
        secondary.scan_canonical_replay_range(replay_range)?,
    )?;
    assert_eq!(
        wallet.ready_evidence().source_position.tip,
        second_reorg_fence.visible_tip()
    );

    let cold = build_wallet_from_canonical(
        &secondary,
        temporary.path().join("wallet-cold-reorg"),
        options,
    )?;
    assert_eq!(cold.report.scanned_block_count, 3);
    assert_eq!(cold.report.source_position.tip.height, BlockHeight::new(4));
    assert_eq!(cold.report.row_counts.reorg_undo_count, 1);
    let wallet = wallet.into_ready_store(cold.report.canonical_source_identity())?;
    assert_eq!(wallet.ready_evidence(), cold.store.ready_evidence());
    assert!(
        wallet
            .find_unspent_output(fixture.final_secondary_unspent)?
            .is_some()
    );
    let restored_primary = wallet
        .find_unspent_output(fixture.final_primary_unspent)?
        .ok_or("second reorg must restore the prior unspent output")?;
    assert_eq!(restored_primary.value_zat, 1);
    assert_eq!(
        restored_primary.lock.script_pub_key(),
        Some(SCRIPT_A.as_slice())
    );
    assert_eq!(
        restored_primary.created_at.block.height,
        BlockHeight::new(3)
    );
    assert!(
        wallet
            .find_spent_output(fixture.final_primary_unspent)?
            .is_none()
    );
    assert!(
        collect_address_unspent_outputs(&wallet, restored_primary.lock_hash(), NonZeroU16::MIN,)?
            .contains(&restored_primary)
    );
    assert_eq!(wallet.address_balance(fixture.address_a)?, 18);
    assert_eq!(wallet.address_balance(fixture.address_b)?, 8);
    drop(canonical_store);
    Ok(())
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the end-to-end settlement test keeps suffix shrink, repeated reorg, reopen, and cold-build equality in one causal scenario"
)]
fn shortened_maximum_depth_replacements_keep_a_usable_suffix_and_match_a_cold_rebuild()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let activations = inactive_upgrade_activations()?;
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let options = RocksDbWalletBuildOptions {
        supported_reorg_depth: 2,
        ..RocksDbWalletBuildOptions::for_local_tests()
    };
    let wallet_path = temporary.path().join("wallet-shortened-replacement");
    let initial = build_wallet_from_canonical(&canonical_store, &wallet_path, options)?;
    let initial_source = initial.report.canonical_source_identity();
    drop(initial.store);
    let mut wallet = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;

    let initial_fence = canonical_store.event_fence();
    let appended_four = block_facts(
        4,
        [0xc3; 32],
        [0xc4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x70; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 4, SCRIPT_A)],
        )],
    );
    let (canonical_store, appended_four_fence) = canonical_store.commit_live_append(
        CanonicalLiveAppend::new(
            initial_fence,
            canonical_build_block(appended_four, true)?,
            Vec::new(),
            initial_fence.visible_tip(),
            UnixTimestampMillis::new(1_750_000_000_010),
        ),
        &activations,
    )?;
    let secondary = open_incremental_secondary(
        &temporary,
        "canonical-secondary-shortened-append-four",
        &activations,
    )?;
    apply_current_retained_event(&mut wallet, &secondary, initial_source, appended_four_fence)?;
    assert_eq!(
        wallet.ready_evidence().settled_tip,
        initial_fence.visible_tip()
    );
    assert_eq!(wallet.ready_evidence().row_counts.reorg_undo_count, 1);
    let source_after_four =
        WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    drop(secondary);

    let appended_five = block_facts(
        5,
        [0xc4; 32],
        [0xc5; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x71; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 5, SCRIPT_B)],
        )],
    );
    let (canonical_store, appended_five_fence) = canonical_store.commit_live_append(
        CanonicalLiveAppend::new(
            appended_four_fence,
            canonical_build_block(appended_five, true)?,
            Vec::new(),
            initial_fence.visible_tip(),
            UnixTimestampMillis::new(1_750_000_000_011),
        ),
        &activations,
    )?;
    let secondary = open_incremental_secondary(
        &temporary,
        "canonical-secondary-shortened-append-five",
        &activations,
    )?;
    apply_current_retained_event(
        &mut wallet,
        &secondary,
        source_after_four,
        appended_five_fence,
    )?;
    assert_eq!(
        wallet.ready_evidence().settled_tip,
        initial_fence.visible_tip()
    );
    assert_eq!(wallet.ready_evidence().row_counts.reorg_undo_count, 2);
    let source_after_five =
        WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    drop(secondary);

    // Canonical may shrink a maximum-depth suffix. The retained prefix through
    // the settled tip is pruned atomically, leaving exactly the new unsettled
    // suffix rather than an absolute-height-sized undo window.
    let first_shortened = block_facts(
        4,
        [0xc3; 32],
        [0xd4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x72; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 6, SCRIPT_A)],
        )],
    );
    let (canonical_store, first_shortened_fence) = canonical_store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            appended_five_fence,
            vec![CanonicalReplacementBlock::new(
                canonical_build_block(first_shortened, true)?,
                Vec::new(),
            )],
            UnixTimestampMillis::new(1_750_000_000_012),
        ),
        &activations,
    )?;
    let secondary = open_incremental_secondary(
        &temporary,
        "canonical-secondary-first-shortened-replacement",
        &activations,
    )?;
    apply_current_retained_event(
        &mut wallet,
        &secondary,
        source_after_five,
        first_shortened_fence,
    )?;
    assert_eq!(wallet.ready_evidence().row_counts.reorg_undo_count, 1);
    assert_eq!(
        wallet.ready_evidence().settled_tip,
        initial_fence.visible_tip()
    );
    assert!(wallet.find_reorg_undo(BlockHeight::new(4))?.is_some());
    assert!(wallet.find_reorg_undo(BlockHeight::new(3))?.is_none());
    let source_after_first_shortening =
        WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    drop(secondary);

    // A later reorg wholly inside that retained suffix remains incremental.
    let repeated_shortened = block_facts(
        4,
        [0xc3; 32],
        [0xe4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x73; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 7, SCRIPT_B)],
        )],
    );
    let (canonical_store, repeated_shortened_fence) = canonical_store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            first_shortened_fence,
            vec![CanonicalReplacementBlock::new(
                canonical_build_block(repeated_shortened, true)?,
                Vec::new(),
            )],
            UnixTimestampMillis::new(1_750_000_000_013),
        ),
        &activations,
    )?;
    let secondary = open_incremental_secondary(
        &temporary,
        "canonical-secondary-repeated-shortened-replacement",
        &activations,
    )?;
    apply_current_retained_event(
        &mut wallet,
        &secondary,
        source_after_first_shortening,
        repeated_shortened_fence,
    )?;
    assert_eq!(wallet.ready_evidence().row_counts.reorg_undo_count, 1);
    assert_eq!(
        wallet.ready_evidence().settled_tip,
        initial_fence.visible_tip()
    );
    let expected_ready_evidence = wallet.ready_evidence().clone();
    drop(wallet);
    let wallet = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(wallet.ready_evidence(), &expected_ready_evidence);
    let cold_after_repeated = build_wallet_from_canonical(
        &secondary,
        temporary
            .path()
            .join("wallet-cold-after-repeated-shortening"),
        options,
    )?;
    assert_eq!(
        wallet.ready_evidence(),
        cold_after_repeated.store.ready_evidence()
    );
    drop(cold_after_repeated.store);
    drop(secondary);
    drop(canonical_store);
    Ok(())
}

#[test]
fn ready_canonical_store_serves_wallet_artifacts() -> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let tip = block_id(&fixture.blocks[2]);

    let chain_epoch = canonical_store.chain_epoch()?;
    assert_eq!(
        chain_epoch.id,
        canonical_store.event_fence().chain_epoch_id()
    );
    assert_eq!(chain_epoch.visible_tip_height, tip.height);
    assert_eq!(chain_epoch.visible_tip_hash, tip.hash);

    let compact_block = canonical_store
        .compact_block_at(tip.height)?
        .ok_or("tip compact block must be present")?;
    assert_eq!(compact_block.height(), tip.height);
    assert_eq!(compact_block.block_hash(), tip.hash);

    let transaction_id = fixture.blocks[2].transactions[0]
        .public_facts
        .transaction_id;
    let transaction_location = canonical_store
        .transaction_location(transaction_id)?
        .ok_or("transaction location must be present")?;
    assert_eq!(transaction_location.block_height, tip.height);
    let transaction_blob = canonical_store
        .transaction_blob(transaction_location)?
        .ok_or("transaction blob must be present")?;
    assert_eq!(transaction_blob.location, transaction_location);

    let checkpoint = canonical_store
        .tree_state_checkpoint_at_or_before(tip.height)?
        .ok_or("tip tree-state checkpoint must be present")?;
    assert_eq!(checkpoint.block_id(), tip);
    Ok(())
}

fn build_ready_canonical_store(
    temporary: &TempDir,
    fixture: &WalletBaselineFixture,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let tip = block_id(&fixture.blocks[2]);
    let build_plan = CanonicalStoreBuildPlan::complete(
        &inactive_upgrade_activations()?,
        0,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(100)?,
    )?;
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        temporary.path().join("canonical"),
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let build_blocks = fixture
        .blocks
        .iter()
        .enumerate()
        .map(|(index, facts)| canonical_build_block(facts.clone(), index == 2))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(Ok::<_, std::io::Error>);
    builder.bulk_load_blocks(&inactive_upgrade_activations()?, build_blocks)?;
    builder.load_subtree_roots(std::iter::empty())?;
    let tip_checkpoint = CommitmentTreeCheckpoint::new(tip, 3, CommitmentTreeFrontiers::default());
    builder.confirm_source_tip_checkpoint(&tip_checkpoint)?;
    let validated = builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip,
        UnixTimestampMillis::new(1_750_000_000_000),
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

fn build_ready_checkpointed_canonical_store(
    temporary: &TempDir,
    checkpoint: CommitmentTreeCheckpoint,
    blocks: &[CanonicalBlockFacts],
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let tip = blocks
        .last()
        .map(block_id)
        .ok_or("test blocks must not be empty")?;
    let build_plan = CanonicalStoreBuildPlan::checkpointed(
        &inactive_upgrade_activations()?,
        checkpoint,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(100)?,
    )?;
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        temporary.path().join("canonical-checkpointed"),
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let last_index = blocks.len().saturating_sub(1);
    let build_blocks = blocks
        .iter()
        .enumerate()
        .map(|(index, facts)| {
            canonical_build_block_without_blobs(facts.clone(), index == last_index)
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(Ok::<_, std::io::Error>);
    builder.bulk_load_blocks(&inactive_upgrade_activations()?, build_blocks)?;
    builder.load_subtree_roots(std::iter::empty())?;
    let tip_checkpoint =
        CommitmentTreeCheckpoint::new(tip, tip.height.value(), CommitmentTreeFrontiers::default());
    builder.confirm_source_tip_checkpoint(&tip_checkpoint)?;
    let validated = builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip,
        UnixTimestampMillis::new(1_750_000_000_000),
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

fn open_incremental_secondary(
    root: impl AsRef<Path>,
    secondary_name: &str,
    activations: &NetworkUpgradeActivations,
) -> Result<RocksDbCanonicalSecondary, Box<dyn std::error::Error>> {
    let root = root.as_ref();
    Ok(RocksDbCanonicalSecondary::open_ready(
        root.join("canonical"),
        root.join(secondary_name),
        activations,
        zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(100)?,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}

fn retained_event_for_fence(
    secondary: &RocksDbCanonicalSecondary,
    fence: CanonicalEventFence,
) -> Result<zinder_store::CanonicalRetainedEvent, Box<dyn std::error::Error>> {
    secondary
        .canonical_event_history(CanonicalEventHistoryRequest::new(
            None,
            NonZeroU32::new(16).ok_or("canonical event test page limit must be non-zero")?,
        ))?
        .into_iter()
        .find(|event| event.cursor().event_sequence() == fence.chain_event_sequence())
        .ok_or_else(|| "retained canonical event for test fence is absent".into())
}

fn retained_events_after(
    secondary: &RocksDbCanonicalSecondary,
    source: WalletCanonicalSourceIdentity,
) -> Result<Vec<zinder_store::CanonicalRetainedEvent>, Box<dyn std::error::Error>> {
    let cursor = source.source_position().event_cursor.as_bytes();
    Ok(
        secondary.canonical_event_history(CanonicalEventHistoryRequest::new(
            Some(&cursor),
            NonZeroU32::new(16).ok_or("canonical event test page limit must be non-zero")?,
        ))?,
    )
}

fn apply_current_retained_event(
    wallet: &mut RocksDbWalletFollowingStore,
    secondary: &RocksDbCanonicalSecondary,
    expected_source: WalletCanonicalSourceIdentity,
    fence: CanonicalEventFence,
) -> Result<(), Box<dyn std::error::Error>> {
    let event = retained_event_for_fence(secondary, fence)?;
    let replay_range = event.committed_range();
    wallet.apply_canonical_event_range(
        expected_source,
        event,
        fence,
        secondary.ready_evidence().sequence_checkpoint.through(),
        transition_logical_byte_limit(),
        secondary.scan_canonical_replay_range(replay_range)?,
    )?;
    Ok(())
}

fn transition_logical_byte_limit() -> NonZeroU64 {
    NonZeroU64::new(512 * 1024 * 1024).unwrap_or(NonZeroU64::MIN)
}

fn assert_report(outcome: &RocksDbWalletBuildOutcome) {
    assert_eq!(
        outcome.report.row_counts,
        WalletProjectionFamilyRowCounts {
            transparent_unspent_output_count: 4,
            transparent_unspent_output_by_address_count: 4,
            transparent_spent_output_count: 2,
            transparent_address_transaction_count: 6,
            transparent_address_balance_count: 2,
            reorg_undo_count: 0,
            block_hash_by_height_count: 3,
        }
    );
    assert_eq!(
        outcome.report.settled_tip,
        outcome.report.source_position.tip
    );
    assert_eq!(outcome.report.utxo_summary.utxo_count, 4);
    assert_eq!(outcome.report.utxo_summary.total_value_zat, 20);
    assert_eq!(
        outcome.report.projection_digest.as_bytes(),
        [
            0x5a, 0x6a, 0xba, 0xc3, 0xfc, 0x9e, 0x83, 0x29, 0x58, 0xe7, 0x6e, 0xc7, 0x22, 0xd1,
            0xab, 0x4c, 0x96, 0x37, 0x86, 0xd2, 0x33, 0x89, 0x5b, 0xa3, 0xe2, 0xce, 0x80, 0x45,
            0x52, 0xf4, 0xc3, 0x5d,
        ]
    );
    assert_eq!(outcome.report.scanned_block_count, 3);
    assert_eq!(outcome.report.scanned_transaction_count, 4);
    assert_eq!(outcome.report.staged_output_count, 6);
    assert_eq!(outcome.report.staged_spend_count, 2);
    assert_eq!(outcome.report.historical_prevout_read_count, 0);
    assert!(outcome.report.logical_row_bytes > 0);
    assert!(outcome.report.sst_file_count > 0);
    assert!(outcome.report.sst_file_bytes > 0);
    assert_eq!(
        outcome
            .report
            .cold_validation_peak_accounted_reorg_undo_bytes,
        0
    );
    assert!(
        outcome
            .report
            .cold_validation_peak_accounted_reorg_undo_bytes
            <= outcome
                .report
                .cold_validation_max_accounted_reorg_undo_bytes
    );
    assert_eq!(outcome.report.cold_validation_random_read_count, 0);
    let phases = outcome.report.phase_durations;
    let validation_phases = phases.cold_validation_phases;
    for scan in [
        validation_phases.primary_output_scan,
        validation_phases.address_index_and_balance_readback,
        validation_phases.address_transaction_readback,
        validation_phases.reorg_undo_readback,
    ] {
        assert!(scan <= phases.cold_validation);
    }
    let measured_phase_total = phases.store_initialization
        + phases.canonical_scan
        + phases.outpoint_sort
        + phases.outpoint_merge
        + phases.secondary_row_derivation
        + phases.logical_evidence
        + phases.row_load
        + phases.flush_and_cold_reopen
        + phases.cold_validation
        + phases.ready_publication;
    assert!(measured_phase_total <= phases.total);
    assert!(!phases.total.is_zero());
    assert_phase_breakdowns_fit_their_parents(&outcome.report);
}

fn assert_phase_breakdowns_fit_their_parents(report: &RocksDbWalletBuildReport) {
    let phases = report.phase_durations;
    let secondary = phases.secondary_row_derivation_phases;
    assert!(
        secondary.address_index_sort + secondary.address_index_drain
            <= secondary.concurrent_address_derivation
    );
    assert!(
        secondary.address_transaction_sort + secondary.address_transaction_drain
            <= secondary.concurrent_address_derivation
    );
    assert!(
        secondary.concurrent_address_derivation + secondary.reorg_undo_write
            <= phases.secondary_row_derivation
    );
    let sst_write = phases.sst_write;
    assert!(sst_write.primary_outputs <= phases.outpoint_merge);
    assert!(sst_write.address_index_and_balance <= secondary.address_index_drain);
    assert!(sst_write.address_transaction <= secondary.address_transaction_drain);
    assert!(sst_write.reorg_undo <= secondary.reorg_undo_write);
    let reopen = phases.flush_and_cold_reopen_phases;
    assert!(reopen.flush_and_close + reopen.cold_reopen <= phases.flush_and_cold_reopen);
    let validation = phases.cold_validation_phases;
    for scan in [
        validation.primary_output_scan,
        validation.address_index_and_balance_readback,
        validation.address_transaction_readback,
    ] {
        assert!(scan <= validation.concurrent_family_readback);
    }
    assert!(
        validation.concurrent_family_readback + validation.reorg_undo_readback
            <= phases.cold_validation
    );
    assert!(report.outpoint_sort_durations.initial_run_spill <= phases.canonical_scan);
    assert!(
        report.outpoint_sort_durations.final_run_flush + report.outpoint_sort_durations.merge
            <= phases.outpoint_sort
    );

    let stages = report.stage_durations();
    // The metrics reference documents exactly these stages, in this order.
    assert_eq!(
        stages.iter().map(|stage| stage.stage).collect::<Vec<_>>(),
        [
            "store_initialization",
            "canonical_scan",
            "outpoint_run_spill",
            "outpoint_sort",
            "outpoint_drain",
            "primary_sst_write",
            "address_index_run_spill",
            "address_transaction_run_spill",
            "secondary_address_derivation",
            "reorg_undo_write",
            "logical_evidence",
            "row_load",
            "flush_and_close",
            "cold_reopen",
            "cold_validation_family_readback",
            "cold_validation_reorg_undo_readback",
            "ready_publication",
        ]
    );
    let stage_total = stages
        .iter()
        .map(|stage| stage.duration)
        .sum::<std::time::Duration>();
    assert!(stage_total <= phases.total);
}

fn assert_store(
    outcome: &RocksDbWalletBuildOutcome,
    fixture: &WalletBaselineFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(outcome.store.address_balance(fixture.address_a)?, 12);
    assert_eq!(outcome.store.address_balance(fixture.address_b)?, 8);

    for outpoint in [
        fixture.left_unspent,
        fixture.block_two_unspent,
        fixture.final_primary_unspent,
        fixture.final_secondary_unspent,
    ] {
        assert!(outcome.store.find_unspent_output(outpoint)?.is_some());
    }
    for outpoint in [fixture.later_spent, fixture.same_block_spent] {
        assert!(outcome.store.find_spent_output(outpoint)?.is_some());
    }
    let left_unspent = outcome
        .store
        .find_unspent_output(fixture.left_unspent)?
        .ok_or("left unspent output must exist")?;
    assert!(
        collect_address_unspent_outputs(&outcome.store, left_unspent.lock_hash(), NonZeroU16::MIN,)?
            .contains(&left_unspent)
    );
    let address_transaction_key =
        WalletAddressTransactionKey::new(fixture.address_a, BlockHeight::new(3), 1);
    assert!(
        collect_address_transaction_history(&outcome.store, fixture.address_a, NonZeroU16::MIN)?
            .iter()
            .any(|transaction| transaction.key == address_transaction_key)
    );
    assert_eq!(
        outcome.store.ready_evidence().settled_tip,
        outcome.report.source_position.tip
    );
    assert!(
        outcome
            .store
            .find_reorg_undo(BlockHeight::new(3))?
            .is_none()
    );
    assert_address_pages(outcome, fixture)?;
    Ok(())
}

fn assert_address_pages(
    outcome: &RocksDbWalletBuildOutcome,
    fixture: &WalletBaselineFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let address_a_outputs = collect_address_unspent_outputs(
        &outcome.store,
        fixture.address_a,
        NonZeroU16::new(1).ok_or("page size must be non-zero")?,
    )?;
    assert_eq!(
        address_a_outputs
            .iter()
            .map(WalletAddressUnspentOutputKey::new)
            .collect::<Vec<_>>(),
        vec![
            WalletAddressUnspentOutputKey::new(
                &outcome
                    .store
                    .find_unspent_output(fixture.left_unspent)?
                    .ok_or("left output must remain unspent")?,
            ),
            WalletAddressUnspentOutputKey::new(
                &outcome
                    .store
                    .find_unspent_output(fixture.final_primary_unspent)?
                    .ok_or("final primary output must remain unspent")?,
            ),
        ]
    );

    let address_a_history = collect_address_transaction_history(
        &outcome.store,
        fixture.address_a,
        NonZeroU16::new(1).ok_or("page size must be non-zero")?,
    )?;
    assert_eq!(
        address_a_history
            .iter()
            .map(|transaction| transaction.key)
            .collect::<Vec<_>>(),
        vec![
            WalletAddressTransactionKey::new(fixture.address_a, BlockHeight::new(1), 0),
            WalletAddressTransactionKey::new(fixture.address_a, BlockHeight::new(2), 0),
            WalletAddressTransactionKey::new(fixture.address_a, BlockHeight::new(3), 0),
            WalletAddressTransactionKey::new(fixture.address_a, BlockHeight::new(3), 1),
        ]
    );
    Ok(())
}

fn collect_address_unspent_outputs(
    store: &zinder_wallet_rocksdb::RocksDbWalletStore,
    lock_hash: TransparentLockHash,
    page_size: NonZeroU16,
) -> Result<Vec<zinder_wallet_projection::WalletUnspentOutput>, Box<dyn std::error::Error>> {
    let mut outputs = Vec::new();
    let mut after = None;
    loop {
        let page = store.address_unspent_outputs_page(lock_hash, after, page_size)?;
        outputs.extend(page.outputs);
        let Some(next_page_after) = page.next_page_after else {
            return Ok(outputs);
        };
        after = Some(next_page_after);
    }
}

fn collect_address_transaction_history(
    store: &zinder_wallet_rocksdb::RocksDbWalletStore,
    lock_hash: TransparentLockHash,
    page_size: NonZeroU16,
) -> Result<Vec<zinder_wallet_projection::WalletAddressTransaction>, Box<dyn std::error::Error>> {
    let mut transactions = Vec::new();
    let mut after = None;
    loop {
        let page = store.address_transaction_history_page(lock_hash, after, page_size)?;
        transactions.extend(page.transactions);
        let Some(next_page_after) = page.next_page_after else {
            return Ok(transactions);
        };
        after = Some(next_page_after);
    }
}

struct WalletBaselineFixture {
    blocks: [CanonicalBlockFacts; 3],
    address_a: TransparentLockHash,
    address_b: TransparentLockHash,
    left_unspent: TransparentOutPoint,
    later_spent: TransparentOutPoint,
    same_block_spent: TransparentOutPoint,
    block_two_unspent: TransparentOutPoint,
    final_primary_unspent: TransparentOutPoint,
    final_secondary_unspent: TransparentOutPoint,
}

fn wallet_baseline_fixture() -> WalletBaselineFixture {
    let network = Network::ZcashRegtest;
    let address_a = TransparentLockHash::of_script_pub_key(&SCRIPT_A);
    let address_b = TransparentLockHash::of_script_pub_key(&SCRIPT_B);
    let transaction_one = TransactionId::from_bytes([0x11; 32]);
    let transaction_two = TransactionId::from_bytes([0x22; 32]);
    let transaction_three = TransactionId::from_bytes([0x31; 32]);
    let transaction_four = TransactionId::from_bytes([0x32; 32]);
    let left_unspent = TransparentOutPoint::new(transaction_one, 0);
    let later_spent = TransparentOutPoint::new(transaction_one, 1);
    let same_block_spent = TransparentOutPoint::new(transaction_three, 0);
    let block_two_unspent = TransparentOutPoint::new(transaction_two, 0);
    let final_primary_unspent = TransparentOutPoint::new(transaction_four, 0);
    let final_secondary_unspent = TransparentOutPoint::new(transaction_four, 1);

    let block_one = block_facts(
        1,
        network.genesis_hash().as_bytes(),
        [0xc1; 32],
        vec![transaction_facts(
            transaction_one,
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![
                TransparentOutputFact::script(0, 11, SCRIPT_A),
                TransparentOutputFact::script(1, 7, SCRIPT_A),
            ],
        )],
    );
    let block_two = block_facts(
        2,
        [0xc1; 32],
        [0xc2; 32],
        vec![transaction_facts(
            transaction_two,
            false,
            vec![TransparentInputFact::new(0, later_spent)],
            vec![TransparentOutputFact::script(0, 5, SCRIPT_B)],
        )],
    );
    let block_three = block_facts(
        3,
        [0xc2; 32],
        [0xc3; 32],
        vec![
            transaction_facts(
                transaction_three,
                false,
                Vec::new(),
                vec![TransparentOutputFact::script(0, 2, SCRIPT_A)],
            ),
            transaction_facts(
                transaction_four,
                false,
                vec![TransparentInputFact::new(0, same_block_spent)],
                vec![
                    TransparentOutputFact::script(0, 1, SCRIPT_A),
                    TransparentOutputFact::script(1, 3, SCRIPT_B),
                ],
            ),
        ],
    );
    WalletBaselineFixture {
        blocks: [block_one, block_two, block_three],
        address_a,
        address_b,
        left_unspent,
        later_spent,
        same_block_spent,
        block_two_unspent,
        final_primary_unspent,
        final_secondary_unspent,
    }
}

pub(super) fn inactive_upgrade_activations()
-> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
    let activations = [
        "Overwinter",
        "Sapling",
        "Blossom",
        "Heartwood",
        "Canopy",
        "NU5",
        "NU6",
        "NU6.1",
        "NU6.2",
        "NU6.3",
    ]
    .into_iter()
    .enumerate()
    .map(|(index, name)| NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(u32::try_from(index).unwrap_or(u32::MAX) + 1),
        activation_height: BlockHeight::new(100 + u32::try_from(index).unwrap_or(u32::MAX)),
        name: name.to_owned(),
    })
    .collect();
    NetworkUpgradeActivations::new(Network::ZcashRegtest, activations)
}

fn canonical_build_block_inner(
    facts: CanonicalBlockFacts,
    is_tip: bool,
    retain_blobs: bool,
) -> Result<CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError> {
    let height = facts.block_header.height;
    let block_hash = facts.block_header.block_hash;
    let parent_hash = facts.block_header.parent_hash;
    let compact_block = CompactBlock::empty(
        BlockId::new(height, block_hash),
        parent_hash,
        u32::try_from(facts.block_header.block_time).unwrap_or(u32::MAX),
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    );
    let (transaction_blobs, block_blob) = if retain_blobs {
        let transaction_blobs: Vec<TransactionBlobArtifact> = facts
            .transactions
            .iter()
            .enumerate()
            .map(|(index, transaction)| {
                TransactionBlobArtifact::new(
                    TransactionLocation::new(
                        transaction.public_facts.transaction_id,
                        height,
                        block_hash,
                        u32::try_from(index).unwrap_or(u32::MAX),
                    ),
                    transaction.public_facts.transaction_id.as_bytes(),
                )
            })
            .collect();
        let mut raw_block_bytes = block_hash.as_bytes().to_vec();
        for blob in &transaction_blobs {
            raw_block_bytes.extend_from_slice(&blob.raw_transaction_bytes);
        }
        let block_blob =
            zinder_core::BlockBlobArtifact::new(height, block_hash, parent_hash, raw_block_bytes);
        (transaction_blobs, Some(block_blob))
    } else {
        (Vec::new(), None)
    };
    let tree_state_checkpoint = is_tip.then(|| {
        CommitmentTreeCheckpoint::new(
            BlockId::new(height, block_hash),
            u32::try_from(facts.block_header.block_time).unwrap_or(u32::MAX),
            CommitmentTreeFrontiers::default(),
        )
    });
    let replay_envelope = encode_canonical_block_replay(
        &facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    Ok(CanonicalBuildBlock {
        proof_input: None,
        facts,
        replay_envelope,
        compact_block,
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint,
        transaction_blobs,
        block_blob,
    })
}

pub(super) fn canonical_build_block(
    facts: CanonicalBlockFacts,
    is_tip: bool,
) -> Result<CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError> {
    canonical_build_block_inner(facts, is_tip, true)
}

fn canonical_build_block_without_blobs(
    facts: CanonicalBlockFacts,
    is_tip: bool,
) -> Result<CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError> {
    canonical_build_block_inner(facts, is_tip, false)
}

pub(super) fn block_id(facts: &CanonicalBlockFacts) -> BlockId {
    BlockId::new(facts.block_header.height, facts.block_header.block_hash)
}

pub(super) fn block_facts(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
    transactions: Vec<CanonicalTransactionFacts>,
) -> CanonicalBlockFacts {
    let mut raw_block_bytes = block_hash.to_vec();
    for transaction in &transactions {
        raw_block_bytes.extend_from_slice(&transaction.public_facts.transaction_id.as_bytes());
    }
    CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            BlockHeight::new(height),
            BlockHash::from_bytes(block_hash),
            BlockHash::from_bytes(parent_hash),
            [0; 32],
            [0; 32],
            i64::from(height),
            0,
            [0; 32],
            0,
            0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&raw_block_bytes),
        transactions,
    }
}

pub(super) fn transaction_facts(
    transaction_id: TransactionId,
    is_coinbase: bool,
    transparent_inputs: Vec<TransparentInputFact>,
    transparent_outputs: Vec<TransparentOutputFact>,
) -> CanonicalTransactionFacts {
    let counts = zinder_testkit::with_fixture_transparent_sizes(TransactionComponentCounts {
        transparent_input_count: u32::try_from(transparent_inputs.len()).unwrap_or(u32::MAX),
        transparent_output_count: u32::try_from(transparent_outputs.len()).unwrap_or(u32::MAX),
        ..TransactionComponentCounts::EMPTY
    });
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V4,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 32,
            counts,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: PrivacyShape::Unclassified,
            is_coinbase,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
            &transaction_id.as_bytes(),
        ),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
        transparent_inputs,
        transparent_outputs,
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    }
}

#[test]
fn parallel_multi_shard_wallet_build_from_canonical_store_matches_serial_and_passes_cold_validation()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let canonical_store = build_ready_canonical_store(&temporary, &fixture)?;
    let serial_options = RocksDbWalletBuildOptions::for_local_tests();
    let serial = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet-serial"),
        serial_options,
    )?;

    let mut multi_shard_options = RocksDbWalletBuildOptions::for_local_tests();
    multi_shard_options.accumulator_hashing_workers =
        NonZeroU32::new(4).ok_or("worker count must be non-zero")?;
    multi_shard_options.max_outpoint_sort_memory_bytes = 512 * 1024 * 1024;
    multi_shard_options.max_secondary_sort_memory_bytes_per_sorter = 512 * 1024 * 1024;
    let parallel = build_wallet_from_canonical(
        &canonical_store,
        temporary.path().join("wallet-multi-shard"),
        multi_shard_options,
    )?;

    assert_eq!(
        parallel.report.projection_digest,
        serial.report.projection_digest
    );
    assert_eq!(
        parallel.report.projection_accumulator,
        serial.report.projection_accumulator
    );
    assert_eq!(parallel.report.row_counts, serial.report.row_counts);
    assert_eq!(parallel.report.utxo_summary, serial.report.utxo_summary);
    assert_eq!(
        parallel.report.logical_row_bytes,
        serial.report.logical_row_bytes
    );
    assert_report(&parallel);
    assert_store(&parallel, &fixture)?;
    Ok(())
}

struct SettledPrefixChangedSource<'a> {
    canonical: &'a RocksDbCanonicalStore,
    diverged_checkpoint: CanonicalSequenceCheckpoint,
}

impl WalletProjectionReplaySource for SettledPrefixChangedSource<'_> {
    fn wallet_projection_network(&self) -> Network {
        self.canonical.network()
    }

    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.canonical.ready_evidence()
    }

    fn wallet_projection_slice_source(&self) -> CanonicalReplaySliceSource<'_> {
        self.canonical.canonical_replay_slice_source()
    }

    fn wallet_projection_settled_prefix(
        &self,
        _height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
        Ok(self.diverged_checkpoint)
    }
}

struct TargetFenceChangedAtPublishSource<'a> {
    canonical: &'a RocksDbCanonicalStore,
    ready_calls: AtomicU64,
    diverged_hash: [u8; 32],
}

impl WalletProjectionReplaySource for TargetFenceChangedAtPublishSource<'_> {
    fn wallet_projection_network(&self) -> Network {
        self.canonical.network()
    }

    fn wallet_projection_ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        let mut ready = self.canonical.ready_evidence();
        if self.ready_calls.fetch_add(1, Ordering::Relaxed) >= 1 {
            ready.visible_tip = BlockId::new(
                ready.visible_tip.height,
                BlockHash::from_bytes(self.diverged_hash),
            );
        }
        ready
    }

    fn wallet_projection_slice_source(&self) -> CanonicalReplaySliceSource<'_> {
        self.canonical.canonical_replay_slice_source()
    }

    fn wallet_projection_settled_prefix(
        &self,
        height: BlockHeight,
    ) -> Result<CanonicalSequenceCheckpoint, CanonicalStoreError> {
        self.canonical.settled_prefix_checkpoint(height)
    }
}

#[test]
fn publish_refuses_when_settled_prefix_or_target_fence_diverges()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = TempDir::new()?;
    let fixture = wallet_baseline_fixture();
    let activations = inactive_upgrade_activations()?;
    let canonical = build_ready_canonical_store(&temporary, &fixture)?;
    let initial_fence = canonical.event_fence();
    let unsettled_block = block_facts(
        4,
        [0xc3; 32],
        [0xc4; 32],
        vec![transaction_facts(
            TransactionId::from_bytes([0x70; 32]),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![TransparentOutputFact::script(0, 4, SCRIPT_A)],
        )],
    );
    let (canonical, _) = canonical.commit_live_append(
        CanonicalLiveAppend::new(
            initial_fence,
            canonical_build_block(unsettled_block, true)?,
            Vec::new(),
            initial_fence.visible_tip(),
            UnixTimestampMillis::new(1_750_000_000_010),
        ),
        &activations,
    )?;

    let diverged_checkpoint = canonical.settled_prefix_checkpoint(BlockHeight::new(2))?;
    let settled_changed = SettledPrefixChangedSource {
        canonical: &canonical,
        diverged_checkpoint,
    };
    let settled_err = build_wallet_from_canonical(
        &settled_changed,
        temporary.path().join("wallet-settled-changed"),
        RocksDbWalletBuildOptions::for_local_tests(),
    );
    assert!(matches!(
        settled_err,
        Err(RocksDbWalletError::CanonicalSourceFenceMismatch { reason })
            if reason.contains("settled history changed")
    ));

    let tail_changed = TargetFenceChangedAtPublishSource {
        canonical: &canonical,
        ready_calls: AtomicU64::new(0),
        diverged_hash: [0xee; 32],
    };
    let tail_err = build_wallet_from_canonical(
        &tail_changed,
        temporary.path().join("wallet-tail-changed"),
        RocksDbWalletBuildOptions::for_local_tests(),
    );
    assert!(matches!(
        tail_err,
        Err(RocksDbWalletError::CanonicalSourceFenceMismatch { reason })
            if reason.contains("cold-build tail differs")
    ));
    Ok(())
}

/// Returns every regular file under `root`, keyed by its relative path.
#[cfg(unix)]
fn directory_bytes(
    root: &Path,
) -> Result<std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>, Box<dyn std::error::Error>> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(entry.path());
            } else if kind.is_file() {
                files.insert(
                    entry.path().strip_prefix(root)?.to_path_buf(),
                    fs::read(entry.path())?,
                );
            }
        }
    }
    Ok(files)
}
