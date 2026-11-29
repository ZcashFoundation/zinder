//! Wallet builds pinned to an authenticated settled canonical prefix.
//!
//! A wallet that matches a direct or cold build here has equal logical
//! evidence: projection digest and accumulator, row counts, UTXO summary,
//! undo rows, and source position. The `RocksDB` files are not compared.

use std::{
    cell::Cell,
    num::{NonZeroU32, NonZeroU64},
    path::Path,
    rc::Rc,
    time::Duration,
};

use tempfile::TempDir;
use zinder_core::{
    BlockHeight, BlockId, CanonicalBlockFacts, CommitmentTreeCheckpoint, CommitmentTreeFrontiers,
    Network, TransactionId, TransparentAddressScriptHash, TransparentInputFact,
    TransparentOutPoint, TransparentOutputFact, UnixTimestampMillis,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalEventHistoryRequest, CanonicalLiveAppend,
    CanonicalLiveReplacement, CanonicalReorgPolicy, CanonicalReplacementBlock,
    CanonicalStoreBuildPlan, CanonicalStoreError, CanonicalStoreRequirements,
    ProjectionBuildLeaseId, RawBlobRetention, RocksDbCanonicalBuilder, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::process_crash;
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionBuildLeaseRequest, WalletProjectionBuildOwner,
    WalletSettledFence,
};
use zinder_wallet_rocksdb::{
    READY_HANDOFF_RETENTION_MARGIN, RocksDbCanonicalHandoffAuthority, RocksDbWalletBuildOptions,
    RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletFencedStore,
    RocksDbWalletFollowingStore, RocksDbWalletSecondary, RocksDbWalletStore,
    WalletBuildLeaseHeartbeat, WalletBuildLeasePhase, WalletFenceAdvanceOptions,
    WalletPrimaryState, WalletProjectionBuildLeaseExecution, WalletProjectionReplaySource,
    WalletReadyHandoffAuthority, WalletRecoveryAdmissionConfig, WalletRetentionRenewal,
    authenticate_settled_fence, build_wallet_at_settled_fence,
    build_wallet_at_settled_fence_with_lease_and_heartbeat, build_wallet_from_canonical,
    build_wallet_from_canonical_with_lease_and_heartbeat,
    validate_wallet_projection_pre_promotion_fence,
};

use super::fixed_tip_build::{
    block_facts, block_id, canonical_build_block, inactive_upgrade_activations, transaction_facts,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const REORG_WINDOW_BLOCKS: u32 = 2;

/// Deterministic chain with transparent outputs and cross-block spends.
///
/// Block `h` pays two coinbase outputs and, from height 3, spends the first
/// coinbase output of block `h - 2`, so every fence has spends of outputs
/// created on both sides of it. `branch` changes every hash and transaction
/// identity from `first_branch_height` upward.
fn chain(length: u32, branch: u8, first_branch_height: u32) -> Vec<CanonicalBlockFacts> {
    let address_a = TransparentAddressScriptHash::from_bytes([0xa1; 32]);
    let address_b = TransparentAddressScriptHash::from_bytes([0xb2; 32]);
    let address_c = TransparentAddressScriptHash::from_bytes([0xc3; 32]);
    let tag = |height: u32| {
        if height >= first_branch_height {
            branch
        } else {
            0
        }
    };
    let block_hash = |height: u32| -> [u8; 32] {
        let mut hash = [tag(height); 32];
        hash[..4].copy_from_slice(&height.to_be_bytes());
        hash[4] = 0xbb;
        hash
    };
    let coinbase_id = |height: u32| -> TransactionId {
        let mut id = [tag(height); 32];
        id[..4].copy_from_slice(&height.to_be_bytes());
        id[4] = 0xcb;
        TransactionId::from_bytes(id)
    };
    let spend_id = |height: u32| -> TransactionId {
        let mut id = [tag(height); 32];
        id[..4].copy_from_slice(&height.to_be_bytes());
        id[4] = 0x5d;
        TransactionId::from_bytes(id)
    };
    (1..=length)
        .map(|height| {
            let parent = if height == 1 {
                Network::ZcashRegtest.genesis_hash().as_bytes()
            } else {
                block_hash(height - 1)
            };
            let (first, second) = if height % 2 == 0 {
                (address_a, address_b)
            } else {
                (address_b, address_a)
            };
            let output_zat = u64::from(height) * 10;
            let mut transactions = vec![transaction_facts(
                coinbase_id(height),
                true,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::COINBASE_SENTINEL,
                )],
                vec![
                    TransparentOutputFact::new(0, output_zat, [0x51], first),
                    TransparentOutputFact::new(1, output_zat + 1, [0x52], second),
                ],
            )];
            if height >= 3 {
                transactions.push(transaction_facts(
                    spend_id(height),
                    false,
                    vec![TransparentInputFact::new(
                        0,
                        TransparentOutPoint::new(coinbase_id(height - 2), 0),
                    )],
                    vec![TransparentOutputFact::new(
                        0,
                        output_zat - 1,
                        [0x53],
                        address_c,
                    )],
                ));
            }
            block_facts(height, parent, block_hash(height), transactions)
        })
        .collect()
}

/// Constructs a READY canonical store at the last block, whose settled tip
/// is that block.
fn construct_canonical(
    path: &Path,
    blocks: &[CanonicalBlockFacts],
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    construct_canonical_with_window(path, blocks, REORG_WINDOW_BLOCKS)
}

fn construct_canonical_with_window(
    path: &Path,
    blocks: &[CanonicalBlockFacts],
    reorg_window_blocks: u32,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let activations = inactive_upgrade_activations()?;
    let tip = blocks
        .last()
        .map(block_id)
        .ok_or("chain must not be empty")?;
    let build_plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(reorg_window_blocks)?,
    )?;
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let last_index = blocks.len() - 1;
    builder.bulk_load_blocks(
        &activations,
        blocks.iter().enumerate().map(|(index, facts)| {
            Ok::<_, std::io::Error>(canonical_build_block(facts.clone(), index == last_index))
        }),
    )?;
    builder.load_subtree_roots(std::iter::empty())?;
    builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
        tip,
        tip.height.value(),
        CommitmentTreeFrontiers::default(),
    ))?;
    let validated = builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip,
        UnixTimestampMillis::new(1_750_000_000_000),
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

/// Appends `blocks` to a READY canonical store one live commit at a time.
fn append_blocks(
    mut canonical: RocksDbCanonicalStore,
    blocks: &[CanonicalBlockFacts],
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let activations = inactive_upgrade_activations()?;
    for (offset, facts) in blocks.iter().enumerate() {
        let fence = canonical.event_fence();
        let (next, _) = canonical.commit_live_append(
            CanonicalLiveAppend::new(
                fence,
                canonical_build_block(facts.clone(), true),
                Vec::new(),
                fence.visible_tip(),
                UnixTimestampMillis::new(1_750_000_000_001 + u64::try_from(offset)?),
            ),
            &activations,
        )?;
        canonical = next;
    }
    Ok(canonical)
}

/// Canonical store built through block 6 and followed through block 10, so
/// its two-block reorg window settles it through block 9.
fn followed_canonical(
    temporary: &TempDir,
    name: &str,
    branch: u8,
    first_branch_height: u32,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let blocks = chain(10, branch, first_branch_height);
    let canonical = construct_canonical(&temporary.path().join(name), &blocks[..6])?;
    let canonical = append_blocks(canonical, &blocks[6..])?;
    assert_eq!(canonical.ready_evidence().visible_tip, block_id(&blocks[9]));
    assert_eq!(
        canonical.sequence_checkpoint().through(),
        block_id(&blocks[8])
    );
    Ok(canonical)
}

fn open_secondary(
    temporary: &TempDir,
    primary: &str,
    secondary: &str,
) -> Result<RocksDbCanonicalSecondary, Box<dyn std::error::Error>> {
    Ok(RocksDbCanonicalSecondary::open_ready(
        temporary.path().join(primary),
        temporary.path().join(secondary),
        &inactive_upgrade_activations()?,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}

fn options() -> RocksDbWalletBuildOptions {
    RocksDbWalletBuildOptions {
        supported_reorg_depth: REORG_WINDOW_BLOCKS,
        ..RocksDbWalletBuildOptions::for_local_tests()
    }
}

fn serial_options() -> RocksDbWalletBuildOptions {
    RocksDbWalletBuildOptions {
        accumulator_hashing_workers: std::num::NonZeroU32::MIN,
        ..options()
    }
}

#[test]
fn a_settled_prefix_build_matches_the_evidence_of_a_complete_build_of_the_truncated_chain()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let blocks = chain(10, 0, u32::MAX);
    for fence_height in [1_u32, 3, 6, 9] {
        let truncated = construct_canonical(
            &temporary
                .path()
                .join(format!("canonical-through-{fence_height}")),
            &blocks[..usize::try_from(fence_height)?],
        )?;
        let reference = build_wallet_from_canonical(
            &truncated,
            temporary
                .path()
                .join(format!("wallet-reference-{fence_height}")),
            options(),
        )?;
        for (label, build_options) in [("parallel", options()), ("serial", serial_options())] {
            let fenced = build_wallet_at_settled_fence(
                &canonical,
                temporary
                    .path()
                    .join(format!("wallet-fenced-{label}-{fence_height}")),
                build_options,
                BlockHeight::new(fence_height),
            )?;
            let report = &fenced.report;
            assert_eq!(report.fence.through(), reference.report.source_position.tip);
            assert_eq!(
                report.fence.sequence_digest(),
                reference.report.source_sequence_digest
            );
            assert_eq!(report.projection_digest, reference.report.projection_digest);
            assert_eq!(report.row_counts, reference.report.row_counts);
            assert_eq!(report.utxo_summary, reference.report.utxo_summary);
            assert_eq!(report.row_counts.reorg_undo_count, 0);
            assert_eq!(report.scanned_block_count, u64::from(fence_height));
            assert_eq!(fenced.store.fence(), report.fence);
            assert_eq!(
                fenced.store.fenced_evidence().projection_accumulator,
                reference.report.projection_accumulator
            );
        }
    }
    Ok(())
}

#[test]
fn a_fence_above_the_canonical_settled_tip_is_refused_before_any_wallet_state_exists() -> TestResult
{
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    // Block 10 is visible but unsettled under the two-block reorg window.
    for unsettled in [10_u32, 11] {
        assert!(matches!(
            build_wallet_at_settled_fence(
                &canonical,
                &wallet_path,
                options(),
                BlockHeight::new(unsettled),
            ),
            Err(RocksDbWalletError::CanonicalReplay {
                source: CanonicalStoreError::SettledPrefixUnavailable { .. }
            })
        ));
    }
    assert!(!wallet_path.exists());
    Ok(())
}

#[test]
fn every_open_reverifies_the_recorded_fence_against_the_canonical_settled_prefix() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    let built =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(5))?;
    let fence = built.store.fence();
    drop(built);

    // The canonical tip and settled tip keep advancing; the fence still holds.
    let more = chain(12, 0, u32::MAX);
    let canonical = append_blocks(canonical, &more[10..])?;
    assert_eq!(canonical.sequence_checkpoint().through().height.value(), 11);
    let reopened = RocksDbWalletFencedStore::open(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
        &canonical,
    )?;
    assert_eq!(reopened.fence(), fence);
    drop(reopened);
    let secondary = open_secondary(&temporary, "canonical", "canonical-secondary")?;
    drop(RocksDbWalletFencedStore::open(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
        &secondary,
    )?);

    // A canonical history that differs at or below the fence is refused. One
    // that has not settled through the fence yet is refused as unavailable,
    // since a lagging view may still catch up.
    let rebuilt = followed_canonical(&temporary, "canonical-rebuilt", 0x7e, 4)?;
    assert!(matches!(
        RocksDbWalletFencedStore::open(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            &rebuilt,
        ),
        Err(RocksDbWalletError::SettledFenceMismatch { fence_height: 5 })
    ));
    let short = construct_canonical(&temporary.path().join("canonical-short"), &more[..4])?;
    assert!(matches!(
        RocksDbWalletFencedStore::open(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            &short,
        ),
        Err(RocksDbWalletError::SettledFenceNotYetSettled {
            fence_height: 5,
            canonical_settled_height: 4
        })
    ));

    // A canonical history that differs only above the fence still attests it.
    let diverged_above = followed_canonical(&temporary, "canonical-diverged-above", 0x6d, 6)?;
    drop(RocksDbWalletFencedStore::open(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
        &diverged_above,
    )?);
    Ok(())
}

#[test]
fn a_fenced_store_is_never_served_followed_recovered_or_discarded_as_unpublished() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    let reference =
        build_wallet_from_canonical(&canonical, temporary.path().join("wallet-ready"), options())?;
    let fence =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(8))?
            .store
            .fence();

    // Readers report the FENCED state and never admit it.
    assert_eq!(
        RocksDbWalletSecondary::primary_state(&wallet_path, Network::ZcashRegtest)?,
        WalletPrimaryState::Fenced(fence)
    );
    assert!(!RocksDbWalletSecondary::primary_is_ready(
        &wallet_path,
        Network::ZcashRegtest
    )?);

    assert!(matches!(
        RocksDbWalletStore::open_ready_for_following(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::StoreFenced {
            fence_height: 8,
            ..
        })
    ));
    assert!(matches!(
        RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            reference.report.canonical_source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::StoreFenced {
            fence_height: 8,
            ..
        })
    ));
    assert!(matches!(
        RocksDbWalletSecondary::open_ready(
            &wallet_path,
            temporary.path().join("wallet-secondary"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::StoreFenced {
            fence_height: 8,
            ..
        })
    ));
    Ok(())
}

#[test]
fn a_fenced_store_is_refused_as_a_recovery_source_and_on_another_network() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options(),
        BlockHeight::new(8),
    )?);
    // A copied FENCED store is refused as a recovery source.
    let staging = TempDir::new()?;
    assert!(matches!(
        RocksDbWalletFollowingStore::cold_admit_recovery_checkpoint(
            &wallet_path,
            Network::ZcashRegtest,
            WalletRecoveryAdmissionConfig {
                resource_budget: RocksDbResourceBudget::for_local_tests(),
                staging_path: staging.path(),
                max_sort_memory_bytes_per_sorter: 16 * 1024 * 1024,
                max_temporary_file_bytes_per_sorter: 64 * 1024 * 1024,
                max_accounted_reorg_undo_bytes: 16 * 1024 * 1024,
            },
        ),
        Err(RocksDbWalletError::StoreFenced {
            fence_height: 8,
            ..
        })
    ));
    assert!(matches!(
        RocksDbWalletBuildStore::open(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::StoreNotReady { .. })
    ));
    // The wrong network is refused before the fence is checked.
    assert!(matches!(
        RocksDbWalletFencedStore::open(
            &wallet_path,
            Network::ZcashTestnet,
            RocksDbResourceBudget::for_local_tests(),
            &canonical,
        ),
        Err(RocksDbWalletError::NetworkMismatch { .. })
    ));
    Ok(())
}

#[test]
fn a_pinned_canonical_view_attests_the_fence_and_a_replaced_store_refuses_it_at_open() -> TestResult
{
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let pinned = open_secondary(&temporary, "canonical", "canonical-secondary-pinned")?;
    drop(canonical);
    // The configured canonical store is replaced by one with a different
    // history below the fence while the caller keeps the pinned view.
    let replacement = followed_canonical(&temporary, "canonical-replacement", 0x7e, 2)?;
    let wallet_path = temporary.path().join("wallet");
    let built =
        build_wallet_at_settled_fence(&pinned, &wallet_path, options(), BlockHeight::new(6))?;
    assert_eq!(built.store.fence().through().height.value(), 6);
    drop(built);
    assert!(matches!(
        RocksDbWalletFencedStore::open(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            &replacement,
        ),
        Err(RocksDbWalletError::SettledFenceMismatch { fence_height: 6 })
    ));
    drop(RocksDbWalletFencedStore::open(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
        &pinned,
    )?);
    Ok(())
}

const CRASHED_FENCED_BUILD_CHILD: &str = "integration::settled_fence::crashed_fenced_build_child";
const FENCED_BUILD_OWNER: [u8; 16] = [0x6b; 16];
const FENCED_BUILD_CRASH_PREFIX: &str = "wallet_projection.fenced_build";

#[test]
fn crashed_fenced_build_child() -> TestResult {
    let Some(child) = process_crash::crash_child() else {
        return Ok(());
    };
    let canonical = open_secondary_at(child.store_path(), "canonical-secondary-child")?;
    let fence = authenticate_settled_fence(&canonical, BlockHeight::new(6))?;
    build_wallet_at_settled_fence_with_lease_and_heartbeat(
        &canonical,
        child.store_path().join("wallet"),
        options(),
        owned_settled_fence_execution(fence, FENCED_BUILD_OWNER),
        &mut |phase, _| {
            process_crash::crash_point(&format!("{FENCED_BUILD_CRASH_PREFIX}.{phase:?}"));
            Ok(WalletBuildLeaseHeartbeat::at(UnixTimestampMillis::now()))
        },
    )?;
    Err("fenced build child returned without reaching its crash point".into())
}

#[cfg(unix)]
#[test]
fn a_crash_before_fenced_publication_leaves_a_build_its_owner_discards_and_rebuilds() -> TestResult
{
    let temporary = TempDir::new()?;
    drop(followed_canonical(&temporary, "canonical", 0, u32::MAX)?);
    process_crash::run_crash_child(
        CRASHED_FENCED_BUILD_CHILD,
        temporary.path(),
        &format!("{FENCED_BUILD_CRASH_PREFIX}.BeforePromotion"),
    )?;
    let wallet_path = temporary.path().join("wallet");
    // The crash left an unpublished BUILDING store, not a FENCED one.
    assert_eq!(
        RocksDbWalletSecondary::primary_state(&wallet_path, Network::ZcashRegtest)?,
        WalletPrimaryState::Unpublished
    );
    RocksDbWalletBuildStore::open(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?
    .discard_unpublished(
        WalletProjectionBuildOwner::from_bytes(FENCED_BUILD_OWNER),
        UnixTimestampMillis::now(),
    )?;
    let canonical = open_secondary_at(temporary.path(), "canonical-secondary-parent")?;
    let rebuilt =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(6))?;
    let direct = build_wallet_at_settled_fence(
        &canonical,
        temporary.path().join("wallet-direct"),
        options(),
        BlockHeight::new(6),
    )?;
    assert_eq!(
        rebuilt.store.fenced_evidence(),
        direct.store.fenced_evidence()
    );
    Ok(())
}

fn owned_settled_fence_execution(
    fence: WalletSettledFence,
    owner: [u8; 16],
) -> WalletProjectionBuildLeaseExecution {
    let now = UnixTimestampMillis::now();
    WalletProjectionBuildLeaseExecution::new(
        WalletProjectionBuildLeaseRequest::for_settled_fence(
            WalletProjectionBuildOwner::from_bytes(owner),
            fence,
            UnixTimestampMillis::new(now.value().saturating_add(4 * 60 * 60 * 1_000)),
        ),
        now,
    )
}

fn open_secondary_at(
    root: &Path,
    secondary: &str,
) -> Result<RocksDbCanonicalSecondary, Box<dyn std::error::Error>> {
    Ok(RocksDbCanonicalSecondary::open_ready(
        root.join("canonical"),
        root.join(secondary),
        &inactive_upgrade_activations()?,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}

fn settled_fence_execution(fence: WalletSettledFence) -> WalletProjectionBuildLeaseExecution {
    WalletProjectionBuildLeaseExecution::new(
        WalletProjectionBuildLeaseRequest::for_settled_fence(
            WalletProjectionBuildOwner::from_bytes([0x91; 16]),
            fence,
            UnixTimestampMillis::new(u64::MAX),
        ),
        UnixTimestampMillis::new(0),
    )
}

#[test]
fn promotion_passes_a_canonical_tip_that_advanced_and_refuses_a_changed_settled_prefix()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let pinned = open_secondary(&temporary, "canonical", "canonical-secondary-pinned")?;
    let fence = authenticate_settled_fence(&pinned, BlockHeight::new(6))?;

    // The writer advances while the build runs from a secondary pinned at
    // the old tip. A caught-up view at promotion still attests the fence.
    let more = chain(12, 0, u32::MAX);
    let mut writer = Some(canonical);
    let mut advanced_view = None;
    let fenced = build_wallet_at_settled_fence_with_lease_and_heartbeat(
        &pinned,
        temporary.path().join("wallet-advanced"),
        options(),
        settled_fence_execution(fence),
        &mut |phase, lease| {
            if phase == WalletBuildLeasePhase::BeforePromotion {
                let canonical = writer
                    .take()
                    .ok_or(RocksDbWalletError::ProjectionBuildCancelled)?;
                drop(
                    append_blocks(canonical, &more[10..])
                        .map_err(|_| RocksDbWalletError::ProjectionBuildCancelled)?,
                );
                let view = open_secondary(&temporary, "canonical", "canonical-secondary-promotion")
                    .map_err(|_| RocksDbWalletError::ProjectionBuildCancelled)?;
                assert_eq!(view.ready_evidence().visible_tip.height.value(), 12);
                validate_wallet_projection_pre_promotion_fence(&view, lease)?;
                advanced_view = Some(view);
            }
            Ok(WalletBuildLeaseHeartbeat::at(UnixTimestampMillis::new(1)))
        },
    )?;
    assert_eq!(fenced.store.fence(), fence);
    let advanced_view = advanced_view.ok_or("promotion heartbeat must run")?;
    // The same advanced view would refuse a lease pinned to the old visible tip.
    assert_ne!(
        advanced_view.ready_evidence().visible_tip,
        pinned.ready_evidence().visible_tip
    );

    // A rebuilt canonical history at promotion fails the build closed.
    let rebuilt = followed_canonical(&temporary, "canonical-rebuilt", 0x7e, 2)?;
    let refused_path = temporary.path().join("wallet-refused");
    let refused = build_wallet_at_settled_fence_with_lease_and_heartbeat(
        &pinned,
        &refused_path,
        options(),
        settled_fence_execution(fence),
        &mut |phase, lease| {
            if phase == WalletBuildLeasePhase::BeforePromotion {
                validate_wallet_projection_pre_promotion_fence(&rebuilt, lease)?;
            }
            Ok(WalletBuildLeaseHeartbeat::at(UnixTimestampMillis::new(1)))
        },
    );
    assert!(matches!(
        refused,
        Err(RocksDbWalletError::SettledFenceMismatch { fence_height: 6 })
    ));
    // Nothing was published, and the lease was released for discard.
    RocksDbWalletBuildStore::open(
        &refused_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?
    .discard_unpublished(
        WalletProjectionBuildOwner::from_bytes([0x91; 16]),
        UnixTimestampMillis::new(2),
    )?;
    assert!(!refused_path.exists());
    Ok(())
}

#[test]
fn a_lease_whose_anchor_differs_from_the_build_kind_or_the_canonical_prefix_is_refused()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let fence = authenticate_settled_fence(&canonical, BlockHeight::new(6))?;
    let accept = &mut |_: WalletBuildLeasePhase, _| {
        Ok(WalletBuildLeaseHeartbeat::at(UnixTimestampMillis::new(1)))
    };

    // A settled-fence lease cannot drive a READY build.
    let ready_path = temporary.path().join("wallet-ready");
    assert!(matches!(
        build_wallet_from_canonical_with_lease_and_heartbeat(
            &canonical,
            &ready_path,
            options(),
            settled_fence_execution(fence),
            accept,
        ),
        Err(RocksDbWalletError::WalletProjectionBuildLeaseCanonicalAnchorMismatch { .. })
    ));
    assert!(!ready_path.exists());

    // A fence the canonical store does not attest is refused before any
    // wallet state exists.
    let other = followed_canonical(&temporary, "canonical-other", 0x7e, 3)?;
    let foreign_fence = authenticate_settled_fence(&other, BlockHeight::new(6))?;
    let fenced_path = temporary.path().join("wallet-fenced");
    for unattested in [
        foreign_fence,
        WalletSettledFence::new(
            BlockId::new(BlockHeight::new(6), fence.through().hash),
            foreign_fence.sequence_digest(),
        ),
    ] {
        assert!(matches!(
            build_wallet_at_settled_fence_with_lease_and_heartbeat(
                &canonical,
                &fenced_path,
                options(),
                settled_fence_execution(unattested),
                accept,
            ),
            Err(RocksDbWalletError::SettledFenceMismatch { fence_height: 6 })
        ));
        assert!(!fenced_path.exists());
    }
    Ok(())
}

fn advance_options(
    max_transition_blocks: u32,
) -> Result<WalletFenceAdvanceOptions, Box<dyn std::error::Error>> {
    Ok(WalletFenceAdvanceOptions {
        max_transition_blocks: NonZeroU32::new(max_transition_blocks).ok_or("zero blocks")?,
        ..WalletFenceAdvanceOptions::new(transition_bytes()?)
    })
}

fn transition_bytes() -> Result<NonZeroU64, Box<dyn std::error::Error>> {
    Ok(NonZeroU64::new(512 * 1024 * 1024).ok_or("zero bytes")?)
}

fn open_fenced(
    wallet_path: &Path,
    canonical: &(impl WalletProjectionReplaySource + ?Sized),
) -> Result<RocksDbWalletFencedStore, RocksDbWalletError> {
    RocksDbWalletFencedStore::open(
        wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
        canonical,
    )
}

#[test]
fn advancing_between_settled_fences_matches_the_evidence_of_a_direct_build_at_each_fence()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let mut advanced = build_wallet_at_settled_fence(
        &canonical,
        temporary.path().join("wallet-advanced"),
        options(),
        BlockHeight::new(2),
    )?
    .store;
    // Three one-block steps, two two-block steps, then one four-block step.
    for (step, expected_height) in [(1_u32, 5_u32), (2, 8), (4, 9)] {
        let fence = advanced.advance_to_settled_fence(
            &canonical,
            BlockHeight::new(expected_height),
            advance_options(step)?,
        )?;
        let direct = build_wallet_at_settled_fence(
            &canonical,
            temporary
                .path()
                .join(format!("wallet-direct-{expected_height}")),
            options(),
            BlockHeight::new(expected_height),
        )?;
        assert_eq!(fence, direct.report.fence);
        assert_eq!(advanced.fenced_evidence(), direct.store.fenced_evidence());
    }
    // A target at or below the current fence changes nothing.
    let before = advanced.fenced_evidence().clone();
    advanced.advance_to_settled_fence(&canonical, BlockHeight::new(4), advance_options(2)?)?;
    assert_eq!(advanced.fenced_evidence(), &before);
    // A target above the canonical settled tip is refused, and the store
    // keeps its fence.
    assert!(matches!(
        advanced.advance_to_settled_fence(&canonical, BlockHeight::new(10), advance_options(2)?),
        Err(RocksDbWalletError::AdvanceTargetNotSettled {
            target_height: 10,
            canonical_settled_height: 9
        })
    ));
    assert_eq!(advanced.fenced_evidence(), &before);
    Ok(())
}

#[test]
fn advancing_to_ready_matches_the_evidence_of_a_direct_build_and_hands_off_to_following()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(4))?;
    let ready = fenced.store.advance_to_ready(
        &canonical,
        advance_options(2)?,
        &mut writer_authority(&canonical),
    )?;
    let direct = build_wallet_from_canonical(
        &canonical,
        temporary.path().join("wallet-direct"),
        options(),
    )?;
    assert_eq!(ready.ready_evidence(), direct.store.ready_evidence());
    assert_eq!(ready.ready_evidence().row_counts.reorg_undo_count, 1);
    let source = WalletCanonicalSourceIdentity::from_ready_evidence(ready.ready_evidence());
    drop(ready);

    // The READY store follows the next canonical event like a fresh build.
    let more = chain(11, 0, u32::MAX);
    let canonical = append_blocks(canonical, &more[10..])?;
    let fence = canonical.event_fence();
    let secondary = open_secondary(&temporary, "canonical", "canonical-secondary-follow")?;
    let event = secondary
        .canonical_event_history(CanonicalEventHistoryRequest::new(
            Some(&source.source_position().event_cursor.as_bytes()),
            NonZeroU32::new(16).ok_or("zero page")?,
        ))?
        .into_iter()
        .next()
        .ok_or("the append produced a retained event")?;
    assert_eq!(event.resulting_fence(), fence);
    let mut following = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    following.apply_canonical_event_range(
        source,
        event,
        fence,
        secondary.ready_evidence().sequence_checkpoint.through(),
        transition_bytes()?,
        secondary.scan_canonical_replay_range(event.committed_range())?,
    )?;
    let cold =
        build_wallet_from_canonical(&secondary, temporary.path().join("wallet-cold"), options())?;
    let followed = following.into_ready_store(cold.report.canonical_source_identity())?;
    assert_eq!(followed.ready_evidence(), cold.store.ready_evidence());
    Ok(())
}

#[test]
fn advancing_refuses_a_canonical_store_that_no_longer_attests_the_recorded_fence() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    let mut fenced =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(5))?
            .store;
    let before = fenced.fenced_evidence().clone();

    let rebuilt = followed_canonical(&temporary, "canonical-rebuilt", 0x7e, 4)?;
    assert!(matches!(
        fenced.advance_to_settled_fence(&rebuilt, BlockHeight::new(9), advance_options(2)?),
        Err(RocksDbWalletError::SettledFenceMismatch { fence_height: 5 })
    ));
    assert_eq!(fenced.fenced_evidence(), &before);
    assert!(matches!(
        fenced.advance_to_ready(
            &rebuilt,
            advance_options(2)?,
            &mut writer_authority(&rebuilt)
        ),
        Err(RocksDbWalletError::SettledFenceMismatch { fence_height: 5 })
    ));

    // The store is still FENCED at the same fence, refuses a view not yet
    // settled through it and READY opens, and advances against the canonical
    // history it was built from.
    let short = construct_canonical(
        &temporary.path().join("canonical-short"),
        &chain(4, 0, u32::MAX),
    )?;
    assert!(matches!(
        open_fenced(&wallet_path, &short),
        Err(RocksDbWalletError::SettledFenceNotYetSettled {
            fence_height: 5,
            canonical_settled_height: 4
        })
    ));
    assert!(matches!(
        RocksDbWalletStore::open_ready_for_following(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(RocksDbWalletError::StoreFenced {
            fence_height: 5,
            ..
        })
    ));
    let fenced = open_fenced(&wallet_path, &canonical)?;
    assert_eq!(fenced.fenced_evidence(), &before);
    drop(fenced.advance_to_ready(
        &canonical,
        advance_options(2)?,
        &mut writer_authority(&canonical),
    )?);
    Ok(())
}

#[test]
fn an_advance_over_the_logical_byte_limit_leaves_the_store_unchanged() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let mut fenced = build_wallet_at_settled_fence(
        &canonical,
        temporary.path().join("wallet"),
        options(),
        BlockHeight::new(3),
    )?
    .store;
    let before = fenced.fenced_evidence().clone();
    let tiny = WalletFenceAdvanceOptions {
        max_transition_logical_bytes: NonZeroU64::MIN,
        ..advance_options(4)?
    };
    assert!(matches!(
        fenced.advance_to_settled_fence(&canonical, BlockHeight::new(9), tiny),
        Err(RocksDbWalletError::TransitionLogicalByteLimit { .. })
    ));
    assert_eq!(fenced.fenced_evidence(), &before);
    Ok(())
}

#[test]
fn a_reorg_above_the_fence_is_replayed_by_the_ready_handoff() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    // Fence at the settled tip; only block 10 is unsettled.
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options(),
        BlockHeight::new(9),
    )?);

    let replacement = chain(10, 0x42, 10).pop().ok_or("replacement block")?;
    let activations = inactive_upgrade_activations()?;
    let fence = canonical.event_fence();
    let (canonical, reorg_fence) = canonical.commit_live_replacement(
        CanonicalLiveReplacement::new(
            fence,
            vec![CanonicalReplacementBlock::new(
                canonical_build_block(replacement.clone(), true),
                Vec::new(),
            )],
            UnixTimestampMillis::new(1_750_000_000_100),
        ),
        &activations,
    )?;
    assert_eq!(reorg_fence.visible_tip(), block_id(&replacement));

    let ready = open_fenced(&wallet_path, &canonical)?.advance_to_ready(
        &canonical,
        advance_options(4)?,
        &mut writer_authority(&canonical),
    )?;
    let direct = build_wallet_from_canonical(
        &canonical,
        temporary.path().join("wallet-direct"),
        options(),
    )?;
    assert_eq!(ready.ready_evidence(), direct.store.ready_evidence());
    assert_eq!(
        ready.ready_evidence().source_position.tip,
        block_id(&replacement)
    );
    Ok(())
}

const CRASHED_ADVANCE_CHILD: &str = "integration::settled_fence::crashed_fenced_advance_child";
const BETWEEN_ADVANCE_STEPS: &str = "wallet_projection.fenced_advance.between_steps";

#[test]
fn crashed_fenced_advance_child() -> TestResult {
    let Some(child) = process_crash::crash_child() else {
        return Ok(());
    };
    let canonical = open_secondary_at(child.store_path(), "canonical-secondary-child")?;
    let mut fenced = open_fenced(&child.store_path().join("wallet"), &canonical)?;
    fenced.advance_settled_step(&canonical, BlockHeight::new(9), advance_options(2)?)?;
    process_crash::crash_point(child.crash_point());
    Err("fenced advance child returned without reaching its crash point".into())
}

#[cfg(unix)]
#[test]
fn a_crash_between_advance_steps_resumes_from_the_last_written_fence() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    drop(build_wallet_at_settled_fence(
        &canonical,
        temporary.path().join("wallet"),
        options(),
        BlockHeight::new(3),
    )?);
    drop(canonical);
    process_crash::run_crash_child(
        CRASHED_ADVANCE_CHILD,
        temporary.path(),
        BETWEEN_ADVANCE_STEPS,
    )?;

    let canonical = open_secondary_at(temporary.path(), "canonical-secondary-parent")?;
    let writer = open_primary_at(temporary.path())?;
    let fenced = open_fenced(&temporary.path().join("wallet"), &canonical)?;
    assert_eq!(fenced.fence().through().height.value(), 5);
    let direct_at_five = build_wallet_at_settled_fence(
        &canonical,
        temporary.path().join("wallet-direct-5"),
        options(),
        BlockHeight::new(5),
    )?;
    assert_eq!(
        fenced.fenced_evidence(),
        direct_at_five.store.fenced_evidence()
    );
    let ready = fenced.advance_to_ready(
        &canonical,
        advance_options(2)?,
        &mut writer_authority(&writer),
    )?;
    let direct = build_wallet_from_canonical(
        &canonical,
        temporary.path().join("wallet-direct"),
        options(),
    )?;
    assert_eq!(ready.ready_evidence(), direct.store.ready_evidence());
    Ok(())
}

/// Canonical store built through block 6 and followed through block 10 under
/// `reorg_window_blocks`.
fn followed_canonical_with_window(
    temporary: &TempDir,
    name: &str,
    reorg_window_blocks: u32,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let blocks = chain(10, 0, u32::MAX);
    let canonical = construct_canonical_with_window(
        &temporary.path().join(name),
        &blocks[..6],
        reorg_window_blocks,
    )?;
    append_settling_a_window_behind(canonical, &blocks, 6, reorg_window_blocks)
}

/// Appends `blocks[first..]`, settling each append a full window below its tip.
fn append_settling_a_window_behind(
    mut canonical: RocksDbCanonicalStore,
    blocks: &[CanonicalBlockFacts],
    first: usize,
    reorg_window_blocks: u32,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let settled_lag = usize::try_from(reorg_window_blocks - 1)?;
    let activations = inactive_upgrade_activations()?;
    for index in first..blocks.len() {
        let fence = canonical.event_fence();
        let previous_settled = canonical.sequence_checkpoint().through();
        let settled = index
            .checked_sub(settled_lag)
            .map(|settled_index| block_id(&blocks[settled_index]))
            .filter(|block| block.height > previous_settled.height)
            .unwrap_or(previous_settled);
        canonical = canonical
            .commit_live_append(
                CanonicalLiveAppend::new(
                    fence,
                    canonical_build_block(blocks[index].clone(), true),
                    Vec::new(),
                    settled,
                    UnixTimestampMillis::new(1_750_000_000_001 + u64::try_from(index)?),
                ),
                &activations,
            )?
            .0;
    }
    Ok(canonical)
}

fn options_with_depth(supported_reorg_depth: u32) -> RocksDbWalletBuildOptions {
    RocksDbWalletBuildOptions {
        supported_reorg_depth,
        ..RocksDbWalletBuildOptions::for_local_tests()
    }
}

#[test]
fn a_target_above_the_canonical_settled_tip_is_refused_before_any_step() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    let mut fenced =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(3))?
            .store;
    for attempt in [
        fenced.advance_to_settled_fence(&canonical, BlockHeight::new(10), advance_options(2)?),
        fenced.advance_settled_step(&canonical, BlockHeight::new(10), advance_options(2)?),
    ] {
        assert!(matches!(
            attempt,
            Err(RocksDbWalletError::AdvanceTargetNotSettled {
                target_height: 10,
                canonical_settled_height: 9
            })
        ));
    }
    assert_eq!(fenced.fence().through().height.value(), 3);
    drop(fenced);
    assert_eq!(
        open_fenced(&wallet_path, &canonical)?
            .fence()
            .through()
            .height
            .value(),
        3
    );
    Ok(())
}

#[test]
fn a_ready_publication_without_rows_holds_to_the_logical_byte_limit() -> TestResult {
    let temporary = TempDir::new()?;
    // A freshly constructed canonical store has equal settled and visible tips.
    let canonical =
        construct_canonical(&temporary.path().join("canonical"), &chain(6, 0, u32::MAX))?;
    assert_eq!(
        canonical.ready_evidence().visible_tip,
        canonical.sequence_checkpoint().through()
    );
    let wallet_path = temporary.path().join("wallet");
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options(),
        BlockHeight::new(6),
    )?);

    let tiny = WalletFenceAdvanceOptions {
        max_transition_logical_bytes: NonZeroU64::MIN,
        ..advance_options(4)?
    };
    assert!(matches!(
        open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            tiny,
            &mut writer_authority(&canonical)
        ),
        Err(RocksDbWalletError::TransitionLogicalByteLimit { .. })
    ));
    let oversized = WalletFenceAdvanceOptions {
        max_transition_logical_bytes: NonZeroU64::new(
            zinder_wallet_rocksdb::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES + 1,
        )
        .ok_or("zero bytes")?,
        ..advance_options(4)?
    };
    assert!(matches!(
        open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            oversized,
            &mut writer_authority(&canonical)
        ),
        Err(RocksDbWalletError::InvalidTransitionLogicalByteLimit { .. })
    ));
    // Both refusals left the store FENCED at the canonical tip.
    let ready = open_fenced(&wallet_path, &canonical)?.advance_to_ready(
        &canonical,
        advance_options(4)?,
        &mut writer_authority(&canonical),
    )?;
    let direct = build_wallet_from_canonical(
        &canonical,
        temporary.path().join("wallet-direct"),
        options(),
    )?;
    assert_eq!(ready.ready_evidence(), direct.store.ready_evidence());
    Ok(())
}

#[test]
fn a_ready_handoff_longer_than_the_transition_block_limit_is_refused_while_fenced() -> TestResult {
    let temporary = TempDir::new()?;
    // A three-block window settles through block 8 and leaves two unsettled.
    let canonical = followed_canonical_with_window(&temporary, "canonical", 3)?;
    assert_eq!(canonical.sequence_checkpoint().through().height.value(), 8);
    let wallet_path = temporary.path().join("wallet");
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options_with_depth(3),
        BlockHeight::new(4),
    )?);
    assert!(matches!(
        open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            advance_options(1)?,
            &mut writer_authority(&canonical)
        ),
        Err(RocksDbWalletError::ReadyHandoffExceedsTransitionBlocks {
            unsettled_blocks: 2,
            max_transition_blocks: 1
        })
    ));
    let fenced = open_fenced(&wallet_path, &canonical)?;
    assert_eq!(fenced.fence().through().height.value(), 4);
    let ready = fenced.advance_to_ready(
        &canonical,
        advance_options(2)?,
        &mut writer_authority(&canonical),
    )?;
    let direct = build_wallet_from_canonical(
        &canonical,
        temporary.path().join("wallet-direct"),
        options_with_depth(3),
    )?;
    assert_eq!(ready.ready_evidence(), direct.store.ready_evidence());
    assert_eq!(ready.ready_evidence().row_counts.reorg_undo_count, 2);
    Ok(())
}

#[test]
fn a_handoff_adopts_the_writer_window_and_refuses_a_tail_deeper_than_a_shallower_one() -> TestResult
{
    let temporary = TempDir::new()?;
    let canonical = followed_canonical_with_window(&temporary, "canonical", 3)?;
    let wallet_path = temporary.path().join("wallet");
    let mut fenced = build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options_with_depth(1),
        BlockHeight::new(4),
    )?
    .store;
    assert!(matches!(
        fenced.raise_supported_reorg_depth(0),
        Err(RocksDbWalletError::ProjectionTransitionRejected { .. })
    ));
    // A writer that reports a window shallower than the view's unsettled
    // suffix cannot bind the wallet deep enough, so the handoff is refused.
    assert!(matches!(
        open_fenced_after(fenced, &wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            advance_options(4)?,
            &mut ShallowWindow(writer_authority(&canonical), 1)
        ),
        Err(RocksDbWalletError::ReadyHandoffExceedsUndoDepth {
            unsettled_blocks: 2,
            supported_reorg_depth: 1
        })
    ));
    fenced = open_fenced(&wallet_path, &canonical)?;
    assert_eq!(fenced.fence().through().height.value(), 4);
    assert_eq!(fenced.supported_reorg_depth(), 1);
    // The writer's own three-block window is adopted before READY.
    let ready = fenced.advance_to_ready(
        &canonical,
        advance_options(4)?,
        &mut writer_authority(&canonical),
    )?;
    let direct = build_wallet_from_canonical(
        &canonical,
        temporary.path().join("wallet-direct"),
        options_with_depth(3),
    )?;
    assert_eq!(ready.ready_evidence(), direct.store.ready_evidence());
    drop(ready);
    assert_eq!(open_following(&wallet_path)?.supported_reorg_depth(), 3);
    Ok(())
}

#[test]
fn a_short_tail_that_grows_after_the_handoff_fits_the_adopted_undo_depth() -> TestResult {
    let temporary = TempDir::new()?;
    let blocks = chain(8, 0, u32::MAX);
    // A fresh three-block-window store settles through its tip, so the
    // handoff sees no unsettled blocks.
    let canonical =
        construct_canonical_with_window(&temporary.path().join("canonical"), &blocks[..6], 3)?;
    let wallet_path = temporary.path().join("wallet");
    let fenced = build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options_with_depth(1),
        BlockHeight::new(6),
    )?
    .store;
    drop(fenced.advance_to_ready(
        &canonical,
        advance_options(4)?,
        &mut writer_authority(&canonical),
    )?);
    // Two appends leave two unsettled blocks, more than the depth the wallet
    // was built with; following them needs the adopted depth.
    drop(append_settling_a_window_behind(canonical, &blocks, 6, 3)?);
    follow_to_current_writer(&temporary, &wallet_path, "canonical-secondary-grown", 3)
}

#[test]
fn a_handoff_retains_its_event_while_the_writer_advances_and_prunes() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    // The handoff replays from a view pinned before the writer moves on.
    let pinned = open_secondary(&temporary, "canonical", "canonical-secondary-pinned")?;
    let pinned_event = pinned.ready_evidence().visible_event_sequence;
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&pinned, &wallet_path, options(), BlockHeight::new(3))?.store;
    let writer = append_blocks(canonical, &chain(12, 0, u32::MAX)[10..])?;
    assert!(writer.ready_evidence().visible_event_sequence > pinned_event);

    let mut authority = PruningWriter {
        inner: writer_authority(&writer),
        writer: &writer,
        release_retention_first: false,
    };
    let ready = fenced.advance_to_ready(&pinned, advance_options(2)?, &mut authority)?;
    assert_eq!(
        ready.ready_evidence().source_position.event_sequence,
        pinned_event
    );
    // Pruning after every step kept the published event retained.
    assert!(writer.canonical_event_retention_floor()? <= pinned_event);
    drop(ready);
    if let Some(lease) = authority.inner.retention_lease() {
        writer.release_projection_build_lease(lease)?;
    }
    drop(authority);
    drop(writer);
    follow_to_current_writer(&temporary, &wallet_path, "canonical-secondary-follow", 2)
}

#[test]
fn a_handoff_whose_retained_event_is_lost_stays_fenced() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let pinned = open_secondary(&temporary, "canonical", "canonical-secondary-pinned")?;
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&pinned, &wallet_path, options(), BlockHeight::new(3))?.store;
    let writer = append_blocks(canonical, &chain(12, 0, u32::MAX)[10..])?;

    // The retention lease disappears and the writer prunes past the event.
    let mut authority = PruningWriter {
        inner: writer_authority(&writer),
        writer: &writer,
        release_retention_first: true,
    };
    assert!(matches!(
        fenced.advance_to_ready(&pinned, advance_options(2)?, &mut authority),
        Err(RocksDbWalletError::ReadyHandoffRetention { .. })
    ));
    assert!(
        writer.canonical_event_retention_floor()? > pinned.ready_evidence().visible_event_sequence
    );
    assert!(matches!(
        open_following(&wallet_path),
        Err(RocksDbWalletError::StoreFenced { .. })
    ));
    Ok(())
}

#[test]
fn a_handoff_against_a_superseded_writer_is_refused_before_any_step() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    // The replacement writer agrees through the settled tip and records a
    // different visible tip for the same epoch.
    let replacement = followed_canonical(&temporary, "canonical-replacement", 0x7e, 10)?;
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(3))?
            .store;
    assert!(matches!(
        fenced.advance_to_ready(
            &canonical,
            advance_options(2)?,
            &mut writer_authority(&replacement)
        ),
        Err(RocksDbWalletError::ReadyHandoffNotAdmitted { .. })
    ));
    assert_eq!(
        open_fenced(&wallet_path, &canonical)?
            .fence()
            .through()
            .height
            .value(),
        3
    );
    assert_eq!(
        replacement.active_projection_build_lease(
            ProjectionBuildLeaseId::from_bytes([0x48; 16]),
            UnixTimestampMillis::now()
        )?,
        None
    );
    Ok(())
}

#[test]
fn a_retention_released_or_reclaimed_after_admission_leaves_a_durable_ready_store() -> TestResult {
    for reclaim in [false, true] {
        let temporary = TempDir::new()?;
        let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
        let wallet_path = temporary.path().join("wallet");
        let fenced = build_wallet_at_settled_fence(
            &canonical,
            &wallet_path,
            options(),
            BlockHeight::new(9),
        )?
        .store;
        // The retention is released or reclaimed after admission, before the
        // READY write, as a process pause past the margin would allow.
        let mut authority = LapsingAfterAdmission {
            inner: writer_authority(&canonical),
            writer: &canonical,
            reclaim,
        };
        assert!(
            matches!(
                fenced.advance_to_ready(&canonical, advance_options(2)?, &mut authority),
                Err(RocksDbWalletError::ReadyHandoffRetentionLapsed { .. })
            ),
            "reclaim={reclaim}"
        );
        // Durable READY is the documented outcome, and the error says so.
        assert_eq!(
            open_following(&wallet_path)?
                .ready_evidence()
                .source_position
                .tip,
            canonical.ready_evidence().visible_tip
        );
    }
    Ok(())
}

#[test]
fn a_handoff_whose_admitted_retention_is_shorter_than_the_margin_is_refused_while_fenced()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options(),
        BlockHeight::new(3),
    )?);
    let clock = UnixTimestampMillis::now();
    let mut authority = RocksDbCanonicalHandoffAuthority::new(
        &canonical,
        ProjectionBuildLeaseId::from_bytes([0x48; 16]),
        READY_HANDOFF_RETENTION_MARGIN.saturating_sub(Duration::from_secs(1)),
    )
    .with_lease_clock(move || clock);
    assert!(matches!(
        open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            advance_options(2)?,
            &mut authority
        ),
        Err(RocksDbWalletError::ReadyHandoffNotAdmitted { .. })
    ));
    // The settled steps landed, and the READY write did not.
    let fenced = open_fenced(&wallet_path, &canonical)?;
    assert_eq!(
        fenced.fence().through(),
        canonical.sequence_checkpoint().through()
    );
    assert_eq!(fenced.supported_reorg_depth(), REORG_WINDOW_BLOCKS);
    // A retention that covers the margin admits the same handoff.
    let ready = fenced.advance_to_ready(
        &canonical,
        advance_options(2)?,
        &mut RocksDbCanonicalHandoffAuthority::new(
            &canonical,
            ProjectionBuildLeaseId::from_bytes([0x49; 16]),
            READY_HANDOFF_RETENTION_MARGIN,
        )
        .with_lease_clock(move || clock),
    )?;
    assert_eq!(
        ready.ready_evidence().source_position.tip,
        canonical.ready_evidence().visible_tip
    );
    Ok(())
}

#[test]
fn a_retention_that_lapses_across_the_ready_write_leaves_a_durable_ready_store() -> TestResult {
    for kept_alive_elsewhere in [false, true] {
        let temporary = TempDir::new()?;
        let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
        let wallet_path = temporary.path().join("wallet");
        drop(build_wallet_at_settled_fence(
            &canonical,
            &wallet_path,
            options(),
            BlockHeight::new(9),
        )?);
        let clock = Rc::new(Cell::new(UnixTimestampMillis::now()));
        let lease_clock = Rc::clone(&clock);
        let mut authority = ClockPassesAdmission {
            inner: writer_authority(&canonical).with_lease_clock(move || lease_clock.get()),
            clock: Rc::clone(&clock),
            kept_alive_elsewhere,
        };
        assert!(
            matches!(
                open_fenced(&wallet_path, &canonical)?.advance_to_ready(
                    &canonical,
                    advance_options(2)?,
                    &mut authority
                ),
                Err(RocksDbWalletError::ReadyHandoffRetentionLapsed { .. })
            ),
            "kept_alive_elsewhere={kept_alive_elsewhere}"
        );
        // Durable READY is the documented outcome, and the error says so.
        assert_eq!(
            open_following(&wallet_path)?
                .ready_evidence()
                .source_position
                .tip,
            canonical.ready_evidence().visible_tip
        );
    }
    Ok(())
}

/// Moves the lease clock to the admitted expiry right after admission, as if
/// the READY write outlasted the retention.
///
/// With `kept_alive_elsewhere`, a renewal the handoff did not make keeps the
/// lease live past that expiry, so only the lease-clock comparison shows that
/// the handoff's own admitted retention ended before it confirmed the write.
struct ClockPassesAdmission<'writer> {
    inner: RocksDbCanonicalHandoffAuthority<'writer>,
    clock: Rc<Cell<UnixTimestampMillis>>,
    kept_alive_elsewhere: bool,
}

impl WalletReadyHandoffAuthority for ClockPassesAdmission<'_> {
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError> {
        self.inner.reorg_window_blocks()
    }
    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.inner.retain_event(network, source)
    }
    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        self.inner.renew_retention()
    }
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        let admitted = self.inner.admit_ready(network, source)?;
        let expiry = admitted.retained_until.value();
        if self.kept_alive_elsewhere {
            self.clock
                .set(UnixTimestampMillis::new(expiry.saturating_sub(1)));
            self.inner.renew_retention()?;
        }
        self.clock.set(UnixTimestampMillis::new(expiry));
        Ok(admitted)
    }
}

#[test]
fn a_final_admission_whose_renewal_returns_after_expiry_is_refused_while_fenced() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options(),
        BlockHeight::new(9),
    )?);
    let mut authority = StallsRenewal::new(&canonical, StalledRenewal::FinalAdmission);
    assert!(matches!(
        open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            advance_options(2)?,
            &mut authority
        ),
        Err(RocksDbWalletError::ReadyHandoffNotAdmitted { .. })
    ));
    assert!(matches!(
        open_following(&wallet_path),
        Err(RocksDbWalletError::StoreFenced { .. })
    ));
    assert_eq!(
        open_fenced(&wallet_path, &canonical)?.fence().through(),
        canonical.sequence_checkpoint().through()
    );
    Ok(())
}

#[test]
fn a_post_write_renewal_that_returns_after_expiry_is_reported_on_a_durable_ready_store()
-> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let wallet_path = temporary.path().join("wallet");
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options(),
        BlockHeight::new(9),
    )?);
    let mut authority = StallsRenewal::new(&canonical, StalledRenewal::AfterReadyWrite);
    assert!(matches!(
        open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            advance_options(2)?,
            &mut authority
        ),
        Err(RocksDbWalletError::ReadyHandoffRetentionLapsed { .. })
    ));
    // Durable READY is the documented outcome, and the error says so.
    assert_eq!(
        open_following(&wallet_path)?
            .ready_evidence()
            .source_position
            .tip,
        canonical.ready_evidence().visible_tip
    );
    Ok(())
}

/// Which retention renewal [`StallsRenewal`] stalls.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StalledRenewal {
    FinalAdmission,
    AfterReadyWrite,
}

/// Stalls one retention renewal until the lease it renews has expired.
///
/// The lease clock holds still until a stall is armed. Its next reading, the
/// one a renewal takes before the writer renews, returns the current time and
/// moves the clock to the lease's expiry, so the writer accepts the renewal
/// and the renewal returns at that expiry.
struct StallsRenewal<'writer> {
    inner: RocksDbCanonicalHandoffAuthority<'writer>,
    stall: Rc<Cell<Option<UnixTimestampMillis>>>,
    stalled: StalledRenewal,
    admitted: bool,
}

impl<'writer> StallsRenewal<'writer> {
    fn new(writer: &'writer RocksDbCanonicalStore, stalled: StalledRenewal) -> Self {
        let clock = Rc::new(Cell::new(UnixTimestampMillis::now()));
        let stall = Rc::new(Cell::new(None));
        let lease_stall = Rc::clone(&stall);
        Self {
            inner: writer_authority(writer).with_lease_clock(move || {
                let now = clock.get();
                if let Some(stalled_until) = lease_stall.take() {
                    clock.set(stalled_until);
                }
                now
            }),
            stall,
            stalled,
            admitted: false,
        }
    }

    fn arm(&self) -> Result<(), RocksDbWalletError> {
        let lease =
            self.inner
                .retention_lease()
                .ok_or(RocksDbWalletError::ReadyHandoffNotAdmitted {
                    reason: "no retention to stall",
                })?;
        self.stall.set(Some(lease.expires_at()));
        Ok(())
    }
}

impl WalletReadyHandoffAuthority for StallsRenewal<'_> {
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError> {
        self.inner.reorg_window_blocks()
    }
    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.inner.retain_event(network, source)
    }
    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        if self.admitted && self.stalled == StalledRenewal::AfterReadyWrite {
            self.arm()?;
        }
        self.inner.renew_retention()
    }
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        if self.stalled == StalledRenewal::FinalAdmission {
            self.arm()?;
        }
        let admitted = self.inner.admit_ready(network, source)?;
        self.admitted = true;
        Ok(admitted)
    }
}

#[test]
fn the_undo_depth_binding_holds_to_the_logical_byte_limit() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = followed_canonical_with_window(&temporary, "canonical", 3)?;
    let wallet_path = temporary.path().join("wallet");
    // Fenced at the settled tip, so the READY write that records the deeper
    // depth is the only transition.
    drop(build_wallet_at_settled_fence(
        &canonical,
        &wallet_path,
        options_with_depth(1),
        canonical.sequence_checkpoint().through().height,
    )?);
    for (limit, refused_as_invalid) in [
        (NonZeroU64::MIN, false),
        (
            NonZeroU64::new(
                zinder_wallet_rocksdb::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES + 1,
            )
            .ok_or("zero bytes")?,
            true,
        ),
    ] {
        let limited = WalletFenceAdvanceOptions {
            max_transition_logical_bytes: limit,
            ..advance_options(4)?
        };
        let refusal = open_fenced(&wallet_path, &canonical)?.advance_to_ready(
            &canonical,
            limited,
            &mut writer_authority(&canonical),
        );
        if refused_as_invalid {
            assert!(matches!(
                refusal,
                Err(RocksDbWalletError::InvalidTransitionLogicalByteLimit { .. })
            ));
        } else {
            assert!(matches!(
                refusal,
                Err(RocksDbWalletError::TransitionLogicalByteLimit { .. })
            ));
        }
        assert_eq!(
            open_fenced(&wallet_path, &canonical)?.supported_reorg_depth(),
            1
        );
    }
    Ok(())
}

/// Loses the retention right after admission: by expiry and pruning, or by
/// another acquisition that reclaims the lease identity.
struct LapsingAfterAdmission<'writer> {
    inner: RocksDbCanonicalHandoffAuthority<'writer>,
    writer: &'writer RocksDbCanonicalStore,
    reclaim: bool,
}

impl WalletReadyHandoffAuthority for LapsingAfterAdmission<'_> {
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError> {
        self.inner.reorg_window_blocks()
    }
    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.inner.retain_event(network, source)
    }
    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        self.inner.renew_retention()
    }
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        let admitted = self.inner.admit_ready(network, source)?;
        let store_error = |source| RocksDbWalletError::ReadyHandoffRetention { source };
        let lease =
            self.inner
                .retention_lease()
                .ok_or(RocksDbWalletError::ReadyHandoffNotAdmitted {
                    reason: "admission left no retention lease",
                })?;
        let now = UnixTimestampMillis::now();
        if self.reclaim {
            self.writer
                .acquire_projection_build_lease(
                    zinder_store::ProjectionBuildLease::new(
                        lease.id(),
                        lease.anchor(),
                        lease.expires_at(),
                    ),
                    now,
                )
                .map_err(store_error)?;
        } else {
            self.writer
                .release_projection_build_lease(lease)
                .map_err(store_error)?;
        }
        Ok(admitted)
    }
}

#[test]
fn a_handoff_against_a_writer_that_settles_elsewhere_is_refused() -> TestResult {
    let temporary = TempDir::new()?;
    // Both stores follow the same blocks and record the same epochs, events,
    // and visible tip, but the writer's three-block window settles through
    // block 8 while the view's two-block window settles through block 9.
    let view = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let writer = followed_canonical_with_window(&temporary, "canonical-three-block-window", 3)?;
    assert_eq!(
        view.ready_evidence().visible_tip,
        writer.ready_evidence().visible_tip
    );
    assert_eq!(
        view.ready_evidence().visible_event_sequence,
        writer.ready_evidence().visible_event_sequence
    );
    assert_ne!(view.sequence_checkpoint(), writer.sequence_checkpoint());
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&view, &wallet_path, options(), BlockHeight::new(3))?.store;
    assert!(matches!(
        fenced.advance_to_ready(&view, advance_options(2)?, &mut writer_authority(&writer)),
        Err(RocksDbWalletError::ReadyHandoffNotAdmitted { .. })
    ));
    // The refusal records neither the writer's deeper window nor a step.
    let fenced = open_fenced(&wallet_path, &view)?;
    assert_eq!(fenced.fence().through().height.value(), 3);
    assert_eq!(fenced.supported_reorg_depth(), REORG_WINDOW_BLOCKS);
    // A retry against the view's own writer becomes READY at its window,
    // which the projector's depth check accepts.
    drop(fenced.advance_to_ready(&view, advance_options(2)?, &mut writer_authority(&view))?);
    let mut following = open_following(&wallet_path)?;
    following.raise_supported_reorg_depth(view.reorg_policy().reorg_window_blocks())?;
    assert_eq!(following.supported_reorg_depth(), REORG_WINDOW_BLOCKS);
    Ok(())
}

#[test]
fn a_handoff_against_a_writer_with_other_facts_at_the_same_position_is_refused() -> TestResult {
    let temporary = TempDir::new()?;
    // Both stores record the same epochs, events, and visible and settled
    // tips, but block 8 pays a different value on the writer, so the two
    // histories differ only in their sequence digest.
    let view = followed_canonical(&temporary, "canonical", 0, u32::MAX)?;
    let mut blocks = chain(10, 0, u32::MAX);
    blocks[7].transactions[0]
        .transparent_outputs
        .get_mut(1)
        .ok_or("block 8 pays two outputs")?
        .value_zat += 1_000;
    let writer = construct_canonical(
        &temporary.path().join("canonical-other-facts"),
        &blocks[..6],
    )?;
    let writer = append_blocks(writer, &blocks[6..])?;
    let (view_fence, writer_fence) = (view.event_fence(), writer.event_fence());
    assert_eq!(view_fence.chain_epoch_id(), writer_fence.chain_epoch_id());
    assert_eq!(
        view_fence.chain_event_sequence(),
        writer_fence.chain_event_sequence()
    );
    assert_eq!(view_fence.visible_tip(), writer_fence.visible_tip());
    assert_eq!(
        view.sequence_checkpoint().through(),
        writer.sequence_checkpoint().through()
    );
    assert_ne!(view_fence.sequence_digest(), writer_fence.sequence_digest());
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&view, &wallet_path, options(), BlockHeight::new(3))?.store;
    assert!(matches!(
        fenced.advance_to_ready(&view, advance_options(2)?, &mut writer_authority(&writer)),
        Err(RocksDbWalletError::ReadyHandoffNotAdmitted { .. })
    ));
    assert_eq!(
        open_fenced(&wallet_path, &view)?
            .fence()
            .through()
            .height
            .value(),
        3
    );
    Ok(())
}

/// Reports a writer window other than the store's own, delegating the rest.
struct ShallowWindow<'writer>(RocksDbCanonicalHandoffAuthority<'writer>, u32);

impl WalletReadyHandoffAuthority for ShallowWindow<'_> {
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError> {
        Ok(self.1)
    }
    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.0.retain_event(network, source)
    }
    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        self.0.renew_retention()
    }
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        self.0.admit_ready(network, source)
    }
}

/// Prunes the writer's event history to its newest event before every renewal.
struct PruningWriter<'writer> {
    inner: RocksDbCanonicalHandoffAuthority<'writer>,
    writer: &'writer RocksDbCanonicalStore,
    release_retention_first: bool,
}

impl WalletReadyHandoffAuthority for PruningWriter<'_> {
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError> {
        self.inner.reorg_window_blocks()
    }
    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.inner.retain_event(network, source)
    }
    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        let store_error = |source| RocksDbWalletError::ReadyHandoffRetention { source };
        if self.release_retention_first
            && let Some(lease) = self.inner.retention_lease()
        {
            self.writer
                .release_projection_build_lease(lease)
                .map_err(store_error)?;
        }
        self.writer
            .prune_canonical_events_before(
                self.writer.ready_evidence().visible_event_sequence,
                UnixTimestampMillis::now(),
            )
            .map_err(store_error)?;
        self.inner.renew_retention()
    }
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        self.inner.admit_ready(network, source)
    }
}

fn open_following(wallet_path: &Path) -> Result<RocksDbWalletFollowingStore, RocksDbWalletError> {
    RocksDbWalletStore::open_ready_for_following(
        wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )
}

/// Follows the wallet to the current canonical writer and requires the same
/// logical evidence as a cold READY build there.
fn follow_to_current_writer(
    temporary: &TempDir,
    wallet_path: &Path,
    secondary_name: &str,
    reorg_window_blocks: u32,
) -> TestResult {
    let secondary = RocksDbCanonicalSecondary::open_ready(
        temporary.path().join("canonical"),
        temporary.path().join(secondary_name),
        &inactive_upgrade_activations()?,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(reorg_window_blocks)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let mut following = open_following(wallet_path)?;
    let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
    let cursor = source.source_position().event_cursor.as_bytes();
    let events = secondary.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(&cursor),
        NonZeroU32::new(64).ok_or("zero page")?,
    ))?;
    let target = secondary.event_fence();
    let replay = zinder_core::BlockHeightRange::inclusive(
        source
            .source_position()
            .tip
            .height
            .next()
            .ok_or("tip has no successor")?,
        target.visible_tip().height,
    );
    following.reconcile_canonical_event_sequence(
        source,
        &events,
        target,
        secondary.ready_evidence().sequence_checkpoint.through(),
        None,
        replay,
        transition_bytes()?,
        secondary.scan_canonical_replay_range(replay)?,
    )?;
    let cold = build_wallet_from_canonical(
        &secondary,
        temporary.path().join(format!("{secondary_name}-cold")),
        options_with_depth(reorg_window_blocks),
    )?;
    let followed = following.into_ready_store(cold.report.canonical_source_identity())?;
    assert_eq!(followed.ready_evidence(), cold.store.ready_evidence());
    Ok(())
}

fn open_fenced_after(
    previous: RocksDbWalletFencedStore,
    wallet_path: &Path,
    canonical: &RocksDbCanonicalStore,
) -> Result<RocksDbWalletFencedStore, RocksDbWalletError> {
    drop(previous);
    open_fenced(wallet_path, canonical)
}

fn writer_authority(writer: &RocksDbCanonicalStore) -> RocksDbCanonicalHandoffAuthority<'_> {
    RocksDbCanonicalHandoffAuthority::new(
        writer,
        ProjectionBuildLeaseId::from_bytes([0x48; 16]),
        Duration::from_secs(3_600),
    )
}

fn open_primary_at(root: &Path) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    Ok(RocksDbCanonicalStore::open_ready(
        root.join("canonical"),
        &inactive_upgrade_activations()?,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        RocksDbResourceBudget::for_local_tests(),
    )?)
}
