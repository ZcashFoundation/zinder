//! Unconfirmed FENCED publications, driven by an injected readback failure.

use std::{
    num::{NonZeroU32, NonZeroU64},
    path::Path,
    time::Duration,
};

use tempfile::TempDir;
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, CanonicalBlockFacts,
    CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion, ChainTipMetadata,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlockArtifact, CompactChainMetadata,
    ConsensusBranchId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
    SerializedBytesDigest, UnixTimestampMillis, encode_canonical_block_replay,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalLiveAppend, CanonicalReorgPolicy,
    CanonicalStoreBuildPlan, ProjectionBuildLeaseId, RawBlobRetention, RocksDbCanonicalBuilder,
    RocksDbCanonicalStore, RocksDbResourceBudget,
};

use crate::{
    RocksDbCanonicalHandoffAuthority, RocksDbWalletBuildOptions, RocksDbWalletError,
    RocksDbWalletFencedStore, RocksDbWalletStore, WalletFenceAdvanceOptions,
    build_wallet_at_settled_fence, transition::fail_next_publication_confirmation,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const REORG_WINDOW_BLOCKS: u32 = 2;

fn activations() -> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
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
    .zip(1_u32..)
    .map(|(name, branch_id)| NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(branch_id),
        activation_height: BlockHeight::new(99 + branch_id),
        name: name.to_owned(),
    })
    .collect();
    NetworkUpgradeActivations::new(Network::ZcashRegtest, activations)
}

fn block_hash(height: u32) -> BlockHash {
    if height == 0 {
        return Network::ZcashRegtest.genesis_hash();
    }
    let mut hash = [0xb5; 32];
    hash[..4].copy_from_slice(&height.to_be_bytes());
    BlockHash::from_bytes(hash)
}

/// An empty block at `height`, linked to the previous fixture block.
fn build_block(height: u32, is_tip: bool) -> CanonicalBuildBlock {
    let block = BlockId::new(BlockHeight::new(height), block_hash(height));
    let parent = block_hash(height - 1);
    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            block.height,
            block.hash,
            parent,
            [0; 32],
            [0; 32],
            i64::from(height),
            0,
            [0; 32],
            0,
            0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
            &block.hash.as_bytes(),
        ),
        transactions: Vec::new(),
    };
    let replay_envelope = encode_canonical_block_replay(
        &facts,
        CanonicalBlockReplayFormatVersion::V1,
        CanonicalBlockFactsDigestVersion::V1,
    );
    CanonicalBuildBlock {
        facts,
        replay_envelope,
        compact_block: CompactBlockArtifact::empty(
            block,
            parent,
            height,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        ),
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint: is_tip.then(|| {
            CommitmentTreeCheckpoint::new(block, height, CommitmentTreeFrontiers::default())
        }),
        transaction_blobs: Vec::new(),
        block_blob: None,
    }
}

/// Builds a canonical store through `constructed` and appends through `tip`,
/// settling each append one block below the new tip.
fn canonical_store(
    root: &Path,
    constructed: u32,
    tip: u32,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let activations = activations()?;
    let construction_tip = BlockId::new(BlockHeight::new(constructed), block_hash(constructed));
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        root.join("canonical"),
        CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            construction_tip,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        )?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    builder.bulk_load_blocks(
        &activations,
        (1..=constructed)
            .map(|height| Ok::<_, std::io::Error>(build_block(height, height == constructed))),
    )?;
    builder.load_subtree_roots(std::iter::empty())?;
    builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
        construction_tip,
        constructed,
        CommitmentTreeFrontiers::default(),
    ))?;
    let validated = builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        construction_tip,
        UnixTimestampMillis::new(1_750_000_000_000),
    ))?;
    let mut canonical = validated.publish_baseline(publication)?;
    for height in constructed + 1..=tip {
        let fence = canonical.event_fence();
        canonical = canonical
            .commit_live_append(
                CanonicalLiveAppend::new(
                    fence,
                    build_block(height, true),
                    Vec::new(),
                    fence.visible_tip(),
                    UnixTimestampMillis::new(1_750_000_000_000 + u64::from(height)),
                ),
                &activations,
            )?
            .0;
    }
    Ok(canonical)
}

fn options() -> RocksDbWalletBuildOptions {
    RocksDbWalletBuildOptions {
        supported_reorg_depth: REORG_WINDOW_BLOCKS,
        ..RocksDbWalletBuildOptions::for_local_tests()
    }
}

fn advance_options() -> Result<WalletFenceAdvanceOptions, Box<dyn std::error::Error>> {
    Ok(WalletFenceAdvanceOptions {
        max_transition_blocks: NonZeroU32::new(2).ok_or("zero blocks")?,
        ..WalletFenceAdvanceOptions::new(NonZeroU64::new(512 * 1024 * 1024).ok_or("zero bytes")?)
    })
}

fn authority(writer: &RocksDbCanonicalStore) -> RocksDbCanonicalHandoffAuthority<'_> {
    RocksDbCanonicalHandoffAuthority::new(
        writer,
        ProjectionBuildLeaseId::from_bytes([0x48; 16]),
        Duration::from_secs(3_600),
    )
}

fn open_following(
    wallet_path: &Path,
) -> Result<crate::RocksDbWalletFollowingStore, RocksDbWalletError> {
    RocksDbWalletStore::open_ready_for_following(
        wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )
}

#[test]
fn an_unconfirmed_settled_step_stales_the_handle_while_disk_holds_the_new_fence() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = canonical_store(temporary.path(), 6, 10)?;
    let wallet_path = temporary.path().join("wallet");
    let mut fenced =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(3))?
            .store;

    fail_next_publication_confirmation();
    assert!(matches!(
        fenced.advance_settled_step(&canonical, BlockHeight::new(9), advance_options()?),
        Err(RocksDbWalletError::PublicationUnconfirmed { .. })
    ));
    // The handle no longer trusts its in-memory fence, including for a
    // target its stale fence already reaches and a depth it already has.
    assert!(matches!(
        fenced.advance_settled_step(&canonical, BlockHeight::new(9), advance_options()?),
        Err(RocksDbWalletError::FencedHandleStale)
    ));
    assert!(matches!(
        fenced.advance_to_settled_fence(&canonical, BlockHeight::new(3), advance_options()?),
        Err(RocksDbWalletError::FencedHandleStale)
    ));
    assert!(matches!(
        fenced.advance_settled_step(&canonical, BlockHeight::new(3), advance_options()?),
        Err(RocksDbWalletError::FencedHandleStale)
    ));
    assert!(matches!(
        fenced.raise_supported_reorg_depth(REORG_WINDOW_BLOCKS),
        Err(RocksDbWalletError::FencedHandleStale)
    ));
    assert_eq!(fenced.fence().through().height.value(), 3);
    drop(fenced);

    // The write itself landed: a reopened handle sees the step's fence.
    let reopened = RocksDbWalletFencedStore::open(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
        &canonical,
    )?;
    assert_eq!(reopened.fence().through().height.value(), 5);
    Ok(())
}

#[test]
fn an_unconfirmed_ready_handoff_leaves_a_durable_ready_store_to_reopen() -> TestResult {
    let temporary = TempDir::new()?;
    let canonical = canonical_store(temporary.path(), 6, 10)?;
    let settled = canonical.sequence_checkpoint().through().height;
    let wallet_path = temporary.path().join("wallet");
    let fenced = build_wallet_at_settled_fence(&canonical, &wallet_path, options(), settled)?.store;

    fail_next_publication_confirmation();
    assert!(matches!(
        fenced.advance_to_ready(&canonical, advance_options()?, &mut authority(&canonical)),
        Err(RocksDbWalletError::PublicationUnconfirmed { .. })
    ));
    assert!(matches!(
        RocksDbWalletFencedStore::open(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
            &canonical,
        ),
        Err(RocksDbWalletError::AdmissionChanged { .. })
    ));
    let ready = open_following(&wallet_path)?;
    assert_eq!(
        ready.ready_evidence().source_position.tip,
        canonical.ready_evidence().visible_tip
    );
    Ok(())
}

#[test]
fn an_unconfirmed_control_only_ready_publication_leaves_a_durable_ready_store() -> TestResult {
    let temporary = TempDir::new()?;
    // A freshly constructed store settles through its visible tip, so the
    // READY publication writes only the control record.
    let canonical = canonical_store(temporary.path(), 6, 6)?;
    let wallet_path = temporary.path().join("wallet");
    let fenced =
        build_wallet_at_settled_fence(&canonical, &wallet_path, options(), BlockHeight::new(6))?
            .store;

    fail_next_publication_confirmation();
    assert!(matches!(
        fenced.advance_to_ready(&canonical, advance_options()?, &mut authority(&canonical)),
        Err(RocksDbWalletError::PublicationUnconfirmed { .. })
    ));
    let ready = open_following(&wallet_path)?;
    assert_eq!(
        ready.ready_evidence().source_position.tip,
        canonical.ready_evidence().visible_tip
    );
    Ok(())
}
