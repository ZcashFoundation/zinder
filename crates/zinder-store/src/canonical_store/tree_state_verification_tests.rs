//! Verifying the stored checkpoints of a published store.
//!
//! The test store settles at height 120 below its tip at 150 and holds a
//! checkpoint at every height through 100 once densified, so the settled rows
//! are heights 0 through 100. Sapling activates at 2, Orchard at 6, and
//! Ironwood at 10, and every tree stays empty. Each block's time is its
//! height, as is the time of genesis, the history predecessor. Each test
//! changes the store through its primary and verifies it through a
//! [`RocksDbTreeStateVerifier`] opened on that primary.

use std::num::NonZeroU32;

use rust_rocksdb::statistics::Ticker;
use tempfile::TempDir;
use zinder_core::{
    BlockHeight, BlockHeightRange, CommitmentTreeFrontier, CommitmentTreeFrontiers, Network,
    NetworkUpgradeActivations, ShieldedProtocol,
};

use super::{
    CanonicalReorgPolicy, RocksDbCanonicalStore, RocksDbTreeStateVerifier,
    TreeStateCheckpointMismatch, TreeStateCheckpointMismatchKind,
    TreeStateCheckpointRowVerification, TreeStateCheckpointSelection,
    TreeStateCheckpointVerification,
    block_load::{encode_block_position, encode_tree_state_checkpoint},
    live_replacement_tests::published_store,
    publication::column_family,
    rocksdb::{BLOCK_HEADER_COLUMN_FAMILY, TREE_STATE_CHECKPOINT_COLUMN_FAMILY},
    secondary_tests::{compact_away_rows_in, split_rows_into_bottom_level_files, table_file_path},
    test_network_upgrade_activations,
};
use crate::{RawBlobRetention, RocksDbResourceBudget};

const TIP_HEIGHT: u32 = 150;
const SETTLED_HEIGHT: u32 = 120;
const SETTLED_ROWS: u32 = 101;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn every_settled_row_of_an_intact_store_verifies() -> TestResult {
    let temporary = TempDir::new()?;
    let _store = densified_store(&temporary)?;

    let verification = verify_all(&temporary)?;

    assert_eq!(verification.mismatch, None);
    assert_eq!(verification.verified_rows, SETTLED_ROWS);
    assert!(verification.reached_settled_tip);
    assert_eq!(verification.next_from, BlockHeight::new(101));
    Ok(())
}

#[test]
fn a_bounded_verification_reports_where_the_next_one_continues() -> TestResult {
    let temporary = TempDir::new()?;
    let _store = densified_store(&temporary)?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;

    let first =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(40)?, &activations)?;
    let second =
        verifier.verify_tree_state_checkpoints(first.next_from, rows(40)?, &activations)?;
    let third =
        verifier.verify_tree_state_checkpoints(second.next_from, rows(40)?, &activations)?;

    assert_eq!(
        (
            first.verified_rows,
            first.next_from,
            first.reached_settled_tip
        ),
        (40, BlockHeight::new(40), false)
    );
    assert_eq!(
        (
            second.verified_rows,
            second.next_from,
            second.reached_settled_tip
        ),
        (40, BlockHeight::new(80), false)
    );
    assert_eq!(
        (third.verified_rows, third.reached_settled_tip),
        (SETTLED_ROWS - 80, true)
    );
    Ok(())
}

#[test]
fn a_row_whose_frontier_does_not_derive_its_stored_root_is_a_mismatch_of_that_pool() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let height = BlockHeight::new(50);
    corrupt_sapling_root(&store, height)?;

    let verification = verify_all(&temporary)?;

    let mismatch = verification
        .mismatch
        .ok_or("a row with a wrong root must fail")?;
    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (
            height,
            TreeStateCheckpointMismatchKind::Row,
            Some(ShieldedProtocol::Sapling)
        )
    );
    assert!(
        mismatch.reason.contains("root does not match"),
        "{}",
        mismatch.reason
    );
    assert_eq!(verification.verified_rows, 50);
    assert_eq!(verification.next_from, height);
    assert!(!verification.reached_settled_tip);
    // Serving checks only the framing, so it reads the row as stored.
    assert!(store.tree_state_checkpoint_at_or_before(height)?.is_some());
    Ok(())
}

#[test]
fn a_row_whose_frontiers_differ_from_the_active_pools_is_a_mismatch_of_that_pool() -> TestResult {
    let empty = |protocol| Some(CommitmentTreeFrontier::empty(protocol));
    for (height, frontiers, pool, reason) in [
        (
            100,
            CommitmentTreeFrontiers::from_validated_parts(
                empty(ShieldedProtocol::Sapling),
                empty(ShieldedProtocol::Orchard),
                None,
            )?,
            ShieldedProtocol::Ironwood,
            "the checkpoint has no frontier for the Ironwood pool although it is active",
        ),
        (
            5,
            CommitmentTreeFrontiers::from_validated_parts(
                empty(ShieldedProtocol::Sapling),
                empty(ShieldedProtocol::Orchard),
                None,
            )?,
            ShieldedProtocol::Orchard,
            "the checkpoint carries a frontier for the Orchard pool before it activates",
        ),
    ] {
        let temporary = TempDir::new()?;
        let store = densified_store(&temporary)?;
        let height = BlockHeight::new(height);
        replace_row(
            &store,
            height,
            &encode_tree_state_checkpoint(height.value(), &frontiers),
        )?;

        let verification = verify_all(&temporary)?;

        assert_eq!(
            verification.mismatch,
            Some(TreeStateCheckpointMismatch {
                height,
                kind: TreeStateCheckpointMismatchKind::Row,
                pool: Some(pool),
                reason: reason.to_owned(),
            })
        );
    }
    Ok(())
}

#[test]
fn a_row_that_fails_outside_any_frontier_is_a_mismatch_without_a_pool() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let height = BlockHeight::new(7);
    replace_row(&store, height, &[0, 0])?;

    let verification = verify_all(&temporary)?;

    let mismatch = verification.mismatch.ok_or("a truncated row must fail")?;
    assert_eq!((mismatch.height, mismatch.pool), (height, None));
    Ok(())
}

/// A row whose only change is its block time is a mismatch without a pool,
/// both at a height with a canonical header and at the history predecessor,
/// whose block time the build plan holds.
#[test]
fn a_row_whose_block_time_differs_from_its_block_is_a_mismatch_without_a_pool() -> TestResult {
    let heights = [BlockHeight::new(50), BlockHeight::new(0)];
    let mut found = Vec::new();
    for height in heights {
        let temporary = TempDir::new()?;
        let store = densified_store(&temporary)?;
        flip_block_time_bit(&store, height)?;

        let verification = verify_all(&temporary)?;

        found.push((
            verification.mismatch,
            verification.verified_rows,
            verification.next_from,
        ));
    }

    assert_eq!(
        found,
        heights.map(|height| (Some(block_time_mismatch(height)), height.value(), height))
    );
    Ok(())
}

/// A row recorded as damaged that still carries another block time stays a
/// mismatch when it is verified at its height, so a restart does not clear
/// that damage.
#[test]
fn a_row_verified_at_its_height_fails_when_only_its_block_time_differs() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let height = BlockHeight::new(50);
    flip_block_time_bit(&store, height)?;
    let verifier = open_verifier(&temporary)?;

    assert_eq!(
        verifier.verify_tree_state_checkpoint_at(height, &activations()?)?,
        TreeStateCheckpointRowVerification::Mismatch(block_time_mismatch(height))
    );
    Ok(())
}

/// A settled row above the history predecessor has a canonical header, so a
/// row without one is a mismatch, not a row that skips the block-time check.
#[test]
fn a_row_whose_block_has_no_header_is_a_mismatch_without_a_pool() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let height = BlockHeight::new(30);
    let family = column_family(&store.bounded_open.db, BLOCK_HEADER_COLUMN_FAMILY)?;
    store
        .bounded_open
        .db
        .delete_cf(&family, encode_block_position(height))?;
    let expected = TreeStateCheckpointMismatch {
        height,
        kind: TreeStateCheckpointMismatchKind::Row,
        pool: None,
        reason: "no canonical block header is stored at the checkpoint's height".to_owned(),
    };

    let verification = verify_all(&temporary)?;
    let at_height =
        open_verifier(&temporary)?.verify_tree_state_checkpoint_at(height, &activations()?)?;

    assert_eq!(verification.mismatch, Some(expected.clone()));
    assert_eq!(
        at_height,
        TreeStateCheckpointRowVerification::Mismatch(expected)
    );
    Ok(())
}

/// A header that does not decode is damage at the row whose block time it
/// checks, so verification reports it instead of stopping there on every
/// retry and never verifying a row above it.
#[test]
fn a_row_whose_header_does_not_decode_is_a_mismatch_without_a_pool() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let height = BlockHeight::new(30);
    let family = column_family(&store.bounded_open.db, BLOCK_HEADER_COLUMN_FAMILY)?;
    store
        .bounded_open
        .db
        .put_cf(&family, encode_block_position(height), [0xff; 3])?;

    assert_header_damage_at(&temporary, height, "does not decode")
}

/// A header in a table block that fails its checksum is damage at the row
/// whose block time it checks, as a corrupt checkpoint block is.
#[test]
fn a_row_whose_header_block_is_corrupt_is_a_mismatch_without_a_pool() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    split_rows_into_bottom_level_files(&store.bounded_open.db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let height = BlockHeight::new(30);
    corrupt_table_file_holding(&store, BLOCK_HEADER_COLUMN_FAMILY, height)?;

    assert_header_damage_at(&temporary, height, "block_header block")
}

/// One row is verified by its exact height, which is how a restart checks a
/// row it recorded as damaged.
///
/// A missing row is reported apart from an intact one, so a row that
/// disappeared is never mistaken for one that was repaired.
#[test]
fn a_row_verified_at_its_height_is_intact_absent_or_a_mismatch() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let damaged = BlockHeight::new(7);
    let removed = BlockHeight::new(60);
    replace_row(&store, damaged, &[0, 0])?;
    let family = column_family(&store.bounded_open.db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    store
        .bounded_open
        .db
        .delete_cf(&family, encode_block_position(removed))?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;

    assert_eq!(
        verifier.verify_tree_state_checkpoint_at(BlockHeight::new(50), &activations)?,
        TreeStateCheckpointRowVerification::Intact
    );
    assert_eq!(
        verifier.verify_tree_state_checkpoint_at(removed, &activations)?,
        TreeStateCheckpointRowVerification::Absent
    );
    let TreeStateCheckpointRowVerification::Mismatch(mismatch) =
        verifier.verify_tree_state_checkpoint_at(damaged, &activations)?
    else {
        return Err("a truncated row must fail at its height".into());
    };
    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (damaged, TreeStateCheckpointMismatchKind::Row, None)
    );
    Ok(())
}

/// A key that extends a height key is found again from its reported height.
///
/// Such a key sorts between two heights, so a restart that resumes at the
/// reported height finds the damage instead of skipping it.
#[test]
fn a_key_extending_a_height_key_is_found_again_from_its_reported_height() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    put_extended_key(&store, BlockHeight::new(40))?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;

    let first =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    let at_limit =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(41)?, &activations)?;
    assert_eq!(at_limit, first);
    let mismatch = first
        .mismatch
        .ok_or("a key that is not a height must fail")?;
    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (
            BlockHeight::new(41),
            TreeStateCheckpointMismatchKind::UnreadableEntry,
            None
        )
    );
    assert_eq!(first.verified_rows, 41);

    let again =
        verifier.verify_tree_state_checkpoints(mismatch.height, rows(1_000)?, &activations)?;
    assert_eq!(
        again.mismatch.map(|mismatch| mismatch.height),
        Some(BlockHeight::new(41))
    );
    assert_eq!(again.verified_rows, 0);
    Ok(())
}

/// A table block that fails its checksum is damage, reported like a row that
/// fails a check, even when an earlier pass read the same block intact.
#[test]
fn a_corrupt_table_block_is_a_mismatch_even_after_an_intact_pass() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    split_rows_into_bottom_level_files(
        &store.bounded_open.db,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
    )?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;
    let intact =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    assert_eq!(intact.mismatch, None);

    let corrupted_height = BlockHeight::new(50);
    corrupt_table_file_holding(
        &store,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
        corrupted_height,
    )?;
    let verification =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;

    let mismatch = verification
        .mismatch
        .ok_or("a corrupt table block must fail verification")?;
    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (
            corrupted_height,
            TreeStateCheckpointMismatchKind::UnreadableEntry,
            None
        )
    );
    assert!(mismatch.reason.contains("corrupt"), "{}", mismatch.reason);
    assert_eq!(verification.verified_rows, 50);
    assert_eq!(verification.next_from, corrupted_height);
    Ok(())
}

/// A block that a serving read loaded does not hide damage done to its file
/// since.
///
/// The verifier's checkpoint family has no block cache, so verification
/// reads the block from the file again, whatever read the row first.
#[test]
fn a_block_a_normal_read_loaded_does_not_mask_corruption_on_disk() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    split_rows_into_bottom_level_files(
        &store.bounded_open.db,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
    )?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;
    let corrupted_height = BlockHeight::new(50);
    assert!(
        verifier
            .secondary
            .tree_state_checkpoint_at_or_before(corrupted_height)?
            .is_some()
    );

    corrupt_table_file_holding(
        &store,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
        corrupted_height,
    )?;

    let verification =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    let mismatch = verification
        .mismatch
        .ok_or("a corrupt block must fail although a read loaded it intact")?;
    assert_eq!(mismatch.height, corrupted_height);
    assert!(mismatch.reason.contains("corrupt"), "{}", mismatch.reason);
    let TreeStateCheckpointRowVerification::Mismatch(at_height) =
        verifier.verify_tree_state_checkpoint_at(corrupted_height, &activations)?
    else {
        return Err("the corrupt row must fail at its height".into());
    };
    assert_eq!(
        (at_height.kind, at_height.pool),
        (TreeStateCheckpointMismatchKind::Row, None)
    );
    Ok(())
}

#[test]
fn verifying_a_header_again_detects_damage_to_its_table_file() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    split_rows_into_bottom_level_files(&store.bounded_open.db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;
    let height = BlockHeight::new(50);

    assert_eq!(
        verifier.verify_tree_state_checkpoint_at(height, &activations)?,
        TreeStateCheckpointRowVerification::Intact
    );
    corrupt_table_file_holding(&store, BLOCK_HEADER_COLUMN_FAMILY, height)?;

    let verification = verifier.verify_tree_state_checkpoints(height, rows(1)?, &activations)?;
    let mismatch = verification
        .mismatch
        .ok_or("a damaged header must fail verification")?;
    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (height, TreeStateCheckpointMismatchKind::Row, None)
    );
    assert!(
        mismatch.reason.contains("block_header block"),
        "{}",
        mismatch.reason
    );
    assert_eq!(
        (verification.verified_rows, verification.next_from),
        (0, height)
    );
    assert_eq!(
        verifier.verify_tree_state_checkpoint_at(height, &activations)?,
        TreeStateCheckpointRowVerification::Mismatch(mismatch)
    );
    Ok(())
}

#[test]
fn the_open_file_budget_limits_header_table_file_reader_memory() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    split_rows_into_bottom_level_files(&store.bounded_open.db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let activations = activations()?;

    let mut tight_budget = RocksDbResourceBudget::for_local_tests();
    tight_budget.max_open_files = RocksDbResourceBudget::MIN_MAX_OPEN_FILES;
    let tight_verifier = open_verifier_with_budget(&temporary, "verifier-tight", tight_budget)?;
    let open = &tight_verifier.secondary.bounded_open;
    let cache_before_verify = open.block_cache.get_usage();
    let verification = tight_verifier.verify_tree_state_checkpoints(
        BlockHeight::new(0),
        rows(1_000)?,
        &activations,
    )?;
    assert_eq!(verification.mismatch, None);
    assert_eq!(verification.verified_rows, SETTLED_ROWS);
    assert_eq!(
        open.block_cache.get_usage(),
        cache_before_verify,
        "verifying checkpoints and block headers must bypass the block cache"
    );
    let tight_table_reader_bytes = open.instance_memory().table_reader_bytes;

    let mut wide_budget = RocksDbResourceBudget::for_local_tests();
    wide_budget.max_open_files = 512;
    let wide_verifier = open_verifier_with_budget(&temporary, "verifier-wide", wide_budget)?;
    let wide_verification = wide_verifier.verify_tree_state_checkpoints(
        BlockHeight::new(0),
        rows(1_000)?,
        &activations,
    )?;
    assert_eq!(wide_verification.mismatch, None);
    let wide_table_reader_bytes = wide_verifier
        .secondary
        .bounded_open
        .instance_memory()
        .table_reader_bytes;
    assert!(
        tight_table_reader_bytes < wide_table_reader_bytes,
        "max_open_files must bound table-reader memory for uncached verification families \
         (tight={tight_table_reader_bytes}, wide={wide_table_reader_bytes})"
    );
    Ok(())
}

/// A table file the primary deleted under a secondary is not damage.
///
/// The verification stops with an error that keeps the rows it already
/// verified, and continues from there once the secondary catches up.
#[test]
fn a_compacted_away_table_file_stops_verification_with_its_progress() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let db = &store.bounded_open.db;
    split_rows_into_bottom_level_files(db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    let activations = activations()?;
    let mut verifier = open_verifier(&temporary)?;
    let family = column_family(db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    for height in 60..=100 {
        let height = BlockHeight::new(height);
        db.put_cf(
            &family,
            encode_block_position(height),
            stored_row(&store, height)?,
        )?;
    }
    db.flush_cf(&family)?;
    compact_away_rows_in(
        db,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
        BlockHeightRange::inclusive(BlockHeight::new(60), BlockHeight::new(100)),
    )?;

    let interrupted = verifier
        .verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)
        .err()
        .ok_or("a deleted table file must stop verification")?;
    assert!(
        interrupted.source.is_missing_table_file(),
        "{:?}",
        interrupted.source
    );
    assert_eq!(
        (interrupted.verified_rows, interrupted.next_from),
        (60, BlockHeight::new(60))
    );

    verifier.try_catch_up()?;
    let resumed = verifier.verify_tree_state_checkpoints(
        interrupted.next_from,
        rows(1_000)?,
        &activations,
    )?;
    assert_eq!(resumed.mismatch, None);
    assert_eq!(resumed.verified_rows, SETTLED_ROWS - 60);
    assert!(resumed.reached_settled_tip);
    Ok(())
}

/// Nothing above the settled tip is read, so damage there does not stop
/// verification before the tip passes it.
///
/// That covers a damaged row at the build tip and keys that are not heights
/// just above the settled tip: one that extends the settled tip's key, whose
/// damage starts at the height above it, and one that extends the key of
/// that height.
#[test]
fn entries_above_the_settled_tip_are_not_verified() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    replace_row(&store, BlockHeight::new(TIP_HEIGHT), &[0, 0])?;
    put_extended_key(&store, BlockHeight::new(SETTLED_HEIGHT))?;
    put_extended_key(&store, BlockHeight::new(SETTLED_HEIGHT + 1))?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;

    let from_the_settled_tip = verifier.verify_tree_state_checkpoints(
        BlockHeight::new(SETTLED_HEIGHT),
        rows(1_000)?,
        &activations,
    )?;
    let whole_cycle =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;

    assert_eq!(from_the_settled_tip.mismatch, None);
    assert_eq!(from_the_settled_tip.verified_rows, 0);
    assert!(from_the_settled_tip.reached_settled_tip);
    assert_eq!(whole_cycle.mismatch, None);
    assert_eq!(whole_cycle.verified_rows, SETTLED_ROWS);
    assert!(whole_cycle.reached_settled_tip);
    Ok(())
}

#[test]
fn verification_refuses_an_activation_table_the_store_does_not_admit() -> TestResult {
    let temporary = TempDir::new()?;
    let _store = densified_store(&temporary)?;
    let verifier = open_verifier(&temporary)?;
    let mut entries = activations()?.activations().to_vec();
    for activation in &mut entries {
        if activation.name == "NU6.3" {
            activation.activation_height = BlockHeight::new(20);
        }
    }
    let other = NetworkUpgradeActivations::new(Network::ZcashTestnet, entries)?;

    let error = verifier
        .verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &other)
        .err()
        .ok_or("another activation table must be refused")?;
    let at_height = verifier
        .verify_tree_state_checkpoint_at(BlockHeight::new(50), &other)
        .err()
        .ok_or("another activation table must be refused at one height")?;

    assert!(
        error.to_string().contains("activation table differs"),
        "{error}"
    );
    assert!(
        at_height.to_string().contains("activation table differs"),
        "{at_height}"
    );
    Ok(())
}

/// A published store with a stored checkpoint at every settled height.
fn densified_store(
    temporary: &TempDir,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let store = published_store(
        &temporary.path().join("canonical"),
        100,
        BlockHeight::new(TIP_HEIGHT),
        BlockHeight::new(SETTLED_HEIGHT),
    )?;
    let activations = activations()?;
    let selection = TreeStateCheckpointSelection::EveryBlock;
    while let Some(stride) = store.next_tree_state_stride(BlockHeight::new(0), selection)? {
        let densified = store.densify_tree_state_stride(stride, selection, &activations)?;
        store.commit_tree_state_stride(&densified)?;
    }
    Ok(store)
}

/// Opens a verifier on the store `densified_store` published in `temporary`.
fn open_verifier(
    temporary: &TempDir,
) -> Result<RocksDbTreeStateVerifier, Box<dyn std::error::Error>> {
    open_verifier_with_budget(
        temporary,
        "verifier",
        RocksDbResourceBudget::for_local_tests(),
    )
}

/// Opens a verifier on the store `densified_store` published in `temporary`
/// with a custom secondary directory name and resource budget.
fn open_verifier_with_budget(
    temporary: &TempDir,
    secondary_dir: &str,
    resource_budget: RocksDbResourceBudget,
) -> Result<RocksDbTreeStateVerifier, Box<dyn std::error::Error>> {
    Ok(RocksDbTreeStateVerifier::open_ready(
        temporary.path().join("canonical"),
        temporary.path().join(secondary_dir),
        &activations()?,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(100)?,
        resource_budget,
    )?)
}

/// Verifies every settled row of the store in `temporary` at once.
fn verify_all(
    temporary: &TempDir,
) -> Result<TreeStateCheckpointVerification, Box<dyn std::error::Error>> {
    Ok(open_verifier(temporary)?.verify_tree_state_checkpoints(
        BlockHeight::new(0),
        rows(1_000)?,
        &activations()?,
    )?)
}

fn activations() -> Result<NetworkUpgradeActivations, Box<dyn std::error::Error>> {
    Ok(test_network_upgrade_activations(Network::ZcashTestnet)?)
}

fn rows(count: u32) -> Result<NonZeroU32, Box<dyn std::error::Error>> {
    Ok(NonZeroU32::new(count).ok_or("a verification checks at least one row")?)
}

fn stored_row(
    store: &RocksDbCanonicalStore,
    height: BlockHeight,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let family = column_family(&store.bounded_open.db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    Ok(store
        .bounded_open
        .db
        .get_cf(&family, encode_block_position(height))?
        .ok_or("checkpoint row is absent")?)
}

fn replace_row(store: &RocksDbCanonicalStore, height: BlockHeight, row: &[u8]) -> TestResult {
    let family = column_family(&store.bounded_open.db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    store
        .bounded_open
        .db
        .put_cf(&family, encode_block_position(height), row)?;
    Ok(())
}

/// Flips the low bit of the block time that leads the row at `height`,
/// which keeps a row that decodes to the same trees.
fn flip_block_time_bit(store: &RocksDbCanonicalStore, height: BlockHeight) -> TestResult {
    let mut row = stored_row(store, height)?;
    let first = row.first_mut().ok_or("checkpoint row is empty")?;
    *first ^= 0x01;
    replace_row(store, height, &row)
}

/// The mismatch of the row at `height` after [`flip_block_time_bit`], where
/// the canonical block time is the height.
fn block_time_mismatch(height: BlockHeight) -> TreeStateCheckpointMismatch {
    TreeStateCheckpointMismatch {
        height,
        kind: TreeStateCheckpointMismatchKind::Row,
        pool: None,
        reason: format!(
            "the checkpoint block time {} differs from the canonical block time {}",
            height.value() ^ 1,
            height.value()
        ),
    }
}

/// Asserts that the row at `height` is a mismatch without a pool.
///
/// Both a scan from height 0 and a verification at `height` must report it,
/// with a reason that names `reason_fragment`, and the scan must verify every
/// row below it.
fn assert_header_damage_at(
    temporary: &TempDir,
    height: BlockHeight,
    reason_fragment: &str,
) -> TestResult {
    let verifier = open_verifier(temporary)?;
    let activations = activations()?;

    let verification =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    let at_height = verifier.verify_tree_state_checkpoint_at(height, &activations)?;

    let mismatch = verification
        .mismatch
        .ok_or("a row whose header cannot be read must fail")?;
    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (height, TreeStateCheckpointMismatchKind::Row, None)
    );
    assert!(
        mismatch.reason.contains(reason_fragment),
        "{}",
        mismatch.reason
    );
    assert_eq!(
        (verification.verified_rows, verification.next_from),
        (height.value(), height)
    );
    assert_eq!(
        at_height,
        TreeStateCheckpointRowVerification::Mismatch(mismatch)
    );
    Ok(())
}

/// Stores a row under the key of `height` extended by one byte, a key no
/// writer stores, which sorts after that height's key and before the next.
fn put_extended_key(store: &RocksDbCanonicalStore, height: BlockHeight) -> TestResult {
    let family = column_family(&store.bounded_open.db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    let mut extended_key = encode_block_position(height).to_vec();
    extended_key.push(0);
    store
        .bounded_open
        .db
        .put_cf(&family, extended_key, [0_u8, 0])?;
    Ok(())
}

/// Flips the first byte of the table file of `family` that holds only the
/// row at `height`, which breaks its first data block's checksum without
/// touching the footer or index.
fn corrupt_table_file_holding(
    store: &RocksDbCanonicalStore,
    family: &str,
    height: BlockHeight,
) -> TestResult {
    let key = encode_block_position(height);
    let file = store
        .bounded_open
        .db
        .live_files()?
        .into_iter()
        .find(|file| {
            file.column_family_name == family
                && file.start_key.as_deref() == Some(key.as_slice())
                && file.end_key.as_deref() == Some(key.as_slice())
        })
        .map(|file| table_file_path(&file))
        .ok_or("the row must have a table file of its own")?;
    corrupt_first_block(&file)
}

fn corrupt_first_block(file: &std::path::Path) -> TestResult {
    let mut table_bytes = std::fs::read(file)?;
    let first_byte = table_bytes
        .first_mut()
        .ok_or("a table file is never empty")?;
    *first_byte ^= 0xff;
    std::fs::write(file, table_bytes)?;
    Ok(())
}

fn corrupt_sapling_root(store: &RocksDbCanonicalStore, height: BlockHeight) -> TestResult {
    let mut row = stored_row(store, height)?;
    // The Sapling root follows the block time and the presence bitmap.
    let root_byte = row
        .get_mut(5)
        .ok_or("checkpoint row holds no Sapling root")?;
    *root_byte ^= 0xff;
    replace_row(store, height, &row)
}

fn rewrite_headers(
    store: &RocksDbCanonicalStore,
    heights: std::ops::RangeInclusive<u32>,
) -> TestResult {
    let db = &store.bounded_open.db;
    let family = column_family(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    for height in heights {
        let key = encode_block_position(BlockHeight::new(height));
        let encoded = db.get_cf(&family, key)?.ok_or("block header is absent")?;
        db.put_cf(&family, key, encoded)?;
    }
    db.flush_cf(&family)?;
    Ok(())
}

#[test]
fn dense_verification_batches_header_reads_without_caching() -> TestResult {
    let temporary = TempDir::new()?;
    let _store = densified_store(&temporary)?;
    let verifier = open_verifier(&temporary)?;
    let opened = &verifier.secondary.bounded_open;
    let count = |ticker| opened.statistics.get_ticker_count(ticker);
    let reads = || count(Ticker::LastLevelReadCount) + count(Ticker::NonLastLevelReadCount);
    let before = reads();
    let cache_usage = opened.block_cache.get_usage();
    let hits = count(Ticker::BlockCacheDataHit);
    let keys = count(Ticker::NumberMultigetKeysRead);

    let verification =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(100)?, &activations()?)?;

    assert_eq!(verification.mismatch, None);
    assert_eq!(verification.verified_rows, 100);
    assert!(!verification.reached_settled_tip);
    let headers = count(Ticker::NumberMultigetKeysRead) - keys;
    assert_eq!(headers, 99);
    let table_reads = reads() - before;
    assert!(
        (1..headers).contains(&table_reads),
        "{table_reads} table reads"
    );
    assert_eq!(count(Ticker::BlockCacheDataHit), hits);
    assert_eq!(opened.block_cache.get_usage(), cache_usage);
    Ok(())
}

#[test]
fn sparse_verification_reads_only_checkpoint_headers_without_scanning_gaps() -> TestResult {
    let temporary = TempDir::new()?;
    let _store = sparse_store(&temporary)?;
    let verifier = open_verifier(&temporary)?;
    let count = |ticker| {
        verifier
            .secondary
            .bounded_open
            .statistics
            .get_ticker_count(ticker)
    };
    let keys = count(Ticker::NumberMultigetKeysRead);
    let seeks = count(Ticker::NumberDbSeek);
    let point_reads = count(Ticker::NumberKeysRead);

    let verification = verifier.verify_tree_state_checkpoints(
        BlockHeight::new(0),
        rows(1_000)?,
        &activations()?,
    )?;

    assert_eq!(verification.mismatch, None);
    assert_eq!(verification.verified_rows, 3);
    assert!(verification.reached_settled_tip);
    assert_eq!(count(Ticker::NumberMultigetKeysRead) - keys, 2);
    assert_eq!(count(Ticker::NumberDbSeek) - seeks, 1);
    assert_eq!(count(Ticker::NumberKeysRead), point_reads);
    Ok(())
}

fn sparse_store(temporary: &TempDir) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    published_store(
        &temporary.path().join("canonical"),
        100,
        BlockHeight::new(250),
        BlockHeight::new(200),
    )
}

#[test]
fn a_corrupt_multi_row_header_block_fails_even_after_an_intact_pass() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;
    let intact =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    assert_eq!(intact.mismatch, None);

    let key_1 = encode_block_position(BlockHeight::new(1));
    let key_100 = encode_block_position(BlockHeight::new(100));
    let table_file = store
        .bounded_open
        .db
        .live_files()?
        .into_iter()
        .find(|file| {
            file.column_family_name == BLOCK_HEADER_COLUMN_FAMILY
                && file.start_key.as_deref() <= Some(key_1.as_slice())
                && file.end_key.as_deref() >= Some(key_100.as_slice())
        })
        .ok_or("a multi-row block_header SST must cover 1..=100")?;
    corrupt_first_block(&table_file_path(&table_file))?;

    let from_zero =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    let first = from_zero.mismatch.ok_or("height 1 must fail")?;
    assert_eq!(from_zero.verified_rows, 1);
    assert_eq!(from_zero.next_from, BlockHeight::new(1));
    assert_eq!(first.height, from_zero.next_from);
    assert_eq!(first.kind, TreeStateCheckpointMismatchKind::Row);
    assert_eq!(first.pool, None);
    assert!(
        first.reason.contains("block_header block"),
        "{}",
        first.reason
    );

    let resumed = verifier.verify_tree_state_checkpoints(first.height, rows(32)?, &activations)?;
    assert_eq!(resumed.verified_rows, 0);
    assert_eq!(resumed.mismatch, Some(first));
    Ok(())
}

#[test]
fn a_compacted_away_header_table_file_stops_verification_with_its_progress() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let db = &store.bounded_open.db;
    split_rows_into_bottom_level_files(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let activations = activations()?;
    let mut verifier = open_verifier(&temporary)?;
    rewrite_headers(&store, 60..=100)?;
    compact_away_rows_in(
        db,
        BLOCK_HEADER_COLUMN_FAMILY,
        BlockHeightRange::inclusive(BlockHeight::new(60), BlockHeight::new(100)),
    )?;

    let interrupted = verifier
        .verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)
        .err()
        .ok_or("a deleted header table file must stop verification")?;
    assert!(
        interrupted.source.is_missing_table_file(),
        "{:?}",
        interrupted.source
    );
    assert_eq!(
        (interrupted.verified_rows, interrupted.next_from),
        (60, BlockHeight::new(60))
    );

    verifier.try_catch_up()?;
    let resumed = verifier.verify_tree_state_checkpoints(
        interrupted.next_from,
        rows(1_000)?,
        &activations,
    )?;
    assert_eq!(resumed.mismatch, None);
    assert_eq!(resumed.verified_rows, SETTLED_ROWS - 60);
    assert!(resumed.reached_settled_tip);
    Ok(())
}

#[test]
fn compacting_an_unrelated_header_l0_file_does_not_invalidate_verification() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let db = &store.bounded_open.db;
    rewrite_headers(&store, 130..=150)?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;
    compact_away_rows_in(
        db,
        BLOCK_HEADER_COLUMN_FAMILY,
        BlockHeightRange::inclusive(BlockHeight::new(130), BlockHeight::new(150)),
    )?;

    let verification =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations)?;
    assert_eq!(verification.mismatch, None);
    assert_eq!(verification.verified_rows, SETTLED_ROWS);
    assert!(verification.reached_settled_tip);
    Ok(())
}

#[test]
fn exact_row_bounds_and_single_row_batches_preserve_tip_and_read_semantics() -> TestResult {
    let temporary = TempDir::new()?;
    let _store = densified_store(&temporary)?;
    let verifier = open_verifier(&temporary)?;
    let activations = activations()?;

    for (start, count, at_tip) in [(0, 1, false), (1, 1, false), (0, SETTLED_ROWS, true)] {
        let verification = verifier.verify_tree_state_checkpoints(
            BlockHeight::new(start),
            rows(count)?,
            &activations,
        )?;
        assert_eq!(verification.mismatch, None);
        assert_eq!(verification.verified_rows, count);
        assert_eq!(verification.next_from, BlockHeight::new(start + count));
        assert_eq!(verification.reached_settled_tip, at_tip);
    }
    Ok(())
}

#[test]
fn frontier_mismatch_takes_precedence_over_header_errors_in_same_batch() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let db = &store.bounded_open.db;
    split_rows_into_bottom_level_files(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let height = BlockHeight::new(50);
    corrupt_sapling_root(&store, height)?;
    let header_family = column_family(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    db.delete_cf(&header_family, encode_block_position(height))?;

    let verifier = open_verifier(&temporary)?;
    rewrite_headers(&store, 60..=100)?;
    compact_away_rows_in(
        db,
        BLOCK_HEADER_COLUMN_FAMILY,
        BlockHeightRange::inclusive(BlockHeight::new(60), BlockHeight::new(100)),
    )?;

    let verification = verifier.verify_tree_state_checkpoints(
        BlockHeight::new(0),
        rows(1_000)?,
        &activations()?,
    )?;
    let mismatch = verification
        .mismatch
        .ok_or("frontier mismatch must take precedence over header failures")?;
    assert_eq!(
        (
            verification.verified_rows,
            verification.next_from,
            mismatch.height,
            mismatch.kind,
            mismatch.pool,
        ),
        (
            50,
            height,
            height,
            TreeStateCheckpointMismatchKind::Row,
            Some(ShieldedProtocol::Sapling),
        )
    );
    assert!(mismatch.reason.contains("root does not match"));
    Ok(())
}

#[test]
fn absent_header_error_is_isolated_from_later_corrupt_header_in_same_batch() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let db = &store.bounded_open.db;
    split_rows_into_bottom_level_files(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let absent_height = BlockHeight::new(30);
    let corrupt_height = BlockHeight::new(31);
    let header_family = column_family(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    db.delete_cf(&header_family, encode_block_position(absent_height))?;
    corrupt_table_file_holding(&store, BLOCK_HEADER_COLUMN_FAMILY, corrupt_height)?;

    assert_header_damage_at(
        &temporary,
        absent_height,
        "no canonical block header is stored",
    )
}

#[test]
fn sparse_store_compacted_header_error_preserves_progress_after_predecessor() -> TestResult {
    let temporary = TempDir::new()?;
    let store = sparse_store(&temporary)?;
    let db = &store.bounded_open.db;
    split_rows_into_bottom_level_files(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    let verifier = open_verifier(&temporary)?;
    rewrite_headers(&store, 100..=100)?;
    compact_away_rows_in(
        db,
        BLOCK_HEADER_COLUMN_FAMILY,
        BlockHeightRange::inclusive(BlockHeight::new(100), BlockHeight::new(100)),
    )?;

    let interrupted = verifier
        .verify_tree_state_checkpoints(BlockHeight::new(0), rows(1_000)?, &activations()?)
        .err()
        .ok_or("compacted sparse header must stop verification")?;
    assert!(
        interrupted.source.is_missing_table_file(),
        "{:?}",
        interrupted.source
    );
    assert_eq!(
        (interrupted.verified_rows, interrupted.next_from),
        (1, BlockHeight::new(1))
    );
    Ok(())
}

#[test]
fn verify_tree_state_checkpoints_avoids_multi_megabyte_readahead() -> TestResult {
    let temporary = TempDir::new()?;
    let store = densified_store(&temporary)?;
    let db = &store.bounded_open.db;
    split_rows_into_bottom_level_files(db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
    split_rows_into_bottom_level_files(db, BLOCK_HEADER_COLUMN_FAMILY)?;
    drop(store);

    let mut budget = RocksDbResourceBudget::for_local_tests();
    budget.statistics_level = crate::RocksDbStatisticsLevel::Tickers;
    let verifier = open_verifier_with_budget(&temporary, "verifier-readahead", budget)?;
    let before = verifier
        .secondary
        .bounded_open
        .statistics
        .get_ticker_count(rust_rocksdb::statistics::Ticker::PrefetchBytes);
    let checked =
        verifier.verify_tree_state_checkpoints(BlockHeight::new(0), rows(100)?, &activations()?)?;
    assert!(checked.verified_rows >= 100);
    let prefetched = verifier
        .secondary
        .bounded_open
        .statistics
        .get_ticker_count(rust_rocksdb::statistics::Ticker::PrefetchBytes)
        .saturating_sub(before);
    assert!(
        prefetched < 64 * 1024,
        "bounded tree-state verification prefetched {prefetched} bytes; expected < 65536"
    );
    Ok(())
}
