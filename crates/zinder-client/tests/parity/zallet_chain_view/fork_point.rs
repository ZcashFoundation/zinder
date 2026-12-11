//! Fork-point locate after a reorg, made the way Zallet's backend makes it,
//! and its cost at injected round-trip latencies.
//!
//! Zallet sends a block locator: its own block hashes at exponentially
//! spaced heights below its tip. The Zinder backend resolves the entries in
//! order with one pinned `BlockIdBySelector` call each, treats `NotFound` as
//! "not on the best chain", and stops at the first entry the server knows.

use std::time::{Duration, Instant};

use eyre::{ensure, eyre};
use zinder_client::{
    BlockHeight, BlockId, BlockSelector, IndexerError, OwnedChainSnapshot, RetryPolicy, TxStatus,
};
use zinder_testkit::ChainFixture;

use super::{ZalletDeployment, block_hash_at};

// `MAX_LOCATOR_DEPTH`, `locator_block_heights`, and `build_block_locator` are
// copied from zcash/wallet `zallet-core/src/components/sync/locator.rs` at
// fdf7dbe64e310ebb123f792cd9e4ec9b9117d20a (MIT OR Apache-2.0), with only the
// wallet database read replaced by the fixture chain.

/// Zallet's deepest locator entry, below its tip (`MAX_LOCATOR_DEPTH`).
const MAX_LOCATOR_DEPTH: u32 = 1_000;
/// Round trips the locate cost is measured at, in milliseconds.
const INJECTED_ROUND_TRIPS_MS: [u64; 3] = [0, 50, 150];

/// Zallet's `locator_block_heights`: the tip, then tip−1, tip−2, tip−4, and
/// so on, ending at the depth floor.
fn locator_block_heights(tip: u32) -> Vec<u32> {
    let min = tip.saturating_sub(MAX_LOCATOR_DEPTH);
    let exponential = std::iter::successors(Some(1_u32), |step| step.checked_mul(2))
        .filter_map(move |step| tip.checked_sub(step));
    std::iter::once(tip)
        .chain(exponential)
        .take_while(move |&height| height > min)
        .chain(std::iter::once(min))
        .collect()
}

/// Zallet's `build_block_locator` over the chain the wallet synced, highest
/// entry first, skipping heights the wallet has no block for.
fn block_locator(wallet_chain: &ChainFixture, wallet_tip: BlockHeight) -> Vec<BlockId> {
    locator_block_heights(wallet_tip.value())
        .into_iter()
        .filter_map(|height| wallet_chain.block_at(BlockHeight::new(height)))
        .map(|block| BlockId::new(block.height, block.hash))
        .collect()
}

// `find_fork_point` is copied from zcash/wallet
// `backends/zinder/src/chain.rs` (`find_fork_point_in_snapshot`) at
// 32488c5554e5e0275c3313b2fc06c00e6780746a (MIT OR Apache-2.0), with the
// height check added and its error type replaced by `eyre`.

/// Zallet's `find_fork_point_in_snapshot`. Also checks that a found entry
/// comes back at the height the wallet recorded for it.
async fn find_fork_point(
    view: &OwnedChainSnapshot,
    locator: &[BlockId],
) -> eyre::Result<Option<BlockId>> {
    for entry in locator {
        match view
            .block_id_by_selector(BlockSelector::Hash(entry.hash))
            .await
        {
            Ok(block) => {
                ensure!(
                    block == *entry,
                    "locator entry {entry:?} resolved to {block:?}"
                );
                return Ok(Some(block));
            }
            Err(IndexerError::NotFound { resource: "block" }) => {}
            Err(error) => return Err(eyre!("locator entry {entry:?} failed: {error:?}")),
        }
    }
    Ok(None)
}

#[tokio::test]
async fn a_locate_after_a_reorg_returns_the_highest_locator_entry_on_the_new_best_chain()
-> eyre::Result<()> {
    let deployment = ZalletDeployment::start().await?;
    let chain = &deployment.chain;
    deployment.router.retire_first_epoch();
    let view = deployment.capture().await?;
    assert_eq!(view.visible_tip_block().await?, chain.replacement_tip()?);

    let locator = block_locator(&chain.first_branch, chain.first_tip()?.height);
    let expected = *locator
        .iter()
        .find(|entry| entry.height < chain.fork_height)
        .ok_or_else(|| eyre!("the locator must reach below the fork"))?;
    assert_eq!(
        block_hash_at(&chain.replacement_branch, expected.height)?,
        expected.hash
    );
    assert_eq!(find_fork_point(&view, &locator).await?, Some(expected));

    // Each displaced entry is the typed absence the backend skips, never an
    // expired view or another failure it would abort on. The exact policy is
    // pinned so that any change to what a pinned miss returns fails here and
    // is reviewed against Zallet's backend (#900).
    for displaced in locator
        .iter()
        .filter(|entry| entry.height >= chain.fork_height)
    {
        let miss = view
            .block_id_by_selector(BlockSelector::Hash(displaced.hash))
            .await
            .err()
            .ok_or_else(|| eyre!("displaced block {displaced:?} is still served"))?;
        ensure!(
            matches!(miss, IndexerError::NotFound { resource: "block" })
                && miss.retry_policy() == RetryPolicy::RetryWithBackoff,
            "displaced block {displaced:?} failed with {miss:?}"
        );
    }
    // A transaction the reorg displaced is a pinned absence; one below the
    // fork is still mined.
    assert_eq!(
        view.transaction_by_id(chain.displaced_coinbase_id).await?,
        TxStatus::NotFound
    );
    assert!(matches!(
        view.transaction_by_id(chain.funding_transaction_id).await?,
        TxStatus::Mined(_)
    ));
    Ok(())
}

/// One measured locate.
struct LocateTiming {
    round_trip: Duration,
    reorg_depth: u32,
    round_trips: usize,
    elapsed: Duration,
}

#[tokio::test]
async fn a_locate_costs_one_round_trip_per_locator_entry_it_tests() -> eyre::Result<()> {
    let deployment = ZalletDeployment::start().await?;
    let chain = &deployment.chain;
    deployment.router.retire_first_epoch();
    let view = deployment.capture().await?;
    let first_tip = chain.first_tip()?.height.value();
    // The wallet's tip is the first displaced block, a few blocks above it,
    // or the first branch's tip.
    let wallet_tips = [
        chain.fork_height.value(),
        chain.fork_height.value() + 4,
        first_tip,
    ];

    let mut timings = Vec::new();
    for round_trip_ms in INJECTED_ROUND_TRIPS_MS {
        let round_trip = Duration::from_millis(round_trip_ms);
        deployment.router.set_round_trip(round_trip);
        for wallet_tip in wallet_tips {
            let locator = block_locator(&chain.first_branch, BlockHeight::new(wallet_tip));
            let expected_round_trips = locator
                .iter()
                .position(|entry| entry.height < chain.fork_height)
                .ok_or_else(|| eyre!("the locator must reach below the fork"))?
                + 1;
            let calls_before = deployment.router.block_id_by_selector_calls();
            let started = Instant::now();
            let located = find_fork_point(&view, &locator).await?;
            let elapsed = started.elapsed();
            let round_trips = deployment.router.block_id_by_selector_calls() - calls_before;

            ensure!(located.is_some_and(|block| block.height < chain.fork_height));
            assert_eq!(round_trips, expected_round_trips);
            ensure!(elapsed >= round_trip * u32::try_from(round_trips)?);
            timings.push(LocateTiming {
                round_trip,
                reorg_depth: wallet_tip - chain.fork_height.value() + 1,
                round_trips,
                elapsed,
            });
        }
    }
    report(&timings);
    Ok(())
}

fn report(timings: &[LocateTiming]) {
    #[allow(
        clippy::print_stderr,
        reason = "issue #900 records the measured locate cost at each injected round trip"
    )]
    for timing in timings {
        eprintln!(
            "zallet_fork_point_locate rtt_ms={} reorg_depth={} round_trips={} elapsed_ms={}",
            timing.round_trip.as_millis(),
            timing.reorg_depth,
            timing.round_trips,
            timing.elapsed.as_millis(),
        );
    }
}
