//! A view whose epoch is retired mid-range fails every pinned read with
//! `CHAIN_EPOCH_PIN_UNAVAILABLE`, which Zallet maps to `ViewExpired` and
//! answers by re-reading under a fresh view.
//!
//! Mempool snapshots and events, chain events, and broadcast take no epoch
//! pin, so they are not part of this check.

use std::num::NonZeroU32;

use eyre::{ensure, eyre};
use tokio_stream::StreamExt as _;
use zinder_client::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, ErrorReason, IndexStream, IndexerError,
    OwnedChainSnapshot, RetryPolicy, ShieldedProtocol, SubtreeRootIndex, SubtreeRootRange,
    TransparentAddressTxIdsQuery,
};

use super::{ZalletChain, ZalletDeployment, block_at, full_block_page};

#[tokio::test]
async fn every_pinned_read_fails_with_its_epoch_unavailable_once_the_epoch_is_retired_mid_range()
-> eyre::Result<()> {
    let deployment = ZalletDeployment::start().await?;
    let chain = &deployment.chain;
    let view = deployment.capture().await?;
    let page = full_block_page()?.get();

    let first_page = full_block_page_heights(&view, 1, page).await?;
    assert_eq!(first_page.len(), usize::try_from(page)?);
    deployment.router.retire_first_epoch();
    let next_page = view
        .full_blocks_in_range(BlockHeightRange::inclusive(
            BlockHeight::new(page + 1),
            BlockHeight::new(2 * page),
        ))
        .await;
    assert_epoch_lost(
        "FullBlocksInRange, next page",
        first_failure(next_page).await,
    )?;

    for (read, failure) in pinned_read_failures(&view, chain).await? {
        assert_epoch_lost(read, failure)?;
    }

    // The recovery Zallet makes: capture a new view and read the range again.
    let fresh = deployment.capture().await?;
    assert!(fresh.chain_epoch().id > view.chain_epoch().id);
    let replacement_tip = chain.replacement_tip()?;
    assert_eq!(fresh.visible_tip_block().await?, replacement_tip);
    let reread = full_block_page_heights(
        &fresh,
        chain.fork_height.value(),
        replacement_tip.height.value(),
    )
    .await?;
    let replacement_blocks = chain
        .replacement_branch
        .blocks()
        .iter()
        .filter(|block| block.height >= chain.fork_height)
        .map(|block| BlockId::new(block.height, block.hash))
        .collect::<Vec<_>>();
    assert_eq!(reread, replacement_blocks);
    Ok(())
}

/// Issues every other pinned read Zallet makes on `view` and returns what
/// each failed with, or `None` when it answered.
async fn pinned_read_failures(
    view: &OwnedChainSnapshot,
    chain: &ZalletChain,
) -> eyre::Result<Vec<(&'static str, Option<IndexerError>)>> {
    let first_block = block_at(&chain.first_branch, 1)?;
    let mut failures = vec![
        ("VisibleTipBlock", view.visible_tip_block().await.err()),
        (
            "BlockIdBySelector, height",
            view.block_id_by_selector(BlockSelector::Height(first_block.height))
                .await
                .err(),
        ),
        (
            "BlockIdBySelector, hash",
            view.block_id_by_selector(BlockSelector::Hash(first_block.hash))
                .await
                .err(),
        ),
        (
            "FullBlock",
            view.full_block_at(first_block.height).await.err(),
        ),
        (
            "TreeStateAtHeight",
            view.tree_state_at(chain.ironwood_height).await.err(),
        ),
        (
            "Transaction",
            view.transaction_by_id(chain.funding_transaction_id)
                .await
                .err(),
        ),
        (
            "TransparentOutpointSpendStatus",
            view.transparent_outpoint_spend_status(&[chain.unspent_outpoint()])
                .await
                .err(),
        ),
        (
            "TransparentAddressUnspentOutputs",
            first_failure(
                view.transparent_address_unspent_outputs(
                    chain.address_script_hash,
                    BlockHeight::new(0),
                )
                .await,
            )
            .await,
        ),
        (
            "TransparentAddressTxIdsInRange",
            first_failure(
                view.transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
                    address_script_hash: chain.address_script_hash,
                    start_height: BlockHeight::new(0),
                    end_height: chain.first_tip()?.height,
                    max_entries: None,
                    from_cursor: None,
                    at_epoch_id: None,
                })
                .await,
            )
            .await,
        ),
    ];
    for (read, protocol) in [
        ("SubtreeRoots, Sapling", ShieldedProtocol::Sapling),
        ("SubtreeRoots, Orchard", ShieldedProtocol::Orchard),
        ("SubtreeRoots, Ironwood", ShieldedProtocol::Ironwood),
    ] {
        let roots = view
            .subtree_roots_in_range(SubtreeRootRange::new(
                protocol,
                SubtreeRootIndex::new(0),
                NonZeroU32::MIN,
            ))
            .await;
        failures.push((read, roots.err()));
    }
    Ok(failures)
}

async fn full_block_page_heights(
    view: &OwnedChainSnapshot,
    start: u32,
    end: u32,
) -> eyre::Result<Vec<BlockId>> {
    let mut blocks = view
        .full_blocks_in_range(BlockHeightRange::inclusive(
            BlockHeight::new(start),
            BlockHeight::new(end),
        ))
        .await?;
    let mut streamed = Vec::new();
    while let Some(block) = blocks.next().await {
        let block = block?;
        streamed.push(BlockId::new(block.height, block.block_hash));
    }
    Ok(streamed)
}

/// Returns the error a stream opened with, or the error its first item
/// carries, or `None` when its first item is a value or it is empty.
async fn first_failure<T>(opened: Result<IndexStream<T>, IndexerError>) -> Option<IndexerError> {
    match opened {
        Err(error) => Some(error),
        Ok(mut stream) => match stream.next().await {
            Some(Err(error)) => Some(error),
            Some(Ok(_)) | None => None,
        },
    }
}

/// Asserts `read` failed with the typed reason Zallet maps to `ViewExpired`
/// (`CHAIN_EPOCH_PIN_UNAVAILABLE`) and the refresh-the-epoch retry policy.
fn assert_epoch_lost(read: &str, failure: Option<IndexerError>) -> eyre::Result<()> {
    let error = failure.ok_or_else(|| eyre!("{read} answered from a retired epoch"))?;
    ensure!(
        matches!(error, IndexerError::ChainEpochPinUnavailable)
            && error.reason() == Some(ErrorReason::ChainEpochPinUnavailable)
            && error.retry_policy() == RetryPolicy::RefreshChainEpoch,
        "{read} on a retired epoch failed with {error:?}, not CHAIN_EPOCH_PIN_UNAVAILABLE"
    );
    Ok(())
}
