//! Every `ChainView` read Zallet makes, on one pinned view.

use std::{num::NonZeroU32, time::Duration};

use eyre::{ensure, eyre};
use tokio_stream::StreamExt as _;
use zinder_client::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, BroadcastAccepted, Capability,
    CapabilityDescriptor as _, ChainIndex as _, EventStreamStart, MempoolEntry, MempoolEvent,
    MempoolSnapshotRequest, Network, OwnedChainSnapshot, RawTransactionBytes, ShieldedProtocol,
    SubtreeRootIndex, SubtreeRootRange, TransactionBroadcastOutcome, TransactionId,
    TransparentAddressTxIdsQuery, TransparentInputKind, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentUnspentOutput, TxStatus,
};
use zinder_core::{
    BlockHash, CompactTransactionData, MempoolObservation, SubtreeRootHash, TreeStateArtifact,
    UnixTimestampMillis,
    wire::{encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex},
};
use zinder_proto::{v1::wallet, wire::mempool_entry_message};
use zinder_testkit::{FixtureBlock, completed_subtree_frontier};

use super::{
    SUBTREE_ROOT_BYTES, TRANSPARENT_SCRIPT_PUB_KEY, ZalletChain, ZalletDeployment, block_at,
    full_block_page,
};

// The first 16 entries are copied from zcash/wallet `backends/zinder/src/lib.rs`
// (`ZINDER_BACKEND_REQUIRED_CAPABILITIES`) at
// 32488c5554e5e0275c3313b2fc06c00e6780746a (MIT OR Apache-2.0).

/// Capabilities Zallet's backend preflights before it builds a chain
/// (`ZINDER_BACKEND_REQUIRED_CAPABILITIES`), and the spend-status read its
/// spend index makes.
const ZALLET_REQUIRED_CAPABILITIES: [Capability; 17] = [
    Capability::ServerInfo,
    Capability::NetworkUpgradeActivations,
    Capability::VisibleTipBlock,
    Capability::BlockIdBySelector,
    Capability::TreeState,
    Capability::SubtreeRoots,
    Capability::SubtreeRootsIronwood,
    Capability::FullBlock,
    Capability::FullBlockRange,
    Capability::Transaction,
    Capability::Broadcast,
    Capability::TransparentAddressUnspentOutputs,
    Capability::TransparentAddressHistory,
    Capability::ChainEvents,
    Capability::MempoolSnapshot,
    Capability::MempoolEvents,
    Capability::TransparentOutpointSpendStatus,
];

#[tokio::test]
async fn a_pinned_view_serves_every_retained_block_tree_state_and_subtree_root() -> eyre::Result<()>
{
    let deployment = ZalletDeployment::start().await?;
    let chain = &deployment.chain;
    let server_info = deployment.chain_index.server_info().await?;
    for required in ZALLET_REQUIRED_CAPABILITIES {
        ensure!(
            server_info.supports(required.clone()),
            "the wallet composition omits {}",
            required.as_str()
        );
    }
    assert_eq!(
        deployment.chain_index.network_upgrade_activations().await?,
        chain.activations
    );

    let view = deployment.capture().await?;
    let tip = chain.first_tip()?;
    assert_eq!(view.visible_tip_block().await?, tip);
    assert_eq!(
        BlockId::new(
            view.chain_epoch().visible_tip_height,
            view.chain_epoch().visible_tip_hash
        ),
        tip
    );
    assert_every_retained_height_is_served(&view, chain).await?;
    assert_paged_full_blocks_match(&view, chain, tip.height).await?;

    let tree_state = view.tree_state_at(chain.ironwood_height).await?;
    assert_eq!(tree_state.height, chain.ironwood_height);
    assert_eq!(
        tree_state.block_hash,
        block_at(&chain.first_branch, chain.ironwood_height.value())?.hash
    );
    assert_tree_state_frontiers(&tree_state)?;
    assert_subtree_roots(&view, chain).await
}

/// Zallet decodes the `z_gettreestate` JSON payload and reads each pool's
/// `commitments.finalState`, so every pool must carry the frontier the
/// fixture seeded at that height, and no other pool may appear.
fn assert_tree_state_frontiers(tree_state: &TreeStateArtifact) -> eyre::Result<()> {
    let payload: serde_json::Value = serde_json::from_slice(&tree_state.payload_bytes)
        .map_err(|error| eyre!("the tree-state payload must be JSON: {error}"))?;
    let pools = payload
        .as_object()
        .ok_or_else(|| eyre!("the tree-state payload must be a JSON object, got {payload}"))?;
    let protocols = [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ];
    let mut served_pools = pools.keys().map(String::as_str).collect::<Vec<_>>();
    served_pools.sort_unstable();
    let mut expected_pools = protocols.map(ShieldedProtocol::rpc_pool_name);
    expected_pools.sort_unstable();
    assert_eq!(served_pools, expected_pools);
    for protocol in protocols {
        let final_state_hex = pools
            .get(protocol.rpc_pool_name())
            .and_then(|pool| pool.pointer("/commitments/finalState"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| eyre!("{protocol:?} has no commitments.finalState string"))?;
        let final_state = hex::decode(final_state_hex)
            .map_err(|error| eyre!("{protocol:?} finalState must be hex: {error}"))?;
        assert_eq!(
            final_state,
            completed_subtree_frontier(protocol)?.final_state_bytes(),
            "{protocol:?} finalState"
        );
    }
    Ok(())
}

/// Zallet maps a `NotFound` block at or below its captured tip to "no
/// block", the same answer as above the tip, so a retained height must never
/// answer `NotFound` on a full-block store.
async fn assert_every_retained_height_is_served(
    view: &OwnedChainSnapshot,
    chain: &ZalletChain,
) -> eyre::Result<()> {
    for fixture_block in chain.first_branch.blocks() {
        let height = fixture_block.height;
        let block_id = view
            .block_id_by_selector(BlockSelector::Height(height))
            .await
            .map_err(|error| eyre!("retained height {height:?} by height: {error}"))?;
        assert_eq!(block_id, BlockId::new(height, fixture_block.hash));
        let by_hash = view
            .block_id_by_selector(BlockSelector::Hash(fixture_block.hash))
            .await
            .map_err(|error| eyre!("retained height {height:?} by hash: {error}"))?;
        assert_eq!(by_hash, block_id);
        let full_block = view
            .full_block_at(height)
            .await
            .map_err(|error| eyre!("retained full block {height:?}: {error}"))?;
        assert_eq!(full_block.block_hash, fixture_block.hash);
        assert_eq!(full_block.parent_hash, served_parent_hash(fixture_block));
        assert_eq!(full_block.raw_block_bytes, fixture_block.raw_block_bytes);
    }
    Ok(())
}

/// Parent hash the server reports for `fixture_block`: the writer links
/// height 1 to the network's genesis block.
fn served_parent_hash(fixture_block: &FixtureBlock) -> BlockHash {
    if fixture_block.height == BlockHeight::new(1) {
        Network::ZcashRegtest.genesis_hash()
    } else {
        fixture_block.parent_hash
    }
}

/// Reads the whole chain the way Zallet streams blocks to its tip: one pinned
/// full-block range per page.
///
/// Zallet's range sync consumes each streamed block's bytes and parent link,
/// so both must match the fixture.
async fn assert_paged_full_blocks_match(
    view: &OwnedChainSnapshot,
    chain: &ZalletChain,
    tip_height: BlockHeight,
) -> eyre::Result<()> {
    let page = full_block_page()?.get();
    let mut streamed = Vec::new();
    let mut page_start = 1;
    while page_start <= tip_height.value() {
        let page_end = page_start.saturating_add(page - 1).min(tip_height.value());
        let mut blocks = view
            .full_blocks_in_range(BlockHeightRange::inclusive(
                BlockHeight::new(page_start),
                BlockHeight::new(page_end),
            ))
            .await?;
        while let Some(block) = blocks.next().await {
            streamed.push(block?);
        }
        page_start = page_end + 1;
    }
    let streamed_ids = streamed
        .iter()
        .map(|block| BlockId::new(block.height, block.block_hash))
        .collect::<Vec<_>>();
    let expected_ids = chain
        .first_branch
        .blocks()
        .iter()
        .map(|block| BlockId::new(block.height, block.hash))
        .collect::<Vec<_>>();
    assert_eq!(streamed_ids, expected_ids);
    for (block, fixture_block) in streamed.iter().zip(chain.first_branch.blocks()) {
        assert_eq!(
            block.parent_hash,
            served_parent_hash(fixture_block),
            "streamed parent hash at {:?}",
            block.height
        );
        assert_eq!(
            block.raw_block_bytes, fixture_block.raw_block_bytes,
            "streamed raw block bytes at {:?}",
            block.height
        );
    }
    Ok(())
}

async fn assert_subtree_roots(view: &OwnedChainSnapshot, chain: &ZalletChain) -> eyre::Result<()> {
    let completing_hash = block_at(&chain.first_branch, chain.ironwood_height.value())?.hash;
    for (protocol, root_byte) in SUBTREE_ROOT_BYTES {
        let roots = view
            .subtree_roots_in_range(SubtreeRootRange::new(
                protocol,
                SubtreeRootIndex::new(0),
                NonZeroU32::MIN.saturating_add(1),
            ))
            .await?;
        let [root] = roots.as_slice() else {
            return Err(eyre!(
                "{protocol:?} must serve its one completed root, got {roots:?}"
            ));
        };
        assert_eq!(root.protocol, protocol);
        assert_eq!(root.subtree_index, SubtreeRootIndex::new(0));
        assert_eq!(root.root_hash, SubtreeRootHash::from_bytes([root_byte; 32]));
        assert_eq!(root.completing_block_height, chain.ironwood_height);
        assert_eq!(root.completing_block_hash, completing_hash);
    }
    Ok(())
}

#[tokio::test]
async fn a_pinned_view_serves_transactions_and_transparent_reads() -> eyre::Result<()> {
    let deployment = ZalletDeployment::start().await?;
    let chain = &deployment.chain;
    let view = deployment.capture().await?;

    let TxStatus::Mined(funding) = view.transaction_by_id(chain.funding_transaction_id).await?
    else {
        return Err(eyre!("the funding transaction must be mined"));
    };
    let funding_block = block_at(&chain.first_branch, 2)?;
    assert_eq!(
        funding.location.transaction_id,
        chain.funding_transaction_id
    );
    assert_eq!(funding.location.block_height, funding_block.height);
    assert_eq!(funding.location.block_hash, funding_block.hash);
    assert_eq!(funding.location.tx_index_in_block, 0);
    assert_eq!(
        funding.raw_transaction_bytes.as_deref(),
        Some(chain.funding_raw_transaction.as_slice())
    );
    // A pinned miss is the typed absence Zallet reports as an unknown txid.
    assert_eq!(
        view.transaction_by_id(TransactionId::from_bytes([0xee; 32]))
            .await?,
        TxStatus::NotFound
    );

    let mut unspent_outputs = view
        .transparent_address_unspent_outputs(chain.lock_hash, BlockHeight::new(0))
        .await?;
    let mut unspent = Vec::new();
    while let Some(output) = unspent_outputs.next().await {
        let output = output?;
        assert_eq!(output.chain_epoch, view.chain_epoch());
        unspent.push(output.output);
    }
    assert_eq!(
        unspent,
        vec![
            TransparentUnspentOutput::new(
                TRANSPARENT_SCRIPT_PUB_KEY.to_vec(),
                chain.unspent_outpoint(),
                5_000,
                funding_block.height,
                funding_block.hash,
            )
            .with_transaction_index(0)
        ]
    );

    assert_eq!(
        address_history(&view, chain).await?,
        [
            (chain.funding_transaction_id, BlockHeight::new(2)),
            (chain.spending_transaction_id, BlockHeight::new(3)),
        ]
    );

    let never_created = TransparentOutPoint::new(TransactionId::from_bytes([0xef; 32]), 0);
    let spend_status = view
        .transparent_outpoint_spend_status(&[
            chain.unspent_outpoint(),
            chain.spent_outpoint(),
            never_created,
        ])
        .await?;
    assert_eq!(spend_status.chain_epoch, view.chain_epoch());
    let spending_block = block_at(&chain.first_branch, 3)?;
    assert_eq!(
        spend_status.statuses,
        [
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::SpentBy {
                transaction_id: chain.spending_transaction_id,
                input_kind: TransparentInputKind::Script,
                input_index: 0,
                block: BlockId::new(spending_block.height, spending_block.hash),
            },
            TransparentOutpointSpendStatus::NotFound,
        ]
    );
    Ok(())
}

/// Reads the address's history the way Zallet does: one pinned call over
/// the whole range, every chunk at the view's epoch.
async fn address_history(
    view: &OwnedChainSnapshot,
    chain: &ZalletChain,
) -> eyre::Result<Vec<(TransactionId, BlockHeight)>> {
    let mut history = view
        .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
            lock_hash: chain.lock_hash,
            start_height: BlockHeight::new(0),
            end_height: chain.first_tip()?.height,
            max_entries: None,
            from_cursor: None,
            at_epoch: None,
        })
        .await?;
    let mut entries = Vec::new();
    while let Some(chunk) = history.next().await {
        let chunk = chunk?;
        assert_eq!(chunk.chain_epoch, view.chain_epoch());
        entries.push((chunk.artifact.transaction_id, chunk.artifact.block_height));
    }
    Ok(entries)
}

#[tokio::test]
async fn mempool_snapshot_events_and_broadcast_reach_the_backend() -> eyre::Result<()> {
    let deployment = ZalletDeployment::start().await?;
    let view = deployment.capture().await?;
    let entry = MempoolEntry::new(
        TransactionId::from_bytes([0xd1; 32]),
        None,
        RawTransactionBytes::new(b"zallet-mempool-transaction".to_vec()),
        CompactTransactionData::default(),
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_774_670_400_000),
            first_seen_chain_epoch: view.chain_epoch(),
        },
    )?;
    let tip = deployment.chain.first_tip()?;
    deployment
        .ingest_control
        .set_mempool_entries(std::slice::from_ref(&entry));
    deployment
        .ingest_control
        .set_mempool_events(&mempool_event_messages(&entry, tip));

    let snapshot = deployment
        .chain_index
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 1_000,
            page_cursor: None,
        })
        .await?;
    assert_eq!(snapshot.entries, std::slice::from_ref(&entry));
    assert_eq!(snapshot.next_page_cursor, None);

    let mut events = deployment
        .chain_index
        .mempool_events(EventStreamStart::EarliestRetained)
        .await?;
    let mut delivered = Vec::new();
    for _ in 0..2 {
        let envelope = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await?
            .ok_or_else(|| eyre!("the mempool event stream ended"))??;
        delivered.push((envelope.event_sequence, envelope.event));
    }
    assert_eq!(
        delivered,
        [
            (
                1,
                MempoolEvent::Added {
                    entry: entry.clone()
                }
            ),
            (
                2,
                MempoolEvent::Mined {
                    transaction_id: entry.transaction_id(),
                    mined_height: tip.height,
                    block_hash: tip.hash,
                }
            ),
        ]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), events.next())
            .await
            .is_err(),
        "a quiet mempool stays open without events"
    );

    let submitted = b"zallet-broadcast-transaction".to_vec();
    let outcome = deployment
        .chain_index
        .broadcast_transaction(RawTransactionBytes::new(submitted.clone()))
        .await?;
    assert_eq!(
        outcome,
        TransactionBroadcastOutcome::Accepted(BroadcastAccepted {
            transaction_id: TransactionId::from_bytes([0xb7; 32]),
        })
    );
    assert_eq!(
        deployment.broadcaster.captured_calls(),
        [RawTransactionBytes::new(submitted)]
    );
    Ok(())
}

/// The writer's mempool events for `entry`: observed, then mined at `tip`.
fn mempool_event_messages(entry: &MempoolEntry, tip: BlockId) -> [wallet::MempoolEventEnvelope; 2] {
    [
        wallet::MempoolEventEnvelope {
            cursor: vec![1],
            event_sequence: 1,
            source_observed_unix_millis: 1_774_670_400_001,
            event: Some(wallet::mempool_event_envelope::Event::Added(
                wallet::MempoolAddedEvent {
                    entry: Some(mempool_entry_message(entry)),
                },
            )),
        },
        wallet::MempoolEventEnvelope {
            cursor: vec![2],
            event_sequence: 2,
            source_observed_unix_millis: 1_774_670_400_002,
            event: Some(wallet::mempool_event_envelope::Event::Mined(
                wallet::MempoolMinedEvent {
                    transaction_id: encode_rpc_transaction_id_hex(entry.transaction_id()),
                    mined_height: tip.height.value(),
                    block_hash: encode_rpc_block_hash_hex(tip.hash),
                },
            )),
        },
    ]
}
