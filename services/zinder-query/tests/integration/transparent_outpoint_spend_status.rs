#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! Wallet-projection spend status for transparent outpoints.
//!
//! These reads back Zallet's `spend-index` contract
//! (`ChainView::outpoint_spend_status`) and librustzcash
//! `TransactionDataRequest::GetSpendingTx`.

use std::{
    num::{NonZeroU16, NonZeroU32},
    sync::Arc,
};

use eyre::eyre;
use parking_lot::Mutex;
use tonic::{Code, Request};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, Network,
    TransactionId, TransactionVersion, TransparentInputFact, TransparentInputKind,
    TransparentLockHash, TransparentOutPoint, TransparentOutpointSpendStatus,
    TransparentOutputFact, TransparentSpendFact, TransparentUnspentOutput,
    wire::encode_post_quantum_lookup,
};
use zinder_proto::capabilities::WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2;
use zinder_proto::v1::chain::chain_index_server::ChainIndex as ChainIndexService;
use zinder_proto::v1::wallet::wallet_index_server::WalletIndex as WalletIndexService;
use zinder_proto::v1::{chain, ops, wallet};
use zinder_proto::wire::{outpoint_message, transparent_outpoint_spend_status_entry_from_message};
use zinder_query::{
    NativeIndexGrpcAdapter, QueryError, RocksDbCanonicalReader, RocksDbWalletReader,
    SpendStatusReadEnd, StorageReadError, TransparentAddressTxIdsInRangeRequest,
    WalletEndpointMetadata, WalletProjectionReader, WalletQueryApi, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletProjectionReadyEvidence,
};

use crate::common::{native_serving_query_over, serving_query_from, serving_query_over};

const SCRIPT_PUB_KEY: &[u8] = &[0x51];

/// Outputs created in one block and the next block's transaction that spends
/// two of them, at input indexes 0 and 1.
struct SpendChain {
    chain: ChainFixture,
    unspent: TransparentOutPoint,
    spent_by_input_zero: TransparentOutPoint,
    spent_by_input_one: TransparentOutPoint,
    created_in_block_two: TransparentOutPoint,
    spender: TransactionId,
    spend_block: BlockId,
}

fn spend_chain() -> eyre::Result<SpendChain> {
    spend_chain_created_at(BlockHeight::new(1))
}

fn spend_chain_created_at(creation_height: BlockHeight) -> eyre::Result<SpendChain> {
    let spend_height = creation_height
        .next()
        .ok_or_else(|| eyre!("the creation height must have a successor"))?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(spend_height.value());
    let block_one = chain
        .block_at(creation_height)
        .cloned()
        .ok_or_else(|| eyre!("fixture must contain the creation height"))?;
    let block_two = chain
        .block_at(spend_height)
        .cloned()
        .ok_or_else(|| eyre!("fixture must contain the spend height"))?;
    let address = TransparentLockHash::of_script_pub_key(SCRIPT_PUB_KEY);
    let creator = TransactionId::from_bytes([0x10; 32]);
    let spender = TransactionId::from_bytes([0x20; 32]);
    let unspent = TransparentOutPoint::new(creator, 0);
    let spent_by_input_zero = TransparentOutPoint::new(creator, 1);
    let spent_by_input_one = TransparentOutPoint::new(creator, 2);
    let created_in_block_two = TransparentOutPoint::new(spender, 0);
    let output = |outpoint: TransparentOutPoint, block: &zinder_testkit::FixtureBlock| {
        TransparentUnspentOutput::new(
            SCRIPT_PUB_KEY.to_vec(),
            outpoint,
            1_000,
            block.height,
            block.hash,
        )
    };
    let spend = |spent_outpoint: TransparentOutPoint, input_index: u32| {
        TransparentSpendFact::new(
            spent_outpoint,
            input_index,
            spender,
            1,
            block_two.height,
            block_two.hash,
            1_000,
            address,
            block_one.height,
            block_one.hash,
        )
    };
    let chain = chain
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([0x2C; 32]),
            block_two.height,
            block_two.hash,
            b"block-two-coinbase".to_vec(),
        ))
        .with_address_output_index(output(unspent, &block_one))
        .with_address_output_index(output(spent_by_input_zero, &block_one))
        .with_address_output_index(output(spent_by_input_one, &block_one))
        .with_address_output_index(output(created_in_block_two, &block_two))
        .with_transparent_spend_fact(spend(spent_by_input_zero, 0))
        .with_transparent_spend_fact(spend(spent_by_input_one, 1));
    Ok(SpendChain {
        chain,
        unspent,
        spent_by_input_zero,
        spent_by_input_one,
        created_in_block_two,
        spender,
        spend_block: BlockId::new(block_two.height, block_two.hash),
    })
}

fn spent_by(spend_chain: &SpendChain, input_index: u32) -> TransparentOutpointSpendStatus {
    TransparentOutpointSpendStatus::SpentBy {
        transaction_id: spend_chain.spender,
        input_kind: TransparentInputKind::Script,
        input_index,
        block: spend_chain.spend_block,
    }
}

#[tokio::test]
async fn mixed_batch_reports_each_status_in_request_order() -> eyre::Result<()> {
    let spend_chain = spend_chain()?;
    let (wallet_query, _store_fixture) = serving_query_over(&spend_chain.chain)?;
    let visible_epoch = wallet_query.visible_tip_block(None).await?.chain_epoch;
    let never_created = TransparentOutPoint::new(TransactionId::from_bytes([0x99; 32]), 0);

    let response = wallet_query
        .transparent_outpoint_spend_status(
            vec![
                never_created,
                spend_chain.spent_by_input_one,
                spend_chain.unspent,
                spend_chain.spent_by_input_zero,
                spend_chain.created_in_block_two,
                spend_chain.spent_by_input_one,
                TransparentOutPoint::COINBASE_SENTINEL,
            ],
            None,
        )
        .await?;

    assert_eq!(response.chain_epoch, visible_epoch);
    assert_eq!(
        response.statuses,
        vec![
            TransparentOutpointSpendStatus::NotFound,
            spent_by(&spend_chain, 1),
            TransparentOutpointSpendStatus::Unspent,
            spent_by(&spend_chain, 0),
            TransparentOutpointSpendStatus::Unspent,
            spent_by(&spend_chain, 1),
            TransparentOutpointSpendStatus::NotFound,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn outpoint_count_must_be_between_one_and_the_request_cap() -> eyre::Result<()> {
    let spend_chain = spend_chain()?;
    let (wallet_query, _store_fixture) = serving_query_over(&spend_chain.chain)?;

    let empty = wallet_query
        .transparent_outpoint_spend_status(Vec::new(), None)
        .await;
    assert!(matches!(
        empty,
        Err(QueryError::TransparentOutpointCountOutOfRange {
            requested: 0,
            maximum: MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST,
        })
    ));

    let over_cap = MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST + 1;
    let oversized = wallet_query
        .transparent_outpoint_spend_status(vec![spend_chain.unspent; over_cap], None)
        .await;
    assert!(matches!(
        oversized,
        Err(QueryError::TransparentOutpointCountOutOfRange { requested, .. }) if requested == over_cap
    ));

    let at_cap = wallet_query
        .transparent_outpoint_spend_status(
            vec![spend_chain.unspent; MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST],
            None,
        )
        .await?;
    assert_eq!(
        at_cap.statuses.len(),
        MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST
    );
    assert!(
        at_cap
            .statuses
            .iter()
            .all(|status| *status == TransparentOutpointSpendStatus::Unspent)
    );
    Ok(())
}

#[tokio::test]
async fn pin_to_an_epoch_the_pair_does_not_serve_is_refused() -> eyre::Result<()> {
    let spend_chain = spend_chain()?;
    let (wallet_query, _store_fixture) = serving_query_over(&spend_chain.chain)?;
    let visible_epoch = wallet_query.visible_tip_block(None).await?.chain_epoch;

    let pinned = wallet_query
        .transparent_outpoint_spend_status(vec![spend_chain.unspent], Some(visible_epoch.id))
        .await?;
    assert_eq!(pinned.chain_epoch, visible_epoch);
    assert_eq!(
        pinned.statuses,
        vec![TransparentOutpointSpendStatus::Unspent]
    );

    let other_epoch = zinder_core::ChainEpochId::new(visible_epoch.id.value() + 1);
    let refused = wallet_query
        .transparent_outpoint_spend_status(vec![spend_chain.unspent], Some(other_epoch))
        .await;
    assert!(matches!(
        refused,
        Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == other_epoch
    ));
    Ok(())
}

/// A pair rebuilt after a reorg reports the dropped spend's outputs as unspent.
///
/// The fixture projects the wallet afresh over the replaced canonical store,
/// and the pre-reorg pin is refused. The projector's live reversal of the same
/// output families is covered by
/// `incremental_cancellation_and_collapsed_reconciliation_match_a_cold_wallet_projection`
/// in `zinder-wallet-rocksdb`.
#[tokio::test]
async fn pair_rebuilt_after_a_reorg_reports_the_dropped_spend_as_unspent() -> eyre::Result<()> {
    let spend_chain = spend_chain()?;
    let fork_height = BlockHeight::new(2);
    let replacement_chain = spend_chain.chain.fork_at(fork_height)?.extend_blocks(1);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&spend_chain.chain).with_settled_tip(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let outpoints = vec![
        spend_chain.spent_by_input_zero,
        spend_chain.spent_by_input_one,
        spend_chain.created_in_block_two,
        spend_chain.unspent,
    ];

    let (before_query, _before_store) = serving_query_from(writer.serving_store_fixture()?)?;
    let before = before_query
        .transparent_outpoint_spend_status(outpoints.clone(), None)
        .await?;
    assert_eq!(
        before.statuses,
        vec![
            spent_by(&spend_chain, 0),
            spent_by(&spend_chain, 1),
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::Unspent,
        ]
    );

    writer.replace_live_blocks(&replacement_chain, fork_height)?;
    let (after_query, _after_store) = serving_query_from(writer.serving_store_fixture()?)?;
    let after = after_query
        .transparent_outpoint_spend_status(outpoints.clone(), None)
        .await?;

    assert_ne!(after.chain_epoch.id, before.chain_epoch.id);
    assert_eq!(
        after.statuses,
        vec![
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::NotFound,
            TransparentOutpointSpendStatus::Unspent,
        ]
    );
    let stale_pin = after_query
        .transparent_outpoint_spend_status(outpoints, Some(before.chain_epoch.id))
        .await;
    assert!(matches!(
        stale_pin,
        Err(QueryError::ChainEpochPinUnavailable { .. })
    ));
    Ok(())
}

/// A store whose history starts after a checkpoint confirms the outputs it
/// retains but cannot prove that an outpoint was never created.
#[tokio::test]
async fn miss_on_checkpointed_history_reports_history_unavailable() -> eyre::Result<()> {
    let first_retained_height = BlockHeight::new(2);
    let spend_chain = spend_chain_created_at(first_retained_height)?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&spend_chain.chain).with_history_floor(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (wallet_query, _store_fixture) = serving_query_from(writer.into_serving_store_fixture()?)?;
    let visible_epoch = wallet_query.visible_tip_block(None).await?.chain_epoch;
    let never_created = TransparentOutPoint::new(TransactionId::from_bytes([0x99; 32]), 0);

    for at_epoch_id in [None, Some(visible_epoch.id)] {
        let retained = wallet_query
            .transparent_outpoint_spend_status(
                vec![spend_chain.unspent, spend_chain.spent_by_input_zero],
                at_epoch_id,
            )
            .await?;
        assert_eq!(
            retained.statuses,
            vec![
                TransparentOutpointSpendStatus::Unspent,
                spent_by(&spend_chain, 0),
            ]
        );

        let outcome = wallet_query
            .transparent_outpoint_spend_status(
                vec![spend_chain.unspent, never_created],
                at_epoch_id,
            )
            .await;
        assert!(
            matches!(
                outcome,
                Err(QueryError::CanonicalHistoryUnavailable {
                    first_available_height
                }) if first_available_height == first_retained_height
            ),
            "expected the history floor for pin {at_epoch_id:?}, got {outcome:?}"
        );
    }
    Ok(())
}

/// A store whose history starts after a checkpoint refuses transparent tx-id
/// ranges that reach below its first retained height instead of pretending
/// earlier history is empty.
#[tokio::test]
async fn checkpointed_history_rejects_transparent_tx_ids_in_excluded_range() -> eyre::Result<()> {
    let first_retained_height = BlockHeight::new(2);
    let spend_chain = spend_chain_created_at(first_retained_height)?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&spend_chain.chain).with_history_floor(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (wallet_query, _store_fixture) = serving_query_from(writer.into_serving_store_fixture()?)?;
    let visible_epoch = wallet_query.visible_tip_block(None).await?.chain_epoch;
    let lock_hash = TransparentLockHash::of_script_pub_key(SCRIPT_PUB_KEY);

    for at_epoch_id in [None, Some(visible_epoch.id)] {
        let excluded = wallet_query
            .transparent_address_tx_ids_in_range(
                TransparentAddressTxIdsInRangeRequest {
                    lock_hash,
                    start_height: BlockHeight::new(1),
                    end_height: BlockHeight::new(3),
                    max_entries: NonZeroU32::MAX,
                    from_cursor: None,
                },
                at_epoch_id,
            )
            .await;
        assert!(
            matches!(
                excluded,
                Err(QueryError::CanonicalHistoryUnavailable {
                    first_available_height
                }) if first_available_height == first_retained_height
            ),
            "expected the history floor for pin {at_epoch_id:?}, got {excluded:?}"
        );

        let retained = wallet_query
            .transparent_address_tx_ids_in_range(
                TransparentAddressTxIdsInRangeRequest {
                    lock_hash,
                    start_height: first_retained_height,
                    end_height: BlockHeight::new(3),
                    max_entries: NonZeroU32::MAX,
                    from_cursor: None,
                },
                at_epoch_id,
            )
            .await?;
        assert_eq!(retained.artifacts.len(), 2);
        let retained_tx_ids: Vec<_> = retained
            .artifacts
            .iter()
            .map(|artifact| artifact.transaction_id)
            .collect();
        assert_checkpointed_history_cursor_continuation(
            &wallet_query,
            lock_hash,
            first_retained_height,
            at_epoch_id,
            &retained_tx_ids,
        )
        .await?;
    }
    Ok(())
}

async fn assert_checkpointed_history_cursor_continuation(
    wallet_query: &WalletServingQuery<()>,
    lock_hash: TransparentLockHash,
    first_retained_height: BlockHeight,
    at_epoch_id: Option<zinder_core::ChainEpochId>,
    retained_tx_ids: &[TransactionId],
) -> eyre::Result<()> {
    let page_one = wallet_query
        .transparent_address_tx_ids_in_range(
            TransparentAddressTxIdsInRangeRequest {
                lock_hash,
                start_height: first_retained_height,
                end_height: BlockHeight::new(3),
                max_entries: NonZeroU32::MIN,
                from_cursor: None,
            },
            at_epoch_id,
        )
        .await?;
    assert_eq!(page_one.artifacts.len(), 1);
    let cursor = page_one
        .next_cursor
        .ok_or_else(|| eyre!("expected continuation cursor after first retained entry"))?;

    // Resuming from a valid cursor ignores start_height = 0 even on a checkpointed store.
    let page_two = wallet_query
        .transparent_address_tx_ids_in_range(
            TransparentAddressTxIdsInRangeRequest {
                lock_hash,
                start_height: BlockHeight::new(0),
                end_height: BlockHeight::new(3),
                max_entries: NonZeroU32::MIN,
                from_cursor: Some(cursor),
            },
            at_epoch_id,
        )
        .await?;
    assert_eq!(page_two.artifacts.len(), 1);
    assert_eq!(
        [
            page_one.artifacts[0].transaction_id,
            page_two.artifacts[0].transaction_id,
        ]
        .as_slice(),
        retained_tx_ids
    );
    Ok(())
}

/// Checkpointed native gRPC history reads enforce bounds on fresh calls and
/// allow cursor continuations with `start_height = 0`.
#[tokio::test]
async fn native_endpoint_checkpointed_history_bounds_and_cursor_continuation() -> eyre::Result<()> {
    let first_retained_height = BlockHeight::new(2);
    let (adapter, _store_fixture, address) =
        checkpointed_pq_history_adapter(first_retained_height)?;
    let address_lookup = wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::Address(address)),
    };
    let Err(excluded) = WalletIndexService::transparent_address_tx_ids_in_range(
        &adapter,
        Request::new(wallet::TransparentAddressTxIdsInRangeRequest {
            address: Some(address_lookup.clone()),
            start_height: 1,
            end_height: 3,
            max_entries: 10,
            from_cursor: Vec::new(),
        }),
    )
    .await
    else {
        return Err(eyre!(
            "expected FAILED_PRECONDITION for fresh range below first_available_height"
        ));
    };
    assert_eq!(excluded.code(), Code::FailedPrecondition);
    assert_eq!(
        excluded
            .get_error_details()
            .error_info()
            .map(|info| info.reason.as_str()),
        Some("CANONICAL_HISTORY_UNAVAILABLE")
    );

    let (page_one_heights, page_one_cursor) = collect_native_history_page(
        &adapter,
        wallet::TransparentAddressTxIdsInRangeRequest {
            address: Some(address_lookup.clone()),
            start_height: first_retained_height.value(),
            end_height: 3,
            max_entries: 1,
            from_cursor: Vec::new(),
        },
    )
    .await?;
    assert_eq!(page_one_heights, vec![2]);
    assert_ne!(page_one_cursor, [] as [u8; 0]);

    let (page_two_heights, page_two_cursor) = collect_native_history_page(
        &adapter,
        wallet::TransparentAddressTxIdsInRangeRequest {
            address: Some(address_lookup),
            start_height: 0,
            end_height: 3,
            max_entries: 1,
            from_cursor: page_one_cursor,
        },
    )
    .await?;
    assert_eq!(page_two_heights, vec![3]);
    assert_eq!(page_two_cursor, [] as [u8; 0]);
    Ok(())
}

fn checkpointed_pq_history_adapter(
    first_retained_height: BlockHeight,
) -> eyre::Result<(
    NativeIndexGrpcAdapter<WalletServingQuery<()>>,
    zinder_testkit::WalletServingStoreFixture,
    String,
)> {
    let commitment = [0x5c; 32];
    let address = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &commitment);
    let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let b2 = chain
        .block_at(first_retained_height)
        .cloned()
        .ok_or_else(|| eyre!("missing block 2"))?;
    let b3 = chain
        .block_at(BlockHeight::new(3))
        .cloned()
        .ok_or_else(|| eyre!("missing block 3"))?;
    let tx_b = TransactionId::from_bytes([0x82; 32]);
    let mut rows_b =
        FixtureTransactionRows::from_raw_transaction(tx_b, b2.height, b2.hash, 0, vec![0xB2]);
    rows_b.facts.public_facts.version = TransactionVersion::V7;
    rows_b.facts.transparent_outputs = vec![TransparentOutputFact::post_quantum(
        0, 5_000, 0, 1, commitment,
    )];
    let tx_c = TransactionId::from_bytes([0x83; 32]);
    let mut rows_c =
        FixtureTransactionRows::from_raw_transaction(tx_c, b3.height, b3.hash, 0, vec![0xC3]);
    rows_c.facts.public_facts.version = TransactionVersion::V7;
    rows_c.post_quantum_inputs = vec![TransparentInputFact::new(
        0,
        TransparentOutPoint::new(tx_b, 0),
    )];
    chain = chain
        .with_transaction_rows(rows_b)
        .with_transaction_rows(rows_c);

    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (wallet_query, store_fixture) = serving_query_from(writer.into_serving_store_fixture()?)?;
    Ok((
        NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default()),
        store_fixture,
        address,
    ))
}

async fn collect_native_history_page(
    adapter: &NativeIndexGrpcAdapter<WalletServingQuery<()>>,
    request: wallet::TransparentAddressTxIdsInRangeRequest,
) -> eyre::Result<(Vec<u32>, Vec<u8>)> {
    use tokio_stream::StreamExt as _;
    use wallet::transparent_address_tx_ids_chunk::Body;

    let mut stream =
        WalletIndexService::transparent_address_tx_ids_in_range(adapter, Request::new(request))
            .await?
            .into_inner();
    let mut heights = Vec::new();
    let mut cursor = Vec::new();
    while let Some(chunk) = stream.next().await {
        match chunk?.body {
            Some(Body::Header(_)) => {}
            Some(Body::Item(entry)) => {
                heights.push(entry.block_height);
                cursor = entry.cursor;
            }
            None => return Err(eyre!("history chunk omitted body")),
        }
    }
    Ok((heights, cursor))
}

/// The projection tracks post-quantum coins like script coins, so a spend
/// through a post-quantum input names that input list and its index.
#[tokio::test]
async fn post_quantum_outpoints_report_their_spend_status() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let block_at = |height| {
        chain
            .block_at(BlockHeight::new(height))
            .cloned()
            .ok_or_else(|| eyre!("fixture must contain height {height}"))
    };
    let block_one = block_at(1)?;
    let block_two = block_at(2)?;
    let funding = TransactionId::from_bytes([0x30; 32]);
    let mut funding_rows = FixtureTransactionRows::from_raw_transaction(
        funding,
        block_one.height,
        block_one.hash,
        0,
        b"post-quantum-funding".to_vec(),
    );
    funding_rows.facts.public_facts.version = TransactionVersion::V7;
    funding_rows.facts.transparent_outputs = vec![
        TransparentOutputFact::post_quantum(0, 9_000, 1, 1, [0x5a; 32]),
        TransparentOutputFact::post_quantum(1, 4_000, 1, 1, [0x5b; 32]),
    ];
    let spender = TransactionId::from_bytes([0x31; 32]);
    let mut spending_rows = FixtureTransactionRows::from_raw_transaction(
        spender,
        block_two.height,
        block_two.hash,
        1,
        b"post-quantum-spend".to_vec(),
    );
    spending_rows.facts.public_facts.version = TransactionVersion::V7;
    let spent_coin = TransparentOutPoint::new(funding, 0);
    let unspent_coin = TransparentOutPoint::new(funding, 1);
    spending_rows.post_quantum_inputs = vec![TransparentInputFact::new(0, spent_coin)];
    let chain = chain
        .with_transaction_rows(funding_rows)
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([0x2C; 32]),
            block_two.height,
            block_two.hash,
            b"block-two-coinbase".to_vec(),
        ))
        .with_transaction_rows(spending_rows);
    let (wallet_query, _store_fixture) = serving_query_over(&chain)?;
    let never_created = TransparentOutPoint::new(funding, 2);

    let answered = wallet_query
        .transparent_outpoint_spend_status(vec![never_created, spent_coin, unspent_coin], None)
        .await?;

    assert_eq!(
        answered.statuses,
        vec![
            TransparentOutpointSpendStatus::NotFound,
            TransparentOutpointSpendStatus::SpentBy {
                transaction_id: spender,
                input_kind: TransparentInputKind::PostQuantum,
                input_index: 0,
                block: BlockId::new(block_two.height, block_two.hash),
            },
            TransparentOutpointSpendStatus::Unspent,
        ]
    );
    Ok(())
}

/// A batch on checkpointed history ends at its first missing outpoint.
///
/// That miss fails the request, so the outpoints after it are never read
/// and cannot change its outcome. Complete history reads the whole batch.
#[tokio::test]
async fn checkpointed_history_reads_an_outpoint_batch_only_through_its_first_miss()
-> eyre::Result<()> {
    let first_retained_height = BlockHeight::new(2);
    let spend_chain = spend_chain_created_at(first_retained_height)?;
    let never_created = TransparentOutPoint::new(TransactionId::from_bytes([0x99; 32]), 0);
    let batch = vec![
        spend_chain.unspent,
        never_created,
        spend_chain.spent_by_input_zero,
        never_created,
    ];

    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&spend_chain.chain).with_history_floor(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (query, wallet_reads, _store) = recording_query(&mut writer)?;
    let outcome = query
        .transparent_outpoint_spend_status(batch.clone(), None)
        .await;
    assert!(
        matches!(
            outcome,
            Err(QueryError::CanonicalHistoryUnavailable {
                first_available_height
            }) if first_available_height == first_retained_height
        ),
        "a miss on checkpointed history must fail the request, got {outcome:?}"
    );
    assert_eq!(
        *wallet_reads.lock(),
        vec![(SpendStatusReadEnd::FirstNotFound, 2)],
        "the read must stop at the first missing outpoint"
    );

    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&spend_chain_created_at(BlockHeight::new(1))?.chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let (query, wallet_reads, _store) = recording_query(&mut writer)?;
    let statuses = query
        .transparent_outpoint_spend_status(batch, None)
        .await?
        .statuses;
    assert_eq!(statuses.len(), 4);
    assert_eq!(
        *wallet_reads.lock(),
        vec![(SpendStatusReadEnd::AllOutpoints, 4)]
    );
    Ok(())
}

/// Each spend-status read a [`RecordingWalletReader`] passed on: where it
/// ended, and how many statuses it returned.
type SpendStatusReads = Arc<Mutex<Vec<(SpendStatusReadEnd, usize)>>>;

/// A query over the readers of `writer` whose wallet reader records its
/// spend-status reads.
fn recording_query(
    writer: &mut CanonicalWriterFixture,
) -> eyre::Result<(
    WalletServingQuery<()>,
    SpendStatusReads,
    zinder_testkit::WalletServingStoreFixture,
)> {
    let mut store = writer.serving_store_fixture()?;
    let (canonical, wallet) = store.take_readers()?;
    let reads = SpendStatusReads::default();
    let pair = WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RecordingWalletReader {
            inner: RocksDbWalletReader::new(wallet),
            reads: Arc::clone(&reads),
        }),
    )?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    Ok((query, reads, store))
}

/// Delegates every read and records each spend-status read.
struct RecordingWalletReader {
    inner: RocksDbWalletReader,
    reads: SpendStatusReads,
}

#[async_trait::async_trait]
impl WalletProjectionReader for RecordingWalletReader {
    fn network(&self) -> Network {
        self.inner.network()
    }

    fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        self.inner.ready_evidence()
    }

    async fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, StorageReadError> {
        self.inner
            .address_unspent_outputs_page_from_height(lock_hash, start_height, after, page_size)
            .await
    }

    async fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, StorageReadError> {
        self.inner
            .address_transaction_history_range_page(lock_hash, height_range, after, page_size)
            .await
    }

    async fn total_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
    ) -> Result<u64, StorageReadError> {
        self.inner.total_address_balance(addresses).await
    }

    async fn outpoint_spend_statuses(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        end: SpendStatusReadEnd,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, StorageReadError> {
        let statuses = self.inner.outpoint_spend_statuses(outpoints, end).await?;
        self.reads.lock().push((end, statuses.len()));
        Ok(statuses)
    }
}

#[tokio::test]
async fn native_endpoint_advertises_and_serves_spend_status_over_grpc() -> eyre::Result<()> {
    let spend_chain = spend_chain()?;
    let (query, _store_fixture, _ingest_control_fixture) =
        native_serving_query_over(&spend_chain.chain).await?;
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());
    let server_info =
        ChainIndexService::server_info(&adapter, Request::new(chain::ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .and_then(|info| info.common)
            .ok_or_else(|| eyre!("server info omitted its common metadata"))?;
    assert!(
        server_info
            .capabilities
            .iter()
            .any(|capability| capability == WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2)
    );
    let outpoints = [spend_chain.spent_by_input_one, spend_chain.unspent];

    let response = WalletIndexService::transparent_outpoint_spend_status(
        &adapter,
        Request::new(wallet::TransparentOutpointSpendStatusRequest {
            outpoints: outpoints.iter().map(outpoint_message).collect(),
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await?
    .into_inner();

    assert!(
        response
            .chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.chain_epoch.as_ref())
            .is_some()
    );
    let entries = response
        .entries
        .iter()
        .map(transparent_outpoint_spend_status_entry_from_message)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        entries,
        vec![
            (spend_chain.spent_by_input_one, spent_by(&spend_chain, 1)),
            (spend_chain.unspent, TransparentOutpointSpendStatus::Unspent),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn native_endpoint_rejects_invalid_outpoint_requests_as_invalid_argument() -> eyre::Result<()>
{
    let spend_chain = spend_chain()?;
    let (query, _store_fixture, _ingest_control_fixture) =
        native_serving_query_over(&spend_chain.chain).await?;
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());

    let Err(oversized) = WalletIndexService::transparent_outpoint_spend_status(
        &adapter,
        Request::new(wallet::TransparentOutpointSpendStatusRequest {
            outpoints: vec![
                outpoint_message(&spend_chain.unspent);
                MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST + 1
            ],
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await
    else {
        return Err(eyre!("an over-cap request must be rejected"));
    };
    assert_eq!(oversized.code(), Code::InvalidArgument);
    let details = oversized.get_error_details();
    assert_eq!(
        details
            .error_info()
            .and_then(|error_info| ops::ErrorReason::from_str_name(&error_info.reason)),
        Some(ops::ErrorReason::TransparentOutpointCountOutOfRange)
    );
    assert_eq!(
        details
            .bad_request()
            .and_then(|bad_request| bad_request.field_violations.first())
            .map(|violation| violation.field.as_str()),
        Some("outpoints")
    );

    let Err(malformed) = WalletIndexService::transparent_outpoint_spend_status(
        &adapter,
        Request::new(wallet::TransparentOutpointSpendStatusRequest {
            outpoints: vec![chain::OutPoint {
                transaction_id: "not-hex".to_owned(),
                output_index: 0,
            }],
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await
    else {
        return Err(eyre!("a malformed transaction id must be rejected"));
    };
    assert_eq!(malformed.code(), Code::InvalidArgument);
    Ok(())
}
