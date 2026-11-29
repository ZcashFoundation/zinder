#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

mod bounded_ranges;
mod range_admission;
mod range_rewind;

use std::{
    convert::Infallible,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use std::{num::NonZeroU32, time::Duration};

use eyre::eyre;
use tokio::net::TcpListener;
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tonic::{
    Response, Status,
    body::Body as TonicBody,
    codegen::{Body, BoxFuture, Service, StdError, http},
    server::{NamedService, ServerStreamingService, UnaryService},
    transport::Server,
};
use zinder_client::{
    BlockHeight, BlockHeightRange, BlockId, Capability, CapabilityDescriptor, ChainEvent,
    ChainIndex, ConsensusBranchId, EndpointBackedIndex, EventStreamStart, IndexerError,
    MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, Network, NetworkUpgradeActivation, OwnedChainSnapshot,
    RemoteChainIndex, RemoteOpenOptions, RetryPolicy, TransactionId, TransparentAddressScriptHash,
    TransparentAddressTxIdsQuery, TransparentOutPoint, TransparentOutpointSpendStatus,
    TransparentUnspentOutput,
};
use zinder_core::TransparentSpendFact;
use zinder_proto::v1::wallet;
use zinder_query::{
    AdmittedIngestControl, RocksDbCanonicalReader, RocksDbWalletReader, WalletEndpointMetadata,
    WalletQueryApi, WalletQueryGrpcAdapter, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_testkit::{
    ChainFixture, IngestControlFixture, WalletServingStoreFixture,
    sample_regtest_upgrade_activations,
};

#[tokio::test]
async fn remote_chain_index_round_trips_chain_index_calls_over_grpc() -> eyre::Result<()> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let mut store_fixture =
        WalletServingStoreFixture::from_chain(&chain_fixture, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_control_fixture.endpoint(),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    let grpc_adapter = WalletQueryGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default());
    let endpoint = spawn_wallet_query(grpc_adapter).await?;
    let chain_index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;

    let server_info = chain_index.server_info().await?;
    let current_epoch = chain_index.current_epoch().await?;
    let compact_block = chain_index
        .compact_block_at(BlockHeight::new(1), None)
        .await?;
    let mut compact_blocks = chain_index
        .compact_blocks_in_range(
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2)),
            None,
        )
        .await?;
    let mut compact_block_count = 0;
    while let Some(compact_block_result) = compact_blocks.next().await {
        compact_block_result?;
        compact_block_count += 1;
    }
    let mut events = chain_index
        .chain_events(EventStreamStart::EarliestRetained)
        .await?;
    let first_event = tokio::time::timeout(Duration::from_secs(2), events.next())
        .await?
        .ok_or_else(|| eyre!("chain-events stream closed before first event"))??;

    assert_eq!(server_info.network, Network::ZcashRegtest);
    assert_eq!(server_info.service_name, "zinder-query");
    assert_eq!(current_epoch.visible_tip_height, BlockHeight::new(2));
    assert_eq!(compact_block.height(), BlockHeight::new(1));
    assert_eq!(compact_block_count, 2);
    assert!(matches!(
        first_event.event,
        ChainEvent::ChainCommitted { committed }
            if committed.block_range.start == BlockHeight::new(1)
    ));
    assert_ne!(first_event.cursor.as_bytes(), [] as [u8; 0]);

    Ok(())
}

/// A canonical writer parked by a reorg deeper than its window reaches the
/// client as one typed error on new reads and on an already open
/// chain-event stream.
#[tokio::test]
async fn parked_writer_halt_reaches_unary_reads_and_open_chain_event_streams() -> eyre::Result<()> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let mut store_fixture =
        WalletServingStoreFixture::from_chain(&chain_fixture, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_control_fixture.endpoint(),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    let readiness = zinder_runtime::Readiness::new(zinder_runtime::ReadinessState::ready(Some(2)));
    let grpc_adapter = WalletQueryGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default())
        .with_traffic_readiness(readiness.clone());
    let endpoint = spawn_gated_wallet_query(grpc_adapter, readiness.clone()).await?;
    let chain_index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    let mut events = chain_index
        .chain_events(EventStreamStart::EarliestRetained)
        .await?;
    tokio::time::timeout(Duration::from_secs(2), events.next())
        .await?
        .ok_or_else(|| eyre!("chain-events stream closed before first event"))??;

    readiness.set(zinder_runtime::ReadinessState::reorg_window_exceeded(
        1_001,
        1_000,
        Some(1_000),
        Some(2),
    ));
    let stream_halt = loop {
        match tokio::time::timeout(Duration::from_secs(2), events.next()).await? {
            Some(Ok(_)) => {}
            Some(Err(error)) => break error,
            None => return Err(eyre!("chain-events stream ended without a typed halt")),
        }
    };
    let unary_halt = chain_index
        .current_epoch()
        .await
        .err()
        .ok_or_else(|| eyre!("a parked writer must refuse new reads"))?;

    for halt in [&stream_halt, &unary_halt] {
        assert!(
            matches!(
                halt,
                IndexerError::ReorgWindowExceeded {
                    replacement_depth_blocks: Some(1_001),
                    reorg_window_blocks: Some(1_000),
                    covered_depth_blocks: Some(1_000),
                }
            ),
            "{halt:?}"
        );
        assert_eq!(halt.retry_policy(), RetryPolicy::OperatorActionRequired);
    }
    Ok(())
}

#[tokio::test]
async fn remote_chain_index_returns_typed_network_upgrade_activations() -> eyre::Result<()> {
    let expected = sample_regtest_upgrade_activations();
    let activations = Arc::new(expected.clone());
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let mut store_fixture =
        WalletServingStoreFixture::from_chain(&chain_fixture, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let serving_pair_slot = WalletServingPairSlot::new(serving_pair);
    let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_control_fixture.endpoint(),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        serving_pair_slot,
        admitted_ingest_control,
    );
    let endpoint = spawn_wallet_query(WalletQueryGrpcAdapter::new(
        wallet_query,
        WalletEndpointMetadata::default(),
    ))
    .await?;
    let chain_index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;

    let activations = chain_index.network_upgrade_activations().await?;
    let erased: &dyn ChainIndex = &chain_index;
    let erased_activations = erased.network_upgrade_activations().await?;

    assert_eq!(activations, expected);
    assert_eq!(erased_activations, expected);
    let first = activations
        .activations()
        .first()
        .ok_or_else(|| eyre!("fixture activation table must not be empty"))?;
    let expected_first = NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(0x5BA8_1B19),
        activation_height: BlockHeight::new(1),
        name: "Overwinter".to_owned(),
    };
    assert_eq!(first, &expected_first);
    Ok(())
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one end-to-end contract test keeps capability admission, exact-pair reads, pagination, empty history, and epoch replacement in one server lifecycle"
)]
async fn serving_pair_address_indexes_are_epoch_bound_ascending_and_cursor_resumable()
-> eyre::Result<()> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let address_script_hash = TransparentAddressScriptHash::from_bytes([0x51; 32]);
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let indexed_blocks = chain_fixture.blocks().to_vec();
    let chain_fixture =
        indexed_blocks
            .iter()
            .enumerate()
            .fold(chain_fixture, |chain, (tx_index, block)| {
                chain.with_address_output_index(TransparentUnspentOutput::new(
                    address_script_hash,
                    vec![0x51],
                    TransparentOutPoint::new(
                        TransactionId::from_bytes(
                            [u8::try_from(tx_index + 1).unwrap_or_default(); 32],
                        ),
                        0,
                    ),
                    u64::try_from(tx_index + 1).unwrap_or_default(),
                    block.height,
                    block.hash,
                ))
            });
    let mut store_fixture =
        WalletServingStoreFixture::from_chain(&chain_fixture, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_control_fixture.endpoint(),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    let endpoint = spawn_wallet_query(WalletQueryGrpcAdapter::new(
        wallet_query,
        WalletEndpointMetadata::default(),
    ))
    .await?;
    let chain_index = Arc::new(RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?);

    let server_info = chain_index.server_info().await?;
    assert!(server_info.supports(Capability::TransparentAddressUnspentOutputs));
    assert!(server_info.supports(Capability::TransparentAddressHistory));
    assert!(!server_info.supports(Capability::Broadcast));
    let snapshot = OwnedChainSnapshot::capture(Arc::clone(&chain_index)).await?;
    let mut unspent_outputs = snapshot
        .transparent_address_unspent_outputs(address_script_hash, BlockHeight::new(0))
        .await?;
    let mut unspent_count = 0;
    while let Some(output) = unspent_outputs.next().await {
        let output = output?;
        assert_eq!(output.chain_epoch, snapshot.chain_epoch());
        unspent_count += 1;
    }
    assert_eq!(unspent_count, 3);

    let mut first_page = snapshot
        .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
            address_script_hash,
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: Some(NonZeroU32::new(2).ok_or_else(|| eyre!("two is non-zero"))?),
            from_cursor: None,
            at_epoch_id: None,
        })
        .await?;
    let first = first_page
        .next()
        .await
        .ok_or_else(|| eyre!("first history page omitted height one"))??;
    let second = first_page
        .next()
        .await
        .ok_or_else(|| eyre!("first history page omitted height two"))??;
    assert!(first_page.next().await.is_none());
    assert_eq!(
        [first.artifact.block_height, second.artifact.block_height],
        [BlockHeight::new(1), BlockHeight::new(2)]
    );
    assert_eq!(first.chain_epoch, snapshot.chain_epoch());
    assert_eq!(second.chain_epoch, snapshot.chain_epoch());
    assert!(first.cursor.is_none());
    let cursor = second
        .cursor
        .ok_or_else(|| eyre!("first history page omitted its continuation"))?;

    let mut second_page = snapshot
        .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
            address_script_hash,
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: Some(NonZeroU32::new(2).ok_or_else(|| eyre!("two is non-zero"))?),
            from_cursor: Some(cursor),
            at_epoch_id: None,
        })
        .await?;
    let third = second_page
        .next()
        .await
        .ok_or_else(|| eyre!("second history page omitted height three"))??;
    assert!(second_page.next().await.is_none());
    assert_eq!(third.artifact.block_height, BlockHeight::new(3));
    assert_eq!(third.chain_epoch, snapshot.chain_epoch());
    assert!(third.cursor.is_none());

    let mut empty_page = snapshot
        .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
            address_script_hash: TransparentAddressScriptHash::from_bytes([0x52; 32]),
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: None,
            from_cursor: None,
            at_epoch_id: None,
        })
        .await?;
    assert!(empty_page.next().await.is_none());

    let mut expired_page = chain_index
        .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
            address_script_hash,
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: None,
            from_cursor: None,
            at_epoch_id: Some(zinder_client::ChainEpochId::new(
                snapshot.chain_epoch().id.value() + 1,
            )),
        })
        .await?;
    assert!(matches!(
        expired_page.next().await,
        Some(Err(zinder_client::IndexerError::ChainEpochPinUnavailable))
    ));

    Ok(())
}

/// Zallet's `spend-index` backend asks one outpoint at a time from a
/// captured snapshot (`ChainView::outpoint_spend_status`); batch callers may
/// pass more outpoints than one request carries.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one server lifecycle covers the snapshot call, request splitting, empty input, and pin refusal"
)]
async fn outpoint_spend_status_splits_large_batches_at_one_snapshot_epoch() -> eyre::Result<()> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let block_one = chain_fixture
        .block_at(BlockHeight::new(1))
        .cloned()
        .ok_or_else(|| eyre!("fixture must contain height 1"))?;
    let block_two = chain_fixture
        .block_at(BlockHeight::new(2))
        .cloned()
        .ok_or_else(|| eyre!("fixture must contain height 2"))?;
    let address_script_hash = TransparentAddressScriptHash::from_bytes([0x61; 32]);
    let creator = TransactionId::from_bytes([0x62; 32]);
    let spender = TransactionId::from_bytes([0x63; 32]);
    let unspent = TransparentOutPoint::new(creator, 0);
    let spent = TransparentOutPoint::new(creator, 1);
    let chain_fixture = [unspent, spent]
        .into_iter()
        .fold(chain_fixture, |chain, outpoint| {
            chain.with_address_output_index(TransparentUnspentOutput::new(
                address_script_hash,
                vec![0x61],
                outpoint,
                5_000,
                block_one.height,
                block_one.hash,
            ))
        })
        .with_transparent_spend_fact(TransparentSpendFact::new(
            spent,
            0,
            spender,
            0,
            block_two.height,
            block_two.hash,
            5_000,
            address_script_hash,
            block_one.height,
            block_one.hash,
        ));
    let mut store_fixture =
        WalletServingStoreFixture::from_chain(&chain_fixture, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_control_fixture.endpoint(),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    let endpoint = spawn_wallet_query(WalletQueryGrpcAdapter::new(
        wallet_query,
        WalletEndpointMetadata::default(),
    ))
    .await?;
    let chain_index = Arc::new(RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?);
    assert!(
        chain_index
            .server_info()
            .await?
            .supports(Capability::TransparentOutpointSpendStatus)
    );
    let snapshot = OwnedChainSnapshot::capture(Arc::clone(&chain_index)).await?;
    let spent_by = TransparentOutpointSpendStatus::SpentBy {
        transaction_id: spender,
        input_index: 0,
        block: BlockId::new(block_two.height, block_two.hash),
    };

    let single = snapshot.transparent_outpoint_spend_status(&[spent]).await?;
    assert_eq!(single.chain_epoch, snapshot.chain_epoch());
    assert_eq!(single.statuses, vec![spent_by]);

    // The server rejects more than one request's worth of outpoints, so a
    // successful oversized call proves the client split it. The known
    // outpoints sit at both edges of the first request boundary.
    let never_created = TransparentOutPoint::new(TransactionId::from_bytes([0x64; 32]), 0);
    let batch_len = MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST * 2 + 3;
    let mut outpoints = vec![never_created; batch_len];
    let boundary = MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST;
    outpoints[0] = spent;
    outpoints[boundary - 1] = unspent;
    outpoints[boundary] = spent;
    outpoints[batch_len - 1] = unspent;
    let split = snapshot
        .transparent_outpoint_spend_status(&outpoints)
        .await?;
    assert_eq!(split.chain_epoch, snapshot.chain_epoch());
    assert_eq!(split.statuses.len(), batch_len);
    for (position, status) in split.statuses.iter().enumerate() {
        let expected = match position {
            0 => spent_by,
            position if position == boundary => spent_by,
            position if position == boundary - 1 || position == batch_len - 1 => {
                TransparentOutpointSpendStatus::Unspent
            }
            _ => TransparentOutpointSpendStatus::NotFound,
        };
        assert_eq!(*status, expected, "status at position {position}");
    }
    let unpinned = chain_index
        .transparent_outpoint_spend_status(&outpoints, None)
        .await?;
    assert_eq!(unpinned, split);

    let empty = snapshot.transparent_outpoint_spend_status(&[]).await?;
    assert_eq!(empty.chain_epoch, snapshot.chain_epoch());
    assert_eq!(empty.statuses, []);
    assert!(matches!(
        chain_index
            .transparent_outpoint_spend_status(&[], None)
            .await,
        Err(IndexerError::InvalidRequest { .. })
    ));

    let retired_epoch = zinder_client::ChainEpochId::new(snapshot.chain_epoch().id.value() + 1);
    let refused = chain_index
        .transparent_outpoint_spend_status(&[unspent], Some(retired_epoch))
        .await;
    assert!(matches!(
        refused,
        Err(IndexerError::ChainEpochPinUnavailable)
    ));
    Ok(())
}

fn reorg_event(
    event_sequence: u64,
    previous: u64,
    current: u64,
) -> eyre::Result<wallet::ChainEventEnvelope> {
    reorg_event_at(event_sequence, previous, current, 4)
}

fn reorg_event_at(
    event_sequence: u64,
    previous: u64,
    current: u64,
    fork_start: u32,
) -> eyre::Result<wallet::ChainEventEnvelope> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(5);
    let mut reverted = chain
        .chain_epoch(zinder_client::ChainEpochId::new(previous))
        .ok_or_else(|| eyre!("missing reverted epoch"))?;
    let settled = chain
        .block_at(BlockHeight::new(3))
        .ok_or_else(|| eyre!("missing settled block"))?;
    reverted.settled_tip_height = settled.height;
    reverted.settled_tip_hash = settled.hash;
    let mut committed = reverted;
    committed.id = zinder_client::ChainEpochId::new(current);
    committed.visible_tip_hash = zinder_client::BlockHash::from_bytes([0x34; 32]);
    let mut message = chain_event_message(
        committed,
        event_sequence,
        event_sequence.to_be_bytes().to_vec(),
    );
    message.event = Some(wallet::chain_event_envelope::Event::ChainReorged(
        wallet::ChainReorged {
            reverted: Some(wallet::ChainRangeReverted {
                chain_epoch: Some(zinder_proto::wire::chain_epoch_message(reverted)),
                start_height: fork_start,
                end_height: 5,
            }),
            committed: Some(wallet::ChainEpochCommitted {
                chain_epoch: Some(zinder_proto::wire::chain_epoch_message(committed)),
                start_height: fork_start,
                end_height: 5,
            }),
        },
    ));
    Ok(message)
}

async fn chain_events_at_revision(
    revision: WalletRevision,
    start: EventStreamStart<zinder_client::ChainEventCursor>,
    events: Vec<wallet::ChainEventEnvelope>,
) -> eyre::Result<zinder_client::ChainEventStream> {
    let endpoint = spawn_malformed_event_service::<wallet::ChainEventsRequest, _>(
        "/zinder.v1.wallet.WalletQuery/ChainEvents",
        events,
        revision,
    )
    .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    Ok(index.chain_events(start).await?)
}

#[tokio::test]
async fn an_unmarked_stream_rejects_settled_subscriptions_and_enforces_visible_resume_ranges()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut epoch = chain
        .chain_epoch(zinder_client::ChainEpochId::new(2))
        .ok_or_else(|| eyre!("missing chain epoch"))?;
    let settled = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre!("missing settled block"))?;
    epoch.settled_tip_height = settled.height;
    epoch.settled_tip_hash = settled.hash;
    let message = chain_event_message(epoch, 2, vec![2]);
    let endpoint = spawn_malformed_chain_event_service(vec![message]).await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    assert!(matches!(
        index
            .chain_events_for_family(
                EventStreamStart::LiveTail,
                zinder_client::ChainEventStreamFamily::Settled
            )
            .await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    let cursor = zinder_client::ChainEventCursor::from_bytes([1]);
    let mut visible = index
        .chain_events(EventStreamStart::AfterCursor(cursor))
        .await?;
    assert!(matches!(
        visible.next().await,
        Some(Err(IndexerError::MalformedResponse {
            field: "committed.block_range",
            ..
        }))
    ));
    Ok(())
}

#[tokio::test]
async fn legacy_pruned_reorg_requires_rebuild_before_delivering_its_cursor() -> eyre::Result<()> {
    for revision in [8, 9] {
        let cursor = zinder_client::ChainEventCursor::from_bytes([1]);
        let mut stream = chain_events_at_revision(
            WalletRevision::Reported(revision),
            EventStreamStart::AfterCursor(cursor),
            vec![reorg_event(2, 1, 4)?, reorg_event(3, 2, 3)?],
        )
        .await?;
        assert!(futures_util::poll!(std::pin::pin!(stream.next())).is_pending());
        assert!(matches!(
            stream.next().await,
            Some(Err(IndexerError::ChainEventCursorExpired {
                recovery: zinder_client::ChainEventCursorRecovery::EarliestRetained,
            }))
        ));
        assert!(stream.next().await.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn retained_reorgs_resume_and_a_later_legacy_recovery_ends_the_stream() -> eyre::Result<()> {
    let mut stream = chain_events_at_revision(
        WalletRevision::Reported(9),
        EventStreamStart::AfterCursor(zinder_client::ChainEventCursor::from_bytes([1])),
        vec![
            reorg_event(2, 1, 2)?,
            reorg_event(3, 2, 5)?,
            reorg_event(4, 3, 4)?,
        ],
    )
    .await?;
    assert_eq!(
        stream
            .next()
            .await
            .transpose()?
            .ok_or_else(|| eyre!("missing retained reorg"))?
            .event_sequence,
        2
    );
    assert!(matches!(
        stream.next().await,
        Some(Err(IndexerError::ChainEventCursorExpired { .. }))
    ));
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn reorg_revision_probe_is_lazy_and_failures_end_the_stream() -> eyre::Result<()> {
    let mut stream = chain_events_at_revision(
        WalletRevision::Unavailable,
        EventStreamStart::LiveTail,
        vec![
            reorg_event(2, 1, 2)?,
            reorg_event(3, 2, 5)?,
            reorg_event(4, 3, 4)?,
        ],
    )
    .await?;
    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(
        stream.next().await,
        Some(Err(IndexerError::ServiceUnavailable { .. }))
    ));
    assert!(stream.next().await.is_none());

    let mut modern = chain_events_at_revision(
        WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
        EventStreamStart::EarliestRetained,
        vec![reorg_event(2, 1, 4)?, reorg_event(3, 2, 3)?],
    )
    .await?;
    assert!(matches!(modern.next().await, Some(Ok(_))));
    assert!(matches!(
        modern.next().await,
        Some(Err(IndexerError::MalformedResponse {
            field: "chain_view.chain_epoch.chain_epoch_id",
            ..
        }))
    ));
    assert!(modern.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn legacy_locator_below_settlement_requires_rebuild_and_modern_streams_reject_it()
-> eyre::Result<()> {
    for revision in [8, 9, 10] {
        let mut stream = chain_events_at_revision(
            WalletRevision::Reported(revision),
            EventStreamStart::AfterCursor(zinder_client::ChainEventCursor::from_bytes([1])),
            vec![reorg_event_at(2, 1, 4, 3)?, reorg_event(3, 2, 3)?],
        )
        .await?;
        let error = stream
            .next()
            .await
            .ok_or_else(|| eyre!("missing cursor error"))?
            .err()
            .ok_or_else(|| eyre!("delivered an unsafe reorg"))?;
        if revision < 10 {
            assert!(matches!(
                error,
                IndexerError::ChainEventCursorExpired { .. }
            ));
        } else {
            assert!(matches!(
                error,
                IndexerError::MalformedResponse {
                    field: "chain_reorged.reverted.block_range.start",
                    ..
                }
            ));
        }
        assert!(stream.next().await.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn stalled_revision_probe_ends_before_delivering_the_reorg() -> eyre::Result<()> {
    let mut stream = chain_events_at_revision(
        WalletRevision::Stalled,
        EventStreamStart::LiveTail,
        vec![reorg_event(2, 1, 4)?, reorg_event(3, 2, 3)?],
    )
    .await?;
    let event = tokio::time::timeout(Duration::from_secs(15), stream.next()).await?;
    assert!(matches!(
        event,
        Some(Err(IndexerError::ServiceUnavailable { .. }))
    ));
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn a_wrong_network_legacy_reorg_preserves_the_network_error() -> eyre::Result<()> {
    let mut event = reorg_event(2, 1, 4)?;
    let epoch = event
        .chain_view
        .as_mut()
        .and_then(|view| view.chain_epoch.as_mut())
        .ok_or_else(|| eyre!("missing recovery epoch"))?;
    epoch.network_name =
        zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashTestnet).to_owned();
    let mut stream = chain_events_at_revision(
        WalletRevision::Reported(9),
        EventStreamStart::LiveTail,
        vec![event],
    )
    .await?;
    assert!(matches!(
        stream.next().await,
        Some(Err(IndexerError::NetworkMismatch { .. }))
    ));
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn remote_chain_event_stream_rejects_duplicate_sequence_from_the_wire() -> eyre::Result<()> {
    let chain_epoch = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .chain_epoch(zinder_client::ChainEpochId::new(1))
        .ok_or_else(|| eyre!("chain fixture must be non-empty"))?;
    let first = chain_event_message(chain_epoch, 1, vec![1]);
    let mut next_epoch = chain_epoch;
    next_epoch.id = zinder_client::ChainEpochId::new(2);
    let duplicate = chain_event_message(next_epoch, 1, vec![2]);
    let endpoint = spawn_malformed_chain_event_service(vec![first, duplicate]).await?;
    let client = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    let mut stream = client
        .chain_events(EventStreamStart::EarliestRetained)
        .await?;

    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(
        stream.next().await,
        Some(Err(zinder_client::IndexerError::MalformedResponse {
            field: "event_sequence",
            ..
        }))
    ));
    Ok(())
}

#[tokio::test]
async fn remote_chain_event_stream_rejects_a_nonadjacent_repeated_cursor_from_the_wire()
-> eyre::Result<()> {
    let chain_epoch = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .chain_epoch(zinder_client::ChainEpochId::new(1))
        .ok_or_else(|| eyre!("chain fixture must be non-empty"))?;
    let first = chain_event_message(chain_epoch, 1, vec![1]);
    let mut next_epoch = chain_epoch;
    next_epoch.id = zinder_client::ChainEpochId::new(2);
    let second = chain_event_message(next_epoch, 2, vec![2]);
    next_epoch.id = zinder_client::ChainEpochId::new(3);
    let repeated = chain_event_message(next_epoch, 3, vec![1]);

    let endpoint = spawn_malformed_chain_event_service(vec![first, second, repeated]).await?;
    let client = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    let mut stream = client
        .chain_events(EventStreamStart::EarliestRetained)
        .await?;

    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(
        stream.next().await,
        Some(Err(zinder_client::IndexerError::MalformedResponse {
            field: "cursor",
            ..
        }))
    ));
    Ok(())
}

#[tokio::test]
async fn remote_mempool_event_stream_accepts_increasing_sequences_from_the_wire() -> eyre::Result<()>
{
    let endpoint = spawn_malformed_mempool_event_service(vec![
        mempool_invalidated_message(1, vec![1]),
        mempool_invalidated_message(4, vec![2]),
    ])
    .await?;
    let mut stream = open_mempool_event_stream(endpoint).await?;

    assert!(matches!(stream.next().await, Some(Ok(event)) if event.event_sequence == 1));
    assert!(matches!(stream.next().await, Some(Ok(event)) if event.event_sequence == 4));
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn remote_mempool_event_stream_rejects_repeated_and_decreasing_sequences_from_the_wire()
-> eyre::Result<()> {
    for rejected_sequence in [2, 1] {
        let endpoint = spawn_malformed_mempool_event_service(vec![
            mempool_invalidated_message(2, vec![1]),
            mempool_invalidated_message(rejected_sequence, vec![2]),
        ])
        .await?;
        let mut stream = open_mempool_event_stream(endpoint).await?;

        assert!(matches!(stream.next().await, Some(Ok(_))));
        assert!(matches!(
            stream.next().await,
            Some(Err(IndexerError::MalformedResponse {
                field: "mempool_event_envelope.event_sequence",
                ..
            }))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn remote_mempool_event_stream_rejects_a_nonadjacent_repeated_cursor_from_the_wire()
-> eyre::Result<()> {
    let endpoint = spawn_malformed_mempool_event_service(vec![
        mempool_invalidated_message(1, vec![1]),
        mempool_invalidated_message(2, vec![2]),
        mempool_invalidated_message(3, vec![1]),
    ])
    .await?;
    let mut stream = open_mempool_event_stream(endpoint).await?;

    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(
        stream.next().await,
        Some(Err(IndexerError::MalformedResponse {
            field: "mempool_event_envelope.cursor",
            ..
        }))
    ));
    Ok(())
}

async fn open_mempool_event_stream(
    endpoint: String,
) -> eyre::Result<zinder_client::MempoolEventStream> {
    let client = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    Ok(client
        .mempool_events(EventStreamStart::EarliestRetained)
        .await?)
}

fn mempool_invalidated_message(
    event_sequence: u64,
    cursor: Vec<u8>,
) -> wallet::MempoolEventEnvelope {
    wallet::MempoolEventEnvelope {
        cursor,
        event_sequence,
        source_observed_unix_millis: 1_774_670_400_000,
        event: Some(wallet::mempool_event_envelope::Event::Invalidated(
            wallet::MempoolInvalidatedEvent {
                transaction_id: "11".repeat(32),
                reason: wallet::MempoolEvictionReason::Expired as i32,
            },
        )),
    }
}

fn chain_event_message(
    chain_epoch: zinder_client::ChainEpoch,
    event_sequence: u64,
    cursor: Vec<u8>,
) -> wallet::ChainEventEnvelope {
    wallet::ChainEventEnvelope {
        cursor,
        event_sequence,
        chain_view: Some(wallet::ChainView {
            chain_epoch: Some(zinder_proto::wire::chain_epoch_message(chain_epoch)),
            indexed_tip: None,
            upstream_tip: None,
            materialized_views: None,
        }),
        event: Some(wallet::chain_event_envelope::Event::ChainCommitted(
            wallet::ChainCommitted {
                committed: Some(wallet::ChainEpochCommitted {
                    chain_epoch: Some(zinder_proto::wire::chain_epoch_message(chain_epoch)),
                    start_height: 1,
                    end_height: 2,
                }),
            },
        )),
    }
}

/// Replays one stream and optionally advertises a wallet contract revision.
struct ScriptedWalletStream<Request, Event> {
    method_path: &'static str,
    chunks: Arc<Vec<Result<Event, Status>>>,
    revision: WalletRevision,
    request: PhantomData<fn() -> Request>,
}

impl<Request, Event> Clone for ScriptedWalletStream<Request, Event> {
    fn clone(&self) -> Self {
        Self {
            method_path: self.method_path,
            revision: self.revision,
            chunks: Arc::clone(&self.chunks),
            request: PhantomData,
        }
    }
}

impl<Request, Event> NamedService for ScriptedWalletStream<Request, Event> {
    const NAME: &'static str = "zinder.v1.wallet.WalletQuery";
}

struct ReplayWalletChunks<Event>(Arc<Vec<Result<Event, Status>>>);

impl<Req, Event> ServerStreamingService<Req> for ReplayWalletChunks<Event>
where
    Event: Clone + Send + Sync + 'static,
{
    type Response = Event;
    type ResponseStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<Self::Response, Status>> + Send>>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;

    fn call(&mut self, _request: tonic::Request<Req>) -> Self::Future {
        let chunks = Arc::clone(&self.0);
        Box::pin(async move {
            let stream = tokio_stream::iter(chunks.as_ref().clone());
            Ok(Response::new(Box::pin(stream) as Self::ResponseStream))
        })
    }
}

#[derive(Clone, Copy)]
enum WalletRevision {
    Reported(u32),
    WithCapabilities(u32, &'static [&'static str]),
    Unavailable,
    Stalled,
}

impl UnaryService<wallet::ServerInfoRequest> for WalletRevision {
    type Response = wallet::ServerInfoResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<wallet::ServerInfoRequest>) -> Self::Future {
        let reply = *self;
        Box::pin(async move {
            let (revision, capabilities) = match reply {
                Self::Reported(revision) => (revision, &[][..]),
                Self::WithCapabilities(revision, capabilities) => (revision, capabilities),
                Self::Unavailable => return Err(Status::unimplemented("no ServerInfo")),
                Self::Stalled => return std::future::pending().await,
            };
            Ok(Response::new(wallet::ServerInfoResponse {
                info: Some(wallet::WalletServerInfo {
                    common: Some(zinder_proto::v1::ops::ServerInfo {
                        network: zinder_core::wire::encode_zinder_native_chain_name(
                            Network::ZcashRegtest,
                        )
                        .to_owned(),
                        contract_revision: revision,
                        capabilities: capabilities
                            .iter()
                            .map(|&capability| capability.to_owned())
                            .collect(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            }))
        })
    }
}

impl<B, Req, Event> Service<http::Request<B>> for ScriptedWalletStream<Req, Event>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
    Req: tonic_prost::prost::Message + Default + Send + 'static,
    Event: tonic_prost::prost::Message + Clone + Send + Sync + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        if request.uri().path() == "/zinder.v1.wallet.WalletQuery/ServerInfo" {
            let revision = self.revision;
            return Box::pin(async move {
                Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(revision, request)
                    .await)
            });
        }
        if request.uri().path() != self.method_path {
            return Box::pin(async move {
                let mut response = http::Response::new(TonicBody::default());
                response.headers_mut().insert(
                    Status::GRPC_STATUS,
                    (tonic::Code::Unimplemented as i32).into(),
                );
                response.headers_mut().insert(
                    http::header::CONTENT_TYPE,
                    tonic::metadata::GRPC_CONTENT_TYPE,
                );
                Ok(response)
            });
        }

        let chunks = Arc::clone(&self.chunks);
        Box::pin(async move {
            let codec = tonic_prost::ProstCodec::<Event, Req>::default();
            let mut grpc = tonic::server::Grpc::new(codec);
            Ok(grpc
                .server_streaming(ReplayWalletChunks(chunks), request)
                .await)
        })
    }
}

async fn spawn_malformed_event_service<Request, Event>(
    method_path: &'static str,
    events: Vec<Event>,
    revision: WalletRevision,
) -> eyre::Result<String>
where
    Request: tonic_prost::prost::Message + Default + Send + 'static,
    Event: tonic_prost::prost::Message + Clone + Send + Sync + 'static,
{
    spawn_scripted_wallet_stream::<Request, _>(
        method_path,
        events.into_iter().map(Ok).collect(),
        revision,
    )
    .await
}

async fn spawn_scripted_wallet_stream<Request, Event>(
    method_path: &'static str,
    chunks: Vec<Result<Event, Status>>,
    revision: WalletRevision,
) -> eyre::Result<String>
where
    Request: tonic_prost::prost::Message + Default + Send + 'static,
    Event: tonic_prost::prost::Message + Clone + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = TcpListenerStream::new(listener);
    let service = ScriptedWalletStream::<Request, Event> {
        method_path,
        revision,
        chunks: Arc::new(chunks),
        request: PhantomData,
    };
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await;
    });
    Ok(format!("http://{addr}"))
}

pub(super) fn spawn_transport_wallet_query(
    listener: TcpListener,
    tls: Option<tonic::transport::ServerTlsConfig>,
    interceptor: impl tonic::service::Interceptor + Clone + Send + Sync + 'static,
) -> eyre::Result<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>> {
    let service = ScriptedWalletStream::<wallet::ChainEventsRequest, wallet::ChainEventEnvelope> {
        method_path: "/zinder.v1.wallet.WalletQuery/ChainEvents",
        revision: WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
        chunks: Arc::new(Vec::new()),
        request: PhantomData,
    };
    let mut server = Server::builder();
    if let Some(tls) = tls {
        server = server.tls_config(tls)?;
    }
    let service = tonic::service::interceptor::InterceptedService::new(service, interceptor);
    Ok(tokio::spawn(
        server
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    ))
}

async fn spawn_malformed_chain_event_service(
    events: Vec<wallet::ChainEventEnvelope>,
) -> eyre::Result<String> {
    spawn_malformed_event_service::<wallet::ChainEventsRequest, _>(
        "/zinder.v1.wallet.WalletQuery/ChainEvents",
        events,
        WalletRevision::Unavailable,
    )
    .await
}

async fn spawn_malformed_mempool_event_service(
    events: Vec<wallet::MempoolEventEnvelope>,
) -> eyre::Result<String> {
    spawn_malformed_event_service::<wallet::MempoolEventsRequest, _>(
        "/zinder.v1.wallet.WalletQuery/MempoolEvents",
        events,
        WalletRevision::Unavailable,
    )
    .await
}

async fn spawn_gated_wallet_query<QueryApi>(
    grpc_adapter: WalletQueryGrpcAdapter<QueryApi>,
    readiness: zinder_runtime::Readiness,
) -> eyre::Result<String>
where
    QueryApi: WalletQueryApi,
    WalletQueryGrpcAdapter<QueryApi>: zinder_proto::v1::wallet::wallet_query_server::WalletQuery,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = TcpListenerStream::new(listener);
    let gated = tonic::service::interceptor::InterceptedService::new(
        grpc_adapter.into_server(),
        zinder_runtime::TrafficReadinessInterceptor::new(readiness),
    );
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_service(gated)
            .serve_with_incoming(incoming)
            .await;
    });

    Ok(format!("http://{addr}"))
}

/// Serves the native adapter on an ephemeral loopback port.
pub(super) async fn spawn_wallet_query<QueryApi>(
    grpc_adapter: WalletQueryGrpcAdapter<QueryApi>,
) -> eyre::Result<String>
where
    QueryApi: WalletQueryApi,
    WalletQueryGrpcAdapter<QueryApi>: zinder_proto::v1::wallet::wallet_query_server::WalletQuery,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = TcpListenerStream::new(listener);
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_service(grpc_adapter.into_server())
            .serve_with_incoming(incoming)
            .await;
    });

    Ok(format!("http://{addr}"))
}

#[tokio::test]
async fn stalled_capability_probe_bounds_standard_fee_call() -> eyre::Result<()> {
    let endpoint =
        spawn_malformed_event_service::<wallet::ChainEventsRequest, wallet::ChainEventEnvelope>(
            "/zinder.v1.wallet.WalletQuery/ChainEvents",
            Vec::new(),
            WalletRevision::Stalled,
        )
        .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;

    let fee = tokio::time::timeout(Duration::from_secs(15), index.standard_fee()).await?;
    assert!(matches!(
        fee,
        Err(IndexerError::ServiceUnavailable { reason }) if reason == "wallet capability lookup timed out"
    ));
    Ok(())
}

#[tokio::test]
async fn wallet_scan_extensions_require_exact_capabilities_on_older_endpoints() -> eyre::Result<()>
{
    let endpoint =
        spawn_malformed_event_service::<wallet::ChainEventsRequest, wallet::ChainEventEnvelope>(
            "/zinder.v1.wallet.WalletQuery/ChainEvents",
            Vec::new(),
            WalletRevision::Reported(15),
        )
        .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    let descending =
        zinder_client::CompactRangeQuery::new(BlockHeight::new(2), BlockHeight::new(1));
    let address = TransparentAddressScriptHash::from_bytes([0x51; 32]);
    let failures = [
        (
            index.scan_compact_blocks(descending.clone()).await.err(),
            Capability::CompactBlockScan,
        ),
        (
            index.scan_compact_nullifiers(descending).await.err(),
            Capability::CompactNullifierRange,
        ),
        (
            index
                .transparent_address_balances(&[address], None)
                .await
                .err(),
            Capability::TransparentAddressBalances,
        ),
        (
            index
                .transparent_addresses_unspent_outputs(&[address], BlockHeight::new(1), None)
                .await
                .err(),
            Capability::TransparentAddressesUnspentOutputs,
        ),
        (index.standard_fee().await.err(), Capability::StandardFee),
    ];
    for (failure, capability) in failures {
        assert!(
            matches!(failure, Some(IndexerError::FailedPrecondition { reason })
            if reason.ends_with(capability.as_str()))
        );
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum UnspentStreamFailure {
    MissingHeader,
    DuplicateHeader,
    ItemBeforeHeader,
    ForeignAddress,
    BeforeFloor,
    AboveTip,
    Transport,
    EpochPin,
}

impl UnspentStreamFailure {
    fn script(
        self,
        epoch: zinder_client::ChainEpoch,
        address: TransparentAddressScriptHash,
    ) -> Vec<Result<wallet::TransparentUnspentOutputsChunk, Status>> {
        use wallet::transparent_unspent_outputs_chunk::Body;

        let header = wallet::TransparentUnspentOutputsChunk {
            body: Some(Body::Header(zinder_store::chain_view_message(epoch))),
        };
        let output = |address: TransparentAddressScriptHash, height| {
            wallet::TransparentUnspentOutputsChunk {
                body: Some(Body::Item(wallet::TransparentUnspentOutput {
                    address_script_hash: address.as_bytes().to_vec(),
                    value_zat: 1000,
                    block_height: height,
                    block_hash: zinder_core::wire::encode_rpc_block_hash_hex(
                        epoch.visible_tip_hash,
                    ),
                    outpoint: Some(wallet::OutPoint {
                        transaction_id: zinder_core::wire::encode_rpc_transaction_id_hex(
                            TransactionId::from_bytes([0x33; 32]),
                        ),
                        output_index: 0,
                    }),
                    script_pub_key: vec![0x51],
                })),
            }
        };
        let good_output = || Ok(output(address, 2));
        match self {
            Self::MissingHeader => Vec::new(),
            Self::DuplicateHeader => vec![Ok(header.clone()), Ok(header), good_output()],
            Self::ItemBeforeHeader => vec![good_output(), Ok(header), good_output()],
            Self::ForeignAddress => vec![
                Ok(header),
                Ok(output(
                    TransparentAddressScriptHash::from_bytes([0x99; 32]),
                    2,
                )),
                good_output(),
            ],
            Self::BeforeFloor => vec![Ok(header), Ok(output(address, 1)), good_output()],
            Self::AboveTip => vec![Ok(header), Ok(output(address, 3)), good_output()],
            Self::Transport => vec![
                Ok(header),
                good_output(),
                Err(Status::unavailable("stream interrupted")),
            ],
            Self::EpochPin => vec![
                Ok(header),
                good_output(),
                Err(zinder_proto::status_for_reason(
                    zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
                    "epoch retired",
                )),
            ],
        }
    }

    fn matches_error(self, error: &IndexerError) -> bool {
        match self {
            Self::MissingHeader => matches!(
                error,
                IndexerError::MalformedResponse {
                    field: "transparent_unspent_outputs.header",
                    ..
                }
            ),
            Self::DuplicateHeader => matches!(
                error,
                IndexerError::MalformedResponse {
                    field: "stream.header",
                    ..
                }
            ),
            Self::ItemBeforeHeader => matches!(
                error,
                IndexerError::MalformedResponse {
                    field: "stream.item",
                    ..
                }
            ),
            Self::ForeignAddress | Self::BeforeFloor | Self::AboveTip => matches!(
                error,
                IndexerError::MalformedResponse {
                    field: "transparent_unspent_output",
                    ..
                }
            ),
            Self::Transport => matches!(error, IndexerError::ServiceUnavailable { .. }),
            Self::EpochPin => matches!(error, IndexerError::ChainEpochPinUnavailable),
        }
    }
}

#[tokio::test]
async fn public_unspent_streams_emit_each_failure_once() -> eyre::Result<()> {
    let epoch = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .chain_epoch(zinder_client::ChainEpochId::new(7))
        .ok_or_else(|| eyre!("missing fixture epoch"))?;
    let address = TransparentAddressScriptHash::from_bytes([0x51; 32]);
    for batch in [false, true] {
        for failure in [
            UnspentStreamFailure::MissingHeader,
            UnspentStreamFailure::DuplicateHeader,
            UnspentStreamFailure::ItemBeforeHeader,
            UnspentStreamFailure::ForeignAddress,
            UnspentStreamFailure::BeforeFloor,
            UnspentStreamFailure::AboveTip,
            UnspentStreamFailure::Transport,
            UnspentStreamFailure::EpochPin,
        ] {
            let mut stream = open_scripted_unspent_stream(batch, failure, epoch, address).await?;
            if matches!(
                failure,
                UnspentStreamFailure::Transport | UnspentStreamFailure::EpochPin
            ) {
                let output = stream
                    .next()
                    .await
                    .ok_or_else(|| eyre!("missing valid output"))??;
                assert_eq!(output.chain_epoch, epoch);
                assert_eq!(output.output.address_script_hash, address);
                assert_eq!(output.output.block_height, BlockHeight::new(2));
            }
            let error = stream
                .next()
                .await
                .ok_or_else(|| eyre!("missing terminal error for {failure:?}, batch={batch}"))?
                .err()
                .ok_or_else(|| eyre!("received output for {failure:?}, batch={batch}"))?;
            assert!(
                failure.matches_error(&error),
                "{failure:?}, batch={batch}: {error:?}"
            );
            assert!(stream.next().await.is_none());
            assert!(stream.next().await.is_none());
        }
    }
    Ok(())
}

async fn open_scripted_unspent_stream(
    batch: bool,
    failure: UnspentStreamFailure,
    epoch: zinder_client::ChainEpoch,
    address: TransparentAddressScriptHash,
) -> eyre::Result<zinder_client::TransparentAddressUnspentOutputsStream> {
    let revision = WalletRevision::WithCapabilities(
        zinder_proto::CONTRACT_REVISION,
        &[zinder_proto::capabilities::WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1],
    );
    let script = failure.script(epoch, address);
    let endpoint = if batch {
        spawn_scripted_wallet_stream::<wallet::TransparentAddressesUnspentOutputsRequest, _>(
            "/zinder.v1.wallet.WalletQuery/TransparentAddressesUnspentOutputs",
            script,
            revision,
        )
        .await?
    } else {
        spawn_scripted_wallet_stream::<wallet::TransparentAddressUnspentOutputsRequest, _>(
            "/zinder.v1.wallet.WalletQuery/TransparentAddressUnspentOutputs",
            script,
            revision,
        )
        .await?
    };
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: epoch.network,
    })?;
    let start_height = BlockHeight::new(2);
    let at_epoch_id = Some(epoch.id);
    Ok(if batch {
        index
            .transparent_addresses_unspent_outputs(&[address], start_height, at_epoch_id)
            .await?
    } else {
        index
            .transparent_address_unspent_outputs(
                zinder_client::TransparentAddressUnspentOutputsQuery {
                    address_script_hash: address,
                    start_height,
                    at_epoch_id,
                },
            )
            .await?
    })
}
