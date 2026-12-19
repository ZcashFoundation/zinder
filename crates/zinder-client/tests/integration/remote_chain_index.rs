#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

mod compact_block_ranges;
mod confirm_current;
mod coverage_advertisement;
mod data_coverage;
mod preflight;
mod range_admission;
mod range_rewind;
mod resume_point;
mod snapshot_settlement_ceiling;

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
    ChainFreshnessState, ChainIndex, ConsensusBranchId, EventStreamStart, IndexerError,
    MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, Network, NetworkUpgradeActivation, OwnedChainSnapshot,
    RemoteChainIndex, RemoteClientOptions, RemoteOpenOptions, RetryPolicy, TransactionId,
    TransparentAddressTxIdsQuery, TransparentInputKind, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentUnspentOutput,
};
use zinder_core::TransparentSpendFact;
use zinder_proto::v1::{chain, wallet};
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletQueryApi, WalletServingPairSlot, WalletServingQuery,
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
    let grpc_adapter = NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default());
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
    let grpc_adapter = NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default())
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
    let endpoint = spawn_wallet_query(NativeIndexGrpcAdapter::new(
        wallet_query,
        WalletEndpointMetadata::default(),
    ))
    .await?;
    let chain_index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;

    let schedule = chain_index.network_upgrade_schedule().await?;
    let activations = chain_index.network_upgrade_activations().await?;
    let erased: &dyn ChainIndex = &chain_index;
    let erased_activations = erased.network_upgrade_activations().await?;

    assert_eq!(schedule.activations, expected);
    assert_eq!(
        schedule.chain_epoch,
        chain_index.current_epoch().await?,
        "one call returns the table with the epoch it was read from"
    );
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
    let lock_hash = TransparentLockHash::of_script_pub_key(&[0x51]);
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let indexed_blocks = chain_fixture.blocks().to_vec();
    let chain_fixture =
        indexed_blocks
            .iter()
            .enumerate()
            .fold(chain_fixture, |chain, (tx_index, block)| {
                chain.with_address_output_index(TransparentUnspentOutput::new(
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
    let endpoint = spawn_wallet_query(NativeIndexGrpcAdapter::new(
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
        .transparent_address_unspent_outputs(lock_hash, BlockHeight::new(0))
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
            lock_hash,
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: Some(NonZeroU32::new(2).ok_or_else(|| eyre!("two is non-zero"))?),
            from_cursor: None,
            at_epoch: None,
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
            lock_hash,
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: Some(NonZeroU32::new(2).ok_or_else(|| eyre!("two is non-zero"))?),
            from_cursor: Some(cursor),
            at_epoch: None,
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
            lock_hash: TransparentLockHash::from_bytes([0x52; 32]),
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: None,
            from_cursor: None,
            at_epoch: None,
        })
        .await?;
    assert!(empty_page.next().await.is_none());

    let mut expired_page = chain_index
        .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
            lock_hash,
            start_height: BlockHeight::new(0),
            end_height: BlockHeight::new(3),
            max_entries: None,
            from_cursor: None,
            at_epoch: Some(foreign_pin(snapshot.chain_epoch())),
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
    let lock_hash = TransparentLockHash::of_script_pub_key(&[0x61]);
    let creator = TransactionId::from_bytes([0x62; 32]);
    let spender = TransactionId::from_bytes([0x63; 32]);
    let unspent = TransparentOutPoint::new(creator, 0);
    let spent = TransparentOutPoint::new(creator, 1);
    let chain_fixture = [unspent, spent]
        .into_iter()
        .fold(chain_fixture, |chain, outpoint| {
            chain.with_address_output_index(TransparentUnspentOutput::new(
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
            lock_hash,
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
    let endpoint = spawn_wallet_query(NativeIndexGrpcAdapter::new(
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
        input_kind: TransparentInputKind::Script,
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

    let refused = chain_index
        .transparent_outpoint_spend_status(&[unspent], Some(foreign_pin(snapshot.chain_epoch())))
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
) -> eyre::Result<chain::ChainEventEnvelope> {
    reorg_event_at(event_sequence, previous, current, 4)
}

fn reorg_event_at(
    event_sequence: u64,
    previous: u64,
    current: u64,
    fork_start: u32,
) -> eyre::Result<chain::ChainEventEnvelope> {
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
    message.event = Some(chain::chain_event_envelope::Event::ChainReorged(
        chain::ChainReorged {
            reverted: Some(chain::ChainRangeReverted {
                chain_epoch: Some(zinder_proto::wire::chain_epoch_message(reverted)),
                start_height: fork_start,
                end_height: 5,
            }),
            committed: Some(chain::ChainEpochCommitted {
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
    events: Vec<chain::ChainEventEnvelope>,
) -> eyre::Result<zinder_client::ChainEventStream> {
    let endpoint = spawn_malformed_event_service::<chain::ChainEventsRequest, _>(
        "/zinder.v1.chain.ChainIndex/ChainEvents",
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

/// A contract revision below the client's floor, which no server reports.
const UNSUPPORTED_CONTRACT_REVISION: u32 = zinder_client::MIN_SUPPORTED_CONTRACT_REVISION - 1;

#[tokio::test]
async fn chain_events_rejects_unsupported_or_missing_server_info_before_opening_stream()
-> eyre::Result<()> {
    let cursor = zinder_client::ChainEventCursor::from_bytes([1]);
    let stream_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let endpoint = spawn_counting_chain_event_service(
        vec![reorg_event(2, 1, 4)?],
        WalletRevision::Reported(UNSUPPORTED_CONTRACT_REVISION),
        Arc::clone(&stream_calls),
    )
    .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    assert!(matches!(
        index
            .chain_events(EventStreamStart::AfterCursor(cursor.clone()))
            .await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    assert_eq!(stream_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    let stream_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let endpoint = spawn_counting_chain_event_service(
        vec![reorg_event(2, 1, 4)?],
        WalletRevision::Unavailable,
        Arc::clone(&stream_calls),
    )
    .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    assert!(matches!(
        index
            .chain_events(EventStreamStart::AfterCursor(cursor))
            .await,
        Err(IndexerError::ServiceUnavailable { .. })
    ));
    assert_eq!(stream_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn reorg_stream_rejects_non_increasing_epoch() -> eyre::Result<()> {
    let mut stream = chain_events_at_revision(
        WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
        EventStreamStart::EarliestRetained,
        vec![reorg_event(2, 1, 4)?, reorg_event(3, 2, 3)?],
    )
    .await?;
    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert!(matches!(
        stream.next().await,
        Some(Err(IndexerError::MalformedResponse {
            field: "chain_view.chain_epoch.chain_epoch_id",
            ..
        }))
    ));
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn reorg_locator_below_settlement_is_rejected_as_malformed() -> eyre::Result<()> {
    let mut stream = chain_events_at_revision(
        WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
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
    assert!(matches!(
        error,
        IndexerError::MalformedResponse {
            field: "chain_reorged.reverted.block_range.start",
            ..
        }
    ));
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn a_wrong_network_reorg_preserves_the_network_error() -> eyre::Result<()> {
    let mut event = reorg_event(2, 1, 4)?;
    let epoch = event
        .chain_view
        .as_mut()
        .and_then(|view| view.chain_epoch.as_mut())
        .ok_or_else(|| eyre!("missing recovery epoch"))?;
    epoch.network_name =
        zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashTestnet).to_owned();
    let mut stream = chain_events_at_revision(
        WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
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
) -> chain::MempoolEventEnvelope {
    chain::MempoolEventEnvelope {
        cursor,
        event_sequence,
        source_observed_unix_millis: 1_774_670_400_000,
        event: Some(chain::mempool_event_envelope::Event::Invalidated(
            chain::MempoolInvalidatedEvent {
                transaction_id: "11".repeat(32),
                reason: chain::MempoolEvictionReason::Expired as i32,
            },
        )),
    }
}

fn chain_event_message(
    chain_epoch: zinder_client::ChainEpoch,
    event_sequence: u64,
    cursor: Vec<u8>,
) -> chain::ChainEventEnvelope {
    chain::ChainEventEnvelope {
        cursor,
        event_sequence,
        chain_view: Some(chain::ChainView {
            coverage: None,
            chain_epoch: Some(zinder_proto::wire::chain_epoch_message(chain_epoch)),
            materialized_tip: None,
            upstream_tip: None,
            materialized_views: None,
            freshness: None,
        }),
        event: Some(chain::chain_event_envelope::Event::ChainCommitted(
            chain::ChainCommitted {
                committed: Some(chain::ChainEpochCommitted {
                    chain_epoch: Some(zinder_proto::wire::chain_epoch_message(chain_epoch)),
                    start_height: 1,
                    end_height: 2,
                }),
            },
        )),
    }
}

/// Replays one stream and optionally advertises a native contract revision.
struct ScriptedWalletStream<Request, Event> {
    method_path: &'static str,
    chunks: Arc<Vec<Result<Event, Status>>>,
    revision: WalletRevision,
    stream_calls: Option<Arc<std::sync::atomic::AtomicU64>>,
    request: PhantomData<fn() -> Request>,
}

impl<Request, Event> Clone for ScriptedWalletStream<Request, Event> {
    fn clone(&self) -> Self {
        Self {
            method_path: self.method_path,
            revision: self.revision,
            chunks: Arc::clone(&self.chunks),
            stream_calls: self.stream_calls.as_ref().map(Arc::clone),
            request: PhantomData,
        }
    }
}

impl<Request, Event> NamedService for ScriptedWalletStream<Request, Event> {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

/// The scripted stream routed under `WalletIndex`, so a scripted wallet method
/// answers beside the `ChainIndex` `ServerInfo` the client reads first.
struct ScriptedWalletIndex<Request, Event>(ScriptedWalletStream<Request, Event>);

impl<Request, Event> Clone for ScriptedWalletIndex<Request, Event> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<Request, Event> NamedService for ScriptedWalletIndex<Request, Event> {
    const NAME: &'static str = "zinder.v1.wallet.WalletIndex";
}

impl<B, Req, Event> Service<http::Request<B>> for ScriptedWalletIndex<Req, Event>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
    Req: tonic_prost::prost::Message + Default + Send + 'static,
    Event: tonic_prost::prost::Message + Clone + Send + Sync + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::<http::Request<B>>::poll_ready(&mut self.0, cx)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        self.0.call(request)
    }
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

impl UnaryService<chain::ServerInfoRequest> for WalletRevision {
    type Response = chain::ServerInfoResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<chain::ServerInfoRequest>) -> Self::Future {
        let reply = *self;
        Box::pin(async move {
            let (revision, capabilities) = match reply {
                Self::Reported(revision) => (revision, &[][..]),
                Self::WithCapabilities(revision, capabilities) => (revision, capabilities),
                Self::Unavailable => return Err(Status::unimplemented("no ServerInfo")),
                Self::Stalled => return std::future::pending().await,
            };
            Ok(Response::new(chain::ServerInfoResponse {
                info: Some(chain::IndexServerInfo {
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
        if request.uri().path() == "/zinder.v1.chain.ChainIndex/ServerInfo" {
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

        if let Some(counter) = &self.stream_calls {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
    spawn_scripted_wallet_stream_with_counter::<Request, Event>(method_path, chunks, revision, None)
        .await
}

async fn spawn_counting_chain_event_service(
    events: Vec<chain::ChainEventEnvelope>,
    revision: WalletRevision,
    stream_calls: Arc<std::sync::atomic::AtomicU64>,
) -> eyre::Result<String> {
    spawn_scripted_wallet_stream_with_counter::<chain::ChainEventsRequest, _>(
        "/zinder.v1.chain.ChainIndex/ChainEvents",
        events.into_iter().map(Ok).collect(),
        revision,
        Some(stream_calls),
    )
    .await
}

async fn spawn_scripted_wallet_stream_with_counter<Request, Event>(
    method_path: &'static str,
    chunks: Vec<Result<Event, Status>>,
    revision: WalletRevision,
    stream_calls: Option<Arc<std::sync::atomic::AtomicU64>>,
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
        stream_calls,
        request: PhantomData,
    };
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_service(ScriptedWalletIndex(service.clone()))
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
    let service = ScriptedWalletStream::<chain::ChainEventsRequest, chain::ChainEventEnvelope> {
        method_path: "/zinder.v1.chain.ChainIndex/ChainEvents",
        revision: WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
        chunks: Arc::new(Vec::new()),
        stream_calls: None,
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
    events: Vec<chain::ChainEventEnvelope>,
) -> eyre::Result<String> {
    spawn_malformed_event_service::<chain::ChainEventsRequest, _>(
        "/zinder.v1.chain.ChainIndex/ChainEvents",
        events,
        WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
    )
    .await
}

async fn spawn_malformed_mempool_event_service(
    events: Vec<chain::MempoolEventEnvelope>,
) -> eyre::Result<String> {
    spawn_malformed_event_service::<chain::MempoolEventsRequest, _>(
        "/zinder.v1.chain.ChainIndex/MempoolEvents",
        events,
        WalletRevision::Unavailable,
    )
    .await
}

/// Both native services a [`NativeIndexGrpcAdapter`] serves.
pub(super) trait NativeIndex:
    chain::chain_index_server::ChainIndex + wallet::wallet_index_server::WalletIndex
{
}

impl<Adapter> NativeIndex for Adapter where
    Adapter: chain::chain_index_server::ChainIndex + wallet::wallet_index_server::WalletIndex
{
}

async fn spawn_gated_wallet_query<QueryApi>(
    grpc_adapter: NativeIndexGrpcAdapter<QueryApi>,
    readiness: zinder_runtime::Readiness,
) -> eyre::Result<String>
where
    QueryApi: WalletQueryApi,
    NativeIndexGrpcAdapter<QueryApi>: NativeIndex,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = TcpListenerStream::new(listener);
    let servers = grpc_adapter.into_servers();
    let gate = zinder_runtime::TrafficReadinessInterceptor::new(readiness);
    let chain = tonic::service::interceptor::InterceptedService::new(servers.chain, gate.clone());
    let wallet = tonic::service::interceptor::InterceptedService::new(servers.wallet, gate);
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_service(chain)
            .add_service(wallet)
            .serve_with_incoming(incoming)
            .await;
    });

    Ok(format!("http://{addr}"))
}

/// Serves the native adapter on an ephemeral loopback port.
pub(super) async fn spawn_wallet_query<QueryApi>(
    grpc_adapter: NativeIndexGrpcAdapter<QueryApi>,
) -> eyre::Result<String>
where
    QueryApi: WalletQueryApi,
    NativeIndexGrpcAdapter<QueryApi>: NativeIndex,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = TcpListenerStream::new(listener);
    tokio::spawn(async move {
        let _server_result = Server::builder()
            .add_routes(grpc_adapter.into_routes())
            .serve_with_incoming(incoming)
            .await;
    });

    Ok(format!("http://{addr}"))
}

#[tokio::test]
async fn stalled_capability_probe_bounds_standard_fee_call() -> eyre::Result<()> {
    let endpoint =
        spawn_malformed_event_service::<chain::ChainEventsRequest, chain::ChainEventEnvelope>(
            "/zinder.v1.chain.ChainIndex/ChainEvents",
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
async fn wallet_scan_extensions_require_exact_capabilities() -> eyre::Result<()> {
    let endpoint =
        spawn_malformed_event_service::<chain::ChainEventsRequest, chain::ChainEventEnvelope>(
            "/zinder.v1.chain.ChainIndex/ChainEvents",
            Vec::new(),
            WalletRevision::Reported(zinder_proto::CONTRACT_REVISION),
        )
        .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    let descending =
        zinder_client::CompactRangeQuery::new(BlockHeight::new(2), BlockHeight::new(1));
    let wide = zinder_client::CompactRangeQuery::new(
        BlockHeight::new(1),
        BlockHeight::new(zinder_proto::BOUNDED_RANGE_MAX_BLOCKS.get() + 1),
    );
    let address = TransparentLockHash::from_bytes([0x51; 32]);
    let failures = [
        (
            index.scan_compact_blocks(descending.clone()).await.err(),
            Capability::CompactBlockRange,
        ),
        (
            index.scan_compact_blocks(wide).await.err(),
            Capability::WideCompactBlockRange,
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
        (
            index
                .transaction_status(TransactionId::from_bytes([0x11; 32]), None)
                .await
                .err(),
            Capability::TransactionStatus,
        ),
    ];
    for (failure, capability) in failures {
        assert!(
            matches!(failure, Some(IndexerError::FailedPrecondition { reason })
            if reason.ends_with(capability.as_str()))
        );
    }
    Ok(())
}

#[derive(Clone)]
struct CountingServerInfo {
    calls: Arc<std::sync::atomic::AtomicU64>,
    advertise_schedule: Arc<std::sync::atomic::AtomicBool>,
    serves_chain_view: Arc<std::sync::atomic::AtomicBool>,
    advertise_standard_fee: Arc<std::sync::atomic::AtomicBool>,
    fail_next_standard_fee_unavailable: Arc<std::sync::atomic::AtomicBool>,
    fail_next_activations_unavailable: Arc<std::sync::atomic::AtomicBool>,
    /// `NetworkUpgradeActivations` requests that asked for the chain view.
    view_requests: Arc<std::sync::atomic::AtomicU64>,
    /// `NetworkUpgradeActivations` requests for the table alone.
    table_only_requests: Arc<std::sync::atomic::AtomicU64>,
}

impl CountingServerInfo {
    /// A server that advertises and answers the schedule.
    fn new() -> Self {
        Self {
            calls: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            advertise_schedule: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            serves_chain_view: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            advertise_standard_fee: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fail_next_standard_fee_unavailable: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fail_next_activations_unavailable: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            view_requests: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            table_only_requests: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// A server that serves the activations without the schedule: it neither
    /// advertises the schedule nor sends a chain view.
    fn without_schedule() -> Self {
        let server = Self::new();
        server.serve_schedule(false);
        server
    }

    /// Switches the server between advertising and answering the schedule
    /// and serving the activations alone.
    fn serve_schedule(&self, serves: bool) {
        self.advertise_schedule
            .store(serves, std::sync::atomic::Ordering::SeqCst);
        self.serves_chain_view
            .store(serves, std::sync::atomic::Ordering::SeqCst);
    }
}

impl NamedService for CountingServerInfo {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

impl UnaryService<chain::ServerInfoRequest> for CountingServerInfo {
    type Response = chain::ServerInfoResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<chain::ServerInfoRequest>) -> Self::Future {
        let call_number = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let contract_revision = zinder_proto::CONTRACT_REVISION;
        let mut capabilities =
            vec![zinder_proto::capabilities::CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1.to_owned()];
        if self
            .advertise_schedule
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            capabilities.push(
                zinder_proto::capabilities::CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1.to_owned(),
            );
        }
        if self
            .advertise_standard_fee
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            capabilities.push(zinder_proto::capabilities::CHAIN_READ_STANDARD_FEE_V1.to_owned());
        }
        Box::pin(async move {
            Ok(Response::new(chain::ServerInfoResponse {
                info: Some(chain::IndexServerInfo {
                    common: Some(zinder_proto::v1::ops::ServerInfo {
                        network: zinder_core::wire::encode_zinder_native_chain_name(
                            Network::ZcashRegtest,
                        )
                        .to_owned(),
                        contract_revision,
                        capabilities,
                        ..Default::default()
                    }),
                    node: Some(chain::NodeCapabilitiesDescriptor {
                        version: Some(format!("zebra-call-{call_number}")),
                        capabilities: Vec::new(),
                    }),
                    ..Default::default()
                }),
            }))
        })
    }
}

/// Answers the schedule with its chain view when the request asks for it,
/// and without it otherwise.
#[derive(Clone)]
struct StubActivationsRpc {
    with_chain_view: bool,
    fail_unavailable: bool,
    view_requests: Arc<std::sync::atomic::AtomicU64>,
    table_only_requests: Arc<std::sync::atomic::AtomicU64>,
}

impl UnaryService<chain::NetworkUpgradeActivationsRequest> for StubActivationsRpc {
    type Response = chain::NetworkUpgradeActivationsResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(
        &mut self,
        request: tonic::Request<chain::NetworkUpgradeActivationsRequest>,
    ) -> Self::Future {
        let include_chain_view = request.into_inner().include_chain_view;
        let counter = if include_chain_view {
            &self.view_requests
        } else {
            &self.table_only_requests
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let with_chain_view = self.with_chain_view && include_chain_view;
        let fail_unavailable = self.fail_unavailable;
        Box::pin(async move {
            if fail_unavailable {
                return Err(Status::unavailable("simulated backend restart"));
            }
            let tip = || chain::BlockTip {
                height: 1,
                hash: "11".repeat(32),
            };
            Ok(Response::new(chain::NetworkUpgradeActivationsResponse {
                chain_view: with_chain_view.then(|| chain::ChainView {
                    chain_epoch: Some(chain::ChainEpoch {
                        chain_epoch_id: 1,
                        network_name: zinder_core::wire::encode_zinder_native_chain_name(
                            Network::ZcashRegtest,
                        )
                        .to_owned(),
                        artifact_schema_version: 1,
                        created_at_millis: 1_774_670_400_000,
                        visible_tip: Some(tip()),
                        settled_tip: Some(tip()),
                        ..Default::default()
                    }),
                    // The tip a server holds while its writer is parked.
                    freshness: Some(chain::ChainFreshness {
                        state: chain::ChainFreshnessState::Parked as i32,
                        observed_at_unix_millis: Some(1_774_670_400_000),
                        age_millis: Some(1_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                activations: vec![chain::NetworkUpgradeActivation {
                    consensus_branch_id: 0x5ba8_1b19,
                    name: "Overwinter".to_owned(),
                    activation_height: 1,
                }],
            }))
        })
    }
}

#[derive(Clone, Copy)]
struct StubStandardFeeRpc {
    fail_unavailable: bool,
}

impl UnaryService<chain::StandardFeeRequest> for StubStandardFeeRpc {
    type Response = chain::StandardFeeResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<chain::StandardFeeRequest>) -> Self::Future {
        let fail_unavailable = self.fail_unavailable;
        Box::pin(async move {
            if fail_unavailable {
                return Err(Status::unavailable("simulated backend restart"));
            }
            Ok(Response::new(chain::StandardFeeResponse {
                fee_zat: 1_000,
                estimator_version: 0,
            }))
        })
    }
}

impl<B> Service<http::Request<B>> for CountingServerInfo
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let handler = self.clone();
        match request.uri().path() {
            "/zinder.v1.chain.ChainIndex/ServerInfo" => Box::pin(async move {
                Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(handler, request)
                    .await)
            }),
            "/zinder.v1.chain.ChainIndex/NetworkUpgradeActivations" => {
                let activations = StubActivationsRpc {
                    with_chain_view: self
                        .serves_chain_view
                        .load(std::sync::atomic::Ordering::SeqCst),
                    fail_unavailable: self
                        .fail_next_activations_unavailable
                        .swap(false, std::sync::atomic::Ordering::SeqCst),
                    view_requests: Arc::clone(&self.view_requests),
                    table_only_requests: Arc::clone(&self.table_only_requests),
                };
                Box::pin(async move {
                    Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(activations, request)
                        .await)
                })
            }
            "/zinder.v1.chain.ChainIndex/StandardFee" => {
                let fail_unavailable = self
                    .fail_next_standard_fee_unavailable
                    .swap(false, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(StubStandardFeeRpc { fail_unavailable }, request)
                        .await)
                })
            }
            _ => Box::pin(async move {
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
            }),
        }
    }
}

/// A server without the schedule capability serves the activations alone.
///
/// It sends no chain view and does not advertise the schedule, so the client
/// refuses the schedule as a precondition rather than a malformed answer.
#[tokio::test]
async fn a_server_without_the_schedule_capability_serves_activations_alone() -> eyre::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(CountingServerInfo::without_schedule())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;

    let activations = index.network_upgrade_activations().await?;
    let schedule = index.network_upgrade_schedule().await;

    assert_eq!(activations.activations().len(), 1);
    assert!(
        matches!(
            &schedule,
            Err(IndexerError::FailedPrecondition { reason })
                if reason.contains(zinder_proto::capabilities::CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1)
        ),
        "{schedule:?}"
    );
    Ok(())
}

/// A handle whose cached descriptor predates the schedule capability probes
/// the server again when it upgrades, instead of refusing the schedule for
/// the rest of its life.
#[tokio::test]
async fn a_cached_descriptor_without_the_schedule_refreshes_when_the_server_upgrades()
-> eyre::Result<()> {
    let service = CountingServerInfo::without_schedule();
    let calls = Arc::clone(&service.calls);
    let upgrade = service.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;

    // The activations read caches a descriptor without the schedule.
    let _ = index.network_upgrade_activations().await?;
    let cached_calls = calls.load(std::sync::atomic::Ordering::SeqCst);

    upgrade.serve_schedule(true);
    let schedule = index.network_upgrade_schedule().await?;

    assert_eq!(schedule.activations.activations().len(), 1);
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        cached_calls + 1
    );
    Ok(())
}

/// The table read asks for the table alone, so the server keeps no serving
/// pair for it; only the schedule asks for the chain view.
#[tokio::test]
async fn only_the_schedule_asks_for_the_chain_view() -> eyre::Result<()> {
    let service = CountingServerInfo::new();
    let view_requests = Arc::clone(&service.view_requests);
    let table_only_requests = Arc::clone(&service.table_only_requests);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;

    let _ = index.network_upgrade_activations().await?;
    assert_eq!(
        (
            table_only_requests.load(std::sync::atomic::Ordering::SeqCst),
            view_requests.load(std::sync::atomic::Ordering::SeqCst),
        ),
        (1, 0)
    );
    let _ = index.network_upgrade_schedule().await?;
    assert_eq!(
        (
            table_only_requests.load(std::sync::atomic::Ordering::SeqCst),
            view_requests.load(std::sync::atomic::Ordering::SeqCst),
        ),
        (1, 1)
    );
    Ok(())
}

/// The typed schedule keeps the freshness its chain view carried, so a caller
/// can tell a held tip from a current one.
#[tokio::test]
async fn a_held_schedule_keeps_its_freshness() -> eyre::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(CountingServerInfo::new())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;

    let schedule = index.network_upgrade_schedule().await?;

    assert_eq!(schedule.freshness.state, ChainFreshnessState::Parked);
    assert_eq!(schedule.freshness.age, Some(Duration::from_secs(1)));
    assert_eq!(schedule.chain_epoch.visible_tip_height, BlockHeight::new(1));
    Ok(())
}

/// A retried schedule read that reconnects to a server without the schedule
/// fails as a precondition, not as a malformed answer.
#[tokio::test]
async fn a_schedule_retry_onto_a_server_without_it_is_a_precondition_failure() -> eyre::Result<()> {
    let service = CountingServerInfo::new();
    let downgrade = service.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let index = RemoteChainIndex::connect_with_options(
        RemoteOpenOptions {
            endpoint: format!("http://{addr}"),
            network: Network::ZcashRegtest,
        },
        RemoteClientOptions::default().with_read_retries(),
    )?;
    let _ = index.network_upgrade_schedule().await?;

    // The admitted channel fails, and the replacement does not serve the schedule.
    downgrade
        .fail_next_activations_unavailable
        .store(true, std::sync::atomic::Ordering::SeqCst);
    downgrade.serve_schedule(false);
    let schedule = index.network_upgrade_schedule().await;

    assert!(
        matches!(
            &schedule,
            Err(IndexerError::FailedPrecondition { reason })
                if reason.contains(zinder_proto::capabilities::CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1)
        ),
        "{schedule:?}"
    );
    Ok(())
}

/// A server that advertises the schedule but omits the chain view sends a
/// malformed answer.
#[tokio::test]
async fn a_schedule_without_its_chain_view_from_an_advertising_server_is_malformed()
-> eyre::Result<()> {
    let service = CountingServerInfo::new();
    service
        .serves_chain_view
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;

    let schedule = index.network_upgrade_schedule().await;

    assert!(
        matches!(
            &schedule,
            Err(IndexerError::MalformedResponse {
                field: "chain_view",
                ..
            })
        ),
        "{schedule:?}"
    );
    Ok(())
}

#[tokio::test]
async fn capability_checks_cache_server_info_while_explicit_server_info_stays_live()
-> eyre::Result<()> {
    let service = CountingServerInfo::new();
    let calls = Arc::clone(&service.calls);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;
    let clone = index.clone();

    // Multiple advertised capability checks across clones share one ServerInfo RPC.
    let activations_one = index.network_upgrade_activations().await?;
    let activations_two = clone.network_upgrade_activations().await?;
    assert_eq!(activations_one, activations_two);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Explicit ChainIndex::server_info always issues a live RPC and
    // updates the cached descriptor.
    let live_one = index.server_info().await?;
    let live_two = index.server_info().await?;
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(
        live_one
            .node
            .as_ref()
            .and_then(|node| node.version.as_deref()),
        Some("zebra-call-2")
    );
    assert_eq!(
        live_two
            .node
            .as_ref()
            .and_then(|node| node.version.as_deref()),
        Some("zebra-call-3")
    );

    // Calling server_info first populates the cache for positive capability checks.
    let fresh = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;
    let seeded = fresh.server_info().await?;
    assert_eq!(
        seeded
            .node
            .as_ref()
            .and_then(|node| node.version.as_deref()),
        Some("zebra-call-4")
    );
    let fresh_activations = fresh.network_upgrade_activations().await?;
    assert_eq!(fresh_activations, activations_one);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
    Ok(())
}

#[tokio::test]
async fn capability_cache_refreshes_across_absent_to_present_and_channel_replacement()
-> eyre::Result<()> {
    let service = CountingServerInfo::new();
    let calls = Arc::clone(&service.calls);
    let advertise_standard_fee = Arc::clone(&service.advertise_standard_fee);
    let fail_next_standard_fee_unavailable =
        Arc::clone(&service.fail_next_standard_fee_unavailable);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;
    let clone = index.clone();

    // Initially StandardFee is absent.
    assert!(matches!(
        index.standard_fee().await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    let calls_before_upgrade = calls.load(std::sync::atomic::Ordering::SeqCst);

    // Backend enables StandardFee without dropping the connection; the same
    // handle (and its clone) discovers it immediately and caches it thereafter.
    advertise_standard_fee.store(true, std::sync::atomic::Ordering::SeqCst);
    let discovered_fee = clone.standard_fee().await?;
    assert_eq!(discovered_fee.fee_zat(), 1_000);
    let calls_after_upgrade = calls.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(calls_after_upgrade, calls_before_upgrade + 1);
    assert_eq!(index.standard_fee().await?.fee_zat(), 1_000);
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        calls_after_upgrade
    );

    // A transport-level Unavailable without zinder.dev ErrorInfo rebuilds the
    // channel and invalidates cached ServerInfo so the replacement peer is probed.
    advertise_standard_fee.store(false, std::sync::atomic::Ordering::SeqCst);
    fail_next_standard_fee_unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        index.standard_fee().await,
        Err(IndexerError::ServiceUnavailable { .. })
    ));
    let calls_before_reprobe = calls.load(std::sync::atomic::Ordering::SeqCst);
    let _ = index.network_upgrade_activations().await?;
    let calls_after_reprobe = calls.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(calls_after_reprobe, calls_before_reprobe + 1);
    assert!(matches!(
        clone.standard_fee().await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    Ok(())
}

#[derive(Clone)]
struct MutableRevisionWalletService {
    contract_revision: Arc<std::sync::atomic::AtomicU32>,
    server_info_unavailable: Arc<std::sync::atomic::AtomicBool>,
    advertise_standard_fee: Arc<std::sync::atomic::AtomicBool>,
    stream_calls: Arc<std::sync::atomic::AtomicU64>,
    stream_events: Arc<Vec<Result<chain::ChainEventEnvelope, Status>>>,
}

impl MutableRevisionWalletService {
    fn new(stream_events: Vec<chain::ChainEventEnvelope>) -> Self {
        Self {
            contract_revision: Arc::new(std::sync::atomic::AtomicU32::new(
                zinder_proto::CONTRACT_REVISION,
            )),
            server_info_unavailable: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            advertise_standard_fee: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_calls: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            stream_events: Arc::new(stream_events.into_iter().map(Ok).collect()),
        }
    }
}

impl NamedService for MutableRevisionWalletService {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

impl UnaryService<chain::ServerInfoRequest> for MutableRevisionWalletService {
    type Response = chain::ServerInfoResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<chain::ServerInfoRequest>) -> Self::Future {
        if self
            .server_info_unavailable
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async { Err(Status::unimplemented("no ServerInfo")) });
        }
        let revision = self
            .contract_revision
            .load(std::sync::atomic::Ordering::SeqCst);
        let capabilities = if self
            .advertise_standard_fee
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            vec![zinder_proto::capabilities::CHAIN_READ_STANDARD_FEE_V1.to_owned()]
        } else {
            Vec::new()
        };
        Box::pin(async move {
            Ok(Response::new(chain::ServerInfoResponse {
                info: Some(chain::IndexServerInfo {
                    common: Some(zinder_proto::v1::ops::ServerInfo {
                        network: zinder_core::wire::encode_zinder_native_chain_name(
                            Network::ZcashRegtest,
                        )
                        .to_owned(),
                        contract_revision: revision,
                        capabilities,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            }))
        })
    }
}

impl<B> Service<http::Request<B>> for MutableRevisionWalletService
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let handler = self.clone();
        match request.uri().path() {
            "/zinder.v1.chain.ChainIndex/ServerInfo" => Box::pin(async move {
                Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(handler, request)
                    .await)
            }),
            "/zinder.v1.chain.ChainIndex/ChainEvents" => {
                self.stream_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let chunks = Arc::clone(&self.stream_events);
                Box::pin(async move {
                    let codec = tonic_prost::ProstCodec::<
                        chain::ChainEventEnvelope,
                        chain::ChainEventsRequest,
                    >::default();
                    let mut grpc = tonic::server::Grpc::new(codec);
                    Ok(grpc
                        .server_streaming(ReplayWalletChunks(chunks), request)
                        .await)
                })
            }
            _ => Box::pin(async move {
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
            }),
        }
    }
}

#[tokio::test]
async fn rejected_live_server_info_invalidates_cached_chain_event_admission() -> eyre::Result<()> {
    let service = MutableRevisionWalletService::new(vec![reorg_event(2, 1, 4)?]);
    let contract_revision = Arc::clone(&service.contract_revision);
    let server_info_unavailable = Arc::clone(&service.server_info_unavailable);
    let stream_calls = Arc::clone(&service.stream_calls);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let _server = Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: format!("http://{addr}"),
        network: Network::ZcashRegtest,
    })?;

    // A supported revision followed by a live unsupported one: chain_events must fail closed without opening the stream.
    let seeded = index.server_info().await?;
    assert_eq!(seeded.contract_revision, zinder_proto::CONTRACT_REVISION);
    contract_revision.store(
        UNSUPPORTED_CONTRACT_REVISION,
        std::sync::atomic::Ordering::SeqCst,
    );
    assert!(matches!(
        index.server_info().await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    assert!(matches!(
        index.chain_events(EventStreamStart::EarliestRetained).await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    assert_eq!(stream_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Live refresh triggered by an unadvertised capability also invalidates prior admission.
    contract_revision.store(
        zinder_proto::CONTRACT_REVISION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let _ = index.server_info().await?;
    contract_revision.store(
        UNSUPPORTED_CONTRACT_REVISION,
        std::sync::atomic::Ordering::SeqCst,
    );
    assert!(matches!(
        index.standard_fee().await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    assert!(matches!(
        index.chain_events(EventStreamStart::EarliestRetained).await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    assert_eq!(stream_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Live RPC failure (Unimplemented) also clears cached admission.
    contract_revision.store(
        zinder_proto::CONTRACT_REVISION,
        std::sync::atomic::Ordering::SeqCst,
    );
    let _ = index.server_info().await?;
    server_info_unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        index.server_info().await,
        Err(IndexerError::ServiceUnavailable { .. })
    ));
    assert!(matches!(
        index.chain_events(EventStreamStart::EarliestRetained).await,
        Err(IndexerError::ServiceUnavailable { .. })
    ));
    assert_eq!(stream_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Recovery to a supported revision admits and opens ChainEvents once.
    server_info_unavailable.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut stream = index
        .chain_events(EventStreamStart::EarliestRetained)
        .await?;
    assert!(matches!(stream.next().await, Some(Ok(_))));
    assert_eq!(stream_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    server.abort();
    Ok(())
}

#[derive(Clone)]
struct ReplacementHoldPeer {
    revision: u32,
    hold_first_server_info: Arc<std::sync::atomic::AtomicBool>,
    server_info_arrived: Arc<tokio::sync::watch::Sender<bool>>,
    release_server_info: tokio::sync::watch::Receiver<bool>,
    server_info_calls: Arc<std::sync::atomic::AtomicU64>,
    chain_events_calls: Arc<std::sync::atomic::AtomicU64>,
    fail_visible_tip_poisoned: bool,
}

impl ReplacementHoldPeer {
    fn unheld(
        revision: u32,
    ) -> (
        Self,
        Arc<std::sync::atomic::AtomicU64>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let server_info_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let chain_events_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (arrived_tx, _) = tokio::sync::watch::channel(false);
        let (_release_tx, release_rx) = tokio::sync::watch::channel(true);
        (
            Self {
                revision,
                hold_first_server_info: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                server_info_arrived: Arc::new(arrived_tx),
                release_server_info: release_rx,
                server_info_calls: Arc::clone(&server_info_calls),
                chain_events_calls: Arc::clone(&chain_events_calls),
                fail_visible_tip_poisoned: false,
            },
            server_info_calls,
            chain_events_calls,
        )
    }

    fn held_poison_peer(
        revision: u32,
    ) -> (
        Self,
        tokio::sync::watch::Receiver<bool>,
        tokio::sync::watch::Sender<bool>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let chain_events_calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (arrived_tx, arrived_rx) = tokio::sync::watch::channel(false);
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        (
            Self {
                revision,
                hold_first_server_info: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                server_info_arrived: Arc::new(arrived_tx),
                release_server_info: release_rx,
                server_info_calls: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                chain_events_calls: Arc::clone(&chain_events_calls),
                fail_visible_tip_poisoned: true,
            },
            arrived_rx,
            release_tx,
            chain_events_calls,
        )
    }
}

impl NamedService for ReplacementHoldPeer {
    const NAME: &'static str = "zinder.v1.chain.ChainIndex";
}

impl UnaryService<chain::ServerInfoRequest> for ReplacementHoldPeer {
    type Response = chain::ServerInfoResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<chain::ServerInfoRequest>) -> Self::Future {
        self.server_info_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let should_hold = self
            .hold_first_server_info
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        let revision = self.revision;
        let arrived = Arc::clone(&self.server_info_arrived);
        let mut release = self.release_server_info.clone();
        Box::pin(async move {
            if should_hold {
                let _ = arrived.send(true);
                let _ = release.wait_for(|released| *released).await;
            }
            Ok(Response::new(chain::ServerInfoResponse {
                info: Some(chain::IndexServerInfo {
                    common: Some(zinder_proto::v1::ops::ServerInfo {
                        network: zinder_core::wire::encode_zinder_native_chain_name(
                            Network::ZcashRegtest,
                        )
                        .to_owned(),
                        contract_revision: revision,
                        capabilities: Vec::new(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            }))
        })
    }
}

impl UnaryService<chain::VisibleTipBlockRequest> for ReplacementHoldPeer {
    type Response = chain::BlockIdResponse;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, _: tonic::Request<chain::VisibleTipBlockRequest>) -> Self::Future {
        let fail_poisoned = self.fail_visible_tip_poisoned;
        Box::pin(async move {
            if fail_poisoned {
                return Err(Status::unavailable("simulated peer transport poison"));
            }
            Err(Status::unimplemented("not configured"))
        })
    }
}

impl<B> Service<http::Request<B>> for ReplacementHoldPeer
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let handler = self.clone();
        match request.uri().path() {
            "/zinder.v1.chain.ChainIndex/ServerInfo" => Box::pin(async move {
                let codec = tonic_prost::ProstCodec::<
                    chain::ServerInfoResponse,
                    chain::ServerInfoRequest,
                >::default();
                Ok(tonic::server::Grpc::new(codec)
                    .unary(handler, request)
                    .await)
            }),
            "/zinder.v1.chain.ChainIndex/VisibleTipBlock" => Box::pin(async move {
                let codec = tonic_prost::ProstCodec::<
                    chain::BlockIdResponse,
                    chain::VisibleTipBlockRequest,
                >::default();
                Ok(tonic::server::Grpc::new(codec)
                    .unary(handler, request)
                    .await)
            }),
            "/zinder.v1.chain.ChainIndex/ChainEvents" => {
                self.chain_events_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let chunks: Arc<Vec<Result<chain::ChainEventEnvelope, Status>>> =
                    Arc::new(Vec::new());
                Box::pin(async move {
                    let codec = tonic_prost::ProstCodec::<
                        chain::ChainEventEnvelope,
                        chain::ChainEventsRequest,
                    >::default();
                    let mut grpc = tonic::server::Grpc::new(codec);
                    Ok(grpc
                        .server_streaming(ReplayWalletChunks(chunks), request)
                        .await)
                })
            }
            _ => Box::pin(async move {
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
            }),
        }
    }
}

async fn spawn_per_connection_replacement_server(
    peer_one: ReplacementHoldPeer,
    peer_two: ReplacementHoldPeer,
) -> eyre::Result<(String, tokio::sync::watch::Sender<bool>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let mut connection_index = 0_usize;
        let mut accept_shutdown = shutdown_rx.clone();
        loop {
            let accepted = tokio::select! {
                biased;
                _ = accept_shutdown.wait_for(|stop| *stop) => break,
                res = listener.accept() => res,
            };
            let Ok((stream, _)) = accepted else {
                break;
            };
            let peer = if connection_index == 0 {
                peer_one.clone()
            } else {
                peer_two.clone()
            };
            connection_index += 1;
            let mut conn_shutdown = shutdown_rx.clone();
            let incoming = futures_util::StreamExt::chain(
                tokio_stream::once(Ok::<_, std::io::Error>(stream)),
                tokio_stream::pending(),
            );
            tokio::spawn(async move {
                let _server = Server::builder()
                    .add_service(peer)
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = conn_shutdown.wait_for(|stop| *stop).await;
                    })
                    .await;
            });
        }
    });
    Ok((format!("http://{addr}"), shutdown_tx))
}

async fn setup_replacement_test_client(
    hold_first_server_info: bool,
) -> eyre::Result<(
    RemoteChainIndex,
    tokio::sync::watch::Receiver<bool>,
    tokio::sync::watch::Sender<bool>,
    Arc<std::sync::atomic::AtomicU64>,
    Arc<std::sync::atomic::AtomicU64>,
    Arc<std::sync::atomic::AtomicU64>,
    tokio::sync::watch::Sender<bool>,
)> {
    let (peer_one, arrived_rx, release_tx, peer1_stream_calls) =
        ReplacementHoldPeer::held_poison_peer(zinder_proto::CONTRACT_REVISION);
    peer_one
        .hold_first_server_info
        .store(hold_first_server_info, std::sync::atomic::Ordering::SeqCst);
    let (peer_two, peer2_info_calls, peer2_stream_calls) =
        ReplacementHoldPeer::unheld(UNSUPPORTED_CONTRACT_REVISION);
    let (endpoint, shutdown) = spawn_per_connection_replacement_server(peer_one, peer_two).await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    Ok((
        index,
        arrived_rx,
        release_tx,
        peer1_stream_calls,
        peer2_info_calls,
        peer2_stream_calls,
        shutdown,
    ))
}

#[tokio::test]
async fn channel_replacement_holds_old_metadata_without_admitting_unsupported_replacement()
-> eyre::Result<()> {
    // Subcase A: An in-flight explicit server_info() response on Peer 1 (supported revision)
    // held across channel replacement to Peer 2 (unsupported revision) cannot populate the
    // replacement cache or admit ChainEvents on Peer 2.
    {
        let (index, mut arrived_rx, release_tx, peer1_streams, peer2_infos, peer2_streams, stop) =
            setup_replacement_test_client(true).await?;
        let clone = index.clone();
        let held_probe = tokio::spawn({
            let clone = clone.clone();
            async move { clone.server_info().await }
        });
        tokio::time::timeout(Duration::from_secs(5), arrived_rx.wait_for(|ready| *ready)).await??;
        assert!(matches!(
            index.current_epoch().await,
            Err(IndexerError::ServiceUnavailable { .. })
        ));
        let _ = release_tx.send(true);
        let held_info = tokio::time::timeout(Duration::from_secs(5), held_probe).await???;
        assert_eq!(held_info.contract_revision, zinder_proto::CONTRACT_REVISION);
        for handle in [&index, &clone] {
            assert!(matches!(
                handle
                    .chain_events(EventStreamStart::EarliestRetained)
                    .await,
                Err(IndexerError::FailedPrecondition { .. })
            ));
        }
        assert_eq!(peer1_streams.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(peer2_infos.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        assert_eq!(peer2_streams.load(std::sync::atomic::Ordering::SeqCst), 0);
        let _ = stop.send(true);
    }

    // Subcase B: An in-flight chain_events() preflight whose Peer 1 (supported revision)
    // response finishes after a concurrent clone rebuilds onto Peer 2 (unsupported revision)
    // must re-probe Peer 2 and open zero streams on either peer.
    {
        let (index, mut arrived_rx, release_tx, peer1_streams, peer2_infos, peer2_streams, stop) =
            setup_replacement_test_client(true).await?;
        let clone = index.clone();
        let inflight_events =
            tokio::spawn(
                async move { index.chain_events(EventStreamStart::EarliestRetained).await },
            );
        tokio::time::timeout(Duration::from_secs(5), arrived_rx.wait_for(|ready| *ready)).await??;
        assert!(matches!(
            clone.current_epoch().await,
            Err(IndexerError::ServiceUnavailable { .. })
        ));
        let _ = release_tx.send(true);
        let inflight_result =
            tokio::time::timeout(Duration::from_secs(5), inflight_events).await??;
        assert!(matches!(
            inflight_result,
            Err(IndexerError::FailedPrecondition { .. })
        ));
        assert_eq!(peer1_streams.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(peer2_infos.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        assert_eq!(peer2_streams.load(std::sync::atomic::Ordering::SeqCst), 0);
        let _ = stop.send(true);
    }

    // Subcase C: A warm-cached supported revision on Peer 1 is cleared when current_epoch()
    // rebuilds onto Peer 2 (unsupported revision), so subsequent chain_events() fails closed
    // without opening a stream on Peer 2.
    {
        let (index, _, _, peer1_streams, peer2_infos, peer2_streams, stop) =
            setup_replacement_test_client(false).await?;
        let clone = index.clone();
        let warm_info = index.server_info().await?;
        assert_eq!(warm_info.contract_revision, zinder_proto::CONTRACT_REVISION);
        assert!(matches!(
            clone.current_epoch().await,
            Err(IndexerError::ServiceUnavailable { .. })
        ));
        assert!(matches!(
            index.chain_events(EventStreamStart::EarliestRetained).await,
            Err(IndexerError::FailedPrecondition { .. })
        ));
        assert_eq!(peer1_streams.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(peer2_infos.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        assert_eq!(peer2_streams.load(std::sync::atomic::Ordering::SeqCst), 0);
        let _ = stop.send(true);
    }
    Ok(())
}

fn script_lock(
    script_pub_key: Vec<u8>,
) -> (
    TransparentLockHash,
    wallet::transparent_unspent_output::Lock,
) {
    (
        TransparentLockHash::of_script_pub_key(&script_pub_key),
        wallet::transparent_unspent_output::Lock::ScriptPubKey(script_pub_key),
    )
}

fn scripted_unspent_output(
    epoch: zinder_client::ChainEpoch,
    (lock_hash, lock): (
        TransparentLockHash,
        wallet::transparent_unspent_output::Lock,
    ),
    height: u32,
    tx_index_in_block: Option<u32>,
) -> wallet::TransparentUnspentOutputsChunk {
    wallet::TransparentUnspentOutputsChunk {
        body: Some(wallet::transparent_unspent_outputs_chunk::Body::Item(
            wallet::TransparentUnspentOutput {
                lock_hash: lock_hash.as_bytes().to_vec(),
                value_zat: 1000,
                block_height: height,
                block_hash: zinder_core::wire::encode_rpc_block_hash_hex(epoch.visible_tip_hash),
                outpoint: Some(chain::OutPoint {
                    transaction_id: zinder_core::wire::encode_rpc_transaction_id_hex(
                        TransactionId::from_bytes([0x33; 32]),
                    ),
                    output_index: 0,
                }),
                lock: Some(lock),
                tx_index_in_block,
            },
        )),
    }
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
        script_pub_key: &[u8],
    ) -> Vec<Result<wallet::TransparentUnspentOutputsChunk, Status>> {
        use wallet::transparent_unspent_outputs_chunk::Body;

        let header = wallet::TransparentUnspentOutputsChunk {
            body: Some(Body::Header(zinder_store::chain_view_message(epoch))),
        };
        let output = |script_pub_key: Vec<u8>, height| {
            scripted_unspent_output(epoch, script_lock(script_pub_key), height, None)
        };
        let good_output = || Ok(output(script_pub_key.to_vec(), 2));
        match self {
            Self::MissingHeader => Vec::new(),
            Self::DuplicateHeader => vec![Ok(header.clone()), Ok(header), good_output()],
            Self::ItemBeforeHeader => vec![good_output(), Ok(header), good_output()],
            Self::ForeignAddress => vec![Ok(header), Ok(output(vec![0x99], 2)), good_output()],
            Self::BeforeFloor => vec![
                Ok(header),
                Ok(output(script_pub_key.to_vec(), 1)),
                good_output(),
            ],
            Self::AboveTip => vec![
                Ok(header),
                Ok(output(script_pub_key.to_vec(), 3)),
                good_output(),
            ],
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
    // `UnspentStreamFailure::script` pays the valid outputs to script `0x51`.
    let address = TransparentLockHash::of_script_pub_key(&[0x51]);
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
            let script = failure.script(epoch, &[0x51]);
            let mut stream = open_scripted_unspent_stream(batch, script, epoch, address).await?;
            if matches!(
                failure,
                UnspentStreamFailure::Transport | UnspentStreamFailure::EpochPin
            ) {
                let output = stream
                    .next()
                    .await
                    .ok_or_else(|| eyre!("missing valid output"))??;
                assert_eq!(output.chain_epoch, epoch);
                assert_eq!(output.output.lock_hash(), address);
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

#[tokio::test]
async fn public_unspent_streams_carry_the_wire_tx_index_in_block() -> eyre::Result<()> {
    let epoch = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .chain_epoch(zinder_client::ChainEpochId::new(7))
        .ok_or_else(|| eyre!("missing fixture epoch"))?;
    let header = wallet::TransparentUnspentOutputsChunk {
        body: Some(wallet::transparent_unspent_outputs_chunk::Body::Header(
            zinder_store::chain_view_message(epoch),
        )),
    };
    let post_quantum_lock = (
        TransparentLockHash::of_post_quantum(0, 1, &[0x5c; 32]),
        wallet::transparent_unspent_output::Lock::PostQuantum(chain::PostQuantumLock {
            format: 0,
            scheme: 1,
            commitment: vec![0x5c; 32],
        }),
    );
    for lock in [script_lock(vec![0x51]), post_quantum_lock] {
        let address = lock.0;
        for batch in [false, true] {
            // `None` is an output without the field. It must stay `None`, not
            // become position 0, which would mark the output coinbase.
            for tx_index_in_block in [Some(0), Some(7), None] {
                let script = vec![
                    Ok(header.clone()),
                    Ok(scripted_unspent_output(
                        epoch,
                        lock.clone(),
                        2,
                        tx_index_in_block,
                    )),
                ];
                let mut stream =
                    open_scripted_unspent_stream(batch, script, epoch, address).await?;
                let output = stream
                    .next()
                    .await
                    .ok_or_else(|| eyre!("missing output for batch={batch}"))??;
                assert_eq!(output.output.lock_hash(), address, "batch={batch}");
                assert_eq!(
                    output.output.tx_index_in_block, tx_index_in_block,
                    "batch={batch}"
                );
                assert!(stream.next().await.is_none(), "batch={batch}");
            }
        }
    }
    Ok(())
}

/// A server that serves `ChainIndex` without `WalletIndex` advertises no
/// wallet capability, so every wallet read fails as a precondition the
/// caller must not retry, before any `WalletIndex` call.
#[tokio::test]
async fn wallet_reads_refuse_a_server_without_wallet_index() -> eyre::Result<()> {
    let endpoint =
        spawn_scripted_wallet_stream::<chain::ChainEventsRequest, chain::ChainEventEnvelope>(
            "/zinder.v1.chain.ChainIndex/ChainEvents",
            Vec::new(),
            WalletRevision::WithCapabilities(
                zinder_proto::CONTRACT_REVISION,
                &[
                    zinder_proto::capabilities::CHAIN_EVENTS_CHAIN_V1,
                    zinder_proto::capabilities::CHAIN_READ_VISIBLE_TIP_PIN_V1,
                ],
            ),
        )
        .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    let lock_hash = script_lock(vec![0x51]).0;
    let start_height = BlockHeight::new(1);
    let refusals = [
        index
            .transparent_address_balances(&[lock_hash], None)
            .await
            .err(),
        index
            .transparent_addresses_unspent_outputs(&[lock_hash], start_height, None)
            .await
            .err(),
        index
            .transparent_address_unspent_outputs(
                zinder_client::TransparentAddressUnspentOutputsQuery {
                    lock_hash,
                    start_height,
                    at_epoch: None,
                },
            )
            .await
            .err(),
        index
            .transparent_address_tx_ids_in_range(TransparentAddressTxIdsQuery {
                lock_hash,
                start_height,
                end_height: BlockHeight::new(3),
                max_entries: None,
                from_cursor: None,
                at_epoch: None,
            })
            .await
            .err(),
        index
            .transparent_outpoint_spend_status(
                &[TransparentOutPoint::new(
                    TransactionId::from_bytes([7; 32]),
                    0,
                )],
                None,
            )
            .await
            .err(),
        index
            .chain_events_with_filter(
                EventStreamStart::EarliestRetained,
                zinder_client::ChainEventStreamFamily::Visible,
                vec!["tmBsTi2xWTjUdEXnuTceL7fecEQKeWaPDJd".to_owned()],
            )
            .await
            .err(),
    ];
    for (method, refusal) in refusals.into_iter().enumerate() {
        assert!(
            matches!(refusal, Some(IndexerError::FailedPrecondition { .. })),
            "wallet read {method} returned {refusal:?}"
        );
    }
    Ok(())
}

async fn open_scripted_unspent_stream(
    batch: bool,
    script: Vec<Result<wallet::TransparentUnspentOutputsChunk, Status>>,
    epoch: zinder_client::ChainEpoch,
    address: TransparentLockHash,
) -> eyre::Result<zinder_client::TransparentAddressUnspentOutputsStream> {
    let revision = WalletRevision::WithCapabilities(
        zinder_proto::CONTRACT_REVISION,
        &[
            zinder_proto::capabilities::WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1,
            zinder_proto::capabilities::WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1,
            zinder_proto::capabilities::CHAIN_READ_VISIBLE_TIP_PIN_V1,
        ],
    );
    let endpoint = if batch {
        spawn_scripted_wallet_stream::<wallet::TransparentAddressesUnspentOutputsRequest, _>(
            "/zinder.v1.wallet.WalletIndex/TransparentAddressesUnspentOutputs",
            script,
            revision,
        )
        .await?
    } else {
        spawn_scripted_wallet_stream::<wallet::TransparentAddressUnspentOutputsRequest, _>(
            "/zinder.v1.wallet.WalletIndex/TransparentAddressUnspentOutputs",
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
    let at_epoch = Some(epoch.pin());
    Ok(if batch {
        index
            .transparent_addresses_unspent_outputs(&[address], start_height, at_epoch)
            .await?
    } else {
        index
            .transparent_address_unspent_outputs(
                zinder_client::TransparentAddressUnspentOutputsQuery {
                    lock_hash: address,
                    start_height,
                    at_epoch,
                },
            )
            .await?
    })
}

/// Pin of another chain at `chain_epoch`'s visible tip height.
fn foreign_pin(chain_epoch: zinder_client::ChainEpoch) -> zinder_client::ChainEpochPin {
    zinder_client::ChainEpochPin::new(
        chain_epoch.visible_tip_height,
        zinder_client::BlockHash::from_bytes([0xee; 32]),
    )
}
