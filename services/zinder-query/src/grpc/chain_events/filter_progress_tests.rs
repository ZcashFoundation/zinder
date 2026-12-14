//! The native filtered subscription advances across quiet blocks and preserves resume cursors.

use std::{sync::Arc, time::Duration};

use eyre::eyre;
use tokio_stream::StreamExt as _;
use tonic::Request;
use zinder_core::{
    BlockHeight, BlockId, Network, TransactionId, TransparentOutPoint, TransparentUnspentOutput,
};
use zinder_proto::v1::{
    chain::{self, chain_index_server::ChainIndex as _},
    wallet::{self, wallet_index_server::WalletIndex as _},
};
use zinder_proto::wire::CHAIN_EVENT_FAMILY_HEADER;
use zinder_store::{
    DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS, EventStreamStartPosition, StreamCursorTokenV1,
    event_stream_start_message,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixture,
    TransparentTestKey, sample_regtest_upgrade_activations,
};

use crate::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};

fn pair(writer: &mut CanonicalWriterFixture) -> eyre::Result<Arc<WalletServingReadPair>> {
    let (canonical, wallet) = writer.serving_store_fixture()?.take_readers()?;
    Ok(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?))
}

fn request(start: &EventStreamStartPosition) -> Request<chain::ChainEventsRequest> {
    Request::new(chain::ChainEventsRequest {
        start: Some(event_stream_start_message(start)),
        family: chain::ChainEventStreamFamily::Visible as i32,
    })
}

fn filtered_request(
    start: &EventStreamStartPosition,
    address: String,
) -> Request<wallet::TransparentAddressChainEventsRequest> {
    Request::new(wallet::TransparentAddressChainEventsRequest {
        start: Some(event_stream_start_message(start)),
        family: chain::ChainEventStreamFamily::Visible as i32,
        addresses: vec![wallet::AddressLookup {
            selector: Some(wallet::address_lookup::Selector::Address(address)),
        }],
    })
}

fn credited_chain(key: &TransparentTestKey, first_match: u32) -> eyre::Result<ChainFixture> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(first_match + 1);
    let script = key.address_script_bytes();
    for tag in [0, 1] {
        let block = chain
            .block_at(BlockHeight::new(first_match + u32::from(tag)))
            .ok_or_else(|| eyre!("missing credit block"))?;
        let credit = TransparentUnspentOutput::new(
            script.clone(),
            TransparentOutPoint::new(TransactionId::from_bytes([tag + 1; 32]), 0),
            10,
            block.height,
            block.hash,
        );
        chain = chain.with_address_output_index(credit);
    }
    Ok(chain)
}

#[tokio::test]
async fn filtered_subscription_crosses_a_quiet_page_and_resumes_its_delivered_cursor()
-> eyre::Result<()> {
    let first_match = DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS.get() + 3;
    let network = Network::ZcashRegtest;
    let key = TransparentTestKey::from_seed(&[42; 32])?;
    let chain = credited_chain(&key, first_match)?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let slot = WalletServingPairSlot::new(pair(&mut writer)?);
    let control = IngestControlFixture::spawn(network).await?;
    let ingest = AdmittedIngestControl::connect(control.endpoint(), None, network).await?;
    let adapter = NativeIndexGrpcAdapter::new(
        WalletServingQuery::from_admitted_native_serving_pair(slot.clone(), ingest),
        WalletEndpointMetadata::default(),
    );
    let tail = EventStreamStartPosition::LiveTail;
    let mut filtered = adapter
        .transparent_address_chain_events(filtered_request(&tail, key.address_base58()))
        .await?
        .into_inner();
    let mut unfiltered = adapter.chain_events(request(&tail)).await?.into_inner();

    writer.append_settled_blocks(&chain)?;
    slot.publish_for_test(pair(&mut writer)?);
    let matched = tokio::time::timeout(Duration::from_secs(5), filtered.next())
        .await?
        .ok_or_else(|| eyre!("filtered stream ended before the credit"))??;
    assert_eq!(matched.event_sequence, u64::from(first_match));
    let resume = EventStreamStartPosition::AfterCursor(StreamCursorTokenV1::from_bytes(
        matched.cursor.clone(),
    ));
    drop(filtered);
    let mut resumed = adapter
        .transparent_address_chain_events(filtered_request(&resume, key.address_base58()))
        .await?
        .into_inner();
    let next_match = tokio::time::timeout(Duration::from_secs(5), resumed.next())
        .await?
        .ok_or_else(|| eyre!("resumed stream ended before the second credit"))??;
    assert_eq!(next_match.event_sequence, matched.event_sequence + 1);
    for sequence in 2..=next_match.event_sequence {
        let raw = unfiltered
            .next()
            .await
            .ok_or_else(|| eyre!("missing unfiltered event"))??;
        assert_eq!(raw.event_sequence, sequence);
        if sequence == matched.event_sequence {
            assert_eq!(raw, matched);
        } else if sequence == next_match.event_sequence {
            assert_eq!(raw, next_match);
        }
    }
    Ok(())
}

#[tokio::test]
async fn newly_settled_blocks_are_streamed_with_visible_tip_ahead() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(2))
            .with_settled_tip(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let slot = WalletServingPairSlot::new(pair(&mut writer)?);
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let ingest =
        AdmittedIngestControl::connect(control.endpoint(), None, Network::ZcashRegtest).await?;
    let adapter = NativeIndexGrpcAdapter::new(
        WalletServingQuery::from_admitted_native_serving_pair(slot.clone(), ingest),
        WalletEndpointMetadata::default(),
    );

    let response = adapter
        .chain_events(Request::new(chain::ChainEventsRequest {
            start: Some(event_stream_start_message(
                &EventStreamStartPosition::LiveTail,
            )),
            family: chain::ChainEventStreamFamily::Settled as i32,
        }))
        .await?;
    assert_eq!(
        response
            .metadata()
            .get(CHAIN_EVENT_FAMILY_HEADER)
            .and_then(|value| value.to_str().ok()),
        Some("settled")
    );
    let mut events = response.into_inner();

    // The start cursor is resolved before the writer transition and pair publication.
    let newly_settled = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre!("fixture omitted the newly settled block"))?;
    writer.append_live_block_with_settled_tip(
        &chain,
        BlockId::new(newly_settled.height, newly_settled.hash),
    )?;
    slot.publish_for_test(pair(&mut writer)?);

    let event = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await?
        .ok_or_else(|| eyre!("settled stream closed before the new settlement"))??;
    let committed = match event.event {
        Some(chain::chain_event_envelope::Event::ChainCommitted(committed)) => committed,
        other => return Err(eyre!("expected ChainCommitted event, got {other:?}")),
    };
    let committed = committed
        .committed
        .ok_or_else(|| eyre!("settled commit omitted its payload"))?;
    assert_eq!((committed.start_height, committed.end_height), (2, 2));
    let chain_epoch = committed
        .chain_epoch
        .ok_or_else(|| eyre!("settled commit omitted its chain epoch"))?;
    assert_eq!(chain_epoch.settled_tip.map(|tip| tip.height), Some(2));
    assert_eq!(chain_epoch.visible_tip.map(|tip| tip.height), Some(3));
    assert_ne!(event.cursor, [] as [u8; 0]);

    Ok(())
}
