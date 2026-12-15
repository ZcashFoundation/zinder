#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! Native unspent transparent outputs carry the block position of the
//! transaction that created them, so a wallet can tell a coinbase output
//! (position 0) from any other without fetching the transaction.

use std::collections::BTreeMap;

use eyre::{ensure, eyre};
use tokio_stream::StreamExt as _;
use tonic::Request;
use zinder_core::{
    BlockHeight, Network, TransactionId, TransparentLockHash, TransparentOutPoint,
    TransparentUnspentOutput, wire::encode_rpc_transaction_id_hex,
};
use zinder_proto::capabilities::WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1;
use zinder_proto::v1::wallet;
use zinder_proto::v1::wallet::wallet_index_server::WalletIndex as WalletIndexService;
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, WalletEndpointMetadata, WalletQueryApi,
    WalletServingQuery,
};
use zinder_testkit::{ChainFixture, FixtureTransactionRows};

use crate::common::native_serving_query_over;

const SCRIPT_PUB_KEY: &[u8] = &[0x76, 0xa9, 0x14, 0x87];
const OUTPUT_ZAT: u64 = 1_000;

/// Transactions that pay the address, each at a known block position.
struct PositionedChain {
    chain: ChainFixture,
    /// Coinbase of block 1, position 0, paying the address.
    coinbase: TransactionId,
    /// Block 1 transaction at position 2, paying the address.
    block_one_spend: TransactionId,
    /// Block 2 transaction at position 1, paying the address.
    block_two_spend: TransactionId,
}

fn positioned_chain() -> eyre::Result<PositionedChain> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let block_one = chain
        .block_at(BlockHeight::new(1))
        .cloned()
        .ok_or_else(|| eyre!("the fixture has no block 1"))?;
    let block_two = chain
        .block_at(BlockHeight::new(2))
        .cloned()
        .ok_or_else(|| eyre!("the fixture has no block 2"))?;
    let coinbase = TransactionId::from_bytes([0xc1; 32]);
    let unrelated = TransactionId::from_bytes([0x11; 32]);
    let block_one_spend = TransactionId::from_bytes([0x12; 32]);
    let block_two_coinbase = TransactionId::from_bytes([0xc2; 32]);
    let block_two_spend = TransactionId::from_bytes([0x21; 32]);
    let pays_address = |creator, block: &zinder_testkit::FixtureBlock| {
        TransparentUnspentOutput::new(
            SCRIPT_PUB_KEY.to_vec(),
            TransparentOutPoint::new(creator, 0),
            OUTPUT_ZAT,
            block.height,
            block.hash,
        )
    };
    let chain = chain
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            coinbase,
            block_one.height,
            block_one.hash,
            b"position-coinbase-1".to_vec(),
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            unrelated,
            block_one.height,
            block_one.hash,
            1,
            b"position-unrelated".to_vec(),
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            block_one_spend,
            block_one.height,
            block_one.hash,
            2,
            b"position-block-one".to_vec(),
        ))
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            block_two_coinbase,
            block_two.height,
            block_two.hash,
            b"position-coinbase-2".to_vec(),
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            block_two_spend,
            block_two.height,
            block_two.hash,
            1,
            b"position-block-two".to_vec(),
        ))
        .with_address_output_index(pays_address(coinbase, &block_one))
        .with_address_output_index(pays_address(block_one_spend, &block_one))
        .with_address_output_index(pays_address(block_two_spend, &block_two));
    Ok(PositionedChain {
        chain,
        coinbase,
        block_one_spend,
        block_two_spend,
    })
}

#[tokio::test]
async fn unspent_outputs_report_the_creating_transaction_position() -> eyre::Result<()> {
    let fixture = positioned_chain()?;
    let (query, _store, _ingest) = native_serving_query_over(&fixture.chain).await?;
    ensure!(
        query
            .native_endpoint_capabilities()
            .contains(WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1),
        "the native query must advertise {WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1}"
    );
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());

    let single = single_address_positions(&adapter).await?;
    let batch = batch_positions(&adapter).await?;
    let history = history_positions(&adapter).await?;

    let expected = BTreeMap::from([
        (encode_rpc_transaction_id_hex(fixture.coinbase), 0),
        (encode_rpc_transaction_id_hex(fixture.block_one_spend), 2),
        (encode_rpc_transaction_id_hex(fixture.block_two_spend), 1),
    ]);
    assert_eq!(single, expected, "TransparentAddressUnspentOutputs");
    assert_eq!(batch, expected, "TransparentAddressesUnspentOutputs");
    assert_eq!(
        history, expected,
        "TransparentAddressTxIdsInRange reports the same positions"
    );
    Ok(())
}

fn address() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(SCRIPT_PUB_KEY)
}

fn address_lookup() -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::LockHash(
            address().as_bytes().to_vec(),
        )),
    }
}

type NativeAdapter = NativeIndexGrpcAdapter<WalletServingQuery<(), AdmittedIngestControl>>;
type OutputStream = <NativeAdapter as WalletIndexService>::TransparentAddressUnspentOutputsStream;

async fn single_address_positions(adapter: &NativeAdapter) -> eyre::Result<BTreeMap<String, u32>> {
    let stream = adapter
        .transparent_address_unspent_outputs(Request::new(
            wallet::TransparentAddressUnspentOutputsRequest {
                address: Some(address_lookup()),
                start_height: 0,
                at_epoch_id: None,
                at_visible_tip: None,
            },
        ))
        .await?
        .into_inner();
    output_positions(stream).await
}

async fn batch_positions(adapter: &NativeAdapter) -> eyre::Result<BTreeMap<String, u32>> {
    let stream = adapter
        .transparent_addresses_unspent_outputs(Request::new(
            wallet::TransparentAddressesUnspentOutputsRequest {
                addresses: vec![address_lookup()],
                start_height: 0,
                at_epoch_id: None,
                at_visible_tip: None,
            },
        ))
        .await?
        .into_inner();
    output_positions(stream).await
}

async fn output_positions(mut stream: OutputStream) -> eyre::Result<BTreeMap<String, u32>> {
    use wallet::transparent_unspent_outputs_chunk::Body;
    let mut positions = BTreeMap::new();
    while let Some(chunk) = stream.next().await {
        match chunk?.body {
            Some(Body::Header(_)) => {}
            Some(Body::Item(output)) => {
                let outpoint = output
                    .outpoint
                    .ok_or_else(|| eyre!("an unspent output must name its outpoint"))?;
                let tx_index_in_block = output
                    .tx_index_in_block
                    .ok_or_else(|| eyre!("an unspent output must carry tx_index_in_block"))?;
                positions.insert(outpoint.transaction_id, tx_index_in_block);
            }
            None => return Err(eyre!("a chunk must carry a body")),
        }
    }
    Ok(positions)
}

async fn history_positions(adapter: &NativeAdapter) -> eyre::Result<BTreeMap<String, u32>> {
    use wallet::transparent_address_tx_ids_chunk::Body;
    let mut stream = adapter
        .transparent_address_tx_ids_in_range(Request::new(
            wallet::TransparentAddressTxIdsInRangeRequest {
                address: Some(address_lookup()),
                start_height: 0,
                end_height: 2,
                ..Default::default()
            },
        ))
        .await?
        .into_inner();
    let mut positions = BTreeMap::new();
    while let Some(chunk) = stream.next().await {
        match chunk?.body {
            Some(Body::Header(_)) => {}
            Some(Body::Item(entry)) => {
                positions.insert(entry.transaction_id, entry.tx_index_in_block);
            }
            None => return Err(eyre!("a chunk must carry a body")),
        }
    }
    Ok(positions)
}
