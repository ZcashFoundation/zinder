//! Native `WalletQuery` address reads over the NU8 fixture chain, compared with
//! the node's recorded `getaddressbalance`, `getaddressutxos`, and
//! `getaddresstxids` answers at the fixture tip.

use std::collections::HashMap;
use std::sync::Arc;

use eyre::{Result, eyre};
use zinder_core::wire::encode_rpc_transaction_id_hex;
use zinder_core::{BlockHeight, TransparentLock, TransparentOutPoint};
use zinder_proto::v1::wallet::{
    TransparentAddressBalancesRequest, TransparentAddressTxIdsInRangeRequest,
    TransparentAddressUnspentOutputsRequest, transparent_address_tx_ids_chunk,
    transparent_unspent_outputs_chunk, wallet_query_client::WalletQueryClient,
};
use zinder_proto::wire::transparent_unspent_output_from_message;
use zinder_runtime::{AuthenticatedChannel, connect_zinder_grpc};
use zinder_source::{TransparentReceiver, parse_transparent_receiver};
use zinder_testkit::{Nu8AddressAnswer, Nu8ChainState, Nu8RegtestChain};
use zinder_wallet_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
};

use super::{Network, lookup, publish_nu8_chain, serve_wallet_slot_with_traffic_readiness};

type WalletClient = WalletQueryClient<AuthenticatedChannel>;

/// Native address reads equal the node's for every captured address.
///
/// Script addresses and post-quantum lookup strings alike read the node's
/// balance, unspent outputs, and history, from a wallet store projected from
/// the whole chain at once.
#[tokio::test]
async fn native_address_reads_match_the_node_at_the_fixture_tip() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let tip_height = chain.tip()?.height;
    assert_eq!(capture.tip.height, tip_height);
    assert!(
        capture
            .answers
            .iter()
            .any(|(address, answer)| address.starts_with("turegtest1")
                && !answer.unspent_outputs.is_empty()),
        "the capture must hold a post-quantum address with coins"
    );
    let mut wallet_fixture = publish_nu8_chain(&chain).await?;
    let (canonical, wallet) = wallet_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let (wallet_server, _ingest_control) =
        serve_wallet_slot_with_traffic_readiness(WalletServingPairSlot::new(serving_pair), None)
            .await?;
    let endpoint = format!("http://{}", wallet_server.addr);
    let mut client = WalletQueryClient::new(connect_zinder_grpc(&endpoint, None).await?);
    let mut outcome = Ok(());
    for (address, answer) in &capture.answers {
        outcome = assert_reads_match_the_node(&mut client, address, answer, tip_height).await;
        if outcome.is_err() {
            break;
        }
    }
    wallet_server.shutdown().await?;
    outcome
}

async fn assert_reads_match_the_node(
    client: &mut WalletClient,
    address: &str,
    answer: &Nu8AddressAnswer,
    tip_height: BlockHeight,
) -> Result<()> {
    let balance = client
        .transparent_address_balances(TransparentAddressBalancesRequest {
            addresses: vec![lookup(address)],
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await
        .map_err(|status| eyre!("{address}: balance refused: {status:?}"))?
        .into_inner();
    assert_eq!(balance.confirmed_zat, answer.balance_zat, "{address}");

    let receiver = parse_transparent_receiver(address, Network::ZcashRegtest)?;
    let unspent = unspent_outputs(client, address, &receiver, answer).await?;
    let expected: HashMap<_, _> = answer
        .unspent_outputs
        .iter()
        .map(|output| (output.outpoint, (output.value_zat, output.block_height)))
        .collect();
    assert_eq!(unspent, expected, "{address}");

    let transaction_ids = history(client, address, tip_height).await?;
    let expected: Vec<_> = answer
        .transaction_ids
        .iter()
        .map(|transaction_id| encode_rpc_transaction_id_hex(*transaction_id))
        .collect();
    assert_eq!(transaction_ids, expected, "{address}");
    Ok(())
}

/// Streams the address's unspent outputs and checks that each one carries the
/// receiver's lock.
async fn unspent_outputs(
    client: &mut WalletClient,
    address: &str,
    receiver: &TransparentReceiver,
    answer: &Nu8AddressAnswer,
) -> Result<HashMap<TransparentOutPoint, (u64, BlockHeight)>> {
    let mut stream = client
        .transparent_address_unspent_outputs(TransparentAddressUnspentOutputsRequest {
            address: Some(lookup(address)),
            start_height: 0,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await
        .map_err(|status| eyre!("{address}: unspent outputs refused: {status:?}"))?
        .into_inner();
    let mut outputs = HashMap::new();
    while let Some(chunk) = stream.message().await? {
        let Some(transparent_unspent_outputs_chunk::Body::Item(message)) = chunk.body else {
            continue;
        };
        let output = transparent_unspent_output_from_message(message)?;
        assert_eq!(output.lock_hash(), receiver.lock_hash(), "{address}");
        match &output.lock {
            TransparentLock::Script { script_pub_key, .. } => {
                assert_eq!(Some(script_pub_key), answer.script_pub_key.as_ref());
            }
            TransparentLock::PostQuantum { .. } => assert!(receiver.is_post_quantum()),
        }
        let previous = outputs.insert(output.outpoint, (output.value_zat, output.block_height));
        assert!(
            previous.is_none(),
            "{address}: {:?} repeats",
            output.outpoint
        );
    }
    Ok(outputs)
}

/// Reads the address's whole history, following page cursors.
async fn history(
    client: &mut WalletClient,
    address: &str,
    tip_height: BlockHeight,
) -> Result<Vec<String>> {
    let mut transaction_ids = Vec::new();
    let mut from_cursor = Vec::new();
    loop {
        let mut stream = client
            .transparent_address_tx_ids_in_range(TransparentAddressTxIdsInRangeRequest {
                address: Some(lookup(address)),
                start_height: 0,
                end_height: tip_height.value(),
                max_entries: 0,
                from_cursor,
            })
            .await
            .map_err(|status| eyre!("{address}: history refused: {status:?}"))?
            .into_inner();
        let mut next_cursor = None;
        while let Some(chunk) = stream.message().await? {
            let Some(transparent_address_tx_ids_chunk::Body::Item(entry)) = chunk.body else {
                continue;
            };
            transaction_ids.push(entry.transaction_id);
            if !entry.cursor.is_empty() {
                next_cursor = Some(entry.cursor);
            }
        }
        match next_cursor {
            Some(cursor) => from_cursor = cursor,
            None => return Ok(transaction_ids),
        }
    }
}
