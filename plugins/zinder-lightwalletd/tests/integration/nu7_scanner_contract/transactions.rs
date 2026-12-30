use std::{sync::Arc, time::Duration};

use eyre::eyre;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tonic::Code;
use zinder_core::{BlockHeight, Network};
use zinder_proto::compat::lightwalletd;
use zinder_query::{
    OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    ChainFixture, RpcReply, WalletServingStoreFixture, method, with_note_commitments,
};

use super::fixture::{
    CompatListener, block_id_at, block_range, collect_stream, scanner_activations, serve,
};
use crate::common::verified_node::{one_upgrade_per_height, verifiable_node};

/// A version 4 Sapling transaction with no transparent or shielded parts,
/// whose transaction id is the double SHA-256 of these bytes.
fn version_4_transaction() -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0x8000_0004_u32.to_le_bytes());
    bytes.extend_from_slice(&0x892f_2085_u32.to_le_bytes());
    bytes.extend_from_slice(&[0; 2 + 8 + 8 + 3]);
    bytes
}

/// `SendTransaction` echoes the display-order txid the client computes.
///
/// zingolib and Edge compare the txid in the `SendTransaction` response with the
/// one they computed for the transaction, and fail with `IncorrectTxidFromServer`
/// on a difference (`zingolib@846ae80:crates/zingolib/src/lightclient/send.rs:975-983`,
/// `EdgeApp/zingolib@c8ceeb9:zingo-netutils/src/lib.rs:414-440`).
///
/// The node reports the transaction id in display order, and the response's
/// `errorMessage` must carry exactly the display-order id the client computes
/// from the raw transaction.
#[tokio::test]
async fn send_transaction_response_carries_the_display_order_txid_the_client_computes()
-> eyre::Result<()> {
    let raw_transaction = version_4_transaction();
    let mut internal_id: [u8; 32] = Sha256::digest(Sha256::digest(&raw_transaction)).into();
    internal_id.reverse();
    let display_id = hex::encode(internal_id);
    assert_ne!(
        display_id,
        hex::encode(Sha256::digest(Sha256::digest(&raw_transaction))),
        "the txid must differ from its internal byte order, or the order check is vacuous"
    );

    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let tip_hash = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("fixture must contain height 1"))?
        .hash;
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?));
    let reply_id = display_id.clone();
    let node = verifiable_node(
        &schedule,
        tip_hash,
        [method("sendrawtransaction").reply_with(move |_| RpcReply::result(json!(reply_id)))],
    )?;
    let nodes = OrderedBroadcaster::new(
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(5),
        )?,
        [],
    );
    nodes.verify(&slot).await?;
    let query = WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(nodes));
    let listener = CompatListener::start(query).await?;
    let mut client = listener.client().await?;

    let response = client
        .send_transaction(lightwalletd::RawTransaction {
            data: raw_transaction,
            height: 0,
        })
        .await?
        .into_inner();

    assert_eq!(response.error_code, 0);
    assert_eq!(response.error_message, display_id);
    assert_eq!(node.requests_for("sendrawtransaction")?.len(), 1);
    Ok(())
}

/// `GetTransaction` never answers `OK` for an unknown txid.
///
/// After a failed send, ZODL and zingolib treat any `OK` `GetTransaction`
/// answer as proof of delivery
/// (`zodl-android-wallet-sdk@cd47af19:sdk-lib/src/main/java/cash/z/ecc/android/sdk/internal/transaction/SubmitTransaction.kt:160-167,178-200`),
/// so a transaction the chain and mempool do not hold must never answer `OK`.
#[tokio::test]
async fn get_transaction_for_an_unknown_txid_is_never_ok() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(70),
        &activations,
    )?;
    let served = serve(&chain, &activations, 70, 70)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    let blocks = collect_stream(
        client
            .get_block_range(block_range(61, 61))
            .await?
            .into_inner(),
    )
    .await?;
    let known_txid = blocks
        .first()
        .and_then(|block| block.vtx.first())
        .map(|transaction| transaction.txid.clone())
        .ok_or_else(|| eyre!("block 61 must carry a compact transaction"))?;

    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut unknown_txids = vec![vec![0_u8; 32], vec![0xff_u8; 32]];
    for _ in 0..6 {
        let mut txid = Vec::with_capacity(32);
        while txid.len() < 32 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            txid.extend_from_slice(&state.to_le_bytes());
        }
        unknown_txids.push(txid);
    }

    for txid in unknown_txids {
        for block in [None, Some(block_id_at(61))] {
            let outcome = client
                .get_transaction(lightwalletd::TxFilter {
                    block,
                    index: 0,
                    hash: txid.clone(),
                })
                .await;
            let status = outcome.err().ok_or_else(|| {
                eyre!(
                    "GetTransaction answered OK for unknown txid {}",
                    hex::encode(&txid)
                )
            })?;
            assert_eq!(status.code(), Code::NotFound, "txid {}", hex::encode(&txid));
            assert!(
                status.message().contains("Transaction not found"),
                "txid {} status message: {:?}",
                hex::encode(&txid),
                status.message()
            );
        }
    }

    let known = client
        .get_transaction(lightwalletd::TxFilter {
            block: None,
            index: 0,
            hash: known_txid,
        })
        .await;
    assert!(
        known.is_ok(),
        "the control transaction must be found, or the unknown-txid checks prove nothing: {known:?}"
    );
    Ok(())
}
