//! Forwarded transparent address reads over the NU8 fixture's recorded node
//! answers.
//!
//! A node double replays the `getaddressbalance`, `getaddressutxos`, and
//! `getaddresstxids` answers a Zakura node gave for every fixture address,
//! script addresses and post-quantum lookup strings alike, at each captured
//! chain state. The node answers a post-quantum coin with the lookup string
//! as `address` and an empty `script`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use eyre::eyre;
use serde_json::{Value, json};
use zinder_core::wire::{encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex};
use zinder_core::{BlockHeight, BlockId, Network};
use zinder_source::{
    NodeAuth, SourceTransparentAddressBalance, TransparentAddressLookup, ZebraJsonRpcSource,
    parse_transparent_receiver,
};
use zinder_testkit::{
    JsonRpcTestServer, Nu8AddressAnswer, Nu8ChainState, Nu8RegtestChain, RpcReply, method,
};

type Answers = Arc<BTreeMap<String, Nu8AddressAnswer>>;

#[tokio::test]
async fn forwarded_reads_return_the_node_answers_for_every_fixture_address() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    for state in [
        Nu8ChainState::Final,
        Nu8ChainState::ShallowReorgedOut,
        Nu8ChainState::DeepReorgedOut,
    ] {
        let capture = chain.address_capture(state)?;
        let answers: Answers = Arc::new(capture.answers.clone());
        let server = start_recorded_node(&answers, capture.tip)?;
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            server.url(),
            NodeAuth::None,
            Duration::from_secs(5),
        )?;
        for (text, answer) in answers.iter() {
            assert_forwarded_reads_match(&source, text, answer, capture.tip).await?;
        }
        let sent: Vec<Value> = server
            .requests_for("getaddressutxos")?
            .into_iter()
            .map(|request| request.params[0]["addresses"].clone())
            .collect();
        let expected: Vec<Value> = answers.keys().map(|text| json!([text])).collect();
        assert_eq!(
            sent, expected,
            "{state:?}: the node is sent each canonical text"
        );
    }
    Ok(())
}

async fn assert_forwarded_reads_match(
    source: &ZebraJsonRpcSource,
    text: &str,
    answer: &Nu8AddressAnswer,
    tip: BlockId,
) -> eyre::Result<()> {
    let receiver = parse_transparent_receiver(text, Network::ZcashRegtest)?;
    let lookup = TransparentAddressLookup::new(Network::ZcashRegtest, [receiver.clone()])?;

    let balance = source.fetch_transparent_address_balance(&lookup).await?;
    assert_eq!(
        balance,
        SourceTransparentAddressBalance {
            balance_zat: answer.balance_zat,
            received_zat: answer.received_zat,
        },
        "{text}"
    );

    let page = source
        .fetch_transparent_address_utxos(&lookup, BlockHeight::new(0))
        .await?;
    assert_eq!(page.tip, tip, "{text}");
    assert!(page.complete, "{text}");
    let unspent: Vec<_> = page
        .outputs
        .iter()
        .map(|output| (output.outpoint, output.value_zat, output.block_height))
        .collect();
    let expected: Vec<_> = answer
        .unspent_outputs
        .iter()
        .map(|output| (output.outpoint, output.value_zat, output.block_height))
        .collect();
    assert_eq!(unspent, expected, "{text}");
    for output in &page.outputs {
        assert_eq!(output.receiver, receiver, "{text}");
        assert_eq!(output.lock(), receiver.lock(), "{text}");
    }

    let transaction_ids = source
        .fetch_transparent_address_transaction_ids(&lookup, BlockHeight::new(1), tip.height, tip)
        .await?;
    assert_eq!(transaction_ids, answer.transaction_ids, "{text}");
    Ok(())
}

/// Starts a node double at `tip` that answers each address RPC with the
/// recorded answer for the one address it is asked about.
fn start_recorded_node(answers: &Answers, tip: BlockId) -> eyre::Result<JsonRpcTestServer> {
    let balances = Arc::clone(answers);
    let utxos = Arc::clone(answers);
    let txids = Arc::clone(answers);
    JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply_with(move |_| {
            RpcReply::result(json!({
                "height": tip.height.value(),
                "hash": tip.hash.as_bytes(),
            }))
        }),
        method("getaddressbalance").reply_with(move |params| {
            recorded_reply(
                &balances,
                params,
                |answer| json!({ "balance": answer.balance_zat, "received": answer.received_zat }),
            )
        }),
        method("getaddressutxos").reply_with(move |params| {
            recorded_reply(&utxos, params, |answer| {
                json!({
                    "utxos": utxo_rows(params, answer),
                    "hash": encode_rpc_block_hash_hex(tip.hash),
                    "height": tip.height.value(),
                })
            })
        }),
        method("getaddresstxids").reply_with(move |params| {
            recorded_reply(&txids, params, |answer| {
                json!(
                    answer
                        .transaction_ids
                        .iter()
                        .map(|transaction_id| encode_rpc_transaction_id_hex(*transaction_id))
                        .collect::<Vec<_>>()
                )
            })
        }),
    ])
}

/// Replies with `encode` of the recorded answer for the request's only
/// address, or an error the source surfaces when the request names another.
fn recorded_reply(
    answers: &BTreeMap<String, Nu8AddressAnswer>,
    params: &Value,
    encode: impl Fn(&Nu8AddressAnswer) -> Value,
) -> RpcReply {
    requested_address(params)
        .and_then(|text| answers.get(text))
        .map_or_else(
            || RpcReply::error(format!("no recorded answer for {params}")),
            |answer| RpcReply::result(encode(answer)),
        )
}

fn requested_address(params: &Value) -> Option<&str> {
    match params[0]["addresses"].as_array()?.as_slice() {
        [address] => address.as_str(),
        _ => None,
    }
}

/// The node's `getaddressutxos` rows: the requested text as `address`, and
/// the output script, which is empty for a post-quantum coin.
fn utxo_rows(params: &Value, answer: &Nu8AddressAnswer) -> Value {
    let address = requested_address(params).unwrap_or_default();
    let script = answer.script_pub_key.as_deref().map(hex::encode);
    Value::Array(
        answer
            .unspent_outputs
            .iter()
            .map(|output| {
                json!({
                    "address": address,
                    "txid": encode_rpc_transaction_id_hex(output.outpoint.transaction_id),
                    "outputIndex": output.outpoint.output_index,
                    "script": script.clone().unwrap_or_default(),
                    "satoshis": output.value_zat,
                    "height": output.block_height.value(),
                })
            })
            .collect(),
    )
}

#[test]
fn every_fixture_capture_holds_script_and_post_quantum_addresses() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let post_quantum = capture
        .answers
        .keys()
        .filter(|text| {
            parse_transparent_receiver(text, Network::ZcashRegtest)
                .is_ok_and(|receiver| receiver.is_post_quantum())
        })
        .count();
    if post_quantum == 0 || post_quantum == capture.answers.len() {
        return Err(eyre!(
            "the final capture must mix script and post-quantum addresses"
        ));
    }
    Ok(())
}
