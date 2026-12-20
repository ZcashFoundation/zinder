use std::time::Duration;

use axum::{Json, Router, http::HeaderMap, routing::get};
use eyre::Result;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::{net::TcpListener, process::Command, time::timeout};
use zinder_core::{
    Network,
    wire::{decode_internal_block_hash, encode_bip70_chain_name, encode_rpc_block_hash_hex},
};
use zinder_proto::compat::lightwalletd::{CompactBlock, DarksideHeight};

use super::{TestProcess, at, metadata, stage_blocks};

const NETWORK: Network = Network::ZcashRegtest;

fn history(first: &CompactBlock, last: &CompactBlock) -> Result<Router> {
    let genesis = encode_rpc_block_hash_hex(NETWORK.genesis_hash());
    let map = json!({
        "network": "regtest", "genesis_hash": genesis,
        "profile": "zcash-transparent-range-v2", "range_envelope_version": 1,
        "start_height": first.height, "shards": [{
            "shard_id": 0, "start_height": first.height, "end_height": last.height,
            "parent_block_hash": encode_rpc_block_hash_hex(decode_internal_block_hash(&first.prev_hash)?),
            "terminal_block_hash": encode_rpc_block_hash_hex(decode_internal_block_hash(&last.hash)?),
            "sealed": false,
        }],
    });
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&map)?));
    let init = json!({
        "schema": "transparent-shard-v12", "network": "regtest", "genesis_hash": genesis,
        "profile": "zcash-transparent-range-v2", "start_height": first.height,
        "covered_through": last.height, "shards": 1, "map_sha256": digest,
    });
    Ok(Router::new()
        .route(
            "/transparent/v1/shards/init",
            get(|| async move { Json(init) }),
        )
        .route(
            "/transparent/v1/filters/shards",
            get(|| async move { ([("x-shard-map-sha256", digest)], Json(map)) }),
        ))
}

fn display(
    first: &CompactBlock,
    last: &CompactBlock,
    records: u64,
    with_digest: bool,
) -> Result<Router> {
    let genesis = encode_rpc_block_hash_hex(NETWORK.genesis_hash());
    let schema = "transparent-txid-display-shard-v3";
    let map = json!({
        "schema": schema, "network": "regtest", "genesis_hash": genesis,
        "seal": {"recent_window": 9_000}, "start_height": first.height, "unsealed_start": first.height,
        "first_shard_id": 0, "archives": 0, "chunk_shards": 32, "chunks": [],
        "recent": {
            "shard_id": 0,
            "start_height": first.height, "end_height": last.height,
            "terminal_block_hash": encode_rpc_block_hash_hex(decode_internal_block_hash(&last.hash)?),
            "min_bucket_records": records, "sealed": false,
        },
    });
    let mut headers = HeaderMap::new();
    if with_digest {
        let digest = hex::encode(Sha256::digest(serde_json::to_vec(&map)?));
        headers.insert("x-txid-map-sha256", digest.parse()?);
    }
    let init = json!({
        "schema": schema, "network": "regtest", "genesis_hash": genesis,
        "first_shard_id": 0, "shards": 1,
        "start_height": first.height, "covered_through": last.height,
    });
    Ok(Router::new()
        .route(
            "/transparent/v1/txid/init",
            get(|| async move { Json(init) }),
        )
        .route(
            "/transparent/v1/txid/map",
            get(|| async move { (headers, Json(map)) }),
        ))
}

#[allow(
    clippy::disallowed_methods,
    reason = "test fixture serves an ephemeral loopback router without production HttpListenerLimits"
)]
async fn check(process: &TestProcess, routes: Router, success: bool) -> Result<Value> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command.env_clear().kill_on_drop(true).args([
        "pir",
        "check",
        "--lightwalletd",
        &process.endpoint,
        "--server",
        &origin,
        "--network",
        "zcash-regtest",
        "--json",
    ]);
    let output = timeout(Duration::from_secs(15), command.output()).await??;
    server.abort();
    assert_eq!(output.status.success(), success, "{output:?}");
    Ok(serde_json::from_slice(&output.stdout)?)
}

#[tokio::test]
async fn pir_check_reports_each_publication_across_lag_and_a_tip_replacement() -> Result<()> {
    let process = TestProcess::start(&[]).await?;
    let (mut control, mut wallet) = process.clients().await?;
    let mut chain = metadata(100);
    chain.chain_name = encode_bip70_chain_name(NETWORK).to_owned();
    control.reset(chain).await?;
    stage_blocks(&mut control, 100, 10, 4).await?;
    control.apply_staged(DarksideHeight { height: 103 }).await?;
    let first = wallet.get_block(at(101)).await?.into_inner();
    let previous = wallet.get_block(at(102)).await?.into_inner();
    let tip = wallet.get_block(at(103)).await?.into_inner();

    let published = history(&first, &tip)?;
    let routes = published
        .clone()
        .merge(display(&previous, &tip, 10_000, true)?);
    let current = check(&process, routes, true).await?;
    assert_eq!(current["network"], "zcash-regtest");
    assert_eq!(current["tip_height"], 103);
    assert_eq!(current["history"]["start_height"], 101);
    assert_eq!(current["display"]["start_height"], 102);
    assert_eq!(current["display"]["recent_bucket"]["records"], 10_000);
    let expected_hash = encode_rpc_block_hash_hex(decode_internal_block_hash(&tip.hash)?);
    for product in ["history", "display"] {
        assert_eq!(current[product]["status"], "current");
        assert_eq!(current[product]["end_height"], 103);
        assert_eq!(current[product]["block_hash"], expected_hash);
    }

    let routes = published
        .clone()
        .merge(display(&previous, &tip, 9_999, true)?);
    let limited = check(&process, routes, false).await?;
    assert_eq!(limited["history"]["status"], "current");
    assert_eq!(limited["display"]["status"], "below_floor");
    assert_eq!(limited["display"]["recent_bucket"]["required"], 10_000);

    let routes = history(&first, &previous)?.merge(display(&previous, &tip, 10_000, false)?);
    let lag = check(&process, routes, false).await?;
    assert_eq!(lag["history"]["status"], "behind");
    assert_eq!(lag["history"]["end_height"], 102);
    assert_eq!(lag["history"]["lag_blocks"], 1);
    assert_eq!(lag["display"]["status"], "missing_digest");

    stage_blocks(&mut control, 103, 11, 1).await?;
    control.apply_staged(DarksideHeight { height: 103 }).await?;
    let replacement = wallet.get_block(at(103)).await?.into_inner();
    assert_ne!(replacement.hash, tip.hash);
    let routes = published.merge(display(&previous, &replacement, 10_000, true)?);
    let fork = check(&process, routes, false).await?;
    assert_eq!(fork["history"]["status"], "anchor_mismatch");
    assert_eq!(fork["display"]["status"], "current");
    Ok(())
}

#[tokio::test]
async fn pir_check_does_not_assume_a_newer_publication_is_on_the_same_chain() -> Result<()> {
    let process = TestProcess::start(&[]).await?;
    let (mut control, mut wallet) = process.clients().await?;
    let mut chain = metadata(100);
    chain.chain_name = encode_bip70_chain_name(NETWORK).to_owned();
    control.reset(chain).await?;
    stage_blocks(&mut control, 100, 10, 3).await?;
    control.apply_staged(DarksideHeight { height: 102 }).await?;
    let tip = wallet.get_block(at(102)).await?.into_inner();
    let future = CompactBlock {
        height: 103,
        hash: vec![7; 32],
        ..tip.clone()
    };
    let routes = history(&tip, &tip)?.merge(display(&tip, &future, 10_000, true)?);
    let report = check(&process, routes, false).await?;
    assert_eq!(report["history"]["status"], "current");
    assert_eq!(report["display"]["status"], "ahead");
    assert!(report["display"]["lag_blocks"].is_null());

    let mut wrong_network = metadata(100);
    wrong_network.chain_name = encode_bip70_chain_name(Network::ZcashMainnet).to_owned();
    control.reset(wrong_network).await?;
    let report = check(&process, Router::new(), false).await?;
    assert_eq!(report["error"], "wrong_network");
    Ok(())
}
