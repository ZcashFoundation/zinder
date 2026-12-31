//! Live parity diff between Zinder's `zinder-compat-lightwalletd` and the
//! upstream `electriccoinco/lightwalletd` Go reference implementation, both
//! pointed at the same node.
//!
//! Double-gated by the Testing Runbook: `#[ignore]` keeps the test off the
//! default filter, and `require_live()` reads `ZINDER_TEST_LIVE=1`. Two additional
//! env vars name the gRPC endpoints; the test skips when either is absent so
//! the harness is invocable without infrastructure-level coordination:
//!
//! - `ZINDER_TEST_PARITY_ZINDER_ADDR` — Zinder compat-shim endpoint, e.g.
//!   `http://127.0.0.1:9087`.
//! - `ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR` — reference lightwalletd-go
//!   endpoint pointed at the same node, e.g. `http://127.0.0.1:9088`.
//!
//! Operator-divergent fields (build metadata, version strings, donation
//! address) are explicitly allow-listed, and `GetLightdInfo` and
//! `GetLatestBlock` are compared field by field under the identity contract
//! in `docs/reference/lightwalletd-compatibility.md`, never as whole
//! messages or digests, so the parity assertion focuses on
//! the wire shape both shims must agree on: `chainName`, `consensusBranchId`,
//! `saplingActivationHeight`, the next pending `upgradeName` and
//! `upgradeHeight`, latest block height and hash, single-block identity,
//! compact-block-range membership for a fixed span, nullifier redaction,
//! transaction round-trip by hash,
//! block/index-without-txid error parity, future-height status-code parity for
//! single-block compact block methods, invalid transaction broadcast rejection,
//! the recommended standard fee,
//! transparent address history, UTXOs, multi-address reads, and empty-address
//! behavior for regtest transparent addresses, tree-state identity,
//! Sapling/Orchard subtree-root availability, mempool compact-transaction
//! snapshot shape, non-empty mempool stream snapshot shape,
//! mempool request-validation status-code parity, and test-only Ping
//! availability.

#![allow(
    missing_docs,
    reason = "Live parity test names describe the wire-shape assertion under test."
)]

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use tonic::{Code, Status, transport::Endpoint};
use tonic_types::StatusExt as _;
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_core::{
    Network, TransactionId, UnixTimestampMillis,
    wire::{decode_rpc_transaction_id_hex, encode_internal_transaction_id},
};
use zinder_proto::compat::lightwalletd::{
    self, BlockId, BlockRange, ChainSpec, Empty, TxFilter,
    compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_source::{
    DEFAULT_MEMPOOL_POLL_INTERVAL, NodeSource as _, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions,
};
use zinder_testkit::live::{LiveTestEnv, init, optional_env, require_live, require_live_for};
use zinder_testkit::{
    P2pkhSpendArgs, TRANSPARENT_BROADCAST_TEST_SEED, TransparentTestKey,
    ZIP317_FEE_ONE_IN_ONE_OUT_ZATS, local_network_from_activations,
};

use crate::common::nullifier_parity::{
    assert_nullifier_compact_block_matches, assert_nullifier_range_matches,
};

// Both CI nodes switch from the shielded-prefix miner to the transparent miner at 11.
const FIRST_TRANSPARENT_MINER_HEIGHT: u64 = 11;
const DEFAULT_PARITY_TRANSPARENT_ADDRESS: &str = "tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx";
const MEMPOOL_OBSERVE_TIMEOUT: Duration = Duration::from_secs(20);
const MEMPOOL_TIMING_SAMPLES: u32 = 100;
const MEMPOOL_LOOKUP_PROBE_INTERVAL: Duration = Duration::from_millis(10);

#[tokio::test]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
async fn accepted_send_transaction_visibility_timings() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    let Some(endpoint) = optional_env("ZINDER_TEST_MEMPOOL_TIMING_ADDR")? else {
        return Ok(());
    };
    let mut client = CompactTxStreamerClient::new(Endpoint::new(endpoint)?.connect().await?);
    let test_key = transparent_broadcast_test_key(&env).await?;
    let funded_address = test_key.address_base58();
    let target_height = client
        .get_latest_block(ChainSpec {})
        .await?
        .into_inner()
        .height
        .saturating_add(1);
    let mut spent = pending_transparent_spend_outpoints(&mut client).await?;
    for sample in 1..=MEMPOOL_TIMING_SAMPLES {
        let utxo =
            select_spendable_lightwalletd_utxo(&mut client, &funded_address, target_height, &spent)
                .await?;
        let recipient = test_key.scratch_recipient_address(UnixTimestampMillis::now().value());
        let raw_transaction = test_key.build_p2pkh_spend(&P2pkhSpendArgs {
            coinbase_txid_be: utxo.txid,
            coinbase_vout: utxo.vout,
            coinbase_value_zats: utxo.value_zats,
            recipient: &recipient,
            target_height: utxo.target_height,
        })?;

        if env.target.indexer_grpc_addr.is_none() {
            // A send immediately after the previous observation samples
            // only one phase of the poll interval.
            let phase = sample % MEMPOOL_TIMING_SAMPLES;
            let delay = (DEFAULT_MEMPOOL_POLL_INTERVAL / MEMPOOL_TIMING_SAMPLES) * phase;
            tokio::time::sleep(delay).await;
        }
        let mut stream = client.get_mempool_stream(Empty {}).await?.into_inner();
        let (received_at, (accepted_at, lookup_delay)) =
            tokio::time::timeout(MEMPOOL_OBSERVE_TIMEOUT, async {
                tokio::try_join!(
                    pending_stream_delivery(&mut stream, &raw_transaction),
                    async {
                        let response = client
                            .send_transaction(lightwalletd::RawTransaction {
                                data: raw_transaction.clone(),
                                height: 0,
                            })
                            .await?
                            .into_inner();
                        let accepted_at = Instant::now();
                        ensure!(response.error_code == 0, "send failed: {response:?}");
                        let txid = decode_rpc_transaction_id_hex(&response.error_message)?;
                        let delay = pending_transaction_visibility(
                            &mut client,
                            txid,
                            &raw_transaction,
                            accepted_at,
                        )
                        .await?;
                        Ok((accepted_at, delay))
                    }
                )
            })
            .await??;
        let stream_delay = received_at.saturating_duration_since(accepted_at);
        spent.insert((utxo.txid, utxo.vout));
        tracing::info!(
            sample,
            stream_us = stream_delay.as_micros(),
            lookup_us = lookup_delay.as_micros(),
            "mempool visibility timing"
        );
    }
    Ok(())
}

async fn pending_stream_delivery(
    stream: &mut tonic::Streaming<lightwalletd::RawTransaction>,
    raw_transaction: &[u8],
) -> Result<Instant> {
    while let Some(transaction) = stream.message().await? {
        if transaction.data == raw_transaction {
            ensure!(transaction.height == 0, "stream emitted a mined height");
            return Ok(Instant::now());
        }
    }
    Err(eyre!(
        "stream closed before emitting the accepted transaction"
    ))
}

async fn pending_transaction_visibility(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    txid: TransactionId,
    raw_transaction: &[u8],
    accepted_at: Instant,
) -> Result<Duration> {
    loop {
        match client
            .get_transaction(TxFilter {
                hash: encode_internal_transaction_id(txid).to_vec(),
                ..TxFilter::default()
            })
            .await
        {
            Ok(reply) => {
                let delay = accepted_at.elapsed();
                let pending = reply.into_inner();
                ensure!(pending.height == 0, "lookup returned a mined height");
                ensure!(
                    pending.data == raw_transaction,
                    "lookup returned different bytes"
                );
                return Ok(delay);
            }
            Err(status) if status.code() == Code::NotFound => {}
            Err(status) => return Err(status.into()),
        }
        tokio::time::sleep(MEMPOOL_LOOKUP_PROBE_INTERVAL).await;
    }
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn lightd_info_advertises_matching_chain_metadata() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let matches_reference =
        |reported: &str, field: &str| reported == if field.len() <= 256 { field } else { "" };
    let (zinder_info, reference_info) = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let reference_info = reference.get_lightd_info(Empty {}).await?.into_inner();
            let zinder_info = zinder.get_lightd_info(Empty {}).await?.into_inner();
            if matches_reference(&zinder_info.zcashd_build, &reference_info.zcashd_build)
                && matches_reference(
                    &zinder_info.zcashd_subversion,
                    &reference_info.zcashd_subversion,
                )
            {
                return Ok::<_, tonic::Status>((zinder_info, reference_info));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .map_err(|_| eyre!("Zinder did not report the reference node's build and subversion"))??;
    assert_network_label_matches(
        &zinder_info.chain_name,
        &reference_info.chain_name,
        "chainName must agree across shims",
    );
    assert_eq!(
        zinder_info.sapling_activation_height, reference_info.sapling_activation_height,
        "saplingActivationHeight must agree",
    );
    // `blockHeight` is live-tip data: tolerate one block of drift, and compare
    // the tip-dependent upgrade fields only when both servers report the same
    // tip, because an activation height moves them.
    assert!(
        zinder_info
            .block_height
            .abs_diff(reference_info.block_height)
            <= 1,
        "blockHeight drifted: zinder={} reference={}",
        zinder_info.block_height,
        reference_info.block_height,
    );
    if zinder_info.block_height == reference_info.block_height {
        assert_eq!(
            zinder_info.consensus_branch_id, reference_info.consensus_branch_id,
            "consensusBranchId must agree",
        );
        assert_eq!(
            zinder_info.upgrade_name, reference_info.upgrade_name,
            "upgradeName must name the same next pending upgrade",
        );
        assert_eq!(
            zinder_info.upgrade_height, reference_info.upgrade_height,
            "upgradeHeight must name the same next pending activation height",
        );
    }
    assert!(
        zinder_info.taddr_support,
        "Zinder must advertise transparent-address support",
    );
    // Both servers serve the vendored lightwallet-protocol release tag that
    // the pinned lightwalletd v0.7.0 reference also reports.
    assert_eq!(
        zinder_info.lightwallet_protocol_version,
        lightwalletd::LIGHTWALLETD_PROTOCOL_VERSION,
    );
    assert_eq!(
        zinder_info.lightwallet_protocol_version, reference_info.lightwallet_protocol_version,
        "lightwalletProtocolVersion must match the pinned v0.7.0 reference",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn latest_block_matches_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let zinder_block = zinder.get_latest_block(ChainSpec {}).await?.into_inner();
    let reference_block = reference.get_latest_block(ChainSpec {}).await?.into_inner();

    // `GetLatestBlock` is a live-tip snapshot (identity contract in
    // docs/reference/lightwalletd-compatibility.md). Heights may differ by
    // one when ingest is mid-commit; require within a tight tolerance and
    // assert hashes only when heights agree exactly.
    let height_difference = zinder_block.height.abs_diff(reference_block.height);
    assert!(
        height_difference <= 1,
        "latest block heights drifted: zinder={} reference={}",
        zinder_block.height,
        reference_block.height,
    );
    if zinder_block.height == reference_block.height {
        assert_eq!(
            zinder_block.hash, reference_block.hash,
            "latest block hashes diverge at the same height",
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn block_lookup_matches_reference_for_known_height() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let request = || BlockId {
        height: 1,
        hash: Vec::new(),
    };
    let zinder_block = zinder.get_block(request()).await?.into_inner();
    let reference_block = reference.get_block(request()).await?.into_inner();

    assert_compact_block_identity_matches(&zinder_block, &reference_block);
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn compact_block_range_matches_reference_for_default_and_explicit_pools() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    for pool in [
        None,
        Some(lightwalletd::PoolType::Transparent),
        Some(lightwalletd::PoolType::Ironwood),
    ] {
        let request = miner_prefix_request(pool);
        let zinder_blocks =
            drain_block_range(zinder.get_block_range(request.clone()).await?.into_inner()).await?;
        let reference_blocks =
            drain_block_range(reference.get_block_range(request).await?.into_inner()).await?;
        assert_miner_prefix_heights(&reference_blocks, pool)?;
        ensure!(
            zinder_blocks.len() == reference_blocks.len(),
            "block range length differs for pool {pool:?}"
        );
        for (zinder, reference) in zinder_blocks.into_iter().zip(reference_blocks) {
            ensure!(
                zinder == reference,
                "compact block differs at height {} for pool {pool:?}",
                reference.height
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn block_lookup_matches_reference_near_common_tip() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let height = common_latest_height(&mut zinder, &mut reference).await?;
    let request = || BlockId {
        height,
        hash: Vec::new(),
    };
    let zinder_block = zinder.get_block(request()).await?.into_inner();
    let reference_block = reference.get_block(request()).await?.into_inner();

    assert_compact_block_identity_matches(&zinder_block, &reference_block);
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn compact_block_range_matches_reference_near_common_tip() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let end_height = common_latest_height(&mut zinder, &mut reference).await?;
    let start_height = end_height.saturating_sub(2).max(1);
    let request = || BlockRange {
        start: Some(BlockId {
            height: start_height,
            hash: Vec::new(),
        }),
        end: Some(BlockId {
            height: end_height,
            hash: Vec::new(),
        }),
        pool_types: Vec::new(),
    };
    let zinder_blocks = drain_block_range(zinder.get_block_range(request()).await?.into_inner())
        .await
        .map_err(|error| eyre!("zinder tail block-range stream failed: {error}"))?;
    let reference_blocks =
        drain_block_range(reference.get_block_range(request()).await?.into_inner())
            .await
            .map_err(|error| eyre!("reference tail block-range stream failed: {error}"))?;

    assert_eq!(
        zinder_blocks.len(),
        reference_blocks.len(),
        "tail compact block count diverges across shims",
    );
    for (zinder_block, reference_block) in zinder_blocks.iter().zip(reference_blocks.iter()) {
        assert_compact_block_identity_matches(zinder_block, reference_block);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn transaction_round_trips_through_get_transaction_by_hash() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let block = zinder
        .get_block(BlockId {
            height: 1,
            hash: Vec::new(),
        })
        .await?
        .into_inner();
    let first_tx = block
        .vtx
        .first()
        .ok_or_else(|| eyre!("regtest block 1 should carry at least one transaction"))?;

    let zinder_transaction = zinder
        .get_transaction(TxFilter {
            block: None,
            index: 0,
            hash: first_tx.txid.clone(),
        })
        .await?
        .into_inner();
    let reference_transaction = reference
        .get_transaction(TxFilter {
            block: None,
            index: 0,
            hash: first_tx.txid.clone(),
        })
        .await?
        .into_inner();

    assert_eq!(zinder_transaction.height, reference_transaction.height);
    assert_eq!(zinder_transaction.data, reference_transaction.data);
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn transaction_by_block_index_without_txid_errors_like_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let request = || TxFilter {
        block: Some(BlockId {
            height: 1,
            hash: Vec::new(),
        }),
        index: 0,
        hash: Vec::new(),
    };
    let zinder_status = error_status(
        zinder.get_transaction(request()).await,
        "Zinder GetTransaction",
        "block index without txid",
    )?;
    let reference_status = error_status(
        reference.get_transaction(request()).await,
        "reference GetTransaction",
        "block index without txid",
    )?;

    assert_matching_status_code(
        &zinder_status,
        &reference_status,
        Code::InvalidArgument,
        "GetTransaction",
        "block index without txid",
    );
    assert_eq!(zinder_status.message(), reference_status.message());
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn send_transaction_rejects_invalid_encoding_like_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let request = || lightwalletd::RawTransaction {
        data: vec![0x00],
        height: 0,
    };
    let zinder_response = zinder.send_transaction(request()).await?.into_inner();
    let reference_response = reference.send_transaction(request()).await?.into_inner();

    assert_eq!(
        zinder_response.error_code, reference_response.error_code,
        "invalid transaction encoding error codes diverge",
    );
    assert_ne!(
        zinder_response.error_code, 0,
        "invalid transaction encoding must not be accepted",
    );
    assert!(
        !zinder_response.error_message.is_empty(),
        "Zinder invalid transaction rejection must include an error message",
    );
    assert!(
        !reference_response.error_message.is_empty(),
        "reference invalid transaction rejection must include an error message",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn send_transaction_rejects_empty_payload_like_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let request = || lightwalletd::RawTransaction {
        data: Vec::new(),
        height: 0,
    };
    let zinder_status = match zinder.send_transaction(request()).await {
        Ok(response) => {
            return Err(eyre!(
                "Zinder accepted empty SendTransaction with {response:?}"
            ));
        }
        Err(status) => status,
    };
    let reference_status = match reference.send_transaction(request()).await {
        Ok(response) => {
            return Err(eyre!(
                "reference accepted empty SendTransaction with {response:?}"
            ));
        }
        Err(status) => status,
    };

    assert_matching_status_code(
        &zinder_status,
        &reference_status,
        Code::InvalidArgument,
        "SendTransaction",
        "empty payload",
    );
    assert_eq!(zinder_status.message(), reference_status.message());
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn ascending_range_across_tip_matches_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let common_tip = common_latest_height(&mut zinder, &mut reference).await?;
    let start_height = common_tip.saturating_sub(5).max(1);
    let end_height = common_tip.saturating_add(300);
    let request = || BlockRange {
        start: Some(BlockId {
            height: start_height,
            hash: Vec::new(),
        }),
        end: Some(BlockId {
            height: end_height,
            hash: Vec::new(),
        }),
        pool_types: Vec::new(),
    };

    let (zinder_blocks, zinder_end) =
        drain_blocks(zinder.get_block_range(request()).await?.into_inner()).await;
    let (reference_blocks, reference_end) =
        drain_blocks(reference.get_block_range(request()).await?.into_inner()).await;

    let zinder_status =
        zinder_end.ok_or_else(|| eyre!("Zinder across-tip range ended OK unexpectedly"))?;
    let reference_status =
        reference_end.ok_or_else(|| eyre!("reference across-tip range ended OK unexpectedly"))?;
    assert_matching_status_code(
        &zinder_status,
        &reference_status,
        Code::OutOfRange,
        "GetBlockRange",
        "ascending across tip",
    );
    for (server, blocks) in [("Zinder", &zinder_blocks), ("reference", &reference_blocks)] {
        ensure!(
            blocks.first().map(|block| block.height) == Some(start_height)
                && blocks
                    .last()
                    .is_some_and(|block| block.height >= common_tip),
            "{server} across-tip blocks did not cover {start_height}..={common_tip}"
        );
        for (offset, block) in (0_u64..).zip(blocks.iter()) {
            ensure!(
                block.height == start_height + offset,
                "{server} sent height {} where {} was due",
                block.height,
                start_height + offset
            );
        }
        for pair in blocks.windows(2) {
            if let [earlier, later] = pair {
                ensure!(
                    later.prev_hash == earlier.hash,
                    "{server} block {} does not link to block {}",
                    later.height,
                    earlier.height
                );
            }
        }
    }
    // Both servers answer from the same node, so the blocks both sent agree.
    for (zinder_block, reference_block) in zinder_blocks.iter().zip(reference_blocks.iter()) {
        ensure!(
            zinder_block.hash == reference_block.hash,
            "block {} hash differs between Zinder and the reference",
            zinder_block.height
        );
    }
    Ok(())
}

/// Drains a block-range stream, returning every block and the status that
/// ended it, if any.
async fn drain_blocks(
    mut stream: tonic::Streaming<lightwalletd::CompactBlock>,
) -> (Vec<lightwalletd::CompactBlock>, Option<Status>) {
    let mut blocks = Vec::new();
    loop {
        match stream.message().await {
            Ok(Some(block)) => blocks.push(block),
            Ok(None) => return (blocks, None),
            Err(status) => return (blocks, Some(status)),
        }
    }
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn descending_range_above_tip_fails_up_front_like_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let common_tip = common_latest_height(&mut zinder, &mut reference).await?;
    let start_height = common_tip.saturating_add(5);
    let end_height = common_tip.saturating_sub(5).max(1);
    let request = || BlockRange {
        start: Some(BlockId {
            height: start_height,
            hash: Vec::new(),
        }),
        end: Some(BlockId {
            height: end_height,
            hash: Vec::new(),
        }),
        pool_types: Vec::new(),
    };

    let mut up_front_statuses = Vec::new();
    for (server, client) in [("Zinder", &mut zinder), ("reference", &mut reference)] {
        let (blocks, ending) = match client.get_block_range(request()).await {
            Ok(response) => drain_blocks(response.into_inner()).await,
            Err(status) => (Vec::new(), Some(status)),
        };
        ensure!(
            blocks.is_empty(),
            "{server} sent {} block(s) before failing a descending range above the tip",
            blocks.len()
        );
        up_front_statuses
            .push(ending.ok_or_else(|| eyre!("{server} descending range above the tip ended OK"))?);
    }
    let [zinder_status, reference_status] = <[Status; 2]>::try_from(up_front_statuses)
        .map_err(|_| eyre!("expected one status per server"))?;
    assert_matching_status_code(
        &zinder_status,
        &reference_status,
        Code::OutOfRange,
        "GetBlockRange",
        "descending starting above tip",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn standard_fee_matches_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let zinder_fee = zinder.get_standard_fee(Empty {}).await?.into_inner();
    let reference_fee = reference.get_standard_fee(Empty {}).await?.into_inner();

    assert_eq!(
        zinder_fee, reference_fee,
        "GetStandardFee fee and estimator version diverge across shims",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn accepted_send_transaction_surfaces_in_non_empty_mempool_methods() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let target_height = common_latest_height(&mut zinder, &mut reference)
        .await?
        .saturating_add(1);
    let (broadcast_txid, raw_transaction) =
        broadcast_parity_transparent_spend(&env, &mut zinder, target_height).await?;

    let expected = accepted_mempool_transaction(
        &mut reference,
        broadcast_txid,
        &raw_transaction,
        "reference",
    )
    .await?;
    let observed =
        accepted_mempool_transaction(&mut zinder, broadcast_txid, &raw_transaction, "Zinder")
            .await?;
    assert_eq!(
        observed, expected,
        "transparent mempool CompactTx diverged after accepted send"
    );
    if let Some(addr) = optional_env("ZINDER_TEST_LIGHT_WALLET_RETAINED_ADDR")? {
        let mut retained = CompactTxStreamerClient::new(Endpoint::new(addr)?.connect().await?);
        let observed = accepted_mempool_transaction(
            &mut retained,
            broadcast_txid,
            &raw_transaction,
            "retained light-wallet",
        )
        .await?;
        assert_eq!(
            observed, expected,
            "retained light-wallet mempool CompactTx diverged"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
#[allow(
    deprecated,
    reason = "GetBlockNullifiers is deprecated in the lightwalletd contract but the single-block redaction parity must still hold for the wallets that call it."
)]
async fn block_nullifiers_retain_the_same_transactions_and_nullifiers_as_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    for height in [1, 6, FIRST_TRANSPARENT_MINER_HEIGHT] {
        let request = BlockId {
            height,
            hash: Vec::new(),
        };
        let zinder_block = zinder
            .get_block_nullifiers(request.clone())
            .await?
            .into_inner();
        let reference_block = reference.get_block_nullifiers(request).await?.into_inner();
        assert_nullifier_compact_block_matches(&zinder_block, &reference_block)?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
#[allow(
    deprecated,
    reason = "GetBlockRangeNullifiers is deprecated in the lightwalletd contract but the redaction parity must still hold for the wallets that call it."
)]
async fn block_range_nullifiers_match_reference_for_default_and_ironwood_pools() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    for pool in [None, Some(lightwalletd::PoolType::Ironwood)] {
        let request = miner_prefix_request(pool);
        let zinder_blocks = drain_block_range(
            zinder
                .get_block_range_nullifiers(request.clone())
                .await?
                .into_inner(),
        )
        .await?;
        let reference_blocks = drain_block_range(
            reference
                .get_block_range_nullifiers(request)
                .await?
                .into_inner(),
        )
        .await?;
        assert_miner_prefix_heights(&reference_blocks, pool)?;
        assert_nullifier_range_matches(&zinder_blocks, &reference_blocks)?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
#[allow(
    deprecated,
    reason = "GetBlockNullifiers is deprecated in the lightwalletd contract but future-height error parity must still hold for wallets that call it."
)]
async fn future_block_errors_match_reference_for_single_block_methods() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let future_height = future_height_above_both_shims(&mut zinder, &mut reference).await?;
    let future_height_case = format!("future height {future_height}");
    let request = || BlockId {
        height: future_height,
        hash: Vec::new(),
    };

    let zinder_block_status = error_status(
        zinder.get_block(request()).await,
        "Zinder GetBlock",
        &future_height_case,
    )?;
    let reference_block_status = error_status(
        reference.get_block(request()).await,
        "reference GetBlock",
        &future_height_case,
    )?;
    assert_matching_status_code(
        &zinder_block_status,
        &reference_block_status,
        Code::OutOfRange,
        "GetBlock",
        &future_height_case,
    );

    let zinder_nullifiers_status = error_status(
        zinder.get_block_nullifiers(request()).await,
        "Zinder GetBlockNullifiers",
        &future_height_case,
    )?;
    let reference_nullifiers_status = error_status(
        reference.get_block_nullifiers(request()).await,
        "reference GetBlockNullifiers",
        &future_height_case,
    )?;
    assert_matching_status_code(
        &zinder_nullifiers_status,
        &reference_nullifiers_status,
        Code::OutOfRange,
        "GetBlockNullifiers",
        &future_height_case,
    );

    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
#[allow(
    deprecated,
    reason = "GetBlockRangeNullifiers is deprecated in the lightwalletd contract but future-height error parity must still hold for wallets that call it."
)]
async fn future_block_errors_match_reference_for_range_methods() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let future_height = future_height_above_both_shims(&mut zinder, &mut reference).await?;
    let future_height_case = format!("future height {future_height}");
    let request = || BlockRange {
        start: Some(BlockId {
            height: future_height,
            hash: Vec::new(),
        }),
        end: Some(BlockId {
            height: future_height,
            hash: Vec::new(),
        }),
        pool_types: Vec::new(),
    };

    let zinder_range_status = stream_error_status(
        zinder.get_block_range(request()).await,
        "Zinder GetBlockRange",
        &future_height_case,
    )
    .await?;
    let reference_range_status = stream_error_status(
        reference.get_block_range(request()).await,
        "reference GetBlockRange",
        &future_height_case,
    )
    .await?;
    assert_matching_status_code(
        &zinder_range_status,
        &reference_range_status,
        Code::OutOfRange,
        "GetBlockRange",
        &future_height_case,
    );

    let zinder_nullifiers_status = stream_error_status(
        zinder.get_block_range_nullifiers(request()).await,
        "Zinder GetBlockRangeNullifiers",
        &future_height_case,
    )
    .await?;
    let reference_nullifiers_status = stream_error_status(
        reference.get_block_range_nullifiers(request()).await,
        "reference GetBlockRangeNullifiers",
        &future_height_case,
    )
    .await?;
    assert_matching_status_code(
        &zinder_nullifiers_status,
        &reference_nullifiers_status,
        Code::OutOfRange,
        "GetBlockRangeNullifiers",
        &future_height_case,
    );

    Ok(())
}

/// Heights compared with the reference, most of them between construction
/// checkpoints, where Zinder reconstructs the tree state from stored compact
/// blocks while lightwalletd asks its node.
const TREE_STATE_PARITY_HEIGHTS: [u64; 9] = [1, 2, 57, 99, 100, 101, 149, 199, 250];

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn tree_state_matches_reference_before_sapling_activation() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let reference_info = reference.get_lightd_info(Empty {}).await?.into_inner();
    let activation = reference_info.sapling_activation_height;
    ensure!(
        activation > 1,
        "the Sapling boundary fixture needs a positive pre-Sapling height"
    );
    let height = activation - 1;
    let by_height = BlockId {
        height,
        hash: Vec::new(),
    };
    let block = zinder.get_block(by_height.clone()).await?.into_inner();
    let by_hash = BlockId {
        height: 0,
        hash: block.hash.into_iter().rev().collect(),
    };
    let rejection = |status: &Status| (status.code(), status.message().to_owned());
    for (selector, request) in [("height", by_height), ("hash", by_hash)] {
        let zinder_result = zinder.get_tree_state(request.clone()).await;
        let reference_result = reference.get_tree_state(request).await;
        tracing::info!(
            selector,
            height,
            zinder = ?zinder_result.as_ref().map(tonic::Response::get_ref).map_err(rejection),
            reference = ?reference_result.as_ref().map(tonic::Response::get_ref).map_err(rejection),
            "GetTreeState immediately before Sapling activation",
        );
        let zinder_status = error_status(zinder_result, "Zinder GetTreeState", selector)?;
        let reference_status = error_status(reference_result, "reference GetTreeState", selector)?;
        assert_matching_status_code(
            &zinder_status,
            &reference_status,
            Code::InvalidArgument,
            "GetTreeState before Sapling activation",
            selector,
        );
        assert_eq!(zinder_status.message(), reference_status.message());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn tree_state_matches_reference_between_checkpoints() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let zinder_tip = zinder.get_latest_block(ChainSpec {}).await?.into_inner();
    let reference_tip = reference.get_latest_block(ChainSpec {}).await?.into_inner();
    let shared_tip = zinder_tip.height.min(reference_tip.height);

    let activation = reference
        .get_lightd_info(Empty {})
        .await?
        .into_inner()
        .sapling_activation_height;
    let heights = TREE_STATE_PARITY_HEIGHTS.into_iter().chain([activation]);
    for height in heights
        .filter(|height| *height > 0 && *height >= activation)
        .filter(|height| *height <= shared_tip)
    {
        let request = || BlockId {
            height,
            hash: Vec::new(),
        };
        let zinder_tree_state = zinder.get_tree_state(request()).await?.into_inner();
        let reference_tree_state = reference.get_tree_state(request()).await?.into_inner();
        assert_tree_state_identity_matches(&zinder_tree_state, &reference_tree_state);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn tree_state_by_hash_matches_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let height = common_latest_height(&mut zinder, &mut reference).await?;
    let height_request = BlockId {
        height,
        hash: Vec::new(),
    };
    let by_height = reference
        .get_tree_state(height_request.clone())
        .await?
        .into_inner();
    let zinder_by_height = zinder.get_tree_state(height_request).await?.into_inner();
    let by_hash = BlockId {
        height: 0,
        hash: hex::decode(&by_height.hash)?,
    };
    let reference_state = reference
        .get_tree_state(by_hash.clone())
        .await?
        .into_inner();
    let zinder_state = zinder.get_tree_state(by_hash).await?.into_inner();
    assert_eq!(reference_state, by_height);
    assert_eq!(zinder_state, zinder_by_height);
    assert_tree_state_identity_matches(&zinder_state, &reference_state);

    let height_with_unrelated_hash = BlockId {
        height,
        hash: vec![0xff; 32],
    };
    assert_eq!(
        reference
            .get_tree_state(height_with_unrelated_hash.clone())
            .await?
            .into_inner(),
        by_height
    );
    assert_eq!(
        zinder
            .get_tree_state(height_with_unrelated_hash)
            .await?
            .into_inner(),
        zinder_by_height
    );

    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn unknown_tree_state_queries_match_reference_status() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    for (case, request) in [
        (
            "unspecified zero block identifier",
            BlockId {
                height: 0,
                hash: Vec::new(),
            },
        ),
        (
            "unknown block hash",
            BlockId {
                height: 0,
                hash: vec![0xff; 32],
            },
        ),
        (
            "future block height",
            BlockId {
                height: future_height_above_both_shims(&mut zinder, &mut reference).await?,
                hash: Vec::new(),
            },
        ),
    ] {
        let zinder_status = error_status(
            zinder.get_tree_state(request.clone()).await,
            "Zinder GetTreeState",
            case,
        )?;
        let reference_status = error_status(
            reference.get_tree_state(request).await,
            "reference GetTreeState",
            case,
        )?;
        assert_matching_status_code(
            &zinder_status,
            &reference_status,
            Code::InvalidArgument,
            "GetTreeState",
            case,
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn latest_tree_state_matches_reference_when_tip_matches() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let zinder_tree_state = zinder.get_latest_tree_state(Empty {}).await?.into_inner();
    let reference_tree_state = reference
        .get_latest_tree_state(Empty {})
        .await?
        .into_inner();

    assert_network_label_matches(
        &zinder_tree_state.network,
        &reference_tree_state.network,
        "latest tree-state network labels diverge",
    );
    let height_difference = zinder_tree_state
        .height
        .abs_diff(reference_tree_state.height);
    assert!(
        height_difference <= 1,
        "latest tree-state heights drifted: zinder={} reference={}",
        zinder_tree_state.height,
        reference_tree_state.height,
    );
    if zinder_tree_state.height == reference_tree_state.height {
        assert_tree_state_identity_matches(&zinder_tree_state, &reference_tree_state);
    }
    Ok(())
}

/// Asserts Sapling/Orchard subtree roots agree across shims, byte for byte.
///
/// On the default regtest premine (tens of blocks), both sides return an
/// empty list: a shielded subtree completes only after `2^16` notes, far
/// beyond what a parity CI run mines. An empty-vs-empty pass here proves the
/// two shims agree there is nothing to report, not that a non-empty root
/// round-trips correctly. Non-empty coverage needs a testnet/mainnet-scale
/// fixture, not a regtest one.
#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn subtree_roots_match_reference_for_supported_pools() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    for protocol in [
        lightwalletd::ShieldedProtocol::Sapling,
        lightwalletd::ShieldedProtocol::Orchard,
    ] {
        let request = || lightwalletd::GetSubtreeRootsArg {
            start_index: 0,
            shielded_protocol: protocol as i32,
            max_entries: 100,
        };
        let zinder_roots =
            drain_subtree_roots(zinder.get_subtree_roots(request()).await?.into_inner()).await?;
        let reference_roots =
            drain_subtree_roots(reference.get_subtree_roots(request()).await?.into_inner()).await?;

        assert_eq!(
            zinder_roots, reference_roots,
            "{protocol:?} subtree roots diverge across shims",
        );
    }

    Ok(())
}

/// Asserts the mempool compact-transaction snapshot agrees across shims
/// after ordering normalization.
///
/// Neither shim seeds a mempool transaction, so on a quiescent regtest
/// fixture both sides are typically empty: this proves the two shims agree
/// there is nothing pending, not that a non-empty snapshot round-trips
/// correctly. Non-empty coverage needs a broadcast helper (see
/// `zinder-testkit::TransparentTestKey`, already used by `zinder-ingest`'s
/// live broadcast-cycle test).
///
/// If a mempool transaction does exist at call time, this issues two
/// separate unary calls (Zinder, then reference) against the same live
/// node mempool; a transaction entering or leaving between the two calls
/// would read as a false parity failure. Low risk against the pinned,
/// otherwise-idle regtest fixture; do not point this test at a node with
/// organic traffic.
#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn mempool_tx_snapshot_matches_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let request = || lightwalletd::GetMempoolTxRequest {
        exclude_txid_suffixes: Vec::new(),
        pool_types: Vec::new(),
    };
    let zinder_mempool =
        drain_compact_transactions(zinder.get_mempool_tx(request()).await?.into_inner()).await?;
    let reference_mempool =
        drain_compact_transactions(reference.get_mempool_tx(request()).await?.into_inner()).await?;

    assert_eq!(
        normalize_compact_transactions(&zinder_mempool),
        normalize_compact_transactions(&reference_mempool),
        "mempool compact transaction snapshots diverge",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn mempool_tx_invalid_requests_match_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    let oversized_suffix_request = || lightwalletd::GetMempoolTxRequest {
        exclude_txid_suffixes: vec![vec![0; 33]],
        pool_types: Vec::new(),
    };
    let zinder_suffix_status = error_status(
        zinder.get_mempool_tx(oversized_suffix_request()).await,
        "Zinder GetMempoolTx",
        "oversized excluded txid suffix",
    )?;
    let reference_suffix_status = error_status(
        reference.get_mempool_tx(oversized_suffix_request()).await,
        "reference GetMempoolTx",
        "oversized excluded txid suffix",
    )?;
    assert_matching_status_code(
        &zinder_suffix_status,
        &reference_suffix_status,
        Code::InvalidArgument,
        "GetMempoolTx",
        "oversized excluded txid suffix",
    );

    let invalid_pool_request = || lightwalletd::GetMempoolTxRequest {
        exclude_txid_suffixes: Vec::new(),
        pool_types: vec![lightwalletd::PoolType::Invalid as i32],
    };
    let zinder_pool_status = error_status(
        zinder.get_mempool_tx(invalid_pool_request()).await,
        "Zinder GetMempoolTx",
        "invalid pool type",
    )?;
    let reference_pool_status = error_status(
        reference.get_mempool_tx(invalid_pool_request()).await,
        "reference GetMempoolTx",
        "invalid pool type",
    )?;
    assert_matching_status_code(
        &zinder_pool_status,
        &reference_pool_status,
        Code::InvalidArgument,
        "GetMempoolTx",
        "invalid pool type",
    );

    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn ping_is_refused_on_both_shims() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };

    // The reference runs without `--ping-very-insecure`, its default.
    let zinder_code = zinder
        .ping(lightwalletd::Duration { interval_us: 0 })
        .await
        .err()
        .map(|status| status.code());
    let reference_code = reference
        .ping(lightwalletd::Duration { interval_us: 0 })
        .await
        .err()
        .map(|status| status.code());

    assert_eq!(zinder_code, Some(Code::FailedPrecondition));
    assert_eq!(
        zinder_code, reference_code,
        "Ping status diverges across shims"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn address_utxos_match_reference_for_miner_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = parity_transparent_address()?;

    let request = || lightwalletd::GetAddressUtxosArg {
        addresses: vec![address.clone()],
        start_height: 1,
        max_entries: 100,
    };
    let zinder_list = zinder.get_address_utxos(request()).await?.into_inner();
    let reference_list = reference.get_address_utxos(request()).await?.into_inner();
    let zinder_stream = drain_address_utxos(
        zinder
            .get_address_utxos_stream(request())
            .await?
            .into_inner(),
    )
    .await?;
    let reference_stream = drain_address_utxos(
        reference
            .get_address_utxos_stream(request())
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(
        zinder_list.address_utxos, zinder_stream,
        "Zinder GetAddressUtxos list and stream diverge",
    );
    assert_eq!(
        reference_list.address_utxos, reference_stream,
        "reference GetAddressUtxos list and stream diverge",
    );
    assert_eq!(
        normalize_address_utxos(&zinder_stream),
        normalize_address_utxos(&reference_stream),
        "transparent UTXOs diverge for miner address {address}",
    );
    assert!(
        !zinder_stream.is_empty(),
        "miner address {address} should have transparent UTXOs after regtest mining",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn address_utxos_respect_max_entries_for_miner_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = parity_transparent_address()?;

    let request = |max_entries| lightwalletd::GetAddressUtxosArg {
        addresses: vec![address.clone()],
        start_height: 1,
        max_entries,
    };
    let baseline = reference.get_address_utxos(request(0)).await?.into_inner();
    let first = baseline
        .address_utxos
        .first()
        .ok_or_else(|| eyre!("miner address {address} has no confirmed outputs"))?;
    let height = first.height;
    let first_height: Vec<_> = baseline
        .address_utxos
        .into_iter()
        .filter(|reply| reply.height == height)
        .collect();
    let count = u32::try_from(first_height.len())?;

    if count > 1 {
        let unary = zinder
            .get_address_utxos(request(1))
            .await
            .err()
            .ok_or_else(|| eyre!("admitted an oversized first height"))?;
        let streaming =
            match zinder.get_address_utxos_stream(request(1)).await {
                Ok(response) => response.into_inner().message().await.err().ok_or_else(|| {
                    eyre!("oversized first height did not fail before sending rows")
                })?,
                Err(status) => status,
            };
        for status in [unary, streaming] {
            assert_eq!(status.code(), Code::FailedPrecondition);
            let details = status.get_error_details();
            let detail = details
                .error_info()
                .ok_or_else(|| eyre!("missing pagination detail"))?;
            assert_eq!(detail.reason, "MAX_ENTRIES_EXCEEDED_AT_HEIGHT");
            assert_eq!(detail.domain, "cash.z.wallet.sdk.rpc");
            assert_eq!(detail.metadata.get("height"), Some(&height.to_string()));
            assert_eq!(detail.metadata.get("count"), Some(&count.to_string()));
        }
    }
    let unary = zinder.get_address_utxos(request(count)).await?.into_inner();
    let streamed = drain_address_utxos(
        zinder
            .get_address_utxos_stream(request(count))
            .await?
            .into_inner(),
    )
    .await?;
    assert_eq!(unary.address_utxos, streamed);
    assert_eq!(
        normalize_address_utxos(&streamed),
        normalize_address_utxos(&first_height)
    );
    Ok(())
}

/// `maxEntries = 0` means every UTXO in lightwalletd, not a server default.
#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn address_utxos_with_zero_max_entries_match_reference_for_miner_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = parity_transparent_address()?;
    let request = || lightwalletd::GetAddressUtxosArg {
        addresses: vec![address.clone()],
        start_height: 0,
        max_entries: 0,
    };

    let zinder_list = zinder.get_address_utxos(request()).await?.into_inner();
    let reference_list = reference.get_address_utxos(request()).await?.into_inner();
    let zinder_stream = drain_address_utxos(
        zinder
            .get_address_utxos_stream(request())
            .await?
            .into_inner(),
    )
    .await?;
    let reference_stream = drain_address_utxos(
        reference
            .get_address_utxos_stream(request())
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(zinder_list.address_utxos, zinder_stream);
    assert_eq!(reference_list.address_utxos, reference_stream);
    assert_eq!(
        normalize_address_utxos(&zinder_stream),
        normalize_address_utxos(&reference_stream),
        "unbounded transparent UTXOs diverge for miner address {address}",
    );
    assert!(
        !zinder_stream.is_empty(),
        "miner address {address} should have transparent UTXOs after regtest mining",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn address_utxos_match_reference_for_unused_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = unused_parity_transparent_address();

    let utxo_request = || lightwalletd::GetAddressUtxosArg {
        addresses: vec![address.clone()],
        start_height: 1,
        max_entries: 100,
    };
    let zinder_utxo_list = zinder.get_address_utxos(utxo_request()).await?.into_inner();
    let reference_utxo_list = reference
        .get_address_utxos(utxo_request())
        .await?
        .into_inner();
    let zinder_utxo_stream = drain_address_utxos(
        zinder
            .get_address_utxos_stream(utxo_request())
            .await?
            .into_inner(),
    )
    .await?;
    let reference_utxo_stream = drain_address_utxos(
        reference
            .get_address_utxos_stream(utxo_request())
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(
        zinder_utxo_list.address_utxos,
        [] as [zinder_proto::compat::lightwalletd::GetAddressUtxosReply; 0]
    );
    assert_eq!(
        reference_utxo_list.address_utxos,
        [] as [zinder_proto::compat::lightwalletd::GetAddressUtxosReply; 0]
    );
    assert_eq!(
        zinder_utxo_stream,
        [] as [zinder_proto::compat::lightwalletd::GetAddressUtxosReply; 0]
    );
    assert_eq!(
        reference_utxo_stream,
        [] as [zinder_proto::compat::lightwalletd::GetAddressUtxosReply; 0]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn taddress_history_matches_reference_for_unused_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = unused_parity_transparent_address();
    let visible_tip_block = zinder.get_latest_block(ChainSpec {}).await?.into_inner();

    let history_request = || lightwalletd::TransparentAddressBlockFilter {
        address: address.clone(),
        range: Some(BlockRange {
            start: Some(BlockId {
                height: 1,
                hash: Vec::new(),
            }),
            end: Some(BlockId {
                height: visible_tip_block.height,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        }),
    };
    let zinder_txids = drain_raw_transactions(
        zinder
            .get_taddress_txids(history_request())
            .await?
            .into_inner(),
    )
    .await?;
    let reference_txids = drain_raw_transactions(
        reference
            .get_taddress_txids(history_request())
            .await?
            .into_inner(),
    )
    .await?;
    let zinder_transactions = drain_raw_transactions(
        zinder
            .get_taddress_transactions(history_request())
            .await?
            .into_inner(),
    )
    .await?;
    let reference_transactions = drain_raw_transactions(
        reference
            .get_taddress_transactions(history_request())
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(
        zinder_txids,
        [] as [zinder_proto::compat::lightwalletd::RawTransaction; 0]
    );
    assert_eq!(
        reference_txids,
        [] as [zinder_proto::compat::lightwalletd::RawTransaction; 0]
    );
    assert_eq!(
        zinder_transactions,
        [] as [zinder_proto::compat::lightwalletd::RawTransaction; 0]
    );
    assert_eq!(
        reference_transactions,
        [] as [zinder_proto::compat::lightwalletd::RawTransaction; 0]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn taddress_balance_matches_reference_for_unused_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = unused_parity_transparent_address();

    let zinder_balance = zinder
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![address.clone()],
        })
        .await?
        .into_inner();
    let reference_balance = reference
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![address.clone()],
        })
        .await?
        .into_inner();
    let zinder_stream_balance = zinder
        .get_taddress_balance_stream(tokio_stream::iter(vec![lightwalletd::Address {
            address: address.clone(),
        }]))
        .await?
        .into_inner();
    let reference_stream_balance = reference
        .get_taddress_balance_stream(tokio_stream::iter(vec![lightwalletd::Address {
            address: address.clone(),
        }]))
        .await?
        .into_inner();

    assert_eq!(zinder_balance, reference_balance);
    assert_eq!(zinder_balance, zinder_stream_balance);
    assert_eq!(reference_balance, reference_stream_balance);
    assert_eq!(zinder_balance.value_zat, 0);
    Ok(())
}

/// Open-ended and oversized history ranges read to the tip, like lightwalletd.
///
/// lightwalletd reads an absent or zero `range.end` as the tip, and Zebra
/// clamps an end above its tip. lightwalletd rejects a span wider than
/// 10,000,000 blocks, such as the `end = u64::MAX` that `WebZjs` sends, where
/// Zinder clamps it to the tip.
#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
#[allow(
    clippy::too_many_lines,
    reason = "Each open-ended range shape is compared against the same shared-tip baseline in one flow."
)]
async fn taddress_history_with_open_or_oversized_end_matches_reference_for_miner_address()
-> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = parity_transparent_address()?;
    let tip_height = common_latest_height(&mut zinder, &mut reference).await?;
    let reference_tip = reference.get_latest_block(ChainSpec {}).await?.into_inner();
    if reference_tip.height != tip_height {
        return Err(eyre!(
            "open-ended history parity needs one shared tip: zinder={tip_height} reference={}",
            reference_tip.height,
        ));
    }
    let request = |end_height: Option<u64>| lightwalletd::TransparentAddressBlockFilter {
        address: address.clone(),
        range: Some(BlockRange {
            start: Some(BlockId {
                height: 1,
                hash: Vec::new(),
            }),
            end: end_height.map(|height| BlockId {
                height,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        }),
    };
    let tip_bounded = normalize_raw_transactions(
        &drain_raw_transactions(
            zinder
                .get_taddress_txids(request(Some(tip_height)))
                .await?
                .into_inner(),
        )
        .await?,
    );
    assert!(
        !tip_bounded.is_empty(),
        "miner address {address} should have transparent history after regtest mining",
    );

    for end_height in [None, Some(0), Some(tip_height.saturating_add(1_000))] {
        let zinder_txids = drain_raw_transactions(
            zinder
                .get_taddress_txids(request(end_height))
                .await?
                .into_inner(),
        )
        .await?;
        let reference_txids = drain_raw_transactions(
            reference
                .get_taddress_txids(request(end_height))
                .await?
                .into_inner(),
        )
        .await?;
        let zinder_transactions = drain_raw_transactions(
            zinder
                .get_taddress_transactions(request(end_height))
                .await?
                .into_inner(),
        )
        .await?;
        let reference_transactions = drain_raw_transactions(
            reference
                .get_taddress_transactions(request(end_height))
                .await?
                .into_inner(),
        )
        .await?;

        assert_eq!(
            normalize_raw_transactions(&zinder_txids),
            normalize_raw_transactions(&reference_txids),
            "GetTaddressTxids diverges for end {end_height:?}",
        );
        assert_eq!(
            normalize_raw_transactions(&zinder_transactions),
            normalize_raw_transactions(&reference_transactions),
            "GetTaddressTransactions diverges for end {end_height:?}",
        );
        assert_eq!(
            normalize_raw_transactions(&zinder_txids),
            tip_bounded,
            "end {end_height:?} must read to the tip",
        );
    }

    let zinder_unbounded = drain_raw_transactions(
        zinder
            .get_taddress_txids(request(Some(u64::MAX)))
            .await?
            .into_inner(),
    )
    .await?;
    assert_eq!(normalize_raw_transactions(&zinder_unbounded), tip_bounded);
    let reference_status = stream_error_status(
        reference.get_taddress_txids(request(Some(u64::MAX))).await,
        "reference GetTaddressTxids",
        "end = u64::MAX",
    )
    .await?;
    assert_eq!(
        reference_status.code(),
        Code::InvalidArgument,
        "the pinned reference rejects a span above 10,000,000 blocks: {reference_status:?}",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn taddress_history_matches_reference_for_miner_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = parity_transparent_address()?;

    let visible_tip_block = zinder.get_latest_block(ChainSpec {}).await?.into_inner();
    let request = || lightwalletd::TransparentAddressBlockFilter {
        address: address.clone(),
        range: Some(BlockRange {
            start: Some(BlockId {
                height: 1,
                hash: Vec::new(),
            }),
            end: Some(BlockId {
                height: visible_tip_block.height,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        }),
    };
    let zinder_txids =
        drain_raw_transactions(zinder.get_taddress_txids(request()).await?.into_inner()).await?;
    let reference_txids =
        drain_raw_transactions(reference.get_taddress_txids(request()).await?.into_inner()).await?;
    let zinder_transactions = drain_raw_transactions(
        zinder
            .get_taddress_transactions(request())
            .await?
            .into_inner(),
    )
    .await?;
    let reference_transactions = drain_raw_transactions(
        reference
            .get_taddress_transactions(request())
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(
        normalize_raw_transactions(&zinder_txids),
        normalize_raw_transactions(&reference_txids),
        "GetTaddressTxids diverges for miner address {address}",
    );
    assert_eq!(
        normalize_raw_transactions(&zinder_transactions),
        normalize_raw_transactions(&reference_transactions),
        "GetTaddressTransactions diverges for miner address {address}",
    );
    assert!(
        !zinder_txids.is_empty(),
        "miner address {address} should have transparent history after regtest mining",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn taddress_balance_matches_reference_for_miner_address() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let address = parity_transparent_address()?;

    let zinder_balance = zinder
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![address.clone()],
        })
        .await?
        .into_inner();
    let reference_balance = reference
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![address.clone()],
        })
        .await?
        .into_inner();
    let zinder_stream_balance = zinder
        .get_taddress_balance_stream(tokio_stream::iter(vec![lightwalletd::Address {
            address: address.clone(),
        }]))
        .await?
        .into_inner();
    let reference_stream_balance = reference
        .get_taddress_balance_stream(tokio_stream::iter(vec![lightwalletd::Address {
            address: address.clone(),
        }]))
        .await?
        .into_inner();

    assert_eq!(
        zinder_balance, zinder_stream_balance,
        "Zinder t-address balance unary and stream methods diverge",
    );
    assert_eq!(
        reference_balance, reference_stream_balance,
        "reference t-address balance unary and stream methods diverge",
    );
    assert_eq!(
        zinder_balance, reference_balance,
        "t-address balance diverges for miner address {address}",
    );
    Ok(())
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn multi_address_transparent_queries_match_reference() -> Result<()> {
    let _guard = init();
    let Some(_env) = require_live()? else {
        return Ok(());
    };
    let Some((mut zinder, mut reference)) = open_parity_clients().await? else {
        return Ok(());
    };
    let miner_address = parity_transparent_address()?;
    let unused_address = unused_parity_transparent_address();
    let addresses = || vec![miner_address.clone(), unused_address.clone()];

    let utxo_request = || lightwalletd::GetAddressUtxosArg {
        addresses: addresses(),
        start_height: 1,
        max_entries: 100,
    };
    let zinder_utxos = zinder.get_address_utxos(utxo_request()).await?.into_inner();
    let reference_utxos = reference
        .get_address_utxos(utxo_request())
        .await?
        .into_inner();
    assert_eq!(
        normalize_address_utxos(&zinder_utxos.address_utxos),
        normalize_address_utxos(&reference_utxos.address_utxos),
        "multi-address transparent UTXOs diverge",
    );

    let zinder_balance = zinder
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: addresses(),
        })
        .await?
        .into_inner();
    let reference_balance = reference
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: addresses(),
        })
        .await?
        .into_inner();
    let zinder_stream_balance = zinder
        .get_taddress_balance_stream(tokio_stream::iter(
            addresses()
                .into_iter()
                .map(|address| lightwalletd::Address { address }),
        ))
        .await?
        .into_inner();
    let reference_stream_balance = reference
        .get_taddress_balance_stream(tokio_stream::iter(
            addresses()
                .into_iter()
                .map(|address| lightwalletd::Address { address }),
        ))
        .await?
        .into_inner();

    assert_eq!(
        zinder_balance, reference_balance,
        "multi-address transparent balances diverge",
    );
    assert_eq!(
        zinder_balance, zinder_stream_balance,
        "Zinder multi-address balance unary and stream methods diverge",
    );
    assert_eq!(
        reference_balance, reference_stream_balance,
        "reference multi-address balance unary and stream methods diverge",
    );
    Ok(())
}

fn assert_compact_block_identity_matches(
    zinder_block: &lightwalletd::CompactBlock,
    reference_block: &lightwalletd::CompactBlock,
) {
    assert_eq!(
        zinder_block.height, reference_block.height,
        "compact block heights diverge",
    );
    assert_eq!(
        zinder_block.hash, reference_block.hash,
        "compact block hashes diverge at height {}",
        zinder_block.height,
    );
    assert_eq!(
        zinder_block.prev_hash, reference_block.prev_hash,
        "compact block prev_hash diverges at height {}",
        zinder_block.height,
    );
    assert_eq!(
        zinder_block.vtx.len(),
        reference_block.vtx.len(),
        "compact transaction count diverges at height {}",
        zinder_block.height,
    );
    for (zinder_tx, reference_tx) in zinder_block.vtx.iter().zip(reference_block.vtx.iter()) {
        assert_eq!(
            zinder_tx.txid, reference_tx.txid,
            "compact transaction ids diverge at height {}",
            zinder_block.height,
        );
    }
}

/// Compares a network label, allowing the one known difference: the
/// reference labels Regtest `regtest` where Zinder reports `test`. The
/// differential suite tracks that difference on `GetLightdInfo`.
fn assert_network_label_matches(zinder_label: &str, reference_label: &str, message: &str) {
    if zinder_label == "test" && reference_label == "regtest" {
        return;
    }
    assert_eq!(zinder_label, reference_label, "{message}");
}

fn assert_tree_state_identity_matches(
    zinder_tree_state: &lightwalletd::TreeState,
    reference_tree_state: &lightwalletd::TreeState,
) {
    assert_network_label_matches(
        &zinder_tree_state.network,
        &reference_tree_state.network,
        "tree-state network labels diverge",
    );
    assert_eq!(
        zinder_tree_state.height, reference_tree_state.height,
        "tree-state heights diverge",
    );
    assert_eq!(
        zinder_tree_state.hash, reference_tree_state.hash,
        "tree-state hashes diverge at height {}",
        zinder_tree_state.height,
    );
    assert_eq!(
        zinder_tree_state.time, reference_tree_state.time,
        "tree-state times diverge at height {}",
        zinder_tree_state.height,
    );
    assert_tree_field_matches_when_reference_has_value(
        "saplingTree",
        &zinder_tree_state.sapling_tree,
        &reference_tree_state.sapling_tree,
        zinder_tree_state.height,
    );
    assert_tree_field_matches_when_reference_has_value(
        "orchardTree",
        &zinder_tree_state.orchard_tree,
        &reference_tree_state.orchard_tree,
        zinder_tree_state.height,
    );
    assert_tree_field_matches_when_reference_has_value(
        "ironwoodTree",
        &zinder_tree_state.ironwood_tree,
        &reference_tree_state.ironwood_tree,
        zinder_tree_state.height,
    );
}

fn assert_tree_field_matches_when_reference_has_value(
    field_name: &'static str,
    zinder_value: &str,
    reference_value: &str,
    height: u64,
) {
    if reference_value.is_empty() {
        return;
    }
    assert_eq!(
        zinder_value, reference_value,
        "{field_name} diverges at height {height}",
    );
}

fn miner_prefix_request(pool: Option<lightwalletd::PoolType>) -> BlockRange {
    BlockRange {
        start: Some(BlockId {
            height: 1,
            hash: Vec::new(),
        }),
        end: Some(BlockId {
            height: FIRST_TRANSPARENT_MINER_HEIGHT,
            hash: Vec::new(),
        }),
        pool_types: pool.into_iter().map(|pool| pool as i32).collect(),
    }
}

fn assert_miner_prefix_heights(
    reference: &[lightwalletd::CompactBlock],
    pool: Option<lightwalletd::PoolType>,
) -> Result<()> {
    ensure!(
        reference
            .iter()
            .map(|block| block.height)
            .eq(1..=FIRST_TRANSPARENT_MINER_HEIGHT),
        "reference range skipped or reordered requested heights for pool {pool:?}"
    );
    Ok(())
}

fn normalize_address_utxos(
    utxos: &[lightwalletd::GetAddressUtxosReply],
) -> Vec<lightwalletd::GetAddressUtxosReply> {
    let mut normalized = utxos.to_vec();
    normalized.sort_by(|left, right| {
        (
            left.height,
            left.txid.as_slice(),
            left.index,
            left.value_zat,
            left.script.as_slice(),
            left.address.as_str(),
        )
            .cmp(&(
                right.height,
                right.txid.as_slice(),
                right.index,
                right.value_zat,
                right.script.as_slice(),
                right.address.as_str(),
            ))
    });
    normalized
}

fn normalize_raw_transactions(
    transactions: &[lightwalletd::RawTransaction],
) -> Vec<lightwalletd::RawTransaction> {
    let mut normalized = transactions.to_vec();
    normalized.sort_by(|left, right| {
        (left.height, left.data.as_slice()).cmp(&(right.height, right.data.as_slice()))
    });
    normalized
}

fn normalize_compact_transactions(
    transactions: &[lightwalletd::CompactTx],
) -> Vec<lightwalletd::CompactTx> {
    let mut normalized = transactions.to_vec();
    normalized.sort_by(|left, right| left.txid.cmp(&right.txid));
    normalized
}

pub(super) fn parity_transparent_address() -> Result<String> {
    Ok(optional_env("ZINDER_TEST_PARITY_TRANSPARENT_ADDRESS")?
        .unwrap_or_else(|| DEFAULT_PARITY_TRANSPARENT_ADDRESS.to_owned()))
}

type TransparentOutpoint = ([u8; 32], u32);

struct SpendableLightwalletdUtxo {
    txid: [u8; 32],
    vout: u32,
    value_zats: u64,
    target_height: u32,
}

/// Signs a spend of one mature, unspent UTXO of the parity transparent
/// address for `target_height`, sends it through `client`'s
/// `SendTransaction`, and returns its txid and bytes.
pub(super) async fn broadcast_parity_transparent_spend(
    env: &LiveTestEnv,
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    target_height: u64,
) -> Result<(TransactionId, Vec<u8>)> {
    let test_key = transparent_broadcast_test_key(env).await?;
    let funded_address = parity_transparent_address()?;
    let expected_funded_address = test_key.address_base58();
    if funded_address != expected_funded_address {
        return Err(eyre!(
            "ZINDER_TEST_PARITY_TRANSPARENT_ADDRESS must be the address derived from \
             TRANSPARENT_BROADCAST_TEST_SEED: configured={funded_address} expected={expected_funded_address}"
        ));
    }
    let pending_spends = pending_transparent_spend_outpoints(client).await?;
    let spendable_utxo =
        select_spendable_lightwalletd_utxo(client, &funded_address, target_height, &pending_spends)
            .await?;
    let recipient_address = test_key.scratch_recipient_address(UnixTimestampMillis::now().value());
    let raw_transaction = test_key
        .build_p2pkh_spend(&P2pkhSpendArgs {
            coinbase_txid_be: spendable_utxo.txid,
            coinbase_vout: spendable_utxo.vout,
            coinbase_value_zats: spendable_utxo.value_zats,
            recipient: &recipient_address,
            target_height: spendable_utxo.target_height,
        })
        .map_err(|error| eyre!("transparent signer rejected the spend: {error}"))?;
    let send_response = client
        .send_transaction(lightwalletd::RawTransaction {
            data: raw_transaction.clone(),
            height: 0,
        })
        .await?
        .into_inner();
    if send_response.error_code != 0 {
        return Err(eyre!(
            "SendTransaction must return the lightwalletd success code; response={send_response:?}"
        ));
    }
    let transaction_id = decode_rpc_transaction_id_hex(&send_response.error_message)
        .map_err(|error| eyre!("SendTransaction success message was not a txid: {error}"))?;
    Ok((transaction_id, raw_transaction))
}

async fn transparent_broadcast_test_key(env: &LiveTestEnv) -> Result<TransparentTestKey> {
    let source = ZebraJsonRpcSource::with_options(
        env.target.network,
        &env.target.json_rpc_addr,
        env.target.node_auth.clone(),
        ZebraJsonRpcSourceOptions {
            request_timeout: env.target.request_timeout,
            max_response_bytes: env.target.max_response_bytes,
            broadcast_timeout: None,
            max_concurrent_requests: env.target.max_concurrent_requests,
        },
    )?;
    let schedule = source
        .fetch_network_upgrade_activations()
        .await
        .map_err(|error| eyre!("could not fetch node-advertised upgrade schedule: {error}"))?;
    TransparentTestKey::from_seed_with_local_network(
        &TRANSPARENT_BROADCAST_TEST_SEED,
        local_network_from_activations(&schedule)?,
    )
    .map_err(|error| eyre!("could not derive transparent broadcast test key: {error}"))
}

async fn pending_transparent_spend_outpoints(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
) -> Result<HashSet<TransparentOutpoint>> {
    let mempool_transactions = drain_compact_transactions(
        client
            .get_mempool_tx(transparent_mempool_request())
            .await?
            .into_inner(),
    )
    .await?;
    let mut outpoints = HashSet::new();
    for transaction in mempool_transactions {
        for input in transaction.vin {
            let Ok(txid) = lightwalletd_txid_bytes(&input.prevout_txid, "mempool prevout txid")
            else {
                continue;
            };
            outpoints.insert((txid, input.prevout_index));
        }
    }
    Ok(outpoints)
}

async fn select_spendable_lightwalletd_utxo(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    address: &str,
    target_height: u64,
    pending_spends: &HashSet<TransparentOutpoint>,
) -> Result<SpendableLightwalletdUtxo> {
    let response = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: vec![address.to_owned()],
            start_height: 1,
            max_entries: 500,
        })
        .await?
        .into_inner();
    let mut utxos = response.address_utxos;
    utxos.sort_by_key(|utxo| utxo.value_zat);
    utxos.reverse();
    let maturity_cutoff = target_height.saturating_sub(100);

    for utxo in utxos {
        if utxo.height > maturity_cutoff || utxo.value_zat <= 0 {
            continue;
        }
        let txid = lightwalletd_txid_bytes(&utxo.txid, "address UTXO txid")?;
        let vout = u32::try_from(utxo.index)
            .map_err(|_| eyre!("address UTXO index is negative: {}", utxo.index))?;
        if pending_spends.contains(&(txid, vout)) {
            continue;
        }
        let value_zats = u64::try_from(utxo.value_zat)
            .map_err(|_| eyre!("address UTXO value is negative: {}", utxo.value_zat))?;
        if value_zats <= ZIP317_FEE_ONE_IN_ONE_OUT_ZATS {
            continue;
        }
        let target_height = u32::try_from(target_height)
            .map_err(|_| eyre!("target height {target_height} exceeds u32"))?;
        return Ok(SpendableLightwalletdUtxo {
            txid,
            vout,
            value_zats,
            target_height,
        });
    }

    Err(eyre!(
        "no mature spendable UTXO for parity address {address}; the parity fixture must premine at least 125 blocks to the address printed by `cargo run -p zinder-testkit --example print_broadcast_test_address`"
    ))
}

/// Both servers answer `GetTransaction` for a pending transaction with its
/// bytes at height 0, the protocol's "in the mempool" sentinel.
async fn accepted_mempool_transaction(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    transaction_id: TransactionId,
    raw_transaction: &[u8],
    source_name: &str,
) -> Result<lightwalletd::CompactTx> {
    let streamed =
        wait_for_mempool_stream_snapshot_transaction(client, raw_transaction, source_name).await?;
    assert_eq!(
        streamed.height, 0,
        "{source_name} mempool RawTransaction height"
    );
    let pending = client
        .get_transaction(TxFilter {
            block: None,
            index: 0,
            hash: encode_internal_transaction_id(transaction_id).to_vec(),
        })
        .await?
        .into_inner();
    assert_eq!(
        pending.height, 0,
        "{source_name} pending GetTransaction height"
    );
    assert_eq!(
        pending.data, raw_transaction,
        "{source_name} pending GetTransaction bytes"
    );
    wait_for_compact_mempool_transaction(client, transaction_id, source_name).await
}

async fn wait_for_mempool_stream_snapshot_transaction(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    expected_raw_transaction: &[u8],
    source_name: &str,
) -> Result<lightwalletd::RawTransaction> {
    let started = Instant::now();
    while started.elapsed() < MEMPOOL_OBSERVE_TIMEOUT {
        let mut stream = client
            .get_mempool_stream(Empty {})
            .await
            .map_err(|status| eyre!("{source_name} GetMempoolStream failed: {status}"))?
            .into_inner();
        if let Some(transaction) = find_mempool_stream_snapshot_transaction(
            &mut stream,
            expected_raw_transaction,
            source_name,
        )
        .await?
        {
            return Ok(transaction);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(eyre!(
        "{source_name} GetMempoolStream snapshot did not include the accepted transaction within {:?}",
        MEMPOOL_OBSERVE_TIMEOUT
    ))
}

async fn find_mempool_stream_snapshot_transaction(
    stream: &mut tonic::Streaming<lightwalletd::RawTransaction>,
    expected_raw_transaction: &[u8],
    source_name: &str,
) -> Result<Option<lightwalletd::RawTransaction>> {
    loop {
        match tokio::time::timeout(Duration::from_millis(500), stream.message()).await {
            Ok(Ok(Some(transaction))) if transaction.data == expected_raw_transaction => {
                return Ok(Some(transaction));
            }
            Ok(Ok(Some(_other_transaction))) => {}
            Ok(Ok(None)) => return Ok(None),
            Ok(Err(status)) => {
                return Err(eyre!(
                    "{source_name} GetMempoolStream errored before emitting the accepted transaction: {status}"
                ));
            }
            Err(_elapsed) => return Ok(None),
        }
    }
}

async fn wait_for_compact_mempool_transaction(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    transaction_id: TransactionId,
    source_name: &str,
) -> Result<lightwalletd::CompactTx> {
    let started = Instant::now();
    let expected_txid = transaction_id.as_bytes();
    while started.elapsed() < MEMPOOL_OBSERVE_TIMEOUT {
        let mempool_transactions = drain_compact_transactions(
            client
                .get_mempool_tx(transparent_mempool_request())
                .await?
                .into_inner(),
        )
        .await?;
        if let Some(transaction) = mempool_transactions
            .into_iter()
            .find(|transaction| transaction.txid.as_slice() == expected_txid)
        {
            return Ok(transaction);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(eyre!(
        "{source_name} GetMempoolTx did not include txid {} within {:?}",
        hex::encode(expected_txid),
        MEMPOOL_OBSERVE_TIMEOUT
    ))
}

fn transparent_mempool_request() -> lightwalletd::GetMempoolTxRequest {
    lightwalletd::GetMempoolTxRequest {
        exclude_txid_suffixes: Vec::new(),
        pool_types: vec![lightwalletd::PoolType::Transparent as i32],
    }
}

fn lightwalletd_txid_bytes(txid: &[u8], field_name: &str) -> Result<[u8; 32]> {
    txid.try_into()
        .map_err(|_| eyre!("{field_name} decoded to {} bytes, expected 32", txid.len()))
}

fn unused_parity_transparent_address() -> String {
    ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, [0x99; 20]).to_string()
}

async fn common_latest_height(
    zinder: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    reference: &mut CompactTxStreamerClient<tonic::transport::Channel>,
) -> Result<u64> {
    let zinder_block = zinder.get_latest_block(ChainSpec {}).await?.into_inner();
    let reference_block = reference.get_latest_block(ChainSpec {}).await?.into_inner();
    let height_difference = zinder_block.height.abs_diff(reference_block.height);
    if height_difference > 1 {
        return Err(eyre!(
            "latest block heights drifted too far for common-tip parity: zinder={} reference={}",
            zinder_block.height,
            reference_block.height,
        ));
    }
    Ok(zinder_block.height.min(reference_block.height))
}

async fn future_height_above_both_shims(
    zinder: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    reference: &mut CompactTxStreamerClient<tonic::transport::Channel>,
) -> Result<u64> {
    let zinder_block = zinder.get_latest_block(ChainSpec {}).await?.into_inner();
    let reference_block = reference.get_latest_block(ChainSpec {}).await?.into_inner();
    Ok(zinder_block.height.max(reference_block.height) + 1)
}

fn error_status<T>(
    outcome: Result<tonic::Response<T>, Status>,
    method_name: &str,
    case_name: &str,
) -> Result<Status> {
    match outcome {
        Ok(_) => Err(eyre!(
            "{method_name} unexpectedly succeeded for {case_name}"
        )),
        Err(status) => Ok(status),
    }
}

async fn stream_error_status<T>(
    outcome: Result<tonic::Response<tonic::Streaming<T>>, Status>,
    method_name: &str,
    case_name: &str,
) -> Result<Status> {
    match outcome {
        Err(status) => Ok(status),
        Ok(response) => {
            let mut stream = response.into_inner();
            loop {
                match stream.message().await {
                    Ok(Some(_message)) => {}
                    Ok(None) => {
                        return Err(eyre!(
                            "{method_name} unexpectedly completed for {case_name}"
                        ));
                    }
                    Err(status) => return Ok(status),
                }
            }
        }
    }
}

fn assert_matching_status_code(
    zinder_status: &Status,
    reference_status: &Status,
    expected_code: Code,
    method_name: &str,
    case_name: &str,
) {
    assert_eq!(
        zinder_status.code(),
        reference_status.code(),
        "{method_name} {case_name} status codes diverge: zinder={zinder_status:?} reference={reference_status:?}",
    );
    assert_eq!(
        zinder_status.code(),
        expected_code,
        "{method_name} {case_name} status code changed: {zinder_status:?}",
    );
}

pub(super) async fn open_parity_clients() -> Result<
    Option<(
        CompactTxStreamerClient<tonic::transport::Channel>,
        CompactTxStreamerClient<tonic::transport::Channel>,
    )>,
> {
    let Some(zinder_addr) = optional_env("ZINDER_TEST_PARITY_ZINDER_ADDR")? else {
        return Ok(None);
    };
    let Some(reference_addr) = optional_env("ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR")? else {
        return Ok(None);
    };
    let zinder = CompactTxStreamerClient::new(Endpoint::new(zinder_addr)?.connect().await?);
    let reference = CompactTxStreamerClient::new(Endpoint::new(reference_addr)?.connect().await?);
    Ok(Some((zinder, reference)))
}

async fn drain_address_utxos(
    mut stream: tonic::Streaming<lightwalletd::GetAddressUtxosReply>,
) -> Result<Vec<lightwalletd::GetAddressUtxosReply>> {
    let mut replies = Vec::new();
    while let Some(message) = stream.message().await? {
        replies.push(message);
    }
    Ok(replies)
}

async fn drain_raw_transactions(
    mut stream: tonic::Streaming<lightwalletd::RawTransaction>,
) -> Result<Vec<lightwalletd::RawTransaction>> {
    let mut transactions = Vec::new();
    while let Some(message) = stream.message().await? {
        transactions.push(message);
    }
    Ok(transactions)
}

async fn drain_subtree_roots(
    mut stream: tonic::Streaming<lightwalletd::SubtreeRoot>,
) -> Result<Vec<lightwalletd::SubtreeRoot>> {
    let mut roots = Vec::new();
    while let Some(message) = stream.message().await? {
        roots.push(message);
    }
    Ok(roots)
}

async fn drain_compact_transactions(
    mut stream: tonic::Streaming<lightwalletd::CompactTx>,
) -> Result<Vec<lightwalletd::CompactTx>> {
    let mut transactions = Vec::new();
    while let Some(message) = stream.message().await? {
        transactions.push(message);
    }
    Ok(transactions)
}

async fn drain_block_range(
    mut stream: tonic::Streaming<lightwalletd::CompactBlock>,
) -> Result<Vec<lightwalletd::CompactBlock>> {
    let mut blocks = Vec::new();
    while let Some(message) = stream.message().await? {
        blocks.push(message);
    }
    Ok(blocks)
}
