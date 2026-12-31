//! Read-only `CompactTxStreamer` compatibility checks for `zinder compat check`.

use std::time::Duration;

use tonic::Code;
use zinder_core::wire::{decode_rpc_block_hash_hex, encode_internal_block_hash};
use zinder_proto::compat::lightwalletd::{
    BlockId, BlockRange, ChainSpec, CompactBlock, CompactTx, Empty, LightdInfo, TxFilter,
};

use super::{
    report::{CompatCheck, CompatReport, sanitize_remote},
    transport::CompatClient,
};
use crate::cli::CompatNetwork;

const MAX_TIP_SKEW_BLOCKS: u64 = 10;
const BLOCK_RANGE_WINDOW: u64 = 4;
const FUTURE_HEIGHT_OFFSET: u64 = 10_000;
const MAX_NEGATIVE_STREAM_ITEMS: usize = 2;
const ACROSS_TIP_BLOCKS_BELOW: u64 = 5;
const ACROSS_TIP_BLOCKS_ABOVE: u64 = 300;

pub(super) async fn run_checks(
    candidate_pair: (CompatClient, String),
    reference_pair: Option<(CompatClient, String)>,
    network: Option<CompatNetwork>,
    timeout: Duration,
) -> CompatReport {
    let (mut candidate, candidate_url) = candidate_pair;
    let (mut reference, reference_url) = match reference_pair {
        Some((client, url)) => (Some(client), Some(url)),
        None => (None, None),
    };
    let mut checks = Vec::new();
    let Some((candidate_info, probe_height)) = check_lightd_info(
        &mut candidate,
        reference.as_mut(),
        network,
        timeout,
        &mut checks,
    )
    .await
    else {
        return CompatReport::new(Some(candidate_url), reference_url, network, None, checks);
    };

    checks.push(check_latest_block(&mut candidate, candidate_info.block_height, timeout).await);
    let tip_block = check_block_and_range(
        &mut candidate,
        reference.as_mut(),
        probe_height,
        timeout,
        &mut checks,
    )
    .await;
    checks.push(
        check_range_error_contracts(
            &mut candidate,
            probe_height,
            candidate_info.block_height,
            timeout,
        )
        .await,
    );
    checks.push(
        check_tree_state(
            &mut candidate,
            reference.as_mut(),
            probe_height,
            (candidate_info.sapling_activation_height, tip_block.as_ref()),
            timeout,
        )
        .await,
    );
    checks.push(check_unknown_transaction(&mut candidate, timeout).await);

    CompatReport::new(
        Some(candidate_url),
        reference_url,
        network,
        Some(probe_height),
        checks,
    )
}

async fn check_lightd_info(
    candidate: &mut CompatClient,
    reference: Option<&mut CompatClient>,
    network: Option<CompatNetwork>,
    timeout: Duration,
    checks: &mut Vec<CompatCheck>,
) -> Option<(LightdInfo, u64)> {
    let candidate_info = match fetch_lightd_info(candidate, timeout).await {
        Ok(fetched) => fetched,
        Err(detail) => {
            checks.push(CompatCheck::fail("lightd_info", detail));
            return None;
        }
    };
    if let Err(detail) = validate_single_lightd_info(&candidate_info, network, "candidate") {
        checks.push(CompatCheck::fail("lightd_info", detail));
        return None;
    }
    let Some(ref_client) = reference else {
        checks.push(CompatCheck::pass(
            "lightd_info",
            format!(
                "chain={} height={} sapling={} branch={}",
                sanitize_remote(&candidate_info.chain_name),
                candidate_info.block_height,
                candidate_info.sapling_activation_height,
                sanitize_remote(&candidate_info.consensus_branch_id)
            ),
        ));
        return Some((candidate_info.clone(), candidate_info.block_height));
    };
    let ref_info = match fetch_lightd_info(ref_client, timeout).await {
        Ok(fetched) => fetched,
        Err(detail) => {
            checks.push(CompatCheck::fail(
                "lightd_info",
                format!("reference: {detail}"),
            ));
            return None;
        }
    };
    if let Err(detail) = validate_single_lightd_info(&ref_info, network, "reference") {
        checks.push(CompatCheck::fail("lightd_info", detail));
        return None;
    }
    if let Err(detail) = compare_lightd_info(&candidate_info, &ref_info, network) {
        checks.push(CompatCheck::fail("lightd_info", detail));
        return None;
    }
    let probe_height = candidate_info.block_height.min(ref_info.block_height);
    checks.push(CompatCheck::pass(
        "lightd_info",
        format!(
            "candidate height={} reference height={} probe_height={probe_height}",
            candidate_info.block_height, ref_info.block_height
        ),
    ));
    Some((candidate_info, probe_height))
}

async fn fetch_lightd_info(
    client: &mut CompatClient,
    timeout: Duration,
) -> Result<LightdInfo, String> {
    tokio::time::timeout(timeout, client.get_lightd_info(Empty {}))
        .await
        .map_err(|_| "GetLightdInfo timed out".to_owned())?
        .map(tonic::Response::into_inner)
        .map_err(|status| {
            format!(
                "GetLightdInfo failed: {} ({})",
                status.code(),
                sanitize_remote(status.message())
            )
        })
}

fn validate_single_lightd_info(
    reply: &LightdInfo,
    network: Option<CompatNetwork>,
    role: &str,
) -> Result<(), String> {
    let chain = reply.chain_name.as_str();
    if !matches!(chain, "main" | "test" | "regtest") {
        return Err(format!(
            "{role} returned unsupported chainName `{}`",
            sanitize_remote(chain)
        ));
    }
    if let Some(expected) = network {
        let allowed = match expected {
            CompatNetwork::Mainnet => chain == "main",
            CompatNetwork::Testnet => chain == "test",
            CompatNetwork::Regtest => matches!(chain, "test" | "regtest"),
        };
        if !allowed {
            return Err(format!(
                "{role} chainName `{}` does not match --network {}",
                sanitize_remote(chain),
                expected.as_str()
            ));
        }
    }
    if !reply.taddr_support {
        return Err(format!("{role} reported taddrSupport=false"));
    }
    if reply.block_height < 1 {
        return Err(format!("{role} reported blockHeight=0"));
    }
    if !is_valid_branch_id(&reply.consensus_branch_id) {
        return Err(format!(
            "{role} reported invalid consensusBranchId `{}`",
            sanitize_remote(&reply.consensus_branch_id)
        ));
    }
    Ok(())
}

fn compare_lightd_info(
    candidate: &LightdInfo,
    reference: &LightdInfo,
    network: Option<CompatNetwork>,
) -> Result<(), String> {
    let family_matches = match (candidate.chain_name.as_str(), reference.chain_name.as_str()) {
        ("main", "main") | ("test", "test") | ("regtest", "regtest") => true,
        ("test", "regtest") | ("regtest", "test") => network == Some(CompatNetwork::Regtest),
        _ => false,
    };
    if !family_matches {
        return Err(format!(
            "chainName mismatch: candidate=`{}` reference=`{}`",
            sanitize_remote(&candidate.chain_name),
            sanitize_remote(&reference.chain_name)
        ));
    }
    if candidate.sapling_activation_height != reference.sapling_activation_height {
        return Err(format!(
            "saplingActivationHeight mismatch: candidate={} reference={}",
            candidate.sapling_activation_height, reference.sapling_activation_height
        ));
    }
    if candidate.block_height == reference.block_height {
        if !candidate
            .consensus_branch_id
            .eq_ignore_ascii_case(&reference.consensus_branch_id)
        {
            return Err(format!(
                "consensusBranchId mismatch at height {}: candidate=`{}` reference=`{}`",
                candidate.block_height,
                sanitize_remote(&candidate.consensus_branch_id),
                sanitize_remote(&reference.consensus_branch_id)
            ));
        }
        if candidate.upgrade_name != reference.upgrade_name {
            return Err(format!(
                "upgradeName mismatch at height {}: candidate=`{}` reference=`{}`",
                candidate.block_height,
                sanitize_remote(&candidate.upgrade_name),
                sanitize_remote(&reference.upgrade_name)
            ));
        }
        if candidate.upgrade_height != reference.upgrade_height {
            return Err(format!(
                "upgradeHeight mismatch at height {}: candidate={} reference={}",
                candidate.block_height, candidate.upgrade_height, reference.upgrade_height
            ));
        }
    }
    Ok(())
}

async fn check_latest_block(
    candidate: &mut CompatClient,
    info_height: u64,
    timeout: Duration,
) -> CompatCheck {
    let tip = match tokio::time::timeout(timeout, candidate.get_latest_block(ChainSpec {})).await {
        Ok(Ok(response)) => response.into_inner(),
        Ok(Err(status)) => {
            return CompatCheck::fail(
                "latest_block",
                format!(
                    "GetLatestBlock failed: {} ({})",
                    status.code(),
                    sanitize_remote(status.message())
                ),
            );
        }
        Err(_) => return CompatCheck::fail("latest_block", "GetLatestBlock timed out"),
    };
    if tip.height < 1 {
        return CompatCheck::fail("latest_block", "GetLatestBlock returned height 0");
    }
    if tip.hash.len() != 32 {
        return CompatCheck::fail(
            "latest_block",
            format!(
                "GetLatestBlock hash must be 32 bytes, got {}",
                tip.hash.len()
            ),
        );
    }
    let skew = tip.height.abs_diff(info_height);
    if skew > MAX_TIP_SKEW_BLOCKS {
        return CompatCheck::fail(
            "latest_block",
            format!(
                "tip height {} diverges from GetLightdInfo height {info_height} by {skew} blocks",
                tip.height
            ),
        );
    }
    CompatCheck::pass(
        "latest_block",
        format!("height={} (skew {skew})", tip.height),
    )
}

async fn check_block_and_range(
    candidate: &mut CompatClient,
    reference: Option<&mut CompatClient>,
    probe_height: u64,
    timeout: Duration,
    checks: &mut Vec<CompatCheck>,
) -> Option<CompactBlock> {
    let tip_block = match fetch_block(candidate, probe_height, timeout).await {
        Ok(block) => block,
        Err(detail) => {
            checks.push(CompatCheck::fail("block_and_range", detail));
            return None;
        }
    };
    if let Err(detail) = check_empty_get_block(candidate, timeout).await {
        checks.push(CompatCheck::fail("block_and_range", detail));
        return Some(tip_block);
    }
    let start_height = probe_height.saturating_sub(BLOCK_RANGE_WINDOW).max(1);
    let cand_window = match fetch_block_range(candidate, start_height, probe_height, timeout).await
    {
        Ok(blocks) => blocks,
        Err(detail) => {
            checks.push(CompatCheck::fail("block_and_range", detail));
            return Some(tip_block);
        }
    };
    if let Err(detail) = validate_window(&cand_window, start_height, probe_height, &tip_block) {
        checks.push(CompatCheck::fail("block_and_range", detail));
        return Some(tip_block);
    }
    if let Some(ref_client) = reference {
        let ref_window =
            match fetch_block_range(ref_client, start_height, probe_height, timeout).await {
                Ok(blocks) => blocks,
                Err(detail) => {
                    checks.push(CompatCheck::fail(
                        "block_and_range",
                        format!("reference: {detail}"),
                    ));
                    return Some(tip_block);
                }
            };
        if let Err(detail) = compare_windows(&cand_window, &ref_window) {
            checks.push(CompatCheck::fail("block_and_range", detail));
            return Some(tip_block);
        }
    }
    checks.push(CompatCheck::pass(
        "block_and_range",
        format!(
            "verified {} contiguous block(s) ({start_height}..={probe_height})",
            cand_window.len()
        ),
    ));
    Some(tip_block)
}

async fn fetch_block(
    client: &mut CompatClient,
    height: u64,
    timeout: Duration,
) -> Result<CompactBlock, String> {
    let request = BlockId {
        height,
        hash: Vec::new(),
    };
    tokio::time::timeout(timeout, client.get_block(request))
        .await
        .map_err(|_| format!("GetBlock({height}) timed out"))?
        .map(tonic::Response::into_inner)
        .map_err(|status| {
            format!(
                "GetBlock({height}) failed: {} ({})",
                status.code(),
                sanitize_remote(status.message())
            )
        })
}

async fn check_empty_get_block(
    candidate: &mut CompatClient,
    timeout: Duration,
) -> Result<(), String> {
    let request = BlockId {
        height: 0,
        hash: Vec::new(),
    };
    match tokio::time::timeout(timeout, candidate.get_block(request)).await {
        Ok(Err(status)) if status.code() == Code::InvalidArgument => Ok(()),
        Ok(Err(status)) => Err(format!(
            "GetBlock(0, empty) expected InvalidArgument, got {} ({})",
            status.code(),
            sanitize_remote(status.message())
        )),
        Ok(Ok(_)) => Err("GetBlock(0, empty) expected InvalidArgument, got OK".to_owned()),
        Err(_) => Err("GetBlock(0, empty) timed out".to_owned()),
    }
}

async fn fetch_block_range(
    client: &mut CompatClient,
    start_height: u64,
    end_height: u64,
    timeout: Duration,
) -> Result<Vec<CompactBlock>, String> {
    let expected = usize::try_from(end_height.saturating_sub(start_height).saturating_add(1))
        .map_err(|_| "block range size overflow".to_owned())?;
    let request = BlockRange {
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
    tokio::time::timeout(timeout, async {
        let mut stream = client
            .get_block_range(request)
            .await
            .map_err(|status| {
                format!(
                    "GetBlockRange({start_height}..={end_height}) failed: {} ({})",
                    status.code(),
                    sanitize_remote(status.message())
                )
            })?
            .into_inner();
        let mut blocks = Vec::with_capacity(expected);
        for _ in 0..=expected {
            let next = stream.message().await.map_err(|status| {
                format!(
                    "GetBlockRange stream error: {} ({})",
                    status.code(),
                    sanitize_remote(status.message())
                )
            })?;
            let Some(block) = next else {
                return Ok(blocks);
            };
            if blocks.len() == expected {
                return Err(format!(
                    "GetBlockRange({start_height}..={end_height}) returned more than {expected} blocks"
                ));
            }
            blocks.push(block);
        }
        Ok(blocks)
    })
    .await
    .map_err(|_| format!("GetBlockRange({start_height}..={end_height}) timed out"))?
}

fn validate_window(
    window: &[CompactBlock],
    start_height: u64,
    probe_height: u64,
    tip_block: &CompactBlock,
) -> Result<(), String> {
    let expected_len = usize::try_from(probe_height.saturating_sub(start_height).saturating_add(1))
        .map_err(|_| "block range size overflow".to_owned())?;
    if window.len() != expected_len {
        return Err(format!(
            "GetBlockRange returned {} blocks, expected {expected_len}",
            window.len()
        ));
    }
    validate_linked_blocks(window, start_height)?;
    let Some(last) = window.last() else {
        return Err("GetBlockRange returned empty window".to_owned());
    };
    let projected_tip = project_default_range(tip_block);
    if !blocks_match(last, &projected_tip, true) {
        return Err(format!(
            "GetBlockRange final block at {probe_height} disagrees with projected GetBlock({probe_height})"
        ));
    }
    Ok(())
}

fn validate_linked_blocks(window: &[CompactBlock], start_height: u64) -> Result<(), String> {
    for (offset, block) in window.iter().enumerate() {
        let expected_height = start_height.saturating_add(offset as u64);
        if block.height != expected_height {
            return Err(format!(
                "GetBlockRange height mismatch: expected {expected_height}, got {}",
                block.height
            ));
        }
        if block.hash.len() != 32 || block.prev_hash.len() != 32 {
            return Err(format!(
                "block {} must carry 32-byte hash and prevHash",
                block.height
            ));
        }
        if offset > 0 && block.prev_hash != window[offset - 1].hash {
            return Err(format!(
                "block {} prevHash does not link to block {} hash",
                block.height,
                window[offset - 1].height
            ));
        }
    }
    Ok(())
}

fn project_default_range(block: &CompactBlock) -> CompactBlock {
    let vtx = block
        .vtx
        .iter()
        .filter(|entry| {
            !entry.spends.is_empty()
                || !entry.outputs.is_empty()
                || !entry.actions.is_empty()
                || !entry.ironwood_actions.is_empty()
        })
        .cloned()
        .map(|mut entry| {
            entry.vin.clear();
            entry.vout.clear();
            entry.pq_vin.clear();
            entry.pq_vout.clear();
            entry
        })
        .collect();
    CompactBlock {
        vtx,
        ..block.clone()
    }
}

fn compare_windows(candidate: &[CompactBlock], reference: &[CompactBlock]) -> Result<(), String> {
    if candidate.len() != reference.len() {
        return Err(format!(
            "range length mismatch: candidate={} reference={}",
            candidate.len(),
            reference.len()
        ));
    }
    for (cand, refl) in candidate.iter().zip(reference.iter()) {
        if !blocks_match(cand, refl, false) {
            return Err(format!("compact block mismatch at height {}", cand.height));
        }
    }
    Ok(())
}

fn blocks_match(left: &CompactBlock, right: &CompactBlock, compare_fee: bool) -> bool {
    left.height == right.height
        && left.hash == right.hash
        && left.prev_hash == right.prev_hash
        && left.time == right.time
        && left.header == right.header
        && left.chain_metadata == right.chain_metadata
        && left.vtx.len() == right.vtx.len()
        && left
            .vtx
            .iter()
            .zip(right.vtx.iter())
            .all(|(lhs, rhs)| txs_match(lhs, rhs, compare_fee))
}

fn txs_match(left: &CompactTx, right: &CompactTx, compare_fee: bool) -> bool {
    left.index == right.index
        && left.txid == right.txid
        && (!compare_fee || left.fee == right.fee)
        && left.spends == right.spends
        && left.outputs == right.outputs
        && left.actions == right.actions
        && left.ironwood_actions == right.ironwood_actions
        && left.vin == right.vin
        && left.vout == right.vout
        && left.pq_vin == right.pq_vin
        && left.pq_vout == right.pq_vout
}

async fn check_range_error_contracts(
    candidate: &mut CompatClient,
    probe_height: u64,
    tip_height: u64,
    timeout: Duration,
) -> CompatCheck {
    let invalid_pool = BlockRange {
        start: Some(BlockId {
            height: probe_height,
            hash: Vec::new(),
        }),
        end: Some(BlockId {
            height: probe_height,
            hash: Vec::new(),
        }),
        pool_types: vec![0],
    };
    if let Err(detail) = expect_range_error(
        candidate,
        invalid_pool,
        Code::InvalidArgument,
        "pool=0",
        timeout,
    )
    .await
    {
        return CompatCheck::fail("range_error_contracts", detail);
    }
    let future_height = tip_height.saturating_add(FUTURE_HEIGHT_OFFSET);
    let future_range = BlockRange {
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
    if let Err(detail) = expect_range_error(
        candidate,
        future_range,
        Code::OutOfRange,
        "future height",
        timeout,
    )
    .await
    {
        return CompatCheck::fail("range_error_contracts", detail);
    }
    let across_tip = match check_range_across_tip(candidate, tip_height, timeout).await {
        Ok(detail) => detail,
        Err(detail) => return CompatCheck::fail("range_error_contracts", detail),
    };
    CompatCheck::pass(
        "range_error_contracts",
        format!(
            "pool=0 returned InvalidArgument, height {future_height} returned OutOfRange, and {across_tip}"
        ),
    )
}

/// What one pass of the across-tip check concluded.
enum AcrossTipOutcome {
    /// The range streamed the way lightwalletd serves it.
    Passed(String),
    /// A healthy server can answer this way when its chain moves during the
    /// check, so the check runs once more against a fresh tip.
    Retry(String),
    /// The range violated the contract.
    Failed(String),
}

/// What an across-tip stream delivered, kept without its blocks.
struct AcrossTipStream {
    blocks: u64,
    last_height: Option<u64>,
    ending: Option<tonic::Status>,
}

/// Checks that a range reaching above the tip streams every block up to the
/// tip and then ends with `OutOfRange`, the way lightwalletd serves it.
///
/// A response that ends in `Aborted`, or below the sampled tip on a server
/// whose tip is unchanged, is checked once more against a fresh tip, because
/// a reorg during the check produces both.
async fn check_range_across_tip(
    candidate: &mut CompatClient,
    tip_height: u64,
    timeout: Duration,
) -> Result<String, String> {
    match run_range_across_tip(candidate, tip_height, timeout).await {
        AcrossTipOutcome::Passed(detail) => Ok(detail),
        AcrossTipOutcome::Failed(detail) => Err(detail),
        AcrossTipOutcome::Retry(first) => {
            let fresh_tip = fetch_latest_height(candidate, timeout).await?;
            match run_range_across_tip(candidate, fresh_tip, timeout).await {
                AcrossTipOutcome::Passed(detail) => Ok(detail),
                AcrossTipOutcome::Retry(detail) | AcrossTipOutcome::Failed(detail) => {
                    Err(format!("{detail} (checked twice, first: {first})"))
                }
            }
        }
    }
}

async fn run_range_across_tip(
    candidate: &mut CompatClient,
    tip_height: u64,
    timeout: Duration,
) -> AcrossTipOutcome {
    let start_height = tip_height.saturating_sub(ACROSS_TIP_BLOCKS_BELOW).max(1);
    let end_height = tip_height.saturating_add(ACROSS_TIP_BLOCKS_ABOVE);
    let label = format!("{start_height}..={end_height}");
    let streamed = match tokio::time::timeout(
        timeout,
        stream_range_until_ending(candidate, start_height, end_height),
    )
    .await
    {
        Ok(Ok(streamed)) => streamed,
        Ok(Err(detail)) => return AcrossTipOutcome::Failed(detail),
        Err(_) => {
            return AcrossTipOutcome::Failed(format!(
                "GetBlockRange({label}) across the tip timed out"
            ));
        }
    };
    let delivered_every_height = streamed.last_height == Some(end_height);
    match &streamed.ending {
        Some(status) if status.code() == Code::Aborted => {
            return AcrossTipOutcome::Retry(format!(
                "GetBlockRange({label}) across the tip ended Aborted"
            ));
        }
        Some(status) if status.code() == Code::OutOfRange && delivered_every_height => {
            return AcrossTipOutcome::Failed(format!(
                "GetBlockRange({label}) across the tip delivered every height and still ended OutOfRange"
            ));
        }
        Some(status) if status.code() == Code::OutOfRange => {}
        Some(status) => {
            return AcrossTipOutcome::Failed(format!(
                "GetBlockRange({label}) across the tip expected OutOfRange, got {} ({})",
                status.code(),
                sanitize_remote(status.message())
            ));
        }
        None if delivered_every_height => {}
        None => {
            return AcrossTipOutcome::Failed(format!(
                "GetBlockRange({label}) across the tip ended with OK before height {end_height}"
            ));
        }
    }
    judge_across_tip_reach(
        candidate,
        (tip_height, start_height, end_height),
        &streamed,
        timeout,
    )
    .await
}

/// Compares how far an across-tip stream reached with the live tip.
async fn judge_across_tip_reach(
    candidate: &mut CompatClient,
    (tip_height, start_height, end_height): (u64, u64, u64),
    streamed: &AcrossTipStream,
    timeout: Duration,
) -> AcrossTipOutcome {
    let label = format!("{start_height}..={end_height}");
    let last_height = streamed.last_height;
    let beyond_sampled_tip = last_height.is_some_and(|height| height > tip_height);
    let reached_sampled_tip = last_height.is_some_and(|height| height >= tip_height);
    let ended_ok = streamed.ending.is_none();
    if reached_sampled_tip && !beyond_sampled_tip && !ended_ok {
        return AcrossTipOutcome::Passed(format!(
            "range {label} streamed {} block(s) through height {} before OutOfRange",
            streamed.blocks,
            last_height.unwrap_or_default()
        ));
    }
    let live_tip = match fetch_latest_height(candidate, timeout).await {
        Ok(height) => height,
        Err(detail) => return AcrossTipOutcome::Failed(detail),
    };
    if let Some(height) = last_height.filter(|height| *height > live_tip) {
        return AcrossTipOutcome::Failed(format!(
            "GetBlockRange({label}) across the tip delivered height {height} above the live tip {live_tip}"
        ));
    }
    if reached_sampled_tip {
        let ended = if ended_ok {
            "ending OK"
        } else {
            "before OutOfRange"
        };
        return AcrossTipOutcome::Passed(format!(
            "range {label} streamed {} block(s) through height {} {ended}",
            streamed.blocks,
            last_height.unwrap_or_default()
        ));
    }
    // A reorg that lowered the tip during the check legitimately ends the
    // stream below the height `GetLightdInfo` reported.
    if live_tip < tip_height
        && (live_tip < start_height || last_height.is_some_and(|height| height >= live_tip))
    {
        return AcrossTipOutcome::Passed(format!(
            "range {label} ended at the lowered tip {live_tip} before OutOfRange"
        ));
    }
    // A short prefix that neither the sampled tip nor the live tip explains
    // follows a partly recovered tip or a replica behind the one that
    // reported the tip, so it is checked once more.
    AcrossTipOutcome::Retry(format!(
        "GetBlockRange({label}) across the tip stopped at height {} below tip {tip_height}",
        last_height.unwrap_or_default()
    ))
}

async fn fetch_latest_height(client: &mut CompatClient, timeout: Duration) -> Result<u64, String> {
    tokio::time::timeout(timeout, client.get_latest_block(ChainSpec {}))
        .await
        .map_err(|_| "GetLatestBlock timed out".to_owned())?
        .map(|response| response.into_inner().height)
        .map_err(|status| {
            format!(
                "GetLatestBlock failed: {} ({})",
                status.code(),
                sanitize_remote(status.message())
            )
        })
}

/// Streams `start_height..=end_height`, checking each block as it arrives and
/// keeping only the count, the last height, and how the stream ended.
async fn stream_range_until_ending(
    client: &mut CompatClient,
    start_height: u64,
    end_height: u64,
) -> Result<AcrossTipStream, String> {
    let capacity = end_height.saturating_sub(start_height).saturating_add(1);
    let request = BlockRange {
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
    let mut stream = match client.get_block_range(request).await {
        Ok(response) => response.into_inner(),
        Err(status) => {
            return Ok(AcrossTipStream {
                blocks: 0,
                last_height: None,
                ending: Some(status),
            });
        }
    };
    let finished = |blocks: u64, ending: Option<tonic::Status>| AcrossTipStream {
        blocks,
        last_height: blocks
            .checked_sub(1)
            .map(|offset| start_height.saturating_add(offset)),
        ending,
    };
    let (mut blocks, mut last_hash) = (0_u64, Vec::new());
    loop {
        match stream.message().await {
            Ok(Some(block)) => {
                if blocks == capacity {
                    return Err(format!(
                        "GetBlockRange({start_height}..={end_height}) returned more than {capacity} blocks"
                    ));
                }
                check_streamed_block(&block, start_height.saturating_add(blocks), &last_hash)?;
                last_hash = block.hash;
                blocks += 1;
            }
            Ok(None) => return Ok(finished(blocks, None)),
            Err(status) => return Ok(finished(blocks, Some(status))),
        }
    }
}

fn check_streamed_block(
    block: &CompactBlock,
    expected_height: u64,
    previous_hash: &[u8],
) -> Result<(), String> {
    if block.height != expected_height {
        return Err(format!(
            "GetBlockRange height mismatch: expected {expected_height}, got {}",
            block.height
        ));
    }
    if block.hash.len() != 32 || block.prev_hash.len() != 32 {
        return Err(format!(
            "block {} must carry 32-byte hash and prevHash",
            block.height
        ));
    }
    if !previous_hash.is_empty() && block.prev_hash != previous_hash {
        return Err(format!(
            "block {} prevHash does not link to block {} hash",
            block.height,
            expected_height.saturating_sub(1)
        ));
    }
    Ok(())
}

async fn expect_range_error(
    client: &mut CompatClient,
    request: BlockRange,
    expected_code: Code,
    label: &str,
    timeout: Duration,
) -> Result<(), String> {
    tokio::time::timeout(timeout, async {
        let mut stream = match client.get_block_range(request).await {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == expected_code => return Ok(()),
            Err(status) => {
                return Err(format!(
                    "GetBlockRange({label}) expected {expected_code}, got {} ({})",
                    status.code(),
                    sanitize_remote(status.message())
                ));
            }
        };
        for _ in 0..MAX_NEGATIVE_STREAM_ITEMS {
            match stream.message().await {
                Err(status) if status.code() == expected_code => return Ok(()),
                Err(status) => {
                    return Err(format!(
                        "GetBlockRange({label}) expected {expected_code}, got {} ({})",
                        status.code(),
                        sanitize_remote(status.message())
                    ));
                }
                Ok(Some(_)) => {}
                Ok(None) => {
                    return Err(format!(
                        "GetBlockRange({label}) expected {expected_code}, stream ended with OK"
                    ));
                }
            }
        }
        Err(format!(
            "GetBlockRange({label}) expected {expected_code}, received {MAX_NEGATIVE_STREAM_ITEMS} items without error"
        ))
    })
    .await
    .map_err(|_| format!("GetBlockRange({label}) timed out"))?
}

async fn check_tree_state(
    candidate: &mut CompatClient,
    reference: Option<&mut CompatClient>,
    probe_height: u64,
    sapling_and_tip: (u64, Option<&CompactBlock>),
    timeout: Duration,
) -> CompatCheck {
    let (sapling_activation, tip_block) = sapling_and_tip;
    let mut notes = Vec::new();
    if probe_height >= sapling_activation {
        let Some(expected_block) = tip_block else {
            return CompatCheck::fail(
                "tree_state",
                "skipped active tree-state check because GetBlock failed",
            );
        };
        if let Err(detail) =
            verify_active_tree_state(candidate, reference, probe_height, expected_block, timeout)
                .await
        {
            return CompatCheck::fail("tree_state", detail);
        }
        notes.push(format!("height {probe_height} valid"));
    } else {
        notes.push(format!(
            "probe_height {probe_height} is below Sapling activation {sapling_activation}"
        ));
    }
    if sapling_activation > 1 {
        let pre_height = sapling_activation - 1;
        match tokio::time::timeout(
            timeout,
            candidate.get_tree_state(BlockId {
                height: pre_height,
                hash: Vec::new(),
            }),
        )
        .await
        {
            Ok(Err(status)) if status.code() == Code::InvalidArgument => {
                notes.push(format!(
                    "pre-Sapling height {pre_height} returned InvalidArgument"
                ));
            }
            Ok(Err(status)) => {
                return CompatCheck::fail(
                    "tree_state",
                    format!(
                        "GetTreeState({pre_height}) expected InvalidArgument, got {} ({})",
                        status.code(),
                        sanitize_remote(status.message())
                    ),
                );
            }
            Ok(Ok(_)) => {
                return CompatCheck::fail(
                    "tree_state",
                    format!("GetTreeState({pre_height}) expected InvalidArgument, got OK"),
                );
            }
            Err(_) => {
                return CompatCheck::fail(
                    "tree_state",
                    format!("GetTreeState({pre_height}) timed out"),
                );
            }
        }
    } else {
        notes.push("Sapling is active from height 1".to_owned());
    }
    CompatCheck::pass("tree_state", notes.join("; "))
}

async fn verify_active_tree_state(
    candidate: &mut CompatClient,
    reference: Option<&mut CompatClient>,
    probe_height: u64,
    expected_block: &CompactBlock,
    timeout: Duration,
) -> Result<(), String> {
    let request = BlockId {
        height: probe_height,
        hash: Vec::new(),
    };
    let cand_tree = tokio::time::timeout(timeout, candidate.get_tree_state(request.clone()))
        .await
        .map_err(|_| format!("GetTreeState({probe_height}) timed out"))?
        .map_err(|status| {
            format!(
                "GetTreeState({probe_height}) failed: {} ({})",
                status.code(),
                sanitize_remote(status.message())
            )
        })?
        .into_inner();
    if cand_tree.height != probe_height {
        return Err(format!(
            "GetTreeState height mismatch: expected {probe_height}, got {}",
            cand_tree.height
        ));
    }
    if !is_non_empty_even_hex(&cand_tree.sapling_tree) {
        return Err("GetTreeState saplingTree must be non-empty even-length hex".to_owned());
    }
    let tree_block_hash = decode_rpc_block_hash_hex(&cand_tree.hash)
        .map_err(|_| "GetTreeState hash is not a valid 32-byte hex block hash".to_owned())?;
    if encode_internal_block_hash(tree_block_hash).as_slice() != expected_block.hash.as_slice() {
        return Err(format!(
            "GetTreeState({probe_height}) hash does not match GetBlock({probe_height}) hash"
        ));
    }
    if let Some(ref_client) = reference {
        let ref_tree = tokio::time::timeout(timeout, ref_client.get_tree_state(request))
            .await
            .map_err(|_| format!("reference GetTreeState({probe_height}) timed out"))?
            .map_err(|status| {
                format!(
                    "reference GetTreeState({probe_height}) failed: {} ({})",
                    status.code(),
                    sanitize_remote(status.message())
                )
            })?
            .into_inner();
        if !cand_tree.hash.eq_ignore_ascii_case(&ref_tree.hash) {
            return Err(format!("treeState hash mismatch at height {probe_height}"));
        }
        if !cand_tree
            .sapling_tree
            .eq_ignore_ascii_case(&ref_tree.sapling_tree)
        {
            return Err(format!(
                "treeState saplingTree mismatch at height {probe_height}"
            ));
        }
        if !cand_tree
            .orchard_tree
            .eq_ignore_ascii_case(&ref_tree.orchard_tree)
        {
            return Err(format!(
                "treeState orchardTree mismatch at height {probe_height}"
            ));
        }
        if !cand_tree
            .ironwood_tree
            .eq_ignore_ascii_case(&ref_tree.ironwood_tree)
        {
            return Err(format!(
                "treeState ironwoodTree mismatch at height {probe_height}"
            ));
        }
    }
    Ok(())
}

async fn check_unknown_transaction(candidate: &mut CompatClient, timeout: Duration) -> CompatCheck {
    let filter = TxFilter {
        block: None,
        index: 0,
        hash: vec![0_u8; 32],
    };
    let status = match tokio::time::timeout(timeout, candidate.get_transaction(filter)).await {
        Ok(Err(status)) => status,
        Ok(Ok(_)) => {
            return CompatCheck::fail(
                "unknown_transaction",
                "GetTransaction(zero txid) expected NotFound, got OK",
            );
        }
        Err(_) => {
            return CompatCheck::fail("unknown_transaction", "GetTransaction(zero txid) timed out");
        }
    };
    if status.code() != Code::NotFound {
        return CompatCheck::fail(
            "unknown_transaction",
            format!(
                "GetTransaction(zero txid) expected NotFound, got {} ({})",
                status.code(),
                sanitize_remote(status.message())
            ),
        );
    }
    let raw_message = status.message();
    let compatible = raw_message.contains("Transaction not found")
        || raw_message.contains("No such mempool or main chain transaction");
    if compatible {
        CompatCheck::pass(
            "unknown_transaction",
            format!(
                "NotFound with compatible message: {}",
                sanitize_remote(raw_message)
            ),
        )
    } else {
        CompatCheck::fail(
            "unknown_transaction",
            format!(
                "NotFound message lacks wallet-compatible text: {}",
                sanitize_remote(raw_message)
            ),
        )
    }
}

fn is_valid_branch_id(branch_id: &str) -> bool {
    !branch_id.is_empty()
        && branch_id.len() <= 8
        && branch_id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn is_non_empty_even_hex(encoded: &str) -> bool {
    !encoded.is_empty()
        && encoded.len().is_multiple_of(2)
        && encoded.bytes().all(|byte| byte.is_ascii_hexdigit())
}
