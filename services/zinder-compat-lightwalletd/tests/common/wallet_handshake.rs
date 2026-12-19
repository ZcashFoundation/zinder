use std::time::Duration;

use eyre::{Result, ensure, eyre};
use zcash_protocol::{
    consensus::{BlockHeight, BranchId, NetworkType, NetworkUpgrade, target_time_between},
    local_consensus::LocalNetwork,
};
use zinder_proto::compat::lightwalletd::{LightdInfo, TreeState};

pub(crate) const SAPLING_ACTIVATION: u32 = 1;
pub(crate) const IRONWOOD_ACTIVATION: u32 = 6;
pub(crate) const NU7_ACTIVATION: u32 = 140;
/// Pending on the live Regtest schedule: no test mines this far.
pub(crate) const NU8_ACTIVATION: u32 = 100_000;
pub(crate) const HANDSHAKE_HEIGHTS: [u32; 3] =
    [NU7_ACTIVATION - 1, NU7_ACTIVATION, NU7_ACTIVATION + 1];

fn activations() -> Result<LocalNetwork> {
    LocalNetwork::new(&[
        (
            NetworkUpgrade::Sapling,
            BlockHeight::from_u32(SAPLING_ACTIVATION),
        ),
        (NetworkUpgrade::Canopy, BlockHeight::from_u32(1)),
        (NetworkUpgrade::Nu5, BlockHeight::from_u32(2)),
        (NetworkUpgrade::Nu6, BlockHeight::from_u32(3)),
        (NetworkUpgrade::Nu6_1, BlockHeight::from_u32(4)),
        (NetworkUpgrade::Nu6_2, BlockHeight::from_u32(5)),
        (
            NetworkUpgrade::Nu6_3,
            BlockHeight::from_u32(IRONWOOD_ACTIVATION),
        ),
        (NetworkUpgrade::Nu7, BlockHeight::from_u32(NU7_ACTIVATION)),
        (NetworkUpgrade::Nu8, BlockHeight::from_u32(NU8_ACTIVATION)),
    ])
    .map_err(|err| eyre!("invalid local activation schedule: {err}"))
}
const MAX_TIP_LAG: Duration = Duration::from_hours(6);

pub(crate) fn check_handshake(
    height: u32,
    reply: &LightdInfo,
    latest_height: u64,
    tree: &TreeState,
) -> Result<()> {
    ensure!(
        reply.block_height == u64::from(height),
        "GetLightdInfo tip at {height}"
    );
    ensure!(
        latest_height == u64::from(height),
        "GetLatestBlock tip at {height}"
    );
    check_android(reply, latest_height)?;
    check_ios(reply, tree)?;
    check_pepper_sync(&reply.lightwallet_protocol_version)?;
    check_librustzcash(reply)?;
    let pending = if height < NU7_ACTIVATION {
        ("NU7", u64::from(NU7_ACTIVATION))
    } else {
        ("NU8", u64::from(NU8_ACTIVATION))
    };
    ensure!(
        (reply.upgrade_name.as_str(), reply.upgrade_height) == pending,
        "unexpected upgradeName or upgradeHeight at {height}"
    );
    Ok(())
}

// zodl-inc/zodl-android-wallet-sdk@cd47af19: CompactBlockProcessor.verifySetup,
// FastestServerFetcher, LightWalletEndpointInfoUnsafe.matchingNetwork, and BlockSpacing.
// Use the test network name and Regtest's activation schedule for the wallet's local parameters.
pub(crate) fn check_android(reply: &LightdInfo, latest_height: u64) -> Result<()> {
    let chain_name = reply.chain_name.to_ascii_lowercase();
    ensure!(
        !chain_name.contains("main") && chain_name.contains("test"),
        "ZODL Android MismatchedNetwork (matchingNetwork failed)"
    );
    ensure!(
        reply.sapling_activation_height == u64::from(SAPLING_ACTIVATION),
        "ZODL Android invalid saplingActivationHeight"
    );
    let served = BlockHeight::try_from(reply.block_height)
        .map_err(|_| eyre!("ZODL Android BadBlockHeight"))?;
    let latest = BlockHeight::try_from(latest_height)
        .map_err(|_| eyre!("ZODL Android toBlockHeight failed for GetLatestBlock"))?;
    let activations = activations()?;
    for (tip, error) in [
        (served, "MismatchedConsensusBranch (GetLightdInfo)"),
        (latest, "consensusBranchId does not match (GetLatestBlock)"),
    ] {
        let branch = u32::from(BranchId::for_height(&activations, tip));
        ensure!(
            reply
                .consensus_branch_id
                .eq_ignore_ascii_case(&format!("{branch:x}")),
            "ZODL Android {error} at {tip}"
        );
    }
    let estimated = BlockHeight::try_from(reply.estimated_height)
        .map_err(|_| eyre!("ZODL Android estimatedHeight does not match"))?;
    ensure!(
        target_time_between(&activations, served, estimated) < MAX_TIP_LAG,
        "ZODL Android estimatedHeight does not match (tip lag reached six hours)"
    );
    Ok(())
}

// zodl-inc/zodl-swift-wallet-sdk@0571cb4e4: ValidateServerAction,
// ConsensusBranchID.fromString, and ServerSyncCheck. Replay the standard-network
// checks with Regtest activation heights so the SDK's custom-network bypass is not used.
pub(crate) fn check_ios(reply: &LightdInfo, tree: &TreeState) -> Result<()> {
    ensure!(
        matches!(reply.chain_name.as_str(), "main" | "test" | "regtest"),
        "ZODL iOS compactBlockProcessorChainName"
    );
    ensure!(
        reply.chain_name == "test",
        "ZODL iOS compactBlockProcessorNetworkMismatch"
    );
    ensure!(
        reply.sapling_activation_height == u64::from(SAPLING_ACTIVATION),
        "ZODL iOS compactBlockProcessorSaplingActivationMismatch"
    );
    let served = i32::try_from(reply.block_height)
        .map_err(|_| eyre!("ZODL iOS compactBlockProcessorServerBlockHeightOutOfRange"))?;
    let served = BlockHeight::from_u32(u32::try_from(served)?);
    let branch = u32::from_str_radix(&reply.consensus_branch_id, 16)
        .map_err(|_| eyre!("ZODL iOS compactBlockProcessorConsensusBranchID"))?;
    let activations = activations()?;
    ensure!(
        branch == u32::from(BranchId::for_height(&activations, served)),
        "ZODL iOS compactBlockProcessorWrongConsensusBranchId at {served}"
    );
    ensure!(
        tree.height == reply.block_height,
        "ZODL iOS GetTreeState returned height {} for tip {served}",
        tree.height
    );
    if served >= BlockHeight::from_u32(IRONWOOD_ACTIVATION) {
        ensure!(
            !tree.ironwood_tree.is_empty(),
            "ZODL iOS compactBlockProcessorServerMissingIronwoodSupport"
        );
    }
    let estimated =
        BlockHeight::from_u32(u32::try_from(reply.estimated_height).unwrap_or(u32::MAX));
    ensure!(
        target_time_between(&activations, served, estimated) <= MAX_TIP_LAG,
        "ZODL iOS ServerSyncCheck.isSynced failed"
    );
    Ok(())
}

// zingolabs/zingolib@846ae80 and EdgeApp/zingolib@c8ceeb9: pepper-sync client
// check_lightwallet_protocol_version and parse_protocol_version.
pub(crate) fn check_pepper_sync(version: &str) -> Result<()> {
    let mut parts = version.trim().trim_start_matches('v').splitn(3, '.');
    let parsed = (|| {
        let major: u64 = parts.next()?.parse().ok()?;
        let minor: u64 = parts.next()?.parse().ok()?;
        let patch: u64 = parts
            .next()?
            .split(|ch: char| !ch.is_ascii_digit())
            .next()?
            .parse()
            .ok()?;
        Some((major, minor, patch))
    })();
    ensure!(
        parsed.is_some_and(|version| version >= (0, 5, 0)),
        "pepper-sync UnsupportedProtocolVersion {version:?}"
    );
    Ok(())
}

// zcash/librustzcash@84ce70bd: zcash_client_backend::proto::service::LightdInfo.
// The height conversions return an error here with the accessor's panic message.
pub(crate) fn check_librustzcash(reply: &LightdInfo) -> Result<()> {
    let chain_name = match reply.chain_name.as_str() {
        "main" => Some(NetworkType::Main),
        "test" => Some(NetworkType::Test),
        "regtest" => Some(NetworkType::Regtest),
        _ => None,
    };
    ensure!(
        chain_name.is_some(),
        "librustzcash LightdInfo::chain_name returned None"
    );
    let branch = u32::from_str_radix(&reply.consensus_branch_id, 16)
        .ok()
        .and_then(|id| BranchId::try_from(id).ok())
        .ok_or_else(|| eyre!("librustzcash LightdInfo::consensus_branch_id returned None"))?;
    for (accessor, height) in [
        ("sapling_activation_height", reply.sapling_activation_height),
        ("block_height", reply.block_height),
        ("estimated_height", reply.estimated_height),
    ] {
        BlockHeight::try_from(height).map_err(|_| {
            eyre!(
                "librustzcash LightdInfo::{accessor}: lightwalletd should provide in-range heights"
            )
        })?;
    }
    if reply.block_height >= u64::from(NU7_ACTIVATION) {
        ensure!(
            branch == BranchId::Nu7,
            "librustzcash expected BranchId::Nu7"
        );
    }
    Ok(())
}
