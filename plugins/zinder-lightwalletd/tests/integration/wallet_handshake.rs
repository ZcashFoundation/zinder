use eyre::{Result, WrapErr as _};
use zinder_proto::compat::lightwalletd::{LightdInfo, TreeState};

use crate::common::wallet_handshake::{
    HANDSHAKE_HEIGHTS, check_android, check_handshake, check_ios, check_librustzcash,
    check_pepper_sync,
};

#[test]
fn wallet_predicates_accept_both_branches_and_the_pending_upgrade() -> Result<()> {
    for height in HANDSHAKE_HEIGHTS {
        let (reply, tree) = fixture(u64::from(height));
        check_handshake(height, &reply, u64::from(height), &tree)
            .wrap_err_with(|| format!("wallet handshake at height {height}"))?;
    }
    Ok(())
}

#[test]
fn android_rejects_a_branch_for_the_other_side_of_activation() -> Result<()> {
    let (mut reply, _) = fixture(139);
    assert_rejection(
        check_android(&reply, 140),
        "consensusBranchId does not match",
    );
    "77190ad9".clone_into(&mut reply.consensus_branch_id);
    assert_rejection(check_android(&reply, 140), "MismatchedConsensusBranch");
    let (mut reply, _) = fixture(140);
    "Testnet".clone_into(&mut reply.chain_name);
    reply.consensus_branch_id.make_ascii_uppercase();
    check_android(&reply, 140)?;
    "main".clone_into(&mut reply.chain_name);
    assert_rejection(check_android(&reply, 140), "MismatchedNetwork");
    Ok(())
}

#[test]
fn ios_rejects_a_prefixed_branch_and_missing_or_misaligned_ironwood() {
    let (mut reply, mut tree) = fixture(140);
    tree.ironwood_tree.clear();
    assert_rejection(
        check_ios(&reply, &tree),
        "compactBlockProcessorServerMissingIronwoodSupport",
    );
    tree.height = 139;
    assert_rejection(check_ios(&reply, &tree), "GetTreeState returned height 139");
    "0x77190ad9".clone_into(&mut reply.consensus_branch_id);
    assert_rejection(
        check_ios(&reply, &tree),
        "compactBlockProcessorConsensusBranchID",
    );
}

#[test]
fn ios_distinguishes_an_unknown_chain_name_from_a_network_mismatch() {
    let (mut reply, tree) = fixture(140);
    "regtest".clone_into(&mut reply.chain_name);
    assert_rejection(
        check_ios(&reply, &tree),
        "compactBlockProcessorNetworkMismatch",
    );
    "Testnet".clone_into(&mut reply.chain_name);
    assert_rejection(check_ios(&reply, &tree), "compactBlockProcessorChainName");
}

#[test]
fn wallet_lag_checks_use_the_spacing_of_the_blocks_after_the_tip() -> Result<()> {
    let (mut reply, tree) = fixture(139);
    reply.estimated_height += 863;
    check_android(&reply, 139)?;
    check_ios(&reply, &tree)?;
    reply.estimated_height += 1;
    assert_rejection(check_android(&reply, 139), "estimatedHeight does not match");
    check_ios(&reply, &tree)?;
    reply.estimated_height += 1;
    assert_rejection(check_ios(&reply, &tree), "ServerSyncCheck.isSynced failed");
    Ok(())
}

#[test]
fn pepper_sync_accepts_the_minimum_and_ignores_patch_suffixes() -> Result<()> {
    for version in ["0.5.0", " v0.5.0-rc.1 ", "v0.6.0+build.4"] {
        check_pepper_sync(version)?;
    }
    for version in ["", "wallet", "v0.5", "v0.5.rc1", "v0.4.9"] {
        assert_rejection(check_pepper_sync(version), "UnsupportedProtocolVersion");
    }
    Ok(())
}

#[test]
fn librustzcash_rejects_unknown_branches_and_out_of_range_heights() {
    let (mut reply, _) = fixture(140);
    reply.estimated_height = u64::from(u32::MAX) + 1;
    assert_rejection(check_librustzcash(&reply), "LightdInfo::estimated_height");
    reply.estimated_height = 140;
    "deadbeef".clone_into(&mut reply.consensus_branch_id);
    assert_rejection(
        check_librustzcash(&reply),
        "consensus_branch_id returned None",
    );
}

fn assert_rejection(outcome: Result<()>, message: &str) {
    let rejection = outcome.err();
    assert!(
        rejection
            .as_ref()
            .is_some_and(|error| error.to_string().contains(message)),
        "expected {message}, got {rejection:?}",
    );
}

fn fixture(height: u64) -> (LightdInfo, TreeState) {
    let (branch, pending_name, pending_height) = if height == 139 {
        ("37a5165b", "NU7", 140)
    } else {
        ("77190ad9", "NU8", 100_000)
    };
    (
        LightdInfo {
            chain_name: "test".to_owned(),
            sapling_activation_height: 1,
            consensus_branch_id: branch.to_owned(),
            block_height: height,
            estimated_height: height,
            upgrade_name: pending_name.to_owned(),
            upgrade_height: pending_height,
            lightwallet_protocol_version: "v0.6.0".to_owned(),
            ..Default::default()
        },
        TreeState {
            height,
            ironwood_tree: "000000".to_owned(),
            ..Default::default()
        },
    )
}
