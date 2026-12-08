//! A served chain held below a network upgrade the writer cannot decode.

use eyre::{Result, eyre};
use zinder_core::{BlockHeight, Network, TransactionId};
use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
use zinder_proto::wire::upgrade_not_decodable_refusal;
use zinder_store::RawBlobRetention;

use crate::{ChainFixture, FixtureTransactionRows};

/// Consensus branch of the upgrade the held writer cannot decode.
pub const UNDECODABLE_TEST_BRANCH_ID: u32 = 0xFFFF_FFF0;

/// A two-block Regtest chain whose first block mines `transaction_id`.
///
/// # Errors
///
/// Returns an error when the fixture does not build block 1.
pub fn chain_mining_at_height_one(
    raw_blob_retention: RawBlobRetention,
    transaction_id: TransactionId,
) -> Result<ChainFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(raw_blob_retention)
        .extend_blocks(2);
    let block = chain
        .block_at(BlockHeight::new(1))
        .cloned()
        .ok_or_else(|| eyre!("fixture must contain height 1"))?;
    Ok(
        chain.with_transaction_rows(FixtureTransactionRows::coinbase(
            transaction_id,
            block.height,
            block.hash,
            vec![0x01, 0x02],
        )),
    )
}

/// Checks that `refused` refuses a tip answer while the writer holds below
/// block `held_below` of [`UNDECODABLE_TEST_BRANCH_ID`], and tells the caller
/// not to retry.
///
/// # Errors
///
/// Returns an error naming the first difference.
pub fn check_upgrade_park_refusal(refused: &tonic::Status, held_below: u32) -> Result<()> {
    if refused.code() != tonic::Code::Unavailable {
        return Err(eyre!("expected UNAVAILABLE, got {refused:?}"));
    }
    let pushback = refused
        .metadata()
        .get("grpc-retry-pushback-ms")
        .map(tonic::metadata::MetadataValue::to_str)
        .transpose()?;
    if pushback != Some("-1") {
        return Err(eyre!("expected a pushback of -1, got {refused:?}"));
    }
    let held = upgrade_not_decodable_refusal(refused)
        .ok_or_else(|| eyre!("not an upgrade hold refusal: {refused:?}"))?;
    let expected = UpgradeNotDecodableDetail {
        height: held_below,
        consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
        transaction_version: None,
    };
    if held != expected {
        return Err(eyre!("expected a hold at {expected:?}, got {held:?}"));
    }
    Ok(())
}
