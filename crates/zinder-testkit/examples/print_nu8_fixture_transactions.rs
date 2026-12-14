//! Prints the non-coinbase transactions of the NU8 Regtest chain fixture from
//! its NU8 activation block to its tip, one JSON line per block:
//! `{"height": H, "transactions": ["HEX", ...]}`.
//!
//! The fixture's block headers commit to an authorizing data root that
//! predates the current version 7 authorizing digest, so a node that checks
//! block commitments refuses the blocks from NU8 onward. Their transactions
//! still verify, so `scripts/load-nu8-regtest-chain.sh` submits the blocks
//! below NU8 and replays these transactions at their original heights.

use zinder_core::BlockHeight;
use zinder_testkit::{NU8_ACTIVATION_HEIGHT, Nu8RegtestChain};

#[allow(
    clippy::print_stdout,
    reason = "operator-facing binary that emits JSON lines for a loader script"
)]
fn main() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let tip = chain.tip()?.height.value();
    for height in NU8_ACTIVATION_HEIGHT.value()..=tip {
        let height = BlockHeight::new(height);
        let transactions = (1..chain.oracles(height).len())
            .map(|index| chain.transaction_bytes(height, index).map(hex::encode))
            .collect::<eyre::Result<Vec<_>>>()?;
        println!(
            "{}",
            serde_json::json!({ "height": height.value(), "transactions": transactions })
        );
    }
    Ok(())
}
