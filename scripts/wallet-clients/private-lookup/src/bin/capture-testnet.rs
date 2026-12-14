//! Fetch a fixed public history before the isolated wallet is started.
//! Every request depends solely on the public range.
use anyhow::Result;
use clap::Parser;
use std::{fs, path::PathBuf, time::Duration};
use tokio::time::timeout;
use zinder_private_wallet_regtest::capture_testnet;

/// Fetch the fixed public Testnet sample for the private lookup check.
#[derive(Parser)]
struct Args {
    /// New directory for the publisher inputs, wallet scan, and capture details.
    directory: PathBuf,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let args = Args::parse();
    fs::create_dir(&args.directory)?;
    timeout(Duration::from_secs(420), capture_testnet(&args.directory)).await?
}
