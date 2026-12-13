//! Run the publisher and the shielded-only scanner as separate clients.
use clap::{Parser, Subcommand};
use std::path::PathBuf;

/// Follow the public Testnet branch for a private wallet check.
#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    action: Action,
}
#[derive(Subcommand)]
enum Action {
    /// Serve script history and display on a private Unix socket.
    Publish {
        /// File for the exclusive local Testnet checkpoint.
        #[arg(long)]
        state: PathBuf,
        /// New Unix socket in a private directory.
        #[arg(long)]
        socket: PathBuf,
        /// Hold a new publication at this height to check wallet catch-up.
        #[arg(long)]
        through: Option<u64>,
    },
    /// Update the wallet's shielded compact scan from a separate TLS connection.
    Scan {
        /// File containing shielded compact blocks.
        #[arg(long)]
        output: PathBuf,
        /// Stop at this height. Defaults to the current public tip.
        #[arg(long)]
        through: Option<u64>,
    },
}
#[tokio::main(worker_threads = 2)]
async fn main() -> anyhow::Result<()> {
    match Args::parse().action {
        Action::Publish {
            state,
            socket,
            through,
        } => zinder_private_wallet_regtest::follow_testnet(state, socket, through).await,
        Action::Scan { output, through } => {
            println!(
                "{}",
                zinder_private_wallet_regtest::scan_testnet(&output, through).await?
            );
            Ok(())
        }
    }
}
