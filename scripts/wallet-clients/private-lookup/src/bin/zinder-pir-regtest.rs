use clap::Parser;
use std::net::SocketAddrV4;

/// Follow Zinder Regtest and publish private transparent history and transaction display.
#[derive(Parser)]
struct Args {
    /// Local Zinder WalletQuery endpoint (IPv4 loopback).
    #[arg(long, value_name = "IP:PORT")]
    rpc: SocketAddrV4,
    /// Local zinder-index operations endpoint for writer readiness (IPv4 loopback).
    #[arg(long, value_name = "IP:PORT")]
    index_ops: SocketAddrV4,
    /// Local HTTP listener for Regtest PIR queries and readiness.
    #[arg(long, value_name = "IP:PORT", default_value = zinder_private_wallet_regtest::PIR_ADDRESS)]
    listen: SocketAddrV4,
    /// Save tables and resume this Regtest chain from a local SQLite file.
    #[arg(long, value_name = "FILE")]
    state: Option<std::path::PathBuf>,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    zinder_private_wallet_regtest::serve(args.rpc, args.index_ops, args.listen, args.state).await
}
