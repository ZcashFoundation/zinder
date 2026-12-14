//! Isolated wallet consumer test. Never link the PIR fixture into a Zinder runtime.
mod chain;
mod observer;
mod status;
mod wallet;

use anyhow::{Context, Result, bail, ensure};
use chain::Chain;
use observer::Attempts;
use serde_json::json;
use std::time::Duration;
use zakura_pir_client::transparent::engine::Anchor;
use zinder_private_wallet_regtest::{Withhold, dataset::Dataset, serve_frozen, serve_testnet};
use zinder_proto::compat::lightwalletd::{ChainSpec, TxFilter};

// Height-only readiness can still describe the displaced branch of a reorg.
async fn wait_for_anchor(attempts: &Attempts) -> Result<()> {
    let target: Anchor = serde_json::from_reader(std::io::stdin().lock())?;
    let mut hash = hex::decode(target.hash)?;
    hash.reverse();
    let mut rpc = attempts.client(false).await?;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Ok(response) = rpc.get_latest_block(ChainSpec {}).await {
                let tip = response.into_inner();
                if tip.height == target.height && tip.hash == hash {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("Zinder did not publish the node's block hash")?;
    println!("{}", serde_json::to_string(&attempts.counts())?);
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let routes = std::fs::read_to_string("/proc/net/route")?;
    ensure!(
        !routes
            .lines()
            .skip(1)
            .any(|line| line.split_whitespace().nth(1) == Some("00000000")),
        "fixture requires an isolated network"
    );
    let attempts = Attempts::default();
    let outcome = run(&attempts).await;
    if outcome.is_err() {
        // A failed pass still reports what it attempted, and nothing else.
        println!(
            "{}",
            json!({"error": "failed", "attempts": attempts.counts()})
        );
    }
    outcome
}

async fn run(attempts: &Attempts) -> Result<()> {
    let action = std::env::args().nth(1).context("missing action")?;
    match action.as_str() {
        "wait" => wait_for_anchor(attempts).await?,
        "status" | "status-live" | "verify" | "verify-testnet" | "verify-live" => {
            let dataset = match action.as_str() {
                "status-live" | "verify-live" => Dataset::LiveTestnet,
                "verify-testnet" => Dataset::Testnet,
                _ => Dataset::Regtest,
            };
            let verify = action.starts_with("verify");
            tokio::task::spawn_blocking(move || status::inspect(dataset, verify)).await??
        }
        "publish-testnet" => serve_testnet("/capture".into()).await?,
        "publish" => serve_frozen(Withhold::Nothing).await?,
        "omit-receive" => serve_frozen(Withhold::FirstReceipt).await?,
        "omit-spend-display" => serve_frozen(Withhold::TipSpendDisplay).await?,
        "sync" | "sync-relayed" | "sync-frozen" | "sync-testnet" | "sync-live" => {
            let frozen = action == "sync-frozen";
            let chain = match action.as_str() {
                "sync-relayed" => Chain::relayed(&std::fs::read("/compact.grpc")?)?,
                "sync-testnet" => Chain::testnet(&std::fs::read("/wallet.pb")?)?,
                "sync-live" => Chain::live(&std::fs::read("/wallet.pb")?)?,
                _ => Chain::read(attempts).await?,
            };
            let height = chain.tip();
            let hash = chain.hash(height);
            let audit = attempts.clone();
            let wallet =
                tokio::task::spawn_blocking(move || wallet::sync(chain, audit, frozen)).await??;
            println!(
                "{}",
                json!({"height": height, "hash": hash, "wallet": wallet, "attempts": attempts.counts()})
            );
        }
        "control" => {
            let mut client = attempts.client(true).await?;
            let txid: String = serde_json::from_reader(std::io::stdin().lock())?;
            let hash = hex::decode(txid)?;
            ensure!(hash.len() == 32);
            let raw = client
                .get_transaction(TxFilter {
                    hash,
                    ..Default::default()
                })
                .await?
                .into_inner();
            ensure!(
                !raw.data.is_empty(),
                "positive control returned no transaction"
            );
            println!("{}", json!({"attempts":attempts.counts()}));
        }
        _ => bail!("unexpected action"),
    }
    Ok(())
}
