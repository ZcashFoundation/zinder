//! Compare public PIR publication anchors with a wallet's sync endpoint.

mod chain;
mod metadata;
mod report;

use std::{net::IpAddr, process::ExitCode, time::Duration};

use reqwest::Url;
use tokio::time::{Instant, timeout_at};
use zinder_core::{
    BlockHash, Network,
    wire::{encode_bip70_chain_name, encode_zinder_native_chain_name},
};

use crate::{cli::PirCheckArgs, http_origin};
use chain::Chain;
use report::{Check, Problem, Report};

const DEADLINE: Duration = Duration::from_secs(10);

struct Publication {
    network: String,
    genesis: BlockHash,
    start: u64,
    end: u64,
    hash: BlockHash,
    recent: Option<(u64, u64)>,
}

pub(crate) async fn check(args: &PirCheckArgs) -> ExitCode {
    report::print(inspect(args).await, args.json)
}

fn origin(input: &str) -> Option<Url> {
    let url = http_origin::parse(input)?;
    let host = url.host_str()?;
    let local = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    (url.scheme() == "https" || local).then_some(url)
}

async fn inspect(args: &PirCheckArgs) -> Result<Report, Problem> {
    let base = origin(&args.server).ok_or(Problem::InvalidServer)?;
    let rpc = origin(&args.lightwalletd).ok_or(Problem::InvalidLightwalletd)?;
    let deadline = Instant::now() + DEADLINE;
    // The wallet's direct PIR transport needs HTTP/1.1 at the public origin.
    let client = http_origin::direct_client(DEADLINE)
        .http1_only()
        .build()
        .map_err(|_| Problem::ClientSetup)?;
    let chain = timeout_at(deadline, Chain::connect(&rpc, args.network))
        .await
        .map_err(|_| Problem::Timeout)??;
    let (history, display) = tokio::join!(
        compare(
            &chain,
            args.network,
            deadline,
            metadata::history(&client, &base)
        ),
        compare(
            &chain,
            args.network,
            deadline,
            metadata::display(&client, &base)
        ),
    );
    Ok(Report {
        network: encode_zinder_native_chain_name(args.network),
        tip_height: chain.tip,
        history,
        display,
    })
}

async fn compare(
    chain: &Chain,
    network: Network,
    deadline: Instant,
    fetch: impl Future<Output = Result<Publication, Problem>>,
) -> Check {
    // A slow service must not discard the other publication's result.
    timeout_at(deadline, async {
        let publication = fetch.await?;
        let expected = match network {
            Network::ZcashMainnet => encode_bip70_chain_name(network),
            Network::ZcashTestnet => "testnet",
            Network::ZcashRegtest => "regtest",
            _ => return Err(Problem::WrongNetwork),
        };
        if publication.genesis != network.genesis_hash() || publication.network != expected {
            return Err(Problem::WrongNetwork);
        }
        let anchor = if publication.end > chain.tip {
            None
        } else {
            Some(chain.hash(publication.end).await?)
        };
        Ok(Check::compare(chain.tip, &publication, anchor))
    })
    .await
    .unwrap_or(Err(Problem::Timeout))
    .unwrap_or_else(|status| Check::Failed { status })
}
