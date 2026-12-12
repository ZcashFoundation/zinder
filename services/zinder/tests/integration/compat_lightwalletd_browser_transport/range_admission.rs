use std::time::Duration;

use eyre::{Result, eyre};
use tonic::{Code, Request, transport::Endpoint};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_runtime::PROXY_CLIENT_ADDRESS_HEADER;

use super::CompatProcess;

fn range_endpoint(runtime: &CompatProcess) -> Result<Endpoint> {
    Ok(Endpoint::from_shared(format!("http://{}", runtime.addr))?
        .timeout(Duration::from_secs(5))
        .initial_stream_window_size(32))
}

fn block_range() -> lightwalletd::BlockRange {
    lightwalletd::BlockRange {
        start: Some(lightwalletd::BlockId {
            height: 1,
            hash: Vec::new(),
        }),
        end: Some(lightwalletd::BlockId {
            height: 3,
            hash: Vec::new(),
        }),
        pool_types: vec![lightwalletd::PoolType::Sapling.into()],
    }
}

#[tokio::test]
async fn one_connection_admits_a_head_range_and_four_prefetches() -> Result<()> {
    let runtime = CompatProcess::start("light-wallet", None).await?;
    let endpoint = range_endpoint(&runtime)?;
    let range = block_range();
    let mut wallet = CompactTxStreamerClient::new(endpoint.connect().await?);
    let mut held = Vec::new();
    for _ in 0..5 {
        held.push(wallet.get_block_range(range.clone()).await?.into_inner());
    }
    for stream in held {
        assert_eq!(range_heights(stream).await?, [1, 2, 3]);
    }
    Ok(())
}

#[tokio::test]
async fn shared_ip_quota_admits_parallel_ranges_and_reopened_heads() -> Result<()> {
    for client_key in ["connection", "subnet"] {
        let settings = format!(
            "trust_client_address_header = true\n[lightwalletd.range_admission]\nclient_key = \"{client_key}\""
        );
        let runtime = CompatProcess::start_with_settings("light-wallet", None, &settings).await?;
        let endpoint = range_endpoint(&runtime)?;
        let mut connections = Vec::new();
        let mut heads = Vec::new();
        let request = |ip: &str| {
            let mut request = Request::new(block_range());
            request
                .metadata_mut()
                .insert(PROXY_CLIENT_ADDRESS_HEADER, ip.parse()?);
            Ok::<_, eyre::Report>(request)
        };
        for _ in 0..4 {
            let mut connection = CompactTxStreamerClient::new(endpoint.connect().await?);
            heads.push(
                connection
                    .get_block_range(request("192.0.2.1")?)
                    .await?
                    .into_inner(),
            );
            connections.push(connection);
        }
        for _ in 0..3 {
            drop(heads.remove(0));
            let mut replacement = CompactTxStreamerClient::new(endpoint.connect().await?);
            heads.insert(
                0,
                replacement
                    .get_block_range(request("192.0.2.1")?)
                    .await?
                    .into_inner(),
            );
            connections[0] = replacement;
        }
        for head in heads {
            assert_eq!(range_heights(head).await?, [1, 2, 3]);
        }

        let mut held = Vec::new();
        for connection in &mut connections {
            for _ in 0..4 {
                held.push(
                    connection
                        .get_block_range(request("192.0.2.1")?)
                        .await?
                        .into_inner(),
                );
            }
        }
        let refused = connections[0]
            .get_block_range(request("192.0.2.1")?)
            .await
            .err()
            .ok_or_else(|| eyre!("the proxy IP exceeded its shared quota"))?;
        assert_eq!(refused.code(), Code::Unavailable);
        assert_eq!(
            refused.message(),
            "block-range stream limit reached for this client"
        );
        let independent = connections[0]
            .get_block_range(request("192.0.2.2")?)
            .await?
            .into_inner();
        assert_eq!(range_heights(independent).await?, [1, 2, 3]);
        for stream in held {
            assert_eq!(range_heights(stream).await?, [1, 2, 3]);
        }
    }
    Ok(())
}

async fn range_heights(
    mut blocks: tonic::Streaming<lightwalletd::CompactBlock>,
) -> Result<Vec<u64>> {
    let mut heights = Vec::new();
    while let Some(block) = blocks.message().await? {
        heights.push(block.height);
    }
    Ok(heights)
}
