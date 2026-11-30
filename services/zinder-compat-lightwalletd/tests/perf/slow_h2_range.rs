//! Frame-budget regression through the lightwalletd compatibility listener.

#[path = "../../../../scripts/h2-range-client/src/stream.rs"]
mod stream;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use eyre::{Result, WrapErr as _, ensure};
use futures_util::future::try_join_all;
use tokio::net::TcpListener;
use tonic::codec::CompressionEncoding;
use zinder_compat_lightwalletd::{CanonicalReaderSlot, CompactBlocksGrpcAdapter};
use zinder_core::{
    BlockHeight, BlockId, CompactBlockArtifact, CompactChainMetadata, CompactSaplingSpend,
    CompactTransaction, CompactTransactionData, CompactTransparentOutput, Network, TransactionId,
};
use zinder_query::RocksDbCanonicalReader;
use zinder_runtime::{ClientAddressSource, ResponseCompression, public_grpc_server};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    sample_regtest_upgrade_activations,
};

use stream::{BLOCKS, RangeCase, SPEND_INTERVAL, check_range};

/// Every 100th block carries one transaction with a Sapling spend and a
/// transparent output, which encodes to a `CompactBlock` under 256 bytes. The
/// other blocks are empty.
fn sparse_chain() -> Result<ChainFixture> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(BLOCKS);
    for block in chain.blocks().to_vec() {
        let height = block.height.value();
        let transactions = if height % SPEND_INTERVAL == 0 {
            let transaction_id = |slot: u8| {
                let mut bytes = [slot; 32];
                bytes[..4].copy_from_slice(&height.to_le_bytes());
                TransactionId::from_bytes(bytes)
            };
            let spend_id = transaction_id(0x55);
            chain = chain
                .with_transaction_rows(FixtureTransactionRows::coinbase(
                    transaction_id(0xc0),
                    block.height,
                    block.hash,
                    b"sparse coinbase".as_slice(),
                ))
                .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                    spend_id,
                    block.height,
                    block.hash,
                    1,
                    b"sparse spend".as_slice(),
                ));
            vec![CompactTransaction {
                index: 1,
                transaction_id: spend_id,
                data: CompactTransactionData {
                    sapling_spends: vec![CompactSaplingSpend {
                        nullifier: [0x21; 32],
                    }],
                    transparent_outputs: vec![CompactTransparentOutput {
                        value_zat: 1_000,
                        script_pub_key: vec![0x51],
                    }],
                    ..CompactTransactionData::default()
                },
            }]
        } else {
            Vec::new()
        };
        let parent_hash = if height == 1 {
            Network::ZcashRegtest.genesis_hash()
        } else {
            block.parent_hash
        };
        chain = chain.with_compact_block_artifact(CompactBlockArtifact::new(
            BlockId::new(block.height, block.hash),
            parent_hash,
            block.block_time_seconds,
            transactions,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )?);
    }
    Ok(chain)
}

async fn workspace_matrix(address: SocketAddr) -> Result<()> {
    let mut cases = Vec::new();
    for encoding in [
        None,
        Some(CompressionEncoding::Gzip),
        Some(CompressionEncoding::Zstd),
    ] {
        for transparent in [false, true] {
            for descending in [false, true] {
                for budget in [None, Some(25_600)] {
                    cases.push(async move {
                        let case = RangeCase {
                            encoding,
                            transparent,
                            descending,
                        };
                        let mut builder = h2::client::Builder::new();
                        if let Some(budget) = budget {
                            builder.data_frame_budget(budget);
                        }
                        let report = check_range(address, &mut builder, case)
                            .await
                            .wrap_err_with(|| format!("{case:?}, DATA frame budget {budget:?}"))?;
                        Ok::<_, eyre::Report>(format!("budget={budget:?} {report}"))
                    });
                }
            }
        }
    }

    let reports = try_join_all(cases).await?;
    record_reports(&reports.join("\n"));
    Ok(())
}

#[allow(
    clippy::print_stderr,
    reason = "Record wire frame counts in nextest output"
)]
fn record_reports(report: &str) {
    eprintln!("{report}");
}

async fn historical_clients(address: SocketAddr) -> Result<()> {
    let Some(clients) = std::env::var_os("ZINDER_TEST_H2_RANGE_CLIENTS") else {
        return Ok(());
    };
    let clients = std::path::PathBuf::from(clients);
    for version in ["0.4.15", "0.4.16", "0.4.18", "0.4.20"] {
        let output = tokio::process::Command::new(clients.join(version))
            .arg(address.to_string())
            .kill_on_drop(true)
            .output()
            .await?;
        let report = String::from_utf8(output.stdout)?;
        ensure!(
            output.status.success(),
            "h2 {version} failed: {report}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        record_reports(&format!("h2 {version}\n{report}"));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sparse_range_completes_for_slow_h2_clients() -> Result<()> {
    let chain = sparse_chain()?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(BLOCKS)),
        &sample_regtest_upgrade_activations(),
    )?;
    let mut paths = writer.into_serving_store_fixture()?;
    let (canonical, _) = paths.take_readers()?;
    let slot = CanonicalReaderSlot::new(Arc::new(RocksDbCanonicalReader::new(canonical)?));
    let adapter = CompactBlocksGrpcAdapter::new(slot)
        .with_response_compression(ResponseCompression::DISABLED.with_gzip().with_zstd());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(
        public_grpc_server(ClientAddressSource::Connection)
            .add_service(adapter.into_server())
            .serve_with_incoming(listener),
    );
    let checked = tokio::time::timeout(Duration::from_mins(4), async {
        workspace_matrix(address).await?;
        historical_clients(address).await
    })
    .await;
    server.abort();
    checked??;
    Ok(())
}
