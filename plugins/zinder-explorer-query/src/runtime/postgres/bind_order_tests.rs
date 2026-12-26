use zinder_core::Network;
use zinder_postgres::PostgresPoolConfig;
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_testkit::postgres::drop_test_schema;

use super::test_store::one_block_store;
use super::*;
use crate::runtime::{
    ExplorerConfigOverrides, load_explorer_config_with_env,
    supervision_tests::refuse_an_occupied_listen_addr,
};

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn an_unbound_listener_stops_postgres_explorer_before_it_reports_ready() -> eyre::Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_explorer_bind_order_{}", std::process::id());
    let pool = PostgresPoolConfig::new(url.clone().into(), &schema);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);

    let outcome = async {
        // The writer keeps its lease, so the store alone would admit traffic.
        let (writer, network, _) = one_block_store(pool, blobs).await?;
        let occupied = TcpListener::bind("127.0.0.1:0").await?;
        let config = explorer_config(&url, &schema, segments.path(), network, &occupied)?;
        refuse_an_occupied_listen_addr(config).await?;
        writer.release_lease().await?;
        eyre::Ok(())
    }
    .await;
    let cleanup = drop_test_schema(&client, &schema).await;
    driver.abort();
    outcome?;
    cleanup?;
    Ok(())
}

fn explorer_config(
    url: &str,
    schema: &str,
    segments: &std::path::Path,
    network: Network,
    occupied: &TcpListener,
) -> eyre::Result<ExplorerConfig> {
    let environment = [
        ("ZINDER_STORAGE__ENGINE", "postgres"),
        ("ZINDER_STORAGE__POSTGRES__READ_URL", url),
        ("ZINDER_STORAGE__POSTGRES__SCHEMA", schema),
        ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
        ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs"),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__PATH",
            &segments.to_string_lossy(),
        ),
    ]
    .map(|(name, setting)| (name.to_owned(), setting.to_owned()));
    Ok(load_explorer_config_with_env(
        None,
        ExplorerConfigOverrides {
            network: Some(encode_zinder_native_chain_name(network).to_owned()),
            listen_addr: Some(occupied.local_addr()?),
            ..ExplorerConfigOverrides::default()
        },
        environment,
    )?)
}
