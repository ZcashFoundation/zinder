use super::*;
use zinder_postgres::{
    PostgresMempoolReader, PostgresMempoolReaderConfig, PostgresProbePool, upgrade_canonical_schema,
};

async fn snapshot_canonical_state(
    client: &tokio_postgres::Client,
    schema: &str,
) -> Result<(i64, i64, i64, i64)> {
    let term: i64 = client
        .query_one(
            &format!("SELECT lease_term FROM {schema}.canonical_writer_fence WHERE id = 1"),
            &[],
        )
        .await?
        .get(0);
    let meta_count: i64 = client
        .query_one(
            &format!("SELECT COUNT(*) FROM {schema}.store_metadata"),
            &[],
        )
        .await?
        .get(0);
    let header_count: i64 = client
        .query_one(&format!("SELECT COUNT(*) FROM {schema}.block_header"), &[])
        .await?
        .get(0);
    let settled_count: i64 = client
        .query_one(
            &format!("SELECT COUNT(*) FROM {schema}.settled_segment_catalog"),
            &[],
        )
        .await?
        .get(0);
    Ok((term, meta_count, header_count, settled_count))
}

fn assert_layout_refused(
    label: &str,
    err: PostgresStoreError,
    expected_substring: &str,
) -> Result<()> {
    let PostgresStoreError::AdmissionRefused { reason } = err else {
        return Err(eyre!("{label}: expected AdmissionRefused, got {err:?}"));
    };
    assert!(
        reason.contains(expected_substring) && reason.contains("canonical rebuild is required"),
        "{label}: expected reason containing {expected_substring:?} and \
         'canonical rebuild is required', got: {reason}"
    );
    Ok(())
}

async fn assert_all_entrypoints_refuse_and_preserve_state(
    env: &PostgresTestEnv,
    network: Network,
    expected_substring: &str,
) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    tokio::spawn(connection);
    let initial = snapshot_canonical_state(&client, &env.schema_name).await?;

    let reader_err = PostgresCanonicalReader::open(env.reader_config(network, false))
        .await
        .err()
        .ok_or_else(|| eyre!("PostgresCanonicalReader::open unexpectedly succeeded"))?;
    assert_layout_refused(
        "PostgresCanonicalReader::open",
        reader_err,
        expected_substring,
    )?;

    let probe_err = probe_ready_store(&env.read_pool_config(), network)
        .await
        .err()
        .ok_or_else(|| eyre!("probe_ready_store unexpectedly succeeded"))?;
    assert_layout_refused("probe_ready_store", probe_err, expected_substring)?;

    let probe_pool = PostgresProbePool::new_async(env.read_pool_config()).await?;
    let pool_probe_err = probe_pool
        .probe_ready_store(network)
        .await
        .err()
        .ok_or_else(|| eyre!("PostgresProbePool::probe_ready_store unexpectedly succeeded"))?;
    assert_layout_refused(
        "PostgresProbePool::probe_ready_store",
        pool_probe_err,
        expected_substring,
    )?;

    let writer_admit_err = PostgresCanonicalWriter::admit_writer(&env.write_pool_config(), network)
        .await
        .err()
        .ok_or_else(|| eyre!("PostgresCanonicalWriter::admit_writer unexpectedly succeeded"))?;
    assert_layout_refused(
        "PostgresCanonicalWriter::admit_writer",
        writer_admit_err,
        expected_substring,
    )?;

    let mempool_err = PostgresMempoolReader::open(PostgresMempoolReaderConfig {
        pool: env.read_pool_config(),
        expected_network: network,
    })
    .await
    .err()
    .ok_or_else(|| eyre!("PostgresMempoolReader::open unexpectedly succeeded"))?;
    assert_layout_refused(
        "PostgresMempoolReader::open",
        mempool_err,
        expected_substring,
    )?;

    let upgrade_err = upgrade_canonical_schema(&env.write_pool_config(), network)
        .await
        .err()
        .ok_or_else(|| eyre!("upgrade_canonical_schema unexpectedly succeeded"))?;
    assert_layout_refused("upgrade_canonical_schema", upgrade_err, expected_substring)?;

    let final_state = snapshot_canonical_state(&client, &env.schema_name).await?;
    assert_eq!(
        final_state, initial,
        "source rows and writer fence term must not change on refused admission"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn legacy_v1_and_mixed_canonical_layouts_are_refused_without_mutation() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let env = PostgresTestEnv::setup("legacy_v1_layout").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;

    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    tokio::spawn(connection);
    let schema = &env.schema_name;

    // 1. Old v1 pre-split canonical schema: settled_raw_block_segment_catalog absent,
    //    obsolete raw_block_* columns present on settled_segment_catalog.
    client
        .batch_execute(&format!(
            "DROP TABLE {schema}.settled_raw_block_segment_catalog;
             ALTER TABLE {schema}.settled_segment_catalog
                 ADD COLUMN raw_block_content_sha256 BYTEA NULL,
                 ADD COLUMN raw_block_file_sha256 BYTEA NULL,
                 ADD COLUMN raw_block_index_sha256 BYTEA NULL,
                 ADD COLUMN raw_block_byte_len INT8 NULL;"
        ))
        .await?;
    assert_all_entrypoints_refuse_and_preserve_state(
        &env,
        network,
        "settled_raw_block_segment_catalog",
    )
    .await?;

    // 2. Mixed layout: manually add settled_raw_block_segment_catalog alongside the
    //    obsolete raw_block_* columns still on settled_segment_catalog.
    client
        .batch_execute(&format!(
            "CREATE TABLE {schema}.settled_raw_block_segment_catalog (
                 start_height INT8 PRIMARY KEY,
                 end_height INT8 NOT NULL UNIQUE,
                 end_hash BYTEA NOT NULL,
                 segment_blocks INT4 NOT NULL,
                 raw_block_content_sha256 BYTEA NOT NULL,
                 raw_block_file_sha256 BYTEA NOT NULL,
                 raw_block_index_sha256 BYTEA NOT NULL,
                 raw_block_byte_len INT8 NOT NULL
             );"
        ))
        .await?;
    assert_all_entrypoints_refuse_and_preserve_state(
        &env,
        network,
        "obsolete pre-split raw-block column(s)",
    )
    .await?;

    // 3. Incomplete settled_raw_block_segment_catalog: drop obsolete columns from
    //    settled_segment_catalog, but drop a required column from settled_raw_block_segment_catalog.
    client
        .batch_execute(&format!(
            "ALTER TABLE {schema}.settled_segment_catalog
                 DROP COLUMN raw_block_content_sha256,
                 DROP COLUMN raw_block_file_sha256,
                 DROP COLUMN raw_block_index_sha256,
                 DROP COLUMN raw_block_byte_len;
             ALTER TABLE {schema}.settled_raw_block_segment_catalog
                 DROP COLUMN raw_block_byte_len;"
        ))
        .await?;
    assert_all_entrypoints_refuse_and_preserve_state(&env, network, "raw_block_byte_len").await?;

    env.cleanup().await
}
