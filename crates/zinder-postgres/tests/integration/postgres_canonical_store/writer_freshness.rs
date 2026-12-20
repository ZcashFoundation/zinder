//! Writer freshness and reorg halts under least-privilege roles.
//!
//! The writer publishes with read, insert, and update access to
//! `writer_freshness` and `canonical_writer_reorg_halt`. Readers need
//! only select access to both tables.

use std::time::SystemTime;

use zinder_core::{ChainEpoch, ChainFreshness, ChainFreshnessState, UpstreamHeights};

use super::*;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_writer_attestation_reaches_a_select_only_reader_while_its_lease_holds() -> Result<()> {
    let env = PostgresTestEnv::setup("writer_freshness").await?;
    let (builder, _reader, epoch) = open_mempool_store(&env, Duration::from_secs(60)).await?;
    let released = builder.writer_freshness_publisher();
    builder.release_lease().await?;
    let roles = LeastPrivilegeRoles::create(&env).await?;
    let outcome = check_attestation(&env, &roles, &released, epoch).await;
    roles.drop_roles().await?;
    outcome?;
    env.cleanup().await
}

/// A reader whose backend `statement_timeout` guards its reads finds no
/// attestation and no mempool writer, as a reader without that guard does,
/// and then reads the attestation once the writer publishes one.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn absent_rows_read_as_absent_under_a_backend_statement_timeout() -> Result<()> {
    let env = PostgresTestEnv::setup("freshness_timeout").await?;
    let writer = build_fee_test_writer(&env).await?;
    let mut reader_config =
        env.reader_config(sample_regtest_upgrade_activations().network(), false);
    reader_config.pool.database_url = env.backend_statement_timeout_url(5_000);
    let (reader, _, _) = PostgresCanonicalReader::open(reader_config).await?;
    let mempool = reader.mempool_reader();

    assert_eq!(mempool.writer_freshness().await?, None);
    assert!(matches!(
        mempool.uncertified_for().await,
        Err(PostgresStoreError::MempoolUnavailable)
    ));

    let published = writer
        .writer_freshness_publisher()
        .publish(
            &attestation(
                ChainFreshnessState::Disconnected,
                None,
                UpstreamHeights::default(),
            ),
            Duration::ZERO,
        )
        .await?;
    assert!(published, "the lease holder publishes");
    assert_eq!(
        mempool.writer_freshness().await?.map(|read| read.state),
        Some(ChainFreshnessState::Disconnected)
    );
    writer.release_lease().await?;
    env.cleanup().await
}

/// The attestation is read with the store's admitted schedule.
///
/// Its revision and table fingerprint let a reader tell that a writer
/// admitted a schedule revision at an unchanged tip after a serving snapshot
/// was taken.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_attestation_is_read_with_the_admitted_schedule_revision() -> Result<()> {
    let env = PostgresTestEnv::setup("freshness_schedule_revision").await?;
    let mut writer = build_fee_test_writer(&env).await?;
    let activations = sample_regtest_upgrade_activations();
    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let mempool = reader.mempool_reader();
    let published = writer
        .writer_freshness_publisher()
        .publish(
            &attestation(
                ChainFreshnessState::Current,
                None,
                UpstreamHeights::default(),
            ),
            Duration::ZERO,
        )
        .await?;
    assert!(published, "the lease holder publishes");
    let admitted = mempool
        .writer_attestation()
        .await?
        .ok_or_else(|| eyre!("the published attestation was not read"))?;

    let mut entries = activations.activations().to_vec();
    let last = entries
        .last_mut()
        .filter(|upgrade| upgrade.activation_height > BlockHeight::new(2))
        .ok_or_else(|| eyre!("the last upgrade must activate above the tip"))?;
    last.activation_height = BlockHeight::new(last.activation_height.value() + 1);
    let revised_table = NetworkUpgradeActivations::new(activations.network(), entries)?;
    writer
        .admit_network_upgrade_schedule(&revised_table)
        .await?;
    let revised = mempool
        .writer_attestation()
        .await?
        .ok_or_else(|| eyre!("the attestation was not read after the revision"))?;

    assert_eq!(
        revised.network_upgrade_schedule_revision,
        admitted.network_upgrade_schedule_revision + 1
    );
    let fingerprint = |table: &NetworkUpgradeActivations| {
        table
            .fingerprint(zinder_core::NetworkUpgradeActivationsFingerprintVersion::CURRENT)
            .as_bytes()
    };
    assert_eq!(
        admitted.network_upgrade_schedule_fingerprint,
        fingerprint(&activations)
    );
    assert_eq!(
        revised.network_upgrade_schedule_fingerprint,
        fingerprint(&revised_table)
    );
    assert_eq!(revised.freshness.state, admitted.freshness.state);
    writer.release_lease().await?;
    env.cleanup().await
}

async fn check_halt_grants(
    writer: &PostgresCanonicalWriter,
    reader: &PostgresCanonicalReader,
) -> Result<()> {
    // The first halt inserts the row. The second updates the cleared row.
    for _ in 0..2 {
        writer.record_reorg_halt(REORG_HALT).await?;
        assert_eq!(writer.reorg_halt().await?, Some(REORG_HALT));
        let (_, halted) = reader.refresh_snapshot().await?;
        assert_eq!(halted.reorg_window_exceeded, Some(REORG_HALT));
        assert!(writer.clear_reorg_halt().await?);
        let (_, cleared) = reader.refresh_snapshot().await?;
        assert_eq!(cleared.epoch, halted.epoch);
        assert_eq!(cleared.reorg_window_exceeded, None);
    }
    Ok(())
}

async fn check_attestation(
    env: &PostgresTestEnv,
    roles: &LeastPrivilegeRoles,
    released: &PostgresWriterFreshnessPublisher,
    epoch: ChainEpoch,
) -> Result<()> {
    let mut writer_config = env.writer_config("fresh-writer", 2, Duration::from_secs(60));
    writer_config.pool.database_url = role_url(env, &roles.writer)?;
    let writer = PostgresCanonicalWriter::open_ready(
        writer_config,
        epoch.network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &sample_regtest_upgrade_activations(),
    )
    .await?;
    let mut reader_config = env.reader_config(epoch.network, false);
    reader_config.pool.database_url = role_url(env, &roles.reader)?;
    let (reader, _, _) = PostgresCanonicalReader::open(reader_config).await?;
    check_halt_grants(&writer, &reader).await?;
    let mempool = reader.mempool_reader();
    assert_eq!(mempool.writer_freshness().await?, None);

    let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
    let upstream = UpstreamHeights {
        committed_height: Some(tip.height),
        estimated_height: Some(tip.height),
    };
    let observed_age = Duration::from_millis(250);
    let published = writer
        .writer_freshness_publisher()
        .publish(
            &attestation(ChainFreshnessState::Current, Some(tip), upstream),
            observed_age,
        )
        .await?;
    assert!(published, "the lease holder publishes");
    let read = mempool
        .writer_freshness()
        .await?
        .ok_or_else(|| eyre!("the reader must see the writer's attestation"))?;
    assert_eq!(read.state, ChainFreshnessState::Current);
    assert_eq!(read.confirmed_block, Some(tip));
    assert_eq!(read.upstream, upstream);
    let age = read
        .age
        .ok_or_else(|| eyre!("a published attestation carries its age"))?;
    assert!(
        age >= observed_age && age < observed_age + Duration::from_secs(30),
        "the database clock ages the attestation from its observation: {age:?}"
    );

    let refused = released
        .publish(
            &attestation(
                ChainFreshnessState::Disconnected,
                None,
                UpstreamHeights::default(),
            ),
            Duration::ZERO,
        )
        .await?;
    assert!(
        !refused,
        "a writer that released its lease must not publish"
    );
    let kept = mempool
        .writer_freshness()
        .await?
        .ok_or_else(|| eyre!("the current writer's attestation stays readable"))?;
    assert_eq!(kept.state, ChainFreshnessState::Current);
    check_outage_age(&writer.writer_freshness_publisher(), &mempool).await?;
    check_tip_regression(&writer, &reader, &mempool, epoch).await?;
    writer.release_lease().await?;
    check_successor_term(env, roles, epoch, &mempool).await
}

async fn check_outage_age(
    publisher: &PostgresWriterFreshnessPublisher,
    mempool: &zinder_postgres::PostgresMempoolReader,
) -> Result<()> {
    let outage_age = Duration::from_secs(30);
    let disconnected = attestation(
        ChainFreshnessState::Disconnected,
        None,
        UpstreamHeights::default(),
    );
    assert!(publisher.publish(&disconnected, outage_age).await?);
    let observation = mempool
        .writer_freshness()
        .await?
        .ok_or_else(|| eyre!("missing outage observation"))?;
    assert!(
        observation.age.is_some_and(|age| age >= outage_age),
        "a state transition must not make an older observation look fresh"
    );
    Ok(())
}

async fn check_tip_regression(
    writer: &PostgresCanonicalWriter,
    reader: &PostgresCanonicalReader,
    mempool: &zinder_postgres::PostgresMempoolReader,
    epoch: ChainEpoch,
) -> Result<()> {
    let tip = epoch.visible_tip_height;
    let first_lower = BlockHeight::new(tip.value().saturating_sub(1));
    let deeper_lower = BlockHeight::new(tip.value().saturating_sub(2));
    let publisher = writer.writer_freshness_publisher();

    let regressed_at = |observed: BlockHeight| {
        attestation(
            ChainFreshnessState::AwaitingReplacement,
            None,
            UpstreamHeights {
                committed_height: Some(observed),
                estimated_height: None,
            },
        )
    };
    assert!(
        publisher
            .publish(&regressed_at(first_lower), Duration::ZERO)
            .await?
    );
    let (_, fence) = reader.refresh_snapshot().await?;
    assert_eq!(
        fence.upstream_tip_regressed,
        Some(zinder_postgres::PostgresWriterTipRegression {
            local_tip_height: tip,
            observed_tip_height: first_lower,
        })
    );
    assert_mempool_regression_immediate(mempool, tip, first_lower).await?;

    // A second rewind moves the observed tip lower monotonically.
    assert!(
        publisher
            .publish(&regressed_at(deeper_lower), Duration::ZERO)
            .await?
    );
    let (_, deeper_fence) = reader.refresh_snapshot().await?;
    assert_eq!(
        deeper_fence.upstream_tip_regressed,
        Some(zinder_postgres::PostgresWriterTipRegression {
            local_tip_height: tip,
            observed_tip_height: deeper_lower,
        })
    );
    assert_regression_ignores_disconnected_and_clears_on_current(
        &publisher,
        reader,
        epoch,
        first_lower,
    )
    .await
}

async fn assert_regression_ignores_disconnected_and_clears_on_current(
    publisher: &PostgresWriterFreshnessPublisher,
    reader: &PostgresCanonicalReader,
    epoch: ChainEpoch,
    first_lower: BlockHeight,
) -> Result<()> {
    let tip = epoch.visible_tip_height;
    let disconnected = attestation(
        ChainFreshnessState::Disconnected,
        None,
        UpstreamHeights::default(),
    );
    assert!(publisher.publish(&disconnected, Duration::ZERO).await?);
    assert_eq!(
        reader.refresh_snapshot().await?.1.upstream_tip_regressed,
        None
    );

    let regressed = attestation(
        ChainFreshnessState::AwaitingReplacement,
        None,
        UpstreamHeights {
            committed_height: Some(first_lower),
            estimated_height: None,
        },
    );
    assert!(publisher.publish(&regressed, Duration::ZERO).await?);
    assert!(
        reader
            .refresh_snapshot()
            .await?
            .1
            .upstream_tip_regressed
            .is_some()
    );
    let current = attestation(
        ChainFreshnessState::Current,
        Some(BlockId::new(tip, epoch.visible_tip_hash)),
        UpstreamHeights {
            committed_height: Some(tip),
            estimated_height: None,
        },
    );
    assert!(publisher.publish(&current, Duration::ZERO).await?);
    assert_eq!(
        reader.refresh_snapshot().await?.1.upstream_tip_regressed,
        None
    );
    Ok(())
}

async fn assert_mempool_regression_immediate(
    mempool: &zinder_postgres::PostgresMempoolReader,
    tip: BlockHeight,
    observed: BlockHeight,
) -> Result<()> {
    let start = std::time::Instant::now();
    assert!(matches!(
        mempool
            .snapshot_page_waiting_for_tip(
                std::num::NonZeroU32::MIN,
                zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await,
        Err(PostgresStoreError::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        }) if local_tip_height == tip && observed_tip_height == observed
    ));
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "mempool read must fail immediately on tip regression without certification wait"
    );
    assert!(matches!(
        mempool
            .transaction_lookup(zinder_core::TransactionId::from_bytes([0x11; 32]))
            .await,
        Err(PostgresStoreError::UpstreamTipRegressed { .. })
    ));
    assert!(matches!(
        mempool.events_after(None, std::num::NonZeroU32::MIN).await,
        Err(PostgresStoreError::UpstreamTipRegressed { .. })
    ));
    Ok(())
}

/// A writer that takes the lease and publishes nothing, as a release that
/// predates the table would, leaves no attestation for its term.
async fn check_successor_term(
    env: &PostgresTestEnv,
    roles: &LeastPrivilegeRoles,
    epoch: ChainEpoch,
    mempool: &zinder_postgres::PostgresMempoolReader,
) -> Result<()> {
    let mut successor_config = env.writer_config("successor-writer", 2, Duration::from_secs(60));
    successor_config.pool.database_url = role_url(env, &roles.writer)?;
    let successor = PostgresCanonicalWriter::open_ready(
        successor_config,
        epoch.network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &sample_regtest_upgrade_activations(),
    )
    .await?;
    assert_eq!(
        mempool.writer_freshness().await?,
        None,
        "an attestation from an earlier lease term never speaks for the current writer"
    );
    successor.release_lease().await?;
    Ok(())
}

fn attestation(
    state: ChainFreshnessState,
    confirmed_block: Option<BlockId>,
    upstream: UpstreamHeights,
) -> ChainFreshness {
    ChainFreshness::observed(
        state,
        SystemTime::now(),
        Duration::ZERO,
        confirmed_block,
        upstream,
    )
}

/// A writer role and a reader role, beside the superuser that built the store.
///
/// The writer holds the writer's table grants, with read, insert, and update
/// access to `writer_freshness`; the reader holds select access.
struct LeastPrivilegeRoles {
    admin: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<std::result::Result<(), tokio_postgres::Error>>,
    writer: String,
    reader: String,
}

impl LeastPrivilegeRoles {
    async fn create(env: &PostgresTestEnv) -> Result<Self> {
        let (admin, connection) =
            tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(connection);
        let namespace = &env.schema_name;
        let writer = format!("{namespace}_fresh_writer");
        let reader = format!("{namespace}_fresh_reader");
        admin
            .batch_execute(&format!(
                "DROP ROLE IF EXISTS {writer}; DROP ROLE IF EXISTS {reader};
                 CREATE ROLE {writer}; CREATE ROLE {reader};
                 GRANT USAGE ON SCHEMA {namespace} TO {writer}, {reader};
                 GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {namespace}
                     TO {writer};
                 REVOKE DELETE ON {namespace}.writer_freshness,
                     {namespace}.canonical_writer_reorg_halt FROM {writer};
                 GRANT SELECT ON ALL TABLES IN SCHEMA {namespace} TO {reader};"
            ))
            .await?;
        Ok(Self {
            admin,
            driver,
            writer,
            reader,
        })
    }

    async fn drop_roles(self) -> Result<()> {
        self.admin
            .batch_execute(&format!(
                "DROP OWNED BY {writer}; DROP ROLE {writer};
                 DROP OWNED BY {reader}; DROP ROLE {reader};",
                writer = self.writer,
                reader = self.reader
            ))
            .await?;
        drop(self.admin);
        self.driver.abort();
        Ok(())
    }
}

/// The store's direct URL, acting as `role`.
fn role_url(env: &PostgresTestEnv, role: &str) -> Result<SecretString> {
    let mut url = url::Url::parse(env.write_url.expose_secret())?;
    url.query_pairs_mut()
        .append_pair("options", &format!("-crole={role}"));
    Ok(SecretString::from(url.to_string()))
}
