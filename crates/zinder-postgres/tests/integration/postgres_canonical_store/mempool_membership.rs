use zinder_postgres::PostgresMempoolRemoval;
use zinder_store::MempoolEvent;

use super::*;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_snapshot_records_only_the_transactions_that_left_or_joined() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_snapshot_diff").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot(&[1, 2]).await?;
    let anchor = store.latest_sequence().await?;

    store.replace_snapshot(&[2, 3]).await?;

    assert_eq!(
        store.events_after(Some(anchor)).await?,
        [invalidated(1), store.added(3)?]
    );
    assert_eq!(
        store.events_after(Some(0)).await?,
        [
            store.added(1)?,
            store.added(2)?,
            invalidated(1),
            store.added(3)?,
        ],
        "events from before the second snapshot must stay readable"
    );
    assert_eq!(store.live_transactions().await?, [2, 3]);
    env.cleanup().await
}

/// A snapshot page reads the entries its byte budget keeps and none after
/// them, and a walk of such pages still returns every entry once.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_byte_bounded_snapshot_page_reads_only_the_entries_it_keeps() -> Result<()> {
    // Each entry takes about 4.2 KiB, so a 6,000-byte page keeps one.
    const PAGE_BYTES: usize = 6_000;
    let env = PostgresTestEnv::setup("mempool_page_bytes").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot_of_size(&[1, 2, 3], 4_096).await?;

    let mut walked = Vec::new();
    let mut cursor = None;
    loop {
        let page = store
            .reader
            .snapshot_page(cursor.as_ref(), NonZeroU32::MAX, PAGE_BYTES)
            .await?;
        assert_eq!(page.entries.len(), 1, "each page keeps one large entry");
        walked.extend(seeds(&page.entries));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(walked, [1, 2, 3]);

    // An entry past the budget that the page read would fail to decode.
    corrupt_stored_bytes(
        &env,
        "mempool_tx",
        "entry_bytes",
        "transaction_id = decode(repeat('02', 32), 'hex')",
    )
    .await?;
    let first = store
        .reader
        .snapshot_page(None, NonZeroU32::MAX, PAGE_BYTES)
        .await?;
    assert_eq!(seeds(&first.entries), [1]);
    assert!(first.next_cursor.is_some());
    env.cleanup().await
}

/// A snapshot page budgets each entry by the bytes it takes in the response,
/// which exceed its stored bytes, so it reads no entry the response leaves
/// out.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_snapshot_page_reads_only_the_entries_its_response_keeps() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_page_wire").await?;
    let mut store = MembershipStore::open(&env).await?;
    let entries = [1, 2]
        .iter()
        .map(|seed| make_mempool_entry(*seed, 512, store.epoch))
        .collect::<Result<Vec<_>>>()?;
    store.replace_snapshot_of_size(&[1, 2], 512).await?;
    let mut stored = Vec::new();
    for entry in &entries {
        let filter = format!(
            "transaction_id = decode(repeat('{:02x}', 32), 'hex')",
            entry.transaction_id().as_bytes()[0]
        );
        let wire = env
            .count_query(&format!(
                "SELECT snapshot_wire_bytes FROM {{schema}}.mempool_tx WHERE {filter}"
            ))
            .await?;
        let record = env
            .count_query(&format!(
                "SELECT octet_length(entry_bytes)::INT8 FROM {{schema}}.mempool_tx WHERE {filter}"
            ))
            .await?;
        assert_eq!(
            usize::try_from(wire)?,
            zinder_proto::wire::mempool_snapshot_entry_encoded_len(entry)
        );
        stored.push((usize::try_from(record)?, usize::try_from(wire)?));
    }
    let [(_, first_wire), (second_record, second_wire)] = stored[..] else {
        return Err(eyre!("expected two stored entries"));
    };
    // Both stored records fit in this budget, but the second response entry
    // does not.
    let budget = first_wire + second_record;
    assert!(budget < first_wire + second_wire);

    corrupt_stored_bytes(
        &env,
        "mempool_tx",
        "entry_bytes",
        "transaction_id = decode(repeat('02', 32), 'hex')",
    )
    .await?;
    let first = store
        .reader
        .snapshot_page(None, NonZeroU32::MAX, budget)
        .await?;
    assert_eq!(seeds(&first.entries), [1]);
    assert!(first.next_cursor.is_some());
    let bounded_by_count = store
        .reader
        .snapshot_page(None, NonZeroU32::MIN, usize::MAX)
        .await?;
    assert_eq!(seeds(&bounded_by_count.entries), [1]);
    assert!(bounded_by_count.next_cursor.is_some());
    env.cleanup().await
}

/// An entry an earlier writer stored without its response size fills a page
/// alone, so a walk still returns every entry once.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_entry_without_a_stored_size_fills_a_page_alone() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_page_unsized").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot_of_size(&[1, 2, 3], 64).await?;
    update_rows(
        &env,
        &format!(
            "UPDATE \"{schema}\".mempool_tx SET snapshot_wire_bytes = NULL \
             WHERE transaction_id <> decode(repeat('03', 32), 'hex')",
            schema = env.schema_name,
        ),
    )
    .await?;

    let mut pages = Vec::new();
    let mut cursor = None;
    loop {
        let page = store
            .reader
            .snapshot_page(
                cursor.as_ref(),
                NonZeroU32::MAX,
                DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await?;
        pages.push(seeds(&page.entries));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(pages, [vec![1], vec![2], vec![3]]);
    env.cleanup().await
}

/// A snapshot's age counts from its certification, so a heartbeat that
/// renews the writer's lease leaves it unchanged.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_heartbeat_leaves_the_snapshot_age_unchanged() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_snapshot_age").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot(&[1]).await?;
    update_one_row(
        &env,
        &format!(
            "UPDATE \"{}\".mempool_writer_state \
             SET snapshot_certified_at = snapshot_certified_at - interval '60 seconds', \
                 updated_at = updated_at - interval '60 seconds'",
            env.schema_name
        ),
    )
    .await?;

    store.mempool.heartbeat().refresh().await?;

    let page = store
        .reader
        .snapshot_page(None, NonZeroU32::MAX, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
        .await?;
    assert!(
        page.snapshot_age_millis >= 60_000,
        "the snapshot was certified a minute ago, got {} ms",
        page.snapshot_age_millis
    );
    env.cleanup().await
}

/// An earlier writer that takes the lease owns the snapshot's age.
///
/// A release before `snapshot_certified_term` certifies without touching the
/// certification columns, so the age follows its heartbeat rather than the
/// certification an upgraded writer recorded before it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_earlier_writer_that_takes_the_lease_owns_the_snapshot_age() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_rollback_age").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot(&[1]).await?;
    let state = format!("\"{}\".mempool_writer_state", env.schema_name);
    update_one_row(
        &env,
        &format!(
            "UPDATE {state} \
             SET snapshot_certified_at = snapshot_certified_at - interval '60 seconds', \
                 updated_at = updated_at - interval '60 seconds'"
        ),
    )
    .await?;

    // The earlier writer takes the lease and certifies the same tip, writing
    // only the columns its release knows.
    update_one_row(
        &env,
        &format!(
            "UPDATE {state} \
             SET writer_term = writer_term + 1, writer_identity = 'earlier-release', \
                 heartbeat_expires_at = clock_timestamp() + interval '30 seconds', \
                 updated_at = clock_timestamp()"
        ),
    )
    .await?;

    let page = store
        .reader
        .snapshot_page(None, NonZeroU32::MAX, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
        .await?;
    assert!(
        page.snapshot_age_millis < 60_000,
        "the earlier writer renewed its snapshot just now, got {} ms",
        page.snapshot_age_millis
    );
    env.cleanup().await
}

/// An event page stops once its events' stored bytes reach the page budget,
/// without reading the event after them, and reports that more follow.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_page_of_large_events_reads_only_the_events_it_keeps() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_event_bytes").await?;
    let mut store = MembershipStore::open(&env).await?;
    // Two 1.5 MB events fit in the 3.5 MiB page budget; a third does not.
    store
        .replace_snapshot_of_size(&[1, 2, 3], 1_500_000)
        .await?;
    corrupt_stored_bytes(
        &env,
        "mempool_event",
        "envelope_bytes",
        &format!(
            "event_sequence = (SELECT max(event_sequence) FROM \"{}\".mempool_event)",
            env.schema_name
        ),
    )
    .await?;

    let page = store.reader.events_after(None, NonZeroU32::MAX).await?;
    assert!(page.more, "the page left the third event out");
    let added: Vec<u8> = page
        .events
        .iter()
        .map(|envelope| {
            if let MempoolEvent::Added { entry } = &envelope.event {
                Ok(entry.transaction_id().as_bytes()[0])
            } else {
                Err(eyre!("expected an added event, got {:?}", envelope.event))
            }
        })
        .collect::<Result<_>>()?;
    assert_eq!(added, [1, 2]);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_delta_ignores_removals_of_absent_and_additions_of_live_transactions() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_delta_noop").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot(&[1, 2]).await?;
    let anchor = store.latest_sequence().await?;
    let at = UnixTimestampMillis::new(1_700_000_002_000);
    let tip = store.tip();

    store
        .mempool
        .apply_delta(
            &PostgresMempoolDelta {
                added: vec![(store.entry(1)?, at), (store.entry(4)?, at)],
                invalidated: vec![
                    (transaction(3), MempoolEvictionReason::Expired, at),
                    (transaction(2), MempoolEvictionReason::Expired, at),
                    (transaction(2), MempoolEvictionReason::Expired, at),
                ],
                mined: vec![(transaction(3), tip, at)],
            },
            100,
        )
        .await?;

    assert_eq!(
        store.events_after(Some(anchor)).await?,
        [
            MempoolEvent::Invalidated {
                transaction_id: transaction(2),
                reason: MempoolEvictionReason::Expired,
            },
            store.added(4)?,
        ]
    );
    let unchanged = store.latest_sequence().await?;
    store
        .mempool
        .apply_delta(
            &PostgresMempoolDelta {
                added: vec![(store.entry(4)?, at)],
                invalidated: vec![(transaction(2), MempoolEvictionReason::Expired, at)],
                mined: vec![(transaction(5), tip, at)],
            },
            100,
        )
        .await?;
    assert_eq!(store.latest_sequence().await?, unchanged);
    assert_eq!(store.live_transactions().await?, [1, 4]);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_snapshot_records_the_removals_reported_for_the_transactions_that_left() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_snapshot_reported").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot(&[1, 2]).await?;
    let anchor = store.latest_sequence().await?;
    let tip = store.tip();

    store
        .replace_snapshot_reporting(
            &[3],
            &[
                PostgresMempoolRemoval::Mined {
                    transaction_id: transaction(1),
                    block: tip,
                },
                PostgresMempoolRemoval::Invalidated {
                    transaction_id: transaction(9),
                    reason: MempoolEvictionReason::Expired,
                },
            ],
        )
        .await?;

    assert_eq!(
        store.events_after(Some(anchor)).await?,
        [
            MempoolEvent::Mined {
                transaction_id: transaction(1),
                mined_height: tip.height,
                block_hash: tip.hash,
            },
            invalidated(2),
            store.added(3)?,
        ]
    );
    assert_eq!(store.live_transactions().await?, [3]);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_snapshot_adds_a_repeated_transaction_once() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_snapshot_repeat").await?;
    let mut store = MembershipStore::open(&env).await?;

    store.replace_snapshot(&[1, 2, 1]).await?;

    assert_eq!(
        store.events_after(None).await?,
        [store.added(1)?, store.added(2)?]
    );
    assert_eq!(store.live_transactions().await?, [1, 2]);
    env.cleanup().await
}

/// A decoded entry replaces a live opaque entry for the same transaction and
/// keeps its first observation, because the transaction never left the mempool.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_snapshot_replaces_an_opaque_entry_it_now_decodes() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_snapshot_upgrade").await?;
    let mut store = MembershipStore::open(&env).await?;
    let at = UnixTimestampMillis::new(1_700_000_001_000);
    let tip = store.tip();
    let with_opaque = [store.opaque(1), store.entry(2)?];
    store
        .mempool
        .replace_snapshot(&with_opaque, &[], at, tip)
        .await?;
    let anchor = store.latest_sequence().await?;
    // A new lease term reads which live rows are opaque from the table.
    store.mempool = store.writer.open_mempool_writer().await?;

    store.replace_snapshot(&[1, 2]).await?;

    assert_eq!(
        store.events_after(Some(anchor)).await?,
        [store.added_after_opaque(1)?]
    );
    store.assert_live_observation(1).await?;
    let upgraded = store.latest_sequence().await?;
    store
        .mempool
        .replace_snapshot(&with_opaque, &[], at, tip)
        .await?;
    assert_eq!(
        store.latest_sequence().await?,
        upgraded,
        "an opaque form of a decoded live transaction changes nothing"
    );
    assert_eq!(store.opaque_live_transactions().await?, Vec::<u8>::new());
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_delta_replaces_an_opaque_entry_it_now_decodes() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_delta_upgrade").await?;
    let mut store = MembershipStore::open(&env).await?;
    let at = UnixTimestampMillis::new(1_700_000_001_000);
    let tip = store.tip();
    store
        .mempool
        .replace_snapshot(&[store.opaque(1)], &[], at, tip)
        .await?;
    let anchor = store.latest_sequence().await?;

    store
        .mempool
        .apply_delta(
            &PostgresMempoolDelta {
                added: vec![(store.entry(1)?, at)],
                invalidated: Vec::new(),
                mined: Vec::new(),
            },
            100,
        )
        .await?;

    assert_eq!(
        store.events_after(Some(anchor)).await?,
        [store.added_after_opaque(1)?]
    );
    store.assert_live_observation(1).await?;
    env.cleanup().await
}

/// A delta write does not lock the lease row until its final statement, so a
/// heartbeat renews the lease while the write waits on the database.
///
/// The final statement still fences the write: once the lease lapses during the
/// write, the write commits nothing, and the stale term cannot renew the lease.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_delta_whose_lease_lapses_while_it_waits_commits_nothing() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_lapsed_delta").await?;
    lapse_the_lease_during(&env, MempoolWrite::Delta).await?;
    env.cleanup().await
}

/// A delta that changes no rows is fenced too, by the renewal that ends it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_unchanged_delta_whose_lease_lapses_while_it_reads_reports_the_lost_fence() -> Result<()>
{
    let env = PostgresTestEnv::setup("mempool_lapsed_unchanged").await?;
    lapse_the_lease_during(&env, MempoolWrite::UnchangedDelta).await?;
    env.cleanup().await
}

/// A snapshot write is fenced like a delta write.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_snapshot_whose_lease_lapses_while_it_waits_commits_nothing() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_lapsed_snapshot").await?;
    lapse_the_lease_during(&env, MempoolWrite::Snapshot).await?;
    env.cleanup().await
}

/// A write that starts after its lease lapsed fails before it changes rows,
/// even when it would change nothing.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_write_after_the_lease_lapsed_reports_the_lost_fence() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_lapsed_before_write").await?;
    let mut store = MembershipStore::open(&env).await?;
    store.replace_snapshot(&[1]).await?;
    env.count_query(
        "WITH lapsed AS (UPDATE {schema}.mempool_writer_state \
         SET heartbeat_expires_at = clock_timestamp() - interval '1 second' \
         WHERE id = 1 RETURNING 1) SELECT count(*) FROM lapsed",
    )
    .await?;
    let at = UnixTimestampMillis::new(1_700_000_002_000);
    let unchanged = PostgresMempoolDelta {
        added: vec![(store.entry(1)?, at)],
        invalidated: Vec::new(),
        mined: Vec::new(),
    };

    let delta = store.mempool.apply_delta(&unchanged, 100).await;
    let snapshot = store.replace_snapshot(&[1, 2]).await;

    assert!(
        matches!(delta, Err(PostgresStoreError::WriterFenceLost { .. })),
        "{delta:?}"
    );
    assert!(
        matches!(
            snapshot
                .as_ref()
                .map_err(|error| error.downcast_ref::<PostgresStoreError>()),
            Err(Some(PostgresStoreError::WriterFenceLost { .. }))
        ),
        "{snapshot:?}"
    );
    env.cleanup().await
}

/// A delta that changes no rows still renews and fences the lease, as an empty
/// delta does, so a caller that sends only such deltas keeps its lease.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn deltas_that_change_nothing_keep_the_lease() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_idempotent_deltas").await?;
    let lease_ttl = Duration::from_secs(2);
    let mut store = MembershipStore::open_with_lease(&env, lease_ttl).await?;
    store.replace_snapshot(&[1]).await?;
    let at = UnixTimestampMillis::new(1_700_000_002_000);
    let unchanged = PostgresMempoolDelta {
        added: vec![(store.entry(1)?, at)],
        invalidated: Vec::new(),
        mined: Vec::new(),
    };

    let deadline = tokio::time::Instant::now() + lease_ttl * 2;
    while tokio::time::Instant::now() < deadline {
        store.mempool.apply_delta(&unchanged, 100).await?;
        tokio::time::sleep(lease_ttl / 4).await;
    }

    store.mempool.heartbeat().refresh().await?;
    assert_eq!(
        env.count_query("SELECT count(*) FROM {schema}.mempool_event")
            .await?,
        1
    );
    env.cleanup().await
}

#[derive(Clone, Copy)]
enum MempoolWrite {
    Delta,
    Snapshot,
    /// A delta that adds a transaction that is already live.
    UnchangedDelta,
}

/// Lets the lease lapse while a write waits on a lock on `mempool_tx`, and
/// checks that the write and the stale term both fail.
///
/// A write that adds a transaction waits to insert it. An unchanged delta only
/// reads, so it waits behind a lock that blocks reads too.
async fn lapse_the_lease_during(env: &PostgresTestEnv, write: MempoolWrite) -> Result<()> {
    let mut store = MembershipStore::open(env).await?;
    store.replace_snapshot(&[1]).await?;
    let heartbeat = store.mempool.heartbeat();
    let (locker, locker_connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let locker_driver = tokio::spawn(locker_connection);
    let lock_mode = match write {
        MempoolWrite::Delta | MempoolWrite::Snapshot => "EXCLUSIVE",
        MempoolWrite::UnchangedDelta => "ACCESS EXCLUSIVE",
    };
    locker
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {}.mempool_tx IN {lock_mode} MODE",
            env.schema_name
        ))
        .await?;
    let at = UnixTimestampMillis::new(1_700_000_002_000);
    let (live, added, tip) = (store.entry(1)?, store.entry(2)?, store.tip());

    let mempool = &mut store.mempool;
    let written = async {
        match write {
            MempoolWrite::Delta => {
                let delta = PostgresMempoolDelta {
                    added: vec![(added, at)],
                    invalidated: Vec::new(),
                    mined: Vec::new(),
                };
                mempool.apply_delta(&delta, 100).await
            }
            MempoolWrite::Snapshot => mempool.replace_snapshot(&[live, added], &[], at, tip).await,
            MempoolWrite::UnchangedDelta => {
                let delta = PostgresMempoolDelta {
                    added: vec![(live, at)],
                    invalidated: Vec::new(),
                    mined: Vec::new(),
                };
                mempool.apply_delta(&delta, 100).await
            }
        }
    };
    let lapse = async {
        wait_for_a_blocked_mempool_tx_access(env).await?;
        tokio::time::timeout(Duration::from_secs(5), heartbeat.refresh())
            .await
            .map_err(|_| eyre!("the heartbeat waited for the write"))??;
        env.count_query(
            "WITH lapsed AS (UPDATE {schema}.mempool_writer_state \
             SET heartbeat_expires_at = clock_timestamp() - interval '1 second' \
             WHERE id = 1 RETURNING 1) SELECT count(*) FROM lapsed",
        )
        .await?;
        let renewed = heartbeat.refresh().await;
        locker.batch_execute("ROLLBACK").await?;
        Ok::<_, eyre::Report>(renewed)
    };
    let (written, renewed) = tokio::join!(written, lapse);
    locker_driver.abort();

    assert!(
        matches!(written, Err(PostgresStoreError::WriterFenceLost { .. })),
        "{written:?}"
    );
    let renewed = renewed?;
    assert!(
        matches!(renewed, Err(PostgresStoreError::WriterFenceLost { .. })),
        "{renewed:?}"
    );
    for table in ["mempool_tx", "mempool_event"] {
        assert_eq!(
            env.count_query(&format!("SELECT count(*) FROM {{schema}}.{table}"))
                .await?,
            1,
            "{table}"
        );
    }
    Ok(())
}

/// Waits until a session waits for a lock on `mempool_tx`.
async fn wait_for_a_blocked_mempool_tx_access(env: &PostgresTestEnv) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while env
            .count_query(
                "SELECT count(*) FROM pg_locks \
                 WHERE NOT granted AND relation = '{schema}.mempool_tx'::regclass",
            )
            .await?
            == 0
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, eyre::Report>(())
    })
    .await
    .map_err(|_| eyre!("the write never waited on mempool_tx"))?
}

/// A certified mempool whose transactions are named by one-byte seeds.
struct MembershipStore {
    writer: PostgresCanonicalWriter,
    reader: zinder_postgres::PostgresMempoolReader,
    mempool: zinder_postgres::PostgresMempoolWriter,
    epoch: zinder_core::ChainEpoch,
}

impl MembershipStore {
    async fn open(env: &PostgresTestEnv) -> Result<Self> {
        Self::open_with_lease(env, Duration::from_secs(30)).await
    }

    async fn open_with_lease(env: &PostgresTestEnv, lease_ttl: Duration) -> Result<Self> {
        let (writer, reader, epoch) = open_mempool_store(env, lease_ttl).await?;
        let mempool = writer.open_mempool_writer().await?;
        Ok(Self {
            writer,
            reader: reader.mempool_reader(),
            mempool,
            epoch,
        })
    }

    const fn tip(&self) -> BlockId {
        BlockId::new(self.epoch.visible_tip_height, self.epoch.visible_tip_hash)
    }

    fn entry(&self, seed: u8) -> Result<MempoolEntry> {
        make_mempool_entry(seed, 128, self.epoch)
    }

    fn opaque(&self, seed: u8) -> MempoolEntry {
        MempoolEntry::opaque(
            transaction(seed),
            None,
            RawTransactionBytes::new(vec![0xFF; 64]),
            self.opaque_observation(),
        )
    }

    /// An observation before, and under an earlier epoch than, every decoded entry's.
    fn opaque_observation(&self) -> MempoolObservation {
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_900),
            first_seen_chain_epoch: zinder_core::ChainEpoch {
                created_at: UnixTimestampMillis::new(1_699_999_999_000),
                ..self.epoch
            },
        }
    }

    fn added(&self, seed: u8) -> Result<MempoolEvent> {
        Ok(MempoolEvent::Added {
            entry: self.entry(seed)?,
        })
    }

    /// The `Added` event of the decoded entry for `seed` that replaces its opaque entry.
    fn added_after_opaque(&self, seed: u8) -> Result<MempoolEvent> {
        Ok(MempoolEvent::Added {
            entry: self
                .entry(seed)?
                .with_observation(self.opaque_observation()),
        })
    }

    /// Checks that the live row for `seed` is decoded and keeps the opaque entry's observation.
    async fn assert_live_observation(&self, seed: u8) -> Result<()> {
        let page = self
            .reader
            .snapshot_page(None, NonZeroU32::MAX, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
            .await?;
        let entry = page
            .entries
            .iter()
            .find(|entry| entry.transaction_id() == transaction(seed))
            .ok_or_else(|| eyre!("transaction {seed} is not live"))?;
        assert!(!entry.is_opaque());
        assert_eq!(entry.observation(), self.opaque_observation());
        Ok(())
    }

    async fn replace_snapshot(&mut self, seeds: &[u8]) -> Result<()> {
        self.replace_snapshot_reporting(seeds, &[]).await
    }

    async fn replace_snapshot_reporting(
        &mut self,
        seeds: &[u8],
        removals: &[PostgresMempoolRemoval],
    ) -> Result<()> {
        let entries = seeds
            .iter()
            .map(|seed| self.entry(*seed))
            .collect::<Result<Vec<_>>>()?;
        let at = UnixTimestampMillis::new(1_700_000_001_000);
        let removals: Vec<_> = removals.iter().map(|removal| (*removal, at)).collect();
        let tip = self.tip();
        self.mempool
            .replace_snapshot(&entries, &removals, at, tip)
            .await?;
        Ok(())
    }

    async fn replace_snapshot_of_size(&mut self, seeds: &[u8], raw_len: usize) -> Result<()> {
        let entries = seeds
            .iter()
            .map(|seed| make_mempool_entry(*seed, raw_len, self.epoch))
            .collect::<Result<Vec<_>>>()?;
        let tip = self.tip();
        self.mempool
            .replace_snapshot(
                &entries,
                &[],
                UnixTimestampMillis::new(1_700_000_001_000),
                tip,
            )
            .await?;
        Ok(())
    }

    async fn events_after(&self, after_sequence: Option<u64>) -> Result<Vec<MempoolEvent>> {
        Ok(self
            .reader
            .events_after(after_sequence, NonZeroU32::MAX)
            .await?
            .events
            .into_iter()
            .map(|envelope| envelope.event)
            .collect())
    }

    async fn latest_sequence(&self) -> Result<u64> {
        Ok(self
            .reader
            .snapshot_page(None, NonZeroU32::MIN, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
            .await?
            .latest_sequence)
    }

    async fn opaque_live_transactions(&self) -> Result<Vec<u8>> {
        let page = self
            .reader
            .snapshot_page(None, NonZeroU32::MAX, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
            .await?;
        Ok(page
            .entries
            .iter()
            .filter(|entry| entry.is_opaque())
            .map(|entry| entry.transaction_id().as_bytes()[0])
            .collect())
    }

    async fn live_transactions(&self) -> Result<Vec<u8>> {
        let page = self
            .reader
            .snapshot_page(None, NonZeroU32::MAX, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES)
            .await?;
        Ok(page
            .entries
            .iter()
            .map(|entry| entry.transaction_id().as_bytes()[0])
            .collect())
    }
}

/// The seeds of `entries`, in order.
fn seeds(entries: &[MempoolEntry]) -> Vec<u8> {
    entries
        .iter()
        .map(|entry| entry.transaction_id().as_bytes()[0])
        .collect()
}

/// Overwrites `column` of the rows of `table` matching `filter` with bytes of
/// the same length that no reader decodes.
async fn corrupt_stored_bytes(
    env: &PostgresTestEnv,
    table: &str,
    column: &str,
    filter: &str,
) -> Result<()> {
    update_one_row(
        env,
        &format!(
            "UPDATE \"{schema}\".{table} SET {column} = \
                 decode(repeat('ff', octet_length({column})), 'hex') WHERE {filter}",
            schema = env.schema_name,
        ),
    )
    .await
}

/// Runs `statements` against the store's database.
async fn update_rows(env: &PostgresTestEnv, statements: &str) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let applied = client.batch_execute(statements).await;
    drop(client);
    driver.abort();
    Ok(applied?)
}

/// Runs `update`, which must change exactly one row.
async fn update_one_row(env: &PostgresTestEnv, update: &str) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let updated = client.execute(update, &[]).await;
    drop(client);
    driver.abort();
    match updated? {
        1 => Ok(()),
        rows => Err(eyre!("{update} changed {rows} rows, expected one")),
    }
}

const fn invalidated(seed: u8) -> MempoolEvent {
    MempoolEvent::Invalidated {
        transaction_id: transaction(seed),
        reason: MempoolEvictionReason::Unknown,
    }
}

const fn transaction(seed: u8) -> zinder_core::TransactionId {
    zinder_core::TransactionId::from_bytes([seed; 32])
}
