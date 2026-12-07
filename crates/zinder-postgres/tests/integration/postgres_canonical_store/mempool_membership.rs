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

    assert_eq!(store.events_after(Some(anchor)).await?, [store.added(1)?]);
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

/// A certified mempool whose transactions are named by one-byte seeds.
struct MembershipStore {
    writer: PostgresCanonicalWriter,
    reader: zinder_postgres::PostgresMempoolReader,
    mempool: zinder_postgres::PostgresMempoolWriter,
    epoch: zinder_core::ChainEpoch,
}

impl MembershipStore {
    async fn open(env: &PostgresTestEnv) -> Result<Self> {
        let (writer, reader, epoch) = open_mempool_store(env, Duration::from_secs(30)).await?;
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
            MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_900),
                first_seen_chain_epoch: self.epoch,
            },
        )
    }

    fn added(&self, seed: u8) -> Result<MempoolEvent> {
        Ok(MempoolEvent::Added {
            entry: self.entry(seed)?,
        })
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

    async fn events_after(&self, after_sequence: Option<u64>) -> Result<Vec<MempoolEvent>> {
        Ok(self
            .reader
            .events_after(after_sequence, NonZeroU32::MAX)
            .await?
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

const fn invalidated(seed: u8) -> MempoolEvent {
    MempoolEvent::Invalidated {
        transaction_id: transaction(seed),
        reason: MempoolEvictionReason::Unknown,
    }
}

const fn transaction(seed: u8) -> zinder_core::TransactionId {
    zinder_core::TransactionId::from_bytes([seed; 32])
}
