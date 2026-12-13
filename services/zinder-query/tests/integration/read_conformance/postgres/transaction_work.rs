//! How many `transaction_location` statements a transaction batch costs on
//! the `PostgreSQL` reader.
//!
//! Each case first requires the `PostgreSQL` answers to equal the `RocksDB`
//! answers for the same chain, then counts the statements that
//! `zinder_postgres_transaction_location_queries_total` records while the
//! batch runs. The counter is read from a recorder installed on the thread
//! that polls the test's root future, which is where the reader executes its
//! SQL.

use std::ops::RangeInclusive;

use eyre::{ensure, eyre};
use metrics_exporter_prometheus::PrometheusBuilder;
use zinder_core::{BlockHeight, Network, TransactionId, TransactionLocation};
use zinder_query::{CanonicalReader, IndexedTransaction, PostgresCanonicalReader};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureTransactionRows, sample_regtest_upgrade_activations,
};

use super::super::{ReaderHarness, rocksdb::RocksDbReaderHarness};
use super::PostgresReaderHarness;

/// Blocks of the transaction work chain.
const TIP: u32 = 36;
/// Heights whose block mines one transaction, read as one batch.
const MINED: RangeInclusive<u32> = 3..=34;
/// Transactions in a batch of every mined height.
const PRESENT: u64 = 32;
const COUNTER: &str = "zinder_postgres_transaction_location_queries_total";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_full_history_batch_runs_one_location_statement_per_read() -> eyre::Result<()> {
    let chain = transaction_work_chain()?;
    let readers = PublishedReaders::publish(&CanonicalBaseline::new(&chain))?;
    let ids = present_ids();

    let (answers, work) = batched(&readers.postgres, &ids).await?;
    readers.assert_rocksdb_answers(&ids, &answers).await?;
    ensure!(
        answers.locations.iter().all(Option::is_some),
        "every mined transaction must be located"
    );
    assert_eq!(
        work,
        TransactionWork {
            transaction_locations: 1,
            mined_transactions: 1,
        }
    );

    let (empty, work) = batched(&readers.postgres, &[]).await?;
    assert_eq!(empty, BatchAnswers::default());
    assert_eq!(work, TransactionWork::default());
    Ok(())
}

/// Shows the counter detects a batch read one ID at a time.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn reading_a_batch_one_id_at_a_time_counts_every_statement() -> eyre::Result<()> {
    let chain = transaction_work_chain()?;
    let readers = PublishedReaders::publish(&CanonicalBaseline::new(&chain))?;
    let ids = present_ids();

    let (answers, work) = measured(async {
        let mut answers = BatchAnswers::default();
        for id in &ids {
            let id = std::slice::from_ref(id);
            answers
                .locations
                .append(&mut readers.postgres.transaction_locations(id).await?);
            answers
                .mined
                .append(&mut readers.postgres.mined_transactions(id).await?);
        }
        Ok(answers)
    })
    .await?;
    readers.assert_rocksdb_answers(&ids, &answers).await?;
    assert_eq!(
        work,
        TransactionWork {
            transaction_locations: PRESENT,
            mined_transactions: PRESENT,
        }
    );
    Ok(())
}

/// The answers of both transaction batch reads, in request order.
#[derive(Debug, Default, PartialEq)]
struct BatchAnswers {
    locations: Vec<Option<TransactionLocation>>,
    mined: Vec<Option<IndexedTransaction>>,
}

/// `transaction_location` statements each batch read executed.
#[derive(Debug, Default, PartialEq, Eq)]
struct TransactionWork {
    transaction_locations: u64,
    mined_transactions: u64,
}

/// The `PostgreSQL` and `RocksDB` readers of one published baseline.
struct PublishedReaders {
    postgres: PostgresCanonicalReader,
    rocksdb: <RocksDbReaderHarness as ReaderHarness>::Canonical,
    // Declared after the readers, so each reader closes before its store.
    _postgres_harness: PostgresReaderHarness,
    _rocksdb_harness: RocksDbReaderHarness,
}

impl PublishedReaders {
    fn publish(baseline: &CanonicalBaseline<'_>) -> eyre::Result<Self> {
        let activations = sample_regtest_upgrade_activations();
        let mut postgres_harness = PostgresReaderHarness::publish(baseline, &activations)?;
        let mut rocksdb_harness = RocksDbReaderHarness::publish(baseline, &activations)?;
        Ok(Self {
            postgres: postgres_harness.canonical_reader()?,
            rocksdb: rocksdb_harness.canonical_reader()?,
            _postgres_harness: postgres_harness,
            _rocksdb_harness: rocksdb_harness,
        })
    }

    async fn assert_rocksdb_answers(
        &self,
        ids: &[TransactionId],
        postgres: &BatchAnswers,
    ) -> eyre::Result<()> {
        let rocksdb = BatchAnswers {
            locations: self.rocksdb.transaction_locations(ids).await?,
            mined: self.rocksdb.mined_transactions(ids).await?,
        };
        assert_eq!(postgres, &rocksdb);
        Ok(())
    }
}

/// Reads `ids` through both batch reads of `reader`.
async fn batched(
    reader: &PostgresCanonicalReader,
    ids: &[TransactionId],
) -> eyre::Result<(BatchAnswers, TransactionWork)> {
    measured(async {
        Ok(BatchAnswers {
            locations: reader.transaction_locations(ids).await?,
            mined: reader.mined_transactions(ids).await?,
        })
    })
    .await
}

/// Runs `reads` with a fresh recorder and returns the statements it counted.
///
/// The recorder is installed only while `reads` is polled, so it counts the
/// SQL `reads` executes itself and nothing a spawned task records.
async fn measured<Answers: Send>(
    reads: impl Future<Output = eyre::Result<Answers>> + Send,
) -> eyre::Result<(Answers, TransactionWork)> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let mut reads = std::pin::pin!(reads);
    let answers = std::future::poll_fn(|context| {
        metrics::with_local_recorder(&recorder, || reads.as_mut().poll(context))
    })
    .await?;
    let exposition = handle.render();
    Ok((
        answers,
        TransactionWork {
            transaction_locations: statements(&exposition, "transaction_locations")?,
            mined_transactions: statements(&exposition, "mined_transactions")?,
        },
    ))
}

/// The counter sample for `read`, or zero when the read never ran a statement.
fn statements(exposition: &str, read: &str) -> eyre::Result<u64> {
    let series = format!("{COUNTER}{{read=\"{read}\"}} ");
    exposition
        .lines()
        .find_map(|line| line.strip_prefix(&series))
        .map_or(Ok(0), |sample| {
            sample
                .parse()
                .map_err(|error| eyre!("{COUNTER} sample {sample:?}: {error}"))
        })
}

/// A [`TIP`]-block chain whose blocks at [`MINED`] each mine one transaction.
fn transaction_work_chain() -> eyre::Result<ChainFixture> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(TIP);
    for height in MINED {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre!("the chain holds block {height}"))?
            .clone();
        let id = mined_id(height);
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            id,
            block.height,
            block.hash,
            0,
            height.to_le_bytes(),
        ));
    }
    Ok(chain)
}

/// The transactions of every [`MINED`] height, in height order.
fn present_ids() -> Vec<TransactionId> {
    MINED.map(mined_id).collect()
}

/// The transaction the block at `height` mines.
fn mined_id(height: u32) -> TransactionId {
    let mut bytes = [0x7a; 32];
    bytes[..4].copy_from_slice(&height.to_le_bytes());
    TransactionId::from_bytes(bytes)
}
