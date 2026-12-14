//! How many `transaction_location` statements a transaction batch costs on
//! the `PostgreSQL` reader, and how a batch on checkpointed history fails.
//!
//! Each work case publishes the same chain with complete history or with
//! history that starts after the checkpoint at block 2, so block 3 is the
//! first retained block. It first requires the `PostgreSQL` answers to equal
//! the `RocksDB` answers, then counts the statements that
//! `zinder_postgres_transaction_location_queries_total` records while the
//! batch runs. The counter is read from a recorder installed on the thread
//! that polls the test's root future, which is where the reader executes its
//! SQL.

use std::ops::RangeInclusive;

use eyre::{ensure, eyre};
use metrics_exporter_prometheus::PrometheusBuilder;
use zinder_core::{BlockHeight, Network, TransactionId, TransactionLocation};
use zinder_query::{
    CanonicalReader, IndexedTransaction, PostgresCanonicalReader, StorageReadError,
};
use zinder_store::{ArtifactFamily, RawBlobRetention};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureTransactionRows, sample_regtest_upgrade_activations,
};

use super::super::{
    ReaderHarness,
    canonical::{
        MINED_BYTES, MINED_COINBASE, MINED_HEIGHT, chain_with_mined_transaction, never_mined,
        with_coinbases,
    },
    rocksdb::RocksDbReaderHarness,
};
use super::PostgresReaderHarness;

/// Blocks of the transaction work chain.
const TIP: u32 = 36;
/// Heights whose block mines one transaction.
const MINED: RangeInclusive<u32> = 1..=34;
/// The block a checkpointed store's history starts after.
const CHECKPOINT: u32 = 2;
/// Transactions mined after [`CHECKPOINT`], which both histories retain.
const PRESENT: u64 = 32;
/// Distinct IDs one statement binds at most.
const STATEMENT_IDS: u32 = 1_000;
/// Mining heights on both sides of the checkpoint, with repeats and an unmined ID (`None`).
const MIXED: [Option<u32>; 9] = [
    Some(34),
    None,
    Some(2),
    Some(3),
    Some(34),
    Some(1),
    None,
    Some(2),
    Some(17),
];
const COUNTER: &str = "zinder_postgres_transaction_location_queries_total";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_full_history_batch_runs_one_location_statement_per_read() -> eyre::Result<()> {
    each_batch_runs_one_location_statement_per_read(History::Complete).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_checkpointed_batch_runs_one_location_statement_per_read() -> eyre::Result<()> {
    each_batch_runs_one_location_statement_per_read(History::Checkpointed).await
}

/// Shows the counter detects a batch read one ID at a time.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn reading_a_batch_one_id_at_a_time_counts_every_statement() -> eyre::Result<()> {
    let chain = transaction_work_chain()?;
    for history in [History::Complete, History::Checkpointed] {
        let readers = PublishedReaders::publish(&history.baseline(&chain))?;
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
        assert_eq!(work, TransactionWork::per_read(PRESENT), "{history:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_batch_binds_at_most_a_thousand_distinct_ids_per_statement() -> eyre::Result<()> {
    let chain = transaction_work_chain()?;
    let readers = PublishedReaders::publish(&History::Checkpointed.baseline(&chain))?;
    let mut distinct: Vec<TransactionId> = MINED.map(mined_id).collect();
    let filler = STATEMENT_IDS - u32::try_from(distinct.len())?;
    distinct.extend((0..filler).map(absent_id));
    let full = [distinct.as_slice(), distinct.as_slice()].concat();

    let (answers, work) = batched(&readers.postgres, &full).await?;
    readers.assert_rocksdb_answers(&full, &answers).await?;
    assert_eq!(work, TransactionWork::per_read(1));

    let over = [full.as_slice(), &[absent_id(filler)]].concat();
    let (answers, work) = batched(&readers.postgres, &over).await?;
    readers.assert_rocksdb_answers(&over, &answers).await?;
    assert_eq!(work, TransactionWork::per_read(2));
    Ok(())
}

/// A reorg below a reader's pinned tip fails its checkpointed batches
/// instead of answering their misses as `None`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_checkpointed_batch_on_an_invalidated_reader_fails() -> eyre::Result<()> {
    let replaced = MINED.end() + 1;
    // The writer archives each block a reorg displaces, which must start
    // with a coinbase.
    let chain = with_coinbases(transaction_work_chain()?, replaced..=TIP)?;
    let replacement_chain = chain
        .fork_at(BlockHeight::new(replaced))?
        .extend_blocks(TIP - replaced + 1);
    let mut harness = PostgresReaderHarness::publish(
        &History::Checkpointed
            .baseline(&chain)
            .with_settled_tip(BlockHeight::new(replaced - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;
    let ids = mixed_ids();
    let (answers, _) = batched(&reader, &ids).await?;
    ensure!(
        answers.locations.iter().any(Option::is_none),
        "the batch must hold misses"
    );

    harness.replace_live_blocks(&replacement_chain, BlockHeight::new(replaced))?;
    for outcome in [
        reader.transaction_locations(&ids).await.map(drop),
        reader.mined_transactions(&ids).await.map(drop),
    ] {
        ensure!(
            matches!(outcome, Err(StorageReadError::ReaderInvalidated { .. })),
            "expected an invalidated reader, got {outcome:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_checkpointed_batch_slices_distinct_bodies_from_one_live_block() -> eyre::Result<()> {
    let (chain, mined) = chain_with_mined_transaction(RawBlobRetention::All)?;
    let readers = PublishedReaders::publish(
        &CanonicalBaseline::new(&chain)
            .with_history_floor(BlockHeight::new(1))
            .with_settled_tip(BlockHeight::new(MINED_HEIGHT - 1)),
    )?;
    let ids = [mined, never_mined(), MINED_COINBASE, mined];
    let (answers, work) = batched(&readers.postgres, &ids).await?;
    readers.assert_rocksdb_answers(&ids, &answers).await?;
    assert_eq!(work, TransactionWork::per_read(1));
    let [Some(tx), None, Some(coinbase), Some(again)] = answers.mined.as_slice() else {
        return Err(eyre!("expected two transactions, a miss, and a repeat"));
    };
    assert_eq!(tx, again);
    for (answer, bytes) in [
        (tx, MINED_BYTES),
        (coinbase, b"conformance-coinbase".as_slice()),
    ] {
        let body = answer
            .transaction_blob
            .as_ref()
            .ok_or_else(|| eyre!("missing live body"))?;
        assert_eq!(body.raw_transaction_bytes, bytes);
    }

    // Sort the two live hits into separate statements.
    let mut split = vec![MINED_COINBASE, mined];
    split.extend((1..STATEMENT_IDS).map(|id| {
        let mut bytes = [0x5b; 32];
        bytes[28..].copy_from_slice(&id.to_be_bytes());
        TransactionId::from_bytes(bytes)
    }));
    let (split_answers, work) = batched(&readers.postgres, &split).await?;
    assert_eq!(work, TransactionWork::per_read(2));
    assert_eq!(split_answers.mined[0].as_ref(), Some(coinbase));
    assert_eq!(split_answers.mined[1].as_ref(), Some(tx));
    assert!(split_answers.mined[2..].iter().all(Option::is_none));
    Ok(())
}

/// A transaction body that cannot be read fails a checkpointed mined batch,
/// while location and body-free reads, which never read it, still answer.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_unreadable_body_fails_a_checkpointed_mined_batch() -> eyre::Result<()> {
    let (chain, mined) = chain_with_mined_transaction(RawBlobRetention::All)?;
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain)
            .with_history_floor(BlockHeight::new(1))
            .with_settled_tip(BlockHeight::new(MINED_HEIGHT - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;
    let ids = [never_mined(), mined, mined];
    let answers = reader.mined_transactions(&ids).await?;
    let [None, Some(found), Some(again)] = answers.as_slice() else {
        return Err(eyre!(
            "expected a miss and the mined transaction twice, got {answers:?}"
        ));
    };
    ensure!(
        found.transaction_blob.is_some() && again == found,
        "a retained body must be read for every repeat"
    );
    let location = found.location;
    let without_body = IndexedTransaction {
        transaction_blob: None,
        ..found.clone()
    };

    harness.truncate_live_block(MINED_HEIGHT).await?;
    match reader.mined_transactions(&ids).await {
        Err(StorageReadError::ArtifactCorrupt {
            family: ArtifactFamily::TransactionBlob,
            ..
        }) => {}
        other => return Err(eyre!("expected the body read to fail, got {other:?}")),
    }
    assert_eq!(
        reader.transaction_locations(&ids).await?,
        vec![None, Some(location), Some(location)]
    );
    assert_eq!(
        reader.mined_transaction_without_body(mined).await?,
        Some(without_body)
    );
    Ok(())
}

/// Requires one statement per batch read of present IDs and of a mixed
/// batch, and none for an empty batch, with the answers `RocksDB` gives.
async fn each_batch_runs_one_location_statement_per_read(history: History) -> eyre::Result<()> {
    let chain = transaction_work_chain()?;
    let readers = PublishedReaders::publish(&history.baseline(&chain))?;

    let ids = present_ids();
    let (answers, work) = batched(&readers.postgres, &ids).await?;
    readers.assert_rocksdb_answers(&ids, &answers).await?;
    ensure!(
        answers.locations.iter().all(Option::is_some),
        "every retained transaction must be located"
    );
    assert_eq!(work, TransactionWork::per_read(1));

    let ids = mixed_ids();
    let (answers, work) = batched(&readers.postgres, &ids).await?;
    readers.assert_rocksdb_answers(&ids, &answers).await?;
    let located: Vec<Option<u32>> = answers
        .locations
        .iter()
        .map(|location| location.map(|location| location.block_height.value()))
        .collect();
    let retained: Vec<Option<u32>> = MIXED
        .into_iter()
        .map(|mined| mined.filter(|&height| history.retains(height)))
        .collect();
    assert_eq!(located, retained);
    assert_eq!(work, TransactionWork::per_read(1));

    let (empty, work) = batched(&readers.postgres, &[]).await?;
    assert_eq!(empty, BatchAnswers::default());
    assert_eq!(work, TransactionWork::default());
    Ok(())
}

/// The canonical history a store retains.
#[derive(Clone, Copy, Debug)]
enum History {
    /// Every block from height 1.
    Complete,
    /// The blocks after [`CHECKPOINT`].
    Checkpointed,
}

impl History {
    fn baseline(self, chain: &ChainFixture) -> CanonicalBaseline<'_> {
        let baseline = CanonicalBaseline::new(chain);
        match self {
            Self::Complete => baseline,
            Self::Checkpointed => baseline.with_history_floor(BlockHeight::new(CHECKPOINT)),
        }
    }

    /// Whether the store retains the block at `height`.
    const fn retains(self, height: u32) -> bool {
        match self {
            Self::Complete => true,
            Self::Checkpointed => height > CHECKPOINT,
        }
    }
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

impl TransactionWork {
    /// `statements` for each of the two batch reads.
    const fn per_read(statements: u64) -> Self {
        Self {
            transaction_locations: statements,
            mined_transactions: statements,
        }
    }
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

impl PostgresReaderHarness {
    /// Truncates the stored bytes of the live block at `height` to one byte,
    /// so reading any transaction body from it fails.
    async fn truncate_live_block(&self, height: u32) -> eyre::Result<()> {
        let (client, connection) =
            tokio_postgres::connect(&self.schema.database_url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let updated = client
            .execute(
                &format!(
                    "UPDATE \"{}\".live_tail_block SET raw_block_bytes = '\\x00'::bytea \
                     WHERE height = $1",
                    self.schema.name
                ),
                &[&i64::from(height)],
            )
            .await;
        drop(client);
        driver.abort();
        ensure!(updated? == 1, "the live tail must hold block {height}");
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

/// The transactions mined after [`CHECKPOINT`], in height order.
fn present_ids() -> Vec<TransactionId> {
    (CHECKPOINT + 1..=*MINED.end()).map(mined_id).collect()
}

/// The requests of [`MIXED`].
fn mixed_ids() -> Vec<TransactionId> {
    MIXED
        .into_iter()
        .map(|mined| mined.map_or_else(|| absent_id(0), mined_id))
        .collect()
}

/// The transaction the block at `height` mines.
fn mined_id(height: u32) -> TransactionId {
    let mut bytes = [0x7a; 32];
    bytes[..4].copy_from_slice(&height.to_le_bytes());
    TransactionId::from_bytes(bytes)
}

/// A transaction no block mines, distinct for each `index`.
fn absent_id(index: u32) -> TransactionId {
    let mut bytes = [0x66; 32];
    bytes[..4].copy_from_slice(&index.to_le_bytes());
    TransactionId::from_bytes(bytes)
}
