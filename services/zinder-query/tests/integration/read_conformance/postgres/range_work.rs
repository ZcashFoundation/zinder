//! Counts compact blocks loaded for one byte-bounded `PostgreSQL` range page.
//!
//! Extending the offer past the page must leave the answer and the amount of
//! work unchanged. A size probe without a payload does not count as a loaded block.
//! A recorder scoped to each poll isolates concurrent tests.
//!
//! Post-quantum transparent data counts toward the budget in both tiers, and
//! a page carries it exactly when the request includes it.

use eyre::{ensure, eyre};
use metrics_exporter_prometheus::PrometheusBuilder;
use zinder_core::{
    BlockHeight, BlockId, CompactBlock, CompactChainMetadata, CompactSaplingSpend,
    CompactTransaction, CompactTransactionData, CompactTransparentInput, Network,
    PostQuantumOutput, TransactionId,
};
use zinder_query::{CanonicalReader, PostgresCanonicalReader};
use zinder_store::{
    CanonicalReorgPolicy, EncodedCompactBlockPayload, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, HeightOrder, RawBlobRetention, encode_compact_block_artifact,
};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureTransactionRows, sample_regtest_upgrade_activations,
};

use super::super::{
    ReaderHarness,
    canonical::{chain, range},
};
use super::{PostgresReaderHarness, PublishedReaders, compact_block_ranges::encoded_requests};

const FIRST: u32 = 2;
const TIP: u32 = 1_001;
const MIXED_SETTLED: u32 = 501;
/// Heights of the short offer, more than any page below keeps.
const SHORT_OFFER: u32 = 100;
/// Blocks that fill the exact budget of [`budgets`] and of the
/// post-quantum pages.
const PAGE_BLOCKS: usize = 4;
/// Tip of the chain whose blocks carry post-quantum transparent data.
const PQ_TIP: u32 = 9;
const COUNTER: &str = "zinder_postgres_compact_range_blocks_loaded_total";
const BOTH_ORDERS: [HeightOrder; 2] = [HeightOrder::Ascending, HeightOrder::Descending];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_live_tail_page_loads_the_same_blocks_from_a_longer_offer() -> eyre::Result<()> {
    let chain = range_work_chain()?;
    let mut harness = publish(&chain, FIRST - 1)?;
    let reader = harness.canonical_reader()?;
    assert_pages_ignore_the_rest_of_the_offer(&reader, [Tier::Live; 2]).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_settled_segment_page_loads_the_same_blocks_from_a_longer_offer() -> eyre::Result<()> {
    let chain = range_work_chain()?;
    let mut harness = publish(&chain, TIP)?;
    let reader = harness.canonical_reader()?;
    assert_pages_ignore_the_rest_of_the_offer(&reader, [Tier::Settled; 2]).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_mixed_range_loads_each_tier_only_when_the_page_reaches_it() -> eyre::Result<()> {
    let chain = range_work_chain()?;
    let mut harness = publish(&chain, MIXED_SETTLED)?;
    let reader = harness.canonical_reader()?;
    assert_pages_ignore_the_rest_of_the_offer(&reader, [Tier::Settled, Tier::Live]).await?;

    let short = (MIXED_SETTLED - 1, MIXED_SETTLED + 2);
    let expected = reader
        .compact_blocks_in_range(range(short.0, short.1))
        .await?;
    let exact = expected
        .iter()
        .map(|block| encode_compact_block_artifact(block).len())
        .sum();
    let both = LoadedBlocks {
        live: 2,
        settled: 2,
    };
    for order in BOTH_ORDERS {
        let long = match order {
            HeightOrder::Ascending => (short.0, TIP),
            HeightOrder::Descending => (FIRST, short.1),
        };
        let (blocks, work) = measured(decoded_page(&reader, long, order, exact)).await?;
        ensure!(blocks == expected, "{order:?} kept {:?}", heights(&blocks));
        ensure!(work == both, "{order:?} loaded {work:?}");
        for (reference, request) in encoded_requests(short, order, usize::MAX)
            .into_iter()
            .zip(encoded_requests(long, order, exact))
        {
            let reference = encoded_page(&reader, reference).await?;
            let (page, work) = measured(encoded_page(&reader, request)).await?;
            ensure!(
                same_encoded_page(&reference, &page),
                "{order:?} covered {:?}",
                page.covered
            );
            ensure!(work == both, "{order:?} loaded {work:?}");
        }
    }
    // The first live block is not the first block on the page. A size probe
    // must not send its payload when only one byte remains after settlement.
    let prefix = &expected[..2];
    let max_bytes = 1 + prefix
        .iter()
        .map(|block| encode_compact_block_artifact(block).len())
        .sum::<usize>();
    let order = HeightOrder::Ascending;
    let settled_only = LoadedBlocks {
        live: 0,
        settled: 2,
    };
    let (page, work) = measured(decoded_page(&reader, short, order, max_bytes)).await?;
    ensure!(
        page == prefix && work == settled_only,
        "deferred live probe loaded {work:?}"
    );
    for request in encoded_requests(short, order, max_bytes) {
        let (page, work) = measured(encoded_page(&reader, request)).await?;
        ensure!(
            page.block_count == prefix.len() && work == settled_only,
            "deferred live probe loaded {work:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn decoded_ranges_do_not_read_live_wire_payloads() -> eyre::Result<()> {
    let fixture = chain(RawBlobRetention::None);
    let mut harness = publish(&fixture, FIRST - 1)?;
    let reader = harness.canonical_reader()?;
    let expected = reader.compact_blocks_in_range(range(2, 4)).await?;
    assert_eq!(heights(&expected), [2, 3, 4]);

    // Make any SQL reference to the wire column fail, even if the caller ignores it.
    harness.execute(
        "ALTER TABLE {schema}.live_tail_block RENAME COLUMN compact_block_proto TO hidden_proto",
    )?;
    assert_eq!(reader.compact_blocks_in_range(range(2, 4)).await?, expected);
    for order in BOTH_ORDERS {
        for budget in [256 * 1024, usize::MAX] {
            assert_eq!(
                decoded_page(&reader, (2, 4), order, budget).await?,
                expected
            );
            let [blocks, _] = encoded_requests((2, 4), order, budget);
            assert!(encoded_page(&reader, blocks).await.is_err());
        }
    }
    Ok(())
}

/// Shows the counter detects a read that loads every block it is offered.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_read_without_a_budget_loads_every_offered_block() -> eyre::Result<()> {
    let chain = range_work_chain()?;
    for (settled, tier) in [(FIRST - 1, Tier::Live), (TIP, Tier::Settled)] {
        let mut harness = publish(&chain, settled)?;
        let reader = harness.canonical_reader()?;
        assert_unbounded_reads_load_every_block(&reader, tier).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn pages_count_and_project_post_quantum_transparent_data() -> eyre::Result<()> {
    let chain = post_quantum_chain()?;
    let blocks: Vec<CompactBlock> = chain
        .compact_block_artifacts()
        .into_iter()
        .filter(|block| block.height().value() >= FIRST)
        .collect();
    for (settled, tier) in [(FIRST - 1, Tier::Live), (PQ_TIP, Tier::Settled)] {
        let readers = PublishedReaders::publish(&baseline(&chain, settled)?)?;
        for order in BOTH_ORDERS {
            assert_post_quantum_pages(&readers, tier, order, &blocks).await?;
        }
    }
    Ok(())
}

/// The storage tier every read of a case loads its blocks from.
#[derive(Clone, Copy, Debug)]
enum Tier {
    Live,
    Settled,
}

/// Compact blocks one read loaded from each tier.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct LoadedBlocks {
    live: u64,
    settled: u64,
}

impl LoadedBlocks {
    /// Returns the blocks loaded from `tier`, requiring none from the other.
    fn loaded_from(self, tier: Tier) -> eyre::Result<u64> {
        let (loaded, other) = match tier {
            Tier::Live => (self.live, self.settled),
            Tier::Settled => (self.settled, self.live),
        };
        ensure!(other == 0, "a {tier:?} read loaded {self:?}");
        Ok(loaded)
    }
}

/// Both offers must load exactly the blocks on the page.
async fn assert_pages_ignore_the_rest_of_the_offer(
    reader: &PostgresCanonicalReader,
    tiers: [Tier; 2],
) -> eyre::Result<()> {
    let chain_blocks = reader.compact_blocks_in_range(range(FIRST, TIP)).await?;
    for (order, tier) in BOTH_ORDERS.into_iter().zip(tiers) {
        let mut walked = chain_blocks.clone();
        if order == HeightOrder::Descending {
            walked.reverse();
        }
        let lengths: Vec<usize> = walked
            .iter()
            .map(|block| encode_compact_block_artifact(block).len())
            .collect();
        for max_bytes in budgets(&lengths) {
            let kept = kept_blocks(&lengths, max_bytes);
            let case = format!("{tier:?} {order:?} page of {max_bytes} bytes");
            let [short, long] = offers(order);

            let (short_page, short_work) =
                measured(decoded_page(reader, short, order, max_bytes)).await?;
            let (long_page, long_work) =
                measured(decoded_page(reader, long, order, max_bytes)).await?;
            ensure!(
                short_page == ascending_page(&walked, kept, order),
                "{case} kept {:?}",
                heights(&short_page)
            );
            ensure!(
                long_page == short_page,
                "{case} kept {:?} from the long offer",
                heights(&long_page)
            );
            assert_bounded_work(&case, tier, kept, short_work, long_work)?;

            for (short_request, long_request) in encoded_requests(short, order, max_bytes)
                .into_iter()
                .zip(encoded_requests(long, order, max_bytes))
            {
                let case = format!("{case} as {:?}", short_request.output);
                let (short_page, short_work) =
                    measured(encoded_page(reader, short_request)).await?;
                let (long_page, long_work) = measured(encoded_page(reader, long_request)).await?;
                ensure!(
                    short_page.block_count == kept
                        && short_page.first_link.height == walked[0].height()
                        && short_page.last_link.height == walked[kept - 1].height(),
                    "{case} covered {:?}",
                    short_page.covered
                );
                ensure!(
                    same_encoded_page(&short_page, &long_page),
                    "{case} covered {:?} from the long offer",
                    long_page.covered
                );
                assert_bounded_work(&case, tier, kept, short_work, long_work)?;
            }
        }
    }
    Ok(())
}

/// Requires reads of the whole chain without a byte budget to load every
/// block from `tier`, as a page that loaded its whole offer would.
async fn assert_unbounded_reads_load_every_block(
    reader: &PostgresCanonicalReader,
    tier: Tier,
) -> eyre::Result<()> {
    let whole = (FIRST, TIP);
    let every_block = usize::try_from(TIP - FIRST + 1)?;
    for order in BOTH_ORDERS {
        let (blocks, work) = measured(decoded_page(reader, whole, order, usize::MAX)).await?;
        ensure!(
            blocks.len() == every_block,
            "{tier:?} {order:?} read kept {}",
            blocks.len()
        );
        ensure!(
            work.loaded_from(tier)? == u64::try_from(every_block)?,
            "{tier:?} {order:?} read loaded {work:?}"
        );
        for request in encoded_requests(whole, order, usize::MAX) {
            let (page, work) = measured(encoded_page(reader, request)).await?;
            ensure!(
                page.block_count == every_block,
                "{tier:?} {order:?} {:?} read kept {}",
                request.output,
                page.block_count
            );
            ensure!(
                work.loaded_from(tier)? == u64::try_from(every_block)?,
                "{tier:?} {order:?} {:?} read loaded {work:?}",
                request.output
            );
        }
    }
    Ok(())
}

/// A longer offer must leave both the selected tier and the work unchanged.
fn assert_bounded_work(
    case: &str,
    tier: Tier,
    kept: usize,
    short: LoadedBlocks,
    long: LoadedBlocks,
) -> eyre::Result<()> {
    ensure!(
        short == long,
        "{case} loaded {short:?} from the short offer and {long:?} from the long offer"
    );
    let loaded = short.loaded_from(tier)?;
    let kept = u64::try_from(kept)?;
    ensure!(
        loaded == kept,
        "{case} kept {kept} blocks and loaded {loaded}"
    );
    Ok(())
}

/// Projection changes the wire bytes, but the budget uses the stored size.
async fn assert_post_quantum_pages(
    readers: &PublishedReaders,
    tier: Tier,
    order: HeightOrder,
    blocks: &[CompactBlock],
) -> eyre::Result<()> {
    let mut walked = blocks.to_vec();
    if order == HeightOrder::Descending {
        walked.reverse();
    }
    let exact: usize = walked[..PAGE_BLOCKS]
        .iter()
        .map(|block| encode_compact_block_artifact(block).len())
        .sum();
    let whole = (FIRST, PQ_TIP);
    for (max_bytes, kept) in [(exact, PAGE_BLOCKS), (exact - 1, PAGE_BLOCKS - 1)] {
        let case = format!("{tier:?} {order:?} post-quantum page of {max_bytes} bytes");
        let (page, work) =
            measured(decoded_page(&readers.postgres, whole, order, max_bytes)).await?;
        ensure!(
            page == ascending_page(&walked, kept, order),
            "{case} kept {:?}",
            heights(&page)
        );
        let expected = u64::try_from(kept)?;
        ensure!(
            work.loaded_from(tier)? == expected,
            "{case} loaded {work:?}"
        );
        let [with_pq, frames] = encoded_requests(whole, order, max_bytes);
        let without_pq = EncodedCompactBlockRangeRequest {
            include_pq_transparent: false,
            ..with_pq
        };
        // RocksDB budgets projected live bytes separately. Compare the wire
        // bytes for the expected heights, independent of its page boundary.
        let covered = range(page[0].height().value(), page[kept - 1].height().value());
        let read = async |request: EncodedCompactBlockRangeRequest| -> eyre::Result<_> {
            let (page, work) = measured(encoded_page(&readers.postgres, request)).await?;
            let reference = encoded_page(
                &readers.rocksdb,
                EncodedCompactBlockRangeRequest {
                    range: covered,
                    max_bytes: usize::MAX,
                    ..request
                },
            )
            .await?;
            ensure!(
                page.block_count == kept && same_encoded_page(&page, &reference),
                "{case} differs from RocksDB for {request:?}"
            );
            ensure!(
                work.loaded_from(tier)? == expected,
                "{case} loaded {work:?}"
            );
            Ok(page)
        };
        let included = read(with_pq).await?;
        let excluded = read(without_pq).await?;
        ensure!(
            !same_encoded_page(&included, &excluded),
            "{case} projected no post-quantum data"
        );
        read(frames).await?;
    }
    Ok(())
}

/// Budgets that end a page on an oversized first block, on a block that
/// spends the budget exactly, and before a block that does not fit, for
/// blocks of `lengths` in the order a page reads them.
fn budgets(lengths: &[usize]) -> [usize; 5] {
    let filled: usize = lengths[..PAGE_BLOCKS].iter().sum();
    [0, 1, filled, filled + lengths[PAGE_BLOCKS] - 1, 256 * 1024]
}

/// Blocks a page of `max_bytes` keeps from blocks of `lengths`: the first,
/// then each next block that keeps the page within the budget, until the
/// page spends it.
fn kept_blocks(lengths: &[usize], max_bytes: usize) -> usize {
    let mut used = 0;
    let mut kept = 0;
    for &length in lengths {
        if kept > 0 && used + length > max_bytes {
            break;
        }
        used += length;
        kept += 1;
        if used >= max_bytes {
            break;
        }
    }
    kept
}

/// The short and the long offer of a read in `order`, which share the end
/// the read starts from.
const fn offers(order: HeightOrder) -> [(u32, u32); 2] {
    match order {
        HeightOrder::Ascending => [(FIRST, FIRST + SHORT_OFFER - 1), (FIRST, TIP)],
        HeightOrder::Descending => [(TIP - SHORT_OFFER + 1, TIP), (FIRST, TIP)],
    }
}

/// The first `kept` blocks of `walked`, a chain in `order`, in ascending
/// height order.
fn ascending_page(walked: &[CompactBlock], kept: usize, order: HeightOrder) -> Vec<CompactBlock> {
    let mut page = walked[..kept].to_vec();
    if order == HeightOrder::Descending {
        page.reverse();
    }
    page
}

fn heights(blocks: &[CompactBlock]) -> Vec<u32> {
    blocks.iter().map(|block| block.height().value()).collect()
}

/// Whether two encoded pages hold the same blocks, links, and bytes.
fn same_encoded_page(left: &EncodedCompactBlockRange, right: &EncodedCompactBlockRange) -> bool {
    let same_payload = match (&left.payload, &right.payload) {
        (EncodedCompactBlockPayload::Blocks(left), EncodedCompactBlockPayload::Blocks(right)) => {
            left == right
        }
        (
            EncodedCompactBlockPayload::BatchedFrames(left),
            EncodedCompactBlockPayload::BatchedFrames(right),
        ) => left == right,
        (EncodedCompactBlockPayload::Blocks(_), EncodedCompactBlockPayload::BatchedFrames(_))
        | (EncodedCompactBlockPayload::BatchedFrames(_), EncodedCompactBlockPayload::Blocks(_)) => {
            false
        }
    };
    same_payload
        && left.covered == right.covered
        && left.first_link == right.first_link
        && left.last_link == right.last_link
        && left.block_count == right.block_count
}

async fn decoded_page(
    reader: &PostgresCanonicalReader,
    (start, end): (u32, u32),
    order: HeightOrder,
    max_bytes: usize,
) -> eyre::Result<Vec<CompactBlock>> {
    Ok(reader
        .compact_blocks_in_range_up_to(range(start, end), order, max_bytes)
        .await?)
}

async fn encoded_page(
    reader: &impl CanonicalReader,
    request: EncodedCompactBlockRangeRequest,
) -> eyre::Result<EncodedCompactBlockRange> {
    reader
        .encoded_compact_block_range_up_to(request, None)
        .await?
        .ok_or_else(|| eyre!("a page keeps its first block"))
}

/// Runs `read` with a fresh recorder and returns the blocks it loaded.
///
/// The recorder is installed only while `read` is polled, so it counts the
/// blocks `read` loads itself and nothing a spawned task records.
async fn measured<Answer>(
    read: impl Future<Output = eyre::Result<Answer>>,
) -> eyre::Result<(Answer, LoadedBlocks)> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let mut read = std::pin::pin!(read);
    let answer = std::future::poll_fn(|context| {
        metrics::with_local_recorder(&recorder, || read.as_mut().poll(context))
    })
    .await?;
    let exposition = handle.render();
    Ok((
        answer,
        LoadedBlocks {
            live: loaded(&exposition, "live")?,
            settled: loaded(&exposition, "settled")?,
        },
    ))
}

/// The counter sample for `tier`, or zero when the read loaded nothing there.
fn loaded(exposition: &str, tier: &str) -> eyre::Result<u64> {
    let series = format!("{COUNTER}{{tier=\"{tier}\"}} ");
    exposition
        .lines()
        .find_map(|line| line.strip_prefix(&series))
        .map_or(Ok(0), |sample| {
            sample
                .parse()
                .map_err(|error| eyre!("{COUNTER} sample {sample:?}: {error}"))
        })
}

fn publish(chain: &ChainFixture, settled: u32) -> eyre::Result<PostgresReaderHarness> {
    PostgresReaderHarness::publish(
        &baseline(chain, settled)?,
        &sample_regtest_upgrade_activations(),
    )
}

fn baseline(chain: &ChainFixture, settled: u32) -> eyre::Result<CanonicalBaseline<'_>> {
    Ok(CanonicalBaseline::new(chain)
        .with_settled_tip(BlockHeight::new(settled))
        .with_reorg_policy(CanonicalReorgPolicy::new(1_000)?))
}

/// Vary spend counts so a 256 KiB page fills within the shorter offer.
fn range_work_chain() -> eyre::Result<ChainFixture> {
    mining_chain(TIP, |height| {
        Ok(CompactTransactionData {
            sapling_spends: spends(height, 95 + height % 2)?,
            ..CompactTransactionData::default()
        })
    })
}

/// Vary the stored size while keeping one Sapling spend in every projection.
fn post_quantum_chain() -> eyre::Result<ChainFixture> {
    mining_chain(PQ_TIP, |height| {
        Ok(CompactTransactionData {
            sapling_spends: spends(height, 1)?,
            post_quantum_inputs: (0..=height % 2)
                .map(|index| CompactTransparentInput {
                    previous_transaction_id: mined_id(height - 1),
                    previous_output_index: index,
                })
                .collect(),
            post_quantum_outputs: (0..3 + height % 3)
                .map(|output| {
                    let mut commitment = [height.to_le_bytes()[0]; 32];
                    commitment[..4].copy_from_slice(&output.to_le_bytes());
                    PostQuantumOutput {
                        value_zat: 10_000 * u64::from(output + 1),
                        format: 0,
                        scheme: 1,
                        commitment,
                    }
                })
                .collect(),
            ..CompactTransactionData::default()
        })
    })
}

/// A chain through `tip` whose blocks from [`FIRST`] each mine one
/// transaction with the compact data `mined` returns for its height and a
/// 5,000 zatoshi fee.
fn mining_chain(
    tip: u32,
    mined: impl Fn(u32) -> eyre::Result<CompactTransactionData>,
) -> eyre::Result<ChainFixture> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(tip);
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: 0,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    };
    for height in FIRST..=tip {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre!("the chain holds block {height}"))?
            .clone();
        let id = mined_id(height);
        let compact_data = CompactTransactionData {
            fee_zat: Some(5_000),
            ..mined(height)?
        };
        let mut rows = FixtureTransactionRows::from_raw_transaction(
            id,
            block.height,
            block.hash,
            0,
            height.to_le_bytes(),
        );
        rows.facts.public_facts.counts.sapling_spend_count =
            u32::try_from(compact_data.sapling_spends.len())?;
        let compact = CompactBlock::new(
            BlockId::new(block.height, block.hash),
            block.parent_hash,
            block.block_time_seconds,
            vec![CompactTransaction {
                index: 0,
                transaction_id: id,
                data: compact_data,
            }],
            metadata,
        )?;
        chain = chain
            .with_transaction_rows(rows)
            .with_compact_block_artifact(compact);
    }
    Ok(chain)
}

/// `count` Sapling spends of the transaction the block at `height` mines.
fn spends(height: u32, count: u32) -> eyre::Result<Vec<CompactSaplingSpend>> {
    Ok(vec![
        CompactSaplingSpend {
            nullifier: [height.to_le_bytes()[0]; 32],
        };
        usize::try_from(count)?
    ])
}

/// The transaction the block at `height` mines.
fn mined_id(height: u32) -> TransactionId {
    let mut bytes = [0x6b; 32];
    bytes[..4].copy_from_slice(&height.to_le_bytes());
    TransactionId::from_bytes(bytes)
}
