//! Light-wallet reads whose PostgreSQL epoch a reorg replaces while they run.

use metrics_exporter_prometheus::PrometheusBuilder;
use tokio_postgres::NoTls;
use zinder_core::{UnixTimestampMillis, wire::encode_internal_block_hash};
use zinder_lightwalletd::{DEFAULT_TIP_WAIT_MAX_BLOCKS, DEFAULT_TIP_WAIT_MAX_WAITERS, TipWait};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresCanonicalWriter,
    PostgresPoolConfig, PostgresReaderConfig, PostgresWriterConfig,
};
use zinder_query::PostgresSnapshotReader;
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::TREE_STATE_CHECKPOINT_STRIDE;

use super::postgres_tree_state::{
    TARGET_HEIGHT, TIP_HEIGHT, adapter_at, assert_reorg_status, open_sparse_store, slot_at,
    sparse_blocks, tree_state_request_by_hash,
};
use super::*;

/// The settled tip of the sparse store, before and after each reorg.
const SETTLED_HEIGHT: u32 = TREE_STATE_CHECKPOINT_STRIDE;
const TIP_WAIT: Duration = Duration::from_secs(3);

/// A served view that a reorg has replaced in the store, while the slot still
/// serves it until a test publishes the new one.
struct ReplacedView {
    client: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
    schema: String,
    slot: CanonicalReaderSlot,
    adapter: LightwalletdGrpcAdapter<NodeBackedLightWallet>,
    before: PostgresCanonicalSnapshot,
    after: PostgresCanonicalSnapshot,
    old_chain: ChainFixture,
    new_chain: ChainFixture,
    _writer: PostgresCanonicalWriter,
    _segments: tempfile::TempDir,
}

impl ReplacedView {
    /// Replaces every block from `fork_height` through the tip.
    async fn open(label: &str, fork_height: u32) -> Result<Self> {
        Self::open_with_new_tip(label, fork_height, TIP_HEIGHT).await
    }

    /// Replaces the blocks from `fork_height` with a chain that ends at
    /// `new_tip`.
    async fn open_with_new_tip(label: &str, fork_height: u32, new_tip: u32) -> Result<Self> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_reorg_{label}_{}", std::process::id());
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        let driver = tokio::spawn(connection);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
        let pool = PostgresPoolConfig::new(url.into(), &schema);
        let schedule = one_upgrade_per_height()?;
        let network = schedule.network();
        let config = PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "reorg");
        let (old_chain, mut writer) = open_sparse_store(config, &schedule).await?;
        let (reader, before, _) =
            PostgresCanonicalReader::open(PostgresReaderConfig::new(pool, blobs, network)).await?;
        let slot = slot_at(before.clone());
        let adapter = adapter_at(&slot, network)?.with_tip_wait(TipWait::new(
            TIP_WAIT,
            DEFAULT_TIP_WAIT_MAX_BLOCKS,
            DEFAULT_TIP_WAIT_MAX_WAITERS,
        ));
        let fork = BlockHeight::new(fork_height);
        let new_chain = old_chain
            .fork_at(fork)?
            .extend_blocks(new_tip - fork_height + 1);
        let replacement = sparse_blocks(&new_chain, &schedule)?
            .into_iter()
            .filter(|block| block.facts.block_header.height >= fork)
            .map(|block| (block, Vec::new()))
            .collect();
        writer
            .commit_live_replacement(fork, replacement, &schedule, UnixTimestampMillis::new(2))
            .await?;
        let (after, _) = reader.refresh_snapshot().await?;
        assert!(after.chain_epoch().id > before.chain_epoch().id);
        assert_eq!(
            after.chain_epoch().settled_tip_height,
            BlockHeight::new(SETTLED_HEIGHT)
        );
        Ok(Self {
            client,
            driver,
            schema,
            slot,
            adapter,
            before,
            after,
            old_chain,
            new_chain,
            _writer: writer,
            _segments: segments,
        })
    }

    fn serve(&self, snapshot: &PostgresCanonicalSnapshot) {
        drop(
            self.slot
                .publish(Arc::new(PostgresSnapshotReader::new(snapshot.clone()))),
        );
    }

    /// Runs `read` while the slot serves the replaced view, and publishes the
    /// new view only once `read` has met the replacement and waits.
    async fn read_across<T>(
        &self,
        read: impl Future<Output = std::result::Result<T, Status>>,
    ) -> Result<std::result::Result<T, Status>> {
        self.serve(&self.before);
        let mut read = std::pin::pin!(read);
        tokio::select! {
            early = &mut read => {
                let outcome = early.err().map_or_else(|| "an answer".to_owned(), |status| status.to_string());
                return Err(eyre!("ended before the new view was served: {outcome}"));
            }
            () = tokio::time::sleep(Duration::from_millis(300)) => {}
        }
        self.serve(&self.after);
        Ok(read.await)
    }

    async fn close(self) -> Result<()> {
        self.client
            .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .await?;
        self.driver.abort();
        Ok(())
    }
}

fn hash_at(chain: &ChainFixture, height: u32) -> Result<BlockHash> {
    chain
        .block_at(BlockHeight::new(height))
        .map(|block| block.hash)
        .ok_or_else(|| eyre!("missing fixture block {height}"))
}

fn block_id(height: u32) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height: u64::from(height),
        hash: Vec::new(),
    }
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_settled_tree_state_succeeds_while_a_reorg_replaces_the_tip() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let view = ReplacedView::open("settled", TIP_HEIGHT).await?;
    let settled_hash = hash_at(&view.old_chain, SETTLED_HEIGHT)?;
    for request in [
        Request::new(block_id(SETTLED_HEIGHT)),
        tree_state_request_by_hash(settled_hash),
    ] {
        let state = view
            .read_across(view.adapter.get_tree_state(request))
            .await??
            .into_inner();
        assert_eq!(state.height, u64::from(SETTLED_HEIGHT));
        assert_eq!(state.hash, encode_rpc_block_hash_hex(settled_hash));
    }
    let latest = view
        .read_across(
            view.adapter
                .get_latest_tree_state(Request::new(lightwalletd::Empty {})),
        )
        .await??
        .into_inner();
    assert_eq!(
        latest.hash,
        encode_rpc_block_hash_hex(hash_at(&view.new_chain, TIP_HEIGHT)?)
    );
    let rendered = recorder.handle().render();
    assert!(
        rendered.contains(
            "zinder_lightwalletd_served_tip_recaptures_total{method=\"get_tree_state\",outcome=\"answered\"} 2"
        ),
        "{rendered}"
    );
    view.close().await
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_replaced_height_follows_the_new_chain() -> Result<()> {
    let view = ReplacedView::open("replaced", TARGET_HEIGHT).await?;
    let old_hash = hash_at(&view.old_chain, TARGET_HEIGHT)?;
    let new_hash = hash_at(&view.new_chain, TARGET_HEIGHT)?;
    assert_ne!(old_hash, new_hash);
    let state = view
        .read_across(
            view.adapter
                .get_tree_state(Request::new(block_id(TARGET_HEIGHT))),
        )
        .await??
        .into_inner();
    assert_eq!(state.hash, encode_rpc_block_hash_hex(new_hash));
    let displaced = view
        .read_across(
            view.adapter
                .get_tree_state(tree_state_request_by_hash(old_hash)),
        )
        .await?
        .err()
        .ok_or_else(|| eyre!("served the tree state of a displaced block"))?;
    assert_eq!(displaced.code(), Code::InvalidArgument, "{displaced}");
    view.close().await
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_height_above_a_lowered_tip_is_refused_without_another_wait() -> Result<()> {
    let view = ReplacedView::open_with_new_tip("lowered", TARGET_HEIGHT, TARGET_HEIGHT).await?;
    let started = tokio::time::Instant::now();
    let tree_state = view
        .read_across(
            view.adapter
                .get_tree_state(Request::new(block_id(TIP_HEIGHT))),
        )
        .await?
        .err()
        .ok_or_else(|| eyre!("served a tree state above the tip"))?;
    assert_eq!(tree_state.code(), Code::InvalidArgument, "{tree_state}");
    let block = view
        .read_across(view.adapter.get_block(Request::new(block_id(TIP_HEIGHT))))
        .await?
        .err()
        .ok_or_else(|| eyre!("served a block above the tip"))?;
    assert_eq!(block.code(), Code::OutOfRange, "{block}");
    assert!(started.elapsed() < TIP_WAIT);
    view.close().await
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_lost_epoch_without_a_new_view_is_refused_within_the_deadline() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let view = ReplacedView::open("unpublished", TIP_HEIGHT).await?;
    let mut request = Request::new(block_id(SETTLED_HEIGHT));
    request.set_timeout(Duration::from_secs(1));
    let started = tokio::time::Instant::now();
    let refused = view
        .adapter
        .get_tree_state(request)
        .await
        .err()
        .ok_or_else(|| eyre!("served a tree state through a stale pin"))?;
    assert!(started.elapsed() < TIP_WAIT);
    assert_reorg_status(&refused)?;
    let rendered = recorder.handle().render();
    assert!(
        rendered.contains(
            "zinder_lightwalletd_served_tip_recaptures_total{method=\"get_tree_state\",outcome=\"not_published\"} 1"
        ),
        "{rendered}"
    );
    view.close().await
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_unpinned_reads_answer_from_the_view_that_replaces_theirs() -> Result<()> {
    let view = ReplacedView::open("unpinned", TIP_HEIGHT).await?;
    let new_tip = hash_at(&view.new_chain, TIP_HEIGHT)?;
    let block = view
        .read_across(view.adapter.get_block(Request::new(block_id(TIP_HEIGHT))))
        .await??
        .into_inner();
    assert_eq!(block.hash, encode_internal_block_hash(new_tip));
    let info = view
        .read_across(
            view.adapter
                .get_lightd_info(Request::new(lightwalletd::Empty {})),
        )
        .await??
        .into_inner();
    assert_eq!(info.block_height, u64::from(TIP_HEIGHT));
    let absent = view
        .read_across(
            view.adapter
                .get_transaction(Request::new(lightwalletd::TxFilter {
                    hash: vec![0x77; 32],
                    ..Default::default()
                })),
        )
        .await?
        .err()
        .ok_or_else(|| eyre!("served an unknown transaction"))?;
    assert_eq!(absent.code(), Code::NotFound, "{absent}");
    let mut blocks = view
        .read_across(
            view.adapter
                .get_block_range(Request::new(lightwalletd::BlockRange {
                    start: Some(block_id(TARGET_HEIGHT)),
                    end: Some(block_id(TIP_HEIGHT)),
                    pool_types: Vec::new(),
                })),
        )
        .await??
        .into_inner();
    let mut hashes = Vec::new();
    while let Some(block) = blocks.next().await.transpose()? {
        hashes.push(block.hash);
    }
    assert_eq!(
        hashes,
        [
            encode_internal_block_hash(hash_at(&view.old_chain, TARGET_HEIGHT)?).to_vec(),
            encode_internal_block_hash(new_tip).to_vec(),
        ]
    );
    view.close().await
}
