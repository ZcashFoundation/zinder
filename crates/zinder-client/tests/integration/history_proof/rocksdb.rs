//! A `RocksDB` light-client proof store written by the production ingest
//! construction and follower from a node holding the fixture's blocks.

use std::{sync::Arc, time::Duration};

use eyre::OptionExt as _;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockId};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalFollowConfig, CanonicalFollower, RawBlobPolicy,
    follow_canonical_tip, load_fresh_canonical,
};
use zinder_query::{CanonicalReader, RocksDbCanonicalReader};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
    CanonicalStoreRequirements, RocksDbCanonicalBuilder, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::MockNodeSource;

use super::{
    chain::{BASELINE_SETTLED, BASELINE_TIP, Branch, HistoryBranches, REORG_WINDOW_BLOCKS},
    server::HistoryStore,
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// A canonical primary, the archive node it follows, and the secondaries
/// serving readers open beside it.
pub(super) struct RocksDbHistoryStore {
    store: Option<RocksDbCanonicalStore>,
    node: MockNodeSource,
    directory: TempDir,
    readers_opened: u32,
}

impl HistoryStore for RocksDbHistoryStore {
    async fn publish(
        chain: &HistoryBranches,
        policy: RawBlobPolicy,
        proofs: bool,
    ) -> eyre::Result<Self> {
        let node =
            MockNodeSource::from_blocks(chain.blocks_through(Branch::Main, BASELINE_TIP).cloned())
                .with_checkpoints(
                    chain
                        .checkpoints_through(Branch::Main, BASELINE_TIP)
                        .cloned(),
                )
                .with_activations(chain.activations().as_ref().clone());
        let directory = TempDir::new()?;
        let build_plan = CanonicalStoreBuildPlan::complete(
            chain.activations(),
            chain.genesis_time_seconds(),
            chain.block_id(Branch::Main, BASELINE_TIP)?,
            policy.to_retention(),
            CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        )?
        .with_light_client_proofs(proofs)?;
        let builder = RocksDbCanonicalBuilder::create_fresh(
            directory.path().join("canonical"),
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let construction = CanonicalConstructionConfig::for_local_tests(
            REQUEST_TIMEOUT,
            Arc::clone(chain.activations()),
        );
        let built = load_fresh_canonical(builder, &node, &construction).await?;
        let validated = built.builder.prepare_cold_certified_publication()?;
        let settled = chain.block_id(Branch::Main, BASELINE_SETTLED)?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            settled,
            chain.created_at(Branch::Main, BASELINE_TIP)?,
        ))?;
        Ok(Self {
            store: Some(validated.publish_baseline(publication)?),
            node,
            directory,
            readers_opened: 0,
        })
    }

    async fn extend_main(
        &mut self,
        chain: &HistoryBranches,
        through: BlockHeight,
    ) -> eyre::Result<()> {
        self.node
            .replace_checkpoints(chain.checkpoints_through(Branch::Main, through).cloned());
        self.node
            .replace_blocks(chain.blocks_through(Branch::Main, through).cloned());
        self.follow(chain, chain.block_id(Branch::Main, through)?)
            .await
    }

    async fn reorg(&mut self, chain: &HistoryBranches) -> eyre::Result<()> {
        let tip = chain.tip(Branch::Replacement)?;
        self.node.replace_checkpoints(
            chain
                .checkpoints_through(Branch::Replacement, tip.height)
                .cloned(),
        );
        self.node.replace_blocks(
            chain
                .blocks_through(Branch::Replacement, tip.height)
                .cloned(),
        );
        self.follow(chain, tip).await
    }

    async fn canonical_reader(&mut self) -> eyre::Result<Arc<dyn CanonicalReader>> {
        self.readers_opened += 1;
        let primary = self
            .store
            .as_ref()
            .ok_or_eyre("the follower kept the primary")?;
        let canonical = self.directory.path().join("canonical");
        let path = self
            .directory
            .path()
            .join(format!("secondary-{}", self.readers_opened));
        let network = primary.network();
        let requirements =
            CanonicalStoreRequirements::for_blob_retention(primary.raw_blob_retention());
        let reorg = primary.reorg_policy();
        let reader = tokio::task::spawn_blocking(move || -> eyre::Result<_> {
            let secondary = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
                canonical,
                path,
                network,
                requirements,
                reorg,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            Ok(RocksDbCanonicalReader::new(secondary)?)
        })
        .await??;
        Ok(Arc::new(reader))
    }
}

impl RocksDbHistoryStore {
    /// Follows the node until the primary's visible tip is `target`.
    async fn follow(&mut self, chain: &HistoryBranches, target: BlockId) -> eyre::Result<()> {
        let store = self
            .store
            .take()
            .ok_or_eyre("the follower kept the primary")?;
        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let follower = CanonicalFollower::new(
            &self.node,
            Arc::clone(chain.activations()),
            CanonicalFollowConfig {
                request_timeout: REQUEST_TIMEOUT,
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: Some(target.height),
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                source_tip_wake: None,
                node_failover: None,
                retained_history_check_interval: None,
            },
            &readiness,
            &cancel,
        );
        let store = tokio::time::timeout(
            Duration::from_secs(60),
            follow_canonical_tip(store, follower),
        )
        .await??;
        let visible = store.event_fence().visible_tip();
        eyre::ensure!(
            visible == target,
            "the follower stopped at {visible:?}, not {target:?}"
        );
        self.store = Some(store);
        Ok(())
    }
}
