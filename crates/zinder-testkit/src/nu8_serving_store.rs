//! Canonical construction and view replay for the NU8 serving fixtures.
//!
//! Explorer and Cipherscan serve the [`Nu8RegtestChain`] from a canonical
//! store built through production construction and from every bundled view
//! the tailer replays from it. This module needs the `nu8-serving-store`
//! feature.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use crate::{MockNodeSource, Nu8RegtestChain, open_test_materialized_view_store_for_canonical};
use eyre::{Result, eyre};
use parking_lot::RwLock;
use tempfile::TempDir;
use zinder_core::{BlockId, NetworkUpgradeActivations, UnixTimestampMillis};
use zinder_ingest::{CanonicalConstructionConfig, load_fresh_canonical};
use zinder_materialized_views::MaterializedViewStore;
use zinder_materializer::{MaterializedViewReplayConfig, MaterializedViewTailer};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
    CanonicalStoreRequirements, RawBlobRetention, RocksDbCanonicalBuilder,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget, SpentOutputResolver,
};

/// Builds and publishes the canonical store from every fixture block through
/// production construction and records the outputs each block spends,
/// returning the directory that holds it.
///
/// # Errors
///
/// Returns an error when construction or baseline publication fails.
pub async fn build_nu8_canonical(
    chain: &Nu8RegtestChain,
    reorg_window_blocks: u32,
) -> Result<(TempDir, PathBuf, RocksDbCanonicalStore)> {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre!("the NU8 fixture holds no block"))?;
    let tip = chain.tip()?;
    let tip_id = BlockId::new(tip.height, tip.hash);
    let build_plan = CanonicalStoreBuildPlan::complete(
        chain.activations(),
        first.block_time_seconds.saturating_sub(1),
        tip_id,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(reorg_window_blocks)?,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &store_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source = MockNodeSource::from_blocks(chain.source_blocks().values().cloned())
        .with_checkpoints(chain.tree_state_checkpoints()?.into_values());
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::new(chain.activations().clone()),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip_id,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    let store = validated.publish_baseline(publication)?;
    store.record_spent_outputs_through_visible_tip(&mut SpentOutputResolver::default())?;
    Ok((temporary, store_path, store))
}

/// Builds every bundled view from the published canonical store, as the
/// tailer of a fresh deployment does.
///
/// # Errors
///
/// Returns an error when a store does not open or replay fails.
pub fn materialize_views(
    store_path: &Path,
    secondaries: &Path,
    activations: &NetworkUpgradeActivations,
    reorg_window_blocks: u32,
) -> Result<()> {
    let view_primary = open_test_materialized_view_store_for_canonical(store_path)?;
    let tail_canonical = RocksDbCanonicalSecondary::open_ready(
        store_path,
        secondaries.join("tail-canonical"),
        activations,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(reorg_window_blocks)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    build_tailer(
        Arc::new(RwLock::new(tail_canonical)),
        view_primary,
        Arc::new(activations.clone()),
        reorg_window_blocks,
    )
    .catch_up()?;
    Ok(())
}

/// Builds a view tailer over `canonical` with the default replay settings.
#[must_use]
pub fn build_tailer(
    canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    materialized_view_store: MaterializedViewStore,
    activations: Arc<NetworkUpgradeActivations>,
    reorg_window_blocks: u32,
) -> MaterializedViewTailer {
    MaterializedViewTailer {
        canonical,
        materialized_view_store,
        config: MaterializedViewReplayConfig::DEFAULT,
        activations,
        reorg_window_blocks,
        chain_event_retention_window: Some(Duration::from_hours(168)),
        cursor_at_risk_warning: Duration::from_hours(24),
        volume_space_guard: None,
    }
}
