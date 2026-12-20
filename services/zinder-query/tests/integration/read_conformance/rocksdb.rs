//! The conformance suite run against the `RocksDB` serving readers.

use std::{future::Future, time::Duration};

use eyre::eyre;
use tempfile::TempDir;
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::transport::Server;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainFreshness, Network,
    NetworkUpgradeActivations, wire::encode_height_key_ascending,
};
use zinder_proto::wire::chain_freshness_message;
use zinder_query::{
    AdmittedIngestControl, ArtifactKey, CanonicalReader, NativeIndexGrpcAdapter,
    RocksDbCanonicalReader, RocksDbWalletReader, StorageReadError, WalletEndpointMetadata,
    WalletServingPairSlot, WalletServingQuery, WalletServingReadiness, read_on_blocking_thread,
    spawn_wallet_ingest_control_readiness_probe,
};
use zinder_runtime::Readiness;
use zinder_store::{
    ArtifactFamily, BlockHashLookup, RocksDbCanonicalSecondary, RocksDbResourceBudget,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixture,
    sample_regtest_upgrade_activations,
};

use super::{
    ReaderHarness, ReplacedFence, ScheduleRevisionHarness, WalletReaderHarness,
    follow_blocks::{
        FollowEndpoint, FollowHarness, WriterAttestation, canonical_only_pair, pin_retention,
    },
    follow_blocks_conformance, schedule_revision_conformance, shared_reader_conformance,
    spent_output_conformance,
    spent_outputs::SpentOutputHarness,
    stateless_serving_conformance, store_lineage_conformance, wallet_reader_conformance,
};

/// Period of the query's ingest-control probe, which records each
/// attestation the writer's `WriterStatus` carries.
const INGEST_PROBE_INTERVAL: Duration = Duration::from_millis(20);

/// A production canonical primary, with readers opened as `RocksDB`
/// secondaries beside it.
pub(crate) struct RocksDbReaderHarness {
    writer: CanonicalWriterFixture,
    secondaries: TempDir,
    readers_opened: u32,
}

impl ReaderHarness for RocksDbReaderHarness {
    type Canonical = RocksDbCanonicalReader;

    // Each reader is a secondary that never catches up, so it answers from
    // the chain it opened on.
    const REPLACED_FENCE: ReplacedFence = ReplacedFence::Kept;

    fn publish(
        baseline: &CanonicalBaseline<'_>,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<Self> {
        Ok(Self {
            writer: CanonicalWriterFixture::publish(baseline, activations)?,
            secondaries: TempDir::new()?,
            readers_opened: 0,
        })
    }

    fn append_live_block(
        &mut self,
        chain: &ChainFixture,
        settled_tip: BlockId,
    ) -> eyre::Result<()> {
        self.writer
            .append_live_block_with_settled_tip(chain, settled_tip)
            .map(drop)
    }

    fn replace_live_blocks(
        &mut self,
        replacement_chain: &ChainFixture,
        first_replaced_height: BlockHeight,
    ) -> eyre::Result<()> {
        self.writer
            .replace_live_blocks(replacement_chain, first_replaced_height)
            .map(drop)
    }

    fn prune_chain_events_before(&mut self, oldest_retained_sequence: u64) -> eyre::Result<()> {
        self.writer
            .prune_canonical_events_before(oldest_retained_sequence)
            .map(drop)
    }

    fn canonical_reader(&mut self) -> eyre::Result<RocksDbCanonicalReader> {
        Ok(RocksDbCanonicalReader::new(self.canonical_secondary()?)?)
    }
}

impl SpentOutputHarness for RocksDbReaderHarness {
    fn record_spent_outputs(&mut self) -> eyre::Result<()> {
        self.writer.record_spent_outputs().map(drop)
    }
}

impl RocksDbReaderHarness {
    /// Opens a canonical secondary at the current fence.
    fn canonical_secondary(&mut self) -> eyre::Result<RocksDbCanonicalSecondary> {
        self.readers_opened = self
            .readers_opened
            .checked_add(1)
            .ok_or_else(|| eyre!("the harness opened too many readers"))?;
        let primary = self.writer.canonical_primary()?;
        Ok(
            RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
                self.writer.canonical_primary_path(),
                self.secondaries
                    .path()
                    .join(format!("canonical-{}", self.readers_opened)),
                primary.network(),
                zinder_store::CanonicalStoreRequirements::for_blob_retention(
                    primary.raw_blob_retention(),
                ),
                primary.reorg_policy(),
                RocksDbResourceBudget::for_local_tests(),
            )?,
        )
    }
}

/// Admitting a `RocksDB` canonical reader fails with the engine-neutral
/// [`StorageReadError`], so code that admits one names no `RocksDB` error.
#[test]
fn admitting_a_rocksdb_canonical_reader_fails_with_the_neutral_read_error() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let mut harness = RocksDbReaderHarness::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let admitted: Result<RocksDbCanonicalReader, StorageReadError> =
        RocksDbCanonicalReader::new(harness.canonical_secondary()?);
    assert_eq!(
        admitted?.chain_epoch().visible_tip_height,
        BlockHeight::new(2)
    );
    Ok(())
}

/// A read that [`read_on_blocking_thread`] drives runs on the blocking
/// thread driving it, so it waits for no second blocking thread.
///
/// The runtime has one blocking thread, and the read's driver holds it.
#[test]
fn a_read_driven_on_a_blocking_thread_reads_on_that_thread() -> eyre::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    let outcome = runtime.block_on(async {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let mut harness = RocksDbReaderHarness::publish(
            &CanonicalBaseline::new(&chain),
            &sample_regtest_upgrade_activations(),
        )?;
        let reader = harness.canonical_reader()?;
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
        let driven = tokio::task::spawn_blocking(move || {
            read_on_blocking_thread(reader.compact_blocks_in_range(range))
        });
        let blocks = tokio::time::timeout(Duration::from_secs(5), driven)
            .await
            .map_err(|_| eyre!("the driven read waited for a second blocking thread"))???;
        assert_eq!(blocks.len(), 3);
        eyre::Ok(())
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    outcome
}

/// A hash the best-chain index resolves to a block whose compact block the
/// store lacks fails as that block's missing compact block, so a caller
/// does not report it as a hash outside the best chain.
#[tokio::test]
async fn a_resolved_hash_without_its_compact_block_reports_the_block_unavailable()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let damaged = chain
        .block_at(BlockHeight::new(2))
        .cloned()
        .ok_or_else(|| eyre!("the fixture must contain height 2"))?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let canonical_primary_path = writer.canonical_primary_path().to_owned();
    let mut store_fixture = writer.into_serving_store_fixture()?;
    delete_compact_block_row(&canonical_primary_path, damaged.height)?;
    let (mut canonical, _wallet) = store_fixture.take_readers()?;
    canonical.try_catch_up()?;
    let reader = RocksDbCanonicalReader::new(canonical)?;

    assert_eq!(
        reader.block_hash_lookup(damaged.hash).await?,
        BlockHashLookup::Resolved(BlockId::new(damaged.height, damaged.hash))
    );
    let outcome = reader.compact_block_by_hash(damaged.hash).await;
    assert!(
        matches!(
            &outcome,
            Err(StorageReadError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                key: ArtifactKey::BlockHeight(height),
            }) if *height == damaged.height
        ),
        "expected the missing compact block, got {outcome:?}"
    );
    let unknown = BlockHash::from_bytes([0xee; 32]);
    assert_eq!(reader.compact_block_by_hash(unknown).await?, None);
    Ok(())
}

/// Deletes the compact block at `height` from a closed canonical primary,
/// as store damage would.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn delete_compact_block_row(
    canonical_primary_path: &std::path::Path,
    height: BlockHeight,
) -> eyre::Result<()> {
    let options = rust_rocksdb::Options::default();
    let families = rust_rocksdb::DB::list_cf(&options, canonical_primary_path)?;
    let db = rust_rocksdb::DB::open_cf(&options, canonical_primary_path, &families)?;
    let family = db
        .cf_handle("live_tail_block")
        .ok_or_else(|| eyre!("the canonical primary has no live-tail-block family"))?;
    db.delete_cf(&family, encode_height_key_ascending(height))?;
    db.flush_cf(&family)?;
    Ok(())
}

/// The writer's attestation as its ingest control carries it, read by the
/// query's ingest-control probe.
pub(crate) struct IngestControlAttestation {
    ingest: IngestControlFixture,
    _probe: DropGuard,
}

impl WriterAttestation for IngestControlAttestation {
    fn attest(&self, freshness: &ChainFreshness) -> impl Future<Output = eyre::Result<()>> {
        self.ingest
            .set_freshness(Some(chain_freshness_message(freshness)));
        std::future::ready(Ok(()))
    }

    fn report_schedule(&self, schedule: Option<zinder_query::NetworkUpgradeScheduleIdentity>) {
        self.ingest.set_network_upgrade_schedule(
            schedule.map(|schedule| (schedule.revision, schedule.activations_fingerprint)),
        );
    }
}

impl FollowHarness for RocksDbReaderHarness {
    type Writer = IngestControlAttestation;

    async fn serve_follow(
        &mut self,
        idle_interval: Duration,
    ) -> eyre::Result<(FollowEndpoint, IngestControlAttestation)> {
        let ingest = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let admitted =
            AdmittedIngestControl::connect(ingest.endpoint(), None, Network::ZcashRegtest).await?;
        let probe = CancellationToken::new();
        // The probe stops when the attestation drops its guard.
        drop(spawn_wallet_ingest_control_readiness_probe(
            admitted.clone(),
            WalletServingReadiness::new(Readiness::default()),
            INGEST_PROBE_INTERVAL,
            probe.clone(),
        ));
        let (slot, updater) =
            WalletServingPairSlot::with_updater(canonical_only_pair(self)?, pin_retention());
        let servers = NativeIndexGrpcAdapter::new(
            WalletServingQuery::from_admitted_native_serving_pair(slot, admitted),
            WalletEndpointMetadata::default(),
        )
        .with_follow_idle_interval(idle_interval)
        .into_servers();
        let endpoint =
            FollowEndpoint::spawn(Server::builder().add_service(servers.chain), updater).await?;
        Ok((
            endpoint,
            IngestControlAttestation {
                ingest,
                _probe: probe.drop_guard(),
            },
        ))
    }
}

impl WalletReaderHarness for RocksDbReaderHarness {
    type Wallet = RocksDbWalletReader;

    const WALLET_REPLACED_FENCE: ReplacedFence = ReplacedFence::Kept;

    fn wallet_reader(&mut self) -> eyre::Result<RocksDbWalletReader> {
        // The serving fixture shares the writer's directory, so its readers
        // stay valid after the fixture is dropped.
        let (_canonical, wallet) = self.writer.serving_store_fixture()?.take_readers()?;
        Ok(RocksDbWalletReader::new(wallet))
    }
}

shared_reader_conformance!(RocksDbReaderHarness);

// The store lineage, spent-output, and `FollowBlocks` cases need a persistent
// store, which the in-memory reference lacks.
impl ScheduleRevisionHarness for RocksDbReaderHarness {
    fn admit_upgrade_schedule(
        &mut self,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        self.writer.admit_network_upgrade_schedule(activations)
    }
}

mod schedule_revision_cases {
    super::schedule_revision_conformance!(super::RocksDbReaderHarness);
}

mod store_lineage_cases {
    super::store_lineage_conformance!(super::RocksDbReaderHarness);
}

mod spent_output_cases {
    super::spent_output_conformance!(super::RocksDbReaderHarness);
}

mod follow_blocks_cases {
    super::follow_blocks_conformance!(super::RocksDbReaderHarness);
}

// The wallet and stateless serving cases need a wallet projection, which only
// `RocksDB` builds.
mod wallet_cases {
    super::wallet_reader_conformance!(super::RocksDbReaderHarness);
}

mod stateless_serving_cases {
    super::stateless_serving_conformance!(super::RocksDbReaderHarness);
}

mod sealed_segment_cases {
    crate::integration::read_conformance::sealed_segment_conformance!(super::RocksDbReaderHarness);
}
