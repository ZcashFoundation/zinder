//! A canonical writer's reorg halt at a `PostgreSQL` `ChainIndex` listener.
//!
//! A `PostgreSQL` writer that stops on a fork deeper than its reorg window
//! records the halt in the store, so the query learns it when it opens the
//! store and at each refresh. These cases serve the query behind the
//! listener's traffic gate, as the runtime composes it, and check that calls
//! and open event streams end with the typed `REORG_WINDOW_EXCEEDED` refusal
//! until the writer clears the record.

use std::{sync::Arc, time::Duration};

use eyre::{ensure, eyre};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status, Streaming};
use tonic_types::StatusExt as _;
use zinder_core::{BlockHeight, UnixTimestampMillis};
use zinder_postgres::PostgresWriterReorgHalt;
use zinder_proto::{
    v1::{chain, ops::ErrorReason},
    wire::decode_reorg_window_exceeded_metadata,
};
use zinder_query::{
    NativeIndexGrpcAdapter, PostgresCanonicalReader, PostgresCanonicalRefresh, PostgresLiveMempool,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
    WalletServingReadiness, publish_postgres_storage_readiness, spawn_postgres_canonical_refresh,
};
use zinder_runtime::{
    ClientAddressSource, Readiness, ReadinessCause, ReadinessInput, RuntimeSupervisionError,
    ShutdownRequest, SupervisedRuntime, SupervisedTasks,
};
use zinder_store::RawBlobRetention;
use zinder_testkit::{CanonicalBaseline, NativeIndexClients, sample_regtest_upgrade_activations};

use super::super::{
    ReaderHarness as _,
    canonical::{TIP, block_id, chain_with_mined_transaction},
};
use super::PostgresReaderHarness;

const HALT: PostgresWriterReorgHalt = PostgresWriterReorgHalt {
    required_depth: 1_001,
    configured_window_blocks: 1_000,
    covered_depth_blocks: 1_000,
};
const OBSERVED_AT: UnixTimestampMillis = UnixTimestampMillis::new(1_700_000_001_000);
/// Far beyond this test's run, so the writer's lease never lapses in it.
const STALENESS_CEILING: Duration = Duration::from_secs(300);
/// How long a listener may take to observe a record the writer changed.
const REFRESH_DEADLINE: Duration = Duration::from_secs(10);

/// Both an open listener and a restarted listener refuse reads until the halt clears.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_recorded_reorg_halt_refuses_the_listener_until_the_writer_clears_it() -> eyre::Result<()>
{
    let (chain, _) = chain_with_mined_transaction(RawBlobRetention::None)?;
    let harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(2)),
        &sample_regtest_upgrade_activations(),
    )?;
    let mut mempool = harness.mempool_writer()?;
    mempool
        .replace_snapshot(&[], &[], OBSERVED_AT, block_id(&chain, TIP)?)
        .await?;
    let mut serving = HaltEndpoint::serve(&harness).await?;
    serving.reads().await?;
    let mut chain_events = serving.chain_events().await?;
    let mut mempool_events = serving.mempool_events().await?;
    let mut followed = serving.follow_blocks_above_tip().await?;

    harness.record_reorg_halt(HALT)?;
    serving.await_refusal().await?;
    assert_halt(&stream_end(&mut chain_events).await?)?;
    assert_halt(&stream_end(&mut mempool_events).await?)?;
    assert_halt(&stream_end(&mut followed).await?)?;

    let mut restarted = HaltEndpoint::serve(&harness).await?;
    restarted.assert_refused().await?;

    ensure!(harness.clear_reorg_halt()?, "the store must hold the halt");
    serving.await_admission().await?;
    restarted.await_admission().await?;
    let mut recovered = serving.follow_blocks_above_tip().await?;
    ensure!(
        tokio::time::timeout(Duration::from_millis(100), recovered.next())
            .await
            .is_err(),
        "a follow stream opened after the writer cleared its halt ended"
    );
    serving.shut_down().await?;
    restarted.shut_down().await
}

/// `ChainIndex` served behind the traffic gate from a `PostgreSQL` reader
/// that follows the store, as the runtime composes it.
struct HaltEndpoint {
    clients: NativeIndexClients,
    shutdown: ShutdownRequest,
    supervised: JoinHandle<Result<(), RuntimeSupervisionError>>,
}

impl HaltEndpoint {
    /// Opens a reader, publishes the readiness its first fence carries, and
    /// only then serves, as the runtime does.
    async fn serve(harness: &PostgresReaderHarness) -> eyre::Result<Self> {
        let (reader, snapshot, fence) = harness.open_reader_with_fence()?;
        let readiness = Readiness::default();
        let serving_readiness = WalletServingReadiness::new(readiness.clone());
        // Stands for the node probe's first observation.
        serving_readiness
            .canonical_admission()
            .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        publish_postgres_storage_readiness(&serving_readiness, &fence, STALENESS_CEILING, None)
            .await;

        let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
        let stopping = runtime.stopping();
        let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::canonical_only(
            Arc::new(PostgresCanonicalReader::new(snapshot.clone())),
        )?));
        let (mempool, poller) =
            PostgresLiveMempool::spawn(reader.mempool_reader(), stopping.clone());
        let refresh = spawn_postgres_canonical_refresh(
            reader,
            serving_readiness.clone(),
            PostgresCanonicalRefresh {
                served: snapshot,
                last_active_lease_at: fence.lease_active.then(tokio::time::Instant::now),
                catchup_interval: Duration::from_millis(25),
                staleness_ceiling: STALENESS_CEILING,
                requires_mempool_heartbeat: false,
                cancel: stopping.clone(),
                serving_slot: None,
            },
            // The record changes no epoch, so the served pair stays.
            |_| Ok(()),
        );
        let query = WalletServingQuery::postgres_chain_index(slot, mempool);
        let servers = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default())
            // A follow stream above the tip then sends no step during the test.
            .with_follow_idle_interval(STALENESS_CEILING)
            .with_traffic_readiness(readiness.clone())
            .with_shutdown(stopping)
            .into_servers();
        let router = runtime.public_grpc_router_with_companion_and_transport(
            crate::common::native_listener_services(servers),
            ClientAddressSource::Connection,
            &readiness,
            std::convert::identity,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown());
        let shutdown = runtime.shutdown_request();
        let supervised = tokio::spawn(
            runtime.supervise(
                server,
                SupervisedTasks::new()
                    .with_fallible("postgres-canonical publisher", refresh)
                    .with("postgres mempool poller", poller),
                move || serving_readiness.publish_shutting_down(),
            ),
        );
        let clients = NativeIndexClients::connect(format!("http://{address}")).await?;
        Ok(Self {
            clients,
            shutdown,
            supervised,
        })
    }

    /// Reads the visible tip, which answers with the chain tip, and a block
    /// the store holds.
    async fn reads(&mut self) -> Result<(), Status> {
        self.clients
            .chain
            .visible_tip_block(chain::VisibleTipBlockRequest::default())
            .await?;
        self.clients
            .chain
            .compact_block(chain::CompactBlockRequest {
                height: 1,
                ..chain::CompactBlockRequest::default()
            })
            .await?;
        Ok(())
    }

    async fn assert_refused(&mut self) -> eyre::Result<()> {
        let tip = self
            .clients
            .chain
            .visible_tip_block(chain::VisibleTipBlockRequest::default())
            .await
            .err()
            .ok_or_else(|| eyre!("a halted listener answered the visible tip"))?;
        assert_halt(&tip)?;
        let stored = self
            .clients
            .chain
            .compact_block(chain::CompactBlockRequest {
                height: 1,
                ..chain::CompactBlockRequest::default()
            })
            .await
            .err()
            .ok_or_else(|| eyre!("a halted listener answered a stored block"))?;
        assert_halt(&stored)
    }

    /// Waits for the refresh that reads the halt, then checks every call.
    async fn await_refusal(&mut self) -> eyre::Result<()> {
        let deadline = tokio::time::Instant::now() + REFRESH_DEADLINE;
        while self.reads().await.is_ok() {
            ensure!(
                tokio::time::Instant::now() < deadline,
                "the listener kept serving after the writer recorded its halt"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        self.assert_refused().await
    }

    /// Waits for the refresh that reads the writer's clear.
    async fn await_admission(&mut self) -> eyre::Result<()> {
        let deadline = tokio::time::Instant::now() + REFRESH_DEADLINE;
        loop {
            match self.reads().await {
                Ok(()) => return Ok(()),
                Err(status) if tokio::time::Instant::now() < deadline => {
                    assert_halt(&status)?;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(status) => return Err(status.into()),
            }
        }
    }

    async fn chain_events(&mut self) -> Result<Streaming<chain::ChainEventEnvelope>, Status> {
        self.clients
            .chain
            .chain_events(chain::ChainEventsRequest {
                start: Some(live_tail()),
                family: chain::ChainEventStreamFamily::Visible as i32,
            })
            .await
            .map(tonic::Response::into_inner)
    }

    async fn mempool_events(&mut self) -> Result<Streaming<chain::MempoolEventEnvelope>, Status> {
        self.clients
            .chain
            .mempool_events(chain::MempoolEventsRequest {
                start: Some(live_tail()),
            })
            .await
            .map(tonic::Response::into_inner)
    }

    /// Follows the visible chain from the height above the tip, so the
    /// stream has no block to apply.
    async fn follow_blocks_above_tip(
        &mut self,
    ) -> Result<Streaming<chain::FollowBlocksStep>, Status> {
        self.clients
            .chain
            .follow_blocks(chain::FollowBlocksRequest {
                start: Some(chain::follow_blocks_request::Start::FromHeight(TIP + 1)),
                family: chain::ChainEventStreamFamily::Visible as i32,
            })
            .await
            .map(tonic::Response::into_inner)
    }

    /// Stops the listener, so it releases its reader before the harness
    /// that opened it drops.
    async fn shut_down(self) -> eyre::Result<()> {
        self.shutdown.request();
        drop(self.clients);
        self.supervised.await??;
        Ok(())
    }
}

fn live_tail() -> chain::EventStreamStart {
    chain::EventStreamStart {
        position: Some(chain::event_stream_start::Position::LiveTail(
            chain::LiveTail {},
        )),
    }
}

/// Returns the status an open stream ends with, which must follow no message.
async fn stream_end<Message: std::fmt::Debug>(
    stream: &mut Streaming<Message>,
) -> eyre::Result<Status> {
    let end = tokio::time::timeout(REFRESH_DEADLINE, stream.next())
        .await
        .map_err(|_| eyre!("an open stream kept running after the writer halted"))?
        .ok_or_else(|| eyre!("an open stream ended without a status"))?;
    match end {
        Ok(message) => Err(eyre!("an idle stream sent {message:?}")),
        Err(status) => Ok(status),
    }
}

/// Checks that `status` is the typed refusal of [`HALT`].
fn assert_halt(status: &Status) -> eyre::Result<()> {
    ensure!(
        status.code() == Code::FailedPrecondition,
        "expected FAILED_PRECONDITION, got {status:?}"
    );
    let details = status.get_error_details();
    let error_info = details
        .error_info()
        .ok_or_else(|| eyre!("the halt refusal carries no ErrorInfo: {status:?}"))?;
    ensure!(
        error_info.reason == ErrorReason::ReorgWindowExceeded.as_str_name()
            && error_info
                .metadata
                .get("readiness_cause")
                .map(String::as_str)
                == Some("reorg_window_exceeded"),
        "expected REORG_WINDOW_EXCEEDED, got {status:?}"
    );
    let counts = decode_reorg_window_exceeded_metadata(&error_info.metadata);
    ensure!(
        counts.replacement_depth_blocks == Some(1_001)
            && counts.reorg_window_blocks == Some(1_000)
            && counts.covered_depth_blocks == Some(1_000),
        "the refusal must carry the recorded depths, got {status:?}"
    );
    Ok(())
}
