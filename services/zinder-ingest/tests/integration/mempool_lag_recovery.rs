//! A lagged Zebra stream must recover membership before ingest resumes reads.

use std::{collections::HashMap, error::Error, pin::Pin, sync::Arc, time::Duration};

use futures_util::{Stream, stream};
use metrics_exporter_prometheus::PrometheusBuilder;
use serde_json::json;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Server};
use zinder_core::{BlockId, Network, wire::encode_rpc_transaction_id_hex};
use zinder_ingest::{
    CanonicalIngestControlGrpcAdapter, LiveMempoolOwner, canonical_control_channel,
    follow_canonical_tip_with_control, mempool_ready_channel, run_live_mempool_owner,
};
use zinder_proto::{
    external::zebra_indexer_rpc::{
        BlockAndHash, BlockHashAndHeight, BlockRequest, Empty, MempoolChangeMessage,
        NonFinalizedStateChangeRequest,
        indexer_server::{Indexer, IndexerServer},
    },
    v1::{chain::MempoolSnapshotRequest, ingest::ingest_control_server::IngestControl},
};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_source::{
    NodeAuth, ZebraIndexerMempoolSource, ZebraIndexerSourceTarget, ZebraJsonRpcSource,
};
use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

use super::{
    canonical_follow::{follower_fixture_at_its_node_tip, follower_with_default_request_timeout},
    mempool_snapshot_paging::synthetic_source_entry,
};

type TestResult<T> = Result<T, Box<dyn Error>>;

struct LaggingIndexer {
    lag: broadcast::Sender<()>,
}

#[tonic::async_trait]
impl Indexer for LaggingIndexer {
    type ChainTipChangeStream = stream::Pending<Result<BlockHashAndHeight, Status>>;
    type NonFinalizedStateChangeStream = stream::Pending<Result<BlockAndHash, Status>>;
    type MempoolChangeStream =
        Pin<Box<dyn Stream<Item = Result<MempoolChangeMessage, Status>> + Send>>;

    async fn chain_tip_change(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ChainTipChangeStream>, Status> {
        Ok(Response::new(stream::pending()))
    }

    async fn mempool_change(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::MempoolChangeStream>, Status> {
        let mut lag = self.lag.subscribe();
        Ok(Response::new(Box::pin(stream::once(async move {
            let _ = lag.recv().await;
            Err(Status::aborted("subscriber fell behind"))
        }))))
    }

    async fn non_finalized_state_change(
        &self,
        _: Request<NonFinalizedStateChangeRequest>,
    ) -> Result<Response<Self::NonFinalizedStateChangeStream>, Status> {
        Err(Status::unimplemented("mempool fixture"))
    }

    async fn get_block(&self, _: Request<BlockRequest>) -> Result<Response<BlockAndHash>, Status> {
        Err(Status::unimplemented("mempool fixture"))
    }
}

fn snapshots(
    tip: BlockId,
    pause: mpsc::Sender<std::sync::mpsc::Sender<()>>,
) -> TestResult<(JsonRpcTestServer, [String; 3])> {
    let entries = [
        synthetic_source_entry(1, 4, 4)?,
        synthetic_source_entry(2, 4, 4)?,
        synthetic_source_entry(3, 4, 4)?,
    ];
    let ids = entries
        .each_ref()
        .map(|entry| encode_rpc_transaction_id_hex(entry.transaction_id));
    let transactions: HashMap<_, _> = ids
        .clone()
        .into_iter()
        .zip(entries.map(|entry| hex::encode(entry.raw_transaction_bytes.as_slice())))
        .collect();
    let added = ids[2].clone();
    let server = JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply_with(move |_| {
            RpcReply::result(json!({"height": tip.height.value(), "hash": tip.hash.as_bytes()}))
        }),
        method("getrawmempool").reply(RpcReply::result(json!([ids[0], ids[1]]))),
        method("getrawmempool").reply(RpcReply::result(json!([ids[1], ids[2]]))),
        method("getrawtransaction").reply_with(move |params| {
            let Some(id) = params[0].as_str() else {
                return RpcReply::error("missing transaction ID");
            };
            let Some(raw) = transactions.get(id) else {
                return RpcReply::error("unknown transaction");
            };
            if id == added {
                // This JSON-RPC handler runs on the fixture's connection thread.
                let (resume, permit) = std::sync::mpsc::channel();
                if pause.try_send(resume).is_err()
                    || permit.recv_timeout(Duration::from_secs(5)).is_err()
                {
                    return RpcReply::Close;
                }
            }
            RpcReply::result(json!(raw))
        }),
    ])?;
    Ok((server, ids))
}

async fn membership(ingest: &CanonicalIngestControlGrpcAdapter) -> TestResult<Vec<String>> {
    let page = ingest
        .mempool_snapshot(Request::new(MempoolSnapshotRequest::default()))
        .await?
        .into_inner();
    assert_eq!(page.next_cursor, [] as [u8; 0]);
    let mut ids: Vec<_> = page
        .entries
        .into_iter()
        .map(|entry| entry.transaction_id)
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

#[tokio::test]
async fn aborted_stream_replaces_missed_removals_before_reads_resume() -> TestResult<()> {
    let (node, activations, store, _temporary) = follower_fixture_at_its_node_tip().await?;
    let tip = store.event_fence().visible_tip();
    let (pause, mut paused) = mpsc::channel(1);
    let (json_rpc, [removed, retained, added]) = snapshots(tip, pause)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let target = ZebraIndexerSourceTarget::new(format!("http://{}", listener.local_addr()?));
    let lag = broadcast::Sender::new(1);
    let serve = Server::builder()
        .add_service(IndexerServer::new(LaggingIndexer { lag: lag.clone() }))
        .serve_with_incoming(TcpListenerStream::new(listener));
    let network = Network::ZcashRegtest;
    let hydration = ZebraJsonRpcSource::new(
        network,
        json_rpc.url(),
        NodeAuth::None,
        Duration::from_secs(6),
    )?;
    let source = ZebraIndexerMempoolSource::new(target, hydration);
    let (canonical, commands) = canonical_control_channel();
    let (signal, gate) = mempool_ready_channel();
    let owner = LiveMempoolOwner::default();
    let cancel = CancellationToken::new();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let follower = follower_with_default_request_timeout(&node, &activations, &readiness, &cancel);
    let follow = Box::pin(follow_canonical_tip_with_control(store, follower, commands));
    let ingest = CanonicalIngestControlGrpcAdapter::new(
        network,
        canonical.clone(),
        owner.clone(),
        Arc::new(node.clone()),
        readiness.clone(),
    );
    let hydrate =
        run_live_mempool_owner(Arc::new(source), canonical, owner, signal, cancel.clone());
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let requests = async {
        let mut initial = [removed, retained.clone()];
        initial.sort_unstable();
        assert_eq!(membership(&ingest).await?, initial);
        assert!(gate.admits_canonical_tip(tip));

        assert_eq!(lag.send(())?, 1);
        let resume = paused
            .recv()
            .await
            .ok_or("replacement snapshot did not start")?;
        assert_eq!(gate.certified_source_tip(), None);
        let read = membership(&ingest);
        tokio::pin!(read);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut read)
                .await
                .is_err()
        );
        resume.send(())?;
        let mut replacement = [retained, added];
        replacement.sort_unstable();
        assert_eq!(read.await?, replacement);
        assert!(gate.admits_canonical_tip(tip));
        assert_eq!(json_rpc.requests_for("getrawmempool")?.len(), 2);
        let rendered = recorder.handle().render();
        for expected in [
            "zinder_mempool_stream_terminations_total{status=\"aborted\"} 1",
            "zinder_mempool_recovery_duration_seconds_count 1",
        ] {
            assert!(rendered.lines().any(|line| line == expected), "{rendered}");
        }
        Ok(())
    };
    tokio::select! {
        outcome = tokio::time::timeout(Duration::from_secs(15), requests) => outcome?,
        outcome = serve => { outcome?; Err("indexer stopped".into()) }
        outcome = follow => { outcome?; Err("canonical follower stopped".into()) }
        () = hydrate => Err("mempool owner stopped".into()),
    }
}
