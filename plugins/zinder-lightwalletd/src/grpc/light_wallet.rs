//! gRPC routes for canonical and node-backed light-wallet serving.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    convert::Infallible,
    num::NonZeroU32,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
    vec::IntoIter,
};

use futures_util::{
    FutureExt as _,
    future::{BoxFuture, WeakShared},
    stream::try_unfold,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use tokio::{
    sync::{Semaphore, mpsc},
    time::{Instant, timeout_at},
};
use tokio_stream::{self as stream, Stream, StreamExt as _};
use tonic::{Request, Response, Status, body::Body, server::NamedService, service::LayerExt as _};
use tower::{Service, util::MapResponseLayer};
use tracing::Instrument as _;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, ChainEpoch, RawTransactionBytes, SubtreeRootRange,
    TransactionBroadcastOutcome, TransactionId, TransactionLocation, TransparentOutPoint,
    wire::decode_internal_transaction_id,
};
use zinder_proto::{
    compat::lightwalletd, status_for_reason, v1::ops::ErrorReason,
    wire::lightwalletd_address_utxo_message,
};
use zinder_query::{
    ArtifactKey, CanonicalReader, FORWARDED_HISTORY_DEADLINE, ForwardedReadKind,
    ForwardedReadLimit, ForwardedReadRefused, ForwardedResponseKind, ForwardedResponsePermit,
    ForwardedTransactionError, LightWalletNodeQuery, MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES,
    MinedTransactionDigest, QueryError, ServedCanonicalReader, ServedNetworkUpgrades,
    StorageReadError, SubtreeRoots, VerifiedNodeTarget, parse_transparent_lookup,
    read_on_blocking_thread, run_abandonable_on_blocking_thread, status_from_query_error,
};
use zinder_runtime::RetryPushback;
use zinder_source::{
    PostQuantumSupportAnswer, SourceError, SourceTransparentUnspentOutput,
    SourceTransparentUtxoPage, TransactionBroadcaster as _, TransparentAddressLookup,
    TransparentAddressLookupBuilder, TransparentAddressRowLimit, ZebraJsonRpcSource,
    parse_transparent_receiver,
};
use zinder_store::{ArtifactFamily, BlockHashLookup};

use super::{
    AddressUtxoResponseBudget, AdmittedUtxoRequest, CanonicalTransactionMiss,
    CanonicalTransactionRead, CompatBackend, GrpcStream, LightwalletdGrpcAdapter,
    SettledTransactionCache, SubtreeRootReads, address_utxo_height_limit_exceeded,
    lightwalletd_tree_state_from_hex, long_address_list_slot, parse_compat_receivable_address,
    post_quantum_history_bounds, reject_future_tree_state_height, reject_genesis_tree_state,
    require_post_quantum_support, script_history_bounds, standard_fee_response, streamed_addresses,
    tree_state_block_lookup_status, tree_state_status, u32_to_usize, wire_decode_error_to_status,
};
use crate::CanonicalReaderSlot;
use crate::block_methods::RequestedBlock;
use crate::recapture::{RecaptureOutcome, captured_read_status};
use crate::tip_wait::{TipWait, TipWaitProgress};

/// The canonical reader and node-backed methods for light-wallet serving.
#[derive(Clone)]
pub struct NodeBackedLightWallet {
    slot: CanonicalReaderSlot,
    query: LightWalletNodeQuery,
    reads: ForwardedReadLimit,
    fees: FeeReads,
    /// The node the post-quantum support probe asks.
    node: ZebraJsonRpcSource,
    /// Whether the node answered the last conclusive support probe with a
    /// balance. False until one does.
    node_serves_post_quantum: Arc<AtomicBool>,
}

/// How often light-wallet serving asks its node whether it answers
/// post-quantum address lookups. lightwalletd v0.7.0 uses the same interval.
pub(crate) const POST_QUANTUM_SUPPORT_PROBE_INTERVAL: Duration = Duration::from_mins(1);

type FeeRead = BoxFuture<'static, Result<lightwalletd::StandardFee, Status>>;

#[derive(Clone, Default)]
struct FeeReads(Arc<parking_lot::Mutex<HashMap<BlockId, WeakShared<FeeRead>>>>);

impl FeeReads {
    async fn get(
        &self,
        tip: BlockId,
        node: &ZebraJsonRpcSource,
    ) -> Result<lightwalletd::StandardFee, Status> {
        let flight = {
            let mut running = self.0.lock();
            running
                .get(&tip)
                .and_then(WeakShared::upgrade)
                .unwrap_or_else(|| {
                    running.retain(|_, flight| flight.upgrade().is_some());
                    let registry = self.clone();
                    let node = node.clone();
                    let flight = async move {
                        let response = standard_fee_response(
                            node.standard_fee().await.map_err(QueryError::Node),
                        )
                        .map(Response::into_inner);
                        // An arrival after this node reply must start a fresh read.
                        registry.0.lock().remove(&tip);
                        response
                    }
                    .boxed()
                    .shared();
                    if let Some(weak) = flight.downgrade() {
                        running.insert(tip, weak);
                    }
                    flight
                })
        };
        flight.await
    }
}

impl LightwalletdGrpcAdapter<NodeBackedLightWallet> {
    /// Serves local block data, retained transactions, and node-backed wallet
    /// lookups without a projector.
    ///
    /// Reads forwarded to `node` wait for slots of `reads` and share its
    /// verified transaction byte cache.
    #[must_use]
    pub fn for_light_wallet(
        slot: CanonicalReaderSlot,
        node: ZebraJsonRpcSource,
        replay_wait: Duration,
        replay_waiters_per_slot: NonZeroU32,
        reads: ForwardedReadLimit,
    ) -> Self {
        let readers = slot.clone();
        let current_check = slot.clone();
        let query = LightWalletNodeQuery::new(
            move || readers.capture(),
            node.clone(),
            replay_wait,
            replay_waiters_per_slot,
        )
        .with_current_reader_check(move |reader| current_check.is_current(reader));
        let settled_transactions = SettledTransactionCache::new(
            usize::try_from(reads.config().transaction_cache_bytes()).unwrap_or(usize::MAX),
        );
        let mut adapter = Self::new(NodeBackedLightWallet {
            slot,
            query,
            reads,
            fees: FeeReads::default(),
            node,
            node_serves_post_quantum: Arc::default(),
        });
        adapter.settled_transactions = settled_transactions;
        adapter
    }

    /// Asks the node at once, and then every `interval`, whether it answers
    /// post-quantum address lookups, and keeps `pqTransparentSupport` and the
    /// forwarding of those lookups at its last answer.
    ///
    /// The interval runs from the start of one probe to the start of the next.
    /// Probes never overlap: one that outlasts the interval is followed at
    /// once by the next.
    ///
    /// Only a balance turns support on, and any JSON-RPC error turns it off.
    /// A probe the node did not answer keeps the last answer. Without this
    /// task, the adapter never forwards a post-quantum lookup.
    #[must_use]
    pub fn spawn_post_quantum_support_probe(
        &self,
        interval: Duration,
        cancel: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let node = self.query_api.node.clone();
        let observer =
            PostQuantumSupportObserver::new(Arc::clone(&self.query_api.node_serves_post_quantum));
        tokio::spawn(async move {
            let probes = repeat_from_start(interval, || async {
                observer.observe(node.probe_post_quantum_address_support().await);
            });
            tokio::select! {
                () = cancel.cancelled() => {}
                () = probes => {}
            }
        })
    }

    /// Wraps this adapter in a tonic service with request field bounds and
    /// body-owned admission for unary unspent-output replies.
    #[must_use]
    pub fn into_server(
        self,
    ) -> impl Service<
        http::Request<Body>,
        Response = http::Response<Body>,
        Error = Infallible,
        Future: Send + 'static,
    > + NamedService
    + Clone
    + Send
    + Sync
    + 'static {
        MapResponseLayer::new(reserve_utxo_response_body)
            .named_layer(self.into_field_guarded_server())
    }

    /// Observes the node against the same canonical tip and schedule used for forwarding.
    #[must_use]
    pub fn spawn_node_readiness_probe(
        &self,
        readiness: zinder_query::WalletServingReadiness,
        interval: Duration,
        cancel: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        self.query_api
            .query
            .clone()
            .spawn_node_readiness_probe(readiness, interval, cancel)
    }

    pub(crate) fn spawn_node_probe_with_tip_witness(
        &self,
        readiness: zinder_query::WalletServingReadiness,
        interval: Duration,
        cancel: tokio_util::sync::CancellationToken,
        witness: crate::NodeTipWitness,
    ) -> tokio::task::JoinHandle<()> {
        self.query_api
            .query
            .clone()
            .spawn_node_readiness_probe_with_tip(readiness, interval, cancel, move |reading| {
                witness.observe(crate::node_tip_witness::node_tip_from_direct_reading(
                    reading,
                ));
            })
    }

    async fn light_wallet_transaction(
        &self,
        request: Request<lightwalletd::TxFilter>,
    ) -> Result<lightwalletd::RawTransaction, Status> {
        let deadline = super::UnaryResponseDeadline::work_deadline(&request);
        let filter = request.into_inner();
        if filter.hash.is_empty() {
            return Err(Status::invalid_argument("GetTransaction: specify a txid"));
        }
        let id = decode_internal_transaction_id(&filter.hash)
            .map_err(|e| wire_decode_error_to_status(&e))?;
        let canonical = self
            .recapture_once("get_transaction", Some(deadline), || {
                self.light_wallet_canonical_transaction(id, deadline)
            })
            .await?;
        let miss = match canonical {
            Some(CanonicalTransactionRead::Found(transaction)) => return Ok(transaction),
            Some(CanonicalTransactionRead::Missing(miss)) => miss,
            None => return Err(super::canonical_transaction_timeout()),
        };
        // A transaction the store does not hold may be in the mempool or in
        // a block above the held one, so no answer is current.
        self.block_methods
            .admit_chain_tip_answer("GetTransaction")?;
        self.pending_transaction(id, miss, deadline, |writer_epoch| {
            self.recover_transaction(&self.query_api.slot, writer_epoch, deadline, |deadline| {
                self.light_wallet_canonical_transaction(id, deadline)
            })
        })
        .await
    }

    async fn light_wallet_canonical_transaction(
        &self,
        id: TransactionId,
        deadline: Instant,
    ) -> Result<Option<CanonicalTransactionRead>, Status> {
        let reader = self.query_api.slot.capture();
        if !reader.raw_blob_retention().retains_transaction_blobs() {
            return self.forwarded_transaction(reader, id, deadline).await;
        }
        let epoch = reader.chain_epoch();
        let history_bounds = reader.history_bounds();
        if let Some((location, bytes)) = self.settled_transactions.get(id, &epoch, history_bounds) {
            return Ok(Some(CanonicalTransactionRead::Found(
                lightwalletd::RawTransaction {
                    height: u64::from(location.block_height.value()),
                    data: bytes.to_vec(),
                },
            )));
        }
        let Ok(lookup) = timeout_at(deadline, reader.mined_transaction(id)).await else {
            return Ok(None);
        };
        let miss = match lookup {
            Ok(Some(mined)) => {
                let blob = mined.transaction_blob.ok_or_else(|| {
                    status_from_query_error(&QueryError::ArtifactUnavailable {
                        family: ArtifactFamily::TransactionBlob,
                        key: ArtifactKey::TransactionId(id),
                    })
                })?;
                if mined.location.block_height <= epoch.settled_tip_height {
                    self.settled_transactions.insert(
                        id,
                        mined.location,
                        Arc::from(blob.raw_transaction_bytes.as_slice()),
                        (&epoch, history_bounds),
                    );
                }
                return Ok(Some(CanonicalTransactionRead::Found(
                    lightwalletd::RawTransaction {
                        height: u64::from(mined.location.block_height.value()),
                        data: blob.raw_transaction_bytes,
                    },
                )));
            }
            Ok(None) => CanonicalTransactionMiss::NotInChain {
                at_epoch_id: epoch.id,
            },
            Err(error @ StorageReadError::CanonicalHistoryUnavailable { .. }) => {
                CanonicalTransactionMiss::BelowHistoryFloor(storage_status(error))
            }
            Err(error) => return Err(storage_status(error)),
        };
        Ok(Some(CanonicalTransactionRead::Missing(miss)))
    }

    /// Resolves the canonical location before starting any bounded node read.
    async fn forwarded_transaction(
        &self,
        reader: Arc<ServedCanonicalReader>,
        id: TransactionId,
        deadline: Instant,
    ) -> Result<Option<CanonicalTransactionRead>, Status> {
        let view = served_view(&reader)?;
        let epoch = reader.chain_epoch();
        let history_bounds = reader.history_bounds();
        if let Some((location, bytes)) = self.settled_transactions.get(id, &epoch, history_bounds) {
            metrics::counter!(
                "zinder_forwarded_transaction_cache_lookups_total",
                "outcome" => "hit"
            )
            .increment(1);
            return Ok(Some(CanonicalTransactionRead::Found(
                lightwalletd::RawTransaction {
                    data: bytes.to_vec(),
                    height: u64::from(location.block_height.value()),
                },
            )));
        }
        let span = tracing::Span::current();
        let evidence_outcome = if reader.is_postgres() {
            timeout_at(deadline, forwarded_transaction_evidence(&reader, id))
                .await
                .map(Ok)
        } else {
            let evidence = tokio::task::spawn_blocking(move || {
                span.in_scope(|| {
                    read_on_blocking_thread(forwarded_transaction_evidence(&reader, id))
                })
            });
            timeout_at(deadline, evidence).await
        };
        let Ok(evidence) = evidence_outcome else {
            return Ok(None);
        };
        let evidence = evidence.map_err(|error| {
            Status::unavailable(format!("transaction evidence read failed: {error}"))
        })??;
        let reads = &self.query_api.reads;
        let resolved = match evidence {
            ForwardedTransactionEvidence::Mined(mined) => {
                let block_height = mined.location.block_height;
                let height = u64::from(block_height.value());
                let bytes = timeout_at(deadline, async {
                    if let Some(bytes) = reads.cached_transaction(&mined) {
                        return Ok(bytes);
                    }
                    let node = self.query_api.schedule_node(&view).await?;
                    reads
                        .mined_transaction_bytes(
                            node,
                            mined,
                            ForwardedReadKind::Transaction,
                            reads.deadline().min(deadline),
                        )
                        .await
                        .map_err(forwarded_transaction_status)
                })
                .await
                .map_err(|_| {
                    super::forwarded_read_status(&QueryError::TransactionBodyReadTimedOut)
                })??;
                self.settled_transactions.insert(
                    id,
                    mined.location,
                    Arc::clone(&bytes),
                    (&epoch, history_bounds),
                );
                CanonicalTransactionRead::Found(lightwalletd::RawTransaction {
                    data: bytes.to_vec(),
                    height,
                })
            }
            ForwardedTransactionEvidence::Missing(miss) => CanonicalTransactionRead::Missing(miss),
        };
        Ok(Some(resolved))
    }
}

enum ForwardedTransactionEvidence {
    Mined(MinedTransactionDigest),
    Missing(CanonicalTransactionMiss),
}

async fn forwarded_transaction_evidence(
    reader: &ServedCanonicalReader,
    id: TransactionId,
) -> Result<ForwardedTransactionEvidence, Status> {
    let miss = match reader.mined_transaction_location(id).await {
        Ok(Some(location)) => {
            let digest = MinedTransactionDigest::from_location(location)
                .map_err(|error| status_from_query_error(&error))?;
            return Ok(ForwardedTransactionEvidence::Mined(digest));
        }
        Ok(None) => CanonicalTransactionMiss::NotInChain {
            at_epoch_id: reader.chain_epoch().id,
        },
        Err(error @ StorageReadError::CanonicalHistoryUnavailable { .. }) => {
            CanonicalTransactionMiss::BelowHistoryFloor(storage_status(error))
        }
        Err(error) => return Err(storage_status(error)),
    };
    Ok(ForwardedTransactionEvidence::Missing(miss))
}

impl NodeBackedLightWallet {
    /// Whether a post-quantum lookup may reach the node: the served schedule
    /// includes NU8, the node answered the last probe, and the store is not
    /// PostgreSQL, which answers these lookups only from its own projection.
    fn forwards_post_quantum_addresses(&self) -> bool {
        self.forwards_post_quantum_addresses_at(&self.slot.capture())
    }

    /// [`Self::forwards_post_quantum_addresses`] for the schedule and store of
    /// `reader`.
    fn forwards_post_quantum_addresses_at(&self, reader: &ServedCanonicalReader) -> bool {
        self.node_serves_post_quantum.load(Ordering::Relaxed)
            && !reader.is_postgres()
            && reader.network_upgrade_schedule().is_some_and(|schedule| {
                crate::block_methods::schedules_post_quantum_transparent(schedule.activations())
            })
    }

    /// The served view `lookup` is forwarded against. A post-quantum lookup
    /// is admitted by the schedule of the same reader, so a refresh cannot
    /// separate the two.
    fn lookup_view(
        &self,
        reader: &ServedCanonicalReader,
        lookup: &TransparentAddressLookup,
    ) -> Result<ServedView, Status> {
        if lookup.names_post_quantum_key() {
            require_post_quantum_support(self.forwards_post_quantum_addresses_at(reader))?;
        }
        served_view(reader)
    }

    /// Verifies the node's schedule and that it holds the served tip.
    async fn node(&self, view: &ServedView) -> Result<&ZebraJsonRpcSource, Status> {
        self.query
            .verified_node(&view.target)
            .await
            .map_err(|error| status_from_query_error(&QueryError::Node(error)))
    }

    /// Verifies only the node's schedule, for a read whose reply binds
    /// itself to the served tip.
    async fn schedule_node(&self, view: &ServedView) -> Result<&ZebraJsonRpcSource, Status> {
        self.query
            .schedule_verified_node(&view.target)
            .await
            .map_err(|error| status_from_query_error(&QueryError::Node(error)))
    }

    async fn balance(
        &self,
        mut addresses: impl Stream<Item = Result<String, Status>> + Unpin,
        wait: ForwardedWait<'_>,
    ) -> Result<lightwalletd::Balance, Status> {
        let network = self.slot.capture().network();
        let mut distinct = HashMap::new();
        while let Some(address) = addresses.next().await {
            let receiver = parse_transparent_lookup(&address?, network)
                .map_err(|error| status_from_query_error(&error))?;
            distinct.insert(receiver.lock_hash(), receiver);
            if distinct.len() > u32_to_usize(MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES) {
                return Err(status_from_query_error(
                    &QueryError::TransparentBalanceAddressCountExceeded {
                        requested: distinct.len(),
                        maximum: MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES,
                    },
                ));
            }
        }
        if distinct.is_empty() {
            return Err(Status::invalid_argument(super::EMPTY_BALANCE_ADDRESSES));
        }
        let lookup = &TransparentAddressLookup::new(network, distinct.into_values())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        // The node's balance RPC does not report the tip it answered at, so
        // the balance is summed from outputs the node attests at the served tip.
        let unspent = self
            .run_with_tip_wait(wait, None, |deadline| async move {
                let view = self
                    .lookup_view(&self.slot.capture(), lookup)
                    .map_err(UtxoAttemptError::Status)?;
                let reads = NodeReads {
                    node: self
                        .schedule_node(&view)
                        .await
                        .map_err(UtxoAttemptError::Status)?,
                    lookup,
                    limit: &self.reads,
                    response_permit: None,
                    deadline,
                };
                served_utxo_page(&reads, BlockHeight::new(0), None, view.tip).await
            })
            .await?;
        let exceeds = || Status::out_of_range("transparent address balance exceeds i64");
        let balance_zat = unspent
            .outputs
            .iter()
            .try_fold(0_u64, |sum, output| sum.checked_add(output.value_zat))
            .ok_or_else(exceeds)?;
        Ok(lightwalletd::Balance {
            value_zat: i64::try_from(balance_zat).map_err(|_| exceeds())?,
        })
    }

    async fn utxos(
        &self,
        admitted: AdmittedUtxoRequest,
        response_limit: NonZeroU32,
        wait: ForwardedWait<'_>,
    ) -> Result<
        Option<(
            Vec<lightwalletd::GetAddressUtxosReply>,
            Arc<ForwardedResponsePermit>,
        )>,
        Status,
    > {
        let AdmittedUtxoRequest {
            request,
            mut decoding,
            list_slots,
        } = admitted;
        if request.addresses.is_empty() {
            return Ok(None);
        }
        let network = self.slot.capture().network();
        let mut lookup = TransparentAddressLookupBuilder::new(network);
        let mut post_quantum = false;
        for text in request.addresses {
            decoding.next_address().await;
            let receiver = parse_transparent_receiver(&text, network)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            post_quantum |= receiver.is_post_quantum();
            lookup
                .insert(receiver)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        }
        if post_quantum {
            require_post_quantum_support(self.forwards_post_quantum_addresses())?;
        }
        let lookup = &lookup
            .build()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let height = BlockHeight::new(
            u32::try_from(request.start_height)
                .map_err(|_| Status::invalid_argument("startHeight exceeds u32"))?,
        );
        // The request takes a response slot or a waiting place next, without
        // an await in between, so its lookup is always counted.
        drop(decoding);
        // The response slot is taken before any node-call slot, so this
        // request never holds a node-call slot while it waits, and it is
        // dropped before TipWait waits on a mismatch.
        let long_list = Some((&list_slots, lookup.address_count()));
        let (rows, response_permit) = self
            .run_with_tip_wait(wait, long_list, |deadline| async move {
                let response_permit = self
                    .reads
                    .admit_response(ForwardedResponseKind::UtxoResponse, deadline)
                    .await
                    .map(Arc::new)
                    .map_err(forwarded_read_refused)
                    .map_err(UtxoAttemptError::Status)?;
                let view = self
                    .lookup_view(&self.slot.capture(), lookup)
                    .map_err(UtxoAttemptError::Status)?;
                let reads = NodeReads {
                    node: self
                        .schedule_node(&view)
                        .await
                        .map_err(UtxoAttemptError::Status)?,
                    lookup,
                    limit: &self.reads,
                    response_permit: Some(&response_permit),
                    deadline,
                };
                let max_entries = request.max_entries.min(response_limit.get());
                let rows = height_complete_utxos(&reads, height, max_entries, view.tip).await?;
                Ok((rows, response_permit))
            })
            .await?;
        let replies =
            build_utxo_replies(&response_permit, rows, request.max_entries, response_limit).await?;
        if replies.is_empty() {
            return Ok(None);
        }
        Ok(Some((replies, response_permit)))
    }

    /// Runs `attempt`, and once more when the node answered at another tip
    /// than the one served. A node ahead of the served tip is given a bounded
    /// wait for that tip. Any other mismatch is repeated only when the served
    /// tip has already changed, and is refused at once otherwise.
    ///
    /// `attempt` keeps the request's lookup through the wait, after the first
    /// run has returned its response slot. A long list therefore takes a list
    /// slot for the wait, or is refused at once. Taking it never waits, so
    /// waiting requests cannot block each other.
    async fn run_with_tip_wait<T, Fut>(
        &self,
        wait: ForwardedWait<'_>,
        long_list: Option<(&Arc<Semaphore>, usize)>,
        attempt: impl Fn(Instant) -> Fut,
    ) -> Result<T, Status>
    where
        Fut: Future<Output = Result<T, UtxoAttemptError>> + Send,
    {
        let configured = self.reads.deadline();
        let deadline = wait
            .request_deadline
            .map_or(configured, |limit| configured.min(limit));
        let (served_tip, answered_tip) = match attempt(deadline).await {
            Ok(answer) => return Ok(answer),
            Err(UtxoAttemptError::TipMismatch {
                served_tip,
                answered_tip,
            }) => (served_tip, answered_tip),
            Err(error) => return Err(error.into_status()),
        };
        let mut list_slot = None;
        let is_replaced = if answered_tip.height > served_tip.height {
            list_slot = long_list
                .map(|(slots, address_count)| long_address_list_slot(slots, address_count))
                .transpose()?
                .flatten();
            wait.tip_wait
                .await_height_until(&self.slot, wait.method, answered_tip.height, Some(deadline))
                .await?
                == TipWaitProgress::Reached
        } else {
            let epoch = self.slot.capture().chain_epoch();
            served_tip != BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash)
        };
        if !is_replaced {
            RecaptureOutcome::NotPublished.record(wait.method);
            return Err(served_tip_mismatch(TIP_MISMATCH_MESSAGE));
        }
        // The second run takes a response slot or a waiting place without an
        // await in between.
        drop(list_slot);
        let repeated = attempt(deadline).await;
        RecaptureOutcome::of(&repeated).record(wait.method);
        repeated.map_err(UtxoAttemptError::into_status)
    }

    /// Forwards a history lookup admitted and bound by `reader`.
    async fn history(
        &self,
        reader: Arc<ServedCanonicalReader>,
        filter: lightwalletd::TransparentAddressBlockFilter,
        settled_transactions: SettledTransactionCache,
    ) -> Result<GrpcStream<lightwalletd::RawTransaction>, Status> {
        let epoch = reader.chain_epoch();
        let receiver = parse_compat_receivable_address(&filter.address, epoch.network)?;
        let (range, pq_end) = if receiver.is_post_quantum() {
            require_post_quantum_support(self.forwards_post_quantum_addresses_at(&reader))?;
            let (start, end) = post_quantum_history_bounds(&filter, epoch.visible_tip_height)?;
            let end_block = if end == epoch.visible_tip_height {
                BlockId::new(end, epoch.visible_tip_hash)
            } else {
                let hash = read_block_hash_at_height(&reader, end).await?;
                BlockId::new(end, hash)
            };
            (
                start.map(|start_height| (start_height, end)),
                Some(end_block),
            )
        } else {
            let range = script_history_bounds(&filter, &receiver, epoch.visible_tip_height)?;
            (Some(range), None)
        };
        let lookup = TransparentAddressLookup::new(epoch.network, [receiver])
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let view = served_view(&reader)?;
        drop(reader);
        let deadline = Instant::now() + FORWARDED_HISTORY_DEADLINE;
        let Some(range) = range else {
            let end = pq_end.ok_or_else(|| Status::internal("missing post-quantum end block"))?;
            let slot = self.slot.clone();
            let query = self.query.clone();
            let reads = self.reads.clone();
            return Ok(Box::pin(
                futures_util::stream::once(async move {
                    verify_pq_end(&slot, &query, &reads, end, deadline)
                        .await
                        .map(|()| None)
                })
                .filter_map(Result::transpose),
            ));
        };
        let permit = self
            .reads
            .admit_response(
                ForwardedResponseKind::HistoryStream,
                self.reads.deadline().min(deadline),
            )
            .await
            .map_err(forwarded_read_refused)?;
        let history = timeout_at(deadline, async {
            // Every page is bracketed by its own tip checks, so the stream
            // starts without a separate served-tip check.
            let node = self.schedule_node(&view).await?;
            let mut history = NodeAddressHistory {
                node: node.clone(),
                query: self.query.clone(),
                reads: self.reads.clone(),
                slot: self.slot.clone(),
                settled_transactions,
                lookup,
                pending: vec![range],
                served: view.tip,
                pq_end,
                page: IntoIter::default(),
                locations: IntoIter::default(),
                prefetch: HistoryPrefetch::default(),
                page_range: range,
                last_position: None,
                deadline,
            };
            history.read_page().await?;
            Ok::<_, Status>(history)
        })
        .await
        .map_err(|_| history_deadline_exceeded())??;
        if history.page.as_slice().is_empty()
            && history.pending.is_empty()
            && history.pq_end.is_none()
        {
            return Ok(Box::pin(stream::empty()));
        }
        Ok(history.into_stream(permit))
    }
}

/// Runs `task` at once and then every `interval`, measured from start to
/// start. Runs never overlap: one that outlasts the interval is followed at
/// once by the next.
async fn repeat_from_start<Fut: Future<Output = ()>>(
    interval: Duration,
    mut task: impl FnMut() -> Fut,
) {
    loop {
        let next_start = Instant::now() + interval;
        task().await;
        tokio::time::sleep_until(next_start).await;
    }
}

/// Support probes of the node, by outcome.
const SUPPORT_PROBES_COUNTER: &str = "zinder_lightwalletd_post_quantum_support_probes_total";

/// The `outcome` of a support probe the node did not answer.
const UNANSWERED_PROBE: &str = "unanswered";

/// Applies support probe outcomes to the flag the lookups read, and reports
/// them apart from the node request metrics, which count a refusal as `ok`.
struct PostQuantumSupportObserver {
    support: Arc<AtomicBool>,
    /// Outcome and error code of the last answer, logged when they change.
    last_answer: parking_lot::Mutex<Option<(&'static str, Option<i64>)>>,
}

impl PostQuantumSupportObserver {
    /// Registers the probe counter at zero for every outcome.
    fn new(support: Arc<AtomicBool>) -> Self {
        metrics::describe_counter!(
            SUPPORT_PROBES_COUNTER,
            metrics::Unit::Count,
            "Post-quantum support probes of the node, by outcome: `balance` turns support on, \
             `refused` and `unexpected_reply` turn it off, and `unanswered` keeps it."
        );
        for outcome in ["balance", "refused", "unexpected_reply", UNANSWERED_PROBE] {
            metrics::counter!(SUPPORT_PROBES_COUNTER, "outcome" => outcome).increment(0);
        }
        Self {
            support,
            last_answer: parking_lot::Mutex::default(),
        }
    }

    fn observe(&self, probed: Result<PostQuantumSupportAnswer, SourceError>) {
        let answer = match probed {
            Ok(answer) => answer,
            Err(error) => {
                metrics::counter!(SUPPORT_PROBES_COUNTER, "outcome" => UNANSWERED_PROBE)
                    .increment(1);
                tracing::warn!(
                    target: "zinder::compat_lightwalletd",
                    event = "post_quantum_support_probe_failed",
                    supported = self.support.load(Ordering::Relaxed),
                    %error,
                    "the node did not answer the post-quantum support probe; keeping its last answer"
                );
                return;
            }
        };
        let (outcome, code, reason) = match &answer {
            PostQuantumSupportAnswer::Balance => ("balance", None, None),
            PostQuantumSupportAnswer::Refused { code, reason } => {
                ("refused", *code, Some(reason.as_str()))
            }
            PostQuantumSupportAnswer::UnexpectedReply => ("unexpected_reply", None, None),
        };
        let supported = answer == PostQuantumSupportAnswer::Balance;
        self.support.store(supported, Ordering::Relaxed);
        metrics::counter!(SUPPORT_PROBES_COUNTER, "outcome" => outcome).increment(1);
        if self.is_new_answer(outcome, code) {
            tracing::info!(
                target: "zinder::compat_lightwalletd",
                event = "post_quantum_support_answer_changed",
                supported,
                outcome,
                code,
                reason,
                "the node's answer to the post-quantum support probe changed"
            );
        }
    }

    /// Records the answer and returns whether it differs from the last one.
    /// The refusal text is left out, because it may vary between probes.
    fn is_new_answer(&self, outcome: &'static str, code: Option<i64>) -> bool {
        self.last_answer.lock().replace((outcome, code)) != Some((outcome, code))
    }
}

/// The served tip a forwarded request answers for, captured once per request
/// with the node admission target of the same reader.
struct ServedView {
    tip: BlockId,
    target: VerifiedNodeTarget,
}

fn served_view(reader: &ServedCanonicalReader) -> Result<ServedView, Status> {
    served_view_with(reader, VerifiedNodeTarget::of(reader))
}

fn served_view_with(
    reader: &ServedCanonicalReader,
    target: Result<VerifiedNodeTarget, SourceError>,
) -> Result<ServedView, Status> {
    let epoch = reader.chain_epoch();
    Ok(ServedView {
        tip: BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
        target: target.map_err(|error| status_from_query_error(&QueryError::Node(error)))?,
    })
}

/// How a forwarded UTXO or balance lookup bounds its admission and tip waits.
struct ForwardedWait<'a> {
    method: &'static str,
    tip_wait: &'a TipWait,
    request_deadline: Option<Instant>,
}

/// One request's unspent-output lookups, each run under its own node-call
/// slot so no slot is held between calls.
struct NodeReads<'a> {
    node: &'a ZebraJsonRpcSource,
    lookup: &'a TransparentAddressLookup,
    limit: &'a ForwardedReadLimit,
    /// The request's response slot, unless it has none.
    response_permit: Option<&'a Arc<ForwardedResponsePermit>>,
    deadline: Instant,
}

impl NodeReads<'_> {
    async fn run_on_blocking_thread<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, Status> {
        run_holding_permit(self.response_permit, work).await
    }

    /// Reads one `getaddressutxos` page, complete when `limit` is unset.
    ///
    /// HTTP transport runs asynchronously on Tokio workers, and
    /// `ZebraJsonRpcSource` offloads JSON deserialization to the blocking pool
    /// only when the raw reply reaches 64 KiB.
    async fn utxo_page(
        &self,
        height: BlockHeight,
        limit: Option<TransparentAddressRowLimit>,
    ) -> Result<SourceTransparentUtxoPage, Status> {
        let read = async {
            match limit {
                None => {
                    self.node
                        .fetch_transparent_address_utxos(self.lookup, height)
                        .await
                }
                Some(limit) => {
                    self.node
                        .fetch_transparent_address_utxo_page(self.lookup, height, limit)
                        .await
                }
            }
        };
        self.limit
            .node_call(ForwardedReadKind::Utxo, self.deadline, read)
            .await
            .map_err(forwarded_read_refused)?
            .map_err(|error| address_lookup_status(error, self.lookup))
    }
}

/// Runs `work` over the rows of one response on a blocking thread.
///
/// Started work keeps the response slot until it ends, even when the request
/// is cancelled first. Cancelling a request whose work has not started drops
/// the rows and the slot at once.
async fn run_holding_permit<T: Send + 'static>(
    response_permit: Option<&Arc<ForwardedResponsePermit>>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    let response_permit = response_permit.cloned();
    let running = run_abandonable_on_blocking_thread(move || {
        let _response_permit = response_permit;
        work()
    });
    tracing::trace!(
        target: "zinder::compat_lightwalletd",
        "queued unspent-output rows on a blocking thread"
    );
    running
        .await
        .map_err(|error| Status::internal(format!("unspent-output response failed: {error}")))
}

/// Reports a forwarded read refused for want of a slot as `UNAVAILABLE`.
///
/// A full block-range or tree-state rebuild limit returns the same code, so a
/// wallet retries every admission limit the same way. `RESOURCE_EXHAUSTED`
/// stays reserved for deterministic size and row caps.
fn forwarded_read_refused(refused: ForwardedReadRefused) -> Status {
    RetryPushback::Backoff.apply(Status::unavailable(refused.to_string()))
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Other failures follow the shared query status policy."
)]
fn forwarded_query_status(error: QueryError) -> Status {
    match error {
        QueryError::ForwardedReadLimitReached { .. } => {
            RetryPushback::Backoff.apply(Status::unavailable(error.to_string()))
        }
        QueryError::Node(error) => node_status(error),
        error => status_from_query_error(&error),
    }
}

fn forwarded_transaction_status(error: ForwardedTransactionError) -> Status {
    forwarded_query_status(QueryError::from(error))
}

/// Reads one `getaddressutxos` page and keeps it only when the node reports
/// answering at the served tip.
///
/// A complete page is read when `limit` is unset.
async fn served_utxo_page(
    reads: &NodeReads<'_>,
    height: BlockHeight,
    limit: Option<TransparentAddressRowLimit>,
    served: BlockId,
) -> Result<SourceTransparentUtxoPage, UtxoAttemptError> {
    let page = reads
        .utxo_page(height, limit)
        .await
        .map_err(UtxoAttemptError::Status)?;
    if page.tip == served {
        Ok(page)
    } else {
        Err(UtxoAttemptError::TipMismatch {
            served_tip: served,
            answered_tip: page.tip,
        })
    }
}

/// Reads a height-complete prefix in the node's transaction order.
///
/// A second lookup starts at the cutoff height so earlier outputs cannot
/// exhaust its row budget.
async fn height_complete_utxos(
    node: &NodeReads<'_>,
    height: BlockHeight,
    max_entries: u32,
    served: BlockId,
) -> Result<Vec<SourceTransparentUnspentOutput>, UtxoAttemptError> {
    let max_entries = max_entries.min(TransparentAddressRowLimit::MAX.get());
    let Some(requested) = TransparentAddressRowLimit::new(max_entries) else {
        return Ok(served_utxo_page(node, height, None, served).await?.outputs);
    };
    let limit = TransparentAddressRowLimit::new(requested.get() + 1)
        .unwrap_or(TransparentAddressRowLimit::MAX);
    let page = served_utxo_page(node, height, Some(limit), served).await?;
    let mut rows = page.outputs;
    let max_entries = u32_to_usize(requested.get());
    if rows.len() < max_entries {
        return Ok(rows);
    }
    let cutoff = rows[max_entries - 1].block_height;
    let through_cutoff = rows.partition_point(|row| row.block_height <= cutoff);
    let before_cutoff = rows.partition_point(|row| row.block_height < cutoff);
    if before_cutoff > 0 && through_cutoff > max_entries {
        rows.truncate(before_cutoff);
        return Ok(rows);
    }
    if page.complete || through_cutoff < rows.len() {
        rows.truncate(through_cutoff);
        return Ok(rows);
    }
    // Every reread answers at the served tip, so it must agree with every
    // earlier page: it repeats, in order, the longest run of cutoff-height
    // outputs seen so far, and names no output an earlier page placed below
    // the cutoff.
    let mut outputs = node
        .run_on_blocking_thread(move || CutoffOutputs::split(rows, before_cutoff))
        .await
        .map_err(UtxoAttemptError::Status)?;
    let mut tail_limit = limit;
    loop {
        // The RPC has no end height. Later outputs can push a bounded read
        // over the node limit and leave the cutoff block's final order unknown.
        let unbounded =
            outputs.at_cutoff.len() == u32_to_usize(TransparentAddressRowLimit::MAX.get());
        let page = if unbounded {
            served_utxo_page(node, cutoff, None, served).await?
        } else {
            tail_limit = TransparentAddressRowLimit::new(tail_limit.get() * 2)
                .unwrap_or(TransparentAddressRowLimit::MAX);
            served_utxo_page(node, cutoff, Some(tail_limit), served).await?
        };
        let (agreed, passed_cutoff) = node
            .run_on_blocking_thread(move || outputs.extend(page.outputs, cutoff))
            .await
            .map_err(UtxoAttemptError::Status)??;
        outputs = agreed;
        if before_cutoff > 0 && before_cutoff + outputs.at_cutoff.len() > max_entries {
            return Ok(outputs.below);
        }
        if unbounded || page.complete || passed_cutoff {
            break;
        }
    }
    let mut rows = outputs.below;
    rows.append(&mut outputs.at_cutoff);
    Ok(rows)
}

/// Outputs read so far, split at the height whose outputs are read again.
struct CutoffOutputs {
    below: Vec<SourceTransparentUnspentOutput>,
    below_outpoints: HashSet<TransparentOutPoint>,
    at_cutoff: Vec<SourceTransparentUnspentOutput>,
}

impl CutoffOutputs {
    fn split(mut rows: Vec<SourceTransparentUnspentOutput>, before_cutoff: usize) -> Self {
        let at_cutoff = rows.split_off(before_cutoff);
        Self {
            below_outpoints: rows.iter().map(|row| row.outpoint).collect(),
            below: rows,
            at_cutoff,
        }
    }

    /// Replaces the outputs at the cutoff height with those of `reread`, and
    /// returns whether it also holds outputs above that height.
    fn extend(
        mut self,
        mut reread: Vec<SourceTransparentUnspentOutput>,
        cutoff: BlockHeight,
    ) -> Result<(Self, bool), UtxoAttemptError> {
        let at_cutoff = reread.partition_point(|row| row.block_height == cutoff);
        let agrees = reread[..at_cutoff].starts_with(&self.at_cutoff)
            && !reread
                .iter()
                .any(|row| self.below_outpoints.contains(&row.outpoint));
        if !agrees {
            return Err(UtxoAttemptError::PagesDisagreed);
        }
        let passed_cutoff = at_cutoff < reread.len();
        reread.truncate(at_cutoff);
        self.at_cutoff = reread;
        Ok((self, passed_cutoff))
    }
}

/// Approximate encoded-byte threshold below which `utxo_page_replies` runs
/// inline on the async worker without a blocking-pool hop.
const INLINE_UTXO_REPLY_BYTES_THRESHOLD: usize = 64 * 1024;

async fn build_utxo_replies(
    response_permit: &Arc<ForwardedResponsePermit>,
    rows: Vec<SourceTransparentUnspentOutput>,
    max_entries: u32,
    response_limit: NonZeroU32,
) -> Result<Vec<lightwalletd::GetAddressUtxosReply>, Status> {
    let limit = u32_to_usize(response_limit.get());
    if utxo_rows_exceed_inline_budget(&rows) {
        run_holding_permit(Some(response_permit), move || {
            utxo_page_replies(rows, max_entries, limit)
        })
        .await?
    } else {
        utxo_page_replies(rows, max_entries, limit)
    }
}

fn utxo_rows_exceed_inline_budget(rows: &[SourceTransparentUnspentOutput]) -> bool {
    let mut estimated_bytes = 0_usize;
    for row in rows {
        estimated_bytes = estimated_bytes
            .saturating_add(160)
            .saturating_add(row.receiver.canonical_text().len());
        if estimated_bytes >= INLINE_UTXO_REPLY_BYTES_THRESHOLD {
            return true;
        }
    }
    false
}

fn utxo_page_replies(
    rows: Vec<SourceTransparentUnspentOutput>,
    max_entries: u32,
    response_limit: usize,
) -> Result<Vec<lightwalletd::GetAddressUtxosReply>, Status> {
    let mut budget = AddressUtxoResponseBudget::new(response_limit);
    // Keep allocation growth inside the response slot's raw and encoded body budget.
    let mut replies = Vec::with_capacity(rows.len().min(response_limit));
    let mut height = None;
    let mut height_start = 0;
    for row in rows {
        let reply = utxo_reply(&row)?;
        if height != Some(reply.height) {
            height = Some(reply.height);
            height_start = replies.len();
        }
        if let Err(status) = budget.record(&reply) {
            if max_entries == 0 || height_start == 0 {
                return Err(status);
            }
            replies.truncate(height_start);
            break;
        }
        replies.push(reply);
    }
    if let Some(first) = replies.first()
        && max_entries != 0
        && replies.len() > u32_to_usize(max_entries)
    {
        return Err(address_utxo_height_limit_exceeded(
            first.height,
            replies.len(),
        ));
    }
    Ok(replies)
}

fn utxo_reply(
    row: &SourceTransparentUnspentOutput,
) -> Result<lightwalletd::GetAddressUtxosReply, Status> {
    lightwalletd_address_utxo_message(
        row.receiver.canonical_text(),
        row.lock(),
        row.outpoint,
        row.value_zat,
        row.block_height,
    )
    .map_err(super::address_utxo_status)
}

const HISTORY_LOCATION_BATCH_SIZE: usize = 32;
const MAX_HISTORY_PREFETCH_BYTES: usize = 2 * 1024 * 1024;

#[derive(Default)]
struct HistoryPrefetch {
    buffered: IntoIter<lightwalletd::RawTransaction>,
    overflow: VecDeque<MinedTransactionDigest>,
    deferred_error: Option<Status>,
    yielded_any: bool,
    recent_max_tx_bytes: usize,
}

impl HistoryPrefetch {
    fn batch_size(&self) -> usize {
        if !self.yielded_any {
            // Fetch the first row alone to minimize TTFB and avoid eager
            // batching when a caller cancels after row 1.
            return 1;
        }
        (MAX_HISTORY_PREFETCH_BYTES / self.recent_max_tx_bytes.max(1))
            .clamp(1, HISTORY_LOCATION_BATCH_SIZE)
    }

    fn take_overflow_batch(&mut self) -> Vec<MinedTransactionDigest> {
        let count = self.batch_size().min(self.overflow.len());
        self.overflow.drain(..count).collect()
    }

    #[cfg(test)]
    fn buffered_bytes(&self) -> usize {
        self.buffered
            .as_slice()
            .iter()
            .map(|row| row.data.len())
            .sum()
    }

    fn buffer_outcomes<F>(
        &mut self,
        batch: Vec<MinedTransactionDigest>,
        outcomes: Vec<Result<Arc<[u8]>, ForwardedTransactionError>>,
        mut on_verified: F,
    ) where
        F: FnMut(&MinedTransactionDigest, &Arc<[u8]>),
    {
        let mut rows = Vec::new();
        let mut capped_overflow = Vec::new();
        let mut buffered_bytes = 0_usize;
        let mut capped = false;
        let mut first_error = None;
        for (mined, outcome) in batch.into_iter().zip(outcomes) {
            match outcome {
                Ok(bytes) => {
                    on_verified(&mined, &bytes);
                    self.recent_max_tx_bytes = self.recent_max_tx_bytes.max(bytes.len());
                    if first_error.is_none() {
                        if !capped
                            && (rows.is_empty()
                                || buffered_bytes.saturating_add(bytes.len())
                                    <= MAX_HISTORY_PREFETCH_BYTES)
                        {
                            buffered_bytes = buffered_bytes.saturating_add(bytes.len());
                            rows.push(lightwalletd::RawTransaction {
                                data: bytes.to_vec(),
                                height: u64::from(mined.location.block_height.value()),
                            });
                        } else {
                            capped = true;
                            capped_overflow.push(mined);
                        }
                    }
                }
                Err(error) => {
                    if capped {
                        capped_overflow.push(mined);
                    } else {
                        first_error.get_or_insert_with(|| history_transaction_status(error));
                    }
                }
            }
        }
        if let Some(error) = first_error {
            self.overflow.clear();
            self.deferred_error = Some(error);
        } else if !capped_overflow.is_empty() {
            for mined in capped_overflow.into_iter().rev() {
                self.overflow.push_front(mined);
            }
        }
        if !rows.is_empty() {
            self.yielded_any = true;
        }
        self.buffered = rows.into_iter();
    }
}

/// A forwarded address-history stream bound to the served tip it started at.
///
/// Every page request proves the node holds that tip, and every row must be a
/// served transaction, in canonical position order, whose node bytes match the
/// digest ingest committed.
struct NodeAddressHistory {
    node: ZebraJsonRpcSource,
    query: LightWalletNodeQuery,
    reads: ForwardedReadLimit,
    slot: CanonicalReaderSlot,
    settled_transactions: SettledTransactionCache,
    lookup: TransparentAddressLookup,
    pending: Vec<(BlockHeight, BlockHeight)>,
    served: BlockId,
    pq_end: Option<BlockId>,
    page: IntoIter<TransactionId>,
    locations: IntoIter<Option<TransactionLocation>>,
    prefetch: HistoryPrefetch,
    page_range: (BlockHeight, BlockHeight),
    last_position: Option<(BlockHeight, u32)>,
    /// When the whole request, stream included, must end.
    deadline: Instant,
}

/// The stream slot of a forwarded address history, which the response stream
/// and its worker share.
///
/// Dropping either owner releases the slot unless the worker is in the
/// middle of an iteration or a blocking evidence read, which each keep their
/// own reference until they end.
#[derive(Clone)]
struct HistoryAdmission(Arc<parking_lot::Mutex<Option<Arc<ForwardedResponsePermit>>>>);

impl HistoryAdmission {
    fn new(permit: ForwardedResponsePermit) -> Self {
        Self(Arc::new(parking_lot::Mutex::new(Some(Arc::new(permit)))))
    }

    /// Returns a reference to the slot for work that must keep it until the
    /// work ends, or `CANCELLED` once the stream has been dropped.
    fn reserve_evidence(&self) -> Result<Arc<ForwardedResponsePermit>, Status> {
        self.0
            .lock()
            .clone()
            .ok_or_else(|| Status::cancelled("forwarded address history cancelled"))
    }
}

impl Drop for HistoryAdmission {
    fn drop(&mut self) {
        self.0.lock().take();
    }
}

impl NodeAddressHistory {
    fn into_stream(
        mut self,
        permit: ForwardedResponsePermit,
    ) -> GrpcStream<lightwalletd::RawTransaction> {
        let deadline = self.deadline;
        let (demand, mut requests) = mpsc::channel(1);
        let (rows, received) = mpsc::channel(1);
        let admission = HistoryAdmission::new(permit);
        let worker_admission = admission.clone();
        let task = tokio::spawn(async move {
            let admission = worker_admission;
            timeout_at(deadline, async {
                while requests.recv().await.is_some() {
                    // An iteration keeps the slot until it ends even when the
                    // client drops the stream meanwhile. A worker idle
                    // between client polls holds no reference, so dropping
                    // a paused stream frees the slot at once.
                    let Ok(iteration) = admission.reserve_evidence() else {
                        return Ok::<_, Status>(());
                    };
                    let row = tokio::select! {
                        biased;
                        () = rows.closed() => return Ok(()),
                        row = self.next(&admission) => row?,
                    };
                    drop(iteration);
                    let Some(row) = row else {
                        return Ok(());
                    };
                    if rows.send(row).await.is_err() {
                        return Ok(());
                    }
                }
                Ok(())
            })
            .await
            .map_err(|_| history_deadline_exceeded())?
        });
        Box::pin(try_unfold(
            (demand, received, task, admission),
            |(demand, mut received, task, admission)| async move {
                let _ = demand.send(()).await;
                if let Some(row) = received.recv().await {
                    return Ok(Some((row, (demand, received, task, admission))));
                }
                task.await
                    .map_err(|error| Status::internal(error.to_string()))??;
                Ok(None)
            },
        ))
    }

    /// Returns when a node call starting now stops waiting for a slot.
    fn call_deadline(&self) -> Instant {
        self.reads.deadline().min(self.deadline)
    }

    async fn read_page(&mut self) -> Result<(), Status> {
        self.page = IntoIter::default();
        while let Some((start, end)) = self.pending.pop() {
            match self
                .reads
                .node_call(
                    ForwardedReadKind::History,
                    self.call_deadline(),
                    self.node.fetch_transparent_address_transaction_ids(
                        &self.lookup,
                        start,
                        end,
                        self.served,
                    ),
                )
                .await
                .map_err(forwarded_read_refused)?
            {
                Ok(ids) => {
                    if ids.iter().collect::<HashSet<_>>().len() != ids.len() {
                        return Err(Status::data_loss(
                            "node address history repeated a transaction ID",
                        ));
                    }
                    self.page = ids.into_iter();
                    self.page_range = (start, end);
                    break;
                }
                Err(
                    SourceError::TransparentAddressRowLimitExceeded { .. }
                    | SourceError::NodeResponseTooLarge { .. }
                    | SourceError::SourceResponseTooLarge { .. },
                ) if start < end => {
                    let mid = start.value().midpoint(end.value());
                    self.pending.push((BlockHeight::new(mid + 1), end));
                    self.pending.push((start, BlockHeight::new(mid)));
                }
                Err(error) => return Err(address_lookup_status(error, &self.lookup)),
            }
        }
        Ok(())
    }

    /// Checks that the node still holds the served tip, charging one history
    /// slot and sharing the call with concurrent requests checking the same
    /// tip.
    async fn verify_served_tip(&self) -> Result<(), Status> {
        if self
            .query
            .node_holds_block_admitted(
                self.served,
                &self.reads,
                ForwardedReadKind::History,
                self.call_deadline(),
            )
            .await
            .map_err(forwarded_query_status)?
        {
            Ok(())
        } else {
            Err(history_changed())
        }
    }

    async fn read_locations(&mut self, admission: &HistoryAdmission) -> Result<(), Status> {
        let ids = self
            .page
            .by_ref()
            .take(HISTORY_LOCATION_BATCH_SIZE)
            .collect::<Vec<_>>();
        let reader = self.slot.capture();
        let epoch = reader.chain_epoch();
        if !reader.is_postgres()
            && BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash) == self.served
        {
            let bounds = reader.history_bounds();
            let mut cached = Vec::with_capacity(ids.len());
            let mut all_hit = true;
            for &id in &ids {
                if let Some((location, _)) = self.settled_transactions.get(id, &epoch, bounds) {
                    cached.push(Some(location));
                } else {
                    all_hit = false;
                    break;
                }
            }
            if all_hit {
                self.locations = cached.into_iter();
                return Ok(());
            }
        }
        let permit = admission.reserve_evidence()?;
        let served = self.served;
        self.locations = tokio::spawn(
            async move {
                let _permit = permit;
                tracing::trace!(
                    target: "zinder::compat_lightwalletd",
                    "queued forwarded address history evidence"
                );
                history_transaction_evidence(&reader, served, &ids).await
            }
            .in_current_span(),
        )
        .await
        .map_err(|error| {
            Status::unavailable(format!("address history evidence read failed: {error}"))
        })??
        .into_iter();
        Ok(())
    }

    fn take_validated_batch(&mut self) -> Vec<MinedTransactionDigest> {
        let max_take = self.prefetch.batch_size();
        let mut batch = Vec::with_capacity(max_take.min(self.locations.len()));
        for _ in 0..max_take {
            let Some(location) = self.locations.next() else {
                break;
            };
            let Some(location) = location else {
                self.prefetch.deferred_error = Some(history_changed());
                break;
            };
            let mined = match MinedTransactionDigest::from_location(location) {
                Ok(mined) => mined,
                Err(error) => {
                    self.prefetch.deferred_error = Some(status_from_query_error(&error));
                    break;
                }
            };
            let position = (
                mined.location.block_height,
                mined.location.tx_index_in_block,
            );
            let (start, end) = self.page_range;
            if position.0 < start || position.0 > end {
                self.prefetch.deferred_error = Some(history_changed());
                break;
            }
            if self.last_position.is_some_and(|last| last >= position) {
                self.prefetch.deferred_error = Some(Status::data_loss(
                    "node address history is out of canonical transaction order",
                ));
                break;
            }
            self.last_position = Some(position);
            self.page_range.0 = position.0;
            batch.push(mined);
        }
        batch
    }

    async fn prefetch_batch(&mut self, batch: Vec<MinedTransactionDigest>) {
        let outcomes = self
            .reads
            .mined_transaction_bytes_batch(
                &self.node,
                &batch,
                ForwardedReadKind::History,
                self.call_deadline(),
            )
            .await;
        let reader = self.slot.capture();
        let epoch = reader.chain_epoch();
        let bounds = reader.history_bounds();
        self.prefetch
            .buffer_outcomes(batch, outcomes, |mined, bytes| {
                self.settled_transactions.insert(
                    mined.location.transaction_id,
                    mined.location,
                    Arc::clone(bytes),
                    (&epoch, bounds),
                );
            });
    }

    /// Returns the next row: the served location and digest of the next
    /// listed transaction, checked against the page range and canonical
    /// order, with its bytes from the verified cache or the node.
    ///
    /// Each page is bracketed by its own tip checks and every row binds to the
    /// served view through its local location and committed digest, so rows
    /// need no tip check of their own; the stream checks the tip once more
    /// at its end.
    async fn next(
        &mut self,
        admission: &HistoryAdmission,
    ) -> Result<Option<lightwalletd::RawTransaction>, Status> {
        loop {
            if let Some(row) = self.prefetch.buffered.next() {
                return Ok(Some(row));
            }
            if !self.prefetch.overflow.is_empty() {
                let batch = self.prefetch.take_overflow_batch();
                self.prefetch_batch(batch).await;
                continue;
            }
            if let Some(error) = self.prefetch.deferred_error.take() {
                return Err(error);
            }
            if !self.locations.as_slice().is_empty() {
                let batch = self.take_validated_batch();
                if !batch.is_empty() {
                    self.prefetch_batch(batch).await;
                }
                continue;
            }
            if !self.page.as_slice().is_empty() {
                self.read_locations(admission).await?;
                continue;
            }
            if self.pending.is_empty() {
                if let Some(end) = self.pq_end {
                    verify_pq_end(&self.slot, &self.query, &self.reads, end, self.deadline).await?;
                } else {
                    self.verify_served_tip().await?;
                }
                return Ok(None);
            }
            self.read_page().await?;
        }
    }
}

/// A row the node no longer mines in its served block means the history
/// changed under the stream.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Every other failure maps as a GetTransaction failure does."
)]
fn history_transaction_status(error: ForwardedTransactionError) -> Status {
    match error {
        ForwardedTransactionError::OutsideServedView => history_changed(),
        error => forwarded_transaction_status(error),
    }
}

async fn read_block_hash_at_height(
    reader: &Arc<ServedCanonicalReader>,
    height: BlockHeight,
) -> Result<zinder_core::BlockHash, Status> {
    let range = BlockHeightRange::inclusive(height, height);
    let hashes = if reader.is_postgres() {
        reader.block_hashes_in_range(range).await
    } else {
        let reader = Arc::clone(reader);
        tokio::task::spawn_blocking(move || {
            read_on_blocking_thread(reader.block_hashes_in_range(range))
        })
        .await
        .map_err(|error| {
            Status::unavailable(format!("post-quantum history end read failed: {error}"))
        })?
    }
    .map_err(storage_status)?;
    hashes
        .into_iter()
        .next()
        .ok_or_else(|| Status::unavailable("post-quantum history end block unavailable"))
}

async fn verify_pq_end(
    slot: &CanonicalReaderSlot,
    query: &LightWalletNodeQuery,
    reads: &ForwardedReadLimit,
    end: BlockId,
    deadline: Instant,
) -> Result<(), Status> {
    let reader = slot.capture();
    let epoch = reader.chain_epoch();
    let local_holds = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash) == end
        || if reader.is_postgres() {
            reader.block_hash_lookup(end.hash).await
        } else {
            let reader = Arc::clone(&reader);
            tokio::task::spawn_blocking(move || {
                read_on_blocking_thread(reader.block_hash_lookup(end.hash))
            })
            .await
            .map_err(|error| {
                Status::unavailable(format!("post-quantum history end check failed: {error}"))
            })?
        }
        .map_err(storage_status)?
            == BlockHashLookup::Resolved(end);
    if !local_holds {
        return Err(history_changed());
    }
    if query
        .node_holds_block_admitted(
            end,
            reads,
            ForwardedReadKind::History,
            reads.deadline().min(deadline),
        )
        .await
        .map_err(forwarded_query_status)?
    {
        Ok(())
    } else {
        Err(history_changed())
    }
}

async fn history_transaction_evidence(
    reader: &ServedCanonicalReader,
    served: BlockId,
    ids: &[TransactionId],
) -> Result<Vec<Option<TransactionLocation>>, Status> {
    let epoch = reader.chain_epoch();
    if BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash) != served
        && reader
            .block_hash_lookup(served.hash)
            .await
            .map_err(storage_status)?
            != BlockHashLookup::Resolved(served)
    {
        return Err(history_changed());
    }
    reader
        .transaction_locations(ids)
        .await
        .map_err(storage_status)
}

fn history_deadline_exceeded() -> Status {
    Status::deadline_exceeded("forwarded address history deadline exceeded; retry with backoff")
}

fn history_changed() -> Status {
    Status::unavailable(
        "node address history changed while reading transactions; retry with backoff",
    )
}

const TIP_MISMATCH_MESSAGE: &str =
    "node answered at another tip than the served tip; retry shortly";
const PAGES_DISAGREED_MESSAGE: &str = "node UTXO pages at the served tip disagree; retry shortly";

enum UtxoAttemptError {
    TipMismatch {
        served_tip: BlockId,
        answered_tip: BlockId,
    },
    PagesDisagreed,
    Status(Status),
}

impl UtxoAttemptError {
    fn into_status(self) -> Status {
        match self {
            Self::TipMismatch { .. } => served_tip_mismatch(TIP_MISMATCH_MESSAGE),
            Self::PagesDisagreed => served_tip_mismatch(PAGES_DISAGREED_MESSAGE),
            Self::Status(status) => status,
        }
    }
}

/// Refuses a forwarded UTXO or balance answer whose tip differs from the served
/// view (or whose pages disagreed) with `SERVED_TIP_MISMATCH` and retry
/// pushback guidance.
fn served_tip_mismatch(message: &str) -> Status {
    RetryPushback::After(Duration::from_secs(1))
        .apply(status_for_reason(ErrorReason::ServedTipMismatch, message))
}

/// Reports a node's refusal of an address lookup.
///
/// Every address is validated before it is forwarded, so a node that cannot
/// read one lacks its format. The refusal does not name the address, so it
/// means missing post-quantum support only when the lookup holds nothing
/// else. The next support probe then withdraws the advertisement.
fn address_lookup_status(error: SourceError, lookup: &TransparentAddressLookup) -> Status {
    if matches!(
        error,
        SourceError::TransparentAddressUnreadableByNode { .. }
    ) && lookup.names_only_post_quantum_keys()
    {
        Status::unimplemented(super::POST_QUANTUM_ADDRESS_UNIMPLEMENTED)
    } else {
        node_status(error)
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Other node errors follow the shared query status policy."
)]
fn node_status(error: SourceError) -> Status {
    match error {
        SourceError::TransparentAddressIndexesUnavailable { .. } => {
            Status::failed_precondition(format!("transparent address index unavailable: {error}"))
        }
        SourceError::BlockCommittedDuringRead { .. }
        | SourceError::ChainTipChangedDuringFetch { .. } => {
            Status::unavailable(format!("{error}; retry with backoff"))
        }
        SourceError::SourceProtocolMismatch { .. }
        | SourceError::InvalidRawTransactionHex { .. }
        | SourceError::InvalidTransactionIdHex { .. }
        | SourceError::InvalidTransactionIdLength { .. } => Status::data_loss(error.to_string()),
        SourceError::TransparentAddressRowLimitExceeded { .. }
        | SourceError::NodeResponseTooLarge { .. }
        | SourceError::SourceResponseTooLarge { .. } => {
            Status::resource_exhausted(error.to_string())
        }
        _ => status_from_query_error(&QueryError::Node(error)),
    }
}

fn storage_status(error: StorageReadError) -> Status {
    captured_read_status(&QueryError::canonical_read(error))
}

impl SubtreeRootReads for NodeBackedLightWallet {
    async fn read_subtree_roots(
        &self,
        range: SubtreeRootRange,
        epoch: ChainEpoch,
    ) -> Result<SubtreeRoots, QueryError> {
        self.query.subtree_roots(epoch, range).await
    }
}

impl CompatBackend for NodeBackedLightWallet {
    type BlockReads = CanonicalReaderSlot;

    fn block_reads(&self) -> &Self::BlockReads {
        &self.slot
    }

    fn upstream_node_identity(&self) -> Option<zinder_source::NodeBuildIdentity> {
        self.query.upstream_node_identity()
    }

    fn advertises_transparent_address_support(&self, _adapter_support: bool) -> bool {
        true
    }

    async fn served_network_upgrades(
        &self,
        _adapter_support: bool,
        view: Arc<ServedCanonicalReader>,
    ) -> Result<ServedNetworkUpgrades, Status> {
        Ok(ServedNetworkUpgrades {
            activations: crate::block_methods::CompactBlockReads::view_activations(
                &self.slot, &view,
            )
            .await?,
            serves_post_quantum_addresses: self.forwards_post_quantum_addresses_at(&view),
        })
    }

    async fn get_transaction(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::TxFilter>,
    ) -> Result<lightwalletd::RawTransaction, Status> {
        adapter.light_wallet_transaction(request).await
    }

    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, QueryError> {
        self.query.broadcast(raw_transaction).await
    }

    async fn transparent_transactions(
        adapter: &LightwalletdGrpcAdapter<Self>,
        filter: lightwalletd::TransparentAddressBlockFilter,
    ) -> Result<GrpcStream<lightwalletd::RawTransaction>, Status> {
        let backend = &adapter.query_api;
        backend
            .history(
                backend.slot.capture(),
                filter,
                adapter.settled_transactions.clone(),
            )
            .await
    }

    async fn transparent_balance(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::AddressList>,
    ) -> Result<lightwalletd::Balance, Status> {
        let deadline = super::UnaryResponseDeadline::work_deadline(&request);
        // The node answers at its own tip, above the block the writer holds
        // below, so the answer would not match the served chain view.
        adapter
            .block_methods
            .admit_chain_tip_answer("GetTaddressBalance")?;
        adapter
            .query_api
            .balance(
                stream::iter(request.into_inner().addresses.into_iter().map(Ok)),
                ForwardedWait {
                    method: "get_taddress_balance",
                    tip_wait: adapter.block_methods.tip_wait(),
                    request_deadline: Some(deadline),
                },
            )
            .await
    }

    async fn transparent_balance_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        stream: tonic::Streaming<lightwalletd::Address>,
    ) -> Result<lightwalletd::Balance, Status> {
        adapter
            .block_methods
            .admit_chain_tip_answer("GetTaddressBalanceStream")?;
        adapter
            .query_api
            .balance(
                streamed_addresses(stream),
                ForwardedWait {
                    method: "get_taddress_balance_stream",
                    tip_wait: adapter.block_methods.tip_wait(),
                    request_deadline: None,
                },
            )
            .await
    }

    async fn tree_state(
        adapter: &LightwalletdGrpcAdapter<Self>,
        block: RequestedBlock,
    ) -> Result<lightwalletd::TreeState, Status> {
        let reader = adapter.query_api.slot.capture();
        reject_genesis_tree_state(block, reader.network())?;
        let height = match block {
            RequestedBlock::Height(height) => height,
            RequestedBlock::Hash(hash) => {
                LightWalletNodeQuery::tree_state_height_by_hash(&reader, hash)
                    .await
                    .map_err(|error| tree_state_block_lookup_status(&error))?
            }
        };
        reject_future_tree_state_height(height, reader.chain_epoch().visible_tip_height)?;
        let state = adapter
            .query_api
            .query
            .tree_state_hex(reader, Some(height))
            .await
            .map_err(|error| tree_state_status(&error))?;
        lightwalletd_tree_state_from_hex(state)
    }

    async fn latest_tree_state(&self) -> Result<lightwalletd::TreeState, Status> {
        let state = self
            .query
            .tree_state_hex(self.slot.capture(), None)
            .await
            .map_err(|error| tree_state_status(&error))?;
        lightwalletd_tree_state_from_hex(state)
    }

    fn capture_subtree_epoch(&self) -> impl Future<Output = Result<ChainEpoch, Status>> + Send {
        std::future::ready(Ok(self.slot.capture().chain_epoch()))
    }

    async fn address_utxos(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::GetAddressUtxosArg>,
    ) -> Result<Response<lightwalletd::GetAddressUtxosReplyList>, Status> {
        let deadline = super::UnaryResponseDeadline::work_deadline(&request);
        adapter
            .block_methods
            .admit_chain_tip_answer("GetAddressUtxos")?;
        let outputs = adapter
            .query_api
            .utxos(
                adapter.admit_utxo_request(request.into_inner())?,
                adapter.response_limits.max_address_utxos,
                ForwardedWait {
                    method: "get_address_utxos",
                    tip_wait: adapter.block_methods.tip_wait(),
                    request_deadline: Some(deadline),
                },
            )
            .await?;
        let Some((rows, permit)) = outputs else {
            return Ok(Response::new(
                lightwalletd::GetAddressUtxosReplyList::default(),
            ));
        };
        let mut response = Response::new(lightwalletd::GetAddressUtxosReplyList {
            address_utxos: rows,
        });
        response
            .extensions_mut()
            .insert(UtxoResponsePermit { _permit: permit });
        Ok(response)
    }

    async fn address_utxos_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: lightwalletd::GetAddressUtxosArg,
    ) -> Result<GrpcStream<lightwalletd::GetAddressUtxosReply>, Status> {
        adapter
            .block_methods
            .admit_chain_tip_answer("GetAddressUtxosStream")?;
        let outputs = adapter
            .query_api
            .utxos(
                adapter.admit_utxo_request(request)?,
                adapter.response_limits.max_address_utxos,
                ForwardedWait {
                    method: "get_address_utxos_stream",
                    tip_wait: adapter.block_methods.tip_wait(),
                    request_deadline: None,
                },
            )
            .await?;
        Ok(match outputs {
            None => Box::pin(stream::empty()),
            Some((rows, permit)) => Box::pin(try_unfold(
                (rows.into_iter(), Some(permit)),
                |(mut rows, mut permit)| async move {
                    let Some(reply) = rows.next() else {
                        return Ok(None);
                    };
                    if rows.as_slice().is_empty() {
                        rows = Vec::new().into_iter();
                        permit = None;
                    }
                    Ok(Some((reply, (rows, permit))))
                },
            )),
        })
    }

    async fn standard_fee(&self) -> Result<Response<lightwalletd::StandardFee>, Status> {
        let reader = self.slot.capture();
        if let Some(fee) = reader.published_standard_fee().await {
            return standard_fee_response(Ok(fee));
        }
        // The fee prices a transaction for the next block, so the node must
        // agree with the served schedule there, as a broadcast must.
        let view = served_view_with(&reader, VerifiedNodeTarget::for_new_transactions(&reader))?;
        drop(reader);
        let node = self.node(&view).await?;
        self.fees.get(view.tip, node).await.map(Response::new)
    }
}

#[derive(Clone)]
struct UtxoResponsePermit {
    _permit: Arc<ForwardedResponsePermit>,
}

fn reserve_utxo_response_body(mut response: http::Response<Body>) -> http::Response<Body> {
    let Some(permit) = response.extensions_mut().remove::<UtxoResponsePermit>() else {
        return response;
    };
    response.map(|body| {
        Body::new(ReservedUtxoBody {
            body,
            permit: Some(permit),
        })
    })
}

struct ReservedUtxoBody {
    body: Body,
    permit: Option<UtxoResponsePermit>,
}

impl HttpBody for ReservedUtxoBody {
    type Data = <Body as HttpBody>::Data;
    type Error = <Body as HttpBody>::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        // The outer send-stall layer polls for trailers only after handing
        // all pieces of the previous data frame to the transport.
        // A body error is terminal too, so the slot is released even while
        // the consumer keeps the failed body.
        if matches!(&frame, Poll::Ready(None | Some(Err(_))))
            || matches!(&frame, Poll::Ready(Some(Ok(frame))) if frame.is_trailers())
        {
            self.permit.take();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A support probe that times out takes 30 seconds of its minute.
    #[tokio::test(start_paused = true)]
    async fn repeated_runs_start_on_the_interval_whatever_a_run_takes() {
        let origin = Instant::now();
        let starts = parking_lot::Mutex::new(Vec::new());
        let run_seconds = [30, 0, 90, 30, 0];
        let runs = repeat_from_start(POST_QUANTUM_SUPPORT_PROBE_INTERVAL, || async {
            let run = starts.lock().len();
            starts.lock().push(origin.elapsed().as_secs());
            let seconds = run_seconds.get(run).copied().unwrap_or(0);
            tokio::time::sleep(Duration::from_secs(seconds)).await;
        });
        let stopped = tokio::time::timeout(Duration::from_secs(300), runs).await;

        assert!(stopped.is_err());
        // The 90-second run started at 120, so the next starts as it ends.
        assert_eq!(starts.lock()[..5], [0, 60, 120, 210, 270]);
    }

    #[test]
    fn a_support_answer_is_new_only_when_its_outcome_or_code_changes() {
        let observer = PostQuantumSupportObserver::new(Arc::default());
        for (outcome, code, is_new) in [
            ("refused", Some(-5), true),
            ("refused", Some(-5), false),
            ("refused", Some(-32_601), true),
            ("balance", None, true),
            ("balance", None, false),
        ] {
            assert_eq!(observer.is_new_answer(outcome, code), is_new, "{outcome}");
        }
    }

    /// A backend whose node answered the support probe, and the reader a
    /// refresh publishes. Its schedule differs in NU8 from the served one.
    struct ScheduleRefresh {
        adapter: LightwalletdGrpcAdapter<NodeBackedLightWallet>,
        next: zinder_query::RocksDbCanonicalReader,
        _stores: [zinder_testkit::WalletServingStoreFixture; 2],
    }

    impl ScheduleRefresh {
        fn new(nu8_before: bool) -> eyre::Result<Self> {
            use zinder_testkit::{ChainFixture, Nu8RegtestChain, WalletServingStoreFixture};

            let with_nu8 = Nu8RegtestChain::load()?.activations().clone();
            let without_nu8 = zinder_testkit::sample_regtest_upgrade_activations();
            let (before, after) = if nu8_before {
                (&with_nu8, &without_nu8)
            } else {
                (&without_nu8, &with_nu8)
            };
            let chain = ChainFixture::new(zinder_core::Network::ZcashRegtest).extend_blocks(1);
            let mut first = WalletServingStoreFixture::from_chain(&chain, before)?;
            let mut second = WalletServingStoreFixture::from_chain(&chain, after)?;
            let served = zinder_query::RocksDbCanonicalReader::new(first.take_readers()?.0)?;
            let next = zinder_query::RocksDbCanonicalReader::new(second.take_readers()?.0)?;
            let adapter = crate::canonical_reader_slot::light_wallet_adapter_for_test(
                CanonicalReaderSlot::new(Arc::new(served)),
            )?;
            adapter
                .query_api
                .node_serves_post_quantum
                .store(true, Ordering::Relaxed);
            Ok(Self {
                adapter,
                next,
                _stores: [first, second],
            })
        }
    }

    fn post_quantum_lookup() -> String {
        zinder_core::wire::encode_post_quantum_lookup(
            zinder_core::Network::ZcashRegtest,
            1,
            &[0x5a; 32],
        )
    }

    /// The flags describe the reader the reply's tip came from, although the
    /// slot already serves a reader with another schedule.
    #[tokio::test]
    async fn post_quantum_flags_follow_the_captured_reader() -> eyre::Result<()> {
        for scheduled in [true, false] {
            let refresh = ScheduleRefresh::new(scheduled)?;
            let backend = &refresh.adapter.query_api;
            let view = backend.slot.capture();
            let captured = view
                .network_upgrade_schedule()
                .map(|schedule| schedule.activations().clone());
            drop(backend.slot.publish(Arc::new(refresh.next)));
            let served = backend.served_network_upgrades(false, view).await?;

            assert_eq!(Some(&served.activations), captured.as_ref());
            assert_eq!(served.serves_post_quantum_addresses, scheduled);
            assert_eq!(backend.forwards_post_quantum_addresses(), !scheduled);
        }
        Ok(())
    }

    /// A refresh after the capture changes neither the admission of a history
    /// lookup nor the view it is forwarded against. The test node is
    /// unreachable, so an admitted lookup ends as `UNAVAILABLE`.
    #[tokio::test]
    async fn a_history_lookup_is_admitted_by_the_reader_it_is_forwarded_against() -> eyre::Result<()>
    {
        for (scheduled, code) in [
            (false, tonic::Code::Unimplemented),
            (true, tonic::Code::Unavailable),
        ] {
            let refresh = ScheduleRefresh::new(scheduled)?;
            let backend = &refresh.adapter.query_api;
            let reader = backend.slot.capture();
            drop(backend.slot.publish(Arc::new(refresh.next)));
            let block = |height| {
                Some(lightwalletd::BlockId {
                    height,
                    hash: Vec::new(),
                })
            };
            let refused = backend
                .history(
                    reader,
                    lightwalletd::TransparentAddressBlockFilter {
                        address: post_quantum_lookup(),
                        range: Some(lightwalletd::BlockRange {
                            start: block(1),
                            end: block(1),
                            pool_types: Vec::new(),
                        }),
                    },
                    refresh.adapter.settled_transactions.clone(),
                )
                .await
                .err()
                .ok_or_else(|| eyre::eyre!("the unreachable node answered"))?;
            assert_eq!(refused.code(), code, "{refused:?}");
        }
        Ok(())
    }

    /// A refresh that removes NU8 while the lookup waits for a response slot
    /// refuses it, because it would be forwarded against the new schedule.
    #[tokio::test]
    async fn a_utxo_lookup_is_admitted_again_after_its_slot_wait() -> eyre::Result<()> {
        let refresh = ScheduleRefresh::new(true)?;
        let backend = &refresh.adapter.query_api;
        let held = take_every_slot(&backend.reads, ForwardedResponseKind::UtxoResponse).await;
        let lookup = backend.utxos(
            refresh
                .adapter
                .admit_utxo_request(lightwalletd::GetAddressUtxosArg {
                    addresses: vec![post_quantum_lookup()],
                    ..Default::default()
                })?,
            crate::DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS,
            ForwardedWait {
                method: "get_address_utxos",
                tip_wait: refresh.adapter.block_methods.tip_wait(),
                request_deadline: None,
            },
        );
        // The lookup is polled first, so it waits for a slot before the
        // refresh frees one.
        let (answered, ()) = tokio::join!(lookup, async {
            drop(backend.slot.publish(Arc::new(refresh.next)));
            drop(held);
        });
        let refused = answered
            .err()
            .ok_or_else(|| eyre::eyre!("the lookup was served without NU8"))?;
        assert_eq!(refused.code(), tonic::Code::Unimplemented, "{refused:?}");
        Ok(())
    }

    /// Fields of an unspent output whose encoded size depends on their value.
    #[derive(Clone, Copy)]
    struct ScalarFields {
        output_index: u32,
        value_zat: u64,
        first_height: u32,
        scheme: u8,
    }

    /// Bytes one unspent-output body keeps at the row cap, at each stage the
    /// response slot covers: the node rows with the replies built from them,
    /// then the replies with their encoded message.
    ///
    /// Post-quantum rows are the largest. The encoded size limit ends their
    /// reply before the row cap does, so the smallest scalar fields fit the
    /// most replies and keep the most bytes.
    #[test]
    fn a_utxo_body_at_the_row_cap_stays_within_its_documented_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        let rows = crate::DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS.get();
        let smallest = ScalarFields {
            output_index: 0,
            value_zat: 0,
            first_height: 1,
            scheme: 1,
        };
        let widest = ScalarFields {
            output_index: i32::MAX.unsigned_abs(),
            value_zat: 21_000_000 * 100_000_000,
            first_height: u32::MAX - rows,
            scheme: u8::MAX,
        };
        let script = zebra_chain::transparent::Address::from_pub_key_hash(
            zebra_chain::parameters::NetworkKind::Mainnet,
            [0xff; 20],
        );
        for scalars in [smallest, widest] {
            assert_eq!(
                replies_within_body_budget(&script.into(), scalars, rows)?,
                u32_to_usize(rows)
            );
        }

        // Networks differ in the length of their lookup strings.
        for network in [
            zinder_core::Network::ZcashMainnet,
            zinder_core::Network::ZcashTestnet,
            zinder_core::Network::ZcashRegtest,
        ] {
            let undefined_scheme = ScalarFields {
                scheme: 0,
                ..smallest
            };
            let [most, common, fewest] = [undefined_scheme, smallest, widest].map(|scalars| {
                let lookup = zinder_core::wire::encode_post_quantum_lookup(
                    network,
                    scalars.scheme,
                    &[0xff; 32],
                );
                replies_within_body_budget(
                    &parse_transparent_receiver(&lookup, network)?,
                    scalars,
                    rows,
                )
            });
            let (most, common, fewest) = (most?, common?, fewest?);
            assert!(
                fewest < common && common <= most && most < u32_to_usize(rows),
                "{network:?} fits {fewest}, {common}, and {most} replies"
            );
        }
        Ok(())
    }

    /// Bytes an allocation of `capacity` keeps: the allocator adds a header
    /// of 8 bytes and rounds up to 16.
    fn allocated_bytes(capacity: usize) -> usize {
        if capacity == 0 {
            0
        } else {
            (capacity + 8).next_multiple_of(16)
        }
    }

    /// Builds the replies of `rows` outputs of `receiver`, 1,000 per height,
    /// checks the bytes they keep, and returns how many replies fit.
    fn replies_within_body_budget(
        receiver: &zinder_source::TransparentReceiver,
        scalars: ScalarFields,
        rows: u32,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        use prost::Message as _;
        use zinder_query::MAX_FORWARDED_UTXO_RESPONSE_BYTES;

        let node_rows: Vec<SourceTransparentUnspentOutput> = (0..rows)
            .map(|row| SourceTransparentUnspentOutput {
                receiver: receiver.clone(),
                outpoint: zinder_core::TransparentOutPoint {
                    transaction_id: zinder_core::TransactionId::from_bytes([0xff; 32]),
                    output_index: scalars.output_index,
                },
                value_zat: scalars.value_zat,
                block_height: BlockHeight::new(scalars.first_height + row / 1_000),
            })
            .collect();
        // Rows of one receiver share its lookup string, so a row owns no heap
        // bytes beyond itself.
        let node_bytes = node_rows.capacity() * size_of::<SourceTransparentUnspentOutput>();

        let replies = utxo_page_replies(node_rows, rows, u32_to_usize(rows))?;
        let reply_count = replies.len();
        let reply_bytes = replies.capacity() * size_of::<lightwalletd::GetAddressUtxosReply>()
            + replies
                .iter()
                .map(|reply| {
                    allocated_bytes(reply.address.capacity())
                        + allocated_bytes(reply.txid.capacity())
                        + allocated_bytes(reply.script.capacity())
                        + reply
                            .pq
                            .as_ref()
                            .map_or(0, |pq| allocated_bytes(pq.commitment.capacity()))
                })
                .sum::<usize>();
        let encoded_bytes = lightwalletd::GetAddressUtxosReplyList {
            address_utxos: replies,
        }
        .encoded_len();

        let held = (node_bytes + reply_bytes).max(reply_bytes + encoded_bytes);
        assert!(
            u64::try_from(held)? <= MAX_FORWARDED_UTXO_RESPONSE_BYTES * 15 / 16,
            "a body at the row cap keeps {held} bytes: {node_bytes} node rows, \
             {reply_count} replies of {reply_bytes} bytes, {encoded_bytes} encoded"
        );
        Ok(reply_count)
    }

    /// Takes every free response slot of `kind`, so the next request must
    /// wait for one of the returned permits to drop.
    async fn take_every_slot(
        reads: &ForwardedReadLimit,
        kind: ForwardedResponseKind,
    ) -> Vec<ForwardedResponsePermit> {
        let mut held = Vec::new();
        while let Ok(permit) = reads.admit_response(kind, Instant::now()).await {
            held.push(permit);
        }
        held
    }

    async fn slot_free(reads: &ForwardedReadLimit, kind: ForwardedResponseKind) -> bool {
        reads.admit_response(kind, Instant::now()).await.is_ok()
    }

    /// The only blocking thread stays busy throughout, so the cancelled work
    /// can return its slot only without being picked up.
    #[test]
    fn row_work_cancelled_before_it_starts_returns_its_response_slot_at_once()
    -> Result<(), Box<dyn std::error::Error>> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(async {
                let reads = ForwardedReadLimit::default();
                let kind = ForwardedResponseKind::UtxoResponse;
                let mut held = take_every_slot(&reads, kind).await;
                let permit = Arc::new(held.pop().ok_or("no response slot")?);
                let (release, blocked) = std::sync::mpsc::channel::<()>();
                let busy_thread = tokio::task::spawn_blocking(move || blocked.recv());
                let rows = Arc::new(());
                let owned = Arc::clone(&rows);
                let mut work = Box::pin(async move {
                    run_holding_permit(Some(&permit), move || drop(owned)).await
                });
                assert!(
                    futures_util::future::poll_immediate(&mut work)
                        .await
                        .is_none()
                );
                assert!(!slot_free(&reads, kind).await);

                drop(work);
                assert!(slot_free(&reads, kind).await);
                assert_eq!(Arc::strong_count(&rows), 1);
                assert!(!busy_thread.is_finished());

                release.send(())?;
                busy_thread.await??;
                Ok(())
            })
    }

    #[tokio::test]
    async fn cancelled_row_work_keeps_its_response_slot_until_it_ends()
    -> Result<(), Box<dyn std::error::Error>> {
        let reads = ForwardedReadLimit::default();
        let kind = ForwardedResponseKind::UtxoResponse;
        let mut held = take_every_slot(&reads, kind).await;
        let permit = Arc::new(held.pop().ok_or("no response slot")?);
        let (entered, working) = tokio::sync::oneshot::channel();
        let (finish, finished) = std::sync::mpsc::channel::<()>();
        let request = tokio::spawn(async move {
            run_holding_permit(Some(&permit), move || {
                let _ = entered.send(());
                let _ = finished.recv_timeout(Duration::from_secs(10));
            })
            .await
        });
        working.await?;
        request.abort();
        assert!(request.await.is_err_and(|error| error.is_cancelled()));
        assert!(!slot_free(&reads, kind).await);

        finish.send(())?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !slot_free(&reads, kind).await {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_send_stall_releases_unary_utxo_admission_while_a_piece_is_still_held()
    -> Result<(), Box<dyn std::error::Error>> {
        use http_body_util::{BodyExt as _, Full};
        use tower::{Layer as _, ServiceExt as _};
        use zinder_runtime::GrpcSendStallLayer;

        let reads = ForwardedReadLimit::default();
        let kind = ForwardedResponseKind::UtxoResponse;
        let mut held = take_every_slot(&reads, kind).await;
        let permit = UtxoResponsePermit {
            _permit: Arc::new(held.pop().ok_or("no response slot")?),
        };
        let data = vec![0_u8; 256 * 1024];
        let data_len = data.len();
        let mut response =
            http::Response::new(Body::new(Full::new(<Body as HttpBody>::Data::from(data))));
        response.extensions_mut().insert(permit);
        let mut response = Some(response);
        let service = tower::service_fn(move |_: http::Request<Body>| {
            std::future::ready(
                response
                    .take()
                    .map(reserve_utxo_response_body)
                    .ok_or("unexpected second call"),
            )
        });
        let mut body = GrpcSendStallLayer::new(Duration::from_secs(5))
            .layer(service)
            .oneshot(http::Request::new(Body::empty()))
            .await?
            .into_body();

        let piece = body.frame().await.ok_or("missing first piece")??;
        assert!(piece.data_ref().is_some_and(|data| data.len() < data_len));
        assert!(!slot_free(&reads, kind).await);
        let returned_permit = reads
            .admit_response(kind, Instant::now() + Duration::from_secs(10))
            .await?;

        let status = body.frame().await.ok_or("missing stall status")??;
        assert_eq!(
            status
                .trailers_ref()
                .and_then(Status::from_header_map)
                .map(|status| status.code()),
            Some(tonic::Code::DeadlineExceeded)
        );
        drop((returned_permit, body, piece));
        assert!(slot_free(&reads, kind).await);
        Ok(())
    }

    #[tokio::test]
    async fn a_body_error_releases_unary_utxo_admission_while_the_body_is_kept()
    -> Result<(), Box<dyn std::error::Error>> {
        use http_body_util::{BodyExt as _, StreamBody};

        let reads = ForwardedReadLimit::default();
        let kind = ForwardedResponseKind::UtxoResponse;
        let mut held = take_every_slot(&reads, kind).await;
        let permit = UtxoResponsePermit {
            _permit: Arc::new(held.pop().ok_or("no response slot")?),
        };
        let failing = StreamBody::new(tokio_stream::iter([Err::<
            Frame<<Body as HttpBody>::Data>,
            Status,
        >(Status::internal(
            "encoding failed",
        ))]));
        let mut response = http::Response::new(Body::new(failing));
        response.extensions_mut().insert(permit);
        let mut body = reserve_utxo_response_body(response).into_body();

        assert!(!slot_free(&reads, kind).await);
        assert!(matches!(body.frame().await, Some(Err(_))));
        assert!(
            slot_free(&reads, kind).await,
            "a failed body kept its response slot"
        );
        drop(body);
        Ok(())
    }

    #[tokio::test]
    async fn a_stream_dropped_during_an_iteration_keeps_its_slot_until_the_iteration_ends()
    -> Result<(), Box<dyn std::error::Error>> {
        let reads = ForwardedReadLimit::default();
        let kind = ForwardedResponseKind::HistoryStream;
        let mut held = take_every_slot(&reads, kind).await;
        let stream = HistoryAdmission::new(held.pop().ok_or("no stream slot")?);
        let worker = stream.clone();

        let iteration = worker.reserve_evidence()?;
        drop(stream);
        assert!(
            !slot_free(&reads, kind).await,
            "a replacement entered while the dropped stream's iteration still ran"
        );
        drop(iteration);
        assert!(slot_free(&reads, kind).await);
        assert!(worker.reserve_evidence().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn an_idle_dropped_stream_frees_its_slot_at_once()
    -> Result<(), Box<dyn std::error::Error>> {
        let reads = ForwardedReadLimit::default();
        let kind = ForwardedResponseKind::HistoryStream;
        let mut held = take_every_slot(&reads, kind).await;
        let stream = HistoryAdmission::new(held.pop().ok_or("no stream slot")?);
        let _worker_waiting_for_demand = stream.clone();

        drop(stream);
        assert!(slot_free(&reads, kind).await);
        Ok(())
    }

    #[test]
    fn a_rate_limited_node_is_unavailable_with_its_own_reason() -> eyre::Result<()> {
        let status = node_status(SourceError::NodeRateLimited {
            operation: "getaddressutxos",
        });

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("NODE_RATE_LIMITED".to_owned())
        );
        let delay_ms = status
            .metadata()
            .get("grpc-retry-pushback-ms")
            .ok_or_else(|| eyre::eyre!("missing retry pushback"))?
            .to_str()?
            .parse::<i32>()?;
        assert!((500..=1500).contains(&delay_ms));
        Ok(())
    }

    fn test_mined_digest(index: u8) -> MinedTransactionDigest {
        MinedTransactionDigest {
            location: TransactionLocation::new(
                TransactionId::from_bytes([index; 32]),
                BlockHeight::new(1),
                zinder_core::BlockHash::from_bytes([0x42; 32]),
                u32::from(index),
            ),
            serialized_bytes_digest: zinder_canonical_facts::SerializedBytesDigest::from_bytes(
                [index; 32],
            ),
        }
    }

    #[test]
    fn history_prefetch_adapts_batch_size_and_bounds_buffered_bytes() {
        let mut prefetch = HistoryPrefetch::default();
        assert_eq!(prefetch.batch_size(), 1);

        // Small rows keep the full 32-transaction batch size.
        prefetch.buffer_outcomes(
            vec![test_mined_digest(0)],
            vec![Ok(Arc::from(vec![0xaa; 256]))],
            |_, _| {},
        );
        assert_eq!(prefetch.batch_size(), HISTORY_LOCATION_BATCH_SIZE);
        assert_eq!(
            prefetch.buffered.next().map(|row| row.data.len()),
            Some(256)
        );

        // Unexpected 1 MiB rows inside a 32-row batch cap buffered memory at 2 MiB
        // and defer the remaining digests in exact order.
        let one_mib = 1024 * 1024;
        let large_batch: Vec<_> = (1..=6).map(test_mined_digest).collect();
        let large_outcomes: Vec<_> = (1..=6).map(|i| Ok(Arc::from(vec![i; one_mib]))).collect();
        prefetch.buffer_outcomes(large_batch, large_outcomes, |_, _| {});
        assert_eq!(prefetch.buffered_bytes(), 2 * one_mib);
        assert_eq!(prefetch.batch_size(), 2);
        let first_two: Vec<_> = prefetch.buffered.by_ref().map(|row| row.data[0]).collect();
        assert_eq!(first_two, vec![1, 2]);
        assert_eq!(prefetch.overflow.len(), 4);

        // Next overflow batch takes at most 2 rows and preserves FIFO order.
        let next = prefetch.take_overflow_batch();
        assert_eq!(next.len(), 2);
        assert_eq!(next[0].location.tx_index_in_block, 3);
        assert_eq!(next[1].location.tx_index_in_block, 4);

        // A single transaction larger than 2 MiB shrinks batch_size to 1 while
        // still yielding that row for forward progress.
        let oversized = MAX_HISTORY_PREFETCH_BYTES + 1;
        prefetch.buffer_outcomes(
            vec![test_mined_digest(9), test_mined_digest(10)],
            vec![
                Ok(Arc::from(vec![9; oversized])),
                Ok(Arc::from(vec![10; oversized])),
            ],
            |_, _| {},
        );
        assert_eq!(prefetch.batch_size(), 1);
        assert_eq!(prefetch.buffered_bytes(), oversized);
        assert_eq!(
            prefetch
                .overflow
                .front()
                .map(|m| m.location.tx_index_in_block),
            Some(10)
        );
    }

    #[test]
    fn history_prefetch_preserves_overflow_order_across_capped_and_error_batches() {
        let mut prefetch = HistoryPrefetch::default();
        let one_mib = 1024 * 1024;
        prefetch.buffer_outcomes(
            (0..4).map(test_mined_digest).collect(),
            (0..4).map(|i| Ok(Arc::from(vec![i; one_mib]))).collect(),
            |_, _| {},
        );
        assert_eq!(prefetch.overflow.len(), 2);
        let buffered_ids: Vec<_> = prefetch.buffered.by_ref().map(|row| row.data[0]).collect();
        assert_eq!(buffered_ids, vec![0, 1]);

        // Drain 2 remaining items; error on index 3 clears overflow and records deferred_error.
        let next = prefetch.take_overflow_batch();
        assert_eq!(next.len(), 2);
        prefetch.buffer_outcomes(
            next,
            vec![
                Ok(Arc::from(vec![2; one_mib])),
                Err(ForwardedTransactionError::DigestMismatch),
            ],
            |_, _| {},
        );
        assert!(prefetch.overflow.is_empty());
        assert_eq!(prefetch.buffered.next().map(|row| row.data[0]), Some(2));
        assert!(prefetch.deferred_error.is_some());
    }
}
