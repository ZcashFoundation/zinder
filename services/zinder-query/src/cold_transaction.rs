//! Bounded reads of mined transaction bytes from the verified primary node.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use zinder_core::TransactionLocation;
use zinder_source::ZebraJsonRpcSource;

use crate::{
    CanonicalReader, ForwardedReadKind, ForwardedReadLimit, MinedTransactionDigest, QueryError,
    node_broadcast::{LightWalletNodeVerification, ScheduleAgreement, VerificationTarget},
};

/// Reads mined transaction bytes the store omits from the primary node,
/// through the process's forwarded-read limit and its verified byte cache.
pub(crate) struct ColdTransactionSource {
    node: ZebraJsonRpcSource,
    verification: LightWalletNodeVerification,
    reads: ForwardedReadLimit,
    /// Whether the node last passed verification against the served chain
    /// and reported archive storage, so it can supply every historical body.
    archive_evidence: Arc<AtomicBool>,
}

impl ColdTransactionSource {
    pub(crate) fn new(node: ZebraJsonRpcSource, reads: ForwardedReadLimit) -> Self {
        Self {
            node,
            verification: LightWalletNodeVerification::default(),
            reads,
            archive_evidence: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Shares the flag [`Self::refresh_archive_evidence`] keeps current.
    pub(crate) fn archive_evidence(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.archive_evidence)
    }

    /// Records whether the node can supply every historical body now: it
    /// passes verification against the schedule and tip `reader` serves,
    /// then reports archive storage.
    ///
    /// The returned future holds no part of `reader`, so a caller can release
    /// the reader before the node calls. Every call goes through the node's
    /// verification view and never takes a forwarded-read slot, so foreground
    /// reads that hold every slot cannot make a healthy archive look
    /// unverified. Any answer short of a verified archive, a failed call
    /// included, clears the flag, so the evidence never outlives the node's
    /// last answer.
    pub(crate) fn refresh_archive_evidence(
        &self,
        reader: &dyn CanonicalReader,
    ) -> impl std::future::Future<Output = bool> + Send + '_ {
        let target = VerificationTarget::from_canonical(reader, ScheduleAgreement::ServedChain);
        async move {
            use zinder_source::BroadcastNodeProbe as _;

            let probe = self
                .node
                .verification_view()
                .unwrap_or_else(|| self.node.clone());
            let verified = match target {
                Ok(target) => {
                    self.verification
                        .verify_schedule_and_capabilities(&self.node, &target)
                        .await
                        .is_ok()
                        && matches!(
                            self.verification
                                .holds_block(&probe, target.served_tip())
                                .await,
                            Ok(true)
                        )
                }
                Err(_) => false,
            };
            let archive = verified
                && matches!(
                    zinder_source::NodeSource::fetch_storage_mode(&probe).await,
                    Ok(zinder_source::NodeStorageMode::Archive)
                );
            let previous = self.archive_evidence.swap(archive, Ordering::AcqRel);
            if previous != archive {
                tracing::info!(
                    target: "zinder::query",
                    event = "forwarded_transaction_bytes_evidence_changed",
                    archive,
                    "the node that supplies omitted transaction bodies changed its archive standing; wallet.read.transaction_bytes_v2 follows it"
                );
            }
            archive
        }
    }

    /// Checks the node's schedule again whenever the kept check for the pair
    /// `slot` serves ages, so mined-byte reads rarely wait on the node for
    /// it. It never returns.
    pub(crate) async fn keep_schedule_fresh(
        &self,
        slot: &crate::WalletServingPairSlot,
    ) -> std::convert::Infallible {
        self.verification
            .keep_schedule_fresh(&self.node, || {
                VerificationTarget::from_canonical(
                    slot.capture_ephemeral().canonical(),
                    ScheduleAgreement::ServedChain,
                )
                .ok()
            })
            .await
    }

    /// Returns the cached verified bytes of `mined` without contacting the node.
    pub(crate) fn cached(&self, mined: &MinedTransactionDigest) -> Option<std::sync::Arc<[u8]>> {
        self.reads.cached_transaction(mined)
    }

    /// Returns the most `History` node calls this source may run at once.
    pub(crate) fn history_max_concurrent(&self) -> usize {
        usize::try_from(self.reads.max_concurrent(ForwardedReadKind::History).get()).unwrap_or(1)
    }

    /// Returns the bytes the served chain mines at `location`, from the cache
    /// or verified against the node's containing block and the committed
    /// digest.
    pub(crate) async fn fetch(
        &self,
        reader: &dyn CanonicalReader,
        location: TransactionLocation,
    ) -> Result<Vec<u8>, QueryError> {
        self.fetch_with_kind(reader, location, ForwardedReadKind::Transaction)
            .await
    }

    /// Starts reading the bytes of `transaction_id` from the node while the
    /// caller resolves where the served chain mines it.
    ///
    /// Only when the node last passed verification as an archive that holds
    /// the served tip: otherwise a body read would likely fail or be refused,
    /// so no node call is made before the store has placed the transaction.
    pub(crate) fn prefetch(
        &self,
        transaction_id: zinder_core::TransactionId,
    ) -> Option<crate::TransactionBytesPrefetch> {
        if !self.archive_evidence.load(Ordering::Acquire) {
            return None;
        }
        self.reads.prefetch_transaction_bytes(
            &self.node,
            transaction_id,
            ForwardedReadKind::Transaction,
            self.reads.deadline(),
        )
    }

    /// Returns the verified mined bytes at `location` charged to `kind`.
    pub(crate) async fn fetch_with_kind(
        &self,
        reader: &dyn CanonicalReader,
        location: TransactionLocation,
        kind: ForwardedReadKind,
    ) -> Result<Vec<u8>, QueryError> {
        self.fetch_verified(reader, location, kind, None).await
    }

    /// Returns [`Self::fetch`], serving the bytes `prefetch` read when they
    /// match the digest the served chain committed at `location`.
    pub(crate) async fn fetch_after_prefetch(
        &self,
        reader: &dyn CanonicalReader,
        location: TransactionLocation,
        prefetch: crate::TransactionBytesPrefetch,
    ) -> Result<Vec<u8>, QueryError> {
        self.fetch_verified(
            reader,
            location,
            ForwardedReadKind::Transaction,
            Some(prefetch),
        )
        .await
    }

    async fn fetch_verified(
        &self,
        reader: &dyn CanonicalReader,
        location: TransactionLocation,
        kind: ForwardedReadKind,
        prefetch: Option<crate::TransactionBytesPrefetch>,
    ) -> Result<Vec<u8>, QueryError> {
        let mined = MinedTransactionDigest::from_location(location)?;
        if let Some(bytes) = self.reads.cached_transaction(&mined) {
            return Ok(bytes.to_vec());
        }
        let deadline = self.reads.deadline();
        let target = VerificationTarget::from_canonical(reader, ScheduleAgreement::ServedChain)
            .map_err(QueryError::Node)?;
        // The node reports the block that mines the transaction, and the bytes
        // must match the digest the served chain committed, so the reply binds
        // itself to the served view without a separate tip check.
        self.verification
            .verify_schedule_and_capabilities(&self.node, &target)
            .await
            .map_err(QueryError::Node)?;
        let bytes = match prefetch {
            Some(prefetch) => {
                self.reads
                    .mined_transaction_bytes_after_prefetch(&self.node, mined, deadline, prefetch)
                    .await?
            }
            None => {
                self.reads
                    .mined_transaction_bytes(&self.node, mined, kind, deadline)
                    .await?
            }
        };
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node_broadcast::AdmittedTipCheck;

    use std::{sync::Arc, time::Duration};

    use eyre::{Result, eyre};
    use parking_lot::{Condvar, Mutex};
    use serde_json::json;
    use tokio::{sync::mpsc, task::JoinSet, time::timeout};
    use zinder_core::{
        BlockHeight, BlockId, Network, NetworkUpgradeActivations, SerializedBytesDigest,
        TransactionId,
        wire::{encode_branch_id_hex, encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex},
    };
    use zinder_source::NodeAuth;
    use zinder_testkit::{
        ChainFixture, JsonRpcStub, JsonRpcTestServer, RpcReply, WalletServingStoreFixture, method,
        sample_regtest_upgrade_activations,
    };

    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "one scenario walks admission, queueing, refusal, cancellation, and caching in order"
    )]
    async fn cold_fetches_beyond_the_share_queue_and_a_cancelled_slot_goes_to_the_oldest()
    -> Result<()> {
        let (_store, reader, schedule) = cold_fetch_fixture()?;
        let tip = reader.event_fence().visible_tip();
        let location = |byte| TransactionLocation {
            serialized_bytes_sha256: Some(
                SerializedBytesDigest::from_serialized_bytes(&[0x55]).as_bytes(),
            ),
            ..TransactionLocation::new(
                TransactionId::from_bytes([byte; 32]),
                tip.height,
                tip.hash,
                0,
            )
        };
        let replacement = location(9);
        let replacement_txid = encode_rpc_transaction_id_hex(replacement.transaction_id);
        let (entered, mut calls) = mpsc::unbounded_channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let stub =
            blocked_transaction_stub(tip, replacement_txid.clone(), entered, Arc::clone(&gate));
        let node = cold_fetch_node(&schedule, tip, stub)?;
        // Four node-call slots give transaction lookups a cap of two and, at
        // one waiter per slot, two waiting places.
        let limit = ForwardedReadLimit::new(crate::ForwardedReadConfig::resolve(
            Some(4),
            Some(10_000),
            Some(1),
            None,
        )?);
        let source = Arc::new(ColdTransactionSource::new(
            ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(20),
            )?,
            limit.clone(),
        ));
        let counts = || limit.node_call_counts(ForwardedReadKind::Transaction);
        let settle = |expected| async move {
            timeout(Duration::from_secs(5), async {
                while counts() != expected {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .map_err(|_| eyre!("transaction slots never reached {expected:?}"))
        };
        let mut misses = JoinSet::new();
        let mut spawn_miss = |byte| {
            let (source, reader, location) = (source.clone(), reader.clone(), location(byte));
            misses.spawn(async move { source.fetch(reader.as_ref(), location).await })
        };
        let first = spawn_miss(0);
        spawn_miss(1);
        for _ in 0..2 {
            timeout(Duration::from_secs(10), calls.recv())
                .await?
                .ok_or_else(|| eyre!("node never received the cold request"))?;
        }
        spawn_miss(2);
        settle((2, 1)).await?;
        spawn_miss(3);
        settle((2, 2)).await?;

        let excess = timeout(
            Duration::from_secs(5),
            source.fetch(reader.as_ref(), location(4)),
        )
        .await?;
        assert!(
            matches!(
                excess,
                Err(QueryError::ForwardedReadLimitReached {
                    kind: "transaction",
                    max_concurrent: 2
                })
            ),
            "{excess:?}"
        );
        assert_eq!(calls.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        first.abort();
        assert!(matches!(misses.join_next().await, Some(Err(error)) if error.is_cancelled()));
        assert_eq!(
            timeout(Duration::from_secs(5), calls.recv()).await?,
            Some(encode_rpc_transaction_id_hex(location(2).transaction_id)),
            "the freed slot did not go to the oldest waiting miss"
        );

        let (released, ready) = &*gate;
        *released.lock() = true;
        ready.notify_all();
        while let Some(reply) = misses.join_next().await {
            assert_eq!(reply??, [0x55]);
        }
        assert_eq!(
            calls.try_recv()?,
            encode_rpc_transaction_id_hex(location(3).transaction_id)
        );
        assert_eq!(
            timeout(
                Duration::from_secs(5),
                source.fetch(reader.as_ref(), replacement)
            )
            .await??,
            [0x55]
        );
        assert_eq!(calls.try_recv()?, replacement_txid);
        assert_eq!(
            source.fetch(reader.as_ref(), replacement).await?,
            [0x55],
            "a cached transaction was refetched"
        );
        assert_eq!(calls.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        assert_eq!(counts(), (0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn revoking_the_pair_releases_a_transaction_stalled_at_the_node() -> Result<()> {
        use crate::{
            OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi,
            WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
        };
        use zinder_store::RawBlobRetention;
        use zinder_testkit::FixtureTransactionRows;

        let schedule = verified_node_schedule()?;
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(1);
        let block = chain
            .blocks()
            .first()
            .ok_or_else(|| eyre!("missing fixture block"))?;
        let id = TransactionId::from_bytes([0x55; 32]);
        let rows = FixtureTransactionRows::coinbase(id, block.height, block.hash, vec![0x55]);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain.with_transaction_rows(rows), &schedule)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let epoch = pair.canonical_fence().chain_epoch_id();
        let (entered, mut calls) = mpsc::unbounded_channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let tip = pair.canonical_fence().visible_tip();
        let stub = blocked_transaction_stub(tip, String::new(), entered, Arc::clone(&gate));
        let node = cold_fetch_node(&schedule, tip, stub)?;
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(20),
        )?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::clone(&pair),
        ))
        .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
        .with_verified_cold_transactions(crate::ForwardedReadLimit::default());
        let idle_owners = Arc::strong_count(&pair);
        let mut requests = JoinSet::new();
        let stalled_query = query.clone();
        requests.spawn(async move { stalled_query.transaction(id, Some(epoch), None).await });
        assert_eq!(
            timeout(Duration::from_secs(5), calls.recv()).await?,
            Some(encode_rpc_transaction_id_hex(id)),
        );
        assert!(Arc::strong_count(&pair) > idle_owners);

        assert!(pair.revoke_reads());
        let result = timeout(Duration::from_secs(2), requests.join_next()).await;
        // The stub stays blocked until the query has returned or the test deadline expires.
        let (released, ready) = &*gate;
        *released.lock() = true;
        ready.notify_all();

        let failure = result?.ok_or_else(|| eyre!("cold read task disappeared"))??;
        assert!(
            matches!(failure, Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch),
            "unexpected transaction response: {failure:?}",
        );
        assert_eq!(Arc::strong_count(&pair), idle_owners);
        assert!(matches!(
            query.transaction(id, Some(epoch), None).await,
            Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch
        ));
        assert_eq!(calls.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        Ok(())
    }

    /// A body a pruned node dropped is unavailable, never absent.
    ///
    /// The store still locates the mined transaction, and the node answers
    /// as it does for an unknown one, so the lookup fails with the typed body
    /// unavailability.
    #[tokio::test]
    async fn a_body_the_pruned_node_dropped_is_unavailable_not_absent() -> Result<()> {
        use crate::{
            OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi,
            WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
        };
        use zinder_store::RawBlobRetention;
        use zinder_testkit::FixtureTransactionRows;

        let schedule = verified_node_schedule()?;
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(1);
        let block = chain
            .blocks()
            .first()
            .ok_or_else(|| eyre!("missing fixture block"))?;
        let id = TransactionId::from_bytes([0x55; 32]);
        let mined_height = block.height;
        let rows = FixtureTransactionRows::coinbase(id, block.height, block.hash, vec![0x55]);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain.with_transaction_rows(rows), &schedule)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let epoch = pair.canonical_fence().chain_epoch_id();
        let tip = pair.canonical_fence().visible_tip();
        let node = cold_fetch_node(
            &schedule,
            tip,
            method("getrawtransaction").reply_with(|_| {
                RpcReply::error_with_code(-5, "Transaction not found in mempool or best chain")
            }),
        )?;
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(20),
        )?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair))
            .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
            .with_verified_cold_transactions(crate::ForwardedReadLimit::default());

        let lookup = query.transaction(id, Some(epoch), None).await;

        assert!(
            matches!(
                lookup,
                Err(QueryError::TransactionBodyUnavailable { transaction_id, block_height })
                    if transaction_id == id && block_height == mined_height
            ),
            "{lookup:?}"
        );
        Ok(())
    }

    type LeanQuery =
        crate::WalletServingQuery<Option<crate::OrderedBroadcaster<ZebraJsonRpcSource>>>;

    /// What [`prefetch_query`] builds: the store that must outlive the query,
    /// the query, its node, and the mined transaction's id and epoch.
    struct PrefetchQuery {
        _store: WalletServingStoreFixture,
        query: LeanQuery,
        node: JsonRpcTestServer,
        id: TransactionId,
        epoch: zinder_core::ChainEpochId,
    }

    /// A lean query whose node answers `getrawtransaction` with `fetch`, and
    /// the id and height of the one mined transaction its store indexes with
    /// the bytes `[0x55]`.
    async fn prefetch_query(fetch: impl FnOnce(BlockId) -> JsonRpcStub) -> Result<PrefetchQuery> {
        use crate::{
            OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
            WalletServingQuery, WalletServingReadPair,
        };
        use zinder_store::RawBlobRetention;
        use zinder_testkit::FixtureTransactionRows;

        let schedule = verified_node_schedule()?;
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(1);
        let block = chain
            .blocks()
            .first()
            .ok_or_else(|| eyre!("missing fixture block"))?;
        let id = TransactionId::from_bytes([0x55; 32]);
        let rows = FixtureTransactionRows::coinbase(id, block.height, block.hash, vec![0x55]);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain.with_transaction_rows(rows), &schedule)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let epoch = pair.canonical_fence().chain_epoch_id();
        let tip = pair.canonical_fence().visible_tip();
        let node = cold_fetch_node_reporting(
            &schedule,
            tip,
            fetch(tip),
            json!({"blocks": tip.height.value(), "pruned": false}),
        )?;
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(20),
        )?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair))
            .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
            .with_verified_cold_transactions(crate::ForwardedReadLimit::default());
        // The readiness probe keeps this standing current; only a verified
        // archive gets a body read before its lookup.
        assert!(query.refresh_transaction_byte_evidence().await);
        Ok(PrefetchQuery {
            _store: store,
            query,
            node,
            id,
            epoch,
        })
    }

    /// Replies to `getrawtransaction` with `raw_hex` for a non-verbose read
    /// and with the block `tip` mines and `verbose_hex` for a verbose read.
    fn raw_and_verbose_transaction_stub(
        tip: BlockId,
        raw_hex: &'static str,
        verbose_hex: &'static str,
    ) -> JsonRpcStub {
        method("getrawtransaction").reply_with(move |params| {
            if params[1] == json!(0) {
                return RpcReply::result(json!(raw_hex));
            }
            RpcReply::result(json!({
                "txid": params[0], "hex": verbose_hex, "height": tip.height.value(),
                "blockhash": encode_rpc_block_hash_hex(tip.hash),
            }))
        })
    }

    fn mined_body(lookup: &crate::TransactionStatus) -> Option<&[u8]> {
        if let zinder_core::TxStatus::Mined(mined) = &lookup.status {
            mined.raw_transaction_bytes.as_deref()
        } else {
            None
        }
    }

    #[tokio::test]
    async fn a_prefetched_body_with_the_committed_digest_is_served_without_another_read()
    -> Result<()> {
        use crate::WalletQueryApi as _;

        let PrefetchQuery {
            query,
            node,
            id,
            epoch,
            ..
        } = prefetch_query(|tip| raw_and_verbose_transaction_stub(tip, "55", "55")).await?;

        let lookup = query.transaction(id, Some(epoch), None).await?;

        assert_eq!(mined_body(&lookup), Some(&[0x55_u8][..]));
        let reads = node.requests_for("getrawtransaction")?;
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].params[1], json!(0));
        Ok(())
    }

    #[tokio::test]
    async fn a_prefetched_body_with_another_digest_is_dropped_for_a_verified_read() -> Result<()> {
        use crate::WalletQueryApi as _;

        let PrefetchQuery {
            query,
            node,
            id,
            epoch,
            ..
        } = prefetch_query(|tip| raw_and_verbose_transaction_stub(tip, "66", "55")).await?;

        let lookup = query.transaction(id, Some(epoch), None).await?;

        assert_eq!(mined_body(&lookup), Some(&[0x55_u8][..]));
        let verbosities: Vec<_> = node
            .requests_for("getrawtransaction")?
            .into_iter()
            .map(|request| request.params[1].clone())
            .collect();
        assert_eq!(verbosities, [json!(0), json!(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn a_lookup_the_store_cannot_place_serves_no_prefetched_body() -> Result<()> {
        use crate::WalletQueryApi as _;

        // The node stays up, so the early read for the unknown id succeeds
        // and its bytes must still not be served.
        let PrefetchQuery {
            query,
            node: _node,
            epoch,
            ..
        } = prefetch_query(|tip| raw_and_verbose_transaction_stub(tip, "55", "55")).await?;

        let lookup = query
            .transaction(TransactionId::from_bytes([0x77; 32]), Some(epoch), None)
            .await?;

        assert!(
            matches!(lookup.status, zinder_core::TxStatus::NotFound),
            "{lookup:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn revoking_the_pair_releases_ordered_transactions_stalled_at_the_node() -> Result<()> {
        use crate::{
            OrderedBroadcaster, WalletQueryApi as _, WalletServingPairSlot, WalletServingQuery,
        };
        use futures_util::stream::{FuturesOrdered, StreamExt as _};

        let (_store, pair, schedule, ids) = multi_tx_cold_pair_fixture(12)?;
        let epoch = pair.canonical_fence().chain_epoch_id();
        let (entered, mut calls) = mpsc::unbounded_channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let tip = pair.canonical_fence().visible_tip();
        let node = cold_fetch_node(
            &schedule,
            tip,
            blocked_transaction_stub(tip, String::new(), entered, Arc::clone(&gate)),
        )?;
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(20),
        )?;
        let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
            Arc::clone(&pair),
        ))
        .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
        .with_verified_cold_transactions(crate::ForwardedReadLimit::default());
        let idle_owners = Arc::strong_count(&pair);

        let mut ordered = query.transactions_in_order(ids, Some(epoch)).await?;
        assert_eq!(Arc::strong_count(&pair), idle_owners);
        let mut in_flight: FuturesOrdered<_> = ordered.next_batch(4).await.into_iter().collect();
        let mut window_task = tokio::spawn(async move { in_flight.next().await });
        for _ in 0..4 {
            assert!(
                timeout(Duration::from_secs(5), calls.recv())
                    .await?
                    .is_some()
            );
        }
        assert!(Arc::strong_count(&pair) > idle_owners);

        assert!(pair.revoke_reads());
        let first_aborted = timeout(Duration::from_secs(2), &mut window_task)
            .await?
            .map_err(|join_err| eyre!("window task panicked: {join_err}"))?;
        drop(window_task);
        let (released, ready) = &*gate;
        *released.lock() = true;
        ready.notify_all();

        assert!(matches!(
            first_aborted,
            Some(Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id })) if chain_epoch_id == epoch
        ));
        assert_eq!(Arc::strong_count(&pair), idle_owners);
        let after_revoke = ordered
            .next_batch(4)
            .await
            .into_iter()
            .next()
            .ok_or_else(|| eyre!("expected revoked sentinel"))?
            .await;
        assert!(matches!(
            after_revoke,
            Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch
        ));
        assert!(!ordered.has_remaining());
        Ok(())
    }

    fn multi_tx_cold_pair_fixture(
        count: u8,
    ) -> Result<(
        WalletServingStoreFixture,
        Arc<crate::WalletServingReadPair>,
        NetworkUpgradeActivations,
        Vec<TransactionId>,
    )> {
        use crate::{RocksDbCanonicalReader, RocksDbWalletReader, WalletServingReadPair};
        use zinder_store::RawBlobRetention;
        use zinder_testkit::FixtureTransactionRows;

        let schedule = verified_node_schedule()?;
        let mut chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(1);
        let block = chain
            .blocks()
            .first()
            .ok_or_else(|| eyre!("missing fixture block"))?
            .clone();
        let ids: Vec<TransactionId> = (0..count)
            .map(|idx| TransactionId::from_bytes([idx.saturating_add(1); 32]))
            .collect();
        for (tx_idx, id) in ids.iter().copied().enumerate() {
            chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                id,
                block.height,
                block.hash,
                u32::try_from(tx_idx.saturating_add(1))?,
                vec![0x55],
            ));
        }
        let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((store, pair, schedule, ids))
    }

    fn cold_fetch_fixture() -> Result<(
        WalletServingStoreFixture,
        Arc<crate::RocksDbCanonicalReader>,
        NetworkUpgradeActivations,
    )> {
        let schedule = verified_node_schedule()?;
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
        let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
        let reader = Arc::new(crate::RocksDbCanonicalReader::new(store.take_readers()?.0)?);
        Ok((store, reader, schedule))
    }

    fn verified_node_schedule() -> Result<NetworkUpgradeActivations> {
        Ok(NetworkUpgradeActivations::new(
            Network::ZcashRegtest,
            sample_regtest_upgrade_activations()
                .activations()
                .iter()
                .zip(1..)
                .map(
                    |(activation, height)| zinder_core::NetworkUpgradeActivation {
                        activation_height: BlockHeight::new(height),
                        ..activation.clone()
                    },
                )
                .collect(),
        )?)
    }

    fn blocked_transaction_stub(
        tip: BlockId,
        replacement_txid: String,
        entered: mpsc::UnboundedSender<String>,
        node_gate: Arc<(Mutex<bool>, Condvar)>,
    ) -> JsonRpcStub {
        method("getrawtransaction").reply_with(move |params| {
            // The stub server records the request only after the reply handler returns.
            let _ = entered.send(params[0].as_str().unwrap_or_default().to_owned());
            if params[0] != replacement_txid {
                let (released, ready) = &*node_gate;
                let mut released = released.lock();
                ready.wait_while_for(
                    &mut released,
                    |released| !*released,
                    Duration::from_secs(20),
                );
                if !*released {
                    return RpcReply::error("cold fetch fixture timed out");
                }
            }
            RpcReply::result(json!({
                "txid": params[0], "hex": "55", "height": tip.height.value(),
                "blockhash": encode_rpc_block_hash_hex(tip.hash),
            }))
        })
    }

    fn cold_fetch_node(
        schedule: &NetworkUpgradeActivations,
        tip: BlockId,
        fetch: JsonRpcStub,
    ) -> Result<JsonRpcTestServer> {
        cold_fetch_node_reporting(schedule, tip, fetch, json!({}))
    }

    /// [`cold_fetch_node`] whose `getblockchaininfo` also carries `storage`.
    fn cold_fetch_node_reporting(
        schedule: &NetworkUpgradeActivations,
        tip: BlockId,
        fetch: JsonRpcStub,
        storage: serde_json::Value,
    ) -> Result<JsonRpcTestServer> {
        let upgrades: serde_json::Map<_, _> = schedule
            .activations()
            .iter()
            .map(|activation| {
                (
                    encode_branch_id_hex(activation.branch_id),
                    json!({"name": activation.name, "status": "active",
                    "activationheight": activation.activation_height.value()}),
                )
            })
            .collect();
        JsonRpcTestServer::start([
            method("rpc.discover").reply_with(|_| {
                RpcReply::result(json!({"methods": [{"name": "sendrawtransaction"}]}))
            }),
            method("getblockchaininfo").reply_with(move |_| {
                let mut blockchain_info = json!({"upgrades": upgrades});
                if let (Some(fields), Some(storage)) =
                    (blockchain_info.as_object_mut(), storage.as_object())
                {
                    fields.extend(storage.clone());
                }
                RpcReply::result(blockchain_info)
            }),
            method("getblockhash")
                .reply_with(move |_| RpcReply::result(json!(encode_rpc_block_hash_hex(tip.hash)))),
            fetch,
        ])
    }

    /// Foreground reads that hold every transaction slot do not withdraw
    /// transaction-byte support from a healthy archive.
    ///
    /// The evidence refresh calls the node through its verification view, so
    /// it never waits on, or is refused by, the forwarded-read budget.
    #[tokio::test]
    async fn saturated_transaction_reads_leave_archive_evidence_standing() -> Result<()> {
        let (_store, reader, schedule) = cold_fetch_fixture()?;
        let tip = reader.event_fence().visible_tip();
        let (entered, mut calls) = mpsc::unbounded_channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let stub = blocked_transaction_stub(tip, String::new(), entered, Arc::clone(&gate));
        let node =
            cold_fetch_node_reporting(&schedule, tip, stub, json!({"blocks": 1, "pruned": false}))?;
        // Two node-call slots give transaction lookups one slot and, at one
        // waiter per slot, one waiting place; the wait is 50 ms.
        let limit = ForwardedReadLimit::new(crate::ForwardedReadConfig::resolve(
            Some(2),
            Some(50),
            Some(1),
            None,
        )?);
        let source = Arc::new(ColdTransactionSource::new(
            ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(20),
            )?,
            limit.clone(),
        ));
        assert!(source.refresh_archive_evidence(reader.as_ref()).await);
        let location = TransactionLocation {
            serialized_bytes_sha256: Some(
                SerializedBytesDigest::from_serialized_bytes(&[0x55]).as_bytes(),
            ),
            ..TransactionLocation::new(
                TransactionId::from_bytes([0x21; 32]),
                tip.height,
                tip.hash,
                0,
            )
        };
        let stalled = {
            let (source, reader) = (Arc::clone(&source), Arc::clone(&reader));
            tokio::spawn(async move { source.fetch(reader.as_ref(), location).await })
        };
        timeout(Duration::from_secs(10), calls.recv())
            .await?
            .ok_or_else(|| eyre!("node never received the stalled read"))?;
        assert_eq!(limit.node_call_counts(ForwardedReadKind::Transaction).0, 1);

        let still_archive = source.refresh_archive_evidence(reader.as_ref()).await;

        let (released, ready) = &*gate;
        *released.lock() = true;
        ready.notify_all();
        stalled.await??;
        assert!(
            still_archive,
            "saturated reads withdrew the archive evidence"
        );
        assert!(source.archive_evidence().load(Ordering::Acquire));
        Ok(())
    }

    #[tokio::test]
    async fn admitted_tip_check_waits_for_the_forwarding_budget_and_coalesces() -> Result<()> {
        let (_store, reader, schedule) = cold_fetch_fixture()?;
        let tip = reader.event_fence().visible_tip();
        let mined_loc = TransactionLocation {
            serialized_bytes_sha256: Some(
                SerializedBytesDigest::from_serialized_bytes(&[0x55]).as_bytes(),
            ),
            ..TransactionLocation::new(
                TransactionId::from_bytes([0x11; 32]),
                tip.height,
                tip.hash,
                0,
            )
        };
        let (entered, mut calls) = mpsc::unbounded_channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let stub = blocked_transaction_stub(tip, String::new(), entered, Arc::clone(&gate));
        let node = cold_fetch_node(&schedule, tip, stub)?;
        let limit = ForwardedReadLimit::new(crate::ForwardedReadConfig::resolve(
            Some(1),
            Some(50),
            Some(1),
            None,
        )?);
        let source = Arc::new(ColdTransactionSource::new(
            ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(20),
            )?,
            limit.clone(),
        ));

        let mined_task = tokio::spawn({
            let (source, reader) = (Arc::clone(&source), Arc::clone(&reader));
            async move { source.fetch(reader.as_ref(), mined_loc).await }
        });
        assert!(
            timeout(Duration::from_secs(5), calls.recv())
                .await?
                .is_some()
        );
        assert!(node.requests_for("getblockhash")?.is_empty());

        let check = || {
            source.verification.holds_block_admitted(
                &source.node,
                tip,
                AdmittedTipCheck {
                    limit: &limit,
                    kind: ForwardedReadKind::Transaction,
                    deadline: limit.deadline(),
                },
            )
        };
        let refused = check().await;
        assert!(
            matches!(
                refused,
                Err(QueryError::ForwardedReadLimitReached {
                    kind: "transaction",
                    max_concurrent: 1
                })
            ),
            "{refused:?}"
        );
        assert!(
            node.requests_for("getblockhash")?.is_empty(),
            "admitted tip check bypassed the forwarding budget"
        );

        let (released, ready) = &*gate;
        *released.lock() = true;
        ready.notify_all();
        assert_eq!(mined_task.await??, [0x55]);

        let (a, b) = tokio::join!(check(), check());
        assert!(a? && b?);
        assert_eq!(node.requests_for("getblockhash")?.len(), 1);
        assert_eq!(
            limit.node_call_counts(ForwardedReadKind::Transaction),
            (0, 0)
        );
        Ok(())
    }

    #[test]
    fn missing_indexed_digest_is_data_loss() {
        let location = TransactionLocation::new(
            TransactionId::from_bytes([1; 32]),
            zinder_core::BlockHeight::new(1),
            zinder_core::BlockHash::from_bytes([2; 32]),
            0,
        );
        assert!(matches!(
            MinedTransactionDigest::from_location(location),
            Err(error) if crate::status_from_query_error(&error).code() == tonic::Code::DataLoss
        ));
    }
}
