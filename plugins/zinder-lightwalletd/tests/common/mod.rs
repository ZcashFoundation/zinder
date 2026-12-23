pub(crate) mod nullifier_parity;
pub(crate) mod verified_node;

pub(crate) mod canonical_control;
pub(crate) use canonical_control::{MutableCanonicalControl, writer_status_for_fence};

pub(crate) mod lookup_vectors;
pub(crate) mod wallet_handshake;
pub(crate) mod wire_diff;

/// The production mempool surface over the Regtest ingest control at
/// `endpoint`, admitted as the compatibility runtime admits it.
pub(crate) async fn admitted_mempool_surface(
    endpoint: &str,
) -> eyre::Result<std::sync::Arc<zinder_lightwalletd::IngestControlMempoolSurface>> {
    let ingest_control = zinder_query::AdmittedIngestControl::connect(
        endpoint,
        None,
        zinder_core::Network::ZcashRegtest,
    )
    .await?;
    Ok(std::sync::Arc::new(
        zinder_lightwalletd::IngestControlMempoolSurface::admitted(&ingest_control),
    ))
}

#[allow(
    dead_code,
    reason = "shared by integration and perf tests that serve canonical reads through light-wallet mode"
)]
pub(crate) fn light_wallet_adapter(
    slot: zinder_lightwalletd::CanonicalReaderSlot,
) -> eyre::Result<
    zinder_lightwalletd::LightwalletdGrpcAdapter<zinder_lightwalletd::NodeBackedLightWallet>,
> {
    use zinder_query::CanonicalReader as _;
    let network = slot.capture().chain_epoch().network;
    let node = zinder_source::ZebraJsonRpcSource::new(
        network,
        "http://127.0.0.1:9",
        zinder_source::NodeAuth::None,
        std::time::Duration::from_secs(1),
    )?;
    Ok(
        zinder_lightwalletd::LightwalletdGrpcAdapter::for_light_wallet(
            slot,
            node,
            zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
            zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
            zinder_query::ForwardedReadLimit::default(),
        ),
    )
}

/// Generates a `WalletQueryApi` implementation that delegates every required
/// and commonly overridden method to `&self.$field`, letting thin test
/// wrappers override only the specific hook(s) they exercise.
macro_rules! delegate_wallet_query_api {
    ($ty:ty, $field:tt $(, before_address_read = $before:ident)? $(; $($override_item:item)* )?) => {
        #[async_trait::async_trait]
        impl zinder_query::WalletQueryApi for $ty {
            fn subscribe_publications(&self) -> Option<tokio::sync::watch::Receiver<()>> {
                self.$field.subscribe_publications()
            }

            fn current_visible_tip_height(&self) -> Option<zinder_core::BlockHeight> {
                self.$field.current_visible_tip_height()
            }

            fn canonical_history_bounds(&self) -> Option<zinder_core::CanonicalHistoryBounds> {
                self.$field.canonical_history_bounds()
            }

            fn native_endpoint_capabilities(
                &self,
            ) -> &zinder_query::NativeWalletEndpointCapabilities {
                self.$field.native_endpoint_capabilities()
            }

            fn upstream_node_capabilities(&self) -> Option<zinder_query::UpstreamNodeCapabilities> {
                self.$field.upstream_node_capabilities()
            }

            async fn network_upgrade_schedule(
                &self,
            ) -> Result<zinder_query::NetworkUpgradeSchedule, zinder_query::QueryError> {
                self.$field.network_upgrade_schedule().await
            }

            async fn network_upgrade_activations(
                &self,
            ) -> Result<zinder_core::NetworkUpgradeActivations, zinder_query::QueryError> {
                self.$field.network_upgrade_activations().await
            }

            async fn served_network_upgrades(
                &self,
            ) -> Result<zinder_query::ServedNetworkUpgrades, zinder_query::QueryError> {
                self.$field.served_network_upgrades().await
            }

            async fn visible_tip_block(
                &self,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::VisibleTipBlock, zinder_query::QueryError> {
                self.$field.visible_tip_block(at_epoch_id).await
            }

            async fn hold_visible_tip_block(
                &self,
            ) -> Result<(zinder_query::VisibleTipBlock, zinder_query::ChainEpochHold), zinder_query::QueryError> {
                self.$field.hold_visible_tip_block().await
            }

            async fn served_tip_snapshot(
                &self,
            ) -> Result<zinder_query::ServedTipSnapshot, zinder_query::QueryError> {
                self.$field.served_tip_snapshot().await
            }

            async fn settled_tip_block(
                &self,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::SettledTipBlock, zinder_query::QueryError> {
                self.$field.settled_tip_block(at_epoch_id).await
            }

            async fn block_id_by_selector(
                &self,
                selector: zinder_core::BlockSelector,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::BlockIdAtEpoch, zinder_query::QueryError> {
                self.$field.block_id_by_selector(selector, at_epoch_id).await
            }

            async fn block_header_by_selector(
                &self,
                selector: zinder_core::BlockSelector,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::BlockHeaderAtEpoch, zinder_query::QueryError> {
                self.$field
                    .block_header_by_selector(selector, at_epoch_id)
                    .await
            }

            async fn compact_block_at(
                &self,
                height: zinder_core::BlockHeight,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::CompactBlockAtEpoch, zinder_query::QueryError> {
                self.$field.compact_block_at(height, at_epoch_id).await
            }

            async fn compact_blocks_in_range_up_to(
                &self,
                block_range: zinder_core::BlockHeightRange,
                order: zinder_store::HeightOrder,
                max_bytes: usize,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::CompactBlockRange, zinder_query::QueryError> {
                self.$field
                    .compact_blocks_in_range_up_to(block_range, order, max_bytes, at_epoch_id)
                    .await
            }

            async fn current_compact_blocks_in_range_up_to(
                &self,
                block_range: zinder_core::BlockHeightRange,
                order: zinder_store::HeightOrder,
                max_bytes: usize,
            ) -> Result<zinder_query::CompactBlockRangeRead, zinder_query::QueryError> {
                self.$field
                    .current_compact_blocks_in_range_up_to(block_range, order, max_bytes)
                    .await
            }

            async fn encoded_compact_block_range_up_to(
                &self,
                request: zinder_store::EncodedCompactBlockRangeRequest,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
                cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
            ) -> Result<Option<zinder_query::EncodedCompactBlockRangeRead>, zinder_query::QueryError> {
                self.$field
                    .encoded_compact_block_range_up_to(request, at_epoch_id, cancel)
                    .await
            }

            async fn full_block_at(
                &self,
                height: zinder_core::BlockHeight,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::FullBlock, zinder_query::QueryError> {
                self.$field.full_block_at(height, at_epoch_id).await
            }

            async fn full_blocks_in_range(
                &self,
                block_range: zinder_core::BlockHeightRange,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::FullBlockStream, zinder_query::QueryError> {
                self.$field
                    .full_blocks_in_range(block_range, at_epoch_id)
                    .await
            }

            async fn transaction(
                &self,
                transaction_id: zinder_core::TransactionId,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
                deadline: Option<tokio::time::Instant>,
            ) -> Result<zinder_query::TransactionStatus, zinder_query::QueryError> {
                self.$field
                    .transaction(transaction_id, at_epoch_id, deadline)
                    .await
            }

            async fn transparent_addresses_unspent_outputs(
                &self,
                addresses: Vec<zinder_core::TransparentLockHash>,
                start_height: zinder_core::BlockHeight,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::TransparentAddressUnspentOutputs, zinder_query::QueryError> {
                self.$field
                    .transparent_addresses_unspent_outputs(addresses, start_height, at_epoch_id)
                    .await
            }

            async fn transparent_address_unspent_outputs_on_demand(
                &self,
                request: zinder_query::TransparentAddressUnspentOutputsRequest,
                first_page_size: std::num::NonZeroU16,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::TransparentAddressUnspentOutputs, zinder_query::QueryError> {
                $(self.$before().await;)?
                self.$field
                    .transparent_address_unspent_outputs_on_demand(
                        request,
                        first_page_size,
                        at_epoch_id,
                    )
                    .await
            }

            async fn transparent_addresses_unspent_outputs_on_demand(
                &self,
                request: zinder_query::TransparentAddressesUnspentOutputsBatchRequest,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<Vec<zinder_query::TransparentAddressUnspentOutputs>, zinder_query::QueryError> {
                $(self.$before().await;)?
                self.$field
                    .transparent_addresses_unspent_outputs_on_demand(request, at_epoch_id)
                    .await
            }

            async fn transparent_address_tx_ids_in_range(
                &self,
                request: zinder_query::TransparentAddressTxIdsInRangeRequest,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::TransparentAddressTxIds, zinder_query::QueryError> {
                self.$field
                    .transparent_address_tx_ids_in_range(request, at_epoch_id)
                    .await
            }

            async fn transparent_outpoint_spend_status(
                &self,
                outpoints: Vec<zinder_core::TransparentOutPoint>,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::TransparentOutpointSpendStatuses, zinder_query::QueryError> {
                self.$field
                    .transparent_outpoint_spend_status(outpoints, at_epoch_id)
                    .await
            }

            async fn transparent_address_balance(
                &self,
                addresses: Vec<zinder_core::TransparentLockHash>,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_core::TransparentAddressBalance, zinder_query::QueryError> {
                $(self.$before().await;)?
                self.$field
                    .transparent_address_balance(addresses, at_epoch_id)
                    .await
            }

            async fn tree_state_at(
                &self,
                height: zinder_core::BlockHeight,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::TreeState, zinder_query::QueryError> {
                self.$field.tree_state_at(height, at_epoch_id).await
            }

            async fn latest_tree_state_checkpoint(
                &self,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::TreeState, zinder_query::QueryError> {
                self.$field
                    .latest_tree_state_checkpoint(at_epoch_id)
                    .await
            }

            async fn latest_tree_state_checkpoint_hex(
                &self,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::ServedTreeStateHex, zinder_query::QueryError> {
                self.$field
                    .latest_tree_state_checkpoint_hex(at_epoch_id)
                    .await
            }

            async fn subtree_roots(
                &self,
                subtree_root_range: zinder_core::SubtreeRootRange,
                at_epoch_id: Option<zinder_core::ChainEpochId>,
            ) -> Result<zinder_query::SubtreeRoots, zinder_query::QueryError> {
                self.$field
                    .subtree_roots(subtree_root_range, at_epoch_id)
                    .await
            }

            async fn chain_events(
                &self,
                from_cursor: Option<zinder_store::StreamCursorTokenV1>,
                family: zinder_store::ChainEventStreamFamily,
            ) -> Result<zinder_query::ChainEvents, zinder_query::QueryError> {
                self.$field.chain_events(from_cursor, family).await
            }

            async fn resolve_chain_events_start(
                &self,
                start: zinder_store::EventStreamStartPosition,
                requested_family: zinder_store::ChainEventStreamFamily,
            ) -> Result<zinder_store::ChainEventStreamResume, zinder_query::QueryError> {
                self.$field
                    .resolve_chain_events_start(start, requested_family)
                    .await
            }

            async fn broadcast_transaction(
                &self,
                raw_transaction: zinder_core::RawTransactionBytes,
            ) -> Result<zinder_core::TransactionBroadcastOutcome, zinder_query::QueryError> {
                self.$field.broadcast_transaction(raw_transaction).await
            }

            async fn standard_fee(
                &self,
            ) -> Result<zinder_core::StandardFee, zinder_query::QueryError> {
                self.$field.standard_fee().await
            }

            $($($override_item)*)?
        }
    };
}
pub(crate) use delegate_wallet_query_api;
