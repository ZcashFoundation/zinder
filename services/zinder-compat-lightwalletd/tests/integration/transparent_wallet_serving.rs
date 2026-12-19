#![allow(
    missing_docs,
    reason = "Integration test names describe the production compatibility contract under test."
)]

mod compact_post_quantum;
mod post_quantum;
mod retention;

use std::{
    collections::HashSet,
    num::{NonZeroU8, NonZeroU16, NonZeroU32, NonZeroU64},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use prost::Message as _;
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::{Stream as _, StreamExt as _, wrappers::TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, transport::Server};
use tonic_types::StatusExt as _;
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_compat_lightwalletd::{
    DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS, LightwalletdAdmissionError, LightwalletdGrpcAdapter,
    LightwalletdResponseLimits,
};
use zinder_core::{
    BlockBlobArtifact, BlockHeaderArtifact, BlockHeight, BlockHeightRange, CompactBlock,
    ConsensusBranchId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
    SubtreeRootArtifact, SubtreeRootRange, TransactionId, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentOutputFact, TransparentUnspentOutput,
    wire::encode_branch_id_hex,
};
use zinder_proto::{
    compat::lightwalletd::{
        self, compact_tx_streamer_client::CompactTxStreamerClient,
        compact_tx_streamer_server::CompactTxStreamer,
    },
    v1::ingest::canonical_control_server::CanonicalControlServer,
};
use zinder_query::{
    CanonicalReader, EpochPinRetention, IndexedTransaction, RocksDbCanonicalReader,
    RocksDbWalletReader, SpendStatusReadEnd, StorageReadError,
    TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE, WalletProjectionReader, WalletServingPairConfig,
    WalletServingPairPublisher, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
    WalletServingReadiness,
};
use zinder_runtime::{Readiness, ReadinessCause, ReadinessState, TrafficReadinessInterceptor};
use zinder_store::{
    CanonicalEventFence, CanonicalEventHistoryRequest, CanonicalStoreRequirements,
    ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume, EventStreamStartPosition,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
    ServedTreeState,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    UNDECODABLE_TEST_BRANCH_ID, WalletServingStoreFixture, chain_mining_at_height_one,
    check_upgrade_park_refusal, sample_regtest_upgrade_activations,
};
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletBuildOutcome, build_wallet_from_canonical,
};

use crate::common::{MutableCanonicalControl, writer_status_for_fence};

type WalletServingAdapter = LightwalletdGrpcAdapter<WalletServingQuery<()>>;

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "One production-pair scenario keeps the list, stream, floor, cap, txid round trip, and support-signal assertions causally connected."
)]
async fn production_pair_serves_transparent_utxo_contract_and_support_signal() -> eyre::Result<()> {
    let address_a = transparent_address(0x11);
    let address_b = transparent_address(0x22);
    let primary_address_text = address_a.to_string();
    let secondary_address_text = address_b.to_string();
    let script_a = address_a.script().as_raw_bytes().to_vec();
    let script_b = address_b.script().as_raw_bytes().to_vec();
    let before_floor_id = TransactionId::from_bytes([0x10; 32]);
    let at_floor_id = TransactionId::from_bytes([0x20; 32]);
    let other_first_id = TransactionId::from_bytes([0x30; 32]);
    let other_second_id = TransactionId::from_bytes([0x40; 32]);
    let at_floor_transaction_bytes = b"production-utxo-round-trip".to_vec();
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    let block_one = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre::eyre!("UTXO fixture must include block 1"))?
        .clone();
    let block_two = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre::eyre!("UTXO fixture must include block 2"))?
        .clone();
    let chain = chain
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            before_floor_id,
            block_one.height,
            block_one.hash,
            0,
            b"before-floor".to_vec(),
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            at_floor_id,
            block_two.height,
            block_two.hash,
            0,
            at_floor_transaction_bytes.clone(),
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            other_first_id,
            block_two.height,
            block_two.hash,
            1,
            b"other-first".to_vec(),
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            other_second_id,
            block_two.height,
            block_two.hash,
            2,
            b"other-second".to_vec(),
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script_a.clone(),
            TransparentOutPoint::new(before_floor_id, 0),
            10,
            block_one.height,
            block_one.hash,
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script_a,
            TransparentOutPoint::new(at_floor_id, 0),
            20,
            block_two.height,
            block_two.hash,
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script_b.clone(),
            TransparentOutPoint::new(other_first_id, 0),
            30,
            block_two.height,
            block_two.hash,
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script_b,
            TransparentOutPoint::new(other_second_id, 0),
            40,
            block_two.height,
            block_two.hash,
        ));
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;

    let all_request = lightwalletd::GetAddressUtxosArg {
        addresses: vec![primary_address_text.clone()],
        start_height: 1,
        max_entries: 10,
    };
    let list = adapter
        .get_address_utxos(Request::new(all_request.clone()))
        .await?
        .into_inner();
    let stream = adapter
        .get_address_utxos_stream(Request::new(all_request))
        .await?
        .into_inner();
    let streamed = collect_stream(stream).await?;
    assert_eq!(list.address_utxos, streamed);
    assert_eq!(streamed.len(), 2);

    let floor_response = adapter
        .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
            addresses: vec![primary_address_text.clone()],
            start_height: 2,
            max_entries: 10,
        }))
        .await?
        .into_inner();
    assert_eq!(floor_response.address_utxos.len(), 1);
    let floor_utxo = floor_response
        .address_utxos
        .first()
        .ok_or_else(|| eyre::eyre!("start-height floor must retain one UTXO"))?;
    assert_eq!(floor_utxo.height, 2);
    assert_eq!(floor_utxo.txid, at_floor_id.as_bytes());

    let capped = adapter
        .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
            addresses: vec![primary_address_text, secondary_address_text],
            start_height: 1,
            max_entries: 2,
        }))
        .await?
        .into_inner();
    assert_eq!(capped.address_utxos.len(), 1);

    let transaction = adapter
        .get_transaction(Request::new(lightwalletd::TxFilter {
            block: None,
            index: 0,
            hash: floor_utxo.txid.clone(),
        }))
        .await?
        .into_inner();
    assert_eq!(transaction.height, 2);
    assert_eq!(transaction.data, at_floor_transaction_bytes);

    let info = adapter
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert!(info.taddr_support);
    Ok(())
}

/// A store built with the pre-NU7 table serves the NU7 schedule its writer
/// admitted later: NU7 is the next pending upgrade below its activation
/// height and the active branch from that height on.
#[tokio::test]
async fn lightd_info_reports_the_writer_admitted_upgrade_across_its_activation() -> eyre::Result<()>
{
    let startup_activations = Arc::new(pre_nu7_activations()?);
    let nu7_branch_id = ConsensusBranchId::new(0x7719_0ad9);
    let nu7_height = BlockHeight::new(4);
    let mut admitted_entries = startup_activations.activations().to_vec();
    admitted_entries.push(NetworkUpgradeActivation {
        branch_id: nu7_branch_id,
        activation_height: nu7_height,
        name: "NU7".to_owned(),
    });
    let admitted_activations =
        NetworkUpgradeActivations::new(Network::ZcashRegtest, admitted_entries)?;
    let nu6_3_branch_id = startup_activations
        .active_at(BlockHeight::new(3))
        .map(|activation| encode_branch_id_hex(activation.branch_id))
        .ok_or_else(|| eyre::eyre!("the pre-NU7 table must have an upgrade active at height 3"))?;

    for tip in [3, 4] {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(tip);
        let mut store_fixture = WalletServingStoreFixture::from_chain_after_admitted_live_append(
            &chain,
            &startup_activations,
            &admitted_activations,
        )?;
        let adapter = build_wallet_serving_adapter(&mut store_fixture)?;
        let info = adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner();
        assert_eq!(info.block_height, u64::from(tip));
        if BlockHeight::new(tip) < nu7_height {
            assert_eq!(info.consensus_branch_id, nu6_3_branch_id);
            assert_eq!(info.upgrade_name, "NU7");
            assert_eq!(info.upgrade_height, u64::from(nu7_height.value()));
        } else {
            assert_eq!(
                info.consensus_branch_id,
                encode_branch_id_hex(nu7_branch_id)
            );
            assert_eq!(info.upgrade_name, "");
            assert_eq!(info.upgrade_height, 0);
        }
    }
    Ok(())
}

#[tokio::test]
async fn admitted_transparent_support_stays_immutable_through_readiness_recovery()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(1);
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server_readiness = TrafficReadinessInterceptor::new(readiness.clone());
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(tonic::service::interceptor::InterceptedService::new(
                adapter.into_server(),
                server_readiness,
            ))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _shutdown_result = shutdown_rx.await;
            })
            .await
    });
    let mut client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;

    let initial = client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    assert!(initial.taddr_support);

    readiness.set(ReadinessState::not_ready(
        ReadinessCause::StorageUnavailable,
    ));
    let outage = match client.get_lightd_info(lightwalletd::Empty {}).await {
        Ok(response) => {
            return Err(eyre::eyre!(
                "expected readiness rejection, got {response:?}"
            ));
        }
        Err(status) => status,
    };
    assert_eq!(outage.code(), Code::Unavailable);

    readiness.set(ReadinessState::ready(Some(1)));
    let recovered = client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    assert!(
        recovered.taddr_support,
        "readiness recovery must not rewrite the immutable LightdInfo claim"
    );

    if shutdown_tx.send(()).is_err() {
        return Err(eyre::eyre!(
            "compatibility listener shutdown receiver dropped"
        ));
    }
    server.await??;
    Ok(())
}

/// Height of the block the writer holds below in the hold tests, far above
/// any height the fixture's block times put the chain at, so only the hold
/// can raise `estimatedHeight` to it.
pub(super) const HELD_BELOW: u32 = 100_000_000;

/// A compatibility listener whose writer holds at an undecodable upgrade
/// refuses only the answers that depend on the chain tip.
///
/// Ranges, tree states, and mined transactions of the held chain view keep
/// serving. `GetLatestBlock`, `GetLatestTreeState`, mempool reads, and
/// lookups of transactions the store does not hold fail at once with the
/// undecodable block. `GetLightdInfo` answers with the held tip and an
/// estimated height of at least the undecodable block instead of refusing
/// the held tip as stale.
#[tokio::test]
async fn tip_calls_refuse_while_the_writer_holds_at_an_undecodable_upgrade() -> eyre::Result<()> {
    use zinder_compat_lightwalletd::StaleTipLimit;
    use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
    use zinder_runtime::{ClientAddressSource, SupervisedRuntime, WalletRpcMetricsLayer};

    let mined = TransactionId::from_bytes([0x5A; 32]);
    let chain = chain_mining_at_height_one(RawBlobRetention::All, mined)?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let park = UpgradeNotDecodableDetail {
        height: HELD_BELOW,
        consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
        transaction_version: None,
    };
    let readiness = Readiness::new(ReadinessState::upgrade_not_decodable(park, Some(2)));
    // The fixture's blocks are months old, so every tip call past this limit
    // refuses the served tip as stale unless the writer's hold explains it.
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?
        .with_stale_tip_limit(StaleTipLimit::after(Duration::from_secs(60)))
        .with_serving_readiness(readiness.clone());
    let runtime = SupervisedRuntime::new(zinder_compat_lightwalletd::runtime::SERVICE.name);
    let router = runtime.public_grpc_router_with_transport(
        (
            adapter.into_server(),
            zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
        ),
        ClientAddressSource::Connection,
        &readiness,
        |server| server.layer(WalletRpcMetricsLayer::Lightwalletd),
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server =
        tokio::spawn(router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown()));
    let mut client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;

    assert_held_chain_view_serves(&mut client).await?;
    let found = client
        .get_transaction(lightwalletd::TxFilter {
            hash: zinder_core::wire::encode_internal_transaction_id(mined).to_vec(),
            ..lightwalletd::TxFilter::default()
        })
        .await?
        .into_inner();
    assert_eq!(found.height, 1);
    let info = client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    assert_eq!(info.block_height, 2);
    assert_eq!(info.estimated_height, u64::from(HELD_BELOW), "{info:?}");
    for refused in tip_answer_refusals(&mut client).await? {
        check_upgrade_park_refusal(&refused, HELD_BELOW)?;
    }

    // Once the writer no longer holds, the stale-tip limit refuses the old
    // tip as before.
    readiness.set(ReadinessState::ready(Some(2)));
    let stale = client
        .get_lightd_info(lightwalletd::Empty {})
        .await
        .err()
        .ok_or_else(|| eyre::eyre!("an old tip was served as current"))?;
    assert_eq!(stale.code(), Code::Unavailable);

    drop(client);
    runtime.stopping().cancel();
    server.await??;
    Ok(())
}

/// The tip answers an upgrade hold refuses serve the Zakura NU8 Regtest
/// fixture chain while no hold is active, through the same readiness gate.
#[tokio::test]
async fn tip_calls_serve_the_nu8_chain_while_no_hold_is_active() -> eyre::Result<()> {
    use zinder_runtime::{ClientAddressSource, SupervisedRuntime, WalletRpcMetricsLayer};

    let chain = zinder_testkit::Nu8RegtestChain::load()?;
    let tip = chain.tip()?.clone();
    let mut store_fixture = publish_nu8_chain(&chain).await?;
    let readiness = Readiness::new(ReadinessState::ready(Some(tip.height.value())));
    let adapter =
        build_wallet_serving_adapter(&mut store_fixture)?.with_serving_readiness(readiness.clone());
    let runtime = SupervisedRuntime::new(zinder_compat_lightwalletd::runtime::SERVICE.name);
    let router = runtime.public_grpc_router_with_transport(
        (
            adapter.into_server(),
            zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
        ),
        ClientAddressSource::Connection,
        &readiness,
        |server| server.layer(WalletRpcMetricsLayer::Lightwalletd),
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server =
        tokio::spawn(router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown()));
    let mut client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;

    let latest_block = client
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    assert_eq!(latest_block.height, u64::from(tip.height.value()));
    assert_eq!(
        latest_block.hash,
        zinder_core::wire::encode_internal_block_hash(tip.hash).to_vec()
    );
    let latest_tree_state = client
        .get_latest_tree_state(lightwalletd::Empty {})
        .await?
        .into_inner();
    assert_eq!(latest_tree_state.height, u64::from(tip.height.value()));
    let post_quantum = chain
        .oracles(BlockHeight::new(
            zinder_testkit::NU8_ACTIVATION_HEIGHT.value() + 1,
        ))
        .iter()
        .find(|oracle| !oracle.post_quantum_outputs.is_empty())
        .ok_or_else(|| eyre::eyre!("the fixture funds a post-quantum coin after NU8"))?;
    let found = client
        .get_transaction(lightwalletd::TxFilter {
            hash: zinder_core::wire::encode_internal_transaction_id(post_quantum.transaction_id)
                .to_vec(),
            ..lightwalletd::TxFilter::default()
        })
        .await?
        .into_inner();
    assert_eq!(
        found.height,
        u64::from(zinder_testkit::NU8_ACTIVATION_HEIGHT.value() + 1)
    );
    assert_compact_transactions_list_only_script_coins(&mut client, &chain).await?;

    drop(client);
    runtime.stopping().cancel();
    server.await??;
    Ok(())
}

/// Checks the compact transactions from NU8 activation to the tip.
///
/// Each lists exactly the node's script inputs and outputs: a post-quantum
/// coin has no lightwalletd representation, so it never appears in `vin` or
/// `vout`.
async fn assert_compact_transactions_list_only_script_coins(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    chain: &zinder_testkit::Nu8RegtestChain,
) -> eyre::Result<()> {
    let block_id = |height: BlockHeight| lightwalletd::BlockId {
        height: u64::from(height.value()),
        hash: Vec::new(),
    };
    let mut blocks = client
        .get_block_range(lightwalletd::BlockRange {
            start: Some(block_id(zinder_testkit::NU8_ACTIVATION_HEIGHT)),
            end: Some(block_id(chain.tip()?.height)),
            pool_types: vec![lightwalletd::PoolType::Transparent as i32],
        })
        .await?
        .into_inner();
    let mut listed_transactions = 0_usize;
    while let Some(block) = blocks.message().await? {
        let height = BlockHeight::new(u32::try_from(block.height)?);
        for transaction in &block.vtx {
            let oracle = chain
                .oracles(height)
                .get(usize::try_from(transaction.index)?)
                .ok_or_else(|| eyre::eyre!("{height:?}: no transaction {}", transaction.index))?;
            let vout: Vec<_> = transaction.vout.iter().map(|output| output.value).collect();
            let script_outputs: Vec<_> = oracle
                .script_outputs
                .iter()
                .map(|(_, value_zat)| *value_zat)
                .collect();
            assert_eq!(vout, script_outputs, "{height:?} {}", transaction.index);
            let vin: Vec<_> = transaction
                .vin
                .iter()
                .map(|input| (input.prevout_txid.clone(), input.prevout_index))
                .collect();
            let script_inputs: Vec<_> = oracle
                .script_inputs
                .iter()
                .map(|outpoint| {
                    (
                        zinder_core::wire::encode_internal_transaction_id(outpoint.transaction_id)
                            .to_vec(),
                        outpoint.output_index,
                    )
                })
                .collect();
            assert_eq!(vin, script_inputs, "{height:?} {}", transaction.index);
            listed_transactions += 1;
        }
    }
    assert!(listed_transactions > 0, "the range lists no transaction");
    Ok(())
}

/// Builds the canonical store from every NU8 fixture block through
/// production construction, then projects the wallet store from it.
async fn publish_nu8_chain(
    chain: &zinder_testkit::Nu8RegtestChain,
) -> eyre::Result<WalletServingStoreFixture> {
    let temporary = tempfile::TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    let store = publish_nu8_canonical(chain, &store_path, chain.tip()?.height).await?;
    WalletServingStoreFixture::from_published_canonical(
        temporary,
        &store_path,
        store,
        chain.activations(),
    )
}

async fn publish_nu8_canonical(
    chain: &zinder_testkit::Nu8RegtestChain,
    store_path: &std::path::Path,
    settled_height: BlockHeight,
) -> eyre::Result<RocksDbCanonicalStore> {
    use zinder_ingest::{CanonicalConstructionConfig, load_fresh_canonical};
    use zinder_store::{
        CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
        RocksDbCanonicalBuilder,
    };

    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre::eyre!("the NU8 fixture holds no block"))?;
    let tip = chain.tip()?;
    let tip_id = zinder_core::BlockId::new(tip.height, tip.hash);
    let builder = RocksDbCanonicalBuilder::create_fresh(
        store_path,
        CanonicalStoreBuildPlan::complete(
            chain.activations(),
            first.block_time_seconds.saturating_sub(1),
            tip_id,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(2)?,
        )?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source =
        zinder_testkit::MockNodeSource::from_blocks(chain.source_blocks().values().cloned())
            .with_checkpoints(chain.tree_state_checkpoints()?.into_values());
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::new(chain.activations().clone()),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let settled = chain
        .source_blocks()
        .get(&settled_height)
        .ok_or_else(|| eyre::eyre!("fixture lacks settled height {settled_height:?}"))?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        zinder_core::BlockId::new(settled.height, settled.hash),
        zinder_core::UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

/// The refusals of every request whose answer depends on the chain tip.
async fn tip_answer_refusals(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
) -> eyre::Result<Vec<tonic::Status>> {
    let refusal = |outcome: Result<(), tonic::Status>, call: &str| {
        outcome
            .err()
            .ok_or_else(|| eyre::eyre!("a held writer answered {call}"))
    };
    Ok(vec![
        refusal(
            client
                .get_latest_block(lightwalletd::ChainSpec {})
                .await
                .map(drop),
            "GetLatestBlock",
        )?,
        refusal(
            client
                .get_latest_tree_state(lightwalletd::Empty {})
                .await
                .map(drop),
            "GetLatestTreeState",
        )?,
        refusal(
            client
                .get_mempool_tx(lightwalletd::GetMempoolTxRequest::default())
                .await
                .map(drop),
            "GetMempoolTx",
        )?,
        refusal(
            client
                .get_mempool_stream(lightwalletd::Empty {})
                .await
                .map(drop),
            "GetMempoolStream",
        )?,
        refusal(
            client
                .get_transaction(lightwalletd::TxFilter {
                    hash: vec![0x22; 32],
                    ..lightwalletd::TxFilter::default()
                })
                .await
                .map(drop),
            "GetTransaction for a transaction the store does not hold",
        )?,
    ])
}

/// Asserts that blocks 1 and 2 and the tree state at height 2 serve.
async fn assert_held_chain_view_serves(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
) -> eyre::Result<()> {
    let block_id = |height| lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    };
    let mut blocks = client
        .get_block_range(lightwalletd::BlockRange {
            start: Some(block_id(1)),
            end: Some(block_id(2)),
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    let mut heights = Vec::new();
    while let Some(block) = blocks.message().await? {
        heights.push(block.height);
    }
    assert_eq!(heights, [1, 2]);
    let tree_state = client.get_tree_state(block_id(2)).await?.into_inner();
    assert_eq!(tree_state.height, 2);
    Ok(())
}

#[tokio::test]
async fn unretained_transactions_reject_compatibility_before_listener_binding() -> eyre::Result<()>
{
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(serving_pair));
    let reservation = TcpListener::bind("127.0.0.1:0").await?;
    let address = reservation.local_addr()?;
    drop(reservation);

    let admission = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query);
    assert!(matches!(
        admission,
        Err(
            LightwalletdAdmissionError::TransactionRetentionUnavailable {
                retention: RawBlobRetention::None
            }
        )
    ));

    let listener = TcpListener::bind(address).await?;
    drop(listener);
    Ok(())
}

#[tokio::test]
async fn production_pair_drains_both_transparent_history_rpcs_across_native_pages()
-> eyre::Result<()> {
    let address = transparent_address(0x31);
    let address_text = address.to_string();
    let script = address.script().as_raw_bytes().to_vec();
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    let block_one = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre::eyre!("history fixture must include block 1"))?
        .clone();
    let block_two = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre::eyre!("history fixture must include block 2"))?
        .clone();
    let before_floor_id = history_transaction_id(u32::MAX);
    let mut chain = chain
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            before_floor_id,
            block_one.height,
            block_one.hash,
            0,
            history_transaction_bytes(u32::MAX),
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script.clone(),
            TransparentOutPoint::new(before_floor_id, 0),
            1,
            block_one.height,
            block_one.hash,
        ));
    for index in 0..=1_000_u32 {
        let transaction_id = history_transaction_id(index);
        chain = chain
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                transaction_id,
                block_two.height,
                block_two.hash,
                index,
                history_transaction_bytes(index),
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                script.clone(),
                TransparentOutPoint::new(transaction_id, 0),
                1,
                block_two.height,
                block_two.hash,
            ));
    }
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;
    let request = transparent_history_filter(address_text, 2, 2);

    let deprecated = adapter
        .get_taddress_txids(Request::new(request.clone()))
        .await?
        .into_inner();
    let deprecated = collect_stream(deprecated).await?;
    let current = adapter
        .get_taddress_transactions(Request::new(request))
        .await?
        .into_inner();
    let current = collect_stream(current).await?;

    assert_eq!(deprecated.len(), 1_001);
    assert_eq!(current.len(), 1_001);
    assert!(deprecated.iter().all(|transaction| transaction.height == 2));
    assert!(current.iter().all(|transaction| transaction.height == 2));
    assert_eq!(deprecated[0].data, history_transaction_bytes(0));
    assert_eq!(deprecated[1_000].data, history_transaction_bytes(1_000));
    assert_eq!(current[0].data, history_transaction_bytes(0));
    assert_eq!(current[1_000].data, history_transaction_bytes(1_000));
    Ok(())
}

/// Open-ended and oversized history ranges read to the tip, like lightwalletd.
///
/// lightwalletd defaults an absent or zero `range.end` to the chain tip
/// (lightwalletd `e7436d2`, `frontend/service.go:128-137`), and Zebra clamps
/// both bounds of `getaddresstxids` to its tip (Zebra 7.0.0,
/// `zebra-rpc/src/methods.rs:5163-5187`). The Swift and Android SDK Tor paths
/// send `end = None` (zcash-swift-wallet-sdk `ebd0add`, `rust/src/tor.rs:274`;
/// zcash-android-wallet-sdk `a95780a`, `backend-lib/src/main/rust/tor.rs:246`),
/// and `WebZjs` birthday detection sends `end = u64::MAX` (`WebZjs` `a50df94`,
/// `crates/webzjs-wallet/src/bindgen/wallet.rs:638-641`).
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "One fixture keeps every open-ended range shape compared against the same tip-bounded rows."
)]
async fn taddress_history_resolves_open_and_oversized_ends_at_the_tip_like_lightwalletd()
-> eyre::Result<()> {
    let address = transparent_address(0x36);
    let address_text = address.to_string();
    let script = address.script().as_raw_bytes().to_vec();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    for height in [1_u32, 2] {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre::eyre!("history fixture must include block {height}"))?
            .clone();
        let transaction_id = history_transaction_id(height);
        chain = chain
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                transaction_id,
                block.height,
                block.hash,
                0,
                history_transaction_bytes(height),
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                script.clone(),
                TransparentOutPoint::new(transaction_id, 0),
                1,
                block.height,
                block.hash,
            ));
    }
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;
    let both_blocks = vec![
        (1, history_transaction_bytes(1)),
        (2, history_transaction_bytes(2)),
    ];
    let tip_block_only = vec![(2, history_transaction_bytes(2))];

    let cases = [
        ("end at the tip", 1, Some(2), &both_blocks),
        ("absent end", 1, None, &both_blocks),
        ("zero end", 1, Some(0), &both_blocks),
        ("end above the tip", 1, Some(1_000), &both_blocks),
        ("end above u32", 1, Some(u64::MAX), &both_blocks),
        ("genesis start", 0, None, &both_blocks),
        ("start above the tip", 1_000, None, &tip_block_only),
    ];
    for (shape, start_height, end_height, expected) in cases {
        let filter = history_filter_with_end(address_text.clone(), start_height, end_height);
        let deprecated = collect_stream(
            adapter
                .get_taddress_txids(Request::new(filter.clone()))
                .await?
                .into_inner(),
        )
        .await?;
        let current = collect_stream(
            adapter
                .get_taddress_transactions(Request::new(filter))
                .await?
                .into_inner(),
        )
        .await?;
        let deprecated: Vec<_> = deprecated
            .into_iter()
            .map(|transaction| (transaction.height, transaction.data))
            .collect();
        let current: Vec<_> = current
            .into_iter()
            .map(|transaction| (transaction.height, transaction.data))
            .collect();
        assert_eq!(&deprecated, expected, "GetTaddressTxids with {shape}");
        assert_eq!(&current, expected, "GetTaddressTransactions with {shape}");
    }

    let inverted = adapter
        .get_taddress_txids(Request::new(history_filter_with_end(
            address_text,
            2,
            Some(1),
        )))
        .await
        .err()
        .ok_or_else(|| eyre::eyre!("an explicit end below the start must be rejected"))?;
    assert_eq!(inverted.code(), Code::InvalidArgument);
    Ok(())
}

/// `maxEntries = 0` returns every UTXO, like lightwalletd.
///
/// lightwalletd treats `maxEntries = 0` as "every UTXO" and stops only at a
/// positive `maxEntries` (lightwalletd `e7436d2`, `frontend/service.go:954`).
/// librustzcash, the Android SDK, Brave, and Zingo sum these rows as the
/// transparent balance, so a dropped row under-reports funds with no error.
#[tokio::test]
async fn address_utxos_with_zero_max_entries_return_every_utxo_like_lightwalletd()
-> eyre::Result<()> {
    let utxo_count = 1_001_u32;
    let (mut store_fixture, address_text) = many_utxo_fixture(0x34, utxo_count)?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses: vec![address_text],
        start_height: 0,
        max_entries: 0,
    };

    let list = adapter
        .get_address_utxos(Request::new(request.clone()))
        .await?
        .into_inner()
        .address_utxos;
    let streamed = collect_stream(
        adapter
            .get_address_utxos_stream(Request::new(request))
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(list, streamed);
    assert_eq!(streamed.len(), u32_to_usize(utxo_count));
    let returned_txids: Vec<_> = streamed.iter().map(|utxo| utxo.txid.clone()).collect();
    let expected_txids: Vec<_> = (0..utxo_count)
        .map(|index| history_transaction_id(index).as_bytes().to_vec())
        .collect();
    assert_eq!(returned_txids, expected_txids);
    Ok(())
}

/// A height above the response cap fails for unary replies and bounded pages.
#[tokio::test]
async fn address_utxos_refuse_a_height_over_the_response_limit() -> eyre::Result<()> {
    let utxo_count = 1_001_u32;
    let response_limit = NonZeroU32::MIN.saturating_add(999);
    let (mut store_fixture, address_text) = many_utxo_fixture(0x35, utxo_count)?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(serving_pair));
    let adapter = LightwalletdGrpcAdapter::with_response_limits(
        query,
        LightwalletdResponseLimits {
            max_address_utxos: response_limit,
            ..LightwalletdResponseLimits::default()
        },
    );
    let request = |max_entries| lightwalletd::GetAddressUtxosArg {
        addresses: vec![address_text.clone()],
        start_height: 0,
        max_entries,
    };

    for max_entries in [0, response_limit.get(), utxo_count] {
        let list_status = adapter
            .get_address_utxos(Request::new(request(max_entries)))
            .await
            .err()
            .ok_or_else(|| {
                eyre::eyre!("maxEntries {max_entries} must exceed the response limit")
            })?;
        assert_eq!(list_status.code(), Code::ResourceExhausted);
        let (streamed, stream_status) = drain_until_error(
            adapter
                .get_address_utxos_stream(Request::new(request(max_entries)))
                .await?
                .into_inner(),
        )
        .await;
        if max_entries == 0 {
            assert!(stream_status.is_none());
            assert_eq!(streamed.len(), u32_to_usize(utxo_count));
            continue;
        }
        assert_eq!(streamed, []);
        assert_eq!(
            stream_status.map(|status| status.code()),
            Some(Code::ResourceExhausted),
            "maxEntries {max_entries} must exceed the response limit"
        );
    }

    Ok(())
}

/// The transparent history calls send each transaction as they read it,
/// and read its bytes once.
///
/// The history spans more than one native page.
#[tokio::test]
async fn taddress_history_streams_and_reads_each_transaction_once() -> eyre::Result<()> {
    const HISTORY: u32 = 1_001;
    let (mut store_fixture, address_text) = many_utxo_fixture(0x36, HISTORY)?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let canonical_reader = InstrumentedCanonicalReader::new(canonical_reader)?;
    let blob_reads = Arc::clone(&canonical_reader.transaction_blob_reads);
    let adapter = build_wallet_serving_adapter_from_readers(
        Arc::new(canonical_reader),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?;
    let request = transparent_history_filter(address_text, 2, 2);

    for deprecated in [true, false] {
        blob_reads.store(0, Ordering::SeqCst);
        let mut stream = if deprecated {
            adapter
                .get_taddress_txids(Request::new(request.clone()))
                .await?
                .into_inner()
        } else {
            adapter
                .get_taddress_transactions(Request::new(request.clone()))
                .await?
                .into_inner()
        };
        let first = stream
            .next()
            .await
            .transpose()?
            .ok_or_else(|| eyre::eyre!("the history must not be empty"))?;
        assert_eq!(first.data, history_transaction_bytes(0));
        assert!(
            blob_reads.load(Ordering::SeqCst) < u32_to_usize(HISTORY),
            "the first transaction must arrive before the whole history is read"
        );

        let rest = collect_stream(stream).await?;
        assert_eq!(rest.len() + 1, u32_to_usize(HISTORY));
        assert_eq!(
            rest.last().map(|transaction| transaction.data.clone()),
            Some(history_transaction_bytes(HISTORY - 1))
        );
        assert_eq!(
            blob_reads.load(Ordering::SeqCst),
            u32_to_usize(HISTORY),
            "each transaction's bytes must be read once"
        );
    }
    Ok(())
}

/// The transparent history calls send the first transaction before they
/// read the next page of the address's history.
///
/// The second history page stays blocked until the first transaction
/// arrives, so a response that read the whole history index first would
/// never send it.
#[tokio::test]
async fn taddress_history_sends_a_transaction_before_reading_the_next_history_page()
-> eyre::Result<()> {
    const HISTORY: u32 = 1_001;
    let (mut store_fixture, address_text) = many_utxo_fixture(0x38, HISTORY)?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let gate = HistoryPageGate::new();
    let adapter = build_wallet_serving_adapter_from_readers(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(CountingWalletReader {
            wallet_reader: RocksDbWalletReader::new(wallet_reader),
            unspent_output_reads: UnspentOutputReads::default(),
            history_page_gate: Some(Arc::clone(&gate)),
            unspent_page_gate: None,
            unspent_page_faults: None,
        }),
    )?;
    let request = transparent_history_filter(address_text, 2, 2);

    for deprecated in [true, false] {
        gate.pages_requested.store(0, Ordering::SeqCst);
        let first_transaction = async {
            let mut stream = if deprecated {
                adapter
                    .get_taddress_txids(Request::new(request.clone()))
                    .await?
                    .into_inner()
            } else {
                adapter
                    .get_taddress_transactions(Request::new(request.clone()))
                    .await?
                    .into_inner()
            };
            let first = stream.next().await.transpose()?;
            Ok::<_, tonic::Status>((stream, first))
        };
        let (stream, first) =
            tokio::time::timeout(std::time::Duration::from_secs(5), first_transaction)
                .await
                .map_err(|_| {
                    eyre::eyre!("the first transaction must arrive before the second history page")
                })??;
        assert_eq!(
            first.map(|transaction| transaction.data),
            Some(history_transaction_bytes(0))
        );

        gate.release();
        let rest = collect_stream(stream).await?;
        assert_eq!(rest.len() + 1, u32_to_usize(HISTORY));
        assert_eq!(
            rest.last().map(|transaction| transaction.data.clone()),
            Some(history_transaction_bytes(HISTORY - 1))
        );
        assert_eq!(gate.pages_requested.load(Ordering::SeqCst), 2);
    }
    Ok(())
}

/// Fewest outputs the first page of one address's UTXO stream reads.
const MIN_FIRST_PAGE_OUTPUTS: usize = 16;
const OUTPUTS_PER_ADDRESS_AT_FIRST_HEIGHT: u32 = 3;

/// Outputs the first pages of one UTXO request's address streams share.
const FIRST_PAGE_BUDGET: usize = 8 * 1_024;

/// A request that lists one busy address many times reads that address once,
/// in one first page, and returns each of its outputs once, as lightwalletd
/// does, whether or not `maxEntries` is set.
#[tokio::test]
async fn address_utxos_read_a_busy_address_listed_many_times_once() -> eyre::Result<()> {
    const LISTINGS: usize = 1_000;
    const OUTPUTS: u32 = 100;
    // The response limit admits each output once, so a copy for any repeated
    // listing would fail the response with `RESOURCE_EXHAUSTED`.
    let response_limit = NonZeroU32::new(OUTPUTS).ok_or_else(|| eyre::eyre!("OUTPUTS is 0"))?;
    let (mut store_fixture, address_text) = many_utxo_fixture(0x51, OUTPUTS)?;
    let (adapter, reads) = counting_utxo_adapter(&mut store_fixture, Some(response_limit))?;
    let request = |max_entries| lightwalletd::GetAddressUtxosArg {
        addresses: vec![address_text.clone(); LISTINGS],
        start_height: 0,
        max_entries,
    };

    // A `maxEntries` above the address's outputs, or none, returns every
    // output once, so the repeated listings do not spend it on copies.
    for (max_entries, streamed) in [(500, false), (500, true), (0, false), (0, true)] {
        reads.take_outputs();
        let rows = if streamed {
            collect_stream(
                adapter
                    .get_address_utxos_stream(Request::new(request(max_entries)))
                    .await?
                    .into_inner(),
            )
            .await?
        } else {
            adapter
                .get_address_utxos(Request::new(request(max_entries)))
                .await?
                .into_inner()
                .address_utxos
        };
        let distinct_outputs = rows
            .iter()
            .map(|row| (row.txid.as_slice(), row.index))
            .collect::<HashSet<_>>();
        assert_eq!(
            (rows.len(), distinct_outputs.len()),
            (u32_to_usize(OUTPUTS), u32_to_usize(OUTPUTS)),
            "each output must be returned once, maxEntries {max_entries}"
        );
        assert_eq!(
            (reads.pages(), reads.outputs()),
            (1, u32_to_usize(OUTPUTS)),
            "a repeated address must be read once, in its first page"
        );
    }
    Ok(())
}

/// Checks that both RPCs return the same complete pages in a height walk.
pub(super) async fn assert_address_utxo_pages(
    adapter: &impl CompactTxStreamer,
    mut request: lightwalletd::GetAddressUtxosArg,
    pages: &[(u64, usize)],
) -> eyre::Result<()> {
    for &(height, count) in pages {
        let page = adapter
            .get_address_utxos(Request::new(request.clone()))
            .await?
            .into_inner()
            .address_utxos;
        let stream = adapter
            .get_address_utxos_stream(Request::new(request.clone()))
            .await?
            .into_inner();
        let streamed = collect_stream(std::pin::pin!(stream)).await?;
        assert_eq!(streamed, page);
        assert_eq!(page.len(), count);
        assert!(page.iter().all(|row| row.height == height));
        if let Some(last) = page.last() {
            request.start_height = last.height + 1;
        }
    }
    Ok(())
}

#[tokio::test]
async fn wallet_utxo_pages_continue_past_the_response_row_limit() -> eyre::Result<()> {
    const OUTPUTS_PER_HEIGHT: u32 = 50_001;
    let address = transparent_address(0x53);
    let script = address.script().as_raw_bytes().to_vec();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    for height in 1..=2 {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre::eyre!("UTXO fixture must include block {height}"))?
            .clone();
        let transaction_id = history_transaction_id(height);
        let mut transaction = FixtureTransactionRows::from_raw_transaction(
            transaction_id,
            block.height,
            block.hash,
            0,
            history_transaction_bytes(height),
        );
        transaction.facts.transparent_outputs = (0..OUTPUTS_PER_HEIGHT)
            .map(|index| TransparentOutputFact::script(index, 1, script.clone()))
            .collect();
        transaction
            .facts
            .public_facts
            .counts
            .transparent_output_count = OUTPUTS_PER_HEIGHT;
        chain = chain.with_transaction_rows(transaction);
    }
    let mut fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let adapter = build_wallet_serving_adapter(&mut fixture)?;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses: vec![address.to_string()],
        start_height: 1,
        max_entries: 100_001,
    };
    assert_address_utxo_pages(&adapter, request, &[(1, 50_001), (2, 50_001), (3, 0)]).await
}

#[tokio::test]
async fn wallet_stream_with_zero_limit_returns_every_output_above_unary_limits() -> eyre::Result<()>
{
    // A unary reply holds at most `DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS`
    // entries and 16 MiB of encoded entries (the crate-private
    // `ADDRESS_UTXO_RESPONSE_MAX_BYTES`). Each entry here encodes to about
    // 105 bytes, so 165,000 outputs cross both limits with about 3% to spare.
    const UNARY_REPLY_MAX_BYTES: usize = 16 * 1024 * 1024;
    const HEIGHTS: u32 = 165;
    const OUTPUTS_PER_HEIGHT: u32 = 1_000;
    const {
        assert!(HEIGHTS * OUTPUTS_PER_HEIGHT > DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS.get());
    }
    let (chain, address) = utxos_at_each_height(HEIGHTS, OUTPUTS_PER_HEIGHT)?;
    let mut fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let adapter = build_wallet_serving_adapter(&mut fixture)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = Server::builder()
        .add_service(adapter.into_server())
        .serve_with_incoming(TcpListenerStream::new(listener));
    let check = async {
        let mut client = CompactTxStreamerClient::connect(endpoint).await?;
        let request = all_address_utxos(address);
        let mut outputs = client
            .get_address_utxos_stream(request.clone())
            .await?
            .into_inner();
        let mut encoded_bytes = 0;
        for height in 1..=HEIGHTS {
            for index in 0..OUTPUTS_PER_HEIGHT {
                let row = outputs
                    .message()
                    .await?
                    .ok_or_else(|| eyre::eyre!("missing output {index} at height {height}"))?;
                assert_eq!(row.height, u64::from(height));
                assert_eq!(row.txid, history_transaction_id(height).as_bytes());
                assert_eq!(row.index, i32::try_from(index)?);
                encoded_bytes += row.encoded_len();
            }
        }
        assert!(outputs.message().await?.is_none());
        assert!(
            encoded_bytes > UNARY_REPLY_MAX_BYTES,
            "{encoded_bytes} bytes"
        );

        let refusal = client
            .get_address_utxos(request)
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("unary returned more than its response limit"))?;
        assert_eq!(refusal.code(), Code::ResourceExhausted);
        Ok(())
    };
    tokio::select! {
        stopped = server => Err(eyre::eyre!("UTXO server stopped: {stopped:?}")),
        outcome = check => outcome,
    }
}

#[tokio::test]
async fn zero_limit_utxo_stream_stages_one_block_with_a_full_channel() -> eyre::Result<()> {
    const HEIGHTS: u32 = 3;
    const ROWS_PER_HEIGHT: u32 = 8_192;
    const CHANNEL_CAPACITY: usize = 64;
    let (chain, address) = utxos_at_each_height(HEIGHTS, ROWS_PER_HEIGHT)?;
    let mut fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let (adapter, reads) = counting_utxo_adapter(&mut fixture, None)?;
    let block_rows = u32_to_usize(ROWS_PER_HEIGHT);
    let storage_page = usize::from(TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE.get());
    // One fixture block of staged rows, one address's lookahead and storage
    // page, and the outgoing channel can all contribute to the high-water mark.
    let buffered_limit = block_rows + 1 + storage_page + CHANNEL_CAPACITY;

    for start_height in [HEIGHTS, 1] {
        reads.take_outputs();
        let mut request = all_address_utxos(address.clone());
        request.start_height = u64::from(start_height);
        let mut stream = adapter
            .get_address_utxos_stream(Request::new(request))
            .await?
            .into_inner();
        tokio::time::timeout(Duration::from_secs(10), async {
            while stream.size_hint().0 < CHANNEL_CAPACITY {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert_eq!(stream.size_hint().0, CHANNEL_CAPACITY);
        assert_eq!(reads.outputs(), reads.peak_buffered_outputs());
        if start_height < HEIGHTS {
            assert!(reads.outputs() >= block_rows + storage_page);
        }
        let mut received = 0;
        while stream.next().await.transpose()?.is_some() {
            reads.received_output();
            received += 1;
        }
        assert_eq!(
            received,
            u32_to_usize((HEIGHTS + 1 - start_height) * ROWS_PER_HEIGHT)
        );
        assert_eq!(received, reads.outputs());
        let peak = reads.peak_buffered_outputs();
        assert!(
            peak <= buffered_limit,
            "buffered {peak} outputs, limit {buffered_limit}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn zero_limit_utxo_stream_shares_storage_pages_across_active_addresses() -> eyre::Result<()> {
    const ADDRESSES: u32 = 2_000;
    const HEIGHTS: u32 = 12;
    const PAGE_BUDGET: usize = 8_192;
    const CHANNEL_CAPACITY: usize = 64;
    let payees: Vec<_> = (0..ADDRESSES)
        .map(|index| {
            let mut hash = [0x59; 20];
            hash[..4].copy_from_slice(&index.to_be_bytes());
            ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, hash)
        })
        .collect();
    let chain = utxo_chain(HEIGHTS, &payees, ADDRESSES)?;
    let mut fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let (adapter, reads) = counting_utxo_adapter(&mut fixture, None)?;
    // Each address's live lookahead row comes from its current page. The
    // merge can also stage one output per address for the block it orders.
    let buffered_limit = PAGE_BUDGET + payees.len() + CHANNEL_CAPACITY;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses: payees.iter().rev().map(ToString::to_string).collect(),
        start_height: 1,
        max_entries: 0,
    };
    let mut stream = adapter
        .get_address_utxos_stream(Request::new(request))
        .await?
        .into_inner();
    tokio::time::timeout(Duration::from_secs(10), async {
        while stream.size_hint().0 < CHANNEL_CAPACITY {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(stream.size_hint().0, CHANNEL_CAPACITY);
    let stalled_peak = reads.peak_buffered_outputs();
    assert!(
        stalled_peak <= buffered_limit,
        "buffered {stalled_peak} outputs with a stalled client, limit {buffered_limit}"
    );

    for height in 1..=HEIGHTS {
        for index in 0..ADDRESSES {
            assert_utxo_row(&mut stream, height, index).await?;
            reads.received_output();
        }
    }
    assert!(stream.next().await.is_none());
    assert_eq!(reads.outputs(), u32_to_usize(HEIGHTS * ADDRESSES));
    let peak = reads.peak_buffered_outputs();
    assert!(
        peak <= buffered_limit,
        "buffered {peak} outputs, limit {buffered_limit}"
    );
    Ok(())
}

#[tokio::test]
async fn wallet_stream_with_zero_limit_finishes_at_its_epoch_after_publication() -> eyre::Result<()>
{
    const HEIGHTS: u32 = 10;
    const OUTPUTS_PER_HEIGHT: u32 = 350;
    let (chain, address) = utxos_at_each_height(HEIGHTS, OUTPUTS_PER_HEIGHT)?;
    let activations = sample_regtest_upgrade_activations();
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(HEIGHTS - 1)),
        &activations,
    )?;
    let directory = tempfile::tempdir()?;
    let config = utxo_pair_config(&writer, directory.path())?;
    let primary = writer.canonical_primary()?;
    let mut wallet = build_wallet_from_canonical(
        primary,
        &config.wallet_primary_path,
        RocksDbWalletBuildOptions::for_local_tests(),
    )?;
    let (cancel, drained) = (CancellationToken::new(), CancellationToken::new());
    let _guards = (cancel.clone().drop_guard(), drained.clone().drop_guard());
    let (control, endpoint, control_task) =
        serve_utxo_writer_status(primary, cancel.clone()).await?;
    let ingest_control =
        zinder_query::AdmittedIngestControl::connect(&endpoint, None, Network::ZcashRegtest)
            .await?;
    let (publisher, slot) = WalletServingPairPublisher::bootstrap_with_admitted_ingest_control(
        config.clone(),
        WalletServingReadiness::new(Readiness::new(ReadinessState::starting())),
        &ingest_control,
    )
    .await?;
    let publisher_task = publisher.spawn(cancel.clone(), drained.clone());
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(slot.clone()),
    )?;
    let mut request = all_address_utxos(address);
    let mut outputs = adapter
        .get_address_utxos_stream(Request::new(request.clone()))
        .await?
        .into_inner();
    assert_utxo_row(&mut outputs, 1, 0).await?;
    let committed = writer.append_live_block(&chain)?;
    project_utxo_append(&mut wallet, &config, &activations, &writer)?;
    let mut publication = slot.subscribe_publications();
    *control.status.lock() = writer_status_for_fence(
        committed,
        config.network,
        writer.canonical_primary()?.network_upgrade_schedule(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while slot.capture_ephemeral().chain_epoch().id != committed.chain_epoch_id() {
            publication.changed().await?;
        }
        Ok::<(), tokio::sync::watch::error::RecvError>(())
    })
    .await??;

    request.start_height = u64::from(HEIGHTS);
    let mut current = adapter
        .get_address_utxos_stream(Request::new(request))
        .await?
        .into_inner();
    for index in 0..OUTPUTS_PER_HEIGHT {
        assert_utxo_row(&mut current, HEIGHTS, index).await?;
    }
    assert!(current.next().await.is_none());

    for received in 1..(HEIGHTS - 1) * OUTPUTS_PER_HEIGHT {
        assert_utxo_row(
            &mut outputs,
            received / OUTPUTS_PER_HEIGHT + 1,
            received % OUTPUTS_PER_HEIGHT,
        )
        .await?;
    }
    assert!(outputs.next().await.is_none());
    drop(adapter);
    drop(slot);
    cancel.cancel();
    drained.cancel();
    publisher_task.await??;
    control_task.await??;
    Ok(())
}

async fn assert_utxo_row(
    outputs: &mut (
             impl tokio_stream::Stream<Item = Result<lightwalletd::GetAddressUtxosReply, tonic::Status>>
             + Unpin
         ),
    height: u32,
    index: u32,
) -> eyre::Result<()> {
    let row = outputs
        .next()
        .await
        .transpose()?
        .ok_or_else(|| eyre::eyre!("missing output {index} at height {height}"))?;
    assert_eq!(row.height, u64::from(height));
    assert_eq!(row.txid, history_transaction_id(height).as_bytes());
    assert_eq!(row.index, i32::try_from(index)?);
    Ok(())
}

async fn serve_utxo_writer_status(
    primary: &RocksDbCanonicalStore,
    cancel: CancellationToken,
) -> eyre::Result<(
    MutableCanonicalControl,
    String,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
)> {
    let control = MutableCanonicalControl {
        status: Arc::new(parking_lot::Mutex::new(writer_status_for_fence(
            primary.event_fence(),
            primary.network(),
            primary.network_upgrade_schedule(),
        ))),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let task = tokio::spawn(
        Server::builder()
            .add_service(CanonicalControlServer::new(control.clone()))
            .add_service(
                zinder_proto::v1::ingest::ingest_control_server::IngestControlServer::new(
                    zinder_testkit::IngestControlFixtureService::new(primary.network()),
                ),
            )
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                cancel.cancelled_owned(),
            ),
    );
    Ok((control, endpoint, task))
}

fn take_pair(store: &mut WalletServingStoreFixture) -> eyre::Result<Arc<WalletServingReadPair>> {
    let (canonical, wallet) = store.take_readers()?;
    Ok(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?))
}

fn utxo_pair_config(
    writer: &CanonicalWriterFixture,
    directory: &std::path::Path,
) -> eyre::Result<WalletServingPairConfig> {
    Ok(WalletServingPairConfig {
        canonical_primary_path: writer.canonical_primary_path().to_owned(),
        canonical_secondary_root: directory.join("canonical-secondaries"),
        wallet_primary_path: directory.join("wallet-primary"),
        wallet_secondary_root: directory.join("wallet-secondaries"),
        network: Network::ZcashRegtest,
        canonical_requirements: CanonicalStoreRequirements::for_blob_retention(
            RawBlobRetention::All,
        ),
        canonical_reorg_policy: writer.canonical_primary()?.reorg_policy(),
        canonical_resource_budget: RocksDbResourceBudget::for_local_tests(),
        wallet_resource_budget: RocksDbResourceBudget::for_local_tests(),
        catchup_interval: Duration::from_millis(10),
        convergence_timeout: Duration::from_secs(2),
        convergence_attempts: NonZeroU8::MIN.saturating_add(3),
        replica_lag_threshold_chain_epochs: 4,
        serving_pair_staleness_ceiling: Duration::from_secs(30),
        epoch_pin_retention: EpochPinRetention::default().request_scoped(),
    })
}

fn project_utxo_append(
    wallet: &mut RocksDbWalletBuildOutcome,
    config: &WalletServingPairConfig,
    activations: &NetworkUpgradeActivations,
    writer: &CanonicalWriterFixture,
) -> eyre::Result<()> {
    let anchor = writer.canonical_primary()?.append_anchor()?;
    let fence = anchor.event_fence();
    let source = wallet.report.canonical_source_identity();
    let replay = RocksDbCanonicalSecondary::open_ready(
        &config.canonical_primary_path,
        config
            .canonical_secondary_root
            .with_file_name("projector-secondary"),
        activations,
        config.canonical_requirements.clone(),
        config.canonical_reorg_policy,
        config.canonical_resource_budget,
    )?;
    let height = fence.visible_tip().height;
    let range = BlockHeightRange::inclusive(height, height);
    let cursor = source.source_position().event_cursor.as_bytes();
    let events = replay.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(&cursor),
        NonZeroU32::MIN,
    ))?;
    wallet.store.reconcile_canonical_event_sequence(
        source,
        &events,
        fence,
        anchor.settled_tip(),
        None,
        range,
        NonZeroU64::MIN.saturating_add(1024 * 1024 - 1),
        replay.scan_canonical_replay_range(range)?,
    )?;
    Ok(())
}

fn all_address_utxos(address: String) -> lightwalletd::GetAddressUtxosArg {
    lightwalletd::GetAddressUtxosArg {
        addresses: vec![address],
        start_height: 1,
        max_entries: 0,
    }
}

fn utxos_at_each_height(
    heights: u32,
    outputs_per_height: u32,
) -> eyre::Result<(ChainFixture, String)> {
    let address = transparent_address(0x59);
    Ok((
        utxo_chain(heights, &[address], outputs_per_height)?,
        address.to_string(),
    ))
}

fn utxo_chain(
    heights: u32,
    addresses: &[ZebraTransparentAddress],
    outputs_per_height: u32,
) -> eyre::Result<ChainFixture> {
    let scripts: Vec<Vec<u8>> = addresses
        .iter()
        .map(|address| address.script().as_raw_bytes().to_vec())
        .collect();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(heights);
    for height in 1..=heights {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre::eyre!("UTXO fixture must include block {height}"))?;
        let (block_height, block_hash) = (block.height, block.hash);
        let txid = history_transaction_id(height);
        let mut transaction = FixtureTransactionRows::from_raw_transaction(
            txid,
            block_height,
            block_hash,
            0,
            history_transaction_bytes(height),
        );
        transaction.facts.transparent_outputs = (0..outputs_per_height)
            .zip(scripts.iter().cycle())
            .map(|(index, script)| TransparentOutputFact::script(index, 1, script.clone()))
            .collect();
        transaction
            .facts
            .public_facts
            .counts
            .transparent_output_count = outputs_per_height;
        chain = chain.with_transaction_rows(transaction);
    }
    Ok(chain)
}

/// Checks the error detail clients use to retry with a larger limit.
pub(super) fn assert_address_utxo_height_refused(
    status: &tonic::Status,
    height: u64,
    count: usize,
) -> eyre::Result<()> {
    assert_eq!(status.code(), Code::FailedPrecondition);
    let details = status.get_error_details();
    let detail = details
        .error_info()
        .ok_or_else(|| eyre::eyre!("missing UTXO pagination error detail"))?;
    assert_eq!(detail.reason, "MAX_ENTRIES_EXCEEDED_AT_HEIGHT");
    assert_eq!(detail.domain, "cash.z.wallet.sdk.rpc");
    assert_eq!(detail.metadata.get("height"), Some(&height.to_string()));
    assert_eq!(detail.metadata.get("count"), Some(&count.to_string()));
    assert!(status.message().contains(&format!("height {height}")));
    assert!(
        status
            .message()
            .contains(&format!("{count} unspent outputs"))
    );
    Ok(())
}

#[tokio::test]
async fn address_utxos_refuse_first_height_above_max_entries_and_validate_addresses_first()
-> eyre::Result<()> {
    let (mut store_fixture, address_text) = many_utxo_fixture(0x52, 100)?;
    let (adapter, reads) = counting_utxo_adapter(&mut store_fixture, None)?;
    let request = |max_entries| lightwalletd::GetAddressUtxosArg {
        addresses: vec![address_text.clone()],
        start_height: 0,
        max_entries,
    };

    let limit = u32::try_from(MIN_FIRST_PAGE_OUTPUTS)?;
    let status = adapter
        .get_address_utxos(Request::new(request(limit)))
        .await
        .err()
        .ok_or_else(|| eyre::eyre!("admitted an oversized first height"))?;
    assert_address_utxo_height_refused(&status, 2, 100)?;
    assert_eq!(reads.take_outputs(), 100);
    let stream = adapter
        .get_address_utxos_stream(Request::new(request(limit)))
        .await?
        .into_inner();
    let status = first_stream_error(stream).await?;
    assert_address_utxo_height_refused(&status, 2, 100)?;
    assert_eq!(reads.take_outputs(), 100);

    let rows = adapter
        .get_address_utxos(Request::new(request(100)))
        .await?
        .into_inner()
        .address_utxos;
    let streamed = collect_stream(
        adapter
            .get_address_utxos_stream(Request::new(request(100)))
            .await?
            .into_inner(),
    )
    .await?;
    assert_eq!(rows.len(), 100);
    assert_eq!(rows, streamed);
    reads.take_outputs();

    let status = adapter
        .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
            addresses: vec![address_text, "not-an-address".to_owned()],
            start_height: 0,
            max_entries: 0,
        }))
        .await
        .err()
        .map(|status| status.code());
    assert_eq!(status, Some(Code::InvalidArgument));
    assert_eq!(
        reads.outputs(),
        0,
        "an invalid address must be refused before any address is read"
    );
    Ok(())
}

/// A request of a few addresses with a few hundred outputs each reads each
/// address in one storage page, as an eager 1,024-output read does.
#[tokio::test]
async fn address_utxos_read_each_address_of_a_small_request_in_one_page() -> eyre::Result<()> {
    const ADDRESSES: u32 = 4;
    const OUTPUTS_PER_ADDRESS: u32 = 260;
    let (mut store_fixture, addresses) =
        busy_addresses_fixture(0x70, ADDRESSES, OUTPUTS_PER_ADDRESS)?;
    let (adapter, reads) = counting_utxo_adapter(&mut store_fixture, None)?;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses,
        start_height: 0,
        max_entries: 0,
    };

    let list = adapter
        .get_address_utxos(Request::new(request.clone()))
        .await?
        .into_inner()
        .address_utxos;
    let list_pages = reads.pages();
    reads.take_outputs();
    let streamed = collect_stream(
        adapter
            .get_address_utxos_stream(Request::new(request))
            .await?
            .into_inner(),
    )
    .await?;

    assert_eq!(list.len(), u32_to_usize(ADDRESSES * OUTPUTS_PER_ADDRESS));
    assert_eq!(list, streamed);
    assert_eq!(list_pages, u32_to_usize(ADDRESSES));
    assert_eq!(reads.pages(), u32_to_usize(ADDRESSES));
    Ok(())
}

/// A many-address request reads its addresses' first outputs together.
///
/// It then waits for about one read per 16 addresses rather than one per
/// address, and it never has more than 16 of those reads in progress.
#[tokio::test]
async fn address_utxos_read_the_first_outputs_of_many_addresses_together() -> eyre::Result<()> {
    const ADDRESSES: u32 = 100;
    const FIRST_READ_CONCURRENCY: usize = 16;
    let (mut store_fixture, addresses) = busy_addresses_fixture(0x40, ADDRESSES, 1)?;
    let gate = ConcurrentPageReadGate::new(FIRST_READ_CONCURRENCY);
    let (adapter, reads) =
        gated_counting_utxo_adapter(&mut store_fixture, None, Some(Arc::clone(&gate)), None)?;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses,
        start_height: 0,
        max_entries: 0,
    };

    let streamed = tokio::time::timeout(Duration::from_secs(30), async {
        collect_stream(
            adapter
                .get_address_utxos_stream(Request::new(request.clone()))
                .await?
                .into_inner(),
        )
        .await
    })
    .await
    .map_err(|_| eyre::eyre!("the first reads of a many-address request ran one at a time"))??;
    let list = adapter
        .get_address_utxos(Request::new(request))
        .await?
        .into_inner()
        .address_utxos;

    assert_eq!(streamed.len(), u32_to_usize(ADDRESSES));
    assert_eq!(list, streamed);
    assert_eq!(reads.pages(), 2 * u32_to_usize(ADDRESSES));
    assert_eq!(gate.peak_in_progress(), FIRST_READ_CONCURRENCY);
    Ok(())
}

/// A many-address request fails with its first failing address's error.
///
/// It does so once every address before that one has its first output, even
/// while a later address's first read never completes.
#[tokio::test]
async fn address_utxos_fail_at_the_first_failed_read_without_waiting_for_later_reads()
-> eyre::Result<()> {
    let (mut store_fixture, addresses) = busy_addresses_fixture(0x90, 4, 1)?;
    let lock_hash = |byte| {
        TransparentLockHash::of_script_pub_key(transparent_address(byte).script().as_raw_bytes())
    };
    let faults = UnspentPageFaults {
        failing: lock_hash(0x91),
        stalled: lock_hash(0x92),
    };
    let (adapter, _reads) =
        gated_counting_utxo_adapter(&mut store_fixture, None, None, Some(faults))?;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses,
        start_height: 0,
        max_entries: 0,
    };

    let stream = tokio::time::timeout(
        Duration::from_secs(30),
        adapter.get_address_utxos_stream(Request::new(request.clone())),
    )
    .await
    .map_err(|_| eyre::eyre!("the request waited for a read after its first failure"))?;
    let unary = tokio::time::timeout(
        Duration::from_secs(30),
        adapter.get_address_utxos(Request::new(request)),
    )
    .await
    .map_err(|_| eyre::eyre!("the request waited for a read after its first failure"))?;

    assert!(stream.is_err(), "a failed first read must fail the stream");
    assert!(unary.is_err(), "a failed first read must fail the reply");
    Ok(())
}

/// A request that lists many addresses holds a bounded number of outputs.
///
/// Before any row is sent it holds the next output of each address, read in
/// a first page that is an even share of the request's budget, capped at
/// `maxEntries`, rather than every address's outputs up to `maxEntries`.
#[tokio::test]
async fn address_utxos_bound_the_outputs_held_across_many_addresses() -> eyre::Result<()> {
    // `maxEntries` above each address's share of the first-page budget, so
    // the first pages are budget-sized, and high enough that reading every
    // address up to `maxEntries` exceeds the bound.
    const ADDRESSES: u32 = 60;
    const OUTPUTS_PER_ADDRESS: u32 = 150;
    const MAX_ENTRIES: u32 = ADDRESSES * OUTPUTS_PER_ADDRESS_AT_FIRST_HEIGHT;
    let (mut store_fixture, addresses) =
        busy_addresses_fixture(0x60, ADDRESSES, OUTPUTS_PER_ADDRESS)?;
    let (adapter, reads) = counting_utxo_adapter(&mut store_fixture, None)?;
    let request = lightwalletd::GetAddressUtxosArg {
        addresses,
        start_height: 0,
        max_entries: MAX_ENTRIES,
    };

    let list = adapter
        .get_address_utxos(Request::new(request.clone()))
        .await?
        .into_inner()
        .address_utxos;
    let list_outputs_read = reads.take_outputs();
    let streamed = collect_stream(
        adapter
            .get_address_utxos_stream(Request::new(request))
            .await?
            .into_inner(),
    )
    .await?;
    let stream_outputs_read = reads.outputs();

    let expected: Vec<_> = (0..ADDRESSES)
        .flat_map(|address_index| {
            (0..OUTPUTS_PER_ADDRESS_AT_FIRST_HEIGHT).map(move |output| {
                history_transaction_id(address_index * OUTPUTS_PER_ADDRESS + output)
                    .as_bytes()
                    .to_vec()
            })
        })
        .collect();
    assert_eq!(
        list.iter().map(|row| row.txid.clone()).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(list, streamed);
    // Each address reads one first page, its share of the budget capped at
    // `maxEntries`, and the address that supplies the rows reads later pages
    // that hold at most what it sent plus one first page. So the request
    // reads at most twice the rows sent plus 2 outputs and one first page per
    // address, and the first pages together stay within the larger of the
    // budget and 16 outputs per address.
    let first_page = (FIRST_PAGE_BUDGET / u32_to_usize(ADDRESSES))
        .min(u32_to_usize(MAX_ENTRIES))
        .max(MIN_FIRST_PAGE_OUTPUTS);
    assert!(
        u32_to_usize(ADDRESSES) * first_page
            <= FIRST_PAGE_BUDGET.max(u32_to_usize(ADDRESSES) * MIN_FIRST_PAGE_OUTPUTS)
    );
    let bound = 2 * expected.len() + u32_to_usize(ADDRESSES) * (first_page + 2);
    assert!(
        first_page < u32_to_usize(MAX_ENTRIES),
        "the first pages must be the budget share, not `maxEntries`"
    );
    assert!(
        bound < u32_to_usize(ADDRESSES * OUTPUTS_PER_ADDRESS.min(MAX_ENTRIES)),
        "the bound of {bound} outputs must be below what reading each address up to \
         `maxEntries` would read"
    );
    for outputs in [list_outputs_read, stream_outputs_read] {
        assert!(
            outputs <= bound,
            "read {outputs} outputs, more than the bound of {bound}"
        );
    }
    Ok(())
}

/// A history stream that fails after it has sent transactions ends with the
/// failure's status, after the transactions it already sent.
#[tokio::test]
async fn taddress_history_ends_with_the_status_of_a_failure_after_partial_delivery()
-> eyre::Result<()> {
    let (mut store_fixture, address_text) = many_utxo_fixture(0x37, 3)?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let canonical_reader = InstrumentedCanonicalReader {
        missing_transaction_id: Some(history_transaction_id(1)),
        ..InstrumentedCanonicalReader::new(canonical_reader)?
    };
    let adapter = build_wallet_serving_adapter_from_readers(
        Arc::new(canonical_reader),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?;

    let mut stream = adapter
        .get_taddress_transactions(Request::new(transparent_history_filter(address_text, 2, 2)))
        .await?
        .into_inner();
    let first = stream
        .next()
        .await
        .transpose()?
        .ok_or_else(|| eyre::eyre!("the first transaction must be sent"))?;
    assert_eq!(first.data, history_transaction_bytes(0));
    assert_eq!(
        first_stream_error(&mut stream).await?.code(),
        Code::NotFound
    );
    assert!(
        stream.next().await.is_none(),
        "the stream must end after the failure"
    );
    Ok(())
}

/// Several addresses merge into height-complete pages in transaction and output order.
///
/// The addresses receive in interleaved blocks and one transaction pays
/// both. A repeated address is served once, as lightwalletd drops a repeated
/// address, so its rows do not count twice against `maxEntries`.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "The interleaved fixture and the expected merged order describe one ordering contract."
)]
async fn address_utxos_merge_several_addresses_in_chain_order() -> eyre::Result<()> {
    let first = transparent_address(0x41);
    let second = transparent_address(0x42);
    let script = |address: &ZebraTransparentAddress| address.script().as_raw_bytes().to_vec();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(3);
    // (height, transaction, position in its block)
    let transactions = [(1, 3, 0), (1, 1, 1), (2, 2, 0), (3, 5, 0), (3, 4, 1)];
    // (transaction, output index, receiving address)
    let outputs = [
        (3, 0, &second),
        (1, 0, &first),
        (2, 1, &first),
        (2, 0, &second),
        (4, 0, &first),
        (5, 0, &second),
    ];
    for (height, transaction, position) in transactions {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre::eyre!("merge fixture must include block {height}"))?
            .clone();
        let transaction_id = history_transaction_id(transaction);
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            transaction_id,
            block.height,
            block.hash,
            position,
            history_transaction_bytes(transaction),
        ));
        for (_, output_index, address) in outputs
            .iter()
            .filter(|(paying, _, _)| *paying == transaction)
        {
            chain = chain.with_address_output_index(TransparentUnspentOutput::new(
                script(address),
                TransparentOutPoint::new(transaction_id, *output_index),
                1,
                block.height,
                block.hash,
            ));
        }
    }
    let mut store_fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;
    let row = |height: u64, transaction: u32, index: i32, address: &ZebraTransparentAddress| {
        (
            height,
            history_transaction_id(transaction).as_bytes().to_vec(),
            index,
            address.to_string(),
        )
    };
    let expected = [
        row(1, 3, 0, &second),
        row(1, 1, 0, &first),
        row(2, 2, 0, &second),
        row(2, 2, 1, &first),
        row(3, 5, 0, &second),
        row(3, 4, 0, &first),
    ];
    let observed = |replies: &[lightwalletd::GetAddressUtxosReply]| {
        replies
            .iter()
            .map(|reply| {
                (
                    reply.height,
                    reply.txid.clone(),
                    reply.index,
                    reply.address.clone(),
                )
            })
            .collect::<Vec<_>>()
    };

    for (max_entries, page_sizes) in [(0, &[6, 0][..]), (2, &[2, 2, 2, 0]), (3, &[2, 2, 2, 0])] {
        let mut start_height = 0;
        let mut walked = Vec::new();
        for &page_size in page_sizes {
            let request = lightwalletd::GetAddressUtxosArg {
                addresses: vec![second.to_string(), first.to_string(), second.to_string()],
                start_height,
                max_entries,
            };
            let list = adapter
                .get_address_utxos(Request::new(request.clone()))
                .await?
                .into_inner()
                .address_utxos;
            let streamed = collect_stream(
                adapter
                    .get_address_utxos_stream(Request::new(request))
                    .await?
                    .into_inner(),
            )
            .await?;
            assert_eq!(list, streamed);
            assert_eq!(list.len(), page_size);
            if let Some(last) = list.last() {
                start_height = last.height + 1;
            }
            walked.extend(observed(&list));
        }
        assert_eq!(walked, expected, "maxEntries {max_entries}");
    }
    Ok(())
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "The large pre-range fixture and lower-bound assertions describe one indexed-range contract."
)]
async fn production_pair_seeks_transparent_address_ranges_past_a_large_prefix() -> eyre::Result<()>
{
    let address = transparent_address(0x33);
    let address_text = address.to_string();
    let script = address.script().as_raw_bytes().to_vec();
    let lock_hash = TransparentLockHash::of_script_pub_key(&script);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    let block_one = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre::eyre!("history fixture must include block 1"))?
        .clone();
    let block_two = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre::eyre!("history fixture must include block 2"))?
        .clone();
    let mut chain = chain;
    for index in 0..=1_000_u32 {
        let transaction_id = history_transaction_id(index);
        chain = chain
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                transaction_id,
                block_one.height,
                block_one.hash,
                index,
                history_transaction_bytes(index),
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                script.clone(),
                TransparentOutPoint::new(transaction_id, 0),
                1,
                block_one.height,
                block_one.hash,
            ));
    }
    let at_floor_id = history_transaction_id(1_001);
    let chain = chain
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            at_floor_id,
            block_two.height,
            block_two.hash,
            0,
            history_transaction_bytes(1_001),
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script,
            TransparentOutPoint::new(at_floor_id, 0),
            1,
            block_two.height,
            block_two.hash,
        ));
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let page_size = NonZeroU16::new(1).ok_or_else(|| eyre::eyre!("page size must be non-zero"))?;

    let outputs = wallet_reader.address_unspent_outputs_page_from_height(
        lock_hash,
        BlockHeight::new(2),
        None,
        page_size,
    )?;
    assert_eq!(outputs.outputs.len(), 1);
    assert_eq!(
        outputs.outputs[0].created_at.block.height,
        BlockHeight::new(2)
    );
    assert_eq!(outputs.next_page_after, None);

    let history = wallet_reader.address_transaction_history_range_page(
        lock_hash,
        BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(2)),
        None,
        page_size,
    )?;
    assert_eq!(history.transactions.len(), 1);
    assert_eq!(
        history.transactions[0].key.block_height(),
        BlockHeight::new(2)
    );
    assert_eq!(history.next_page_after, None);

    let adapter = build_wallet_serving_adapter_from_readers(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?;
    let history = collect_stream(
        adapter
            .get_taddress_transactions(Request::new(transparent_history_filter(address_text, 2, 2)))
            .await?
            .into_inner(),
    )
    .await?;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].height, 2);
    Ok(())
}

#[tokio::test]
async fn production_history_maps_a_missing_canonical_blob_to_not_found() -> eyre::Result<()> {
    let address = transparent_address(0x32);
    let address_text = address.to_string();
    let script = address.script().as_raw_bytes().to_vec();
    let transaction_id = TransactionId::from_bytes([0x32; 32]);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(1);
    let block = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre::eyre!("missing-blob fixture must include block 1"))?
        .clone();
    let chain = chain
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            transaction_id,
            block.height,
            block.hash,
            0,
            b"present-before-fault-injection".to_vec(),
        ))
        .with_address_output_index(TransparentUnspentOutput::new(
            script,
            TransparentOutPoint::new(transaction_id, 0),
            1,
            block.height,
            block.hash,
        ));
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let canonical_reader: Arc<dyn CanonicalReader> = Arc::new(InstrumentedCanonicalReader {
        missing_transaction_id: Some(transaction_id),
        ..InstrumentedCanonicalReader::new(canonical_reader)?
    });
    let wallet_reader: Arc<dyn WalletProjectionReader> =
        Arc::new(RocksDbWalletReader::new(wallet_reader));
    let adapter = build_wallet_serving_adapter_from_readers(canonical_reader, wallet_reader)?;
    let request = transparent_history_filter(address_text, 1, 1);

    let deprecated_status = first_stream_error(
        adapter
            .get_taddress_txids(Request::new(request.clone()))
            .await?
            .into_inner(),
    )
    .await?;
    let current_status = first_stream_error(
        adapter
            .get_taddress_transactions(Request::new(request))
            .await?
            .into_inner(),
    )
    .await?;
    assert_eq!(deprecated_status.code(), Code::NotFound);
    assert_eq!(current_status.code(), Code::NotFound);
    Ok(())
}

/// Out-of-history block ranges keep the lightwalletd status contract.
///
/// A release wallet-serving pair retains compact blocks from height 1 through
/// its visible tip. Ranges outside that window must keep the lightwalletd
/// status contract: `OUT_OF_RANGE` above the tip and `NOT_FOUND` for an
/// unretained start, never a retryable `UNAVAILABLE` storage outage.
#[tokio::test]
async fn production_pair_get_block_range_outside_retained_history_keeps_lightwalletd_codes()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(3);
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
    let adapter = build_wallet_serving_adapter(&mut store_fixture)?;

    let cases = [
        ("start above visible tip", 4_u64, 5_u64, Code::OutOfRange),
        ("start at unretained height 0", 0, 1, Code::NotFound),
        ("only unretained height 0", 0, 0, Code::NotFound),
    ];
    let mut mismatches = Vec::new();
    for (label, start_height, end_height, expected_code) in cases {
        let observed = first_block_range_status(&adapter, start_height, end_height).await?;
        if observed.code() != expected_code {
            mismatches.push(format!(
                "{label} ({start_height}..={end_height}): expected {expected_code:?}, observed {:?} \"{}\"",
                observed.code(),
                observed.message(),
            ));
        }
    }

    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(eyre::eyre!(mismatches.join("\n")))
    }
}

async fn first_block_range_status(
    adapter: &WalletServingAdapter,
    start_height: u64,
    end_height: u64,
) -> eyre::Result<tonic::Status> {
    let request = lightwalletd::BlockRange {
        start: Some(lightwalletd::BlockId {
            height: start_height,
            hash: Vec::new(),
        }),
        end: Some(lightwalletd::BlockId {
            height: end_height,
            hash: Vec::new(),
        }),
        pool_types: Vec::new(),
    };
    match adapter.get_block_range(Request::new(request)).await {
        Err(status) => Ok(status),
        Ok(response) => first_stream_error(response.into_inner()).await,
    }
}

pub(super) fn build_wallet_serving_adapter(
    store_fixture: &mut WalletServingStoreFixture,
) -> eyre::Result<WalletServingAdapter> {
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    build_wallet_serving_adapter_from_readers(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )
}

fn build_wallet_serving_adapter_from_readers(
    canonical_reader: Arc<dyn CanonicalReader>,
    wallet_reader: Arc<dyn WalletProjectionReader>,
) -> eyre::Result<WalletServingAdapter> {
    let serving_pair = Arc::new(WalletServingReadPair::new(canonical_reader, wallet_reader)?);
    let serving_pair_slot = WalletServingPairSlot::new(serving_pair);
    let query = WalletServingQuery::from_serving_pair_slot(serving_pair_slot);
    LightwalletdGrpcAdapter::from_admitted_compatibility_query(query).map_err(Into::into)
}

/// The regtest table a pre-NU7 node advertises, with NU6.3 moved to height 3
/// so the fixture chain reaches it and no upgrade remains pending.
fn pre_nu7_activations() -> eyre::Result<NetworkUpgradeActivations> {
    let activations = sample_regtest_upgrade_activations()
        .activations()
        .iter()
        .filter(|activation| activation.name != "NU7")
        .cloned()
        .map(|activation| {
            let activation_height = if activation.name == "NU6.3" {
                BlockHeight::new(3)
            } else {
                activation.activation_height
            };
            NetworkUpgradeActivation {
                activation_height,
                ..activation
            }
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// Builds a compatibility adapter over `store_fixture` whose wallet reader
/// counts the unspent outputs and pages it reads, with `response_limit` as
/// its UTXO response bound when one is given.
fn counting_utxo_adapter(
    store_fixture: &mut WalletServingStoreFixture,
    response_limit: Option<NonZeroU32>,
) -> eyre::Result<(WalletServingAdapter, UnspentOutputReads)> {
    gated_counting_utxo_adapter(store_fixture, response_limit, None, None)
}

/// Builds the adapter of [`counting_utxo_adapter`], whose unspent-output page
/// reads pass `unspent_page_gate` when one is given.
fn gated_counting_utxo_adapter(
    store_fixture: &mut WalletServingStoreFixture,
    response_limit: Option<NonZeroU32>,
    unspent_page_gate: Option<Arc<ConcurrentPageReadGate>>,
    unspent_page_faults: Option<UnspentPageFaults>,
) -> eyre::Result<(WalletServingAdapter, UnspentOutputReads)> {
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let outputs_read = UnspentOutputReads::default();
    let wallet_reader: Arc<dyn WalletProjectionReader> = Arc::new(CountingWalletReader {
        wallet_reader: RocksDbWalletReader::new(wallet_reader),
        unspent_output_reads: outputs_read.clone(),
        history_page_gate: None,
        unspent_page_gate,
        unspent_page_faults,
    });
    let adapter = match response_limit {
        None => build_wallet_serving_adapter_from_readers(
            Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
            wallet_reader,
        )?,
        Some(max_address_utxos) => {
            let serving_pair = Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
                wallet_reader,
            )?);
            LightwalletdGrpcAdapter::with_response_limits(
                WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
                    serving_pair,
                )),
                LightwalletdResponseLimits {
                    max_address_utxos,
                    ..LightwalletdResponseLimits::default()
                },
            )
        }
    };
    Ok((adapter, outputs_read))
}

/// Builds a store where `address_count` addresses each hold `utxo_count` UTXOs.
///
/// Each address receives its first three outputs at height 1 and the rest at
/// height 2, one per transaction.
fn busy_addresses_fixture(
    first_address_byte: u8,
    address_count: u32,
    utxo_count: u32,
) -> eyre::Result<(WalletServingStoreFixture, Vec<String>)> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    let mut chain = chain;
    let mut addresses = Vec::new();
    let first_height_outputs = utxo_count.min(OUTPUTS_PER_ADDRESS_AT_FIRST_HEIGHT);
    for address_offset in 0..address_count {
        let address =
            transparent_address(first_address_byte.wrapping_add(u8::try_from(address_offset)?));
        let script = address.script().as_raw_bytes().to_vec();
        for output in 0..utxo_count {
            let (height, tx_index) = if output < first_height_outputs {
                (1, address_offset * first_height_outputs + output)
            } else {
                (
                    2,
                    address_offset * (utxo_count - first_height_outputs)
                        + (output - first_height_outputs),
                )
            };
            let block = chain
                .block_at(BlockHeight::new(height))
                .ok_or_else(|| eyre::eyre!("UTXO fixture must include block {height}"))?
                .clone();
            let index = address_offset * utxo_count + output;
            let transaction_id = history_transaction_id(index);
            chain = chain
                .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                    transaction_id,
                    block.height,
                    block.hash,
                    tx_index,
                    history_transaction_bytes(index),
                ))
                .with_address_output_index(TransparentUnspentOutput::new(
                    script.clone(),
                    TransparentOutPoint::new(transaction_id, 0),
                    1,
                    block.height,
                    block.hash,
                ));
        }
        addresses.push(address.to_string());
    }
    let store_fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    Ok((store_fixture, addresses))
}

/// Builds a wallet-serving store whose address holds `utxo_count` UTXOs at
/// height 2, one per transaction, in transaction-index order.
pub(super) fn many_utxo_fixture(
    address_byte: u8,
    utxo_count: u32,
) -> eyre::Result<(WalletServingStoreFixture, String)> {
    let address = transparent_address(address_byte);
    let script = address.script().as_raw_bytes().to_vec();
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(2);
    let block_two = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre::eyre!("UTXO fixture must include block 2"))?
        .clone();
    let mut chain = chain;
    for index in 0..utxo_count {
        let transaction_id = history_transaction_id(index);
        chain = chain
            .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                transaction_id,
                block_two.height,
                block_two.hash,
                index,
                history_transaction_bytes(index),
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                script.clone(),
                TransparentOutPoint::new(transaction_id, 0),
                1,
                block_two.height,
                block_two.hash,
            ));
    }
    let store_fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    Ok((store_fixture, address.to_string()))
}

fn u32_to_usize(count: u32) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

fn transparent_address(byte: u8) -> ZebraTransparentAddress {
    ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, [byte; 20])
}

fn transparent_history_filter(
    address: String,
    start_height: u64,
    end_height: u64,
) -> lightwalletd::TransparentAddressBlockFilter {
    lightwalletd::TransparentAddressBlockFilter {
        address,
        range: Some(lightwalletd::BlockRange {
            start: Some(lightwalletd::BlockId {
                height: start_height,
                hash: Vec::new(),
            }),
            end: Some(lightwalletd::BlockId {
                height: end_height,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        }),
    }
}

fn history_filter_with_end(
    address: String,
    start_height: u64,
    end_height: Option<u64>,
) -> lightwalletd::TransparentAddressBlockFilter {
    lightwalletd::TransparentAddressBlockFilter {
        address,
        range: Some(lightwalletd::BlockRange {
            start: Some(lightwalletd::BlockId {
                height: start_height,
                hash: Vec::new(),
            }),
            end: end_height.map(|height| lightwalletd::BlockId {
                height,
                hash: Vec::new(),
            }),
            pool_types: Vec::new(),
        }),
    }
}

fn history_transaction_id(index: u32) -> TransactionId {
    let mut bytes = [0x71; 32];
    bytes[28..].copy_from_slice(&index.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn history_transaction_bytes(index: u32) -> Vec<u8> {
    format!("transparent-history-{index:04}").into_bytes()
}

async fn collect_stream<T, Stream>(mut stream: Stream) -> Result<Vec<T>, tonic::Status>
where
    Stream: tonic::codegen::tokio_stream::Stream<Item = Result<T, tonic::Status>> + Unpin,
{
    let mut items = Vec::new();
    while let Some(stream_result) = stream.next().await {
        items.push(stream_result?);
    }
    Ok(items)
}

/// Drains `stream` and returns the items it sent and the status it ended
/// with, if it failed.
async fn drain_until_error<T, Stream>(mut stream: Stream) -> (Vec<T>, Option<tonic::Status>)
where
    Stream: tonic::codegen::tokio_stream::Stream<Item = Result<T, tonic::Status>> + Unpin,
{
    let mut items = Vec::new();
    while let Some(received) = stream.next().await {
        match received {
            Ok(message) => items.push(message),
            Err(status) => return (items, Some(status)),
        }
    }
    (items, None)
}

async fn first_stream_error<T, Stream>(mut stream: Stream) -> eyre::Result<tonic::Status>
where
    Stream: tonic::codegen::tokio_stream::Stream<Item = Result<T, tonic::Status>> + Unpin,
{
    match stream.next().await {
        Some(Err(status)) => Ok(status),
        Some(Ok(_)) => Err(eyre::eyre!("expected stream error, received an item")),
        None => Err(eyre::eyre!("expected stream error, stream ended")),
    }
}

/// A wallet reader that counts the unspent outputs and pages it reads and
/// can hold back a history page or its unspent-output page reads.
struct CountingWalletReader {
    wallet_reader: RocksDbWalletReader,
    unspent_output_reads: UnspentOutputReads,
    history_page_gate: Option<Arc<HistoryPageGate>>,
    unspent_page_gate: Option<Arc<ConcurrentPageReadGate>>,
    unspent_page_faults: Option<UnspentPageFaults>,
}

/// Makes the unspent-output page reads of one address fail and those of
/// another never complete.
#[derive(Clone, Copy)]
struct UnspentPageFaults {
    failing: TransparentLockHash,
    stalled: TransparentLockHash,
}

/// The unspent outputs, and the storage pages holding them, that a
/// [`CountingWalletReader`] has read.
#[derive(Clone, Default)]
struct UnspentOutputReads(Arc<parking_lot::Mutex<UnspentOutputReadCounts>>);

#[derive(Default)]
struct UnspentOutputReadCounts {
    outputs: usize,
    pages: usize,
    received: usize,
    peak_buffered: usize,
}

impl UnspentOutputReads {
    fn record(&self, page: &zinder_wallet_projection::WalletAddressUnspentOutputsPage) {
        let mut counts = self.0.lock();
        counts.outputs += page.outputs.len();
        counts.pages += 1;
        counts.peak_buffered = counts.peak_buffered.max(counts.outputs - counts.received);
    }

    fn outputs(&self) -> usize {
        self.0.lock().outputs
    }

    fn pages(&self) -> usize {
        self.0.lock().pages
    }

    fn received_output(&self) {
        self.0.lock().received += 1;
    }

    fn peak_buffered_outputs(&self) -> usize {
        self.0.lock().peak_buffered
    }

    /// Returns the outputs read so far and resets the counters.
    fn take_outputs(&self) -> usize {
        std::mem::take(&mut *self.0.lock()).outputs
    }
}

/// Holds the second history page a request reads until the test releases it.
struct HistoryPageGate {
    pages_requested: AtomicUsize,
    released: tokio::sync::Semaphore,
}

impl HistoryPageGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            pages_requested: AtomicUsize::new(0),
            released: tokio::sync::Semaphore::new(0),
        })
    }

    /// Waits on the second page request since the last reset until the test
    /// releases it.
    async fn before_page(&self) {
        if self.pages_requested.fetch_add(1, Ordering::SeqCst) == 1
            && let Ok(release) = self.released.acquire().await
        {
            release.forget();
        }
    }

    /// Lets one held page request continue.
    fn release(&self) {
        self.released.add_permits(1);
    }
}

/// Holds every unspent-output page read until `opens_at` reads wait at once,
/// then lets every read through, and records the most reads in progress at
/// once.
///
/// Reads issued one after another never reach `opens_at`, so a caller that
/// waits for each read before it starts the next one stalls at the first.
struct ConcurrentPageReadGate {
    opens_at: usize,
    state: parking_lot::Mutex<ConcurrentPageReadGateState>,
    opened: tokio::sync::Notify,
}

#[derive(Default)]
struct ConcurrentPageReadGateState {
    in_progress: usize,
    peak_in_progress: usize,
    open: bool,
}

impl ConcurrentPageReadGate {
    fn new(opens_at: usize) -> Arc<Self> {
        Arc::new(Self {
            opens_at,
            state: parking_lot::Mutex::default(),
            opened: tokio::sync::Notify::new(),
        })
    }

    async fn around<Output>(&self, read: impl Future<Output = Output>) -> Output {
        if self.enter() {
            self.opened.notify_waiters();
        }
        loop {
            // Created before the check, so an opening in between still wakes it.
            let opened = self.opened.notified();
            if self.state.lock().open {
                break;
            }
            opened.await;
        }
        let output = read.await;
        self.state.lock().in_progress -= 1;
        output
    }

    /// Counts one more read in progress and reports whether the gate is open.
    fn enter(&self) -> bool {
        let mut state = self.state.lock();
        state.in_progress += 1;
        state.peak_in_progress = state.peak_in_progress.max(state.in_progress);
        state.open |= state.in_progress >= self.opens_at;
        state.open
    }

    fn peak_in_progress(&self) -> usize {
        self.state.lock().peak_in_progress
    }
}

#[async_trait::async_trait]
impl WalletProjectionReader for CountingWalletReader {
    fn network(&self) -> Network {
        self.wallet_reader.network()
    }

    fn ready_evidence(&self) -> &zinder_wallet_projection::WalletProjectionReadyEvidence {
        self.wallet_reader.ready_evidence()
    }

    async fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<zinder_wallet_projection::WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<zinder_wallet_projection::WalletAddressUnspentOutputsPage, StorageReadError> {
        if let Some(faults) = self.unspent_page_faults {
            if lock_hash == faults.failing {
                return Err(StorageReadError::ReadTaskFailed {
                    reason: "injected unspent-output page failure".to_owned(),
                });
            }
            if lock_hash == faults.stalled {
                std::future::pending::<()>().await;
            }
        }
        let read = self.wallet_reader.address_unspent_outputs_page_from_height(
            lock_hash,
            start_height,
            after,
            page_size,
        );
        let page = match &self.unspent_page_gate {
            Some(gate) => gate.around(read).await?,
            None => read.await?,
        };
        self.unspent_output_reads.record(&page);
        Ok(page)
    }

    async fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<zinder_wallet_projection::WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<zinder_wallet_projection::WalletAddressTransactionHistoryPage, StorageReadError>
    {
        if let Some(gate) = &self.history_page_gate {
            gate.before_page().await;
        }
        self.wallet_reader
            .address_transaction_history_range_page(lock_hash, height_range, after, page_size)
            .await
    }

    async fn total_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
    ) -> Result<u64, StorageReadError> {
        self.wallet_reader.total_address_balance(addresses).await
    }

    async fn outpoint_spend_statuses(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        end: SpendStatusReadEnd,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, StorageReadError> {
        self.wallet_reader
            .outpoint_spend_statuses(outpoints, end)
            .await
    }
}

/// A canonical reader that counts mined-transaction reads, each of which
/// reads the transaction's bytes, can hide or misplace one transaction, and can
/// refresh the served pair during a header read.
struct InstrumentedCanonicalReader {
    canonical_reader: RocksDbCanonicalReader,
    missing_transaction_id: Option<TransactionId>,
    misplaced_transaction_id: Option<TransactionId>,
    transaction_blob_reads: Arc<AtomicUsize>,
    refresh_on_header_read: PendingRefresh,
}

/// A pair that replaces the served one at the next header read.
type PendingRefresh = Arc<
    parking_lot::Mutex<
        Option<(
            zinder_query::WalletServingPairUpdater,
            Arc<WalletServingReadPair>,
        )>,
    >,
>;

impl InstrumentedCanonicalReader {
    fn new(canonical_reader: zinder_store::RocksDbCanonicalSecondary) -> eyre::Result<Self> {
        Ok(Self {
            canonical_reader: RocksDbCanonicalReader::new(canonical_reader)?,
            missing_transaction_id: None,
            misplaced_transaction_id: None,
            transaction_blob_reads: Arc::new(AtomicUsize::new(0)),
            refresh_on_header_read: Arc::default(),
        })
    }
}

#[async_trait::async_trait]
impl CanonicalReader for InstrumentedCanonicalReader {
    fn network(&self) -> Network {
        self.canonical_reader.network()
    }

    fn network_upgrade_schedule(&self) -> Option<&zinder_store::CanonicalActivationSchedule> {
        self.canonical_reader.network_upgrade_schedule()
    }

    fn raw_blob_retention(&self) -> RawBlobRetention {
        self.canonical_reader.raw_blob_retention()
    }

    fn event_fence(&self) -> CanonicalEventFence {
        self.canonical_reader.event_fence()
    }

    fn chain_epoch(&self) -> zinder_core::ChainEpoch {
        self.canonical_reader.chain_epoch()
    }

    fn history_bounds(&self) -> zinder_core::CanonicalHistoryBounds {
        self.canonical_reader.history_bounds()
    }

    fn sealed_tip_at_or_below(
        &self,
        height: zinder_core::BlockHeight,
    ) -> Option<zinder_core::BlockId> {
        self.canonical_reader.sealed_tip_at_or_below(height)
    }

    fn oldest_retained_event_sequence(&self) -> u64 {
        self.canonical_reader.oldest_retained_event_sequence()
    }

    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        self.canonical_reader.history_predecessor_digest()
    }

    async fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        let refresh = self.refresh_on_header_read.lock().take();
        if let Some((updater, next)) = refresh {
            updater
                .publish(next)
                .map_err(|error| StorageReadError::ReadTaskFailed {
                    reason: format!("injected refresh failed: {error}"),
                })?;
        }
        self.canonical_reader.block_header_at(height).await
    }

    async fn block_hash_lookup(
        &self,
        block_hash: zinder_core::BlockHash,
    ) -> Result<zinder_store::BlockHashLookup, StorageReadError> {
        self.canonical_reader.block_hash_lookup(block_hash).await
    }

    async fn block_header_by_hash(
        &self,
        block_hash: zinder_core::BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
        self.canonical_reader.block_header_by_hash(block_hash).await
    }

    async fn compact_block_by_hash(
        &self,
        block_hash: zinder_core::BlockHash,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.canonical_reader
            .compact_block_by_hash(block_hash)
            .await
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, StorageReadError> {
        self.canonical_reader.compact_block_at(height).await
    }

    async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.canonical_reader.compact_blocks_in_range(range).await
    }

    async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: zinder_store::HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.canonical_reader
            .compact_blocks_in_range_up_to(range, order, max_bytes)
            .await
    }

    async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
        self.canonical_reader.block_blob_at(height).await
    }

    async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
        self.canonical_reader.block_blobs_in_range(range).await
    }

    async fn mined_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        let transaction = self
            .canonical_reader
            .mined_transaction(transaction_id)
            .await?;
        if transaction.is_some() {
            self.transaction_blob_reads.fetch_add(1, Ordering::SeqCst);
        }
        if Some(transaction_id) == self.missing_transaction_id {
            return Ok(transaction.map(|transaction| IndexedTransaction {
                transaction_blob: None,
                ..transaction
            }));
        }
        if Some(transaction_id) == self.misplaced_transaction_id {
            return Ok(transaction.map(|mut transaction| {
                transaction.location.block_height = BlockHeight::new(1);
                transaction
            }));
        }
        Ok(transaction)
    }

    async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        self.canonical_reader
            .tree_state_checkpoint_at_or_before(height)
            .await
    }

    async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Result<Option<zinder_store::TreeStateLookup>, StorageReadError> {
        self.canonical_reader
            .tree_state_lookup(height, cancel)
            .await
    }

    async fn replay_tree_state(
        &self,
        replay: zinder_store::TreeStateReplay,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Result<Option<zinder_store::TreeStateReplayOutcome>, StorageReadError> {
        self.canonical_reader
            .replay_tree_state(replay, cancel)
            .await
    }

    async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
        self.canonical_reader.subtree_roots(range).await
    }

    async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<zinder_store::StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
        self.canonical_reader
            .wallet_chain_event_history(from_cursor, family, max_events)
            .await
    }

    async fn wallet_chain_event_resume_point(
        &self,

        family: ChainEventStreamFamily,
    ) -> Result<zinder_store::ChainEventsResumePoint, StorageReadError> {
        self.canonical_reader
            .wallet_chain_event_resume_point(family)
            .await
    }

    async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, StorageReadError> {
        self.canonical_reader
            .resolve_wallet_chain_event_stream_start(start, requested_family)
            .await
    }
}
