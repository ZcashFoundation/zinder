//! The wallet projection and `ExplorerQuery.TransactionDetail` over the Zakura
//! NU8 Regtest fixture chain, which mines version 7 coinbases, post-quantum
//! coins, and post-quantum spends.
//!
//! The wallet projection tracks post-quantum coins like script coins, and
//! `TransactionDetail` lists them apart from script outputs. The tests prove
//! that both serve every block from NU8 activation to the tip and that what
//! they report matches the node.

use std::{path::PathBuf, sync::Arc, time::Duration};

use eyre::{Result, eyre};
use tempfile::TempDir;
use zinder_core::wire::{decode_transparent_lock_hash, encode_rpc_transaction_id_hex};
use zinder_core::{
    BlockHeight, BlockId, TransparentLock, TransparentOutPoint, UnixTimestampMillis,
};
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_ingest::{CanonicalConstructionConfig, load_fresh_canonical};
use zinder_proto::v1::explorer::explorer_query_client::ExplorerQueryClient;
use zinder_proto::v1::{
    explorer::{
        SearchCandidate, SearchRequest, TransactionDetailRequest, TransactionDetailResponse,
        search_candidate,
    },
    ops::UpgradeNotDecodableDetail,
    wallet::{
        AddressLookup, LatestTreeStateCheckpointRequest, VisibleTipBlockRequest,
        address_lookup::Selector, wallet_query_client::WalletQueryClient,
    },
};
use zinder_proto::wire::{outpoint_from_message, post_quantum_lock_message};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
};
use zinder_runtime::{Readiness, ReadinessState, connect_zinder_grpc};
use zinder_source::{TransparentReceiver, parse_transparent_receiver};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    RocksDbCanonicalBuilder, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    MockNodeSource, NU8_ACTIVATION_HEIGHT, Nu8RegtestChain, Nu8TransactionOracle,
    WalletServingStoreFixture,
};
use zinder_wallet_rocksdb::RocksDbWalletSecondary;

use super::{
    Network, TEST_REORG_WINDOW, serve_wallet_slot_with_traffic_readiness, spawn_explorer_server,
};

mod address_reads;
mod view_reads;

/// A wallet address lookup by address text.
fn lookup(address: &str) -> AddressLookup {
    AddressLookup {
        selector: Some(Selector::Address(address.to_owned())),
    }
}

/// Builds the canonical store from every fixture block through production
/// construction, then projects the wallet store from it.
async fn publish_nu8_chain(chain: &Nu8RegtestChain) -> Result<WalletServingStoreFixture> {
    let (temporary, store_path, store) = build_nu8_canonical(chain).await?;
    WalletServingStoreFixture::from_published_canonical(
        temporary,
        &store_path,
        store,
        chain.activations(),
    )
}

/// Builds and publishes the canonical store from every fixture block through
/// production construction, returning the directory that holds it.
async fn build_nu8_canonical(
    chain: &Nu8RegtestChain,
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
        CanonicalReorgPolicy::new(TEST_REORG_WINDOW)?,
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
    Ok((temporary, store_path, store))
}

/// Every transaction from NU8 activation to the tip, with its block height.
fn nu8_transactions(chain: &Nu8RegtestChain) -> Vec<(BlockHeight, &Nu8TransactionOracle)> {
    chain
        .source_blocks()
        .range(NU8_ACTIVATION_HEIGHT..)
        .flat_map(|(height, _)| {
            chain
                .oracles(*height)
                .iter()
                .map(move |oracle| (*height, oracle))
        })
        .collect()
}

/// Checks that the wallet tracks each script and post-quantum output exactly
/// once, an unspent one at the node's value and a post-quantum one under the
/// node's lock.
fn assert_wallet_tracks_every_coin(
    wallet: &RocksDbWalletSecondary,
    height: BlockHeight,
    oracle: &Nu8TransactionOracle,
) -> Result<()> {
    let post_quantum_outputs = oracle.post_quantum_outputs.iter().map(|output| {
        (
            output.output_index,
            output.value_zat,
            Some(TransparentLock::PostQuantum {
                format: output.format,
                scheme: output.scheme,
                commitment: output.commitment,
            }),
        )
    });
    let outputs = oracle
        .script_outputs
        .iter()
        .map(|(output_index, value_zat)| (*output_index, *value_zat, None))
        .chain(post_quantum_outputs);
    for (output_index, value_zat, post_quantum_lock) in outputs {
        let outpoint = TransparentOutPoint::new(oracle.transaction_id, output_index);
        let unspent = wallet.find_unspent_output(outpoint)?;
        let spent = wallet.find_spent_output(outpoint)?;
        assert!(
            unspent.is_some() != spent.is_some(),
            "{height:?} {outpoint:?} must be tracked exactly once"
        );
        if let Some(unspent) = unspent {
            assert_eq!(unspent.value_zat, value_zat, "{height:?} {outpoint:?}");
            if let Some(lock) = post_quantum_lock {
                assert_eq!(unspent.lock, lock, "{height:?} {outpoint:?}");
            }
        }
    }
    Ok(())
}

/// The fee a version 7 transaction states, which is the only paid fee a
/// detail reports without the views.
fn stated_fee_zat(oracle: &Nu8TransactionOracle) -> Option<u64> {
    (oracle.version == 7 && !oracle.is_coinbase)
        .then_some(oracle.explicit_fee_zat)
        .flatten()
}

/// Checks that a detail reports `paid_fee_zat`, and the node's script
/// outputs and post-quantum inputs and outputs.
fn assert_detail_matches_the_node(
    detail: &TransactionDetailResponse,
    height: BlockHeight,
    oracle: &Nu8TransactionOracle,
    paid_fee_zat: Option<u64>,
) -> Result<()> {
    let facts = detail
        .facts
        .as_ref()
        .ok_or_else(|| eyre!("{height:?}: the detail has no facts"))?;
    assert_eq!(
        facts.transaction_id,
        encode_rpc_transaction_id_hex(oracle.transaction_id)
    );
    assert_eq!(facts.is_coinbase, oracle.is_coinbase, "{height:?}");
    assert_eq!(detail.paid_fee_zat, paid_fee_zat, "{height:?}");

    let listed_outputs: Vec<_> = detail
        .transparent_outputs
        .iter()
        .map(|output| {
            (
                output.output_index,
                output.output.as_ref().map_or(0, |output| output.value_zat),
            )
        })
        .collect();
    assert_eq!(listed_outputs, oracle.script_outputs, "{height:?}");
    let counts = facts
        .counts
        .as_ref()
        .ok_or_else(|| eyre!("{height:?}: the detail has no component counts"))?;
    assert_eq!(
        usize::try_from(counts.transparent_output_count)?,
        oracle.script_outputs.len() + oracle.post_quantum_outputs.len(),
        "{height:?}"
    );
    if !oracle.is_coinbase {
        assert_eq!(
            usize::try_from(counts.transparent_input_count)?,
            detail.transparent_inputs.len() + detail.post_quantum_inputs.len(),
            "{height:?}"
        );
    }
    assert_post_quantum_parts_match_the_node(detail, height, oracle)
}

/// Checks that a detail lists the node's post-quantum outputs, with their
/// values and locks, and the outpoints its post-quantum inputs spend.
fn assert_post_quantum_parts_match_the_node(
    detail: &TransactionDetailResponse,
    height: BlockHeight,
    oracle: &Nu8TransactionOracle,
) -> Result<()> {
    let outputs: Vec<_> = detail
        .post_quantum_outputs
        .iter()
        .map(|output| (output.output_index, output.value_zat, output.lock.clone()))
        .collect();
    let expected: Vec<_> = oracle
        .post_quantum_outputs
        .iter()
        .map(|output| {
            (
                output.output_index,
                output.value_zat,
                Some(post_quantum_lock_message(
                    output.format,
                    output.scheme,
                    &output.commitment,
                )),
            )
        })
        .collect();
    assert_eq!(outputs, expected, "{height:?}");
    let inputs = detail
        .post_quantum_inputs
        .iter()
        .map(|input| {
            let outpoint = input
                .spent_outpoint
                .as_ref()
                .ok_or_else(|| eyre!("{height:?}: a post-quantum input has no outpoint"))?;
            Ok(outpoint_from_message("spent_outpoint", outpoint)?)
        })
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(inputs, oracle.post_quantum_inputs, "{height:?}");
    assert_eq!(inputs.len(), oracle.post_quantum_inputs.len(), "{height:?}");
    Ok(())
}

/// Without an upgrade hold, the tip answers a hold would refuse serve the
/// fixture tip. With one above the tip, the mined NU8 transactions' details
/// keep serving.
#[tokio::test]
async fn wallet_and_transaction_detail_serve_every_nu8_block_without_a_false_value() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let mut wallet_fixture = publish_nu8_chain(&chain).await?;
    let (canonical, wallet) = wallet_fixture.take_readers()?;
    let transactions = nu8_transactions(&chain);
    assert!(
        transactions
            .iter()
            .any(|(_, oracle)| !oracle.post_quantum_inputs.is_empty()),
        "the fixture must spend a post-quantum coin"
    );
    for (height, oracle) in &transactions {
        assert_wallet_tracks_every_coin(&wallet, *height, oracle)?;
    }

    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let tip_height = chain.tip()?.height.value();
    let readiness = Readiness::new(ReadinessState::ready(Some(tip_height)));
    let (wallet_server, _ingest_control) = serve_wallet_slot_with_traffic_readiness(
        WalletServingPairSlot::new(serving_pair),
        Some(readiness.clone()),
    )
    .await?;
    let wallet_endpoint = format!("http://{}", wallet_server.addr);
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_wallet_query_endpoint(wallet_endpoint.clone());
    let (explorer_server, mut client) = spawn_explorer_server(adapter).await?;
    let mut wallet_client =
        WalletQueryClient::new(connect_zinder_grpc(&wallet_endpoint, None).await?);

    let mut outcome = assert_tip_answers_serve(&mut wallet_client, tip_height).await;
    for (height, oracle) in &transactions {
        if outcome.is_err() {
            break;
        }
        outcome = client
            .transaction_detail(TransactionDetailRequest {
                transaction_id: encode_rpc_transaction_id_hex(oracle.transaction_id),
                at_epoch_id: None,
            })
            .await
            .map_err(|status| eyre!("{height:?}: TransactionDetail refused: {status:?}"))
            .and_then(|detail| {
                assert_detail_matches_the_node(
                    &detail.into_inner(),
                    *height,
                    oracle,
                    stated_fee_zat(oracle),
                )
            });
    }
    if outcome.is_ok() {
        // A hold above the tip refuses the unpinned tip read, while the
        // details of the mined NU8 transactions keep serving the held view.
        readiness.set(ReadinessState::upgrade_not_decodable(
            UpgradeNotDecodableDetail {
                height: tip_height + 1,
                consensus_branch_id: 0xFFFF_FFF0,
                transaction_version: None,
            },
            Some(tip_height),
        ));
        outcome =
            assert_held_view_serves_nu8_details(&mut wallet_client, &mut client, &transactions)
                .await;
    }
    explorer_server.shutdown().await?;
    wallet_server.shutdown().await?;
    outcome
}

/// Checks that the unpinned tip block and tree state, which an upgrade hold
/// refuses, serve the fixture tip while no hold is active.
async fn assert_tip_answers_serve(
    wallet_client: &mut WalletQueryClient<zinder_runtime::AuthenticatedChannel>,
    tip_height: u32,
) -> Result<()> {
    let tip = wallet_client
        .visible_tip_block(VisibleTipBlockRequest::default())
        .await?
        .into_inner();
    assert_eq!(
        tip.visible_tip_block.map(|block| block.height),
        Some(tip_height)
    );
    let tree_state = wallet_client
        .latest_tree_state_checkpoint(LatestTreeStateCheckpointRequest::default())
        .await?
        .into_inner();
    assert_eq!(tree_state.height, tip_height);
    Ok(())
}

async fn assert_held_view_serves_nu8_details(
    wallet_client: &mut WalletQueryClient<zinder_runtime::AuthenticatedChannel>,
    client: &mut ExplorerQueryClient<zinder_runtime::AuthenticatedChannel>,
    transactions: &[(BlockHeight, &Nu8TransactionOracle)],
) -> Result<()> {
    let refused = wallet_client
        .visible_tip_block(VisibleTipBlockRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("a held writer's last block was served as the tip"))?;
    assert!(
        zinder_proto::wire::upgrade_not_decodable_refusal(&refused).is_some(),
        "{refused:?}"
    );
    for (height, oracle) in transactions {
        let detail = client
            .transaction_detail(TransactionDetailRequest {
                transaction_id: encode_rpc_transaction_id_hex(oracle.transaction_id),
                at_epoch_id: None,
            })
            .await
            .map_err(|status| eyre!("{height:?}: held TransactionDetail refused: {status:?}"))?;
        assert_detail_matches_the_node(
            &detail.into_inner(),
            *height,
            oracle,
            stated_fee_zat(oracle),
        )?;
    }
    Ok(())
}

/// `Search` finds every post-quantum lookup string the fixture node knows as
/// a transparent address keyed by the lock hash the address reads take.
#[tokio::test]
async fn search_finds_every_post_quantum_address_as_a_transparent_address() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let mut wallet_fixture = publish_nu8_chain(&chain).await?;
    let (canonical, wallet) = wallet_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let (wallet_server, _ingest_control) =
        serve_wallet_slot_with_traffic_readiness(WalletServingPairSlot::new(serving_pair), None)
            .await?;
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_wallet_query_endpoint(format!("http://{}", wallet_server.addr));
    let (explorer_server, mut client) = spawn_explorer_server(adapter).await?;
    let mut outcome = Ok(());
    for lookup_string in chain.post_quantum_lookup_strings() {
        outcome = assert_search_finds_post_quantum_address(&mut client, lookup_string).await;
        if outcome.is_err() {
            break;
        }
    }
    explorer_server.shutdown().await?;
    wallet_server.shutdown().await?;
    outcome
}

async fn assert_search_finds_post_quantum_address(
    client: &mut ExplorerQueryClient<zinder_runtime::AuthenticatedChannel>,
    lookup_string: &str,
) -> Result<()> {
    let candidates = client
        .search(SearchRequest {
            query: lookup_string.to_owned(),
        })
        .await
        .map_err(|status| eyre!("{lookup_string}: Search refused: {status:?}"))?
        .into_inner()
        .candidates;
    let [
        SearchCandidate {
            r#match: Some(search_candidate::Match::TransparentAddress(found)),
            ..
        },
    ] = candidates.as_slice()
    else {
        return Err(eyre!("{lookup_string}: {candidates:?}"));
    };
    let receiver = parse_transparent_receiver(lookup_string, Network::ZcashRegtest)?;
    let TransparentReceiver::PostQuantum(lookup) = &receiver else {
        return Err(eyre!("{lookup_string} is not a lookup string"));
    };
    assert_eq!(found.canonical_form, lookup_string);
    assert_eq!(
        decode_transparent_lock_hash(&found.lock_hash)?,
        receiver.lock_hash(),
        "{lookup_string}"
    );
    assert!(!found.is_p2pkh, "{lookup_string}");
    assert_eq!(
        found.post_quantum,
        Some(post_quantum_lock_message(
            lookup.format(),
            lookup.scheme(),
            lookup.commitment()
        )),
        "{lookup_string}"
    );
    Ok(())
}
