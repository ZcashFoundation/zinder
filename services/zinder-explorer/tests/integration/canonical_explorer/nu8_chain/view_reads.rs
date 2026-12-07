//! View-backed `ExplorerQuery` reads over the NU8 fixture chain, compared with
//! the node's recorded answers.
//!
//! The materialized-view tailer builds the views from the whole chain, as a
//! fresh Explorer deployment does. Post-quantum input values, post-quantum
//! output spends, address activity, deltas, and ranking, block transactions,
//! and the block production series then serve what the node reports.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use eyre::{Result, eyre};
use parking_lot::RwLock;
use tempfile::TempDir;
use zinder_core::wire::encode_rpc_transaction_id_hex;
use zinder_core::{
    BlockHeight, NetworkUpgradeActivations, TransactionId, TransparentLockHash, TransparentOutPoint,
};
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_proto::v1::explorer::{
    BlockDetailRequest, BlockProductionSeriesRequest, PostQuantumInput, PostQuantumOutput,
    TransactionDetailRequest, TransparentAddressActivityRequest, TransparentAddressDeltasRequest,
    TransparentAddressRankingRequest, TransparentAddressRankingResponse, block_detail_request,
    explorer_query_client::ExplorerQueryClient, transparent_address_ranking_entry,
};
use zinder_proto::v1::wallet::TransparentOutput;
use zinder_proto::wire::{outpoint_from_message, post_quantum_lock_message};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
};
use zinder_runtime::AuthenticatedChannel;
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbResourceBudget,
};
use zinder_testkit::{
    NU8_ACTIVATION_HEIGHT, Nu8AddressAnswer, Nu8ChainState, Nu8PostQuantumOutput, Nu8RegtestChain,
    Nu8TransactionOracle, WalletServingStoreFixture,
    open_test_materialized_view_store_for_canonical,
};

use super::super::{
    ServerHandle, TEST_REORG_WINDOW, build_tailer, open_explorer_secondaries, serve_wallet_slot,
    spawn_explorer_server,
};
use super::{
    Network, assert_detail_matches_the_node, build_nu8_canonical, lookup, nu8_transactions,
};

type ExplorerClient = ExplorerQueryClient<AuthenticatedChannel>;

/// What the node's answers say about the chain's transparent coins.
struct NodeCoins {
    /// Value of every script and post-quantum output, by outpoint.
    values: HashMap<TransparentOutPoint, u64>,
    /// The spending transaction, post-quantum input index, and spending
    /// height of every spent post-quantum outpoint.
    post_quantum_spends: HashMap<TransparentOutPoint, (TransactionId, u32, BlockHeight)>,
}

impl NodeCoins {
    fn from_chain(chain: &Nu8RegtestChain) -> Result<Self> {
        let mut values = HashMap::new();
        let mut post_quantum_spends = HashMap::new();
        for height in chain.source_blocks().keys() {
            for oracle in chain.oracles(*height) {
                let outputs = oracle.script_outputs.iter().copied().chain(
                    oracle
                        .post_quantum_outputs
                        .iter()
                        .map(|output| (output.output_index, output.value_zat)),
                );
                for (output_index, value_zat) in outputs {
                    let outpoint = TransparentOutPoint::new(oracle.transaction_id, output_index);
                    values.insert(outpoint, value_zat);
                }
                for (input_index, outpoint) in oracle.post_quantum_inputs.iter().enumerate() {
                    let spend = (oracle.transaction_id, u32::try_from(input_index)?, *height);
                    post_quantum_spends.insert(*outpoint, spend);
                }
            }
        }
        Ok(Self {
            values,
            post_quantum_spends,
        })
    }

    /// The fee the node's answers imply: the stated fee of a version 7
    /// transaction, and otherwise what the inputs spend beyond the outputs.
    /// The fixture's earlier-version spends are all transparent, so no
    /// shielded value enters that difference.
    fn paid_fee_zat(&self, oracle: &Nu8TransactionOracle) -> Result<Option<u64>> {
        if oracle.is_coinbase {
            return Ok(None);
        }
        if oracle.version == 7 {
            return Ok(oracle.explicit_fee_zat);
        }
        let input_total_zat = oracle
            .script_inputs
            .iter()
            .chain(&oracle.post_quantum_inputs)
            .map(|outpoint| {
                self.values
                    .get(outpoint)
                    .copied()
                    .ok_or_else(|| eyre!("the node never mined {outpoint:?}"))
            })
            .sum::<Result<u64>>()?;
        Ok(input_total_zat.checked_sub(oracle.output_total_zat()))
    }

    /// The node's spender of a post-quantum outpoint, in the wire's terms:
    /// spending transaction id, input index, and spending height.
    fn spender(&self, outpoint: TransparentOutPoint) -> Option<(String, u32, u32)> {
        self.post_quantum_spends
            .get(&outpoint)
            .map(|(transaction_id, input_index, height)| {
                (
                    encode_rpc_transaction_id_hex(*transaction_id),
                    *input_index,
                    height.value(),
                )
            })
    }
}

/// An Explorer serving the NU8 chain from a canonical store, views the
/// tailer built from it, and the wallet projected from it.
struct Nu8Explorer {
    client: ExplorerClient,
    explorer_server: ServerHandle,
    wallet_server: ServerHandle,
    _ingest_control: zinder_testkit::IngestControlFixture,
    _wallet_fixture: WalletServingStoreFixture,
    _secondaries: TempDir,
}

impl Nu8Explorer {
    async fn start(chain: &Nu8RegtestChain) -> Result<Self> {
        let (temporary, store_path, store) = build_nu8_canonical(chain).await?;
        let secondaries = TempDir::new()?;
        materialize_views(&store_path, secondaries.path(), chain.activations())?;
        let (canonical_secondary, view_secondary) =
            open_explorer_secondaries(&store_path, secondaries.path())?;
        let mut wallet_fixture = WalletServingStoreFixture::from_published_canonical(
            temporary,
            &store_path,
            store,
            chain.activations(),
        )?;
        let (canonical, wallet) = wallet_fixture.take_readers()?;
        let serving_pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        let (wallet_server, ingest_control) =
            serve_wallet_slot(WalletServingPairSlot::new(serving_pair)).await?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: Network::ZcashRegtest,
        })
        .with_canonical_store(Arc::new(RwLock::new(canonical_secondary)))
        .with_materialized_view_store(view_secondary)
        .with_wallet_query_endpoint(format!("http://{}", wallet_server.addr))
        .with_prevout_resolution_online(true);
        let (explorer_server, client) = spawn_explorer_server(adapter).await?;
        Ok(Self {
            client,
            explorer_server,
            wallet_server,
            _ingest_control: ingest_control,
            _wallet_fixture: wallet_fixture,
            _secondaries: secondaries,
        })
    }

    async fn shutdown(self) -> Result<()> {
        self.explorer_server.shutdown().await?;
        self.wallet_server.shutdown().await
    }
}

/// Builds every bundled view from the published canonical store, as the
/// tailer of a fresh deployment does.
fn materialize_views(
    store_path: &Path,
    secondaries: &Path,
    activations: &NetworkUpgradeActivations,
) -> Result<()> {
    let view_primary = open_test_materialized_view_store_for_canonical(store_path)?;
    let tail_canonical = RocksDbCanonicalSecondary::open_ready(
        store_path,
        secondaries.join("tail-canonical"),
        activations,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(TEST_REORG_WINDOW)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    build_tailer(
        Arc::new(RwLock::new(tail_canonical)),
        view_primary,
        Arc::new(activations.clone()),
    )
    .catch_up()?;
    Ok(())
}

/// `TransactionDetail` resolves every post-quantum input's value and every
/// post-quantum output's spender from the views, as the node reports them.
#[tokio::test]
async fn transaction_detail_resolves_post_quantum_values_and_spends_from_the_views() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let coins = NodeCoins::from_chain(&chain)?;
    assert!(
        !coins.post_quantum_spends.is_empty(),
        "the fixture must spend a post-quantum coin"
    );
    let mut explorer = Nu8Explorer::start(&chain).await?;
    let mut outcome = Ok(());
    for (height, oracle) in nu8_transactions(&chain) {
        outcome =
            assert_detail_view_parts_match_the_node(&mut explorer.client, &coins, height, oracle)
                .await;
        if outcome.is_err() {
            break;
        }
    }
    explorer.shutdown().await?;
    outcome
}

async fn assert_detail_view_parts_match_the_node(
    client: &mut ExplorerClient,
    coins: &NodeCoins,
    height: BlockHeight,
    oracle: &Nu8TransactionOracle,
) -> Result<()> {
    let detail = client
        .transaction_detail(TransactionDetailRequest {
            transaction_id: encode_rpc_transaction_id_hex(oracle.transaction_id),
            at_epoch_id: None,
        })
        .await
        .map_err(|status| eyre!("{height:?}: TransactionDetail refused: {status:?}"))?
        .into_inner();
    assert_detail_matches_the_node(&detail, height, oracle, coins.paid_fee_zat(oracle)?)?;
    assert_eq!(
        post_quantum_input_values(&detail.post_quantum_inputs)?,
        expected_post_quantum_input_values(coins, oracle),
        "{height:?}: post-quantum input values"
    );
    let spenders: Vec<_> = detail
        .post_quantum_outputs
        .iter()
        .map(|output| {
            output.spent_by.as_ref().map(|spend| {
                (
                    spend.spending_transaction_id.clone(),
                    spend.input_index,
                    spend
                        .spending_block
                        .as_ref()
                        .map_or(0, |block| block.height),
                )
            })
        })
        .collect();
    let expected: Vec<_> = oracle
        .post_quantum_outputs
        .iter()
        .map(|output| {
            coins.spender(TransparentOutPoint::new(
                oracle.transaction_id,
                output.output_index,
            ))
        })
        .collect();
    assert_eq!(spenders, expected, "{height:?}: post-quantum spenders");
    Ok(())
}

fn post_quantum_input_values(
    inputs: &[PostQuantumInput],
) -> Result<Vec<(TransparentOutPoint, Option<u64>)>> {
    inputs
        .iter()
        .map(|input| {
            let outpoint = input
                .spent_outpoint
                .as_ref()
                .ok_or_else(|| eyre!("a post-quantum input has no outpoint"))?;
            Ok((
                outpoint_from_message("spent_outpoint", outpoint)?,
                input.value_zat,
            ))
        })
        .collect()
}

fn expected_post_quantum_input_values(
    coins: &NodeCoins,
    oracle: &Nu8TransactionOracle,
) -> Vec<(TransparentOutPoint, Option<u64>)> {
    oracle
        .post_quantum_inputs
        .iter()
        .map(|outpoint| (*outpoint, coins.values.get(outpoint).copied()))
        .collect()
}

fn expected_post_quantum_outputs(outputs: &[Nu8PostQuantumOutput]) -> Vec<PostQuantumOutput> {
    outputs
        .iter()
        .map(|output| PostQuantumOutput {
            output_index: output.output_index,
            value_zat: output.value_zat,
            lock: Some(post_quantum_lock_message(
                output.format,
                output.scheme,
                &output.commitment,
            )),
            spent_by: None,
        })
        .collect()
}

fn script_output_values(outputs: &[TransparentOutput]) -> Vec<u64> {
    outputs.iter().map(|output| output.value_zat).collect()
}

fn expected_script_output_values(oracle: &Nu8TransactionOracle) -> Vec<u64> {
    oracle
        .script_outputs
        .iter()
        .map(|(_, value_zat)| *value_zat)
        .collect()
}

/// `BlockTransactions` lists every NU8 block's transactions with the node's
/// outputs and the values of the coins their inputs spend.
#[tokio::test]
async fn block_transactions_list_the_node_outputs_and_resolved_input_values() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let coins = NodeCoins::from_chain(&chain)?;
    let mut explorer = Nu8Explorer::start(&chain).await?;
    let mut outcome = Ok(());
    for height in chain
        .source_blocks()
        .range(NU8_ACTIVATION_HEIGHT..)
        .map(|(height, _)| *height)
    {
        outcome = assert_block_transactions_match_the_node(
            &mut explorer.client,
            &coins,
            height,
            chain.oracles(height),
        )
        .await;
        if outcome.is_err() {
            break;
        }
    }
    explorer.shutdown().await?;
    outcome
}

async fn assert_block_transactions_match_the_node(
    client: &mut ExplorerClient,
    coins: &NodeCoins,
    height: BlockHeight,
    oracles: &[Nu8TransactionOracle],
) -> Result<()> {
    let response = client
        .block_transactions(BlockDetailRequest {
            selector: Some(block_detail_request::Selector::BlockHeight(height.value())),
            at_epoch_id: None,
        })
        .await
        .map_err(|status| eyre!("{height:?}: BlockTransactions refused: {status:?}"))?
        .into_inner();
    let listed: Vec<_> = response
        .transactions
        .iter()
        .map(|transaction| transaction.transaction_id.clone())
        .collect();
    let expected: Vec<_> = oracles
        .iter()
        .map(|oracle| encode_rpc_transaction_id_hex(oracle.transaction_id))
        .collect();
    assert_eq!(listed, expected, "{height:?}");
    for (transaction, oracle) in response.transactions.iter().zip(oracles) {
        assert_eq!(
            script_output_values(&transaction.transparent_outputs),
            expected_script_output_values(oracle),
            "{height:?}"
        );
        assert_eq!(
            transaction.post_quantum_outputs,
            expected_post_quantum_outputs(&oracle.post_quantum_outputs),
            "{height:?}"
        );
        assert_eq!(
            post_quantum_input_values(&transaction.post_quantum_inputs)?,
            expected_post_quantum_input_values(coins, oracle),
            "{height:?}"
        );
        let script_inputs = transaction
            .transparent_inputs
            .iter()
            .map(|input| {
                let outpoint = input
                    .spent_outpoint
                    .as_ref()
                    .ok_or_else(|| eyre!("{height:?}: a script input has no outpoint"))?;
                Ok((
                    outpoint_from_message("spent_outpoint", outpoint)?,
                    input.value_zat,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let expected_script_inputs: Vec<_> = oracle
            .script_inputs
            .iter()
            .map(|outpoint| (*outpoint, coins.values.get(outpoint).copied()))
            .collect();
        assert_eq!(script_inputs, expected_script_inputs, "{height:?}");
    }
    Ok(())
}

/// `BlockProductionSeries` reports each NU8 block's coinbase as the node
/// mined it, with a reward that counts every coinbase output.
#[tokio::test]
async fn block_production_series_reports_the_node_coinbases() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let tip_height = chain.tip()?.height;
    let mut explorer = Nu8Explorer::start(&chain).await?;
    let outcome = explorer
        .client
        .block_production_series(BlockProductionSeriesRequest {
            start_height: NU8_ACTIVATION_HEIGHT.value(),
            end_height: tip_height.value(),
            at_epoch_id: None,
        })
        .await
        .map_err(|status| eyre!("BlockProductionSeries refused: {status:?}"))
        .and_then(|response| {
            let series = response.into_inner();
            assert_eq!(series.missing_block_count, 0);
            let expected_count = tip_height.value() - NU8_ACTIVATION_HEIGHT.value() + 1;
            assert_eq!(series.covered_block_count, expected_count);
            assert_eq!(u32::try_from(series.points.len())?, expected_count);
            series
                .points
                .iter()
                .try_for_each(|point| assert_point_matches_the_node(&chain, point))
        });
    explorer.shutdown().await?;
    outcome
}

fn assert_point_matches_the_node(
    chain: &Nu8RegtestChain,
    point: &zinder_proto::v1::explorer::BlockProductionPoint,
) -> Result<()> {
    let summary = point
        .summary
        .as_ref()
        .ok_or_else(|| eyre!("a production point has no summary"))?;
    let height = BlockHeight::new(summary.block_height);
    let oracles = chain.oracles(height);
    let coinbase_oracle = oracles
        .iter()
        .find(|oracle| oracle.is_coinbase)
        .ok_or_else(|| eyre!("{height:?}: the node lists no coinbase"))?;
    let coinbase = point
        .coinbase
        .as_ref()
        .ok_or_else(|| eyre!("{height:?}: a production point has no coinbase"))?;
    assert_eq!(
        coinbase.transaction_id,
        encode_rpc_transaction_id_hex(coinbase_oracle.transaction_id),
        "{height:?}"
    );
    assert_eq!(
        script_output_values(&coinbase.transparent_outputs),
        expected_script_output_values(coinbase_oracle),
        "{height:?}"
    );
    assert_eq!(
        coinbase.post_quantum_outputs,
        expected_post_quantum_outputs(&coinbase_oracle.post_quantum_outputs),
        "{height:?}"
    );
    assert_eq!(
        summary.coinbase_reward_zat,
        coinbase_oracle.output_total_zat(),
        "{height:?}"
    );
    assert_eq!(
        usize::try_from(summary.transaction_count)?,
        oracles.len(),
        "{height:?}"
    );
    Ok(())
}

/// Address activity, deltas, and ranking report every captured address,
/// script and post-quantum alike, with the node's balance, received total,
/// and history.
#[tokio::test]
async fn address_views_match_the_node_at_the_fixture_tip() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let tip_height = chain.tip()?.height;
    let mut explorer = Nu8Explorer::start(&chain).await?;
    let mut outcome = assert_ranking_matches_the_node(&mut explorer.client, &capture.answers).await;
    for (address, answer) in &capture.answers {
        if outcome.is_err() {
            break;
        }
        outcome =
            assert_activity_matches_the_node(&mut explorer.client, address, answer, tip_height)
                .await;
        if outcome.is_ok() {
            outcome =
                assert_deltas_match_the_node(&mut explorer.client, address, answer, tip_height)
                    .await;
        }
    }
    explorer.shutdown().await?;
    outcome
}

fn node_transaction_ids(answer: &Nu8AddressAnswer) -> Vec<String> {
    answer
        .transaction_ids
        .iter()
        .map(|transaction_id| encode_rpc_transaction_id_hex(*transaction_id))
        .collect()
}

async fn assert_activity_matches_the_node(
    client: &mut ExplorerClient,
    address: &str,
    answer: &Nu8AddressAnswer,
    tip_height: BlockHeight,
) -> Result<()> {
    let mut entries = Vec::new();
    let mut summary = None;
    let mut from_cursor = Vec::new();
    loop {
        let page = client
            .transparent_address_activity(TransparentAddressActivityRequest {
                address: Some(lookup(address)),
                end_height: tip_height.value(),
                from_cursor,
                ..TransparentAddressActivityRequest::default()
            })
            .await
            .map_err(|status| eyre!("{address}: activity refused: {status:?}"))?
            .into_inner();
        summary = summary.or(page.summary);
        entries.extend(page.entries);
        if page.next_cursor.is_empty() {
            break;
        }
        from_cursor = page.next_cursor;
    }
    let summary = summary.ok_or_else(|| eyre!("{address}: activity has no summary"))?;
    assert_eq!(summary.balance_zat, answer.balance_zat, "{address}");
    // Lifetime totals are absent for an address with no history.
    let received_zat = (!answer.transaction_ids.is_empty()).then_some(answer.received_zat);
    assert_eq!(summary.total_received_zat, received_zat, "{address}");
    // Activity lists the newest block first and each block's transactions in
    // block order, so a stable sort by height gives the node's chain order.
    let mut chain_order: Vec<_> = entries
        .iter()
        .map(|entry| (entry.block_height, entry.transaction_id.clone()))
        .collect();
    chain_order.sort_by_key(|(block_height, _)| *block_height);
    let transaction_ids: Vec<_> = chain_order
        .into_iter()
        .map(|(_, transaction_id)| transaction_id)
        .collect();
    assert_eq!(transaction_ids, node_transaction_ids(answer), "{address}");
    let net_value_zat = entries
        .iter()
        .map(|entry| {
            entry
                .net_value_zat
                .ok_or_else(|| eyre!("{address}: an activity entry has no net value"))
        })
        .sum::<Result<i64>>()?;
    assert_eq!(
        net_value_zat,
        i64::try_from(answer.balance_zat)?,
        "{address}"
    );
    Ok(())
}

async fn assert_deltas_match_the_node(
    client: &mut ExplorerClient,
    address: &str,
    answer: &Nu8AddressAnswer,
    tip_height: BlockHeight,
) -> Result<()> {
    let mut entries = Vec::new();
    let mut from_cursor = Vec::new();
    loop {
        let page = client
            .transparent_address_deltas(TransparentAddressDeltasRequest {
                address: Some(lookup(address)),
                end_height: tip_height.value(),
                from_cursor,
                ..TransparentAddressDeltasRequest::default()
            })
            .await
            .map_err(|status| eyre!("{address}: deltas refused: {status:?}"))?
            .into_inner();
        entries.extend(page.entries);
        if page.next_cursor.is_empty() {
            break;
        }
        from_cursor = page.next_cursor;
    }
    let mut transaction_ids: Vec<String> = Vec::new();
    for entry in &entries {
        if transaction_ids.last() != Some(&entry.transaction_id) {
            transaction_ids.push(entry.transaction_id.clone());
        }
    }
    assert_eq!(transaction_ids, node_transaction_ids(answer), "{address}");
    let received_zat: i64 = entries
        .iter()
        .map(|entry| entry.value_zat)
        .filter(|value_zat| *value_zat > 0)
        .sum();
    assert_eq!(
        received_zat,
        i64::try_from(answer.received_zat)?,
        "{address}"
    );
    let balance_zat: i64 = entries.iter().map(|entry| entry.value_zat).sum();
    assert_eq!(balance_zat, i64::try_from(answer.balance_zat)?, "{address}");
    Ok(())
}

/// The ranking holds exactly the captured addresses with a positive balance,
/// each at the node's balance.
async fn assert_ranking_matches_the_node(
    client: &mut ExplorerClient,
    answers: &std::collections::BTreeMap<String, Nu8AddressAnswer>,
) -> Result<()> {
    let ranking = ranked_balances(client).await?;
    let expected = answers
        .iter()
        .filter(|(_, answer)| answer.balance_zat > 0)
        .map(|(address, answer)| {
            let lock_hash = TransparentLockHash::of_address(address, Network::ZcashRegtest)
                .map_err(|error| eyre!("{address}: {error}"))?;
            Ok((lock_hash, answer.balance_zat))
        })
        .collect::<Result<HashMap<_, _>>>()?;
    assert!(
        expected.len() > 1,
        "the capture must rank more than one address"
    );
    assert_eq!(ranking, expected);
    Ok(())
}

/// Reads every ranked address's balance, keyed by lock hash.
async fn ranked_balances(client: &mut ExplorerClient) -> Result<HashMap<TransparentLockHash, u64>> {
    let mut balances = HashMap::new();
    loop {
        let page: TransparentAddressRankingResponse = client
            .transparent_address_ranking(TransparentAddressRankingRequest {
                limit: 500,
                offset: u64::try_from(balances.len())?,
            })
            .await
            .map_err(|status| eyre!("TransparentAddressRanking refused: {status:?}"))?
            .into_inner();
        let coverage = page
            .coverage
            .ok_or_else(|| eyre!("the ranking has no coverage"))?;
        assert!(coverage.lifetime_statistics_complete, "{coverage:?}");
        if page.entries.is_empty() {
            assert_eq!(u64::try_from(balances.len())?, page.positive_address_count);
            return Ok(balances);
        }
        for entry in page.entries {
            let lock_hash = match entry.lock {
                Some(transparent_address_ranking_entry::Lock::ScriptPubKey(script_pub_key)) => {
                    TransparentLockHash::of_script_pub_key(&script_pub_key)
                }
                Some(transparent_address_ranking_entry::Lock::PostQuantum(lock)) => {
                    TransparentLockHash::of_post_quantum(
                        u8::try_from(lock.format)?,
                        u8::try_from(lock.scheme)?,
                        &<[u8; 32]>::try_from(lock.commitment.as_slice())?,
                    )
                }
                None => return Err(eyre!("ranked entry {} has no lock", entry.rank)),
            };
            balances.insert(lock_hash, entry.balance_zat);
        }
    }
}
