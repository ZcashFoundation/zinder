//! Cipherscan routes over the Zakura NU8 Regtest fixture chain, compared with
//! the node's recorded answers.
//!
//! The chain mines version 7 transactions that create and spend post-quantum
//! coins. The stores are built as a fresh deployment builds them: production
//! construction for the canonical store, the tailer for the views, and the
//! projection for the wallet store.

use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use eyre::{Result, eyre};
use parking_lot::RwLock;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::wire::{
    POST_QUANTUM_LOOKUP_FORMAT, encode_post_quantum_lookup, encode_rpc_transaction_id_hex,
};
use zinder_core::{
    BlockId, Network, NetworkUpgradeActivations, TransparentOutPoint, UnixTimestampMillis,
};
use zinder_ingest::{CanonicalConstructionConfig, load_fresh_canonical};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
    CanonicalStoreRequirements, RawBlobRetention, RocksDbCanonicalBuilder,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    MockNodeSource, NU8_ACTIVATION_HEIGHT, Nu8AddressAnswer, Nu8ChainState, Nu8RegtestChain,
    Nu8TransactionOracle, WalletServingStoreFixture,
    open_test_materialized_view_store_for_canonical,
};

use super::{
    TEST_REORG_WINDOW, WalletGrpc, build_tailer, get_json, open_e2e_secondaries,
    spawn_cipherscan_http, spawn_explorer_grpc, spawn_wallet_grpc,
};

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

/// Cipherscan serving the NU8 chain through the native Explorer and wallet.
struct Nu8Cipherscan {
    base: String,
    http: reqwest::Client,
    cancel: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    _secondaries: TempDir,
}

impl Nu8Cipherscan {
    async fn start(chain: &Nu8RegtestChain) -> Result<Self> {
        let (temporary, store_path, store) = build_nu8_canonical(chain).await?;
        let secondaries = TempDir::new()?;
        materialize_views(&store_path, secondaries.path(), chain.activations())?;
        let (explorer_canonical, view_secondary, _) =
            open_e2e_secondaries(&store_path, secondaries.path())?;
        let wallet_fixture = WalletServingStoreFixture::from_published_canonical(
            temporary,
            &store_path,
            store,
            chain.activations(),
        )?;
        let cancel = CancellationToken::new();
        let WalletGrpc {
            addr: wallet_addr,
            transparent_chain_value_zat,
            task: wallet_task,
            ..
        } = spawn_wallet_grpc(wallet_fixture, &cancel).await?;
        *transparent_chain_value_zat.write() = node_transparent_pool_zat(chain)?;
        let (explorer_addr, explorer_task) =
            spawn_explorer_grpc(explorer_canonical, view_secondary, wallet_addr, &cancel).await?;
        let (http_addr, _router, http_task): (SocketAddr, _, _) =
            spawn_cipherscan_http(explorer_addr, wallet_addr, &cancel).await?;
        Ok(Self {
            base: format!("http://{http_addr}"),
            http: reqwest::Client::new(),
            cancel,
            tasks: vec![wallet_task, explorer_task, http_task],
            _secondaries: secondaries,
        })
    }

    async fn get(&self, path: &str) -> Result<Value> {
        get_json(&self.http, &format!("{}{path}", self.base)).await
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

/// Runs `check` against a started Cipherscan, then shuts it down.
async fn with_cipherscan<Check>(chain: &Nu8RegtestChain, check: Check) -> Result<()>
where
    Check: AsyncFnOnce(&Nu8Cipherscan) -> Result<()>,
{
    let cipherscan = Nu8Cipherscan::start(chain).await?;
    let outcome = check(&cipherscan).await;
    cipherscan.shutdown().await;
    outcome
}

#[expect(
    clippy::cast_precision_loss,
    reason = "Cipherscan reports ZEC amounts as JSON floating-point numbers."
)]
fn zec(zatoshis: u64) -> Value {
    json!(zatoshis as f64 / 100_000_000.0)
}

/// Value of every script and post-quantum output the node mined, by outpoint.
fn node_output_values(chain: &Nu8RegtestChain) -> HashMap<TransparentOutPoint, u64> {
    let mut values = HashMap::new();
    for height in chain.source_blocks().keys() {
        for oracle in chain.oracles(*height) {
            let outputs = oracle.script_outputs.iter().copied().chain(
                oracle
                    .post_quantum_outputs
                    .iter()
                    .map(|output| (output.output_index, output.value_zat)),
            );
            for (output_index, value_zat) in outputs {
                values.insert(
                    TransparentOutPoint::new(oracle.transaction_id, output_index),
                    value_zat,
                );
            }
        }
    }
    values
}

/// The node's transparent chain value at the tip.
///
/// That is the value of every coin its blocks leave unspent, post-quantum
/// coins included, because Zakura counts them in the transparent pool. The
/// fixture holds no `getblockchaininfo` answer, so the stubbed
/// `ChainValuePoolsAtTip` reports this value.
fn node_transparent_pool_zat(chain: &Nu8RegtestChain) -> Result<i64> {
    let mut unspent = node_output_values(chain);
    for height in chain.source_blocks().keys() {
        for oracle in chain.oracles(*height) {
            for outpoint in oracle
                .script_inputs
                .iter()
                .chain(&oracle.post_quantum_inputs)
            {
                unspent
                    .remove(outpoint)
                    .ok_or_else(|| eyre!("the node spent {outpoint:?} it never mined"))?;
            }
        }
    }
    Ok(i64::try_from(unspent.values().sum::<u64>())?)
}

/// `/api/tx/:txid` lists every NU8 transaction's script and post-quantum
/// inputs and outputs with the node's values, names each post-quantum output
/// by its lookup string, and totals every value.
#[tokio::test]
async fn transaction_pages_list_post_quantum_coins_at_the_node_values() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let values = node_output_values(&chain);
    let transactions: Vec<_> = chain
        .source_blocks()
        .range(NU8_ACTIVATION_HEIGHT..)
        .flat_map(|(height, _)| chain.oracles(*height))
        .collect();
    assert!(
        transactions
            .iter()
            .any(|oracle| !oracle.post_quantum_inputs.is_empty()),
        "the fixture must spend a post-quantum coin"
    );
    with_cipherscan(&chain, async |cipherscan| {
        for oracle in &transactions {
            let transaction_id = encode_rpc_transaction_id_hex(oracle.transaction_id);
            let page = cipherscan.get(&format!("/api/tx/{transaction_id}")).await?;
            assert_transaction_page_matches_the_node(&page, oracle, &values)?;
        }
        Ok(())
    })
    .await
}

fn assert_transaction_page_matches_the_node(
    page: &Value,
    oracle: &Nu8TransactionOracle,
    values: &HashMap<TransparentOutPoint, u64>,
) -> Result<()> {
    let transaction_id = encode_rpc_transaction_id_hex(oracle.transaction_id);
    let script_outputs = oracle
        .script_outputs
        .iter()
        .map(|(output_index, value_zat)| json!([output_index, value_zat.to_string(), Value::Null]));
    let post_quantum_outputs = oracle.post_quantum_outputs.iter().map(|output| {
        let address = (output.format == POST_QUANTUM_LOOKUP_FORMAT).then(|| {
            encode_post_quantum_lookup(Network::ZcashRegtest, output.scheme, &output.commitment)
        });
        json!([output.output_index, output.value_zat.to_string(), address])
    });
    let expected_outputs: Vec<_> = script_outputs.chain(post_quantum_outputs).collect();
    let listed_outputs = page_rows(page, "outputs", |row| {
        let address = if row["post_quantum"] == json!(true) {
            assert_eq!(row["script_pubkey"], Value::Null, "{transaction_id}");
            row["address"].clone()
        } else {
            Value::Null
        };
        json!([row["vout_index"], row["value"], address])
    })?;
    assert_eq!(listed_outputs, expected_outputs, "{transaction_id}");
    assert_eq!(
        page["totalOutput"],
        zec(oracle.output_total_zat()),
        "{transaction_id}"
    );
    if oracle.is_coinbase {
        return Ok(());
    }

    let spent_coins = oracle
        .script_inputs
        .iter()
        .map(|outpoint| (outpoint, false))
        .chain(
            oracle
                .post_quantum_inputs
                .iter()
                .map(|outpoint| (outpoint, true)),
        );
    let mut input_total_zat = 0_u64;
    let mut expected_inputs = Vec::new();
    for (outpoint, is_post_quantum) in spent_coins {
        let value_zat = *values
            .get(outpoint)
            .ok_or_else(|| eyre!("the node never mined {outpoint:?}"))?;
        input_total_zat += value_zat;
        expected_inputs.push(json!([
            encode_rpc_transaction_id_hex(outpoint.transaction_id),
            outpoint.output_index,
            value_zat.to_string(),
            is_post_quantum,
        ]));
    }
    let listed_inputs = page_rows(page, "inputs", |row| {
        json!([
            row["prev_txid"],
            row["prev_vout"],
            row["value"],
            row["post_quantum"] == json!(true),
        ])
    })?;
    assert_eq!(listed_inputs, expected_inputs, "{transaction_id}");
    assert_eq!(page["totalInput"], zec(input_total_zat), "{transaction_id}");
    Ok(())
}

fn page_rows(page: &Value, field: &str, project: impl Fn(&Value) -> Value) -> Result<Vec<Value>> {
    Ok(page[field]
        .as_array()
        .ok_or_else(|| eyre!("the page has no {field} array: {page}"))?
        .iter()
        .map(project)
        .collect())
}

/// `/api/address/:address` reports the node's balance, received total, and
/// transaction count for every captured address, script and post-quantum
/// alike.
#[tokio::test]
async fn address_pages_report_the_node_balances() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    with_cipherscan(&chain, async |cipherscan| {
        for (address, answer) in &capture.answers {
            let page = cipherscan.get(&format!("/api/address/{address}")).await?;
            assert_eq!(page["balance"], json!(answer.balance_zat), "{address}");
            assert_eq!(
                page["totalReceived"],
                json!(answer.received_zat),
                "{address}"
            );
            assert_eq!(
                page["txCount"],
                json!(answer.transaction_ids.len()),
                "{address}"
            );
        }
        Ok(())
    })
    .await
}

/// `/api/rich-list` ranks exactly the captured addresses with a balance,
/// post-quantum keys by their lookup string, and
/// `/api/supply/transparent-breakdown` counts each address type's balance as
/// the node does.
#[tokio::test]
async fn rich_list_and_transparent_breakdown_match_the_node() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let funded: BTreeMap<_, _> = capture
        .answers
        .iter()
        .filter(|(_, answer)| answer.balance_zat > 0)
        .map(|(address, answer)| (address.clone(), zec(answer.balance_zat)))
        .collect();
    assert!(
        funded
            .keys()
            .any(|address| address.starts_with("turegtest1")),
        "the capture must hold a funded post-quantum address"
    );
    with_cipherscan(&chain, async |cipherscan| {
        let rich_list = cipherscan.get("/api/rich-list?limit=500").await?;
        let ranked: BTreeMap<_, _> = page_rows(&rich_list, "addresses", |row| {
            json!([row["address"], row["balance"]])
        })?
        .into_iter()
        .map(|row| (row[0].as_str().map(str::to_owned), row[1].clone()))
        .collect();
        let expected: BTreeMap<_, _> = funded
            .iter()
            .map(|(address, balance)| (Some(address.clone()), balance.clone()))
            .collect();
        assert_eq!(ranked, expected);
        assert_eq!(rich_list["unavailable"], json!([]), "{rich_list}");

        let breakdown = cipherscan.get("/api/supply/transparent-breakdown").await?;
        assert_breakdown_matches_the_node(&breakdown, &capture.answers)
    })
    .await
}

fn assert_breakdown_matches_the_node(
    breakdown: &Value,
    answers: &BTreeMap<String, Nu8AddressAnswer>,
) -> Result<()> {
    let mut expected = Vec::new();
    let mut classified_zat = 0_u64;
    for (address_type, prefix) in [
        ("P2PKH", "tm"),
        ("P2SH", "t2"),
        ("PostQuantum", "turegtest1"),
    ] {
        let balances: Vec<u64> = answers
            .iter()
            .filter(|(address, answer)| address.starts_with(prefix) && answer.balance_zat > 0)
            .map(|(_, answer)| answer.balance_zat)
            .collect();
        let total_zat: u64 = balances.iter().sum();
        classified_zat += total_zat;
        expected.push(json!([address_type, balances.len(), zec(total_zat)]));
    }
    let listed = page_rows(breakdown, "addressTypes", |row| {
        json!([row["type"], row["addressCount"], row["totalBalance"]])
    })?;
    assert_eq!(listed, expected, "{breakdown}");
    assert_eq!(breakdown["indexedStandardTotal"], zec(classified_zat));
    // The ranked keys hold every coin the transparent pool counts.
    assert_eq!(breakdown["unattributedTransparent"], zec(0));
    Ok(())
}

/// `/api/tx/:txid/linkability` for a shielding transaction that spends a
/// post-quantum coin says that its post-quantum inputs are not listed.
#[tokio::test]
async fn linkability_names_the_unlisted_post_quantum_inputs() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let values = node_output_values(&chain);
    let shielding = chain
        .source_blocks()
        .range(NU8_ACTIVATION_HEIGHT..)
        .flat_map(|(height, _)| chain.oracles(*height))
        .find(|oracle| {
            let input_total_zat: u64 = oracle
                .post_quantum_inputs
                .iter()
                .chain(&oracle.script_inputs)
                .filter_map(|outpoint| values.get(outpoint))
                .sum();
            !oracle.post_quantum_inputs.is_empty()
                && input_total_zat
                    > oracle.output_total_zat() + oracle.explicit_fee_zat.unwrap_or_default()
        })
        .ok_or_else(|| eyre!("the fixture must shield a post-quantum coin"))?;
    let transaction_id = encode_rpc_transaction_id_hex(shielding.transaction_id);
    with_cipherscan(&chain, async |cipherscan| {
        let response = cipherscan
            .http
            .get(format!(
                "{}/api/tx/{transaction_id}/linkability",
                cipherscan.base
            ))
            .send()
            .await?;
        let status = response.status();
        let body: Value = serde_json::from_str(&response.text().await?)?;
        let reasons = body["unavailable"]
            .as_array()
            .ok_or_else(|| eyre!("HTTP {status}: no unavailable reasons: {body}"))?;
        assert!(
            reasons.iter().any(|reason| reason
                .as_str()
                .is_some_and(|reason| reason.contains("post-quantum inputs are not listed"))),
            "HTTP {status}: {body}"
        );
        assert_eq!(body["degraded"], json!(true), "HTTP {status}: {body}");
        Ok(())
    })
    .await
}
