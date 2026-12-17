//! Differential parity suite between Zinder's lightwalletd surface and the
//! pinned lightwalletd v0.7.0 reference, both reading the same Regtest node.
//!
//! Each test covers one method. It sends the same requests to both servers,
//! records what a wallet observes from each (the decoded reply or status
//! code, or every stream message in order followed by how the stream ended),
//! and compares the two whole observations. The test logs one PASS, FAIL, or
//! KNOWN line per case and fails when any case differs, naming the first
//! differing field of each failing case.
//!
//! The requests come from the chain the node serves. Every chain contributes
//! its upgrade activation boundaries, the common tip, a block hash selector,
//! a future height, and request fixtures: unknown and invalid pool values,
//! post-quantum lookup addresses with and without metadata, and malformed
//! addresses from `crates/zinder-core/tests/fixtures/pq_ua_lookup_vectors.json`.
//! On the NU8 chain fixture (`scripts/load-nu8-regtest-chain.sh`), the
//! suite also selects blocks by transaction shape from the fixture oracle:
//! mixed legacy and post-quantum transactions, post-quantum-only inputs and
//! transactions, several post-quantum inputs or outputs, ZIP 233 NSM
//! bundles, and lockbox deposits, and queries every fixture address.
//!
//! [`KNOWN_DIVERGENCES`] lists every current difference: deliberate ones,
//! which the compatibility reference documents and #1379 approves, and gaps
//! that an issue fixes. A listed case that still differs logs KNOWN. An
//! entry whose cases all match fails as stale, and an entry that covers no
//! case fails as unmatched.
//!
//! The suite reads the same endpoints as `parity_against_lightwalletd`:
//! `ZINDER_TEST_PARITY_ZINDER_ADDR` and `ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR`.

#![allow(
    missing_docs,
    reason = "Live parity test names describe the compared method."
)]

use std::{collections::BTreeSet, fmt::Debug};

use eyre::{Result, eyre};
use serde_json::Value as JsonValue;
use tonic::transport::Channel;
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_core::{Network, NetworkUpgradeActivations};
use zinder_proto::compat::lightwalletd::{
    self, BlockId, BlockRange, ChainSpec, Empty, PoolType,
    compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_source::{NodeSource as _, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions};
use zinder_testkit::{
    Nu8ChainState, Nu8RegtestChain, Nu8TransactionOracle,
    live::{LiveTestEnv, init, require_live_for},
};

use super::parity_against_lightwalletd::{open_parity_clients, parity_transparent_address};
use crate::common::wire_diff::{
    CaseVerdict, FieldDifference, Observed, first_difference, judge, observe_stream, observe_unary,
};

const PQ_LOOKUP_VECTORS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../crates/zinder-core/tests/fixtures/pq_ua_lookup_vectors.json"
));

/// The methods the suite compares. A closed set, so a known divergence
/// cannot name a method that no test records.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(
    clippy::enum_variant_names,
    reason = "each variant is the lightwalletd RPC name the reports print"
)]
enum Method {
    GetBlock,
    GetBlockRange,
    GetMempoolTx,
    GetTaddressTxids,
    GetTaddressTransactions,
    GetTaddressBalance,
    GetTaddressBalanceStream,
    GetAddressUtxos,
    GetAddressUtxosStream,
    GetLightdInfo,
}

/// The chains a known divergence appears on.
#[derive(Clone, Copy, Eq, PartialEq)]
enum DivergenceChain {
    /// Every chain.
    Any,
    /// A chain the NU8 fixture was not loaded into, such as the Regtest
    /// chain through NU7.
    BeforeNu8,
}

/// Why Zinder and the reference differ.
#[derive(Clone, Copy)]
enum DivergenceKind {
    /// Zinder's documented contract differs on purpose. The anchor names the
    /// section of `docs/reference/lightwalletd-compatibility.md` that states
    /// it; #1379 records its approval.
    Deliberate { contract: &'static str },
    /// A gap the issue fixes; its fix removes the entry.
    Gap { issue: u32 },
}

impl std::fmt::Display for DivergenceKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Deliberate { contract } => write!(
                formatter,
                "deliberate, lightwalletd-compatibility.md#{contract}, #1379"
            ),
            Self::Gap { issue } => write!(formatter, "#{issue}"),
        }
    }
}

/// Cases whose difference is known: every case of `method` whose name
/// contains `case_contains`, on `chain`.
struct KnownDivergence {
    method: Method,
    case_contains: &'static str,
    chain: DivergenceChain,
    kind: DivergenceKind,
}

const fn gap(
    method: Method,
    case_contains: &'static str,
    chain: DivergenceChain,
    issue: u32,
) -> KnownDivergence {
    KnownDivergence {
        method,
        case_contains,
        chain,
        kind: DivergenceKind::Gap { issue },
    }
}

const fn deliberate(
    method: Method,
    case_contains: &'static str,
    contract: &'static str,
) -> KnownDivergence {
    KnownDivergence {
        method,
        case_contains,
        chain: DivergenceChain::Any,
        kind: DivergenceKind::Deliberate { contract },
    }
}

/// Differences between Zinder and the pinned reference.
///
/// A gap is removed in the change that fixes it; a deliberate difference
/// stays while the documented contract holds. The suite fails when an
/// entry's cases all match the reference, or when an entry covers no case.
const KNOWN_DIVERGENCES: &[KnownDivergence] = &[
    // Invalid transparent addresses: the reference answers a bad checksum
    // with UNKNOWN and serves a Mainnet address on Regtest as empty.
    gap(
        Method::GetTaddressTxids,
        "malformed mainnet t-address",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetTaddressTransactions,
        "malformed mainnet t-address",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetTaddressBalance,
        "malformed bad checksum",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetTaddressBalance,
        "malformed mainnet t-address",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetTaddressBalanceStream,
        "malformed bad checksum",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetTaddressBalanceStream,
        "malformed mainnet t-address",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetAddressUtxos,
        "malformed bad checksum",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetAddressUtxos,
        "malformed mainnet t-address",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetAddressUtxosStream,
        "malformed bad checksum",
        DivergenceChain::Any,
        1376,
    ),
    gap(
        Method::GetAddressUtxosStream,
        "malformed mainnet t-address",
        DivergenceChain::Any,
        1376,
    ),
    // Before NU8 Zinder advertises pqCompactSupport false and refuses
    // PQ_TRANSPARENT with UNIMPLEMENTED; the reference advertises true.
    gap(
        Method::GetLightdInfo,
        "capability flags",
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetBlockRange,
        "pq transparent",
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetBlockRange,
        "every pool",
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetMempoolTx,
        "pq transparent",
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetMempoolTx,
        "every pool",
        DivergenceChain::BeforeNu8,
        1377,
    ),
    // Zinder reports Regtest as `test`, the Go-compatible chain name; the
    // reference reports `regtest`.
    deliberate(
        Method::GetLightdInfo,
        "chain name",
        "getlightdinfo-and-getlatestblock",
    ),
    // Zinder serves a block hash selector, which the reference refuses with
    // INVALID_ARGUMENT.
    deliberate(
        Method::GetBlock,
        "hash of the common tip",
        "getblock-and-getblocknullifiers",
    ),
    // Zinder refuses a range past the tip before sending any block; the
    // reference streams the blocks up to its tip before OUT_OF_RANGE.
    deliberate(
        Method::GetBlockRange,
        "range ending past the tip",
        "getblockrange-and-getblockrangenullifiers",
    ),
];

/// Pool type selections every range and mempool method is compared under.
const POOL_SELECTIONS: [(&str, &[i32]); 8] = [
    ("default pools", &[]),
    ("transparent", &[PoolType::Transparent as i32]),
    (
        "shielded",
        &[
            PoolType::Sapling as i32,
            PoolType::Orchard as i32,
            PoolType::Ironwood as i32,
        ],
    ),
    ("pq transparent", &[PoolType::PqTransparent as i32]),
    (
        "transparent and pq transparent",
        &[PoolType::Transparent as i32, PoolType::PqTransparent as i32],
    ),
    (
        "every pool",
        &[
            PoolType::Transparent as i32,
            PoolType::Sapling as i32,
            PoolType::Orchard as i32,
            PoolType::Ironwood as i32,
            PoolType::PqTransparent as i32,
        ],
    ),
    ("unknown pool 99", &[99]),
    ("invalid pool 0", &[PoolType::Invalid as i32]),
];

type Client = CompactTxStreamerClient<Channel>;

/// The two servers under comparison.
#[derive(Clone)]
struct Servers {
    zinder: Client,
    reference: Client,
}

/// Sends the same request to both servers concurrently. The request
/// expression is evaluated once per server.
macro_rules! observe_both {
    ($servers:expr, unary $method:ident, $request:expr) => {{
        let mut zinder = $servers.zinder.clone();
        let mut reference = $servers.reference.clone();
        tokio::join!(
            observe_unary(zinder.$method($request)),
            observe_unary(reference.$method($request)),
        )
    }};
    ($servers:expr, stream $method:ident, $request:expr) => {{
        let mut zinder = $servers.zinder.clone();
        let mut reference = $servers.reference.clone();
        tokio::join!(
            observe_stream(zinder.$method($request)),
            observe_stream(reference.$method($request)),
        )
    }};
}

/// A block height the suite queries, and why.
struct FenceHeight {
    label: String,
    height: u64,
}

/// What a node can do with an address string.
#[derive(Clone, Copy, Eq, PartialEq)]
enum AddressKind {
    /// A Regtest transparent address.
    Legacy,
    /// A post-quantum lookup string.
    PostQuantum,
    /// A string a server must refuse.
    Malformed,
}

/// An address string the transparent address methods are queried with.
struct FenceAddress {
    label: String,
    kind: AddressKind,
    address: String,
}

/// The chain both servers serve, and the requests derived from it.
struct Fence {
    nu8_fixture: bool,
    tip: u64,
    tip_hash: Vec<u8>,
    heights: Vec<FenceHeight>,
    addresses: Vec<FenceAddress>,
}

impl Fence {
    /// Every address of the given kinds, for multi-address cases.
    fn addresses_of(&self, kinds: &[AddressKind]) -> Vec<String> {
        self.addresses
            .iter()
            .filter(|address| kinds.contains(&address.kind))
            .map(|address| address.address.clone())
            .collect()
    }

    /// The multi-address requests: legacy addresses alone, whose balances and
    /// outputs every chain serves, and every valid address, legacy and
    /// post-quantum together.
    fn address_sets(&self) -> [(&'static str, Vec<String>); 2] {
        [
            (
                "every legacy address",
                self.addresses_of(&[AddressKind::Legacy]),
            ),
            (
                "every valid address",
                self.addresses_of(&[AddressKind::Legacy, AddressKind::PostQuantum]),
            ),
        ]
    }
}

/// The outcomes of one method's cases.
struct MethodReport {
    method: Method,
    nu8_fixture: bool,
    outcomes: Vec<(String, Option<FieldDifference>)>,
}

impl MethodReport {
    const fn new(method: Method, fence: &Fence) -> Self {
        Self {
            method,
            nu8_fixture: fence.nu8_fixture,
            outcomes: Vec::new(),
        }
    }

    fn record<T: Debug>(
        &mut self,
        case: impl Into<String>,
        (zinder, reference): (Observed<T>, Observed<T>),
    ) {
        let difference = first_difference(&zinder, &reference);
        self.outcomes.push((case.into(), difference));
    }

    fn known_divergences(&self) -> Vec<&'static KnownDivergence> {
        KNOWN_DIVERGENCES
            .iter()
            .filter(|known| {
                known.method == self.method
                    && (known.chain == DivergenceChain::Any
                        || known.chain == DivergenceChain::BeforeNu8 && !self.nu8_fixture)
            })
            .collect()
    }

    /// Logs one line per case, and fails when a case differs without a known
    /// divergence, when every case of a known divergence matches, or when a
    /// known divergence covers no case.
    fn finish(self) -> Result<()> {
        let method = self.method;
        let known_divergences = self.known_divergences();
        let patterns: Vec<&str> = known_divergences
            .iter()
            .map(|known| known.case_contains)
            .collect();
        let case_count = self.outcomes.len();
        let judgement = judge(self.outcomes, &patterns);
        let mut failures = Vec::new();
        for (case, verdict) in &judgement.verdicts {
            match verdict {
                CaseVerdict::Matches => tracing::info!("PASS {method:?} {case}"),
                CaseVerdict::Expected(position, difference) => tracing::info!(
                    "KNOWN ({}) {method:?} {case}: {difference}",
                    known_divergences[*position].kind
                ),
                CaseVerdict::Differs(difference) => {
                    tracing::error!("FAIL {method:?} {case}: {difference}");
                    failures.push(format!("  FAIL {case}: {difference}"));
                }
            }
        }
        for position in &judgement.stale {
            let known = known_divergences[*position];
            failures.push(format!(
                "  STALE \"{}\" ({}): every case matches the reference; remove the entry",
                known.case_contains, known.kind
            ));
        }
        for position in &judgement.unmatched {
            let known = known_divergences[*position];
            failures.push(format!(
                "  UNMATCHED \"{}\" ({}): the known divergence matched no cases",
                known.case_contains, known.kind
            ));
        }
        if judgement.passes() {
            tracing::info!(
                "{method:?}: {case_count} cases match the reference or a known divergence"
            );
            return Ok(());
        }
        for failure in &failures {
            tracing::error!("{method:?}:{failure}");
        }
        Err(eyre!(
            "{method:?}: {} of {case_count} cases or known divergences fail\n{}",
            failures.len(),
            failures.join("\n")
        ))
    }
}

/// Opens both servers and derives the requests, or returns `None` when the
/// live environment or either endpoint is absent.
async fn open_fence() -> Result<Option<(Servers, Fence)>> {
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(None);
    };
    let Some((zinder, reference)) = open_parity_clients().await? else {
        return Ok(None);
    };
    let mut servers = Servers { zinder, reference };
    let schedule = node_schedule(&env).await?;
    let fence = discover_fence(&mut servers, &schedule).await?;
    Ok(Some((servers, fence)))
}

async fn node_schedule(env: &LiveTestEnv) -> Result<NetworkUpgradeActivations> {
    let source = ZebraJsonRpcSource::with_options(
        env.target.network,
        &env.target.json_rpc_addr,
        env.target.node_auth.clone(),
        ZebraJsonRpcSourceOptions {
            request_timeout: env.target.request_timeout,
            max_response_bytes: env.target.max_response_bytes,
            broadcast_timeout: None,
            max_concurrent_requests: env.target.max_concurrent_requests,
        },
    )?;
    source
        .fetch_network_upgrade_activations()
        .await
        .map_err(|error| eyre!("could not fetch the node's upgrade schedule: {error}"))
}

async fn discover_fence(
    servers: &mut Servers,
    schedule: &NetworkUpgradeActivations,
) -> Result<Fence> {
    let zinder_tip = servers
        .zinder
        .get_latest_block(ChainSpec {})
        .await?
        .into_inner();
    let reference_tip = servers
        .reference
        .get_latest_block(ChainSpec {})
        .await?
        .into_inner();
    if zinder_tip.height != reference_tip.height {
        return Err(eyre!(
            "the servers serve different tips: zinder={} reference={}; the differential suite needs a fixed fence",
            zinder_tip.height,
            reference_tip.height
        ));
    }
    let tip = reference_tip.height;
    let mut heights = boundary_heights(schedule, tip);
    let mut addresses = Vec::new();
    let nu8_fixture = schedule
        .activation_height_by_name("NU8")
        .is_some_and(|nu8_height| u64::from(nu8_height.value()) <= tip);
    if nu8_fixture {
        let chain = Nu8RegtestChain::load()?;
        heights.extend(fixture_shape_heights(&chain, tip)?);
        addresses.extend(fixture_addresses(&chain)?);
    }
    heights.push(FenceHeight {
        label: "common tip".to_owned(),
        height: tip,
    });
    addresses.push(FenceAddress {
        label: "miner t-address".to_owned(),
        kind: AddressKind::Legacy,
        address: parity_transparent_address()?,
    });
    addresses.push(FenceAddress {
        label: "unused t-address".to_owned(),
        kind: AddressKind::Legacy,
        address: ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, [0x99; 20])
            .to_string(),
    });
    addresses.extend(lookup_vector_addresses()?);
    addresses.extend(malformed_addresses());
    Ok(Fence {
        nu8_fixture,
        tip,
        tip_hash: reference_tip.hash,
        heights: deduplicated(heights),
        addresses,
    })
}

/// The block before, at, and after each activation at or below the tip.
fn boundary_heights(schedule: &NetworkUpgradeActivations, tip: u64) -> Vec<FenceHeight> {
    let mut heights = Vec::new();
    for activation in schedule.activations() {
        let activation_height = u64::from(activation.activation_height.value());
        for (offset_label, height) in [
            ("before", activation_height.checked_sub(1)),
            ("at", Some(activation_height)),
            ("after", activation_height.checked_add(1)),
        ] {
            if let Some(height) = height.filter(|height| (1..=tip).contains(height)) {
                heights.push(FenceHeight {
                    label: format!("{offset_label} {} activation", activation.name),
                    height,
                });
            }
        }
    }
    heights
}

/// Whether a fixture transaction has one shape the suite selects blocks by.
type ShapePredicate = fn(&Nu8TransactionOracle) -> bool;

/// The first block holding each transaction shape the NU8 fixture covers.
fn fixture_shape_heights(chain: &Nu8RegtestChain, tip: u64) -> Result<Vec<FenceHeight>> {
    let shapes: [(&str, ShapePredicate); 8] = [
        ("legacy input with a pq output", |oracle| {
            !oracle.is_coinbase
                && !oracle.script_inputs.is_empty()
                && !oracle.post_quantum_outputs.is_empty()
        }),
        ("pq-only inputs", |oracle| {
            !oracle.post_quantum_inputs.is_empty() && oracle.script_inputs.is_empty()
        }),
        ("several pq outputs", |oracle| {
            oracle.post_quantum_outputs.len() >= 2
        }),
        ("two pq inputs", |oracle| {
            oracle.post_quantum_inputs.len() >= 2
        }),
        ("legacy and pq inputs and outputs", |oracle| {
            !oracle.script_inputs.is_empty()
                && !oracle.script_outputs.is_empty()
                && !oracle.post_quantum_inputs.is_empty()
                && !oracle.post_quantum_outputs.is_empty()
        }),
        ("pq-only transaction", |oracle| {
            !oracle.is_coinbase
                && oracle.script_inputs.is_empty()
                && oracle.script_outputs.is_empty()
                && !oracle.post_quantum_inputs.is_empty()
                && !oracle.post_quantum_outputs.is_empty()
        }),
        ("zip 233 nsm bundle", |oracle| {
            oracle.zip233_amount_zat.is_some_and(|amount| amount > 0)
        }),
        ("lockbox deposit coinbase", |oracle| {
            oracle.is_coinbase && !oracle.lockbox_deposits.is_empty()
        }),
    ];
    let mut heights = Vec::new();
    for (label, matches) in shapes {
        let first = chain.source_blocks().keys().copied().find(|height| {
            u64::from(height.value()) <= tip && chain.oracles(*height).iter().any(matches)
        });
        let Some(height) = first else {
            return Err(eyre!(
                "the NU8 fixture has no block with {label} at or below height {tip}"
            ));
        };
        heights.push(FenceHeight {
            label: format!("fixture {label}"),
            height: u64::from(height.value()),
        });
    }
    Ok(heights)
}

/// Every script address and post-quantum lookup string the NU8 fixture
/// captured answers for.
fn fixture_addresses(chain: &Nu8RegtestChain) -> Result<Vec<FenceAddress>> {
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let mut seen = BTreeSet::new();
    Ok(capture
        .answers
        .keys()
        .chain(chain.post_quantum_lookup_strings())
        .filter(|address| seen.insert(address.as_str()))
        .map(|address| FenceAddress {
            label: format!("fixture {address}"),
            kind: if address.starts_with("turegtest") {
                AddressKind::PostQuantum
            } else {
                AddressKind::Legacy
            },
            address: address.clone(),
        })
        .collect())
}

/// Regtest post-quantum lookup vectors: eligible lookup strings, with and
/// without metadata items, and strings a server must refuse.
fn lookup_vector_addresses() -> Result<Vec<FenceAddress>> {
    let vectors: JsonValue = serde_json::from_str(PQ_LOOKUP_VECTORS)?;
    let cases = vectors["cases"]
        .as_array()
        .ok_or_else(|| eyre!("the lookup vectors have no cases"))?;
    let mut addresses = Vec::new();
    for case in cases.iter().filter(|case| case["network"] == "regtest") {
        let (Some(name), Some(address)) = (case["name"].as_str(), case["address"].as_str()) else {
            return Err(eyre!("a lookup vector lacks its name or address"));
        };
        let (label, kind) = if case["lookup_eligible"].as_bool() == Some(true) {
            ("lookup vector", AddressKind::PostQuantum)
        } else {
            ("malformed lookup vector", AddressKind::Malformed)
        };
        addresses.push(FenceAddress {
            label: format!("{label} {name}"),
            kind,
            address: address.to_owned(),
        });
    }
    Ok(addresses)
}

fn malformed_addresses() -> Vec<FenceAddress> {
    let mut bad_checksum =
        ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, [0x99; 20])
            .to_string();
    let last = bad_checksum
        .pop()
        .map_or('1', |last| if last == '2' { '3' } else { '2' });
    bad_checksum.push(last);
    [
        ("malformed empty string", String::new()),
        ("malformed bad checksum", bad_checksum),
        (
            "malformed mainnet t-address",
            ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Mainnet, [0x99; 20])
                .to_string(),
        ),
        ("malformed not an address", "not-an-address".to_owned()),
    ]
    .into_iter()
    .map(|(label, address)| FenceAddress {
        label: label.to_owned(),
        kind: AddressKind::Malformed,
        address,
    })
    .collect()
}

/// Keeps the first label of each height, in height order.
fn deduplicated(mut heights: Vec<FenceHeight>) -> Vec<FenceHeight> {
    let mut seen = BTreeSet::new();
    heights.retain(|height| seen.insert(height.height));
    heights.sort_by_key(|height| height.height);
    heights
}

const fn block_id(height: u64) -> BlockId {
    BlockId {
        height,
        hash: Vec::new(),
    }
}

fn block_range(start: u64, end: u64, pool_types: &[i32]) -> BlockRange {
    BlockRange {
        start: Some(block_id(start)),
        end: Some(block_id(end)),
        pool_types: pool_types.to_vec(),
    }
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_block_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetBlock, &fence);
    for height in &fence.heights {
        report.record(
            format!("height {} ({})", height.height, height.label),
            observe_both!(servers, unary get_block, block_id(height.height)),
        );
    }
    report.record(
        "hash of the common tip",
        observe_both!(
            servers,
            unary get_block,
            BlockId {
                height: 0,
                hash: fence.tip_hash.clone(),
            }
        ),
    );
    report.record(
        "future height",
        observe_both!(servers, unary get_block, block_id(fence.tip + 1)),
    );
    report.finish()
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_block_range_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetBlockRange, &fence);
    let first = fence.heights.first().map_or(1, |height| height.height);
    for (pools, pool_types) in POOL_SELECTIONS {
        report.record(
            format!("heights {first} to {} with {pools}", fence.tip),
            observe_both!(
                servers,
                stream get_block_range,
                block_range(first, fence.tip, pool_types)
            ),
        );
    }
    for height in &fence.heights {
        for (pools, pool_types) in [POOL_SELECTIONS[0], POOL_SELECTIONS[4], POOL_SELECTIONS[5]] {
            report.record(
                format!("height {} ({}) with {pools}", height.height, height.label),
                observe_both!(
                    servers,
                    stream get_block_range,
                    block_range(height.height, height.height, pool_types)
                ),
            );
        }
    }
    let tip = fence.tip;
    report.record(
        "descending four blocks to the tip",
        observe_both!(
            servers,
            stream get_block_range,
            block_range(tip, tip.saturating_sub(3), &[])
        ),
    );
    report.record(
        "range ending past the tip",
        observe_both!(
            servers,
            stream get_block_range,
            block_range(tip.saturating_sub(1), tip + 2, &[])
        ),
    );
    report.finish()
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_mempool_tx_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetMempoolTx, &fence);
    let request = |pool_types: &[i32], exclude_txid_suffixes: Vec<Vec<u8>>| {
        lightwalletd::GetMempoolTxRequest {
            exclude_txid_suffixes,
            pool_types: pool_types.to_vec(),
        }
    };
    for (pools, pool_types) in POOL_SELECTIONS {
        report.record(
            pools,
            observe_both!(
                servers,
                stream get_mempool_tx,
                request(pool_types, Vec::new())
            ),
        );
    }
    for (label, suffix) in [
        ("empty exclude suffix", Vec::new()),
        ("one-byte exclude suffix", vec![0xab]),
        ("full txid exclude suffix", vec![0xab; 32]),
        ("oversized exclude suffix", vec![0xab; 33]),
    ] {
        report.record(
            label,
            observe_both!(
                servers,
                stream get_mempool_tx,
                request(&[], vec![suffix.clone()])
            ),
        );
    }
    report.finish()
}

fn address_filter(address: &str, tip: u64) -> lightwalletd::TransparentAddressBlockFilter {
    lightwalletd::TransparentAddressBlockFilter {
        address: address.to_owned(),
        range: Some(block_range(1, tip, &[])),
    }
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_taddress_txids_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetTaddressTxids, &fence);
    for address in &fence.addresses {
        report.record(
            address.label.clone(),
            observe_both!(
                servers,
                stream get_taddress_txids,
                address_filter(&address.address, fence.tip)
            ),
        );
    }
    report.finish()
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_taddress_transactions_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetTaddressTransactions, &fence);
    for address in &fence.addresses {
        report.record(
            address.label.clone(),
            observe_both!(
                servers,
                stream get_taddress_transactions,
                address_filter(&address.address, fence.tip)
            ),
        );
    }
    report.finish()
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_taddress_balance_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetTaddressBalance, &fence);
    let list = |addresses: Vec<String>| lightwalletd::AddressList { addresses };
    for address in &fence.addresses {
        report.record(
            address.label.clone(),
            observe_both!(
                servers,
                unary get_taddress_balance,
                list(vec![address.address.clone()])
            ),
        );
    }
    for (set, addresses) in fence.address_sets() {
        report.record(
            set,
            observe_both!(servers, unary get_taddress_balance, list(addresses.clone())),
        );
    }
    report.finish()
}

fn address_stream(
    addresses: Vec<String>,
) -> impl tokio_stream::Stream<Item = lightwalletd::Address> {
    tokio_stream::iter(
        addresses
            .into_iter()
            .map(|address| lightwalletd::Address { address }),
    )
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_taddress_balance_stream_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetTaddressBalanceStream, &fence);
    for address in &fence.addresses {
        report.record(
            address.label.clone(),
            observe_both!(
                servers,
                unary get_taddress_balance_stream,
                address_stream(vec![address.address.clone()])
            ),
        );
    }
    for (set, addresses) in fence.address_sets() {
        report.record(
            set,
            observe_both!(
                servers,
                unary get_taddress_balance_stream,
                address_stream(addresses.clone())
            ),
        );
    }
    report.finish()
}

fn utxos_request(addresses: Vec<String>, max_entries: u32) -> lightwalletd::GetAddressUtxosArg {
    lightwalletd::GetAddressUtxosArg {
        addresses,
        start_height: 1,
        max_entries,
    }
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_address_utxos_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetAddressUtxos, &fence);
    for address in &fence.addresses {
        report.record(
            address.label.clone(),
            observe_both!(
                servers,
                unary get_address_utxos,
                utxos_request(vec![address.address.clone()], 0)
            ),
        );
    }
    for (set, addresses) in fence.address_sets() {
        for max_entries in [0, 3] {
            report.record(
                format!("{set}, max entries {max_entries}"),
                observe_both!(
                    servers,
                    unary get_address_utxos,
                    utxos_request(addresses.clone(), max_entries)
                ),
            );
        }
    }
    report.finish()
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_address_utxos_stream_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    let mut report = MethodReport::new(Method::GetAddressUtxosStream, &fence);
    for address in &fence.addresses {
        report.record(
            address.label.clone(),
            observe_both!(
                servers,
                stream get_address_utxos_stream,
                utxos_request(vec![address.address.clone()], 0)
            ),
        );
    }
    for (set, addresses) in fence.address_sets() {
        for max_entries in [0, 3] {
            report.record(
                format!("{set}, max entries {max_entries}"),
                observe_both!(
                    servers,
                    stream get_address_utxos_stream,
                    utxos_request(addresses.clone(), max_entries)
                ),
            );
        }
    }
    report.finish()
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_lightd_info_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence)) = open_fence().await? else {
        return Ok(());
    };
    // The parity suite compares the chain identity fields; here only the
    // network label and the capability flags that gate the v0.7.0 methods.
    let (zinder, reference) = observe_both!(servers, unary get_lightd_info, Empty {});
    let mut report = MethodReport::new(Method::GetLightdInfo, &fence);
    report.record(
        "chain name",
        (
            project_lightd(&zinder, LightdNetwork::of),
            project_lightd(&reference, LightdNetwork::of),
        ),
    );
    report.record(
        "v0.7.0 capability flags",
        (
            project_lightd(&zinder, LightdCapabilities::of),
            project_lightd(&reference, LightdCapabilities::of),
        ),
    );
    report.finish()
}

/// The network label a `GetLightdInfo` reply carries.
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "first_difference reads the fields through their Debug rendering"
)]
struct LightdNetwork {
    chain_name: String,
}

impl LightdNetwork {
    fn of(lightd: &lightwalletd::LightdInfo) -> Self {
        Self {
            chain_name: lightd.chain_name.clone(),
        }
    }
}

/// The `GetLightdInfo` fields that gate the v0.7.0 methods.
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "first_difference reads the fields through their Debug rendering"
)]
struct LightdCapabilities {
    lightwallet_protocol_version: String,
    pq_transparent_support: bool,
    pq_compact_support: bool,
}

impl LightdCapabilities {
    fn of(lightd: &lightwalletd::LightdInfo) -> Self {
        Self {
            lightwallet_protocol_version: lightd.lightwallet_protocol_version.clone(),
            pq_transparent_support: lightd.pq_transparent_support,
            pq_compact_support: lightd.pq_compact_support,
        }
    }
}

/// Keeps only the fields `project` selects from a `GetLightdInfo` reply.
fn project_lightd<T>(
    observed: &Observed<lightwalletd::LightdInfo>,
    project: impl Fn(&lightwalletd::LightdInfo) -> T,
) -> Observed<T> {
    match observed {
        Observed::Reply(lightd) => Observed::Reply(project(lightd)),
        Observed::Status(code) => Observed::Status(*code),
        Observed::Stream { end, .. } => Observed::Stream {
            messages: Vec::new(),
            end: *end,
        },
        Observed::TimedOut => Observed::TimedOut,
    }
}
