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
//! addresses from `test-vectors/pq_ua_lookup_vectors.json`.
//! On the NU8 chain fixture (`scripts/load-nu8-regtest-chain.sh`), the
//! suite also selects blocks by transaction shape from the fixture oracle:
//! mixed legacy and post-quantum transactions, post-quantum-only inputs and
//! transactions, several post-quantum inputs or outputs, ZIP 233 NSM
//! bundles, and lockbox deposits, and queries every fixture address.
//!
//! `GetMempoolTx` compares a mempool both servers list transactions from:
//! through NU7 a spend of the parity transparent address that the test sends
//! through Zinder, and on the NU8 fixture the version 7 transactions of its
//! last block, which the loader leaves pending with
//! `NU8_FIXTURE_PENDING_LAST_BLOCK=1`. Exclusion suffixes come from their
//! txids.
//!
//! [`KNOWN_DIVERGENCES`] lists every current difference: deliberate ones,
//! which the compatibility reference documents and #1379 approves, and gaps
//! that an issue fixes. Each entry names the fields its cases may differ in.
//! A covered case that differs only there logs KNOWN; any other difference,
//! or a call that times out, fails. An entry whose cases all match fails as
//! stale, and an entry that covers no case fails as unmatched.
//!
//! The suite reads the same endpoints as `parity_against_lightwalletd`:
//! `ZINDER_TEST_PARITY_ZINDER_ADDR` and `ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR`.

#![allow(
    missing_docs,
    reason = "Live parity test names describe the compared method."
)]

use std::{
    collections::BTreeSet,
    fmt::Debug,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use tonic::transport::Channel;
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_core::{BlockHeight, Network, NetworkUpgradeActivations};
use zinder_proto::compat::lightwalletd::{
    self, BlockId, BlockRange, ChainSpec, Empty, PoolType,
    compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_source::{NodeSource as _, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions};
use zinder_testkit::{
    Nu8ChainState, Nu8RegtestChain, Nu8TransactionOracle,
    live::{LiveTestEnv, init, require_live_for},
};

use super::parity_against_lightwalletd::{
    broadcast_parity_transparent_spend, open_parity_clients, parity_transparent_address,
};
use crate::common::lookup_vectors::regtest_lookup_vectors;
use crate::common::wire_diff::{
    COMPARISON_BUDGET, CaseOutcome, CaseVerdict, ComparisonDeadline, Expectation,
    ExpectedDifference, FieldDifference, Observed, StreamEnd, judge, observe_stream, observe_unary,
};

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
/// contains `case_contains`, on `chain`. A covered case may differ only in
/// `differences`; any other difference fails it.
struct KnownDivergence {
    method: Method,
    case_contains: &'static str,
    chain: DivergenceChain,
    kind: DivergenceKind,
    differences: &'static [ExpectedDifference],
}

const fn gap(
    method: Method,
    (case_contains, differences): (&'static str, &'static [ExpectedDifference]),
    chain: DivergenceChain,
    issue: u32,
) -> KnownDivergence {
    KnownDivergence {
        method,
        case_contains,
        chain,
        kind: DivergenceKind::Gap { issue },
        differences,
    }
}

const fn deliberate(
    method: Method,
    (case_contains, differences): (&'static str, &'static [ExpectedDifference]),
    contract: &'static str,
) -> KnownDivergence {
    KnownDivergence {
        method,
        case_contains,
        chain: DivergenceChain::Any,
        kind: DivergenceKind::Deliberate { contract },
        differences,
    }
}

const fn expect(
    path: &'static str,
    zinder: &'static str,
    reference: &'static str,
) -> ExpectedDifference {
    ExpectedDifference {
        path,
        zinder,
        reference,
    }
}

// The cases each known divergence covers, and the only differences they may
// show. A rendering is matched by its start; an empty start matches any.

/// Zinder refuses a Mainnet t-address on Regtest; the reference serves it as
/// an address without history.
const MAINNET_ADDRESS_STREAM: (&str, &[ExpectedDifference]) = (
    "malformed mainnet t-address",
    &[expect("Stream.end", "Failed(InvalidArgument)", "Completed")],
);
const MAINNET_ADDRESS_BALANCE: (&str, &[ExpectedDifference]) = (
    "malformed mainnet t-address",
    &[expect(
        "",
        "Status(InvalidArgument)",
        "Reply(Balance { value_zat: 0 })",
    )],
);
const MAINNET_ADDRESS_UTXOS: (&str, &[ExpectedDifference]) = (
    "malformed mainnet t-address",
    &[expect(
        "",
        "Status(InvalidArgument)",
        "Reply(GetAddressUtxosReplyList { address_utxos: [] })",
    )],
);
/// Zinder answers a bad checksum with `INVALID_ARGUMENT`; the reference
/// with `UNKNOWN`.
const BAD_CHECKSUM_STATUS: (&str, &[ExpectedDifference]) = (
    "malformed bad checksum",
    &[expect("Status", "InvalidArgument", "Unknown")],
);
const BAD_CHECKSUM_STREAM: (&str, &[ExpectedDifference]) = (
    "malformed bad checksum",
    &[expect("Stream.end", "InvalidArgument", "Unknown")],
);
/// Before NU8 Zinder refuses `PQ_TRANSPARENT` with UNIMPLEMENTED before any
/// message; the reference serves the selection.
const PQ_POOL_REFUSED: [ExpectedDifference; 2] = [
    expect("Stream.messages", "[]", "["),
    expect("Stream.end", "Failed(Unimplemented)", "Completed"),
];

/// Differences between Zinder and the pinned reference.
///
/// A gap is removed in the change that fixes it; a deliberate difference
/// stays while the documented contract holds. The suite fails when a covered
/// case differs in a way its entry does not list, when an entry's cases all
/// match the reference, or when an entry covers no case.
const KNOWN_DIVERGENCES: &[KnownDivergence] = &[
    // Zinder refuses every invalid transparent address with
    // INVALID_ARGUMENT. The reference checks only a t-address's shape and
    // forwards it, so a bad checksum ends as UNKNOWN and a Mainnet address on
    // Regtest reads as an address without coins.
    deliberate(
        Method::GetTaddressTxids,
        MAINNET_ADDRESS_STREAM,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetTaddressTransactions,
        MAINNET_ADDRESS_STREAM,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetTaddressBalance,
        BAD_CHECKSUM_STATUS,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetTaddressBalance,
        MAINNET_ADDRESS_BALANCE,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetTaddressBalanceStream,
        BAD_CHECKSUM_STATUS,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetTaddressBalanceStream,
        MAINNET_ADDRESS_BALANCE,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetAddressUtxos,
        BAD_CHECKSUM_STATUS,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetAddressUtxos,
        MAINNET_ADDRESS_UTXOS,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetAddressUtxosStream,
        BAD_CHECKSUM_STREAM,
        "invalid-transparent-addresses",
    ),
    deliberate(
        Method::GetAddressUtxosStream,
        MAINNET_ADDRESS_STREAM,
        "invalid-transparent-addresses",
    ),
    // Before NU8 Zinder advertises pqCompactSupport false and refuses
    // PQ_TRANSPARENT with UNIMPLEMENTED; the reference advertises true.
    gap(
        Method::GetLightdInfo,
        (
            "capability flags",
            &[expect("Reply.pq_compact_support", "false", "true")],
        ),
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetBlockRange,
        ("pq transparent", &PQ_POOL_REFUSED),
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetBlockRange,
        ("every pool", &PQ_POOL_REFUSED),
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetMempoolTx,
        ("pq transparent", &PQ_POOL_REFUSED),
        DivergenceChain::BeforeNu8,
        1377,
    ),
    gap(
        Method::GetMempoolTx,
        ("every pool", &PQ_POOL_REFUSED),
        DivergenceChain::BeforeNu8,
        1377,
    ),
    // Zinder reports Regtest as `test`, the Go-compatible chain name; the
    // reference reports `regtest`.
    deliberate(
        Method::GetLightdInfo,
        (
            "chain name",
            &[expect("Reply.chain_name", "\"test\"", "\"regtest\"")],
        ),
        "getlightdinfo-and-getlatestblock",
    ),
    // Zinder serves a block hash selector, which the reference refuses with
    // INVALID_ARGUMENT.
    deliberate(
        Method::GetBlock,
        (
            "hash of the common tip",
            &[expect(
                "",
                "Reply(CompactBlock {",
                "Status(InvalidArgument)",
            )],
        ),
        "getblock-and-getblocknullifiers",
    ),
    // Zinder refuses a range past the tip before sending any block; the
    // reference streams the blocks up to its tip before OUT_OF_RANGE.
    deliberate(
        Method::GetBlockRange,
        (
            "range ending past the tip",
            &[expect("Stream.messages", "[]", "[CompactBlock {")],
        ),
        "getblockrange-and-getblockrangenullifiers",
    ),
];

/// Pool type selections every range and mempool method is compared under.
const POOL_SELECTIONS: [(&str, &[i32]); 10] = [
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
    (
        "unknown pool 99 after pool 5",
        &[PoolType::PqTransparent as i32, 99],
    ),
    (
        "invalid pool 0 before pool 5",
        &[PoolType::Invalid as i32, PoolType::PqTransparent as i32],
    ),
];

type Client = CompactTxStreamerClient<Channel>;

/// The two servers under comparison.
#[derive(Clone)]
struct Servers {
    zinder: Client,
    reference: Client,
    /// When the test's calls must have finished; see [`COMPARISON_BUDGET`].
    deadline: ComparisonDeadline,
}

/// Sends the same request to both servers concurrently. The request
/// expression is evaluated once per server.
macro_rules! observe_both {
    ($servers:expr, unary $method:ident, $request:expr) => {{
        let mut zinder = $servers.zinder.clone();
        let mut reference = $servers.reference.clone();
        let timeout = $servers.deadline.call_timeout();
        tokio::join!(
            observe_unary(timeout, zinder.$method($request)),
            observe_unary(timeout, reference.$method($request)),
        )
    }};
    ($servers:expr, stream $method:ident, $request:expr) => {{
        let mut zinder = $servers.zinder.clone();
        let mut reference = $servers.reference.clone();
        let timeout = $servers.deadline.call_timeout();
        tokio::join!(
            observe_stream(timeout, zinder.$method($request)),
            observe_stream(timeout, reference.$method($request)),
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

/// A fixture transaction the node holds in its mempool.
struct PendingFixtureTransaction {
    /// Transaction id in the byte order `CompactTx.txid` carries.
    txid: Vec<u8>,
    /// Whether it spends or creates post-quantum outputs.
    post_quantum: bool,
}

/// The chain both servers serve, and the requests derived from it.
struct Fence {
    nu8_fixture: bool,
    /// The NU8 fixture's transactions above the tip, which the node holds in
    /// its mempool when the fixture was loaded with its last block pending.
    pending_fixture: Vec<PendingFixtureTransaction>,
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
    /// outputs every chain serves, every valid address, legacy and
    /// post-quantum together, and a malformed address on either side of the
    /// post-quantum ones, which outranks a node that does not support them.
    fn address_sets(&self) -> [(&'static str, Vec<String>); 4] {
        let post_quantum = self.addresses_of(&[AddressKind::PostQuantum]);
        let malformed = vec!["not-an-address".to_owned()];
        [
            (
                "every legacy address",
                self.addresses_of(&[AddressKind::Legacy]),
            ),
            (
                "every valid address",
                self.addresses_of(&[AddressKind::Legacy, AddressKind::PostQuantum]),
            ),
            (
                "post-quantum addresses before a malformed one",
                [&post_quantum[..], &malformed].concat(),
            ),
            (
                "post-quantum addresses after a malformed one",
                [&malformed[..], &post_quantum].concat(),
            ),
        ]
    }
}

/// The outcomes of one method's cases.
struct MethodReport {
    method: Method,
    nu8_fixture: bool,
    outcomes: Vec<(String, CaseOutcome)>,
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
        let outcome = CaseOutcome::of(&zinder, &reference);
        self.outcomes.push((case.into(), outcome));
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

    /// Logs one line per case, and fails when a case differs in a way no
    /// known divergence lists, when a call times out, when every case of a
    /// known divergence matches, or when a known divergence covers no case.
    fn finish(self) -> Result<()> {
        let method = self.method;
        let known_divergences = self.known_divergences();
        let expectations: Vec<Expectation<'_>> = known_divergences
            .iter()
            .map(|known| Expectation {
                case_contains: known.case_contains,
                differences: known.differences,
            })
            .collect();
        let case_count = self.outcomes.len();
        let judgement = judge(self.outcomes, &expectations);
        let mut failures = Vec::new();
        for (case, verdict) in &judgement.verdicts {
            match verdict {
                CaseVerdict::Matches => tracing::info!("PASS {method:?} {case}"),
                CaseVerdict::Expected(position, differences) => tracing::info!(
                    "KNOWN ({}) {method:?} {case}: {}",
                    known_divergences[*position].kind,
                    joined(differences)
                ),
                CaseVerdict::Differs(difference) => {
                    tracing::error!("FAIL {method:?} {case}: {difference}");
                    failures.push(format!("  FAIL {case}: {difference}"));
                }
                CaseVerdict::TimedOut(difference) => {
                    let shown = difference.as_ref().map_or_else(String::new, |difference| {
                        format!("; first difference {difference}")
                    });
                    tracing::error!("FAIL {method:?} {case}: a server timed out{shown}");
                    failures.push(format!("  FAIL {case}: a server timed out{shown}"));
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

fn joined(differences: &[FieldDifference]) -> String {
    differences
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// Opens both servers and derives the requests, or returns `None` when the
/// live environment or either endpoint is absent.
async fn open_fence() -> Result<Option<(Servers, Fence, LiveTestEnv)>> {
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(None);
    };
    let Some((zinder, reference)) = open_parity_clients().await? else {
        return Ok(None);
    };
    let mut servers = Servers {
        zinder,
        reference,
        deadline: ComparisonDeadline::after(COMPARISON_BUDGET),
    };
    let schedule = node_schedule(&env).await?;
    let fence = discover_fence(&mut servers, &schedule).await?;
    Ok(Some((servers, fence, env)))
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
    let timeout = servers.deadline.call_timeout();
    let (zinder_tip, reference_tip) = tokio::join!(
        tokio::time::timeout(timeout, servers.zinder.get_latest_block(ChainSpec {})),
        tokio::time::timeout(timeout, servers.reference.get_latest_block(ChainSpec {})),
    );
    let zinder_tip = zinder_tip
        .map_err(|_| eyre!("Zinder GetLatestBlock timed out after {timeout:?}"))??
        .into_inner();
    let reference_tip = reference_tip
        .map_err(|_| eyre!("the reference GetLatestBlock timed out after {timeout:?}"))??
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
    let mut pending_fixture = Vec::new();
    let nu8_fixture = schedule
        .activation_height_by_name("NU8")
        .is_some_and(|nu8_height| u64::from(nu8_height.value()) <= tip);
    if nu8_fixture {
        let chain = Nu8RegtestChain::load()?;
        pending_fixture = pending_fixture_transactions(&chain, tip)?;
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
        pending_fixture,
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

/// The fixture block above `tip`, whose transactions the node holds pending
/// when the fixture was loaded with `NU8_FIXTURE_PENDING_LAST_BLOCK=1`.
fn pending_fixture_height(tip: u64) -> Result<BlockHeight> {
    let height = u32::try_from(tip + 1).map_err(|_| eyre!("tip {tip} exceeds u32"))?;
    Ok(BlockHeight::new(height))
}

fn pending_fixture_transactions(
    chain: &Nu8RegtestChain,
    tip: u64,
) -> Result<Vec<PendingFixtureTransaction>> {
    Ok(chain
        .oracles(pending_fixture_height(tip)?)
        .iter()
        .filter(|oracle| !oracle.is_coinbase)
        .map(|oracle| PendingFixtureTransaction {
            txid: oracle.transaction_id.as_bytes().to_vec(),
            post_quantum: !oracle.post_quantum_inputs.is_empty()
                || !oracle.post_quantum_outputs.is_empty(),
        })
        .collect())
}

/// The first block holding each transaction shape the NU8 fixture covers.
///
/// A shape found only among the pending transactions of the block above the
/// tip is covered by `GetMempoolTx` instead, and logged as such.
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
    let pending_height = pending_fixture_height(tip)?;
    let mut heights = Vec::new();
    for (label, matches) in shapes {
        let first = chain.source_blocks().keys().copied().find(|height| {
            u64::from(height.value()) <= tip && chain.oracles(*height).iter().any(matches)
        });
        let Some(height) = first else {
            let pending = chain
                .oracles(pending_height)
                .iter()
                .any(|oracle| !oracle.is_coinbase && matches(oracle));
            if pending {
                tracing::info!("fixture {label}: pending above the tip, covered by GetMempoolTx");
                continue;
            }
            return Err(eyre!(
                "the NU8 fixture has no block with {label} at or below height {tip}, and no pending transaction with it"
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
    Ok(regtest_lookup_vectors()?
        .into_iter()
        .map(|vector| {
            let (label, kind) = if vector.canonical.is_some() {
                ("lookup vector", AddressKind::PostQuantum)
            } else {
                ("malformed lookup vector", AddressKind::Malformed)
            };
            FenceAddress {
                label: format!("{label} {}", vector.name),
                kind,
                address: vector.address,
            }
        })
        .collect())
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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

/// How long both servers may take to list the seeded pending transactions.
const MEMPOOL_WAIT: Duration = Duration::from_secs(60);

fn mempool_request(
    pool_types: &[i32],
    exclude_txid_suffixes: Vec<Vec<u8>>,
) -> lightwalletd::GetMempoolTxRequest {
    lightwalletd::GetMempoolTxRequest {
        exclude_txid_suffixes,
        pool_types: pool_types.to_vec(),
    }
}

#[tokio::test]
#[ignore = "live parity test; see CLAUDE.md §Live Node Tests"]
async fn get_mempool_tx_matches_reference() -> Result<()> {
    let _guard = init();
    let Some((servers, fence, env)) = open_fence().await? else {
        return Ok(());
    };
    let pending = seed_mempool(&env, &servers, &fence).await?;
    // The selection every seeded transaction appears under: a legacy spend
    // has only transparent data, and the fixture's pending transactions
    // carry post-quantum data too.
    let (_, watched_pool_types) = if fence.nu8_fixture {
        POOL_SELECTIONS[5]
    } else {
        POOL_SELECTIONS[1]
    };
    wait_for_pending(&servers, &pending, watched_pool_types).await?;

    let mut report = MethodReport::new(Method::GetMempoolTx, &fence);
    for (pools, pool_types) in POOL_SELECTIONS {
        report.record(
            pools,
            observe_both!(
                servers,
                stream get_mempool_tx,
                mempool_request(pool_types, Vec::new())
            ),
        );
    }
    let first = pending
        .first()
        .ok_or_else(|| eyre!("the mempool has no seeded transaction"))?;
    let four_byte_suffix = first[first.len().saturating_sub(4)..].to_vec();
    let oversized = [&[0_u8][..], first].concat();
    for (label, suffixes) in [
        ("an empty exclude suffix", vec![Vec::new()]),
        ("every pending txid excluded", pending.clone()),
        (
            "a four-byte suffix of one pending txid excluded",
            vec![four_byte_suffix],
        ),
        (
            "a suffix no pending txid ends with excluded",
            vec![suffix_of_no_txid(&pending)],
        ),
        ("an oversized exclude suffix", vec![oversized]),
    ] {
        report.record(
            label,
            observe_both!(
                servers,
                stream get_mempool_tx,
                mempool_request(watched_pool_types, suffixes.clone())
            ),
        );
    }
    report.finish()
}

/// Puts transactions in the node's mempool and returns their txids in the
/// byte order `CompactTx.txid` carries.
///
/// On the NU8 fixture they are the version 7 transactions of the fixture's
/// last block, which the loader leaves pending. On other chains the suite
/// signs a spend of a mature output of the parity transparent address and
/// sends it through Zinder.
async fn seed_mempool(env: &LiveTestEnv, servers: &Servers, fence: &Fence) -> Result<Vec<Vec<u8>>> {
    if fence.nu8_fixture {
        ensure!(
            !fence.pending_fixture.is_empty(),
            "the NU8 fixture has no pending transactions above height {}; load it with \
             NU8_FIXTURE_PENDING_LAST_BLOCK=1 so GetMempoolTx compares a non-empty mempool",
            fence.tip
        );
        ensure!(
            fence
                .pending_fixture
                .iter()
                .any(|transaction| transaction.post_quantum),
            "the pending NU8 fixture transactions carry no post-quantum data"
        );
        return Ok(fence
            .pending_fixture
            .iter()
            .map(|transaction| transaction.txid.clone())
            .collect());
    }
    let mut zinder = servers.zinder.clone();
    let (transaction_id, _) = servers
        .deadline
        .bound(
            "seeding the mempool with a parity transparent spend",
            broadcast_parity_transparent_spend(env, &mut zinder, fence.tip + 1),
        )
        .await?;
    Ok(vec![transaction_id.as_bytes().to_vec()])
}

/// Waits until both servers list every pending transaction under
/// `pool_types`.
async fn wait_for_pending(
    servers: &Servers,
    pending: &[Vec<u8>],
    pool_types: &[i32],
) -> Result<()> {
    let missing = |observed: &Observed<lightwalletd::CompactTx>| match observed {
        Observed::Stream {
            messages,
            end: StreamEnd::Completed,
        } => pending
            .iter()
            .filter(|txid| !messages.iter().any(|message| &message.txid == *txid))
            .count(),
        Observed::Reply(_) | Observed::Status(_) | Observed::Stream { .. } | Observed::TimedOut => {
            pending.len()
        }
    };
    let started = Instant::now();
    loop {
        let (zinder, reference) = observe_both!(
            servers,
            stream get_mempool_tx,
            mempool_request(pool_types, Vec::new())
        );
        let (zinder_missing, reference_missing) = (missing(&zinder), missing(&reference));
        if zinder_missing == 0 && reference_missing == 0 {
            tracing::info!(
                "both servers list the {} seeded pending transactions",
                pending.len()
            );
            return Ok(());
        }
        if started.elapsed() >= MEMPOOL_WAIT || servers.deadline.expired() {
            return Err(eyre!(
                "after {MEMPOOL_WAIT:?}, Zinder lacks {zinder_missing} and the reference lacks \
                 {reference_missing} of the {} seeded pending transactions",
                pending.len()
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// A two-byte suffix that no pending txid ends with.
fn suffix_of_no_txid(pending: &[Vec<u8>]) -> Vec<u8> {
    (0..=u16::MAX)
        .map(|candidate| candidate.to_le_bytes().to_vec())
        .find(|suffix| !pending.iter().any(|txid| txid.ends_with(suffix)))
        .unwrap_or_default()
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
    let Some((servers, fence, _)) = open_fence().await? else {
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
