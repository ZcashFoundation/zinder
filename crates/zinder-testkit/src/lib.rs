//! Deterministic chain, store, and node fixtures for Zinder tests.
//!
//! `zinder-testkit` is the single source of truth for synthetic chain shapes,
//! tempdir-backed production store pairs, and trait fakes used across the
//! workspace. Tests should reach for these helpers instead of duplicating
//! `synthetic_store()`, `FakeBroadcaster`, or bespoke `impl NodeSource` stubs.
//!
//! # Vocabulary
//!
//! - [`ChainFixture`] is a deterministic in-memory chain. It exposes block,
//!   compact-block, source-block, tree-state, and chain-epoch values keyed by
//!   height, plus fork helpers for reorg shape construction.
//! - [`CanonicalWriterFixture`] publishes a [`ChainFixture`] through the
//!   production canonical writer as complete or checkpointed history, then
//!   appends, replaces, and prunes on the admitted primary.
//! - [`WalletServingStoreFixture`] builds the production canonical and wallet
//!   stores, then opens immutable secondaries at one admitted serving fence.
//! - [`process_crash`] runs a child test that aborts at an armed crash point,
//!   so a parent test can reopen the store and assert crash recovery.
//! - [`TransparentTestKey`] signs transparent and shielding spends of a fixed
//!   test seed's outputs, and [`OrchardTestKey`] receives their shielded notes.
//! - [`TappedConnection`] wraps a client's byte stream and tallies the `PING`
//!   acknowledgements and `GOAWAY` frames the server sends, so a test can show
//!   what a server did with a client's keepalive pings.
//! - [`NativeIndexClients`] holds `ChainIndex` and `WalletIndex` clients over
//!   one channel to a native query listener.
//! - [`PublicListenerProbe`] checks a public wallet listener's gRPC health
//!   against its runtime's `/readyz` and lists the services reflection
//!   describes.
//! - [`MockNodeSource`] implements [`zinder_source::NodeSource`] over an
//!   in-memory chain, with settable tip, checkpoints, subtree roots, value
//!   pools, upstream health, injected faults, and recorded requests. Reach for
//!   it before writing a one-off node stub.
//! - [`MockTransactionBroadcaster`] implements
//!   [`zinder_source::TransactionBroadcaster`] with configurable per-call
//!   outcomes and a recording mode that captures calls for later inspection.
//!
//! # Features
//!
//! Fixtures that drive a service's production code sit behind a feature, so
//! a consumer compiles only the services it asks for:
//!
//! - `construction-fixture` enables `construction_fixture`: captured and
//!   synthetic Regtest blocks whose note commitments come from the ingest
//!   artifact builder.
//! - `nu8-serving-store` enables `nu8_serving_store`: the NU8 Regtest
//!   canonical store built through production construction, and the bundled
//!   views the tailer replays from it.
//!
//! # DX
//!
//! The crate is `publish = false` and exists purely to give tests a shared
//! vocabulary. Each helper has a small hand-rolled builder API; importing it
//! should never require knowing the layout of any internal struct field.
//!
//! # Boundary contract
//!
//! Every consumer must list `zinder-testkit` under `[dev-dependencies]` only.
//! Items in this crate (notably [`TransparentTestKey`], which uses
//! `zcash_primitives::transaction::builder::Builder::mock_build`) are
//! unsuitable for production signing or production transaction handling, and
//! the dev-dep-only rule is what keeps them out of release binaries. The CI
//! workspace gate (`cargo deny check`) enforces no production crate links
//! against this one.

pub mod binary_path;
pub mod block_fixtures;
pub mod block_merkle_root;
pub mod canonical_writer_fixture;
pub mod chain_fixture;
pub mod client_address_privacy;
pub mod commitment_tree_fixtures;
#[cfg(feature = "construction-fixture")]
pub mod construction_fixture;
pub mod formats;
pub mod grpc_web;
pub mod history_chain;
pub mod http2_frame_tap;
pub mod ingest_control_fixture;
pub mod json_rpc_test_server;
pub mod live;
pub mod log_capture;
pub mod materialized_view_fixture;
pub mod mock_mempool_source;
pub mod mock_node_source;
pub mod mock_transaction_broadcaster;
pub mod native_index_clients;
pub mod network_upgrade_fixtures;
pub mod note_commitment_chain;
pub mod nu8_mainnet_fixtures;
pub mod nu8_regtest_chain;
#[cfg(feature = "nu8-serving-store")]
pub mod nu8_serving_store;
pub mod ops_healthcheck;
pub mod orchard_test_key;
pub mod postgres;
pub mod process_crash;
pub mod public_listener_probe;
pub mod release_image_config;
pub mod repeated_request_fields;
pub mod runtime_allocator;
pub mod standard_fee;
pub mod transparent_signer;
pub mod upgrade_park_fixture;
pub mod wallet_serving_store_fixture;

pub use block_fixtures::{
    BLOCK_FIXTURES, ZCASH_MAINNET_NU8_ACTIVATION_BLOCK_3685000,
    ZCASH_MAINNET_NU8_COINBASE_ONLY_BLOCK_3685003,
    ZCASH_MAINNET_NU8_TRANSPARENT_SPEND_BLOCK_3685001, fixture_block_bytes,
};

/// Post-quantum lookup-string vectors: ZIP 316 Revision 2 `tu` addresses
/// with one post-quantum receiver, with and without metadata items, and
/// strings a server must refuse, for every network.
///
/// The one copy lives at `test-vectors/pq_ua_lookup_vectors.json` in the workspace, which
/// `zinder-core`'s tests read directly.
pub const PQ_UA_LOOKUP_VECTORS: &str =
    include_str!("../../../test-vectors/pq_ua_lookup_vectors.json");
pub use block_merkle_root::{
    child_block_with_coinbase_height, recompute_block_merkle_root, regtest_genesis_block_bytes,
};
pub use canonical_writer_fixture::{
    CanonicalBaseline, CanonicalBaselineInputs, CanonicalLiveBlock, CanonicalWriterFixture,
    canonical_live_blocks,
};
pub use chain_fixture::{
    ChainFixture, FixtureBlock, FixtureTransactionRows, build_fixture_transaction_rows,
    encode_fixture_block_replay, encode_fixture_block_replay_with_raw_block,
    synthetic_transaction_public_facts, with_fixture_transparent_sizes,
};
pub use commitment_tree_fixtures::{
    FIXTURE_NOTE_COMMITMENT, completed_sapling_subtree_frontier, completed_subtree_frontier,
    frontier_from_note_commitments, frontier_of_size, one_leaf_frontier, one_leaf_sapling_frontier,
};
pub use http2_frame_tap::{ServerFrameTally, TappedConnection};
pub use ingest_control_fixture::{IngestControlFixture, IngestControlFixtureService};
pub use json_rpc_test_server::{
    BatchResponseShape, JsonRpcRequest, JsonRpcStub, JsonRpcStubBuilder, JsonRpcTestServer,
    RpcReply, method,
};
pub use log_capture::{CapturedEvent, CapturedSpan, LogCapture};
pub use materialized_view_fixture::{
    MaterializedViewFixtureError, open_test_materialized_view_store_for_canonical,
    seed_transparent_outpoint_spends,
};
pub use mock_mempool_source::{
    MockMempoolSource, MockMempoolSourceClosed, MockMempoolSourceControl,
};
pub use mock_node_source::{MockNodeFault, MockNodeSource};
pub use mock_transaction_broadcaster::MockTransactionBroadcaster;
pub use native_index_clients::NativeIndexClients;
pub use network_upgrade_fixtures::{
    ZEBRA_MAINNET_BLOCKCHAIN_INFO, ZEBRA_TESTNET_BLOCKCHAIN_INFO, compiled_schedule_divergences,
    local_network_from_activations, sample_regtest_upgrade_activations,
};
pub use note_commitment_chain::{commitment_tree_checkpoints, with_note_commitments};
pub use nu8_mainnet_fixtures::{
    Nu8MainnetBlockFixture, Nu8MainnetHistoryLeaf, Nu8MainnetHistoryRootStatus,
    Nu8MainnetTransactionOracle, mainnet_upgrade_activations,
};
pub use nu8_regtest_chain::{
    NU8_ACTIVATION_HEIGHT, Nu8AddressAnswer, Nu8AddressCapture, Nu8AddressUnspentOutput,
    Nu8ChainState, Nu8PostQuantumOutput, Nu8RegtestChain, Nu8TransactionOracle,
    coinbase_only_nu8_block,
};
pub use ops_healthcheck::{OpsEndpointStub, check_binary_healthcheck};
pub use orchard_test_key::{OrchardAddress, OrchardTestKey, regtest_unified_address};
pub use public_listener_probe::{
    PROBE_WAIT_LIMIT, PublicListenerProbe, next_watch_status, watch_ends,
};
pub use release_image_config::check_release_image_config;
pub use repeated_request_fields::{RepeatedRequestField, repeated_request_fields};
pub use runtime_allocator::check_binary_allocates_through_jemalloc;
pub use transparent_signer::{
    LocalNetwork, P2pkhShieldingSpendArgs, P2pkhSpendArgs, ShieldedOutputPool,
    TRANSPARENT_BROADCAST_TEST_SEED, TransparentAddress, TransparentSignerError,
    TransparentTestKey, ZIP317_FEE_ONE_IN_ONE_OUT_ZATS, regtest_local_network,
};
pub use upgrade_park_fixture::{
    UNDECODABLE_TEST_BRANCH_ID, chain_mining_at_height_one, check_upgrade_park_refusal,
};
pub use wallet_serving_store_fixture::WalletServingStoreFixture;
