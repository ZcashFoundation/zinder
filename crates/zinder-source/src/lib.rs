//! Source values and adapters for Zinder ingestion.
//!
//! This crate normalizes upstream node observations into source-domain values. It
//! does not decide canonical chain state and does not build durable artifacts.
//! Its [`decode`] module is the workspace's one decoder of serialized blocks
//! and transactions.

mod abandonable_work;
pub mod decode;
mod diagnostic_redaction;
mod json_rpc_mempool;
mod mempool_source;
mod node_auth;
mod node_call_budget;
mod node_capabilities;
mod node_set;
mod node_source;
mod node_target;
mod source_block;
mod source_chain_update;
mod source_error;
mod source_subtree_root;
mod source_transaction;
mod source_transparent_address;
pub mod tls_pem;
mod transparent_address;
mod transport;
mod upstream_health;
mod zebra_indexer_block;
mod zebra_indexer_chain_tip;
mod zebra_indexer_mempool;
mod zebra_json_rpc;
mod zebra_ready_endpoint;

pub use abandonable_work::run_abandonable_on_blocking_thread;
pub use decode::TransactionPublicFactSet;
pub use diagnostic_redaction::{REDACTED_UNTRUSTED_TEXT, redact_diagnostic, redact_untrusted_text};
pub use json_rpc_mempool::{
    DEFAULT_MEMPOOL_POLL_INTERVAL, JsonRpcMempoolSource, JsonRpcMempoolSourceOptions,
};
pub use mempool_source::{
    DEFAULT_MEMPOOL_MAX_TOTAL_RAW_TRANSACTION_BYTES, DEFAULT_MEMPOOL_MAX_TRANSACTION_COUNT,
    MempoolHydrationFailureReason, MempoolSource, MempoolSourceAdmissionLimits,
    MempoolSourceBackend, MempoolSourceCapabilities, MempoolSourceEntry, MempoolSourceEvent,
    MempoolSourceEventStream, MempoolSourceFactory,
};
pub use node_auth::{CookieSource, CookieSourceError, NodeAuth};
pub use node_capabilities::{NodeCapabilities, NodeCapabilitiesError, NodeCapability};
pub use node_set::{ACTIVE_NODE_ENDPOINT_CHANGED_REASON, NodeSet, NodeSetSwitch};
pub use node_source::{
    BroadcastNodeProbe, NodeBuildIdentity, NodeSource, NodeStorageMode, TransactionBroadcaster,
    discover_network_upgrade_activations, record_network_upgrade_activations_discovered,
};
pub use node_target::{
    DEFAULT_NODE_HEALTH_ESTIMATED_GAP_FLOOR_BLOCKS, DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS,
    DEFAULT_NODE_HEALTH_VERIFICATION_PROGRESS_FLOOR, DEFAULT_NODE_MAX_CONCURRENT_REQUESTS,
    DEFAULT_NODE_REQUEST_TIMEOUT_SECS, DISABLED_SENTINEL, IndexerTlsMaterial,
    MAX_NODE_MAX_CONCURRENT_REQUESTS, NodeAuthSection, NodeConfigError, NodeFallbackSections,
    NodeHealthConfig, NodeHealthSection, NodeIndexerClientIdentity, NodeIndexerTls,
    NodeIndexerTlsSection, NodeSection, NodeTarget, REDACTED_PLACEHOLDER, SecretNodeInput,
    redact_endpoint_url,
};
pub use source_block::{
    SourceBlock, SourceBlockHeader, block_header_from_raw_block_bytes, decode_rpc_block_hash,
    encode_rpc_block_hash,
};
pub use source_chain_update::{
    SourceChainCursor, SourceChainSegment, SourceChainSegmentLimits, SourceChainSegmentStats,
    SourceChainUpdate, SourceKnownTip,
};
pub use source_error::{SourceError, SourceFailureClass};
pub use source_subtree_root::{SourceSubtreeRoot, SourceSubtreeRoots};
pub use source_transaction::{
    parse_transaction_public_fact_set, parse_unmined_transaction_public_fact_set,
};
pub use source_transparent_address::{
    MAX_TRANSPARENT_ADDRESS_LOOKUP_ADDRESSES, SourceTransparentAddressBalance,
    SourceTransparentUnspentOutput, SourceTransparentUtxoPage, TransparentAddressLookup,
    TransparentAddressLookupBuilder, TransparentAddressLookupError, TransparentAddressRowLimit,
};
pub use transparent_address::{
    TransparentAddressParseError, TransparentReceiver, TransparentReceiverParseError,
    parse_transparent_receiver,
};
pub use transport::{
    ResilientClient, ZEBRA_REBUILD_THRESHOLD, ZebraIndexerChannelOptions, ZebraTransportError,
    build_zebra_json_rpc_client, connect_zebra_indexer_channel, connect_zebra_indexer_channel_lazy,
    is_transport_failure, validate_zebra_indexer_endpoint,
};
pub use upstream_health::{
    UPSTREAM_HEALTH_REASON_ESTIMATED_GAP_ABOVE_FLOOR, UPSTREAM_HEALTH_REASON_INSUFFICIENT_PEERS,
    UPSTREAM_HEALTH_REASON_NO_TIP, UPSTREAM_HEALTH_REASON_OK, UPSTREAM_HEALTH_REASON_SYNCING,
    UPSTREAM_HEALTH_REASON_VERIFICATION_PROGRESS_BELOW_FLOOR,
    UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
    UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT, UpstreamHealthSnapshot,
    upstream_health_shows_node_behind_peers,
};
pub use zebra_indexer_block::{ZebraIndexerBlockSource, ZebraIndexerBlockSourceOptions};
pub use zebra_indexer_chain_tip::{
    ChainTipNotification, ChainTipNotificationStream, ZebraIndexerChainTipSource,
    ZebraIndexerChainTipSourceOptions,
};
pub use zebra_indexer_mempool::{
    ZebraIndexerMempoolSource, ZebraIndexerMempoolSourceOptions, ZebraIndexerSourceTarget,
};
pub use zebra_json_rpc::{
    DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES, MAX_MINED_TRANSACTION_BATCH_SIZE,
    PostQuantumSupportAnswer, UpstreamTransactionLookup, ZebraJsonRpcSource,
    ZebraJsonRpcSourceOptions,
};
