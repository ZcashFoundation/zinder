//! Zebra JSON-RPC source adapter.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use jsonrpsee::core::ClientError;
use jsonrpsee::core::client::ClientT;
use jsonrpsee::core::http_helpers::HttpError;
use jsonrpsee::core::params::{ArrayParams, BatchRequestBuilder};
use jsonrpsee::http_client::{HeaderMap, HeaderValue};
use jsonrpsee::types::{ErrorObject, ErrorObjectOwned};
use parking_lot::Mutex;
use secrecy::{ExposeSecret, SecretString};
use serde::de::{IgnoredAny, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::SemaphorePermit;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, BlockValuePoolBalances, BroadcastAccepted, BroadcastDuplicate,
    BroadcastInvalidEncoding, BroadcastQueued, BroadcastRejected, BroadcastRejectionReason,
    BroadcastUnknown, ChainValuePool, ChainValuePools, CommitmentTreeCheckpoint,
    CommitmentTreeFrontier, CommitmentTreeFrontierValidationError, CommitmentTreeFrontiers,
    CommitmentTreeFrontiersError, ConsensusBranchId, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, RawTransactionBytes, ShieldedProtocol,
    StandardFee, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange, TransactionBroadcastOutcome,
    TransactionId, ValuePoolBalance, wire::encode_post_quantum_lookup,
};

use crate::diagnostic_redaction::redact_untrusted_text;
use crate::{
    BroadcastNodeProbe, CookieSource, CookieSourceError, DEFAULT_NODE_MAX_CONCURRENT_REQUESTS,
    JsonRpcMempoolSource, JsonRpcMempoolSourceOptions, MempoolSource, MempoolSourceAdmissionLimits,
    MempoolSourceFactory, NodeAuth, NodeBuildIdentity, NodeCapabilities, NodeCapability,
    NodeHealthConfig, NodeSource, NodeStorageMode, NodeTarget, ResilientClient, SourceBlock,
    SourceChainSegment, SourceChainSegmentLimits, SourceChainSegmentStats, SourceChainUpdate,
    SourceError, SourceSubtreeRoot, SourceSubtreeRoots, SourceTransparentAddressBalance,
    SourceTransparentUnspentOutput, SourceTransparentUtxoPage, TransactionBroadcaster,
    TransparentAddressLookup, TransparentAddressRowLimit,
    UPSTREAM_HEALTH_REASON_ESTIMATED_GAP_ABOVE_FLOOR,
    UPSTREAM_HEALTH_REASON_VERIFICATION_PROGRESS_BELOW_FLOOR,
    UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK, UpstreamHealthSnapshot,
    ZEBRA_REBUILD_THRESHOLD, ZebraIndexerMempoolSource, ZebraIndexerMempoolSourceOptions,
    ZebraIndexerSourceTarget, ZebraTransportError, decode_rpc_block_hash, encode_rpc_block_hash,
    node_call_budget::{NodeCallBudget, NodeCallLane},
    source_block::wire_error_to_transaction_id_error,
    source_chain_update::SourceChainCursorPosition,
    source_transparent_address::{
        UtxoRowBound, ZebraAddressBalance, ZebraAddressUtxo, decode_address_utxos,
    },
    transport::ZebraSourceClient,
    zebra_ready_endpoint::ZebraReadyClient,
};

/// Result of looking up a transaction at the upstream node.
///
/// Used by the polling mempool source to classify a txid that disappeared
/// from successive `getrawmempool` snapshots: a txid still present but
/// reported as mined produces a [`crate::MempoolSourceEvent::Mined`]; a
/// txid that the node no longer recognizes produces
/// [`crate::MempoolSourceEvent::Invalidated`] with reason
/// [`zinder_core::MempoolEvictionReason::Unknown`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum UpstreamTransactionLookup {
    /// Transaction is still visible in the upstream mempool.
    InMempool,
    /// Transaction was mined into a block on the upstream best chain.
    Mined {
        /// Height at which the upstream node reports the transaction is mined.
        mined_height: BlockHeight,
        /// Hash of the block that mined the transaction, as reported by the
        /// upstream node.
        block_hash: BlockHash,
    },
    /// Transaction is not in the upstream mempool or main chain.
    NotFound,
}

/// Default capability set assumed for Zebra JSON-RPC sources.
///
/// Used until [`NodeSource::probe_capabilities`] runs. Operators
/// should treat this as a baseline; the probed value is the source of truth
/// at runtime.
fn default_zebra_capabilities() -> NodeCapabilities {
    NodeCapabilities::from_trusted([
        NodeCapability::JsonRpc,
        NodeCapability::BestChainBlocks,
        NodeCapability::SourceChainSegments,
        NodeCapability::TipId,
        NodeCapability::TreeState,
        NodeCapability::SubtreeRoots,
        NodeCapability::TransactionBroadcast,
        NodeCapability::ChainValuePools,
        NodeCapability::BlockValuePoolBalances,
        NodeCapability::HistoricalBlockBodies,
    ])
}

/// Returns `capabilities` with [`NodeCapability::ReadinessProbe`] added when
/// `enabled` is true, or with it cleared otherwise.
///
/// Operators opt in to the probe by setting `[node.health].addr`; sources
/// without that configuration must not advertise the capability because
/// the background probe is the only mechanism that exercises it.
fn with_readiness_probe_capability(
    capabilities: NodeCapabilities,
    enabled: bool,
) -> NodeCapabilities {
    let mut entries: Vec<NodeCapability> = capabilities
        .iter()
        .filter(|capability| *capability != NodeCapability::ReadinessProbe)
        .collect();
    if enabled {
        entries.push(NodeCapability::ReadinessProbe);
    }
    NodeCapabilities::from_trusted(entries)
}

/// Default maximum JSON-RPC response body size.
pub const DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES: NonZeroU64 =
    NonZeroU64::MIN.saturating_add((64 * 1024 * 1024) - 1);

/// JSON-RPC error code returned for invalid transaction encodings.
const JSON_RPC_INVALID_ENCODING_CODE: i32 = -22;
/// JSON-RPC error code returned for transactions already in the mempool.
const JSON_RPC_DUPLICATE_TRANSACTION_CODE: i32 = -27;
/// JSON-RPC error code returned when a txid is not in mempool or main chain.
const JSON_RPC_INVALID_ADDRESS_OR_KEY_CODE: i32 = -5;
/// JSON-RPC 2.0 code for a method the server does not implement.
const JSON_RPC_METHOD_NOT_FOUND_CODE: i64 = -32_601;
/// Explicit server refusals during startup or initial block download.
const JSON_RPC_IN_WARMUP_CODE: i64 = -28;
const JSON_RPC_CLIENT_IN_INITIAL_DOWNLOAD_CODE: i64 = -10;
/// JSON-RPC code Zebra's and Zakura's servers answer instead of a response
/// larger than their `rpc.max_response_body_size`.
const JSON_RPC_OVERSIZED_RESPONSE_CODE: i64 = -32_008;
/// Attempts of a `getaddresstxids` lookup before a chain tip that changes
/// during each one is reported.
const TRANSPARENT_ADDRESS_TIP_ATTEMPTS: u32 = 3;
/// JSON-RPC error code for general transaction verification failures.
///
/// Zebra collapses every mempool rejection into this code; the
/// `classify_broadcast_error` unit tests use it as the call code.
#[cfg(test)]
const JSON_RPC_VERIFY_CODE: i32 = -25;

/// Peer label for this source's [`ResilientClient`].
///
/// Surfaces on `zinder_transport_reconnect_total{peer}` and on
/// `zinder::transport` log events. Matches the `source` label used by
/// per-RPC metrics so operators can correlate the two.
const ZEBRA_JSON_RPC_PEER_LABEL: &str = "zebra_json_rpc";

/// Counter of JSON-RPC calls the upstream node refused with HTTP 429,
/// labelled by `source` and `method`.
const NODE_RATE_LIMITED_COUNTER: &str = "zinder_node_rate_limited_total";

/// Every JSON-RPC `method` label [`ZebraJsonRpcSource`] emits on node
/// request and rate-limit metrics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum JsonRpcMethod {
    BatchGetblock,
    GetAddressBalance,
    GetAddressTxids,
    GetAddressUtxos,
    GetBestBlockHeightAndHash,
    GetWalletTip,
    GetBlock,
    GetBlockValuePools,
    GetBlockchainInfo,
    GetBlockHash,
    GetInfo,
    GetRawMempool,
    GetRawTransaction,
    GetStandardFee,
    RpcDiscover,
    SendRawTransaction,
    ZGetSubtreesByIndex,
    ZGetTreestate,
    ZGetTreestateAtBlock,
}

impl JsonRpcMethod {
    #[cfg(test)]
    const ALL: [Self; 16] = [
        Self::BatchGetblock,
        Self::GetAddressBalance,
        Self::GetAddressTxids,
        Self::GetAddressUtxos,
        Self::GetBestBlockHeightAndHash,
        Self::GetBlock,
        Self::GetBlockchainInfo,
        Self::GetBlockHash,
        Self::GetInfo,
        Self::GetRawMempool,
        Self::GetRawTransaction,
        Self::GetStandardFee,
        Self::RpcDiscover,
        Self::SendRawTransaction,
        Self::ZGetSubtreesByIndex,
        Self::ZGetTreestate,
    ];

    const fn as_str(self) -> &'static str {
        match self {
            Self::BatchGetblock => "batch_getblock",
            Self::GetAddressBalance => "getaddressbalance",
            Self::GetAddressTxids => "getaddresstxids",
            Self::GetAddressUtxos => "getaddressutxos",
            Self::GetBestBlockHeightAndHash | Self::GetWalletTip => "getbestblockheightandhash",
            Self::GetBlock | Self::GetBlockValuePools => "getblock",
            Self::GetBlockchainInfo => "getblockchaininfo",
            Self::GetBlockHash => "getblockhash",
            Self::GetInfo => "getinfo",
            Self::GetRawMempool => "getrawmempool",
            Self::GetRawTransaction => "getrawtransaction",
            Self::GetStandardFee => "getstandardfee",
            Self::RpcDiscover => "rpc.discover",
            Self::SendRawTransaction => "sendrawtransaction",
            Self::ZGetSubtreesByIndex => "z_getsubtreesbyindex",
            Self::ZGetTreestate | Self::ZGetTreestateAtBlock => "z_gettreestate",
        }
    }

    /// Chain reads must distinguish an unusable reply from a lost connection.
    /// Forwarded wallet reads and broadcasts retain their retryable wire errors.
    const fn rejects_unusable_replies(self) -> bool {
        matches!(
            self,
            Self::BatchGetblock
                | Self::GetBestBlockHeightAndHash
                | Self::GetBlock
                | Self::ZGetSubtreesByIndex
                | Self::ZGetTreestateAtBlock
        )
    }
}

/// Canonical finite set of JSON-RPC `method` labels pre-registered at startup.
const KNOWN_JSON_RPC_METHODS: &[&str] = &[
    JsonRpcMethod::BatchGetblock.as_str(),
    JsonRpcMethod::GetAddressBalance.as_str(),
    JsonRpcMethod::GetAddressTxids.as_str(),
    JsonRpcMethod::GetAddressUtxos.as_str(),
    JsonRpcMethod::GetBestBlockHeightAndHash.as_str(),
    JsonRpcMethod::GetBlock.as_str(),
    JsonRpcMethod::GetBlockchainInfo.as_str(),
    JsonRpcMethod::GetBlockHash.as_str(),
    JsonRpcMethod::GetInfo.as_str(),
    JsonRpcMethod::GetRawMempool.as_str(),
    JsonRpcMethod::GetRawTransaction.as_str(),
    JsonRpcMethod::GetStandardFee.as_str(),
    JsonRpcMethod::RpcDiscover.as_str(),
    JsonRpcMethod::SendRawTransaction.as_str(),
    JsonRpcMethod::ZGetSubtreesByIndex.as_str(),
    JsonRpcMethod::ZGetTreestate.as_str(),
];

/// Describes and pre-registers `zinder_node_rate_limited_total` at zero for
/// every JSON-RPC method [`ZebraJsonRpcSource`] emits.
fn register_node_rate_limited_counter() {
    metrics::describe_counter!(
        NODE_RATE_LIMITED_COUNTER,
        metrics::Unit::Count,
        "JSON-RPC calls the upstream node refused with HTTP 429, labelled by \
         `source` and `method`."
    );
    for method_name in KNOWN_JSON_RPC_METHODS {
        metrics::counter!(
            NODE_RATE_LIMITED_COUNTER,
            "source" => ZEBRA_JSON_RPC_PEER_LABEL,
            "method" => *method_name
        )
        .increment(0);
    }
}

/// Node source backed by Zebra's JSON-RPC API.
#[derive(Clone)]
pub struct ZebraJsonRpcSource {
    network: Network,
    client: ResilientClient<ZebraSourceClient>,
    awaited_cookie: Option<Arc<AwaitedCookie>>,
    max_response_bytes: NonZeroU64,
    request_timeout: Duration,
    broadcast_timeout: Option<Duration>,
    call_budget: NodeCallBudget,
    cached_capabilities: Arc<Mutex<NodeCapabilities>>,
    health_floors: (f64, u32),
    ready_endpoint: Option<(String, ZebraReadyClient)>,
    indexer_target: Option<ZebraIndexerSourceTarget>,
}

/// What a [`ZebraJsonRpcSource`] needs to build its JSON-RPC client.
struct JsonRpcClientSettings {
    json_rpc_addr: String,
    node_auth: NodeAuth,
    request_timeout: Duration,
    max_response_bytes: NonZeroU64,
}

impl JsonRpcClientSettings {
    fn client_with(&self, headers: HeaderMap) -> Result<ZebraSourceClient, ZebraTransportError> {
        crate::transport::build_zebra_source_client(
            &self.json_rpc_addr,
            self.request_timeout,
            self.max_response_bytes,
            headers,
        )
    }

    fn authorized_client(&self) -> Result<ZebraSourceClient, SourceError> {
        let headers = derive_authorization_headers(&self.node_auth)?;
        self.client_with(headers)
            .map_err(|error| SourceError::NodeUnavailable {
                reason: error.to_string(),
            })
    }

    const fn reads_cookie_file(&self) -> bool {
        matches!(self.node_auth, NodeAuth::Cookie(CookieSource::File(_)))
    }
}

/// A cookie file that could not be read when the source was built.
///
/// Zebra writes its cookie file when it starts, so a process that starts
/// before its node finds none. Until the file is read, each request reads it
/// first and fails with [`SourceError::NodeUnavailable`] without contacting
/// the node.
struct AwaitedCookie {
    client_settings: Arc<JsonRpcClientSettings>,
    read: AtomicBool,
}

impl AwaitedCookie {
    fn new(client_settings: &Arc<JsonRpcClientSettings>) -> Arc<Self> {
        Arc::new(Self {
            client_settings: Arc::clone(client_settings),
            read: AtomicBool::new(false),
        })
    }
}

/// Runtime options for [`ZebraJsonRpcSource`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZebraJsonRpcSourceOptions {
    /// Maximum total time spent on one JSON-RPC request.
    pub request_timeout: Duration,
    /// Maximum JSON-RPC response body size accepted from the node.
    pub max_response_bytes: NonZeroU64,
    /// Timeout applied only to `sendrawtransaction` calls.
    ///
    /// Zebra can stall for the full 30s `request_timeout` during a block-solve
    /// spike while a broadcast is queued. A tighter per-broadcast timeout lets
    /// callers retry sooner without shrinking the global timeout for block
    /// fetches, which legitimately run long. `None` falls back to
    /// `request_timeout`.
    pub broadcast_timeout: Option<Duration>,
    /// Most JSON-RPC calls the source and its clones have in flight at once.
    ///
    /// A call waits for a free slot for at most its own timeout, then fails
    /// with [`SourceError::NodeUnavailable`] without contacting the node.
    /// Upstream-health probes and the post-quantum support probe each use a
    /// separate slot.
    pub max_concurrent_requests: NonZeroU32,
}

impl Default for ZebraJsonRpcSourceOptions {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(30),
            max_response_bytes: DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
            broadcast_timeout: None,
            max_concurrent_requests: DEFAULT_NODE_MAX_CONCURRENT_REQUESTS,
        }
    }
}

impl ZebraJsonRpcSource {
    /// Returns the network whose blocks this source decodes.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }

    /// Returns the static baseline capability set Zebra JSON-RPC sources
    /// are assumed to support before runtime discovery runs.
    ///
    /// Production code should prefer [`NodeSource::probe_capabilities`]
    /// (which writes the discovered set into the per-source cache); this
    /// constant exists for tests and for compile-time defaults.
    #[must_use]
    pub fn baseline_capabilities() -> NodeCapabilities {
        default_zebra_capabilities()
    }

    /// Fetches the chain checkpoint identity, block time, and commitment-tree
    /// frontiers at `height` from the node.
    ///
    /// This is the data Zinder needs to bootstrap canonical storage from a
    /// recent height instead of replaying the chain from genesis. The values
    /// come from one height-keyed `z_gettreestate` request. Frontier presence
    /// is validated against `network_upgrade_activations`, including custom
    /// Testnet and Regtest schedules. When the block is already identified,
    /// [`NodeSource::fetch_chain_checkpoint_for_block`] keys the same request
    /// by its hash instead.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::BlockUnavailable`] when the node does not
    /// have the requested height (e.g. because it is still syncing),
    /// [`SourceError::HistoricalTreeStateUnavailable`] when the node
    /// permanently lacks the tree state at that height, and
    /// [`SourceError::SourceProtocolMismatch`] when the response identity is
    /// malformed or does not match `height`. Capability discovery
    /// ([`NodeSource::probe_capabilities`]) does not gate this call.
    pub async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.fetch_tree_state_checkpoint(height, None, network_upgrade_activations)
            .await
    }

    /// Reads one `z_gettreestate` checkpoint, keyed by `block_hash` when the
    /// block is identified and by `height` otherwise.
    async fn fetch_tree_state_checkpoint(
        &self,
        height: BlockHeight,
        block_hash: Option<BlockHash>,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        if network_upgrade_activations.network() != self.network {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "checkpoint activation table network does not match the node source",
            });
        }
        if network_upgrade_activations
            .activation_height_by_name("Sapling")
            .is_none()
        {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "checkpoint activation table is missing Sapling",
            });
        }
        let request_key =
            block_hash.map_or_else(|| height.value().to_string(), encode_rpc_block_hash);
        let method = if block_hash.is_some() {
            JsonRpcMethod::ZGetTreestateAtBlock
        } else {
            JsonRpcMethod::ZGetTreestate
        };
        let tree_state: ZebraGetTreestate = self
            .call_with_result_shape(
                method,
                positional_params([Value::from(request_key)])?,
                |error| match block_hash {
                    Some(block_hash) => {
                        block_tree_state_call_error(BlockId::new(height, block_hash), error)
                    }
                    None => tree_state_call_error(height, error),
                },
                "z_gettreestate returned an invalid checkpoint object",
            )
            .await?;
        if tree_state.height != height.value() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "z_gettreestate height does not match requested checkpoint height",
            });
        }
        let response_hash = decode_rpc_block_hash(&tree_state.hash)?;
        if block_hash.is_some_and(|requested_hash| requested_hash != response_hash) {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "z_gettreestate hash does not match the requested block",
            });
        }
        let block_id = BlockId::new(height, response_hash);
        let block_time_seconds = tree_state.time;
        let frontiers = decode_zebra_commitment_tree_frontiers(
            tree_state,
            height,
            network_upgrade_activations,
        )?;

        Ok(CommitmentTreeCheckpoint::new(
            block_id,
            block_time_seconds,
            frontiers,
        ))
    }

    /// Fetches the hash of the block the node's best chain holds at `height`.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::BlockUnavailable`] when the node holds no block
    /// at `height`, such as one above its tip.
    pub async fn fetch_block_hash(&self, height: BlockHeight) -> Result<BlockHash, SourceError> {
        let block_hash_hex = self
            .call_typed::<String>(
                JsonRpcMethod::GetBlockHash,
                positional_params([Value::from(height.value())])?,
                |error| block_read_error(height, &error.message),
            )
            .await?;
        decode_rpc_block_hash(&block_hash_hex)
    }

    /// Creates a Zebra JSON-RPC source.
    pub fn new(
        network: Network,
        json_rpc_addr: impl Into<String>,
        node_auth: NodeAuth,
        request_timeout: Duration,
    ) -> Result<Self, SourceError> {
        Self::with_options(
            network,
            json_rpc_addr,
            node_auth,
            ZebraJsonRpcSourceOptions {
                request_timeout,
                ..ZebraJsonRpcSourceOptions::default()
            },
        )
    }

    /// Creates a Zebra JSON-RPC source with explicit runtime options.
    ///
    /// Construction does not contact the node. A cookie file that is missing
    /// or empty does not fail it either, because the node writes the file
    /// when it starts: until the file can be read, each request fails with
    /// [`SourceError::NodeUnavailable`] without reaching the node.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::NodeUnavailable`] when `json_rpc_addr` cannot
    /// be used or inline cookie credentials are empty.
    pub fn with_options(
        network: Network,
        json_rpc_addr: impl Into<String>,
        node_auth: NodeAuth,
        options: ZebraJsonRpcSourceOptions,
    ) -> Result<Self, SourceError> {
        let max_response_bytes = options.max_response_bytes;
        let broadcast_timeout = options.broadcast_timeout;
        let client_settings = Arc::new(JsonRpcClientSettings {
            json_rpc_addr: json_rpc_addr.into(),
            node_auth,
            request_timeout: options.request_timeout,
            max_response_bytes,
        });

        let (initial_headers, awaited_cookie) =
            match derive_authorization_headers(&client_settings.node_auth) {
                Ok(headers) => (headers, None),
                // Inline credentials come from configuration, so only a
                // cookie file is awaited.
                Err(_) if client_settings.reads_cookie_file() => {
                    (HeaderMap::new(), Some(AwaitedCookie::new(&client_settings)))
                }
                Err(error) => return Err(error),
            };
        let initial_client = client_settings
            .client_with(initial_headers)
            .map_err(|error| SourceError::NodeUnavailable {
                reason: error.to_string(),
            })?;

        let rebuilder_settings = Arc::clone(&client_settings);
        let client = ResilientClient::new(
            initial_client,
            ZEBRA_JSON_RPC_PEER_LABEL,
            ZEBRA_REBUILD_THRESHOLD,
            move || {
                let settings = Arc::clone(&rebuilder_settings);
                async move {
                    let headers =
                        derive_authorization_headers(&settings.node_auth).map_err(|error| {
                            ZebraTransportError::ClientBuildFailed(error.to_string())
                        })?;
                    settings.client_with(headers)
                }
            },
        );

        register_node_rate_limited_counter();

        Ok(Self {
            network,
            client,
            awaited_cookie,
            max_response_bytes,
            request_timeout: options.request_timeout,
            broadcast_timeout,
            call_budget: NodeCallBudget::new(options.max_concurrent_requests),
            cached_capabilities: Arc::new(Mutex::new(default_zebra_capabilities())),
            health_floors: NodeHealthConfig::default_floors(),
            ready_endpoint: None,
            indexer_target: None,
        })
    }

    /// Creates the source one resolved [`NodeTarget`] describes: its
    /// JSON-RPC options, upstream-health probe, and indexer endpoint.
    pub fn from_node_target(target: &NodeTarget) -> Result<Self, SourceError> {
        Self::with_options(
            target.network,
            &target.json_rpc_addr,
            target.node_auth.clone(),
            ZebraJsonRpcSourceOptions {
                request_timeout: target.request_timeout,
                max_response_bytes: target.max_response_bytes,
                broadcast_timeout: target.broadcast_timeout,
                max_concurrent_requests: target.max_concurrent_requests,
            },
        )
        .map(|source| {
            source
                .with_health_config(target.health.clone())
                .with_indexer_target(ZebraIndexerSourceTarget::from_node_target(target))
        })
    }

    /// Returns a clone whose every JSON-RPC call uses the readiness-probe
    /// slot instead of the `node.max_concurrent_requests` budget.
    ///
    /// A readiness probe that verifies the node before it observes it, such
    /// as reading its methods, activation table, and tip block, runs through
    /// this view so calls holding every shared slot cannot fail readiness.
    /// The clone shares the client, capability cache, and both slot pools.
    #[must_use]
    pub fn for_readiness_probes(&self) -> Self {
        Self {
            call_budget: self.call_budget.readiness_view(),
            ..self.clone()
        }
    }

    /// Sets the indexer endpoint whose mempool stream
    /// [`MempoolSourceFactory::mempool_source`] follows. `None` selects
    /// JSON-RPC mempool polling.
    #[must_use]
    pub fn with_indexer_target(mut self, indexer_target: Option<ZebraIndexerSourceTarget>) -> Self {
        self.indexer_target = indexer_target;
        self
    }

    /// Installs the upstream-health probe configuration.
    ///
    /// Pass the resolved [`NodeHealthConfig`] from
    /// [`NodeTarget::health`](crate::NodeTarget::health).
    /// [`NodeSource::poll_upstream_health`] tries Zebra's `/ready` endpoint
    /// when configured and uses the JSON-RPC floors whenever it falls back
    /// to `getblockchaininfo` per [ADR-0009 §Upstream sync detection].
    ///
    /// [ADR-0009 §Upstream sync detection]:
    ///     ../../../docs/adrs/0009-ingest-lifecycle-and-construction.md#upstream-sync-detection
    #[must_use]
    pub fn with_health_config(mut self, health_config: Option<NodeHealthConfig>) -> Self {
        self.health_floors =
            health_config
                .as_ref()
                .map_or(NodeHealthConfig::default_floors(), |config| {
                    (
                        config.verification_progress_floor,
                        config.estimated_gap_floor_blocks,
                    )
                });
        self.ready_endpoint = health_config.and_then(|config| {
            config
                .addr
                .map(|addr| (addr, ZebraReadyClient::new(config.poll_interval)))
        });
        let mut cache = self.cached_capabilities.lock();
        *cache = with_readiness_probe_capability(*cache, self.ready_endpoint.is_some());
        drop(cache);
        self
    }

    /// Returns the client for the next request.
    ///
    /// While a cookie file awaited since construction is unread, this reads
    /// it first and fails when it is still missing or empty.
    fn request_client(&self) -> Result<Arc<ZebraSourceClient>, SourceError> {
        if let Some(awaited) = &self.awaited_cookie
            && !awaited.read.load(Ordering::Acquire)
        {
            self.client
                .replace(awaited.client_settings.authorized_client()?);
            awaited.read.store(true, Ordering::Release);
        }
        Ok(self.client.snapshot())
    }

    /// Waits for a JSON-RPC call slot on `lane`, for at most the request
    /// timeout.
    async fn admit(
        &self,
        lane: NodeCallLane,
        operation: &'static str,
    ) -> Result<SemaphorePermit<'_>, SourceError> {
        self.call_budget
            .admit(lane, operation, self.request_timeout)
            .await
    }

    async fn call_typed<Response>(
        &self,
        method: JsonRpcMethod,
        params: ArrayParams,
        map_call_error: impl FnOnce(JsonRpcCallError) -> SourceError,
    ) -> Result<Response, SourceError>
    where
        Response: for<'de> Deserialize<'de>,
    {
        self.call_decoding(method, params, map_call_error, Ok).await
    }

    /// Calls `method` and decodes its result apart from the JSON-RPC
    /// envelope.
    ///
    /// A result that does not decode as `Response` is reported as
    /// [`SourceError::SourceProtocolMismatch`] with `shape_mismatch_reason`.
    /// It does not count toward the client rebuild, because the node
    /// answered and a fresh connection gets the same answer.
    async fn call_with_result_shape<Response>(
        &self,
        method: JsonRpcMethod,
        params: ArrayParams,
        map_call_error: impl FnOnce(JsonRpcCallError) -> SourceError,
        shape_mismatch_reason: &'static str,
    ) -> Result<Response, SourceError>
    where
        Response: for<'de> Deserialize<'de>,
    {
        self.call_decoding(
            method,
            params,
            map_call_error,
            |raw_result: Box<RawValue>| decode_result_shape(&raw_result, shape_mismatch_reason),
        )
        .await
    }

    async fn call_decoding<WireResponse, Response>(
        &self,
        method: JsonRpcMethod,
        params: ArrayParams,
        map_call_error: impl FnOnce(JsonRpcCallError) -> SourceError,
        decode: impl FnOnce(WireResponse) -> Result<Response, SourceError>,
    ) -> Result<Response, SourceError>
    where
        WireResponse: for<'de> Deserialize<'de>,
    {
        self.call_decoding_async(method, params, map_call_error, |response| {
            std::future::ready(decode(response))
        })
        .await
    }

    async fn call_decoding_async<WireResponse, Response, DecodeFuture>(
        &self,
        method: JsonRpcMethod,
        params: ArrayParams,
        map_call_error: impl FnOnce(JsonRpcCallError) -> SourceError,
        decode: impl FnOnce(WireResponse) -> DecodeFuture,
    ) -> Result<Response, SourceError>
    where
        WireResponse: for<'de> Deserialize<'de>,
        DecodeFuture: Future<Output = Result<Response, SourceError>>,
    {
        let _slot = self.admit(NodeCallLane::Shared, method.as_str()).await?;
        self.call_decoding_admitted_async(
            method,
            params,
            |error| Err(map_call_error(error)),
            decode,
        )
        .await
    }

    /// Calls `method` on a call slot the caller holds.
    ///
    /// `resolve_call_error` decides what a JSON-RPC error reply means. The
    /// request metrics record its outcome, so a caller that expects the reply
    /// returns `Ok` and the call counts as answered.
    async fn call_decoding_admitted<WireResponse, Response>(
        &self,
        method: JsonRpcMethod,
        params: ArrayParams,
        resolve_call_error: impl FnOnce(JsonRpcCallError) -> Result<Response, SourceError>,
        decode: impl FnOnce(WireResponse) -> Result<Response, SourceError>,
    ) -> Result<Response, SourceError>
    where
        WireResponse: for<'de> Deserialize<'de>,
    {
        self.call_decoding_admitted_async(method, params, resolve_call_error, |response| {
            std::future::ready(decode(response))
        })
        .await
    }

    async fn call_decoding_admitted_async<WireResponse, Response, DecodeFuture>(
        &self,
        method: JsonRpcMethod,
        params: ArrayParams,
        resolve_call_error: impl FnOnce(JsonRpcCallError) -> Result<Response, SourceError>,
        decode: impl FnOnce(WireResponse) -> DecodeFuture,
    ) -> Result<Response, SourceError>
    where
        WireResponse: for<'de> Deserialize<'de>,
        DecodeFuture: Future<Output = Result<Response, SourceError>>,
    {
        let method_name = method.as_str();
        let started_at = Instant::now();
        let client_result = self
            .request_client()?
            .request::<WireResponse, _>(method_name, params)
            .await;
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &client_result,
            method,
            self.max_response_bytes,
        ));
        let rpc_outcome = match client_result {
            Ok(response) => decode(response).await,
            Err(ClientError::Call(error)) => resolve_call_error(JsonRpcCallError::from(error)),
            Err(error) => Err(map_transport_error(&error, method, self.max_response_bytes)),
        };
        record_json_rpc_source_outcome(method, started_at, &rpc_outcome);

        rpc_outcome
    }

    async fn fetch_blocks_at_batch(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<BatchedSourceBlocks, SourceError> {
        let mut pending = vec![(start_height, end_height)];
        let mut blocks = Vec::with_capacity(block_height_span_len(start_height, end_height));
        let mut stats = SourceChainSegmentStats::default();

        while let Some((range_start, range_end)) = pending.pop() {
            let started_at = Instant::now();
            let outcome = self
                .fetch_blocks_at_batch_inner(range_start, range_end)
                .await;
            record_json_rpc_source_outcome(JsonRpcMethod::BatchGetblock, started_at, &outcome);
            match outcome {
                Ok(mut range_blocks) => {
                    stats = stats.with_added_response_payload_bytes(
                        range_blocks.stats.response_payload_bytes(),
                    );
                    blocks.append(&mut range_blocks.blocks);
                }
                Err(error) if source_response_too_large(&error) => {
                    let Some(((left_start, left_end), (right_start, right_end))) =
                        split_inclusive_height_range(range_start, range_end)
                    else {
                        return Err(error);
                    };
                    let retry_accounting =
                        offending_range_split_retry_accounting(range_start, range_end);
                    // A child that is still oversized returns through this branch,
                    // so recursive splits add their own requests and block attempts.
                    metrics::counter!(
                        "zinder_node_source_segment_split_total",
                        "source" => "zebra_json_rpc",
                        "reason" => "response_too_large"
                    )
                    .increment(1);
                    metrics::counter!(
                        "zinder_node_source_segment_offending_range_retry_requests_total",
                        "source" => "zebra_json_rpc",
                        "reason" => "response_too_large"
                    )
                    .increment(retry_accounting.request_count);
                    metrics::counter!(
                        "zinder_node_source_segment_offending_range_retry_blocks_total",
                        "source" => "zebra_json_rpc",
                        "reason" => "response_too_large"
                    )
                    .increment(retry_accounting.block_count);
                    stats = stats.with_added_splits(1);
                    tracing::warn!(
                        target: "zinder::source",
                        event = "source_chain_segment_split",
                        start_height = range_start.value(),
                        end_height = range_end.value(),
                        left_start_height = left_start.value(),
                        left_end_height = left_end.value(),
                        right_start_height = right_start.value(),
                        right_end_height = right_end.value(),
                        max_response_bytes = self.max_response_bytes.get(),
                        "source-chain segment exceeded the configured JSON-RPC response limit; splitting the range"
                    );
                    pending.push((right_start, right_end));
                    pending.push((left_start, left_end));
                }
                Err(error) => return Err(error),
            }
        }

        stats = stats.with_connected_blocks(blocks.len());
        Ok(BatchedSourceBlocks { blocks, stats })
    }

    async fn fetch_blocks_at_batch_inner(
        &self,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<BatchedSourceBlocks, SourceError> {
        let heights = block_heights_inclusive(start_height, end_height);
        if heights.is_empty() {
            return Ok(BatchedSourceBlocks {
                blocks: Vec::new(),
                stats: SourceChainSegmentStats::default(),
            });
        }

        let mut batch = BatchRequestBuilder::new();
        for height in &heights {
            let height_param = Value::from(height.value().to_string());
            batch
                .insert(
                    JsonRpcMethod::GetBlock.as_str(),
                    positional_params([height_param, Value::from(0)])?,
                )
                .map_err(|source| SourceError::SourcePayloadEncodingFailed { source })?;
        }

        let batch_method = JsonRpcMethod::BatchGetblock;
        let slot = self
            .admit(NodeCallLane::Shared, batch_method.as_str())
            .await?;
        let batch_result = self
            .request_client()?
            .batch_request::<BatchGetblockEntry>(batch)
            .await;
        drop(slot);
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &batch_result,
            batch_method,
            self.max_response_bytes,
        ));
        let batch_response: Vec<Result<BatchGetblockEntry, ErrorObjectOwned>> = batch_result
            .map_err(|error| map_transport_error(&error, batch_method, self.max_response_bytes))?
            .into_iter()
            .map(|entry| entry.map_err(ErrorObject::into_owned))
            .collect();

        let network = self.network;
        run_abandonable_on_blocking_thread(move || {
            decode_batch_block_entries(network, heights, batch_response)
        })
        .await?
    }

    /// Fetches the upstream node's current mempool transaction identifiers.
    ///
    /// Uses `getrawmempool` with `verbose=false`, which returns the bare
    /// txid list. Zinder's polling backend diffs successive snapshots to
    /// derive mempool change events; a verbose response would trigger
    /// expensive descendant-graph computation on the node and is not
    /// needed by the indexer.
    pub async fn fetch_raw_mempool_transaction_ids(
        &self,
    ) -> Result<Vec<TransactionId>, SourceError> {
        self.call_decoding_async(
            JsonRpcMethod::GetRawMempool,
            ArrayParams::new(),
            map_node_unavailable,
            |raw_result: Box<RawValue>| {
                decode_json_on_blocking_if_large(raw_result, decode_raw_mempool_transaction_ids)
            },
        )
        .await
    }

    /// Looks up the upstream node's view of a transaction by identifier.
    ///
    /// Returns:
    ///
    /// - [`UpstreamTransactionLookup::Mined`] when the node reports the
    ///   transaction is in a block on its best chain.
    /// - [`UpstreamTransactionLookup::InMempool`] when the node still has
    ///   the transaction in its mempool but no confirming block.
    /// - [`UpstreamTransactionLookup::NotFound`] when Zebra returns the
    ///   `-5` (`InvalidAddressOrKey`) error for the txid.
    ///
    /// The polling [`crate::JsonRpcMempoolSource`] uses this to classify a
    /// disappeared txid into a [`crate::MempoolSourceEvent::Mined`] or
    /// [`crate::MempoolSourceEvent::Invalidated`].
    pub async fn fetch_upstream_transaction_lookup(
        &self,
        transaction_id: TransactionId,
    ) -> Result<UpstreamTransactionLookup, SourceError> {
        let Some(raw) = self
            .verbose_transaction::<Box<RawValue>>(transaction_id)
            .await?
        else {
            return Ok(UpstreamTransactionLookup::NotFound);
        };
        decode_json_on_blocking_if_large(raw, decode_upstream_transaction_lookup).await
    }

    /// Fetches a best-chain transaction's block and serialized bytes together
    /// with one verbose `getrawtransaction`. Returns `None` if the node no
    /// longer reports the transaction as mined on its best chain.
    ///
    /// # Errors
    ///
    /// Returns a source error if the node is unavailable or its reply has
    /// invalid bytes, an invalid mined location, or a different transaction ID.
    pub async fn fetch_mined_transaction_bytes(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<(BlockId, Vec<u8>)>, SourceError> {
        let Some(raw) = self
            .verbose_transaction::<Box<RawValue>>(transaction_id)
            .await?
        else {
            return Ok(None);
        };
        decode_json_on_blocking_if_large(raw, move |raw| {
            decode_mined_transaction_bytes(raw, transaction_id)
        })
        .await
    }

    /// Fetches up to [`MAX_MINED_TRANSACTION_BATCH_SIZE`] mined transactions
    /// per JSON-RPC array request using verbose `getrawtransaction`, preserving
    /// exact input order.
    ///
    /// Oversized batch responses split recursively down to single requests.
    /// Nodes that answer with a non-array reply fall back to sequential
    /// [`Self::fetch_mined_transaction_bytes`] calls for that chunk.
    ///
    /// Each returned element is independent: `Ok(None)` means the node proved
    /// the transaction absent (`-5`) or unmined (`height` missing or `-1`),
    /// while `Err(_)` reports a per-entry protocol or node error.
    ///
    /// # Errors
    ///
    /// Returns a batch-level [`SourceError`] if admission, transport, or
    /// request encoding fails. When the input has one transaction or a batch
    /// splits down to a singleton, that call's outcome (including an
    /// oversized-response error) is returned as a per-entry `Err` inside `Ok`.
    pub async fn fetch_mined_transaction_bytes_batch(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<MinedTransactionEntry>, SourceError> {
        if transaction_ids.is_empty() {
            return Ok(Vec::new());
        }
        if transaction_ids.len() == 1 {
            return Ok(vec![
                self.fetch_mined_transaction_bytes(transaction_ids[0]).await,
            ]);
        }

        let mut results = Vec::with_capacity(transaction_ids.len());
        let mut pending = transaction_ids
            .chunks(MAX_MINED_TRANSACTION_BATCH_SIZE)
            .rev()
            .collect::<Vec<_>>();
        while let Some(chunk) = pending.pop() {
            if chunk.len() == 1 {
                results.push(self.fetch_mined_transaction_bytes(chunk[0]).await);
                continue;
            }
            match self.fetch_mined_transaction_bytes_batch_inner(chunk).await {
                Ok(mut chunk_results) => results.append(&mut chunk_results),
                Err(error) if source_response_too_large(&error) => {
                    let mid = chunk.len() / 2;
                    let (left, right) = chunk.split_at(mid);
                    pending.push(right);
                    pending.push(left);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(results)
    }

    async fn fetch_mined_transaction_bytes_batch_inner(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<MinedTransactionEntry>, SourceError> {
        let mut batch = BatchRequestBuilder::new();
        for &transaction_id in transaction_ids {
            let params =
                hex_and_verbosity_params(display_order_transaction_id_hex(transaction_id), 1)?;
            batch
                .insert(JsonRpcMethod::GetRawTransaction.as_str(), params)
                .map_err(|source| SourceError::SourcePayloadEncodingFailed { source })?;
        }

        let method = JsonRpcMethod::GetRawTransaction;
        let slot = self.admit(NodeCallLane::Shared, method.as_str()).await?;
        let started_at = Instant::now();
        let batch_result = self
            .request_client()?
            .batch_request::<Box<RawValue>>(batch)
            .await;
        drop(slot);
        record_json_rpc_client_result(method, started_at, &batch_result);
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &batch_result,
            method,
            self.max_response_bytes,
        ));

        let batch_response = match batch_result {
            Ok(response) => response,
            Err(error) if batch_reply_is_non_array(&error) => {
                let mut results = Vec::with_capacity(transaction_ids.len());
                for &transaction_id in transaction_ids {
                    results.push(self.fetch_mined_transaction_bytes(transaction_id).await);
                }
                return Ok(results);
            }
            Err(error) => return Err(map_transport_error(&error, method, self.max_response_bytes)),
        };

        let entries: Vec<Result<Box<RawValue>, ErrorObjectOwned>> = batch_response
            .into_iter()
            .map(|entry| entry.map_err(ErrorObject::into_owned))
            .collect();
        if entries.len() != transaction_ids.len() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "batched getrawtransaction returned a different number of responses than requests",
            });
        }

        let total_raw_bytes = entries.iter().fold(0_usize, |sum, entry| {
            entry
                .as_ref()
                .map_or(sum, |raw| sum.saturating_add(raw.get().len()))
        });
        let ids = transaction_ids.to_vec();
        if total_raw_bytes < BLOCKING_JSON_DECODE_THRESHOLD_BYTES {
            Ok(decode_batch_mined_transaction_entries(&ids, entries))
        } else {
            run_abandonable_on_blocking_thread(move || {
                decode_batch_mined_transaction_entries(&ids, entries)
            })
            .await
        }
    }

    /// Fetches exact serialized bytes for `transaction_ids` from the single
    /// verified block identified by `block_id` using `getblock <hash> 0`.
    ///
    /// Verifies that the decoded header hash equals `block_id.hash` and that
    /// the block's transaction merkle root matches its transactions before
    /// extracting bytes in exact input order. Missing requested txids return
    /// `None` at their slot.
    ///
    /// Returns `Ok(None)` when the node reports the block is no longer on its
    /// best chain.
    ///
    /// # Errors
    ///
    /// Returns a source error if the node is unavailable, refuses the block
    /// body, exceeds the response limit, or returns a block whose header hash
    /// or merkle root fails verification.
    pub async fn fetch_block_transactions(
        &self,
        block_id: BlockId,
        transaction_ids: &[TransactionId],
    ) -> Result<Option<Vec<Option<Vec<u8>>>>, SourceError> {
        if transaction_ids.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let method = JsonRpcMethod::GetBlock;
        let params = hex_and_verbosity_params(encode_rpc_block_hash(block_id.hash), 0)?;
        let slot = self.admit(NodeCallLane::Shared, method.as_str()).await?;
        let started_at = Instant::now();
        let response = self
            .request_client()?
            .request::<String, _>(method.as_str(), params)
            .await;
        drop(slot);
        record_json_rpc_client_result(method, started_at, &response);
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &response,
            method,
            self.max_response_bytes,
        ));

        let raw_block_hex = match response {
            Ok(hex) => hex,
            Err(ClientError::Call(error)) => {
                if error.message().contains(BLOCK_OUTSIDE_BEST_CHAIN_REFUSAL) {
                    return Ok(None);
                }
                return Err(block_read_error(block_id.height, error.message()));
            }
            Err(error) => return Err(map_transport_error(&error, method, self.max_response_bytes)),
        };

        let ids = transaction_ids.to_vec();
        if raw_block_hex.len() < BLOCKING_JSON_DECODE_THRESHOLD_BYTES {
            extract_block_transactions(block_id, &raw_block_hex, &ids).map(Some)
        } else {
            run_abandonable_on_blocking_thread(move || {
                extract_block_transactions(block_id, &raw_block_hex, &ids)
            })
            .await?
            .map(Some)
        }
    }

    async fn verbose_transaction<Reply: for<'de> Deserialize<'de>>(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<Reply>, SourceError> {
        let params = positional_params([
            Value::from(display_order_transaction_id_hex(transaction_id)),
            Value::from(1),
        ])?;

        let method = JsonRpcMethod::GetRawTransaction;
        let method_name = method.as_str();
        let slot = self.admit(NodeCallLane::Shared, method_name).await?;
        let started_at = Instant::now();
        let response = self
            .request_client()?
            .request::<Reply, _>(method_name, params)
            .await;
        drop(slot);
        record_json_rpc_client_result(method, started_at, &response);
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &response,
            method,
            self.max_response_bytes,
        ));

        match response {
            Ok(verbose_response) => Ok(Some(verbose_response)),
            Err(ClientError::Call(error)) => {
                let call_error = JsonRpcCallError::from(error);
                if call_error.is_not_found() {
                    Ok(None)
                } else {
                    Err(SourceError::NodeUnavailable {
                        reason: call_error.into_reason(),
                    })
                }
            }
            Err(error) => Err(map_transport_error(&error, method, self.max_response_bytes)),
        }
    }

    /// Fetches raw serialized transaction bytes by identifier.
    ///
    /// Returns `Ok(None)` when the upstream node reports the transaction
    /// is not present in either the mempool or the main chain (Zebra error
    /// code -5). This is not an error: a hydration race can remove a
    /// transaction between an `Added` observation and the follow-up
    /// fetch. Callers increment `zinder_mempool_hydration_failures_total`
    /// with reason `not_found` when they observe `None`.
    pub async fn fetch_raw_transaction_bytes(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<RawTransactionBytes>, SourceError> {
        let params = positional_params([
            Value::from(display_order_transaction_id_hex(transaction_id)),
            Value::from(0),
        ])?;

        let method = JsonRpcMethod::GetRawTransaction;
        let method_name = method.as_str();
        let slot = self.admit(NodeCallLane::Shared, method_name).await?;
        let started_at = Instant::now();
        let response = self
            .request_client()?
            .request::<String, _>(method_name, params)
            .await;
        drop(slot);
        record_json_rpc_client_result(method, started_at, &response);
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &response,
            method,
            self.max_response_bytes,
        ));

        match response {
            Ok(raw_transaction_hex) => {
                let raw_bytes = if raw_transaction_hex.len() < BLOCKING_JSON_DECODE_THRESHOLD_BYTES
                {
                    decode_raw_transaction_hex(&raw_transaction_hex)?
                } else {
                    run_abandonable_on_blocking_thread(move || {
                        decode_raw_transaction_hex(&raw_transaction_hex)
                    })
                    .await??
                };
                Ok(Some(RawTransactionBytes::new(raw_bytes)))
            }
            Err(ClientError::Call(error)) => {
                let call_error = JsonRpcCallError::from(error);
                if call_error.is_not_found() {
                    Ok(None)
                } else {
                    Err(SourceError::MempoolHydrationFailed {
                        transaction_id,
                        reason: call_error.into_reason(),
                    })
                }
            }
            Err(error) => Err(map_transport_error(&error, method, self.max_response_bytes)),
        }
    }

    /// Fetches the confirmed transparent balance of `lookup` from the node's
    /// address index, using `getaddressbalance`.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::TransparentAddressIndexesUnavailable`] when the
    /// node does not maintain its transparent address indexes,
    /// [`SourceError::TransparentAddressUnreadableByNode`] when the node
    /// cannot parse one of `lookup`'s addresses,
    /// [`SourceError::TransparentAddressLookupNetworkMismatch`] when `lookup`
    /// targets another network, [`SourceError::NodeResponseTooLarge`] when
    /// the answer exceeds the node's own response limit,
    /// [`SourceError::BlockCommittedDuringRead`] when the node committed a
    /// block while it read its index, [`SourceError::SourceProtocolMismatch`]
    /// when the answer has another shape, and [`SourceError::NodeUnavailable`]
    /// when the node cannot be reached.
    pub async fn fetch_transparent_address_balance(
        &self,
        lookup: &TransparentAddressLookup,
    ) -> Result<SourceTransparentAddressBalance, SourceError> {
        self.check_transparent_address_lookup(lookup)?;
        let method = JsonRpcMethod::GetAddressBalance;
        let JsonObject(balance): JsonObject<ZebraAddressBalance> = self
            .call_with_result_shape(
                method,
                positional_params([
                    json!({ "addresses": lookup.rpc_addresses().collect::<Vec<_>>() }),
                ])?,
                |error| transparent_address_call_error(method.as_str(), error),
                "getaddressbalance returned a result without a numeric balance and received",
            )
            .await?;
        Ok(balance.into())
    }

    /// Asks the node whether its address index answers post-quantum lookup
    /// strings, with a `getaddressbalance` for a key no wallet holds.
    ///
    /// Every answer, a refusal included, counts as `ok` in the request
    /// metrics, so a node without support raises no node-error alert. The
    /// returned [`PostQuantumSupportAnswer`] carries the refusal instead.
    ///
    /// # Errors
    ///
    /// Returns the [`SourceError`] of a request the node did not answer, such
    /// as [`SourceError::NodeUnavailable`] or
    /// [`SourceError::NodeRateLimited`]. It says nothing about the node's
    /// support.
    pub async fn probe_post_quantum_address_support(
        &self,
    ) -> Result<PostQuantumSupportAnswer, SourceError> {
        let method = JsonRpcMethod::GetAddressBalance;
        let address = encode_post_quantum_lookup(
            self.network,
            SUPPORT_PROBE_SCHEME,
            &SUPPORT_PROBE_COMMITMENT,
        );
        // A probe the node never answers runs for a whole request timeout, so
        // it holds neither a wallet call's slot nor the readiness probe's.
        let _slot = self
            .admit(NodeCallLane::SupportProbe, method.as_str())
            .await?;
        self.call_decoding_admitted(
            method,
            positional_params([json!({ "addresses": [address] })])?,
            |error| {
                Ok(PostQuantumSupportAnswer::Refused {
                    code: error.code,
                    reason: error.into_reason(),
                })
            },
            |raw_result: Box<RawValue>| {
                let balance =
                    serde_json::from_str::<JsonObject<ZebraAddressBalance>>(raw_result.get());
                Ok(if balance.is_ok() {
                    PostQuantumSupportAnswer::Balance
                } else {
                    PostQuantumSupportAnswer::UnexpectedReply
                })
            },
        )
        .await
    }

    /// Fetches the ids of the transactions that pay or spend `lookup`'s
    /// addresses in blocks `start_height..=end_height`, in chain order, using
    /// `getaddresstxids`.
    ///
    /// The node clamps both heights to the tip it sees when it answers, so a
    /// range that starts above that tip returns the tip block's
    /// transactions. The source reads the tip before the request, sends an
    /// end height no higher than it, and returns nothing for a range above
    /// it. It reads the tip again after the request and keeps the answer only
    /// when both reads name the same block. Otherwise the tip may have fallen
    /// below the range while the node answered, so the source repeats the
    /// request against the new tip, up to three attempts in all. It treats a
    /// refusal of the answer's size the same way, because that refusal may
    /// be for the new tip's range rather than the requested one. Neither
    /// node indexes the genesis block, and both read an end height of zero
    /// as the tip, so an empty range or one ending at genesis is answered
    /// without a node request.
    ///
    /// Neither node reports the chain a `getaddresstxids` answer describes.
    /// The node's wallet tips before and after the request must agree and
    /// hold `chain_block`. A tip above that block requires a separate ancestor
    /// check. A tip below that block cannot establish a valid range.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::TransparentAddressRowLimitExceeded`] when the
    /// range holds more than [`TransparentAddressRowLimit::MAX`]
    /// transactions, [`SourceError::ChainTipChangedDuringFetch`] when the tip
    /// changed during every attempt, a tip read lies below `chain_block`, or a
    /// read around a request names another block than `chain_block`, and the
    /// errors of
    /// [`Self::fetch_transparent_address_balance`].
    pub async fn fetch_transparent_address_transaction_ids(
        &self,
        lookup: &TransparentAddressLookup,
        start_height: BlockHeight,
        end_height: BlockHeight,
        chain_block: BlockId,
    ) -> Result<Vec<TransactionId>, SourceError> {
        self.check_transparent_address_lookup(lookup)?;
        if start_height > end_height || end_height == BlockHeight::new(0) {
            return Ok(Vec::new());
        }
        let operation = JsonRpcMethod::GetAddressTxids.as_str();
        let mut tip = self.read_wallet_tip_id(NodeCallLane::Shared).await?;
        self.require_chain_block(tip, chain_block, operation)
            .await?;
        for _ in 0..TRANSPARENT_ADDRESS_TIP_ATTEMPTS {
            let indexed_end_height = end_height.min(tip.height);
            if start_height > indexed_end_height || indexed_end_height == BlockHeight::new(0) {
                return Ok(Vec::new());
            }
            let txid_hex_list = match self
                .request_address_transaction_ids(lookup, start_height, indexed_end_height)
                .await
            {
                Ok(txid_hex_list) => Ok(txid_hex_list),
                Err(error) if is_answer_size_refusal(&error) => Err(error),
                Err(error) => return Err(error),
            };
            let tip_after_request = self.read_wallet_tip_id(NodeCallLane::Shared).await?;
            if tip_after_request == tip {
                return txid_hex_list?
                    .iter()
                    .map(|txid_hex| decode_display_transaction_id(txid_hex))
                    .collect();
            }
            self.require_chain_block(tip_after_request, chain_block, operation)
                .await?;
            tip = tip_after_request;
        }
        Err(SourceError::ChainTipChangedDuringFetch {
            operation,
            attempts: TRANSPARENT_ADDRESS_TIP_ATTEMPTS,
        })
    }

    async fn require_chain_block(
        &self,
        tip: BlockId,
        block: BlockId,
        operation: &'static str,
    ) -> Result<(), SourceError> {
        if tip == block
            || (tip.height > block.height
                && self.fetch_block_hash(block.height).await? == block.hash)
        {
            Ok(())
        } else {
            Err(SourceError::ChainTipChangedDuringFetch {
                operation,
                attempts: 1,
            })
        }
    }

    async fn request_address_transaction_ids(
        &self,
        lookup: &TransparentAddressLookup,
        start_height: BlockHeight,
        end_height: BlockHeight,
    ) -> Result<Vec<String>, SourceError> {
        let method = JsonRpcMethod::GetAddressTxids;
        let operation = method.as_str();
        let txid_hex_list: Vec<String> = self
            .call_with_result_shape(
                method,
                positional_params([json!({
                    "addresses": lookup.rpc_addresses().collect::<Vec<_>>(),
                    "start": start_height.value(),
                    "end": end_height.value(),
                })])?,
                |error| transparent_address_call_error(operation, error),
                "getaddresstxids returned a result that is not a list of transaction ids",
            )
            .await?;
        if txid_hex_list.len() > TransparentAddressRowLimit::MAX.row_count() {
            return Err(SourceError::TransparentAddressRowLimitExceeded {
                operation,
                max_rows: TransparentAddressRowLimit::MAX.get(),
            });
        }
        Ok(txid_hex_list)
    }

    /// Fetches every unspent output of `lookup`'s addresses mined at or above
    /// `start_height`, in chain order, using `getaddressutxos`.
    ///
    /// The answer is complete or an error. A lookup that matches more than
    /// [`TransparentAddressRowLimit::MAX`] outputs is refused on both nodes,
    /// never truncated. Zakura ignores `startHeight` and returns every
    /// unspent output of the addresses, so the whole answer counts toward
    /// `node.max_response_bytes` and the node's own response limit. The page
    /// names the best-chain tip the node reports answering at, which both
    /// nodes return for `chainInfo`.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::TransparentAddressRowLimitExceeded`] when more
    /// than [`TransparentAddressRowLimit::MAX`] outputs match,
    /// [`SourceError::SourceResponseTooLarge`] when the answer exceeds
    /// `node.max_response_bytes`, [`SourceError::SourceProtocolMismatch`]
    /// when any returned row names an address outside `lookup`, has a script
    /// that does not pay its address, is out of chain order, repeats an
    /// outpoint, or lies above the reported tip, and the errors of
    /// [`Self::fetch_transparent_address_balance`].
    pub async fn fetch_transparent_address_utxos(
        &self,
        lookup: &TransparentAddressLookup,
        start_height: BlockHeight,
    ) -> Result<SourceTransparentUtxoPage, SourceError> {
        self.fetch_bounded_address_utxos(lookup, start_height, UtxoRowBound::Complete)
            .await
    }

    /// Fetches the first `max_rows` unspent outputs of `lookup`'s addresses
    /// mined at or above `start_height`, in chain order, using
    /// `getaddressutxos`.
    ///
    /// The answer is a bounded prefix. When it holds `max_rows` outputs, more
    /// may follow, and no later lookup resumes losslessly after it: the node
    /// pages only by height, and one block can hold more matching outputs
    /// than one prefix. Use [`Self::fetch_transparent_address_utxos`] for the
    /// complete set. Zebra stops its index scan at `maxEntries`. Zakura
    /// ignores `startHeight` and `maxEntries` and returns every unspent
    /// output, which the source bounds itself, so the whole answer still
    /// counts toward `node.max_response_bytes`.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::fetch_transparent_address_utxos`],
    /// except [`SourceError::TransparentAddressRowLimitExceeded`].
    pub async fn fetch_transparent_address_utxo_prefix(
        &self,
        lookup: &TransparentAddressLookup,
        start_height: BlockHeight,
        max_rows: TransparentAddressRowLimit,
    ) -> Result<Vec<SourceTransparentUnspentOutput>, SourceError> {
        let mut page = self
            .fetch_transparent_address_utxo_page(lookup, start_height, max_rows)
            .await?;
        page.outputs.truncate(max_rows.row_count());
        page.outputs.shrink_to_fit();
        Ok(page.outputs)
    }

    /// Requests `requested_rows` outputs in chain order and keeps any additional matching rows
    /// the node supplies, up to [`TransparentAddressRowLimit::MAX`]. The page
    /// reports whether it contains the complete set.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::fetch_transparent_address_utxo_prefix`].
    pub async fn fetch_transparent_address_utxo_page(
        &self,
        lookup: &TransparentAddressLookup,
        start_height: BlockHeight,
        requested_rows: TransparentAddressRowLimit,
    ) -> Result<SourceTransparentUtxoPage, SourceError> {
        self.fetch_bounded_address_utxos(lookup, start_height, UtxoRowBound::Prefix(requested_rows))
            .await
    }

    async fn fetch_bounded_address_utxos(
        &self,
        lookup: &TransparentAddressLookup,
        start_height: BlockHeight,
        bound: UtxoRowBound,
    ) -> Result<SourceTransparentUtxoPage, SourceError> {
        self.check_transparent_address_lookup(lookup)?;
        let method = JsonRpcMethod::GetAddressUtxos;
        self.call_decoding_async(
            method,
            positional_params([json!({
                "addresses": lookup.rpc_addresses().collect::<Vec<_>>(),
                "startHeight": start_height.value(),
                "maxEntries": bound.rpc_max_entries(),
                "chainInfo": true,
            })])?,
            |error| transparent_address_call_error(method.as_str(), error),
            |raw_result: Box<RawValue>| async move {
                if raw_result.get().len() < BLOCKING_JSON_DECODE_THRESHOLD_BYTES {
                    return decode_address_utxos_at_tip(&raw_result, lookup, start_height, bound);
                }
                let lookup = lookup.clone();
                tracing::trace!(
                    target: "zinder::source",
                    raw_bytes = raw_result.get().len(),
                    "queued getaddressutxos reply decode on a blocking thread"
                );
                run_abandonable_on_blocking_thread(move || {
                    decode_address_utxos_at_tip(&raw_result, &lookup, start_height, bound)
                })
                .await?
            },
        )
        .await
    }

    fn check_transparent_address_lookup(
        &self,
        lookup: &TransparentAddressLookup,
    ) -> Result<(), SourceError> {
        if lookup.network() == self.network {
            Ok(())
        } else {
            Err(SourceError::TransparentAddressLookupNetworkMismatch {
                lookup_network: lookup.network(),
                source_network: self.network,
            })
        }
    }

    async fn fetch_bounded_subtree_roots(
        &self,
        protocol: ShieldedProtocol,
        start_index: SubtreeRootIndex,
        max_entries: NonZeroU32,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        let subtree_response: ZebraSubtreeRootsByIndex = self
            .call_with_result_shape(
                JsonRpcMethod::ZGetSubtreesByIndex,
                positional_params([
                    Value::from(protocol.rpc_pool_name()),
                    Value::from(start_index.value()),
                    Value::from(max_entries.get()),
                ])?,
                |error| subtree_roots_call_error(protocol, start_index, error),
                "z_getsubtreesbyindex returned an invalid subtree-root object",
            )
            .await?;

        if subtree_response.pool != protocol.rpc_pool_name() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "subtree roots pool does not match requested protocol",
            });
        }
        if subtree_response.start_index != start_index.value() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "subtree roots start index does not match requested index",
            });
        }
        let response_entry_count =
            u32::try_from(subtree_response.subtrees.len()).map_err(|_| {
                SourceError::SourceProtocolMismatch {
                    reason: "subtree roots response has too many entries",
                }
            })?;
        if response_entry_count > max_entries.get() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "subtree roots response exceeds the requested bound",
            });
        }

        let mut subtree_roots = Vec::with_capacity(subtree_response.subtrees.len());
        let mut previous_completing_block_height = None;
        for (offset, subtree) in subtree_response.subtrees.into_iter().enumerate() {
            let offset =
                u32::try_from(offset).map_err(|_| SourceError::SourceProtocolMismatch {
                    reason: "subtree roots response has too many entries",
                })?;
            let subtree_index = start_index
                .value()
                .checked_add(offset)
                .map(SubtreeRootIndex::new)
                .ok_or(SourceError::SourceProtocolMismatch {
                    reason: "subtree roots response exceeds the SubtreeRootIndex range",
                })?;
            let completing_block_height = BlockHeight::new(subtree.end_height);
            if previous_completing_block_height
                .is_some_and(|previous_height| completing_block_height < previous_height)
            {
                return Err(SourceError::SourceProtocolMismatch {
                    reason: "subtree root completion heights are not ascending",
                });
            }
            previous_completing_block_height = Some(completing_block_height);
            subtree_roots.push(SourceSubtreeRoot::new(
                subtree_index,
                decode_subtree_root_hash(&subtree.root)?,
                completing_block_height,
            ));
        }

        Ok(SourceSubtreeRoots::new(
            protocol,
            start_index,
            subtree_roots,
        ))
    }
}

#[async_trait]
impl NodeSource for ZebraJsonRpcSource {
    fn capabilities(&self) -> NodeCapabilities {
        *self.cached_capabilities.lock()
    }

    /// Probes the node's `rpc.discover` (`OpenRPC`) endpoint and updates
    /// the cached capability set returned by
    /// [`NodeSource::capabilities`].
    ///
    /// On probe success, the cache reflects the methods the node
    /// advertises plus [`NodeCapability::JsonRpc`] and
    /// [`NodeCapability::OpenRpcDiscovery`].
    ///
    /// When the node advertises `getblockchaininfo`, the probe also reads its
    /// storage mode through [`NodeSource::fetch_storage_mode`] and grants
    /// [`NodeCapability::HistoricalBlockBodies`] only when the node reports
    /// `pruned: false`. A failed call or a missing field withholds the
    /// capability.
    ///
    /// Missing discovery fails closed because assuming a method set would let
    /// startup accept a node that cannot satisfy the source contract.
    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        let openrpc_response: Value = self
            .call_typed(JsonRpcMethod::RpcDiscover, ArrayParams::new(), |_error| {
                SourceError::NodeCapabilityMissing {
                    capability: NodeCapability::OpenRpcDiscovery,
                }
            })
            .await?;
        let method_names = openrpc_method_names(&openrpc_response);
        let stores_historical_block_bodies = method_names
            .contains(&JsonRpcMethod::GetBlockchainInfo.as_str())
            && self.reports_archive_block_storage().await;
        let json_rpc_capabilities =
            parse_openrpc_capabilities(&method_names, stores_historical_block_bodies);

        let probed_capabilities =
            with_readiness_probe_capability(json_rpc_capabilities, self.ready_endpoint.is_some());
        *self.cached_capabilities.lock() = probed_capabilities;
        Ok(probed_capabilities)
    }

    /// Fetches the node-advertised network upgrade activations.
    ///
    /// The values come from Zebra's `getblockchaininfo.upgrades` field so
    /// custom Testnet and Regtest activation schedules stay node-owned, per
    /// [`../../../docs/architecture/chain-ingestion.md`][cha]. The returned
    /// table carries the same `network` identifier as this source.
    ///
    /// [cha]: ../../../docs/architecture/chain-ingestion.md
    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        let blockchain_info: ZebraGetBlockchainInfoUpgrades = self
            .call_typed(
                JsonRpcMethod::GetBlockchainInfo,
                ArrayParams::new(),
                |error| SourceError::NodeUnavailable {
                    reason: error.into_reason(),
                },
            )
            .await?;

        let activations = blockchain_info
            .upgrades
            .iter()
            .map(|(branch_id_hex, upgrade)| {
                let branch_id_value = u32::from_str_radix(branch_id_hex, 16).map_err(|_| {
                    SourceError::SourceProtocolMismatch {
                        reason: "getblockchaininfo upgrades carried a non-hex branch id key",
                    }
                })?;
                Ok(NetworkUpgradeActivation {
                    branch_id: ConsensusBranchId::new(branch_id_value),
                    activation_height: BlockHeight::new(upgrade.activation_height),
                    name: upgrade.name.clone(),
                })
            })
            .collect::<Result<Vec<_>, SourceError>>()?;

        NetworkUpgradeActivations::new(self.network, activations).map_err(|error| {
            tracing::warn!(
                target: "zinder::source",
                event = "network_upgrade_activations_duplicate_branch_id",
                error = %error,
                "Zebra getblockchaininfo upgrades advertised a duplicate branch id"
            );
            SourceError::SourceProtocolMismatch {
                reason: "getblockchaininfo upgrades advertised duplicate consensus branch ids",
            }
        })
    }

    /// Reads the `pruned` and `pruneheight` fields of `getblockchaininfo`.
    ///
    /// A response without `pruned` reports [`NodeStorageMode::Unreported`];
    /// Zebra 7.1.0 and Zakura 1.8.6 always serialize it. A pruned node's `pruneheight` is
    /// the start of its retained bodies. A `pruneheight` that is missing,
    /// null, not an unsigned 32-bit height, or above the `blocks` tip of the
    /// same response reports [`NodeStorageMode::PrunedHorizonUnverifiable`].
    async fn fetch_storage_mode(&self) -> Result<NodeStorageMode, SourceError> {
        let storage: ZebraGetBlockchainInfoStorage = self
            .call_typed(
                JsonRpcMethod::GetBlockchainInfo,
                ArrayParams::new(),
                map_node_unavailable,
            )
            .await?;
        Ok(storage.storage_mode())
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        if let Some(range) = settled_segment_bounds_without_tip_poll(limits) {
            return fetch_settled_chain_segment_without_tip_poll(self, limits, range).await;
        }
        fetch_chain_segment_observing_tip(self, limits).await
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        let raw_block_hex = self
            .call_typed::<String>(
                JsonRpcMethod::GetBlock,
                positional_params([Value::from(height.value().to_string()), Value::from(0)])?,
                |error| block_read_error(height, &error.message),
            )
            .await?;

        if raw_block_hex.len() < BLOCKING_JSON_DECODE_THRESHOLD_BYTES {
            let raw_block_bytes = decode_raw_block_hex(&raw_block_hex)?;
            return SourceBlock::from_raw_block_bytes(self.network, height, raw_block_bytes);
        }

        let network = self.network;
        run_abandonable_on_blocking_thread(move || {
            let raw_block_bytes = decode_raw_block_hex(&raw_block_hex)?;
            SourceBlock::from_raw_block_bytes(network, height, raw_block_bytes)
        })
        .await?
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        Self::fetch_chain_checkpoint(self, height, network_upgrade_activations).await
    }

    async fn fetch_chain_checkpoint_for_block(
        &self,
        block_id: BlockId,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.fetch_tree_state_checkpoint(
            block_id.height,
            Some(block_id.hash),
            network_upgrade_activations,
        )
        .await
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.call_with_result_shape::<ZebraBestBlockHeightAndHash>(
            JsonRpcMethod::GetBestBlockHeightAndHash,
            ArrayParams::new(),
            map_node_unavailable,
            "getbestblockheightandhash returned an invalid tip object",
        )
        .await
        .map(BlockId::from)
    }

    async fn probe_tip_id(&self) -> Result<BlockId, SourceError> {
        self.read_wallet_tip_id(NodeCallLane::Health).await
    }

    async fn fetch_subtree_roots(
        &self,
        protocol: ShieldedProtocol,
        start_index: SubtreeRootIndex,
        max_entries: NonZeroU32,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.fetch_bounded_subtree_roots(protocol, start_index, max_entries)
            .await
    }

    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        let subtree_roots = self
            .fetch_bounded_subtree_roots(range.protocol, range.start_index, range.max_entries)
            .await?;
        let actual_count = u32::try_from(subtree_roots.subtree_roots.len()).map_err(|_| {
            SourceError::SourceProtocolMismatch {
                reason: "subtree roots response has too many entries",
            }
        })?;
        if actual_count != range.max_entries.get() {
            return Err(SourceError::SubtreeRootsUnavailable {
                protocol: range.protocol,
                start_index: range.start_index,
                reason: format!(
                    "expected {} subtree roots, got {actual_count}",
                    range.max_entries
                ),
            });
        }

        Ok(subtree_roots)
    }

    async fn fetch_chain_value_pools_at_tip(&self) -> Result<ChainValuePools, SourceError> {
        let blockchain_info: ZebraGetBlockchainInfoValuePools = self
            .call_typed(
                JsonRpcMethod::GetBlockchainInfo,
                ArrayParams::new(),
                |error| SourceError::NodeUnavailable {
                    reason: error.into_reason(),
                },
            )
            .await?;
        if blockchain_info.value_pools.is_empty() {
            return Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::ChainValuePools,
            });
        }
        let pools = blockchain_info
            .value_pools
            .into_iter()
            .map(|entry| ChainValuePool::new(entry.id, entry.monitored, entry.chain_value_zat))
            .collect();
        Ok(ChainValuePools::new(
            BlockId::new(
                BlockHeight::new(blockchain_info.blocks),
                decode_rpc_block_hash(&blockchain_info.best_block_hash)?,
            ),
            pools,
        ))
    }

    async fn fetch_block_value_pool_balances(
        &self,
        block_id: BlockId,
    ) -> Result<BlockValuePoolBalances, SourceError> {
        let block_response: ZebraGetBlockValuePools = self
            .call_typed(
                JsonRpcMethod::GetBlockValuePools,
                positional_params([
                    Value::from(encode_rpc_block_hash(block_id.hash)),
                    Value::from(1),
                ])?,
                |error| tree_state_call_error(block_id.height, error),
            )
            .await?;
        let response_hash = block_response
            .hash
            .ok_or(SourceError::SourceProtocolMismatch {
                reason: "verbose getblock response is missing hash",
            })?;
        let response_height = block_response
            .height
            .ok_or(SourceError::SourceProtocolMismatch {
                reason: "verbose getblock response is missing height",
            })?;
        let response_time = block_response
            .time
            .ok_or(SourceError::SourceProtocolMismatch {
                reason: "verbose getblock response is missing time",
            })?;
        let value_pools = block_response
            .value_pools
            .ok_or(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::BlockValuePoolBalances,
            })?;

        if response_height != block_id.height.value() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "verbose getblock height does not match requested block",
            });
        }
        if decode_rpc_block_hash(&response_hash)? != block_id.hash {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "verbose getblock hash does not match requested block",
            });
        }
        if value_pools.is_empty() {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "verbose getblock valuePools is empty",
            });
        }

        let mut pool_ids = HashSet::with_capacity(value_pools.len());
        let mut pools = Vec::with_capacity(value_pools.len());
        for entry in value_pools {
            if entry.id.is_empty() {
                return Err(SourceError::SourceProtocolMismatch {
                    reason: "verbose getblock valuePools contains an empty pool id",
                });
            }
            if !pool_ids.insert(entry.id.clone()) {
                return Err(SourceError::SourceProtocolMismatch {
                    reason: "verbose getblock valuePools contains a duplicate pool id",
                });
            }
            let value_zat = entry
                .chain_value_zat
                .map(u64::try_from)
                .transpose()
                .map_err(|_| SourceError::SourceProtocolMismatch {
                    reason: "verbose getblock valuePools contains a negative balance",
                })?;
            pools.push(ValuePoolBalance::new(entry.id, entry.monitored, value_zat));
        }

        Ok(BlockValuePoolBalances::new(block_id, response_time, pools))
    }

    async fn poll_upstream_health(&self) -> Result<UpstreamHealthSnapshot, SourceError> {
        if let Some((addr, client)) = &self.ready_endpoint {
            match client.probe(addr).await {
                Ok(snapshot) => return Ok(snapshot),
                Err(error) => {
                    tracing::warn!(
                        target: "zinder::source",
                        event = "upstream_health_endpoint_unreachable",
                        addr = %crate::redact_endpoint_url(addr),
                        reason = %error,
                        "ready endpoint probe failed; falling back to verificationprogress"
                    );
                }
            }
        }

        self.poll_upstream_health_from_blockchain_info().await
    }
}

impl ZebraJsonRpcSource {
    /// Observes the tip with retryable wire errors for wallet reads and mempool fences.
    pub(crate) async fn read_wallet_tip_id(
        &self,
        lane: NodeCallLane,
    ) -> Result<BlockId, SourceError> {
        let method = JsonRpcMethod::GetWalletTip;
        let _slot = self.admit(lane, method.as_str()).await?;
        self.call_decoding_admitted::<ZebraBestBlockHeightAndHash, _>(
            method,
            ArrayParams::new(),
            |error| Err(map_node_unavailable(error)),
            Ok,
        )
        .await
        .map(BlockId::from)
    }

    /// Returns whether the node reports `pruned: false`.
    ///
    /// Fails closed: a failed call or a response without `pruned` counts as
    /// pruned. Query and compatibility runtimes share this probe and accept
    /// pruned nodes, so the outcome is logged at debug level only.
    async fn reports_archive_block_storage(&self) -> bool {
        match self.fetch_storage_mode().await {
            Ok(NodeStorageMode::Archive) => true,
            Ok(NodeStorageMode::Pruned { .. } | NodeStorageMode::PrunedHorizonUnverifiable) => {
                false
            }
            Ok(NodeStorageMode::Unreported) => {
                tracing::debug!(
                    target: "zinder::source",
                    event = "node_storage_mode_unreported",
                    "getblockchaininfo did not report the node storage mode"
                );
                false
            }
            Err(error) => {
                tracing::debug!(
                    target: "zinder::source",
                    event = "node_storage_mode_unreported",
                    %error,
                    "getblockchaininfo did not report the node storage mode"
                );
                false
            }
        }
    }

    async fn poll_upstream_health_from_blockchain_info(
        &self,
    ) -> Result<UpstreamHealthSnapshot, SourceError> {
        // The probe has its own slot, so calls saturating the shared budget
        // cannot fail readiness.
        let method = JsonRpcMethod::GetBlockchainInfo;
        let slot = self.admit(NodeCallLane::Health, method.as_str()).await?;
        let snapshot_fields: ZebraGetBlockchainInfoHealth = self
            .call_decoding_admitted(
                method,
                ArrayParams::new(),
                |error| {
                    Err(SourceError::NodeUnavailable {
                        reason: error.into_reason(),
                    })
                },
                Ok,
            )
            .await?;
        drop(slot);

        let (progress_floor, gap_floor) = self.health_floors;

        let progress = snapshot_fields.verification_progress;
        let committed = snapshot_fields.blocks;
        let estimated = snapshot_fields.estimated_height.unwrap_or(committed);
        if self.network == Network::ZcashRegtest {
            // Regtest has no external network tip to synchronize against.
            // Zebra can still report a Mainnet-shaped estimated height here,
            // so applying public-network gap thresholds would permanently
            // reject an otherwise usable operator-controlled chain.
            return Ok(UpstreamHealthSnapshot::ready(
                UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
                Some(committed),
                Some(estimated),
                progress,
            ));
        }
        let gap = estimated.saturating_sub(committed);

        if let Some(progress_value) = progress
            && progress_value < progress_floor
        {
            return Ok(UpstreamHealthSnapshot::not_ready(
                UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
                UPSTREAM_HEALTH_REASON_VERIFICATION_PROGRESS_BELOW_FLOOR,
                Some(committed),
                Some(estimated),
                progress,
            ));
        }
        if gap > gap_floor {
            return Ok(UpstreamHealthSnapshot::not_ready(
                UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
                UPSTREAM_HEALTH_REASON_ESTIMATED_GAP_ABOVE_FLOOR,
                Some(committed),
                Some(estimated),
                progress,
            ));
        }

        Ok(UpstreamHealthSnapshot::ready(
            UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
            Some(committed),
            Some(estimated),
            progress,
        ))
    }
}

impl MempoolSourceFactory for ZebraJsonRpcSource {
    /// Builds the streaming indexer source when this endpoint names an
    /// indexer, and the JSON-RPC polling source otherwise.
    fn mempool_source(
        &self,
        admission_limits: MempoolSourceAdmissionLimits,
    ) -> Arc<dyn MempoolSource> {
        let Some(indexer_target) = self.indexer_target.clone() else {
            return Arc::new(JsonRpcMempoolSource::with_options(
                self.clone(),
                JsonRpcMempoolSourceOptions {
                    admission_limits,
                    ..JsonRpcMempoolSourceOptions::default()
                },
            ));
        };
        Arc::new(ZebraIndexerMempoolSource::with_options(
            indexer_target,
            self.clone(),
            ZebraIndexerMempoolSourceOptions {
                admission_limits,
                ..ZebraIndexerMempoolSourceOptions::default()
            },
        ))
    }
}

#[async_trait]
impl BroadcastNodeProbe for ZebraJsonRpcSource {
    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        NodeSource::probe_capabilities(self).await
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        NodeSource::fetch_network_upgrade_activations(self).await
    }

    async fn holds_block(&self, block: BlockId) -> Result<bool, SourceError> {
        Ok(self.fetch_block_hash(block.height).await? == block.hash)
    }

    async fn fetch_build_identity(&self) -> Result<NodeBuildIdentity, SourceError> {
        #[derive(Deserialize)]
        struct GetInfo {
            build: Option<String>,
            subversion: Option<String>,
        }

        // Leave time for a liveness probe waiting on the same slot.
        let budget = (self.request_timeout / 2).min(Duration::from_secs(1));
        let probe = self.for_readiness_probes();
        let request = probe.call_with_result_shape(
            JsonRpcMethod::GetInfo,
            ArrayParams::new(),
            map_node_unavailable,
            "getinfo returned invalid build metadata",
        );
        let JsonObject(reported): JsonObject<GetInfo> = tokio::time::timeout(budget, request)
            .await
            .map_err(|_| SourceError::NodeUnavailable {
                reason: "getinfo exceeded its metadata probe deadline".to_owned(),
            })??;
        // Zebra and zcashd limit the network user agent to 256 bytes. Bound
        // both optional fields before retaining them for wallet responses.
        let bounded = |field: Option<String>| field.filter(|s| s.len() <= 256).unwrap_or_default();
        Ok(NodeBuildIdentity {
            build: bounded(reported.build),
            subversion: bounded(reported.subversion),
        })
    }

    /// Verification calls through the readiness-probe view, whose calls use
    /// the upstream-health slot instead of the shared call budget.
    fn verification_view(&self) -> Option<Self> {
        Some(self.for_readiness_probes())
    }
}

#[async_trait]
impl TransactionBroadcaster for ZebraJsonRpcSource {
    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, SourceError> {
        let raw_transaction_hex = hex::encode(raw_transaction.as_slice());
        let params = positional_params([Value::from(raw_transaction_hex)])?;

        let method = JsonRpcMethod::SendRawTransaction;
        let method_name = method.as_str();
        let started_at = Instant::now();
        // Waiting for a slot counts against the broadcast deadline, so a
        // saturated budget never stretches one broadcast past its timeout and
        // still fails over to the next endpoint in time.
        let call_timeout = self.broadcast_timeout.unwrap_or(self.request_timeout);
        let slot = self
            .call_budget
            .admit(NodeCallLane::Shared, method_name, call_timeout)
            .await?;
        let client_snapshot = self.request_client()?;
        let broadcast_fut = client_snapshot.request::<String, _>(method_name, params);

        let remaining = call_timeout.saturating_sub(started_at.elapsed());
        let response = match tokio::time::timeout(remaining, broadcast_fut).await {
            Ok(outcome) => outcome,
            Err(_elapsed) => Err(ClientError::Transport(
                std::io::Error::other(format!(
                    "sendrawtransaction timed out after {}ms",
                    call_timeout.as_millis()
                ))
                .into(),
            )),
        };
        drop(slot);
        record_json_rpc_client_result(method, started_at, &response);
        self.client.record_outcome(&jsonrpsee_transport_signal(
            &response,
            method,
            self.max_response_bytes,
        ));

        match response {
            Ok(transaction_id_hex) => {
                Ok(TransactionBroadcastOutcome::Accepted(BroadcastAccepted {
                    transaction_id: decode_display_transaction_id(&transaction_id_hex)?,
                }))
            }
            Err(ClientError::Call(error)) => {
                Ok(classify_broadcast_error(JsonRpcCallError::from(error)))
            }
            Err(error) => Err(map_transport_error(&error, method, self.max_response_bytes)),
        }
    }

    async fn standard_fee(&self) -> Result<StandardFee, SourceError> {
        let JsonObject(reply): JsonObject<ZebraStandardFee> = self
            .call_with_result_shape(
                JsonRpcMethod::GetStandardFee,
                ArrayParams::new(),
                |error| {
                    if error.code == Some(JSON_RPC_METHOD_NOT_FOUND_CODE) {
                        SourceError::NodeCapabilityMissing {
                            capability: NodeCapability::StandardFee,
                        }
                    } else {
                        map_node_unavailable(error)
                    }
                },
                "getstandardfee returned a result that is not a fee and estimator version",
            )
            .await?;
        StandardFee::new(reply.standard_fee, reply.version).ok_or(
            SourceError::SourceProtocolMismatch {
                reason: "getstandardfee reported a zero standard fee",
            },
        )
    }
}

/// Maximum transactions requested per JSON-RPC `getrawtransaction` array batch.
pub const MAX_MINED_TRANSACTION_BATCH_SIZE: usize = 32;

fn batch_reply_is_non_array(error: &ClientError) -> bool {
    !client_error_is_response_too_large(error)
        && matches!(error, ClientError::ParseError(_))
        && error
            .to_string()
            .contains("invalid type: map, expected a sequence")
}

/// Per-entry result returned by [`ZebraJsonRpcSource::fetch_mined_transaction_bytes_batch`].
type MinedTransactionEntry = Result<Option<(BlockId, Vec<u8>)>, SourceError>;

fn decode_batch_mined_transaction_entries(
    transaction_ids: &[TransactionId],
    entries: Vec<Result<Box<RawValue>, ErrorObjectOwned>>,
) -> Vec<MinedTransactionEntry> {
    transaction_ids
        .iter()
        .copied()
        .zip(entries)
        .map(|(transaction_id, entry)| match entry {
            Ok(raw) => decode_mined_transaction_bytes(&raw, transaction_id),
            Err(error) => {
                let call_error = JsonRpcCallError::from(error);
                if call_error.is_not_found() {
                    Ok(None)
                } else {
                    Err(SourceError::NodeUnavailable {
                        reason: call_error.into_reason(),
                    })
                }
            }
        })
        .collect()
}

fn extract_block_transactions(
    block_id: BlockId,
    raw_block_hex: &str,
    transaction_ids: &[TransactionId],
) -> Result<Vec<Option<Vec<u8>>>, SourceError> {
    let raw_block_bytes = decode_raw_block_hex(raw_block_hex)?;
    let header = crate::block_header_from_raw_block_bytes(block_id.height, &raw_block_bytes)?;
    if header.block_id != block_id {
        return Err(SourceError::SourceProtocolMismatch {
            reason: "getblock returned a different block hash than requested",
        });
    }
    let decoded = crate::decode::decode_block(&raw_block_bytes).map_err(|source| {
        SourceError::RawBlockParseFailed {
            reason: source.to_string(),
        }
    })?;
    let transactions = decoded.transactions();
    let mut results = Vec::with_capacity(transaction_ids.len());
    if transactions.len() <= 32 {
        for &requested in transaction_ids {
            let found = transactions
                .iter()
                .find(|tx| tx.transaction_id() == requested)
                .map(|tx| raw_block_bytes[tx.byte_range()].to_vec());
            results.push(found);
        }
    } else {
        let index: HashMap<TransactionId, std::ops::Range<usize>> = transactions
            .iter()
            .map(|tx| (tx.transaction_id(), tx.byte_range()))
            .collect();
        for &requested in transaction_ids {
            results.push(
                index
                    .get(&requested)
                    .map(|range| raw_block_bytes[range.clone()].to_vec()),
            );
        }
    }
    Ok(results)
}

/// Raw JSON or hex result byte threshold at or above which deserialization and
/// hex decoding are offloaded to the blocking pool.
const BLOCKING_JSON_DECODE_THRESHOLD_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
struct UpstreamTransactionLookupReply<'a> {
    #[serde(default)]
    height: Option<serde_json::Number>,
    #[serde(borrow, default)]
    blockhash: Option<Cow<'a, str>>,
}

async fn decode_json_on_blocking_if_large<T: Send + 'static>(
    raw: Box<RawValue>,
    decode: impl FnOnce(&RawValue) -> Result<T, SourceError> + Send + 'static,
) -> Result<T, SourceError> {
    if raw.get().len() < BLOCKING_JSON_DECODE_THRESHOLD_BYTES {
        return decode(&raw);
    }
    run_abandonable_on_blocking_thread(move || decode(&raw)).await?
}

fn decode_raw_mempool_transaction_ids(raw: &RawValue) -> Result<Vec<TransactionId>, SourceError> {
    let txid_hex_list: Vec<Cow<'_, str>> = decode_result_shape(
        raw,
        "getrawmempool returned a result that is not a list of transaction IDs",
    )?;
    let mut transaction_ids = Vec::with_capacity(txid_hex_list.len());
    for txid_hex in txid_hex_list {
        transaction_ids.push(decode_display_transaction_id(&txid_hex)?);
    }
    Ok(transaction_ids)
}

fn decode_upstream_transaction_lookup(
    raw: &RawValue,
) -> Result<UpstreamTransactionLookup, SourceError> {
    let reply: UpstreamTransactionLookupReply<'_> =
        serde_json::from_str(raw.get()).map_err(|_| SourceError::SourceProtocolMismatch {
            reason: "verbose getrawtransaction returned an invalid transaction object",
        })?;
    let Some(height) = reply.height.and_then(|height| height.as_u64()) else {
        return Ok(UpstreamTransactionLookup::InMempool);
    };
    let block = mined_transaction_block(height, reply.blockhash.as_deref())?;
    Ok(UpstreamTransactionLookup::Mined {
        mined_height: block.height,
        block_hash: block.hash,
    })
}

fn decode_mined_transaction_bytes(
    raw: &RawValue,
    transaction_id: TransactionId,
) -> Result<Option<(BlockId, Vec<u8>)>, SourceError> {
    let JsonObject(reply): JsonObject<MinedTransactionReply<'_>> = serde_json::from_str(raw.get())
        .map_err(|_| SourceError::SourceProtocolMismatch {
            reason: "verbose getrawtransaction returned an invalid transaction object",
        })?;
    let height = match reply.height {
        Some(-1) | None => return Ok(None),
        Some(height) => u64::try_from(height).map_err(|_| SourceError::SourceProtocolMismatch {
            reason: "verbose getrawtransaction returned an invalid mined height",
        })?,
    };
    let block = mined_transaction_block(height, reply.blockhash)?;
    if decode_display_transaction_id(reply.txid)? != transaction_id {
        return Err(SourceError::SourceProtocolMismatch {
            reason: "verbose getrawtransaction returned another transaction ID",
        });
    }
    if reply.hex.is_empty() {
        return Err(SourceError::SourceProtocolMismatch {
            reason: "verbose getrawtransaction returned empty transaction bytes",
        });
    }
    let bytes = decode_raw_transaction_hex(reply.hex)?;
    Ok(Some((block, bytes)))
}

fn decode_address_utxos_at_tip(
    raw_result: &RawValue,
    lookup: &TransparentAddressLookup,
    start_height: BlockHeight,
    bound: UtxoRowBound,
) -> Result<SourceTransparentUtxoPage, SourceError> {
    let JsonObject(reply): JsonObject<ZebraAddressUtxosAtTip> = decode_result_shape(
        raw_result,
        "getaddressutxos returned a result without unspent outputs and the tip they describe",
    )?;
    let tip = BlockId::new(
        BlockHeight::new(reply.height),
        decode_rpc_block_hash(&reply.hash)?,
    );
    let rows: Vec<_> = reply.utxos.into_iter().map(|JsonObject(row)| row).collect();
    if rows.iter().any(|row| row.height() > reply.height) {
        return Err(SourceError::SourceProtocolMismatch {
            reason: "getaddressutxos returned an output above the tip it reports",
        });
    }
    let decoded = decode_address_utxos(&rows, lookup, start_height, bound)?;
    Ok(SourceTransparentUtxoPage {
        outputs: decoded.outputs,
        complete: decoded.complete,
        tip,
    })
}

/// Queues synchronous CPU work on the blocking pool so a cancelled caller drops
/// unstarted work and its owned payload immediately.
fn run_abandonable_on_blocking_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> impl Future<Output = Result<T, SourceError>> + Send {
    let running = crate::run_abandonable_on_blocking_thread(work);
    async move {
        running
            .await
            .map_err(|reason| SourceError::NodeUnavailable {
                reason: format!("source decode task did not finish: {reason}"),
            })
    }
}

fn decode_result_shape<Response: for<'de> Deserialize<'de>>(
    raw_result: &RawValue,
    reason: &'static str,
) -> Result<Response, SourceError> {
    serde_json::from_str(raw_result.get())
        .map_err(|_| SourceError::SourceProtocolMismatch { reason })
}

fn map_node_unavailable(error: JsonRpcCallError) -> SourceError {
    SourceError::NodeUnavailable {
        reason: error.into_reason(),
    }
}

/// Zakura's permanent refusal of a per-height tree its fast sync skipped
/// (`zakura_state::HistoricalTreeUnavailable`).
const FAST_SYNCED_TREE_STATE_REFUSAL: &str = "is unavailable: this node was fast-synced";

/// Zakura's permanent refusal of a subtree its fast sync skipped.
///
/// This is `HistoricalSubtreeUnavailableReason::NotStored`. The
/// `Indeterminate` reason is deliberately not matched: it can resolve once
/// sync passes the last checkpoint.
const FAST_SYNCED_SUBTREE_REFUSAL: &str = "continuing synchronization will not restore it";

/// Zebra's and Zakura's refusal of a block that is not on their best chain.
const BLOCK_OUTSIDE_BEST_CHAIN_REFUSAL: &str = "not in the main chain";

/// Zebra's refusal of a known block whose stored transactions are incomplete
/// (`zebra_state::BlockReadError::BlockBodyUnavailable`, Zebra 7.1.0 and later).
const INCOMPLETE_STORED_BLOCK_REFUSAL: &str = "stored transactions are incomplete";

/// Zebra's refusal of a known block whose stored header or transaction
/// locations are inconsistent (`zebra_state::BlockReadError::CorruptBlock`,
/// Zebra 7.1.0 and later).
const CORRUPT_STORED_BLOCK_REFUSAL: &str = "corrupt block metadata at height";

/// Returns whether a node error message refuses to reassemble a stored block.
pub(crate) fn is_unreadable_stored_block_refusal(message: &str) -> bool {
    message.contains(INCOMPLETE_STORED_BLOCK_REFUSAL)
        || message.contains(CORRUPT_STORED_BLOCK_REFUSAL)
}

/// Maps a node refusal of a height-keyed read that needs the block body.
///
/// A refusal to reassemble a stored block is permanent for that node. Any
/// other refusal, including a reworded one, stays a changed upstream view.
fn block_read_error(height: BlockHeight, node_message: &str) -> SourceError {
    let reason = redact_untrusted_text(node_message);
    if is_unreadable_stored_block_refusal(node_message) {
        SourceError::HistoricalBlockBodyUnavailable { height, reason }
    } else {
        SourceError::BlockUnavailable { height, reason }
    }
}

/// Maps a call error from a read that needs per-height commitment trees,
/// keyed by height or by block hash.
///
/// Zebra 7.2.0 and earlier read the block body to answer `z_gettreestate`,
/// so that call can carry their block-read refusals too.
fn tree_state_call_error(height: BlockHeight, error: JsonRpcCallError) -> SourceError {
    if error.message.contains(FAST_SYNCED_TREE_STATE_REFUSAL) {
        SourceError::HistoricalTreeStateUnavailable {
            height,
            reason: error.into_reason(),
        }
    } else {
        block_read_error(height, &error.message)
    }
}

/// Maps a call error from a `z_gettreestate` read keyed by the hash of a block
/// the node served.
///
/// Node warmup is a temporary node outage. A block that left the best
/// chain, a fast-synced node's permanent refusal, and a refusal to
/// reassemble the stored block also have typed reasons. Any other refusal
/// of that hash breaks the node contract.
fn block_tree_state_call_error(block_id: BlockId, error: JsonRpcCallError) -> SourceError {
    if error.code.is_some_and(node_not_ready_code) {
        return map_node_unavailable(error);
    }
    if error.message.contains(BLOCK_OUTSIDE_BEST_CHAIN_REFUSAL)
        || error.message.contains(FAST_SYNCED_TREE_STATE_REFUSAL)
        || is_unreadable_stored_block_refusal(&error.message)
    {
        return tree_state_call_error(block_id.height, error);
    }
    let code = error.code;
    tracing::warn!(
        target: "zinder::source",
        event = "tree_state_block_hash_refused",
        height = block_id.height.value(),
        block_hash = ?block_id.hash,
        code = ?code,
        reason = %error.into_reason(),
        "z_gettreestate refused the hash of a block the node served"
    );
    SourceError::SourceProtocolMismatch {
        reason: "z_gettreestate refused the hash of a block the node served",
    }
}

fn subtree_roots_call_error(
    protocol: ShieldedProtocol,
    start_index: SubtreeRootIndex,
    error: JsonRpcCallError,
) -> SourceError {
    if error.code.is_some_and(node_not_ready_code) {
        map_node_unavailable(error)
    } else if error.message.contains(FAST_SYNCED_SUBTREE_REFUSAL) {
        SourceError::HistoricalSubtreeRootsUnavailable {
            protocol,
            start_index,
            reason: error.into_reason(),
        }
    } else {
        SourceError::SubtreeRootsUnavailable {
            protocol,
            start_index,
            reason: error.into_reason(),
        }
    }
}

/// Zakura's refusal of an address lookup by a node that stopped maintaining
/// its transparent indexes (`zakura_state::TransparentIndexesUnavailable`).
const TRANSPARENT_INDEXES_UNAVAILABLE_REFUSAL: &str =
    "transparent address and spender indexes are unavailable";

/// Phrase in each address-lookup refusal of a node that committed a block
/// while it read its index.
///
/// Zebra's and Zakura's balance refusal is `unable to get balance: state was
/// committing a block` (`read::address` in their state crates). Their
/// transaction-id and unspent-output refusals continue the same phrase.
const BLOCK_COMMITTED_DURING_READ_REFUSAL: &str = "state was committing a block";

/// Witness scheme of the key
/// [`ZebraJsonRpcSource::probe_post_quantum_address_support`] looks up.
const SUPPORT_PROBE_SCHEME: u8 = 1;

/// Commitment of the key
/// [`ZebraJsonRpcSource::probe_post_quantum_address_support`] looks up: the
/// one lightwalletd v0.7.0 probes with, which no script hashes to.
const SUPPORT_PROBE_COMMITMENT: [u8; 32] = [0; 32];

/// JSON-RPC code both nodes answer for a failed state read (`LegacyCode::Misc`).
const JSON_RPC_MISC_ERROR_CODE: i64 = -1;

/// Zebra's refusals of an address lookup that matched more rows than
/// `MAX_ADDRESS_QUERY_RESULTS` (Zebra 7.1.0 and later).
const ADDRESS_ROW_LIMIT_REFUSALS: [&str; 3] = [
    "transactions match; narrow the height range",
    "unspent outputs match; page with startHeight and maxEntries",
    "maxEntries must be at most",
];

/// Maps a call error from `getaddressbalance`, `getaddresstxids`, or
/// `getaddressutxos`.
fn transparent_address_call_error(operation: &'static str, error: JsonRpcCallError) -> SourceError {
    if error
        .message
        .contains(TRANSPARENT_INDEXES_UNAVAILABLE_REFUSAL)
        || error.code == Some(JSON_RPC_METHOD_NOT_FOUND_CODE)
    {
        SourceError::TransparentAddressIndexesUnavailable {
            reason: error.into_reason(),
        }
    } else if ADDRESS_ROW_LIMIT_REFUSALS
        .iter()
        .any(|refusal| error.message.contains(refusal))
    {
        SourceError::TransparentAddressRowLimitExceeded {
            operation,
            max_rows: TransparentAddressRowLimit::MAX.get(),
        }
    } else if error.code == Some(JSON_RPC_OVERSIZED_RESPONSE_CODE) {
        SourceError::NodeResponseTooLarge {
            operation,
            reason: error.into_reason(),
        }
    } else if error.code == Some(i64::from(JSON_RPC_INVALID_ADDRESS_OR_KEY_CODE)) {
        SourceError::TransparentAddressUnreadableByNode {
            reason: error.into_reason(),
        }
    } else if error.code == Some(JSON_RPC_MISC_ERROR_CODE)
        && error.message.contains(BLOCK_COMMITTED_DURING_READ_REFUSAL)
    {
        SourceError::BlockCommittedDuringRead {
            operation,
            reason: error.into_reason(),
        }
    } else {
        map_node_unavailable(error)
    }
}

/// Returns whether `error` refuses an address lookup's answer for its size.
fn is_answer_size_refusal(error: &SourceError) -> bool {
    matches!(
        error,
        SourceError::TransparentAddressRowLimitExceeded { .. }
            | SourceError::NodeResponseTooLarge { .. }
            | SourceError::SourceResponseTooLarge { .. }
    )
}

struct BatchedSourceBlocks {
    blocks: Vec<SourceBlock>,
    stats: SourceChainSegmentStats,
}

#[derive(Debug)]
enum BatchGetblockEntry {
    Hex(String),
    NonString,
}

impl<'de> Deserialize<'de> for BatchGetblockEntry {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(BatchGetblockEntryVisitor)
    }
}

struct BatchGetblockEntryVisitor;

impl<'de> Visitor<'de> for BatchGetblockEntryVisitor {
    type Value = BatchGetblockEntry;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a raw block hex string")
    }

    fn visit_str<E>(self, raw: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(BatchGetblockEntry::Hex(raw.to_owned()))
    }

    fn visit_string<E>(self, raw: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(BatchGetblockEntry::Hex(raw))
    }

    fn visit_bool<E>(self, _raw: bool) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_i64<E>(self, _raw: i64) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_i128<E>(self, _raw: i128) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_u64<E>(self, _raw: u64) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_u128<E>(self, _raw: u128) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_f64<E>(self, _raw: f64) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_bytes<E>(self, _raw: &[u8]) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        BatchGetblockEntry::deserialize(deserializer)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(BatchGetblockEntry::NonString)
    }

    fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(BatchGetblockEntry::NonString)
    }
}

fn decode_raw_block_hex(raw_block_hex: &str) -> Result<Vec<u8>, SourceError> {
    let raw_bytes = raw_block_hex.as_bytes();
    // `const-hex` strips leading `0x`/`0X` before decoding; route prefixed
    // strings and any error path through `hex::decode` for exact error parity.
    if raw_bytes.starts_with(b"0x") || raw_bytes.starts_with(b"0X") {
        return hex::decode(raw_bytes).map_err(|source| SourceError::InvalidRawBlockHex { source });
    }
    const_hex::decode(raw_bytes).or_else(|_| {
        hex::decode(raw_bytes).map_err(|source| SourceError::InvalidRawBlockHex { source })
    })
}

fn decode_raw_transaction_hex(raw_transaction_hex: &str) -> Result<Vec<u8>, SourceError> {
    let raw_bytes = raw_transaction_hex.as_bytes();
    // `const-hex` strips leading `0x`/`0X` before decoding; route prefixed
    // strings and any error path through `hex::decode` for exact error parity.
    if raw_bytes.starts_with(b"0x") || raw_bytes.starts_with(b"0X") {
        return hex::decode(raw_bytes)
            .map_err(|source| SourceError::InvalidRawTransactionHex { source });
    }
    const_hex::decode(raw_bytes).or_else(|_| {
        hex::decode(raw_bytes).map_err(|source| SourceError::InvalidRawTransactionHex { source })
    })
}

fn decode_batch_block_entries(
    network: Network,
    heights: Vec<BlockHeight>,
    batch_response: Vec<Result<BatchGetblockEntry, ErrorObjectOwned>>,
) -> Result<BatchedSourceBlocks, SourceError> {
    let mut blocks = Vec::with_capacity(heights.len());
    let mut response_payload_bytes = 0_u64;
    let mut warmup = None;
    for (height, response) in heights.into_iter().zip(batch_response) {
        let entry = match response {
            Ok(entry) => entry,
            Err(error) if node_not_ready_code(i64::from(error.code())) => {
                // Finish checking successful members before retrying a warmup refusal.
                warmup.get_or_insert_with(|| batch_block_error(height, &error));
                continue;
            }
            Err(error) => return Err(batch_block_error(height, &error)),
        };
        let BatchGetblockEntry::Hex(raw_block_hex) = entry else {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "batched getblock response is not a hex string",
            });
        };
        response_payload_bytes =
            response_payload_bytes.saturating_add(usize_to_u64_saturating(raw_block_hex.len()));
        let decode_started_at = Instant::now();
        let raw_block_bytes = decode_raw_block_hex(&raw_block_hex)?;
        record_block_decode_stage("hex_decode", decode_started_at);
        let header_started_at = Instant::now();
        let source_block = SourceBlock::from_raw_block_bytes(network, height, raw_block_bytes)?;
        record_block_decode_stage("block_header", header_started_at);
        blocks.push(source_block);
    }
    if let Some(error) = warmup {
        for consecutive in
            blocks.chunk_by(|previous, current| previous.height.next() == Some(current.height))
        {
            validate_source_block_links(consecutive)?;
        }
        return Err(error);
    }
    Ok(BatchedSourceBlocks {
        blocks,
        stats: SourceChainSegmentStats::from_response_payload_bytes(response_payload_bytes),
    })
}

#[derive(Clone, Copy)]
struct SettledSegmentRange {
    start_height: BlockHeight,
    expected_parent_id: Option<BlockId>,
    end_height: BlockHeight,
}

fn settled_segment_bounds_without_tip_poll(
    limits: SourceChainSegmentLimits,
) -> Option<SettledSegmentRange> {
    let known_tip = limits.known_tip?;
    let (start_height, expected_parent_id) = match limits.cursor.position() {
        SourceChainCursorPosition::BeforeHeight(height) => (height, None),
        SourceChainCursorPosition::AtBlock(block_id) => (block_id.height.next()?, Some(block_id)),
    };
    let settled_upper_bound =
        known_tip.settled_upper_bound_below_window(start_height, limits.max_connected_blocks)?;
    let end_height = bounded_segment_end_height(
        start_height,
        settled_upper_bound,
        limits.max_connected_blocks,
    );
    Some(SettledSegmentRange {
        start_height,
        expected_parent_id,
        end_height,
    })
}

async fn fetch_settled_chain_segment_without_tip_poll(
    source: &ZebraJsonRpcSource,
    limits: SourceChainSegmentLimits,
    range: SettledSegmentRange,
) -> Result<SourceChainSegment, SourceError> {
    let batched_blocks = match source
        .fetch_blocks_at_batch(range.start_height, range.end_height)
        .await
    {
        Ok(batched_blocks) => batched_blocks,
        Err(error)
            if matches!(
                error,
                SourceError::BlockUnavailable { .. }
                    | SourceError::HistoricalBlockBodyUnavailable { .. }
            ) =>
        {
            let observed_tip_id = source.tip_id().await?;
            if observed_tip_id.height < range.end_height {
                return fetch_chain_segment_from_observed_tip(source, limits, observed_tip_id)
                    .await;
            }
            return Err(error);
        }
        Err(error) => return Err(error),
    };
    if let (Some(expected_parent_id), Some(first_block)) =
        (range.expected_parent_id, batched_blocks.blocks.first())
        && first_block.parent_hash != expected_parent_id.hash
    {
        // Refresh the tip for observation without replacing the reversion.
        let _observed_tip = source.tip_id().await;
        return Ok(SourceChainSegment::new([
            SourceChainUpdate::reverted_block(expected_parent_id),
        ]));
    }
    if let Err(error) = validate_source_block_links(&batched_blocks.blocks) {
        let _observed_tip = source.tip_id().await;
        return Err(error);
    }
    Ok(SourceChainSegment::connected_blocks_with_stats(
        batched_blocks.blocks,
        batched_blocks.stats,
    ))
}

async fn fetch_chain_segment_observing_tip(
    source: &ZebraJsonRpcSource,
    limits: SourceChainSegmentLimits,
) -> Result<SourceChainSegment, SourceError> {
    let observed_tip_id = source.tip_id().await?;
    fetch_chain_segment_from_observed_tip(source, limits, observed_tip_id).await
}

async fn fetch_chain_segment_from_observed_tip(
    source: &ZebraJsonRpcSource,
    limits: SourceChainSegmentLimits,
    observed_tip_id: BlockId,
) -> Result<SourceChainSegment, SourceError> {
    let (start_height, expected_parent_id) = match limits.cursor.position() {
        SourceChainCursorPosition::BeforeHeight(height) => (height, None),
        SourceChainCursorPosition::AtBlock(block_id) => {
            if observed_tip_id.height < block_id.height
                || (observed_tip_id.height == block_id.height
                    && observed_tip_id.hash != block_id.hash)
            {
                return Ok(SourceChainSegment::new([
                    SourceChainUpdate::reverted_block(block_id),
                ]));
            }
            if observed_tip_id.height == block_id.height {
                return Ok(SourceChainSegment::default());
            }
            let Some(next_height) = block_id.height.next() else {
                return Ok(SourceChainSegment::default());
            };
            (next_height, Some(block_id))
        }
    };
    if observed_tip_id.height < start_height {
        return Ok(SourceChainSegment::default());
    }

    let end_height = bounded_segment_end_height(
        start_height,
        observed_tip_id.height,
        limits.max_connected_blocks,
    );
    let batched_blocks = source
        .fetch_blocks_at_batch(start_height, end_height)
        .await?;
    if let (Some(expected_parent_id), Some(first_block)) =
        (expected_parent_id, batched_blocks.blocks.first())
        && first_block.parent_hash != expected_parent_id.hash
    {
        return Ok(SourceChainSegment::new([
            SourceChainUpdate::reverted_block(expected_parent_id),
        ]));
    }
    validate_source_block_links(&batched_blocks.blocks)?;

    Ok(SourceChainSegment::connected_blocks_with_stats(
        batched_blocks.blocks,
        batched_blocks.stats,
    ))
}

fn bounded_segment_end_height(
    start_height: BlockHeight,
    tip_height: BlockHeight,
    max_connected_blocks: NonZeroU32,
) -> BlockHeight {
    let last_requested_height = start_height
        .value()
        .saturating_add(max_connected_blocks.get().saturating_sub(1));
    BlockHeight::new(last_requested_height.min(tip_height.value()))
}

fn block_heights_inclusive(start_height: BlockHeight, end_height: BlockHeight) -> Vec<BlockHeight> {
    if end_height < start_height {
        return Vec::new();
    }
    let capacity = usize::try_from(
        end_height
            .value()
            .saturating_sub(start_height.value())
            .saturating_add(1),
    )
    .unwrap_or(usize::MAX);
    let mut heights = Vec::with_capacity(capacity);
    let mut next_height = Some(start_height);
    while let Some(height) = next_height {
        if height > end_height {
            break;
        }
        heights.push(height);
        next_height = height.next();
    }
    heights
}

fn block_height_span_len(start_height: BlockHeight, end_height: BlockHeight) -> usize {
    if end_height < start_height {
        return 0;
    }
    usize::try_from(
        end_height
            .value()
            .saturating_sub(start_height.value())
            .saturating_add(1),
    )
    .unwrap_or(usize::MAX)
}

type InclusiveHeightRange = (BlockHeight, BlockHeight);

fn split_inclusive_height_range(
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> Option<(InclusiveHeightRange, InclusiveHeightRange)> {
    if start_height >= end_height {
        return None;
    }
    let midpoint = start_height
        .value()
        .saturating_add(end_height.value().saturating_sub(start_height.value()) / 2);
    let left_end = BlockHeight::new(midpoint);
    let right_start = left_end.next()?;
    Some(((start_height, left_end), (right_start, end_height)))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct OffendingRangeSplitRetryAccounting {
    request_count: u64,
    block_count: u64,
}

fn offending_range_split_retry_accounting(
    start_height: BlockHeight,
    end_height: BlockHeight,
) -> OffendingRangeSplitRetryAccounting {
    let block_count = if end_height < start_height {
        0
    } else {
        u64::from(
            end_height
                .value()
                .saturating_sub(start_height.value())
                .saturating_add(1),
        )
    };
    OffendingRangeSplitRetryAccounting {
        request_count: 2,
        block_count,
    }
}

fn batch_block_error(height: BlockHeight, error: &ErrorObject<'_>) -> SourceError {
    if node_not_ready_code(i64::from(error.code())) {
        SourceError::NodeUnavailable {
            reason: redact_untrusted_text(error.message()),
        }
    } else {
        block_read_error(height, &format!("getblock: {}", error.message()))
    }
}

const fn node_not_ready_code(code: i64) -> bool {
    matches!(
        code,
        JSON_RPC_IN_WARMUP_CODE | JSON_RPC_CLIENT_IN_INITIAL_DOWNLOAD_CODE
    )
}

pub(crate) fn validate_source_block_links(blocks: &[SourceBlock]) -> Result<(), SourceError> {
    for pair in blocks.windows(2) {
        let [previous, current] = pair else {
            continue;
        };
        if current.height.value() != previous.height.value().saturating_add(1)
            || current.parent_hash != previous.hash
        {
            return Err(SourceError::BlockReorgDuringFetch {
                height: current.height,
                reason: "batched source blocks are not parent-linked",
            });
        }
    }
    Ok(())
}

fn usize_to_u64_saturating(amount: usize) -> u64 {
    u64::try_from(amount).unwrap_or(u64::MAX)
}

fn record_block_decode_stage(stage: &'static str, started_at: Instant) {
    metrics::histogram!(
        "zinder_node_block_decode_stage_duration_seconds",
        "source" => "zebra_json_rpc",
        "stage" => stage
    )
    .record(started_at.elapsed());
}

fn record_json_rpc_source_outcome<Response>(
    method: JsonRpcMethod,
    started_at: Instant,
    rpc_outcome: &Result<Response, SourceError>,
) {
    let method_name = method.as_str();
    metrics::histogram!(
        "zinder_node_request_duration_seconds",
        "source" => ZEBRA_JSON_RPC_PEER_LABEL,
        "method" => method_name,
        "status" => outcome_status(rpc_outcome),
        "error_class" => source_error_class(rpc_outcome.as_ref().err())
    )
    .record(started_at.elapsed());
    metrics::counter!(
        "zinder_node_request_total",
        "source" => ZEBRA_JSON_RPC_PEER_LABEL,
        "method" => method_name,
        "status" => outcome_status(rpc_outcome),
        "error_class" => source_error_class(rpc_outcome.as_ref().err())
    )
    .increment(1);
    if matches!(rpc_outcome, Err(SourceError::NodeRateLimited { .. })) {
        record_node_rate_limited(method);
    }
}

/// Counts one call the node refused with HTTP 429.
///
/// Each call records its outcome through exactly one of
/// [`record_json_rpc_source_outcome`] and [`record_json_rpc_client_result`],
/// and each of those calls this once, so a refusal is counted once.
fn record_node_rate_limited(method: JsonRpcMethod) {
    metrics::counter!(
        NODE_RATE_LIMITED_COUNTER,
        "source" => ZEBRA_JSON_RPC_PEER_LABEL,
        "method" => method.as_str()
    )
    .increment(1);
}

fn record_json_rpc_client_result<Response>(
    method: JsonRpcMethod,
    started_at: Instant,
    rpc_outcome: &Result<Response, ClientError>,
) {
    let method_name = method.as_str();
    metrics::histogram!(
        "zinder_node_request_duration_seconds",
        "source" => ZEBRA_JSON_RPC_PEER_LABEL,
        "method" => method_name,
        "status" => outcome_status(rpc_outcome),
        "error_class" => client_error_class(rpc_outcome.as_ref().err())
    )
    .record(started_at.elapsed());
    metrics::counter!(
        "zinder_node_request_total",
        "source" => ZEBRA_JSON_RPC_PEER_LABEL,
        "method" => method_name,
        "status" => outcome_status(rpc_outcome),
        "error_class" => client_error_class(rpc_outcome.as_ref().err())
    )
    .increment(1);
    if let Err(error) = rpc_outcome
        && client_error_is_rate_limited(error)
    {
        record_node_rate_limited(method);
    }
}

const fn outcome_status<T, E>(outcome: &Result<T, E>) -> &'static str {
    if outcome.is_ok() { "ok" } else { "error" }
}

fn source_error_class(error: Option<&SourceError>) -> &'static str {
    match error {
        None => "none",
        Some(SourceError::NodeUnavailable { .. }) => "node_unavailable",
        Some(SourceError::NodeRateLimited { .. }) => "node_rate_limited",
        Some(SourceError::SourceResponseTooLarge { .. }) => "source_response_too_large",
        Some(SourceError::NodeResponseTooLarge { .. }) => "node_response_too_large",
        Some(SourceError::BlockUnavailable { .. }) => "block_unavailable",
        Some(SourceError::BlockReorgDuringFetch { .. }) => "block_reorg_during_fetch",
        Some(SourceError::ChainTipChangedDuringFetch { .. }) => "chain_tip_changed_during_fetch",
        Some(SourceError::BlockCommittedDuringRead { .. }) => "block_committed_during_read",
        Some(SourceError::SubtreeRootsUnavailable { .. }) => "subtree_roots_unavailable",
        Some(SourceError::HistoricalTreeStateUnavailable { .. }) => {
            "historical_tree_state_unavailable"
        }
        Some(SourceError::HistoricalBlockBodyUnavailable { .. }) => {
            "historical_block_body_unavailable"
        }
        Some(SourceError::HistoricalSubtreeRootsUnavailable { .. }) => {
            "historical_subtree_roots_unavailable"
        }
        Some(SourceError::TransparentAddressIndexesUnavailable { .. }) => {
            "transparent_address_indexes_unavailable"
        }
        Some(SourceError::TransparentAddressUnreadableByNode { .. }) => {
            "transparent_address_unreadable_by_node"
        }
        Some(SourceError::TransparentAddressRowLimitExceeded { .. }) => {
            "transparent_address_row_limit_exceeded"
        }
        Some(SourceError::TransparentAddressLookupNetworkMismatch { .. }) => {
            "transparent_address_lookup_network_mismatch"
        }
        Some(SourceError::SourceProtocolMismatch { .. }) => "source_protocol_mismatch",
        Some(SourceError::SourcePayloadEncodingFailed { .. }) => "source_payload_encoding_failed",
        Some(SourceError::NodeCapabilityMissing { .. }) => "node_capability_missing",
        Some(SourceError::TransactionBroadcastDisabled) => "transaction_broadcast_disabled",
        Some(SourceError::UnsupportedNodeAuth { .. }) => "unsupported_node_auth",
        Some(SourceError::MempoolStreamUnavailable { .. }) => "mempool_stream_unavailable",
        Some(SourceError::MempoolHydrationFailed { .. }) => "mempool_hydration_failed",
        Some(SourceError::MempoolTransactionCountLimitExceeded { .. }) => {
            "mempool_transaction_count_limit_exceeded"
        }
        Some(SourceError::MempoolRawTransactionBytesLimitExceeded { .. }) => {
            "mempool_raw_transaction_bytes_limit_exceeded"
        }
        Some(SourceError::ChainTipStreamUnavailable { .. }) => "chain_tip_stream_unavailable",
        Some(
            SourceError::InvalidBlockHashHex { .. }
            | SourceError::InvalidRawBlockHex { .. }
            | SourceError::InvalidRawTransactionHex { .. }
            | SourceError::InvalidBlockHashLength { .. }
            | SourceError::InvalidTransactionIdHex { .. }
            | SourceError::InvalidTransactionIdLength { .. }
            | SourceError::InvalidSubtreeRootHex { .. }
            | SourceError::InvalidSubtreeRootLength { .. }
            | SourceError::InvalidFinalNoteCommitmentRootHex { .. }
            | SourceError::InvalidFinalNoteCommitmentRootLength { .. }
            | SourceError::MalformedCommitmentTreeFrontier { .. }
            | SourceError::InvalidCommitmentTreeFrontierHex { .. }
            | SourceError::CommitmentTreeFrontierTooLarge { .. }
            | SourceError::InvalidCommitmentTreeFrontierEncoding { .. }
            | SourceError::CommitmentTreeSizeOutOfRange { .. }
            | SourceError::CommitmentTreeFrontierRootMismatch { .. }
            | SourceError::CommitmentTreeFrontierActivationMismatch { .. }
            | SourceError::RawBlockParseFailed { .. }
            | SourceError::RawTransactionParseFailed { .. }
            | SourceError::TransactionComponentIndexOverflow { .. }
            | SourceError::RawBlockTimeOutOfRange,
        ) => "source_decode_failed",
    }
}

fn client_error_class(error: Option<&ClientError>) -> &'static str {
    match error {
        None => "none",
        Some(ClientError::Call(_)) => "json_rpc_call_error",
        Some(error) if client_error_is_response_too_large(error) => "response_too_large",
        Some(error) if client_error_is_rate_limited(error) => "node_rate_limited",
        Some(_) => "transport_error",
    }
}

/// Builds the probed [`NodeCapabilities`] set from the method names an
/// `OpenRPC` `rpc.discover` response advertises.
///
/// The probe always grants [`NodeCapability::JsonRpc`] and
/// [`NodeCapability::OpenRpcDiscovery`] on success; remaining variants
/// are granted when the corresponding RPC methods appear in the response.
/// [`NodeCapability::HistoricalBlockBodies`] is granted only when the node
/// reported archive storage.
fn parse_openrpc_capabilities(
    method_names: &[&str],
    stores_historical_block_bodies: bool,
) -> NodeCapabilities {
    let mut probed_capabilities = vec![NodeCapability::JsonRpc, NodeCapability::OpenRpcDiscovery];

    if method_names.contains(&JsonRpcMethod::GetBlock.as_str()) {
        probed_capabilities.push(NodeCapability::BestChainBlocks);
        probed_capabilities.push(NodeCapability::BlockValuePoolBalances);
    }
    if method_names.contains(&JsonRpcMethod::GetBlock.as_str()) {
        probed_capabilities.push(NodeCapability::SourceChainSegments);
    }
    if method_names.contains(&JsonRpcMethod::GetBestBlockHeightAndHash.as_str()) {
        probed_capabilities.push(NodeCapability::TipId);
    }
    if method_names.contains(&JsonRpcMethod::ZGetTreestate.as_str()) {
        probed_capabilities.push(NodeCapability::TreeState);
    }
    if method_names.contains(&JsonRpcMethod::ZGetSubtreesByIndex.as_str()) {
        probed_capabilities.push(NodeCapability::SubtreeRoots);
    }
    if method_names.contains(&JsonRpcMethod::SendRawTransaction.as_str()) {
        probed_capabilities.push(NodeCapability::TransactionBroadcast);
    }
    if method_names.contains(&JsonRpcMethod::GetBlockchainInfo.as_str()) {
        probed_capabilities.push(NodeCapability::ChainValuePools);
    }
    if method_names.contains(&JsonRpcMethod::GetStandardFee.as_str()) {
        probed_capabilities.push(NodeCapability::StandardFee);
    }
    if stores_historical_block_bodies {
        probed_capabilities.push(NodeCapability::HistoricalBlockBodies);
    }

    NodeCapabilities::from_trusted(probed_capabilities)
}

fn openrpc_method_names(openrpc_response: &Value) -> Vec<&str> {
    openrpc_response
        .get("methods")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|method| method.get("name").and_then(Value::as_str))
        .collect()
}

/// Builds the `Authorization: Basic ...` header value from node credentials.
/// Re-reads cookie credentials (when applicable) and assembles the
/// `authorization` header used by every JSON-RPC call.
///
/// Called at construction, before requests while a cookie file awaited since
/// construction is unread, and from the [`ResilientClient`] rebuilder
/// closure. Re-reading on rebuild is
/// load-bearing: Zebra rotates the cookie file on restart, so a
/// rebuilder that captured headers once at startup would replay a stale
/// credential and every newly-built client would hit 401 forever. The
/// rebuilder owns a `NodeAuth` clone and re-derives the header each
/// time the wrapper rebuilds.
fn derive_authorization_headers(node_auth: &NodeAuth) -> Result<HeaderMap, SourceError> {
    let authorization = match node_auth {
        NodeAuth::None => None,
        NodeAuth::Basic { username, password } => {
            Some(basic_authorization_header(username, password))
        }
        NodeAuth::Cookie(source) => Some(cookie_authorization_header(source)?),
    };
    let mut headers = HeaderMap::new();
    if let Some(authorization) = authorization {
        let header_value =
            HeaderValue::from_str(&authorization).map_err(|_| SourceError::NodeUnavailable {
                reason: "node authorization header is not a valid HTTP header value".to_owned(),
            })?;
        headers.insert("authorization", header_value);
    }
    Ok(headers)
}

fn basic_authorization_header(username: &str, password: &SecretString) -> String {
    let credentials = format!("{}:{}", username, password.expose_secret());
    basic_authorization_header_from_credentials(&credentials)
}

/// Builds the `Authorization: Basic ...` header value from a cookie source.
fn cookie_authorization_header(source: &CookieSource) -> Result<String, SourceError> {
    let credentials = source
        .read_credentials()
        .map_err(|error| SourceError::NodeUnavailable {
            reason: match error {
                CookieSourceError::Unreadable { .. } => {
                    "node cookie source could not be read".to_owned()
                }
                CookieSourceError::Empty => "node cookie credentials are empty".to_owned(),
            },
        })?;
    Ok(basic_authorization_header_from_credentials(
        credentials.expose_secret(),
    ))
}

/// Builds the `Authorization: Basic ...` header value from raw `username:password` credentials.
fn basic_authorization_header_from_credentials(credentials: &str) -> String {
    format!("Basic {}", BASE64_STANDARD.encode(credentials))
}

/// Builds positional JSON-RPC parameters from an iterator of pre-typed JSON values.
///
/// `ArrayParams::insert` returns an error only on serialization failure. Inputs
/// are already `serde_json::Value`, so the error path is logically unreachable;
/// any unexpected failure is surfaced through `SourcePayloadEncodingFailed`.
fn positional_params(
    param_values: impl IntoIterator<Item = Value>,
) -> Result<ArrayParams, SourceError> {
    let mut params = ArrayParams::new();
    for param_value in param_values {
        params
            .insert(param_value)
            .map_err(|source| SourceError::SourcePayloadEncodingFailed { source })?;
    }
    Ok(params)
}

fn hex_and_verbosity_params(hex: String, verbosity: u8) -> Result<ArrayParams, SourceError> {
    let mut params = ArrayParams::new();
    params
        .insert(hex)
        .map_err(|source| SourceError::SourcePayloadEncodingFailed { source })?;
    params
        .insert(verbosity)
        .map_err(|source| SourceError::SourcePayloadEncodingFailed { source })?;
    Ok(params)
}

fn decode_zebra_commitment_tree_frontiers(
    tree_state: ZebraGetTreestate,
    height: BlockHeight,
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> Result<CommitmentTreeFrontiers, SourceError> {
    let sapling = decode_zebra_commitment_tree_frontier(
        ShieldedProtocol::Sapling,
        tree_state.sapling,
        height,
        network_upgrade_activations,
    )?;
    let orchard = decode_zebra_commitment_tree_frontier(
        ShieldedProtocol::Orchard,
        tree_state.orchard,
        height,
        network_upgrade_activations,
    )?;
    let ironwood = decode_zebra_commitment_tree_frontier(
        ShieldedProtocol::Ironwood,
        tree_state.ironwood,
        height,
        network_upgrade_activations,
    )?;

    CommitmentTreeFrontiers::from_validated_parts(sapling, orchard, ironwood).map_err(
        |CommitmentTreeFrontiersError::PoolMismatch { pool, .. }| {
            SourceError::MalformedCommitmentTreeFrontier {
                protocol: pool,
                reason: "frontier was validated for another pool",
            }
        },
    )
}

fn decode_zebra_commitment_tree_frontier(
    protocol: ShieldedProtocol,
    tree_state: Option<ZebraTreestate>,
    height: BlockHeight,
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> Result<Option<CommitmentTreeFrontier>, SourceError> {
    let commitments = tree_state.and_then(|state| state.commitments);
    let (final_root_hex, final_state_hex) = commitments.map_or((None, None), |commitments| {
        (commitments.final_root, commitments.final_state)
    });
    let is_active = commitment_tree_is_active(network_upgrade_activations, protocol, height);

    let (final_root_hex, final_state_hex) = match (final_root_hex, final_state_hex, is_active) {
        (None, None, false) => return Ok(None),
        (Some(_), Some(_), false) => {
            return Err(SourceError::CommitmentTreeFrontierActivationMismatch {
                protocol,
                height,
                reason: "frontier is present before the pool activation height",
            });
        }
        (None, None, true) => {
            return Err(SourceError::CommitmentTreeFrontierActivationMismatch {
                protocol,
                height,
                reason: "frontier is absent at or after the pool activation height",
            });
        }
        (Some(final_root_hex), Some(final_state_hex), true) => (final_root_hex, final_state_hex),
        _ => {
            return Err(SourceError::MalformedCommitmentTreeFrontier {
                protocol,
                reason: "finalRoot and finalState must both be present or both be absent",
            });
        }
    };

    let final_root = decode_final_note_commitment_root_hex(protocol, &final_root_hex)?;
    let final_state_bytes = hex::decode(final_state_hex)
        .map_err(|source| SourceError::InvalidCommitmentTreeFrontierHex { protocol, source })?;
    CommitmentTreeFrontier::from_canonical_final_state(protocol, final_root, final_state_bytes)
        .map(Some)
        .map_err(|source| map_frontier_validation_error(protocol, source))
}

const fn map_frontier_validation_error(
    protocol: ShieldedProtocol,
    source: CommitmentTreeFrontierValidationError,
) -> SourceError {
    match source {
        CommitmentTreeFrontierValidationError::TooLarge {
            byte_count,
            max_byte_count,
        } => SourceError::CommitmentTreeFrontierTooLarge {
            protocol,
            byte_count,
            max_byte_count,
        },
        CommitmentTreeFrontierValidationError::InvalidEncoding { reason } => {
            SourceError::InvalidCommitmentTreeFrontierEncoding { protocol, reason }
        }
        CommitmentTreeFrontierValidationError::TreeSizeOutOfRange { tree_size } => {
            SourceError::CommitmentTreeSizeOutOfRange {
                protocol,
                tree_size,
            }
        }
        CommitmentTreeFrontierValidationError::RootMismatch => {
            SourceError::CommitmentTreeFrontierRootMismatch { protocol }
        }
    }
}

fn commitment_tree_is_active(
    network_upgrade_activations: &NetworkUpgradeActivations,
    protocol: ShieldedProtocol,
    height: BlockHeight,
) -> bool {
    network_upgrade_activations
        .activation_height_by_name(protocol.activation_upgrade_name())
        .is_some_and(|activation_height| activation_height <= height)
}

fn decode_final_note_commitment_root_hex(
    protocol: ShieldedProtocol,
    root_hex: &str,
) -> Result<FinalNoteCommitmentRoot, SourceError> {
    let root_bytes = hex::decode(root_hex)
        .map_err(|source| SourceError::InvalidFinalNoteCommitmentRootHex { protocol, source })?;
    let byte_count = root_bytes.len();
    let root_bytes = <[u8; 32]>::try_from(root_bytes.as_slice()).map_err(|_| {
        SourceError::InvalidFinalNoteCommitmentRootLength {
            protocol,
            byte_count,
        }
    })?;
    Ok(FinalNoteCommitmentRoot::from_bytes(root_bytes))
}

#[derive(Deserialize)]
struct MinedTransactionReply<'a> {
    txid: &'a str,
    hex: &'a str,
    height: Option<i64>,
    blockhash: Option<&'a str>,
}

fn mined_transaction_block(
    height_value: u64,
    block_hash_hex: Option<&str>,
) -> Result<BlockId, SourceError> {
    let mined_height = BlockHeight::new(u32::try_from(height_value).map_err(|_| {
        SourceError::SourceProtocolMismatch {
            reason: "verbose getrawtransaction height does not fit u32",
        }
    })?);
    let block_hash_hex = block_hash_hex.ok_or(SourceError::SourceProtocolMismatch {
        reason: "verbose getrawtransaction reports a height without a blockhash",
    })?;
    let block_hash = decode_rpc_block_hash(block_hash_hex)?;
    Ok(BlockId::new(mined_height, block_hash))
}

fn decode_display_transaction_id(
    display_transaction_id: &str,
) -> Result<TransactionId, SourceError> {
    zinder_core::wire::decode_rpc_transaction_id_hex(display_transaction_id)
        .map_err(wire_error_to_transaction_id_error)
}

/// Encodes a [`TransactionId`] as a Zebra-display-order hex string for
/// JSON-RPC requests.
///
/// Internal Zinder storage holds canonical (network-order) txid bytes;
/// Zebra's RPC surface accepts and returns display-order (reversed) hex.
fn display_order_transaction_id_hex(transaction_id: TransactionId) -> String {
    zinder_core::wire::encode_rpc_transaction_id_hex(transaction_id)
}

fn decode_subtree_root_hash(root_hash: &str) -> Result<SubtreeRootHash, SourceError> {
    let root_hash_bytes =
        hex::decode(root_hash).map_err(|source| SourceError::InvalidSubtreeRootHex { source })?;
    let byte_count = root_hash_bytes.len();
    let root_hash_bytes = <[u8; 32]>::try_from(root_hash_bytes.as_slice())
        .map_err(|_| SourceError::InvalidSubtreeRootLength { byte_count })?;

    Ok(SubtreeRootHash::from_bytes(root_hash_bytes))
}

fn classify_broadcast_error(error: JsonRpcCallError) -> TransactionBroadcastOutcome {
    let JsonRpcCallError { code, message } = error;

    let Some(numeric_error_code) = code else {
        return TransactionBroadcastOutcome::Unknown(BroadcastUnknown {
            error_code: None,
            message,
        });
    };

    let error_code = Some(numeric_error_code);
    match i32::try_from(numeric_error_code).ok() {
        Some(JSON_RPC_INVALID_ENCODING_CODE) => {
            TransactionBroadcastOutcome::InvalidEncoding(BroadcastInvalidEncoding {
                error_code,
                message,
            })
        }
        Some(JSON_RPC_DUPLICATE_TRANSACTION_CODE) => {
            TransactionBroadcastOutcome::Duplicate(BroadcastDuplicate {
                error_code,
                message,
            })
        }
        _ if is_duplicate_transaction_message(&message) => {
            TransactionBroadcastOutcome::Duplicate(BroadcastDuplicate {
                error_code,
                message,
            })
        }
        _ => {
            if is_already_queued_message(&message) {
                TransactionBroadcastOutcome::Queued(BroadcastQueued { message })
            } else {
                let kind = classify_rejection_reason(&message);
                TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                    kind,
                    error_code,
                    message,
                })
            }
        }
    }
}

/// Returns whether the upstream node already holds the transaction in its mempool or chain.
///
/// Zebra versions do not consistently use the legacy `-27` code for this state.
/// Current nodes can return general code `-1` with this message, so the source
/// boundary classifies the stable semantic phrase before downstream consumers see it.
fn is_duplicate_transaction_message(message: &str) -> bool {
    let lowercased_message = message.to_ascii_lowercase();
    lowercased_message.contains("already exists in mempool")
        || lowercased_message.contains("already in mempool")
        || lowercased_message.contains("transaction is already in state")
        || lowercased_message.contains("transaction was committed to the best chain")
}

/// Returns whether the upstream node reported the broadcast as queued.
///
/// Zebra emits this state through `MempoolError::AlreadyQueued`, whose
/// `Display` impl produces `"already queued for download"`. Detection is
/// case-insensitive on the distinctive `queued for download` substring so
/// future Zebra wording shifts (uppercase, prefixed sentence) keep matching.
fn is_already_queued_message(message: &str) -> bool {
    message.to_ascii_lowercase().contains("queued for download")
}

/// Maps the upstream rejection message to a typed reason.
///
/// The submitter is the only crate allowed to peek at Zebra's free-form
/// message strings (per ADR-0006); downstream consumers match on the typed
/// [`BroadcastRejectionReason`] instead.
fn classify_rejection_reason(message: &str) -> BroadcastRejectionReason {
    let lowercased_message = message.to_ascii_lowercase();
    // Zebra: `transaction version {0} not supported by the network upgrade {1:?}`.
    if lowercased_message.contains("not supported by the network upgrade") {
        return BroadcastRejectionReason::UnsupportedTransactionVersion;
    }
    // Zebra: `... exceeding the next block's ZIP 218 limit of {limit}`. Zakura:
    // `... exceeds the per-block limit of {limit}` and
    // `... exceeds the per-block global shielded budget of {limit}`.
    if lowercased_message.contains("zip 218 limit")
        || lowercased_message.contains("exceeds the per-block limit")
        || lowercased_message.contains("exceeds the per-block global shielded budget")
    {
        return BroadcastRejectionReason::ExceedsBlockActionLimit;
    }
    if lowercased_message.contains("mempool is full")
        || (lowercased_message.contains("mempool") && lowercased_message.contains("full"))
    {
        return BroadcastRejectionReason::MempoolFull;
    }
    if lowercased_message.contains("consensus branch") || lowercased_message.contains("branch id") {
        return BroadcastRejectionReason::BadConsensusBranch;
    }
    if lowercased_message.contains("expiry") || lowercased_message.contains("expired") {
        return BroadcastRejectionReason::BadExpiryHeight;
    }
    if lowercased_message.contains("invalid signature")
        || lowercased_message.contains("bad signature")
        || lowercased_message.contains("signature is invalid")
    {
        return BroadcastRejectionReason::InvalidSignature;
    }
    BroadcastRejectionReason::Unknown
}

/// A JSON-RPC result that decodes only from a JSON object.
///
/// A derived struct decoder also accepts an array of the members in
/// declaration order, which is not a reply of named members.
struct JsonObject<Members>(Members);

impl<'de, Members> Deserialize<'de> for JsonObject<Members>
where
    Members: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(JsonObjectVisitor(PhantomData))
    }
}

struct JsonObjectVisitor<Members>(PhantomData<Members>);

impl<'de, Members> Visitor<'de> for JsonObjectVisitor<Members>
where
    Members: Deserialize<'de>,
{
    type Value = JsonObject<Members>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<M>(self, map: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        Members::deserialize(MapAccessDeserializer::new(map)).map(JsonObject)
    }
}

/// Reply of `getaddressutxos` with `chainInfo`: the outputs and the tip they
/// describe.
#[derive(Deserialize)]
struct ZebraAddressUtxosAtTip {
    utxos: Vec<JsonObject<ZebraAddressUtxo>>,
    hash: String,
    height: u32,
}

/// Reply of the `getstandardfee` RPC.
#[derive(Deserialize)]
struct ZebraStandardFee {
    standard_fee: u64,
    /// A node that omits the estimator version runs the static ZIP 317 fee.
    #[serde(default)]
    version: u32,
}

/// What a node answered
/// [`ZebraJsonRpcSource::probe_post_quantum_address_support`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostQuantumSupportAnswer {
    /// The node returned a balance, so it reads post-quantum lookup strings.
    Balance,
    /// The node refused the request with a JSON-RPC error.
    Refused {
        /// JSON-RPC error code, when the node sent one.
        code: Option<i64>,
        /// The node's message, redacted as untrusted text.
        reason: String,
    },
    /// The node returned a result that is not a balance.
    UnexpectedReply,
}

/// Domain-shaped JSON-RPC `error` object after we strip jsonrpsee internals.
struct JsonRpcCallError {
    code: Option<i64>,
    message: String,
}

impl JsonRpcCallError {
    /// Returns the node's message for an error reason, redacted as untrusted
    /// text. Refusal matching reads the raw `message` instead.
    fn into_reason(self) -> String {
        redact_untrusted_text(&self.message)
    }

    /// Returns whether the call error reports the requested resource was
    /// not found at the source.
    ///
    /// Zebra returns code -5 (`InvalidAddressOrKey`) both for unknown
    /// txids and for malformed input. Mempool hydration callers check
    /// this only after they have constructed the request from a typed
    /// [`TransactionId`], so a -5 response unambiguously means "not in
    /// mempool or main chain."
    fn is_not_found(&self) -> bool {
        matches!(
            self.code,
            Some(code) if i32::try_from(code).ok() == Some(JSON_RPC_INVALID_ADDRESS_OR_KEY_CODE)
        )
    }
}

impl From<ErrorObjectOwned> for JsonRpcCallError {
    fn from(error: ErrorObjectOwned) -> Self {
        Self {
            code: Some(i64::from(error.code())),
            message: error.message().to_owned(),
        }
    }
}

fn map_transport_error(
    error: &ClientError,
    method: JsonRpcMethod,
    max_response_bytes: NonZeroU64,
) -> SourceError {
    let operation = method.as_str();
    if let ClientError::Transport(source) = error
        && let Some(SourceError::SourceProtocolMismatch { reason }) = source.downcast_ref()
    {
        return SourceError::SourceProtocolMismatch { reason };
    }
    if source_response_too_large_for_operation(error, operation) {
        SourceError::SourceResponseTooLarge {
            operation,
            max_response_bytes: max_response_bytes.get(),
        }
    } else if method.rejects_unusable_replies() && client_error_is_unusable_reply(error) {
        SourceError::SourceProtocolMismatch {
            reason: "invalid JSON-RPC response or request ID",
        }
    } else if client_error_is_unauthorized(error) {
        SourceError::NodeUnavailable {
            reason: format!(
                "node refused the {operation} request credentials with HTTP 401; check node.auth"
            ),
        }
    } else if client_error_is_rate_limited(error) {
        SourceError::NodeRateLimited { operation }
    } else {
        SourceError::NodeUnavailable {
            reason: redact_untrusted_text(&error.to_string()),
        }
    }
}

/// The HTTP reader can reject a non-JSON body before RPC decoding starts.
fn client_error_is_unusable_reply(error: &ClientError) -> bool {
    if let ClientError::Transport(source) = error {
        return matches!(
            source.downcast_ref::<jsonrpsee::http_client::transport::Error>(),
            Some(jsonrpsee::http_client::transport::Error::Http(
                HttpError::Malformed
            ))
        );
    }
    matches!(
        error,
        ClientError::ParseError(_) | ClientError::InvalidRequestId(_)
    )
}

/// Returns whether the node refused the request credentials.
///
/// Zebra 7.1.0 and later answer a missing or stale cookie with HTTP 401 and a
/// JSON-RPC error body. jsonrpsee rejects any non-success status before it
/// reads the body, so the refusal arrives as a transport error. It stays
/// `NodeUnavailable`: that class counts toward the client rebuild that reads
/// a rotated cookie file again.
fn client_error_is_unauthorized(error: &ClientError) -> bool {
    let ClientError::Transport(source) = error else {
        return false;
    };
    matches!(
        source.downcast_ref::<jsonrpsee::http_client::transport::Error>(),
        Some(jsonrpsee::http_client::transport::Error::Rejected { status_code: 401 })
    )
}

/// Returns whether the node refused the request with HTTP 429.
///
/// Zebra answers HTTP 429 (`Too many connections`) when its JSON-RPC server
/// holds its connection limit. jsonrpsee rejects the status before it reads
/// the body, so the refusal arrives as a transport error.
fn client_error_is_rate_limited(error: &ClientError) -> bool {
    let ClientError::Transport(source) = error else {
        return false;
    };
    matches!(
        source.downcast_ref::<jsonrpsee::http_client::transport::Error>(),
        Some(jsonrpsee::http_client::transport::Error::Rejected { status_code: 429 })
    )
}

fn source_response_too_large(error: &SourceError) -> bool {
    matches!(error, SourceError::SourceResponseTooLarge { .. })
}

fn client_error_is_response_too_large(error: &ClientError) -> bool {
    matches!(error, ClientError::Transport(_))
        && error.to_string().contains("HTTP message was too big")
}

fn source_response_too_large_for_operation(error: &ClientError, operation: &'static str) -> bool {
    client_error_is_response_too_large(error)
        || (operation == JsonRpcMethod::BatchGetblock.as_str()
            && matches!(error, ClientError::ParseError(_))
            && error
                .to_string()
                .contains("invalid type: map, expected a sequence"))
}

/// Bridges a raw jsonrpsee result into the transport-class signal
/// [`ResilientClient::record_outcome`] consumes.
///
/// A reply confirms the connection even when the node refuses a call or
/// the batch fails the response size or ID checks.
fn jsonrpsee_transport_signal<Response>(
    outcome: &Result<Response, ClientError>,
    method: JsonRpcMethod,
    max_response_bytes: NonZeroU64,
) -> Result<(), SourceError> {
    match outcome {
        Ok(_) | Err(ClientError::Call(_)) => Ok(()),
        Err(error) => {
            let source_error = map_transport_error(error, method, max_response_bytes);
            if crate::is_transport_failure(&source_error) {
                Err(source_error)
            } else {
                Ok(())
            }
        }
    }
}

#[derive(Deserialize)]
struct ZebraBestBlockHeightAndHash {
    height: u32,
    hash: [u8; 32],
}

impl From<ZebraBestBlockHeightAndHash> for BlockId {
    fn from(reply: ZebraBestBlockHeightAndHash) -> Self {
        Self::new(
            BlockHeight::new(reply.height),
            BlockHash::from_bytes(reply.hash),
        )
    }
}

#[derive(Deserialize)]
struct ZebraSubtreeRootsByIndex {
    pool: String,
    start_index: u32,
    subtrees: Vec<ZebraSubtreeRoot>,
}

#[derive(Deserialize)]
struct ZebraGetTreestate {
    hash: String,
    height: u32,
    time: u32,
    #[serde(default)]
    sapling: Option<ZebraTreestate>,
    #[serde(default)]
    orchard: Option<ZebraTreestate>,
    #[serde(default)]
    ironwood: Option<ZebraTreestate>,
}

#[derive(Deserialize)]
struct ZebraTreestate {
    #[serde(default)]
    commitments: Option<ZebraCommitments>,
}

#[derive(Deserialize)]
struct ZebraCommitments {
    #[serde(rename = "finalRoot", default)]
    final_root: Option<String>,
    #[serde(rename = "finalState", default)]
    final_state: Option<String>,
}

#[derive(Deserialize)]
struct ZebraGetBlockValuePools {
    #[serde(default)]
    hash: Option<String>,
    #[serde(default)]
    height: Option<u32>,
    #[serde(default)]
    time: Option<i64>,
    #[serde(rename = "valuePools", default)]
    value_pools: Option<Vec<ZebraValuePoolEntry>>,
}

#[derive(Deserialize)]
struct ZebraGetBlockchainInfoUpgrades {
    // Preserve the node's advertised order. `getblockchaininfo` lists upgrades
    // in activation sequence, so when several share an activation height
    // (regtest activates every upgrade at height 1) the last entry is the
    // active one; a `BTreeMap` would reorder by branch-id hex and resolve the
    // tie to the wrong upgrade.
    #[serde(deserialize_with = "deserialize_upgrades_in_advertised_order")]
    upgrades: Vec<(String, ZebraNetworkUpgradeActivation)>,
}

fn deserialize_upgrades_in_advertised_order<'de, D>(
    deserializer: D,
) -> Result<Vec<(String, ZebraNetworkUpgradeActivation)>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct AdvertisedOrderVisitor;

    impl<'de> serde::de::Visitor<'de> for AdvertisedOrderVisitor {
        type Value = Vec<(String, ZebraNetworkUpgradeActivation)>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a map of consensus branch id to network upgrade info")
        }

        fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
        where
            M: serde::de::MapAccess<'de>,
        {
            let mut entries = Vec::with_capacity(map.size_hint().unwrap_or_default());
            while let Some(entry) = map.next_entry()? {
                entries.push(entry);
            }
            Ok(entries)
        }
    }

    deserializer.deserialize_map(AdvertisedOrderVisitor)
}

#[derive(Deserialize)]
struct ZebraGetBlockchainInfoValuePools {
    blocks: u32,
    #[serde(rename = "bestblockhash")]
    best_block_hash: String,
    #[serde(rename = "valuePools", default)]
    value_pools: Vec<ZebraValuePoolEntry>,
}

/// Storage mode reported by `getblockchaininfo`. Both Zebra and Zakura always
/// serialize `pruned`; a response without it reports an unreported storage
/// mode.
///
/// `pruneheight` and `blocks` are kept as raw JSON so a malformed horizon
/// leaves the horizon unverifiable instead of failing the whole read.
#[derive(Deserialize)]
struct ZebraGetBlockchainInfoStorage {
    #[serde(default)]
    pruned: Option<bool>,
    #[serde(rename = "pruneheight", default)]
    prune_height: Option<Value>,
    #[serde(default)]
    blocks: Option<Value>,
}

impl ZebraGetBlockchainInfoStorage {
    /// Classifies the reported storage.
    ///
    /// A pruned node's horizon must be an unsigned integer that fits a block
    /// height and is at or below the `blocks` tip of the same response. Zero
    /// is a valid horizon: an archive that just enabled pruning reports it.
    /// Any other value, including a missing or null one, leaves the horizon
    /// unverifiable. An archive report carries no horizon, so `pruned: false`
    /// beside any non-null `pruneheight` contradicts itself and proves
    /// neither archive storage nor a horizon.
    fn storage_mode(&self) -> NodeStorageMode {
        match self.pruned {
            Some(false) if self.prune_height.as_ref().is_none_or(Value::is_null) => {
                NodeStorageMode::Archive
            }
            Some(false) => NodeStorageMode::PrunedHorizonUnverifiable,
            Some(true) => {
                let height = |field: Option<&Value>| {
                    field
                        .and_then(Value::as_u64)
                        .and_then(|height| u32::try_from(height).ok())
                };
                match (
                    height(self.prune_height.as_ref()),
                    height(self.blocks.as_ref()),
                ) {
                    (Some(earliest), Some(tip)) if earliest <= tip => NodeStorageMode::Pruned {
                        earliest_retained_height: BlockHeight::new(earliest),
                    },
                    _ => NodeStorageMode::PrunedHorizonUnverifiable,
                }
            }
            None => NodeStorageMode::Unreported,
        }
    }
}

#[derive(Deserialize)]
struct ZebraGetBlockchainInfoHealth {
    blocks: u32,
    #[serde(rename = "estimatedheight", default)]
    estimated_height: Option<u32>,
    #[serde(rename = "verificationprogress", default)]
    verification_progress: Option<f64>,
}

#[derive(Deserialize)]
struct ZebraValuePoolEntry {
    id: String,
    monitored: bool,
    #[serde(rename = "chainValueZat")]
    chain_value_zat: Option<i64>,
}

#[derive(Deserialize)]
struct ZebraNetworkUpgradeActivation {
    name: String,
    #[serde(rename = "activationheight")]
    activation_height: u32,
}

#[derive(Deserialize)]
struct ZebraSubtreeRoot {
    root: String,
    end_height: u32,
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use super::*;

    #[test]
    fn batched_block_refusals_keep_their_classes() {
        let height = BlockHeight::new(7);
        let unreadable = ErrorObject::owned(
            -1,
            "block body unavailable at height Height(7): stored transactions are incomplete",
            None::<()>,
        );
        let out_of_range = ErrorObject::owned(-8, "height out of range", None::<()>);

        assert!(matches!(
            batch_block_error(height, &unreadable),
            SourceError::HistoricalBlockBodyUnavailable { height: refused, .. } if refused == height
        ));
        assert!(matches!(
            batch_block_error(height, &out_of_range),
            SourceError::BlockUnavailable { height: refused, .. } if refused == height
        ));
    }

    #[test]
    fn batch_getblock_distinguishes_node_startup_from_a_changed_chain_view() {
        let height = BlockHeight::new(7);
        for code in [-28, -10] {
            let error = ErrorObjectOwned::owned(code, "node not ready", None::<()>);
            assert!(matches!(
                batch_block_error(height, &error),
                SourceError::NodeUnavailable { .. }
            ));
        }
        let missing = ErrorObjectOwned::owned(-8, "not in the main chain", None::<()>);
        assert!(matches!(
            batch_block_error(height, &missing),
            SourceError::BlockUnavailable { .. }
        ));
    }

    #[test]
    fn malformed_batch_members_take_precedence_over_warmup() {
        let heights = vec![BlockHeight::new(1), BlockHeight::new(2)];
        let warmup = ErrorObjectOwned::owned(-28, "node warming up", None::<()>);
        for batch in [
            vec![Err(warmup.clone()), Ok(BatchGetblockEntry::NonString)],
            vec![Ok(BatchGetblockEntry::NonString), Err(warmup.clone())],
        ] {
            assert!(matches!(
                decode_batch_block_entries(Network::ZcashRegtest, heights.clone(), batch),
                Err(SourceError::SourceProtocolMismatch { .. })
            ));
        }
        assert!(matches!(
            decode_batch_block_entries(
                Network::ZcashRegtest,
                heights,
                vec![
                    Err(warmup),
                    Ok(BatchGetblockEntry::Hex("not-hex".to_owned()))
                ],
            ),
            Err(SourceError::InvalidRawBlockHex { .. })
        ));
    }

    #[test]
    fn batch_response_error_object_is_treated_as_splittable_response_size() {
        let Err(parse_error) = serde_json::from_str::<Vec<Value>>("{}") else {
            return;
        };
        let error = ClientError::ParseError(parse_error);

        let source_error = map_transport_error(
            &error,
            JsonRpcMethod::BatchGetblock,
            DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
        );

        assert!(matches!(
            source_error,
            SourceError::SourceResponseTooLarge {
                operation: "batch_getblock",
                max_response_bytes,
            } if max_response_bytes == DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES.get()
        ));
    }

    #[test]
    fn offending_range_split_retry_accounting_counts_child_requests_and_union_blocks() {
        let parent =
            offending_range_split_retry_accounting(BlockHeight::new(10), BlockHeight::new(15));
        assert_eq!(parent.request_count, 2);
        assert_eq!(parent.block_count, 6);

        let recursively_split_child =
            offending_range_split_retry_accounting(BlockHeight::new(10), BlockHeight::new(12));
        assert_eq!(
            parent.request_count + recursively_split_child.request_count,
            4
        );
        assert_eq!(parent.block_count + recursively_split_child.block_count, 9);
    }

    #[test]
    fn upgrades_deserialize_in_advertised_order_not_hex_order() -> Result<(), eyre::Report> {
        // Heartwood precedes Canopy in the node's advertised order, but its
        // branch-id hex sorts after Canopy's; a hex-keyed map would swap them
        // and make Heartwood the active same-height upgrade.
        let json = r#"{
            "upgrades": {
                "f5b9230b": { "name": "Heartwood", "activationheight": 1 },
                "e9ff75a6": { "name": "Canopy", "activationheight": 1 }
            }
        }"#;
        let parsed: ZebraGetBlockchainInfoUpgrades = serde_json::from_str(json)?;
        let advertised: Vec<(&str, &str)> = parsed
            .upgrades
            .iter()
            .map(|(branch_id_hex, upgrade)| (branch_id_hex.as_str(), upgrade.name.as_str()))
            .collect();
        assert_eq!(
            advertised,
            [("f5b9230b", "Heartwood"), ("e9ff75a6", "Canopy")]
        );
        Ok(())
    }

    #[test]
    fn cookie_auth_builds_basic_authorization_from_file() -> Result<(), eyre::Report> {
        use std::io::Write;
        let mut cookie_file = tempfile::NamedTempFile::new()?;
        writeln!(cookie_file, "zebra:secret")?;

        let source = CookieSource::File(cookie_file.path().to_path_buf());
        let authorization = cookie_authorization_header(&source)?;

        assert_eq!(authorization, "Basic emVicmE6c2VjcmV0");
        Ok(())
    }

    #[test]
    fn cookie_auth_builds_basic_authorization_from_inline() -> Result<(), SourceError> {
        let source = CookieSource::Inline(SecretString::from("zebra:secret"));
        let authorization = cookie_authorization_header(&source)?;

        assert_eq!(authorization, "Basic emVicmE6c2VjcmV0");
        Ok(())
    }

    #[test]
    fn derive_authorization_headers_rereads_cookie_file_on_each_call() -> Result<(), eyre::Report> {
        use std::io::{Seek, SeekFrom, Write};

        let mut cookie_file = tempfile::NamedTempFile::new()?;
        writeln!(cookie_file, "first:secret-one")?;

        let source = CookieSource::File(cookie_file.path().to_path_buf());
        let auth = NodeAuth::Cookie(source);

        let headers_first = derive_authorization_headers(&auth)?;
        let initial_value = headers_first
            .get("authorization")
            .ok_or_else(|| eyre::eyre!("expected authorization header on first read"))?
            .to_str()?
            .to_owned();

        // Simulate Zebra rotating the cookie on restart by overwriting the
        // file at the same path. A rebuilder that captured headers at
        // construction would still emit `initial_value`; the helper must
        // re-read the file and surface the rotated credential.
        let mut handle = cookie_file.reopen()?;
        handle.set_len(0)?;
        handle.seek(SeekFrom::Start(0))?;
        writeln!(handle, "second:secret-two")?;
        handle.sync_all()?;

        let headers_second = derive_authorization_headers(&auth)?;
        let rotated_value = headers_second
            .get("authorization")
            .ok_or_else(|| eyre::eyre!("expected authorization header on second read"))?
            .to_str()?
            .to_owned();

        assert_ne!(
            initial_value, rotated_value,
            "rebuilder must re-read the cookie file so a Zebra-side rotation \
             surfaces in subsequent requests; captured header was reused instead",
        );
        Ok(())
    }

    #[test]
    fn rpc_basic_auth_allows_basic_or_no_auth() -> Result<(), SourceError> {
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            "http://127.0.0.1:18232",
            NodeAuth::basic("zebra", "zebra"),
            Duration::from_secs(1),
        )?;
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            "http://127.0.0.1:18232",
            NodeAuth::None,
            Duration::from_secs(1),
        )?;

        Ok(())
    }

    #[test]
    fn baseline_capabilities_omit_readiness_probe() {
        assert!(
            !ZebraJsonRpcSource::baseline_capabilities().supports(NodeCapability::ReadinessProbe)
        );
    }

    #[test]
    fn with_health_config_grants_readiness_probe_capability() -> Result<(), SourceError> {
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            "http://127.0.0.1:18232",
            NodeAuth::None,
            Duration::from_secs(1),
        )?
        .with_health_config(Some(NodeHealthConfig::new(
            "http://127.0.0.1:18233/ready".to_owned(),
            Duration::from_secs(30),
            0.999,
            10,
        )));
        assert!(
            source
                .capabilities()
                .supports(NodeCapability::ReadinessProbe)
        );
        Ok(())
    }

    #[test]
    fn classify_broadcast_error_maps_already_queued_to_queued_variant() {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: "transaction was already queued for download".to_owned(),
        });

        assert!(matches!(
            result,
            TransactionBroadcastOutcome::Queued(BroadcastQueued { ref message })
                if message == "transaction was already queued for download"
        ));
    }

    #[test]
    fn classify_broadcast_error_maps_invalid_signature_to_typed_kind() {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: "transaction signature is invalid".to_owned(),
        });

        assert!(matches!(
            result,
            TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                kind: BroadcastRejectionReason::InvalidSignature,
                ..
            })
        ));
    }

    #[test]
    fn classify_broadcast_error_maps_bad_expiry_height_to_typed_kind() {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: "transaction expiry height is past tip".to_owned(),
        });

        assert!(matches!(
            result,
            TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                kind: BroadcastRejectionReason::BadExpiryHeight,
                ..
            })
        ));
    }

    #[test]
    fn classify_broadcast_error_maps_bad_consensus_branch_to_typed_kind() {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: "transaction consensus branch id does not match".to_owned(),
        });

        assert!(matches!(
            result,
            TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                kind: BroadcastRejectionReason::BadConsensusBranch,
                ..
            })
        ));
    }

    #[test]
    fn classify_broadcast_error_maps_mempool_full_to_typed_kind() {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: "mempool is full".to_owned(),
        });

        assert!(matches!(
            result,
            TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                kind: BroadcastRejectionReason::MempoolFull,
                ..
            })
        ));
    }

    fn assert_verify_rejection_kind(message: &str, expected_kind: BroadcastRejectionReason) {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: message.to_owned(),
        });

        assert!(
            matches!(
                result,
                TransactionBroadcastOutcome::Rejected(BroadcastRejected { kind, .. })
                    if kind == expected_kind
            ),
            "message {message:?} did not classify as {expected_kind:?}"
        );
    }

    #[test]
    fn classify_broadcast_error_maps_zebra_v4_after_nu7_to_unsupported_transaction_version() {
        // Zebra v7.0.0: `transaction version {0} not supported by the network upgrade {1:?}`.
        assert_verify_rejection_kind(
            "transaction did not pass consensus validation: transaction version 4 not supported by the network upgrade Nu7",
            BroadcastRejectionReason::UnsupportedTransactionVersion,
        );
        // The mempool prefixes cached rejections on later submissions.
        assert_verify_rejection_kind(
            "the transaction will be rejected from the mempool until the next chain tip block: transaction did not pass consensus validation: transaction version 4 not supported by the network upgrade Nu7",
            BroadcastRejectionReason::UnsupportedTransactionVersion,
        );
    }

    #[test]
    fn classify_broadcast_error_maps_zebra_zip_218_limit_to_exceeds_block_action_limit() {
        // Zebra v7.0.0: `mempool transaction has {count} {pool}, exceeding the next block's
        // ZIP 218 limit of {limit}`.
        for (pool, count, limit) in [
            ("Orchard actions", 331, 330),
            ("Ironwood actions", 331, 330),
            ("Sapling inputs and outputs", 301, 300),
            ("Sprout JoinSplits", 21, 20),
            ("shielded actions across all pools", 331, 330),
        ] {
            assert_verify_rejection_kind(
                &format!(
                    "transaction did not pass consensus validation: mempool transaction has {count} {pool}, exceeding the next block's ZIP 218 limit of {limit}"
                ),
                BroadcastRejectionReason::ExceedsBlockActionLimit,
            );
        }
    }

    #[test]
    fn classify_broadcast_error_maps_zakura_action_limits_to_exceeds_block_action_limit() {
        // Zakura v1.6.0 and v1.7.0: `{pool} count {count} exceeds the per-block limit of {limit}`
        // and `shielded cost {cost} (...) exceeds the per-block global shielded budget of {limit}`.
        for zakura_message in [
            "Orchard action count 331 exceeds the per-block limit of 330",
            "Ironwood action count 331 exceeds the per-block limit of 330",
            "Sapling spends + outputs count 301 exceeds the per-block limit of 300",
            "Sprout JoinSplit count 21 exceeds the per-block limit of 20",
            "shielded cost 331 (Orchard actions + Ironwood actions + Sapling spends + Sapling outputs + 2 * Sprout JoinSplits) exceeds the per-block global shielded budget of 330",
        ] {
            assert_verify_rejection_kind(
                &format!("transaction did not pass consensus validation: {zakura_message}"),
                BroadcastRejectionReason::ExceedsBlockActionLimit,
            );
        }
    }

    #[test]
    fn classify_broadcast_error_maps_zakura_v4_after_nu7_to_unsupported_transaction_version() {
        // Zakura reuses Zebra's `UnsupportedByNetworkUpgrade` message.
        assert_verify_rejection_kind(
            "transaction did not pass consensus validation: transaction version 4 not supported by the network upgrade Nu7",
            BroadcastRejectionReason::UnsupportedTransactionVersion,
        );
    }

    #[test]
    fn classify_broadcast_error_keeps_adjacent_zebra_messages_in_their_existing_kinds() {
        assert_verify_rejection_kind(
            "transaction did not pass consensus validation: transaction uses an incorrect consensus branch id",
            BroadcastRejectionReason::BadConsensusBranch,
        );
        // The version-floor rule is distinct from the network-upgrade rule and stays unclassified.
        assert_verify_rejection_kind(
            "transaction did not pass consensus validation: transaction version number MUST be >= 4",
            BroadcastRejectionReason::Unknown,
        );
    }

    #[test]
    fn classify_broadcast_error_defaults_unrecognized_rejection_to_unknown_kind() {
        let result = classify_broadcast_error(JsonRpcCallError {
            code: Some(i64::from(JSON_RPC_VERIFY_CODE)),
            message: "bad-txns-invalid".to_owned(),
        });

        assert!(matches!(
            result,
            TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                kind: BroadcastRejectionReason::Unknown,
                ..
            })
        ));
    }

    #[test]
    fn with_health_config_clears_readiness_probe_when_unset() -> Result<(), SourceError> {
        let source = ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            "http://127.0.0.1:18232",
            NodeAuth::None,
            Duration::from_secs(1),
        )?
        .with_health_config(Some(NodeHealthConfig::new(
            "http://127.0.0.1:18233/ready".to_owned(),
            Duration::from_secs(30),
            0.999,
            10,
        )))
        .with_health_config(None);
        assert!(
            !source
                .capabilities()
                .supports(NodeCapability::ReadinessProbe)
        );
        Ok(())
    }

    #[test]
    fn known_json_rpc_methods_are_unique_and_match_enum() {
        let enum_methods: Vec<&str> = JsonRpcMethod::ALL
            .into_iter()
            .map(JsonRpcMethod::as_str)
            .collect();
        assert_eq!(KNOWN_JSON_RPC_METHODS, enum_methods.as_slice());

        let unique: HashSet<&str> = KNOWN_JSON_RPC_METHODS.iter().copied().collect();
        assert_eq!(unique.len(), KNOWN_JSON_RPC_METHODS.len());
        assert!(
            KNOWN_JSON_RPC_METHODS
                .iter()
                .all(|method_name| !method_name.is_empty())
        );
    }

    fn assert_node_rate_limited_preregistered(rendered: &str) {
        assert!(
            rendered.contains("# HELP zinder_node_rate_limited_total "),
            "missing # HELP for zinder_node_rate_limited_total in:\n{rendered}"
        );
        assert!(
            rendered.contains("# TYPE zinder_node_rate_limited_total counter"),
            "missing # TYPE for zinder_node_rate_limited_total in:\n{rendered}"
        );
        let series_lines: Vec<&str> = rendered
            .lines()
            .filter(|line| line.starts_with("zinder_node_rate_limited_total{"))
            .collect();
        assert_eq!(
            series_lines.len(),
            KNOWN_JSON_RPC_METHODS.len(),
            "expected one series per known method in:\n{rendered}"
        );
        for method_name in KNOWN_JSON_RPC_METHODS {
            let source_label = format!("source=\"{ZEBRA_JSON_RPC_PEER_LABEL}\"");
            let method_label = format!("method=\"{method_name}\"");
            assert!(
                series_lines.iter().any(|line| {
                    line.contains(&source_label)
                        && line.contains(&method_label)
                        && line.ends_with(" 0")
                }),
                "missing zero sample for {method_name} in:\n{rendered}"
            );
        }
    }

    #[test]
    fn constructors_preregister_node_rate_limited_counter_at_zero_with_metadata()
    -> Result<(), SourceError> {
        let recorder_new = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle_new = recorder_new.handle();
        let rendered_new = metrics::with_local_recorder(&recorder_new, || {
            ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                "http://127.0.0.1:18232",
                NodeAuth::None,
                Duration::from_secs(1),
            )?;
            Ok::<_, SourceError>(handle_new.render())
        })?;
        assert_node_rate_limited_preregistered(&rendered_new);

        let recorder_with_options =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle_with_options = recorder_with_options.handle();
        let rendered_with_options = metrics::with_local_recorder(&recorder_with_options, || {
            ZebraJsonRpcSource::with_options(
                Network::ZcashRegtest,
                "http://127.0.0.1:18232",
                NodeAuth::None,
                ZebraJsonRpcSourceOptions::default(),
            )?;
            Ok::<_, SourceError>(handle_with_options.render())
        })?;
        assert_node_rate_limited_preregistered(&rendered_with_options);
        Ok(())
    }

    #[test]
    fn batch_getblock_entry_visitor_separates_hex_strings_from_non_strings()
    -> Result<(), eyre::Report> {
        let hex_entry: BatchGetblockEntry = serde_json::from_str("\"0400abcd\"")?;
        assert!(matches!(hex_entry, BatchGetblockEntry::Hex(ref raw) if raw == "0400abcd"));

        for non_string_json in [
            "null",
            "true",
            "42",
            "-7",
            "1.5",
            "[1, {\"a\": [2]}]",
            "{\"h\":1}",
        ] {
            let parsed: BatchGetblockEntry = serde_json::from_str(non_string_json)?;
            assert!(
                matches!(parsed, BatchGetblockEntry::NonString),
                "expected NonString for {non_string_json}"
            );
        }
        Ok(())
    }

    #[test]
    fn decode_raw_block_hex_matches_hex_decode_across_valid_prefixes_and_errors() {
        for sample in [
            "",
            "04000000",
            "deadbeefCAFE",
            "0x",
            "0x00",
            "0X00",
            "0x1",
            "0xdeadbeef",
            "abc",
            "00zz",
            "01020g",
        ] {
            let expected =
                hex::decode(sample).map_err(|source| SourceError::InvalidRawBlockHex { source });
            let actual = decode_raw_block_hex(sample);
            match (actual, expected) {
                (Ok(actual_bytes), Ok(expected_bytes)) => {
                    assert_eq!(actual_bytes, expected_bytes, "mismatch on {sample}");
                }
                (
                    Err(SourceError::InvalidRawBlockHex { source: actual_err }),
                    Err(SourceError::InvalidRawBlockHex {
                        source: expected_err,
                    }),
                ) => {
                    assert_eq!(actual_err, expected_err, "error mismatch on {sample}");
                }
                (actual_other, expected_other) => {
                    assert_eq!(
                        actual_other.is_ok(),
                        expected_other.is_ok(),
                        "outcome variant mismatch on {sample}: actual={actual_other:?}, expected={expected_other:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn decode_raw_transaction_hex_matches_hex_decode_across_valid_prefixes_and_errors() {
        for sample in [
            "",
            "04000000",
            "deadbeefCAFE",
            "0x",
            "0x00",
            "0X00",
            "0x1",
            "0xdeadbeef",
            "abc",
            "00zz",
            "01020g",
        ] {
            let expected = hex::decode(sample)
                .map_err(|source| SourceError::InvalidRawTransactionHex { source });
            let actual = decode_raw_transaction_hex(sample);
            match (actual, expected) {
                (Ok(actual_bytes), Ok(expected_bytes)) => {
                    assert_eq!(actual_bytes, expected_bytes, "mismatch on {sample}");
                }
                (
                    Err(SourceError::InvalidRawTransactionHex { source: actual_err }),
                    Err(SourceError::InvalidRawTransactionHex {
                        source: expected_err,
                    }),
                ) => {
                    assert_eq!(actual_err, expected_err, "error mismatch on {sample}");
                }
                (actual_other, expected_other) => {
                    assert_eq!(
                        actual_other.is_ok(),
                        expected_other.is_ok(),
                        "outcome variant mismatch on {sample}: actual={actual_other:?}, expected={expected_other:?}"
                    );
                }
            }
        }
    }
}
