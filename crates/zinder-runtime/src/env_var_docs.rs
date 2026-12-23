//! Operator-facing environment-variable reference for Zinder service binaries.
//!
//! The `ZINDER_*` env-var schema is part of Zinder's public interface (see
//! [Configuration §Environment variables]). The entries in
//! [`ENVIRONMENT_VARIABLES`] map 1-to-1 with every leaf field in
//! [`crate::ZinderConfig`] and feed the Markdown table embedded in
//! `docs/reference/configuration.md`.
//!
//! Two checks keep documentation and implementation in sync:
//!
//! - Table against docs: [`render_environment_variable_table`] must match the
//!   `env-var-table:public-interfaces` block in `docs/reference/configuration.md`.
//! - Table against schema: the integration tests in
//!   `crates/zinder-runtime/tests/integration/env_var_docs.rs` verify a strict
//!   bijection between [`crate::discover_schema_leaf_paths`] and
//!   [`ENVIRONMENT_VARIABLES`], and confirm [`crate::ConfigLoader`] accepts
//!   every documented variable into [`crate::ZinderConfig`].
//!
//! A row lists a binary when the binary acts on that field. Empty `ZINDER_*`
//! values are rejected; toggleable fields opt out explicitly via `"none"`.
//!
//! [Configuration §Environment variables]:
//!     ../../docs/reference/configuration.md#environment-variables

use std::fmt::Write as _;

/// One operator-facing environment variable.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct EnvVarDoc {
    /// Variable name in the canonical `ZINDER_<SECTION>__<FIELD>` form.
    pub name: &'static str,
    /// The TOML config field the variable resolves to. Mirrors the inverse
    /// mapping from the env-var name back to its config struct's field path.
    pub toml_path: &'static str,
    /// Which Zinder binaries consume this variable.
    pub used_by: &'static [&'static str],
    /// Whether the field is required, optional, or required-when-conditioned
    /// (string descriptors keep the column compact).
    pub requirement: Requirement,
    /// Whether the value is sensitive (redacted in `--print-config`, structured
    /// logs, and `Debug` impls).
    pub sensitive: bool,
    /// One-line operator-facing description.
    pub description: &'static str,
}

impl EnvVarDoc {
    /// Returns whether `binary` consumes this variable.
    #[must_use]
    pub fn is_used_by(&self, binary: &str) -> bool {
        self.used_by.contains(&binary)
    }
}

/// Whether an env var is required, optional, or conditional.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Requirement {
    /// Binary fails to start without this variable (or its config-file
    /// equivalent).
    Required,
    /// Variable is optional; a default applies when unset.
    Optional,
    /// Required only when the named precondition is met (e.g. another env
    /// var has a specific value).
    ConditionalOn(&'static str),
}

impl Requirement {
    fn label(self) -> String {
        match self {
            Self::Required => "Required".to_owned(),
            Self::Optional => "Optional".to_owned(),
            Self::ConditionalOn(condition) => format!("When `{condition}`"),
        }
    }
}

const NODE_SHARED_BINARIES: &[&str] = &[
    "zinder-ingest",
    "zinder-query",
    "zinder-lightwalletd",
    "zinder-explorer-query",
];

macro_rules! listener_tls_env_var_doc {
    ($prefix:literal, $section:literal, $binary:literal, $env:literal, $field:literal, $sensitive:literal, $description:literal) => {
        EnvVarDoc {
            name: concat!($prefix, $env),
            toml_path: concat!($section, $field),
            used_by: &[$binary],
            requirement: Requirement::Optional,
            sensitive: $sensitive,
            description: $description,
        }
    };
}

macro_rules! listener_identity_env_var_docs {
    ($prefix:literal, $section:literal, $binary:literal) => {
        [
            listener_tls_env_var_doc!(
                $prefix, $section, $binary, "CERT_PATH", "cert_path", false,
                "Path to the server PEM certificate chain, leaf first. Mutually exclusive with the inline certificate chain."
            ),
            listener_tls_env_var_doc!(
                $prefix, $section, $binary, "CERT_PEM", "cert_pem", true,
                "Inline server PEM certificate chain, leaf first. Mutually exclusive with the certificate path."
            ),
            listener_tls_env_var_doc!(
                $prefix, $section, $binary, "KEY_PATH", "key_path", false,
                "Path to the server PEM private key. Mutually exclusive with the inline key."
            ),
            listener_tls_env_var_doc!(
                $prefix, $section, $binary, "KEY_PEM", "key_pem", true,
                "Inline server PEM private key. Mutually exclusive with the key path."
            ),
        ]
    };
}

macro_rules! node_env_var_docs {
    (
        env_prefix: $env_prefix:literal,
        toml_prefix: $toml_prefix:literal,
        rpc_req: $rpc_req:expr,
        rpc_desc: $rpc_desc:expr,
        idx_desc: $idx_desc:expr,
        tls_cert_cond: $tls_cert_cond:expr,
        tls_key_cond: $tls_key_cond:expr,
        tls_ca_path_desc: $tls_ca_path_desc:expr,
        tls_ca_pem_desc: $tls_ca_pem_desc:expr,
        tls_client_cert_path_desc: $tls_client_cert_path_desc:expr,
        tls_client_cert_pem_desc: $tls_client_cert_pem_desc:expr,
        tls_client_key_path_desc: $tls_client_key_path_desc:expr,
        tls_client_key_pem_desc: $tls_client_key_pem_desc:expr,
        tls_server_name_desc: $tls_server_name_desc:expr,
        auth_method_desc: $auth_method_desc:expr,
        auth_user_cond: $auth_user_cond:expr,
        auth_user_desc: $auth_user_desc:expr,
        auth_pass_desc: $auth_pass_desc:expr,
        auth_cookie_cond: $auth_cookie_cond:expr,
        auth_path_desc: $auth_path_desc:expr,
        auth_cookie_desc: $auth_cookie_desc:expr,
        req_timeout_desc: $req_timeout_desc:expr,
        max_resp_desc: $max_resp_desc:expr,
        broadcast_desc: $broadcast_desc:expr,
        max_conc_desc: $max_conc_desc:expr,
        health_addr_desc: $health_addr_desc:expr,
        health_poll_desc: $health_poll_desc:expr,
        health_vp_desc: $health_vp_desc:expr,
        health_gap_desc: $health_gap_desc:expr $(,)?
    ) => {
        [
            EnvVarDoc {
                name: concat!($env_prefix, "JSON_RPC_ADDR"),
                toml_path: concat!($toml_prefix, "json_rpc_addr"),
                used_by: NODE_SHARED_BINARIES,
                requirement: $rpc_req,
                sensitive: false,
                description: $rpc_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_GRPC_ADDR"),
                toml_path: concat!($toml_prefix, "indexer_grpc_addr"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::Optional,
                sensitive: false,
                description: $idx_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__CA_CERT_PATH"),
                toml_path: concat!($toml_prefix, "indexer_tls.ca_cert_path"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::Optional,
                sensitive: false,
                description: $tls_ca_path_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__CA_CERT_PEM"),
                toml_path: concat!($toml_prefix, "indexer_tls.ca_cert_pem"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::Optional,
                sensitive: true,
                description: $tls_ca_pem_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__CLIENT_CERT_PATH"),
                toml_path: concat!($toml_prefix, "indexer_tls.client_cert_path"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::ConditionalOn($tls_cert_cond),
                sensitive: false,
                description: $tls_client_cert_path_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__CLIENT_CERT_PEM"),
                toml_path: concat!($toml_prefix, "indexer_tls.client_cert_pem"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::ConditionalOn($tls_cert_cond),
                sensitive: true,
                description: $tls_client_cert_pem_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__CLIENT_KEY_PATH"),
                toml_path: concat!($toml_prefix, "indexer_tls.client_key_path"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::ConditionalOn($tls_key_cond),
                sensitive: false,
                description: $tls_client_key_path_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__CLIENT_KEY_PEM"),
                toml_path: concat!($toml_prefix, "indexer_tls.client_key_pem"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::ConditionalOn($tls_key_cond),
                sensitive: true,
                description: $tls_client_key_pem_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "INDEXER_TLS__SERVER_NAME"),
                toml_path: concat!($toml_prefix, "indexer_tls.server_name"),
                used_by: &["zinder-ingest"],
                requirement: Requirement::Optional,
                sensitive: false,
                description: $tls_server_name_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "AUTH__METHOD"),
                toml_path: concat!($toml_prefix, "auth.method"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $auth_method_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "AUTH__USERNAME"),
                toml_path: concat!($toml_prefix, "auth.username"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::ConditionalOn($auth_user_cond),
                sensitive: false,
                description: $auth_user_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "AUTH__PASSWORD"),
                toml_path: concat!($toml_prefix, "auth.password"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::ConditionalOn($auth_user_cond),
                sensitive: true,
                description: $auth_pass_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "AUTH__PATH"),
                toml_path: concat!($toml_prefix, "auth.path"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::ConditionalOn($auth_cookie_cond),
                sensitive: false,
                description: $auth_path_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "AUTH__COOKIE"),
                toml_path: concat!($toml_prefix, "auth.cookie"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::ConditionalOn($auth_cookie_cond),
                sensitive: true,
                description: $auth_cookie_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "REQUEST_TIMEOUT_SECS"),
                toml_path: concat!($toml_prefix, "request_timeout_secs"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $req_timeout_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MAX_RESPONSE_BYTES"),
                toml_path: concat!($toml_prefix, "max_response_bytes"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $max_resp_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "BROADCAST_TIMEOUT_SECS"),
                toml_path: concat!($toml_prefix, "broadcast_timeout_secs"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $broadcast_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MAX_CONCURRENT_REQUESTS"),
                toml_path: concat!($toml_prefix, "max_concurrent_requests"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $max_conc_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "HEALTH__ADDR"),
                toml_path: concat!($toml_prefix, "health.addr"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $health_addr_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "HEALTH__POLL_INTERVAL_MS"),
                toml_path: concat!($toml_prefix, "health.poll_interval_ms"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $health_poll_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "HEALTH__VERIFICATION_PROGRESS_FLOOR"),
                toml_path: concat!($toml_prefix, "health.verification_progress_floor"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $health_vp_desc,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "HEALTH__ESTIMATED_GAP_FLOOR_BLOCKS"),
                toml_path: concat!($toml_prefix, "health.estimated_gap_floor_blocks"),
                used_by: NODE_SHARED_BINARIES,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $health_gap_desc,
            },
        ]
    };
}

macro_rules! rocksdb_env_var_docs {
    (
        env_prefix: $env_prefix:literal,
        toml_prefix: $toml_prefix:literal,
        used_by: $used_by:expr,
        block_cache: $block_cache:expr,
        max_wal: $max_wal:expr,
        max_open_files: $max_open_files:expr,
        write_buffer: $write_buffer:expr,
        max_write_buffer_count: $max_write_buffer_count:expr,
        max_background_jobs: $max_background_jobs:expr,
        memtable_budget: $memtable_budget:expr,
        statistics_level: $statistics_level:expr $(,)?
    ) => {
        [
            EnvVarDoc {
                name: concat!($env_prefix, "BLOCK_CACHE_BYTES"),
                toml_path: concat!($toml_prefix, "block_cache_bytes"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $block_cache,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MAX_WAL_BYTES"),
                toml_path: concat!($toml_prefix, "max_wal_bytes"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $max_wal,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MAX_OPEN_FILES"),
                toml_path: concat!($toml_prefix, "max_open_files"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $max_open_files,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "WRITE_BUFFER_BYTES"),
                toml_path: concat!($toml_prefix, "write_buffer_bytes"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $write_buffer,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MAX_WRITE_BUFFER_COUNT"),
                toml_path: concat!($toml_prefix, "max_write_buffer_count"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $max_write_buffer_count,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MAX_BACKGROUND_JOBS"),
                toml_path: concat!($toml_prefix, "max_background_jobs"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $max_background_jobs,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "MEMTABLE_BUDGET_BYTES"),
                toml_path: concat!($toml_prefix, "memtable_budget_bytes"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $memtable_budget,
            },
            EnvVarDoc {
                name: concat!($env_prefix, "STATISTICS_LEVEL"),
                toml_path: concat!($toml_prefix, "statistics_level"),
                used_by: $used_by,
                requirement: Requirement::Optional,
                sensitive: false,
                description: $statistics_level,
            },
        ]
    };
}

const PLACEHOLDER_DOC: EnvVarDoc = EnvVarDoc {
    name: "",
    toml_path: "",
    used_by: &[],
    requirement: Requirement::Optional,
    sensitive: false,
    description: "",
};

type DocGroup = (&'static str, &'static [EnvVarDoc]);

const fn count_env_var_docs(groups: &[DocGroup]) -> usize {
    let mut total = 0;
    let mut idx = 0;
    while idx < groups.len() {
        total += groups[idx].1.len();
        idx += 1;
    }
    total
}

const fn flatten_env_var_docs<const TOTAL: usize>(groups: &[DocGroup]) -> [EnvVarDoc; TOTAL] {
    let mut out = [PLACEHOLDER_DOC; TOTAL];
    let mut cursor = 0;
    let mut group_idx = 0;
    while group_idx < groups.len() {
        let (_, slice) = groups[group_idx];
        let mut entry_idx = 0;
        while entry_idx < slice.len() {
            out[cursor] = slice[entry_idx];
            cursor += 1;
            entry_idx += 1;
        }
        group_idx += 1;
    }
    out
}

const PRESET_AND_NETWORK_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_DEPLOYMENT__PRESET",
        toml_path: "deployment.preset",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Choose which APIs to serve. Use the same [preset](#deployment-profiles) on the writer and readers. The default is `wallet`.",
    },
    EnvVarDoc {
        name: "ZINDER_NETWORK__NAME",
        toml_path: "network.name",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
            "zinder-cipherscan",
        ],
        requirement: Requirement::Required,
        sensitive: false,
        description: "Choose `zcash-mainnet`, `zcash-testnet`, or `zcash-regtest` to match your node.",
    },
];

const OBSERVABILITY_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_OBSERVABILITY__OTLP_ENDPOINT",
        toml_path: "observability.otlp_endpoint",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
            "zinder-cipherscan",
        ],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "OTLP gRPC collector origin. Omit or set to `\"none\"` to disable trace export; empty values are rejected. See [trace export](#trace-export).",
    },
    EnvVarDoc {
        name: "ZINDER_OBSERVABILITY__SAMPLING_RATE",
        toml_path: "observability.sampling_rate",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
            "zinder-cipherscan",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Fraction of new traces to sample when OTLP export is enabled. Accepts 0 through 1 and defaults to 0.1.",
    },
    EnvVarDoc {
        name: "ZINDER_OBSERVABILITY__WALLET_RPC_LOG_SAMPLING_RATE",
        toml_path: "observability.wallet_rpc_log_sampling_rate",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Fraction of successful wallet RPCs that log a `wallet_rpc_completed` event with the \
                      method, terminal gRPC code, transport, and duration. Above zero, every call \
                      that ends with another code logs too. Accepts 0 through 1 and defaults to 0, \
                      which logs no wallet RPC. See [Wallet RPC logs](#wallet-rpc-logs).",
    },
];

const NODE_PRIMARY_DOCS: [EnvVarDoc; 22] = node_env_var_docs!(
    env_prefix: "ZINDER_NODE__",
    toml_prefix: "node.",
    rpc_req: Requirement::ConditionalOn(
        "running ingest, light-wallet serving, or lean wallet serving, or using broadcast or fee reads",
    ),
    rpc_desc: "Upstream node JSON-RPC URL. Light-wallet serving forwards transparent \
               address reads, omitted transaction bodies, broadcasts, and fee reads to \
               this node. Query and wallet-mode compatibility use a configured node for \
               broadcasts and verified mined transaction bytes in lean wallet mode. Wallet-mode compatibility also reads the fee. \
               Explorer uses the address \
               for upstream tip observation. See [The node sections](#the-node-sections).",
    idx_desc: "Optional Zebra indexer gRPC endpoint enabling the streaming mempool source \
               and required when `ingest.source = \"zebra-indexer-grpc\"` for binary \
               `GetBlock` block reads. Omit or set to `\"none\"` to fall back to JSON-RPC mempool polling; empty values are rejected. An `https://` URL negotiates TLS, configured by the \
               `ZINDER_NODE__INDEXER_TLS__*` variables; without them the node is verified \
               against the system roots.",
    tls_cert_cond: "indexer client key is configured",
    tls_key_cond: "indexer client certificate is configured",
    tls_ca_path_desc: "Path to the PEM CA bundle that verifies the indexer's server certificate instead of the system roots. Requires an `https://` `ZINDER_NODE__INDEXER_GRPC_ADDR`. Mutually exclusive with `ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM`. Read at startup and whenever an indexer stream reconnects.",
    tls_ca_pem_desc: "Inline PEM CA bundle that verifies the indexer's server certificate instead of the system roots. Requires an `https://` `ZINDER_NODE__INDEXER_GRPC_ADDR`. Mutually exclusive with `ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH`. Redacted in `--print-config` and structured logs.",
    tls_client_cert_path_desc: "Path to the PEM client certificate chain presented to an indexer that requires mutual TLS. Set together with a client private key. Mutually exclusive with `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PEM`.",
    tls_client_cert_pem_desc: "Inline PEM client certificate chain presented to an indexer that requires mutual TLS. Set together with a client private key. Mutually exclusive with `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH`. Redacted in `--print-config` and structured logs.",
    tls_client_key_path_desc: "Path to the PEM private key for the indexer client certificate. The path is shown in `--print-config`; the key is read at startup and whenever an indexer stream reconnects. Mutually exclusive with `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM`.",
    tls_client_key_pem_desc: "Inline PEM private key for the indexer client certificate. Mutually exclusive with `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH`. Redacted in `--print-config` and structured logs.",
    tls_server_name_desc: "Name verified against the indexer's certificate when it differs from the host in `ZINDER_NODE__INDEXER_GRPC_ADDR`.",
    auth_method_desc: "Use `basic` for [independent Zebra containers](../runbooks/deploying-single-volume.md#connect-to-zebra) or `cookie` for a shared cookie file. The default is `none`.",
    auth_user_cond: "ZINDER_NODE__AUTH__METHOD=basic",
    auth_user_desc: "Basic-auth username. Paired with `ZINDER_NODE__AUTH__PASSWORD`.",
    auth_pass_desc: "Basic-auth password. Redacted in `--print-config` and structured logs.",
    auth_cookie_cond: "ZINDER_NODE__AUTH__METHOD=cookie",
    auth_path_desc: "Path to a cookie file. Mutually exclusive with `ZINDER_NODE__AUTH__COOKIE`.",
    auth_cookie_desc: "Inline `username:password` from the node’s cookie. Replace it each time the node rotates the cookie. Omit `ZINDER_NODE__AUTH__PATH`.",
    req_timeout_desc: "Upstream-node JSON-RPC request timeout in seconds. Defaults to 30. With PostgreSQL storage, ingest renews its 30-second writer lease while a request waits. This timeout can therefore be longer than the lease ([PostgreSQL engine](../architecture/storage-backend.md#postgresql-engine)).",
    max_resp_desc: "Maximum JSON-RPC response body size (bytes) accepted from the node. Defaults to 67108864 (64 MiB). This is a ceiling on what Zinder accepts, not a request size: Zebra 8.0.1 and Zakura 1.10.2 refuse responses above 50 MiB by default, and ingest splits a source segment the node refuses.",
    broadcast_desc: "Per-call timeout (seconds) applied only to `sendrawtransaction`. When unset, the global `request_timeout_secs` applies instead. Recommended: 7. With fallback endpoints, a broadcast moves to the next endpoint only after the endpoint's own timeout, so keep it well below wallet request deadlines. Fallback endpoints do not inherit it; set `ZINDER_NODE_FALLBACKS__<N>__BROADCAST_TIMEOUT_SECS` for each.",
    max_conc_desc: "Most JSON-RPC calls the process has in flight to this node at once, from 1 to 1024. Defaults to 64, below Zebra's default limit of 100 JSON-RPC connections, above which Zebra answers HTTP 429. A call beyond the limit waits for a free slot for at most its own timeout. Readiness probes and the post-quantum support probe each use a separate slot. When several Zinder processes share one node, keep their sum below the node's connection limit. Fallback endpoints do not inherit it.",
    health_addr_desc: "URL of the upstream's HTTP `/ready` endpoint. When set, ingest, the wallet-serving readers, and `zinder-explorer-query` poll it as the primary upstream-sync signal; when omitted or set to `\"none\"`, they fall back to `getblockchaininfo.verificationprogress`/`estimatedheight` (empty values are rejected). See [ADR-0009](../adrs/0009-ingest-lifecycle-and-construction.md).",
    health_poll_desc: "Cadence of the upstream-health probe in milliseconds. Defaults to 30000. Must be greater than zero. Query and wallet-serving compatibility use it to verify every broadcast endpoint, `[node]` and each fallback, on first contact and then refresh the node dependency their readiness reports; `zinder-explorer-query` reuses the same cadence for its upstream-observation probe (the one that populates `ExplorerFreshness.chain_view.upstream_tip`).",
    health_vp_desc: "Lower bound on `getblockchaininfo.verificationprogress` below which the fallback path reports `upstream_not_ready`. Defaults to 0.999. Must be in `(0.0, 1.0)`.",
    health_gap_desc: "Block gap between `estimatedheight` and the local tip above which the fallback path reports `upstream_not_ready`. Defaults to 10.",
);

const NODE_FALLBACK_DOCS: [EnvVarDoc; 22] = node_env_var_docs!(
    env_prefix: "ZINDER_NODE_FALLBACKS__<N>__",
    toml_prefix: "node_fallbacks.<N>.",
    rpc_req: Requirement::ConditionalOn("any ZINDER_NODE_FALLBACKS__<N>__* is set"),
    rpc_desc: "JSON-RPC URL of fallback node endpoint `<N>`. Endpoints form one ordered list: `[node]` is position 0 and `[node_fallbacks.N]` is position `N`, starting at 1 with no gap. Every `ZINDER_NODE__*` field has a `ZINDER_NODE_FALLBACKS__<N>__*` counterpart. `zinder-ingest` switches to a fallback when its active endpoint fails. `zinder-query` and wallet-mode `zinder-lightwalletd` broadcast, and compatibility reads the recommended fee, through the next verified endpoint when one is unreachable. `zinder-explorer-query` validates the list and reads only `[node]`.",
    idx_desc: "Same as `ZINDER_NODE__INDEXER_GRPC_ADDR`, for fallback endpoint `<N>`. After a switch, ingest follows the mempool of the new endpoint through it.",
    tls_cert_cond: "fallback indexer client key is configured",
    tls_key_cond: "fallback indexer client certificate is configured",
    tls_ca_path_desc: "Same as `ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH`, for fallback endpoint `<N>`.",
    tls_ca_pem_desc: "Same as `ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM`, for fallback endpoint `<N>`.",
    tls_client_cert_path_desc: "Same as `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH`, for fallback endpoint `<N>`.",
    tls_client_cert_pem_desc: "Same as `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PEM`, for fallback endpoint `<N>`.",
    tls_client_key_path_desc: "Same as `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH`, for fallback endpoint `<N>`.",
    tls_client_key_pem_desc: "Same as `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM`, for fallback endpoint `<N>`.",
    tls_server_name_desc: "Same as `ZINDER_NODE__INDEXER_TLS__SERVER_NAME`, for fallback endpoint `<N>`.",
    auth_method_desc: "Same as `ZINDER_NODE__AUTH__METHOD`, for fallback endpoint `<N>`.",
    auth_user_cond: "ZINDER_NODE_FALLBACKS__<N>__AUTH__METHOD=basic",
    auth_user_desc: "Same as `ZINDER_NODE__AUTH__USERNAME`, for fallback endpoint `<N>`.",
    auth_pass_desc: "Same as `ZINDER_NODE__AUTH__PASSWORD`, for fallback endpoint `<N>`. Redacted in `--print-config` and structured logs.",
    auth_cookie_cond: "ZINDER_NODE_FALLBACKS__<N>__AUTH__METHOD=cookie",
    auth_path_desc: "Same as `ZINDER_NODE__AUTH__PATH`, for fallback endpoint `<N>`.",
    auth_cookie_desc: "Same as `ZINDER_NODE__AUTH__COOKIE`, for fallback endpoint `<N>`. Redacted in `--print-config` and structured logs.",
    req_timeout_desc: "Same as `ZINDER_NODE__REQUEST_TIMEOUT_SECS`, for fallback endpoint `<N>`.",
    max_resp_desc: "Same as `ZINDER_NODE__MAX_RESPONSE_BYTES`, for fallback endpoint `<N>`.",
    broadcast_desc: "Same as `ZINDER_NODE__BROADCAST_TIMEOUT_SECS`, for fallback endpoint `<N>`. It is not inherited from `[node]`: when unset, this endpoint's own `request_timeout_secs` applies. Recommended: 7.",
    max_conc_desc: "Same as `ZINDER_NODE__MAX_CONCURRENT_REQUESTS`, for fallback endpoint `<N>`. It is not inherited from `[node]`: when unset, the default of 64 applies.",
    health_addr_desc: "Same as `ZINDER_NODE__HEALTH__ADDR`, for fallback endpoint `<N>`.",
    health_poll_desc: "Same as `ZINDER_NODE__HEALTH__POLL_INTERVAL_MS`, for fallback endpoint `<N>`, in ingest. Query and wallet-serving compatibility ignore it and verify and observe every endpoint on `ZINDER_NODE__HEALTH__POLL_INTERVAL_MS`.",
    health_vp_desc: "Same as `ZINDER_NODE__HEALTH__VERIFICATION_PROGRESS_FLOOR`, for fallback endpoint `<N>`.",
    health_gap_desc: "Same as `ZINDER_NODE__HEALTH__ESTIMATED_GAP_FLOOR_BLOCKS`, for fallback endpoint `<N>`.",
);

const BINDING_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_OPS__LISTEN_ADDR",
        toml_path: "ops.listen_addr",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
            "zinder-cipherscan",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Listen address for the operational HTTP endpoint \
                      (`/healthz`, `/readyz`, `/metrics`). Defaults to a per-service \
                      loopback address (`127.0.0.1:9105` ingest, `9110` projector, `9111` materializer, `9106` query, \
                      `9107` compat, `9069` explorer, `9108` cipherscan). Set to `\"none\"` to \
                      disable the endpoint entirely; empty values are rejected.",
    },
    EnvVarDoc {
        name: "ZINDER_SECURITY__ALLOW_PUBLIC_BIND",
        toml_path: "security.allow_public_bind",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
            "zinder-cipherscan",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Permits plaintext serving and operational surfaces to bind a public or \
                      unspecified (`0.0.0.0`, `::`) address. Defaults to `false`. Public gRPC listeners \
                      with built-in TLS are exempt. Allow public plaintext binds only on a network \
                      that restricts access to your proxy.",
    },
];

const CONTROLS_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__LISTEN_ADDR",
        toml_path: "ingest_control.listen_addr",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Listen address of the private IngestControl gRPC endpoint. Localhost-only \
                      by default; cross-host deployments must add bearer-token auth per ADR-0011. \
                      Set to `\"none\"` to disable the endpoint for diagnostic one-shot runs \
                      (such as `--target-height` pre-seed); empty values are rejected.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__ADDR",
        toml_path: "ingest_control.addr",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "URL of the colocated IngestControl writer (`http://host:port`). Readers \
                      use it for tip-change subscriptions, mempool reads, and writer-status \
                      lookups. Defaults to `http://127.0.0.1:9100`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__BEARER_TOKEN_PATH",
        toml_path: "ingest_control.bearer_token_path",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::ConditionalOn("ingest enforces auth"),
        sensitive: false,
        description: "Path to the shared-secret bearer token the IngestControl endpoint enforces on every request (ADR-0011). Mutually exclusive with `ZINDER_INGEST_CONTROL__BEARER_TOKEN`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__BEARER_TOKEN",
        toml_path: "ingest_control.bearer_token",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::ConditionalOn("ingest enforces auth"),
        sensitive: true,
        description: "Inline shared-secret bearer token the IngestControl endpoint enforces on every request (ADR-0011). Mutually exclusive with `ZINDER_INGEST_CONTROL__BEARER_TOKEN_PATH`. Redacted in `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__CHECKPOINT_STAGING_ROOT",
        toml_path: "ingest_control.checkpoint_staging_root",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Directory containing freshly prepared state-bundle candidate directories. \
                      CanonicalControl accepts only an opaque candidate id and creates its \
                      canonical checkpoint at `<root>/<candidate-id>/canonical.rocksdb`; \
                      production mounts this path from a dedicated staging volume into ingest \
                      and projector only, never query or compatibility. Defaults to \
                      `<storage.data_dir>/checkpoints` when `storage.data_dir` is set, or \
                      `/var/lib/zinder/checkpoints`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN_PATH",
        toml_path: "ingest_control.checkpoint_bearer_token_path",
        used_by: &["zinder-ingest"],
        requirement: Requirement::ConditionalOn("canonical checkpoint capture is enabled"),
        sensitive: false,
        description: "Path to the separate method-level token required by CanonicalControl.CreateOwnerCheckpoint and ReadmitOwnerCheckpoint. Mutually exclusive with `ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN",
        toml_path: "ingest_control.checkpoint_bearer_token",
        used_by: &["zinder-ingest"],
        requirement: Requirement::ConditionalOn("canonical checkpoint capture is enabled"),
        sensitive: true,
        description: "Inline separate method-level token required by CanonicalControl.CreateOwnerCheckpoint and ReadmitOwnerCheckpoint. Mutually exclusive with `ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN_PATH`. Redacted in `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR",
        toml_path: "projector_control.listen_addr",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Loopback-only private ProjectorControl gRPC endpoint for coherent capture. \
                      Omit or set to `\"none\"` to disable it (empty values are rejected); an enabled endpoint requires \
                      projector_control.bearer_token_path or projector_control.bearer_token.",
    },
    EnvVarDoc {
        name: "ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH",
        toml_path: "projector_control.bearer_token_path",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::ConditionalOn("projector control is enabled"),
        sensitive: false,
        description: "Path to the token required by ProjectorControl and presented as the canonical checkpoint capability. Mutually exclusive with `ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN`.",
    },
    EnvVarDoc {
        name: "ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN",
        toml_path: "projector_control.bearer_token",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::ConditionalOn("projector control is enabled"),
        sensitive: true,
        description: "Inline token required by ProjectorControl and presented as the canonical checkpoint capability. Mutually exclusive with `ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH`. Redacted in `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_PROJECTOR_CONTROL__CHECKPOINT_STAGING_ROOT",
        toml_path: "projector_control.checkpoint_staging_root",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Shared candidate root whose realpath must match \
                      ingest_control.checkpoint_staging_root (defaults to \
                      `<storage.data_dir>/checkpoints` when `storage.data_dir` is set, or \
                      `/var/lib/zinder/checkpoints`). The projector sends only a SHA-256 \
                      root binding to canonical control, never a path.",
    },
];

const STORE_PATHS_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_STORAGE__PATH",
        toml_path: "storage.path",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Canonical RocksDB store directory. Defaults to `<storage.data_dir>/canonical` or `/var/lib/zinder/canonical`; query and lightwalletd require it when explicit storage paths omit it. Ingest writes the primary store here; the materializer writes and Explorer reads the materialized-view store in the `materialized-views` subdirectory of this directory; projector, the materializer, query, lightwalletd, and Explorer open the canonical store as a secondary.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SECONDARY_PATH",
        toml_path: "storage.secondary_path",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Process-unique RocksDB secondary metadata directory. With `storage.data_dir` set, defaults to `<data_dir>/canonical-secondary/<service>` (`<service>` is `wallet-projector`, `explorer-materializer`, `query`, or `lightwalletd`), or `<data_dir>/explorer` for Explorer. Without it, query and lightwalletd default to `/var/lib/zinder/canonical-secondary/<service>` when all storage paths are omitted and require it when explicit storage paths omit it; projector defaults to `/var/lib/zinder/wallet-projector/canonical-secondary`, the materializer to `/var/lib/zinder/canonical-secondary/explorer-materializer`, and Explorer to `/var/lib/zinder/explorer/secondary`. Explorer creates the directory, including missing parents, once a canonical store exists. Under `zinder serve` and `zinder index`, a set value is a base directory and each role uses its own subdirectory of it. With `storage.path` set and this unset, the roles use subdirectories of `.secondaries` beside `storage.path`. Never share this path across reader processes.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__INITIAL_CATCHUP_TIMEOUT_MS",
        toml_path: "storage.initial_catchup_timeout_ms",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Longest one startup convergence round runs. A wallet-serving reader that \
                      has not published its first serving pair, or a light-wallet reader that \
                      has not published its first generation, starts another round and waits \
                      without listening. Defaults to 30000.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS",
        toml_path: "storage.secondary_catchup_interval_ms",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Cadence of RocksDB secondary catchup or PostgreSQL reader tip refresh \
                      ticks in milliseconds. A RocksDB `zinder-lightwalletd` reader also \
                      catches up as soon as ingest control announces a commit, so for it the tick \
                      is the fallback. Defaults to 1000 for RocksDB and 250 for PostgreSQL. Must \
                      be greater than zero.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SECONDARY_REPLICA_LAG_THRESHOLD_CHAIN_EPOCHS",
        toml_path: "storage.secondary_replica_lag_threshold_chain_epochs",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Chain epochs the secondary may trail the primary before `/readyz` reports \
                      replica lag. Defaults to 4.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS",
        toml_path: "storage.serving_pair_staleness_ceiling_ms",
        used_by: &[
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "For RocksDB wallet readers and PostgreSQL Explorer, the longest the \
                      reader admits traffic after the last writer attestation. RocksDB wallet \
                      readers refresh at least every half ceiling. For PostgreSQL light-wallet \
                      serving, an expired writer lease at or beyond this ceiling reports \
                      degraded writer status while committed reads remain ready. Defaults to \
                      300000 milliseconds. Must be greater than zero.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__PATH",
        toml_path: "wallet.path",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Wallet-projection RocksDB primary path. Defaults to `<storage.data_dir>/wallet` or `/var/lib/zinder/wallet` unless explicit storage paths omit it; the projector owns it as primary writer and serving runtimes open it as read-only secondary.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__SECONDARY_PATH",
        toml_path: "wallet.secondary_path",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Wallet-serving reader root for immutable wallet-secondary generations. Defaults to `<storage.data_dir>/wallet-secondary/<service>` or `/var/lib/zinder/wallet-secondary/<service>` when all storage paths are omitted; required when explicit storage paths omit it. Must be distinct from every primary and canonical-secondary path.",
    },
];

const WALLET_ROCKSDB_DOCS: [EnvVarDoc; 8] = rocksdb_env_var_docs!(
    env_prefix: "ZINDER_WALLET__ROCKSDB__",
    toml_prefix: "wallet.rocksdb.",
    used_by: &[
        "zinder-wallet-projector",
        "zinder-query",
        "zinder-lightwalletd",
    ],
    block_cache: "Wallet-projection RocksDB block cache budget in bytes. Defaults to 268435456 \
                  for the writer and 67108864 for the wallet-serving reader. In zinder-query \
                  and zinder-lightwalletd, one cache of this size serves every wallet \
                  secondary generation of the process.",
    max_wal: "Wallet-projection RocksDB live WAL ceiling in bytes. Defaults to 33554432 \
              for the writer and 16777216 for the wallet-serving reader.",
    max_open_files: "Wallet-projection RocksDB open SST file cap. Defaults to 512 for the writer \
                     and 1024 for the wallet-serving reader.",
    write_buffer: "Wallet-projection RocksDB per-column-family write buffer size. Defaults to \
                   16777216 for the writer and 4194304 for the wallet-serving reader.",
    max_write_buffer_count: "Wallet-projection RocksDB mutable plus immutable write buffer count. Defaults \
                             to 4 for the writer and 2 for the wallet-serving reader.",
    max_background_jobs: "Wallet-projection primary-writer RocksDB background job cap shared by flush \
                          and compaction work. Defaults to 2 and is not applied to secondary opens, \
                          including wallet-serving readers.",
    memtable_budget: "Wallet-projection RocksDB total memtable budget across column families. \
                      Defaults to 536870912 for the writer and 16777216 for a wallet-serving \
                      reader.",
    statistics_level: "Wallet-projection RocksDB statistics collection gate: `off`, `tickers`, or \
                       `full`. Defaults to `tickers`.",
);

const CANONICAL_ROCKSDB_DOCS: [EnvVarDoc; 8] = rocksdb_env_var_docs!(
    env_prefix: "ZINDER_STORAGE__CANONICAL__ROCKSDB__",
    toml_prefix: "storage.canonical.rocksdb.",
    used_by: &[
        "zinder-ingest",
        "zinder-wallet-projector",
        "zinder-explorer-views",
        "zinder-query",
        "zinder-lightwalletd",
        "zinder-explorer-query",
    ],
    block_cache: "Canonical-store RocksDB block cache budget in bytes. Defaults to 536870912 \
                  for writers. Readers default to one eighth of the detected cgroup memory \
                  limit, clamped between 134217728 and 536870912, and to 134217728 without \
                  a limit. In zinder-query and zinder-lightwalletd, one cache of this \
                  size serves every canonical secondary generation of the process.",
    max_wal: "Canonical-store RocksDB live WAL ceiling in bytes. Defaults to 268435456 \
              for writers and 33554432 for readers.",
    max_open_files: "Canonical-store RocksDB open SST file cap. Defaults to 512 for writers. \
                     Readers default to 1024 to 2048 based on the detected container memory limit, \
                     or 2048 without a limit.",
    write_buffer: "Canonical-store per-column-family RocksDB write buffer size. Defaults to \
                   16777216 for writers and 8388608 for readers.",
    max_write_buffer_count: "Canonical-store per-column-family mutable plus immutable RocksDB write \
                             buffer count. Defaults to 2.",
    max_background_jobs: "Canonical-store primary-writer RocksDB background job cap shared by flush \
                          and compaction work. Defaults to 2 and is not applied to secondary opens.",
    memtable_budget: "Canonical-store total RocksDB memtable budget across column families. \
                      Defaults to 268435456 for writers and 16777216 for readers.",
    statistics_level: "Canonical-store RocksDB statistics collection gate: `off`, `tickers`, or \
                       `full`. Defaults to `tickers`.",
);

const QUERY_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_QUERY__LISTEN_ADDR",
        toml_path: "query.listen_addr",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Listen address for the native gRPC endpoint that serves `ChainIndex` and \
                      `WalletIndex`. Defaults to `127.0.0.1:9102`.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__GRPC_WEB",
        toml_path: "query.grpc_web",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the native query listener accepts gRPC-Web over HTTP/1.1 and HTTP/2 for \
                      its own services and `grpc.health.v1.Health`. Defaults to `true`; set \
                      `false` to serve native HTTP/2 gRPC only. See [Browser access](#browser-access).",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__CORS_ORIGINS",
        toml_path: "query.cors_origins",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Browser origins granted CORS access to gRPC-Web on the native query listener. \
                      Use comma-separated HTTP or HTTPS origins in the environment, or an array in \
                      TOML, or `*` alone for every origin. Omit or set to `\"none\"` (or `[]` in \
                      TOML) to grant no origin (the default); empty environment values are \
                      rejected. See [Browser access](#browser-access).",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__RESPONSE_COMPRESSION",
        toml_path: "query.response_compression",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Response encodings the native query listener may send to clients that accept \
                      them: `zstd`, `gzip`, or both. Use a comma-separated list in the \
                      environment, or an array in TOML. Omit or set to `\"none\"` (or `[]` in \
                      TOML) to send every response uncompressed (the default); empty environment \
                      values are rejected. Compression costs server CPU on every response. See \
                      [Response compression](#response-compression).",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__PUBLIC_STATUS",
        toml_path: "query.public_status",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the native query listener also answers `GET /status` with the same \
                      JSON as the operational endpoint, over HTTP/1.1 and HTTP/2, for a platform \
                      that exposes one port. No other operational route becomes public. Defaults \
                      to false. See [Public status and reflection](#public-status-and-reflection).",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__GRPC_REFLECTION",
        toml_path: "query.grpc_reflection",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the native query listener serves gRPC reflection v1 and v1alpha. Defaults \
                      to `true`; set `false` to stop clients from discovering the schema through \
                      the listener. See [Public status and reflection](#public-status-and-reflection).",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__REORG_WINDOW_BLOCKS",
        toml_path: "query.reorg_window_blocks",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "The native query reader requires a positive reorg window that exactly \
                      matches the canonical store on both RocksDB and PostgreSQL. `ServerInfo` \
                      reports the admitted window. The default is 1000. With the `light-wallet` \
                      profile, `zinder serve` inherits `lightwalletd.reorg_window_blocks` when you \
                      omit the query setting. A standalone `zinder run query` uses its own \
                      setting.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__PAIR_CONVERGENCE_ATTEMPTS",
        toml_path: "query.pair_convergence_attempts",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum bounded attempts to converge and admit native query's canonical \
                      and wallet secondary pair. Must be in 1..=64; defaults to 12.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__EPOCH_PIN_RETENTION_SECONDS",
        toml_path: "query.epoch_pin_retention_seconds",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Seconds an exposed epoch can still answer pins after replacement. Must be in 60..=300. Defaults to 60. A longer window can delay publication when all four serving generation slots are occupied.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__TREE_STATE_REPLAY_WAIT_MS",
        toml_path: "query.tree_state_replay_wait_ms",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Milliseconds a tree-state rebuild waits for a rebuild slot before it is \
                      refused with `TREE_STATE_REPLAY_LIMIT_REACHED`. Must be in 0..=5000; 0 \
                      refuses at once; defaults to 2000.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__TREE_STATE_REPLAY_WAITERS_PER_SLOT",
        toml_path: "query.tree_state_replay_waiters_per_slot",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Tree-state rebuilds that may wait for each rebuild slot; a rebuild that \
                      finds every waiting place taken is refused at once with \
                      `TREE_STATE_REPLAY_LIMIT_REACHED`. Must be in 1..=256; defaults to 64, \
                      enough for one slot to serve its waiters at a 30 ms rebuild within the \
                      default 2-second wait.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__FORWARDED_READ_MAX_CONCURRENT",
        toml_path: "query.forwarded_read_max_concurrent",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Node calls that reads of mined transaction bodies forwarded to `[node]` run at once, per \
                      process, when the store omits the bodies. Transaction lookups reserve 3/8 \
                      of the slots and hold at most 3/4. Must be in 1..=256; defaults to 32, \
                      below Zebra's default limit of 100 JSON-RPC connections.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__FORWARDED_READ_WAIT_MS",
        toml_path: "query.forwarded_read_wait_ms",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Milliseconds a forwarded transaction read waits for a node-call slot before it is \
                      refused with `FORWARDED_READ_LIMIT_REACHED`. Must be in 0..=30000; 0 \
                      refuses at once when every slot is taken; defaults to 10000.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__FORWARDED_READ_WAITERS_PER_SLOT",
        toml_path: "query.forwarded_read_waiters_per_slot",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Forwarded reads that may wait for each node-call slot of their kind's cap; a read \
                      that finds every waiting place taken is refused at once with \
                      `FORWARDED_READ_LIMIT_REACHED`. Must be in 1..=256; defaults to 64.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__FORWARDED_TRANSACTION_CACHE_BYTES",
        toml_path: "query.forwarded_transaction_cache_bytes",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Bytes of verified mined transaction bodies kept after they are read from the node, \
                      evicted least recently used first. Must be in 0..=1073741824; 0 disables \
                      the cache; defaults to 67108864 (64 MiB).",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS",
        toml_path: "query.proxy_protocol_trusted_cidrs",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Comma-separated CIDRs for trusted TCP proxies. Requires a PROXY v1 or v2 preface on every connection. Disabled when omitted or set to `\"none\"`; empty values are rejected.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__RANGE_ADMISSION__MAX_STREAMS_PER_CLIENT",
        toml_path: "query.range_admission.max_streams_per_client",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum concurrent block-range calls per client, including calls waiting to start and open `FollowBlocks` streams. Must be greater than zero. Defaults to 4.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__RANGE_ADMISSION__CLIENT_KEY",
        toml_path: "query.range_admission.client_key",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Quota key for block-range calls. Use `connection` for IP and port, or `subnet` to group IPv4 /32 and IPv6 /64. Defaults to `connection`.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__RANGE_ADMISSION__MAX_SCHEDULING_DELAY_MS",
        toml_path: "query.range_admission.max_scheduling_delay_ms",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Scheduling delay in milliseconds that triggers refusal of new block-range calls. Must be greater than zero. Disabled when omitted.",
    },
    EnvVarDoc {
        name: "ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS",
        toml_path: "query.trust_proxy_client_address",
        used_by: &["zinder-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Counts each native query request against the client connection that a \
                      reverse proxy names in the `x-zinder-client-address` header, instead of \
                      the proxy's own connection, when the receive limit picks which client to \
                      refuse. Set it only when clients reach the listener solely through a \
                      proxy that replaces the header. Defaults to false.",
    },
];

const LIGHTWALLETD_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__LISTEN_ADDR",
        toml_path: "lightwalletd.listen_addr",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Listen address for the lightwalletd-compatible gRPC endpoint. Defaults to \
                      `127.0.0.1:9067`.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__GRPC_CLOSE_TIMEOUT_MS",
        toml_path: "lightwalletd.grpc_close_timeout_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Time for the lightwalletd listener to send final statuses and close \
                      connections after the drain timeout, in milliseconds. Defaults to 2000. \
                      Must be greater than zero.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__GRPC_DRAIN_TIMEOUT_MS",
        toml_path: "lightwalletd.grpc_drain_timeout_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Time for open lightwalletd gRPC calls to finish during shutdown, in \
                      milliseconds. Defaults to 10000. Must be greater than zero.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__GRPC_WEB",
        toml_path: "lightwalletd.grpc_web",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the CompactTxStreamer listener accepts gRPC-Web over HTTP/1.1 and HTTP/2 for \
                      its own service and `grpc.health.v1.Health`. Defaults to `true`; set \
                      `false` to serve native HTTP/2 gRPC only. See [Browser access](#browser-access).",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__CORS_ORIGINS",
        toml_path: "lightwalletd.cors_origins",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Browser origins granted CORS access to gRPC-Web on the CompactTxStreamer listener. \
                      Use comma-separated HTTP or HTTPS origins in the environment, or an array in \
                      TOML, or `*` alone for every origin. Omit or set to `\"none\"` (or `[]` in \
                      TOML) to grant no origin (the default); empty environment values are \
                      rejected. See [Browser access](#browser-access).",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__RESPONSE_COMPRESSION",
        toml_path: "lightwalletd.response_compression",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Response encodings the lightwalletd-compatible listener may send to clients that accept \
                      them: `zstd`, `gzip`, or both. Use a comma-separated list in the \
                      environment, or an array in TOML. Omit or set to `\"none\"` (or `[]` in \
                      TOML) to send every response uncompressed (the default); empty environment \
                      values are rejected. Compression costs server CPU on every response. See \
                      [Response compression](#response-compression).",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__PUBLIC_STATUS",
        toml_path: "lightwalletd.public_status",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the CompactTxStreamer listener also answers `GET /status` with the same JSON \
                      as the operational endpoint, over HTTP/1.1 and HTTP/2, for a platform that \
                      exposes one port. No other operational route becomes public. Defaults to \
                      false. See [Public status and reflection](#public-status-and-reflection).",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__GRPC_REFLECTION",
        toml_path: "lightwalletd.grpc_reflection",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the CompactTxStreamer listener serves gRPC reflection v1 and v1alpha. Defaults \
                      to `true`; set `false` to stop clients from discovering the schema through \
                      the listener. See [Public status and reflection](#public-status-and-reflection).",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__SERVING",
        toml_path: "lightwalletd.serving",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Accepts `wallet` or `light-wallet`. Defaults to `wallet` without a profile. \
                      Prefer `deployment.preset = \"light-wallet\"` for a coordinated deployment.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__REORG_WINDOW_BLOCKS",
        toml_path: "lightwalletd.reorg_window_blocks",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Exact canonical replacement-depth identity expected by compatibility. Must \
                      be greater than zero and match the canonical writer. Defaults to 1000.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__PAIR_CONVERGENCE_ATTEMPTS",
        toml_path: "lightwalletd.pair_convergence_attempts",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum bounded attempts to converge and admit compatibility's \
                      wallet-serving pair or light-wallet canonical secondary. Must be in \
                      1..=64; defaults to 12.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__MAX_CONCURRENT_BLOCK_RANGE_STREAMS",
        toml_path: "lightwalletd.max_concurrent_block_range_streams",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum concurrent `GetBlockRange` and `GetBlockRangeNullifiers` \
                      streams the compatibility server serves. A valid request past the limit \
                      waits in a bounded queue of up to three times this limit (300 waiters by \
                      default, holding no chunk buffers) for up to 10 seconds for a slot, then \
                      fails with `UNAVAILABLE`. Raise this setting (for example to 200) on \
                      higher-concurrency public endpoints when memory allows and slot wait or \
                      refusal metrics rise. Must be in 1..=65536; defaults to 100.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__TREE_STATE_REPLAY_WAIT_MS",
        toml_path: "lightwalletd.tree_state_replay_wait_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Milliseconds a lightwalletd `GetTreeState` rebuild waits for admission before refusal \
                      with `UNAVAILABLE`. Accepts 0 to 5000 and defaults to 2000. A value of 0 refuses \
                      immediately when no slot is free. See [RPC wait budgets](lightwalletd-compatibility.md#rpc-wait-budgets) \
                      for PostgreSQL and unary deadlines.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__TREE_STATE_REPLAY_WAITERS_PER_SLOT",
        toml_path: "lightwalletd.tree_state_replay_waiters_per_slot",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Number of lightwalletd `GetTreeState` rebuilds that may wait for each rebuild \
                      slot. A rebuild that finds every waiting place taken fails at once with \
                      `UNAVAILABLE`. Applies to wallet and light-wallet serving. Accepts 1 to 256 and defaults to 64.",
    },
];

const FORWARDED_READS_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_READ_MAX_CONCURRENT",
        toml_path: "lightwalletd.forwarded_read_max_concurrent",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Node calls that wallet reads forwarded to `[node]` run at once, per process: mined \
                      transaction bodies the store omits and, in light-wallet serving, address \
                      UTXO and history lookups. Each kind reserves a share and the rest is \
                      shared. Applies to wallet and light-wallet serving. Accepts 1 to 256 and defaults to 32.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_READ_WAIT_MS",
        toml_path: "lightwalletd.forwarded_read_wait_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum wait in milliseconds for a forwarded read slot in wallet and light-wallet serving. \
                      Forwarded `GetAddressUtxos` and `GetTaddressBalance` share this wait with tip catch-up. \
                      A shorter unary deadline reduces the available time. Accepts 0 to 30000 and defaults to 8000. \
                      A value of 0 returns `UNAVAILABLE` immediately when every slot is taken.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_READ_WAITERS_PER_SLOT",
        toml_path: "lightwalletd.forwarded_read_waiters_per_slot",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Forwarded reads that may wait for each node-call slot of their kind's cap. A read \
                      that finds every waiting place taken fails at once with `UNAVAILABLE`. \
                      Applies to wallet and light-wallet serving. Accepts 1 to 256 and defaults to 64.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_TRANSACTION_CACHE_BYTES",
        toml_path: "lightwalletd.forwarded_transaction_cache_bytes",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Bytes of verified mined transaction bodies kept after they are read from the node, \
                      shared by `GetTransaction` and address history. Applies to wallet and \
                      light-wallet serving. Accepts 0 to \
                      1073741824 and defaults to 67108864 (64 MiB). A value of 0 disables the \
                      cache.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT",
        toml_path: "lightwalletd.forwarded_utxo_response_max_concurrent",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Light-wallet `GetAddressUtxos` and `GetAddressUtxosStream` responses held at \
                      once. A request holds its slot from admission until its last row is sent, including through its node calls. Each decoded body \
                      keeps at most 52 MiB, so held bodies keep at most this value times 52 MiB; \
                      node replies being decoded are bounded by the node-call budget. Accepts 1 \
                      to 2048 and defaults to 48.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_UTXO_RESPONSE_MAX_WAITERS",
        toml_path: "lightwalletd.forwarded_utxo_response_max_waiters",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Light-wallet UTXO requests that may wait for a response slot. A request that \
                      finds every waiting place taken fails at once with `UNAVAILABLE`. Accepts 0 \
                      to 2048 and defaults to 1024, a waiting place for each request when 512 \
                      wallets each open two UTXO requests at once.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_HISTORY_STREAM_MAX_CONCURRENT",
        toml_path: "lightwalletd.forwarded_history_stream_max_concurrent",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Light-wallet `GetTaddressTxids` and `GetTaddressTransactions` streams open at \
                      once. Accepts 1 to 1024 and defaults to 32.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__FORWARDED_HISTORY_STREAM_MAX_WAITERS",
        toml_path: "lightwalletd.forwarded_history_stream_max_waiters",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Light-wallet address-history requests that may wait for a stream slot. A \
                      request that finds every waiting place taken fails at once with \
                      `UNAVAILABLE`. Accepts 0 to 2048 and defaults to 1024, a waiting place for \
                      each request when 512 wallets each open two history streams at once.",
    },
];

const TIP_AND_ADMISSION_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__STALE_TIP_LIMIT_MS",
        toml_path: "lightwalletd.stale_tip_limit_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Milliseconds the served tip may age, counted from its block time or \
                      from when the process first served it, whichever is earlier, while the \
                      writer cannot vouch for it because its node is unreachable, behind the \
                      network, or ahead of the writer, \
                      before lightwalletd \
                      `GetLatestBlock` and `GetLightdInfo` fail with `UNAVAILABLE`, so wallets \
                      stop building transactions on a stale tip. A tip the node still reports \
                      is never refused. 0 disables it; otherwise at least 300000. Defaults to \
                      1500000 (25 minutes).",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__TIP_WAIT_MS",
        toml_path: "lightwalletd.tip_wait_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Milliseconds a height-selected lightwalletd block read, or a light-wallet forwarded UTXO or balance read whose node answered ahead of the served tip, waits for a height just past the visible tip before continuing or failing. Applies to `GetBlock`, `GetBlockNullifiers`, `GetBlockRange`, `GetBlockRangeNullifiers`, the encoded block range methods, `GetTreeState` by height (wallet and light-wallet serving), and forwarded `GetAddressUtxos`, `GetAddressUtxosStream`, `GetTaddressBalance`, and `GetTaddressBalanceStream` (light-wallet serving). Applies to both serving modes. Also bounds [`GetTransaction` epoch recovery](lightwalletd-compatibility.md#gettransaction) in wallet and light-wallet serving. Also bounds the wait to [repeat a read whose tip a reorg replaced](lightwalletd-compatibility.md#reads-across-a-reorg). The worst delay before a block-range response's headers is this wait plus the existing 10-second block-range admission wait, and twice that when a reorg replaces the tip in between. A value of 0 disables the wait. A nonzero value must be at least twice `storage.secondary_catchup_interval_ms`. There is no upper bound. Defaults to 3000, which is provisional pending cross-region skew measurement.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__TIP_WAIT_MAX_BLOCKS",
        toml_path: "lightwalletd.tip_wait_max_blocks",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Furthest past the visible tip, in blocks, that a read may name or observe and still wait for the tip. A read naming or observing a height further ahead runs or refuses at once. Applies to both serving modes. Must be at least 1, with no upper bound. Defaults to 2.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__TIP_WAIT_MAX_WAITERS",
        toml_path: "lightwalletd.tip_wait_max_waiters",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Most lightwalletd reads that may wait for a tip or writer epoch at once. A read that finds every waiting place taken is refused at once with `UNAVAILABLE`. Applies to both serving modes. Must be at least 1. Defaults to 256.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__DONATION_ADDRESS",
        toml_path: "lightwalletd.donation_address",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Operator donation Unified Address returned in `GetLightdInfo.donationAddress`. Use an address for the configured network with at most 255 characters. Omit or set to `none` to disable. The role flag `--donation-address` also accepts an empty string. Empty environment values are rejected.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__PING_VERY_INSECURE",
        toml_path: "lightwalletd.ping_very_insecure",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Answers the lightwalletd `Ping` load-testing RPC, as \
                      `lightwalletd --ping-very-insecure` does. Each call holds a server task \
                      for as long as the client asks, so enable it only on a server you are \
                      load testing. Defaults to false, which refuses `Ping` with \
                      `FAILED_PRECONDITION`.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__PROXY_PROTOCOL_TRUSTED_CIDRS",
        toml_path: "lightwalletd.proxy_protocol_trusted_cidrs",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Comma-separated CIDRs for trusted TCP proxies. Requires a PROXY v1 or v2 preface on every connection. Disabled when omitted or set to `\"none\"`; empty values are rejected.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__MAX_STREAMS_PER_CLIENT",
        toml_path: "lightwalletd.range_admission.max_streams_per_client",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum concurrent block-range calls per client, including calls waiting to start. Must be greater than zero. Defaults to 16.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__CLIENT_KEY",
        toml_path: "lightwalletd.range_admission.client_key",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Quota key for block-range calls. Use `connection` for IP and port, or `subnet` to group IPv4 /32 and IPv6 /64. Defaults to `connection`.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__MAX_SCHEDULING_DELAY_MS",
        toml_path: "lightwalletd.range_admission.max_scheduling_delay_ms",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Scheduling delay in milliseconds that triggers refusal of new block-range calls. Must be greater than zero. Disabled when omitted.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__TRUSTED_AGGREGATOR_CIDRS",
        toml_path: "lightwalletd.range_admission.trusted_aggregator_cidrs",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Comma-separated CIDRs of trusted aggregators, such as an Oblivious HTTP \
                      gateway, that carry many wallets over a few connections. Their block-range \
                      calls skip the per-client limit and count only against process-wide limits. \
                      Matches the connection's address, or the address in a PROXY preface, never \
                      a forwarding header. Rejected with `lightwalletd.tls` or \
                      `lightwalletd.trust_proxy_client_address`. Disabled when omitted or set to \
                      `\"none\"`; empty values are rejected.",
    },
    EnvVarDoc {
        name: "ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS",
        toml_path: "lightwalletd.trust_proxy_client_address",
        used_by: &["zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Counts each lightwalletd-compatible request against the client connection that a \
                      reverse proxy names in the `x-zinder-client-address` header, instead of \
                      the proxy's own connection, when the receive limit picks which client to \
                      refuse. Set it only when clients reach the listener solely through a \
                      proxy that replaces the header. Defaults to false.",
    },
];

const MATERIALIZED_VIEWS_ROCKSDB_DOCS: [EnvVarDoc; 8] = rocksdb_env_var_docs!(
    env_prefix: "ZINDER_STORAGE__MATERIALIZED_VIEWS__ROCKSDB__",
    toml_prefix: "storage.materialized_views.rocksdb.",
    used_by: &["zinder-explorer-views", "zinder-explorer-query"],
    block_cache: "Materialized-view store RocksDB block cache budget in bytes. Defaults to \
                  268435456 for writers and 67108864 for readers.",
    max_wal: "Materialized-view store RocksDB live WAL ceiling in bytes. Defaults to \
              268435456 for writers and 16777216 for readers.",
    max_open_files: "Materialized-view store RocksDB open SST file cap. Defaults to 512 for \
                     writers and 64 for readers.",
    write_buffer: "Materialized-view store per-column-family RocksDB write buffer size. \
                   Defaults to 16777216 for writers and 4194304 for readers.",
    max_write_buffer_count: "Materialized-view store per-column-family mutable plus immutable RocksDB write \
                             buffer count. Defaults to 4 for writers and 2 for readers.",
    max_background_jobs: "Materialized-view store primary-writer RocksDB background job cap shared by \
                          flush and compaction work. Defaults to 2 and is not applied to secondary \
                          opens, including `zinder-explorer-query`.",
    memtable_budget: "Materialized-view store total RocksDB memtable budget across column families. \
                      Defaults to 536870912 for writers and 16777216 for readers.",
    statistics_level: "Materialized-view store RocksDB statistics collection gate: `off`, `tickers`, or `full`. \
                       Defaults to `tickers`.",
);

const HISTORY_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_INGEST__SOURCE",
        toml_path: "ingest.source",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Required,
        sensitive: false,
        description: "Source-adapter selector (`\"zebra-json-rpc\"` or `\"zebra-indexer-grpc\"`; \
                      default `\"zebra-json-rpc\"`). Lives on `[ingest]` (not `[node]`) because \
                      the choice is a writer-private implementation decision: `[node]` describes \
                      the upstream node itself, `[ingest].source` describes which adapter ingest \
                      uses to talk to it. Selecting `\"zebra-indexer-grpc\"` requires \
                      `indexer_grpc_addr` on `[node]` and every `[node_fallbacks.N]`. See \
                      [ADR-0006](../adrs/0006-node-source-boundary.md).",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__DATA_DIR",
        toml_path: "storage.data_dir",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-explorer-views",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Base storage directory from which unset canonical, wallet, and explorer paths are derived (`<data_dir>/canonical`, `<data_dir>/canonical-secondary/<service>`, `<data_dir>/wallet`, `<data_dir>/wallet-secondary/<service>`, and `<data_dir>/explorer`). Defaults to `/var/lib/zinder` when neither `storage.data_dir` nor explicit storage paths are configured. Explicit paths take precedence.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__FULL_BLOCKS",
        toml_path: "storage.full_blocks",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Opts any deployment preset (`light-wallet`, `wallet`, or `explorer`) or manual storage configuration into retaining full serialized blocks (`storage.raw_blob_policy = \"all\"`).",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__LIGHT_CLIENT_PROOFS",
        toml_path: "storage.light_client_proofs",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Opts the canonical writer into retaining consensus headers and ZIP 221 history proofs for light clients. Defaults to `false`. Requires a store built from genesis, so it refuses `ingest.run_overrides.checkpoint_height` above zero, and an edge snapshot bootstraps only from a store with the same setting. Changing it for an existing canonical store requires a rebuild.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__RAW_BLOB_POLICY",
        toml_path: "storage.raw_blob_policy",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "The raw-blob policy accepts `none` or `all`; any other value, including `transactions`, is refused. The ingest writer and consumer presets default to `none`, or `all` when `storage.full_blocks = true`. Projector, query, and compatibility readers use the value as a minimum retention requirement. Full-block serving requires `all`. Changing the retention of an existing canonical store requires a rebuild.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__REORG_WINDOW_BLOCKS",
        toml_path: "ingest.reorg_window_blocks",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Chain-truth invariant: how deep the live reorg window extends. Bounds \
                      settlement, classifier default, and replacement traversal. Must be greater \
                      than zero. Defaults to 1000, Zebra's maximum finalization depth. A larger \
                      value raises the stored window in place. The writer refuses a smaller \
                      value. After a raise, set the query and compatibility windows to match and \
                      restart the readers. PostgreSQL Explorer adopts the new window on restart.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__MEMPOOL__MAX_TRANSACTION_COUNT",
        toml_path: "ingest.mempool.max_transaction_count",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum number of transactions admitted into one coherent live mempool. \
                      Exceeding the bound withdraws the serving generation and retries source \
                      hydration. Must be greater than zero. Defaults to 8000.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__MEMPOOL__MAX_TOTAL_RAW_TRANSACTION_BYTES",
        toml_path: "ingest.mempool.max_total_raw_transaction_bytes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum cumulative raw transaction bytes admitted into one coherent live \
                      mempool. Exceeding the bound withdraws the serving generation and retries \
                      source hydration. Must be greater than zero. Defaults to 80000000.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__MEMPOOL__RECONCILIATION_BATCH_TARGET_RAW_TRANSACTION_BYTES",
        toml_path: "ingest.mempool.reconciliation_batch_target_raw_transaction_bytes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Target raw transaction bytes for one durable mempool reconciliation \
                      write. A single protocol-valid transaction above the target is written \
                      alone so reconciliation can make progress. Must be greater than zero. \
                      Defaults to 16000000.",
    },
];

const WALLET_PROJECTOR_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__REORG_WINDOW_BLOCKS",
        toml_path: "wallet_projector.reorg_window_blocks",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Wallet undo suffix depth and expected canonical replacement policy. Must \
                      match the canonical writer. Defaults to 1000.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__FENCE_CONVERGENCE_TIMEOUT_SECONDS",
        toml_path: "wallet_projector.fence_convergence_timeout_seconds",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Deadline for each attempt of the projector's canonical secondary to \
                      reach the writer's fence. A projector with a wallet open, including one \
                      that resumes after a restart, stops waiting once its secondary holds a \
                      block the wallet has not applied, even while the writer is ahead; a \
                      fresh wallet build waits for the writer to attest the secondary's exact \
                      fence. An attempt that passes the deadline logs \
                      `canonical_secondary_behind_writer`, reports `replica_lagging`, or \
                      `writer_status_unavailable` when the writer did not answer, until the \
                      secondary gives the wallet a block to apply, and starts another attempt; \
                      the projector does not exit. A same-sequence mismatch or a secondary \
                      ahead of the writer fails immediately. Readiness while the wallet trails \
                      is described in [Readiness](readiness.md#projector). \
                      Must be greater than zero. Defaults to 30.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__BUILD__MAX_OUTPOINT_SORT_MEMORY_BYTES",
        toml_path: "wallet_projector.build.max_outpoint_sort_memory_bytes",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Memory ceiling for the wallet builder's outpoint sorter. Defaults to 40% of \
                      the detected container memory limit clamped between 64 MiB (or half the limit \
                      below 128 MiB) and 4294967296 (4 GiB), and to 4294967296 without a container \
                      limit.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__BUILD__MAX_SECONDARY_SORT_MEMORY_BYTES_PER_SORTER",
        toml_path: "wallet_projector.build.max_secondary_sort_memory_bytes_per_sorter",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Memory ceiling for each wallet secondary-index sorter (the \
                      address-transaction sorter may also recycle up to half of \
                      `wallet_projector.build.max_outpoint_sort_memory_bytes` once the outpoint sorter \
                      has flushed to disk). Defaults to 10% of the detected container memory limit \
                      clamped between 32 MiB (or an eighth of the limit below 256 MiB) and \
                      1073741824 (1 GiB), and to 1073741824 without a container limit.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__BUILD__MAX_TEMPORARY_FILE_BYTES_PER_SORTER",
        toml_path: "wallet_projector.build.max_temporary_file_bytes_per_sorter",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Temporary spill-file ceiling for each wallet builder sorter. A build stops \
                      when one sorter's files would exceed it. The sorters write to `<wallet \
                      path>.projection-load-staging` beside the wallet store, several at a time, \
                      so the setting does not bound total disk use; [Mainnet \
                      disk](../runbooks/deploying.md#mainnet-disk) gives the measured peak. \
                      Defaults to 206158430208 (192 GiB).",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__BUILD__SST_TARGET_LOGICAL_BYTES",
        toml_path: "wallet_projector.build.sst_target_logical_bytes",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Target logical payload per externally built wallet SST file. Defaults to \
                      134217728.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__BUILD__MAX_ACCOUNTED_REORG_UNDO_BYTES",
        toml_path: "wallet_projector.build.max_accounted_reorg_undo_bytes",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum logical wallet undo bytes admitted during fixed-tip construction. \
                      Defaults to 5% of the detected container memory limit clamped between 16 MiB \
                      (or a sixteenth of the limit below 256 MiB) and 536870912 (512 MiB), and to \
                      536870912 without a container limit.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__BUILD__ACCUMULATOR_HASHING_WORKERS",
        toml_path: "wallet_projector.build.accumulator_hashing_workers",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Threads that scan settled canonical replay chunks, shard key-prefix outpoint \
                      and address-transaction drains, hash wallet rows into the projection digest \
                      and the UTXO set commitment, parallelize SST writing/digesting and \
                      secondary address derivation, and split cold validation during a fresh wallet \
                      build. Defaults to the number of logical CPUs the projector may use, at most \
                      4, and to 1 when that count cannot be detected. With 1, scanning, hashing, \
                      SST writing, and secondary drains run synchronously. A higher value \
                      partitions outpoint events (`txid` prefix) and secondary address rows \
                      (`lock_hash` prefix) into disjoint ascending key-prefix shards \
                      across up to that many workers (at most 8, clamped by a 256 MiB per-shard \
                      drain sort-memory floor, 64 MiB per `address_index` push partition, and \
                      active `MAX_MERGE_FAN_IN` headroom), drains outpoints and address \
                      transactions concurrently across shards while overlapping address-index and \
                      address-transaction derivation, hashes batches of rows on workers, and \
                      pipelines `SstFileWriter` compression and dual SHA-256 hashing behind \
                      per-writer queues whose cumulative budget across all open pipelined writers \
                      in a phase never exceeds 16 MiB (falling back to synchronous SST writes if \
                      below 64 KiB per writer). Each hashing batch is allocated once and takes at \
                      most 512 KiB, and at most twice that many batches, never more than 64, plus \
                      two on the build thread exist at once: at most 5 MiB at 4 threads and 33 MiB \
                      at 64. A row larger than a batch is hashed on the build thread. Cold \
                      validation also reads the unspent and spent output families and the \
                      address-transaction family back in up to that many hash-prefix key ranges at \
                      once, at most one per 65,536 of each scan's rows. The published rows, \
                      digest, commitment, and SST contents do not change. Must be between 1 and \
                      64; the projector refuses a larger value at startup.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES",
        toml_path: "wallet_projector.follow.max_transition_logical_bytes",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum logical bytes one atomic wallet following transition may plan. \
                      Each distinct wallet row the transition touches counts twice, as its key \
                      and final value in the plan and again in the write batch, and the \
                      control record counts once. Must be greater than zero and at most \
                      1073741824. Defaults to 536870912. A transition that needs more leaves \
                      the wallet unchanged and parks the projector, not ready, with \
                      `wallet_transition_limit_exceeded` until it restarts with a larger \
                      value; see [Wallet transition exceeds its logical-byte \
                      limit](../runbooks/deploying-single-volume.md#wallet-transition-exceeds-its-logical-byte-limit).",
    },
];

const SYNC_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_INGEST__PHASE_CLASSIFICATION__CATCHUP_THRESHOLD_BLOCKS",
        toml_path: "ingest.phase_classification.catchup_threshold_blocks",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Gap (in blocks) above which `zinder-ingest probe` reports `BulkCatchup` \
                      instead of `FollowingTip`. Defaults to `ingest.reorg_window_blocks`. See \
                      [ADR-0009](../adrs/0009-ingest-lifecycle-and-construction.md).",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__SOURCE_SEGMENT_MAX_BLOCKS",
        toml_path: "ingest.construction.source_segment_max_blocks",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Diagnostic override for the hard ceiling on connected blocks requested \
                      from the source in one segment. The resource-resolved default is 64. \
                      Values above 1000 are rejected at startup, because each block is one \
                      JSON-RPC batch entry and Zakura refuses batches above 1,000 entries.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__SOURCE_SEGMENT_TARGET_RESPONSE_BYTES",
        toml_path: "ingest.construction.source_segment_target_response_bytes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Diagnostic override for adaptive response sizing. The default is \
                      `min(node.max_response_bytes, 33554432)`; with `[node_fallbacks.N]` \
                      endpoints, the smallest `max_response_bytes` in the list replaces \
                      `node.max_response_bytes`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__SOURCE_FETCH_MAX_IN_FLIGHT_REQUESTS",
        toml_path: "ingest.construction.source_fetch_max_in_flight_requests",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum concurrent source segment requests. Defaults to 12.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__SOURCE_FETCH_MAX_IN_FLIGHT_BYTES",
        toml_path: "ingest.construction.source_fetch_max_in_flight_bytes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Diagnostic override for predicted active source responses plus measured \
                      completed reassembly. The default is \
                      `max(node.max_response_bytes, clamp(container_memory / 64, 134217728, \
                      402653184))`; with `[node_fallbacks.N]` endpoints, the largest \
                      `max_response_bytes` in the list replaces `node.max_response_bytes`, \
                      and an override must be at least that large.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__BLOCK_PREPARE_CONCURRENCY",
        toml_path: "ingest.construction.block_prepare_concurrency",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Diagnostic override for parallel canonical block-prepare slots. The \
                      default is `min(available_parallelism(), 16)`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__BLOCK_PREPARE_MEMORY_WATERMARK_BYTES",
        toml_path: "ingest.construction.block_prepare_memory_watermark_bytes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Diagnostic override for the prepare and resident-handoff admission \
                      watermark. The default is \
                      `clamp(container_memory / 64, 134217728, 536870912)`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__CONSTRUCTION__TREE_HASHING_WORKERS",
        toml_path: "ingest.construction.tree_hashing_workers",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Threads that hash note-commitment trees for the ordered construction \
                      loader. Defaults to the detected logical CPU count, at most 8, when \
                      fresh construction stores checkpoints beyond the 100-block cadence and \
                      build tip or `storage.engine = \"postgres\"`, and to 1 otherwise or \
                      when the CPU count cannot be detected. \
                      With 1, hashing runs on the loader thread. The automatic count reserves \
                      no CPU for a node or projector on the same host; in one measured Mainnet \
                      build, 8 workers sharing 8 cores with a node pinned to 2 of them reached \
                      READY in 1 h 40 min 30 s. An explicit value may exceed 8. A higher value \
                      hashes up to 64 blocks' commitment batches and distinct pool checkpoints in \
                      parallel while staging up to 64 completed blocks into RocksDB. The stored \
                      trees, checkpoints, and subtree roots do not change. Must be greater than \
                      zero.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__FOLLOW__POLL_INTERVAL_MS",
        toml_path: "ingest.follow.poll_interval_ms",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Canonical follower poll cadence in milliseconds. With the RocksDB storage \
                      engine, when the primary node's `indexer_grpc_addr` is set, the node's \
                      chain-tip stream also wakes the follower on each new tip, and this poll \
                      is the fallback. Must be greater than zero. Defaults to 1000.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__FOLLOW__LAG_THRESHOLD_BLOCKS",
        toml_path: "ingest.follow.lag_threshold_blocks",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Block lag at which the canonical follower reports `cause=syncing`. \
                      Defaults to 1.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__FOLLOW__MAX_REPLACEMENT_BYTES",
        toml_path: "ingest.follow.max_replacement_bytes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum estimated bytes one canonical replacement may hold before its \
                      atomic commit: fetched source blocks not yet prepared plus prepared \
                      blocks. A deeper or heavier replacement fails with \
                      `ReplacementBytesExceeded` before any write; raise the limit to follow \
                      it. Defaults to 2147483648.",
    },
];

const CHECKPOINTS_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_DENSIFICATION__ENABLED",
        toml_path: "ingest.tree_state_densification.enabled",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Enables tree-state densification. The background pass requires `ingest_control.listen_addr`. Defaults to `true`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_DENSIFICATION__DURING_CONSTRUCTION",
        toml_path: "ingest.tree_state_densification.during_construction",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Defaults to `true` for `wallet-serving` coverage with Explorer views off, and to `false` otherwise. When `true` with densification enabled, fresh construction applies the densification selection before READY, which with `every-block` stores a checkpoint at every height. When `false`, it stores checkpoints every 100 blocks and at the build tip. In the measured Mainnet runs, with 6 hashing workers on 8 physical cores and one thread per core, `every-block` and 256-commitment-budget construction reached READY within three hours; hosts with fewer logical CPUs take longer, as the bulk-catchup tuning runbook describes. Changing this setting leaves stored checkpoints in place.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_DENSIFICATION__SELECTION",
        toml_path: "ingest.tree_state_densification.selection",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Which checkpoints densification adds. The default `every-block` fills every height. The `commitment-budget` selection stores a checkpoint when at least `commitment_budget` note commitments have accumulated since the previous checkpoint. Setting only the budget selects this policy. Changing selection retains existing rows.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_DENSIFICATION__COMMITMENT_BUDGET",
        toml_path: "ingest.tree_state_densification.commitment_budget",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Note commitments, over every pool, between two stored tree-state \
                      checkpoints under the `commitment-budget` selection, which setting it \
                      selects when `selection` is unset. Must be greater than zero and is \
                      refused with `selection = \"every-block\"`. Defaults to 1024.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_DENSIFICATION__WORKERS",
        toml_path: "ingest.tree_state_densification.workers",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Settled 100-block strides densified at once, each on one CPU. Must be \
                      greater than zero. Defaults to 2.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_DENSIFICATION__MAX_BLOCKS_PER_SECOND",
        toml_path: "ingest.tree_state_densification.max_blocks_per_second",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Average ceiling on stored blocks the tree-state densification pass \
                      replays per second, with a scan charged one block for every two reads it makes, \
                      counting each checkpoint row it visits and each compact block it reads as one read. \
                      Each block costs about two reads and adds at most one row, so this \
                      bounds the pass's reads and writes. Must be greater than zero. \
                      Defaults to 500.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_VERIFICATION__ENABLED",
        toml_path: "ingest.tree_state_verification.enabled",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether ingest verifies its stored tree-state checkpoints in the \
                      background, in repeated cycles over every settled row: each row must \
                      derive the roots stored in it, carry a frontier for exactly the \
                      pools active at its height, and carry the block time of the \
                      canonical block at that height. A row that fails parks ingest \
                      readiness with `canonical_store_damaged` and makes the store's \
                      wallet-serving readers refuse traffic, until the store is rebuilt. \
                      With the pass disabled, damage it recorded before stays reported. \
                      Defaults to `true`.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__TREE_STATE_VERIFICATION__MAX_ROWS_PER_SECOND",
        toml_path: "ingest.tree_state_verification.max_rows_per_second",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Average ceiling on stored tree-state checkpoint rows the verification \
                      pass checks per second, which sets both its cost and how long one \
                      cycle over settled history takes. A row with three pools costs about \
                      4.3 ms of CPU, so the default holds the pass near a tenth of one CPU \
                      and verifies about 2.2 million rows a day. Must be greater than zero. \
                      Defaults to 25.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__SPENT_OUTPUT_RECORDING__ENABLED",
        toml_path: "ingest.spent_output_recording.enabled",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether ingest records spent transparent output values and scripts in \
                      the background for Explorer fee and input queries. Defaults to `false` \
                      on the `light-wallet` and `wallet` deployment presets and `true` on \
                      `explorer` and standalone ingest.",
    },
];

const RUN_OVERRIDES_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_INGEST__RUN_OVERRIDES__TARGET_HEIGHT",
        toml_path: "ingest.run_overrides.target_height",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "One-shot stop-at modifier; the loop exits 0 after committing this \
                      height.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__RUN_OVERRIDES__CHECKPOINT_HEIGHT",
        toml_path: "ingest.run_overrides.checkpoint_height",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Construct an empty store from an upstream-supplied checkpoint at this \
                      height.",
    },
    EnvVarDoc {
        name: "ZINDER_INGEST__RUN_OVERRIDES__COVERAGE",
        toml_path: "ingest.run_overrides.coverage",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Ingest coverage mode: `\"explicit\"` or `\"wallet-serving\"`. Defaults to \
                      `\"explicit\"`.",
    },
];

const RETENTION_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_RETENTION__CHAIN_EVENT_RETENTION_HOURS",
        toml_path: "retention.chain_event_retention_hours",
        used_by: &["zinder-ingest", "zinder-explorer-views"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Chain-event retention window in hours, enforced by `zinder-ingest`. \
                      Defaults to 168 (7 days). `0` disables eviction. When loaded alongside \
                      `[storage]` and `[query]`, non-zero values shorter than \
                      `storage.serving_pair_staleness_ceiling_ms + \
                      query.epoch_pin_retention_seconds` are rejected so retained chain events \
                      cover active serving pins; on separated PostgreSQL writer and reader \
                      processes, operators must keep this window at least as long as the reader \
                      serving and pin window until cross-writer pruning leases are added.",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__CHAIN_EVENT_RETENTION_CHECK_INTERVAL_MS",
        toml_path: "retention.chain_event_retention_check_interval_ms",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Chain-event retention sweep cadence in milliseconds. Must be greater than \
                      zero. Defaults to 60000 (one minute).",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__CURSOR_AT_RISK_WARNING_HOURS",
        toml_path: "retention.cursor_at_risk_warning_hours",
        used_by: &["zinder-ingest", "zinder-explorer-views"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Cursor-at-risk warning lead time in hours. Must be \u{2264} \
                      `retention.chain_event_retention_hours`. Defaults to 24.",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__MEMPOOL_MINED_RETENTION_MINUTES",
        toml_path: "retention.mempool_mined_retention_minutes",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Mined-mempool retention window in minutes, enforced by `zinder-ingest`. \
                      Defaults to 60. `0` disables retention.",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__MEMPOOL_INVALIDATED_RETENTION_HOURS",
        toml_path: "retention.mempool_invalidated_retention_hours",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Invalidated-mempool retention window in hours, enforced by `zinder-ingest`. \
                      Defaults to 24. `0` disables retention.",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__MEMPOOL_EVENT_RETENTION_CHECK_INTERVAL_MS",
        toml_path: "retention.mempool_event_retention_check_interval_ms",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Mempool-event retention sweep cadence in milliseconds. Must be greater \
                      than zero. Defaults to 30000.",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__MEMPOOL_EVENT_RETENTION_MAX_EVENTS_PER_STEP",
        toml_path: "retention.mempool_event_retention_max_events_per_step",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum event rows examined by one bounded mempool-retention step. Must be \
                      greater than zero. Defaults to 1024.",
    },
    EnvVarDoc {
        name: "ZINDER_RETENTION__MEMPOOL_EVENT_RETENTION_MAX_ENCODED_BYTES_PER_STEP",
        toml_path: "retention.mempool_event_retention_max_encoded_bytes_per_step",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Target maximum encoded event bytes examined by one bounded \
                      mempool-retention step. The first row may exceed the target to guarantee \
                      progress. Must be greater than zero. Defaults to 16000000.",
    },
];

const EXPLORER_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__BEARER_TOKEN_PATH",
        toml_path: "explorer_query.bearer_token_path",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Path to the shared-secret bearer token the ExplorerQuery endpoint enforces on cross-service explorer-plane reads (ADR-0011). Mutually exclusive with `ZINDER_EXPLORER_QUERY__BEARER_TOKEN`.",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__BEARER_TOKEN",
        toml_path: "explorer_query.bearer_token",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Inline shared-secret bearer token the ExplorerQuery endpoint enforces on cross-service explorer-plane reads (ADR-0011). Mutually exclusive with `ZINDER_EXPLORER_QUERY__BEARER_TOKEN_PATH`. Redacted in `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_MATERIALIZER__MIN_FREE_BYTES",
        toml_path: "explorer_materializer.min_free_bytes",
        used_by: &["zinder-explorer-views"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Available bytes on the volume holding `storage.path` below which materialized-view \
                      replay, the transparent-address ranking build, and historical view backfills \
                      pause, so the views cannot fill the volume canonical ingest and wallet serving \
                      need. Work resumes once at least a tenth more than this is free. Defaults to \
                      10 GiB; `0` disables the check.",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__LISTEN_ADDR",
        toml_path: "explorer_query.listen_addr",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Listen address for the ExplorerQuery gRPC endpoint. Defaults to 127.0.0.1:9068.",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__GRPC_WEB",
        toml_path: "explorer_query.grpc_web",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Whether the ExplorerQuery listener accepts gRPC-Web over HTTP/1.1 and HTTP/2 for \
                      its own service and `grpc.health.v1.Health`. Defaults to `true`; set \
                      `false` to serve native HTTP/2 gRPC only. See [Browser access](#browser-access).",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__CORS_ORIGINS",
        toml_path: "explorer_query.cors_origins",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Browser origins granted CORS access to gRPC-Web on the ExplorerQuery listener. \
                      Use comma-separated HTTP or HTTPS origins in the environment, or an array in \
                      TOML, or `*` alone for every origin. Omit or set to `\"none\"` (or `[]` in \
                      TOML) to grant no origin (the default); empty environment values are \
                      rejected. See [Browser access](#browser-access).",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__RESPONSE_COMPRESSION",
        toml_path: "explorer_query.response_compression",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Response encodings the ExplorerQuery listener may send to clients that accept \
                      them: `zstd`, `gzip`, or both. Use a comma-separated list in the \
                      environment, or an array in TOML. Omit or set to `\"none\"` (or `[]` in \
                      TOML) to send every response uncompressed (the default); empty environment \
                      values are rejected. Compression costs server CPU on every response. See \
                      [Response compression](#response-compression).",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__TRUST_PROXY_CLIENT_ADDRESS",
        toml_path: "explorer_query.trust_proxy_client_address",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Counts each ExplorerQuery request against the client connection that a \
                      reverse proxy names in the `x-zinder-client-address` header, instead of \
                      the proxy's own connection, when the receive limit picks which client to \
                      refuse. Set it only when clients reach the listener solely through a \
                      proxy that replaces the header. Defaults to false.",
    },
    EnvVarDoc {
        name: "ZINDER_EXPLORER_QUERY__WALLET_QUERY_ENDPOINT",
        toml_path: "explorer_query.wallet_query_endpoint",
        used_by: &["zinder-explorer-query"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "`ChainIndex` gRPC endpoint backing the explorer's wallet-composed reads \
                      (transaction detail, block views, search, mempool activity). Omit or set to \
                      `\"none\"` to disable the explorer capabilities that compose canonical wallet \
                      reads; empty values are rejected.",
    },
];

const CIPHERSCAN_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__LISTEN_ADDR",
        toml_path: "cipherscan.listen_addr",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Listen address for the Cipherscan-compatible REST endpoint. Defaults to \
                      127.0.0.1:9070. A public or unspecified address needs \
                      `ZINDER_SECURITY__ALLOW_PUBLIC_BIND=true`.",
    },
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__EXPLORER_QUERY_ENDPOINT",
        toml_path: "cipherscan.explorer_query_endpoint",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "ExplorerQuery gRPC endpoint the adapter reads explorer views from. \
                      Defaults to http://127.0.0.1:9068.",
    },
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__WALLET_QUERY_ENDPOINT",
        toml_path: "cipherscan.wallet_query_endpoint",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "`ChainIndex` gRPC endpoint the adapter reads chain and transaction data \
                      from. Defaults to http://127.0.0.1:9102.",
    },
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__CURRENT_PRICE_ENDPOINT",
        toml_path: "cipherscan.current_price_endpoint",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "HTTP or HTTPS URL of the external market-price provider queried for the \
                      current ZEC price. Defaults to the CoinGecko simple-price URL.",
    },
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__HISTORICAL_PRICE_ENDPOINT_TEMPLATE",
        toml_path: "cipherscan.historical_price_endpoint_template",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "URL template for historical market-price lookups; `{date}` is replaced \
                      with the requested date. Defaults to the CoinGecko history URL.",
    },
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__BEARER_TOKEN_PATH",
        toml_path: "cipherscan.bearer_token_path",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Path to the shared-secret bearer token the adapter presents to both the ExplorerQuery and ChainIndex endpoints (ADR-0011). Mutually exclusive with `ZINDER_CIPHERSCAN__BEARER_TOKEN`. Unset sends no token.",
    },
    EnvVarDoc {
        name: "ZINDER_CIPHERSCAN__BEARER_TOKEN",
        toml_path: "cipherscan.bearer_token",
        used_by: &["zinder-cipherscan"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Inline shared-secret bearer token the adapter presents to both the ExplorerQuery and ChainIndex endpoints (ADR-0011). Mutually exclusive with `ZINDER_CIPHERSCAN__BEARER_TOKEN_PATH`. Redacted in `--print-config` and structured logs.",
    },
];

const QUERY_TLS_DOCS: &[EnvVarDoc] =
    &listener_identity_env_var_docs!("ZINDER_QUERY__TLS__", "query.tls.", "zinder-query");
const QUERY_CLIENT_CA_DOCS: &[EnvVarDoc] = &[
    listener_tls_env_var_doc!(
        "ZINDER_QUERY__TLS__",
        "query.tls.",
        "zinder-query",
        "CLIENT_CA_PATH",
        "client_ca_path",
        false,
        "Path to the PEM CA bundle used to require and verify TLS client certificates. Mutually exclusive with the inline client CA."
    ),
    listener_tls_env_var_doc!(
        "ZINDER_QUERY__TLS__",
        "query.tls.",
        "zinder-query",
        "CLIENT_CA_PEM",
        "client_ca_pem",
        true,
        "Inline PEM CA bundle used to require and verify TLS client certificates. Mutually exclusive with the client CA path."
    ),
];
const COMPAT_TLS_DOCS: &[EnvVarDoc] = &listener_identity_env_var_docs!(
    "ZINDER_LIGHTWALLETD__TLS__",
    "lightwalletd.tls.",
    "zinder-lightwalletd"
);
const EXPLORER_TLS_DOCS: &[EnvVarDoc] = &listener_identity_env_var_docs!(
    "ZINDER_EXPLORER_QUERY__TLS__",
    "explorer_query.tls.",
    "zinder-explorer-query"
);

const POSTGRES_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_STORAGE__ENGINE",
        toml_path: "storage.engine",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Canonical storage engine (`rocksdb` default or `postgres`). `postgres` \
                      stores canonical and mempool data in PostgreSQL and settled segments in \
                      the segment store, and requires a separate `zinder index` writer and \
                      `zinder serve --readers-only` readers. It serves the `light-wallet` preset \
                      (native `ChainIndex` plus lightwalletd), the `wallet` preset (native \
                      `WalletIndex`, its projector, and wallet-backed lightwalletd), and, under \
                      the `explorer` preset, canonical `ExplorerQuery` reads only. Materialized \
                      Explorer views and Cipherscan require `rocksdb`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__READ_URL",
        toml_path: "storage.postgres.read_url",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.engine=postgres"),
        sensitive: true,
        description: "Read-only PostgreSQL connection URL (`postgres://...`) for serving readers \
                      and `zinder-wallet-projector` canonical reads. Mutually exclusive with \
                      `ZINDER_STORAGE__POSTGRES__READ_URL_PATH`. Redacted in `--print-config` and \
                      structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__READ_URL_PATH",
        toml_path: "storage.postgres.read_url_path",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.engine=postgres"),
        sensitive: false,
        description: "Path to a file containing the read-only PostgreSQL connection URL. Mutually \
                      exclusive with `ZINDER_STORAGE__POSTGRES__READ_URL`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__WRITE_URL",
        toml_path: "storage.postgres.write_url",
        used_by: &["zinder-ingest", "zinder-wallet-projector"],
        requirement: Requirement::ConditionalOn("storage.engine=postgres"),
        sensitive: true,
        description: "Read-write PostgreSQL connection URL (`postgres://...`) for `zinder-ingest` \
                      (and reused by `zinder-wallet-projector` when `wallet.postgres.write_url*` is \
                      omitted). Mutually exclusive with `ZINDER_STORAGE__POSTGRES__WRITE_URL_PATH` \
                      and rejected in `--readers-only` mode. Redacted in `--print-config` and \
                      structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__WRITE_URL_PATH",
        toml_path: "storage.postgres.write_url_path",
        used_by: &["zinder-ingest", "zinder-wallet-projector"],
        requirement: Requirement::ConditionalOn("storage.engine=postgres"),
        sensitive: false,
        description: "Path to a file containing the read-write PostgreSQL connection URL for \
                      `zinder-ingest` (and reused by `zinder-wallet-projector` when \
                      `wallet.postgres.write_url*` is omitted). Mutually exclusive with \
                      `ZINDER_STORAGE__POSTGRES__WRITE_URL` and rejected in `--readers-only` mode.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__MIGRATE_URL",
        toml_path: "storage.postgres.migrate_url",
        used_by: &["zinder migrate"],
        requirement: Requirement::ConditionalOn("zinder migrate apply"),
        sensitive: true,
        description: "PostgreSQL connection URL (`postgres://...`) of the schema owner. Its \
                      role is a member of the role that owns the canonical schema's \
                      `store_header_v1`. Under the `wallet` profile it is also a member of the \
                      one that owns the wallet schema's, because `zinder migrate apply` then \
                      upgrades both. Only \
                      `zinder migrate apply` reads it, and `zinder index` and `zinder serve` pass \
                      it to no role. Mutually exclusive with \
                      `ZINDER_STORAGE__POSTGRES__MIGRATE_URL_PATH`. Redacted in structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__MIGRATE_URL_PATH",
        toml_path: "storage.postgres.migrate_url_path",
        used_by: &["zinder migrate"],
        requirement: Requirement::ConditionalOn("zinder migrate apply"),
        sensitive: false,
        description: "Path to a file containing the schema owner's PostgreSQL connection URL. \
                      Mutually exclusive with `ZINDER_STORAGE__POSTGRES__MIGRATE_URL`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__WRITER_ID",
        toml_path: "storage.postgres.writer_id",
        used_by: &["zinder-ingest"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Stable slot name for one writer across restarts. A new process with the same \
                      name takes over immediately; a process with a different or random ID waits \
                      in standby with backoff until the active lease expires (30 s default), \
                      enabling active-passive writer failover without split-brain commits. Omit \
                      for a random ID per process. Use a nonempty name without control characters \
                      or surrounding whitespace.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__SCHEMA",
        toml_path: "storage.postgres.schema",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "PostgreSQL schema name owning the canonical live-tail tables. Defaults to \
                      `zinder_canonical`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__SSL_MODE",
        toml_path: "storage.postgres.ssl_mode",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "PostgreSQL TLS verification mode (`disable`, `require`, `verify-ca`, or \
                      `verify-full`). Defaults to `verify-full`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM",
        toml_path: "storage.postgres.ssl_root_cert_pem",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Inline PEM CA certificate bundle used when verifying PostgreSQL TLS \
                      connections. Mutually exclusive with \
                      `ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PATH`. Redacted in `--print-config` \
                      and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PATH",
        toml_path: "storage.postgres.ssl_root_cert_path",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Path to a PEM CA certificate bundle used when verifying PostgreSQL TLS \
                      connections. Mutually exclusive with \
                      `ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__MAX_CONNECTIONS",
        toml_path: "storage.postgres.max_connections",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Maximum pooled PostgreSQL connections per process. Must be greater than \
                      zero. Defaults to 32. `zinder-ingest` also opens up to three connections \
                      outside this pool: one each for mempool lease renewal, tree-state \
                      verification, and standard-fee recovery.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__CONNECT_TIMEOUT_MS",
        toml_path: "storage.postgres.connect_timeout_ms",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "PostgreSQL TCP and TLS dial timeout in milliseconds. Defaults to 10000.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__POSTGRES__STATEMENT_TIMEOUT_MS",
        toml_path: "storage.postgres.statement_timeout_ms",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "PostgreSQL `SET LOCAL statement_timeout` transaction guard in milliseconds. \
                      Defaults to 15000. See [PostgreSQL statement timeout](#postgresql-statement-timeout).",
    },
];

const SEGMENT_STORE_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__BACKEND",
        toml_path: "storage.segment_store.backend",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.engine=postgres"),
        sensitive: false,
        description: "External settled-segment object store backend (`fs`, `s3`, or read-only \
                      `http`). Required when `storage.engine=postgres`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__PATH",
        toml_path: "storage.segment_store.path",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=fs"),
        sensitive: false,
        description: "Local filesystem directory storing immutable settled segments when \
                      `storage.segment_store.backend=fs`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__PUBLIC_BASE_URL",
        toml_path: "storage.segment_store.public_base_url",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=http"),
        sensitive: true,
        description: "Read-only HTTP/HTTPS base URL used by byte-range readers when \
                      `storage.segment_store.backend=http`. Redacted in `--print-config` and \
                      structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT",
        toml_path: "storage.segment_store.endpoint",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=s3"),
        sensitive: true,
        description: "S3 or Cloudflare R2 API endpoint URL when `storage.segment_store.backend=s3`. \
                      Redacted in `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__BUCKET",
        toml_path: "storage.segment_store.bucket",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=s3"),
        sensitive: false,
        description: "S3 or Cloudflare R2 bucket name storing immutable settled segments when \
                      `storage.segment_store.backend=s3`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__REGION",
        toml_path: "storage.segment_store.region",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "AWS SigV4 signing region when `storage.segment_store.backend=s3`. Defaults \
                      to `auto` for Cloudflare R2 compatibility.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__PREFIX",
        toml_path: "storage.segment_store.prefix",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Optional object key prefix prepended under `storage.segment_store.bucket` or \
                      `storage.segment_store.public_base_url`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__ADDRESSING_STYLE",
        toml_path: "storage.segment_store.addressing_style",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "S3 request URL addressing style (`path` default or `virtual-hosted`) when \
                      `storage.segment_store.backend=s3`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID",
        toml_path: "storage.segment_store.access_key_id",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=s3"),
        sensitive: true,
        description: "Inline S3 or Cloudflare R2 access key ID when \
                      `storage.segment_store.backend=s3`. Mutually exclusive with \
                      `ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID_PATH`. Redacted in \
                      `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID_PATH",
        toml_path: "storage.segment_store.access_key_id_path",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=s3"),
        sensitive: false,
        description: "Path to a file containing the S3 or Cloudflare R2 access key ID. Mutually \
                      exclusive with `ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY",
        toml_path: "storage.segment_store.secret_access_key",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=s3"),
        sensitive: true,
        description: "Inline S3 or Cloudflare R2 secret access key when \
                      `storage.segment_store.backend=s3`. Mutually exclusive with \
                      `ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY_PATH`. Redacted in \
                      `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY_PATH",
        toml_path: "storage.segment_store.secret_access_key_path",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::ConditionalOn("storage.segment_store.backend=s3"),
        sensitive: false,
        description: "Path to a file containing the S3 or Cloudflare R2 secret access key. \
                      Mutually exclusive with `ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY`.",
    },
    EnvVarDoc {
        name: "ZINDER_STORAGE__SEGMENT_STORE__REQUEST_TIMEOUT_MS",
        toml_path: "storage.segment_store.request_timeout_ms",
        used_by: &[
            "zinder-ingest",
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
            "zinder-explorer-query",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Per-attempt HTTP request timeout in milliseconds when fetching or \
                      uploading settled segments. Defaults to 30000.",
    },
];

const WALLET_POSTGRES_DOCS: &[EnvVarDoc] = &[
    EnvVarDoc {
        name: "ZINDER_WALLET__POSTGRES__READ_URL",
        toml_path: "wallet.postgres.read_url",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Read-only PostgreSQL connection URL override (`postgres://...`) for wallet \
                      serving readers. Falls back to `storage.postgres.read_url*` when unset. \
                      Mutually exclusive with `ZINDER_WALLET__POSTGRES__READ_URL_PATH`. Redacted \
                      in `--print-config` and structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__POSTGRES__READ_URL_PATH",
        toml_path: "wallet.postgres.read_url_path",
        used_by: &["zinder-query", "zinder-lightwalletd"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Path to a file containing the read-only PostgreSQL connection URL override \
                      for wallet serving readers. Falls back to `storage.postgres.read_url*` when \
                      unset. Mutually exclusive with `ZINDER_WALLET__POSTGRES__READ_URL`.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__POSTGRES__WRITE_URL",
        toml_path: "wallet.postgres.write_url",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: true,
        description: "Read-write PostgreSQL connection URL override (`postgres://...`) for \
                      `zinder-wallet-projector`. Falls back to `storage.postgres.write_url*` when unset. \
                      Mutually exclusive with `ZINDER_WALLET__POSTGRES__WRITE_URL_PATH` and \
                      rejected in `--readers-only` mode. Redacted in `--print-config` and \
                      structured logs.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__POSTGRES__WRITE_URL_PATH",
        toml_path: "wallet.postgres.write_url_path",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Path to a file containing the read-write PostgreSQL connection URL override \
                      for `zinder-wallet-projector`. Falls back to `storage.postgres.write_url*` when \
                      unset. Mutually exclusive with `ZINDER_WALLET__POSTGRES__WRITE_URL` and \
                      rejected in `--readers-only` mode.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__POSTGRES__WRITER_ID",
        toml_path: "wallet.postgres.writer_id",
        used_by: &["zinder-wallet-projector"],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "Stable slot name for one PostgreSQL wallet projector across restarts. A new \
                      process with the same name reclaims `wallet_writer_fence` immediately; a \
                      process with a random or different ID waits with backoff until the prior \
                      lease expires. Omit for a random ID per process. Use a nonempty name without \
                      control characters or surrounding whitespace.",
    },
    EnvVarDoc {
        name: "ZINDER_WALLET__POSTGRES__SCHEMA",
        toml_path: "wallet.postgres.schema",
        used_by: &[
            "zinder-wallet-projector",
            "zinder-query",
            "zinder-lightwalletd",
        ],
        requirement: Requirement::Optional,
        sensitive: false,
        description: "PostgreSQL schema name owning the wallet projection tables. Defaults to \
                      `wallet`. Must be distinct from `storage.postgres.schema`. A new name starts \
                      a [wallet rebuild](../architecture/storage-backend.md#wallet-schema-and-roles).",
    },
];

const DOC_GROUPS: &[DocGroup] = &[
    ("Preset and network", PRESET_AND_NETWORK_DOCS),
    ("Logs and traces", OBSERVABILITY_DOCS),
    ("Primary node", &NODE_PRIMARY_DOCS),
    ("Fallback nodes", &NODE_FALLBACK_DOCS),
    ("Operations port and public binds", BINDING_DOCS),
    ("Writer and projector controls", CONTROLS_DOCS),
    ("Local paths and reader lag", STORE_PATHS_DOCS),
    ("Wallet RocksDB", &WALLET_ROCKSDB_DOCS),
    ("Wallet PostgreSQL", WALLET_POSTGRES_DOCS),
    ("Chain RocksDB", &CANONICAL_ROCKSDB_DOCS),
    ("Storage engine and PostgreSQL", POSTGRES_DOCS),
    ("Object storage", SEGMENT_STORE_DOCS),
    ("Native wallet API", QUERY_DOCS),
    ("Lightwalletd service", LIGHTWALLETD_DOCS),
    ("Forwarded wallet requests", FORWARDED_READS_DOCS),
    ("Tip freshness and request limits", TIP_AND_ADMISSION_DOCS),
    ("Explorer RocksDB", &MATERIALIZED_VIEWS_ROCKSDB_DOCS),
    ("Block source and stored history", HISTORY_DOCS),
    ("Wallet indexing", WALLET_PROJECTOR_DOCS),
    ("Initial sync and chain updates", SYNC_DOCS),
    ("Tree checkpoints", CHECKPOINTS_DOCS),
    ("Indexing range", RUN_OVERRIDES_DOCS),
    ("Event retention", RETENTION_DOCS),
    ("Explorer service", EXPLORER_DOCS),
    ("Cipherscan adapter", CIPHERSCAN_DOCS),
    ("Native API certificates", QUERY_TLS_DOCS),
    ("Native client certificates", QUERY_CLIENT_CA_DOCS),
    ("Lightwalletd certificates", COMPAT_TLS_DOCS),
    ("Explorer certificates", EXPLORER_TLS_DOCS),
];

const DOC_COUNT: usize = count_env_var_docs(DOC_GROUPS);
static ENVIRONMENT_VARIABLES_STORAGE: [EnvVarDoc; DOC_COUNT] = flatten_env_var_docs(DOC_GROUPS);

/// Operator-facing `ZINDER_*` environment variables advertised by Zinder
/// service binaries.
///
/// Mapped 1-to-1 with every leaf field in [`crate::ZinderConfig`] and
/// mirrored into `docs/reference/configuration.md` between the
/// `<!-- env-var-table:public-interfaces:start -->` and corresponding `:end`
/// markers.
///
/// `ZINDER_TEST_*` variables are intentionally absent: they are stripped at
/// the runtime config loader so production binaries never observe them.
pub static ENVIRONMENT_VARIABLES: &[EnvVarDoc] = &ENVIRONMENT_VARIABLES_STORAGE;

/// Renders the configuration reference as Markdown tables grouped by task.
///
/// The documentation mirror test checks the generated block in
/// `docs/reference/configuration.md` against this output.
#[must_use]
pub fn render_environment_variable_table() -> String {
    let mut output = String::new();
    for &(heading, entries) in DOC_GROUPS {
        let _ = writeln!(output, "### {heading}\n");
        output.push_str("| Variable and TOML field | Usage |\n| --- | --- |\n");
        for entry in entries {
            let redaction = if entry.sensitive {
                " (sensitive; redacted)"
            } else {
                ""
            };
            let _ = writeln!(
                output,
                "| `{}`<br>`{}` | {}<br><small>{}{} · {}</small> |",
                entry.name,
                entry.toml_path,
                entry.description,
                entry.requirement.label(),
                redaction,
                entry.used_by.join(", "),
            );
        }
        output.push('\n');
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rendered_table_includes_required_network_row() {
        let rendered = render_environment_variable_table();
        assert!(rendered.contains("| `ZINDER_NETWORK__NAME`<br>`network.name` |"));
        assert!(rendered.contains("Required"));
        assert!(rendered.contains("zcash-mainnet"));
    }

    #[test]
    fn sensitive_variables_carry_redaction_marker_in_table() {
        let rendered = render_environment_variable_table();
        assert!(
            rendered
                .lines()
                .any(|line| line.starts_with("| `ZINDER_NODE__AUTH__PASSWORD`")
                    && line.contains("(sensitive; redacted)")),
            "sensitive rows must surface the redaction marker so operators do not \
             expect to see plaintext in --print-config:\n{rendered}",
        );
    }

    #[test]
    fn conditional_requirement_renders_when_clause() {
        let rendered = render_environment_variable_table();
        assert!(
            rendered
                .lines()
                .any(|line| line.starts_with("| `ZINDER_NODE__AUTH__USERNAME`")
                    && line.contains("When `ZINDER_NODE__AUTH__METHOD=basic`")),
            "conditional rows must render their precondition:\n{rendered}",
        );
    }

    #[test]
    fn background_job_variables_mark_secondary_inapplicability() {
        let background_job_variables = ENVIRONMENT_VARIABLES
            .iter()
            .filter(|env_var| env_var.name.ends_with("__ROCKSDB__MAX_BACKGROUND_JOBS"))
            .collect::<Vec<_>>();

        assert_eq!(background_job_variables.len(), 3);
        for env_var in background_job_variables {
            assert!(env_var.description.contains("primary-writer"));
            assert!(
                env_var
                    .description
                    .contains("not applied to secondary opens")
            );
        }
    }

    #[test]
    fn wallet_serving_environment_contract_keeps_both_protocol_runtimes() {
        let shared_names = [
            "ZINDER_NETWORK__NAME",
            "ZINDER_NODE__JSON_RPC_ADDR",
            "ZINDER_NODE__AUTH__METHOD",
            "ZINDER_NODE__AUTH__USERNAME",
            "ZINDER_NODE__AUTH__PASSWORD",
            "ZINDER_NODE__AUTH__PATH",
            "ZINDER_NODE__AUTH__COOKIE",
            "ZINDER_NODE__REQUEST_TIMEOUT_SECS",
            "ZINDER_NODE__MAX_RESPONSE_BYTES",
            "ZINDER_NODE__BROADCAST_TIMEOUT_SECS",
            "ZINDER_OPS__LISTEN_ADDR",
            "ZINDER_SECURITY__ALLOW_PUBLIC_BIND",
            "ZINDER_INGEST_CONTROL__ADDR",
            "ZINDER_INGEST_CONTROL__BEARER_TOKEN_PATH",
            "ZINDER_STORAGE__PATH",
            "ZINDER_STORAGE__SECONDARY_PATH",
            "ZINDER_STORAGE__INITIAL_CATCHUP_TIMEOUT_MS",
            "ZINDER_WALLET__PATH",
            "ZINDER_WALLET__SECONDARY_PATH",
            "ZINDER_WALLET__ROCKSDB__BLOCK_CACHE_BYTES",
            "ZINDER_WALLET__ROCKSDB__MAX_WAL_BYTES",
            "ZINDER_WALLET__ROCKSDB__MAX_OPEN_FILES",
            "ZINDER_WALLET__ROCKSDB__WRITE_BUFFER_BYTES",
            "ZINDER_WALLET__ROCKSDB__MAX_WRITE_BUFFER_COUNT",
            "ZINDER_WALLET__ROCKSDB__MAX_BACKGROUND_JOBS",
            "ZINDER_WALLET__ROCKSDB__MEMTABLE_BUDGET_BYTES",
            "ZINDER_WALLET__ROCKSDB__STATISTICS_LEVEL",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__BLOCK_CACHE_BYTES",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__MAX_WAL_BYTES",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__MAX_OPEN_FILES",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__WRITE_BUFFER_BYTES",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__MAX_WRITE_BUFFER_COUNT",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__MAX_BACKGROUND_JOBS",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__MEMTABLE_BUDGET_BYTES",
            "ZINDER_STORAGE__CANONICAL__ROCKSDB__STATISTICS_LEVEL",
        ];
        for name in shared_names {
            assert!(ENVIRONMENT_VARIABLES.iter().any(|env_var| {
                env_var.name == name
                    && env_var.used_by.contains(&"zinder-query")
                    && env_var.used_by.contains(&"zinder-lightwalletd")
            }));
        }
    }

    fn documented_with_prefix(prefix: &str) -> Vec<&'static str> {
        ENVIRONMENT_VARIABLES
            .iter()
            .filter(|env_var| env_var.name.starts_with(prefix))
            .map(|env_var| env_var.name)
            .collect()
    }

    #[test]
    fn wallet_query_documents_its_own_settings() {
        assert_eq!(
            documented_with_prefix("ZINDER_QUERY__"),
            [
                "ZINDER_QUERY__LISTEN_ADDR",
                "ZINDER_QUERY__GRPC_WEB",
                "ZINDER_QUERY__CORS_ORIGINS",
                "ZINDER_QUERY__RESPONSE_COMPRESSION",
                "ZINDER_QUERY__PUBLIC_STATUS",
                "ZINDER_QUERY__GRPC_REFLECTION",
                "ZINDER_QUERY__REORG_WINDOW_BLOCKS",
                "ZINDER_QUERY__PAIR_CONVERGENCE_ATTEMPTS",
                "ZINDER_QUERY__EPOCH_PIN_RETENTION_SECONDS",
                "ZINDER_QUERY__TREE_STATE_REPLAY_WAIT_MS",
                "ZINDER_QUERY__TREE_STATE_REPLAY_WAITERS_PER_SLOT",
                "ZINDER_QUERY__FORWARDED_READ_MAX_CONCURRENT",
                "ZINDER_QUERY__FORWARDED_READ_WAIT_MS",
                "ZINDER_QUERY__FORWARDED_READ_WAITERS_PER_SLOT",
                "ZINDER_QUERY__FORWARDED_TRANSACTION_CACHE_BYTES",
                "ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS",
                "ZINDER_QUERY__RANGE_ADMISSION__MAX_STREAMS_PER_CLIENT",
                "ZINDER_QUERY__RANGE_ADMISSION__CLIENT_KEY",
                "ZINDER_QUERY__RANGE_ADMISSION__MAX_SCHEDULING_DELAY_MS",
                "ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS",
                "ZINDER_QUERY__TLS__CERT_PATH",
                "ZINDER_QUERY__TLS__CERT_PEM",
                "ZINDER_QUERY__TLS__KEY_PATH",
                "ZINDER_QUERY__TLS__KEY_PEM",
                "ZINDER_QUERY__TLS__CLIENT_CA_PATH",
                "ZINDER_QUERY__TLS__CLIENT_CA_PEM",
            ]
        );
    }

    #[test]
    fn lightwalletd_compatibility_documents_its_own_settings() {
        assert_eq!(
            documented_with_prefix("ZINDER_LIGHTWALLETD__"),
            [
                "ZINDER_LIGHTWALLETD__LISTEN_ADDR",
                "ZINDER_LIGHTWALLETD__GRPC_CLOSE_TIMEOUT_MS",
                "ZINDER_LIGHTWALLETD__GRPC_DRAIN_TIMEOUT_MS",
                "ZINDER_LIGHTWALLETD__GRPC_WEB",
                "ZINDER_LIGHTWALLETD__CORS_ORIGINS",
                "ZINDER_LIGHTWALLETD__RESPONSE_COMPRESSION",
                "ZINDER_LIGHTWALLETD__PUBLIC_STATUS",
                "ZINDER_LIGHTWALLETD__GRPC_REFLECTION",
                "ZINDER_LIGHTWALLETD__SERVING",
                "ZINDER_LIGHTWALLETD__REORG_WINDOW_BLOCKS",
                "ZINDER_LIGHTWALLETD__PAIR_CONVERGENCE_ATTEMPTS",
                "ZINDER_LIGHTWALLETD__MAX_CONCURRENT_BLOCK_RANGE_STREAMS",
                "ZINDER_LIGHTWALLETD__TREE_STATE_REPLAY_WAIT_MS",
                "ZINDER_LIGHTWALLETD__TREE_STATE_REPLAY_WAITERS_PER_SLOT",
                "ZINDER_LIGHTWALLETD__FORWARDED_READ_MAX_CONCURRENT",
                "ZINDER_LIGHTWALLETD__FORWARDED_READ_WAIT_MS",
                "ZINDER_LIGHTWALLETD__FORWARDED_READ_WAITERS_PER_SLOT",
                "ZINDER_LIGHTWALLETD__FORWARDED_TRANSACTION_CACHE_BYTES",
                "ZINDER_LIGHTWALLETD__FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT",
                "ZINDER_LIGHTWALLETD__FORWARDED_UTXO_RESPONSE_MAX_WAITERS",
                "ZINDER_LIGHTWALLETD__FORWARDED_HISTORY_STREAM_MAX_CONCURRENT",
                "ZINDER_LIGHTWALLETD__FORWARDED_HISTORY_STREAM_MAX_WAITERS",
                "ZINDER_LIGHTWALLETD__STALE_TIP_LIMIT_MS",
                "ZINDER_LIGHTWALLETD__TIP_WAIT_MS",
                "ZINDER_LIGHTWALLETD__TIP_WAIT_MAX_BLOCKS",
                "ZINDER_LIGHTWALLETD__TIP_WAIT_MAX_WAITERS",
                "ZINDER_LIGHTWALLETD__DONATION_ADDRESS",
                "ZINDER_LIGHTWALLETD__PING_VERY_INSECURE",
                "ZINDER_LIGHTWALLETD__PROXY_PROTOCOL_TRUSTED_CIDRS",
                "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__MAX_STREAMS_PER_CLIENT",
                "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__CLIENT_KEY",
                "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__MAX_SCHEDULING_DELAY_MS",
                "ZINDER_LIGHTWALLETD__RANGE_ADMISSION__TRUSTED_AGGREGATOR_CIDRS",
                "ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS",
                "ZINDER_LIGHTWALLETD__TLS__CERT_PATH",
                "ZINDER_LIGHTWALLETD__TLS__CERT_PEM",
                "ZINDER_LIGHTWALLETD__TLS__KEY_PATH",
                "ZINDER_LIGHTWALLETD__TLS__KEY_PEM",
            ]
        );
    }

    #[test]
    fn every_variable_starts_with_zinder_prefix() {
        for env_var in ENVIRONMENT_VARIABLES {
            assert!(
                env_var.name.starts_with("ZINDER_"),
                "documented variables must follow the ZINDER_* convention; got {}",
                env_var.name,
            );
        }
    }
}
