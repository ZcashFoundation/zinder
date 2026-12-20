//! Shared `[storage.postgres]` and `[storage.segment_store]` configuration
//! sections and resolvers.
//!
//! Keep `zinder-runtime` decoupled from PostgreSQL driver and object-store
//! crates: these resolvers validate operator inputs into pure typed settings
//! structs that `zinder-postgres`, `zinder-segment-store`, and service binaries
//! instantiate directly.

use std::{
    fmt, fs,
    num::NonZeroU16,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use secrecy::SecretString;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{ConfigError, RedactedUrl, SecretInput, validate_optional_path};

/// Default PostgreSQL schema hosting Zinder canonical tables.
pub const DEFAULT_POSTGRES_SCHEMA: &str = "zinder_canonical";
/// Default PostgreSQL schema hosting Zinder wallet projection tables.
pub const DEFAULT_WALLET_POSTGRES_SCHEMA: &str = "wallet";
/// Default PostgreSQL connection pool size per process.
pub const DEFAULT_POSTGRES_MAX_CONNECTIONS: u16 = 32;
/// Default PostgreSQL TCP/TLS dial timeout in milliseconds.
pub const DEFAULT_POSTGRES_CONNECT_TIMEOUT_MS: u64 = 10_000;
/// Default PostgreSQL per-transaction `SET LOCAL statement_timeout` in milliseconds.
pub const DEFAULT_POSTGRES_STATEMENT_TIMEOUT_MS: u64 = 15_000;
/// Default AWS region label for Cloudflare R2 S3 requests.
pub const DEFAULT_SEGMENT_STORE_REGION: &str = "auto";
/// Default S3/HTTP object request timeout in milliseconds.
pub const DEFAULT_SEGMENT_STORE_REQUEST_TIMEOUT_MS: u64 = 30_000;

/// Selected canonical storage engine (`[storage].engine`).
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageEngine {
    /// Local canonical `RocksDB` primary or secondary stores (default).
    #[default]
    Rocksdb,
    /// Shared transactional `PostgreSQL` live tail + immutable external segments.
    Postgres,
}

impl StorageEngine {
    /// Stable lowercase configuration string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rocksdb => "rocksdb",
            Self::Postgres => "postgres",
        }
    }
}

impl fmt::Display for StorageEngine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for StorageEngine {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "rocksdb" => Ok(Self::Rocksdb),
            "postgres" => Ok(Self::Postgres),
            _ => Err("storage.engine must be `rocksdb` or `postgres`"),
        }
    }
}

/// TLS verification mode selected under `[storage.postgres].ssl_mode`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PostgresSslModeSetting {
    /// Plaintext TCP connection (loopback or local Docker only).
    Disable,
    /// Encrypted TLS without certificate chain verification.
    Require,
    /// Encrypted TLS verifying CA chain without SAN hostname check.
    VerifyCa,
    /// Full TLS certificate chain + hostname/SAN verification (default).
    #[default]
    VerifyFull,
}

impl PostgresSslModeSetting {
    /// Stable string label matching PostgreSQL libpq `sslmode`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }
}

impl FromStr for PostgresSslModeSetting {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "disable" => Ok(Self::Disable),
            "require" => Ok(Self::Require),
            "verify-ca" => Ok(Self::VerifyCa),
            "verify-full" => Ok(Self::VerifyFull),
            _ => Err(
                "storage.postgres.ssl_mode must be one of disable, require, verify-ca, verify-full",
            ),
        }
    }
}

/// S3 URL addressing scheme selected under `[storage.segment_store].addressing_style`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum S3AddressingStyleSetting {
    /// Path-style `<endpoint>/<bucket>/<prefix>/<shard>/<key>.zseg` (R2 default).
    #[default]
    Path,
    /// Virtual-hosted style `https://<bucket>.<host>/<prefix>/<shard>/<key>.zseg`.
    VirtualHosted,
}

impl S3AddressingStyleSetting {
    /// Stable lowercase label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Path => "path",
            Self::VirtualHosted => "virtual-hosted",
        }
    }
}

impl FromStr for S3AddressingStyleSetting {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "path" | "path-style" => Ok(Self::Path),
            "virtual-hosted" => Ok(Self::VirtualHosted),
            _ => Err("storage.segment_store.addressing_style must be `path` or `virtual-hosted`"),
        }
    }
}

/// `[storage.postgres]` configuration section shared by PostgreSQL writers and
/// serving readers.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PostgresStorageSection {
    /// Read-only PostgreSQL URL (`postgres://...`) for serving roles. Mutually exclusive with `read_url_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_url: Option<SecretInput>,
    /// File path containing the read-only PostgreSQL URL. Mutually exclusive with `read_url`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_url_path: Option<PathBuf>,
    /// Read-write PostgreSQL URL (`postgres://...`) for `zinder-ingest`. Mutually exclusive with `write_url_path` and rejected in `--readers-only`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_url: Option<SecretInput>,
    /// File path containing the read-write PostgreSQL URL. Mutually exclusive with `write_url` and rejected in `--readers-only`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_url_path: Option<PathBuf>,
    /// PostgreSQL URL (`postgres://...`) of the schema owner, read only by `zinder migrate apply`. Mutually exclusive with `migrate_url_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migrate_url: Option<SecretInput>,
    /// File path containing the schema owner's PostgreSQL URL. Mutually exclusive with `migrate_url`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migrate_url_path: Option<PathBuf>,
    /// Stable identifier for one ingest writer slot across restarts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer_id: Option<String>,
    /// PostgreSQL schema owning `zinder` canonical tables. Defaults to `zinder_canonical`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// PostgreSQL TLS verification policy: `disable`, `require`, `verify-ca`, or `verify-full`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssl_mode: Option<String>,
    /// Inline PEM CA certificate bundle overriding/augmenting system roots. Mutually exclusive with `ssl_root_cert_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssl_root_cert_pem: Option<SecretInput>,
    /// Path to PEM CA certificate bundle. Mutually exclusive with `ssl_root_cert_pem`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssl_root_cert_path: Option<PathBuf>,
    /// Maximum concurrent pooled PostgreSQL connections held by one process. Defaults to 8.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<u16>,
    /// PostgreSQL TCP + TLS dial timeout in milliseconds. Defaults to 10000.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u64>,
    /// Per-transaction `SET LOCAL statement_timeout` guard in milliseconds. Defaults to 15000.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statement_timeout_ms: Option<u64>,
}

impl PostgresStorageSection {
    /// Reports whether every field in `[storage.postgres]` is unset.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.read_url.is_none()
            && self.read_url_path.is_none()
            && self.write_url.is_none()
            && self.write_url_path.is_none()
            && self.migrate_url.is_none()
            && self.migrate_url_path.is_none()
            && self.writer_id.is_none()
            && self.schema.is_none()
            && self.ssl_mode.is_none()
            && self.ssl_root_cert_pem.is_none()
            && self.ssl_root_cert_path.is_none()
            && self.max_connections.is_none()
            && self.connect_timeout_ms.is_none()
            && self.statement_timeout_ms.is_none()
    }

    /// Builds a redacted `[storage.postgres]` view for `--print-config` output.
    #[must_use]
    pub fn from_resolved_redacted(
        resolved: &ResolvedPostgresPoolSettings,
        source: &Self,
        is_writer: bool,
    ) -> Self {
        let ssl_root_cert_path = source.ssl_root_cert_path.clone();
        let mut rendered = Self {
            schema: Some(resolved.schema_name.clone()),
            ssl_mode: Some(resolved.ssl_mode.as_str().to_owned()),
            ssl_root_cert_pem: (resolved.ca_cert_pem.is_some() && ssl_root_cert_path.is_none())
                .then(SecretInput::redacted_placeholder),
            ssl_root_cert_path,
            max_connections: Some(resolved.max_connections.get()),
            connect_timeout_ms: Some(
                u64::try_from(resolved.connect_timeout.as_millis()).unwrap_or(u64::MAX),
            ),
            statement_timeout_ms: Some(
                u64::try_from(resolved.statement_timeout.as_millis()).unwrap_or(u64::MAX),
            ),
            ..Self::default()
        };
        if is_writer {
            rendered.writer_id.clone_from(&source.writer_id);
            if let Some(path) = source.write_url_path.clone() {
                rendered.write_url_path = Some(path);
            } else {
                rendered.write_url = Some(SecretInput::redacted_placeholder());
            }
        }
        if source.read_url.is_some() {
            rendered.read_url = Some(SecretInput::redacted_placeholder());
        } else {
            rendered.read_url_path.clone_from(&source.read_url_path);
        }
        rendered
    }
}

/// `[wallet.postgres]` configuration section for PostgreSQL wallet projection
/// construction, following, and serving reads.
///
/// Unset connection URLs reuse `[storage.postgres]` URLs, while
/// [`Self::schema`] defaults to `"wallet"` and must stay distinct from
/// `[storage.postgres].schema`.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WalletPostgresSection {
    /// Read-only PostgreSQL URL (`postgres://...`) override for wallet readers. Mutually exclusive with `read_url_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_url: Option<SecretInput>,
    /// File path containing the read-only PostgreSQL URL override for wallet readers. Mutually exclusive with `read_url`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_url_path: Option<PathBuf>,
    /// Read-write PostgreSQL URL (`postgres://...`) override for `zinder-wallet-projector`. Mutually exclusive with `write_url_path` and rejected in `--readers-only`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_url: Option<SecretInput>,
    /// File path containing the read-write PostgreSQL URL override for `zinder-wallet-projector`. Mutually exclusive with `write_url` and rejected in `--readers-only`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_url_path: Option<PathBuf>,
    /// Stable identifier for one wallet projector writer slot across restarts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer_id: Option<String>,
    /// PostgreSQL schema owning `zinder` wallet projection tables. Defaults to `wallet`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
}

impl WalletPostgresSection {
    /// Reports whether every field in `[wallet.postgres]` is unset.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.read_url.is_none()
            && self.read_url_path.is_none()
            && self.write_url.is_none()
            && self.write_url_path.is_none()
            && self.writer_id.is_none()
            && self.schema.is_none()
    }

    /// Builds a redacted `[wallet.postgres]` view for `--print-config` output.
    #[must_use]
    pub fn from_resolved_redacted(
        resolved: &ResolvedPostgresPoolSettings,
        source: &Self,
        is_writer: bool,
    ) -> Self {
        let mut rendered = Self {
            schema: Some(resolved.schema_name.clone()),
            ..Self::default()
        };
        if is_writer {
            rendered.writer_id.clone_from(&source.writer_id);
            if source.write_url.is_some() {
                rendered.write_url = Some(SecretInput::redacted_placeholder());
            } else {
                rendered.write_url_path.clone_from(&source.write_url_path);
            }
        }
        if source.read_url.is_some() {
            rendered.read_url = Some(SecretInput::redacted_placeholder());
        } else {
            rendered.read_url_path.clone_from(&source.read_url_path);
        }
        rendered
    }
}

/// `[storage.segment_store]` configuration section selecting external immutable
/// settled-segment object storage (`fs`, `s3`, or `http`).
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SegmentStoreSection {
    /// Segment store backend: `fs`, `s3`, or `http`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    /// Local filesystem root when `backend = "fs"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    /// Read-only HTTP/HTTPS base URL when `backend = "http"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_base_url: Option<RedactedUrl>,
    /// S3/R2 API endpoint URL when `backend = "s3"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<RedactedUrl>,
    /// Bucket name when `backend = "s3"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    /// S3 `SigV4` region (`"auto"` for Cloudflare R2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Optional key prefix under the bucket or HTTP base URL.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// S3 URL addressing style (`path` default or `virtual-hosted`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addressing_style: Option<String>,
    /// Inline S3 access key identifier. Mutually exclusive with `access_key_id_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<SecretInput>,
    /// File path containing the S3 access key identifier. Mutually exclusive with `access_key_id`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access_key_id_path: Option<PathBuf>,
    /// Inline S3 secret access key. Mutually exclusive with `secret_access_key_path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<SecretInput>,
    /// File path containing the S3 secret access key. Mutually exclusive with `secret_access_key`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_access_key_path: Option<PathBuf>,
    /// Per-attempt HTTP request timeout in milliseconds. Defaults to 30000.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,
}

impl SegmentStoreSection {
    /// Reports whether every field in `[storage.segment_store]` is unset.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.backend.is_none()
            && self.path.is_none()
            && self.public_base_url.is_none()
            && self.endpoint.is_none()
            && self.bucket.is_none()
            && self.region.is_none()
            && self.prefix.is_none()
            && self.addressing_style.is_none()
            && self.access_key_id.is_none()
            && self.access_key_id_path.is_none()
            && self.secret_access_key.is_none()
            && self.secret_access_key_path.is_none()
            && self.request_timeout_ms.is_none()
    }

    /// Builds a redacted `[storage.segment_store]` view for `--print-config`.
    #[must_use]
    pub fn from_resolved_redacted(resolved: &ResolvedSegmentStoreSettings, source: &Self) -> Self {
        let access_key_id_path = source.access_key_id_path.clone();
        let secret_access_key_path = source.secret_access_key_path.clone();
        match resolved {
            ResolvedSegmentStoreSettings::Fs { path } => Self {
                backend: Some("fs".to_owned()),
                path: Some(path.clone()),
                ..Self::default()
            },
            ResolvedSegmentStoreSettings::Http {
                public_base_url,
                prefix,
                request_timeout,
            } => Self {
                backend: Some("http".to_owned()),
                public_base_url: Some(RedactedUrl::from_redacted_display(public_base_url.as_str())),
                prefix: (!prefix.is_empty()).then(|| prefix.clone()),
                request_timeout_ms: Some(
                    u64::try_from(request_timeout.as_millis()).unwrap_or(u64::MAX),
                ),
                ..Self::default()
            },
            ResolvedSegmentStoreSettings::S3 {
                endpoint,
                bucket,
                region,
                prefix,
                addressing_style,
                request_timeout,
                ..
            } => Self {
                backend: Some("s3".to_owned()),
                endpoint: Some(RedactedUrl::from_redacted_display(endpoint.as_str())),
                bucket: Some(bucket.clone()),
                region: Some(region.clone()),
                prefix: (!prefix.is_empty()).then(|| prefix.clone()),
                addressing_style: Some(addressing_style.as_str().to_owned()),
                access_key_id: access_key_id_path
                    .is_none()
                    .then(SecretInput::redacted_placeholder),
                access_key_id_path,
                secret_access_key: secret_access_key_path
                    .is_none()
                    .then(SecretInput::redacted_placeholder),
                secret_access_key_path,
                request_timeout_ms: Some(
                    u64::try_from(request_timeout.as_millis()).unwrap_or(u64::MAX),
                ),
                ..Self::default()
            },
        }
    }
}

/// Validated PostgreSQL connection pool settings resolved from [`PostgresStorageSection`].
#[derive(Clone, Debug)]
pub struct ResolvedPostgresPoolSettings {
    /// Connection URL (`postgres://...`).
    pub database_url: SecretString,
    /// Schema name owning canonical tables.
    pub schema_name: String,
    /// TLS verification policy.
    pub ssl_mode: PostgresSslModeSetting,
    /// Optional PEM CA certificate bundle.
    pub ca_cert_pem: Option<SecretString>,
    /// Maximum concurrent pooled connections.
    pub max_connections: NonZeroU16,
    /// Connection dial timeout.
    pub connect_timeout: Duration,
    /// Transaction statement timeout.
    pub statement_timeout: Duration,
}

/// Validated external settled-segment store settings resolved from [`SegmentStoreSection`].
#[derive(Clone, Debug)]
pub enum ResolvedSegmentStoreSettings {
    /// Local filesystem store root.
    Fs {
        /// Segment store root directory.
        path: PathBuf,
    },
    /// Read-only HTTP/HTTPS `Range` store.
    Http {
        /// Base URL for content-addressed segment objects.
        public_base_url: Url,
        /// Optional path prefix.
        prefix: String,
        /// Per-request timeout.
        request_timeout: Duration,
    },
    /// AWS `SigV4` S3/Cloudflare R2 store.
    S3 {
        /// S3 API endpoint URL.
        endpoint: Url,
        /// Target bucket name.
        bucket: String,
        /// Signing region name (`"auto"` for R2).
        region: String,
        /// Optional key prefix.
        prefix: String,
        /// URL addressing style.
        addressing_style: S3AddressingStyleSetting,
        /// S3 access key identifier.
        access_key_id: String,
        /// S3 secret access key.
        secret_access_key: SecretString,
        /// Per-request timeout.
        request_timeout: Duration,
    },
}

/// Resolves writer-role PostgreSQL pool settings (`storage.postgres.write_url*`).
pub fn resolve_postgres_writer_storage(
    section: &PostgresStorageSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    validate_optional_writer_id(section.writer_id.as_deref(), "storage.postgres.writer_id")?;
    let database_url = resolve_required_secret(
        section.write_url.as_ref(),
        section.write_url_path.as_deref(),
        "storage.postgres.write_url",
        "storage.postgres.write_url_path",
    )?;
    resolve_postgres_common(section, database_url)
}

/// Resolves reader-role PostgreSQL pool settings (`storage.postgres.read_url*`).
pub fn resolve_postgres_reader_storage(
    section: &PostgresStorageSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    let database_url = resolve_required_secret(
        section.read_url.as_ref(),
        section.read_url_path.as_deref(),
        "storage.postgres.read_url",
        "storage.postgres.read_url_path",
    )?;
    resolve_postgres_common(section, database_url)
}

/// Resolves the schema owner's PostgreSQL pool settings
/// (`storage.postgres.migrate_url*`) for `zinder migrate apply`.
pub fn resolve_postgres_owner_storage(
    section: &PostgresStorageSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    let database_url = resolve_required_secret(
        section.migrate_url.as_ref(),
        section.migrate_url_path.as_deref(),
        "storage.postgres.migrate_url",
        "storage.postgres.migrate_url_path",
    )?;
    resolve_postgres_common(section, database_url)
}

/// Resolves canonical reader-role PostgreSQL pool settings for `zinder-wallet-projector`.
///
/// Uses `storage.postgres.read_url*` when configured, falling back to
/// `storage.postgres.write_url*` when `read_url*` is omitted so single-credential
/// writer topologies do not need to duplicate the URL.
pub fn resolve_postgres_projector_canonical_reader_storage(
    section: &PostgresStorageSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    let read_override = resolve_optional_secret(
        section.read_url.as_ref(),
        section.read_url_path.as_deref(),
        "storage.postgres.read_url",
        "storage.postgres.read_url_path",
    )?;
    let database_url = match read_override {
        Some(url) => url,
        None => resolve_optional_secret(
            section.write_url.as_ref(),
            section.write_url_path.as_deref(),
            "storage.postgres.write_url",
            "storage.postgres.write_url_path",
        )?
        .ok_or(ConfigError::MissingField {
            field: "storage.postgres.read_url",
        })?,
    };
    resolve_postgres_common(section, database_url)
}

/// Resolves wallet writer-role PostgreSQL pool settings (`wallet.postgres.*`
/// overriding `storage.postgres.*`, with a distinct wallet schema).
pub fn resolve_postgres_wallet_writer_storage(
    storage: &PostgresStorageSection,
    wallet: &WalletPostgresSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    validate_optional_writer_id(wallet.writer_id.as_deref(), "wallet.postgres.writer_id")?;
    let wallet_schema = resolve_postgres_wallet_schema(storage, wallet)?;
    let override_url = resolve_optional_secret(
        wallet.write_url.as_ref(),
        wallet.write_url_path.as_deref(),
        "wallet.postgres.write_url",
        "wallet.postgres.write_url_path",
    )?;
    let database_url = match override_url {
        Some(url) => url,
        None => resolve_optional_secret(
            storage.write_url.as_ref(),
            storage.write_url_path.as_deref(),
            "storage.postgres.write_url",
            "storage.postgres.write_url_path",
        )?
        .ok_or(ConfigError::MissingField {
            field: "wallet.postgres.write_url",
        })?,
    };
    let mut resolved = resolve_postgres_common(storage, database_url)?;
    resolved.schema_name = wallet_schema;
    Ok(resolved)
}

/// Resolves wallet reader-role PostgreSQL pool settings (`wallet.postgres.*`
/// overriding `storage.postgres.*`, with a distinct wallet schema).
pub fn resolve_postgres_wallet_reader_storage(
    storage: &PostgresStorageSection,
    wallet: &WalletPostgresSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    let wallet_schema = resolve_postgres_wallet_schema(storage, wallet)?;
    let override_url = resolve_optional_secret(
        wallet.read_url.as_ref(),
        wallet.read_url_path.as_deref(),
        "wallet.postgres.read_url",
        "wallet.postgres.read_url_path",
    )?;
    let database_url = match override_url {
        Some(url) => url,
        None => resolve_optional_secret(
            storage.read_url.as_ref(),
            storage.read_url_path.as_deref(),
            "storage.postgres.read_url",
            "storage.postgres.read_url_path",
        )?
        .ok_or(ConfigError::MissingField {
            field: "wallet.postgres.read_url",
        })?,
    };
    let mut resolved = resolve_postgres_common(storage, database_url)?;
    resolved.schema_name = wallet_schema;
    Ok(resolved)
}

/// Resolves the schema owner's PostgreSQL pool settings for the wallet
/// schema, for `zinder migrate apply`: `storage.postgres.migrate_url*` with
/// `wallet.postgres.schema`.
pub fn resolve_postgres_wallet_owner_storage(
    storage: &PostgresStorageSection,
    wallet: &WalletPostgresSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    let wallet_schema = resolve_postgres_wallet_schema(storage, wallet)?;
    let mut resolved = resolve_postgres_owner_storage(storage)?;
    resolved.schema_name = wallet_schema;
    Ok(resolved)
}

fn resolve_postgres_wallet_schema(
    storage: &PostgresStorageSection,
    wallet: &WalletPostgresSection,
) -> Result<String, ConfigError> {
    let canonical_schema = storage
        .schema
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .unwrap_or(DEFAULT_POSTGRES_SCHEMA);
    let wallet_schema = match wallet.schema.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(ConfigError::invalid(
                    "wallet.postgres.schema must not be empty",
                ));
            }
            trimmed
        }
        None => DEFAULT_WALLET_POSTGRES_SCHEMA,
    };
    validate_postgres_schema_name(wallet_schema, "wallet.postgres.schema")?;
    if wallet_schema == canonical_schema {
        return Err(ConfigError::invalid(format!(
            "wallet.postgres.schema ({wallet_schema:?}) must not reuse the canonical schema ({canonical_schema:?})"
        )));
    }
    Ok(wallet_schema.to_owned())
}

fn validate_postgres_schema_name(raw: &str, field: &'static str) -> Result<(), ConfigError> {
    let valid_len = (1..=63).contains(&raw.len());
    let valid_first = raw
        .bytes()
        .next()
        .is_some_and(|ch| ch.is_ascii_lowercase() || ch == b'_');
    let valid_rest = raw
        .bytes()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'_');
    if !valid_len || !valid_first || !valid_rest {
        return Err(ConfigError::invalid(format!(
            "{field} '{raw}' must be a lowercase ASCII PostgreSQL identifier ^[a-z_][a-z0-9_]{{0,62}}$"
        )));
    }
    if raw.starts_with("pg_") || raw == "information_schema" {
        return Err(ConfigError::invalid(format!(
            "{field} '{raw}' targets a reserved PostgreSQL namespace"
        )));
    }
    Ok(())
}

fn validate_optional_writer_id(
    writer_id: Option<&str>,
    field: &'static str,
) -> Result<(), ConfigError> {
    if let Some(id) = writer_id
        && (id.is_empty() || id.trim() != id || id.contains(char::is_control))
    {
        return Err(ConfigError::invalid(format!(
            "{field} must be nonempty and contain no control characters or surrounding whitespace"
        )));
    }
    Ok(())
}

/// Resolves external settled-segment store settings from [`SegmentStoreSection`].
pub fn resolve_segment_store_settings(
    section: &SegmentStoreSection,
    require_writable: bool,
) -> Result<ResolvedSegmentStoreSettings, ConfigError> {
    let backend_raw = section
        .backend
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .ok_or(ConfigError::MissingField {
            field: "storage.segment_store.backend",
        })?;
    let request_timeout_ms = match section.request_timeout_ms {
        Some(0) => {
            return Err(ConfigError::invalid(
                "storage.segment_store.request_timeout_ms must be greater than zero",
            ));
        }
        Some(ms) => ms,
        None => DEFAULT_SEGMENT_STORE_REQUEST_TIMEOUT_MS,
    };
    let request_timeout = Duration::from_millis(request_timeout_ms);
    let prefix = section.prefix.clone().unwrap_or_default();

    match backend_raw {
        "fs" => {
            let path = validate_optional_path(section.path.clone(), "storage.segment_store.path")?
                .ok_or(ConfigError::MissingField {
                    field: "storage.segment_store.path",
                })?;
            Ok(ResolvedSegmentStoreSettings::Fs { path })
        }
        "http" => {
            if require_writable {
                return Err(ConfigError::invalid(
                    "storage.segment_store.backend = \"http\" is read-only and cannot be used by writer roles",
                ));
            }
            let url_str = section
                .public_base_url
                .as_ref()
                .map(RedactedUrl::as_str)
                .ok_or(ConfigError::MissingField {
                    field: "storage.segment_store.public_base_url",
                })?;
            let public_base_url = Url::parse(url_str).map_err(|error| {
                ConfigError::invalid(format!(
                    "storage.segment_store.public_base_url is not a valid URL: {error}"
                ))
            })?;
            Ok(ResolvedSegmentStoreSettings::Http {
                public_base_url,
                prefix,
                request_timeout,
            })
        }
        "s3" => resolve_s3_segment_store(section, prefix, request_timeout),
        other => Err(ConfigError::invalid(format!(
            "storage.segment_store.backend must be `fs`, `s3`, or `http`; got {other:?}"
        ))),
    }
}

fn resolve_s3_segment_store(
    section: &SegmentStoreSection,
    prefix: String,
    request_timeout: Duration,
) -> Result<ResolvedSegmentStoreSettings, ConfigError> {
    let endpoint_str =
        section
            .endpoint
            .as_ref()
            .map(RedactedUrl::as_str)
            .ok_or(ConfigError::MissingField {
                field: "storage.segment_store.endpoint",
            })?;
    let endpoint = Url::parse(endpoint_str).map_err(|error| {
        ConfigError::invalid(format!(
            "storage.segment_store.endpoint is not a valid URL: {error}"
        ))
    })?;
    let bucket = section
        .bucket
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .ok_or(ConfigError::MissingField {
            field: "storage.segment_store.bucket",
        })?
        .to_owned();
    let region = section
        .region
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .unwrap_or(DEFAULT_SEGMENT_STORE_REGION)
        .to_owned();
    let addressing_style = section
        .addressing_style
        .as_deref()
        .map_or(Ok(S3AddressingStyleSetting::Path), str::parse)
        .map_err(ConfigError::invalid)?;
    let access_key_id = resolve_required_secret(
        section.access_key_id.as_ref(),
        section.access_key_id_path.as_deref(),
        "storage.segment_store.access_key_id",
        "storage.segment_store.access_key_id_path",
    )?;
    let secret_access_key = resolve_required_secret(
        section.secret_access_key.as_ref(),
        section.secret_access_key_path.as_deref(),
        "storage.segment_store.secret_access_key",
        "storage.segment_store.secret_access_key_path",
    )?;
    Ok(ResolvedSegmentStoreSettings::S3 {
        endpoint,
        bucket,
        region,
        prefix,
        addressing_style,
        access_key_id: secrecy::ExposeSecret::expose_secret(&access_key_id).to_owned(),
        secret_access_key,
        request_timeout,
    })
}

fn resolve_postgres_common(
    section: &PostgresStorageSection,
    database_url: SecretString,
) -> Result<ResolvedPostgresPoolSettings, ConfigError> {
    let schema_name = section
        .schema
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .unwrap_or(DEFAULT_POSTGRES_SCHEMA)
        .to_owned();
    let ssl_mode = section
        .ssl_mode
        .as_deref()
        .map_or(Ok(PostgresSslModeSetting::VerifyFull), str::parse)
        .map_err(ConfigError::invalid)?;
    let ca_cert_pem = resolve_optional_secret(
        section.ssl_root_cert_pem.as_ref(),
        section.ssl_root_cert_path.as_deref(),
        "storage.postgres.ssl_root_cert_pem",
        "storage.postgres.ssl_root_cert_path",
    )?;
    let max_connections_raw = match section.max_connections {
        Some(0) => {
            return Err(ConfigError::invalid(
                "storage.postgres.max_connections must be greater than zero",
            ));
        }
        Some(count) => count,
        None => DEFAULT_POSTGRES_MAX_CONNECTIONS,
    };
    let max_connections = NonZeroU16::new(max_connections_raw).ok_or_else(|| {
        ConfigError::invalid("storage.postgres.max_connections must be greater than zero")
    })?;
    let connect_timeout_ms = match section.connect_timeout_ms {
        Some(0) => {
            return Err(ConfigError::invalid(
                "storage.postgres.connect_timeout_ms must be greater than zero",
            ));
        }
        Some(ms) => ms,
        None => DEFAULT_POSTGRES_CONNECT_TIMEOUT_MS,
    };
    let statement_timeout_ms = match section.statement_timeout_ms {
        Some(0) => {
            return Err(ConfigError::invalid(
                "storage.postgres.statement_timeout_ms must be greater than zero",
            ));
        }
        Some(ms) => ms,
        None => DEFAULT_POSTGRES_STATEMENT_TIMEOUT_MS,
    };
    Ok(ResolvedPostgresPoolSettings {
        database_url,
        schema_name,
        ssl_mode,
        ca_cert_pem,
        max_connections,
        connect_timeout: Duration::from_millis(connect_timeout_ms),
        statement_timeout: Duration::from_millis(statement_timeout_ms),
    })
}

fn resolve_required_secret(
    inline: Option<&SecretInput>,
    path: Option<&Path>,
    inline_field: &'static str,
    path_field: &'static str,
) -> Result<SecretString, ConfigError> {
    resolve_optional_secret(inline, path, inline_field, path_field)?.ok_or(
        ConfigError::MissingField {
            field: inline_field,
        },
    )
}

fn resolve_optional_secret(
    inline: Option<&SecretInput>,
    path: Option<&Path>,
    inline_field: &'static str,
    path_field: &'static str,
) -> Result<Option<SecretString>, ConfigError> {
    let validated_path = validate_optional_path(path.map(Path::to_path_buf), path_field)?;
    match (inline, validated_path) {
        (Some(_), Some(_)) => Err(ConfigError::invalid(format!(
            "{path_field} and {inline_field} are mutually exclusive"
        ))),
        (Some(secret), None) => Ok(Some(SecretString::from(secret.expose_secret().to_owned()))),
        (None, Some(file_path)) => {
            let contents = fs::read_to_string(&file_path).map_err(|source| {
                ConfigError::invalid(format!(
                    "failed to read {path_field} ({}): {source}",
                    file_path.display()
                ))
            })?;
            let trimmed = contents.trim();
            if trimmed.is_empty() {
                return Err(ConfigError::invalid(format!(
                    "{path_field} ({}) must not be empty",
                    file_path.display()
                )));
            }
            Ok(Some(SecretString::from(trimmed.to_owned())))
        }
        (None, None) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use secrecy::ExposeSecret as _;

    use super::*;

    fn base_storage_section() -> Result<PostgresStorageSection, ConfigError> {
        Ok(PostgresStorageSection {
            read_url: Some(
                SecretInput::new("postgres://canon_ro@127.0.0.1:5432/zinder")
                    .map_err(ConfigError::invalid)?,
            ),
            write_url: Some(
                SecretInput::new("postgres://canon_rw@127.0.0.1:5432/zinder")
                    .map_err(ConfigError::invalid)?,
            ),
            ..PostgresStorageSection::default()
        })
    }

    #[test]
    fn wallet_postgres_reuses_storage_urls_and_defaults_schema_to_wallet() -> Result<(), ConfigError>
    {
        let storage = base_storage_section()?;
        let wallet = WalletPostgresSection::default();

        let writer = resolve_postgres_wallet_writer_storage(&storage, &wallet)?;
        assert_eq!(writer.schema_name, DEFAULT_WALLET_POSTGRES_SCHEMA);
        assert_eq!(
            writer.database_url.expose_secret(),
            "postgres://canon_rw@127.0.0.1:5432/zinder"
        );

        let reader = resolve_postgres_wallet_reader_storage(&storage, &wallet)?;
        assert_eq!(reader.schema_name, DEFAULT_WALLET_POSTGRES_SCHEMA);
        assert_eq!(
            reader.database_url.expose_secret(),
            "postgres://canon_ro@127.0.0.1:5432/zinder"
        );
        Ok(())
    }

    #[test]
    fn wallet_postgres_url_overrides_take_precedence() -> Result<(), ConfigError> {
        let storage = base_storage_section()?;
        let wallet = WalletPostgresSection {
            read_url: Some(
                SecretInput::new("postgres://wallet_ro@127.0.0.1:5433/wallet_db")
                    .map_err(ConfigError::invalid)?,
            ),
            write_url: Some(
                SecretInput::new("postgres://wallet_rw@127.0.0.1:5433/wallet_db")
                    .map_err(ConfigError::invalid)?,
            ),
            schema: Some("custom_wallet".to_owned()),
            writer_id: Some("wallet-slot-1".to_owned()),
            ..WalletPostgresSection::default()
        };

        let writer = resolve_postgres_wallet_writer_storage(&storage, &wallet)?;
        assert_eq!(writer.schema_name, "custom_wallet");
        assert_eq!(
            writer.database_url.expose_secret(),
            "postgres://wallet_rw@127.0.0.1:5433/wallet_db"
        );

        let reader = resolve_postgres_wallet_reader_storage(&storage, &wallet)?;
        assert_eq!(reader.schema_name, "custom_wallet");
        assert_eq!(
            reader.database_url.expose_secret(),
            "postgres://wallet_ro@127.0.0.1:5433/wallet_db"
        );
        Ok(())
    }

    #[test]
    fn wallet_postgres_rejects_reusing_canonical_schema_or_invalid_identifiers()
    -> Result<(), ConfigError> {
        let mut storage = base_storage_section()?;
        let same_as_default = WalletPostgresSection {
            schema: Some(DEFAULT_POSTGRES_SCHEMA.to_owned()),
            ..WalletPostgresSection::default()
        };
        assert!(resolve_postgres_wallet_writer_storage(&storage, &same_as_default).is_err());

        storage.schema = Some("wallet".to_owned());
        let defaulted_wallet = WalletPostgresSection::default();
        assert!(resolve_postgres_wallet_writer_storage(&storage, &defaulted_wallet).is_err());

        let invalid_schema = WalletPostgresSection {
            schema: Some("pg_catalog_bad".to_owned()),
            ..WalletPostgresSection::default()
        };
        assert!(resolve_postgres_wallet_writer_storage(&storage, &invalid_schema).is_err());

        let invalid_writer_id = WalletPostgresSection {
            writer_id: Some(" leading-space".to_owned()),
            ..WalletPostgresSection::default()
        };
        assert!(resolve_postgres_wallet_writer_storage(&storage, &invalid_writer_id).is_err());
        Ok(())
    }

    #[test]
    fn projector_canonical_reader_falls_back_to_write_url_when_read_url_unset()
    -> Result<(), ConfigError> {
        let storage = PostgresStorageSection {
            write_url: Some(
                SecretInput::new("postgres://canon_rw@127.0.0.1:5432/zinder")
                    .map_err(ConfigError::invalid)?,
            ),
            ..PostgresStorageSection::default()
        };
        let resolved = resolve_postgres_projector_canonical_reader_storage(&storage)?;
        assert_eq!(resolved.schema_name, DEFAULT_POSTGRES_SCHEMA);
        assert_eq!(
            resolved.database_url.expose_secret(),
            "postgres://canon_rw@127.0.0.1:5432/zinder"
        );
        Ok(())
    }

    #[test]
    fn fallback_postgres_url_mutual_exclusion_and_missing_errors_name_exact_fields()
    -> Result<(), ConfigError> {
        let mut storage = PostgresStorageSection {
            write_url: Some(
                SecretInput::new("postgres://canon_rw@127.0.0.1:5432/zinder")
                    .map_err(ConfigError::invalid)?,
            ),
            write_url_path: Some(PathBuf::from("/etc/zinder/write_url")),
            ..PostgresStorageSection::default()
        };
        let canon_reader_err = resolve_postgres_projector_canonical_reader_storage(&storage)
            .err()
            .ok_or_else(|| ConfigError::invalid("expected mutual exclusion error"))?
            .to_string();
        assert!(
            canon_reader_err.contains("storage.postgres.write_url_path")
                && canon_reader_err.contains("storage.postgres.write_url")
                && !canon_reader_err.contains("storage.postgres.read_url"),
            "{canon_reader_err}"
        );

        let wallet = WalletPostgresSection::default();
        let wallet_writer_err = resolve_postgres_wallet_writer_storage(&storage, &wallet)
            .err()
            .ok_or_else(|| ConfigError::invalid("expected mutual exclusion error"))?
            .to_string();
        assert!(
            wallet_writer_err.contains("storage.postgres.write_url_path")
                && wallet_writer_err.contains("storage.postgres.write_url")
                && !wallet_writer_err.contains("wallet.postgres.write_url"),
            "{wallet_writer_err}"
        );

        storage.write_url = None;
        storage.write_url_path = None;
        storage.read_url = Some(
            SecretInput::new("postgres://canon_ro@127.0.0.1:5432/zinder")
                .map_err(ConfigError::invalid)?,
        );
        storage.read_url_path = Some(PathBuf::from("/etc/zinder/read_url"));
        let wallet_reader_err = resolve_postgres_wallet_reader_storage(&storage, &wallet)
            .err()
            .ok_or_else(|| ConfigError::invalid("expected mutual exclusion error"))?
            .to_string();
        assert!(
            wallet_reader_err.contains("storage.postgres.read_url_path")
                && wallet_reader_err.contains("storage.postgres.read_url")
                && !wallet_reader_err.contains("wallet.postgres.read_url"),
            "{wallet_reader_err}"
        );

        let empty_storage = PostgresStorageSection::default();
        assert!(matches!(
            resolve_postgres_projector_canonical_reader_storage(&empty_storage),
            Err(ConfigError::MissingField {
                field: "storage.postgres.read_url"
            })
        ));
        assert!(matches!(
            resolve_postgres_wallet_writer_storage(&empty_storage, &wallet),
            Err(ConfigError::MissingField {
                field: "wallet.postgres.write_url"
            })
        ));
        assert!(matches!(
            resolve_postgres_wallet_reader_storage(&empty_storage, &wallet),
            Err(ConfigError::MissingField {
                field: "wallet.postgres.read_url"
            })
        ));
        Ok(())
    }
}
