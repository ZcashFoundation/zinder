//! Shared and role-scoped config sections forming [`crate::ZinderConfig`].
//!
//! Each module owns one section (or the role-specific sections in [`roles`]) of
//! the canonical TOML layout (`docs/reference/configuration.md`). Section
//! structs are assembled directly in [`crate::ZinderConfig`] and wired with
//! runtime defaults via [`crate::ConfigLoader`].

pub mod defaults;
mod deployment;
mod ingest_control;
mod observability;
mod ops;
mod projector_control;
mod retention;
mod roles;
mod security;
mod storage;

pub use deployment::{DeploymentProfile, DeploymentSection, resolve_manual_raw_blob_retention};
pub use ingest_control::{
    IngestControlSection, ResolvedIngestControlReader, ResolvedIngestControlWriter,
    resolve_engine_ingest_control_reader, resolve_ingest_control_reader,
    resolve_ingest_control_writer, resolve_ingest_control_writer_with_data_dir,
};
pub use observability::ObservabilityConfig;
pub use ops::{OpsSection, resolve_ops_listen_addr};
pub use projector_control::{
    ProjectorControlSection, ResolvedProjectorControl, resolve_projector_control,
    resolve_projector_control_with_data_dir,
};
pub use retention::{
    DEFAULT_EPOCH_PIN_RETENTION_SECONDS, ResolvedRetention, RetentionSection, resolve_retention,
    validate_chain_event_retention_covers_serving_window,
};
pub use roles::{
    CipherscanSection, CompatSection, CompatServing, ExplorerSection, IngestConstructionSection,
    IngestCoverage, IngestFollowSection, IngestMempoolSection, IngestPhaseClassificationSection,
    IngestRunOverridesSection, IngestSection, IngestSpentOutputRecordingSection,
    IngestTreeStateDensificationSection, IngestTreeStateVerificationSection, MaterializerSection,
    ProjectorBuildSection, ProjectorFollowSection, ProjectorSection, QuerySection,
    TreeStateSelectionName,
};
mod postgres_storage;

pub use postgres_storage::{
    DEFAULT_POSTGRES_CONNECT_TIMEOUT_MS, DEFAULT_POSTGRES_MAX_CONNECTIONS, DEFAULT_POSTGRES_SCHEMA,
    DEFAULT_POSTGRES_STATEMENT_TIMEOUT_MS, DEFAULT_SEGMENT_STORE_REGION,
    DEFAULT_SEGMENT_STORE_REQUEST_TIMEOUT_MS, DEFAULT_WALLET_POSTGRES_SCHEMA,
    PostgresSslModeSetting, PostgresStorageSection, ResolvedPostgresPoolSettings,
    ResolvedSegmentStoreSettings, S3AddressingStyleSetting, SegmentStoreSection, StorageEngine,
    WalletPostgresSection, resolve_postgres_owner_storage,
    resolve_postgres_projector_canonical_reader_storage, resolve_postgres_reader_storage,
    resolve_postgres_wallet_owner_storage, resolve_postgres_wallet_reader_storage,
    resolve_postgres_wallet_writer_storage, resolve_postgres_writer_storage,
    resolve_segment_store_settings,
};
pub use security::{DEFAULT_ALLOW_PUBLIC_BIND, SecuritySection, resolve_allow_public_bind};
pub use storage::{
    ResolvedCanonicalSecondaryStorage, ResolvedSecondaryStorage, RocksDbResourceBudgetSection,
    StorageRoleSection, StorageSection, WalletSection, derive_canonical_path,
    derive_canonical_secondary_path, derive_checkpoints_path, derive_explorer_secondary_path,
    derive_wallet_path, derive_wallet_secondary_path, resolve_canonical_reader_rocksdb_budget,
    resolve_canonical_secondary_storage, resolve_canonical_writer_rocksdb_budget,
    resolve_materialized_view_reader_rocksdb_budget,
    resolve_materialized_view_writer_rocksdb_budget, resolve_postgres_reader_timing,
    resolve_secondary_storage, resolve_wallet_projection_reader_rocksdb_budget,
    resolve_wallet_projection_writer_rocksdb_budget, validate_optional_data_dir,
};
