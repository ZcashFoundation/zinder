//! Edge snapshot and public settled-segment pool export, availability signing,
//! publication, and validator-attested bootstrap commands.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Write},
    num::NonZeroU32,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use clap::{Args, Subcommand};
use reqwest::{
    Client, Url,
    header::{ACCEPT_ENCODING, CACHE_CONTROL},
};
use secrecy::SecretString;
use sha2::{Digest, Sha256};
use zinder_core::{
    BlockHeight, BlockId, Network, NetworkUpgradeActivations, SubtreeRootArtifact,
    wire::decode_zinder_native_chain_name,
};
use zinder_segment_store::{
    ResumableDownloadOptions, ResumableDownloadRequest, S3SegmentBlobStore,
    S3SegmentBlobStoreConfig, SegmentBlobError, download_resumable_to_file,
};
use zinder_segments::{
    AvailabilityArtifactRef, AvailabilityEnvelopeV1, AvailabilityRecordV1, AvailabilitySignatureV1,
    AvailabilityStatus, DEFAULT_AVAILABILITY_TTL_SECONDS, MAX_AVAILABILITY_ENVELOPE_BYTES,
    POOL_AVAILABILITY_FILE_NAME, POOL_TRACKS_PREFIX, PoolCatalogV1, VerifiedAvailability,
    pool_checkpoint_file_relative_path, pool_track_availability_relative_path, validate_track_id,
};
use zinder_source::{
    NodeSource, SourceError,
    decode::{DecodeError, DecodedBlock, DecodedTransaction, decode_block},
};
use zinder_store::{
    CanonicalReorgPolicy, RocksDbCanonicalStore,
    edge_snapshot::{
        DEFAULT_SPOT_CHECK_BLOCKS, EdgeSnapshotAttestation, EdgeSnapshotBootstrap,
        EdgeSnapshotDestination, EdgeSnapshotError, EdgeSnapshotManifest, EdgeSnapshotStoreConfig,
        MANIFEST_FILE, MAX_MANIFEST_BYTES, PoolCheckpointManifestV1, PoolTrustState,
        SIGNATURE_FILE, export_edge_snapshot, export_pool_snapshot,
        finalize_bootstrapped_pool_store, prepare_bootstrapped_store,
        sign_availability_payload_with_key_file, verify_pool_availability_envelope,
    },
};

use crate::configured_first_available_height;

use super::{
    IngestConfigError, IngestConfigOverrides, config, ingest_node_endpoint_for_target,
    validate_indexer_endpoint,
};

const RESUME_ETAGS_FILE: &str = "resume-etags.json";

/// Edge-snapshot and public settled-segment pool commands.
#[derive(Debug, Subcommand)]
pub enum SnapshotCommand {
    /// Create a publisher-signed bundle from a settled canonical store.
    ExportEdgeSnapshot(ExportArgs),
    /// Export a settled canonical store into the public v1 pool layout.
    ExportPoolSnapshot(Box<ExportPoolArgs>),
    /// Prepare, sign, or assemble a v1 availability envelope (supports KMS/offline keys).
    SignAvailability(Box<SignAvailabilityArgs>),
    /// Publish a signed availability envelope to a local pool directory or S3/R2 bucket.
    PublishAvailability(Box<PublishAvailabilityArgs>),
    /// Verify a snapshot or pool availability track against publisher keys and validator.
    BootstrapFromSnapshot(Box<BootstrapArgs>),
}

/// CLI arguments for exporting a signed canonical edge snapshot.
#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Destination directory for the signed bundle.
    #[arg(long)]
    pub output_dir: PathBuf,
    /// File containing the DER-encoded Ed25519 PKCS#8 signing key.
    #[arg(long)]
    pub signing_key: PathBuf,
}

/// CLI arguments for exporting a canonical store into the public v1 pool layout.
#[derive(Debug, Args)]
pub struct ExportPoolArgs {
    /// Destination directory for the v1 pool layout (`v1/objects`, `v1/catalogs`, `v1/checkpoints`).
    #[arg(long)]
    pub output_dir: PathBuf,
    /// Optional track identifier used when emitting an unsigned availability payload.
    #[arg(long)]
    pub track_id: Option<String>,
    /// Monotonic availability revision (`>= 1`) when emitting an unsigned availability payload.
    #[arg(long)]
    pub revision: Option<u64>,
    /// Publication TTL in seconds (default `86400`, 24 hours).
    #[arg(long, default_value_t = DEFAULT_AVAILABILITY_TTL_SECONDS)]
    pub ttl_seconds: u64,
    /// Optional output path for the unsigned canonical `AvailabilityRecordV1` payload JSON.
    #[arg(long)]
    pub availability_payload_out: Option<PathBuf>,
}

/// CLI arguments for preparing, signing, or assembling a v1 availability envelope.
#[derive(Debug, Args)]
pub struct SignAvailabilityArgs {
    /// Path to an existing unsigned `AvailabilityRecordV1` payload JSON file.
    #[arg(long)]
    pub payload: Option<PathBuf>,
    /// Track identifier when constructing a new record (such as `--withdraw`).
    #[arg(long)]
    pub track_id: Option<String>,
    /// Network name (`zcash-mainnet`, `zcash-testnet`, `zcash-regtest`) when constructing a record.
    #[arg(long)]
    pub network: Option<String>,
    /// Monotonic revision (`>= 1`) when constructing a new record.
    #[arg(long)]
    pub revision: Option<u64>,
    /// Publication TTL in seconds (default `86400`, 24 hours).
    #[arg(long, default_value_t = DEFAULT_AVAILABILITY_TTL_SECONDS)]
    pub ttl_seconds: u64,
    /// Emit a `status = "withdrawn"` availability record instead of an active publication.
    #[arg(long)]
    pub withdraw: bool,
    /// Optional human-readable reason recorded on a `--withdraw` publication.
    #[arg(long)]
    pub withdrawal_reason: Option<String>,
    /// Write the canonical unsigned payload bytes for offline or KMS signing and exit.
    #[arg(long)]
    pub prepare_out: Option<PathBuf>,
    /// Local DER-encoded Ed25519 PKCS#8 signing key file. Repeatable for dual-signing overlap.
    #[arg(long)]
    pub signing_key: Vec<PathBuf>,
    /// External KMS/HSM signature formatted as `<key_id>:<128-hex-chars>`. Repeatable.
    #[arg(long)]
    pub external_signature: Vec<String>,
    /// Output path for the assembled signed `AvailabilityEnvelopeV1` JSON (`<= 64 KiB`).
    #[arg(long)]
    pub output: Option<PathBuf>,
}

/// CLI arguments for publishing a signed availability envelope.
#[derive(Debug, Args)]
pub struct PublishAvailabilityArgs {
    /// Path to the signed `AvailabilityEnvelopeV1` JSON file.
    #[arg(long)]
    pub envelope: PathBuf,
    /// Local pool root directory (writes `v1/tracks/<track_id>/availability.v1.json` atomically).
    #[arg(long, conflicts_with = "s3_endpoint")]
    pub pool_dir: Option<PathBuf>,
    /// Remote S3/R2 endpoint URL (publishes with `Cache-Control: no-store, no-cache, max-age=0, must-revalidate`).
    #[arg(long, conflicts_with = "pool_dir")]
    pub s3_endpoint: Option<Url>,
    /// Target S3/R2 bucket name.
    #[arg(long)]
    pub s3_bucket: Option<String>,
    /// S3/R2 region name (default `"auto"` for Cloudflare R2).
    #[arg(long, default_value = "auto")]
    pub s3_region: String,
    /// Optional S3/R2 object key prefix.
    #[arg(long, default_value = "")]
    pub s3_prefix: String,
    /// S3/R2 access key ID.
    #[arg(long)]
    pub s3_access_key_id: Option<String>,
    /// Environment variable name holding the S3/R2 secret access key.
    #[arg(long)]
    pub s3_secret_access_key_env: Option<String>,
}

/// CLI arguments for bootstrapping a canonical store from a snapshot or public pool.
#[derive(Debug, Args)]
pub struct BootstrapArgs {
    /// Legacy local bundle directory or HTTP(S) base URL (`zinder-edge-snapshot.v1`).
    #[arg(
        long,
        conflicts_with = "availability_url",
        required_unless_present = "availability_url"
    )]
    pub source: Option<String>,
    /// Public pool track availability URL (`https://.../v1/tracks/<track_id>/availability.v1.json`).
    #[arg(long, conflicts_with = "source", required_unless_present = "source")]
    pub availability_url: Option<String>,
    /// Trusted raw Ed25519 public key as 64 hexadecimal characters. Repeatable.
    #[arg(long, required = true, value_parser = parse_public_key)]
    pub public_key: Vec<[u8; 32]>,
    /// Number of random retained blocks to compare, plus the snapshot boundary.
    #[arg(long, default_value_t = DEFAULT_SPOT_CHECK_BLOCKS)]
    pub spot_check_blocks: NonZeroU32,
    /// Minimum accepted availability revision for `--availability-url`.
    #[arg(long)]
    pub min_revision: Option<u64>,
    /// Test-only escape hatch allowing `http://` URLs with `--availability-url`.
    #[arg(long, hide = true)]
    pub allow_insecure_http: bool,
}

fn parse_public_key(key: &str) -> Result<[u8; 32], &'static str> {
    let mut bytes = [0; 32];
    hex::decode_to_slice(key, &mut bytes)
        .map_err(|_| "expected 64 hexadecimal characters for the Ed25519 public key")?;
    Ok(bytes)
}

/// Error returned while exporting, signing, publishing, or bootstrapping snapshots.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotCommandError {
    /// Snapshot bundle format or verification failed.
    #[error(transparent)]
    Snapshot(#[from] EdgeSnapshotError),
    /// Ingest configuration resolution failed.
    #[error(transparent)]
    Config(#[from] IngestConfigError),
    /// Canonical store read or creation failed.
    #[error(transparent)]
    Store(#[from] zinder_store::CanonicalStoreError),
    /// Segment blob transfer or S3 publication failed.
    #[error(transparent)]
    BlobStore(#[from] SegmentBlobError),
    /// Upstream validator RPC failed.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// Local filesystem operation failed.
    #[error("snapshot I/O failed: {0}")]
    Io(#[from] io::Error),
    /// Remote bundle HTTP download failed.
    #[error("snapshot HTTP request failed: {0}")]
    Http(reqwest::Error),
    /// Validator attestation or pool contract refused the operation.
    #[error("snapshot refused: {0}")]
    Refused(&'static str),
    /// Detailed refusal carrying dynamic diagnostic context.
    #[error("snapshot refused: {0}")]
    RefusedDetail(String),
}

impl From<reqwest::Error> for SnapshotCommandError {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

/// Executes an edge-snapshot or public pool command.
pub async fn run(
    command: SnapshotCommand,
    config_path: Option<PathBuf>,
    overrides: IngestConfigOverrides,
) -> Result<(), SnapshotCommandError> {
    match command {
        SnapshotCommand::SignAvailability(args) => return run_sign_availability(&args),
        SnapshotCommand::PublishAvailability(args) => {
            return run_publish_availability(&args).await;
        }
        SnapshotCommand::ExportEdgeSnapshot(_)
        | SnapshotCommand::ExportPoolSnapshot(_)
        | SnapshotCommand::BootstrapFromSnapshot(_) => {}
    }
    let runtime = config::load_ingest_config(config_path, overrides)?.runtime_config;
    if runtime.storage_engine == zinder_runtime::StorageEngine::Postgres {
        return Err(
            IngestConfigError::from(zinder_runtime::ConfigError::invalid(
                "zinder snapshot requires storage.engine = \"rocksdb\"",
            ))
            .into(),
        );
    }
    validate_indexer_endpoint(runtime.node_source, "node", &runtime.node)?;
    let validator = ingest_node_endpoint_for_target(runtime.node_source, &runtime.node)?;
    let activations = validator.fetch_network_upgrade_activations().await?;
    if activations.network() != runtime.node.network {
        return Err(SnapshotCommandError::Refused("validator network mismatch"));
    }
    let policy = CanonicalReorgPolicy::new(runtime.reorg_window_blocks)
        .map_err(crate::CanonicalWriterError::from)
        .map_err(IngestConfigError::from)?;
    let required_first_available_height =
        configured_first_available_height(runtime.run_overrides.checkpoint_height);
    let store_config = EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: runtime.raw_blob_policy.to_retention(),
        light_client_proofs: runtime.light_client_proofs,
        reorg_policy: policy,
        required_first_available_height,
        resource_budget: runtime.canonical_rocksdb_budget,
    };
    dispatch_store_command(
        command,
        &runtime.storage_path,
        store_config,
        &validator,
        policy,
    )
    .await
}

async fn dispatch_store_command(
    command: SnapshotCommand,
    storage_path: &Path,
    store_config: EdgeSnapshotStoreConfig<'_>,
    validator: &impl NodeSource,
    policy: CanonicalReorgPolicy,
) -> Result<(), SnapshotCommandError> {
    match command {
        SnapshotCommand::ExportEdgeSnapshot(args) => {
            let mut store = open_owner_store(storage_path, &store_config, policy)?;
            export_edge_snapshot(&mut store, &args.output_dir, &args.signing_key)?;
        }
        SnapshotCommand::ExportPoolSnapshot(args) => {
            let mut store = open_owner_store(storage_path, &store_config, policy)?;
            run_export_pool_snapshot(&mut store, &args)?;
        }
        SnapshotCommand::BootstrapFromSnapshot(args) => {
            bootstrap(&args, storage_path, store_config, validator, policy).await?;
        }
        SnapshotCommand::SignAvailability(_) | SnapshotCommand::PublishAvailability(_) => {}
    }
    Ok(())
}

fn open_owner_store(
    storage_path: &Path,
    store_config: &EdgeSnapshotStoreConfig<'_>,
    policy: CanonicalReorgPolicy,
) -> Result<RocksDbCanonicalStore, SnapshotCommandError> {
    Ok(RocksDbCanonicalStore::open_ready_with_light_client_proofs(
        storage_path,
        store_config.activations,
        store_config.raw_blob_retention,
        policy,
        store_config.resource_budget,
        store_config.light_client_proofs,
    )?)
}

fn run_export_pool_snapshot(
    store: &mut RocksDbCanonicalStore,
    args: &ExportPoolArgs,
) -> Result<(), SnapshotCommandError> {
    let summary = export_pool_snapshot(store, &args.output_dir)?;
    if let Some(payload_out) = &args.availability_payload_out {
        let track_id = args.track_id.clone().ok_or(SnapshotCommandError::Refused(
            "--track-id is required with --availability-payload-out",
        ))?;
        let revision = args.revision.ok_or(SnapshotCommandError::Refused(
            "--revision is required with --availability-payload-out",
        ))?;
        let now_unix_s = current_unix_seconds()?;
        let expires_at_unix_s = now_unix_s
            .checked_add(args.ttl_seconds)
            .ok_or(SnapshotCommandError::Refused("ttl_seconds overflow"))?;
        let record = AvailabilityRecordV1 {
            track_id,
            network: summary.network,
            status: AvailabilityStatus::Active,
            revision,
            issued_at_unix_s: now_unix_s,
            expires_at_unix_s,
            catalog: Some(summary.catalog_ref),
            checkpoint_manifest: Some(summary.checkpoint_manifest_ref),
            withdrawal_reason: None,
        };
        let payload_bytes = record
            .to_payload_bytes()
            .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
        write_atomic_file(payload_out, &payload_bytes)?;
    }
    Ok(())
}

fn run_sign_availability(args: &SignAvailabilityArgs) -> Result<(), SnapshotCommandError> {
    let payload_bytes = load_or_build_availability_payload(args)?;
    if let Some(prepare_out) = &args.prepare_out {
        write_atomic_file(prepare_out, &payload_bytes)?;
        if args.signing_key.is_empty() && args.external_signature.is_empty() {
            return Ok(());
        }
    }
    let output_path = args.output.as_ref().ok_or(SnapshotCommandError::Refused(
        "--output is required when assembling a signed availability envelope",
    ))?;
    let mut signatures = Vec::new();
    for key_path in &args.signing_key {
        signatures.push(sign_availability_payload_with_key_file(
            &payload_bytes,
            key_path,
        )?);
    }
    for external in &args.external_signature {
        signatures.push(parse_external_signature(external)?);
    }
    let envelope = AvailabilityEnvelopeV1::assemble(&payload_bytes, signatures)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    let encoded = envelope
        .to_json_vec()
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    write_atomic_file(output_path, &encoded)?;
    Ok(())
}

fn load_or_build_availability_payload(
    args: &SignAvailabilityArgs,
) -> Result<Vec<u8>, SnapshotCommandError> {
    if let Some(payload_path) = &args.payload {
        let raw = fs::read(payload_path)?;
        let mut record = AvailabilityRecordV1::from_payload_bytes(&raw)
            .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
        if args.withdraw {
            record.status = AvailabilityStatus::Withdrawn;
            record.catalog = None;
            record.checkpoint_manifest = None;
            record.withdrawal_reason.clone_from(&args.withdrawal_reason);
            let now_unix_s = current_unix_seconds()?;
            record.issued_at_unix_s = now_unix_s;
            record.expires_at_unix_s = now_unix_s
                .checked_add(args.ttl_seconds)
                .ok_or(SnapshotCommandError::Refused("ttl_seconds overflow"))?;
            if let Some(rev) = args.revision {
                record.revision = rev;
            }
            return record
                .to_payload_bytes()
                .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()));
        }
        return Ok(raw);
    }
    if !args.withdraw {
        return Err(SnapshotCommandError::Refused(
            "--payload is required unless constructing a --withdraw record",
        ));
    }
    let track_id = args.track_id.clone().ok_or(SnapshotCommandError::Refused(
        "--track-id is required with --withdraw",
    ))?;
    let network_raw = args
        .network
        .as_deref()
        .ok_or(SnapshotCommandError::Refused(
            "--network is required with --withdraw",
        ))?;
    let network = decode_zinder_native_chain_name(network_raw)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    let revision = args.revision.ok_or(SnapshotCommandError::Refused(
        "--revision is required with --withdraw",
    ))?;
    let now_unix_s = current_unix_seconds()?;
    let expires_at_unix_s = now_unix_s
        .checked_add(args.ttl_seconds)
        .ok_or(SnapshotCommandError::Refused("ttl_seconds overflow"))?;
    let record = AvailabilityRecordV1 {
        track_id,
        network,
        status: AvailabilityStatus::Withdrawn,
        revision,
        issued_at_unix_s: now_unix_s,
        expires_at_unix_s,
        catalog: None,
        checkpoint_manifest: None,
        withdrawal_reason: args.withdrawal_reason.clone(),
    };
    record
        .to_payload_bytes()
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))
}

fn parse_external_signature(
    encoded: &str,
) -> Result<AvailabilitySignatureV1, SnapshotCommandError> {
    let (key_id, sig_hex) = encoded
        .split_once(':')
        .ok_or(SnapshotCommandError::Refused(
            "--external-signature must be formatted as <key_id>:<128-hex-chars>",
        ))?;
    let sig = AvailabilitySignatureV1 {
        key_id: key_id.to_owned(),
        ed25519_sig_hex: sig_hex.to_owned(),
    };
    let _ = sig
        .decode_signature()
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    Ok(sig)
}

async fn run_publish_availability(
    args: &PublishAvailabilityArgs,
) -> Result<(), SnapshotCommandError> {
    let envelope_bytes = fs::read(&args.envelope)?;
    let envelope = AvailabilityEnvelopeV1::from_json_slice(&envelope_bytes)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    let payload_bytes = base64_decode_payload(&envelope.payload_b64)?;
    let record = AvailabilityRecordV1::from_payload_bytes(&payload_bytes)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    let relative_path = pool_track_availability_relative_path(&record.track_id)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    if let Some(pool_dir) = &args.pool_dir {
        write_atomic_file(&pool_dir.join(&relative_path), &envelope_bytes)?;
        return Ok(());
    }
    let endpoint = args
        .s3_endpoint
        .clone()
        .ok_or(SnapshotCommandError::Refused(
            "either --pool-dir or --s3-endpoint must be provided",
        ))?;
    let bucket = args.s3_bucket.clone().ok_or(SnapshotCommandError::Refused(
        "--s3-bucket is required with --s3-endpoint",
    ))?;
    let access_key_id = args
        .s3_access_key_id
        .clone()
        .ok_or(SnapshotCommandError::Refused(
            "--s3-access-key-id is required with --s3-endpoint",
        ))?;
    let secret_env =
        args.s3_secret_access_key_env
            .as_deref()
            .ok_or(SnapshotCommandError::Refused(
                "--s3-secret-access-key-env is required with --s3-endpoint",
            ))?;
    let secret = std::env::var(secret_env).map_err(|_| {
        SnapshotCommandError::RefusedDetail(format!(
            "environment variable '{secret_env}' is not set"
        ))
    })?;
    let mut cfg = S3SegmentBlobStoreConfig::cloudflare_r2(
        endpoint,
        bucket,
        access_key_id,
        SecretString::from(secret),
    );
    cfg.region.clone_from(&args.s3_region);
    cfg.prefix.clone_from(&args.s3_prefix);
    let store = S3SegmentBlobStore::new(cfg)?;
    store
        .put_mutable_no_store(
            &relative_path,
            "application/json",
            Bytes::from(envelope_bytes),
        )
        .await?;
    Ok(())
}

fn base64_decode_payload(payload_b64: &str) -> Result<Vec<u8>, SnapshotCommandError> {
    let envelope = AvailabilityEnvelopeV1 {
        format: zinder_segments::POOL_AVAILABILITY_ENVELOPE_FORMAT.to_owned(),
        payload_b64: payload_b64.to_owned(),
        signatures: vec![AvailabilitySignatureV1 {
            key_id: "probe".to_owned(),
            ed25519_sig_hex: "00".repeat(64),
        }],
    };
    let verified = envelope
        .verify_with(current_unix_seconds()?, |_, _, _| true)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    Ok(verified.payload_bytes)
}

async fn bootstrap(
    args: &BootstrapArgs,
    target: &Path,
    store_config: EdgeSnapshotStoreConfig<'_>,
    validator: &impl NodeSource,
    policy: CanonicalReorgPolicy,
) -> Result<(), SnapshotCommandError> {
    if let Some(availability_url) = &args.availability_url {
        let client = build_pool_http_client()?;
        return bootstrap_from_pool(
            args,
            availability_url,
            target,
            store_config,
            validator,
            policy,
            &client,
            current_unix_seconds()?,
        )
        .await;
    }
    let activations = store_config.activations;
    let required_first_available_height = store_config.required_first_available_height;
    let (destination, source) = prepare_source(args, target, &store_config).await?;
    prepare_bootstrapped_store(
        destination,
        EdgeSnapshotBootstrap {
            source: &source,
            trusted_keys: &args.public_key,
            spot_check_blocks: args.spot_check_blocks,
        },
        store_config,
        |evidence| {
            attest(
                validator,
                activations,
                policy,
                required_first_available_height,
                evidence,
            )
        },
    )
    .await
}

struct PoolBootstrapContext<'a> {
    availability_url: &'a Url,
    pool_base_url: Url,
    expected_track_id: String,
    trusted_keys: &'a [[u8; 32]],
    min_revision: Option<u64>,
    allow_insecure_http: bool,
    now_unix_s: u64,
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal pool bootstrap entrypoint binds CLI args, target, config, validator, policy, HTTP client, and clock for deterministic tests"
)]
async fn bootstrap_from_pool(
    args: &BootstrapArgs,
    availability_url_str: &str,
    target: &Path,
    store_config: EdgeSnapshotStoreConfig<'_>,
    validator: &impl NodeSource,
    policy: CanonicalReorgPolicy,
    client: &Client,
    now_unix_s: u64,
) -> Result<(), SnapshotCommandError> {
    let availability_url = parse_availability_url(availability_url_str, args.allow_insecure_http)?;
    let (pool_base_url, expected_track_id) = split_availability_url(&availability_url)?;
    let ctx = PoolBootstrapContext {
        availability_url: &availability_url,
        pool_base_url,
        expected_track_id,
        trusted_keys: &args.public_key,
        min_revision: args.min_revision,
        allow_insecure_http: args.allow_insecure_http,
        now_unix_s,
    };

    let trust_path = PoolTrustState::path_for_target(target);
    let mut trust_state = PoolTrustState::load_or_default(&trust_path)?;

    let initial_verified = fetch_and_verify_availability(
        client,
        &ctx,
        store_config.activations.network(),
        &trust_state,
    )
    .await?;
    let (catalog_ref, checkpoint_ref) = extract_active_refs(&initial_verified)?;
    let destination = EdgeSnapshotDestination::reserve_direct_stage(target)?;
    let stage = destination.stage_path().to_path_buf();
    let (catalog, checkpoint_manifest) = download_pool_metadata(
        client,
        &ctx,
        &stage,
        &catalog_ref,
        &checkpoint_ref,
        &store_config,
    )
    .await?;
    download_pool_payloads(
        client,
        &ctx,
        &stage,
        &catalog,
        &checkpoint_manifest,
        checkpoint_ref.sha256,
    )
    .await?;

    let activations = store_config.activations;
    let required_first_available_height = store_config.required_first_available_height;
    finalize_bootstrapped_pool_store(
        destination,
        &checkpoint_manifest,
        store_config,
        args.spot_check_blocks,
        |evidence| async move {
            attest(
                validator,
                activations,
                policy,
                required_first_available_height,
                evidence,
            )
            .await?;
            revalidate_and_record_trust(
                client,
                &ctx,
                activations.network(),
                &mut trust_state,
                &trust_path,
                (&catalog_ref, &checkpoint_ref),
            )
            .await
        },
    )
    .await
}

fn extract_active_refs(
    verified: &VerifiedAvailability,
) -> Result<(AvailabilityArtifactRef, AvailabilityArtifactRef), SnapshotCommandError> {
    let catalog_ref = verified
        .record
        .catalog
        .clone()
        .ok_or(SnapshotCommandError::Refused(
            "active availability record missing catalog",
        ))?;
    let checkpoint_ref =
        verified
            .record
            .checkpoint_manifest
            .clone()
            .ok_or(SnapshotCommandError::Refused(
                "active availability record missing checkpoint_manifest",
            ))?;
    Ok((catalog_ref, checkpoint_ref))
}

#[allow(
    clippy::too_many_arguments,
    reason = "pre-publication revalidation checks origin availability against selected refs and persists trust state"
)]
async fn revalidate_and_record_trust(
    client: &Client,
    ctx: &PoolBootstrapContext<'_>,
    network: Network,
    trust_state: &mut PoolTrustState,
    trust_path: &Path,
    selected_refs: (&AvailabilityArtifactRef, &AvailabilityArtifactRef),
) -> Result<(), SnapshotCommandError> {
    let (catalog_ref, checkpoint_ref) = selected_refs;
    let final_verified = fetch_and_verify_availability(client, ctx, network, trust_state).await?;
    if final_verified.record.catalog.as_ref() != Some(catalog_ref)
        || final_verified.record.checkpoint_manifest.as_ref() != Some(checkpoint_ref)
    {
        return Err(SnapshotCommandError::Refused(
            "pool availability was superseded before publication",
        ));
    }
    trust_state.record_and_persist(
        trust_path,
        &ctx.expected_track_id,
        final_verified.record.revision,
        final_verified.payload_sha256,
    )?;
    Ok(())
}

fn build_pool_http_client() -> Result<Client, SnapshotCommandError> {
    Ok(Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(20))
        .read_timeout(Duration::from_secs(60))
        .build()?)
}

#[cfg(test)]
fn build_pool_test_client_with_root_cert(cert_pem: &[u8]) -> Result<Client, SnapshotCommandError> {
    let root_cert = reqwest::Certificate::from_pem(cert_pem)?;
    Ok(Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .add_root_certificate(root_cert)
        .build()?)
}

fn parse_availability_url(
    raw: &str,
    allow_insecure_http: bool,
) -> Result<Url, SnapshotCommandError> {
    let url =
        Url::parse(raw).map_err(|_| SnapshotCommandError::Refused("invalid --availability-url"))?;
    let valid_scheme = if allow_insecure_http {
        matches!(url.scheme(), "http" | "https")
    } else {
        url.scheme() == "https"
    };
    if !valid_scheme {
        return Err(SnapshotCommandError::Refused(
            "--availability-url must use https://",
        ));
    }
    if url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(SnapshotCommandError::Refused(
            "--availability-url must omit credentials, query, and fragment",
        ));
    }
    Ok(url)
}

fn split_availability_url(url: &Url) -> Result<(Url, String), SnapshotCommandError> {
    let segments: Vec<&str> = url.path_segments().map_or_default(Iterator::collect);
    let len = segments.len();
    let tracks_parts: Vec<&str> = POOL_TRACKS_PREFIX.split('/').collect();
    if len < tracks_parts.len() + 2
        || segments[len - 1] != POOL_AVAILABILITY_FILE_NAME
        || segments[len - 2 - tracks_parts.len()..len - 2] != tracks_parts[..]
    {
        return Err(SnapshotCommandError::Refused(
            "--availability-url must end with /v1/tracks/<track_id>/availability.v1.json",
        ));
    }
    let track_id = segments[len - 2].to_owned();
    validate_track_id(&track_id)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    let mut base = url.clone();
    let prefix_segments = &segments[..len - 2 - tracks_parts.len()];
    let base_path = if prefix_segments.is_empty() || prefix_segments == [""] {
        "/".to_owned()
    } else {
        format!("/{}/", prefix_segments.join("/"))
    };
    base.set_path(&base_path);
    Ok((base, track_id))
}

async fn fetch_and_verify_availability(
    client: &Client,
    ctx: &PoolBootstrapContext<'_>,
    expected_network: Network,
    trust_state: &PoolTrustState,
) -> Result<VerifiedAvailability, SnapshotCommandError> {
    let mut response = client
        .get(ctx.availability_url.clone())
        .header(ACCEPT_ENCODING, "identity")
        .header(CACHE_CONTROL, "no-cache")
        .send()
        .await?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(SnapshotCommandError::RefusedDetail(format!(
            "availability endpoint returned HTTP {}",
            response.status()
        )));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > MAX_AVAILABILITY_ENVELOPE_BYTES {
            return Err(SnapshotCommandError::Refused(
                "availability envelope exceeds 64 KiB limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    let verified = verify_pool_availability_envelope(&bytes, ctx.trusted_keys, ctx.now_unix_s)?;
    if verified.record.track_id != ctx.expected_track_id {
        return Err(SnapshotCommandError::Refused(
            "availability record track_id disagrees with URL",
        ));
    }
    if verified.record.network != expected_network {
        return Err(SnapshotCommandError::Refused(
            "availability record network disagrees with receiver configuration",
        ));
    }
    verified
        .require_active()
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    trust_state.check_candidate(
        &ctx.expected_track_id,
        verified.record.revision,
        verified.payload_sha256,
        ctx.min_revision,
    )?;
    Ok(verified)
}

#[allow(
    clippy::too_many_arguments,
    reason = "metadata download binds HTTP client, pool context, stage path, catalog/checkpoint refs, and store config"
)]
async fn download_pool_metadata(
    client: &Client,
    ctx: &PoolBootstrapContext<'_>,
    stage: &Path,
    catalog_ref: &AvailabilityArtifactRef,
    checkpoint_ref: &AvailabilityArtifactRef,
    store_config: &EdgeSnapshotStoreConfig<'_>,
) -> Result<(PoolCatalogV1, PoolCheckpointManifestV1), SnapshotCommandError> {
    let options = ResumableDownloadOptions {
        client: Some(client),
        ..Default::default()
    };
    let catalog_url = ctx
        .pool_base_url
        .join(&catalog_ref.path)
        .map_err(|_| SnapshotCommandError::Refused("invalid pool catalog URL"))?;
    let catalog_path = stage.join("pool-catalog.v1.json");
    download_resumable_to_file(
        &ResumableDownloadRequest {
            url: &catalog_url,
            destination: &catalog_path,
            expected_len: catalog_ref.byte_len,
            expected_sha256: catalog_ref.sha256,
            resume_etag: None,
            allow_insecure_http: ctx.allow_insecure_http,
        },
        &options,
        |_| {},
    )
    .await?;
    let catalog = PoolCatalogV1::from_json_slice(&fs::read(&catalog_path)?)
        .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
    if catalog.network != store_config.activations.network() {
        return Err(SnapshotCommandError::Refused(
            "pool catalog network disagrees with receiver configuration",
        ));
    }

    let checkpoint_url = ctx
        .pool_base_url
        .join(&checkpoint_ref.path)
        .map_err(|_| SnapshotCommandError::Refused("invalid pool checkpoint manifest URL"))?;
    let checkpoint_path = stage.join("pool-checkpoint.v1.json");
    download_resumable_to_file(
        &ResumableDownloadRequest {
            url: &checkpoint_url,
            destination: &checkpoint_path,
            expected_len: checkpoint_ref.byte_len,
            expected_sha256: checkpoint_ref.sha256,
            resume_etag: None,
            allow_insecure_http: ctx.allow_insecure_http,
        },
        &options,
        |_| {},
    )
    .await?;
    let checkpoint_manifest =
        PoolCheckpointManifestV1::from_json_slice(&fs::read(&checkpoint_path)?)?;
    if checkpoint_manifest.catalog_sha256()? != catalog_ref.sha256 {
        return Err(SnapshotCommandError::Refused(
            "pool checkpoint manifest catalog_sha256 disagrees with availability catalog",
        ));
    }
    checkpoint_manifest.validate_store_config(store_config)?;
    Ok((catalog, checkpoint_manifest))
}

#[allow(
    clippy::too_many_arguments,
    reason = "payload transfer binds HTTP client, pool context, stage path, catalog, checkpoint manifest, and checkpoint digest"
)]
async fn download_pool_payloads(
    client: &Client,
    ctx: &PoolBootstrapContext<'_>,
    stage: &Path,
    catalog: &PoolCatalogV1,
    checkpoint_manifest: &PoolCheckpointManifestV1,
    checkpoint_manifest_sha256: [u8; 32],
) -> Result<(), SnapshotCommandError> {
    let options = ResumableDownloadOptions {
        client: Some(client),
        ..Default::default()
    };
    let etags_path = stage.join(RESUME_ETAGS_FILE);
    let mut etags = load_resume_etags(&etags_path);

    for (relative_path, expected_len, expected_sha256) in checkpoint_manifest.files() {
        let remote_rel =
            pool_checkpoint_file_relative_path(checkpoint_manifest_sha256, relative_path)
                .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
        let url = ctx
            .pool_base_url
            .join(&remote_rel)
            .map_err(|_| SnapshotCommandError::Refused("invalid checkpoint file URL"))?;
        let dest = stage.join(relative_path);
        let resume_etag = etags.get(relative_path).cloned();
        download_resumable_to_file(
            &ResumableDownloadRequest {
                url: &url,
                destination: &dest,
                expected_len,
                expected_sha256,
                resume_etag: resume_etag.as_deref(),
                allow_insecure_http: ctx.allow_insecure_http,
            },
            &options,
            |etag| record_resume_etag(&mut etags, &etags_path, relative_path, etag),
        )
        .await?;
    }

    for pin in catalog.all_pins() {
        let local_rel = pin
            .local_relative_path()
            .map_err(|err| SnapshotCommandError::RefusedDetail(err.to_string()))?;
        let staged_rel = format!("canonical-rocksdb/{local_rel}");
        let url = ctx
            .pool_base_url
            .join(&pin.object_relative_path())
            .map_err(|_| SnapshotCommandError::Refused("invalid pool object URL"))?;
        let dest = stage.join(&staged_rel);
        let resume_etag = etags.get(&staged_rel).cloned();
        download_resumable_to_file(
            &ResumableDownloadRequest {
                url: &url,
                destination: &dest,
                expected_len: pin.byte_len,
                expected_sha256: pin.content_sha256,
                resume_etag: resume_etag.as_deref(),
                allow_insecure_http: ctx.allow_insecure_http,
            },
            &options,
            |etag| record_resume_etag(&mut etags, &etags_path, &staged_rel, etag),
        )
        .await?;
    }
    Ok(())
}

fn load_resume_etags(path: &Path) -> BTreeMap<String, String> {
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn record_resume_etag(
    etags: &mut BTreeMap<String, String>,
    path: &Path,
    key: &str,
    strong_etag: Option<&str>,
) {
    if let Some(etag) = strong_etag {
        etags.insert(key.to_owned(), etag.to_owned());
    } else if etags.remove(key).is_none() {
        return;
    }
    if let Ok(encoded) = serde_json::to_vec(etags) {
        let _ = write_atomic_file(path, &encoded);
    }
}

fn current_unix_seconds() -> Result<u64, SnapshotCommandError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| SnapshotCommandError::Refused("system clock precedes Unix epoch"))
}

fn write_atomic_file(path: &Path, content: &[u8]) -> Result<(), SnapshotCommandError> {
    if let Some(parent_dir) = path.parent()
        && !parent_dir.as_os_str().is_empty()
    {
        fs::create_dir_all(parent_dir)?;
    }
    let mut temp_name = path
        .file_name()
        .ok_or(SnapshotCommandError::Refused("missing output filename"))?
        .to_os_string();
    temp_name.push(".tmp");
    let temp_path = path.with_file_name(temp_name);
    let mut file = File::create(&temp_path)?;
    file.write_all(content)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temp_path, path)?;
    Ok(())
}

async fn attest(
    validator: &impl NodeSource,
    activations: &NetworkUpgradeActivations,
    policy: CanonicalReorgPolicy,
    required_first_available_height: BlockHeight,
    evidence: EdgeSnapshotAttestation,
) -> Result<(), SnapshotCommandError> {
    if evidence.history_floor.height > required_first_available_height {
        return Err(SnapshotCommandError::Refused(
            "snapshot history starts above the height the receiver requires",
        ));
    }
    let network = activations.network();
    let genesis = BlockId::new(BlockHeight::new(0), network.genesis_hash());
    require_block(validator, network, genesis).await?;
    if validator.fetch_network_upgrade_activations().await? != *activations {
        return Err(SnapshotCommandError::Refused(
            "validator activation schedule changed",
        ));
    }
    let snapshot = evidence.checkpoint.block_id;
    let minimum_tip = u64::from(snapshot.height.value()) + u64::from(policy.reorg_window_blocks());
    let tip = validator.tip_id().await?;
    if u64::from(tip.height.value()) < minimum_tip {
        return Err(SnapshotCommandError::Refused(
            "validator tip is inside the snapshot safety margin",
        ));
    }
    require_block(validator, network, snapshot).await?;
    require_block(validator, network, evidence.history_floor).await?;
    let observed = validator
        .fetch_chain_checkpoint_for_block(snapshot, activations)
        .await?;
    if observed.tip_metadata() != evidence.checkpoint.tip_metadata()
        || observed.frontiers.final_note_commitment_roots(snapshot)
            != evidence
                .checkpoint
                .frontiers
                .final_note_commitment_roots(snapshot)
    {
        return Err(SnapshotCommandError::Refused(
            "validator tree state differs",
        ));
    }
    attest_terminal_subtrees(validator, network, evidence.terminal_subtrees).await?;
    for block in evidence.blocks {
        let observed = require_block(validator, network, block.block).await?;
        let observed_ids = observed
            .transactions()
            .iter()
            .map(DecodedTransaction::transaction_id);
        if !observed_ids.eq(block.transaction_ids) {
            return Err(SnapshotCommandError::Refused(
                "validator spot-check transaction sequence differs",
            ));
        }
    }
    // The same best-chain fence must still cover all of the observations.
    require_block(validator, network, tip).await?;
    if validator.fetch_network_upgrade_activations().await? != *activations {
        return Err(SnapshotCommandError::Refused(
            "validator activation schedule changed",
        ));
    }
    Ok(())
}

async fn attest_terminal_subtrees(
    validator: &impl NodeSource,
    network: Network,
    subtrees: [Option<SubtreeRootArtifact>; 3],
) -> Result<(), SnapshotCommandError> {
    for root in subtrees.into_iter().flatten() {
        let index = root.subtree_index;
        let observed = validator
            .fetch_subtree_roots(root.protocol, index, NonZeroU32::MIN)
            .await?;
        if observed.protocol != root.protocol
            || observed.start_index != index
            || !matches!(observed.subtree_roots.as_slice(), [observed]
                if observed.subtree_index == index
                    && observed.root_hash == root.root_hash
                    && observed.completing_block_height == root.completing_block_height)
        {
            return Err(SnapshotCommandError::Refused(
                "validator terminal subtree root differs",
            ));
        }
        require_block(
            validator,
            network,
            BlockId::new(root.completing_block_height, root.completing_block_hash),
        )
        .await?;
    }
    Ok(())
}

async fn require_block(
    validator: &impl NodeSource,
    network: Network,
    expected: BlockId,
) -> Result<DecodedBlock, SnapshotCommandError> {
    let block = validator.fetch_block_at(expected.height).await?;
    if block.network != network || block.height != expected.height || block.hash != expected.hash {
        return Err(SnapshotCommandError::Refused(
            "validator best-chain block identity differs",
        ));
    }
    let decoded = decode_block(&block.raw_block_bytes)
        .map_err(|error| SnapshotCommandError::Refused(validator_block_refusal(&error)))?;
    if decoded.header().block_hash() != expected.hash {
        return Err(SnapshotCommandError::Refused(
            "validator block header differs",
        ));
    }
    Ok(decoded)
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "every other decode refusal means the validator block is undecodable"
)]
const fn validator_block_refusal(error: &DecodeError) -> &'static str {
    match error {
        DecodeError::TrailingBytes { .. } => "validator block header differs",
        DecodeError::TransactionMerkleRootMismatch { .. }
        | DecodeError::DuplicateTransactionId { .. } => {
            "validator block transactions do not match its header"
        }
        _ => "validator block could not be decoded",
    }
}

async fn prepare_source(
    args: &BootstrapArgs,
    target: &Path,
    config: &EdgeSnapshotStoreConfig<'_>,
) -> Result<(EdgeSnapshotDestination, PathBuf), SnapshotCommandError> {
    let source_arg = args.source.as_deref().ok_or(SnapshotCommandError::Refused(
        "either --source or --availability-url must be provided",
    ))?;
    let remote = source_arg.starts_with("http://") || source_arg.starts_with("https://");
    let destination = EdgeSnapshotDestination::reserve(target, remote)?;
    let source = if let Some(directory) = destination.download_path() {
        let bundle = directory.join("bundle");
        fs::create_dir(&bundle)?;
        download_bundle(source_arg, &bundle, &args.public_key, config).await?;
        bundle
    } else {
        PathBuf::from(source_arg)
    };
    Ok((destination, source))
}

async fn download_bundle(
    source: &str,
    directory: &Path,
    keys: &[[u8; 32]],
    config: &EdgeSnapshotStoreConfig<'_>,
) -> Result<(), SnapshotCommandError> {
    let mut base = Url::parse(source)
        .map_err(|_| SnapshotCommandError::Refused("invalid snapshot base URL"))?;
    if !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return Err(SnapshotCommandError::Refused(
            "snapshot base URL must omit credentials, query, and fragment",
        ));
    }
    if !base.path().ends_with('/') {
        base.path_segments_mut()
            .map_err(|()| SnapshotCommandError::Refused("invalid snapshot base URL"))?
            .push("");
    }
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .read_timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(20))
        .build()?;
    for (path, limit) in [(MANIFEST_FILE, MAX_MANIFEST_BYTES), (SIGNATURE_FILE, 64)] {
        download_file(&client, &base, directory, path, limit).await?;
    }
    let manifest = EdgeSnapshotManifest::verify(
        &fs::read(directory.join(MANIFEST_FILE))?,
        &fs::read(directory.join(SIGNATURE_FILE))?,
        keys,
    )?;
    manifest.validate_store_config(config)?;
    for (path, bytes, digest) in manifest.files() {
        if download_file(&client, &base, directory, path, bytes).await? != (bytes, digest) {
            return Err(SnapshotCommandError::Refused(
                "HTTP snapshot file differs from the signed inventory",
            ));
        }
    }
    Ok(())
}

async fn download_file(
    client: &Client,
    base: &Url,
    directory: &Path,
    path: &str,
    limit: u64,
) -> Result<(u64, [u8; 32]), SnapshotCommandError> {
    let url = base
        .join(path)
        .map_err(|_| SnapshotCommandError::Refused("invalid snapshot file URL"))?;
    let mut response = client.get(url).send().await?.error_for_status()?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(SnapshotCommandError::Refused(
            "HTTP snapshot source must return a complete file",
        ));
    }
    let destination = directory.join(path);
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = File::create_new(destination)?;
    let mut bytes = 0;
    let mut hash = Sha256::new();
    while let Some(chunk) = response.chunk().await? {
        bytes += chunk.len() as u64;
        if bytes > limit {
            return Err(SnapshotCommandError::Refused(
                "HTTP snapshot file exceeds its length limit",
            ));
        }
        hash.update(&chunk);
        file.write_all(&chunk)?;
    }
    Ok((bytes, hash.finalize().into()))
}

#[cfg(test)]
#[path = "edge_snapshot_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "edge_snapshot_pool_tests.rs"]
mod pool_tests;
