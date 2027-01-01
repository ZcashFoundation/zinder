//! Mock HTTPS fault-injection tests for Option A public pool (`#478`).

use std::{
    collections::BTreeMap,
    fs, io,
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use parking_lot::Mutex;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_rustls::TlsAcceptor;
use zinder_core::{
    BlockHeight, BlockId, CommitmentTreeCheckpoint, CommitmentTreeFrontiers, Network,
    NetworkUpgradeActivations, UnixTimestampMillis,
};
use zinder_segment_store::ResumableDownloadOptions;
use zinder_segments::{
    AvailabilityEnvelopeV1, AvailabilityRecordV1, AvailabilityStatus,
    DEFAULT_AVAILABILITY_TTL_SECONDS, PoolCatalogV1, pool_track_availability_relative_path,
};
use zinder_source::{NodeStorageMode, SourceBlock};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalReorgPolicy,
    CanonicalStoreBuildPlan, RawBlobRetention, RocksDbCanonicalBuilder, RocksDbCanonicalStore,
    RocksDbResourceBudget,
    edge_snapshot::{
        EdgeSnapshotStoreConfig, PoolExportSummary, PoolTrustState, export_pool_snapshot,
        sign_availability_payload_with_key_file,
    },
};
use zinder_testkit::MockNodeSource;

use super::{
    BootstrapArgs, ExportPoolArgs, PublishAvailabilityArgs, SignAvailabilityArgs,
    bootstrap_from_pool, load_resume_etags, record_resume_etag, run_export_pool_snapshot,
    run_publish_availability, run_sign_availability,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const SNAPSHOT_HEIGHT: BlockHeight = BlockHeight::new(8192);
const FLOOR_HEIGHT: BlockHeight = BlockHeight::new(4095);
const TRACK_ID: &str = "regtest-wallet-v1";
const FIXED_NOW: u64 = 1_750_000_000;

#[derive(Clone)]
struct PoolValidator {
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    checkpoint: CommitmentTreeCheckpoint,
    activations: NetworkUpgradeActivations,
    tip: BlockId,
}

impl PoolValidator {
    fn fixture() -> TestResult<Self> {
        let network = Network::ZcashRegtest;
        let genesis = SourceBlock::from_raw_block_bytes(
            network,
            BlockHeight::new(0),
            zinder_testkit::regtest_genesis_block_bytes()?,
        )?;
        let mut blocks = BTreeMap::new();
        let mut prev = block_after(&genesis, BlockHeight::new(4094))?;
        blocks.insert(genesis.height, genesis);
        blocks.insert(prev.height, prev.clone());
        for height in FLOOR_HEIGHT.value()..=SNAPSHOT_HEIGHT.value() + 1 {
            let next = block_after(&prev, BlockHeight::new(height))?;
            prev = next.clone();
            blocks.insert(next.height, next);
        }
        let snapshot = blocks
            .get(&SNAPSHOT_HEIGHT)
            .ok_or("missing snapshot block")?;
        let next_tip = blocks
            .get(&BlockHeight::new(SNAPSHOT_HEIGHT.value() + 1))
            .ok_or("missing tip block")?;
        let tip = BlockId::new(next_tip.height, next_tip.hash);
        let checkpoint = CommitmentTreeCheckpoint::new(
            BlockId::new(snapshot.height, snapshot.hash),
            snapshot.block_time_seconds,
            CommitmentTreeFrontiers::default(),
        );
        let mut scheduled = zinder_testkit::sample_regtest_upgrade_activations()
            .activations()
            .to_vec();
        for upgrade in &mut scheduled {
            upgrade.activation_height = BlockHeight::new(10_000);
        }
        Ok(Self {
            blocks,
            checkpoint,
            activations: NetworkUpgradeActivations::new(network, scheduled)?,
            tip,
        })
    }

    fn node(&self) -> MockNodeSource {
        let node = MockNodeSource::from_blocks(self.blocks.values().cloned())
            .with_storage_mode(NodeStorageMode::Unreported)
            .with_activations(self.activations.clone())
            .with_checkpoints([self.checkpoint.clone()]);
        node.set_tip(self.tip);
        node
    }

    fn config(&self, light_client_proofs: bool) -> TestResult<EdgeSnapshotStoreConfig<'_>> {
        Ok(EdgeSnapshotStoreConfig {
            activations: &self.activations,
            raw_blob_retention: RawBlobRetention::None,
            light_client_proofs,
            reorg_policy: CanonicalReorgPolicy::new(1)?,
            required_first_available_height: BlockHeight::new(4095),
            resource_budget: RocksDbResourceBudget::for_local_tests(),
        })
    }

    fn build_store(&self, path: &Path) -> TestResult<RocksDbCanonicalStore> {
        let config = self.config(false)?;
        let before_floor = self
            .blocks
            .get(&BlockHeight::new(4094))
            .ok_or("missing pre-floor block")?;
        let before_floor_ckpt = CommitmentTreeCheckpoint::new(
            BlockId::new(before_floor.height, before_floor.hash),
            before_floor.block_time_seconds,
            CommitmentTreeFrontiers::default(),
        );
        let plan = CanonicalStoreBuildPlan::checkpointed(
            config.activations,
            before_floor_ckpt,
            self.checkpoint.block_id,
            config.raw_blob_retention,
            config.reorg_policy,
        )?;
        let mut builder =
            RocksDbCanonicalBuilder::create_fresh(path, plan, config.resource_budget)?;
        let mut build_blocks = Vec::new();
        for height in FLOOR_HEIGHT.value()..=SNAPSHOT_HEIGHT.value() {
            let blk = self
                .blocks
                .get(&BlockHeight::new(height))
                .ok_or("missing build block")?;
            let ckpt = CommitmentTreeCheckpoint::new(
                BlockId::new(blk.height, blk.hash),
                blk.block_time_seconds,
                CommitmentTreeFrontiers::default(),
            );
            let prepared =
                crate::prepare_canonical_block(blk, &self.activations, crate::RawBlobPolicy::None)?;
            let mut sizes = crate::CommitmentTreeSizes::from_tip_metadata(ckpt.tip_metadata());
            let positioned = crate::position_canonical_block(prepared, &mut sizes)?;
            let include_ckpt = height == SNAPSHOT_HEIGHT.value() || height % 100 == 0;
            build_blocks.push(Ok::<_, io::Error>(CanonicalBuildBlock {
                proof_input: None,
                facts: positioned.facts,
                replay_envelope: positioned.replay_envelope,
                compact_block: positioned.compact_block,
                tip_metadata: positioned.tip_metadata,
                tree_state_checkpoint: include_ckpt.then_some(ckpt),
                transaction_blobs: Vec::new(),
                block_blob: None,
            }));
        }
        builder.bulk_load_blocks(config.activations, build_blocks)?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&self.checkpoint)?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            self.checkpoint.block_id,
            UnixTimestampMillis::new(1),
        ))?;
        Ok(validated.publish_baseline(publication)?)
    }
}

fn block_after(prev: &SourceBlock, height: BlockHeight) -> TestResult<SourceBlock> {
    Ok(SourceBlock::from_raw_block_bytes(
        prev.network,
        height,
        zinder_testkit::child_block_with_coinbase_height(&prev.raw_block_bytes, prev.hash, height)?,
    )?)
}

fn generate_key(dir: &Path, name: &str) -> TestResult<(PathBuf, [u8; 32])> {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).map_err(|_| "keygen failed")?;
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).map_err(|_| "parse pkcs8 failed")?;
    let mut pub_key = [0_u8; 32];
    pub_key.copy_from_slice(pair.public_key().as_ref());
    let key_path = dir.join(name);
    fs::write(&key_path, pkcs8.as_ref())?;
    Ok((key_path, pub_key))
}

fn sign_active_envelope(
    summary: &PoolExportSummary,
    revision: u64,
    issued: u64,
    expires: u64,
    key_paths: &[&Path],
) -> TestResult<Vec<u8>> {
    let record = AvailabilityRecordV1 {
        track_id: TRACK_ID.to_owned(),
        network: summary.network,
        status: AvailabilityStatus::Active,
        revision,
        issued_at_unix_s: issued,
        expires_at_unix_s: expires,
        catalog: Some(summary.catalog_ref.clone()),
        checkpoint_manifest: Some(summary.checkpoint_manifest_ref.clone()),
        withdrawal_reason: None,
    };
    let payload = record.to_payload_bytes()?;
    let mut sigs = Vec::new();
    for key_path in key_paths {
        sigs.push(sign_availability_payload_with_key_file(&payload, key_path)?);
    }
    let envelope = AvailabilityEnvelopeV1::assemble(&payload, sigs)?;
    Ok(envelope.to_json_vec()?)
}

fn sign_withdrawn_envelope(
    network: Network,
    revision: u64,
    issued: u64,
    expires: u64,
    key_path: &Path,
) -> TestResult<Vec<u8>> {
    let record = AvailabilityRecordV1 {
        track_id: TRACK_ID.to_owned(),
        network,
        status: AvailabilityStatus::Withdrawn,
        revision,
        issued_at_unix_s: issued,
        expires_at_unix_s: expires,
        catalog: None,
        checkpoint_manifest: None,
        withdrawal_reason: Some("mid-download withdrawal test".to_owned()),
    };
    let payload = record.to_payload_bytes()?;
    let sig = sign_availability_payload_with_key_file(&payload, key_path)?;
    let envelope = AvailabilityEnvelopeV1::assemble(&payload, vec![sig])?;
    Ok(envelope.to_json_vec()?)
}

#[derive(Clone)]
enum ObjectFaultMode {
    Normal,
    DropHalfThen206 { drops: usize },
    DropHalfThen200NewEtag,
    WeakEtagDropHalf,
    DropHalfThen412,
    DropHalfThen416,
}

#[derive(Default)]
struct ServerTelemetry {
    observed_if_ranges: Vec<String>,
    observed_accept_encodings: Vec<String>,
    path_hits: BTreeMap<String, usize>,
    availability_hits: usize,
}

struct MockHttpsPool {
    base_url: String,
    client: reqwest::Client,
    telemetry: Arc<Mutex<ServerTelemetry>>,
    availability_override: Arc<Mutex<Option<Vec<u8>>>>,
    withdraw_after_object_hit: Arc<Mutex<Option<Vec<u8>>>>,
    _server_task: tokio::task::JoinHandle<()>,
}

impl MockHttpsPool {
    async fn start(pool_root: PathBuf, fault_mode: ObjectFaultMode) -> TestResult<Self> {
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
        let cert_pem = cert.cert.pem();
        let cert_der = CertificateDer::from(cert.cert.der().to_vec());
        let key_der =
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
        #[allow(
            deprecated,
            reason = "rustls 0.23.48 deprecates the ring provider for lacking post-quantum key exchange; the workspace keeps ring until a provider change is decided."
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)?;
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr: SocketAddr = listener.local_addr()?;
        let client = super::build_pool_test_client_with_root_cert(cert_pem.as_bytes())?;

        let telemetry = Arc::new(Mutex::new(ServerTelemetry::default()));
        let availability_override = Arc::new(Mutex::new(None));
        let withdraw_after_object_hit = Arc::new(Mutex::new(None));
        let fault_counter = Arc::new(AtomicUsize::new(0));

        let task_telemetry = Arc::clone(&telemetry);
        let task_avail = Arc::clone(&availability_override);
        let task_withdraw = Arc::clone(&withdraw_after_object_hit);
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let pool_root = pool_root.clone();
                let telemetry = Arc::clone(&task_telemetry);
                let avail_override = Arc::clone(&task_avail);
                let withdraw_trigger = Arc::clone(&task_withdraw);
                let fault_mode = fault_mode.clone();
                let fault_counter = Arc::clone(&fault_counter);
                tokio::spawn(async move {
                    let Ok(tls_stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let _ = handle_https_conn(
                        tls_stream,
                        &pool_root,
                        &telemetry,
                        &avail_override,
                        &withdraw_trigger,
                        &fault_mode,
                        &fault_counter,
                    )
                    .await;
                });
            }
        });

        Ok(Self {
            base_url: format!("https://127.0.0.1:{}", addr.port()),
            client,
            telemetry,
            availability_override,
            withdraw_after_object_hit,
            _server_task: server_task,
        })
    }

    fn availability_url(&self) -> String {
        format!(
            "{}/v1/tracks/{TRACK_ID}/availability.v1.json",
            self.base_url
        )
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "mock HTTPS fault-injection handler binds TLS stream, root dir, telemetry, availability hooks, and fault state"
)]
async fn handle_https_conn(
    tls_stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    pool_root: &Path,
    telemetry: &Mutex<ServerTelemetry>,
    avail_override: &Mutex<Option<Vec<u8>>>,
    withdraw_trigger: &Mutex<Option<Vec<u8>>>,
    fault_mode: &ObjectFaultMode,
    fault_counter: &AtomicUsize,
) -> io::Result<()> {
    let mut reader = BufReader::new(tls_stream);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).await? == 0 {
        return Ok(());
    }
    let path = req_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("/")
        .trim_start_matches('/')
        .to_owned();
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let mut stream = reader.into_inner();
    {
        let mut guard = telemetry.lock();
        *guard.path_hits.entry(path.clone()).or_insert(0) += 1;
        if let Some(if_range) = headers.get("if-range") {
            guard.observed_if_ranges.push(if_range.clone());
        }
        if let Some(ae) = headers.get("accept-encoding") {
            guard.observed_accept_encodings.push(ae.clone());
        }
        if path.ends_with("availability.v1.json") {
            guard.availability_hits += 1;
        }
    }

    if path.starts_with("v1/objects/")
        && let Some(withdrawn) = withdraw_trigger.lock().take()
    {
        *avail_override.lock() = Some(withdrawn);
    }

    let body = if path.ends_with("availability.v1.json") {
        let maybe_override = avail_override.lock().clone();
        if let Some(overridden) = maybe_override {
            overridden
        } else {
            match fs::read(pool_root.join(&path)) {
                Ok(bytes) => bytes,
                Err(_) => return write_simple_status(&mut stream, "404 Not Found").await,
            }
        }
    } else {
        match fs::read(pool_root.join(&path)) {
            Ok(bytes) => bytes,
            Err(_) => return write_simple_status(&mut stream, "404 Not Found").await,
        }
    };

    if path.starts_with("v1/objects/") {
        return serve_object_with_fault(&mut stream, &body, &headers, fault_mode, fault_counter)
            .await;
    }

    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"meta-strong\"\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await
}

async fn serve_object_with_fault(
    stream: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    body: &[u8],
    headers: &BTreeMap<String, String>,
    fault_mode: &ObjectFaultMode,
    fault_counter: &AtomicUsize,
) -> io::Result<()> {
    let hit = fault_counter.fetch_add(1, Ordering::SeqCst);
    let half = (body.len() / 2).max(1);
    match fault_mode {
        ObjectFaultMode::Normal => write_full_200(stream, body, "\"seg-strong-v1\"").await,
        ObjectFaultMode::DropHalfThen206 { drops } => {
            if hit < *drops {
                return write_truncated_200(stream, body, half, "\"seg-strong-v1\"").await;
            }
            if let Some(range_hdr) = headers.get("range")
                && headers.get("if-range").map(String::as_str) == Some("\"seg-strong-v1\"")
                && let Some((start, end)) = parse_req_range(range_hdr)
            {
                let slice = &body[start..=end];
                let resp = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nETag: \"seg-strong-v1\"\r\nConnection: close\r\n\r\n",
                    slice.len(),
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await?;
                stream.write_all(slice).await?;
                return stream.shutdown().await;
            }
            write_full_200(stream, body, "\"seg-strong-v1\"").await
        }
        ObjectFaultMode::DropHalfThen200NewEtag => {
            if hit == 0 {
                return write_truncated_200(stream, body, half, "\"seg-v1\"").await;
            }
            write_full_200(stream, body, "\"seg-v2\"").await
        }
        ObjectFaultMode::WeakEtagDropHalf => {
            if hit == 0 {
                return write_truncated_200(stream, body, half, "W/\"weak-etag\"").await;
            }
            write_full_200(stream, body, "W/\"weak-etag\"").await
        }
        ObjectFaultMode::DropHalfThen412 => {
            if hit == 0 {
                return write_truncated_200(stream, body, half, "\"seg-v1\"").await;
            }
            if hit == 1 && headers.contains_key("if-range") {
                return write_simple_status(stream, "412 Precondition Failed").await;
            }
            write_full_200(stream, body, "\"seg-v2\"").await
        }
        ObjectFaultMode::DropHalfThen416 => {
            if hit == 0 {
                return write_truncated_200(stream, body, half, "\"seg-v1\"").await;
            }
            if hit == 1 && headers.contains_key("range") {
                return write_simple_status(stream, "416 Range Not Satisfiable").await;
            }
            write_full_200(stream, body, "\"seg-v2\"").await
        }
    }
}

async fn write_full_200(
    stream: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    body: &[u8],
    etag: &str,
) -> io::Result<()> {
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {etag}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.shutdown().await
}

async fn write_truncated_200(
    stream: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    body: &[u8],
    prefix_len: usize,
    etag: &str,
) -> io::Result<()> {
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {etag}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.write_all(&body[..prefix_len]).await?;
    stream.shutdown().await
}

async fn write_simple_status(
    stream: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    status: &str,
) -> io::Result<()> {
    let resp = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    stream.write_all(resp.as_bytes()).await?;
    stream.shutdown().await
}

fn parse_req_range(header: &str) -> Option<(usize, usize)> {
    let rest = header.trim().strip_prefix("bytes=")?;
    let (start, end) = rest.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?))
}

fn pool_bootstrap_args(
    url: String,
    keys: Vec<[u8; 32]>,
    min_revision: Option<u64>,
) -> BootstrapArgs {
    BootstrapArgs {
        source: None,
        availability_url: Some(url),
        public_key: keys,
        spot_check_blocks: NonZeroU32::MIN,
        min_revision,
        allow_insecure_http: false,
    }
}

fn publish_envelope_locally(pool_dir: &Path, envelope_bytes: &[u8]) -> TestResult {
    let rel = pool_track_availability_relative_path(TRACK_ID)?;
    let dest = pool_dir.join(rel);
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(dest, envelope_bytes)?;
    Ok(())
}

#[tokio::test]
async fn pool_https_interrupted_206_resume_and_direct_to_stage() -> TestResult {
    let root = tempfile::tempdir()?;
    let validator = PoolValidator::fixture()?;
    let mut store = validator.build_store(&root.path().join("src"))?;
    let pool_dir = root.path().join("pool");
    let summary = export_pool_snapshot(&mut store, &pool_dir)?;
    let (key_path, pub_key) = generate_key(root.path(), "key1.pk8")?;
    let env_bytes = sign_active_envelope(
        &summary,
        1,
        FIXED_NOW,
        FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS,
        &[&key_path],
    )?;
    publish_envelope_locally(&pool_dir, &env_bytes)?;

    let server =
        MockHttpsPool::start(pool_dir, ObjectFaultMode::DropHalfThen206 { drops: 1 }).await?;
    let target = root.path().join("canonical");
    let args = pool_bootstrap_args(server.availability_url(), vec![pub_key], Some(1));
    bootstrap_from_pool(
        &args,
        &server.availability_url(),
        &target,
        validator.config(false)?,
        &validator.node(),
        CanonicalReorgPolicy::new(1)?,
        &server.client,
        FIXED_NOW + 60,
    )
    .await?;

    assert!(target.exists());
    assert!(!root.path().join("canonical.bootstrap.download").exists());
    assert!(PoolTrustState::path_for_target(&target).exists());
    let telemetry = server.telemetry.lock();
    assert_eq!(telemetry.availability_hits, 2);
    assert!(
        telemetry
            .observed_if_ranges
            .iter()
            .any(|hdr| hdr == "\"seg-strong-v1\"")
    );
    assert!(
        telemetry
            .observed_accept_encodings
            .iter()
            .all(|hdr| hdr == "identity")
    );
    drop(telemetry);
    Ok(())
}

#[tokio::test]
async fn pool_https_rerun_resumes_a_partial_file() -> TestResult {
    let root = tempfile::tempdir()?;
    let validator = PoolValidator::fixture()?;
    let mut store = validator.build_store(&root.path().join("src"))?;
    let pool_dir = root.path().join("pool");
    let summary = export_pool_snapshot(&mut store, &pool_dir)?;
    let (key_path, pub_key) = generate_key(root.path(), "key.pk8")?;
    let env_bytes = sign_active_envelope(
        &summary,
        1,
        FIXED_NOW,
        FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS,
        &[&key_path],
    )?;
    publish_envelope_locally(&pool_dir, &env_bytes)?;

    let drops = usize::try_from(ResumableDownloadOptions::default().max_attempts)?;
    let server = MockHttpsPool::start(pool_dir, ObjectFaultMode::DropHalfThen206 { drops }).await?;
    let url = server.availability_url();
    let args = pool_bootstrap_args(url.clone(), vec![pub_key], None);
    let target = root.path().join("canonical");
    let node = validator.node();
    let policy = CanonicalReorgPolicy::new(1)?;
    let interrupted = bootstrap_from_pool(
        &args,
        &url,
        &target,
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + 60,
    )
    .await;
    assert!(interrupted.is_err());
    server.telemetry.lock().observed_if_ranges.clear();

    bootstrap_from_pool(
        &args,
        &url,
        &target,
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + 120,
    )
    .await?;
    assert!(target.exists());
    assert_eq!(
        server.telemetry.lock().observed_if_ranges,
        ["\"seg-strong-v1\""]
    );
    Ok(())
}

#[test]
fn resume_etags_forget_a_file_restarted_without_a_strong_etag() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("resume-etags.json");
    let mut etags = BTreeMap::new();
    record_resume_etag(&mut etags, &path, "a.zseg", Some("\"v1\""));
    record_resume_etag(&mut etags, &path, "b.zseg", Some("\"v1\""));
    record_resume_etag(&mut etags, &path, "a.zseg", None);
    assert_eq!(
        load_resume_etags(&path),
        BTreeMap::from([("b.zseg".to_owned(), "\"v1\"".to_owned())])
    );
    Ok(())
}

#[tokio::test]
async fn pool_https_200_etag_change_and_weak_etag_and_412_416_fallbacks() -> TestResult {
    for (label, mode) in [
        ("etag200", ObjectFaultMode::DropHalfThen200NewEtag),
        ("weak", ObjectFaultMode::WeakEtagDropHalf),
        ("412", ObjectFaultMode::DropHalfThen412),
        ("416", ObjectFaultMode::DropHalfThen416),
    ] {
        let root = tempfile::tempdir()?;
        let validator = PoolValidator::fixture()?;
        let mut store = validator.build_store(&root.path().join("src"))?;
        let pool_dir = root.path().join("pool");
        let summary = export_pool_snapshot(&mut store, &pool_dir)?;
        let (key_path, pub_key) = generate_key(root.path(), "key.pk8")?;
        let env_bytes = sign_active_envelope(
            &summary,
            1,
            FIXED_NOW,
            FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS,
            &[&key_path],
        )?;
        publish_envelope_locally(&pool_dir, &env_bytes)?;

        let server = MockHttpsPool::start(pool_dir, mode).await?;
        let target = root.path().join(format!("canonical-{label}"));
        let args = pool_bootstrap_args(server.availability_url(), vec![pub_key], None);
        bootstrap_from_pool(
            &args,
            &server.availability_url(),
            &target,
            validator.config(false)?,
            &validator.node(),
            CanonicalReorgPolicy::new(1)?,
            &server.client,
            FIXED_NOW + 30,
        )
        .await?;
        assert!(target.exists(), "fallback {label} should publish target");
        if label == "weak" {
            assert!(
                server.telemetry.lock().observed_if_ranges.is_empty(),
                "weak ETag must never be sent in If-Range"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn pool_https_rejects_expired_and_regressed_revisions() -> TestResult {
    let root = tempfile::tempdir()?;
    let validator = PoolValidator::fixture()?;
    let mut store = validator.build_store(&root.path().join("src"))?;
    let pool_dir = root.path().join("pool");
    let summary = export_pool_snapshot(&mut store, &pool_dir)?;
    let (key_path, pub_key) = generate_key(root.path(), "key.pk8")?;
    let active_rev5 = sign_active_envelope(
        &summary,
        5,
        FIXED_NOW,
        FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS,
        &[&key_path],
    )?;
    publish_envelope_locally(&pool_dir, &active_rev5)?;

    let server = MockHttpsPool::start(pool_dir, ObjectFaultMode::Normal).await?;
    let node = validator.node();
    let policy = CanonicalReorgPolicy::new(1)?;

    let expired_err = bootstrap_from_pool(
        &pool_bootstrap_args(server.availability_url(), vec![pub_key], None),
        &server.availability_url(),
        &root.path().join("expired"),
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS + 1,
    )
    .await;
    assert!(expired_err.is_err());

    let min_rev_err = bootstrap_from_pool(
        &pool_bootstrap_args(server.availability_url(), vec![pub_key], Some(6)),
        &server.availability_url(),
        &root.path().join("min-rev"),
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + 10,
    )
    .await;
    assert!(min_rev_err.is_err());

    let regressed_target = root.path().join("regressed-dir").join("canonical");
    let mut pre_trust = PoolTrustState::default();
    pre_trust.record_and_persist(
        &PoolTrustState::path_for_target(&regressed_target),
        TRACK_ID,
        10,
        [0x55; 32],
    )?;
    let regressed_err = bootstrap_from_pool(
        &pool_bootstrap_args(server.availability_url(), vec![pub_key], None),
        &server.availability_url(),
        &regressed_target,
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + 10,
    )
    .await;
    assert!(regressed_err.is_err());
    Ok(())
}

#[tokio::test]
async fn pool_https_rejects_withdrawn_and_mid_download_withdrawal() -> TestResult {
    let root = tempfile::tempdir()?;
    let validator = PoolValidator::fixture()?;
    let mut store = validator.build_store(&root.path().join("src"))?;
    let pool_dir = root.path().join("pool");
    let summary = export_pool_snapshot(&mut store, &pool_dir)?;
    let (key_path, pub_key) = generate_key(root.path(), "key.pk8")?;
    let active_rev5 = sign_active_envelope(
        &summary,
        5,
        FIXED_NOW,
        FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS,
        &[&key_path],
    )?;
    publish_envelope_locally(&pool_dir, &active_rev5)?;

    let server = MockHttpsPool::start(pool_dir, ObjectFaultMode::Normal).await?;
    let node = validator.node();
    let policy = CanonicalReorgPolicy::new(1)?;

    let withdrawn_rev6 = sign_withdrawn_envelope(
        summary.network,
        6,
        FIXED_NOW,
        FIXED_NOW + DEFAULT_AVAILABILITY_TTL_SECONDS,
        &key_path,
    )?;
    *server.availability_override.lock() = Some(withdrawn_rev6.clone());
    let withdrawn_err = bootstrap_from_pool(
        &pool_bootstrap_args(server.availability_url(), vec![pub_key], None),
        &server.availability_url(),
        &root.path().join("withdrawn"),
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + 10,
    )
    .await;
    assert!(withdrawn_err.is_err());

    *server.availability_override.lock() = None;
    *server.withdraw_after_object_hit.lock() = Some(withdrawn_rev6);
    let mid_target = root.path().join("mid-withdrawn");
    let mid_err = bootstrap_from_pool(
        &pool_bootstrap_args(server.availability_url(), vec![pub_key], None),
        &server.availability_url(),
        &mid_target,
        validator.config(false)?,
        &node,
        policy,
        &server.client,
        FIXED_NOW + 10,
    )
    .await;
    assert!(mid_err.is_err());
    assert!(
        !mid_target.exists(),
        "mid-download withdrawal must abort before atomic publication"
    );
    Ok(())
}

async fn export_dual_signed_pool(
    root: &Path,
    validator: &PoolValidator,
) -> TestResult<(PathBuf, [u8; 32], [u8; 32])> {
    let mut store_no_proofs = validator.build_store(&root.join("src-no-proofs"))?;
    let pool_dir = root.join("pool");
    let payload_path = root.join("payload.json");
    run_export_pool_snapshot(
        &mut store_no_proofs,
        &ExportPoolArgs {
            output_dir: pool_dir.clone(),
            track_id: Some(TRACK_ID.to_owned()),
            revision: Some(1),
            ttl_seconds: DEFAULT_AVAILABILITY_TTL_SECONDS,
            availability_payload_out: Some(payload_path.clone()),
        },
    )?;
    let (key_old, pub_old) = generate_key(root, "old.pk8")?;
    let (key_new, pub_new) = generate_key(root, "new.pk8")?;
    let prepared_path = root.join("prepared.json");
    let envelope_path = root.join("envelope.json");
    run_sign_availability(&SignAvailabilityArgs {
        payload: Some(payload_path),
        track_id: None,
        network: None,
        revision: None,
        ttl_seconds: DEFAULT_AVAILABILITY_TTL_SECONDS,
        withdraw: false,
        withdrawal_reason: None,
        prepare_out: Some(prepared_path.clone()),
        signing_key: Vec::new(),
        external_signature: Vec::new(),
        output: None,
    })?;
    run_sign_availability(&SignAvailabilityArgs {
        payload: Some(prepared_path),
        track_id: None,
        network: None,
        revision: None,
        ttl_seconds: DEFAULT_AVAILABILITY_TTL_SECONDS,
        withdraw: false,
        withdrawal_reason: None,
        prepare_out: None,
        signing_key: vec![key_old, key_new],
        external_signature: Vec::new(),
        output: Some(envelope_path.clone()),
    })?;
    run_publish_availability(&PublishAvailabilityArgs {
        envelope: envelope_path,
        pool_dir: Some(pool_dir.clone()),
        s3_endpoint: None,
        s3_bucket: None,
        s3_region: "auto".to_owned(),
        s3_prefix: String::new(),
        s3_access_key_id: None,
        s3_secret_access_key_env: None,
    })
    .await?;
    Ok((pool_dir, pub_old, pub_new))
}

#[tokio::test]
async fn pool_https_dual_key_rotation_and_missing_light_client_proofs_refusal() -> TestResult {
    let root = tempfile::tempdir()?;
    let validator = PoolValidator::fixture()?;
    let (pool_dir, pub_old, pub_new) = export_dual_signed_pool(root.path(), &validator).await?;

    let server = MockHttpsPool::start(pool_dir.clone(), ObjectFaultMode::Normal).await?;
    let node = validator.node();
    let policy = CanonicalReorgPolicy::new(1)?;
    let now = super::current_unix_seconds()?;

    let proof_err = bootstrap_from_pool(
        &pool_bootstrap_args(server.availability_url(), vec![pub_old], None),
        &server.availability_url(),
        &root.path().join("refused-no-proofs"),
        validator.config(true)?,
        &node,
        policy,
        &server.client,
        now,
    )
    .await;
    let err_text = proof_err.err().map_or_default(|err| err.to_string());
    assert!(
        err_text.contains("light_client_proofs"),
        "expected missing light_client_proofs refusal, got: {err_text}"
    );

    for (label, key) in [("old-key", pub_old), ("new-key", pub_new)] {
        let dir = root.path().join(label);
        fs::create_dir_all(&dir)?;
        let target = dir.join("canonical");
        bootstrap_from_pool(
            &pool_bootstrap_args(server.availability_url(), vec![key], None),
            &server.availability_url(),
            &target,
            validator.config(false)?,
            &node,
            policy,
            &server.client,
            now,
        )
        .await?;
        assert!(target.exists(), "dual-key bootstrap failed for {label}");
    }

    let catalog_dir = pool_dir.join("v1/catalogs");
    let mut found_catalog = false;
    for shard in fs::read_dir(&catalog_dir)? {
        for entry in fs::read_dir(shard?.path())? {
            let parsed = PoolCatalogV1::from_json_slice(&fs::read(entry?.path())?)?;
            assert!(parsed.settled_tip.height >= BlockHeight::new(4095));
            found_catalog = true;
        }
    }
    assert!(found_catalog);
    Ok(())
}
