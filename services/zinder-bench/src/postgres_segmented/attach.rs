//! Attaches a tip-follow run to a schema that an earlier build run completed.
//!
//! A build run with `--tip-follow-blocks 0` leaves a completed schema whose
//! `schema_meta` names the build fixture manifest digest, tip, and sequence
//! digest, and marks it `build_report_validated` once its report validates. An attach run replays a separate tip fixture that starts at the
//! next height. It refuses any schema that is not that exact, unused build,
//! reloads the writer state from the database (live-tail blocks, unspent
//! wallet outputs, row totals, and the writer fence), and seeds the commitment
//! trees from the tip fixture's authenticated predecessor checkpoint, which
//! must equal the frontiers the build stored at its tip.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use tokio_postgres::Client;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestVersion, CommitmentTreeCheckpoint, CommitmentTreeFrontier,
    Network, NetworkUpgradeActivations, NetworkUpgradeActivationsFingerprintVersion,
    ShieldedProtocol, SubtreeRootArtifact, SubtreeRootHash, SubtreeRootIndex,
    decode_canonical_block_replay,
    wire::{decode_internal_block_hash, encode_internal_block_hash},
};
use zinder_ingest::CommitmentTreeSizes;
use zinder_store::decode_compact_block_artifact;

use crate::canonical_fixture_replay::CanonicalFixtureReplayPlan;
use crate::canonical_replay_storage::postgres::PostgresServerSettings;
use crate::error::BenchError;
use crate::fixture::FixtureManifest;

use super::database::{
    PostgresConnection, WalLsn, candidate_error, connect_postgres, i64_to_u32, i64_to_u64,
    measure_wal_lsn, postgres_error, read_build_recorded_at_unix_micros, read_server_settings,
    slice_to_32_bytes, u32_to_i64, validate_required_posture, wait_for_cluster_vacuums,
};
use super::loader::{BulkLoadTimings, BulkStreamOutcome, acquire_post_finalize_writer_term};
use super::preparation::{
    CheckpointPolicy, PersistedChainTotals, StreamingPrepareState, raw_block_transaction_slices,
};
use super::reader::SEGMENT_HEADER_LEN;
use super::schema::{
    BENCHMARK_LEASE_DURATION_MS, POSTGRES_SEGMENTED_CONTRACT_IDENTITY,
    POSTGRES_SEGMENTED_SCHEMA_VERSION,
};
use super::segment_blob_store::{LocalSegmentBlobStore, SegmentBlobKey, SegmentBlobStore};
use super::segment_builder::PreparedSegmentedBlock;
use super::wallet_projection::ProvisionalWalletProjection;
use super::{BulkSessionOutcome, PostgresSegmentedConfig, PreparedSourceInputs};

/// The completed build an attach run continues.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttachConfig {
    /// Fixture directory the build run loaded.
    pub build_fixture_directory: PathBuf,
}

/// Identity of the completed build an attach run continued.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttachedBuildEvidence {
    /// Build fixture manifest digest recorded in `schema_meta`.
    pub build_fixture_manifest_sha256: String,
    /// First height of the build.
    pub build_first_height: BlockHeight,
    /// Build tip height.
    pub build_tip_height: BlockHeight,
    /// Build tip hash.
    pub build_tip_hash: BlockHash,
    /// Build fixture sequence digest the attached chain resumed from.
    pub build_sequence_digest_hex: String,
    /// Blocks the build persisted.
    pub build_block_count: u64,
    /// Writer epoch the attach run acquired.
    pub writer_epoch: i64,
    /// Time spent verifying the schema and reloading writer state.
    pub attach_duration: Duration,
    /// Part of `attach_duration` spent waiting for running vacuums to finish.
    pub vacuum_wait_duration: Duration,
}

/// Longest an attach run waits for a running `VACUUM` before refusing to start.
const VACUUM_WAIT_LIMIT: Duration = Duration::from_secs(600);

/// Build fixture facts an attached schema must match.
pub(super) struct BuildFixtureIdentity {
    manifest_sha256: String,
    first_height: BlockHeight,
    tip: BlockId,
    block_count: u64,
    sequence_digest_hex: String,
    sequence_prefix: CanonicalBlockFactsSequenceDigest,
}

impl BuildFixtureIdentity {
    /// Reads the identity of the build fixture's manifest.
    pub(super) fn read(manifest: &FixtureManifest) -> Result<Self, BenchError> {
        let evidence = &manifest.canonical_block_facts_digest_evidence;
        if evidence.sequence_digest_version
            != CanonicalBlockFactsSequenceDigestVersion::CURRENT.value()
        {
            return Err(BenchError::fixture_format(
                "build fixture sequence digest version differs from the current version",
            ));
        }
        let digest_bytes: [u8; 32] = hex::decode(&evidence.sequence_digest_sha256)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| {
                BenchError::fixture_format("build fixture sequence digest is not 32-byte hex")
            })?;
        Ok(Self {
            manifest_sha256: manifest.digest_sha256()?,
            first_height: BlockHeight::new(manifest.from_height),
            tip: manifest.tip_id()?,
            block_count: u64::from(manifest.block_count),
            sequence_digest_hex: evidence.sequence_digest_sha256.clone(),
            sequence_prefix: CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::CURRENT,
                evidence.block_count,
                digest_bytes,
            ),
        })
    }
}

/// Row totals and segment bounds an attached build already holds.
struct PersistedBuildState {
    totals: PersistedChainTotals,
    max_segment_bytes: u64,
    tip_previous_hash: BlockHash,
    settled_tip_height: Option<BlockHeight>,
    live_tail_base_anchor_json: String,
    live_tail_checkpoint_heights: HashSet<BlockHeight>,
}

/// Restored writer session returned when attaching to a completed build.
pub struct AttachedTipSession {
    /// Open writer connection holding the acquired fence epoch.
    pub writer_conn: PostgresConnection,
    /// Restored live tail with per-block rollback checkpoints populated.
    pub initial_tail: Vec<PreparedSegmentedBlock>,
    /// Maximum settled segment payload byte length stored by the build.
    pub initial_max_segment_bytes: u64,
    /// Acquired writer fence epoch.
    pub writer_epoch: i64,
    /// Restored canonical block preparation state anchored before the live tail.
    pub prepare_state: StreamingPrepareState,
    /// Restored wallet projection at the build tip.
    pub wallet_projection: ProvisionalWalletProjection,
    /// Authenticated metadata of the attached build.
    pub evidence: AttachedBuildEvidence,
}

/// Attaches to a completed build schema configured on `config` and returns its
/// restored writer session for tip following or rollback.
pub async fn attach_writer_session(
    config: &PostgresSegmentedConfig,
) -> Result<AttachedTipSession, BenchError> {
    let tip_manifest = FixtureManifest::read(&config.fixture_directory)?;
    let attach = config
        .attach
        .as_ref()
        .ok_or_else(|| BenchError::invalid_argument("attach configuration is required"))?;
    let build_manifest = FixtureManifest::read(&attach.build_fixture_directory)?;
    let blob_store = LocalSegmentBlobStore::open_shared(&config.segment_blob_directory)?;
    let (session, _, _, _) =
        attach_session_components(config, &tip_manifest, &build_manifest, blob_store.as_ref())
            .await?;
    Ok(session)
}

/// Verifies that the configured schema is the completed build of
/// `build_manifest`, reloads its writer state, and claims it for this run.
pub(super) async fn attach_built_schema(
    config: &PostgresSegmentedConfig,
    prepared: &PreparedSourceInputs,
    build_manifest: &FixtureManifest,
) -> Result<(BulkSessionOutcome, AttachedBuildEvidence), BenchError> {
    let (session, server_settings, build_recorded_at_unix_micros, wal_after_attach) =
        attach_session_components(
            config,
            &prepared.manifest,
            build_manifest,
            prepared.segment_blob_store.as_ref(),
        )
        .await?;
    let subtree_root_count = session.prepare_state.total_subtree_root_count;
    let evidence = session.evidence;
    let outcome = BulkSessionOutcome {
        writer_conn: session.writer_conn,
        server_settings,
        build_recorded_at_unix_micros,
        bulk_stream: BulkStreamOutcome {
            timings: BulkLoadTimings::default(),
            initial_tail: session.initial_tail,
            initial_max_segment_bytes: session.initial_max_segment_bytes,
            writer_epoch: session.writer_epoch,
            prepare_state: session.prepare_state,
            subtree_root_count,
        },
        wal_after_bulk: wal_after_attach,
        bulk_wal_bytes: 0,
        wallet_projection: session.wallet_projection,
        durable_checkpoint: (Duration::ZERO, false),
        post_build_vacuum: Duration::ZERO,
    };
    Ok((outcome, evidence))
}

async fn attach_session_components(
    config: &PostgresSegmentedConfig,
    tip_manifest: &FixtureManifest,
    build_manifest: &FixtureManifest,
    segment_blob_store: &dyn SegmentBlobStore,
) -> Result<(AttachedTipSession, PostgresServerSettings, i64, WalLsn), BenchError> {
    let started = Instant::now();
    let build = BuildFixtureIdentity::read(build_manifest)?;
    require_tip_fixture_continues_build(tip_manifest, build_manifest)?;
    let activations = tip_manifest.activations_typed()?;
    let network = tip_manifest.network_typed()?;
    let predecessor = read_tip_predecessor(config, tip_manifest, &activations, &build)?;

    let writer_conn =
        connect_postgres(&config.database_url, "connecting postgres attach writer").await?;
    let server_settings = read_server_settings(&writer_conn.client).await?;
    validate_required_posture(&server_settings)?;
    let schema = config.schema_name.as_str();
    require_completed_build(&writer_conn.client, config, &build).await?;
    require_segment_blobs(&writer_conn.client, schema, segment_blob_store).await?;
    let build_recorded_at_unix_micros =
        read_build_recorded_at_unix_micros(&writer_conn.client, schema).await?;
    require_tip_checkpoint(&writer_conn.client, schema, &build, &predecessor).await?;
    let state = read_persisted_build_state(&writer_conn.client, schema, &build).await?;
    let mut initial_tail =
        load_live_tail(&writer_conn.client, config, network, &activations, &build).await?;
    let wallet_projection =
        ProvisionalWalletProjection::from_persisted(&writer_conn.client, schema).await?;
    let persisted_subtree_roots = read_persisted_subtree_roots(&writer_conn.client, schema).await?;
    let new_subtree_roots = subtree_roots_after_build(
        &persisted_subtree_roots,
        &tip_manifest.subtree_root_artifacts()?,
        build.tip.height,
    )?;

    let prepare_state = attached_prepare_state(
        config,
        activations,
        &build,
        &predecessor,
        (&state, &persisted_subtree_roots, &mut initial_tail),
    )?
    .with_manifest_subtree_roots(new_subtree_roots);

    let vacuum_wait_duration =
        wait_for_cluster_vacuums(&writer_conn.client, VACUUM_WAIT_LIMIT).await?;
    claim_build(&writer_conn.client, schema, &build).await?;
    let writer_epoch = acquire_next_writer_term(&writer_conn.client, schema).await?;
    let wal_after_attach = measure_wal_lsn(&writer_conn.client).await?;

    let evidence = AttachedBuildEvidence {
        build_fixture_manifest_sha256: build.manifest_sha256,
        build_first_height: build.first_height,
        build_tip_height: build.tip.height,
        build_tip_hash: build.tip.hash,
        build_sequence_digest_hex: build.sequence_digest_hex,
        build_block_count: build.block_count,
        writer_epoch,
        attach_duration: started.elapsed(),
        vacuum_wait_duration,
    };
    let session = AttachedTipSession {
        writer_conn,
        initial_tail,
        initial_max_segment_bytes: state.max_segment_bytes,
        writer_epoch,
        prepare_state,
        wallet_projection,
        evidence,
    };
    Ok((
        session,
        server_settings,
        build_recorded_at_unix_micros,
        wal_after_attach,
    ))
}

/// Requires every segment blob the build catalogued to be in `store` with
/// its catalogued length and a readable header, so an attach run to the wrong
/// blob directory fails before it follows the tip.
async fn require_segment_blobs(
    client: &Client,
    schema: &str,
    store: &dyn SegmentBlobStore,
) -> Result<(), BenchError> {
    let rows = client
        .query(
            &format!(
                "SELECT content_sha256, segment_byte_len FROM {schema}.canonical_settled_segment"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("listing attached segment blobs", &err))?;
    for row in rows {
        let key = SegmentBlobKey::from_sha256(slice_to_32_bytes(row.get(0), "content_sha256")?);
        let len = i64_to_u64(row.get(1), "segment_byte_len")?;
        store.read_range(key, len, 0, SEGMENT_HEADER_LEN)?;
    }
    Ok(())
}

fn require_tip_fixture_continues_build(
    tip: &FixtureManifest,
    build: &FixtureManifest,
) -> Result<(), BenchError> {
    let fingerprint_version = NetworkUpgradeActivationsFingerprintVersion::V1;
    if tip.network_typed()? != build.network_typed()?
        || tip.activations_typed()?.fingerprint(fingerprint_version)
            != build.activations_typed()?.fingerprint(fingerprint_version)
    {
        return Err(BenchError::invalid_argument(
            "the tip fixture and the build fixture differ in network or network upgrade activations",
        ));
    }
    if build.to_height.checked_add(1) != Some(tip.from_height) {
        return Err(BenchError::invalid_argument(format!(
            "the tip fixture starts at height {}, not at {} after the build fixture tip",
            tip.from_height,
            u64::from(build.to_height) + 1
        )));
    }
    Ok(())
}

/// Reads the tip fixture's authenticated predecessor checkpoint, which must
/// name the build tip.
fn read_tip_predecessor(
    config: &PostgresSegmentedConfig,
    tip_manifest: &FixtureManifest,
    activations: &NetworkUpgradeActivations,
    build: &BuildFixtureIdentity,
) -> Result<CommitmentTreeCheckpoint, BenchError> {
    let plan = CanonicalFixtureReplayPlan::read(&config.fixture_directory, tip_manifest, activations)
            .map_err(|err| {
                BenchError::invalid_argument(format!(
                    "an attach run seeds commitment trees from the tip fixture's canonical-replay-plan.json, written by capture-canonical-fixture-checkpoints: {err}"
                ))
            })?;
    let predecessor = plan.history_predecessor_checkpoint()?;
    if predecessor.block_id != build.tip {
        return Err(BenchError::invalid_argument(
            "the tip fixture's predecessor checkpoint is not the build fixture tip",
        ));
    }
    Ok(predecessor)
}

async fn require_completed_build(
    client: &Client,
    config: &PostgresSegmentedConfig,
    build: &BuildFixtureIdentity,
) -> Result<(), BenchError> {
    let schema = config.schema_name.as_str();
    let exists: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&schema],
        )
        .await
        .map_err(|err| postgres_error("checking attached schema", &err))?
        .get(0);
    if !exists {
        return Err(candidate_error(format!(
            "schema `{schema}` does not exist; run the build first"
        )));
    }
    let meta = client
        .query_one(
            &format!(
                "SELECT contract_identity, schema_version, full_blocks, max_segment_bytes,
                        settled_segment_blocks, live_tail_max_blocks,
                        completed AND build_report_validated, first_height,
                        canonical_tip_height, canonical_tip_hash, expected_sequence_digest,
                        fixture_manifest_sha256
                 FROM {schema}.schema_meta WHERE singleton"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading attached schema_meta", &err))?;
    require_matching_layout(&meta, config)?;
    require_matching_build(&meta, build)
}

fn require_matching_layout(
    meta: &tokio_postgres::Row,
    config: &PostgresSegmentedConfig,
) -> Result<(), BenchError> {
    let identity: String = meta.get(0);
    let schema_version: i32 = meta.get(1);
    if identity != POSTGRES_SEGMENTED_CONTRACT_IDENTITY
        || schema_version != i32::from(POSTGRES_SEGMENTED_SCHEMA_VERSION)
    {
        return Err(candidate_error(format!(
            "attached schema has contract `{identity}` version {schema_version}; this run writes version {POSTGRES_SEGMENTED_SCHEMA_VERSION}"
        )));
    }
    let full_blocks: bool = meta.get(2);
    if full_blocks != config.full_blocks {
        return Err(candidate_error(format!(
            "attached schema stores a different module set: full_blocks={full_blocks}, but this run has full_blocks={}",
            config.full_blocks
        )));
    }
    if i64_to_u64(meta.get(3), "max_segment_bytes")? != config.max_segment_bytes
        || i64_to_u32(meta.get(4), "settled_segment_blocks")? != config.settled_segment_blocks
        || i64_to_u32(meta.get(5), "live_tail_max_blocks")? != config.live_tail_max_blocks
    {
        return Err(candidate_error(
            "attached schema segment layout differs from --max-segment-bytes, --settled-segment-blocks, or --live-tail-max-blocks",
        ));
    }
    Ok(())
}

fn require_matching_build(
    meta: &tokio_postgres::Row,
    build: &BuildFixtureIdentity,
) -> Result<(), BenchError> {
    let manifest_sha256: String = meta.get(11);
    if manifest_sha256 != build.manifest_sha256 {
        return Err(candidate_error(format!(
            "attached schema was built from fixture manifest {manifest_sha256}, not {}",
            build.manifest_sha256
        )));
    }
    let tip_hash = decode_internal_block_hash(meta.get::<_, &[u8]>(9))
        .map_err(|err| candidate_error(format!("invalid attached canonical_tip_hash: {err}")))?;
    let tip = BlockId::new(
        BlockHeight::new(i64_to_u32(meta.get(8), "canonical_tip_height")?),
        tip_hash,
    );
    if tip != build.tip
        || BlockHeight::new(i64_to_u32(meta.get(7), "first_height")?) != build.first_height
    {
        return Err(candidate_error(format!(
            "attached schema tip {} differs from the build fixture tip {}; attach to an unused copy of the build",
            tip.height.value(),
            build.tip.height.value()
        )));
    }
    let sequence_digest: String = meta.get(10);
    if sequence_digest != build.sequence_digest_hex {
        return Err(candidate_error(
            "attached schema sequence digest differs from the build fixture",
        ));
    }
    if !meta.get::<_, bool>(6) {
        return Err(candidate_error(
            "attached schema is not a completed build: its build did not finish or its report did not validate, or an attach run already used it",
        ));
    }
    Ok(())
}

/// Requires the build's tip checkpoint to store exactly the tree sizes and
/// frontiers of the authenticated predecessor checkpoint.
async fn require_tip_checkpoint(
    client: &Client,
    schema: &str,
    build: &BuildFixtureIdentity,
    predecessor: &CommitmentTreeCheckpoint,
) -> Result<(), BenchError> {
    let row = client
        .query_opt(
            &format!(
                "SELECT block_hash, sapling_tree_size, orchard_tree_size, ironwood_tree_size,
                        sapling_frontier, orchard_frontier, ironwood_frontier
                 FROM {schema}.tree_state_checkpoint WHERE height = $1"
            ),
            &[&u32_to_i64(build.tip.height.value())],
        )
        .await
        .map_err(|err| postgres_error("reading attached tip checkpoint", &err))?
        .ok_or_else(|| {
            candidate_error("attached schema has no tree-state checkpoint at its tip")
        })?;
    let sizes = predecessor.tip_metadata();
    let frontier_bytes = |frontier: Option<&CommitmentTreeFrontier>| {
        frontier.map(|stored| stored.final_state_bytes().to_vec())
    };
    let frontiers = &predecessor.frontiers;
    let matches = row.get::<_, &[u8]>(0) == encode_internal_block_hash(build.tip.hash).as_slice()
        && i64_to_u32(row.get(1), "sapling_tree_size")? == sizes.sapling_commitment_tree_size
        && i64_to_u32(row.get(2), "orchard_tree_size")? == sizes.orchard_commitment_tree_size
        && i64_to_u32(row.get(3), "ironwood_tree_size")? == sizes.ironwood_commitment_tree_size
        && row.get::<_, Option<Vec<u8>>>(4) == frontier_bytes(frontiers.sapling())
        && row.get::<_, Option<Vec<u8>>>(5) == frontier_bytes(frontiers.orchard())
        && row.get::<_, Option<Vec<u8>>>(6) == frontier_bytes(frontiers.ironwood());
    if !matches {
        return Err(candidate_error(
            "attached tip checkpoint differs from the tip fixture's authenticated predecessor frontiers",
        ));
    }
    Ok(())
}

async fn read_persisted_build_state(
    client: &Client,
    schema: &str,
    build: &BuildFixtureIdentity,
) -> Result<PersistedBuildState, BenchError> {
    let row = client
        .query_one(
            &format!(
                "SELECT
                    (SELECT COUNT(*) FROM {schema}.transaction_location),
                    (SELECT COUNT(*) FROM {schema}.tree_state_checkpoint),
                    (SELECT COUNT(*) FROM {schema}.subtree_root),
                    (SELECT COALESCE(MAX(segment_byte_len), 0) FROM {schema}.canonical_settled_segment),
                    (SELECT previous_hash FROM {schema}.block_header WHERE height = $1 LIMIT 1),
                    settled_tip_height,
                    live_tail_base_anchor_json
                 FROM {schema}.schema_meta WHERE singleton"
            ),
            &[&u32_to_i64(build.tip.height.value())],
        )
        .await
        .map_err(|err| postgres_error("reading attached row totals", &err))?;
    let tip_previous_hash = row
        .get::<_, Option<&[u8]>>(4)
        .ok_or_else(|| candidate_error("attached schema has no block header at its tip"))
        .and_then(|bytes| {
            decode_internal_block_hash(bytes)
                .map_err(|err| candidate_error(format!("invalid tip previous_hash: {err}")))
        })?;
    let settled_tip_height = row
        .get::<_, Option<i64>>(5)
        .map(|raw| i64_to_u32(raw, "schema_meta.settled_tip_height").map(BlockHeight::new))
        .transpose()?;
    let live_tail_base_anchor_json: String = row.get(6);
    let settled_pg = settled_tip_height.map_or(-1_i64, |height| u32_to_i64(height.value()));
    let checkpoint_rows = client
        .query(
            &format!(
                "SELECT height FROM {schema}.tree_state_checkpoint WHERE height > $1 ORDER BY height ASC"
            ),
            &[&settled_pg],
        )
        .await
        .map_err(|err| postgres_error("reading live-tail tree-state checkpoint heights", &err))?;
    let live_tail_checkpoint_heights = checkpoint_rows
        .into_iter()
        .map(|cp_row| {
            i64_to_u32(cp_row.get(0), "tree_state_checkpoint.height").map(BlockHeight::new)
        })
        .collect::<Result<HashSet<_>, _>>()?;
    Ok(PersistedBuildState {
        totals: PersistedChainTotals {
            transactions: i64_to_u64(row.get(0), "transaction_location count")?,
            tree_state_checkpoints: i64_to_u64(row.get(1), "tree_state_checkpoint count")?,
            subtree_roots: i64_to_u64(row.get(2), "subtree_root count")?,
        },
        max_segment_bytes: i64_to_u64(row.get(3), "max segment_byte_len")?,
        tip_previous_hash,
        settled_tip_height,
        live_tail_base_anchor_json,
        live_tail_checkpoint_heights,
    })
}

/// Reads the subtree roots the build stored, in canonical storage order.
async fn read_persisted_subtree_roots(
    client: &Client,
    schema: &str,
) -> Result<Vec<SubtreeRootArtifact>, BenchError> {
    let rows = client
        .query(
            &format!(
                "SELECT pool, subtree_index, root_hash, completing_block_height, completing_block_hash
                 FROM {schema}.subtree_root ORDER BY pool, subtree_index"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading attached subtree roots", &err))?;
    rows.iter()
        .map(|row| {
            let protocol = match row.get::<_, i16>(0) {
                1 => ShieldedProtocol::Sapling,
                2 => ShieldedProtocol::Orchard,
                3 => ShieldedProtocol::Ironwood,
                pool => {
                    return Err(candidate_error(format!(
                        "attached subtree_root has unknown pool {pool}"
                    )));
                }
            };
            let root_hash: [u8; 32] = row
                .get::<_, &[u8]>(2)
                .try_into()
                .map_err(|_| candidate_error("attached subtree_root root_hash is not 32 bytes"))?;
            let completing_block_hash = decode_internal_block_hash(row.get::<_, &[u8]>(4))
                .map_err(|err| {
                    candidate_error(format!("invalid attached subtree_root block hash: {err}"))
                })?;
            Ok(SubtreeRootArtifact::new(
                protocol,
                SubtreeRootIndex::new(i64_to_u32(row.get(1), "subtree_root.subtree_index")?),
                SubtreeRootHash::from_bytes(root_hash),
                BlockHeight::new(i64_to_u32(
                    row.get(3),
                    "subtree_root.completing_block_height",
                )?),
                completing_block_hash,
            ))
        })
        .collect()
}

/// Returns the tip fixture's subtree roots that the build does not hold.
///
/// A fixture lists every subtree root from index 0, so the tip fixture's
/// roots for each pool must begin with exactly the roots the build stored.
/// Every root after that prefix must complete above the build tip.
fn subtree_roots_after_build(
    persisted: &[SubtreeRootArtifact],
    tip_fixture: &[SubtreeRootArtifact],
    build_tip: BlockHeight,
) -> Result<Vec<SubtreeRootArtifact>, BenchError> {
    let mut new_roots = Vec::new();
    for protocol in [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ] {
        let stored: Vec<_> = persisted
            .iter()
            .filter(|root| root.protocol == protocol)
            .collect();
        let listed: Vec<_> = tip_fixture
            .iter()
            .filter(|root| root.protocol == protocol)
            .collect();
        if listed.len() < stored.len() || listed[..stored.len()] != stored[..] {
            return Err(candidate_error(format!(
                "the tip fixture's {protocol:?} subtree roots do not begin with the {} roots the build stored",
                stored.len()
            )));
        }
        for root in &listed[stored.len()..] {
            if root.completing_block_height <= build_tip {
                return Err(candidate_error(format!(
                    "the tip fixture lists {protocol:?} subtree root {} completed at height {}, within the build, which the build did not store",
                    root.subtree_index.value(),
                    root.completing_block_height.value()
                )));
            }
            new_roots.push((*root).clone());
        }
    }
    if new_roots.len() + persisted.len() != tip_fixture.len() {
        return Err(candidate_error(
            "the tip fixture lists subtree roots of a pool the segmented schema does not store",
        ));
    }
    Ok(new_roots)
}

/// Rebuilds the unsealed live-tail blocks from `canonical_live_tail`, so tip
/// following seals them as the original writer would have.
async fn load_live_tail(
    client: &Client,
    config: &PostgresSegmentedConfig,
    network: Network,
    activations: &NetworkUpgradeActivations,
    build: &BuildFixtureIdentity,
) -> Result<Vec<PreparedSegmentedBlock>, BenchError> {
    let schema = config.schema_name.as_str();
    let rows = client
        .query(
            &format!(
                "SELECT height, block_hash, previous_hash, compact_block_bytes,
                        canonical_facts_bytes, raw_block_bytes
                 FROM {schema}.canonical_live_tail ORDER BY height ASC"
            ),
            &[],
        )
        .await
        .map_err(|err| postgres_error("loading attached canonical_live_tail", &err))?;
    let mut tail = Vec::with_capacity(rows.len());
    for row in rows {
        let height = BlockHeight::new(i64_to_u32(row.get(0), "canonical_live_tail.height")?);
        if let Some(previous) = tail
            .last()
            .map(|block: &PreparedSegmentedBlock| block.height)
            && previous.next() != Some(height)
        {
            return Err(candidate_error(
                "attached canonical_live_tail is not contiguous",
            ));
        }
        let raw_block_bytes: Option<Vec<u8>> = row.get(5);
        let raw_tx_slices = match (config.full_blocks, raw_block_bytes.as_deref()) {
            (true, Some(raw)) => raw_block_transaction_slices(network, activations, height, raw)?,
            (true, None) => {
                return Err(candidate_error(
                    "attached full-block live tail row is missing raw_block_bytes",
                ));
            }
            (false, _) => Vec::new(),
        };
        let compact_block_bytes: Vec<u8> = row.get(3);
        let compact_block = decode_compact_block_artifact(&compact_block_bytes)
            .map_err(|err| candidate_error(format!("invalid live-tail compact block: {err}")))?;
        let canonical_facts_bytes: Vec<u8> = row.get(4);
        let facts = decode_canonical_block_replay(&canonical_facts_bytes)
            .map_err(|err| candidate_error(format!("invalid live-tail replay envelope: {err}")))?
            .into_facts();
        tail.push(PreparedSegmentedBlock {
            height,
            block_hash: decode_internal_block_hash(row.get(1))
                .map_err(|err| candidate_error(format!("invalid live-tail block_hash: {err}")))?,
            previous_block_hash: decode_internal_block_hash(row.get(2)).map_err(|err| {
                candidate_error(format!("invalid live-tail previous_hash: {err}"))
            })?,
            compact_block_proto_len: compact_block_bytes.len(),
            compact_block,
            compact_block_bytes,
            facts,
            canonical_facts_bytes,
            raw_block_bytes,
            raw_tx_slices,
            tree_state_checkpoint: None,
            completed_subtree_roots: Vec::new(),
            pre_block_checkpoint: None,
        });
    }
    if tail
        .last()
        .is_some_and(|block| block.height != build.tip.height)
    {
        return Err(candidate_error(
            "attached canonical_live_tail does not end at the build tip",
        ));
    }
    Ok(tail)
}

/// Marks the build as in use, so no other attach run continues it.
async fn claim_build(
    client: &Client,
    schema: &str,
    build: &BuildFixtureIdentity,
) -> Result<(), BenchError> {
    let claimed = client
        .execute(
            &format!(
                "UPDATE {schema}.schema_meta SET completed = FALSE, build_report_validated = FALSE
                 WHERE singleton AND completed AND build_report_validated
                   AND canonical_tip_height = $1 AND fixture_manifest_sha256 = $2"
            ),
            &[
                &u32_to_i64(build.tip.height.value()),
                &build.manifest_sha256,
            ],
        )
        .await
        .map_err(|err| postgres_error("claiming attached build", &err))?;
    if claimed != 1 {
        return Err(candidate_error(
            "another attach run claimed this build first",
        ));
    }
    Ok(())
}

async fn acquire_next_writer_term(client: &Client, schema: &str) -> Result<i64, BenchError> {
    let current_epoch: i64 = client
        .query_one(
            &format!("SELECT writer_epoch FROM {schema}.canonical_writer_fence WHERE singleton"),
            &[],
        )
        .await
        .map_err(|err| postgres_error("reading attached writer fence", &err))?
        .get(0);
    acquire_post_finalize_writer_term(client, schema, current_epoch, BENCHMARK_LEASE_DURATION_MS)
        .await
}

fn attached_prepare_state(
    config: &PostgresSegmentedConfig,
    activations: NetworkUpgradeActivations,
    build: &BuildFixtureIdentity,
    predecessor: &CommitmentTreeCheckpoint,
    tail_context: (
        &PersistedBuildState,
        &[SubtreeRootArtifact],
        &mut [PreparedSegmentedBlock],
    ),
) -> Result<StreamingPrepareState, BenchError> {
    let (state, persisted_subtree_roots, initial_tail) = tail_context;
    verify_live_tail_span_bounds(state.settled_tip_height, build, initial_tail)?;
    let mut prepare_state = StreamingPrepareState::from_live_tail_base_anchor_json(
        &state.live_tail_base_anchor_json,
        activations,
        config.full_blocks,
        build.first_height,
        config.block_prepare_concurrency,
    )?;
    if !prepare_state.hashes_commitment_trees() {
        return Err(candidate_error(
            "attached schema live_tail_base_anchor_json is missing commitment trees",
        ));
    }
    for block in initial_tail.iter_mut() {
        let block_roots = persisted_subtree_roots
            .iter()
            .filter(|root| {
                root.completing_block_height == block.height
                    && root.completing_block_hash == block.block_hash
            })
            .cloned()
            .collect();
        prepare_state.replay_persisted_live_tail_block(
            block,
            state.live_tail_checkpoint_heights.contains(&block.height),
            block_roots,
        )?;
    }
    verify_attached_prepare_state(&prepare_state, build, predecessor, state)?;
    let policy = CheckpointPolicy {
        build_tip: Some(build.tip.height),
        every_block_from: build.tip.height.next(),
    };
    let run_start_height = build
        .tip
        .height
        .next()
        .unwrap_or(BlockHeight::new(u32::MAX));
    Ok(prepare_state
        .with_checkpoint_policy(policy)
        .with_run_start_height(run_start_height))
}

fn verify_live_tail_span_bounds(
    settled_tip_height: Option<BlockHeight>,
    build: &BuildFixtureIdentity,
    initial_tail: &[PreparedSegmentedBlock],
) -> Result<(), BenchError> {
    match (settled_tip_height, initial_tail.first()) {
        (Some(settled), Some(first_tail)) if settled.next() == Some(first_tail.height) => Ok(()),
        (None, Some(first_tail)) if first_tail.height == build.first_height => Ok(()),
        (Some(settled), None) if settled == build.tip.height => Ok(()),
        _ => Err(candidate_error(
            "attached canonical_live_tail span does not align with settled_tip_height",
        )),
    }
}

fn verify_attached_prepare_state(
    prepare_state: &StreamingPrepareState,
    build: &BuildFixtureIdentity,
    predecessor: &CommitmentTreeCheckpoint,
    state: &PersistedBuildState,
) -> Result<(), BenchError> {
    if prepare_state.sequence_builder.clone().finish() != build.sequence_prefix {
        return Err(candidate_error(
            "replayed live tail sequence digest disagrees with build manifest prefix",
        ));
    }
    let replayed_totals = PersistedChainTotals {
        transactions: prepare_state.total_tx_count,
        tree_state_checkpoints: prepare_state.total_checkpoint_count,
        subtree_roots: prepare_state.total_subtree_root_count,
    };
    if replayed_totals != state.totals {
        return Err(candidate_error(
            "replayed live tail totals disagree with persisted schema totals",
        ));
    }
    if prepare_state.last_block_meta
        != Some((build.tip.height, build.tip.hash, state.tip_previous_hash))
    {
        return Err(candidate_error(
            "replayed live tail tip metadata disagrees with persisted build tip",
        ));
    }
    if prepare_state.tree_sizes()
        != CommitmentTreeSizes::from_tip_metadata(predecessor.tip_metadata())
        || prepare_state.cross_checked_frontiers()?.as_ref() != Some(&predecessor.frontiers)
    {
        return Err(candidate_error(
            "replayed live tail commitment trees disagree with predecessor frontiers",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(protocol: ShieldedProtocol, index: u32, height: u32) -> SubtreeRootArtifact {
        SubtreeRootArtifact::new(
            protocol,
            SubtreeRootIndex::new(index),
            SubtreeRootHash::from_bytes([u8::try_from(index).unwrap_or(u8::MAX); 32]),
            BlockHeight::new(height),
            BlockHash::from_bytes([u8::try_from(height % 256).unwrap_or(0); 32]),
        )
    }

    #[test]
    fn attach_inserts_only_the_roots_completed_after_the_build() -> Result<(), BenchError> {
        let sapling = ShieldedProtocol::Sapling;
        let orchard = ShieldedProtocol::Orchard;
        let persisted = [
            root(sapling, 0, 10),
            root(sapling, 1, 40),
            root(orchard, 0, 30),
        ];
        let tip = [
            root(sapling, 0, 10),
            root(sapling, 1, 40),
            root(sapling, 2, 60),
            root(orchard, 0, 30),
        ];
        let build_tip = BlockHeight::new(50);
        assert_eq!(
            subtree_roots_after_build(&persisted, &tip, build_tip)?,
            [root(sapling, 2, 60)]
        );
        assert!(subtree_roots_after_build(&persisted, &tip[..2], build_tip).is_err());
        let tip_with_orchard_only = [root(orchard, 0, 30)];
        assert!(subtree_roots_after_build(&persisted, &tip_with_orchard_only, build_tip).is_err());
        Ok(())
    }

    #[test]
    fn attach_refuses_a_tip_fixture_whose_roots_disagree_with_the_build() {
        let sapling = ShieldedProtocol::Sapling;
        let persisted = [root(sapling, 0, 10)];
        let build_tip = BlockHeight::new(50);
        let mut different = root(sapling, 0, 10);
        different.root_hash = SubtreeRootHash::from_bytes([9; 32]);
        assert!(subtree_roots_after_build(&persisted, &[different], build_tip).is_err());
        let missed_in_build = [root(sapling, 0, 10), root(sapling, 1, 45)];
        assert!(subtree_roots_after_build(&persisted, &missed_in_build, build_tip).is_err());
    }
}
