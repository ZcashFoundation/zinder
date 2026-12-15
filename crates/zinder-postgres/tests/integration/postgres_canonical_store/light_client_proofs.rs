//! Light-client proof rows through construction, live appends, suffix
//! replacement, and reopen, checked against the solved history fixture.
//!
//! Proofs from the solved fixture go through the wallet's verifier. A separate
//! storage test uses public-network header lengths with synthetic solutions.

use std::collections::BTreeMap;

use tokio_postgres::error::SqlState;
use zinder_core::{BlockSelector, history::verify_history};
use zinder_ingest::{
    CommitmentTreeSizes, RawBlobPolicy, position_canonical_block, prepare_canonical_block,
};
use zinder_postgres::PostgresCanonicalSnapshot;
use zinder_source::SourceBlock;
use zinder_store::CanonicalEventFence;
use zinder_store::light_client_proofs::{HistoryProofPlan, ProofInput, extract_solution};
use zinder_testkit::{Nu8RegtestChain, history_chain::history_chain};

use super::*;

/// Tip of the constructed baseline, below the NU7 activation at 25.
const BASELINE_TIP: u32 = 24;
/// Settled tip of the baseline, below the fixture's fork after height 22.
const BASELINE_SETTLED: u32 = 20;
/// With four-block segments, construction seals heights 1 to 12 from memory.
const REORG_WINDOW_BLOCKS: u32 = 10;
const SEGMENT_BLOCKS: u32 = 4;
/// Blocks per construction batch, unaligned with the segment size.
const BATCH_BLOCKS: usize = 5;
/// A Regtest consensus header: 140 fixed bytes, a one-byte solution length,
/// and a 36-byte Equihash solution.
const REGTEST_HEADER_BYTES: usize = 177;

#[derive(Clone, Copy, Debug)]
enum Branch {
    Main,
    Replacement,
}

struct BranchBlocks {
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
}

/// Both fixture branches as decoded source blocks with node checkpoints.
struct ProofChain {
    activations: NetworkUpgradeActivations,
    genesis_time_seconds: u32,
    main: BranchBlocks,
    replacement: BranchBlocks,
}

fn source_block(height: usize, raw: Vec<u8>) -> Result<(BlockHeight, SourceBlock)> {
    let height = BlockHeight::new(u32::try_from(height)?);
    let block = SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, height, raw)?;
    Ok((height, block))
}

impl ProofChain {
    fn load() -> Result<Self> {
        let fixture = history_chain()?;
        let mut main = fixture
            .blocks
            .into_iter()
            .enumerate()
            .map(|(height, raw)| source_block(height, raw))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let (_, genesis) = main
            .pop_first()
            .ok_or_else(|| eyre!("the fixture has no genesis"))?;
        let first_replaced = usize::try_from(fixture.fork_height.value())? + 1;
        let replacement = main
            .range(..BlockHeight::new(u32::try_from(first_replaced)?))
            .map(|(height, block)| Ok((*height, block.clone())))
            .chain(
                fixture
                    .replacement
                    .into_iter()
                    .enumerate()
                    .map(|(offset, raw)| source_block(first_replaced + offset, raw)),
            )
            .collect::<Result<BTreeMap<_, _>>>()?;
        let activations = fixture.activations;
        let branch = |blocks: BTreeMap<BlockHeight, SourceBlock>| -> Result<BranchBlocks> {
            let checkpoints = Nu8RegtestChain::tree_state_checkpoints_for(&blocks, &activations)?;
            Ok(BranchBlocks {
                blocks,
                checkpoints,
            })
        };
        Ok(Self {
            main: branch(main)?,
            replacement: branch(replacement)?,
            genesis_time_seconds: genesis.block_time_seconds,
            activations,
        })
    }

    const fn branch(&self, branch: Branch) -> &BranchBlocks {
        match branch {
            Branch::Main => &self.main,
            Branch::Replacement => &self.replacement,
        }
    }

    fn block(&self, branch: Branch, height: u32) -> Result<&SourceBlock> {
        self.branch(branch)
            .blocks
            .get(&BlockHeight::new(height))
            .ok_or_else(|| eyre!("{branch:?} has no block at height {height}"))
    }

    fn checkpoint(&self, branch: Branch, height: u32) -> Result<&CommitmentTreeCheckpoint> {
        self.branch(branch)
            .checkpoints
            .get(&BlockHeight::new(height))
            .ok_or_else(|| eyre!("{branch:?} has no checkpoint at height {height}"))
    }

    fn block_id(&self, branch: Branch, height: u32) -> Result<BlockId> {
        Ok(BlockId::new(
            BlockHeight::new(height),
            self.block(branch, height)?.hash,
        ))
    }

    fn consensus_header(&self, branch: Branch, height: u32) -> Result<&[u8]> {
        self.block(branch, height)?
            .raw_block_bytes
            .get(..REGTEST_HEADER_BYTES)
            .ok_or_else(|| eyre!("block {height} is shorter than its header"))
    }

    /// Builds a block through the ingest artifact builder, with proof input
    /// derived from the node checkpoint when `proofs` is set.
    fn build_block(
        &self,
        branch: Branch,
        height: u32,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<CanonicalBuildBlock> {
        let source = self.block(branch, height)?;
        let checkpoint = self.checkpoint(branch, height)?;
        let mut tree_sizes = match height.checked_sub(1) {
            Some(parent) if parent > 0 => CommitmentTreeSizes::from_tip_metadata(
                self.checkpoint(branch, parent)?.tip_metadata(),
            ),
            _ => CommitmentTreeSizes::default(),
        };
        let policy = if retention.full_blocks() {
            RawBlobPolicy::All
        } else {
            RawBlobPolicy::None
        };
        let prepared = prepare_canonical_block(source, &self.activations, policy)?;
        let positioned = position_canonical_block(prepared, &mut tree_sizes)?;
        let solution = (!retention.full_blocks())
            .then(|| extract_solution(&source.raw_block_bytes))
            .transpose()?;
        let roots = checkpoint
            .frontiers
            .final_note_commitment_roots(checkpoint.block_id);
        Ok(CanonicalBuildBlock {
            proof_input: proofs.then(|| Box::new(ProofInput { roots, solution })),
            facts: positioned.facts,
            replay_envelope: positioned.replay_envelope,
            compact_block: positioned.compact_block,
            tip_metadata: positioned.tip_metadata,
            tree_state_checkpoint: Some(checkpoint.clone()),
            transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
            block_blob: positioned.retained_raw_blobs.block_blob,
        })
    }

    fn build_blocks(
        &self,
        branch: Branch,
        heights: std::ops::RangeInclusive<u32>,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<Vec<CanonicalBuildBlock>> {
        heights
            .map(|height| self.build_block(branch, height, retention, proofs))
            .collect()
    }

    fn created_at(&self, branch: Branch, height: u32) -> Result<UnixTimestampMillis> {
        let seconds = self.block(branch, height)?.block_time_seconds;
        Ok(UnixTimestampMillis::new(u64::from(seconds) * 1_000))
    }

    fn writer_config(&self, env: &PostgresTestEnv, proofs: bool) -> PostgresWriterConfig {
        let config = env.writer_config("proofs", SEGMENT_BLOCKS, Duration::from_secs(60));
        if proofs {
            config.with_light_client_proofs(&self.activations)
        } else {
            config
        }
    }

    fn build_plan(
        &self,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<CanonicalStoreBuildPlan> {
        Ok(CanonicalStoreBuildPlan::complete(
            &self.activations,
            self.genesis_time_seconds,
            self.block_id(Branch::Main, BASELINE_TIP)?,
            retention,
            CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        )?
        .with_light_client_proofs(proofs)?)
    }

    async fn begin(
        &self,
        env: &PostgresTestEnv,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<PostgresCanonicalBuilder> {
        Ok(PostgresCanonicalBuilder::begin_construction(
            self.writer_config(env, proofs),
            self.build_plan(retention, proofs)?,
            CURSOR_AUTH_KEY,
        )
        .await?)
    }

    /// Loads the main branch through the baseline tip and publishes it.
    async fn finish(
        &self,
        mut builder: PostgresCanonicalBuilder,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<PostgresCanonicalWriter> {
        let blocks = self.build_blocks(Branch::Main, 1..=BASELINE_TIP, retention, proofs)?;
        let mut remaining = blocks.into_iter().peekable();
        while remaining.peek().is_some() {
            let batch = remaining.by_ref().take(BATCH_BLOCKS).collect();
            builder.bulk_load_blocks(batch, Vec::new()).await?;
        }
        let (writer, _) = builder
            .finish_baseline(
                self.block_id(Branch::Main, BASELINE_SETTLED)?,
                self.created_at(Branch::Main, BASELINE_TIP)?,
                &self.activations,
            )
            .await?;
        Ok(writer)
    }

    async fn construct(
        &self,
        env: &PostgresTestEnv,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<PostgresCanonicalWriter> {
        let builder = self.begin(env, retention, proofs).await?;
        self.finish(builder, retention, proofs).await
    }

    async fn reopen(
        &self,
        env: &PostgresTestEnv,
        retention: RawBlobRetention,
        proofs: bool,
    ) -> Result<PostgresCanonicalWriter> {
        Ok(self
            .open_writer(self.writer_config(env, proofs), retention)
            .await?)
    }

    async fn open_writer(
        &self,
        config: PostgresWriterConfig,
        retention: RawBlobRetention,
    ) -> Result<PostgresCanonicalWriter, PostgresStoreError> {
        let reorg = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS).map_err(|error| {
            PostgresStoreError::AdmissionRefused {
                reason: error.to_string(),
            }
        })?;
        PostgresCanonicalWriter::open_ready(
            config,
            Network::ZcashRegtest,
            retention,
            reorg,
            &self.activations,
        )
        .await
    }

    /// Appends `height` of `branch` above the writer's visible tip.
    async fn append(
        &self,
        writer: &mut PostgresCanonicalWriter,
        (branch, height): (Branch, u32),
        settled: u32,
        proofs: bool,
    ) -> Result<CanonicalEventFence> {
        let commit = LiveAppendCommit {
            block: self.build_block(branch, height, writer.raw_blob_retention(), proofs)?,
            subtree_roots: Vec::new(),
            settled_tip: self.block_id(branch, settled)?,
            created_at: self.created_at(branch, height)?,
        };
        Ok(writer.commit_live_append(commit, &self.activations).await?)
    }

    /// Requests a proof for `heights` under `anchor` and checks it with the
    /// wallet's verifier against the fixture's identities and roots.
    async fn assert_verified_proof(
        &self,
        snapshot: &PostgresCanonicalSnapshot,
        (branch, anchor): (Branch, u32),
        heights: &[u32],
    ) -> Result<()> {
        let anchor = self.block_id(branch, anchor)?;
        let heights: Vec<BlockHeight> = heights.iter().copied().map(BlockHeight::new).collect();
        let plan = HistoryProofPlan::new(&self.activations, anchor, &heights)?;
        let proof = snapshot
            .history_proof(&plan)
            .await?
            .ok_or_else(|| eyre!("no proof under anchor {}", anchor.height.value()))?;
        let verified = verify_history(&self.activations, anchor, &heights, &proof)?;
        let served: Vec<_> = verified
            .iter()
            .map(|block| (block.block_id(), block.roots()))
            .collect();
        let expected = heights
            .iter()
            .map(|height| {
                let checkpoint = self.checkpoint(branch, height.value())?;
                Ok((
                    checkpoint.block_id,
                    checkpoint
                        .frontiers
                        .final_note_commitment_roots(checkpoint.block_id),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(served, expected, "proof under {anchor:?}");
        assert!(verified.iter().all(|block| block.anchor() == anchor));
        Ok(())
    }

    /// Returns whether the snapshot serves no proof for `heights` under `anchor`.
    async fn serves_no_proof(
        &self,
        snapshot: &PostgresCanonicalSnapshot,
        anchor: BlockId,
        heights: &[u32],
    ) -> Result<bool> {
        let heights: Vec<BlockHeight> = heights.iter().copied().map(BlockHeight::new).collect();
        let plan = HistoryProofPlan::new(&self.activations, anchor, &heights)?;
        Ok(snapshot.history_proof(&plan).await?.is_none())
    }

    /// Checks the consensus header the snapshot rebuilds at every height of
    /// `branch` in `heights`.
    async fn assert_consensus_headers(
        &self,
        snapshot: &PostgresCanonicalSnapshot,
        branch: Branch,
        heights: std::ops::RangeInclusive<u32>,
    ) -> Result<()> {
        for height in heights {
            let served = snapshot
                .consensus_header_by_selector(BlockSelector::from_height(BlockHeight::new(height)))
                .await?
                .map(|(_, bytes)| bytes);
            assert_eq!(
                served.as_deref(),
                Some(self.consensus_header(branch, height)?),
                "consensus header at {height}"
            );
        }
        Ok(())
    }
}

/// Asserts one proof row per stored header and no row without a header.
async fn assert_proof_rows_match_headers(env: &PostgresTestEnv, headers: i64) -> Result<()> {
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_header")
            .await?,
        headers
    );
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.block_header h
             JOIN {schema}.light_client_proof p USING (height)",
        )
        .await?,
        headers
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.light_client_proof")
            .await?,
        headers
    );
    Ok(())
}

/// Runs `sql` against the test schema, as an operator or another binary would.
async fn execute_sql(
    env: &PostgresTestEnv,
    sql: &str,
) -> Result<core::result::Result<(), tokio_postgres::Error>> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let executed = client
        .batch_execute(&sql.replace("{schema}", &env.schema_name))
        .await;
    drop(client);
    driver.abort();
    Ok(executed)
}

/// Asserts an admission refusal whose reason names `cause`.
fn assert_refused<T>(outcome: core::result::Result<T, PostgresStoreError>, cause: &str) {
    let named = matches!(
        &outcome,
        Err(PostgresStoreError::AdmissionRefused { reason }) if reason.contains(cause)
    );
    assert!(
        named,
        "expected an admission refusal naming {cause}, got {:?}",
        outcome.err()
    );
}

async fn open_snapshot(
    env: &PostgresTestEnv,
    full_blocks: bool,
) -> Result<PostgresCanonicalSnapshot> {
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashRegtest, full_blocks))
            .await?;
    Ok(snapshot)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn lean_construction_serves_verified_proofs_across_every_upgrade() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_lean").await?;
    let chain = ProofChain::load()?;
    let writer = chain.construct(&env, RawBlobRetention::None, true).await?;
    assert!(writer.light_client_proofs());
    assert_proof_rows_match_headers(&env, BASELINE_TIP.into()).await?;
    assert!(
        env.count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
            .await?
            >= 3,
        "construction seals the early chunks from memory"
    );

    let snapshot = open_snapshot(&env, false).await?;
    assert!(snapshot.light_client_proofs());
    chain
        .assert_consensus_headers(&snapshot, Branch::Main, 1..=BASELINE_TIP)
        .await?;
    assert_eq!(
        snapshot
            .consensus_header_by_selector(BlockSelector::from_height(BlockHeight::new(
                BASELINE_TIP + 1
            )))
            .await?,
        None
    );
    // One leaf in each of the seven history trees below the anchor.
    chain
        .assert_verified_proof(
            &snapshot,
            (Branch::Main, BASELINE_TIP),
            &[1, 5, 8, 11, 14, 17, 23],
        )
        .await?;
    chain
        .assert_verified_proof(&snapshot, (Branch::Main, 12), &[3, 10, 11])
        .await?;

    let other_tip = chain.block_id(Branch::Replacement, BASELINE_TIP)?;
    assert!(chain.serves_no_proof(&snapshot, other_tip, &[5]).await?);
    let above_tip = chain.block_id(Branch::Main, BASELINE_TIP + 1)?;
    assert!(chain.serves_no_proof(&snapshot, above_tip, &[5]).await?);
    env.cleanup().await
}

/// Keep the fixture's transactions and frontiers. Link its first two V1
/// epochs under a Testnet genesis using full-length, unsolved headers.
fn public_header_blocks(chain: &mut ProofChain) -> Result<Vec<CanonicalBuildBlock>> {
    use zinder_core::{history::HistoryTree, wire::encode_internal_block_hash};

    let network = Network::ZcashTestnet;
    chain.activations =
        NetworkUpgradeActivations::new(network, chain.activations.activations().to_vec())?;
    let mut tree = HistoryTree::default();
    let mut parent = network.genesis_hash();
    let mut blocks = Vec::new();
    for height in 1..=6 {
        let at = BlockHeight::new(height);
        let source = &chain.block(Branch::Main, height)?.raw_block_bytes;
        let mut raw = source[..140].to_vec();
        raw[4..36].copy_from_slice(&encode_internal_block_hash(parent));
        raw[68..100].copy_from_slice(&tree.root().unwrap_or_default());
        raw[104..108].copy_from_slice(&0x2007_ffff_u32.to_le_bytes());
        raw.extend([253, 64, 5]);
        raw.extend([0xab; 1_344]);
        raw.extend_from_slice(&source[REGTEST_HEADER_BYTES..]);
        let source = SourceBlock::from_raw_block_bytes(network, at, raw)?;
        parent = source.hash;
        chain.main.blocks.insert(at, source);
        let checkpoint = chain
            .main
            .checkpoints
            .get_mut(&at)
            .ok_or_else(|| eyre!("missing checkpoint"))?;
        checkpoint.block_id = BlockId::new(at, parent);
        let roots = checkpoint
            .frontiers
            .final_note_commitment_roots(checkpoint.block_id);
        let block = chain.build_block(Branch::Main, height, RawBlobRetention::None, true)?;
        tree.append(
            &chain.activations,
            &block.facts.block_header,
            roots,
            block.facts.transactions.iter().map(|tx| &tx.public_facts),
        )?;
        blocks.push(block);
    }
    Ok(blocks)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn public_network_proofs_keep_activation_headers_and_check_shortened_rows() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_project").await?;
    let mut chain = ProofChain::load()?;
    let blocks = public_header_blocks(&mut chain)?;
    let anchor = chain.block_id(Branch::Main, 6)?;
    let build = CanonicalStoreBuildPlan::complete(
        &chain.activations,
        chain.genesis_time_seconds,
        anchor,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
    )?
    .with_light_client_proofs(true)?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        chain.writer_config(&env, true),
        build,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (_writer, _) = builder
        .finish_baseline(
            chain.block_id(Branch::Main, 4)?,
            chain.created_at(Branch::Main, 6)?,
            &chain.activations,
        )
        .await?;
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashTestnet, false)).await?;
    let plan = HistoryProofPlan::new(
        &chain.activations,
        anchor,
        &[BlockHeight::new(1), BlockHeight::new(5)],
    )?;
    let proof = snapshot
        .history_proof(&plan)
        .await?
        .ok_or_else(|| eyre!("missing proof"))?;
    assert_eq!(proof.epochs.len(), 2);
    for (epoch, height) in proof.epochs.iter().zip([4, 6]) {
        assert_eq!(epoch.committing_height, BlockHeight::new(height));
        assert_eq!(
            epoch.header,
            chain.block(Branch::Main, height)?.raw_block_bytes[..1_487]
        );
    }
    execute_sql(
        &env,
        "UPDATE {schema}.light_client_proof
         SET proof_row = substring(proof_row FROM 1 FOR octet_length(proof_row) - 1)
         WHERE height = 1",
    )
    .await??;
    assert!(matches!(
        snapshot.history_proof(&plan).await,
        Err(PostgresStoreError::ArtifactCorrupt { .. })
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn missing_retained_header_is_corrupt_for_header_and_proof_reads() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_missing_header").await?;
    let chain = ProofChain::load()?;
    let _writer = chain.construct(&env, RawBlobRetention::None, true).await?;
    let snapshot = open_snapshot(&env, false).await?;
    let anchor = chain.block_id(Branch::Main, 12)?;
    let plan = HistoryProofPlan::new(&chain.activations, anchor, &[BlockHeight::new(3)])?;
    execute_sql(&env, "DELETE FROM {schema}.block_header WHERE height = 12").await??;
    assert!(matches!(
        snapshot
            .consensus_header_by_selector(BlockSelector::from_height(anchor.height))
            .await,
        Err(PostgresStoreError::ArtifactCorrupt { .. })
    ));
    assert!(matches!(
        snapshot.history_proof(&plan).await,
        Err(PostgresStoreError::ArtifactCorrupt { .. })
    ));
    assert_eq!(
        snapshot
            .consensus_header_by_selector(BlockSelector::from_hash(anchor.hash))
            .await?,
        None
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_displaced_committing_header_is_store_damage() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_bad_key").await?;
    let chain = ProofChain::load()?;
    let _writer = chain.construct(&env, RawBlobRetention::None, true).await?;
    let snapshot = open_snapshot(&env, false).await?;
    let anchor = chain.block_id(Branch::Main, BASELINE_TIP)?;
    let plan = HistoryProofPlan::new(&chain.activations, anchor, &[BlockHeight::new(2)])?;
    assert_eq!(
        env.count_query(
            "WITH displaced AS (
                UPDATE {schema}.block_header SET header_bytes =
                    (SELECT header_bytes FROM {schema}.block_header WHERE height = 5)
                WHERE height = 4 RETURNING height
            ) SELECT COUNT(*) FROM displaced",
        )
        .await?,
        1,
    );
    assert!(matches!(
        snapshot.history_proof(&plan).await,
        Err(PostgresStoreError::ArtifactCorrupt { reason, .. })
            if reason.contains("header height does not match row 4")
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn proofs_reuse_checked_activation_headers_without_admitting_raw_bodies() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_headers").await?;
    let chain = ProofChain::load()?;
    let _writer = chain.construct(&env, RawBlobRetention::All, true).await?;
    let (client, conn) = tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(conn);
    let row = client
        .query_one(
            &format!(
                "SELECT raw_block_content_sha256 FROM {}.settled_segment_catalog \
                 WHERE start_height <= 4 AND end_height >= 4",
                env.schema_name,
            ),
            &[],
        )
        .await?;
    driver.abort();
    let digest: &[u8] = row.get(0);
    let probe = Arc::new(SegmentRangeProbe {
        inner: Arc::clone(&env.blob_store),
        keys: vec![SegmentBlobKey::from_sha256(digest.try_into()?)],
        calls: std::array::from_fn(|_| AtomicUsize::new(0)),
        waiting: AtomicUsize::new(0),
        started: tokio::sync::Notify::new(),
        gate: tokio::sync::Semaphore::new(1),
    });
    let config = PostgresReaderConfig {
        blob_store: Arc::clone(&probe) as Arc<dyn SegmentBlobStore>,
        ..env.reader_config(Network::ZcashRegtest, true)
    };
    let (_, snapshot, _) = PostgresCanonicalReader::open(config).await?;
    let reads = || probe.calls[0].load(Ordering::SeqCst);
    let anchor = (Branch::Main, BASELINE_TIP);
    let wrong = BlockId::new(
        BlockHeight::new(BASELINE_TIP),
        chain.block_id(Branch::Main, 4)?.hash,
    );
    assert!(chain.serves_no_proof(&snapshot, wrong, &[2]).await?);
    assert_eq!(reads(), 0);

    chain.assert_verified_proof(&snapshot, anchor, &[2]).await?;
    let initial = reads();
    assert!(initial > 0);
    chain
        .assert_verified_proof(&snapshot, anchor, &[3, 10])
        .await?;
    chain
        .assert_consensus_headers(&snapshot, Branch::Main, 4..=4)
        .await?;
    assert_eq!(reads(), initial, "re-fetched the immutable Canopy header");

    let block = snapshot
        .block_blob_at(BlockHeight::new(4))
        .await?
        .ok_or_else(|| eyre!("missing block"))?;
    assert_eq!(
        block.raw_block_bytes,
        chain.block(Branch::Main, 4)?.raw_block_bytes
    );
    assert!(
        reads() > initial,
        "a prefix populated the verified body cache"
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn full_construction_rebuilds_headers_from_sealed_and_live_raw_blocks() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_full").await?;
    let chain = ProofChain::load()?;
    let writer = chain.construct(&env, RawBlobRetention::All, true).await?;
    assert!(writer.light_client_proofs());
    assert_proof_rows_match_headers(&env, BASELINE_TIP.into()).await?;
    assert!(
        env.count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
            .await?
            > 0
    );
    assert!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.live_tail_block WHERE raw_block_bytes IS NOT NULL",
        )
        .await?
            > 0
    );

    let snapshot = open_snapshot(&env, true).await?;
    chain
        .assert_consensus_headers(&snapshot, Branch::Main, 1..=BASELINE_TIP)
        .await?;
    chain
        .assert_verified_proof(
            &snapshot,
            (Branch::Main, BASELINE_TIP),
            &[2, 4, 9, 13, 18, 21, 23],
        )
        .await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_appends_extend_history_across_an_upgrade_and_after_reopen() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_append").await?;
    let chain = ProofChain::load()?;
    let mut writer = chain.construct(&env, RawBlobRetention::None, true).await?;
    // The builder hands over its tree, then NU7 opens a new one at 25.
    for height in 25..=26 {
        chain
            .append(&mut writer, (Branch::Main, height), BASELINE_SETTLED, true)
            .await?;
    }
    writer.release_lease().await?;

    // A reopened writer restores the NU7 peaks from stored rows.
    let mut writer = chain.reopen(&env, RawBlobRetention::None, true).await?;
    assert!(writer.light_client_proofs());
    for height in 27..=30 {
        chain
            .append(&mut writer, (Branch::Main, height), BASELINE_SETTLED, true)
            .await?;
    }
    assert_proof_rows_match_headers(&env, 30).await?;

    let snapshot = open_snapshot(&env, false).await?;
    chain
        .assert_consensus_headers(&snapshot, Branch::Main, 25..=30)
        .await?;
    chain
        .assert_verified_proof(&snapshot, (Branch::Main, 30), &[3, 10, 19, 24, 25, 27, 29])
        .await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn wrong_fork_parent_is_an_invalid_request_with_or_without_proofs() -> Result<()> {
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::None;
    for proofs in [false, true] {
        let env = PostgresTestEnv::setup("wrong_proof_parent").await?;
        let mut writer = chain.construct(&env, retention, proofs).await?;
        // The replacement starts at 23. Omitting that block names a parent
        // which exists only on the replacement branch.
        let suffix = chain
            .build_blocks(Branch::Replacement, 24..=29, retention, proofs)?
            .into_iter()
            .map(|block| (block, Vec::new()))
            .collect();
        let refusal = writer
            .commit_live_replacement(
                BlockHeight::new(24),
                suffix,
                &chain.activations,
                chain.created_at(Branch::Replacement, 29)?,
            )
            .await;
        assert!(
            matches!(refusal, Err(PostgresStoreError::InvalidRequest { ref reason }) if reason.contains("parent")),
            "{refusal:?}"
        );
        writer.release_lease().await?;
        env.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn replacement_rewrites_history_rows_from_the_fork_parent() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_replace").await?;
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::All;
    let mut writer = chain.construct(&env, retention, true).await?;
    let stale = open_snapshot(&env, true).await?;
    let replacement = chain
        .build_blocks(Branch::Replacement, 23..=29, retention, true)?
        .into_iter()
        .map(|block| (block, Vec::new()))
        .collect();
    writer
        .commit_live_replacement(
            BlockHeight::new(23),
            replacement,
            &chain.activations,
            chain.created_at(Branch::Replacement, 29)?,
        )
        .await?;
    let stale_plan = HistoryProofPlan::new(
        &chain.activations,
        chain.block_id(Branch::Main, BASELINE_TIP)?,
        &[BlockHeight::new(5)],
    )?;
    assert!(matches!(
        stale.history_proof(&stale_plan).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    writer.release_lease().await?;

    let mut writer = chain.reopen(&env, retention, true).await?;
    chain
        .append(
            &mut writer,
            (Branch::Replacement, 30),
            BASELINE_SETTLED,
            true,
        )
        .await?;
    chain
        .append(&mut writer, (Branch::Replacement, 31), 21, true)
        .await?;
    assert_proof_rows_match_headers(&env, 31).await?;

    let snapshot = open_snapshot(&env, true).await?;
    chain
        .assert_consensus_headers(&snapshot, Branch::Main, 1..=22)
        .await?;
    chain
        .assert_consensus_headers(&snapshot, Branch::Replacement, 23..=31)
        .await?;
    chain
        .assert_verified_proof(
            &snapshot,
            (Branch::Replacement, 31),
            &[6, 15, 22, 23, 25, 28, 30],
        )
        .await?;
    let displaced = chain.block_id(Branch::Main, BASELINE_TIP)?;
    assert!(chain.serves_no_proof(&snapshot, displaced, &[5]).await?);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_store_without_proofs_refuses_proof_input_and_serves_none() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_off").await?;
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::None;
    let mut builder = chain.begin(&env, retention, false).await?;
    let with_input = chain.build_blocks(Branch::Main, 1..=3, retention, true)?;
    assert!(matches!(
        builder.bulk_load_blocks(with_input, Vec::new()).await,
        Err(PostgresStoreError::InvalidRequest { .. })
    ));
    // The refused batch left the builder at genesis.
    let mut writer = chain.finish(builder, retention, false).await?;
    assert!(!writer.light_client_proofs());
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.light_client_proof")
            .await?,
        0
    );

    let fence = writer.event_fence();
    let refused = chain
        .append(&mut writer, (Branch::Main, 25), BASELINE_SETTLED, true)
        .await;
    assert!(
        refused.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<PostgresStoreError>(),
            Some(PostgresStoreError::InvalidRequest { .. })
        )),
        "{refused:?}"
    );
    assert_eq!(writer.event_fence(), fence);
    chain
        .append(&mut writer, (Branch::Main, 25), BASELINE_SETTLED, false)
        .await?;

    let snapshot = open_snapshot(&env, false).await?;
    assert!(!snapshot.light_client_proofs());
    assert_eq!(
        snapshot
            .consensus_header_by_selector(BlockSelector::from_height(BlockHeight::new(5)))
            .await?,
        None
    );
    let anchor = chain.block_id(Branch::Main, 25)?;
    assert!(chain.serves_no_proof(&snapshot, anchor, &[5]).await?);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn construction_and_reopen_refuse_a_different_proof_selection() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_admission").await?;
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::None;
    let other_schedule = sample_regtest_upgrade_activations();
    for (plan_proofs, config) in [
        (true, chain.writer_config(&env, false)),
        (false, chain.writer_config(&env, true)),
        (
            true,
            env.writer_config("proofs", SEGMENT_BLOCKS, Duration::from_secs(60))
                .with_light_client_proofs(&other_schedule),
        ),
    ] {
        let refused = PostgresCanonicalBuilder::begin_construction(
            config,
            chain.build_plan(retention, plan_proofs)?,
            CURSOR_AUTH_KEY,
        )
        .await;
        assert!(matches!(
            refused,
            Err(PostgresStoreError::InvalidRequest { .. })
        ));
    }
    // Each refusal came before the builder created the schema.
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM pg_namespace WHERE nspname = '{schema}'")
            .await?,
        0
    );

    let mut builder = chain.begin(&env, retention, true).await?;
    let without_input = chain.build_blocks(Branch::Main, 1..=3, retention, false)?;
    assert!(matches!(
        builder.bulk_load_blocks(without_input, Vec::new()).await,
        Err(PostgresStoreError::InvalidRequest { .. })
    ));
    let writer = chain.finish(builder, retention, true).await?;
    let fence = writer.event_fence();
    writer.release_lease().await?;

    // A refused open must not persist the larger window it requested either.
    let refused = PostgresCanonicalWriter::open_ready(
        chain.writer_config(&env, false),
        Network::ZcashRegtest,
        retention,
        CanonicalReorgPolicy::new(1_000)?,
        &chain.activations,
    )
    .await;
    assert!(
        matches!(refused, Err(PostgresStoreError::AdmissionRefused { .. })),
        "{:?}",
        refused.err()
    );
    let reopened = chain.reopen(&env, retention, true).await?;
    assert_eq!(reopened.event_fence(), fence);
    assert_eq!(
        reopened.reorg_policy(),
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?
    );
    assert!(reopened.light_client_proofs());
    reopened.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn schema_11_and_missing_proof_tables_are_refused_by_admission() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_schema11").await?;
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::None;
    chain
        .construct(&env, retention, false)
        .await?
        .release_lease()
        .await?;
    let reader_config = || env.reader_config(Network::ZcashRegtest, false);
    let (reader, _, _) = PostgresCanonicalReader::open(reader_config()).await?;
    let lease_term = "SELECT lease_term FROM {schema}.canonical_writer_fence";
    let term = env.count_query(lease_term).await?;

    execute_sql(&env, "DROP TABLE {schema}.light_client_proof").await??;
    assert_refused(
        PostgresCanonicalReader::open(reader_config()).await,
        "light_client_proof",
    );
    assert_refused(
        chain
            .open_writer(chain.writer_config(&env, false), retention)
            .await,
        "light_client_proof",
    );

    // Schema 11 is this layout without the proof column and table.
    execute_sql(
        &env,
        "ALTER TABLE {schema}.store_metadata DROP COLUMN light_client_proofs;
         UPDATE {schema}.store_metadata SET schema_version = 11",
    )
    .await??;
    assert_refused(
        PostgresCanonicalReader::open(reader_config()).await,
        "schema_version 11",
    );
    assert_refused(
        chain
            .open_writer(chain.writer_config(&env, false), retention)
            .await,
        "schema_version 11",
    );
    assert_refused(reader.refresh_snapshot().await, "schema_version 11");
    assert_refused(reader.refresh_snapshot().await, "schema_version 11");
    assert_eq!(env.count_query(lease_term).await?, term);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn proof_metadata_after_a_checkpoint_is_refused() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_checkpointed").await?;
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::None;
    chain
        .construct(&env, retention, true)
        .await?
        .release_lease()
        .await?;
    let checkpointed = "UPDATE {schema}.store_metadata
         SET history_predecessor_height = 3, history_first_height = 4";
    let refused = execute_sql(&env, checkpointed).await?;
    assert!(
        refused
            .as_ref()
            .is_err_and(|error| error.code() == Some(&SqlState::CHECK_VIOLATION)),
        "{refused:?}"
    );

    execute_sql(
        &env,
        &format!(
            "ALTER TABLE {{schema}}.store_metadata
             DROP CONSTRAINT light_client_proofs_need_complete_history; {checkpointed}"
        ),
    )
    .await??;
    assert_refused(
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashRegtest, false)).await,
        "checkpoint",
    );
    assert_refused(
        chain
            .open_writer(chain.writer_config(&env, true), retention)
            .await,
        "checkpoint",
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_writer_that_lost_its_lease_reads_no_successor_history() -> Result<()> {
    let env = PostgresTestEnv::setup("proofs_fence").await?;
    let chain = ProofChain::load()?;
    let retention = RawBlobRetention::None;
    chain
        .construct(&env, retention, true)
        .await?
        .release_lease()
        .await?;
    // A reopened writer holds no tree, so its next append restores peaks.
    let mut stale = chain.reopen(&env, retention, true).await?;
    execute_sql(
        &env,
        "UPDATE {schema}.canonical_writer_fence
         SET lease_expires_at = clock_timestamp() - interval '1 second'",
    )
    .await??;
    let successor_config = env
        .writer_config("successor", SEGMENT_BLOCKS, Duration::from_secs(60))
        .with_light_client_proofs(&chain.activations);
    let mut successor = chain.open_writer(successor_config, retention).await?;
    // The successor rewrites the peaks the stale writer would restore.
    let replacement = chain
        .build_blocks(Branch::Replacement, 23..=26, retention, true)?
        .into_iter()
        .map(|block| (block, Vec::new()))
        .collect();
    successor
        .commit_live_replacement(
            BlockHeight::new(23),
            replacement,
            &chain.activations,
            chain.created_at(Branch::Replacement, 26)?,
        )
        .await?;

    let refused = chain
        .append(
            &mut stale,
            (Branch::Main, BASELINE_TIP + 1),
            BASELINE_SETTLED,
            true,
        )
        .await;
    assert!(
        refused.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<PostgresStoreError>(),
            Some(PostgresStoreError::WriterFenceLost { .. })
        )),
        "{refused:?}"
    );
    assert_proof_rows_match_headers(&env, 26).await?;
    successor.release_lease().await?;
    env.cleanup().await
}
