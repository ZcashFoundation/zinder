//! The solved history-chain fixture as the node source and the trusted
//! wallet see it.

use std::{collections::BTreeMap, sync::Arc};

use eyre::{OptionExt as _, ensure};
use zinder_client::HistoryAnchor;
use zinder_core::{
    BlockFinalNoteCommitmentRoots, BlockHeight, BlockId, CommitmentTreeCheckpoint, Network,
    NetworkUpgradeActivations, UnixTimestampMillis,
};
use zinder_ingest::{
    CommitmentTreeSizes, RawBlobPolicy, position_canonical_block, prepare_canonical_block,
};
use zinder_source::SourceBlock;
use zinder_store::{
    CanonicalBuildBlock, RawBlobRetention,
    light_client_proofs::{ProofInput, extract_solution},
};
use zinder_testkit::{
    Nu8RegtestChain,
    history_chain::{HistoryChain, history_chain},
};

/// Tip of the constructed baseline, below the NU7 activation at 25.
pub(super) const BASELINE_TIP: BlockHeight = BlockHeight::new(24);
/// Settled tip of the baseline, below the fork.
pub(super) const BASELINE_SETTLED: BlockHeight = BlockHeight::new(20);
/// Reorg window of every store, deep enough for the fixture's replacement.
pub(super) const REORG_WINDOW_BLOCKS: u32 = 10;

/// One branch of the fixture.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Branch {
    /// Genesis through height 30.
    Main,
    /// The shared prefix through the fork, then the replacement through 31.
    Replacement,
}

/// Both fixture branches as decoded source blocks, with the commitment-tree
/// checkpoint a node reports after each block.
pub(super) struct HistoryBranches {
    activations: Arc<NetworkUpgradeActivations>,
    genesis_time_seconds: u32,
    fork_height: BlockHeight,
    main: BranchBlocks,
    replacement: BranchBlocks,
}

struct BranchBlocks {
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
}

impl BranchBlocks {
    fn new(
        blocks: BTreeMap<BlockHeight, SourceBlock>,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<Self> {
        let checkpoints = Nu8RegtestChain::tree_state_checkpoints_for(&blocks, activations)?;
        Ok(Self {
            blocks,
            checkpoints,
        })
    }
}

impl HistoryBranches {
    /// Decodes the bundled fixture.
    pub(super) fn load() -> eyre::Result<Self> {
        Self::from_fixture(history_chain()?)
    }

    pub(super) fn dense() -> eyre::Result<Self> {
        use std::io::Read as _;

        let mut fixture = history_chain()?;
        // Heights 4 through 30 replace the main branch after the shared prefix.
        fixture.fork_height = BlockHeight::new(3);
        fixture.replacement.clear();
        let bytes = include_bytes!("../../fixtures/history-proof/regtest-dense.dat.zst");
        #[allow(
            clippy::disallowed_methods,
            reason = "Integration test decodes a checked-in compressed history-proof fixture."
        )]
        let mut reader = zstd::stream::read::Decoder::new(&bytes[..])?;
        for block in &mut fixture.blocks[4..] {
            let mut size = [0; 4];
            reader.read_exact(&mut size)?;
            let len = usize::try_from(u32::from_le_bytes(size))?;
            ensure!(len <= zinder_core::MAX_RAW_TRANSACTION_BYTES);
            block.resize(len, 0);
            reader.read_exact(block)?;
        }
        ensure!(reader.read(&mut [0])? == 0);
        Self::from_fixture(fixture)
    }

    fn from_fixture(fixture: HistoryChain) -> eyre::Result<Self> {
        let activations = Arc::new(fixture.activations);
        let mut raw_blocks = fixture.blocks.into_iter().enumerate();
        let (_, genesis) = raw_blocks.next().ok_or_eyre("the fixture has no genesis")?;
        let genesis =
            SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, BlockHeight::new(0), genesis)?;
        ensure!(
            genesis.hash == Network::ZcashRegtest.genesis_hash(),
            "the fixture genesis is not the Regtest genesis block"
        );
        let main = raw_blocks
            .map(|(height, raw)| source_block(u32::try_from(height)?, raw))
            .collect::<eyre::Result<BTreeMap<_, _>>>()?;
        let first_replaced = fixture
            .fork_height
            .next()
            .ok_or_eyre("the fork height cannot advance")?;
        let replacement = main
            .range(..first_replaced)
            .map(|(height, block)| Ok((*height, block.clone())))
            .chain(
                fixture
                    .replacement
                    .into_iter()
                    .enumerate()
                    .map(|(offset, raw)| {
                        source_block(first_replaced.value() + u32::try_from(offset)?, raw)
                    }),
            )
            .collect::<eyre::Result<BTreeMap<_, _>>>()?;
        Ok(Self {
            main: BranchBlocks::new(main, &activations)?,
            replacement: BranchBlocks::new(replacement, &activations)?,
            genesis_time_seconds: genesis.block_time_seconds,
            fork_height: fixture.fork_height,
            activations,
        })
    }

    /// The schedule the wallet trusts independently of the server.
    pub(super) fn activations(&self) -> &Arc<NetworkUpgradeActivations> {
        &self.activations
    }

    pub(super) const fn genesis_time_seconds(&self) -> u32 {
        self.genesis_time_seconds
    }

    /// Last height both branches share.
    pub(super) const fn fork_height(&self) -> BlockHeight {
        self.fork_height
    }

    fn branch(&self, branch: Branch) -> &BranchBlocks {
        match branch {
            Branch::Main => &self.main,
            Branch::Replacement => &self.replacement,
        }
    }

    /// Blocks of `branch` from height 1 through `through`.
    pub(super) fn blocks_through(
        &self,
        branch: Branch,
        through: BlockHeight,
    ) -> impl Iterator<Item = &SourceBlock> {
        self.branch(branch)
            .blocks
            .range(..=through)
            .map(|(_, block)| block)
    }

    /// Checkpoints of `branch` from height 1 through `through`.
    pub(super) fn checkpoints_through(
        &self,
        branch: Branch,
        through: BlockHeight,
    ) -> impl Iterator<Item = &CommitmentTreeCheckpoint> {
        self.branch(branch)
            .checkpoints
            .range(..=through)
            .map(|(_, checkpoint)| checkpoint)
    }

    pub(super) fn checkpoint(
        &self,
        branch: Branch,
        height: BlockHeight,
    ) -> eyre::Result<&CommitmentTreeCheckpoint> {
        self.branch(branch)
            .checkpoints
            .get(&height)
            .ok_or_else(|| eyre::eyre!("{branch:?} has no block at height {}", height.value()))
    }

    pub(super) fn block(&self, branch: Branch, height: BlockHeight) -> eyre::Result<&SourceBlock> {
        self.branch(branch)
            .blocks
            .get(&height)
            .ok_or_else(|| eyre::eyre!("{branch:?} has no block at height {}", height.value()))
    }

    pub(super) fn block_id(&self, branch: Branch, height: BlockHeight) -> eyre::Result<BlockId> {
        Ok(BlockId::new(height, self.block(branch, height)?.hash))
    }

    /// Tip of `branch`.
    pub(super) fn tip(&self, branch: Branch) -> eyre::Result<BlockId> {
        let (height, block) = self
            .branch(branch)
            .blocks
            .last_key_value()
            .ok_or_eyre("a branch has blocks")?;
        Ok(BlockId::new(*height, block.hash))
    }

    /// Final note commitment roots after the block at `height`, derived from
    /// the fixture's own commitments rather than from any server answer.
    pub(super) fn roots(
        &self,
        branch: Branch,
        height: BlockHeight,
    ) -> eyre::Result<BlockFinalNoteCommitmentRoots> {
        let checkpoint = self.checkpoint(branch, height)?;
        Ok(checkpoint
            .frontiers
            .final_note_commitment_roots(checkpoint.block_id))
    }

    /// The fixture's consensus header bytes at `height`: everything before
    /// the transaction count.
    pub(super) fn consensus_header(
        &self,
        branch: Branch,
        height: BlockHeight,
    ) -> eyre::Result<&[u8]> {
        const REGTEST_HEADER_BYTES: usize = 177;
        self.block(branch, height)?
            .raw_block_bytes
            .get(..REGTEST_HEADER_BYTES)
            .ok_or_eyre("a fixture block is longer than its header")
    }

    /// Creation time of the epoch that publishes the block at `height`.
    pub(super) fn created_at(
        &self,
        branch: Branch,
        height: BlockHeight,
    ) -> eyre::Result<UnixTimestampMillis> {
        Ok(UnixTimestampMillis::new(
            u64::from(self.block(branch, height)?.block_time_seconds) * 1_000,
        ))
    }

    /// A wallet anchor at `height` of `branch`, trusted from the fixture.
    pub(super) fn anchor(
        &self,
        branch: Branch,
        height: BlockHeight,
    ) -> eyre::Result<HistoryAnchor> {
        Ok(HistoryAnchor::with_activations(
            self.block_id(branch, height)?,
            self.activations.as_ref().clone(),
        ))
    }

    /// Builds the block at `height` as the canonical writer stores it in a
    /// light-client proof store, through the ingest artifact builder.
    ///
    /// The `PostgreSQL` writer has no public node-driven ingest, so its
    /// stores load these. The writer still checks each header's history
    /// commitment against the tree it extends, so roots that disagree with
    /// the chain fail the write.
    pub(super) fn build_block(
        &self,
        branch: Branch,
        height: BlockHeight,
        policy: RawBlobPolicy,
        proofs: bool,
    ) -> eyre::Result<CanonicalBuildBlock> {
        let source = self.block(branch, height)?;
        let checkpoint = self.checkpoint(branch, height)?;
        // Genesis holds no note commitments.
        let parent = BlockHeight::new(height.value().saturating_sub(1));
        let mut tree_sizes = if parent.value() == 0 {
            CommitmentTreeSizes::default()
        } else {
            CommitmentTreeSizes::from_tip_metadata(self.checkpoint(branch, parent)?.tip_metadata())
        };
        let prepared = prepare_canonical_block(source, &self.activations, policy)?;
        let positioned = position_canonical_block(prepared, &mut tree_sizes)?;
        ensure!(
            positioned.tip_metadata == checkpoint.tip_metadata(),
            "the artifact builder positioned height {} away from the node checkpoint",
            height.value()
        );
        let proof_input = if proofs {
            Some(Box::new(ProofInput {
                roots: self.roots(branch, height)?,
                solution: (policy.to_retention() == RawBlobRetention::None)
                    .then(|| extract_solution(&source.raw_block_bytes))
                    .transpose()?,
            }))
        } else {
            None
        };
        Ok(CanonicalBuildBlock {
            proof_input,
            facts: positioned.facts,
            replay_envelope: positioned.replay_envelope,
            compact_block: positioned.compact_block,
            tip_metadata: positioned.tip_metadata,
            tree_state_checkpoint: Some(checkpoint.clone()),
            transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
            block_blob: positioned.retained_raw_blobs.block_blob,
        })
    }
}

fn source_block(height: u32, raw: Vec<u8>) -> eyre::Result<(BlockHeight, SourceBlock)> {
    let height = BlockHeight::new(height);
    Ok((
        height,
        SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, height, raw)?,
    ))
}
