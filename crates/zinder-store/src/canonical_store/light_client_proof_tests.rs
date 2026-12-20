//! Light-client proof rows across construction, live commits, and reads.
//!
//! The test chain is proof-valid: every header commits to the ZIP 221 tree of
//! its parent, and every block hash is the double SHA-256 of its serialized
//! header. Equihash solutions are placeholders, so these tests check storage
//! and assembly, not proof-of-work.

use std::{collections::BTreeMap, path::Path};

use rust_rocksdb::{DB, Options};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    CanonicalTransactionFacts, SerializedBytesDigest, encode_canonical_block_replay,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockId, ChainTipMetadata, CommitmentTreeCheckpoint, CompactBlock, CompactChainMetadata,
    ConsensusBranchId, FinalNoteCommitmentRoot, LockTime, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, PrivacyShape, TransactionBlobArtifact, TransactionComponentCounts,
    TransactionId, TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
    TransactionVersion, UnixTimestampMillis,
    history::{HistoryProof, HistoryTree, HistoryVersion},
    wire::{decode_internal_block_hash, encode_internal_block_hash},
};

use super::{
    CANONICAL_STORE_IDENTITY, CANONICAL_STORE_SCHEMA_VERSION, CanonicalBaselinePublication,
    CanonicalBuildBlock, CanonicalLiveAppend, CanonicalLiveReplacement, CanonicalReorgPolicy,
    CanonicalReplacementBlock, CanonicalStoreBuildPlan, CanonicalStoreError,
    RocksDbCanonicalBuilder, RocksDbCanonicalSecondary, RocksDbCanonicalStore,
    block_load::encode_block_position,
    publication::column_family,
    rocksdb::{BLOCK_HEADER_COLUMN_FAMILY, LIGHT_CLIENT_PROOF_COLUMN_FAMILY, STORE_CONTROL_KEY},
};
use crate::{
    CanonicalStoreRequirements, RawBlobRetention, RocksDbResourceBudget,
    light_client_proofs::{HistoryProofPlan, ProofInput, consensus_header, encode_proof_row},
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const HEARTWOOD: u32 = 3;
const CANOPY: u32 = 6;
const REORG_WINDOW: u32 = 8;
const BITS: u32 = 0x200f_0f0f;
const SOLUTION_LEN: u16 = 1_344;
const MAIN: u8 = 0;
const FORK: u8 = 1;

/// Real branch IDs, because history hashes are personalized by them.
fn proof_activations()
-> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
    let upgrade = |name: &str, branch_id: u32, height: u32| NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(branch_id),
        activation_height: BlockHeight::new(height),
        name: name.to_owned(),
    };
    NetworkUpgradeActivations::new(
        Network::ZcashTestnet,
        vec![
            upgrade("Overwinter", 0x5ba8_1b19, 1),
            upgrade("Sapling", 0x76b8_09bb, 1),
            upgrade("Blossom", 0x2bb4_0e60, 1),
            upgrade("Heartwood", 0xf5b9_230b, HEARTWOOD),
            upgrade("Canopy", 0xe9ff_75a6, CANOPY),
        ],
    )
}

fn genesis() -> BlockId {
    BlockId::new(BlockHeight::new(0), Network::ZcashTestnet.genesis_hash())
}

fn block_id(block: &CanonicalBuildBlock) -> BlockId {
    BlockId::new(
        block.facts.block_header.height,
        block.facts.block_header.block_hash,
    )
}

/// Blocks of one retention whose headers commit to their parent's history.
struct ProofChain {
    activations: NetworkUpgradeActivations,
    retention: RawBlobRetention,
    /// Whether blocks carry the proof inputs a proof-retaining store requires.
    proofs: bool,
}

impl ProofChain {
    fn new(retention: RawBlobRetention, proofs: bool) -> TestResult<Self> {
        Ok(Self {
            activations: proof_activations()?,
            retention,
            proofs,
        })
    }

    /// Builds the blocks after `parent` through `through`, advancing `tree`,
    /// the model history tree through `parent`.
    fn extend(
        &self,
        parent: BlockId,
        through: u32,
        tree: &mut HistoryTree,
        tag: u8,
    ) -> TestResult<Vec<CanonicalBuildBlock>> {
        let mut parent = parent;
        let mut blocks = Vec::new();
        for height in parent.height.value() + 1..=through {
            let commitment = tree.root().unwrap_or([0; 32]);
            let block = self.block(BlockHeight::new(height), parent.hash, commitment, tag)?;
            let header = &block.facts.block_header;
            tree.append(
                &self.activations,
                header,
                final_roots(header),
                block.facts.transactions.iter().map(|tx| &tx.public_facts),
            )?;
            parent = block_id(&block);
            blocks.push(block);
        }
        Ok(blocks)
    }

    fn chain(&self, through: u32, tag: u8) -> TestResult<Vec<CanonicalBuildBlock>> {
        self.extend(genesis(), through, &mut HistoryTree::default(), tag)
    }

    /// One block with a single version 4 coinbase transaction.
    fn block(
        &self,
        height: BlockHeight,
        parent: BlockHash,
        commitment: [u8; 32],
        tag: u8,
    ) -> TestResult<CanonicalBuildBlock> {
        let height_bytes = height.value().to_le_bytes();
        let mut raw_transaction = vec![tag];
        raw_transaction.extend_from_slice(&height_bytes);
        let mut transaction_id = [0; 32];
        transaction_id[0] = tag;
        transaction_id[1..5].copy_from_slice(&height_bytes);
        let transaction_id = TransactionId::from_bytes(transaction_id);
        let time = 1_700_000_000 + height.value();
        let mut nonce = [0; 32];
        nonce[..4].copy_from_slice(&height_bytes);
        nonce[31] = tag;
        let solution = vec![tag.wrapping_add(0x5a); usize::from(SOLUTION_LEN)];
        // The hash and size depend on the serialized header, so they are set after it.
        let mut header = BlockHeaderArtifact::new(
            height,
            BlockHash::from_bytes([0; 32]),
            parent,
            [height_bytes[0]; 32],
            commitment,
            i64::from(time),
            BITS,
            nonce,
            4,
            0,
        );
        let header_bytes = serialize_header(&header, &solution)?;
        let block_hash = decode_internal_block_hash(&hash_of(&header_bytes))?;
        let raw_block = [header_bytes.as_slice(), raw_transaction.as_slice()].concat();
        header.block_hash = block_hash;
        header.block_size_bytes = u64::try_from(raw_block.len())?;
        let facts = CanonicalBlockFacts {
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&raw_block),
            transactions: vec![coinbase(transaction_id, &raw_transaction)?],
            block_header: header,
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        let full_blocks = self.retention.full_blocks();
        let proof_input = if self.proofs {
            Some(Box::new(ProofInput {
                roots: final_roots(&facts.block_header),
                solution: (!full_blocks).then_some(solution),
            }))
        } else {
            None
        };
        let location = TransactionLocation {
            serialized_bytes_sha256: Some(
                SerializedBytesDigest::from_serialized_bytes(&raw_transaction).as_bytes(),
            ),
            ..TransactionLocation::new(transaction_id, height, block_hash, 0)
        };
        Ok(CanonicalBuildBlock {
            proof_input,
            compact_block: CompactBlock::empty(
                BlockId::new(height, block_hash),
                parent,
                time,
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            ),
            replay_envelope,
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            tree_state_checkpoint: None,
            transaction_blobs: if full_blocks {
                vec![TransactionBlobArtifact::new(location, raw_transaction)]
            } else {
                Vec::new()
            },
            block_blob: full_blocks
                .then(|| BlockBlobArtifact::new(height, block_hash, parent, raw_block)),
            facts,
        })
    }

    fn checkpoint(&self, block: &CanonicalBuildBlock) -> TestResult<CommitmentTreeCheckpoint> {
        let header = &block.facts.block_header;
        Ok(CommitmentTreeCheckpoint::new(
            BlockId::new(header.height, header.block_hash),
            u32::try_from(header.block_time)?,
            super::test_checkpoint_frontiers(&self.activations, header.height)?,
        ))
    }

    fn live(&self, mut block: CanonicalBuildBlock) -> TestResult<CanonicalBuildBlock> {
        block.tree_state_checkpoint = Some(self.checkpoint(&block)?);
        Ok(block)
    }

    /// Builds and publishes a complete store whose settled tip is `settled`.
    fn publish(
        &self,
        path: &Path,
        mut blocks: Vec<CanonicalBuildBlock>,
        settled: u32,
    ) -> TestResult<RocksDbCanonicalStore> {
        let settled = blocks
            .get(usize::try_from(settled)? - 1)
            .map(block_id)
            .ok_or("settled height is outside the chain")?;
        for block in &mut blocks {
            if block
                .facts
                .block_header
                .height
                .value()
                .is_multiple_of(super::TREE_STATE_CHECKPOINT_STRIDE)
            {
                block.tree_state_checkpoint = Some(self.checkpoint(block)?);
            }
        }
        let tip = blocks.last_mut().ok_or("the chain is empty")?;
        let tip_checkpoint = self.checkpoint(tip)?;
        let tip_id = block_id(tip);
        tip.tree_state_checkpoint = Some(tip_checkpoint.clone());
        let mut builder = self.builder(path, tip_id)?;
        builder.bulk_load_blocks(
            &self.activations,
            blocks.into_iter().map(Ok::<_, std::io::Error>),
        )?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&tip_checkpoint)?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            settled,
            UnixTimestampMillis::new(1_750_000_000_001),
        ))?;
        Ok(validated.publish_baseline(publication)?)
    }

    fn builder(&self, path: &Path, tip: BlockId) -> TestResult<RocksDbCanonicalBuilder> {
        let plan = CanonicalStoreBuildPlan::complete(
            &self.activations,
            0,
            tip,
            self.retention,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
        )?
        .with_light_client_proofs(self.proofs)?;
        Ok(RocksDbCanonicalBuilder::create_fresh(
            path,
            plan,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }

    fn append(
        &self,
        store: RocksDbCanonicalStore,
        block: CanonicalBuildBlock,
    ) -> TestResult<RocksDbCanonicalStore> {
        let append = CanonicalLiveAppend::new(
            store.event_fence(),
            self.live(block)?,
            Vec::new(),
            store.append_anchor()?.settled_tip(),
            UnixTimestampMillis::now(),
        );
        Ok(store.commit_live_append(append, &self.activations)?.0)
    }

    fn replace(
        &self,
        store: RocksDbCanonicalStore,
        blocks: Vec<CanonicalBuildBlock>,
    ) -> TestResult<RocksDbCanonicalStore> {
        let blocks = blocks
            .into_iter()
            .map(|block| {
                Ok(CanonicalReplacementBlock::new(
                    self.live(block)?,
                    Vec::new(),
                ))
            })
            .collect::<TestResult<Vec<_>>>()?;
        let replacement =
            CanonicalLiveReplacement::new(store.event_fence(), blocks, UnixTimestampMillis::now());
        Ok(store
            .commit_live_replacement(replacement, &self.activations)?
            .0)
    }

    fn open_writer(
        &self,
        path: &Path,
        reorg_window: u32,
        proofs: bool,
    ) -> TestResult<RocksDbCanonicalStore> {
        Ok(RocksDbCanonicalStore::open_ready_for_writer(
            path,
            &self.activations,
            self.retention,
            CanonicalReorgPolicy::new(reorg_window)?,
            RocksDbResourceBudget::for_local_tests(),
            proofs,
        )?)
    }

    /// Assembles `plan` from rows encoded directly from the blocks.
    fn expected_proof(
        &self,
        blocks: &[CanonicalBuildBlock],
        plan: &HistoryProofPlan,
    ) -> TestResult<HistoryProof> {
        let mut tree = HistoryTree::default();
        let mut rows = BTreeMap::new();
        let mut headers = BTreeMap::new();
        for block in blocks {
            let height = block.facts.block_header.height;
            let row = encode_proof_row(&mut tree, &self.activations, block, self.retention)?;
            if plan.committing_heights().contains(&height) {
                let raw_block = block
                    .block_blob
                    .as_ref()
                    .map(|blob| blob.raw_block_bytes.as_slice());
                headers.insert(
                    height,
                    consensus_header(&block.facts.block_header, &row, raw_block)?,
                );
            }
            if plan.heights().contains(&height) {
                rows.insert(height, row);
            }
        }
        let proof = plan.assemble(&rows, &headers)?;
        let omitted = SOLUTION_LEN;
        // Complete lean rows and full-block rows cannot stand in for prefixes.
        assert!(
            plan.assemble_from_prefixes(&rows, &headers, omitted)
                .is_err()
        );
        if !self.retention.full_blocks() {
            for (&height, row) in &mut rows {
                if !plan.committing_heights().contains(&height) {
                    row.truncate(row.len() - usize::from(SOLUTION_LEN));
                }
            }
            assert_eq!(
                proof,
                plan.assemble_from_prefixes(&rows, &headers, omitted)?
            );
            assert!(plan.assemble(&rows, &headers).is_err());
            assert!(plan.assemble_from_prefixes(&rows, &headers, 36).is_err());
            let closing = plan
                .committing_heights()
                .first()
                .ok_or("no committing height")?;
            let row = rows.get_mut(closing).ok_or("missing committing row")?;
            row.truncate(row.len() - usize::from(omitted));
            assert!(
                plan.assemble_from_prefixes(&rows, &headers, omitted)
                    .is_err()
            );
        }
        Ok(proof)
    }
}

pub(super) fn published_proof_store(
    path: &Path,
    tip: u32,
    settled: u32,
) -> TestResult<RocksDbCanonicalStore> {
    let chain = ProofChain::new(RawBlobRetention::None, true)?;
    chain.publish(path, chain.chain(tip, MAIN)?, settled)
}

fn final_roots(header: &BlockHeaderArtifact) -> BlockFinalNoteCommitmentRoots {
    BlockFinalNoteCommitmentRoots::new(
        header.height,
        header.block_hash,
        Some(FinalNoteCommitmentRoot::from_bytes(
            header.block_hash.as_bytes(),
        )),
        None,
        None,
    )
}

fn coinbase(
    transaction_id: TransactionId,
    raw_transaction: &[u8],
) -> Result<CanonicalTransactionFacts, std::num::TryFromIntError> {
    Ok(CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V4,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: u32::try_from(raw_transaction.len())?,
            counts: TransactionComponentCounts::EMPTY,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: PrivacyShape::Unclassified,
            is_coinbase: true,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(raw_transaction),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
        transparent_inputs: Vec::new(),
        transparent_outputs: Vec::new(),
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    })
}

/// Raw proof rows at heights `0..=through`, read directly from the family.
fn proof_rows(store: &RocksDbCanonicalStore, through: u32) -> TestResult<Vec<Option<Vec<u8>>>> {
    let db = &store.bounded_open.db;
    let family = column_family(db, LIGHT_CLIENT_PROOF_COLUMN_FAMILY)?;
    (0..=through)
        .map(|height| Ok(db.get_cf(&family, encode_block_position(BlockHeight::new(height)))?))
        .collect()
}

/// Serializes a consensus header with a placeholder solution.
fn serialize_header(header: &BlockHeaderArtifact, solution: &[u8]) -> TestResult<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.extend(header.version.to_le_bytes());
    bytes.extend(encode_internal_block_hash(header.parent_hash));
    bytes.extend(header.merkle_root_hash);
    bytes.extend(header.commitment_bytes);
    bytes.extend(u32::try_from(header.block_time)?.to_le_bytes());
    bytes.extend(header.bits.to_le_bytes());
    bytes.extend(header.nonce);
    match solution.len() {
        36 => bytes.push(36),
        1_344 => bytes.extend([253, 64, 5]),
        _ => return Err("unsupported solution length".into()),
    }
    bytes.extend(solution);
    Ok(bytes)
}

fn hash_of(header: &[u8]) -> [u8; 32] {
    Sha256::digest(Sha256::digest(header)).into()
}

fn anchor(store: &RocksDbCanonicalStore) -> BlockId {
    store.event_fence().visible_tip()
}

#[test]
fn shared_rows_follow_each_upgrade_and_preserve_sorted_reads() -> TestResult {
    let activations = proof_activations()?;
    let anchor = BlockId::new(BlockHeight::new(CANOPY + 8_191), genesis().hash);
    let requested = [HEARTWOOD, CANOPY, CANOPY + 2_047, CANOPY + 2_048].map(BlockHeight::new);
    let plan = HistoryProofPlan::new(&activations, anchor, &requested)?;
    assert_eq!(
        plan.committing_heights(),
        &[BlockHeight::new(CANOPY), anchor.height]
    );
    for level in [1, 2, 11, 12, 31] {
        let (shared, other) = plan.partition_rows(level);
        assert!(shared.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(other.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(other.contains(&anchor.height));
        for &height in plan.heights() {
            let start = if height.value() < CANOPY {
                HEARTWOOD
            } else {
                CANOPY
            };
            let aligned = (height.value() - start + 1).is_multiple_of(1 << level);
            assert_eq!(shared.contains(&height), aligned && height != anchor.height);
        }
        if level == 11 {
            assert!(shared.contains(&requested[2]));
        }
        let mut joined = shared;
        joined.extend(other);
        joined.sort_unstable();
        assert_eq!(joined, plan.heights());
    }
    Ok(())
}

#[test]
fn proof_retention_stores_one_row_per_height_and_serves_consensus_headers() -> TestResult {
    for retention in [RawBlobRetention::None, RawBlobRetention::All] {
        let temporary = TempDir::new()?;
        let chain = ProofChain::new(retention, true)?;
        let store = chain.publish(
            &temporary.path().join("canonical"),
            chain.chain(9, MAIN)?,
            7,
        )?;
        assert!(store.light_client_proofs());

        let rows = proof_rows(&store, 10)?;
        assert_eq!(rows[0], None, "{retention:?}");
        assert!(rows[1..=9].iter().all(Option::is_some), "{retention:?}");
        assert_eq!(rows[10], None, "{retention:?}");
        for (height, block) in (1..=9).zip(chain.chain(9, MAIN)?) {
            let (artifact, header) = store
                .consensus_header_at(BlockHeight::new(height))?
                .ok_or("retained height has no consensus header")?;
            assert_eq!(artifact, block.facts.block_header);
            assert_eq!(
                hash_of(&header),
                encode_internal_block_hash(block.facts.block_header.block_hash),
                "{retention:?} height {height}"
            );
            assert_eq!(header.len(), 140 + 3 + usize::from(SOLUTION_LEN));
        }
        assert_eq!(store.consensus_header_at(BlockHeight::new(0))?, None);
        assert_eq!(store.consensus_header_at(BlockHeight::new(10))?, None);
    }
    Ok(())
}

#[test]
fn stores_without_proof_retention_keep_no_rows_and_serve_no_proofs() -> TestResult {
    for retention in [RawBlobRetention::None, RawBlobRetention::All] {
        let temporary = TempDir::new()?;
        let chain = ProofChain::new(retention, false)?;
        let store = chain.publish(
            &temporary.path().join("canonical"),
            chain.chain(9, MAIN)?,
            7,
        )?;
        assert!(!store.light_client_proofs());
        assert!(proof_rows(&store, 9)?.iter().all(Option::is_none));
        assert_eq!(store.consensus_header_at(BlockHeight::new(5))?, None);
        let plan =
            HistoryProofPlan::new(&chain.activations, anchor(&store), &[BlockHeight::new(4)])?;
        assert_eq!(store.history_proof(&plan)?, None);
    }
    Ok(())
}

#[test]
fn public_network_proof_rows_refuse_a_short_solution_even_with_a_matching_hash() -> TestResult {
    let chain = ProofChain::new(RawBlobRetention::None, true)?;
    let mut block = chain.chain(1, MAIN)?.pop().ok_or("missing first block")?;
    let header = &mut block.facts.block_header;
    let short = vec![9; 36];
    let bytes = serialize_header(header, &short)?;
    header.block_hash = decode_internal_block_hash(&hash_of(&bytes))?;
    block
        .proof_input
        .as_mut()
        .ok_or("missing proof input")?
        .solution = Some(short);
    let mut tree = HistoryTree::default();
    assert!(matches!(
        encode_proof_row(&mut tree, &chain.activations, &block, chain.retention),
        Err(zinder_core::history::HistoryError::InvalidHeader)
    ));
    Ok(())
}

#[test]
fn construction_refuses_proof_inputs_that_do_not_match_the_build_plan() -> TestResult {
    for (plan_proofs, block_proofs) in [(false, true), (true, false)] {
        let temporary = TempDir::new()?;
        let plan_chain = ProofChain::new(RawBlobRetention::None, plan_proofs)?;
        let block_chain = ProofChain::new(RawBlobRetention::None, block_proofs)?;
        let blocks = block_chain.chain(4, MAIN)?;
        let tip = blocks.last().map(block_id).ok_or("the chain is empty")?;
        let mut builder = plan_chain.builder(&temporary.path().join("canonical"), tip)?;
        let refusal = builder
            .bulk_load_blocks(
                &plan_chain.activations,
                blocks.into_iter().map(Ok::<_, std::io::Error>),
            )
            .err()
            .ok_or("a mismatched proof input was admitted")?;
        assert!(
            refusal
                .to_string()
                .contains("light-client proof input presence does not match"),
            "{refusal}"
        );
    }
    Ok(())
}

#[test]
fn history_proof_returns_the_rows_the_writer_encoded_across_an_upgrade() -> TestResult {
    for retention in [RawBlobRetention::None, RawBlobRetention::All] {
        let temporary = TempDir::new()?;
        let chain = ProofChain::new(retention, true)?;
        let store = chain.publish(
            &temporary.path().join("canonical"),
            chain.chain(9, MAIN)?,
            7,
        )?;
        let heights = [4, 5, 7].map(BlockHeight::new);
        let plan = HistoryProofPlan::new(&chain.activations, anchor(&store), &heights)?;

        let proof = store
            .history_proof(&plan)?
            .ok_or("the visible tip anchors no proof")?;
        assert_eq!(proof, chain.expected_proof(&chain.chain(9, MAIN)?, &plan)?);
        let committing = proof
            .epochs
            .iter()
            .map(|epoch| (epoch.epoch.start.value(), epoch.committing_height.value()))
            .collect::<Vec<_>>();
        assert_eq!(committing, [(HEARTWOOD, CANOPY), (CANOPY, 9)]);
        assert!(
            proof
                .epochs
                .iter()
                .all(|epoch| epoch.epoch.version == HistoryVersion::V1)
        );
        assert_eq!(
            hash_of(&proof.epochs[1].header),
            encode_internal_block_hash(anchor(&store).hash)
        );
    }
    Ok(())
}

#[test]
fn missing_retained_header_is_corrupt_for_header_and_proof_reads() -> TestResult {
    let temporary = TempDir::new()?;
    let store = published_proof_store(&temporary.path().join("canonical"), 9, 7)?;
    let height = BlockHeight::new(7);
    let (header, _) = store
        .consensus_header_at(height)?
        .ok_or("missing retained header")?;
    let plan = HistoryProofPlan::new(
        &proof_activations()?,
        BlockId::new(height, header.block_hash),
        &[BlockHeight::new(4)],
    )?;
    let db = &store.bounded_open.db;
    db.delete_cf(
        &column_family(db, BLOCK_HEADER_COLUMN_FAMILY)?,
        encode_block_position(height),
    )?;
    assert!(matches!(
        store.consensus_header_at(height),
        Err(CanonicalStoreError::ArtifactCorrupt { .. })
    ));
    assert!(matches!(
        store.history_proof(&plan),
        Err(CanonicalStoreError::ArtifactCorrupt { .. })
    ));
    Ok(())
}

#[test]
fn history_proof_is_absent_for_an_anchor_outside_the_visible_chain() -> TestResult {
    let temporary = TempDir::new()?;
    let chain = ProofChain::new(RawBlobRetention::None, true)?;
    let store = chain.publish(
        &temporary.path().join("canonical"),
        chain.chain(9, MAIN)?,
        7,
    )?;
    let heights = [BlockHeight::new(4)];
    let tip = anchor(&store);

    let unknown_hash = BlockId::new(tip.height, BlockHash::from_bytes([0xee; 32]));
    let plan = HistoryProofPlan::new(&chain.activations, unknown_hash, &heights)?;
    assert_eq!(store.history_proof(&plan)?, None);
    let above_tip = BlockId::new(BlockHeight::new(10), tip.hash);
    let plan = HistoryProofPlan::new(&chain.activations, above_tip, &heights)?;
    assert_eq!(store.history_proof(&plan)?, None);
    Ok(())
}

#[test]
fn live_appends_and_a_replacement_store_the_rows_of_a_single_pass_build() -> TestResult {
    for retention in [RawBlobRetention::None, RawBlobRetention::All] {
        let temporary = TempDir::new()?;
        let chain = ProofChain::new(retention, true)?;
        let single_pass = chain.publish(
            &temporary.path().join("single-pass"),
            chain.chain(11, MAIN)?,
            9,
        )?;

        // The first append and the replacement read peaks; later appends
        // continue the tree their verified predecessor kept.
        let live_path = temporary.path().join("live");
        let mut tree = HistoryTree::default();
        let prefix = chain.extend(genesis(), 6, &mut tree, MAIN)?;
        let parent = prefix.last().map(block_id).ok_or("the chain is empty")?;
        let mut live = chain.publish(&live_path, prefix, 4)?;
        for block in chain.extend(parent, 8, &mut tree.clone(), FORK)? {
            live = chain.append(live, block)?;
        }
        assert!(proof_rows(&live, 8)?[1..=8].iter().all(Option::is_some));
        let mut suffix = chain.extend(parent, 11, &mut tree, MAIN)?;
        let after_reopen = suffix.pop().ok_or("the suffix is empty")?;
        let after_replacement = suffix.pop().ok_or("the suffix is empty")?;
        live = chain.replace(live, suffix)?;
        live = chain.append(live, after_replacement)?;

        // A reopened writer has no kept tree and reads the peaks again.
        drop(live);
        let mut live = chain.open_writer(&live_path, REORG_WINDOW, true)?;
        assert!(live.light_client_history.is_none());
        live = chain.append(live, after_reopen)?;

        assert_eq!(anchor(&live), anchor(&single_pass));
        assert_eq!(proof_rows(&live, 12)?, proof_rows(&single_pass, 12)?);
        let heights = [3, 6, 7, 8, 9, 10].map(BlockHeight::new);
        let plan = HistoryProofPlan::new(&chain.activations, anchor(&live), &heights)?;
        let proof = live.history_proof(&plan)?;
        assert!(proof.is_some());
        assert_eq!(proof, single_pass.history_proof(&plan)?);
    }
    Ok(())
}

#[test]
fn live_append_reads_peaks_when_the_kept_tree_ends_at_another_block() -> TestResult {
    let temporary = TempDir::new()?;
    let chain = ProofChain::new(RawBlobRetention::None, true)?;
    let reference = chain.publish(
        &temporary.path().join("reference"),
        chain.chain(7, MAIN)?,
        5,
    )?;
    let mut blocks = chain.chain(7, MAIN)?;
    let appended = blocks.pop().ok_or("the chain is empty")?;
    let mut store = chain.publish(&temporary.path().join("canonical"), blocks, 5)?;
    let tip = anchor(&store);

    // A tree kept for another block at the tip height is never trusted.
    let stale = BlockId::new(tip.height, BlockHash::from_bytes([0xee; 32]));
    store.light_client_history = Some((stale, HistoryTree::default()));
    let store = chain.append(store, appended)?;

    assert_eq!(proof_rows(&store, 8)?, proof_rows(&reference, 8)?);
    let kept = store
        .light_client_history
        .as_ref()
        .map(|(through, _)| *through);
    assert_eq!(kept, Some(anchor(&store)));
    Ok(())
}

#[test]
fn live_append_refuses_a_header_that_does_not_commit_to_the_stored_history() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let chain = ProofChain::new(RawBlobRetention::None, true)?;
    let store = chain.publish(&path, chain.chain(6, MAIN)?, 4)?;
    let tip = anchor(&store);
    let wrong = chain.block(BlockHeight::new(7), tip.hash, [0xee; 32], MAIN)?;

    let refusal = chain
        .append(store, wrong)
        .err()
        .ok_or("a header with the wrong history commitment was appended")?;
    assert!(
        refusal
            .to_string()
            .contains("block 7 light-client proof row is invalid"),
        "{refusal}"
    );
    let reopened = chain.open_writer(&path, REORG_WINDOW, true)?;
    assert_eq!(anchor(&reopened), tip);
    assert_eq!(proof_rows(&reopened, 7)?[7], None);
    Ok(())
}

#[test]
fn probe_never_takes_the_writer_lock_and_export_checks_proof_retention_first() -> TestResult {
    let temporary = TempDir::new()?;
    let policy = CanonicalReorgPolicy::new(REORG_WINDOW)?;
    let budget = RocksDbResourceBudget::for_local_tests();
    for proofs in [true, false] {
        let chain = ProofChain::new(RawBlobRetention::None, proofs)?;
        let path = temporary.path().join(proofs.to_string());
        let primary = chain.publish(&path, chain.chain(6, MAIN)?, 4)?;
        let probe = |required| {
            RocksDbCanonicalStore::probe_ready_tip(
                &path,
                &chain.activations,
                chain.retention,
                policy,
                budget,
                required,
            )
        };
        assert_eq!(probe(proofs)?, anchor(&primary));
        let export = RocksDbCanonicalStore::open_ready_with_light_client_proofs(
            &path,
            &chain.activations,
            chain.retention,
            policy,
            budget,
            !proofs,
        );
        for error in [probe(!proofs).err(), export.err()] {
            let error = error.ok_or("a store with different proof retention was admitted")?;
            assert!(
                error
                    .to_string()
                    .contains("persisted light-client proof retention"),
                "{error}"
            );
        }
    }
    Ok(())
}

#[test]
fn writer_open_refuses_a_different_proof_retention_before_changing_the_store() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let chain = ProofChain::new(RawBlobRetention::None, true)?;
    drop(chain.publish(&path, chain.chain(6, MAIN)?, 4)?);

    let refusal = chain
        .open_writer(&path, REORG_WINDOW + 4, false)
        .err()
        .ok_or("a writer without proof retention opened a proof store")?;
    assert!(
        matches!(
            refusal.downcast_ref::<CanonicalStoreError>(),
            Some(CanonicalStoreError::AdmissionRefused { reason, .. })
                if reason.contains("persisted light-client proof retention true does not equal requested retention false")
        ),
        "{refusal}"
    );
    let reopened = chain.open_writer(&path, REORG_WINDOW, true)?;
    assert!(reopened.light_client_proofs());
    assert_eq!(
        reopened.reorg_policy(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?
    );
    Ok(())
}

#[test]
fn live_commits_refuse_proof_inputs_that_do_not_match_the_store() -> TestResult {
    for store_proofs in [false, true] {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("canonical");
        let store_chain = ProofChain::new(RawBlobRetention::None, store_proofs)?;
        let block_chain = ProofChain::new(RawBlobRetention::None, !store_proofs)?;
        let mut tree = HistoryTree::default();
        let mut blocks = store_chain.extend(genesis(), 4, &mut tree, MAIN)?;
        let settled = blocks.last().map(block_id).ok_or("the chain is empty")?;
        let mut settled_tree = tree.clone();
        blocks.extend(store_chain.extend(settled, 6, &mut tree, MAIN)?);
        let store = store_chain.publish(&path, blocks, 4)?;
        let fence = store.event_fence();

        let appended = block_chain
            .extend(anchor(&store), 7, &mut tree, MAIN)?
            .pop()
            .ok_or("no block to append")?;
        let refusal = store_chain
            .append(store, appended)
            .err()
            .ok_or("an append with mismatched proof input was admitted")?;
        assert!(
            refusal
                .to_string()
                .contains("block 7 light-client proof input presence does not match"),
            "{store_proofs}: {refusal}"
        );

        let store = store_chain.open_writer(&path, REORG_WINDOW, store_proofs)?;
        assert_eq!(store.event_fence(), fence);
        let replacement = block_chain.extend(settled, 6, &mut settled_tree, FORK)?;
        let refusal = store_chain
            .replace(store, replacement)
            .err()
            .ok_or("a replacement with mismatched proof input was admitted")?;
        assert!(
            refusal
                .to_string()
                .contains("block 5 light-client proof input presence does not match"),
            "{store_proofs}: {refusal}"
        );
        let store = store_chain.open_writer(&path, REORG_WINDOW, store_proofs)?;
        assert_eq!(store.event_fence(), fence);
        assert_eq!(store.light_client_proofs(), store_proofs);
    }
    Ok(())
}

/// Gives a published store the shape of another schema: no proof family and
/// `version` in its control header. Returns the rewritten control record.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn without_proof_family(path: &Path, version: u16) -> TestResult<Vec<u8>> {
    let options = Options::default();
    let db = DB::open_cf(&options, path, DB::list_cf(&options, path)?)?;
    db.drop_cf(LIGHT_CLIENT_PROOF_COLUMN_FAMILY)?;
    let mut control = db.get(STORE_CONTROL_KEY)?.ok_or("control is absent")?;
    let version_start = CANONICAL_STORE_IDENTITY.len();
    control[version_start..version_start + 2].copy_from_slice(&version.to_le_bytes());
    db.put(STORE_CONTROL_KEY, &control)?;
    db.flush_wal(true)?;
    Ok(control)
}

#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn read_control(path: &Path) -> TestResult<Option<Vec<u8>>> {
    let options = Options::default();
    let db = DB::open_cf_for_read_only(&options, path, DB::list_cf(&options, path)?, false)?;
    Ok(db.get(STORE_CONTROL_KEY)?)
}

#[test]
fn every_open_refuses_another_schema_by_version_before_its_families() -> TestResult {
    let older = format!(
        "store schema version 8 does not equal required version {CANONICAL_STORE_SCHEMA_VERSION}"
    );
    for (version, expected) in [
        (8, older.as_str()),
        (
            CANONICAL_STORE_SCHEMA_VERSION,
            "do not exactly match required canonical set",
        ),
    ] {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("canonical");
        let chain = ProofChain::new(RawBlobRetention::None, false)?;
        drop(chain.publish(&path, chain.chain(4, MAIN)?, 2)?);
        let control = without_proof_family(&path, version)?;
        let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW)?;

        let refusals = [
            RocksDbCanonicalStore::open_ready(
                &path,
                &chain.activations,
                RawBlobRetention::None,
                reorg_policy,
                RocksDbResourceBudget::for_local_tests(),
            )
            .err(),
            RocksDbCanonicalSecondary::open_ready(
                &path,
                temporary.path().join("secondary"),
                &chain.activations,
                CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
                reorg_policy,
                RocksDbResourceBudget::for_local_tests(),
            )
            .err(),
            RocksDbCanonicalStore::read_ready_summary(&path).err(),
        ];
        for refusal in refusals {
            let refusal = refusal.ok_or("a store without the proof family was admitted")?;
            assert!(
                matches!(
                    &refusal,
                    CanonicalStoreError::AdmissionRefused { reason, .. } if reason.contains(expected)
                ),
                "schema {version}: {refusal}"
            );
        }
        assert_eq!(read_control(&path)?, Some(control));
    }
    Ok(())
}
