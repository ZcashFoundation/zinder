//! The Zakura NU8 Regtest chain fixture, decoded for tests.
//!
//! The fixture holds every block of a Zakura Regtest chain from genesis to
//! height 133, captured from `zakurad` with `getblock` verbosity 0 and 2. NU8,
//! post-quantum transparent coins, and the ZIP 233 NSM bundle activate at
//! height [`NU8_ACTIVATION_HEIGHT`]. Each transaction carries the node's own
//! answer for its identity, version, stated fee, ZIP 233 NSM delta, inputs,
//! and outputs, which tests compare against what Zinder derives from the raw
//! bytes.
//!
//! The fixture also holds the node's address index answers
//! (`getaddressutxos`, `getaddressbalance`, and `getaddresstxids`) for every
//! post-quantum lookup string and script address involved, at the tip and
//! while each of two reorganizations had a block invalidated.

use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
};

use eyre::{Result, eyre};
use serde_json::Value;
use zinder_core::{
    AuthDigest, BlockHash, BlockHeight, BlockId, CommitmentTreeAccumulator,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, ConsensusBranchId, LockboxDeposit, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, TransactionId, TransparentInputKind,
    TransparentLock, TransparentLockHash, TransparentMempoolOutput, TransparentMempoolSpend,
    TransparentOutPoint,
    wire::{
        decode_rpc_auth_digest_hex, decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex,
        encode_internal_transaction_id, encode_rpc_block_hash_hex,
    },
};
use zinder_source::{
    SourceBlock,
    decode::{decode_block, decode_block_without_merkle_check, transaction_merkle_root},
};

const NU8_CHAIN_FIXTURE: &str = include_str!("../fixtures/zakura-nu8-regtest-chain.json");

/// Height at which the fixture chain activates NU8 and post-quantum
/// transparent coins.
pub const NU8_ACTIVATION_HEIGHT: BlockHeight = BlockHeight::new(110);

/// Network upgrades in activation order, as the fixture names them.
const UPGRADE_ORDER: [&str; 12] = [
    "Overwinter",
    "Sapling",
    "Blossom",
    "Heartwood",
    "Canopy",
    "NU5",
    "NU6",
    "NU6.1",
    "NU6.2",
    "NU6.3",
    "NU7",
    "NU8",
];

/// What the node's `getblock` verbosity 2 answer says about one transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Nu8TransactionOracle {
    /// Transaction identifier.
    pub transaction_id: TransactionId,
    /// Authorization digest, which a transaction without witness data lacks.
    pub auth_digest: Option<AuthDigest>,
    /// Transaction format version.
    pub version: u32,
    /// Whether the transaction is the block's coinbase.
    pub is_coinbase: bool,
    /// Height a coinbase transaction commits to, which any other transaction
    /// lacks.
    pub coinbase_height: Option<BlockHeight>,
    /// Fee a version 7 transaction states, in zatoshis.
    pub explicit_fee_zat: Option<u64>,
    /// Value a version 7 transaction removes from circulation through the
    /// [ZIP 233] NSM bundle (bundle type 6, variant 0), in zatoshis.
    ///
    /// [ZIP 233]: https://zips.z.cash/zip-0233
    pub zip233_amount_zat: Option<u64>,
    /// Value each lockbox receives from a version 7 coinbase transaction.
    pub lockbox_deposits: Vec<LockboxDeposit>,
    /// Output index and value of each script output.
    pub script_outputs: Vec<(u32, u64)>,
    /// Locking script of each script output, in the order of
    /// [`Self::script_outputs`].
    pub script_pub_keys: Vec<Vec<u8>>,
    /// Each post-quantum output, by output index.
    pub post_quantum_outputs: Vec<Nu8PostQuantumOutput>,
    /// Outpoint each script input spends, in input order. A coinbase input
    /// is not listed.
    pub script_inputs: Vec<TransparentOutPoint>,
    /// Outpoint each post-quantum input spends, in input order.
    pub post_quantum_inputs: Vec<TransparentOutPoint>,
}

impl Nu8TransactionOracle {
    /// Sum of every output value, script and post-quantum, in zatoshis.
    #[must_use]
    pub fn output_total_zat(&self) -> u64 {
        self.script_outputs
            .iter()
            .map(|(_, value_zat)| *value_zat)
            .chain(
                self.post_quantum_outputs
                    .iter()
                    .map(|output| output.value_zat),
            )
            .sum()
    }

    /// Transparent outputs a mempool entry for this transaction lists: the
    /// script outputs, then the post-quantum outputs.
    #[must_use]
    pub fn mempool_outputs(&self) -> Vec<TransparentMempoolOutput> {
        let script = self.script_outputs.iter().zip(&self.script_pub_keys).map(
            |((output_index, value_zat), script_pub_key)| TransparentMempoolOutput {
                lock: TransparentLock::script(script_pub_key.clone()),
                outpoint: TransparentOutPoint::new(self.transaction_id, *output_index),
                value_zat: *value_zat,
            },
        );
        let post_quantum =
            self.post_quantum_outputs
                .iter()
                .map(|output| TransparentMempoolOutput {
                    lock: TransparentLock::PostQuantum {
                        format: output.format,
                        scheme: output.scheme,
                        commitment: output.commitment,
                    },
                    outpoint: TransparentOutPoint::new(self.transaction_id, output.output_index),
                    value_zat: output.value_zat,
                });
        script.chain(post_quantum).collect()
    }

    /// Transparent spends a mempool entry for this transaction lists: the
    /// script inputs' spends, then the post-quantum inputs'.
    #[must_use]
    pub fn mempool_spends(&self) -> Vec<TransparentMempoolSpend> {
        let spend = |input_kind| {
            move |spent_outpoint: &TransparentOutPoint| TransparentMempoolSpend {
                spent_outpoint: *spent_outpoint,
                spending_transaction_id: self.transaction_id,
                input_kind,
            }
        };
        self.script_inputs
            .iter()
            .map(spend(TransparentInputKind::Script))
            .chain(
                self.post_quantum_inputs
                    .iter()
                    .map(spend(TransparentInputKind::PostQuantum)),
            )
            .collect()
    }
}

/// What the node says about one post-quantum output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Nu8PostQuantumOutput {
    /// Output index, after the script outputs.
    pub output_index: u32,
    /// Output value in zatoshis.
    pub value_zat: u64,
    /// Post-quantum output format.
    pub format: u8,
    /// Signature scheme within the format.
    pub scheme: u8,
    /// Commitment to the key that can spend the output.
    pub commitment: [u8; 32],
}

/// A chain state at which the fixture holds the node's address answers.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Nu8ChainState {
    /// The tip at height 133. The answers before and after both
    /// reorganizations are identical to these.
    Final,
    /// The block at height 133, whose transactions spend a post-quantum coin,
    /// spend a zero-value script coin, and remove value through a ZIP 233 NSM
    /// delta, invalidated: the tip is height 132.
    ShallowReorgedOut,
    /// The block at height 124, whose transaction has two post-quantum
    /// inputs, invalidated: the tip is height 123.
    DeepReorgedOut,
}

impl Nu8ChainState {
    const fn fixture_key(self) -> &'static str {
        match self {
            Self::Final => "final",
            Self::ShallowReorgedOut => "g1_tip_spend_reorged_out",
            Self::DeepReorgedOut => "g2_deep_two_pq_inputs_reorged_out",
        }
    }
}

/// The node's address index answers for one address at one chain state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Nu8AddressAnswer {
    /// Script of every unspent output, or `None` when nothing is unspent or
    /// the address is a post-quantum lookup string, for which the node
    /// reports an empty script.
    pub script_pub_key: Option<Vec<u8>>,
    /// `getaddressbalance` balance in zatoshis.
    pub balance_zat: u64,
    /// `getaddressbalance` received total in zatoshis.
    pub received_zat: u64,
    /// `getaddressutxos`, in the node's order.
    pub unspent_outputs: Vec<Nu8AddressUnspentOutput>,
    /// `getaddresstxids`, in the node's order.
    pub transaction_ids: Vec<TransactionId>,
}

/// One `getaddressutxos` entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Nu8AddressUnspentOutput {
    /// Unspent outpoint.
    pub outpoint: TransparentOutPoint,
    /// Value in zatoshis.
    pub value_zat: u64,
    /// Height of the block that mined the output.
    pub block_height: BlockHeight,
}

/// The node's address answers at one chain state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Nu8AddressCapture {
    /// The node's tip when it answered.
    pub tip: BlockId,
    /// Answers by address text, script addresses and post-quantum lookup
    /// strings alike.
    pub answers: BTreeMap<String, Nu8AddressAnswer>,
}

/// The NU8 fixture chain from height 1 to its tip, with the genesis block's
/// bytes and the node's answers for it kept apart.
pub struct Nu8RegtestChain {
    activations: NetworkUpgradeActivations,
    genesis_block_bytes: Vec<u8>,
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    oracles: BTreeMap<BlockHeight, Vec<Nu8TransactionOracle>>,
    lookup_strings: Vec<String>,
    address_captures: BTreeMap<Nu8ChainState, Nu8AddressCapture>,
}

impl Nu8RegtestChain {
    /// Decodes the fixture and checks that every block, genesis included,
    /// hashes to the hash the node reported.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture JSON, a block, or an oracle field is
    /// malformed, or when a block's header hash differs from the node's.
    pub fn load() -> Result<Self> {
        let fixture: Value = serde_json::from_str(NU8_CHAIN_FIXTURE)?;
        let activations = fixture_activations(&fixture)?;
        let mut genesis_block_bytes = None;
        let mut blocks = BTreeMap::new();
        let mut oracles = BTreeMap::new();
        for block in array(&fixture, "blocks")? {
            let height = BlockHeight::new(u32::try_from(unsigned(block, "height")?)?);
            let raw_block_bytes = hex::decode(text(block, "raw_block_hex")?)?;
            let node_hash = decode_rpc_block_hash_hex(text(block, "hash")?)?;
            if height.value() == 0 {
                let decoded_hash = decode_block(&raw_block_bytes)?.header().block_hash();
                check_block_hash(height, decoded_hash, node_hash)?;
                genesis_block_bytes = Some(raw_block_bytes);
            } else {
                let source_block = SourceBlock::from_raw_block_bytes(
                    Network::ZcashRegtest,
                    height,
                    raw_block_bytes,
                )?;
                check_block_hash(height, source_block.hash, node_hash)?;
                blocks.insert(height, source_block);
            }
            let transactions = array(block, "transactions")?
                .iter()
                .map(transaction_oracle)
                .collect::<Result<Vec<_>>>()?;
            oracles.insert(height, transactions);
        }
        let genesis_block_bytes =
            genesis_block_bytes.ok_or_else(|| eyre!("the NU8 fixture holds no genesis block"))?;
        let lookup_strings = field(&fixture, "lookup_strings")?
            .as_object()
            .ok_or_else(|| eyre!("lookup_strings is not an object"))?
            .values()
            .map(|lookup| {
                lookup
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| eyre!("a lookup string is not a string"))
            })
            .collect::<Result<Vec<_>>>()?;
        let captures = field(&fixture, "address_captures")?;
        let address_captures = [
            Nu8ChainState::Final,
            Nu8ChainState::ShallowReorgedOut,
            Nu8ChainState::DeepReorgedOut,
        ]
        .into_iter()
        .map(|state| {
            Ok((
                state,
                address_capture(field(captures, state.fixture_key())?)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(Self {
            activations,
            genesis_block_bytes,
            blocks,
            oracles,
            lookup_strings,
            address_captures,
        })
    }

    /// Every post-quantum lookup string the fixture names, those with coins
    /// and those without.
    #[must_use]
    pub fn post_quantum_lookup_strings(&self) -> &[String] {
        &self.lookup_strings
    }

    /// The node's address answers at `state`.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture lacks the capture.
    pub fn address_capture(&self, state: Nu8ChainState) -> Result<&Nu8AddressCapture> {
        self.address_captures
            .get(&state)
            .ok_or_else(|| eyre!("the NU8 fixture has no address capture for {state:?}"))
    }

    /// The chain cut after `height`: every block above it is dropped.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture has no block at `height`.
    pub fn truncated_at(&self, height: BlockHeight) -> Result<Self> {
        if !self.blocks.contains_key(&height) {
            return Err(eyre!("the NU8 fixture has no block at {}", height.value()));
        }
        let mut blocks = self.blocks.clone();
        blocks.retain(|block_height, _| *block_height <= height);
        let mut oracles = self.oracles.clone();
        oracles.retain(|block_height, _| *block_height <= height);
        Ok(Self {
            activations: self.activations.clone(),
            genesis_block_bytes: self.genesis_block_bytes.clone(),
            blocks,
            oracles,
            lookup_strings: self.lookup_strings.clone(),
            address_captures: self.address_captures.clone(),
        })
    }

    /// The fixture's network upgrade activations.
    #[must_use]
    pub const fn activations(&self) -> &NetworkUpgradeActivations {
        &self.activations
    }

    /// Every block from height 1 to the tip, by height.
    #[must_use]
    pub const fn source_blocks(&self) -> &BTreeMap<BlockHeight, SourceBlock> {
        &self.blocks
    }

    /// Serialized bytes of the block at `height`, which may be the genesis
    /// block at height 0.
    #[must_use]
    pub fn raw_block_bytes(&self, height: BlockHeight) -> Option<&[u8]> {
        if height.value() == 0 {
            return Some(&self.genesis_block_bytes);
        }
        self.blocks
            .get(&height)
            .map(|block| block.raw_block_bytes.as_slice())
    }

    /// The node's answer for each transaction of the block at `height`, which
    /// may be the genesis block at height 0.
    #[must_use]
    pub fn oracles(&self, height: BlockHeight) -> &[Nu8TransactionOracle] {
        self.oracles.get(&height).map_or(&[], Vec::as_slice)
    }

    /// Lock hash of every post-quantum output the chain creates, from the
    /// node's recorded format, scheme, and commitment.
    #[must_use]
    pub fn post_quantum_output_lock_hashes(
        &self,
    ) -> HashMap<TransparentOutPoint, TransparentLockHash> {
        self.oracles
            .values()
            .flatten()
            .flat_map(|oracle| {
                oracle.post_quantum_outputs.iter().map(|output| {
                    (
                        TransparentOutPoint::new(oracle.transaction_id, output.output_index),
                        TransparentLockHash::of_post_quantum(
                            output.format,
                            output.scheme,
                            &output.commitment,
                        ),
                    )
                })
            })
            .collect()
    }

    /// The tip block.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture holds no block.
    pub fn tip(&self) -> Result<&SourceBlock> {
        self.blocks
            .values()
            .next_back()
            .ok_or_else(|| eyre!("the NU8 fixture holds no block"))
    }

    /// Serialized bytes of the transaction at `index` of the block at
    /// `height`.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture has no such block or transaction, or
    /// the block does not decode.
    pub fn transaction_bytes(&self, height: BlockHeight, index: usize) -> Result<Vec<u8>> {
        let block = self
            .blocks
            .get(&height)
            .ok_or_else(|| eyre!("the NU8 fixture has no block at {}", height.value()))?;
        let decoded = decode_block(&block.raw_block_bytes)?;
        let transaction = decoded
            .transactions()
            .get(index)
            .ok_or_else(|| eyre!("block {} has no transaction {index}", height.value()))?;
        block
            .raw_block_bytes
            .get(transaction.byte_range())
            .map(<[u8]>::to_vec)
            .ok_or_else(|| eyre!("transaction byte range lies outside its block"))
    }

    /// The first transaction that creates a post-quantum output, with that
    /// output's format and scheme bytes set to `format` and `scheme`.
    ///
    /// Zakura defines only scheme 1 of format 0, so any other pair forges a
    /// transaction that locks a coin under a post-quantum scheme this build
    /// does not define and that otherwise decodes.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture creates no post-quantum output, or
    /// its transaction does not hold the output's commitment exactly once.
    pub fn with_post_quantum_output_pair(&self, format: u8, scheme: u8) -> Result<Vec<u8>> {
        let (height, index, commitment) = self.first_post_quantum_output()?;
        let mut transaction = self.transaction_bytes(height, index)?;
        let offsets = transaction
            .windows(commitment.len())
            .enumerate()
            .filter(|(_, window)| *window == commitment)
            .map(|(offset, _)| offset)
            .collect::<Vec<_>>();
        let [commitment_offset] = offsets.as_slice() else {
            return Err(eyre!(
                "the transaction holds the commitment {} times",
                offsets.len()
            ));
        };
        // A post-quantum output encodes its format and scheme just before
        // its commitment.
        commitment_offset
            .checked_sub(2)
            .and_then(|start| transaction.get_mut(start..*commitment_offset))
            .ok_or_else(|| eyre!("the commitment starts the transaction"))?
            .copy_from_slice(&[format, scheme]);
        Ok(transaction)
    }

    /// The first transaction that creates a post-quantum output, with
    /// `extra_outputs` more post-quantum outputs appended. Each copies the
    /// transaction's last post-quantum output with no value.
    ///
    /// The transaction still decodes. Each added output takes 42 bytes of
    /// the transaction and one more entry in every list of its post-quantum
    /// outputs.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture creates no post-quantum output, or
    /// its transaction's transparent bundle does not parse.
    pub fn with_extra_post_quantum_outputs(&self, extra_outputs: usize) -> Result<Vec<u8>> {
        let (height, index, _) = self.first_post_quantum_output()?;
        let transaction = self.transaction_bytes(height, index)?;
        let (length_start, payload) = transparent_effects(&transaction)?;
        let effects = with_appended_post_quantum_outputs(
            transaction
                .get(payload.clone())
                .ok_or_else(|| eyre!("the transparent bundle ends past its transaction"))?,
            extra_outputs,
        )?;
        let mut rewritten = transaction
            .get(..length_start)
            .ok_or_else(|| eyre!("the transparent bundle starts past its transaction"))?
            .to_vec();
        rewritten.extend(encode_compact_size(u64::try_from(effects.len())?));
        rewritten.extend(effects);
        rewritten.extend_from_slice(transaction.get(payload.end..).unwrap_or_default());
        Ok(rewritten)
    }

    /// The version 7 block at `height` whose coinbase also carries a bundle of
    /// type `bundle_type`, with two bytes of effecting and of authorizing data.
    ///
    /// The block keeps its header, and so its hash. A type outside the ZIP 248
    /// registry gives the coinbase a transaction ID this build cannot compute,
    /// so no header could commit to it here.
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture has no block at `height`, when its
    /// coinbase is not a version 7 transaction, or when `bundle_type` does not
    /// sort after every bundle the coinbase has.
    pub fn with_extra_coinbase_bundle(
        &self,
        height: BlockHeight,
        bundle_type: u64,
    ) -> Result<SourceBlock> {
        let block = self
            .blocks
            .get(&height)
            .ok_or_else(|| eyre!("the NU8 fixture has no block at {}", height.value()))?;
        let coinbase = decode_block(&block.raw_block_bytes)?
            .transactions()
            .first()
            .ok_or_else(|| eyre!("block {} has no coinbase", height.value()))?
            .byte_range();
        let rewritten = with_appended_bundle(
            &self.transaction_bytes(height, 0)?,
            bundle_type,
            &[0xFF, 0xFF],
        )?;
        let mut raw_block_bytes = block.raw_block_bytes.clone();
        raw_block_bytes.splice(coinbase, rewritten);
        Ok(SourceBlock::from_raw_block_bytes(
            Network::ZcashRegtest,
            height,
            raw_block_bytes,
        )?)
    }

    /// The block height, block position, and commitment of the first
    /// transaction that creates a post-quantum output.
    fn first_post_quantum_output(&self) -> Result<(BlockHeight, usize, [u8; 32])> {
        self.oracles
            .iter()
            .flat_map(|(height, oracles)| {
                oracles
                    .iter()
                    .enumerate()
                    .map(move |(index, oracle)| (*height, index, oracle))
            })
            .find_map(|(height, index, oracle)| {
                oracle
                    .post_quantum_outputs
                    .first()
                    .map(|output| (height, index, output.commitment))
            })
            .ok_or_else(|| eyre!("the NU8 fixture creates no post-quantum output"))
    }

    /// The chain cut at `height`, with the outpoint `from` renamed to `to` in
    /// the transaction at `index` of that block.
    ///
    /// This forges a spend the node would never mine, such as a post-quantum
    /// input that names a script output. The block's Merkle root is
    /// recomputed so the block still decodes, which changes its hash, so
    /// every later block is dropped. The renamed transaction keeps the node's
    /// original answer in [`Self::oracles`].
    ///
    /// # Errors
    ///
    /// Returns an error when the fixture has no such block or transaction, or
    /// when the transaction does not name `from` exactly once.
    pub fn with_renamed_outpoint(
        &self,
        height: BlockHeight,
        index: usize,
        from: TransparentOutPoint,
        to: TransparentOutPoint,
    ) -> Result<Self> {
        let block = self
            .blocks
            .get(&height)
            .ok_or_else(|| eyre!("the NU8 fixture has no block at {}", height.value()))?;
        let mut raw_block_bytes = block.raw_block_bytes.clone();
        let transaction_range = decode_block(&raw_block_bytes)?
            .transactions()
            .get(index)
            .ok_or_else(|| eyre!("block {} has no transaction {index}", height.value()))?
            .byte_range();
        let from_bytes = outpoint_bytes(from);
        let offsets = raw_block_bytes
            .get(transaction_range.clone())
            .ok_or_else(|| eyre!("transaction byte range lies outside its block"))?
            .windows(from_bytes.len())
            .enumerate()
            .filter(|(_, window)| *window == from_bytes)
            .map(|(offset, _)| transaction_range.start + offset)
            .collect::<Vec<_>>();
        let [offset] = offsets.as_slice() else {
            return Err(eyre!(
                "the transaction names the outpoint {} times",
                offsets.len()
            ));
        };
        raw_block_bytes
            .get_mut(*offset..*offset + from_bytes.len())
            .ok_or_else(|| eyre!("outpoint bytes lie outside the block"))?
            .copy_from_slice(&outpoint_bytes(to));
        let merkle_root = transaction_merkle_root(
            decode_block_without_merkle_check(&raw_block_bytes)?
                .transactions()
                .iter()
                .map(zinder_source::decode::DecodedTransaction::transaction_id),
        )
        .ok_or_else(|| eyre!("the block holds no transaction"))?;
        raw_block_bytes
            .get_mut(MERKLE_ROOT_OFFSET..MERKLE_ROOT_OFFSET + merkle_root.len())
            .ok_or_else(|| eyre!("the block is shorter than its header"))?
            .copy_from_slice(&merkle_root);
        let mut chain = self.truncated_at(height)?;
        chain.blocks.insert(
            height,
            SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, height, raw_block_bytes)?,
        );
        Ok(chain)
    }

    /// The commitment-tree checkpoint after every block, derived from the
    /// blocks' note commitments from an empty tree at genesis.
    ///
    /// # Errors
    ///
    /// Returns an error when a block does not decode or its commitments do
    /// not append.
    pub fn tree_state_checkpoints(
        &self,
    ) -> Result<BTreeMap<BlockHeight, CommitmentTreeCheckpoint>> {
        Self::tree_state_checkpoints_for(&self.blocks, &self.activations)
    }

    /// Builds per-height checkpoints for a contiguous fixture branch starting
    /// at height 1, including a branch with replacement blocks.
    ///
    /// # Errors
    ///
    /// Returns an error when a block does not decode or its commitments do
    /// not append.
    pub fn tree_state_checkpoints_for(
        blocks: &BTreeMap<BlockHeight, SourceBlock>,
        activations: &NetworkUpgradeActivations,
    ) -> Result<BTreeMap<BlockHeight, CommitmentTreeCheckpoint>> {
        let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
            BlockHeight::new(0),
            &CommitmentTreeFrontiers::default(),
            activations,
        )?;
        let mut checkpoints = BTreeMap::new();
        for (height, block) in blocks {
            let (mut sapling, mut orchard, mut ironwood) = (Vec::new(), Vec::new(), Vec::new());
            for transaction in decode_block(&block.raw_block_bytes)?.transactions() {
                let compact = transaction.compact_transaction_data()?;
                sapling.extend(
                    compact
                        .sapling_outputs
                        .iter()
                        .map(|output| output.commitment),
                );
                orchard.extend(
                    compact
                        .orchard_actions
                        .iter()
                        .map(|action| action.commitment),
                );
                ironwood.extend(
                    compact
                        .ironwood_actions
                        .iter()
                        .map(|action| action.commitment),
                );
            }
            accumulator.append_block_commitments(*height, &sapling, &orchard, &ironwood)?;
            checkpoints.insert(
                *height,
                CommitmentTreeCheckpoint::new(
                    BlockId::new(*height, block.hash),
                    block.block_time_seconds,
                    accumulator.cross_checked_frontiers()?,
                ),
            );
        }
        Ok(checkpoints)
    }
}

/// Replaces a captured NU8 Regtest block's transaction list with its coinbase.
/// The replacement preserves the previous block hash and recomputes the
/// Merkle root and block identity.
///
/// # Errors
///
/// Returns an error if the block cannot be decoded, has no coinbase, or
/// its transaction count does not have the one-byte encoding the fixture uses.
pub fn coinbase_only_nu8_block(block: &SourceBlock) -> Result<SourceBlock> {
    let raw = &block.raw_block_bytes;
    let decoded = decode_block(raw)?;
    let coinbase = decoded
        .transactions()
        .first()
        .ok_or_else(|| eyre!("the block has no coinbase"))?;
    let coinbase_bytes = coinbase.byte_range();
    let count_offset = coinbase_bytes
        .start
        .checked_sub(1)
        .ok_or_else(|| eyre!("the coinbase starts at the first block byte"))?;
    let transaction_count = decoded.transactions().len();
    eyre::ensure!(
        transaction_count < 253 && usize::from(raw[count_offset]) == transaction_count,
        "the fixture requires a one-byte transaction count"
    );
    let mut replacement = raw[..count_offset].to_vec();
    replacement.push(1);
    replacement.extend_from_slice(&raw[coinbase_bytes]);
    let merkle_root = transaction_merkle_root([coinbase.transaction_id()])
        .ok_or_else(|| eyre!("one transaction has a Merkle root"))?;
    replacement[MERKLE_ROOT_OFFSET..MERKLE_ROOT_OFFSET + merkle_root.len()]
        .copy_from_slice(&merkle_root);
    Ok(SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        block.height,
        replacement,
    )?)
}

/// Offset of the Merkle root in a serialized block header, after the
/// version and the previous block hash.
const MERKLE_ROOT_OFFSET: usize = 4 + 32;

/// An outpoint as a transaction input serializes it.
fn outpoint_bytes(outpoint: TransparentOutPoint) -> [u8; 36] {
    let mut bytes = [0; 36];
    bytes[..32].copy_from_slice(&encode_internal_transaction_id(outpoint.transaction_id));
    bytes[32..].copy_from_slice(&outpoint.output_index.to_le_bytes());
    bytes
}

fn fixture_activations(fixture: &Value) -> Result<NetworkUpgradeActivations> {
    let heights = field(fixture, "activation_heights")?;
    let branch_ids = field(fixture, "branch_ids")?;
    let activations = UPGRADE_ORDER
        .into_iter()
        .map(|name| {
            Ok(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(u32::from_str_radix(
                    text(branch_ids, name)?,
                    16,
                )?),
                activation_height: BlockHeight::new(u32::try_from(unsigned(heights, name)?)?),
                name: name.to_owned(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

fn check_block_hash(
    height: BlockHeight,
    decoded_hash: BlockHash,
    node_hash: BlockHash,
) -> Result<()> {
    if decoded_hash == node_hash {
        return Ok(());
    }
    Err(eyre!(
        "the NU8 fixture block at {} hashes to {}, but the node reported {}",
        height.value(),
        encode_rpc_block_hash_hex(decoded_hash),
        encode_rpc_block_hash_hex(node_hash)
    ))
}

fn transaction_oracle(transaction: &Value) -> Result<Nu8TransactionOracle> {
    Ok(Nu8TransactionOracle {
        transaction_id: decode_rpc_transaction_id_hex(text(transaction, "txid")?)?,
        auth_digest: optional_text(transaction, "authdigest")?
            .map(decode_rpc_auth_digest_hex)
            .transpose()?,
        version: u32::try_from(unsigned(transaction, "version")?)?,
        is_coinbase: field(transaction, "is_coinbase")?
            .as_bool()
            .ok_or_else(|| eyre!("is_coinbase is not a boolean"))?,
        coinbase_height: optional_unsigned(transaction, "coinbase_height")?
            .map(|height| u32::try_from(height).map(BlockHeight::new))
            .transpose()?,
        explicit_fee_zat: optional_unsigned(transaction, "explicit_fee_zat")?,
        zip233_amount_zat: optional_unsigned(transaction, "zip233_amount_zat")?,
        lockbox_deposits: array(transaction, "lockbox_deposits")?
            .iter()
            .map(|deposit| {
                Ok(LockboxDeposit::new(
                    u32::try_from(unsigned(deposit, "lockbox_id")?)?,
                    unsigned(deposit, "amount_zat")?,
                ))
            })
            .collect::<Result<_>>()?,
        script_outputs: indexed_values(field(transaction, "vout")?)?,
        script_pub_keys: array(transaction, "vout")?
            .iter()
            .map(|output| Ok(hex::decode(text(output, "script_hex")?)?))
            .collect::<Result<_>>()?,
        post_quantum_outputs: array(transaction, "pqvout")?
            .iter()
            .map(post_quantum_output)
            .collect::<Result<_>>()?,
        script_inputs: outpoints(transaction, "vin")?,
        post_quantum_inputs: outpoints(transaction, "pqvin")?,
    })
}

fn post_quantum_output(output: &Value) -> Result<Nu8PostQuantumOutput> {
    Ok(Nu8PostQuantumOutput {
        output_index: u32::try_from(unsigned(output, "n")?)?,
        value_zat: unsigned(output, "value_zat")?,
        format: u8::try_from(unsigned(output, "format")?)?,
        scheme: u8::try_from(unsigned(output, "scheme")?)?,
        commitment: hex::decode(text(output, "commitment")?)?
            .try_into()
            .map_err(|_| eyre!("a post-quantum commitment is not 32 bytes"))?,
    })
}

fn outpoints(transaction: &Value, name: &str) -> Result<Vec<TransparentOutPoint>> {
    array(transaction, name)?
        .iter()
        .map(|input| {
            Ok(TransparentOutPoint::new(
                decode_rpc_transaction_id_hex(text(input, "txid")?)?,
                u32::try_from(unsigned(input, "vout")?)?,
            ))
        })
        .collect()
}

fn address_capture(capture: &Value) -> Result<Nu8AddressCapture> {
    let tip = BlockId::new(
        BlockHeight::new(u32::try_from(unsigned(capture, "tip_height")?)?),
        decode_rpc_block_hash_hex(text(capture, "tip_hash")?)?,
    );
    let answers = field(capture, "addresses")?
        .as_object()
        .ok_or_else(|| eyre!("addresses is not an object"))?
        .iter()
        .map(|(address, answer)| Ok((address.clone(), address_answer(answer)?)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    Ok(Nu8AddressCapture { tip, answers })
}

fn address_answer(answer: &Value) -> Result<Nu8AddressAnswer> {
    let script_pub_key = match field(answer, "script_hex")?.as_str() {
        None | Some("") => None,
        Some(script_hex) => Some(hex::decode(script_hex)?),
    };
    let unspent_outputs = array(answer, "utxos")?
        .iter()
        .map(|entry| {
            let [txid, output_index, value_zat, height] = entry
                .as_array()
                .map(Vec::as_slice)
                .ok_or_else(|| eyre!("a utxo entry is not an array"))?
            else {
                return Err(eyre!("a utxo entry does not have four fields"));
            };
            let number = |entry: &Value| {
                entry
                    .as_u64()
                    .ok_or_else(|| eyre!("a utxo entry field is not an unsigned integer"))
            };
            Ok(Nu8AddressUnspentOutput {
                outpoint: TransparentOutPoint::new(
                    decode_rpc_transaction_id_hex(
                        txid.as_str()
                            .ok_or_else(|| eyre!("a utxo txid is not a string"))?,
                    )?,
                    u32::try_from(number(output_index)?)?,
                ),
                value_zat: number(value_zat)?,
                block_height: BlockHeight::new(u32::try_from(number(height)?)?),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let transaction_ids = array(answer, "txids")?
        .iter()
        .map(|txid| {
            decode_rpc_transaction_id_hex(
                txid.as_str()
                    .ok_or_else(|| eyre!("an address txid is not a string"))?,
            )
            .map_err(Into::into)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Nu8AddressAnswer {
        script_pub_key,
        balance_zat: unsigned(answer, "balance_zat")?,
        received_zat: unsigned(answer, "received_zat")?,
        unspent_outputs,
        transaction_ids,
    })
}

fn array<'a>(object: &'a Value, name: &str) -> Result<&'a Vec<Value>> {
    field(object, name)?
        .as_array()
        .ok_or_else(|| eyre!("the NU8 fixture field {name} is not an array"))
}

fn indexed_values(outputs: &Value) -> Result<Vec<(u32, u64)>> {
    outputs
        .as_array()
        .ok_or_else(|| eyre!("outputs are not an array"))?
        .iter()
        .map(|output| {
            Ok((
                u32::try_from(unsigned(output, "n")?)?,
                unsigned(output, "value_zat")?,
            ))
        })
        .collect()
}

fn field<'a>(object: &'a Value, name: &str) -> Result<&'a Value> {
    object
        .get(name)
        .ok_or_else(|| eyre!("the NU8 fixture lacks the field {name}"))
}

fn optional_text<'a>(object: &'a Value, name: &str) -> Result<Option<&'a str>> {
    let entry = field(object, name)?;
    if entry.is_null() {
        return Ok(None);
    }
    entry
        .as_str()
        .map(Some)
        .ok_or_else(|| eyre!("the NU8 fixture field {name} is neither null nor a string"))
}

fn optional_unsigned(object: &Value, name: &str) -> Result<Option<u64>> {
    let entry = field(object, name)?;
    if entry.is_null() {
        return Ok(None);
    }
    entry.as_u64().map(Some).ok_or_else(|| {
        eyre!("the NU8 fixture field {name} is neither null nor an unsigned integer")
    })
}

fn text<'a>(object: &'a Value, name: &str) -> Result<&'a str> {
    field(object, name)?
        .as_str()
        .ok_or_else(|| eyre!("the NU8 fixture field {name} is not a string"))
}

fn unsigned(object: &Value, name: &str) -> Result<u64> {
    field(object, name)?
        .as_u64()
        .ok_or_else(|| eyre!("the NU8 fixture field {name} is not an unsigned integer"))
}

/// One entry in a version 7 transaction's value pool delta list.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ValuePoolDelta {
    bundle_type: u64,
    bundle_variant: u64,
    delta_zat: i64,
}

/// Walks the header and value pool delta list of a version 7 transaction,
/// returning each entry and the byte offset where the effect bundle list
/// begins.
///
/// A version 7 transaction has a 16-byte header, then three lists, each after a
/// `compactSize` count. Value pool deltas are a `compactSize` type, a
/// `compactSize` variant, and an 8-byte little-endian signed integer each.
///
/// This walks the layout without `zebra_chain` or `zcash_primitives`,
/// which only `zinder_source::decode` uses for production decoding.
fn value_pool_deltas_and_effects_offset(
    transaction: &[u8],
) -> Result<(Vec<ValuePoolDelta>, usize)> {
    const VERSION_7_HEADER: [u8; 8] = [0x07, 0, 0, 0x80, 0x20, 0xA3, 0x87, 0x87];
    const HEADER_BYTES: usize = 16;
    const VALUE_POOL_DELTA_BYTES: usize = 8;
    const MIN_VALUE_POOL_DELTA_ENTRY_BYTES: usize = 1 + 1 + VALUE_POOL_DELTA_BYTES;
    if !transaction.starts_with(&VERSION_7_HEADER) {
        return Err(eyre!(
            "the fixture transaction lacks the ZIP 248 version 7 header"
        ));
    }
    let mut position = HEADER_BYTES;
    let delta_count = usize::try_from(compact_size_at(transaction, &mut position)?)?;
    let remaining_bytes = transaction.len().saturating_sub(position);
    if delta_count > remaining_bytes / MIN_VALUE_POOL_DELTA_ENTRY_BYTES {
        return Err(eyre!(
            "value pool delta count {delta_count} exceeds remaining transaction bytes"
        ));
    }
    let mut deltas = Vec::with_capacity(delta_count);
    for _ in 0..delta_count {
        let bundle_type = compact_size_at(transaction, &mut position)?;
        let bundle_variant = compact_size_at(transaction, &mut position)?;
        let raw_delta = transaction
            .get(position..position + VALUE_POOL_DELTA_BYTES)
            .ok_or_else(|| eyre!("a value pool delta lies past the end of the transaction"))?;
        let delta_zat = i64::from_le_bytes(
            raw_delta
                .try_into()
                .map_err(|_| eyre!("a value pool delta is not eight bytes"))?,
        );
        position += VALUE_POOL_DELTA_BYTES;
        deltas.push(ValuePoolDelta {
            bundle_type,
            bundle_variant,
            delta_zat,
        });
    }
    Ok((deltas, position))
}

/// Where the transparent effecting data of a version 7 transaction lies: the
/// offset of its `compactSize` length, and the range of its bytes.
///
/// Effect bundles, then auth bundles, are a bundle ID and a
/// `compactSize`-prefixed payload each. A bundle ID is a `compactSize` type and
/// variant, and the transparent bundle is type 0, variant 0.
fn transparent_effects(transaction: &[u8]) -> Result<(usize, Range<usize>)> {
    let (_, mut position) = value_pool_deltas_and_effects_offset(transaction)?;
    for _ in 0..compact_size_at(transaction, &mut position)? {
        let bundle_type = compact_size_at(transaction, &mut position)?;
        let variant = compact_size_at(transaction, &mut position)?;
        let length_start = position;
        let length = usize::try_from(compact_size_at(transaction, &mut position)?)?;
        let payload = position..position + length;
        if (bundle_type, variant) == (0, 0) {
            return Ok((length_start, payload));
        }
        position = payload.end;
    }
    Err(eyre!("the transaction has no transparent effects"))
}

/// Appends a bundle of type `bundle_type`, variant 0, to the effect bundles
/// and to the auth bundles of a version 7 transaction, with `payload` in each.
fn with_appended_bundle(transaction: &[u8], bundle_type: u64, payload: &[u8]) -> Result<Vec<u8>> {
    let (_, mut position) = value_pool_deltas_and_effects_offset(transaction)?;
    let mut rewritten = transaction
        .get(..position)
        .ok_or_else(|| eyre!("the value pool deltas end past the transaction"))?
        .to_vec();
    for _ in ["effect bundles", "auth bundles"] {
        let count = compact_size_at(transaction, &mut position)?;
        let entries_start = position;
        for _ in 0..count {
            let present_type = compact_size_at(transaction, &mut position)?;
            eyre::ensure!(
                present_type < bundle_type,
                "bundle type {bundle_type} does not sort after type {present_type}"
            );
            compact_size_at(transaction, &mut position)?;
            position += usize::try_from(compact_size_at(transaction, &mut position)?)?;
        }
        rewritten.extend(encode_compact_size(count + 1));
        rewritten.extend_from_slice(
            transaction
                .get(entries_start..position)
                .ok_or_else(|| eyre!("a bundle ends past the transaction"))?,
        );
        rewritten.extend(encode_compact_size(bundle_type));
        rewritten.extend(encode_compact_size(0));
        rewritten.extend(encode_compact_size(u64::try_from(payload.len())?));
        rewritten.extend_from_slice(payload);
    }
    eyre::ensure!(
        position == transaction.len(),
        "the transaction has bytes after its auth bundles"
    );
    Ok(rewritten)
}

/// Appends `extra_outputs` copies of the last post-quantum output, with no
/// value, to the effecting data of a version 7 transparent bundle.
///
/// The effecting data lists the legacy inputs (40 bytes each), the legacy outputs (a
/// value and a `compactSize`-prefixed script each), the post-quantum inputs
/// (40 bytes each), and the post-quantum outputs (42 bytes each), every list
/// after a `compactSize` count. The bytes after the outputs stay last.
fn with_appended_post_quantum_outputs(effects: &[u8], extra_outputs: usize) -> Result<Vec<u8>> {
    const INPUT_BYTES: usize = 40;
    const VALUE_BYTES: usize = 8;
    const POST_QUANTUM_OUTPUT_BYTES: usize = 42;
    let mut position = 0;
    let legacy_inputs = usize::try_from(compact_size_at(effects, &mut position)?)?;
    position += legacy_inputs * INPUT_BYTES;
    for _ in 0..compact_size_at(effects, &mut position)? {
        position += VALUE_BYTES;
        position += usize::try_from(compact_size_at(effects, &mut position)?)?;
    }
    let post_quantum_inputs = usize::try_from(compact_size_at(effects, &mut position)?)?;
    position += post_quantum_inputs * INPUT_BYTES;
    let count_start = position;
    let post_quantum_outputs = compact_size_at(effects, &mut position)?;
    let outputs_end = position + usize::try_from(post_quantum_outputs)? * POST_QUANTUM_OUTPUT_BYTES;
    let outputs = effects
        .get(position..outputs_end)
        .ok_or_else(|| eyre!("the transparent bundle ends inside its post-quantum outputs"))?;
    let mut appended = outputs
        .as_chunks::<POST_QUANTUM_OUTPUT_BYTES>()
        .0
        .last()
        .ok_or_else(|| eyre!("the transparent bundle has no post-quantum output"))?
        .to_vec();
    appended
        .get_mut(..VALUE_BYTES)
        .ok_or_else(|| eyre!("a post-quantum output is shorter than its value"))?
        .fill(0);
    let mut rewritten = effects
        .get(..count_start)
        .ok_or_else(|| eyre!("the post-quantum output count lies outside the bundle"))?
        .to_vec();
    rewritten.extend(encode_compact_size(
        post_quantum_outputs + u64::try_from(extra_outputs)?,
    ));
    rewritten.extend_from_slice(outputs);
    for _ in 0..extra_outputs {
        rewritten.extend_from_slice(&appended);
    }
    rewritten.extend_from_slice(effects.get(outputs_end..).unwrap_or_default());
    Ok(rewritten)
}

/// Reads the `compactSize` at `position` and moves `position` past it.
fn compact_size_at(bytes: &[u8], position: &mut usize) -> Result<u64> {
    let marker = *bytes
        .get(*position)
        .ok_or_else(|| eyre!("a compactSize lies past the end of the bytes"))?;
    let width = match marker {
        0xFD => 2,
        0xFE => 4,
        0xFF => 8,
        _ => {
            *position += 1;
            return Ok(u64::from(marker));
        }
    };
    let start = *position + 1;
    let field = bytes
        .get(start..start + width)
        .ok_or_else(|| eyre!("a compactSize lies past the end of the bytes"))?;
    let mut little_endian = [0_u8; 8];
    little_endian
        .get_mut(..width)
        .ok_or_else(|| eyre!("a compactSize is wider than eight bytes"))?
        .copy_from_slice(field);
    *position = start + width;
    Ok(u64::from_le_bytes(little_endian))
}

/// Encodes `count` as the shortest `compactSize`.
fn encode_compact_size(count: u64) -> Vec<u8> {
    match (
        u8::try_from(count),
        u16::try_from(count),
        u32::try_from(count),
    ) {
        (Ok(byte), _, _) if byte < 0xFD => vec![byte],
        (_, Ok(field), _) => [&[0xFD][..], &field.to_le_bytes()].concat(),
        (_, _, Ok(field)) => [&[0xFE][..], &field.to_le_bytes()].concat(),
        _ => [&[0xFF][..], &count.to_le_bytes()].concat(),
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{BlockHeight, TransparentOutPoint};
    use zinder_source::decode::{NewerProtocol, decode_block, decode_transaction};

    use super::{
        NU8_ACTIVATION_HEIGHT, Nu8ChainState, Nu8RegtestChain, ValuePoolDelta, transparent_effects,
        value_pool_deltas_and_effects_offset,
    };

    #[test]
    fn fixture_decodes_with_node_answers_for_every_block() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        assert_eq!(chain.tip()?.height.value(), 133);
        assert_eq!(
            chain.activations().activation_height_by_name("NU8"),
            Some(NU8_ACTIVATION_HEIGHT)
        );
        for height in chain.source_blocks().keys() {
            assert!(
                chain
                    .oracles(*height)
                    .first()
                    .is_some_and(|oracle| oracle.is_coinbase)
            );
        }
        assert_eq!(chain.tree_state_checkpoints()?.len(), 133);
        Ok(())
    }

    #[test]
    fn genesis_keeps_its_bytes_and_answers_apart_from_the_source_blocks() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        let genesis = BlockHeight::new(0);
        assert!(!chain.source_blocks().contains_key(&genesis));
        assert!(chain.raw_block_bytes(genesis).is_some());
        assert!(
            chain
                .oracles(genesis)
                .first()
                .is_some_and(|oracle| oracle.is_coinbase && oracle.coinbase_height == Some(genesis))
        );
        let tip = chain.tip()?;
        assert_eq!(
            chain.raw_block_bytes(tip.height),
            Some(tip.raw_block_bytes.as_slice())
        );
        assert_eq!(chain.raw_block_bytes(BlockHeight::new(134)), None);
        assert!(
            chain
                .truncated_at(BlockHeight::new(123))?
                .raw_block_bytes(genesis)
                .is_some()
        );
        Ok(())
    }

    #[test]
    fn address_captures_name_their_tips_and_every_lookup_string() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        for (state, height) in [
            (Nu8ChainState::Final, 133),
            (Nu8ChainState::ShallowReorgedOut, 132),
            (Nu8ChainState::DeepReorgedOut, 123),
        ] {
            let capture = chain.address_capture(state)?;
            assert_eq!(capture.tip.height.value(), height);
            for lookup in chain.post_quantum_lookup_strings() {
                assert!(capture.answers.contains_key(lookup), "{state:?} {lookup}");
            }
        }
        assert_eq!(chain.post_quantum_lookup_strings().len(), 16);
        let truncated = chain.truncated_at(BlockHeight::new(123))?;
        assert_eq!(truncated.tip()?.height.value(), 123);
        Ok(())
    }

    #[test]
    fn an_extra_coinbase_bundle_is_refused_by_name_under_the_same_block_hash() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        let block = chain.with_extra_coinbase_bundle(NU8_ACTIVATION_HEIGHT, 7)?;
        assert_eq!(
            Some(block.hash),
            chain
                .source_blocks()
                .get(&NU8_ACTIVATION_HEIGHT)
                .map(|original| original.hash)
        );
        let refusal = decode_block(&block.raw_block_bytes)
            .err()
            .ok_or_else(|| eyre::eyre!("an unregistered bundle decoded"))?;
        assert_eq!(
            refusal.newer_protocol(),
            Some(NewerProtocol::BundleType { bundle_type: 7 })
        );
        Ok(())
    }

    #[test]
    fn a_renamed_outpoint_reaches_the_decoded_facts() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        let funding = chain
            .oracles(BlockHeight::new(111))
            .get(1)
            .ok_or_else(|| eyre::eyre!("block 111 has no spend"))?
            .transaction_id;
        let forged = chain.with_renamed_outpoint(
            BlockHeight::new(112),
            1,
            TransparentOutPoint::new(funding, 1),
            TransparentOutPoint::new(funding, 0),
        )?;

        assert_eq!(forged.tip()?.height, BlockHeight::new(112));
        let decoded = decode_block(&forged.tip()?.raw_block_bytes)?;
        let facts = decoded
            .transactions()
            .get(1)
            .ok_or_else(|| eyre::eyre!("block 112 has no spend"))?
            .public_fact_set(Some(BlockHeight::new(112)), chain.activations())?;
        assert_eq!(
            facts
                .post_quantum_inputs
                .iter()
                .map(|input| input.spent_outpoint)
                .collect::<Vec<_>>(),
            vec![TransparentOutPoint::new(funding, 0)]
        );
        Ok(())
    }

    #[test]
    fn independent_layout_reader_walks_bundle_type_6_nsm_delta() -> eyre::Result<()> {
        let mut envelope = vec![
            0x07, 0x00, 0x00, 0x80, 0x20, 0xA3, 0x87, 0x87, 0x92, 0x30, 0xE1, 0x42, 0x00, 0x00,
            0x00, 0x00,
        ];
        // Three value pool deltas: transparent (0, 0), fee (5, 0), and NSM (6, 0).
        envelope.push(3);
        envelope.extend([0, 0]);
        envelope.extend(510_000_i64.to_le_bytes());
        envelope.extend([5, 0]);
        envelope.extend((-10_000_i64).to_le_bytes());
        envelope.extend([6, 0]);
        envelope.extend((-500_000_i64).to_le_bytes());
        // One effect bundle: transparent (0, 0), 4-byte payload.
        envelope.push(1);
        envelope.extend([0, 0, 4, 0, 0, 0, 0]);
        // Zero auth bundles.
        envelope.push(0);

        let (deltas, _) = value_pool_deltas_and_effects_offset(&envelope)?;
        assert_eq!(
            deltas,
            vec![
                ValuePoolDelta {
                    bundle_type: 0,
                    bundle_variant: 0,
                    delta_zat: 510_000,
                },
                ValuePoolDelta {
                    bundle_type: 5,
                    bundle_variant: 0,
                    delta_zat: -10_000,
                },
                ValuePoolDelta {
                    bundle_type: 6,
                    bundle_variant: 0,
                    delta_zat: -500_000,
                },
            ]
        );
        let (_, payload) = transparent_effects(&envelope)?;
        assert_eq!(envelope.get(payload), Some([0_u8; 4].as_slice()));
        Ok(())
    }

    #[test]
    fn fixture_carries_a_mined_zip233_nsm_transaction() -> eyre::Result<()> {
        let chain = Nu8RegtestChain::load()?;
        let nsm_entries = chain
            .source_blocks()
            .keys()
            .flat_map(|height| {
                chain
                    .oracles(*height)
                    .iter()
                    .enumerate()
                    .filter_map(move |(index, oracle)| {
                        oracle
                            .zip233_amount_zat
                            .map(|amount| (*height, index, oracle, amount))
                    })
            })
            .collect::<Vec<_>>();
        let [(height, index, oracle, zip233_amount_zat)] = nsm_entries.as_slice() else {
            return Err(eyre::eyre!(
                "expected one ZIP 233 NSM transaction in the fixture, found {}",
                nsm_entries.len()
            ));
        };
        assert_eq!(height.value(), 133);
        assert_eq!(*zip233_amount_zat, 500_000);
        assert_eq!(oracle.explicit_fee_zat, Some(10_000));

        let raw_tx = chain.transaction_bytes(*height, *index)?;
        let (deltas, _) = value_pool_deltas_and_effects_offset(&raw_tx)?;
        assert!(deltas.contains(&ValuePoolDelta {
            bundle_type: 5,
            bundle_variant: 0,
            delta_zat: -10_000,
        }));
        assert!(deltas.contains(&ValuePoolDelta {
            bundle_type: 6,
            bundle_variant: 0,
            delta_zat: -500_000,
        }));
        let (_, payload) = transparent_effects(&raw_tx)?;
        assert!(!payload.is_empty());

        let decoded = decode_transaction(&raw_tx)?;
        let fact_set = decoded.public_fact_set(Some(*height), chain.activations())?;
        assert_eq!(
            fact_set.public_facts.zip233_amount_zat,
            Some(*zip233_amount_zat)
        );
        assert_eq!(fact_set.public_facts.explicit_fee_zat, Some(10_000));
        Ok(())
    }
}
