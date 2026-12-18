//! A followed wallet store over the NU8 fixture chain.
//!
//! The `RocksDB` wallet follows the chain one canonical event at a time and
//! is checked against the node's recorded address answers at the tip and
//! after each reorganization the fixture captured.
//!
//! The node captured each reorganization by invalidating a block, so its
//! chain ends below the invalidated block. Zinder replaces that block and
//! every block above it with a block holding only its coinbase, so the
//! expected answers are the node's answers plus those coinbases' outputs,
//! which the fixture records. No capture covers a reorganization across the
//! NU8 activation, so that one is checked against stores that only ever saw the
//! winning branch.

use std::{
    collections::{BTreeMap, HashMap},
    num::{NonZeroU16, NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
};

use zinder_core::{
    BlockHash, BlockHeight, BlockId, Network, TransactionId, TransactionVersion,
    TransparentInputKind, TransparentLockHash, TransparentOutPoint,
    wire::encode_internal_block_hash,
};
use zinder_source::{SourceBlock, parse_transparent_receiver};
use zinder_store::{
    CanonicalEventHistoryRequest, CanonicalReorgPolicy, CanonicalStoreRequirements,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    NU8_ACTIVATION_HEIGHT, Nu8AddressAnswer, Nu8AddressCapture, Nu8ChainState, Nu8RegtestChain,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletStore, build_wallet_from_canonical,
};

use super::{
    Nu8Chain, RecordingParseableSource, TestResult, assert_stored_transaction_facts,
    coinbase_only_nu8_block, follow_source_once, publish_parseable_store, served_compact_block,
    stored_facts,
};

/// Reorg window of the canonical store and the wallet: deep enough to
/// replace every block from the deep reorganization's fork to the tip.
const WINDOW: u32 = 10;

/// Height of the block, with two post-quantum inputs, that the node
/// invalidated for the deep reorganization capture.
const DEEP_FORK_HEIGHT: BlockHeight = BlockHeight::new(124);

/// Follower passes allowed to reach a served tip.
const MAX_FOLLOW_PASSES: usize = 64;

/// Byte offset of the previous block hash in a serialized block header.
const PREVIOUS_HASH_OFFSET: usize = 4;

/// Byte offset of the nonce in a serialized block header.
const NONCE_OFFSET: usize = 108;

/// Logical byte budget of one wallet transition.
const TRANSITION_BYTES: NonZeroU64 = match NonZeroU64::new(64 * 1024 * 1024) {
    Some(bytes) => bytes,
    None => NonZeroU64::MAX,
};

#[tokio::test]
async fn a_followed_wallet_matches_the_node_at_the_tip_and_across_both_reorganizations()
-> TestResult {
    let chain = Nu8Chain::load()?;
    let node = &chain.fixture;
    let temporary = tempfile::tempdir()?;
    let mut followed = FollowedWallet::start(&chain, temporary.path()).await?;
    let original = chain.blocks.clone();
    let tip = chain.tip_height()?;

    let applied = followed.follow(&chain, &original).await?;
    assert_eq!(
        applied.appended,
        (NU8_ACTIVATION_HEIGHT.value()..=tip.value())
            .map(BlockHeight::new)
            .collect::<Vec<_>>(),
        "the wallet applies one event per block from NU8 activation to the tip"
    );
    assert_eq!(applied.reverted_from, Vec::<BlockHeight>::new());
    assert_matches_node(
        &followed.wallet,
        node.address_capture(Nu8ChainState::Final)?,
        &[],
    )?;
    let cold = followed.cold_build(temporary.path().join("wallet-cold"))?;
    assert_matches_node(&cold, node.address_capture(Nu8ChainState::Final)?, &[])?;
    assert_eq!(
        cold.utxo_summary(),
        followed.wallet.utxo_summary(),
        "the cold build and the followed wallet commit to the same unspent set"
    );

    for (state, fork) in [
        (Nu8ChainState::ShallowReorgedOut, tip),
        (Nu8ChainState::DeepReorgedOut, DEEP_FORK_HEIGHT),
    ] {
        let applied = followed
            .follow(&chain, &coinbase_only_from(&original, fork)?)
            .await?;
        assert_eq!(
            applied.reverted_from,
            [fork],
            "{state:?} replaces from its fork"
        );
        let coinbases = replaced_coinbase_outputs(&chain, fork)?;
        let paid = assert_matches_node(&followed.wallet, node.address_capture(state)?, &coinbases)?;
        assert!(
            paid > 0,
            "{state:?}: a replacement coinbase pays a captured address"
        );
        let spends =
            assert_post_quantum_spends(&followed.wallet, &chain, fork, Replayed::RolledBack)?;
        assert!(
            spends > 0,
            "{state:?}: the replaced blocks spend post-quantum coins"
        );

        let applied = followed.follow(&chain, &original).await?;
        assert_eq!(applied.reverted_from, [fork], "{state:?} is applied again");
        assert_matches_node(
            &followed.wallet,
            node.address_capture(Nu8ChainState::Final)?,
            &[],
        )?;
        assert_post_quantum_spends(&followed.wallet, &chain, fork, Replayed::Reapplied)?;
    }
    Ok(())
}

/// A reorganization that forks below the NU8 activation replaces the last
/// version 6 blocks and every version 7 block above them.
///
/// The canonical store and the followed wallet end up equal to ones that only ever saw the winning
/// branch, and return to the node's answers when the original branch wins
/// again.
#[tokio::test]
async fn a_reorganization_across_the_nu8_activation_converges_to_the_winning_branch() -> TestResult
{
    let fork = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() - 2);
    let losing_tip = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() + 6);
    let winning_tip = BlockHeight::new(losing_tip.value() + 1);
    let chain = Nu8Chain::load()?;
    let temporary = tempfile::tempdir()?;
    let mut followed = FollowedWallet::start(&chain, &temporary.path().join("followed")).await?;
    let losing = blocks_through(&chain.blocks, losing_tip);
    followed.follow(&chain, &losing).await?;

    let winning = Nu8Chain {
        blocks: blocks_through(&coinbase_only_from(&chain.blocks, fork)?, winning_tip),
        ..Nu8Chain::load()?
    };
    for (height, block) in losing.range(fork..) {
        assert_ne!(
            winning.blocks.get(height).map(|winner| winner.hash),
            Some(block.hash),
            "the branches differ at height {}",
            height.value()
        );
    }
    let applied = followed.follow(&chain, &winning.blocks).await?;
    assert_eq!(applied.reverted_from, [fork]);
    assert_post_quantum_spends(&followed.wallet, &chain, fork, Replayed::RolledBack)?;

    let mut only_winning =
        FollowedWallet::start(&winning, &temporary.path().join("only-winning")).await?;
    let applied = only_winning.follow(&winning, &winning.blocks).await?;
    assert_eq!(applied.reverted_from, Vec::<BlockHeight>::new());
    let stored = stored_facts(followed.store()?)?;
    assert_eq!(stored, stored_facts(only_winning.store()?)?);
    for height in winning.blocks.keys().map(|height| height.value()) {
        assert_eq!(
            served_compact_block(followed.store()?, height)?,
            served_compact_block(only_winning.store()?, height)?,
            "served compact block {height}"
        );
    }
    for (height, facts) in stored.range(fork.value()..) {
        let [coinbase] = facts.transactions.as_slice() else {
            return Err(format!("the winning block {height} holds one coinbase").into());
        };
        assert_eq!(
            coinbase.public_facts.version == TransactionVersion::V7,
            *height >= NU8_ACTIVATION_HEIGHT.value(),
            "coinbase version at height {height}"
        );
    }
    let cold = followed.cold_build(temporary.path().join("wallet-cold"))?;
    assert_eq!(
        followed.wallet.utxo_summary(),
        only_winning.wallet.utxo_summary()
    );
    assert_eq!(followed.wallet.utxo_summary(), cold.utxo_summary());

    let applied = followed.follow(&chain, &chain.blocks).await?;
    assert_eq!(applied.reverted_from, [fork]);
    assert_matches_node(
        &followed.wallet,
        chain.fixture.address_capture(Nu8ChainState::Final)?,
        &[],
    )?;
    assert_post_quantum_spends(&followed.wallet, &chain, fork, Replayed::Reapplied)?;
    assert_stored_transaction_facts(&chain, &stored_facts(followed.store()?)?)
}

fn blocks_through(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    tip: BlockHeight,
) -> BTreeMap<BlockHeight, SourceBlock> {
    blocks
        .range(..=tip)
        .map(|(height, block)| (*height, block.clone()))
        .collect()
}

/// A canonical store the ingest follower advances and a wallet built from
/// it before NU8 activation, which then follows its events.
struct FollowedWallet {
    root: PathBuf,
    store: Option<RocksDbCanonicalStore>,
    source: RecordingParseableSource,
    wallet: RocksDbWalletStore,
    passes: u32,
}

impl FollowedWallet {
    /// Publishes the chain through the block below NU8 activation and
    /// builds the wallet from it, so every version 7 block reaches the
    /// wallet through a followed event.
    async fn start(chain: &Nu8Chain, root: &Path) -> TestResult<Self> {
        let base_height = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() - 1);
        let blocks = blocks_through(&chain.blocks, base_height);
        let source = RecordingParseableSource::new(
            blocks.clone(),
            Nu8RegtestChain::tree_state_checkpoints_for(&blocks, &chain.activations)?,
            base_height,
        );
        let store = publish_parseable_store(
            &source,
            &blocks,
            std::sync::Arc::clone(&chain.activations),
            &root.join("canonical"),
            WINDOW,
            BlockHeight::new(base_height.value() - WINDOW),
        )
        .await?;
        let wallet =
            build_wallet_from_canonical(&store, root.join("wallet"), wallet_options())?.store;
        Ok(Self {
            root: root.to_path_buf(),
            store: Some(store),
            source,
            wallet,
            passes: 0,
        })
    }

    /// Serves `blocks` and runs the ingest follower one pass at a time until
    /// the canonical tip is theirs, applying each pass's events to the
    /// wallet before the next.
    async fn follow(
        &mut self,
        chain: &Nu8Chain,
        blocks: &BTreeMap<BlockHeight, SourceBlock>,
    ) -> TestResult<Applied> {
        let (tip_height, tip_block) = blocks.last_key_value().ok_or("the served chain is empty")?;
        let tip = BlockId::new(*tip_height, tip_block.hash);
        self.source.replace_chain(
            blocks.clone(),
            Nu8RegtestChain::tree_state_checkpoints_for(blocks, &chain.activations)?,
            *tip_height,
        );
        let mut applied = Applied::default();
        for _ in 0..MAX_FOLLOW_PASSES {
            let store = self.store.take().ok_or("the canonical store is held")?;
            let store = follow_source_once(store, &self.source, &chain.activations).await?;
            let reached = store.event_fence().visible_tip() == tip;
            self.store = Some(store);
            let canonical = self.secondary(chain)?;
            apply_every_event(&mut self.wallet, &canonical, &mut applied)?;
            if reached {
                return Ok(applied);
            }
        }
        Err(format!("the follower did not reach {tip:?}").into())
    }

    /// Builds a second wallet from the canonical store in one pass, as a
    /// fresh deployment does.
    fn cold_build(&self, wallet_path: PathBuf) -> TestResult<RocksDbWalletStore> {
        Ok(build_wallet_from_canonical(self.store()?, wallet_path, wallet_options())?.store)
    }

    fn store(&self) -> TestResult<&RocksDbCanonicalStore> {
        Ok(self.store.as_ref().ok_or("the canonical store is held")?)
    }

    /// Opens a fresh canonical secondary, which sees every event the
    /// follower has written.
    fn secondary(&mut self, chain: &Nu8Chain) -> TestResult<RocksDbCanonicalSecondary> {
        self.passes += 1;
        Ok(RocksDbCanonicalSecondary::open_ready(
            self.root.join("canonical"),
            self.root
                .join(format!("canonical-secondary-{}", self.passes)),
            &chain.activations,
            CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(WINDOW)?,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }
}

fn wallet_options() -> RocksDbWalletBuildOptions {
    RocksDbWalletBuildOptions {
        supported_reorg_depth: WINDOW,
        ..RocksDbWalletBuildOptions::for_local_tests()
    }
}

/// The canonical events a follow applied to the wallet.
#[derive(Debug, Default)]
struct Applied {
    /// Height each appended event committed.
    appended: Vec<BlockHeight>,
    /// First height each replacement event reverted.
    reverted_from: Vec<BlockHeight>,
}

/// Applies each retained canonical event after the wallet's cursor, one
/// transition per event, as the projector does. A replacement event rolls
/// the wallet back and replays its committed range.
fn apply_every_event(
    wallet: &mut RocksDbWalletStore,
    canonical: &RocksDbCanonicalSecondary,
    applied: &mut Applied,
) -> TestResult {
    loop {
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let cursor = source.source_position().event_cursor.as_bytes();
        let events = canonical.canonical_event_history(CanonicalEventHistoryRequest::new(
            Some(&cursor),
            NonZeroU32::MIN,
        ))?;
        let Some(event) = events.first().copied() else {
            return Ok(());
        };
        let committed = event.committed_range();
        if let Some(reverted) = event.reverted_range() {
            applied.reverted_from.push(reverted.start);
        } else {
            assert_eq!(committed.start, committed.end, "one block per event");
            applied.appended.push(committed.start);
        }
        let epoch = canonical.chain_epoch_at(event.resulting_epoch_id())?;
        wallet.apply_canonical_event_range(
            source,
            event,
            event.resulting_fence(),
            BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
            TRANSITION_BYTES,
            canonical.scan_canonical_replay_range(committed)?,
        )?;
    }
}

/// The chain with every block from `fork` up replaced by a block holding
/// only its coinbase, each linked to the replacement below it.
///
/// Each replacement has another nonce, so it differs from the original even
/// where that holds only its coinbase too.
fn coinbase_only_from(
    original: &BTreeMap<BlockHeight, SourceBlock>,
    fork: BlockHeight,
) -> TestResult<BTreeMap<BlockHeight, SourceBlock>> {
    let mut chain = original.clone();
    let mut previous: Option<BlockHash> = None;
    for (height, block) in original.range(fork..) {
        let mut raw_block = coinbase_only_nu8_block(block)?.raw_block_bytes;
        raw_block[NONCE_OFFSET] ^= 0xFF;
        if let Some(previous) = previous {
            raw_block[PREVIOUS_HASH_OFFSET..PREVIOUS_HASH_OFFSET + 32]
                .copy_from_slice(&encode_internal_block_hash(previous));
        }
        let replacement =
            SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, *height, raw_block)?;
        previous = Some(replacement.hash);
        chain.insert(*height, replacement);
    }
    Ok(chain)
}

/// A coinbase output, as the node recorded it, of a block that a
/// replacement holding only that coinbase took the place of.
struct ReplacedCoinbaseOutput {
    lock_hash: TransparentLockHash,
    outpoint: TransparentOutPoint,
    value_zat: u64,
    height: BlockHeight,
}

fn replaced_coinbase_outputs(
    chain: &Nu8Chain,
    fork: BlockHeight,
) -> TestResult<Vec<ReplacedCoinbaseOutput>> {
    let mut outputs = Vec::new();
    for height in chain.blocks.range(fork..).map(|(height, _)| *height) {
        let coinbase = chain
            .fixture
            .oracles(height)
            .first()
            .ok_or("a block has no coinbase")?;
        for ((output_index, value_zat), script_pub_key) in coinbase
            .script_outputs
            .iter()
            .zip(&coinbase.script_pub_keys)
        {
            outputs.push(ReplacedCoinbaseOutput {
                lock_hash: TransparentLockHash::of_script_pub_key(script_pub_key),
                outpoint: TransparentOutPoint::new(coinbase.transaction_id, *output_index),
                value_zat: *value_zat,
                height,
            });
        }
    }
    Ok(outputs)
}

/// An address's unspent outputs with their values and heights, its balance,
/// and its history in chain order.
#[derive(Debug, Eq, PartialEq)]
struct AddressState {
    unspent: HashMap<TransparentOutPoint, (u64, BlockHeight)>,
    balance_zat: u64,
    transaction_ids: Vec<TransactionId>,
}

impl AddressState {
    /// The node's answer, with the outputs of the replacement coinbases that
    /// pay the address after the node's history.
    fn expected(
        answer: &Nu8AddressAnswer,
        lock_hash: TransparentLockHash,
        coinbases: &[ReplacedCoinbaseOutput],
    ) -> Self {
        let mut state = Self {
            unspent: answer
                .unspent_outputs
                .iter()
                .map(|output| (output.outpoint, (output.value_zat, output.block_height)))
                .collect(),
            balance_zat: answer.balance_zat,
            transaction_ids: answer.transaction_ids.clone(),
        };
        for output in coinbases
            .iter()
            .filter(|output| output.lock_hash == lock_hash)
        {
            state
                .unspent
                .insert(output.outpoint, (output.value_zat, output.height));
            state.balance_zat += output.value_zat;
            if state.transaction_ids.last() != Some(&output.outpoint.transaction_id) {
                state.transaction_ids.push(output.outpoint.transaction_id);
            }
        }
        state
    }

    fn read(wallet: &RocksDbWalletStore, lock_hash: TransparentLockHash) -> TestResult<Self> {
        let unspent = wallet.address_unspent_outputs_page(lock_hash, None, NonZeroU16::MAX)?;
        let history = wallet.address_transaction_history_page(lock_hash, None, NonZeroU16::MAX)?;
        assert!(unspent.next_page_after.is_none() && history.next_page_after.is_none());
        Ok(Self {
            unspent: unspent
                .outputs
                .iter()
                .map(|output| {
                    (
                        output.outpoint,
                        (output.value_zat, output.created_at.block.height),
                    )
                })
                .collect(),
            balance_zat: wallet.address_balance(lock_hash)?,
            transaction_ids: history
                .transactions
                .iter()
                .map(|transaction| transaction.transaction_id)
                .collect(),
        })
    }
}

/// Checks the wallet against the node's answer for every captured address,
/// script addresses and post-quantum lookup strings alike. Returns how many
/// replacement coinbase outputs pay a captured address.
fn assert_matches_node(
    wallet: &RocksDbWalletStore,
    capture: &Nu8AddressCapture,
    coinbases: &[ReplacedCoinbaseOutput],
) -> TestResult<usize> {
    let mut paid = 0;
    for (address, answer) in &capture.answers {
        let lock_hash = parse_transparent_receiver(address, Network::ZcashRegtest)?.lock_hash();
        paid += coinbases
            .iter()
            .filter(|output| output.lock_hash == lock_hash)
            .count();
        assert_eq!(
            AddressState::read(wallet, lock_hash)?,
            AddressState::expected(answer, lock_hash, coinbases),
            "{address} against the node's answer at height {}",
            capture.tip.height.value()
        );
    }
    Ok(paid)
}

/// Whether the blocks from the fork up are rolled back or applied again.
#[derive(Clone, Copy)]
enum Replayed {
    RolledBack,
    Reapplied,
}

/// Checks every outpoint that a post-quantum input spends from the fork up,
/// and returns how many there are.
///
/// Rolled back, a coin created below the fork is unspent again and one
/// created above it does not exist. Reapplied, each is spent by its
/// post-quantum input again.
fn assert_post_quantum_spends(
    wallet: &RocksDbWalletStore,
    chain: &Nu8Chain,
    fork: BlockHeight,
    replayed: Replayed,
) -> TestResult<usize> {
    let created_at = transaction_heights(chain);
    let mut checked = 0;
    for height in chain.blocks.range(fork..).map(|(height, _)| *height) {
        for transaction in chain.fixture.oracles(height) {
            let spender = transaction.transaction_id;
            for (input_index, outpoint) in
                (0_u32..).zip(transaction.post_quantum_inputs.iter().copied())
            {
                let created = created_at
                    .get(&outpoint.transaction_id)
                    .ok_or("a post-quantum input spends an unknown transaction")?;
                let unspent = wallet.find_unspent_output(outpoint)?;
                let spent = wallet.find_spent_output(outpoint)?;
                checked += 1;
                match replayed {
                    Replayed::RolledBack => {
                        assert_eq!(unspent.is_some(), created.value() < fork.value());
                        assert!(spent.is_none(), "{outpoint:?} is not spent");
                    }
                    Replayed::Reapplied => {
                        assert!(unspent.is_none(), "{outpoint:?} is spent");
                        let spent = spent.ok_or("a reapplied spend is missing")?;
                        assert_eq!(spent.spent_at.transaction_id, spender);
                        assert_eq!(spent.input_kind, TransparentInputKind::PostQuantum);
                        assert_eq!(spent.input_index, input_index);
                    }
                }
            }
        }
    }
    Ok(checked)
}

/// The height of the block that mined each fixture transaction.
fn transaction_heights(chain: &Nu8Chain) -> HashMap<TransactionId, BlockHeight> {
    let mut heights = HashMap::new();
    for height in chain.blocks.keys() {
        for transaction in chain.fixture.oracles(*height) {
            heights.insert(transaction.transaction_id, *height);
        }
    }
    heights
}
