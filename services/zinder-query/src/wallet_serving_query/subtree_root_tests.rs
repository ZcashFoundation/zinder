use std::{error::Error, num::NonZeroU32, sync::Arc};

use zinder_core::{
    BlockHeight, BlockId, CommitmentTreeFrontiers, CompactBlockArtifact, CompactChainMetadata,
    Network, SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex,
    SubtreeRootRange,
};
use zinder_store::CanonicalBuildSubtreeRoot;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, WalletServingStoreFixture,
    completed_subtree_frontier, sample_regtest_upgrade_activations,
};

use crate::{
    QueryError, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair, observed_canonical_reader::ObservedCanonicalReader,
};

#[tokio::test]
async fn subtree_page_keeps_its_verified_pair_through_an_append() -> Result<(), Box<dyn Error>> {
    let root_hash = SubtreeRootHash::from_bytes([1; 32]);
    let (mut writer, chain) = writer_with_sapling_root(root_hash)?;
    let opening = writer.canonical_primary()?.chain_epoch()?;
    writer.append_live_block(&chain)?;
    let ObservedPair {
        _store: _validated_store,
        reader: validated_reader,
        pair: validated_pair,
    } = ObservedPair::open(&mut writer)?;
    let validated = validated_pair.chain_epoch();
    let released = Arc::downgrade(&validated_pair);
    let slot = WalletServingPairSlot::new(validated_pair);
    let query = WalletServingQuery::from_serving_pair_slot(slot.clone());
    writer.append_live_block(&chain)?;
    let ObservedPair {
        _store: _latest_store,
        pair: latest_pair,
        ..
    } = ObservedPair::open(&mut writer)?;
    let latest = latest_pair.chain_epoch();
    validated_reader.after_next_header_read(move || slot.publish_for_test(latest_pair));

    let range = SubtreeRootRange::new(
        ShieldedProtocol::Sapling,
        SubtreeRootIndex::new(0),
        NonZeroU32::MIN,
    );
    let page = query.subtree_roots_on_branch(range, opening).await?;
    assert_eq!(query.current_chain_epoch(), Some(latest));
    assert_eq!(page.chain_epoch, validated);
    assert_eq!(page.subtree_roots.len(), 1);
    assert_eq!(page.subtree_roots[0].root_hash, root_hash);
    assert_eq!(
        validated_reader.reads(),
        2,
        "the header and page use the same reader"
    );
    assert!(
        released.upgrade().is_none(),
        "a ready page must release its pair"
    );
    assert!(matches!(
        query.subtree_roots(range, Some(validated.id)).await,
        Err(QueryError::ChainEpochPinUnavailable { .. })
    ));
    Ok(())
}

fn writer_with_sapling_root(
    root_hash: SubtreeRootHash,
) -> Result<(CanonicalWriterFixture, ChainFixture), Box<dyn Error>> {
    let protocol = ShieldedProtocol::Sapling;
    let completing_height = BlockHeight::new(1);
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: SUBTREE_LEAF_COUNT,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    };
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut rooted_chain = chain.clone();
    for block in chain.blocks() {
        rooted_chain = rooted_chain.with_compact_block_artifact(CompactBlockArtifact::empty(
            BlockId::new(block.height, block.hash),
            if block.height == completing_height {
                chain.network().genesis_hash()
            } else {
                block.parent_hash
            },
            block.block_time_seconds,
            metadata,
        ));
    }
    let rooted_chain = rooted_chain.with_commitment_tree_frontiers_at(
        completing_height,
        CommitmentTreeFrontiers::from_validated_parts(
            Some(completed_subtree_frontier(protocol)?),
            None,
            None,
        )?,
    );
    let baseline = CanonicalBaseline::new(&rooted_chain)
        .through(completing_height)
        .with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol,
            subtree_index: SubtreeRootIndex::new(0),
            root_hash,
            completing_block_height: completing_height,
        });
    let writer = CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    Ok((writer, rooted_chain))
}

struct ObservedPair {
    _store: WalletServingStoreFixture,
    reader: Arc<ObservedCanonicalReader>,
    pair: Arc<WalletServingReadPair>,
}

impl ObservedPair {
    fn open(writer: &mut CanonicalWriterFixture) -> Result<Self, Box<dyn Error>> {
        let mut store = writer.serving_store_fixture()?;
        let (canonical, wallet) = store.take_readers()?;
        let reader = Arc::new(ObservedCanonicalReader::new(RocksDbCanonicalReader::new(
            canonical,
        )?));
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::<ObservedCanonicalReader>::clone(&reader),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok(Self {
            _store: store,
            reader,
            pair,
        })
    }
}
