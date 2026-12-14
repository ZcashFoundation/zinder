use zinder_core::wire::encode_internal_block_hash;

use super::{BlockId, CompactBlock, Network, Problem, block_hash, tip_hash};

#[test]
fn tip_rejects_an_unrepresentable_height_or_truncated_hash() {
    for tip in [
        BlockId {
            height: u64::from(u32::MAX) + 1,
            hash: vec![1; 32],
        },
        BlockId {
            height: 200,
            hash: vec![1; 31],
        },
    ] {
        assert!(matches!(
            tip_hash(Network::ZcashMainnet, &tip),
            Err(Problem::InvalidBlock)
        ));
    }
}

#[test]
fn a_genesis_tip_distinguishes_networks_with_the_same_bip70_name() {
    let genesis = Network::ZcashRegtest.genesis_hash();
    let tip = BlockId {
        height: 0,
        hash: encode_internal_block_hash(genesis).to_vec(),
    };
    assert_eq!(tip_hash(Network::ZcashRegtest, &tip).ok(), Some(genesis));
    assert!(matches!(
        tip_hash(Network::ZcashTestnet, &tip),
        Err(Problem::WrongNetwork)
    ));
}

#[test]
fn an_anchor_requires_the_requested_height_and_a_complete_hash() {
    let mut block = CompactBlock {
        height: 42,
        hash: vec![3; 32],
        ..CompactBlock::default()
    };
    assert!(matches!(block_hash(41, &block), Err(Problem::InvalidBlock)));
    block.hash.clear();
    assert!(matches!(block_hash(42, &block), Err(Problem::InvalidBlock)));
}
