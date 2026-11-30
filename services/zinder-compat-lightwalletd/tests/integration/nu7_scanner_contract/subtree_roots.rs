use eyre::eyre;
use zinder_core::{
    BlockHeight, BlockId, CommitmentTreeFrontiers, CompactBlockArtifact, CompactChainMetadata,
    SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex,
};
use zinder_proto::compat::lightwalletd;
use zinder_store::CanonicalBuildSubtreeRoot;
use zinder_testkit::{CanonicalBaseline, ChainFixture, completed_subtree_frontier};

use super::fixture::{
    CompatListener, IRONWOOD_ACTIVATION_HEIGHT, TIP_HEIGHT, collect_stream, scanner_activations,
    scanner_chain, serve, serve_baseline,
};

const WIRE_POOLS: [(lightwalletd::ShieldedProtocol, ShieldedProtocol); 3] = [
    (
        lightwalletd::ShieldedProtocol::Sapling,
        ShieldedProtocol::Sapling,
    ),
    (
        lightwalletd::ShieldedProtocol::Orchard,
        ShieldedProtocol::Orchard,
    ),
    (
        lightwalletd::ShieldedProtocol::Ironwood,
        ShieldedProtocol::Ironwood,
    ),
];

/// A `startIndex` at the completed count ends `OK` and empty for every pool.
///
/// The default Slipstream engine fails a whole sync pass when the Ironwood
/// `GetSubtreeRoots` stream errors (`slipstream@15c6c773:core/src/grpc.rs:693-735`),
/// and asks for the roots after the last one it holds. A `startIndex` equal to
/// the completed count must end `OK` and empty, for every pool.
#[tokio::test]
async fn subtree_roots_at_the_completed_count_end_ok_and_empty_for_every_pool() -> eyre::Result<()>
{
    let activations = scanner_activations()?;
    let completing_height = BlockHeight::new(IRONWOOD_ACTIVATION_HEIGHT);
    let chain = ChainFixture::new(zinder_core::Network::ZcashRegtest)
        .extend_blocks(completing_height.value());
    let completing_block = chain
        .block_at(completing_height)
        .ok_or_else(|| eyre!("fixture chain has no completing block"))?
        .clone();
    let chain = chain
        .with_compact_block_artifact(CompactBlockArtifact::empty(
            BlockId::new(completing_block.height, completing_block.hash),
            completing_block.parent_hash,
            completing_block.block_time_seconds,
            CompactChainMetadata {
                sapling_commitment_tree_size: SUBTREE_LEAF_COUNT,
                orchard_commitment_tree_size: SUBTREE_LEAF_COUNT,
                ironwood_commitment_tree_size: SUBTREE_LEAF_COUNT,
            },
        ))
        .with_commitment_tree_frontiers_at(
            completing_height,
            CommitmentTreeFrontiers::from_validated_parts(
                Some(completed_subtree_frontier(ShieldedProtocol::Sapling)?),
                Some(completed_subtree_frontier(ShieldedProtocol::Orchard)?),
                Some(completed_subtree_frontier(ShieldedProtocol::Ironwood)?),
            )?,
        );
    let mut baseline = CanonicalBaseline::new(&chain);
    for (root_byte, (_, protocol)) in (0x31..).zip(WIRE_POOLS) {
        baseline = baseline.with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol,
            subtree_index: SubtreeRootIndex::new(0),
            root_hash: SubtreeRootHash::from_bytes([root_byte; 32]),
            completing_block_height: completing_height,
        });
    }
    let served = serve_baseline(&baseline, &activations)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    for ((wire_pool, _), root_byte) in WIRE_POOLS.into_iter().zip(0x31_u8..) {
        let request = |start_index| lightwalletd::GetSubtreeRootsArg {
            start_index,
            shielded_protocol: wire_pool as i32,
            max_entries: 0,
        };
        let completed =
            collect_stream(client.get_subtree_roots(request(0)).await?.into_inner()).await?;
        let [root] = completed.as_slice() else {
            return Err(eyre!("{wire_pool:?}: expected the one completed root"));
        };
        assert_eq!(root.root_hash, vec![root_byte; 32], "{wire_pool:?}");

        for start_index in [1, 2] {
            let roots = collect_stream(
                client
                    .get_subtree_roots(request(start_index))
                    .await?
                    .into_inner(),
            )
            .await?;
            assert!(
                roots.is_empty(),
                "{wire_pool:?}: startIndex {start_index} at or past the completed count must be empty, got {roots:?}"
            );
        }
    }
    Ok(())
}

/// With no completed subtree, `startIndex = 0` already equals the completed
/// count: a fresh wallet on a young pool must still get `OK` and nothing.
#[tokio::test]
async fn subtree_roots_of_a_pool_with_no_completed_subtree_end_ok_and_empty() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 150)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    for (wire_pool, _) in WIRE_POOLS {
        let mut stream = client
            .get_subtree_roots(lightwalletd::GetSubtreeRootsArg {
                start_index: 0,
                shielded_protocol: wire_pool as i32,
                max_entries: 0,
            })
            .await?
            .into_inner();
        // `message()` returns `Ok(None)` only when the stream ends with `OK`.
        assert!(stream.message().await?.is_none(), "{wire_pool:?}");
    }
    Ok(())
}
