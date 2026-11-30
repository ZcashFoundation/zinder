use eyre::{ensure, eyre};
use zinder_core::{BlockHeight, wire::encode_rpc_block_hash_hex};
use zinder_proto::compat::lightwalletd;
use zinder_query::{
    WalletQueryApi as _, latest_tree_state_checkpoint_response, tree_state_at_response,
};

use super::{
    fixture::{
        CompatListener, IRONWOOD_ACTIVATION_HEIGHT, ORCHARD_ACTIVATION_HEIGHT, TIP_HEIGHT,
        block_id_at, block_range, collect_stream, scanner_activations, scanner_chain, serve,
    },
    raw_wire::legacy_tree_size,
};

/// Heights that probe every kind of tree-state read.
///
/// They cover a stored checkpoint (100, 200, and the tip), the blocks on either
/// side of one (99 and 101, 199 and 201), a height between sparse checkpoints
/// (150), the last settled block and the first live-tail block (190 and 191),
/// the end of a wallet's first 64-block prefetch chunk (63, 64, and 65, as
/// `zinder-bench`'s Slipstream model reads them), and each pool's activation
/// boundary.
const PROBE_HEIGHTS: [u32; 21] = [
    19, 20, 21, 59, 60, 61, 63, 64, 65, 99, 100, 101, 150, 189, 190, 191, 199, 200, 201, 204,
    TIP_HEIGHT,
];

/// The serialized empty commitment tree: no left leaf, no right leaf, and no
/// parents.
const EMPTY_TREE_HEX: &str = "000000";

/// `GetTreeState` answers the height it was asked for.
///
/// Slipstream discards a `GetTreeState` answer whose height differs from the
/// request, and its scanner panics on a height mismatch
/// (`slipstream@245a2d2:core/src/anchor.rs:105-135`).
#[tokio::test]
async fn tree_state_height_equals_the_requested_height_at_every_kind_of_read() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 190)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    for height in PROBE_HEIGHTS {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre!("fixture chain has no block at {height}"))?;
        let expected_hash = encode_rpc_block_hash_hex(block.hash);

        let by_height = client
            .get_tree_state(block_id_at(height))
            .await?
            .into_inner();
        assert_eq!(by_height.height, u64::from(height), "by height {height}");
        assert_eq!(by_height.hash, expected_hash, "hash at height {height}");

        let mut rpc_order_hash = block.hash.as_bytes();
        rpc_order_hash.reverse();
        let by_hash = client
            .get_tree_state(lightwalletd::BlockId {
                height: 0,
                hash: rpc_order_hash.to_vec(),
            })
            .await?
            .into_inner();
        assert_eq!(by_hash.height, u64::from(height), "by hash at {height}");
        assert_eq!(by_hash, by_height, "selectors disagree at {height}");
    }
    Ok(())
}

/// A pool active at its activation block serializes an empty tree, not an empty string.
///
/// zingolib and Edge read an empty tree string at or after a pool's activation
/// as "this server does not serve the pool" and fail with `TreeStateNotServed`
/// (`zingolib@846ae80:crates/pepper-sync/src/witness.rs:313-326`). The exact
/// activation block, before any note exists in the pool, is the edge case.
#[tokio::test]
async fn tree_state_serializes_an_empty_tree_for_a_pool_active_from_its_activation_block()
-> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    for (pool, activation_height) in [
        ("Orchard", ORCHARD_ACTIVATION_HEIGHT),
        ("Ironwood", IRONWOOD_ACTIVATION_HEIGHT),
    ] {
        let metadata = chain
            .block_at(BlockHeight::new(activation_height))
            .ok_or_else(|| eyre!("fixture chain has no {pool} activation block"))?
            .compact_block_artifact()
            .chain_metadata();
        let size_at_activation = if pool == "Orchard" {
            metadata.orchard_commitment_tree_size
        } else {
            metadata.ironwood_commitment_tree_size
        };
        ensure!(
            size_at_activation == 0,
            "the {pool} activation block must precede every {pool} note for this test"
        );
    }
    let served = serve(&chain, &activations, TIP_HEIGHT, 190)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    for height in PROBE_HEIGHTS {
        let tree_state = client
            .get_tree_state(block_id_at(height))
            .await?
            .into_inner();
        assert!(!tree_state.sapling_tree.is_empty(), "Sapling at {height}");
        assert_eq!(
            tree_state.orchard_tree.is_empty(),
            height < ORCHARD_ACTIVATION_HEIGHT,
            "Orchard tree {:?} at {height}",
            tree_state.orchard_tree
        );
        assert_eq!(
            tree_state.ironwood_tree.is_empty(),
            height < IRONWOOD_ACTIVATION_HEIGHT,
            "Ironwood tree {:?} at {height}",
            tree_state.ironwood_tree
        );
        if height == ORCHARD_ACTIVATION_HEIGHT {
            assert_eq!(tree_state.orchard_tree, EMPTY_TREE_HEX);
        }
        if height == IRONWOOD_ACTIVATION_HEIGHT {
            assert_eq!(tree_state.ironwood_tree, EMPTY_TREE_HEX);
        }
    }
    Ok(())
}

/// Native `TreeStateAtHeight` never omits an active pool.
///
/// Zallet replaces an absent pool with an empty frontier
/// (`zcash/wallet@32488c5554e5:backends/zinder/src/chain.rs:1583-1610`), so
/// native `TreeStateAtHeight` must never omit Orchard at or after NU5 or
/// Ironwood at or after NU6.3.
#[tokio::test]
async fn native_tree_state_never_omits_an_active_pool() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 190)?;

    for height in PROBE_HEIGHTS {
        let tree_state = served
            .query
            .tree_state_at(BlockHeight::new(height), None)
            .await?;
        assert_eq!(
            tree_state.frontiers.orchard_final_state.is_some(),
            height >= ORCHARD_ACTIVATION_HEIGHT,
            "Orchard frontier at {height}"
        );
        assert_eq!(
            tree_state.frontiers.ironwood_final_state.is_some(),
            height >= IRONWOOD_ACTIVATION_HEIGHT,
            "Ironwood frontier at {height}"
        );

        let response =
            tree_state_at_response(&served.query, BlockHeight::new(height), None).await?;
        assert_native_payload_pools(&response.payload_bytes, height)?;
    }

    let latest = latest_tree_state_checkpoint_response(&served.query, None).await?;
    assert_eq!(latest.height, TIP_HEIGHT);
    assert_native_payload_pools(&latest.payload_bytes, TIP_HEIGHT)?;
    Ok(())
}

fn assert_native_payload_pools(payload: &[u8], height: u32) -> eyre::Result<()> {
    let tree_state: serde_json::Value = serde_json::from_slice(payload)?;
    for (pool, activation_height) in [
        ("sapling", 1),
        ("orchard", ORCHARD_ACTIVATION_HEIGHT),
        ("ironwood", IRONWOOD_ACTIVATION_HEIGHT),
    ] {
        let final_state = tree_state
            .get(pool)
            .and_then(|entry| entry.get("commitments"))
            .and_then(|commitments| commitments.get("finalState"))
            .and_then(serde_json::Value::as_str);
        if height >= activation_height {
            let final_state =
                final_state.ok_or_else(|| eyre!("native payload omits {pool} at {height}"))?;
            ensure!(!final_state.is_empty(), "empty {pool} state at {height}");
        } else {
            ensure!(
                final_state.is_none(),
                "native payload carries {pool} before its activation at {height}"
            );
        }
    }
    Ok(())
}

/// Tree-state frontier sizes plus the next block's commitments equal `chainMetadata`.
///
/// librustzcash, Slipstream, zingolib, and Edge compute note positions from
/// per-pool counts and check every block against `chainMetadata`; a mismatch
/// is a continuity error (`librustzcash@84ce70bd:zcash_client_backend/src/scanning/compact.rs:718-815`).
///
/// For each pool, the `GetTreeState(H)` frontier size plus the commitments in
/// block `H + 1` must equal `GetBlockRange(H + 1).chainMetadata`, on heights
/// that cross Orchard activation, NU6.3, and NU7.
#[tokio::test]
async fn tree_state_plus_next_block_commitments_equal_chain_metadata_across_nu6_3_and_nu7()
-> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 190)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    let heights = [
        18, 19, 20, 58, 59, 60, 61, 62, 63, 64, 98, 99, 100, 101, 102, 150, 189, 190, 199, 200, 204,
    ];
    let mut crossed_ironwood_notes = false;
    for height in heights {
        let tree_state = client
            .get_tree_state(block_id_at(height))
            .await?
            .into_inner();
        let next_height = height + 1;
        let blocks = collect_stream(
            client
                .get_block_range(block_range(next_height, next_height))
                .await?
                .into_inner(),
        )
        .await?;
        let [next_block] = blocks.as_slice() else {
            return Err(eyre!("expected one block at {next_height}"));
        };
        assert_eq!(next_block.height, u64::from(next_height));
        assert_eq!(tree_state.height, u64::from(height));
        let metadata = next_block
            .chain_metadata
            .ok_or_else(|| eyre!("block {next_height} carries no chainMetadata"))?;

        let sapling_added: usize = next_block.vtx.iter().map(|tx| tx.outputs.len()).sum();
        let orchard_added: usize = next_block.vtx.iter().map(|tx| tx.actions.len()).sum();
        let ironwood_added: usize = next_block
            .vtx
            .iter()
            .map(|tx| tx.ironwood_actions.len())
            .sum();
        crossed_ironwood_notes |= ironwood_added > 0;

        for (pool, tree, added, reported) in [
            (
                "Sapling",
                &tree_state.sapling_tree,
                sapling_added,
                metadata.sapling_commitment_tree_size,
            ),
            (
                "Orchard",
                &tree_state.orchard_tree,
                orchard_added,
                metadata.orchard_commitment_tree_size,
            ),
            (
                "Ironwood",
                &tree_state.ironwood_tree,
                ironwood_added,
                metadata.ironwood_commitment_tree_size,
            ),
        ] {
            let frontier_size = if tree.is_empty() {
                0
            } else {
                legacy_tree_size(&hex::decode(tree)?)?
            };
            assert_eq!(
                frontier_size + u64::try_from(added)?,
                u64::from(reported),
                "{pool}: tree state at {height} plus block {next_height} commitments"
            );
        }
    }
    assert!(
        crossed_ironwood_notes,
        "the probed range must include Ironwood commitments, or the Ironwood check is vacuous"
    );
    Ok(())
}
