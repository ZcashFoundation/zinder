//! Parallel final roots for blocks between checked tree-state checkpoints.

use std::sync::Arc;

use incrementalmerkletree::{Hashable, Level, Source};
use rayon::prelude::*;

use super::{
    CommitmentTreeSnapshot, FinalNoteCommitmentRoot, NOTE_COMMITMENT_TREE_DEPTH, PoolAccumulator,
    current_pool_root, orchard_root_bytes_in_rpc_order, sapling_root_bytes_in_rpc_order,
};

// Four roots share inversions while leaving enough tasks to occupy the hashing workers.
const ROOTS_PER_TASK: usize = 4;

pub(super) fn warm(snapshots: &[&CommitmentTreeSnapshot]) {
    let sapling = pending(snapshots.iter().filter_map(|s| s.sapling.as_ref()));
    let orchard = pending(
        snapshots
            .iter()
            .filter_map(|s| s.orchard.as_ref())
            .chain(snapshots.iter().filter_map(|s| s.ironwood.as_ref())),
    );
    if orchard.is_empty() && sapling.is_empty() {
        return;
    }
    rayon::join(
        || warm_pool_roots(&orchard, orchard_root_bytes_in_rpc_order),
        || warm_pool_roots(&sapling, sapling_root_bytes_in_rpc_order),
    );
}

fn pending<'a, N>(
    pools: impl Iterator<Item = &'a PoolAccumulator<N>>,
) -> Vec<&'a PoolAccumulator<N>> {
    let mut changed: Vec<_> = pools
        .filter(|pool| pool.seed_root.is_none() && pool.root.get().is_none())
        .collect();
    changed.dedup_by(|a, b| Arc::ptr_eq(&a.root, &b.root));
    changed
}

fn warm_pool_roots<N: Hashable + Clone + Sync>(
    pools: &[&PoolAccumulator<N>],
    encode: fn(&N) -> [u8; 32],
) {
    pools.par_chunks(ROOTS_PER_TASK).for_each(|chunk| {
        if chunk.len() > 1
            && let Some(roots) = batch_roots(chunk)
        {
            for (pool, root) in chunk.iter().zip(roots) {
                pool.root
                    .get_or_init(|| FinalNoteCommitmentRoot::from_bytes(encode(&root)));
            }
        } else {
            for pool in chunk {
                let _ = current_pool_root(pool, encode);
            }
        }
    });
}

fn batch_roots<N: Hashable + Clone>(pools: &[&PoolAccumulator<N>]) -> Option<Vec<N>> {
    let depth = Level::from(NOTE_COMMITMENT_TREE_DEPTH);
    let mut roots = Vec::with_capacity(pools.len());
    let mut paths = Vec::with_capacity(pools.len());
    for pool in pools {
        let frontier = pool.frontier.value()?;
        roots.push(frontier.leaf().clone());
        paths.push((frontier.ommers(), frontier.position().witness_addrs(depth)));
    }

    // Follow the same witness addresses as NonEmptyFrontier::root, hashing
    // independent pairs at one level together so the curve inversions can be shared.
    for level in Level::from(0).iter_to(depth) {
        let empty = N::empty_root(level);
        let pairs = paths
            .iter_mut()
            .zip(&roots)
            .map(|((ommers, path), root)| match path.next()?.1 {
                Source::Past(index) => Some((ommers.get(usize::from(index))?, root)),
                Source::Future => Some((root, &empty)),
            })
            .collect::<Option<Vec<_>>>()?;
        roots = N::combine_pairs(level, pairs);
    }
    Some(roots)
}
