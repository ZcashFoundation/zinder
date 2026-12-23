//! Public Mainnet headers anchor both old and mixed-format transaction lists.

use super::*;
use zinder_core::history::{CompactBlockWitness, CompactScanPlan, verify_compact_scan};
use zinder_ingest::{
    CommitmentTreeSizes, RawBlobPolicy, position_canonical_block, prepare_canonical_block,
};
use zinder_source::{SourceBlock, decode::compact_transaction_openings};

fn mainnet_anchor(height: u32, hash: &str) -> eyre::Result<HistoryAnchor> {
    let hash = zinder_core::wire::decode_internal_block_hash(&hex::decode(hash)?)?;
    Ok(HistoryAnchor::new(
        Network::ZcashMainnet,
        BlockId::new(BlockHeight::new(height), hash),
    )?)
}

fn compact_block(
    anchor: &HistoryAnchor,
    height: BlockHeight,
    raw: &[u8],
    sizes: &mut CommitmentTreeSizes,
) -> eyre::Result<crate::CompactBlock> {
    let source = SourceBlock::from_raw_block_bytes(Network::ZcashMainnet, height, raw.to_vec())?;
    let prepared = prepare_canonical_block(&source, &anchor.schedule, RawBlobPolicy::None)?;
    let block = position_canonical_block(prepared, sizes)?.compact_block;
    let pools = [
        crate::CompactPool::Sapling,
        crate::CompactPool::Orchard,
        crate::CompactPool::Ironwood,
    ];
    let mut wire = zinder_proto::wire::compact_block_message_for_pools(&block, &pools);
    for tx in &mut wire.transactions {
        if let Some(fields) = &mut tx.data {
            fields.fee_zat = None;
        }
    }
    Ok(zinder_proto::wire::compact_block_from_message(wire)?)
}

/// A version or bundle this release cannot read is not reported as wrong data.
fn refuse_newer_formats(
    witness: &CompactBlockWitness,
    check: impl Fn(CompactBlockWitness) -> Option<HistoryVerificationError>,
) -> eyre::Result<()> {
    let first = &witness.transactions[1488..];
    let mut newer = vec![(1488, 8)];
    if first.starts_with(b"\x07") {
        newer.push((1488 + 48, first[48] | 0b10_0000));
    } else if first.starts_with(b"\x04") {
        // V4 openings carry the raw transaction after a marker byte.
        return Ok(());
    }
    for (offset, byte) in newer {
        let mut altered = witness.clone();
        altered.transactions[offset] = byte;
        let error = check(altered).ok_or_else(|| eyre::eyre!("accepted byte {offset}"))?;
        assert_eq!(
            error,
            HistoryVerificationError::UnsupportedTransactionFormat {
                height: witness.height
            }
        );
        let error = invalid_proof(error);
        assert!(matches!(error, IndexerError::UnsupportedProofFormat { .. }));
        assert_eq!(error.retry_policy(), RetryPolicy::OperatorActionRequired);
        assert!(
            error
                .to_string()
                .contains(&witness.height.value().to_string())
        );
    }
    Ok(())
}

fn scan(
    anchor: &HistoryAnchor,
    proof: &HistoryProof,
    prior: BlockHeight,
    frontier: &'static [u8],
    inputs: [(&[u8], &[u8]); 2],
) -> eyre::Result<[CompactBlockWitness; 2]> {
    let heights = [prior, BlockHeight::new(prior.value() + 2)];
    let endpoints = anchor.verify(&heights, proof)?;
    let state = TreeStateArtifact::new(
        prior,
        endpoints[0].block_id().hash,
        endpoints[0].block_time(),
        frontier,
    );
    let predecessor = VerifiedTreeState::bind(state, endpoints[0].clone())?;
    let mut sizes = CommitmentTreeSizes {
        sapling: predecessor.sizes.sapling_commitment_tree_size,
        orchard: predecessor.sizes.orchard_commitment_tree_size,
        ironwood: predecessor.sizes.ironwood_commitment_tree_size,
    };
    let mut blocks = Vec::new();
    let mut witnesses = Vec::new();
    for (offset, (raw, leaf)) in inputs.into_iter().enumerate() {
        let height = BlockHeight::new(prior.value() + 1 + u32::try_from(offset)?);
        blocks.push(compact_block(anchor, height, raw, &mut sizes)?);
        let plan = CompactScanPlan::from_leaf(&anchor.schedule, height, leaf)?;
        let openings = if plan.needs_block() {
            compact_transaction_openings(raw)?
        } else {
            Vec::new()
        };
        witnesses.push(plan.witness(openings)?);
    }
    let check =
        |page: &[_]| verify_compact_scan(&anchor.schedule, anchor.block(), proof, &blocks, page);
    assert_eq!(check(&witnesses)?.as_slice(), endpoints);
    for i in 0..2 {
        let mut altered = witnesses.clone();
        if let Some(last) = altered[i].transactions.last_mut() {
            *last ^= 1;
            assert!(check(&altered).is_err());
        }
    }
    refuse_newer_formats(&witnesses[1], |witness| {
        let mut page = witnesses.clone();
        page[1] = witness;
        check(&page).err()
    })?;
    let [first, second] = witnesses
        .try_into()
        .map_err(|_| eyre::eyre!("expected two witnesses"))?;
    Ok([first, second])
}

#[test]
fn canopy_activation_and_a_full_v4_transaction_list() -> eyre::Result<()> {
    let anchor = mainnet_anchor(
        1_046_416,
        "2854d3194fcc24c930c323f4db170bff7c05de47d21ad57b13f9750100000000",
    )?;
    let bytes = include_bytes!("../../../tests/fixtures/history-proof/mainnet-canopy.bin");
    let mut proof = decode_history_proof(HistoryProofResponse::decode(&bytes[..])?.epochs)?;
    let [prior, activation, next] = [1_046_399, 1_046_400, 1_046_401].map(BlockHeight::new);
    for epoch in &mut proof.epochs {
        epoch
            .paths
            .retain(|p| [prior, activation, next].contains(&p.height));
    }
    let paths = &proof.epochs[1].paths;
    let [empty, active] = scan(
        &anchor,
        &proof,
        prior,
        include_bytes!("../../../tests/fixtures/history-proof/mainnet-pre-canopy.json"),
        [
            (
                include_bytes!("../../../tests/fixtures/history-proof/mainnet-1046400.dat"),
                &paths[0].leaf,
            ),
            (
                include_bytes!("../../../tests/fixtures/history-proof/mainnet-1046401.dat"),
                &paths[1].leaf,
            ),
        ],
    )?;
    assert_eq!(empty.transactions, [] as [u8; 0]);
    assert_eq!(active.transactions[1487], 47);
    Ok(())
}

#[test]
fn mixed_v4_and_v5_sapling_spends_and_the_first_sapling_to_orchard_transfer() -> eyre::Result<()> {
    let anchor = mainnet_anchor(
        1_687_120,
        "7605df9ee66f6cfb78e2ab05017f060dfa3892955a450fe4f0e1cf0000000000",
    )?;
    let bytes = include_bytes!("../../../tests/fixtures/history-proof/mainnet-nu5-scan.bin");
    let proof = decode_history_proof(HistoryProofResponse::decode(&bytes[..])?.epochs)?;
    let last = &proof.epochs[0].paths[1];
    // Block 1,687,105 has no shielded activity. Its frontier equals the activation frontier.
    let [mixed, orchard] = scan(
        &anchor,
        &proof,
        BlockHeight::new(1_687_105),
        include_bytes!("../../../tests/fixtures/history-proof/mainnet-nu5-activation.json"),
        [
            (
                include_bytes!("../../../tests/fixtures/history-proof/mainnet-1687106.dat"),
                &last.siblings[0],
            ),
            (
                include_bytes!("../../../tests/fixtures/history-proof/mainnet-1687107.dat"),
                &last.leaf,
            ),
        ],
    )?;
    assert_eq!(mixed.final_roots.len(), 32);
    assert_eq!(orchard.final_roots.len(), 64);
    Ok(())
}

#[test]
fn a_v7_coinbase_that_pays_ironwood() -> eyre::Result<()> {
    let anchor = mainnet_anchor(
        3_705_061,
        "a6b6a2d402a635ec21dfe9bffb1211181b82709064fa463234dbee0000000000",
    )?;
    let bytes = include_bytes!("../../../tests/fixtures/history-proof/mainnet-nu8-scan.bin");
    let mut proof = decode_history_proof(HistoryProofResponse::decode(&bytes[..])?.epochs)?;
    // The proof opens all three leaves. The scan proves only the page's ends.
    let empty = proof.epochs[0].paths.remove(1);
    let shielded = proof.epochs[0].paths[1].leaf.clone();
    assert_eq!(empty.height, BlockHeight::new(3_705_058));
    let raw = include_bytes!("../../../tests/fixtures/history-proof/mainnet-3705059.dat");
    let [unopened, opened] = scan(
        &anchor,
        &proof,
        BlockHeight::new(3_705_057),
        include_bytes!("../../../tests/fixtures/history-proof/mainnet-3705057.json"),
        [
            (
                include_bytes!("../../../tests/fixtures/history-proof/mainnet-3705058.dat"),
                &empty.leaf,
            ),
            (raw, &shielded),
        ],
    )?;
    assert_eq!(unopened.transactions, [] as [u8; 0]);
    let coinbase = &opened.transactions[1488..];
    assert!(coinbase.starts_with(b"\x07\x00\x00\x80\x20\xa3\x87\x87"));
    assert!(coinbase.starts_with(&raw[1488..1504]));
    // The coinbase has a coinbase bundle and no transparent bundle.
    assert_eq!(coinbase[48], 2);
    Ok(())
}
