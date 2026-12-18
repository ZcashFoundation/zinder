//! Exercise the wire and raw read limits with the production page sizes.

use super::{Branch, HistoryBranches, HistoryStore, MAIN_TIP, deploy};
use eyre::{OptionExt as _, ensure};
use prost::Message as _;
use zinder_client::{BlockHeight, BlockHeightRange, ChainSnapshot, VisibleTipPin};
use zinder_core::{
    history::{CompactBlockWitness, HistoryVerificationError, verify_compact_scan},
    wire::encode_rpc_transaction_id_hex,
};
use zinder_ingest::RawBlobPolicy;
use zinder_proto::{
    MAX_COMPACT_WITNESS_PAGE_BYTES,
    v1::chain::{CompactBlockWitnessesRequest, chain_index_client::ChainIndexClient},
    wire::{decode_compact_witness, visible_tip_pin_message},
};

const SPEND_TXID: &str = "5f1982e7418b58e18d6539d3c2c0729e0745081b9f0ca26576ea99197dd21f5b";

pub(in super::super) async fn dense_witness_pages_bind_a_v6_sapling_spend<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::dense()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::All).await?;
    let index = deployment.connect()?;
    let snapshot = ChainSnapshot::capture(&index).await?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(4), BlockHeight::new(26));
    let witnesses = cold_pages(&chain, deployment.endpoint(), snapshot.chain_epoch().pin()).await?;
    let scan = snapshot.authenticated_scan(range, &anchor).await?;
    assert_eq!(scan.blocks().len(), range.into_iter().count());
    for (height, block) in range.into_iter().zip(scan.blocks()) {
        assert_eq!(block.height(), height);
        assert_eq!(
            block.block_hash(),
            chain.block_id(Branch::Main, height)?.hash
        );
    }

    let proof = snapshot
        .history_proof(anchor.block(), &[BlockHeight::new(3), range.end])
        .await?;
    let verify = |blocks: &[_]| {
        verify_compact_scan(
            chain.activations(),
            anchor.block(),
            &proof,
            blocks,
            &witnesses,
        )
    };
    verify(scan.blocks())?;
    let raw = &chain.block(Branch::Main, range.end)?.raw_block_bytes;
    let decoded = zinder_source::decode::decode_block(raw)?;
    assert_eq!(
        decoded.transactions()[1].version(),
        zinder_core::TransactionVersion::V6
    );
    let mut blocks = scan.blocks().to_vec();
    let last = blocks.last_mut().ok_or_eyre("empty scan")?;
    let mut parts = last.clone().into_parts();
    let spend = parts
        .transactions
        .iter_mut()
        .find(|tx| tx.index == 1)
        .ok_or_eyre("missing Testnet spend")?;
    assert_eq!(
        encode_rpc_transaction_id_hex(spend.transaction_id),
        SPEND_TXID
    );
    assert_eq!(spend.data.sapling_spends.len(), 1);
    spend.data.sapling_spends[0].nullifier[0] ^= 1;
    *last = zinder_client::CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        parts.transactions,
        parts.chain_metadata,
    )?;
    assert_eq!(
        verify(&blocks),
        Err(HistoryVerificationError::InvalidCompactBlock { height: range.end })
    );
    deployment.shut_down().await
}

async fn cold_pages(
    chain: &HistoryBranches,
    endpoint: &str,
    pin: VisibleTipPin,
) -> eyre::Result<Vec<CompactBlockWitness>> {
    let mut client = ChainIndexClient::connect(endpoint.to_owned()).await?;
    let tip = visible_tip_pin_message(pin);
    let mut witnesses = Vec::new();
    let mut start = 4;
    for last in [4, 23, 26] {
        let request = CompactBlockWitnessesRequest {
            start_height: start,
            end_height: 26,
            at_visible_tip: Some(tip.clone()),
        };
        let page = client.compact_block_witnesses(request).await?.into_inner();
        ensure!(page.encoded_len() <= MAX_COMPACT_WITNESS_PAGE_BYTES);
        let epoch = page
            .chain_view
            .and_then(|view| view.chain_epoch)
            .ok_or_eyre("missing page epoch")?;
        assert_eq!(epoch.visible_tip.as_ref(), Some(&tip));
        assert_eq!(
            page.witnesses.iter().map(|w| w.height).collect::<Vec<_>>(),
            (start..=last).collect::<Vec<_>>()
        );
        witnesses.extend(page.witnesses.into_iter().map(decode_compact_witness));
        start = last + 1;
    }
    // V4 reveals the full transactions. Later blocks have short openings
    // but their 1.9 MB inputs exhaust the raw read budget before height 24.
    ensure!(
        witnesses[0].transactions.len() + witnesses[1].transactions.len()
            > MAX_COMPACT_WITNESS_PAGE_BYTES
    );
    ensure!(
        witnesses[2..]
            .iter()
            .map(|w| w.transactions.len())
            .sum::<usize>()
            < 16 * 1024
    );
    // Height 5 was cached while filling the first page. The second page
    // fetches the blocks at 6 through 23 from storage.
    let raw_bytes = |last| {
        chain
            .blocks_through(Branch::Main, BlockHeight::new(last))
            .filter(|block| block.height.value() >= 6)
            .map(|block| block.raw_block_bytes.len())
            .sum::<usize>()
    };
    assert!(raw_bytes(23) <= 32 * 1024 * 1024);
    assert!(raw_bytes(24) > 32 * 1024 * 1024);
    Ok(witnesses)
}

pub(in super::super) async fn scans_handle_pin_expiry_between_witness_pages<S: HistoryStore>()
-> eyre::Result<()> {
    use zinder_client::{ChainIndex, IndexerError};
    let chain = HistoryBranches::dense()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::All).await?;
    let calls = deployment.witness_calls();
    let index = deployment.connect()?;
    let snapshot = ChainSnapshot::capture(&index).await?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(4), BlockHeight::new(26));

    let complete = snapshot.authenticated_scan(range, &anchor).await?;
    assert_eq!(calls.take_counts(), (1, 3));
    assert_eq!(
        complete
            .blocks()
            .iter()
            .map(zinder_client::CompactBlock::height)
            .collect::<Vec<_>>(),
        range.into_iter().collect::<Vec<_>>()
    );

    // Warm openings avoid the raw read limit, but the two V4 transactions
    // still require separate pages. A caller's pin must never be replaced.
    calls.expire_second_page();
    assert!(matches!(
        snapshot.authenticated_scan(range, &anchor).await,
        Err(IndexerError::ChainEpochPinUnavailable)
    ));
    assert_eq!(calls.take_counts(), (1, 2));

    // An implicit pin permits one restart, including the boundary proof.
    calls.expire_second_page();
    let retried = index.authenticated_scan(range, &anchor, None).await?;
    assert_eq!(calls.take_counts(), (2, 4));
    assert_eq!(retried, complete);
    deployment.shut_down().await
}
