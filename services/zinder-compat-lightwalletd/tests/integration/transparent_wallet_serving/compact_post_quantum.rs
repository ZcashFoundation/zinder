use eyre::{Result, eyre};
use tokio_stream::StreamExt as _;
use zinder_compat_lightwalletd::CanonicalReaderSlot;
use zinder_core::{
    BlockHeightRange, BlockId, CompactBlock, CompactTransaction, CompactTransactionData,
    PostQuantumOutput, wire::encode_internal_transaction_id,
};
use zinder_proto::compat::lightwalletd::{
    self, CompactTx, EncodedBlock, EncodedBlockFrame, EncodedBlockRange, EncodedUnaryBlocks,
    compact_tx_streamer_server::CompactTxStreamer as _,
};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, EncodedCompactBlockOutput,
    EncodedCompactBlockPayload, EncodedCompactBlockRangeRequest, HeightOrder, RawBlobRetention,
    RocksDbCanonicalSecondary, RocksDbResourceBudget, ShieldedProjectionSelection,
};
use zinder_testkit::Nu8RegtestChain;

use super::*;

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "Tests settled, live-tail, fresh-vs-sealed, nullifier, and preset behavior on the NU8 height-133 chain end-to-end."
)]
async fn nu8_height_133_serves_pq_compact_data_across_settled_live_tail_and_presets() -> Result<()>
{
    let chain = Nu8RegtestChain::load()?;
    let tip_height = chain.tip()?.height;
    assert_eq!(tip_height.value(), 133);

    // Build two stores from the identical chain:
    // - sealed: height 133 is settled inside ZSHRNG02 + ZSTSUP01
    // - live_tail: height 133 stays unsealed in ZSLVTL01 (settled at 131, reorg window = 2)
    let sealed_dir = tempfile::TempDir::new()?;
    let live_tail_dir = tempfile::TempDir::new()?;
    let sealed_path = sealed_dir.path().join("canonical");
    let live_tail_path = live_tail_dir.path().join("canonical");

    let sealed_store = publish_nu8_canonical(&chain, &sealed_path, tip_height).await?;
    let live_tail_store =
        publish_nu8_canonical(&chain, &live_tail_path, BlockHeight::new(131)).await?;

    let sealed_sec_dir = tempfile::TempDir::new()?;
    let sealed_lw_sec_dir = tempfile::TempDir::new()?;
    let live_tail_sec_dir = tempfile::TempDir::new()?;
    let live_tail_adapter_sec_dir = tempfile::TempDir::new()?;
    let open_secondary = |primary: &std::path::Path,
                          sec_dir: &std::path::Path|
     -> Result<RocksDbCanonicalSecondary> {
        Ok(
            RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
                primary,
                sec_dir,
                Network::ZcashRegtest,
                CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
                CanonicalReorgPolicy::new(2)?,
                RocksDbResourceBudget::for_local_tests(),
            )?,
        )
    };

    // Fresh-vs-sealed canonical CompactBlock comparison across every height (1..=133).
    let live_tail_secondary = open_secondary(&live_tail_path, live_tail_sec_dir.path())?;
    let sealed_secondary = open_secondary(&sealed_path, sealed_sec_dir.path())?;
    for h in 1..=tip_height.value() {
        let height = BlockHeight::new(h);
        let from_live = live_tail_secondary
            .compact_block_at(height)?
            .ok_or_else(|| eyre!("missing live-tail compact block at {h}"))?;
        let from_sealed = sealed_secondary
            .compact_block_at(height)?
            .ok_or_else(|| eyre!("missing sealed compact block at {h}"))?;
        assert_eq!(from_live, from_sealed, "fresh vs sealed mismatch at {h}");
    }

    // Height 133 CompactBlock includes the PQ-only non-coinbase transaction.
    let cb_133 = sealed_secondary
        .compact_block_at(tip_height)?
        .ok_or_else(|| eyre!("missing compact block 133"))?;
    let pq_only_tx = cb_133
        .transactions()
        .iter()
        .find(|tx| {
            tx.index > 0
                && (!tx.data.post_quantum_inputs.is_empty()
                    || !tx.data.post_quantum_outputs.is_empty())
        })
        .ok_or_else(|| eyre!("height 133 fixture must carry a non-coinbase PQ tx"))?;
    assert_eq!(pq_only_tx.data.transparent_inputs, Vec::new());
    assert_eq!(pq_only_tx.data.transparent_outputs, Vec::new());
    assert_eq!(pq_only_tx.data.sapling_spends, Vec::new());
    assert_eq!(pq_only_tx.data.sapling_outputs, Vec::new());
    assert_eq!(pq_only_tx.data.orchard_actions, Vec::new());
    assert_eq!(pq_only_tx.data.ironwood_actions, Vec::new());

    // DEFAULT_RANGE omits the PQ-only tx from BOTH ZSHRNG02 (sealed) and ZSLVTL01 (live tail)
    // while wire validation (which rejects has_empty_tx) passes.
    let range_133 = BlockHeightRange::inclusive(tip_height, tip_height);
    for (label, secondary) in [
        ("sealed", &sealed_secondary),
        ("live_tail", &live_tail_secondary),
    ] {
        let encoded_default = secondary
            .encoded_compact_block_range_up_to(
                EncodedCompactBlockRangeRequest {
                    range: range_133,
                    order: HeightOrder::Ascending,
                    selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                    include_transparent: false,
                    include_pq_transparent: false,
                    output: EncodedCompactBlockOutput::Blocks,
                    max_bytes: usize::MAX,
                    enforce_wire_fee_limit: true,
                },
                None,
            )?
            .ok_or_else(|| eyre!("missing default encoded range for {label}"))?;
        let EncodedCompactBlockPayload::Blocks(frames) = encoded_default.payload else {
            return Err(eyre!("expected single blocks payload for {label}"));
        };
        assert_eq!(frames.len(), 1);
        let decoded = lightwalletd::CompactBlock::decode(frames[0].payload())?;
        assert!(
            decoded.vtx.iter().all(|tx| {
                !tx.vin.is_empty()
                    || !tx.vout.is_empty()
                    || !tx.spends.is_empty()
                    || !tx.outputs.is_empty()
                    || !tx.actions.is_empty()
                    || !tx.ironwood_actions.is_empty()
                    || !tx.pq_vin.is_empty()
                    || !tx.pq_vout.is_empty()
            }),
            "{label} DEFAULT_RANGE has_empty_tx"
        );
        assert!(
            decoded.vtx.iter().all(|tx| tx.index != pq_only_tx.index
                && tx.pq_vin.is_empty()
                && tx.pq_vout.is_empty()),
            "{label} DEFAULT_RANGE must omit height 133 PQ-only tx"
        );
    }

    // Exercise both RocksDB settled and live-tail through LightwalletdGrpcAdapter
    // (wallet preset + light-wallet preset).
    let light_wallet_canonical = open_secondary(&sealed_path, sealed_lw_sec_dir.path())?;
    let mut wallet_fixture = WalletServingStoreFixture::from_published_canonical(
        sealed_dir,
        &sealed_path,
        sealed_store,
        chain.activations(),
    )?;
    let (wallet_canonical, wallet_reader) = wallet_fixture.take_readers()?;
    let wallet_query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
        Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(wallet_canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet_reader)),
        )?),
    ));
    let wallet_adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(wallet_query)?;
    let light_wallet_adapter = crate::common::light_wallet_adapter(CanonicalReaderSlot::new(
        Arc::new(RocksDbCanonicalReader::new(light_wallet_canonical)?),
    ))?;
    let live_tail_adapter_sec = open_secondary(&live_tail_path, live_tail_adapter_sec_dir.path())?;
    let live_tail_adapter = crate::common::light_wallet_adapter(CanonicalReaderSlot::new(
        Arc::new(RocksDbCanonicalReader::new(live_tail_adapter_sec)?),
    ))?;

    // Both wallet and light-wallet presets set pq_compact_support = true,
    // independently of pq_transparent_support.
    let wallet_info = wallet_adapter
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert!(wallet_info.pq_transparent_support);
    assert!(wallet_info.pq_compact_support);

    let light_wallet_info = light_wallet_adapter
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert!(!light_wallet_info.pq_transparent_support);
    assert!(light_wallet_info.pq_compact_support);

    for adapter_kind in [&light_wallet_adapter, &live_tail_adapter] {
        assert_height_133_compact_rpc_behavior(adapter_kind, &cb_133, pq_only_tx).await?;
    }
    assert_height_133_compact_rpc_behavior(&wallet_adapter, &cb_133, pq_only_tx).await?;

    // Check GetEncodedBlock(133) + GetEncodedBlockRange([PQ_TRANSPARENT]) match decoded responses,
    // including mixed legacy+PQ outpoint indexing (n + j even when vout is filtered out).
    assert_encoded_matches_standard(&wallet_adapter, tip_height.value()).await?;
    assert_encoded_matches_standard(&live_tail_adapter, tip_height.value()).await?;

    // Also verify mixed legacy + PQ block: CompactPqTxOut.index == n + j even when !TRANSPARENT.
    assert_mixed_legacy_and_pq_outpoint_index(chain.activations()).await?;

    // Without NU8 there is no post-quantum data, so the same requests succeed
    // with empty post-quantum fields.
    assert_chain_without_nu8_serves_empty_pq_fields().await?;

    drop(live_tail_store);
    Ok(())
}

fn pq_range_request(start: u64, end: u64, pool_types: Vec<i32>) -> lightwalletd::BlockRange {
    lightwalletd::BlockRange {
        start: Some(lightwalletd::BlockId {
            height: start,
            hash: Vec::new(),
        }),
        end: Some(lightwalletd::BlockId {
            height: end,
            hash: Vec::new(),
        }),
        pool_types,
    }
}

async fn assert_height_133_compact_rpc_behavior<A>(
    adapter: &A,
    cb_133: &CompactBlock,
    pq_only_tx: &CompactTransaction,
) -> Result<()>
where
    A: CompactTxStreamer + Sync,
{
    let block_133 = adapter
        .get_block(Request::new(lightwalletd::BlockId {
            height: 133,
            hash: Vec::new(),
        }))
        .await?
        .into_inner();
    assert_eq!(block_133.vtx.len(), cb_133.transactions().len());
    for (wire_tx, dom_tx) in block_133.vtx.iter().zip(cb_133.transactions()) {
        assert_eq!(wire_tx.index, dom_tx.index);
        assert_eq!(
            wire_tx.txid,
            encode_internal_transaction_id(dom_tx.transaction_id)
        );
        assert_eq!(wire_tx.vin.len(), dom_tx.data.transparent_inputs.len());
        assert_eq!(wire_tx.vout.len(), dom_tx.data.transparent_outputs.len());
        assert_eq!(wire_tx.pq_vin.len(), dom_tx.data.post_quantum_inputs.len());
        assert_eq!(
            wire_tx.pq_vout.len(),
            dom_tx.data.post_quantum_outputs.len()
        );
    }
    let found_pq = block_133
        .vtx
        .iter()
        .find(|tx| tx.index == pq_only_tx.index)
        .ok_or_else(|| eyre!("GetBlock(133) missing PQ-only tx"))?;
    assert!(!found_pq.pq_vin.is_empty() || !found_pq.pq_vout.is_empty());

    let pq_range_133 = adapter
        .get_block_range(Request::new(pq_range_request(
            133,
            133,
            vec![lightwalletd::PoolType::PqTransparent as i32],
        )))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(pq_range_133.len(), 1);
    assert!(
        pq_range_133[0]
            .vtx
            .iter()
            .any(|tx| tx.index == pq_only_tx.index)
    );
    assert!(
        pq_range_133[0]
            .vtx
            .iter()
            .all(|tx| tx.vin.is_empty() && tx.vout.is_empty())
    );

    let legacy_range_133 = adapter
        .get_block_range(Request::new(pq_range_request(
            133,
            133,
            vec![lightwalletd::PoolType::Transparent as i32],
        )))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(legacy_range_133.len(), 1);
    assert!(
        legacy_range_133[0]
            .vtx
            .iter()
            .all(|tx| tx.index != pq_only_tx.index
                && tx.pq_vin.is_empty()
                && tx.pq_vout.is_empty())
    );
    assert_height_133_nullifier_behavior(adapter, cb_133, pq_only_tx).await
}

async fn assert_height_133_nullifier_behavior<A>(
    adapter: &A,
    cb_133: &CompactBlock,
    pq_only_tx: &CompactTransaction,
) -> Result<()>
where
    A: CompactTxStreamer + Sync,
{
    let nf_133 = adapter
        .get_block_nullifiers(Request::new(lightwalletd::BlockId {
            height: 133,
            hash: Vec::new(),
        }))
        .await?
        .into_inner();
    assert_eq!(nf_133.vtx.len(), cb_133.transactions().len());
    let nf_pq_shell = nf_133
        .vtx
        .iter()
        .find(|tx| tx.index == pq_only_tx.index)
        .ok_or_else(|| eyre!("GetBlockNullifiers(133) missing PQ-only shell"))?;
    assert_eq!(
        nf_pq_shell.txid,
        encode_internal_transaction_id(pq_only_tx.transaction_id)
    );
    assert_eq!(nf_pq_shell.vin, Vec::new());
    assert_eq!(nf_pq_shell.vout, Vec::new());
    assert_eq!(nf_pq_shell.pq_vin, Vec::new());
    assert_eq!(nf_pq_shell.pq_vout, Vec::new());

    let nf_range = adapter
        .get_block_range_nullifiers(Request::new(pq_range_request(
            1,
            133,
            vec![lightwalletd::PoolType::PqTransparent as i32],
        )))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    let default_nf_range = adapter
        .get_block_range_nullifiers(Request::new(pq_range_request(1, 133, Vec::new())))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(nf_range, default_nf_range);
    Ok(())
}

async fn assert_encoded_matches_standard<A>(adapter: &A, height: u32) -> Result<()>
where
    A: CompactTxStreamer + EncodedBlockRange + EncodedUnaryBlocks + Sync,
{
    let standard_block = adapter
        .get_block(Request::new(lightwalletd::BlockId {
            height: u64::from(height),
            hash: Vec::new(),
        }))
        .await?
        .into_inner();
    let encoded_block: EncodedBlock = adapter
        .get_encoded_block(Request::new(lightwalletd::BlockId {
            height: u64::from(height),
            hash: Vec::new(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        lightwalletd::CompactBlock::decode(encoded_block.payload())?,
        standard_block
    );

    let req = lightwalletd::BlockRange {
        start: Some(lightwalletd::BlockId {
            height: 1,
            hash: Vec::new(),
        }),
        end: Some(lightwalletd::BlockId {
            height: u64::from(height),
            hash: Vec::new(),
        }),
        pool_types: vec![lightwalletd::PoolType::PqTransparent as i32],
    };
    let standard_range = adapter
        .get_block_range(Request::new(req.clone()))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    let encoded_range = adapter
        .get_encoded_block_range(Request::new(req.clone()))
        .await?
        .into_inner()
        .collect::<Result<Vec<EncodedBlock>, _>>()
        .await?;
    let decoded_from_encoded = encoded_range
        .iter()
        .map(|blk| lightwalletd::CompactBlock::decode(blk.payload()))
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(decoded_from_encoded, standard_range);

    let frames: Vec<EncodedBlockFrame> = adapter
        .get_encoded_block_range_frames(Request::new(req))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_ne!(frames, Vec::new());
    Ok(())
}

fn single_block_wallet_adapter(
    chain: &ChainFixture,
    activations: &NetworkUpgradeActivations,
) -> Result<(
    LightwalletdGrpcAdapter<WalletServingQuery<()>>,
    WalletServingStoreFixture,
)> {
    let mut fixture = WalletServingStoreFixture::from_chain(chain, activations)?;
    let (canonical, wallet) = fixture.take_readers()?;
    let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(
        WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?,
    )));
    Ok((
        LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?,
        fixture,
    ))
}

async fn assert_mixed_legacy_and_pq_outpoint_index(
    nu8_activations: &NetworkUpgradeActivations,
) -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(1);
    let b1 = chain.blocks()[0].clone();
    let default_cb = b1.compact_block_artifact();
    let txid = TransactionId::from_bytes([0x55; 32]);
    let mut rows = FixtureTransactionRows::coinbase(txid, b1.height, b1.hash, vec![0x01]);
    rows.facts.public_facts.version = zinder_core::TransactionVersion::V7;
    rows.facts.transparent_outputs = vec![
        zinder_core::TransparentOutputFact::script(0, 1_000, vec![0x51]),
        zinder_core::TransparentOutputFact::script(1, 2_000, vec![0x52]),
        zinder_core::TransparentOutputFact::post_quantum(2, 3_000, 0, 1, [0x61; 32]),
        zinder_core::TransparentOutputFact::post_quantum(3, 4_000, 0, 1, [0x62; 32]),
    ];
    let mixed_cb = CompactBlock::new(
        BlockId::new(b1.height, b1.hash),
        Network::ZcashRegtest.genesis_hash(),
        b1.block_time_seconds,
        vec![CompactTransaction {
            index: 0,
            transaction_id: txid,
            data: CompactTransactionData {
                fee_zat: None,
                transparent_inputs: Vec::new(),
                transparent_outputs: vec![
                    zinder_core::CompactTransparentOutput {
                        value_zat: 1_000,
                        script_pub_key: vec![0x51],
                    },
                    zinder_core::CompactTransparentOutput {
                        value_zat: 2_000,
                        script_pub_key: vec![0x52],
                    },
                ],
                post_quantum_inputs: Vec::new(),
                post_quantum_outputs: vec![
                    PostQuantumOutput {
                        value_zat: 3_000,
                        format: 0,
                        scheme: 1,
                        commitment: [0x61; 32],
                    },
                    PostQuantumOutput {
                        value_zat: 4_000,
                        format: 0,
                        scheme: 1,
                        commitment: [0x62; 32],
                    },
                ],
                ..CompactTransactionData::default()
            },
        }],
        default_cb.chain_metadata(),
    )?;
    let chain = chain
        .with_transaction_rows(rows)
        .with_compact_block_artifact(mixed_cb);
    let (adapter, _fixture) = single_block_wallet_adapter(&chain, nu8_activations)?;

    // With [PQ_TRANSPARENT] only, vout is omitted (script bytes skipped) while CompactPqTxOut.index
    // stays n + j = 2, 3!
    let blocks = adapter
        .get_block_range(Request::new(pq_range_request(
            1,
            1,
            vec![lightwalletd::PoolType::PqTransparent as i32],
        )))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].vtx.len(), 1);
    let tx: &CompactTx = &blocks[0].vtx[0];
    assert_eq!(tx.vout, Vec::new());
    assert_eq!(tx.pq_vout.len(), 2);
    assert_eq!(tx.pq_vout[0].index, 2);
    assert_eq!(tx.pq_vout[1].index, 3);
    Ok(())
}

async fn assert_chain_without_nu8_serves_empty_pq_fields() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(1);
    let block = chain.blocks()[0].clone();
    let transaction_id = TransactionId::from_bytes([0x71; 32]);
    let mut rows =
        FixtureTransactionRows::coinbase(transaction_id, block.height, block.hash, vec![0x01]);
    rows.facts.transparent_outputs = vec![zinder_core::TransparentOutputFact::script(
        0,
        5_000,
        vec![0x51],
    )];
    let compact_block = CompactBlock::new(
        BlockId::new(block.height, block.hash),
        Network::ZcashRegtest.genesis_hash(),
        block.block_time_seconds,
        vec![CompactTransaction {
            index: 0,
            transaction_id,
            data: CompactTransactionData {
                transparent_outputs: vec![zinder_core::CompactTransparentOutput {
                    value_zat: 5_000,
                    script_pub_key: vec![0x51],
                }],
                ..CompactTransactionData::default()
            },
        }],
        block.compact_block_artifact().chain_metadata(),
    )?;
    let chain = chain
        .with_transaction_rows(rows)
        .with_compact_block_artifact(compact_block);
    let (adapter, _fixture) =
        single_block_wallet_adapter(&chain, &sample_regtest_upgrade_activations())?;

    let lightd_info = adapter
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert!(lightd_info.pq_compact_support);
    assert!(!lightd_info.pq_transparent_support);

    let pq_transparent = lightwalletd::PoolType::PqTransparent as i32;
    let transparent = lightwalletd::PoolType::Transparent as i32;
    for (pool_types, transaction_count) in [
        (vec![pq_transparent], 0),
        (vec![transparent, pq_transparent], 1),
    ] {
        let blocks = adapter
            .get_block_range(Request::new(pq_range_request(1, 1, pool_types)))
            .await?
            .into_inner()
            .collect::<Result<Vec<_>, _>>()
            .await?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].vtx.len(), transaction_count);
        assert_no_pq_fields(&blocks[0]);
    }
    assert_encoded_matches_standard(&adapter, 1).await?;

    let served_block = adapter
        .get_block(Request::new(lightwalletd::BlockId {
            height: 1,
            hash: Vec::new(),
        }))
        .await?
        .into_inner();
    assert_eq!(served_block.vtx.len(), 1);
    assert_eq!(served_block.vtx[0].vout.len(), 1);
    assert_no_pq_fields(&served_block);
    Ok(())
}

fn assert_no_pq_fields(block: &lightwalletd::CompactBlock) {
    for transaction in &block.vtx {
        assert_eq!(transaction.pq_vin, Vec::new());
        assert_eq!(transaction.pq_vout, Vec::new());
    }
}
