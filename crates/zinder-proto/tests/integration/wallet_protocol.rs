#![allow(
    missing_docs,
    reason = "Integration test names describe the native protocol contract under test."
)]

use eyre::eyre;
use prost::Message;
use zinder_core::wire::{
    decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex, encode_rpc_block_hash_hex,
    encode_rpc_transaction_id_hex,
};
use zinder_core::{
    AuthDigest, BlockHash, BlockHeight, BlockId, ChainCoverage, CompactSaplingOutput,
    CompactSaplingSpend, CompactShieldedAction, CompactTransactionData, CompactTransparentInput,
    CompactTransparentOutput, DataClass, HistoryRetention, MempoolEntry, MempoolObservation,
    MempoolTransactionData, PostQuantumOutput, PostQuantumTransparentFacts, RawTransactionBytes,
    TransactionId, TransparentInputKind, TransparentLock, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentUnspentOutput, UnixTimestampMillis,
};
use zinder_proto::capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V1;
use zinder_proto::v1::{chain, ingest, ops, wallet};
use zinder_proto::wire::{
    WalletWireDecodeError, chain_coverage_from_message, chain_coverage_message, encode_data_class,
    encode_history_retention, outpoint_message,
    transparent_outpoint_spend_status_entry_from_message,
    transparent_outpoint_spend_status_entry_message, transparent_unspent_output_from_message,
    transparent_unspent_output_message,
};

#[test]
fn chain_epoch_round_trips_through_prost() -> eyre::Result<()> {
    let chain_epoch = synthetic_chain_epoch();
    let decoded_chain_epoch = round_trip(&chain_epoch)?;

    assert_eq!(decoded_chain_epoch.chain_epoch_id, 7);
    assert_eq!(decoded_chain_epoch.network_name, "zcash-regtest");
    let visible_tip = decoded_chain_epoch
        .visible_tip
        .ok_or_else(|| eyre!("visible_tip missing"))?;
    let settled_tip = decoded_chain_epoch
        .settled_tip
        .ok_or_else(|| eyre!("settled_tip missing"))?;
    assert_eq!(visible_tip.height, 42);
    assert_eq!(visible_tip.hash, "11".repeat(32));
    assert_eq!(settled_tip.height, 40);
    assert_eq!(settled_tip.hash, "22".repeat(32));
    assert_eq!(decoded_chain_epoch.ironwood_commitment_tree_size, 99);

    Ok(())
}

#[test]
fn chain_view_round_trips_through_prost() -> eyre::Result<()> {
    let chain_view = chain::ChainView {
        coverage: None,
        chain_epoch: Some(synthetic_chain_epoch()),
        materialized_tip: Some(chain::MaterializedTip {
            tip: Some(chain::BlockTip {
                height: 41,
                hash: "33".repeat(32),
            }),
            block_time_unix_seconds: 1_774_670_000,
        }),
        upstream_tip: Some(chain::UpstreamTip {
            committed_height: Some(42),
            estimated_height: Some(44),
        }),
        materialized_views: Some(chain::MaterializedViewStatus {
            health: chain::MaterializedViewHealth::CatchingUp as i32,
            indexed_height: 41,
            lag_blocks: 1,
            observed_at_millis: 1_774_670_400_000,
        }),
        freshness: None,
    };
    let decoded = round_trip(&chain_view)?;

    assert!(decoded.chain_epoch.is_some());
    let materialized_tip = decoded
        .materialized_tip
        .ok_or_else(|| eyre!("materialized_tip missing"))?;
    assert_eq!(
        materialized_tip
            .tip
            .ok_or_else(|| eyre!("materialized tip missing"))?
            .height,
        41
    );
    let upstream_tip = decoded
        .upstream_tip
        .ok_or_else(|| eyre!("upstream_tip missing"))?;
    assert_eq!(upstream_tip.committed_height, Some(42));
    assert_eq!(upstream_tip.estimated_height, Some(44));
    assert_eq!(
        decoded
            .materialized_views
            .ok_or_else(|| eyre!("materialized-view status missing"))?
            .indexed_height,
        41
    );

    Ok(())
}

#[test]
fn chain_coverage_round_trips_through_prost_and_its_domain_mapping() -> eyre::Result<()> {
    let sealed_tip = BlockId::new(BlockHeight::new(4_096), BlockHash::from_bytes([0x44; 32]));
    let coverage = ChainCoverage::new(BlockHeight::new(1), Some(sealed_tip))
        .with_class(DataClass::CompactBlocks, BlockHeight::new(1))
        .with_class(DataClass::PostQuantumData, BlockHeight::new(3_000))
        .with_visible_event_floor(9)
        .with_settled_event_floor(9);
    let chain_view = chain::ChainView {
        chain_epoch: Some(synthetic_chain_epoch()),
        coverage: Some(chain_coverage_message(&coverage)),
        ..chain::ChainView::default()
    };
    let decoded = round_trip(&chain_view)?
        .coverage
        .ok_or_else(|| eyre!("coverage missing"))?;

    assert_eq!(chain_coverage_from_message(&decoded)?, coverage);
    let nothing_sealed = ChainCoverage::new(BlockHeight::new(1), None);
    assert_eq!(
        chain_coverage_from_message(&round_trip(&chain_coverage_message(&nothing_sealed))?)?,
        nothing_sealed
    );
    Ok(())
}

#[test]
fn data_coverage_policy_round_trips_through_prost() -> eyre::Result<()> {
    let policy = chain::DataCoveragePolicy {
        served_classes: vec![
            encode_data_class(DataClass::CompactBlocks) as i32,
            encode_data_class(DataClass::FullBlocks) as i32,
        ],
        history_retention: encode_history_retention(HistoryRetention::FromCheckpoint) as i32,
        method_omissions: vec![chain::MethodOmission {
            capability: CHAIN_READ_COMPACT_BLOCK_RANGE_V1.to_owned(),
            omitted_classes: vec![encode_data_class(DataClass::PostQuantumData) as i32],
        }],
    };
    let decoded = round_trip(&chain::IndexServerInfo {
        data_coverage: Some(policy.clone()),
        ..chain::IndexServerInfo::default()
    })?;

    assert_eq!(decoded.data_coverage, Some(policy));
    Ok(())
}

#[test]
fn consensus_header_bytes_are_opt_in_on_the_existing_wire() -> eyre::Result<()> {
    let legacy = [0x0a, 2, 0x08, 41, 0x10, 7];
    let mut request = chain::BlockSelectorRequest::decode(legacy.as_slice())?;
    assert!(!request.include_consensus_header);
    assert_eq!(request.encode_to_vec(), legacy);
    request.include_consensus_header = true;
    assert_eq!(round_trip(&request)?, request);
    assert_eq!(&request.encode_to_vec()[legacy.len()..], &[0x20, 1]);

    let mut header = chain::BlockHeader::decode([0x40, 4].as_slice())?;
    assert_eq!(header.version, 4);
    assert_eq!(header.consensus_header, None);
    assert_eq!(header.encode_to_vec(), [0x40, 4]);
    for length in [177, 1487] {
        header.consensus_header = Some(vec![0xa4; length]);
        let response = chain::BlockHeaderResponse {
            chain_view: Some(synthetic_chain_view()),
            block_header: Some(header.clone()),
        };
        assert_eq!(round_trip(&response)?, response);
    }
    Ok(())
}

#[test]
fn history_proof_round_trips_an_anchor_older_than_the_serving_pin() -> eyre::Result<()> {
    let epoch = synthetic_chain_epoch();
    let request = chain::HistoryProofRequest {
        anchor: Some(chain::BlockId {
            height: 40,
            block_hash: "22".repeat(32),
        }),
        leaf_heights: vec![39, 38],
        at_epoch_id: Some(epoch.chain_epoch_id),
        at_visible_tip: epoch.visible_tip,
    };
    assert_eq!(round_trip(&request)?, request);

    let response = chain::HistoryProofResponse {
        chain_view: Some(synthetic_chain_view()),
        epochs: vec![chain::HistoryEpochProof {
            start_height: 38,
            consensus_branch_id: 0xc2d6_d0b4,
            node_version: 2,
            committing_height: 40,
            consensus_header: vec![0x42; 177],
            auth_data_root: Some(vec![0x81; 32]),
            peaks: vec![vec![0x33; 210]],
            paths: vec![
                chain::HistoryPath {
                    height: 38,
                    leaf: vec![0x11; 210],
                    siblings: vec![vec![0x22; 210]],
                },
                chain::HistoryPath {
                    height: 39,
                    leaf: vec![0x22; 210],
                    siblings: vec![vec![0x11; 210]],
                },
            ],
        }],
    };
    let decoded = round_trip(&response)?;
    assert_eq!(decoded.chain_view, response.chain_view);
    let proof = zinder_proto::wire::decode_history_proof(decoded.epochs)?;
    assert_eq!(
        zinder_proto::wire::encode_history_proof(proof),
        response.epochs
    );
    Ok(())
}

#[test]
fn compact_block_round_trips_through_prost() -> eyre::Result<()> {
    let compact_block = chain::CompactBlock {
        height: 42,
        block_hash: "33".repeat(32),
        previous_block_hash: "22".repeat(32),
        time: 1_774_670_000,
        transactions: vec![chain::CompactTransaction {
            index: 3,
            transaction_id: vec![0x44; 32],
            data: Some(chain::CompactTransactionData {
                fee_zat: Some(1_000),
                sapling_spends: vec![chain::CompactSaplingSpend {
                    nullifier: vec![0x45; 32],
                }],
                sapling_outputs: vec![chain::CompactSaplingOutput {
                    commitment: vec![0x46; 32],
                    ephemeral_key: vec![0x47; 32],
                    ciphertext: vec![0x48; 52],
                }],
                orchard_actions: vec![chain::CompactShieldedAction {
                    nullifier: vec![0x49; 32],
                    commitment: vec![0x4a; 32],
                    ephemeral_key: vec![0x4b; 32],
                    ciphertext: vec![0x4c; 52],
                }],
                ironwood_actions: vec![chain::CompactShieldedAction {
                    nullifier: vec![0x4d; 32],
                    commitment: vec![0x4e; 32],
                    ephemeral_key: vec![0x4f; 32],
                    ciphertext: vec![0x50; 52],
                }],
                transparent_inputs: vec![chain::CompactTransparentInput {
                    previous_transaction_id: vec![0x51; 32],
                    previous_output_index: 7,
                }],
                transparent_outputs: vec![chain::CompactTransparentOutput {
                    value_zat: 2_000,
                    script_pub_key: vec![0x52, 0x53],
                }],
                post_quantum_inputs: vec![chain::CompactTransparentInput {
                    previous_transaction_id: vec![0x54; 32],
                    previous_output_index: 9,
                }],
                post_quantum_outputs: vec![chain::CompactPostQuantumOutput {
                    value_zat: 3_000,
                    format: 0,
                    scheme: 1,
                    commitment: vec![0x55; 32],
                }],
            }),
        }],
        chain_metadata: Some(chain::CompactChainMetadata {
            sapling_commitment_tree_size: 10,
            orchard_commitment_tree_size: 11,
            ironwood_commitment_tree_size: 12,
        }),
    };
    let decoded_compact_block = round_trip(&compact_block)?;

    assert_eq!(decoded_compact_block, compact_block);

    Ok(())
}

#[test]
fn mixed_pool_projection_keeps_consensus_indexes_and_full_tree_sizes() -> eyre::Result<()> {
    use zinder_core::{CompactBlock, CompactChainMetadata, CompactPool, CompactTransaction};
    use zinder_proto::wire::{
        compact_block_from_message, compact_block_message, compact_block_message_for_pools,
    };

    let mixed = all_pool_scan_fields();
    let sapling = CompactTransactionData {
        sapling_spends: mixed.sapling_spends.clone(),
        sapling_outputs: mixed.sapling_outputs.clone(),
        ..CompactTransactionData::default()
    };
    let orchard = CompactTransactionData {
        orchard_actions: mixed.orchard_actions.clone(),
        ..CompactTransactionData::default()
    };
    let ironwood = CompactTransactionData {
        ironwood_actions: mixed.ironwood_actions.clone(),
        ..CompactTransactionData::default()
    };
    let transparent = CompactTransactionData {
        transparent_inputs: mixed.transparent_inputs.clone(),
        transparent_outputs: mixed.transparent_outputs.clone(),
        ..CompactTransactionData::default()
    };
    let transactions = [(2, mixed), (5, orchard.clone()), (9, sapling.clone())]
        .into_iter()
        .map(|(index, scan)| CompactTransaction {
            index: u64::from(index),
            transaction_id: TransactionId::from_bytes([index; 32]),
            data: scan,
        })
        .collect();
    let trees = CompactChainMetadata {
        sapling_commitment_tree_size: 8,
        orchard_commitment_tree_size: 13,
        ironwood_commitment_tree_size: 21,
    };
    let block = CompactBlock::new(
        BlockId::new(BlockHeight::new(42), BlockHash::from_bytes([6; 32])),
        BlockHash::from_bytes([7; 32]),
        123,
        transactions,
        trees,
    )?;

    for (pool, indexes, scan) in [
        (CompactPool::Sapling, &[2, 9][..], sapling),
        (CompactPool::Orchard, &[2, 5][..], orchard),
        (CompactPool::Ironwood, &[2][..], ironwood),
        (CompactPool::Transparent, &[2][..], transparent),
    ] {
        let projected =
            compact_block_from_message(compact_block_message_for_pools(&block, &[pool]))?;
        assert_eq!(projected.chain_metadata(), trees);
        let expected = indexes
            .iter()
            .map(|&index| CompactTransaction {
                index: u64::from(index),
                transaction_id: TransactionId::from_bytes([index; 32]),
                data: scan.clone(),
            })
            .collect::<Vec<_>>();
        assert_eq!(projected.transactions(), expected);
    }
    assert_eq!(
        compact_block_message_for_pools(&block, &[]),
        compact_block_message(&block)
    );
    assert_eq!(
        compact_block_from_message(compact_block_message(&block))?,
        block
    );
    Ok(())
}

#[test]
fn projected_nullifier_decoder_rejects_non_increasing_transaction_indexes() {
    use zinder_proto::compat::lightwalletd::{CompactBlock, CompactSaplingSpend, CompactTx};

    for indexes in [[4, 4], [4, 3]] {
        let block = CompactBlock {
            hash: vec![1; 32],
            prev_hash: vec![2; 32],
            vtx: indexes
                .into_iter()
                .map(|index| CompactTx {
                    index,
                    txid: vec![3; 32],
                    spends: vec![CompactSaplingSpend { nf: vec![4; 32] }],
                    ..CompactTx::default()
                })
                .collect(),
            ..CompactBlock::default()
        };
        assert_eq!(
            zinder_proto::wire::decode_projected_block_nullifiers(&block.encode_to_vec()),
            Err(WalletWireDecodeError::InvalidCompactTransactionOrder)
        );
    }
}

#[test]
fn compact_block_decoder_rejects_non_increasing_transaction_indexes() {
    let data = chain::CompactTransactionData::default();
    let block = chain::CompactBlock {
        height: 42,
        block_hash: "33".repeat(32),
        previous_block_hash: "22".repeat(32),
        time: 1,
        transactions: vec![
            chain::CompactTransaction {
                index: 4,
                transaction_id: vec![0x44; 32],
                data: Some(data.clone()),
            },
            chain::CompactTransaction {
                index: 4,
                transaction_id: vec![0x45; 32],
                data: Some(data),
            },
        ],
        chain_metadata: Some(chain::CompactChainMetadata::default()),
    };

    assert_eq!(
        zinder_proto::wire::compact_block_from_message(block),
        Err(zinder_proto::wire::WalletWireDecodeError::InvalidCompactTransactionOrder)
    );
}

#[test]
fn chain_epoch_decoder_rejects_settled_tip_above_visible_tip() -> eyre::Result<()> {
    let mut epoch = synthetic_chain_epoch();
    epoch
        .settled_tip
        .as_mut()
        .ok_or_else(|| eyre!("fixture settled tip missing"))?
        .height = 43;
    assert_eq!(
        zinder_proto::wire::chain_epoch_from_message(epoch),
        Err(zinder_proto::wire::WalletWireDecodeError::InvalidChainEpoch)
    );
    Ok(())
}

#[test]
fn chain_epoch_decoder_rejects_distinct_hashes_at_same_height() -> eyre::Result<()> {
    let mut epoch = synthetic_chain_epoch();
    let visible = epoch
        .visible_tip
        .as_ref()
        .ok_or_else(|| eyre!("fixture visible tip missing"))?
        .clone();
    let settled = epoch
        .settled_tip
        .as_mut()
        .ok_or_else(|| eyre!("fixture settled tip missing"))?;
    settled.height = visible.height;
    settled.hash = "99".repeat(32);
    assert_eq!(
        zinder_proto::wire::chain_epoch_from_message(epoch),
        Err(zinder_proto::wire::WalletWireDecodeError::InvalidChainEpoch)
    );
    Ok(())
}

fn all_pool_scan_fields() -> CompactTransactionData {
    CompactTransactionData {
        fee_zat: None,
        sapling_spends: vec![CompactSaplingSpend {
            nullifier: [0x45; 32],
        }],
        sapling_outputs: vec![CompactSaplingOutput {
            commitment: [0x46; 32],
            ephemeral_key: [0x47; 32],
            ciphertext: [0x48; 52],
        }],
        orchard_actions: vec![CompactShieldedAction {
            nullifier: [0x49; 32],
            commitment: [0x4a; 32],
            ephemeral_key: [0x4b; 32],
            ciphertext: [0x4c; 52],
        }],
        ironwood_actions: vec![CompactShieldedAction {
            nullifier: [0x4d; 32],
            commitment: [0x4e; 32],
            ephemeral_key: [0x4f; 32],
            ciphertext: [0x50; 52],
        }],
        transparent_inputs: vec![CompactTransparentInput {
            previous_transaction_id: TransactionId::from_bytes([0x51; 32]),
            previous_output_index: 7,
        }],
        transparent_outputs: vec![CompactTransparentOutput {
            value_zat: 2_000,
            script_pub_key: vec![0x52, 0x53],
        }],
        ..CompactTransactionData::default()
    }
}

fn add_post_quantum_boundary_scan_fields(scan: &mut CompactTransactionData) {
    scan.post_quantum_inputs.extend([
        CompactTransparentInput {
            previous_transaction_id: TransactionId::from_bytes([0x61; 32]),
            previous_output_index: 0,
        },
        CompactTransparentInput {
            previous_transaction_id: TransactionId::from_bytes([0x62; 32]),
            previous_output_index: u32::MAX,
        },
    ]);
    scan.post_quantum_outputs.extend([
        PostQuantumOutput {
            value_zat: 0,
            format: 0,
            scheme: 0,
            commitment: [0x63; 32],
        },
        PostQuantumOutput {
            value_zat: u64::MAX,
            format: u8::MAX,
            scheme: u8::MAX,
            commitment: [0x64; 32],
        },
    ]);
}

#[test]
fn mempool_entry_round_trips_shared_all_pool_scan_data() -> eyre::Result<()> {
    let transaction_id = TransactionId::from_bytes([0x44; 32]);
    let entry = MempoolEntry::new(
        transaction_id,
        None,
        RawTransactionBytes::new(vec![0x01, 0x02]),
        all_pool_scan_fields(),
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_774_670_000_000),
            first_seen_chain_epoch: zinder_proto::wire::chain_epoch_from_message(
                synthetic_chain_epoch(),
            )?,
        },
    )?;

    let message = zinder_proto::wire::mempool_entry_message(&entry);
    let scan_message = message
        .compact_transaction_data
        .as_ref()
        .ok_or_else(|| eyre!("compact transaction data missing"))?;
    assert_eq!(scan_message.fee_zat, None);
    assert_eq!(scan_message.orchard_actions.len(), 1);
    assert_eq!(scan_message.ironwood_actions.len(), 1);
    assert_eq!(message.transaction_id, "44".repeat(32));
    assert_eq!(message.transparent_outputs.len(), 1);
    assert_eq!(message.transparent_spends.len(), 1);

    let decoded = zinder_proto::wire::mempool_entry_from_message(round_trip(&message)?)?;
    assert_eq!(decoded, entry);
    Ok(())
}

/// A version 7 entry with one script output and input, two post-quantum
/// outputs, and one post-quantum spend.
fn post_quantum_mempool_entry() -> eyre::Result<MempoolEntry> {
    Ok(MempoolEntry::new(
        TransactionId::from_bytes([0x47; 32]),
        Some(AuthDigest::from_bytes([0x48; 32])),
        RawTransactionBytes::new(vec![0x07, 0x00, 0x00, 0x80]),
        MempoolTransactionData {
            compact_transaction_data: CompactTransactionData {
                transparent_inputs: vec![CompactTransparentInput {
                    previous_transaction_id: TransactionId::from_bytes([0x49; 32]),
                    previous_output_index: 0,
                }],
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: 1_000,
                    script_pub_key: vec![0x51],
                }],
                ..CompactTransactionData::default()
            },
            post_quantum: PostQuantumTransparentFacts {
                outputs: vec![
                    PostQuantumOutput {
                        value_zat: 2_000,
                        format: 0,
                        scheme: 1,
                        commitment: [0x4a; 32],
                    },
                    PostQuantumOutput {
                        value_zat: 3_000,
                        format: 0,
                        scheme: 1,
                        commitment: [0x4b; 32],
                    },
                ],
                spent_outpoints: vec![TransparentOutPoint::new(
                    TransactionId::from_bytes([0x4c; 32]),
                    2,
                )],
            },
        },
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_774_670_000_000),
            first_seen_chain_epoch: zinder_proto::wire::chain_epoch_from_message(
                synthetic_chain_epoch(),
            )?,
        },
    )?)
}

#[test]
fn post_quantum_mempool_entry_round_trips_with_its_post_quantum_outputs_and_spends()
-> eyre::Result<()> {
    use chain::transparent_mempool_output::Lock;

    let entry = post_quantum_mempool_entry()?;
    let message = zinder_proto::wire::mempool_entry_message(&entry);

    let outputs: Vec<_> = message
        .transparent_outputs
        .iter()
        .map(|output| {
            (
                output
                    .outpoint
                    .as_ref()
                    .map(|outpoint| outpoint.output_index),
                output.lock.clone(),
                output.lock_hash.clone(),
            )
        })
        .collect();
    let post_quantum_lock = |commitment: [u8; 32]| chain::PostQuantumLock {
        format: 0,
        scheme: 1,
        commitment: commitment.to_vec(),
    };
    assert_eq!(
        outputs,
        vec![
            (
                Some(0),
                Some(Lock::ScriptPubKey(vec![0x51])),
                TransparentLockHash::of_script_pub_key(&[0x51])
                    .as_bytes()
                    .to_vec(),
            ),
            (
                Some(1),
                Some(Lock::PostQuantum(post_quantum_lock([0x4a; 32]))),
                TransparentLockHash::of_post_quantum(0, 1, &[0x4a; 32])
                    .as_bytes()
                    .to_vec(),
            ),
            (
                Some(2),
                Some(Lock::PostQuantum(post_quantum_lock([0x4b; 32]))),
                TransparentLockHash::of_post_quantum(0, 1, &[0x4b; 32])
                    .as_bytes()
                    .to_vec(),
            ),
        ]
    );
    let spends: Vec<_> = message
        .transparent_spends
        .iter()
        .map(|spend| {
            (
                spend
                    .spent_outpoint
                    .as_ref()
                    .map(|outpoint| outpoint.output_index),
                spend.post_quantum_input,
            )
        })
        .collect();
    assert_eq!(spends, vec![(Some(0), false), (Some(2), true)]);

    let decoded = zinder_proto::wire::mempool_entry_from_message(round_trip(&message)?)?;
    assert_eq!(decoded, entry);
    Ok(())
}

#[test]
fn mempool_entry_messages_whose_post_quantum_lists_disagree_are_refused() -> eyre::Result<()> {
    let message = zinder_proto::wire::mempool_entry_message(&post_quantum_mempool_entry()?);

    let mut post_quantum_first = message.clone();
    post_quantum_first.transparent_outputs.rotate_left(1);
    let mut renumbered = message.clone();
    if let Some(outpoint) = renumbered
        .transparent_outputs
        .last_mut()
        .and_then(|output| output.outpoint.as_mut())
    {
        outpoint.output_index = 7;
    }
    let mut wrong_lock_hash = message.clone();
    if let Some(output) = wrong_lock_hash.transparent_outputs.last_mut() {
        output.lock_hash = vec![0; 32];
    }
    let mut script_spend_marked_post_quantum = message;
    if let Some(spend) = script_spend_marked_post_quantum
        .transparent_spends
        .first_mut()
    {
        spend.post_quantum_input = true;
    }

    for inconsistent in [
        post_quantum_first,
        renumbered,
        wrong_lock_hash,
        script_spend_marked_post_quantum,
    ] {
        assert!(matches!(
            zinder_proto::wire::mempool_entry_from_message(inconsistent),
            Err(WalletWireDecodeError::InconsistentMempoolIndexes)
        ));
    }
    Ok(())
}

fn compact_pq_mempool_entry() -> eyre::Result<MempoolEntry> {
    Ok(MempoolEntry::new(
        TransactionId::from_bytes([0x57; 32]),
        Some(AuthDigest::from_bytes([0x58; 32])),
        RawTransactionBytes::new(vec![0x07, 0x00, 0x00, 0x80]),
        MempoolTransactionData {
            compact_transaction_data: CompactTransactionData {
                fee_zat: Some(1_000),
                post_quantum_inputs: vec![CompactTransparentInput {
                    previous_transaction_id: TransactionId::from_bytes([0x59; 32]),
                    previous_output_index: 2,
                }],
                post_quantum_outputs: vec![PostQuantumOutput {
                    value_zat: 4_000,
                    format: 0,
                    scheme: 1,
                    commitment: [0x5a; 32],
                }],
                ..CompactTransactionData::default()
            },
            post_quantum: PostQuantumTransparentFacts {
                outputs: vec![PostQuantumOutput {
                    value_zat: 4_000,
                    format: 0,
                    scheme: 1,
                    commitment: [0x5a; 32],
                }],
                spent_outpoints: vec![TransparentOutPoint::new(
                    TransactionId::from_bytes([0x59; 32]),
                    2,
                )],
            },
        },
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_774_670_000_000),
            first_seen_chain_epoch: zinder_proto::wire::chain_epoch_from_message(
                synthetic_chain_epoch(),
            )?,
        },
    )?)
}

#[test]
fn compact_pq_mempool_entry_allows_matching_and_omitted_compact_fields() -> eyre::Result<()> {
    let entry = compact_pq_mempool_entry()?;
    let message = zinder_proto::wire::mempool_entry_message(&entry);
    assert_eq!(
        zinder_proto::wire::mempool_entry_from_message(round_trip(&message)?)?,
        entry
    );

    // Older producers omit compact PQ fields while still carrying indexed PQ facts.
    let mut legacy_compact = message;
    if let Some(compact) = legacy_compact.compact_transaction_data.as_mut() {
        compact.post_quantum_inputs.clear();
        compact.post_quantum_outputs.clear();
    }
    let decoded_legacy = zinder_proto::wire::mempool_entry_from_message(legacy_compact)?;
    assert_eq!(
        decoded_legacy
            .decoded()
            .ok_or_else(|| eyre::eyre!("decoded entry missing"))?
            .post_quantum(),
        entry
            .decoded()
            .ok_or_else(|| eyre::eyre!("entry decoded missing"))?
            .post_quantum()
    );
    Ok(())
}

#[test]
fn compact_pq_mempool_entry_rejects_contradictory_outputs_and_outpoints() -> eyre::Result<()> {
    let message = zinder_proto::wire::mempool_entry_message(&compact_pq_mempool_entry()?);

    let mut wrong_output_value = message.clone();
    if let Some(out) = wrong_output_value
        .compact_transaction_data
        .as_mut()
        .and_then(|c| c.post_quantum_outputs.first_mut())
    {
        out.value_zat = 9_999;
    }
    let mut wrong_output_commitment = message.clone();
    if let Some(out) = wrong_output_commitment
        .compact_transaction_data
        .as_mut()
        .and_then(|c| c.post_quantum_outputs.first_mut())
    {
        out.commitment = vec![0xff; 32];
    }
    let mut missing_indexed_pq_output = message.clone();
    missing_indexed_pq_output.transparent_outputs.clear();

    let mut wrong_input_txid = message.clone();
    if let Some(inp) = wrong_input_txid
        .compact_transaction_data
        .as_mut()
        .and_then(|c| c.post_quantum_inputs.first_mut())
    {
        inp.previous_transaction_id = vec![0x99; 32];
    }
    let mut wrong_input_index = message.clone();
    if let Some(inp) = wrong_input_index
        .compact_transaction_data
        .as_mut()
        .and_then(|c| c.post_quantum_inputs.first_mut())
    {
        inp.previous_output_index = 9;
    }
    let mut missing_indexed_pq_spend = message;
    missing_indexed_pq_spend.transparent_spends.clear();

    for contradictory in [
        wrong_output_value,
        wrong_output_commitment,
        missing_indexed_pq_output,
        wrong_input_txid,
        wrong_input_index,
        missing_indexed_pq_spend,
    ] {
        assert!(matches!(
            zinder_proto::wire::mempool_entry_from_message(contradictory),
            Err(WalletWireDecodeError::InconsistentMempoolIndexes)
        ));
    }
    Ok(())
}

#[test]
fn opaque_mempool_entry_round_trips_without_scan_data() -> eyre::Result<()> {
    let entry = MempoolEntry::opaque(
        TransactionId::from_bytes([0x45; 32]),
        Some(AuthDigest::from_bytes([0x46; 32])),
        RawTransactionBytes::new(vec![0x08, 0x00, 0x00, 0x80]),
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_774_670_000_000),
            first_seen_chain_epoch: zinder_proto::wire::chain_epoch_from_message(
                synthetic_chain_epoch(),
            )?,
        },
    );

    let message = zinder_proto::wire::mempool_entry_message(&entry);
    assert_eq!(message.compact_transaction_data, None);
    assert_eq!(message.raw_transaction_bytes, vec![0x08, 0x00, 0x00, 0x80]);
    assert_eq!(message.transparent_outputs, []);
    assert_eq!(message.transparent_spends, []);

    let decoded = zinder_proto::wire::mempool_entry_from_message(round_trip(&message)?)?;
    assert!(decoded.is_opaque());
    assert_eq!(decoded, entry);

    let mut with_outputs = message;
    with_outputs.transparent_outputs = vec![chain::TransparentMempoolOutput::default()];
    assert!(matches!(
        zinder_proto::wire::mempool_entry_from_message(with_outputs),
        Err(WalletWireDecodeError::InconsistentMempoolIndexes)
    ));
    Ok(())
}

#[test]
fn mempool_entry_size_matches_prost_for_opaque_and_empty_entries() -> eyre::Result<()> {
    use zinder_core::MAX_RAW_TRANSACTION_BYTES;
    use zinder_proto::wire::{mempool_entry_encoded_len, mempool_entry_message};

    let transaction_id = TransactionId::from_bytes([0x45; 32]);
    let observation = MempoolObservation {
        first_seen_unix_millis: UnixTimestampMillis::new(0),
        first_seen_chain_epoch: zinder_proto::wire::chain_epoch_from_message(
            synthetic_chain_epoch(),
        )?,
    };
    for raw_len in [0, 127, 128, MAX_RAW_TRANSACTION_BYTES] {
        let entry = MempoolEntry::opaque(
            transaction_id,
            None,
            RawTransactionBytes::new(vec![0; raw_len]),
            observation,
        );
        assert_eq!(
            mempool_entry_encoded_len(&entry),
            mempool_entry_message(&entry).encoded_len()
        );
    }
    let empty = MempoolEntry::new(
        transaction_id,
        None,
        RawTransactionBytes::new(Vec::new()),
        CompactTransactionData::default(),
        observation,
    )?;
    assert_eq!(
        mempool_entry_encoded_len(&empty),
        mempool_entry_message(&empty).encoded_len()
    );
    Ok(())
}

#[test]
fn snapshot_entry_size_matches_the_encoded_response_field() -> eyre::Result<()> {
    use zinder_proto::wire::{mempool_entry_message, mempool_snapshot_entry_encoded_len};

    let entry = post_quantum_mempool_entry()?;
    let empty = chain::MempoolSnapshotResponse::default().encoded_len();
    let with_entry = chain::MempoolSnapshotResponse {
        entries: vec![mempool_entry_message(&entry)],
        ..chain::MempoolSnapshotResponse::default()
    }
    .encoded_len();
    assert_eq!(
        mempool_snapshot_entry_encoded_len(&entry),
        with_entry - empty
    );
    Ok(())
}

#[test]
fn mempool_entry_size_matches_prost_for_every_decoded_field() -> eyre::Result<()> {
    use zinder_core::{
        ArtifactSchemaVersion, ChainEpochId, ChainTipMetadata, MAX_RAW_TRANSACTION_BYTES,
    };
    use zinder_proto::wire::{mempool_entry_encoded_len, mempool_entry_message};

    let mixed = post_quantum_mempool_entry()?;
    assert_eq!(
        mempool_entry_encoded_len(&mixed),
        mempool_entry_message(&mixed).encoded_len()
    );
    let mut epoch = mixed.first_seen_chain_epoch();
    epoch.id = ChainEpochId::new(u64::MAX);
    epoch.created_at = UnixTimestampMillis::new(u64::MAX);
    epoch.visible_tip_height = BlockHeight::new(u32::MAX);
    epoch.artifact_schema_version = ArtifactSchemaVersion::new(u16::MAX);
    epoch.tip_metadata = ChainTipMetadata::new(u32::MAX, u32::MAX, u32::MAX);
    let observation = MempoolObservation {
        first_seen_unix_millis: UnixTimestampMillis::new(u64::MAX),
        first_seen_chain_epoch: epoch,
    };
    let mut scan = all_pool_scan_fields();
    scan.transparent_inputs[0].previous_output_index = u32::MAX;
    scan.transparent_outputs
        .extend([0, 127, 128, 16_384].map(|len| CompactTransparentOutput {
            value_zat: if len == 0 { 0 } else { u64::MAX },
            script_pub_key: vec![0x51; len],
        }));
    add_post_quantum_boundary_scan_fields(&mut scan);
    for fee in [None, Some(0), Some(u64::MAX)] {
        scan.fee_zat = fee;
        let entry = MempoolEntry::new(
            mixed.transaction_id(),
            mixed.auth_digest(),
            RawTransactionBytes::new(vec![0; MAX_RAW_TRANSACTION_BYTES]),
            MempoolTransactionData {
                compact_transaction_data: scan.clone(),
                post_quantum: PostQuantumTransparentFacts {
                    outputs: vec![
                        PostQuantumOutput {
                            value_zat: u64::MAX,
                            format: u8::MAX,
                            scheme: u8::MAX,
                            commitment: [0xAA; 32],
                        };
                        25_001
                    ],
                    spent_outpoints: vec![TransparentOutPoint::new(
                        mixed.transaction_id(),
                        u32::MAX,
                    )],
                },
            },
            observation,
        )?;
        assert_eq!(
            mempool_entry_encoded_len(&entry),
            mempool_entry_message(&entry).encoded_len()
        );
    }
    Ok(())
}

#[test]
fn full_block_round_trips_through_prost() -> eyre::Result<()> {
    let full_block = chain::FullBlock {
        height: 42,
        block_hash: "33".repeat(32),
        payload_bytes: vec![0x04, 0x05, 0x06],
        parent_block_hash: "22".repeat(32),
    };
    let decoded_full_block = round_trip(&full_block)?;

    assert_eq!(decoded_full_block.height, 42);
    assert_eq!(decoded_full_block.block_hash, "33".repeat(32));
    assert_eq!(decoded_full_block.payload_bytes, vec![0x04, 0x05, 0x06]);
    assert_eq!(decoded_full_block.parent_block_hash, "22".repeat(32));

    Ok(())
}

#[test]
fn subtree_root_round_trips_through_prost() -> eyre::Result<()> {
    let subtree_root = chain::SubtreeRoot {
        subtree_index: 9,
        root_hash: vec![0x44; 32],
        completing_block_hash: "45".repeat(32),
        completing_block_height: 123,
    };
    let decoded_subtree_root = round_trip(&subtree_root)?;

    assert_eq!(decoded_subtree_root.subtree_index, 9);
    assert_eq!(decoded_subtree_root.root_hash, vec![0x44; 32]);
    assert_eq!(decoded_subtree_root.completing_block_hash, "45".repeat(32));
    assert_eq!(decoded_subtree_root.completing_block_height, 123);

    Ok(())
}

#[test]
fn visible_tip_block_response_round_trips_through_prost() -> eyre::Result<()> {
    let response = chain::VisibleTipBlockResponse {
        chain_view: Some(synthetic_chain_view()),
        visible_tip_block: Some(chain::BlockId {
            height: 42,
            block_hash: "55".repeat(32),
        }),
    };
    let decoded_response = round_trip(&response)?;
    let visible_tip_block = decoded_response
        .visible_tip_block
        .ok_or_else(|| eyre!("decoded visible-tip block response is missing block identity"))?;

    assert_eq!(visible_tip_block.height, 42);
    assert_eq!(visible_tip_block.block_hash, "55".repeat(32));
    assert!(decoded_response.chain_view.is_some());

    Ok(())
}

#[test]
fn broadcast_transaction_response_round_trips_through_prost() -> eyre::Result<()> {
    let response = chain::BroadcastTransactionResponse {
        outcome: Some(chain::broadcast_transaction_response::Outcome::Rejected(
            chain::BroadcastRejected {
                error_code: Some(-25),
                message: "bad-txns-invalid".to_owned(),
                kind: chain::BroadcastRejectionReason::InvalidSignature as i32,
            },
        )),
    };
    let decoded_response = round_trip(&response)?;

    assert!(matches!(
        decoded_response.outcome,
        Some(chain::broadcast_transaction_response::Outcome::Rejected(rejected))
            if rejected.error_code == Some(-25)
                && rejected.message == "bad-txns-invalid"
                && rejected.kind == chain::BroadcastRejectionReason::InvalidSignature as i32
    ));

    Ok(())
}

#[test]
fn broadcast_rejection_reasons_keep_their_wire_numbers() {
    assert_eq!(chain::BroadcastRejectionReason::Unknown as i32, 5);
    assert_eq!(
        chain::BroadcastRejectionReason::UnsupportedTransactionVersion as i32,
        6
    );
    assert_eq!(
        chain::BroadcastRejectionReason::ExceedsBlockActionLimit as i32,
        7
    );
}

#[test]
fn broadcast_transaction_response_carries_nu7_rejection_reasons() -> eyre::Result<()> {
    for kind in [
        chain::BroadcastRejectionReason::UnsupportedTransactionVersion,
        chain::BroadcastRejectionReason::ExceedsBlockActionLimit,
    ] {
        let response = chain::BroadcastTransactionResponse {
            outcome: Some(chain::broadcast_transaction_response::Outcome::Rejected(
                chain::BroadcastRejected {
                    error_code: Some(-25),
                    message: "rejected".to_owned(),
                    kind: kind as i32,
                },
            )),
        };
        let decoded_response = round_trip(&response)?;

        assert!(matches!(
            decoded_response.outcome,
            Some(chain::broadcast_transaction_response::Outcome::Rejected(rejected))
                if rejected.kind == kind as i32
        ));
    }

    Ok(())
}

#[test]
fn broadcast_transaction_response_carries_queued_outcome() -> eyre::Result<()> {
    let response = chain::BroadcastTransactionResponse {
        outcome: Some(chain::broadcast_transaction_response::Outcome::Queued(
            chain::BroadcastQueued {
                message: "already queued for download".to_owned(),
            },
        )),
    };
    let decoded_response = round_trip(&response)?;

    assert!(matches!(
        decoded_response.outcome,
        Some(chain::broadcast_transaction_response::Outcome::Queued(queued))
            if queued.message == "already queued for download"
    ));

    Ok(())
}

#[test]
fn transaction_status_response_carries_mined_location() -> eyre::Result<()> {
    let response = chain::TransactionStatusResponse {
        chain_view: Some(synthetic_chain_view()),
        location: Some(chain::TransactionLocation {
            location: Some(chain::transaction_location::Location::Mined(
                chain::MinedTransaction {
                    location: Some(chain::MinedBlockLocation {
                        transaction_id: "ab".repeat(32),
                        block_height: 42,
                        block_hash: "cd".repeat(32),
                        tx_index_in_block: 3,
                    }),
                    chain_context: Some(chain::MinedTransactionChainContext {
                        consensus_branch_id: 0xc2d6_d0b4,
                        block_time: 1_774_670_000,
                        confirmations: 6,
                    }),
                    raw_transaction_bytes: Some(vec![
                        0x05, 0x00, 0x00, 0x80, 0xde, 0xad, 0xbe, 0xef,
                    ]),
                },
            )),
        }),
    };
    let decoded = round_trip(&response)?;

    let location = decoded
        .location
        .and_then(|location| location.location)
        .ok_or_else(|| eyre!("location oneof missing"))?;
    let chain::transaction_location::Location::Mined(mined) = location else {
        return Err(eyre!("expected mined arm"));
    };
    let block_location = mined
        .location
        .ok_or_else(|| eyre!("mined location missing"))?;
    assert_eq!(block_location.block_height, 42);
    assert_eq!(block_location.tx_index_in_block, 3);
    assert_eq!(
        mined
            .chain_context
            .ok_or_else(|| eyre!("chain context missing"))?
            .confirmations,
        6
    );
    assert_eq!(
        mined.raw_transaction_bytes,
        Some(vec![0x05, 0x00, 0x00, 0x80, 0xde, 0xad, 0xbe, 0xef]),
        "the mined arm must round-trip its serialized transaction bytes",
    );

    Ok(())
}

#[test]
fn mined_transaction_round_trips_absent_raw_transaction_bytes() -> eyre::Result<()> {
    let mined = chain::MinedTransaction {
        location: Some(chain::MinedBlockLocation {
            transaction_id: "ab".repeat(32),
            block_height: 42,
            block_hash: "cd".repeat(32),
            tx_index_in_block: 3,
        }),
        chain_context: Some(chain::MinedTransactionChainContext {
            consensus_branch_id: 0xc2d6_d0b4,
            block_time: 1_774_670_000,
            confirmations: 6,
        }),
        raw_transaction_bytes: None,
    };
    let decoded = round_trip(&mined)?;
    assert_eq!(
        decoded.raw_transaction_bytes, None,
        "an absent raw-transaction-bytes field must round-trip as None, not empty bytes",
    );

    Ok(())
}

#[test]
fn transaction_status_response_carries_in_mempool_location() -> eyre::Result<()> {
    let response = chain::TransactionStatusResponse {
        chain_view: Some(synthetic_chain_view()),
        location: Some(chain::TransactionLocation {
            location: Some(chain::transaction_location::Location::InMempool(
                chain::MempoolEntry {
                    transaction_id: "07".repeat(32),
                    auth_digest: String::new(),
                    raw_transaction_bytes: vec![0x07, 0x08, 0x09],
                    compact_transaction_data: Some(chain::CompactTransactionData::default()),
                    first_seen_unix_millis: 1_774_670_111_000,
                    first_seen_chain_epoch: Some(synthetic_chain_epoch()),
                    transparent_outputs: Vec::new(),
                    transparent_spends: Vec::new(),
                },
            )),
        }),
    };
    let decoded = round_trip(&response)?;

    let location = decoded
        .location
        .and_then(|location| location.location)
        .ok_or_else(|| eyre!("location oneof missing"))?;
    let chain::transaction_location::Location::InMempool(mempool) = location else {
        return Err(eyre!("expected in_mempool arm"));
    };
    assert_eq!(mempool.raw_transaction_bytes, vec![0x07, 0x08, 0x09]);
    assert_eq!(mempool.first_seen_unix_millis, 1_774_670_111_000);

    Ok(())
}

#[test]
fn network_upgrade_activations_round_trip_through_prost() -> eyre::Result<()> {
    let response = chain::NetworkUpgradeActivationsResponse {
        activations: vec![chain::NetworkUpgradeActivation {
            consensus_branch_id: 0xc8e7_1055,
            name: "NU6".to_owned(),
            activation_height: 2,
        }],
        chain_view: Some(synthetic_chain_view()),
    };
    let decoded = round_trip(&response)?;

    assert_eq!(decoded, response);
    assert_eq!(
        decoded
            .chain_view
            .and_then(|chain_view| chain_view.chain_epoch),
        Some(synthetic_chain_epoch()),
        "the schedule's chain view keeps the epoch it was read from"
    );
    Ok(())
}

/// The schedule's chain view takes tag 2 because `activations` holds tag 1,
/// so a revision-22 reader that knows only the activations still decodes it.
#[test]
fn network_upgrade_activations_chain_view_uses_field_tag_two() {
    let with_view = chain::NetworkUpgradeActivationsResponse {
        activations: Vec::new(),
        chain_view: Some(synthetic_chain_view()),
    }
    .encode_to_vec();

    // Field 2, wire type 2 (length-delimited).
    assert_eq!(with_view.first(), Some(&0x12));
}

/// A table-only request encodes as an empty message, as before the field
/// existed, so older servers read it unchanged; a view request round-trips.
#[test]
fn network_upgrade_activations_request_round_trips_through_prost() -> eyre::Result<()> {
    assert_eq!(
        chain::NetworkUpgradeActivationsRequest::default().encode_to_vec(),
        Vec::<u8>::new()
    );
    let request = chain::NetworkUpgradeActivationsRequest {
        include_chain_view: true,
    };
    let decoded =
        chain::NetworkUpgradeActivationsRequest::decode(request.encode_to_vec().as_slice())?;
    assert_eq!(decoded, request);
    Ok(())
}

#[test]
fn chain_event_envelope_round_trips_through_prost() -> eyre::Result<()> {
    let response = chain::ChainEventEnvelope {
        cursor: vec![0x99; 82],
        event_sequence: 11,
        chain_view: Some(synthetic_chain_view()),
        event: Some(chain::chain_event_envelope::Event::ChainCommitted(
            chain::ChainCommitted {
                committed: Some(chain::ChainEpochCommitted {
                    chain_epoch: Some(synthetic_chain_epoch()),
                    start_height: 40,
                    end_height: 42,
                }),
            },
        )),
    };
    let decoded_response = round_trip(&response)?;

    assert_eq!(decoded_response.cursor, vec![0x99; 82]);
    assert_eq!(decoded_response.event_sequence, 11);
    // The settled tip height is folded onto chain_view.chain_epoch.settled_tip;
    // the envelope no longer carries a separate settled_tip_height field.
    let settled_tip = decoded_response
        .chain_view
        .as_ref()
        .and_then(|chain_view| chain_view.chain_epoch.as_ref())
        .and_then(|chain_epoch| chain_epoch.settled_tip.as_ref())
        .ok_or_else(|| eyre!("chain_view.chain_epoch.settled_tip missing"))?;
    assert_eq!(settled_tip.height, 40);
    assert!(matches!(
        decoded_response.event,
        Some(chain::chain_event_envelope::Event::ChainCommitted(committed))
            if committed.committed.as_ref().is_some_and(|inner| {
                inner.start_height == 40 && inner.end_height == 42
            })
    ));

    Ok(())
}

#[test]
fn cursor_advanced_envelope_round_trips_without_a_payload() -> eyre::Result<()> {
    let envelope = chain::ChainEventEnvelope {
        cursor: vec![0x5a; 99],
        event_sequence: 12,
        chain_view: Some(synthetic_chain_view()),
        event: Some(chain::chain_event_envelope::Event::CursorAdvanced(
            chain::CursorAdvanced {},
        )),
    };
    let decoded = round_trip(&envelope)?;

    assert_eq!(decoded, envelope);
    Ok(())
}

#[test]
fn chain_events_resume_point_round_trips_through_prost() -> eyre::Result<()> {
    let request = chain::ChainEventsResumePointRequest {
        family: chain::ChainEventStreamFamily::Settled.into(),
    };
    assert_eq!(round_trip(&request)?, request);

    let response = chain::ChainEventsResumePointResponse {
        chain_view: Some(synthetic_chain_view()),
        through_block: Some(chain::BlockId {
            height: 40,
            block_hash: "22".repeat(32),
        }),
        resume_cursor: vec![0x77; 99],
        store_lineage_id: vec![0x4c; 16],
    };
    assert_eq!(round_trip(&response)?, response);
    Ok(())
}

#[test]
fn settled_commit_round_trips_with_the_visible_tip_ahead_of_its_range() -> eyre::Result<()> {
    let epoch = synthetic_chain_epoch();
    let committed = chain::ChainEpochCommitted {
        chain_epoch: Some(epoch),
        start_height: 39,
        end_height: 40,
    };
    assert_eq!(round_trip(&committed)?, committed);
    Ok(())
}

#[test]
fn compact_blocks_in_range_chunk_header_round_trips_through_prost() -> eyre::Result<()> {
    let header = chain::CompactBlocksInRangeChunk {
        body: Some(chain::compact_blocks_in_range_chunk::Body::Header(
            synthetic_chain_view(),
        )),
    };
    let decoded = round_trip(&header)?;

    assert_eq!(decoded, header);
    Ok(())
}

#[test]
fn compact_blocks_in_range_chunk_item_round_trips_through_prost() -> eyre::Result<()> {
    let item = chain::CompactBlocksInRangeChunk {
        body: Some(chain::compact_blocks_in_range_chunk::Body::Item(
            chain::CompactBlock {
                height: 42,
                block_hash: "33".repeat(32),
                previous_block_hash: "22".repeat(32),
                time: 1_774_670_000,
                transactions: Vec::new(),
                chain_metadata: Some(chain::CompactChainMetadata {
                    sapling_commitment_tree_size: 10,
                    orchard_commitment_tree_size: 11,
                    ironwood_commitment_tree_size: 12,
                }),
            },
        )),
    };
    let decoded = round_trip(&item)?;

    assert_eq!(decoded, item);
    Ok(())
}

/// A wide range request names heights beyond the bounded width with the same
/// message as a bounded one, so it round-trips unchanged.
#[test]
fn wide_compact_blocks_in_range_request_round_trips_through_prost() -> eyre::Result<()> {
    let bounded = zinder_proto::BOUNDED_RANGE_MAX_BLOCKS.get();
    for (start_height, end_height) in [(1, bounded + 1), (3_600_000, 1)] {
        let request = chain::CompactBlocksInRangeRequest {
            start_height,
            end_height,
            at_epoch_id: Some(7),
            at_visible_tip: None,
            pool_types: vec![chain::CompactPool::Orchard as i32],
        };
        assert_eq!(round_trip(&request)?, request);
    }
    assert_eq!(bounded, 1_000);
    Ok(())
}

#[test]
fn compact_blocks_in_range_item_chunk_carries_no_chain_view() {
    let item = chain::CompactBlocksInRangeChunk {
        body: Some(chain::compact_blocks_in_range_chunk::Body::Item(
            chain::CompactBlock::default(),
        )),
    };

    assert_eq!(
        item.encode_to_vec(),
        vec![0x12, 0x00],
        "an item chunk encodes only field 2, with no chain-view envelope"
    );
}

#[test]
fn transparent_unspent_outputs_chunk_header_round_trips_through_prost() -> eyre::Result<()> {
    let header = wallet::TransparentUnspentOutputsChunk {
        body: Some(wallet::transparent_unspent_outputs_chunk::Body::Header(
            synthetic_chain_view(),
        )),
    };
    let decoded = round_trip(&header)?;
    let Some(wallet::transparent_unspent_outputs_chunk::Body::Header(chain_view)) = decoded.body
    else {
        return Err(eyre!("decoded chunk is not a header"));
    };
    assert_eq!(
        chain_view
            .chain_epoch
            .ok_or_else(|| eyre!("header chain_view.chain_epoch missing"))?
            .chain_epoch_id,
        7
    );
    Ok(())
}

#[test]
fn transparent_unspent_outputs_chunk_item_round_trips_through_prost() -> eyre::Result<()> {
    let item = wallet::TransparentUnspentOutputsChunk {
        body: Some(wallet::transparent_unspent_outputs_chunk::Body::Item(
            wallet::TransparentUnspentOutput {
                lock_hash: vec![0xAB; 32],
                lock: Some(wallet::transparent_unspent_output::Lock::ScriptPubKey(
                    vec![0x76, 0xa9],
                )),
                outpoint: Some(chain::OutPoint {
                    transaction_id: "33".repeat(32),
                    output_index: 2,
                }),
                value_zat: 5000,
                block_height: 41,
                block_hash: "44".repeat(32),
                tx_index_in_block: Some(3),
            },
        )),
    };
    let decoded = round_trip(&item)?;
    assert_eq!(decoded, item);
    Ok(())
}

/// `TransactionRequest` carries the `status_only` selector as field 4.
///
/// A status-only request round-trips with the selector set, and a request
/// without it encodes no selector bytes.
#[test]
fn transaction_request_status_only_round_trips_through_prost() -> eyre::Result<()> {
    let status_only = chain::TransactionRequest {
        transaction_id: "ab".repeat(32),
        at_epoch_id: Some(9),
        at_visible_tip: Some(chain::BlockTip {
            height: 7,
            hash: "cd".repeat(32),
        }),
        status_only: true,
    };
    assert_eq!(round_trip(&status_only)?, status_only);

    let full = chain::TransactionRequest {
        status_only: false,
        ..status_only.clone()
    };
    assert_eq!(round_trip(&full)?, full);
    let mut encoded = full.encode_to_vec();
    encoded.extend_from_slice(&[0x20, 1]);
    assert_eq!(status_only.encode_to_vec(), encoded);
    let pin = chain::TransactionRequest::decode(&[0x1a, 0x00][..])?;
    assert_eq!(pin.at_visible_tip, Some(chain::BlockTip::default()));
    assert!(!pin.status_only);
    Ok(())
}

/// `tx_index_in_block` has explicit presence.
///
/// A coinbase position 0 survives the round trip as `Some(0)`, and an output
/// without the field decodes as `None`, not as a coinbase.
#[test]
fn transparent_unspent_output_tx_index_in_block_keeps_presence() -> eyre::Result<()> {
    let output = |tx_index_in_block| wallet::TransparentUnspentOutput {
        lock_hash: vec![0xAB; 32],
        lock: Some(wallet::transparent_unspent_output::Lock::ScriptPubKey(
            vec![0x76, 0xa9],
        )),
        outpoint: Some(chain::OutPoint {
            transaction_id: "33".repeat(32),
            output_index: 0,
        }),
        value_zat: 625_000_000,
        block_height: 41,
        block_hash: "44".repeat(32),
        tx_index_in_block,
    };
    for tx_index_in_block in [Some(0), Some(7), None] {
        let decoded = round_trip(&output(tx_index_in_block))?;
        assert_eq!(decoded.tx_index_in_block, tx_index_in_block);
    }

    let coinbase = output(Some(0)).encode_to_vec();
    let absent = output(None).encode_to_vec();
    assert_eq!(
        coinbase.len(),
        absent.len() + 2,
        "an explicit position 0 is encoded as field 8, not dropped as a default"
    );
    Ok(())
}

/// The shared lock codec carries `tx_index_in_block` for script and
/// post-quantum outputs alike, and keeps an absent position absent.
#[test]
fn transparent_unspent_output_codec_carries_tx_index_in_block_for_every_lock() -> eyre::Result<()> {
    for lock in [
        TransparentLock::script(vec![0x76, 0xa9]),
        TransparentLock::PostQuantum {
            format: 0,
            scheme: 1,
            commitment: [0x5c; 32],
        },
    ] {
        for tx_index_in_block in [Some(0), Some(7), None] {
            let output = TransparentUnspentOutput {
                tx_index_in_block,
                ..unspent_output_with_lock(lock.clone())
            };
            let message = round_trip(&transparent_unspent_output_message(&output))?;
            assert_eq!(message.tx_index_in_block, tx_index_in_block);
            let decoded = transparent_unspent_output_from_message(message)?;
            assert_eq!(decoded.tx_index_in_block, tx_index_in_block);
            assert_eq!(decoded, output);
        }
    }
    Ok(())
}

fn unspent_output_with_lock(lock: TransparentLock) -> TransparentUnspentOutput {
    TransparentUnspentOutput::with_lock(
        lock,
        TransparentOutPoint::new(TransactionId::from_bytes([0x33; 32]), 2),
        5_000,
        BlockHeight::new(41),
        BlockHash::from_bytes([0x44; 32]),
    )
}

#[test]
fn transparent_unspent_output_locks_round_trip_through_prost() -> eyre::Result<()> {
    for lock in [
        TransparentLock::script(vec![0x76, 0xa9]),
        TransparentLock::script(Vec::new()),
        TransparentLock::PostQuantum {
            format: 0,
            scheme: 1,
            commitment: [0x5c; 32],
        },
    ] {
        let output = unspent_output_with_lock(lock);
        let message = round_trip(&transparent_unspent_output_message(&output))?;
        assert_eq!(message.lock_hash, output.lock_hash().as_bytes().to_vec());
        assert_eq!(transparent_unspent_output_from_message(message)?, output);
    }
    Ok(())
}

#[test]
fn post_quantum_unspent_output_carries_no_script() -> eyre::Result<()> {
    let output = unspent_output_with_lock(TransparentLock::PostQuantum {
        format: 0,
        scheme: 7,
        commitment: [0x5c; 32],
    });
    let message = round_trip(&transparent_unspent_output_message(&output))?;
    assert_eq!(
        message.lock,
        Some(wallet::transparent_unspent_output::Lock::PostQuantum(
            chain::PostQuantumLock {
                format: 0,
                scheme: 7,
                commitment: vec![0x5c; 32],
            }
        ))
    );
    assert_eq!(
        TransparentLockHash::from_bytes(message.lock_hash.as_slice().try_into()?),
        TransparentLockHash::of_post_quantum(0, 7, &[0x5c; 32])
    );
    Ok(())
}

#[test]
fn unspent_output_decode_refuses_a_lock_hash_of_another_lock() {
    let script_output = unspent_output_with_lock(TransparentLock::script(vec![0x51]));
    let post_quantum_output = unspent_output_with_lock(TransparentLock::PostQuantum {
        format: 0,
        scheme: 1,
        commitment: [0x51; 32],
    });
    let mut message = transparent_unspent_output_message(&script_output);
    message.lock_hash = post_quantum_output.lock_hash().as_bytes().to_vec();
    assert_eq!(
        transparent_unspent_output_from_message(message),
        Err(WalletWireDecodeError::LockHashMismatch {
            field: "transparent_unspent_output.lock_hash"
        })
    );
    let mut missing_lock = transparent_unspent_output_message(&script_output);
    missing_lock.lock = None;
    assert!(matches!(
        transparent_unspent_output_from_message(missing_lock),
        Err(WalletWireDecodeError::MissingField { .. })
    ));
    let mut wide_scheme = transparent_unspent_output_message(&post_quantum_output);
    if let Some(wallet::transparent_unspent_output::Lock::PostQuantum(lock)) = &mut wide_scheme.lock
    {
        lock.scheme = 256;
    }
    assert!(matches!(
        transparent_unspent_output_from_message(wide_scheme),
        Err(WalletWireDecodeError::Overflow { .. })
    ));
}

#[test]
fn transparent_address_unspent_outputs_request_round_trips_at_epoch_id() -> eyre::Result<()> {
    let pinned = wallet::TransparentAddressUnspentOutputsRequest {
        address: Some(wallet::AddressLookup {
            selector: Some(wallet::address_lookup::Selector::LockHash(vec![0xAB; 32])),
        }),
        start_height: 7,
        at_epoch_id: Some(42),
        at_visible_tip: None,
    };
    assert_eq!(round_trip(&pinned)?.at_epoch_id, Some(42));

    let live = wallet::TransparentAddressUnspentOutputsRequest {
        at_epoch_id: None,
        ..pinned
    };
    assert_eq!(round_trip(&live)?.at_epoch_id, None);
    Ok(())
}

#[test]
fn transparent_address_tx_ids_chunk_item_round_trips_through_prost() -> eyre::Result<()> {
    let item = wallet::TransparentAddressTxIdsChunk {
        body: Some(wallet::transparent_address_tx_ids_chunk::Body::Item(
            wallet::TransparentAddressTxId {
                transaction_id: "55".repeat(32),
                block_height: 41,
                tx_index_in_block: 3,
                block_hash: "66".repeat(32),
                cursor: vec![0x01, 0x02],
            },
        )),
    };
    let decoded = round_trip(&item)?;
    assert!(matches!(
        decoded.body,
        Some(wallet::transparent_address_tx_ids_chunk::Body::Item(entry))
            if entry.block_height == 41 && entry.tx_index_in_block == 3
    ));
    Ok(())
}

#[test]
fn writer_status_response_round_trips_through_prost() -> eyre::Result<()> {
    let response = ingest::WriterStatusResponse {
        chain_view: Some(synthetic_chain_view()),
        network_name: "zcash-regtest".to_owned(),
        phase: ingest::WriterPhase::FollowingTip.into(),
        gap_blocks: Some(1),
        upstream_not_ready: Some(ops::UpstreamNotReadyDetail {
            upstream_committed_height: Some(42),
            upstream_estimated_height: Some(42),
            upstream_verification_progress: Some(1.0),
            upstream_health_source: "zebra_ready_endpoint".to_owned(),
            upstream_health_reason: "ok".to_owned(),
        }),
        reorg_window_exceeded: None,
        freshness: None,
        network_upgrade_schedule_revision: Some(7),
        network_upgrade_schedule_fingerprint: vec![7; 32],
        upstream_tip_regressed: None,
    };
    let decoded_response = round_trip(&response)?;

    assert_eq!(decoded_response.network_name, "zcash-regtest");
    assert_eq!(decoded_response.network_upgrade_schedule_revision, Some(7));
    assert_eq!(
        decoded_response.network_upgrade_schedule_fingerprint,
        vec![7; 32]
    );
    let decoded_chain_epoch = decoded_response
        .chain_view
        .clone()
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| eyre!("chain_view.chain_epoch missing"))?;
    assert_eq!(decoded_chain_epoch.chain_epoch_id, 7);
    assert_eq!(
        decoded_chain_epoch
            .visible_tip
            .ok_or_else(|| eyre!("visible_tip missing"))?
            .height,
        42
    );
    assert_eq!(
        decoded_chain_epoch
            .settled_tip
            .ok_or_else(|| eyre!("settled_tip missing"))?
            .height,
        40
    );
    assert_eq!(decoded_response.phase(), ingest::WriterPhase::FollowingTip);
    assert_eq!(decoded_response.gap_blocks, Some(1));
    let detail = decoded_response
        .upstream_not_ready
        .ok_or_else(|| eyre!("upstream_not_ready missing"))?;
    assert_eq!(detail.upstream_health_source, "zebra_ready_endpoint");
    assert_eq!(detail.upstream_health_reason, "ok");

    Ok(())
}

#[test]
fn checkpoint_build_plan_raw_blob_retention_round_trips_through_prost() -> eyre::Result<()> {
    let build_plan = ingest::CanonicalOwnerCheckpointBuildPlanEvidence {
        activation_fingerprint_version: 1,
        activation_fingerprint: vec![0x11; 32],
        reorg_window_blocks: 100,
        history_preceding_checkpoint: None,
        history_predecessor: None,
        build_tip: None,
        raw_blob_retention: "all".to_owned(),
    };

    assert_eq!(round_trip(&build_plan)?.raw_blob_retention, "all");
    Ok(())
}

#[test]
fn canonical_writer_status_admitted_schedule_round_trips_through_prost() -> eyre::Result<()> {
    let activations = zinder_core::NetworkUpgradeActivations::new(
        zinder_core::Network::ZcashTestnet,
        vec![
            zinder_core::NetworkUpgradeActivation {
                branch_id: zinder_core::ConsensusBranchId::new(0x37a5_165b),
                activation_height: zinder_core::BlockHeight::new(4_134_000),
                name: "NU6.3".to_owned(),
            },
            zinder_core::NetworkUpgradeActivation {
                branch_id: zinder_core::ConsensusBranchId::new(0x7719_0ad9),
                activation_height: zinder_core::BlockHeight::new(4_465_026),
                name: "NU7".to_owned(),
            },
        ],
    )?;
    let response = ingest::CanonicalWriterStatusResponse {
        network_name: "zcash-testnet".to_owned(),
        fence: None,
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: Some(
            zinder_proto::wire::encode_canonical_network_upgrade_schedule(&activations, 2),
        ),
        reorg_window_exceeded: None,
        tip_unconfirmed: false,
        canonical_store_damaged: None,
        upgrade_not_decodable: None,
        upstream_tip_regressed: None,
    };
    let schedule = round_trip(&response)?
        .network_upgrade_schedule
        .ok_or_else(|| eyre!("network_upgrade_schedule missing"))?;
    let (decoded, revision) = zinder_proto::wire::decode_canonical_network_upgrade_schedule(
        schedule,
        zinder_core::Network::ZcashTestnet,
    )?;

    assert_eq!(decoded, activations);
    assert_eq!(revision, 2);
    Ok(())
}

#[test]
fn writer_phase_enum_round_trips_each_variant() -> eyre::Result<()> {
    for phase in [
        ingest::WriterPhase::Unspecified,
        ingest::WriterPhase::AwaitingUpstream,
        ingest::WriterPhase::BulkCatchup,
        ingest::WriterPhase::FollowingTip,
    ] {
        let response = ingest::WriterStatusResponse {
            chain_view: None,
            network_name: "zcash-regtest".to_owned(),
            phase: phase.into(),
            gap_blocks: None,
            upstream_not_ready: None,
            reorg_window_exceeded: None,
            freshness: None,
            network_upgrade_schedule_revision: None,
            network_upgrade_schedule_fingerprint: Vec::new(),
            upstream_tip_regressed: None,
        };
        let decoded = round_trip(&response)?;
        assert_eq!(decoded.phase(), phase, "phase round-trip failed: {phase:?}");
    }

    Ok(())
}

#[test]
fn parked_writer_status_round_trips_its_reorg_halt_without_a_chain_view() -> eyre::Result<()> {
    let response = ingest::WriterStatusResponse {
        chain_view: None,
        network_name: "zcash-regtest".to_owned(),
        phase: ingest::WriterPhase::FollowingTip.into(),
        gap_blocks: None,
        upstream_not_ready: None,
        reorg_window_exceeded: Some(ops::ReorgWindowExceededDetail {
            depth: 1_001,
            configured: 1_000,
            covered: Some(1_000),
        }),
        freshness: None,
        network_upgrade_schedule_revision: None,
        network_upgrade_schedule_fingerprint: Vec::new(),
        upstream_tip_regressed: None,
    };
    let decoded = round_trip(&response)?;
    assert_eq!(decoded.chain_view, None);
    assert_eq!(
        decoded.reorg_window_exceeded,
        Some(ops::ReorgWindowExceededDetail {
            depth: 1_001,
            configured: 1_000,
            covered: Some(1_000),
        })
    );
    // A reader built before the field decodes the same bytes and sees only
    // the absent chain view.
    let legacy = ingest::WriterStatusResponse {
        reorg_window_exceeded: None,
        ..decoded
    };
    assert_eq!(round_trip(&legacy)?.chain_view, None);
    Ok(())
}

#[test]
fn parked_canonical_writer_status_round_trips_its_reorg_halt_with_the_frozen_fence()
-> eyre::Result<()> {
    let halt = ops::ReorgWindowExceededDetail {
        depth: 1_001,
        configured: 1_000,
        covered: Some(1_000),
    };
    let response = ingest::CanonicalWriterStatusResponse {
        network_name: "zcash-regtest".to_owned(),
        fence: Some(ingest::CanonicalWriterFence {
            chain_epoch_id: 7,
            event_sequence: 7,
            visible_tip_height: 2_000,
            ..ingest::CanonicalWriterFence::default()
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: None,
        reorg_window_exceeded: Some(halt),
        tip_unconfirmed: true,
        canonical_store_damaged: None,
        upgrade_not_decodable: None,
        upstream_tip_regressed: None,
    };
    let decoded = round_trip(&response)?;
    assert_eq!(decoded.reorg_window_exceeded, Some(halt));
    assert!(decoded.tip_unconfirmed);
    assert_eq!(
        decoded.fence.map(|fence| fence.visible_tip_height),
        Some(2_000)
    );
    Ok(())
}

#[test]
fn canonical_writer_status_round_trips_an_unconfirmed_tip() -> eyre::Result<()> {
    let response = ingest::CanonicalWriterStatusResponse {
        network_name: "zcash-regtest".to_owned(),
        fence: Some(ingest::CanonicalWriterFence {
            chain_epoch_id: 7,
            visible_tip_height: 2_000,
            ..ingest::CanonicalWriterFence::default()
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: None,
        reorg_window_exceeded: None,
        tip_unconfirmed: true,
        canonical_store_damaged: None,
        upgrade_not_decodable: None,
        upstream_tip_regressed: None,
    };
    let decoded = round_trip(&response)?;
    assert!(decoded.tip_unconfirmed);
    assert_eq!(decoded.reorg_window_exceeded, None);
    // A writer that predates the field encodes nothing, which decodes as a
    // confirmed tip.
    let legacy = ingest::CanonicalWriterStatusResponse {
        tip_unconfirmed: false,
        ..decoded
    };
    assert!(!round_trip(&legacy)?.tip_unconfirmed);
    Ok(())
}

#[test]
fn canonical_writer_status_round_trips_store_damage_beside_the_fence() -> eyre::Result<()> {
    let damage = zinder_proto::wire::canonical_store_damaged_detail(
        Some(BlockHeight::new(1_687_104)),
        Some(zinder_core::ShieldedProtocol::Orchard),
    );
    let response = ingest::CanonicalWriterStatusResponse {
        network_name: "zcash-regtest".to_owned(),
        fence: Some(ingest::CanonicalWriterFence {
            chain_epoch_id: 7,
            event_sequence: 7,
            visible_tip_height: 2_000,
            ..ingest::CanonicalWriterFence::default()
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: None,
        reorg_window_exceeded: None,
        tip_unconfirmed: false,
        canonical_store_damaged: Some(damage),
        upgrade_not_decodable: None,
        upstream_tip_regressed: None,
    };
    let decoded = round_trip(&response)?;
    assert_eq!(decoded, response);
    let decoded_damage = decoded
        .canonical_store_damaged
        .as_ref()
        .ok_or_else(|| eyre!("canonical_store_damaged missing"))?;
    assert_eq!(decoded_damage.height, Some(1_687_104));
    assert_eq!(
        zinder_proto::wire::canonical_store_damaged_pool(decoded_damage),
        Some(zinder_core::ShieldedProtocol::Orchard)
    );
    assert_eq!(
        decoded.fence.as_ref().map(|fence| fence.visible_tip_height),
        Some(2_000)
    );
    // Damage at an unknown height keeps the field set with no height, which
    // is apart from damage reported at height 0.
    let unlocated = ingest::CanonicalWriterStatusResponse {
        canonical_store_damaged: Some(zinder_proto::wire::canonical_store_damaged_detail(
            None, None,
        )),
        ..decoded.clone()
    };
    let decoded_unlocated = round_trip(&unlocated)?;
    assert_eq!(decoded_unlocated, unlocated);
    assert_eq!(
        decoded_unlocated
            .canonical_store_damaged
            .as_ref()
            .map(|damage| damage.height),
        Some(None)
    );
    // A writer that predates the field encodes nothing, which decodes as an
    // undamaged store.
    let legacy = ingest::CanonicalWriterStatusResponse {
        canonical_store_damaged: None,
        ..decoded
    };
    assert_eq!(round_trip(&legacy)?.canonical_store_damaged, None);
    Ok(())
}

#[test]
fn tree_state_checkpoint_response_round_trips_through_prost() -> eyre::Result<()> {
    let response = chain::TreeStateResponse {
        chain_view: Some(synthetic_chain_view()),
        height: 42,
        block_hash: "66".repeat(32),
        payload_bytes: br#"{"hash":"block"}"#.to_vec(),
        block_time_seconds: Some(1_774_668_700),
    };
    let decoded_response = round_trip(&response)?;

    assert_eq!(decoded_response.height, 42);
    assert_eq!(decoded_response.block_hash, "66".repeat(32));
    assert_eq!(decoded_response.payload_bytes, br#"{"hash":"block"}"#);
    assert_eq!(decoded_response.block_time_seconds, Some(1_774_668_700));
    assert!(decoded_response.chain_view.is_some());

    Ok(())
}

/// Locks the wallet-plane txid wire-shape contract.
///
/// Every wallet-plane `transaction_id` wire field must carry the
/// canonical RPC-form hex encoded through
/// [`encode_rpc_transaction_id_hex`], and consumers must be able to
/// decode it back with [`decode_rpc_transaction_id_hex`] into the same
/// internal-form `TransactionId` the upstream observed. A regression to
/// internal byte order on the wire (the bug ADR-0009 fixes) fails this
/// test deterministically because the assert compares against the RPC-
/// form string a Zexplorer user paste would produce.
#[test]
fn transaction_id_wire_field_carries_rpc_form_hex() -> eyre::Result<()> {
    let internal_txid = TransactionId::from_bytes([
        0x36, 0x94, 0x55, 0xb7, 0x8a, 0xfc, 0xa3, 0xdc, 0xb5, 0x2b, 0xec, 0xfd, 0x38, 0x72, 0xba,
        0xf5, 0xd0, 0x51, 0xb3, 0x2e, 0x81, 0x65, 0xbc, 0x2c, 0x79, 0x61, 0x06, 0x9e, 0xe6, 0x0c,
        0xca, 0xc3,
    ]);
    let canonical_rpc_form = "c3ca0ce69e0661792cbc65812eb351d0f5ba7238fdec2bb5dca3fc8ab7559436";

    let request = chain::TransactionRequest {
        transaction_id: encode_rpc_transaction_id_hex(internal_txid),
        at_epoch_id: None,
        at_visible_tip: None,
        status_only: false,
    };
    let decoded_request = round_trip(&request)?;
    assert_eq!(decoded_request.transaction_id, canonical_rpc_form);
    assert_eq!(
        decode_rpc_transaction_id_hex(&decoded_request.transaction_id)?,
        internal_txid,
    );

    let accepted = chain::BroadcastAccepted {
        transaction_id: encode_rpc_transaction_id_hex(internal_txid),
    };
    let decoded_accepted = round_trip(&accepted)?;
    assert_eq!(decoded_accepted.transaction_id, canonical_rpc_form);

    Ok(())
}

/// Locks the wallet-plane block-hash wire-shape contract.
///
/// Two responses carry block hashes on different wire shapes
/// (`ChainEpoch.visible_tip.hash` and `BlockId.block_hash`); both must
/// encode the canonical RPC form so the consumer can compare strings
/// byte-for-byte without knowing which response produced the field.
#[test]
fn block_hash_wire_field_carries_rpc_form_hex() -> eyre::Result<()> {
    let internal_block_hash = BlockHash::from_bytes([
        0xee, 0xce, 0xfc, 0x22, 0xf4, 0xa0, 0x9f, 0xe4, 0x30, 0x6f, 0x40, 0xaf, 0xa3, 0xa6, 0xf3,
        0xdb, 0x17, 0x3f, 0x1a, 0x5e, 0x3a, 0x0c, 0xcc, 0x3d, 0x8f, 0xeb, 0x22, 0xc6, 0xba, 0xf1,
        0x33, 0x00,
    ]);
    let canonical_rpc_form = "0033f1bac622eb8f3dcc0c3a5e1a3f17dbf3a6a3af406f30e49fa0f422fcceee";

    let block_id = chain::BlockId {
        height: 4_031_230,
        block_hash: encode_rpc_block_hash_hex(internal_block_hash),
    };
    let decoded_block_id = round_trip(&block_id)?;
    assert_eq!(decoded_block_id.block_hash, canonical_rpc_form);
    assert_eq!(
        decode_rpc_block_hash_hex(&decoded_block_id.block_hash)?,
        internal_block_hash,
    );

    Ok(())
}

fn synthetic_chain_epoch() -> chain::ChainEpoch {
    chain::ChainEpoch {
        chain_epoch_id: 7,
        network_name: "zcash-regtest".to_owned(),
        artifact_schema_version: 1,
        created_at_millis: 1_774_670_400_000,
        visible_tip: Some(chain::BlockTip {
            height: 42,
            hash: "11".repeat(32),
        }),
        settled_tip: Some(chain::BlockTip {
            height: 40,
            hash: "22".repeat(32),
        }),
        sapling_commitment_tree_size: 0,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 99,
    }
}

fn synthetic_chain_view() -> chain::ChainView {
    chain::ChainView {
        coverage: None,
        chain_epoch: Some(synthetic_chain_epoch()),
        materialized_tip: None,
        upstream_tip: None,
        materialized_views: None,
        freshness: None,
    }
}

#[test]
fn transparent_spend_round_trips_through_prost() -> eyre::Result<()> {
    let spending_transaction_id = TransactionId::from_bytes([0xAB; 32]);
    let spending_block_hash = BlockHash::from_bytes([0xCD; 32]);
    let spend = chain::TransparentSpend {
        spent_outpoint: Some(chain::OutPoint {
            transaction_id: "11".repeat(32),
            output_index: 3,
        }),
        spending_transaction_id: encode_rpc_transaction_id_hex(spending_transaction_id),
        input_index: 2,
        spending_block: Some(chain::BlockTip {
            height: 808,
            hash: encode_rpc_block_hash_hex(spending_block_hash),
        }),
    };

    let decoded = round_trip(&spend)?;

    let spent_outpoint = decoded
        .spent_outpoint
        .as_ref()
        .ok_or_else(|| eyre!("decoded spend is missing its spent outpoint"))?;
    assert_eq!(spent_outpoint.transaction_id, "11".repeat(32));
    assert_eq!(spent_outpoint.output_index, 3);
    assert_eq!(decoded.input_index, 2);
    assert_eq!(
        decode_rpc_transaction_id_hex(&decoded.spending_transaction_id)?,
        spending_transaction_id
    );
    let spending_block = decoded
        .spending_block
        .as_ref()
        .ok_or_else(|| eyre!("decoded spend is missing its spending block"))?;
    assert_eq!(spending_block.height, 808);
    assert_eq!(
        decode_rpc_block_hash_hex(&spending_block.hash)?,
        spending_block_hash
    );
    Ok(())
}

#[test]
fn transparent_outpoint_spend_status_request_round_trips_outpoints_and_pin() -> eyre::Result<()> {
    let outpoints = [
        TransparentOutPoint::new(TransactionId::from_bytes([0x11; 32]), 0),
        TransparentOutPoint::new(TransactionId::from_bytes([0x22; 32]), 7),
    ];
    let request = wallet::TransparentOutpointSpendStatusRequest {
        outpoints: outpoints.iter().map(outpoint_message).collect(),
        at_epoch_id: Some(42),
        at_visible_tip: None,
    };

    let decoded = round_trip(&request)?;

    assert_eq!(decoded, request);
    assert_eq!(decoded.at_epoch_id, Some(42));
    let decoded_outpoints = decoded
        .outpoints
        .iter()
        .map(|outpoint| {
            zinder_proto::wire::outpoint_from_message("outpoints.transaction_id", outpoint)
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(decoded_outpoints, outpoints);
    Ok(())
}

#[test]
fn transparent_outpoint_spend_status_response_round_trips_every_status() -> eyre::Result<()> {
    let spent_by = TransparentOutpointSpendStatus::SpentBy {
        transaction_id: TransactionId::from_bytes([0xAB; 32]),
        input_kind: TransparentInputKind::Script,
        input_index: 2,
        block: BlockId::new(BlockHeight::new(808), BlockHash::from_bytes([0xCD; 32])),
    };
    let spent_by_post_quantum_input = TransparentOutpointSpendStatus::SpentBy {
        transaction_id: TransactionId::from_bytes([0xAC; 32]),
        input_kind: TransparentInputKind::PostQuantum,
        input_index: 0,
        block: BlockId::new(BlockHeight::new(809), BlockHash::from_bytes([0xCE; 32])),
    };
    let entries = [
        (
            TransparentOutPoint::new(TransactionId::from_bytes([0x01; 32]), 0),
            TransparentOutpointSpendStatus::Unspent,
        ),
        (
            TransparentOutPoint::new(TransactionId::from_bytes([0x02; 32]), 1),
            spent_by,
        ),
        (
            TransparentOutPoint::new(TransactionId::from_bytes([0x03; 32]), 2),
            TransparentOutpointSpendStatus::NotFound,
        ),
        (
            TransparentOutPoint::new(TransactionId::from_bytes([0x04; 32]), 3),
            spent_by_post_quantum_input,
        ),
    ];
    let response = wallet::TransparentOutpointSpendStatusResponse {
        chain_view: Some(synthetic_chain_view()),
        entries: entries
            .iter()
            .map(|(outpoint, status)| {
                transparent_outpoint_spend_status_entry_message(outpoint, *status)
            })
            .collect(),
    };

    let decoded = round_trip(&response)?;

    assert_eq!(decoded, response);
    let decoded_entries = decoded
        .entries
        .iter()
        .map(transparent_outpoint_spend_status_entry_from_message)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(decoded_entries, entries);
    let spent_message = decoded
        .entries
        .get(1)
        .and_then(|entry| entry.status.as_ref())
        .ok_or_else(|| eyre!("decoded response is missing the spent entry"))?;
    let wallet::transparent_outpoint_spend_status_entry::Status::SpentBy(spent_message) =
        spent_message
    else {
        return Err(eyre!("second entry must decode as spent_by"));
    };
    assert_eq!(spent_message.spending_transaction_id, "ab".repeat(32));
    assert!(!spent_message.post_quantum_input);
    assert_eq!(
        spent_message
            .block
            .as_ref()
            .map(|block| block.block_hash.as_str()),
        Some("cd".repeat(32).as_str())
    );
    let Some(wallet::transparent_outpoint_spend_status_entry::Status::SpentBy(post_quantum_spend)) =
        decoded
            .entries
            .get(3)
            .and_then(|entry| entry.status.as_ref())
    else {
        return Err(eyre!("fourth entry must decode as spent_by"));
    };
    assert!(post_quantum_spend.post_quantum_input);
    assert_eq!(post_quantum_spend.input_index, 0);
    Ok(())
}

#[test]
fn transparent_outpoint_spend_status_entry_requires_a_status() {
    let entry = wallet::TransparentOutpointSpendStatusEntry {
        outpoint: Some(outpoint_message(&TransparentOutPoint::new(
            TransactionId::from_bytes([0x01; 32]),
            0,
        ))),
        status: None,
    };

    assert_eq!(
        transparent_outpoint_spend_status_entry_from_message(&entry),
        Err(WalletWireDecodeError::MissingField {
            field: "entries.status",
        })
    );
}

#[test]
fn transparent_address_tx_ids_request_ignores_the_retired_descending_flag() -> eyre::Result<()> {
    let request = wallet::TransparentAddressTxIdsInRangeRequest {
        address: Some(wallet::AddressLookup {
            selector: Some(wallet::address_lookup::Selector::LockHash(vec![0x5A; 32])),
        }),
        start_height: 10,
        end_height: 20,
        max_entries: 50,
        from_cursor: vec![0x01, 0x02],
    };

    let decoded = round_trip(&request)?;

    assert_eq!(decoded, request);
    // Field 6 carried the removed `descending` flag. A request from an older
    // client that set it decodes to the same ascending request.
    let mut encoded_with_retired_flag = request.encode_to_vec();
    encoded_with_retired_flag.extend_from_slice(&[0x30, 0x01]);
    assert_eq!(
        wallet::TransparentAddressTxIdsInRangeRequest::decode(
            encoded_with_retired_flag.as_slice()
        )?,
        request
    );
    Ok(())
}

#[test]
fn event_stream_start_round_trips_each_position() -> eyre::Result<()> {
    let after_cursor = chain::EventStreamStart {
        position: Some(chain::event_stream_start::Position::AfterCursor(vec![
            0xAB;
            82
        ])),
    };
    assert_eq!(
        round_trip(&after_cursor)?.position,
        Some(chain::event_stream_start::Position::AfterCursor(vec![
            0xAB;
            82
        ]))
    );

    let earliest = chain::EventStreamStart {
        position: Some(chain::event_stream_start::Position::EarliestRetained(
            chain::EarliestRetained {},
        )),
    };
    assert!(matches!(
        round_trip(&earliest)?.position,
        Some(chain::event_stream_start::Position::EarliestRetained(_))
    ));

    let live_tail = chain::EventStreamStart {
        position: Some(chain::event_stream_start::Position::LiveTail(
            chain::LiveTail {},
        )),
    };
    assert!(matches!(
        round_trip(&live_tail)?.position,
        Some(chain::event_stream_start::Position::LiveTail(_))
    ));

    let unset = chain::EventStreamStart { position: None };
    assert!(round_trip(&unset)?.position.is_none());

    Ok(())
}

#[test]
fn chain_events_request_round_trips_start_and_family() -> eyre::Result<()> {
    let request = chain::ChainEventsRequest {
        start: Some(chain::EventStreamStart {
            position: Some(chain::event_stream_start::Position::LiveTail(
                chain::LiveTail {},
            )),
        }),
        family: chain::ChainEventStreamFamily::Settled as i32,
    };
    let decoded = round_trip(&request)?;

    assert!(matches!(
        decoded.start.and_then(|start| start.position),
        Some(chain::event_stream_start::Position::LiveTail(_))
    ));
    assert_eq!(
        decoded.family,
        chain::ChainEventStreamFamily::Settled as i32
    );
    Ok(())
}

#[test]
fn transparent_address_chain_events_request_round_trips_addresses() -> eyre::Result<()> {
    let request = wallet::TransparentAddressChainEventsRequest {
        start: Some(chain::EventStreamStart {
            position: Some(chain::event_stream_start::Position::AfterCursor(vec![
                7;
                16
            ])),
        }),
        family: chain::ChainEventStreamFamily::Visible as i32,
        addresses: vec![
            wallet::AddressLookup {
                selector: Some(wallet::address_lookup::Selector::Address(
                    "t1deadbeef".to_owned(),
                )),
            },
            wallet::AddressLookup {
                selector: Some(wallet::address_lookup::Selector::LockHash(vec![0x5c; 32])),
            },
        ],
    };
    let decoded = round_trip(&request)?;

    assert!(matches!(
        decoded.start.and_then(|start| start.position),
        Some(chain::event_stream_start::Position::AfterCursor(cursor)) if cursor == vec![7; 16]
    ));
    assert_eq!(
        decoded.family,
        chain::ChainEventStreamFamily::Visible as i32
    );
    assert_eq!(decoded.addresses, request.addresses);
    Ok(())
}

#[test]
fn mempool_events_request_round_trips_start() -> eyre::Result<()> {
    let request = chain::MempoolEventsRequest {
        start: Some(chain::EventStreamStart {
            position: Some(chain::event_stream_start::Position::AfterCursor(vec![
                0x0F;
                82
            ])),
        }),
    };
    let decoded = round_trip(&request)?;

    assert_eq!(
        decoded.start.and_then(|start| start.position),
        Some(chain::event_stream_start::Position::AfterCursor(vec![
            0x0F;
            82
        ]))
    );
    Ok(())
}

#[test]
fn mempool_snapshot_response_round_trips_events_resume_cursor() -> eyre::Result<()> {
    let response = chain::MempoolSnapshotResponse {
        chain_view: Some(chain::ChainView {
            coverage: None,
            chain_epoch: Some(synthetic_chain_epoch()),
            materialized_tip: None,
            upstream_tip: None,
            materialized_views: None,
            freshness: None,
        }),
        events_resume_cursor: vec![0xC4; 82],
        snapshot_age_millis: 250,
        entries: Vec::new(),
        next_cursor: vec![0xD5; 114],
        source_tip: Some(chain::BlockTip {
            height: 100,
            hash: "11".repeat(32),
        }),
    };
    let decoded = round_trip(&response)?;

    assert_eq!(decoded.events_resume_cursor, vec![0xC4; 82]);
    assert_eq!(decoded.snapshot_age_millis, 250);
    assert_eq!(decoded.next_cursor, vec![0xD5; 114]);
    assert_eq!(decoded.source_tip.map(|tip| tip.height), Some(100));
    Ok(())
}

#[test]
fn chain_value_pools_response_preserves_source_tip_presence() -> eyre::Result<()> {
    let response = chain::ChainValuePoolsAtTipResponse {
        chain_view: None,
        pools: vec![chain::ChainValuePool {
            id: "transparent".to_owned(),
            monitored: true,
            chain_value_zat: Some(42),
        }],
        source_tip: Some(chain::BlockTip {
            height: 1_234,
            hash: "ab".repeat(32),
        }),
    };
    let decoded = round_trip(&response)?;
    let source_tip = decoded
        .source_tip
        .ok_or_else(|| eyre!("source_tip missing"))?;

    assert_eq!(source_tip.height, 1_234);
    assert_eq!(source_tip.hash, "ab".repeat(32));
    assert!(
        round_trip(&chain::ChainValuePoolsAtTipResponse::default())?
            .source_tip
            .is_none()
    );
    assert!(
        chain::ChainValuePoolsAtTipResponse::decode([0x18, 0x2a].as_slice())?
            .source_tip
            .is_none()
    );
    Ok(())
}

#[test]
fn ops_server_info_round_trips_contract_revision() -> eyre::Result<()> {
    let server_info = ops::ServerInfo {
        network: "zcash-regtest".to_owned(),
        service_name: "zinder-query".to_owned(),
        service_version: "0.1.0".to_owned(),
        build_git_commit: "0123456789abcdef0123456789abcdef01234567".to_owned(),
        capabilities: vec![zinder_proto::capabilities::CHAIN_EVENTS_CHAIN_V1.to_owned()],
        contract_revision: zinder_proto::CONTRACT_REVISION,
    };
    let decoded = round_trip(&server_info)?;

    assert_eq!(decoded.contract_revision, zinder_proto::CONTRACT_REVISION);
    assert_eq!(
        decoded.build_git_commit,
        "0123456789abcdef0123456789abcdef01234567"
    );
    // Fields 6 and 7 carried the removed materialized-view preset and
    // identities. A descriptor from an older server decodes without them.
    let mut encoded_with_retired_fields = server_info.encode_to_vec();
    encoded_with_retired_fields.extend_from_slice(&[0x32, 0x06]);
    encoded_with_retired_fields.extend_from_slice(b"wallet");
    encoded_with_retired_fields.extend_from_slice(&[0x3A, 0x02]);
    encoded_with_retired_fields.extend_from_slice(b"id");
    assert_eq!(
        ops::ServerInfo::decode(encoded_with_retired_fields.as_slice())?,
        server_info
    );
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_explorer_view_identities() -> eyre::Result<()> {
    let report = ops::ReadinessReport {
        cause: ops::ReadinessCause::Ready as i32,
        current_height: Some(42),
        target_height: Some(42),
        detail: None,
        materialized_view_identities: vec!["block_summary".to_owned()],
        degraded: Vec::new(),
        served_epoch_age_seconds: None,
        active_node: None,
    };

    let decoded = round_trip(&report)?;

    assert_eq!(decoded, report);
    Ok(())
}

#[test]
fn ops_syncing_detail_round_trips_the_follow_wait_reason() -> eyre::Result<()> {
    for wait_reason in [
        None,
        Some(ops::FollowWaitReason::MempoolHydrationAtTip),
        Some(ops::FollowWaitReason::CanonicalProgress),
    ] {
        let detail = ops::SyncingDetail {
            lag_blocks: None,
            wait_reason: wait_reason.map(|reason| reason as i32),
        };
        assert_eq!(round_trip(&detail)?, detail);
    }
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_the_active_node_endpoint() -> eyre::Result<()> {
    let report = ops::ReadinessReport {
        cause: ops::ReadinessCause::Ready as i32,
        current_height: Some(42),
        target_height: Some(42),
        detail: None,
        materialized_view_identities: Vec::new(),
        degraded: Vec::new(),
        served_epoch_age_seconds: None,
        active_node: Some(ops::ActiveNodeEndpoint { position: 1 }),
    };

    let decoded = round_trip(&report)?;

    assert_eq!(decoded, report);
    assert_eq!(
        decoded.active_node.map(|active_node| active_node.position),
        Some(1)
    );
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_a_wallet_transition_limit_park() -> eyre::Result<()> {
    let report = ops::ReadinessReport {
        cause: ops::ReadinessCause::WalletTransitionLimitExceeded as i32,
        current_height: Some(4_602_673),
        target_height: Some(4_602_680),
        detail: Some(ops::ReadinessCauseDetail {
            payload: Some(
                ops::readiness_cause_detail::Payload::WalletTransitionLimitExceeded(
                    ops::WalletTransitionLimitExceededDetail {
                        required_bytes: 541_122_672,
                        configured_bytes: 536_870_912,
                    },
                ),
            ),
        }),
        materialized_view_identities: Vec::new(),
        degraded: Vec::new(),
        served_epoch_age_seconds: None,
        active_node: None,
    };

    let decoded = round_trip(&report)?;

    assert_eq!(decoded, report);
    assert_eq!(
        ops::ReadinessCause::try_from(20)?,
        ops::ReadinessCause::WalletTransitionLimitExceeded
    );
    assert_eq!(
        ops::ReadinessCause::WalletTransitionLimitExceeded.as_str_name(),
        "READINESS_CAUSE_WALLET_TRANSITION_LIMIT_EXCEEDED"
    );
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_a_retained_history_shortfall() -> eyre::Result<()> {
    for earliest_retained_height in [
        Some(BlockHeight::new(0)),
        Some(BlockHeight::new(1_901)),
        None,
    ] {
        let report = ops::ReadinessReport {
            cause: ops::ReadinessCause::NodeRetainedHistoryInsufficient as i32,
            current_height: Some(2_000),
            target_height: Some(2_004),
            detail: Some(ops::ReadinessCauseDetail {
                payload: Some(
                    ops::readiness_cause_detail::Payload::NodeRetainedHistoryInsufficient(
                        zinder_proto::wire::node_retained_history_insufficient_detail(
                            earliest_retained_height,
                            BlockHeight::new(1_900),
                        ),
                    ),
                ),
            }),
            materialized_view_identities: Vec::new(),
            degraded: Vec::new(),
            served_epoch_age_seconds: None,
            active_node: None,
        };

        let decoded = round_trip(&report)?;

        assert_eq!(decoded, report);
        let Some(ops::readiness_cause_detail::Payload::NodeRetainedHistoryInsufficient(detail)) =
            decoded.detail.and_then(|detail| detail.payload)
        else {
            return Err(eyre!("decoded report lost its retained-history detail"));
        };
        assert_eq!(
            detail.earliest_retained_height,
            earliest_retained_height.map(BlockHeight::value)
        );
        assert_eq!(detail.required_recovery_floor, 1_900);
    }
    assert_eq!(
        ops::ReadinessCause::try_from(22)?,
        ops::ReadinessCause::NodeRetainedHistoryInsufficient
    );
    assert_eq!(
        ops::ReadinessCause::NodeRetainedHistoryInsufficient.as_str_name(),
        "READINESS_CAUSE_NODE_RETAINED_HISTORY_INSUFFICIENT"
    );
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_an_undecodable_upgrade() -> eyre::Result<()> {
    for transaction_version in [None, Some(7)] {
        let park = ops::UpgradeNotDecodableDetail {
            height: 3_000_000,
            consensus_branch_id: 0xFFFF_FFFF,
            transaction_version,
        };
        let report = ops::ReadinessReport {
            cause: ops::ReadinessCause::UpgradeNotDecodable as i32,
            current_height: Some(2_999_999),
            target_height: None,
            detail: Some(ops::ReadinessCauseDetail {
                payload: Some(ops::readiness_cause_detail::Payload::UpgradeNotDecodable(
                    park,
                )),
            }),
            materialized_view_identities: Vec::new(),
            degraded: Vec::new(),
            served_epoch_age_seconds: None,
            active_node: None,
        };

        let decoded = round_trip(&report)?;

        assert_eq!(decoded, report);
        let Some(ops::readiness_cause_detail::Payload::UpgradeNotDecodable(decoded_park)) =
            decoded.detail.and_then(|detail| detail.payload)
        else {
            return Err(eyre!("decoded report lost its undecodable-upgrade detail"));
        };
        assert_eq!(decoded_park, park);
    }
    assert_eq!(
        ops::ReadinessCause::try_from(23)?,
        ops::ReadinessCause::UpgradeNotDecodable
    );
    assert_eq!(
        ops::ReadinessCause::UpgradeNotDecodable.as_str_name(),
        "READINESS_CAUSE_UPGRADE_NOT_DECODABLE"
    );
    Ok(())
}

#[test]
fn canonical_writer_status_round_trips_an_undecodable_upgrade_beside_the_fence() -> eyre::Result<()>
{
    let park = ops::UpgradeNotDecodableDetail {
        height: 2_001,
        consensus_branch_id: 0xFFFF_FFFF,
        transaction_version: None,
    };
    let response = ingest::CanonicalWriterStatusResponse {
        network_name: "zcash-regtest".to_owned(),
        fence: Some(ingest::CanonicalWriterFence {
            chain_epoch_id: 7,
            event_sequence: 7,
            visible_tip_height: 2_000,
            ..ingest::CanonicalWriterFence::default()
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: None,
        reorg_window_exceeded: None,
        tip_unconfirmed: false,
        canonical_store_damaged: None,
        upgrade_not_decodable: Some(park),
        upstream_tip_regressed: None,
    };
    let decoded = round_trip(&response)?;
    assert_eq!(decoded, response);
    // A writer that predates the field encodes nothing, which decodes as a
    // writer that decodes every block it reached.
    let legacy = ingest::CanonicalWriterStatusResponse {
        upgrade_not_decodable: None,
        ..decoded
    };
    assert_eq!(round_trip(&legacy)?.upgrade_not_decodable, None);
    Ok(())
}

#[test]
fn canonical_writer_status_and_readiness_report_round_trip_upstream_tip_regression()
-> eyre::Result<()> {
    let regression = ops::UpstreamTipRegressedDetail {
        local_tip_height: 255,
        observed_tip_height: 252,
    };
    let canonical_status = ingest::CanonicalWriterStatusResponse {
        network_name: "zcash-regtest".to_owned(),
        fence: Some(ingest::CanonicalWriterFence {
            chain_epoch_id: 7,
            event_sequence: 7,
            visible_tip_height: 255,
            ..ingest::CanonicalWriterFence::default()
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: None,
        reorg_window_exceeded: None,
        tip_unconfirmed: true,
        canonical_store_damaged: None,
        upgrade_not_decodable: None,
        upstream_tip_regressed: Some(regression),
    };
    let decoded_canonical = round_trip(&canonical_status)?;
    assert_eq!(decoded_canonical, canonical_status);
    let legacy_canonical = ingest::CanonicalWriterStatusResponse {
        upstream_tip_regressed: None,
        ..decoded_canonical
    };
    assert_eq!(round_trip(&legacy_canonical)?.upstream_tip_regressed, None);

    let writer_status = ingest::WriterStatusResponse {
        network_name: "zcash-regtest".to_owned(),
        upstream_tip_regressed: Some(regression),
        ..ingest::WriterStatusResponse::default()
    };
    assert_eq!(round_trip(&writer_status)?, writer_status);

    let report = ops::ReadinessReport {
        cause: ops::ReadinessCause::UpstreamTipRegressed as i32,
        current_height: Some(255),
        target_height: Some(252),
        detail: Some(ops::ReadinessCauseDetail {
            payload: Some(ops::readiness_cause_detail::Payload::UpstreamTipRegressed(
                regression,
            )),
        }),
        materialized_view_identities: Vec::new(),
        degraded: Vec::new(),
        served_epoch_age_seconds: None,
        active_node: None,
    };
    assert_eq!(round_trip(&report)?, report);
    assert_eq!(
        ops::ReadinessCause::try_from(24)?,
        ops::ReadinessCause::UpstreamTipRegressed
    );
    assert_eq!(
        ops::ReadinessCause::UpstreamTipRegressed.as_str_name(),
        "READINESS_CAUSE_UPSTREAM_TIP_REGRESSED"
    );
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_canonical_store_damage() -> eyre::Result<()> {
    let report = ops::ReadinessReport {
        cause: ops::ReadinessCause::CanonicalStoreDamaged as i32,
        current_height: Some(4_602_673),
        target_height: None,
        detail: Some(ops::ReadinessCauseDetail {
            payload: Some(ops::readiness_cause_detail::Payload::CanonicalStoreDamaged(
                zinder_proto::wire::canonical_store_damaged_detail(
                    Some(BlockHeight::new(1_687_104)),
                    None,
                ),
            )),
        }),
        materialized_view_identities: Vec::new(),
        degraded: Vec::new(),
        served_epoch_age_seconds: None,
        active_node: None,
    };

    let decoded = round_trip(&report)?;

    assert_eq!(decoded, report);
    assert_eq!(
        ops::ReadinessCause::try_from(21)?,
        ops::ReadinessCause::CanonicalStoreDamaged
    );
    assert_eq!(
        ops::ReadinessCause::CanonicalStoreDamaged.as_str_name(),
        "READINESS_CAUSE_CANONICAL_STORE_DAMAGED"
    );
    Ok(())
}

#[test]
fn ops_readiness_report_round_trips_degraded_dependencies_and_served_epoch_age() -> eyre::Result<()>
{
    let report = ops::ReadinessReport {
        cause: ops::ReadinessCause::Ready as i32,
        current_height: Some(4_602_673),
        target_height: Some(4_602_673),
        detail: None,
        materialized_view_identities: Vec::new(),
        degraded: vec![
            ops::ReadinessDependency {
                input: "node_source".to_owned(),
                cause: ops::ReadinessCause::NodeUnavailable as i32,
                detail: Some(ops::ReadinessCauseDetail {
                    payload: Some(ops::readiness_cause_detail::Payload::NodeUnavailable(
                        ops::NodeUnavailableDetail {
                            failure_class: "node_unreachable".to_owned(),
                            last_reason: "connection refused".to_owned(),
                            consecutive_failures: 4,
                            outage_seconds: 45,
                        },
                    )),
                }),
            },
            ops::ReadinessDependency {
                input: "ingest_control".to_owned(),
                cause: ops::ReadinessCause::IngestControlUnavailable as i32,
                detail: None,
            },
        ],
        served_epoch_age_seconds: Some(900),
        active_node: None,
    };

    let decoded = round_trip(&report)?;

    assert_eq!(decoded, report);
    Ok(())
}

fn round_trip<MessageType>(message: &MessageType) -> Result<MessageType, prost::DecodeError>
where
    MessageType: Message + Default,
{
    let encoded_message = message.encode_to_vec();
    MessageType::decode(encoded_message.as_slice())
}

#[cfg(feature = "grpc")]
#[test]
fn tree_state_replay_refusal_is_resource_exhausted_and_retryable() -> eyre::Result<()> {
    let reason = ops::ErrorReason::TreeStateReplayLimitReached;
    assert_eq!(reason.as_str_name(), "TREE_STATE_REPLAY_LIMIT_REACHED");
    assert_eq!(
        ops::ErrorReason::from_str_name("TREE_STATE_REPLAY_LIMIT_REACHED"),
        Some(reason)
    );
    assert_eq!(ops::ErrorReason::try_from(54)?, reason);
    let policy = zinder_proto::reason_policy(reason);
    assert_eq!(policy.code, tonic::Code::ResourceExhausted);
    assert_eq!(
        policy.retry,
        zinder_proto::RetryDisposition::RetryAfterBackoff
    );
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn broadcast_budget_refusal_is_unavailable_and_retryable() -> eyre::Result<()> {
    let reason = ops::ErrorReason::BroadcastBudgetExhausted;
    assert_eq!(reason.as_str_name(), "BROADCAST_BUDGET_EXHAUSTED");
    assert_eq!(
        ops::ErrorReason::from_str_name("BROADCAST_BUDGET_EXHAUSTED"),
        Some(reason)
    );
    assert_eq!(ops::ErrorReason::try_from(55)?, reason);
    let policy = zinder_proto::reason_policy(reason);
    assert_eq!(policy.code, tonic::Code::Unavailable);
    assert_eq!(
        policy.retry,
        zinder_proto::RetryDisposition::RetryAfterBackoff
    );
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn compact_block_stream_limit_refusal_is_resource_exhausted_and_retryable() -> eyre::Result<()> {
    let reason = ops::ErrorReason::CompactBlockStreamLimitReached;
    assert_eq!(reason.as_str_name(), "COMPACT_BLOCK_STREAM_LIMIT_REACHED");
    assert_eq!(
        ops::ErrorReason::from_str_name("COMPACT_BLOCK_STREAM_LIMIT_REACHED"),
        Some(reason)
    );
    assert_eq!(ops::ErrorReason::try_from(56)?, reason);
    let policy = zinder_proto::reason_policy(reason);
    assert_eq!(policy.code, tonic::Code::ResourceExhausted);
    assert_eq!(
        policy.retry,
        zinder_proto::RetryDisposition::RetryAfterBackoff
    );
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn compact_block_stream_limit_status_carries_error_info_through_detail_bytes() -> eyre::Result<()> {
    use tonic_types::StatusExt as _;

    let status = zinder_proto::status_for_reason(
        ops::ErrorReason::CompactBlockStreamLimitReached,
        "compact-block stream limit reached",
    );
    // Rebuild the status from its encoded `google.rpc.Status` detail bytes, as
    // a remote peer receives it.
    let received = tonic::Status::with_details(
        status.code(),
        status.message().to_owned(),
        status.details().to_vec().into(),
    );

    assert_eq!(received.code(), tonic::Code::ResourceExhausted);
    let error_info = received
        .get_details_error_info()
        .ok_or_else(|| eyre!("the status carries no google.rpc.ErrorInfo"))?;
    assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(error_info.domain, "zinder.dev");
    assert_eq!(error_info.reason, "COMPACT_BLOCK_STREAM_LIMIT_REACHED");
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn node_rate_limited_refusal_is_unavailable_and_retryable() -> eyre::Result<()> {
    use tonic_types::StatusExt as _;

    let reason = ops::ErrorReason::NodeRateLimited;
    assert_eq!(reason.as_str_name(), "NODE_RATE_LIMITED");
    assert_eq!(
        ops::ErrorReason::from_str_name("NODE_RATE_LIMITED"),
        Some(reason)
    );
    assert_eq!(ops::ErrorReason::try_from(57)?, reason);
    let policy = zinder_proto::reason_policy(reason);
    assert_eq!(policy.code, tonic::Code::Unavailable);
    assert_eq!(
        policy.retry,
        zinder_proto::RetryDisposition::RetryAfterBackoff
    );

    let status = zinder_proto::status_for_reason(reason, "node rate-limited the call");
    let received = tonic::Status::with_details(
        status.code(),
        status.message().to_owned(),
        status.details().to_vec().into(),
    );
    assert_eq!(received.code(), tonic::Code::Unavailable);
    let error_info = received
        .get_details_error_info()
        .ok_or_else(|| eyre!("the status carries no google.rpc.ErrorInfo"))?;
    assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(error_info.reason, "NODE_RATE_LIMITED");
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn served_tip_mismatch_refusal_is_unavailable_and_retryable() -> eyre::Result<()> {
    use tonic_types::StatusExt as _;

    let reason = ops::ErrorReason::ServedTipMismatch;
    assert_eq!(reason.as_str_name(), "SERVED_TIP_MISMATCH");
    assert_eq!(
        ops::ErrorReason::from_str_name("SERVED_TIP_MISMATCH"),
        Some(reason)
    );
    assert_eq!(ops::ErrorReason::try_from(59)?, reason);
    let policy = zinder_proto::reason_policy(reason);
    assert_eq!(policy.code, tonic::Code::Unavailable);
    assert_eq!(
        policy.retry,
        zinder_proto::RetryDisposition::RetryAfterBackoff
    );

    let status = zinder_proto::status_for_reason(
        reason,
        "node answered at another tip than the served tip; retry shortly",
    );
    let received = tonic::Status::with_details(
        status.code(),
        status.message().to_owned(),
        status.details().to_vec().into(),
    );
    assert_eq!(received.code(), tonic::Code::Unavailable);
    let error_info = received
        .get_details_error_info()
        .ok_or_else(|| eyre!("the status carries no google.rpc.ErrorInfo"))?;
    assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(error_info.reason, "SERVED_TIP_MISMATCH");
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn served_view_changed_refusal_is_unavailable_and_retryable_without_backoff() -> eyre::Result<()> {
    use tonic_types::StatusExt as _;

    let reason = ops::ErrorReason::ServedViewChanged;
    assert_eq!(reason.as_str_name(), "SERVED_VIEW_CHANGED");
    assert_eq!(
        ops::ErrorReason::from_str_name("SERVED_VIEW_CHANGED"),
        Some(reason)
    );
    assert_eq!(ops::ErrorReason::try_from(62)?, reason);
    let policy = zinder_proto::reason_policy(reason);
    assert_eq!(policy.code, tonic::Code::Unavailable);
    assert_eq!(policy.retry, zinder_proto::RetryDisposition::Retryable);

    let status = zinder_proto::status_for_reason(
        reason,
        "the served chain view changed during node verification; the transaction was not sent",
    );
    let received = tonic::Status::with_details(
        status.code(),
        status.message().to_owned(),
        status.details().to_vec().into(),
    );
    assert_eq!(received.code(), tonic::Code::Unavailable);
    let error_info = received
        .get_details_error_info()
        .ok_or_else(|| eyre!("the status carries no google.rpc.ErrorInfo"))?;
    assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(error_info.reason, "SERVED_VIEW_CHANGED");
    Ok(())
}

#[test]
fn transaction_lookup_reasons_round_trip_by_name_and_scalar() -> eyre::Result<()> {
    for (reason, name, scalar) in [
        (
            ops::ErrorReason::TransactionNotFound,
            "TRANSACTION_NOT_FOUND",
            51,
        ),
        (
            ops::ErrorReason::CanonicalHistoryUnavailable,
            "CANONICAL_HISTORY_UNAVAILABLE",
            52,
        ),
        (
            ops::ErrorReason::TransparentOutpointCountOutOfRange,
            "TRANSPARENT_OUTPOINT_COUNT_OUT_OF_RANGE",
            53,
        ),
    ] {
        assert_eq!(reason.as_str_name(), name);
        assert_eq!(ops::ErrorReason::from_str_name(name), Some(reason));
        assert_eq!(ops::ErrorReason::try_from(scalar)?, reason);
    }
    Ok(())
}

#[cfg(feature = "grpc")]
#[test]
fn transaction_absence_survives_status_detail_bytes() -> eyre::Result<()> {
    use zinder_core::ChainEpochId;
    use zinder_proto::wire::TransactionAbsence;

    let absence = TransactionAbsence {
        chain_epoch_id: ChainEpochId::new(7),
        first_covered_height: BlockHeight::new(1),
        visible_tip_height: BlockHeight::new(42),
        visible_tip_hash: BlockHash::from_bytes([0x42; 32]),
        covers_mempool: false,
    };
    let status = absence.into_status("transaction not found");
    // Rebuild the status from its encoded `google.rpc.Status` detail bytes, as
    // a remote peer receives it.
    let received = tonic::Status::with_details(
        status.code(),
        status.message().to_owned(),
        status.details().to_vec().into(),
    );

    assert_eq!(received.code(), tonic::Code::NotFound);
    assert_eq!(TransactionAbsence::from_status(&received)?, Some(absence));
    Ok(())
}

#[test]
fn visible_tip_pins_round_trip_through_prost() -> eyre::Result<()> {
    use zinder_core::VisibleTipPin;
    use zinder_proto::wire::{visible_tip_pin_from_message, visible_tip_pin_message};

    let pin = VisibleTipPin::new(BlockHeight::new(42), BlockHash::from_bytes([0x42; 32]));
    let request = wallet::TransparentOutpointSpendStatusRequest {
        outpoints: Vec::new(),
        at_epoch_id: None,
        at_visible_tip: Some(visible_tip_pin_message(pin)),
    };
    let decoded = round_trip(&request)?;
    assert_eq!(decoded, request);
    let visible_tip = decoded
        .at_visible_tip
        .ok_or_else(|| eyre!("at_visible_tip missing"))?;
    assert_eq!(visible_tip_pin_from_message(&visible_tip)?, pin);

    let request = chain::SubtreeRootsRequest {
        shielded_protocol: chain::ShieldedProtocol::Orchard as i32,
        start_index: 3,
        max_entries: 8,
        at_epoch_id: Some(7),
        at_visible_tip: Some(visible_tip_pin_message(pin)),
    };
    assert_eq!(round_trip(&request)?, request);

    let malformed = chain::BlockTip {
        height: 42,
        hash: "not hex".to_owned(),
    };
    assert!(visible_tip_pin_from_message(&malformed).is_err());
    Ok(())
}

#[test]
fn compact_scan_and_transparent_batches_round_trip_through_prost() -> eyre::Result<()> {
    let pools = [
        zinder_core::CompactPool::Sapling,
        zinder_core::CompactPool::Ironwood,
    ]
    .map(|pool| zinder_proto::wire::compact_pool_message(pool) as i32)
    .to_vec();
    let request = chain::CompactBlocksInRangeRequest {
        start_height: 42,
        end_height: 40,
        at_epoch_id: Some(7),
        at_visible_tip: None,
        pool_types: pools.clone(),
    };
    assert_eq!(round_trip(&request)?, request);
    let request = chain::CompactNullifiersInRangeRequest {
        start_height: 42,
        end_height: 40,
        at_epoch_id: Some(7),
        at_visible_tip: None,
        pool_types: pools,
    };
    assert_eq!(round_trip(&request)?, request);
    let block = zinder_core::CompactBlockNullifiers {
        height: BlockHeight::new(42),
        block_hash: BlockHash::from_bytes([1; 32]),
        previous_block_hash: BlockHash::from_bytes([2; 32]),
        time: 123,
        transactions: vec![zinder_core::CompactTransactionNullifiers {
            index: 1,
            transaction_id: TransactionId::from_bytes([3; 32]),
            sapling_nullifiers: vec![[4; 32]],
            orchard_nullifiers: Vec::new(),
            ironwood_nullifiers: vec![[5; 32]],
        }],
    };
    let message = zinder_proto::wire::compact_block_nullifiers_message(&block);
    assert_eq!(
        zinder_proto::wire::compact_block_nullifiers_from_message(round_trip(&message)?)?,
        block,
    );
    let fee =
        zinder_core::StandardFee::new(5_000, 1).ok_or_else(|| eyre!("invalid fixture fee"))?;
    let message = zinder_proto::wire::standard_fee_message(fee);
    assert_eq!(
        zinder_proto::wire::standard_fee_from_message(round_trip(&message)?),
        Some(fee)
    );

    let addresses = [[6; 32], [7; 32]]
        .map(|script_hash| wallet::AddressLookup {
            selector: Some(wallet::address_lookup::Selector::LockHash(
                script_hash.to_vec(),
            )),
        })
        .to_vec();
    let request = wallet::TransparentAddressBalancesRequest {
        addresses: addresses.clone(),
        at_epoch_id: Some(7),
        at_visible_tip: None,
    };
    assert_eq!(round_trip(&request)?, request);
    let request = wallet::TransparentAddressesUnspentOutputsRequest {
        addresses,
        at_epoch_id: Some(7),
        at_visible_tip: None,
        start_height: 40,
    };
    assert_eq!(round_trip(&request)?, request);
    Ok(())
}
