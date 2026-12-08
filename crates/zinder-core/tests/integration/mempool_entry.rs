#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use zinder_core::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata,
    CompactTransactionData, CompactTransparentInput, CompactTransparentOutput, MempoolEntry,
    MempoolEntryParts, MempoolObservation, MempoolTransactionData, Network, PostQuantumOutput,
    PostQuantumTransparentFacts, RawTransactionBytes, TransactionId, TransparentInputKind,
    TransparentLock, TransparentLockHash, TransparentOutPoint, UnixTimestampMillis,
};

fn observation() -> MempoolObservation {
    MempoolObservation {
        first_seen_unix_millis: UnixTimestampMillis::new(1_774_668_000_000),
        first_seen_chain_epoch: ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(2),
            visible_tip_hash: BlockHash::from_bytes([7; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([3; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(10),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1_774_668_000_000),
        },
    }
}

/// One script input and output, two post-quantum outputs, and one
/// post-quantum input.
fn mixed_transaction_data() -> MempoolTransactionData {
    MempoolTransactionData {
        compact_transaction_data: CompactTransactionData {
            transparent_inputs: vec![CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes([0x11; 32]),
                previous_output_index: 4,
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
                    commitment: [0xa1; 32],
                },
                PostQuantumOutput {
                    value_zat: 3_000,
                    format: 0,
                    scheme: 1,
                    commitment: [0xa2; 32],
                },
            ],
            spent_outpoints: vec![TransparentOutPoint::new(
                TransactionId::from_bytes([0x22; 32]),
                1,
            )],
        },
    }
}

#[test]
fn a_mempool_entry_lists_post_quantum_outputs_and_spends_after_script_ones()
-> Result<(), Box<dyn std::error::Error>> {
    let transaction_id = TransactionId::from_bytes([0x33; 32]);
    let entry = MempoolEntry::new(
        transaction_id,
        None,
        RawTransactionBytes::new(vec![0x07]),
        mixed_transaction_data(),
        observation(),
    )?;
    let decoded = entry.decoded().ok_or("the entry is opaque")?;

    let outputs: Vec<_> = decoded
        .transparent_outputs()
        .iter()
        .map(|output| (output.outpoint, output.value_zat, output.lock_hash()))
        .collect();
    assert_eq!(
        outputs,
        vec![
            (
                TransparentOutPoint::new(transaction_id, 0),
                1_000,
                TransparentLockHash::of_script_pub_key(&[0x51]),
            ),
            (
                TransparentOutPoint::new(transaction_id, 1),
                2_000,
                TransparentLockHash::of_post_quantum(0, 1, &[0xa1; 32]),
            ),
            (
                TransparentOutPoint::new(transaction_id, 2),
                3_000,
                TransparentLockHash::of_post_quantum(0, 1, &[0xa2; 32]),
            ),
        ]
    );
    assert_eq!(
        decoded
            .transparent_outputs()
            .get(1)
            .map(|output| output.lock.clone()),
        Some(TransparentLock::PostQuantum {
            format: 0,
            scheme: 1,
            commitment: [0xa1; 32],
        })
    );

    let spends: Vec<_> = decoded
        .transparent_spends()
        .iter()
        .map(|spend| {
            assert_eq!(spend.spending_transaction_id, transaction_id);
            (spend.spent_outpoint, spend.input_kind)
        })
        .collect();
    assert_eq!(
        spends,
        vec![
            (
                TransparentOutPoint::new(TransactionId::from_bytes([0x11; 32]), 4),
                TransparentInputKind::Script,
            ),
            (
                TransparentOutPoint::new(TransactionId::from_bytes([0x22; 32]), 1),
                TransparentInputKind::PostQuantum,
            ),
        ]
    );
    Ok(())
}

#[test]
fn a_mempool_entry_rebuilds_from_its_parts() -> Result<(), Box<dyn std::error::Error>> {
    let entry = MempoolEntry::new(
        TransactionId::from_bytes([0x33; 32]),
        None,
        RawTransactionBytes::new(vec![0x07]),
        mixed_transaction_data(),
        observation(),
    )?;

    let MempoolEntryParts {
        transaction_id,
        auth_digest,
        raw_transaction_bytes,
        transaction_data,
        observation,
    } = entry.clone().into_parts();
    let rebuilt = MempoolEntry::new(
        transaction_id,
        auth_digest,
        raw_transaction_bytes,
        transaction_data.ok_or("the parts lost the transaction data")?,
        observation,
    )?;

    assert_eq!(rebuilt, entry);
    Ok(())
}
