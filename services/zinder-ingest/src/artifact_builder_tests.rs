use std::{
    collections::BTreeSet,
    error::Error,
    ops::Range,
    sync::atomic::{AtomicUsize, Ordering},
};

use proptest::{
    arbitrary::any,
    test_runner::{Config, TestCaseError, TestRng, TestRunner},
};
use serde_json::Value;
use zinder_core::{
    BlockHeight, CompactShieldedAction, CompactTransactionData, Network, NetworkUpgradeActivations,
    TransactionId, TransactionVersion, UnsupportedSection, wire::decode_zinder_native_chain_name,
};
use zinder_source::{
    SourceBlock,
    decode::{
        DecodeError, DecodedTransaction, decode_block, decode_block_without_merkle_check,
        transaction_merkle_root,
    },
};
use zinder_testkit::{BLOCK_FIXTURES, fixture_block_bytes, sample_regtest_upgrade_activations};

use zinder_store::RawBlobRetention;

use super::{
    CanonicalBlockConstructionError, CanonicalBlockRetention, CommitmentTreeSizes,
    CompactTransaction, RawBlobPolicy, ShieldedProtocol, compact_transaction_has_payload,
    prepare_canonical_block, prepare_canonical_block_for_retention,
};

#[test]
fn canonical_replay_is_invariant_across_raw_blob_policies() -> Result<(), Box<dyn Error>> {
    let source_block = regtest_fixture_block()?;
    let activations = sample_regtest_upgrade_activations();
    let no_blobs = prepare_canonical_block(&source_block, &activations, RawBlobPolicy::None)?;
    let all_blobs = prepare_canonical_block(&source_block, &activations, RawBlobPolicy::All)?;

    assert_eq!(no_blobs.facts, all_blobs.facts);
    assert_eq!(no_blobs.replay_envelope, all_blobs.replay_envelope);

    assert!(no_blobs.retained_raw_blobs.block_blob.is_none());
    assert_eq!(
        no_blobs.retained_raw_blobs.transaction_blobs,
        [] as [zinder_core::TransactionBlobArtifact; 0]
    );
    assert!(all_blobs.retained_raw_blobs.block_blob.is_some());
    assert_eq!(
        all_blobs.retained_raw_blobs.transaction_blobs.len(),
        all_blobs.facts.transactions.len()
    );

    Ok(())
}

/// Reads the Equihash solution that follows the 140-byte block header,
/// independently of the store's parser.
pub(crate) fn header_solution_bytes(raw_block: &[u8]) -> Option<&[u8]> {
    let (start, length) = match *raw_block.get(140)? {
        0xfd => (
            143,
            u16::from_le_bytes([*raw_block.get(141)?, *raw_block.get(142)?]),
        ),
        length @ 0..=0xfc => (141, u16::from(length)),
        _ => return None,
    };
    raw_block.get(start..start + usize::from(length))
}

#[test]
fn only_lean_history_proof_preparation_keeps_the_header_solution() -> Result<(), Box<dyn Error>> {
    let source_block = regtest_fixture_block()?;
    let activations = sample_regtest_upgrade_activations();
    let prepare = |raw_blobs, light_client_proofs| {
        prepare_canonical_block_for_retention(
            &source_block,
            &activations,
            CanonicalBlockRetention {
                raw_blobs,
                light_client_proofs,
            },
        )
    };
    let solution = header_solution_bytes(&source_block.raw_block_bytes)
        .ok_or("fixture block has no header solution")?;

    let lean = prepare(RawBlobRetention::None, true)?;
    assert_eq!(
        lean.retained_raw_blobs.header_solution.as_deref(),
        Some(solution)
    );
    assert!(lean.retained_raw_blobs.block_blob.is_none());
    for (raw_blobs, light_client_proofs) in [
        (RawBlobRetention::None, false),
        (RawBlobRetention::All, false),
        (RawBlobRetention::All, true),
    ] {
        let prepared = prepare(raw_blobs, light_client_proofs)?;
        assert_eq!(prepared.retained_raw_blobs.header_solution, None);
        assert_eq!(prepared.facts, lean.facts);
        assert_eq!(prepared.replay_envelope, lean.replay_envelope);
        assert_eq!(
            prepared.retained_raw_blobs.block_blob.is_some(),
            raw_blobs == RawBlobRetention::All
        );
    }
    Ok(())
}

#[test]
fn canonical_preparation_rejects_source_bytes_after_the_consensus_block()
-> Result<(), Box<dyn Error>> {
    let mut source_block = regtest_fixture_block()?;
    let consensus_block_byte_count = source_block.raw_block_bytes.len();
    source_block.raw_block_bytes.push(0);

    let error = prepare_canonical_block(
        &source_block,
        &sample_regtest_upgrade_activations(),
        RawBlobPolicy::None,
    )
    .err()
    .ok_or("source block with a trailing byte was accepted")?;

    assert!(matches!(
        error,
        CanonicalBlockConstructionError::SourcePayloadNotFullyConsumed {
            consumed_byte_count,
            source_byte_count,
        } if consumed_byte_count == consensus_block_byte_count
            && source_byte_count == consensus_block_byte_count.saturating_add(1)
    ));

    Ok(())
}

#[test]
fn canonical_preparation_keeps_the_decoder_reason_for_undecodable_bytes()
-> Result<(), Box<dyn Error>> {
    let mut source_block = regtest_fixture_block()?;
    source_block.raw_block_bytes.pop();

    let error = prepare_canonical_block(
        &source_block,
        &sample_regtest_upgrade_activations(),
        RawBlobPolicy::None,
    )
    .err()
    .ok_or("a truncated source block was accepted")?;

    assert!(
        matches!(
            error,
            CanonicalBlockConstructionError::BlockParseFailed {
                source: DecodeError::Malformed { .. },
            }
        ),
        "{error}"
    );
    Ok(())
}

/// Wraps bytes without parsing their header, so malformed bytes reach
/// the block decoder.
fn unparsed_source_block(raw_block_bytes: Vec<u8>) -> SourceBlock {
    SourceBlock {
        network: Network::ZcashRegtest,
        height: BlockHeight::new(1),
        hash: zinder_core::BlockHash::from_bytes([0; 32]),
        parent_hash: zinder_core::BlockHash::from_bytes([0; 32]),
        block_time_seconds: 0,
        raw_block_bytes,
    }
}

/// The byte range of each transaction in a block.
fn transaction_ranges(raw_block_bytes: &[u8]) -> Result<Vec<Range<usize>>, Box<dyn Error>> {
    Ok(decode_block(raw_block_bytes)?
        .transactions()
        .iter()
        .map(DecodedTransaction::byte_range)
        .collect())
}

/// Rebuilds a block under its original header from the transactions at
/// `order`, which index the block's transactions.
///
/// The fixture blocks list fewer than 253 transactions, so their
/// transaction count is the one byte before the first transaction.
fn block_with_transaction_order(
    raw_block_bytes: &[u8],
    order: &[usize],
) -> Result<Vec<u8>, Box<dyn Error>> {
    let ranges = transaction_ranges(raw_block_bytes)?;
    let count_offset = ranges
        .first()
        .ok_or("block has no transactions")?
        .start
        .checked_sub(1)
        .ok_or("block has no transaction count")?;
    assert_eq!(
        raw_block_bytes.get(count_offset).copied().map(usize::from),
        Some(ranges.len())
    );
    let mut bytes = raw_block_bytes
        .get(..count_offset)
        .ok_or("block ends inside its header")?
        .to_vec();
    bytes.push(u8::try_from(order.len())?);
    for &index in order {
        let range = ranges
            .get(index)
            .ok_or("order names a missing transaction")?;
        bytes.extend_from_slice(
            raw_block_bytes
                .get(range.clone())
                .ok_or("transaction range leaves the block")?,
        );
    }
    Ok(bytes)
}

#[test]
fn a_block_without_transactions_has_no_coinbase_height() -> Result<(), Box<dyn Error>> {
    let raw_block_bytes = fixture_block_bytes(BLOCK_FIXTURES[4])?;
    let no_transactions = block_with_transaction_order(&raw_block_bytes, &[])?;

    assert!(matches!(
        prepare_canonical_block(
            &unparsed_source_block(no_transactions),
            &sample_regtest_upgrade_activations(),
            RawBlobPolicy::None,
        ),
        Err(CanonicalBlockConstructionError::ParsedBlockMissingCoinbaseHeight)
    ));
    Ok(())
}

/// A block fixture at the network and height its capture records, with
/// an activation table for that network.
fn recorded_source_block(
    fixture_json: &str,
) -> Result<(SourceBlock, NetworkUpgradeActivations), Box<dyn Error>> {
    let fixture: Value = serde_json::from_str(fixture_json)?;
    let network = decode_zinder_native_chain_name(
        fixture
            .get("network")
            .and_then(Value::as_str)
            .ok_or("fixture network is missing")?,
    )?;
    let height = fixture
        .get("height")
        .and_then(Value::as_u64)
        .ok_or("fixture height is missing")?;
    let activations = if network == Network::ZcashRegtest {
        sample_regtest_upgrade_activations()
    } else {
        NetworkUpgradeActivations::empty(network)
    };
    let source_block = SourceBlock::from_raw_block_bytes(
        network,
        BlockHeight::new(u32::try_from(height)?),
        fixture_block_bytes(fixture_json)?,
    )?;
    Ok((source_block, activations))
}

/// Prepares a fixture block rebuilt from the transactions at `order` under
/// the original header, and returns the preparation error.
fn rejection_of_reordered_block(
    fixture_json: &str,
    order: &[usize],
) -> Result<CanonicalBlockConstructionError, Box<dyn Error>> {
    let (mut source_block, activations) = recorded_source_block(fixture_json)?;
    source_block.raw_block_bytes =
        block_with_transaction_order(&source_block.raw_block_bytes, order)?;
    prepare_canonical_block(&source_block, &activations, RawBlobPolicy::None)
        .err()
        .ok_or_else(|| "a block with edited transactions was prepared".into())
}

fn is_merkle_root_mismatch(error: &CanonicalBlockConstructionError) -> bool {
    matches!(
        error,
        CanonicalBlockConstructionError::TransactionMerkleRootMismatch { .. }
    )
}

#[test]
fn every_fixture_block_commits_to_its_transaction_ids() -> Result<(), Box<dyn Error>> {
    let mut covered_versions = BTreeSet::new();
    for fixture_json in BLOCK_FIXTURES {
        let (source_block, activations) = recorded_source_block(fixture_json)?;
        let prepared = prepare_canonical_block(&source_block, &activations, RawBlobPolicy::None)?;
        assert_eq!(
            transaction_merkle_root(
                prepared
                    .facts
                    .transactions
                    .iter()
                    .map(|transaction| transaction.public_facts.transaction_id)
            ),
            Some(prepared.facts.block_header.merkle_root_hash)
        );
        covered_versions.extend(
            prepared
                .facts
                .transactions
                .iter()
                .map(|transaction| format!("{:?}", transaction.public_facts.version)),
        );
    }
    assert_eq!(
        covered_versions,
        ["V1", "V2", "V4", "V5", "V6"]
            .map(str::to_owned)
            .into_iter()
            .collect::<BTreeSet<_>>()
    );
    Ok(())
}

#[test]
fn reordered_or_dropped_transactions_fail_the_header_merkle_root() -> Result<(), Box<dyn Error>> {
    // Mainnet block 419202 holds four version-4 transactions and Zakura
    // block 132 three version-6 transactions.
    for (fixture_json, transaction_count) in [(BLOCK_FIXTURES[1], 4), (BLOCK_FIXTURES[7], 3)] {
        let mut swapped_order = (0..transaction_count).collect::<Vec<_>>();
        swapped_order.swap(1, 2);
        let swapped = rejection_of_reordered_block(fixture_json, &swapped_order)?;
        assert!(is_merkle_root_mismatch(&swapped), "{swapped}");
        let dropped_order = (0..transaction_count - 1).collect::<Vec<_>>();
        let dropped = rejection_of_reordered_block(fixture_json, &dropped_order)?;
        assert!(is_merkle_root_mismatch(&dropped), "{dropped}");
    }
    // Mainnet block 396 without its version-2 JoinSplit transaction.
    let dropped = rejection_of_reordered_block(BLOCK_FIXTURES[0], &[0])?;
    assert!(is_merkle_root_mismatch(&dropped), "{dropped}");
    Ok(())
}

/// Mainnet block 396 with its `JoinSplit` transaction replaced by a
/// pre-Overwinter version-3 transaction under a matching Merkle root.
///
/// Zcash reads every non-Overwintered transaction above version 1 in the
/// version-2 layout. The replacement spends no transparent input, pays
/// 1,000 zatoshis to one output, and takes 6,000 zatoshis out of Sprout.
fn block_396_with_a_pre_overwinter_version_three_transaction() -> Result<SourceBlock, Box<dyn Error>>
{
    let raw_block_bytes = fixture_block_bytes(BLOCK_FIXTURES[0])?;
    let ranges = transaction_ranges(&raw_block_bytes)?;
    let coinbase_end = ranges.first().ok_or("block 396 has no coinbase")?.end;
    let joinsplit = raw_block_bytes
        .get(
            ranges
                .get(1)
                .ok_or("block 396 has no JoinSplit transaction")?
                .clone(),
        )
        .ok_or("JoinSplit transaction range leaves the block")?;
    // One JoinSplit description (1,802 bytes with a PHGR proof), then the
    // joinSplitPubKey and the joinSplitSig.
    let joinsplit_tail = joinsplit
        .get(joinsplit.len().saturating_sub(1_802 + 32 + 64)..)
        .ok_or("JoinSplit transaction is shorter than one description")?;
    // Header, no inputs, and one output.
    let mut version_three = vec![3, 0, 0, 0, 0, 1];
    version_three.extend_from_slice(&1_000_u64.to_le_bytes());
    // Empty output script, lock time, and one JoinSplit description.
    version_three.extend_from_slice(&[0, 0, 0, 0, 0, 1]);
    let vpub_old_offset = version_three.len();
    version_three.extend_from_slice(joinsplit_tail);
    version_three
        .get_mut(vpub_old_offset..vpub_old_offset + 16)
        .ok_or("JoinSplit description is missing its public values")?
        .copy_from_slice(&[0_u64.to_le_bytes(), 6_000_u64.to_le_bytes()].concat());

    let mut block_bytes = raw_block_bytes
        .get(..coinbase_end)
        .ok_or("coinbase range leaves the block")?
        .to_vec();
    block_bytes.extend_from_slice(&version_three);
    let merkle_root = transaction_merkle_root(
        decode_block_without_merkle_check(&block_bytes)?
            .transactions()
            .iter()
            .map(DecodedTransaction::transaction_id),
    )
    .ok_or("block has no transactions")?;
    // The Merkle root follows the 4-byte version and the 32-byte parent hash.
    block_bytes
        .get_mut(36..68)
        .ok_or("block header is shorter than its Merkle root")?
        .copy_from_slice(&merkle_root);
    Ok(SourceBlock::from_raw_block_bytes(
        Network::ZcashMainnet,
        BlockHeight::new(396),
        block_bytes,
    )?)
}

#[test]
fn a_pre_overwinter_version_three_transaction_keeps_its_compact_fee() -> Result<(), Box<dyn Error>>
{
    let source_block = block_396_with_a_pre_overwinter_version_three_transaction()?;
    let prepared = prepare_canonical_block(
        &source_block,
        &NetworkUpgradeActivations::empty(Network::ZcashMainnet),
        RawBlobPolicy::None,
    )?;

    let facts = &prepared
        .facts
        .transactions
        .get(1)
        .ok_or("the version-3 transaction is missing")?
        .public_facts;
    assert_eq!(
        facts.version,
        TransactionVersion::Unsupported {
            effective_version: 3,
            version_group_id: None,
        }
    );
    assert_eq!(
        facts.unsupported_sections,
        [UnsupportedSection::FutureVersionHeader]
    );
    let compact = prepared
        .partial_compact_block
        .transactions()
        .iter()
        .find(|transaction| transaction.index == 1)
        .ok_or("the version-3 transaction has no compact transaction")?;
    // A transaction without transparent inputs has always had a compact fee
    // of its signed shielded balance less its transparent outputs.
    assert_eq!(compact.data.fee_zat, Some(6_000 - 1_000));
    Ok(())
}

#[test]
fn a_repeated_last_transaction_keeps_the_merkle_root_but_is_rejected() -> Result<(), Box<dyn Error>>
{
    // The third of three transactions pairs with itself, so appending a
    // copy of it keeps the header Merkle root (CVE-2012-2459).
    let fixture_json = BLOCK_FIXTURES[7];
    let (source_block, _) = recorded_source_block(fixture_json)?;
    let block = decode_block(&source_block.raw_block_bytes)?;
    let mut repeated = block
        .transactions()
        .iter()
        .map(DecodedTransaction::transaction_id)
        .collect::<Vec<_>>();
    repeated.extend(repeated.last().copied());
    assert_eq!(
        transaction_merkle_root(repeated),
        Some(block.header().merkle_root())
    );

    let error = rejection_of_reordered_block(fixture_json, &[0, 1, 2, 2])?;
    assert!(
        matches!(
            error,
            CanonicalBlockConstructionError::DuplicateTransactionId { .. }
        ),
        "{error}"
    );
    Ok(())
}

#[test]
fn altering_a_version_5_or_6_transaction_id_byte_fails_the_merkle_root()
-> Result<(), Box<dyn Error>> {
    // The lock time follows the version, version group ID, and consensus
    // branch ID, and ZIP-244 commits to it in the transaction ID.
    const LOCK_TIME_OFFSET: usize = 12;
    for fixture_json in [BLOCK_FIXTURES[3], BLOCK_FIXTURES[5], BLOCK_FIXTURES[7]] {
        let (mut source_block, activations) = recorded_source_block(fixture_json)?;
        let block = decode_block(&source_block.raw_block_bytes)?;
        let last_transaction = block
            .transactions()
            .last()
            .ok_or("fixture block has no transactions")?;
        assert!(matches!(
            last_transaction.version(),
            TransactionVersion::V5 | TransactionVersion::V6
        ));
        let lock_time_byte = last_transaction.byte_range().start + LOCK_TIME_OFFSET;
        source_block.raw_block_bytes[lock_time_byte] ^= 1;

        let error = prepare_canonical_block(&source_block, &activations, RawBlobPolicy::None)
            .err()
            .ok_or("a block with an altered lock time was prepared")?;
        assert!(is_merkle_root_mismatch(&error), "{error}");
    }
    Ok(())
}

/// Before version 5 the transaction ID hashes every transaction byte,
/// so a block whose flipped transaction byte still parses fails its
/// header Merkle root.
#[test]
fn flipping_a_pre_version_5_transaction_byte_never_prepares() -> Result<(), Box<dyn Error>> {
    let blocks = [BLOCK_FIXTURES[0], BLOCK_FIXTURES[1]]
        .into_iter()
        .map(|fixture_json| {
            let (source_block, activations) = recorded_source_block(fixture_json)?;
            let first_transaction_offset = transaction_ranges(&source_block.raw_block_bytes)?
                .first()
                .ok_or("fixture block has no transactions")?
                .start;
            Ok((source_block, activations, first_transaction_offset))
        })
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    let merkle_root_mismatches = AtomicUsize::new(0);
    let config = Config {
        cases: 512,
        failure_persistence: None,
        ..Config::default()
    };
    let rng = TestRng::deterministic_rng(config.rng_algorithm);
    let mut runner = TestRunner::new_with_rng(config, rng);
    runner
        .run(
            &(0..blocks.len(), any::<usize>(), 0_u8..8),
            |(block_index, at, bit)| {
                let (source_block, activations, first_transaction_offset) = &blocks[block_index];
                let mut source_block = source_block.clone();
                let transaction_byte_count =
                    source_block.raw_block_bytes.len() - first_transaction_offset;
                let at = first_transaction_offset + at % transaction_byte_count;
                source_block.raw_block_bytes[at] ^= 1 << bit;
                match prepare_canonical_block(&source_block, activations, RawBlobPolicy::None) {
                    Ok(_) => Err(TestCaseError::fail(format!(
                        "flipping bit {bit} of byte {at} kept the block valid"
                    ))),
                    Err(error) => {
                        if is_merkle_root_mismatch(&error) {
                            merkle_root_mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(())
                    }
                }
            },
        )
        .map_err(|error| error.to_string())?;
    assert!(
        merkle_root_mismatches.load(Ordering::Relaxed) >= 64,
        "too few flipped blocks parsed to reach the Merkle root check"
    );
    Ok(())
}

fn regtest_fixture_block() -> Result<SourceBlock, Box<dyn Error>> {
    let fixture: Value = serde_json::from_str(zinder_testkit::block_fixtures::Z3_REGTEST_BLOCK_1)?;
    let raw_block_hex = fixture
        .get("raw_block_hex")
        .and_then(Value::as_str)
        .ok_or("fixture raw_block_hex is missing")?;
    let raw_block_bytes = hex::decode(raw_block_hex)?;
    let height = fixture
        .get("height")
        .and_then(Value::as_u64)
        .and_then(|height| u32::try_from(height).ok())
        .ok_or("fixture height is missing")?;
    Ok(SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        BlockHeight::new(height),
        raw_block_bytes,
    )?)
}

#[test]
fn commitment_tree_size_overflow_identifies_ironwood() -> Result<(), Box<dyn Error>> {
    let running_sizes = CommitmentTreeSizes {
        ironwood: u32::MAX,
        ..CommitmentTreeSizes::default()
    };
    let additions = CommitmentTreeSizes {
        ironwood: 1,
        ..CommitmentTreeSizes::default()
    };
    let error = match running_sizes.checked_add(additions) {
        Ok(sizes) => {
            return Err(format!("expected Ironwood overflow, got {sizes:?}").into());
        }
        Err(error) => error,
    };

    assert!(matches!(
        error,
        CanonicalBlockConstructionError::CommitmentTreeOverflow {
            protocol: ShieldedProtocol::Ironwood
        }
    ));
    Ok(())
}

#[test]
fn has_payload_keeps_an_ironwood_only_transaction() {
    let ironwood_only_transaction = CompactTransaction {
        index: 0,
        transaction_id: TransactionId::from_bytes([0; 32]),
        data: CompactTransactionData {
            ironwood_actions: vec![CompactShieldedAction {
                nullifier: [0; 32],
                commitment: [0; 32],
                ephemeral_key: [0; 32],
                ciphertext: [0; 52],
            }],
            ..CompactTransactionData::default()
        },
    };

    assert!(
        compact_transaction_has_payload(&ironwood_only_transaction),
        "a transaction with only Ironwood actions and no transparent, Sapling, or Orchard \
         components must not be dropped from the compact block's transaction list"
    );
}

#[test]
fn has_payload_keeps_a_pq_only_transaction() {
    let pq_only_transaction = CompactTransaction {
        index: 0,
        transaction_id: TransactionId::from_bytes([0; 32]),
        data: CompactTransactionData {
            post_quantum_outputs: vec![zinder_core::PostQuantumOutput {
                value_zat: 1_000,
                format: 0,
                scheme: 1,
                commitment: [0; 32],
            }],
            ..CompactTransactionData::default()
        },
    };

    assert!(
        compact_transaction_has_payload(&pq_only_transaction),
        "a transaction with only PQ transparent components must not be dropped from the compact \
         block's transaction list"
    );
}

#[test]
fn version_7_zip_233_nsm_block_preserves_nsm_fact_and_compact_fee() -> Result<(), Box<dyn Error>> {
    // Version 7 transaction with transparent delta +800, fee delta -700, and
    // ZIP 233 NSM delta -100 (bundle type 6).
    const NSM_VECTOR_HEX: &str = "0700008020a387879230e142000000000300002003000000000000050044fdffffffffffff06009cffffffffffffff0100007201dc3d8fcea28e30673ee844428e12c960d19c18f068464571b2bbd845d52606dd00000000ffffffff02002d3101000000001976a914d7dc7ca52a897e7e7c1a52b6449acbd4b91d163588ac222d5c000000000017a914da1745e9b549bd0bfa1a569971c77eba30cd5a4b87000000000000010000050100020151";

    let fixture = zinder_testkit::Nu8RegtestChain::load()?;
    let height = BlockHeight::new(116);
    let raw_block = fixture
        .raw_block_bytes(height)
        .ok_or("NU8 fixture has no block 116")?;
    let decoded = decode_block_without_merkle_check(raw_block)?;
    let coinbase = decoded
        .transactions()
        .first()
        .ok_or("NU8 fixture block 116 has no coinbase")?;
    let count_offset = coinbase.byte_range().start - 1;
    let coinbase_bytes = raw_block
        .get(coinbase.byte_range())
        .ok_or("coinbase byte range leaves the block")?;
    let nsm_tx_bytes = hex::decode(NSM_VECTOR_HEX)?;

    let mut block_bytes = raw_block
        .get(..count_offset)
        .ok_or("block header slice missing")?
        .to_vec();
    block_bytes.push(2);
    block_bytes.extend_from_slice(coinbase_bytes);
    block_bytes.extend_from_slice(&nsm_tx_bytes);
    let merkle_root = transaction_merkle_root(
        decode_block_without_merkle_check(&block_bytes)?
            .transactions()
            .iter()
            .map(DecodedTransaction::transaction_id),
    )
    .ok_or("block has no transactions")?;
    block_bytes
        .get_mut(36..68)
        .ok_or("block header is shorter than its Merkle root")?
        .copy_from_slice(&merkle_root);

    let source_block =
        SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, height, block_bytes)?;
    let prepared =
        prepare_canonical_block(&source_block, fixture.activations(), RawBlobPolicy::None)?;
    let positioned =
        super::position_canonical_block(prepared, &mut CommitmentTreeSizes::default())?;

    let nsm_facts = positioned
        .facts
        .transactions
        .get(1)
        .ok_or("prepared block is missing the NSM transaction")?;
    assert_eq!(nsm_facts.public_facts.explicit_fee_zat, Some(700));
    assert_eq!(nsm_facts.public_facts.zip233_amount_zat, Some(100));

    let replayed = zinder_canonical_facts::decode_canonical_block_replay(
        positioned.replay_envelope.as_bytes(),
    )?;
    assert_eq!(replayed.facts(), &positioned.facts);

    let compact_nsm = positioned
        .compact_block
        .transactions()
        .iter()
        .find(|transaction| transaction.index == 1)
        .ok_or("compact block is missing the NSM transaction")?;
    assert_eq!(compact_nsm.data.fee_zat, Some(700));
    Ok(())
}
