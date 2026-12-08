use std::{collections::BTreeSet, error::Error, io::Cursor, sync::Arc};

use proptest::{
    arbitrary::any,
    prop_oneof,
    strategy::{Just, Strategy},
    test_runner::{Config, TestCaseError, TestRng, TestRunner},
};
use zebra_chain::{
    block::Block as ZebraBlock,
    serialization::{
        CompactSizeMessage, SerializationError, TrustedPreallocate as _, ZcashDeserialize,
        ZcashSerialize,
    },
    transaction::{MIN_TRANSPARENT_TX_SIZE, Transaction as ZebraTransaction},
};
use zinder_core::{BlockHash, TransactionId};
use zinder_testkit::{BLOCK_FIXTURES, fixture_block_bytes};

use super::{
    DecodeError, LibraryTransaction, MAX_BLOCK_BYTES, ParsedBlock, Root, TransactionByteLayout,
    decode_block, decode_block_header, decode_block_without_merkle_check, decoded_block_from_parts,
    parse_block, transaction_merkle_root, validate_transaction_byte_layout,
};

/// How zebra-chain's own `Block` deserializer handles some bytes.
#[derive(Debug)]
enum ZebraBlockParse {
    Rejected(String),
    Trailing { consumed_byte_count: usize },
    Complete(Vec<u8>),
}

fn zebra_block_parse(raw_block_bytes: &[u8]) -> Result<ZebraBlockParse, Box<dyn Error>> {
    let mut cursor = Cursor::new(raw_block_bytes);
    match ZebraBlock::zcash_deserialize(&mut cursor) {
        Err(error) => Ok(ZebraBlockParse::Rejected(error.to_string())),
        Ok(block) => {
            let consumed_byte_count = usize::try_from(cursor.position())?;
            if consumed_byte_count == raw_block_bytes.len() {
                Ok(ZebraBlockParse::Complete(block.zcash_serialize_to_vec()?))
            } else {
                Ok(ZebraBlockParse::Trailing {
                    consumed_byte_count,
                })
            }
        }
    }
}

/// Returns the decoder's description of a refusal of undecodable bytes.
fn refusal_reason(error: &DecodeError) -> Option<&str> {
    match error {
        DecodeError::Malformed { reason }
        | DecodeError::UnsupportedTransactionFormat { reason, .. }
        | DecodeError::UnknownConsensusBranch { reason, .. }
        | DecodeError::UnsupportedBundleType { reason, .. }
        | DecodeError::UnsupportedBundleVariant { reason, .. }
        | DecodeError::UnsupportedPostQuantumScheme { reason, .. } => Some(reason),
        DecodeError::TrailingBytes { .. }
        | DecodeError::MissingCoinbase
        | DecodeError::TransactionMerkleRootMismatch { .. }
        | DecodeError::DuplicateTransactionId { .. }
        | DecodeError::ComponentIndexOverflow { .. } => None,
    }
}

/// Checks that the layout slices the block into exactly the bytes of
/// each transaction, and returns the block's serialization.
fn assert_layout_slices_each_transaction(
    parsed: &ParsedBlock,
    raw_block_bytes: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
    let layout = &parsed.transaction_layout;
    validate_transaction_byte_layout(layout, parsed.transactions.len(), raw_block_bytes.len())?;
    let zebra_transactions = parsed
        .transactions
        .iter()
        .map(|transaction| match transaction {
            LibraryTransaction::Zebra(transaction) => Ok(Arc::clone(transaction)),
            LibraryTransaction::Zakura(_) => {
                Err("the Zebra parity blocks hold only Zebra-decoded transactions")
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut header_and_count = parsed.header.zcash_serialize_to_vec()?;
    CompactSizeMessage::try_from(parsed.transactions.len())?
        .zcash_serialize(&mut header_and_count)?;
    assert_eq!(layout.first_transaction_offset, header_and_count.len());
    let mut offset = layout.first_transaction_offset;
    for (transaction, &size) in zebra_transactions.iter().zip(&layout.transaction_sizes) {
        let serialized = transaction.zcash_serialize_to_vec()?;
        assert_eq!(size, serialized.len());
        assert_eq!(
            raw_block_bytes.get(offset..offset + size),
            Some(&serialized[..])
        );
        offset += size;
    }
    assert_eq!(offset, raw_block_bytes.len());
    let block = ZebraBlock {
        header: Arc::clone(&parsed.header),
        transactions: zebra_transactions,
    };
    Ok(block.zcash_serialize_to_vec()?)
}

/// Checks that `parse_block` accepts, rejects, and reports trailing bytes
/// exactly as zebra-chain's `Block` deserializer does.
fn assert_parse_matches_zebra(raw_block_bytes: &[u8]) -> Result<bool, Box<dyn Error>> {
    let expected = zebra_block_parse(raw_block_bytes)?;
    let parsed = parse_block(raw_block_bytes);
    match (expected, parsed) {
        (ZebraBlockParse::Complete(expected_bytes), Ok(parsed)) => {
            let parsed_bytes = assert_layout_slices_each_transaction(&parsed, raw_block_bytes)?;
            assert_eq!(parsed_bytes, expected_bytes);
            assert_eq!(parsed_bytes, raw_block_bytes);
            let decoded = decoded_block_from_parts(parsed, raw_block_bytes.len())?;
            for transaction in decoded.transactions() {
                assert_eq!(
                    raw_block_bytes
                        .get(transaction.byte_range())
                        .map(<[u8]>::len),
                    Some(transaction.serialized_size())
                );
            }
            Ok(true)
        }
        (ZebraBlockParse::Rejected(expected_reason), Err(error))
            if refusal_reason(&error).is_some() =>
        {
            assert_eq!(refusal_reason(&error), Some(expected_reason.as_str()));
            Ok(false)
        }
        (
            ZebraBlockParse::Trailing {
                consumed_byte_count: expected,
            },
            Err(DecodeError::TrailingBytes {
                consumed_byte_count,
                total_byte_count,
            }),
        ) => {
            assert_eq!(
                (consumed_byte_count, total_byte_count),
                (expected, raw_block_bytes.len())
            );
            Ok(false)
        }
        (expected, parsed) => Err(format!(
            "zebra-chain parse {expected:?} but parse_block returned {:?}",
            parsed.map(|parsed| parsed.transaction_layout.transaction_sizes)
        )
        .into()),
    }
}

#[test]
fn every_fixture_block_parses_to_zebra_blocks_and_exact_transaction_ranges()
-> Result<(), Box<dyn Error>> {
    for fixture_json in BLOCK_FIXTURES {
        assert!(assert_parse_matches_zebra(&fixture_block_bytes(
            fixture_json
        )?)?);
    }
    Ok(())
}

#[derive(Clone, Debug)]
enum BlockMutation {
    Truncate(usize),
    Flip(usize, u8),
    Insert(usize, u8),
    Append(Vec<u8>),
}

fn block_mutations() -> impl Strategy<Value = (usize, BlockMutation)> {
    let mutation = prop_oneof![
        any::<usize>().prop_map(BlockMutation::Truncate),
        (any::<usize>(), 1_u8..=u8::MAX).prop_map(|(at, flip)| BlockMutation::Flip(at, flip)),
        (any::<usize>(), any::<u8>()).prop_map(|(at, byte)| BlockMutation::Insert(at, byte)),
        proptest::collection::vec(any::<u8>(), 1..64).prop_map(BlockMutation::Append),
        Just(BlockMutation::Truncate(usize::MAX)),
    ];
    (0..BLOCK_FIXTURES.len(), mutation)
}

/// The recording parser decides every mutated block as zebra-chain does.
///
/// Blocks are truncated, have one byte flipped or inserted, or have bytes
/// appended. Whatever zebra-chain's `Block` deserializer decides, the
/// recording parser decides the same, with the same reason, and every
/// accepted block's ranges slice out each transaction exactly.
#[test]
fn recording_parser_matches_zebra_block_deserialization_on_mutated_blocks()
-> Result<(), Box<dyn Error>> {
    let fixtures = BLOCK_FIXTURES
        .into_iter()
        .map(fixture_block_bytes)
        .collect::<Result<Vec<_>, _>>()?;
    let accepted = std::sync::atomic::AtomicUsize::new(0);
    let config = Config {
        cases: 512,
        failure_persistence: None,
        ..Config::default()
    };
    let rng = TestRng::deterministic_rng(config.rng_algorithm);
    let mut runner = TestRunner::new_with_rng(config, rng);
    runner
        .run(&block_mutations(), |(fixture_index, mutation)| {
            let mut bytes = fixtures[fixture_index].clone();
            match mutation {
                BlockMutation::Truncate(at) => bytes.truncate(at % bytes.len()),
                BlockMutation::Flip(at, flip) => {
                    let at = at % bytes.len();
                    bytes[at] ^= flip;
                }
                BlockMutation::Insert(at, byte) => bytes.insert(at % bytes.len(), byte),
                BlockMutation::Append(tail) => bytes.extend(tail),
            }
            let parsed = assert_parse_matches_zebra(&bytes)
                .map_err(|error| TestCaseError::fail(error.to_string()))?;
            if parsed {
                accepted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(())
        })
        .map_err(|error| error.to_string())?;
    assert!(
        accepted.load(std::sync::atomic::Ordering::Relaxed) >= 32,
        "too few mutated blocks parsed to exercise the transaction ranges"
    );
    Ok(())
}

/// A block of `transactions` after the regtest fixture's header.
fn block_with_transactions(transactions: &[Vec<u8>]) -> Result<Vec<u8>, Box<dyn Error>> {
    let fixture = fixture_block_bytes(BLOCK_FIXTURES[4])?;
    let header = ZebraBlock::zcash_deserialize(&mut Cursor::new(fixture))?.header;
    let mut bytes = header.zcash_serialize_to_vec()?;
    CompactSizeMessage::try_from(transactions.len())?.zcash_serialize(&mut bytes)?;
    for transaction in transactions {
        bytes.extend_from_slice(transaction);
    }
    Ok(bytes)
}

/// A version-1 transaction with one non-coinbase input and one output
/// whose script is `output_script_len` bytes, or no inputs or outputs.
fn v1_transaction(output_script_len: Option<u8>) -> Vec<u8> {
    let mut bytes = 1_u32.to_le_bytes().to_vec();
    match output_script_len {
        None => bytes.extend([0, 0]),
        Some(script_len) => {
            bytes.push(1);
            bytes.extend([0x42; 32]);
            bytes.extend(0_u32.to_le_bytes());
            bytes.push(0);
            bytes.extend(u32::MAX.to_le_bytes());
            bytes.push(1);
            bytes.extend(0_u64.to_le_bytes());
            bytes.push(script_len);
            bytes.extend(std::iter::repeat_n(0x51, usize::from(script_len)));
        }
    }
    bytes.extend(0_u32.to_le_bytes());
    bytes
}

fn is_parse_refusal(error: &DecodeError, parse_reason: &'static str) -> bool {
    matches!(error, DecodeError::Malformed { reason }
        if *reason == SerializationError::Parse(parse_reason).to_string())
}

#[test]
fn transactions_must_average_the_smallest_transparent_transaction_size()
-> Result<(), Box<dyn Error>> {
    let minimum = usize::try_from(MIN_TRANSPARENT_TX_SIZE)?;
    let empty = v1_transaction(None);
    assert_eq!(empty.len(), 10);
    // A transparent transaction is 60 bytes plus its output script, so a
    // 38-byte script makes two transactions average exactly the minimum.
    let at_minimum = v1_transaction(Some(38));
    assert_eq!(at_minimum.len() + empty.len(), 2 * minimum);
    assert!(assert_parse_matches_zebra(&block_with_transactions(&[
        at_minimum,
        empty.clone()
    ])?)?);

    let below_minimum = block_with_transactions(&[v1_transaction(Some(37)), empty])?;
    assert!(!assert_parse_matches_zebra(&below_minimum)?);
    let error = parse_block(&below_minimum)
        .err()
        .ok_or("a block below the minimum transaction size parsed")?;
    assert!(is_parse_refusal(
        &error,
        "block transactions are smaller than the smallest valid transaction"
    ));
    Ok(())
}

#[test]
fn transaction_counts_above_the_allocation_limit_fail_before_parsing() -> Result<(), Box<dyn Error>>
{
    let fixture = fixture_block_bytes(BLOCK_FIXTURES[4])?;
    let header = ZebraBlock::zcash_deserialize(&mut Cursor::new(fixture))?.header;
    let limit = usize::try_from(ZebraTransaction::max_allocation())?;
    for (count, rejected) in [(limit, false), (limit + 1, true)] {
        let mut bytes = header.zcash_serialize_to_vec()?;
        CompactSizeMessage::try_from(count)?.zcash_serialize(&mut bytes)?;
        assert!(!assert_parse_matches_zebra(&bytes)?);
        let error = parse_block(&bytes)
            .err()
            .ok_or("a block without its transactions parsed")?;
        assert_eq!(
            is_parse_refusal(&error, "Vector longer than max_allocation"),
            rejected
        );
    }
    Ok(())
}

#[test]
fn blocks_stop_at_the_consensus_block_size_limit() -> Result<(), Box<dyn Error>> {
    let limit = usize::try_from(MAX_BLOCK_BYTES)?;
    let transaction = v1_transaction(Some(38));
    let mut transaction_count = limit / transaction.len();
    let within_limit = loop {
        let bytes = block_with_transactions(&vec![transaction.clone(); transaction_count])?;
        if bytes.len() <= limit {
            break bytes;
        }
        transaction_count -= 1;
    };
    let oversized = block_with_transactions(&vec![transaction; transaction_count + 1])?;
    assert!(oversized.len() > limit);

    assert!(assert_parse_matches_zebra(&within_limit)?);
    assert!(!assert_parse_matches_zebra(&oversized)?);
    Ok(())
}

/// A block of 98-byte transactions whose last transaction's output script
/// grows by `extra_script_bytes`.
fn block_of_transparent_transactions(
    transaction_count: usize,
    extra_script_bytes: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut transactions = vec![v1_transaction(Some(38)); transaction_count - 1];
    transactions.push(v1_transaction(Some(u8::try_from(38 + extra_script_bytes)?)));
    block_with_transactions(&transactions)
}

#[test]
fn a_block_ending_at_the_size_limit_parses_and_one_more_byte_fails() -> Result<(), Box<dyn Error>> {
    let limit = usize::try_from(MAX_BLOCK_BYTES)?;
    let mut transaction_count = limit / v1_transaction(Some(38)).len();
    while block_of_transparent_transactions(transaction_count, 0)?.len() > limit {
        transaction_count -= 1;
    }
    // One output script under 253 bytes keeps its one-byte length prefix,
    // so lengthening it adds exactly that many block bytes.
    let missing = limit - block_of_transparent_transactions(transaction_count, 0)?.len();
    let at_limit = block_of_transparent_transactions(transaction_count, missing)?;
    let over_limit = block_of_transparent_transactions(transaction_count, missing + 1)?;
    assert_eq!((at_limit.len(), over_limit.len()), (limit, limit + 1));

    assert!(assert_parse_matches_zebra(&at_limit)?);
    assert!(!assert_parse_matches_zebra(&over_limit)?);
    // The limited reader runs out of bytes inside the last transaction.
    let zebra_error = ZebraBlock::zcash_deserialize(&mut Cursor::new(&over_limit))
        .err()
        .ok_or("zebra-chain parsed a block one byte over the limit")?;
    assert!(matches!(
        zebra_error,
        SerializationError::Io(ref io_error) if io_error.kind() == std::io::ErrorKind::UnexpectedEof
    ));
    let error = parse_block(&over_limit)
        .err()
        .ok_or("a block one byte over the limit parsed")?;
    assert!(matches!(
        error,
        DecodeError::Malformed { ref reason } if *reason == zebra_error.to_string()
    ));
    Ok(())
}

#[test]
fn zero_and_non_minimal_transaction_counts_match_zebra() -> Result<(), Box<dyn Error>> {
    let fixture = fixture_block_bytes(BLOCK_FIXTURES[4])?;
    let header = ZebraBlock::zcash_deserialize(&mut Cursor::new(fixture))?
        .header
        .zcash_serialize_to_vec()?;

    // Zebra decodes a block with no transactions; the checked decode then
    // fails because there is no coinbase.
    let mut no_transactions = header.clone();
    no_transactions.push(0);
    assert!(assert_parse_matches_zebra(&no_transactions)?);
    assert!(
        decode_block_without_merkle_check(&no_transactions)?
            .coinbase_height()
            .is_none()
    );
    assert_eq!(
        decode_block(&no_transactions).err(),
        Some(DecodeError::MissingCoinbase)
    );

    // A count of one written in three, five, or nine bytes is rejected
    // before any transaction is read.
    for count_encoding in [
        &[0xfd, 0x01, 0x00][..],
        &[0xfe, 0x01, 0x00, 0x00, 0x00][..],
        &[0xff, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00][..],
    ] {
        let mut bytes = header.clone();
        bytes.extend_from_slice(count_encoding);
        bytes.extend(v1_transaction(Some(38)));
        assert!(!assert_parse_matches_zebra(&bytes)?);
        let error = parse_block(&bytes)
            .err()
            .ok_or("a non-minimal transaction count parsed")?;
        assert!(is_parse_refusal(&error, "non-canonical CompactSize"));
    }
    Ok(())
}

#[test]
fn decoding_rejects_ranges_that_skip_a_parsed_transaction() -> Result<(), Box<dyn Error>> {
    // Three transactions: an Ironwood coinbase and two version-6 spends.
    let raw_block_bytes = fixture_block_bytes(BLOCK_FIXTURES[7])?;
    let parsed = parse_block(&raw_block_bytes)?;
    assert_eq!(parsed.transaction_layout.transaction_sizes.len(), 3);
    let sizes = parsed.transaction_layout.transaction_sizes.clone();
    let first_transaction_offset = parsed.transaction_layout.first_transaction_offset;
    decoded_block_from_parts(parsed, raw_block_bytes.len())?;

    // Two ranges that still reach the last block byte, the second
    // covering two transactions.
    let mut parsed = parse_block(&raw_block_bytes)?;
    parsed.transaction_layout = TransactionByteLayout {
        first_transaction_offset,
        transaction_sizes: vec![sizes[0], sizes[1] + sizes[2]],
    };
    assert!(matches!(
        decoded_block_from_parts(parsed, raw_block_bytes.len()),
        Err(DecodeError::Malformed { .. })
    ));
    Ok(())
}

#[test]
fn transaction_ranges_must_tile_the_transaction_region() {
    let layout = |first_transaction_offset, transaction_sizes: &[usize]| TransactionByteLayout {
        first_transaction_offset,
        transaction_sizes: transaction_sizes.to_vec(),
    };
    let mismatch = |outcome: Result<(), DecodeError>| matches!(outcome, Err(DecodeError::Malformed { ref reason }) if reason.contains("100-byte"));
    assert!(validate_transaction_byte_layout(&layout(40, &[10, 50]), 2, 100).is_ok());
    assert!(mismatch(validate_transaction_byte_layout(
        &layout(40, &[10, 49]),
        2,
        100
    )));
    assert!(mismatch(validate_transaction_byte_layout(
        &layout(40, &[10, 51]),
        2,
        100
    )));
    assert!(mismatch(validate_transaction_byte_layout(
        &layout(39, &[10, 50]),
        2,
        100
    )));
    assert!(mismatch(validate_transaction_byte_layout(
        &layout(40, &[60]),
        2,
        100
    )));
    assert!(mismatch(validate_transaction_byte_layout(
        &layout(40, &[10, 50]),
        3,
        100
    )));
    assert!(mismatch(validate_transaction_byte_layout(
        &layout(40, &[usize::MAX, 61]),
        2,
        100
    )));
}

fn parsed_fixture_block(fixture_json: &str) -> Result<ZebraBlock, Box<dyn Error>> {
    Ok(ZebraBlock::zcash_deserialize(&mut Cursor::new(
        fixture_block_bytes(fixture_json)?,
    ))?)
}

/// Decodes a fixture block whose transactions `edit` changed under the
/// original header, and returns the decode error.
fn rejection_of_edited_block(
    fixture_json: &str,
    edit: impl FnOnce(&mut Vec<Arc<ZebraTransaction>>),
) -> Result<DecodeError, Box<dyn Error>> {
    let mut block = parsed_fixture_block(fixture_json)?;
    edit(&mut block.transactions);
    let raw_block_bytes = block.zcash_serialize_to_vec()?;
    // The edited block still decodes; only its header check fails.
    decode_block_without_merkle_check(&raw_block_bytes)?;
    decode_block(&raw_block_bytes)
        .err()
        .ok_or_else(|| "a block with edited transactions decoded".into())
}

fn is_merkle_root_mismatch(error: &DecodeError) -> bool {
    matches!(error, DecodeError::TransactionMerkleRootMismatch { .. })
}

#[test]
fn every_fixture_block_commits_to_its_transaction_ids() -> Result<(), Box<dyn Error>> {
    let mut covered_versions = BTreeSet::new();
    for fixture_json in BLOCK_FIXTURES {
        let raw_block_bytes = fixture_block_bytes(fixture_json)?;
        let decoded = decode_block(&raw_block_bytes)?;
        let block = parsed_fixture_block(fixture_json)?;
        assert_eq!(decoded.header().merkle_root(), block.header.merkle_root.0);
        assert_eq!(
            transaction_merkle_root(
                decoded
                    .transactions()
                    .iter()
                    .map(super::DecodedTransaction::transaction_id)
            ),
            Some(decoded.header().merkle_root())
        );
        assert_eq!(
            decoded
                .coinbase_height()
                .map(zinder_core::BlockHeight::value),
            block.coinbase_height().map(|height| height.0)
        );
        covered_versions.extend(block.transactions.iter().map(|tx| tx.version()));
    }
    assert_eq!(covered_versions, BTreeSet::from([1, 2, 4, 5, 6]));
    Ok(())
}

#[test]
fn reordered_or_dropped_transactions_fail_the_header_merkle_root() -> Result<(), Box<dyn Error>> {
    // Mainnet block 419202 holds four version-4 transactions and Zakura
    // block 132 three version-6 transactions.
    for fixture_json in [BLOCK_FIXTURES[1], BLOCK_FIXTURES[7]] {
        let swapped = rejection_of_edited_block(fixture_json, |transactions| {
            transactions.swap(1, 2);
        })?;
        assert!(is_merkle_root_mismatch(&swapped), "{swapped}");
        let dropped = rejection_of_edited_block(fixture_json, |transactions| {
            transactions.pop();
        })?;
        assert!(is_merkle_root_mismatch(&dropped), "{dropped}");
    }
    // Mainnet block 396 without its version-2 JoinSplit transaction.
    let dropped = rejection_of_edited_block(BLOCK_FIXTURES[0], |transactions| {
        transactions.pop();
    })?;
    assert!(is_merkle_root_mismatch(&dropped), "{dropped}");
    Ok(())
}

#[test]
fn a_repeated_last_transaction_keeps_the_merkle_root_but_is_rejected() -> Result<(), Box<dyn Error>>
{
    // The third of three transactions pairs with itself, so appending a
    // copy of it keeps the header Merkle root (CVE-2012-2459).
    let fixture_json = BLOCK_FIXTURES[7];
    let block = parsed_fixture_block(fixture_json)?;
    let mut repeated = block.transactions.clone();
    repeated.extend(block.transactions.last().cloned());
    assert_eq!(repeated.iter().collect::<Root>(), block.header.merkle_root);

    let error = rejection_of_edited_block(fixture_json, |transactions| {
        transactions.extend(transactions.last().cloned());
    })?;
    let repeated_id = TransactionId::from_bytes(
        block
            .transactions
            .last()
            .ok_or("fixture block has no transactions")?
            .hash()
            .0,
    );
    assert_eq!(
        error,
        DecodeError::DuplicateTransactionId {
            transaction_id: repeated_id
        }
    );
    Ok(())
}

#[test]
fn an_empty_transaction_list_has_no_merkle_root() {
    assert_eq!(transaction_merkle_root(Vec::new()), None);
}

#[test]
fn header_decode_reads_only_the_header_prefix() -> Result<(), Box<dyn Error>> {
    for fixture_json in BLOCK_FIXTURES {
        let raw_block_bytes = fixture_block_bytes(fixture_json)?;
        let block = parsed_fixture_block(fixture_json)?;
        let header_byte_count = block.header.zcash_serialize_to_vec()?.len();
        let header = decode_block_header(&raw_block_bytes[..header_byte_count])?;
        assert_eq!(header.block_hash(), BlockHash::from_bytes(block.hash().0));
        assert_eq!(
            header.previous_block_hash(),
            BlockHash::from_bytes(block.header.previous_block_hash.0)
        );
        assert_eq!(header.time(), block.header.time.timestamp());
        assert_eq!(header.version(), block.header.version);
        assert_eq!(header.nonce(), *block.header.nonce);
        assert_eq!(header.block_commitments(), *block.header.commitment_bytes);
        assert!(matches!(
            decode_block_header(&raw_block_bytes[..header_byte_count - 1]),
            Err(DecodeError::Malformed { .. })
        ));
    }
    Ok(())
}

#[test]
fn a_relinked_header_hashes_as_the_edited_library_header() -> Result<(), Box<dyn Error>> {
    let fixture_json = BLOCK_FIXTURES[1];
    let decoded = decode_block(&fixture_block_bytes(fixture_json)?)?;
    let header = decoded.header();
    assert_eq!(
        header.relinked_hash(header.previous_block_hash(), header.merkle_root()),
        header.block_hash()
    );

    let mut edited = *parsed_fixture_block(fixture_json)?.header;
    edited.previous_block_hash = zebra_chain::block::Hash([7; 32]);
    edited.merkle_root = Root([9; 32]);
    assert_eq!(
        header.relinked_hash(BlockHash::from_bytes([7; 32]), [9; 32]),
        BlockHash::from_bytes(edited.hash().0)
    );
    Ok(())
}
