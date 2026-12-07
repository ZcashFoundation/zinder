use std::{
    collections::BTreeSet,
    error::Error,
    io::Cursor,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use proptest::{
    arbitrary::any,
    test_runner::{Config, TestCaseError, TestRng, TestRunner},
};
use zcash_primitives::transaction::{
    Authorized, Transaction as LibrustzcashTransaction,
    TransactionData as LibrustzcashTransactionData, TxVersion as LibrustzcashTransactionVersion,
};
use zcash_protocol::consensus::{BlockHeight as LibrustzcashBlockHeight, BranchId};
use zcash_protocol::value::Zatoshis;
use zcash_transparent::{
    address::Script,
    bundle::{
        Authorized as TransparentAuthorized, Bundle as TransparentBundle, OutPoint, TxIn, TxOut,
    },
};
use zebra_chain::{
    block::Block as ZebraBlock,
    parameters::NetworkUpgrade as ZebraNetworkUpgrade,
    serialization::{ZcashDeserialize, ZcashSerialize},
    transaction::{Transaction as ZebraTransaction, WtxId as ZebraWtxId},
};
use zinder_core::{
    AuthDigest, BlockHeight, Network, NetworkUpgradeActivations, TransactionId,
    TransactionIntrinsicValueBalances, TransactionVersion, Wtxid,
    wire::{encode_rpc_auth_digest_hex, encode_rpc_transaction_id_hex},
};
use zinder_testkit::{BLOCK_FIXTURES, fixture_block_bytes};

use super::{
    COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN, DecodeError, DecodedTransaction, LibraryTransaction,
    TransactionPublicFactSet, compact_note_ciphertext_prefix, decode_transaction,
    decode_transaction_prefix,
};
use crate::{
    SourceBlock, SourceError, decode::decode_block, parse_transaction_public_fact_set,
    parse_transaction_public_facts,
};

#[test]
fn decoded_v1_through_v6_transactions_preserve_balances_and_identifiers()
-> Result<(), Box<dyn Error>> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);

    for raw_transaction in minimal_transaction_encodings()? {
        let decoded = decode_transaction(&raw_transaction)?;
        let fact_set = parse_transaction_public_fact_set(&raw_transaction, None, &activations)?;
        assert_eq!(
            fact_set.intrinsic_value_balances,
            TransactionIntrinsicValueBalances::default()
        );
        assert_eq!(decoded.public_fact_set(None, &activations)?, fact_set);
        assert_eq!(
            decoded.public_facts(None, &activations)?,
            fact_set.public_facts
        );
        assert_eq!(
            decoded.transaction_id(),
            fact_set.public_facts.transaction_id
        );
        assert_eq!(decoded.auth_digest(), fact_set.public_facts.auth_digest);
        assert_eq!(decoded.version(), fact_set.public_facts.version);
        assert_eq!(decoded.component_counts(), fact_set.public_facts.counts);
        assert_eq!(decoded.byte_range(), 0..raw_transaction.len());
        assert_transaction_identifiers_match_zebra(zebra_transaction(&decoded)?, &fact_set);
    }

    Ok(())
}

#[test]
fn minimal_v1_through_v6_transactions_keep_known_identifiers() -> Result<(), Box<dyn Error>> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let mut observed = Vec::new();
    for raw_transaction in minimal_transaction_encodings()? {
        let facts = parse_transaction_public_facts(&raw_transaction, None, &activations)?;
        observed.push((
            facts.version,
            hex::encode(&raw_transaction),
            encode_rpc_transaction_id_hex(facts.transaction_id),
            facts.auth_digest.map(encode_rpc_auth_digest_hex),
        ));
    }

    assert_eq!(
        observed,
        [
            (
                TransactionVersion::V1,
                "01000000000000000000".to_owned(),
                "d21633ba23f70118185227be58a63527675641ad37967e2aa461559f577aec43".to_owned(),
                None,
            ),
            (
                TransactionVersion::V2,
                "0200000000000000000000".to_owned(),
                "c7e8a6e4ebd4981c43ff919703d54e91b4b3cb2325caf102dfc384bcad455c6f".to_owned(),
                None,
            ),
            (
                TransactionVersion::V3,
                "030000807082c4030000000000000000000000".to_owned(),
                "dfc33e3e2fafbf9fc65284ce19e4f930b21da6d59a014d62a706e5530597aca6".to_owned(),
                None,
            ),
            (
                TransactionVersion::V4,
                "0400008085202f89000000000000000000000000000000000000000000".to_owned(),
                "e22daacccd32e2335184e5604d86742609cf4ee106884a0603dbedf736ddd782".to_owned(),
                None,
            ),
            (
                TransactionVersion::V5,
                "050000800a27a726b4d0d6c200000000000000000000000000".to_owned(),
                "8e6b6d721fc653ef162daa85b32bff85144b9245add517cf710d5155cf5876df".to_owned(),
                Some("0f33c0dfa1558e86304f29c0fbe0d982eeb0e5f2435a7cb1da6c2fc7395c5a0a".to_owned()),
            ),
            (
                TransactionVersion::V6,
                "0600008098b684d85b16a5370000000000000000000000000000".to_owned(),
                "07920cf6e0b4e8fac9d15d33c2352a321172a9fa0293907d006b82d5d1d9c000".to_owned(),
                Some("cbaf0aab342237179af081612fa1d4a079677000854a6ea8be6ac9481d383038".to_owned()),
            ),
        ]
    );
    Ok(())
}

#[test]
fn byte_entry_points_reject_trailing_and_truncated_bytes_for_every_version()
-> Result<(), Box<dyn Error>> {
    // The complete-consumption check in `decode_transaction` is the only
    // trailing-byte guard: identifiers come from that one decode.
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    for raw_transaction in minimal_transaction_encodings()? {
        let mut trailing_bytes = raw_transaction.clone();
        trailing_bytes.push(0);
        let mut truncated_bytes = raw_transaction.clone();
        truncated_bytes.truncate(truncated_bytes.len().saturating_sub(1));

        assert_eq!(
            decode_transaction(&trailing_bytes).err(),
            Some(DecodeError::TrailingBytes {
                consumed_byte_count: raw_transaction.len(),
                total_byte_count: trailing_bytes.len(),
            })
        );
        assert_eq!(
            decode_transaction_prefix(&trailing_bytes)?.serialized_size(),
            raw_transaction.len()
        );
        assert!(matches!(
            decode_transaction(&truncated_bytes),
            Err(DecodeError::Malformed { .. })
        ));

        for malformed_bytes in [&trailing_bytes, &truncated_bytes] {
            let encoding = hex::encode(malformed_bytes);
            assert!(
                matches!(
                    parse_transaction_public_facts(malformed_bytes, None, &activations),
                    Err(SourceError::RawTransactionParseFailed { .. })
                ),
                "parse_transaction_public_facts accepted {encoding}"
            );
            assert!(
                matches!(
                    parse_transaction_public_fact_set(malformed_bytes, None, &activations),
                    Err(SourceError::RawTransactionParseFailed { .. })
                ),
                "parse_transaction_public_fact_set accepted {encoding}"
            );
        }
    }
    Ok(())
}

#[test]
fn sprout_joinsplit_balances_preserve_zebra_sign() -> Result<(), Box<dyn Error>> {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../services/zinder-ingest/tests/fixtures/zcash-mainnet-sprout-block-396.json"
    ))?;
    let raw_block = hex::decode(
        fixture
            .get("raw_block_hex")
            .and_then(serde_json::Value::as_str)
            .ok_or("Mainnet block 396 fixture is missing raw_block_hex")?,
    )?;
    let block = ZebraBlock::zcash_deserialize(&mut Cursor::new(raw_block))?;
    let joinsplit_transaction = block
        .transactions
        .get(1)
        .ok_or("Mainnet block 396 has no JoinSplit transaction")?
        .zcash_serialize_to_vec()?;
    // A version-2 encoding ends with its JoinSplit descriptions (1,802 bytes
    // each with PHGR proofs), the joinSplitPubKey, and the joinSplitSig.
    let vpub_old_offset = joinsplit_transaction
        .len()
        .checked_sub(1_802 + 32 + 64)
        .ok_or("JoinSplit transaction is shorter than one description")?;
    let vpub_new_offset = vpub_old_offset + 8;
    let activations = NetworkUpgradeActivations::empty(Network::ZcashMainnet);

    let captured = parse_transaction_public_fact_set(&joinsplit_transaction, None, &activations)?;
    assert_eq!(captured.public_facts.counts.sprout_joinsplit_count, 1);
    assert_eq!(captured.intrinsic_value_balances.sprout_zat, -14_250_000);
    assert_eq!(
        joinsplit_transaction[vpub_old_offset..vpub_new_offset],
        14_250_000_u64.to_le_bytes()
    );

    for (vpub_old, vpub_new, expected_sprout_zat) in [(12_u64, 5_u64, -7_i64), (5, 12, 7)] {
        let mut transaction_bytes = joinsplit_transaction.clone();
        transaction_bytes[vpub_old_offset..vpub_new_offset]
            .copy_from_slice(&vpub_old.to_le_bytes());
        transaction_bytes[vpub_new_offset..vpub_new_offset + 8]
            .copy_from_slice(&vpub_new.to_le_bytes());
        let fact_set = parse_transaction_public_fact_set(&transaction_bytes, None, &activations)?;

        assert_eq!(
            fact_set.intrinsic_value_balances.sprout_zat,
            expected_sprout_zat
        );
    }
    Ok(())
}

#[test]
fn near_max_serialized_block_respects_zebra_byte_bound() -> Result<(), Box<dyn Error>> {
    let max_block_bytes = usize::try_from(zebra_chain::block::MAX_BLOCK_BYTES)?;
    assert_eq!(
        max_block_bytes,
        zcash_protocol::constants::MAX_BLOCK_BYTES,
        "transaction and block parsing must share the protocol byte bound",
    );

    let base_transaction_bytes = large_transparent_v4_transaction(0)?;
    let base_block_bytes = large_transparent_v4_block(0)?;
    let one_output_transaction_bytes = large_transparent_v4_transaction(1)?;
    let block_overhead = base_block_bytes
        .len()
        .checked_sub(base_transaction_bytes.len())
        .ok_or("serialized block was smaller than its transaction")?;
    let bytes_per_output = one_output_transaction_bytes
        .len()
        .checked_sub(base_transaction_bytes.len())
        .ok_or("one output reduced serialized transaction size")?;
    let mut output_count = max_block_bytes
        .checked_sub(block_overhead)
        .and_then(|available| available.checked_sub(base_transaction_bytes.len()))
        .ok_or("block framing exceeded the block byte limit")?
        / bytes_per_output;
    let (raw_block_bytes, output_count) = loop {
        let bytes = large_transparent_v4_block(output_count)?;
        if bytes.len() <= max_block_bytes {
            break (bytes, output_count);
        }
        output_count = output_count
            .checked_sub(1)
            .ok_or("block overhead exceeded the size limit")?;
    };
    let next_output_count = output_count
        .checked_add(1)
        .ok_or("transparent output count overflowed")?;
    let oversized_block_bytes = large_transparent_v4_block(next_output_count)?;
    assert!(oversized_block_bytes.len() > max_block_bytes);
    assert!(max_block_bytes - raw_block_bytes.len() < bytes_per_output);

    // The fixture header and transaction are valid serialized structures.
    // This checks byte-bound enforcement, not block consensus validity:
    // the synthetic transaction is not claimed to match the header's
    // Merkle root or to satisfy contextual transaction rules.
    let mut bounded_cursor = Cursor::new(raw_block_bytes.clone());
    let parsed_block = ZebraBlock::zcash_deserialize(&mut bounded_cursor)?;
    assert_eq!(
        bounded_cursor.position(),
        u64::try_from(raw_block_bytes.len())?
    );
    assert_eq!(parsed_block.transactions.len(), 1);

    let mut oversized_cursor = Cursor::new(oversized_block_bytes.clone());
    assert!(ZebraBlock::zcash_deserialize(&mut oversized_cursor).is_err());

    // SourceBlock intentionally validates only the header prefix. Full
    // block bounds are enforced by the block decoder in preparation.
    let source_block = SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        BlockHeight::new(1),
        raw_block_bytes,
    )?;
    assert_eq!(source_block.height, BlockHeight::new(1));
    assert!(
        SourceBlock::from_raw_block_bytes(
            Network::ZcashRegtest,
            BlockHeight::new(1),
            oversized_block_bytes,
        )
        .is_ok()
    );

    // Keep transaction facts covered at the same near-limit boundary.
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let large_transaction = large_transparent_v4_transaction(output_count)?;
    let facts = parse_transaction_public_facts(&large_transaction, None, &activations)?;

    assert_eq!(facts.version, TransactionVersion::V4);
    assert_eq!(usize::try_from(facts.size_bytes)?, large_transaction.len(),);
    assert_eq!(
        facts.counts.transparent_input_count, 1,
        "the synthetic V4 transaction retains its structurally decoded input",
    );
    assert_eq!(
        facts.counts.transparent_output_count,
        u32::try_from(output_count)?,
    );

    Ok(())
}

/// Identifiers as Zinder derived them before it trusted the block parse:
/// a second librustzcash parse of the bytes with the branch ID that Zebra's
/// network upgrade maps back to.
fn second_parse_witnessed_identifiers(
    transaction: &ZebraTransaction,
    raw_transaction_bytes: &[u8],
) -> Result<([u8; 32], [u8; 32]), Box<dyn Error>> {
    let branch_id = transaction
        .network_upgrade()
        .and_then(|network_upgrade| network_upgrade.branch_id())
        .ok_or("witnessed transaction has no supported branch ID")?;
    let branch_id = BranchId::try_from(u32::from(branch_id))?;
    let mut cursor = Cursor::new(raw_transaction_bytes);
    let reparsed = LibrustzcashTransaction::read(&mut cursor, branch_id)?;
    if usize::try_from(cursor.position())? != raw_transaction_bytes.len() {
        return Err("second parse left bytes unread".into());
    }
    if reparsed.version() != transaction.tx_version() || reparsed.consensus_branch_id() != branch_id
    {
        return Err("second parse disagrees with the Zebra transaction".into());
    }
    let auth_digest: [u8; 32] = reparsed.auth_commitment().as_bytes().try_into()?;
    Ok((*reparsed.txid().as_ref(), auth_digest))
}

/// Checks one transaction's byte-path and decoded-path facts against the
/// second-parse identifiers, and returns whether it is witnessed.
fn assert_identifiers_match_second_parse(
    raw_transaction_bytes: &[u8],
) -> Result<bool, Box<dyn Error>> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let decoded = decode_transaction(raw_transaction_bytes)?;
    let transaction = zebra_transaction(&decoded)?;
    let byte_facts = parse_transaction_public_fact_set(raw_transaction_bytes, None, &activations)?;
    let decoded_facts = decoded.public_fact_set(None, &activations)?;
    assert_eq!(decoded_facts, byte_facts);
    let facts = byte_facts.public_facts;
    assert_eq!(
        usize::try_from(facts.size_bytes)?,
        raw_transaction_bytes.len()
    );
    assert_eq!(decoded.transaction_id(), facts.transaction_id);
    assert_eq!(decoded.auth_digest(), facts.auth_digest);
    if transaction.network_upgrade().is_none() {
        assert_eq!(
            facts.transaction_id,
            TransactionId::from_bytes(transaction.hash().0)
        );
        assert_eq!((facts.auth_digest, facts.wtxid), (None, None));
        return Ok(false);
    }
    let (transaction_id, auth_digest) =
        second_parse_witnessed_identifiers(transaction, raw_transaction_bytes)?;
    let mut wtxid = [0_u8; 64];
    wtxid[..32].copy_from_slice(&transaction_id);
    wtxid[32..].copy_from_slice(&auth_digest);
    assert_eq!(
        facts.transaction_id,
        TransactionId::from_bytes(transaction_id)
    );
    assert_eq!(facts.auth_digest, Some(AuthDigest::from_bytes(auth_digest)));
    assert_eq!(facts.wtxid, Some(Wtxid::from_bytes(wtxid)));
    Ok(true)
}

/// A decoded transaction with the bytes it was decoded from.
type FixtureTransaction = (DecodedTransaction, Vec<u8>);

/// Decodes a fixture block and each of its transactions again from the
/// block bytes its byte range locates.
fn fixture_transactions(fixture_json: &str) -> Result<Vec<FixtureTransaction>, Box<dyn Error>> {
    let raw_block = fixture_block_bytes(fixture_json)?;
    let block = decode_block(&raw_block)?;
    block
        .transactions()
        .iter()
        .map(|in_block| {
            let raw_transaction_bytes = raw_block
                .get(in_block.byte_range())
                .ok_or("transaction byte range leaves the block")?
                .to_vec();
            let decoded = decode_transaction(&raw_transaction_bytes)?;
            assert_eq!(decoded.transaction_id(), in_block.transaction_id());
            assert_eq!(decoded.serialized_size(), in_block.serialized_size());
            Ok((decoded, raw_transaction_bytes))
        })
        .collect()
}

#[test]
fn every_fixture_transaction_keeps_the_identifiers_of_a_second_parse() -> Result<(), Box<dyn Error>>
{
    let mut covered = BTreeSet::new();
    for fixture_json in BLOCK_FIXTURES {
        for (decoded, raw_transaction_bytes) in fixture_transactions(fixture_json)? {
            assert_identifiers_match_second_parse(&raw_transaction_bytes)?;
            let transaction = zebra_transaction(&decoded)?;
            covered.insert((
                transaction.version(),
                transaction.network_upgrade(),
                decoded.is_coinbase(),
            ));
        }
    }

    for required in [
        (1, None, true),
        (2, None, false),
        (4, None, true),
        (4, None, false),
        (5, Some(ZebraNetworkUpgrade::Nu5), false),
        (5, Some(ZebraNetworkUpgrade::Nu6_2), false),
        (6, Some(ZebraNetworkUpgrade::Nu6_3), true),
        (6, Some(ZebraNetworkUpgrade::Nu6_3), false),
        (6, Some(ZebraNetworkUpgrade::Nu7), true),
        (6, Some(ZebraNetworkUpgrade::Nu7), false),
    ] {
        assert!(
            covered.contains(&required),
            "fixtures lack {required:?}; covered {covered:?}"
        );
    }
    Ok(())
}

/// Flips one byte of a captured v5 or v6 transaction at a time.
///
/// Flips in proofs and signatures change only the authorizing digest,
/// flips in note ciphertexts change only the transaction ID, and flips in
/// curve points or lengths usually fail the decode. Whenever the decoder
/// accepts the bytes, its identifiers must equal the second parse's.
#[test]
fn mutated_witnessed_transactions_keep_the_identifiers_of_a_second_parse()
-> Result<(), Box<dyn Error>> {
    let mut witnessed = Vec::new();
    for fixture_json in BLOCK_FIXTURES {
        for (decoded, raw_transaction_bytes) in fixture_transactions(fixture_json)? {
            if zebra_transaction(&decoded)?.network_upgrade().is_some() {
                witnessed.push(raw_transaction_bytes);
            }
        }
    }
    let transaction_count = witnessed.len();
    let accepted = AtomicUsize::new(0);
    let config = Config {
        cases: 512,
        failure_persistence: None,
        ..Config::default()
    };
    let rng = TestRng::deterministic_rng(config.rng_algorithm);
    let mut runner = TestRunner::new_with_rng(config, rng);
    runner
        .run(
            &(0..transaction_count, any::<usize>(), 1_u8..=u8::MAX),
            |(transaction_index, position, flip)| {
                let mut mutated = witnessed[transaction_index].clone();
                let position = position % mutated.len();
                mutated[position] ^= flip;
                if decode_transaction(&mutated).is_err() {
                    return Ok(());
                }
                accepted.fetch_add(1, Ordering::Relaxed);
                assert_identifiers_match_second_parse(&mutated)
                    .map(|_| ())
                    .map_err(|error| TestCaseError::fail(error.to_string()))
            },
        )
        .map_err(|error| error.to_string())?;
    assert!(
        accepted.load(Ordering::Relaxed) >= 128,
        "too few mutated transactions parsed to exercise the property"
    );
    Ok(())
}

/// The wallet scan data, coinbase reads, and component counts agree with
/// what zebra-chain reads from the same fixture blocks.
#[test]
fn compact_data_and_coinbase_reads_agree_with_the_library() -> Result<(), Box<dyn Error>> {
    for fixture_json in BLOCK_FIXTURES {
        let raw_block = fixture_block_bytes(fixture_json)?;
        let library_block = ZebraBlock::zcash_deserialize(&mut Cursor::new(&raw_block))?;
        let block = decode_block(&raw_block)?;
        let coinbase = block
            .transactions()
            .first()
            .ok_or("fixture block has no transactions")?;
        assert_eq!(
            coinbase.coinbase_height().map(BlockHeight::value),
            library_block.coinbase_height().map(|height| height.0)
        );
        let library_coinbase = library_block
            .transactions
            .first()
            .ok_or("fixture block has no transactions")?;
        assert_eq!(
            coinbase.coinbase_miner_data(),
            library_coinbase
                .inputs()
                .iter()
                .find_map(zebra_chain::transparent::Input::miner_data)
                .cloned()
        );
        for transaction in block.transactions() {
            let scan = transaction.compact_transaction_data()?;
            let counts = transaction.component_counts();
            let library = zebra_transaction(transaction)?;
            assert_eq!(scan.fee_zat, None);
            assert_eq!(
                scan.sapling_spends.len(),
                usize::try_from(counts.sapling_spend_count)?
            );
            assert_eq!(
                scan.sapling_outputs.len(),
                usize::try_from(counts.sapling_output_count)?
            );
            assert_eq!(
                scan.orchard_actions.len(),
                usize::try_from(counts.orchard_action_count)?
            );
            assert_eq!(
                scan.ironwood_actions.len(),
                usize::try_from(counts.ironwood_action_count)?
            );
            assert_eq!(scan.transparent_outputs.len(), library.outputs().len());
            assert_eq!(
                scan.transparent_inputs.len(),
                library
                    .inputs()
                    .iter()
                    .filter(|input| input.outpoint().is_some())
                    .count()
            );
            assert_eq!(transaction.is_coinbase(), library.is_coinbase());
            assert_eq!(
                transaction.has_transparent_inputs(),
                library.has_transparent_inputs()
            );
        }
    }
    Ok(())
}

#[test]
fn compact_note_ciphertext_prefix_rejects_short_buffers() {
    let short_ciphertext = [0u8; COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN - 1];
    assert!(matches!(
        compact_note_ciphertext_prefix(&short_ciphertext),
        Err(DecodeError::Malformed { .. })
    ));
}

#[test]
fn compact_note_ciphertext_prefix_returns_first_wallet_scan_prefix_bytes()
-> Result<(), Box<dyn Error>> {
    let ciphertext = [1u8; 580];
    let prefix = compact_note_ciphertext_prefix(&ciphertext)?;

    assert_eq!(prefix, [1u8; COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN]);
    Ok(())
}

fn minimal_transaction_encodings() -> Result<[Vec<u8>; 6], Box<dyn Error>> {
    let versions = [
        (LibrustzcashTransactionVersion::Sprout(1), BranchId::Sprout),
        (LibrustzcashTransactionVersion::Sprout(2), BranchId::Sprout),
        (LibrustzcashTransactionVersion::V3, BranchId::Overwinter),
        (LibrustzcashTransactionVersion::V4, BranchId::Canopy),
        (LibrustzcashTransactionVersion::V5, BranchId::Nu5),
    ];
    let mut encodings = versions
        .into_iter()
        .map(|(version, branch_id)| {
            let transaction = LibrustzcashTransactionData::<Authorized>::from_parts(
                version,
                branch_id,
                0,
                LibrustzcashBlockHeight::from_u32(0),
                None,
                None,
                None,
                None,
            )
            .freeze()?;
            let mut bytes = Vec::new();
            transaction.write(&mut bytes)?;
            Ok::<_, Box<dyn Error>>(bytes)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let transaction = LibrustzcashTransactionData::<Authorized>::from_parts_v6(
        BranchId::Nu6_3,
        0,
        LibrustzcashBlockHeight::from_u32(0),
        None,
        None,
        None,
        None,
    )
    .freeze()?;
    let mut bytes = Vec::new();
    transaction.write(&mut bytes)?;
    encodings.push(bytes);
    encodings
        .try_into()
        .map_err(|_| std::io::Error::other("expected six transaction encodings").into())
}

fn large_transparent_v4_transaction(output_count: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let transparent_bundle = TransparentBundle {
        vin: vec![TxIn::from_parts(
            OutPoint::new([0x42; 32], 0),
            Script::default(),
            u32::MAX,
        )],
        vout: std::iter::repeat_with(|| TxOut::new(Zatoshis::ZERO, Script::default()))
            .take(output_count)
            .collect(),
        authorization: TransparentAuthorized,
    };
    let transaction = LibrustzcashTransactionData::<Authorized>::from_parts(
        LibrustzcashTransactionVersion::V4,
        BranchId::Canopy,
        0,
        LibrustzcashBlockHeight::from_u32(0),
        Some(transparent_bundle),
        None,
        None,
        None,
    )
    .freeze()?;
    let mut bytes = Vec::new();
    transaction.write(&mut bytes)?;
    Ok(bytes)
}

fn large_transparent_v4_block(output_count: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let raw_fixture = fixture_block_bytes(BLOCK_FIXTURES[4])?;
    let fixture_block = ZebraBlock::zcash_deserialize(&mut Cursor::new(raw_fixture))?;
    let transaction = ZebraTransaction::zcash_deserialize(&mut Cursor::new(
        large_transparent_v4_transaction(output_count)?,
    ))?;
    let block = ZebraBlock {
        header: Arc::clone(&fixture_block.header),
        transactions: vec![Arc::new(transaction)],
    };
    let mut bytes = Vec::new();
    block.zcash_serialize(&mut bytes)?;
    Ok(bytes)
}

fn assert_transaction_identifiers_match_zebra(
    transaction: &ZebraTransaction,
    fact_set: &TransactionPublicFactSet,
) {
    if transaction.network_upgrade().is_some() {
        let zebra_wtxid = ZebraWtxId::from(transaction);
        assert_eq!(
            fact_set.public_facts.transaction_id,
            TransactionId::from_bytes(zebra_wtxid.id.0)
        );
        assert_eq!(
            fact_set.public_facts.auth_digest,
            Some(AuthDigest::from_bytes(zebra_wtxid.auth_digest.0))
        );
        assert_eq!(
            fact_set.public_facts.wtxid,
            Some(Wtxid::from_bytes(zebra_wtxid.as_bytes()))
        );
    } else {
        assert_eq!(
            fact_set.public_facts.transaction_id,
            TransactionId::from_bytes(transaction.hash().0)
        );
        assert_eq!(fact_set.public_facts.auth_digest, None);
        assert_eq!(fact_set.public_facts.wtxid, None);
    }
}

/// Returns the `zebra-chain` value of a transaction the Zebra backend decoded.
fn zebra_transaction(decoded: &DecodedTransaction) -> Result<&ZebraTransaction, Box<dyn Error>> {
    decoded
        .zebra_transaction()
        .ok_or_else(|| "the transaction must be Zebra-decoded".into())
}

#[test]
fn fixture_transparent_sizes_match_the_librustzcash_encoding() -> Result<(), Box<dyn Error>> {
    let mut sized_inputs = 0_usize;
    for fixture_json in BLOCK_FIXTURES {
        for (decoded, raw_transaction_bytes) in fixture_transactions(fixture_json)? {
            let reference =
                LibrustzcashTransaction::read(&raw_transaction_bytes[..], BranchId::Canopy)?;
            let counts = decoded.component_counts();

            assert_eq!(
                (
                    counts.transparent_input_size_bytes,
                    counts.transparent_output_size_bytes
                ),
                librustzcash_transparent_sizes(&reference)?
            );
            sized_inputs += usize::try_from(counts.transparent_input_count)?;
        }
    }
    assert!(sized_inputs > 0, "fixtures carry no transparent inputs");
    Ok(())
}

/// Both backends count each script with its `compactSize` length prefix,
/// across the prefix's one- and three-byte encodings.
#[test]
fn transparent_sizes_count_each_script_and_its_length_prefix() -> Result<(), Box<dyn Error>> {
    for script_length in [0_usize, 25, 252, 253, 10_000] {
        let length_prefix_size = if script_length < 253 { 1 } else { 3 };
        let script = script_of_length(script_length)?;
        let transparent_bundle = TransparentBundle {
            vin: vec![
                TxIn::from_parts(OutPoint::new([0x42; 32], 0), script.clone(), u32::MAX),
                TxIn::from_parts(OutPoint::new([0x43; 32], 1), Script::default(), 0),
            ],
            vout: vec![
                TxOut::new(Zatoshis::ZERO, script),
                TxOut::new(Zatoshis::ZERO, Script::default()),
            ],
            authorization: TransparentAuthorized,
        };
        let transaction = LibrustzcashTransactionData::<Authorized>::from_parts(
            LibrustzcashTransactionVersion::V5,
            BranchId::Nu5,
            0,
            LibrustzcashBlockHeight::from_u32(0),
            Some(transparent_bundle),
            None,
            None,
            None,
        )
        .freeze()?;
        let mut bytes = Vec::new();
        transaction.write(&mut bytes)?;

        // An input is a 36-byte outpoint, the script, and a 4-byte sequence;
        // an output is an 8-byte amount and the script.
        let expected_input_size = (36 + length_prefix_size + script_length + 4) + 41;
        let expected_output_size = (8 + length_prefix_size + script_length) + 9;
        let expected = (
            u32::try_from(expected_input_size)?,
            u32::try_from(expected_output_size)?,
        );
        let zakura_decoded = DecodedTransaction {
            transaction: LibraryTransaction::Zakura(crate::decode::zakura::read_transaction(
                Cursor::new(&bytes),
                &bytes,
            )?),
            byte_range: 0..bytes.len(),
        };
        for decoded in [decode_transaction(&bytes)?, zakura_decoded] {
            let counts = decoded.component_counts();
            assert_eq!(
                (
                    counts.transparent_input_size_bytes,
                    counts.transparent_output_size_bytes
                ),
                expected
            );
        }
        assert_eq!(librustzcash_transparent_sizes(&transaction)?, expected);
    }
    Ok(())
}

fn script_of_length(script_length: usize) -> Result<Script, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(script_length + 3);
    if script_length < 253 {
        encoded.push(u8::try_from(script_length)?);
    } else {
        encoded.push(0xfd);
        encoded.extend_from_slice(&u16::try_from(script_length)?.to_le_bytes());
    }
    encoded.resize(encoded.len() + script_length, 0x51);
    Ok(Script::read(&encoded[..])?)
}

fn librustzcash_transparent_sizes(
    transaction: &LibrustzcashTransaction,
) -> Result<(u32, u32), Box<dyn Error>> {
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok((0, 0));
    };
    let mut inputs = Vec::new();
    for input in &bundle.vin {
        input.write(&mut inputs)?;
    }
    let mut outputs = Vec::new();
    for output in &bundle.vout {
        output.write(&mut outputs)?;
    }
    Ok((u32::try_from(inputs.len())?, u32::try_from(outputs.len())?))
}

/// The Zakura backend reads every version 5 and 6 fixture transaction to the
/// facts the zebra-chain backend reads, so which library a transaction takes
/// does not change what Zinder stores for it.
#[test]
fn both_backends_read_version_5_and_6_fixtures_to_the_same_facts() -> Result<(), Box<dyn Error>> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let mut compared_versions = BTreeSet::new();
    for fixture_json in BLOCK_FIXTURES {
        for (zebra_decoded, raw_transaction) in fixture_transactions(fixture_json)? {
            let version = zebra_decoded.version();
            if !matches!(version, TransactionVersion::V5 | TransactionVersion::V6) {
                continue;
            }
            let zakura_decoded = DecodedTransaction {
                transaction: LibraryTransaction::Zakura(crate::decode::zakura::read_transaction(
                    Cursor::new(&raw_transaction),
                    &raw_transaction,
                )?),
                byte_range: zebra_decoded.byte_range(),
            };
            assert_backends_agree(&zebra_decoded, &zakura_decoded, &activations)?;
            compared_versions.insert(version.effective_version());
        }
    }
    assert_eq!(compared_versions, BTreeSet::from([5, 6]));
    Ok(())
}

fn assert_backends_agree(
    zebra_decoded: &DecodedTransaction,
    zakura_decoded: &DecodedTransaction,
    activations: &NetworkUpgradeActivations,
) -> Result<(), Box<dyn Error>> {
    assert!(zakura_decoded.is_zakura_decoded());
    assert_eq!(
        zakura_decoded.transaction_id(),
        zebra_decoded.transaction_id()
    );
    assert_eq!(zakura_decoded.auth_digest(), zebra_decoded.auth_digest());
    assert_eq!(zakura_decoded.version(), zebra_decoded.version());
    assert_eq!(zakura_decoded.is_coinbase(), zebra_decoded.is_coinbase());
    assert_eq!(
        zakura_decoded.has_transparent_inputs(),
        zebra_decoded.has_transparent_inputs()
    );
    assert_eq!(
        zakura_decoded.coinbase_height(),
        zebra_decoded.coinbase_height()
    );
    assert_eq!(
        zakura_decoded.coinbase_miner_data(),
        zebra_decoded.coinbase_miner_data()
    );
    assert_eq!(
        zakura_decoded.component_counts(),
        zebra_decoded.component_counts()
    );
    assert_eq!(
        zakura_decoded.public_fact_set(None, activations)?,
        zebra_decoded.public_fact_set(None, activations)?
    );
    assert_eq!(
        zakura_decoded.compact_transaction_data()?,
        zebra_decoded.compact_transaction_data()?
    );
    Ok(())
}
