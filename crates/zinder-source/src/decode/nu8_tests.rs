use std::{error::Error, io::Cursor};

use proptest::{
    arbitrary::any,
    test_runner::{Config, TestCaseError, TestRng, TestRunner},
};

use zcash_primitives::transaction::{
    Transaction as LibrustzcashTransaction,
    bytes::{
        BundleType, BundleVariant, OpaqueEffectBundleBytes, TransactionBytes, V7AuthBundleBytes,
        V7EffectBundleBytes, V7TransactionBodyBytes, ValuePoolDeltaBytes,
    },
    zip248::BundleId,
};
use zcash_protocol::consensus::{BlockHeight as LibrustzcashBlockHeight, BranchId};
use zinder_core::{
    BlockHeight, Network, NetworkUpgradeActivations, TransactionId, TransactionVersion,
    TransparentInputFact, TransparentLock, TransparentOutPoint, transaction_fee_zat,
    wire::{
        decode_rpc_auth_digest_hex, decode_rpc_transaction_id_hex, encode_internal_transaction_id,
        encode_rpc_transaction_id_hex,
    },
};
use zinder_testkit::{NU8_ACTIVATION_HEIGHT, Nu8RegtestChain, Nu8TransactionOracle};

use super::v7_refusal::{V7_HEADER, V7_VERSION_GROUP_ID};
use crate::decode::{
    DecodeError, DecodedTransaction, NewerProtocol, decode_block, decode_transaction,
    decode_transaction_prefix, transaction_merkle_root,
};

mod bundle_shapes;
mod lock_time;

/// One fixture transaction decoded from its block, with the node's answer.
struct DecodedFixtureTransaction {
    height: u32,
    decoded: DecodedTransaction,
    raw_transaction: Vec<u8>,
    oracle: Nu8TransactionOracle,
}

/// Every transaction of the fixture chain from genesis to its tip.
///
/// `zinder-testkit` links its own copy of this crate, so only its raw bytes
/// and its `zinder-core` values, never its decoding types, cross into the
/// decoding under test.
fn decoded_fixture_chain() -> Result<Vec<DecodedFixtureTransaction>, Box<dyn Error>> {
    let fixture = Nu8RegtestChain::load()?;
    let mut decoded_transactions = Vec::new();
    for height in (0..=fixture.tip()?.height.value()).map(BlockHeight::new) {
        let raw_block = fixture
            .raw_block_bytes(height)
            .ok_or_else(|| format!("fixture has no block at height {}", height.value()))?;
        let block = decode_block(raw_block)?;
        assert_eq!(
            block.serialize_to_vec()?,
            raw_block,
            "block at height {} must re-serialize byte-for-byte",
            height.value()
        );
        let oracles = fixture.oracles(height);
        assert_eq!(
            block.transactions().len(),
            oracles.len(),
            "transaction count at height {}",
            height.value()
        );
        for (decoded, oracle) in block.transactions().iter().zip(oracles) {
            let raw_transaction = raw_block
                .get(decoded.byte_range())
                .ok_or("transaction byte range leaves the block")?
                .to_vec();
            decoded_transactions.push(DecodedFixtureTransaction {
                height: height.value(),
                decoded: decoded.clone(),
                raw_transaction,
                oracle: oracle.clone(),
            });
        }
    }
    Ok(decoded_transactions)
}

fn fixture_transaction(
    chain: &[DecodedFixtureTransaction],
    height: u32,
    index_in_block: usize,
) -> Result<&DecodedFixtureTransaction, Box<dyn Error>> {
    chain
        .iter()
        .filter(|transaction| transaction.height == height)
        .nth(index_in_block)
        .ok_or_else(|| format!("fixture has no transaction {index_in_block} at {height}").into())
}

fn regtest_activations() -> NetworkUpgradeActivations {
    NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        vec![zinder_core::NetworkUpgradeActivation {
            branch_id: zinder_core::ConsensusBranchId::new(0x42E1_3092),
            activation_height: NU8_ACTIVATION_HEIGHT,
            name: zinder_core::ZIP317_REVISION_3_UPGRADE_NAME.to_owned(),
        }],
    )
    .unwrap_or_else(|_| NetworkUpgradeActivations::empty(Network::ZcashRegtest))
}

/// E2: every transaction of every block keeps the node's identifiers.
#[test]
fn every_nu8_fixture_transaction_has_the_node_transaction_id_and_auth_digest()
-> Result<(), Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    assert_eq!(chain.first().map(|transaction| transaction.height), Some(0));
    assert_eq!(
        chain.last().map(|transaction| transaction.height),
        Some(133)
    );
    for transaction in &chain {
        let DecodedFixtureTransaction {
            height,
            decoded,
            raw_transaction,
            oracle,
        } = transaction;
        assert_eq!(
            decoded.transaction_id(),
            oracle.transaction_id,
            "transaction ID at height {height}"
        );
        assert_eq!(
            decoded.auth_digest(),
            oracle.auth_digest,
            "auth digest of {} at height {height}",
            encode_rpc_transaction_id_hex(oracle.transaction_id)
        );
        assert_eq!(decoded.version().effective_version(), oracle.version);
        assert_eq!(decoded.is_coinbase(), oracle.is_coinbase);
        assert_eq!(decoded.serialized_size(), raw_transaction.len());
        let standalone = decode_transaction(raw_transaction)?;
        assert_eq!(standalone.transaction_id(), decoded.transaction_id());
        assert_eq!(standalone.auth_digest(), decoded.auth_digest());
    }
    Ok(())
}

#[test]
fn fixture_chain_carries_version_5_and_7_after_nu8_activation() -> Result<(), Box<dyn Error>> {
    let mut nu8_versions = Vec::new();
    for transaction in decoded_fixture_chain()? {
        if transaction.height >= NU8_ACTIVATION_HEIGHT.value() {
            nu8_versions.push(transaction.decoded.version());
        }
    }
    assert!(nu8_versions.contains(&TransactionVersion::V7));
    assert!(nu8_versions.contains(&TransactionVersion::V5));
    Ok(())
}

/// E4 at the facts level, with every legacy input and output.
#[test]
fn post_quantum_outputs_follow_the_legacy_outputs_in_one_index_space() -> Result<(), Box<dyn Error>>
{
    let activations = regtest_activations();
    let mut post_quantum_output_count = 0;
    for transaction in decoded_fixture_chain()? {
        let oracle = &transaction.oracle;
        let fact_set = transaction.decoded.public_fact_set(None, &activations)?;
        let expected_inputs = oracle
            .script_inputs
            .iter()
            .enumerate()
            .map(|(position, outpoint)| {
                Ok(TransparentInputFact::new(
                    u32::try_from(position)?,
                    *outpoint,
                ))
            })
            .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
        assert_eq!(fact_set.transparent_inputs, expected_inputs);
        assert_eq!(
            fact_set.transparent_outputs.len(),
            oracle.script_outputs.len() + oracle.post_quantum_outputs.len()
        );
        for (fact, ((output_index, value_zat), script_pub_key)) in fact_set
            .transparent_outputs
            .iter()
            .zip(oracle.script_outputs.iter().zip(&oracle.script_pub_keys))
        {
            assert_eq!(fact.output_index, *output_index);
            assert_eq!(fact.value_zat, *value_zat);
            assert_eq!(fact.script_pub_key(), Some(script_pub_key.as_slice()));
        }
        for expected in &oracle.post_quantum_outputs {
            post_quantum_output_count += 1;
            let fact = fact_set
                .transparent_outputs
                .get(usize::try_from(expected.output_index)?)
                .ok_or("post-quantum output index leaves the output list")?;
            assert_eq!(fact.output_index, expected.output_index);
            assert_eq!(fact.value_zat, expected.value_zat);
            let TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            } = &fact.lock
            else {
                return Err(format!("output {} is not post-quantum", expected.output_index).into());
            };
            assert_eq!(*format, expected.format);
            assert_eq!(*scheme, expected.scheme);
            assert_eq!(*commitment, expected.commitment);
            assert_eq!(fact.script_pub_key(), None);
            assert_eq!(
                fact.lock_hash(),
                zinder_core::TransparentLockHash::of_post_quantum(*format, *scheme, commitment)
            );
        }
        assert_eq!(
            fact_set.public_facts.counts.transparent_output_count,
            u32::try_from(fact_set.transparent_outputs.len())?
        );
    }
    assert_eq!(post_quantum_output_count, 14);
    Ok(())
}

/// The post-quantum facts a mempool entry takes are the post-quantum entries
/// of the full fact set, in order, for every fixture transaction.
#[test]
fn post_quantum_transparent_facts_match_the_fact_set() -> Result<(), Box<dyn Error>> {
    let activations = regtest_activations();
    let mut checked = (0, 0);
    for transaction in decoded_fixture_chain()? {
        let fact_set = transaction.decoded.public_fact_set(None, &activations)?;
        let facts = transaction.decoded.post_quantum_transparent_facts();

        let script_output_count = transaction.oracle.script_outputs.len();
        let numbered: Vec<_> = facts
            .outputs
            .iter()
            .enumerate()
            .map(|(position, output)| {
                Ok(zinder_core::TransparentOutputFact {
                    output_index: u32::try_from(script_output_count + position)?,
                    value_zat: output.value_zat,
                    lock: output.lock(),
                })
            })
            .collect::<Result<_, Box<dyn Error>>>()?;
        assert_eq!(
            fact_set.transparent_outputs.get(script_output_count..),
            Some(numbered.as_slice())
        );
        assert_eq!(
            facts.spent_outpoints,
            fact_set
                .post_quantum_inputs
                .iter()
                .map(|input| input.spent_outpoint)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            facts.spent_outpoints,
            transaction.oracle.post_quantum_inputs
        );
        checked.0 += facts.outputs.len();
        checked.1 += facts.spent_outpoints.len();
    }
    assert_eq!(checked, (14, 8));
    Ok(())
}

#[test]
fn version_7_compact_transaction_data_matches_fixture_post_quantum_oracle()
-> Result<(), Box<dyn Error>> {
    let mut checked = (0, 0);
    for transaction in decoded_fixture_chain()? {
        let compact = transaction.decoded.compact_transaction_data()?;
        let expected_inputs: Vec<_> = transaction
            .oracle
            .post_quantum_inputs
            .iter()
            .map(|outpoint| zinder_core::CompactTransparentInput {
                previous_transaction_id: outpoint.transaction_id,
                previous_output_index: outpoint.output_index,
            })
            .collect();
        let expected_outputs: Vec<_> = transaction
            .oracle
            .post_quantum_outputs
            .iter()
            .map(|output| zinder_core::PostQuantumOutput {
                value_zat: output.value_zat,
                format: output.format,
                scheme: output.scheme,
                commitment: output.commitment,
            })
            .collect();
        assert_eq!(compact.post_quantum_inputs, expected_inputs);
        assert_eq!(compact.post_quantum_outputs, expected_outputs);
        checked.0 += compact.post_quantum_outputs.len();
        checked.1 += compact.post_quantum_inputs.len();
    }
    assert_eq!(checked, (14, 8));
    Ok(())
}

/// The transparent sizes of every version 7 fixture transaction reconcile
/// with the bytes of its transparent bundle and the node's output scripts.
///
/// ZIP 317 Revision 3 counts the 2-byte `sighashInfo` on every version 7
/// transparent input (both legacy `vin()` inputs and post-quantum inputs). The
/// bundle's other bytes are its four `compactSize` list counts and, with any
/// input, its 4-byte lock time.
#[test]
fn version_7_transparent_sizes_reconcile_with_the_transparent_bundle_bytes()
-> Result<(), Box<dyn Error>> {
    let mut sized = (0, 0, 0);
    for transaction in decoded_fixture_chain()? {
        if transaction.oracle.version != 7 {
            continue;
        }
        let (legacy_inputs, post_quantum_inputs, post_quantum_outputs) =
            assert_v7_transparent_sizes(&transaction)?;
        sized.0 += legacy_inputs;
        sized.1 += post_quantum_inputs;
        sized.2 += post_quantum_outputs;
    }
    assert!(
        sized.0 > 0 && sized.1 > 0 && sized.2 > 0,
        "version 7 fixtures lack a legacy input, a post-quantum input, or a post-quantum output: {sized:?}"
    );
    Ok(())
}

fn assert_v7_transparent_sizes(
    transaction: &DecodedFixtureTransaction,
) -> Result<(usize, usize, usize), Box<dyn Error>> {
    let oracle = &transaction.oracle;
    let counts = transaction.decoded.component_counts();
    let mut output_size = 42 * oracle.post_quantum_outputs.len();
    for script in &oracle.script_pub_keys {
        output_size += 8 + compact_size(script.len())?.len() + script.len();
    }
    assert_eq!(
        usize::try_from(counts.transparent_output_size_bytes)?,
        output_size
    );

    let parsed = TransactionBytes::read(Cursor::new(&transaction.raw_transaction))?;
    let body = parsed
        .body()
        .as_v7()
        .ok_or("version 7 fixture has no v7 body")?;
    let mut effect_bytes = Vec::new();
    if let Some(transparent) = body.transparent() {
        transparent.write(&mut effect_bytes)?;
    }
    let mut auth_bytes = Vec::new();
    if let Some(transparent_auth) = body.transparent_auth() {
        transparent_auth.write(&mut auth_bytes)?;
    }
    let transparent_bytes = effect_bytes.len() + auth_bytes.len();
    let legacy_inputs = oracle.script_inputs.len();
    let post_quantum_inputs = oracle.post_quantum_inputs.len();
    let mut framing = if legacy_inputs + post_quantum_inputs > 0 {
        4
    } else {
        0
    };
    for list_count in [
        legacy_inputs,
        oracle.script_outputs.len(),
        post_quantum_inputs,
        oracle.post_quantum_outputs.len(),
    ] {
        framing += compact_size(list_count)?.len();
    }
    let expected_size = if transparent_bytes == 0 {
        0
    } else {
        transparent_bytes - framing
    };
    assert_eq!(
        usize::try_from(counts.transparent_input_size_bytes())?
            + usize::try_from(counts.transparent_output_size_bytes)?,
        expected_size,
        "transparent sizes of {}",
        encode_rpc_transaction_id_hex(oracle.transaction_id)
    );
    let (expected_legacy_input_bytes, expected_pq_input_bytes) =
        v7_input_sizes_from_transparent_auth(&auth_bytes, legacy_inputs, post_quantum_inputs)?;
    assert_eq!(
        usize::try_from(counts.transparent_legacy_input_size_bytes)?,
        expected_legacy_input_bytes,
        "legacy input bytes of {}",
        encode_rpc_transaction_id_hex(oracle.transaction_id)
    );
    assert_eq!(
        usize::try_from(counts.transparent_pq_input_size_bytes)?,
        expected_pq_input_bytes,
        "post-quantum input bytes of {}",
        encode_rpc_transaction_id_hex(oracle.transaction_id)
    );
    Ok((
        legacy_inputs,
        post_quantum_inputs,
        oracle.post_quantum_outputs.len(),
    ))
}

fn read_compact_size_field_len(cursor: &mut &[u8]) -> Result<usize, Box<dyn Error>> {
    let first = *cursor.first().ok_or("unexpected EOF reading compactSize")?;
    let (prefix_len, payload_len) = match first {
        0..=0xFC => (1, usize::from(first)),
        0xFD => {
            let bytes: [u8; 2] = cursor
                .get(1..3)
                .ok_or("unexpected EOF reading u16 compactSize")?
                .try_into()?;
            (3, usize::from(u16::from_le_bytes(bytes)))
        }
        0xFE => {
            let bytes: [u8; 4] = cursor
                .get(1..5)
                .ok_or("unexpected EOF reading u32 compactSize")?
                .try_into()?;
            (5, usize::try_from(u32::from_le_bytes(bytes))?)
        }
        0xFF => {
            let bytes: [u8; 8] = cursor
                .get(1..9)
                .ok_or("unexpected EOF reading u64 compactSize")?
                .try_into()?;
            (9, usize::try_from(u64::from_le_bytes(bytes))?)
        }
    };
    let field_len = prefix_len + payload_len;
    *cursor = cursor
        .get(field_len..)
        .ok_or("unexpected EOF reading compactSize payload")?;
    Ok(field_len)
}

fn v7_input_sizes_from_transparent_auth(
    auth_bytes: &[u8],
    legacy_inputs: usize,
    post_quantum_inputs: usize,
) -> Result<(usize, usize), Box<dyn Error>> {
    const OUTPOINT_AND_SEQUENCE_BYTES: usize = 36 + 4;
    let mut cursor = auth_bytes;
    let mut legacy_total = 0_usize;
    for _ in 0..legacy_inputs {
        let sighash_info_len = read_compact_size_field_len(&mut cursor)?;
        let script_sig_len = read_compact_size_field_len(&mut cursor)?;
        legacy_total += OUTPOINT_AND_SEQUENCE_BYTES + sighash_info_len + script_sig_len;
    }
    let mut pq_total = 0_usize;
    for _ in 0..post_quantum_inputs {
        let sighash_info_len = read_compact_size_field_len(&mut cursor)?;
        let script_sig_len = read_compact_size_field_len(&mut cursor)?;
        pq_total += OUTPOINT_AND_SEQUENCE_BYTES + sighash_info_len + script_sig_len;
    }
    if !cursor.is_empty() {
        return Err(format!(
            "unparsed trailing bytes in v7 transparent_auth: {}",
            cursor.len()
        )
        .into());
    }
    Ok((legacy_total, pq_total))
}

/// A version 7 transaction decoded with a mined height below NU8 activation
/// is rejected as malformed rather than counted under pre-NU8 rules.
#[test]
fn version_7_transaction_mined_before_nu8_is_refused() -> Result<(), Box<dyn Error>> {
    let activations = regtest_activations();
    let chain = decoded_fixture_chain()?;
    let v7_tx = chain
        .iter()
        .find(|transaction| transaction.oracle.version == 7)
        .ok_or("fixture chain has no v7 transaction")?;
    let before_nu8 = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() - 1);
    assert!(matches!(
        v7_tx.decoded.public_facts(Some(before_nu8), &activations),
        Err(DecodeError::Malformed { .. })
    ));
    assert!(matches!(
        v7_tx
            .decoded
            .public_fact_set(Some(before_nu8), &activations),
        Err(DecodeError::Malformed { .. })
    ));
    assert!(
        v7_tx
            .decoded
            .public_facts(Some(NU8_ACTIVATION_HEIGHT), &activations)
            .is_ok()
    );
    Ok(())
}

/// E7 at the facts level: the stated fee and the shared fee rule both give
/// the node's fee.
#[test]
fn version_7_fees_equal_the_node_fee_bundle_delta() -> Result<(), Box<dyn Error>> {
    let activations = regtest_activations();
    let mut fees = Vec::new();
    let mut nsm_amounts = Vec::new();
    for transaction in decoded_fixture_chain()? {
        let fact_set = transaction.decoded.public_fact_set(None, &activations)?;
        let public_facts = &fact_set.public_facts;
        assert_eq!(
            public_facts.explicit_fee_zat,
            transaction.oracle.explicit_fee_zat,
            "explicit fee of {}",
            encode_rpc_transaction_id_hex(transaction.oracle.transaction_id)
        );
        assert_eq!(
            public_facts.zip233_amount_zat,
            transaction.oracle.zip233_amount_zat,
            "ZIP 233 NSM amount of {}",
            encode_rpc_transaction_id_hex(transaction.oracle.transaction_id)
        );
        if let Some(zip233_amount_zat) = public_facts.zip233_amount_zat {
            nsm_amounts.push((transaction.height, zip233_amount_zat));
        }
        if public_facts.version == TransactionVersion::V7 && !public_facts.is_coinbase {
            let fee_zat = transaction_fee_zat(
                public_facts,
                Some(fact_set.intrinsic_value_balances),
                fact_set
                    .transparent_inputs
                    .iter()
                    .map(|input| (input.spent_outpoint, None)),
                fact_set
                    .transparent_outputs
                    .iter()
                    .map(|output| output.value_zat),
            )?;
            assert_eq!(fee_zat, transaction.oracle.explicit_fee_zat);
            fees.push((transaction.height, fee_zat));
        }
    }
    assert!(fees.contains(&(111, Some(1_200))));
    assert!(fees.contains(&(112, Some(21_200))));
    assert!(nsm_amounts.contains(&(133, 500_000)));
    Ok(())
}

/// Version 7 transaction with a ZIP 233 NSM delta (bundle type 6).
///
/// Value pool deltas: transparent `+800`, fee `-700`, ZIP 233 NSM `-100`.
/// Verified against `zcash_primitives 0.32.0` (`ZTxAuthTransH_v7`).
const NSM_VECTOR_HEX: &str = "0700008020a387879230e142000000000300002003000000000000050044fdffffffffffff06009cffffffffffffff0100007201dc3d8fcea28e30673ee844428e12c960d19c18f068464571b2bbd845d52606dd00000000ffffffff02002d3101000000001976a914d7dc7ca52a897e7e7c1a52b6449acbd4b91d163588ac222d5c000000000017a914da1745e9b549bd0bfa1a569971c77eba30cd5a4b87000000000000010000050100020151";

/// Decodes a ZIP 233 NSM transaction and keeps its paid fee distinct from the
/// NSM removal amount.
#[test]
fn zip_233_nsm_transaction_decodes_and_keeps_fee_distinct_from_nsm_delta()
-> Result<(), Box<dyn Error>> {
    const EXPECTED_TXID_HEX: &str =
        "a39e9668fc8be70e2f0948a2be62332cede0685eaa9d2d0f3c8bcd4ddc809108";
    const EXPECTED_AUTH_HEX: &str =
        "1dd931719c13a4bf5bef65bb412be94dd53359b086d5937b43c1afbc9c4da61a";

    let raw = hex::decode(NSM_VECTOR_HEX)?;
    let decoded = decode_transaction(&raw)?;
    assert_eq!(decoded.version(), TransactionVersion::V7);
    assert_eq!(
        decoded.transaction_id(),
        decode_rpc_transaction_id_hex(EXPECTED_TXID_HEX)?
    );
    assert_eq!(
        decoded.auth_digest(),
        Some(decode_rpc_auth_digest_hex(EXPECTED_AUTH_HEX)?)
    );
    assert_eq!(decoded.stated_fee_zat()?, Some(700));
    assert_eq!(decoded.zip233_amount_zat(), Some(100));

    let activations = regtest_activations();
    let fact_set = decoded.public_fact_set(None, &activations)?;
    assert_eq!(fact_set.public_facts.explicit_fee_zat, Some(700));
    assert_eq!(fact_set.public_facts.zip233_amount_zat, Some(100));
    let fee_zat = transaction_fee_zat(
        &fact_set.public_facts,
        Some(fact_set.intrinsic_value_balances),
        fact_set
            .transparent_inputs
            .iter()
            .map(|input| (input.spent_outpoint, None)),
        fact_set
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    )?;
    assert_eq!(fee_zat, Some(700));
    Ok(())
}

/// Checks zero-fee NSM transactions and refuses positive ZIP 233 deltas.
#[test]
fn zip_233_zero_fee_decodes_and_positive_delta_is_malformed() -> Result<(), Box<dyn Error>> {
    let raw = hex::decode(NSM_VECTOR_HEX)?;
    let activations = regtest_activations();

    // A zero-fee version 7 transaction omits bundle type 5 and moves the full
    // 800 zatoshis to bundle type 6. Its stated fee is Some(0).
    let zero_fee_nsm = rewritten_v7_bytes(&raw, |_, _, deltas, _, _| {
        deltas.retain(|delta| delta.bundle_type() != BundleType::FEE);
        for delta in deltas.iter_mut() {
            if delta.bundle_type() == BundleType::ZIP233_NSM
                && let Ok(updated) = ValuePoolDeltaBytes::from_parts(
                    BundleType::ZIP233_NSM,
                    BundleVariant::DEFAULT,
                    -800,
                )
            {
                *delta = updated;
            }
        }
    })?;
    let zero_fee_decoded = decode_transaction(&zero_fee_nsm)?;
    assert_eq!(zero_fee_decoded.stated_fee_zat()?, Some(0));
    assert_eq!(zero_fee_decoded.zip233_amount_zat(), Some(800));
    let zero_fee_facts = zero_fee_decoded.public_fact_set(None, &activations)?;
    assert_eq!(zero_fee_facts.public_facts.explicit_fee_zat, Some(0));
    assert_eq!(zero_fee_facts.public_facts.zip233_amount_zat, Some(800));
    assert_eq!(
        transaction_fee_zat(
            &zero_fee_facts.public_facts,
            Some(zero_fee_facts.intrinsic_value_balances),
            zero_fee_facts
                .transparent_inputs
                .iter()
                .map(|input| (input.spent_outpoint, None)),
            zero_fee_facts
                .transparent_outputs
                .iter()
                .map(|output| output.value_zat),
        )?,
        Some(0)
    );

    // A positive ZIP 233 NSM delta violates consensus and is malformed, not a
    // newer protocol.
    let positive_nsm = rewritten_v7_bytes(&raw, |_, _, deltas, _, _| {
        for delta in deltas.iter_mut() {
            if delta.bundle_type() == BundleType::FEE
                && let Ok(updated) =
                    ValuePoolDeltaBytes::from_parts(BundleType::FEE, BundleVariant::DEFAULT, -900)
            {
                *delta = updated;
            }
            if delta.bundle_type() == BundleType::ZIP233_NSM
                && let Ok(updated) = ValuePoolDeltaBytes::from_parts(
                    BundleType::ZIP233_NSM,
                    BundleVariant::DEFAULT,
                    100,
                )
            {
                *delta = updated;
            }
        }
    })?;
    let refusal = decode_transaction(&positive_nsm)
        .err()
        .ok_or("a positive ZIP 233 NSM delta decoded")?;
    assert!(
        matches!(refusal, DecodeError::Malformed { .. }),
        "{refusal:?}"
    );
    assert_eq!(refusal.newer_protocol(), None);
    Ok(())
}

#[test]
fn post_quantum_spend_spends_the_funding_post_quantum_outpoint() -> Result<(), Box<dyn Error>> {
    let activations = regtest_activations();
    let chain = decoded_fixture_chain()?;
    let funding = fixture_transaction(&chain, 111, 1)?;
    let spend = fixture_transaction(&chain, 112, 1)?;
    let funding_facts = funding.decoded.public_fact_set(None, &activations)?;
    let spend_facts = spend.decoded.public_fact_set(None, &activations)?;

    let funded = TransparentOutPoint::new(funding.decoded.transaction_id(), 1);
    assert!(matches!(
        funding_facts
            .transparent_outputs
            .get(1)
            .map(|output| &output.lock),
        Some(TransparentLock::PostQuantum { .. })
    ));
    assert_eq!(
        spend_facts.post_quantum_inputs,
        vec![TransparentInputFact::new(0, funded)]
    );
    assert_eq!(spend_facts.transparent_inputs, []);
    assert_eq!(
        spend_facts.post_quantum_inputs.len(),
        spend.oracle.post_quantum_inputs.len()
    );
    for (fact, expected) in spend_facts
        .post_quantum_inputs
        .iter()
        .zip(&spend.oracle.post_quantum_inputs)
    {
        assert_eq!(fact.spent_outpoint, *expected);
    }
    assert_eq!(spend_facts.public_facts.counts.transparent_input_count, 1);
    assert_eq!(
        spend_facts.public_facts.privacy_shape,
        zinder_core::PrivacyShape::TransparentOnly
    );
    Ok(())
}

#[test]
fn coinbase_heights_come_from_the_input_script_then_the_coinbase_bundle()
-> Result<(), Box<dyn Error>> {
    let activations = regtest_activations();
    let mut checked_versions = Vec::new();
    for transaction in decoded_fixture_chain()? {
        let oracle = &transaction.oracle;
        assert_eq!(
            transaction.decoded.coinbase_height(),
            oracle.coinbase_height,
            "coinbase height of {} at {}",
            encode_rpc_transaction_id_hex(oracle.transaction_id),
            transaction.height
        );
        if oracle.is_coinbase {
            assert_eq!(
                oracle.coinbase_height,
                Some(BlockHeight::new(transaction.height))
            );
            checked_versions.push(transaction.decoded.version());
        }
        let fact_set = transaction.decoded.public_fact_set(None, &activations)?;
        assert_eq!(fact_set.lockbox_deposits, oracle.lockbox_deposits);
        assert_eq!(
            transaction.decoded.coinbase_miner_data().is_some(),
            oracle.is_coinbase
        );
    }
    assert!(checked_versions.contains(&TransactionVersion::V6));
    assert!(checked_versions.contains(&TransactionVersion::V7));
    Ok(())
}

/// Rewrites the parsed version 7 wire representation of `raw_transaction`.
fn rewritten_v7_bytes(
    raw_transaction: &[u8],
    rewrite: impl FnOnce(
        &mut u32,
        &mut u32,
        &mut Vec<ValuePoolDeltaBytes>,
        &mut Vec<V7EffectBundleBytes>,
        &mut Vec<V7AuthBundleBytes>,
    ),
) -> Result<Vec<u8>, Box<dyn Error>> {
    let parsed = TransactionBytes::read(Cursor::new(raw_transaction))?;
    let mut branch_id = parsed
        .raw_consensus_branch_id()
        .ok_or("version 7 transaction has no branch ID")?;
    let mut expiry_height = u32::from(parsed.expiry_height());
    let body = parsed
        .body()
        .as_v7()
        .ok_or("transaction has no version 7 body")?;
    let mut deltas = body.value_pool_deltas().to_vec();
    let mut effects = body.effect_bundles().to_vec();
    let mut auths = body.auth_bundles().to_vec();
    rewrite(
        &mut branch_id,
        &mut expiry_height,
        &mut deltas,
        &mut effects,
        &mut auths,
    );
    let rewritten_body = V7TransactionBodyBytes::from_parts(deltas, effects, auths)?;
    let rewritten = TransactionBytes::from_v7_parts(
        branch_id,
        LibrustzcashBlockHeight::from(expiry_height),
        rewritten_body,
    )?;
    let mut encoded = Vec::new();
    rewritten.write(&mut encoded)?;
    Ok(encoded)
}

fn version_7_transaction_without_post_quantum_parts() -> Result<Vec<u8>, Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    Ok(fixture_transaction(&chain, 115, 1)?.raw_transaction.clone())
}

#[test]
fn unchanged_v7_rewrite_still_decodes() -> Result<(), Box<dyn Error>> {
    let raw_transaction = version_7_transaction_without_post_quantum_parts()?;
    let rewritten = rewritten_v7_bytes(&raw_transaction, |_, _, _, _, _| {})?;
    assert_eq!(rewritten, raw_transaction);
    assert_eq!(
        decode_transaction(&rewritten)?.version(),
        TransactionVersion::V7
    );
    Ok(())
}

#[test]
fn unregistered_bundle_type_is_refused_by_name() -> Result<(), Box<dyn Error>> {
    let raw_transaction = version_7_transaction_without_post_quantum_parts()?;
    let bundle_7 = BundleType::new(7).ok_or("bundle type 7 fits CompactSize")?;
    let opaque = OpaqueEffectBundleBytes::from_parts(
        BundleId::new(bundle_7, BundleVariant::DEFAULT),
        Vec::new(),
    )?;
    let rewritten = rewritten_v7_bytes(&raw_transaction, |_, _, _, effects, _| {
        effects.push(V7EffectBundleBytes::Opaque(opaque));
    })?;
    let refusal = decode_transaction(&rewritten)
        .err()
        .ok_or("an unregistered bundle type decoded")?;
    assert!(matches!(
        refusal,
        DecodeError::UnsupportedBundleType { bundle_type: 7, .. }
    ));
    assert_eq!(
        refusal.newer_protocol(),
        Some(NewerProtocol::BundleType { bundle_type: 7 })
    );
    Ok(())
}

#[test]
fn nonzero_bundle_variant_is_refused_by_name() -> Result<(), Box<dyn Error>> {
    let raw_transaction = version_7_transaction_without_post_quantum_parts()?;
    let variant_1 = BundleVariant::new(1).ok_or("bundle variant 1 fits CompactSize")?;
    let rewritten = rewritten_v7_bytes(&raw_transaction, |_, _, deltas, _, _| {
        for delta in deltas.iter_mut() {
            if delta.bundle_type() == BundleType::FEE
                && let Ok(updated) =
                    ValuePoolDeltaBytes::from_parts(BundleType::FEE, variant_1, delta.value())
            {
                *delta = updated;
            }
        }
    })?;
    let refusal = decode_transaction(&rewritten)
        .err()
        .ok_or("a nonzero bundle variant decoded")?;
    assert!(matches!(
        refusal,
        DecodeError::UnsupportedBundleVariant {
            bundle_type: 5,
            variant: 1,
            ..
        }
    ));
    assert_eq!(
        refusal.newer_protocol(),
        Some(NewerProtocol::BundleVariant {
            bundle_type: 5,
            variant: 1,
        })
    );
    Ok(())
}

/// Reads a Bitcoin `CompactSize` integer at `*offset` in `bytes` and advances
/// `*offset` past it.
fn read_compact_size(bytes: &[u8], offset: &mut usize) -> Result<usize, Box<dyn Error>> {
    let first = *bytes.get(*offset).ok_or("truncated compact size")?;
    *offset += 1;
    let decoded = match first {
        0..=0xFC => usize::from(first),
        0xFD => {
            let slice: [u8; 2] = bytes
                .get(*offset..*offset + 2)
                .ok_or("truncated u16 compact size")?
                .try_into()?;
            *offset += 2;
            usize::from(u16::from_le_bytes(slice))
        }
        0xFE => {
            let slice: [u8; 4] = bytes
                .get(*offset..*offset + 4)
                .ok_or("truncated u32 compact size")?
                .try_into()?;
            *offset += 4;
            usize::try_from(u32::from_le_bytes(slice))?
        }
        0xFF => {
            let slice: [u8; 8] = bytes
                .get(*offset..*offset + 8)
                .ok_or("truncated u64 compact size")?
                .try_into()?;
            *offset += 8;
            usize::try_from(u64::from_le_bytes(slice))?
        }
    };
    Ok(decoded)
}

/// Rewrites a version 7 transparent effecting payload in wire framing.
///
/// Allows tests to inject both undefined format/scheme bytes and wire-level
/// corruption into that bundle payload.
fn edit_raw_v7_transparent_effects(
    raw_transaction: &[u8],
    edit: impl FnOnce(&mut Vec<u8>),
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut offset = 16;
    let delta_count = read_compact_size(raw_transaction, &mut offset)?;
    for _ in 0..delta_count {
        let _bundle_type = read_compact_size(raw_transaction, &mut offset)?;
        let _bundle_variant = read_compact_size(raw_transaction, &mut offset)?;
        offset = offset.checked_add(8).ok_or("delta offset overflow")?;
    }
    let effect_count = read_compact_size(raw_transaction, &mut offset)?;
    for _ in 0..effect_count {
        let bundle_type = read_compact_size(raw_transaction, &mut offset)?;
        let bundle_variant = read_compact_size(raw_transaction, &mut offset)?;
        let length_start = offset;
        let payload_len = read_compact_size(raw_transaction, &mut offset)?;
        let payload_end = offset
            .checked_add(payload_len)
            .ok_or("effect payload offset overflow")?;
        if bundle_type == 0 && bundle_variant == 0 {
            let mut payload = raw_transaction
                .get(offset..payload_end)
                .ok_or("truncated transparent payload")?
                .to_vec();
            edit(&mut payload);
            let mut rebuilt = raw_transaction
                .get(..length_start)
                .ok_or("missing prefix")?
                .to_vec();
            rebuilt.extend(compact_size(payload.len())?);
            rebuilt.extend_from_slice(&payload);
            rebuilt.extend_from_slice(raw_transaction.get(payload_end..).ok_or("missing suffix")?);
            return Ok(rebuilt);
        }
        offset = payload_end;
    }
    Err("version 7 transaction has no transparent effect bundle".into())
}

/// Returns the first fixture transaction that creates a post-quantum output,
/// with that output's encoding rewritten to `format` and `scheme`, and
/// `corrupt` then applied to its transparent effecting data.
fn with_post_quantum_pair(
    format: u8,
    scheme: u8,
    corrupt: impl FnOnce(&mut Vec<u8>),
) -> Result<Vec<u8>, Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let funding = chain
        .iter()
        .find(|transaction| !transaction.oracle.post_quantum_outputs.is_empty())
        .ok_or("the fixture creates no post-quantum output")?;
    let commitment = funding.oracle.post_quantum_outputs[0].commitment;
    let mut located = false;
    let rewritten = edit_raw_v7_transparent_effects(&funding.raw_transaction, |payload| {
        let Some(commitment_offset) = payload
            .windows(commitment.len())
            .position(|window| window == commitment)
        else {
            return;
        };
        // Each post-quantum output ends with its format, its scheme, and its
        // commitment.
        if let Some(pair) = commitment_offset
            .checked_sub(2)
            .and_then(|start| payload.get_mut(start..commitment_offset))
        {
            pair.copy_from_slice(&[format, scheme]);
            located = true;
        }
        corrupt(payload);
    })?;
    if !located {
        return Err("the post-quantum output's commitment is not in the payload".into());
    }
    Ok(rewritten)
}

#[test]
fn undefined_post_quantum_pair_is_refused_by_name() -> Result<(), Box<dyn Error>> {
    // ZIP 273 defines only scheme 1 (Bonsai) of format 0.
    assert_eq!(
        decode_transaction(&with_post_quantum_pair(0, 1, |_| {})?)?.version(),
        TransactionVersion::V7
    );
    for (format, scheme) in [(0, 2), (0, 0), (1, 1), (0xFF, 0xFF)] {
        let refusal = decode_transaction(&with_post_quantum_pair(format, scheme, |_| {})?)
            .err()
            .ok_or("an undefined post-quantum pair decoded")?;
        assert!(
            matches!(
                refusal,
                DecodeError::UnsupportedPostQuantumScheme {
                    format: refused_format,
                    scheme: refused_scheme,
                    ..
                } if (refused_format, refused_scheme) == (format, scheme)
            ),
            "({format}, {scheme}): {refusal:?}"
        );
        assert_eq!(
            refusal.newer_protocol(),
            Some(NewerProtocol::PostQuantumScheme { format, scheme })
        );
        assert!(
            refusal.to_string().ends_with(&format!(
                "(post-quantum output format {format}, scheme {scheme})"
            )),
            "{refusal}"
        );
    }
    Ok(())
}

/// An undefined pair in bytes that stay refused once the pair is defined is
/// malformed: the bytes, not a newer scheme, are at fault.
#[test]
fn undefined_post_quantum_pair_in_corrupt_bytes_is_malformed() -> Result<(), Box<dyn Error>> {
    let trailing_byte = with_post_quantum_pair(0, 2, |payload| payload.push(0))?;
    let cut_short = with_post_quantum_pair(0, 2, |payload| {
        payload.pop();
    })?;
    let imbalanced = rewritten_v7_bytes(
        &with_post_quantum_pair(0, 2, |_| {})?,
        |_, _, deltas, _, _| {
            if let Some(first) = deltas.first_mut()
                && let Ok(shifted) = ValuePoolDeltaBytes::from_parts(
                    first.bundle_type(),
                    first.bundle_variant(),
                    first.value() + 1,
                )
            {
                *first = shifted;
            }
        },
    )?;
    for corrupt in [trailing_byte, cut_short, imbalanced] {
        let refusal = decode_transaction(&corrupt)
            .err()
            .ok_or("corrupt bytes decoded")?;
        assert!(
            matches!(refusal, DecodeError::Malformed { .. }),
            "{refusal:?}"
        );
        assert_eq!(refusal.newer_protocol(), None);
    }
    let mut truncated = with_post_quantum_pair(0, 2, |_| {})?;
    truncated.truncate(truncated.len() - 1);
    let refusal = decode_transaction(&truncated)
        .err()
        .ok_or("a truncated transaction decoded")?;
    assert_eq!(refusal.newer_protocol(), None, "{refusal:?}");
    Ok(())
}

#[test]
fn unknown_consensus_branch_is_refused_apart_from_malformed_bytes() -> Result<(), Box<dyn Error>> {
    let raw_transaction = version_7_transaction_without_post_quantum_parts()?;
    let rewritten = rewritten_v7_bytes(&raw_transaction, |branch_id, _, _, _, _| {
        *branch_id = 0xDEAD_BEEF;
    })?;
    assert!(matches!(
        decode_transaction(&rewritten),
        Err(DecodeError::UnknownConsensusBranch {
            branch_id: 0xDEAD_BEEF,
            ..
        })
    ));

    let mut truncated = raw_transaction;
    truncated.truncate(truncated.len() - 1);
    assert!(matches!(
        decode_transaction(&truncated),
        Err(DecodeError::Malformed { .. })
    ));
    Ok(())
}

#[test]
fn unknown_version_group_is_an_unsupported_format() -> Result<(), Box<dyn Error>> {
    // Exercise the former Zakura placeholder and the group ID from
    // zcash/librustzcash#2271. The decoder refuses either at the header.
    for (version_group_id, hex) in [(0xFFFF_FFF7_u32, "fffffff7"), (0x6E75_5F38, "6e755f38")] {
        let mut raw_transaction = version_7_transaction_without_post_quantum_parts()?;
        let version_group = raw_transaction
            .get_mut(4..8)
            .ok_or("transaction is shorter than its header")?;
        version_group.copy_from_slice(&version_group_id.to_le_bytes());
        let refusal = decode_transaction(&raw_transaction)
            .err()
            .ok_or("an unknown version group decoded")?;
        assert!(
            matches!(
                refusal,
                DecodeError::UnsupportedTransactionFormat {
                    header: 0x8000_0007,
                    version_group_id: refused,
                    ..
                } if refused == version_group_id
            ),
            "{refusal:?}"
        );
        assert!(
            refusal
                .to_string()
                .ends_with(&format!("(transaction version 7, version group ID {hex})")),
            "{refusal}"
        );
        assert_eq!(
            refusal.newer_protocol(),
            Some(NewerProtocol::TransactionVersion {
                version: 7,
                version_group_id,
            })
        );
    }
    Ok(())
}

/// Whether the ZIP 248 byte layer reads all of `raw_transaction` and its
/// transaction-local version 7 validation accepts it.
fn upstream_validates_version_7(raw_transaction: &[u8]) -> bool {
    let mut cursor = Cursor::new(raw_transaction);
    TransactionBytes::read(&mut cursor).is_ok_and(|transaction_bytes| {
        u64::try_from(raw_transaction.len()).is_ok_and(|length| cursor.position() == length)
            && transaction_bytes.validate_v7().is_ok()
    })
}

/// The decoder accepts a version 7 transaction only when the upstream ZIP 248
/// validation accepts it.
///
/// The test covers every fixture transaction, every shielded bundle shape,
/// and single-byte edits and truncations of them. The decoder may refuse more, because `zebra-chain`
/// adds consensus checks the byte layer does not make.
#[test]
fn version_7_decoding_agrees_with_upstream_validation() -> Result<(), Box<dyn Error>> {
    let mut version_7_transactions = vec![hex::decode(NSM_VECTOR_HEX)?];
    for transaction in decoded_fixture_chain()? {
        if transaction.decoded.version() == TransactionVersion::V7 {
            version_7_transactions.push(transaction.raw_transaction);
        }
    }
    version_7_transactions.extend(bundle_shapes::shielded_transactions()?);
    for raw_transaction in &version_7_transactions {
        assert!(upstream_validates_version_7(raw_transaction));
        decode_transaction(raw_transaction)?;
    }

    let config = Config {
        cases: 1024,
        failure_persistence: None,
        ..Config::default()
    };
    let rng = TestRng::deterministic_rng(config.rng_algorithm);
    let mut runner = TestRunner::new_with_rng(config, rng);
    runner
        .run(
            &(0..version_7_transactions.len(), any::<usize>(), any::<u8>()),
            |(transaction_index, position, flip)| {
                let mut edited = version_7_transactions[transaction_index].clone();
                let position = position % edited.len();
                // A zero flip truncates the transaction at `position` instead.
                if flip == 0 {
                    edited.truncate(position);
                } else {
                    edited[position] ^= flip;
                }
                let decoded_version_7 = decode_transaction(&edited)
                    .is_ok_and(|decoded| decoded.version() == TransactionVersion::V7);
                if decoded_version_7 && !upstream_validates_version_7(&edited) {
                    return Err(TestCaseError::fail(format!(
                        "decoded an edit upstream validation refuses: transaction \
                         {transaction_index}, byte {position}, flip {flip:#04x}"
                    )));
                }
                Ok(())
            },
        )
        .map_err(|error| error.to_string())?;
    Ok(())
}

#[test]
fn version_7_version_group_matches_zip_248() {
    assert_eq!(V7_VERSION_GROUP_ID, 0x8787_A320);
}

#[test]
fn transaction_id_round_trips_through_the_fixture_hex() -> Result<(), Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let spend = fixture_transaction(&chain, 112, 1)?;
    let fixture_hex = encode_rpc_transaction_id_hex(spend.decoded.transaction_id());
    assert_eq!(
        decode_rpc_transaction_id_hex(&fixture_hex)?,
        spend.oracle.transaction_id
    );
    Ok(())
}

/// Encodes `count` as a Bitcoin compact size.
fn compact_size(count: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    Ok(match count {
        0..=0xFC => vec![u8::try_from(count)?],
        0xFD..=0xFFFF => [vec![0xFD], u16::try_from(count)?.to_le_bytes().to_vec()].concat(),
        _ => [vec![0xFE], u32::try_from(count)?.to_le_bytes().to_vec()].concat(),
    })
}

/// A version 7 coinbase transaction at `height` with no block subsidy, whose
/// one transparent output has no value and an `output_script_len`-byte
/// script, and which expires at `expiry_height`.
fn zero_subsidy_coinbase(
    height: u32,
    expiry_height: u32,
    output_script_len: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut transaction = Vec::new();
    // Header: version 7 overwintered, ZIP 248 version group ID, NU8 branch,
    // expiry height.
    transaction.extend(V7_HEADER.to_le_bytes());
    transaction.extend(V7_VERSION_GROUP_ID.to_le_bytes());
    transaction.extend(0x42E1_3092_u32.to_le_bytes());
    transaction.extend(expiry_height.to_le_bytes());

    // Empty value pool deltas map.
    transaction.push(0);

    // Two effect bundles: transparent (0, 0) and coinbase (1, 0).
    transaction.push(2);

    // No legacy inputs, one output, then no post-quantum inputs or outputs.
    let mut transparent_effects = vec![0, 1];
    transparent_effects.extend(0_u64.to_le_bytes());
    transparent_effects.extend(compact_size(output_script_len)?);
    transparent_effects.extend(std::iter::repeat_n(0x51, output_script_len));
    transparent_effects.extend([0, 0]);
    transaction.extend([0, 0]);
    transaction.extend(compact_size(transparent_effects.len())?);
    transaction.extend_from_slice(&transparent_effects);

    // Height and subsidy, then no lockbox deposits, coinbase data, or poll.
    let mut coinbase_effects = height.to_le_bytes().to_vec();
    coinbase_effects.extend(0_u64.to_le_bytes());
    coinbase_effects.extend([0, 0, 0]);
    transaction.extend([1, 0]);
    transaction.extend(compact_size(coinbase_effects.len())?);
    transaction.extend_from_slice(&coinbase_effects);

    // Empty authorizing bundles map.
    transaction.push(0);
    Ok(transaction)
}

/// A version 7 coinbase transaction at `height` with no block subsidy, one
/// zero-value legacy output, and one zero-value post-quantum output with the
/// given `(format, scheme)` and `commitment`.
fn zero_subsidy_coinbase_with_post_quantum_output(
    height: u32,
    format: u8,
    scheme: u8,
    commitment: [u8; 32],
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut transaction = Vec::new();
    transaction.extend(V7_HEADER.to_le_bytes());
    transaction.extend(V7_VERSION_GROUP_ID.to_le_bytes());
    transaction.extend(0x42E1_3092_u32.to_le_bytes());
    transaction.extend(height.to_le_bytes());

    // Empty value pool deltas map.
    transaction.push(0);

    // Two effect bundles: transparent (0, 0) and coinbase (1, 0).
    transaction.push(2);

    // No legacy inputs, one empty-script legacy output, no PQ inputs, one PQ output.
    let mut transparent_effects = vec![0, 1];
    transparent_effects.extend(0_u64.to_le_bytes());
    transparent_effects.push(0);
    transparent_effects.extend([0, 1]);
    transparent_effects.extend(0_u64.to_le_bytes());
    transparent_effects.extend([format, scheme]);
    transparent_effects.extend_from_slice(&commitment);
    transaction.extend([0, 0]);
    transaction.extend(compact_size(transparent_effects.len())?);
    transaction.extend_from_slice(&transparent_effects);

    // Height and subsidy, then no lockbox deposits, coinbase data, or poll.
    let mut coinbase_effects = height.to_le_bytes().to_vec();
    coinbase_effects.extend(0_u64.to_le_bytes());
    coinbase_effects.extend([0, 0, 0]);
    transaction.extend([1, 0]);
    transaction.extend(compact_size(coinbase_effects.len())?);
    transaction.extend_from_slice(&coinbase_effects);

    // Empty authorizing bundles map.
    transaction.push(0);
    Ok(transaction)
}

/// Version 7 coinbase transactions may carry post-quantum outputs.
///
/// An undefined post-quantum scheme in a version 7 coinbase is classified as
/// an unsupported scheme rather than malformed bytes.
#[test]
fn version_7_coinbase_with_post_quantum_output_decodes_and_classifies_undefined_scheme()
-> Result<(), Box<dyn Error>> {
    let commitment = [0xAB_u8; 32];
    let coinbase = zero_subsidy_coinbase_with_post_quantum_output(116, 0, 1, commitment)?;
    let decoded = decode_transaction(&coinbase)?;
    assert!(decoded.is_coinbase());
    assert_eq!(decoded.version(), TransactionVersion::V7);
    assert_eq!(decoded.coinbase_height(), Some(BlockHeight::new(116)));

    let pq_facts = decoded.post_quantum_transparent_facts();
    assert_eq!(pq_facts.outputs.len(), 1);
    assert_eq!(pq_facts.outputs[0].format, 0);
    assert_eq!(pq_facts.outputs[0].scheme, 1);
    assert_eq!(pq_facts.outputs[0].commitment, commitment);

    let fact_set = decoded.public_fact_set(None, &regtest_activations())?;
    assert_eq!(fact_set.transparent_outputs.len(), 2);
    assert_eq!(fact_set.transparent_outputs[1].output_index, 1);
    assert_eq!(
        fact_set.transparent_outputs[1].lock,
        TransparentLock::PostQuantum {
            format: 0,
            scheme: 1,
            commitment,
        }
    );

    let undefined = zero_subsidy_coinbase_with_post_quantum_output(116, 0, 2, commitment)?;
    let refusal = decode_transaction(&undefined)
        .err()
        .ok_or("version 7 coinbase with undefined PQ scheme decoded")?;
    assert!(
        matches!(
            refusal,
            DecodeError::UnsupportedPostQuantumScheme {
                format: 0,
                scheme: 2,
                ..
            }
        ),
        "expected UnsupportedPostQuantumScheme, got {refusal:?}"
    );
    Ok(())
}

/// The NU8 fixture block at `height` with its transactions replaced by
/// `transaction` and its header committing to it.
fn block_of_one_transaction(height: u32, transaction: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut block = block_of_one_uncommitted_transaction(height, transaction)?;
    let merkle_root = transaction_merkle_root([decode_transaction(transaction)?.transaction_id()])
        .ok_or("one transaction has a merkle root")?;
    block
        .get_mut(36..68)
        .ok_or("block header has no merkle root")?
        .copy_from_slice(&merkle_root);
    Ok(block)
}

/// The NU8 fixture block at `height` with its transactions replaced by
/// `transaction`, under a header that still commits to the fixture's.
fn block_of_one_uncommitted_transaction(
    height: u32,
    transaction: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
    let fixture = Nu8RegtestChain::load()?;
    let raw_block = fixture
        .raw_block_bytes(BlockHeight::new(height))
        .ok_or("fixture has no such block")?;
    let decoded = decode_block(raw_block)?;
    let first_transaction = decoded
        .transactions()
        .first()
        .ok_or("fixture block has no transactions")?
        .byte_range()
        .start;
    // The fixture blocks hold fewer than 253 transactions, so a one-byte
    // count precedes the first transaction.
    let mut block = raw_block
        .get(..first_transaction - 1)
        .ok_or("fixture block has no header")?
        .to_vec();
    block.push(1);
    block.extend_from_slice(transaction);
    Ok(block)
}

/// A version 7 coinbase transaction can be one byte smaller than the
/// smallest transaction `zebra-chain` decodes, and a block that holds only
/// such a coinbase decodes.
#[test]
fn smallest_version_7_coinbase_decodes_alone_in_a_block() -> Result<(), Box<dyn Error>> {
    let coinbase = zero_subsidy_coinbase(116, 116, 0)?;
    assert_eq!(
        u64::try_from(coinbase.len())?,
        zebra_chain::transaction::MIN_TX_SIZE
    );
    assert_eq!(
        zebra_chain::transaction::MIN_TX_SIZE + 1,
        zebra_chain::transaction::MIN_TRANSPARENT_TX_SIZE
    );
    let decoded = decode_transaction(&coinbase)?;
    assert!(decoded.is_coinbase());
    assert_eq!(decoded.version(), TransactionVersion::V7);
    assert_eq!(decoded.coinbase_height(), Some(BlockHeight::new(116)));

    let block = decode_block(&block_of_one_transaction(116, &coinbase)?)?;
    assert_eq!(block.transactions().len(), 1);
    assert_eq!(block.coinbase_height(), Some(BlockHeight::new(116)));

    // A 10-byte version 1 transaction with no inputs or outputs parses, but
    // the two transactions take fewer bytes than their smallest valid sizes.
    let mut short_block = block_of_one_transaction(116, &coinbase)?;
    let count_offset = short_block.len() - coinbase.len() - 1;
    short_block[count_offset] = 2;
    short_block.extend([1, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert!(matches!(
        decode_block(&short_block),
        Err(DecodeError::Malformed { reason })
            if reason.contains("smaller than the smallest valid transaction")
    ));
    Ok(())
}

/// A standalone transaction is read no further than a block can hold, as
/// `zebra-chain` reads one.
#[test]
fn standalone_version_7_decode_stops_at_the_block_byte_limit() -> Result<(), Box<dyn Error>> {
    let max_block_bytes = usize::try_from(zebra_chain::block::MAX_BLOCK_BYTES)?;
    let probe = zero_subsidy_coinbase(116, 116, max_block_bytes - 100_000)?;
    let script_len = max_block_bytes - 100_000 + (max_block_bytes - probe.len());
    let at_limit = zero_subsidy_coinbase(116, 116, script_len)?;
    assert_eq!(at_limit.len(), max_block_bytes);
    assert!(decode_transaction(&at_limit)?.is_coinbase());

    let over_limit = zero_subsidy_coinbase(116, 116, script_len + 1)?;
    assert_eq!(over_limit.len(), max_block_bytes + 1);
    assert!(matches!(
        decode_transaction(&over_limit),
        Err(DecodeError::Malformed { .. })
    ));
    Ok(())
}

/// Appends an empty effect bundle of unregistered bundle type 7 to a version 7
/// coinbase transaction without passing through the byte-layer payload cap.
fn append_bundle_7_to_coinbase(mut coinbase: Vec<u8>) -> Result<Vec<u8>, Box<dyn Error>> {
    // Layout of `zero_subsidy_coinbase`:
    //   0..16: header
    //   16:    delta count (0)
    //   17:    effect count (2)
    //   ...:   transparent + coinbase effect entries
    //   last:  auth count (0)
    let effect_count = coinbase.get_mut(17).ok_or("coinbase has no effect count")?;
    assert_eq!(*effect_count, 2);
    *effect_count = 3;
    let auth_count = coinbase.pop().ok_or("coinbase has no auth count")?;
    assert_eq!(auth_count, 0);
    // Bundle type 7, variant 0, empty payload, then auth count 0.
    coinbase.extend([7, 0, 0, 0]);
    Ok(coinbase)
}

/// A block transaction that runs past the block byte limit is malformed, even
/// when bytes past the limit name a bundle this build does not decode.
#[test]
fn a_block_transaction_past_the_byte_limit_is_malformed_whatever_it_names()
-> Result<(), Box<dyn Error>> {
    let max_block_bytes = usize::try_from(zebra_chain::block::MAX_BLOCK_BYTES)?;
    let block_naming_bundle_7 = |output_script_len| {
        let coinbase = zero_subsidy_coinbase(116, 116, output_script_len)?;
        let transaction = append_bundle_7_to_coinbase(coinbase)?;
        block_of_one_uncommitted_transaction(116, &transaction)
    };
    assert!(matches!(
        decode_block(&block_naming_bundle_7(1_000)?),
        Err(DecodeError::UnsupportedBundleType { bundle_type: 7, .. })
    ));

    let probe = block_naming_bundle_7(max_block_bytes - 100_000)?;
    let script_len = max_block_bytes - 100_000 + (max_block_bytes - probe.len());
    let at_limit = block_naming_bundle_7(script_len)?;
    assert_eq!(at_limit.len(), max_block_bytes);
    assert!(matches!(
        decode_block(&at_limit),
        Err(DecodeError::UnsupportedBundleType { bundle_type: 7, .. })
    ));
    let past_limit = block_naming_bundle_7(script_len + 1)?;
    assert_eq!(past_limit.len(), max_block_bytes + 1);
    assert!(matches!(
        decode_block(&past_limit),
        Err(DecodeError::Malformed { .. })
    ));
    Ok(())
}

/// A standalone version 7 transaction that runs past the block byte limit
/// is malformed, even when it names a bundle this build does not decode.
#[test]
fn a_standalone_transaction_past_the_byte_limit_is_malformed_whatever_it_names()
-> Result<(), Box<dyn Error>> {
    let max_block_bytes = usize::try_from(zebra_chain::block::MAX_BLOCK_BYTES)?;
    let naming_bundle_7 = |output_script_len| {
        let coinbase = zero_subsidy_coinbase(116, 116, output_script_len)?;
        append_bundle_7_to_coinbase(coinbase)
    };
    let probe = naming_bundle_7(max_block_bytes - 100_000)?;
    let script_len = max_block_bytes - 100_000 + (max_block_bytes - probe.len());
    let at_limit = naming_bundle_7(script_len)?;
    assert_eq!(at_limit.len(), max_block_bytes);
    for refusal in [
        decode_transaction(&at_limit),
        decode_transaction_prefix(&at_limit),
    ] {
        assert!(
            matches!(
                refusal,
                Err(DecodeError::UnsupportedBundleType { bundle_type: 7, .. })
            ),
            "{refusal:?}"
        );
    }

    let past_limit = naming_bundle_7(script_len + 1)?;
    assert_eq!(past_limit.len(), max_block_bytes + 1);
    for refusal in [
        decode_transaction(&past_limit),
        decode_transaction_prefix(&past_limit),
    ] {
        assert!(
            matches!(refusal, Err(DecodeError::Malformed { .. })),
            "{refusal:?}"
        );
    }
    Ok(())
}

/// A whole transaction or block longer than the block byte limit is
/// malformed, even when a header within the limit names a newer format.
#[test]
fn an_input_past_the_byte_limit_never_names_a_newer_protocol() -> Result<(), Box<dyn Error>> {
    let max_block_bytes = usize::try_from(zebra_chain::block::MAX_BLOCK_BYTES)?;
    let mut newer_format = version_7_transaction_without_post_quantum_parts()?;
    newer_format
        .get_mut(4..8)
        .ok_or("transaction is shorter than its header")?
        .copy_from_slice(&0xFFFF_FFF7_u32.to_le_bytes());
    let padded = |byte_count: usize| {
        let mut bytes = newer_format.clone();
        bytes.resize(byte_count, 0);
        bytes
    };
    let names_newer_protocol =
        |refusal: Result<(), DecodeError>| refusal.err().and_then(|error| error.newer_protocol());
    let newer_version = Some(NewerProtocol::TransactionVersion {
        version: 7,
        version_group_id: 0xFFFF_FFF7,
    });

    assert_eq!(
        names_newer_protocol(decode_transaction(&padded(max_block_bytes)).map(|_| ())),
        newer_version
    );
    let past_limit = decode_transaction(&padded(max_block_bytes + 1));
    assert!(
        matches!(past_limit, Err(DecodeError::Malformed { .. })),
        "{past_limit:?}"
    );

    let block_overhead =
        block_of_one_uncommitted_transaction(116, &newer_format)?.len() - newer_format.len();
    let block_at_limit =
        block_of_one_uncommitted_transaction(116, &padded(max_block_bytes - block_overhead))?;
    assert_eq!(block_at_limit.len(), max_block_bytes);
    assert_eq!(
        names_newer_protocol(decode_block(&block_at_limit).map(|_| ())),
        newer_version
    );
    let block_past_limit =
        block_of_one_uncommitted_transaction(116, &padded(max_block_bytes - block_overhead + 1))?;
    assert_eq!(block_past_limit.len(), max_block_bytes + 1);
    let refusal = decode_block(&block_past_limit).map(|_| ());
    assert!(
        matches!(refusal, Err(DecodeError::Malformed { .. })),
        "{refusal:?}"
    );
    Ok(())
}

/// A version 7 transaction that breaks a ZIP 248 rule it decides alone is
/// refused as malformed, though the library's lenient `Transaction::read`
/// accepts it.
#[test]
fn version_7_transaction_rule_violation_is_malformed() -> Result<(), Box<dyn Error>> {
    let expires_elsewhere = zero_subsidy_coinbase(116, 117, 0)?;
    assert!(LibrustzcashTransaction::read(Cursor::new(&expires_elsewhere), BranchId::Nu8).is_ok());
    let refusal = decode_transaction(&expires_elsewhere)
        .err()
        .ok_or("a coinbase that expires after its block decoded")?;
    assert!(matches!(&refusal, DecodeError::Malformed { reason } if reason.contains("ZIP 248")));
    assert_eq!(refusal.newer_protocol(), None);
    Ok(())
}

/// Replaces the outpoint `spent` in `raw_transaction` with the null outpoint.
fn with_null_outpoint(
    raw_transaction: &[u8],
    spent: TransparentOutPoint,
) -> Result<Vec<u8>, Box<dyn Error>> {
    with_spent_outpoint(raw_transaction, spent, [0; 32], u32::MAX)
}

/// Replaces the outpoint `spent` in `raw_transaction` with the outpoint whose
/// internal-order hash is `hash` and whose index is `output_index`.
fn with_spent_outpoint(
    raw_transaction: &[u8],
    spent: TransparentOutPoint,
    hash: [u8; 32],
    output_index: u32,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = encode_internal_transaction_id(spent.transaction_id).to_vec();
    encoded.extend(spent.output_index.to_le_bytes());
    let at = raw_transaction
        .windows(encoded.len())
        .position(|window| window == encoded.as_slice())
        .ok_or("transaction does not encode its spent outpoint")?;
    let mut edited = raw_transaction.to_vec();
    edited[at..at + 32].copy_from_slice(&hash);
    edited[at + 32..at + 36].copy_from_slice(&output_index.to_le_bytes());
    Ok(edited)
}

/// Adds a second input, which spends the null outpoint with a script that
/// encodes a block height, after the one input of the version 5
/// transaction `raw_transaction`.
fn with_second_null_outpoint_input(
    raw_transaction: &[u8],
    spent: TransparentOutPoint,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = encode_internal_transaction_id(spent.transaction_id).to_vec();
    encoded.extend(spent.output_index.to_le_bytes());
    let at = raw_transaction
        .windows(encoded.len())
        .position(|window| window == encoded.as_slice())
        .ok_or("transaction does not encode its spent outpoint")?;
    let script_len = usize::from(*raw_transaction.get(at + 36).ok_or("input has no script")?);
    let input_end = at + 36 + 1 + script_len + 4;
    let mut edited = raw_transaction.to_vec();
    *edited.get_mut(at - 1).ok_or("input has no count")? = 2;
    let mut null_input = vec![0; 32];
    null_input.extend(u32::MAX.to_le_bytes());
    null_input.extend([2, 0x01, 0x51]);
    null_input.extend(u32::MAX.to_le_bytes());
    edited.splice(input_end..input_end, null_input);
    Ok(edited)
}

/// No input of a transaction that is not a coinbase transaction may spend
/// the null outpoint: not a legacy or post-quantum input of version 7, and
/// not a legacy input of version 5 before or after NU8.
#[test]
fn null_outpoint_spends_are_refused_for_every_input_kind() -> Result<(), Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let legacy_spend = fixture_transaction(&chain, 111, 1)?;
    let post_quantum_spend = fixture_transaction(&chain, 112, 1)?;
    let mut edited_spends = vec![
        with_null_outpoint(
            &legacy_spend.raw_transaction,
            *legacy_spend
                .oracle
                .script_inputs
                .first()
                .ok_or("spend has no input")?,
        )?,
        with_null_outpoint(
            &post_quantum_spend.raw_transaction,
            *post_quantum_spend
                .oracle
                .post_quantum_inputs
                .first()
                .ok_or("spend has no post-quantum input")?,
        )?,
    ];
    for height in [105, 110] {
        let version_5_spend = fixture_transaction(&chain, height, 1)?;
        assert_eq!(version_5_spend.decoded.version(), TransactionVersion::V5);
        let edited = with_second_null_outpoint_input(
            &version_5_spend.raw_transaction,
            *version_5_spend
                .oracle
                .script_inputs
                .first()
                .ok_or("spend has no input")?,
        )?;
        edited_spends.push(edited);
    }
    for edited in edited_spends {
        let refusal = decode_transaction(&edited)
            .err()
            .ok_or("a non-coinbase transaction spending the null outpoint decoded")?;
        assert!(
            matches!(&refusal, DecodeError::Malformed { reason } if reason.contains("null")),
            "{refusal:?}"
        );
    }
    Ok(())
}

/// The null outpoint needs both the zero hash and the maximum index, so an
/// input that has only one of them is an ordinary spend.
#[test]
fn an_input_with_half_the_null_outpoint_is_an_ordinary_spend() -> Result<(), Box<dyn Error>> {
    let activations = regtest_activations();
    let chain = decoded_fixture_chain()?;
    let legacy_spend = fixture_transaction(&chain, 111, 1)?;
    let spent = *legacy_spend
        .oracle
        .script_inputs
        .first()
        .ok_or("spend has no input")?;
    for (hash, output_index) in [
        (
            encode_internal_transaction_id(spent.transaction_id),
            u32::MAX,
        ),
        ([0; 32], spent.output_index),
    ] {
        let edited = with_spent_outpoint(&legacy_spend.raw_transaction, spent, hash, output_index)?;
        let decoded = decode_transaction(&edited)?;
        let facts = decoded.public_fact_set(None, &activations)?;
        let renamed = TransparentOutPoint::new(TransactionId::from_bytes(hash), output_index);
        assert_eq!(
            facts.transparent_inputs.first(),
            Some(&TransparentInputFact::new(0, renamed))
        );
    }
    Ok(())
}

/// Moves the version 5 or 6 transaction `raw_transaction` to the NU8 branch.
fn under_nu8_branch(raw_transaction: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut edited = raw_transaction.to_vec();
    edited
        .get_mut(8..12)
        .ok_or("transaction is shorter than its header")?
        .copy_from_slice(&0x42E1_3092_u32.to_le_bytes());
    Ok(edited)
}

/// A version 5 or 6 coinbase script that encodes no block height is refused
/// under the NU8 branch as under earlier branches, instead of decoding with
/// no coinbase height.
#[test]
fn coinbase_script_without_a_height_is_refused_under_every_branch() -> Result<(), Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let version_6_coinbase = fixture_transaction(&chain, 109, 0)?;
    assert_eq!(version_6_coinbase.decoded.version(), TransactionVersion::V6);
    let nu8_coinbase = decode_transaction(&under_nu8_branch(&version_6_coinbase.raw_transaction)?)?;
    assert_eq!(nu8_coinbase.coinbase_height(), Some(BlockHeight::new(109)));

    let null_outpoint = [[0_u8; 32].as_slice(), &u32::MAX.to_le_bytes()].concat();
    let script_start = version_6_coinbase
        .raw_transaction
        .windows(null_outpoint.len())
        .position(|window| window == null_outpoint.as_slice())
        .ok_or("coinbase does not spend the null outpoint")?
        + null_outpoint.len()
        + 1;
    let mut without_height = version_6_coinbase.raw_transaction.clone();
    without_height[script_start] = 0xFF;
    for (branch, raw_transaction) in [
        ("NU6.3", without_height.clone()),
        ("NU8", under_nu8_branch(&without_height)?),
    ] {
        assert!(
            matches!(
                decode_transaction(&raw_transaction),
                Err(DecodeError::Malformed { .. })
            ),
            "{branch} decoded a coinbase script without a height"
        );
    }
    Ok(())
}

/// A version 5 header with a version group ID no library knows is
/// classified the same before and after NU8.
#[test]
fn unknown_version_group_is_classified_alike_under_every_branch() -> Result<(), Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let version_5_before_nu8 = fixture_transaction(&chain, 105, 1)?;
    let version_5_after_nu8 = fixture_transaction(&chain, 110, 1)?;
    for transaction in [version_5_before_nu8, version_5_after_nu8] {
        let mut raw_transaction = transaction.raw_transaction.clone();
        raw_transaction
            .get_mut(4..8)
            .ok_or("transaction is shorter than its header")?
            .copy_from_slice(&0x1234_5678_u32.to_le_bytes());
        let refusal = decode_transaction(&raw_transaction)
            .err()
            .ok_or("an unknown version group decoded")?;
        assert!(
            matches!(
                refusal,
                DecodeError::UnsupportedTransactionFormat {
                    header: 0x8000_0005,
                    version_group_id: 0x1234_5678,
                    ..
                }
            ),
            "{} under an unknown version group: {refusal:?}",
            encode_rpc_transaction_id_hex(transaction.oracle.transaction_id)
        );
        assert_eq!(refusal.newer_protocol(), None);
    }
    Ok(())
}

/// Inserts one extra byte at the end of the single transparent effect entry in
/// `NSM_VECTOR_HEX` and increments that entry's declared length by one,
/// preserving every outer ZIP 248 map boundary.
fn nsm_vector_with_extra_transparent_effect_byte(
    branch_id: u32,
    append_bundle_type_7_delta: bool,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut bytes = hex::decode(NSM_VECTOR_HEX)?;
    bytes
        .get_mut(8..12)
        .ok_or("NSM vector shorter than v7 header")?
        .copy_from_slice(&branch_id.to_le_bytes());
    // Effect map starts at byte 47: [count=1, type=0, variant=0, len=0x72, ...114 bytes..., auth].
    let effect_len_offset = 50_usize;
    let payload_len = usize::from(*bytes.get(effect_len_offset).ok_or("missing effect len")?);
    let payload_end = effect_len_offset + 1 + payload_len;
    bytes[effect_len_offset] = u8::try_from(payload_len + 1)?;
    bytes.insert(payload_end, 0x00);
    if append_bundle_type_7_delta {
        // Delta map starts at byte 16: count=3 followed by three 10-byte entries (17..47).
        bytes[16] = 4;
        let mut bundle_7_delta = Vec::with_capacity(10);
        bundle_7_delta.extend([7_u8, 0_u8]);
        bundle_7_delta.extend((-1_i64).to_le_bytes());
        bytes.splice(47..47, bundle_7_delta);
    }
    Ok(bytes)
}

/// Preserves newer-protocol refusals on a fully framed v7 outer envelope.
///
/// An unknown consensus branch or unregistered bundle type keeps its refusal
/// even when a recognized bundle payload fails to parse under today's encoding.
/// Truncated envelopes, oversized envelopes, branch ID 0, and invalid payloads
/// on a fully understood protocol remain `Malformed`.
#[test]
fn v7_outer_envelope_preserves_newer_protocol_refusal_before_payload_parse()
-> Result<(), Box<dyn Error>> {
    let nu8_branch = 0x42E1_3092_u32;
    let unknown_branch = 0xDEAD_BEEF_u32;

    // Probe 1: unknown branch 0xdeadbeef with one extra byte inside the
    // transparent effect entry still classifies as `ConsensusBranch`.
    let unknown_branch_changed_transparent =
        nsm_vector_with_extra_transparent_effect_byte(unknown_branch, false)?;
    let refusal = decode_transaction(&unknown_branch_changed_transparent)
        .err()
        .ok_or("unknown branch with changed transparent payload decoded")?;
    assert!(
        matches!(
            refusal,
            DecodeError::UnknownConsensusBranch {
                branch_id: 0xDEAD_BEEF,
                ..
            }
        ),
        "{refusal:?}"
    );
    assert_eq!(
        refusal.newer_protocol(),
        Some(NewerProtocol::ConsensusBranch {
            branch_id: unknown_branch
        })
    );

    // Probe 2: current NU8 branch with unregistered bundle type 7 and one extra
    // byte inside the transparent effect entry still classifies as `BundleType`.
    let bundle_7_changed_transparent =
        nsm_vector_with_extra_transparent_effect_byte(nu8_branch, true)?;
    let refusal = decode_transaction(&bundle_7_changed_transparent)
        .err()
        .ok_or("bundle type 7 with changed transparent payload decoded")?;
    assert!(
        matches!(
            refusal,
            DecodeError::UnsupportedBundleType { bundle_type: 7, .. }
        ),
        "{refusal:?}"
    );
    assert_eq!(
        refusal.newer_protocol(),
        Some(NewerProtocol::BundleType { bundle_type: 7 })
    );

    // Control: recognized branch and recognized bundles with the extra byte
    // remain `Malformed`.
    let known_protocol_bad_payload =
        nsm_vector_with_extra_transparent_effect_byte(nu8_branch, false)?;
    let refusal = decode_transaction(&known_protocol_bad_payload)
        .err()
        .ok_or("known protocol with invalid transparent payload decoded")?;
    assert!(
        matches!(refusal, DecodeError::Malformed { .. }),
        "{refusal:?}"
    );
    assert_eq!(refusal.newer_protocol(), None);

    // Pre-NU8 recognized branches do not admit v7, so even with an unregistered
    // bundle type and a byte-layer failure they remain `Malformed` rather than
    // reporting a newer-protocol bundle refusal.
    for pre_nu8_branch in [0x7719_0AD9_u32, 0x37A5_165B, 0xC8E7_1055] {
        let pre_nu8_bundle_7 = nsm_vector_with_extra_transparent_effect_byte(pre_nu8_branch, true)?;
        let refusal = decode_transaction(&pre_nu8_bundle_7)
            .err()
            .ok_or("pre-NU8 branch v7 with bundle type 7 decoded")?;
        assert!(
            matches!(refusal, DecodeError::Malformed { .. }),
            "branch {pre_nu8_branch:#x}: {refusal:?}"
        );
        assert_eq!(refusal.newer_protocol(), None);
    }

    // Truncated envelope, oversized envelope, and branch ID 0 remain `Malformed`.
    let truncated =
        unknown_branch_changed_transparent[..unknown_branch_changed_transparent.len() - 1].to_vec();
    let max_block_bytes = usize::try_from(zebra_chain::block::MAX_BLOCK_BYTES)?;
    let mut oversized = unknown_branch_changed_transparent;
    oversized.resize(max_block_bytes + 1, 0);
    let zero_branch = nsm_vector_with_extra_transparent_effect_byte(0, false)?;
    for malformed in [truncated, oversized, zero_branch] {
        let refusal = decode_transaction(&malformed)
            .err()
            .ok_or("malformed v7 envelope decoded")?;
        assert!(
            matches!(refusal, DecodeError::Malformed { .. }),
            "{refusal:?}"
        );
        assert_eq!(refusal.newer_protocol(), None);
    }
    Ok(())
}

/// ZIP 244 `hashAuthDataRoot`: Merkle tree over ordered authorizing data
/// digests, padded with zero leaves to a power of two.
fn zip244_auth_data_root(digests: &[[u8; 32]]) -> [u8; 32] {
    let mut layer = digests.to_vec();
    let padded = layer.len().next_power_of_two();
    layer.resize(padded, [0; 32]);
    for depth in (0..padded.ilog2()).rev() {
        for index in 0..(1_usize << depth) {
            layer[index] = zip244_blake2b_256(
                b"ZcashAuthDatHash",
                &[&layer[2 * index], &layer[2 * index + 1]],
            );
        }
    }
    layer.first().copied().unwrap_or([0; 32])
}

/// ZIP 244 `hashBlockCommitments` from NU5 onward, matching
/// `zinder_core::history::writer::block::block_commitments`.
fn zip244_block_commitments(history_root: &[u8; 32], auth_data_root: &[u8; 32]) -> [u8; 32] {
    zip244_blake2b_256(
        b"ZcashBlockCommit",
        &[history_root, auth_data_root, &[0; 32]],
    )
}

fn zip244_blake2b_256(personalization: &[u8; 16], parts: &[&[u8; 32]]) -> [u8; 32] {
    let mut state = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(personalization)
        .to_state();
    for part in parts {
        state.update(*part);
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(state.finalize().as_bytes());
    digest
}

/// ZIP 221 v3 node fields for reconstructing a post-activation NU8 history
/// tree root over a small sequence of leaves (3,685,000..=3,685,002).
#[derive(Clone)]
struct Zip221V3Node {
    commitment: [u8; 32],
    start_time: u32,
    end_time: u32,
    start_target: u32,
    end_target: u32,
    start_sapling: [u8; 32],
    end_sapling: [u8; 32],
    work: [u8; 32],
    start_height: u64,
    end_height: u64,
    sapling_tx: u64,
    start_orchard: [u8; 32],
    end_orchard: [u8; 32],
    orchard_tx: u64,
    start_ironwood: [u8; 32],
    end_ironwood: [u8; 32],
    ironwood_tx: u64,
}

impl Zip221V3Node {
    fn from_leaf(leaf: &zinder_testkit::Nu8MainnetHistoryLeaf) -> Result<Self, Box<dyn Error>> {
        let mut sapling_root = leaf.final_sapling_root_rpc;
        sapling_root.reverse();
        let height = u64::from(leaf.height.value());
        Ok(Self {
            commitment: zinder_core::wire::encode_internal_block_hash(leaf.block_hash),
            start_time: leaf.time,
            end_time: leaf.time,
            start_target: leaf.bits,
            end_target: leaf.bits,
            start_sapling: sapling_root,
            end_sapling: sapling_root,
            work: compact_bits_to_work_le(leaf.bits)?,
            start_height: height,
            end_height: height,
            sapling_tx: leaf.sapling_tx_count,
            start_orchard: leaf.final_orchard_root,
            end_orchard: leaf.final_orchard_root,
            orchard_tx: leaf.orchard_tx_count,
            start_ironwood: leaf.final_ironwood_root,
            end_ironwood: leaf.final_ironwood_root,
            ironwood_tx: leaf.ironwood_tx_count,
        })
    }

    fn encode(&self) -> Result<Vec<u8>, Box<dyn Error>> {
        let mut encoded = Vec::with_capacity(280);
        encoded.extend_from_slice(&self.commitment);
        encoded.extend_from_slice(&self.start_time.to_le_bytes());
        encoded.extend_from_slice(&self.end_time.to_le_bytes());
        encoded.extend_from_slice(&self.start_target.to_le_bytes());
        encoded.extend_from_slice(&self.end_target.to_le_bytes());
        encoded.extend_from_slice(&self.start_sapling);
        encoded.extend_from_slice(&self.end_sapling);
        encoded.extend_from_slice(&self.work);
        encoded.extend_from_slice(&compact_size(usize::try_from(self.start_height)?)?);
        encoded.extend_from_slice(&compact_size(usize::try_from(self.end_height)?)?);
        encoded.extend_from_slice(&compact_size(usize::try_from(self.sapling_tx)?)?);
        encoded.extend_from_slice(&self.start_orchard);
        encoded.extend_from_slice(&self.end_orchard);
        encoded.extend_from_slice(&compact_size(usize::try_from(self.orchard_tx)?)?);
        encoded.extend_from_slice(&self.start_ironwood);
        encoded.extend_from_slice(&self.end_ironwood);
        encoded.extend_from_slice(&compact_size(usize::try_from(self.ironwood_tx)?)?);
        Ok(encoded)
    }

    fn hash(&self, branch_id: u32) -> Result<[u8; 32], Box<dyn Error>> {
        let encoded = self.encode()?;
        Ok(zip221_hash(branch_id, &[&encoded]))
    }

    fn combine(left: &Self, right: &Self, branch_id: u32) -> Result<Self, Box<dyn Error>> {
        let left_bytes = left.encode()?;
        let right_bytes = right.encode()?;
        Ok(Self {
            commitment: zip221_hash(branch_id, &[&left_bytes, &right_bytes]),
            start_time: left.start_time,
            end_time: right.end_time,
            start_target: left.start_target,
            end_target: right.end_target,
            start_sapling: left.start_sapling,
            end_sapling: right.end_sapling,
            work: add_u256_le(left.work, right.work)?,
            start_height: left.start_height,
            end_height: right.end_height,
            sapling_tx: left.sapling_tx + right.sapling_tx,
            start_orchard: left.start_orchard,
            end_orchard: right.end_orchard,
            orchard_tx: left.orchard_tx + right.orchard_tx,
            start_ironwood: left.start_ironwood,
            end_ironwood: right.end_ironwood,
            ironwood_tx: left.ironwood_tx + right.ironwood_tx,
        })
    }
}

fn zip221_hash(branch_id: u32, slices: &[&[u8]]) -> [u8; 32] {
    let mut pers = [0_u8; 16];
    pers[..12].copy_from_slice(b"ZcashHistory");
    pers[12..].copy_from_slice(&branch_id.to_le_bytes());
    let mut state = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(&pers)
        .to_state();
    for slice in slices {
        state.update(slice);
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(state.finalize().as_bytes());
    digest
}

/// Computes `floor(2^256 / (target + 1))` in 32-byte little-endian form using
/// `zebra_chain::work::difficulty::CompactDifficulty` so we match consensus
/// work rules without extra dependencies.
fn compact_bits_to_work_le(bits: u32) -> Result<[u8; 32], Box<dyn Error>> {
    let compact = zebra_chain::work::difficulty::CompactDifficulty::from_bytes_in_display_order(
        &bits.to_be_bytes(),
    )
    .map_err(|err| -> Box<dyn Error> { err })?;
    let work = compact
        .to_work()
        .ok_or("invalid compact difficulty bits")?
        .as_u128();
    let mut bytes = [0_u8; 32];
    bytes[..16].copy_from_slice(&work.to_le_bytes());
    Ok(bytes)
}

fn add_u256_le(left: [u8; 32], right: [u8; 32]) -> Result<[u8; 32], Box<dyn Error>> {
    let mut sum = [0_u8; 32];
    let mut carry = 0_u16;
    for index in 0..32 {
        let total = u16::from(left[index]) + u16::from(right[index]) + carry;
        sum[index] = u8::try_from(total & 0xff)?;
        carry = total >> 8;
    }
    if carry != 0 {
        return Err("u256 work addition overflowed".into());
    }
    Ok(sum)
}

/// Offline verification for an independently captured Mainnet NU8 fixture.
///
/// Checks exact round-trip, header identity, ordered transaction facts,
/// independent compact scan fields, authorizing data root, header commitment,
/// and authenticated-scan separation.
fn assert_mainnet_nu8_fixture(
    fixture: &zinder_testkit::Nu8MainnetBlockFixture,
    schedule: &NetworkUpgradeActivations,
) -> Result<(), Box<dyn Error>> {
    let block = decode_block(&fixture.raw_block_bytes)?;
    assert_eq!(
        block.serialize_to_vec()?,
        fixture.raw_block_bytes,
        "Mainnet block {} must round-trip byte-for-byte",
        fixture.height.value()
    );
    let header = block.header();
    assert_eq!(header.block_hash(), fixture.block_hash);
    assert_eq!(header.previous_block_hash(), fixture.previous_block_hash);
    assert_eq!(header.version(), fixture.version);
    assert_eq!(header.time(), fixture.time);
    assert_eq!(header.bits(), fixture.bits);
    assert_eq!(header.merkle_root(), fixture.merkle_root);
    assert_eq!(header.block_commitments(), fixture.block_commitments);
    assert_eq!(block.coinbase_height(), Some(fixture.height));
    assert_eq!(block.transactions().len(), fixture.transactions.len());

    let mut auth_digests = Vec::with_capacity(fixture.transactions.len());
    for (decoded, oracle) in block.transactions().iter().zip(&fixture.transactions) {
        assert_mainnet_nu8_transaction(
            &fixture.raw_block_bytes,
            fixture.height,
            schedule,
            decoded,
            oracle,
        )?;
        auth_digests.push(
            decoded
                .auth_digest()
                .ok_or("NU8 Mainnet transaction lacks auth_digest")?
                .as_bytes(),
        );
    }

    let recomputed_auth_root = zip244_auth_data_root(&auth_digests);
    assert_eq!(recomputed_auth_root, fixture.auth_data_root);
    let recomputed_commitment =
        zip244_block_commitments(&fixture.chain_history_root, &recomputed_auth_root);
    assert_eq!(recomputed_commitment, fixture.block_commitments);
    assert_eq!(recomputed_commitment, header.block_commitments());

    // A conflicting history root must disagree with the header commitment.
    let mut conflicting_history_root = fixture.chain_history_root;
    conflicting_history_root[0] ^= 0x01;
    assert_ne!(
        zip244_block_commitments(&conflicting_history_root, &recomputed_auth_root),
        header.block_commitments()
    );

    // Openings start with the header and transaction count, then hold data for
    // every transaction, including version 7.
    let first = block
        .transactions()
        .first()
        .ok_or("block has no transactions")?;
    let prefix = &fixture.raw_block_bytes[..first.byte_range().start];
    let openings = crate::decode::compact_transaction_openings(&fixture.raw_block_bytes)?;
    assert!(openings.len() > prefix.len());
    assert!(openings.starts_with(prefix));
    Ok(())
}

fn assert_mainnet_nu8_transaction(
    raw_block: &[u8],
    height: BlockHeight,
    schedule: &NetworkUpgradeActivations,
    decoded: &DecodedTransaction,
    oracle: &zinder_testkit::Nu8MainnetTransactionOracle,
) -> Result<(), Box<dyn Error>> {
    let raw_tx = raw_block
        .get(decoded.byte_range())
        .ok_or("decoded transaction byte range leaves the block")?;
    assert_eq!(decoded.transaction_id(), oracle.transaction_id);
    assert_eq!(decoded.auth_digest(), Some(oracle.auth_digest));
    assert_eq!(decoded.version().effective_version(), oracle.version);
    assert_eq!(decoded.serialized_size(), oracle.size);
    assert_eq!(raw_tx.len(), oracle.size);
    assert_eq!(decoded.is_coinbase(), oracle.is_coinbase);
    assert_eq!(decoded.coinbase_height(), oracle.coinbase_height);
    assert_eq!(decoded.stated_fee_zat()?, oracle.explicit_fee_zat);

    let standalone = decode_transaction(raw_tx)?;
    assert_eq!(standalone.transaction_id(), oracle.transaction_id);
    assert_eq!(standalone.auth_digest(), Some(oracle.auth_digest));

    let fact_set = decoded.public_fact_set(Some(height), schedule)?;
    assert_eq!(fact_set.lockbox_deposits, oracle.lockbox_deposits);
    assert_eq!(
        fact_set
            .transparent_inputs
            .iter()
            .map(|input| input.spent_outpoint)
            .collect::<Vec<_>>(),
        oracle.script_inputs
    );
    assert_eq!(
        fact_set
            .post_quantum_inputs
            .iter()
            .map(|input| input.spent_outpoint)
            .collect::<Vec<_>>(),
        oracle.post_quantum_inputs
    );
    assert_eq!(
        fact_set.transparent_outputs.len(),
        oracle.script_outputs.len() + oracle.post_quantum_outputs.len()
    );
    for (fact, expected) in fact_set
        .transparent_outputs
        .iter()
        .zip(&oracle.script_outputs)
    {
        assert_eq!(fact.output_index, expected.0);
        assert_eq!(fact.value_zat, expected.1);
        assert_eq!(fact.script_pub_key(), Some(expected.2.as_slice()));
    }
    for expected in &oracle.post_quantum_outputs {
        let fact = fact_set
            .transparent_outputs
            .get(usize::try_from(expected.output_index)?)
            .ok_or("post-quantum output index out of range")?;
        assert_eq!(fact.output_index, expected.output_index);
        assert_eq!(fact.value_zat, expected.value_zat);
        assert_eq!(
            fact.lock,
            TransparentLock::PostQuantum {
                format: expected.format,
                scheme: expected.scheme,
                commitment: expected.commitment,
            }
        );
    }

    assert_mainnet_nu8_compact(decoded, oracle)
}

fn assert_mainnet_nu8_compact(
    decoded: &DecodedTransaction,
    oracle: &zinder_testkit::Nu8MainnetTransactionOracle,
) -> Result<(), Box<dyn Error>> {
    let compact = decoded.compact_transaction_data()?;
    assert_eq!(compact.sapling_spends.len(), 0);
    assert_eq!(compact.sapling_outputs.len(), 0);
    assert_eq!(compact.orchard_actions.len(), 0);
    assert_eq!(compact.ironwood_actions, oracle.ironwood_actions);
    assert_eq!(
        compact.transparent_inputs,
        oracle.compact_transparent_inputs()
    );
    assert_eq!(
        compact.transparent_outputs,
        oracle.compact_transparent_outputs()
    );
    assert_eq!(
        compact.post_quantum_inputs,
        oracle.compact_post_quantum_inputs()
    );
    assert_eq!(
        compact.post_quantum_outputs,
        oracle.compact_post_quantum_outputs()
    );
    Ok(())
}

/// Mainnet NU8 activation block 3,685,000.
///
/// Checks versions `[7, 5, 7, 7, 7, 6]`, eight Ironwood actions across
/// positions `2..=5`, and one post-quantum output at index 0 in each of
/// positions `2..=4`. `chainhistoryroot` is recorded as a trusted input
/// closing the preceding NU7 tree.
#[test]
fn nu8_mainnet_activation() -> Result<(), Box<dyn Error>> {
    let schedule = zinder_testkit::mainnet_upgrade_activations()?;
    let fixture = zinder_testkit::Nu8MainnetBlockFixture::load_activation_3685000()?;
    assert_eq!(fixture.height, BlockHeight::new(3_685_000));
    assert_eq!(
        fixture.history_root_status,
        zinder_testkit::Nu8MainnetHistoryRootStatus::TrustedInput
    );
    let active = schedule
        .active_at(fixture.height)
        .ok_or("Mainnet schedule lacks active upgrade at 3,685,000")?;
    assert_eq!(active.name, "NU8");
    assert_eq!(
        active.branch_id,
        zinder_core::ConsensusBranchId::new(0x42E1_3092)
    );
    assert_eq!(active.activation_height, fixture.height);

    let versions: Vec<u32> = fixture.transactions.iter().map(|tx| tx.version).collect();
    assert_eq!(versions, vec![7, 5, 7, 7, 7, 6]);
    let ironwood_by_pos: Vec<usize> = fixture
        .transactions
        .iter()
        .map(|tx| tx.ironwood_actions.len())
        .collect();
    assert_eq!(ironwood_by_pos, vec![0, 0, 2, 2, 2, 2]);
    assert_eq!(ironwood_by_pos.iter().sum::<usize>(), 8);
    let pq_indices_by_pos: Vec<Vec<u32>> = fixture
        .transactions
        .iter()
        .map(|tx| {
            tx.post_quantum_outputs
                .iter()
                .map(|output| output.output_index)
                .collect()
        })
        .collect();
    assert_eq!(
        pq_indices_by_pos,
        vec![vec![], vec![], vec![0], vec![0], vec![0], vec![]]
    );

    assert_mainnet_nu8_fixture(&fixture, &schedule)
}

/// Mainnet NU8 transparent-spend block 3,685,001.
///
/// Checks versions `[7, 7, 7, 6, 6]`, a version-7 non-coinbase legacy
/// transparent spend at position 1 with mixed legacy script outputs (`n = 0, 1`)
/// and a post-quantum output (`n = 2`) in one index space, eight Ironwood
/// actions across positions `2..=4`, and `chainhistoryroot` independently
/// reconstructed from the single NU8 activation leaf `3,685,000`.
///
/// Mainnet post-quantum transparent spends (`pqvin`) remain uncovered by
/// Mainnet fixtures and are currently covered only by the NU8 Regtest chain
/// fixture.
#[test]
fn nu8_mainnet_v7_transparent_spend() -> Result<(), Box<dyn Error>> {
    let schedule = zinder_testkit::mainnet_upgrade_activations()?;
    let fixture = zinder_testkit::Nu8MainnetBlockFixture::load_transparent_spend_3685001()?;
    assert_eq!(fixture.height, BlockHeight::new(3_685_001));
    assert_eq!(
        fixture.history_root_status,
        zinder_testkit::Nu8MainnetHistoryRootStatus::VerifiedFromNu8Leaves
    );
    let active = schedule
        .active_at(fixture.height)
        .ok_or("Mainnet schedule lacks active upgrade at 3,685,001")?;
    assert_eq!(active.name, "NU8");
    assert_eq!(
        active.branch_id,
        zinder_core::ConsensusBranchId::new(0x42E1_3092)
    );

    let versions: Vec<u32> = fixture.transactions.iter().map(|tx| tx.version).collect();
    assert_eq!(versions, vec![7, 7, 7, 6, 6]);
    let spend = fixture
        .transactions
        .get(1)
        .ok_or("block 3,685,001 lacks position 1 transaction")?;
    assert!(!spend.is_coinbase);
    assert_eq!(spend.version, 7);
    assert_eq!(spend.explicit_fee_zat, Some(5_000));
    assert_eq!(spend.script_inputs.len(), 1);
    assert_eq!(
        spend.script_inputs[0],
        TransparentOutPoint::new(
            decode_rpc_transaction_id_hex(
                "5c9ec1f97bf3942d1890178b709854c4e084c349d9f5def08b525e39ea93215d"
            )?,
            1
        )
    );
    assert_eq!(spend.script_outputs.len(), 2);
    assert_eq!(spend.post_quantum_inputs.len(), 0);
    assert_eq!(spend.post_quantum_outputs.len(), 1);
    assert_eq!(spend.post_quantum_outputs[0].output_index, 2);

    let ironwood_by_pos: Vec<usize> = fixture
        .transactions
        .iter()
        .map(|tx| tx.ironwood_actions.len())
        .collect();
    assert_eq!(ironwood_by_pos, vec![0, 0, 2, 4, 2]);
    let pq_indices_by_pos: Vec<Vec<u32>> = fixture
        .transactions
        .iter()
        .map(|tx| {
            tx.post_quantum_outputs
                .iter()
                .map(|output| output.output_index)
                .collect()
        })
        .collect();
    assert_eq!(
        pq_indices_by_pos,
        vec![vec![], vec![2], vec![0], vec![], vec![]]
    );

    // Independently reconstruct 3,685,001's parent NU8 history tree root from
    // the single NU8 activation leaf 3,685,000.
    assert_eq!(fixture.nu8_history_leaves.len(), 1);
    let branch_id = active.branch_id.value();
    let leaf_0 = Zip221V3Node::from_leaf(&fixture.nu8_history_leaves[0])?;
    let root_0 = leaf_0.hash(branch_id)?;
    assert_eq!(root_0, fixture.chain_history_root);

    assert_mainnet_nu8_fixture(&fixture, &schedule)
}

/// Mainnet NU8 coinbase-only block 3,685,003.
///
/// Checks one version-7 coinbase, zero Ironwood actions, and zero post-quantum
/// outputs. Its `chainhistoryroot` is independently reconstructed from NU8
/// leaves `3,685,000..=3,685,002` and checked against the block header
/// commitment.
#[test]
fn nu8_mainnet_coinbase_only() -> Result<(), Box<dyn Error>> {
    let schedule = zinder_testkit::mainnet_upgrade_activations()?;
    let fixture = zinder_testkit::Nu8MainnetBlockFixture::load_coinbase_only_3685003()?;
    assert_eq!(fixture.height, BlockHeight::new(3_685_003));
    assert_eq!(
        fixture.history_root_status,
        zinder_testkit::Nu8MainnetHistoryRootStatus::VerifiedFromNu8Leaves
    );
    let active = schedule
        .active_at(fixture.height)
        .ok_or("Mainnet schedule lacks active upgrade at 3,685,003")?;
    assert_eq!(active.name, "NU8");
    assert_eq!(
        active.branch_id,
        zinder_core::ConsensusBranchId::new(0x42E1_3092)
    );

    let versions: Vec<u32> = fixture.transactions.iter().map(|tx| tx.version).collect();
    assert_eq!(versions, vec![7]);
    assert_eq!(fixture.transactions[0].ironwood_actions.len(), 0);
    assert_eq!(fixture.transactions[0].post_quantum_outputs.len(), 0);

    // Independently reconstruct 3,685,003's parent NU8 history tree root from
    // leaves 3,685,000, 3,685,001, and 3,685,002 (peaks: [combine(0, 1), leaf(2)]).
    assert_eq!(fixture.nu8_history_leaves.len(), 3);
    let branch_id = active.branch_id.value();
    let leaf_0 = Zip221V3Node::from_leaf(&fixture.nu8_history_leaves[0])?;
    let leaf_1 = Zip221V3Node::from_leaf(&fixture.nu8_history_leaves[1])?;
    let leaf_2 = Zip221V3Node::from_leaf(&fixture.nu8_history_leaves[2])?;
    let subtree_01 = Zip221V3Node::combine(&leaf_0, &leaf_1, branch_id)?;
    let root_012 = Zip221V3Node::combine(&subtree_01, &leaf_2, branch_id)?.hash(branch_id)?;
    assert_eq!(root_012, fixture.chain_history_root);

    assert_mainnet_nu8_fixture(&fixture, &schedule)
}
