//! Every shielded bundle a version 7 transaction can carry, and bundles this
//! build does not register.
//!
//! The NU8 fixture chain mines version 7 transparent, coinbase, Ironwood,
//! fee, and ZIP 233 NSM bundles but no Sapling or Orchard one. Their shapes
//! here carry descriptions and actions that a node mined in an earlier
//! transaction version, moved unchanged into a version 7 envelope, so the
//! earlier transaction's decoded data is the expected answer. The moved
//! proofs and signatures no longer verify, and the decoder does not check
//! them.

use std::error::Error;

use zcash_primitives::transaction::bytes::{
    OpaqueAuthBundleBytes, OrchardSignatureBytes, SaplingOutputBytes, SaplingSignatureBytes,
    SaplingSpendBytes, SighashInfo, TransactionBodyBytes, V7OrchardAuthBytes, V7OrchardBundleBytes,
    V7SaplingAuthBytes, V7SaplingBundleBytes,
};
use zinder_core::CompactTransactionData;
use zinder_testkit::{
    block_fixtures::{ZAKURA_REGTEST_ORCHARD_BLOCK_111, ZCASH_MAINNET_SAPLING_SPEND_BLOCK_419202},
    fixture_block_bytes,
};

use super::*;

const NU8_BRANCH: u32 = 0x42E1_3092;
/// Value each shielded bundle of a built shape pays into the transaction.
const SAPLING_BALANCE_ZAT: i64 = 1_000;
const ORCHARD_BALANCE_ZAT: i64 = 2_000;
const IRONWOOD_BALANCE_ZAT: i64 = 4_000;

/// One pool's version 7 bundle and the compact data it must decode to.
struct ShieldedShape {
    bundle_type: BundleType,
    balance_zat: i64,
    effects: V7EffectBundleBytes,
    auth: V7AuthBundleBytes,
    expected: CompactTransactionData,
}

/// The first transaction of a captured block that `selects` accepts.
fn captured_transaction(
    fixture_json: &str,
    selects: impl Fn(&CompactTransactionData) -> bool,
) -> Result<(TransactionBytes, CompactTransactionData), Box<dyn Error>> {
    let raw_block = fixture_block_bytes(fixture_json)?;
    for transaction in decode_block(&raw_block)?.transactions() {
        let compact = transaction.compact_transaction_data()?;
        if selects(&compact) {
            let raw_transaction = raw_block
                .get(transaction.byte_range())
                .ok_or("transaction byte range leaves the block")?;
            return Ok((TransactionBytes::read(raw_transaction)?, compact));
        }
    }
    Err("the captured block has no such transaction".into())
}

/// The Sapling spend and outputs of Mainnet block 419,202.
fn sapling_shape() -> Result<ShieldedShape, Box<dyn Error>> {
    let (captured, compact) =
        captured_transaction(ZCASH_MAINNET_SAPLING_SPEND_BLOCK_419202, |compact| {
            !compact.sapling_spends.is_empty() && !compact.sapling_outputs.is_empty()
        })?;
    let legacy = captured
        .body()
        .as_legacy()
        .ok_or("not a version 4 transaction")?;
    let bundle = legacy.sapling().ok_or("no Sapling bundle")?;
    let binding_signature = legacy.sapling_binding_sig().ok_or("no binding signature")?;
    let [spend] = bundle.spends() else {
        return Err("the captured transfer has one spend".into());
    };
    let outputs = bundle
        .outputs()
        .iter()
        .map(|output| {
            SaplingOutputBytes::from_parts(
                *output.cv(),
                *output.cmu(),
                *output.ephemeral_key(),
                *output.enc_ciphertext(),
                *output.out_ciphertext(),
            )
        })
        .collect();
    Ok(ShieldedShape {
        bundle_type: BundleType::SAPLING,
        balance_zat: SAPLING_BALANCE_ZAT,
        effects: V7EffectBundleBytes::Sapling(V7SaplingBundleBytes::from_parts(
            vec![SaplingSpendBytes::from_parts(
                *spend.cv(),
                *spend.nullifier(),
                *spend.rk(),
            )],
            outputs,
        )),
        auth: V7AuthBundleBytes::Sapling(V7SaplingAuthBytes::from_parts(
            Some(*spend.anchor()),
            vec![*spend.zkproof()],
            vec![SaplingSignatureBytes::from_parts(
                SighashInfo::V0,
                *spend.spend_auth_sig(),
            )],
            bundle
                .outputs()
                .iter()
                .map(|output| *output.zkproof())
                .collect(),
            Some(SaplingSignatureBytes::from_parts(
                SighashInfo::V0,
                *binding_signature,
            )),
        )),
        expected: CompactTransactionData {
            sapling_spends: compact.sapling_spends,
            sapling_outputs: compact.sapling_outputs,
            ..CompactTransactionData::default()
        },
    })
}

/// The Orchard actions of Regtest block 111.
fn orchard_shape() -> Result<ShieldedShape, Box<dyn Error>> {
    let (captured, compact) = captured_transaction(ZAKURA_REGTEST_ORCHARD_BLOCK_111, |compact| {
        !compact.orchard_actions.is_empty()
    })?;
    let bundle = captured
        .body()
        .as_v5()
        .and_then(|body| body.orchard())
        .ok_or("no version 5 Orchard bundle")?;
    let signature = |bytes: &[u8; 64]| OrchardSignatureBytes::from_parts(SighashInfo::V0, *bytes);
    Ok(ShieldedShape {
        bundle_type: BundleType::ORCHARD,
        balance_zat: ORCHARD_BALANCE_ZAT,
        effects: V7EffectBundleBytes::Orchard(V7OrchardBundleBytes::from_parts(
            bundle.actions().to_vec(),
            bundle.flags(),
        )),
        auth: V7AuthBundleBytes::Orchard(V7OrchardAuthBytes::from_parts(
            Some(*bundle.anchor()),
            bundle.proof().to_vec(),
            bundle.spend_auth_sigs().iter().map(signature).collect(),
            Some(signature(bundle.binding_sig())),
        )),
        expected: CompactTransactionData {
            orchard_actions: compact.orchard_actions,
            ..CompactTransactionData::default()
        },
    })
}

/// The Ironwood actions of NU8 fixture block 128, which the node mined in a
/// version 7 transaction. The wire fields themselves are the expected answer.
fn ironwood_shape() -> Result<ShieldedShape, Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let mined = TransactionBytes::read(
        fixture_transaction(&chain, 128, 1)?
            .raw_transaction
            .as_slice(),
    )?;
    let body = mined.body().as_v7().ok_or("no version 7 body")?;
    let effects = body.ironwood().ok_or("no Ironwood effects")?;
    let auth = body.ironwood_auth().ok_or("no Ironwood authorization")?;
    let ironwood_actions = effects
        .actions()
        .iter()
        .map(|action| {
            Ok(zinder_core::CompactShieldedAction {
                nullifier: *action.nullifier(),
                commitment: *action.cmx(),
                ephemeral_key: *action.ephemeral_key(),
                ciphertext: action
                    .enc_ciphertext()
                    .first_chunk()
                    .copied()
                    .ok_or("short note ciphertext")?,
            })
        })
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    if ironwood_actions.is_empty() {
        return Err("the fixture's Ironwood bundle has no action".into());
    }
    Ok(ShieldedShape {
        bundle_type: BundleType::IRONWOOD,
        balance_zat: IRONWOOD_BALANCE_ZAT,
        effects: V7EffectBundleBytes::Ironwood(effects.clone()),
        auth: V7AuthBundleBytes::Ironwood(auth.clone()),
        expected: CompactTransactionData {
            ironwood_actions,
            ..CompactTransactionData::default()
        },
    })
}

/// A version 7 transaction that holds only `shapes`, in ascending bundle
/// order, and pays all their value as its fee.
fn shielded_transaction(shapes: &[ShieldedShape]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut deltas = Vec::new();
    for shape in shapes {
        deltas.push(ValuePoolDeltaBytes::from_parts(
            shape.bundle_type,
            BundleVariant::DEFAULT,
            shape.balance_zat,
        )?);
    }
    deltas.push(ValuePoolDeltaBytes::from_parts(
        BundleType::FEE,
        BundleVariant::DEFAULT,
        -shapes.iter().map(|shape| shape.balance_zat).sum::<i64>(),
    )?);
    let body = V7TransactionBodyBytes::from_parts(
        deltas,
        shapes.iter().map(|shape| shape.effects.clone()).collect(),
        shapes.iter().map(|shape| shape.auth.clone()).collect(),
    )?;
    let mut encoded = Vec::new();
    TransactionBytes::from_v7_parts(NU8_BRANCH, LibrustzcashBlockHeight::from(0), body)?
        .write(&mut encoded)?;
    Ok(encoded)
}

fn every_shielded_shape() -> Result<[ShieldedShape; 3], Box<dyn Error>> {
    Ok([sapling_shape()?, orchard_shape()?, ironwood_shape()?])
}

/// A transaction per shielded pool, then one that holds all three.
pub(super) fn shielded_transactions() -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
    let shapes = every_shielded_shape()?;
    let mut transactions = shapes
        .iter()
        .map(|shape| shielded_transaction(std::slice::from_ref(shape)))
        .collect::<Result<Vec<_>, _>>()?;
    transactions.push(shielded_transaction(&shapes)?);
    Ok(transactions)
}

/// Checks the pool balances, Orchard anchor, and fee of a transaction that
/// [`shielded_transaction`] built from `shapes`.
fn assert_pool_facts(
    decoded: &DecodedTransaction,
    shapes: &[ShieldedShape],
) -> Result<(), Box<dyn Error>> {
    let balance_of = |bundle_type| {
        shapes
            .iter()
            .find(|shape| shape.bundle_type == bundle_type)
            .map(|shape| shape.balance_zat)
    };
    let [sapling, orchard, ironwood] = [
        BundleType::SAPLING,
        BundleType::ORCHARD,
        BundleType::IRONWOOD,
    ]
    .map(balance_of);
    let orchard_anchor = shapes.iter().find_map(|shape| {
        if let V7AuthBundleBytes::Orchard(auth) = &shape.auth {
            auth.anchor().copied()
        } else {
            None
        }
    });
    let fact_set = decoded.public_fact_set(Some(NU8_ACTIVATION_HEIGHT), &regtest_activations())?;
    assert_eq!(
        fact_set.intrinsic_value_balances,
        zinder_core::TransactionIntrinsicValueBalances::new(
            0,
            sapling.unwrap_or(0),
            orchard.unwrap_or(0),
            ironwood.unwrap_or(0),
        )
    );
    let facts = &fact_set.public_facts;
    assert_eq!(
        (
            facts.orchard_value_balance_zat,
            facts.orchard_anchor,
            facts.ironwood_value_balance_zat,
        ),
        (orchard, orchard_anchor, ironwood)
    );
    let fee_zat = shapes.iter().map(|shape| shape.balance_zat).sum::<i64>();
    assert_eq!(facts.explicit_fee_zat, Some(u64::try_from(fee_zat)?));
    Ok(())
}

/// Checks the compact data, component counts, pool balances, fee, and
/// transaction ID of a version 7 transaction that holds only `shapes`.
fn assert_decodes_to(shapes: &[ShieldedShape]) -> Result<(), Box<dyn Error>> {
    let raw_transaction = shielded_transaction(shapes)?;
    let decoded = decode_transaction(&raw_transaction)?;
    assert_eq!(decoded.version(), TransactionVersion::V7);
    assert!(!decoded.has_transparent_inputs());

    let mut expected = CompactTransactionData::default();
    for shape in shapes {
        let part = shape.expected.clone();
        expected.sapling_spends.extend(part.sapling_spends);
        expected.sapling_outputs.extend(part.sapling_outputs);
        expected.orchard_actions.extend(part.orchard_actions);
        expected.ironwood_actions.extend(part.ironwood_actions);
    }
    assert_eq!(decoded.compact_transaction_data()?, expected);

    let counts = decoded.component_counts();
    assert_eq!(
        [
            counts.sapling_spend_count,
            counts.sapling_output_count,
            counts.orchard_action_count,
            counts.ironwood_action_count,
            counts.transparent_input_count,
            counts.transparent_output_count,
        ],
        [
            u32::try_from(expected.sapling_spends.len())?,
            u32::try_from(expected.sapling_outputs.len())?,
            u32::try_from(expected.orchard_actions.len())?,
            u32::try_from(expected.ironwood_actions.len())?,
            0,
            0,
        ]
    );
    assert_pool_facts(&decoded, shapes)?;
    let wire_transaction_id = TransactionBytes::read(raw_transaction.as_slice())?.v7_txid(&())?;
    assert_eq!(
        decoded.transaction_id(),
        TransactionId::from_bytes(*wire_transaction_id.as_ref())
    );
    Ok(())
}

#[test]
fn each_version_7_shielded_bundle_keeps_its_pool_data() -> Result<(), Box<dyn Error>> {
    let shapes = every_shielded_shape()?;
    for shape in &shapes {
        assert_decodes_to(std::slice::from_ref(shape))?;
    }
    assert_decodes_to(&shapes)
}

/// The mined Ironwood bundles sit beside transparent inputs and outputs,
/// post-quantum ones included.
#[test]
fn mined_ironwood_bundles_decode_beside_transparent_bundles() -> Result<(), Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    for height in [127, 128, 129] {
        let transaction = fixture_transaction(&chain, height, 1)?;
        let wire = TransactionBytes::read(transaction.raw_transaction.as_slice())?;
        let nullifiers = wire
            .body()
            .as_v7()
            .and_then(V7TransactionBodyBytes::ironwood)
            .ok_or("no Ironwood effects")?
            .actions()
            .iter()
            .map(|action| *action.nullifier())
            .collect::<Vec<_>>();
        assert!(
            !nullifiers.is_empty(),
            "block {height} has Ironwood actions"
        );
        let compact = transaction.decoded.compact_transaction_data()?;
        assert_eq!(
            compact
                .ironwood_actions
                .iter()
                .map(|action| action.nullifier)
                .collect::<Vec<_>>(),
            nullifiers
        );
        assert_eq!(
            compact.transparent_outputs.len(),
            transaction.oracle.script_outputs.len()
        );
        assert_eq!(
            compact.post_quantum_outputs.len(),
            transaction.oracle.post_quantum_outputs.len()
        );
    }
    Ok(())
}

/// A shielded bundle's authorizing payload changes the authorizing digest
/// and nothing else the decoder reports.
#[test]
fn shielded_authorizing_data_stays_out_of_the_transaction_id() -> Result<(), Box<dyn Error>> {
    let mut shape = orchard_shape()?;
    let original = decode_transaction(&shielded_transaction(std::slice::from_ref(&shape))?)?;
    let V7AuthBundleBytes::Orchard(auth) = &shape.auth else {
        return Err("not Orchard authorizing data".into());
    };
    shape.auth = V7AuthBundleBytes::Orchard(V7OrchardAuthBytes::from_parts(
        auth.anchor().copied(),
        auth.proof().to_vec(),
        auth.spend_auth_sigs().to_vec(),
        Some(OrchardSignatureBytes::from_parts(
            SighashInfo::V0,
            [0xA5; 64],
        )),
    ));
    let resigned = decode_transaction(&shielded_transaction(std::slice::from_ref(&shape))?)?;
    assert_eq!(resigned.transaction_id(), original.transaction_id());
    assert_ne!(resigned.auth_digest(), original.auth_digest());
    assert_eq!(
        resigned.compact_transaction_data()?,
        original.compact_transaction_data()?
    );
    Ok(())
}

/// A fixture transaction that also carries a bundle of the unregistered
/// `bundle_type`, with `payload` as its effecting and its authorizing data.
fn with_unregistered_bundle(
    bundle_type: BundleType,
    payload: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
    let id = BundleId::new(bundle_type, BundleVariant::DEFAULT);
    let effects = OpaqueEffectBundleBytes::from_parts(id, payload.to_vec())?;
    let auth = OpaqueAuthBundleBytes::from_parts(id, payload.to_vec())?;
    let raw_transaction = version_7_transaction_without_post_quantum_parts()?;
    rewritten_v7_bytes(&raw_transaction, |_, _, _, effect_map, auth_map| {
        effect_map.push(V7EffectBundleBytes::Opaque(effects));
        auth_map.push(V7AuthBundleBytes::Opaque(auth));
    })
}

/// The decoder steps over an unregistered bundle's payloads by their declared
/// length and names the bundle type, whatever they hold.
///
/// A payload that ends early is malformed.
#[test]
fn unregistered_bundle_payloads_are_skipped_by_length() -> Result<(), Box<dyn Error>> {
    for (bundle_type, payload_len) in [
        (7_u32, 0_usize),
        (7, 1),
        (7, 0xFC),
        (7, 0xFD),
        (0x1234, 0xFFFF),
        (0x1234, 0x1_0000),
    ] {
        let named = BundleType::new(u64::from(bundle_type)).ok_or("bundle type out of range")?;
        let transaction = with_unregistered_bundle(named, &vec![0xFF; payload_len])?;
        let refusal = decode_transaction(&transaction)
            .err()
            .ok_or("an unregistered bundle decoded")?;
        assert_eq!(
            refusal.newer_protocol(),
            Some(NewerProtocol::BundleType { bundle_type }),
            "{payload_len}-byte payloads: {refusal:?}"
        );

        let truncated = transaction
            .get(..transaction.len() - 1)
            .ok_or("the transaction is empty")?;
        let refusal = decode_transaction(truncated)
            .err()
            .ok_or("a truncated transaction decoded")?;
        assert_eq!(refusal.newer_protocol(), None, "{refusal:?}");
    }
    Ok(())
}

/// An unregistered bundle's own ZIP defines its effects digest, so its bytes
/// alone give no transaction ID.
///
/// Without one no block Merkle root can be checked, which is why ingest holds
/// below such a block and does not admit it with the bundle left out.
#[test]
fn an_unregistered_bundle_leaves_the_transaction_id_unknown() -> Result<(), Box<dyn Error>> {
    let bundle_7 = BundleType::new(7).ok_or("bundle type out of range")?;
    let transaction = with_unregistered_bundle(bundle_7, &[0x01, 0x02])?;
    let wire = TransactionBytes::read(transaction.as_slice())?;
    let TransactionBodyBytes::V7(body) = wire.body() else {
        return Err("not a version 7 body".into());
    };
    assert_eq!(body.opaque_effect_bundles().count(), 1);
    assert_eq!(body.opaque_auth_bundles().count(), 1);
    assert!(
        matches!(
            wire.v7_txid(&()),
            Err(zcash_primitives::transaction::zip248::V7DigestError::MissingEffectsDigest {
                key,
            }) if key.bundle_type() == bundle_7
        ),
        "an unregistered bundle has no digest of its own"
    );
    Ok(())
}
