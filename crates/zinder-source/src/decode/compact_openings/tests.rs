//! Openings of version 7 transactions.
//!
//! The wallet's verifier keeps the transaction built here, with its opening, as
//! a fixture in `zinder-core`. Both crates pin the opening's digest.

use super::*;
use zcash_primitives::transaction::{
    bytes::{
        OpaqueEffectBundleBytes, SaplingSignatureBytes, SighashInfo, V7AuthBundleBytes,
        V7OrchardBundleBytes, V7SaplingAuthBytes, V7SaplingBundleBytes, ValuePoolDeltaBytes,
    },
    zip248::{BundleId, BundleType, BundleVariant},
};
use zinder_core::BlockHeight;

const TRANSACTION_ID: &str = "e38f3c003e66ba0616e568868d6a34bce4f9691781b0b8b2d112265e9afe843d";
const OPENING_DIGEST: &str = "a970a4331ca7a7bc33eca9028c9b6206092582aeef083d046093bc821cc04b09";

/// Counting bytes from `seed`, so that no two fields are equal.
fn fill<const N: usize>(seed: u8) -> [u8; N] {
    let mut bytes = [0; N];
    for (byte, offset) in bytes.iter_mut().zip((0..251).cycle()) {
        *byte = seed.wrapping_add(offset);
    }
    bytes
}

fn action(seed: u8) -> OrchardActionBytes {
    OrchardActionBytes::from_parts(
        fill(seed),
        fill(seed + 1),
        fill(seed + 2),
        fill(seed + 3),
        fill(seed + 4),
        fill(seed + 5),
        fill(seed + 6),
    )
}

/// A transaction with transparent, Sapling, Orchard, and Ironwood bundles.
///
/// The transparent bundle and the shape of the action authorization come from
/// a transaction of the NU8 Regtest chain.
fn all_pools() -> eyre::Result<TransactionBytes> {
    let raw =
        zinder_testkit::Nu8RegtestChain::load()?.transaction_bytes(BlockHeight::new(127), 1)?;
    let base = TransactionBytes::read(&raw[..])?;
    let missing = || eyre::eyre!("the Regtest transaction has another shape");
    let body = base.body().as_v7().ok_or_else(missing)?;
    let mut effects = body.effect_bundles().to_vec();
    effects.retain(|bundle| matches!(bundle, V7EffectBundleBytes::Transparent(_)));
    let mut auth = body.auth_bundles().to_vec();
    let Some(V7AuthBundleBytes::Ironwood(actions_auth)) = auth.pop() else {
        return Err(missing());
    };
    let signature = |seed| SaplingSignatureBytes::from_parts(SighashInfo::V0, fill(seed));
    effects.extend([
        V7EffectBundleBytes::Sapling(V7SaplingBundleBytes::from_parts(
            vec![
                SaplingSpendBytes::from_parts(fill(1), fill(2), fill(3)),
                SaplingSpendBytes::from_parts(fill(4), fill(5), fill(6)),
            ],
            vec![SaplingOutputBytes::from_parts(
                fill(7),
                fill(8),
                fill(9),
                fill(10),
                fill(11),
            )],
        )),
        V7EffectBundleBytes::Orchard(V7OrchardBundleBytes::from_parts(
            vec![action(20), action(30)],
            3,
        )),
        V7EffectBundleBytes::Ironwood(V7OrchardBundleBytes::from_parts(
            vec![action(80), action(90)],
            2,
        )),
    ]);
    auth.extend([
        V7AuthBundleBytes::Sapling(V7SaplingAuthBytes::from_parts(
            Some(fill(40)),
            vec![fill(41), fill(42)],
            vec![signature(43), signature(44)],
            vec![fill(45)],
            Some(signature(46)),
        )),
        V7AuthBundleBytes::Orchard(actions_auth.clone()),
        V7AuthBundleBytes::Ironwood(actions_auth),
    ]);
    let deltas = [
        (BundleType::TRANSPARENT, 5),
        (BundleType::SAPLING, -7),
        (BundleType::ORCHARD, 9),
        (BundleType::IRONWOOD, -11),
    ]
    .into_iter()
    .map(|(pool, value)| ValuePoolDeltaBytes::from_parts(pool, BundleVariant::DEFAULT, value))
    .collect::<Result<_, _>>()?;
    Ok(TransactionBytes::from_v7_parts(
        base.raw_consensus_branch_id().ok_or_else(missing)?,
        base.expiry_height(),
        V7TransactionBodyBytes::from_parts(deltas, effects, auth)?,
    )?)
}

fn open(tx: &TransactionBytes) -> Result<Vec<u8>, HistoryError> {
    let mut raw = Vec::new();
    tx.write(&mut raw).map_err(|_| InvalidTransactions)?;
    let mut out = Vec::new();
    put_transaction(&mut out, &raw, tx.body())?;
    Ok(out)
}

#[test]
fn a_v7_opening_holds_only_what_the_wallet_cannot_derive() -> eyre::Result<()> {
    let tx = all_pools()?;
    assert_eq!(tx.v7_txid(&())?.to_string(), TRANSACTION_ID);
    let opening = open(&tx)?;
    // Header, deltas, bundle byte, transparent digest, Sapling spend and output
    // digests, then the memo and noncompact digests and flags of each action pool.
    assert_eq!(opening.len(), 16 + 32 + 1 + 32 + 96 + 65 + 65);
    let digest = digest(b"ZinderV7Opening_", &[&opening]);
    assert_eq!(hex::encode(digest), OPENING_DIGEST);
    Ok(())
}

#[test]
fn an_uninterpreted_v7_bundle_is_refused() -> eyre::Result<()> {
    let tx = all_pools()?;
    let missing = || eyre::eyre!("expected version 7");
    let body = tx.body().as_v7().ok_or_else(missing)?;
    let unknown = BundleType::new(99).ok_or_else(missing)?;
    let mut effects = body.effect_bundles().to_vec();
    effects.push(V7EffectBundleBytes::Opaque(
        OpaqueEffectBundleBytes::from_parts(
            BundleId::new(unknown, BundleVariant::DEFAULT),
            vec![1, 2, 3],
        )?,
    ));
    let body = V7TransactionBodyBytes::from_parts(
        body.value_pool_deltas().to_vec(),
        effects,
        body.auth_bundles().to_vec(),
    )?;
    let branch = tx.raw_consensus_branch_id().ok_or_else(missing)?;
    let tx = TransactionBytes::from_v7_parts(branch, tx.expiry_height(), body)?;
    assert_eq!(open(&tx), Err(HistoryError::UnsupportedUpgrade));
    Ok(())
}

#[test]
fn an_unknown_variant_of_a_known_v7_bundle_is_refused() -> eyre::Result<()> {
    let tx = all_pools()?;
    let missing = || eyre::eyre!("expected version 7");
    let variant = BundleVariant::new(1).ok_or_else(missing)?;
    let body = V7TransactionBodyBytes::from_parts(
        Vec::new(),
        vec![V7EffectBundleBytes::Opaque(
            OpaqueEffectBundleBytes::from_parts(
                BundleId::new(BundleType::IRONWOOD, variant),
                vec![1, 2, 3],
            )?,
        )],
        Vec::new(),
    )?;
    let branch = tx.raw_consensus_branch_id().ok_or_else(missing)?;
    let tx = TransactionBytes::from_v7_parts(branch, tx.expiry_height(), body)?;
    assert_eq!(open(&tx), Err(HistoryError::UnsupportedUpgrade));
    Ok(())
}
