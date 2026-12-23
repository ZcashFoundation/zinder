//! ZIP 244, ZIP 229, and ZIP 248 hashes complementary to the wallet's scan fields.
//!
//! The wire parser belongs to librustzcash. Its subdigest functions are
//! private, so build just the missing branches of the transaction ID tree.

use blake2b_simd::{Params, State};
use zcash_primitives::transaction::bytes::{
    LegacyTransparentBundleBytes, OrchardActionBytes, OrchardBundleBytes, SaplingBundleBytes,
    SaplingOutputBytes, SaplingSpendBytes, TransactionBodyBytes, TransactionBytes,
    V7EffectBundleBytes, V7TransactionBodyBytes,
};

use HistoryError::InvalidTransactions;
use zebra_chain::{
    block::{Header as ZebraBlockHeader, MAX_BLOCK_BYTES},
    serialization::{CompactSizeMessage, ZcashDeserialize as _, ZcashSerialize as _},
};
use zinder_core::history::{HistoryError, MAX_COMPACT_WITNESS_BYTES};

type Hash = [u8; 32];
const V4: &[u8; 8] = b"\x04\x00\x00\x80\x85\x20\x2f\x89";
const V5: &[u8; 8] = b"\x05\x00\x00\x80\x0a\x27\xa7\x26";
const V6: &[u8; 8] = b"\x06\x00\x00\x80\x98\xb6\x84\xd8";
const V7: &[u8; 8] = b"\x07\x00\x00\x80\x20\xa3\x87\x87";
const MAX_SLOTS: usize = 65_536;

fn start(tag: &[u8; 16]) -> State {
    Params::new().hash_length(32).personal(tag).to_state()
}

fn finish(state: &State) -> Hash {
    let mut bytes = [0; 32];
    bytes.copy_from_slice(state.finalize().as_bytes());
    bytes
}

fn digest(tag: &[u8; 16], pieces: &[&[u8]]) -> Hash {
    let mut state = start(tag);
    for piece in pieces {
        state.update(piece);
    }
    finish(&state)
}

/// Opens every transaction in an already admitted block for a wallet scan.
///
/// This reads the retained bytes without revalidating curve points. The
/// wallet reconstructs the transaction IDs and checks the header Merkle root.
///
/// # Errors
///
/// Refuses invalid framing, unsupported transaction versions and effect
/// bundles, and oversized inputs or openings.
pub fn compact_transaction_openings(raw: &[u8]) -> Result<Vec<u8>, HistoryError> {
    if raw.len() as u64 > MAX_BLOCK_BYTES {
        return Err(HistoryError::TooLarge);
    }
    let mut rest = raw;
    ZebraBlockHeader::zcash_deserialize(&mut rest).map_err(|_| HistoryError::InvalidHeader)?;
    let count = usize::from(
        CompactSizeMessage::zcash_deserialize(&mut rest).map_err(|_| InvalidTransactions)?,
    );
    if !(1..=MAX_SLOTS).contains(&count) {
        return Err(InvalidTransactions);
    }
    let mut out = raw[..raw.len() - rest.len()].to_vec();
    for _ in 0..count {
        let start = rest;
        if ![V4, V5, V6, V7].iter().any(|tag| rest.starts_with(*tag)) {
            return Err(HistoryError::UnsupportedUpgrade);
        }
        let tx = TransactionBytes::read(&mut rest).map_err(|_| InvalidTransactions)?;
        let bytes = &start[..start.len() - rest.len()];
        put_transaction(&mut out, bytes, tx.body())?;
        if out.len() > MAX_COMPACT_WITNESS_BYTES {
            return Err(HistoryError::TooLarge);
        }
    }
    if !rest.is_empty() {
        return Err(InvalidTransactions);
    }
    Ok(out)
}

fn put_transaction(
    out: &mut Vec<u8>,
    raw: &[u8],
    body: &TransactionBodyBytes,
) -> Result<(), HistoryError> {
    if raw.starts_with(V4) {
        out.push(4);
        CompactSizeMessage::try_from(raw.len())
            .map_err(|_| InvalidTransactions)?
            .zcash_serialize(&mut *out)
            .map_err(|_| InvalidTransactions)?;
        out.extend_from_slice(raw);
        return Ok(());
    }
    let v6 = raw.starts_with(V6);
    let (transparent, sapling, orchard, ironwood) = match body {
        TransactionBodyBytes::V5(tx) => (tx.transparent(), tx.sapling(), tx.orchard(), None),
        TransactionBodyBytes::V6(tx) => {
            (tx.transparent(), tx.sapling(), tx.orchard(), tx.ironwood())
        }
        TransactionBodyBytes::V7(tx) => return put_v7(out, raw, tx),
        TransactionBodyBytes::Legacy(_) => return Err(InvalidTransactions),
    };
    out.extend(raw.get(..20).ok_or(InvalidTransactions)?);
    out.extend(transparent_digest(transparent)?);
    if let Some(bundle) = sapling {
        put_sapling(out, bundle, v6)?;
    }
    if let Some(bundle) = orchard {
        put_legacy_actions(out, bundle, v6, false);
    }
    if let Some(bundle) = ironwood {
        put_legacy_actions(out, bundle, true, true);
    }
    Ok(())
}

/// Opens a version 7 transaction.
///
/// ZIP 248 commits to each effecting bundle under its type and variant. A
/// wallet derives the shielded digests from its scan fields. It cannot check a
/// digest for a bundle it does not interpret, so a bundle with another type or
/// variant is refused instead of being passed on as an opaque digest.
fn put_v7(out: &mut Vec<u8>, raw: &[u8], tx: &V7TransactionBodyBytes) -> Result<(), HistoryError> {
    let mut unscanned = 0;
    let mut digests = Vec::new();
    let mut shielded = Vec::new();
    for bundle in tx.effect_bundles() {
        match bundle {
            V7EffectBundleBytes::Transparent(_) => {
                unscanned |= 1;
                digests.extend(effects_digest(bundle)?);
            }
            V7EffectBundleBytes::Coinbase(_) => {
                unscanned |= 2;
                digests.extend(effects_digest(bundle)?);
            }
            V7EffectBundleBytes::Sapling(bundle) => {
                put_sapling_spends(&mut shielded, bundle.spends(), None);
                put_sapling_outputs(&mut shielded, bundle.outputs());
            }
            V7EffectBundleBytes::Orchard(bundle) => {
                put_actions(&mut shielded, bundle.actions(), bundle.flags(), false);
            }
            V7EffectBundleBytes::Ironwood(bundle) => {
                put_actions(&mut shielded, bundle.actions(), bundle.flags(), true);
            }
            V7EffectBundleBytes::Opaque(_) => return Err(HistoryError::UnsupportedUpgrade),
        }
    }
    out.extend(raw.get(..16).ok_or(InvalidTransactions)?);
    out.extend(tx.value_pool_deltas_digest().as_bytes());
    out.push(unscanned);
    out.extend(digests);
    out.extend(shielded);
    Ok(())
}

fn effects_digest(bundle: &V7EffectBundleBytes) -> Result<Hash, HistoryError> {
    let effects = bundle
        .effects_digest(&())
        .map_err(|_| InvalidTransactions)?;
    let mut bytes = [0; 32];
    bytes.copy_from_slice(effects.as_bytes());
    Ok(bytes)
}

fn transparent_digest(bundle: &LegacyTransparentBundleBytes) -> Result<Hash, HistoryError> {
    if bundle.is_empty() {
        return Ok(digest(b"ZTxIdTranspaHash", &[]));
    }
    let mut outpoints = start(b"ZTxIdPrevoutHash");
    let mut sequences = start(b"ZTxIdSequencHash");
    let mut outputs = start(b"ZTxIdOutputsHash");
    for input in bundle.inputs() {
        let prevout = input.prevout();
        outpoints
            .update(prevout.hash().as_ref())
            .update(&prevout.index().to_le_bytes());
        sequences.update(&input.sequence().to_le_bytes());
    }
    let mut encoded = Vec::new();
    for output in bundle.outputs() {
        encoded.clear();
        output
            .write(&mut encoded)
            .map_err(|_| InvalidTransactions)?;
        outputs.update(&encoded);
    }
    Ok(digest(
        b"ZTxIdTranspaHash",
        &[&finish(&outpoints), &finish(&sequences), &finish(&outputs)],
    ))
}

fn put_sapling(
    out: &mut Vec<u8>,
    bundle: &SaplingBundleBytes,
    v6: bool,
) -> Result<(), HistoryError> {
    out.extend(bundle.value_balance().to_le_bytes());
    let anchor = if v6 || bundle.spends().is_empty() {
        None
    } else {
        Some(bundle.anchor().ok_or(InvalidTransactions)?)
    };
    put_sapling_spends(out, bundle.spends(), anchor);
    put_sapling_outputs(out, bundle.outputs());
    Ok(())
}

/// Hashes the noncompact spend fields. Only version 5 commits to the anchor.
fn put_sapling_spends(out: &mut Vec<u8>, spends: &[SaplingSpendBytes], anchor: Option<&Hash>) {
    if spends.is_empty() {
        return;
    }
    let mut rest = start(if anchor.is_some() {
        b"ZTxIdSSpendNHash"
    } else {
        b"ZTxIdSSpendNH_v6"
    });
    for spend in spends {
        rest.update(spend.cv());
        if let Some(anchor) = anchor {
            rest.update(anchor);
        }
        rest.update(spend.rk());
    }
    out.extend(finish(&rest));
}

fn put_sapling_outputs(out: &mut Vec<u8>, outputs: &[SaplingOutputBytes]) {
    if outputs.is_empty() {
        return;
    }
    let mut memos = start(b"ZTxIdSOutM__Hash");
    let mut rest = start(b"ZTxIdSOutN__Hash");
    for output in outputs {
        memos.update(&output.enc_ciphertext()[52..564]);
        rest.update(output.cv())
            .update(&output.enc_ciphertext()[564..])
            .update(output.out_ciphertext());
    }
    out.extend(finish(&memos));
    out.extend(finish(&rest));
}

fn put_legacy_actions(out: &mut Vec<u8>, bundle: &OrchardBundleBytes, v6: bool, ironwood: bool) {
    put_actions(out, bundle.actions(), bundle.flags(), ironwood);
    out.extend(bundle.value_balance().to_le_bytes());
    if !v6 {
        out.extend(bundle.anchor());
    }
}

fn put_actions(out: &mut Vec<u8>, actions: &[OrchardActionBytes], flags: u8, ironwood: bool) {
    let mut memos = start(if ironwood {
        b"ZTxIdIrnActMH_v6"
    } else {
        b"ZTxIdOrcActMHash"
    });
    let mut rest = start(if ironwood {
        b"ZTxIdIrnActNH_v6"
    } else {
        b"ZTxIdOrcActNHash"
    });
    for action in actions {
        memos.update(&action.enc_ciphertext()[52..564]);
        rest.update(action.cv())
            .update(action.rk())
            .update(&action.enc_ciphertext()[564..])
            .update(action.out_ciphertext());
    }
    out.extend(finish(&memos));
    out.extend(finish(&rest));
    out.push(flags);
}

#[cfg(test)]
mod tests;
