//! Rebuild every transaction ID, including transactions with no scan fields.
//! No opaque Merkle subtree can substitute for transaction slots.

use super::{
    super::{
        header::ConsensusHeader,
        reader::{Malformed, Reader},
    },
    legacy,
};
use crate::{
    CompactBlock, CompactShieldedAction, CompactTransactionData as Fields,
    MAX_RAW_TRANSACTION_BYTES, NetworkUpgradeActivations, TransactionId,
    history::{CompactBlockWitness, header::split_header},
};
use blake2b_simd::{Params, State};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use thiserror::Error;

type Hash = [u8; 32];
const V4: &[u8; 8] = b"\x04\x00\x00\x80\x85\x20\x2f\x89";
const V5: &[u8; 8] = b"\x05\x00\x00\x80\x0a\x27\xa7\x26";
const V6: &[u8; 8] = b"\x06\x00\x00\x80\x98\xb6\x84\xd8";
const V7: &[u8; 8] = b"\x07\x00\x00\x80\x20\xa3\x87\x87";
const MAX_SLOTS: usize = 65_536;

/// Why a block's transaction openings were refused.
#[derive(Debug, Eq, Error, PartialEq)]
pub(super) enum Refusal {
    #[error(transparent)]
    Malformed(#[from] Malformed),
    #[error("the opening claims a transaction version or bundle newer than this verifier")]
    UnsupportedFormat,
}

/// Whether an opening starts with a transaction header above version 7.
///
/// The branch ID must match too. If a server moves a shielded transaction, the
/// reader can land on unrelated bytes that look like a high version.
fn has_newer_version(opening: &[u8], branch: u32) -> bool {
    let Some(version) = opening.first_chunk().map(|head| u32::from_le_bytes(*head)) else {
        return false;
    };
    version > u32::from_le_bytes([7, 0, 0, 0x80])
        && opening.get(8..12) == Some(&branch.to_le_bytes()[..])
}

pub(super) fn sha256d(bytes: &[u8]) -> Hash {
    Sha256::digest(Sha256::digest(bytes)).into()
}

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

fn sapling(reader: &mut Reader<'_>, fields: &Fields) -> Result<Hash, Malformed> {
    if fields.sapling_spends.is_empty() && fields.sapling_outputs.is_empty() {
        return Ok(digest(b"ZTxIdSaplingHash", &[]));
    }
    let balance = reader.bytes(8)?;
    let [spends, outputs] = sapling_children(reader, fields)?;
    Ok(digest(b"ZTxIdSaplingHash", &[&spends, &outputs, balance]))
}

fn sapling_children(reader: &mut Reader<'_>, fields: &Fields) -> Result<[Hash; 2], Malformed> {
    let (spends, outputs) = (&fields.sapling_spends, &fields.sapling_outputs);
    let mut spend = start(b"ZTxIdSSpendsHash");
    if !spends.is_empty() {
        let mut compact = start(b"ZTxIdSSpendCHash");
        for s in spends {
            compact.update(&s.nullifier);
        }
        spend.update(&finish(&compact)).update(reader.bytes(32)?);
    }
    let mut output = start(b"ZTxIdSOutputHash");
    if !outputs.is_empty() {
        let mut compact = start(b"ZTxIdSOutC__Hash");
        for o in outputs {
            compact
                .update(&o.commitment)
                .update(&o.ephemeral_key)
                .update(&o.ciphertext);
        }
        output.update(&finish(&compact)).update(reader.bytes(64)?);
    }
    Ok([finish(&spend), finish(&output)])
}

fn actions(
    reader: &mut Reader<'_>,
    actions: &[CompactShieldedAction],
    v6: bool,
    ironwood: bool,
) -> Result<Hash, Malformed> {
    let tag = if ironwood {
        b"ZTxIdIronwd_H_v6"
    } else if v6 {
        b"ZTxIdOrchardH_v6"
    } else {
        b"ZTxIdOrchardHash"
    };
    if actions.is_empty() {
        return Ok(digest(tag, &[]));
    }
    Ok(digest(
        tag,
        &[
            &compact_actions(actions, ironwood),
            reader.bytes(if v6 { 73 } else { 105 })?,
        ],
    ))
}

fn compact_actions(actions: &[CompactShieldedAction], ironwood: bool) -> Hash {
    let mut compact = start(if ironwood {
        b"ZTxIdIrnActCH_v6"
    } else {
        b"ZTxIdOrcActCHash"
    });
    for a in actions {
        compact
            .update(&a.nullifier)
            .update(&a.commitment)
            .update(&a.ephemeral_key)
            .update(&a.ciphertext);
    }
    finish(&compact)
}

/// Rebuilds a ZIP 248 transaction ID.
///
/// The opening can name only the transparent and coinbase bundles, which hold
/// no scan fields. The compact fields decide which shielded bundles exist,
/// because ZIP 248 forbids an empty bundle. A server therefore cannot replace a
/// shielded bundle with a digest and hide it from the scan.
fn v7_id(reader: &mut Reader<'_>, fields: &Fields, branch: u32) -> Result<Hash, Refusal> {
    let head = reader.bytes(16)?;
    if !head.starts_with(V7) || head[8..12] != branch.to_le_bytes() {
        return Err(Malformed.into());
    }
    let deltas = reader.bytes(32)?;
    let [unscanned] = reader.array()?;
    // Bits 2 to 4 name the shielded bundles, which the opening cannot declare.
    if unscanned & 0b1_1100 != 0 {
        return Err(Malformed.into());
    }
    if unscanned & !0b1_1111 != 0 {
        return Err(Refusal::UnsupportedFormat);
    }
    // Each entry is the CompactSize bundle type, variant zero, and a digest.
    let mut bundles = start(b"ZTxIdEffBnd_Hash");
    for kind in 0..2_u8 {
        if unscanned & (1 << kind) != 0 {
            bundles.update(&[kind, 0]).update(reader.bytes(32)?);
        }
    }
    if !fields.sapling_spends.is_empty() || !fields.sapling_outputs.is_empty() {
        let [spends, outputs] = sapling_children(reader, fields)?;
        bundles
            .update(&[2, 0])
            .update(&digest(b"ZTxIdSaplingH_v7", &[&spends, &outputs]));
    }
    for (kind, tag, actions) in [
        (3, b"ZTxIdOrchardH_v7", &fields.orchard_actions),
        (4, b"ZTxIdIronwd_Hash", &fields.ironwood_actions),
    ] {
        if !actions.is_empty() {
            bundles.update(&[kind, 0]).update(&digest(
                tag,
                &[&compact_actions(actions, kind == 4), reader.bytes(65)?],
            ));
        }
    }
    let mut domain = *b"ZcashTxHash_\0\0\0\0";
    domain[12..].copy_from_slice(&branch.to_le_bytes());
    Ok(digest(
        &domain,
        &[
            &digest(b"ZTxIdHeadersH_v7", &[head]),
            deltas,
            &finish(&bundles),
        ],
    ))
}

fn effects_id(reader: &mut Reader<'_>, fields: &Fields, branch: u32) -> Result<Hash, Refusal> {
    if has_newer_version(reader.remaining(), branch) {
        return Err(Refusal::UnsupportedFormat);
    }
    if reader.remaining().starts_with(V7) {
        return v7_id(reader, fields, branch);
    }
    let head = reader.bytes(20)?;
    let v6 = head.starts_with(V6);
    if (!v6 && (!head.starts_with(V5) || !fields.ironwood_actions.is_empty()))
        || head[8..12] != branch.to_le_bytes()
    {
        return Err(Malformed.into());
    }
    let transparent = reader.bytes(32)?;
    let sapling_digest = sapling(reader, fields)?;
    let orchard = actions(reader, &fields.orchard_actions, v6, false)?;
    let mut domain = *b"ZcashTxHash_\0\0\0\0";
    domain[12..].copy_from_slice(&branch.to_le_bytes());
    let mut tx = start(&domain);
    tx.update(&digest(b"ZTxIdHeadersHash", &[head]))
        .update(transparent)
        .update(&sapling_digest)
        .update(&orchard);
    if v6 {
        tx.update(&actions(reader, &fields.ironwood_actions, true, true)?);
    }
    Ok(finish(&tx))
}

pub(super) fn check(
    schedule: &NetworkUpgradeActivations,
    block: &CompactBlock,
    witness: &CompactBlockWitness,
) -> Result<(), Refusal> {
    let bytes = witness.transactions.as_slice();
    let (prefix, _) = split_header(bytes).map_err(|_| Malformed)?;
    let header = ConsensusHeader::parse(schedule.network(), prefix)?;
    let mut reader = Reader::new(&bytes[prefix.len()..]);
    let count = reader.len_prefix(MAX_SLOTS)?;
    if count == 0 || count > reader.remaining().len() / 12 {
        return Err(Malformed.into());
    }
    let branch = schedule.consensus_branch_id_at(block.height()).value();
    let mut ids = Vec::with_capacity(count);
    let mut seen = HashSet::with_capacity(count);
    let mut legacy = Vec::new();
    let mut entries = block.transactions().iter().peekable();
    let empty = Fields::default();
    for index in 0..count {
        let entry = entries.next_if(|tx| tx.index == index as u64);
        let fields = entry.map_or(&empty, |tx| &tx.data);
        let id = if reader.remaining().first() == Some(&4) {
            reader.bytes(1)?;
            let len = reader.len_prefix(MAX_RAW_TRANSACTION_BYTES)?;
            let raw = reader.bytes(len)?;
            // A 64-byte SHA256d preimage could also represent two child hashes.
            if len == 64 || !raw.starts_with(V4) {
                return Err(Malformed.into());
            }
            legacy.push((raw, fields, index == 0));
            sha256d(raw)
        } else {
            effects_id(&mut reader, fields, branch)?
        };
        if !seen.insert(id)
            || entry.is_some_and(|tx| tx.transaction_id != TransactionId::from_bytes(id))
        {
            return Err(Malformed.into());
        }
        ids.push(id);
    }
    reader.finish()?;
    if entries.next().is_some()
        || header.bits() != witness.bits
        || !header.matches_scan(block, &merkle_root(ids)?)
    {
        return Err(Malformed.into());
    }
    // Parse V4 only after its full byte string is authenticated by the header.
    for (raw, fields, coinbase) in legacy {
        legacy::check_v4(raw, fields, coinbase)?;
    }
    Ok(())
}

fn merkle_root(mut level: Vec<Hash>) -> Result<Hash, Malformed> {
    while level.len() > 1 {
        let width = level.len().div_ceil(2);
        for i in 0..width {
            let left = &level[2 * i];
            let right = level.get(2 * i + 1).unwrap_or(left);
            let digest = Sha256::new()
                .chain_update(left)
                .chain_update(right)
                .finalize();
            level[i] = Sha256::digest(digest).into();
        }
        level.truncate(width);
    }
    level.pop().ok_or(Malformed)
}

#[cfg(test)]
mod tests;
