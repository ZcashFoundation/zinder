//! Transparent UTXO-set commitment element encoder.
//!
//! Owns the snapshot-immutable per-UTXO preimage and the 16-byte `BLAKE2b`
//! personalization tag that domain-separates the commitment's element
//! expansion ([`crate::expand_lthash16_element`]). The
//! accumulator type in [`crate::utxo_set_commitment`] feeds every element it
//! folds through [`encode_utxo_set_commitment_element`]; inline element
//! serialization elsewhere is a forbidden pattern enforced by
//! `crates/zinder-core/tests/integration/wire_invariants.rs`.
//!
//! The preimage is fixed-width little-endian:
//!
//! ```text
//! network_id(u32 LE) ‖ encoding_version(u8) ‖ txid(32, internal order)
//!   ‖ output_index(u32 LE) ‖ value_zat(u64 LE) ‖ lock ‖ block_height(u32 LE)
//!
//! lock = 0x00 ‖ script_len(u32 LE) ‖ raw_scriptPubKey          (script output)
//!      | 0x01 ‖ format(u8) ‖ scheme(u8) ‖ commitment(32)      (post-quantum output)
//! ```
//!
//! The lock tag keeps a script from encoding the same bytes as a post-quantum
//! lock, as [`crate::TransparentLockHash`] does for address keys.
//!
//! `txid` is the internal [`TransactionId`] byte order (the bytes
//! [`TransactionId::as_bytes`] returns), not the RPC byte-reversed form. The
//! network identifier and encoding version live in the preimage rather than the
//! BLAKE2 personalization: `BLAKE2b`'s `personal` field is 16 bytes and the fixed
//! tag already fills all 16, and keeping network/version in the bytes lets a
//! third party reproduce the preimage from a plain UTXO dump without BLAKE2
//! salt plumbing.

use crate::{BlockHeight, TransactionId, TransparentLock, TransparentOutPoint};

/// `BLAKE2b` root personalization tag for the transparent UTXO-set commitment.
///
/// Exactly 16 bytes (the full `BLAKE2b` `personal` field). Domain-separates the
/// commitment's element expansion from every other BLAKE2 use in the codebase.
/// Its trailing `1` matches the identifier of
/// `UtxoSetCommitmentScheme::LtHash16ChaCha12Locks`.
pub const UTXO_SET_COMMITMENT_PERSONAL: [u8; 16] = *b"ZinderUtxoRoot_1";

/// Encoding version embedded in every commitment element preimage.
///
/// A new value is a new snapshot scheme, not a reinterpretation of this one.
pub const UTXO_SET_COMMITMENT_ENCODING_VERSION: u8 = 1;

/// Lock tag of a script output in a commitment element preimage.
const SCRIPT_LOCK_TAG: u8 = 0x00;

/// Lock tag of a post-quantum output in a commitment element preimage.
const POST_QUANTUM_LOCK_TAG: u8 = 0x01;

/// What spending a committed output must satisfy, borrowed from the row that
/// holds it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UtxoSetCommitmentLock<'a> {
    /// Raw `scriptPubKey` bytes, committed length-prefixed and verbatim.
    Script(&'a [u8]),
    /// A post-quantum lock, committed field by field.
    PostQuantum {
        /// Post-quantum output format.
        format: u8,
        /// Signature scheme within `format`.
        scheme: u8,
        /// Commitment the output stores.
        commitment: &'a [u8; 32],
    },
}

impl<'a> From<&'a TransparentLock> for UtxoSetCommitmentLock<'a> {
    fn from(lock: &'a TransparentLock) -> Self {
        match lock {
            TransparentLock::Script { script_pub_key, .. } => Self::Script(script_pub_key),
            TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            } => Self::PostQuantum {
                format: *format,
                scheme: *scheme,
                commitment,
            },
        }
    }
}

impl UtxoSetCommitmentLock<'_> {
    /// Bytes the lock adds to a preimage after its tag.
    fn encoded_len(self) -> usize {
        match self {
            Self::Script(script_pub_key) => 4 + script_pub_key.len(),
            Self::PostQuantum { .. } => 2 + 32,
        }
    }
}

/// One transparent output to fold into the commitment accumulator.
///
/// The fields are exactly what the current-UTXO projection decode yields per
/// surviving settled-tip row, so the store fold constructs this without any
/// extra read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UtxoSetCommitmentElement<'a> {
    /// Stable numeric network identifier ([`crate::Network::id`]).
    pub network_id: u32,
    /// Output identity (transaction id in internal byte order plus index).
    pub outpoint: TransparentOutPoint,
    /// Output value in zatoshi.
    pub value_zat: u64,
    /// What spending the output must satisfy.
    pub lock: UtxoSetCommitmentLock<'a>,
    /// Height of the block that mined the output.
    pub block_height: BlockHeight,
}

/// Serializes one transparent output into its canonical commitment preimage.
///
/// The byte layout is the snapshot-immutable contract documented at the module
/// level. The returned bytes are expanded directly; no field is hashed or
/// projected first.
#[must_use]
pub fn encode_utxo_set_commitment_element(element: &UtxoSetCommitmentElement<'_>) -> Vec<u8> {
    let mut preimage = Vec::with_capacity(54 + element.lock.encoded_len());
    encode_utxo_set_commitment_element_into(element, &mut preimage);
    preimage
}

/// Serializes one transparent output into its canonical commitment preimage,
/// reusing `out` to avoid per-element heap allocations.
///
/// Clears `out` before writing so callers can pass a scratch buffer across
/// elements. Produces bytes identical to
/// [`encode_utxo_set_commitment_element`].
pub fn encode_utxo_set_commitment_element_into(
    element: &UtxoSetCommitmentElement<'_>,
    out: &mut Vec<u8>,
) {
    let txid: [u8; 32] = encode_internal_commitment_transaction_id(element.outpoint.transaction_id);

    out.clear();
    out.reserve(54 + element.lock.encoded_len());
    out.extend_from_slice(&element.network_id.to_le_bytes());
    out.push(UTXO_SET_COMMITMENT_ENCODING_VERSION);
    out.extend_from_slice(&txid);
    out.extend_from_slice(&element.outpoint.output_index.to_le_bytes());
    out.extend_from_slice(&element.value_zat.to_le_bytes());
    match element.lock {
        UtxoSetCommitmentLock::Script(script_pub_key) => {
            let script_len = u32::try_from(script_pub_key.len()).unwrap_or(u32::MAX);
            out.push(SCRIPT_LOCK_TAG);
            out.extend_from_slice(&script_len.to_le_bytes());
            out.extend_from_slice(script_pub_key);
        }
        UtxoSetCommitmentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => {
            out.push(POST_QUANTUM_LOCK_TAG);
            out.push(format);
            out.push(scheme);
            out.extend_from_slice(commitment);
        }
    }
    out.extend_from_slice(&element.block_height.value().to_le_bytes());
}

/// Returns the internal-order transaction-id bytes the commitment preimage
/// commits to.
///
/// The commitment binds the bytes [`TransactionId::as_bytes`] returns directly;
/// this wrapper keeps the conversion reachable from one named function.
#[must_use]
const fn encode_internal_commitment_transaction_id(transaction_id: TransactionId) -> [u8; 32] {
    transaction_id.as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_outpoint() -> TransparentOutPoint {
        let mut txid_bytes = [0u8; 32];
        for (index, byte) in txid_bytes.iter_mut().enumerate() {
            *byte = u8::try_from(index).unwrap_or(0);
        }
        TransparentOutPoint::new(TransactionId::from_bytes(txid_bytes), 2)
    }

    #[test]
    fn personal_tag_is_sixteen_bytes() {
        assert_eq!(UTXO_SET_COMMITMENT_PERSONAL.len(), 16);
    }

    #[test]
    fn encodes_sample_utxo_to_exact_preimage() {
        let script_pub_key: Vec<u8> = {
            let mut script = vec![0x76, 0xa9, 0x14];
            script.extend(std::iter::repeat_n(0xab, 20));
            script.extend_from_slice(&[0x88, 0xac]);
            script
        };
        let element = UtxoSetCommitmentElement {
            network_id: 1,
            outpoint: sample_outpoint(),
            value_zat: 50_000,
            lock: UtxoSetCommitmentLock::Script(&script_pub_key),
            block_height: BlockHeight::new(419_200),
        };

        let preimage = encode_utxo_set_commitment_element(&element);
        let expected = hex::decode(concat!(
            "01000000",
            "01",
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "02000000",
            "50c3000000000000",
            "00",
            "19000000",
            "76a914abababababababababababababababababababab88ac",
            "80650600",
        ))
        .unwrap_or_default();
        assert_eq!(preimage, expected);
    }

    #[test]
    fn encodes_post_quantum_utxo_to_exact_preimage() {
        let element = UtxoSetCommitmentElement {
            network_id: 3,
            outpoint: sample_outpoint(),
            value_zat: 10_000_000,
            lock: UtxoSetCommitmentLock::PostQuantum {
                format: 0,
                scheme: 1,
                commitment: &[0x5c; 32],
            },
            block_height: BlockHeight::new(111),
        };

        let preimage = encode_utxo_set_commitment_element(&element);
        let expected = hex::decode(concat!(
            "03000000",
            "01",
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "02000000",
            "8096980000000000",
            "01",
            "00",
            "01",
            "5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c",
            "6f000000",
        ))
        .unwrap_or_default();
        assert_eq!(preimage, expected);
    }

    #[test]
    fn a_script_never_encodes_like_a_post_quantum_lock() {
        let commitment = [0x5c; 32];
        let post_quantum = UtxoSetCommitmentElement {
            network_id: 1,
            outpoint: sample_outpoint(),
            value_zat: 1,
            lock: UtxoSetCommitmentLock::PostQuantum {
                format: 0,
                scheme: 1,
                commitment: &commitment,
            },
            block_height: BlockHeight::new(1),
        };
        let mut lock_bytes = vec![0, 1];
        lock_bytes.extend_from_slice(&commitment);
        let script = UtxoSetCommitmentElement {
            lock: UtxoSetCommitmentLock::Script(&lock_bytes),
            ..post_quantum
        };
        assert_ne!(
            encode_utxo_set_commitment_element(&post_quantum),
            encode_utxo_set_commitment_element(&script)
        );
    }

    #[test]
    fn encode_into_reuses_scratch_buffer_without_reallocation() {
        let script = vec![0x76; 25];
        let element = UtxoSetCommitmentElement {
            network_id: 1,
            outpoint: sample_outpoint(),
            value_zat: 50_000,
            lock: UtxoSetCommitmentLock::Script(&script),
            block_height: BlockHeight::new(419_200),
        };
        let expected = encode_utxo_set_commitment_element(&element);
        let mut scratch = Vec::with_capacity(128);
        let ptr_before = scratch.as_ptr();
        let cap_before = scratch.capacity();

        for height in 1..=32u32 {
            let current = UtxoSetCommitmentElement {
                block_height: BlockHeight::new(height),
                ..element
            };
            encode_utxo_set_commitment_element_into(&current, &mut scratch);
            assert_eq!(scratch, encode_utxo_set_commitment_element(&current));
        }
        encode_utxo_set_commitment_element_into(&element, &mut scratch);
        assert_eq!(scratch, expected);
        assert_eq!(scratch.as_ptr(), ptr_before);
        assert_eq!(scratch.capacity(), cap_before);
    }
}
