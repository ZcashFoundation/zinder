//! Transparent lock hash derivation and wire codec.
//!
//! Every transparent address index keys a coin by the [`TransparentLockHash`]
//! of what spending it must satisfy. The hash separates the two kinds of
//! transparent lock with a leading tag byte:
//!
//! - a script lock hashes `SHA-256(0x00 || script_pub_key)`;
//! - a post-quantum lock hashes `SHA-256(0x01 || format || scheme || commitment)`.
//!
//! A `scriptPubKey` is arbitrary bytes on chain, so without the tag a payer
//! could create a script equal to a post-quantum preimage and share that
//! address's key, balance, and history. With the tag the two preimage sets are
//! disjoint.
//!
//! Inline `.as_bytes()` calls outside this module are forbidden so that the
//! storage and wire layers stay reachable from one well-known function.

use sha2::{Digest, Sha256};

use crate::explorer_search::script_address_lock;
use crate::wire::{
    POST_QUANTUM_LOOKUP_MAX_LEN, PostQuantumLookupError, WireDecodeError,
    has_post_quantum_lookup_prefix, parse_post_quantum_lookup,
};
use crate::{Network, TransparentLock, TransparentLockHash};

/// Number of bytes a transparent lock hash occupies on the wire and in
/// index keys.
pub const TRANSPARENT_LOCK_HASH_LEN: usize = 32;

/// Longest P2PKH, P2SH, or TEX address text a parser decodes, in bytes.
///
/// A `Base58Check` address is 35 characters and the longest ZIP 320 TEX
/// encoding (`texregtest1…`) is 49, so this leaves margin while keeping
/// arbitrarily long text out of the quadratic `Base58Check` decoder.
pub const TRANSPARENT_ADDRESS_TEXT_MAX_LEN: usize = 64;

/// Tag byte that starts the preimage of a script lock hash.
const SCRIPT_LOCK_TAG: u8 = 0x00;

/// Tag byte that starts the preimage of a post-quantum lock hash.
const POST_QUANTUM_LOCK_TAG: u8 = 0x01;

impl TransparentLockHash {
    /// Hashes a transparent `scriptPubKey` into its lock hash.
    #[must_use]
    pub fn of_script_pub_key(script_pub_key: &[u8]) -> Self {
        let mut hasher = Sha256::new();
        hasher.update([SCRIPT_LOCK_TAG]);
        hasher.update(script_pub_key);
        Self::from_bytes(hasher.finalize().into())
    }

    /// Hashes a post-quantum lock into its lock hash.
    #[must_use]
    pub fn of_post_quantum(format: u8, scheme: u8, commitment: &[u8; 32]) -> Self {
        let mut hasher = Sha256::new();
        hasher.update([POST_QUANTUM_LOCK_TAG, format, scheme]);
        hasher.update(commitment);
        Self::from_bytes(hasher.finalize().into())
    }

    /// Parses transparent address text on `network` into the lock hash that
    /// every transparent address read takes.
    ///
    /// `address` is a P2PKH or P2SH address in base58check form, or a
    /// post-quantum lookup string: a ZIP 316 Revision 2 unified address
    /// (`tu1`, `tutest1`, or `turegtest1`) that holds one post-quantum
    /// receiver. Both kinds answer the same reads, so a caller passes either
    /// without branching on its kind. The text is taken exactly as given:
    /// [`transparent_address_text_kind`] refuses surrounding whitespace and
    /// oversized text before any decoding, as the server does.
    ///
    /// # Errors
    ///
    /// Returns [`TransparentAddressError::WrongNetwork`] for an address of
    /// another network, [`TransparentAddressError::NotTransparent`] for a
    /// valid address that names no transparent lock (a shielded, TEX, or
    /// unified address without a post-quantum receiver), and
    /// [`TransparentAddressError::Malformed`] for any other text.
    pub fn of_address(address: &str, network: Network) -> Result<Self, TransparentAddressError> {
        TransparentLock::of_address(address, network).map(|lock| lock.lock_hash())
    }
}

impl TransparentLock {
    /// Resolves a P2PKH, P2SH, or post-quantum lookup string to its lock on
    /// `network`, using the same address rules as [`TransparentLockHash::of_address`].
    ///
    /// # Errors
    ///
    /// Returns [`TransparentAddressError`] for a wrong network, an address
    /// without a transparent lock, or malformed text.
    pub fn of_address(address: &str, network: Network) -> Result<Self, TransparentAddressError> {
        match transparent_address_text_kind(address) {
            Ok(TransparentAddressTextKind::PostQuantumLookup) => {
                parse_post_quantum_lookup(address, network)
                    .map(|lookup| Self::PostQuantum {
                        format: lookup.format(),
                        scheme: lookup.scheme(),
                        commitment: *lookup.commitment(),
                    })
                    .map_err(|error| TransparentAddressError::from_lookup_error(&error, network))
            }
            Ok(TransparentAddressTextKind::Script) => script_address_lock(address, network),
            Err(
                refusal @ TransparentAddressTextError::TooLong {
                    kind: TransparentAddressTextKind::Script,
                    length,
                },
            ) if length <= POST_QUANTUM_LOOKUP_MAX_LEN => {
                Err(Self::classify_long_script_text(address, network, refusal))
            }
            Err(refusal) => Err(refusal.into()),
        }
    }

    /// Names a shielded address that is too long for a P2PKH or P2SH address,
    /// so the caller learns it holds no transparent lock rather than that it
    /// is malformed.
    ///
    /// The text never yields a lock because no script address is this long.
    fn classify_long_script_text(
        address: &str,
        network: Network,
        refusal: TransparentAddressTextError,
    ) -> TransparentAddressError {
        match script_address_lock(address, network) {
            Err(
                error @ (TransparentAddressError::WrongNetwork { .. }
                | TransparentAddressError::NotTransparent { .. }),
            ) => error,
            Ok(_) | Err(TransparentAddressError::Malformed { .. }) => refusal.into(),
        }
    }
}

/// The parser that transparent address text routes to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransparentAddressTextKind {
    /// A P2PKH, P2SH, or TEX address, in `Base58Check` or Bech32m form.
    Script,
    /// A post-quantum lookup string: text with a `tu1`, `tutest1`, or
    /// `turegtest1` prefix in either case.
    PostQuantumLookup,
}

impl TransparentAddressTextKind {
    /// Longest text of this kind a parser decodes, in bytes.
    #[must_use]
    pub const fn max_len(self) -> usize {
        match self {
            Self::Script => TRANSPARENT_ADDRESS_TEXT_MAX_LEN,
            Self::PostQuantumLookup => POST_QUANTUM_LOOKUP_MAX_LEN,
        }
    }
}

/// Why [`transparent_address_text_kind`] refused text before decoding it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TransparentAddressTextError {
    /// The text starts or ends with whitespace, which no address encoding
    /// holds.
    #[error("address text starts or ends with whitespace")]
    SurroundingWhitespace,
    /// The text is longer than any valid encoding of its kind.
    #[error(
        "address text is {length} bytes, longer than any valid encoding of its kind ({} bytes)",
        kind.max_len()
    )]
    TooLong {
        /// The parser the text routes to.
        kind: TransparentAddressTextKind,
        /// Length of the refused text in bytes.
        length: usize,
    },
}

/// Routes transparent address text to its parser, and refuses text that no
/// parser can accept, before any decoding or allocation.
///
/// Every surface that parses transparent address text calls this first, so a
/// client and a server accept exactly the same text: it must not start or end
/// with whitespace, and it must fit [`TransparentAddressTextKind::max_len`].
/// The check reads a fixed number of bytes whatever the text's length.
///
/// # Errors
///
/// Returns [`TransparentAddressTextError`] naming the refused rule.
pub fn transparent_address_text_kind(
    text: &str,
) -> Result<TransparentAddressTextKind, TransparentAddressTextError> {
    if text.starts_with(char::is_whitespace) || text.ends_with(char::is_whitespace) {
        return Err(TransparentAddressTextError::SurroundingWhitespace);
    }
    let kind = if has_post_quantum_lookup_prefix(text) {
        TransparentAddressTextKind::PostQuantumLookup
    } else {
        TransparentAddressTextKind::Script
    };
    if text.len() > kind.max_len() {
        return Err(TransparentAddressTextError::TooLong {
            kind,
            length: text.len(),
        });
    }
    Ok(kind)
}

/// Why [`TransparentLockHash::of_address`] refused address text.
///
/// A caller acts on three reasons: the text is for another network, it names
/// no transparent lock, or it is not a valid address at all.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TransparentAddressError {
    /// The text is a valid address or lookup string for another network.
    #[error("address is not for {expected:?}")]
    WrongNetwork {
        /// Network the caller parsed for.
        expected: Network,
    },
    /// The text is a valid address on the network that names no transparent
    /// lock: a shielded or TEX address, or a unified address that holds no
    /// post-quantum receiver.
    #[error("not a P2PKH or P2SH address on {network:?}, nor a post-quantum lookup string")]
    NotTransparent {
        /// Network the caller parsed for.
        network: Network,
    },
    /// The text is not a valid address: it is empty, oversized, or padded
    /// with whitespace, fails its encoding or checksum, or is a lookup string
    /// that breaks a lookup rule.
    #[error("not a valid address: {reason}")]
    Malformed {
        /// Why the text is not valid.
        reason: String,
    },
}

impl TransparentAddressError {
    /// Classifies a lookup string refusal by what the caller can do about it.
    fn from_lookup_error(error: &PostQuantumLookupError, network: Network) -> Self {
        match error {
            PostQuantumLookupError::WrongNetwork { expected, .. } => Self::WrongNetwork {
                expected: *expected,
            },
            PostQuantumLookupError::NoPostQuantumReceiver
            | PostQuantumLookupError::NotTransparentRevision2 => Self::NotTransparent { network },
            PostQuantumLookupError::TooLong { .. }
            | PostQuantumLookupError::MixedCase
            | PostQuantumLookupError::InvalidPadding
            | PostQuantumLookupError::InvalidAddress { .. }
            | PostQuantumLookupError::NotPermittedBesidePostQuantum { .. }
            | PostQuantumLookupError::InvalidReceiverLength { .. } => Self::Malformed {
                reason: error.to_string(),
            },
        }
    }
}

impl From<TransparentAddressTextError> for TransparentAddressError {
    fn from(error: TransparentAddressTextError) -> Self {
        Self::Malformed {
            reason: error.to_string(),
        }
    }
}

/// Encodes a transparent lock hash into its canonical bytes.
#[must_use]
pub const fn encode_transparent_lock_hash(
    lock_hash: TransparentLockHash,
) -> [u8; TRANSPARENT_LOCK_HASH_LEN] {
    lock_hash.as_bytes()
}

/// Decodes the canonical 32 bytes back into a lock hash.
///
/// Returns [`WireDecodeError::InvalidLength`] when `bytes` is not exactly
/// [`TRANSPARENT_LOCK_HASH_LEN`] bytes long.
pub fn decode_transparent_lock_hash(bytes: &[u8]) -> Result<TransparentLockHash, WireDecodeError> {
    let array: [u8; TRANSPARENT_LOCK_HASH_LEN] =
        bytes
            .try_into()
            .map_err(|_| WireDecodeError::InvalidLength {
                expected: TRANSPARENT_LOCK_HASH_LEN,
                actual: bytes.len(),
            })?;
    Ok(TransparentLockHash::from_bytes(array))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_preserves_lock_hash_bytes() {
        let mut bytes = [0u8; TRANSPARENT_LOCK_HASH_LEN];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::try_from(index).unwrap_or(0);
        }
        let lock_hash = TransparentLockHash::from_bytes(bytes);
        let encoded = encode_transparent_lock_hash(lock_hash);
        let outcome = decode_transparent_lock_hash(&encoded);
        assert!(matches!(outcome, Ok(decoded) if decoded == lock_hash));
    }

    #[test]
    fn decode_rejects_short_input() {
        let too_short = [0u8; 16];
        let outcome = decode_transparent_lock_hash(&too_short);
        assert!(matches!(
            outcome,
            Err(WireDecodeError::InvalidLength {
                expected: TRANSPARENT_LOCK_HASH_LEN,
                actual: 16
            })
        ));
    }

    #[test]
    fn decode_rejects_long_input() {
        let too_long = [0u8; 48];
        let outcome = decode_transparent_lock_hash(&too_long);
        assert!(matches!(
            outcome,
            Err(WireDecodeError::InvalidLength {
                expected: TRANSPARENT_LOCK_HASH_LEN,
                actual: 48
            })
        ));
    }

    /// Golden values pin the preimage layout. Each is the SHA-256 of the
    /// tagged preimage, computed outside Zinder.
    #[test]
    fn lock_hashes_match_their_tagged_preimage_goldens() {
        let op_true = TransparentLockHash::of_script_pub_key(&[0x51]);
        assert_eq!(
            hex::encode(op_true.as_bytes()),
            "eb58a298566237e5fc4c5a0c879bb9e1537019391ec06968e498290fb82938b7",
        );
        let post_quantum = TransparentLockHash::of_post_quantum(0, 1, &[0x5a; 32]);
        assert_eq!(
            hex::encode(post_quantum.as_bytes()),
            "7600bc129772c25fc3a13604421c63acdee1d90eb8039339e2e4a05a07f302a4",
        );
    }

    /// A script whose bytes equal a post-quantum preimage still hashes to a
    /// different key, because the two kinds carry different tags.
    #[test]
    fn a_script_equal_to_a_post_quantum_preimage_has_a_different_key() {
        let commitment = [0x33; 32];
        let mut colliding_script = vec![POST_QUANTUM_LOCK_TAG, 0, 1];
        colliding_script.extend_from_slice(&commitment);
        let mut untagged = Sha256::new();
        untagged.update(&colliding_script);
        let untagged: [u8; 32] = untagged.finalize().into();
        let post_quantum = TransparentLockHash::of_post_quantum(0, 1, &commitment);
        assert_eq!(untagged, post_quantum.as_bytes());
        assert_ne!(
            TransparentLockHash::of_script_pub_key(&colliding_script),
            post_quantum
        );
    }

    fn p2pkh_script(hash160: [u8; 20]) -> Vec<u8> {
        let mut script = vec![0x76, 0xa9, 0x14];
        script.extend_from_slice(&hash160);
        script.extend_from_slice(&[0x88, 0xac]);
        script
    }

    #[test]
    fn of_address_hashes_a_script_address_and_a_lookup_string_alike() {
        use zcash_address::{ToAddress as _, ZcashAddress};
        use zcash_protocol::consensus::NetworkType;

        let script_address = ZcashAddress::from_transparent_p2pkh(NetworkType::Test, [7; 20]);
        let script_address = script_address.to_string();
        let script_key = TransparentLockHash::of_script_pub_key(&p2pkh_script([7; 20]));
        for network in [Network::ZcashTestnet, Network::ZcashRegtest] {
            assert_eq!(
                TransparentLockHash::of_address(&script_address, network),
                Ok(script_key)
            );
        }

        let lookup = crate::wire::encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5a; 32]);
        assert_eq!(
            TransparentLockHash::of_address(&lookup, Network::ZcashRegtest),
            Ok(TransparentLockHash::of_post_quantum(0, 1, &[0x5a; 32]))
        );
    }

    #[test]
    fn of_address_refuses_another_network_and_a_tex_address() {
        use zcash_address::{ToAddress as _, ZcashAddress};
        use zcash_protocol::consensus::NetworkType;

        let mainnet = ZcashAddress::from_transparent_p2pkh(NetworkType::Main, [7; 20]).to_string();
        assert_eq!(
            TransparentLockHash::of_address(&mainnet, Network::ZcashTestnet),
            Err(TransparentAddressError::WrongNetwork {
                expected: Network::ZcashTestnet
            })
        );
        let tex = ZcashAddress::from_tex(NetworkType::Test, [7; 20]).to_string();
        let sapling = ZcashAddress::from_sapling(NetworkType::Test, [7; 43]).to_string();
        for address in [tex, sapling] {
            assert_eq!(
                TransparentLockHash::of_address(&address, Network::ZcashTestnet),
                Err(TransparentAddressError::NotTransparent {
                    network: Network::ZcashTestnet
                }),
                "{address}"
            );
        }

        let lookup = crate::wire::encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5a; 32]);
        assert_eq!(
            TransparentLockHash::of_address(&lookup, Network::ZcashMainnet),
            Err(TransparentAddressError::WrongNetwork {
                expected: Network::ZcashMainnet
            })
        );
        let mut mixed_case = lookup;
        mixed_case.replace_range(..1, "T");
        assert!(matches!(
            TransparentLockHash::of_address(&mixed_case, Network::ZcashRegtest),
            Err(TransparentAddressError::Malformed { .. })
        ));
        assert!(matches!(
            TransparentLockHash::of_address("t1notbase58!", Network::ZcashMainnet),
            Err(TransparentAddressError::Malformed { .. })
        ));
    }

    /// Surrounding whitespace and oversized text are refused before decoding,
    /// for a script address and a lookup string alike.
    #[test]
    fn of_address_refuses_padded_and_oversized_text_of_either_kind() {
        use zcash_address::{ToAddress as _, ZcashAddress};
        use zcash_protocol::consensus::NetworkType;

        let script = ZcashAddress::from_transparent_p2pkh(NetworkType::Test, [7; 20]).to_string();
        let lookup = crate::wire::encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5a; 32]);
        for text in [&script, &lookup] {
            for padded in [
                format!(" {text}"),
                format!("{text}\n"),
                format!("\t{text} "),
                format!("{text}\u{3000}"),
            ] {
                assert_eq!(
                    transparent_address_text_kind(&padded),
                    Err(TransparentAddressTextError::SurroundingWhitespace),
                    "{padded:?}"
                );
                assert!(
                    matches!(
                        TransparentLockHash::of_address(&padded, Network::ZcashRegtest),
                        Err(TransparentAddressError::Malformed { .. })
                    ),
                    "{padded:?}"
                );
            }
        }

        let oversized_script = format!("{script}{}", "1".repeat(TRANSPARENT_ADDRESS_TEXT_MAX_LEN));
        let oversized_lookup = format!("{lookup}{}", "q".repeat(POST_QUANTUM_LOOKUP_MAX_LEN));
        let huge_lookup = format!("turegtest1{}", "q".repeat(1 << 20));
        for (text, kind) in [
            (&oversized_script, TransparentAddressTextKind::Script),
            (
                &oversized_lookup,
                TransparentAddressTextKind::PostQuantumLookup,
            ),
            (&huge_lookup, TransparentAddressTextKind::PostQuantumLookup),
        ] {
            assert_eq!(
                transparent_address_text_kind(text),
                Err(TransparentAddressTextError::TooLong {
                    kind,
                    length: text.len()
                })
            );
            assert!(matches!(
                TransparentLockHash::of_address(text, Network::ZcashRegtest),
                Err(TransparentAddressError::Malformed { .. })
            ));
        }
    }

    /// A unified address of `receiver_len` bytes of unknown receiver beside
    /// an Orchard receiver, on the test network.
    fn padded_unified_address(receiver_len: usize) -> Option<String> {
        use zcash_address::unified::{
            Address as UnifiedAddress, Encoding as _, Receiver, Revision, Uitem,
        };
        use zcash_protocol::consensus::NetworkType;

        let items = vec![
            Uitem::Data(Receiver::Orchard([7; 43])),
            Uitem::Data(Receiver::Unknown {
                typecode: 0x30,
                data: vec![9; receiver_len],
            }),
        ];
        UnifiedAddress::try_from_items(Revision::R0, items)
            .ok()
            .map(|address| address.encode(&NetworkType::Test))
    }

    /// A shielded address too long for a script address is still named as
    /// one that holds no transparent lock, up to the longest lookup string;
    /// beyond that it is refused for its length without decoding.
    #[test]
    fn of_address_names_long_shielded_text_without_a_transparent_lock() -> Result<(), &'static str>
    {
        let encodings: Vec<String> = (1..200).filter_map(padded_unified_address).collect();
        let at_bound = encodings
            .iter()
            .find(|address| address.len() == POST_QUANTUM_LOOKUP_MAX_LEN)
            .ok_or("a unified address is exactly as long as the bound")?;
        let past_bound = encodings
            .iter()
            .find(|address| address.len() > POST_QUANTUM_LOOKUP_MAX_LEN)
            .ok_or("a unified address is longer than the bound")?;
        assert_eq!(
            TransparentLockHash::of_address(at_bound, Network::ZcashTestnet),
            Err(TransparentAddressError::NotTransparent {
                network: Network::ZcashTestnet
            })
        );
        assert_eq!(
            TransparentLockHash::of_address(at_bound, Network::ZcashMainnet),
            Err(TransparentAddressError::WrongNetwork {
                expected: Network::ZcashMainnet
            })
        );
        assert_eq!(
            TransparentLockHash::of_address(past_bound, Network::ZcashTestnet),
            Err(TransparentAddressError::from(
                TransparentAddressTextError::TooLong {
                    kind: TransparentAddressTextKind::Script,
                    length: past_bound.len(),
                }
            ))
        );
        let long_garbage = "t".repeat(TRANSPARENT_ADDRESS_TEXT_MAX_LEN + 1);
        assert_eq!(
            TransparentLockHash::of_address(&long_garbage, Network::ZcashTestnet),
            Err(TransparentAddressError::from(
                TransparentAddressTextError::TooLong {
                    kind: TransparentAddressTextKind::Script,
                    length: long_garbage.len(),
                }
            ))
        );
        Ok(())
    }

    /// Each kind's bound admits text of exactly its maximum length, so the
    /// bound is the documented one and not one byte tighter.
    #[test]
    fn text_kinds_admit_text_at_their_bound() {
        let script = "t".repeat(TRANSPARENT_ADDRESS_TEXT_MAX_LEN);
        assert_eq!(
            transparent_address_text_kind(&script),
            Ok(TransparentAddressTextKind::Script)
        );
        let lookup = format!(
            "tu1{}",
            "q".repeat(POST_QUANTUM_LOOKUP_MAX_LEN.saturating_sub(3))
        );
        assert_eq!(
            transparent_address_text_kind(&lookup),
            Ok(TransparentAddressTextKind::PostQuantumLookup)
        );
        // A lookup string may be longer than any script address.
        const { assert!(POST_QUANTUM_LOOKUP_MAX_LEN > TRANSPARENT_ADDRESS_TEXT_MAX_LEN) };
        let script_over = "t".repeat(TRANSPARENT_ADDRESS_TEXT_MAX_LEN + 1);
        assert!(transparent_address_text_kind(&script_over).is_err());
        assert_eq!(
            transparent_address_text_kind(""),
            Ok(TransparentAddressTextKind::Script)
        );
    }
}
