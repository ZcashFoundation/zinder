//! Lookup strings that name one post-quantum transparent key.
//!
//! A wallet names a post-quantum key by its receiver, encoded as a [ZIP 316]
//! Revision 2 transparent-including Unified Address: `tu1…` on Mainnet,
//! `tutest1…` on Testnet, and `turegtest1…` on Regtest.
//! [`parse_post_quantum_lookup`] states which strings name a key.
//!
//! The receiver and strict single-receiver lookup rule follow `zcash_address`
//! 0.15.0 (`zcash/librustzcash`) and `lightwallet-protocol` v0.7.0 /
//! [zcash/zips#1530]: only a single post-quantum receiver (`0x04`) plus valid
//! metadata may be present. Companion Orchard or unrecognized data receivers are
//! refused alongside P2PKH, P2SH, and Sapling.
//!
//! `zcash_address` 0.15.0 decodes the receiver, validates Bech32m padding bits
//! and all-uppercase strings, rejects `0x04` under a `zu` prefix, and refuses
//! P2PKH, P2SH, or Sapling receivers beside `0x04`. It still accepts `0x04`
//! in Revision 0 addresses beside Orchard and permits companion Orchard or
//! unrecognized data receivers at container parse time, so this module enforces
//! the strict `tu` Revision 2 single-receiver lookup rule (and validates Bech32m
//! padding bits directly to preserve the distinct `InvalidPadding` error).
//! The typecode is provisional; lookup strings change when the ZIP process
//! assigns one.
//!
//! [ZIP 316]: https://zips.z.cash/zip-0316
//! [zcash/zips#1530]: https://github.com/zcash/zips/pull/1530

use std::sync::Arc;

use bech32::Hrp;
use bech32::primitives::decode::{
    CharError, CheckedHrpstring, CheckedHrpstringError, UncheckedHrpstringError,
};
use bech32::primitives::iter::{ByteIterExt as _, Fe32IterExt as _};
use zcash_address::constants::{mainnet, regtest, testnet};
use zcash_address::unified::{
    Address as UnifiedAddress, Bech32mZip316, Container as _, Encoding as _, ParseError, Receiver,
    Typecode, Uitem,
};

use crate::{Network, TransparentLockHash};

/// Longest lookup string [`parse_post_quantum_lookup`] decodes, in bytes.
///
/// A lookup string without metadata is 91 characters on Mainnet and 98 on
/// Regtest, and both Address Expiry items add 26. `F4Jumble` runs over the whole
/// string, so longer text is refused before decoding.
pub const POST_QUANTUM_LOOKUP_MAX_LEN: usize = 256;

/// Unified Address typecode of a post-quantum receiver (provisional).
///
/// Mirrors [`Typecode::PQ_P2SH`], whose [`Typecode::typecode_value`] is not
/// `const` in `zcash_address` 0.15.0; unit tests verify they stay equal.
pub const POST_QUANTUM_RECEIVER_TYPECODE: u32 = 0x04;

/// Post-quantum output format a lookup string's receiver names.
///
/// The receiver typecode implies the format, so the receiver does not carry it.
pub const POST_QUANTUM_LOOKUP_FORMAT: u8 = 0;

/// Receiver data length: the scheme byte and the 32-byte commitment.
const RECEIVER_LEN: usize = 33;

/// Raw receiver item: a one-byte `CompactSize` typecode and length, then the
/// receiver data. Both values are below `0xfd`, so each takes one byte.
const RAW_ITEM_LEN: usize = 2 + RECEIVER_LEN;

/// ZIP 316 padding that follows the raw items: the HRP, zero-filled to 16 bytes.
const PADDING_LEN: usize = 16;

/// Length of the message `F4Jumble` mixes for a canonical lookup string.
const JUMBLED_LEN: usize = RAW_ITEM_LEN + PADDING_LEN;

const _: () = assert!(
    JUMBLED_LEN >= *f4jumble::VALID_LENGTH.start() && JUMBLED_LEN <= *f4jumble::VALID_LENGTH.end()
);

/// A post-quantum transparent key named by a lookup string.
///
/// Clones share the canonical string.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PostQuantumLookup {
    scheme: u8,
    commitment: [u8; 32],
    canonical: Arc<str>,
}

impl PostQuantumLookup {
    /// Builds a post-quantum lookup descriptor from a decoded receiver on `network`.
    #[must_use]
    pub(crate) fn from_receiver(network: Network, scheme: u8, commitment: [u8; 32]) -> Self {
        Self {
            scheme,
            commitment,
            canonical: encode_post_quantum_lookup(network, scheme, &commitment).into(),
        }
    }

    /// Post-quantum output format of the key, always
    /// [`POST_QUANTUM_LOOKUP_FORMAT`].
    #[must_use]
    pub const fn format(&self) -> u8 {
        POST_QUANTUM_LOOKUP_FORMAT
    }

    /// Signature scheme of the key, which may be one Zinder does not define.
    #[must_use]
    pub const fn scheme(&self) -> u8 {
        self.scheme
    }

    /// Commitment to the script that spends the key's outputs: the value a
    /// post-quantum output stores on chain.
    #[must_use]
    pub const fn commitment(&self) -> &[u8; 32] {
        &self.commitment
    }

    /// Lock hash of outputs this key can spend, the key address indexes use.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        TransparentLockHash::of_post_quantum(self.format(), self.scheme, &self.commitment)
    }

    /// Canonical lookup string for the key: lowercase, holding the
    /// post-quantum receiver alone, without metadata, for the network the
    /// string was parsed for.
    #[must_use]
    pub fn canonical(&self) -> &str {
        &self.canonical
    }

    /// Returns the canonical string in the allocation every clone of this
    /// lookup shares.
    #[must_use]
    pub fn shared_canonical(&self) -> Arc<str> {
        Arc::clone(&self.canonical)
    }

    /// Consumes the lookup and returns its canonical string as an owned copy.
    ///
    /// Use [`Self::shared_canonical`] to keep the string without copying it.
    #[must_use]
    pub fn into_canonical(self) -> String {
        self.canonical.as_ref().to_owned()
    }
}

/// Why [`parse_post_quantum_lookup`] refused a string.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum PostQuantumLookupError {
    /// The string is longer than [`POST_QUANTUM_LOOKUP_MAX_LEN`].
    #[error(
        "lookup string is {length} bytes, longer than the maximum of \
         {POST_QUANTUM_LOOKUP_MAX_LEN}"
    )]
    TooLong {
        /// Length of the refused string in bytes.
        length: usize,
    },
    /// The string mixes upper- and lowercase characters.
    #[error("lookup string mixes upper- and lowercase characters")]
    MixedCase,
    /// The Bech32m padding bits are non-zero, or there are more than four.
    #[error("lookup string has invalid Bech32m padding bits")]
    InvalidPadding,
    /// The string is not a valid Unified Address.
    #[error("lookup string is not a valid Unified Address: {reason}")]
    InvalidAddress {
        /// The decoder's description of the failure.
        reason: String,
    },
    /// The string is a Unified Address for a different network.
    #[error("lookup string is for {found:?}, not the server network {expected:?}")]
    WrongNetwork {
        /// Network the caller expected.
        expected: Network,
        /// Network the string encodes.
        found: Network,
    },
    /// The string is a Revision 0 address or a Revision 2 `zu` address, not a
    /// Revision 2 `tu` address.
    #[error("lookup string is not a ZIP 316 Revision 2 transparent-including (`tu`) address")]
    NotTransparentRevision2,
    /// The address holds no post-quantum receiver.
    #[error("lookup string holds no post-quantum receiver")]
    NoPostQuantumReceiver,
    /// The address holds a receiver that may not sit beside a post-quantum
    /// receiver in a lookup string: P2PKH, P2SH, Sapling, Orchard, or an
    /// unrecognized data receiver.
    #[error("receiver typecode {typecode:#04x} is not permitted beside a post-quantum receiver")]
    NotPermittedBesidePostQuantum {
        /// Typecode of the refused receiver.
        typecode: u32,
    },
}

/// Returns true when `text` carries a transparent-including Unified Address
/// prefix (`tu1`, `tutest1`, or `turegtest1`, in either case).
///
/// Request surfaces use it to route text to [`parse_post_quantum_lookup`]
/// rather than to a `Base58Check` address decoder. It reads at most the first
/// ten bytes, so it costs the same for text of any length, and it does not
/// validate the rest of the string.
#[must_use]
pub fn has_post_quantum_lookup_prefix(text: &str) -> bool {
    let text = text.as_bytes();
    NETWORKS.iter().any(|network| {
        let hrp = transparent_including_hrp(*network).as_bytes();
        text.get(hrp.len()) == Some(&b'1')
            && text
                .get(..hrp.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(hrp))
    })
}

/// Parses a lookup string for `network`.
///
/// It accepts exactly these strings:
///
/// - The address is a [ZIP 316] Revision 2 `tu` address for `network`.
/// - It holds one post-quantum receiver: typecode `0x04`, holding a scheme byte
///   and the 32-byte commitment to the spending script that a post-quantum
///   output stores. The typecode implies output format 0, the only format
///   defined. No other data receiver may sit beside it: P2PKH (`0x00`),
///   P2SH (`0x01`), Sapling (`0x02`), Orchard (`0x03`), and unrecognized data
///   receivers are refused. Valid metadata items (such as Address Expiry) are
///   accepted and omitted from [`PostQuantumLookup::canonical`].
/// - Address Expiry items are parsed and ignored, because an expired address
///   can still hold coins. Unknown SHOULD-understand metadata is ignored and
///   unknown MUST-understand metadata refuses the string, as ZIP 316 requires.
/// - The string is all lowercase or all uppercase, its Bech32m padding bits are
///   zero ([BIP 350]), and it is at most [`POST_QUANTUM_LOOKUP_MAX_LEN`] bytes.
///   It has no leading or trailing whitespace.
///
/// Every spelling of one key has one canonical string: lowercase, holding the
/// post-quantum receiver alone, without metadata. Zinder names a key by that
/// string in responses and in requests it forwards to a node.
///
/// [ZIP 316]: https://zips.z.cash/zip-0316
/// [BIP 350]: https://github.com/bitcoin/bips/blob/master/bip-0350.mediawiki
///
/// # Errors
///
/// Returns a [`PostQuantumLookupError`] naming the rule the string breaks.
pub fn parse_post_quantum_lookup(
    text: &str,
    network: Network,
) -> Result<PostQuantumLookup, PostQuantumLookupError> {
    if text.len() > POST_QUANTUM_LOOKUP_MAX_LEN {
        return Err(PostQuantumLookupError::TooLong { length: text.len() });
    }
    let checked = CheckedHrpstring::new::<Bech32mZip316>(text).map_err(|error| {
        if matches!(
            error,
            CheckedHrpstringError::Parse(UncheckedHrpstringError::Char(CharError::MixedCase))
        ) {
            PostQuantumLookupError::MixedCase
        } else {
            PostQuantumLookupError::InvalidAddress {
                reason: error.to_string(),
            }
        }
    })?;
    let hrp = checked.hrp().to_lowercase();
    let (found, transparent_including) =
        decode_unified_hrp(&hrp).ok_or_else(|| PostQuantumLookupError::InvalidAddress {
            reason: format!("unknown Unified Address prefix `{hrp}`"),
        })?;
    if found != network {
        return Err(PostQuantumLookupError::WrongNetwork {
            expected: network,
            found,
        });
    }
    if !transparent_including {
        return Err(PostQuantumLookupError::NotTransparentRevision2);
    }
    // `UnifiedAddress::decode` in `zcash_address` 0.15.0 validates padding bits,
    // and retaining this check preserves the distinct `InvalidPadding` error
    // variant.
    checked
        .validate_segwit_padding()
        .map_err(|_| PostQuantumLookupError::InvalidPadding)?;

    // The container decoder enforces item order and uniqueness, the Address
    // Expiry encodings, the MUST-understand rule, and the F4Jumble padding, and
    // accepts all-uppercase Bech32m strings directly.
    let (_, _, address) = UnifiedAddress::decode(text).map_err(|error| {
        if let ParseError::NotPermittedBesidePqP2sh(typecode) = &error {
            PostQuantumLookupError::NotPermittedBesidePostQuantum {
                typecode: u32::from(*typecode),
            }
        } else {
            PostQuantumLookupError::InvalidAddress {
                reason: error.to_string(),
            }
        }
    })?;
    let receiver = post_quantum_receiver(&address)?;

    // With zero padding bits and canonical `CompactSize` items, a string with
    // no other item is the only encoding of its receiver.
    let canonical = if receiver.alone {
        text.to_ascii_lowercase()
    } else {
        encode_post_quantum_lookup(network, receiver.scheme, &receiver.commitment)
    };
    let PostQuantumReceiver {
        scheme, commitment, ..
    } = receiver;
    Ok(PostQuantumLookup {
        scheme,
        commitment,
        canonical: canonical.into(),
    })
}

/// Encodes the canonical lookup string for the post-quantum key with
/// `scheme` and `commitment` on `network`.
#[must_use]
pub fn encode_post_quantum_lookup(network: Network, scheme: u8, commitment: &[u8; 32]) -> String {
    let hrp_text = transparent_including_hrp(network);
    let mut message = [0_u8; JUMBLED_LEN];
    let (raw_item, padding) = message.split_at_mut(RAW_ITEM_LEN);
    let (header, receiver) = raw_item.split_at_mut(2);
    header.copy_from_slice(&[post_quantum_receiver_typecode_byte(), RECEIVER_LEN_BYTE]);
    let (scheme_byte, commitment_bytes) = receiver.split_at_mut(1);
    scheme_byte.copy_from_slice(&[scheme]);
    commitment_bytes.copy_from_slice(commitment);
    for (slot, byte) in padding.iter_mut().zip(hrp_text.bytes()) {
        *slot = byte;
    }
    // F4Jumble refuses only lengths outside `VALID_LENGTH`, which the
    // compile-time assertion on `JUMBLED_LEN` rules out.
    let jumbled = f4jumble::f4jumble_mut(&mut message);
    debug_assert!(jumbled.is_ok(), "JUMBLED_LEN is a valid F4Jumble length");
    let hrp = Hrp::parse_unchecked(hrp_text);
    message
        .iter()
        .copied()
        .bytes_to_fes()
        .with_checksum::<Bech32mZip316>(&hrp)
        .chars()
        .collect()
}

/// One-byte `CompactSize` encoding of the provisional post-quantum receiver
/// typecode, sourced from `zcash_address`.
fn post_quantum_receiver_typecode_byte() -> u8 {
    let typecode = Typecode::PQ_P2SH.typecode_value();
    debug_assert!(u8::try_from(typecode).is_ok() && typecode < 0xfd);
    #[allow(
        clippy::cast_possible_truncation,
        reason = "Typecode::PQ_P2SH is provisional typecode 0x04, below 0xfd"
    )]
    {
        typecode as u8
    }
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "the receiver length is a constant below 0xfd"
)]
const RECEIVER_LEN_BYTE: u8 = RECEIVER_LEN as u8;

const NETWORKS: [Network; 3] = [
    Network::ZcashMainnet,
    Network::ZcashTestnet,
    Network::ZcashRegtest,
];

/// Revision 2 transparent-including Unified Address prefix for `network`.
const fn transparent_including_hrp(network: Network) -> &'static str {
    match network {
        Network::ZcashMainnet => mainnet::HRP_UNIFIED_ADDRESS_R2_TI,
        Network::ZcashTestnet => testnet::HRP_UNIFIED_ADDRESS_R2_TI,
        Network::ZcashRegtest => regtest::HRP_UNIFIED_ADDRESS_R2_TI,
    }
}

/// Unified Address prefixes for `network` that are not transparent-including:
/// Revision 0 and Revision 2 `zu`.
const fn other_unified_hrps(network: Network) -> [&'static str; 2] {
    match network {
        Network::ZcashMainnet => [
            mainnet::HRP_UNIFIED_ADDRESS,
            mainnet::HRP_UNIFIED_ADDRESS_R2,
        ],
        Network::ZcashTestnet => [
            testnet::HRP_UNIFIED_ADDRESS,
            testnet::HRP_UNIFIED_ADDRESS_R2,
        ],
        Network::ZcashRegtest => [
            regtest::HRP_UNIFIED_ADDRESS,
            regtest::HRP_UNIFIED_ADDRESS_R2,
        ],
    }
}

/// Network a lowercase Unified Address prefix names, and whether it is the
/// transparent-including Revision 2 prefix.
fn decode_unified_hrp(hrp: &str) -> Option<(Network, bool)> {
    NETWORKS.into_iter().find_map(|network| {
        if hrp == transparent_including_hrp(network) {
            Some((network, true))
        } else if other_unified_hrps(network).contains(&hrp) {
            Some((network, false))
        } else {
            None
        }
    })
}

/// The post-quantum receiver an address holds.
struct PostQuantumReceiver {
    scheme: u8,
    commitment: [u8; 32],
    /// Whether the receiver is the address's only item.
    alone: bool,
}

/// The address's single post-quantum receiver.
///
/// The container decoder already refuses repeated typecodes and P2PKH, P2SH, or
/// Sapling receivers beside `0x04`. This check also enforces the strict
/// single-receiver rule for lookup strings, refusing companion Orchard or
/// unrecognized data receivers while still permitting metadata items.
fn post_quantum_receiver(
    address: &UnifiedAddress,
) -> Result<PostQuantumReceiver, PostQuantumLookupError> {
    let mut found_receiver = None;
    let mut companion_typecode = None;
    for address_item in address.items_as_parsed() {
        match address_item {
            Uitem::Data(Receiver::PqP2sh(receiver)) => {
                found_receiver = Some(receiver);
            }
            Uitem::Data(other) if companion_typecode.is_none() => {
                companion_typecode = Some(match other {
                    Receiver::P2pkh(_) => 0x00,
                    Receiver::P2sh(_) => 0x01,
                    Receiver::Sapling(_) => 0x02,
                    Receiver::Orchard(_) => 0x03,
                    Receiver::Unknown { typecode, .. } => *typecode,
                    Receiver::PqP2sh(_) => POST_QUANTUM_RECEIVER_TYPECODE,
                });
            }
            Uitem::Data(_) | Uitem::Metadata(_) => {}
        }
    }
    let receiver = found_receiver.ok_or(PostQuantumLookupError::NoPostQuantumReceiver)?;
    if let Some(typecode) = companion_typecode {
        return Err(PostQuantumLookupError::NotPermittedBesidePostQuantum { typecode });
    }
    Ok(PostQuantumReceiver {
        scheme: receiver.scheme().to_u8(),
        commitment: *receiver.commitment(),
        alone: address.items_as_parsed().len() == 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_strings_round_trip_on_every_network() -> Result<(), PostQuantumLookupError> {
        for network in NETWORKS {
            let canonical = encode_post_quantum_lookup(network, 1, &[7; 32]);
            assert!(has_post_quantum_lookup_prefix(&canonical));
            let lookup = parse_post_quantum_lookup(&canonical, network)?;
            assert_eq!(lookup.scheme(), 1);
            assert_eq!(lookup.commitment(), &[7; 32]);
            assert_eq!(lookup.canonical(), canonical);
            assert_eq!(
                lookup.lock_hash(),
                TransparentLockHash::of_post_quantum(0, 1, &[7; 32])
            );
            let uppercase = parse_post_quantum_lookup(&canonical.to_ascii_uppercase(), network)?;
            assert_eq!(uppercase.canonical(), canonical);
        }
        Ok(())
    }

    #[test]
    fn errors_name_the_rule() {
        let canonical = encode_post_quantum_lookup(Network::ZcashMainnet, 1, &[7; 32]);
        let oversized = "a".repeat(POST_QUANTUM_LOOKUP_MAX_LEN + 1);
        assert_eq!(
            parse_post_quantum_lookup(&oversized, Network::ZcashMainnet),
            Err(PostQuantumLookupError::TooLong {
                length: POST_QUANTUM_LOOKUP_MAX_LEN + 1
            })
        );
        let mut mixed = canonical.clone();
        mixed.replace_range(0..1, "T");
        assert_eq!(
            parse_post_quantum_lookup(&mixed, Network::ZcashMainnet),
            Err(PostQuantumLookupError::MixedCase)
        );
        assert_eq!(
            parse_post_quantum_lookup(&canonical, Network::ZcashTestnet),
            Err(PostQuantumLookupError::WrongNetwork {
                expected: Network::ZcashTestnet,
                found: Network::ZcashMainnet,
            })
        );
        assert!(matches!(
            parse_post_quantum_lookup("t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs", Network::ZcashMainnet),
            Err(PostQuantumLookupError::InvalidAddress { .. })
        ));
    }

    /// Encodes raw items, each a `CompactSize` typecode, length, and data, as
    /// a `tu` address on `network`.
    fn encode_raw_items(network: Network, items: &[u8]) -> Result<String, f4jumble::Error> {
        let hrp_text = transparent_including_hrp(network);
        let mut padding = [0_u8; PADDING_LEN];
        for (slot, byte) in padding.iter_mut().zip(hrp_text.bytes()) {
            *slot = byte;
        }
        let mut message = [items, &padding].concat();
        f4jumble::f4jumble_mut(&mut message)?;
        Ok(message
            .iter()
            .copied()
            .bytes_to_fes()
            .with_checksum::<Bech32mZip316>(&Hrp::parse_unchecked(hrp_text))
            .chars()
            .collect())
    }

    /// A lookup string exactly as long as the bound decodes, and one a
    /// character longer is refused for its length. Unknown SHOULD-understand
    /// metadata (typecode `0xc0`) pads each string to its length.
    #[test]
    fn the_length_bound_admits_a_string_of_exactly_that_length()
    -> Result<(), Box<dyn std::error::Error>> {
        let commitment = [7; 32];
        let padded = |metadata_len: u8| {
            let receiver = [post_quantum_receiver_typecode_byte(), RECEIVER_LEN_BYTE, 1];
            let metadata = [0xc0, metadata_len];
            let filler = vec![0x5a; usize::from(metadata_len)];
            encode_raw_items(
                Network::ZcashMainnet,
                &[&receiver[..], &commitment, &metadata, &filler].concat(),
            )
        };
        let at_bound = padded(101)?;
        assert_eq!(at_bound.len(), POST_QUANTUM_LOOKUP_MAX_LEN);
        assert_eq!(
            parse_post_quantum_lookup(&at_bound, Network::ZcashMainnet)?.canonical(),
            encode_post_quantum_lookup(Network::ZcashMainnet, 1, &commitment)
        );
        let past_bound = padded(102)?;
        assert_eq!(past_bound.len(), POST_QUANTUM_LOOKUP_MAX_LEN + 1);
        assert_eq!(
            parse_post_quantum_lookup(&past_bound, Network::ZcashMainnet),
            Err(PostQuantumLookupError::TooLong {
                length: POST_QUANTUM_LOOKUP_MAX_LEN + 1
            })
        );
        Ok(())
    }

    /// Raw post-quantum receiver item with scheme 1 and `commitment`.
    fn raw_post_quantum_item(commitment: &[u8; 32]) -> Vec<u8> {
        [
            &[post_quantum_receiver_typecode_byte(), RECEIVER_LEN_BYTE, 1][..],
            commitment,
        ]
        .concat()
    }

    /// Companion Orchard and unrecognized data receivers beside a post-quantum
    /// receiver are refused under the strict single-receiver lookup rule.
    #[test]
    fn companion_orchard_and_unrecognized_receivers_are_refused()
    -> Result<(), Box<dyn std::error::Error>> {
        let commitment = [7; 32];
        let post_quantum = raw_post_quantum_item(&commitment);
        let orchard = [&[0x03, 43][..], &[9; 43]].concat();
        // CompactSize typecodes: 0x05 and 0xbf bound the one-byte data range,
        // and 0xfd is the first data typecode past the metadata range.
        for (unknown, expected_unknown_typecode) in [
            (&[0x05, 2, 0xaa, 0xbb][..], 0x05),
            (&[0xbf, 1, 0xaa][..], 0xbf),
            (&[0xfd, 0xfd, 0x00, 1, 0xaa][..], 0xfd),
        ] {
            let pq_and_unknown = encode_raw_items(
                Network::ZcashMainnet,
                &[&post_quantum[..], unknown].concat(),
            )?;
            assert_eq!(
                parse_post_quantum_lookup(&pq_and_unknown, Network::ZcashMainnet),
                Err(PostQuantumLookupError::NotPermittedBesidePostQuantum {
                    typecode: expected_unknown_typecode,
                }),
                "{pq_and_unknown}"
            );

            let orchard_pq_and_unknown = encode_raw_items(
                Network::ZcashMainnet,
                &[&orchard[..], &post_quantum, unknown].concat(),
            )?;
            assert_eq!(
                parse_post_quantum_lookup(&orchard_pq_and_unknown, Network::ZcashMainnet),
                Err(PostQuantumLookupError::NotPermittedBesidePostQuantum { typecode: 0x03 }),
                "{orchard_pq_and_unknown}"
            );
        }
        Ok(())
    }

    /// An unrecognized receiver does not hide a P2PKH, P2SH, or Sapling
    /// receiver beside the post-quantum receiver.
    #[test]
    fn unrecognized_receivers_do_not_hide_a_refused_receiver()
    -> Result<(), Box<dyn std::error::Error>> {
        let post_quantum = raw_post_quantum_item(&[7; 32]);
        let unknown = [0x05, 2, 0xaa, 0xbb];
        for (refused, typecode) in [
            ([&[0x00, 20][..], &[1; 20]].concat(), 0x00),
            ([&[0x01, 20][..], &[1; 20]].concat(), 0x01),
            ([&[0x02, 43][..], &[1; 43]].concat(), 0x02),
        ] {
            let address = encode_raw_items(
                Network::ZcashMainnet,
                &[&refused[..], &post_quantum, &unknown].concat(),
            )?;
            assert_eq!(
                parse_post_quantum_lookup(&address, Network::ZcashMainnet),
                Err(PostQuantumLookupError::NotPermittedBesidePostQuantum { typecode })
            );
        }
        Ok(())
    }

    #[test]
    fn typecode_matches_upstream_pq_p2sh() {
        assert_eq!(
            POST_QUANTUM_RECEIVER_TYPECODE,
            Typecode::PQ_P2SH.typecode_value()
        );
        assert_eq!(
            u32::from(post_quantum_receiver_typecode_byte()),
            Typecode::PQ_P2SH.typecode_value()
        );
    }

    #[test]
    fn uppercase_with_metadata_and_invalid_padding_behave_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let commitment = [7; 32];
        let canonical = encode_post_quantum_lookup(Network::ZcashMainnet, 1, &commitment);
        let with_metadata = encode_raw_items(
            Network::ZcashMainnet,
            &[
                &raw_post_quantum_item(&commitment),
                &[0xc0, 2, 0xaa, 0xbb][..],
            ]
            .concat(),
        )?;
        let uppercase =
            parse_post_quantum_lookup(&with_metadata.to_ascii_uppercase(), Network::ZcashMainnet)?;
        assert_eq!(uppercase.canonical(), canonical);

        // Flip a trailing Bech32m padding bit on an otherwise valid encoding.
        let hrp_text = transparent_including_hrp(Network::ZcashMainnet);
        let mut padding = [0_u8; PADDING_LEN];
        for (slot, byte) in padding.iter_mut().zip(hrp_text.bytes()) {
            *slot = byte;
        }
        let mut message = [&raw_post_quantum_item(&commitment)[..], &padding].concat();
        f4jumble::f4jumble_mut(&mut message)?;
        let mut fes: Vec<bech32::Fe32> = message.iter().copied().bytes_to_fes().collect();
        if let Some(last) = fes.last_mut() {
            *last = bech32::Fe32::try_from(last.to_u8() ^ 1)
                .map_err(|error| format!("flipped Fe32 out of range: {error:?}"))?;
        }
        let bad_padding: String = fes
            .into_iter()
            .with_checksum::<Bech32mZip316>(&Hrp::parse_unchecked(hrp_text))
            .chars()
            .collect();
        assert_eq!(
            parse_post_quantum_lookup(&bad_padding, Network::ZcashMainnet),
            Err(PostQuantumLookupError::InvalidPadding)
        );
        Ok(())
    }

    #[test]
    fn only_transparent_including_prefixes_route_to_the_parser() {
        for text in ["tu1abc", "TUTEST1ABC", "turegtest1x", "Tu1", "tuRegTest1"] {
            assert!(has_post_quantum_lookup_prefix(text), "{text}");
        }
        for text in [
            "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs",
            "u1abc",
            "zu1abc",
            "tex1abc",
            "tpq1abc",
            "tu",
            "tutest",
            "turegtest",
            "tux1abc",
            "tutest2abc",
            " tu1abc",
            "",
        ] {
            assert!(!has_post_quantum_lookup_prefix(text), "{text}");
        }
    }
}
