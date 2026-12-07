//! Transparent addresses and post-quantum lookup strings in requests.
//!
//! Wallet-facing read surfaces accept transparent addresses parsed by
//! [`zebra_chain::transparent::Address`] and must reject inputs that target a
//! different network than the one the deployment indexes. The check is a
//! pure mapping from `zebra-chain`'s [`ZebraNetworkKind`] to Zinder's
//! [`Network`]; both `zinder-query` and `zinder-compat-lightwalletd` import
//! it instead of carrying their own copies.
//!
//! [`parse_transparent_receiver`] is the one entry point for text that may
//! also name a post-quantum key, so every surface routes a lookup string the
//! same way.

use zebra_chain::parameters::NetworkKind as ZebraNetworkKind;
use zebra_chain::transparent::Address as ZebraTransparentAddress;
use zinder_core::wire::{
    PostQuantumLookup, PostQuantumLookupError, TRANSPARENT_ADDRESS_TEXT_MAX_LEN,
    TransparentAddressTextError, TransparentAddressTextKind, parse_post_quantum_lookup,
    transparent_address_text_kind,
};
use zinder_core::{Network, TransparentLock, TransparentLockHash};

/// Longest transparent-address text [`parse_transparent_address`] decodes:
/// [`zinder_core::wire::TRANSPARENT_ADDRESS_TEXT_MAX_LEN`], the bound every
/// client and server shares.
pub const MAX_TRANSPARENT_ADDRESS_TEXT_BYTES: usize = TRANSPARENT_ADDRESS_TEXT_MAX_LEN;

/// Why [`parse_transparent_address`] refused its input.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TransparentAddressParseError {
    /// The text is longer than any valid transparent-address encoding.
    #[error(
        "transparent address is {length} bytes, longer than any valid encoding \
         ({MAX_TRANSPARENT_ADDRESS_TEXT_BYTES} bytes)"
    )]
    TooLong {
        /// Length of the refused text in bytes.
        length: usize,
    },
    /// The text is not a valid transparent-address encoding.
    #[error("transparent address could not be parsed: {reason}")]
    Invalid {
        /// The decoder's description of the failure.
        reason: String,
    },
}

/// Parses transparent-address text from a request.
///
/// Every request surface parses through this function. Base58 decoding is
/// quadratic in the input length, so text longer than
/// [`MAX_TRANSPARENT_ADDRESS_TEXT_BYTES`] is refused before decoding.
///
/// # Errors
///
/// Returns [`TransparentAddressParseError::TooLong`] for oversized text and
/// [`TransparentAddressParseError::Invalid`] for text that does not decode.
pub fn parse_transparent_address(
    text: &str,
) -> Result<ZebraTransparentAddress, TransparentAddressParseError> {
    if text.len() > MAX_TRANSPARENT_ADDRESS_TEXT_BYTES {
        return Err(TransparentAddressParseError::TooLong { length: text.len() });
    }
    text.parse()
        .map_err(|source: zebra_chain::serialization::SerializationError| {
            TransparentAddressParseError::Invalid {
                reason: source.to_string(),
            }
        })
}

/// A transparent receiver a request names: an address locked by a script, or a
/// post-quantum key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TransparentReceiver {
    /// A P2PKH or P2SH address, whose outputs a script locks.
    Script(ZebraTransparentAddress),
    /// A post-quantum key, named by a ZIP 316 Revision 2 lookup string.
    PostQuantum(PostQuantumLookup),
}

impl TransparentReceiver {
    /// Lock hash of the outputs the receiver can spend, the key transparent
    /// address indexes use.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        match self {
            Self::Script(address) => {
                TransparentLockHash::of_script_pub_key(address.script().as_raw_bytes())
            }
            Self::PostQuantum(lookup) => lookup.lock_hash(),
        }
    }

    /// The `scriptPubKey` of a script receiver, or `None` for a post-quantum
    /// key, whose outputs have no script.
    #[must_use]
    pub fn script_pub_key(&self) -> Option<Vec<u8>> {
        match self {
            Self::Script(address) => Some(address.script().as_raw_bytes().to_vec()),
            Self::PostQuantum(_) => None,
        }
    }

    /// The lock of the outputs the receiver can spend.
    #[must_use]
    pub fn lock(&self) -> TransparentLock {
        match self {
            Self::Script(address) => TransparentLock::script(address.script().as_raw_bytes()),
            Self::PostQuantum(lookup) => TransparentLock::PostQuantum {
                format: lookup.format(),
                scheme: lookup.scheme(),
                commitment: *lookup.commitment(),
            },
        }
    }

    /// Canonical text of the receiver: the `Base58Check` address, or the
    /// lowercase lookup string without metadata.
    #[must_use]
    pub fn canonical_text(&self) -> String {
        match self {
            Self::Script(address) => address.to_string(),
            Self::PostQuantum(lookup) => lookup.canonical().to_owned(),
        }
    }

    /// Returns true for a post-quantum key.
    #[must_use]
    pub const fn is_post_quantum(&self) -> bool {
        matches!(self, Self::PostQuantum(_))
    }

    /// Returns true when the receiver is valid on `network`.
    pub(crate) fn matches_network(&self, network: Network) -> bool {
        match self {
            Self::Script(address) => {
                transparent_address_matches_network(address.network_kind(), network)
            }
            // The canonical string encodes the network it was parsed for.
            Self::PostQuantum(lookup) => {
                parse_post_quantum_lookup(lookup.canonical(), network).is_ok()
            }
        }
    }
}

impl From<ZebraTransparentAddress> for TransparentReceiver {
    fn from(address: ZebraTransparentAddress) -> Self {
        Self::Script(address)
    }
}

/// Why [`parse_transparent_receiver`] refused its input.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TransparentReceiverParseError {
    /// The text is not a transparent-address encoding.
    #[error(transparent)]
    Address(#[from] TransparentAddressParseError),
    /// The address or lookup string belongs to another network.
    #[error("transparent address network does not match server network")]
    WrongNetwork,
    /// The text is a ZIP 320 TEX address, which no output script pays.
    #[error("transparent address does not produce a receivable script")]
    NotReceivable,
    /// The text has a lookup-string prefix but is not a lookup string that
    /// names one post-quantum key.
    #[error(transparent)]
    PostQuantum(PostQuantumLookupError),
}

/// Parses the transparent receiver that request text names on `network`.
///
/// [`zinder_core::wire::transparent_address_text_kind`] first refuses text
/// with surrounding whitespace or longer than its kind allows, the check
/// `zinder_core::TransparentLockHash::of_address` shares. Text with a
/// transparent-including Unified Address prefix (`tu1`, `tutest1`,
/// `turegtest1`) must then be a lookup string naming one post-quantum key;
/// [`zinder_core::wire::parse_post_quantum_lookup`] states the rule. Any other
/// text must be a P2PKH or P2SH address that [`parse_transparent_address`]
/// decodes.
///
/// # Errors
///
/// Returns [`TransparentReceiverParseError`] for text that decodes to neither,
/// belongs to another network, or is a TEX address.
pub fn parse_transparent_receiver(
    text: &str,
    network: Network,
) -> Result<TransparentReceiver, TransparentReceiverParseError> {
    let kind = transparent_address_text_kind(text).map_err(|error| match error {
        TransparentAddressTextError::TooLong {
            kind: TransparentAddressTextKind::PostQuantumLookup,
            length,
        } => TransparentReceiverParseError::PostQuantum(PostQuantumLookupError::TooLong { length }),
        TransparentAddressTextError::TooLong {
            kind: TransparentAddressTextKind::Script,
            length,
        } => TransparentAddressParseError::TooLong { length }.into(),
        TransparentAddressTextError::SurroundingWhitespace => {
            TransparentAddressParseError::Invalid {
                reason: error.to_string(),
            }
            .into()
        }
    })?;
    if kind == TransparentAddressTextKind::PostQuantumLookup {
        return match parse_post_quantum_lookup(text, network) {
            Ok(lookup) => Ok(TransparentReceiver::PostQuantum(lookup)),
            Err(PostQuantumLookupError::WrongNetwork { .. }) => {
                Err(TransparentReceiverParseError::WrongNetwork)
            }
            Err(error) => Err(TransparentReceiverParseError::PostQuantum(error)),
        };
    }
    let address = parse_transparent_address(text)?;
    if !transparent_address_matches_network(address.network_kind(), network) {
        return Err(TransparentReceiverParseError::WrongNetwork);
    }
    if matches!(address, ZebraTransparentAddress::Tex { .. }) {
        return Err(TransparentReceiverParseError::NotReceivable);
    }
    Ok(TransparentReceiver::Script(address))
}

/// Returns true when `address_kind` is compatible with `network`.
///
/// Zinder distinguishes regtest from testnet (`ZcashRegtest` vs
/// `ZcashTestnet`) but Zebra collapses them: a `ZebraNetworkKind::Testnet`
/// address is valid on both Zinder testnet and regtest deployments. A
/// `ZebraNetworkKind::Regtest` address is only valid on Zinder regtest.
#[must_use]
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Network is non_exhaustive; future variants must fail closed against transparent address validation until they are explicitly handled"
)]
pub fn transparent_address_matches_network(
    address_kind: ZebraNetworkKind,
    network: Network,
) -> bool {
    match network {
        Network::ZcashMainnet => address_kind == ZebraNetworkKind::Mainnet,
        Network::ZcashTestnet => address_kind == ZebraNetworkKind::Testnet,
        Network::ZcashRegtest => matches!(
            address_kind,
            ZebraNetworkKind::Testnet | ZebraNetworkKind::Regtest
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_address_text_is_refused_before_decoding() {
        let oversized = "t".repeat(MAX_TRANSPARENT_ADDRESS_TEXT_BYTES + 1);
        assert_eq!(
            parse_transparent_address(&oversized),
            Err(TransparentAddressParseError::TooLong {
                length: MAX_TRANSPARENT_ADDRESS_TEXT_BYTES + 1
            })
        );
    }

    #[test]
    fn valid_address_text_parses_and_garbage_is_invalid() {
        let encoded =
            ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Mainnet, [7; 20])
                .to_string();
        assert!(parse_transparent_address(&encoded).is_ok());
        assert!(matches!(
            parse_transparent_address("t1notanaddress"),
            Err(TransparentAddressParseError::Invalid { .. })
        ));
    }

    #[test]
    fn mainnet_address_only_matches_mainnet_network() {
        assert!(transparent_address_matches_network(
            ZebraNetworkKind::Mainnet,
            Network::ZcashMainnet
        ));
        assert!(!transparent_address_matches_network(
            ZebraNetworkKind::Mainnet,
            Network::ZcashTestnet
        ));
        assert!(!transparent_address_matches_network(
            ZebraNetworkKind::Mainnet,
            Network::ZcashRegtest
        ));
    }

    #[test]
    fn testnet_address_matches_testnet_and_regtest_networks() {
        assert!(transparent_address_matches_network(
            ZebraNetworkKind::Testnet,
            Network::ZcashTestnet
        ));
        assert!(transparent_address_matches_network(
            ZebraNetworkKind::Testnet,
            Network::ZcashRegtest
        ));
        assert!(!transparent_address_matches_network(
            ZebraNetworkKind::Testnet,
            Network::ZcashMainnet
        ));
    }

    #[test]
    fn regtest_address_only_matches_regtest_network() {
        assert!(transparent_address_matches_network(
            ZebraNetworkKind::Regtest,
            Network::ZcashRegtest
        ));
        assert!(!transparent_address_matches_network(
            ZebraNetworkKind::Regtest,
            Network::ZcashTestnet
        ));
        assert!(!transparent_address_matches_network(
            ZebraNetworkKind::Regtest,
            Network::ZcashMainnet
        ));
    }
}
