//! Post-quantum lookup strings against the shared lookup vectors.
//!
//! Upstream `zcash_address` 0.15.0 (`zcash/librustzcash`) no longer ships a
//! standalone `pq_ua_lookup_vectors.json` file. In the shared copy,
//! `test-vectors/pq_ua_lookup_vectors.json`, the original
//! 74 address strings were written by an independent encoder from the
//! specifications (not by this crate), and the 11 added strings its
//! description names were generated directly from ZIP 316 / Bech32m rules. Each case's `ua_valid` verdict is derived per
//! `zcash_address::unified::Address::decode` (0.15.0) on the exact string, with
//! the expected network (unlike `ZcashAddress::from_str`, which trims
//! whitespace and does not enforce an expected network on decode). Each case's
//! `lookup_eligible` verdict follows `lightwallet-protocol` v0.7.0 /
//! [zcash/zips#1530]'s strict single-receiver lookup rule: a lookup string
//! contains only a single post-quantum receiver (`0x04`) plus valid metadata,
//! and companion Orchard or unrecognized data receivers are refused alongside
//! P2PKH, P2SH, and Sapling receivers.
//!
//! These tests exercise both `ua_valid` (via
//! `zcash_address::unified::Address::decode` on `zcash_address` 0.15.0) and
//! `lookup_eligible` across all 85 cases.
//!
//! [zcash/zips#1530]: https://github.com/zcash/zips/pull/1530

use eyre::{Result, eyre};
use serde_json::Value;
use zcash_address::unified::{Address as UnifiedAddress, Encoding as _};
use zcash_protocol::consensus::NetworkType;
use zinder_core::wire::{
    POST_QUANTUM_LOOKUP_FORMAT, POST_QUANTUM_LOOKUP_MAX_LEN, PostQuantumLookupError,
    encode_post_quantum_lookup, parse_post_quantum_lookup,
};
use zinder_core::{Network, TransparentLockHash};

const VECTORS_JSON: &str = include_str!("../../../../test-vectors/pq_ua_lookup_vectors.json");

fn vectors() -> Result<Value> {
    Ok(serde_json::from_str(VECTORS_JSON)?)
}

fn network(name: &str) -> Result<Network> {
    match name {
        "main" => Ok(Network::ZcashMainnet),
        "test" => Ok(Network::ZcashTestnet),
        "regtest" => Ok(Network::ZcashRegtest),
        other => Err(eyre!("unknown vector network {other}")),
    }
}

fn text<'a>(case: &'a Value, field: &str) -> Result<&'a str> {
    case[field]
        .as_str()
        .ok_or_else(|| eyre!("vector field {field} is not a string"))
}

fn number(case: &Value, field: &str) -> Result<u64> {
    case[field]
        .as_u64()
        .ok_or_else(|| eyre!("vector field {field} is not a number"))
}

#[test]
fn max_length_matches_the_vectors() -> Result<()> {
    let max_length = number(&vectors()?, "max_lookup_length")?;
    assert_eq!(usize::try_from(max_length)?, POST_QUANTUM_LOOKUP_MAX_LEN);
    Ok(())
}

#[test]
fn lookup_matches_every_shared_vector() -> Result<()> {
    let vectors = vectors()?;
    let cases = vectors["cases"]
        .as_array()
        .ok_or_else(|| eyre!("cases is not an array"))?;
    assert_eq!(cases.len(), 85);
    for case in cases {
        let name = text(case, "name")?;
        let network = network(text(case, "network")?)?;
        let address = text(case, "address")?;
        let expected_ua_valid = case["ua_valid"]
            .as_bool()
            .ok_or_else(|| eyre!("{name}: ua_valid is not a bool"))?;
        let expected_network_type = match network {
            Network::ZcashMainnet => NetworkType::Main,
            Network::ZcashTestnet => NetworkType::Test,
            Network::ZcashRegtest => NetworkType::Regtest,
            other => return Err(eyre!("unsupported network {other:?}")),
        };
        let ua_decoded = UnifiedAddress::decode(address);
        let actual_ua_valid = matches!(
            &ua_decoded,
            Ok((decoded_network, _, _)) if *decoded_network == expected_network_type
        );
        assert_eq!(
            actual_ua_valid, expected_ua_valid,
            "{name} ({network:?}): ua_valid is {expected_ua_valid}, UnifiedAddress::decode gave {ua_decoded:?}"
        );
        let eligible = case["lookup_eligible"]
            .as_bool()
            .ok_or_else(|| eyre!("{name}: lookup_eligible is not a bool"))?;
        let parsed = parse_post_quantum_lookup(address, network);
        assert_eq!(
            parsed.is_ok(),
            eligible,
            "{name} ({network:?}): lookup_eligible is {eligible}, parse gave {parsed:?}"
        );
        let Ok(lookup) = parsed else {
            continue;
        };
        assert_eq!(lookup.canonical(), text(case, "canonical")?, "{name}");
        assert_eq!(
            u64::from(lookup.format()),
            number(case, "format")?,
            "{name}"
        );
        assert_eq!(
            u64::from(lookup.scheme()),
            number(case, "scheme")?,
            "{name}"
        );
        assert_eq!(
            hex::encode(lookup.commitment()),
            text(case, "commitment_hex")?,
            "{name}"
        );
        assert_eq!(
            lookup.lock_hash(),
            TransparentLockHash::of_post_quantum(
                POST_QUANTUM_LOOKUP_FORMAT,
                lookup.scheme(),
                lookup.commitment()
            ),
            "{name}"
        );
        let canonical = encode_post_quantum_lookup(network, lookup.scheme(), lookup.commitment());
        assert_eq!(canonical, lookup.canonical(), "{name}");
        assert_eq!(
            parse_post_quantum_lookup(&canonical, network)?.canonical(),
            canonical,
            "{name}: the canonical string is its own canonical form"
        );
    }
    Ok(())
}

#[test]
fn probe_strings_encode_the_zero_commitment() -> Result<()> {
    let vectors = vectors()?;
    for (name, network) in [
        ("main", Network::ZcashMainnet),
        ("test", Network::ZcashTestnet),
        ("regtest", Network::ZcashRegtest),
    ] {
        assert_eq!(
            encode_post_quantum_lookup(network, 1, &[0; 32]),
            text(&vectors["probe"], name)?
        );
    }
    Ok(())
}

#[test]
fn refusals_name_the_rule_the_string_breaks() -> Result<()> {
    let vectors = vectors()?;
    let cases = vectors["cases"]
        .as_array()
        .ok_or_else(|| eyre!("cases is not an array"))?;
    let refusal = |wanted: &str| -> Result<PostQuantumLookupError> {
        let case = cases
            .iter()
            .find(|case| case["name"] == wanted && case["network"] == "main")
            .ok_or_else(|| eyre!("no vector {wanted}"))?;
        parse_post_quantum_lookup(text(case, "address")?, Network::ZcashMainnet)
            .err()
            .ok_or_else(|| eyre!("{wanted} parsed"))
    };
    for invalid_padding in ["nonzero_padding_bits", "excess_padding_bits"] {
        assert_eq!(
            refusal(invalid_padding)?,
            PostQuantumLookupError::InvalidPadding,
            "{invalid_padding}"
        );
    }
    assert_eq!(refusal("mixed_case")?, PostQuantumLookupError::MixedCase);
    for not_tu_r2 in [
        "pq_in_zu",
        "pq_only_revision_0",
        "pq_and_unknown_receiver_revision_0",
    ] {
        assert_eq!(
            refusal(not_tu_r2)?,
            PostQuantumLookupError::NotTransparentRevision2,
            "{not_tu_r2}"
        );
    }
    for (vector_name, typecode) in [
        ("pq_and_p2pkh", 0x00),
        ("pq_and_p2sh", 0x01),
        ("pq_and_sapling", 0x02),
        ("p2pkh_orchard_and_pq", 0x00),
        ("orchard_and_pq", 0x03),
        ("orchard_and_pq_with_metadata", 0x03),
        ("pq_and_unknown_receiver", 0x05),
        ("orchard_pq_and_unknown_receiver", 0x03),
    ] {
        assert_eq!(
            refusal(vector_name)?,
            PostQuantumLookupError::NotPermittedBesidePostQuantum { typecode },
            "{vector_name}"
        );
    }
    for no_post_quantum_receiver in ["unknown_receiver_only", "p2pkh_only"] {
        assert_eq!(
            refusal(no_post_quantum_receiver)?,
            PostQuantumLookupError::NoPostQuantumReceiver,
            "{no_post_quantum_receiver}"
        );
    }
    assert!(matches!(
        refusal("pq_receiver_32_bytes_bare_commitment")?,
        PostQuantumLookupError::InvalidAddress { .. }
    ));
    assert_eq!(
        refusal("pq_over_length_cap")?,
        PostQuantumLookupError::TooLong { length: 414 }
    );
    assert!(matches!(
        refusal("pq_wrong_network")?,
        PostQuantumLookupError::WrongNetwork {
            expected: Network::ZcashMainnet,
            ..
        }
    ));
    assert!(matches!(
        refusal("unknown_must_understand_metadata")?,
        PostQuantumLookupError::InvalidAddress { .. }
    ));
    Ok(())
}

#[test]
fn boundary_refusals_name_the_rule_on_each_network() -> Result<()> {
    let vectors = vectors()?;
    let cases = vectors["cases"]
        .as_array()
        .ok_or_else(|| eyre!("cases is not an array"))?;
    let refusal = |wanted: &str, label: &str, network| -> Result<PostQuantumLookupError> {
        let case = cases
            .iter()
            .find(|case| case["name"] == wanted && case["network"] == label)
            .ok_or_else(|| eyre!("no {label} vector {wanted}"))?;
        parse_post_quantum_lookup(text(case, "address")?, network)
            .err()
            .ok_or_else(|| eyre!("{label} {wanted} parsed"))
    };
    // Bech32m has no valid 257-character string under the Regtest prefix.
    for (label, network, length) in [
        ("main", Network::ZcashMainnet, 257),
        ("test", Network::ZcashTestnet, 257),
        ("regtest", Network::ZcashRegtest, 258),
    ] {
        assert_eq!(
            refusal("pq_just_over_length_cap", label, network)?,
            PostQuantumLookupError::TooLong { length },
            "{label}"
        );
    }
    assert_eq!(
        refusal("pq_testnet_prefix", "regtest", Network::ZcashRegtest)?,
        PostQuantumLookupError::WrongNetwork {
            expected: Network::ZcashRegtest,
            found: Network::ZcashTestnet,
        }
    );
    for malformed_metadata in ["unknown_must_understand_metadata", "expiry_height_3_bytes"] {
        assert!(
            matches!(
                refusal(malformed_metadata, "regtest", Network::ZcashRegtest)?,
                PostQuantumLookupError::InvalidAddress { .. }
            ),
            "{malformed_metadata}"
        );
    }
    Ok(())
}
