//! Unit tests for the `ExplorerQuery.Search` classifier.
//!
//! Pinned by [ADR-0019](../../../../docs/adrs/0019-explorer-plane.md).
//! Every shielded input class must classify without any IO; the classifier
//! is intentionally a pure function so the privacy invariant is structural.

use eyre::{Result, eyre};
use zinder_core::Network;
use zinder_core::explorer_search::{
    SEARCH_QUERY_MAX_BYTES, SearchClassification, ShieldedReceiverKind,
    UnifiedAddressReceiverClassification, classify_search_input,
};
use zinder_core::wire::parse_post_quantum_lookup;

const MAINNET_P2PKH: &str = "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs";
const REGTEST_P2PKH: &str = "tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx";
const MAINNET_SAPLING: &str =
    "zs1z7rejlpsa98s2rrrfkwmaxu53e4ue0ulcrw0h4x5g8jl04tak0d3mm47vdtahatqrlkngh9slya";
const MAINNET_UNIFIED: &str = "u1pg2aaph7jp8rpf6yhsza25722sg5fcn3vaca6ze27hqjw7\
jvvhhuxkpcg0ge9xh6drsgdkda8qjq5chpehkcpxf87rnjryjqwymdheptpvnljqqrjqzjwkc2ma6hcq\
666kgwfytxwac8eyex6ndgr6ezte66706e3vaqrd25dzvzkc69kw0jgywtd0cmq52q5lkw6uh7hyvzjs\
e8ksx";

#[test]
fn numeric_query_classifies_as_block() {
    let candidates = classify_search_input("12345", Network::ZcashMainnet);
    assert!(matches!(
        candidates.first(),
        Some(SearchClassification::Block { height: 12_345 })
    ));
}

#[test]
fn numeric_overflow_falls_through_to_unclassified() {
    let candidates = classify_search_input("99999999999999999999", Network::ZcashMainnet);
    assert!(matches!(
        candidates.as_slice(),
        [SearchClassification::Unclassified { .. }]
    ));
}

#[test]
fn empty_query_classifies_as_unclassified() {
    let candidates = classify_search_input("   ", Network::ZcashMainnet);
    assert!(matches!(
        candidates.as_slice(),
        [SearchClassification::Unclassified { .. }]
    ));
}

#[test]
fn oversized_query_classifies_as_unclassified_without_decode() -> Result<()> {
    let oversized = "a".repeat(SEARCH_QUERY_MAX_BYTES + 1);
    let candidates = classify_search_input(&oversized, Network::ZcashMainnet);
    let Some(SearchClassification::Unclassified { hint }) = candidates.first() else {
        return Err(eyre!("expected Unclassified candidate"));
    };
    assert!(hint.contains("exceeds the per-request cap"));
    Ok(())
}

#[test]
fn hex_64_chars_classifies_as_hash_candidate() {
    let query = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let candidates = classify_search_input(query, Network::ZcashMainnet);
    assert!(matches!(
        candidates.first(),
        Some(SearchClassification::HashCandidate { .. })
    ));
}

#[test]
fn transparent_p2pkh_classifies_against_network() -> Result<()> {
    let candidates = classify_search_input(MAINNET_P2PKH, Network::ZcashMainnet);
    let Some(SearchClassification::TransparentAddress(classification)) = candidates
        .iter()
        .find(|candidate| matches!(candidate, SearchClassification::TransparentAddress(_)))
    else {
        return Err(eyre!("expected TransparentAddress arm"));
    };
    assert_eq!(classification.canonical_form, MAINNET_P2PKH);
    assert!(classification.is_p2pkh);
    Ok(())
}

#[test]
fn transparent_p2pkh_with_wrong_network_classifies_as_unclassified() -> Result<()> {
    let candidates = classify_search_input(MAINNET_P2PKH, Network::ZcashRegtest);
    let Some(SearchClassification::Unclassified { hint }) = candidates
        .iter()
        .find(|candidate| matches!(candidate, SearchClassification::Unclassified { .. }))
    else {
        return Err(eyre!("expected Unclassified candidate"));
    };
    assert!(hint.contains("different network"));
    Ok(())
}

#[test]
fn regtest_p2pkh_classifies_against_regtest() -> Result<()> {
    let candidates = classify_search_input(REGTEST_P2PKH, Network::ZcashRegtest);
    let Some(SearchClassification::TransparentAddress(classification)) = candidates
        .iter()
        .find(|candidate| matches!(candidate, SearchClassification::TransparentAddress(_)))
    else {
        return Err(eyre!("expected TransparentAddress arm"));
    };
    assert_eq!(classification.canonical_form, REGTEST_P2PKH);
    Ok(())
}

#[test]
fn sapling_classifies_as_shielded_address() -> Result<()> {
    let candidates = classify_search_input(MAINNET_SAPLING, Network::ZcashMainnet);
    let Some(SearchClassification::ShieldedAddress { canonical, network }) = candidates
        .iter()
        .find(|candidate| matches!(candidate, SearchClassification::ShieldedAddress { .. }))
    else {
        return Err(eyre!("expected ShieldedAddress arm"));
    };
    assert_eq!(canonical, MAINNET_SAPLING);
    assert_eq!(*network, Network::ZcashMainnet);
    Ok(())
}

#[test]
fn unified_address_decomposes_per_receiver() -> Result<()> {
    let stripped: String = MAINNET_UNIFIED
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    let candidates = classify_search_input(&stripped, Network::ZcashMainnet);
    let Some(SearchClassification::UnifiedAddress(unified_classification)) = candidates
        .iter()
        .find(|candidate| matches!(candidate, SearchClassification::UnifiedAddress(_)))
    else {
        return Err(eyre!("expected UnifiedAddress arm"));
    };
    assert_eq!(unified_classification.network, Network::ZcashMainnet);
    let has_transparent = unified_classification.receivers.iter().any(|receiver| {
        matches!(
            receiver,
            UnifiedAddressReceiverClassification::Transparent(_)
        )
    });
    let has_orchard = unified_classification.receivers.iter().any(|receiver| {
        matches!(
            receiver,
            UnifiedAddressReceiverClassification::Shielded {
                kind: ShieldedReceiverKind::Orchard,
            }
        )
    });
    assert!(
        has_transparent,
        "unified test vector exposes a transparent receiver",
    );
    assert!(
        has_orchard,
        "unified test vector exposes an Orchard receiver",
    );
    Ok(())
}

#[test]
fn viewing_key_prefix_classifies_as_viewing_key() {
    for prefix in [
        "uivk1abc",
        "uviewtest1xyz",
        "zxviews1foo",
        "uvf1abc",
        "uvi1abc",
        "uvftest1abc",
        "uvitest1abc",
        "uvfregtest1abc",
        "uviregtest1abc",
    ] {
        let candidates = classify_search_input(prefix, Network::ZcashMainnet);
        assert!(
            candidates
                .iter()
                .any(|candidate| matches!(candidate, SearchClassification::ViewingKey)),
            "expected ViewingKey arm for {prefix}",
        );
    }
}

#[test]
fn unknown_garbage_classifies_as_unclassified() {
    let candidates = classify_search_input("not-an-address-or-anything", Network::ZcashMainnet);
    assert!(matches!(
        candidates.as_slice(),
        [SearchClassification::Unclassified { .. }]
    ));
}

/// Shared post-quantum lookup vectors, as `post_quantum_lookup.rs` loads them.
const LOOKUP_VECTORS_JSON: &str =
    include_str!("../../../../test-vectors/pq_ua_lookup_vectors.json");

/// The address of the named regtest vector, and its canonical lookup string
/// when it is a lookup string.
fn regtest_lookup_vector(name: &str) -> Result<(String, Option<String>)> {
    let vectors: serde_json::Value = serde_json::from_str(LOOKUP_VECTORS_JSON)?;
    let case = vectors["cases"]
        .as_array()
        .ok_or_else(|| eyre!("cases is not an array"))?
        .iter()
        .find(|case| case["name"] == name && case["network"] == "regtest")
        .ok_or_else(|| eyre!("no regtest vector {name}"))?;
    let address = case["address"]
        .as_str()
        .ok_or_else(|| eyre!("{name}: address is not a string"))?;
    Ok((
        address.to_owned(),
        case["canonical"].as_str().map(str::to_owned),
    ))
}

/// A post-quantum lookup string is a transparent address candidate keyed by
/// the lock hash the address reads take, in any accepted spelling.
#[test]
fn post_quantum_lookup_string_classifies_as_a_transparent_address() -> Result<()> {
    let (_, canonical) = regtest_lookup_vector("pq_only")?;
    let canonical = canonical.ok_or_else(|| eyre!("pq_only is a lookup string"))?;
    for name in ["pq_only", "pq_only_uppercase", "pq_expiry_height"] {
        let (address, _) = regtest_lookup_vector(name)?;
        let lookup = parse_post_quantum_lookup(&address, Network::ZcashRegtest)?;
        let candidates = classify_search_input(&format!(" {address}\n"), Network::ZcashRegtest);
        let [SearchClassification::TransparentAddress(transparent)] = candidates.as_slice() else {
            return Err(eyre!("{name}: {candidates:?}"));
        };
        assert_eq!(transparent.canonical_form, canonical, "{name}");
        assert_eq!(transparent.lock_hash, lookup.lock_hash(), "{name}");
        assert!(!transparent.is_p2pkh, "{name}");
        assert_eq!(transparent.post_quantum.as_ref(), Some(&lookup), "{name}");
    }
    Ok(())
}

/// An Orchard receiver beside the post-quantum receiver is decomposed as a unified address.
///
/// The post-quantum receiver and Orchard receiver are both listed inside the unified
/// classification without admitting the string itself as a transparent lookup candidate.
#[test]
fn orchard_beside_post_quantum_reports_both_receivers() -> Result<()> {
    let (address, _) = regtest_lookup_vector("orchard_and_pq")?;
    let (_, post_quantum_only) = regtest_lookup_vector("pq_only")?;
    let post_quantum_only = post_quantum_only.ok_or_else(|| eyre!("pq_only is a lookup string"))?;
    let candidates = classify_search_input(&address, Network::ZcashRegtest);
    let [SearchClassification::UnifiedAddress(unified)] = candidates.as_slice() else {
        return Err(eyre!("{candidates:?}"));
    };
    assert_eq!(unified.canonical_form, address);
    assert_eq!(unified.network, Network::ZcashRegtest);
    assert_eq!(unified.receivers.len(), 2);
    let pq_receiver = unified
        .receivers
        .iter()
        .find_map(|receiver| match receiver {
            UnifiedAddressReceiverClassification::PostQuantum(transparent) => Some(transparent),
            UnifiedAddressReceiverClassification::Transparent(_)
            | UnifiedAddressReceiverClassification::Shielded { .. }
            | UnifiedAddressReceiverClassification::Unknown { .. } => None,
        })
        .ok_or_else(|| eyre!("missing PQ receiver in {:?}", unified.receivers))?;
    assert_eq!(pq_receiver.canonical_form, post_quantum_only);
    assert!(pq_receiver.post_quantum.is_some());
    assert!(
        unified
            .receivers
            .contains(&UnifiedAddressReceiverClassification::Shielded {
                kind: ShieldedReceiverKind::Orchard,
            })
    );
    assert_eq!(
        classify_search_input(&address.to_ascii_uppercase(), Network::ZcashRegtest),
        candidates
    );
    Ok(())
}

/// An unrecognized receiver beside the post-quantum receiver is reported as unknown.
///
/// The unified classification keeps both the post-quantum receiver and the unknown
/// receiver without admitting the string itself as a standalone transparent lookup candidate.
#[test]
fn unrecognized_receiver_beside_post_quantum_is_reported_as_unknown() -> Result<()> {
    let (address, _) = regtest_lookup_vector("pq_and_unknown_receiver")?;
    let (_, post_quantum_only) = regtest_lookup_vector("pq_only")?;
    let post_quantum_only = post_quantum_only.ok_or_else(|| eyre!("pq_only is a lookup string"))?;
    let candidates = classify_search_input(&address, Network::ZcashRegtest);
    let [SearchClassification::UnifiedAddress(unified)] = candidates.as_slice() else {
        return Err(eyre!("{candidates:?}"));
    };
    assert_eq!(unified.canonical_form, address);
    let [
        UnifiedAddressReceiverClassification::PostQuantum(pq_receiver),
        UnifiedAddressReceiverClassification::Unknown { typecode: 0x05 },
    ] = unified.receivers.as_slice()
    else {
        return Err(eyre!("{:?}", unified.receivers));
    };
    assert_eq!(pq_receiver.canonical_form, post_quantum_only);
    assert!(pq_receiver.post_quantum.is_some());
    Ok(())
}

/// A lookup string for another network, or one that breaks a lookup rule, is
/// never a transparent candidate.
#[test]
fn refused_lookup_strings_are_not_transparent_candidates() -> Result<()> {
    let (address, _) = regtest_lookup_vector("pq_only")?;
    let candidates = classify_search_input(&address, Network::ZcashMainnet);
    let [SearchClassification::Unclassified { hint }] = candidates.as_slice() else {
        return Err(eyre!("{candidates:?}"));
    };
    assert!(hint.contains("different network"), "{hint}");

    let mut mixed_case = address;
    mixed_case.replace_range(..1, "T");
    let candidates = classify_search_input(&mixed_case, Network::ZcashRegtest);
    let [SearchClassification::Unclassified { hint }] = candidates.as_slice() else {
        return Err(eyre!("{candidates:?}"));
    };
    assert!(hint.contains("post-quantum address prefix"), "{hint}");

    for vector_name in ["pq_and_p2pkh", "orchard_and_pq", "pq_and_unknown_receiver"] {
        let (address, _) = regtest_lookup_vector(vector_name)?;
        let candidates = classify_search_input(&address, Network::ZcashRegtest);
        assert!(
            !candidates
                .iter()
                .any(|candidate| matches!(candidate, SearchClassification::TransparentAddress(_))),
            "{vector_name}: {candidates:?}"
        );
    }
    Ok(())
}

/// All-uppercase Bech32/Bech32m addresses decode identically to their lowercase
/// forms, while mixed-case inputs remain unclassified.
#[test]
fn uppercase_bech32_addresses_classify_like_lowercase() {
    let upper_sapling = MAINNET_SAPLING.to_ascii_uppercase();
    assert_eq!(
        classify_search_input(&upper_sapling, Network::ZcashMainnet),
        classify_search_input(MAINNET_SAPLING, Network::ZcashMainnet)
    );

    let upper_unified = MAINNET_UNIFIED.to_ascii_uppercase();
    assert_eq!(
        classify_search_input(&upper_unified, Network::ZcashMainnet),
        classify_search_input(MAINNET_UNIFIED, Network::ZcashMainnet)
    );

    let mut mixed_unified = MAINNET_UNIFIED.to_owned();
    mixed_unified.replace_range(..1, "U");
    assert!(matches!(
        classify_search_input(&mixed_unified, Network::ZcashMainnet).as_slice(),
        [SearchClassification::Unclassified { .. }]
    ));
}
