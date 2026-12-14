//! Post-quantum lookup strings against the shared lookup vectors.
//!
//! `tests/fixtures/pq_ua_lookup_vectors.json` is copied unchanged from
//! `crates/zcash_address/src/kind/unified/pq_ua_lookup_vectors.json` in Zakura
//! Common (`zakura-core/common`) at commit
//! `f5805b7c12ed3b83f3a758103091cefb2eb5fe82` (SHA-256
//! `a231c16a0f22dfaaf3fc8d0c845d2dbfd3c9b4c37bd619cb8013c468b269c793`). An
//! independent encoder wrote the vectors from the specifications.
//!
//! Both the vectors and Zinder enforce the strict single-receiver rule: a
//! lookup string contains only a single post-quantum receiver (`0x04`) plus
//! valid metadata. Companion Orchard or unrecognized receivers are refused
//! alongside P2PKH, P2SH, and Sapling receivers.

use eyre::{Result, eyre};
use serde_json::Value;
use zinder_core::wire::{
    POST_QUANTUM_LOOKUP_FORMAT, POST_QUANTUM_LOOKUP_MAX_LEN, PostQuantumLookupError,
    encode_post_quantum_lookup, parse_post_quantum_lookup,
};
use zinder_core::{Network, TransparentLockHash};

const VECTORS_JSON: &str = include_str!("../fixtures/pq_ua_lookup_vectors.json");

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
    assert_eq!(cases.len(), 74);
    for case in cases {
        let name = text(case, "name")?;
        let network = network(text(case, "network")?)?;
        let eligible = case["lookup_eligible"]
            .as_bool()
            .ok_or_else(|| eyre!("{name}: lookup_eligible is not a bool"))?;
        let parsed = parse_post_quantum_lookup(text(case, "address")?, network);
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
    assert_eq!(
        refusal("nonzero_padding_bits")?,
        PostQuantumLookupError::InvalidPadding
    );
    assert_eq!(refusal("mixed_case")?, PostQuantumLookupError::MixedCase);
    assert_eq!(
        refusal("pq_in_zu")?,
        PostQuantumLookupError::NotTransparentRevision2
    );
    assert_eq!(
        refusal("pq_only_revision_0")?,
        PostQuantumLookupError::NotTransparentRevision2
    );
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
