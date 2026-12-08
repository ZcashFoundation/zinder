#![allow(
    missing_docs,
    reason = "Integration test names describe the receiver parsing behavior under test."
)]

use eyre::{Result, eyre};
use zinder_core::wire::{
    POST_QUANTUM_LOOKUP_MAX_LEN, PostQuantumLookupError, TransparentAddressError,
    encode_post_quantum_lookup,
};
use zinder_core::{Network, TransparentLockHash};
use zinder_source::{
    TransparentAddressParseError, TransparentReceiver, TransparentReceiverParseError,
    parse_transparent_receiver,
};
use zinder_testkit::{Nu8ChainState, Nu8RegtestChain};

#[test]
fn every_fixture_lookup_string_names_its_post_quantum_key() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    assert_eq!(chain.post_quantum_lookup_strings().len(), 16);
    for lookup_string in chain.post_quantum_lookup_strings() {
        let receiver = parse_transparent_receiver(lookup_string, Network::ZcashRegtest)?;
        let TransparentReceiver::PostQuantum(lookup) = &receiver else {
            return Err(eyre!("{lookup_string} parsed as {receiver:?}"));
        };
        assert_eq!(receiver.canonical_text(), *lookup_string);
        assert_eq!(receiver.script_pub_key(), None);
        assert_eq!(
            encode_post_quantum_lookup(Network::ZcashRegtest, lookup.scheme(), lookup.commitment()),
            *lookup_string
        );
        for other_network in [Network::ZcashMainnet, Network::ZcashTestnet] {
            assert_eq!(
                parse_transparent_receiver(lookup_string, other_network),
                Err(TransparentReceiverParseError::WrongNetwork)
            );
        }
    }
    Ok(())
}

#[test]
fn captured_address_answers_resolve_to_the_lock_of_their_coins() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let output_lock_hashes = chain.post_quantum_output_lock_hashes();
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let mut post_quantum_coins = 0_usize;
    for (address_text, answer) in &capture.answers {
        let receiver = parse_transparent_receiver(address_text, Network::ZcashRegtest)?;
        assert_eq!(receiver.canonical_text(), *address_text);
        if !receiver.is_post_quantum() {
            if let Some(script_pub_key) = &answer.script_pub_key {
                assert_eq!(receiver.script_pub_key().as_ref(), Some(script_pub_key));
                assert_eq!(
                    receiver.lock_hash(),
                    TransparentLockHash::of_script_pub_key(script_pub_key)
                );
            }
            continue;
        }
        for unspent_output in &answer.unspent_outputs {
            assert_eq!(
                output_lock_hashes.get(&unspent_output.outpoint),
                Some(&receiver.lock_hash()),
                "{address_text}: {unspent_output:?}"
            );
            post_quantum_coins += 1;
        }
    }
    assert!(
        post_quantum_coins > 0,
        "the fixture holds post-quantum coins"
    );
    Ok(())
}

#[test]
fn text_without_a_lookup_prefix_is_parsed_as_a_script_address() {
    assert!(matches!(
        parse_transparent_receiver("zu1qqqq", Network::ZcashMainnet),
        Err(TransparentReceiverParseError::Address(_))
    ));
    assert!(matches!(
        parse_transparent_receiver("turegtest1qqqq", Network::ZcashRegtest),
        Err(TransparentReceiverParseError::PostQuantum(_))
    ));
}

#[test]
fn padded_and_oversized_text_of_either_kind_is_refused_like_the_client() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let lookup_string = chain
        .post_quantum_lookup_strings()
        .first()
        .ok_or_else(|| eyre!("the fixture holds lookup strings"))?
        .clone();
    let script_address = chain
        .address_capture(Nu8ChainState::Final)?
        .answers
        .keys()
        .find(|address_text| !address_text.starts_with("tu"))
        .ok_or_else(|| eyre!("the fixture holds script addresses"))?
        .clone();
    for address_text in [&lookup_string, &script_address] {
        parse_transparent_receiver(address_text, Network::ZcashRegtest)?;
        TransparentLockHash::of_address(address_text, Network::ZcashRegtest)?;
        for padded in [
            format!(" {address_text}"),
            format!("{address_text}\n"),
            format!("\t{address_text}\u{3000}"),
        ] {
            assert!(
                matches!(
                    parse_transparent_receiver(&padded, Network::ZcashRegtest),
                    Err(TransparentReceiverParseError::Address(
                        TransparentAddressParseError::Invalid { .. }
                    ))
                ),
                "{padded:?}"
            );
            assert!(matches!(
                TransparentLockHash::of_address(&padded, Network::ZcashRegtest),
                Err(TransparentAddressError::Malformed { .. })
            ));
        }
    }

    let oversized_script = format!("{script_address}{}", "1".repeat(64));
    assert_eq!(
        parse_transparent_receiver(&oversized_script, Network::ZcashRegtest),
        Err(TransparentReceiverParseError::Address(
            TransparentAddressParseError::TooLong {
                length: oversized_script.len()
            }
        ))
    );
    let oversized_lookup = format!("{lookup_string}{}", "q".repeat(POST_QUANTUM_LOOKUP_MAX_LEN));
    assert_eq!(
        parse_transparent_receiver(&oversized_lookup, Network::ZcashRegtest),
        Err(TransparentReceiverParseError::PostQuantum(
            PostQuantumLookupError::TooLong {
                length: oversized_lookup.len()
            }
        ))
    );
    for oversized in [&oversized_script, &oversized_lookup] {
        assert!(matches!(
            TransparentLockHash::of_address(oversized, Network::ZcashRegtest),
            Err(TransparentAddressError::Malformed { .. })
        ));
    }
    Ok(())
}
