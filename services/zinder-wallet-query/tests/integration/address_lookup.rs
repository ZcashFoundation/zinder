//! Address text a native transparent-address request names, resolved to the
//! lock hash its reads key by.

use std::collections::HashMap;

use eyre::{Result, eyre};
use zinder_core::wire::{encode_post_quantum_lookup, parse_post_quantum_lookup};
use zinder_core::{Network, TransparentLockHash, TransparentOutPoint};
use zinder_proto::v1::wallet::{AddressLookup, address_lookup::Selector};
use zinder_testkit::{Nu8ChainState, Nu8RegtestChain};
use zinder_wallet_query::{QueryError, address_lookup_to_lock_hash};

fn resolve(text: &str) -> Result<TransparentLockHash, QueryError> {
    address_lookup_to_lock_hash(
        Some(AddressLookup {
            selector: Some(Selector::Address(text.to_owned())),
        }),
        Network::ZcashRegtest,
    )
}

fn refusal_reason(text: &str) -> Result<&'static str> {
    match resolve(text) {
        Err(QueryError::InvalidAddress { reason }) => Ok(reason),
        other => Err(eyre!("{text}: expected an invalid address, got {other:?}")),
    }
}

/// The lock the node recorded for the coins it lists under `address`, at any
/// captured chain state.
fn recorded_lock_of(
    chain: &Nu8RegtestChain,
    recorded_locks: &HashMap<TransparentOutPoint, TransparentLockHash>,
    address: &str,
) -> Result<Option<TransparentLockHash>> {
    let mut locks = Vec::new();
    for state in [
        Nu8ChainState::Final,
        Nu8ChainState::ShallowReorgedOut,
        Nu8ChainState::DeepReorgedOut,
    ] {
        let Some(answer) = chain.address_capture(state)?.answers.get(address) else {
            continue;
        };
        for unspent in &answer.unspent_outputs {
            let lock = recorded_locks.get(&unspent.outpoint).ok_or_else(|| {
                eyre!(
                    "{address}: {:?} is no post-quantum output",
                    unspent.outpoint
                )
            })?;
            locks.push(*lock);
        }
    }
    locks.dedup();
    match locks.as_slice() {
        [] => Ok(None),
        [lock] => Ok(Some(*lock)),
        _ => Err(eyre!("{address}: the node lists coins of several locks")),
    }
}

/// Each lookup string, in either case, resolves to the lock the node recorded
/// on chain for the coins it lists under that string.
#[test]
fn post_quantum_lookup_strings_resolve_to_the_node_recorded_lock() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let recorded_locks = chain.post_quantum_output_lock_hashes();
    let mut compared = 0_usize;
    for lookup in chain.post_quantum_lookup_strings() {
        let resolved = resolve(lookup)?;
        assert_eq!(resolve(&lookup.to_uppercase())?, resolved, "{lookup}");
        if let Some(recorded) = recorded_lock_of(&chain, &recorded_locks, lookup)? {
            assert_eq!(resolved, recorded, "{lookup}");
            compared += 1;
        }
    }
    assert!(
        compared >= 8,
        "only {compared} lookup strings hold coins the node recorded"
    );

    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let mut scripts = 0_usize;
    for (address, answer) in &capture.answers {
        if let Some(script_pub_key) = &answer.script_pub_key {
            assert_eq!(
                resolve(address)?,
                TransparentLockHash::of_script_pub_key(script_pub_key),
                "{address}"
            );
            scripts += 1;
        }
    }
    assert!(scripts > 0, "the capture holds script addresses");
    Ok(())
}

#[test]
fn malformed_and_foreign_post_quantum_lookup_strings_are_invalid_addresses() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let lookup = chain
        .post_quantum_lookup_strings()
        .first()
        .ok_or_else(|| eyre!("the NU8 fixture names no lookup string"))?;
    let parsed = parse_post_quantum_lookup(lookup, Network::ZcashRegtest)?;
    let mainnet =
        encode_post_quantum_lookup(Network::ZcashMainnet, parsed.scheme(), parsed.commitment());
    assert_eq!(
        refusal_reason(&mainnet)?,
        "transparent address network does not match server network"
    );
    let mut mixed_case = lookup.clone();
    mixed_case.replace_range(..1, "T");
    assert_eq!(
        refusal_reason(&mixed_case)?,
        "post-quantum lookup string does not name one post-quantum key"
    );
    let truncated = lookup
        .get(..lookup.len() - 1)
        .ok_or_else(|| eyre!("the lookup string is empty"))?;
    assert_eq!(
        refusal_reason(truncated)?,
        "post-quantum lookup string does not name one post-quantum key"
    );
    assert_eq!(
        refusal_reason(&format!("turegtest1{}", "q".repeat(300)))?,
        "post-quantum lookup string is longer than any valid encoding"
    );
    Ok(())
}
