//! The version 7 lock time, which the transparent bundle encodes only when
//! the transaction has a legacy or a post-quantum transparent input.

use std::error::Error;

use zcash_primitives::transaction::bytes::{
    TransparentEffectsBytes, TransparentInputEffectingBytes,
};
use zinder_core::LockTime;

use super::*;

const FINAL_SEQUENCE: u32 = u32::MAX;

/// A fixture transaction chosen for the kinds of transparent input it has.
#[derive(Clone, Copy, Debug)]
struct InputKindFixture {
    height: u32,
    index: usize,
    has_legacy_input: bool,
    has_post_quantum_input: bool,
}

const LEGACY_INPUT_ONLY: InputKindFixture = InputKindFixture {
    height: 115,
    index: 1,
    has_legacy_input: true,
    has_post_quantum_input: false,
};
const POST_QUANTUM_INPUT_ONLY: InputKindFixture = InputKindFixture {
    height: 112,
    index: 1,
    has_legacy_input: false,
    has_post_quantum_input: true,
};
const BOTH_INPUT_KINDS: InputKindFixture = InputKindFixture {
    height: 125,
    index: 1,
    has_legacy_input: true,
    has_post_quantum_input: true,
};
const NO_INPUT: InputKindFixture = InputKindFixture {
    height: 128,
    index: 1,
    has_legacy_input: false,
    has_post_quantum_input: false,
};

/// The bytes of `fixture`, after checking against the node's answer that it
/// still has the input kinds it was chosen for.
fn raw_fixture_transaction(fixture: InputKindFixture) -> Result<Vec<u8>, Box<dyn Error>> {
    let chain = decoded_fixture_chain()?;
    let transaction = fixture_transaction(&chain, fixture.height, fixture.index)?;
    assert_eq!(
        (
            !transaction.oracle.script_inputs.is_empty(),
            !transaction.oracle.post_quantum_inputs.is_empty(),
        ),
        (fixture.has_legacy_input, fixture.has_post_quantum_input),
        "input kinds of {fixture:?}"
    );
    Ok(transaction.raw_transaction.clone())
}

/// `raw_transaction` with `lock_time`, and with `legacy_sequence` and
/// `post_quantum_sequence` on every input of each kind.
fn with_lock_time(
    raw_transaction: &[u8],
    lock_time: u32,
    (legacy_sequence, post_quantum_sequence): (u32, u32),
) -> Result<Vec<u8>, Box<dyn Error>> {
    let resequenced = |inputs: &[TransparentInputEffectingBytes], sequence| {
        inputs
            .iter()
            .map(|input| TransparentInputEffectingBytes::from_parts(*input.prevout(), sequence))
            .collect::<Vec<_>>()
    };
    rewritten_v7_bytes(raw_transaction, |_, _, _, effects, _| {
        for bundle in effects {
            if let V7EffectBundleBytes::Transparent(transparent) = bundle {
                *transparent = TransparentEffectsBytes::from_parts(
                    resequenced(transparent.inputs(), legacy_sequence),
                    transparent.outputs().to_vec(),
                    resequenced(transparent.pq_inputs(), post_quantum_sequence),
                    transparent.pq_outputs().to_vec(),
                    lock_time,
                );
            }
        }
    })
}

fn decoded_lock_time(raw_transaction: &[u8]) -> Result<LockTime, Box<dyn Error>> {
    Ok(decode_transaction(raw_transaction)?
        .public_facts(Some(NU8_ACTIVATION_HEIGHT), &regtest_activations())?
        .lock_time)
}

/// A non-final sequence number on either kind of input enables the lock
/// time, and it takes every input of both kinds to disable it.
#[test]
fn either_kind_of_transparent_input_enables_the_lock_time() -> Result<(), Box<dyn Error>> {
    let locked = LockTime::Height(BlockHeight::new(120));
    for (fixture, sequences, expected) in [
        (LEGACY_INPUT_ONLY, (0, FINAL_SEQUENCE), locked),
        (
            LEGACY_INPUT_ONLY,
            (FINAL_SEQUENCE, FINAL_SEQUENCE),
            LockTime::Unlocked,
        ),
        (POST_QUANTUM_INPUT_ONLY, (FINAL_SEQUENCE, 0), locked),
        (
            POST_QUANTUM_INPUT_ONLY,
            (FINAL_SEQUENCE, FINAL_SEQUENCE),
            LockTime::Unlocked,
        ),
        (BOTH_INPUT_KINDS, (0, FINAL_SEQUENCE), locked),
        (BOTH_INPUT_KINDS, (FINAL_SEQUENCE, 0), locked),
        (
            BOTH_INPUT_KINDS,
            (FINAL_SEQUENCE, FINAL_SEQUENCE),
            LockTime::Unlocked,
        ),
    ] {
        let raw_transaction = raw_fixture_transaction(fixture)?;
        assert_eq!(
            decoded_lock_time(&with_lock_time(&raw_transaction, 120, sequences)?)?,
            expected,
            "{fixture:?} with sequences {sequences:?}"
        );
    }
    Ok(())
}

#[test]
fn a_post_quantum_only_lock_time_is_a_height_below_the_threshold_and_a_time_from_it()
-> Result<(), Box<dyn Error>> {
    let raw_transaction = raw_fixture_transaction(POST_QUANTUM_INPUT_ONLY)?;
    for (lock_time, expected) in [
        (0, LockTime::Unlocked),
        (499_999_999, LockTime::Height(BlockHeight::new(499_999_999))),
        (500_000_000, LockTime::UnixSeconds(500_000_000)),
    ] {
        assert_eq!(
            decoded_lock_time(&with_lock_time(&raw_transaction, lock_time, (0, 0))?)?,
            expected
        );
    }
    Ok(())
}

/// The four lock time bytes end the transparent effects when the
/// transaction has an input of either kind. Dropping them there, or adding
/// them to a transaction without one, is malformed.
#[test]
fn the_lock_time_field_is_present_only_beside_a_transparent_input() -> Result<(), Box<dyn Error>> {
    for fixture in [LEGACY_INPUT_ONLY, POST_QUANTUM_INPUT_ONLY, BOTH_INPUT_KINDS] {
        let locked = with_lock_time(&raw_fixture_transaction(fixture)?, 0x0102_0304, (0, 0))?;
        let mut last_bytes = Vec::new();
        let shortened = edit_raw_v7_transparent_effects(&locked, |payload| {
            last_bytes = payload.split_off(payload.len().saturating_sub(4));
        })?;
        assert_eq!(last_bytes, 0x0102_0304_u32.to_le_bytes(), "{fixture:?}");
        assert_malformed(&shortened)?;
    }

    let no_input = raw_fixture_transaction(NO_INPUT)?;
    assert_eq!(decoded_lock_time(&no_input)?, LockTime::Unlocked);
    let lengthened = edit_raw_v7_transparent_effects(&no_input, |payload| {
        payload.extend(120_u32.to_le_bytes());
    })?;
    assert_malformed(&lengthened)
}

fn assert_malformed(raw_transaction: &[u8]) -> Result<(), Box<dyn Error>> {
    let refusal = decode_transaction(raw_transaction)
        .err()
        .ok_or("a misplaced lock time decoded")?;
    assert!(
        matches!(refusal, DecodeError::Malformed { .. }),
        "{refusal:?}"
    );
    Ok(())
}
