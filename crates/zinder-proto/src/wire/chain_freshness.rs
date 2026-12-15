//! Writer-attested chain freshness wire mapping.
//!
//! The writer encodes its attestation on `IngestControl.WriterStatus`, a
//! reader encodes it on every `ChainIndex` and `WalletIndex` chain view and
//! `FollowBlocks` idle step, and the client decodes it. Every party uses the
//! functions here, so the three agree field for field.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zinder_core::{
    BlockHeight, BlockId, ChainFreshness, ChainFreshnessState, UpstreamHeights,
    wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex},
};

use crate::v1::chain;

/// Failure decoding a `ChainFreshness` message.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ChainFreshnessWireError {
    /// The confirmed block hash is not 64 hex characters.
    #[error("chain freshness confirmed block hash is malformed")]
    ConfirmedBlockHash,
}

/// Encodes a freshness state as its wire enum.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "A state added to the non-exhaustive domain enum encodes as UNKNOWN until it gains a wire value."
)]
#[must_use]
pub const fn encode_chain_freshness_state(
    state: ChainFreshnessState,
) -> chain::ChainFreshnessState {
    match state {
        ChainFreshnessState::Current => chain::ChainFreshnessState::Current,
        ChainFreshnessState::CatchingUp => chain::ChainFreshnessState::CatchingUp,
        ChainFreshnessState::AwaitingReplacement => chain::ChainFreshnessState::AwaitingReplacement,
        ChainFreshnessState::Disconnected => chain::ChainFreshnessState::Disconnected,
        ChainFreshnessState::Parked => chain::ChainFreshnessState::Parked,
        ChainFreshnessState::Unknown | _ => chain::ChainFreshnessState::Unknown,
    }
}

/// Decodes a wire freshness state. An unspecified or unrecognized value reads
/// as [`ChainFreshnessState::Unknown`], because it confirms nothing.
#[must_use]
pub fn decode_chain_freshness_state(state: i32) -> ChainFreshnessState {
    match chain::ChainFreshnessState::try_from(state) {
        Ok(chain::ChainFreshnessState::Current) => ChainFreshnessState::Current,
        Ok(chain::ChainFreshnessState::CatchingUp) => ChainFreshnessState::CatchingUp,
        Ok(chain::ChainFreshnessState::AwaitingReplacement) => {
            ChainFreshnessState::AwaitingReplacement
        }
        Ok(chain::ChainFreshnessState::Disconnected) => ChainFreshnessState::Disconnected,
        Ok(chain::ChainFreshnessState::Parked) => ChainFreshnessState::Parked,
        Ok(chain::ChainFreshnessState::Unknown | chain::ChainFreshnessState::Unspecified)
        | Err(_) => ChainFreshnessState::Unknown,
    }
}

/// Encodes freshness as its wire message.
#[must_use]
pub fn chain_freshness_message(freshness: &ChainFreshness) -> chain::ChainFreshness {
    let upstream = freshness.upstream;
    let upstream_tip = (upstream.committed_height.is_some() || upstream.estimated_height.is_some())
        .then(|| chain::UpstreamTip {
            committed_height: upstream.committed_height.map(BlockHeight::value),
            estimated_height: upstream.estimated_height.map(BlockHeight::value),
        });
    chain::ChainFreshness {
        state: encode_chain_freshness_state(freshness.state).into(),
        observed_at_unix_millis: freshness.observed_at.map(unix_millis),
        age_millis: freshness.age.map(age_millis),
        confirmed_block: freshness.confirmed_block.map(|block| chain::BlockId {
            height: block.height.value(),
            block_hash: encode_rpc_block_hash_hex(block.hash),
        }),
        upstream_tip,
    }
}

/// Decodes a wire freshness message.
///
/// # Errors
///
/// Returns [`ChainFreshnessWireError`] when the confirmed block hash is
/// malformed.
pub fn decode_chain_freshness(
    message: &chain::ChainFreshness,
) -> Result<ChainFreshness, ChainFreshnessWireError> {
    let state = decode_chain_freshness_state(message.state);
    let confirmed_block = message
        .confirmed_block
        .as_ref()
        .map(|block| {
            decode_rpc_block_hash_hex(&block.block_hash)
                .map(|hash| BlockId::new(BlockHeight::new(block.height), hash))
                .map_err(|_| ChainFreshnessWireError::ConfirmedBlockHash)
        })
        .transpose()?;
    let upstream = message
        .upstream_tip
        .as_ref()
        .map_or_else(UpstreamHeights::default, |tip| UpstreamHeights {
            committed_height: tip.committed_height.map(BlockHeight::new),
            estimated_height: tip.estimated_height.map(BlockHeight::new),
        });
    let mut freshness = ChainFreshness::unknown();
    freshness.state = state;
    freshness.observed_at = message
        .observed_at_unix_millis
        .map(|millis| UNIX_EPOCH + Duration::from_millis(millis));
    freshness.age = message.age_millis.map(Duration::from_millis);
    freshness.confirmed_block = confirmed_block.filter(|_| state.confirms_block());
    freshness.upstream = upstream;
    Ok(freshness)
}

fn unix_millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, duration_millis)
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Rounds an age up to whole milliseconds, so the wire never shows an
/// observation younger than the reader measured it, and one a reader
/// expired past a whole-millisecond bound still reads past it.
fn age_millis(age: Duration) -> u64 {
    u64::try_from(age.as_nanos().div_ceil(NANOS_PER_MILLI)).unwrap_or(u64::MAX)
}

const NANOS_PER_MILLI: u128 = 1_000_000;

#[cfg(test)]
mod tests {
    use zinder_core::BlockHash;

    use super::*;

    #[test]
    fn freshness_round_trips_through_its_wire_message() -> Result<(), ChainFreshnessWireError> {
        let freshness = ChainFreshness::observed(
            ChainFreshnessState::CatchingUp,
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_123),
            Duration::from_millis(250),
            Some(BlockId::new(
                BlockHeight::new(42),
                BlockHash::from_bytes([3; 32]),
            )),
            UpstreamHeights {
                committed_height: Some(BlockHeight::new(45)),
                estimated_height: Some(BlockHeight::new(50)),
            },
        );
        let decoded = decode_chain_freshness(&chain_freshness_message(&freshness))?;
        assert_eq!(decoded, freshness);
        Ok(())
    }

    fn disconnected(age: Duration) -> ChainFreshness {
        ChainFreshness::observed(
            ChainFreshnessState::Disconnected,
            UNIX_EPOCH,
            age,
            None,
            UpstreamHeights::default(),
        )
    }

    #[test]
    fn an_age_rounds_up_to_a_whole_millisecond() {
        let age_millis = |age| chain_freshness_message(&disconnected(age)).age_millis;
        assert_eq!(age_millis(Duration::ZERO), Some(0));
        assert_eq!(age_millis(Duration::from_millis(800)), Some(800));
        assert_eq!(
            age_millis(Duration::from_millis(800) + Duration::from_nanos(1)),
            Some(801)
        );
        assert_eq!(age_millis(Duration::MAX), Some(u64::MAX));
    }

    #[test]
    fn an_expired_observation_reads_older_than_its_bound() -> Result<(), ChainFreshnessWireError> {
        let max_age = Duration::from_millis(800);
        let expired = disconnected(max_age + Duration::from_micros(300)).expire_after(max_age);
        let decoded = decode_chain_freshness(&chain_freshness_message(&expired))?;
        assert_eq!(decoded.state, ChainFreshnessState::Unknown);
        assert!(decoded.age.is_some_and(|age| age > max_age), "{decoded:?}");
        Ok(())
    }

    #[test]
    fn an_unspecified_state_decodes_as_unknown() -> Result<(), ChainFreshnessWireError> {
        let decoded = decode_chain_freshness(&chain::ChainFreshness::default())?;
        assert_eq!(decoded, ChainFreshness::unknown());
        Ok(())
    }
}
