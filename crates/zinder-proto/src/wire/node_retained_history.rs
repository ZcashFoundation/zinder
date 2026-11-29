//! Retained-history shortfall detail mapping.
//!
//! A canonical writer that follows a pruned validator whose retained block
//! bodies do not reach the store's recovery floor reports both heights in
//! [`NodeRetainedHistoryInsufficientDetail`]. The writer builds the detail
//! here, so every surface reports the heights the same way.

use zinder_core::BlockHeight;

use crate::v1::ops::NodeRetainedHistoryInsufficientDetail;

/// Returns the detail for a validator whose retained bodies start at
/// `earliest_retained_height`, or that reports no horizon Zinder can verify
/// when it is `None`, against the store's `required_recovery_floor`.
#[must_use]
pub fn node_retained_history_insufficient_detail(
    earliest_retained_height: Option<BlockHeight>,
    required_recovery_floor: BlockHeight,
) -> NodeRetainedHistoryInsufficientDetail {
    NodeRetainedHistoryInsufficientDetail {
        earliest_retained_height: earliest_retained_height.map(BlockHeight::value),
        required_recovery_floor: required_recovery_floor.value(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_detail_carries_both_heights_and_omits_an_unverified_horizon() {
        let short = node_retained_history_insufficient_detail(
            Some(BlockHeight::new(1_901)),
            BlockHeight::new(1_900),
        );
        assert_eq!(short.earliest_retained_height, Some(1_901));
        assert_eq!(short.required_recovery_floor, 1_900);

        let unverified = node_retained_history_insufficient_detail(None, BlockHeight::new(1_900));
        assert_eq!(unverified.earliest_retained_height, None);
        assert_eq!(unverified.required_recovery_floor, 1_900);
    }
}
