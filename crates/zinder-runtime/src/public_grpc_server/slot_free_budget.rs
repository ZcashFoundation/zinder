//! The process-wide budget of decode memory that requests received without a
//! receive slot may hold.
//!
//! A unary or server-streaming request whose message fits the slot-free
//! allowance takes no receive slot, but it still costs decode memory: tonic
//! allocates its decode buffer when the request starts, and a request buffers
//! up to the length its message prefix declares. Each such request charges
//! that memory to this budget, and returns it when the charge is dropped. A
//! request the budget cannot cover takes a receive slot instead, so a flood of
//! small or empty requests degrades to the slot pool's bound rather than
//! growing without one.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use super::SLOT_FREE_BYTES_HELD_METRIC;

/// Decode memory slot-free requests hold across every connection.
#[derive(Debug)]
pub(super) struct SlotFreeBudget {
    capacity: usize,
    held: AtomicUsize,
}

/// Bytes one request holds against a [`SlotFreeBudget`], returned when
/// dropped.
#[derive(Debug)]
pub(super) struct BudgetCharge {
    budget: Arc<SlotFreeBudget>,
    bytes: usize,
}

impl SlotFreeBudget {
    pub(super) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            held: AtomicUsize::new(0),
        })
    }

    /// Charges `bytes` to the budget, or returns `None` when it cannot cover
    /// them.
    pub(super) fn charge(self: &Arc<Self>, bytes: usize) -> Option<BudgetCharge> {
        self.reserve(bytes).then(|| BudgetCharge {
            budget: Arc::clone(self),
            bytes,
        })
    }

    fn reserve(&self, bytes: usize) -> bool {
        let reserved = self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes)
                    .filter(|after| *after <= self.capacity)
            })
            .is_ok();
        if reserved {
            metrics::gauge!(SLOT_FREE_BYTES_HELD_METRIC).increment(gauge_bytes(bytes));
        }
        reserved
    }

    fn release(&self, bytes: usize) {
        self.held.fetch_sub(bytes, Ordering::AcqRel);
        metrics::gauge!(SLOT_FREE_BYTES_HELD_METRIC).decrement(gauge_bytes(bytes));
    }

    #[cfg(test)]
    fn held(&self) -> usize {
        self.held.load(Ordering::Acquire)
    }
}

impl BudgetCharge {
    /// Adds `bytes` to this charge. Returns `false`, leaving the charge as it
    /// was, when the budget cannot cover them.
    pub(super) fn grow(&mut self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let grown = self.budget.reserve(bytes);
        if grown {
            self.bytes += bytes;
        }
        grown
    }
}

impl Drop for BudgetCharge {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

fn gauge_bytes(bytes: usize) -> f64 {
    f64::from(u32::try_from(bytes).unwrap_or(u32::MAX))
}

#[cfg(test)]
mod tests {
    use super::SlotFreeBudget;

    #[test]
    fn a_charge_the_budget_cannot_cover_is_refused_and_holds_nothing() {
        let budget = SlotFreeBudget::new(100);
        let first = budget.charge(60);
        assert!(first.is_some());
        assert!(budget.charge(41).is_none());
        assert_eq!(budget.held(), 60);
        drop(first);
        assert_eq!(budget.held(), 0);
    }

    #[test]
    fn a_grown_charge_returns_everything_it_holds_when_dropped() {
        let budget = SlotFreeBudget::new(100);
        let mut charge = budget.charge(40);
        let grown = charge.as_mut().is_some_and(|charge| charge.grow(50));
        assert!(grown);
        assert_eq!(budget.held(), 90);
        let over = charge.as_mut().is_some_and(|charge| charge.grow(11));
        assert!(!over);
        assert_eq!(budget.held(), 90);
        drop(charge);
        assert_eq!(budget.held(), 0);
    }
}
