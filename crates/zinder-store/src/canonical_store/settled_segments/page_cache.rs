//! Page-cache policy for the settled corpus admitted by one canonical open.

use std::{num::NonZeroU64, sync::Arc};

use zinder_core::BlockHeight;

use crate::{StoreRole, settled_raw_block_segment::RawBlockSegmentIdentity};

use super::{
    EntryKind, SettledSegmentsError, VerifiedDir,
    layout::{
        SEGMENTS_DIR_NAME, SettledSegmentIndexEntry, SettledSegmentKind, format_segment_filename,
    },
};

#[derive(Clone, Default)]
pub(in crate::canonical_store) struct SettledSegmentPageCache {
    corpus_bytes: u64,
    memory_budget: Option<NonZeroU64>,
    /// A stride stays pinned even when none of its readers are resident.
    measured: Arc<[SettledSegmentIndexEntry]>,
    measured_raw: Arc<[RawBlockSegmentIdentity]>,
}

impl SettledSegmentPageCache {
    pub(super) fn measure(
        root: &VerifiedDir,
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
        memory_budget: Option<NonZeroU64>,
    ) -> Result<Self, SettledSegmentsError> {
        Ok(Self {
            corpus_bytes: corpus_bytes(root, entries, raw_block_entries)?,
            memory_budget,
            measured: entries.into(),
            measured_raw: raw_block_entries.into(),
        })
    }

    /// Counts the strides of `entries` and `raw_block_entries` past the ones already
    /// counted, so readers sharing this corpus can each report the same growth.
    pub(super) fn with_new_entries(
        self,
        root: &VerifiedDir,
        entries: &[SettledSegmentIndexEntry],
        raw_block_entries: &[RawBlockSegmentIdentity],
    ) -> Result<Self, SettledSegmentsError> {
        let through = self.measured_through();
        let unmeasured = entries.partition_point(|entry| {
            through.is_some_and(|height| entry.end_block.height <= height)
        });
        let unmeasured_raw = raw_block_entries.partition_point(|entry| {
            through.is_some_and(|height| entry.end_block.height <= height)
        });
        let (counted, entries) = entries.split_at(unmeasured);
        let (counted_raw, raw_entries) = raw_block_entries.split_at(unmeasured_raw);
        corpus_bytes(root, counted, counted_raw)?;
        if let Some(conflict) = counted.iter().find(|entry| !self.contains(entry)) {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "settled segment at start_height {} does not match the counted corpus",
                conflict.start_height.value()
            )));
        }
        if let Some(conflict) = counted_raw.iter().find(|entry| !self.contains_raw(entry)) {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "raw block segment at start_height {} does not match the counted corpus",
                conflict.start_height.value()
            )));
        }
        if entries.is_empty() && raw_entries.is_empty() {
            return Ok(self);
        }
        let added = corpus_bytes(root, entries, raw_entries)?;
        Ok(Self {
            corpus_bytes: add_bytes(self.corpus_bytes, added)?,
            measured: self.measured.iter().chain(entries).cloned().collect(),
            measured_raw: self
                .measured_raw
                .iter()
                .chain(raw_entries)
                .copied()
                .collect(),
            ..self
        })
    }

    pub(super) fn measured_through(&self) -> Option<BlockHeight> {
        self.measured.last().map(|entry| entry.end_block.height)
    }

    pub(super) fn extends(&self, previous: &Self) -> bool {
        self.memory_budget == previous.memory_budget
            && self.measured.starts_with(&previous.measured)
            && self.measured_raw.starts_with(&previous.measured_raw)
    }

    pub(super) fn contains(&self, pin: &SettledSegmentIndexEntry) -> bool {
        self.measured
            .binary_search_by_key(&pin.start_height, |entry| entry.start_height)
            .is_ok_and(|position| self.measured[position] == *pin)
    }

    pub(super) fn contains_raw(&self, pin: &RawBlockSegmentIdentity) -> bool {
        self.measured_raw
            .binary_search_by_key(&pin.start_height, |entry| entry.start_height)
            .is_ok_and(|position| self.measured_raw[position] == *pin)
    }

    fn constrained_budget(&self) -> Option<NonZeroU64> {
        self.memory_budget
            .filter(|budget| budget.get() < self.corpus_bytes)
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "Prometheus gauges use f64 samples"
    )]
    pub(super) fn record_admission(&self, role: StoreRole, warn_if_constrained: bool) {
        let store_role = role.as_str();
        let corpus_bytes = self.corpus_bytes;
        let budget_bytes = self
            .memory_budget
            .map_or(f64::INFINITY, |budget| budget.get() as f64);
        metrics::gauge!("zinder_store_settled_segment_corpus_bytes", "store_role" => store_role)
            .set(corpus_bytes as f64);
        metrics::gauge!("zinder_store_settled_segment_memory_budget_bytes", "store_role" => store_role)
            .set(budget_bytes);
        metrics::gauge!("zinder_store_settled_segment_corpus_to_budget_ratio", "store_role" => store_role)
            .set(corpus_bytes as f64 / budget_bytes);
        if warn_if_constrained && let Some(budget) = self.constrained_budget() {
            tracing::warn!(
                target: "zinder::store",
                event = "settled_segment_corpus_exceeds_memory_budget",
                store_role,
                corpus_bytes,
                memory_budget_bytes = budget.get(),
                "settled segment corpus exceeds the container memory budget"
            );
        }
    }

    pub(super) fn constrained(&self) -> bool {
        self.constrained_budget().is_some()
    }
}

fn corpus_bytes(
    root: &VerifiedDir,
    entries: &[SettledSegmentIndexEntry],
    raw_block_entries: &[RawBlockSegmentIdentity],
) -> Result<u64, SettledSegmentsError> {
    use SettledSegmentKind::{RawBlock, Shielded, Supplement};

    if entries.is_empty() && raw_block_entries.is_empty() {
        return Ok(0);
    }
    let segments = root.open_child_dir_existing(SEGMENTS_DIR_NAME)?;
    let mut total = 0_u64;
    for kind in [Shielded, Supplement] {
        let mut admitted = entries
            .iter()
            .filter(|entry| match kind {
                Shielded => true,
                Supplement => entry.has_supplement,
                RawBlock => false,
            })
            .peekable();
        if admitted.peek().is_none() {
            continue;
        }
        let dir = segments.open_child_dir_existing(kind.subdir_name())?;
        for entry in admitted {
            let filename =
                format_segment_filename(kind, entry.start_height, entry.end_block.height)?;
            let Some((EntryKind::RegularFile, len)) = dir.stat_entry_and_len_nofollow(&filename)?
            else {
                return Err(SettledSegmentsError::InvalidLayout(format!(
                    "expected admitted regular segment file at {}",
                    dir.display_path().join(filename).display()
                )));
            };
            total = add_bytes(total, len)?;
        }
    }
    if !raw_block_entries.is_empty() {
        let dir = segments.open_child_dir_existing(RawBlock.subdir_name())?;
        for entry in raw_block_entries {
            let filename =
                format_segment_filename(RawBlock, entry.start_height, entry.end_block.height)?;
            let Some((EntryKind::RegularFile, len)) = dir.stat_entry_and_len_nofollow(&filename)?
            else {
                return Err(SettledSegmentsError::InvalidLayout(format!(
                    "expected admitted regular segment file at {}",
                    dir.display_path().join(filename).display()
                )));
            };
            total = add_bytes(total, len)?;
        }
    }
    Ok(total)
}

fn add_bytes(total: u64, added: u64) -> Result<u64, SettledSegmentsError> {
    total.checked_add(added).ok_or_else(|| {
        SettledSegmentsError::InvalidLayout("settled segment corpus exceeds u64 bytes".to_owned())
    })
}

#[cfg(test)]
#[test]
fn scan_cache_is_constrained_only_when_the_corpus_exceeds_a_finite_budget() {
    for (budget, expected) in [
        (NonZeroU64::new(1023), true),
        (NonZeroU64::new(1024), false),
        (NonZeroU64::new(1025), false),
        (None, false),
    ] {
        let page_cache = SettledSegmentPageCache {
            corpus_bytes: 1024,
            memory_budget: budget,
            measured: Arc::default(),
            measured_raw: Arc::default(),
        };
        assert_eq!(page_cache.constrained(), expected);
    }
}
