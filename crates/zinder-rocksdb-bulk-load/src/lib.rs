//! Bulk-loading and SST mechanics shared by Zinder storage engines.
//!
//! This crate owns physical bulk-loading mechanics, not domain schemas,
//! publication state, source fences, or cross-engine storage abstractions.

mod build_lock;
mod bulk_load;

pub use build_lock::{BuildLock, BuildLockError};
pub use bulk_load::{
    BulkLoadError, BulkLoadProgress, FixedRecordSorter, MAX_KEY_PREFIX_SHARD_COUNT,
    OrderedKeyValueEvidence, OrderedKeyValueEvidenceAccumulator, OrderedSstWriter,
    ShardedKeyPrefixSorter, ShardedKeyPrefixWriter, ShardedSortBudget, ShardedSortedVariableValues,
    SortedVariableValues, SstFileEvidence, SstFileSet, VariableValueRecord,
    VariableValueSortDurations, VariableValueSortEvidence, VariableValueSorter,
    active_merge_fan_in, fixed_record_capacity, key_prefix_shard_index,
};
