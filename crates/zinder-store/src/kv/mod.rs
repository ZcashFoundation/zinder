mod rocksdb;

#[cfg(test)]
pub(crate) use rocksdb::column_family_listings;
pub use rocksdb::{
    BoundedRocksDbOpen, ResourceGaugeThrottle, RocksDbInstanceMemory, RocksDbIoMode,
    RocksDbOpenResources, RocksDbOpenRole, RocksDbResourceGaugeInputs, SharedBlockCache,
    SharedSecondaryResources, StoreRole, build_block_based_table_factory,
    build_point_lookup_block_based_table_factory, is_missing_table_file_error,
    keep_blocks_of_dropped_table_files, open_bounded_rocksdb, open_bounded_rocksdb_read_only_probe,
    record_instance_memory_gauges, record_rocksdb_resource_gauges,
    record_shared_block_cache_gauges,
};
pub(crate) use rocksdb::{
    FreshRocksDbOpenError, build_partitioned_block_based_table_factory,
    build_uncached_block_based_table_factory, is_missing_rotated_file_status,
    list_rocksdb_column_families, open_bounded_rocksdb_fresh_primary,
};
// Only the schema probe's Unix tests watch another thread's listings.
#[cfg(all(test, unix))]
pub(crate) use rocksdb::column_family_listing_counter;
// Candidate builder tests play a filesystem that refuses direct I/O.
#[cfg(all(test, target_os = "linux"))]
pub(crate) use rocksdb::direct_io_refusal;
