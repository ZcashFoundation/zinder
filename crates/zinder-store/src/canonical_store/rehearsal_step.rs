//! The sample schema step of the migration rehearsal.
//!
//! Only `--cfg zinder_migration_rehearsal` compiles it, so no release and no
//! feature combination contains it. `scripts/rehearse-schema-migration.sh`
//! builds a binary with it and upgrades a real store.
//!
//! Schema 2 adds `rehearsal_block_summary`: for each block header, its hash
//! and the hash of the block before it.

use super::{
    CanonicalStoreError, reader::decode_block_header, rocksdb::BLOCK_HEADER_COLUMN_FAMILY,
    schema_upgrade::FamilyBackfill,
};
use crate::schema_admission::SchemaVersion;
use zinder_core::{BlockHeaderArtifact, BlockHeight};

pub(super) const BLOCK_SUMMARY_COLUMN_FAMILY: &str = "rehearsal_block_summary";

/// Slows each row down so that the rehearsal can kill the process mid-step.
const ROW_DELAY: std::time::Duration = std::time::Duration::from_millis(5);

pub(super) fn steps() -> Vec<FamilyBackfill> {
    FamilyBackfill::new(
        SchemaVersion::BASELINE,
        (BLOCK_HEADER_COLUMN_FAMILY, BLOCK_SUMMARY_COLUMN_FAMILY),
        "block hash, parent hash",
        |_, encoded| {
            std::thread::sleep(ROW_DELAY);
            // The row holds no height, and the decoder only passes it through.
            let header = decode_block_header(BlockHeight::new(0), encoded)?;
            Ok::<_, CanonicalStoreError>(encode(&header))
        },
    )
    .into_iter()
    .collect()
}

/// The row schema 2 stores for `header`.
pub(super) fn encode(header: &BlockHeaderArtifact) -> Vec<u8> {
    [header.block_hash.as_bytes(), header.parent_hash.as_bytes()].concat()
}
