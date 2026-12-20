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
pub(super) const BLOCK_SUMMARY_VALUE_LEN: usize = 64;

/// Logical key and value bytes stored for `block_count` summary rows.
pub(super) fn summary_logical_bytes(block_count: u64) -> Result<u64, CanonicalStoreError> {
    let row_bytes = 4_u64 + 64_u64;
    block_count.checked_mul(row_bytes).ok_or_else(|| {
        CanonicalStoreError::block_load_sequence("rehearsal block summary bytes exceed u64::MAX")
    })
}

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

#[cfg(test)]
mod tests {
    use std::{env, fmt::Write as _, fs};

    use rust_rocksdb::{DB, IteratorMode, Options};

    use super::BLOCK_SUMMARY_COLUMN_FAMILY;

    /// Writes the summary rows of the store at `ZINDER_REHEARSAL_STORE` to
    /// `ZINDER_REHEARSAL_ROWS`, as "height hash parent" lines in node order.
    #[test]
    #[ignore = "scripts/rehearse-schema-migration.sh runs it on an upgraded store"]
    fn dump_summary_rows() -> Result<(), Box<dyn std::error::Error>> {
        let path = env::var("ZINDER_REHEARSAL_STORE")?;
        let options = Options::default();
        let names = DB::list_cf(&options, &path)?;
        #[allow(
            clippy::disallowed_methods,
            reason = "rehearsal test inspects upgraded RocksDB column families directly in read-only mode"
        )]
        let db = DB::open_cf_for_read_only(&options, &path, &names, false)?;
        let family = db
            .cf_handle(BLOCK_SUMMARY_COLUMN_FAMILY)
            .ok_or("the summary family is absent")?;
        let mut lines = String::new();
        for row in db.iterator_cf(&family, IteratorMode::Start) {
            let (key, summary) = row?;
            let height = u32::from_be_bytes(key.as_ref().try_into()?);
            let (hash, parent) = summary.split_at_checked(32).ok_or("short row")?;
            write!(lines, "{height} ")?;
            for bytes in [hash, parent] {
                for byte in bytes.iter().rev() {
                    write!(lines, "{byte:02x}")?;
                }
                lines.push(if bytes == hash { ' ' } else { '\n' });
            }
        }
        fs::write(env::var("ZINDER_REHEARSAL_ROWS")?, lines)?;
        Ok(())
    }
}
