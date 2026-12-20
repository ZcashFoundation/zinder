//! The sample wallet schema step of the migration rehearsal.
//!
//! Only `--cfg zinder_migration_rehearsal` and this crate's unit tests
//! compile it, so no release and no feature combination contains it. A
//! rehearsal build always declares the step. A unit test declares it for its
//! own thread with [`declare_for_this_thread`], and every other test runs a
//! binary without it.
//!
//! Schema 2 adds `rehearsal_block_hash_copy`: for each height the wallet
//! holds a block hash for, the same row again. A wallet built at schema 2
//! fills it while it builds, and every transition and reorg keeps it equal to
//! `block_hash_by_height`.

use rust_rocksdb::{IteratorMode, WriteBatch};
use zinder_store::{BoundedRocksDbOpen, schema_admission::SchemaVersion};
use zinder_wallet_projection::WalletProjectionRowFamily;

use crate::{
    RocksDbWalletError,
    schema_upgrade::FamilyBackfill,
    store::{BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, column_family},
};

pub(crate) const BLOCK_HASH_COPY_COLUMN_FAMILY: &str = "rehearsal_block_hash_copy";

/// Slows each row down so that the rehearsal can kill the process mid-step.
const ROW_DELAY: std::time::Duration = std::time::Duration::from_millis(5);

#[cfg(not(zinder_migration_rehearsal))]
thread_local! {
    static DECLARED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether this binary declares the step.
pub(crate) fn is_declared() -> bool {
    #[cfg(zinder_migration_rehearsal)]
    return true;
    #[cfg(not(zinder_migration_rehearsal))]
    DECLARED.with(std::cell::Cell::get)
}

/// Makes the calling test thread a binary that declares the step, until the
/// returned guard drops.
#[cfg(not(zinder_migration_rehearsal))]
pub(crate) fn declare_for_this_thread() -> impl Drop {
    struct Declared;
    impl Drop for Declared {
        fn drop(&mut self) {
            DECLARED.with(|declared| declared.set(false));
        }
    }
    DECLARED.with(|declared| declared.set(true));
    Declared
}

pub(crate) fn steps() -> Vec<FamilyBackfill> {
    FamilyBackfill::new(
        SchemaVersion::BASELINE,
        (
            BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
            BLOCK_HASH_COPY_COLUMN_FAMILY,
        ),
        "same row",
        |_, encoded| {
            std::thread::sleep(ROW_DELAY);
            Ok(encoded.to_vec())
        },
    )
    .into_iter()
    .collect()
}

/// Adds to `batch` the copy of one planned row, when that row is a block
/// hash. Every transition and reorg publishes through one batch, so the copy
/// family changes with `block_hash_by_height` or not at all.
pub(crate) fn mirror_block_hash(
    bounded_open: &BoundedRocksDbOpen,
    batch: &mut WriteBatch,
    family: WalletProjectionRowFamily,
    (key, planned): (&[u8], Option<&[u8]>),
) -> Result<(), RocksDbWalletError> {
    if !is_declared() || family != WalletProjectionRowFamily::BlockHashByHeight {
        return Ok(());
    }
    let copy = column_family(bounded_open, BLOCK_HASH_COPY_COLUMN_FAMILY)?;
    match planned {
        Some(encoded) => batch.put_cf(&copy, key, encoded),
        None => batch.delete_cf(&copy, key),
    }
    Ok(())
}

/// Fills the copy family of a wallet that is being built at schema 2, from
/// the block hashes its build just ingested.
pub(crate) fn fill_fresh_build(
    bounded_open: &BoundedRocksDbOpen,
) -> Result<(), RocksDbWalletError> {
    if !is_declared() {
        return Ok(());
    }
    let source = column_family(bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
    let target = column_family(bounded_open, BLOCK_HASH_COPY_COLUMN_FAMILY)?;
    let mut batch = WriteBatch::default();
    for row in bounded_open.db.iterator_cf(&source, IteratorMode::Start) {
        let (key, encoded) =
            row.map_err(|source| RocksDbWalletError::rocksdb("rehearsal copy read", source))?;
        batch.put_cf(&target, key, encoded);
    }
    bounded_open
        .db
        .write(&batch)
        .map_err(|source| RocksDbWalletError::rocksdb("rehearsal copy write", source))
}

#[cfg(all(test, zinder_migration_rehearsal))]
mod tests {
    use std::{env, fmt::Write as _, fs};

    use rust_rocksdb::{DB, IteratorMode, Options};

    use super::BLOCK_HASH_COPY_COLUMN_FAMILY;
    use crate::store::BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY;

    /// Writes the copy rows of the wallet at `ZINDER_REHEARSAL_WALLET` to
    /// `ZINDER_REHEARSAL_WALLET_ROWS`.
    ///
    /// The rows are "height row" lines in height order with the row in
    /// hexadecimal. The test fails unless the copy family holds exactly the
    /// rows of `block_hash_by_height`.
    #[test]
    #[ignore = "a schema migration rehearsal runs it on an upgraded wallet"]
    fn dump_block_hash_copy_rows() -> Result<(), Box<dyn std::error::Error>> {
        let path = env::var("ZINDER_REHEARSAL_WALLET")?;
        let options = Options::default();
        let names = DB::list_cf(&options, &path)?;
        #[allow(
            clippy::disallowed_methods,
            reason = "rehearsal test inspects upgraded RocksDB column families directly in read-only mode"
        )]
        let db = DB::open_cf_for_read_only(&options, &path, &names, false)?;
        let rows_of = |name: &str| -> Result<Vec<_>, Box<dyn std::error::Error>> {
            let family = db.cf_handle(name).ok_or("the family is absent")?;
            Ok(db
                .iterator_cf(&family, IteratorMode::Start)
                .collect::<Result<Vec<_>, _>>()?)
        };
        let copies = rows_of(BLOCK_HASH_COPY_COLUMN_FAMILY)?;
        if copies != rows_of(BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)? {
            return Err("the copy family differs from block_hash_by_height".into());
        }
        let mut lines = String::new();
        for (key, row) in copies {
            let height = u32::from_be_bytes(key.as_ref().try_into()?);
            write!(lines, "{height} ")?;
            for byte in &row {
                write!(lines, "{byte:02x}")?;
            }
            lines.push('\n');
        }
        fs::write(env::var("ZINDER_REHEARSAL_WALLET_ROWS")?, lines)?;
        Ok(())
    }
}
