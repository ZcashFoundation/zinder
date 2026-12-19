//! Per-height undo index shared by block-keyed consumers.
//!
//! Applying a block writes one index row keyed by its four-byte ascending
//! height. The row concatenates fixed-width entries, one per primary row the
//! block wrote. Reverting the height reads the row back and deletes the primary
//! row each entry names, so a revert never scans the primary keyspace.

use std::error::Error;

use zinder_core::BlockHeight;
use zinder_core::wire::encode_height_key_ascending;

use super::{MaterializedViewConsumerCtx, MaterializedViewConsumerError};
use crate::{MaterializedViewRead, MaterializedViewStoreError};

/// How a revert treats a height that has no undo row.
pub(crate) enum MissingUndoPolicy<E> {
    /// A height without an undo row wrote no primary rows, so reverting it is
    /// a no-op.
    AllowAbsent,
    /// Every applied height writes an undo row, even an empty one, so a
    /// missing row means the view cannot revert that height and must be
    /// rebuilt. The constructor reports the height.
    RequirePresent(fn(u32) -> E),
}

/// One consumer's undo-index layout and error mapping.
pub(crate) struct HeightUndoIndex<const ENTRY_LEN: usize, const KEY_LEN: usize, E> {
    pub(crate) primary_cf: &'static str,
    pub(crate) index_cf: &'static str,
    pub(crate) missing: MissingUndoPolicy<E>,
    /// Reports an undo row whose length is not a whole number of entries.
    pub(crate) malformed: fn(u32, usize) -> E,
    /// Rebuilds the primary key one entry names at `height`.
    pub(crate) primary_key: fn(BlockHeight, &[u8; ENTRY_LEN]) -> [u8; KEY_LEN],
}

impl<const ENTRY_LEN: usize, const KEY_LEN: usize, E> HeightUndoIndex<ENTRY_LEN, KEY_LEN, E>
where
    E: Error + Send + Sync + 'static,
{
    /// Stages the undo row for `height`; `entries` concatenates one entry per
    /// primary row the block wrote.
    pub(crate) fn stage(
        &self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
        height: BlockHeight,
        entries: Vec<u8>,
    ) -> Result<(), MaterializedViewStoreError> {
        let index_cf = ctx.store.consumer_column_family(self.index_cf)?;
        ctx.batch
            .put_cf(&index_cf, encode_height_key_ascending(height), entries);
        Ok(())
    }

    /// Stages the deletes that revert every primary row `height` wrote.
    pub(crate) fn revert(
        &self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
        height: BlockHeight,
    ) -> Result<(), MaterializedViewConsumerError> {
        let index_key = encode_height_key_ascending(height);
        let Some(payload) = ctx.store.get_consumer(self.index_cf, &index_key)? else {
            return match self.missing {
                MissingUndoPolicy::AllowAbsent => Ok(()),
                MissingUndoPolicy::RequirePresent(missing) => {
                    Err(Box::new(missing(height.value())))
                }
            };
        };
        let (entries, remainder) = payload.as_chunks::<ENTRY_LEN>();
        if !remainder.is_empty() {
            return Err(Box::new((self.malformed)(height.value(), payload.len())));
        }
        let primary_cf = ctx.store.consumer_column_family(self.primary_cf)?;
        for entry in entries {
            ctx.batch
                .delete_cf(&primary_cf, (self.primary_key)(height, entry));
        }
        let index_cf = ctx.store.consumer_column_family(self.index_cf)?;
        ctx.batch.delete_cf(&index_cf, index_key);
        Ok(())
    }
}
