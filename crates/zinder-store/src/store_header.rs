//! Storage admission shared by canonical and derived stores.

use rust_rocksdb::{DB, WriteBatch};
use thiserror::Error;

/// Default-family key shared by every `RocksDB` store.
pub const STORE_HEADER_KEY: &[u8] = b"store_header";
/// Presence alone fences normal opens until the migration owner clears the journal.
pub const MIGRATION_JOURNAL_KEY: &[u8] = b"migration_journal";

/// Stable reasons a binary cannot use a store.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum StoreAdmissionError {
    /// A canonical store needs a forward migration.
    #[error("MIGRATION_REQUIRED: migrate the canonical store before starting this binary")]
    MigrationRequired,
    /// The identity is absent or incompatible, or a derived store is obsolete.
    #[error(
        "REBUILD_REQUIRED: missing or incompatible store identity or layout, rebuild the store"
    )]
    RebuildRequired,
    /// A migration raised the minimum supported reader version.
    #[error("STORE_NEWER_THAN_BINARY: use a binary that supports the store's compatibility floor")]
    StoreNewerThanBinary,
    /// A migration has exclusive ownership of the store.
    #[error("MIGRATION_IN_PROGRESS: finish or abort the migration before opening the store")]
    MigrationInProgress,
}

impl StoreAdmissionError {
    /// Whether any reader can wait for admission without restarting.
    #[must_use]
    pub const fn is_retryable(self) -> bool {
        match self {
            Self::MigrationInProgress => true,
            Self::MigrationRequired | Self::RebuildRequired | Self::StoreNewerThanBinary => false,
        }
    }

    /// Wallet readers can also wait for the projector to publish a READY replacement.
    #[must_use]
    pub const fn is_retryable_for_wallet_reader(self) -> bool {
        self.is_retryable() || matches!(self, Self::RebuildRequired)
    }
}

/// The immutable prefix of every storage layout. The `RocksDB` representation is
/// the identity bytes followed by two big-endian u16s, independent of row codecs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreHeader {
    /// Stable name of the storage lineage.
    pub identity: &'static [u8],
    /// Physical schema written by this implementation.
    pub schema_version: u16,
    /// Oldest binary schema allowed to open this layout.
    pub compat_floor: u16,
}

impl StoreHeader {
    /// Checks the persisted header before interpreting any layout-dependent fields.
    pub fn admit(
        self,
        identity: &[u8],
        schema_version: u16,
        compat_floor: u16,
        migrating: bool,
    ) -> Result<(), StoreAdmissionError> {
        if migrating {
            return Err(StoreAdmissionError::MigrationInProgress);
        }
        self.admit_with_path(
            identity,
            schema_version,
            compat_floor,
            crate::canonical_store::migration::has_path,
        )
    }

    fn admit_with_path(
        self,
        identity: &[u8],
        schema_version: u16,
        compat_floor: u16,
        path: fn(u16, u16) -> bool,
    ) -> Result<(), StoreAdmissionError> {
        if identity != self.identity || compat_floor == 0 || compat_floor > schema_version {
            return Err(StoreAdmissionError::RebuildRequired);
        }
        if self.schema_version < compat_floor {
            return Err(StoreAdmissionError::StoreNewerThanBinary);
        }
        if self.schema_version > schema_version {
            return Err(
                if self.identity == crate::CANONICAL_STORE_IDENTITY.as_bytes()
                    && path(schema_version, self.schema_version)
                {
                    StoreAdmissionError::MigrationRequired
                } else {
                    StoreAdmissionError::RebuildRequired
                },
            );
        }
        Ok(())
    }

    /// Stages the header atomically with its control, manifest, or repair journal.
    pub fn initialize(self, batch: &mut WriteBatch) {
        let mut bytes = self.identity.to_vec();
        bytes.extend_from_slice(&self.schema_version.to_be_bytes());
        bytes.extend_from_slice(&self.compat_floor.to_be_bytes());
        batch.put(STORE_HEADER_KEY, bytes);
    }

    /// Returns the admitted on-disk version, retaining the caller's typed I/O errors.
    pub fn admit_rocksdb<E: From<StoreAdmissionError>>(
        self,
        db: &DB,
        read_error: impl Fn(rust_rocksdb::Error) -> E,
    ) -> Result<u16, E> {
        self.admit_rocksdb_with_journal(db, |_| None, read_error)
    }

    /// Allows a known repair only when its journal and exact temporary header
    /// agree in one snapshot. Return `None` to refuse an unknown journal.
    /// Use [`Self::admit_rocksdb`] for normal opens.
    pub fn admit_rocksdb_with_journal<E: From<StoreAdmissionError>>(
        self,
        db: &DB,
        repair_header: impl FnOnce(&[u8]) -> Option<Self>,
        read_error: impl Fn(rust_rocksdb::Error) -> E,
    ) -> Result<u16, E> {
        let snapshot = db.snapshot();
        let repair = snapshot
            .get(MIGRATION_JOURNAL_KEY)
            .map_err(&read_error)?
            .map(|journal| repair_header(&journal).ok_or(StoreAdmissionError::MigrationInProgress))
            .transpose()?;
        let bytes = snapshot
            .get(STORE_HEADER_KEY)
            .map_err(read_error)?
            .ok_or(StoreAdmissionError::RebuildRequired)?;
        let stored = self.decode(&bytes)?;
        if let Some(expected) = repair {
            if stored != expected {
                return Err(StoreAdmissionError::MigrationInProgress.into());
            }
            return Ok(stored.schema_version);
        }
        self.admit(
            stored.identity,
            stored.schema_version,
            stored.compat_floor,
            false,
        )?;
        Ok(stored.schema_version)
    }

    pub(crate) fn decode(self, bytes: &[u8]) -> Result<Self, StoreAdmissionError> {
        let [identity @ .., sh, sl, fh, fl] = bytes else {
            return Err(StoreAdmissionError::RebuildRequired);
        };
        let schema_version = u16::from_be_bytes([*sh, *sl]);
        let compat_floor = u16::from_be_bytes([*fh, *fl]);
        let stored = Self {
            schema_version,
            compat_floor,
            ..self
        };
        stored.admit(identity, schema_version, compat_floor, false)?;
        Ok(stored)
    }
}

#[cfg(test)]
mod tests {
    use super::{StoreAdmissionError, StoreHeader};

    #[test]
    fn only_an_active_migration_can_clear_without_restarting_the_reader() {
        for (refusal, retry) in [
            (StoreAdmissionError::MigrationRequired, false),
            (StoreAdmissionError::RebuildRequired, false),
            (StoreAdmissionError::StoreNewerThanBinary, false),
            (StoreAdmissionError::MigrationInProgress, true),
        ] {
            assert_eq!(refusal.is_retryable(), retry, "{refusal}");
        }
    }

    #[test]
    fn only_a_matching_identity_and_inclusive_compatibility_window_admit() {
        let binary = StoreHeader {
            identity: crate::CANONICAL_STORE_IDENTITY.as_bytes(),
            schema_version: 2,
            compat_floor: 1,
        };
        for (schema, floor, expected) in [
            (1, 1, Err(StoreAdmissionError::RebuildRequired)),
            (2, 1, Ok(())),
            (2, 2, Ok(())),
            (3, 2, Ok(())),
            (3, 3, Err(StoreAdmissionError::StoreNewerThanBinary)),
            (2, 3, Err(StoreAdmissionError::RebuildRequired)),
            (2, 0, Err(StoreAdmissionError::RebuildRequired)),
        ] {
            assert_eq!(
                binary.admit(binary.identity, schema, floor, false),
                expected
            );
            assert_eq!(
                binary.admit(binary.identity, schema, floor, true),
                Err(StoreAdmissionError::MigrationInProgress)
            );
        }
        assert_eq!(
            binary.admit_with_path(binary.identity, 1, 1, |from, to| (from, to) == (1, 2)),
            Err(StoreAdmissionError::MigrationRequired)
        );
        let wallet = StoreHeader {
            identity: b"wallet",
            ..binary
        };
        assert_eq!(
            wallet.admit(wallet.identity, 1, 1, false),
            Err(StoreAdmissionError::RebuildRequired)
        );
        assert_eq!(
            binary.admit(b"wallet", 2, 1, false),
            Err(StoreAdmissionError::RebuildRequired)
        );
    }
}
