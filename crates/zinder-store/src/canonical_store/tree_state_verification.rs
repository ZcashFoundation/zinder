//! Verifying stored tree-state checkpoints in full.
//!
//! A stored tree-state read serves a checkpoint row after checking only its
//! framing, so a served row rests on the checks made when it was written and
//! on the storage engine's own checksums. Verification reads settled rows
//! again and checks each one as a writer does:
//! [`verify_stored_tree_state_checkpoint`] requires every frontier to parse
//! with the official codec, be its canonical encoding, and derive the root
//! stored beside it, the row to carry a frontier for exactly the pools active
//! at its height, and its block time to be the canonical block time at that
//! height. Each storage engine frames its rows and reads the canonical block
//! itself, and both share that check. A caller repeats bounded verifications
//! over settled history, so a damaged row is found within one pass over it.
//!
//! On `RocksDB`, verification reads through a [`RocksDbTreeStateVerifier`], a
//! canonical secondary that bypasses the block cache for checkpoints and
//! block headers. Each read of a data block from their table files rechecks
//! its checksum. A checksum failure is reported as damage. If the primary has
//! deleted a table file, the secondary retries after catching up.

use std::{num::NonZeroU32, path::Path};

use rust_rocksdb::{Direction, ErrorKind, IteratorMode};
use thiserror::Error;
use zinder_core::{
    BlockHeight, CommitmentTreeFrontier, CommitmentTreeFrontiers, FinalNoteCommitmentRoot,
    NetworkUpgradeActivations, ShieldedProtocol,
    wire::{ascending_height_key_scan_start, decode_height_key_ascending},
};
use zinder_proto::{v1::ops::CanonicalStoreDamagedDetail, wire::canonical_store_damaged_detail};

use super::{
    CanonicalReorgPolicy, CanonicalSecondaryCatchupOutcome, CanonicalStoreError,
    CanonicalStoreReadyEvidence, RocksDbCanonicalSecondary,
    block_load::{
        CanonicalFamilyValueDecodeError, decode_stored_tree_state_checkpoint, encode_block_position,
    },
    frontier_presence_mismatch,
    publication::column_family,
    reader::{CanonicalServingRead, decode_block_header},
    rocksdb::{
        BLOCK_HEADER_COLUMN_FAMILY, CanonicalStoreAdmissionExpectation, StoredDataAdmission,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY, canonical_verification_column_family_descriptors,
    },
    stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::{RawBlobRetention, RocksDbResourceBudget, StoreRole};

// One RocksDB MultiGet sub-batch. Bound prefetched rows even for a long scan.
const HEADER_READ_BATCH_SIZE: usize = 32;

/// A canonical secondary opened to verify stored tree-state checkpoints.
///
/// It bypasses the block cache for checkpoint and block-header data blocks
/// so that an earlier read cannot mask damage to either table file.
pub struct RocksDbTreeStateVerifier {
    pub(super) secondary: RocksDbCanonicalSecondary,
}

/// What one bounded verification of stored tree-state checkpoints found.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TreeStateCheckpointVerification {
    /// Rows that passed every check.
    pub verified_rows: u32,
    /// The first row that failed a check. Verification stops at it.
    pub mismatch: Option<TreeStateCheckpointMismatch>,
    /// Height the next verification continues from: the row that failed, or
    /// the height above the last row verified.
    pub next_from: BlockHeight,
    /// Whether every row stored from the starting height through the settled
    /// tip passed, so the next verification needs to start over.
    pub reached_settled_tip: bool,
}

/// What verifying the checkpoint stored at one height found.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TreeStateCheckpointRowVerification {
    /// The row passed every check.
    Intact,
    /// No row is stored at the height.
    Absent,
    /// The row failed a check.
    Mismatch(TreeStateCheckpointMismatch),
}

/// A stored tree-state checkpoint that failed verification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TreeStateCheckpointMismatch {
    /// Height the row is stored at. For an
    /// [`TreeStateCheckpointMismatchKind::UnreadableEntry`], the first height
    /// the damage may cover: the height above the last row verified.
    pub height: BlockHeight,
    /// What `height` names.
    pub kind: TreeStateCheckpointMismatchKind,
    /// Pool whose frontier failed, or `None` when the row failed outside any
    /// one frontier, such as a value that ends inside its block time, a
    /// block time that differs from the canonical block's, or a canonical
    /// header that cannot be read to check it against.
    pub pool: Option<ShieldedProtocol>,
    /// The check that failed.
    pub reason: String,
}

/// What the height of a [`TreeStateCheckpointMismatch`] names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TreeStateCheckpointMismatchKind {
    /// The row stored at the height failed a check, or a table block that
    /// holds the row or the canonical header at its height failed its
    /// checksum.
    Row,
    /// A scan could not read an entry as a row: a key that is not a height,
    /// or a table block that fails its checksum. The damage lies at or above
    /// the height.
    UnreadableEntry,
}

/// A verification that stopped on a store error before it found a mismatch
/// or reached the settled tip.
///
/// The rows it verified before the error passed every check, so the next
/// verification continues from [`Self::next_from`] instead of checking them
/// again.
#[derive(Debug, Error)]
#[error("tree-state verification stopped after {verified_rows} intact rows: {source}")]
pub struct TreeStateVerificationError {
    /// Rows that passed every check before the error.
    pub verified_rows: u32,
    /// Height the next verification continues from.
    pub next_from: BlockHeight,
    /// The store error.
    #[source]
    pub source: CanonicalStoreError,
}

impl RocksDbTreeStateVerifier {
    /// Opens a secondary for verification with minimum data requirements and catches it
    /// up to the primary's current state, as
    /// [`RocksDbCanonicalSecondary::open_ready`] does.
    ///
    /// The checkpoint and block-header families keep their indexes in table
    /// readers. The resource budget's open-file limit bounds the number of
    /// these readers.
    #[allow(
        clippy::too_many_arguments,
        reason = "secondary admission keeps both filesystem identities and every immutable canonical contract explicit"
    )]
    pub fn open_ready(
        primary_path: impl AsRef<Path>,
        secondary_path: impl AsRef<Path>,
        expected_network_upgrade_activations: &NetworkUpgradeActivations,
        expected_raw_blob_retention: RawBlobRetention,
        expected_reorg_policy: CanonicalReorgPolicy,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<Self, CanonicalStoreError> {
        RocksDbCanonicalSecondary::open_ready_with_expectation(
            primary_path.as_ref(),
            secondary_path.as_ref(),
            &CanonicalStoreAdmissionExpectation::from_activations(
                expected_network_upgrade_activations,
                StoredDataAdmission::Minimum(
                    super::CanonicalStoreRequirements::for_blob_retention(
                        expected_raw_blob_retention,
                    ),
                ),
                expected_reorg_policy,
            ),
            resource_budget.into(),
            canonical_verification_column_family_descriptors,
        )
        .map(|(mut secondary, admission)| {
            secondary.commit_admission(StoreRole::TreeStateVerificationSecondary, &admission, true);
            Self { secondary }
        })
    }

    /// Publishes this verifier's resource gauges independently of replay and serving readers.
    pub fn record_resource_gauges(&self) {
        self.secondary.bounded_open.record_resource_gauges(
            StoreRole::TreeStateVerificationSecondary,
            &CANONICAL_DATA_COLUMN_FAMILIES,
        );
    }

    /// Catches the secondary up, as
    /// [`RocksDbCanonicalSecondary::try_catch_up`] does.
    pub fn try_catch_up(
        &mut self,
    ) -> Result<CanonicalSecondaryCatchupOutcome, CanonicalStoreError> {
        self.secondary
            .try_catch_up_for_role(StoreRole::TreeStateVerificationSecondary)
    }

    /// Returns the currently admitted READY evidence.
    #[must_use]
    pub const fn ready_evidence(&self) -> CanonicalStoreReadyEvidence {
        self.secondary.ready_evidence()
    }

    /// Verifies up to `max_rows` stored tree-state checkpoints, in height
    /// order, from `from` through the settled tip.
    ///
    /// Each row must decode in full: every frontier parses with the official
    /// codec, is its canonical encoding, and derives the root stored beside
    /// it. It must also carry a frontier for exactly the pools that
    /// `network_upgrade_activations` activates at or below its height, and the
    /// block time of the canonical header at its height, or of the history
    /// predecessor, which has no retained header. The first row that fails is
    /// reported in [`TreeStateCheckpointVerification::mismatch`], as is a row
    /// whose header is missing, does not decode, or sits in a block that
    /// fails its checksum, a key that is not a height, and a table block that
    /// fails its checksum.
    /// Entries above the settled tip are never read, so damage there waits
    /// for the tip to pass it. An error means the store could not be read or
    /// does not admit the activation table.
    pub fn verify_tree_state_checkpoints(
        &self,
        from: BlockHeight,
        max_rows: NonZeroU32,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<TreeStateCheckpointVerification, TreeStateVerificationError> {
        verify_tree_state_checkpoints(&self.secondary, from, max_rows, network_upgrade_activations)
    }

    /// Verifies the checkpoint stored at exactly `height` with the checks
    /// [`Self::verify_tree_state_checkpoints`] applies.
    ///
    /// A block that fails its checksum, whether it holds the row or the
    /// canonical header at its height, is a mismatch of that row. An error
    /// means the store could not be read or does not admit the activation
    /// table.
    pub fn verify_tree_state_checkpoint_at(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<TreeStateCheckpointRowVerification, CanonicalStoreError> {
        verify_tree_state_checkpoint_at(&self.secondary, height, network_upgrade_activations)
    }
}

pub(super) fn verify_tree_state_checkpoint_at(
    store: &impl CanonicalServingRead,
    height: BlockHeight,
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> Result<TreeStateCheckpointRowVerification, CanonicalStoreError> {
    require_admitted_activations(store, network_upgrade_activations)?;
    if store
        .serving_visible_tip_limit()
        .is_some_and(|tip| height > tip)
    {
        return Ok(TreeStateCheckpointRowVerification::Absent);
    }
    match read_checksummed(store, TREE_STATE_CHECKPOINT_COLUMN_FAMILY, height)? {
        ChecksummedRead::Absent => Ok(TreeStateCheckpointRowVerification::Absent),
        ChecksummedRead::Stored(encoded) => {
            verify_row(store, network_upgrade_activations, height, &encoded, || {
                read_checksummed(store, BLOCK_HEADER_COLUMN_FAMILY, height)
            })
            .map(|mismatch| {
                mismatch.map_or(
                    TreeStateCheckpointRowVerification::Intact,
                    TreeStateCheckpointRowVerification::Mismatch,
                )
            })
        }
        ChecksummedRead::Corrupt(source) => Ok(TreeStateCheckpointRowVerification::Mismatch(
            TreeStateCheckpointMismatch {
                height,
                kind: TreeStateCheckpointMismatchKind::Row,
                pool: None,
                reason: format!(
                    "the stored tree_state_checkpoint block holding this height is corrupt: {source}"
                ),
            },
        )),
    }
}

/// Refuses an activation table the store does not admit at or below its
/// settled tip, which would judge each row's pools by another schedule.
fn require_admitted_activations(
    store: &impl CanonicalServingRead,
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> Result<(), CanonicalStoreError> {
    let settled_height = store
        .serving_ready_evidence()
        .sequence_checkpoint
        .through()
        .height;
    if store.serving_admits_activations_through(network_upgrade_activations, settled_height) {
        return Ok(());
    }
    Err(CanonicalStoreError::admission(
        store.serving_open().db.path(),
        "tree-state verification activation table differs from the admitted schedule at or below the settled tip",
    ))
}

fn clamped_settled_height(store: &impl CanonicalServingRead) -> BlockHeight {
    let settled = store
        .serving_ready_evidence()
        .sequence_checkpoint
        .through()
        .height;
    store
        .serving_visible_tip_limit()
        .map_or(settled, |tip| settled.min(tip))
}

pub(super) fn verify_tree_state_checkpoints(
    store: &impl CanonicalServingRead,
    from: BlockHeight,
    max_rows: NonZeroU32,
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> Result<TreeStateCheckpointVerification, TreeStateVerificationError> {
    let mut verification = TreeStateCheckpointVerification {
        verified_rows: 0,
        mismatch: None,
        next_from: from,
        reached_settled_tip: false,
    };
    let interrupted =
        |verification: &TreeStateCheckpointVerification, source| TreeStateVerificationError {
            verified_rows: verification.verified_rows,
            next_from: verification.next_from,
            source,
        };
    require_admitted_activations(store, network_upgrade_activations)
        .map_err(|source| interrupted(&verification, source))?;
    let upper_bound = clamped_settled_height(store);
    let db = &store.serving_open().db;
    let checkpoint_family = column_family(db, TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
        .map_err(|source| interrupted(&verification, source))?;
    let header_family = column_family(db, BLOCK_HEADER_COLUMN_FAMILY)
        .map_err(|source| interrupted(&verification, source))?;
    let mut checkpoint_read_options =
        store.serving_read_options(super::uncached_bounded_read_options());
    checkpoint_read_options.set_verify_checksums(true);
    // A scan of heights through the settled tip ends where a scan from the
    // height above it starts, so it never reads an entry above settlement,
    // a key that extends the settled tip's key included.
    if let Some(above_settled) = upper_bound.next() {
        checkpoint_read_options
            .set_iterate_upper_bound(ascending_height_key_scan_start(above_settled));
    }
    let start = ascending_height_key_scan_start(from);
    let mut entries = db
        .iterator_cf_opt(
            &checkpoint_family,
            checkpoint_read_options,
            IteratorMode::From(&start, Direction::Forward),
        )
        .map(scanned_entry)
        .peekable();
    let mut batch = Vec::with_capacity(HEADER_READ_BATCH_SIZE);
    let ctx = store.serving_context();
    while verification.verified_rows < max_rows.get() {
        ctx.check_snapshot_expired()
            .map_err(|source| interrupted(&verification, source))?;
        let remaining = max_rows.get() - verification.verified_rows;
        read_checkpoint_batch(&mut entries, remaining, &mut batch);
        if batch.is_empty() {
            break;
        }
        if let Some(mismatch) = verify_checkpoint_batch(
            store,
            &header_family,
            network_upgrade_activations,
            &batch,
            &mut verification,
        )
        .map_err(|source| interrupted(&verification, source))?
        {
            verification.mismatch = Some(mismatch);
            return Ok(verification);
        }
    }

    // At the row limit, distinguish the settled end from a further row or a damaged key.
    match entries
        .next()
        .transpose()
        .map_err(|source| interrupted(&verification, source))?
    {
        None => verification.reached_settled_tip = true,
        Some(ScannedEntry::Row { .. }) => {}
        Some(ScannedEntry::Unreadable { reason }) => {
            verification.mismatch = Some(TreeStateCheckpointMismatch {
                height: verification.next_from,
                kind: TreeStateCheckpointMismatchKind::UnreadableEntry,
                pool: None,
                reason,
            });
        }
    }
    Ok(verification)
}

fn read_checkpoint_batch(
    entries: &mut std::iter::Peekable<
        impl Iterator<Item = Result<ScannedEntry, CanonicalStoreError>>,
    >,
    remaining: u32,
    batch: &mut Vec<(BlockHeight, Box<[u8]>)>,
) {
    let limit = HEADER_READ_BATCH_SIZE.min(usize::try_from(remaining).unwrap_or(usize::MAX));
    batch.clear();
    // Leave the first scan error pending until all earlier rows have been checked.
    while batch.len() < limit
        && let Some(row) = entries.next_if_map(|entry| match entry {
            Ok(ScannedEntry::Row { height, encoded }) => Ok((height, encoded)),
            other => Err(other),
        })
    {
        batch.push(row);
    }
}

fn verify_checkpoint_batch(
    store: &impl CanonicalServingRead,
    header_family: &impl rust_rocksdb::AsColumnFamilyRef,
    network_upgrade_activations: &NetworkUpgradeActivations,
    batch: &[(BlockHeight, Box<[u8]>)],
    verification: &mut TreeStateCheckpointVerification,
) -> Result<Option<TreeStateCheckpointMismatch>, CanonicalStoreError> {
    let predecessor = store.serving_build_plan().history_predecessor();
    // Checkpoint and header keys use the same ascending height encoding.
    // The predecessor has no retained header, and sparse gaps need no reads.
    let keys: Vec<_> = batch
        .iter()
        .filter(|(height, _)| *height != predecessor.block_id.height)
        .map(|(height, _)| encode_block_position(*height))
        .collect();
    let mut options = store.serving_read_options(super::uncached_bounded_read_options());
    options.set_verify_checksums(true);
    let mut headers = store
        .serving_open()
        .db
        .batched_multi_get_cf_slice_opt(
            header_family,
            keys.iter().map(<[u8; 4]>::as_slice),
            true,
            &options,
        )
        .into_iter();
    for (height, encoded) in batch {
        let mismatch = verify_row(store, network_upgrade_activations, *height, encoded, || {
            let outcome = headers.next().ok_or_else(|| {
                CanonicalStoreError::publication(
                    "tree-state verification is missing a batched header result",
                )
            })?;
            classify_checksummed_read(outcome)
        })?;
        if let Some(mismatch) = mismatch {
            verification.next_from = *height;
            return Ok(Some(mismatch));
        }
        verification.verified_rows += 1;
        verification.next_from = height.next().ok_or_else(|| {
            CanonicalStoreError::publication("tree-state verification height exceeds u32::MAX")
        })?;
    }
    Ok(None)
}

/// One entry a verification scan read.
enum ScannedEntry {
    /// A row stored at a height.
    Row {
        height: BlockHeight,
        encoded: Box<[u8]>,
    },
    /// Damage that keeps the entry from being checked as a row: a key that
    /// is not a height, or a table block that fails its checksum.
    Unreadable { reason: String },
}

/// A key and value as a `RocksDB` iterator yields them.
type IteratedEntry = (Box<[u8]>, Box<[u8]>);

/// Classifies one entry of the scan, keeping a missing table file and every
/// other store failure apart from damage.
fn scanned_entry(
    entry: Result<IteratedEntry, rust_rocksdb::Error>,
) -> Result<ScannedEntry, CanonicalStoreError> {
    match entry {
        Ok((key, encoded)) => Ok(decode_height_key_ascending(&key).map_or_else(
            |_| ScannedEntry::Unreadable {
                reason: "a tree_state_checkpoint key at or above this height is not a height"
                    .to_owned(),
            },
            |height| ScannedEntry::Row { height, encoded },
        )),
        Err(source) if source.kind() == ErrorKind::Corruption => Ok(ScannedEntry::Unreadable {
            reason: format!(
                "a stored tree_state_checkpoint block at or above this height is corrupt: {source}"
            ),
        }),
        Err(source) => Err(CanonicalStoreError::RocksDbOperation {
            operation: "tree-state verification read",
            source,
        }),
    }
}

/// Consume the header result only after the checkpoint itself passes. A
/// damaged row takes precedence over any failure reading its header.
fn verify_row<Bytes: AsRef<[u8]>>(
    store: &impl CanonicalServingRead,
    network_upgrade_activations: &NetworkUpgradeActivations,
    height: BlockHeight,
    encoded: &[u8],
    read_header: impl FnOnce() -> Result<ChecksummedRead<Bytes>, CanonicalStoreError>,
) -> Result<Option<TreeStateCheckpointMismatch>, CanonicalStoreError> {
    let (block_time_seconds, frontiers) = match decode_stored_tree_state_checkpoint(encoded) {
        Ok(decoded) => decoded,
        Err(error) => {
            return Ok(Some(TreeStateCheckpointMismatch {
                height,
                kind: TreeStateCheckpointMismatchKind::Row,
                pool: error.protocol(),
                reason: error.to_string(),
            }));
        }
    };
    verify_stored_tree_state_checkpoint(
        StoredTreeStateCheckpoint {
            height,
            block_time_seconds,
            frontiers,
        },
        network_upgrade_activations,
        || {
            let predecessor = store.serving_build_plan().history_predecessor();
            if height == predecessor.block_id.height {
                return Ok(CanonicalCheckpointBlock::BlockTime(i64::from(
                    predecessor.block_time_seconds,
                )));
            }
            Ok(canonical_header_block(height, read_header()?))
        },
    )
}

fn canonical_header_block(
    height: BlockHeight,
    read: ChecksummedRead<impl AsRef<[u8]>>,
) -> CanonicalCheckpointBlock {
    let encoded = match read {
        ChecksummedRead::Stored(encoded) => encoded,
        ChecksummedRead::Absent => {
            return CanonicalCheckpointBlock::Unusable(
                "no canonical block header is stored at the checkpoint's height".to_owned(),
            );
        }
        ChecksummedRead::Corrupt(source) => {
            return CanonicalCheckpointBlock::Unusable(format!(
                "the stored block_header block holding the checkpoint's height is corrupt: {source}"
            ));
        }
    };
    match decode_block_header(height, encoded.as_ref()) {
        Ok(header) => CanonicalCheckpointBlock::BlockTime(header.block_time),
        Err(error) => CanonicalCheckpointBlock::Unusable(format!(
            "the canonical block header at the checkpoint's height does not decode: {error}"
        )),
    }
}

/// One stored tree-state checkpoint row as its storage engine framed it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredTreeStateCheckpoint {
    /// Height the row is stored at.
    pub height: BlockHeight,
    /// Block time the row records, in Unix seconds.
    pub block_time_seconds: u32,
    /// The Sapling, Orchard, and Ironwood frontiers the row stores, in that
    /// order, each `None` when the row stores none for that pool.
    pub frontiers: [Option<StoredCheckpointFrontier>; 3],
}

/// One frontier a stored checkpoint row holds, not yet validated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredCheckpointFrontier {
    /// Root stored beside the frontier, in Zebra RPC display order.
    pub final_root: FinalNoteCommitmentRoot,
    /// Stored `finalState` bytes.
    pub final_state: Vec<u8>,
}

/// The canonical block a stored checkpoint row must match, as its storage
/// engine read it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CanonicalCheckpointBlock {
    /// The canonical block time at the row's height, in Unix seconds.
    BlockTime(i64),
    /// The canonical block cannot vouch for the row, for this reason: its
    /// header is missing, damaged, or names another block than the row.
    Unusable(String),
}

/// Checks one stored checkpoint row as a writer checks the checkpoint it
/// stores.
///
/// Every frontier must parse with the official codec, be its canonical
/// encoding, and derive the root stored beside it. The row must carry a
/// frontier for exactly the pools `network_upgrade_activations` activates at
/// or below its height, and the block time of the canonical block at its
/// height, which `canonical_block` reads only once every other check passes.
/// Returns the first check that fails, or the error `canonical_block`
/// returns.
pub fn verify_stored_tree_state_checkpoint<Error>(
    row: StoredTreeStateCheckpoint,
    network_upgrade_activations: &NetworkUpgradeActivations,
    canonical_block: impl FnOnce() -> Result<CanonicalCheckpointBlock, Error>,
) -> Result<Option<TreeStateCheckpointMismatch>, Error> {
    let height = row.height;
    let mismatch = |pool, reason| TreeStateCheckpointMismatch {
        height,
        kind: TreeStateCheckpointMismatchKind::Row,
        pool,
        reason,
    };
    let frontiers = match validated_frontiers(row.frontiers) {
        Ok(frontiers) => frontiers,
        Err(error) => return Ok(Some(mismatch(error.protocol(), error.to_string()))),
    };
    if let Some(presence) =
        frontier_presence_mismatch(network_upgrade_activations, height, &frontiers)
    {
        return Ok(Some(mismatch(
            Some(presence.protocol),
            format!("the checkpoint {}", presence.describe()),
        )));
    }
    let canonical_block_time = match canonical_block()? {
        CanonicalCheckpointBlock::BlockTime(block_time) => block_time,
        CanonicalCheckpointBlock::Unusable(reason) => return Ok(Some(mismatch(None, reason))),
    };
    let block_time_seconds = row.block_time_seconds;
    Ok((canonical_block_time != i64::from(block_time_seconds)).then(|| {
        mismatch(
            None,
            format!(
                "the checkpoint block time {block_time_seconds} differs from the canonical block time {canonical_block_time}"
            ),
        )
    }))
}

/// Validates each stored frontier for the pool whose position holds it.
fn validated_frontiers(
    [sapling, orchard, ironwood]: [Option<StoredCheckpointFrontier>; 3],
) -> Result<CommitmentTreeFrontiers, CanonicalFamilyValueDecodeError> {
    let validate = |protocol, stored: Option<StoredCheckpointFrontier>| {
        stored
            .map(|stored| {
                CommitmentTreeFrontier::from_canonical_final_state(
                    protocol,
                    stored.final_root,
                    stored.final_state,
                )
                .map_err(|source| {
                    CanonicalFamilyValueDecodeError::InvalidFrontier { protocol, source }
                })
            })
            .transpose()
    };
    CommitmentTreeFrontiers::from_validated_parts(
        validate(ShieldedProtocol::Sapling, sapling)?,
        validate(ShieldedProtocol::Orchard, orchard)?,
        validate(ShieldedProtocol::Ironwood, ironwood)?,
    )
    .map_err(|source| CanonicalFamilyValueDecodeError::MisplacedFrontier { source })
}

/// Damage the tree-state verification pass found in a canonical store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalStoreDamage {
    /// Where the damage is.
    pub site: CanonicalStoreDamageSite,
    /// Pool whose frontier failed, or `None` when the row failed outside any
    /// one pool.
    pub pool: Option<ShieldedProtocol>,
}

/// Where the verification pass found damage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CanonicalStoreDamageSite {
    /// The checkpoint row stored at this height failed verification. The
    /// damage clears only once a row stored at this height passes.
    Row(BlockHeight),
    /// An entry the pass could not read as a row, such as a key that is not
    /// a height or a block that fails its checksum, lies at or above this
    /// height.
    AtOrAbove(BlockHeight),
    /// The pass cannot read the record of its last verification, so it
    /// cannot tell where damage it found before it restarted is. The damage
    /// clears only once a full cycle passes.
    Unknown,
}

impl CanonicalStoreDamage {
    /// Damage behind a verification record that cannot be read.
    pub const UNKNOWN: Self = Self {
        site: CanonicalStoreDamageSite::Unknown,
        pool: None,
    };

    /// Returns the height the damage is reported at, or `None` when it is
    /// unknown.
    #[must_use]
    pub const fn height(self) -> Option<BlockHeight> {
        match self.site {
            CanonicalStoreDamageSite::Row(height) | CanonicalStoreDamageSite::AtOrAbove(height) => {
                Some(height)
            }
            CanonicalStoreDamageSite::Unknown => None,
        }
    }

    /// Returns the detail a reader refuses traffic with for this damage.
    #[must_use]
    pub fn detail(self) -> CanonicalStoreDamagedDetail {
        canonical_store_damaged_detail(self.height(), self.pool)
    }
}

impl From<&TreeStateCheckpointMismatch> for CanonicalStoreDamage {
    fn from(mismatch: &TreeStateCheckpointMismatch) -> Self {
        Self {
            site: match mismatch.kind {
                TreeStateCheckpointMismatchKind::Row => {
                    CanonicalStoreDamageSite::Row(mismatch.height)
                }
                TreeStateCheckpointMismatchKind::UnreadableEntry => {
                    CanonicalStoreDamageSite::AtOrAbove(mismatch.height)
                }
            },
            pool: mismatch.pool,
        }
    }
}

/// What a read of the value stored at one height found, with the checksum of
/// every block it read verified.
enum ChecksummedRead<Bytes> {
    /// No value is stored at the height.
    Absent,
    /// The stored value.
    Stored(Bytes),
    /// The table block holding the height fails its checksum.
    Corrupt(rust_rocksdb::Error),
}

fn classify_checksummed_read<Bytes>(
    outcome: Result<Option<Bytes>, rust_rocksdb::Error>,
) -> Result<ChecksummedRead<Bytes>, CanonicalStoreError> {
    match outcome {
        Ok(None) => Ok(ChecksummedRead::Absent),
        Ok(Some(encoded)) => Ok(ChecksummedRead::Stored(encoded)),
        Err(source) if source.kind() == ErrorKind::Corruption => {
            Ok(ChecksummedRead::Corrupt(source))
        }
        Err(source) => Err(CanonicalStoreError::RocksDbOperation {
            operation: "tree-state verification read",
            source,
        }),
    }
}

/// Reads the value `family_name` stores at `height`, keeping a block that
/// fails its checksum apart from every other store failure, such as a table
/// file compacted away under the secondary.
fn read_checksummed(
    store: &impl CanonicalServingRead,
    family_name: &'static str,
    height: BlockHeight,
) -> Result<ChecksummedRead<Vec<u8>>, CanonicalStoreError> {
    let db = &store.serving_open().db;
    let family = column_family(db, family_name)?;
    let mut read_options = store.serving_read_options(super::uncached_bounded_read_options());
    read_options.set_verify_checksums(true);
    classify_checksummed_read(db.get_cf_opt(&family, encode_block_position(height), &read_options))
}
