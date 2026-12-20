//! In-place schema upgrades of a real canonical store.

use std::{cell::Cell, collections::BTreeSet, path::Path};

use rust_rocksdb::{DB, IteratorMode, Options};
use tempfile::TempDir;
use zinder_core::Network;

use super::{
    FamilyBackfill, SchemaUpgrade, is_construction_set_with, steps, support_with, upgrade_with,
};
use crate::{
    RocksDbResourceBudget,
    canonical_store::{
        CanonicalStoreError, RocksDbCanonicalStore,
        rocksdb::{BLOCK_HASH_INDEX_COLUMN_FAMILY, BLOCK_HEADER_COLUMN_FAMILY},
        schema_open_tests::{
            NETWORK, TestResult, closed_store, disposition, header, load, open_reader, open_writer,
            schema,
        },
    },
    schema_admission::{Disposition, RefusalReason},
    store_header_file::observe,
};

const HASHES: &str = "test_header_hash";
const COPIES: &str = "test_hash_copy";
type Rows = Vec<(Box<[u8]>, Box<[u8]>)>;

fn binary_schema() -> u16 {
    RocksDbCanonicalStore::schema_support().schema().get()
}

/// Adds two sample steps above this binary's schema: the first stores each
/// header's hash, and the second copies the hash index.
fn sample_steps() -> TestResult<Vec<FamilyBackfill>> {
    let from = binary_schema();
    let hashes = FamilyBackfill::new(
        schema(from)?,
        (BLOCK_HEADER_COLUMN_FAMILY, HASHES),
        "block hash",
        |_, encoded| Ok(encoded.iter().take(32).copied().collect()),
    );
    let copies = FamilyBackfill::new(
        schema(from + 1)?,
        (BLOCK_HASH_INDEX_COLUMN_FAMILY, COPIES),
        "same row",
        |_, encoded| Ok(encoded.to_vec()),
    );
    Ok([hashes, copies].into_iter().flatten().collect())
}

fn upgrade(path: &Path, steps: &[FamilyBackfill]) -> Result<SchemaUpgrade, CanonicalStoreError> {
    upgrade_with(
        path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        steps,
        &|| false,
    )
}

/// Every family of the closed store with its rows.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn families(path: &Path) -> TestResult<Vec<(String, Rows)>> {
    let mut names = DB::list_cf(&Options::default(), path)?;
    names.sort();
    let db = DB::open_cf_for_read_only(&Options::default(), path, &names, false)?;
    let mut families = Vec::new();
    for name in names {
        let family = db.cf_handle(&name).ok_or("family absent")?;
        let rows = db
            .iterator_cf(&family, IteratorMode::Start)
            .collect::<Result<Rows, _>>()?;
        drop(family);
        families.push((name, rows));
    }
    Ok(families)
}

fn rows(families: &[(String, Rows)], name: &str) -> TestResult<Rows> {
    families
        .iter()
        .find(|(family, _)| family == name)
        .map(|(_, rows)| rows.clone())
        .ok_or_else(|| format!("no family {name}").into())
}

/// Checks the result of both steps against the store before them.
fn assert_upgraded(path: &Path, before: &[(String, Rows)]) -> TestResult {
    let after = families(path)?;
    for (name, source_rows) in before {
        assert_eq!(&rows(&after, name)?, source_rows, "{name}");
    }
    let headers = rows(before, BLOCK_HEADER_COLUMN_FAMILY)?;
    assert!(headers.len() > super::BATCH_ROWS, "the step needs batches");
    let hashes: Vec<_> = headers
        .into_iter()
        .map(|(key, encoded)| (key, encoded.iter().take(32).copied().collect()))
        .collect();
    assert_eq!(rows(&after, HASHES)?, hashes);
    assert_eq!(
        rows(&after, COPIES)?,
        rows(before, BLOCK_HASH_INDEX_COLUMN_FAMILY)?
    );
    assert_eq!(after.len(), before.len() + 2);
    Ok(())
}

#[test]
fn the_steps_of_this_binary_form_one_chain() {
    assert_eq!(
        support_with(&steps()),
        Some(RocksDbCanonicalStore::schema_support())
    );
}

#[test]
fn a_manifest_keeps_the_families_of_the_schema_that_built_the_store() -> TestResult {
    let steps = sample_steps()?;
    let current: BTreeSet<&str> = ["base", HASHES, COPIES].into();
    let accepts = |families: &[&'static str]| {
        is_construction_set_with(&families.iter().copied().collect(), current.clone(), &steps)
    };
    assert!(accepts(&["base"]));
    assert!(accepts(&["base", HASHES]));
    assert!(accepts(&["base", HASHES, COPIES]));
    // No schema had the second step's family without the first one's.
    assert!(!accepts(&["base", COPIES]));
    assert!(!accepts(&[HASHES]));
    Ok(())
}

#[test]
fn an_upgrade_runs_every_step_and_keeps_the_source_rows() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let steps = sample_steps()?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::NotPending);
    assert!(!path.exists());

    closed_store(&path)?;
    let before = families(&path)?;
    assert_eq!(upgrade(&path, &[])?, SchemaUpgrade::NotPending);
    let target = binary_schema() + 2;
    let upgraded = header(NETWORK, target, target)?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::Finished(upgraded));
    assert_upgraded(&path, &before)?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::NotPending);

    // The floor now refuses this binary, which knows only schema 1.
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(_)
    ));
    Ok(())
}

#[test]
fn a_stopped_upgrade_fences_the_store_and_continues() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let before = families(&path)?;
    let steps = sample_steps()?;
    let asked = Cell::new(0);
    let stopped = upgrade_with(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &steps,
        &|| asked.replace(asked.get() + 1) == 1,
    )?;
    assert_eq!(stopped, SchemaUpgrade::Stopped);
    assert_eq!(
        rows(&families(&path)?, HASHES)?.len(),
        super::BATCH_ROWS,
        "one batch is durable"
    );
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(_)
    ));
    // The finished step will not admit this binary's schema, so its reader
    // does not wait for it.
    assert!(matches!(
        disposition(open_reader(&path, &temporary.path().join("secondary"))?)?,
        Disposition::Refuse(RefusalReason::StoreNewerThanBinary { .. })
    ));

    // A binary whose step has the same versions but other rows must not
    // continue this one.
    let other = FamilyBackfill::new(
        schema(binary_schema())?,
        (BLOCK_HEADER_COLUMN_FAMILY, HASHES),
        "another row",
        |_, encoded| Ok(encoded.to_vec()),
    )
    .ok_or("invalid step")?;
    let recorded = observe(&path)?;
    assert_eq!(upgrade(&path, &[other])?, SchemaUpgrade::NotPending);
    assert_eq!(observe(&path)?, recorded);

    assert!(matches!(
        upgrade(&path, &steps)?,
        SchemaUpgrade::Finished(_)
    ));
    assert_upgraded(&path, &before)
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test creates a raw RocksDB column family directly to exercise upgrade or corruption behavior; test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn a_store_that_cannot_be_upgraded_records_no_journal() -> TestResult {
    let temporary = TempDir::new()?;
    let steps = sample_steps()?;

    let building = temporary.path().join("building");
    drop(load(&building)?);
    let recorded = observe(&building)?;
    assert!(matches!(
        upgrade(&building, &steps),
        Err(CanonicalStoreError::StoreNotReady { .. })
    ));
    assert_eq!(observe(&building)?, recorded);

    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let recorded = observe(&path)?;
    let writer = open_writer(&path)??;
    assert!(matches!(
        upgrade(&path, &steps),
        Err(CanonicalStoreError::RocksDbOperation { .. })
    ));
    drop(writer);
    assert_eq!(
        upgrade_with(
            &path,
            Network::ZcashMainnet,
            RocksDbResourceBudget::for_local_tests(),
            &steps,
            &|| false,
        )?,
        SchemaUpgrade::NotPending
    );

    // A family no finished or recorded step explains.
    let names = DB::list_cf(&Options::default(), &path)?;
    DB::open_cf(&Options::default(), &path, &names)?.create_cf(HASHES, &Options::default())?;
    assert!(matches!(
        upgrade(&path, &steps),
        Err(CanonicalStoreError::AdmissionRefused { .. })
    ));
    assert_eq!(observe(&path)?, recorded);
    Ok(())
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_after_journal_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.after_journal")
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_after_family_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.after_family")
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_after_batch_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.after_batch")
}

#[cfg(unix)]
#[test]
fn an_upgrade_killed_before_header_continues() -> TestResult {
    kill_and_continue("canonical.schema_upgrade.before_header")
}

#[cfg(unix)]
fn kill_and_continue(crash_point: &str) -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let before = families(&path)?;
    zinder_testkit::process_crash::run_crash_child(
        "canonical_store::schema_upgrade::tests::upgrade_crash_child_process",
        &path,
        crash_point,
    )?;
    assert!(matches!(
        disposition(open_writer(&path)?)?,
        Disposition::Refuse(_)
    ));
    assert!(matches!(
        upgrade(&path, &sample_steps()?)?,
        SchemaUpgrade::Finished(_)
    ));
    assert_upgraded(&path, &before)
}

#[cfg(unix)]
#[test]
fn upgrade_crash_child_process() -> TestResult {
    let Some(child) = zinder_testkit::process_crash::crash_child() else {
        return Ok(());
    };
    upgrade(child.store_path(), &sample_steps()?)?;
    Err("the crash point did not abort".into())
}

#[test]
fn upgrade_schema_refuses_while_canonical_build_lock_is_held() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    closed_store(&path)?;
    let before = families(&path)?;
    let header_before = std::fs::read(path.join(crate::store_header_file::STORE_HEADER_FILE_NAME))?;
    let held = crate::CanonicalBuildLock::acquire(&path)?;
    let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

    let error = RocksDbCanonicalStore::upgrade_schema(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        || false,
    )
    .err()
    .ok_or("upgrade_schema must refuse while the canonical build lock is held")?;
    assert!(matches!(
        &error,
        CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
    ));
    assert!(error.to_string().contains("canonical build lock"));
    assert_eq!(families(&path)?, before);
    assert_eq!(
        std::fs::read(path.join(crate::store_header_file::STORE_HEADER_FILE_NAME))?,
        header_before
    );

    drop(held);
    assert_eq!(
        RocksDbCanonicalStore::upgrade_schema(
            &path,
            NETWORK,
            RocksDbResourceBudget::for_local_tests(),
            || false,
        )?,
        SchemaUpgrade::NotPending
    );
    Ok(())
}

#[test]
fn upgrade_schema_with_lock_rejects_unrelated_canonical_build_lock() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let other_lock = crate::CanonicalBuildLock::acquire(temporary.path().join("other"))?;
    let error = RocksDbCanonicalStore::upgrade_schema_with_lock(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &other_lock,
        || false,
    )
    .err()
    .ok_or("upgrade_schema_with_lock must reject an unrelated lock")?;
    assert!(matches!(
        error,
        CanonicalStoreError::BuildLockMismatch { .. }
    ));
    assert!(!path.exists());
    Ok(())
}

#[cfg(zinder_migration_rehearsal)]
mod cursor_continuity {
    use std::{num::NonZeroU32, path::Path};

    use rust_rocksdb::{DB, Options};
    use tempfile::TempDir;
    use zinder_core::{BlockHeight, BlockId, Network, UnixTimestampMillis};

    use super::{TestResult, header, schema};
    use crate::{
        CanonicalStoreRequirements, ChainEvent, ChainEventHistoryRequest, ChainEventStreamFamily,
        EventStreamStartPosition, RawBlobRetention, RocksDbResourceBudget, StreamCursorTokenV1,
        canonical_store::{
            CanonicalLiveAppend, CanonicalLiveReplacement, CanonicalReorgPolicy,
            RocksDbCanonicalSecondary, RocksDbCanonicalStore,
            live_replacement_tests::{published_store, replacement_block, replacement_suffix},
            rehearsal_step::BLOCK_SUMMARY_COLUMN_FAMILY,
            schema_upgrade::SchemaUpgrade,
            test_network_upgrade_activations,
        },
        store_header_file::{Rebuild, replace},
    };

    const NETWORK: Network = Network::ZcashTestnet;
    const REORG_WINDOW: u32 = 6;

    fn open_writer(path: &Path) -> TestResult<RocksDbCanonicalStore> {
        let activations = test_network_upgrade_activations(NETWORK)?;
        let policy = CanonicalReorgPolicy::new(REORG_WINDOW)?;
        Ok(RocksDbCanonicalStore::open_ready_as_writer(
            path,
            &activations,
            policy,
            RocksDbResourceBudget::for_local_tests(),
            &RocksDbCanonicalStore::writer_expectation(&activations, RawBlobRetention::All, policy),
        )?)
    }

    fn open_secondary(path: &Path, secondary: &Path) -> TestResult<RocksDbCanonicalSecondary> {
        let activations = test_network_upgrade_activations(NETWORK)?;
        Ok(RocksDbCanonicalSecondary::open_ready(
            path,
            secondary,
            &activations,
            CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }

    /// Rewrites a store built by the rehearsal binary back to the schema-1
    /// shape written by a released binary.
    fn leave_at_schema_1(path: &Path) -> TestResult {
        let options = Options::default();
        let names = DB::list_cf(&options, path)?;
        let db = DB::open_cf(&options, path, &names)?;
        db.drop_cf(BLOCK_SUMMARY_COLUMN_FAMILY)?;
        drop(db);
        replace(path, header(NETWORK, 1, 1)?, Rebuild::Finished, None)?;
        Ok(())
    }

    fn history_after(
        secondary: &RocksDbCanonicalSecondary,
        cursor: &StreamCursorTokenV1,
    ) -> TestResult<Vec<crate::ChainEventEnvelope>> {
        let page_limit = NonZeroU32::new(16).ok_or("page limit is zero")?;
        Ok(
            secondary.wallet_chain_event_history(ChainEventHistoryRequest {
                from_cursor: Some(cursor),
                max_events: page_limit,
                family: ChainEventStreamFamily::Visible,
            })?,
        )
    }

    fn assert_stream_start_resumes(
        secondary: &RocksDbCanonicalSecondary,
        cursor: &StreamCursorTokenV1,
    ) -> TestResult {
        let resume = secondary.resolve_wallet_chain_event_stream_start(
            &EventStreamStartPosition::AfterCursor(cursor.clone()),
            ChainEventStreamFamily::Visible,
        )?;
        assert_eq!(resume.family, ChainEventStreamFamily::Visible);
        assert_eq!(resume.cursor.as_ref(), Some(cursor));
        Ok(())
    }

    fn assert_reopened_continuity(
        store_path: &Path,
        secondary_path: &Path,
        lineage: crate::StoreLineageId,
        pre_step_cursor: &StreamCursorTokenV1,
        append_cursor: &StreamCursorTokenV1,
    ) -> TestResult {
        let reopened_writer = open_writer(store_path)?;
        let reopened_secondary = open_secondary(store_path, secondary_path)?;
        assert_eq!(reopened_writer.admitted_schema.store().schema(), schema(2)?);
        let post_restart =
            reopened_secondary.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
        assert_eq!(post_restart.store_lineage_id, lineage);
        assert_stream_start_resumes(&reopened_secondary, pre_step_cursor)?;

        let from_pre_step = history_after(&reopened_secondary, pre_step_cursor)?;
        assert_eq!(from_pre_step.len(), 2);
        assert!(matches!(
            from_pre_step[0].event,
            ChainEvent::ChainCommitted { .. }
        ));
        assert!(matches!(
            from_pre_step[1].event,
            ChainEvent::ChainReorged { .. }
        ));

        let from_append = history_after(&reopened_secondary, append_cursor)?;
        assert_eq!(from_append.len(), 1);
        assert!(matches!(
            from_append[0].event,
            ChainEvent::ChainReorged { .. }
        ));
        assert_eq!(
            history_after(&reopened_secondary, &from_append[0].cursor)?,
            []
        );
        assert_stream_start_resumes(&reopened_secondary, &from_append[0].cursor)
    }

    fn append_and_reorg(
        store: RocksDbCanonicalStore,
        secondary: &mut RocksDbCanonicalSecondary,
        tip_before: BlockId,
        settled_tip: BlockId,
        pre_step_cursor: &StreamCursorTokenV1,
    ) -> TestResult<StreamCursorTokenV1> {
        let activations = test_network_upgrade_activations(NETWORK)?;
        let append_fence = store.event_fence();
        let (store, _) = store.commit_live_append(
            CanonicalLiveAppend::new(
                append_fence,
                replacement_block(
                    BlockHeight::new(7),
                    [77; 32],
                    tip_before.hash.as_bytes(),
                    77,
                )?,
                Vec::new(),
                settled_tip,
                UnixTimestampMillis::new(1_750_000_000_010),
            ),
            &activations,
        )?;
        secondary.try_catch_up()?;
        let after_append = history_after(secondary, pre_step_cursor)?;
        assert_eq!(after_append.len(), 1);
        assert!(matches!(
            after_append[0].event,
            ChainEvent::ChainCommitted { .. }
        ));
        let append_cursor = after_append[0].cursor.clone();

        let reorg_fence = store.event_fence();
        let (store, _) = store.commit_live_replacement(
            CanonicalLiveReplacement::new(
                reorg_fence,
                replacement_suffix(7, 8, tip_before.hash.as_bytes(), 90)?,
                UnixTimestampMillis::new(1_750_000_000_020),
            ),
            &activations,
        )?;
        drop(store);
        Ok(append_cursor)
    }

    #[test]
    fn chain_event_cursor_survives_rehearsal_step_append_reorg_and_restart() -> TestResult {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let secondary_path = temporary.path().join("secondary");

        let store = published_store(
            &store_path,
            REORG_WINDOW,
            BlockHeight::new(6),
            BlockHeight::new(2),
        )?;
        let settled_tip = BlockId::new(
            BlockHeight::new(2),
            store
                .block_header_at(BlockHeight::new(2))?
                .ok_or("missing settled block")?
                .block_hash,
        );
        let tip_before = store.event_fence().visible_tip();
        let secondary = open_secondary(&store_path, &secondary_path)?;
        let pre_step =
            secondary.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
        assert_eq!(history_after(&secondary, &pre_step.resume_cursor)?, []);
        drop(secondary);
        drop(store);

        leave_at_schema_1(&store_path)?;
        assert_eq!(
            RocksDbCanonicalStore::upgrade_schema(
                &store_path,
                NETWORK,
                RocksDbResourceBudget::for_local_tests(),
                || false,
            )?,
            SchemaUpgrade::Finished(header(NETWORK, 2, 2)?)
        );

        let store = open_writer(&store_path)?;
        let mut secondary = open_secondary(&store_path, &secondary_path)?;
        assert_eq!(store.admitted_schema.store().schema(), schema(2)?);
        let post_step =
            secondary.wallet_chain_event_resume_point(ChainEventStreamFamily::Visible)?;
        assert_eq!(post_step.store_lineage_id, pre_step.store_lineage_id);
        assert_stream_start_resumes(&secondary, &pre_step.resume_cursor)?;
        assert_eq!(history_after(&secondary, &pre_step.resume_cursor)?, []);

        let append_cursor = append_and_reorg(
            store,
            &mut secondary,
            tip_before,
            settled_tip,
            &pre_step.resume_cursor,
        )?;
        drop(secondary);

        assert_reopened_continuity(
            &store_path,
            &secondary_path,
            pre_step.store_lineage_id,
            &pre_step.resume_cursor,
            &append_cursor,
        )
    }

    #[test]
    fn fresh_schema_2_store_populates_rehearsal_block_summary_for_every_header() -> TestResult {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_store(
            &store_path,
            REORG_WINDOW,
            BlockHeight::new(6),
            BlockHeight::new(2),
        )?;
        assert_eq!(store.admitted_schema.store().schema(), schema(2)?);
        drop(store);

        let all_families = super::families(&store_path)?;
        let header_rows = super::rows(
            &all_families,
            crate::canonical_store::rocksdb::BLOCK_HEADER_COLUMN_FAMILY,
        )?;
        let summary_rows = super::rows(&all_families, BLOCK_SUMMARY_COLUMN_FAMILY)?;
        assert_ne!(header_rows.len(), 0);
        let expected = header_rows
            .into_iter()
            .map(|(key, encoded)| {
                let height = zinder_core::wire::decode_height_key_ascending(&key)?;
                let decoded =
                    crate::canonical_store::reader::decode_block_header(height, &encoded)?;
                let summary = crate::canonical_store::rehearsal_step::encode(&decoded);
                Ok::<_, Box<dyn std::error::Error>>((key, summary.into_boxed_slice()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(summary_rows, expected);
        Ok(())
    }
}
