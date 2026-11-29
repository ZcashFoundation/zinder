use std::path::Path;

use rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME;
use tempfile::TempDir;
use zinder_core::{BlockHeight, Network};

use super::{
    CanonicalEventFence, CanonicalReorgPolicy, CanonicalStoreBuildPlan, CanonicalStoreError,
    CanonicalStoreRequirements, CanonicalStoredData, RocksDbCanonicalSecondary,
    RocksDbCanonicalStore,
    construction_manifest::validate_ready_construction_manifest,
    live_replacement_tests::published_store_with_retention,
    stored_set::{CANONICAL_DATA_COLUMN_FAMILIES, validate_exact_column_families},
};
use crate::{RawBlobRetention, RocksDbResourceBudget};

/// Every optional-module composition of the canonical store.
///
/// Retained raw blobs (`storage.full_blocks`) are the store's only optional
/// module: core only, or core plus block and transaction bodies. Explorer
/// views are built by a separate writer into their own store and never change
/// the canonical column-family set, so they add no composition here.
pub(super) const STORED_SET_COMPOSITIONS: [RawBlobRetention; 2] =
    [RawBlobRetention::None, RawBlobRetention::All];

#[test]
fn published_sets_admit_reader_supersets_and_require_exact_writer_and_manifest_identity()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = super::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let reorg_policy = CanonicalReorgPolicy::new(2)?;
    for retained in STORED_SET_COMPOSITIONS {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("canonical");
        let writer = published_store_with_retention(
            &path,
            reorg_policy.reorg_window_blocks(),
            BlockHeight::new(4),
            BlockHeight::new(2),
            retained,
        )?;
        let stored = writer.stored_set();
        let fence = writer.event_fence();
        let ready = writer.ready_evidence();
        let build_plan = writer.build_plan().clone();
        drop(writer);

        for requested in STORED_SET_COMPOSITIONS {
            let exact = requested == retained;
            let writer = RocksDbCanonicalStore::open_ready(
                &path,
                &activations,
                requested,
                reorg_policy,
                RocksDbResourceBudget::for_local_tests(),
            );
            assert_writer_admission(writer, exact.then_some(fence));

            let secondary_path = temporary.path().join(format!("secondary-{requested}"));
            let reader = RocksDbCanonicalSecondary::open_ready(
                &path,
                secondary_path,
                &activations,
                reader_requirements(requested),
                reorg_policy,
                RocksDbResourceBudget::for_local_tests(),
            );
            match (reader, missing_requirement(retained, requested)) {
                (Ok(mut reader), None) => {
                    assert_eq!(reader.stored_set(), stored);
                    assert_eq!(reader.event_fence(), fence);
                    let catch_up = reader.try_catch_up()?;
                    assert_eq!(catch_up.before(), fence);
                    assert_eq!(catch_up.after(), fence);
                    assert_eq!(reader.stored_set(), stored);
                }
                (
                    Err(CanonicalStoreError::MissingStoredData {
                        kind,
                        available_from: None,
                        ..
                    }),
                    Some(expected),
                ) => {
                    assert_eq!(kind, expected);
                }
                (opened, missing) => {
                    return Err(format!(
                        "{retained} / {requested}: expected missing {missing:?}, got {:?}",
                        opened.err()
                    )
                    .into());
                }
            }

            let requested_plan = CanonicalStoreBuildPlan {
                raw_blob_retention: requested,
                ..build_plan.clone()
            };
            assert_eq!(
                validate_ready_construction_manifest(&path, &ready, &requested_plan).is_ok(),
                exact,
                "{retained} manifest / {requested}"
            );
        }
    }
    Ok(())
}

fn assert_writer_admission(
    writer: Result<RocksDbCanonicalStore, CanonicalStoreError>,
    expected_fence: Option<CanonicalEventFence>,
) {
    match writer {
        Ok(writer) => assert_eq!(Some(writer.event_fence()), expected_fence),
        Err(error) => {
            assert!(expected_fence.is_none(), "{error}");
            assert!(
                matches!(error, CanonicalStoreError::AdmissionRefused { .. }),
                "{error:?}"
            );
        }
    }
}

fn reader_requirements(requested: RawBlobRetention) -> CanonicalStoreRequirements {
    CanonicalStoreRequirements::for_blob_retention(requested)
}

fn missing_requirement(
    retained: RawBlobRetention,
    requested: RawBlobRetention,
) -> Option<CanonicalStoredData> {
    match (retained, requested) {
        (RawBlobRetention::None, RawBlobRetention::All) => {
            Some(CanonicalStoredData::TransactionBodies)
        }
        _ => None,
    }
}

/// Column families of the retired Schema v1 canonical store that Schema v2 no
/// longer has.
const RETIRED_V1_COLUMN_FAMILY: &str = "compact_block";

#[test]
fn exact_column_family_validation_requires_precisely_the_v2_set()
-> Result<(), Box<dyn std::error::Error>> {
    let exact = || -> Vec<String> {
        CANONICAL_DATA_COLUMN_FAMILIES
            .iter()
            .rev()
            .copied()
            .chain([DEFAULT_COLUMN_FAMILY_NAME])
            .map(str::to_owned)
            .collect()
    };
    let without = |family: &str| -> Vec<String> {
        exact()
            .into_iter()
            .filter(|observed| observed != family)
            .collect()
    };
    let with = |family: &str| -> Vec<String> {
        let mut observed = exact();
        observed.push(family.to_owned());
        observed
    };
    let cases = [
        ("exact set in any order", exact(), true),
        (
            "missing data family",
            without(CANONICAL_DATA_COLUMN_FAMILIES[0]),
            false,
        ),
        (
            "missing default family",
            without(DEFAULT_COLUMN_FAMILY_NAME),
            false,
        ),
        (
            "extra retired v1 family",
            with(RETIRED_V1_COLUMN_FAMILY),
            false,
        ),
        ("empty inventory", Vec::new(), false),
    ];
    let path = Path::new("canonical");
    for (case, mut observed, admitted) in cases {
        match validate_exact_column_families(path, &mut observed) {
            Ok(()) => assert!(admitted, "{case}: inventory must be refused"),
            Err(CanonicalStoreError::AdmissionRefused {
                path: refused_path,
                reason,
            }) => {
                assert!(!admitted, "{case}: inventory must be admitted");
                assert_eq!(refused_path, path, "{case}");
                assert!(
                    reason.contains("do not exactly match required canonical set"),
                    "{case}: {reason}"
                );
            }
            Err(error) => return Err(format!("{case}: unexpected error {error:?}").into()),
        }
    }
    Ok(())
}
